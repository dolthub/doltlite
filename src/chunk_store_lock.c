#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "prolly_hash.h"
#include "prolly_encoding.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <limits.h>
#ifdef _MSC_VER
# include <malloc.h>
#endif

static int csReloadFromDisk(ChunkStore *cs);
static int csRefreshIfChangedLockedEx(ChunkStore *cs, int *pChanged,
                                      const DoltliteFileState *pPreState);

static int csFileLockHeld(CsFileLock pFile){
  return pFile!=0;
}

int csReadLock(ChunkStore *cs, CsReadLock *pLock){
  int rc;
  if( cs->isBuffer || cs->noReadLock || !cs->file.pFile ) return SQLITE_OK;
  if( strcmp(cs->file.pVfs->zName, "unix-excl")==0 ){
    rc = chunkStoreDupFilenameDoubleNul(cs->file.zFilename, &pLock->zName);
    if( rc!=SQLITE_OK ) return rc;
    rc = csOpenFile(cs->file.pVfs, pLock->zName, &pLock->pFile,
                   SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB, 0);
    if( rc!=SQLITE_OK ) return rc;
  }else{
    pLock->pFile = cs->file.pFile;
  }
  return sqlite3OsLock(pLock->pFile, SQLITE_LOCK_SHARED);
}

int csReadUnlock(ChunkStore *cs, CsReadLock *pLock){
  int rc = SQLITE_OK;
  if( pLock->zName ){
    if( pLock->pFile ){
      rc = sqlite3OsUnlock(pLock->pFile, SQLITE_LOCK_NONE);
      sqlite3OsCloseFree(pLock->pFile);
    }
    sqlite3_free(pLock->zName);
  }else if( pLock->pFile && cs->file.pFile ){
    rc = sqlite3OsUnlock(cs->file.pFile, SQLITE_LOCK_NONE);
  }
  memset(pLock, 0, sizeof(*pLock));
  return rc;
}

int csFileLockPromote(sqlite3_file *pFile){
  return sqlite3OsLock(pFile, SQLITE_LOCK_RESERVED);
}

int csOsLockExclusive(sqlite3_file *pFile, int maxRetries){
  int rc = sqlite3OsLock(pFile, SQLITE_LOCK_SHARED);
  if( rc==SQLITE_OK ) rc = sqlite3OsLock(pFile, SQLITE_LOCK_RESERVED);
  if( rc==SQLITE_OK ){
    int retries = 0;
    do {
      rc = sqlite3OsLock(pFile, SQLITE_LOCK_EXCLUSIVE);
      if( rc!=SQLITE_BUSY || retries++>=maxRetries ) break;
      sqlite3_sleep(1);
    }while( rc==SQLITE_BUSY );
  }
  if( rc!=SQLITE_OK ) sqlite3OsUnlock(pFile, SQLITE_LOCK_NONE);
  return rc;
}

int csReclaimTail(ChunkStore *cs){
  i64 size = 0;
  int rc;
  PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);
  if( !cs->file.pFile ) return SQLITE_OK;
  rc = sqlite3OsFileSize(cs->file.pFile, &size);
  if( rc!=SQLITE_OK ) return rc;
  return csTruncateUnsealedTail(cs, cs->file.iFileSize, size, 1);
}

#if SQLITE_OS_UNIX
static void csGuardUnlock(sqlite3_file *pFile){
  int bLock = 0;
  if( pFile ){
    sqlite3OsFileControlHint(pFile, SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK, &bLock);
  }
}

static int csGuardRelockState(
  sqlite3_file *pFile, sqlite3_file *pDbFile, int bHaveIno,
  sqlite3_uint64 expectIno, int bFastFstat, int *pbMoved,
  DoltliteFileState *pSt, int *pbDbState
){
  int bLock = 1, bMoved = 0;
  int rc = sqlite3OsFileControl(pFile, SQLITE_FCNTL_DOLTLITE_GRAPH_LOCK, &bLock);
  if( pbMoved ) *pbMoved = 0;
  if( pSt ) memset(pSt, 0, sizeof(*pSt));
  if( pbDbState ) *pbDbState = 0;
  if( rc==SQLITE_NOTFOUND ) return SQLITE_OK;
  if( rc==SQLITE_OK ){
    DoltliteFileState st;
    memset(&st, 0, sizeof(st));
    st.iFileSize = -1;
    st.bFastFstat = bFastFstat;
    if( bHaveIno && pDbFile
     && sqlite3OsDoltliteFileState(pDbFile, &st)==SQLITE_OK ){
      bMoved = !st.bHaveMeta || st.iIno!=expectIno;
      if( pSt ) *pSt = st;
      if( pbDbState && !bMoved ) *pbDbState = 1;
    }else if( sqlite3OsDoltliteFileState(pFile, &st)==SQLITE_OK ){
      bMoved = st.bMoved;
      if( pSt ) *pSt = st;
    }else{
      rc = sqlite3OsFileControl(pFile, SQLITE_FCNTL_HAS_MOVED, &bMoved);
      if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
    }
    if( rc==SQLITE_OK && bMoved ){
      if( pbMoved ) *pbMoved = 1;
      rc = SQLITE_BUSY;
    }
  }
  if( rc!=SQLITE_OK ) csGuardUnlock(pFile);
  return rc;
}

static int csGuardOpen(
  sqlite3_vfs *pVfs, const char *zPath, int bCreate,
  sqlite3_file **ppFile, char **pzName, DoltliteFileState *pSt
){
  int rc, outFlags = 0;
  int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB
            | (bCreate ? SQLITE_OPEN_CREATE : 0);
  *ppFile = 0;
  *pzName = 0;
  if( pSt ) memset(pSt, 0, sizeof(*pSt));
  rc = chunkStoreDupFilenameDoubleNul(zPath, pzName);
  if( rc==SQLITE_OK ){
    rc = sqlite3OsOpenMalloc(pVfs, *pzName, ppFile, flags, &outFlags);
  }
  if( rc==SQLITE_OK && (outFlags & SQLITE_OPEN_READONLY) ) rc = SQLITE_READONLY;
  if( rc==SQLITE_OK ) rc = csGuardRelockState(*ppFile, 0, 0, 0, 0, 0, pSt, 0);
  if( rc!=SQLITE_OK ){
    if( *ppFile ) sqlite3OsCloseFree(*ppFile);
    sqlite3_free(*pzName);
    *ppFile = 0;
    *pzName = 0;
  }
  return rc;
}

#endif

int csFileLockOutput(sqlite3_file *pFile){
#if SQLITE_OS_UNIX
  return csGuardRelockState(pFile, 0, 0, 0, 0, 0, 0, 0);
#else
  (void)pFile;
  return SQLITE_OK;
#endif
}

static int csFileRelockEx(
  CsFileLock pLock, int bCreate, sqlite3_file *pDbFile, int bFastFstat,
  DoltliteFileState *pOutState, int *pHaveOutState
){
  int rc, bModeChecked = 0;
  if( pHaveOutState ) *pHaveOutState = 0;
  if( !pLock ) return SQLITE_ERROR;
  rc = sqlite3OsFileControl(pLock->pFile,
                            SQLITE_FCNTL_DOLTLITE_FAST_LOCK, pLock->pFile);
  if( rc==SQLITE_NOTFOUND ){
    rc = sqlite3OsLock(pLock->pFile, SQLITE_LOCK_SHARED);
    if( rc==SQLITE_OK ) rc = csFileLockPromote(pLock->pFile);
  }
#if SQLITE_OS_UNIX
  if( rc==SQLITE_OK && !pLock->readOnly ){
    DoltliteFileState st;
    int bMoved = 0, bDbState = 0;
    memset(&st, 0, sizeof(st));
    if( pLock->pGuard ){
      rc = csGuardRelockState(pLock->pGuard, pDbFile,
                              pLock->bHaveGuardIno, pLock->guardIno,
                              bFastFstat, &bMoved, &st, &bDbState);
      if( bMoved ){
        sqlite3OsCloseFree(pLock->pGuard);
        pLock->pGuard = 0;
        pLock->bHaveGuardIno = 0;
        pLock->bHaveCachedMode = 0;
        sqlite3_free(pLock->zGuard);
        pLock->zGuard = 0;
      }
    }
    if( !pLock->pGuard ){
      rc = csGuardOpen(pLock->pVfs, pLock->zPath, bCreate,
                       &pLock->pGuard, &pLock->zGuard, &st);
    }
    if( rc==SQLITE_OK && st.bHaveMeta ){
      pLock->guardIno = st.iIno;
      pLock->bHaveGuardIno = 1;
      if( !pLock->bHaveCachedMode || st.iMode!=pLock->cachedMode
       || st.iUid!=pLock->cachedUid || st.iGid!=pLock->cachedGid ){
        rc = sqlite3OsDoltliteModeOf(pLock->pFile, pLock->zPath, 1);
        if( rc==SQLITE_OK ){
          pLock->cachedMode = st.iMode;
          pLock->cachedUid = st.iUid;
          pLock->cachedGid = st.iGid;
          pLock->bHaveCachedMode = 1;
        }
      }
      bModeChecked = 1;
      if( rc==SQLITE_OK && bDbState && pOutState && pHaveOutState ){
        *pOutState = st;
        *pHaveOutState = 1;
      }
      if( rc!=SQLITE_OK && pLock->pGuard ) csGuardUnlock(pLock->pGuard);
    }
  }
#else
  (void)bCreate; (void)pDbFile; (void)bFastFstat; (void)pOutState;
#endif
  if( rc==SQLITE_OK && !bModeChecked ){
    rc = sqlite3OsDoltliteModeOf(pLock->pFile, pLock->zPath, 1);
#if SQLITE_OS_UNIX
    if( rc!=SQLITE_OK && pLock->pGuard ) csGuardUnlock(pLock->pGuard);
#endif
  }
  if( rc!=SQLITE_OK ) sqlite3OsUnlock(pLock->pFile, SQLITE_LOCK_NONE);
  return rc;
}

/* Windows verbatim paths (\\?\) keep their backslashes. */
static const char *csLastSeparator(const char *zPath){
  const char *z = strrchr(zPath, '/');
#ifdef _WIN32
  const char *zB = strrchr(zPath, '\\');
  if( zB && (!z || zB>z) ) z = zB;
#endif
  return z;
}

static char *csLockPath(const char *path){
  const char *zBase = csLastSeparator(path);
  int nDir = 0;

  if( zBase ){
    nDir = (int)(zBase - path) + 1;
    zBase++;
  }else{
    zBase = path;
  }
  return sqlite3_mprintf("%.*s.%s-lock", nDir, path, zBase);
}

/* Keep the path on the stack so backup fault injection still reaches the
** delete operation at the same allocation. */
int csLockSidecarDelete(sqlite3_vfs *pVfs, const char *zPath){
  int nPath = (int)strlen(zPath);
  const char *zBase = csLastSeparator(zPath);
  int nDir = zBase ? (int)(zBase - zPath) + 1 : 0;
#ifdef _MSC_VER
  char *zLock = (char*)_alloca(nPath + sizeof(".-lock"));
#else
  char zLock[nPath + sizeof(".-lock")];
#endif
  int rc;

  if( nPath - nDir <= 0 ) return SQLITE_OK;
  memcpy(zLock, zPath, nDir);
  zLock[nDir] = '.';
  memcpy(zLock + nDir + 1, zPath + nDir, nPath - nDir);
  memcpy(zLock + nPath + 1, "-lock", sizeof("-lock"));
  rc = sqlite3OsDelete(pVfs, zLock, 0);
  /* Nothing to remove is not a failure. */
  return rc==SQLITE_IOERR_DELETE_NOENT ? SQLITE_OK : rc;
}

/* SQLITE_ACCESS_EXISTS reports an empty file as absent, and a sidecar is
** always empty. */
int csLockSidecarExists(sqlite3_vfs *pVfs, const char *zPath, int *pExists){
  char *zLock = csLockPath(zPath);
  int rc;
  *pExists = 0;
  if( !zLock ) return SQLITE_NOMEM;
  rc = sqlite3OsAccess(pVfs, zLock, SQLITE_ACCESS_READWRITE, pExists);
  sqlite3_free(zLock);
  return rc;
}

/* Missing parent is CANTOPEN, not READONLY_DIRECTORY (file:// clone). */
static int csDirectoryAccess(
  sqlite3_vfs *pVfs,
  const char *zPath,
  int *pExists,
  int *pWritable
){
  const char *zSlash;
  const char *zDirPath = 0;
  char *zDir = 0;
  int exists = 0;
  int canWrite = 0;
  int rc;

  *pExists = 0;
  *pWritable = 0;
  if( !pVfs || !zPath ) return SQLITE_OK;
  zSlash = csLastSeparator(zPath);
  if( !zSlash ){
    zDirPath = ".";
  }else if( zSlash==zPath ){
    zDirPath = "/";
  }else{
    int nDir = (int)(zSlash - zPath);
    zDir = (char*)sqlite3_malloc(nDir + 1);
    if( !zDir ) return SQLITE_NOMEM;
    memcpy(zDir, zPath, (size_t)nDir);
    zDir[nDir] = 0;
    zDirPath = zDir;
  }
  rc = sqlite3OsAccess(pVfs, zDirPath, SQLITE_ACCESS_EXISTS, &exists);
  if( rc==SQLITE_OK && exists ){
    rc = sqlite3OsAccess(pVfs, zDirPath, SQLITE_ACCESS_READWRITE, &canWrite);
  }
  sqlite3_free(zDir);
  if( rc!=SQLITE_OK ) return rc;
  *pExists = exists;
  *pWritable = canWrite;
  return SQLITE_OK;
}

static int csFileLockOpen(sqlite3_vfs *pVfs, const char *path, int openFlags,
                      CsFileLock *ppFile, char **pzName){
  char *zRaw = csLockPath(path);
  char *zLock = 0;
  sqlite3_file *pFile = 0;
  CsFileLock pLock = 0;
  int flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
            | SQLITE_OPEN_MAIN_DB;
  int rc;

  *ppFile = 0;
  *pzName = 0;
  if( !zRaw ) return SQLITE_NOMEM;
  /* SQLITE_OPEN_MAIN_DB names need a double-nul; csLockPath is single. */
  rc = chunkStoreDupFilenameDoubleNul(zRaw, &zLock);
  sqlite3_free(zRaw);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3OsOpenMalloc(pVfs, zLock, &pFile, flags, 0);
  if( rc!=SQLITE_OK ){
    int exists = 0;
    int canWrite = 0;
    int rcDir = csDirectoryAccess(pVfs, path, &exists, &canWrite);
    sqlite3_free(zLock);
    /* Sidecar create, like -journal. Existing non-writable dir is
    ** READONLY_DIRECTORY (misc7-23); missing parent keeps the open error. */
    if( rcDir==SQLITE_OK && exists && !canWrite ){
      return SQLITE_READONLY_DIRECTORY;
    }
    return rc;
  }
  pLock = sqlite3_malloc(sizeof(*pLock));
  if( !pLock ){
    sqlite3OsCloseFree(pFile);
    sqlite3_free(zLock);
    return SQLITE_NOMEM;
  }
  memset(pLock, 0, sizeof(*pLock));
  pLock->pFile = pFile;
  pLock->pVfs = pVfs;
  pLock->readOnly = (openFlags & SQLITE_OPEN_READONLY)!=0;
  rc = chunkStoreDupFilenameDoubleNul(path, &pLock->zPath);
  if( rc!=SQLITE_OK ){
    sqlite3OsCloseFree(pFile);
    sqlite3_free(pLock->zPath);
    sqlite3_free(pLock);
    sqlite3_free(zLock);
    return rc;
  }
  *ppFile = pLock;
  /* unixFile.zPath aliases this buffer until close; caller frees it. */
  *pzName = zLock;
  return SQLITE_OK;
}

int csFileLock(sqlite3_vfs *pVfs, const char *path, int openFlags,
               CsFileLock *ppFile, char **pzName){
  int rc = csFileLockOpen(pVfs,path,openFlags,ppFile,pzName);
  if( rc==SQLITE_OK ){
    rc = csFileRelockEx(*ppFile,(openFlags & SQLITE_OPEN_CREATE)!=0,0,0,0,0);
    if( rc!=SQLITE_OK ){
      csFileUnlock(*ppFile,pzName);
      *ppFile = 0;
    }
  }
  return rc;
}

int chunkStoreGetLockFile(ChunkStore *cs, sqlite3_file **ppFile){
  int rc = SQLITE_OK;
  *ppFile = 0;
  if( !CS_GRAPH_LOCK(cs) ){
    rc = csFileLockOpen(cs->file.pVfs,cs->file.zFilename,
        cs->readOnly ? SQLITE_OPEN_READONLY : SQLITE_OPEN_READWRITE,
        &CS_GRAPH_LOCK(cs),&cs->pGraphLockName);
    if( rc==SQLITE_OK ){
      rc = sqlite3OsDoltliteModeOf(CS_GRAPH_LOCK(cs)->pFile,cs->file.zFilename,1);
      if( rc!=SQLITE_OK ){
        csFileUnlock(CS_GRAPH_LOCK(cs),&cs->pGraphLockName);
        CS_GRAPH_LOCK(cs) = 0;
      }
    }
  }
  if( rc==SQLITE_OK ) *ppFile = CS_GRAPH_LOCK(cs)->pFile;
  return rc;
}

static void csFileUnlockKeepOpen(CsFileLock pLock, sqlite3_file *pPub){
  if( pLock ){
#if SQLITE_OS_UNIX
    if( !pPub || !pLock->pGuard
     || sqlite3OsDoltliteUnlockWithGuard(pPub, pLock->pGuard)!=SQLITE_OK ){
      if( pPub ) sqlite3OsUnlock(pPub, SQLITE_LOCK_NONE);
      csGuardUnlock(pLock->pGuard);
    }
#else
    if( pPub ) sqlite3OsUnlock(pPub, SQLITE_LOCK_NONE);
#endif
    sqlite3OsUnlock(pLock->pFile, SQLITE_LOCK_NONE);
  }
}

void csFileUnlock(CsFileLock pLock, char **pzName){
  if( pLock ){
    csFileUnlockKeepOpen(pLock, 0);
    if( pLock->pGuard ) sqlite3OsCloseFree(pLock->pGuard);
    sqlite3_free(pLock->zGuard);
    sqlite3_free(pLock->zPath);
    sqlite3OsCloseFree(pLock->pFile);
    sqlite3_free(pLock);
  }
  if( pzName ){ sqlite3_free(*pzName); *pzName = 0; }
}

int chunkStoreOwnFileHandles(const ChunkStore *cs){
  int n = 0;
  if( cs->file.pFile ) n++;
  if( cs->pGraphLockFile && cs->pGraphLockFile->pGuard ) n++;
  return n;
}

int chunkStoreReplaceLockedFile(
  ChunkStore *cs,
  const char *zTmp,
  int *pRetainTmp,
  int *pReplaced
){
  if( pRetainTmp ) *pRetainTmp = 0;
  if( pReplaced ) *pReplaced = 0;
  if( cs->isMemory || cs->isBuffer || !CS_GRAPH_LOCK(cs) ){
    return SQLITE_MISUSE;
  }
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
  return csWasmReplaceLockedFile(cs, zTmp, pRetainTmp, pReplaced);
#else
  {
    int rc;
    int retainTmp = 0;
    int replaced = 0;
#if SQLITE_OS_UNIX
    sqlite3_file *pGuard = 0;
    char *zGuard = 0;
    CsFileLock pLock = CS_GRAPH_LOCK(cs);
    PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);
    /* Both inodes stay locked across rename, even if the sidecar is unlinked. */
    rc = csGuardOpen(cs->file.pVfs, zTmp, 0, &pGuard, &zGuard, 0);
    if( rc!=SQLITE_OK ) return rc;
#endif
    rc = sqlite3OsReplaceFile(cs->file.pVfs, zTmp, cs->file.zFilename,
                              &retainTmp, &replaced);
    if( pRetainTmp ) *pRetainTmp = retainTmp;
    if( pReplaced ) *pReplaced = replaced;
#if SQLITE_OS_UNIX
    if( replaced ){
      sqlite3OsCloseFree(pLock->pGuard);
      pLock->pGuard = pGuard;
      pLock->bHaveGuardIno = 0;
      pLock->bHaveCachedMode = 0;
      sqlite3_free(pLock->zGuard);
      pLock->zGuard = zGuard;
    }else{
      sqlite3OsCloseFree(pGuard);
      sqlite3_free(zGuard);
    }
#endif
    return rc;
  }
#endif
}

#define CS_REPLACEMENT_PROOF_MAGIC 0x32504c44
#define CS_REPLACEMENT_PROOF_SIZE (4 + 2*PROLLY_HASH_SIZE)

/* Backup changes database identity. The displaced refs and an installed
** commit in the graph-lock sidecar let stale peers follow that replacement. */
static int csReadReplacementProof(ChunkStore *cs, ProllyHash *pFrom, ProllyHash *pTo, int *pValid){
  u8 aBuf[CS_REPLACEMENT_PROOF_SIZE];
  int rc;
  *pValid = 0;
  memset(pFrom, 0, sizeof(*pFrom));
  memset(pTo, 0, sizeof(*pTo));
  if( !CS_GRAPH_LOCK(cs) ) return SQLITE_OK;
  rc = sqlite3OsRead(CS_GRAPH_LOCK(cs)->pFile, aBuf, sizeof(aBuf), 0);
  if( rc==SQLITE_IOERR_SHORT_READ ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  if( CS_READ_U32(aBuf)==CS_REPLACEMENT_PROOF_MAGIC ){
    memcpy(pFrom->data, aBuf+4, PROLLY_HASH_SIZE);
    memcpy(pTo->data, aBuf+4+PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
    *pValid = !prollyHashIsEmpty(pFrom) && !prollyHashIsEmpty(pTo);
  }
  return SQLITE_OK;
}

static int csWriteReplacementProof(ChunkStore *cs, const ProllyHash *pFrom, const ProllyHash *pTo){
  u8 aBuf[CS_REPLACEMENT_PROOF_SIZE];
  if( prollyHashIsEmpty(pFrom) || prollyHashIsEmpty(pTo) ) return SQLITE_OK;
  PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);
  CS_WRITE_U32(aBuf, CS_REPLACEMENT_PROOF_MAGIC);
  memcpy(aBuf+4, pFrom->data, PROLLY_HASH_SIZE);
  memcpy(aBuf+4+PROLLY_HASH_SIZE, pTo->data, PROLLY_HASH_SIZE);
  return sqlite3OsWrite(CS_GRAPH_LOCK(cs)->pFile, aBuf, sizeof(aBuf), 0);
}

int chunkStorePublishPathReplacementProof(ChunkStore *cs, const ProllyHash *pFrom, const ProllyHash *pTo){
  PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs);
  return csWriteReplacementProof(cs, pFrom, pTo);
}

static int csAcquireGraphFileLockEx(
  ChunkStore *cs, DoltliteFileState *pOutState, int *pHaveOutState
){
  if( pHaveOutState ) *pHaveOutState = 0;
  if( csFileLockHeld(CS_GRAPH_LOCK(cs)) ){
    return csFileRelockEx(CS_GRAPH_LOCK(cs), 0, cs->file.pFile,
                          !cs->movedReadOnly, pOutState, pHaveOutState);
  }
  return csFileLock(cs->file.pVfs, cs->file.zFilename,
                    (cs->file.pFile ? 0 : SQLITE_OPEN_CREATE)
                     | (cs->readOnly ? SQLITE_OPEN_READONLY : 0),
                    &CS_GRAPH_LOCK(cs), &cs->pGraphLockName);
}

static int csLockForReplacementProof(ChunkStore *cs, int *pAcquired){
  int rc;
  *pAcquired = 0;
  if( cs->lockDepth>0 ) return SQLITE_OK;
  if( cs->pLockMutex && sqlite3_mutex_try(cs->pLockMutex)!=SQLITE_OK ){
    return SQLITE_BUSY;
  }
  rc = csAcquireGraphFileLockEx(cs, 0, 0);
  if( rc==SQLITE_OK ){
    cs->lockDepth = 1;
    *pAcquired = 1;
  }
  if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
  return rc;
}


int chunkStoreEnsureRefsFresh(ChunkStore *cs){
  int rc;
  if( cs->openPending ){
    int changed;
    rc = chunkStoreRefreshIfChanged(cs, &changed);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( !cs->bRefsStale ) return SQLITE_OK;
  rc = chunkStoreReloadRefs(cs);
  if( rc==SQLITE_OK ) cs->bRefsStale = 0;
  return rc;
}

/* Reapply uncommitted refs after adopting disk. Unchanged disk restores
** wholesale; if peers moved, merge local deltas (same-ref races fail).
** Success consumes pSaved; failure reinstates the local view. */
int csRestoreOrMergeLocalRefs(
  ChunkStore *cs,
  SavedRefsState *pSaved,
  const ProllyHash *pSavedRefsHash,
  const ProllyHash *pBaseRefsHash
){
  ProllyHash diskRefsHash;
  int diskMoved = 0;
  int rc;
  /* committedRefsHash is a proxy. A failed merge can leave it at disk
  ** while arrays are base-derived; also consult the sealed tail. */
  if( csReadDiskRefsHash(cs, &diskRefsHash)
   && prollyHashCompare(&diskRefsHash, pBaseRefsHash)!=0 ){
    diskMoved = 1;
  }
  if( !diskMoved
   && prollyHashCompare(&cs->refs.committedRefsHash, pBaseRefsHash)==0 ){
    csFreeRefsState(cs);
    csRestoreSavedRefsState(cs, pSaved);
    cs->refs.refsHash = *pSavedRefsHash;
    return SQLITE_OK;
  }
  if( diskMoved
   && prollyHashCompare(&cs->refs.committedRefsHash, pBaseRefsHash)==0 ){
    /* Disk moved while refresh was skipped (e.g. snapshotPinned), so cs->refs
    ** was detached and never reloaded from disk. Merging onto empty cs->refs
    ** would drop untouched local and peer refs; reject and reinstate pSaved. */
    rc = SQLITE_BUSY_SNAPSHOT;
  }else{
    ChunkStore baseView;
    rc = csLoadRefsViewByHash(cs, pBaseRefsHash, &baseView);
    if( rc==SQLITE_OK ){
      rc = csMergeSavedRefsOntoDisk(cs, pSaved, &baseView.refs);
    }
    csFreeRefsState(&baseView);
  }
  if( rc==SQLITE_OK ){
    /* Pre-merge blob is the local view; serialize the merged table. */
    rc = chunkStoreSerializeRefs(cs);
  }
  if( rc==SQLITE_OK ){
    csFreeSavedRefsState(pSaved);
    return SQLITE_OK;
  }
  rc = rc==SQLITE_NOMEM ? SQLITE_NOMEM : SQLITE_BUSY_SNAPSHOT;
  cs->bReloadAfterRefsConflict = 1;
  csFreeRefsState(cs);
  csRestoreSavedRefsState(cs, pSaved);
  cs->refs.refsHash = *pSavedRefsHash;
  /* Reinstated tables are base-derived; keep committedRefsHash at base. */
  cs->refs.committedRefsHash = *pBaseRefsHash;
  return rc;
}

int csReloadFromDiskPreservingLocalRefs(ChunkStore *cs){
  int rc;
  int preserveRefs;
  ProllyHash savedRefsHash;
  ProllyHash baseRefsHash;
  SavedRefsState savedRefs;

  if( cs->bPublishDeferred ) return SQLITE_OK;
  /* Reload drops aRecent; refuse while uncommitted refs point at it. */
  if( cs->staging.nRecentUncommitted > 0 ){
    return SQLITE_BUSY_SNAPSHOT;
  }

  preserveRefs = prollyHashCompare(&cs->refs.refsHash,
                                   &cs->refs.committedRefsHash)!=0;
  memset(&savedRefs, 0, sizeof(savedRefs));
  if( preserveRefs ){
    savedRefsHash = cs->refs.refsHash;
    baseRefsHash = cs->refs.committedRefsHash;
    csDetachSavedRefsState(cs, &savedRefs);
  }

  rc = csReloadFromDisk(cs);

  if( preserveRefs ){
    if( rc==SQLITE_OK ){
      return csRestoreOrMergeLocalRefs(cs, &savedRefs,
                                       &savedRefsHash, &baseRefsHash);
    }
    csRestoreSavedRefsState(cs, &savedRefs);
    cs->refs.refsHash = savedRefsHash;
  }
  return rc;
}


static int csMovedFileIsOursAfterTail(ChunkStore *cs, int *pIsOurs);

/* Fast 64B zero-tail probe under PSOW/atomic VFS; full sector probe otherwise. */
static int csTailHasRecordAtFast(ChunkStore *cs, i64 iOff, i64 physSize, int *pHas){
  *pHas = 0;
  if( physSize<=iOff ) return SQLITE_OK;
  if( cs->file.pFile && (sqlite3OsDeviceCharacteristics(cs->file.pFile)
      & (SQLITE_IOCAP_POWERSAFE_OVERWRITE|SQLITE_IOCAP_ATOMIC))!=0 ){
    u8 a[64];
    int n = (int)MIN(physSize - iOff, (i64)sizeof(a)), i = 0;
    int rc = sqlite3OsRead(cs->file.pFile, a, n, iOff);
    if( rc==SQLITE_IOERR_SHORT_READ ) rc = SQLITE_OK;
    if( rc!=SQLITE_OK ) return rc;
    for( ; i+8<=n; i+=8 ){ u64 w; memcpy(&w, a + i, 8); if( w ){ *pHas = 1; return SQLITE_OK; } }
    for( ; i<n; i++ ){ if( a[i] ){ *pHas = 1; return SQLITE_OK; } }
    return SQLITE_OK;
  }
  return csTailHasRecordAt(cs, iOff, physSize, pHas);
}

static int csAdoptMatchingCloseMarker(
  ChunkStore *cs,
  i64 fileSize,
  int *pAdopted
){
  u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
  u8 aExpected[1 + CHUNK_MANIFEST_SIZE];
  i64 iMarker = cs->file.iFileSize;
  i64 iNext;
  int rc;

  *pAdopted = 0;
  if( iMarker<=0
   || iMarker>LARGEST_INT64-(i64)sizeof(aRoot)
   || fileSize<iMarker+(i64)sizeof(aRoot) ){
    return SQLITE_OK;
  }
  rc = sqlite3OsRead(cs->file.pFile, aRoot, (int)sizeof(aRoot), iMarker);
  if( rc!=SQLITE_OK ) return rc;
  if( !csWalRootRecordValid(cs, aRoot, iMarker, 0, 1)
   || CS_READ_I64(aRoot+1+CS_MANIFEST_DURABLE_TO_OFF)!=iMarker
   || CS_READ_I64(aRoot+1+CS_MANIFEST_BATCH_START_OFF)!=iMarker ){
    return SQLITE_OK;
  }

  iNext = CS_READ_I64(aRoot+1+CS_MANIFEST_NEXT_OFF_OFF);
  csWalFormatRootRecord(cs, aExpected, iMarker, iMarker, iMarker, iNext);
  if( memcmp(aRoot, aExpected, sizeof(aExpected))!=0 ) return SQLITE_OK;
  if( fileSize!=iMarker+(i64)sizeof(aRoot) ){
    int bRecord = 1;
    if( iNext<iMarker+(i64)sizeof(aRoot) ) return SQLITE_OK;
    rc = csTailHasRecordAtFast(cs, iNext, fileSize, &bRecord);
    if( rc!=SQLITE_OK ) return rc;
    if( bRecord ) return SQLITE_OK;
    fileSize = iMarker+(i64)sizeof(aRoot);
  }

  cs->file.iFileSize = iNext;
  cs->wal.nWalData = fileSize - cs->wal.iWalOffset;
  cs->wal.cleanCloseMarker = 1;
  *pAdopted = 1;
  return SQLITE_OK;
}

/* A peer that only read can leave a clean-close marker at this handle's
** logical end. It records the state this handle already holds; left
** unrecognized it reads as a peer's append, and the close then writes no
** marker of its own and keeps the zero tail. */
void csAdoptPeerCloseMarker(ChunkStore *cs){
  CsFileLock lockFd = CS_FILE_LOCK_INIT;
  char *lockName = 0;
  i64 physSize = 0;
  int adopted = 0;
  int lockHeld = cs->lockDepth>0;
  if( cs->isMemory || cs->isBuffer || cs->isSharedMemory || cs->readOnly
   || cs->movedReadOnly || cs->corruptMidStream || !cs->file.pFile
   || !cs->file.zFilename || cs->wal.iWalOffset<=0 || cs->wal.nWalData<=0
   || cs->wal.cleanCloseMarker
   || cs->staging.nPending>0 || cs->staging.nRecentUncommitted>0
   || prollyHashCompare(&cs->refs.refsHash, &cs->refs.committedRefsHash)!=0 ){
    return;
  }
  /* Nothing past the logical end: no lock, and no lock file, to find out. */
  if( sqlite3OsFileSize(cs->file.pFile, &physSize)!=SQLITE_OK
   || physSize<=cs->file.iFileSize ){
    return;
  }
  if( !lockHeld
   && csFileLock(cs->file.pVfs, cs->file.zFilename, 0, &lockFd, &lockName)
        !=SQLITE_OK ){
    return;
  }
  if( sqlite3OsFileSize(cs->file.pFile, &physSize)==SQLITE_OK
   && physSize>cs->file.iFileSize ){
    (void)csAdoptMatchingCloseMarker(cs, physSize, &adopted);
  }
  if( !lockHeld ) csFileUnlock(lockFd, &lockName);
}

/* The replaced-file guard must hold at every write-intent moment, not
** ride on a reader statement having statted first: the pinned-snapshot
** early return in refresh skips detection under the lock. One fcntl.
** Real failures surface: absorbing them here hides injected faults. */
static int csNoteMovedUnderLockEx(ChunkStore *cs, const DoltliteFileState *pPreState){
  int bMoved = 0;
  int rc;
  if( cs->isMemory || cs->isBuffer || cs->file.pFile==0 ) return SQLITE_OK;
  if( pPreState ){
    bMoved = pPreState->bMoved;
  }else{
    rc = sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED, &bMoved);
    if( rc==SQLITE_NOTFOUND ) return SQLITE_OK;
    if( rc!=SQLITE_OK ) return rc;
  }
  if( !bMoved ){
    cs->movedReadOnly = 0;
    return SQLITE_OK;
  }
  {
    int bOurs = 0;
    rc = csMovedFileIsOursAfterTail(cs, &bOurs);
    if( rc!=SQLITE_OK ) return rc;
    cs->movedReadOnly = bOurs ? 0 : 1;
  }
  return SQLITE_OK;
}

static int csRefreshChecksMoved(const ChunkStore *cs){
  return !cs->snapshotPinned && !cs->adoptReplacement
      && !cs->openPending && !cs->bReloadAfterRefsConflict;
}

int chunkStoreLockAndRefreshChanged(ChunkStore *cs, int *pChanged){
  DoltliteFileState lockState;
  int haveLockState = 0;
  int changed = 0;
  int rc;
  if( pChanged ) *pChanged = 0;
  if( cs->isMemory || cs->isBuffer ) return SQLITE_OK;
  if( cs->bLockProbe && cs->lockDepth==0 ){
    cs->bLockProbeHit = 1;
    return SQLITE_BUSY;
  }
  if( cs->pLockMutex && sqlite3_mutex_try(cs->pLockMutex)!=SQLITE_OK ){
    return SQLITE_BUSY;
  }
  if( cs->lockDepth > 0 ){
    cs->lockDepth++;
    if( cs->nOuterLockHold && cs->lockDepth==1+cs->nOuterLockHold ){
      rc = csRefreshChecksMoved(cs) ? SQLITE_OK : csNoteMovedUnderLockEx(cs, 0);
      if( rc==SQLITE_OK ) rc = chunkStoreRefreshIfChanged(cs, &changed);
      if( rc!=SQLITE_OK ){
        cs->lockDepth--;
        if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
        return rc;
      }
      if( pChanged ) *pChanged = changed;
    }
    if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
    return SQLITE_OK;
  }
  if( !cs->file.zFilename ){
    if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
    return SQLITE_ERROR;
  }
  rc = csAcquireGraphFileLockEx(cs, &lockState, &haveLockState);
  if( (rc & 0xff)==SQLITE_CANTOPEN && cs->file.pFile ){
    int bMoved = 0;
    int rcMoved = sqlite3OsFileControl(cs->file.pFile,
                                      SQLITE_FCNTL_HAS_MOVED, &bMoved);
    if( rcMoved==SQLITE_OK && bMoved ){
      cs->movedReadOnly = 1;
      rc = SQLITE_READONLY;
    }else if( rcMoved!=SQLITE_OK && rcMoved!=SQLITE_NOTFOUND ){
      rc = rcMoved;
    }
  }
  if( rc!=SQLITE_OK ){
    if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
    return rc;
  }
  cs->lockDepth = 1;
  if( cs->bLockHoldOnly ){
    if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
    return SQLITE_OK;
  }
  rc = csRefreshChecksMoved(cs) ? SQLITE_OK
       : csNoteMovedUnderLockEx(cs, haveLockState ? &lockState : 0);
  if( rc==SQLITE_OK ){
    rc = csRefreshIfChangedLockedEx(cs, &changed,
                                    haveLockState ? &lockState : 0);
  }
  if( rc!=SQLITE_OK ){
    cs->lockDepth = 0;
    cs->bTailVerifiedUnderLock = 0;
    csFileUnlockKeepOpen(CS_GRAPH_LOCK(cs), 0);
    if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
    return rc;
  }
  if( pChanged ) *pChanged = changed;
  if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
  return SQLITE_OK;
}

int chunkStoreLockAndRefresh(ChunkStore *cs){
  return chunkStoreLockAndRefreshChanged(cs, 0);
}

void chunkStoreUnlock(ChunkStore *cs){
  if( cs->pLockMutex ) sqlite3_mutex_enter(cs->pLockMutex);
  if( cs->lockDepth > 0 && --cs->lockDepth == 0 ){
    sqlite3_file *pPub = cs->pDeferredPubUnlock;
    cs->pDeferredPubUnlock = 0;
    cs->bTailVerifiedUnderLock = 0;
    if( csFileLockHeld(CS_GRAPH_LOCK(cs)) ){
      csFileUnlockKeepOpen(CS_GRAPH_LOCK(cs), pPub);
    }else if( pPub ){
      sqlite3OsUnlock(pPub, SQLITE_LOCK_NONE);
    }
  }
  if( cs->pLockMutex ) sqlite3_mutex_leave(cs->pLockMutex);
}

static int csMovedFileMatchesRefs(
  ChunkStore *cs, ChunkStore *pSrc, const BranchRef *aBranches, int nBranches,
  const ProllyHash *pCommittedRefsHash, int *pIsOurs
){
  ChunkStore cand;
  ProllyHash from, to;
  int acquired = 0, lockBusy = 0, lockUnavailable = 0, valid = 0, rc;
  *pIsOurs = 0;
  if( cs->isMemory || cs->isBuffer || cs->file.pFile==0 ) return SQLITE_OK;
  if( cs->file.zFilename==0 || cs->file.zFilename[0]==0 ) return SQLITE_OK;
  if( cs->file.iFileSize<=0 ){ *pIsOurs = 1; return SQLITE_OK; }

  rc = csLockForReplacementProof(cs, &acquired);
  /* A peer holding the lock or an unwritable lock sidecar/directory only
  ** blocks the replacement-proof record; branch/ancestor matching reads the
  ** candidate as any fresh read-only open does. */
  if( rc==SQLITE_BUSY ){
    lockBusy = 1;
    rc = SQLITE_OK;
  }else if( (rc & 0xff)==SQLITE_READONLY
         || (rc & 0xff)==SQLITE_CANTOPEN
         || (rc & 0xff)==SQLITE_PERM ){
    lockUnavailable = 1;
    rc = SQLITE_OK;
  }
  if( rc==SQLITE_OK ){
    rc = csOpenWithOptions(&cand, cs->file.pVfs, cs->file.zFilename,
                           SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                           cs->noReadLock);
  }
  if( rc==SQLITE_OK ){
    rc = csStoreHasAnyBranchTipOrAncestor(pSrc, pCommittedRefsHash, &cand,
                                          aBranches, nBranches, pIsOurs);
    if( rc==SQLITE_OK && !*pIsOurs && lockBusy ){
      rc = SQLITE_BUSY;
    }else if( rc==SQLITE_OK && !*pIsOurs && !lockUnavailable ){
      rc = csReadReplacementProof(cs, &from, &to, &valid);
      if( rc==SQLITE_OK && valid
       && prollyHashCompare(pCommittedRefsHash, &from)==0 ){
        rc = chunkStoreHas(&cand, &to, pIsOurs);
      }
    }
    chunkStoreClose(&cand);
  }
  if( acquired ) chunkStoreUnlock(cs);
  if( rc!=SQLITE_OK ){
    /* OOM and a peer holding the lock are inconclusive; other read failures
    ** are a failed proof. */
    *pIsOurs = 0;
    if( rc!=SQLITE_NOMEM && rc!=SQLITE_IOERR_NOMEM && rc!=SQLITE_BUSY ){
      rc = SQLITE_OK;
    }
  }
  return rc;
}

/* Proof the path still holds our DB: candidate contains one of our branch
** tips (or an ancestor commit from our held store) or the sanctioned
** replacement proof. Empty files are never moved. Working-set roots are not
** proof — a peer WS advance lets GC sweep the one we remember. No proof:
** upstream read-only. */
static int csMovedFileIsOurs(ChunkStore *cs, int *pIsOurs){
  /* A commit detaches its local refs across the lock; they are still ours. */
  if( cs->pDetachedRefs ){
    return csMovedFileMatchesRefs(cs, cs, cs->pDetachedRefs->aBranches,
                                  cs->pDetachedRefs->nBranches,
                                  &cs->refs.committedRefsHash, pIsOurs);
  }
  return csMovedFileMatchesRefs(cs, cs, cs->refs.aBranches, cs->refs.nBranches,
                                &cs->refs.committedRefsHash, pIsOurs);
}

/* A peer's amend or reset followed by GC sweeps every tip we remember.
** The tips it moved to were appended to the file we still hold open, so
** inspect that tail in a temporary store and retry the proof. */
static int csMovedFileIsOursAfterTail(ChunkStore *cs, int *pIsOurs){
  ChunkStore tail;
  i64 heldSize = 0;
  int rc = csMovedFileIsOurs(cs, pIsOurs);
  if( rc!=SQLITE_OK || *pIsOurs ) return rc;
  if( cs->file.pFile==0 ) return SQLITE_OK;
  rc = sqlite3OsFileSize(cs->file.pFile, &heldSize);
  if( rc!=SQLITE_OK || heldSize<=cs->file.iFileSize ) return rc;
  rc = csReplayWalTailIntoTemp(cs, &tail);
  if( rc==SQLITE_MISMATCH ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(&tail.refs.refsHash, &cs->refs.committedRefsHash)!=0 ){
    rc = csMovedFileMatchesRefs(cs, &tail, tail.refs.aBranches,
                                tail.refs.nBranches,
                                &tail.refs.refsHash, pIsOurs);
  }
  tail.file.pFile = 0;
  memset(&tail.index, 0, sizeof(tail.index));
  chunkStoreClose(&tail);
  return rc;
}

i64 csMinExpectedFileSize(const ChunkStore *cs){
  if( cs->wal.nWalData > 0 ){
    return cs->wal.iWalOffset + cs->wal.nWalData;
  }
  return cs->file.iFileSize;
}

#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
/* WASM replaces the file in place so HAS_MOVED stays 0; verify the committed
** manifest or tail root still matches memory. */
int csDiskManifestMatches(ChunkStore *cs, int *pMatches){
  int rc;

  *pMatches = 1;
  if( cs->isMemory || cs->isBuffer || cs->file.pFile==0 ) return SQLITE_OK;
  if( cs->file.iFileSize<=0 || cs->wal.iWalOffset<=0 ) return SQLITE_OK;
  if( cs->staging.nRecentUncommitted>0 ) return SQLITE_OK;
  rc = csVerifyWalTailPrefixEx(cs, &cs->refs.committedRefsHash, 0, 1);
  if( rc==SQLITE_MISMATCH ){
    *pMatches = 0;
    return SQLITE_OK;
  }
  return rc;
}
#endif

/* *pMovedAdopt distinguishes "the inode at our path changed and the new
** file proved to be ours" (or in-place replacement/shrink) from same-file
** growth: adoption must reload, never ingest a tail through the stale view. */
static int csDetectExternalChanges(
  ChunkStore *cs,
  int *pChanged,
  int *pMovedAdopt,
  const DoltliteFileState *pPreState
){
  DoltliteFileState fileState;
  int bMoved = 0;
  int haveFileState = 0;
  int rc;

  *pChanged = 0;
  if( pMovedAdopt ) *pMovedAdopt = 0;
  if( cs->isMemory || cs->isBuffer ) return SQLITE_OK;

  if( cs->file.pFile==0 ){
    int exists = 0;
    rc = sqlite3OsAccess(cs->file.pVfs, cs->file.zFilename,
                         SQLITE_ACCESS_EXISTS, &exists);
    if( rc!=SQLITE_OK ) return rc;
    if( exists ){
      i64 mainSize = 0;
      rc = csFileSizeByName(cs->file.pVfs, cs->file.zFilename, &mainSize);
      if( rc!=SQLITE_OK ) return rc;
      if( mainSize > 0 ){
        *pChanged = 1;
      }
    }
    return SQLITE_OK;
  }

  if( pPreState ){
    fileState = *pPreState;
    bMoved = fileState.bMoved;
    haveFileState = fileState.iFileSize>=0;
  }else{
    memset(&fileState, 0, sizeof(fileState));
    fileState.iFileSize = -1;
    rc = sqlite3OsDoltliteFileState(cs->file.pFile, &fileState);
    if( rc==SQLITE_OK ){
      bMoved = fileState.bMoved;
      haveFileState = fileState.iFileSize>=0;
    }else{
      rc = sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED, &bMoved);
      /* A VFS may omit this opcode. That is "not moved", not a failed read. */
      if( rc==SQLITE_NOTFOUND ){
        bMoved = 0;
        rc = SQLITE_OK;
      }
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( bMoved ){
    int bOurs = 0;
    rc = csMovedFileIsOursAfterTail(cs, &bOurs);
    if( rc!=SQLITE_OK ) return rc;
    if( !bOurs ){
      /* Do not reload-by-path (would adopt foreign content). Reads stay on
      ** the open handle; restoring the file resumes writes. */
      cs->movedReadOnly = 1;
      *pChanged = 0;
      return SQLITE_OK;
    }
    cs->movedReadOnly = 0;
    *pChanged = 1;
    if( pMovedAdopt ) *pMovedAdopt = 1;
    return SQLITE_OK;
  }
  cs->movedReadOnly = 0;

  {
    i64 fileSize = fileState.iFileSize;
    i64 minSize = csMinExpectedFileSize(cs);
    if( !haveFileState ){
      rc = sqlite3OsFileSize(cs->file.pFile, &fileSize);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( fileSize < minSize ){
      *pChanged = 1;
      if( pMovedAdopt ) *pMovedAdopt = 1;
    }else if( fileSize > cs->file.iFileSize && fileSize!=cs->iFailedTailEnd ){
      int bRecord = 0;
      rc = csTailHasRecordAtFast(cs, cs->file.iFileSize, fileSize, &bRecord);
      if( rc!=SQLITE_OK ) return rc;
      if( bRecord ){
        int adopted = 0;
        rc = csAdoptMatchingCloseMarker(cs, fileSize, &adopted);
        if( rc!=SQLITE_OK ) return rc;
        if( !adopted ) *pChanged = 1;
      }
    }
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
    if( !*pChanged ){
      int bMatch = 1;
      rc = csDiskManifestMatches(cs, &bMatch);
      if( rc!=SQLITE_OK ) return rc;
      if( !bMatch ){
        *pChanged = 1;
        if( pMovedAdopt ) *pMovedAdopt = 1;
      }
    }
#endif
    if( !*pChanged && csDamageFingerDiffers(cs) ) *pChanged = 1;
    if( cs->lockDepth>0 && !*pChanged && fileSize>=cs->file.iFileSize
     && fileSize!=cs->iFailedTailEnd ){
      cs->bTailVerifiedUnderLock = 1;
      cs->iTailVerifiedSize = fileSize;
    }else{
      cs->bTailVerifiedUnderLock = 0;
    }
  }
  return SQLITE_OK;
}

static int csFileSnapshotUnchanged(ChunkStore *cs){
  DoltliteFileState state;
  int rc;
  if( cs->openPending || cs->bReloadAfterRefsConflict
   || cs->adoptReplacement ) return 0;
  memset(&state, 0, sizeof(state));
  state.iFileSize = -1;
  state.bFastFstat = !cs->movedReadOnly;
  rc = sqlite3OsDoltliteFileState(cs->file.pFile, &state);
  if( rc!=SQLITE_OK || state.bMoved || state.iFileSize<0 ) return 0;
  if( state.iFileSize < csMinExpectedFileSize(cs) ) return 0;
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
  {
    int pending = 0;
    int bMatch = 0;
    if( csWasmReplacementPending(cs, &pending)!=SQLITE_OK || pending ) return 0;
    if( csDiskManifestMatches(cs, &bMatch)!=SQLITE_OK || !bMatch ) return 0;
  }
#endif
  if( state.iFileSize>cs->file.iFileSize ){
    int bRecord = 1;
    if( csTailHasRecordAtFast(cs, cs->file.iFileSize, state.iFileSize,
                              &bRecord)!=SQLITE_OK || bRecord ){
      return 0;
    }
  }
  if( csDamageFingerDiffers(cs) ) return 0;
  cs->movedReadOnly = 0;
  return 1;
}

int chunkStoreSnapshotUnchangedFast(ChunkStore *cs){
  if( cs->isMemory || cs->isBuffer ) return 1;
  if( cs->file.pFile && !cs->noReadLock && cs->lockDepth==0 ){
    return csFileSnapshotUnchanged(cs);
  }
  return 0;
}

static int csRunIfSnapshotChanged(
  ChunkStore *cs,
  int *pChanged,
  int bBusyFails,
  int (*xAction)(ChunkStore*, int*)
){
  CsReadLock readLock = {0, 0};
  int locked = cs->file.pFile && !cs->isBuffer
            && !cs->noReadLock && cs->lockDepth==0;
  int rc, rc2;
  *pChanged = 0;
  if( locked && csFileSnapshotUnchanged(cs) ) return SQLITE_OK;
  if( locked ){
    rc = csReadLock(cs, &readLock);
    if( rc!=SQLITE_OK ){
      csReadUnlock(cs, &readLock);
      return rc==SQLITE_BUSY && !cs->openPending && !bBusyFails
             ? SQLITE_OK : rc;
    }
  }
  rc = xAction(cs, pChanged);
  if( locked ){
    rc2 = csReadUnlock(cs, &readLock);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}

static int csHasExternalChangesLocked(ChunkStore *cs, int *pChanged){
  if( cs->openPending ){
    *pChanged = 1;
    return SQLITE_OK;
  }
  return csDetectExternalChanges(cs, pChanged, 0, 0);
}

int chunkStoreHasExternalChanges(ChunkStore *cs, int *pChanged){
  return csRunIfSnapshotChanged(cs, pChanged, 0, csHasExternalChangesLocked);
}

/* The store is append-only between compactions: when the file only grew
** and our sealed tail root or compacted header is still byte-intact,
** ingest just the new records instead of reopening the whole store. Any doubt falls back to
** the full reload. */
static int csIncrementalTailRefresh(ChunkStore *cs){
  int rc;

  rc = csScrubFailedRoot(cs);
  if( rc!=SQLITE_OK ) return rc;

  if( cs->staging.nPending>0 || cs->staging.nRecentUncommitted>0
   || cs->bRefsStale || cs->movedReadOnly || cs->corruptMidStream
   || cs->notADatabase || cs->file.pFile==0
   || cs->wal.iWalOffset<=0
   || (cs->wal.nWalData!=0
       && cs->wal.nWalData < (i64)(1 + CHUNK_MANIFEST_SIZE))
   || prollyHashCompare(&cs->refs.refsHash,
                        &cs->refs.committedRefsHash)!=0 ){
    return SQLITE_MISMATCH;
  }

  rc = csVerifyWalTailPrefix(cs, &cs->refs.refsHash);
  if( rc!=SQLITE_OK ) return rc;

  rc = csReplayWalTail(cs, cs->file.iFileSize);
  if( rc!=SQLITE_OK ) return rc;
  if( cs->wal.recoveredMidStream ){
    cs->corruptMidStream = 1;
    csCaptureDamageFinger(cs);
  }
  csMarkRefsCommitted(cs);
  cs->bTailTrusted = 0;
  cs->bTailVerifiedUnderLock = 0;
  cs->nTailStreak = 0;
  if( cs->corruptMidStream ) return SQLITE_OK;

  /* Fold a grown recent set into the eager index in memory: a sorted
  ** merge every few thousand commits, instead of reopening the store.
  ** Benign: the refresh already succeeded and a failed fold leaves the
  ** recent set intact for the next attempt. */
  if( cs->staging.nRecent>4096 && cs->staging.nPending==0 ){
    int i;
    sqlite3BeginBenignMalloc();
    rc = SQLITE_OK;
    for(i=0; i<cs->staging.nRecent && rc==SQLITE_OK; i++){
      rc = csGrowPending(cs);
      if( rc==SQLITE_OK ){
        cs->staging.aPending[cs->staging.nPending++] =
            cs->staging.aRecent[i];
      }
    }
    if( rc==SQLITE_OK ){
      ChunkIndexEntry *aMerged = 0;
      int nMerged = 0;
      rc = csMergeIndex(cs, &aMerged, &nMerged);
      if( rc==SQLITE_OK ){
        csIndexReplaceMergedEntries(&cs->index, aMerged, nMerged);
        cs->staging.nRecent = 0;
        csRecentHTClear(cs);
      }
    }
    cs->staging.nPending = 0;
    csPendHTReset(cs);
    sqlite3EndBenignMalloc();
  }
  return SQLITE_OK;
}

static int csRefreshIfChanged(ChunkStore *cs, int *pChanged,
                              const DoltliteFileState *pPreState){
  int rc;
  int bChanged = 0;
  int bMovedAdopt = 0;
  if( cs->isMemory || cs->isBuffer ){
    *pChanged = 0;
    return SQLITE_OK;
  }
  *pChanged = 0;
  /* Caller installed this path; adopt it. Heuristic detect cannot bless
  ** foreign content. */
  if( cs->adoptReplacement ){
    rc = csReloadFromDisk(cs);
    if( rc!=SQLITE_OK ) return rc;
    cs->adoptReplacement = 0;
    cs->movedReadOnly = 0;
    *pChanged = 1;
    return SQLITE_OK;
  }
  if( cs->snapshotPinned ) return SQLITE_OK;
  if( cs->openPending || cs->bReloadAfterRefsConflict ){
    rc = csReloadFromDisk(cs);
    if( rc!=SQLITE_OK ) return rc;
    cs->openPending = 0;
    cs->bReloadAfterRefsConflict = 0;
    *pChanged = 1;
    return SQLITE_OK;
  }
  rc = csDetectExternalChanges(cs, &bChanged, &bMovedAdopt, pPreState);
  if( rc!=SQLITE_OK ) return rc;
  if( !bChanged ) return SQLITE_OK;

  if( cs->lockDepth==0 && !bMovedAdopt ){
    rc = csIncrementalTailRefresh(cs);
    if( rc==SQLITE_OK ){
      *pChanged = 1;
      return SQLITE_OK;
    }
    /* MISMATCH = not eligible, take the full reload. A real failure
    ** (NOMEM, IOERR) already rolled back and must surface: the reload
    ** would absorb an injected fault and report success. */
    if( rc!=SQLITE_MISMATCH ) return rc;
  }

  rc = csReloadFromDisk(cs);
  if( rc!=SQLITE_OK ) return rc;
  *pChanged = 1;
  return SQLITE_OK;
}

static int csRefreshIfChangedLockedEx(ChunkStore *cs, int *pChanged,
                                      const DoltliteFileState *pPreState){
  int rc = SQLITE_OK;
  int nTry;
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
  {
    int pending = 0;
    rc = csWasmReplacementPending(cs, &pending);
    if( rc==SQLITE_OK && pending ) rc = SQLITE_BUSY_RECOVERY;
  }
  if( rc==SQLITE_OK )
#endif
  rc = csRefreshIfChanged(cs, pChanged, pPreState);
  /* As at open: an unlocked reader raced a writer's tail trim. */
  for(nTry=1; rc==SQLITE_IOERR_SHORT_READ && cs->noReadLock
              && nTry<CS_NOLOCK_READ_RETRIES; nTry++){
    rc = csRefreshIfChanged(cs, pChanged, 0);
  }
  if( rc==SQLITE_OK && *pChanged ) cs->refreshGen++;
  return rc;
}

static int csRefreshIfChangedLocked(ChunkStore *cs, int *pChanged){
  return csRefreshIfChangedLockedEx(cs, pChanged, 0);
}

int chunkStoreRefreshIfChanged(ChunkStore *cs, int *pChanged){
  return csRunIfSnapshotChanged(cs, pChanged, 0, csRefreshIfChangedLocked);
}

/* A statement that answers from the old snapshot while a publishing writer
** holds the read lock off misses rows already acknowledged to the writer. */
int chunkStoreRefreshIfChangedOrBusy(ChunkStore *cs, int *pChanged){
  return csRunIfSnapshotChanged(cs, pChanged, 1, csRefreshIfChangedLocked);
}

static int csForceReloadUnpinned(ChunkStore *cs, int bAdoptAll){
  int rc;
  int wasPinned;
  if( cs->isMemory || cs->isBuffer ) return SQLITE_OK;
  /* Moved-file check declined this: reload-by-path would adopt a foreign
  ** store while the catalog stays ours. GC never latches this. */
  if( cs->movedReadOnly ) return SQLITE_READONLY;
  /* Only the outermost lock holder reloads; inner holders keep the outer view. */
  if( cs->lockDepth != 1 + cs->nOuterLockHold ) return SQLITE_OK;
  if( bAdoptAll ){
    if( cs->staging.nRecentUncommitted>0 ) return SQLITE_BUSY_SNAPSHOT;
    /* Same sealed tail and no local ref edit: nothing to adopt. */
    if( csDiskStateMatchesMemory(cs)
     && prollyHashCompare(&cs->refs.refsHash,
                          &cs->refs.committedRefsHash)==0 ){
      return SQLITE_OK;
    }
  }else{
    /* Skip a no-op WAL replay when the tail root still matches. Uncommitted
    ** appends fall through so reload still reports SQLITE_BUSY_SNAPSHOT. */
    if( cs->staging.nRecentUncommitted==0 && csDiskStateMatchesMemory(cs) ){
      return SQLITE_OK;
    }
  }
  /* VC writes need on-disk tips even under a pinned snapshot. */
  wasPinned = cs->snapshotPinned;
  cs->snapshotPinned = 0;
  rc = bAdoptAll ? csReloadFromDisk(cs)
                 : csReloadFromDiskPreservingLocalRefs(cs);
  cs->snapshotPinned = wasPinned;
  return rc;
}

int chunkStoreForceRefresh(ChunkStore *cs){
  return csForceReloadUnpinned(cs, 0);
}

int chunkStoreAdoptDiskState(ChunkStore *cs){
  return csForceReloadUnpinned(cs, 1);
}

static int csReloadFromDisk(ChunkStore *cs){
  ChunkStore tmp;
  ChunkStoreReloadState saved;
  char *zOldFilename;
  int rc;
  /* The command holding the lock is the only writer, so disk is its start
  ** state; reloading would drop what it has staged to publish. */
  if( cs->bPublishDeferred ) return SQLITE_OK;
  rc = csScrubFailedRoot(cs);
  if( rc!=SQLITE_OK ) return rc;
  if( cs->staging.nRecentUncommitted > 0 ){
    return SQLITE_BUSY_SNAPSHOT;
  }
  /* No OPEN_CREATE: a vacated path must fail, not become an empty store.
  ** Match the connection's read-only bit so a RO handle is not reopened RW. */
  {
    int openFlags = SQLITE_OPEN_MAIN_DB;
    if( cs->readOnly ) openFlags |= SQLITE_OPEN_READONLY;
    else openFlags |= SQLITE_OPEN_READWRITE;
    rc = csOpenWithOptions(&tmp, cs->file.pVfs, cs->file.zFilename,
                           openFlags, cs->noReadLock);
  }
  if( rc!=SQLITE_OK ) return rc;

  /* Deferred NOTADB and header-CORRUPT opens succeed; reload must not adopt
  ** a short, garbage, or damaged file as an empty store. Mid-stream WAL
  ** damage still reloads: its recovered prefix is what gc needs to name the
  ** missing chunk. */
  if( tmp.notADatabase ){
    chunkStoreClose(&tmp);
    return SQLITE_NOTADB;
  }
  if( tmp.corruptHeader ){
    chunkStoreClose(&tmp);
    return SQLITE_CORRUPT;
  }

  /* Reload must not replace a writable store with a fallback read-only one. */
  if( tmp.readOnly && !cs->readOnly ){
    chunkStoreClose(&tmp);
    return SQLITE_BUSY;
  }

  {
    int keepReadOnly = cs->readOnly;
    csIndexReleaseShared(&cs->index);
    csCaptureReloadState(cs, &saved);
    csAdoptOpenedStoreState(cs, &tmp);
    cs->readOnly = keepReadOnly;
  }

  /* pFile->zPath aliases zFilename; keep each filename with its file. */
  zOldFilename = cs->file.zFilename;
  cs->file.zFilename = tmp.file.zFilename;
  tmp.file.zFilename = 0;

  csFreeReloadState(&saved);
  sqlite3_free(zOldFilename);
  chunkStoreClose(&tmp);
  cs->reloadGen++;
  cs->openPending = 0;
  cs->bTailTrusted = 0;
  cs->bTailVerifiedUnderLock = 0;
  cs->nTailStreak = 0;

  if( !cs->readOnly && !cs->corruptMidStream
   && cs->lockDepth>0 ){
    sqlite3BeginBenignMalloc();
    (void)csReclaimTail(cs);
    sqlite3EndBenignMalloc();
  }

  return SQLITE_OK;
}


#endif
