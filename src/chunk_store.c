

#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "../ext/blake3/blake3.h"
#include <sys/stat.h>
#if SQLITE_OS_WIN
#include "os_win.h"
#endif

/* Custom/WASM VFSes cap xRead at 64 KiB; native Unix handles larger slices. */
#define CS_IO_SLICE 65536
#define CS_READ_SLICE_LARGE (256*1024)
int csReadSlicedFile(sqlite3_file *pFile, void *pBuf, i64 nByte, i64 iOff){
  u8 *p = (u8*)pBuf;
  int maxSlice;
  if( nByte > 0 && csEofWinRead(pFile, pBuf, nByte, iOff) ) return SQLITE_OK;
  maxSlice = (nByte > CS_IO_SLICE && csMaxWriteSlice(pFile) > CS_IO_SLICE)
           ? CS_READ_SLICE_LARGE : CS_IO_SLICE;
  while( nByte > 0 ){
    int n = nByte > maxSlice ? maxSlice : (int)nByte;
    int rc = sqlite3OsRead(pFile, p, n, iOff);
    if( rc != SQLITE_OK ) return rc;
    p += n; iOff += n; nByte -= n;
  }
  return SQLITE_OK;
}
int csReadSliced(ChunkStore *cs, void *pBuf, i64 nByte, i64 iOff){
  return csReadSlicedFile(cs->file.pFile, pBuf, nByte, iOff);
}

#if CHUNK_STORE_LE_PACKING
typedef char chunk_index_entry_size_check[
  (sizeof(ChunkIndexEntry) == CHUNK_INDEX_ENTRY_SIZE) ? 1 : -1
];
#endif

int chunkStoreValidateWorkingSetBlob(const u8 *data, int nData){
  int nExpected;
  if( !data || nData<1 ) return SQLITE_CORRUPT;
  switch( data[0] ){
    case WS_FORMAT_VERSION_V2: nExpected = WS_TOTAL_SIZE_V2; break;
    case WS_FORMAT_VERSION_V3: nExpected = WS_TOTAL_SIZE_V3; break;
    case WS_FORMAT_VERSION_V4: nExpected = WS_TOTAL_SIZE_V4; break;
    case WS_FORMAT_VERSION_V5: nExpected = WS_TOTAL_SIZE; break;
    default: return SQLITE_CORRUPT;
  }
  return nData==nExpected ? SQLITE_OK : SQLITE_CORRUPT;
}


int csOpenFile(sqlite3_vfs *pVfs, const char *zPath, sqlite3_file **ppFile,
               int flags, int *pOutFlags){
  int outFlags = 0, rc = sqlite3OsOpenMalloc(pVfs, zPath, ppFile, flags, &outFlags);
  if( pOutFlags ) *pOutFlags = outFlags;
  return rc;
}

int csFileSizeByName(sqlite3_vfs *pVfs, const char *zPath, i64 *pSize){
  sqlite3_file *pFile = 0;
  int rc;
  *pSize = 0;
  rc = csOpenFile(pVfs, zPath, &pFile, SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3OsFileSize(pFile, pSize);
  sqlite3OsCloseFree(pFile);
  return rc;
}

static int csHostStat(const char *zPath, struct stat *pOut){
  struct stat st;
  if( stat(zPath, &st)!=0 ) return 0;
  *pOut = st;
  return 1;
}

/* xAccess reports a 0-byte regular file as absent. Distinguish that from a
** missing path without xOpen: a failed open is logged by the VFS, including
** wrapper VFSes, even when this connection goes on to create the database.
** Never open a descriptor here: closing one releases every POSIX lock this
** process holds on the file, including another connection's. */
int chunkStoreHostFileIsZero(const char *zPath){
  struct stat st;
  if( !csHostStat(zPath, &st) ) return 0;
  return (st.st_mode & S_IFMT)==S_IFREG && st.st_size==0;
}

int chunkStoreHostFileIsShort(const char *zPath, i64 nMin){
  struct stat st;
  if( !csHostStat(zPath, &st) ) return 0;
  return (st.st_mode & S_IFMT)==S_IFREG && st.st_size>0 && st.st_size<nMin;
}

#if SQLITE_OS_WIN
static HANDLE csWinOpenMetaHandle(const char *zPath){
  int nWide;
  WCHAR *wPath = 0;
  HANDLE h = INVALID_HANDLE_VALUE;
  int i;

  if( !zPath || !zPath[0] ) return INVALID_HANDLE_VALUE;
  nWide = MultiByteToWideChar(CP_UTF8, 0, zPath, -1, NULL, 0);
  if( nWide<=1 ) return INVALID_HANDLE_VALUE;
  wPath = (WCHAR*)sqlite3_malloc64((sqlite3_uint64)nWide * sizeof(WCHAR));
  if( !wPath ) return INVALID_HANDLE_VALUE;
  if( MultiByteToWideChar(CP_UTF8, 0, zPath, -1, wPath, nWide)<=0 ){
    sqlite3_free(wPath);
    return INVALID_HANDLE_VALUE;
  }
  for(i=0; wPath[i]; i++){
    if( wPath[i]==L'/' ) wPath[i] = L'\\';
  }
  h = CreateFileW(wPath, 0,
                  FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                  NULL, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
  if( h==INVALID_HANDLE_VALUE
   && !(wPath[0]==L'\\' && wPath[1]==L'\\'
        && (wPath[2]==L'?' || wPath[2]==L'.') && wPath[3]==L'\\') ){
    int nLen = nWide - 1;
    if( nLen>=MAX_PATH ){
      int bUnc = (wPath[0]==L'\\' && wPath[1]==L'\\');
      int nPrefix = bUnc ? 8 : 4;
      int nSkip = bUnc ? 2 : 0;
      WCHAR *wLong = (WCHAR*)sqlite3_malloc64(
          (sqlite3_uint64)(nPrefix + (nLen - nSkip) + 1) * sizeof(WCHAR));
      if( wLong ){
        memcpy(wLong, bUnc ? L"\\\\?\\UNC\\" : L"\\\\?\\",
               (size_t)nPrefix * sizeof(WCHAR));
        memcpy(wLong + nPrefix, wPath + nSkip,
               (size_t)(nLen - nSkip + 1) * sizeof(WCHAR));
        h = CreateFileW(wLong, 0,
                        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                        NULL, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, NULL);
        sqlite3_free(wLong);
      }
    }
  }
  sqlite3_free(wPath);
  return h;
}
#endif

static int csHostPathsAreSameFile(const char *zA, const char *zB){
#if SQLITE_OS_WIN
  HANDLE hA = csWinOpenMetaHandle(zA);
  HANDLE hB;
  BY_HANDLE_FILE_INFORMATION infoA, infoB;
  int same = 0;
  if( hA==INVALID_HANDLE_VALUE ) return 0;
  hB = csWinOpenMetaHandle(zB);
  if( hB!=INVALID_HANDLE_VALUE ){
    if( GetFileInformationByHandle(hA, &infoA)
     && GetFileInformationByHandle(hB, &infoB) ){
      same = (infoA.dwVolumeSerialNumber==infoB.dwVolumeSerialNumber
           && infoA.nFileIndexHigh==infoB.nFileIndexHigh
           && infoA.nFileIndexLow==infoB.nFileIndexLow);
    }
    CloseHandle(hB);
  }
  CloseHandle(hA);
  return same;
#else
  struct stat stA, stB;
  if( csHostStat(zA, &stA) && csHostStat(zB, &stB) ){
    return stA.st_dev==stB.st_dev && stA.st_ino==stB.st_ino;
  }
  return 0;
#endif
}

int chunkStoreDupFilenameDoubleNul(const char *z, char **pzOut){
  int n = (int)strlen(z);
  char *p = (char*)sqlite3_malloc(n + 2);
  if( !p ) return SQLITE_NOMEM;
  memcpy(p, z, n);
  p[n] = '\0';
  p[n + 1] = '\0';
  *pzOut = p;
  return SQLITE_OK;
}

int chunkStoreCanonicalFilename(
  sqlite3_vfs *pVfs, const char *zFilename, char **pzOut, int flags
){
  char aStack[513];
  int nPath, rc;
  char *zFull;
  *pzOut = 0;
  assert( pVfs!=0 );
  nPath = pVfs->mxPathname + 1;
  if( nPath <= (int)sizeof(aStack) ){
    zFull = aStack;
  }else{
    zFull = (char*)sqlite3_malloc(nPath);
    if( !zFull ) return SQLITE_NOMEM;
  }
  rc = sqlite3OsFullPathname(pVfs, zFilename, nPath, zFull);
#if SQLITE_OS_WIN
  if( rc==SQLITE_OK || rc==SQLITE_OK_SYMLINK ){
    if( !(zFull[0]=='\\' && zFull[1]=='\\'
       && (zFull[2]=='?' || zFull[2]=='.') && zFull[3]=='\\') ){
      char *z = zFull;
      while( *z ){ if( *z=='\\' ) *z = '/'; z++; }
    }
  }
#endif
  /* pagerOpen: OK_SYMLINK means a symlink; SQLITE_OPEN_NOFOLLOW refuses. */
  if( rc==SQLITE_OK_SYMLINK ){
    if( flags & SQLITE_OPEN_NOFOLLOW ){
      if( zFull!=aStack ) sqlite3_free(zFull);
      return SQLITE_CANTOPEN_SYMLINK;
    }
    rc = SQLITE_OK;
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreDupFilenameDoubleNul(zFull, pzOut);
  }
  if( zFull!=aStack ) sqlite3_free(zFull);
  return rc;
}

int chunkStorePathsAreSameFile(
  sqlite3_vfs *pLocalVfs, const char *zLocalPath,
  sqlite3_vfs *pRemoteVfs, const char *zRemotePath, int *pbSame
){
  char *zLocalCanon = 0, *zRemoteCanon = 0;
  int rc;
  *pbSame = 0;
  if( !pLocalVfs || !pRemoteVfs || !zLocalPath || !zLocalPath[0]
   || !zRemotePath || !zRemotePath[0] ){
    return SQLITE_OK;
  }
  rc = chunkStoreCanonicalFilename(pLocalVfs, zLocalPath, &zLocalCanon, 0);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ) return rc;
  if( rc!=SQLITE_OK ) return SQLITE_OK;
  rc = chunkStoreCanonicalFilename(pRemoteVfs, zRemotePath, &zRemoteCanon, 0);
  if( rc==SQLITE_OK ){
#if SQLITE_OS_WIN
    *pbSame = sqlite3_stricmp(zLocalCanon, zRemoteCanon)==0;
#else
    *pbSame = strcmp(zLocalCanon, zRemoteCanon)==0;
#endif
    if( !*pbSame ) *pbSame = csHostPathsAreSameFile(zLocalCanon, zRemoteCanon);
  }else if( rc!=SQLITE_NOMEM && rc!=SQLITE_IOERR_NOMEM ){
    rc = SQLITE_OK;
  }
  sqlite3_free(zLocalCanon);
  sqlite3_free(zRemoteCanon);
  return rc;
}

int chunkStorePathIsDirectory(sqlite3_vfs *pVfs, const char *zPath, int *pIsDir){
  *pIsDir = 0;
  if( sqlite3IsDoltliteSharedMemVfs(pVfs) ) return SQLITE_OK;
  return sqlite3OsDoltlitePathIsDirectory(zPath, pIsDir);
}

int chunkStoreProbeFile(
  sqlite3_vfs *pVfs, const char *zFilename, int vfsFlags,
  int bKnownExists, u8 *aBuf, int nBuf, int *pRead,
  ChunkStoreProbedOpen *pKeep
){
  sqlite3_file *pFile = 0;
  int exists = bKnownExists ? 1 : 0, isDir = 0, outFlags = 0;
  int wantRO = pKeep ? ((vfsFlags & SQLITE_OPEN_READONLY)!=0) : 1;
  int openFlags = (wantRO ? SQLITE_OPEN_READONLY : SQLITE_OPEN_READWRITE)
                | SQLITE_OPEN_MAIN_DB | (vfsFlags & SQLITE_OPEN_NOFOLLOW);
  char *zProbe = 0;
  int rc;

  *pRead = 0;
  if( !zFilename || zFilename[0]=='\0' || strcmp(zFilename, ":memory:")==0
   || (pKeep && (vfsFlags & SQLITE_OPEN_MEMORY)!=0) ){
    return SQLITE_OK;
  }
  if( !pVfs && !(pVfs = sqlite3_vfs_find(0)) ) return SQLITE_OK;
  if( !bKnownExists ){
    rc = sqlite3OsAccess(pVfs, zFilename, SQLITE_ACCESS_EXISTS, &exists);
    if( rc!=SQLITE_OK ) return rc;
    if( !exists ){
      if( pKeep ){ pKeep->bKnownExists = 1; pKeep->exists = 0; }
      return SQLITE_OK;
    }
  }
  if( wantRO ){
    rc = chunkStorePathIsDirectory(pVfs, zFilename, &isDir);
    if( rc!=SQLITE_OK || isDir ) return rc;
  }
#if defined(__APPLE__) && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
  if( pKeep && bKnownExists && (vfsFlags & SQLITE_OPEN_NOFOLLOW)==0
   && pVfs->zName && strcmp(pVfs->zName, "unix")==0 ){
    size_t nFn = strlen(zFilename);
    if( nFn < 512 ){
      char aTmp[514];
      memcpy(aTmp, zFilename, nFn);
      aTmp[nFn] = '\0'; aTmp[nFn + 1] = '\0';
      rc = sqlite3OsOpenMalloc(pVfs, aTmp, &pFile, openFlags, &outFlags);
      if( rc!=SQLITE_OK ){
        if( pFile ){ sqlite3OsCloseFree(pFile); pFile = 0; }
        if( (rc & 0xff)!=SQLITE_CANTOPEN ) return rc;
      }else if( !doltliteOsCanonicalizeOpenFile(pFile, &zProbe) ){
        sqlite3OsCloseFree(pFile);
        pFile = 0;
      }
    }
  }
#endif
  if( !pFile ){
    rc = chunkStoreCanonicalFilename(pVfs, zFilename, &zProbe, pKeep ? vfsFlags : 0);
    if( rc!=SQLITE_OK ) return rc;
    /* zProbe must outlive close: unixClose logs pFile->zPath. */
    rc = sqlite3OsOpenMalloc(pVfs, zProbe, &pFile, openFlags, &outFlags);
    if( rc!=SQLITE_OK ){
      if( pFile ) sqlite3OsCloseFree(pFile);
      sqlite3_free(zProbe);
      return rc;
    }
  }
  rc = sqlite3OsRead(pFile, aBuf, nBuf, 0);
  if( rc==SQLITE_OK ){
    *pRead = 1;
    if( pKeep && nBuf>=CHUNK_MANIFEST_SIZE ){
      memcpy(pKeep->aManifest, aBuf, CHUNK_MANIFEST_SIZE);
      pKeep->bHaveManifest = 1;
    }
  }else if( rc==SQLITE_IOERR_SHORT_READ && nBuf>16 ){
    i64 sz = 0;
    if( sqlite3OsFileSize(pFile, &sz)==SQLITE_OK && sz>=16 ) *pRead = 1;
  }
  if( (rc==SQLITE_OK || rc==SQLITE_IOERR_SHORT_READ) && pKeep ){
    pKeep->zCanonical = zProbe;
    pKeep->pFile = pFile;
    pKeep->bKnownExists = 1;
    pKeep->exists = 1;
    pKeep->bReadOnly = wantRO || (outFlags & SQLITE_OPEN_READONLY)!=0;
    return SQLITE_OK;
  }
  sqlite3OsCloseFree(pFile);
  sqlite3_free(zProbe);
  return rc==SQLITE_IOERR_SHORT_READ ? SQLITE_OK : rc;
}

int chunkStoreReadFileHeader(sqlite3_vfs *pVfs, const char *zFilename,
                             u8 *aBuf, int nBuf, int *pRead){
  return chunkStoreProbeFile(pVfs, zFilename, SQLITE_OPEN_READONLY, 0, aBuf, nBuf, pRead, 0);
}

int csSyncFile(ChunkStore *cs){
  if( cs->noSync ) return SQLITE_OK;
  return sqlite3OsSync(cs->file.pFile, cs->fullFsync ? SQLITE_SYNC_FULL : SQLITE_SYNC_NORMAL);
}

int csClampedSectorSize(sqlite3_file *pFile){
  int sz = pFile ? sqlite3OsSectorSize(pFile) : CS_MIN_SECTOR_SIZE;
  if( sz < CS_MIN_SECTOR_SIZE ) sz = CS_MIN_SECTOR_SIZE;
  if( sz > CS_MAX_SECTOR_SIZE ) sz = CS_MAX_SECTOR_SIZE;
  return sz;
}

i64 csAlignUpSector(i64 off, int sectorSize){
  if( sectorSize > 1 ){
    i64 rem = off % sectorSize;
    if( rem != 0 ) off += sectorSize - rem;
  }
  return off;
}

static int csZeroTailProbeSize(sqlite3_file *pFile){
  int sz = csClampedSectorSize(pFile);
  return sz < CS_ZERO_TAIL_PROBE ? CS_ZERO_TAIL_PROBE : sz;
}

static int csBufHasNonZero(const u8 *p, int n){
  int i = 0;
  for( ; i+8<=n; i+=8 ){ u64 w; memcpy(&w, p + i, 8); if( w!=0 ) return 1; }
  for( ; i<n; i++ ){ if( p[i]!=0 ) return 1; }
  return 0;
}

/* Every record starts with a nonzero tag at the logical end, or at the next
** sector boundary for a writer that pads its batches. Zeros through that
** boundary mean nothing was appended and the rest is an unused tail. */
int csTailHasRecordAt(ChunkStore *cs, i64 iOff, i64 physSize, int *pHas){
  u8 a[CS_ZERO_TAIL_PROBE];
  int probe = csZeroTailProbeSize(cs->file.pFile);
  i64 iEnd = iOff + (probe - 1), iCur = iOff;
  iEnd = iEnd - (iEnd % probe) + 1;
  *pHas = 0;
  if( physSize<=iOff ) return SQLITE_OK;
  if( iEnd>physSize ) iEnd = physSize;
  while( iCur<iEnd ){
    int n = (int)MIN(iEnd - iCur, (i64)sizeof(a)), shortRead = 0;
    int rc = sqlite3OsRead(cs->file.pFile, a, n, iCur);
    if( rc==SQLITE_IOERR_SHORT_READ ){ shortRead = 1; rc = SQLITE_OK; }
    if( rc!=SQLITE_OK ) return rc;
    if( csBufHasNonZero(a, n) ){ *pHas = 1; return SQLITE_OK; }
    if( shortRead ) break;
    iCur += n;
  }
  return SQLITE_OK;
}
int csWalkWalTail(
  ChunkStore *cs, i64 iFrom, i64 iEnd, int sectorSize, int bValidateManifest,
  int bStopAtFirstRoot, int *pHasRoot, i64 *pLastRootEnd
){
  u8 aRec[1 + CHUNK_MANIFEST_SIZE];
  i64 iPos = iFrom;
  int bSkipped = 0;
  if( pHasRoot ) *pHasRoot = 0;
  while( iPos < iEnd ){
    int n = (int)MIN(iEnd - iPos, (i64)sizeof(aRec));
    i64 iNext;
    int rc = sqlite3OsRead(cs->file.pFile, aRec, n, iPos);
    if( rc==SQLITE_IOERR_SHORT_READ ) break;
    if( rc!=SQLITE_OK ) return rc;
    if( aRec[0]==CS_WAL_TAG_CHUNK && n>=CS_WAL_CHUNK_HDR_SIZE ){
      iNext = iPos + CS_WAL_CHUNK_HDR_SIZE + (i64)CS_READ_U32(aRec + CS_WAL_CHUNK_LEN_OFF);
    }else if( aRec[0]==CS_WAL_TAG_ROOT && n==(int)sizeof(aRec)
           && csWalRootRecordValid(cs, aRec, iPos, 1, bValidateManifest) ){
      iNext = iPos + (i64)sizeof(aRec);
      if( pHasRoot ) *pHasRoot = 1;
      if( pLastRootEnd ) *pLastRootEnd = iNext;
      if( bStopAtFirstRoot ) break;
      if( CS_READ_I64(aRec + 1 + CS_MANIFEST_NEXT_OFF_OFF) > iNext ){
        iNext = CS_READ_I64(aRec + 1 + CS_MANIFEST_NEXT_OFF_OFF);
      }
      bSkipped = 0;
    }else if( aRec[0]==0 && sectorSize>1 && !bSkipped && (iPos % sectorSize)!=0 ){
      iNext = csAlignUpSector(iPos, sectorSize); bSkipped = 1;
    }else{ break; }
    if( iNext<=iPos ) break;
    iPos = iNext;
  }
  return SQLITE_OK;
}
int csTailHasSealedRoot(ChunkStore *cs, i64 iFrom, i64 physSize, int sectorSize, int *pHas){
  return csWalkWalTail(cs, iFrom, physSize, sectorSize, 0, 1, pHas, 0);
}
int csTruncateUnsealedTail(ChunkStore *cs, i64 iLogicalEnd, i64 iPhysSize, int bNeedLock){
  int rc;
  if( iPhysSize <= iLogicalEnd ) return SQLITE_OK;
  if( !cs->isBuffer ){
    int bSealed = 0;
    rc = csTailHasSealedRoot(cs, iLogicalEnd, iPhysSize, csClampedSectorSize(cs->file.pFile), &bSealed);
    if( rc!=SQLITE_OK ) return rc;
    if( bSealed ) return SQLITE_BUSY_SNAPSHOT;
    if( bNeedLock && (rc = csOsLockExclusive(cs->file.pFile, 100))!=SQLITE_OK ) return rc;
  }
  rc = sqlite3OsTruncate(cs->file.pFile, iLogicalEnd);
  if( bNeedLock && !cs->isBuffer ){
    int rc2 = sqlite3OsUnlock(cs->file.pFile, SQLITE_LOCK_NONE);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}
int csTailHasRecord(ChunkStore *cs, i64 physSize, int *pHas){
  return csTailHasRecordAt(cs, cs->file.iFileSize, physSize, pHas);
}
int csTailIsZero(ChunkStore *cs, i64 iFrom, i64 iEnd, int *pZero){
  u8 *a;
  int rc = SQLITE_OK;
  *pZero = 0;
  if( iEnd-iFrom > 4*(i64)CS_ZERO_TAIL_MAX_BYTES ) return SQLITE_OK;
  a = sqlite3_malloc(CS_SCAN_WINDOW);
  if( !a ) return SQLITE_NOMEM;
  while( iFrom<iEnd ){
    int n = (int)MIN(iEnd-iFrom, (i64)CS_SCAN_WINDOW);
    rc = sqlite3OsRead(cs->file.pFile, a, n, iFrom);
    if( rc!=SQLITE_OK || csBufHasNonZero(a, n) ) break;
    iFrom += n;
  }
  sqlite3_free(a);
  if( rc==SQLITE_OK && iFrom>=iEnd ) *pZero = 1;
  return rc;
}
int csContentFileSize(ChunkStore *cs, i64 *pSize){
  int bRecord = 0, rc = sqlite3OsFileSize(cs->file.pFile, pSize);
  if( rc==SQLITE_OK && cs->wal.iWalOffset>0 && *pSize>cs->file.iFileSize ){
    rc = csTailHasRecord(cs, *pSize, &bRecord);
    if( rc==SQLITE_OK && !bRecord ) *pSize = cs->wal.iWalOffset + cs->wal.nWalData;
  }
  return rc;
}
void csSerializeManifest(const ChunkStore *cs, u8 *aBuf){
  memset(aBuf, 0, CHUNK_MANIFEST_SIZE);
  CS_WRITE_U32(aBuf + CS_MANIFEST_MAGIC_OFF, CHUNK_STORE_MAGIC);
  CS_WRITE_U32(aBuf + CS_MANIFEST_VERSION_OFF, CHUNK_STORE_VERSION);
  assert( cs->index.nChunks>=0 && (u64)cs->index.nChunks<=0xffffffffu );
  assert( cs->index.nIndexSize>=0 && (u64)cs->index.nIndexSize<=0xffffffffu );
  CS_WRITE_U32(aBuf + CS_MANIFEST_CHUNK_COUNT_OFF, (u32)cs->index.nChunks);
  CS_WRITE_I64(aBuf + CS_MANIFEST_INDEX_OFFSET_OFF, cs->index.iIndexOffset);
  CS_WRITE_U32(aBuf + CS_MANIFEST_INDEX_SIZE_OFF, (u32)cs->index.nIndexSize);
  CS_WRITE_I64(aBuf + CS_MANIFEST_WAL_OFFSET_OFF, cs->wal.iWalOffset);
  memcpy(aBuf + CS_MANIFEST_REFS_HASH_OFF, cs->refs.refsHash.data, PROLLY_HASH_SIZE);
}
static void csManifestHashOffset(blake3_hasher *pHasher, i64 iOffset){
  u8 aOffset[8];
  CS_WRITE_I64(aOffset, iOffset);
  blake3_hasher_update(pHasher, aOffset, sizeof(aOffset));
}
void csManifestSeal(u8 *aBuf, i64 iOffset){
  blake3_hasher hasher;
  memset(aBuf + CS_MANIFEST_SELF_HASH_OFF, 0, PROLLY_HASH_SIZE);
  blake3_hasher_init(&hasher);
  blake3_hasher_update(&hasher, aBuf, CHUNK_MANIFEST_SIZE);
  csManifestHashOffset(&hasher, iOffset);
  blake3_hasher_finalize(&hasher, aBuf + CS_MANIFEST_SELF_HASH_OFF, PROLLY_HASH_SIZE);
}
static int csManifestHashStateImpl(const u8 *aBuf, i64 iOffset, int bindOffset){
  blake3_hasher hasher;
  u8 aCopy[CHUNK_MANIFEST_SIZE], aHash[PROLLY_HASH_SIZE];
  int i;
  for(i=0; i<PROLLY_HASH_SIZE; i++){ if( aBuf[CS_MANIFEST_SELF_HASH_OFF+i] ) break; }
  if( i==PROLLY_HASH_SIZE ) return CS_MANIFEST_HASH_LEGACY;
  memcpy(aCopy, aBuf, CHUNK_MANIFEST_SIZE);
  memset(aCopy + CS_MANIFEST_SELF_HASH_OFF, 0, PROLLY_HASH_SIZE);
  blake3_hasher_init(&hasher);
  blake3_hasher_update(&hasher, aCopy, CHUNK_MANIFEST_SIZE);
  if( bindOffset ) csManifestHashOffset(&hasher, iOffset);
  blake3_hasher_finalize(&hasher, aHash, PROLLY_HASH_SIZE);
  return memcmp(aHash, aBuf + CS_MANIFEST_SELF_HASH_OFF, PROLLY_HASH_SIZE)==0
       ? CS_MANIFEST_HASH_OK : CS_MANIFEST_HASH_BAD;
}
int csManifestHashState(const u8 *aBuf, i64 iOffset){
  return csManifestHashStateImpl(aBuf, iOffset, 1);
}
int csManifestHashStateOffsetless(const u8 *aBuf){
  return csManifestHashStateImpl(aBuf, 0, 0);
}
static int csValidateManifestHeaderBounds(
  u32 nChunks, u32 nIndexSize, i64 iIndexOffset, i64 iWalOffset
){
  if( nChunks>(u32)INT_MAX || nIndexSize>(u32)INT_MAX || iIndexOffset<0
   || iWalOffset<CHUNK_MANIFEST_SIZE || (nIndexSize>0 && iIndexOffset<CHUNK_MANIFEST_SIZE) ){
    return SQLITE_CORRUPT;
  }
  if( iIndexOffset>0 && (iWalOffset<iIndexOffset || iWalOffset-iIndexOffset<(i64)nIndexSize) ){
    return SQLITE_CORRUPT;
  }
  return SQLITE_OK;
}
int csValidateWalRootManifest(const ChunkStore *cs, const u8 *aBuf, i64 iRootOffset){
  u32 nChunks = CS_READ_U32(aBuf + CS_MANIFEST_CHUNK_COUNT_OFF);
  u32 nIndexSize = CS_READ_U32(aBuf + CS_MANIFEST_INDEX_SIZE_OFF);
  i64 iIndexOffset = CS_READ_I64(aBuf + CS_MANIFEST_INDEX_OFFSET_OFF);
  i64 iWalOffset = CS_READ_I64(aBuf + CS_MANIFEST_WAL_OFFSET_OFF);
  i64 durableTo = CS_READ_I64(aBuf + CS_MANIFEST_DURABLE_TO_OFF);
  i64 batchStart = CS_READ_I64(aBuf + CS_MANIFEST_BATCH_START_OFF);
  i64 nextOff = CS_READ_I64(aBuf + CS_MANIFEST_NEXT_OFF_OFF), rootEnd;
  if( CS_READ_U32(aBuf + CS_MANIFEST_MAGIC_OFF)!=CHUNK_STORE_MAGIC
   || CS_READ_U32(aBuf + CS_MANIFEST_VERSION_OFF)!=CHUNK_STORE_VERSION
   || csValidateManifestHeaderBounds(nChunks, nIndexSize, iIndexOffset, iWalOffset)!=SQLITE_OK
   || nIndexSize%CHUNK_INDEX_ENTRY_SIZE!=0 || nIndexSize/CHUNK_INDEX_ENTRY_SIZE>nChunks ){
    return SQLITE_CORRUPT;
  }
  if( cs && (iWalOffset!=cs->wal.iWalOffset || iIndexOffset!=cs->index.iIndexOffset
          || (i64)nIndexSize!=cs->index.nIndexSize) ){
    return SQLITE_CORRUPT;
  }
  if( iRootOffset<iWalOffset || iRootOffset>LARGEST_INT64-(1+CHUNK_MANIFEST_SIZE) ){
    return SQLITE_CORRUPT;
  }
  rootEnd = iRootOffset + 1 + CHUNK_MANIFEST_SIZE;
  if( durableTo<iWalOffset || durableTo>batchStart || batchStart>iRootOffset
   || batchStart-durableTo>=65536 || nextOff<rootEnd || nextOff-rootEnd>=65536 ){
    return SQLITE_CORRUPT;
  }
  return SQLITE_OK;
}
int csWalRootRecordValid(
  const ChunkStore *cs, const u8 *aRoot, i64 iRootOff,
  int bAllowOffsetless, int bValidateManifest
){
  const u8 *aManifest = aRoot + 1;
  int hashState;
  if( aRoot[0]!=CS_WAL_TAG_ROOT
   || CS_READ_U32(aManifest + CS_MANIFEST_MAGIC_OFF)!=CHUNK_STORE_MAGIC ){
    return 0;
  }
  hashState = csManifestHashState(aManifest, iRootOff);
  if( hashState==CS_MANIFEST_HASH_BAD && bAllowOffsetless ){
    hashState = csManifestHashStateOffsetless(aManifest);
  }
  if( hashState!=CS_MANIFEST_HASH_OK ) return 0;
  if( bValidateManifest && csValidateWalRootManifest(cs, aManifest, iRootOff)!=SQLITE_OK ){
    return 0;
  }
  return 1;
}
void csWalFormatRootRecord(
  const ChunkStore *cs, u8 *aRoot, i64 iRootOff,
  i64 iDurableTo, i64 iBatchStart, i64 iNextOff
){
  aRoot[0] = CS_WAL_TAG_ROOT;
  csSerializeManifest(cs, aRoot + 1);
  csStampWalCheckpoint(cs, aRoot + 1);
  CS_WRITE_I64(aRoot + 1 + CS_MANIFEST_DURABLE_TO_OFF, iDurableTo);
  CS_WRITE_I64(aRoot + 1 + CS_MANIFEST_NEXT_OFF_OFF, iNextOff);
  CS_WRITE_I64(aRoot + 1 + CS_MANIFEST_BATCH_START_OFF, iBatchStart);
  csManifestSeal(aRoot + 1, iRootOff);
}

static int csReadManifest(ChunkStore *cs, const u8 *pPreRead){
  u8 aStack[CHUNK_MANIFEST_SIZE];
  const u8 *aBuf = pPreRead;
  u32 magic, version;
  int rc;

  if( !aBuf ){
    rc = sqlite3OsRead(cs->file.pFile, aStack, CHUNK_MANIFEST_SIZE, 0);
    /* Short/garbage open is SQLITE_NOTADB, not IOERR_SHORT_READ (misc5-4.1). */
    if( rc==SQLITE_IOERR_SHORT_READ ) return SQLITE_NOTADB;
    if( rc != SQLITE_OK ) return rc;
    aBuf = aStack;
  }

  magic = CS_READ_U32(aBuf + CS_MANIFEST_MAGIC_OFF);
  version = CS_READ_U32(aBuf + CS_MANIFEST_VERSION_OFF);
  if( magic != CHUNK_STORE_MAGIC ) return SQLITE_NOTADB;
  if( version != CHUNK_STORE_VERSION ){
    sqlite3_log(SQLITE_NOTADB,
      "doltlite: chunk store format version %u, expected %u "
      "(database written by an incompatible doltlite version; "
      "this build refuses to open it to prevent corruption)",
      version, CHUNK_STORE_VERSION);
    return SQLITE_NOTADB;
  }

  /* Every writer seals the header. Files sealed before seals were bound to
  ** their offset verify offsetless; an all-zero seal is legacy. */
  if( csManifestHashState(aBuf, 0)==CS_MANIFEST_HASH_BAD
   && csManifestHashStateOffsetless(aBuf)!=CS_MANIFEST_HASH_OK ){
    return SQLITE_CORRUPT;
  }

  /* A WAL offset inside live data makes replay rewind and reclaim rows.
  ** Replay bounds it against the file size when it stats the file. */
  {
    u32 nChunks = CS_READ_U32(aBuf + CS_MANIFEST_CHUNK_COUNT_OFF);
    u32 nIndexSize = CS_READ_U32(aBuf + CS_MANIFEST_INDEX_SIZE_OFF);
    i64 iIndexOffset = CS_READ_I64(aBuf + CS_MANIFEST_INDEX_OFFSET_OFF);
    i64 iWalOffset = CS_READ_I64(aBuf + CS_MANIFEST_WAL_OFFSET_OFF);
    if( csValidateManifestHeaderBounds(nChunks, nIndexSize,
                                       iIndexOffset, iWalOffset)!=SQLITE_OK ){
      return SQLITE_CORRUPT;
    }
    cs->index.nChunks = (int)nChunks;
    cs->index.nIndexSize = (i64)nIndexSize;
    cs->index.iIndexOffset = iIndexOffset;
    cs->wal.iWalOffset = iWalOffset;
  }
  memcpy(cs->refs.refsHash.data, aBuf + CS_MANIFEST_REFS_HASH_OFF, PROLLY_HASH_SIZE);

  return SQLITE_OK;
}

void doltliteTestPause(const char *zEnv);

/* Only a sealed root followed by padding bounds an immutable WAL prefix. */
static int csReadOpenBoundary(ChunkStore *cs, i64 *pEnd, ProllyHash *pRefs){
  u8 aBuf[4096];
  const int rootSize = 1 + CHUNK_MANIFEST_SIZE;
  DoltliteFileState st;
  i64 size = 0, limit, end;
  int rc, moved = 0;

  *pEnd = -1;
  memset(&st, 0, sizeof(st));
  st.iFileSize = -1;
  rc = sqlite3OsDoltliteFileState(cs->file.pFile, &st);
  if( rc==SQLITE_OK && st.iFileSize>=0 ){
    if( st.bMoved ) return SQLITE_OK;
    size = st.iFileSize;
  }else{
    rc = sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED, &moved);
    if( rc==SQLITE_NOTFOUND || moved ) return SQLITE_OK;
    if( rc!=SQLITE_OK ) return rc;
    rc = sqlite3OsFileSize(cs->file.pFile, &size);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( size==cs->wal.iWalOffset ){
    *pEnd = size;
    *pRefs = cs->refs.refsHash;
    return SQLITE_OK;
  }

  limit = MAX(cs->wal.iWalOffset, size-CS_ZERO_TAIL_MAX_BYTES-65536);
  for(end=size; end>limit; ){
    int n = (int)MIN(end-limit, (i64)sizeof(aBuf));
    i64 start = end-n;
    int i;

    rc = sqlite3OsRead(cs->file.pFile, aBuf, n, start);
    if( rc!=SQLITE_OK ) return rc;
    for(i=n-1; i>=0 && aBuf[i]==0; i--){}
    if( i>=0 ){
      i64 last = start+i;
      start = MAX(cs->wal.iWalOffset, last-rootSize+1);
      n = (int)MIN(size-start, last-start+rootSize);
      rc = sqlite3OsRead(cs->file.pFile, aBuf, n, start);
      if( rc!=SQLITE_OK ) return rc;
      for(i=0; i+rootSize<=n && start+i<=last; i++){
        i64 offset = start+i;
        if( offset+rootSize<=last
         || !csWalRootRecordValid(cs, aBuf+i, offset, 0, 1) ){
          continue;
        }
        *pEnd = offset+rootSize;
        memcpy(pRefs->data, aBuf+i+1+CS_MANIFEST_REFS_HASH_OFF,
               PROLLY_HASH_SIZE);
        return SQLITE_OK;
      }
      break;
    }
    end = start;
  }
  return SQLITE_OK;
}

static int csOpenExistingFile(
  ChunkStore *cs,
  sqlite3_vfs *pVfs,
  int flags
){
  int wantReadOnly = (flags & SQLITE_OPEN_READONLY)!=0;
  int openFlags = (wantReadOnly ? SQLITE_OPEN_READONLY : SQLITE_OPEN_READWRITE)
                | SQLITE_OPEN_MAIN_DB
                | (flags & SQLITE_OPEN_NOFOLLOW);
  int outFlags = 0;
  int rc;

  rc = csOpenFile(pVfs, cs->file.zFilename, &cs->file.pFile, openFlags, &outFlags);
  if( rc != SQLITE_OK ){
    /* Do not fall back to read-only after an OOM or I/O error on the
    ** writable open; only cantopen/permission failures retry read-only. */
    if( wantReadOnly || rc==SQLITE_NOMEM || (rc & 0xff)==SQLITE_IOERR ){
      return rc;
    }
    openFlags = SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB
              | (flags & SQLITE_OPEN_NOFOLLOW);
    rc = csOpenFile(pVfs, cs->file.zFilename, &cs->file.pFile, openFlags, 0);
    if( rc != SQLITE_OK ){
      return rc;
    }
    /* Probe the fallback handle so a directory fails at open. */
    {
      u8 probe;
      if( sqlite3OsRead(cs->file.pFile, &probe, 1, 0)==SQLITE_IOERR_READ ){
        return SQLITE_CANTOPEN;
      }
    }
    cs->readOnly = 1;
  }else if( wantReadOnly || (outFlags & SQLITE_OPEN_READONLY) ){
    /* Caller asked, or the VFS silently opened read-only. */
    cs->readOnly = 1;
  }
  return SQLITE_OK;
}

#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
static int csOpenTryTailCache(
  ChunkStore *cs, const DoltliteFileIdent *pIdent, i64 iSnapshotEnd, int *pbLoaded
){
  const int nTail = 1 + CHUNK_MANIFEST_SIZE;
  u8 *pWin = 0;
  i64 iCandOff = 0, iCandEnd = 0, iWinOff, iWinEnd;
  int nWin = 0, nCap = 0, bAdopted = 0, rc = SQLITE_OK;

  *pbLoaded = 0;
  if( !pIdent || !pIdent->bHasLivePeer || !cs->file.pFile || cs->wal.iWalOffset<=0
   || (iSnapshotEnd>=0 && iSnapshotEnd!=pIdent->fileSize)
   || !csTailCacheLookupOffset(cs, pIdent, &iCandOff, &iCandEnd)
   || iCandOff < cs->wal.iWalOffset || iCandOff + nTail > pIdent->fileSize ){
    return SQLITE_OK;
  }
  if( iCandEnd < pIdent->fileSize ){
    int bHasRec = 1, rcTail;
    sqlite3BeginBenignMalloc();
    rcTail = csTailHasRecordAt(cs, iCandEnd, pIdent->fileSize, &bHasRec);
    sqlite3EndBenignMalloc();
    if( rcTail!=SQLITE_OK || bHasRec ) return SQLITE_OK;
  }
  iWinEnd = iCandOff + nTail;
  iWinOff = iWinEnd - CS_EOF_READAHEAD_MAX;
  if( iWinOff < cs->wal.iWalOffset ) iWinOff = cs->wal.iWalOffset;
  nWin = (int)(iWinEnd - iWinOff);
  pWin = csEofWinAllocBuf(nWin, &nCap);
  if( !pWin ) return SQLITE_OK;
  sqlite3BeginBenignMalloc();
  rc = sqlite3OsRead(cs->file.pFile, pWin, nWin, iWinOff);
  sqlite3EndBenignMalloc();
  if( rc!=SQLITE_OK
   || !csWalRootRecordValid(cs, pWin + (iCandOff - iWinOff), iCandOff, 0, 1) ){
    sqlite3_free(pWin); return SQLITE_OK;
  }
  rc = csTailCacheAdopt(cs, pIdent, iCandOff, pWin + (iCandOff - iWinOff), 0, &bAdopted);
  if( rc!=SQLITE_OK || !bAdopted ){ sqlite3_free(pWin); return rc; }
  csEofWinInstall(cs->file.pFile, iWinOff, pWin, nWin, nCap);
  *pbLoaded = 1;
  return SQLITE_OK;
}

static void csOpenPublishUncheckpointedTailCache(
  ChunkStore *cs, const DoltliteFileIdent *pIdent, i64 iSnapshotEnd
){
  u8 aTail[1 + CHUNK_MANIFEST_SIZE];
  i64 iTailOff;
  if( !pIdent || !pIdent->bHasLivePeer || !cs->file.pFile
   || (iSnapshotEnd>=0 && iSnapshotEnd!=pIdent->fileSize)
   || cs->corruptMidStream || cs->wal.recoveredMidStream || cs->notADatabase
   || cs->index.lazy.active!=0 || cs->wal.iWalOffset<=0
   || cs->wal.nWalData < (i64)sizeof(aTail) || cs->file.iFileSize > pIdent->fileSize
   || cs->file.iFileSize < cs->wal.iWalOffset + cs->wal.nWalData ){
    return;
  }
  sqlite3BeginBenignMalloc();
  if( cs->file.iFileSize < pIdent->fileSize ){
    int bHasRec = 1;
    if( csTailHasRecordAt(cs, cs->file.iFileSize, pIdent->fileSize, &bHasRec)!=SQLITE_OK || bHasRec ){
      sqlite3EndBenignMalloc(); return;
    }
  }
  iTailOff = cs->wal.iWalOffset + cs->wal.nWalData - (i64)sizeof(aTail);
  if( iTailOff < cs->wal.iWalOffset
   || sqlite3OsRead(cs->file.pFile, aTail, (int)sizeof(aTail), iTailOff)!=SQLITE_OK
   || !csWalRootRecordValid(cs, aTail, iTailOff, 0, 1)
   || memcmp(aTail + 1 + CS_MANIFEST_REFS_HASH_OFF, cs->refs.refsHash.data, PROLLY_HASH_SIZE)!=0 ){
    sqlite3EndBenignMalloc(); return;
  }
  sqlite3EndBenignMalloc();
  csTailCachePublish(cs, pIdent, iTailOff, aTail);
}
#endif

static int csOpenLoadExistingStore(
  ChunkStore *cs, sqlite3_vfs *pVfs, int flags, int deferBusy,
  CsReadLock *pReadLock, int *pRetryLocked, int *pbEarlyReturn,
  int *pbOpenedEmpty, ChunkStoreProbedOpen *pProbe
){
  i64 iSnapshotEnd = -1, mainSize = 0;
  ProllyHash snapshotRefs;
  int rc;

  if( pProbe && pProbe->pFile ){
    cs->file.pFile = pProbe->pFile;
    pProbe->pFile = 0;
    cs->readOnly = pProbe->bReadOnly;
  }else{
    rc = csOpenExistingFile(cs, pVfs, flags);
    if( rc != SQLITE_OK ){
      chunkStoreClose(cs);
      return rc;
    }
  }
  /* The graph lock is keyed by path and gc replaces the file by rename,
  ** so writers through another hard link are neither serialized nor
  ** kept on the same file. */
  if( !cs->readOnly && sqlite3OsDoltliteHasMultipleLinks(cs->file.pFile) ){
    cs->readOnly = 1;
  }
  /* Some VFSes report a 0-byte file as present. Stock opens it empty.
  ** A pre-read 168-byte manifest already proves the file is non-empty. */
  if( !(pProbe && pProbe->bHaveManifest) ){
    rc = sqlite3OsFileSize(cs->file.pFile, &mainSize);
    if( rc != SQLITE_OK ){ chunkStoreClose(cs); return rc; }
    if( mainSize==0 ){
      csCloseFile(cs->file.pFile);
      cs->file.pFile = 0;
      cs->readOnly = (flags & SQLITE_OPEN_READONLY)!=0;
      *pbOpenedEmpty = 1;
      return SQLITE_OK;
    }
  }

  if( !cs->isBuffer && !cs->noReadLock ){
    int retry = 0;
    do {
      rc = csReadLock(cs, pReadLock);
      if( rc!=SQLITE_BUSY || retry++>=100 ) break;
      csReadUnlock(cs, pReadLock);
      sqlite3_sleep(1);
    }while( rc==SQLITE_BUSY );
    if( rc==SQLITE_BUSY && deferBusy ){
      cs->openPending = 1;
      *pbEarlyReturn = 1;
      return SQLITE_OK;
    }
    if( rc!=SQLITE_OK ){
      chunkStoreClose(cs);
      return rc;
    }
    if( retry>0 && pProbe ) pProbe->bHaveManifest = 0;
  }
#if defined(SQLITE_WASM) || defined(__EMSCRIPTEN__)
  {
    int pending = 0;
    rc = csWasmReplacementPending(cs, &pending);
    if( rc==SQLITE_OK && pending && deferBusy && !cs->readOnly ){
      rc = csReadUnlock(cs, pReadLock);
      if( rc==SQLITE_OK ) rc = csWasmRecoverReplacement(cs);
      if( pProbe ) pProbe->bHaveManifest = 0;
      if( rc==SQLITE_OK ) rc = csReadLock(cs, pReadLock);
      if( rc==SQLITE_OK ) rc = csWasmReplacementPending(cs, &pending);
    }
    if( rc==SQLITE_OK && pending ){
      rc = cs->readOnly ? SQLITE_READONLY_RECOVERY : SQLITE_BUSY_RECOVERY;
    }
    if( rc!=SQLITE_OK ){
      csReadUnlock(cs, pReadLock);
      chunkStoreClose(cs);
      return rc;
    }
  }
#endif
  rc = csReadManifest(cs, (pProbe && pProbe->bHaveManifest) ? pProbe->aManifest : 0);
  if( (rc==SQLITE_NOTADB || rc==SQLITE_CORRUPT) && pProbe && pProbe->bHaveManifest ){
    pProbe->bHaveManifest = 0;
    rc = csReadManifest(cs, 0);
  }
  /* Stock defers NOTADB and damaged headers until first use; keep bytes. */
  if( rc==SQLITE_NOTADB || rc==SQLITE_CORRUPT ){
    if( rc==SQLITE_NOTADB ){
      cs->notADatabase = 1;
    }else{
      cs->corruptHeader = 1;
      cs->corruptMidStream = 1;
    }
    cs->index.nChunks = 0;
    cs->index.iIndexOffset = 0;
    cs->index.nIndexSize = 0;
    cs->wal.iWalOffset = CHUNK_MANIFEST_SIZE;
    csCaptureDamageFinger(cs);
    csMarkRefsCommitted(cs);
    *pbEarlyReturn = 1;
    return SQLITE_OK;
  }
  if( rc != SQLITE_OK ) goto fail_unlock;

  if( pRetryLocked && pReadLock->pFile && !pReadLock->zName ){
    rc = csReadOpenBoundary(cs, &iSnapshotEnd, &snapshotRefs);
    if( rc==SQLITE_OK && iSnapshotEnd>=0 ) rc = csReadUnlock(cs, pReadLock);
    if( rc!=SQLITE_OK ) goto fail_unlock;
  }
  {
    int loadedCheckpoint = 0;
    i64 iSkipStart = 0;
    i64 iSkipEnd = 0;
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
    DoltliteFileIdent openIdent;
    int bHaveOpenIdent = 0;
#endif
    if( pRetryLocked ) doltliteTestPause("DOLTLITE_PAUSE_READONLY_OPEN_REPLAY");
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
    if( doltliteOsFileIdent(cs->file.pFile, &openIdent)==SQLITE_OK ){
      bHaveOpenIdent = 1;
      rc = csOpenTryTailCache(cs, &openIdent, iSnapshotEnd, &loadedCheckpoint);
    }
#endif
    if( rc==SQLITE_OK && !loadedCheckpoint ){
      rc = csTryLoadWalCheckpoint(cs, &loadedCheckpoint,
                                  &iSkipStart, &iSkipEnd, iSnapshotEnd);
    }
    if( rc==SQLITE_OK && !loadedCheckpoint ) rc = csReadIndex(cs);
    if( rc==SQLITE_OK && !loadedCheckpoint ){
      rc = csReplayWalSkipping(cs, iSkipStart, iSkipEnd, iSnapshotEnd);
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
      if( rc==SQLITE_OK && bHaveOpenIdent ){
        csOpenPublishUncheckpointedTailCache(cs, &openIdent, iSnapshotEnd);
      }
#endif
    }
  }
  if( iSnapshotEnd>=0 ){
    int moved = 0;
    int movedRc = sqlite3OsFileControl(cs->file.pFile, SQLITE_FCNTL_HAS_MOVED,
                                       &moved);
    if( rc!=SQLITE_NOMEM && (moved
     || (rc==SQLITE_OK && (movedRc!=SQLITE_OK || cs->corruptMidStream
         || cs->wal.nWalData!=iSnapshotEnd-cs->wal.iWalOffset
         || prollyHashCompare(&snapshotRefs, &cs->refs.refsHash)!=0))) ){
      *pRetryLocked = 1;
      rc = SQLITE_BUSY;
      goto fail_unlock;
    }
  }
  if( rc != SQLITE_OK ) goto fail_unlock;

  if( prollyHashIsEmpty(&cs->refs.refsHash) && cs->index.nIndexSize>0 ){
    rc = SQLITE_CORRUPT;
    goto fail_unlock;
  }

  if( !cs->refs.zDefaultBranch ){
    if( !prollyHashIsEmpty(&cs->refs.refsHash) ){
      u8 *refsData = 0;
      int nRefsData = 0;
      rc = chunkStoreGet(cs, &cs->refs.refsHash, &refsData, &nRefsData);
      if( rc==SQLITE_OK ){
        rc = csDeserializeRefs(cs, refsData, nRefsData);
        sqlite3_free(refsData);
      }
      if( rc!=SQLITE_OK ) goto fail_unlock;
    }
    rc = csEnsureDefaultBranch(cs);
    if( rc!=SQLITE_OK ) goto fail_unlock;
  }
  return SQLITE_OK;

fail_unlock:
  csReadUnlock(cs, pReadLock);
  chunkStoreClose(cs);
  return rc;
}

static int csOpenCheckNewFileParent(
  ChunkStore *cs,
  sqlite3_vfs *pVfs,
  int flags,
  int emptyFile
){
  const char *zPath = cs->file.zFilename;
  const char *zSlash = strrchr(zPath, '/');
  int parentOk = 1;
  int rc;

  if( !emptyFile && !(flags & SQLITE_OPEN_CREATE) ){
    return SQLITE_CANTOPEN;
  }
  /* Report a missing parent at open. Probe both access modes: Windows can
  ** miss an empty directory and WASM VFSes can reject READWRITE on one.
  ** An I/O error is inconclusive. */
#ifdef _WIN32
  {
    const char *zB = strrchr(zPath, '\\');
    if( zB && (!zSlash || zB>zSlash) ) zSlash = zB;
  }
#endif
  if( zSlash && zSlash!=zPath ){
    int nDir = (int)(zSlash - zPath);
    int canWrite = 0;
    int exists = 0;
    char *zDir = (char*)sqlite3_malloc(nDir + 1);
    if( !zDir ) return SQLITE_NOMEM;
    memcpy(zDir, zPath, (size_t)nDir);
    zDir[nDir] = 0;
    rc = sqlite3OsAccess(pVfs, zDir, SQLITE_ACCESS_READWRITE, &canWrite);
    if( rc==SQLITE_OK && !canWrite ){
      rc = sqlite3OsAccess(pVfs, zDir, SQLITE_ACCESS_EXISTS, &exists);
#if SQLITE_OS_UNIX && !defined(__EMSCRIPTEN__)
      /* A new file cannot be created here. An existing empty file
      ** still opens, as it does in stock. */
      if( !emptyFile ) exists = 0;
#endif
    }
    sqlite3_free(zDir);
    if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
      return rc;
    }
    if( rc==SQLITE_OK ){
      parentOk = canWrite || exists;
      if( !parentOk ){
        /* OsOpen so the VFS logs the create-path failure (oserror-1.3.2). */
        sqlite3_file *pProbe = 0;
        int openFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB
                      | (flags & SQLITE_OPEN_NOFOLLOW);
        (void)csOpenFile(pVfs, cs->file.zFilename, &pProbe, openFlags, 0);
        if( pProbe ) sqlite3OsCloseFree(pProbe);
        return SQLITE_CANTOPEN;
      }
    }
    /* Probe IOERR: defer the open. */
  }
  return SQLITE_OK;
}

static int csOpen(
  ChunkStore *cs, sqlite3_vfs *pVfs, const char *zFilename,
  int flags, int deferBusy, int noReadLock,
  CsReadLock *pReadLock, int *pRetryLocked, ChunkStoreProbedOpen *pProbe
){
  int rc, exists = 0, emptyFile = 0;

  memset(cs, 0, sizeof(*cs));
  csIndexCacheSetBudget(cs, 200*1024);
  if( !pVfs && !(pVfs = sqlite3_vfs_find(0)) ) return SQLITE_CANTOPEN;
  cs->file.pVfs = pVfs;
  cs->isBuffer = sqlite3IsDoltliteMemdb(pVfs);
  cs->isSharedMemory = sqlite3IsDoltliteSharedMemVfs(pVfs);
  CS_GRAPH_LOCK(cs) = CS_FILE_LOCK_INIT;
  cs->pGraphLockName = 0;
  cs->pLockMutex = sqlite3_mutex_alloc(SQLITE_MUTEX_FAST);
  if( cs->pLockMutex==0 && sqlite3GlobalConfig.bCoreMutex ){
    chunkStoreClose(cs);
    return SQLITE_NOMEM;
  }
  cs->lockDepth = 0;
  cs->noReadLock = noReadLock
               || ((flags & SQLITE_OPEN_URI)!=0
                   && (sqlite3_uri_boolean(zFilename, "immutable", 0)
                       || ((flags & SQLITE_OPEN_READONLY)!=0
                           && sqlite3_uri_boolean(zFilename, "nolock", 0))));

  if( zFilename==0 || zFilename[0]=='\0'
   || strcmp(zFilename, ":memory:")==0
   || (flags & SQLITE_OPEN_MEMORY)!=0 ){
    cs->isMemory = 1;
    /* SQLITE_OPEN_READONLY applies to :memory: too. */
    cs->readOnly = (flags & SQLITE_OPEN_READONLY)!=0;
    cs->file.zFilename = sqlite3_mprintf(":memory:");
    if( cs->file.zFilename==0 ){ chunkStoreClose(cs); return SQLITE_NOMEM; }
    cs->wal.iWalOffset = CHUNK_MANIFEST_SIZE;
    return SQLITE_OK;
  }

  if( pVfs->xDelete==0 ){ chunkStoreClose(cs); return SQLITE_CANTOPEN; }

  if( pProbe && pProbe->zCanonical ){
    cs->file.zFilename = pProbe->zCanonical;
    pProbe->zCanonical = 0;
  }else{
    rc = chunkStoreCanonicalFilename(pVfs, zFilename, &cs->file.zFilename, flags);
    if( rc!=SQLITE_OK ){ chunkStoreClose(cs); return rc; }
  }

  if( pProbe && pProbe->bKnownExists ){
    exists = pProbe->exists;
    pProbe->bKnownExists = 0;
  }else{
    rc = sqlite3OsAccess(pVfs, cs->file.zFilename, SQLITE_ACCESS_EXISTS, &exists);
    if( rc != SQLITE_OK ){ chunkStoreClose(cs); return rc; }
  }

  if( exists ){
    int bEarlyReturn = 0, bOpenedEmpty = 0;
    rc = csOpenLoadExistingStore(cs, pVfs, flags, deferBusy, pReadLock,
                                 pRetryLocked, &bEarlyReturn, &bOpenedEmpty,
                                 pProbe);
    if( rc!=SQLITE_OK || bEarlyReturn ) return rc;
    if( bOpenedEmpty ){
      exists = 0;
      emptyFile = 1;
    }
  }else if( chunkStoreHostFileIsZero(cs->file.zFilename) ){
    /* unix and win xAccess treat a 0-byte regular file as absent. Stock
    ** opens that file as an empty database. A missing path stays absent. */
    emptyFile = 1;
    if( (flags & SQLITE_OPEN_READONLY)!=0 ) cs->readOnly = 1;
  }

  if( !exists ){
    rc = csOpenCheckNewFileParent(cs, pVfs, flags, emptyFile);
    if( rc!=SQLITE_OK ){ chunkStoreClose(cs); return rc; }
    cs->wal.iWalOffset = CHUNK_MANIFEST_SIZE;
    cs->file.iFileSize = 0;
    cs->file.pFile = 0;
  }

  /* Poison after this open's refs/branch reads. */
  if( cs->wal.recoveredMidStream ) cs->corruptMidStream = 1;
  if( cs->corruptMidStream || cs->corruptHeader || cs->notADatabase ){
    csCaptureDamageFinger(cs);
  }

  csMarkRefsCommitted(cs);
  return SQLITE_OK;
}

/* Leading bytes covered by the damage fingerprint. A byte flipped inside
** the first 5KB must change this sample; the window is wider than that. */
#define CS_DAMAGE_FINGER_BYTES 8192

static int csComputeDamageFinger(sqlite3_file *pFile, int nByte, u8 aOut[16]){
  u8 *buf = sqlite3_malloc(nByte);
  blake3_hasher hasher;
  int rc;
  if( !buf ) return SQLITE_NOMEM;
  rc = sqlite3OsRead(pFile, buf, nByte, 0);
  if( rc==SQLITE_OK ){
    blake3_hasher_init(&hasher);
    blake3_hasher_update(&hasher, buf, (size_t)nByte);
    blake3_hasher_finalize(&hasher, aOut, 16);
  }
  sqlite3_free(buf);
  return rc;
}

void csCaptureDamageFinger(ChunkStore *cs){
  i64 sz = 0;
  int n;
  if( !cs ) return;
  cs->bDamageFinger = 0;
  cs->nDamageFingerBytes = 0;
  if( cs->isMemory || cs->isBuffer || !cs->file.pFile ) return;
  if( sqlite3OsFileSize(cs->file.pFile, &sz)!=SQLITE_OK || sz<=0 ) return;
  n = sz > CS_DAMAGE_FINGER_BYTES ? CS_DAMAGE_FINGER_BYTES : (int)sz;
  if( csComputeDamageFinger(cs->file.pFile, n, cs->aDamageFinger)==SQLITE_OK ){
    cs->nDamageFingerBytes = n;
    cs->bDamageFinger = 1;
  }
}

int csDamageFingerDiffers(ChunkStore *cs){
  u8 finger[16];
  i64 sz = 0;
  int n;
  if( !cs || !cs->bDamageFinger || !cs->file.pFile ) return 0;
  n = cs->nDamageFingerBytes;
  if( n<=0 ) return 1;
  if( sqlite3OsFileSize(cs->file.pFile, &sz)!=SQLITE_OK || sz < (i64)n ){
    return 1;
  }
  if( csComputeDamageFinger(cs->file.pFile, n, finger)!=SQLITE_OK ) return 1;
  return memcmp(finger, cs->aDamageFinger, 16)!=0;
}

static int csOpenUnlocked(
  ChunkStore *cs, sqlite3_vfs *pVfs, const char *zFilename,
  int flags, int deferBusy, int noReadLock, ChunkStoreProbedOpen *pProbe
){
  CsReadLock readLock = {0, 0};
  int nTry = 0;
  int rc, rc2;
  /* A reader that takes no lock can measure the file just before a writer's
  ** close trims the zero tail, and then reads past the new end. The trim
  ** is brief and the file is whole again once it is done. */
  do{
    int retryLocked = 0;
    int *pRetry = deferBusy && (flags & SQLITE_OPEN_READONLY)!=0
                ? &retryLocked : 0;
    rc = csOpen(cs, pVfs, zFilename, flags, deferBusy, noReadLock,
                &readLock, pRetry, pProbe);
    rc2 = csReadUnlock(cs, &readLock);
    if( retryLocked && rc2==SQLITE_OK ){
      rc = csOpen(cs, pVfs, zFilename, flags, deferBusy, noReadLock,
                  &readLock, 0, 0);
      rc2 = csReadUnlock(cs, &readLock);
    }
  }while( rc==SQLITE_IOERR_SHORT_READ && ++nTry<CS_NOLOCK_READ_RETRIES
       && (noReadLock
           || ((flags & SQLITE_OPEN_URI)!=0 && (flags & SQLITE_OPEN_READONLY)!=0
               && sqlite3_uri_boolean(zFilename, "nolock", 0))) );
  if( rc==SQLITE_OK && rc2!=SQLITE_OK ){
    rc = rc2;
    chunkStoreClose(cs);
  }
  return rc;
}

int csOpenWithOptions(ChunkStore *cs, sqlite3_vfs *pVfs,
                      const char *zFilename, int flags, int noReadLock){
  return csOpenUnlocked(cs, pVfs, zFilename, flags, 0, noReadLock, 0);
}
int chunkStoreOpen(ChunkStore *cs, sqlite3_vfs *pVfs,
                   const char *zFilename, int flags){
  return csOpenUnlocked(cs, pVfs, zFilename, flags, 0, 0, 0);
}
int chunkStoreOpenDeferred(ChunkStore *cs, sqlite3_vfs *pVfs,
                           const char *zFilename, int flags,
                           ChunkStoreProbedOpen *pProbe){
  return csOpenUnlocked(cs, pVfs, zFilename, flags, 1, 0, pProbe);
}

/* The last record this handle knows ends in a sealed root. A file put back
** under an idle handle (restored from a snapshot, same inode) has something
** else there, and zeros where this handle's logical end was: a close that
** wrote its marker or truncated there would damage the restored file. */
static int csLogicalEndIsOurs(ChunkStore *cs){
  u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
  i64 iOff = cs->wal.iWalOffset + cs->wal.nWalData - (i64)sizeof(aRoot);
  if( cs->wal.iWalOffset<=0 || cs->wal.nWalData<(i64)sizeof(aRoot) ) return 1;
  if( sqlite3OsRead(cs->file.pFile, aRoot, (int)sizeof(aRoot), iOff)
        !=SQLITE_OK ){
    return 0;
  }
  return csWalRootRecordValid(cs, aRoot, iOff, 0, 1);
}

/* Give the zero tail back on close. A peer's append under the commit lock
** would land in it and readers may be probing it, so the trim needs that
** lock, no record past the logical end, and an uncontended publish lock. */
static void csTrimZeroTail(ChunkStore *cs){
  CsFileLock lockFd = CS_FILE_LOCK_INIT;
  char *lockName = 0;
  i64 physSize = 0;
  int bRecord = 1;
  int lockHeld = cs->lockDepth>0;
  if( !cs->bTailTrusted || cs->readOnly || cs->movedReadOnly
   || cs->corruptMidStream || !cs->file.pFile || !cs->file.zFilename
   || cs->staging.nPending>0 || cs->staging.nRecentUncommitted>0 ){
    return;
  }
  if( !lockHeld
   && csFileLock(cs->file.pVfs, cs->file.zFilename, 0, &lockFd, &lockName)
        !=SQLITE_OK ){
    return;
  }
  if( sqlite3OsFileSize(cs->file.pFile, &physSize)==SQLITE_OK
   && physSize>cs->file.iFileSize
   && csTailHasRecord(cs, physSize, &bRecord)==SQLITE_OK
   && !bRecord && csLogicalEndIsOurs(cs) ){
    if( csOsLockExclusive(cs->file.pFile, 0)==SQLITE_OK ){
      (void)sqlite3OsTruncate(cs->file.pFile, cs->file.iFileSize);
      sqlite3OsUnlock(cs->file.pFile, SQLITE_LOCK_NONE);
    }
  }
  if( !lockHeld ) csFileUnlock(lockFd, &lockName);
}

static void csWriteCleanCloseMarker(ChunkStore *cs){
  u8 rootRec[1 + CHUNK_MANIFEST_SIZE];
  i64 markerStart, markerEnd, markerNext;
  int sectorSize = 1, rc, lockHeld, fileLocked = 0;
  CsFileLock lockFd = CS_FILE_LOCK_INIT;
  char *lockName = 0;

  if( cs->isMemory || cs->isBuffer || cs->isSharedMemory || cs->readOnly
   || cs->movedReadOnly || cs->corruptMidStream || !cs->file.pFile
   || !cs->file.zFilename || cs->wal.iWalOffset<=0 || cs->wal.nWalData<=0
   || cs->staging.nPending>0 || cs->staging.nRecentUncommitted>0
   || prollyHashCompare(&cs->refs.refsHash, &cs->refs.committedRefsHash)!=0 ){
    return;
  }
  if( cs->wal.cleanCloseMarker && !csWalCheckpointDue(cs) ) return;
  lockHeld = cs->lockDepth>0;
  if( !lockHeld && csFileLock(cs->file.pVfs, cs->file.zFilename, 0, &lockFd, &lockName)!=SQLITE_OK ){
    return;
  }
  if( !lockHeld ){
    i64 fileSize = 0;
    if( csContentFileSize(cs, &fileSize)!=SQLITE_OK || fileSize!=cs->file.iFileSize
     || !csLogicalEndIsOurs(cs) ){
      goto done;
    }
  }
  if( csOsLockExclusive(cs->file.pFile, 0)!=SQLITE_OK ) goto done;
  fileLocked = 1;
  if( (sqlite3OsDeviceCharacteristics(cs->file.pFile)
       & (SQLITE_IOCAP_POWERSAFE_OVERWRITE|SQLITE_IOCAP_ATOMIC))==0 ){
    sectorSize = csClampedSectorSize(cs->file.pFile);
  }
  if( csWalCheckpointDue(cs) ){
    int wroteCheckpoint = 0;
    rc = csWriteWalCheckpoint(cs, sectorSize, &wroteCheckpoint);
    if( rc!=SQLITE_OK ) sqlite3_log(SQLITE_NOTICE, "doltlite: unable to checkpoint chunk WAL on close: %d", rc);
    if( wroteCheckpoint ) goto done;
  }
  markerStart = cs->file.iFileSize;
  if( markerStart <= 0 ) goto done;
  markerEnd = markerStart + (i64)sizeof(rootRec);
  markerNext = csAlignUpSector(markerEnd, sectorSize);
  csWalFormatRootRecord(cs, rootRec, markerStart, markerStart, markerStart, markerNext);
  rc = sqlite3OsWrite(cs->file.pFile, rootRec, sizeof(rootRec), markerStart);
  if( rc==SQLITE_OK ) rc = csSyncFile(cs);
  if( rc==SQLITE_OK ){
    cs->file.iFileSize = markerNext;
    cs->wal.nWalData = markerEnd - cs->wal.iWalOffset;
    cs->wal.cleanCloseMarker = 1;
  }else{
    sqlite3_log(SQLITE_NOTICE, "doltlite: unable to append clean-close WAL marker: %d", rc);
  }
done:
  if( fileLocked ) sqlite3OsUnlock(cs->file.pFile, SQLITE_LOCK_NONE);
  if( !lockHeld ) csFileUnlock(lockFd, &lockName);
}

int chunkStoreClose(ChunkStore *cs){
  if( cs->pDeferredPubUnlock ){
    sqlite3OsUnlock(cs->pDeferredPubUnlock, SQLITE_LOCK_NONE);
    cs->pDeferredPubUnlock = 0;
  }
  chunkStoreSourceClose(cs);
  sqlite3BeginBenignMalloc();
  (void)csScrubFailedRoot(cs);
  {
    int bSkipPeerClose = (cs->isMemory || cs->isBuffer || cs->isSharedMemory
                       || cs->readOnly || cs->movedReadOnly
                       || cs->corruptMidStream || !cs->file.pFile);
#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
    if( !bSkipPeerClose && !CS_GRAPH_LOCK(cs) && !cs->bTailTrusted
     && doltliteOsHasLivePeer(cs->file.pFile) ){
      bSkipPeerClose = 1;
    }
#endif
    if( !bSkipPeerClose ){
      csAdoptPeerCloseMarker(cs); csWriteCleanCloseMarker(cs); csTrimZeroTail(cs);
    }
  }
  sqlite3EndBenignMalloc();
  chunkStoreUnlock(cs);
  csFileUnlock(CS_GRAPH_LOCK(cs), &cs->pGraphLockName);
  CS_GRAPH_LOCK(cs) = CS_FILE_LOCK_INIT;
  if( cs->file.pFile ){ csEofWinInvalidate(cs->file.pFile); csCloseFile(cs->file.pFile); cs->file.pFile = 0; }
  if( cs->pOwnedVfs ){ sqlite3MemdbDestroyPrivateVfs(cs->pOwnedVfs); cs->pOwnedVfs = 0; }
  sqlite3_free(cs->file.zFilename);
  csIndexCacheFree(cs);
  chunkIndexReplaceEntries(&cs->index, 0, 0);
  sqlite3_free(cs->aStoredHit);
  cs->aStoredHit = 0; cs->nStoredHit = cs->nStoredHitAlloc = 0;
  sqlite3_free(cs->staging.aPending); sqlite3_free(cs->staging.aPendingZeroTail);
  sqlite3_free(cs->staging.aRecent); sqlite3_free(cs->staging.aRecentZeroTail);
  chunkStagingCloseSpill(&cs->staging);
  csPendHTClear(cs); csRecentHTClear(cs); csMemSegFreeAll(cs);
  sqlite3_free(cs->staging.pWriteBuf);
  csFreeRefsState(cs); csDropTxnSequences(cs); chunkStoreFreeWsBranches(cs);
  sqlite3_mutex_free(cs->pLockMutex);
  memset(cs, 0, sizeof(*cs));
  return SQLITE_OK;
}

const char *chunkStoreGetDefaultBranch(ChunkStore *cs){ return cs->refs.zDefaultBranch ? cs->refs.zDefaultBranch : "main"; }
int chunkStoreIsEmpty(ChunkStore *cs){ return cs->refs.nBranches == 0 && prollyHashIsEmpty(&cs->refs.refsHash); }

void chunkStoreClearRefs(ChunkStore *cs){
  csFreeRefArrays(cs);
  csDropTxnSequences(cs);
  memset(&cs->refs.refsHash, 0, sizeof(cs->refs.refsHash));
}

int chunkStoreReloadRefs(ChunkStore *cs){
  u8 *refsData = 0;
  int nRefsData = 0, rc;
  if( prollyHashIsEmpty(&cs->refs.refsHash) ) return SQLITE_OK;
  rc = chunkStoreGet(cs, &cs->refs.refsHash, &refsData, &nRefsData);
  if( rc==SQLITE_OK ) rc = csReplaceRefsStateFromBlob(cs, refsData, nRefsData, 0);
  sqlite3_free(refsData);
  cs->bRefsStale = rc!=SQLITE_OK;
  return rc;
}

const char *chunkStoreFilename(ChunkStore *cs){ return cs->file.zFilename; }

int chunkStoreReserveBatchSlot(
  ChunkWriteBatch *pBatch, int nData, ChunkWriteSlot *pSlot
){
  ChunkStore *cs = pBatch->pStore;
  ChunkStaging *st = &cs->staging;
  i64 nNeed, iSlotOff;
  u8 *pDst;
  int maxOv = CS_WAL_CHUNK_HDR_SIZE > (4 + CHUNK_STORE_BORROW_PAD)
            ? CS_WAL_CHUNK_HDR_SIZE : (4 + CHUNK_STORE_BORROW_PAD);
  if( cs->notADatabase ) return SQLITE_NOTADB;
  if( nData<0 || nData > 0x7fffffff - maxOv ) return SQLITE_TOOBIG;
  nNeed = cs->isMemory ? ((i64)4 + nData + CHUNK_STORE_BORROW_PAD)
                       : ((i64)CS_WAL_CHUNK_HDR_SIZE + nData);
  if( !pBatch->bActive ){
    if( !cs->isMemory && st->nPending==0 && st->nMemSeg>0 ){
      csFileSegReset(st, (i64)CS_WRITEBUF_RETAIN_MAX * 32);
    }
    if( nNeed > st->nWriteBufAlloc - st->nWriteBuf ){
      int rc = csGrowWriteBufSeg(cs, nNeed);
      if( rc!=SQLITE_OK ) return rc;
    }
    pBatch->iStartWriteBuf = st->nWriteBuf; pBatch->iBase = st->iMemBase;
    pBatch->pBase = st->pWriteBuf;
    pBatch->pMemSeg = cs->isMemory ? st->pActiveMemSeg : 0;
    pBatch->nSlot = 0; pBatch->bActive = 1;
  }else{
    assert( st->pWriteBuf==pBatch->pBase && st->iMemBase==pBatch->iBase );
    if( nNeed > st->nWriteBufAlloc - st->nWriteBuf ) return SQLITE_FULL;
  }
  iSlotOff = st->nWriteBuf;
  pDst = st->pWriteBuf + (cs->isMemory ? iSlotOff : (iSlotOff - st->iMemBase));
  pSlot->iSlotOff = iSlotOff; pSlot->nData = nData;
  if( cs->isMemory ){
    pSlot->pPayload = pDst + 4;
    memset(pSlot->pPayload + nData, 0, CHUNK_STORE_BORROW_PAD);
  }else{
    pSlot->pPayload = pDst + CS_WAL_CHUNK_HDR_SIZE;
  }
  st->nWriteBuf += nNeed; pBatch->nSlot++;
  return SQLITE_OK;
}

int chunkStoreCommitReservedBatch(
  ChunkWriteBatch *pBatch, const ChunkWriteSlot *aSlot,
  const ProllyHash *aHash, int nSlot, void **ppBorrowSeg
){
  ChunkStore *cs = pBatch->pStore;
  ChunkStaging *st = &cs->staging;
  int origNPending, bHadDedup = 0, j, rc;
  if( ppBorrowSeg ) *ppBorrowSeg = 0;
  if( nSlot<=0 ){ chunkStoreAbortReservedBatch(pBatch); return SQLITE_OK; }
  assert( pBatch->bActive && nSlot==pBatch->nSlot );
  assert( st->pWriteBuf==pBatch->pBase && st->iMemBase==pBatch->iBase );
  rc = csGrowPendingN(cs, nSlot);
  if( rc!=SQLITE_OK ){ chunkStoreAbortReservedBatch(pBatch); return rc; }
  origNPending = st->nPending;
  for(j=0; j<nSlot; j++){
    int bHas = 0, nData = aSlot[j].nData;
    prollyStatAdd(cs->pStats, nHashBytes, (u64)nData);
    rc = chunkStoreHas(cs, &aHash[j], &bHas);
    if( rc!=SQLITE_OK ){
      st->nPending = origNPending; csPendHTReset(cs);
      chunkStoreAbortReservedBatch(pBatch); return rc;
    }
    if( bHas ){ csNoteStoredHit(cs, &aHash[j]); bHadDedup = 1; continue; }
    if( cs->isMemory ) CS_WRITE_U32(aSlot[j].pPayload - 4, (u32)nData);
    else csFillChunkHdr(aSlot[j].pPayload - CS_WAL_CHUNK_HDR_SIZE, &aHash[j], (u32)nData);
    {
      int idx = st->nPending;
      ChunkIndexEntry *e = &st->aPending[idx];
      ChunkStagingHT *pHT = &st->pendingHT;
      e->hash = aHash[j];
      e->offset = cs->isMemory ? (st->iMemBase + aSlot[j].iSlotOff)
                               : (aSlot[j].iSlotOff + CS_WAL_CHUNK_LEN_OFF);
      e->size = nData;
      st->aPendingZeroTail[idx] = 0;
      st->nPending = idx + 1;
      if( pHT->aBucket && pHT->nBuilt>0 && pHT->nBuilt==idx
       && idx<pHT->nNextAlloc && st->nPending <= pHT->nSize * 4 ){
        u32 b = CS_READ_U32(aHash[j].data) & (u32)(pHT->nSize - 1);
        pHT->aNext[idx] = pHT->aBucket[b]; pHT->aBucket[b] = idx;
        if( pHT->aBloom ) csStagingBloomAdd(pHT->aBloom, pHT->nBloomMask, &aHash[j]);
        pHT->nBuilt = idx + 1;
      }
      prollyStatAdd(cs->pStats, nChunkWrite, 1);
    }
  }
  if( bHadDedup && !cs->isMemory ){
    i64 dstOff = pBatch->iStartWriteBuf;
    int k;
    for(k=origNPending; k<st->nPending; k++){
      i64 srcOff = st->aPending[k].offset - CS_WAL_CHUNK_LEN_OFF;
      i64 recBytes = (i64)CS_WAL_CHUNK_HDR_SIZE + st->aPending[k].size;
      if( srcOff!=dstOff ){
        memmove(st->pWriteBuf + (dstOff - st->iMemBase),
                st->pWriteBuf + (srcOff - st->iMemBase), (size_t)recBytes);
        st->aPending[k].offset = dstOff + CS_WAL_CHUNK_LEN_OFF;
      }
      dstOff += recBytes;
    }
    st->nWriteBuf = dstOff;
  }
  pBatch->bActive = 0; pBatch->nSlot = 0;
  if( cs->isMemory ){
    if( ppBorrowSeg && pBatch->pMemSeg ){
      st->nCommittedWriteBuf = st->nWriteBuf;
      pBatch->pMemSeg->nRef++; *ppBorrowSeg = pBatch->pMemSeg;
    }
  }else if( chunkStoreStagingExceedsDrain(cs) ){
    return csDrainPendingToWal(cs);
  }
  return SQLITE_OK;
}

#endif
