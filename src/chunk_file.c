
#ifdef DOLTLITE_PROLLY

#include "chunk_store.h"
#include <string.h>

const char *chunkFileGetFilename(const ChunkFile *cf){
  return cf->zFilename;
}

sqlite3_vfs *chunkFileGetVfs(const ChunkFile *cf){
  return cf->pVfs;
}

sqlite3_file *chunkFileGetHandle(const ChunkFile *cf){
  return cf->pFile;
}

void chunkFileSetHandle(ChunkFile *cf, sqlite3_file *pFile){
  cf->pFile = pFile;
}

void chunkFileSetSize(ChunkFile *cf, i64 nSize){
  cf->iFileSize = nSize;
}

void csCloseFile(sqlite3_file *pFile){
  if( pFile ){
    sqlite3OsCloseFree(pFile);
  }
}

/* True when a DoltLite writer currently holds the graph lock on the
** .<name>-lock sidecar for canonical path zPath. Checks xAccess before
** opening read-only (no CREATE) so a Stock SQLite creator never gets a
** stray sidecar or a spurious failed-xOpen log on wrapper VFSes. */
static int csLockSidecarHeld(
  sqlite3_vfs *pVfs, const char *zPath, int *pHeld
){
  const char *zBase = strrchr(zPath, '/');
  int nDir, exists = 0, rc;
  char *zRaw, *zLock = 0;
  sqlite3_file *pFile = 0;

  *pHeld = 0;
#ifdef _WIN32
  {
    const char *zB = strrchr(zPath, '\\');
    if( zB && (!zBase || zB>zBase) ) zBase = zB;
  }
#endif
  nDir = zBase ? (int)(zBase - zPath) + 1 : 0;
  zBase = zBase ? zBase + 1 : zPath;
  zRaw = sqlite3_mprintf("%.*s.%s-lock", nDir, zPath, zBase);
  if( !zRaw ) return SQLITE_NOMEM;
  rc = sqlite3OsAccess(pVfs, zRaw, SQLITE_ACCESS_READWRITE, &exists);
  if( rc==SQLITE_OK && exists ){
    rc = chunkStoreDupFilenameDoubleNul(zRaw, &zLock);
    if( rc==SQLITE_OK ){
      rc = sqlite3OsOpenMalloc(pVfs, zLock, &pFile,
                               SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB, 0);
      if( rc==SQLITE_OK ){
        rc = sqlite3OsCheckReservedLock(pFile, pHeld);
      }else if( rc!=SQLITE_NOMEM && rc!=SQLITE_IOERR_NOMEM ){
        rc = SQLITE_OK;
      }
      if( pFile ) sqlite3OsCloseFree(pFile);
      sqlite3_free(zLock);
    }
  }
  sqlite3_free(zRaw);
  return rc;
}

/* Determine whether a 0-byte database file has SQLite's RESERVED lock held
** by a Stock SQLite creator rather than a DoltLite writer performing its
** initial commit. A DoltLite writer holds the .<name>-lock graph lock across
** the entire publish lock on the 0-byte db file; guard against TOCTOU if the
** writer finishes and releases both locks between the two lock probes. */
int chunkStoreEmptyFileHasSqliteReservedLock(
  sqlite3_vfs *pVfs, const char *zFilename, int *pRes
){
  sqlite3_file *pFile = 0;
  char *zDup = 0;
  int outFlags = 0, res = 0, rc;

  *pRes = 0;
  rc = chunkStoreCanonicalFilename(pVfs, zFilename, &zDup, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3OsOpenMalloc(pVfs, zDup, &pFile,
                           SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                           &outFlags);
  if( rc==SQLITE_OK ){
    rc = sqlite3OsCheckReservedLock(pFile, &res);
    if( rc==SQLITE_OK && res ){
      int lockHeld = 0;
      rc = csLockSidecarHeld(pVfs, zDup, &lockHeld);
      if( rc==SQLITE_OK && lockHeld ){
        res = 0;
      }else if( rc==SQLITE_OK ){
        /* Re-verify on the same open handle: if a DoltLite writer committed
        ** and released both locks before csLockSidecarHeld ran, the file is
        ** now non-empty with DLTC magic; if it rolled back, RESERVED is clear. */
        i64 sz = 0;
        rc = sqlite3OsFileSize(pFile, &sz);
        if( rc==SQLITE_OK && sz>0 ){
          u8 aHdr[16];
          res = (sqlite3OsRead(pFile, aHdr, sizeof(aHdr), 0)==SQLITE_OK
                 && memcmp(aHdr, "SQLite format 3\000", 16)==0);
        }else if( rc==SQLITE_OK ){
          rc = sqlite3OsCheckReservedLock(pFile, &res);
          if( rc==SQLITE_OK && res ){
            rc = csLockSidecarHeld(pVfs, zDup, &lockHeld);
            if( rc==SQLITE_OK && lockHeld ) res = 0;
          }
        }
      }
    }
  }else if( rc!=SQLITE_NOMEM && rc!=SQLITE_IOERR_NOMEM ){
    rc = SQLITE_OK;
  }
  if( pFile ) sqlite3OsCloseFree(pFile);
  sqlite3_free(zDup);
  if( rc==SQLITE_OK ) *pRes = res;
  return rc;
}

#endif
