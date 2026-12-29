
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "chunk_store.h"
#include "chunk_store_int.h"
#include "doltlite_internal.h"
#include "doltlite_gc_int.h"

#include <string.h>

/* mode=ro and immutable=1 are not compacted writes. Stock's ATTACH of the
** target decides the message: a missing mode=ro path cannot be opened, a
** non-empty SQLite database already exists, and every other readonly open
** refuses the write. immutable=1 still creates a zero-byte file. */
static int gcVacuumIntoReadonly(
  sqlite3 *db,
  sqlite3_vfs *pVfs,
  const char *zPath,
  const char *zOriginal,
  unsigned int flags,
  int bImmutable,
  const char **pzPhase
){
  sqlite3_file *pProbe = 0;
  unsigned int probeFlags;
  i64 sz = 0;
  int nHdr = 0;
  int rc;
  char aHdr[16];

  if( bImmutable && (flags & SQLITE_OPEN_READONLY)==0 ){
    probeFlags = flags;
    probeFlags &= ~(unsigned int)SQLITE_OPEN_READONLY;
    probeFlags |= SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                | SQLITE_OPEN_MAIN_DB;
  }else{
    probeFlags = flags | SQLITE_OPEN_MAIN_DB;
  }
  /* zPath is a plain double-NUL name. Leaving URI set would make unixOpen
  ** read option bytes that this copy does not have. */
  probeFlags &= ~(unsigned int)SQLITE_OPEN_URI;

  rc = sqlite3OsOpenMalloc(pVfs, zPath, &pProbe, (int)probeFlags, 0);
  if( rc!=SQLITE_OK || !pProbe ){
    if( pProbe ) sqlite3OsCloseFree(pProbe);
    sqlite3ErrorWithMsg(db, rc==SQLITE_OK ? SQLITE_CANTOPEN : rc,
                        "unable to open database: %s", zOriginal);
    *pzPhase = sqlite3_errmsg(db);
    return rc==SQLITE_OK ? SQLITE_CANTOPEN : rc;
  }
  rc = sqlite3OsFileSize(pProbe, &sz);
  if( rc==SQLITE_OK && sz>=16 ){
    rc = sqlite3OsRead(pProbe, aHdr, 16, 0);
    if( rc==SQLITE_OK ) nHdr = 16;
    else if( rc==SQLITE_IOERR_SHORT_READ ) rc = SQLITE_OK;
  }
  sqlite3OsCloseFree(pProbe);
  if( rc!=SQLITE_OK ){
    sqlite3ErrorWithMsg(db, rc, "unable to open database: %s", zOriginal);
    *pzPhase = sqlite3_errmsg(db);
    return rc;
  }
  if( sz>0 && nHdr==16 && memcmp(aHdr, "SQLite format 3", 16)==0 ){
    *pzPhase = "output file already exists";
    return SQLITE_ERROR;
  }
  *pzPhase = "attempt to write a readonly database";
  return SQLITE_READONLY;
}

/* unixOpen requires a main-database name to be absolute. The parsed URI
** name can still be relative, so resolve it on the target VFS first. */
static int gcVacuumIntoAbsolute(sqlite3_vfs *pVfs, char **pzPath){
  int nPath;
  int rc;
  char *zFull;
  char *zAbs = 0;

  if( !pVfs || !pzPath || !*pzPath ) return SQLITE_NOMEM;
  nPath = pVfs->mxPathname + 1;
  if( nPath<2 ) return SQLITE_CANTOPEN;
  zFull = sqlite3_malloc(nPath);
  if( !zFull ) return SQLITE_NOMEM;
  rc = sqlite3OsFullPathname(pVfs, *pzPath, nPath, zFull);
#if SQLITE_OS_WIN
  if( rc==SQLITE_OK || rc==SQLITE_OK_SYMLINK ){
    char *z = zFull;
    if( !(zFull[0]=='\\' && zFull[1]=='\\'
       && (zFull[2]=='?' || zFull[2]=='.') && zFull[3]=='\\') ){
      while( *z ){
        if( *z=='\\' ) *z = '/';
        z++;
      }
    }
  }
#endif
  if( rc==SQLITE_OK_SYMLINK ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ) rc = chunkStoreDupFilenameDoubleNul(zFull, &zAbs);
  sqlite3_free(zFull);
  if( rc==SQLITE_OK && zAbs ){
    sqlite3_free(*pzPath);
    *pzPath = zAbs;
    return SQLITE_OK;
  }
  sqlite3_free(zAbs);
  return rc==SQLITE_OK ? SQLITE_NOMEM : rc;
}

/* Compare a canonicalized destination path against the source database path
** so VACUUM INTO targeting the same file fails immediately instead of
** acquiring the destination sidecar lock and deadlocking against the source
** graph lock. */
static int gcVacuumIntoSamePath(
  sqlite3_vfs *pSrcVfs,
  const char *zSrc,
  const char *zDestAbs,
  int *pbSame
){
  char *zSrcAbs = 0;
  int rc;

  *pbSame = 0;
  if( !zSrc || !zDestAbs ) return SQLITE_OK;
  rc = chunkStoreDupFilenameDoubleNul(zSrc, &zSrcAbs);
  if( rc!=SQLITE_OK ) return rc;
  if( pSrcVfs ){
    rc = gcVacuumIntoAbsolute(pSrcVfs, &zSrcAbs);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zSrcAbs);
      return rc;
    }
  }
#if SQLITE_OS_WIN
  *pbSame = sqlite3_stricmp(zSrcAbs, zDestAbs)==0;
#else
  *pbSame = strcmp(zSrcAbs, zDestAbs)==0;
#endif
  sqlite3_free(zSrcAbs);
  return SQLITE_OK;
}

static int gcVacuumIntoOpenRc(int rc){
  int base = rc & 0xff;
  return base==SQLITE_CANTOPEN || base==SQLITE_READONLY;
}

static void gcVacuumIntoOpenMsg(sqlite3 *db, int rc, const char *zName,
                                const char **pzPhase){
  sqlite3ErrorWithMsg(db, rc, "unable to open database: %s", zName ? zName : "");
  *pzPhase = sqlite3_errmsg(db);
}

/* A failed VACUUM INTO leaves nothing beside the target: drop the
** reservation sidecar unless it was there before this call. Peers writing
** the same target still exclude each other on the output file itself. */
static void gcVacuumIntoAbandonDest(
  sqlite3_vfs *pVfs,
  const char *zPath,
  CsFileLock pLock,
  char **pzLockName,
  int bSidecarWasThere
){
  csFileUnlock(pLock, pzLockName);
  if( pLock && !bSidecarWasThere ) csLockSidecarDelete(pVfs, zPath);
}

static void gcVacuumIntoDiscardEphemeral(sqlite3_vfs *pVfs, const char *zPath){
  if( !pVfs || !zPath || !zPath[0] ) return;
  sqlite3OsDelete(pVfs, zPath, 0);
  csLockSidecarDelete(pVfs, zPath);
}

static int gcVacuumIntoTakeSourceError(
  sqlite3 *db,
  ChunkStore *cs,
  int rc,
  const char **pzPhase,
  const char *zFallback
){
  int srcRc = SQLITE_OK;
  char *zSrcErr = chunkStoreSourceTakeError(cs, &srcRc);
  if( zSrcErr ){
    if( srcRc!=SQLITE_OK ) rc = srcRc;
    sqlite3ErrorWithMsg(db, rc, "%s", zSrcErr);
    *pzPhase = sqlite3_errmsg(db);
    sqlite3_free(zSrcErr);
  }else{
    *pzPhase = zFallback;
  }
  return rc;
}

typedef struct GcVacuumTarget GcVacuumTarget;
struct GcVacuumTarget {
  sqlite3_vfs *pVfs;
  char *zPath;
  char *zOwnedOut;
  int bMem;
  int bEphemeral;
};

static int gcVacuumIntoResolveTarget(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zOut,
  GcVacuumTarget *pOut,
  const char **pzPhase
){
  const char *zUser = zOut;
  char *zFile = 0;
  char *zErr = 0;
  unsigned int openFlags;
  int bImmutable = 0;
  int rc;

  memset(pOut, 0, sizeof(*pOut));
  /* Stock VACUUM INTO '' writes a temporary database and discards it. */
  if( zOut[0]==0 ){
    sqlite3_uint64 r = 0;
    sqlite3_randomness((int)sizeof(r), &r);
    pOut->zOwnedOut = sqlite3_mprintf("%s-vacuum-%llx",
                                      chunkFileGetFilename(&cs->file),
                                      (unsigned long long)r);
    if( !pOut->zOwnedOut ) return SQLITE_NOMEM;
    zOut = pOut->zOwnedOut;
    pOut->bEphemeral = 1;
  }

  /* Same flag adjustment stock VACUUM makes before ATTACH parses zOut. */
  openFlags = (unsigned int)db->openFlags;
  openFlags &= ~(unsigned int)SQLITE_OPEN_READONLY;
  openFlags |= SQLITE_OPEN_CREATE | SQLITE_OPEN_READWRITE;
  rc = sqlite3ParseUri(db->pVfs ? db->pVfs->zName : 0, zOut, &openFlags,
                       &pOut->pVfs, &zFile, &zErr);
  if( rc!=SQLITE_OK ){
    if( zErr ){
      sqlite3ErrorWithMsg(db, rc, "%s", zErr);
      *pzPhase = sqlite3_errmsg(db);
      sqlite3_free(zErr);
    }else{
      *pzPhase = "out of memory";
    }
    return rc;
  }
  pOut->bMem = ((openFlags & SQLITE_OPEN_MEMORY)!=0)
               || sqlite3IsMemdb(pOut->pVfs);
  bImmutable = sqlite3_uri_boolean(zFile, "immutable", 0);
  rc = chunkStoreDupFilenameDoubleNul(zFile, &pOut->zPath);
  sqlite3_free_filename(zFile);
  if( rc!=SQLITE_OK ){
    *pzPhase = "out of memory";
    return rc;
  }
  if( pOut->bMem && !sqlite3IsMemdb(pOut->pVfs) ){
    pOut->pVfs = sqlite3_vfs_find("memdb");
    if( !pOut->pVfs ){
      sqlite3ErrorWithMsg(db, SQLITE_ERROR, "no such vfs: memdb");
      *pzPhase = sqlite3_errmsg(db);
      return SQLITE_ERROR;
    }
  }
  if( !pOut->bMem ){
    rc = gcVacuumIntoAbsolute(pOut->pVfs, &pOut->zPath);
    if( rc!=SQLITE_OK ){
      if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
        *pzPhase = "out of memory";
      }else{
        gcVacuumIntoOpenMsg(db, rc, zUser, pzPhase);
      }
      return rc;
    }
  }
  if( (openFlags & SQLITE_OPEN_READONLY)
   || (bImmutable && (openFlags & SQLITE_OPEN_MEMORY)==0) ){
    return gcVacuumIntoReadonly(db, pOut->pVfs, pOut->zPath, zOut,
                                openFlags, bImmutable, pzPhase);
  }
  if( !pOut->bMem ){
    int bSame = 0;
    sqlite3_vfs *pSrcVfs = chunkFileGetVfs(&cs->file);
    rc = gcVacuumIntoSamePath(pSrcVfs ? pSrcVfs : pOut->pVfs,
                              chunkFileGetFilename(&cs->file),
                              pOut->zPath, &bSame);
    if( rc!=SQLITE_OK ){
      if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
        *pzPhase = "out of memory";
      }else{
        gcVacuumIntoOpenMsg(db, rc, zUser, pzPhase);
      }
      return rc;
    }
    if( bSame ){
      *pzPhase = "output file already exists";
      return SQLITE_ERROR;
    }
  }
  return SQLITE_OK;
}

static int gcVacuumIntoStageAndMark(
  sqlite3 *db,
  ChunkStore *cs,
  ChunkStore *pStageStore,
  int *pStageOpen,
  ChunkStore **ppCompactSrc,
  GcMarks *pMarked,
  int *pMarksInit,
  const char **pzPhase
){
  int rc;

  *ppCompactSrc = cs;
  if( cs->pChunkSource ){
    int stageFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                   | SQLITE_OPEN_MEMORY | SQLITE_OPEN_MAIN_DB;
    memset(pStageStore, 0, sizeof(*pStageStore));
    rc = chunkStoreOpen(pStageStore, chunkFileGetVfs(&cs->file), ":memory:",
                        stageFlags);
    if( rc==SQLITE_OK ){
      pStageStore->fullFsync = cs->fullFsync;
      *pStageOpen = 1;
      rc = chunkStoreCopyIntoEmpty(cs, pStageStore);
    }
    if( rc!=SQLITE_OK ){
      return gcVacuumIntoTakeSourceError(db, cs, rc, pzPhase,
                                         "vacuum into mark phase failed");
    }
    *ppCompactSrc = pStageStore;
  }
  rc = doltliteGcMarksInit(pMarked, *ppCompactSrc);
  if( rc!=SQLITE_OK ){
    *pzPhase = "vacuum into mark phase failed";
    return rc;
  }
  *pMarksInit = 1;
  rc = doltliteGcMarkReachable(db, *ppCompactSrc, pMarked);
  if( rc!=SQLITE_OK ){
    return gcVacuumIntoTakeSourceError(db, cs, rc, pzPhase,
                                       "vacuum into mark phase failed");
  }
  return SQLITE_OK;
}

static int gcVacuumIntoBusyHandler(void *pArg){
  sqlite3 *db = (sqlite3*)pArg;
  return sqlite3InvokeBusyHandler(&db->busyHandler);
}

/* Build the compacted image from a source snapshot, including its working
** state. The destination must be empty or absent and uses ATTACH filename rules. */
int doltliteGcVacuumInto(
  sqlite3 *db,
  int iDb,
  const char *zOut,
  const char **pzPhase
){
  ChunkStore *cs;
  ChunkStore *pCompactSrc = 0;
  ChunkStore stageStore;
  GcVacuumTarget target;
  int stageOpen = 0;
  int bLocked = 0;
  int marksInit = 0;
  int bDestReserved = 0;
  int bDiscardEphemeral = 0;
  int bTargetNonEmpty = 0;
  GcMarks marked;
  ChunkIndexEntry *aNewIndex = 0;
  int nNewIndex = 0;
  i64 nNewData = 0;
  i64 finalSize = 0;
  sqlite3_file *pOutFile = 0;
  CsFileLock pDestLock = 0;
  char *zDestLockName = 0;
  int bDestSidecar = 1;
  const char *zUser;
  int bRefreshed = 0;
  int rc;

  *pzPhase = 0;
  memset(&target, 0, sizeof(target));
  if( !db || iDb<0 || iDb>=db->nDb ) return SQLITE_ERROR;
  cs = doltliteBtreeChunkStore(db->aDb[iDb].pBt);
  if( !cs || !chunkFileGetFilename(&cs->file) || cs->isSharedMemory
   || strcmp(chunkFileGetFilename(&cs->file), ":memory:")==0 ){
    *pzPhase = "cannot VACUUM an in-memory database INTO a file";
    return SQLITE_ERROR;
  }
  if( !zOut ){
    *pzPhase = "non-text filename";
    return SQLITE_ERROR;
  }
  zUser = zOut;
  /* A literal :memory: target has no chunk-store file to write; without
  ** this the VFS would create a file named ":memory:". A file: URI that
  ** selects memdb is a different target and is written below. */
  if( strcmp(zOut, ":memory:")==0 ){
    *pzPhase = "cannot VACUUM a doltlite database INTO an in-memory target";
    return SQLITE_ERROR;
  }

  rc = gcVacuumIntoResolveTarget(db, cs, zOut, &target, pzPhase);
  if( rc!=SQLITE_OK ) goto fail;

  /* Reserve the destination before anything is examined or written there.
  ** The source graph lock says nothing about another process committing a
  ** database at this path, and the emptiness check below would otherwise be
  ** a guess that a peer can invalidate before the first byte goes out.
  ** A memdb target has no disk sidecar to lock. */
  bDiscardEphemeral = target.bEphemeral;
  if( !target.bMem ){
    rc = csLockSidecarExists(target.pVfs, target.zPath, &bDestSidecar);
    if( rc==SQLITE_OK ){
      rc = csFileLockWithBusy(target.pVfs, target.zPath, SQLITE_OPEN_READONLY,
                              gcVacuumIntoBusyHandler, db,
                              &pDestLock, &zDestLockName);
    }
    if( rc!=SQLITE_OK ){
      if( (rc & 0xff)==SQLITE_BUSY ){
        *pzPhase = "output file is in use by another connection";
        rc = SQLITE_BUSY;
      }else if( gcVacuumIntoOpenRc(rc) ){
        gcVacuumIntoOpenMsg(db, rc, zUser, pzPhase);
      }else{
        *pzPhase = "failed to acquire lock for vacuum into";
      }
      goto fail;
    }
    bDestReserved = 1;
  }

  rc = doltliteGcLockAndRefresh(db, cs, 1, &bRefreshed);
  if( rc!=SQLITE_OK ){
    *pzPhase = "failed to acquire lock for vacuum into";
    goto fail;
  }
  bLocked = 1;
  if( bRefreshed ) doltliteInvalidateStoreWorkingState(db, cs);

  rc = gcVacuumIntoStageAndMark(db, cs, &stageStore, &stageOpen, &pCompactSrc,
                                &marked, &marksInit, pzPhase);
  if( rc!=SQLITE_OK ) goto fail;

  rc = doltliteGcWriteCompactedTo(pCompactSrc, &marked, target.pVfs,
                                  target.zPath, 0, &bTargetNonEmpty, &pOutFile,
                                  &finalSize, &aNewIndex, &nNewIndex,
                                  &nNewData);
  if( bTargetNonEmpty ){
    *pzPhase = "output file already exists";
    rc = SQLITE_ERROR;
    goto fail;
  }
  if( rc!=SQLITE_OK ){
    if( gcVacuumIntoOpenRc(rc) ){
      gcVacuumIntoOpenMsg(db, rc, zUser, pzPhase);
    }else{
      *pzPhase = "vacuum into write failed";
    }
    goto fail;
  }

  doltliteGcMarksFree(&marked);
  if( stageOpen ) chunkStoreClose(&stageStore);
  chunkStoreUnlock(cs);
  /* The VFS keeps the open name until xClose; free it after. Hold the
  ** destination reservation until the output is closed. */
  sqlite3OsCloseFree(pOutFile);
  csFileUnlock(pDestLock, &zDestLockName);
  if( target.bEphemeral ) gcVacuumIntoDiscardEphemeral(target.pVfs, target.zPath);
  sqlite3_free(target.zPath);
  sqlite3_free(target.zOwnedOut);
  sqlite3_free(aNewIndex);
  return SQLITE_OK;

fail:
  if( marksInit ) doltliteGcMarksFree(&marked);
  if( stageOpen ) chunkStoreClose(&stageStore);
  if( bLocked ) chunkStoreUnlock(cs);
  if( bDestReserved ){
    gcVacuumIntoAbandonDest(target.pVfs, target.zPath, pDestLock, &zDestLockName,
                            bDestSidecar);
  }
  if( bDiscardEphemeral && !bTargetNonEmpty ){
    gcVacuumIntoDiscardEphemeral(target.pVfs, target.zPath);
  }
  sqlite3_free(target.zPath);
  sqlite3_free(target.zOwnedOut);
  sqlite3_free(aNewIndex);
  return rc;
}

#endif
