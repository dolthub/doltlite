
#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "../ext/blake3/blake3.h"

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

/* Windows verbatim paths (\\?\) keep their backslashes, and drive-relative
** paths ("C:foo.db") have ':' as their final directory/drive boundary. */
const char *csLastPathSep(const char *zPath){
  const char *z = strrchr(zPath, '/');
#if SQLITE_OS_WIN
  const char *zB = strrchr(zPath, '\\');
  if( zB && (!z || zB>z) ) z = zB;
  if( !z && zPath[0] && zPath[1]==':' ) z = zPath + 1;
#endif
  return z;
}

/* Length of the parent directory prefix ending at zSep (non-NULL). Keeps
** the trailing separator for drive roots ("C:/", "C:\\", "\\\\?\\C:\\")
** and drive-relative prefixes ("C:") on Windows, and "/" on Unix. */
int csParentDirLen(const char *zPath, const char *zSep){
  int nDir = (int)(zSep - zPath);
  if( zSep==zPath ) return 1;
#if SQLITE_OS_WIN
  if( *zSep==':' ) return nDir + 1;
  if( nDir==2 && zPath[1]==':' ) return nDir + 1;
  if( nDir==6 && zPath[0]=='\\' && zPath[1]=='\\'
   && (zPath[2]=='?' || zPath[2]=='.') && zPath[3]=='\\'
   && zPath[5]==':' ){
    return nDir + 1;
  }
#endif
  return nDir;
}

/* True when a DoltLite writer currently holds the graph lock on the
** .<name>-lock sidecar for canonical path zPath. Checks xAccess before
** opening read-only (no CREATE) so a Stock SQLite creator never gets a
** stray sidecar or a spurious failed-xOpen log on wrapper VFSes. */
static int csLockSidecarHeld(
  sqlite3_vfs *pVfs, const char *zPath, int *pHeld
){
  const char *zBase = csLastPathSep(zPath);
  int nDir, exists = 0, rc;
  char *zRaw, *zLock = 0;
  sqlite3_file *pFile = 0;

  *pHeld = 0;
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

/* Classify WAL damage: mid-stream, declared gap, or torn tail. */
int csWalClassifyDamage(
  ChunkStore *cs,
  i64 damageAbs,
  i64 iEnd,
  int *pAction,
  i64 *pResumeAbs
){
  u8 *buf;
  int rc = SQLITE_OK;
  i64 q = damageAbs + 1;
  i64 last = iEnd - 5;
  /* Scan to WAL end: a sealed root past a capped window proves the
  ** damage was committed; stopping early would rewind it as TORN. */
  *pAction = CS_DAMAGE_TORN;
  *pResumeAbs = 0;
  if( q > last ) return SQLITE_OK;
  buf = sqlite3_malloc(CS_SCAN_WINDOW);
  if( !buf ) return SQLITE_NOMEM;
  while( q <= last ){
    i64 nAvail = iEnd - q;
    int n = nAvail > (i64)CS_SCAN_WINDOW ? CS_SCAN_WINDOW : (int)nAvail;
    int i;
    rc = sqlite3OsRead(cs->file.pFile, buf, n, q);
    if( rc != SQLITE_OK ) goto damage_done;
    for(i=0; i+5<=n && q+i<=last; i++){
      if( buf[i]==CS_WAL_TAG_ROOT && CS_READ_U32(buf+i+1)==CHUNK_STORE_MAGIC ){
        u8 aRoot[1 + CHUNK_MANIFEST_SIZE];
        i64 cand = q + i;
        if( cand + 1 + CHUNK_MANIFEST_SIZE > iEnd ) continue;
        aRoot[0] = CS_WAL_TAG_ROOT;
        rc = sqlite3OsRead(cs->file.pFile, aRoot + 1, CHUNK_MANIFEST_SIZE,
                           cand + 1);
        if( rc != SQLITE_OK ) goto damage_done;
        if( csWalRootRecordValid(cs, aRoot, cand, 0, 1) ){
          const u8 *m = aRoot + 1;
          i64 durableTo = CS_READ_I64(m + CS_MANIFEST_DURABLE_TO_OFF);
          i64 batchStart = CS_READ_I64(m + CS_MANIFEST_BATCH_START_OFF);
          if( durableTo > damageAbs ){
            *pAction = CS_DAMAGE_MIDSTREAM;
            goto damage_done;
          }
          if( batchStart > damageAbs ){
            *pAction = CS_DAMAGE_RESUME;
            *pResumeAbs = batchStart;
            goto damage_done;
          }
        }
      }
    }
    if( (i64)n >= nAvail ) break;
    q += n - 4;
  }

damage_done:
  sqlite3_free(buf);
  return rc;
}

/* Verify that a WAL chunk body hashes to pExpectedHash. Sets *pbMatch=1 on
** match, 0 on mismatch or short read. */
static int csWalChunkBodyMatches(
  sqlite3_file *pFile,
  i64 iBodyOff,
  u32 len,
  const u8 *pExpectedHash,
  u8 *aBuf,
  int nBuf,
  int *pbMatch
){
  blake3_hasher hasher;
  ProllyHash bodyHash;
  u32 nRem = len;
  i64 curOff = iBodyOff;

  *pbMatch = 0;
  blake3_hasher_init(&hasher);
  while( nRem > 0 ){
    int toRead = nRem > (u32)nBuf ? nBuf : (int)nRem;
    int rc = sqlite3OsRead(pFile, aBuf, toRead, curOff);
    if( rc==SQLITE_IOERR_SHORT_READ ) return SQLITE_OK;
    if( rc!=SQLITE_OK ) return rc;
    blake3_hasher_update(&hasher, aBuf, (size_t)toRead);
    curOff += toRead;
    nRem -= (u32)toRead;
  }
  blake3_hasher_finalize(&hasher, bodyHash.data, PROLLY_HASH_SIZE);
  *pbMatch = (memcmp(bodyHash.data, pExpectedHash, PROLLY_HASH_SIZE)==0);
  return SQLITE_OK;
}

int csWalkWalTail(
  ChunkStore *cs,
  i64 iFrom,
  i64 iEnd,
  int sectorSize,
  int bValidateManifest,
  int bStopAtFirstRoot,
  int *pHasRoot,
  i64 *pLastRootEnd
){
  u8 aRec[1 + CHUNK_MANIFEST_SIZE];
  u8 aStack[4096];
  u8 *aHeap = 0;
  i64 iPos = iFrom;
  i64 iZeroStart = 0;
  i64 iSkipTarget = 0;
  int bSkipped = 0;
  int rc = SQLITE_OK;

  if( pHasRoot ) *pHasRoot = 0;
  while( iPos < iEnd ){
    int n = (int)MIN(iEnd - iPos, (i64)sizeof(aRec));
    i64 iNext = 0;
    int bDamage = 0;
    rc = sqlite3OsRead(cs->file.pFile, aRec, n, iPos);
    if( rc==SQLITE_IOERR_SHORT_READ ){ rc = SQLITE_OK; break; }
    if( rc!=SQLITE_OK ) break;

    if( aRec[0]==CS_WAL_TAG_CHUNK ){
      if( n < CS_WAL_CHUNK_HDR_SIZE ){
        bDamage = 1;
      }else{
        u32 len = CS_READ_U32(aRec + CS_WAL_CHUNK_LEN_OFF);
        if( len > (u32)0x7fffffff
         || (u64)iPos + CS_WAL_CHUNK_HDR_SIZE + len > (u64)iEnd ){
          bDamage = 1;
        }else{
          u8 *pBuf = aStack;
          int nBuf = (int)sizeof(aStack);
          int bMatch = 0;
          if( len > (u32)sizeof(aStack) ){
            if( !aHeap ){
              aHeap = sqlite3_malloc(CS_SCAN_WINDOW);
              if( !aHeap ){ rc = SQLITE_NOMEM; break; }
            }
            pBuf = aHeap;
            nBuf = CS_SCAN_WINDOW;
          }
          rc = csWalChunkBodyMatches(cs->file.pFile,
                                     iPos + CS_WAL_CHUNK_HDR_SIZE, len,
                                     aRec + CS_WAL_CHUNK_HASH_OFF,
                                     pBuf, nBuf, &bMatch);
          if( rc!=SQLITE_OK ) break;
          if( !bMatch ){
            bDamage = 1;
          }else{
            iNext = iPos + CS_WAL_CHUNK_HDR_SIZE + (i64)len;
            bSkipped = 0;
          }
        }
      }
    }else if( aRec[0]==CS_WAL_TAG_ROOT && n==(int)sizeof(aRec)
           && csWalRootRecordValid(cs, aRec, iPos, 1, bValidateManifest) ){
      i64 batchStart = CS_READ_I64(aRec + 1 + CS_MANIFEST_BATCH_START_OFF);
      if( iSkipTarget>0 && batchStart>0 && batchStart<iSkipTarget ){
        /* The zero span we skipped belonged to this batch's missing chunks. */
        iPos = iZeroStart;
        bDamage = 1;
      }else{
        iNext = iPos + (i64)sizeof(aRec);
        if( pHasRoot ) *pHasRoot = 1;
        if( pLastRootEnd ) *pLastRootEnd = iNext;
        if( bStopAtFirstRoot ) break;
        if( CS_READ_I64(aRec + 1 + CS_MANIFEST_NEXT_OFF_OFF) > iNext ){
          iNext = CS_READ_I64(aRec + 1 + CS_MANIFEST_NEXT_OFF_OFF);
        }
        bSkipped = 0;
        iZeroStart = 0;
        iSkipTarget = 0;
      }
    }else if( aRec[0]==0 && sectorSize>1 && !bSkipped
           && (iPos % sectorSize)!=0 ){
      /* A writer that pads its batches starts on the next sector. */
      iZeroStart = iPos;
      iNext = csAlignUpSector(iPos, sectorSize);
      iSkipTarget = iNext;
      bSkipped = 1;
    }else if( aRec[0]==0 ){
      int bZero = 0;
      rc = csTailIsZero(cs, iPos, iEnd, &bZero);
      if( rc!=SQLITE_OK ) break;
      if( bZero ) break;
      bDamage = 1;
    }else{
      bDamage = 1;
    }

    if( bDamage ){
      int action = CS_DAMAGE_TORN;
      i64 resumeAbs = 0;
      rc = csWalClassifyDamage(cs, iPos, iEnd, &action, &resumeAbs);
      if( rc==SQLITE_IOERR_SHORT_READ ){ rc = SQLITE_OK; break; }
      if( rc!=SQLITE_OK ) break;
      if( action==CS_DAMAGE_MIDSTREAM ){
        rc = SQLITE_CORRUPT;
        break;
      }
      if( action==CS_DAMAGE_RESUME && resumeAbs > iPos && resumeAbs < iEnd ){
        iPos = resumeAbs;
        bSkipped = 0;
        iZeroStart = 0;
        iSkipTarget = 0;
        continue;
      }
      break;
    }

    if( iNext<=iPos ) break;
    iPos = iNext;
  }
  sqlite3_free(aHeap);
  return rc;
}

/* Whether the records from iFrom reach a verified sealed root. A torn last
** commit whose chunk body did not reach disk has none; a later valid root
** confirming damaged bytes before it surfaces SQLITE_CORRUPT so mid-stream
** committed history is never truncated. */
int csTailHasSealedRoot(
  ChunkStore *cs,
  i64 iFrom,
  i64 physSize,
  int sectorSize,
  int *pHas
){
  return csWalkWalTail(cs, iFrom, physSize, sectorSize, 0, 1, pHas, 0);
}

static i64 csTestPendingDrainLimit = 0;
static u64 csTestPendingDrainCount = 0;

void chunkStoreSetPendingDrainLimitForTest(i64 nBytes){
  csTestPendingDrainLimit = nBytes > 0 ? nBytes : 0;
}

u64 chunkStorePendingDrainCountForTest(void){
  return csTestPendingDrainCount;
}

void csNotePendingDrain(void){
  csTestPendingDrainCount++;
}

i64 csPendingDrainLimit(void){
  if( csTestPendingDrainLimit > 0 ) return csTestPendingDrainLimit;
#if defined(SQLITE_TEST) || defined(DOLTLITE_MECH_REPRO)
  {
    const char *zEnv = getenv("DOLTLITE_CHUNK_PENDING_DRAIN_LIMIT");
    if( zEnv && zEnv[0] ){
      int n = atoi(zEnv);
      if( n>0 ) return (i64)n;
    }
  }
#endif
  return (i64)CS_PENDING_DRAIN_LIMIT;
}

int csFileLockWithBusy(
  sqlite3_vfs *pVfs,
  const char *path,
  int openFlags,
  int (*xBusy)(void*),
  void *pBusyArg,
  CsFileLock *ppFile,
  char **pzName
){
  int rc;
  do {
    rc = csFileLock(pVfs, path, openFlags, ppFile, pzName);
  }while( rc==SQLITE_BUSY && xBusy && xBusy(pBusyArg) );
  return rc;
}

int csTruncateUnsealedTail(
  ChunkStore *cs,
  i64 iLogicalEnd,
  i64 iPhysSize,
  int bNeedLock
){
  int rc;
  if( iPhysSize <= iLogicalEnd ) return SQLITE_OK;
  if( !cs->isBuffer ){
    int bSealed = 0;
    rc = csTailHasSealedRoot(cs, iLogicalEnd, iPhysSize,
                             csClampedSectorSize(cs->file.pFile), &bSealed);
    if( rc!=SQLITE_OK ) return rc;
    if( bSealed ) return SQLITE_BUSY_SNAPSHOT;
    if( bNeedLock ){
      /* Only called with bNeedLock=1 from best-effort csReclaimTail() on
      ** rollback/reload, where callers ignore failure and must not stall
      ** for a long busy_timeout while a reader holds SHARED. */
      rc = csOsLockExclusive(cs->file.pFile, 100);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  rc = sqlite3OsTruncate(cs->file.pFile, iLogicalEnd);
  if( bNeedLock && !cs->isBuffer ){
    int rc2 = sqlite3OsUnlock(cs->file.pFile, SQLITE_LOCK_NONE);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}

#endif
