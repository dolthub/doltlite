#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "chunk_store.h"
#include "chunk_store_int.h"
#include "prolly_btree_bridge.h"

#include <string.h>

extern sqlite3_backup *orig_sqlite3_backup_init(sqlite3*,const char*,
                                                sqlite3*,const char*);
extern int orig_sqlite3_backup_step(sqlite3_backup*, int);
extern int orig_sqlite3_backup_finish(sqlite3_backup*);
extern int orig_sqlite3_backup_remaining(sqlite3_backup*);
extern int orig_sqlite3_backup_pagecount(sqlite3_backup*);

static int doltliteBackupSameFile(
  sqlite3_vfs *pSrcVfs,
  const char *zSrcFile,
  sqlite3_vfs *pDestVfs,
  const char *zDestFile,
  int *pRc
){
  char *zSrcFull = 0;
  char *zDestFull = 0;
  int nSrc;
  int nDest;
  int rc;
  int same = strcmp(zSrcFile, zDestFile)==0;

  *pRc = SQLITE_OK;
  if( sqlite3IsDoltliteMemdb(pSrcVfs) || sqlite3IsDoltliteMemdb(pDestVfs) ){
    return pSrcVfs==pDestVfs;
  }
  if( pSrcVfs!=pDestVfs ) return same;
  nSrc = pSrcVfs->mxPathname + 1;
  nDest = pDestVfs->mxPathname + 1;
  zSrcFull = sqlite3_malloc(nSrc);
  zDestFull = sqlite3_malloc(nDest);
  if( !zSrcFull || !zDestFull ){
    *pRc = SQLITE_NOMEM;
    goto backup_same_file_done;
  }
  rc = sqlite3OsFullPathname(pSrcVfs, zSrcFile, nSrc, zSrcFull);
  if( rc==SQLITE_OK ){
    rc = sqlite3OsFullPathname(pDestVfs, zDestFile, nDest, zDestFull);
  }
  if( rc!=SQLITE_OK ){
    /* Do not fall back to raw names: a path failure could start a
    ** self-overwriting backup. */
    *pRc = rc;
    goto backup_same_file_done;
  }
  same = strcmp(zSrcFull, zDestFull)==0;

backup_same_file_done:
  sqlite3_free(zSrcFull);
  sqlite3_free(zDestFull);
  return same;
}

typedef struct DoltliteBackup DoltliteBackup;
struct DoltliteBackup {
  sqlite3_backup *pOrig;  /* stock copier when both sides are legacy */
  sqlite3 *pSrcDb;
  sqlite3 *pDestDb;
  Btree *pSrcBt;
  Btree *pDestBt;
  char *zDestDb;
  char *zSrcFile;
  char *zDestFile;
  sqlite3_vfs *pSrcVfs;
  sqlite3_vfs *pDestVfs;
  int done;
  int rc;
};

static sqlite3_backup *backupInitLocked(sqlite3 *pDest, const char *zDestDb,
                                        sqlite3 *pSrc, const char *zSrcDb);

/* Hold both connection mutexes: sqlite3ErrorWithMsg allocates against
** pDest. Mutexes are recursive, so legacy backup_init may re-enter. */
sqlite3_backup *sqlite3_backup_init(sqlite3 *pDest, const char *zDestDb,
                                    sqlite3 *pSrc, const char *zSrcDb){
  sqlite3_backup *pRet;
  if( !pDest || !pSrc ) return 0;
  sqlite3_mutex_enter(pSrc->mutex);
  sqlite3_mutex_enter(pDest->mutex);
  pRet = backupInitLocked(pDest, zDestDb, pSrc, zSrcDb);
  sqlite3_mutex_leave(pDest->mutex);
  sqlite3_mutex_leave(pSrc->mutex);
  return pRet;
}

static sqlite3_backup *backupInitLocked(sqlite3 *pDest, const char *zDestDb,
                                        sqlite3 *pSrc, const char *zSrcDb){
  DoltliteBackup *p;
  ChunkStore *srcCs;
  ChunkStore *destCs;
  int iSrc, iDest;

  if( !pDest || !pSrc ) return 0;
  if( pDest==pSrc ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR,
                        "source and destination must be distinct");
    return 0;
  }

  iSrc = sqlite3FindDbName(pSrc, zSrcDb);
  iDest = sqlite3FindDbName(pDest, zDestDb);
  if( iSrc < 0 || iDest < 0 ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR, "unknown database %s",
                        iSrc<0 ? zSrcDb : zDestDb);
    return 0;
  }

  /* Two legacy DBs: stock page copier. Raw copy needs both doltlite. */
  if( !sqlite3BtreeIsDoltliteFormat(pSrc->aDb[iSrc].pBt)
   && !sqlite3BtreeIsDoltliteFormat(pDest->aDb[iDest].pBt)
  ){
    sqlite3_backup *pOrig = orig_sqlite3_backup_init(pDest, zDestDb,
                                                     pSrc, zSrcDb);
    if( !pOrig ) return 0;
    p = (DoltliteBackup*)sqlite3_malloc(sizeof(DoltliteBackup));
    if( !p ){
      (void)orig_sqlite3_backup_finish(pOrig);
      sqlite3Error(pDest, SQLITE_NOMEM);
      return 0;
    }
    memset(p, 0, sizeof(*p));
    p->pOrig = pOrig;
    return (sqlite3_backup*)p;
  }

  /* Mixed formats: page copier cannot write a chunk store. */
  if( !sqlite3BtreeIsDoltliteFormat(pSrc->aDb[iSrc].pBt)
   || !sqlite3BtreeIsDoltliteFormat(pDest->aDb[iDest].pBt)
  ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR,
        "cannot backup between a legacy SQLite database and a doltlite "
        "database");
    return 0;
  }

  srcCs = doltliteBtreeChunkStore(pSrc->aDb[iSrc].pBt);
  destCs = doltliteBtreeChunkStore(pDest->aDb[iDest].pBt);
  if( !srcCs ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR, "source database is not backed by a file");
    return 0;
  }
  if( !srcCs->isMemory && !chunkFileGetFilename(&srcCs->file) ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR, "source database is not backed by a file");
    return 0;
  }
  if( !destCs ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR, "destination database is not backed by a file");
    return 0;
  }
  if( !destCs->isMemory && !chunkFileGetFilename(&destCs->file) ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR, "destination database is not backed by a file");
    return 0;
  }
  if( destCs->readOnly || sqlite3BtreeIsReadonly(pDest->aDb[iDest].pBt)
   || chunkStoreWriteRefused(destCs)
   || (pDest->flags & SQLITE_QueryOnly)!=0 ){
    sqlite3Error(pDest, SQLITE_READONLY);
    return 0;
  }
  if( sqlite3BtreeTxnState(pDest->aDb[iDest].pBt)!=SQLITE_TXN_NONE ){
    sqlite3ErrorWithMsg(pDest, SQLITE_ERROR, "destination database is in use");
    return 0;
  }
  /* Do not raw-copy a short/garbage file (stock: SQLITE_NOTADB). */
  if( srcCs->notADatabase || destCs->notADatabase ){
    sqlite3ErrorWithMsg(pDest, SQLITE_NOTADB, "file is not a database");
    return 0;
  }
  if( !srcCs->isMemory && !destCs->isMemory ){
    int sameRc = SQLITE_OK;
    int same = doltliteBackupSameFile(chunkFileGetVfs(&srcCs->file),
                                      chunkFileGetFilename(&srcCs->file),
                                      chunkFileGetVfs(&destCs->file),
                                      chunkFileGetFilename(&destCs->file),
                                      &sameRc);
    if( sameRc!=SQLITE_OK ){
      /* Stock backup_init reports OS-layer OOM as SQLITE_NOMEM. */
      if( sameRc==SQLITE_IOERR_NOMEM ) sameRc = SQLITE_NOMEM;
      sqlite3Error(pDest, sameRc);
      return 0;
    }
    if( same ){
      sqlite3ErrorWithMsg(pDest, SQLITE_ERROR,
                          "source and destination are the same database");
      return 0;
    }
  }

  p = (DoltliteBackup*)sqlite3_malloc(sizeof(DoltliteBackup));
  if( !p ){
    sqlite3Error(pDest, SQLITE_NOMEM);
    return 0;
  }
  memset(p, 0, sizeof(*p));

  p->pSrcDb = pSrc;
  p->pDestDb = pDest;
  p->pSrcBt = pSrc->aDb[iSrc].pBt;
  p->pDestBt = pDest->aDb[iDest].pBt;
  p->pSrcVfs = chunkFileGetVfs(&srcCs->file);
  p->pDestVfs = chunkFileGetVfs(&destCs->file);
  p->zDestDb = sqlite3_mprintf("%s", zDestDb);
  if( !p->zDestDb ){
    sqlite3_free(p);
    sqlite3Error(pDest, SQLITE_NOMEM);
    return 0;
  }
  /* SQLITE_OPEN_MAIN_DB needs a double-nul name. */
  p->zSrcFile = 0;
  if( !srcCs->isMemory
   && chunkStoreDupFilenameDoubleNul(chunkFileGetFilename(&srcCs->file),
                                     &p->zSrcFile)!=SQLITE_OK ){
    sqlite3_free(p->zDestDb);
    sqlite3_free(p);
    sqlite3Error(pDest, SQLITE_NOMEM);
    return 0;
  }
  if( !destCs->isMemory
   && chunkStoreDupFilenameDoubleNul(chunkFileGetFilename(&destCs->file),
                                     &p->zDestFile)!=SQLITE_OK ){
    sqlite3_free(p->zSrcFile);
    sqlite3_free(p->zDestDb);
    sqlite3_free(p);
    sqlite3Error(pDest, SQLITE_NOMEM);
    return 0;
  }
  doltliteBtreeBackupStart(p->pSrcBt);
  return (sqlite3_backup*)p;
}

static void adoptReplacementStore(ChunkStore *destCs, ChunkStore *pTmp){
  CsWsSession *pWsNext = destCs->wsMain.pNext;
  CsWsSession *pWs = destCs->pWs;
  sqlite3_vfs *pOwnedVfs = destCs->pOwnedVfs;
  int (*xWriteGate)(void*) = destCs->xWriteGate;
  void *pWriteGateArg = destCs->pWriteGateArg;
  int (*xDefaultBusy)(void*) = destCs->xDefaultBusy;
  void *pDefaultBusyArg = destCs->pDefaultBusyArg;
  ProllyStats *pStats = destCs->pStats;
  u32 reloadGen = destCs->reloadGen;
  u8 fullFsync = destCs->fullFsync;
  u8 noSync = destCs->noSync;

  /* Detach sibling branch sessions and close the old file handle before
  ** closing destCs so chunkStoreClose neither frees attached session state
  ** nor writes close markers into the replacement handle. */
  destCs->wsMain.pNext = 0;
  destCs->pOwnedVfs = 0;
  if( chunkFileGetHandle(&destCs->file) ){
    csCloseFile(chunkFileGetHandle(&destCs->file));
    chunkFileSetHandle(&destCs->file, 0);
  }
  chunkStoreClose(destCs);

  pTmp->wsMain.pNext = pWsNext;
  pTmp->pWs = pWs;
  pTmp->pOwnedVfs = pOwnedVfs;
  pTmp->xWriteGate = xWriteGate;
  pTmp->pWriteGateArg = pWriteGateArg;
  pTmp->xDefaultBusy = xDefaultBusy;
  pTmp->pDefaultBusyArg = pDefaultBusyArg;
  pTmp->pStats = pStats;
  pTmp->reloadGen = reloadGen + 1;
  pTmp->fullFsync = fullFsync;
  pTmp->noSync = noSync;
  *destCs = *pTmp;
  memset(pTmp, 0, sizeof(*pTmp));
}

static void backupAdoptMemoryStore(
  Btree *pDestBt,
  ChunkStore *destCs,
  ChunkStore *pTmpStore,
  int *pDestLocked,
  int *pMemoryAdopted,
  char **pzPreparedBranch
){
  chunkStoreUnlock(destCs);
  *pDestLocked = 0;
  sqlite3BtreeClearCache(pDestBt);
  adoptReplacementStore(destCs, pTmpStore);
  *pMemoryAdopted = 1;
  doltliteBtreeInstallBackupBranch(pDestBt, *pzPreparedBranch);
  *pzPreparedBranch = 0;
  doltliteInvalidateBtreeWorkingState(pDestBt);
}

static int backupWriteBufferToFile(
  sqlite3_file *pFile,
  const u8 *aData,
  i64 nData
){
  i64 iOff = 0;
  while( iOff<nData ){
    i64 rem = nData - iOff;
    int nChunk = rem > 0x7fffffff ? 0x7fffffff : (int)rem;
    int rc = sqlite3OsWrite(pFile, aData + iOff, nChunk, iOff);
    if( rc!=SQLITE_OK ) return rc;
    iOff += nChunk;
  }
  return SQLITE_OK;
}

static int backupReadFileToBuffer(
  sqlite3_file *pFile,
  u8 *aData,
  i64 nData
){
  i64 iOff = 0;
  while( iOff<nData ){
    i64 rem = nData - iOff;
    int nChunk = rem > 0x7fffffff ? 0x7fffffff : (int)rem;
    int rc = sqlite3OsRead(pFile, aData + iOff, nChunk, iOff);
    if( rc!=SQLITE_OK ) return rc;
    iOff += nChunk;
  }
  return SQLITE_OK;
}

/* Stage srcCs into a private memdb image before mutating pHold so an OOM or
** source error leaves the destination untouched and consistent with destCs. */
static int backupStageAndReplaceInPlace(
  ChunkStore *srcCs,
  sqlite3_vfs *pDestVfs,
  sqlite3_file *pHold,
  const char *zName,
  int openFlags,
  ChunkStore *pTmpStore,
  int *pTmpStoreOpen
){
  ChunkStore stageStore;
  sqlite3_vfs *pStageVfs = 0;
  u8 *pStageData = 0;
  sqlite3_int64 nStageData = 0;
  u8 *pOldData = 0;
  i64 oldSize = 0;
  int rc;

  memset(&stageStore, 0, sizeof(stageStore));
  pStageVfs = sqlite3MemdbCreatePrivateVfs(
      0, 0, 0,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE);
  if( !pStageVfs ) return SQLITE_NOMEM;
  rc = chunkStoreOpen(&stageStore, pStageVfs, "x\0",
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  if( rc!=SQLITE_OK ){
    sqlite3MemdbDestroyPrivateVfs(pStageVfs);
    return rc;
  }
  stageStore.pOwnedVfs = pStageVfs;
  rc = chunkStoreCopyIntoEmpty(srcCs, &stageStore);
  if( rc==SQLITE_OK ){
    rc = sqlite3MemdbPrivateVfsData(pStageVfs, &pStageData, &nStageData, 1);
  }
  chunkStoreClose(&stageStore);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pStageData);
    return rc;
  }

  rc = sqlite3OsFileSize(pHold, &oldSize);
  if( rc==SQLITE_OK && oldSize>0 ){
    pOldData = sqlite3_malloc64((sqlite3_uint64)oldSize);
    if( !pOldData ){
      rc = SQLITE_NOMEM;
    }else{
      rc = backupReadFileToBuffer(pHold, pOldData, oldSize);
    }
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(pOldData);
    sqlite3_free(pStageData);
    return rc;
  }

  rc = backupWriteBufferToFile(pHold, pStageData, nStageData);
  if( rc==SQLITE_OK && nStageData<oldSize ){
    rc = sqlite3OsTruncate(pHold, nStageData);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreOpen(pTmpStore, pDestVfs, zName, openFlags);
    if( rc==SQLITE_OK ) *pTmpStoreOpen = 1;
  }
  if( rc!=SQLITE_OK ){
    if( oldSize>0 ){
      (void)backupWriteBufferToFile(pHold, pOldData, oldSize);
    }
    (void)sqlite3OsTruncate(pHold, oldSize);
  }
  sqlite3_free(pOldData);
  sqlite3_free(pStageData);
  return rc;
}

static int backupStepValidate(
  DoltliteBackup *p,
  ChunkStore **ppSrcCs,
  ChunkStore **ppDestCs,
  Btree **ppDestBt,
  sqlite3_vfs **ppDestVfs
){
  ChunkStore *srcCs;
  ChunkStore *destCs;
  Btree *pDestBt;
  sqlite3_vfs *pDestVfs;
  int iDest;

  if( sqlite3BtreeTxnState(p->pSrcBt)==SQLITE_TXN_WRITE ){
    return SQLITE_BUSY;
  }

  srcCs = doltliteBtreeChunkStore(p->pSrcBt);
  iDest = sqlite3FindDbName(p->pDestDb, p->zDestDb);
  if( iDest<0 ){
    sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                        "unknown database %s", p->zDestDb);
    return SQLITE_ERROR;
  }
  pDestBt = p->pDestDb->aDb[iDest].pBt;
  if( pDestBt!=p->pDestBt ){
    sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                        "unknown database %s", p->zDestDb);
    return SQLITE_ERROR;
  }
  destCs = doltliteBtreeChunkStore(pDestBt);
  if( !srcCs || !destCs ){
    sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
        "cannot backup between a legacy SQLite database and a doltlite "
        "database");
    return SQLITE_ERROR;
  }
  if( !destCs->isMemory && !chunkFileGetFilename(&destCs->file) ){
    sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                        "destination database is not backed by a file");
    return SQLITE_ERROR;
  }
  if( destCs->readOnly || sqlite3BtreeIsReadonly(pDestBt)
   || chunkStoreWriteRefused(destCs)
   || (p->pDestDb->flags & SQLITE_QueryOnly)!=0 ){
    sqlite3Error(p->pDestDb, SQLITE_READONLY);
    return SQLITE_READONLY;
  }
  if( p->zDestFile ){
    int sameRc = SQLITE_OK;
    int same = !destCs->isMemory
            && doltliteBackupSameFile(p->pDestVfs, p->zDestFile,
                                      chunkFileGetVfs(&destCs->file),
                                      chunkFileGetFilename(&destCs->file),
                                      &sameRc);
    if( sameRc!=SQLITE_OK ){
      int rc = sameRc==SQLITE_IOERR_NOMEM ? SQLITE_NOMEM : sameRc;
      sqlite3Error(p->pDestDb, rc);
      return rc;
    }
    if( !same ){
      sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                          "unknown database %s", p->zDestDb);
      return SQLITE_ERROR;
    }
  }else if( !destCs->isMemory ){
    sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                        "unknown database %s", p->zDestDb);
    return SQLITE_ERROR;
  }
  if( sqlite3BtreeTxnState(pDestBt)!=SQLITE_TXN_NONE ){
    sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                        "destination database is in use");
    return SQLITE_ERROR;
  }
  pDestVfs = chunkFileGetVfs(&destCs->file);
  if( srcCs==destCs ){
    sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                        "source and destination are the same database");
    return SQLITE_ERROR;
  }
  if( !srcCs->isMemory && !destCs->isMemory ){
    int sameRc = SQLITE_OK;
    int same = doltliteBackupSameFile(p->pSrcVfs, p->zSrcFile,
                                      pDestVfs, p->zDestFile, &sameRc);
    if( sameRc!=SQLITE_OK ){
      int rc = sameRc==SQLITE_IOERR_NOMEM ? SQLITE_NOMEM : sameRc;
      sqlite3Error(p->pDestDb, rc);
      return rc;
    }
    if( same ){
      sqlite3ErrorWithMsg(p->pDestDb, SQLITE_ERROR,
                          "source and destination are the same database");
      return SQLITE_ERROR;
    }
  }

  *ppSrcCs = srcCs;
  *ppDestCs = destCs;
  *ppDestBt = pDestBt;
  *ppDestVfs = pDestVfs;
  return SQLITE_OK;
}

static int backupStepMemory(
  Btree *pDestBt,
  ChunkStore *srcCs,
  ChunkStore *destCs,
  sqlite3_vfs *pDestVfs,
  int *pDestLocked,
  int *pMemoryAdopted,
  char **pzPreparedBranch
){
  ChunkStore tmpStore;
  int openFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                | SQLITE_OPEN_MEMORY | SQLITE_OPEN_MAIN_DB;
  int rc;

  memset(&tmpStore, 0, sizeof(tmpStore));
  rc = chunkStoreOpen(&tmpStore, pDestVfs, ":memory:", openFlags);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStoreCopyIntoEmpty(srcCs, &tmpStore);
  if( rc!=SQLITE_OK ){
    chunkStoreClose(&tmpStore);
    return rc;
  }
  backupAdoptMemoryStore(pDestBt, destCs, &tmpStore,
                         pDestLocked, pMemoryAdopted, pzPreparedBranch);
  return SQLITE_OK;
}

static int backupStepSharedMemOrBuffer(
  sqlite3 *pDestDb,
  Btree *pDestBt,
  ChunkStore *srcCs,
  ChunkStore *destCs,
  sqlite3_vfs *pDestVfs,
  int *pDestLocked,
  int *pMemoryAdopted,
  char **pzPreparedBranch
){
  /* A named memory or buffer file cannot be renamed over. Hold it open so
  ** the name stays alive, stage the source image in a private buffer before
  ** mutating it, and keep destCs locked until replacement succeeds. */
  ChunkStore tmpStore;
  sqlite3_file *pHold = 0;
  char *zName = 0;
  int tmpStoreOpen = 0;
  int openFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                | SQLITE_OPEN_MAIN_DB;
  int rc;

  memset(&tmpStore, 0, sizeof(tmpStore));
  rc = chunkStoreDupFilenameDoubleNul(
      chunkFileGetFilename(&destCs->file), &zName);
  if( rc==SQLITE_OK ){
    rc = sqlite3OsOpenMalloc(pDestVfs, zName, &pHold, openFlags, 0);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(zName);
    return rc;
  }
  if( destCs->isSharedMemory ){
    /* Another connection reads this file through its own store, which
    ** would not notice the contents being replaced under it. */
    int expectedHandles = 1 + chunkStoreOwnFileHandles(destCs);
    if( sqlite3DoltliteSharedMemHandles(pHold)>expectedHandles ){
      sqlite3OsCloseFree(pHold);
      sqlite3_free(zName);
      sqlite3ErrorWithMsg(pDestDb, SQLITE_BUSY,
                          "destination database is in use");
      return SQLITE_BUSY;
    }
  }
  rc = backupStageAndReplaceInPlace(srcCs, pDestVfs, pHold, zName, openFlags,
                                    &tmpStore, &tmpStoreOpen);
  sqlite3OsCloseFree(pHold);
  sqlite3_free(zName);
  if( rc!=SQLITE_OK ){
    if( tmpStoreOpen ) chunkStoreClose(&tmpStore);
    return rc;
  }
  backupAdoptMemoryStore(pDestBt, destCs, &tmpStore,
                         pDestLocked, pMemoryAdopted, pzPreparedBranch);
  return SQLITE_OK;
}

static void backupCloseTmpStore(ChunkStore *pTmp){
  /* The temp store is already committed (or about to be unlinked). Close its
  ** file handle first so chunkStoreClose skips silent advisory close-marker
  ** I/O, matching adoptReplacementStore. */
  if( chunkFileGetHandle(&pTmp->file) ){
    csCloseFile(chunkFileGetHandle(&pTmp->file));
    chunkFileSetHandle(&pTmp->file, 0);
  }
  chunkStoreClose(pTmp);
}

static int backupStepOnDisk(
  Btree *pDestBt,
  ChunkStore *srcCs,
  ChunkStore *destCs,
  sqlite3_vfs *pDestVfs,
  const char *zDestFile,
  const ProllyHash *pProofTip,
  char **pzPreparedBranch,
  int *pReplaced
){
  ChunkStore tmpStore;
  char *zTmpFile = 0;
  int tmpStoreOpen = 0;
  int retainTmp = 0;
  int openFlags;
  int rc;

  memset(&tmpStore, 0, sizeof(tmpStore));
  {
    /* A fixed name under the destination's graph lock: two backups into
    ** one destination never stage at once, and the next backup finds what
    ** a crashed one left behind. */
    char *zTmpRaw = sqlite3_mprintf("%s-backup-tmp", zDestFile);
    if( !zTmpRaw ) return SQLITE_NOMEM;
    rc = chunkStoreDupFilenameDoubleNul(zTmpRaw, &zTmpFile);
    sqlite3_free(zTmpRaw);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = sqlite3OsDelete(pDestVfs, zTmpFile, 0);
  if( rc==SQLITE_IOERR_DELETE_NOENT ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ) rc = csLockSidecarDelete(pDestVfs, zTmpFile);
  if( rc!=SQLITE_OK ) goto on_disk_done;

  openFlags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
            | SQLITE_OPEN_EXCLUSIVE | SQLITE_OPEN_MAIN_DB;
  {
    sqlite3_file *pModeFile = 0;
    rc = sqlite3OsOpenMalloc(pDestVfs, zTmpFile, &pModeFile, openFlags, 0);
    if( rc==SQLITE_OK ) rc = sqlite3OsDoltliteModeOf(pModeFile, zDestFile, 0);
    if( pModeFile ) sqlite3OsCloseFree(pModeFile);
    if( rc!=SQLITE_OK ) goto on_disk_done;
  }
  rc = chunkStoreOpen(&tmpStore, pDestVfs, zTmpFile, openFlags);
  if( rc!=SQLITE_OK ) goto on_disk_done;
  tmpStoreOpen = 1;
  tmpStore.fullFsync = destCs->fullFsync;
  rc = chunkStoreCopyIntoEmpty(srcCs, &tmpStore);
  if( rc!=SQLITE_OK ) goto on_disk_done;
  backupCloseTmpStore(&tmpStore);
  tmpStoreOpen = 0;

#if SQLITE_OS_WIN
  {
    int hadDestFile = (chunkFileGetHandle(&destCs->file) != 0);
    csCloseFile(chunkFileGetHandle(&destCs->file));
    chunkFileSetHandle(&destCs->file, 0);
    rc = chunkStoreReplaceLockedFile(destCs, zTmpFile, &retainTmp, pReplaced);
    if( *pReplaced ){
      /* The temporary store is gone under its own name; its graph-lock
      ** sidecar would otherwise outlive it. A delete that fails here (an
      ** injected OOM among them) fails the backup, exactly like the
      ** pre-replace delete of the same name above. */
      int rcDel = csLockSidecarDelete(pDestVfs, zTmpFile);
      int rcProof;
      if( rc==SQLITE_OK ) rc = rcDel;
      doltliteBtreeInstallBackupBranch(pDestBt, *pzPreparedBranch);
      *pzPreparedBranch = 0;
      rcProof = chunkStorePublishPathReplacementProof(
          destCs, &destCs->refs.committedRefsHash, pProofTip);
      if( rc==SQLITE_OK ) rc = rcProof;
    }
    if( *pReplaced || hadDestFile ){
      sqlite3_file *pReopened = 0;
      int rcReopen = sqlite3OsOpenMalloc(
          pDestVfs, chunkFileGetFilename(&destCs->file), &pReopened,
          SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB, 0);
      if( rcReopen==SQLITE_OK ){
        chunkFileSetHandle(&destCs->file, pReopened);
      }else if( rc==SQLITE_OK ){
        rc = rcReopen;
      }
    }
  }
#else
  rc = chunkStoreReplaceLockedFile(destCs, zTmpFile, &retainTmp, pReplaced);
  if( *pReplaced ){
    /* The temporary store is gone under its own name; its graph-lock
    ** sidecar would otherwise outlive it. A delete that fails here (an
    ** injected OOM among them) fails the backup, exactly like the
    ** pre-replace delete of the same name above. */
    int rcDel = csLockSidecarDelete(pDestVfs, zTmpFile);
    int rcProof;
    if( rc==SQLITE_OK ) rc = rcDel;
    doltliteBtreeInstallBackupBranch(pDestBt, *pzPreparedBranch);
    *pzPreparedBranch = 0;
    rcProof = chunkStorePublishPathReplacementProof(
        destCs, &destCs->refs.committedRefsHash, pProofTip);
    if( rc==SQLITE_OK ) rc = rcProof;
  }
#endif

on_disk_done:
  if( tmpStoreOpen ) backupCloseTmpStore(&tmpStore);
  if( zTmpFile ){
    if( rc!=SQLITE_OK && !*pReplaced && !retainTmp ){
      (void)sqlite3OsDelete(pDestVfs, zTmpFile, 0);
      (void)csLockSidecarDelete(pDestVfs, zTmpFile);
    }
    sqlite3_free(zTmpFile);
  }
  return rc;
}

int sqlite3_backup_step(sqlite3_backup *pBackup, int nPage){
  DoltliteBackup *p = (DoltliteBackup*)pBackup;
  ChunkStore *srcCs = 0;
  ChunkStore *destCs = 0;
  Btree *pDestBt = 0;
  sqlite3_vfs *pDestVfs = 0;
  char *zPreparedBranch = 0;
  ProllyHash replacementProofTip;
  int replaced = 0;
  int rc;
  int closeSrcTxn = 0;
  int destLocked = 0;
  int memoryAdopted = 0;
  (void)nPage;

  memset(&replacementProofTip, 0, sizeof(replacementProofTip));

  if( p && p->pOrig ) return orig_sqlite3_backup_step(p->pOrig, nPage);
  if( !p ) return SQLITE_DONE;
  if( p->done ) return SQLITE_DONE;
  if( p->rc!=SQLITE_OK && p->rc!=SQLITE_BUSY && p->rc!=SQLITE_LOCKED ){
    return p->rc;
  }

  sqlite3_mutex_enter(p->pSrcDb->mutex);
  sqlite3BtreeEnter(p->pSrcBt);
  sqlite3_mutex_enter(p->pDestDb->mutex);

  rc = backupStepValidate(p, &srcCs, &destCs, &pDestBt, &pDestVfs);
  if( rc!=SQLITE_OK ) goto backup_step_done;

  if( sqlite3BtreeTxnState(p->pSrcBt)==SQLITE_TXN_NONE ){
    closeSrcTxn = 1;
    rc = sqlite3BtreeBeginTrans(p->pSrcBt, 0, 0);
    if( rc!=SQLITE_OK ) goto backup_step_done;
  }

  rc = chunkStoreLockAndRefresh(destCs);
  if( rc!=SQLITE_OK ) goto backup_step_done;
  destLocked = 1;

  /* Refresh learned the dest file was replaced; do not rename over it. */
  if( destCs->movedReadOnly ){
    rc = SQLITE_READONLY;
    p->rc = rc;
    sqlite3Error(p->pDestDb, rc);
    goto backup_step_done;
  }

  rc = doltliteBtreePrepareBackupBranch(
      pDestBt, srcCs, &zPreparedBranch, &replacementProofTip);
  if( rc!=SQLITE_OK ) goto backup_step_done;

  if( destCs->isMemory ){
    rc = backupStepMemory(pDestBt, srcCs, destCs, pDestVfs,
                          &destLocked, &memoryAdopted, &zPreparedBranch);
  }else if( destCs->isSharedMemory || destCs->isBuffer ){
    rc = backupStepSharedMemOrBuffer(p->pDestDb, pDestBt, srcCs, destCs,
                                     pDestVfs, &destLocked, &memoryAdopted,
                                     &zPreparedBranch);
  }else{
    rc = backupStepOnDisk(pDestBt, srcCs, destCs, pDestVfs, p->zDestFile,
                          &replacementProofTip, &zPreparedBranch, &replaced);
  }

backup_step_done:
  sqlite3_free(zPreparedBranch);

  if( destLocked ){
    chunkStoreUnlock(destCs);
    destLocked = 0;
  }

  if( (rc == SQLITE_OK || replaced) && !memoryAdopted ){
    int rcRefresh;
    /* The copied file is already installed. This refresh only re-reads its
    ** manifest into the destination connection. A disk I/O error leaves that
    ** connection stale; the next use adopts the path. It is not a failed
    ** backup. An allocation failure still is: the caller has to see NOMEM. */
    destCs->adoptReplacement = 1;
    rcRefresh = chunkStoreLockAndRefresh(destCs);
    if( rcRefresh==SQLITE_OK ){
      /* Dest now reflects the renamed file; reload catalog next txn. */
      doltliteInvalidateBtreeWorkingState(pDestBt);
      chunkStoreUnlock(destCs);
    }else if( (rcRefresh&0xff)==SQLITE_IOERR
           && rcRefresh!=SQLITE_IOERR_NOMEM ){
      /* Cleared inside the refresh before the failed reload, and
      ** LockAndRefresh released the lock. */
      destCs->adoptReplacement = 1;
    }else{
      destCs->adoptReplacement = 1;
      if( rc==SQLITE_OK ) rc = rcRefresh;
    }
  }

  if( closeSrcTxn ){
    int rcClose = sqlite3BtreeCommitPhaseOne(p->pSrcBt, 0);
    if( rcClose==SQLITE_OK ){
      rcClose = sqlite3BtreeCommitPhaseTwo(p->pSrcBt, 0);
    }
    if( rc==SQLITE_OK ) rc = rcClose;
  }

  if( memoryAdopted || replaced ){
    sqlite3BtreeClearCache(pDestBt);
    sqlite3ResetAllSchemasOfConnection(p->pDestDb);
  }

  sqlite3_mutex_leave(p->pDestDb->mutex);
  sqlite3BtreeLeave(p->pSrcBt);
  sqlite3_mutex_leave(p->pSrcDb->mutex);

  if( rc==SQLITE_IOERR_NOMEM ){
    rc = SQLITE_NOMEM_BKPT;
  }
  p->rc = rc;
  if( rc == SQLITE_OK ){
    p->done = 1;
    return SQLITE_DONE;
  }
  return rc;
}

int sqlite3_backup_finish(sqlite3_backup *pBackup){
  DoltliteBackup *p = (DoltliteBackup*)pBackup;
  int rc;
  if( !p ) return SQLITE_OK;
  if( p->pOrig ){
    rc = orig_sqlite3_backup_finish(p->pOrig);
    sqlite3_free(p);
    return rc;
  }
  sqlite3_mutex_enter(p->pSrcDb->mutex);
  sqlite3BtreeEnter(p->pSrcBt);
  doltliteBtreeBackupFinish(p->pSrcBt);
  sqlite3BtreeLeave(p->pSrcBt);
  sqlite3_mutex_leave(p->pSrcDb->mutex);
  rc = p->rc==SQLITE_DONE ? SQLITE_OK : p->rc;
  sqlite3_mutex_enter(p->pDestDb->mutex);
  sqlite3Error(p->pDestDb, rc);
  sqlite3_mutex_leave(p->pDestDb->mutex);
  sqlite3_free(p->zSrcFile);
  sqlite3_free(p->zDestFile);
  sqlite3_free(p->zDestDb);
  sqlite3_free(p);
  return rc;
}

int sqlite3_backup_remaining(sqlite3_backup *pBackup){
  DoltliteBackup *p = (DoltliteBackup*)pBackup;
  if( p && p->pOrig ) return orig_sqlite3_backup_remaining(p->pOrig);
  if( !p ) return 0;
  return p->done ? 0 : 1;
}

int sqlite3_backup_pagecount(sqlite3_backup *pBackup){
  DoltliteBackup *p = (DoltliteBackup*)pBackup;
  if( p && p->pOrig ) return orig_sqlite3_backup_pagecount(p->pOrig);
  if( !p ) return 0;
  return 1;
}

#endif
