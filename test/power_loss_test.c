/*
** Power-loss / write-reordering simulator VFS and full-lifecycle crash
** recovery test suite for DoltLite.
**
** Wraps the default SQLite VFS, records every xWrite and xTruncate between
** xSync barriers, and materializes reordered / partial / torn crash images
** (reverse-order late-root writes, random 512B/4096B sector subsets,
** partial-sector tears, dropped/partial xTruncate, and non-PSOW sector
** collateral damage) across WAL commits, large chunks, V3 WAL checkpoints,
** dolt_gc()/VACUUM compaction, and sqlite3_backup.
**
** Also verifies PRAGMA fullfsync=ON/OFF -> SQLITE_SYNC_FULL/NORMAL
** propagation across every durability path.
*/

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
#include <unistd.h>
#include "sqlite3.h"
#include "lib/c_test_sql.h"

#define PL_VFS_NAME "powerloss_sim_vfs"
#define PL_ALIGN8(n) (((n) + 7) & ~7)

typedef enum PlOpKind {
  PL_OP_WRITE = 1,
  PL_OP_TRUNC = 2
} PlOpKind;

typedef struct PlOp {
  PlOpKind kind;
  sqlite3_int64 offset;
  int len;
  unsigned char *data;
} PlOp;

typedef struct PlEpoch {
  unsigned char *baseBuf;
  size_t baseLen;
  PlOp *aOps;
  int nOps;
  int syncFlags;
  int hasTruncate;
} PlEpoch;

typedef struct PlSyncStats {
  int nNormalMain;
  int nFullMain;
  int nNormalGcTmp;
  int nFullGcTmp;
  int nNormalBackupTmp;
  int nFullBackupTmp;
  int nNormalOther;
  int nFullOther;
} PlSyncStats;

typedef struct PlVfsState {
  sqlite3_vfs *pBase;
  int realOff;
  int powersafeOverwrite;
  int sectorSize;
  int bRecording;
  char zTrackPath[1024];
  unsigned char *aSynced;
  size_t nSynced;
  PlOp *aOps;
  int nOps;
  int nOpsAlloc;
  PlEpoch *aEpochs;
  int nEpochs;
  int nEpochsAlloc;
  PlSyncStats syncStats;
} PlVfsState;

typedef struct PlFile {
  sqlite3_file base;
  sqlite3_file *pReal;
  char *zFullPath;
  int bIsLock;
  int bIsGcTmp;
  int bIsBackupTmp;
} PlFile;

static PlVfsState g_pl;
static sqlite3_vfs g_plVfs;
static int g_vfsRegistered = 0;
static int g_testSeq = 0;
static int g_totalCrashImages = 0;
static int g_totalCleanOpens = 0;
static int g_totalCorruptOpens = 0;
static int g_totalPostSyncCorrupt = 0;

/* Deterministic xorshift64 PRNG */
static uint64_t plRngNext(uint64_t *pState){
  uint64_t x = *pState;
  if( x==0 ) x = 0x9e3779b97f4a7c15ULL;
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  *pState = x;
  return x;
}

static int plHasSuffix(const char *zStr, const char *zSuffix){
  size_t nStr, nSuf;
  if( !zStr || !zSuffix ) return 0;
  nStr = strlen(zStr);
  nSuf = strlen(zSuffix);
  if( nStr < nSuf ) return 0;
  return strcmp(zStr + (nStr - nSuf), zSuffix)==0;
}

static int plReadWholeFile(const char *zPath, unsigned char **ppBuf, size_t *pnBuf){
  FILE *f;
  long sz;
  unsigned char *buf = 0;
  *ppBuf = 0;
  *pnBuf = 0;
  f = fopen(zPath, "rb");
  if( !f ) return 0;
  if( fseek(f, 0, SEEK_END)!=0 ){ fclose(f); return -1; }
  sz = ftell(f);
  if( sz < 0 ){ fclose(f); return -1; }
  if( fseek(f, 0, SEEK_SET)!=0 ){ fclose(f); return -1; }
  if( sz > 0 ){
    buf = (unsigned char *)malloc((size_t)sz);
    if( !buf ){ fclose(f); return -1; }
    if( fread(buf, 1, (size_t)sz, f)!=(size_t)sz ){
      free(buf);
      fclose(f);
      return -1;
    }
  }
  fclose(f);
  *ppBuf = buf;
  *pnBuf = (size_t)sz;
  return 0;
}

static int plWriteWholeFile(const char *zPath, const unsigned char *pBuf, size_t nBuf){
  FILE *f = fopen(zPath, "wb");
  if( !f ) return -1;
  if( nBuf > 0 && fwrite(pBuf, 1, nBuf, f)!=nBuf ){
    fclose(f);
    return -1;
  }
  if( fclose(f)!=0 ) return -1;
  return 0;
}

static void plFreeOps(PlOp *aOps, int nOps){
  int i;
  for(i=0; i<nOps; i++){
    free(aOps[i].data);
  }
  free(aOps);
}

static void plResetEpochs(void){
  int i;
  for(i=0; i<g_pl.nEpochs; i++){
    free(g_pl.aEpochs[i].baseBuf);
    plFreeOps(g_pl.aEpochs[i].aOps, g_pl.aEpochs[i].nOps);
  }
  free(g_pl.aEpochs);
  g_pl.aEpochs = 0;
  g_pl.nEpochs = 0;
  g_pl.nEpochsAlloc = 0;
}

static void plStopTracking(void){
  g_pl.bRecording = 0;
  g_pl.zTrackPath[0] = 0;
  free(g_pl.aSynced);
  g_pl.aSynced = 0;
  g_pl.nSynced = 0;
  plFreeOps(g_pl.aOps, g_pl.nOps);
  g_pl.aOps = 0;
  g_pl.nOps = 0;
  g_pl.nOpsAlloc = 0;
}

static void plApplyOpToBuf(unsigned char **ppBuf, size_t *pnBuf, const PlOp *pOp){
  if( pOp->kind==PL_OP_TRUNC ){
    size_t newSz = pOp->offset > 0 ? (size_t)pOp->offset : 0;
    if( newSz < *pnBuf ){
      *pnBuf = newSz;
    }else if( newSz > *pnBuf ){
      unsigned char *nb = (unsigned char *)realloc(*ppBuf, newSz);
      if( nb ){
        memset(nb + *pnBuf, 0, newSz - *pnBuf);
        *ppBuf = nb;
        *pnBuf = newSz;
      }
    }
  }else if( pOp->kind==PL_OP_WRITE && pOp->len > 0 && pOp->offset >= 0 ){
    size_t endOff = (size_t)pOp->offset + (size_t)pOp->len;
    if( endOff > *pnBuf ){
      unsigned char *nb = (unsigned char *)realloc(*ppBuf, endOff);
      if( !nb ) return;
      memset(nb + *pnBuf, 0, endOff - *pnBuf);
      *ppBuf = nb;
      *pnBuf = endOff;
    }
    memcpy(*ppBuf + (size_t)pOp->offset, pOp->data, (size_t)pOp->len);
  }
}

static void plRecordOp(PlOpKind kind, sqlite3_int64 offset, const void *data, int len){
  PlOp *op;
  if( g_pl.nOps >= g_pl.nOpsAlloc ){
    int nNew = g_pl.nOpsAlloc ? g_pl.nOpsAlloc * 2 : 32;
    PlOp *aNew = (PlOp *)realloc(g_pl.aOps, (size_t)nNew * sizeof(PlOp));
    if( !aNew ) return;
    g_pl.aOps = aNew;
    g_pl.nOpsAlloc = nNew;
  }
  op = &g_pl.aOps[g_pl.nOps++];
  op->kind = kind;
  op->offset = offset;
  op->len = len;
  op->data = 0;
  if( kind==PL_OP_WRITE && len > 0 ){
    op->data = (unsigned char *)malloc((size_t)len);
    if( op->data ) memcpy(op->data, data, (size_t)len);
  }
}

static void plCaptureEpoch(int syncFlags, int bAdvanceBaseline){
  PlEpoch *ep;
  int i;
  if( g_pl.nOps <= 0 ) return;
  if( g_pl.nEpochs >= g_pl.nEpochsAlloc ){
    int nNew = g_pl.nEpochsAlloc ? g_pl.nEpochsAlloc * 2 : 16;
    PlEpoch *aNew = (PlEpoch *)realloc(g_pl.aEpochs, (size_t)nNew * sizeof(PlEpoch));
    if( !aNew ) return;
    g_pl.aEpochs = aNew;
    g_pl.nEpochsAlloc = nNew;
  }
  ep = &g_pl.aEpochs[g_pl.nEpochs++];
  memset(ep, 0, sizeof(*ep));
  ep->baseLen = g_pl.nSynced;
  if( g_pl.nSynced > 0 ){
    ep->baseBuf = (unsigned char *)malloc(g_pl.nSynced);
    if( ep->baseBuf ) memcpy(ep->baseBuf, g_pl.aSynced, g_pl.nSynced);
  }
  ep->nOps = g_pl.nOps;
  ep->syncFlags = syncFlags;
  ep->aOps = (PlOp *)calloc((size_t)g_pl.nOps, sizeof(PlOp));
  for(i=0; i<g_pl.nOps; i++){
    ep->aOps[i].kind = g_pl.aOps[i].kind;
    ep->aOps[i].offset = g_pl.aOps[i].offset;
    ep->aOps[i].len = g_pl.aOps[i].len;
    if( g_pl.aOps[i].kind==PL_OP_TRUNC ) ep->hasTruncate = 1;
    if( g_pl.aOps[i].kind==PL_OP_WRITE && g_pl.aOps[i].len > 0 ){
      ep->aOps[i].data = (unsigned char *)malloc((size_t)g_pl.aOps[i].len);
      if( ep->aOps[i].data ){
        memcpy(ep->aOps[i].data, g_pl.aOps[i].data, (size_t)g_pl.aOps[i].len);
      }
    }
  }
  if( bAdvanceBaseline ){
    for(i=0; i<g_pl.nOps; i++){
      plApplyOpToBuf(&g_pl.aSynced, &g_pl.nSynced, &g_pl.aOps[i]);
    }
    plFreeOps(g_pl.aOps, g_pl.nOps);
    g_pl.aOps = 0;
    g_pl.nOps = 0;
    g_pl.nOpsAlloc = 0;
  }
}

static void plStartTracking(const char *zPath){
  plStopTracking();
  plResetEpochs();
  if( g_pl.pBase && zPath && zPath[0] ){
    g_pl.pBase->xFullPathname(g_pl.pBase, zPath, (int)sizeof(g_pl.zTrackPath),
                              g_pl.zTrackPath);
    plReadWholeFile(g_pl.zTrackPath, &g_pl.aSynced, &g_pl.nSynced);
    g_pl.bRecording = 1;
  }
}

static void plResetSyncStats(void){
  memset(&g_pl.syncStats, 0, sizeof(g_pl.syncStats));
}

static int plIsTrackedFile(const PlFile *p){
  return g_pl.bRecording && p && p->zFullPath
      && g_pl.zTrackPath[0]
      && strcmp(p->zFullPath, g_pl.zTrackPath)==0;
}

/* ---- VFS sqlite3_io_methods ---- */

static int plIoClose(sqlite3_file *id){
  PlFile *p = (PlFile *)id;
  int rc = SQLITE_OK;
  if( p->pReal && p->pReal->pMethods ){
    rc = p->pReal->pMethods->xClose(p->pReal);
  }
  free(p->zFullPath);
  p->zFullPath = 0;
  return rc;
}

static int plIoRead(sqlite3_file *id, void *zBuf, int iAmt, sqlite3_int64 iOfst){
  PlFile *p = (PlFile *)id;
  return p->pReal->pMethods->xRead(p->pReal, zBuf, iAmt, iOfst);
}

static int plIoWrite(sqlite3_file *id, const void *zBuf, int iAmt, sqlite3_int64 iOfst){
  PlFile *p = (PlFile *)id;
  int rc = p->pReal->pMethods->xWrite(p->pReal, zBuf, iAmt, iOfst);
  if( rc==SQLITE_OK && plIsTrackedFile(p) ){
    plRecordOp(PL_OP_WRITE, iOfst, zBuf, iAmt);
  }
  return rc;
}

static int plIoTruncate(sqlite3_file *id, sqlite3_int64 size){
  PlFile *p = (PlFile *)id;
  int rc = p->pReal->pMethods->xTruncate(p->pReal, size);
  if( rc==SQLITE_OK && plIsTrackedFile(p) ){
    plRecordOp(PL_OP_TRUNC, size, 0, 0);
  }
  return rc;
}

static int plIoSync(sqlite3_file *id, int flags){
  PlFile *p = (PlFile *)id;
  int isFull = ((flags & 0x0F)==SQLITE_SYNC_FULL);
  int isNormal = ((flags & 0x0F)==SQLITE_SYNC_NORMAL);
  int rc;

  if( !p->bIsLock ){
    if( p->bIsGcTmp ){
      if( isFull ) g_pl.syncStats.nFullGcTmp++;
      else if( isNormal ) g_pl.syncStats.nNormalGcTmp++;
    }else if( p->bIsBackupTmp ){
      if( isFull ) g_pl.syncStats.nFullBackupTmp++;
      else if( isNormal ) g_pl.syncStats.nNormalBackupTmp++;
    }else if( plIsTrackedFile(p) ){
      if( isFull ) g_pl.syncStats.nFullMain++;
      else if( isNormal ) g_pl.syncStats.nNormalMain++;
    }else{
      if( isFull ) g_pl.syncStats.nFullOther++;
      else if( isNormal ) g_pl.syncStats.nNormalOther++;
    }
  }

  rc = p->pReal->pMethods->xSync(p->pReal, flags);
  if( rc==SQLITE_OK && plIsTrackedFile(p) ){
    plCaptureEpoch(flags, 1);
  }
  return rc;
}

static int plIoFileSize(sqlite3_file *id, sqlite3_int64 *pSize){
  PlFile *p = (PlFile *)id;
  return p->pReal->pMethods->xFileSize(p->pReal, pSize);
}

static int plIoLock(sqlite3_file *id, int eLock){
  PlFile *p = (PlFile *)id;
  return p->pReal->pMethods->xLock(p->pReal, eLock);
}

static int plIoUnlock(sqlite3_file *id, int eLock){
  PlFile *p = (PlFile *)id;
  return p->pReal->pMethods->xUnlock(p->pReal, eLock);
}

static int plIoCheckReservedLock(sqlite3_file *id, int *pResOut){
  PlFile *p = (PlFile *)id;
  return p->pReal->pMethods->xCheckReservedLock(p->pReal, pResOut);
}

static int plIoFileControl(sqlite3_file *id, int op, void *pArg){
  PlFile *p = (PlFile *)id;
  return p->pReal->pMethods->xFileControl(p->pReal, op, pArg);
}

static int plIoSectorSize(sqlite3_file *id){
  (void)id;
  return g_pl.sectorSize > 0 ? g_pl.sectorSize : 4096;
}

static int plIoDeviceCharacteristics(sqlite3_file *id){
  PlFile *p = (PlFile *)id;
  int dc = p->pReal->pMethods->xDeviceCharacteristics(p->pReal);
  dc &= ~(SQLITE_IOCAP_ATOMIC | SQLITE_IOCAP_ATOMIC512 | SQLITE_IOCAP_ATOMIC1K
        | SQLITE_IOCAP_ATOMIC2K | SQLITE_IOCAP_ATOMIC4K | SQLITE_IOCAP_ATOMIC8K
        | SQLITE_IOCAP_ATOMIC16K | SQLITE_IOCAP_ATOMIC32K | SQLITE_IOCAP_ATOMIC64K
        | SQLITE_IOCAP_SAFE_APPEND | SQLITE_IOCAP_SEQUENTIAL
        | SQLITE_IOCAP_BATCH_ATOMIC | SQLITE_IOCAP_POWERSAFE_OVERWRITE);
  if( g_pl.powersafeOverwrite ){
    dc |= SQLITE_IOCAP_POWERSAFE_OVERWRITE;
  }
  return dc;
}

static const sqlite3_io_methods g_plIoMethods = {
  1,
  plIoClose,
  plIoRead,
  plIoWrite,
  plIoTruncate,
  plIoSync,
  plIoFileSize,
  plIoLock,
  plIoUnlock,
  plIoCheckReservedLock,
  plIoFileControl,
  plIoSectorSize,
  plIoDeviceCharacteristics,
  0, 0, 0, 0, 0, 0
};

/* ---- VFS methods ---- */

static int plVfsOpen(
  sqlite3_vfs *pVfs, const char *zName, sqlite3_file *id,
  int flags, int *pOutFlags
){
  PlFile *p = (PlFile *)id;
  int rc;
  (void)pVfs;
  memset(p, 0, sizeof(*p));
  p->pReal = (sqlite3_file *)((char *)id + g_pl.realOff);
  rc = g_pl.pBase->xOpen(g_pl.pBase, zName, p->pReal, flags, pOutFlags);
  if( rc!=SQLITE_OK ){
    p->base.pMethods = 0;
    return rc;
  }
  if( zName && zName[0] ){
    char zFull[1024];
    if( g_pl.pBase->xFullPathname(g_pl.pBase, zName, (int)sizeof(zFull), zFull)==SQLITE_OK ){
      p->zFullPath = strdup(zFull);
    }else{
      p->zFullPath = strdup(zName);
    }
    p->bIsLock = plHasSuffix(p->zFullPath, "-lock");
    p->bIsGcTmp = plHasSuffix(p->zFullPath, "-gc-tmp");
    p->bIsBackupTmp = plHasSuffix(p->zFullPath, "-backup-tmp");
  }
  p->base.pMethods = &g_plIoMethods;
  return SQLITE_OK;
}

static int plVfsDelete(sqlite3_vfs *pVfs, const char *zName, int syncDir){
  (void)pVfs;
  return g_pl.pBase->xDelete(g_pl.pBase, zName, syncDir);
}

static int plVfsAccess(sqlite3_vfs *pVfs, const char *zName, int flags, int *pResOut){
  (void)pVfs;
  return g_pl.pBase->xAccess(g_pl.pBase, zName, flags, pResOut);
}

static int plVfsFullPathname(sqlite3_vfs *pVfs, const char *zName, int nOut, char *zOut){
  (void)pVfs;
  return g_pl.pBase->xFullPathname(g_pl.pBase, zName, nOut, zOut);
}

static void *plVfsDlOpen(sqlite3_vfs *pVfs, const char *zFilename){
  (void)pVfs;
  return g_pl.pBase->xDlOpen ? g_pl.pBase->xDlOpen(g_pl.pBase, zFilename) : 0;
}

static void plVfsDlError(sqlite3_vfs *pVfs, int nByte, char *zErrMsg){
  (void)pVfs;
  if( g_pl.pBase->xDlError ) g_pl.pBase->xDlError(g_pl.pBase, nByte, zErrMsg);
}

static void (*plVfsDlSym(sqlite3_vfs *pVfs, void *pH, const char *zSym))(void){
  (void)pVfs;
  return g_pl.pBase->xDlSym ? g_pl.pBase->xDlSym(g_pl.pBase, pH, zSym) : 0;
}

static void plVfsDlClose(sqlite3_vfs *pVfs, void *pH){
  (void)pVfs;
  if( g_pl.pBase->xDlClose ) g_pl.pBase->xDlClose(g_pl.pBase, pH);
}

static int plVfsRandomness(sqlite3_vfs *pVfs, int nByte, char *zOut){
  (void)pVfs;
  return g_pl.pBase->xRandomness(g_pl.pBase, nByte, zOut);
}

static int plVfsSleep(sqlite3_vfs *pVfs, int microseconds){
  (void)pVfs;
  return g_pl.pBase->xSleep(g_pl.pBase, microseconds);
}

static int plVfsCurrentTime(sqlite3_vfs *pVfs, double *prNow){
  (void)pVfs;
  return g_pl.pBase->xCurrentTime(g_pl.pBase, prNow);
}

static int plVfsGetLastError(sqlite3_vfs *pVfs, int nBuf, char *zBuf){
  (void)pVfs;
  return g_pl.pBase->xGetLastError(g_pl.pBase, nBuf, zBuf);
}

static int plVfsCurrentTimeInt64(sqlite3_vfs *pVfs, sqlite3_int64 *piNow){
  (void)pVfs;
  return g_pl.pBase->xCurrentTimeInt64
       ? g_pl.pBase->xCurrentTimeInt64(g_pl.pBase, piNow)
       : SQLITE_ERROR;
}

static int plRegisterVfs(void){
  if( g_vfsRegistered ) return SQLITE_OK;
  memset(&g_pl, 0, sizeof(g_pl));
  g_pl.pBase = sqlite3_vfs_find(0);
  if( !g_pl.pBase ) return SQLITE_ERROR;
  g_pl.realOff = PL_ALIGN8((int)sizeof(PlFile));
  g_pl.powersafeOverwrite = 1;
  g_pl.sectorSize = 4096;

  memset(&g_plVfs, 0, sizeof(g_plVfs));
  g_plVfs.iVersion = g_pl.pBase->iVersion >= 2 ? 2 : 1;
  g_plVfs.szOsFile = g_pl.realOff + g_pl.pBase->szOsFile;
  g_plVfs.mxPathname = g_pl.pBase->mxPathname;
  g_plVfs.zName = PL_VFS_NAME;
  g_plVfs.xOpen = plVfsOpen;
  g_plVfs.xDelete = plVfsDelete;
  g_plVfs.xAccess = plVfsAccess;
  g_plVfs.xFullPathname = plVfsFullPathname;
  g_plVfs.xDlOpen = plVfsDlOpen;
  g_plVfs.xDlError = plVfsDlError;
  g_plVfs.xDlSym = plVfsDlSym;
  g_plVfs.xDlClose = plVfsDlClose;
  g_plVfs.xRandomness = plVfsRandomness;
  g_plVfs.xSleep = plVfsSleep;
  g_plVfs.xCurrentTime = plVfsCurrentTime;
  g_plVfs.xGetLastError = plVfsGetLastError;
  g_plVfs.xCurrentTimeInt64 = plVfsCurrentTimeInt64;

  if( sqlite3_vfs_register(&g_plVfs, 0)!=SQLITE_OK ) return SQLITE_ERROR;
  g_vfsRegistered = 1;
  return SQLITE_OK;
}

static void plFreshPath(char *zOut, size_t nOut, const char *zTag){
  snprintf(zOut, nOut, "%s/pl_%s_%d_%d.db",
           DOLTLITE_TEST_TMPDIR, zTag, (int)getpid(), g_testSeq++);
  dlTestRemoveDb(zOut);
}

/* ---- Workload schema and deterministic batch writers ---- */

static int plInitWorkloadDb(sqlite3 *db){
  return dlExecSql(db,
    "BEGIN;"
    "CREATE TABLE IF NOT EXISTS t("
    "  id INTEGER PRIMARY KEY,"
    "  batch INT NOT NULL,"
    "  v BLOB NOT NULL,"
    "  vlen INT NOT NULL"
    ");"
    "CREATE TABLE IF NOT EXISTS meta("
    "  k TEXT PRIMARY KEY,"
    "  val INT NOT NULL"
    ");"
    "INSERT OR REPLACE INTO meta(k, val) VALUES ('batch', 0);"
    "COMMIT;"
  );
}

/* Write a multi-row atomic batch (batchId >= 1) with configurable blob size
** and optional dolt_commit. Every batch writes rowsPerBatch rows with IDs
** batchId*1000 + r and updates meta.batch = batchId in one transaction. */
static int plWriteBatch(
  sqlite3 *db, int batchId, int rowsPerBatch, int blobSize, int doDoltCommit
){
  int r, rc;
  sqlite3_stmt *pIns = 0;
  unsigned char *pBlob;

  pBlob = (unsigned char *)malloc((size_t)(blobSize > 0 ? blobSize : 1));
  if( !pBlob ) return SQLITE_NOMEM;
  for(r=0; r<blobSize; r++){
    pBlob[r] = (unsigned char)((batchId * 31 + r * 17 + (r >> 8) * 13) & 0xFF);
  }
  if( blobSize > 0 ){
    pBlob[0] = (unsigned char)(batchId & 0xFF);
    pBlob[blobSize - 1] = (unsigned char)((batchId ^ 0xA5) & 0xFF);
  }

  rc = dlExecSql(db, "BEGIN");
  if( rc==SQLITE_OK ){
    rc = sqlite3_prepare_v2(db,
      "INSERT OR REPLACE INTO t(id, batch, v, vlen) VALUES (?1, ?2, ?3, ?4)",
      -1, &pIns, 0);
  }
  for(r=0; rc==SQLITE_OK && r<rowsPerBatch; r++){
    if( blobSize > 2 ){
      pBlob[1] = (unsigned char)(r & 0xFF);
    }
    sqlite3_reset(pIns);
    sqlite3_bind_int(pIns, 1, batchId * 1000 + r);
    sqlite3_bind_int(pIns, 2, batchId);
    sqlite3_bind_blob(pIns, 3, pBlob, blobSize, SQLITE_STATIC);
    sqlite3_bind_int(pIns, 4, blobSize);
    rc = sqlite3_step(pIns);
    rc = (rc==SQLITE_DONE) ? SQLITE_OK : rc;
  }
  sqlite3_finalize(pIns);
  if( rc==SQLITE_OK ){
    char zSql[128];
    snprintf(zSql, sizeof(zSql),
             "INSERT OR REPLACE INTO meta(k, val) VALUES ('batch', %d)",
             batchId);
    rc = dlExecSql(db, zSql);
  }
  if( rc==SQLITE_OK ) rc = dlExecSql(db, "COMMIT");
  else dlExecSqlQuiet(db, "ROLLBACK");

  if( rc==SQLITE_OK && doDoltCommit ){
    char zSql[128];
    snprintf(zSql, sizeof(zSql), "SELECT dolt_commit('-Am', 'batch_%d')", batchId);
    rc = dlExecSql(db, zSql);
  }
  free(pBlob);
  return rc;
}

/* ---- Sector slicing and crash-image materialization ---- */

typedef struct PlSlice {
  sqlite3_int64 offset;
  int len;
  const unsigned char *data;
} PlSlice;

static int plBuildWriteSlices(
  const PlEpoch *ep, int gran, PlSlice **ppSlices, int *pnSlices
){
  int i, cap = 64, n = 0;
  PlSlice *a = (PlSlice *)malloc((size_t)cap * sizeof(PlSlice));
  *ppSlices = 0;
  *pnSlices = 0;
  if( !a ) return -1;
  for(i=0; i<ep->nOps; i++){
    const PlOp *op = &ep->aOps[i];
    sqlite3_int64 off;
    int rem;
    const unsigned char *p;
    if( op->kind!=PL_OP_WRITE || op->len<=0 ) continue;
    off = op->offset;
    rem = op->len;
    p = op->data;
    while( rem > 0 ){
      int toEnd = gran - (int)(off % gran);
      int take = rem < toEnd ? rem : toEnd;
      if( n >= cap ){
        cap *= 2;
        a = (PlSlice *)realloc(a, (size_t)cap * sizeof(PlSlice));
        if( !a ) return -1;
      }
      a[n].offset = off;
      a[n].len = take;
      a[n].data = p;
      n++;
      off += take;
      p += take;
      rem -= take;
    }
  }
  *ppSlices = a;
  *pnSlices = n;
  return 0;
}

static void plApplySlice(
  unsigned char **ppBuf, size_t *pnBuf, const PlSlice *s, int takeLen
){
  size_t endOff;
  if( takeLen <= 0 || s->offset < 0 ) return;
  if( takeLen > s->len ) takeLen = s->len;
  endOff = (size_t)s->offset + (size_t)takeLen;
  if( endOff > *pnBuf ){
    unsigned char *nb = (unsigned char *)realloc(*ppBuf, endOff);
    if( !nb ) return;
    memset(nb + *pnBuf, 0, endOff - *pnBuf);
    *ppBuf = nb;
    *pnBuf = endOff;
  }
  memcpy(*ppBuf + (size_t)s->offset, s->data, (size_t)takeLen);
}

static unsigned char *plCloneBase(const PlEpoch *ep, size_t *pnOut){
  unsigned char *buf = 0;
  *pnOut = ep->baseLen;
  if( ep->baseLen > 0 ){
    buf = (unsigned char *)malloc(ep->baseLen);
    if( buf ) memcpy(buf, ep->baseBuf, ep->baseLen);
  }
  return buf;
}

/* ---- Crash image verification (critical invariants) ---- */

typedef struct PlVerifySpec {
  const char *zLabel;
  int minBatch;
  int maxBatch;
  int rowsPerBatch;       /* -1 if variable / skip exact per-batch count */
  int bBaseHadValidDb;    /* 1 if baseBuf was an already-synced valid DB */
  int bUseSimVfs;         /* 1 to verify under powerloss_sim_vfs (non-PSOW) */
} PlVerifySpec;

static int plVerifyAtomicity(sqlite3 *db, const PlVerifySpec *spec, const char *zCase){
  int hasMeta = 0, hasT = 0;
  int metaBatch = -1, maxRowBatch = 0, badRows = 0;
  sqlite3_stmt *pStmt = 0;
  int rc;

  hasMeta = (int)dlQueryInt64(db,
    "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='meta'", -1);
  hasT = (int)dlQueryInt64(db,
    "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='t'", -1);
  if( hasMeta < 0 || hasT < 0 ){
    fprintf(stderr, "FAIL [%s]: sqlite_master query failed: %s\n",
            zCase, sqlite3_errmsg(db));
    return 0;
  }
  if( hasMeta==0 && hasT==0 ){
    /* Valid empty database (only possible before initial schema was synced). */
    if( spec->minBatch > 0 ){
      fprintf(stderr, "FAIL [%s]: recovered empty DB when minBatch=%d\n",
              zCase, spec->minBatch);
      return 0;
    }
    return 1;
  }
  if( hasMeta!=1 || hasT!=1 ){
    fprintf(stderr, "FAIL [%s]: half-created schema (hasMeta=%d hasT=%d)\n",
            zCase, hasMeta, hasT);
    return 0;
  }

  metaBatch = (int)dlQueryInt64(db, "SELECT val FROM meta WHERE k='batch'", -1);
  if( metaBatch < spec->minBatch || metaBatch > spec->maxBatch ){
    fprintf(stderr, "FAIL [%s]: meta.batch=%d out of [%d, %d]\n",
            zCase, metaBatch, spec->minBatch, spec->maxBatch);
    return 0;
  }

  maxRowBatch = (int)dlQueryInt64(db, "SELECT COALESCE(MAX(batch), 0) FROM t", -1);
  if( maxRowBatch != metaBatch ){
    fprintf(stderr, "FAIL [%s]: torn commit: max(t.batch)=%d != meta.batch=%d\n",
            zCase, maxRowBatch, metaBatch);
    return 0;
  }

  /* Verify every row's blob length & sentinel bytes match its batchId. */
  rc = sqlite3_prepare_v2(db, "SELECT id, batch, v, vlen FROM t", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL [%s]: prepare scan t failed rc=%d %s\n",
            zCase, rc, sqlite3_errmsg(db));
    return 0;
  }
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    int batch = sqlite3_column_int(pStmt, 1);
    const unsigned char *blob = (const unsigned char *)sqlite3_column_blob(pStmt, 2);
    int nBlob = sqlite3_column_bytes(pStmt, 2);
    int vlen = sqlite3_column_int(pStmt, 3);
    if( batch < 1 || batch > metaBatch || nBlob != vlen ){
      badRows++;
    }else if( vlen > 0 && blob ){
      unsigned char wantFirst = (unsigned char)(batch & 0xFF);
      unsigned char wantLast = (unsigned char)((batch ^ 0xA5) & 0xFF);
      if( blob[0]!=wantFirst || blob[vlen - 1]!=wantLast ){
        badRows++;
      }
    }
  }
  sqlite3_finalize(pStmt);
  if( rc!=SQLITE_DONE || badRows > 0 ){
    fprintf(stderr, "FAIL [%s]: row scan rc=%d badRows=%d\n", zCase, rc, badRows);
    return 0;
  }

  if( spec->rowsPerBatch > 0 && metaBatch > 0 ){
    int totalRows = (int)dlQueryInt64(db, "SELECT count(*) FROM t", -1);
    int wantRows = metaBatch * spec->rowsPerBatch;
    if( totalRows != wantRows ){
      fprintf(stderr, "FAIL [%s]: torn batch rows: got %d, want %d (metaBatch=%d)\n",
              zCase, totalRows, wantRows, metaBatch);
      return 0;
    }
  }
  return 1;
}

static int plVerifyCrashImageBuf(
  const unsigned char *pBuf, size_t nBuf,
  const PlVerifySpec *spec, const char *zCase
){
  char zCrash[512];
  sqlite3 *db = 0;
  int rc, ok = 1;
  int savedRec = g_pl.bRecording;
  const char *zVfs = spec->bUseSimVfs ? PL_VFS_NAME : 0;

  g_totalCrashImages++;
  g_pl.bRecording = 0;
  plFreshPath(zCrash, sizeof(zCrash), "crash");
  if( plWriteWholeFile(zCrash, pBuf, nBuf)!=0 ){
    fprintf(stderr, "FAIL [%s]: could not write crash image\n", zCase);
    g_pl.bRecording = savedRec;
    return 0;
  }

  rc = sqlite3_open_v2(zCrash, &db, SQLITE_OPEN_READWRITE, zVfs);
  if( rc==SQLITE_CORRUPT || rc==SQLITE_NOTADB ){
    g_totalCorruptOpens++;
    if( spec->bBaseHadValidDb ){
      g_totalPostSyncCorrupt++;
      fprintf(stderr, "FAIL [%s]: post-sync crash image failed to open with rc=%d (%s)\n",
              zCase, rc, db ? sqlite3_errmsg(db) : sqlite3_errstr(rc));
      ok = 0;
    }
    if( db ) sqlite3_close(db);
    dlTestRemoveDb(zCrash);
    g_pl.bRecording = savedRec;
    return ok;
  }
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL [%s]: unexpected open rc=%d (%s)\n",
            zCase, rc, db ? sqlite3_errmsg(db) : sqlite3_errstr(rc));
    if( db ) sqlite3_close(db);
    dlTestRemoveDb(zCrash);
    g_pl.bRecording = savedRec;
    return 0;
  }

  /* Run PRAGMA integrity_check first; opening a corrupt DB in SQLite often
  ** defers the read until the first statement. */
  {
    sqlite3_stmt *pStmt = 0;
    rc = sqlite3_prepare_v2(db, "PRAGMA integrity_check", -1, &pStmt, 0);
    if( rc==SQLITE_CORRUPT || rc==SQLITE_NOTADB ){
      g_totalCorruptOpens++;
      if( spec->bBaseHadValidDb ){
        g_totalPostSyncCorrupt++;
        fprintf(stderr, "FAIL [%s]: post-sync integrity_check prepare rc=%d (%s)\n",
                zCase, rc, sqlite3_errmsg(db));
        ok = 0;
      }
      sqlite3_finalize(pStmt);
      sqlite3_close(db);
      dlTestRemoveDb(zCrash);
      g_pl.bRecording = savedRec;
      return ok;
    }
    if( rc!=SQLITE_OK ){
      fprintf(stderr, "FAIL [%s]: integrity_check prepare rc=%d (%s)\n",
              zCase, rc, sqlite3_errmsg(db));
      sqlite3_finalize(pStmt);
      sqlite3_close(db);
      dlTestRemoveDb(zCrash);
      g_pl.bRecording = savedRec;
      return 0;
    }
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_CORRUPT || rc==SQLITE_NOTADB ){
      g_totalCorruptOpens++;
      if( spec->bBaseHadValidDb ){
        g_totalPostSyncCorrupt++;
        fprintf(stderr, "FAIL [%s]: post-sync integrity_check step rc=%d (%s)\n",
                zCase, rc, sqlite3_errmsg(db));
        ok = 0;
      }
      sqlite3_finalize(pStmt);
      sqlite3_close(db);
      dlTestRemoveDb(zCrash);
      g_pl.bRecording = savedRec;
      return ok;
    }
    if( rc!=SQLITE_ROW ){
      fprintf(stderr, "FAIL [%s]: integrity_check step rc=%d (%s)\n",
              zCase, rc, sqlite3_errmsg(db));
      sqlite3_finalize(pStmt);
      sqlite3_close(db);
      dlTestRemoveDb(zCrash);
      g_pl.bRecording = savedRec;
      return 0;
    }
    {
      const char *zRes = (const char *)sqlite3_column_text(pStmt, 0);
      if( !zRes || strcmp(zRes, "ok")!=0 ){
        sqlite3_finalize(pStmt);
        if( !spec->bBaseHadValidDb ){
          /* An uninitialized (0-byte base) file torn mid-manifest/first-WAL
          ** may open deferred-poisoned (corruptMidStream=1). Verify it refuses
          ** writes with SQLITE_CORRUPT/SQLITE_NOTADB rather than silently
          ** accepting writes onto a damaged file. */
          int wRc = dlExecSqlQuiet(db, "CREATE TABLE probe_corrupt(x)");
          g_totalCorruptOpens++;
          if( wRc!=SQLITE_CORRUPT && wRc!=SQLITE_NOTADB ){
            fprintf(stderr,
              "FAIL [%s]: uninit image failed integrity_check ('%s') yet write returned rc=%d\n",
              zCase, zRes ? zRes : "(null)", wRc);
            ok = 0;
          }
          sqlite3_close(db);
          dlTestRemoveDb(zCrash);
          g_pl.bRecording = savedRec;
          return ok;
        }
        g_totalPostSyncCorrupt++;
        fprintf(stderr, "FAIL [%s]: PRAGMA integrity_check = '%s' (want 'ok')\n",
                zCase, zRes ? zRes : "(null)");
        sqlite3_close(db);
        dlTestRemoveDb(zCrash);
        g_pl.bRecording = savedRec;
        return 0;
      }
    }
    sqlite3_finalize(pStmt);
  }

  g_totalCleanOpens++;

  /* Check data atomicity */
  if( !plVerifyAtomicity(db, spec, zCase) ){
    sqlite3_close(db);
    dlTestRemoveDb(zCrash);
    g_pl.bRecording = savedRec;
    return 0;
  }

  /* Periodically also verify read-only open of the crash image before writing. */
  if( (g_totalCleanOpens % 16)==0 ){
    sqlite3 *roDb = 0;
    int roRc = sqlite3_open_v2(zCrash, &roDb, SQLITE_OPEN_READONLY, zVfs);
    if( roRc!=SQLITE_OK || !plVerifyAtomicity(roDb, spec, zCase) ){
      fprintf(stderr, "FAIL [%s]: read-only open/verify failed rc=%d\n", zCase, roRc);
      if( roDb ) sqlite3_close(roDb);
      sqlite3_close(db);
      dlTestRemoveDb(zCrash);
      g_pl.bRecording = savedRec;
      return 0;
    }
    sqlite3_close(roDb);
  }

  /* Critical invariant: a subsequent write + commit MUST succeed (never
  ** SQLITE_BUSY_SNAPSHOT or SQLITE_CORRUPT). */
  {
    char *zErr = 0;
    rc = dlExecSqlErr(db,
      "CREATE TABLE IF NOT EXISTS post_crash(id INTEGER PRIMARY KEY, tag TEXT);"
      "INSERT OR REPLACE INTO post_crash VALUES (1, 'survived');"
      "SELECT dolt_commit('-Am', 'post_crash_commit');",
      &zErr);
    if( rc!=SQLITE_OK ){
      fprintf(stderr, "FAIL [%s]: post-crash write+commit failed rc=%d (%s)\n",
              zCase, rc, zErr ? zErr : sqlite3_errstr(rc));
      sqlite3_free(zErr);
      sqlite3_close(db);
      dlTestRemoveDb(zCrash);
      g_pl.bRecording = savedRec;
      return 0;
    }
    sqlite3_free(zErr);
  }
  sqlite3_close(db);
  db = 0;

  /* Reopen after post-crash write: integrity_check MUST be ok and new write MUST persist. */
  rc = sqlite3_open_v2(zCrash, &db, SQLITE_OPEN_READWRITE, zVfs);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL [%s]: reopen after post-crash write rc=%d\n", zCase, rc);
    if( db ) sqlite3_close(db);
    dlTestRemoveDb(zCrash);
    g_pl.bRecording = savedRec;
    return 0;
  }
  {
    char zInteg[128];
    char zTag[128];
    int rcI = dlQueryText(db, "PRAGMA integrity_check", zInteg, (int)sizeof(zInteg));
    int rcT = dlQueryText(db, "SELECT tag FROM post_crash WHERE id=1", zTag, (int)sizeof(zTag));
    if( rcI!=SQLITE_OK || strcmp(zInteg, "ok")!=0 ){
      fprintf(stderr, "FAIL [%s]: reopen integrity_check rc=%d '%s'\n",
              zCase, rcI, zInteg);
      ok = 0;
    }else if( rcT!=SQLITE_OK || strcmp(zTag, "survived")!=0 ){
      fprintf(stderr, "FAIL [%s]: post-crash row missing after reopen (rc=%d got '%s')\n",
              zCase, rcT, zTag);
      ok = 0;
    }
  }
  sqlite3_close(db);
  dlTestRemoveDb(zCrash);
  g_pl.bRecording = savedRec;
  return ok;
}

static int plVerifyEpochPowerCuts(
  const PlEpoch *ep, int epochIdx, const PlVerifySpec *spec
){
  PlSlice *s512 = 0, *s4096 = 0;
  int n512 = 0, n4096 = 0;
  int i, k, allOk = 1;
  char zCase[256];

  if( plBuildWriteSlices(ep, 512, &s512, &n512)!=0
   || plBuildWriteSlices(ep, 4096, &s4096, &n4096)!=0 ){
    free(s512);
    free(s4096);
    return 0;
  }

  /* 0. Baseline (0 ops landed) & full epoch (all ops landed) */
  {
    size_t sz = 0;
    unsigned char *buf = plCloneBase(ep, &sz);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/base", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    for(i=0; i<ep->nOps; i++) plApplyOpToBuf(&buf, &sz, &ep->aOps[i]);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/full", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);
  }

  /* Pattern A: Reverse-order / late-write-only (#6633 failure mode) */
  if( n512 >= 2 ){
    /* A1: drop first 512B sector, keep all later sectors including sealed root */
    size_t sz = 0;
    unsigned char *buf = plCloneBase(ep, &sz);
    for(i=1; i<n512; i++) plApplySlice(&buf, &sz, &s512[i], s512[i].len);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/drop_first_512", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);

    /* A2: drop first half, keep second half including sealed root */
    buf = plCloneBase(ep, &sz);
    for(i=n512/2; i<n512; i++) plApplySlice(&buf, &sz, &s512[i], s512[i].len);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/keep_second_half_512", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);

    /* A3: drop middle 512B sector, keep first + rest + sealed root */
    if( n512 >= 3 ){
      int mid = n512 / 2;
      buf = plCloneBase(ep, &sz);
      for(i=0; i<n512; i++){
        if( i==mid ) continue;
        plApplySlice(&buf, &sz, &s512[i], s512[i].len);
      }
      snprintf(zCase, sizeof(zCase), "%s/ep%d/drop_mid_512", spec->zLabel, epochIdx);
      if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
      free(buf);
    }

    /* A4: keep only last 1 or last 2 sectors (root lands alone) */
    buf = plCloneBase(ep, &sz);
    plApplySlice(&buf, &sz, &s512[n512-1], s512[n512-1].len);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/last_1_512", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);

    if( n512 >= 3 ){
      buf = plCloneBase(ep, &sz);
      plApplySlice(&buf, &sz, &s512[n512-2], s512[n512-2].len);
      plApplySlice(&buf, &sz, &s512[n512-1], s512[n512-1].len);
      snprintf(zCase, sizeof(zCase), "%s/ep%d/last_2_512", spec->zLabel, epochIdx);
      if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
      free(buf);
    }
  }

  /* A5: 4096B sector drops */
  if( n4096 >= 2 ){
    size_t sz = 0;
    unsigned char *buf = plCloneBase(ep, &sz);
    for(i=1; i<n4096; i++) plApplySlice(&buf, &sz, &s4096[i], s4096[i].len);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/drop_first_4k", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);

    buf = plCloneBase(ep, &sz);
    plApplySlice(&buf, &sz, &s4096[n4096-1], s4096[n4096-1].len);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/last_1_4k", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);
  }

  /* Pattern B: Random subsets of 512B sectors (deterministic seeds) */
  if( n512 > 0 ){
    static const int aProb[8] = { 25, 50, 75, 90, 25, 50, 75, 90 };
    for(k=0; k<8; k++){
      uint64_t rng = 0x51a70001ULL + (uint64_t)epochIdx * 1009ULL + (uint64_t)k * 37ULL;
      size_t sz = 0;
      unsigned char *buf = plCloneBase(ep, &sz);
      int forceLast = (k >= 4);
      for(i=0; i<n512; i++){
        int keep = ((int)(plRngNext(&rng) % 100) < aProb[k]);
        if( forceLast && i==n512-1 ) keep = 1;
        if( keep ) plApplySlice(&buf, &sz, &s512[i], s512[i].len);
      }
      snprintf(zCase, sizeof(zCase), "%s/ep%d/rand512_k%d_p%d%s",
               spec->zLabel, epochIdx, k, aProb[k], forceLast ? "_root" : "");
      if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
      free(buf);
    }
  }

  /* Pattern C: Random subsets of 4096B sectors */
  if( n4096 >= 2 ){
    static const int aProb[4] = { 30, 60, 50, 80 };
    for(k=0; k<4; k++){
      uint64_t rng = 0x9b310001ULL + (uint64_t)epochIdx * 2027ULL + (uint64_t)k * 53ULL;
      size_t sz = 0;
      unsigned char *buf = plCloneBase(ep, &sz);
      int forceLast = (k >= 2);
      for(i=0; i<n4096; i++){
        int keep = ((int)(plRngNext(&rng) % 100) < aProb[k]);
        if( forceLast && i==n4096-1 ) keep = 1;
        if( keep ) plApplySlice(&buf, &sz, &s4096[i], s4096[i].len);
      }
      snprintf(zCase, sizeof(zCase), "%s/ep%d/rand4k_k%d%s",
               spec->zLabel, epochIdx, k, forceLast ? "_root" : "");
      if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
      free(buf);
    }
  }

  /* Pattern D: Partial-sector tears */
  if( n512 > 0 ){
    /* D1: tear last sector in half (torn root record) */
    size_t sz = 0;
    unsigned char *buf = plCloneBase(ep, &sz);
    for(i=0; i<n512-1; i++) plApplySlice(&buf, &sz, &s512[i], s512[i].len);
    plApplySlice(&buf, &sz, &s512[n512-1], s512[n512-1].len / 2);
    snprintf(zCase, sizeof(zCase), "%s/ep%d/tear_last_half", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);

    /* D2: tear first sector in half while keeping rest + root intact */
    if( n512 >= 2 && s512[0].len >= 4 ){
      buf = plCloneBase(ep, &sz);
      plApplySlice(&buf, &sz, &s512[0], s512[0].len / 2);
      for(i=1; i<n512; i++) plApplySlice(&buf, &sz, &s512[i], s512[i].len);
      snprintf(zCase, sizeof(zCase), "%s/ep%d/tear_first_keep_root", spec->zLabel, epochIdx);
      if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
      free(buf);
    }

    /* D3: tear middle sector at odd offset while keeping rest + root */
    if( n512 >= 3 ){
      int mid = n512 / 2;
      int cut = s512[mid].len > 37 ? 37 : s512[mid].len / 2;
      buf = plCloneBase(ep, &sz);
      for(i=0; i<n512; i++){
        if( i==mid ) plApplySlice(&buf, &sz, &s512[i], cut);
        else plApplySlice(&buf, &sz, &s512[i], s512[i].len);
      }
      snprintf(zCase, sizeof(zCase), "%s/ep%d/tear_mid_keep_root", spec->zLabel, epochIdx);
      if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
      free(buf);
    }
  }

  /* Pattern E: Unsynced xTruncate permutations */
  if( ep->hasTruncate ){
    size_t sz = 0;
    unsigned char *buf;

    /* E1: drop all xTruncate ops, apply all xWrite ops */
    buf = plCloneBase(ep, &sz);
    for(i=0; i<ep->nOps; i++){
      if( ep->aOps[i].kind==PL_OP_WRITE ) plApplyOpToBuf(&buf, &sz, &ep->aOps[i]);
    }
    snprintf(zCase, sizeof(zCase), "%s/ep%d/trunc_dropped_writes_kept", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);

    /* E2: drop xTruncate AND drop first 512B write, keep last write (root) */
    if( n512 >= 2 ){
      buf = plCloneBase(ep, &sz);
      for(i=1; i<n512; i++) plApplySlice(&buf, &sz, &s512[i], s512[i].len);
      snprintf(zCase, sizeof(zCase), "%s/ep%d/trunc_dropped_late_root", spec->zLabel, epochIdx);
      if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
      free(buf);
    }

    /* E3: apply only xTruncate ops, drop all writes */
    buf = plCloneBase(ep, &sz);
    for(i=0; i<ep->nOps; i++){
      if( ep->aOps[i].kind==PL_OP_TRUNC ) plApplyOpToBuf(&buf, &sz, &ep->aOps[i]);
    }
    snprintf(zCase, sizeof(zCase), "%s/ep%d/trunc_only_no_writes", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);

    /* E4: partial truncate midway between baseLen and truncSize */
    for(i=0; i<ep->nOps; i++){
      if( ep->aOps[i].kind==PL_OP_TRUNC ){
        size_t tSz = ep->aOps[i].offset > 0 ? (size_t)ep->aOps[i].offset : 0;
        size_t midSz = (ep->baseLen + tSz) / 2;
        PlOp midTrunc;
        buf = plCloneBase(ep, &sz);
        midTrunc.kind = PL_OP_TRUNC;
        midTrunc.offset = (sqlite3_int64)midSz;
        midTrunc.len = 0;
        midTrunc.data = 0;
        plApplyOpToBuf(&buf, &sz, &midTrunc);
        if( n512 > 0 ) plApplySlice(&buf, &sz, &s512[n512-1], s512[n512-1].len);
        snprintf(zCase, sizeof(zCase), "%s/ep%d/trunc_partial_late_root", spec->zLabel, epochIdx);
        if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
        free(buf);
        break;
      }
    }
  }

  /* Pattern F: Non-PSOW collateral sector damage (zero whole 4K sector of first write) */
  if( !g_pl.powersafeOverwrite && n4096 > 0 && ep->baseLen > 0 ){
    size_t sz = 0;
    unsigned char *buf = plCloneBase(ep, &sz);
    size_t secStart = (size_t)(s4096[0].offset & ~(sqlite3_int64)4095);
    size_t secEnd = secStart + 4096;
    if( secEnd > sz ){
      unsigned char *nb = (unsigned char *)realloc(buf, secEnd);
      if( nb ){
        memset(nb + sz, 0, secEnd - sz);
        buf = nb;
        sz = secEnd;
      }
    }
    if( buf && secEnd <= sz ){
      memset(buf + secStart, 0xCC, 4096);
    }
    snprintf(zCase, sizeof(zCase), "%s/ep%d/non_psow_sector_tear", spec->zLabel, epochIdx);
    if( !plVerifyCrashImageBuf(buf, sz, spec, zCase) ) allOk = 0;
    free(buf);
  }

  free(s512);
  free(s4096);
  return allOk;
}

/* ---- Test 1: Single & multi-commit WAL workloads (small + >64KiB chunks) ---- */

static void test_wal_commits_powerloss(int psow){
  char zDb[512];
  char zLabel[128];
  sqlite3 *db = 0;
  int i, allOk = 1;
  int nEpochsBefore;
  PlVerifySpec spec;

  g_pl.powersafeOverwrite = psow;
  g_pl.sectorSize = 4096;
  plFreshPath(zDb, sizeof(zDb), psow ? "wal_psow" : "wal_nopsow");
  plStartTracking(zDb);

  check(psow ? "wal_psow_open" : "wal_nopsow_open",
        sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
  check(psow ? "wal_psow_init" : "wal_nopsow_init", plInitWorkloadDb(db)==SQLITE_OK);

  /* Verify initial DB creation epochs (baseLen may be 0 -> corrupt/empty ok). */
  memset(&spec, 0, sizeof(spec));
  snprintf(zLabel, sizeof(zLabel), "wal_init_psow%d", psow);
  spec.zLabel = zLabel;
  spec.minBatch = 0;
  spec.maxBatch = 0;
  spec.rowsPerBatch = 4;
  spec.bBaseHadValidDb = 0;
  spec.bUseSimVfs = !psow;
  for(i=0; i<g_pl.nEpochs; i++){
    if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[i], i, &spec) ) allOk = 0;
  }
  check(psow ? "wal_psow_init_epochs" : "wal_nopsow_init_epochs", allOk);

  /* Now commit 5 small batches (crosses zero-tail streak threshold) + 2 large >64KiB batches. */
  allOk = 1;
  for(i=1; i<=5; i++){
    int bEpoch;
    nEpochsBefore = g_pl.nEpochs;
    check("wal_small_batch", plWriteBatch(db, i, 4, 1500, 1)==SQLITE_OK);
    snprintf(zLabel, sizeof(zLabel), "wal_small_b%d_psow%d", i, psow);
    spec.zLabel = zLabel;
    spec.minBatch = i - 1;
    spec.maxBatch = i;
    spec.rowsPerBatch = 4;
    spec.bBaseHadValidDb = 1;
    for(bEpoch=nEpochsBefore; bEpoch<g_pl.nEpochs; bEpoch++){
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[bEpoch], bEpoch, &spec) ) allOk = 0;
    }
  }
  check(psow ? "wal_psow_small_batches" : "wal_nopsow_small_batches", allOk);

  /* Large >64 KiB chunks (96 KiB and 160 KiB blobs spanning many sectors & slices). */
  allOk = 1;
  for(i=6; i<=7; i++){
    int bEpoch;
    int blobSz = (i==6) ? 98304 : 163840;
    nEpochsBefore = g_pl.nEpochs;
    check("wal_large_batch", plWriteBatch(db, i, 2, blobSz, 1)==SQLITE_OK);
    snprintf(zLabel, sizeof(zLabel), "wal_large_b%d_psow%d", i, psow);
    spec.zLabel = zLabel;
    spec.minBatch = i - 1;
    spec.maxBatch = i;
    spec.rowsPerBatch = -1;
    spec.bBaseHadValidDb = 1;
    for(bEpoch=nEpochsBefore; bEpoch<g_pl.nEpochs; bEpoch++){
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[bEpoch], bEpoch, &spec) ) allOk = 0;
    }
  }
  check(psow ? "wal_psow_large_chunks" : "wal_nopsow_large_chunks", allOk);

  /* Clean close marker + zero-tail trim epochs */
  nEpochsBefore = g_pl.nEpochs;
  sqlite3_close(db);
  plCaptureEpoch(0, 0); /* capture unsynced csTrimZeroTail xTruncate if any */
  allOk = 1;
  snprintf(zLabel, sizeof(zLabel), "wal_close_psow%d", psow);
  spec.zLabel = zLabel;
  spec.minBatch = 7;
  spec.maxBatch = 7;
  spec.rowsPerBatch = -1;
  spec.bBaseHadValidDb = 1;
  for(i=nEpochsBefore; i<g_pl.nEpochs; i++){
    if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[i], i, &spec) ) allOk = 0;
  }
  check(psow ? "wal_psow_close_epochs" : "wal_nopsow_close_epochs", allOk);

  plStopTracking();
  plResetEpochs();
  dlTestRemoveDb(zDb);
}

/* ---- Test 2: Re-crash during recovery commit (unsynced csTruncateUnsealedTail) ---- */

static void test_recovery_truncate_powerloss(int psow){
  char zDb[512];
  char zLabel[128];
  sqlite3 *db = 0;
  unsigned char *pImg = 0;
  size_t nImg = 0;
  int i, allOk = 1, sawTrunc = 0;
  PlVerifySpec spec;

  g_pl.powersafeOverwrite = psow;
  g_pl.sectorSize = 4096;
  plFreshPath(zDb, sizeof(zDb), psow ? "rec_trunc_psow" : "rec_trunc_nopsow");
  plStartTracking(zDb);

  check("rec_trunc_open",
        sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
  check("rec_trunc_init", plInitWorkloadDb(db)==SQLITE_OK);
  check("rec_trunc_b1", plWriteBatch(db, 1, 3, 2000, 1)==SQLITE_OK);
  {
    int epStart = g_pl.nEpochs;
    check("rec_trunc_b2", plWriteBatch(db, 2, 3, 6000, 1)==SQLITE_OK);
    /* Materialize a torn-tail crash image from batch 2 (drop first 512B sector,
    ** keep rest including root -> unsealed/corrupt tail past batch 1). */
    if( g_pl.nEpochs > epStart ){
      PlEpoch *ep = &g_pl.aEpochs[g_pl.nEpochs - 1];
      PlSlice *s512 = 0;
      int n512 = 0;
      plBuildWriteSlices(ep, 512, &s512, &n512);
      pImg = plCloneBase(ep, &nImg);
      for(i=1; i<n512; i++) plApplySlice(&pImg, &nImg, &s512[i], s512[i].len);
      free(s512);
    }
  }
  sqlite3_close(db);
  db = 0;
  plStopTracking();
  plResetEpochs();

  check("rec_trunc_have_img", pImg!=0 && nImg>0);
  if( pImg ){
    dlTestRemoveDb(zDb);
    check("rec_trunc_write_img", plWriteWholeFile(zDb, pImg, nImg)==0);
    free(pImg);

    /* Open the torn-tail image and commit a new batch 2' -> triggers
    ** csTruncateUnsealedTail before appending new batch! */
    plStartTracking(zDb);
    check("rec_trunc_reopen",
          sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE, PL_VFS_NAME)==SQLITE_OK);
    check("rec_trunc_b2_prime", plWriteBatch(db, 2, 3, 4096, 1)==SQLITE_OK);
    sqlite3_close(db);
    db = 0;

    memset(&spec, 0, sizeof(spec));
    snprintf(zLabel, sizeof(zLabel), "rec_trunc_psow%d", psow);
    spec.zLabel = zLabel;
    spec.minBatch = 1;
    spec.maxBatch = 2;
    spec.rowsPerBatch = 3;
    spec.bBaseHadValidDb = 1;
    spec.bUseSimVfs = !psow;
    for(i=0; i<g_pl.nEpochs; i++){
      if( g_pl.aEpochs[i].hasTruncate ) sawTrunc = 1;
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[i], i, &spec) ) allOk = 0;
    }
    check(psow ? "rec_trunc_psow_saw_truncate" : "rec_trunc_nopsow_saw_truncate",
          sawTrunc);
    check(psow ? "rec_trunc_psow_ok" : "rec_trunc_nopsow_ok", allOk);
  }

  plStopTracking();
  plResetEpochs();
  dlTestRemoveDb(zDb);
}

/* ---- Test 3: V3 WAL checkpoints + post-checkpoint commits ---- */

static void test_wal_checkpoint_powerloss(int psow){
  char zDb[512];
  char zLabel[128];
  sqlite3 *db = 0;
  int i, allOk = 1;
  int nEpochsBefore;
  PlVerifySpec spec;

  /* Lower threshold so V3 WAL checkpoints fire after ~8 KiB of WAL data
  ** (multiple checkpoints -> multi-run V3 directory + post-checkpoint commits). */
  setenv("DOLTLITE_WAL_CHECKPOINT_THRESHOLD", "8192", 1);
  setenv("DOLTLITE_WAL_CHECKPOINT_CHUNKS", "8", 1);

  g_pl.powersafeOverwrite = psow;
  g_pl.sectorSize = 4096;
  plFreshPath(zDb, sizeof(zDb), psow ? "ckpt_psow" : "ckpt_nopsow");
  plStartTracking(zDb);

  check("ckpt_open",
        sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
  check("ckpt_init", plInitWorkloadDb(db)==SQLITE_OK);

  /* Drive 6 batches; checkpoints will trigger mid-stream (2 syncs per checkpoint:
  ** sync 1 for tree+dir, sync 2 for checkpoint root) plus post-checkpoint commits. */
  for(i=1; i<=6; i++){
    int bEpoch;
    nEpochsBefore = g_pl.nEpochs;
    check("ckpt_batch", plWriteBatch(db, i, 4, 3000, 1)==SQLITE_OK);
    snprintf(zLabel, sizeof(zLabel), "ckpt_b%d_psow%d", i, psow);
    memset(&spec, 0, sizeof(spec));
    spec.zLabel = zLabel;
    spec.minBatch = i - 1;
    spec.maxBatch = i;
    spec.rowsPerBatch = 4;
    spec.bBaseHadValidDb = 1;
    spec.bUseSimVfs = !psow;
    for(bEpoch=nEpochsBefore; bEpoch<g_pl.nEpochs; bEpoch++){
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[bEpoch], bEpoch, &spec) ) allOk = 0;
    }
  }
  /* Multiple epochs per batch confirms checkpoints actually fired. */
  check(psow ? "ckpt_psow_triggered" : "ckpt_nopsow_triggered", g_pl.nEpochs >= 10);

  /* Raise threshold back to default and run 4 consecutive small commits so
  ** zero-tail preallocation activates after the V3 checkpoint, then test
  ** reordered writes landing inside that post-checkpoint zero tail. */
  unsetenv("DOLTLITE_WAL_CHECKPOINT_THRESHOLD");
  unsetenv("DOLTLITE_WAL_CHECKPOINT_CHUNKS");
  for(i=7; i<=10; i++){
    int bEpoch;
    nEpochsBefore = g_pl.nEpochs;
    check("ckpt_post_zt_batch", plWriteBatch(db, i, 4, 1500, 1)==SQLITE_OK);
    snprintf(zLabel, sizeof(zLabel), "ckpt_zt_b%d_psow%d", i, psow);
    memset(&spec, 0, sizeof(spec));
    spec.zLabel = zLabel;
    spec.minBatch = i - 1;
    spec.maxBatch = i;
    spec.rowsPerBatch = 4;
    spec.bBaseHadValidDb = 1;
    spec.bUseSimVfs = !psow;
    for(bEpoch=nEpochsBefore; bEpoch<g_pl.nEpochs; bEpoch++){
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[bEpoch], bEpoch, &spec) ) allOk = 0;
    }
  }
  check(psow ? "ckpt_psow_epochs" : "ckpt_nopsow_epochs", allOk);

  sqlite3_close(db);
  plStopTracking();
  plResetEpochs();
  dlTestRemoveDb(zDb);
}

/* ---- Test 4: dolt_gc() / VACUUM compaction power-loss ---- */

static void test_gc_vacuum_powerloss(int psow){
  char zDb[512], zTmp[560];
  char zLabel[128];
  sqlite3 *db = 0;
  int i, allOk = 1;
  int nEpochsBefore;
  PlVerifySpec spec;

  g_pl.powersafeOverwrite = psow;
  g_pl.sectorSize = 4096;
  plFreshPath(zDb, sizeof(zDb), psow ? "gc_psow" : "gc_nopsow");
  snprintf(zTmp, sizeof(zTmp), "%s-gc-tmp", zDb);

  check("gc_open",
        sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
  check("gc_init", plInitWorkloadDb(db)==SQLITE_OK);
  for(i=1; i<=3; i++){
    check("gc_seed_batch", plWriteBatch(db, i, 4, 2500, 1)==SQLITE_OK);
  }
  /* Create dead chunks for GC to sweep. */
  check("gc_dead_branch", dlExecSql(db,
    "SELECT dolt_checkout('-b', 'tmp_gc');"
    "INSERT INTO t VALUES (50000, 99, randomblob(16384), 16384);"
    "SELECT dolt_commit('-Am', 'dead');"
    "SELECT dolt_checkout('main');"
    "SELECT dolt_branch('-D', 'tmp_gc');")==SQLITE_OK);

  /* Track the -gc-tmp file during dolt_gc() to verify crash-before-rename
  ** leaves a torn -gc-tmp alongside an intact DB, and DB still opens + GCs cleanly. */
  plStartTracking(zTmp);
  check("gc_run", dlExecSql(db, "SELECT dolt_gc()")==SQLITE_OK);
  check(psow ? "gc_psow_tmp_synced" : "gc_nopsow_tmp_synced", g_pl.nEpochs >= 1);

  /* Simulate crash before rename: write torn -gc-tmp next to intact main DB,
  ** reopen main DB, verify integrity + commit + re-GC succeeds. */
  if( g_pl.nEpochs >= 1 ){
    PlEpoch *ep = &g_pl.aEpochs[0];
    PlSlice *s4096 = 0;
    int n4096 = 0;
    unsigned char *tornTmp = 0;
    size_t nTornTmp = 0;
    plBuildWriteSlices(ep, 4096, &s4096, &n4096);
    if( n4096 > 0 ){
      plApplySlice(&tornTmp, &nTornTmp, &s4096[n4096-1], s4096[n4096-1].len);
      check("gc_write_stale_tmp", plWriteWholeFile(zTmp, tornTmp, nTornTmp)==0);
      free(tornTmp);
    }
    free(s4096);
  }
  plStopTracking();
  plResetEpochs();
  sqlite3_close(db);
  db = 0;

  /* Reopen DB with stale torn -gc-tmp present, verify + run VACUUM + post-GC commits. */
  check("gc_reopen_after_stale_tmp",
        sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE, PL_VFS_NAME)==SQLITE_OK);
  dlCheckStrEq("gc_reopen_integ", dlQueryScalarText(db, "PRAGMA integrity_check"), "ok");
  check("gc_vacuum_over_stale_tmp", dlExecSql(db, "VACUUM")==SQLITE_OK);

  /* Now track main DB for post-GC WAL commits (flat compacted index + first WAL commits). */
  plStartTracking(zDb);
  for(i=4; i<=5; i++){
    int bEpoch;
    nEpochsBefore = g_pl.nEpochs;
    check("gc_post_batch", plWriteBatch(db, i, 4, 4096, 1)==SQLITE_OK);
    snprintf(zLabel, sizeof(zLabel), "gc_post_b%d_psow%d", i, psow);
    memset(&spec, 0, sizeof(spec));
    spec.zLabel = zLabel;
    spec.minBatch = i - 1;
    spec.maxBatch = i;
    spec.rowsPerBatch = 4;
    spec.bBaseHadValidDb = 1;
    spec.bUseSimVfs = !psow;
    for(bEpoch=nEpochsBefore; bEpoch<g_pl.nEpochs; bEpoch++){
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[bEpoch], bEpoch, &spec) ) allOk = 0;
    }
  }
  check(psow ? "gc_psow_post_commits" : "gc_nopsow_post_commits", allOk);

  sqlite3_close(db);
  plStopTracking();
  plResetEpochs();
  remove(zTmp);
  dlTestRemoveDb(zDb);
}

/* ---- Test 5: doltlite_backup (sqlite3_backup API) power-loss ---- */

static void test_backup_powerloss(int psow){
  char zSrc[512], zDst[512], zTmp[560];
  char zLabel[128];
  sqlite3 *srcDb = 0, *dstDb = 0;
  sqlite3_backup *pBak = 0;
  int i, rc, allOk = 1;
  int nEpochsBefore;
  PlVerifySpec spec;

  g_pl.powersafeOverwrite = psow;
  g_pl.sectorSize = 4096;
  plFreshPath(zSrc, sizeof(zSrc), psow ? "bak_src_psow" : "bak_src_nopsow");
  plFreshPath(zDst, sizeof(zDst), psow ? "bak_dst_psow" : "bak_dst_nopsow");
  snprintf(zTmp, sizeof(zTmp), "%s-backup-tmp", zDst);

  check("bak_src_open",
        sqlite3_open_v2(zSrc, &srcDb, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
  check("bak_src_init", plInitWorkloadDb(srcDb)==SQLITE_OK);
  for(i=1; i<=3; i++){
    check("bak_src_batch", plWriteBatch(srcDb, i, 4, 3000, 1)==SQLITE_OK);
  }

  check("bak_dst_open",
        sqlite3_open_v2(zDst, &dstDb, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
  check("bak_dst_init", plInitWorkloadDb(dstDb)==SQLITE_OK);
  check("bak_dst_seed", plWriteBatch(dstDb, 1, 4, 1024, 1)==SQLITE_OK);

  /* Track -backup-tmp during sqlite3_backup to capture staging writes. */
  plStartTracking(zTmp);
  pBak = sqlite3_backup_init(dstDb, "main", srcDb, "main");
  check("bak_init", pBak!=0);
  if( pBak ){
    rc = sqlite3_backup_step(pBak, -1);
    check("bak_step_done", rc==SQLITE_DONE);
    rc = sqlite3_backup_finish(pBak);
    check("bak_finish_ok", rc==SQLITE_OK);
  }
  check(psow ? "bak_psow_tmp_synced" : "bak_nopsow_tmp_synced", g_pl.nEpochs >= 1);

  /* Verify every power-cut image of the staged -backup-tmp file itself:
  ** if power cuts before rename, dest still has its prior file; if a partial
  ** -backup-tmp were somehow opened directly, it must either reject as corrupt
  ** or satisfy all invariants cleanly. */
  if( g_pl.nEpochs >= 1 ){
    snprintf(zLabel, sizeof(zLabel), "bak_tmp_psow%d", psow);
    memset(&spec, 0, sizeof(spec));
    spec.zLabel = zLabel;
    spec.minBatch = 0;
    spec.maxBatch = 3;
    spec.rowsPerBatch = 4;
    spec.bBaseHadValidDb = 0;
    spec.bUseSimVfs = !psow;
    for(i=0; i<g_pl.nEpochs; i++){
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[i], i, &spec) ) allOk = 0;
    }
    check(psow ? "bak_psow_tmp_epochs" : "bak_nopsow_tmp_epochs", allOk);
  }

  /* Leave a stale torn -backup-tmp next to dstDb and verify dstDb still commits
  ** and handles post-backup WAL power cuts cleanly. */
  {
    unsigned char garbage[512];
    memset(garbage, 0x5A, sizeof(garbage));
    check("bak_write_stale_tmp", plWriteWholeFile(zTmp, garbage, sizeof(garbage))==0);
  }
  plStopTracking();
  plResetEpochs();

  plStartTracking(zDst);
  allOk = 1;
  for(i=4; i<=5; i++){
    int bEpoch;
    nEpochsBefore = g_pl.nEpochs;
    check("bak_post_batch", plWriteBatch(dstDb, i, 4, 4096, 1)==SQLITE_OK);
    snprintf(zLabel, sizeof(zLabel), "bak_post_b%d_psow%d", i, psow);
    memset(&spec, 0, sizeof(spec));
    spec.zLabel = zLabel;
    spec.minBatch = i - 1;
    spec.maxBatch = i;
    spec.rowsPerBatch = 4;
    spec.bBaseHadValidDb = 1;
    spec.bUseSimVfs = !psow;
    for(bEpoch=nEpochsBefore; bEpoch<g_pl.nEpochs; bEpoch++){
      if( !plVerifyEpochPowerCuts(&g_pl.aEpochs[bEpoch], bEpoch, &spec) ) allOk = 0;
    }
  }
  check(psow ? "bak_psow_post_commits" : "bak_nopsow_post_commits", allOk);

  sqlite3_close(dstDb);
  sqlite3_close(srcDb);
  plStopTracking();
  plResetEpochs();
  remove(zTmp);
  dlTestRemoveDb(zSrc);
  dlTestRemoveDb(zDst);
}

/* ---- Test 6: PRAGMA fullfsync=ON/OFF propagation across all durability paths ---- */

static void test_fullfsync_propagation(void){
  char zDb[512], zVacOut[512], zBakDst[512];
  sqlite3 *db = 0, *dst = 0;
  int mode;

  g_pl.powersafeOverwrite = 1;
  g_pl.sectorSize = 4096;

  for(mode=0; mode<=1; mode++){
    const char *zPragma = mode ? "PRAGMA fullfsync = ON" : "PRAGMA fullfsync = OFF";
    const char *zTag = mode ? "ff_on" : "ff_off";
    char zDesc[128];

    plFreshPath(zDb, sizeof(zDb), zTag);
    plFreshPath(zVacOut, sizeof(zVacOut), "vacout");
    plFreshPath(zBakDst, sizeof(zBakDst), "bakdst");

    plStartTracking(zDb);
    plResetSyncStats();
    check("ff_open",
          sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
    check("ff_pragma", dlExecSql(db, zPragma)==SQLITE_OK);

    /* 1. Normal WAL commits */
    plResetSyncStats();
    check("ff_commit",
          dlExecSql(db,
            "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
            "INSERT INTO t VALUES (1, randomblob(2048));"
            "SELECT dolt_commit('-Am', 'c1');")==SQLITE_OK);
    snprintf(zDesc, sizeof(zDesc), "%s: WAL commit sync flags", zTag);
    if( mode ){
      check(zDesc, g_pl.syncStats.nFullMain > 0 && g_pl.syncStats.nNormalMain==0);
    }else{
      check(zDesc, g_pl.syncStats.nNormalMain > 0 && g_pl.syncStats.nFullMain==0);
    }

    /* 2. V3 WAL checkpoint */
    setenv("DOLTLITE_WAL_CHECKPOINT_THRESHOLD", "4096", 1);
    setenv("DOLTLITE_WAL_CHECKPOINT_CHUNKS", "4", 1);
    plResetSyncStats();
    check("ff_ckpt_commit",
          dlExecSql(db,
            "INSERT INTO t VALUES (2, randomblob(6000));"
            "SELECT dolt_commit('-Am', 'c2');")==SQLITE_OK);
    unsetenv("DOLTLITE_WAL_CHECKPOINT_THRESHOLD");
    unsetenv("DOLTLITE_WAL_CHECKPOINT_CHUNKS");
    snprintf(zDesc, sizeof(zDesc), "%s: WAL checkpoint sync flags", zTag);
    if( mode ){
      check(zDesc, g_pl.syncStats.nFullMain >= 2 && g_pl.syncStats.nNormalMain==0);
    }else{
      check(zDesc, g_pl.syncStats.nNormalMain >= 2 && g_pl.syncStats.nFullMain==0);
    }

    /* 3. dolt_gc() compaction (-gc-tmp sync) */
    check("ff_gc_prep",
          dlExecSql(db,
            "DELETE FROM t WHERE id=1;"
            "SELECT dolt_commit('-Am', 'c3');")==SQLITE_OK);
    plResetSyncStats();
    check("ff_gc_run", dlExecSql(db, "SELECT dolt_gc()")==SQLITE_OK);
    snprintf(zDesc, sizeof(zDesc), "%s: dolt_gc tmp sync flags", zTag);
    if( mode ){
      check(zDesc, g_pl.syncStats.nFullGcTmp > 0 && g_pl.syncStats.nNormalGcTmp==0);
    }else{
      check(zDesc, g_pl.syncStats.nNormalGcTmp > 0 && g_pl.syncStats.nFullGcTmp==0);
    }

    /* 4. VACUUM INTO target sync */
    {
      char zSql[640];
      snprintf(zSql, sizeof(zSql), "VACUUM INTO '%s'", zVacOut);
      plResetSyncStats();
      check("ff_vac_into", dlExecSql(db, zSql)==SQLITE_OK);
      snprintf(zDesc, sizeof(zDesc), "%s: VACUUM INTO sync flags", zTag);
      if( mode ){
        check(zDesc, g_pl.syncStats.nFullOther > 0 && g_pl.syncStats.nNormalOther==0);
      }else{
        check(zDesc, g_pl.syncStats.nNormalOther > 0 && g_pl.syncStats.nFullOther==0);
      }
    }

    /* 5. sqlite3_backup destination sync (-backup-tmp) */
    check("ff_bak_dst_open",
          sqlite3_open_v2(zBakDst, &dst, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
    check("ff_bak_dst_pragma", dlExecSql(dst, zPragma)==SQLITE_OK);
    plResetSyncStats();
    {
      sqlite3_backup *pBak = sqlite3_backup_init(dst, "main", db, "main");
      check("ff_bak_init", pBak!=0);
      if( pBak ){
        check("ff_bak_step", sqlite3_backup_step(pBak, -1)==SQLITE_DONE);
        check("ff_bak_finish", sqlite3_backup_finish(pBak)==SQLITE_OK);
      }
    }
    snprintf(zDesc, sizeof(zDesc), "%s: sqlite3_backup tmp sync flags", zTag);
    if( mode ){
      check(zDesc, g_pl.syncStats.nFullBackupTmp > 0 && g_pl.syncStats.nNormalBackupTmp==0);
    }else{
      check(zDesc, g_pl.syncStats.nNormalBackupTmp > 0 && g_pl.syncStats.nFullBackupTmp==0);
    }
    sqlite3_close(dst);
    dst = 0;

    /* 6. Clean-close marker on close after WAL write */
    check("ff_pre_close_write",
          dlExecSql(db, "INSERT INTO t VALUES (3, randomblob(512));")==SQLITE_OK);
    plResetSyncStats();
    sqlite3_close(db);
    db = 0;
    snprintf(zDesc, sizeof(zDesc), "%s: clean-close marker sync flags", zTag);
    if( mode ){
      check(zDesc, g_pl.syncStats.nFullMain > 0 && g_pl.syncStats.nNormalMain==0);
    }else{
      check(zDesc, g_pl.syncStats.nNormalMain > 0 && g_pl.syncStats.nFullMain==0);
    }

    plStopTracking();
    plResetEpochs();
    dlTestRemoveDb(zDb);
    dlTestRemoveDb(zVacOut);
    dlTestRemoveDb(zBakDst);
  }

  /* 7. PRAGMA synchronous = OFF disables syncs on normal commits */
  plFreshPath(zDb, sizeof(zDb), "sync_off");
  plStartTracking(zDb);
  check("sync_off_open",
        sqlite3_open_v2(zDb, &db, SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE, PL_VFS_NAME)==SQLITE_OK);
  check("sync_off_pragma", dlExecSql(db, "PRAGMA synchronous = OFF")==SQLITE_OK);
  plResetSyncStats();
  check("sync_off_write",
        dlExecSql(db, "CREATE TABLE t(x); INSERT INTO t VALUES (1);")==SQLITE_OK);
  check("sync_off_no_syncs",
        g_pl.syncStats.nNormalMain==0 && g_pl.syncStats.nFullMain==0);
  sqlite3_close(db);
  plStopTracking();
  plResetEpochs();
  dlTestRemoveDb(zDb);
}

int main(void){
  printf("=== DoltLite Power-Loss / Write-Reordering Simulator Tests ===\n");
  if( !check("register_plvfs", plRegisterVfs()==SQLITE_OK) ){
    return dlTestSummary();
  }

  test_fullfsync_propagation();

  test_wal_commits_powerloss(1);
  test_wal_commits_powerloss(0);

  test_recovery_truncate_powerloss(1);
  test_recovery_truncate_powerloss(0);

  test_wal_checkpoint_powerloss(1);
  test_wal_checkpoint_powerloss(0);

  test_gc_vacuum_powerloss(1);
  test_gc_vacuum_powerloss(0);

  test_backup_powerloss(1);
  test_backup_powerloss(0);

  check("zero_post_sync_corrupt_images", g_totalPostSyncCorrupt==0);
  printf("Crash images verified: %d total (%d clean opens, %d corrupt/notadb on uninitialized base, %d post-sync corrupt)\n",
         g_totalCrashImages, g_totalCleanOpens, g_totalCorruptOpens,
         g_totalPostSyncCorrupt);

  plStopTracking();
  plResetEpochs();
  sqlite3_vfs_unregister(&g_plVfs);
  return dlTestSummary();
}
