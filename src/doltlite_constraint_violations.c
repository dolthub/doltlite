
#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "doltlite_internal.h"
#include "doltlite_constraint_violations.h"
#include "vdbeInt.h"

#include <string.h>

static void freeViolationTable(ConstraintViolationTable *pTable);

static void freeViolationRow(ConstraintViolationRow *r){
  if( !r ) return;
  sqlite3_free(r->pKey);
  sqlite3_free(r->pVal);
  sqlite3_free(r->zInfo);
  memset(r, 0, sizeof(*r));
}

static sqlite3_int64 cvrViolationRowid(const ConstraintViolationRow *r){
  u64 h = DOLTLITE_FNV1A_OFFSET;
  h = doltliteFnv1aBytes(h, r->pKey, r->nKey);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aI64(h, r->intKey);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aBytes(h, r->pVal, r->nVal);
  h = doltliteFnv1aSep(h);
  h ^= (u64)r->violationType;
  h *= DOLTLITE_FNV1A_PRIME;
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aStr(h, r->zInfo);
  return (sqlite3_int64)(h & 0x7fffffffffffffffULL);
}

static void freeViolationTables(ConstraintViolationTable *a, int n){
  int i;
  if( !a ) return;
  for(i=0; i<n; i++){
    freeViolationTable(&a[i]);
  }
  sqlite3_free(a);
}

static ConstraintViolationTable *findOrCreateViolationTable(
  ConstraintViolationTable **paTables, int *pnTables, const char *zTable
){
  int i;
  ConstraintViolationTable *aNew;
  ConstraintViolationTable *pT;
  for(i=0; i<*pnTables; i++){
    if( (*paTables)[i].zName
     && strcmp((*paTables)[i].zName, zTable)==0 ){
      return &(*paTables)[i];
    }
  }
  aNew = sqlite3_realloc(*paTables,
      ((*pnTables) + 1) * (int)sizeof(ConstraintViolationTable));
  if( !aNew ) return 0;
  *paTables = aNew;
  pT = &aNew[*pnTables];
  memset(pT, 0, sizeof(*pT));
  pT->zName = sqlite3_mprintf("%s", zTable);
  if( !pT->zName ) return 0;
  (*pnTables)++;
  return pT;
}

#define DCV_MAGIC0 'D'
#define DCV_MAGIC1 'C'
#define DCV_MAGIC2 'V'
#define DCV_VERSION 1

static int measureViolationRow(const void *pRow, sqlite3_int64 *pSz){
  const ConstraintViolationRow *r = (const ConstraintViolationRow*)pRow;
  size_t nInfo = r->zInfo ? strlen(r->zInfo) : 0;
  int rc;
  if( r->nKey<0 || r->nVal<0 ) return SQLITE_CORRUPT;
  if( (r->nKey>0 && !r->pKey) || (r->nVal>0 && !r->pVal) ) return SQLITE_CORRUPT;
  if( nInfo>INT_MAX ) return SQLITE_TOOBIG;
  rc = dlAddSize(pSz, 21);
  if( rc==SQLITE_OK ) rc = dlAddSize(pSz, r->nKey);
  if( rc==SQLITE_OK ) rc = dlAddSize(pSz, r->nVal);
  if( rc==SQLITE_OK ) rc = dlAddSize(pSz, (sqlite3_int64)nInfo);
  return rc;
}

static void writeViolationRow(DlByteWriter *w, const void *pRow){
  const ConstraintViolationRow *r = (const ConstraintViolationRow*)pRow;
  int ni = r->zInfo ? (int)strlen(r->zInfo) : 0;
  dlWriteU8(w, (u8)r->violationType);
  dlWriteU32Blob(w, r->pKey, r->nKey);
  dlWriteI64(w, r->intKey);
  dlWriteU32Blob(w, r->pVal, r->nVal);
  dlWriteU32Blob(w, (const u8*)r->zInfo, ni);
}

static i64 violationRowidIO(const void *pRow){
  return cvrViolationRowid((const ConstraintViolationRow*)pRow);
}

static int readViolationRow(DlByteReader *rd, ConstraintViolationRow *r){
  int rc;
  r->violationType = dlReadU8(rd);
  rc = dlReadU32Blob(rd, &r->pKey, &r->nKey);
  if( rc!=SQLITE_OK ) return rc;
  r->intKey = dlReadI64(rd);
  rc = dlReadU32Blob(rd, &r->pVal, &r->nVal);
  if( rc!=SQLITE_OK ) return rc;
  return dlReadU32Str(rd, &r->zInfo);
}



static int skipViolationRow(DlByteReader *rd){
  int rc;
  (void)dlReadU8(rd);
  if( rd->err ) return SQLITE_CORRUPT;
  rc = dlSkipU32Blob(rd);
  if( rc!=SQLITE_OK ) return rc;
  (void)dlReadI64(rd);
  if( rd->err ) return SQLITE_CORRUPT;
  rc = dlSkipU32Blob(rd);
  if( rc!=SQLITE_OK ) return rc;
  return dlSkipU32Blob(rd);
}

static int readViolationRowIO(DlByteReader *r, void *pRow){
  return readViolationRow(r, (ConstraintViolationRow*)pRow);
}

static int skipViolationRowIO(DlByteReader *r, void *pRow){
  (void)pRow;
  return skipViolationRow(r);
}

static void freeViolationRowIO(void *pRow){
  freeViolationRow((ConstraintViolationRow*)pRow);
}

static void freeViolationTablesVoid(void *aTables, int nTables){
  freeViolationTables((ConstraintViolationTable*)aTables, nTables);
}

static const DlFramedCodec *violationCodec(void){
  static const DlFramedCodec codec = {
    DCV_MAGIC0, DCV_MAGIC1, DCV_MAGIC2, DCV_VERSION,
    sizeof(ConstraintViolationRow),
    1, 0, 0,
    readViolationRowIO, skipViolationRowIO, freeViolationRowIO,
    measureViolationRow, writeViolationRow, violationRowidIO
  };
  return &codec;
}

static int serializeViolations(
  ChunkStore *cs,
  ConstraintViolationTable *aTables, int nTables,
  ProllyHash *pHash
){
  return dlFramedSerialize(cs, pHash, violationCodec(), nTables,
      DL_FRAMED_TABLE(ConstraintViolationTable, zName, nRows, aRows),
      aTables);
}

static int deserializeAllViolations(
  const u8 *data,
  int nData,
  ConstraintViolationTable **ppTables, int *pnTables
){
  return dlFramedDeserialize(data, nData, violationCodec(),
      DL_FRAMED_TABLE(ConstraintViolationTable, zName, nRows, aRows),
      (void**)ppTables, pnTables, freeViolationTablesVoid);
}

int doltliteDeserializeConstraintViolationsForTest(const u8 *data, int nData){
  ConstraintViolationTable *aTables = 0;
  int nTables = 0;
  int rc = deserializeAllViolations(data, nData, &aTables, &nTables);
  freeViolationTables(aTables, nTables);
  return rc;
}

static int loadAllViolations(
  sqlite3 *db,
  ChunkStore *cs,
  ConstraintViolationTable **ppTables, int *pnTables
){
  ProllyHash hash;
  u8 *data = 0;
  int nData = 0;
  int rc;

  doltliteGetSessionConstraintViolationsCatalog(db, &hash);
  if( prollyHashIsEmpty(&hash) ){
    *ppTables = 0;
    *pnTables = 0;
    return SQLITE_OK;
  }
  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc==SQLITE_OK ){
    rc = deserializeAllViolations(data, nData, ppTables, pnTables);
  }
  sqlite3_free(data);
  return rc;
}

static int loadViolationTable(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  ConstraintViolationTable *pTable,
  int *pFound
){
  ProllyHash hash;
  u8 *data = 0; int nData = 0;
  void *aRows = 0;
  int rc;

  memset(pTable, 0, sizeof(*pTable));
  *pFound = 0;

  doltliteGetSessionConstraintViolationsCatalog(db, &hash);
  if( prollyHashIsEmpty(&hash) ) return SQLITE_OK;

  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedLoadNamed(data, nData, violationCodec(), zTableName,
                         &pTable->zName, &pTable->nRows, &aRows, pFound);
  sqlite3_free(data);
  pTable->aRows = (ConstraintViolationRow*)aRows;
  if( rc!=SQLITE_OK ){
    freeViolationTable(pTable);
    return rc;
  }
  return SQLITE_OK;
}

static void freeViolationTable(ConstraintViolationTable *pTable){
  int j;
  if( !pTable ) return;
  for(j=0; j<pTable->nRows; j++){
    freeViolationRow(&pTable->aRows[j]);
  }
  sqlite3_free(pTable->aRows);
  sqlite3_free(pTable->zName);
  memset(pTable, 0, sizeof(*pTable));
}

static int storeUpdatedViolations(
  sqlite3 *db,
  ChunkStore *cs,
  ConstraintViolationTable *aTables, int nTables
){
  int totalRows = 0;
  int rc;
  int i;
  DoltliteVcTxnMode mode;

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;
  mode = (db->autoCommit && db->nVdbeWrite==0)
      ? DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE : DOLTLITE_VC_TXN_PLAIN;
  for(i=0; i<nTables; i++) totalRows += aTables[i].nRows;

  if( totalRows==0 ){
    static const ProllyHash emptyHash = {{0}};
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  }else{
    ProllyHash newHash;
    rc = serializeViolations(cs, aTables, nTables, &newHash);
    if( rc!=SQLITE_OK ) return rc;
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &newHash);
  }
  if( rc!=SQLITE_OK ) return rc;
  return doltlitePersistOrSaveWorkingSetAs(db, mode);
}

static int storeViolationBytes(
  sqlite3 *db,
  ChunkStore *cs,
  const u8 *pData,
  int nData,
  int nTables
){
  int rc;

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;
  if( nTables==0 ){
    static const ProllyHash emptyHash = {{0}};
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  }else{
    ProllyHash newHash;
    rc = chunkStorePut(cs, pData, nData, &newHash);
    if( rc!=SQLITE_OK ) return rc;
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &newHash);
  }
  if( rc!=SQLITE_OK ) return rc;
  /* Called from doltliteConstraintViolationsFinishStatement() before
  ** sqlite3VdbeHalt() runs FK checks and vdbeCommit()/xCommitCallback.
  ** Save into the open write txn so vdbeCommit() publishes atomically. */
  return doltlitePersistOrSaveWorkingSetAs(db, DOLTLITE_VC_TXN_PLAIN);
}

static int deleteViolationRowsFromCatalog(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  const i64 *aRowid,
  int nRowid
){
  ProllyHash hash;
  u8 *data = 0;
  u8 *out = 0;
  int nData = 0, nOut = 0, nOutTables = 0;
  int deleted = 0;
  int rc;

  doltliteGetSessionConstraintViolationsCatalog(db, &hash);
  if( prollyHashIsEmpty(&hash) ) return SQLITE_OK;

  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedDeleteRows(data, nData, violationCodec(), zTableName,
                          aRowid, nRowid, &out, &nOut, &nOutTables, &deleted);
  sqlite3_free(data);
  if( rc==SQLITE_OK && deleted ){
    rc = storeViolationBytes(db, cs, out, nOut, nOutTables);
  }
  sqlite3_free(out);
  return rc;
}

static int cvAppendRow(
  ConstraintViolationTable **paTables, int *pnTables,
  const char *zTable, u8 violationType, i64 intKey,
  const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  const char *zInfoJson,
  int *pAdded
){
  ConstraintViolationTable *pT;
  ConstraintViolationRow *pRow, *aNew;
  int i, rc;

  if( pAdded ) *pAdded = 0;
  pT = findOrCreateViolationTable(paTables, pnTables, zTable);
  if( !pT ) return SQLITE_NOMEM;

  for(i=0; i<pT->nRows; i++){
    ConstraintViolationRow *pEx = &pT->aRows[i];
    if( pEx->violationType==violationType
     && pEx->intKey==intKey
     && pEx->nKey==nKey
     && (nKey==0 || (pEx->pKey && pKey && memcmp(pEx->pKey, pKey, (size_t)nKey)==0))
     && pEx->nVal==nVal
     && (nVal==0 || (pEx->pVal && pVal && memcmp(pEx->pVal, pVal, (size_t)nVal)==0))
     && ((!pEx->zInfo && !zInfoJson)
      || (pEx->zInfo && zInfoJson && strcmp(pEx->zInfo, zInfoJson)==0)) ){
      return SQLITE_OK;
    }
  }

  aNew = sqlite3_realloc(pT->aRows,
      (pT->nRows + 1) * (int)sizeof(ConstraintViolationRow));
  if( !aNew ) return SQLITE_NOMEM;
  pT->aRows = aNew;
  pRow = &pT->aRows[pT->nRows];
  memset(pRow, 0, sizeof(*pRow));

  pRow->violationType = violationType;
  pRow->intKey = intKey;
  rc = doltliteDupBytes(pKey, nKey, &pRow->pKey);
  if( rc==SQLITE_OK ){ pRow->nKey = nKey; rc = doltliteDupBytes(pVal, nVal, &pRow->pVal); }
  if( rc==SQLITE_OK && pVal ) pRow->nVal = nVal;
  if( rc==SQLITE_OK && zInfoJson ){
    pRow->zInfo = sqlite3_mprintf("%s", zInfoJson);
    if( !pRow->zInfo ) rc = SQLITE_NOMEM;
  }
  if( rc!=SQLITE_OK ){
    freeViolationRow(pRow);
    return rc;
  }
  pT->nRows++;
  if( pAdded ) *pAdded = 1;
  return SQLITE_OK;
}

typedef struct ConstraintViolationBatch ConstraintViolationBatch;
struct ConstraintViolationBatch {
  ConstraintViolationTable *aTables;
  int nTables;
  int nAppended;   /* 0 when nothing was added, matching the non-batch path */
  int nDropped;    /* tables removed by BatchDropTables; also a write */
};

int doltliteForEachConstraintViolationTable(
  sqlite3 *db,
  int (*xTable)(void*, const char*, int),
  void *pCtx
){
  ConstraintViolationTable *aTables = 0;
  int nTables = 0;
  int i;
  int rc = loadAllViolations(db, doltliteGetChunkStore(db), &aTables, &nTables);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    if( aTables[i].nRows>0 && aTables[i].zName ){
      rc = xTable(pCtx, aTables[i].zName, aTables[i].nRows);
    }
  }
  freeViolationTables(aTables, nTables);
  return rc;
}

int doltliteConstraintViolationBatchBegin(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ConstraintViolationBatch *pBatch;
  int rc;
  if( !cs ) return SQLITE_ERROR;
  if( doltliteGetCvBatch(db) ) return SQLITE_MISUSE;
  pBatch = sqlite3_malloc(sizeof(*pBatch));
  if( !pBatch ) return SQLITE_NOMEM;
  memset(pBatch, 0, sizeof(*pBatch));
  rc = loadAllViolations(db, cs, &pBatch->aTables, &pBatch->nTables);
  if( rc!=SQLITE_OK ){ sqlite3_free(pBatch); return rc; }
  doltliteSetCvBatch(db, pBatch);
  return SQLITE_OK;
}

int doltliteConstraintViolationBatchEnd(sqlite3 *db, int commit){
  ConstraintViolationBatch *pBatch = (ConstraintViolationBatch*)doltliteGetCvBatch(db);
  int rc = SQLITE_OK;
  if( !pBatch ) return SQLITE_OK;
  doltliteSetCvBatch(db, 0);
  if( commit && (pBatch->nAppended>0 || pBatch->nDropped>0) ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    rc = cs ? storeUpdatedViolations(db, cs, pBatch->aTables, pBatch->nTables)
            : SQLITE_ERROR;
  }
  freeViolationTables(pBatch->aTables, pBatch->nTables);
  sqlite3_free(pBatch);
  return rc;
}

int doltliteConstraintViolationBatchActive(sqlite3 *db){
  return doltliteGetCvBatch(db)!=0;
}

/* Drop tables from the open batch's copy of the catalog; nNames==0 drops
** every table. Nothing reaches the store until BatchEnd commits, so a
** detector error between the drop and the end leaves the recorded
** findings exactly as they were, and no other session ever sees the
** cleared state without the new findings beside it. */
int doltliteConstraintViolationBatchDropTables(
  sqlite3 *db,
  const char *const *azTables,
  int nNames
){
  ConstraintViolationBatch *pBatch = (ConstraintViolationBatch*)doltliteGetCvBatch(db);
  int nKept = 0;
  int i, j;
  if( !pBatch ) return SQLITE_MISUSE;
  for(i=0; i<pBatch->nTables; i++){
    int drop = nNames==0;
    for(j=0; !drop && j<nNames; j++){
      if( pBatch->aTables[i].zName && azTables[j]
       && sqlite3_stricmp(pBatch->aTables[i].zName, azTables[j])==0 ){
        drop = 1;
      }
    }
    if( drop ){
      freeViolationTable(&pBatch->aTables[i]);
      memset(&pBatch->aTables[i], 0, sizeof(pBatch->aTables[i]));
      pBatch->nDropped++;
    }else{
      if( nKept!=i ) pBatch->aTables[nKept] = pBatch->aTables[i];
      nKept++;
    }
  }
  pBatch->nTables = nKept;
  return SQLITE_OK;
}

int doltliteAppendConstraintViolation(
  sqlite3 *db,
  const char *zTable,
  u8 violationType,
  i64 intKey,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nVal,
  const char *zInfoJson
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ConstraintViolationBatch *pBatch;
  ConstraintViolationTable *aTables = 0;
  int nTables = 0;
  int rc;

  if( !cs || !zTable ) return SQLITE_ERROR;

  pBatch = (ConstraintViolationBatch*)doltliteGetCvBatch(db);
  if( pBatch ){
    int added = 0;
    rc = cvAppendRow(&pBatch->aTables, &pBatch->nTables, zTable,
                     violationType, intKey, pKey, nKey, pVal, nVal, zInfoJson,
                     &added);
    if( rc==SQLITE_OK && added ) pBatch->nAppended++;
    return rc;
  }

  rc = loadAllViolations(db, cs, &aTables, &nTables);
  if( rc!=SQLITE_OK ) return rc;
  {
    int added = 0;
    rc = cvAppendRow(&aTables, &nTables, zTable, violationType, intKey,
                     pKey, nKey, pVal, nVal, zInfoJson, &added);
    if( rc==SQLITE_OK && added ){
      rc = storeUpdatedViolations(db, cs, aTables, nTables);
    }
  }
  freeViolationTables(aTables, nTables);
  return rc;
}

int doltliteClearAllConstraintViolations(sqlite3 *db){
  static const ProllyHash emptyHash = {{0}};
  int rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  if( rc!=SQLITE_OK ) return rc;
  return doltlitePersistOrSaveWorkingSetAs(
      db, (db->autoCommit && db->nVdbeWrite==0)
          ? DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE : DOLTLITE_VC_TXN_PLAIN);
}

typedef struct CvSumVtab CvSumVtab;
struct CvSumVtab { sqlite3_vtab base; sqlite3 *db; };
typedef struct CvSumCur CvSumCur;
struct CvSumCur {
  sqlite3_vtab_cursor base;
  ConstraintViolationTable *aTables;
  int nTables;
  int iRow;
};

static int cvsConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  CvSumVtab *v;
  int rc;
  (void)pAux;(void)argc;(void)argv;(void)pzErr;
  rc = doltliteVtabConnectSimple(db,
      "CREATE TABLE x(\"table\" TEXT, num_violations INTEGER)",
      sizeof(*v), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  v = (CvSumVtab*)*ppVtab;
  v->db = db;
  return SQLITE_OK;
}
static int cvsOpen(sqlite3_vtab *v, sqlite3_vtab_cursor **pp){
  (void)v;
  return doltliteVtabOpenCursor(pp, sizeof(CvSumCur));
}
static int cvsClose(sqlite3_vtab_cursor *cur){
  CvSumCur *c = (CvSumCur*)cur;
  freeViolationTables(c->aTables, c->nTables);
  sqlite3_free(c);
  return SQLITE_OK;
}
static int cvsFilter(sqlite3_vtab_cursor *cur, int n, const char *s, int a, sqlite3_value **v){
  CvSumCur *c = (CvSumCur*)cur;
  CvSumVtab *vt = (CvSumVtab*)cur->pVtab;
  int rc;
  (void)s;
  freeViolationTables(c->aTables, c->nTables);
  c->aTables = 0;
  c->nTables = 0;
  c->iRow = 0;
  if( n==1 && a>=1 ){
    const char *zTable;
    ConstraintViolationTable table;
    int found = 0;
    rc = doltliteValueText(v[0], &zTable);
    if( rc!=SQLITE_OK ) return rc;
    if( !zTable ) return SQLITE_OK;
    rc = loadViolationTable(vt->db, doltliteGetChunkStore(vt->db),
                            zTable, &table, &found);
    if( rc!=SQLITE_OK ) return rc;
    if( found ){
      c->aTables = sqlite3_malloc(sizeof(*c->aTables));
      if( !c->aTables ){
        freeViolationTable(&table);
        return SQLITE_NOMEM;
      }
      c->aTables[0] = table;
      c->nTables = 1;
    }
    return SQLITE_OK;
  }
  return loadAllViolations(vt->db, doltliteGetChunkStore(vt->db),
                           &c->aTables, &c->nTables);
}
static int cvsNext(sqlite3_vtab_cursor *cur){ ((CvSumCur*)cur)->iRow++; return SQLITE_OK; }
static int cvsEof(sqlite3_vtab_cursor *cur){
  CvSumCur *c = (CvSumCur*)cur;
  return c->iRow >= c->nTables;
}
static int cvsColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  CvSumCur *c = (CvSumCur*)cur;
  switch( col ){
    case 0:
      sqlite3_result_text(ctx, c->aTables[c->iRow].zName, -1, SQLITE_TRANSIENT);
      break;
    case 1:
      sqlite3_result_int(ctx, c->aTables[c->iRow].nRows);
      break;
  }
  return SQLITE_OK;
}
static int cvsRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  CvSumCur *c = (CvSumCur*)cur;
  *r = doltliteFnv1aRowid(doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET,
                                         c->aTables[c->iRow].zName));
  return SQLITE_OK;
}
static int cvsBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  return doltliteBestIndexEq(p, 0);
}

static sqlite3_module cvSummaryModule = {
  0, 0, cvsConnect, cvsBestIndex, doltliteVtabDisconnect, 0, cvsOpen, cvsClose,
  cvsFilter, cvsNext, cvsEof, cvsColumn, cvsRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

typedef struct CvRowVtab CvRowVtab;
struct CvRowVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  DoltliteColInfo cols;
};

typedef struct CvRowCur CvRowCur;
struct CvRowCur {
  sqlite3_vtab_cursor base;
  ConstraintViolationTable table;
  int hasTable;
  int iRow;
};

static char *cvrBuildSchema(const DoltliteColInfo *ci){
  static const char *const azReserved[] = {
    "violation_type", "violation_info"
  };
  sqlite3_str *pStr = sqlite3_str_new(0);
  char *z;
  if( !pStr ) return 0;
  sqlite3_str_appendall(pStr, "CREATE TABLE x(violation_type TEXT");
  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr, ci->azName, ci->nCol, "", ", ",
            azReserved, ArraySize(azReserved), -1, 0)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  sqlite3_str_appendall(pStr, ", violation_info TEXT)");
  z = sqlite3_str_finish(pStr);
  return z;
}

static int cvrConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  (void)pAux;
  return doltliteVtabConnectUserTable(db, argc, argv,
                                      "dolt_constraint_violations_",
                                      sizeof(CvRowVtab), cvrBuildSchema,
                                      ppVtab, pzErr);
}

static int cvrOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **pp){
  (void)pVtab;
  if( doltliteVtabOpenCursor(pp, sizeof(CvRowCur))!=SQLITE_OK ){
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

static int cvrClose(sqlite3_vtab_cursor *cur){
  CvRowCur *c = (CvRowCur*)cur;
  freeViolationTable(&c->table);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int cvrFilter(sqlite3_vtab_cursor *cur, int n, const char *s, int a, sqlite3_value **vp){
  CvRowCur *c = (CvRowCur*)cur;
  CvRowVtab *v = (CvRowVtab*)cur->pVtab;
  int rc;
  (void)n;(void)s;(void)a;(void)vp;

  freeViolationTable(&c->table);
  c->iRow = 0;
  c->hasTable = 0;
  rc = loadViolationTable(v->db, doltliteGetChunkStore(v->db),
                          v->zTableName, &c->table, &c->hasTable);
  return rc;
}

static int cvrNext(sqlite3_vtab_cursor *cur){
  ((CvRowCur*)cur)->iRow++;
  return SQLITE_OK;
}

static int cvrEof(sqlite3_vtab_cursor *cur){
  CvRowCur *c = (CvRowCur*)cur;
  return !c->hasTable || c->iRow >= c->table.nRows;
}

static const char *violationTypeName(u8 t){
  switch( t ){
    case DOLTLITE_CV_FOREIGN_KEY: return "foreign key";
    case DOLTLITE_CV_UNIQUE_INDEX: return "unique index";
    case DOLTLITE_CV_CHECK_CONSTRAINT: return "check constraint";
    case DOLTLITE_CV_NOT_NULL: return "not null";
    case DOLTLITE_CV_STRICT_TYPE: return "strict type";
    default: return "unknown";
  }
}

static int cvrResultUserCol(
  CvRowVtab *v,
  sqlite3_context *ctx,
  ConstraintViolationRow *r,
  int iCol
){
  DoltliteRecordInfo info = {0};
  int iField = v->cols.aColToRec ? v->cols.aColToRec[iCol] : iCol;
  int bMissing;
  int rc = doltliteParseRecordStrict(r->pVal, r->nVal, &info);

  bMissing = rc==SQLITE_OK && iField>=info.nField && iCol!=v->cols.iPkCol;
  doltliteRecordInfoClear(&info);
  if( bMissing ){
    Table *pTab = sqlite3FindTable(v->db, v->zTableName, "main");
    int i;
    for(i=0; pTab && i<pTab->nCol; i++){
      Column *pCol = &pTab->aCol[i];
      if( sqlite3_stricmp(pCol->zCnName, v->cols.azName[iCol])==0 ){
        sqlite3_value *pValue = 0;
        rc = sqlite3ValueFromExpr(v->db, sqlite3ColumnExpr(pTab, pCol),
                                 SQLITE_UTF8, pCol->affinity, &pValue);
        if( rc==SQLITE_OK && pValue ){
          if( pCol->affinity==SQLITE_AFF_REAL
           && sqlite3_value_type(pValue)==SQLITE_INTEGER ){
            sqlite3_result_double(ctx, sqlite3_value_double(pValue));
          }else{
            sqlite3_result_value(ctx, pValue);
          }
        }
        sqlite3ValueFree(pValue);
        return rc;
      }
    }
  }
  doltliteResultUserCol(ctx, &v->cols, r->pVal, r->nVal, r->intKey, 1, iCol);
  return SQLITE_OK;
}

static int cvrColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  CvRowCur *c = (CvRowCur*)cur;
  CvRowVtab *v = (CvRowVtab*)cur->pVtab;
  ConstraintViolationRow *r;
  int nUserCols;

  if( !c->hasTable ) return SQLITE_OK;
  if( c->iRow >= c->table.nRows ) return SQLITE_OK;
  r = &c->table.aRows[c->iRow];

  nUserCols = v->cols.nCol;

  if( col==0 ){
    sqlite3_result_text(ctx, violationTypeName(r->violationType), -1, SQLITE_STATIC);
  }else if( col >= 1 && col <= nUserCols ){
    if( r->nVal==0 && r->nKey>0 ){
      /* PK-only clustered rows store an empty value; decode into a local copy
      ** so cvrRowid's hash over r->pVal stays invariant. */
      u8 *pRec = 0; int nRec = 0;
      if( doltliteRecordFromClusteredKey(v->db, v->zTableName,
              r->pKey, r->nKey, &pRec, &nRec)==SQLITE_OK && pRec ){
        ConstraintViolationRow tmp = *r;
        int rc;
        tmp.pVal = pRec;
        tmp.nVal = nRec;
        rc = cvrResultUserCol(v, ctx, &tmp, col - 1);
        sqlite3_free(pRec);
        return rc;
      }
    }
    return cvrResultUserCol(v, ctx, r, col - 1);
  }else if( col == nUserCols + 1 ){
    sqlite3_result_text(ctx, r->zInfo ? r->zInfo : "", -1, SQLITE_TRANSIENT);
  }else{
    sqlite3_result_null(ctx);
  }
  return SQLITE_OK;
}

static int cvrRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  CvRowCur *c = (CvRowCur*)cur;
  if( c->hasTable && c->iRow < c->table.nRows ){
    *r = cvrViolationRowid(&c->table.aRows[c->iRow]);
  }else{
    *r = 0;
  }
  return SQLITE_OK;
}

static int cvrBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  return SQLITE_OK;
}

/* Each delete rewrites the whole violations catalog, so a statement's
** deletes are applied together when it halts. */
void doltliteConstraintViolationsFinishStatement(Vdbe *pStmt){
  DlRowDeletes *pDel = (DlRowDeletes*)pStmt->pViolationDeletes;
  sqlite3 *db = pStmt->db;
  int i, rc = SQLITE_OK;
  if( pStmt->rc==SQLITE_OK ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyHash before;
    doltliteGetSessionConstraintViolationsCatalog(db, &before);
    for(i=0; i<pDel->n && rc==SQLITE_OK; i++){
      rc = deleteViolationRowsFromCatalog(db, cs, pDel->a[i].zTableName,
                                          pDel->a[i].aRowid, pDel->a[i].nRowid);
    }
    if( rc!=SQLITE_OK ){
      doltliteSetSessionConstraintViolationsCatalog(db, &before);
      sqlite3VdbeError(pStmt, "%s", sqlite3ErrStr(rc));
      pStmt->rc = rc;
      pStmt->errorAction = OE_Abort;
    }
  }
  dlRowDeletesFree(pDel);
  pStmt->pViolationDeletes = 0;
}

static int cvrUpdate(
  sqlite3_vtab *pVtab,
  int nArg,
  sqlite3_value **apArg,
  sqlite3_int64 *pRowid
){
  CvRowVtab *v = (CvRowVtab*)pVtab;
  Vdbe *pStmt = v->db->pWorkspaceStatement;
  (void)pRowid;

  if( nArg != 1 ){
    pVtab->zErrMsg = sqlite3_mprintf(
        "only DELETE is supported on dolt_constraint_violations_<table>");
    return SQLITE_ERROR;
  }
  if( !pStmt ) return SQLITE_MISUSE_BKPT;
  return dlRowDeletesQueue(&pStmt->pViolationDeletes, v->zTableName,
                           sqlite3_value_int64(apArg[0]));
}

static sqlite3_module cvRowModule = {
  0,
  cvrConnect,
  cvrConnect,
  cvrBestIndex,
  doltliteVtabCommonDisconnect,
  doltliteVtabCommonDisconnect,
  cvrOpen,
  cvrClose,
  cvrFilter,
  cvrNext,
  cvrEof,
  cvrColumn,
  cvrRowid,
  cvrUpdate,
  0,0,0,0,0,0,0,0,0,0,0
};

const sqlite3_module *doltliteConstraintViolationTableModule(void){
  return &cvRowModule;
}

int doltliteRefreshConstraintViolationTables(sqlite3 *db){
  return doltliteForEachUserTable(db, "dolt_constraint_violations_", &cvRowModule);
}

int doltliteConstraintViolationsRegister(sqlite3 *db){
  int rc;
  rc = doltliteCreateShieldedModule(db, "dolt_constraint_violations",
                             &cvSummaryModule, 0);
  if( rc==SQLITE_OK ){
    rc = doltliteRefreshConstraintViolationTables(db);
  }
  return rc;
}

#endif
