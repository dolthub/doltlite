#ifdef DOLTLITE_PROLLY

#include "doltlite_internal.h"
#include "doltlite_framed.h"
#include "vdbeInt.h"

#include <string.h>

typedef struct DlRowDeleteBatch DlRowDeleteBatch;
struct DlRowDeleteBatch {
  char *zTableName;
  i64 *aRowid;
  int nRowid;
  int nAlloc;
};
typedef struct DlRowDeletes DlRowDeletes;
struct DlRowDeletes {
  DlRowDeleteBatch *a;
  int n;
  int nAlloc;
};

static void dlReaderInit(DlByteReader *r, const u8 *data, int n){
  r->p = data;
  r->end = data + n;
  r->err = 0;
}

static int dlReadU16(DlByteReader *r){
  if( r->err || r->p+2 > r->end ){ r->err = 1; return 0; }
  {
    int v = r->p[0] | (r->p[1]<<8);
    r->p += 2;
    return v;
  }
}

static int dlReadU16Name(DlByteReader *r, char **pz){
  int n = dlReadU16(r);
  *pz = 0;
  if( r->err ) return SQLITE_CORRUPT;
  if( n<0 || (size_t)n > (size_t)(r->end - r->p) ){
    r->err = 1;
    return SQLITE_CORRUPT;
  }
  *pz = sqlite3_malloc(n+1);
  if( !*pz ) return SQLITE_NOMEM;
  memcpy(*pz, r->p, n);
  (*pz)[n] = 0;
  r->p += n;
  return SQLITE_OK;
}

static int dlReadFramedHeader(DlByteReader *r, u8 m0, u8 m1,
                              u8 m2, u8 ver, int *pnTables){
  int a = dlReadU8(r), b = dlReadU8(r), c = dlReadU8(r), v = dlReadU8(r);
  int n = dlReadU16(r);
  if( r->err || a!=m0 || b!=m1 || c!=m2 || v!=ver ) return SQLITE_CORRUPT;
  *pnTables = n;
  return SQLITE_OK;
}

static void dlWriteBytes(DlByteWriter *w, const u8 *p, int n){
  if( dlWriterReserve(w, n) ){
    if( n>0 ) memcpy(w->p, p, n);
    w->p += n;
  }
}

static void dlFreeRowArray(
  void *aRows,
  int nRows,
  size_t szRow,
  DlRowFree xFree
){
  int k;
  if( aRows && xFree ){
    for(k=0; k<nRows; k++){
      xFree((char*)aRows + (size_t)k * szRow);
    }
  }
  sqlite3_free(aRows);
}

static int framedReadTableHeader(DlByteReader *pR, char **pzName, int *pnRows){
  char *zName = 0;
  int nr;
  int rc = dlReadU16Name(pR, &zName);
  if( rc!=SQLITE_OK ) return rc;
  nr = dlReadU32(pR);
  if( pR->err || nr<0
   || (sqlite3_uint64)nr > (sqlite3_uint64)(pR->end - pR->p) ){
    sqlite3_free(zName);
    return SQLITE_CORRUPT;
  }
  *pzName = zName;
  *pnRows = nr;
  return SQLITE_OK;
}

static int framedReadRowArray(
  DlByteReader *r,
  int nr,
  const DlFramedCodec *pCodec,
  void **ppRows
){
  void *aRows = 0;
  int j, rc;
  *ppRows = 0;
  if( nr>0 || pCodec->bAllocEmpty ){
    aRows = sqlite3_malloc64(nr ? (sqlite3_uint64)nr * pCodec->szRow : 1);
    if( !aRows ) return SQLITE_NOMEM;
    memset(aRows, 0, nr ? (sqlite3_uint64)nr * pCodec->szRow : 1);
  }
  for(j=0; j<nr; j++){
    rc = pCodec->xRead(r, (char*)aRows + (size_t)j * pCodec->szRow);
    if( rc!=SQLITE_OK ){
      dlFreeRowArray(aRows, j+1, pCodec->szRow, pCodec->xFree);
      return rc;
    }
  }
  *ppRows = aRows;
  return SQLITE_OK;
}

static int framedSkipRows(
  DlByteReader *pR,
  const DlFramedCodec *pCodec,
  int nRows
){
  int j;
  for(j=0; j<nRows; j++){
    int rc = pCodec->xSkip(pR, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static char **framedNameSlot(void *pTab, size_t offName){
  return (char**)((char*)pTab + offName);
}

static int *framedNRowsSlot(void *pTab, size_t offNRows){
  return (int*)((char*)pTab + offNRows);
}

static void **framedARowsSlot(void *pTab, size_t offARows){
  return (void**)((char*)pTab + offARows);
}

static const char *framedNameAt(
  const void *aTables, size_t szTable, size_t offName, int i
){
  return *(char * const *)((const char*)aTables + (size_t)i * szTable + offName);
}

static int framedNRowsAt(
  const void *aTables, size_t szTable, size_t offNRows, int i
){
  return *(const int*)((const char*)aTables + (size_t)i * szTable + offNRows);
}

static const void *framedARowsAt(
  const void *aTables, size_t szTable, size_t offARows, int i
){
  return *(void * const *)((const char*)aTables + (size_t)i * szTable + offARows);
}

static const void *framedRowAt(const void *aRows, size_t szRow, int j){
  return (const char*)aRows + (size_t)j * szRow;
}

static int framedNameEq(
  const DlFramedCodec *pCodec, const char *zHave, const char *zWant
){
  if( !zHave || !zWant ) return 0;
  return pCodec->bNameNocase
      ? sqlite3_stricmp(zHave, zWant)==0
      : strcmp(zHave, zWant)==0;
}

int dlFramedSerialize(
  ChunkStore *cs,
  ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  int nTables,
  size_t szTable,
  size_t offName,
  size_t offNRows,
  size_t offARows,
  const void *aTables
){
  sqlite3_int64 sz = 4 + 2;
  int i, j, rc;
  u8 *buf;
  DlByteWriter w;

  if( nTables<0 || nTables>0xffff ) return SQLITE_TOOBIG;
  if( nTables>0 && !aTables ) return SQLITE_CORRUPT;
  for(i=0; i<nTables; i++){
    const char *zName = framedNameAt(aTables, szTable, offName, i);
    int nRows = framedNRowsAt(aTables, szTable, offNRows, i);
    const void *aRows = framedARowsAt(aTables, szTable, offARows, i);
    size_t nName = zName ? strlen(zName) : 0;
    int nl;
    if( nName>0xffff || nRows<0 ) return SQLITE_TOOBIG;
    if( nRows>0 && !aRows ) return SQLITE_CORRUPT;
    nl = (int)nName;
    rc = dlAddSize(&sz, 2 + nl + 4);
    if( rc!=SQLITE_OK ) return rc;
    for(j=0; j<nRows; j++){
      rc = pCodec->xMeasureRow(framedRowAt(aRows, pCodec->szRow, j), &sz);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  buf = sqlite3_malloc64((sqlite3_uint64)sz);
  if( !buf ) return SQLITE_NOMEM;
  dlWriterInit(&w, buf, (int)sz);

  dlWriteFramedHeader(&w, pCodec->m0, pCodec->m1, pCodec->m2, pCodec->ver, nTables);
  for(i=0; i<nTables; i++){
    const char *zName = framedNameAt(aTables, szTable, offName, i);
    int nRows = framedNRowsAt(aTables, szTable, offNRows, i);
    const void *aRows = framedARowsAt(aTables, szTable, offARows, i);
    int nl = zName ? (int)strlen(zName) : 0;
    dlWriteU16Name(&w, zName, nl);
    dlWriteU32(&w, nRows);
    for(j=0; j<nRows; j++){
      pCodec->xWriteRow(&w, framedRowAt(aRows, pCodec->szRow, j));
    }
  }

  if( w.err || w.p!=w.end ){
    sqlite3_free(buf);
    return SQLITE_CORRUPT;
  }
  rc = (pCodec->iPutFaultSim && sqlite3FaultSim(pCodec->iPutFaultSim))
      ? SQLITE_IOERR
      : chunkStorePut(cs, buf, (int)sz, pHash);
  sqlite3_free(buf);
  return rc;
}

int dlFramedDeserialize(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  size_t szTable,
  size_t offName,
  size_t offNRows,
  size_t offARows,
  void **ppTables, int *pnTables,
  void (*xFreeTables)(void *aTables, int nTables)
){
  DlByteReader r;
  int nTables, i, rc;
  void *aTables;

  *ppTables = 0;
  *pnTables = 0;
  if( !data || nData<(4+2) ) return SQLITE_CORRUPT;

  dlReaderInit(&r, data, nData);
  if( dlReadFramedHeader(&r, pCodec->m0, pCodec->m1, pCodec->m2, pCodec->ver,
                         &nTables)!=SQLITE_OK ){
    return SQLITE_CORRUPT;
  }

  aTables = sqlite3_malloc(nTables ? nTables * (int)szTable : 1);
  if( !aTables ) return SQLITE_NOMEM;
  memset(aTables, 0, nTables ? nTables * (int)szTable : 1);

  for(i=0; i<nTables; i++){
    void *pTab = (char*)aTables + (size_t)i * szTable;
    char *zName = 0;
    int nr = 0;
    void *aRows = 0;
    rc = framedReadTableHeader(&r, &zName, &nr);
    if( rc==SQLITE_OK ){
      rc = framedReadRowArray(&r, nr, pCodec, &aRows);
    }
    if( rc!=SQLITE_OK ){
      sqlite3_free(zName);
      xFreeTables(aTables, nTables);
      return rc;
    }
    *framedNameSlot(pTab, offName) = zName;
    *framedNRowsSlot(pTab, offNRows) = nr;
    *framedARowsSlot(pTab, offARows) = aRows;
  }

  if( r.err || r.p != r.end ){
    xFreeTables(aTables, nTables);
    return SQLITE_CORRUPT;
  }

  *ppTables = aTables;
  *pnTables = nTables;
  return SQLITE_OK;
}

static int dlFramedLoadNamed(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  char **pzName, int *pnRows, void **ppRows, int *pFound
){
  DlByteReader r;
  int nTables, i, rc;

  *pzName = 0;
  *pnRows = 0;
  *ppRows = 0;
  *pFound = 0;
  if( !data || nData<(4+2) ) return SQLITE_CORRUPT;

  dlReaderInit(&r, data, nData);
  if( dlReadFramedHeader(&r, pCodec->m0, pCodec->m1, pCodec->m2, pCodec->ver,
                         &nTables)!=SQLITE_OK ){
    return SQLITE_CORRUPT;
  }

  for(i=0; i<nTables; i++){
    char *zName = 0;
    int nr = 0;
    rc = framedReadTableHeader(&r, &zName, &nr);
    if( rc!=SQLITE_OK ) return rc;
    if( *pFound==0 && zName && sqlite3_stricmp(zName, zTableName)==0 ){
      void *aRows = 0;
      rc = framedReadRowArray(&r, nr, pCodec, &aRows);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zName);
        return rc;
      }
      *pzName = zName;
      *pnRows = nr;
      *ppRows = aRows;
      *pFound = 1;
    }else{
      sqlite3_free(zName);
      rc = framedSkipRows(&r, pCodec, nr);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  if( r.err || r.p != r.end ) return SQLITE_CORRUPT;
  return SQLITE_OK;
}

static int framedRewriteOpen(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  u8 **ppOut,
  DlByteReader *pR,
  DlByteWriter *pW,
  int *pnTables
){
  if( !data || nData<(4+2) ) return SQLITE_CORRUPT;
  *ppOut = sqlite3_malloc(nData);
  if( !*ppOut ) return SQLITE_NOMEM;
  dlReaderInit(pR, data, nData);
  if( dlReadFramedHeader(pR, pCodec->m0, pCodec->m1, pCodec->m2, pCodec->ver,
                         pnTables)!=SQLITE_OK ){
    sqlite3_free(*ppOut);
    *ppOut = 0;
    return SQLITE_CORRUPT;
  }
  dlWriterInit(pW, *ppOut, nData);
  dlWriteFramedHeader(pW, pCodec->m0, pCodec->m1, pCodec->m2, pCodec->ver, 0);
  return SQLITE_OK;
}

static int framedRewriteFinish(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  DlByteReader *pR,
  DlByteWriter *pW,
  u8 *out,
  int nOutTables,
  int bChanged,
  u8 **ppOut, int *pnOut, int *pnOutTables
){
  (void)data; (void)nData;
  if( pR->err || pR->p != pR->end || pW->err ){
    sqlite3_free(out);
    return SQLITE_CORRUPT;
  }
  if( !bChanged ){
    sqlite3_free(out);
    *ppOut = 0;
    *pnOut = 0;
    *pnOutTables = 0;
    return SQLITE_OK;
  }
  {
    DlByteWriter hw;
    dlWriterInit(&hw, out, 6);
    dlWriteFramedHeader(&hw, pCodec->m0, pCodec->m1, pCodec->m2, pCodec->ver,
                        nOutTables);
    if( hw.err ){
      sqlite3_free(out);
      return SQLITE_CORRUPT;
    }
  }
  *ppOut = out;
  *pnOut = (int)(pW->p - out);
  *pnOutTables = nOutTables;
  return SQLITE_OK;
}

static int framedRowidCmp(const void *a, const void *b){
  i64 x = *(const i64*)a, y = *(const i64*)b;
  return x<y ? -1 : x>y;
}

/* aRowid is sorted. Each entry removes at most one row, so equal rowids
** remove that many identical rows. */
static int framedTakeRowid(const i64 *aRowid, u8 *aUsed, int nRowid, i64 iRowid){
  int lo = 0, hi = nRowid;
  while( lo<hi ){
    int mid = lo + (hi-lo)/2;
    if( aRowid[mid]<iRowid ) lo = mid+1; else hi = mid;
  }
  while( lo<nRowid && aRowid[lo]==iRowid && aUsed[lo] ) lo++;
  if( lo<nRowid && aRowid[lo]==iRowid ){
    aUsed[lo] = 1;
    return 1;
  }
  return 0;
}

static int dlRowDeletesQueue(void **ppDeletes, const char *zTableName, i64 iRowid){
  DlRowDeletes *pDel = (DlRowDeletes*)*ppDeletes;
  DlRowDeleteBatch *pBatch;
  int i;
  if( !pDel ){
    pDel = sqlite3_malloc(sizeof(*pDel));
    if( !pDel ) return SQLITE_NOMEM;
    memset(pDel, 0, sizeof(*pDel));
    *ppDeletes = pDel;
  }
  for(i=0; i<pDel->n; i++){
    if( strcmp(pDel->a[i].zTableName, zTableName)==0 ) break;
  }
  if( i==pDel->n ){
    if( DOLTLITE_GROW_ARRAY(&pDel->a, &pDel->nAlloc, pDel->n+1, 4)!=SQLITE_OK ){
      return SQLITE_NOMEM;
    }
    memset(&pDel->a[i], 0, sizeof(pDel->a[i]));
    pDel->a[i].zTableName = sqlite3_mprintf("%s", zTableName);
    if( !pDel->a[i].zTableName ) return SQLITE_NOMEM;
    pDel->n++;
  }
  pBatch = &pDel->a[i];
  if( DOLTLITE_GROW_ARRAY(&pBatch->aRowid, &pBatch->nAlloc,
                          pBatch->nRowid+1, 64)!=SQLITE_OK ){
    return SQLITE_NOMEM;
  }
  pBatch->aRowid[pBatch->nRowid++] = iRowid;
  return SQLITE_OK;
}

static void dlRowDeletesFree(DlRowDeletes *pDel){
  int i;
  if( !pDel ) return;
  for(i=0; i<pDel->n; i++){
    sqlite3_free(pDel->a[i].zTableName);
    sqlite3_free(pDel->a[i].aRowid);
  }
  sqlite3_free(pDel->a);
  sqlite3_free(pDel);
}

static void framedCopyRawTable(
  DlByteWriter *pW,
  const u8 *pTableStart,
  const u8 *pTableEnd,
  int *pnOutTables
){
  dlWriteBytes(pW, pTableStart, (int)(pTableEnd - pTableStart));
  (*pnOutTables)++;
}

static int dlFramedDeleteRows(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  const i64 *aDeleteRowid, int nDeleteRowid,
  u8 **ppOut, int *pnOut, int *pnOutTables, int *pnDeleted
){
  u8 *out = 0;
  DlByteReader r;
  DlByteWriter w;
  int nTables, nOutTables = 0;
  int i, j, rc;
  int deleted = 0;
  int matched = 0;
  void *pRow = 0;
  i64 *aRowid = 0;
  u8 *aUsed = 0;

  *ppOut = 0;
  *pnOut = 0;
  *pnOutTables = 0;
  *pnDeleted = 0;
  if( nDeleteRowid<=0 ) return SQLITE_OK;

  aRowid = sqlite3_malloc64((sqlite3_uint64)nDeleteRowid * (sizeof(i64)+1));
  if( !aRowid ) return SQLITE_NOMEM;
  aUsed = (u8*)&aRowid[nDeleteRowid];
  memcpy(aRowid, aDeleteRowid, (size_t)nDeleteRowid * sizeof(i64));
  memset(aUsed, 0, (size_t)nDeleteRowid);
  qsort(aRowid, (size_t)nDeleteRowid, sizeof(i64), framedRowidCmp);

  rc = framedRewriteOpen(data, nData, pCodec, &out, &r, &w, &nTables);
  if( rc!=SQLITE_OK ){
    sqlite3_free(aRowid);
    return rc;
  }

  pRow = sqlite3_malloc64(pCodec->szRow ? (sqlite3_uint64)pCodec->szRow : 1);
  if( !pRow ){
    sqlite3_free(out);
    sqlite3_free(aRowid);
    return SQLITE_NOMEM;
  }

  for(i=0; i<nTables; i++){
    const u8 *pTableStart = r.p;
    u8 *pOutTableStart = w.p;
    char *zName = 0;
    int nr;
    int isMatch;

    rc = framedReadTableHeader(&r, &zName, &nr);
    if( rc!=SQLITE_OK ) goto delete_done;

    isMatch = (!matched && framedNameEq(pCodec, zName, zTableName));
    if( isMatch ){
      u8 *pCountOut = 0;
      int nKeep = 0;
      int nl = (int)strlen(zName);

      matched = 1;
      dlWriteU16Name(&w, zName, nl);
      pCountOut = w.p;
      dlWriteU32(&w, 0);
      for(j=0; j<nr; j++){
        memset(pRow, 0, pCodec->szRow);
        rc = pCodec->xRead(&r, pRow);
        if( rc!=SQLITE_OK ){
          pCodec->xFree(pRow);
          sqlite3_free(zName);
          goto delete_done;
        }
        if( deleted<nDeleteRowid
         && framedTakeRowid(aRowid, aUsed, nDeleteRowid, pCodec->xRowid(pRow)) ){
          deleted++;
        }else{
          pCodec->xWriteRow(&w, pRow);
          nKeep++;
        }
        pCodec->xFree(pRow);
      }
      if( nKeep==0 ){
        w.p = pOutTableStart;
      }else{
        DlByteWriter cw;
        dlWriterInit(&cw, pCountOut, 4);
        dlWriteU32(&cw, nKeep);
        if( cw.err ){
          sqlite3_free(zName);
          rc = SQLITE_CORRUPT;
          goto delete_done;
        }
        nOutTables++;
      }
    }else{
      rc = framedSkipRows(&r, pCodec, nr);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zName);
        goto delete_done;
      }
      framedCopyRawTable(&w, pTableStart, r.p, &nOutTables);
    }
    sqlite3_free(zName);
  }

  sqlite3_free(pRow);
  sqlite3_free(aRowid);
  pRow = 0;
  *pnDeleted = deleted;
  return framedRewriteFinish(data, nData, pCodec, &r, &w, out, nOutTables,
                             deleted>0, ppOut, pnOut, pnOutTables);

delete_done:
  sqlite3_free(pRow);
  sqlite3_free(aRowid);
  sqlite3_free(out);
  return rc;
}

int dlFramedDropTable(
  const u8 *data, int nData,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  u8 **ppOut, int *pnOut, int *pnOutTables, int *pFound
){
  u8 *out = 0;
  DlByteReader r;
  DlByteWriter w;
  int nTables, nOutTables = 0;
  int i, rc;
  int found = 0;

  *ppOut = 0;
  *pnOut = 0;
  *pnOutTables = 0;
  *pFound = 0;

  rc = framedRewriteOpen(data, nData, pCodec, &out, &r, &w, &nTables);
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nTables; i++){
    const u8 *pTableStart = r.p;
    char *zName = 0;
    int nr;
    int isMatch;

    rc = framedReadTableHeader(&r, &zName, &nr);
    if( rc!=SQLITE_OK ) goto drop_done;

    isMatch = (!found && framedNameEq(pCodec, zName, zTableName));
    rc = framedSkipRows(&r, pCodec, nr);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zName);
      goto drop_done;
    }
    if( isMatch ){
      found = 1;
    }else{
      framedCopyRawTable(&w, pTableStart, r.p, &nOutTables);
    }
    sqlite3_free(zName);
  }

  *pFound = found;
  return framedRewriteFinish(data, nData, pCodec, &r, &w, out, nOutTables,
                             found, ppOut, pnOut, pnOutTables);

drop_done:
  sqlite3_free(out);
  return rc;
}

int dlFramedLoadAllHash(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  size_t szTable,
  size_t offName,
  size_t offNRows,
  size_t offARows,
  void **ppTables, int *pnTables,
  void (*xFreeTables)(void *aTables, int nTables)
){
  u8 *data = 0;
  int nData = 0;
  int rc;

  *ppTables = 0;
  *pnTables = 0;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = chunkStoreGet(cs, pHash, &data, &nData);
  if( rc==SQLITE_OK ){
    rc = dlFramedDeserialize(data, nData, pCodec,
                             szTable, offName, offNRows, offARows,
                             ppTables, pnTables, xFreeTables);
  }
  sqlite3_free(data);
  return rc;
}

int dlFramedLoadNamedHash(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  char **pzName, int *pnRows, void **ppRows, int *pFound
){
  u8 *data = 0;
  int nData = 0;
  int rc;

  *pzName = 0;
  *pnRows = 0;
  *ppRows = 0;
  *pFound = 0;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = chunkStoreGet(cs, pHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedLoadNamed(data, nData, pCodec, zTableName,
                         pzName, pnRows, ppRows, pFound);
  sqlite3_free(data);
  return rc;
}

static int dlFramedApplyRowDeletes(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  const i64 *aRowid, int nRowid,
  DlFramedStoreBytes xStoreBytes,
  int *pnDeleted
){
  u8 *data = 0;
  u8 *out = 0;
  int nData = 0, nOut = 0, nOutTables = 0;
  int deleted = 0;
  int rc;

  if( pnDeleted ) *pnDeleted = 0;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = chunkStoreGet(cs, pHash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedDeleteRows(data, nData, pCodec, zTableName,
                          aRowid, nRowid, &out, &nOut, &nOutTables, &deleted);
  sqlite3_free(data);
  if( rc==SQLITE_OK && deleted ){
    rc = xStoreBytes(db, cs, out, nOut, nOutTables);
  }
  sqlite3_free(out);
  if( rc==SQLITE_OK && pnDeleted ) *pnDeleted = deleted;
  return rc;
}

void dlRowDeletesFinishStatement(
  Vdbe *pStmt,
  void **ppDeletes,
  const DlFramedCodec *pCodec,
  DlCatalogGetHash xGetCatalog,
  DlCatalogSetHash xSetCatalog,
  DlFramedStoreBytes xStoreBytes,
  DlRowDeletesAfterTable xAfterTable
){
  DlRowDeletes *pDel = (DlRowDeletes*)*ppDeletes;
  sqlite3 *db = pStmt->db;
  int i, rc = SQLITE_OK;
  if( pStmt->rc==SQLITE_OK ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyHash before;
    memset(&before, 0, sizeof(before));
    rc = xGetCatalog(db, &before);
    for(i=0; i<pDel->n && rc==SQLITE_OK; i++){
      ProllyHash cur, after;
      int nDeleted = 0;
      memset(&cur, 0, sizeof(cur));
      memset(&after, 0, sizeof(after));
      rc = xGetCatalog(db, &cur);
      if( rc==SQLITE_OK ){
        rc = dlFramedApplyRowDeletes(db, cs, &cur, pCodec,
            pDel->a[i].zTableName, pDel->a[i].aRowid, pDel->a[i].nRowid,
            xStoreBytes, &nDeleted);
      }
      if( rc==SQLITE_OK && nDeleted>0 && xAfterTable ){
        if( xGetCatalog(db, &after)==SQLITE_OK ){
          xAfterTable(db, pDel->a[i].zTableName, &cur, &after,
              pDel->a[i].aRowid, pDel->a[i].nRowid, nDeleted, 1);
        }else{
          xAfterTable(db, pDel->a[i].zTableName, 0, 0, 0, 0, 0, 0);
        }
      }
    }
    if( rc!=SQLITE_OK ){
      (void)xSetCatalog(db, &before);
      if( xAfterTable ){
        for(i=0; i<pDel->n; i++){
          xAfterTable(db, pDel->a[i].zTableName, 0, 0, 0, 0, 0, 0);
        }
      }
      sqlite3VdbeError(pStmt, "%s", sqlite3ErrStr(rc));
      pStmt->rc = rc;
      pStmt->errorAction = OE_Abort;
    }
  }
  dlRowDeletesFree(pDel);
  *ppDeletes = 0;
}

int dlRowDeletesVtabUpdate(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  const char *zTableName,
  int bViolations,
  const char *zErrMsg,
  int nArg,
  sqlite3_value **apArg
){
  Vdbe *pStmt = db->pWorkspaceStatement;
  if( nArg != 1 ){
    pVtab->zErrMsg = sqlite3_mprintf("%s", zErrMsg);
    return SQLITE_ERROR;
  }
  if( !pStmt ) return SQLITE_MISUSE_BKPT;
  return dlRowDeletesQueue(
      bViolations ? &pStmt->pViolationDeletes : &pStmt->pConflictDeletes,
      zTableName, sqlite3_value_int64(apArg[0]));
}

int dlRowVtabBestIndexCost10(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  return SQLITE_OK;
}

#endif
