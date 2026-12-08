#ifdef DOLTLITE_PROLLY

#include "doltlite_internal.h"
#include "doltlite_framed.h"
#include "vdbeInt.h"
#include "prolly_addrmap.h"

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
  if( pR->err || nr<0 ){
    sqlite3_free(zName);
    return SQLITE_CORRUPT;
  }
  *pzName = zName;
  *pnRows = nr;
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

static int framedRowidCmp(const void *a, const void *b){
  i64 x = *(const i64*)a, y = *(const i64*)b;
  return x<y ? -1 : x>y;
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

/* Conflicts and constraint violations are each one address map:
**
**   'T' name 0                      -> u16 name, u32 row count
**   'R' name 0 order rowid ordinal  -> the row
**   'I' name 0 rowid ordinal        -> order
**
** `name` is folded when the codec's names are case-insensitive, and the
** table entry keeps the spelling. `order` is the row's key in its own table,
** so rows come back in that table's order. Rows that are byte for byte the
** same share a rowid and differ in the ordinal. The 'I' entries let a row be
** removed by rowid without reading its table. */
#define FRAMED_KIND_TABLE 'T'
#define FRAMED_KIND_ROW   'R'
#define FRAMED_KIND_ROWID 'I'
#define FRAMED_SUFFIX     12
#define FRAMED_CACHE_BYTES (1024*1024)

static int framedKeyAlloc(
  const DlFramedCodec *pCodec,
  u8 kind,
  const char *zName,
  int nExtra,
  u8 **ppKey,
  int *pnPrefix
){
  size_t nName = zName ? strlen(zName) : 0;
  u8 *p;
  size_t i;
  *ppKey = 0;
  if( nName>0xffff ) return SQLITE_TOOBIG;
  p = sqlite3_malloc64(nName + 2 + (sqlite3_uint64)nExtra);
  if( !p ) return SQLITE_NOMEM;
  p[0] = kind;
  for(i=0; i<nName; i++){
    p[1+i] = pCodec->bNameNocase ? sqlite3UpperToLower[(u8)zName[i]]
                                 : (u8)zName[i];
  }
  p[1+nName] = 0;
  *ppKey = p;
  *pnPrefix = (int)nName + 2;
  return SQLITE_OK;
}

static void framedPutSuffix(u8 *p, i64 iRowid, u32 iOrd){
  int i;
  for(i=0; i<8; i++) p[i] = (u8)((u64)iRowid >> (56 - 8*i));
  for(i=0; i<4; i++) p[8+i] = (u8)(iOrd >> (24 - 8*i));
}

static int framedInsert(
  ProllyMutMap *pEdits,
  const u8 *pKey, int nKey,
  const u8 *pPayload, int nPayload
){
  u8 *pVal = 0;
  int nVal = 0;
  int rc = prollyAddrMapEncode(0, 0, pPayload, nPayload, &pVal, &nVal);
  if( rc==SQLITE_OK ){
    rc = prollyMutMapInsert(pEdits, pKey, nKey, 0, pVal, nVal);
  }
  sqlite3_free(pVal);
  return rc;
}

static int framedInsertTable(
  const DlFramedCodec *pCodec,
  ProllyMutMap *pEdits,
  const char *zName,
  int nRows
){
  u8 *pKey = 0;
  int nKey = 0;
  int nl = zName ? (int)strlen(zName) : 0;
  u8 *pBuf;
  DlByteWriter w;
  int rc = framedKeyAlloc(pCodec, FRAMED_KIND_TABLE, zName, 0, &pKey, &nKey);
  if( rc!=SQLITE_OK ) return rc;
  pBuf = sqlite3_malloc64((sqlite3_uint64)nl + 6);
  if( !pBuf ){
    sqlite3_free(pKey);
    return SQLITE_NOMEM;
  }
  dlWriterInit(&w, pBuf, nl + 6);
  dlWriteU16Name(&w, zName, nl);
  dlWriteU32(&w, nRows);
  rc = w.err ? SQLITE_CORRUPT : framedInsert(pEdits, pKey, nKey, pBuf, nl+6);
  sqlite3_free(pBuf);
  sqlite3_free(pKey);
  return rc;
}

static int framedRowBytes(
  const DlFramedCodec *pCodec,
  const void *pRow,
  u8 **ppOut, int *pnOut
){
  sqlite3_int64 sz = 0;
  DlByteWriter w;
  u8 *p;
  int rc = pCodec->xMeasureRow(pRow, &sz);
  *ppOut = 0;
  *pnOut = 0;
  if( rc!=SQLITE_OK ) return rc;
  p = sqlite3_malloc64(sz ? (sqlite3_uint64)sz : 1);
  if( !p ) return SQLITE_NOMEM;
  dlWriterInit(&w, p, (int)sz);
  pCodec->xWriteRow(&w, pRow);
  if( w.err || w.p!=w.end ){
    sqlite3_free(p);
    return SQLITE_CORRUPT;
  }
  *ppOut = p;
  *pnOut = (int)sz;
  return SQLITE_OK;
}

typedef struct FramedRowOrd FramedRowOrd;
struct FramedRowOrd {
  i64 iRowid;
  int iRow;
  u32 iOrd;
};

static int framedRowOrdCmp(const void *a, const void *b){
  const FramedRowOrd *x = (const FramedRowOrd*)a;
  const FramedRowOrd *y = (const FramedRowOrd*)b;
  if( x->iRowid!=y->iRowid ) return x->iRowid<y->iRowid ? -1 : 1;
  return x->iRow<y->iRow ? -1 : x->iRow>y->iRow;
}

static int framedRowIdxCmp(const void *a, const void *b){
  const FramedRowOrd *x = (const FramedRowOrd*)a;
  const FramedRowOrd *y = (const FramedRowOrd*)b;
  return x->iRow<y->iRow ? -1 : x->iRow>y->iRow;
}

static int framedInsertRows(
  const DlFramedCodec *pCodec,
  ProllyMutMap *pEdits,
  const char *zName,
  const void *aRows,
  int nRows
){
  FramedRowOrd *aOrd;
  int j, rc = SQLITE_OK;
  if( nRows<=0 ) return SQLITE_OK;
  aOrd = sqlite3_malloc64((sqlite3_uint64)nRows * sizeof(FramedRowOrd));
  if( !aOrd ) return SQLITE_NOMEM;
  for(j=0; j<nRows; j++){
    aOrd[j].iRowid = pCodec->xRowid(framedRowAt(aRows, pCodec->szRow, j));
    aOrd[j].iRow = j;
    aOrd[j].iOrd = 0;
  }
  qsort(aOrd, (size_t)nRows, sizeof(FramedRowOrd), framedRowOrdCmp);
  for(j=1; j<nRows; j++){
    if( aOrd[j].iRowid==aOrd[j-1].iRowid ) aOrd[j].iOrd = aOrd[j-1].iOrd + 1;
  }
  qsort(aOrd, (size_t)nRows, sizeof(FramedRowOrd), framedRowIdxCmp);
  for(j=0; j<nRows && rc==SQLITE_OK; j++){
    const void *pRow = framedRowAt(aRows, pCodec->szRow, j);
    const u8 *pOrder = 0;
    int nOrder = 0, nPrefix = 0, nBytes = 0;
    u8 aBuf[8];
    u8 *pKey = 0, *pBytes = 0;
    pCodec->xOrderKey(pRow, &pOrder, &nOrder, aBuf);
    rc = framedRowBytes(pCodec, pRow, &pBytes, &nBytes);
    if( rc==SQLITE_OK ){
      rc = framedKeyAlloc(pCodec, FRAMED_KIND_ROW, zName,
                          nOrder + FRAMED_SUFFIX, &pKey, &nPrefix);
    }
    if( rc==SQLITE_OK ){
      if( nOrder>0 ) memcpy(pKey+nPrefix, pOrder, (size_t)nOrder);
      framedPutSuffix(pKey+nPrefix+nOrder, aOrd[j].iRowid, aOrd[j].iOrd);
      rc = framedInsert(pEdits, pKey, nPrefix+nOrder+FRAMED_SUFFIX,
                        pBytes, nBytes);
    }
    sqlite3_free(pKey);
    pKey = 0;
    if( rc==SQLITE_OK ){
      rc = framedKeyAlloc(pCodec, FRAMED_KIND_ROWID, zName, FRAMED_SUFFIX,
                          &pKey, &nPrefix);
    }
    if( rc==SQLITE_OK ){
      framedPutSuffix(pKey+nPrefix, aOrd[j].iRowid, aOrd[j].iOrd);
      rc = framedInsert(pEdits, pKey, nPrefix+FRAMED_SUFFIX, pOrder, nOrder);
    }
    sqlite3_free(pKey);
    sqlite3_free(pBytes);
  }
  sqlite3_free(aOrd);
  return rc;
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
  ProllyMutMap edits;
  ProllyCache cache;
  ProllyHash empty;
  sqlite3_int64 sz = 0;
  int i, j, rc;

  memset(pHash, 0, sizeof(*pHash));
  memset(&empty, 0, sizeof(empty));
  if( nTables<0 || nTables>0xffff ) return SQLITE_TOOBIG;
  if( nTables>0 && !aTables ) return SQLITE_CORRUPT;
  for(i=0; i<nTables; i++){
    const char *zName = framedNameAt(aTables, szTable, offName, i);
    int nRows = framedNRowsAt(aTables, szTable, offNRows, i);
    if( (zName && strlen(zName)>0xffff) || nRows<0 ) return SQLITE_TOOBIG;
    if( nRows>0 && !framedARowsAt(aTables, szTable, offARows, i) ){
      return SQLITE_CORRUPT;
    }
    for(j=0; j<nRows; j++){
      rc = pCodec->xMeasureRow(
          framedRowAt(framedARowsAt(aTables, szTable, offARows, i),
                      pCodec->szRow, j), &sz);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( pCodec->iPutFaultSim && sqlite3FaultSim(pCodec->iPutFaultSim) ){
    return SQLITE_IOERR;
  }
  if( nTables==0 ) return SQLITE_OK;
  rc = prollyMutMapInit(&edits, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyCacheInit(&cache, FRAMED_CACHE_BYTES);
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&edits);
    return rc;
  }
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    const char *zName = framedNameAt(aTables, szTable, offName, i);
    int nRows = framedNRowsAt(aTables, szTable, offNRows, i);
    rc = framedInsertTable(pCodec, &edits, zName, nRows);
    if( rc==SQLITE_OK ){
      rc = framedInsertRows(pCodec, &edits, zName,
                            framedARowsAt(aTables, szTable, offARows, i),
                            nRows);
    }
  }
  if( rc==SQLITE_OK ){
    rc = prollyAddrMapApply(cs, &cache, &empty, &edits, pHash);
  }
  prollyCacheFree(&cache);
  prollyMutMapFree(&edits);
  return rc;
}

/* Leaves the cursor on the first entry at or after pKey; *pbValid is clear
** when there is none. */
static int framedSeekGe(
  ProllyCursor *pCur,
  const u8 *pKey, int nKey,
  int *pbValid
){
  int res = 0;
  int rc = prollyCursorSeekBlob(pCur, pKey, nKey, &res);
  *pbValid = 0;
  if( rc!=SQLITE_OK ) return rc;
  if( !prollyCursorIsValid(pCur) ) return SQLITE_OK;
  if( res<0 ){
    rc = prollyCursorNext(pCur);
    if( rc!=SQLITE_OK ) return rc;
  }
  *pbValid = prollyCursorIsValid(pCur);
  return SQLITE_OK;
}

static int framedPayload(
  ProllyCursor *pCur,
  const u8 **ppPayload, int *pnPayload
){
  const u8 *pVal, *pAddr;
  int nVal, nAddr;
  int rc = prollyCursorValueFull(pCur, &pVal, &nVal);
  if( rc!=SQLITE_OK ) return rc;
  return prollyAddrMapDecode(pVal, nVal, &pAddr, &nAddr, ppPayload, pnPayload);
}

static int framedReadTableEntry(
  ProllyCursor *pCur,
  char **pzName, int *pnRows
){
  const u8 *pPayload;
  int nPayload;
  DlByteReader r;
  int rc = framedPayload(pCur, &pPayload, &nPayload);
  *pzName = 0;
  *pnRows = 0;
  if( rc!=SQLITE_OK ) return rc;
  dlReaderInit(&r, pPayload, nPayload);
  rc = framedReadTableHeader(&r, pzName, pnRows);
  if( rc==SQLITE_OK && (r.err || r.p!=r.end) ){
    sqlite3_free(*pzName);
    *pzName = 0;
    rc = SQLITE_CORRUPT;
  }
  return rc;
}

/* The rows of one table, in key order. nRows is the count its table entry
** records; a map that disagrees with itself is corrupt. */
static int framedLoadRows(
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  const DlFramedCodec *pCodec,
  const char *zName,
  int nRows,
  void **ppRows
){
  ProllyCursor cur;
  u8 *pPrefix = 0;
  int nPrefix = 0, bValid = 0, n = 0;
  void *aRows = 0;
  int rc;

  *ppRows = 0;
  if( nRows<0 ) return SQLITE_CORRUPT;
  if( nRows==0 && !pCodec->bAllocEmpty ) return SQLITE_OK;
  aRows = sqlite3_malloc64(nRows ? (sqlite3_uint64)nRows*pCodec->szRow : 1);
  if( !aRows ) return SQLITE_NOMEM;
  if( nRows ) memset(aRows, 0, (size_t)nRows*pCodec->szRow);
  rc = framedKeyAlloc(pCodec, FRAMED_KIND_ROW, zName, 0, &pPrefix, &nPrefix);
  if( rc!=SQLITE_OK ){
    sqlite3_free(aRows);
    return rc;
  }
  prollyCursorInit(&cur, cs, pCache, pRoot, PROLLY_ADDRMAP_FLAGS);
  rc = framedSeekGe(&cur, pPrefix, nPrefix, &bValid);
  while( rc==SQLITE_OK && bValid ){
    const u8 *pKey, *pPayload;
    int nKey, nPayload;
    DlByteReader r;
    prollyCursorKey(&cur, &pKey, &nKey);
    if( nKey<nPrefix || memcmp(pKey, pPrefix, (size_t)nPrefix)!=0 ) break;
    if( n>=nRows ){
      rc = SQLITE_CORRUPT;
      break;
    }
    rc = framedPayload(&cur, &pPayload, &nPayload);
    if( rc!=SQLITE_OK ) break;
    dlReaderInit(&r, pPayload, nPayload);
    rc = pCodec->xRead(&r, (char*)aRows + (size_t)n*pCodec->szRow);
    n++;
    if( rc==SQLITE_OK && (r.err || r.p!=r.end) ) rc = SQLITE_CORRUPT;
    if( rc!=SQLITE_OK ) break;
    rc = prollyCursorNext(&cur);
    bValid = prollyCursorIsValid(&cur);
  }
  prollyCursorClose(&cur);
  sqlite3_free(pPrefix);
  if( rc==SQLITE_OK && n!=nRows ) rc = SQLITE_CORRUPT;
  if( rc!=SQLITE_OK ){
    dlFreeRowArray(aRows, n, pCodec->szRow, pCodec->xFree);
    return rc;
  }
  *ppRows = aRows;
  return SQLITE_OK;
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
  static const u8 aFirst[1] = { FRAMED_KIND_TABLE };
  ProllyCache cache;
  ProllyCursor cur;
  void *aTables = 0;
  int nTables = 0, nAlloc = 0, bValid = 0;
  int i, rc;

  *ppTables = 0;
  *pnTables = 0;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = prollyCacheInit(&cache, FRAMED_CACHE_BYTES);
  if( rc!=SQLITE_OK ) return rc;
  prollyCursorInit(&cur, cs, &cache, pHash, PROLLY_ADDRMAP_FLAGS);
  rc = framedSeekGe(&cur, aFirst, 1, &bValid);
  while( rc==SQLITE_OK && bValid ){
    const u8 *pKey;
    int nKey;
    void *pTab;
    prollyCursorKey(&cur, &pKey, &nKey);
    if( nKey<1 || pKey[0]!=FRAMED_KIND_TABLE ) break;
    if( nTables==nAlloc ){
      int nNew = nAlloc ? nAlloc*2 : 8;
      void *aNew = sqlite3_realloc64(aTables, (sqlite3_uint64)nNew*szTable);
      if( !aNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      memset((char*)aNew + (size_t)nAlloc*szTable, 0,
             (size_t)(nNew-nAlloc)*szTable);
      aTables = aNew;
      nAlloc = nNew;
    }
    pTab = (char*)aTables + (size_t)nTables*szTable;
    nTables++;
    rc = framedReadTableEntry(&cur, framedNameSlot(pTab, offName),
                              framedNRowsSlot(pTab, offNRows));
    if( rc!=SQLITE_OK ){
      *framedNRowsSlot(pTab, offNRows) = 0;
      break;
    }
    rc = prollyCursorNext(&cur);
    bValid = prollyCursorIsValid(&cur);
  }
  prollyCursorClose(&cur);
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    void *pTab = (char*)aTables + (size_t)i*szTable;
    int nRows = *framedNRowsSlot(pTab, offNRows);
    *framedNRowsSlot(pTab, offNRows) = 0;
    rc = framedLoadRows(cs, &cache, pHash, pCodec,
                        *framedNameSlot(pTab, offName), nRows,
                        framedARowsSlot(pTab, offARows));
    if( rc==SQLITE_OK ) *framedNRowsSlot(pTab, offNRows) = nRows;
  }
  prollyCacheFree(&cache);
  if( rc!=SQLITE_OK ){
    if( aTables ) xFreeTables(aTables, nTables);
    return rc;
  }
  if( !aTables ){
    aTables = sqlite3_malloc(1);
    if( !aTables ) return SQLITE_NOMEM;
  }
  *ppTables = aTables;
  *pnTables = nTables;
  return SQLITE_OK;
}

static int framedFindTable(
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  char **pzName, int *pnRows, int *pFound
){
  ProllyCursor cur;
  u8 *pKey = 0;
  int nKey = 0, res = 0;
  int rc;
  *pzName = 0;
  *pnRows = 0;
  *pFound = 0;
  rc = framedKeyAlloc(pCodec, FRAMED_KIND_TABLE, zTableName, 0, &pKey, &nKey);
  if( rc!=SQLITE_OK ) return rc;
  prollyCursorInit(&cur, cs, pCache, pRoot, PROLLY_ADDRMAP_FLAGS);
  rc = prollyCursorSeekBlob(&cur, pKey, nKey, &res);
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    rc = framedReadTableEntry(&cur, pzName, pnRows);
    if( rc==SQLITE_OK ) *pFound = 1;
  }
  prollyCursorClose(&cur);
  sqlite3_free(pKey);
  return rc;
}

int dlFramedLoadNamedHash(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  char **pzName, int *pnRows, void **ppRows, int *pFound
){
  ProllyCache cache;
  int rc;

  *pzName = 0;
  *pnRows = 0;
  *ppRows = 0;
  *pFound = 0;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = prollyCacheInit(&cache, FRAMED_CACHE_BYTES);
  if( rc!=SQLITE_OK ) return rc;
  rc = framedFindTable(cs, &cache, pHash, pCodec, zTableName, pzName, pnRows,
                       pFound);
  if( rc==SQLITE_OK && *pFound ){
    rc = framedLoadRows(cs, &cache, pHash, pCodec, zTableName, *pnRows,
                        ppRows);
    if( rc!=SQLITE_OK ){
      sqlite3_free(*pzName);
      *pzName = 0;
      *pnRows = 0;
      *pFound = 0;
    }
  }
  prollyCacheFree(&cache);
  return rc;
}

static int framedAppendRow(
  ProllyCursor *pCur,
  const DlFramedCodec *pCodec,
  void **paRows, int *pnRows
){
  const u8 *pPayload;
  int nPayload;
  DlByteReader r;
  void *aNew;
  char *pRow;
  int rc = framedPayload(pCur, &pPayload, &nPayload);
  if( rc!=SQLITE_OK ) return rc;
  aNew = sqlite3_realloc64(*paRows,
                           ((sqlite3_uint64)*pnRows + 1) * pCodec->szRow);
  if( !aNew ) return SQLITE_NOMEM;
  *paRows = aNew;
  pRow = (char*)aNew + (size_t)*pnRows * pCodec->szRow;
  memset(pRow, 0, pCodec->szRow);
  (*pnRows)++;
  dlReaderInit(&r, pPayload, nPayload);
  rc = pCodec->xRead(&r, pRow);
  if( rc==SQLITE_OK && (r.err || r.p!=r.end) ) rc = SQLITE_CORRUPT;
  return rc;
}

/* The rows of one table whose order key is pOrder or, when pOrder is NULL,
** whose rowid is iRowid. Only the matching entries are read. */
int dlFramedLoadMatching(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  const u8 *pOrder, int nOrder,
  i64 iRowid,
  void **ppRows, int *pnRows
){
  ProllyCache cache;
  ProllyCursor cur, row;
  u8 *pSeek = 0, *pRowKey = 0;
  u8 kind = pOrder ? FRAMED_KIND_ROW : FRAMED_KIND_ROWID;
  int nName = 0, nSeek, nRowName = 0, bValid = 0, rc;

  *ppRows = 0;
  *pnRows = 0;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = prollyCacheInit(&cache, FRAMED_CACHE_BYTES);
  if( rc!=SQLITE_OK ) return rc;
  rc = framedKeyAlloc(pCodec, kind, zTableName, pOrder ? nOrder : 8,
                      &pSeek, &nName);
  if( rc!=SQLITE_OK ){
    prollyCacheFree(&cache);
    return rc;
  }
  if( pOrder ){
    if( nOrder>0 ) memcpy(pSeek+nName, pOrder, (size_t)nOrder);
    nSeek = nName + nOrder;
  }else{
    int i;
    for(i=0; i<8; i++) pSeek[nName+i] = (u8)((u64)iRowid >> (56 - 8*i));
    nSeek = nName + 8;
  }
  prollyCursorInit(&cur, cs, &cache, pHash, PROLLY_ADDRMAP_FLAGS);
  prollyCursorInit(&row, cs, &cache, pHash, PROLLY_ADDRMAP_FLAGS);
  rc = framedSeekGe(&cur, pSeek, nSeek, &bValid);
  while( rc==SQLITE_OK && bValid ){
    const u8 *pKey;
    int nKey;
    prollyCursorKey(&cur, &pKey, &nKey);
    if( nKey<nSeek || memcmp(pKey, pSeek, (size_t)nSeek)!=0 ) break;
    if( pOrder ){
      if( nKey==nSeek+FRAMED_SUFFIX ){
        rc = framedAppendRow(&cur, pCodec, ppRows, pnRows);
      }
    }else if( nKey==nName+FRAMED_SUFFIX ){
      const u8 *pOrd;
      int nOrd, res = 0;
      u8 aSuffix[FRAMED_SUFFIX];
      memcpy(aSuffix, pKey+nName, FRAMED_SUFFIX);
      rc = framedPayload(&cur, &pOrd, &nOrd);
      sqlite3_free(pRowKey);
      pRowKey = 0;
      if( rc==SQLITE_OK ){
        rc = framedKeyAlloc(pCodec, FRAMED_KIND_ROW, zTableName,
                            nOrd + FRAMED_SUFFIX, &pRowKey, &nRowName);
      }
      if( rc==SQLITE_OK ){
        if( nOrd>0 ) memcpy(pRowKey+nRowName, pOrd, (size_t)nOrd);
        memcpy(pRowKey+nRowName+nOrd, aSuffix, FRAMED_SUFFIX);
        rc = prollyCursorSeekBlob(&row, pRowKey,
                                  nRowName+nOrd+FRAMED_SUFFIX, &res);
      }
      if( rc==SQLITE_OK ){
        rc = (res==0 && prollyCursorIsValid(&row))
           ? framedAppendRow(&row, pCodec, ppRows, pnRows) : SQLITE_CORRUPT;
      }
    }
    if( rc!=SQLITE_OK ) break;
    rc = prollyCursorNext(&cur);
    bValid = prollyCursorIsValid(&cur);
  }
  prollyCursorClose(&row);
  prollyCursorClose(&cur);
  prollyCacheFree(&cache);
  sqlite3_free(pRowKey);
  sqlite3_free(pSeek);
  if( rc!=SQLITE_OK ){
    dlFreeRowArray(*ppRows, *pnRows, pCodec->szRow, pCodec->xFree);
    *ppRows = 0;
    *pnRows = 0;
  }
  return rc;
}

/* An emptied map is the empty hash, which is how every caller spells "none". */
static int framedApplyEdits(
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  ProllyMutMap *pEdits,
  ProllyHash *pNewRoot
){
  ProllyCursor cur;
  int res = 0;
  int rc = prollyAddrMapApply(cs, pCache, pRoot, pEdits, pNewRoot);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(pNewRoot) ) return rc;
  prollyCursorInit(&cur, cs, pCache, pNewRoot, PROLLY_ADDRMAP_FLAGS);
  rc = prollyCursorFirst(&cur, &res);
  if( rc==SQLITE_OK && !prollyCursorIsValid(&cur) ){
    memset(pNewRoot, 0, sizeof(*pNewRoot));
  }
  prollyCursorClose(&cur);
  return rc;
}

/* Queue the removal of every entry whose key starts with pPrefix. */
static int framedDeletePrefix(
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  const u8 *pPrefix, int nPrefix,
  ProllyMutMap *pEdits
){
  ProllyCursor cur;
  int bValid = 0;
  int rc;
  prollyCursorInit(&cur, cs, pCache, pRoot, PROLLY_ADDRMAP_FLAGS);
  rc = framedSeekGe(&cur, pPrefix, nPrefix, &bValid);
  while( rc==SQLITE_OK && bValid ){
    const u8 *pKey;
    int nKey;
    prollyCursorKey(&cur, &pKey, &nKey);
    if( nKey<nPrefix || memcmp(pKey, pPrefix, (size_t)nPrefix)!=0 ) break;
    rc = prollyMutMapDelete(pEdits, pKey, nKey, 0);
    if( rc!=SQLITE_OK ) break;
    rc = prollyCursorNext(&cur);
    bValid = prollyCursorIsValid(&cur);
  }
  prollyCursorClose(&cur);
  return rc;
}

int dlFramedDropTable(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  ProllyHash *pNewHash, int *pFound
){
  static const u8 aKind[3] = {
    FRAMED_KIND_TABLE, FRAMED_KIND_ROW, FRAMED_KIND_ROWID
  };
  ProllyCache cache;
  ProllyMutMap edits;
  char *zName = 0;
  int nRows = 0;
  int i, rc;

  *pFound = 0;
  *pNewHash = *pHash;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = prollyCacheInit(&cache, FRAMED_CACHE_BYTES);
  if( rc!=SQLITE_OK ) return rc;
  rc = framedFindTable(cs, &cache, pHash, pCodec, zTableName, &zName, &nRows,
                       pFound);
  sqlite3_free(zName);
  if( rc!=SQLITE_OK || !*pFound ){
    prollyCacheFree(&cache);
    return rc;
  }
  rc = prollyMutMapInit(&edits, 0);
  for(i=0; i<3 && rc==SQLITE_OK; i++){
    u8 *pPrefix = 0;
    int nPrefix = 0;
    rc = framedKeyAlloc(pCodec, aKind[i], zTableName, 0, &pPrefix, &nPrefix);
    if( rc==SQLITE_OK ){
      rc = framedDeletePrefix(cs, &cache, pHash, pPrefix, nPrefix, &edits);
    }
    sqlite3_free(pPrefix);
  }
  if( rc==SQLITE_OK ){
    rc = framedApplyEdits(cs, &cache, pHash, &edits, pNewHash);
  }
  prollyMutMapFree(&edits);
  prollyCacheFree(&cache);
  return rc;
}

/* aRowid is sorted. Each entry removes at most one row, so equal rowids
** remove that many identical rows. */
static int dlFramedDeleteRows(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  const i64 *aDeleteRowid, int nDeleteRowid,
  ProllyHash *pNewHash, int *pnDeleted
){
  ProllyCache cache;
  ProllyMutMap edits;
  ProllyCursor cur;
  i64 *aRowid = 0;
  char *zName = 0;
  u8 *pIdx = 0, *pRowPrefix = 0;
  int nIdx = 0, nRowPrefix = 0;
  int nRows = 0, bFound = 0, deleted = 0;
  int i, rc;

  *pNewHash = *pHash;
  *pnDeleted = 0;
  if( nDeleteRowid<=0 || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = prollyCacheInit(&cache, FRAMED_CACHE_BYTES);
  if( rc!=SQLITE_OK ) return rc;
  rc = framedFindTable(cs, &cache, pHash, pCodec, zTableName, &zName, &nRows,
                       &bFound);
  if( rc!=SQLITE_OK || !bFound ){
    sqlite3_free(zName);
    prollyCacheFree(&cache);
    return rc;
  }
  rc = prollyMutMapInit(&edits, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zName);
    prollyCacheFree(&cache);
    return rc;
  }
  aRowid = sqlite3_malloc64((sqlite3_uint64)nDeleteRowid * sizeof(i64));
  if( !aRowid ) rc = SQLITE_NOMEM;
  if( rc==SQLITE_OK ){
    memcpy(aRowid, aDeleteRowid, (size_t)nDeleteRowid * sizeof(i64));
    qsort(aRowid, (size_t)nDeleteRowid, sizeof(i64), framedRowidCmp);
    rc = framedKeyAlloc(pCodec, FRAMED_KIND_ROWID, zTableName, FRAMED_SUFFIX,
                        &pIdx, &nIdx);
  }
  if( rc==SQLITE_OK ){
    rc = framedKeyAlloc(pCodec, FRAMED_KIND_ROW, zTableName, 0, &pRowPrefix,
                        &nRowPrefix);
  }
  prollyCursorInit(&cur, cs, &cache, pHash, PROLLY_ADDRMAP_FLAGS);
  i = 0;
  while( rc==SQLITE_OK && i<nDeleteRowid ){
    int nWant = 1, nTaken = 0, bValid = 0;
    while( i+nWant<nDeleteRowid && aRowid[i+nWant]==aRowid[i] ) nWant++;
    framedPutSuffix(pIdx+nIdx, aRowid[i], 0);
    rc = framedSeekGe(&cur, pIdx, nIdx+8, &bValid);
    while( rc==SQLITE_OK && bValid && nTaken<nWant ){
      const u8 *pKey, *pOrder;
      int nKey, nOrder;
      u8 *pRowKey;
      prollyCursorKey(&cur, &pKey, &nKey);
      if( nKey!=nIdx+FRAMED_SUFFIX || memcmp(pKey, pIdx, (size_t)nIdx+8)!=0 ){
        break;
      }
      rc = framedPayload(&cur, &pOrder, &nOrder);
      if( rc!=SQLITE_OK ) break;
      pRowKey = sqlite3_malloc64((sqlite3_uint64)nRowPrefix + nOrder
                                 + FRAMED_SUFFIX);
      if( !pRowKey ){
        rc = SQLITE_NOMEM;
        break;
      }
      memcpy(pRowKey, pRowPrefix, (size_t)nRowPrefix);
      if( nOrder>0 ) memcpy(pRowKey+nRowPrefix, pOrder, (size_t)nOrder);
      memcpy(pRowKey+nRowPrefix+nOrder, pKey+nIdx, FRAMED_SUFFIX);
      rc = prollyMutMapDelete(&edits, pRowKey,
                              nRowPrefix+nOrder+FRAMED_SUFFIX, 0);
      sqlite3_free(pRowKey);
      if( rc==SQLITE_OK ) rc = prollyMutMapDelete(&edits, pKey, nKey, 0);
      if( rc!=SQLITE_OK ) break;
      nTaken++;
      rc = prollyCursorNext(&cur);
      bValid = prollyCursorIsValid(&cur);
    }
    deleted += nTaken;
    i += nWant;
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK && deleted>0 ){
    if( deleted>=nRows ){
      u8 *pKey = 0;
      int nKey = 0;
      rc = framedKeyAlloc(pCodec, FRAMED_KIND_TABLE, zTableName, 0, &pKey,
                          &nKey);
      if( rc==SQLITE_OK ) rc = prollyMutMapDelete(&edits, pKey, nKey, 0);
      sqlite3_free(pKey);
    }else{
      rc = framedInsertTable(pCodec, &edits, zName, nRows-deleted);
    }
    if( rc==SQLITE_OK ){
      rc = framedApplyEdits(cs, &cache, pHash, &edits, pNewHash);
    }
  }
  if( rc==SQLITE_OK ) *pnDeleted = deleted;
  sqlite3_free(pRowPrefix);
  sqlite3_free(pIdx);
  sqlite3_free(aRowid);
  sqlite3_free(zName);
  prollyMutMapFree(&edits);
  prollyCacheFree(&cache);
  return rc;
}

static int dlFramedApplyRowDeletes(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  const i64 *aRowid, int nRowid,
  DlFramedStoreRoot xStoreRoot,
  int *pnDeleted
){
  ProllyHash newRoot;
  int deleted = 0;
  int rc;

  if( pnDeleted ) *pnDeleted = 0;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = dlFramedDeleteRows(cs, pHash, pCodec, zTableName, aRowid, nRowid,
                          &newRoot, &deleted);
  if( rc==SQLITE_OK && deleted ){
    rc = xStoreRoot(db, &newRoot);
  }
  if( rc==SQLITE_OK && pnDeleted ) *pnDeleted = deleted;
  return rc;
}

void dlRowDeletesFinishStatement(
  Vdbe *pStmt,
  void **ppDeletes,
  const DlFramedCodec *pCodec,
  DlCatalogGetHash xGetCatalog,
  DlCatalogSetHash xSetCatalog,
  DlFramedStoreRoot xStoreRoot,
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
            xStoreRoot, &nDeleted);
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
