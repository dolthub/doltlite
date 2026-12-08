#ifndef DOLTLITE_FRAMED_H
#define DOLTLITE_FRAMED_H

#include "doltlite_internal.h"

typedef struct DlByteReader {
  const u8 *p;
  const u8 *end;
  int err;
} DlByteReader;

static SQLITE_INLINE u8 dlReadU8(DlByteReader *r){
  if( r->err || r->p+1 > r->end ){ r->err = 1; return 0; }
  return *r->p++;
}

static SQLITE_INLINE int dlReadU32(DlByteReader *r){
  if( r->err || r->p+4 > r->end ){ r->err = 1; return 0; }
  {
    int v = r->p[0] | (r->p[1]<<8) | (r->p[2]<<16) | (r->p[3]<<24);
    r->p += 4;
    return v;
  }
}

static SQLITE_INLINE i64 dlReadI64(DlByteReader *r){
  if( r->err || r->p+8 > r->end ){ r->err = 1; return 0; }
  {
    i64 v = (i64)((u64)r->p[0] | ((u64)r->p[1]<<8) | ((u64)r->p[2]<<16)
                | ((u64)r->p[3]<<24) | ((u64)r->p[4]<<32) | ((u64)r->p[5]<<40)
                | ((u64)r->p[6]<<48) | ((u64)r->p[7]<<56));
    r->p += 8;
    return v;
  }
}

static SQLITE_INLINE int dlReadU32Blob(DlByteReader *r, u8 **pp, int *pn){
  int n = dlReadU32(r);
  *pp = 0; *pn = 0;
  if( r->err ) return SQLITE_CORRUPT;
  if( n<0 || (size_t)n > (size_t)(r->end - r->p) ){
    r->err = 1;
    return SQLITE_CORRUPT;
  }
  if( n>0 ){
    *pp = sqlite3_malloc(n);
    if( !*pp ) return SQLITE_NOMEM;
    memcpy(*pp, r->p, n);
    *pn = n;
  }
  r->p += n;
  return SQLITE_OK;
}

static SQLITE_INLINE int dlReadU32Str(DlByteReader *r, char **pz){
  int n = dlReadU32(r);
  *pz = 0;
  if( r->err ) return SQLITE_CORRUPT;
  if( n<0 || (size_t)n > (size_t)(r->end - r->p) ){
    r->err = 1;
    return SQLITE_CORRUPT;
  }
  if( n>0 ){
    *pz = sqlite3_malloc(n+1);
    if( !*pz ) return SQLITE_NOMEM;
    memcpy(*pz, r->p, n);
    (*pz)[n] = 0;
    r->p += n;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int dlAddSize(sqlite3_int64 *pnTotal, sqlite3_int64 nAdd){
  if( nAdd<0 || nAdd>SQLITE_MAX_LENGTH
   || *pnTotal<0 || *pnTotal>SQLITE_MAX_LENGTH-nAdd
   || *pnTotal>INT_MAX-nAdd
  ){
    return SQLITE_TOOBIG;
  }
  *pnTotal += nAdd;
  return SQLITE_OK;
}

typedef struct DlByteWriter {
  u8 *p;
  u8 *end;
  int err;
} DlByteWriter;

static SQLITE_INLINE void dlWriterInit(DlByteWriter *w, u8 *p, int n){
  w->p = p;
  w->end = p + n;
  w->err = 0;
}

static SQLITE_INLINE int dlWriterReserve(DlByteWriter *w, int n){
  if( w->err || n<0 || (size_t)n>(size_t)(w->end-w->p) ){
    w->err = 1;
    return 0;
  }
  return 1;
}

static SQLITE_INLINE void dlWriteU8(DlByteWriter *w, u8 v){
  if( dlWriterReserve(w, 1) ) *w->p++ = v;
}

static SQLITE_INLINE void dlWriteU16(DlByteWriter *w, int v){
  if( dlWriterReserve(w, 2) ){
    w->p[0]=(u8)v; w->p[1]=(u8)(v>>8); w->p+=2;
  }
}

static SQLITE_INLINE void dlWriteU32(DlByteWriter *w, int v){
  if( dlWriterReserve(w, 4) ){
    w->p[0]=(u8)v; w->p[1]=(u8)(v>>8);
    w->p[2]=(u8)(v>>16); w->p[3]=(u8)(v>>24);
    w->p+=4;
  }
}

static SQLITE_INLINE void dlWriteI64(DlByteWriter *w, i64 v){
  u64 k = (u64)v; int i;
  if( dlWriterReserve(w, 8) ){
    for(i=0; i<8; i++) w->p[i] = (u8)(k >> (i*8));
    w->p += 8;
  }
}

static SQLITE_INLINE void dlWriteU32Blob(DlByteWriter *w, const u8 *p, int n){
  dlWriteU32(w, n);
  if( dlWriterReserve(w, n) ){
    if( n>0 ) memcpy(w->p, p, n);
    w->p += n;
  }
}

static SQLITE_INLINE void dlWriteU16Name(DlByteWriter *w, const char *z, int n){
  dlWriteU16(w, n);
  if( dlWriterReserve(w, n) ){
    if( n>0 ) memcpy(w->p, z, n);
    w->p += n;
  }
}

typedef int (*DlRowIO)(DlByteReader *r, void *pRow);
typedef void (*DlRowFree)(void *pRow);

typedef struct DlFramedCodec DlFramedCodec;
struct DlFramedCodec {
  size_t szRow;
  int bAllocEmpty;
  int bNameNocase;
  int iPutFaultSim;
  DlRowIO xRead;
  DlRowFree xFree;
  int (*xMeasureRow)(const void *pRow, sqlite3_int64 *pSz);
  void (*xWriteRow)(DlByteWriter *w, const void *pRow);
  i64 (*xRowid)(const void *pRow);
  /* The row's key in its own table, as bytes that sort the way it does.
  ** aBuf is scratch the result may point into. */
  void (*xOrderKey)(const void *pRow, const u8 **ppKey, int *pnKey, u8 *aBuf);
};

#define DL_FRAMED_TABLE(type, nameF, nRowsF, aRowsF) \
  sizeof(type), offsetof(type, nameF), offsetof(type, nRowsF), offsetof(type, aRowsF)

typedef int (*DlFramedStoreRoot)(sqlite3 *db, const ProllyHash *pRoot);
typedef int (*DlCatalogGetHash)(sqlite3 *db, ProllyHash *pHash);
typedef int (*DlCatalogSetHash)(sqlite3 *db, const ProllyHash *pHash);
typedef void (*DlRowDeletesAfterTable)(
  sqlite3 *db,
  const char *zTableName,
  const ProllyHash *pBeforeHash,
  const ProllyHash *pAfterHash,
  const i64 *aRowid,
  int nRowid,
  int nDeleted,
  int bSuccess
);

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
);
int dlFramedDropTable(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  ProllyHash *pNewHash, int *pFound
);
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
);
int dlFramedLoadNamedHash(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  char **pzName, int *pnRows, void **ppRows, int *pFound
);
int dlFramedLoadMatching(
  ChunkStore *cs,
  const ProllyHash *pHash,
  const DlFramedCodec *pCodec,
  const char *zTableName,
  const u8 *pOrder, int nOrder,
  i64 iRowid,
  void **ppRows, int *pnRows
);
void dlRowDeletesFinishStatement(
  Vdbe *pStmt,
  void **ppDeletes,
  const DlFramedCodec *pCodec,
  DlCatalogGetHash xGetCatalog,
  DlCatalogSetHash xSetCatalog,
  DlFramedStoreRoot xStoreRoot,
  DlRowDeletesAfterTable xAfterTable
);
int dlRowDeletesVtabUpdate(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  const char *zTableName,
  int bViolations,
  const char *zErrMsg,
  int nArg,
  sqlite3_value **apArg
);
int dlRowVtabBestIndexCost10(sqlite3_vtab *v, sqlite3_index_info *p);

#endif
