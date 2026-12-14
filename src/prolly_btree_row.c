#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"
#include "prolly_diff.h"

#define SERIAL_TYPE_NULL      0
#define SERIAL_TYPE_INT8      1
#define SERIAL_TYPE_INT16     2
#define SERIAL_TYPE_INT24     3
#define SERIAL_TYPE_INT32     4
#define SERIAL_TYPE_INT48     5
#define SERIAL_TYPE_INT64     6
#define SERIAL_TYPE_FLOAT64   7
#define SERIAL_TYPE_ZERO      8
#define SERIAL_TYPE_ONE       9
#define SERIAL_TYPE_TEXT_BASE 13
#define SERIAL_TYPE_BLOB_BASE 12
#define MAX_RECORD_FIELDS    256
#define MAX_ONEBYTE_HEADER   126

int cacheCursorPayloadCopy(BtCursor *pCur, const u8 *pData, int nData){
  u8 *pCopy = 0;
  if( nData>0 && nData<=PROLLY_NODE_VALUE_PREFIX ){
    pCopy = pCur->pReconPayload;
    if( pCur->nReconPayloadAlloc < nData + PROLLY_NODE_BUFFER_SLOP ){
      pCopy = sqlite3_malloc(PROLLY_NODE_VALUE_PREFIX + PROLLY_NODE_BUFFER_SLOP);
      if( !pCopy ) return SQLITE_NOMEM;
    }
    memmove(pCopy, pData, nData);
    memset(pCopy + nData, 0, PROLLY_NODE_BUFFER_SLOP);
    CLEAR_CACHED_PAYLOAD(pCur);
    if( pCopy!=pCur->pReconPayload ){
      sqlite3_free(pCur->pReconPayload);
      pCur->pReconPayload = pCopy;
      pCur->nReconPayloadAlloc = PROLLY_NODE_VALUE_PREFIX + PROLLY_NODE_BUFFER_SLOP;
    }
    pCur->pCachedPayload = pCopy;
    pCur->nCachedPayload = nData;
    pCur->cachedPayloadOwned = BTCACHE_BUFFER;
    return SQLITE_OK;
  }
  if( nData > 0 ){
    if( nData > 0x7fffffff - PROLLY_NODE_BUFFER_SLOP ) return SQLITE_TOOBIG;
    pCopy = sqlite3_malloc(nData + PROLLY_NODE_BUFFER_SLOP);
    if( !pCopy ) return SQLITE_NOMEM;
    memcpy(pCopy, pData, nData);
    memset(pCopy + nData, 0, PROLLY_NODE_BUFFER_SLOP);
  }
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->pCachedPayload = pCopy;
  pCur->nCachedPayload = nData;
  pCur->cachedPayloadOwned = BTCACHE_HEAP;
  return SQLITE_OK;
}

int cacheCursorPayloadZeroTail(BtCursor *pCur, const u8 *pData,
                               int nData, i64 nZeroTail){
  i64 nTotal64 = (i64)nData + nZeroTail;
  int nTotal;
  u8 *pCopy;
  if( nTotal64 > 0x7fffffff - PROLLY_NODE_BUFFER_SLOP ) return SQLITE_TOOBIG;
  nTotal = (int)nTotal64;
  if( nTotal<=0 ) return cacheCursorPayloadCopy(pCur, pData, nData);
  pCopy = sqlite3_malloc(nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pCopy ) return SQLITE_NOMEM;
  if( nData > 0 ){
    memcpy(pCopy, pData, nData);
  }
  memset(pCopy + nData, 0, (size_t)(nTotal - nData) + PROLLY_NODE_BUFFER_SLOP);
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->pCachedPayload = pCopy;
  pCur->nCachedPayload = nTotal;
  pCur->cachedPayloadOwned = BTCACHE_HEAP;
  return SQLITE_OK;
}

int cacheCursorPayloadReconstructed(
  BtCursor *pCur, const u8 *pSortKey, int nSortKey
){
  int nRec = 0;
  int rc = recordFromSortKeyBufferColl(
      pSortKey, nSortKey, pCur->pKeyInfo,
      &pCur->pReconPayload, &pCur->nReconPayloadAlloc, &nRec);
  if( rc!=SQLITE_OK ) return rc;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nRecordBytes, (u64)nRec);
  CLEAR_CACHED_PAYLOAD(pCur);
  pCur->pCachedPayload = pCur->pReconPayload;
  pCur->nCachedPayload = nRec;
  pCur->cachedPayloadOwned = 0;
  return SQLITE_OK;
}

static u32 btreeSerialType(Mem *pMem, u32 *pLen){
  int flags = pMem->flags;
  if( flags & MEM_Null ){ *pLen = 0; return SERIAL_TYPE_NULL; }
  if( flags & MEM_Int ){
    i64 v = pMem->u.i;
    if( v==0 ){ *pLen = 0; return SERIAL_TYPE_ZERO; }
    if( v==1 ){ *pLen = 0; return SERIAL_TYPE_ONE; }
    if( v>=-128 && v<=127 ){ *pLen = 1; return SERIAL_TYPE_INT8; }
    if( v>=-32768 && v<=32767 ){ *pLen = 2; return SERIAL_TYPE_INT16; }
    if( v>=-8388608 && v<=8388607 ){ *pLen = 3; return SERIAL_TYPE_INT24; }
    if( v>=-2147483648LL && v<=2147483647LL ){ *pLen = 4; return SERIAL_TYPE_INT32; }
    if( v>=-140737488355328LL && v<=140737488355327LL ){ *pLen = 6; return SERIAL_TYPE_INT48; }
    *pLen = 8; return SERIAL_TYPE_INT64;
  }
  if( flags & MEM_Real ){ *pLen = 8; return SERIAL_TYPE_FLOAT64; }
  if( flags & MEM_Str ){
    u32 n = (u32)pMem->n;
    *pLen = n;
    return n*2 + SERIAL_TYPE_TEXT_BASE;
  }
  if( flags & MEM_Blob ){
    u32 n = (u32)pMem->n;
    *pLen = n;
    return n*2 + SERIAL_TYPE_BLOB_BASE;
  }
  *pLen = 0; return SERIAL_TYPE_NULL;
}

int serializeUnpackedRecordBuffer(
  UnpackedRecord *pRec, u8 **ppBuf, int *pnAlloc, int *pnOut
){
  int nField = pRec->nField;
  Mem *aMem = pRec->aMem;
  i64 nData = 0;
  u32 aType[MAX_RECORD_FIELDS];
  u32 aLen[MAX_RECORD_FIELDS];
  int i;
  u8 *pOut;
  int nHdr, nTotal;
  i64 nTotal64;

  if( nField > MAX_RECORD_FIELDS ) nField = MAX_RECORD_FIELDS;

  for(i=0; i<nField; i++){
    aType[i] = btreeSerialType(&aMem[i], &aLen[i]);
    nData += aLen[i];
  }

  nHdr = 1;
  for(i=0; i<nField; i++) nHdr += sqlite3VarintLen(aType[i]);
  if( nHdr > MAX_ONEBYTE_HEADER ) nHdr++;

  nTotal64 = (i64)nHdr + nData;
  if( nTotal64 > 0x7fffffff ) return SQLITE_TOOBIG;
  nTotal = (int)nTotal64;
  if( *pnAlloc < nTotal ){
    u8 *pNew = (u8*)sqlite3_realloc(*ppBuf, nTotal);
    if( !pNew ) return SQLITE_NOMEM;
    *ppBuf = pNew;
    *pnAlloc = nTotal;
  }
  pOut = *ppBuf;

  {
    int off = putVarint32(pOut, (u32)nHdr);
    for(i=0; i<nField; i++){
      off += putVarint32(pOut + off, aType[i]);
    }
  }

  {
    u32 off = (u32)nHdr;
    for(i=0; i<nField; i++){
      Mem *p = &aMem[i];
      u32 st = aType[i];
      if( st==SERIAL_TYPE_NULL || st==SERIAL_TYPE_ZERO || st==SERIAL_TYPE_ONE ){
      }else if( st<=SERIAL_TYPE_INT64 ){
        i64 v = p->u.i;
        int nByte = (int)aLen[i];
        int j;
        for(j=nByte-1; j>=0; j--){
          pOut[off+j] = (u8)(v & 0xFF);
          v >>= 8;
        }
        off += nByte;
      }else if( st==SERIAL_TYPE_FLOAT64 ){
        u64 floatBits;
        int j;
        memcpy(&floatBits, &p->u.r, 8);
        for(j=7; j>=0; j--){
          pOut[off+j] = (u8)(floatBits & 0xFF);
          floatBits >>= 8;
        }
        off += 8;
      }else{
        int nByte = (int)aLen[i];
        if( nByte > 0 && p->z ) memcpy(pOut + off, p->z, nByte);
        off += nByte;
      }
    }
  }

  *pnOut = nTotal;
  return SQLITE_OK;
}

int unpackedRecordCanUseIntSortKey(
  BtCursor *pCur,
  UnpackedRecord *pRec,
  int nField
){
  KeyInfo *pKeyInfo = pCur->pKeyInfo;
  int i;
  if( !pKeyInfo || !pRec || nField<=0 || pRec->nField<nField ) return 0;
  if( nField > pKeyInfo->nAllField ) return 0;
  for(i=0; i<nField; i++){
    CollSeq *pColl;
    if( !(pRec->aMem[i].flags & MEM_Int) ) return 0;
    if( pKeyInfo->aSortFlags && (pKeyInfo->aSortFlags[i] & KEYINFO_ORDER_DESC) ){
      return 0;
    }
    pColl = pKeyInfo->aColl[i];
    if( pColl && pColl->zName && sqlite3StrICmp(pColl->zName, "BINARY")!=0 ){
      return 0;
    }
  }
  return 1;
}

static int prollyGetVarint32(const u8 *p, u32 *pVal){
  u32 a = *p;
  if( !(a & 0x80) ){
    *pVal = a;
    return 1;
  }
  {
    u32 v = a & 0x7f;
    int i = 1;
    do {
      a = p[i];
      v = (v << 7) | (a & 0x7f);
      i++;
    } while( (a & 0x80) && i < 9 );
    *pVal = v;
    return i;
  }
}

int sortKeyFromIntRecordLocal(
  BtCursor *pCur,
  const u8 *pRec,
  int nRec,
  int nKeyField,
  u8 *pOut,
  int nOutCap,
  int *pnOut
){
  u32 hdrSize;
  u32 hdrOff;
  u32 dataOff;
  int nField = 0;
  int outPos = 0;

  *pnOut = 0;
  if( !pRec || nRec<=0 ) return SQLITE_NOTFOUND;
  hdrOff = prollyGetVarint32(pRec, &hdrSize);
  if( hdrSize > (u32)nRec ) return SQLITE_CORRUPT;
  dataOff = hdrSize;

  while( hdrOff < hdrSize ){
    u32 serialType;
    u32 fieldLen;
    i64 v;
    int n = 0;
    int rc;
    if( nKeyField>0 && nField>=nKeyField ) break;
    if( pCur->pKeyInfo && nField>=pCur->pKeyInfo->nAllField ){
      return SQLITE_NOTFOUND;
    }
    if( pCur->pKeyInfo
     && pCur->pKeyInfo->aSortFlags
     && (pCur->pKeyInfo->aSortFlags[nField] & KEYINFO_ORDER_DESC) ){
      return SQLITE_NOTFOUND;
    }
    hdrOff += prollyGetVarint32(pRec + hdrOff, &serialType);
    fieldLen = (u32)dlSerialTypeLen(serialType);
    if( fieldLen > (u32)nRec - dataOff ) return SQLITE_CORRUPT;
    if( serialType==8 ){
      v = 0;
    }else if( serialType==9 ){
      v = 1;
    }else if( serialType>=1 && serialType<=6 ){
      u64 uv = (pRec[dataOff] & 0x80) ? (u64)-1 : 0;
      u32 i;
      for(i=0; i<fieldLen; i++){
        uv = (uv << 8) | pRec[dataOff + i];
      }
      v = (i64)uv;
    }else{
      return SQLITE_NOTFOUND;
    }
    if( outPos + 18 > nOutCap ) return SQLITE_NOTFOUND;
    rc = sortKeyFromInt64(v, pOut + outPos, &n);
    if( rc!=SQLITE_OK ) return rc;
    outPos += n;
    dataOff += fieldLen;
    nField++;
  }
  if( nField<=0 || (nKeyField>0 && nField<nKeyField) ){
    return SQLITE_NOTFOUND;
  }
  *pnOut = outPos;
  return SQLITE_OK;
}

int sortKeyFromUnpackedIntRecordBuffer(
  UnpackedRecord *pRec,
  int nField,
  u8 **ppBuf,
  int *pnAlloc,
  int *pnOut
){
  int i;
  int nOut = 0;
  int nAlloc = nField * 18;
  if( *pnAlloc < nAlloc ){
    u8 *pNew = (u8*)sqlite3_realloc64(*ppBuf, (sqlite3_uint64)nAlloc);
    if( !pNew ) return SQLITE_NOMEM;
    *ppBuf = pNew;
    *pnAlloc = nAlloc;
  }
  for(i=0; i<nField; i++){
    i64 v = pRec->aMem[i].u.i;
    int n = 0;
    if( sortKeyInt64FitsExact(v) ){
      sortKeyWriteExactInt64(v, *ppBuf + nOut);
      nOut += 9;
    }else{
      int rc = sortKeyFromInt64(v, *ppBuf + nOut, &n);
      if( rc!=SQLITE_OK ) return rc;
      nOut += n;
    }
  }
  *pnOut = nOut;
  return SQLITE_OK;
}

/* Borrowed catalog/schema name, or NULL. Never allocates. */
static const char *tableNumberNameIn(
  Btree *pBtree, Schema *pSchema, Pgno iTable
){
  HashElem *k;
  int i;
  if( pSchema ){
    for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
      Table *pTab = (Table*)sqliteHashData(k);
      if( pTab && pTab->tnum>0 && pTab->tnum==(Pgno)iTable ){
        return pTab->zName;
      }
    }
  }
  if( pBtree && pBtree->cat.a ){
    for(i=0; i<pBtree->cat.n; i++){
      if( pBtree->cat.a[i].iTable==iTable && pBtree->cat.a[i].zName ){
        return pBtree->cat.a[i].zName;
      }
    }
  }
  return 0;
}

const char *findTableNumberName(sqlite3 *db, Pgno iTable){
  if( !db || db->nDb<=0 ) return 0;
  return tableNumberNameIn(db->aDb[0].pBt, db->aDb[0].pSchema, iTable);
}

/* Table numbers are per database: an attached database's number must not
** be looked up in main. */
static const char *btreeTableNumberName(Btree *pBtree, Pgno iTable){
  sqlite3 *db = pBtree->db;
  int i;
  for(i=0; i<db->nDb; i++){
    if( db->aDb[i].pBt==pBtree ){
      return tableNumberNameIn(pBtree, db->aDb[i].pSchema, iTable);
    }
  }
  return tableNumberNameIn(pBtree, 0, iTable);
}

int tableEntryIsTableRoot(Btree *pBtree, struct TableEntry *pTE, int *pRc){
  if( !pTE || pTE->iTable<=1 ) return 0;
  if( pTE->tableRootKnown ) return pTE->isTableRoot ? 1 : 0;
  if( !pTE->zName && pBtree && pBtree->db ){
    const char *z = btreeTableNumberName(pBtree, pTE->iTable);
    if( z ){
      pTE->zName = sqlite3_mprintf("%s", z);
      if( !pTE->zName ){
        /* Uncached so a post-OOM retry can classify. */
        if( pRc ) *pRc = SQLITE_NOMEM;
        return 0;
      }
    }
  }
  pTE->isTableRoot = pTE->zName!=0;
  pTE->tableRootKnown = 1;
  return pTE->isTableRoot ? 1 : 0;
}

/* The table whose row record this cursor writes, or NULL for an index. */
static Table *cursorRowTable(BtCursor *pCur){
  sqlite3 *db;
  Schema *pBtreeSchema;
  int i;

  if( !pCur || !pCur->pBtree || pCur->pgnoRoot<=1 ) return 0;
  pBtreeSchema = (Schema*)pCur->pBtree->pSchema;
  if( pCur->cachedTabValid
   && pBtreeSchema
   && pCur->pCachedSchema==pBtreeSchema
   && pCur->cachedSchemaCookie==pBtreeSchema->schema_cookie
   && pCur->cachedSchemaGen==pBtreeSchema->iGeneration ){
    return pCur->pCachedTab;
  }
  db = pCur->pBtree->db;
  if( !db ) return 0;
  for(i=0; i<db->nDb; i++){
    Schema *pSchema;
    HashElem *k;
    if( db->aDb[i].pBt!=pCur->pBtree ) continue;
    pSchema = db->aDb[i].pSchema;
    if( !pSchema ) return 0;
    for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
      Table *pTab = (Table*)sqliteHashData(k);
      if( pTab && IsOrdinaryTable(pTab) && pTab->tnum==pCur->pgnoRoot ){
        if( pSchema==pBtreeSchema && !db->init.busy ){
          pCur->pCachedTab = pTab;
          pCur->pCachedSchema = pSchema;
          pCur->cachedSchemaCookie = pSchema->schema_cookie;
          pCur->cachedSchemaGen = pSchema->iGeneration;
          pCur->cachedTabValid = 1;
        }
        return pTab;
      }
    }
    return 0;
  }
  return 0;
}

/* Absent record fields read as NULL when the column has no other default.
** A DEFAULT NULL clause is stored as a span whose child is TK_NULL. */
static int columnAbsentIsNull(Table *pTab, Column *pCol){
  Expr *pExpr;
  if( pCol->colFlags & (COLFLAG_PRIMKEY|COLFLAG_GENERATED) ) return 0;
  if( pCol->iDflt==0 ) return 1;
  pExpr = sqlite3ColumnExpr(pTab, pCol);
  while( pExpr && pExpr->op==TK_SPAN ) pExpr = pExpr->pLeft;
  return pExpr && pExpr->op==TK_NULL;
}

static int recordFieldColumn(
  Table *pTab,
  int bIntKey,
  int iField,
  Column **ppCol
){
  Index *pPk;
  int iCol;

  *ppCol = 0;
  if( bIntKey ){
    if( iField<0 || iField>=pTab->nNVCol ) return 0;
    iCol = sqlite3StorageColumnToTable(pTab, (i16)iField);
  }else{
    pPk = sqlite3PrimaryKeyIndex(pTab);
    if( !pPk || iField<0 || iField>=pPk->nColumn ) return 0;
    iCol = pPk->aiColumn[iField];
  }
  if( iCol<0 || iCol>=pTab->nCol ) return 0;
  *ppCol = &pTab->aCol[iCol];
  return 1;
}

typedef struct ProllyAbsentNullCtx ProllyAbsentNullCtx;
struct ProllyAbsentNullCtx {
  Table *pTab;
  int bIntKey;
};

static int prollyTableFieldAbsentIsNull(void *pCtx, int iField){
  ProllyAbsentNullCtx *p = (ProllyAbsentNullCtx*)pCtx;
  Column *pCol = 0;
  if( !p || !p->pTab ) return 0;
  if( !recordFieldColumn(p->pTab, p->bIntKey, iField, &pCol) ) return 0;
  return columnAbsentIsNull(p->pTab, pCol);
}

static int rebuildTrimmedRecord(
  const u8 *pIn,
  int hdrBytes,
  int oldHdrSize,
  int nNewType,
  int nBody,
  u8 **ppOut,
  int *pnOut
){
  int nNewHdr = nNewType;
  u8 *pOut;
  if( nNewHdr<=126 ){
    nNewHdr += 1;
  }else{
    int nVarint = sqlite3VarintLen(nNewHdr);
    nNewHdr += nVarint;
    if( nVarint<sqlite3VarintLen(nNewHdr) ) nNewHdr++;
  }
  pOut = sqlite3_malloc(nNewHdr + nBody);
  if( !pOut ) return SQLITE_NOMEM;
  if( sqlite3PutVarint(pOut, (u64)nNewHdr)!=nNewHdr-nNewType ){
    sqlite3_free(pOut);
    return SQLITE_OK;
  }
  memcpy(pOut + (nNewHdr-nNewType), pIn+hdrBytes, (size_t)nNewType);
  if( nBody>0 ) memcpy(pOut+nNewHdr, pIn+oldHdrSize, (size_t)nBody);
  *ppOut = pOut;
  *pnOut = nNewHdr + nBody;
  return SQLITE_OK;
}

/* Fast rejection for records whose final serial type cannot be 0 (NULL).
** Any valid SQLite varint encoding 0 ends in byte 0x00, so a non-zero last
** byte of a 1-byte-sized header guarantees no trailing NULL to trim. */
static SQLITE_INLINE int recordMayEndInNull(const u8 *pIn, int nIn){
  if( pIn && nIn>=2 && pIn[0]<0x80 && pIn[0]>=2 && pIn[0]<=nIn
   && pIn[pIn[0]-1]!=0 ){
    return 0;
  }
  return 1;
}

/* Drop trailing NULLs that an absent field would already read as NULL.
** *ppOut is a new buffer when the record shrinks, otherwise left alone.
** The caller frees it. A record that does not parse is returned unchanged. */
static int trimTrailingAbsentNulls(
  Table *pTab,
  int bIntKey,
  const u8 *pIn,
  int nIn,
  u8 **ppOut,
  int *pnOut
){
  DoltliteRecordInfo ri;
  u64 hdrSize;
  int nKeep, drop, hdrBytes, nType, nBody, i, rc;

  *pnOut = 0;
  if( !pTab || !pIn || nIn<=0 || !ppOut ) return SQLITE_OK;
  if( !recordMayEndInNull(pIn, nIn) ) return SQLITE_OK;
  doltliteRecordInfoInit(&ri);
  if( doltliteParseRecordStrict(pIn, nIn, &ri)!=SQLITE_OK ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  nKeep = ri.nField;
  while( nKeep>1 ){
    Column *pCol = 0;
    if( !recordFieldColumn(pTab, bIntKey, nKeep-1, &pCol) ) break;
    if( !columnAbsentIsNull(pTab, pCol) ) break;
    if( ri.aType[nKeep-1]!=0 ) break;
    nKeep--;
  }
  if( nKeep==ri.nField ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  drop = ri.nField - nKeep;
  hdrBytes = dlReadVarint(pIn, pIn+nIn, &hdrSize);
  if( hdrBytes<=0 || hdrSize<(u64)hdrBytes || hdrSize>(u64)nIn ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  nType = (int)hdrSize - hdrBytes;
  if( drop>nType ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  for(i=0; i<drop; i++){
    if( pIn[(int)hdrSize-1-i]!=0 ){
      doltliteRecordInfoClear(&ri);
      return SQLITE_OK;
    }
  }
  nBody = ri.aOffset[nKeep] - (int)hdrSize;
  if( nBody<0 || (int)hdrSize+nBody>nIn ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  rc = rebuildTrimmedRecord(pIn, hdrBytes, (int)hdrSize,
                            nType - drop, nBody, ppOut, pnOut);
  doltliteRecordInfoClear(&ri);
  return rc;
}

/* Rewrite a row value built outside the insert path into the form an insert
** of the same row stores. *pnRec is 0 for a row that is stored with no
** record; *ppRec stays owned by the caller either way. */
int doltliteCanonicalRowValue(
  Table *pTab, int bIntKey, u8 **ppRec, int *pnRec
){
  u8 *pCanon = 0;
  int nCanon = 0;
  Index *pPk;
  DoltliteRecordInfo ri;
  int i, rc;

  if( !pTab || !*ppRec || *pnRec<=0 ) return SQLITE_OK;
  if( !bIntKey && HasRowid(pTab) ) return SQLITE_OK;
  rc = trimTrailingAbsentNulls(pTab, bIntKey, *ppRec, *pnRec, &pCanon, &nCanon);
  if( rc!=SQLITE_OK ) return rc;
  if( pCanon ){
    sqlite3_free(*ppRec);
    *ppRec = pCanon;
    *pnRec = nCanon;
  }
  if( bIntKey ) return SQLITE_OK;
  pPk = sqlite3PrimaryKeyIndex(pTab);
  if( !pPk ) return SQLITE_OK;
  for(i=0; i<pPk->nColumn; i++){
    if( collationNameIsLossy(pPk->azColl[i]) ){
      return SQLITE_OK;
    }
  }
  if( sortKeyRecordNeedsPayload(*ppRec, *pnRec, pPk->nKeyCol) ){
    return SQLITE_OK;
  }
  doltliteRecordInfoInit(&ri);
  if( doltliteParseRecordStrict(*ppRec, *pnRec, &ri)==SQLITE_OK
   && ri.nField<=pPk->nKeyCol ){
    *pnRec = 0;
  }
  doltliteRecordInfoClear(&ri);
  return SQLITE_OK;
}

/* The same trim for a record whose last value ends in a symbolic run of
** zeros. Its length does not match its header until the zeros are added,
** so only the header is read: a trailing NULL has no body bytes, and the
** body carries over as it is. */
static int trimTrailingAbsentNullsZeroTail(
  Table *pTab,
  const u8 *pIn,
  int nIn,
  u8 **ppOut,
  int *pnOut
){
  u64 hdrSize, st;
  int hdrBytes, i, iEnd, nField = 0, nKeep;

  *pnOut = 0;
  if( !pTab || !pIn || nIn<=0 || !ppOut ) return SQLITE_OK;
  hdrBytes = sqlite3GetVarint(pIn, &hdrSize);
  if( hdrSize<(u64)hdrBytes || hdrSize>(u64)nIn ) return SQLITE_OK;
  for(i=hdrBytes; i<(int)hdrSize; nField++){
    i += sqlite3GetVarint(pIn+i, &st);
  }
  if( i!=(int)hdrSize ) return SQLITE_OK;
  nKeep = nField;
  iEnd = (int)hdrSize;
  while( nKeep>1 && pIn[iEnd-1]==0
      && (iEnd-1==hdrBytes || (pIn[iEnd-2] & 0x80)==0) ){
    Column *pCol = 0;
    if( !recordFieldColumn(pTab, 1, nKeep-1, &pCol) ) break;
    if( !columnAbsentIsNull(pTab, pCol) ) break;
    nKeep--;
    iEnd--;
  }
  if( nKeep==nField ) return SQLITE_OK;
  return rebuildTrimmedRecord(pIn, hdrBytes, (int)hdrSize,
                              iEnd - hdrBytes, nIn - (int)hdrSize,
                              ppOut, pnOut);
}

static int preserveCanonicalRowBytes(
  BtCursor *pCur,
  const u8 *pKey, int nKey, i64 iKey,
  int bSameKey,
  int nSchemaField,
  Table *pTab,
  ProllyAbsentNullCtx *pAbsentCtx,
  int bCanonApplied,
  int baseCheckMode,
  int *pbKeyOnly,
  const u8 **ppData, int *pnData,
  u8 **ppKeep
){
  int rc = SQLITE_OK;
  int bReusedCurrent = 0;

  if( bSameKey ){
    const u8 *pOld;
    int nOld;
    int equal = 0;
    rc = getCursorPayload(pCur, &pOld, &nOld);
    if( rc!=SQLITE_OK ) return rc;
    rc = prollyValuesInterchangeable(
        pOld, nOld, *ppData, *pnData, nSchemaField,
        pTab ? prollyTableFieldAbsentIsNull : 0,
        pAbsentCtx, &equal);
    if( rc!=SQLITE_OK ) return rc;
    if( equal && pbKeyOnly && *pbKeyOnly ){
      /* The payload of a row stored with no record is rebuilt from its
      ** key. Keep it only if those bytes are really in storage. */
      int nRaw = 0;
      if( pCur->mmActive
       && (pCur->mergeSrc==MERGE_SRC_MUT
           || pCur->mergeSrc==MERGE_SRC_BOTH) ){
        ProllyMutMapEntry *pEntry;
        rc = currentMutMapEntry(pCur, &pEntry);
        if( rc!=SQLITE_OK ) return rc;
        nRaw = pEntry->nVal;
      }else if( prollyCursorIsValid(&pCur->pCur) ){
        const u8 *pRaw;
        prollyCursorValue(&pCur->pCur, &pRaw, &nRaw);
      }
      if( nRaw<=0 ) equal = 0;
    }
    if( equal ){
      *ppData = pOld;
      *pnData = nOld;
      if( pbKeyOnly ) *pbKeyOnly = 0;
      bReusedCurrent = 1;
    }
  }
  if( !bReusedCurrent
   && !(bSameKey && (!pCur->mmActive || pCur->mergeSrc==MERGE_SRC_TREE)) ){
    int nKeep = 0;
    rc = prollyBaseBytesOverPendingDelete(
        pCur, pKey, nKey, iKey,
        *ppData, *pnData, nSchemaField,
        bCanonApplied, baseCheckMode,
        pTab ? prollyTableFieldAbsentIsNull : 0,
        pAbsentCtx, ppKeep, &nKeep);
    if( rc!=SQLITE_OK ) return rc;
    if( *ppKeep ){
      *ppData = *ppKeep;
      *pnData = nKeep;
      if( pbKeyOnly ) *pbKeyOnly = 0;
    }
  }
  return SQLITE_OK;
}

int btreeCanonicalizeIntKeyInsert(
  BtCursor *pCur,
  i64 iKey,
  int nZero,
  int flags,
  int sameKey,
  const u8 **ppData,
  int *pnData,
  u8 **ppKeep,
  u8 **ppCanon
){
  int rc = SQLITE_OK;
  int nSchemaField = 0;
  int nCanon = 0;
  int bMayEndNull = (nZero>0) || recordMayEndInNull(*ppData, *pnData);
  int bNeedPreserve = (nZero==0 && !(flags & BTREE_REWRITE)
      && (sameKey
          || (bMayEndNull && pCur->pMutMap && pCur->pMutMap->bHasDelete
              && !prollyHashIsEmpty(&pCur->pCur.root))));
  Table *pTab;
  ProllyAbsentNullCtx absentCtx = {0, 1};

  if( !bMayEndNull && !bNeedPreserve ) return SQLITE_OK;
  pTab = cursorRowTable(pCur);
  absentCtx.pTab = pTab;
  if( pTab ){
    nSchemaField = pTab->nNVCol;
    if( nZero>0 ){
      rc = trimTrailingAbsentNullsZeroTail(pTab, *ppData, *pnData, ppCanon, &nCanon);
    }else if( bMayEndNull ){
      rc = trimTrailingAbsentNulls(pTab, 1, *ppData, *pnData, ppCanon, &nCanon);
    }
    if( rc!=SQLITE_OK ) return rc;
    if( *ppCanon ){
      *ppData = *ppCanon;
      *pnData = nCanon;
    }
  }
  if( bNeedPreserve ){
    rc = preserveCanonicalRowBytes(
        pCur, 0, 0, iKey, sameKey, nSchemaField,
        pTab, &absentCtx, ppCanon && *ppCanon, 0, 0,
        ppData, pnData, ppKeep);
  }
  return rc;
}

int btreeCanonicalizeBlobKeyInsert(
  BtCursor *pCur,
  const u8 *pSortKey,
  int nSortKey,
  int sameKey,
  int isIndex,
  int nKeyField,
  int flags,
  int seekResult,
  int *pStorePayload,
  int *pbKeyOnly,
  const u8 **ppStoredPayload,
  int *pnStoredPayload,
  u8 **ppKeep,
  u8 **ppCanon
){
  int rc = SQLITE_OK;
  int nSchemaField = 0;
  Table *pTab = 0;
  ProllyAbsentNullCtx absentCtx = {0, 0};

  if( *pStorePayload && !isIndex && cursorCanonicalRowWrite(pCur) ){
    Index *pPk;
    int nCanon = 0;
    pTab = cursorRowTable(pCur);
    absentCtx.pTab = pTab;
    if( pTab && (pPk = sqlite3PrimaryKeyIndex(pTab))!=0 ){
      nSchemaField = pPk->nColumn;
      rc = trimTrailingAbsentNulls(pTab, 0, *ppStoredPayload, *pnStoredPayload,
                                   ppCanon, &nCanon);
      if( rc!=SQLITE_OK ) return rc;
      if( *ppCanon ){
        *ppStoredPayload = *ppCanon;
        *pnStoredPayload = nCanon;
      }
      /* With every other column absent the row is its key, and is
      ** stored as a key-covering row is: with no record. Otherwise a
      ** row written before the table gained a column and one written
      ** after it would differ in bytes while equal in value. */
      if( *pbKeyOnly ){
        const u8 *pRec = *ppStoredPayload;
        int nRec = *pnStoredPayload;
        if( pRec && nRec>=2 && pRec[0]>=2 && pRec[0]<0x80 && pRec[0]<=nRec ){
          int i, nHdr = pRec[0], nFld = 0;
          for(i=1; i<nHdr; i++){
            if( (pRec[i] & 0x80)==0 && ++nFld>nKeyField ){
              *pbKeyOnly = 0;
              break;
            }
          }
        }
        if( *pbKeyOnly ){
          DoltliteRecordInfo ri;
          doltliteRecordInfoInit(&ri);
          *pbKeyOnly = doltliteParseRecordStrict(pRec, nRec, &ri)==SQLITE_OK
                    && ri.nField<=nKeyField;
          doltliteRecordInfoClear(&ri);
        }
      }
    }else{
      *pbKeyOnly = 0;
    }
  }else{
    *pbKeyOnly = 0;
  }

  if( *pStorePayload && !(flags & BTREE_REWRITE)
   && cursorCanonicalRowWrite(pCur) ){
    int baseCheckMode = *pbKeyOnly ? 2 : (seekResult==0);
    if( sameKey
     || ((baseCheckMode || (pCur->pMutMap && pCur->pMutMap->bHasDelete))
         && pCur->pMutMap && !prollyHashIsEmpty(&pCur->pCur.root)) ){
      /* A REPLACE over a clustered key overwrites without deleting; the
      ** seek that found the conflict leaves seekResult 0. */
      rc = preserveCanonicalRowBytes(
          pCur, pSortKey, nSortKey, 0, sameKey, nSchemaField,
          pTab, &absentCtx, ppCanon && *ppCanon,
          baseCheckMode, pbKeyOnly,
          ppStoredPayload, pnStoredPayload, ppKeep);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  if( *pbKeyOnly ){
    *pStorePayload = 0;
    *pnStoredPayload = 0;
  }
  return SQLITE_OK;
}

int doltliteMaterializeDefaultColumn(
  sqlite3 *db,
  const char *zDb,
  const char *zTable,
  const char *zColumn
){
  int iDb = sqlite3FindDbName(db, zDb);
  Table *pTab = sqlite3FindTable(db, zTable, zDb);
  Column *pCol;
  Btree *pBtree;
  BtShared *pBt;
  struct TableEntry *pTE;
  sqlite3_value *pDefault = 0;
  ProllyCursor cur;
  ProllyChunker chunker;
  DoltliteRecordInfo ri;
  UnpackedRecord record = {0};
  u8 *pDefaultRecord = 0;
  u8 *pOut = 0;
  int nAlloc = 0;
  int nDefaultAlloc = 0;
  int nDefaultRecord, nDefaultHdr, nDefault;
  int rc, res;

  if( iDb<0 || !pTab || !IsOrdinaryTable(pTab) || !HasRowid(pTab)
   || pTab->iPKey<0 || pTab->pCheck || pTab->u.tab.pFKey
   || (pTab->tabFlags & (TF_HasGenerated | TF_Strict)) ){
    return SQLITE_NOTFOUND;
  }
#ifndef SQLITE_OMIT_PROGRESS_CALLBACK
  if( db->xProgress ) return SQLITE_NOTFOUND;
#endif
  pCol = &pTab->aCol[pTab->nCol-1];
  if( sqlite3StrICmp(pCol->zCnName, zColumn)!=0 ) return SQLITE_NOTFOUND;
  pBtree = db->aDb[iDb].pBt;
  if( !pBtree || pBtree->pOrigBtree || pBtree->inTrans!=TRANS_WRITE ){
    return SQLITE_NOTFOUND;
  }
  pBt = pBtree->pBt;
  pTE = findTable(pBtree, pTab->tnum);
  if( !pTE || !(pTE->flags & PROLLY_NODE_INTKEY) ) return SQLITE_NOTFOUND;
  rc = sqlite3ValueFromExpr(db, sqlite3ColumnExpr(pTab, pCol), ENC(db),
                           pCol->affinity, &pDefault);
  if( rc!=SQLITE_OK ) return rc;
  if( !pDefault || (pDefault->flags & MEM_Null) ){
    sqlite3ValueFree(pDefault);
    return SQLITE_NOTFOUND;
  }
  record.nField = 1;
  record.aMem = pDefault;
  rc = serializeUnpackedRecordBuffer(&record, &pDefaultRecord,
                                      &nDefaultAlloc, &nDefaultRecord);
  sqlite3ValueFree(pDefault);
  if( rc!=SQLITE_OK ) goto default_cleanup;
  nDefaultHdr = pDefaultRecord[0];
  nDefault = nDefaultRecord-nDefaultHdr;

  rc = syncBtreeSavepoints(pBtree);
  if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(pBtree);
  if( rc==SQLITE_OK ) rc = saveAllCursors(pBtree, pBt, pTab->tnum, 0);
  if( rc==SQLITE_OK ) rc = flushPendingForTable(pBtree, pBt, pTE, 0);
  if( rc!=SQLITE_OK ) goto default_cleanup;
  rc = prollyChunkerInitWithCache(&chunker, pBt->pStore, &pBt->cache,
                                  pTE->flags);
  if( rc!=SQLITE_OK ) goto default_cleanup;
  doltliteRecordInfoInit(&ri);
  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, &pTE->root, pTE->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pVal, *pKey;
    int nVal, nKey, nHdrVarint, nHdr, nNewHdr, nNewVarint, nOut, i;
    u64 hdr;
    if( AtomicLoad(&db->u1.isInterrupted) ){
      rc = SQLITE_INTERRUPT;
      break;
    }
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = doltliteParseRecordStrict(pVal, nVal, &ri);
    if( rc!=SQLITE_OK ) break;
    /* Short records need their earlier defaults materialized by the VDBE. */
    if( ri.nField!=pTab->nCol-1 ){
      rc = SQLITE_NOTFOUND;
      break;
    }
    for(i=0; i<ri.nField; i++){
      if( i!=pTab->iPKey && pTab->aCol[i].notNull && ri.aType[i]==0 ){
        rc = SQLITE_NOTFOUND;
        break;
      }
    }
    if( rc!=SQLITE_OK ) break;
    nHdrVarint = dlReadVarint(pVal, pVal+nVal, &hdr);
    nHdr = (int)hdr;
    nNewHdr = nHdr-nHdrVarint+nDefaultHdr-1;
    nNewVarint = sqlite3VarintLen(nNewHdr);
    nNewHdr += nNewVarint;
    if( sqlite3VarintLen(nNewHdr)>nNewVarint ) nNewHdr++;
    if( (i64)nVal+nNewHdr-nHdr+nDefault>db->aLimit[SQLITE_LIMIT_LENGTH] ){
      rc = SQLITE_TOOBIG;
      break;
    }
    nOut = nVal+nNewHdr-nHdr+nDefault;
    if( nAlloc<nOut ){
      u8 *pNew = sqlite3_realloc64(pOut, (sqlite3_uint64)nOut);
      if( !pNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      pOut = pNew;
      nAlloc = nOut;
    }
    nNewVarint = sqlite3PutVarint(pOut, nNewHdr);
    memcpy(pOut+nNewVarint, pVal+nHdrVarint, nHdr-nHdrVarint);
    memcpy(pOut+nNewHdr-nDefaultHdr+1, pDefaultRecord+1, nDefaultHdr-1);
    memcpy(pOut+nNewHdr, pVal+nHdr, nVal-nHdr);
    memcpy(pOut+nOut-nDefault, pDefaultRecord+nDefaultHdr, nDefault);
    prollyCursorKey(&cur, &pKey, &nKey);
    rc = prollyChunkerAdd(&chunker, pKey, nKey, pOut, nOut);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&chunker);
  if( rc==SQLITE_OK ){
    prollyInvalidateIncrblobCursors(pBt, pTab->tnum, 0, 1);
    prollyChunkerGetRoot(&chunker, &pTE->root);
  }
  prollyCursorClose(&cur);
  prollyChunkerFree(&chunker);
  doltliteRecordInfoClear(&ri);
default_cleanup:
  sqlite3_free(pDefaultRecord);
  sqlite3_free(pOut);
  return rc;
}

/* Forward-declared: doltlite_internal.h redefines TableEntry incompatibly. */
extern int doltliteIndexAccumRowDelta(
  sqlite3 *db,
  Index *pIdx,
  ProllyMutMap *pMap,
  int iPKey, i64 intKey,
  const u8 *pOldVal, int nOldVal,
  const u8 *pNewVal, int nNewVal
);
extern int doltliteIndexFlushDelta(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *cache,
  ProllyHash *pIdxRoot,
  u8 idxFlags,
  Index *pIdx,
  ProllyMutMap *pMap,
  int checkUnique
);

typedef struct RawRowIndex RawRowIndex;
struct RawRowIndex {
  Index *pIdx;
  struct TableEntry *pTE;
  ProllyHash workRoot;
  ProllyMutMap mm;
};

/* Allocated copy of the tree value at pKey/intKey, or NULL if absent. */
static int readRowValue(
  BtShared *pBt,
  const ProllyHash *pRoot, u8 flags,
  const u8 *pKey, int nKey, i64 intKey,
  u8 **ppOld, int *pnOld, int *pbFound
){
  ProllyCursor cur;
  int rc;
  int res = 0;
  *ppOld = 0;
  *pnOld = 0;
  if( pbFound ) *pbFound = 0;
  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, pRoot, flags);
  if( flags & PROLLY_NODE_INTKEY ){
    rc = prollyCursorSeekInt(&cur, intKey, &res);
  }else{
    rc = prollyCursorSeekBlob(&cur, pKey, nKey, &res);
  }
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    if( pbFound ) *pbFound = 1;
    prollyCursorValue(&cur, &pVal, &nVal);
    if( nVal>0 ){
      *ppOld = sqlite3_malloc(nVal);
      if( !*ppOld ){
        prollyCursorClose(&cur);
        return SQLITE_NOMEM;
      }
      memcpy(*ppOld, pVal, nVal);
      *pnOld = nVal;
    }
  }
  prollyCursorClose(&cur);
  return rc;
}

static int rawRowsFlush(
  sqlite3 *db,
  BtShared *pBt,
  ProllyHash *pTableRoot, u8 tableFlags,
  ProllyMutMap *pRows,
  RawRowIndex *aIdx, int nIdx,
  int checkUnique, Index **ppUniqueViolation
){
  int rc = SQLITE_OK;
  int i;
  if( !prollyMutMapIsEmpty(pRows) ){
    rc = prollyMutateTableRoot(pBt, pTableRoot, tableFlags, pRows, pTableRoot);
    prollyMutMapClear(pRows);
  }
  for(i=0; i<nIdx && rc==SQLITE_OK; i++){
    rc = doltliteIndexFlushDelta(db, pBt->pStore, &pBt->cache,
        &aIdx[i].workRoot, aIdx[i].pTE->flags, aIdx[i].pIdx,
        &aIdx[i].mm, checkUnique);
    if( rc==SQLITE_CONSTRAINT_UNIQUE && ppUniqueViolation ){
      *ppUniqueViolation = aIdx[i].pIdx;
    }
    prollyMutMapClear(&aIdx[i].mm);
  }
  return rc;
}

/* Old values are read from the tree, so a key seen twice is flushed before
** its second edit; the index entries otherwise come from a stale row. */
int doltliteApplyRawRowMutations(
  sqlite3 *db,
  const char *zTable,
  const DoltliteRawRow *aRow, int nRow,
  int checkUnique, Index **ppUniqueViolation
){
  Btree *pBtree;
  BtShared *pBt;
  struct TableEntry *pTE = 0;
  ProllyHash tableRoot;
  ProllyMutMap mm;
  RawRowIndex *aIdx = 0;
  int nIdx = 0;
  int nIdxInit = 0;
  Table *pTab = 0;
  Index *pIdx;
  int rc;
  int i, r;

  if( ppUniqueViolation ) *ppUniqueViolation = 0;
  if( !db || !zTable ) return SQLITE_MISUSE;
  if( db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  pBt = pBtree->pBt;
  if( !pBt ) return SQLITE_ERROR;
  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = syncBtreeSavepoints(pBtree);
  if( rc==SQLITE_OK ) rc = ensureStatementSavepointsCaptured(pBtree);
  if( rc!=SQLITE_OK ) return rc;

  pTab = sqlite3FindTable(db, zTable, "main");
  if( pTab && pTab->tnum>1 ){
    pTE = findTable(pBtree, pTab->tnum);
  }
  if( !pTE && !pTab && !DbHasProperty(db, 0, DB_SchemaLoaded) ){
    for(i=0; i<pBtree->cat.n; i++){
      if( pBtree->cat.a[i].zName
       && sqlite3_stricmp(pBtree->cat.a[i].zName, zTable)==0 ){
        pTE = &pBtree->cat.a[i];
        break;
      }
    }
  }
  if( !pTE ) return SQLITE_NOTFOUND;

  rc = saveAllCursors(pBtree, pBt, pTE->iTable, 0);
  if( rc==SQLITE_OK ) rc = flushPendingForTable(pBtree, pBt, pTE, 0);
  if( rc!=SQLITE_OK ) return rc;

  for(pIdx=pTab ? pTab->pIndex : 0; pIdx; pIdx=pIdx->pNext) nIdx++;
  if( nIdx>0 ){
    aIdx = sqlite3_malloc64(sizeof(RawRowIndex)*(u64)nIdx);
    if( !aIdx ) return SQLITE_NOMEM;
    nIdx = 0;
  }
  for(pIdx=pTab ? pTab->pIndex : 0; pIdx && rc==SQLITE_OK; pIdx=pIdx->pNext){
    struct TableEntry *pIdxTE;
    /* WITHOUT ROWID PK is a pseudo-index on the table root; skip. */
    if( pIdx->idxType==SQLITE_IDXTYPE_PRIMARYKEY && !HasRowid(pTab) ) continue;
    pIdxTE = findTable(pBtree, (Pgno)pIdx->tnum);
    if( !pIdxTE ) continue;
    rc = saveAllCursors(pBtree, pBt, pIdxTE->iTable, 0);
    if( rc==SQLITE_OK ) rc = flushPendingForTable(pBtree, pBt, pIdxTE, 0);
    if( rc==SQLITE_OK ) rc = prollyMutMapInit(&aIdx[nIdx].mm, 0);
    if( rc==SQLITE_OK ){
      aIdx[nIdx].pIdx = pIdx;
      aIdx[nIdx].pTE = pIdxTE;
      memcpy(&aIdx[nIdx].workRoot, &pIdxTE->root, sizeof(ProllyHash));
      nIdx++;
      nIdxInit = nIdx;
    }
  }
  if( rc==SQLITE_OK ){
    rc = prollyMutMapInit(&mm, (pTE->flags & PROLLY_NODE_INTKEY) ? 1 : 0);
  }
  if( rc!=SQLITE_OK ){
    for(i=0; i<nIdxInit; i++) prollyMutMapFree(&aIdx[i].mm);
    sqlite3_free(aIdx);
    return rc;
  }

  memcpy(&tableRoot, &pTE->root, sizeof(ProllyHash));

  for(r=0; r<nRow && rc==SQLITE_OK; r++){
    const DoltliteRawRow *p = &aRow[r];
    ProllyMutMapEntry *pSeen = 0;
    u8 *pOldVal = 0;
    int nOldVal = 0;
    int oldFound = 0;
    u8 *pIdxNew = 0;
    int nIdxNew = 0;

    rc = prollyMutMapFindRc(&mm, p->pKey, p->nKey, p->intKey, &pSeen);
    if( rc==SQLITE_OK && pSeen ){
      rc = rawRowsFlush(db, pBt, &tableRoot, pTE->flags, &mm, aIdx, nIdx,
                        checkUnique, ppUniqueViolation);
    }
    if( rc==SQLITE_OK && nIdx>0 ){
      rc = readRowValue(pBt, &tableRoot, pTE->flags, p->pKey, p->nKey, p->intKey,
                        &pOldVal, &nOldVal, &oldFound);
    }
    if( rc==SQLITE_OK ){
      if( p->pVal ){
        rc = prollyMutMapInsert(&mm, p->pKey, p->nKey, p->intKey,
                                p->pVal, p->nVal);
      }else{
        rc = prollyMutMapDelete(&mm, p->pKey, p->nKey, p->intKey);
      }
    }
    /* Secondary indexes: KeyInfo path so NOCASE/RTRIM match VDBE encoding.
    ** An empty clustered value still carries the key columns. */
    if( rc==SQLITE_OK && nIdx>0 && oldFound && nOldVal<=0 ){
      rc = doltliteRecordFromClusteredKey(db, zTable, p->pKey, p->nKey,
                                          &pOldVal, &nOldVal);
    }
    if( rc==SQLITE_OK && nIdx>0 && p->pVal && p->nVal<=0 ){
      rc = doltliteRecordFromClusteredKey(db, zTable, p->pKey, p->nKey,
                                          &pIdxNew, &nIdxNew);
    }
    for(i=0; i<nIdx && rc==SQLITE_OK; i++){
      rc = doltliteIndexAccumRowDelta(db, aIdx[i].pIdx, &aIdx[i].mm,
          pTab->iPKey, p->intKey, pOldVal, nOldVal,
          pIdxNew ? pIdxNew : p->pVal, pIdxNew ? nIdxNew : p->nVal);
    }
    sqlite3_free(pIdxNew);
    sqlite3_free(pOldVal);
  }
  if( rc==SQLITE_OK ){
    rc = rawRowsFlush(db, pBt, &tableRoot, pTE->flags, &mm, aIdx, nIdx,
                      checkUnique, ppUniqueViolation);
  }
  if( rc==SQLITE_OK && nRow>0 ){
    prollyInvalidateIncrblobCursors(pBt, pTE->iTable, 0, 1);
    memcpy(&pTE->root, &tableRoot, sizeof(ProllyHash));
    for(i=0; i<nIdx; i++){
      memcpy(&aIdx[i].pTE->root, &aIdx[i].workRoot, sizeof(ProllyHash));
    }
    pBtree->bTxnWrote = 1;
    doltliteBtreeDropOrderMemos(pBtree);
  }
  prollyMutMapFree(&mm);
  for(i=0; i<nIdx; i++) prollyMutMapFree(&aIdx[i].mm);
  sqlite3_free(aIdx);
  return rc;
}

int doltliteEnsureWriteTxnAndSavepoints(sqlite3 *db){
  Btree *pBtree;
  int rc = SQLITE_OK;
  int target;

  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  if( pBtree->bCommandTxn ) pBtree->bCommandWritesRows = 1;
  /* Explicit txn: take a read first so a stale snapshot refuses the upgrade.
  ** Autocommit: begin the write directly (the read would stick BUSY forever). */
  if( pBtree->inTrans==TRANS_NONE && !db->autoCommit ){
    rc = sqlite3BtreeBeginTrans(pBtree, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pBtree->inTrans!=TRANS_WRITE ){
    rc = sqlite3BtreeBeginTrans(pBtree, 2, 0);
    if( rc!=SQLITE_OK ) return rc;
  }

  /* VC writes may skip SQL tables; mirror the savepoint stack first. */
  target = db->nSavepoint;
  while( pBtree->nSavepoint < target ){
    rc = pushSavepoint(pBtree, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

#endif /* DOLTLITE_PROLLY */
