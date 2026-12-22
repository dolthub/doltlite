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

#define ABSENT_NONE  0
#define ABSENT_NULL  1
#define ABSENT_VALUE 2

/* What a record that ends before this column reads as: NULL, or the column's
** constant default, returned as a one-field record the caller frees. A key
** or generated column, or a default with no constant value, is ABSENT_NONE:
** its field is always stored. */
static int columnAbsentValue(
  sqlite3 *db,
  Table *pTab,
  Column *pCol,
  int *peAbsent,
  u8 **ppEnc,
  int *pnEnc
){
  sqlite3_value *pVal = 0;
  int rc;

  *peAbsent = ABSENT_NONE;
  if( ppEnc ) *ppEnc = 0;
  if( pCol->colFlags & (COLFLAG_PRIMKEY|COLFLAG_GENERATED) ) return SQLITE_OK;
  if( pCol->iDflt==0 ){
    *peAbsent = ABSENT_NULL;
    return SQLITE_OK;
  }
  if( !db ) return SQLITE_OK;
  rc = sqlite3ValueFromExpr(db, sqlite3ColumnExpr(pTab, pCol), ENC(db),
                            pCol->affinity, &pVal);
  if( rc==SQLITE_OK && pVal ){
    if( pVal->flags & MEM_Null ){
      *peAbsent = ABSENT_NULL;
    }else if( ppEnc ){
      UnpackedRecord rec;
      int nAlloc = 0;
      memset(&rec, 0, sizeof(rec));
      rec.nField = 1;
      rec.aMem = pVal;
      rc = serializeUnpackedRecordBuffer(&rec, ppEnc, &nAlloc, pnEnc);
      if( rc==SQLITE_OK ) *peAbsent = ABSENT_VALUE;
    }else{
      *peAbsent = ABSENT_VALUE;
    }
  }
  sqlite3ValueFree(pVal);
  return rc;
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
  sqlite3 *db;
};

static int prollyTableFieldAbsentIsNull(void *pCtx, int iField){
  ProllyAbsentNullCtx *p = (ProllyAbsentNullCtx*)pCtx;
  Column *pCol = 0;
  int eAbsent;
  if( !p || !p->pTab ) return 0;
  if( !recordFieldColumn(p->pTab, p->bIntKey, iField, &pCol) ) return 0;
  if( columnAbsentValue(p->db, p->pTab, pCol, &eAbsent, 0, 0)!=SQLITE_OK ){
    return 0;
  }
  return eAbsent==ABSENT_NULL;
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

/* An integer has more than one encoding: 0 and 1 are a serial type of their
** own or a one-byte value, as the record's writer chose. */
static int recordFieldInt(u32 st, const u8 *p, i64 *pValue){
  static const u8 aLen[] = { 0, 1, 2, 3, 4, 6, 8 };
  u64 v;
  int i;
  if( st==8 || st==9 ){
    *pValue = (i64)st - 8;
    return 1;
  }
  if( st<1 || st>6 ) return 0;
  v = (p[0] & 0x80) ? ~(u64)0 : 0;
  for(i=0; i<aLen[st]; i++) v = (v<<8) | p[i];
  *pValue = (i64)v;
  return 1;
}

void prollyAbsentCacheClear(struct ProllyAbsentCache *p){
  int i;
  for(i=0; p->a && i<p->nCol; i++) sqlite3_free(p->a[i].pEnc);
  sqlite3_free(p->a);
  memset(p, 0, sizeof(*p));
}

/* Whether field iField, of serial type stHave with its bytes at pHave,
** holds exactly what a record ending before it would read as. */
static int fieldIsAbsentValue(
  sqlite3 *db,
  Table *pTab,
  int bIntKey,
  struct ProllyAbsentCache *pCache,
  int iField,
  u32 stHave,
  const u8 *pHave,
  i64 nZeroTail,
  int *pbAbsent
){
  Column *pCol = 0;
  u8 *pEnc = 0;
  int nEnc = 0;
  int iCol, eAbsent, rc;

  *pbAbsent = 0;
  if( !recordFieldColumn(pTab, bIntKey, iField, &pCol) ) return SQLITE_OK;
  if( pCol->iDflt==0 ){
    *pbAbsent = stHave==0
             && (pCol->colFlags & (COLFLAG_PRIMKEY|COLFLAG_GENERATED))==0;
    return SQLITE_OK;
  }
  iCol = (int)(pCol - pTab->aCol);
  if( pCache && (pCache->pTab!=pTab || pCache->nCol!=pTab->nCol
              || pCache->cookie!=pTab->pSchema->schema_cookie) ){
    prollyAbsentCacheClear(pCache);
    pCache->a = sqlite3MallocZero(pTab->nCol*sizeof(pCache->a[0]));
    if( !pCache->a ) return SQLITE_NOMEM;
    pCache->pTab = pTab;
    pCache->nCol = pTab->nCol;
    pCache->cookie = pTab->pSchema->schema_cookie;
  }
  if( pCache && pCache->a[iCol].eState ){
    eAbsent = pCache->a[iCol].eState-1;
    pEnc = pCache->a[iCol].pEnc;
    nEnc = pCache->a[iCol].nEnc, rc = SQLITE_OK;
  }else{
    rc = columnAbsentValue(db, pTab, pCol, &eAbsent, &pEnc, &nEnc);
    if( rc==SQLITE_OK && pCache ){
      pCache->a[iCol].eState = eAbsent+1;
      pCache->a[iCol].pEnc = pEnc;
      pCache->a[iCol].nEnc = nEnc;
    }
  }
  if( rc==SQLITE_OK && eAbsent==ABSENT_NULL ){
    *pbAbsent = stHave==0;
  }else if( rc==SQLITE_OK && eAbsent==ABSENT_VALUE ){
    u32 st;
    int nHdr = pEnc[0];
    int nBody = (int)sqlite3VdbeSerialTypeLen(stHave);
    i64 iHave, iWant;
    getVarint32(&pEnc[1], st);
    if( recordFieldInt(stHave, pHave, &iHave) ){
      *pbAbsent = recordFieldInt(st, pEnc+nHdr, &iWant) && iHave==iWant;
    }else{
      int nHave = nBody - (int)nZeroTail;
      *pbAbsent = st==stHave && nBody==nEnc-nHdr
               && memcmp(pHave, pEnc+nHdr, (size_t)nHave)==0;
      while( *pbAbsent && nHave<nBody ) *pbAbsent = pEnc[nHdr+nHave++]==0;
    }
  }
  if( !pCache ) sqlite3_free(pEnc);
  return rc;
}

/* Drop the trailing fields that a record ending before them would read the
** same way. *ppOut is a new buffer when the record shrinks, otherwise left
** alone. The caller frees it. A record that does not parse is returned
** unchanged. */
static int trimTrailingAbsentFields(
  sqlite3 *db,
  Table *pTab,
  int bIntKey,
  struct ProllyAbsentCache *pCache,
  const u8 *pIn,
  int nIn,
  u8 **ppOut,
  int *pnOut
){
  DoltliteRecordInfo ri;
  u64 hdrSize;
  int nKeep, hdrBytes, nType, nDropType = 0, nBody, rc = SQLITE_OK;

  *pnOut = 0;
  if( !pTab || !pIn || nIn<=0 || !ppOut ) return SQLITE_OK;
  doltliteRecordInfoInit(&ri);
  if( doltliteParseRecordStrict(pIn, nIn, &ri)!=SQLITE_OK ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  nKeep = ri.nField;
  while( nKeep>1 ){
    int bAbsent = 0;
    rc = fieldIsAbsentValue(db, pTab, bIntKey, pCache, nKeep-1,
                            (u32)ri.aType[nKeep-1],
                            pIn + ri.aOffset[nKeep-1], 0, &bAbsent);
    if( rc!=SQLITE_OK || !bAbsent ) break;
    nDropType += sqlite3VarintLen((u64)ri.aType[nKeep-1]);
    nKeep--;
  }
  if( rc!=SQLITE_OK || nKeep==ri.nField ){
    doltliteRecordInfoClear(&ri);
    return rc;
  }
  hdrBytes = dlReadVarint(pIn, pIn+nIn, &hdrSize);
  if( hdrBytes<=0 || hdrSize<(u64)hdrBytes || hdrSize>(u64)nIn ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  nType = (int)hdrSize - hdrBytes;
  nBody = ri.aOffset[nKeep] - (int)hdrSize;
  if( nDropType>nType || nBody<0 || (int)hdrSize+nBody>nIn ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  rc = rebuildTrimmedRecord(pIn, hdrBytes, (int)hdrSize,
                            nType - nDropType, nBody, ppOut, pnOut);
  doltliteRecordInfoClear(&ri);
  return rc;
}

/* Rewrite a row value built outside the insert path into the form an insert
** of the same row stores. *pnRec is 0 for a row that is stored with no
** record; *ppRec stays owned by the caller either way. */
int doltliteCanonicalRowValue(
  sqlite3 *db, Table *pTab, int bIntKey, u8 **ppRec, int *pnRec
){
  u8 *pCanon = 0;
  int nCanon = 0;
  Index *pPk;
  DoltliteRecordInfo ri;
  int i, rc;

  if( !pTab || !*ppRec || *pnRec<=0 ) return SQLITE_OK;
  if( !bIntKey && HasRowid(pTab) ) return SQLITE_OK;
  rc = trimTrailingAbsentFields(db, pTab, bIntKey, 0, *ppRec, *pnRec,
                                &pCanon, &nCanon);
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
** so only the header is read: the fields after the run have no body bytes,
** and the body carries over as it is. */
static int trimTrailingAbsentFieldsZeroTail(
  sqlite3 *db,
  Table *pTab,
  struct ProllyAbsentCache *pCache,
  const u8 *pIn,
  int nIn,
  i64 nZero,
  int *pbZeroGone,
  u8 **ppOut,
  int *pnOut
){
  u64 hdrSize, st = 0;
  int hdrBytes, i, iEnd, iLast = 0, nField = 0, nKeep;
  i64 nHave;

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
  while( nKeep>1 && sqlite3VdbeSerialTypeLen(pIn[iEnd-1])==0
      && (iEnd-1==hdrBytes || (pIn[iEnd-2] & 0x80)==0) ){
    int bAbsent = 0;
    int rc = fieldIsAbsentValue(db, pTab, 1, pCache, nKeep-1, pIn[iEnd-1],
                                pIn, 0, &bAbsent);
    if( rc!=SQLITE_OK ) return rc;
    if( !bAbsent ) break;
    nKeep--;
    iEnd--;
  }
  /* The run is the tail of the last field left, which may be a default. */
  for(i=hdrBytes, nField=0; nField<nKeep; nField++){
    iLast = i;
    i += sqlite3GetVarint(pIn+i, &st);
  }
  nHave = st<=0x7fffffff ? (i64)sqlite3VdbeSerialTypeLen((u32)st) - nZero : -1;
  if( nKeep>1 && nHave>=0 && nHave<=nIn-(i64)hdrSize ){
    int bAbsent = 0;
    int rc = fieldIsAbsentValue(db, pTab, 1, pCache, nKeep-1, (u32)st,
                                pIn+nIn-nHave, nZero, &bAbsent);
    if( rc!=SQLITE_OK ) return rc;
    if( bAbsent ){
      *pbZeroGone = 1;
      return rebuildTrimmedRecord(pIn, hdrBytes, (int)hdrSize, iLast-hdrBytes,
                                  nIn-(int)hdrSize-(int)nHave, ppOut, pnOut);
    }
  }
  if( iEnd==(int)hdrSize ) return SQLITE_OK;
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
  int *pnZero,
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
  int nZero = *pnZero;
  Table *pTab = cursorRowTable(pCur);
  /* A column default is dropped from the end of a row as a NULL is, so the
  ** last type rules the trim out only when the last column has none. */
  Column *pLast = 0;
  int bMayTrim = nZero>0 || recordMayEndInNull(*ppData, *pnData)
              || (pTab && recordFieldColumn(pTab, 1, pTab->nNVCol-1, &pLast)
                  && pLast->iDflt!=0);
  int bNeedPreserve = (nZero==0 && !(flags & BTREE_REWRITE)
      && (sameKey
          || (bMayTrim && pCur->pMutMap && pCur->pMutMap->bHasDelete
              && !prollyHashIsEmpty(&pCur->pCur.root))));
  ProllyAbsentNullCtx absentCtx = {0, 1, 0};
  sqlite3 *db = pCur->pBtree->db;

  if( !bMayTrim && !bNeedPreserve ) return SQLITE_OK;
  absentCtx.pTab = pTab;
  absentCtx.db = db;
  if( pTab ){
    nSchemaField = pTab->nNVCol;
    if( nZero>0 ){
      int bGone = 0;
      rc = trimTrailingAbsentFieldsZeroTail(db, pTab, &pCur->absent, *ppData,
                                            *pnData, nZero, &bGone, ppCanon,
                                            &nCanon);
      if( rc==SQLITE_OK && bGone && *ppCanon ){
        u8 *pMore = 0;
        int nMore = 0;
        *pnZero = 0;
        rc = trimTrailingAbsentFields(db, pTab, 1, &pCur->absent, *ppCanon,
                                      nCanon, &pMore, &nMore);
        if( pMore ){
          sqlite3_free(*ppCanon);
          *ppCanon = pMore;
          nCanon = nMore;
        }
      }
    }else if( bMayTrim ){
      rc = trimTrailingAbsentFields(db, pTab, 1, &pCur->absent, *ppData,
                                    *pnData, ppCanon, &nCanon);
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

/* Whether storing this clustered row could drop fields from its end. A
** column default is dropped as a NULL is, so the last type rules the trim
** out only when the last column has none. */
int btreeBlobRowMayTrim(BtCursor *pCur, const u8 *pRec, int nRec){
  Table *pTab;
  Index *pPk;
  Column *pLast = 0;
  if( recordMayEndInNull(pRec, nRec) ) return 1;
  if( !cursorCanonicalRowWrite(pCur) ) return 0;
  pTab = cursorRowTable(pCur);
  if( !pTab || (pPk = sqlite3PrimaryKeyIndex(pTab))==0 ) return 0;
  return !recordFieldColumn(pTab, 0, pPk->nColumn-1, &pLast)
      || pLast->iDflt!=0;
}

int btreeCanonicalizeBlobKeyInsert(
  BtCursor *pCur, const u8 *pSortKey, int nSortKey,
  int sameKey, int isIndex, int nKeyField, int flags, int seekResult,
  int *pStorePayload, int *pbKeyOnly,
  const u8 **ppStoredPayload, int *pnStoredPayload,
  u8 **ppKeep, u8 **ppCanon
){
  int rc = SQLITE_OK, nSchemaField = 0;
  Table *pTab = 0;
  ProllyAbsentNullCtx absentCtx = {0, 0, 0};

  if( *pStorePayload && !isIndex && cursorCanonicalRowWrite(pCur) ){
    Index *pPk;
    int nCanon = 0;
    pTab = cursorRowTable(pCur);
    absentCtx.pTab = pTab;
    absentCtx.db = pCur->pBtree->db;
    if( pTab && (pPk = sqlite3PrimaryKeyIndex(pTab))!=0 ){
      nSchemaField = pPk->nColumn;
      rc = trimTrailingAbsentFields(pCur->pBtree->db, pTab, 0, &pCur->absent,
                                    *ppStoredPayload, *pnStoredPayload,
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
          *pbKeyOnly = doltliteParseRecordStrict(*ppStoredPayload, *pnStoredPayload, &ri)==SQLITE_OK
                    && ri.nField<=nKeyField;
          doltliteRecordInfoClear(&ri);
        }
      }else{
        *pbKeyOnly = 0;
      }
    }
  }else{
    *pbKeyOnly = 0;
  }

  if( !(flags & BTREE_REWRITE) ){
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
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(&cur);
      return rc;
    }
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

#endif /* DOLTLITE_PROLLY */
