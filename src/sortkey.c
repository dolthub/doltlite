
#ifdef DOLTLITE_PROLLY

#include "sortkey.h"
#include "vdbeInt.h"
#include "prolly_record.h"
#include "prolly_stats.h"
#include <limits.h>
#include <string.h>

static SQLITE_INLINE int skGetVarint32(const u8 *p, const u8 *pEnd, u32 *pVal){
  u64 v = 0;
  int n;
  if( p < pEnd && !(p[0] & 0x80) ){
    *pVal = p[0];
    return 1;
  }
  n = dlReadVarint(p, pEnd, &v);
  if( n == 0 || v > 0xffffffffu ){
    *pVal = 0;
    return 0;
  }
  *pVal = (u32)v;
  return n;
}

static sqlite3_int64 skRecordHeaderSize(sqlite3_int64 nHdrBody){
  int nHdrLen = sqlite3VarintLen((u64)nHdrBody + 1);
  while( sqlite3VarintLen((u64)nHdrBody + (u64)nHdrLen) != nHdrLen ){
    nHdrLen = sqlite3VarintLen((u64)nHdrBody + (u64)nHdrLen);
  }
  return nHdrBody + nHdrLen;
}

static SQLITE_INLINE int skEnsureBuf(
  u8 **ppBuf,
  int *pnAlloc,
  int nNeed,
  int nMinAlloc
){
  int nAlloc = nNeed < nMinAlloc ? nMinAlloc : nNeed;
  if( *pnAlloc < nAlloc ){
    u8 *pNew = (u8*)sqlite3_realloc64(*ppBuf, (sqlite3_uint64)nAlloc);
    if( !pNew ) return SQLITE_NOMEM;
    *ppBuf = pNew;
    *pnAlloc = nAlloc;
  }
  return SQLITE_OK;
}

#define SORTKEY_RECORD_SLOP 8
static SQLITE_INLINE int skEnsureRecordBuf(
  u8 **ppBuf, int *pnAlloc, int nTotal
){
  int rc = skEnsureBuf(ppBuf, pnAlloc, nTotal + SORTKEY_RECORD_SLOP, 0);
  if( rc==SQLITE_OK ) memset(*ppBuf + nTotal, 0, SORTKEY_RECORD_SLOP);
  return rc;
}

static SQLITE_INLINE i64 skReadIntSerial(u32 st, const u8 *p){
  switch( st ){
    case 1: return (i64)(signed char)p[0];
    case 2: return (i64)(i16)(((u16)p[0] << 8) | (u16)p[1]);
    case 3: return (i64)(((p[0] & 0x80) ? (~(u64)0 << 24) : 0)
                       | ((u64)p[0] << 16) | ((u64)p[1] << 8) | (u64)p[2]);
    case 4: return (i64)(((p[0] & 0x80) ? (~(u64)0 << 32) : 0)
                       | ((u64)p[0] << 24) | ((u64)p[1] << 16)
                       | ((u64)p[2] << 8)  | (u64)p[3]);
    default: return (i64)(((p[0] & 0x80) ? (~(u64)0 << 48) : 0)
                       | ((u64)p[0] << 40) | ((u64)p[1] << 32)
                       | ((u64)p[2] << 24) | ((u64)p[3] << 16)
                       | ((u64)p[4] << 8)  | (u64)p[5]);
  }
}

static SQLITE_INLINE u64 skDoubleBitsToSortable(u64 x){
  if( x == ((u64)1 << 63) ) x = 0; /* -0.0 -> +0.0 */
  return x ^ ((x & ((u64)1 << 63)) ? ~(u64)0 : ((u64)1 << 63));
}

static SQLITE_INLINE sqlite3_int64 skCountZerosMemchr(const u8 *p, u32 n){
  const u8 *pZero = (n > 0) ? (const u8*)memchr(p, 0, n) : 0;
  return pZero ? (1 + sortKeyCountZerosSWAR(pZero + 1, p + n)) : 0;
}

#define SORTKEY_COLL_BINARY 0
#define SORTKEY_COLL_NOCASE 1
#define SORTKEY_COLL_RTRIM  2

static int collFromKeyInfo(const KeyInfo *pKeyInfo, int iCol){
  const CollSeq *pColl;
  if( !pKeyInfo ) return SORTKEY_COLL_BINARY;
  if( iCol < 0 || iCol >= pKeyInfo->nAllField ) return SORTKEY_COLL_BINARY;
  pColl = pKeyInfo->aColl[iCol];
  if( !pColl || !pColl->zName ) return SORTKEY_COLL_BINARY;
  if( sqlite3StrICmp(pColl->zName, "NOCASE")==0 ) return SORTKEY_COLL_NOCASE;
  if( sqlite3StrICmp(pColl->zName, "RTRIM")==0 ) return SORTKEY_COLL_RTRIM;
  return SORTKEY_COLL_BINARY;
}

static int descFromKeyInfo(const KeyInfo *pKeyInfo, int iCol){
  if( !pKeyInfo || !pKeyInfo->aSortFlags ) return 0;
  if( iCol < 0 || iCol >= pKeyInfo->nAllField ) return 0;
  return (pKeyInfo->aSortFlags[iCol] & KEYINFO_ORDER_DESC)!=0;
}

static void invertSortKeyBytes(u8 *p, int n){
  u8 *pEnd = p + n;
  while( p + 8 <= pEnd ){
    u64 w;
    memcpy(&w, p, 8);
    w = ~w;
    memcpy(p, &w, 8);
    p += 8;
  }
  while( p < pEnd ){
    *p = (u8)~(*p);
    p++;
  }
}

static u32 collTextLen(int coll, const u8 *pData, u32 nData){
  if( coll==SORTKEY_COLL_RTRIM ){
    while( nData > 0 && pData[nData - 1] == 0x20 ) nData--;
  }
  return nData;
}

/* DESC inverts every byte, so a 9-byte numeric would still prefix the 18-byte
** form; memcmp puts prefixes first, but DESC needs the longer form first.
** The 0x00 terminator inverts to 0xFF, above the marker. */
static int encodeNumericInt64(u8 *pOut, i64 v, int desc){
  double d = (double)v;
  u64 x;
  int exactInt = sortKeyInt64FitsExact(v)
              || (d >= -9223372036854775808.0
                  && d < 9223372036854775808.0
                  && ((i64)d) == v);

  pOut[0] = SORTKEY_NUM;
  memcpy(&x, &d, 8);
  if( !exactInt ){
    int doubleAboveInt = (d >= 9223372036854775808.0)
                      || (d >= -9223372036854775808.0 && ((i64)d) > v);
    if( doubleAboveInt ){
      if( x & ((u64)1 << 63) ){
        x++;
      }else{
        x--;
      }
    }
    sortKeyStoreBE64(pOut + 1, skDoubleBitsToSortable(x));
    pOut[9] = 0x80;
    sortKeyStoreBE64(pOut + 10, ((u64)v) ^ ((u64)1 << 63));
    return 18;
  }
  sortKeyStoreBE64(pOut + 1, skDoubleBitsToSortable(x));
  if( desc ){
    pOut[9] = SORTKEY_NUM_DESC_END;
    return 10;
  }
  return 9;
}

static int numericSortKeyLen(const u8 *pSortKey, int nAvail){
  if( nAvail<9 || pSortKey[0]!=SORTKEY_NUM ) return 0;
  if( nAvail>=18 && (pSortKey[9]==0x01 || pSortKey[9]==0x80) ){
    return 18;
  }
  if( nAvail>=10 && pSortKey[9]==SORTKEY_NUM_DESC_END ) return 10;
  return 9;
}

/* Payload after SORTKEY_NUM. DESC short form is 8-byte base + terminator;
** do not feed the terminator to the numeric decoder. */
static SQLITE_INLINE int numericSortKeyPayloadLen(int nNum){
  if( nNum==10 ) return 8;
  return nNum - 1;
}

static int encodeVarLenBinary(u8 *pOut, u8 tag, const u8 *pData, u32 nData){
  int pos = 0;
  u32 i;
  pOut[pos++] = tag;
  for(i = 0; i < nData; i++){
    u8 b = pData[i];
    pOut[pos++] = b;
    if( b == 0x00 ) pOut[pos++] = 0x01;
  }
  pOut[pos++] = 0x00;
  pOut[pos++] = 0x00;
  return pos;
}

int sortKeyPrefixSuccessor(const u8 *pKey, int nKey, u8 **ppOut, int *pnOut){
  int i;
  u8 *pOut;
  for(i=nKey-1; i>=0 && pKey[i]==0xff; i--){}
  if( i<0 ){
    *ppOut = 0;
    *pnOut = 0;
    return SQLITE_OK;
  }
  pOut = sqlite3_malloc(i+1);
  if( !pOut ) return SQLITE_NOMEM;
  memcpy(pOut, pKey, i+1);
  pOut[i]++;
  *ppOut = pOut;
  *pnOut = i+1;
  return SQLITE_OK;
}

static SQLITE_INLINE int skKeyInfoAllBinaryAsc(
  const KeyInfo *pKeyInfo, int nMaxFields
){
  int nCheck, i;
  if( !pKeyInfo ) return 1;
  nCheck = pKeyInfo->nAllField;
  if( nMaxFields > 0 && nMaxFields < nCheck ) nCheck = nMaxFields;
  if( pKeyInfo->aSortFlags ){
    for(i = 0; i < nCheck; i++){
      if( pKeyInfo->aSortFlags[i] & KEYINFO_ORDER_DESC ) return 0;
    }
  }
  for(i = 0; i < nCheck; i++){
    const CollSeq *pColl = pKeyInfo->aColl[i];
    if( pColl && pColl->zName ){
      u8 c = (u8)(pColl->zName[0] | 0x20);
      if( (c=='n' && sqlite3StrICmp(pColl->zName, "NOCASE")==0)
       || (c=='r' && sqlite3StrICmp(pColl->zName, "RTRIM")==0) ){
        return 0;
      }
    }
  }
  return 1;
}

typedef struct SortKeyWriter SortKeyWriter;
struct SortKeyWriter {
  u8 *pCur, *pLocal, **ppHeap;
  int nCap, nPos, *pnHeapAlloc;
};

static int skWriterGrow(SortKeyWriter *pW, int nAdd){
  int nNeed, nAlloc, rc;
  if( nAdd > INT_MAX - pW->nPos ) return SQLITE_TOOBIG;
  nNeed = pW->nPos + nAdd;
  if( nNeed <= pW->nCap ) return SQLITE_OK;
  if( pW->nPos == 0 ){
    nAlloc = nNeed;
  }else{
    nAlloc = *pW->pnHeapAlloc < 64 ? 64 : *pW->pnHeapAlloc;
    while( nAlloc < nNeed ) nAlloc = (nAlloc > INT_MAX / 2) ? nNeed : nAlloc * 2;
  }
  rc = skEnsureBuf(pW->ppHeap, pW->pnHeapAlloc, nAlloc, 64);
  if( rc != SQLITE_OK ) return rc;
  if( pW->pCur == pW->pLocal && pW->nPos > 0 ){
    memcpy(*pW->ppHeap, pW->pLocal, (size_t)pW->nPos);
  }
  pW->pCur = *pW->ppHeap;
  pW->nCap = *pW->pnHeapAlloc;
  return SQLITE_OK;
}

static SQLITE_INLINE int skWriterReserve(SortKeyWriter *pW, int nAdd){
  return nAdd <= pW->nCap - pW->nPos ? SQLITE_OK : skWriterGrow(pW, nAdd);
}

static SQLITE_INLINE int skEmitDoubleColl(SortKeyWriter *pW, u64 bits, int desc){
  int rc;
  u64 x = skDoubleBitsToSortable(bits);
  u8 *d;
  if( (rc = skWriterReserve(pW, desc ? 10 : 9))!=SQLITE_OK ) return rc;
  d = pW->pCur + pW->nPos;
  if( desc ){
    d[0] = (u8)~SORTKEY_NUM;
    sortKeyStoreBE64(d + 1, ~x);
    d[9] = (u8)~SORTKEY_NUM_DESC_END;
    pW->nPos += 10;
  }else{
    d[0] = SORTKEY_NUM;
    sortKeyStoreBE64(d + 1, x);
    pW->nPos += 9;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int skEmitInt64Asc(SortKeyWriter *pW, i64 v){
  int rc;
  if( sortKeyInt64FitsExact(v) ){
    if( (rc = skWriterReserve(pW, 9))!=SQLITE_OK ) return rc;
    sortKeyWriteExactInt64(v, pW->pCur + pW->nPos);
    pW->nPos += 9;
    return SQLITE_OK;
  }
  {
    u8 aTmp[18];
    int nW = encodeNumericInt64(aTmp, v, 0);
    if( (rc = skWriterReserve(pW, nW))!=SQLITE_OK ) return rc;
    memcpy(pW->pCur + pW->nPos, aTmp, (size_t)nW);
    pW->nPos += nW;
    return SQLITE_OK;
  }
}

static SQLITE_INLINE int skEmitInt64Coll(SortKeyWriter *pW, i64 v, int desc){
  int rc;
  if( sortKeyInt64FitsExact(v) ){
    double d = (double)v;
    u64 x;
    memcpy(&x, &d, 8);
    return skEmitDoubleColl(pW, x, desc);
  }
  {
    u8 aTmp[18];
    int nW = encodeNumericInt64(aTmp, v, desc);
    if( desc ) invertSortKeyBytes(aTmp, nW);
    if( (rc = skWriterReserve(pW, nW))!=SQLITE_OK ) return rc;
    memcpy(pW->pCur + pW->nPos, aTmp, (size_t)nW);
    pW->nPos += nW;
    return SQLITE_OK;
  }
}

static const u8 aSortKeyZeroEsc16[16] = {0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1};

static SQLITE_INLINE int skEmitVarlenAsc(
  SortKeyWriter *pW, u8 tag, const u8 *pData, u32 nData
){
  const u8 *s, *sEnd;
  u8 *d;
  int rc;
  if( nData == 0 ){
    if( (rc = skWriterReserve(pW, 3))!=SQLITE_OK ) return rc;
    d = pW->pCur + pW->nPos; d[0] = tag; d[1] = 0; d[2] = 0; pW->nPos += 3;
    return SQLITE_OK;
  }
  if( nData > (u32)INT_MAX - 3 ) return SQLITE_TOOBIG;
  if( (int)nData + 3 > pW->nCap - pW->nPos ){
    sqlite3_int64 extra = skCountZerosMemchr(pData, nData);
    sqlite3_int64 nNeed = (sqlite3_int64)nData + extra + 3;
    if( nNeed > INT_MAX - pW->nPos ) return SQLITE_TOOBIG;
    if( (rc = skWriterReserve(pW, (int)nNeed))!=SQLITE_OK ) return rc;
    d = pW->pCur + pW->nPos;
    if( extra == 0 ){
      d[0] = tag; memcpy(d + 1, pData, nData);
      d[1 + nData] = 0; d[2 + nData] = 0; pW->nPos += (int)nData + 3;
    }else{
      pW->nPos += encodeVarLenBinary(d, tag, pData, nData);
    }
    return SQLITE_OK;
  }
  if( nData >= 64 && memchr(pData, 0, nData) == 0 ){
    d = pW->pCur + pW->nPos;
    d[0] = tag; memcpy(d + 1, pData, nData);
    d[1 + nData] = 0; d[2 + nData] = 0; pW->nPos += (int)nData + 3;
    return SQLITE_OK;
  }
  s = pData; sEnd = pData + nData; d = pW->pCur + pW->nPos;
  *d++ = tag;
  while( s + 8 <= sEnd ){
    u64 w; memcpy(&w, s, 8);
    if( (w - 0x0101010101010101ULL) & ~w & 0x8080808080808080ULL ) goto has_zero;
    memcpy(d, &w, 8); s += 8; d += 8;
  }
  while( s < sEnd ){
    if( *s == 0x00 ) goto has_zero;
    *d++ = *s++;
  }
  d[0] = 0; d[1] = 0; pW->nPos = (int)(d + 2 - pW->pCur);
  return SQLITE_OK;
has_zero:
  {
    u32 rem = (u32)(sEnd - s);
    sqlite3_int64 nRemNeed = (rem <= 64) ? (sqlite3_int64)rem * 2 + 2
        : (sqlite3_int64)rem + sortKeyCountZerosSWAR(s, sEnd) + 2;
    pW->nPos = (int)(d - pW->pCur);
    if( nRemNeed > INT_MAX - pW->nPos ) return SQLITE_TOOBIG;
    if( (rc = skWriterReserve(pW, (int)nRemNeed))!=SQLITE_OK ) return rc;
    d = pW->pCur + pW->nPos;
    while( s + 8 <= sEnd ){
      u64 w; memcpy(&w, s, 8);
      if( w == 0 ){ memcpy(d, aSortKeyZeroEsc16, 16); s += 8; d += 16; }
      else if( !((w - 0x0101010101010101ULL) & ~w & 0x8080808080808080ULL) ){
        memcpy(d, &w, 8); s += 8; d += 8;
      }else{ break; }
    }
    if( s + 4 <= sEnd ){
      u32 w4; memcpy(&w4, s, 4);
      if( w4 == 0 ){ memcpy(d, aSortKeyZeroEsc16, 8); s += 4; d += 8; }
    }
    while( s < sEnd ){ u8 b = *s++; *d++ = b; if( b == 0x00 ) *d++ = 0x01; }
    d[0] = 0; d[1] = 0; pW->nPos = (int)(d + 2 - pW->pCur);
    return SQLITE_OK;
  }
}

static SQLITE_INLINE int skEmitVarlenDesc(
  SortKeyWriter *pW, u8 tag, const u8 *pData, u32 nData
){
  const u8 *s, *sEnd;
  u8 *d;
  int rc;
  if( nData == 0 ){
    if( (rc = skWriterReserve(pW, 3))!=SQLITE_OK ) return rc;
    d = pW->pCur + pW->nPos;
    d[0] = (u8)~tag; d[1] = 0xFF; d[2] = 0xFF; pW->nPos += 3;
    return SQLITE_OK;
  }
  if( nData > (u32)INT_MAX - 3 ) return SQLITE_TOOBIG;
  if( (int)nData + 3 > pW->nCap - pW->nPos ){
    sqlite3_int64 extra = skCountZerosMemchr(pData, nData);
    sqlite3_int64 nNeed = (sqlite3_int64)nData + extra + 3;
    if( nNeed > INT_MAX - pW->nPos ) return SQLITE_TOOBIG;
    if( (rc = skWriterReserve(pW, (int)nNeed))!=SQLITE_OK ) return rc;
    d = pW->pCur + pW->nPos; s = pData; sEnd = pData + nData;
    *d++ = (u8)~tag;
    if( extra == 0 ){
      while( s + 8 <= sEnd ){
        u64 w; memcpy(&w, s, 8); w = ~w; memcpy(d, &w, 8); s += 8; d += 8;
      }
      while( s < sEnd ) *d++ = (u8)~(*s++);
    }else{
      while( s < sEnd ){
        u8 b = *s++;
        if( b == 0x00 ){ *d++ = 0xFF; *d++ = 0xFE; } else { *d++ = (u8)~b; }
      }
    }
    d[0] = 0xFF; d[1] = 0xFF; pW->nPos += (int)nNeed;
    return SQLITE_OK;
  }
  s = pData; sEnd = pData + nData; d = pW->pCur + pW->nPos;
  *d++ = (u8)~tag;
  while( s + 8 <= sEnd ){
    u64 w; memcpy(&w, s, 8);
    if( (w - 0x0101010101010101ULL) & ~w & 0x8080808080808080ULL ) goto has_zero;
    w = ~w; memcpy(d, &w, 8); s += 8; d += 8;
  }
  while( s < sEnd ){
    if( *s == 0x00 ) goto has_zero;
    *d++ = (u8)~(*s++);
  }
  d[0] = 0xFF; d[1] = 0xFF; pW->nPos = (int)(d + 2 - pW->pCur);
  return SQLITE_OK;
has_zero:
  {
    u32 rem = (u32)(sEnd - s);
    sqlite3_int64 nRemNeed = (rem <= 64) ? (sqlite3_int64)rem * 2 + 2
        : (sqlite3_int64)rem + sortKeyCountZerosSWAR(s, sEnd) + 2;
    pW->nPos = (int)(d - pW->pCur);
    if( nRemNeed > INT_MAX - pW->nPos ) return SQLITE_TOOBIG;
    if( (rc = skWriterReserve(pW, (int)nRemNeed))!=SQLITE_OK ) return rc;
    d = pW->pCur + pW->nPos;
    while( s < sEnd ){
      u8 b = *s++;
      if( b == 0x00 ){ *d++ = 0xFF; *d++ = 0xFE; } else { *d++ = (u8)~b; }
    }
    d[0] = 0xFF; d[1] = 0xFF; pW->nPos = (int)(d + 2 - pW->pCur);
    return SQLITE_OK;
  }
}

static int skEmitVarlenNocase(
  SortKeyWriter *pW, const u8 *pData, u32 nData, int desc
){
  sqlite3_int64 extra, nNeed;
  u8 *d;
  u8 xm = desc ? 0xFF : 0x00;
  u32 i;
  int rc;
  if( nData > (u32)INT_MAX - 3 ) return SQLITE_TOOBIG;
  extra = skCountZerosMemchr(pData, nData);
  nNeed = (sqlite3_int64)nData + extra + 3;
  if( nNeed > INT_MAX - pW->nPos ) return SQLITE_TOOBIG;
  if( (rc = skWriterReserve(pW, (int)nNeed))!=SQLITE_OK ) return rc;
  d = pW->pCur + pW->nPos;
  *d++ = (u8)(SORTKEY_TEXT ^ xm);
  for(i = 0; i < nData; i++){
    u8 b = pData[i];
    if( b >= 'A' && b <= 'Z' ) b += 32;
    *d++ = (u8)(b ^ xm);
    if( b == 0x00 ) *d++ = (u8)(0x01 ^ xm);
  }
  d[0] = xm; d[1] = xm;
  pW->nPos += (int)nNeed;
  return SQLITE_OK;
}

static const u8 aSortKeyZero[9] = { SORTKEY_NUM, 0x80, 0, 0, 0, 0, 0, 0, 0 };
static const u8 aSortKeyOne[9]  = { SORTKEY_NUM, 0xbf, 0xf0, 0, 0, 0, 0, 0, 0 };
static const u8 aSortKeyZeroDesc[10] = {
  (u8)~SORTKEY_NUM, (u8)~0x80, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
  (u8)~SORTKEY_NUM_DESC_END
};
static const u8 aSortKeyOneDesc[10] = {
  (u8)~SORTKEY_NUM, (u8)~0xbf, (u8)~0xf0, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
  (u8)~SORTKEY_NUM_DESC_END
};

static int sortKeyFromRecordBinaryAsc(
  const u8 *pRec, int nRec, int nKeyField,
  u8 *pLocal, int nLocalCap, u8 **ppBuf, int *pnAlloc,
  const u8 **ppOut, int *pnOut, int *pbHasReal
){
  SortKeyWriter w;
  u32 hdrSize, hdrOff, dataOff;
  int nField = 0, hasReal = 0, rc;

  if( !pRec || nRec <= 0 ) return SQLITE_CORRUPT;
  {
    int n = skGetVarint32(pRec, pRec + nRec, &hdrSize);
    if( n == 0 || hdrSize < (u32)n || hdrSize > (u32)nRec ) return SQLITE_CORRUPT;
    hdrOff = (u32)n;
  }
  dataOff = hdrSize;
  w.pLocal = pLocal; w.ppHeap = ppBuf; w.pnHeapAlloc = pnAlloc; w.nPos = 0;
  w.pCur = (pLocal && nLocalCap > 0) ? pLocal : *ppBuf;
  w.nCap = (pLocal && nLocalCap > 0) ? nLocalCap : *pnAlloc;

  while( hdrOff < hdrSize ){
    u32 serialType, fieldLen;
    const u8 *pField;
    int n;

    if( nKeyField > 0 && nField >= nKeyField ) break;
    n = skGetVarint32(pRec + hdrOff, pRec + hdrSize, &serialType);
    if( n == 0 ) return SQLITE_CORRUPT;
    hdrOff += (u32)n;
    fieldLen = (u32)dlSerialTypeLen(serialType);
    if( fieldLen > (u32)nRec - dataOff ) return SQLITE_CORRUPT;
    pField = pRec + dataOff;

    if( serialType >= 12 ){
      rc = skEmitVarlenAsc(&w, (serialType & 1) ? SORTKEY_TEXT : SORTKEY_BLOB,
                           pField, fieldLen);
      if( rc != SQLITE_OK ) return rc;
    }else if( serialType == 8 || serialType == 9 ){
      if( (rc = skWriterReserve(&w, 9))!=SQLITE_OK ) return rc;
      memcpy(w.pCur + w.nPos, serialType == 8 ? aSortKeyZero : aSortKeyOne, 9);
      w.nPos += 9;
    }else if( serialType >= 1 && serialType <= 5 ){
      i64 v = skReadIntSerial(serialType, pField);
      if( (rc = skWriterReserve(&w, 9))!=SQLITE_OK ) return rc;
      sortKeyWriteExactInt64(v, w.pCur + w.nPos);
      w.nPos += 9;
    }else if( serialType == 6 ){
      rc = skEmitInt64Asc(&w, (i64)sortKeyLoadBE64(pField));
      if( rc != SQLITE_OK ) return rc;
    }else if( serialType == 7 ){
      u8 *d;
      hasReal = 1;
      if( (rc = skWriterReserve(&w, 9))!=SQLITE_OK ) return rc;
      d = w.pCur + w.nPos;
      d[0] = SORTKEY_NUM;
      sortKeyStoreBE64(d + 1, skDoubleBitsToSortable(sortKeyLoadBE64(pField)));
      w.nPos += 9;
    }else{
      if( (rc = skWriterReserve(&w, 1))!=SQLITE_OK ) return rc;
      w.pCur[w.nPos++] = SORTKEY_NULL;
    }
    dataOff += fieldLen;
    nField++;
  }
  if( !w.pCur ){
    if( (rc = skEnsureBuf(ppBuf, pnAlloc, 0, 64))!=SQLITE_OK ) return rc;
    w.pCur = *ppBuf;
  }
  *ppOut = w.pCur;
  *pnOut = w.nPos;
  if( pbHasReal ) *pbHasReal = hasReal;
  return SQLITE_OK;
}

static int sortKeyFromRecordColl(
  const u8 *pRec, int nRec, int nKeyField, const KeyInfo *pKeyInfo,
  u8 *pLocal, int nLocalCap, u8 **ppBuf, int *pnAlloc,
  const u8 **ppOut, int *pnOut, int *pbHasReal
){
  SortKeyWriter w;
  u32 hdrSize, hdrOff, dataOff;
  int nField = 0, hasReal = 0, rc;

  if( !pRec || nRec <= 0 ) return SQLITE_CORRUPT;
  {
    int n = skGetVarint32(pRec, pRec + nRec, &hdrSize);
    if( n == 0 || hdrSize < (u32)n || hdrSize > (u32)nRec ) return SQLITE_CORRUPT;
    hdrOff = (u32)n;
  }
  dataOff = hdrSize;
  w.pLocal = pLocal; w.ppHeap = ppBuf; w.pnHeapAlloc = pnAlloc; w.nPos = 0;
  w.pCur = (pLocal && nLocalCap > 0) ? pLocal : *ppBuf;
  w.nCap = (pLocal && nLocalCap > 0) ? nLocalCap : *pnAlloc;

  while( hdrOff < hdrSize ){
    u32 serialType, fieldLen;
    const u8 *pField;
    int coll, desc, n;

    if( nKeyField > 0 && nField >= nKeyField ) break;
    n = skGetVarint32(pRec + hdrOff, pRec + hdrSize, &serialType);
    if( n == 0 ) return SQLITE_CORRUPT;
    hdrOff += (u32)n;
    fieldLen = (u32)dlSerialTypeLen(serialType);
    if( fieldLen > (u32)nRec - dataOff ) return SQLITE_CORRUPT;
    pField = pRec + dataOff;
    coll = collFromKeyInfo(pKeyInfo, nField);
    desc = descFromKeyInfo(pKeyInfo, nField);

    if( serialType >= 12 ){
      u8 tag = (serialType & 1) ? SORTKEY_TEXT : SORTKEY_BLOB;
      u32 nData = (tag == SORTKEY_TEXT)
                ? collTextLen(coll, pField, fieldLen) : fieldLen;
      if( tag == SORTKEY_TEXT && coll == SORTKEY_COLL_NOCASE ){
        rc = skEmitVarlenNocase(&w, pField, nData, desc);
      }else if( desc ){
        rc = skEmitVarlenDesc(&w, tag, pField, nData);
      }else{
        rc = skEmitVarlenAsc(&w, tag, pField, nData);
      }
      if( rc != SQLITE_OK ) return rc;
    }else if( serialType == 8 || serialType == 9 ){
      int nOut = desc ? 10 : 9;
      if( (rc = skWriterReserve(&w, nOut))!=SQLITE_OK ) return rc;
      if( desc ){
        memcpy(w.pCur + w.nPos,
               serialType == 8 ? aSortKeyZeroDesc : aSortKeyOneDesc, 10);
      }else{
        memcpy(w.pCur + w.nPos,
               serialType == 8 ? aSortKeyZero : aSortKeyOne, 9);
      }
      w.nPos += nOut;
    }else if( serialType >= 1 && serialType <= 5 ){
      i64 v = skReadIntSerial(serialType, pField);
      double d = (double)v;
      u64 x;
      memcpy(&x, &d, 8);
      rc = skEmitDoubleColl(&w, x, desc);
      if( rc != SQLITE_OK ) return rc;
    }else if( serialType == 6 ){
      rc = skEmitInt64Coll(&w, (i64)sortKeyLoadBE64(pField), desc);
      if( rc != SQLITE_OK ) return rc;
    }else if( serialType == 7 ){
      hasReal = 1;
      rc = skEmitDoubleColl(&w, sortKeyLoadBE64(pField), desc);
      if( rc != SQLITE_OK ) return rc;
    }else{
      if( (rc = skWriterReserve(&w, 1))!=SQLITE_OK ) return rc;
      w.pCur[w.nPos++] = desc ? (u8)~SORTKEY_NULL : SORTKEY_NULL;
    }
    dataOff += fieldLen;
    nField++;
  }
  if( !w.pCur ){
    if( (rc = skEnsureBuf(ppBuf, pnAlloc, 0, 64))!=SQLITE_OK ) return rc;
    w.pCur = *ppBuf;
  }
  *ppOut = w.pCur;
  *pnOut = w.nPos;
  if( pbHasReal ) *pbHasReal = hasReal;
  return SQLITE_OK;
}

int sortKeyFromRecordPrefixCollLocal(
  const u8 *pRec, int nRec, int nKeyField, const KeyInfo *pKeyInfo,
  u8 *pLocal, int nLocalCap, u8 **ppBuf, int *pnAlloc,
  const u8 **ppOut, int *pnOut, int *pbHasReal
){
  *ppOut = 0;
  *pnOut = 0;
  if( pbHasReal ) *pbHasReal = 0;
  if( skKeyInfoAllBinaryAsc(pKeyInfo, nKeyField) ){
    return sortKeyFromRecordBinaryAsc(
        pRec, nRec, nKeyField, pLocal, nLocalCap, ppBuf, pnAlloc,
        ppOut, pnOut, pbHasReal);
  }
  return sortKeyFromRecordColl(
      pRec, nRec, nKeyField, pKeyInfo, pLocal, nLocalCap, ppBuf, pnAlloc,
      ppOut, pnOut, pbHasReal);
}

int sortKeyFromRecordPrefixCollBuffer(
  const u8 *pRec, int nRec, int nKeyField, const KeyInfo *pKeyInfo,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  const u8 *pOut = 0;
  return sortKeyFromRecordPrefixCollLocal(
      pRec, nRec, nKeyField, pKeyInfo, 0, 0, ppBuf, pnAlloc, &pOut, pnOut, 0);
}

static SQLITE_INLINE int skPrepMemVarlen(Mem *pMem, u8 *pTag, u32 *pnData){
  if( pMem->flags & MEM_Zero ){
    if( pMem->n < 0 || pMem->u.nZero < 0 ) return SQLITE_CORRUPT;
    if( (u64)pMem->n + (u64)pMem->u.nZero > SORTKEY_MAX_VARLEN ) return SQLITE_TOOBIG;
    /* Expand zeroblob tails so probes match stored keys. */
    if( sqlite3VdbeMemExpandBlob(pMem)!=SQLITE_OK ) return SQLITE_NOMEM;
  }
  if( pMem->n < 0 || (pMem->n > 0 && pMem->z == 0) ) return SQLITE_CORRUPT;
  if( (u32)pMem->n > SORTKEY_MAX_VARLEN ) return SQLITE_TOOBIG;
  *pTag = (pMem->flags & MEM_Str) ? SORTKEY_TEXT : SORTKEY_BLOB;
  *pnData = (u32)pMem->n;
  return SQLITE_OK;
}

static int sortKeyFromMemBinaryAsc(
  Mem *aMem, int nField, u8 **ppBuf, int *pnAlloc, int *pnOut
){
  SortKeyWriter w;
  int i, rc;
  w.pLocal = 0; w.ppHeap = ppBuf; w.pnHeapAlloc = pnAlloc;
  w.pCur = *ppBuf; w.nCap = *pnAlloc; w.nPos = 0;
  for(i = 0; i < nField; i++){
    Mem *pMem = &aMem[i];
    int flags = pMem->flags;
    if( flags & MEM_Null ){
      if( (rc = skWriterReserve(&w, 1))!=SQLITE_OK ) return rc;
      w.pCur[w.nPos++] = SORTKEY_NULL;
    }else if( flags & (MEM_Int|MEM_IntReal) ){
      if( (rc = skEmitInt64Asc(&w, pMem->u.i))!=SQLITE_OK ) return rc;
    }else if( flags & MEM_Real ){
      u64 v;
      memcpy(&v, &pMem->u.r, 8);
      if( (rc = skEmitDoubleColl(&w, v, 0))!=SQLITE_OK ) return rc;
    }else if( flags & (MEM_Str|MEM_Blob) ){
      u8 tag; u32 nData;
      if( (rc = skPrepMemVarlen(pMem, &tag, &nData))!=SQLITE_OK ) return rc;
      if( (rc = skEmitVarlenAsc(&w, tag, (const u8*)pMem->z, nData))!=SQLITE_OK ) return rc;
    }else{
      return SQLITE_NOTFOUND;
    }
  }
  if( !w.pCur && (rc = skEnsureBuf(ppBuf, pnAlloc, 0, 64))!=SQLITE_OK ) return rc;
  *pnOut = w.nPos;
  return SQLITE_OK;
}

static int sortKeyFromMemColl(
  Mem *aMem, int nField, const KeyInfo *pKeyInfo,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  SortKeyWriter w;
  int i, rc;
  w.pLocal = 0; w.ppHeap = ppBuf; w.pnHeapAlloc = pnAlloc;
  w.pCur = *ppBuf; w.nCap = *pnAlloc; w.nPos = 0;
  for(i = 0; i < nField; i++){
    Mem *pMem = &aMem[i];
    int flags = pMem->flags;
    int coll = collFromKeyInfo(pKeyInfo, i);
    int desc = descFromKeyInfo(pKeyInfo, i);
    if( flags & MEM_Null ){
      if( (rc = skWriterReserve(&w, 1))!=SQLITE_OK ) return rc;
      w.pCur[w.nPos++] = desc ? (u8)~SORTKEY_NULL : SORTKEY_NULL;
    }else if( flags & (MEM_Int|MEM_IntReal) ){
      if( (rc = skEmitInt64Coll(&w, pMem->u.i, desc))!=SQLITE_OK ) return rc;
    }else if( flags & MEM_Real ){
      u64 v;
      memcpy(&v, &pMem->u.r, 8);
      if( (rc = skEmitDoubleColl(&w, v, desc))!=SQLITE_OK ) return rc;
    }else if( flags & (MEM_Str|MEM_Blob) ){
      u8 tag; u32 nData;
      if( (rc = skPrepMemVarlen(pMem, &tag, &nData))!=SQLITE_OK ) return rc;
      if( tag == SORTKEY_TEXT ) nData = collTextLen(coll, (const u8*)pMem->z, nData);
      if( tag == SORTKEY_TEXT && coll == SORTKEY_COLL_NOCASE ){
        rc = skEmitVarlenNocase(&w, (const u8*)pMem->z, nData, desc);
      }else if( desc ){
        rc = skEmitVarlenDesc(&w, tag, (const u8*)pMem->z, nData);
      }else{
        rc = skEmitVarlenAsc(&w, tag, (const u8*)pMem->z, nData);
      }
      if( rc != SQLITE_OK ) return rc;
    }else{
      return SQLITE_NOTFOUND;
    }
  }
  if( !w.pCur && (rc = skEnsureBuf(ppBuf, pnAlloc, 0, 64))!=SQLITE_OK ) return rc;
  *pnOut = w.nPos;
  return SQLITE_OK;
}

int sortKeyFromMemPrefixCollBuffer(
  Mem *aMem, int nMem, int nKeyField, const KeyInfo *pKeyInfo,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  int nField;
  *pnOut = 0;
  if( !aMem || nMem<=0 ) return SQLITE_NOTFOUND;
  nField = nKeyField > 0 && nKeyField < nMem ? nKeyField : nMem;
  if( skKeyInfoAllBinaryAsc(pKeyInfo, nKeyField) ){
    return sortKeyFromMemBinaryAsc(aMem, nField, ppBuf, pnAlloc, pnOut);
  }
  return sortKeyFromMemColl(aMem, nField, pKeyInfo, ppBuf, pnAlloc, pnOut);
}

int sortKeyRecordNeedsPayload(const u8 *pRec, int nRec, int nKeyField){
  u32 hdrSize;
  u32 hdrOff;
  int nField = 0;

  if( !pRec || nRec <= 0 ) return 0;

  {
    int n = skGetVarint32(pRec, pRec + nRec, &hdrSize);
    if( n == 0 || hdrSize < (u32)n || hdrSize > (u32)nRec ) return 0;
    hdrOff = (u32)n;
  }

  while( hdrOff < hdrSize ){
    u32 serialType;
    int n;

    if( nKeyField > 0 && nField >= nKeyField ) break;

    n = skGetVarint32(pRec + hdrOff, pRec + hdrSize, &serialType);
    if( n == 0 ) return 0;
    hdrOff += (u32)n;
    if( serialType==7 ) return 1;
    nField++;
  }

  return 0;
}

int sortKeyFromRecordPrefixColl(
  const u8 *pRec, int nRec, int nKeyField, const KeyInfo *pKeyInfo,
  u8 **ppOut, int *pnOut
){
  int nAlloc = 0;
  int rc;
  *ppOut = 0;
  rc = sortKeyFromRecordPrefixCollBuffer(
      pRec, nRec, nKeyField, pKeyInfo, ppOut, &nAlloc, pnOut);
  if( rc!=SQLITE_OK ){
    sqlite3_free(*ppOut);
    *ppOut = 0;
  }
  return rc;
}

int sortKeyFromInt64(i64 v, u8 *pOut, int *pnOut){
  if( sortKeyInt64FitsExact(v) ){
    sortKeyWriteExactInt64(v, pOut);
    *pnOut = 9;
    return SQLITE_OK;
  }
  *pnOut = encodeNumericInt64(pOut, v, 0);
  return SQLITE_OK;
}

/* Decode a numeric sortkey payload (without leading SORTKEY_NUM tag).
** Returns 1 if REAL (written to *pReal and big-endian IEEE bytes to pBeBuf
** when non-NULL), or 0 if INTEGER (*pInt). */
static SQLITE_INLINE int decodeNumericSortKeyRaw(
  const u8 *pIn, int nIn, i64 *pInt, double *pReal, u8 *pBeBuf
){
  double d;
  u64 x;
  if( nIn>=17 && (pIn[8]==0x01 || pIn[8]==0x80) ){
    *pInt = (i64)(sortKeyLoadBE64(pIn + 9) ^ ((u64)1 << 63));
    return 0;
  }
  x = sortKeyLoadBE64(pIn);
  x = (pIn[0] & 0x80) ? (x ^ ((u64)1 << 63)) : ~x;
  memcpy(&d, &x, 8);
  if( d >= -9223372036854775808.0 && d < 9223372036854775808.0 ){
    i64 iv = (i64)d;
    if( (double)iv == d ){ *pInt = iv; return 0; }
  }
  if( pReal ) *pReal = d;
  if( pBeBuf ){
    sortKeyStoreBE64(pBeBuf, x);
  }
  return 1;
}

static SQLITE_INLINE void decodeNumericSortKeyToRecord(
  const u8 *pIn, int nIn, u32 *pType, u32 *pLen, u8 *pOut
){
  i64 iv = 0;
  if( decodeNumericSortKeyRaw(pIn, nIn, &iv, 0, pOut) ){
    *pType = 7; *pLen = 8;
  }else{
    dlIpkSerialType(iv, pType, pLen);
    dlIpkWriteBE(pOut, iv, (int)*pLen);
  }
}

static void decodeNumericSortKeyField(
  const u8 *pIn, int nIn, SortKeyField *pField
){
  pField->eType = SORTKEY_NUM;
  pField->isReal = (u8)decodeNumericSortKeyRaw(
      pIn, nIn, &pField->iVal, &pField->rVal, 0);
}

/* Parse the field starting at pos. Returns the position after it, or -1
** when the bytes are not a well-formed field. pField is filled only when
** wanted; skipped fields cost their length scan alone. */
static int sortKeyFieldParse(
  const u8 *pSortKey, int nSortKey, int pos, int desc, int wanted,
  SortKeyField *pField, ProllyStats *pStats
){
  u8 tag = desc ? (u8)~pSortKey[pos] : pSortKey[pos];
  prollyStatAdd(pStats, nSortKeyParse, 1);

  if( tag==SORTKEY_NULL ){
    if( wanted ){
      pField->eType = SORTKEY_NULL;
      pField->desc = (u8)desc;
    }
    return pos+1;
  }
  if( tag==SORTKEY_NUM ){
    u8 aNum[18];
    const u8 *pNum = pSortKey + pos;
    int nAvail = nSortKey - pos;
    int nNum;
    if( desc ){
      int nProbe = nAvail<18 ? nAvail : 18;
      int i;
      for(i=0; i<nProbe; i++) aNum[i] = (u8)~pSortKey[pos+i];
      pNum = aNum;
    }
    nNum = numericSortKeyLen(pNum, nAvail);
    if( nNum==0 || nNum>nAvail ) return -1;
    if( wanted ){
      pField->desc = (u8)desc;
      decodeNumericSortKeyField(pNum+1, numericSortKeyPayloadLen(nNum), pField);
    }
    return pos + nNum;
  }
  if( tag==SORTKEY_TEXT || tag==SORTKEY_BLOB ){
    /* Escapes are 0x00 0x01 and the terminator 0x00 0x00, complemented
    ** under DESC. */
    const u8 zero = desc ? 0xFF : 0x00;
    const u8 esc = desc ? 0xFE : 0x01;
    int start = ++pos;
    int nData = 0;
    for(;;){
      const u8 *pZero;
      if( !desc ){
        while( pos+16<=nSortKey && memcmp(pSortKey+pos, aSortKeyZeroEsc16, 16)==0 ){ nData += 8; pos += 16; }
        if( pos+8<=nSortKey && memcmp(pSortKey+pos, aSortKeyZeroEsc16, 8)==0 ){ nData += 4; pos += 8; }
      }
      while( pos+1<nSortKey && pSortKey[pos]==zero && pSortKey[pos+1]==esc ){ nData++; pos += 2; }
      if( pos>=nSortKey ) return -1;
      pZero = sortKeyFindZeroOrFF(pSortKey + pos, pSortKey + nSortKey, desc);
      if( pZero==0 ) return -1;
      nData += (int)(pZero - (pSortKey + pos));
      pos = (int)(pZero - pSortKey);
      if( pos+1>=nSortKey ) return -1;
      if( pSortKey[pos+1]==zero ){ pos += 2; break; }
      if( pSortKey[pos+1]!=esc ) return -1;
      nData++;
      pos += 2;
    }
    if( wanted ){
      pField->eType = tag;
      pField->desc = (u8)desc;
      pField->pEnc = pSortKey + start;
      pField->nEnc = (pos - 2) - start;
      pField->nData = nData;
    }
    return pos;
  }
  return -1;
}

/* V12 short ASC numerics sort after their extended neighbours when the
** next tag is DESC. Keep the bytes and decline SQL ordering shortcuts. */
int sortKeyHasWideNumericDesc(const u8 *pKey, int nKey, int *pHas){
  int pos = 0;
  *pHas = 0;
  while( pos<nKey ){
    SortKeyField field;
    int desc = pKey[pos]>0x80;
    int end = sortKeyFieldParse(pKey, nKey, pos, desc, 1, &field, 0);
    if( end<0 ) return SQLITE_CORRUPT;
    if( !desc && field.eType==SORTKEY_NUM && end<nKey
     && pKey[end]>0x80
     && (field.isReal
          ? field.rVal>=9007199254740992.0 || field.rVal<=-9007199254740992.0
          : field.iVal>=9007199254740992LL || field.iVal<=-9007199254740992LL)
    ){
      *pHas = 1;
      return SQLITE_OK;
    }
    pos = end;
  }
  return SQLITE_OK;
}

int sortKeyInfoHasAscBeforeDesc(const KeyInfo *pKeyInfo, int nField){
  int i;
  if( !pKeyInfo || !pKeyInfo->aSortFlags ) return 0;
  if( nField > pKeyInfo->nAllField ) nField = pKeyInfo->nAllField;
  for(i=0; i<nField && i+1<pKeyInfo->nAllField; i++){
    if( !(pKeyInfo->aSortFlags[i] & KEYINFO_ORDER_DESC)
     && (pKeyInfo->aSortFlags[i+1] & KEYINFO_ORDER_DESC) ){
      return 1;
    }
  }
  return 0;
}

int sortKeyUnpackedHasWideNumericDesc(
  const KeyInfo *pKeyInfo,
  const UnpackedRecord *pIdxKey
){
  int i;
  int nField;
  if( !pKeyInfo || !pKeyInfo->aSortFlags || !pIdxKey ) return 0;
  nField = pIdxKey->nField < pKeyInfo->nAllField
    ? pIdxKey->nField : pKeyInfo->nAllField;
  for(i=0; i<nField && i+1<pKeyInfo->nAllField; i++){
    const Mem *pMem;
    if( (pKeyInfo->aSortFlags[i] & KEYINFO_ORDER_DESC)
     || !(pKeyInfo->aSortFlags[i+1] & KEYINFO_ORDER_DESC) ){
      continue;
    }
    pMem = &pIdxKey->aMem[i];
    if( pMem->flags & (MEM_Int|MEM_IntReal) ){
      if( pMem->u.i>=9007199254740992LL || pMem->u.i<=-9007199254740992LL ){
        return 1;
      }
    }else if( (pMem->flags & MEM_Real)
           && (pMem->u.r>=9007199254740992.0 || pMem->u.r<=-9007199254740992.0) ){
      return 1;
    }
  }
  return 0;
}

/* iField<0 selects the last field. iStartField/iStartPos allow resuming from
** a previously decoded field boundary on the same sortkey. */
int sortKeyFieldAtFrom(
  const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo,
  int iStartField, int iStartPos,
  int iField, SortKeyField *pField, u32 *aSerial,
  int *piNextPos, ProllyStats *pStats
){
  SortKeyField skipped;
  const u8 *aSortFlags = pKeyInfo ? pKeyInfo->aSortFlags : 0;
  int nAll = pKeyInfo ? (int)pKeyInfo->nAllField : 0;
  int hintLast = (iField<0 && nAll>0) ? (nAll - 1) : -1;
  int pos = iStartPos, nField = iStartField;
  if( nSortKey<0 || pos<0 || nField<0 || pos>nSortKey ) return SQLITE_CORRUPT;
  if( iField>=0 && nField>iField ){ nField = 0; pos = 0; }
  while( pos<nSortKey ){
    int start = pos;
    int desc = (aSortFlags && nField<nAll) ? ((aSortFlags[nField] & KEYINFO_ORDER_DESC)!=0) : 0;
    int isTarget = (nField==iField);
    int decodeNow = isTarget || nField==hintLast || aSerial!=0;
    SortKeyField *pDst;
    if( isTarget ){
      int nextPos = sortKeyDecodeFastField(pSortKey, nSortKey, pos, desc, pField);
      if( nextPos>0 ){
        if( aSerial ) aSerial[nField] = sortKeyFieldSerialClass(pField);
        if( piNextPos ) *piNextPos = nextPos;
        return SQLITE_OK;
      }
    }else if( nField!=hintLast ){
      int nextPos = sortKeySkipFastNumericOrNull(pSortKey, nSortKey, pos, desc);
      if( nextPos>0 ){
        if( iField<0 && nextPos>=nSortKey ){
          pos = sortKeyFieldParse(pSortKey, nSortKey, start, desc, 1, pField, pStats);
          if( pos<0 ) return SQLITE_CORRUPT;
          if( aSerial ) aSerial[nField] = sortKeyFieldSerialClass(pField);
          if( piNextPos ) *piNextPos = pos;
          return SQLITE_OK;
        }
        if( aSerial ) aSerial[nField] = (nextPos - start == 1) ? 0 : sortKeyFastNumSerial(pSortKey + start + 1, desc);
        pos = nextPos; nField++; continue;
      }
    }
    pDst = (isTarget || nField==hintLast) ? pField : &skipped;
    pos = sortKeyFieldParse(pSortKey, nSortKey, pos, desc, decodeNow, pDst, pStats);
    if( pos<0 ) return SQLITE_CORRUPT;
    if( aSerial ) aSerial[nField] = sortKeyFieldSerialClass(pDst);
    if( isTarget ){ if( piNextPos ) *piNextPos = pos; return SQLITE_OK; }
    if( iField<0 && pos>=nSortKey ){
      if( !decodeNow ) sortKeyFieldParse(pSortKey, nSortKey, start, desc, 1, pField, pStats);
      else if( pDst!=pField ) *pField = *pDst;
      if( piNextPos ) *piNextPos = pos;
      return SQLITE_OK;
    }
    nField++;
  }
  return SQLITE_NOTFOUND;
}
int sortKeyFieldAt(const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo,
                   int iField, SortKeyField *pField, u32 *aSerial, ProllyStats *pStats){
  return sortKeyFieldAtFrom(pSortKey, nSortKey, pKeyInfo, 0, 0, iField, pField, aSerial, 0, pStats);
}

int sortKeyFieldOffset(
  const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo, int iField
){
  SortKeyField skipped;
  const u8 *aSortFlags = pKeyInfo ? pKeyInfo->aSortFlags : 0;
  int nAll = pKeyInfo ? (int)pKeyInfo->nAllField : 0;
  int pos = 0, nField;

  for(nField=0; nField<iField; nField++){
    int desc, nextPos;
    if( pos>=nSortKey ) return -1;
    desc = (aSortFlags && nField<nAll)
         ? ((aSortFlags[nField] & KEYINFO_ORDER_DESC)!=0) : 0;
    nextPos = sortKeySkipFastNumericOrNull(pSortKey, nSortKey, pos, desc);
    pos = nextPos>0 ? nextPos
                    : sortKeyFieldParse(pSortKey, nSortKey, pos, desc, 0, &skipped, 0);
    if( pos<0 ) return -1;
  }
  return pos<nSortKey ? pos : -1;
}

void sortKeyFieldCopy(const SortKeyField *pField, u8 *pOut){
  const u8 *p = pField->pEnc;
  const u8 *pEnd = p + pField->nEnc;
  const u8 zero = pField->desc ? 0xFF : 0x00;
  if( pField->nEnc==pField->nData ){
    if( !pField->desc ){
      if( pField->nData>0 ) memcpy(pOut, p, (size_t)pField->nData);
      return;
    }
    while( p + 8 <= pEnd ){
      u64 w; memcpy(&w, p, 8); w = ~w; memcpy(pOut, &w, 8); p += 8; pOut += 8;
    }
    while( p < pEnd ) *pOut++ = (u8)~(*p++);
    return;
  }
  if( !pField->desc ){
    while( p + 16 <= pEnd && memcmp(p, aSortKeyZeroEsc16, 16)==0 ){ memset(pOut, 0, 8); p += 16; pOut += 8; }
    if( p + 8 <= pEnd && memcmp(p, aSortKeyZeroEsc16, 8)==0 ){ memset(pOut, 0, 4); p += 8; pOut += 4; }
  }
  while( p<pEnd ){
    u8 b = *p++;
    if( b==zero ){ *pOut++ = 0x00; p++; }
    else{ *pOut++ = pField->desc ? (u8)~b : b; }
  }
}

static int recordFromAllNumericSortKeyBuffer(
  const u8 *pSortKey, int nSortKey,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  u32 aType[8];
  u32 aLen[8];
  u8 aBuf[8][8];
  int nField;
  int nHdr;
  int nData;
  int nTotal;
  int off;
  int i;
  u8 *pOut;

  if( nSortKey<=0 || (nSortKey % 9)!=0 ){
    return SQLITE_NOTFOUND;
  }
  nField = nSortKey / 9;
  if( nField > 8 ) return SQLITE_NOTFOUND;

  nHdr = 1 + nField;
  nData = 0;
  for(i = 0; i < nField; i++){
    int pos = i * 9;
    if( pSortKey[pos]!=SORTKEY_NUM ){
      return SQLITE_NOTFOUND;
    }
    decodeNumericSortKeyToRecord(pSortKey + pos + 1, 8,
                                 &aType[i], &aLen[i], aBuf[i]);
    nData += (int)aLen[i];
  }

  nTotal = nHdr + nData;
  if( skEnsureRecordBuf(ppBuf, pnAlloc, nTotal)!=SQLITE_OK ) return SQLITE_NOMEM;
  pOut = *ppBuf;

  pOut[0] = (u8)nHdr;
  for(i = 0; i < nField; i++){
    pOut[1 + i] = (u8)aType[i];
  }
  off = nHdr;
  for(i = 0; i < nField; i++){
    if( aLen[i]>0 ){
      memcpy(pOut + off, aBuf[i], aLen[i]);
      off += (int)aLen[i];
    }
  }

  *pnOut = nTotal;
  return SQLITE_OK;
}

static int recordFromNumericVarlenSortKeyBuffer(
  const u8 *pSortKey, int nSortKey,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  u32 aType0;
  u32 aLen0;
  u32 aType1;
  u32 aLen1;
  u8 aBuf0[8];
  u8 tag1;
  const u8 *pData1;
  int nEnc1;
  int hasEscape = 0;
  int nHdr;
  int nTotal;
  int off;
  u8 *pOut;
  int pos;

  if( nSortKey<12
   || pSortKey[0]!=SORTKEY_NUM
   || numericSortKeyLen(pSortKey, nSortKey)!=9
   || pSortKey[nSortKey-2]!=0x00
   || pSortKey[nSortKey-1]!=0x00 ){
    return SQLITE_NOTFOUND;
  }
  tag1 = pSortKey[9];
  if( tag1!=SORTKEY_TEXT && tag1!=SORTKEY_BLOB ){
    return SQLITE_NOTFOUND;
  }

  pData1 = pSortKey + 10;
  aLen1 = 0;
  {
    int terminated = 0;
    const u8 *pZero = (const u8*)memchr(pData1, 0x00,
                                        (size_t)(nSortKey - 10));
    if( pZero==0 ) return SQLITE_NOTFOUND;
    if( pZero==pSortKey + nSortKey - 2 ){
      nEnc1 = (int)(pZero - pData1);
      aLen1 = (u32)nEnc1;
      pos = nSortKey;
      terminated = 1;
    }else{
      pos = 10;
      while( pos < nSortKey ){
        u8 b = pSortKey[pos++];
        if( b==0x00 ){
          if( pos >= nSortKey ) return SQLITE_NOTFOUND;
          if( pSortKey[pos]==0x00 ){
            nEnc1 = pos - 1 - 10;
            pos++;
            terminated = 1;
            break;
          }
          if( pSortKey[pos]!=0x01 ){
            return SQLITE_NOTFOUND;
          }
          hasEscape = 1;
          pos++;
        }
        aLen1++;
      }
    }
    if( !terminated || pos!=nSortKey ){
      return SQLITE_NOTFOUND;
    }
  }

  decodeNumericSortKeyToRecord(pSortKey + 1, 8, &aType0, &aLen0, aBuf0);
  if( sortKeyVarlenSerialType(aLen1, tag1==SORTKEY_TEXT, &aType1)!=SQLITE_OK ){
    return SQLITE_TOOBIG;
  }

  {
    sqlite3_int64 nHdr64 = skRecordHeaderSize(
        sqlite3VarintLen(aType0) + sqlite3VarintLen(aType1));
    sqlite3_int64 nTotal64 = nHdr64 + (sqlite3_int64)aLen0 + (sqlite3_int64)aLen1;
    if( nHdr64 > INT_MAX || nTotal64 > INT_MAX - SORTKEY_RECORD_SLOP ){
      return SQLITE_TOOBIG;
    }
    nHdr = (int)nHdr64;
    nTotal = (int)nTotal64;
  }
  if( skEnsureRecordBuf(ppBuf, pnAlloc, nTotal)!=SQLITE_OK ) return SQLITE_NOMEM;
  pOut = *ppBuf;

  off = putVarint32(pOut, (u32)nHdr);
  off += putVarint32(pOut + off, aType0);
  off += putVarint32(pOut + off, aType1);
  if( aLen0>0 ){
    memcpy(pOut + off, aBuf0, aLen0);
    off += (int)aLen0;
  }
  if( aLen1>0 ){
    if( !hasEscape ){
      memcpy(pOut + off, pData1, aLen1);
    }else{
      const u8 *pSrc = pData1;
      const u8 *pEnd = pData1 + nEnc1;
      u8 *pDst = pOut + off;
      while( pSrc < pEnd ){
        if( pSrc+1 < pEnd && pSrc[0]==0x00 && pSrc[1]==0x01 ){
          *pDst++ = 0x00;
          pSrc += 2;
        }else{
          *pDst++ = *pSrc++;
        }
      }
    }
  }

  *pnOut = nTotal;
  return SQLITE_OK;
}

#define SORTKEY_SMALL_BLOB_FAST_MAX 64

static int recordFromNumericSmallBlobSortKeyBuffer(
  const u8 *pSortKey, int nSortKey,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  u32 aType0;
  u32 aLen0;
  u32 aType1;
  u8 aBuf0[8];
  u8 aBlob[SORTKEY_SMALL_BLOB_FAST_MAX];
  int pos;
  int nBlob = 0;
  int nHdr;
  int nTotal;
  int off;
  u8 *pOut;

  if( nSortKey<12
   || pSortKey[0]!=SORTKEY_NUM
   || numericSortKeyLen(pSortKey, nSortKey)!=9
   || pSortKey[9]!=SORTKEY_BLOB ){
    return SQLITE_NOTFOUND;
  }

  pos = 10;
  {
    int terminated = 0;
    while( pos < nSortKey ){
      u8 b = pSortKey[pos++];
      if( b==0x00 ){
        if( pos >= nSortKey ) return SQLITE_NOTFOUND;
        if( pSortKey[pos]==0x00 ){
          pos++;
          terminated = 1;
          break;
        }
        if( pSortKey[pos]!=0x01 ) return SQLITE_NOTFOUND;
        pos++;
        b = 0x00;
      }
      if( nBlob >= SORTKEY_SMALL_BLOB_FAST_MAX ) return SQLITE_NOTFOUND;
      aBlob[nBlob++] = b;
    }
    if( !terminated || pos!=nSortKey ){
      return SQLITE_NOTFOUND;
    }
  }

  decodeNumericSortKeyToRecord(pSortKey + 1, 8, &aType0, &aLen0, aBuf0);
  aType1 = (u32)nBlob * 2 + 12;

  if( aType1<128 ){
    nHdr = 3;
  }else{
    nHdr = (int)skRecordHeaderSize(
        sqlite3VarintLen(aType0) + sqlite3VarintLen(aType1));
  }
  nTotal = nHdr + (int)aLen0 + nBlob;
  if( skEnsureRecordBuf(ppBuf, pnAlloc, nTotal)!=SQLITE_OK ) return SQLITE_NOMEM;
  pOut = *ppBuf;

  if( aType1<128 ){
    pOut[0] = 3;
    pOut[1] = (u8)aType0;
    pOut[2] = (u8)aType1;
    off = 3;
  }else{
    off = putVarint32(pOut, (u32)nHdr);
    off += putVarint32(pOut + off, aType0);
    off += putVarint32(pOut + off, aType1);
  }
  if( aLen0>0 ){
    memcpy(pOut + off, aBuf0, aLen0);
    off += (int)aLen0;
  }
  if( nBlob>0 ){
    memcpy(pOut + off, aBlob, nBlob);
  }

  *pnOut = nTotal;
  return SQLITE_OK;
}

typedef struct SkDecodedFields SkDecodedFields;
struct SkDecodedFields {
  u32 *aType;
  u32 *aLen;
  const u8 **aFieldPtr;
  int *aEncLen;
  u8 (*aIntBuf)[8];
  u8 *pHeap;
  int nFields;
  int nCap;
};

static int skFieldArraysGrow(SkDecodedFields *p){
  /* Wide index: grow the five parallel arrays. Truncating used to
  ** drop trailing fields and corrupt the decoded record. */
  sqlite3_int64 nNew = (sqlite3_int64)p->nCap * 2;
  sqlite3_int64 nByte = nNew * (sizeof(const u8*) + 8
                              + sizeof(u32)*2 + sizeof(int));
  u8 *pNew = (u8*)sqlite3_malloc64((sqlite3_uint64)nByte);
  const u8 **aNewFieldPtr;
  u8 (*aNewIntBuf)[8];
  u32 *aNewType;
  u32 *aNewLen;
  int *aNewEncLen;
  int i;
  if( !pNew ) return SQLITE_NOMEM;
  aNewFieldPtr = (const u8**)pNew;
  aNewIntBuf = (u8(*)[8])(pNew + nNew*sizeof(const u8*));
  aNewType = (u32*)(pNew + nNew*(sizeof(const u8*) + 8));
  aNewLen = aNewType + nNew;
  aNewEncLen = (int*)(aNewLen + nNew);
  memcpy(aNewFieldPtr, p->aFieldPtr, (size_t)p->nFields*sizeof(const u8*));
  memcpy(aNewIntBuf, p->aIntBuf, (size_t)p->nFields*8);
  memcpy(aNewType, p->aType, (size_t)p->nFields*sizeof(u32));
  memcpy(aNewLen, p->aLen, (size_t)p->nFields*sizeof(u32));
  memcpy(aNewEncLen, p->aEncLen, (size_t)p->nFields*sizeof(int));
  /* Pointers into the old aIntBuf must follow the payloads. */
  for(i = 0; i < p->nFields; i++){
    if( p->aFieldPtr[i]==p->aIntBuf[i] ) aNewFieldPtr[i] = aNewIntBuf[i];
  }
  sqlite3_free(p->pHeap);
  p->pHeap = pNew;
  p->aFieldPtr = aNewFieldPtr;
  p->aIntBuf = aNewIntBuf;
  p->aType = aNewType;
  p->aLen = aNewLen;
  p->aEncLen = aNewEncLen;
  p->nCap = (int)nNew;
  return SQLITE_OK;
}

static int skEmitRecordFromFields(
  const SkDecodedFields *p,
  const u8 *pSortKeyEnd,
  u8 **ppBuf,
  int *pnAlloc,
  int *pnOut
){
  sqlite3_int64 nHdrBody = 0;
  sqlite3_int64 nHdr64;
  sqlite3_int64 nData64 = 0;
  sqlite3_int64 nTotal64;
  int nHdr, nTotal, off, i, rc;
  u8 *pOut;

  for(i = 0; i < p->nFields; i++){
    nHdrBody += sqlite3VarintLen(p->aType[i]);
    nData64 += (sqlite3_int64)p->aLen[i];
  }
  nHdr64 = skRecordHeaderSize(nHdrBody);
  nTotal64 = nHdr64 + nData64;
  if( nHdr64 > INT_MAX || nTotal64 > INT_MAX - SORTKEY_RECORD_SLOP ){
    return SQLITE_TOOBIG;
  }
  nHdr = (int)nHdr64;
  nTotal = (int)nTotal64;
  rc = skEnsureRecordBuf(ppBuf, pnAlloc, nTotal);
  if( rc!=SQLITE_OK ) return rc;
  pOut = *ppBuf;

  off = putVarint32(pOut, (u32)nHdr);
  for(i = 0; i < p->nFields; i++){
    off += putVarint32(pOut + off, p->aType[i]);
  }

  for(i = 0; i < p->nFields; i++){
    u32 serialType = p->aType[i];
    u32 fieldLen = p->aLen[i];

    if( fieldLen == 0 ) continue;

    if( serialType <= 6 || serialType == 7 ){
      memcpy(pOut + off, p->aIntBuf[i], fieldLen);
      off += (int)fieldLen;
    }else if( (u32)p->aEncLen[i] == fieldLen ){
      memcpy(pOut + off, p->aFieldPtr[i], fieldLen);
      off += (int)fieldLen;
    }else{
      const u8 *pSrc = p->aFieldPtr[i];
      int j = 0;
      u32 written = 0;
      while( written < fieldLen ){
        if( pSrc+j+1 < pSortKeyEnd
         && pSrc[j] == 0x00 && pSrc[j+1] == 0x01 ){
          pOut[off++] = 0x00;
          j += 2;
        }else if( pSrc+j < pSortKeyEnd ){
          pOut[off++] = pSrc[j];
          j++;
        }else{
          pOut[off++] = 0x00;
        }
        written++;
      }
    }
  }

  *pnOut = nTotal;
  return SQLITE_OK;
}

int recordFromSortKeyBuffer(
  const u8 *pSortKey, int nSortKey,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  u32 aTypeStk[64];
  u32 aLenStk[64];
  const u8 *aFieldPtrStk[64];
  int aEncLenStk[64];
  u8 aIntBufStk[64][8];
  SkDecodedFields f;
  int rc = SQLITE_OK;
  int pos = 0;

  *pnOut = 0;

  if( nSortKey <= 0 ){
    rc = skEnsureRecordBuf(ppBuf, pnAlloc, 1);
    if( rc!=SQLITE_OK ) return rc;
    (*ppBuf)[0] = 1;
    *pnOut = 1;
    return SQLITE_OK;
  }

  rc = recordFromAllNumericSortKeyBuffer(pSortKey, nSortKey,
                                         ppBuf, pnAlloc, pnOut);
  if( rc!=SQLITE_NOTFOUND ) return rc;
  rc = recordFromNumericSmallBlobSortKeyBuffer(pSortKey, nSortKey,
                                               ppBuf, pnAlloc, pnOut);
  if( rc!=SQLITE_NOTFOUND ) return rc;
  rc = recordFromNumericVarlenSortKeyBuffer(pSortKey, nSortKey,
                                            ppBuf, pnAlloc, pnOut);
  if( rc!=SQLITE_NOTFOUND ) return rc;

  f.aType = aTypeStk;
  f.aLen = aLenStk;
  f.aFieldPtr = aFieldPtrStk;
  f.aEncLen = aEncLenStk;
  f.aIntBuf = aIntBufStk;
  f.pHeap = 0;
  f.nFields = 0;
  f.nCap = 64;
  rc = SQLITE_OK;

  while( pos < nSortKey ){
    u8 tag;

    if( f.nFields==f.nCap ){
      rc = skFieldArraysGrow(&f);
      if( rc!=SQLITE_OK ) goto record_from_sortkey_done;
    }

    tag = pSortKey[pos++];

    if( tag == SORTKEY_NULL ){
      f.aType[f.nFields] = 0;
      f.aLen[f.nFields] = 0;
      f.aFieldPtr[f.nFields] = 0;
      f.aEncLen[f.nFields] = 0;
      f.nFields++;

    }else if( tag == SORTKEY_NUM ){
      int nNum;
      pos--;
      nNum = numericSortKeyLen(pSortKey + pos, nSortKey - pos);
      if( nNum==0 ){
        rc = SQLITE_CORRUPT;
        goto record_from_sortkey_done;
      }
      decodeNumericSortKeyToRecord(pSortKey + pos + 1,
                                   numericSortKeyPayloadLen(nNum),
                                   &f.aType[f.nFields], &f.aLen[f.nFields],
                                   f.aIntBuf[f.nFields]);
      pos += nNum;
      f.aFieldPtr[f.nFields] = f.aIntBuf[f.nFields];
      f.aEncLen[f.nFields] = 0;
      f.nFields++;

    }else if( tag == SORTKEY_TEXT || tag == SORTKEY_BLOB ){
      int start = pos;
      int dataLen = 0;
      int terminated = 0;
      while( pos < nSortKey ){
        const u8 *p0 = pSortKey + pos;
        const u8 *pZero = sortKeyFindZeroOrFF(p0, pSortKey + nSortKey, 0);
        if( pZero==0 ){
          rc = SQLITE_CORRUPT;
          goto record_from_sortkey_done;
        }
        {
          int gap = (int)(pZero - p0);
          dataLen += gap;
          pos += gap;
        }
        if( pos + 1 >= nSortKey ){
          rc = SQLITE_CORRUPT;
          goto record_from_sortkey_done;
        }
        if( pSortKey[pos+1] == 0x00 ){
          pos += 2;
          terminated = 1;
          break;
        }else if( pSortKey[pos+1] == 0x01 ){
          dataLen++;
          pos += 2;
        }else{
          rc = SQLITE_CORRUPT;
          goto record_from_sortkey_done;
        }
      }
      if( !terminated ){
        rc = SQLITE_CORRUPT;
        goto record_from_sortkey_done;
      }
      if( sortKeyVarlenSerialType((u32)dataLen, tag == SORTKEY_TEXT,
                                  &f.aType[f.nFields])!=SQLITE_OK ){
        rc = SQLITE_TOOBIG;
        goto record_from_sortkey_done;
      }
      f.aLen[f.nFields] = (u32)dataLen;
      f.aFieldPtr[f.nFields] = pSortKey + start;
      f.aEncLen[f.nFields] = (pos - 2) - start;
      f.nFields++;

    }else{
      rc = SQLITE_CORRUPT;
      goto record_from_sortkey_done;
    }
  }

  rc = skEmitRecordFromFields(&f, pSortKey + nSortKey, ppBuf, pnAlloc, pnOut);

record_from_sortkey_done:
  sqlite3_free(f.pHeap);
  return rc;
}

static int sortKeyHasDescFields(const KeyInfo *pKeyInfo){
  int i;
  if( !pKeyInfo || !pKeyInfo->aSortFlags ) return 0;
  for(i=0; i<pKeyInfo->nAllField; i++){
    if( pKeyInfo->aSortFlags[i] & KEYINFO_ORDER_DESC ) return 1;
  }
  return 0;
}

int recordFromSortKeyBufferColl(
  const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo,
  u8 **ppBuf, int *pnAlloc, int *pnOut
){
  u8 *pNorm = 0;
  int nNormAlloc = 0;
  int pos = 0;
  int nField = 0;
  int rc;

  if( !sortKeyHasDescFields(pKeyInfo) ){
    return recordFromSortKeyBuffer(pSortKey, nSortKey, ppBuf, pnAlloc, pnOut);
  }
  if( nSortKey<0 ) return SQLITE_CORRUPT;
  if( nSortKey>0 ){
    pNorm = sqlite3_malloc(nSortKey);
    if( !pNorm ) return SQLITE_NOMEM;
    nNormAlloc = nSortKey;
  }

  while( pos<nSortKey ){
    int desc = descFromKeyInfo(pKeyInfo, nField);
    u8 tag = desc ? (u8)~pSortKey[pos] : pSortKey[pos];
    pNorm[pos] = tag;

    if( tag==SORTKEY_NULL ){
      pos++;
    }else if( tag==SORTKEY_NUM ){
      u8 aNum[18];
      int nAvail = nSortKey - pos;
      int nNum;
      int i;
      int nProbe = nAvail<18 ? nAvail : 18;
      for(i=0; i<nProbe; i++){
        aNum[i] = desc ? (u8)~pSortKey[pos+i] : pSortKey[pos+i];
      }
      nNum = numericSortKeyLen(aNum, nAvail);
      if( nNum==0 || nNum>nAvail ){
        sqlite3_free(pNorm);
        return SQLITE_CORRUPT;
      }
      for(i=0; i<nNum; i++){
        pNorm[pos+i] = desc ? (u8)~pSortKey[pos+i] : pSortKey[pos+i];
      }
      pos += nNum;
    }else if( tag==SORTKEY_TEXT || tag==SORTKEY_BLOB ){
      int terminated = 0;
      pos++;
      while( pos<nSortKey ){
        u8 b = desc ? (u8)~pSortKey[pos] : pSortKey[pos];
        pNorm[pos++] = b;
        if( b==0x00 ){
          u8 b2;
          if( pos>=nSortKey ){
            sqlite3_free(pNorm);
            return SQLITE_CORRUPT;
          }
          b2 = desc ? (u8)~pSortKey[pos] : pSortKey[pos];
          pNorm[pos++] = b2;
          if( b2==0x00 ){
            terminated = 1;
            break;
          }
          if( b2!=0x01 ){
            sqlite3_free(pNorm);
            return SQLITE_CORRUPT;
          }
        }
      }
      if( !terminated ){
        sqlite3_free(pNorm);
        return SQLITE_CORRUPT;
      }
    }else{
      sqlite3_free(pNorm);
      return SQLITE_CORRUPT;
    }
    nField++;
  }

  rc = recordFromSortKeyBuffer(pNorm, nSortKey, ppBuf, pnAlloc, pnOut);
  if( nNormAlloc ) sqlite3_free(pNorm);
  return rc;
}

#endif
