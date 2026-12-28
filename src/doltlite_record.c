
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "vdbeInt.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "sortkey.h"
#include "prolly_diff.h"
#include "prolly_xxhash.h"
#include <string.h>
#include <stdio.h>

static i64 doltliteRowidHash(const u8 *p, int n){
  u64 h;
  if( !p || n<=0 ) return 1;
  h = ((u64)prollyXXH32(p, n, 0)<<32) | (u64)prollyXXH32(p, n, 0x9e3779b9U);
  h &= ((u64)1<<63)-1;
  return h ? (i64)h : 1;
}

static int doltliteRecordFirstInt(const u8 *pRec, int nRec, i64 *pOut){
  u64 hdr = 0, serial = 0;
  int nHdrBytes, nSerialBytes, nBody;
  const u8 *pEnd;
  const u8 *pBody;

  if( !pRec || nRec<=0 ) return 0;
  pEnd = pRec + nRec;
  nHdrBytes = dlReadVarint(pRec, pEnd, &hdr);
  if( nHdrBytes<=0 || hdr<(u64)nHdrBytes+1 || hdr>(u64)nRec ) return 0;
  nSerialBytes = dlReadVarint(pRec+nHdrBytes, pRec+(int)hdr, &serial);
  if( nSerialBytes<=0 || nHdrBytes+nSerialBytes>(int)hdr ) return 0;
  pBody = pRec + (int)hdr;
  nBody = nRec - (int)hdr;
  if( serial==8 ){ *pOut = 0; return 1; }
  if( serial==9 ){ *pOut = 1; return 1; }
  if( serial>=1 && serial<=6 ){
    int nB = dlSerialTypeLen(serial);
    if( nB<=0 || nB>nBody ) return 0;
    *pOut = dlReadIntBytes(pBody, nB);
    return 1;
  }
  if( serial==7 ){
    u64 bits = 0;
    double d = 0.0;
    int i;
    if( nBody<8 ) return 0;
    for(i=0; i<8; i++) bits = (bits<<8) | pBody[i];
    memcpy(&d, &bits, 8);
    if( d >= -9223372036854775808.0 && d < 9223372036854775808.0 ){
      i64 iv = (i64)d;
      if( (double)iv == d ){
        *pOut = iv;
        return 1;
      }
    }
    return 0;
  }
  return 0;
}

/* A key the sort-key codec cannot express still gets a stable rowid from the
** raw bytes; an allocation failure must surface instead of changing the hash. */
int doltliteSyntheticRowidFromRecord(const u8 *pRec, int nRec,
    const KeyInfo *pKeyInfo, i64 *pRowid){
  i64 v = 0;
  u8 *pSk = 0;
  int nAlloc = 0, nSk = 0;
  int rc = SQLITE_NOTFOUND;
  int nKeyField = pKeyInfo ? pKeyInfo->nKeyField : 0;

  if( nKeyField==1 && doltliteRecordFirstInt(pRec, nRec, &v) ){
    *pRowid = v;
    return SQLITE_OK;
  }
  if( pKeyInfo ){
    rc = sortKeyFromRecordPrefixCollBuffer(
        pRec, nRec, nKeyField, pKeyInfo, &pSk, &nAlloc, &nSk);
  }
  if( rc==SQLITE_OK ){
    *pRowid = doltliteRowidHash(pSk, nSk);
  }else if( rc!=SQLITE_NOMEM ){
    *pRowid = doltliteRowidHash(pRec, nRec);
    rc = SQLITE_OK;
  }
  sqlite3_free(pSk);
  return rc;
}

int doltliteSyntheticRowidFromSortKey(const u8 *pSortKey, int nSortKey,
    const KeyInfo *pKeyInfo, i64 *pRowid){
  u8 *pRec = 0;
  int nAlloc = 0, nRec = 0;
  i64 v;
  int rc = SQLITE_NOTFOUND;
  int nKeyField = pKeyInfo ? pKeyInfo->nKeyField : 0;

  if( pKeyInfo ){
    rc = recordFromSortKeyBufferColl(
        pSortKey, nSortKey, pKeyInfo, &pRec, &nAlloc, &nRec);
  }
  if( rc==SQLITE_OK && nKeyField==1 && doltliteRecordFirstInt(pRec, nRec, &v) ){
    *pRowid = v;
  }else if( rc!=SQLITE_NOMEM ){
    *pRowid = doltliteRowidHash(pSortKey, nSortKey);
    rc = SQLITE_OK;
  }
  sqlite3_free(pRec);
  return rc;
}

static int doltliteSerialTypeOf(const DoltliteSerialValue *pVal, u32 *pType, u32 *pLen){
  if( pVal->eType == SQLITE_NULL ){ *pType = 0; *pLen = 0; return 1; }
  if( pVal->eType == SQLITE_INTEGER ){
    i64 v = pVal->i;
    if( v==0 ){ *pType = 8; *pLen = 0; return 1; }
    if( v==1 ){ *pType = 9; *pLen = 0; return 1; }
    if( v>=-128 && v<=127 ){ *pType = 1; *pLen = 1; return 1; }
    if( v>=-32768 && v<=32767 ){ *pType = 2; *pLen = 2; return 1; }
    if( v>=-8388608 && v<=8388607 ){ *pType = 3; *pLen = 3; return 1; }
    if( v>=-2147483648LL && v<=2147483647LL ){ *pType = 4; *pLen = 4; return 1; }
    if( v>=-140737488355328LL && v<=140737488355327LL ){ *pType = 5; *pLen = 6; return 1; }
    *pType = 6; *pLen = 8; return 1;
  }
  if( pVal->eType == SQLITE_FLOAT ){ *pType = 7; *pLen = 8; return 1; }
  if( pVal->eType == SQLITE_TEXT || pVal->eType == SQLITE_BLOB ){
    u64 st;
    if( pVal->n < 0 ) return 0;
    st = (u64)pVal->n * 2 + (pVal->eType == SQLITE_TEXT ? 13 : 12);
    if( st > (u64)0x7fffffff ) return 0;
    *pType = (u32)st;
    *pLen = (u32)pVal->n;
    return 1;
  }
  *pType = 0;
  *pLen = 0;
  return 1;
}

static void doltliteSerialPut(u8 *pOut, const DoltliteSerialValue *pVal, u32 serialType){
  i64 v;
  int nByte, i;
  if( serialType==0 || serialType==8 || serialType==9 ) return;
  if( serialType==7 ){
    sqlite3_uint64 u;
    memcpy(&u, &pVal->r, 8);
    v = (i64)u;
    nByte = 8;
  }else if( serialType>=1 && serialType<=6 ){
    v = pVal->i;
    nByte = dlSerialTypeLen(serialType);
  }else{
    if( serialType>=12 ) memcpy(pOut, pVal->p, (size_t)pVal->n);
    return;
  }
  for(i=nByte-1; i>=0; i--){
    pOut[i] = (u8)(v & 0xFF);
    v >>= 8;
  }
}

int doltliteFieldValuesEqual(
  int aType, const u8 *pA, int nA, int aOff,
  int bType, const u8 *pB, int nB, int bOff
){
  i64 ai, bi;
  int aLen, bLen;

  if( aType==0 && bType==0 ) return 1;
  if( aType==0 || bType==0 ) return 0;

  {
    int aIsInt = (aType>=1 && aType<=6) || aType==8 || aType==9;
    int bIsInt = (bType>=1 && bType<=6) || bType==8 || bType==9;
    if( aIsInt && bIsInt ){
      if( aType==8 )      ai = 0;
      else if( aType==9 ) ai = 1;
      else{
        aLen = dlSerialTypeLen(aType);
        if( aOff<0 || aOff+aLen>nA ) return 0;
        ai = dlReadIntBytes(pA+aOff, aLen);
      }
      if( bType==8 )      bi = 0;
      else if( bType==9 ) bi = 1;
      else{
        bLen = dlSerialTypeLen(bType);
        if( bOff<0 || bOff+bLen>nB ) return 0;
        bi = dlReadIntBytes(pB+bOff, bLen);
      }
      return ai==bi;
    }
  }

  if( aType==7 && bType==7 ){
    u64 ar = 0, br = 0;
    int i;
    if( aOff<0 || aOff+8>nA ) return 0;
    if( bOff<0 || bOff+8>nB ) return 0;
    for(i=0; i<8; i++) ar = (ar<<8) | pA[aOff+i];
    for(i=0; i<8; i++) br = (br<<8) | pB[bOff+i];
    /* The stored IEEE bits. Numeric == treats -0.0 and 0.0 as the same
    ** value, but a commit records them as different bytes. */
    return ar==br;
  }

  if( aType != bType ) return 0;
  aLen = dlSerialTypeLen(aType);
  if( aLen<0 ) return 0;
  if( aOff<0 || aOff+aLen>nA ) return 0;
  if( bOff<0 || bOff+aLen>nB ) return 0;
  return memcmp(pA+aOff, pB+bOff, aLen)==0;
}

static void applyRealAffinity(DoltliteSerialValue *pVal, u8 affinity){
#ifndef SQLITE_OMIT_FLOATING_POINT
  if( affinity==SQLITE_AFF_REAL && pVal->eType==SQLITE_INTEGER ){
    pVal->eType = SQLITE_FLOAT;
    pVal->r = (double)pVal->i;
    pVal->i = 0;
  }
#else
  (void)pVal;
  (void)affinity;
#endif
}

int doltliteSerialValuesEqual(
  const DoltliteSerialValue *pA,
  const DoltliteSerialValue *pB
){
  if( pA->eType != pB->eType ) return 0;
  switch( pA->eType ){
    case SQLITE_NULL:
      return 1;
    case SQLITE_INTEGER:
      return pA->i == pB->i;
    case SQLITE_FLOAT: {
      u64 aBits = 0, bBits = 0;
      memcpy(&aBits, &pA->r, 8);
      memcpy(&bBits, &pB->r, 8);
      return aBits == bBits;
    }
    case SQLITE_TEXT:
    case SQLITE_BLOB:
      if( pA->n != pB->n ) return 0;
      return pA->n==0 || memcmp(pA->p, pB->p, (size_t)pA->n)==0;
    default:
      return 0;
  }
}

static int copySerialValue(
  const DoltliteSerialValue *pSrc,
  DoltliteSerialValue *pDst
){
  memset(pDst, 0, sizeof(*pDst));
  if( !pSrc ){
    pDst->eType = SQLITE_NULL;
    return SQLITE_OK;
  }
  *pDst = *pSrc;
  pDst->p = 0;
  if( (pSrc->eType==SQLITE_TEXT || pSrc->eType==SQLITE_BLOB) && pSrc->n>0 ){
    void *pCopy = sqlite3_malloc(pSrc->n);
    if( !pCopy ) return SQLITE_NOMEM;
    memcpy(pCopy, pSrc->p, (size_t)pSrc->n);
    pDst->p = pCopy;
  }
  return SQLITE_OK;
}

static int recordColValuesEqual(
  const DoltliteColInfo *pFromCi, int fromCol,
  const DoltliteRecordInfo *pFromRi, const u8 *pFromRec, int nFromRec,
  const DoltliteColInfo *pToCi, int toCol,
  const DoltliteRecordInfo *pToRi, const u8 *pToRec, int nToRec
){
  int fromRec = (pFromCi && pFromCi->aColToRec
                 && fromCol>=0 && fromCol<pFromCi->nCol)
                ? pFromCi->aColToRec[fromCol] : fromCol;
  int toRec = (pToCi && pToCi->aColToRec
               && toCol>=0 && toCol<pToCi->nCol)
              ? pToCi->aColToRec[toCol] : toCol;
  u8 fromAff = (pFromCi && pFromCi->aAffinity
                && fromCol>=0 && fromCol<pFromCi->nCol)
               ? pFromCi->aAffinity[fromCol] : SQLITE_AFF_BLOB;
  u8 toAff = (pToCi && pToCi->aAffinity
              && toCol>=0 && toCol<pToCi->nCol)
             ? pToCi->aAffinity[toCol] : SQLITE_AFF_BLOB;
  DoltliteSerialValue vFrom, vTo;

  if( fromRec>=0 && fromRec<pFromRi->nField
   && toRec>=0 && toRec<pToRi->nField
   && (pFromRi->aType[fromRec]==pToRi->aType[toRec]
       || (fromAff!=SQLITE_AFF_REAL && toAff!=SQLITE_AFF_REAL)) ){
    return doltliteFieldValuesEqual(
        pFromRi->aType[fromRec], pFromRec, nFromRec, pFromRi->aOffset[fromRec],
        pToRi->aType[toRec],     pToRec,   nToRec,   pToRi->aOffset[toRec]);
  }
  memset(&vFrom, 0, sizeof(vFrom));
  vFrom.eType = SQLITE_NULL;
  if( fromRec>=0 && fromRec<pFromRi->nField ){
    if( doltliteSerialValueFromField(pFromRec, nFromRec, pFromRi, fromRec,
                                     &vFrom)!=SQLITE_OK ){
      return 0;
    }
    applyRealAffinity(&vFrom, fromAff);
  }else if( pFromCi && pFromCi->aDefault && fromCol>=0 && fromCol<pFromCi->nCol ){
    vFrom = pFromCi->aDefault[fromCol];
  }
  memset(&vTo, 0, sizeof(vTo));
  vTo.eType = SQLITE_NULL;
  if( toRec>=0 && toRec<pToRi->nField ){
    if( doltliteSerialValueFromField(pToRec, nToRec, pToRi, toRec,
                                     &vTo)!=SQLITE_OK ){
      return 0;
    }
    applyRealAffinity(&vTo, toAff);
  }else if( pToCi && pToCi->aDefault && toCol>=0 && toCol<pToCi->nCol ){
    vTo = pToCi->aDefault[toCol];
  }
  return doltliteSerialValuesEqual(&vFrom, &vTo);
}

/* A field the record lacks still holds a value when its column has a
** default: the row reads as that default. */
static int recordFieldHoldsValue(
  const DoltliteColInfo *ci, int iCol,
  const DoltliteRecordInfo *ri, int iRec
){
  if( iRec<ri->nField ) return 1;
  return ci->aDefault && ci->aDefault[iCol].eType!=SQLITE_NULL;
}

static int recordFieldIsNonNull(
  const DoltliteColInfo *ci, int iCol,
  const DoltliteRecordInfo *ri, int iRec
){
  if( iRec<ri->nField ) return ri->aType[iRec]!=0;
  return ci->aDefault && ci->aDefault[iCol].eType!=SQLITE_NULL;
}

/* -2: VIRTUAL (present, unstored). -1: not stored on this side. */
static int recordColSlot(const DoltliteColInfo *ci, int i){
  if( doltliteColIsVirtual(ci, i) ) return -2;
  return ci->aColToRec ? ci->aColToRec[i] : i;
}

static int recordFindColByName(const DoltliteColInfo *ci, const char *zName){
  int j;
  for(j=0; j<ci->nCol; j++){
    if( sqlite3_stricmp(ci->azName[j], zName)==0 ) return j;
  }
  return -1;
}

void doltliteRecordColMapClear(DoltliteRecordColMap *pMap){
  sqlite3_free(pMap->aToRecTo);
  sqlite3_free(pMap->aToRecFrom);
  sqlite3_free(pMap->aToColFrom);
  sqlite3_free(pMap->aFromRec);
  sqlite3_free(pMap->aFromMatched);
  memset(pMap, 0, sizeof(*pMap));
}

int doltliteRecordColMapInit(
  const DoltliteColInfo *pFrom,
  const DoltliteColInfo *pTo,
  DoltliteRecordColMap *pMap
){
  int i, j;
  memset(pMap, 0, sizeof(*pMap));
  pMap->nTo = pTo->nCol;
  pMap->nFrom = pFrom->nCol;
  if( pTo->nCol>0 ){
    pMap->aToRecTo = sqlite3_malloc(pTo->nCol * (int)sizeof(int));
    pMap->aToRecFrom = sqlite3_malloc(pTo->nCol * (int)sizeof(int));
    pMap->aToColFrom = sqlite3_malloc(pTo->nCol * (int)sizeof(int));
    if( !pMap->aToRecTo || !pMap->aToRecFrom || !pMap->aToColFrom ){
      doltliteRecordColMapClear(pMap);
      return SQLITE_NOMEM;
    }
  }
  if( pFrom->nCol>0 ){
    pMap->aFromRec = sqlite3_malloc(pFrom->nCol * (int)sizeof(int));
    pMap->aFromMatched = sqlite3_malloc(pFrom->nCol * (int)sizeof(u8));
    if( !pMap->aFromRec || !pMap->aFromMatched ){
      doltliteRecordColMapClear(pMap);
      return SQLITE_NOMEM;
    }
    memset(pMap->aFromMatched, 0, pFrom->nCol * (int)sizeof(u8));
    for(j=0; j<pFrom->nCol; j++){
      pMap->aFromRec[j] = recordColSlot(pFrom, j);
    }
  }
  for(i=0; i<pTo->nCol; i++){
    pMap->aToRecTo[i] = recordColSlot(pTo, i);
    pMap->aToRecFrom[i] = -1;
    pMap->aToColFrom[i] = -1;
    j = recordFindColByName(pFrom, pTo->azName[i]);
    if( j>=0 ){
      pMap->aToRecFrom[i] = pMap->aFromRec[j];
      pMap->aToColFrom[i] = j;
      pMap->aFromMatched[j] = 1;
    }
  }
  return SQLITE_OK;
}

void doltliteCompareSchemaRecords(
  const u8 *pFromRec, int nFromRec,
  const u8 *pToRec,   int nToRec,
  const DoltliteColInfo *pFromCi,
  const DoltliteColInfo *pToCi,
  const DoltliteRecordColMap *pColMap,
  int bShortCircuit,
  int *pnDiffer,
  int *pnModified
){
  DoltliteRecordInfo fromRi = {0}, toRi = {0};
  int i;
  int nDiffer = 0;
  int nModified = 0;

  if( pnDiffer ) *pnDiffer = 0;
  if( pnModified ) *pnModified = 0;
  if( !pFromRec || !pToRec || !pFromCi || !pToCi ) return;
  doltliteParseRecord(pFromRec, nFromRec, &fromRi);
  doltliteParseRecord(pToRec,   nToRec,   &toRi);

  for(i=0; i<pToCi->nCol; i++){
    int toRec, fromCol, fromRec;
    if( pColMap ){
      toRec = pColMap->aToRecTo ? pColMap->aToRecTo[i] : i;
      fromRec = pColMap->aToRecFrom ? pColMap->aToRecFrom[i] : -1;
      fromCol = pColMap->aToColFrom ? pColMap->aToColFrom[i] : -1;
    }else{
      toRec = recordColSlot(pToCi, i);
      fromCol = recordFindColByName(pFromCi, pToCi->azName[i]);
      fromRec = fromCol>=0 ? recordColSlot(pFromCi, fromCol) : -1;
    }
    if( toRec<0 && fromRec<0 ) continue;
    if( fromCol<0 ){
      if( toRec<0 ) continue;
      nModified++;
      if( recordFieldHoldsValue(pToCi, i, &toRi, toRec) ){
        nDiffer++;
        if( bShortCircuit ) goto done;
      }
      continue;
    }
    if( toRec<0 ){
      if( bShortCircuit
       && recordFieldIsNonNull(pFromCi, fromCol, &fromRi, fromRec) ){
        nDiffer++;
        goto done;
      }
      continue;
    }
    if( fromRec<0 ){
      if( bShortCircuit ){
        if( recordFieldIsNonNull(pToCi, i, &toRi, toRec) ){
          nDiffer++;
          goto done;
        }
      }else{
        nModified++;
        if( recordFieldHoldsValue(pToCi, i, &toRi, toRec) ) nDiffer++;
      }
      continue;
    }
    if( !recordColValuesEqual(
            pFromCi, fromCol, &fromRi, pFromRec, nFromRec,
            pToCi,   i,       &toRi,   pToRec,   nToRec) ){
      nDiffer++;
      nModified++;
      if( bShortCircuit ) goto done;
    }
  }

  for(i=0; i<pFromCi->nCol; i++){
    int fromRec;
    if( pColMap ){
      if( pColMap->aFromMatched && pColMap->aFromMatched[i] ) continue;
      fromRec = pColMap->aFromRec ? pColMap->aFromRec[i] : i;
    }else{
      if( recordFindColByName(pToCi, pFromCi->azName[i])>=0 ) continue;
      fromRec = recordColSlot(pFromCi, i);
    }
    if( fromRec<0 || !recordFieldHoldsValue(pFromCi, i, &fromRi, fromRec) ){
      continue;
    }
    nDiffer++;
    if( bShortCircuit ) goto done;
  }

done:
  if( pnDiffer ) *pnDiffer = nDiffer;
  if( pnModified ) *pnModified = nModified;
  doltliteRecordInfoClear(&fromRi);
  doltliteRecordInfoClear(&toRi);
}

static int isDiffNonPkStored(const DoltliteColInfo *ci, int i, int *piSlot){
  int iSlot = ci->aColToRec ? ci->aColToRec[i] : i;
  if( iSlot<0 || i==ci->iPkCol || (!ci->bHasRowid && iSlot<ci->nPk) ){
    return 0;
  }
  *piSlot = iSlot;
  return 1;
}

static u8 diffColAffinity(const DoltliteColInfo *ci, int i){
  return (ci && ci->aAffinity && i>=0 && i<ci->nCol)
         ? ci->aAffinity[i] : SQLITE_AFF_BLOB;
}

static int diffLayoutAppendSlot(
  DoltliteDiffLayout *pLayout,
  int iFrom, int iTo,
  u8 fromAff, u8 toAff,
  const DoltliteSerialValue *pFromDflt,
  const DoltliteSerialValue *pToDflt,
  struct DoltliteDiffSlot **ppSlot
){
  struct DoltliteDiffSlot *pSlot = &pLayout->aSlot[pLayout->nSlot];
  int rc;
  pSlot->iFrom = iFrom;
  pSlot->iTo = iTo;
  pSlot->fromAff = fromAff;
  pSlot->toAff = toAff;
  rc = copySerialValue(pFromDflt, &pSlot->fromDflt);
  if( rc==SQLITE_OK ){
    rc = copySerialValue(pToDflt, &pSlot->toDflt);
  }
  pLayout->nSlot++;
  if( ppSlot ) *ppSlot = pSlot;
  return rc;
}

int doltliteDiffLayoutInit(
  DoltliteDiffLayout *pLayout,
  const DoltliteColInfo *pFrom,
  const DoltliteColInfo *pTo
){
  int i, j;
  int moved = 0;
  int dfltChanged = 0;
  int active = 0;
  int nFromMax = 0, nToMax = 0;
  int nCap;
  int rc = SQLITE_OK;
  u8 *aFromMatched = 0;
  u8 *aToMatched = 0;
  DoltliteSerialValue nullVal;

  memset(&nullVal, 0, sizeof(nullVal));
  nullVal.eType = SQLITE_NULL;

  if( pFrom->nCol==0 || pTo->nCol==0 ) return SQLITE_OK;
  nCap = pFrom->nCol + pTo->nCol;
  pLayout->aSlot = sqlite3_malloc64((sqlite3_uint64)nCap * sizeof(*pLayout->aSlot));
  aFromMatched = sqlite3_malloc64((sqlite3_uint64)nCap);
  if( !pLayout->aSlot || !aFromMatched ){
    rc = SQLITE_NOMEM;
    goto fail;
  }
  memset(pLayout->aSlot, 0, (size_t)nCap * sizeof(*pLayout->aSlot));
  memset(aFromMatched, 0, (size_t)nCap);
  aToMatched = aFromMatched + pFrom->nCol;

  for(j=0; j<pFrom->nCol; j++){
    int s = pFrom->aColToRec ? pFrom->aColToRec[j] : j;
    if( s+1 > nFromMax ) nFromMax = s+1;
  }
  for(i=0; i<pTo->nCol; i++){
    int s = pTo->aColToRec ? pTo->aColToRec[i] : i;
    if( s+1 > nToMax ) nToMax = s+1;
  }

  for(i=0; i<pTo->nCol; i++){
    int iTo;
    if( !isDiffNonPkStored(pTo, i, &iTo) ) continue;
    for(j=0; j<pFrom->nCol; j++){
      int iFrom;
      struct DoltliteDiffSlot *pSlot;
      if( sqlite3_stricmp(pFrom->azName[j], pTo->azName[i])!=0 ) continue;
      aFromMatched[j] = 1;
      aToMatched[i] = 1;
      if( !isDiffNonPkStored(pFrom, j, &iFrom) ) break;
      rc = diffLayoutAppendSlot(pLayout, iFrom, iTo,
          diffColAffinity(pFrom, j), diffColAffinity(pTo, i),
          pFrom->aDefault ? &pFrom->aDefault[j] : 0,
          pTo->aDefault ? &pTo->aDefault[i] : 0, &pSlot);
      if( rc!=SQLITE_OK ) goto fail;
      moved |= iFrom!=iTo;
      if( !doltliteSerialValuesEqual(&pSlot->fromDflt, &pSlot->toDflt) ){
        dfltChanged = 1;
      }
      break;
    }
  }

  /* Without slot shifts, an unmatched column at the same slot with the same
  ** affinity and default is indistinguishable from an in-place RENAME COLUMN
  ** and keeps zero-diff semantics. */
  if( !moved ){
    for(i=0; i<pTo->nCol; i++){
      int iTo;
      u8 toAff;
      const DoltliteSerialValue *pToDflt;
      if( aToMatched[i] || !isDiffNonPkStored(pTo, i, &iTo) ) continue;
      toAff = diffColAffinity(pTo, i);
      pToDflt = pTo->aDefault ? &pTo->aDefault[i] : &nullVal;
      for(j=0; j<pFrom->nCol; j++){
        int iFrom;
        u8 fromAff;
        const DoltliteSerialValue *pFromDflt;
        if( aFromMatched[j] || !isDiffNonPkStored(pFrom, j, &iFrom) ) continue;
        if( iFrom!=iTo ) continue;
        fromAff = diffColAffinity(pFrom, j);
        pFromDflt = pFrom->aDefault ? &pFrom->aDefault[j] : &nullVal;
        if( fromAff!=toAff || !doltliteSerialValuesEqual(pFromDflt, pToDflt) ) continue;
        aFromMatched[j] = 1;
        aToMatched[i] = 1;
        rc = diffLayoutAppendSlot(pLayout, iFrom, iTo, fromAff, toAff,
            pFrom->aDefault ? &pFrom->aDefault[j] : 0,
            pTo->aDefault ? &pTo->aDefault[i] : 0, 0);
        if( rc!=SQLITE_OK ) goto fail;
        break;
      }
    }
  }

  for(i=0; i<pTo->nCol; i++){
    int iTo;
    struct DoltliteDiffSlot *pSlot;
    if( aToMatched[i] || !isDiffNonPkStored(pTo, i, &iTo) ) continue;
    rc = diffLayoutAppendSlot(pLayout, -1, iTo,
        SQLITE_AFF_BLOB, diffColAffinity(pTo, i),
        0, pTo->aDefault ? &pTo->aDefault[i] : 0, &pSlot);
    if( rc!=SQLITE_OK ) goto fail;
    if( iTo<nFromMax || pSlot->toDflt.eType!=SQLITE_NULL ){
      active = 1;
    }
  }

  for(j=0; j<pFrom->nCol; j++){
    int iFrom;
    struct DoltliteDiffSlot *pSlot;
    if( aFromMatched[j] || !isDiffNonPkStored(pFrom, j, &iFrom) ) continue;
    rc = diffLayoutAppendSlot(pLayout, iFrom, -1,
        diffColAffinity(pFrom, j), SQLITE_AFF_BLOB,
        pFrom->aDefault ? &pFrom->aDefault[j] : 0, 0, &pSlot);
    if( rc!=SQLITE_OK ) goto fail;
    if( iFrom<nToMax || pSlot->fromDflt.eType!=SQLITE_NULL ){
      active = 1;
    }
  }

  sqlite3_free(aFromMatched);
  if( !moved && !dfltChanged && !active ) doltliteDiffLayoutClear(pLayout);
  return SQLITE_OK;

fail:
  sqlite3_free(aFromMatched);
  doltliteDiffLayoutClear(pLayout);
  return rc;
}

void doltliteDiffLayoutClear(DoltliteDiffLayout *pLayout){
  int i;
  if( pLayout->aSlot ){
    for(i=0; i<pLayout->nSlot; i++){
      sqlite3_free((void*)pLayout->aSlot[i].fromDflt.p);
      sqlite3_free((void*)pLayout->aSlot[i].toDflt.p);
    }
    sqlite3_free(pLayout->aSlot);
  }
  memset(pLayout, 0, sizeof(*pLayout));
}

static int diffReadSlotValue(
  const u8 *pRec, int nRec, const DoltliteRecordInfo *pInfo,
  int iField, u8 aff, const DoltliteSerialValue *pDflt,
  DoltliteSerialValue *pOut
){
  if( iField<pInfo->nField ){
    if( doltliteSerialValueFromField(pRec, nRec, pInfo, iField, pOut)!=SQLITE_OK ){
      return 0;
    }
    applyRealAffinity(pOut, aff);
  }else{
    *pOut = *pDflt;
  }
  return 1;
}

static int doltliteDiffSharedValuesEqual(
  void *pCompare,
  const u8 *pFrom, int nFrom,
  const u8 *pTo, int nTo,
  int *pEqual
){
  const DoltliteDiffLayout *pLayout = pCompare;
  DoltliteRecordInfo from = {0}, to = {0};
  int i, rc = SQLITE_OK;

  if( nFrom>0 ) rc = doltliteParseRecordStrict(pFrom, nFrom, &from);
  if( rc==SQLITE_OK && nTo>0 ) rc = doltliteParseRecordStrict(pTo, nTo, &to);
  *pEqual = rc==SQLITE_OK;
  for(i=0; *pEqual && i<pLayout->nSlot; i++){
    int f = pLayout->aSlot[i].iFrom;
    int t = pLayout->aSlot[i].iTo;
    if( f<0 ){
      if( t<to.nField || pLayout->aSlot[i].toDflt.eType!=SQLITE_NULL ){
        *pEqual = 0;
      }
      continue;
    }
    if( t<0 ){
      if( f<from.nField || pLayout->aSlot[i].fromDflt.eType!=SQLITE_NULL ){
        *pEqual = 0;
      }
      continue;
    }
    if( f<from.nField && t<to.nField
     && (from.aType[f]==to.aType[t]
         || (pLayout->aSlot[i].fromAff!=SQLITE_AFF_REAL
             && pLayout->aSlot[i].toAff!=SQLITE_AFF_REAL)) ){
      *pEqual = doltliteFieldValuesEqual(
          from.aType[f], pFrom, nFrom, from.aOffset[f],
          to.aType[t], pTo, nTo, to.aOffset[t]);
    }else{
      DoltliteSerialValue vFrom, vTo;
      if( !diffReadSlotValue(pFrom, nFrom, &from, f,
                             pLayout->aSlot[i].fromAff,
                             &pLayout->aSlot[i].fromDflt, &vFrom)
       || !diffReadSlotValue(pTo, nTo, &to, t,
                             pLayout->aSlot[i].toAff,
                             &pLayout->aSlot[i].toDflt, &vTo) ){
        *pEqual = 0;
        break;
      }
      *pEqual = doltliteSerialValuesEqual(&vFrom, &vTo);
    }
  }
  doltliteRecordInfoClear(&from);
  doltliteRecordInfoClear(&to);
  return rc;
}

int doltliteDiffRecordsEqual(
  void *pCompare,
  const u8 *pFrom, int nFrom,
  const u8 *pTo, int nTo,
  int *pEqual
){
  int rc = prollyValuesEqual(pFrom, nFrom, pTo, nTo, pEqual);
  if( rc==SQLITE_OK && *pEqual ){
    return doltliteDiffSharedValuesEqual(pCompare, pFrom, nFrom,
                                         pTo, nTo, pEqual);
  }
  return rc;
}

typedef struct GenEval GenEval;
struct GenEval {
  sqlite3 *db;
  sqlite3_stmt *pDel;
  sqlite3_stmt *pIns;
  sqlite3_stmt **apSel;
  int nSel;
  int *aBind;
  int nBind;
};

static void genEvalFree(void *p){
  GenEval *ev = (GenEval*)p;
  int i;
  if( !ev ) return;
  if( ev->apSel ){
    for(i=0; i<ev->nSel; i++) sqlite3_finalize(ev->apSel[i]);
    sqlite3_free(ev->apSel);
  }
  sqlite3_finalize(ev->pDel);
  sqlite3_finalize(ev->pIns);
  sqlite3_free(ev->aBind);
  if( ev->db ) sqlite3_close(ev->db);
  sqlite3_free(ev);
}

void doltliteFreeColInfo(DoltliteColInfo *ci){
  int i;
  for(i=0; i<ci->nCol; i++){
    sqlite3_free(ci->azName[i]);
    if( ci->azDecl ) sqlite3_free(ci->azDecl[i]);
    if( ci->aDefault ) sqlite3_free((void*)ci->aDefault[i].p);
  }
  genEvalFree(ci->pGenEval);
  sqlite3_free(ci->azName);
  sqlite3_free(ci->azDecl);
  sqlite3_free(ci->aAffinity);
  sqlite3_free(ci->aColToRec);
  sqlite3_free(ci->aGenerated);
  sqlite3_free(ci->aDefault);
  sqlite3_free(ci->aPkSortFlags);
  if( ci->azPkColl ){
    for(i=0; i<ci->nPk; i++) sqlite3_free(ci->azPkColl[i]);
    sqlite3_free(ci->azPkColl);
  }
  sqlite3_free(ci->zCreateSql);
  sqlite3_free(ci->zTable);
  ci->azName = 0;
  ci->azDecl = 0;
  ci->aAffinity = 0;
  ci->aColToRec = 0;
  ci->aGenerated = 0;
  ci->aDefault = 0;
  ci->aPkSortFlags = 0;
  ci->azPkColl = 0;
  ci->zCreateSql = 0;
  ci->zTable = 0;
  ci->pGenEval = 0;
  ci->nCol = 0;
  ci->nPk = 0;
  ci->bHasRowid = 0;
}

static int recordEvalColumnDefault(
  sqlite3 *db,
  Table *pTab,
  int iCol,
  u8 enc,
  sqlite3_value **ppVal,
  u8 *pAffinity
){
  Column *pCol;
  Expr *pDflt;
  int rc;

  *ppVal = 0;
  if( pAffinity ) *pAffinity = SQLITE_AFF_BLOB;
  if( !db || !pTab || iCol<0 || iCol>=pTab->nCol ) return SQLITE_OK;
  pCol = &pTab->aCol[iCol];
  if( pAffinity ) *pAffinity = pCol->affinity;
  if( !pCol->iDflt || (pCol->colFlags & COLFLAG_GENERATED)!=0 ){
    return SQLITE_OK;
  }
  pDflt = sqlite3ColumnExpr(pTab, pCol);
  if( !pDflt ) return SQLITE_OK;
  rc = sqlite3ValueFromExpr(db, pDflt, enc, pCol->affinity, ppVal);
  if( rc!=SQLITE_OK ){
    sqlite3ValueFree(*ppVal);
    *ppVal = 0;
  }
  return rc;
}

int doltliteRecordBindColumnDefault(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  int iParam,
  Table *pTab,
  int iCol
){
  sqlite3_value *pVal = 0;
  u8 affinity = SQLITE_AFF_BLOB;
  int rc = recordEvalColumnDefault(db, pTab, iCol, ENC(db), &pVal, &affinity);
  if( rc!=SQLITE_OK ) return rc;
  if( !pVal ) return sqlite3_bind_null(pStmt, iParam);
#ifndef SQLITE_OMIT_FLOATING_POINT
  if( affinity==SQLITE_AFF_REAL && sqlite3_value_type(pVal)==SQLITE_INTEGER ){
    rc = sqlite3_bind_double(pStmt, iParam, sqlite3_value_double(pVal));
  }else
#endif
  {
    rc = sqlite3_bind_value(pStmt, iParam, pVal);
  }
  sqlite3ValueFree(pVal);
  return rc;
}

static int loadColumnDefault(
  sqlite3 *db,
  Table *pTab,
  int iTabCol,
  DoltliteSerialValue *pOut
){
  sqlite3_value *pVal = 0;
  u8 affinity = SQLITE_AFF_BLOB;
  int eType, rc;

  memset(pOut, 0, sizeof(*pOut));
  pOut->eType = SQLITE_NULL;
  rc = recordEvalColumnDefault(db, pTab, iTabCol, SQLITE_UTF8, &pVal, &affinity);
  if( rc!=SQLITE_OK || !pVal ) return rc;
  eType = sqlite3_value_type(pVal);
  if( eType==SQLITE_INTEGER ){
    pOut->eType = SQLITE_INTEGER;
    pOut->i = sqlite3_value_int64(pVal);
    applyRealAffinity(pOut, affinity);
  }else if( eType==SQLITE_FLOAT ){
    pOut->eType = SQLITE_FLOAT;
    pOut->r = sqlite3_value_double(pVal);
  }else if( eType==SQLITE_TEXT || eType==SQLITE_BLOB ){
    const void *pSrc = 0;
    int n = 0;
    u8 *pCopy;
    rc = doltliteValueTextOrBlob(pVal, eType, &pSrc, &n);
    if( rc==SQLITE_OK ){
      pCopy = sqlite3_malloc64((sqlite3_uint64)n + 1);
      if( !pCopy ){
        rc = SQLITE_NOMEM;
      }else{
        if( n>0 && pSrc ) memcpy(pCopy, pSrc, (size_t)n);
        pCopy[n] = 0;
        pOut->eType = eType;
        pOut->p = pCopy;
        pOut->n = n;
      }
    }
  }
  sqlite3ValueFree(pVal);
  return rc;
}

static int columnNamesLoadCreateSql(sqlite3 *db, DoltliteColInfo *ci){
  sqlite3_stmt *pStmt = 0;
  char *zSql;
  int rc;
  const char *zCreate;

  zSql = sqlite3_mprintf(
      "SELECT sql FROM main.sqlite_master"
      " WHERE type='table' AND name=%Q COLLATE NOCASE",
      ci->zTable);
  if( !zSql ) return SQLITE_NOMEM;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return rc;
  if( sqlite3_step(pStmt)==SQLITE_ROW ){
    zCreate = (const char*)sqlite3_column_text(pStmt, 0);
    if( zCreate && zCreate[0] ){
      ci->zCreateSql = sqlite3_mprintf("%s", zCreate);
      if( !ci->zCreateSql ){
        sqlite3_finalize(pStmt);
        return SQLITE_NOMEM;
      }
    }
  }
  return sqlite3_finalize(pStmt);
}

/* iPkCol is a rowid alias. WITHOUT ROWID has no integer key; treating
** INTEGER pk as an alias yields raw key bytes and drops xBestIndex pk
** constraints. */
static int colNamesLoadTableMeta(
  sqlite3 *db, const char *zSchema, const char *zTable, DoltliteColInfo *ci
){
  Table *pTab;
  int i, rc = SQLITE_OK;

  sqlite3_mutex_enter(db->mutex);
  pTab = sqlite3FindTable(db, zTable, zSchema);
  if( !pTab ){
    ci->bHasRowid = 1;
    sqlite3_mutex_leave(db->mutex);
    return SQLITE_OK;
  }
  ci->bHasRowid = HasRowid(pTab);
  if( ci->bHasRowid && pTab->iPKey>=0 ){
    for(i=0; i<ci->nCol; i++){
      if( sqlite3_stricmp(ci->azName[i],
            pTab->aCol[pTab->iPKey].zCnName)==0 ){
        ci->iPkCol = i;
        break;
      }
    }
  }
  if( !ci->bHasRowid ){
    Index *pPk = sqlite3PrimaryKeyIndex(pTab);
    if( pPk && pPk->nKeyCol>0 ){
      ci->nPk = pPk->nKeyCol;
      ci->aPkSortFlags = sqlite3_malloc(pPk->nKeyCol);
      ci->azPkColl = sqlite3MallocZero(
          (sqlite3_uint64)pPk->nKeyCol * sizeof(char*));
      if( !ci->aPkSortFlags || !ci->azPkColl ){
        rc = SQLITE_NOMEM;
        goto meta_done;
      }
      for(i=0; i<pPk->nKeyCol; i++){
        ci->aPkSortFlags[i] = pPk->aSortOrder[i];
        ci->azPkColl[i] = sqlite3_mprintf("%s", pPk->azColl[i]);
        if( !ci->azPkColl[i] ){
          rc = SQLITE_NOMEM;
          goto meta_done;
        }
      }
    }
  }
  if( ci->nCol>0 ){
    ci->aDefault = sqlite3_malloc64(
        (sqlite3_uint64)ci->nCol * sizeof(DoltliteSerialValue));
    if( !ci->aDefault ){ rc = SQLITE_NOMEM; goto meta_done; }
    memset(ci->aDefault, 0,
           (size_t)ci->nCol * sizeof(DoltliteSerialValue));
    for(i=0; i<ci->nCol; i++) ci->aDefault[i].eType = SQLITE_NULL;
    for(i=0; rc==SQLITE_OK && i<ci->nCol; i++){
      int iTabCol = sqlite3ColumnIndex(pTab, ci->azName[i]);
      rc = loadColumnDefault(db, pTab, iTabCol, &ci->aDefault[i]);
    }
  }

meta_done:
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

static int colNamesBuildColToRec(
  DoltliteColInfo *ci,
  const int *aPk,
  const int *aRecPos,
  const int *aStoredPk,
  const int *aStoredDecl,
  int nPkCols,
  int nStored
){
  int i;
  if( ci->nCol<=0 ) return SQLITE_OK;
  ci->aColToRec = sqlite3_malloc(ci->nCol * (int)sizeof(int));
  if( !ci->aColToRec ) return SQLITE_NOMEM;
  for(i=0; i<ci->nCol; i++) ci->aColToRec[i] = -1;
  if( ci->bHasRowid ){
    /* Declared order over record slots: a stored generated column consumes one.
    ** A virtual column keeps -1. */
    for(i=0; i<ci->nCol; i++){
      if( aRecPos[i]>=0 ) ci->aColToRec[i] = aRecPos[i];
    }
  }else{
    /* Clustered: key columns in key order, then other stored columns in
    ** declared order (generated included). */
    int iSlot, iNonPk = nPkCols;
    for(i=0; i<ci->nCol; i++){
      if( aPk[i]>0 ) ci->aColToRec[i] = aPk[i] - 1;
    }
    for(iSlot=0; iSlot<nStored; iSlot++){
      if( aStoredPk[iSlot]>0 ) continue;
      if( aStoredDecl[iSlot]>=0 ){
        ci->aColToRec[aStoredDecl[iSlot]] = iNonPk;
      }
      iNonPk++;
    }
  }
  return SQLITE_OK;
}

static int columnNamesLoad(
  sqlite3 *db, const char *zSchema, const char *zTable, DoltliteColInfo *ci,
  int includeGen
){
  char *zSql;
  sqlite3_stmt *pStmt = 0;
  int rc, nCol;
  int nPkCols = 0;
  int *aPk = 0;
  int *aRecPos = 0;
  int *aStoredPk = 0;
  int *aStoredDecl = 0;
  u8 *aGen = 0;
  int nStored = 0;
  int nRecPos = 0;

  memset(ci, 0, sizeof(*ci));
  ci->iPkCol = -1;
  /* table_xinfo lists generated columns. STORED occupies a record field so
  ** later columns sit one slot further; VIRTUAL occupies nothing.
  ** hidden: 0 ordinary, 2 virtual generated, 3 stored generated. */
  zSql = sqlite3_mprintf("PRAGMA \"%w\".table_xinfo(\"%w\")", zSchema, zTable);
  if( !zSql ) return SQLITE_NOMEM;

  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return rc;

  nCol = 0;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ) nCol++;
  if( rc!=SQLITE_DONE ) goto done;
  sqlite3_reset(pStmt);

  if( nCol==0 ){
    rc = SQLITE_OK;
    goto done;
  }

  ci->azName = sqlite3MallocZero((sqlite3_uint64)nCol * sizeof(char*));
  aPk = sqlite3_malloc(nCol * (int)sizeof(int));
  aRecPos = sqlite3_malloc(nCol * (int)sizeof(int));
  aStoredPk = sqlite3_malloc(nCol * (int)sizeof(int));
  aStoredDecl = sqlite3_malloc(nCol * (int)sizeof(int));
  if( includeGen ) aGen = sqlite3MallocZero((sqlite3_uint64)nCol);
  if( !ci->azName || !aPk || !aRecPos || !aStoredPk || !aStoredDecl
   || (includeGen && !aGen) ){
    rc = SQLITE_NOMEM;
    goto done;
  }

  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
    int pk = sqlite3_column_int(pStmt, 5);
    int hidden = sqlite3_column_int(pStmt, 6);

    if( hidden==1 || (hidden==2 && !includeGen) ) continue;
    if( hidden==3 && !includeGen ){
      /* Stored: occupies a field every later column sits behind. */
      aStoredPk[nStored] = pk;
      aStoredDecl[nStored] = -1;
      nStored++;
      nRecPos++;
      continue;
    }

    if( hidden!=2 ){
      if( pk>0 ) nPkCols++;
      aPk[ci->nCol] = pk;
      aRecPos[ci->nCol] = nRecPos++;
      aStoredPk[nStored] = pk;
      aStoredDecl[nStored] = ci->nCol;
      nStored++;
      if( aGen ){
        aGen[ci->nCol] = hidden==3 ? DOLTLITE_GEN_STORED : DOLTLITE_GEN_NONE;
      }
    }else{
      aPk[ci->nCol] = 0;
      aRecPos[ci->nCol] = -1;
      if( aGen ) aGen[ci->nCol] = DOLTLITE_GEN_VIRTUAL;
    }
    ci->azName[ci->nCol] = sqlite3_mprintf("%s", zName ? zName : "");
    if( !ci->azName[ci->nCol] ){ rc = SQLITE_NOMEM; goto done; }
    ci->nCol++;
  }
  if( rc!=SQLITE_DONE ) goto done;

  rc = colNamesLoadTableMeta(db, zSchema, zTable, ci);
  if( rc!=SQLITE_OK ) goto done;

  rc = colNamesBuildColToRec(ci, aPk, aRecPos, aStoredPk, aStoredDecl,
                             nPkCols, nStored);
  if( rc!=SQLITE_OK ) goto done;

  if( includeGen && ci->nCol>0 ){
    ci->aGenerated = sqlite3_malloc(ci->nCol);
    if( !ci->aGenerated ){ rc = SQLITE_NOMEM; goto done; }
    memcpy(ci->aGenerated, aGen, (size_t)ci->nCol);
  }

  sqlite3_finalize(pStmt);
  pStmt = 0;

  if( includeGen ){
    ci->zTable = sqlite3_mprintf("%s", zTable ? zTable : "");
    if( !ci->zTable ){ rc = SQLITE_NOMEM; goto done; }
    rc = columnNamesLoadCreateSql(db, ci);
  }

done:
  sqlite3_free(aPk);
  sqlite3_free(aRecPos);
  sqlite3_free(aStoredPk);
  sqlite3_free(aStoredDecl);
  sqlite3_free(aGen);
  sqlite3_finalize(pStmt);
  if( rc!=SQLITE_OK ) doltliteFreeColInfo(ci);
  return rc;
}

int doltliteGetColumnNames(sqlite3 *db, const char *zTable, DoltliteColInfo *ci){
  return columnNamesLoad(db, "main", zTable, ci, 0);
}

int doltliteGetReaderColumnNames(
  sqlite3 *db, const char *zTable, DoltliteColInfo *ci
){
  return columnNamesLoad(db, "main", zTable, ci, 1);
}

/* Serial type lengths for 1-byte varints (< 128); 0x80 flags reserved
** serial types 10 and 11 so an 8-byte SWAR batch rejects them in one check. */
static const u8 aDlSmallSerialLen[128] = {
   0,  1,  2,  3,  4,  6,  8,  8,  0,  0, 0x80, 0x80, 0,  0,  1,  1,
   2,  2,  3,  3,  4,  4,  5,  5,  6,  6,  7,  7,  8,  8,  9,  9,
  10, 10, 11, 11, 12, 12, 13, 13, 14, 14, 15, 15, 16, 16, 17, 17,
  18, 18, 19, 19, 20, 20, 21, 21, 22, 22, 23, 23, 24, 24, 25, 25,
  26, 26, 27, 27, 28, 28, 29, 29, 30, 30, 31, 31, 32, 32, 33, 33,
  34, 34, 35, 35, 36, 36, 37, 37, 38, 38, 39, 39, 40, 40, 41, 41,
  42, 42, 43, 43, 44, 44, 45, 45, 46, 46, 47, 47, 48, 48, 49, 49,
  50, 50, 51, 51, 52, 52, 53, 53, 54, 54, 55, 55, 56, 56, 57, 57
};

int doltliteParseRecordStrict(
  const u8 *pData,
  int nData,
  DoltliteRecordInfo *pInfo
){
  const u64 kHigh = ((u64)0x80808080U << 32) | 0x80808080U;
  const u8 *p;
  const u8 *pEnd;
  u64 hdrSize;
  int hdrBytes, off;
  const u8 *pHdrEnd;
  int nField = 0;

  /* Reclaim a previous Grow() heap if the layout matches ours. Poisoned
  ** (0xff) structs have nAlloc out of range and are left alone. */
  if( pInfo->aType
   && pInfo->aType!=pInfo->aTypeSpace
   && pInfo->nAlloc>DOLTLITE_RECORD_INLINE_FIELDS
   && pInfo->nAlloc<=DOLTLITE_MAX_RECORD_FIELDS
   && pInfo->aOffset==pInfo->aType + pInfo->nAlloc ){
    sqlite3_free(pInfo->aType);
  }
  doltliteRecordInfoInit(pInfo);
  if( !pData || nData < 1 ) return SQLITE_CORRUPT;
  p = pData;
  pEnd = pData + nData;

  if( p[0]<0x80 ){
    hdrSize = p[0];
    hdrBytes = 1;
  }else{
    hdrBytes = dlReadVarint(p, pEnd, &hdrSize);
    if( hdrBytes<=0 ) return SQLITE_CORRUPT;
  }
  if( hdrSize < (u64)hdrBytes || hdrSize > (u64)nData ) return SQLITE_CORRUPT;
  p += hdrBytes;
  pHdrEnd = pData + (int)hdrSize;
  off = (int)hdrSize;

  while( p < pHdrEnd ){
    if( (size_t)(pHdrEnd - p) >= 8 && nField + 8 <= DOLTLITE_MAX_RECORD_FIELDS ){
      u64 w;
      memcpy(&w, p, 8);
      if( (w & kHigh)==0 ){
        u32 t0 = p[0], t1 = p[1], t2 = p[2], t3 = p[3];
        u32 t4 = p[4], t5 = p[5], t6 = p[6], t7 = p[7];
        u32 l0 = aDlSmallSerialLen[t0], l1 = aDlSmallSerialLen[t1];
        u32 l2 = aDlSmallSerialLen[t2], l3 = aDlSmallSerialLen[t3];
        u32 l4 = aDlSmallSerialLen[t4], l5 = aDlSmallSerialLen[t5];
        u32 l6 = aDlSmallSerialLen[t6], l7 = aDlSmallSerialLen[t7];
        int s01, s23, s45, s67, s03, s07;
        if( ((l0 | l1 | l2 | l3 | l4 | l5 | l6 | l7) & 0x80U)!=0 ){
          goto parse_corrupt;
        }
        s01 = (int)(l0 + l1);
        s23 = (int)(l2 + l3);
        s45 = (int)(l4 + l5);
        s67 = (int)(l6 + l7);
        s03 = s01 + s23;
        s07 = s03 + (s45 + s67);
        if( s07 > nData - off ) goto parse_corrupt;
        if( nField + 8 > pInfo->nAlloc ){
          if( doltliteRecordInfoGrowCopy(pInfo, nField, nField + 8)!=SQLITE_OK ){
            doltliteRecordInfoClear(pInfo);
            return SQLITE_NOMEM;
          }
        }
        {
          int *aType = pInfo->aType + nField;
          int *aOffset = pInfo->aOffset + nField;
          int o4 = off + s03;
          aType[0] = (int)t0; aType[1] = (int)t1;
          aType[2] = (int)t2; aType[3] = (int)t3;
          aType[4] = (int)t4; aType[5] = (int)t5;
          aType[6] = (int)t6; aType[7] = (int)t7;
          aOffset[0] = off;
          aOffset[1] = off + (int)l0;
          aOffset[2] = off + s01;
          aOffset[3] = off + s01 + (int)l2;
          aOffset[4] = o4;
          aOffset[5] = o4 + (int)l4;
          aOffset[6] = o4 + s45;
          aOffset[7] = o4 + s45 + (int)l6;
          off = o4 + (s45 + s67);
          nField += 8;
          p += 8;
          continue;
        }
      }
    }
    if( (size_t)(pHdrEnd - p) >= 4 && nField + 4 <= DOLTLITE_MAX_RECORD_FIELDS ){
      u32 w4;
      memcpy(&w4, p, 4);
      if( (w4 & 0x80808080U)==0 ){
        u32 t0 = p[0], t1 = p[1], t2 = p[2], t3 = p[3];
        u32 l0 = aDlSmallSerialLen[t0], l1 = aDlSmallSerialLen[t1];
        u32 l2 = aDlSmallSerialLen[t2], l3 = aDlSmallSerialLen[t3];
        int s01, s03;
        if( ((l0 | l1 | l2 | l3) & 0x80U)!=0 ){
          goto parse_corrupt;
        }
        s01 = (int)(l0 + l1);
        s03 = s01 + (int)(l2 + l3);
        if( s03 > nData - off ) goto parse_corrupt;
        if( nField + 4 > pInfo->nAlloc ){
          if( doltliteRecordInfoGrowCopy(pInfo, nField, nField + 4)!=SQLITE_OK ){
            doltliteRecordInfoClear(pInfo);
            return SQLITE_NOMEM;
          }
        }
        {
          int *aType = pInfo->aType + nField;
          int *aOffset = pInfo->aOffset + nField;
          aType[0] = (int)t0; aType[1] = (int)t1;
          aType[2] = (int)t2; aType[3] = (int)t3;
          aOffset[0] = off;
          aOffset[1] = off + (int)l0;
          aOffset[2] = off + s01;
          aOffset[3] = off + s01 + (int)l2;
          off += s03;
          nField += 4;
          p += 4;
          continue;
        }
      }
    }
    if( p[0]<0x80 ){
      u32 st = p[0];
      u32 nSerial = aDlSmallSerialLen[st];
      if( (nSerial & 0x80U)!=0 ) goto parse_corrupt;
      if( nField >= DOLTLITE_MAX_RECORD_FIELDS ) goto parse_corrupt;
      if( (int)nSerial > nData - off ) goto parse_corrupt;
      if( nField + 1 > pInfo->nAlloc ){
        if( doltliteRecordInfoGrowCopy(pInfo, nField, nField + 1)!=SQLITE_OK ){
          doltliteRecordInfoClear(pInfo);
          return SQLITE_NOMEM;
        }
      }
      pInfo->aType[nField] = (int)st;
      pInfo->aOffset[nField] = off;
      off += (int)nSerial;
      nField++;
      p++;
    }else if( p[0]>0x80 && (size_t)(pHdrEnd - p)>=2 && p[1]<0x80 ){
      u32 st = ((u32)(p[0] & 0x7f) << 7) | p[1];
      int nSerial = (int)((st - 12) >> 1);
      if( nField >= DOLTLITE_MAX_RECORD_FIELDS ) goto parse_corrupt;
      if( nSerial > nData - off ) goto parse_corrupt;
      if( nField + 1 > pInfo->nAlloc ){
        if( doltliteRecordInfoGrowCopy(pInfo, nField, nField + 1)!=SQLITE_OK ){
          doltliteRecordInfoClear(pInfo);
          return SQLITE_NOMEM;
        }
      }
      pInfo->aType[nField] = (int)st;
      pInfo->aOffset[nField] = off;
      off += nSerial;
      nField++;
      p += 2;
    }else{
      u64 st;
      int stBytes = dlReadVarint(p, pHdrEnd, &st);
      int nSerial;
      if( stBytes<=0 ) goto parse_corrupt;
      if( st==10 || st==11 || st>(u64)INT_MAX ) goto parse_corrupt;
      if( nField >= DOLTLITE_MAX_RECORD_FIELDS ) goto parse_corrupt;
      nSerial = dlSerialTypeLen(st);
      if( nSerial<0 || nSerial>nData-off ) goto parse_corrupt;
      if( doltliteRecordInfoGrowCopy(pInfo, nField, nField + 1)!=SQLITE_OK ){
        doltliteRecordInfoClear(pInfo);
        return SQLITE_NOMEM;
      }
      p += stBytes;
      pInfo->aType[nField] = (int)st;
      pInfo->aOffset[nField] = off;
      off += nSerial;
      nField++;
    }
  }
  if( p != pHdrEnd ) goto parse_corrupt;
  if( off != nData ) goto parse_corrupt;
  /* Publishing the count only once the whole record validates is what lets the
  ** non-strict wrapper drop the return code: every caller bounds itself by
  ** nField, so a header that fails partway through shows no fields at all. */
  pInfo->nField = nField;
  return SQLITE_OK;
parse_corrupt:
  doltliteRecordInfoClear(pInfo);
  return SQLITE_CORRUPT;
}

void doltliteParseRecord(const u8 *pData, int nData, DoltliteRecordInfo *pInfo){
  (void)doltliteParseRecordStrict(pData, nData, pInfo);
}

static void resultSerialValue(
  sqlite3_context *ctx,
  const DoltliteSerialValue *v,
  u8 affinity
){
  switch( v->eType ){
    case SQLITE_INTEGER:
      if( affinity==SQLITE_AFF_REAL ){
        sqlite3_result_double(ctx, (double)v->i);
      }else{
        sqlite3_result_int64(ctx, v->i);
      }
      return;
    case SQLITE_FLOAT:
      sqlite3_result_double(ctx, v->r);
      return;
    case SQLITE_TEXT:
      sqlite3_result_text(ctx, (const char*)v->p, v->n, SQLITE_TRANSIENT);
      return;
    case SQLITE_BLOB:
      sqlite3_result_blob(ctx, v->p, v->n, SQLITE_TRANSIENT);
      return;
  }
  sqlite3_result_null(ctx);
}

void doltliteResultFieldAffinity(
  sqlite3_context *ctx, const u8 *pData, int nData,
  int st, int off, u8 affinity
){
  DoltliteSerialValue f;
  if( doltliteSerialValueFromPayload(pData, nData, st, off, &f)!=SQLITE_OK ){
    sqlite3_result_null(ctx);
    return;
  }
  resultSerialValue(ctx, &f, affinity);
}

static void resultUserCol(
  sqlite3_context *ctx,
  const DoltliteColInfo *ci,
  const u8 *pRec, int nRec,
  i64 intKey,
  int bRootIntKey,
  int iDeclaredCol,
  u8 affinity
){
  int iRecField;
  DoltliteRecordInfo ri = {0};

  if( !pRec || nRec<=0 || !ci || iDeclaredCol<0 || iDeclaredCol>=ci->nCol ){
    sqlite3_result_null(ctx);
    return;
  }

  /* intKey is the row key only on an intkey tree. A historical root with
  ** a different key shape stores the whole row in the record. */
  if( iDeclaredCol==ci->iPkCol && ci->iPkCol>=0 && bRootIntKey ){
    if( affinity==SQLITE_AFF_REAL ) sqlite3_result_double(ctx, (double)intKey);
    else sqlite3_result_int64(ctx, intKey);
    return;
  }

  iRecField = ci->aColToRec ? ci->aColToRec[iDeclaredCol] : iDeclaredCol;
  if( iRecField<0 ){
    sqlite3_result_null(ctx);
    return;
  }

  if( doltliteParseRecordStrict(pRec, nRec, &ri)!=SQLITE_OK ){
    sqlite3_result_null(ctx);
    return;
  }
  if( iRecField>=ri.nField ){
    doltliteRecordInfoClear(&ri);
    if( ci->aDefault ){
      resultSerialValue(ctx, &ci->aDefault[iDeclaredCol], affinity);
    }else{
      sqlite3_result_null(ctx);
    }
    return;
  }
  doltliteResultFieldAffinity(ctx, pRec, nRec,
                              ri.aType[iRecField], ri.aOffset[iRecField],
                              affinity);
  doltliteRecordInfoClear(&ri);
}

void doltliteResultUserCol(
  sqlite3_context *ctx, const DoltliteColInfo *ci,
  const u8 *pRec, int nRec, i64 intKey, int bRootIntKey, int iDeclaredCol
){
  resultUserCol(ctx,ci,pRec,nRec,intKey,bRootIntKey,iDeclaredCol,SQLITE_AFF_BLOB);
}

static int genBindValue(sqlite3_stmt *pStmt, int iParam,
                        const DoltliteSerialValue *v){
  if( v->eType==SQLITE_NULL ) return sqlite3_bind_null(pStmt, iParam);
  if( v->eType==SQLITE_INTEGER ) return sqlite3_bind_int64(pStmt, iParam, v->i);
  if( v->eType==SQLITE_FLOAT ) return sqlite3_bind_double(pStmt, iParam, v->r);
  if( v->eType==SQLITE_TEXT ){
    return sqlite3_bind_text(pStmt, iParam, (const char*)v->p, v->n,
                             SQLITE_TRANSIENT);
  }
  return sqlite3_bind_blob(pStmt, iParam, v->p, v->n, SQLITE_TRANSIENT);
}

static int genEvalCopyCollations(sqlite3 *src, sqlite3 *dst){
  HashElem *pElem;
  int i, rc = SQLITE_OK;
  if( !src ) return SQLITE_OK;
  sqlite3_mutex_enter(src->mutex);
  for(pElem=sqliteHashFirst(&src->aCollSeq); rc==SQLITE_OK && pElem;
      pElem=sqliteHashNext(pElem)){
    CollSeq *aColl = sqliteHashData(pElem);
    for(i=0; i<3 && rc==SQLITE_OK; i++){
      CollSeq *pColl = &aColl[i];
      int enc = pColl->enc & SQLITE_UTF16_ALIGNED
          ? SQLITE_UTF16_ALIGNED : pColl->enc;
      if( !pColl->xCmp ) continue;
      /* Caller owns collation contexts; scratch db only borrows them. */
      rc = sqlite3_create_collation(dst, pColl->zName, enc,
                                    pColl->pUser, pColl->xCmp);
    }
  }
  sqlite3_mutex_leave(src->mutex);
  return rc;
}

int doltliteOpenSchemaScratchDb(sqlite3 *db, sqlite3 **ppTmp){
  sqlite3 *tmp = 0;
  int rc;
  *ppTmp = 0;
  rc = sqlite3_open_v2(":memory:", &tmp,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_NOMUTEX, 0);
  if( rc==SQLITE_OK ){
    /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
    tmp->mDbFlags |= DBFLAG_DoltliteDump;
    rc = genEvalCopyCollations(db, tmp);
  }
  if( rc!=SQLITE_OK ){
    if( tmp ) sqlite3_close(tmp);
    return rc;
  }
  *ppTmp = tmp;
  return SQLITE_OK;
}

int doltliteOpenScratchTable(
  sqlite3 *pSrcDb,
  const char *zSql,
  const char *zTable,
  sqlite3 **ppTmp,
  Table **ppTab
){
  sqlite3 *tmp = 0;
  Table *pTab = 0;
  int rc;

  *ppTmp = 0;
  if( ppTab ) *ppTab = 0;
  rc = doltliteOpenSchemaScratchDb(pSrcDb, &tmp);
  if( rc==SQLITE_OK && zSql ){
    rc = sqlite3_exec(tmp, zSql, 0, 0, 0);
  }
  if( rc==SQLITE_OK ){
    rc = doltlitePrimeSchemaCache(tmp);
  }
  if( rc==SQLITE_OK && ppTab ){
    if( zTable ){
      pTab = sqlite3FindTable(tmp, zTable, "main");
      if( !pTab ) rc = SQLITE_CORRUPT;
    }else{
      sqlite3_stmt *pStmt = 0;
      rc = sqlite3_prepare_v2(tmp,
          "SELECT name FROM main.sqlite_schema WHERE type='table'"
          " AND name<>'sqlite_sequence' LIMIT 1", -1, &pStmt, 0);
      if( rc==SQLITE_OK ){
        rc = sqlite3_step(pStmt);
        if( rc==SQLITE_ROW ){
          pTab = sqlite3FindTable(tmp,
              (const char*)sqlite3_column_text(pStmt, 0), "main");
          rc = pTab ? SQLITE_OK : SQLITE_CORRUPT;
        }else if( rc==SQLITE_DONE ){
          rc = SQLITE_CORRUPT;
        }
      }
      sqlite3_finalize(pStmt);
    }
  }
  if( rc!=SQLITE_OK ){
    sqlite3_close(tmp);
    return rc;
  }
  *ppTmp = tmp;
  if( ppTab ) *ppTab = pTab;
  return SQLITE_OK;
}

static void genEvalRelaxTable(sqlite3 *db, const char *zTable){
  Table *pTab = sqlite3FindTable(db, zTable, "main");
  if( pTab ){
    int i;
    pTab->tabFlags &= ~(TF_Strict | TF_HasNotNull);
    for(i=0; i<pTab->nCol; i++){
      pTab->aCol[i].notNull = OE_None;
    }
  }
}

/* Rebuild one row in a scratch database whose CREATE TABLE is this
** commit's, then read the VIRTUAL column. STORED generated columns are
** recomputed by that CREATE TABLE; only ordinary columns are bound. */
static int genEvalCreate(sqlite3 *db, DoltliteColInfo *ci){
  GenEval *ev;
  sqlite3_str *pSql;
  char *zSql;
  int i, rc;

  ev = sqlite3_malloc(sizeof(*ev));
  if( !ev ) return SQLITE_NOMEM;
  memset(ev, 0, sizeof(*ev));
  ev->nSel = ci->nCol;
  ev->apSel = sqlite3_malloc(ci->nCol * (int)sizeof(sqlite3_stmt*));
  ev->aBind = sqlite3_malloc(ci->nCol * (int)sizeof(int));
  if( !ev->apSel || !ev->aBind ){
    genEvalFree(ev);
    return SQLITE_NOMEM;
  }
  memset(ev->apSel, 0, (size_t)ci->nCol * sizeof(sqlite3_stmt*));
  rc = doltliteOpenSchemaScratchDb(db, &ev->db);
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(ev->db,
        "PRAGMA foreign_keys=OFF; PRAGMA ignore_check_constraints=ON;",
        0, 0, 0);
  }
  if( rc==SQLITE_OK ) rc = sqlite3_exec(ev->db, ci->zCreateSql, 0, 0, 0);
  if( rc==SQLITE_OK ){
    zSql = sqlite3_mprintf("DELETE FROM \"%w\"", ci->zTable);
    if( !zSql ) rc = SQLITE_NOMEM;
    else{
      rc = sqlite3_prepare_v2(ev->db, zSql, -1, &ev->pDel, 0);
      sqlite3_free(zSql);
    }
  }
  if( rc==SQLITE_OK ){
    /* Preparing pDel ensures the post-DDL schema is loaded before clearing
    ** STRICT / NOT NULL checks so rows with committed violations still load. */
    genEvalRelaxTable(ev->db, ci->zTable);
  }
  pSql = sqlite3_str_new(0);
  sqlite3_str_appendf(pSql, "INSERT INTO \"%w\"(", ci->zTable);
  for(i=0; i<ci->nCol; i++){
    if( ci->aGenerated[i]!=DOLTLITE_GEN_NONE ) continue;
    if( ev->nBind ) sqlite3_str_appendall(pSql, ",");
    sqlite3_str_appendf(pSql, "\"%w\"", ci->azName[i] ? ci->azName[i] : "");
    ev->aBind[ev->nBind++] = i;
  }
  sqlite3_str_appendall(pSql, ") VALUES (");
  for(i=0; i<ev->nBind; i++){
    if( i ) sqlite3_str_appendchar(pSql, 1, ',');
    sqlite3_str_appendchar(pSql, 1, '?');
  }
  sqlite3_str_appendchar(pSql, 1, ')');
  zSql = sqlite3_str_finish(pSql);
  if( !zSql ) rc = SQLITE_NOMEM;
  if( rc==SQLITE_OK && ev->nBind==0 ){
    sqlite3_free(zSql);
    genEvalFree(ev);
    return SQLITE_ERROR;
  }
  if( rc==SQLITE_OK ){
    ev->db->mDbFlags |= DBFLAG_MaterializeDefault;
    rc = sqlite3_prepare_v2(ev->db, zSql, -1, &ev->pIns, 0);
    ev->db->mDbFlags &= ~DBFLAG_MaterializeDefault;
  }
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ){
    genEvalFree(ev);
    return rc;
  }
  ci->pGenEval = ev;
  return SQLITE_OK;
}

static void resultVirtualCol(
  sqlite3_context *ctx,
  DoltliteColInfo *ci,
  const u8 *pRec, int nRec,
  i64 intKey, int bRootIntKey, int iCol
){
  GenEval *ev;
  DoltliteRecordInfo ri;
  sqlite3_stmt *pSel;
  char *zSql;
  int i, rc;

  if( !ci || !ci->zCreateSql || !ci->zTable || !ci->aGenerated
   || iCol<0 || iCol>=ci->nCol || !pRec || nRec<=0 ){
    sqlite3_result_null(ctx);
    return;
  }
  if( !ci->pGenEval ){
    rc = genEvalCreate(sqlite3_context_db_handle(ctx), ci);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
  }
  ev = (GenEval*)ci->pGenEval;
  doltliteRecordInfoInit(&ri);
  if( pRec && nRec>0 ) doltliteParseRecord(pRec, nRec, &ri);
  rc = sqlite3_reset(ev->pDel);
  if( rc==SQLITE_OK ) rc = sqlite3_step(ev->pDel);
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ) rc = sqlite3_reset(ev->pIns);
  if( rc==SQLITE_OK ) rc = sqlite3_clear_bindings(ev->pIns);
  for(i=0; rc==SQLITE_OK && i<ev->nBind; i++){
    int iColBind = ev->aBind[i];
    int iField;
    DoltliteSerialValue v;
    if( iColBind==ci->iPkCol && ci->iPkCol>=0 && bRootIntKey ){
      rc = sqlite3_bind_int64(ev->pIns, i+1, intKey);
      continue;
    }
    iField = ci->aColToRec ? ci->aColToRec[iColBind] : iColBind;
    if( iField<0 ){
      rc = sqlite3_bind_null(ev->pIns, i+1);
      continue;
    }
    if( iField>=ri.nField ){
      if( ci->aDefault ){
        rc = genBindValue(ev->pIns, i+1, &ci->aDefault[iColBind]);
      }else{
        rc = sqlite3_bind_null(ev->pIns, i+1);
      }
      continue;
    }
    rc = doltliteSerialValueFromField(pRec, nRec, &ri, iField, &v);
    if( rc==SQLITE_OK ) rc = genBindValue(ev->pIns, i+1, &v);
  }
  if( rc==SQLITE_OK ) rc = sqlite3_step(ev->pIns);
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  doltliteRecordInfoClear(&ri);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  pSel = ev->apSel[iCol];
  if( !pSel ){
    zSql = sqlite3_mprintf("SELECT \"%w\" FROM \"%w\"",
                           ci->azName[iCol] ? ci->azName[iCol] : "",
                           ci->zTable);
    if( !zSql ){
      sqlite3_result_error_nomem(ctx);
      return;
    }
    genEvalRelaxTable(ev->db, ci->zTable);
    rc = sqlite3_prepare_v2(ev->db, zSql, -1, &ev->apSel[iCol], 0);
    sqlite3_free(zSql);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    pSel = ev->apSel[iCol];
  }
  rc = sqlite3_reset(pSel);
  if( rc==SQLITE_OK ) rc = sqlite3_step(pSel);
  if( rc==SQLITE_ROW ){
    sqlite3_result_value(ctx, sqlite3_column_value(pSel, 0));
    return;
  }
  sqlite3_result_error_code(ctx, rc==SQLITE_DONE ? SQLITE_ERROR : rc);
}

void doltliteResultHistoricalCol(
  sqlite3_context *ctx,
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared,
  const u8 *pRec, int nRec,
  i64 intKey, int bRootIntKey, int iDeclaredCol, u8 affinity
){
  const DoltliteColInfo *ci;
  int iCol;

  if( pSide && pSide->valid && pDeclared ){
    int iSide = -1;
    if( iDeclaredCol>=0 && iDeclaredCol<pDeclared->nCol && pSide->aDeclToSide ){
      iSide = pSide->aDeclToSide[iDeclaredCol];
    }
    if( iSide<0 ){
      sqlite3_result_null(ctx);
      return;
    }
    ci = &pSide->ci;
    iCol = iSide;
  }else{
    ci = pDeclared;
    iCol = iDeclaredCol;
  }
  if( doltliteColIsVirtual(ci, iCol) ){
    resultVirtualCol(ctx, (DoltliteColInfo*)ci, pRec, nRec,
                     intKey, bRootIntKey, iCol);
    return;
  }
  resultUserCol(ctx, ci, pRec, nRec, intKey, bRootIntKey, iCol, affinity);
}

static int recordFromClusteredKeyFlags(
  sqlite3 *db, int nPk, const u8 *aSortOrder,
  const u8 *pKey, int nKey,
  u8 **ppRec, int *pnRec
){
  KeyInfo *pKI;
  u8 *pBuf = 0;
  int nAlloc = 0, nRec = 0;
  int i, rc;

  pKI = sqlite3KeyInfoAlloc(db, nPk, 0);
  if( !pKI ) return SQLITE_NOMEM;
  for(i=0; i<nPk; i++) pKI->aSortFlags[i] = aSortOrder[i];
  rc = recordFromSortKeyBufferColl(pKey, nKey, pKI, &pBuf, &nAlloc, &nRec);
  sqlite3KeyInfoUnref(pKI);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pBuf);
    return rc;
  }
  *ppRec = pBuf;
  *pnRec = nRec;
  return SQLITE_OK;
}

/* Reconstruct a clustered row whose stored value is empty (PK covers every
** column). Decode the sort key like getCursorPayload's non-intkey branch.
** *ppRec is sqlite3_malloc'd or 0 for rowid tables. */
int doltliteRecordFromClusteredKey(
  sqlite3 *db, const char *zTable,
  const u8 *pKey, int nKey,
  u8 **ppRec, int *pnRec
){
  Table *pTab;
  Index *pPk;

  *ppRec = 0;
  *pnRec = 0;
  if( !pKey || nKey<=0 || !zTable ) return SQLITE_OK;
  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab || HasRowid(pTab) ) return SQLITE_OK;
  pPk = sqlite3PrimaryKeyIndex(pTab);
  if( !pPk ) return SQLITE_OK;
  return recordFromClusteredKeyFlags(db, pPk->nKeyCol, pPk->aSortOrder,
                                     pKey, nKey, ppRec, pnRec);
}

/* Same reconstruction keyed by DoltliteColInfo, so a historical schema
** decodes keys its own PK wrote. */
int doltliteRecordFromClusteredKeyCols(
  sqlite3 *db, const DoltliteColInfo *ci,
  const u8 *pKey, int nKey,
  u8 **ppRec, int *pnRec
){
  *ppRec = 0;
  *pnRec = 0;
  if( !pKey || nKey<=0 || !ci ) return SQLITE_OK;
  if( ci->bHasRowid || ci->nPk<=0 || !ci->aPkSortFlags ) return SQLITE_OK;
  return recordFromClusteredKeyFlags(db, ci->nPk, ci->aPkSortFlags,
                                     pKey, nKey, ppRec, pnRec);
}

int doltliteMaterializeClusteredVal(
  sqlite3 *db,
  const DoltliteColInfo *pCi,
  const char *zTable,
  const u8 *pKey,
  int nKey,
  const u8 **ppVal,
  int *pnVal,
  u8 **ppOwned,
  int *pnOwned
){
  u8 *pRec = 0;
  int nRec = 0;
  int rc;

  if( *pnVal>0 ) return SQLITE_OK;
  sqlite3_free(*ppOwned);
  *ppOwned = 0;
  if( pnOwned ) *pnOwned = 0;
  if( !pKey || nKey<=0 ) return SQLITE_OK;

  rc = pCi
    ? doltliteRecordFromClusteredKeyCols(db, pCi, pKey, nKey, &pRec, &nRec)
    : doltliteRecordFromClusteredKey(db, zTable, pKey, nKey, &pRec, &nRec);
  if( rc!=SQLITE_OK ) return rc;
  if( pRec ){
    *ppOwned = pRec;
    if( pnOwned ) *pnOwned = nRec;
    *ppVal = pRec;
    *pnVal = nRec;
  }
  return SQLITE_OK;
}

void doltliteSideColsClear(DoltliteSideCols *pSide){
  doltliteFreeColInfo(&pSide->ci);
  sqlite3_free(pSide->aDeclToSide);
  memset(pSide, 0, sizeof(*pSide));
}

u8 doltliteHistoricalColAffinity(
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared,
  int iDeclaredCol
){
  u8 live = SQLITE_AFF_BLOB;
  if( pDeclared && pDeclared->aAffinity
   && iDeclaredCol>=0 && iDeclaredCol<pDeclared->nCol ){
    live = pDeclared->aAffinity[iDeclaredCol];
  }
  if( pSide && pSide->valid && pSide->ci.aAffinity && pSide->aDeclToSide
   && pDeclared && iDeclaredCol>=0 && iDeclaredCol<pDeclared->nCol ){
    int iSide = pSide->aDeclToSide[iDeclaredCol];
    if( iSide>=0 && iSide<pSide->ci.nCol ) return pSide->ci.aAffinity[iSide];
  }
  return live;
}

void doltliteResultSideCol(
  sqlite3_context *ctx,
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared,
  const u8 *pRec, int nRec,
  i64 intKey, int bRootIntKey, int iDeclaredCol, u8 affinity
){
  if( pSide && pSide->valid ){
    int iSide = -1;
    if( iDeclaredCol>=0 && iDeclaredCol<pDeclared->nCol ){
      iSide = pSide->aDeclToSide[iDeclaredCol];
    }
    if( iSide<0 ){
      sqlite3_result_null(ctx);
      return;
    }
    resultUserCol(ctx, &pSide->ci, pRec, nRec,
                  intKey, bRootIntKey, iSide, affinity);
    return;
  }
  resultUserCol(ctx, pDeclared, pRec, nRec,
                intKey, bRootIntKey, iDeclaredCol, affinity);
}

u8 *doltliteBuildRecord(const DoltliteSerialValue *aMem, int nField, int *pnOut){
  u32 *aType, *aLen;
  u8 *pOut, *pHdr, *pBody;
  int i, pos;
  u64 hdrSize = 0, bodySize = 0, totalSize;

  *pnOut = 0;
  if( nField<=0 || !aMem ) return 0;

  aType = sqlite3_malloc64((sqlite3_uint64)nField * sizeof(u32));
  aLen = sqlite3_malloc64((sqlite3_uint64)nField * sizeof(u32));
  if( !aType || !aLen ){
    sqlite3_free(aType);
    sqlite3_free(aLen);
    return 0;
  }

  for(i=0; i<nField; i++){
    if( !doltliteSerialTypeOf(&aMem[i], &aType[i], &aLen[i]) ){
      sqlite3_free(aType);
      sqlite3_free(aLen);
      return 0;
    }
    hdrSize += (u64)sqlite3VarintLen(aType[i]);
    bodySize += (u64)aLen[i];
  }
  /* Adding the header-size varint can cross a width: 127 one-byte type codes
  ** need a two-byte size. Stock sqlite3VdbeMakeRecord does the same. */
  {
    int nVarint = sqlite3VarintLen(hdrSize);
    hdrSize += (u64)nVarint;
    if( nVarint < sqlite3VarintLen(hdrSize) ) hdrSize++;
  }
  if( hdrSize > (u64)0x7fffffff || bodySize > (u64)0x7fffffff - hdrSize ){
    sqlite3_free(aType);
    sqlite3_free(aLen);
    return 0;
  }
  totalSize = hdrSize + bodySize;

  pOut = sqlite3_malloc64(totalSize);
  if( !pOut ){
    sqlite3_free(aType);
    sqlite3_free(aLen);
    return 0;
  }

  pos = sqlite3PutVarint(pOut, hdrSize);
  pHdr = pOut + pos;
  pBody = pOut + hdrSize;
  for(i=0; i<nField; i++){
    pHdr += sqlite3PutVarint(pHdr, aType[i]);
    if( aLen[i]>0 ){
      doltliteSerialPut(pBody, &aMem[i], aType[i]);
      pBody += aLen[i];
    }
  }
  *pnOut = (int)totalSize;
  sqlite3_free(aType);
  sqlite3_free(aLen);
  return pOut;
}

int doltliteSortKeyFromPkValues(
  sqlite3 *db,
  const char *zTable,
  int nVal,
  sqlite3_value **apVal,
  u8 **ppKey,
  int *pnKey
){
  Table *pTab;
  Index *pPk;
  KeyInfo *pKI = 0;
  Mem *aMem = 0;
  int i;
  int rc = SQLITE_OK;
  int nAlloc = 0;

  *ppKey = 0;
  *pnKey = 0;
  if( !db || !zTable || nVal<=0 || !apVal ) return SQLITE_OK;
  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab ) return SQLITE_OK;
  pPk = sqlite3PrimaryKeyIndex(pTab);
  if( !pPk || pPk->nKeyCol!=nVal ) return SQLITE_OK;
  pKI = doltliteKeyInfoOfIndex(db, pPk);
  if( !pKI ) return SQLITE_NOMEM;
  aMem = sqlite3MallocZero((sqlite3_uint64)nVal * sizeof(Mem));
  if( !aMem ){
    sqlite3KeyInfoUnref(pKI);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nVal; i++){
    const char *zColl = pPk->azColl ? pPk->azColl[i] : 0;
    if( zColl
     && sqlite3_stricmp(zColl, "BINARY")!=0
     && sqlite3_stricmp(zColl, "NOCASE")!=0
     && sqlite3_stricmp(zColl, "RTRIM")!=0 ){
      goto sortkey_done;
    }
    aMem[i].db = db;
    rc = sqlite3VdbeMemCopy(&aMem[i], (const Mem*)apVal[i]);
    if( rc!=SQLITE_OK ) goto sortkey_done;
    sqlite3ValueApplyAffinity(&aMem[i],
        pTab->aCol[pPk->aiColumn[i]].affinity, ENC(db));
    if( (aMem[i].flags & MEM_Str)!=0 ){
      rc = sqlite3VdbeChangeEncoding(&aMem[i], SQLITE_UTF8);
      if( rc!=SQLITE_OK ) goto sortkey_done;
      if( zColl && sqlite3_stricmp(zColl, "NOCASE")==0
       && aMem[i].n>0 && aMem[i].z
       && memchr(aMem[i].z, 0, (size_t)aMem[i].n)!=0 ){
        /* SQLite NOCASE stops at the first NUL and compares lengths, while
        ** sort keys encode post-NUL bytes too; leave *ppKey NULL so callers
        ** fall back to scanning and let SQLite's WHERE filter match. */
        goto sortkey_done;
      }
    }
  }
  rc = sortKeyFromMemPrefixCollBuffer(aMem, nVal, nVal, pKI,
                                      ppKey, &nAlloc, pnKey);
sortkey_done:
  for(i=0; i<nVal; i++) sqlite3VdbeMemRelease(&aMem[i]);
  sqlite3_free(aMem);
  sqlite3KeyInfoUnref(pKI);
  if( rc!=SQLITE_OK ){
    sqlite3_free(*ppKey);
    *ppKey = 0;
    *pnKey = 0;
  }
  return rc;
}

#endif
