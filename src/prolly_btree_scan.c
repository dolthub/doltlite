#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

#if defined(__ARM_NEON) || defined(__ARM_NEON__) || defined(_M_ARM64)
# include <arm_neon.h>
# define DL_SCAN_SIMD_NEON 1
#elif defined(__SSE2__) || defined(_M_X64) || (defined(_M_IX86_FP) && _M_IX86_FP>=2)
# include <emmintrin.h> /* amalgamator: keep */
# define DL_SCAN_SIMD_SSE2 1
#endif

static SQLITE_INLINE int scanCheckInterrupt(sqlite3 *db){
  if( AtomicLoad(&db->u1.isInterrupted) ){
    return SQLITE_INTERRUPT;
  }
#ifndef SQLITE_OMIT_PROGRESS_CALLBACK
  if( db->xProgress ){
    if( db->xProgress(db->pProgressArg) ){
      return SQLITE_INTERRUPT;
    }
  }
#endif
  return SQLITE_OK;
}

static SQLITE_INLINE int scanDecodeIntField(
  const u8 *pRec,
  int nRec,
  int iField,
  i64 *pVal,
  int *pIsNull
){
  const u8 *pHdr;
  const u8 *pHdrEnd;
  u32 nHdr;
  u64 off = 0;
  u32 st;
  int i;

  if( nRec<=0 ) return SQLITE_CORRUPT_BKPT;
  if( pRec[0]<0x80 ){
    nHdr = pRec[0];
    pHdr = pRec + 1;
  }else{
    int n = sqlite3GetVarint32(pRec, &nHdr);
    pHdr = pRec + n;
  }
  if( nHdr>(u32)nRec || pHdr>pRec+nHdr ) return SQLITE_CORRUPT_BKPT;
  pHdrEnd = pRec + nHdr;

  for(i=0; i<iField; i++){
    if( pHdr>=pHdrEnd ) return SQLITE_NOTFOUND;
    st = pHdr[0];
    if( st<0x80 ){
      pHdr++;
      off += (u64)sqlite3VdbeOneByteSerialTypeLen(st);
    }else if( pHdr+1<pHdrEnd && (pHdr[1] & 0x80)==0 ){
      st = ((st & 0x7f)<<7) | pHdr[1];
      pHdr += 2;
      off += (u64)((st - 12) >> 1);
    }else{
      pHdr += sqlite3GetVarint32(pHdr, &st);
      off += (u64)sqlite3VdbeSerialTypeLen(st);
    }
  }
  if( pHdr>=pHdrEnd ) return SQLITE_NOTFOUND;
  st = pHdr[0];
  if( st>=0x80 ) return SQLITE_NOTFOUND;
  if( st==0 ){
    *pIsNull = 1;
    return SQLITE_OK;
  }
  *pIsNull = 0;
  if( st==8 ){ *pVal = 0; return SQLITE_OK; }
  if( st==9 ){ *pVal = 1; return SQLITE_OK; }
  if( st>=1 && st<=6 ){
    u32 len = (st<=4) ? st : (st==5 ? 6 : 8);
    const u8 *pBody;
    u64 uv;
    if( (u64)nHdr + off + (u64)len > (u64)nRec ){
      return SQLITE_CORRUPT_BKPT;
    }
    pBody = pRec + nHdr + off;
    switch( st ){
      case 1:
        *pVal = (signed char)pBody[0];
        return SQLITE_OK;
      case 2:
        *pVal = (((i64)(signed char)pBody[0])<<8) | (i64)pBody[1];
        return SQLITE_OK;
      case 3:
        *pVal = (((i64)(signed char)pBody[0])<<16)
              | ((i64)pBody[1]<<8) | (i64)pBody[2];
        return SQLITE_OK;
      case 4:
        *pVal = (((i64)(signed char)pBody[0])<<24)
              | ((i64)pBody[1]<<16) | ((i64)pBody[2]<<8) | (i64)pBody[3];
        return SQLITE_OK;
      case 5:
        uv = (pBody[0] & 0x80) ? ~(u64)0 : 0;
        uv = (uv<<8) | pBody[0];
        uv = (uv<<8) | pBody[1];
        uv = (uv<<8) | pBody[2];
        uv = (uv<<8) | pBody[3];
        uv = (uv<<8) | pBody[4];
        uv = (uv<<8) | pBody[5];
        *pVal = (i64)uv;
        return SQLITE_OK;
      default:
        uv = ((u64)pBody[0]<<56) | ((u64)pBody[1]<<48)
           | ((u64)pBody[2]<<40) | ((u64)pBody[3]<<32)
           | ((u64)pBody[4]<<24) | ((u64)pBody[5]<<16)
           | ((u64)pBody[6]<<8)  | (u64)pBody[7];
        *pVal = (i64)uv;
        return SQLITE_OK;
    }
  }
  return SQLITE_NOTFOUND;
}

static int scanLeafSumIntFields(
  const ProllyNode *pNode,
  int iStart,
  int iEnd,
  int bRowidSum,
  int iSumField,
  i64 *piSum,
  i64 *pnNonNull
){
  i64 iSum = *piSum;
  i64 nNonNull = *pnNonNull;
  const u8 *pValOff = pNode->pValOff;
  const int ow = PROLLY_OFFW(pNode->flags);
  const u8 *pValData = pNode->pValData;
  int idx;

  if( bRowidSum ){
    for(idx=iStart; idx<iEnd; idx++){
      i64 v = prollyNodeIntKey(pNode, idx);
      if( sqlite3AddInt64(&iSum, v) ) return SQLITE_NOTFOUND;
      nNonNull++;
    }
    *piSum = iSum;
    *pnNonNull = nNonNull;
    return SQLITE_OK;
  }

  for(idx=iStart; idx<iEnd; idx++){
    u32 off0 = prollyNodeOffset(pValOff, idx, ow);
    u32 off1 = prollyNodeOffset(pValOff, idx+1, ow);
    int nVal = (int)(off1 - off0);
    i64 v = 0;
    int isNull = 0;
    int rc;
    if( nVal<=0 || pValData[off0]==0 ) return SQLITE_NOTFOUND;
    rc = scanDecodeIntField(pValData + off0, nVal, iSumField, &v, &isNull);
    if( rc!=SQLITE_OK ) return rc;
    if( !isNull ){
      if( sqlite3AddInt64(&iSum, v) ) return SQLITE_NOTFOUND;
      nNonNull++;
    }
  }
  *piSum = iSum;
  *pnNonNull = nNonNull;
  return SQLITE_OK;
}

static int sumTreeIntRange(
  sqlite3 *db,
  Btree *pBtree,
  const struct TableEntry *pTE,
  i64 iLower,
  i64 iUpper,
  int iSumField,
  i64 *piSum,
  i64 *pnNonNull
){
  BtShared *pBt = pBtree->pBt;
  ProllyCursor cur;
  int res = 0;
  int rc;
  int bRowidSum = (iSumField<0);

  *piSum = 0;
  *pnNonNull = 0;
  if( iLower>iUpper || prollyHashIsEmpty(&pTE->root) ){
    return SQLITE_OK;
  }

  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, &pTE->root, pTE->flags);
  rc = prollyCursorSeekInt(&cur, iLower, &res);
  if( rc!=SQLITE_OK ) goto done;
  if( cur.eState!=PROLLY_CURSOR_VALID ) goto done;
  if( res<0 ){
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) goto done;
  }

  while( cur.eState==PROLLY_CURSOR_VALID ){
    ProllyNode *pNode = &cur.aLevel[cur.iLevel].pEntry->node;
    int startIdx = cur.aLevel[cur.iLevel].idx;
    int nItems = (int)pNode->nItems;
    int endIdx = nItems;
    int bStop = 0;
    i64 lastKey;

    rc = scanCheckInterrupt(db);
    if( rc!=SQLITE_OK ) goto done;
    if( pNode->level!=0 ){ rc = SQLITE_CORRUPT_BKPT; goto done; }
    if( pNode->nValuePrefix!=0 || pNode->nDataPhys<pNode->nData ){
      rc = SQLITE_NOTFOUND;
      goto done;
    }

    lastKey = prollyNodeIntKey(pNode, nItems-1);
    if( lastKey>iUpper ){
      int sres = 0;
      int pos = prollyNodeSearchInt(pNode, iUpper, &sres, 0);
      endIdx = (sres>=0) ? (pos + 1) : pos;
      bStop = 1;
    }
    if( endIdx>startIdx ){
      rc = scanLeafSumIntFields(pNode, startIdx, endIdx, bRowidSum,
                                iSumField, piSum, pnNonNull);
      if( rc!=SQLITE_OK ) goto done;
    }
    if( bStop ) break;
    cur.aLevel[cur.iLevel].idx = nItems - 1;
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) goto done;
  }

done:
  prollyCursorClose(&cur);
  return rc;
}

static int sumTreeBlobRange(
  sqlite3 *db,
  BtCursor *pCur,
  const struct TableEntry *pTE,
  UnpackedRecord *pLower,
  UnpackedRecord *pUpper,
  int bLoExcl,
  int bHiExcl,
  int iSumField,
  i64 *piSum,
  i64 *pnNonNull
){
  BtShared *pBt = pCur->pBt;
  ProllyCursor cur;
  u8 *pLowerKey = 0;
  u8 *pLowerNext = 0;
  u8 *pUpperKey = 0;
  u8 *pUpperNext = 0;
  const u8 *pStartKey = 0;
  const u8 *pStopKey = 0;
  int nLowerKey = 0, nLowerAlloc = 0, nLowerNext = 0;
  int nUpperKey = 0, nUpperAlloc = 0, nUpperNext = 0;
  int nStartKey = 0, nStopKey = 0;
  int res = 0;
  int rc;

  *piSum = 0;
  *pnNonNull = 0;
  if( prollyHashIsEmpty(&pTE->root) ) return SQLITE_OK;

  prollyCursorInit(&cur, pBt->pStore, &pBt->cache, &pTE->root, pTE->flags);
  rc = sortKeyFromUnpackedForCount(pCur, pLower, &pLowerKey, &nLowerAlloc,
                                   &nLowerKey);
  if( rc!=SQLITE_OK ) goto done;
  rc = sortKeyFromUnpackedForCount(pCur, pUpper, &pUpperKey, &nUpperAlloc,
                                   &nUpperKey);
  if( rc!=SQLITE_OK ) goto done;

  if( bLoExcl ){
    int bLoExact = pLower->nField>0
        && prollyMemIsExact9ByteSortKeyNum(&pLower->aMem[pLower->nField-1]);
    rc = prollyBlobFieldSuccessor(pLowerKey, nLowerKey, bLoExact,
                                  &pLowerNext, &nLowerNext);
    if( rc!=SQLITE_OK ) goto done;
    if( !pLowerNext ) goto done;
    pStartKey = pLowerNext;
    nStartKey = nLowerNext;
  }else{
    pStartKey = pLowerKey;
    nStartKey = nLowerKey;
  }

  if( bHiExcl ){
    pStopKey = pUpperKey;
    nStopKey = nUpperKey;
  }else{
    int bHiExact = pUpper->nField>0
        && prollyMemIsExact9ByteSortKeyNum(&pUpper->aMem[pUpper->nField-1]);
    rc = prollyBlobFieldSuccessor(pUpperKey, nUpperKey, bHiExact,
                                  &pUpperNext, &nUpperNext);
    if( rc!=SQLITE_OK ) goto done;
    pStopKey = pUpperNext;
    nStopKey = nUpperNext;
  }

  if( pStopKey && prollyKeyCmp(pStartKey, nStartKey, pStopKey, nStopKey)>=0 ){
    goto done;
  }

  rc = prollyCursorSeekBlob(&cur, pStartKey, nStartKey, &res);
  if( rc!=SQLITE_OK ) goto done;
  if( cur.eState!=PROLLY_CURSOR_VALID ) goto done;
  if( res<0 ){
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) goto done;
  }

  while( cur.eState==PROLLY_CURSOR_VALID ){
    ProllyNode *pNode = &cur.aLevel[cur.iLevel].pEntry->node;
    int startIdx = cur.aLevel[cur.iLevel].idx;
    int nItems = (int)pNode->nItems;
    int endIdx = nItems;
    int bStop = 0;

    rc = scanCheckInterrupt(db);
    if( rc!=SQLITE_OK ) goto done;
    if( pNode->level!=0 ){ rc = SQLITE_CORRUPT_BKPT; goto done; }
    if( pNode->nValuePrefix!=0 || pNode->nDataPhys<pNode->nData ){
      rc = SQLITE_NOTFOUND;
      goto done;
    }

    if( pStopKey ){
      const u8 *pLastK = 0;
      int nLastK = 0;
      prollyNodeKey(pNode, nItems-1, &pLastK, &nLastK);
      if( prollyKeyCmp(pLastK, nLastK, pStopKey, nStopKey)>=0 ){
        int sres = 0;
        int pos = prollyNodeSearchBlob(pNode, pStopKey, nStopKey, &sres, 0);
        /* pos is first key >= pStopKey when sres<=0; sres>0 means all < pStopKey */
        endIdx = (sres>0) ? (pos + 1) : pos;
        bStop = 1;
      }
    }
    if( endIdx>startIdx ){
      rc = scanLeafSumIntFields(pNode, startIdx, endIdx, 0,
                                iSumField, piSum, pnNonNull);
      if( rc!=SQLITE_OK ) goto done;
    }
    if( bStop ) break;
    cur.aLevel[cur.iLevel].idx = nItems - 1;
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) goto done;
  }

done:
  prollyCursorClose(&cur);
  sqlite3_free(pLowerKey);
  sqlite3_free(pLowerNext);
  sqlite3_free(pUpperKey);
  sqlite3_free(pUpperNext);
  return rc;
}

int doltliteBtreeSumRange(
  sqlite3 *db,
  BtCursor *pCur,
  int bIntKey,
  i64 iLower,
  i64 iUpper,
  UnpackedRecord *pLower,
  UnpackedRecord *pUpper,
  int bLoExcl,
  int bHiExcl,
  int iSumField,
  i64 *piSum,
  i64 *pnNonNull
){
  struct TableEntry *pTE;
  int rc;

  if( !pCur || pCur->pCurOps!=&prollyCursorOps ) return SQLITE_NOTFOUND;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return btreeReadResult(pCur->pBtree, doltliteBtreeCursorFaultCode(pCur));
  }
  if( pCur->pBtree->bHasDeferredVerify ){
    rc = doltliteBtreeVerifyCursorIdxDeletes(pCur);
    if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
  }
  if( bIntKey && !pCur->curIntKey ) return SQLITE_NOTFOUND;
  if( !bIntKey && pCur->curIntKey ) return SQLITE_NOTFOUND;

  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( !pTE ){
    *piSum = 0;
    *pnNonNull = 0;
    return SQLITE_OK;
  }
  if( pTE->pPending && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
    return SQLITE_NOTFOUND;
  }

  if( bIntKey ){
    rc = sumTreeIntRange(db, pCur->pBtree, pTE, iLower, iUpper,
                         iSumField, piSum, pnNonNull);
  }else{
    if( !pLower || !pUpper ) return SQLITE_NOTFOUND;
    if( pCur->pKeyInfo ){
      int nField = (int)(pLower->nField > pUpper->nField
                         ? pLower->nField : pUpper->nField);
      if( keyInfoHasUnsupportedCollation(pCur->pKeyInfo, nField)
       || unpackedRecordHasNocaseNul(pCur->pKeyInfo, pLower)
       || unpackedRecordHasNocaseNul(pCur->pKeyInfo, pUpper) ){
        return SQLITE_NOTFOUND;
      }
    }
    rc = sumTreeBlobRange(db, pCur, pTE, pLower, pUpper,
                          bLoExcl, bHiExcl, iSumField, piSum, pnNonNull);
  }
  if( rc==SQLITE_NOTFOUND ) return rc;
  return btreeReadResult(pCur->pBtree, rc);
}

typedef struct ScanLikePat ScanLikePat;
struct ScanLikePat {
  const u8 *zLit;
  int nLit;
  int bNoCase;
  int bTwo;
  u8 aFold[2];
  u8 aByte[2];
};

static SQLITE_INLINE int scanLikeFoldedEqual(
  const u8 *zA, const u8 *zB, int n
){
  int j;
  for(j=0; j<n; j++){
    u8 a = zA[j];
    u8 b = zB[j];
    if( a<0x80 ) a = sqlite3Tolower(a);
    if( b<0x80 ) b = sqlite3Tolower(b);
    if( a!=b ) return 0;
  }
  return 1;
}

static SQLITE_INLINE int scanLikeVerify(
  const ScanLikePat *pPat,
  const u8 *zStr,
  int iStart,
  int iEnd,
  int nLast
){
  int k;
  u8 fold0 = pPat->aFold[0];
  u8 byte0 = pPat->aByte[0];
  if( iEnd>nLast+1 ) iEnd = nLast + 1;
  if( pPat->bNoCase ){
    for(k=iStart; k<iEnd; k++){
      u8 c = zStr[k];
      if( c==0 ) return -1;
      if( (c | fold0)==byte0
       && scanLikeFoldedEqual(zStr+k, pPat->zLit, pPat->nLit) ){
        return 1;
      }
    }
  }else{
    for(k=iStart; k<iEnd; k++){
      u8 c = zStr[k];
      if( c==0 ) return -1;
      if( c==byte0 && memcmp(zStr+k, pPat->zLit, (size_t)pPat->nLit)==0 ){
        return 1;
      }
    }
  }
  return 0;
}

static SQLITE_INLINE int scanDecodeTextField(
  const u8 *pRec,
  int nRec,
  int iField,
  const u8 **ppStr,
  int *pnStr,
  int *pIsNull
){
  const u8 *pHdr;
  const u8 *pHdrEnd;
  u32 nHdr;
  u64 off = 0;
  u32 st;
  int i;

  if( nRec<=0 ) return SQLITE_CORRUPT_BKPT;
  if( pRec[0]<0x80 ){
    nHdr = pRec[0];
    pHdr = pRec + 1;
  }else{
    int n = sqlite3GetVarint32(pRec, &nHdr);
    pHdr = pRec + n;
  }
  if( nHdr>(u32)nRec || pHdr>pRec+nHdr ) return SQLITE_CORRUPT_BKPT;
  pHdrEnd = pRec + nHdr;

  for(i=0; i<iField; i++){
    if( pHdr>=pHdrEnd ) return SQLITE_NOTFOUND;
    st = pHdr[0];
    if( st<0x80 ){
      pHdr++;
      off += (u64)sqlite3VdbeOneByteSerialTypeLen(st);
    }else if( pHdr+1<pHdrEnd && (pHdr[1] & 0x80)==0 ){
      st = ((st & 0x7f)<<7) | pHdr[1];
      pHdr += 2;
      off += (u64)((st - 12) >> 1);
    }else{
      pHdr += sqlite3GetVarint32(pHdr, &st);
      off += (u64)sqlite3VdbeSerialTypeLen(st);
    }
  }
  if( pHdr>=pHdrEnd ) return SQLITE_NOTFOUND;
  st = pHdr[0];
  if( st<0x80 ){
    if( st==0 ){
      *pIsNull = 1;
      return SQLITE_OK;
    }
  }else if( pHdr+1<pHdrEnd && (pHdr[1] & 0x80)==0 ){
    st = ((st & 0x7f)<<7) | pHdr[1];
  }else{
    sqlite3GetVarint32(pHdr, &st);
  }
  if( st>=13 && (st & 1)!=0 ){
    u32 len = (st - 13) >> 1;
    if( (u64)nHdr + off + (u64)len > (u64)nRec ){
      return SQLITE_CORRUPT_BKPT;
    }
    *pIsNull = 0;
    *ppStr = pRec + nHdr + off;
    *pnStr = (int)len;
    return SQLITE_OK;
  }
  return SQLITE_NOTFOUND;
}

static int scanLeafCountLike(
  const ProllyNode *pNode,
  int iField,
  const ScanLikePat *pPat,
  i64 *pnMatch,
  i64 *pnTested
){
  const u8 *pValOff = pNode->pValOff;
  const int ow = PROLLY_OFFW(pNode->flags);
  const u8 *pValData = pNode->pValData;
  int nItems = (int)pNode->nItems;
  int nLit = pPat->nLit;
  int bTwo = pPat->bTwo;
  i64 nMatch = *pnMatch;
  i64 nTested = *pnTested;
  int idx;
#if defined(DL_SCAN_SIMD_NEON)
  uint8x16_t vZero = vdupq_n_u8(0);
  uint8x16_t vFold0 = vdupq_n_u8(pPat->aFold[0]);
  uint8x16_t vByte0 = vdupq_n_u8(pPat->aByte[0]);
  uint8x16_t vFold1 = vdupq_n_u8(pPat->aFold[1]);
  uint8x16_t vByte1 = vdupq_n_u8(pPat->aByte[1]);
#elif defined(DL_SCAN_SIMD_SSE2)
  __m128i vZero = _mm_setzero_si128();
  __m128i vFold0 = _mm_set1_epi8((char)pPat->aFold[0]);
  __m128i vByte0 = _mm_set1_epi8((char)pPat->aByte[0]);
  __m128i vFold1 = _mm_set1_epi8((char)pPat->aFold[1]);
  __m128i vByte1 = _mm_set1_epi8((char)pPat->aByte[1]);
#else
  const u64 kOnes = ((u64)0x01010101)<<32 | 0x01010101;
  const u64 kHigh = kOnes<<7;
  u64 foldMask0 = kOnes * pPat->aFold[0];
  u64 byteMask0 = kOnes * pPat->aByte[0];
  u64 foldMask1 = kOnes * pPat->aFold[1];
  u64 byteMask1 = kOnes * pPat->aByte[1];
#endif

  for(idx=0; idx<nItems; idx++){
    u32 off0 = prollyNodeOffset(pValOff, idx, ow);
    u32 off1 = prollyNodeOffset(pValOff, idx+1, ow);
    int nVal = (int)(off1 - off0);
    const u8 *zStr = 0;
    int nStr = 0;
    int isNull = 0;
    int rc;
    int i, nLast;

    if( nVal<=0 || pValData[off0]==0 ) return SQLITE_NOTFOUND;
    rc = scanDecodeTextField(pValData + off0, nVal, iField,
                             &zStr, &nStr, &isNull);
    if( rc!=SQLITE_OK ) return rc;
    if( isNull ) continue;
    nTested++;
    if( nLit==0 ){
      nMatch++;
      continue;
    }
    if( nStr<nLit ) continue;
    nLast = nStr - nLit;
    i = 0;

#if defined(DL_SCAN_SIMD_NEON)
    while( i+16+bTwo<=nStr ){
      uint8x16_t v0 = vld1q_u8(zStr + i);
      uint8x16_t eq0 = vceqq_u8(vorrq_u8(v0, vFold0), vByte0);
      uint8x16_t isZ = vceqq_u8(v0, vZero);
      uint8x16_t hit;
      uint64x2_t h64;
      if( bTwo ){
        uint8x16_t v1 = vld1q_u8(zStr + i + 1);
        uint8x16_t eq1 = vceqq_u8(vorrq_u8(v1, vFold1), vByte1);
        hit = vorrq_u8(vandq_u8(eq0, eq1), isZ);
      }else{
        hit = vorrq_u8(eq0, isZ);
      }
      h64 = vreinterpretq_u64_u8(hit);
      if( vget_lane_u64(vorr_u64(vget_low_u64(h64), vget_high_u64(h64)), 0) ){
        int vr = scanLikeVerify(pPat, zStr, i, i+16, nLast);
        if( vr>0 ){ nMatch++; goto next_row; }
        if( vr<0 ) goto next_row;
      }
      i += 16;
    }
    if( i<=nLast && nStr>=16+bTwo ){
      int iTail = nStr - 16 - bTwo;
      uint8x16_t v0 = vld1q_u8(zStr + iTail);
      uint8x16_t eq0 = vceqq_u8(vorrq_u8(v0, vFold0), vByte0);
      uint8x16_t isZ = vceqq_u8(v0, vZero);
      uint8x16_t hit;
      uint64x2_t h64;
      if( bTwo ){
        uint8x16_t v1 = vld1q_u8(zStr + iTail + 1);
        uint8x16_t eq1 = vceqq_u8(vorrq_u8(v1, vFold1), vByte1);
        hit = vorrq_u8(vandq_u8(eq0, eq1), isZ);
      }else{
        hit = vorrq_u8(eq0, isZ);
      }
      h64 = vreinterpretq_u64_u8(hit);
      if( vget_lane_u64(vorr_u64(vget_low_u64(h64), vget_high_u64(h64)), 0)==0 ){
        goto next_row;
      }
    }
#elif defined(DL_SCAN_SIMD_SSE2)
    while( i+16+bTwo<=nStr ){
      __m128i v0 = _mm_loadu_si128((const __m128i*)(zStr + i));
      __m128i eq0 = _mm_cmpeq_epi8(_mm_or_si128(v0, vFold0), vByte0);
      __m128i isZ = _mm_cmpeq_epi8(v0, vZero);
      __m128i hit;
      if( bTwo ){
        __m128i v1 = _mm_loadu_si128((const __m128i*)(zStr + i + 1));
        __m128i eq1 = _mm_cmpeq_epi8(_mm_or_si128(v1, vFold1), vByte1);
        hit = _mm_or_si128(_mm_and_si128(eq0, eq1), isZ);
      }else{
        hit = _mm_or_si128(eq0, isZ);
      }
      if( _mm_movemask_epi8(hit)!=0 ){
        int vr = scanLikeVerify(pPat, zStr, i, i+16, nLast);
        if( vr>0 ){ nMatch++; goto next_row; }
        if( vr<0 ) goto next_row;
      }
      i += 16;
    }
    if( i<=nLast && nStr>=16+bTwo ){
      int iTail = nStr - 16 - bTwo;
      __m128i v0 = _mm_loadu_si128((const __m128i*)(zStr + iTail));
      __m128i eq0 = _mm_cmpeq_epi8(_mm_or_si128(v0, vFold0), vByte0);
      __m128i isZ = _mm_cmpeq_epi8(v0, vZero);
      __m128i hit;
      if( bTwo ){
        __m128i v1 = _mm_loadu_si128((const __m128i*)(zStr + iTail + 1));
        __m128i eq1 = _mm_cmpeq_epi8(_mm_or_si128(v1, vFold1), vByte1);
        hit = _mm_or_si128(_mm_and_si128(eq0, eq1), isZ);
      }else{
        hit = _mm_or_si128(eq0, isZ);
      }
      if( _mm_movemask_epi8(hit)==0 ){
        goto next_row;
      }
    }
#else
    while( i+8+bTwo<=nStr ){
      u64 w, x, t;
      memcpy(&w, zStr + i, 8);
      x = (w | foldMask0) ^ byteMask0;
      t = (x - kOnes) & ~x;
      if( bTwo ){
        memcpy(&x, zStr + i + 1, 8);
        x = (x | foldMask1) ^ byteMask1;
        t &= (x - kOnes) & ~x;
      }
      if( ((t | ((w - kOnes) & ~w)) & kHigh)!=0 ){
        int vr = scanLikeVerify(pPat, zStr, i, i+8, nLast);
        if( vr>0 ){ nMatch++; goto next_row; }
        if( vr<0 ) goto next_row;
      }
      i += 8;
    }
#endif
    if( i<=nLast ){
      int vr = scanLikeVerify(pPat, zStr, i, nLast+1, nLast);
      if( vr>0 ) nMatch++;
    }
  next_row:
    ;
  }

  *pnMatch = nMatch;
  *pnTested = nTested;
  return SQLITE_OK;
}

int doltliteBtreeCountLike(
  sqlite3 *db,
  BtCursor *pCur,
  int iField,
  const u8 *zLit,
  int nLit,
  int bNoCase,
  i64 *pnMatch,
  i64 *pnTested
){
  struct TableEntry *pTE;
  ProllyCursor cur;
  ScanLikePat pat;
  int res = 0;
  int rc;

  *pnMatch = 0;
  *pnTested = 0;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps ) return SQLITE_NOTFOUND;
  if( pCur->eState==CURSOR_FAULT && pCur->bCatalogGone ){
    return btreeReadResult(pCur->pBtree, doltliteBtreeCursorFaultCode(pCur));
  }
  if( pCur->pBtree->bHasDeferredVerify ){
    rc = doltliteBtreeVerifyCursorIdxDeletes(pCur);
    if( rc!=SQLITE_OK ) return btreeReadResult(pCur->pBtree, rc);
  }
  pTE = findTable(pCur->pBtree, pCur->pgnoRoot);
  if( !pTE || prollyHashIsEmpty(&pTE->root) ){
    return SQLITE_OK;
  }
  if( pTE->pPending && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending) ){
    return SQLITE_NOTFOUND;
  }

  memset(&pat, 0, sizeof(pat));
  pat.zLit = zLit;
  pat.nLit = nLit;
  pat.bNoCase = bNoCase;
  if( nLit>0 ){
    pat.bTwo = (nLit>1 && (!bNoCase || zLit[1]<0x80)) ? 1 : 0;
    pat.aFold[0] = (bNoCase && sqlite3Isalpha(zLit[0])) ? 0x20 : 0;
    pat.aByte[0] = zLit[0] | pat.aFold[0];
    if( pat.bTwo ){
      pat.aFold[1] = (bNoCase && sqlite3Isalpha(zLit[1])) ? 0x20 : 0;
      pat.aByte[1] = zLit[1] | pat.aFold[1];
    }
  }

  prollyCursorInit(&cur, pCur->pBt->pStore, &pCur->pBt->cache,
                   &pTE->root, pTE->flags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ) goto done;

  while( cur.eState==PROLLY_CURSOR_VALID ){
    ProllyNode *pNode = &cur.aLevel[cur.iLevel].pEntry->node;
    int nItems = (int)pNode->nItems;
    rc = scanCheckInterrupt(db);
    if( rc!=SQLITE_OK ) goto done;
    if( pNode->level!=0 ){ rc = SQLITE_CORRUPT_BKPT; goto done; }
    if( pNode->nValuePrefix!=0 || pNode->nDataPhys<pNode->nData ){
      rc = SQLITE_NOTFOUND;
      goto done;
    }
    rc = scanLeafCountLike(pNode, iField, &pat, pnMatch, pnTested);
    if( rc!=SQLITE_OK ) goto done;
    cur.aLevel[cur.iLevel].idx = nItems - 1;
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) goto done;
  }

done:
  prollyCursorClose(&cur);
  if( rc==SQLITE_NOTFOUND ) return rc;
  return btreeReadResult(pCur->pBtree, rc);
}

static SQLITE_INLINE int countLeafEqNum9(
  const ProllyNode *pNode, int startIdx, u64 targetU64, int bCheckBoundary
){
  int nItems = pNode->nItems, idx = startIdx;
  if( (pNode->auxFlags & PROLLY_NODE_AUX_FIRST_BYTE)!=0
   && pNode->firstKeyByte==SORTKEY_NUM && pNode->minKeyLen>=9 ){
    const u8 *pKeyData = pNode->pKeyData;
    if( pNode->fixedKeyLen>=9 ){
      size_t stride = (size_t)pNode->fixedKeyLen;
      const u8 *pK = pKeyData + (size_t)idx * stride;
      while( idx<nItems && prollyLoadBE64(pK + 1)==targetU64 ){
        if( bCheckBoundary && stride>9 && !sortKeyByteStartsField(pK[9]) ) break;
        idx++; pK += stride;
      }
      return idx;
    }
    {
      const u8 *pKeyOff = pNode->pKeyOff;
      const int ow = PROLLY_OFFW(pNode->flags);
      while( idx<nItems ){
        u32 o0 = prollyNodeOffset(pKeyOff, idx, ow);
        const u8 *pK = pKeyData + o0;
        if( prollyLoadBE64(pK + 1)!=targetU64 ) break;
        if( bCheckBoundary ){
          u32 o1 = prollyNodeOffset(pKeyOff, idx + 1, ow);
          if( (int)(o1 - o0)>9 && !sortKeyByteStartsField(pK[9]) ) break;
        }
        idx++;
      }
      return idx;
    }
  }
  while( idx<nItems ){
    const u8 *pSK; int nSK;
    prollyBtreeNodeKeyInline(pNode, idx, &pSK, &nSK);
    if( nSK<9 || pSK[0]!=SORTKEY_NUM || prollyLoadBE64(pSK + 1)!=targetU64
     || (nSK>9 && !sortKeyByteStartsField(pSK[9])) ) break;
    idx++;
  }
  return idx;
}

static SQLITE_NOINLINE void pinSeekAndCountLeafEnd(
  BtCursor *pCur, struct TableEntry *pTE,
  ProllyCacheEntry **apPath, const int *aSlot,
  int depth, int nItems, const u8 *aKey
){
  ProllyCursor *pProllyCur = &pCur->pCur;
  ProllyCache *pCache = pProllyCur->pCache;
  ProllyCacheEntry *pRoot = apPath[0];
  int k, oldLevel = pProllyCur->iLevel;
  for(k = 1; k <= depth; k++) apPath[k]->nRef++;
  for(k = 1; k <= oldLevel; k++){
    if( pProllyCur->aLevel[k].pEntry ){
      prollyCacheRelease(pCache, pProllyCur->aLevel[k].pEntry);
      pProllyCur->aLevel[k].pEntry = 0; pProllyCur->aLevel[k].idx = 0;
    }
  }
  if( pRoot->node.level>0 && !pRoot->bPointInternal && !pRoot->bTransient ){
    prollyCacheNotePointRead(pCache, pRoot);
  }
  for(k = 0; k < depth; k++){
    ProllyCacheEntry *pChild = apPath[k + 1];
    pProllyCur->aLevel[k].idx = aSlot[k];
    if( pChild->node.level>0 && !pChild->bPointInternal && !pChild->bTransient ){
      prollyCacheNotePointRead(pCache, pChild);
    }
    if( pProllyCur->bAllowPrefix && !pChild->bAllowPrefix ) pChild->bAllowPrefix = 1;
    if( pProllyCur->bWriteScan ) pChild->bScanOnly |= PROLLY_CACHE_SCAN_KEEP;
    pProllyCur->aLevel[k + 1].pEntry = pChild;
    pProllyCur->aLevel[k + 1].idx = 0;
  }
  if( depth + 1 < PROLLY_CURSOR_MAX_DEPTH ) pProllyCur->aLevel[depth + 1].pEntry = 0;
  pProllyCur->iLevel = depth;
  pProllyCur->aLevel[depth].idx = nItems - 1;
  pCur->pCachedPayload = 0; pCur->nCachedPayload = 0;
  pCur->nCompareSortKey = 0; pCur->nCompareKeyField = 0;
  pCur->compareKeyInBuf = 0; pCur->eqSeekMatch = 0; pCur->pSkCacheKey = 0;
  pProllyCur->root = pTE->root;
  pCur->pMutMap = (ProllyMutMap*)pTE->pPending;
  pProllyCur->nAdvance = 0; pProllyCur->bLargeScan = 0;
  pProllyCur->bDropScan = 0; pProllyCur->bScanFromStart = 0;
  pProllyCur->eState = PROLLY_CURSOR_VALID; pCur->eState = CURSOR_VALID;
  if( !pCur->pSeekSortKey ){
    pCur->pSeekSortKey = pCur->aSeekSortKey;
    pCur->nSeekSortKeyAlloc = sizeof(pCur->aSeekSortKey);
  }
  memcpy(pCur->pSeekSortKey, aKey, 9);
  pCur->nSeekSortKey = 9; pCur->nSeekKeyField = 1;
  pCur->nEqProbeSortKey = 9; pCur->nEqProbeKeyField = 1;
}

int sqlite3BtreeProllyCountEqPrefixInLeaf(
  BtCursor *pCur,
  i64 *pnCount,
  int *pbDone
){
  struct TableEntry *pTE;
  ProllyCursorLevel *pLevel;
  const ProllyNode *pNode;
  const u8 *pProbe;
  int nProbe, startIdx, idx, nItems;

  *pnCount = 0;
  *pbDone = 0;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey ) return SQLITE_NOTFOUND;
  if( pCur->eState!=CURSOR_VALID || pCur->mmActive
   || pCur->pBtree->bHasDeferredVerify || (pCur->hints & BTREE_SEEK_EQ)==0
   || pCur->nEqProbeSortKey<=0 || pCur->pSeekSortKey==0 || pCur->pKeyInfo==0
   || pCur->pCachedKeyInfo!=pCur->pKeyInfo
   || (pCur->keyInfoFlags & CUR_KI_ALL_BINARY_ASC)==0
   || (pCur->isTableRoot && pCur->nEqProbeKeyField>(int)pCur->pKeyInfo->nKeyField)
   || pCur->pCur.eState!=PROLLY_CURSOR_VALID ){
    return SQLITE_NOTFOUND;
  }
  pTE = cursorTableEntry(pCur);
  if( (pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap))
   || (pTE && pTE->pPending && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending))
   || !(pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel])->pEntry
   || pLevel->pEntry->node.level!=0
   || pLevel->idx<0 || pLevel->idx>=pLevel->pEntry->node.nItems ){
    return SQLITE_NOTFOUND;
  }
  pNode = &pLevel->pEntry->node;
  nItems = pNode->nItems;
  startIdx = pLevel->idx;
  pProbe = pCur->pSeekSortKey;
  nProbe = pCur->nEqProbeSortKey;

  if( nProbe==9 && pProbe[0]==SORTKEY_NUM ){
    idx = countLeafEqNum9(pNode, startIdx, prollyLoadBE64(pProbe + 1), 1);
  }else{
    idx = startIdx;
    while( idx<nItems ){
      const u8 *pSK; int nSK;
      prollyBtreeNodeKeyInline(pNode, idx, &pSK, &nSK);
      if( nSK<nProbe || !prollyBytesEqFast(pSK, pProbe, nProbe) ) break;
      if( nSK>nProbe && !sortKeyByteStartsField(pSK[nProbe]) ) break;
      idx++;
    }
  }

  *pnCount = (i64)(idx - startIdx);
  if( idx<nItems ){
    *pbDone = 1;
    if( idx!=startIdx ){
      pLevel->idx = idx;
      CLEAR_CACHED_PAYLOAD(pCur); CLEAR_CACHED_SEEK_KEY_KEEP_EQ(pCur);
    }
  }else{
    *pbDone = 0;
    if( nItems - 1 != startIdx ){
      pLevel->idx = nItems - 1;
      CLEAR_CACHED_PAYLOAD(pCur); CLEAR_CACHED_SEEK_KEY_KEEP_EQ(pCur);
    }
  }
  return SQLITE_OK;
}

int sqlite3BtreeProllySeekAndCountEq(
  BtCursor *pCur, UnpackedRecord *pIdxKey, i64 *pnCount, int *pbDone
){
  struct TableEntry *pTE;
  ProllyCursor *pProllyCur;
  ProllyCache *pCache;
  ProllyStats *pStats;
  ProllyCacheEntry *pRoot, *pEntry;
  ProllyCacheEntry *apPath[PROLLY_CURSOR_MAX_DEPTH];
  int aSlot[PROLLY_CURSOR_MAX_DEPTH];
  const ProllyNode *pNode;
  double d;
  u64 targetU64;
  u8 aKey[9];
  u32 evictGen;
  int depth = 0, nItems, leafIdx, leafRes, idx;

  *pnCount = 0;
  *pbDone = 0;
  if( !pCur || pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey
   || pCur->isTableRoot || pCur->eState==CURSOR_FAULT
   || pCur->mmActive || pCur->cachedPayloadOwned || pCur->pCachedFrom
   || pCur->pBtree->bHasDeferredVerify || (pCur->hints & BTREE_SEEK_EQ)==0
   || !pIdxKey || pIdxKey->nField!=1
   || !pCur->pKeyInfo || pCur->pCachedKeyInfo!=pCur->pKeyInfo
   || (pCur->keyInfoFlags & CUR_KI_ALL_BINARY_ASC)==0
   || (pIdxKey->aMem[0].flags
       & (MEM_Int|MEM_Null|MEM_Real|MEM_IntReal|MEM_Str|MEM_Blob|MEM_Zero))!=MEM_Int
   || pIdxKey->aMem[0].u.i<=-9007199254740992LL
   || pIdxKey->aMem[0].u.i>=9007199254740992LL ){
    return SQLITE_NOTFOUND;
  }

  pProllyCur = &pCur->pCur;
  pCache = pProllyCur->pCache;
  if( pProllyCur->pStore->pChunkSource || !pCache
   || prollyCacheUnderPressure(pCache) ){
    return SQLITE_NOTFOUND;
  }

  PROLLY_ASSERT_CURSOR_OWNED(pCur);
  pTE = cursorTableEntry(pCur);
  if( !pTE
   || (pCur->pMutMap && !prollyMutMapIsEmpty(pCur->pMutMap))
   || (pTE->pPending && !prollyMutMapIsEmpty((ProllyMutMap*)pTE->pPending)) ){
    return SQLITE_NOTFOUND;
  }
  pRoot = pProllyCur->aLevel[0].pEntry;
  if( !pRoot || prollyHashCompare(&pTE->root, &pRoot->hash)!=0 ){
    return SQLITE_NOTFOUND;
  }

  d = (double)pIdxKey->aMem[0].u.i;
  memcpy(&targetU64, &d, 8);
  targetU64 = (targetU64 & ((u64)1 << 63)) ? ~targetU64 : (targetU64 ^ ((u64)1 << 63));
  aKey[0] = SORTKEY_NUM;
  sortKeyStoreBE64(aKey + 1, targetU64);

  pStats = pCache->pStats;
  evictGen = pCache->evictGen;
  pEntry = pRoot;
  apPath[0] = pRoot;

  while( pEntry->node.level>0 ){
    int searchRes;
    int slot = prollyNodeSearchBlob(&pEntry->node, aKey, 9, &searchRes, pStats);
    ProllyCacheEntry *pChild;
    if( searchRes>0 && slot<pEntry->node.nItems-1 ) slot++;
    if( pEntry->childGen!=evictGen ) return SQLITE_NOTFOUND;
    pChild = pEntry->apChild[slot];
    if( !pChild || !pChild->pData
     || (pChild->node.nValuePrefix && !pProllyCur->bAllowPrefix)
     || pChild->bReadAheadUnused
     || (pChild->bScanOnly & (PROLLY_CACHE_SCAN_ONLY|PROLLY_CACHE_SCAN_DROP))
     || depth + 1 >= PROLLY_CURSOR_MAX_DEPTH ){
      return SQLITE_NOTFOUND;
    }
    aSlot[depth++] = slot;
    apPath[depth] = pChild;
    pEntry = pChild;
  }
  if( pEntry->node.nItems==0 ) return SQLITE_NOTFOUND;

  if( pCur->pBtree ) pCur->pBtree->nSeek++;
  if( pCur->pBt ) prollyStatAdd(&pCur->pBt->stats, nSeek, 1);
  if( pCache->nScanHold ){
    pCache->nScanHold = pCache->nScanHold>(u32)depth
                      ? pCache->nScanHold - (u32)depth : 0;
  }
  prollyStatAdd(pStats, nCacheHit, (u64)depth);

  pNode = &pEntry->node;
  nItems = pNode->nItems;
  leafIdx = prollyNodeSearchBlob(pNode, aKey, 9, &leafRes, pStats);
  idx = (leafRes>0 || leafIdx>=nItems)
      ? leafIdx : countLeafEqNum9(pNode, leafIdx, targetU64, 0);

  if( idx==leafIdx || idx<nItems ){
    if( pProllyCur->iLevel>0 ){
      int k;
      for(k = 1; k <= pProllyCur->iLevel; k++){
        if( pProllyCur->aLevel[k].pEntry ){
          prollyCacheRelease(pCache, pProllyCur->aLevel[k].pEntry);
          pProllyCur->aLevel[k].pEntry = 0; pProllyCur->aLevel[k].idx = 0;
        }
      }
      pProllyCur->iLevel = 0;
    }
    *pnCount = (i64)(idx - leafIdx);
    *pbDone = 1;
    pProllyCur->eState = PROLLY_CURSOR_INVALID;
    pCur->eState = CURSOR_INVALID;
    pCur->pCachedPayload = 0; pCur->nCachedPayload = 0; pCur->pSkCacheKey = 0;
    return SQLITE_OK;
  }
  pinSeekAndCountLeafEnd(pCur, pTE, apPath, aSlot, depth, nItems, aKey);
  *pnCount = (i64)(nItems - leafIdx);
  *pbDone = 0;
  return SQLITE_OK;
}

#endif
