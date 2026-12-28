
#ifdef DOLTLITE_PROLLY

#include "prolly_diff.h"
#include "prolly_overflow.h"
#include "prolly_record.h"

#include <string.h>

#define DIFF_PREFETCH_MAX_PAIRS 256
#define DIFF_PREFETCH_BATCH_HASHES 256

typedef struct DiffPrefetchPair DiffPrefetchPair;
struct DiffPrefetchPair {
  ProllyHash oldHash;
  ProllyHash newHash;
};

static int diffEnsureBuf(u8 **ppBuf, int *pnCap, int nNeed){
  if( nNeed <= *pnCap ) return SQLITE_OK;
  {
    int nNew = *pnCap ? *pnCap : 64;
    u8 *pNew;
    while( nNew < nNeed ){
      if( nNew > INT_MAX / 2 ){
        nNew = nNeed;
        break;
      }
      nNew *= 2;
    }
    pNew = sqlite3_realloc(*ppBuf, nNew);
    if( !pNew ) return SQLITE_NOMEM;
    *ppBuf = pNew;
    *pnCap = nNew;
  }
  return SQLITE_OK;
}

static void diffCompareKeys(
  ProllyCursor *pOld,
  ProllyCursor *pNew,
  u8 flags,
  int *pCmp
){
  const u8 *pKeyOld; int nKeyOld;
  const u8 *pKeyNew; int nKeyNew;
  (void)flags;
  prollyCursorKey(pOld, &pKeyOld, &nKeyOld);
  prollyCursorKey(pNew, &pKeyNew, &nKeyNew);
  *pCmp = prollyKeyCmp(pKeyOld, nKeyOld, pKeyNew, nKeyNew);
}

static int diffIterCopyKey(
  ProllyDiffIter *pIter,
  ProllyDiffChange *pChange,
  ProllyCursor *pCur,
  u8 flags
){
  const u8 *pKey;
  int nKey;
  prollyCursorKey(pCur, &pKey, &nKey);
  if( nKey>0 ){
    int rc = diffEnsureBuf(&pIter->pKeyCopy, &pIter->nKeyCap, nKey);
    if( rc!=SQLITE_OK ) return rc;
    memcpy(pIter->pKeyCopy, pKey, nKey);
    pIter->nKeyCopy = nKey;
    pChange->pKey = pIter->pKeyCopy;
    pChange->nKey = nKey;
  }else{
    pIter->nKeyCopy = 0;
    pChange->pKey = 0;
    pChange->nKey = 0;
  }
  pChange->keyIsIntKey = (flags & PROLLY_NODE_INTKEY)!=0;
  pChange->intKey = pChange->keyIsIntKey ? prollyCursorIntKey(pCur) : 0;
  return SQLITE_OK;
}

static SQLITE_INLINE int diffValidateSmallHdr(
  const u8 *pData, int nData, int nHdr, int *pnField
){
  const u8 *p = pData + 1;
  const u8 *pHdrEnd = pData + nHdr;
  int off = nHdr;
  int nField = 0;

  while( p < pHdrEnd ){
    u64 st;
    int nSerial;
    if( *p < 0x80 ){
      st = *p++;
    }else{
      int stBytes = dlReadVarint(p, pHdrEnd, &st);
      if( stBytes<=0 ) return SQLITE_CORRUPT;
      p += stBytes;
    }
    if( st==10 || st==11 || st>(u64)INT_MAX ) return SQLITE_CORRUPT;
    if( nField >= DOLTLITE_MAX_RECORD_FIELDS ) return SQLITE_CORRUPT;
    nSerial = dlSerialTypeLen(st);
    if( nSerial<0 || nSerial>nData-off ) return SQLITE_CORRUPT;
    off += nSerial;
    nField++;
  }
  if( p != pHdrEnd || off != nData ) return SQLITE_CORRUPT;
  if( pnField ) *pnField = nField;
  return SQLITE_OK;
}

static SQLITE_INLINE int diffReadSmallSerial(
  const u8 **pp, const u8 *pHdrEnd, int nField,
  int nData, int *pOff, u64 *pSt, int *pLen
){
  const u8 *p = *pp;
  u64 st;
  int len;
  if( *p < 0x80 ){
    st = *p++;
  }else{
    int stBytes = dlReadVarint(p, pHdrEnd, &st);
    if( stBytes<=0 ) return SQLITE_CORRUPT;
    p += stBytes;
  }
  if( st==10 || st==11 || st>(u64)INT_MAX ) return SQLITE_CORRUPT;
  if( nField >= DOLTLITE_MAX_RECORD_FIELDS ) return SQLITE_CORRUPT;
  len = dlSerialTypeLen(st);
  if( len<0 || len > nData - *pOff ) return SQLITE_CORRUPT;
  *pp = p;
  *pOff += len;
  *pSt = st;
  *pLen = len;
  return SQLITE_OK;
}

static SQLITE_NOINLINE int diffRecordsEqualSlow(
  const u8 *pA, int nA,
  const u8 *pB, int nB,
  ProllyFieldAbsentIsNull xAbsentIsNull,
  void *pAbsentCtx,
  int *pEqual,
  int *pnFieldA,
  int *pnFieldB
){
  DoltliteRecordInfo aInfo;
  DoltliteRecordInfo bInfo;
  int nField;
  int i;
  int rc;

  doltliteRecordInfoInit(&aInfo);
  doltliteRecordInfoInit(&bInfo);
  if( nA < 1 || nB < 1 ){
    DoltliteRecordInfo *pInfo;
    const u8 *pRec;
    int nRec;
    if( nA < 1 && nB < 1 ){
      *pEqual = 1;
      return SQLITE_OK;
    }
    pRec = nA < 1 ? pB : pA;
    nRec = nA < 1 ? nB : nA;
    pInfo = nA < 1 ? &bInfo : &aInfo;
    rc = doltliteParseRecordStrict(pRec, nRec, pInfo);
    if( rc!=SQLITE_OK ) return rc;
    if( nA < 1 ){
      if( pnFieldB ) *pnFieldB = pInfo->nField;
    }else if( pnFieldA ){
      *pnFieldA = pInfo->nField;
    }
    if( pInfo->nField > 0 && !xAbsentIsNull ) goto diff_eq_done;
    for(i=0; i<pInfo->nField; i++){
      if( pInfo->aType[i]!=0 || !xAbsentIsNull(pAbsentCtx, i) ){
        goto diff_eq_done;
      }
    }
    *pEqual = 1;
    goto diff_eq_done;
  }

  rc = doltliteParseRecordStrict(pA, nA, &aInfo);
  if( rc!=SQLITE_OK ) return rc;
  if( nA==nB && pB ){
    int nHdr = aInfo.nField ? aInfo.aOffset[0] : nA;
    if( memcmp(pA, pB, nHdr)==0 ){
      if( pnFieldA ) *pnFieldA = aInfo.nField;
      if( pnFieldB ) *pnFieldB = aInfo.nField;
      *pEqual = memcmp(pA+nHdr, pB+nHdr, nA-nHdr)==0;
      goto diff_eq_done;
    }
  }
  rc = doltliteParseRecordStrict(pB, nB, &bInfo);
  if( rc!=SQLITE_OK ){
    doltliteRecordInfoClear(&aInfo);
    return rc;
  }
  if( pnFieldA ) *pnFieldA = aInfo.nField;
  if( pnFieldB ) *pnFieldB = bInfo.nField;

  if( aInfo.nField != bInfo.nField && !xAbsentIsNull ){
    goto diff_eq_done;
  }

  nField = aInfo.nField > bInfo.nField ? aInfo.nField : bInfo.nField;
  for(i=0; i<nField; i++){
    int hasA = i < aInfo.nField;
    int hasB = i < bInfo.nField;
    int stA = hasA ? aInfo.aType[i] : 0;
    int stB = hasB ? bInfo.aType[i] : 0;
    int szA;
    int szB;

    if( hasA != hasB ){
      if( (hasA ? stA : stB)!=0 || !xAbsentIsNull(pAbsentCtx, i) ){
        goto diff_eq_done;
      }
      continue;
    }

    if( stA != stB ){
      if( dlSerialIsInt(stA) && dlSerialIsInt(stB) ){
        i64 vA = dlDecodeSerialInt(stA, pA + aInfo.aOffset[i],
                                   nA - aInfo.aOffset[i]);
        i64 vB = dlDecodeSerialInt(stB, pB + bInfo.aOffset[i],
                                   nB - bInfo.aOffset[i]);
        if( vA != vB ) goto diff_eq_done;
        continue;
      }
      goto diff_eq_done;
    }
    szA = dlSerialTypeLen((u64)stA);
    szB = dlSerialTypeLen((u64)stB);
    if( szA != szB ) goto diff_eq_done;
    if( szA>0 && memcmp(pA + aInfo.aOffset[i], pB + bInfo.aOffset[i], szA)!=0 ){
      goto diff_eq_done;
    }
  }
  *pEqual = 1;
diff_eq_done:
  doltliteRecordInfoClear(&aInfo);
  doltliteRecordInfoClear(&bInfo);
  return SQLITE_OK;
}

static int diffRecordsEqualFieldwise(
  const u8 *pA, int nA,
  const u8 *pB, int nB,
  ProllyFieldAbsentIsNull xAbsentIsNull,
  void *pAbsentCtx,
  int bValidateOnDiff,
  int *pEqual,
  int *pnFieldA,
  int *pnFieldB
){
  int nHdrA, nHdrB;
  const u8 *hA, *hEndA, *hB, *hEndB;
  int offA, offB, nFA, nFB, eq, bCrossInt;

  *pEqual = 0;
  if( pnFieldA ) *pnFieldA = 0;
  if( pnFieldB ) *pnFieldB = 0;
  if( nA<1 || nB<1 || !pA || !pB
   || pA[0]<1 || pA[0]>=0x80 || pA[0]>nA
   || pB[0]<1 || pB[0]>=0x80 || pB[0]>nB ){
    return diffRecordsEqualSlow(pA, nA, pB, nB, xAbsentIsNull, pAbsentCtx,
                                pEqual, pnFieldA, pnFieldB);
  }

  nHdrA = pA[0];
  nHdrB = pB[0];
  if( nA==nB && nHdrA==nHdrB && memcmp(pA, pB, (size_t)nHdrA)==0 ){
    int nHdrField = 0;
    int rc;
    if( nA>nHdrA
     && (pA[nA-1]!=pB[nB-1]
         || memcmp(pA+nHdrA, pB+nHdrA, (size_t)(nA-nHdrA))!=0) ){
      return SQLITE_OK;
    }
    rc = diffValidateSmallHdr(pA, nA, nHdrA, &nHdrField);
    if( rc!=SQLITE_OK ) return rc;
    if( pnFieldA ) *pnFieldA = nHdrField;
    if( pnFieldB ) *pnFieldB = nHdrField;
    *pEqual = 1;
    return SQLITE_OK;
  }

  /* Header-first lockstep scan for small-header records: checks serial types,
  ** cross-width int values, and trailing absent-field NULLness BEFORE touching
  ** unchanged payload bytes (such as wide TEXT columns on UPDATE). When
  ** !bValidateOnDiff (prollyValuesInterchangeable), returns immediately on the
  ** first mismatch without validating the remaining header tail. */
  hA = pA + 1; hEndA = pA + nHdrA; offA = nHdrA; nFA = 0;
  hB = pB + 1; hEndB = pB + nHdrB; offB = nHdrB; nFB = 0;
  eq = 1;
  bCrossInt = 0;
  while( hA < hEndA && hB < hEndB ){
    int posA = offA, posB = offB;
    u64 stA, stB;
    int lenA, lenB;
    if( diffReadSmallSerial(&hA, hEndA, nFA, nA, &offA, &stA, &lenA)!=SQLITE_OK ){
      return SQLITE_CORRUPT;
    }
    if( diffReadSmallSerial(&hB, hEndB, nFB, nB, &offB, &stB, &lenB)!=SQLITE_OK ){
      return SQLITE_CORRUPT;
    }
    nFA++; nFB++;
    if( stA != stB ){
      if( dlSerialIsInt((int)stA) && dlSerialIsInt((int)stB) ){
        i64 vA = (stA==9) ? 1 : (stA==8 ? 0 : dlReadIntBytes(pA + posA, lenA));
        i64 vB = (stB==9) ? 1 : (stB==8 ? 0 : dlReadIntBytes(pB + posB, lenB));
        if( vA != vB ){
          if( !bValidateOnDiff ) return SQLITE_OK;
          eq = 0; break;
        }
        bCrossInt = 1;
      }else{
        if( !bValidateOnDiff ) return SQLITE_OK;
        eq = 0; break;
      }
    }
  }
  if( !eq ){
    u64 st; int len;
    while( hA < hEndA ){
      if( diffReadSmallSerial(&hA, hEndA, nFA, nA, &offA, &st, &len)!=SQLITE_OK ){
        return SQLITE_CORRUPT;
      }
      nFA++;
    }
    while( hB < hEndB ){
      if( diffReadSmallSerial(&hB, hEndB, nFB, nB, &offB, &st, &len)!=SQLITE_OK ){
        return SQLITE_CORRUPT;
      }
      nFB++;
    }
  }else if( hA < hEndA ){
    if( !xAbsentIsNull ){
      if( !bValidateOnDiff ) return SQLITE_OK;
      eq = 0;
    }
    while( hA < hEndA ){
      u64 st; int len;
      if( diffReadSmallSerial(&hA, hEndA, nFA, nA, &offA, &st, &len)!=SQLITE_OK ){
        return SQLITE_CORRUPT;
      }
      if( eq && (st!=0 || !xAbsentIsNull(pAbsentCtx, nFA)) ){
        assert( !bValidateOnDiff );
        return SQLITE_OK;
      }
      nFA++;
    }
  }else if( hB < hEndB ){
    if( !xAbsentIsNull ){
      if( !bValidateOnDiff ) return SQLITE_OK;
      eq = 0;
    }
    while( hB < hEndB ){
      u64 st; int len;
      if( diffReadSmallSerial(&hB, hEndB, nFB, nB, &offB, &st, &len)!=SQLITE_OK ){
        return SQLITE_CORRUPT;
      }
      if( eq && (st!=0 || !xAbsentIsNull(pAbsentCtx, nFB)) ){
        assert( !bValidateOnDiff );
        return SQLITE_OK;
      }
      nFB++;
    }
  }
  if( hA != hEndA || offA != nA || hB != hEndB || offB != nB ){
    return SQLITE_CORRUPT;
  }
  if( eq ){
    if( !bCrossInt ){
      assert( nA - nHdrA == nB - nHdrB );
      if( nA > nHdrA
       && (pA[nA-1]!=pB[nB-1]
           || memcmp(pA+nHdrA, pB+nHdrB, (size_t)(nA-nHdrA))!=0) ){
        eq = 0;
      }
    }else{
      return diffRecordsEqualSlow(pA, nA, pB, nB, xAbsentIsNull, pAbsentCtx,
                                  pEqual, pnFieldA, pnFieldB);
    }
  }
  if( pnFieldA ) *pnFieldA = nFA;
  if( pnFieldB ) *pnFieldB = nFB;
  *pEqual = eq;
  return SQLITE_OK;
}

/* True when the stored record may stand in for the new one, so an update that
** changes nothing can keep the old bytes and leave the table hash alone.
** Semantic equality is not enough: a record that drops trailing fields compares
** equal to the longer one it replaces, and keeping those bytes would leave the
** dropped column in storage for the next ADD COLUMN to read back.
** nSchemaField is the current record width (0 if unknown). A stored row no
** wider than that still belongs to this schema, so its explicit trailing
** NULLs may stand in for a shorter write of the same values.
** When field counts differ, trailing fields are matched against NULL only when
** xAbsentIsNull confirms an absent field reads as NULL (not a non-NULL default). */
int prollyValuesInterchangeable(
  const u8 *pOld, int nOld,
  const u8 *pNew, int nNew,
  int nSchemaField,
  ProllyFieldAbsentIsNull xAbsentIsNull,
  void *pAbsentCtx,
  int *pOk
){
  int equal = 0;
  int nFieldOld = 0;
  int nFieldNew = 0;
  int rc;

  *pOk = 0;
  rc = diffRecordsEqualFieldwise(pOld, nOld, pNew, nNew,
                                 xAbsentIsNull, pAbsentCtx, 0,
                                 &equal, &nFieldOld, &nFieldNew);
  if( rc!=SQLITE_OK ) return rc;
  if( !equal ) return SQLITE_OK;
  if( nFieldOld<=nFieldNew
   || (nSchemaField>0 && nFieldOld<=nSchemaField) ){
    *pOk = 1;
  }
  return SQLITE_OK;
}

static int diffValidateRecordStrict(const u8 *pData, int nData){
  const u8 *p;
  const u8 *pEnd;
  const u8 *pHdrEnd;
  u64 hdrSize;
  int hdrBytes;
  int off;
  int nField = 0;

  if( !pData || nData < 1 ) return SQLITE_CORRUPT;
  p = pData;
  pEnd = pData + nData;

  hdrBytes = dlReadVarint(p, pEnd, &hdrSize);
  if( hdrBytes<=0 ) return SQLITE_CORRUPT;
  if( hdrSize < (u64)hdrBytes || hdrSize > (u64)nData ) return SQLITE_CORRUPT;
  p += hdrBytes;
  pHdrEnd = pData + (int)hdrSize;
  off = (int)hdrSize;

  while( p < pHdrEnd ){
    u64 st;
    int stBytes = dlReadVarint(p, pHdrEnd, &st);
    int nSerial;
    if( stBytes<=0 ) return SQLITE_CORRUPT;
    if( st==10 || st==11 || st>(u64)INT_MAX ) return SQLITE_CORRUPT;
    if( nField >= DOLTLITE_MAX_RECORD_FIELDS ) return SQLITE_CORRUPT;
    p += stBytes;
    nSerial = dlSerialTypeLen(st);
    if( nSerial<0 || nSerial>nData-off ) return SQLITE_CORRUPT;
    off += nSerial;
    nField++;
  }
  if( p != pHdrEnd || off != nData ) return SQLITE_CORRUPT;
  return SQLITE_OK;
}

int prollyValuesEqual(
  const u8 *pA, int nA,
  const u8 *pB, int nB,
  int *pEqual
){
  int rc;
  /* No store to fetch from here: references are equal only when identical,
  ** and a caller that needs more resolves them first. */
  if( prollyValueIsOverflow(pA, nA) || prollyValueIsOverflow(pB, nB) ){
    *pEqual = nA==nB && memcmp(pA, pB, nA)==0;
    return SQLITE_OK;
  }
  if( nA==nB ){
    if( nA==0 ){
      *pEqual = 1;
      return SQLITE_OK;
    }
    if( memcmp(pA, pB, nA)==0 ){
      rc = diffValidateRecordStrict(pA, nA);
      if( rc!=SQLITE_OK ){
        *pEqual = 0;
        return rc;
      }
      *pEqual = 1;
      return SQLITE_OK;
    }
  }
  return diffRecordsEqualFieldwise(pA, nA, pB, nB, 0, 0, 1, pEqual, 0, 0);
}

static int diffValuesEqual(ProllyDiffIter *pIter, int *pEqual){
  const u8 *pOldVal; int nOldVal;
  const u8 *pNewVal; int nNewVal;
  int rc;
  prollyCursorValue(pIter->pCurOld, &pOldVal, &nOldVal);
  prollyCursorValue(pIter->pCurNew, &pNewVal, &nNewVal);
  if( prollyValueIsOverflow(pOldVal, nOldVal)
   || prollyValueIsOverflow(pNewVal, nNewVal) ){
    /* A reference is a function of the value, so equal ones need no fetch.
    ** A caller's comparison may still tell equal bytes apart. */
    if( !pIter->xEqual
     && nOldVal==nNewVal && memcmp(pOldVal, pNewVal, nOldVal)==0 ){
      *pEqual = 1;
      return SQLITE_OK;
    }
    rc = prollyCursorValueFull(pIter->pCurOld, &pOldVal, &nOldVal);
    if( rc==SQLITE_OK ){
      rc = prollyCursorValueFull(pIter->pCurNew, &pNewVal, &nNewVal);
    }
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pIter->xEqual ){
    return pIter->xEqual(pIter->pCompare, pOldVal, nOldVal,
                         pNewVal, nNewVal, pEqual);
  }
  return prollyValuesEqual(pOldVal, nOldVal, pNewVal, nNewVal, pEqual);
}

/* The leaf walk hands out a leaf's bytes as the value, which they are only
** when nothing in the leaf is stored out of line. */
static int diffLeafValuesInline(const ProllyNode *pNode){
  int i;
  if( pNode->nDataPhys!=pNode->nData || pNode->nValuePrefix ) return 0;
  for(i=0; i<(int)pNode->nItems; i++){
    const u8 *pVal; int nVal;
    prollyNodeValue(pNode, i, &pVal, &nVal);
    if( prollyValueIsOverflow(pVal, nVal) ) return 0;
  }
  return 1;
}

static int diffNodeKeyCmp(
  const ProllyNode *pA, int iA,
  const ProllyNode *pB, int iB,
  u8 flags
){
  const u8 *pKA; int nKA;
  const u8 *pKB; int nKB;
  (void)flags;
  prollyNodeKey(pA, iA, &pKA, &nKA);
  prollyNodeKey(pB, iB, &pKB, &nKB);
  return prollyKeyCmp(pKA, nKA, pKB, nKB);
}

static void diffIterResetCopies(ProllyDiffIter *pIter){
  pIter->nKeyCopy = 0;
  pIter->nOldValCopy = 0;
  pIter->nNewValCopy = 0;
}

static void diffIterFreeCopies(ProllyDiffIter *pIter){
  sqlite3_free(pIter->pKeyCopy);
  pIter->pKeyCopy = 0;
  pIter->nKeyCopy = 0;
  pIter->nKeyCap = 0;
  sqlite3_free(pIter->pOldValCopy);
  pIter->pOldValCopy = 0;
  pIter->nOldValCopy = 0;
  pIter->nOldValCap = 0;
  sqlite3_free(pIter->pNewValCopy);
  pIter->pNewValCopy = 0;
  pIter->nNewValCopy = 0;
  pIter->nNewValCap = 0;
}

/* Copy into the iterator-owned scratch buffer; nSrc==0 is null. */
static int diffSetChangeVal(
  ProllyDiffIter *pIter,
  u8 **ppCopy, int *pnCopy, int *pnCap,
  const u8 **ppOut, int *pnOut,
  const u8 *pSrc, int nSrc
){
  if( nSrc > 0 ){
    int rc = diffEnsureBuf(ppCopy, pnCap, nSrc);
    if( rc!=SQLITE_OK ){ pIter->rc = rc; return rc; }
    memcpy(*ppCopy, pSrc, nSrc);
    *pnCopy = nSrc;
    *ppOut = *ppCopy;
    *pnOut = nSrc;
  }else{
    *pnCopy = 0;
    *ppOut = 0;
    *pnOut = 0;
  }
  return SQLITE_OK;
}

/* Open dual cursors over a differing range: whole subtrees, or a subtree
** tail past the boundary key a suspended internal walk stopped at. */
static int diffIterActivateRange(
  ProllyDiffIter *pIter,
  const ProllyHash *pOldHash,
  const ProllyHash *pNewHash,
  const ProllyNode *pSeekNode,
  int iSeekItem,
  int expectedLevel
){
  int rc = SQLITE_OK;
  int emO = 0, emN = 0;

  pIter->pCurOld = (ProllyCursor*)sqlite3_malloc(sizeof(ProllyCursor));
  pIter->pCurNew = (ProllyCursor*)sqlite3_malloc(sizeof(ProllyCursor));
  if( !pIter->pCurOld || !pIter->pCurNew ){
    sqlite3_free(pIter->pCurOld);
    sqlite3_free(pIter->pCurNew);
    pIter->pCurOld = 0;
    pIter->pCurNew = 0;
    return SQLITE_NOMEM;
  }
  prollyCursorInit(pIter->pCurOld, pIter->pStore, pIter->pCache,
                   pOldHash, pIter->oldFlags);
  prollyCursorInit(pIter->pCurNew, pIter->pStore, pIter->pCache,
                   pNewHash, pIter->newFlags);

  if( pSeekNode && (pIter->flags & PROLLY_NODE_INTKEY) ){
    i64 seekKey = prollyNodeIntKey(pSeekNode, iSeekItem);
    rc = prollyCursorSeekInt(pIter->pCurOld, seekKey, &emO);
    if( rc==SQLITE_OK && emO<=0 && prollyCursorIsValid(pIter->pCurOld) ){
      rc = prollyCursorNext(pIter->pCurOld);
    }
    if( rc==SQLITE_OK ){
      rc = prollyCursorSeekInt(pIter->pCurNew, seekKey, &emN);
      if( rc==SQLITE_OK && emN<=0 && prollyCursorIsValid(pIter->pCurNew) ){
        rc = prollyCursorNext(pIter->pCurNew);
      }
    }
  }else if( pSeekNode ){
    const u8 *pSK; int nSK;
    prollyNodeKey(pSeekNode, iSeekItem, &pSK, &nSK);
    rc = prollyCursorSeekBlob(pIter->pCurOld, pSK, nSK, &emO);
    if( rc==SQLITE_OK && emO<=0 && prollyCursorIsValid(pIter->pCurOld) ){
      rc = prollyCursorNext(pIter->pCurOld);
    }
    if( rc==SQLITE_OK ){
      rc = prollyCursorSeekBlob(pIter->pCurNew, pSK, nSK, &emN);
      if( rc==SQLITE_OK && emN<=0 && prollyCursorIsValid(pIter->pCurNew) ){
        rc = prollyCursorNext(pIter->pCurNew);
      }
    }
  }else{
    rc = prollyCursorFirst(pIter->pCurOld, &emO);
    if( rc==SQLITE_OK ) rc = prollyCursorFirst(pIter->pCurNew, &emN);
  }

  if( rc==SQLITE_OK && expectedLevel>=0 ){
    if( !prollyHashIsEmpty(pOldHash)
     && pIter->pCurOld->aLevel[0].pEntry
     && (int)pIter->pCurOld->aLevel[0].pEntry->node.level!=expectedLevel ){
      rc = SQLITE_CORRUPT;
    }
    if( rc==SQLITE_OK
     && !prollyHashIsEmpty(pNewHash)
     && pIter->pCurNew->aLevel[0].pEntry
     && (int)pIter->pCurNew->aLevel[0].pEntry->node.level!=expectedLevel ){
      rc = SQLITE_CORRUPT;
    }
  }

  if( rc!=SQLITE_OK ){
    prollyCursorClose(pIter->pCurOld);
    prollyCursorClose(pIter->pCurNew);
    sqlite3_free(pIter->pCurOld);
    sqlite3_free(pIter->pCurNew);
    pIter->pCurOld = 0;
    pIter->pCurNew = 0;
    return rc;
  }
  pIter->cursorsActive = 1;
  return SQLITE_OK;
}

static void diffIterCloseCursors(ProllyDiffIter *pIter){
  if( pIter->pCurOld ){
    prollyCursorClose(pIter->pCurOld);
    sqlite3_free(pIter->pCurOld);
    pIter->pCurOld = 0;
  }
  if( pIter->pCurNew ){
    prollyCursorClose(pIter->pCurNew);
    sqlite3_free(pIter->pCurNew);
    pIter->pCurNew = 0;
  }
  pIter->cursorsActive = 0;
}

static void diffIterCloseLeaves(ProllyDiffIter *pIter){
  if( pIter->pLeafOld ){
    prollyCacheRelease(pIter->pCache, pIter->pLeafOld);
    pIter->pLeafOld = 0;
  }
  if( pIter->pLeafNew ){
    prollyCacheRelease(pIter->pCache, pIter->pLeafNew);
    pIter->pLeafNew = 0;
  }
  pIter->iLeafOld = 0;
  pIter->iLeafNew = 0;
  pIter->leavesActive = 0;
}

static void diffIterPopFrame(ProllyDiffIter *pIter){
  DiffIterFrame *pF;
  if( pIter->nFrames<=0 ) return;
  pF = &pIter->aFrames[--pIter->nFrames];
  if( pF->pOldEntry ) prollyCacheRelease(pIter->pCache, pF->pOldEntry);
  if( pF->pNewEntry ) prollyCacheRelease(pIter->pCache, pF->pNewEntry);
  memset(pF, 0, sizeof(*pF));
}

static int diffIterEnsurePrefetchBuf(ProllyDiffIter *pIter){
  if( pIter->pPrefetchPairs ) return SQLITE_OK;
  pIter->pPrefetchPairs = sqlite3_malloc64(
      (sqlite3_uint64)DIFF_PREFETCH_MAX_PAIRS * sizeof(DiffPrefetchPair)
    + (sqlite3_uint64)DIFF_PREFETCH_BATCH_HASHES * sizeof(ProllyHash));
  if( !pIter->pPrefetchPairs ) return SQLITE_NOMEM;
  pIter->pPrefetchHashes = (DiffPrefetchPair*)pIter->pPrefetchPairs
                         + DIFF_PREFETCH_MAX_PAIRS;
  return SQLITE_OK;
}

static int diffNodeFlagsMatch(const ProllyNode *pNode, u8 expectedFlags){
  return (pNode->flags & (PROLLY_NODE_INTKEY|PROLLY_NODE_BLOBKEY))
      == (expectedFlags & (PROLLY_NODE_INTKEY|PROLLY_NODE_BLOBKEY));
}

static int diffIterLoadNodePair(
  ProllyDiffIter *pIter,
  const ProllyHash *pOldHash,
  const ProllyHash *pNewHash,
  int expectedLevel,
  ProllyCacheEntry **ppOldEntry,
  ProllyCacheEntry **ppNewEntry
){
  ProllyCacheEntry *pOld = 0;
  ProllyCacheEntry *pNew = 0;
  int rc;

  *ppOldEntry = 0;
  *ppNewEntry = 0;
  rc = prollyLoadNode(pIter->pStore, pIter->pCache, pOldHash, &pOld);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyLoadNode(pIter->pStore, pIter->pCache, pNewHash, &pNew);
  if( rc!=SQLITE_OK ){
    prollyCacheRelease(pIter->pCache, pOld);
    return rc;
  }
  if( (int)pOld->node.level>=PROLLY_CURSOR_MAX_DEPTH
   || (int)pNew->node.level>=PROLLY_CURSOR_MAX_DEPTH
   || !diffNodeFlagsMatch(&pOld->node, pIter->oldFlags)
   || !diffNodeFlagsMatch(&pNew->node, pIter->newFlags)
   || (expectedLevel>=0
    && ((int)pOld->node.level!=expectedLevel
     || (int)pNew->node.level!=expectedLevel)) ){
    prollyCacheRelease(pIter->pCache, pOld);
    prollyCacheRelease(pIter->pCache, pNew);
    return SQLITE_CORRUPT;
  }
  *ppOldEntry = pOld;
  *ppNewEntry = pNew;
  return SQLITE_OK;
}

static void diffIterCollectAlignedPairs(
  const ProllyDiffIter *pIter,
  const ProllyNode *pOldNode,
  const ProllyNode *pNewNode,
  int *pi, int *pj,
  DiffPrefetchPair *aPair,
  int *pnPair
){
  int i = *pi;
  int j = *pj;
  int nPair = *pnPair;
  while( i<(int)pOldNode->nItems
      && j<(int)pNewNode->nItems
      && nPair<DIFF_PREFETCH_MAX_PAIRS ){
    DiffPrefetchPair *pPair = &aPair[nPair];
    prollyNodeChildHash(pOldNode, i, &pPair->oldHash);
    prollyNodeChildHash(pNewNode, j, &pPair->newHash);
    if( prollyHashCompare(&pPair->oldHash, &pPair->newHash)==0 ){
      i++;
      j++;
      continue;
    }
    if( diffNodeKeyCmp(pOldNode, i, pNewNode, j, pIter->flags)!=0 ){
      break;
    }
    nPair++;
    i++;
    j++;
  }
  *pi = i;
  *pj = j;
  *pnPair = nPair;
}

static int diffIterPrefetchPairs(
  ProllyDiffIter *pIter,
  const DiffPrefetchPair *aInitial,
  int nInitial,
  int expectedLevel
){
  DiffPrefetchPair *aPair;
  ProllyHash *aHash;
  int iLevel = 0;
  int nPair = nInitial;
  int depth = 0;
  int rc = SQLITE_OK;

  if( !pIter->pStore->pChunkSource || nInitial==0 ) return SQLITE_OK;
  rc = diffIterEnsurePrefetchBuf(pIter);
  if( rc!=SQLITE_OK ) return rc;
  aPair = (DiffPrefetchPair*)pIter->pPrefetchPairs;
  aHash = (ProllyHash*)pIter->pPrefetchHashes;
  if( aPair != aInitial ){
    memcpy(aPair, aInitial, (size_t)nInitial * sizeof(DiffPrefetchPair));
  }

  while( iLevel<nPair ){
    int iLevelEnd = nPair;
    int iBatch = iLevel;
    int nextExpectedLevel = expectedLevel>0 ? expectedLevel - 1 : -1;
    int k;

    if( depth>=PROLLY_CURSOR_MAX_DEPTH ){
      return SQLITE_CORRUPT;
    }

    while( iBatch<iLevelEnd ){
      int nBatchPair = iLevelEnd - iBatch;
      int nHash;
      if( nBatchPair>DIFF_PREFETCH_BATCH_HASHES/2 ){
        nBatchPair = DIFF_PREFETCH_BATCH_HASHES/2;
      }
      for(k=0; k<nBatchPair; k++){
        aHash[k*2] = aPair[iBatch+k].oldHash;
        aHash[k*2+1] = aPair[iBatch+k].newHash;
      }
      nHash = nBatchPair * 2;
      rc = chunkStoreSourcePrefetchMany(pIter->pStore, aHash, nHash);
      if( rc!=SQLITE_OK ) return rc;
      iBatch += nBatchPair;
    }

    if( pIter->shapeMismatch ) break;
    for(k=iLevel; k<iLevelEnd && nPair<DIFF_PREFETCH_MAX_PAIRS; k++){
      ProllyCacheEntry *pOldEntry = 0;
      ProllyCacheEntry *pNewEntry = 0;
      int i = 0;
      int j = 0;

      rc = diffIterLoadNodePair(pIter, &aPair[k].oldHash, &aPair[k].newHash,
                                expectedLevel, &pOldEntry, &pNewEntry);
      if( rc!=SQLITE_OK ) return rc;
      if( pOldEntry->node.level>0 && pNewEntry->node.level>0
       && pOldEntry->node.level==pNewEntry->node.level ){
        nextExpectedLevel = (int)pOldEntry->node.level - 1;
        diffIterCollectAlignedPairs(pIter, &pOldEntry->node, &pNewEntry->node,
                                    &i, &j, aPair, &nPair);
      }
      prollyCacheRelease(pIter->pCache, pOldEntry);
      prollyCacheRelease(pIter->pCache, pNewEntry);
    }
    expectedLevel = nextExpectedLevel;
    depth++;
    iLevel = iLevelEnd;
  }

  return SQLITE_OK;
}

static int diffIterPrefetchFrame(
  ProllyDiffIter *pIter,
  DiffIterFrame *pF
){
  DiffPrefetchPair *aPair;
  int i = pF->i;
  int j = pF->j;
  int nPair = 0;
  int rc;

  if( !pIter->pStore->pChunkSource ) return SQLITE_OK;
  if( i<pF->iPrefetched && j<pF->jPrefetched ) return SQLITE_OK;
  rc = diffIterEnsurePrefetchBuf(pIter);
  if( rc!=SQLITE_OK ) return rc;
  aPair = (DiffPrefetchPair*)pIter->pPrefetchPairs;

  diffIterCollectAlignedPairs(pIter, &pF->pOldEntry->node, &pF->pNewEntry->node,
                              &i, &j, aPair, &nPair);

  pF->iPrefetched = i;
  pF->jPrefetched = j;
  return diffIterPrefetchPairs(pIter, aPair, nPair,
                               (int)pF->pOldEntry->node.level - 1);
}

/* Expand one differing subtree pair: identical hashes vanish, same-level
** internal pairs suspend as a frame, same-level leaf pairs walk directly
** from pinned cache entries, everything else becomes a cursor range. */
static int diffIterDescendPair(
  ProllyDiffIter *pIter,
  const ProllyHash *pOldHash,
  const ProllyHash *pNewHash,
  int expectedLevel
){
  ProllyCacheEntry *pOldEntry = 0;
  ProllyCacheEntry *pNewEntry = 0;
  int rc;

  if( prollyHashCompare(pOldHash, pNewHash)==0 ) return SQLITE_OK;
  if( prollyHashIsEmpty(pOldHash) && prollyHashIsEmpty(pNewHash) ){
    return SQLITE_OK;
  }
  if( prollyHashIsEmpty(pOldHash) || prollyHashIsEmpty(pNewHash) ){
    return diffIterActivateRange(pIter, pOldHash, pNewHash, 0, 0, expectedLevel);
  }

  rc = diffIterLoadNodePair(pIter, pOldHash, pNewHash, expectedLevel,
                            &pOldEntry, &pNewEntry);
  if( rc!=SQLITE_OK ) return rc;

  if( pOldEntry->node.level>0 && pNewEntry->node.level>0
   && pOldEntry->node.level==pNewEntry->node.level ){
    DiffIterFrame *pF;
    if( pIter->nFrames>=PROLLY_CURSOR_MAX_DEPTH ){
      prollyCacheRelease(pIter->pCache, pOldEntry);
      prollyCacheRelease(pIter->pCache, pNewEntry);
      return SQLITE_CORRUPT;
    }
    if( pIter->nFrames+1 > pIter->nFramesAlloc ){
      int nNew = pIter->nFramesAlloc ? pIter->nFramesAlloc*2 : 8;
      DiffIterFrame *aNew = sqlite3_realloc(pIter->aFrames,
          nNew * (int)sizeof(DiffIterFrame));
      if( !aNew ){
        prollyCacheRelease(pIter->pCache, pOldEntry);
        prollyCacheRelease(pIter->pCache, pNewEntry);
        return SQLITE_NOMEM;
      }
      pIter->aFrames = aNew;
      pIter->nFramesAlloc = nNew;
    }
    pF = &pIter->aFrames[pIter->nFrames++];
    memset(pF, 0, sizeof(*pF));
    pF->oldHash = *pOldHash;
    pF->newHash = *pNewHash;
    pF->pOldEntry = pOldEntry;
    pF->pNewEntry = pNewEntry;
    return SQLITE_OK;
  }

  if( pOldEntry->node.level==0 && pNewEntry->node.level==0
   && !pIter->shapeMismatch
   && diffLeafValuesInline(&pOldEntry->node)
   && diffLeafValuesInline(&pNewEntry->node) ){
    pIter->pLeafOld = pOldEntry;
    pIter->pLeafNew = pNewEntry;
    pIter->iLeafOld = 0;
    pIter->iLeafNew = 0;
    pIter->leavesActive = 1;
    return SQLITE_OK;
  }

  prollyCacheRelease(pIter->pCache, pOldEntry);
  prollyCacheRelease(pIter->pCache, pNewEntry);
  return diffIterActivateRange(pIter, pOldHash, pNewHash, 0, 0, expectedLevel);
}

/* Resume the top frame's child walk until it activates a leaf pair or
** cursor range, pushes a deeper frame, or exhausts (pop). */
static int diffIterAdvanceFrame(ProllyDiffIter *pIter){
  DiffIterFrame *pF = &pIter->aFrames[pIter->nFrames-1];
  const ProllyNode *pOldNode = &pF->pOldEntry->node;
  const ProllyNode *pNewNode = &pF->pNewEntry->node;
  int rc = SQLITE_OK;

  while( pF->i < (int)pOldNode->nItems
      && pF->j < (int)pNewNode->nItems ){
    ProllyHash oldChild, newChild;
    int cmp;
    prollyNodeChildHash(pOldNode, pF->i, &oldChild);
    prollyNodeChildHash(pNewNode, pF->j, &newChild);

    if( prollyHashCompare(&oldChild, &newChild)==0 ){
      pF->i++;
      pF->j++;
      continue;
    }

    cmp = diffNodeKeyCmp(pOldNode, pF->i, pNewNode, pF->j, pIter->flags);
    if( cmp==0 ){
      int childLevel = (int)pOldNode->level - 1;
      rc = diffIterPrefetchFrame(pIter, pF);
      if( rc!=SQLITE_OK ) return rc;
      pF->i++;
      pF->j++;
      return diffIterDescendPair(pIter, &oldChild, &newChild, childLevel);
    }

    /* Chunk boundaries diverged; walk the rest of both subtrees as one
    ** range starting past the last shared boundary. */
    {
      int iSeek = pF->i - 1;
      const ProllyNode *pSeekNode = iSeek>=0 ? pOldNode : 0;
      ProllyHash oldHash = pF->oldHash;
      ProllyHash newHash = pF->newHash;
      pF->i = (int)pOldNode->nItems;
      pF->j = (int)pNewNode->nItems;
      rc = diffIterActivateRange(pIter, &oldHash, &newHash,
                                 pSeekNode, iSeek, -1);
      return rc;
    }
  }

  if( pF->i < (int)pOldNode->nItems ){
    ProllyHash ch;
    ProllyHash empty;
    int childLevel = (int)pOldNode->level - 1;
    memset(&empty, 0, sizeof(empty));
    prollyNodeChildHash(pOldNode, pF->i, &ch);
    pF->i++;
    return diffIterActivateRange(pIter, &ch, &empty, 0, 0, childLevel);
  }
  if( pF->j < (int)pNewNode->nItems ){
    ProllyHash ch;
    ProllyHash empty;
    int childLevel = (int)pOldNode->level - 1;
    memset(&empty, 0, sizeof(empty));
    prollyNodeChildHash(pNewNode, pF->j, &ch);
    pF->j++;
    return diffIterActivateRange(pIter, &empty, &ch, 0, 0, childLevel);
  }

  diffIterPopFrame(pIter);
  return SQLITE_OK;
}

int prollyDiffIterOpenCompare(
  ProllyDiffIter *pIter,
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pOldRoot,
  const ProllyHash *pNewRoot,
  u8 oldFlags,
  u8 newFlags,
  ProllyDiffCompare xEqual,
  void *pCompare
){
  int rc = SQLITE_OK;

  memset(pIter, 0, sizeof(*pIter));
  pIter->pStore = pStore;
  pIter->pCache = pCache;
  pIter->flags = oldFlags;
  pIter->oldFlags = oldFlags;
  pIter->newFlags = newFlags;
  pIter->shapeMismatch =
      ((oldFlags ^ newFlags) & PROLLY_NODE_INTKEY)!=0;
  pIter->xEqual = xEqual;
  pIter->pCompare = pCompare;

  if( pStore->pChunkSource
   && prollyHashCompare(pOldRoot, pNewRoot)!=0 ){
    if( !prollyHashIsEmpty(pOldRoot) && !prollyHashIsEmpty(pNewRoot) ){
      DiffPrefetchPair rootPair;
      rootPair.oldHash = *pOldRoot;
      rootPair.newHash = *pNewRoot;
      rc = diffIterPrefetchPairs(pIter, &rootPair, 1, -1);
    }else{
      ProllyHash rootHash = prollyHashIsEmpty(pOldRoot)
                          ? *pNewRoot : *pOldRoot;
      rc = chunkStoreSourcePrefetchMany(pStore, &rootHash, 1);
    }
    if( rc!=SQLITE_OK ){
      prollyDiffIterClose(pIter);
      pIter->rc = rc;
      return rc;
    }
  }

  if( pIter->shapeMismatch || xEqual ){
    rc = diffIterActivateRange(pIter, pOldRoot, pNewRoot, 0, 0, -1);
  }else{
    rc = diffIterDescendPair(pIter, pOldRoot, pNewRoot, -1);
  }
  if( rc!=SQLITE_OK ){
    prollyDiffIterClose(pIter);
    pIter->rc = rc;
    return rc;
  }

  if( !pIter->cursorsActive && !pIter->leavesActive && pIter->nFrames==0 ){
    pIter->eof = 1;
  }else if( pIter->leavesActive
         && pIter->iLeafOld >= (int)pIter->pLeafOld->node.nItems
         && pIter->iLeafNew >= (int)pIter->pLeafNew->node.nItems
         && pIter->nFrames==0 ){
    diffIterCloseLeaves(pIter);
    pIter->eof = 1;
  }else if( pIter->cursorsActive
         && !prollyCursorIsValid(pIter->pCurOld)
         && !prollyCursorIsValid(pIter->pCurNew)
         && pIter->nFrames==0 ){
    pIter->eof = 1;
  }

  return SQLITE_OK;
}

int prollyDiffIterOpen(
  ProllyDiffIter *pIter,
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pOldRoot,
  const ProllyHash *pNewRoot,
  u8 oldFlags,
  u8 newFlags
){
  return prollyDiffIterOpenCompare(pIter, pStore, pCache, pOldRoot, pNewRoot,
                                   oldFlags, newFlags, 0, 0);
}

/* Both trees are keyed by integer; an empty root has no row. */
int prollyDiffIterOpenIntKey(
  ProllyDiffIter *pIter,
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pOldRoot,
  const ProllyHash *pNewRoot,
  ProllyDiffCompare xEqual,
  void *pCompare,
  i64 intKey
){
  int rc;
  int res = 0;

  memset(pIter, 0, sizeof(*pIter));
  pIter->pStore = pStore;
  pIter->pCache = pCache;
  pIter->flags = PROLLY_NODE_INTKEY;
  pIter->oldFlags = PROLLY_NODE_INTKEY;
  pIter->newFlags = PROLLY_NODE_INTKEY;
  pIter->xEqual = xEqual;
  pIter->pCompare = pCompare;
  pIter->pointOnly = 1;
  pIter->pointKey = intKey;
  if( !xEqual && prollyHashCompare(pOldRoot, pNewRoot)==0 ){
    pIter->eof = 1;
    return SQLITE_OK;
  }
  pIter->pCurOld = (ProllyCursor*)sqlite3_malloc(sizeof(ProllyCursor));
  pIter->pCurNew = (ProllyCursor*)sqlite3_malloc(sizeof(ProllyCursor));
  if( !pIter->pCurOld || !pIter->pCurNew ){
    sqlite3_free(pIter->pCurOld);
    sqlite3_free(pIter->pCurNew);
    pIter->pCurOld = 0;
    pIter->pCurNew = 0;
    pIter->eof = 1;
    pIter->rc = SQLITE_NOMEM;
    return SQLITE_NOMEM;
  }
  prollyCursorInit(pIter->pCurOld, pStore, pCache, pOldRoot,
                   PROLLY_NODE_INTKEY);
  prollyCursorInit(pIter->pCurNew, pStore, pCache, pNewRoot,
                   PROLLY_NODE_INTKEY);
  pIter->cursorsActive = 1;
  rc = prollyCursorSeekInt(pIter->pCurOld, intKey, &res);
  if( rc==SQLITE_OK ) rc = prollyCursorSeekInt(pIter->pCurNew, intKey, &res);
  if( rc!=SQLITE_OK ){
    diffIterCloseCursors(pIter);
    pIter->eof = 1;
    pIter->rc = rc;
  }
  return rc;
}

static int diffIterEmitSingleSide(
  ProllyDiffIter *pIter,
  ProllyDiffChange *pCh,
  int isAdd
){
  ProllyCursor *pCur = isAdd ? pIter->pCurNew : pIter->pCurOld;
  u8 flags = isAdd ? pIter->newFlags : pIter->oldFlags;
  u8 **ppCopy = isAdd ? &pIter->pNewValCopy : &pIter->pOldValCopy;
  int *pnCopy = isAdd ? &pIter->nNewValCopy : &pIter->nOldValCopy;
  int *pnCap = isAdd ? &pIter->nNewValCap : &pIter->nOldValCap;
  const u8 **ppValOut = isAdd ? &pCh->pNewVal : &pCh->pOldVal;
  int *pnValOut = isAdd ? &pCh->nNewVal : &pCh->nOldVal;
  const u8 *pVal;
  int nVal;

  pCh->type = isAdd ? PROLLY_DIFF_ADD : PROLLY_DIFF_DELETE;
  pIter->rc = diffIterCopyKey(pIter, pCh, pCur, flags);
  if( pIter->rc!=SQLITE_OK ) return pIter->rc;
  pIter->rc = prollyCursorValueFull(pCur, &pVal, &nVal);
  if( pIter->rc!=SQLITE_OK ) return pIter->rc;
  if( diffSetChangeVal(pIter, ppCopy, pnCopy, pnCap, ppValOut, pnValOut,
                       pVal, nVal) ){
    return SQLITE_NOMEM;
  }
  pIter->rc = prollyCursorNext(pCur);
  return pIter->rc;
}

static int diffIterEmitLeafSide(
  ProllyDiffChange *pCh,
  const ProllyNode *pNode,
  int *piIdx,
  u8 flags,
  int isAdd
){
  const u8 *pKey; int nKey;
  const u8 *pVal; int nVal;
  int idx = *piIdx;

  pCh->type = isAdd ? PROLLY_DIFF_ADD : PROLLY_DIFF_DELETE;
  prollyNodeKey(pNode, idx, &pKey, &nKey);
  pCh->pKey = nKey > 0 ? pKey : 0;
  pCh->nKey = nKey;
  pCh->keyIsIntKey = (flags & PROLLY_NODE_INTKEY) != 0;
  pCh->intKey = pCh->keyIsIntKey ? prollyNodeIntKey(pNode, idx) : 0;

  prollyNodeValue(pNode, idx, &pVal, &nVal);
  if( isAdd ){
    pCh->pNewVal = nVal > 0 ? pVal : 0;
    pCh->nNewVal = nVal;
  }else{
    pCh->pOldVal = nVal > 0 ? pVal : 0;
    pCh->nOldVal = nVal;
  }
  *piIdx = idx + 1;
  return SQLITE_ROW;
}

/* Walk an aligned pair of pinned level-0 leaves directly without cursor
** overhead or per-row copies; pointers remain valid until the next step. */
static int diffIterStepLeaves(ProllyDiffIter *pIter, ProllyDiffChange *pCh){
  const ProllyNode *pOld = &pIter->pLeafOld->node;
  const ProllyNode *pNew = &pIter->pLeafNew->node;
  int isInt = (pIter->flags & PROLLY_NODE_INTKEY) != 0;

  for(;;){
    int validOld = pIter->iLeafOld < (int)pOld->nItems;
    int validNew = pIter->iLeafNew < (int)pNew->nItems;

    if( !validOld && !validNew ){
      diffIterCloseLeaves(pIter);
      return SQLITE_OK;
    }

    memset(pCh, 0, sizeof(*pCh));

    if( validOld && validNew ){
      int cmp;
      if( isInt ){
        i64 kOld = prollyNodeIntKey(pOld, pIter->iLeafOld);
        i64 kNew = prollyNodeIntKey(pNew, pIter->iLeafNew);
        cmp = (kOld < kNew) ? -1 : (kOld > kNew) ? 1 : 0;
      }else{
        cmp = diffNodeKeyCmp(pOld, pIter->iLeafOld, pNew, pIter->iLeafNew,
                             pIter->flags);
      }

      if( cmp < 0 ){
        return diffIterEmitLeafSide(pCh, pOld, &pIter->iLeafOld,
                                    pIter->oldFlags, 0);
      }else if( cmp > 0 ){
        return diffIterEmitLeafSide(pCh, pNew, &pIter->iLeafNew,
                                    pIter->newFlags, 1);
      }else{
        const u8 *pOV; int nOV;
        const u8 *pNV; int nNV;
        int equal = 0;
        int rc;
        prollyNodeValue(pOld, pIter->iLeafOld, &pOV, &nOV);
        prollyNodeValue(pNew, pIter->iLeafNew, &pNV, &nNV);
        rc = pIter->xEqual
           ? pIter->xEqual(pIter->pCompare, pOV, nOV, pNV, nNV, &equal)
           : prollyValuesEqual(pOV, nOV, pNV, nNV, &equal);
        if( rc != SQLITE_OK ){
          pIter->rc = rc;
          return rc;
        }
        if( equal ){
          pIter->iLeafOld++;
          pIter->iLeafNew++;
          continue;
        }else{
          const u8 *pKey; int nKey;
          pCh->type = PROLLY_DIFF_MODIFY;
          prollyNodeKey(pNew, pIter->iLeafNew, &pKey, &nKey);
          pCh->pKey = nKey > 0 ? pKey : 0;
          pCh->nKey = nKey;
          pCh->keyIsIntKey = (pIter->newFlags & PROLLY_NODE_INTKEY) != 0;
          pCh->intKey = pCh->keyIsIntKey
                      ? prollyNodeIntKey(pNew, pIter->iLeafNew) : 0;
          pCh->pOldVal = nOV > 0 ? pOV : 0;
          pCh->nOldVal = nOV;
          pCh->pNewVal = nNV > 0 ? pNV : 0;
          pCh->nNewVal = nNV;
          pIter->iLeafOld++;
          pIter->iLeafNew++;
          return SQLITE_ROW;
        }
      }
    }else if( validOld ){
      return diffIterEmitLeafSide(pCh, pOld, &pIter->iLeafOld,
                                  pIter->oldFlags, 0);
    }else{
      return diffIterEmitLeafSide(pCh, pNew, &pIter->iLeafNew,
                                  pIter->newFlags, 1);
    }
  }
}

int prollyDiffIterStep(ProllyDiffIter *pIter, ProllyDiffChange **ppChange){
  ProllyCursor *pOld;
  ProllyCursor *pNew;
  ProllyDiffChange *pCh;
  int validOld, validNew;

  *ppChange = 0;

  if( pIter->eof ) return SQLITE_DONE;
  if( pIter->rc!=SQLITE_OK ) return pIter->rc;

  diffIterResetCopies(pIter);

  pCh = &pIter->current;

  for(;;){
    if( pIter->leavesActive ){
      int lrc = diffIterStepLeaves(pIter, pCh);
      if( lrc==SQLITE_ROW ) break;
      if( lrc==SQLITE_OK ) continue;
      return lrc;
    }
    if( !pIter->cursorsActive ){
      if( pIter->nFrames==0 ){
        pIter->eof = 1;
        return SQLITE_DONE;
      }
      pIter->rc = diffIterAdvanceFrame(pIter);
      if( pIter->rc!=SQLITE_OK ) return pIter->rc;
      continue;
    }

    pOld = pIter->pCurOld;
    pNew = pIter->pCurNew;
    validOld = prollyCursorIsValid(pOld);
    validNew = prollyCursorIsValid(pNew);
    if( pIter->pointOnly ){
      if( validOld && prollyCursorIntKey(pOld)!=pIter->pointKey ) validOld = 0;
      if( validNew && prollyCursorIntKey(pNew)!=pIter->pointKey ) validNew = 0;
    }

    if( !validOld && !validNew ){
      diffIterCloseCursors(pIter);
      continue;
    }

    memset(pCh, 0, sizeof(*pCh));

    if( validOld && validNew && !pIter->shapeMismatch ){
      int cmp;
      diffCompareKeys(pOld, pNew, pIter->flags, &cmp);

      if( cmp < 0 ){
        if( diffIterEmitSingleSide(pIter, pCh, 0)!=SQLITE_OK ) return pIter->rc;
        break;
      }else if( cmp > 0 ){
        if( diffIterEmitSingleSide(pIter, pCh, 1)!=SQLITE_OK ) return pIter->rc;
        break;
      }else{
        int equal = 0;
        pIter->rc = diffValuesEqual(pIter, &equal);
        if( pIter->rc!=SQLITE_OK ) return pIter->rc;
        if( equal ){
          pIter->rc = prollyCursorNext(pOld);
          if( pIter->rc==SQLITE_OK ) pIter->rc = prollyCursorNext(pNew);
          if( pIter->rc!=SQLITE_OK ) return pIter->rc;
          continue;
        }else{
          const u8 *pOV; int nOV;
          const u8 *pNV; int nNV;
          pCh->type = PROLLY_DIFF_MODIFY;
          pIter->rc = diffIterCopyKey(pIter, pCh, pNew, pIter->newFlags);
          if( pIter->rc!=SQLITE_OK ) return pIter->rc;
          pIter->rc = prollyCursorValueFull(pOld, &pOV, &nOV);
          if( pIter->rc!=SQLITE_OK ) return pIter->rc;
          pIter->rc = prollyCursorValueFull(pNew, &pNV, &nNV);
          if( pIter->rc!=SQLITE_OK ) return pIter->rc;
          if( diffSetChangeVal(pIter, &pIter->pOldValCopy, &pIter->nOldValCopy,
                               &pIter->nOldValCap,
                               &pCh->pOldVal, &pCh->nOldVal, pOV, nOV) ) return SQLITE_NOMEM;
          if( diffSetChangeVal(pIter, &pIter->pNewValCopy, &pIter->nNewValCopy,
                               &pIter->nNewValCap,
                               &pCh->pNewVal, &pCh->nNewVal, pNV, nNV) ) return SQLITE_NOMEM;
          pIter->rc = prollyCursorNext(pOld);
          if( pIter->rc==SQLITE_OK ) pIter->rc = prollyCursorNext(pNew);
          break;
        }
      }
    }else if( validOld ){
      if( diffIterEmitSingleSide(pIter, pCh, 0)!=SQLITE_OK ) return pIter->rc;
      break;
    }else{
      if( diffIterEmitSingleSide(pIter, pCh, 1)!=SQLITE_OK ) return pIter->rc;
      break;
    }
  }

  if( pIter->rc!=SQLITE_OK ){
    return pIter->rc;
  }

  *ppChange = pCh;
  return SQLITE_ROW;
}

void prollyDiffIterClose(ProllyDiffIter *pIter){
  diffIterCloseLeaves(pIter);
  diffIterCloseCursors(pIter);
  while( pIter->nFrames>0 ){
    diffIterPopFrame(pIter);
  }
  sqlite3_free(pIter->aFrames);
  pIter->aFrames = 0;
  pIter->nFramesAlloc = 0;
  sqlite3_free(pIter->pPrefetchPairs);
  pIter->pPrefetchPairs = 0;
  pIter->pPrefetchHashes = 0;
  diffIterFreeCopies(pIter);
  pIter->eof = 1;
}

#endif
