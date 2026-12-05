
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

int prollyFetchNode(ChunkStore *pStore, const ProllyHash *pHash,
                    ProllyNode *pNode, u8 **ppData){
  u8 *pData = 0;
  int nData = 0;
  int rc;

  rc = chunkStoreGet(pStore, pHash, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyNodeParse(pNode, pData, nData);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pData);
    return rc;
  }
  *ppData = pData;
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
    pIter->pKeyCopy = sqlite3_malloc(nKey);
    if( !pIter->pKeyCopy ) return SQLITE_NOMEM;
    memcpy(pIter->pKeyCopy, pKey, nKey);
    pIter->nKeyCopy = nKey;
  }
  pChange->pKey = pIter->pKeyCopy;
  pChange->nKey = pIter->nKeyCopy;
  pChange->keyIsIntKey = (flags & PROLLY_NODE_INTKEY)!=0;
  pChange->intKey = pChange->keyIsIntKey ? prollyCursorIntKey(pCur) : 0;
  return SQLITE_OK;
}

static int diffRecordsEqualFieldwise(
  const u8 *pA, int nA,
  const u8 *pB, int nB,
  ProllyFieldAbsentIsNull xAbsentIsNull,
  void *pAbsentCtx,
  int *pEqual,
  int *pnFieldA,
  int *pnFieldB
){
  DoltliteRecordInfo aInfo = {0};
  DoltliteRecordInfo bInfo = {0};
  int nField;
  int i;
  int rc;

  doltliteRecordInfoInit(&aInfo);
  doltliteRecordInfoInit(&bInfo);
  *pEqual = 0;
  if( pnFieldA ) *pnFieldA = 0;
  if( pnFieldB ) *pnFieldB = 0;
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
                                 xAbsentIsNull, pAbsentCtx,
                                 &equal, &nFieldOld, &nFieldNew);
  if( rc!=SQLITE_OK ) return rc;
  if( !equal ) return SQLITE_OK;
  if( nFieldOld<=nFieldNew
   || (nSchemaField>0 && nFieldOld<=nSchemaField) ){
    *pOk = 1;
  }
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
      rc = diffRecordsEqualFieldwise(pA, nA, pB, nB, 0, 0, pEqual, 0, 0);
      if( rc!=SQLITE_OK ) return rc;
      if( *pEqual ) return SQLITE_OK;
      return SQLITE_CORRUPT;
    }
  }
  return diffRecordsEqualFieldwise(pA, nA, pB, nB, 0, 0, pEqual, 0, 0);
}

static int diffValuesEqual(ProllyDiffIter *pIter, int *pEqual){
  const u8 *pOldVal; int nOldVal;
  const u8 *pNewVal; int nNewVal;
  int rc;
  prollyCursorValue(pIter->pCurOld, &pOldVal, &nOldVal);
  prollyCursorValue(pIter->pCurNew, &pNewVal, &nNewVal);
  if( prollyValueIsOverflow(pOldVal, nOldVal)
   || prollyValueIsOverflow(pNewVal, nNewVal) ){
    /* A reference is a function of the value, so equal ones need no fetch. */
    if( nOldVal==nNewVal && memcmp(pOldVal, pNewVal, nOldVal)==0 ){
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

static void diffIterFreeCopies(ProllyDiffIter *pIter){
  sqlite3_free(pIter->pKeyCopy);
  pIter->pKeyCopy = 0;
  pIter->nKeyCopy = 0;
  sqlite3_free(pIter->pOldValCopy);
  pIter->pOldValCopy = 0;
  pIter->nOldValCopy = 0;
  sqlite3_free(pIter->pNewValCopy);
  pIter->pNewValCopy = 0;
  pIter->nNewValCopy = 0;
}

/* Copy into the iterator-owned buffer; nSrc==0 is null. */
static int diffSetChangeVal(
  ProllyDiffIter *pIter,
  u8 **ppCopy, int *pnCopy,
  const u8 **ppOut, int *pnOut,
  const u8 *pSrc, int nSrc
){
  if( nSrc > 0 ){
    *ppCopy = sqlite3_malloc(nSrc);
    if( !*ppCopy ){ pIter->rc = SQLITE_NOMEM; return SQLITE_NOMEM; }
    memcpy(*ppCopy, pSrc, nSrc);
    *pnCopy = nSrc;
  }
  *ppOut = *ppCopy;
  *pnOut = *pnCopy;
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

static void diffIterPopFrame(ProllyDiffIter *pIter){
  DiffIterFrame *pF;
  if( pIter->nFrames<=0 ) return;
  pF = &pIter->aFrames[--pIter->nFrames];
  sqlite3_free(pF->pOldData);
  sqlite3_free(pF->pNewData);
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

static int diffIterFetchNodePair(
  ProllyDiffIter *pIter,
  const ProllyHash *pOldHash,
  const ProllyHash *pNewHash,
  int expectedLevel,
  ProllyNode *pOldNode, u8 **ppOldData,
  ProllyNode *pNewNode, u8 **ppNewData
){
  int rc;
  *ppOldData = 0;
  *ppNewData = 0;
  rc = prollyFetchNode(pIter->pStore, pOldHash, pOldNode, ppOldData);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyFetchNode(pIter->pStore, pNewHash, pNewNode, ppNewData);
  if( rc!=SQLITE_OK ){
    sqlite3_free(*ppOldData);
    *ppOldData = 0;
    return rc;
  }
  if( (int)pOldNode->level>=PROLLY_CURSOR_MAX_DEPTH
   || (int)pNewNode->level>=PROLLY_CURSOR_MAX_DEPTH
   || !diffNodeFlagsMatch(pOldNode, pIter->oldFlags)
   || !diffNodeFlagsMatch(pNewNode, pIter->newFlags)
   || (expectedLevel>=0
    && ((int)pOldNode->level!=expectedLevel
     || (int)pNewNode->level!=expectedLevel)) ){
    sqlite3_free(*ppOldData);
    sqlite3_free(*ppNewData);
    *ppOldData = 0;
    *ppNewData = 0;
    return SQLITE_CORRUPT;
  }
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
      ProllyNode oldNode, newNode;
      u8 *pOldData = 0;
      u8 *pNewData = 0;
      int i = 0;
      int j = 0;

      rc = diffIterFetchNodePair(pIter, &aPair[k].oldHash, &aPair[k].newHash,
                                 expectedLevel,
                                 &oldNode, &pOldData, &newNode, &pNewData);
      if( rc!=SQLITE_OK ) return rc;
      if( oldNode.level>0 && newNode.level>0
       && oldNode.level==newNode.level ){
        nextExpectedLevel = (int)oldNode.level - 1;
        diffIterCollectAlignedPairs(pIter, &oldNode, &newNode,
                                    &i, &j, aPair, &nPair);
      }
      sqlite3_free(pOldData);
      sqlite3_free(pNewData);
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

  diffIterCollectAlignedPairs(pIter, &pF->oldNode, &pF->newNode,
                              &i, &j, aPair, &nPair);

  pF->iPrefetched = i;
  pF->jPrefetched = j;
  return diffIterPrefetchPairs(pIter, aPair, nPair, (int)pF->oldNode.level - 1);
}

/* Expand one differing subtree pair: identical hashes vanish, same-level
** internal pairs suspend as a frame, everything else (leaves, mixed
** levels, one empty side) becomes a cursor range. */
static int diffIterDescendPair(
  ProllyDiffIter *pIter,
  const ProllyHash *pOldHash,
  const ProllyHash *pNewHash,
  int expectedLevel
){
  ProllyNode oldNode, newNode;
  u8 *pOldData = 0, *pNewData = 0;
  int rc;

  if( prollyHashCompare(pOldHash, pNewHash)==0 ) return SQLITE_OK;
  if( prollyHashIsEmpty(pOldHash) && prollyHashIsEmpty(pNewHash) ){
    return SQLITE_OK;
  }
  if( prollyHashIsEmpty(pOldHash) || prollyHashIsEmpty(pNewHash) ){
    return diffIterActivateRange(pIter, pOldHash, pNewHash, 0, 0, expectedLevel);
  }

  rc = diffIterFetchNodePair(pIter, pOldHash, pNewHash, expectedLevel,
                             &oldNode, &pOldData, &newNode, &pNewData);
  if( rc!=SQLITE_OK ) return rc;

  if( oldNode.level>0 && newNode.level>0 && oldNode.level==newNode.level ){
    DiffIterFrame *pF;
    if( pIter->nFrames>=PROLLY_CURSOR_MAX_DEPTH ){
      sqlite3_free(pOldData);
      sqlite3_free(pNewData);
      return SQLITE_CORRUPT;
    }
    if( pIter->nFrames+1 > pIter->nFramesAlloc ){
      int nNew = pIter->nFramesAlloc ? pIter->nFramesAlloc*2 : 8;
      DiffIterFrame *aNew = sqlite3_realloc(pIter->aFrames,
          nNew * (int)sizeof(DiffIterFrame));
      if( !aNew ){
        sqlite3_free(pOldData);
        sqlite3_free(pNewData);
        return SQLITE_NOMEM;
      }
      pIter->aFrames = aNew;
      pIter->nFramesAlloc = nNew;
    }
    pF = &pIter->aFrames[pIter->nFrames++];
    memset(pF, 0, sizeof(*pF));
    pF->oldHash = *pOldHash;
    pF->newHash = *pNewHash;
    pF->oldNode = oldNode;
    pF->newNode = newNode;
    pF->pOldData = pOldData;
    pF->pNewData = pNewData;
    return SQLITE_OK;
  }

  sqlite3_free(pOldData);
  sqlite3_free(pNewData);
  return diffIterActivateRange(pIter, pOldHash, pNewHash, 0, 0, expectedLevel);
}

/* Resume the top frame's child walk until it activates a cursor range,
** pushes a deeper frame, or exhausts (pop). */
static int diffIterAdvanceFrame(ProllyDiffIter *pIter){
  DiffIterFrame *pF = &pIter->aFrames[pIter->nFrames-1];
  int rc = SQLITE_OK;

  while( pF->i < (int)pF->oldNode.nItems
      && pF->j < (int)pF->newNode.nItems ){
    ProllyHash oldChild, newChild;
    int cmp;
    prollyNodeChildHash(&pF->oldNode, pF->i, &oldChild);
    prollyNodeChildHash(&pF->newNode, pF->j, &newChild);

    if( prollyHashCompare(&oldChild, &newChild)==0 ){
      pF->i++;
      pF->j++;
      continue;
    }

    cmp = diffNodeKeyCmp(&pF->oldNode, pF->i, &pF->newNode, pF->j,
                         pIter->flags);
    if( cmp==0 ){
      int childLevel = (int)pF->oldNode.level - 1;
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
      const ProllyNode *pSeekNode = iSeek>=0 ? &pF->oldNode : 0;
      ProllyHash oldHash = pF->oldHash;
      ProllyHash newHash = pF->newHash;
      pF->i = (int)pF->oldNode.nItems;
      pF->j = (int)pF->newNode.nItems;
      rc = diffIterActivateRange(pIter, &oldHash, &newHash,
                                 pSeekNode, iSeek, -1);
      return rc;
    }
  }

  if( pF->i < (int)pF->oldNode.nItems ){
    ProllyHash ch;
    ProllyHash empty;
    int childLevel = (int)pF->oldNode.level - 1;
    memset(&empty, 0, sizeof(empty));
    prollyNodeChildHash(&pF->oldNode, pF->i, &ch);
    pF->i++;
    return diffIterActivateRange(pIter, &ch, &empty, 0, 0, childLevel);
  }
  if( pF->j < (int)pF->newNode.nItems ){
    ProllyHash ch;
    ProllyHash empty;
    int childLevel = (int)pF->newNode.level - 1;
    memset(&empty, 0, sizeof(empty));
    prollyNodeChildHash(&pF->newNode, pF->j, &ch);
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

  if( !pIter->cursorsActive && pIter->nFrames==0 ){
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
  const u8 **ppValOut = isAdd ? &pCh->pNewVal : &pCh->pOldVal;
  int *pnValOut = isAdd ? &pCh->nNewVal : &pCh->nOldVal;
  const u8 *pVal;
  int nVal;

  pCh->type = isAdd ? PROLLY_DIFF_ADD : PROLLY_DIFF_DELETE;
  pIter->rc = diffIterCopyKey(pIter, pCh, pCur, flags);
  if( pIter->rc!=SQLITE_OK ) return pIter->rc;
  pIter->rc = prollyCursorValueFull(pCur, &pVal, &nVal);
  if( pIter->rc!=SQLITE_OK ) return pIter->rc;
  if( diffSetChangeVal(pIter, ppCopy, pnCopy, ppValOut, pnValOut,
                       pVal, nVal) ){
    return SQLITE_NOMEM;
  }
  pIter->rc = prollyCursorNext(pCur);
  return pIter->rc;
}

int prollyDiffIterStep(ProllyDiffIter *pIter, ProllyDiffChange **ppChange){
  ProllyCursor *pOld;
  ProllyCursor *pNew;
  ProllyDiffChange *pCh;
  int validOld, validNew;

  *ppChange = 0;

  if( pIter->eof ) return SQLITE_DONE;
  if( pIter->rc!=SQLITE_OK ) return pIter->rc;

  diffIterFreeCopies(pIter);

  pCh = &pIter->current;

  for(;;){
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
                               &pCh->pOldVal, &pCh->nOldVal, pOV, nOV) ) return SQLITE_NOMEM;
          if( diffSetChangeVal(pIter, &pIter->pNewValCopy, &pIter->nNewValCopy,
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
