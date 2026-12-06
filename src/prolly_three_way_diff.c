
#ifdef DOLTLITE_PROLLY

#include "prolly_three_way_diff.h"
#include <string.h>

static void fillKeyFromChange(ThreeWayChange *pOut,
                              const ProllyDiffChange *pCh){
  pOut->pKey = pCh->pKey;
  pOut->nKey = pCh->nKey;
  pOut->intKey = pCh->intKey;
}

static int emitSingleSide(
  const ProllyDiffChange *pCh,
  int bRight,
  ThreeWayDiffCallback xCallback,
  void *pCtx
){
  ThreeWayChange change;
  memset(&change, 0, sizeof(change));
  fillKeyFromChange(&change, pCh);
  change.mPresent = (pCh->type!=PROLLY_DIFF_ADD ? THREE_WAY_HAS_BASE : 0)
                  | (pCh->type!=PROLLY_DIFF_DELETE
                     ? (bRight ? THREE_WAY_HAS_THEIRS : THREE_WAY_HAS_OURS) : 0);

  if( pCh->type!=PROLLY_DIFF_ADD ){
    change.pBaseVal = pCh->pOldVal;
    change.nBaseVal = pCh->nOldVal;
  }
  if( pCh->type!=PROLLY_DIFF_DELETE ){
    if( bRight ){
      change.pTheirVal = pCh->pNewVal;
      change.nTheirVal = pCh->nNewVal;
    }else{
      change.pOurVal = pCh->pNewVal;
      change.nOurVal = pCh->nNewVal;
    }
  }
  switch( pCh->type ){
    case PROLLY_DIFF_ADD:
      change.type = bRight ? THREE_WAY_RIGHT_ADD : THREE_WAY_LEFT_ADD;
      break;
    case PROLLY_DIFF_DELETE:
      change.type = bRight ? THREE_WAY_RIGHT_DELETE : THREE_WAY_LEFT_DELETE;
      break;
    case PROLLY_DIFF_MODIFY:
      change.type = bRight ? THREE_WAY_RIGHT_MODIFY : THREE_WAY_LEFT_MODIFY;
      break;
  }
  return xCallback(pCtx, &change);
}

static int emitBothSides(
  const ProllyDiffChange *pLeft,
  const ProllyDiffChange *pRight,
  ThreeWayDiffCallback xCallback,
  void *pCtx
){
  ThreeWayChange change;
  memset(&change, 0, sizeof(change));
  fillKeyFromChange(&change, pLeft);
  change.mPresent = (pLeft->type!=PROLLY_DIFF_ADD ? THREE_WAY_HAS_BASE : 0)
                  | (pLeft->type!=PROLLY_DIFF_DELETE ? THREE_WAY_HAS_OURS : 0)
                  | (pRight->type!=PROLLY_DIFF_DELETE ? THREE_WAY_HAS_THEIRS : 0);

  if( pLeft->type==PROLLY_DIFF_ADD && pRight->type==PROLLY_DIFF_ADD ){
    int equal = 0;
    int rc = prollyValuesEqual(pLeft->pNewVal, pLeft->nNewVal,
                               pRight->pNewVal, pRight->nNewVal, &equal);
    if( rc!=SQLITE_OK ) return rc;
    change.type = equal ? THREE_WAY_CONVERGENT : THREE_WAY_CONFLICT_MM;
    change.pOurVal = pLeft->pNewVal;
    change.nOurVal = pLeft->nNewVal;
    change.pTheirVal = pRight->pNewVal;
    change.nTheirVal = pRight->nNewVal;
    return xCallback(pCtx, &change);
  }

  if( pLeft->type==PROLLY_DIFF_DELETE && pRight->type==PROLLY_DIFF_DELETE ){
    change.type = THREE_WAY_CONVERGENT;
    change.pBaseVal = pLeft->pOldVal;
    change.nBaseVal = pLeft->nOldVal;
    return xCallback(pCtx, &change);
  }

  if( pLeft->type==PROLLY_DIFF_MODIFY && pRight->type==PROLLY_DIFF_MODIFY ){
    int equal = 0;
    int rc = prollyValuesEqual(pLeft->pNewVal, pLeft->nNewVal,
                               pRight->pNewVal, pRight->nNewVal, &equal);
    if( rc!=SQLITE_OK ) return rc;
    change.pBaseVal = pLeft->pOldVal;
    change.nBaseVal = pLeft->nOldVal;
    change.pOurVal = pLeft->pNewVal;
    change.nOurVal = pLeft->nNewVal;
    change.pTheirVal = pRight->pNewVal;
    change.nTheirVal = pRight->nNewVal;
    change.type = equal ? THREE_WAY_CONVERGENT : THREE_WAY_CONFLICT_MM;
    return xCallback(pCtx, &change);
  }

  if( (pLeft->type==PROLLY_DIFF_DELETE && pRight->type==PROLLY_DIFF_MODIFY)
   || (pLeft->type==PROLLY_DIFF_MODIFY && pRight->type==PROLLY_DIFF_DELETE) ){
    change.type = THREE_WAY_CONFLICT_DM;
    change.pBaseVal = pLeft->pOldVal;
    change.nBaseVal = pLeft->nOldVal;
    if( pLeft->type==PROLLY_DIFF_MODIFY ){
      change.pOurVal = pLeft->pNewVal;
      change.nOurVal = pLeft->nNewVal;
    }else{
      change.pTheirVal = pRight->pNewVal;
      change.nTheirVal = pRight->nNewVal;
    }
    return xCallback(pCtx, &change);
  }

  change.type = THREE_WAY_CONFLICT_MM;
  change.pBaseVal = pLeft->pOldVal;
  change.nBaseVal = pLeft->nOldVal;
  change.pOurVal = pLeft->pNewVal;
  change.nOurVal = pLeft->nNewVal;
  change.pTheirVal = pRight->pNewVal;
  change.nTheirVal = pRight->nNewVal;
  return xCallback(pCtx, &change);
}

int prollyThreeWayDiff(
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pAncestorRoot,
  const ProllyHash *pOursRoot,
  const ProllyHash *pTheirsRoot,
  u8 ancFlags,
  u8 oursFlags,
  u8 theirsFlags,
  ThreeWayDiffCallback xCallback,
  void *pCtx
){
  ProllyDiffIter iterL;
  ProllyDiffIter iterR;
  ProllyDiffChange *pL = 0;
  ProllyDiffChange *pR = 0;
  int rcL, rcR;
  int rc = SQLITE_OK;
  int skipPair;

  memset(&iterL, 0, sizeof(iterL));
  memset(&iterR, 0, sizeof(iterR));

  rcL = prollyDiffIterOpen(&iterL, pStore, pCache,
                           pAncestorRoot, pOursRoot, ancFlags, oursFlags);
  if( rcL!=SQLITE_OK ){
    rc = rcL;
    goto cleanup;
  }
  rcR = prollyDiffIterOpen(&iterR, pStore, pCache,
                           pAncestorRoot, pTheirsRoot, ancFlags, theirsFlags);
  if( rcR!=SQLITE_OK ){
    rc = rcR;
    goto cleanup;
  }

  skipPair = ((oursFlags ^ theirsFlags) & PROLLY_NODE_INTKEY)!=0;

  rcL = prollyDiffIterStep(&iterL, &pL);
  rcR = prollyDiffIterStep(&iterR, &pR);

  while( rcL==SQLITE_ROW && rcR==SQLITE_ROW ){
    int cmp;
    if( skipPair ){
      rc = emitSingleSide(pL, 0, xCallback, pCtx);
      if( rc!=SQLITE_OK ) goto cleanup;
      rcL = prollyDiffIterStep(&iterL, &pL);
      continue;
    }
    cmp = prollyKeyCmp(pL->pKey, pL->nKey, pR->pKey, pR->nKey);
    if( cmp < 0 ){
      rc = emitSingleSide(pL, 0, xCallback, pCtx);
      if( rc!=SQLITE_OK ) goto cleanup;
      rcL = prollyDiffIterStep(&iterL, &pL);
    }else if( cmp > 0 ){
      rc = emitSingleSide(pR, 1, xCallback, pCtx);
      if( rc!=SQLITE_OK ) goto cleanup;
      rcR = prollyDiffIterStep(&iterR, &pR);
    }else{
      rc = emitBothSides(pL, pR, xCallback, pCtx);
      if( rc!=SQLITE_OK ) goto cleanup;
      rcL = prollyDiffIterStep(&iterL, &pL);
      rcR = prollyDiffIterStep(&iterR, &pR);
    }
  }

  while( rcL==SQLITE_ROW ){
    rc = emitSingleSide(pL, 0, xCallback, pCtx);
    if( rc!=SQLITE_OK ) goto cleanup;
    rcL = prollyDiffIterStep(&iterL, &pL);
  }
  while( rcR==SQLITE_ROW ){
    rc = emitSingleSide(pR, 1, xCallback, pCtx);
    if( rc!=SQLITE_OK ) goto cleanup;
    rcR = prollyDiffIterStep(&iterR, &pR);
  }

  if( rcL!=SQLITE_DONE ) rc = rcL;
  if( rc==SQLITE_OK && rcR!=SQLITE_DONE ) rc = rcR;

cleanup:
  prollyDiffIterClose(&iterL);
  prollyDiffIterClose(&iterR);
  return rc;
}

#endif
