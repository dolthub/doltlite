
#ifdef DOLTLITE_PROLLY

#include "prolly_three_way_merge.h"
#include "prolly_node.h"
#include "prolly_chunker.h"
#include "prolly_cursor.h"
#include "prolly_diff.h"

#include <string.h>

/* Fast merge could not prove the result; fall back to the full row-wise path. */
#define FM_FALLBACK  SQLITE_DONE
#define FM_KEY_FLAGS (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY)

typedef struct FmCtx {
  ChunkStore *pStore;
  ProllyCache *pCache;
  u8 flags;
} FmCtx;

static int fmEmitChild(
  FmCtx *fm, ProllyChunker *pCh,
  const u8 *pBoundKey, int nBoundKey,
  int parentLevel,
  int depth,
  const ProllyHash *pAnc,
  const ProllyHash *pOurs,
  const ProllyHash *pTheirs
);

static int fmEmitSubtreeRows(
  FmCtx *fm, ProllyChunker *pCh,
  const ProllyHash *pSubtreeRoot,
  int expectedLevel,
  int depth
){
  ProllyCacheEntry *pEntry = 0;
  const ProllyNode *pNode;
  int rc;
  int i;

  if( depth >= PROLLY_CURSOR_MAX_DEPTH ){
    return SQLITE_CORRUPT;
  }

  rc = prollyLoadNode(fm->pStore, fm->pCache, pSubtreeRoot, &pEntry);
  if( rc != SQLITE_OK ) return rc;
  pNode = &pEntry->node;

  if( (int)pNode->level != expectedLevel
   || (pNode->flags & FM_KEY_FLAGS) != (fm->flags & FM_KEY_FLAGS) ){
    prollyCacheRelease(fm->pCache, pEntry);
    return SQLITE_CORRUPT;
  }

  if( pNode->level == 0 ){
    for( i = 0; i < (int)pNode->nItems; i++ ){
      const u8 *pKey, *pVal;
      int nKey, nVal;
      prollyNodeKey(pNode, i, &pKey, &nKey);
      prollyNodeValue(pNode, i, &pVal, &nVal);
      rc = prollyChunkerAddStored(pCh, pKey, nKey, pVal, nVal, 0);
      if( rc != SQLITE_OK ){
        prollyCacheRelease(fm->pCache, pEntry);
        return rc;
      }
    }
  }else{
    for( i = 0; i < (int)pNode->nItems; i++ ){
      ProllyHash childHash;
      prollyNodeChildHash(pNode, i, &childHash);
      rc = fmEmitSubtreeRows(fm, pCh, &childHash, (int)pNode->level - 1, depth + 1);
      if( rc != SQLITE_OK ){
        prollyCacheRelease(fm->pCache, pEntry);
        return rc;
      }
    }
  }
  prollyCacheRelease(fm->pCache, pEntry);
  return SQLITE_OK;
}

static int fmResolveAndEmit(
  ProllyChunker *pCh,
  const u8 *pK, int nK,
  int has_a, const u8 *pAV, int nAV,
  int has_o, const u8 *pOV, int nOV,
  int has_t, const u8 *pTV, int nTV
){
  int rc;
  if( has_a && has_o && has_t ){
    int same_o = 0, same_t = 0, same_ot = 0;
    rc = prollyValuesEqual(pOV, nOV, pAV, nAV, &same_o);
    if( rc != SQLITE_OK ) return rc;
    rc = prollyValuesEqual(pTV, nTV, pAV, nAV, &same_t);
    if( rc != SQLITE_OK ) return rc;
    if( same_o && same_t ){
      return prollyChunkerAddStored(pCh, pK, nK, pAV, nAV, 0);
    }else if( same_o ){
      return prollyChunkerAddStored(pCh, pK, nK, pTV, nTV, 0);
    }else if( same_t ){
      return prollyChunkerAddStored(pCh, pK, nK, pOV, nOV, 0);
    }
    rc = prollyValuesEqual(pOV, nOV, pTV, nTV, &same_ot);
    if( rc != SQLITE_OK ) return rc;
    if( same_ot ){
      return prollyChunkerAddStored(pCh, pK, nK, pOV, nOV, 0);
    }
    return FM_FALLBACK;
  }else if( has_a && has_o && !has_t ){
    int same_o = 0;
    rc = prollyValuesEqual(pOV, nOV, pAV, nAV, &same_o);
    if( rc != SQLITE_OK ) return rc;
    if( same_o ) return SQLITE_OK;
    return FM_FALLBACK;
  }else if( has_a && !has_o && has_t ){
    int same_t = 0;
    rc = prollyValuesEqual(pTV, nTV, pAV, nAV, &same_t);
    if( rc != SQLITE_OK ) return rc;
    if( same_t ) return SQLITE_OK;
    return FM_FALLBACK;
  }else if( has_a && !has_o && !has_t ){
    return SQLITE_OK;
  }else if( !has_a && has_o && has_t ){
    int same_ot = 0;
    rc = prollyValuesEqual(pOV, nOV, pTV, nTV, &same_ot);
    if( rc != SQLITE_OK ) return rc;
    if( same_ot ){
      return prollyChunkerAddStored(pCh, pK, nK, pOV, nOV, 0);
    }
    return FM_FALLBACK;
  }else if( !has_a && has_o && !has_t ){
    return prollyChunkerAddStored(pCh, pK, nK, pOV, nOV, 0);
  }else if( !has_a && !has_o && has_t ){
    return prollyChunkerAddStored(pCh, pK, nK, pTV, nTV, 0);
  }
  return SQLITE_OK;
}

typedef struct FmKey FmKey;
struct FmKey {
  const u8 *p;
  int n;
  i64 i;
  int has;
};

static void fmKeyFromNode(u8 flags, const ProllyNode *pN, int idx, FmKey *pK){
  pK->p = 0; pK->n = 0; pK->i = 0;
  pK->has = idx < (int)pN->nItems;
  if( pK->has ){
    prollyNodeKey(pN, idx, &pK->p, &pK->n);
    if( flags & PROLLY_NODE_INTKEY ) pK->i = prollyNodeIntKey(pN, idx);
  }
}

static void fmKeyFromCursor(u8 flags, ProllyCursor *pC, FmKey *pK){
  pK->p = 0; pK->n = 0; pK->i = 0;
  pK->has = prollyCursorIsValid(pC);
  if( pK->has ){
    prollyCursorKey(pC, &pK->p, &pK->n);
    if( flags & PROLLY_NODE_INTKEY ) pK->i = prollyCursorIntKey(pC);
  }
}

/* Smallest present key into *pMin; .has flags which sides hold it. */
static void fmSelectMinKey(u8 flags, FmKey *pA, FmKey *pO, FmKey *pT, FmKey *pMin){
  FmKey *aSide[3];
  int minSide = -1;
  int eqMask = 0;
  int s;
  aSide[0] = pA; aSide[1] = pO; aSide[2] = pT;
  for( s = 0; s < 3; s++ ){
    if( !aSide[s]->has ) continue;
    if( minSide < 0 ){
      minSide = s;
      eqMask = 1 << s;
    }else{
      int cmp = prollyCompareKeys(flags, aSide[s]->p, aSide[s]->n, aSide[s]->i,
                                  aSide[minSide]->p, aSide[minSide]->n, aSide[minSide]->i);
      if( cmp < 0 ){
        minSide = s;
        eqMask = 1 << s;
      }else if( cmp == 0 ){
        eqMask |= 1 << s;
      }
    }
  }
  *pMin = *aSide[minSide];
  pA->has = (eqMask & 1) != 0;
  pO->has = (eqMask & 2) != 0;
  pT->has = (eqMask & 4) != 0;
}

static int fmMergeLeaves(
  FmCtx *fm, ProllyChunker *pCh,
  const ProllyNode *pAncN,
  const ProllyNode *pOursN,
  const ProllyNode *pTheirsN
){
  int ai = 0, oi = 0, ti = 0;
  int rc = SQLITE_OK;

  while( ai < (int)pAncN->nItems
      || oi < (int)pOursN->nItems
      || ti < (int)pTheirsN->nItems ){
    FmKey ka, ko, kt, kmin;
    const u8 *pAV = 0, *pOV = 0, *pTV = 0;
    int nAV = 0, nOV = 0, nTV = 0;

    fmKeyFromNode(fm->flags, pAncN, ai, &ka);
    fmKeyFromNode(fm->flags, pOursN, oi, &ko);
    fmKeyFromNode(fm->flags, pTheirsN, ti, &kt);
    fmSelectMinKey(fm->flags, &ka, &ko, &kt, &kmin);

    if( ka.has ) prollyNodeValue(pAncN, ai, &pAV, &nAV);
    if( ko.has ) prollyNodeValue(pOursN, oi, &pOV, &nOV);
    if( kt.has ) prollyNodeValue(pTheirsN, ti, &pTV, &nTV);

    rc = fmResolveAndEmit(pCh, kmin.p, kmin.n,
                           ka.has, pAV, nAV,
                           ko.has, pOV, nOV,
                           kt.has, pTV, nTV);
    if( rc != SQLITE_OK ) return rc;

    if( ka.has ) ai++;
    if( ko.has ) oi++;
    if( kt.has ) ti++;
  }

  return SQLITE_OK;
}

static int fmCursorMerge(
  FmCtx *fm, ProllyChunker *pCh,
  ProllyCursor *pAncC, ProllyCursor *pOursC, ProllyCursor *pTheirsC
){
  int rc;

  while( prollyCursorIsValid(pAncC)
      || prollyCursorIsValid(pOursC)
      || prollyCursorIsValid(pTheirsC) ){
    FmKey ka, ko, kt, kmin;
    const u8 *pAV = 0, *pOV = 0, *pTV = 0;
    int nAV = 0, nOV = 0, nTV = 0;

    fmKeyFromCursor(fm->flags, pAncC, &ka);
    fmKeyFromCursor(fm->flags, pOursC, &ko);
    fmKeyFromCursor(fm->flags, pTheirsC, &kt);
    fmSelectMinKey(fm->flags, &ka, &ko, &kt, &kmin);

    if( ka.has ) prollyCursorValue(pAncC, &pAV, &nAV);
    if( ko.has ) prollyCursorValue(pOursC, &pOV, &nOV);
    if( kt.has ) prollyCursorValue(pTheirsC, &pTV, &nTV);

    rc = fmResolveAndEmit(pCh, kmin.p, kmin.n,
                           ka.has, pAV, nAV,
                           ko.has, pOV, nOV,
                           kt.has, pTV, nTV);
    if( rc != SQLITE_OK ) return rc;

    if( ka.has ){ rc = prollyCursorNext(pAncC); if( rc != SQLITE_OK ) return rc; }
    if( ko.has ){ rc = prollyCursorNext(pOursC); if( rc != SQLITE_OK ) return rc; }
    if( kt.has ){ rc = prollyCursorNext(pTheirsC); if( rc != SQLITE_OK ) return rc; }
  }

  return SQLITE_OK;
}

static int fmSeekCursorAfter(
  FmCtx *fm,
  ProllyCursor *pCur,
  const u8 *pSeekKey, int nSeekKey, i64 iSeekKey
){
  int res = 0;
  int rc;
  if( pSeekKey == 0 ){
    return prollyCursorFirst(pCur, &res);
  }
  rc = (fm->flags & PROLLY_NODE_INTKEY)
       ? prollyCursorSeekInt(pCur, iSeekKey, &res)
       : prollyCursorSeekBlob(pCur, pSeekKey, nSeekKey, &res);
  if( rc == SQLITE_OK && res <= 0 && prollyCursorIsValid(pCur) ){
    rc = prollyCursorNext(pCur);
  }
  return rc;
}

static int fmCursorRecover(
  FmCtx *fm, ProllyChunker *pCh,
  const ProllyHash *pAncH,
  const ProllyHash *pOursH,
  const ProllyHash *pTheirsH,
  const u8 *pSeekKey, int nSeekKey, i64 iSeekKey
){
  ProllyCursor aCur[3];
  const ProllyHash *aHash[3];
  int i, rc = SQLITE_OK;

  aHash[0] = pAncH;
  aHash[1] = pOursH;
  aHash[2] = pTheirsH;
  for(i = 0; i < 3; i++){
    prollyCursorInit(&aCur[i], fm->pStore, fm->pCache, aHash[i], fm->flags);
  }
  for(i = 0; i < 3 && rc == SQLITE_OK; i++){
    rc = fmSeekCursorAfter(fm, &aCur[i], pSeekKey, nSeekKey, iSeekKey);
  }
  if( rc == SQLITE_OK ){
    rc = fmCursorMerge(fm, pCh, &aCur[0], &aCur[1], &aCur[2]);
  }
  for(i = 0; i < 3; i++){
    prollyCursorClose(&aCur[i]);
  }
  return rc;
}

static int fmWalkInterior(
  FmCtx *fm, ProllyChunker *pCh,
  ProllyNode *pAncN, ProllyNode *pOursN, ProllyNode *pTheirsN,
  const ProllyHash *pAncH, const ProllyHash *pOursH, const ProllyHash *pTheirsH,
  int depth
){
  int i;
  int parentLevel = pAncN->level;

  if( pOursN->nItems != pAncN->nItems
   || pTheirsN->nItems != pAncN->nItems ){
    return fmCursorRecover(fm, pCh, pAncH, pOursH, pTheirsH, 0, 0, 0);
  }

  for( i = 0; i < (int)pAncN->nItems; i++ ){
    const u8 *pAK; int nAK;
    const u8 *pOK; int nOK;
    const u8 *pTK; int nTK;
    ProllyHash hAnc, hOurs, hTheirs;
    int rc;

    prollyNodeKey(pAncN, i, &pAK, &nAK);
    prollyNodeKey(pOursN, i, &pOK, &nOK);
    prollyNodeKey(pTheirsN, i, &pTK, &nTK);

    if( prollyKeyCmp(pAK, nAK, pOK, nOK) != 0
     || prollyKeyCmp(pAK, nAK, pTK, nTK) != 0 ){
      const u8 *pSeek = 0;
      int nSeek = 0;
      i64 iSeek = 0;
      if( i > 0 ){
        prollyNodeKey(pAncN, i-1, &pSeek, &nSeek);
        if( fm->flags & PROLLY_NODE_INTKEY ){
          iSeek = prollyNodeIntKey(pAncN, i-1);
        }
      }
      return fmCursorRecover(fm, pCh, pAncH, pOursH, pTheirsH,
                              pSeek, nSeek, iSeek);
    }

    prollyNodeChildHash(pAncN, i, &hAnc);
    prollyNodeChildHash(pOursN, i, &hOurs);
    prollyNodeChildHash(pTheirsN, i, &hTheirs);

    rc = fmEmitChild(fm, pCh, pAK, nAK, parentLevel, depth + 1,
                     &hAnc, &hOurs, &hTheirs);
    if( rc != SQLITE_OK ) return rc;
  }

  return SQLITE_OK;
}

static int fmEmitChild(
  FmCtx *fm, ProllyChunker *pCh,
  const u8 *pBoundKey, int nBoundKey,
  int parentLevel,
  int depth,
  const ProllyHash *pAnc,
  const ProllyHash *pOurs,
  const ProllyHash *pTheirs
){
  const ProllyHash *pSplice = 0;
  ProllyCacheEntry *pAncEntry = 0, *pOursEntry = 0, *pTheirsEntry = 0;
  ProllyNode *pAncNode, *pOursNode, *pTheirsNode;
  int rc;

  if( depth >= PROLLY_CURSOR_MAX_DEPTH ){
    return SQLITE_CORRUPT;
  }

  if( prollyHashCompare(pOurs, pTheirs) == 0 )      pSplice = pOurs;
  else if( prollyHashCompare(pOurs, pAnc) == 0 )    pSplice = pTheirs;
  else if( prollyHashCompare(pTheirs, pAnc) == 0 )  pSplice = pOurs;

  if( pSplice ){
    /* Share structure only when the chunker is aligned at this parent level. */
    if( prollyChunkerLevelsBelowEmpty(pCh, parentLevel) ){
      ProllyCacheEntry *pEntry = 0;
      u64 spliceCount = 0;
      rc = prollyLoadNode(fm->pStore, fm->pCache, pSplice, &pEntry);
      if( rc != SQLITE_OK ) return rc;
      if( (int)pEntry->node.level != parentLevel - 1
       || (pEntry->node.flags & FM_KEY_FLAGS) != (fm->flags & FM_KEY_FLAGS) ){
        prollyCacheRelease(fm->pCache, pEntry);
        return SQLITE_CORRUPT;
      }
      prollyCacheRelease(fm->pCache, pEntry);
      rc = prollySubtreeCount(fm->pStore, fm->pCache, pSplice, &spliceCount);
      if( rc != SQLITE_OK ) return rc;
      return prollyChunkerAddAtLevelWithCount(pCh, parentLevel,
                                              pBoundKey, nBoundKey,
                                              pSplice->data, PROLLY_HASH_SIZE,
                                              spliceCount);
    }
    return fmEmitSubtreeRows(fm, pCh, pSplice, parentLevel - 1, depth);
  }

  rc = prollyLoadNode(fm->pStore, fm->pCache, pAnc, &pAncEntry);
  if( rc != SQLITE_OK ) goto done;
  rc = prollyLoadNode(fm->pStore, fm->pCache, pOurs, &pOursEntry);
  if( rc != SQLITE_OK ) goto done;
  rc = prollyLoadNode(fm->pStore, fm->pCache, pTheirs, &pTheirsEntry);
  if( rc != SQLITE_OK ) goto done;

  pAncNode = &pAncEntry->node;
  pOursNode = &pOursEntry->node;
  pTheirsNode = &pTheirsEntry->node;

  if( (int)pAncNode->level != parentLevel - 1
   || (int)pOursNode->level != parentLevel - 1
   || (int)pTheirsNode->level != parentLevel - 1
   || (pAncNode->flags & FM_KEY_FLAGS) != (fm->flags & FM_KEY_FLAGS)
   || (pOursNode->flags & FM_KEY_FLAGS) != (fm->flags & FM_KEY_FLAGS)
   || (pTheirsNode->flags & FM_KEY_FLAGS) != (fm->flags & FM_KEY_FLAGS) ){
    rc = SQLITE_CORRUPT;
    goto done;
  }

  if( pAncNode->level == 0 ){
    rc = fmMergeLeaves(fm, pCh, pAncNode, pOursNode, pTheirsNode);
  }else{
    rc = fmWalkInterior(fm, pCh, pAncNode, pOursNode, pTheirsNode,
                         pAnc, pOurs, pTheirs, depth);
  }

done:
  if( pAncEntry ) prollyCacheRelease(fm->pCache, pAncEntry);
  if( pOursEntry ) prollyCacheRelease(fm->pCache, pOursEntry);
  if( pTheirsEntry ) prollyCacheRelease(fm->pCache, pTheirsEntry);
  return rc;
}

int prollyThreeWayMergeFast(
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pAncRoot,
  const ProllyHash *pOursRoot,
  const ProllyHash *pTheirsRoot,
  u8 flags,
  ProllyHash *pMergedRoot,
  int *pHandled
){
  FmCtx fm;
  ProllyChunker chunker;
  ProllyCacheEntry *pAncEntry = 0, *pOursEntry = 0, *pTheirsEntry = 0;
  ProllyNode *pAncNode, *pOursNode, *pTheirsNode;
  int chunkerInit = 0;
  int rc = SQLITE_OK;

  *pHandled = 0;

  if( prollyHashCompare(pOursRoot, pTheirsRoot) == 0 ){
    memcpy(pMergedRoot, pOursRoot, sizeof(ProllyHash));
    *pHandled = 1;
    return SQLITE_OK;
  }
  if( prollyHashCompare(pOursRoot, pAncRoot) == 0 ){
    memcpy(pMergedRoot, pTheirsRoot, sizeof(ProllyHash));
    *pHandled = 1;
    return SQLITE_OK;
  }
  if( prollyHashCompare(pTheirsRoot, pAncRoot) == 0 ){
    memcpy(pMergedRoot, pOursRoot, sizeof(ProllyHash));
    *pHandled = 1;
    return SQLITE_OK;
  }

  if( prollyHashIsEmpty(pAncRoot)
   || prollyHashIsEmpty(pOursRoot)
   || prollyHashIsEmpty(pTheirsRoot) ){
    return SQLITE_OK;
  }

  rc = prollyLoadNode(pStore, pCache, pAncRoot, &pAncEntry);
  if( rc != SQLITE_OK ) goto done;
  rc = prollyLoadNode(pStore, pCache, pOursRoot, &pOursEntry);
  if( rc != SQLITE_OK ) goto done;
  rc = prollyLoadNode(pStore, pCache, pTheirsRoot, &pTheirsEntry);
  if( rc != SQLITE_OK ) goto done;

  pAncNode = &pAncEntry->node;
  pOursNode = &pOursEntry->node;
  pTheirsNode = &pTheirsEntry->node;

  if( (int)pAncNode->level >= PROLLY_CURSOR_MAX_DEPTH
   || (int)pOursNode->level >= PROLLY_CURSOR_MAX_DEPTH
   || (int)pTheirsNode->level >= PROLLY_CURSOR_MAX_DEPTH ){
    rc = SQLITE_CORRUPT;
    goto done;
  }
  if( pOursNode->level != pAncNode->level || pTheirsNode->level != pAncNode->level ){
    goto done;
  }
  if( ((pOursNode->flags ^ pAncNode->flags) & PROLLY_NODE_INTKEY)!=0
   || ((pTheirsNode->flags ^ pAncNode->flags) & PROLLY_NODE_INTKEY)!=0
   || ((pOursNode->flags ^ flags) & PROLLY_NODE_INTKEY)!=0 ){
    goto done;
  }

  fm.pStore = pStore;
  fm.pCache = pCache;
  fm.flags = flags;

  rc = prollyChunkerInit(&chunker, pStore, flags);
  if( rc != SQLITE_OK ) goto done;
  chunkerInit = 1;

  if( pAncNode->level == 0 ){
    rc = fmMergeLeaves(&fm, &chunker, pAncNode, pOursNode, pTheirsNode);
  }else{
    rc = fmWalkInterior(&fm, &chunker, pAncNode, pOursNode, pTheirsNode,
                        pAncRoot, pOursRoot, pTheirsRoot, 0);
  }

  if( rc == SQLITE_OK ){
    rc = prollyChunkerFinish(&chunker);
    if( rc == SQLITE_OK ){
      prollyChunkerGetRoot(&chunker, pMergedRoot);
      *pHandled = 1;
    }
  }else if( rc == FM_FALLBACK ){
    rc = SQLITE_OK;
  }

done:
  if( chunkerInit ) prollyChunkerFree(&chunker);
  if( pAncEntry ) prollyCacheRelease(pCache, pAncEntry);
  if( pOursEntry ) prollyCacheRelease(pCache, pOursEntry);
  if( pTheirsEntry ) prollyCacheRelease(pCache, pTheirsEntry);
  return rc;
}

#endif
