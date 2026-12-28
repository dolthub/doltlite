#ifdef DOLTLITE_PROLLY

#include "doltlite_closure.h"
#include "doltlite_internal.h"
#include "prolly_cursor.h"
#include "prolly_diff.h"
#include "prolly_mutate.h"
#include "prolly_mutmap.h"
#include <string.h>

#define CLOSURE_KEY_SIZE (8 + PROLLY_HASH_SIZE)

/* Keys only. The parent links already keep every ancestor alive, so the
** tree names no chunks and its leaves are never read to find any. */
#define CLOSURE_FLAGS PROLLY_NODE_BLOBKEY
#define CLOSURE_CACHE_BYTES (1024*1024)

static void closureKey(i64 height, const ProllyHash *pHash, u8 *aKey){
  u64 h = (u64)height;
  int i;
  for(i=0; i<8; i++) aKey[i] = (u8)(h >> (56 - 8*i));
  memcpy(aKey+8, pHash->data, PROLLY_HASH_SIZE);
}

static i64 closureKeyHeight(const u8 *aKey){
  u64 h = 0;
  int i;
  for(i=0; i<8; i++) h = (h<<8) | aKey[i];
  return (i64)h;
}

static int closureLoad(
  ChunkStore *cs, const ProllyHash *pHash, DoltliteCommit *pCommit
){
  u8 *pData = 0;
  int nData = 0;
  int rc;
  memset(pCommit, 0, sizeof(*pCommit));
  rc = chunkStoreGet(cs, pHash, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteCommitDeserialize(pData, nData, pCommit);
  sqlite3_free(pData);
  return rc;
}

/* Queues every key of pFrom that pBase lacks. */
static int closureAddMissing(
  ChunkStore *cs, ProllyCache *pCache,
  const ProllyHash *pBase, const ProllyHash *pFrom, ProllyMutMap *pEdits
){
  ProllyDiffIter iter;
  ProllyDiffChange *pChange = 0;
  int rc;
  if( prollyHashIsEmpty(pFrom) || prollyHashCompare(pBase, pFrom)==0 ){
    return SQLITE_OK;
  }
  rc = prollyDiffIterOpen(&iter, cs, pCache, pBase, pFrom,
                          CLOSURE_FLAGS, CLOSURE_FLAGS);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = prollyDiffIterStep(&iter, &pChange))==SQLITE_ROW && pChange ){
    if( pChange->type!=PROLLY_DIFF_ADD ) continue;
    rc = prollyMutMapInsert(pEdits, pChange->pKey, pChange->nKey, 0, 0, 0);
    if( rc!=SQLITE_OK ) break;
  }
  prollyDiffIterClose(&iter);
  return rc==SQLITE_ROW || rc==SQLITE_DONE ? SQLITE_OK : rc;
}

int doltliteClosureBuild(
  ChunkStore *cs, ProllyCache *pCache, DoltliteCommit *c
){
  ProllyMutMap edits;
  ProllyCache local;
  ProllyHash base;
  i64 height = 1;
  int nPar = doltliteCommitParentCount(c);
  int i, rc;

  c->bClosure = 0;
  c->height = 0;
  memset(&c->closure, 0, sizeof(c->closure));
  memset(&base, 0, sizeof(base));
  if( nPar==0 ){
    c->height = 1;
    c->bClosure = 1;
    return SQLITE_OK;
  }
  if( !pCache ){
    rc = prollyCacheInit(&local, CLOSURE_CACHE_BYTES);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = prollyMutMapInit(&edits, 0);
  for(i=0; i<nPar && rc==SQLITE_OK; i++){
    const ProllyHash *pParent = doltliteCommitParentHash(c, i);
    DoltliteCommit parent;
    u8 aKey[CLOSURE_KEY_SIZE];
    rc = closureLoad(cs, pParent, &parent);
    if( rc!=SQLITE_OK ) break;
    if( !parent.bClosure ){
      doltliteCommitClear(&parent);
      prollyMutMapFree(&edits);
      if( !pCache ) prollyCacheFree(&local);
      return SQLITE_OK;
    }
    if( parent.height>=height ) height = parent.height + 1;
    closureKey(parent.height, pParent, aKey);
    rc = prollyMutMapInsert(&edits, aKey, sizeof(aKey), 0, 0, 0);
    if( rc==SQLITE_OK ){
      if( i==0 ){
        base = parent.closure;
      }else{
        rc = closureAddMissing(cs, pCache ? pCache : &local, &base,
                               &parent.closure, &edits);
      }
    }
    doltliteCommitClear(&parent);
  }
  if( rc==SQLITE_OK ){
    ProllyMutator mut;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = cs;
    mut.pCache = pCache ? pCache : &local;
    mut.oldRoot = base;
    mut.pEdits = &edits;
    mut.flags = CLOSURE_FLAGS;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ){
      c->closure = mut.newRoot;
      c->height = height;
      c->bClosure = 1;
    }
  }
  prollyMutMapFree(&edits);
  if( !pCache ) prollyCacheFree(&local);
  return rc;
}

static int closureHas(
  ChunkStore *cs, ProllyCache *pCache, const ProllyHash *pRoot,
  const u8 *aKey, int *pHas
){
  ProllyCursor cur;
  int res = 0, rc;
  *pHas = 0;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  prollyCursorInit(&cur, cs, pCache, pRoot, CLOSURE_FLAGS);
  rc = prollyCursorSeekBlob(&cur, aKey, CLOSURE_KEY_SIZE, &res);
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ) *pHas = 1;
  prollyCursorClose(&cur);
  return rc;
}

typedef struct ClosureParent ClosureParent;
struct ClosureParent {
  ProllyHash closure;
  u8 aKey[CLOSURE_KEY_SIZE];
};

/* Every key pTo adds to pFrom is one of the parents or in a later parent's
** closure when bFromChild, and in pChild otherwise. */
static int closureAddsAllowed(
  ChunkStore *cs, ProllyCache *pCache,
  const ProllyHash *pFrom, const ProllyHash *pTo,
  const ClosureParent *aPar, int nPar, const ProllyHash *pChild,
  int bFromChild, int *pOk
){
  ProllyDiffIter iter;
  ProllyDiffChange *pChange = 0;
  int rc;
  if( prollyHashCompare(pFrom, pTo)==0 ) return SQLITE_OK;
  rc = prollyDiffIterOpen(&iter, cs, pCache, pFrom, pTo,
                          CLOSURE_FLAGS, CLOSURE_FLAGS);
  if( rc!=SQLITE_OK ) return rc;
  while( *pOk && (rc = prollyDiffIterStep(&iter, &pChange))==SQLITE_ROW
      && pChange ){
    int has = 0, i;
    if( pChange->type!=PROLLY_DIFF_ADD ){
      if( bFromChild ) *pOk = 0;
      continue;
    }
    if( pChange->nKey!=CLOSURE_KEY_SIZE ){
      *pOk = 0;
    }else if( !bFromChild ){
      rc = closureHas(cs, pCache, pChild, pChange->pKey, &has);
      if( rc!=SQLITE_OK ) break;
      *pOk = has;
    }else{
      for(i=0; i<nPar && !has; i++){
        has = memcmp(pChange->pKey, aPar[i].aKey, CLOSURE_KEY_SIZE)==0;
      }
      for(i=1; i<nPar && !has && rc==SQLITE_OK; i++){
        rc = closureHas(cs, pCache, &aPar[i].closure, pChange->pKey, &has);
      }
      if( rc!=SQLITE_OK ) break;
      *pOk = has;
    }
  }
  prollyDiffIterClose(&iter);
  return rc==SQLITE_ROW || rc==SQLITE_DONE ? SQLITE_OK : rc;
}

static int doltliteClosureVerify(
  ChunkStore *cs, const DoltliteCommit *c, int *pOk
){
  ProllyCache cache;
  ClosureParent *aPar;
  i64 height = 1;
  int nPar = doltliteCommitParentCount(c);
  int bAll = 1, i, rc = SQLITE_OK;

  /* A commit without a closure answers nothing, so it has nothing to forge. */
  *pOk = !c->bClosure;
  if( !c->bClosure ) return SQLITE_OK;
  if( nPar==0 ){
    *pOk = c->height==1 && prollyHashIsEmpty(&c->closure);
    return SQLITE_OK;
  }
  aPar = sqlite3_malloc64((sqlite3_uint64)nPar * sizeof(*aPar));
  if( !aPar ) return SQLITE_NOMEM;
  for(i=0; i<nPar && rc==SQLITE_OK; i++){
    const ProllyHash *pParent = doltliteCommitParentHash(c, i);
    DoltliteCommit parent;
    rc = closureLoad(cs, pParent, &parent);
    if( rc!=SQLITE_OK ) break;
    if( !parent.bClosure ) bAll = 0;
    if( parent.height>=height && parent.height<LARGEST_INT64 ){
      height = parent.height + 1;
    }
    aPar[i].closure = parent.closure;
    closureKey(parent.height, pParent, aPar[i].aKey);
    doltliteCommitClear(&parent);
  }
  if( rc!=SQLITE_OK || !bAll || c->height!=height ){
    sqlite3_free(aPar);
    return rc;
  }
  rc = prollyCacheInit(&cache, CLOSURE_CACHE_BYTES);
  if( rc!=SQLITE_OK ){
    sqlite3_free(aPar);
    return rc;
  }
  *pOk = 1;
  for(i=0; i<nPar && rc==SQLITE_OK && *pOk; i++){
    rc = closureHas(cs, &cache, &c->closure, aPar[i].aKey, pOk);
  }
  if( rc==SQLITE_OK && *pOk ){
    rc = closureAddsAllowed(cs, &cache, &aPar[0].closure, &c->closure,
                            aPar, nPar, 0, 1, pOk);
  }
  for(i=1; i<nPar && rc==SQLITE_OK && *pOk; i++){
    rc = closureAddsAllowed(cs, &cache, &aPar[0].closure, &aPar[i].closure,
                            0, 0, &c->closure, 0, pOk);
  }
  prollyCacheFree(&cache);
  sqlite3_free(aPar);
  if( rc!=SQLITE_OK ) *pOk = 0;
  return rc;
}

int doltliteClosureVerifyChunk(ChunkStore *cs, const u8 *pData, int nData){
  DoltliteCommit commit;
  int ok = 0;
  int rc = doltliteCommitDeserialize(pData, nData, &commit);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteClosureVerify(cs, &commit, &ok);
  doltliteCommitClear(&commit);
  return rc==SQLITE_OK && !ok ? SQLITE_CORRUPT : rc;
}

int doltliteClosureReachable(
  sqlite3 *db, const ProllyHash *pHead, const ProllyHash *pTarget,
  int *peAnswer
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  DoltliteCommit head, target;
  int rc;

  *peAnswer = DOLTLITE_CLOSURE_UNKNOWN;
  if( !cs || !pCache ) return SQLITE_OK;
  rc = closureLoad(cs, pHead, &head);
  if( rc!=SQLITE_OK ) return rc;
  rc = closureLoad(cs, pTarget, &target);
  if( rc==SQLITE_OK && head.bClosure && target.bClosure ){
    int has = prollyHashCompare(pHead, pTarget)==0;
    if( !has && target.height<head.height ){
      u8 aKey[CLOSURE_KEY_SIZE];
      closureKey(target.height, pTarget, aKey);
      rc = closureHas(cs, pCache, &head.closure, aKey, &has);
    }
    if( rc==SQLITE_OK ){
      *peAnswer = has ? DOLTLITE_CLOSURE_YES : DOLTLITE_CLOSURE_NO;
    }
  }
  doltliteCommitClear(&target);
  doltliteCommitClear(&head);
  return rc;
}

/* The tallest key two closures share, walking both from their tall ends. */
static int closureTallestShared(
  ChunkStore *cs, ProllyCache *pCache,
  const ProllyHash *pLeft, const ProllyHash *pRight,
  u8 *aKey, int *pFound
){
  ProllyCursor a, b;
  int res = 0, rc;

  *pFound = 0;
  if( prollyHashIsEmpty(pLeft) || prollyHashIsEmpty(pRight) ) return SQLITE_OK;
  prollyCursorInit(&a, cs, pCache, pLeft, CLOSURE_FLAGS);
  prollyCursorInit(&b, cs, pCache, pRight, CLOSURE_FLAGS);
  rc = prollyCursorLast(&a, &res);
  if( rc==SQLITE_OK ) rc = prollyCursorLast(&b, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&a) && prollyCursorIsValid(&b) ){
    const u8 *pA, *pB;
    int nA, nB, cmp;
    prollyCursorKey(&a, &pA, &nA);
    prollyCursorKey(&b, &pB, &nB);
    if( nA!=CLOSURE_KEY_SIZE || nB!=CLOSURE_KEY_SIZE ){
      rc = SQLITE_CORRUPT;
      break;
    }
    cmp = memcmp(pA, pB, CLOSURE_KEY_SIZE);
    if( cmp==0 ){
      memcpy(aKey, pA, CLOSURE_KEY_SIZE);
      *pFound = 1;
      break;
    }
    rc = prollyCursorPrev(cmp>0 ? &a : &b);
  }
  prollyCursorClose(&a);
  prollyCursorClose(&b);
  return rc;
}

/* True when pSide holds a commit that pBest's closure lacks and pOther has
** too: a second common ancestor that pBest does not descend from. Keys
** above aBest are skipped, since aBest is the tallest the two share. */
static int closureHasSecondBest(
  ChunkStore *cs, ProllyCache *pCache,
  const ProllyHash *pBest, const u8 *aBest,
  const ProllyHash *pSide, const ProllyHash *pOther, int *pSecond
){
  ProllyDiffIter iter;
  ProllyDiffChange *pChange = 0;
  int rc;

  *pSecond = 0;
  if( prollyHashCompare(pBest, pSide)==0 ) return SQLITE_OK;
  rc = prollyDiffIterOpen(&iter, cs, pCache, pBest, pSide,
                          CLOSURE_FLAGS, CLOSURE_FLAGS);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = prollyDiffIterStep(&iter, &pChange))==SQLITE_ROW && pChange ){
    int has = 0;
    if( pChange->nKey==CLOSURE_KEY_SIZE
     && memcmp(pChange->pKey, aBest, CLOSURE_KEY_SIZE)>=0 ) break;
    if( pChange->type!=PROLLY_DIFF_ADD ) continue;
    if( pChange->nKey!=CLOSURE_KEY_SIZE ){
      rc = SQLITE_CORRUPT;
      break;
    }
    rc = closureHas(cs, pCache, pOther, pChange->pKey, &has);
    if( rc!=SQLITE_OK ) break;
    if( has ){
      *pSecond = 1;
      rc = SQLITE_OK;
      break;
    }
  }
  prollyDiffIterClose(&iter);
  return rc==SQLITE_ROW || rc==SQLITE_DONE ? SQLITE_OK : rc;
}

int doltliteClosureAncestor(
  sqlite3 *db, const ProllyHash *pLeft, const ProllyHash *pRight,
  ProllyHash *pAncestor, int *peAnswer
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  DoltliteCommit left, right, best;
  u8 aKey[CLOSURE_KEY_SIZE];
  int has = 0, rc;

  *peAnswer = DOLTLITE_CLOSURE_UNKNOWN;
  if( !cs || !pCache ) return SQLITE_OK;
  rc = closureLoad(cs, pLeft, &left);
  if( rc!=SQLITE_OK ) return rc;
  rc = closureLoad(cs, pRight, &right);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&left);
    return rc;
  }
  if( !left.bClosure || !right.bClosure ) goto done;

  if( prollyHashCompare(pLeft, pRight)==0 ){
    *pAncestor = *pLeft;
    has = 1;
  }else if( right.height<left.height ){
    closureKey(right.height, pRight, aKey);
    rc = closureHas(cs, pCache, &left.closure, aKey, &has);
    if( rc==SQLITE_OK && has ) *pAncestor = *pRight;
  }else if( left.height<right.height ){
    closureKey(left.height, pLeft, aKey);
    rc = closureHas(cs, pCache, &right.closure, aKey, &has);
    if( rc==SQLITE_OK && has ) *pAncestor = *pLeft;
  }
  if( rc!=SQLITE_OK ) goto done;
  if( has ){
    *peAnswer = DOLTLITE_CLOSURE_YES;
    goto done;
  }

  rc = closureTallestShared(cs, pCache, &left.closure, &right.closure,
                            aKey, &has);
  if( rc!=SQLITE_OK ) goto done;
  if( !has ){
    *peAnswer = DOLTLITE_CLOSURE_NO;
    goto done;
  }
  memcpy(pAncestor->data, aKey+8, PROLLY_HASH_SIZE);
  rc = closureLoad(cs, pAncestor, &best);
  if( rc!=SQLITE_OK ) goto done;
  if( best.bClosure && best.height==closureKeyHeight(aKey) ){
    int second = 0;
    rc = closureHasSecondBest(cs, pCache, &best.closure, aKey,
                              &left.closure, &right.closure, &second);
    if( rc==SQLITE_OK && !second ) *peAnswer = DOLTLITE_CLOSURE_YES;
  }
  doltliteCommitClear(&best);

done:
  doltliteCommitClear(&left);
  doltliteCommitClear(&right);
  return rc;
}

#endif
