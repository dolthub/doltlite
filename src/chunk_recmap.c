#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "chunk_recmap.h"
#include "prolly_addrmap.h"
#include "prolly_cache.h"
#include <limits.h>
#include <string.h>

#define RECMAP_SLOTS 4
#define RECMAP_NODE_BYTES (512*1024)

typedef struct RecMapSlot RecMapSlot;
struct RecMapSlot {
  u8 *pBlob;
  int nBlob;
  RecMapEnt *aEnt;
  int nEnt;
  ProllyHash root;
  u32 iUse;
};

/* The last few records stored or read, each with its map's root. A write
** edits the map of the one used last; a read of any of them is a copy. */
typedef struct RecMapCache RecMapCache;
struct RecMapCache {
  ProllyCache nodes;
  u32 iClock;
  RecMapSlot a[RECMAP_SLOTS];
};

void csRecMapCacheFree(void **ppCache){
  RecMapCache *p = (RecMapCache*)*ppCache;
  int i;
  if( !p ) return;
  prollyCacheFree(&p->nodes);
  for(i=0; i<RECMAP_SLOTS; i++){
    sqlite3_free(p->a[i].pBlob);
    sqlite3_free(p->a[i].aEnt);
  }
  sqlite3_free(p);
  *ppCache = 0;
}

static int recMapCache(void **ppCache, RecMapCache **pp){
  RecMapCache *p = (RecMapCache*)*ppCache;
  int rc;
  *pp = p;
  if( p ) return SQLITE_OK;
  p = sqlite3_malloc64(sizeof(RecMapCache));
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  rc = prollyCacheInit(&p->nodes, RECMAP_NODE_BYTES);
  if( rc!=SQLITE_OK ){
    sqlite3_free(p);
    return rc;
  }
  *ppCache = p;
  *pp = p;
  return SQLITE_OK;
}

/* A rolled-back write leaves a slot naming a tree the store dropped, which
** is why a root is looked up before it is used. */
static int recMapSlotLive(ChunkStore *cs, const RecMapSlot *p){
  int has = 0;
  return p->pBlob && chunkStoreHas(cs, &p->root, &has)==SQLITE_OK && has;
}

/* Takes ownership of pBlob and aEnt. */
static void recMapRemember(
  RecMapCache *p, u8 *pBlob, int nBlob, RecMapEnt *aEnt, int nEnt,
  const ProllyHash *pRoot
){
  int i, iOld = 0;
  for(i=0; i<RECMAP_SLOTS; i++){
    if( p->a[i].pBlob && prollyHashCompare(&p->a[i].root, pRoot)==0 ){
      iOld = i;
      break;
    }
    if( p->a[i].iUse<p->a[iOld].iUse ) iOld = i;
  }
  sqlite3_free(p->a[iOld].pBlob);
  sqlite3_free(p->a[iOld].aEnt);
  p->a[iOld].pBlob = pBlob;
  p->a[iOld].nBlob = nBlob;
  p->a[iOld].aEnt = aEnt;
  p->a[iOld].nEnt = nEnt;
  p->a[iOld].root = *pRoot;
  p->a[iOld].iUse = ++p->iClock;
}

/* An insert that must not land on one already queued. */
#define RECMAP_INSERT_NEW 2

static int recMapQueue(
  const RecMapCodec *pCodec, ProllyMutMap *pEdits,
  const u8 *p, const RecMapEnt *pEnt, int op
){
  u8 *pKey = 0, *pVal = 0;
  int nKey = 0, nVal = 0;
  int rc = pCodec->xKeyValue(p, pEnt, &pKey, &nKey, op==1 ? 0 : &pVal,
                             &nVal);
  if( rc!=SQLITE_OK ) return rc;
  if( op==RECMAP_INSERT_NEW ){
    ProllyMutMapEntry *pHas = 0;
    rc = prollyMutMapFindRc(pEdits, pKey, nKey, 0, &pHas);
    if( rc==SQLITE_OK && pHas && pHas->op==PROLLY_EDIT_INSERT ){
      rc = SQLITE_CORRUPT;
    }
  }
  if( rc==SQLITE_OK ){
    rc = op==1 ? prollyMutMapDelete(pEdits, pKey, nKey, 0)
               : prollyMutMapInsert(pEdits, pKey, nKey, 0, pVal, nVal);
  }
  sqlite3_free(pKey);
  sqlite3_free(pVal);
  return rc;
}

static int recMapEntSame(
  const u8 *pA, const RecMapEnt *a, const u8 *pB, const RecMapEnt *b
){
  int n = a->end - a->off;
  return a->nth==b->nth && n==b->end-b->off
      && memcmp(pA+a->off, pB+b->off, (size_t)n)==0;
}

static void recMapGroupStarts(
  const RecMapCodec *pCodec, const RecMapEnt *aEnt, int nEnt, int *aStart
){
  int g, i = 0;
  for(g=0; g<pCodec->nGroup; g++){
    aStart[g] = i;
    while( i<nEnt && aEnt[i].group==g ) i++;
  }
  aStart[pCodec->nGroup] = i;
}

/* The map of a record, built on pOld's map where pOld is given: an entry is
** rewritten only where the item at its position differs. */
static int recMapBuild(
  ChunkStore *cs, ProllyCache *pNodes, const RecMapCodec *pCodec,
  const RecMapSlot *pOld,
  const u8 *pBlob, const RecMapEnt *aEnt, int nEnt,
  ProllyHash *pRoot
){
  ProllyMutMap edits;
  ProllyHash base;
  int i, rc;

  memset(&base, 0, sizeof(base));
  rc = prollyMutMapInit(&edits, 0);
  if( rc!=SQLITE_OK ) return rc;
  if( !pOld ){
    for(i=0; i<nEnt && rc==SQLITE_OK; i++){
      rc = recMapQueue(pCodec, &edits, pBlob, &aEnt[i], 0);
    }
    /* Two items with one key would be one entry of the map. */
    if( rc==SQLITE_OK && prollyMutMapCount(&edits)!=nEnt ) rc = SQLITE_CORRUPT;
  }else{
    int aOld[RECMAP_MAX_GROUP+1], aNew[RECMAP_MAX_GROUP+1];
    int pass, g;
    base = pOld->root;
    recMapGroupStarts(pCodec, pOld->aEnt, pOld->nEnt, aOld);
    recMapGroupStarts(pCodec, aEnt, nEnt, aNew);
    /* Every removal is queued before any insert: an item that moved to
    ** another position is both, and the insert has to be the one left. */
    for(pass=0; pass<2 && rc==SQLITE_OK; pass++){
      for(g=0; g<pCodec->nGroup && rc==SQLITE_OK; g++){
        int nO = aOld[g+1]-aOld[g], nN = aNew[g+1]-aNew[g];
        int nMax;
        /* Items after an added or removed one keep their bytes and change
        ** position, so the ends that match are set aside first. */
        while( nO>0 && nN>0
            && recMapEntSame(pOld->pBlob, &pOld->aEnt[aOld[g]+nO-1],
                             pBlob, &aEnt[aNew[g]+nN-1]) ){
          nO--;
          nN--;
        }
        nMax = nO>nN ? nO : nN;
        for(i=0; i<nMax && rc==SQLITE_OK; i++){
          const RecMapEnt *pO = i<nO ? &pOld->aEnt[aOld[g]+i] : 0;
          const RecMapEnt *pN = i<nN ? &aEnt[aNew[g]+i] : 0;
          if( pO && pN && recMapEntSame(pOld->pBlob, pO, pBlob, pN) ) continue;
          if( pass==0 ){
            if( pO ) rc = recMapQueue(pCodec, &edits, pOld->pBlob, pO, 1);
          }else{
            if( pN ){
              rc = recMapQueue(pCodec, &edits, pBlob, pN, RECMAP_INSERT_NEW);
            }
          }
        }
      }
    }
  }
  if( rc==SQLITE_OK ){
    if( prollyMutMapIsEmpty(&edits) ){
      *pRoot = base;
    }else{
      rc = prollyAddrMapApply(cs, pNodes, &base, &edits, pRoot);
    }
  }
  prollyMutMapFree(&edits);
  return rc;
}

static int recMapParse(
  const RecMapCodec *pCodec, const u8 *pBlob, int nBlob,
  RecMapEnt **paEnt, int *pnEnt
){
  int rc = pCodec->xParse(pBlob, nBlob, paEnt, pnEnt);
#ifdef SQLITE_DEBUG
  if( rc==SQLITE_OK ){
    int i;
    for(i=1; i<*pnEnt; i++){
      assert( (*paEnt)[i].group>=(*paEnt)[i-1].group );
      assert( (*paEnt)[i].group<pCodec->nGroup );
    }
  }
#endif
  return rc;
}

int csRecMapAddress(
  const RecMapCodec *pCodec, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  ChunkStore tmp;
  ProllyCache nodes;
  RecMapEnt *aEnt = 0;
  int nEnt = 0;
  int rc = recMapParse(pCodec, pBlob, nBlob, &aEnt, &nEnt);
  if( rc!=SQLITE_OK ) return rc;
  memset(&tmp, 0, sizeof(tmp));
  rc = chunkStoreOpen(&tmp, sqlite3_vfs_find(0), ":memory:",
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB);
  if( rc==SQLITE_OK ){
    rc = prollyCacheInit(&nodes, RECMAP_NODE_BYTES);
    if( rc==SQLITE_OK ){
      rc = recMapBuild(&tmp, &nodes, pCodec, 0, pBlob, aEnt, nEnt, pOut);
      prollyCacheFree(&nodes);
    }
    chunkStoreClose(&tmp);
  }
  sqlite3_free(aEnt);
  return rc;
}

static int recMapLoadAppend(RecMapLoad *p, const u8 *z, int n, int *piOff){
  if( p->nBuf+n>p->nAlloc ){
    i64 nNew = (p->nAlloc ? p->nAlloc*2 : 4096) + n;
    u8 *pNew;
    if( nNew>SQLITE_MAX_LENGTH ) return SQLITE_TOOBIG;
    pNew = sqlite3_realloc64(p->pBuf, (sqlite3_uint64)nNew);
    if( !pNew ) return SQLITE_NOMEM;
    p->pBuf = pNew;
    p->nAlloc = nNew;
  }
  *piOff = (int)p->nBuf;
  if( n>0 ) memcpy(p->pBuf+p->nBuf, z, (size_t)n);
  p->nBuf += n;
  return SQLITE_OK;
}

/* The record a map holds, read from the map. */
static int recMapRead(
  ChunkStore *cs, ProllyCache *pNodes, const RecMapCodec *pCodec,
  const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  ProllyCursor cur;
  RecMapLoad load;
  u8 *pOut = 0;
  i64 nOut = 0;
  int res = 0, g, rc;

  *ppBlob = 0;
  *pnBlob = 0;
  memset(&load, 0, sizeof(load));
  prollyCursorInit(&cur, cs, pNodes, pHash, PROLLY_ADDRMAP_FLAGS);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pKey, *pVal, *pAddr, *pPay;
    int nKey, nVal, nAddr, nPay;
    RecMapItem *it;
    prollyCursorKey(&cur, &pKey, &nKey);
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ){
      rc = prollyAddrMapDecode(pVal, nVal, &pAddr, &nAddr, &pPay, &nPay);
    }
    if( rc!=SQLITE_OK ) break;
    g = pCodec->xGroup(pKey, nKey);
    if( g<0 || g>=pCodec->nGroup ){
      rc = SQLITE_CORRUPT;
      break;
    }
    if( load.nItem[g]==load.nItemAlloc[g] ){
      int nNew = load.nItemAlloc[g] ? load.nItemAlloc[g]*2 : 8;
      RecMapItem *aNew = sqlite3_realloc64(load.aItem[g],
          (sqlite3_uint64)nNew*sizeof(RecMapItem));
      if( !aNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      load.aItem[g] = aNew;
      load.nItemAlloc[g] = nNew;
    }
    it = &load.aItem[g][load.nItem[g]];
    it->nKey = nKey;
    it->nVal = nVal;
    rc = recMapLoadAppend(&load, pKey, nKey, &it->iKey);
    if( rc==SQLITE_OK ) rc = recMapLoadAppend(&load, pVal, nVal, &it->iVal);
    if( rc!=SQLITE_OK ) break;
    load.nItem[g]++;
    rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK ) rc = pCodec->xEmit(&load, 0, &nOut);
  if( rc==SQLITE_OK && nOut>INT_MAX ) rc = SQLITE_TOOBIG;
  if( rc==SQLITE_OK ){
    pOut = sqlite3_malloc64((sqlite3_uint64)nOut+1);
    if( !pOut ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ) rc = pCodec->xEmit(&load, pOut, &nOut);
  for(g=0; g<RECMAP_MAX_GROUP; g++) sqlite3_free(load.aItem[g]);
  sqlite3_free(load.pBuf);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pOut);
    return rc;
  }
  *ppBlob = pOut;
  *pnBlob = (int)nOut;
  return SQLITE_OK;
}

int csRecMapCachedAddress(
  ChunkStore *cs, void **ppCache, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  RecMapCache *pCache = (RecMapCache*)*ppCache;
  int i;
  if( !pCache ) return 0;
  for(i=0; i<RECMAP_SLOTS; i++){
    RecMapSlot *p = &pCache->a[i];
    if( p->pBlob && p->nBlob==nBlob
     && memcmp(p->pBlob, pBlob, (size_t)nBlob)==0 && recMapSlotLive(cs, p) ){
      *pOut = p->root;
      return 1;
    }
  }
  return 0;
}

int csRecMapEdit(
  ChunkStore *cs, void **ppCache, const RecMapCodec *pCodec,
  const ProllyHash *pBase, const RecMapEdit *aEdit, int nEdit,
  ProllyHash *pOut
){
  RecMapCache *pCache = 0;
  ProllyMutMap edits;
  int pass, i, rc;

  rc = recMapCache(ppCache, &pCache);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapInit(&edits, 0);
  if( rc!=SQLITE_OK ) return rc;
  /* Removals first, as in recMapBuild(): a key that is both removed and
  ** stored has to end up stored. */
  for(pass=0; pass<2 && rc==SQLITE_OK; pass++){
    for(i=0; i<nEdit && rc==SQLITE_OK; i++){
      if( (pass==0)!=(aEdit[i].bDelete!=0) ) continue;
      rc = recMapQueue(pCodec, &edits, aEdit[i].p, &aEdit[i].ent,
                       aEdit[i].bDelete);
    }
  }
  if( rc==SQLITE_OK ){
    if( prollyMutMapIsEmpty(&edits) ){
      *pOut = *pBase;
    }else{
      rc = prollyAddrMapApply(cs, &pCache->nodes, pBase, &edits, pOut);
    }
  }
  prollyMutMapFree(&edits);
  return rc;
}

int csRecMapFind(
  ChunkStore *cs, void **ppCache, const ProllyHash *pRoot,
  const u8 *pKey, int nKey, u8 **ppVal, int *pnVal
){
  RecMapCache *pCache = 0;
  ProllyCursor cur;
  int res = 0, rc;

  *ppVal = 0;
  *pnVal = 0;
  rc = recMapCache(ppCache, &pCache);
  if( rc!=SQLITE_OK ) return rc;
  prollyCursorInit(&cur, cs, &pCache->nodes, pRoot, PROLLY_ADDRMAP_FLAGS);
  rc = prollyCursorSeekBlob(&cur, pKey, nKey, &res);
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ){
      u8 *pCopy = sqlite3_malloc64((sqlite3_uint64)nVal+1);
      if( !pCopy ){
        rc = SQLITE_NOMEM;
      }else{
        memcpy(pCopy, pVal, (size_t)nVal);
        *ppVal = pCopy;
        *pnVal = nVal;
      }
    }
  }
  prollyCursorClose(&cur);
  return rc;
}

int csRecMapPut(
  ChunkStore *cs, void **ppCache, const RecMapCodec *pCodec,
  const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  RecMapCache *pCache = 0;
  RecMapSlot *pOld = 0;
  RecMapEnt *aEnt = 0;
  u8 *pCopy;
  int nEnt = 0;
  int i, rc;

  rc = recMapCache(ppCache, &pCache);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<RECMAP_SLOTS; i++){
    RecMapSlot *p = &pCache->a[i];
    if( !recMapSlotLive(cs, p) ) continue;
    if( p->nBlob==nBlob && memcmp(p->pBlob, pBlob, (size_t)nBlob)==0 ){
      p->iUse = ++pCache->iClock;
      *pOut = p->root;
      return SQLITE_OK;
    }
    if( !pOld || p->iUse>pOld->iUse ) pOld = p;
  }
  rc = recMapParse(pCodec, pBlob, nBlob, &aEnt, &nEnt);
  if( rc!=SQLITE_OK ) return rc;
  rc = recMapBuild(cs, &pCache->nodes, pCodec, pOld, pBlob, aEnt, nEnt, pOut);
  pCopy = rc==SQLITE_OK ? sqlite3_malloc64((sqlite3_uint64)nBlob+1) : 0;
  if( rc==SQLITE_OK && !pCopy ) rc = SQLITE_NOMEM;
  if( rc!=SQLITE_OK ){
    sqlite3_free(aEnt);
    return rc;
  }
  memcpy(pCopy, pBlob, (size_t)nBlob);
#ifdef SQLITE_DEBUG
  if( nBlob<=16384 ){
    ProllyHash fresh;
    u8 *pBack = 0;
    int nBack = 0;
    assert( csRecMapAddress(pCodec, pBlob, nBlob, &fresh)==SQLITE_OK
         && prollyHashCompare(&fresh, pOut)==0 );
    assert( recMapRead(cs, &pCache->nodes, pCodec, pOut, &pBack, &nBack)
              ==SQLITE_OK
         && nBack==nBlob && memcmp(pBack, pBlob, (size_t)nBlob)==0 );
    sqlite3_free(pBack);
  }
#endif
  recMapRemember(pCache, pCopy, nBlob, aEnt, nEnt, pOut);
  return SQLITE_OK;
}

int csRecMapGet(
  ChunkStore *cs, void **ppCache, const RecMapCodec *pCodec,
  const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  RecMapCache *pCache = 0;
  RecMapEnt *aEnt = 0;
  u8 *pCopy;
  int nEnt = 0;
  int i, rc;

  *ppBlob = 0;
  *pnBlob = 0;
  rc = recMapCache(ppCache, &pCache);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<RECMAP_SLOTS; i++){
    RecMapSlot *p = &pCache->a[i];
    if( p->pBlob && prollyHashCompare(&p->root, pHash)==0
     && recMapSlotLive(cs, p) ){
      pCopy = sqlite3_malloc64((sqlite3_uint64)p->nBlob+1);
      if( !pCopy ) return SQLITE_NOMEM;
      memcpy(pCopy, p->pBlob, (size_t)p->nBlob);
      p->iUse = ++pCache->iClock;
      *ppBlob = pCopy;
      *pnBlob = p->nBlob;
      return SQLITE_OK;
    }
  }
  rc = recMapRead(cs, &pCache->nodes, pCodec, pHash, ppBlob, pnBlob);
  if( rc!=SQLITE_OK ) return rc;
  /* Kept for the next read, and as something a later write can build on. */
  sqlite3BeginBenignMalloc();
  if( recMapParse(pCodec, *ppBlob, *pnBlob, &aEnt, &nEnt)==SQLITE_OK ){
    pCopy = sqlite3_malloc64((sqlite3_uint64)*pnBlob+1);
    if( pCopy ){
      memcpy(pCopy, *ppBlob, (size_t)*pnBlob);
      recMapRemember(pCache, pCopy, *pnBlob, aEnt, nEnt, pHash);
    }else{
      sqlite3_free(aEnt);
    }
  }
  sqlite3EndBenignMalloc();
  return SQLITE_OK;
}

#endif
