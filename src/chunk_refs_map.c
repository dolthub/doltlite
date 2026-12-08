#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "prolly_addrmap.h"
#include "prolly_cache.h"
#include <limits.h>
#include <string.h>

/* Refs are stored as an address map with one entry per ref:
**
**   'b' name           branch: commit, working set | position, pad
**   'd'                default branch: | explicit, name
**   'k' remote 0 name  remote-tracking branch: commit | position
**   'r' name           remote: | position, url
**   's' table          sequence: | position, value
**   't' name           tag: commit | position, tagger, email, time, message
**   'u' name           upstream: | position, remote, branch
**
** A change to one ref stores the nodes on its path. The rest of the engine
** reads and writes refs as one record, which is also what remotes exchange;
** this file turns that record into the entries of the map and back, byte
** for byte. `position` is the entry's place among its kind in the record,
** which keeps the order the record had. */
#define RM_BRANCH   'b'
#define RM_DEFAULT  'd'
#define RM_TRACKING 'k'
#define RM_REMOTE   'r'
#define RM_SEQUENCE 's'
#define RM_TAG      't'
#define RM_UPSTREAM 'u'
#define RM_NKIND    6
#define RM_CACHE_BYTES (512*1024)

static const u8 aRmOrder[RM_NKIND] = {
  RM_BRANCH, RM_TAG, RM_REMOTE, RM_TRACKING, RM_SEQUENCE, RM_UPSTREAM
};

typedef struct RmEnt RmEnt;
struct RmEnt {
  u8 kind;
  u32 idx;
  int off;
  int end;
};

typedef struct RmCache RmCache;
struct RmCache {
  u8 *pBlob;
  int nBlob;
  RmEnt *aEnt;
  int nEnt;
  ProllyHash root;
  ProllyCache nodes;
};

void chunkStoreRefsMapCacheFree(ChunkStore *cs){
  RmCache *p = (RmCache*)cs->pRefsMapCache;
  if( !p ) return;
  prollyCacheFree(&p->nodes);
  sqlite3_free(p->pBlob);
  sqlite3_free(p->aEnt);
  sqlite3_free(p);
  cs->pRefsMapCache = 0;
}

/* Reads a length-prefixed string at *pOff. */
static int rmStr(const u8 *p, int n, int *pOff, const u8 **pz, int *pn){
  u32 len;
  if( n-*pOff<4 ) return SQLITE_CORRUPT;
  len = CS_READ_U32(p+*pOff);
  if( len>(u32)(n-*pOff-4) ) return SQLITE_CORRUPT;
  *pz = p+*pOff+4;
  *pn = (int)len;
  *pOff += 4+(int)len;
  return SQLITE_OK;
}

static int rmSkip(int n, int *pOff, int nSkip){
  if( nSkip>n-*pOff ) return SQLITE_CORRUPT;
  *pOff += nSkip;
  return SQLITE_OK;
}

static int rmCount(const u8 *p, int n, int *pOff, int nMin, int *pCount){
  u32 c;
  if( n-*pOff<4 ) return SQLITE_CORRUPT;
  c = CS_READ_U32(p+*pOff);
  *pOff += 4;
  if( c>(u32)((n-*pOff)/nMin) ) return SQLITE_CORRUPT;
  *pCount = (int)c;
  return SQLITE_OK;
}

/* The end of the entry of the given kind that starts at off. */
static int rmEntryEnd(const u8 *p, int n, u8 kind, int off, int *pEnd){
  const u8 *z;
  int nz;
  int rc = rmStr(p, n, &off, &z, &nz);
  if( rc!=SQLITE_OK ) return rc;
  switch( kind ){
    case RM_BRANCH:
      rc = rmSkip(n, &off, 2*PROLLY_HASH_SIZE);
      break;
    case RM_TAG:
      rc = rmSkip(n, &off, PROLLY_HASH_SIZE);
      if( rc==SQLITE_OK ) rc = rmStr(p, n, &off, &z, &nz);
      if( rc==SQLITE_OK ) rc = rmStr(p, n, &off, &z, &nz);
      if( rc==SQLITE_OK ) rc = rmSkip(n, &off, 8);
      if( rc==SQLITE_OK ) rc = rmStr(p, n, &off, &z, &nz);
      break;
    case RM_REMOTE:
      rc = rmStr(p, n, &off, &z, &nz);
      break;
    case RM_TRACKING:
      rc = rmStr(p, n, &off, &z, &nz);
      if( rc==SQLITE_OK ) rc = rmSkip(n, &off, PROLLY_HASH_SIZE);
      break;
    case RM_SEQUENCE:
      rc = rmSkip(n, &off, 8);
      break;
    case RM_UPSTREAM:
      rc = rmStr(p, n, &off, &z, &nz);
      if( rc==SQLITE_OK ) rc = rmStr(p, n, &off, &z, &nz);
      break;
    default:
      rc = SQLITE_CORRUPT;
  }
  *pEnd = off;
  return rc;
}

/* The entries of a refs record, in the record's order. */
static int rmParse(const u8 *p, int n, RmEnt **paEnt, int *pnEnt){
  static const u8 aMin[RM_NKIND] = {
    4+2*PROLLY_HASH_SIZE, 24+PROLLY_HASH_SIZE, 8, 8+PROLLY_HASH_SIZE, 12, 12
  };
  RmEnt *a = 0;
  int nEnt = 0, nAlloc = 0;
  int off = 1;
  const u8 *z;
  int nz, k, rc;

  *paEnt = 0;
  *pnEnt = 0;
  if( !p || n<1 || p[0]!=CS_REFS_FORMAT ) return SQLITE_CORRUPT;
  rc = rmStr(p, n, &off, &z, &nz);
  if( rc!=SQLITE_OK ) return rc;
  nAlloc = 16;
  a = sqlite3_malloc64((sqlite3_uint64)nAlloc*sizeof(RmEnt));
  if( !a ) return SQLITE_NOMEM;
  a[0].kind = RM_DEFAULT;
  a[0].idx = 0;
  a[0].off = 1;
  a[0].end = off;
  nEnt = 1;
  for(k=0; k<RM_NKIND && rc==SQLITE_OK; k++){
    int nCount = 0, i;
    rc = rmCount(p, n, &off, aMin[k], &nCount);
    for(i=0; i<nCount && rc==SQLITE_OK; i++){
      int end = 0;
      if( nEnt==nAlloc ){
        RmEnt *aNew;
        nAlloc *= 2;
        aNew = sqlite3_realloc64(a, (sqlite3_uint64)nAlloc*sizeof(RmEnt));
        if( !aNew ){
          rc = SQLITE_NOMEM;
          break;
        }
        a = aNew;
      }
      rc = rmEntryEnd(p, n, aRmOrder[k], off, &end);
      if( rc!=SQLITE_OK ) break;
      a[nEnt].kind = aRmOrder[k];
      a[nEnt].idx = (u32)i;
      a[nEnt].off = off;
      a[nEnt].end = end;
      nEnt++;
      off = end;
    }
  }
  if( rc==SQLITE_OK && off!=n ) rc = SQLITE_CORRUPT;
  if( rc!=SQLITE_OK ){
    sqlite3_free(a);
    return rc;
  }
  *paEnt = a;
  *pnEnt = nEnt;
  return SQLITE_OK;
}

static int rmHasNul(const u8 *z, int n){
  return n>0 && memchr(z, 0, (size_t)n)!=0;
}

/* The key of an entry, and its value when ppVal is given. Both are from
** sqlite3_malloc(). A name cannot hold a 0 byte: the engine keeps names as
** C strings, and the one a default branch's name ends with is recorded in
** the value. */
static int rmKeyValue(
  const u8 *p, const RmEnt *pEnt,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  ProllyHash aAddr[2];
  int nAddr = 0;
  const u8 *z, *z2 = 0;
  int nz, nz2 = 0;
  int off = pEnt->off;
  int n = pEnt->end;
  u8 aHead[5];
  int nHead = 4;
  const u8 *pRest = 0;
  int nRest = 0;
  u8 *pKey, *pPayload;
  int nKey, rc;

  *ppKey = 0;
  if( ppVal ) *ppVal = 0;
  rc = rmStr(p, n, &off, &z, &nz);
  if( rc!=SQLITE_OK ) return rc;
  aHead[0] = (u8)pEnt->idx;
  aHead[1] = (u8)(pEnt->idx>>8);
  aHead[2] = (u8)(pEnt->idx>>16);
  aHead[3] = (u8)(pEnt->idx>>24);
  switch( pEnt->kind ){
    case RM_DEFAULT:
      aHead[0] = (nz>0 && z[nz-1]==0);
      nHead = 1;
      if( aHead[0] ) nz--;
      pRest = z;
      nRest = nz;
      nz = 0;
      break;
    case RM_BRANCH:
      aHead[4] = (nz>0 && z[nz-1]==0);
      nHead = 5;
      if( aHead[4] ) nz--;
      memcpy(aAddr[0].data, p+off, PROLLY_HASH_SIZE);
      memcpy(aAddr[1].data, p+off+PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
      nAddr = 2;
      break;
    case RM_TAG:
      memcpy(aAddr[0].data, p+off, PROLLY_HASH_SIZE);
      nAddr = 1;
      pRest = p+off+PROLLY_HASH_SIZE;
      nRest = n-off-PROLLY_HASH_SIZE;
      break;
    case RM_TRACKING:
      rc = rmStr(p, n, &off, &z2, &nz2);
      if( rc!=SQLITE_OK ) return rc;
      memcpy(aAddr[0].data, p+off, PROLLY_HASH_SIZE);
      nAddr = 1;
      break;
    default:
      pRest = p+off;
      nRest = n-off;
  }
  if( rmHasNul(z, nz) || rmHasNul(z2, nz2) ) return SQLITE_CORRUPT;
  nKey = 1 + nz + (pEnt->kind==RM_TRACKING ? 1+nz2 : 0);
  pKey = sqlite3_malloc64((sqlite3_uint64)nKey);
  if( !pKey ) return SQLITE_NOMEM;
  pKey[0] = pEnt->kind;
  if( nz>0 ) memcpy(pKey+1, z, (size_t)nz);
  if( pEnt->kind==RM_TRACKING ){
    pKey[1+nz] = 0;
    if( nz2>0 ) memcpy(pKey+2+nz, z2, (size_t)nz2);
  }
  *ppKey = pKey;
  *pnKey = nKey;
  if( !ppVal ) return SQLITE_OK;
  pPayload = sqlite3_malloc64((sqlite3_uint64)nHead + nRest + 1);
  if( !pPayload ){
    sqlite3_free(pKey);
    *ppKey = 0;
    return SQLITE_NOMEM;
  }
  memcpy(pPayload, aHead, (size_t)nHead);
  if( nRest>0 ) memcpy(pPayload+nHead, pRest, (size_t)nRest);
  rc = prollyAddrMapEncode(aAddr, nAddr, pPayload, nHead+nRest, ppVal, pnVal);
  sqlite3_free(pPayload);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pKey);
    *ppKey = 0;
  }
  return rc;
}

static int rmQueue(
  ProllyMutMap *pEdits, const u8 *p, const RmEnt *pEnt, int bDelete
){
  u8 *pKey = 0, *pVal = 0;
  int nKey = 0, nVal = 0;
  int rc = rmKeyValue(p, pEnt, &pKey, &nKey, bDelete ? 0 : &pVal, &nVal);
  if( rc!=SQLITE_OK ) return rc;
  rc = bDelete ? prollyMutMapDelete(pEdits, pKey, nKey, 0)
               : prollyMutMapInsert(pEdits, pKey, nKey, 0, pVal, nVal);
  sqlite3_free(pKey);
  sqlite3_free(pVal);
  return rc;
}

/* Entries a[i] of pA and b[i] of pB hold the same bytes. */
static int rmEntSame(
  const u8 *pA, const RmEnt *a, const u8 *pB, const RmEnt *b
){
  int n = a->end - a->off;
  return n==b->end-b->off && memcmp(pA+a->off, pB+b->off, (size_t)n)==0;
}

/* The first entry of each kind, in the record's order, and one past the
** last: entries are sorted by kind, the default branch first. */
static void rmKindStarts(const RmEnt *aEnt, int nEnt, int *aStart){
  int k, i = 1;
  for(k=0; k<RM_NKIND; k++){
    aStart[k] = i;
    while( i<nEnt && aEnt[i].kind==aRmOrder[k] ) i++;
  }
  aStart[RM_NKIND] = i;
}

/* The map of a record, built on pOld's map where pOld is given: an entry
** is rewritten only where the entry at its position differs. */
static int rmBuild(
  ChunkStore *cs, ProllyCache *pNodes,
  const RmCache *pOld,
  const u8 *pBlob, int nBlob,
  const RmEnt *aEnt, int nEnt,
  ProllyHash *pRoot
){
  ProllyMutMap edits;
  ProllyHash base;
  int i, rc;

  (void)nBlob;
  memset(&base, 0, sizeof(base));
  rc = prollyMutMapInit(&edits, 0);
  if( rc!=SQLITE_OK ) return rc;
  if( !pOld ){
    for(i=0; i<nEnt && rc==SQLITE_OK; i++){
      rc = rmQueue(&edits, pBlob, &aEnt[i], 0);
    }
    /* Two entries of a kind with one name would be one entry of the map. */
    if( rc==SQLITE_OK && prollyMutMapCount(&edits)!=nEnt ) rc = SQLITE_CORRUPT;
  }else{
    int aOld[RM_NKIND+1], aNew[RM_NKIND+1];
    int pass, k;
    base = pOld->root;
    rmKindStarts(pOld->aEnt, pOld->nEnt, aOld);
    rmKindStarts(aEnt, nEnt, aNew);
    /* Every removal is queued before any insert: a ref that moved to
    ** another position is both, and the insert has to be the one left. */
    for(pass=0; pass<2 && rc==SQLITE_OK; pass++){
      if( !rmEntSame(pOld->pBlob, &pOld->aEnt[0], pBlob, &aEnt[0]) ){
        rc = pass==0 ? rmQueue(&edits, pOld->pBlob, &pOld->aEnt[0], 1)
                     : rmQueue(&edits, pBlob, &aEnt[0], 0);
      }
      for(k=0; k<RM_NKIND && rc==SQLITE_OK; k++){
        int nO = aOld[k+1]-aOld[k], nN = aNew[k+1]-aNew[k];
        int nMax = nO>nN ? nO : nN;
        for(i=0; i<nMax && rc==SQLITE_OK; i++){
          const RmEnt *pO = i<nO ? &pOld->aEnt[aOld[k]+i] : 0;
          const RmEnt *pN = i<nN ? &aEnt[aNew[k]+i] : 0;
          if( pO && pN && rmEntSame(pOld->pBlob, pO, pBlob, pN) ) continue;
          if( pass==0 ){
            if( pO ) rc = rmQueue(&edits, pOld->pBlob, pO, 1);
          }else{
            if( pN ) rc = rmQueue(&edits, pBlob, pN, 0);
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

/* The address a record's map has, built in a store of its own. */
int chunkStoreRefsAddress(const u8 *pBlob, int nBlob, ProllyHash *pOut){
  ChunkStore tmp;
  ProllyCache nodes;
  RmEnt *aEnt = 0;
  int nEnt = 0;
  int rc = rmParse(pBlob, nBlob, &aEnt, &nEnt);
  if( rc!=SQLITE_OK ) return rc;
  memset(&tmp, 0, sizeof(tmp));
  rc = chunkStoreOpen(&tmp, sqlite3_vfs_find(0), ":memory:",
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB);
  if( rc==SQLITE_OK ){
    rc = prollyCacheInit(&nodes, RM_CACHE_BYTES);
    if( rc==SQLITE_OK ){
      rc = rmBuild(&tmp, &nodes, 0, pBlob, nBlob, aEnt, nEnt, pOut);
      prollyCacheFree(&nodes);
    }
    chunkStoreClose(&tmp);
  }
  sqlite3_free(aEnt);
  return rc;
}

#ifdef SQLITE_DEBUG
static int rmRead(ChunkStore*, const ProllyHash*, u8**, int*);
#endif

int chunkStorePutRefsBlob(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  RmCache *pCache = (RmCache*)cs->pRefsMapCache;
  RmCache *pOld = 0;
  RmEnt *aEnt = 0;
  u8 *pCopy;
  int nEnt = 0;
  int has = 0;
  int rc;

  if( pCache && pCache->pBlob
   && chunkStoreHas(cs, &pCache->root, &has)==SQLITE_OK && has ){
    /* A rolled-back write leaves the cache naming a tree the store dropped,
    ** which is why the root is looked up before it is built on. */
    if( pCache->nBlob==nBlob && memcmp(pCache->pBlob, pBlob, (size_t)nBlob)==0 ){
      *pOut = pCache->root;
      return SQLITE_OK;
    }
    pOld = pCache;
  }
  rc = rmParse(pBlob, nBlob, &aEnt, &nEnt);
  if( rc!=SQLITE_OK ) return rc;
  if( !pCache ){
    pCache = sqlite3_malloc64(sizeof(RmCache));
    if( !pCache ){
      sqlite3_free(aEnt);
      return SQLITE_NOMEM;
    }
    memset(pCache, 0, sizeof(*pCache));
    rc = prollyCacheInit(&pCache->nodes, RM_CACHE_BYTES);
    if( rc!=SQLITE_OK ){
      sqlite3_free(pCache);
      sqlite3_free(aEnt);
      return rc;
    }
    cs->pRefsMapCache = pCache;
  }
  rc = rmBuild(cs, &pCache->nodes, pOld, pBlob, nBlob, aEnt, nEnt, pOut);
  pCopy = rc==SQLITE_OK ? sqlite3_malloc64((sqlite3_uint64)nBlob+1) : 0;
  if( rc==SQLITE_OK && !pCopy ) rc = SQLITE_NOMEM;
  if( rc!=SQLITE_OK ){
    sqlite3_free(aEnt);
    return rc;
  }
  memcpy(pCopy, pBlob, (size_t)nBlob);
  sqlite3_free(pCache->pBlob);
  sqlite3_free(pCache->aEnt);
  pCache->pBlob = pCopy;
  pCache->nBlob = nBlob;
  pCache->aEnt = aEnt;
  pCache->nEnt = nEnt;
  pCache->root = *pOut;
#ifdef SQLITE_DEBUG
  if( nBlob<=16384 ){
    ProllyHash fresh;
    u8 *pBack = 0;
    int nBack = 0;
    assert( chunkStoreRefsAddress(pBlob, nBlob, &fresh)==SQLITE_OK
         && prollyHashCompare(&fresh, pOut)==0 );
    assert( rmRead(cs, pOut, &pBack, &nBack)==SQLITE_OK
         && nBack==nBlob && memcmp(pBack, pBlob, (size_t)nBlob)==0 );
    sqlite3_free(pBack);
  }
#endif
  return SQLITE_OK;
}

typedef struct RmItem RmItem;
struct RmItem {
  u32 idx;
  int iKey;
  int nKey;
  int iVal;
  int nVal;
};

typedef struct RmLoad RmLoad;
struct RmLoad {
  u8 *pBuf;
  i64 nBuf;
  i64 nAlloc;
  RmItem *aItem[RM_NKIND];
  int nItem[RM_NKIND];
  int nItemAlloc[RM_NKIND];
  int iDefault;
  int nDefault;
};

static int rmLoadAppend(RmLoad *p, const u8 *z, int n, int *piOff){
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

static int rmKindSlot(u8 kind){
  int k;
  for(k=0; k<RM_NKIND; k++) if( aRmOrder[k]==kind ) return k;
  return -1;
}

static int rmItemCmp(const void *a, const void *b){
  u32 x = ((const RmItem*)a)->idx, y = ((const RmItem*)b)->idx;
  return x<y ? -1 : x>y;
}

static void rmPutU32(u8 **pp, u32 v){
  CS_WRITE_U32(*pp, v);
  *pp += 4;
}

static void rmPutStr(u8 **pp, const u8 *z, int n, int bPad){
  rmPutU32(pp, (u32)(n + bPad));
  if( n>0 ) memcpy(*pp, z, (size_t)n);
  *pp += n;
  if( bPad ) *(*pp)++ = 0;
}

/* Writes the record the loaded entries came from. With pOut NULL it only
** measures. */
static int rmEmit(const RmLoad *p, u8 *pOut, i64 *pnOut){
  u8 *q = pOut;
  i64 n = 1 + 4 + (p->nDefault>0 ? p->nDefault-1 : 0)
        + (p->nDefault>0 && p->pBuf[p->iDefault] ? 1 : 0) + 4*RM_NKIND;
  int k, i;
  if( pOut ){
    *q++ = CS_REFS_FORMAT;
    if( p->nDefault>0 ){
      rmPutStr(&q, p->pBuf+p->iDefault+1, p->nDefault-1,
               p->pBuf[p->iDefault]!=0);
    }else{
      rmPutU32(&q, 0);
    }
  }
  for(k=0; k<RM_NKIND; k++){
    u8 kind = aRmOrder[k];
    if( pOut ) rmPutU32(&q, (u32)p->nItem[k]);
    for(i=0; i<p->nItem[k]; i++){
      const RmItem *it = &p->aItem[k][i];
      const u8 *pKey = p->pBuf + it->iKey + 1;
      int nKey = it->nKey - 1;
      const u8 *pAddr, *pPay;
      int nAddr, nPay, nHead;
      int rc = prollyAddrMapDecode(p->pBuf+it->iVal, it->nVal, &pAddr, &nAddr,
                                   &pPay, &nPay);
      if( rc!=SQLITE_OK ) return rc;
      nHead = kind==RM_BRANCH ? 5 : 4;
      if( it->idx!=(u32)i || nPay<nHead ) return SQLITE_CORRUPT;
      if( kind==RM_BRANCH ){
        int bPad = pPay[4]!=0;
        if( nAddr!=2 || nPay!=5 ) return SQLITE_CORRUPT;
        n += 4 + nKey + bPad + 2*PROLLY_HASH_SIZE;
        if( pOut ){
          rmPutStr(&q, pKey, nKey, bPad);
          memcpy(q, pAddr, 2*PROLLY_HASH_SIZE);
          q += 2*PROLLY_HASH_SIZE;
        }
      }else if( kind==RM_TRACKING ){
        const u8 *pSep = nKey>0 ? memchr(pKey, 0, (size_t)nKey) : 0;
        int nRemote;
        if( !pSep || nAddr!=1 || nPay!=4 ) return SQLITE_CORRUPT;
        nRemote = (int)(pSep - pKey);
        n += 8 + (nKey-1) + PROLLY_HASH_SIZE;
        if( pOut ){
          rmPutStr(&q, pKey, nRemote, 0);
          rmPutStr(&q, pSep+1, nKey-nRemote-1, 0);
          memcpy(q, pAddr, PROLLY_HASH_SIZE);
          q += PROLLY_HASH_SIZE;
        }
      }else{
        int nHash = kind==RM_TAG ? PROLLY_HASH_SIZE : 0;
        if( nAddr!=(kind==RM_TAG) ) return SQLITE_CORRUPT;
        n += 4 + nKey + nHash + (nPay-4);
        if( pOut ){
          rmPutStr(&q, pKey, nKey, 0);
          if( nHash ){
            memcpy(q, pAddr, PROLLY_HASH_SIZE);
            q += PROLLY_HASH_SIZE;
          }
          memcpy(q, pPay+4, (size_t)(nPay-4));
          q += nPay-4;
        }
      }
    }
  }
  if( n>INT_MAX ) return SQLITE_TOOBIG;
  if( pOut && q!=pOut+n ) return SQLITE_CORRUPT;
  *pnOut = n;
  return SQLITE_OK;
}

/* The record a map holds, read from the map. */
static int rmRead(
  ChunkStore *cs, const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  ProllyCache nodes;
  ProllyCursor cur;
  RmLoad load;
  u8 *pOut = 0;
  i64 nOut = 0;
  int res = 0, k, rc;

  *ppBlob = 0;
  *pnBlob = 0;
  memset(&load, 0, sizeof(load));
  rc = prollyCacheInit(&nodes, RM_CACHE_BYTES);
  if( rc!=SQLITE_OK ) return rc;
  prollyCursorInit(&cur, cs, &nodes, pHash, PROLLY_ADDRMAP_FLAGS);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pKey, *pVal, *pAddr, *pPay;
    int nKey, nVal, nAddr, nPay;
    prollyCursorKey(&cur, &pKey, &nKey);
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ){
      rc = prollyAddrMapDecode(pVal, nVal, &pAddr, &nAddr, &pPay, &nPay);
    }
    if( rc!=SQLITE_OK ) break;
    if( nKey<1 ){
      rc = SQLITE_CORRUPT;
    }else if( pKey[0]==RM_DEFAULT ){
      if( nKey!=1 || nAddr!=0 || nPay<1 || load.nDefault ){
        rc = SQLITE_CORRUPT;
      }else{
        rc = rmLoadAppend(&load, pPay, nPay, &load.iDefault);
        load.nDefault = nPay;
      }
    }else{
      RmItem *it;
      k = rmKindSlot(pKey[0]);
      if( k<0 || nPay<4 ){
        rc = SQLITE_CORRUPT;
        break;
      }
      if( load.nItem[k]==load.nItemAlloc[k] ){
        int nNew = load.nItemAlloc[k] ? load.nItemAlloc[k]*2 : 8;
        RmItem *aNew = sqlite3_realloc64(load.aItem[k],
                                         (sqlite3_uint64)nNew*sizeof(RmItem));
        if( !aNew ){
          rc = SQLITE_NOMEM;
          break;
        }
        load.aItem[k] = aNew;
        load.nItemAlloc[k] = nNew;
      }
      it = &load.aItem[k][load.nItem[k]];
      it->idx = CS_READ_U32(pPay);
      it->nKey = nKey;
      it->nVal = nVal;
      rc = rmLoadAppend(&load, pKey, nKey, &it->iKey);
      if( rc==SQLITE_OK ) rc = rmLoadAppend(&load, pVal, nVal, &it->iVal);
      if( rc==SQLITE_OK ) load.nItem[k]++;
    }
    if( rc!=SQLITE_OK ) break;
    rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  prollyCacheFree(&nodes);
  if( rc==SQLITE_OK && load.nDefault==0 ) rc = SQLITE_CORRUPT;
  for(k=0; k<RM_NKIND && rc==SQLITE_OK; k++){
    if( load.nItem[k]>1 ){
      qsort(load.aItem[k], (size_t)load.nItem[k], sizeof(RmItem), rmItemCmp);
    }
  }
  if( rc==SQLITE_OK ) rc = rmEmit(&load, 0, &nOut);
  if( rc==SQLITE_OK ){
    pOut = sqlite3_malloc64((sqlite3_uint64)nOut+1);
    if( !pOut ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ) rc = rmEmit(&load, pOut, &nOut);
  for(k=0; k<RM_NKIND; k++) sqlite3_free(load.aItem[k]);
  sqlite3_free(load.pBuf);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pOut);
    return rc;
  }
  *ppBlob = pOut;
  *pnBlob = (int)nOut;
  return SQLITE_OK;
}

int chunkStoreGetRefsBlob(
  ChunkStore *cs, const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  RmCache *pCache = (RmCache*)cs->pRefsMapCache;
  *ppBlob = 0;
  *pnBlob = 0;
  if( pCache && pCache->pBlob
   && prollyHashCompare(&pCache->root, pHash)==0 ){
    int has = 0;
    int rc = chunkStoreHas(cs, pHash, &has);
    if( rc!=SQLITE_OK ) return rc;
    if( has ){
      u8 *pOut = sqlite3_malloc64((sqlite3_uint64)pCache->nBlob+1);
      if( !pOut ) return SQLITE_NOMEM;
      memcpy(pOut, pCache->pBlob, (size_t)pCache->nBlob);
      *ppBlob = pOut;
      *pnBlob = pCache->nBlob;
      return SQLITE_OK;
    }
  }
  return rmRead(cs, pHash, ppBlob, pnBlob);
}

#endif
