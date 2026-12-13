#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include "chunk_recmap.h"
#include "prolly_addrmap.h"
#include <limits.h>
#include <string.h>

/* Refs are stored as an address map with one entry per ref:
**
**   'b' name           branch: commit, working set | position, pad
**   'd'                default branch: | 0, explicit, name
**   'k' remote 0 name  remote-tracking branch: commit | position
**   'r' name           remote: | position, url
**   's' table          sequence: | position, value
**   't' name           tag: commit | position, tagger, email, time, message
**   'u' name           upstream: | position, remote, branch
**
** A change to one ref stores the nodes on its path. The rest of the engine
** reads and writes refs as one record, which is also what remotes exchange;
** this file says how that record's entries become the map's. */
#define RM_BRANCH   'b'
#define RM_DEFAULT  'd'
#define RM_TRACKING 'k'
#define RM_REMOTE   'r'
#define RM_SEQUENCE 's'
#define RM_TAG      't'
#define RM_UPSTREAM 'u'
#define RM_NGROUP   7

/* The kinds in the record's order; a kind's place here is its group. */
static const u8 aRmOrder[RM_NGROUP] = {
  RM_DEFAULT, RM_BRANCH, RM_TAG, RM_REMOTE, RM_TRACKING, RM_SEQUENCE,
  RM_UPSTREAM
};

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
static int rmParse(const u8 *p, int n, RecMapEnt **paEnt, int *pnEnt){
  static const u8 aMin[RM_NGROUP] = {
    0, 4+2*PROLLY_HASH_SIZE, 24+PROLLY_HASH_SIZE, 8, 8+PROLLY_HASH_SIZE, 12, 12
  };
  RecMapEnt *a = 0;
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
  a = sqlite3_malloc64((sqlite3_uint64)nAlloc*sizeof(RecMapEnt));
  if( !a ) return SQLITE_NOMEM;
  a[0].group = 0;
  a[0].idx = 0;
  a[0].nth = 0;
  a[0].off = 1;
  a[0].end = off;
  nEnt = 1;
  for(k=1; k<RM_NGROUP && rc==SQLITE_OK; k++){
    int nCount = 0, i;
    rc = rmCount(p, n, &off, aMin[k], &nCount);
    for(i=0; i<nCount && rc==SQLITE_OK; i++){
      int end = 0;
      if( nEnt==nAlloc ){
        RecMapEnt *aNew;
        nAlloc *= 2;
        aNew = sqlite3_realloc64(a, (sqlite3_uint64)nAlloc*sizeof(RecMapEnt));
        if( !aNew ){
          rc = SQLITE_NOMEM;
          break;
        }
        a = aNew;
      }
      rc = rmEntryEnd(p, n, aRmOrder[k], off, &end);
      if( rc!=SQLITE_OK ) break;
      a[nEnt].group = (u8)k;
      a[nEnt].idx = (u32)i;
      a[nEnt].nth = 0;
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
  const u8 *p, const RecMapEnt *pEnt,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  ProllyHash aAddr[2];
  int nAddr = 0;
  const u8 *z, *z2 = 0;
  int nz, nz2 = 0;
  int off = pEnt->off;
  int n = pEnt->end;
  u8 kind = aRmOrder[pEnt->group];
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
  switch( kind ){
    case RM_DEFAULT:
      aHead[4] = (nz>0 && z[nz-1]==0);
      nHead = 5;
      if( aHead[4] ) nz--;
      if( rmHasNul(z, nz) ) return SQLITE_CORRUPT;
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
  nKey = 1 + nz + (kind==RM_TRACKING ? 1+nz2 : 0);
  pKey = sqlite3_malloc64((sqlite3_uint64)nKey);
  if( !pKey ) return SQLITE_NOMEM;
  pKey[0] = kind;
  if( nz>0 ) memcpy(pKey+1, z, (size_t)nz);
  if( kind==RM_TRACKING ){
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

static int rmGroup(const u8 *pKey, int nKey){
  int k;
  if( nKey<1 ) return -1;
  for(k=0; k<RM_NGROUP; k++) if( aRmOrder[k]==pKey[0] ) return k;
  return -1;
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
static int rmEmit(const RecMapLoad *p, u8 *pOut, i64 *pnOut){
  u8 *q = pOut;
  i64 n = 1;
  int k, i;
  if( p->nItem[0]!=1 ) return SQLITE_CORRUPT;
  if( pOut ) *q++ = CS_REFS_FORMAT;
  for(k=0; k<RM_NGROUP; k++){
    u8 kind = aRmOrder[k];
    if( k>0 ){
      n += 4;
      if( pOut ) rmPutU32(&q, (u32)p->nItem[k]);
    }
    for(i=0; i<p->nItem[k]; i++){
      const RecMapItem *it = &p->aItem[k][i];
      const u8 *pKey = p->pBuf + it->iKey + 1;
      int nKey = it->nKey - 1;
      const u8 *pAddr, *pPay;
      int nAddr, nPay;
      int rc = prollyAddrMapDecode(p->pBuf+it->iVal, it->nVal, &pAddr, &nAddr,
                                   &pPay, &nPay);
      if( rc!=SQLITE_OK ) return rc;
      if( kind==RM_DEFAULT ){
        int bPad;
        if( nKey!=0 || nAddr!=0 || nPay<5 ) return SQLITE_CORRUPT;
        bPad = pPay[4]!=0;
        n += 4 + (nPay-5) + bPad;
        if( pOut ) rmPutStr(&q, pPay+5, nPay-5, bPad);
      }else if( kind==RM_BRANCH ){
        int bPad;
        if( nAddr!=2 || nPay!=5 ) return SQLITE_CORRUPT;
        bPad = pPay[4]!=0;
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
        if( nAddr!=(kind==RM_TAG) || nPay<4 ) return SQLITE_CORRUPT;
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
  if( pOut && q!=pOut+n ) return SQLITE_CORRUPT;
  *pnOut = n;
  return SQLITE_OK;
}

static const RecMapCodec rmCodec = {
  RM_NGROUP, rmParse, rmKeyValue, rmGroup, rmEmit
};

void chunkStoreRefsMapCacheFree(ChunkStore *cs){
  csRecMapCacheFree(&cs->pRefsMapCache);
}

int chunkStorePutRefsBlob(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  return csRecMapPut(cs, &cs->pRefsMapCache, &rmCodec, pBlob, nBlob, pOut);
}

/* The address chunkStorePutRefsBlob() would give the record. */
int chunkStoreRefsAddress(const u8 *pBlob, int nBlob, ProllyHash *pOut){
  return csRecMapAddress(&rmCodec, pBlob, nBlob, pOut);
}

/* The refs map pBase after nItem items change. An item is the bytes the
** refs record holds for one entry of aGroup[i], which is at position
** aIdx[i] of its kind; a deleted item needs only its names. */
int chunkStoreEditRefsMap(
  ChunkStore *cs, const ProllyHash *pBase,
  const u8 *const *apItem, const int *anItem,
  const u8 *aGroup, const u32 *aIdx, const u8 *aDelete, int nItem,
  ProllyHash *pOut
){
  RecMapEdit *a;
  int i, rc;
  if( nItem==0 ){
    *pOut = *pBase;
    return SQLITE_OK;
  }
  a = sqlite3_malloc64((sqlite3_uint64)nItem*sizeof(RecMapEdit));
  if( !a ) return SQLITE_NOMEM;
  for(i=0; i<nItem; i++){
    a[i].p = apItem[i];
    a[i].ent.group = aGroup[i];
    a[i].ent.idx = aIdx[i];
    a[i].ent.nth = 0;
    a[i].ent.off = 0;
    a[i].ent.end = anItem[i];
    a[i].bDelete = aDelete[i];
  }
  rc = csRecMapEdit(cs, &cs->pRefsMapCache, &rmCodec, pBase, a, nItem, pOut);
  sqlite3_free(a);
  return rc;
}

/* The working set the refs map pRoot records for a branch. */
int chunkStoreRefsMapBranchWorkingSet(
  ChunkStore *cs, const ProllyHash *pRoot, const char *zName,
  ProllyHash *pWorkingSet, int *pFound
){
  int nName = (int)strlen(zName);
  u8 *pKey, *pVal = 0;
  int nVal = 0, rc;
  *pFound = 0;
  pKey = sqlite3_malloc64((sqlite3_uint64)nName+1);
  if( !pKey ) return SQLITE_NOMEM;
  pKey[0] = RM_BRANCH;
  memcpy(pKey+1, zName, (size_t)nName);
  rc = csRecMapFind(cs, &cs->pRefsMapCache, pRoot, pKey, nName+1, &pVal,
                    &nVal);
  sqlite3_free(pKey);
  if( rc==SQLITE_OK && pVal ){
    const u8 *pAddr, *pPay;
    int nAddr, nPay;
    rc = prollyAddrMapDecode(pVal, nVal, &pAddr, &nAddr, &pPay, &nPay);
    if( rc==SQLITE_OK && nAddr!=2 ) rc = SQLITE_CORRUPT;
    if( rc==SQLITE_OK ){
      memcpy(pWorkingSet->data, pAddr+PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
      *pFound = 1;
    }
  }
  sqlite3_free(pVal);
  return rc;
}

int chunkStoreGetRefsBlob(
  ChunkStore *cs, const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  return csRecMapGet(cs, &cs->pRefsMapCache, &rmCodec, pHash, ppBlob, pnBlob);
}

#endif
