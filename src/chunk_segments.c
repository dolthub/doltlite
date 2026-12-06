
#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"
#include <limits.h>
#include <string.h>

/* A refs record or a catalog too large for one chunk is stored as segments
** under index chunks that list them, so a write stores only the segments it
** changed and the indexes above them: the rest are chunks the store already
** has. A long list of segments is itself grouped, where the segment hashes
** say, under a higher index. Where a record is cut depends on nothing but
** the record, so equal records have equal addresses.
**
** A segment is 'D', kind, part, 1 and then its bytes; an index is
** 'D', kind, 'I', 1, the bytes below it, its level and its child count, and
** then the child hashes. Level 0 lists segments. */
#ifndef CS_SEG_INLINE_MAX
# define CS_SEG_INLINE_MAX 4096
#endif
#define CS_SEG_HDR        4
#define CS_SEG_INDEX_HDR  12
#define CS_SEG_ROOT_MAX   128
#define CS_SEG_GROUP_MIN  16
#define CS_SEG_GROUP_MAX  256
#define CS_SEG_MAX_LEVEL  6

#define CS_REFS_SEG_MIN   512
#define CS_REFS_SEG_MAX   4096
#define CS_REFS_SEG_CUT   (((u64)0x3FF)<<54)

#define CS_CAT_SEG_MIN    4
#define CS_CAT_SEG_MAX    128
#define CS_CAT_SEG_CUT    0x1F

static int csSegKindOk(u8 c){
  return c==CS_SEG_REFS || c==CS_SEG_CATALOG;
}

/* 0, or the segment's part: CS_SEG_PART_DATA or CS_SEG_PART_HEADER. */
int chunkStoreSegmentPart(const u8 *p, int n, u8 *pKind){
  if( n<CS_SEG_HDR || p[0]!='D' || !csSegKindOk(p[1]) || p[3]!=1 ) return 0;
  if( p[2]!=CS_SEG_PART_DATA
   && !(p[2]==CS_SEG_PART_HEADER && p[1]==CS_SEG_CATALOG) ){
    return 0;
  }
  *pKind = p[1];
  return p[2];
}

int chunkStoreSegmentIndex(
  const u8 *p, int n, u8 *pKind, int *pLevel, int *pnChild,
  const u8 **ppHashes
){
  int nChild, level;
  if( n<CS_SEG_INDEX_HDR || p[0]!='D' || !csSegKindOk(p[1]) || p[2]!='I'
   || p[3]!=1 ){
    return 0;
  }
  level = p[8] | (p[9]<<8);
  nChild = p[10] | (p[11]<<8);
  if( nChild==0 || nChild>CS_SEG_GROUP_MAX || level>CS_SEG_MAX_LEVEL
   || nChild*PROLLY_HASH_SIZE!=n - CS_SEG_INDEX_HDR ){
    return 0;
  }
  *pKind = p[1];
  *pLevel = level;
  *pnChild = nChild;
  *ppHashes = p + CS_SEG_INDEX_HDR;
  return 1;
}

/* With no store the address is computed and nothing is written. */
static int csSegPutChunk(
  ChunkStore *cs, const u8 *p, int n, ProllyHash *pOut
){
  if( cs ) return chunkStorePut(cs, p, n, pOut);
  prollyHashCompute(p, n, pOut);
  return SQLITE_OK;
}

static int csSegPutLeaf(
  ChunkStore *cs, u8 kind, u8 part, u8 *aBuf, const u8 *p, int n,
  ProllyHash *pOut
){
  aBuf[0] = 'D';
  aBuf[1] = kind;
  aBuf[2] = part;
  aBuf[3] = 1;
  memcpy(aBuf+CS_SEG_HDR, p, n);
  return csSegPutChunk(cs, aBuf, CS_SEG_HDR+n, pOut);
}

static int csSegPutIndex(
  ChunkStore *cs, u8 kind, int level, const ProllyHash *aChild,
  const u32 *aSize, int nChild, ProllyHash *pOut, u32 *pSize
){
  u8 a[CS_SEG_INDEX_HDR + CS_SEG_GROUP_MAX*PROLLY_HASH_SIZE];
  u32 nTotal = 0;
  int i;
  for(i=0; i<nChild; i++){
    nTotal += aSize[i];
    memcpy(a + CS_SEG_INDEX_HDR + i*PROLLY_HASH_SIZE, aChild[i].data,
           PROLLY_HASH_SIZE);
  }
  a[0] = 'D';
  a[1] = kind;
  a[2] = 'I';
  a[3] = 1;
  CS_WRITE_U32(a + 4, nTotal);
  a[8] = (u8)level;
  a[9] = 0;
  a[10] = (u8)(nChild & 0xff);
  a[11] = (u8)(nChild >> 8);
  *pSize = nTotal;
  return csSegPutChunk(cs, a, CS_SEG_INDEX_HDR + nChild*PROLLY_HASH_SIZE,
                       pOut);
}

/* aHash and aSize list the segments and are overwritten. */
static int csSegPutTree(
  ChunkStore *cs, u8 kind, ProllyHash *aHash, u32 *aSize, int n,
  ProllyHash *pOut
){
  int level = 0, rc = SQLITE_OK;
  u32 nTotal;
  while( rc==SQLITE_OK && n>CS_SEG_ROOT_MAX ){
    int i = 0, nOut = 0;
    while( rc==SQLITE_OK && i<n ){
      int nGroup = 1;
      while( i+nGroup<n && nGroup<CS_SEG_GROUP_MAX
          && (nGroup<CS_SEG_GROUP_MIN
              || (aHash[i+nGroup-1].data[0] & 0x3F)!=0) ){
        nGroup++;
      }
      rc = csSegPutIndex(cs, kind, level, &aHash[i], &aSize[i], nGroup,
                         &aHash[nOut], &aSize[nOut]);
      nOut++;
      i += nGroup;
    }
    n = nOut;
    level++;
  }
  if( rc==SQLITE_OK ){
    rc = csSegPutIndex(cs, kind, level, aHash, aSize, n, pOut, &nTotal);
  }
  return rc;
}

static int csSegReadIndex(
  ChunkStore *cs, u8 kind, const u8 *pIndex, int nIndex, int expectLevel,
  u8 *pOut, u32 nTotal, u32 *pOff
){
  const u8 *aHash = 0;
  u8 k = 0;
  int level = 0, nChild = 0, i, rc = SQLITE_OK;
  if( !chunkStoreSegmentIndex(pIndex, nIndex, &k, &level, &nChild, &aHash)
   || k!=kind || (expectLevel>=0 && level!=expectLevel) ){
    return SQLITE_CORRUPT;
  }
  for(i=0; rc==SQLITE_OK && i<nChild; i++){
    ProllyHash h;
    u8 *p = 0;
    int n = 0;
    memcpy(h.data, aHash + i*PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
    rc = chunkStoreGet(cs, &h, &p, &n);
    if( rc==SQLITE_OK && level>0 ){
      rc = csSegReadIndex(cs, kind, p, n, level-1, pOut, nTotal, pOff);
    }else if( rc==SQLITE_OK ){
      u32 nSeg = (u32)(n - CS_SEG_HDR);
      if( !chunkStoreSegmentPart(p, n, &k) || k!=kind || nSeg>nTotal-*pOff ){
        rc = SQLITE_CORRUPT;
      }else{
        memcpy(pOut+*pOff, p+CS_SEG_HDR, nSeg);
        *pOff += nSeg;
      }
    }
    sqlite3_free(p);
  }
  return rc;
}

static int csSegGet(
  ChunkStore *cs, u8 kind, const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  const u8 *aHash;
  u8 *pRoot = 0, *pOut = 0;
  u8 k;
  int nRoot = 0, level, nChild, rc;
  u32 nTotal, off = 0;

  *ppBlob = 0;
  *pnBlob = 0;
  rc = chunkStoreGet(cs, pHash, &pRoot, &nRoot);
  if( rc!=SQLITE_OK ) return rc;
  if( !chunkStoreSegmentIndex(pRoot, nRoot, &k, &level, &nChild, &aHash) ){
    *ppBlob = pRoot;
    *pnBlob = nRoot;
    return SQLITE_OK;
  }
  nTotal = CS_READ_U32(pRoot + 4);
  if( nTotal>(u32)INT_MAX ){
    rc = SQLITE_CORRUPT;
  }else{
    pOut = sqlite3_malloc64(nTotal ? nTotal : 1);
    if( !pOut ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ){
    rc = csSegReadIndex(cs, kind, pRoot, nRoot, -1, pOut, nTotal, &off);
  }
  if( rc==SQLITE_OK && off!=nTotal ) rc = SQLITE_CORRUPT;
  sqlite3_free(pRoot);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pOut);
    return rc;
  }
  *ppBlob = pOut;
  *pnBlob = (int)nTotal;
  return SQLITE_OK;
}

static int csRefsSegmentLen(const u8 *p, int n){
  u64 h = 0;
  int i;
  if( n<=CS_REFS_SEG_MIN ) return n;
  if( n>CS_REFS_SEG_MAX ) n = CS_REFS_SEG_MAX;
  for(i=0; i<n; i++){
    u64 x = ((u64)p[i] + 1) * 0x9E3779B97F4A7C15ull;
    x ^= x>>32;
    x *= 0xBF58476D1CE4E5B9ull;
    h = (h<<1) + (x ^ (x>>29));
    if( i>=CS_REFS_SEG_MIN && (h & CS_REFS_SEG_CUT)==0 ) return i+1;
  }
  return n;
}

/* The refs record this store last cut into segments, with where it was
** cut. A segment's cut depends only on the segment's own bytes, so the
** segments of an unchanged prefix, and those of an unchanged suffix once a
** cut lands where an old one did, are the old ones: no need to find their
** ends or hash them again. Each is still looked up, since a rolled-back
** write leaves the cache naming chunks the store dropped. */
typedef struct CsRefsSegCache CsRefsSegCache;
struct CsRefsSegCache {
  u8 *pBlob;
  int nBlob;
  int nSeg;
  u32 *aSize;
  ProllyHash *aHash;
};

void chunkStoreRefsSegCacheFree(ChunkStore *cs){
  CsRefsSegCache *p = (CsRefsSegCache*)cs->pRefsSegCache;
  if( p ){
    sqlite3_free(p->pBlob);
    sqlite3_free(p->aSize);
    sqlite3_free(p->aHash);
    sqlite3_free(p);
    cs->pRefsSegCache = 0;
  }
}

static void csRefsSegCacheSet(
  ChunkStore *cs, const u8 *pBlob, int nBlob,
  const u32 *aSize, const ProllyHash *aHash, int nSeg
){
  CsRefsSegCache *p = sqlite3_malloc(sizeof(*p));
  chunkStoreRefsSegCacheFree(cs);
  if( !p ) return;
  p->pBlob = sqlite3_malloc(nBlob);
  p->aSize = sqlite3_malloc64((sqlite3_uint64)nSeg*sizeof(*aSize));
  p->aHash = sqlite3_malloc64((sqlite3_uint64)nSeg*sizeof(*aHash));
  if( !p->pBlob || !p->aSize || !p->aHash ){
    sqlite3_free(p->pBlob);
    sqlite3_free(p->aSize);
    sqlite3_free(p->aHash);
    sqlite3_free(p);
    return;
  }
  memcpy(p->pBlob, pBlob, nBlob);
  memcpy(p->aSize, aSize, (size_t)nSeg*sizeof(*aSize));
  memcpy(p->aHash, aHash, (size_t)nSeg*sizeof(*aHash));
  p->nBlob = nBlob;
  p->nSeg = nSeg;
  cs->pRefsSegCache = p;
}

static int csRefsReuse(
  ChunkStore *cs, const CsRefsSegCache *pOld, int iOld,
  ProllyHash *aHash, u32 *aSize, int *pn, int *pOff
){
  int has = 0;
  if( chunkStoreHas(cs, &pOld->aHash[iOld], &has)!=SQLITE_OK || !has ){
    return 0;
  }
  aHash[*pn] = pOld->aHash[iOld];
  aSize[*pn] = pOld->aSize[iOld];
  (*pn)++;
  *pOff += (int)pOld->aSize[iOld];
  return 1;
}

static int csRefsStore(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  const CsRefsSegCache *pOld = cs ? (CsRefsSegCache*)cs->pRefsSegCache : 0;
  ProllyHash *aHash = 0;
  u32 *aSize = 0;
  u8 *aSeg = 0;
  int n = 0, nAlloc, off = 0, rc = SQLITE_OK;
  int nPre = 0, nSuf = 0, iOld = 0, oldOff = 0;

  if( nBlob<=CS_SEG_INLINE_MAX ){
    return csSegPutChunk(cs, pBlob, nBlob, pOut);
  }
  nAlloc = nBlob/CS_REFS_SEG_MIN + 1;
  aHash = sqlite3_malloc64((sqlite3_uint64)nAlloc*sizeof(*aHash));
  aSize = sqlite3_malloc64((sqlite3_uint64)nAlloc*sizeof(*aSize));
  aSeg = sqlite3_malloc(CS_SEG_HDR + CS_REFS_SEG_MAX);
  if( !aHash || !aSize || !aSeg ) rc = SQLITE_NOMEM;
  if( rc==SQLITE_OK && pOld ){
    int nMin = nBlob<pOld->nBlob ? nBlob : pOld->nBlob;
    while( nPre<nMin && pBlob[nPre]==pOld->pBlob[nPre] ) nPre++;
    while( nSuf<nMin-nPre
        && pBlob[nBlob-1-nSuf]==pOld->pBlob[pOld->nBlob-1-nSuf] ) nSuf++;
    while( iOld<pOld->nSeg && oldOff+(int)pOld->aSize[iOld]<=nPre
        && csRefsReuse(cs, pOld, iOld, aHash, aSize, &n, &off) ){
      oldOff += (int)pOld->aSize[iOld++];
    }
  }
  while( rc==SQLITE_OK && off<nBlob ){
    int nSeg;
    if( pOld && nBlob-off<=nSuf ){
      /* Past the changed bytes: once an old cut falls here, the old
      ** segments from it on are the rest of the record. */
      while( iOld<pOld->nSeg && pOld->nBlob-oldOff>nBlob-off ){
        oldOff += (int)pOld->aSize[iOld++];
      }
      if( iOld<pOld->nSeg && pOld->nBlob-oldOff==nBlob-off
       && csRefsReuse(cs, pOld, iOld, aHash, aSize, &n, &off) ){
        oldOff += (int)pOld->aSize[iOld++];
        continue;
      }
    }
    nSeg = csRefsSegmentLen(pBlob+off, nBlob-off);
    rc = csSegPutLeaf(cs, CS_SEG_REFS, CS_SEG_PART_DATA, aSeg, pBlob+off,
                      nSeg, &aHash[n]);
    aSize[n++] = (u32)nSeg;
    off += nSeg;
  }
  if( rc==SQLITE_OK && cs ){
    csRefsSegCacheSet(cs, pBlob, nBlob, aSize, aHash, n);
  }
  if( rc==SQLITE_OK ){
    rc = csSegPutTree(cs, CS_SEG_REFS, aHash, aSize, n, pOut);
  }
  sqlite3_free(aHash);
  sqlite3_free(aSize);
  sqlite3_free(aSeg);
  return rc;
}

int chunkStorePutRefsBlob(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  int rc = csRefsStore(cs, pBlob, nBlob, pOut);
#ifdef SQLITE_DEBUG
  if( rc==SQLITE_OK ){
    ProllyHash fresh;
    assert( csRefsStore(0, pBlob, nBlob, &fresh)==SQLITE_OK
         && prollyHashCompare(&fresh, pOut)==0 );
  }
#endif
  return rc;
}

/* The address chunkStorePutRefsBlob() would give the record. */
int chunkStoreRefsAddress(const u8 *pBlob, int nBlob, ProllyHash *pOut){
  return csRefsStore(0, pBlob, nBlob, pOut);
}

int chunkStoreGetRefsBlob(
  ChunkStore *cs, const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  return csSegGet(cs, CS_SEG_REFS, pHash, ppBlob, pnBlob);
}

/* A catalog is cut between table entries, after an entry whose name says
** so. The header is a segment of its own, so every other segment is whole
** entries and a reader can follow their table roots without the rest. A
** table's own change never moves a cut. */
static int csCatalogStore(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  const u8 *pEntries = 0, *q, *pEnd = pBlob + nBlob, *pSeg;
  ProllyHash *aHash = 0;
  u32 *aSize = 0;
  u8 *aBuf = 0;
  int iFormat = 0, nTables = 0, n = 0, i, nIn = 0, nMaxSeg = 0, rc = SQLITE_OK;

  if( nBlob<=CS_SEG_INLINE_MAX
   || !catalogParseHeaderEx(pBlob, nBlob, &iFormat, &nTables, &pEntries)
   || iFormat!=CATALOG_FORMAT_V6 ){
    return csSegPutChunk(cs, pBlob, nBlob, pOut);
  }
  q = pSeg = pEntries;
  for(i=0; i<nTables; i++){
    CatalogRawEntry e;
    const u8 *pStart = q;
    if( !catalogReadEntry(&q, pEnd, iFormat, &e) ) break;
    if( (int)(q-pStart)>nMaxSeg ) nMaxSeg = (int)(q-pStart);
  }
  if( i!=nTables || q!=pEnd ){
    return csSegPutChunk(cs, pBlob, nBlob, pOut);
  }
  nMaxSeg *= CS_CAT_SEG_MAX;
  if( nMaxSeg<(int)(pEntries-pBlob) ) nMaxSeg = (int)(pEntries-pBlob);
  aHash = sqlite3_malloc64(((sqlite3_uint64)nTables+2)*sizeof(*aHash));
  aSize = sqlite3_malloc64(((sqlite3_uint64)nTables+2)*sizeof(*aSize));
  aBuf = sqlite3_malloc64((sqlite3_uint64)CS_SEG_HDR + nMaxSeg);
  if( !aHash || !aSize || !aBuf ) rc = SQLITE_NOMEM;
  if( rc==SQLITE_OK ){
    aSize[n] = (u32)(pEntries - pBlob);
    rc = csSegPutLeaf(cs, CS_SEG_CATALOG, CS_SEG_PART_HEADER, aBuf, pBlob,
                      (int)aSize[n], &aHash[n]);
    n++;
  }
  q = pEntries;
  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    CatalogRawEntry e;
    u32 h = 2166136261u;
    int k;
    catalogReadEntry(&q, pEnd, iFormat, &e);
    for(k=0; k<e.nName; k++) h = (h ^ e.pName[k]) * 16777619u;
    nIn++;
    if( i==nTables-1 || nIn>=CS_CAT_SEG_MAX
     || (nIn>=CS_CAT_SEG_MIN && ((h>>8) & CS_CAT_SEG_CUT)==0) ){
      aSize[n] = (u32)(q - pSeg);
      rc = csSegPutLeaf(cs, CS_SEG_CATALOG, CS_SEG_PART_DATA, aBuf, pSeg,
                        (int)aSize[n], &aHash[n]);
      n++;
      pSeg = q;
      nIn = 0;
    }
  }
  if( rc==SQLITE_OK ){
    rc = csSegPutTree(cs, CS_SEG_CATALOG, aHash, aSize, n, pOut);
  }
  sqlite3_free(aHash);
  sqlite3_free(aSize);
  sqlite3_free(aBuf);
  return rc;
}

int chunkStorePutCatalog(
  ChunkStore *cs, const u8 *pBlob, int nBlob, ProllyHash *pOut
){
  return csCatalogStore(cs, pBlob, nBlob, pOut);
}

/* The address chunkStorePutCatalog() would give the catalog. */
int chunkStoreCatalogAddress(const u8 *pBlob, int nBlob, ProllyHash *pOut){
  return csCatalogStore(0, pBlob, nBlob, pOut);
}

/* The last few segmented catalogs put back together. A command reads the
** same catalog several times over, and each read would otherwise fetch
** every segment again. An address never names different bytes, so an entry
** is never stale. */
#define CS_CAT_CACHE_SLOTS 4
typedef struct CsCatalogSegCache CsCatalogSegCache;
struct CsCatalogSegCache {
  int iNext;
  struct {
    ProllyHash hash;
    u8 *pBlob;
    int nBlob;
  } a[CS_CAT_CACHE_SLOTS];
};

void chunkStoreCatalogSegCacheFree(ChunkStore *cs){
  CsCatalogSegCache *p = (CsCatalogSegCache*)cs->pCatalogSegCache;
  int i;
  if( !p ) return;
  for(i=0; i<CS_CAT_CACHE_SLOTS; i++) sqlite3_free(p->a[i].pBlob);
  sqlite3_free(p);
  cs->pCatalogSegCache = 0;
}

int chunkStoreGetCatalog(
  ChunkStore *cs, const ProllyHash *pHash, u8 **ppBlob, int *pnBlob
){
  CsCatalogSegCache *p = (CsCatalogSegCache*)cs->pCatalogSegCache;
  u8 *pCopy;
  int i, rc;

  for(i=0; p && i<CS_CAT_CACHE_SLOTS; i++){
    if( p->a[i].pBlob && prollyHashCompare(&p->a[i].hash, pHash)==0 ){
      pCopy = sqlite3_malloc(p->a[i].nBlob);
      if( !pCopy ) return SQLITE_NOMEM;
      memcpy(pCopy, p->a[i].pBlob, p->a[i].nBlob);
      *ppBlob = pCopy;
      *pnBlob = p->a[i].nBlob;
      return SQLITE_OK;
    }
  }
  rc = csSegGet(cs, CS_SEG_CATALOG, pHash, ppBlob, pnBlob);
  if( rc!=SQLITE_OK || *pnBlob<=CS_SEG_INLINE_MAX ) return rc;
  if( !p ){
    p = sqlite3_malloc(sizeof(*p));
    if( !p ) return SQLITE_OK;
    memset(p, 0, sizeof(*p));
    cs->pCatalogSegCache = p;
  }
  pCopy = sqlite3_malloc(*pnBlob);
  if( pCopy ){
    i = p->iNext;
    p->iNext = (i+1) % CS_CAT_CACHE_SLOTS;
    sqlite3_free(p->a[i].pBlob);
    memcpy(pCopy, *ppBlob, *pnBlob);
    p->a[i].hash = *pHash;
    p->a[i].pBlob = pCopy;
    p->a[i].nBlob = *pnBlob;
  }
  return SQLITE_OK;
}

#endif /* DOLTLITE_PROLLY */
