#ifdef DOLTLITE_PROLLY

#include "prolly_overflow.h"

#include <string.h>

/* The fourth byte of an index chunk is its height: 1 when its children are
** data chunks. */
static const u8 aOverflowData[PROLLY_OVERFLOW_HDR] = {'D','B','D',1};
static const u8 aOverflowIndex[PROLLY_OVERFLOW_HDR-1] = {'D','B','I'};

int prollyOverflowIsDataChunk(const u8 *pData, int nData){
  return nData>PROLLY_OVERFLOW_HDR
      && nData<=PROLLY_OVERFLOW_HDR+PROLLY_OVERFLOW_CHUNK
      && memcmp(pData, aOverflowData, PROLLY_OVERFLOW_HDR)==0;
}

int prollyOverflowIsIndexChunk(const u8 *pData, int nData){
  int nBody = nData - PROLLY_OVERFLOW_HDR;
  return nBody>=PROLLY_HASH_SIZE
      && nBody<=PROLLY_OVERFLOW_FANOUT*PROLLY_HASH_SIZE
      && nBody%PROLLY_HASH_SIZE==0
      && memcmp(pData, aOverflowIndex, PROLLY_OVERFLOW_HDR-1)==0
      && pData[PROLLY_OVERFLOW_HDR-1]>=1
      && pData[PROLLY_OVERFLOW_HDR-1]<=PROLLY_OVERFLOW_MAX_HEIGHT;
}

static int overflowGetVarint(const u8 *p, const u8 *pEnd, u64 *pOut){
  u64 v = 0;
  int i;
  for(i=0; i<9 && p+i<pEnd; i++){
    if( i==8 ){
      *pOut = (v<<8) | p[i];
      return 9;
    }
    v = (v<<7) | (p[i] & 0x7f);
    if( (p[i] & 0x80)==0 ){
      *pOut = v;
      return i+1;
    }
  }
  return 0;
}

int prollyOverflowParse(const u8 *pVal, int nVal, ProllyOverflowRef *pRef){
  const u8 *p = pVal + 2;
  const u8 *pEnd = pVal + nVal;
  u64 nTotal, nLocal;
  int n;
  if( nVal<2 || pVal[0]!=0 || pVal[1]!=PROLLY_OVERFLOW_KIND_TAIL ){
    return SQLITE_CORRUPT;
  }
  n = overflowGetVarint(p, pEnd, &nTotal);
  if( n==0 ) return SQLITE_CORRUPT;
  p += n;
  n = overflowGetVarint(p, pEnd, &nLocal);
  if( n==0 ) return SQLITE_CORRUPT;
  p += n;
  if( nTotal>(u64)0x7fffffff || nLocal>nTotal
   || (u64)(pEnd-p)!=nLocal+PROLLY_HASH_SIZE ){
    return SQLITE_CORRUPT;
  }
  pRef->nTotal = (i64)nTotal;
  pRef->nLocal = (int)nLocal;
  pRef->pLocal = p;
  memcpy(pRef->tail.data, p+nLocal, PROLLY_HASH_SIZE);
  if( (nLocal==nTotal)!=prollyHashIsEmpty(&pRef->tail) ) return SQLITE_CORRUPT;
  return SQLITE_OK;
}

/* The local part ends on a field boundary when it can, so a change to the
** fields kept in the leaf leaves the tail, and its address, as they were. */
static int overflowLocalSize(const u8 *pVal, int nVal){
  static const u8 aLen[12] = {0,1,2,3,4,6,8,8,0,0,0,0};
  u64 nHdr, t;
  int i, off;
  i = overflowGetVarint(pVal, pVal+nVal, &nHdr);
  if( i==0 || nHdr<(u64)i || nHdr>(u64)nVal
   || nHdr>(u64)PROLLY_OVERFLOW_LOCAL ){
    return PROLLY_OVERFLOW_LOCAL;
  }
  off = (int)nHdr;
  while( i<(int)nHdr ){
    u64 len;
    int n = overflowGetVarint(pVal+i, pVal+nHdr, &t);
    if( n==0 ) break;
    i += n;
    len = t<12 ? aLen[t] : (t-12)/2;
    if( len>(u64)(PROLLY_OVERFLOW_LOCAL-off) ) break;
    off += (int)len;
  }
  return off;
}

static void overflowSource(
  const u8 *pVal, int nVal, i64 off, int n, u8 *pOut
){
  int nCopy = off<nVal ? (int)MIN((i64)n, (i64)nVal-off) : 0;
  if( nCopy>0 ) memcpy(pOut, pVal+off, nCopy);
  if( nCopy<n ) memset(pOut+nCopy, 0, n-nCopy);
}

int prollyOverflowEncode(
  ChunkStore *cs,
  const u8 *pVal, int nVal,
  i64 nZeroTail,
  int bRecord,
  u8 **ppOut, int *pnOut
){
  i64 nTotal = (i64)nVal + nZeroTail;
  i64 nTail, nLeaf, nBuf, i, n;
  int nLocal;
  int bZero = 0;
  int rc = SQLITE_OK;
  ProllyHash zero;
  ProllyHash *aHash = 0;
  u8 *pBuf = 0;
  u8 *pOut, *q;

  *ppOut = 0;
  *pnOut = 0;
  if( !prollyOverflowNeeded(pVal, nVal, nZeroTail) ) return SQLITE_OK;
  if( nTotal>(i64)0x7fffffff ) return SQLITE_TOOBIG;

  /* The VDBE reads a record's header size from the local part, so that is
  ** never empty. A short value is here only to be marked and stays whole. */
  if( nTotal<=PROLLY_OVERFLOW_THRESHOLD ){
    nLocal = (int)nTotal;
  }else{
    nLocal = bRecord ? overflowLocalSize(pVal, nVal) : PROLLY_OVERFLOW_LOCAL;
  }
  nTail = nTotal - nLocal;
  nLeaf = (nTail + PROLLY_OVERFLOW_CHUNK - 1) / PROLLY_OVERFLOW_CHUNK;

  aHash = sqlite3_malloc64((nLeaf+1) * sizeof(ProllyHash));
  /* A zeroblob's tail costs neither the buffer nor the bytes in the file. */
  nBuf = nLocal<nVal ? PROLLY_OVERFLOW_CHUNK
       : (i64)MIN(nLeaf, (i64)PROLLY_OVERFLOW_FANOUT)*PROLLY_HASH_SIZE;
  pBuf = sqlite3_malloc64(PROLLY_OVERFLOW_HDR + nBuf);
  if( !aHash || !pBuf ){
    rc = SQLITE_NOMEM;
    goto encode_done;
  }
  for(i=0; i<nLeaf && rc==SQLITE_OK; i++){
    i64 off = nLocal + i*PROLLY_OVERFLOW_CHUNK;
    int nChunk = (int)MIN((i64)PROLLY_OVERFLOW_CHUNK, nTotal-off);
    if( off>=nVal ){
      if( nChunk==PROLLY_OVERFLOW_CHUNK && bZero ){
        aHash[i] = zero;
        continue;
      }
      rc = chunkStorePutSparse(cs, aOverflowData, PROLLY_OVERFLOW_HDR,
                               nChunk, &aHash[i]);
      if( nChunk==PROLLY_OVERFLOW_CHUNK ){
        zero = aHash[i];
        bZero = 1;
      }
      continue;
    }
    memcpy(pBuf, aOverflowData, PROLLY_OVERFLOW_HDR);
    overflowSource(pVal, nVal, off, nChunk, pBuf+PROLLY_OVERFLOW_HDR);
    rc = chunkStorePut(cs, pBuf, PROLLY_OVERFLOW_HDR+nChunk, &aHash[i]);
  }
  memcpy(pBuf, aOverflowIndex, PROLLY_OVERFLOW_HDR-1);
  pBuf[PROLLY_OVERFLOW_HDR-1] = 0;
  for(n=nLeaf; n>1 && rc==SQLITE_OK; ){
    i64 nOut = 0;
    pBuf[PROLLY_OVERFLOW_HDR-1]++;
    for(i=0; i<n && rc==SQLITE_OK; i+=PROLLY_OVERFLOW_FANOUT){
      int k = (int)MIN((i64)PROLLY_OVERFLOW_FANOUT, n-i);
      memcpy(pBuf+PROLLY_OVERFLOW_HDR, &aHash[i], k*sizeof(ProllyHash));
      rc = chunkStorePut(cs, pBuf,
                         PROLLY_OVERFLOW_HDR + k*(int)sizeof(ProllyHash),
                         &aHash[nOut++]);
    }
    n = nOut;
  }
  if( rc!=SQLITE_OK ) goto encode_done;

  pOut = sqlite3_malloc(2 + 9 + 9 + nLocal + PROLLY_HASH_SIZE);
  if( !pOut ){
    rc = SQLITE_NOMEM;
    goto encode_done;
  }
  q = pOut;
  *q++ = 0;
  *q++ = PROLLY_OVERFLOW_KIND_TAIL;
  q += sqlite3PutVarint(q, (u64)nTotal);
  q += sqlite3PutVarint(q, (u64)nLocal);
  overflowSource(pVal, nVal, 0, nLocal, q);
  q += nLocal;
  if( nLeaf>0 ){
    memcpy(q, aHash[0].data, PROLLY_HASH_SIZE);
  }else{
    memset(q, 0, PROLLY_HASH_SIZE);
  }
  q += PROLLY_HASH_SIZE;
  *ppOut = pOut;
  *pnOut = (int)(q - pOut);

encode_done:
  sqlite3_free(aHash);
  sqlite3_free(pBuf);
  return rc;
}

/* One data chunk per slot, placed by its address. Chunks are immutable, so
** an entry is never stale; a newer chunk for the same slot replaces it. The
** node cache does not hold these, and without this an index stored as
** medium-sized blobs, as FTS5's is, reads the file on every probe. */
typedef struct OverflowCacheSlot OverflowCacheSlot;
struct OverflowCacheSlot {
  ProllyHash hash;
  u8 *pData;
  int nData;
};

static OverflowCacheSlot *overflowCacheSlot(
  ChunkStore *cs, const ProllyHash *pHash, int bCreate
){
  OverflowCacheSlot *a = (OverflowCacheSlot*)cs->pOverflowCache;
  u32 i;
  if( !a ){
    if( !bCreate ) return 0;
    sqlite3BeginBenignMalloc();
    a = sqlite3MallocZero(
        PROLLY_OVERFLOW_CACHE_SLOTS * sizeof(OverflowCacheSlot));
    sqlite3EndBenignMalloc();
    if( !a ) return 0;
    cs->pOverflowCache = a;
  }
  memcpy(&i, pHash->data, sizeof(i));
  return &a[i % PROLLY_OVERFLOW_CACHE_SLOTS];
}

void prollyOverflowCacheFree(ChunkStore *cs){
  OverflowCacheSlot *a = (OverflowCacheSlot*)cs->pOverflowCache;
  int i;
  if( !a ) return;
  for(i=0; i<PROLLY_OVERFLOW_CACHE_SLOTS; i++) sqlite3_free(a[i].pData);
  sqlite3_free(a);
  cs->pOverflowCache = 0;
}

i64 prollyOverflowCacheBytes(ChunkStore *cs){
  OverflowCacheSlot *a = (OverflowCacheSlot*)cs->pOverflowCache;
  i64 n = 0;
  int i;
  if( !a ) return 0;
  for(i=0; i<PROLLY_OVERFLOW_CACHE_SLOTS; i++) n += a[i].nData;
  return n;
}

/* nSpan is what a full subtree at this height holds and nSub what this one
** does; only the last subtree at each height is short. */
static int overflowReadNode(
  ChunkStore *cs,
  const ProllyHash *pHash,
  int height,
  i64 nSpan,
  i64 nSub,
  i64 off,
  i64 amt,
  u8 *pBuf
){
  u8 *pData = 0;
  int nData = 0;
  int rc;
  if( height==0 ){
    OverflowCacheSlot *pSlot = overflowCacheSlot(cs, pHash, 0);
    if( pSlot && pSlot->pData
     && memcmp(pSlot->hash.data, pHash->data, PROLLY_HASH_SIZE)==0 ){
      if( pSlot->nData!=PROLLY_OVERFLOW_HDR+nSub ) return SQLITE_CORRUPT;
      memcpy(pBuf, pSlot->pData+PROLLY_OVERFLOW_HDR+off, (size_t)amt);
      return SQLITE_OK;
    }
  }
  rc = chunkStoreGet(cs, pHash, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;
  if( height==0 ){
    if( !prollyOverflowIsDataChunk(pData, nData)
     || nData!=PROLLY_OVERFLOW_HDR+nSub ){
      rc = SQLITE_CORRUPT;
    }else{
      OverflowCacheSlot *pSlot = overflowCacheSlot(cs, pHash, 1);
      memcpy(pBuf, pData+PROLLY_OVERFLOW_HDR+off, (size_t)amt);
      if( pSlot ){
        sqlite3_free(pSlot->pData);
        pSlot->hash = *pHash;
        pSlot->pData = pData;
        pSlot->nData = nData;
        return SQLITE_OK;
      }
    }
  }else{
    i64 nChildSpan = nSpan / PROLLY_OVERFLOW_FANOUT;
    i64 nChild = (nSub + nChildSpan - 1) / nChildSpan;
    i64 i = off / nChildSpan;
    if( !prollyOverflowIsIndexChunk(pData, nData)
     || pData[PROLLY_OVERFLOW_HDR-1]!=height
     || nData!=PROLLY_OVERFLOW_HDR+nChild*PROLLY_HASH_SIZE ){
      rc = SQLITE_CORRUPT;
    }
    for(; rc==SQLITE_OK && amt>0; i++){
      ProllyHash child;
      i64 nChildSub = MIN(nChildSpan, nSub - i*nChildSpan);
      i64 childOff = off - i*nChildSpan;
      i64 n = MIN(amt, nChildSub - childOff);
      memcpy(child.data, pData+PROLLY_OVERFLOW_HDR+i*PROLLY_HASH_SIZE,
             PROLLY_HASH_SIZE);
      rc = overflowReadNode(cs, &child, height-1, nChildSpan, nChildSub,
                            childOff, n, pBuf);
      pBuf += n;
      off += n;
      amt -= n;
    }
  }
  sqlite3_free(pData);
  return rc;
}

int prollyOverflowRead(
  ChunkStore *cs,
  const ProllyOverflowRef *pRef,
  i64 offset,
  i64 amt,
  u8 *pBuf
){
  i64 nTail = pRef->nTotal - pRef->nLocal;
  i64 nSpan = PROLLY_OVERFLOW_CHUNK;
  int height = 0;
  if( offset<0 || amt<0 || offset+amt>pRef->nTotal ) return SQLITE_CORRUPT;
  if( offset<pRef->nLocal ){
    i64 n = MIN(amt, pRef->nLocal-offset);
    memcpy(pBuf, pRef->pLocal+offset, (size_t)n);
    pBuf += n;
    offset += n;
    amt -= n;
  }
  if( amt==0 ) return SQLITE_OK;
  while( nSpan<nTail ){
    nSpan *= PROLLY_OVERFLOW_FANOUT;
    height++;
  }
  return overflowReadNode(cs, &pRef->tail, height, nSpan, nTail,
                          offset-pRef->nLocal, amt, pBuf);
}

int prollyOverflowResolve(
  ChunkStore *cs,
  const u8 *pVal, int nVal,
  const u8 **ppOut, int *pnOut,
  u8 **ppFree
){
  ProllyOverflowRef ref;
  u8 *pOut;
  int rc;
  *ppFree = 0;
  if( !prollyValueIsOverflow(pVal, nVal) ){
    *ppOut = pVal;
    *pnOut = nVal;
    return SQLITE_OK;
  }
  *ppOut = 0;
  *pnOut = 0;
  rc = prollyOverflowParse(pVal, nVal, &ref);
  if( rc!=SQLITE_OK ) return rc;
  pOut = sqlite3_malloc64((u64)ref.nTotal + PROLLY_OVERFLOW_PAD);
  if( !pOut ) return SQLITE_NOMEM;
  rc = prollyOverflowRead(cs, &ref, 0, ref.nTotal, pOut);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pOut);
    return rc;
  }
  memset(pOut+ref.nTotal, 0, PROLLY_OVERFLOW_PAD);
  *ppOut = *ppFree = pOut;
  *pnOut = (int)ref.nTotal;
  return SQLITE_OK;
}

#endif
