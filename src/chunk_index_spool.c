#ifdef DOLTLITE_PROLLY

#include "chunk_store_int.h"

#define CS_SPOOL_BUFFER 8192
#define CS_SPOOL_MEM_MAX 262144
#define CS_SPOOL_BLOCK 128
#define CS_SPOOL_CACHE (CS_SPOOL_BUFFER/CS_SPOOL_BLOCK)

struct ChunkIndexSpool {
  sqlite3_vfs *pVfs;
  sqlite3_file *pFile;
  i64 iWrite;
  i64 iRun;
  int nRun;
  int nRunEntry;
  int nBuffer;
  int nBufferAlloc;
  int nMemCap;
  int nEntry;
  int ready;
#ifdef SQLITE_TEST
  int nSpoolLimit;
#endif
  ProllyHash *aFence;
  int nFence;
  int nFenceStep;
  ProllyHash last;
  int aCache[CS_SPOOL_CACHE];
  ChunkIndexEntry *aBuffer;
};

typedef struct CsSpoolReader CsSpoolReader;
struct CsSpoolReader {
  sqlite3_file *pFile;
  i64 iRead;
  int nLeft;
  int i;
  int n;
  ChunkIndexEntry a[CS_SPOOL_BLOCK];
};

static int csSpoolOpen(sqlite3_vfs *pVfs, sqlite3_file **ppFile){
  return sqlite3OsOpenMalloc(pVfs, 0, ppFile,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_EXCLUSIVE
      | SQLITE_OPEN_DELETEONCLOSE | SQLITE_OPEN_TRANSIENT_DB, 0);
}

void csIndexSpoolFree(ChunkIndexSpool *p){
  if( !p ) return;
  if( p->pFile ) sqlite3OsCloseFree(p->pFile);
  sqlite3_free(p->aFence);
  sqlite3_free(p->aBuffer);
  sqlite3_free(p);
}

static int csIndexSpoolInitCap(
  sqlite3_vfs *pVfs,
  int nInitAlloc,
  int nMemCap,
  ChunkIndexSpool **pp
){
  ChunkIndexSpool *p = sqlite3_malloc64(sizeof(*p));
  *pp = 0;
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  p->pVfs = pVfs;
  p->nMemCap = nMemCap;
  if( nInitAlloc>0 ){
    p->aBuffer = sqlite3_malloc64(
        (sqlite3_uint64)nInitAlloc * sizeof(ChunkIndexEntry));
    if( !p->aBuffer ){
      sqlite3_free(p);
      return SQLITE_NOMEM;
    }
    p->nBufferAlloc = nInitAlloc;
  }
#ifdef SQLITE_TEST
  p->nSpoolLimit = nMemCap;
  {
    const char *zLimit = getenv("DOLTLITE_INDEX_SPOOL_LIMIT");
    int nEnv;
    if( zLimit && sqlite3GetInt32(zLimit, &nEnv) && nEnv>=0 ){
      p->nSpoolLimit = MIN(nEnv, CS_SPOOL_BUFFER);
      p->nMemCap = p->nSpoolLimit>0 ? p->nSpoolLimit : CS_SPOOL_BUFFER;
    }
  }
#endif
  *pp = p;
  return SQLITE_OK;
}

int csIndexSpoolInit(sqlite3_vfs *pVfs, ChunkIndexSpool **pp){
  return csIndexSpoolInitCap(pVfs, CS_SPOOL_BUFFER, CS_SPOOL_BUFFER, pp);
}

static int csSpoolWrite(sqlite3_file *pFile, const void *data, i64 n, i64 offset){
  const u8 *a = data;
  while( n>0 ){
    int size = (int)MIN(n, (i64)65536);
    int rc = sqlite3OsWrite(pFile, a, size, offset);
    if( rc!=SQLITE_OK ) return rc;
    a += size;
    offset += size;
    n -= size;
  }
  return SQLITE_OK;
}

static int csSpoolHeader(sqlite3_file *pFile, i64 iOff, int n){
  u8 a[8];
  CS_WRITE_I64(a, n);
  return csSpoolWrite(pFile, a, sizeof(a), iOff);
}

#define CS_SPOOL_INSERTION_MAX 48

static SQLITE_INLINE int csSpoolHashCmpTail(
  const ProllyHash *a,
  const ProllyHash *b
){
  u64 wa = PROLLY_GET_BE64(a->data + 8);
  u64 wb = PROLLY_GET_BE64(b->data + 8);
  if( wa!=wb ) return wa<wb ? -1 : 1;
  {
    u32 ta = PROLLY_GET_BE32(a->data + 16);
    u32 tb = PROLLY_GET_BE32(b->data + 16);
    if( ta!=tb ) return ta<tb ? -1 : 1;
    return 0;
  }
}

static SQLITE_INLINE int csSpoolHashCmpFast(
  const ProllyHash *a,
  const ProllyHash *b
){
  u64 wa = PROLLY_GET_BE64(a->data);
  u64 wb = PROLLY_GET_BE64(b->data);
  if( wa!=wb ) return wa<wb ? -1 : 1;
  return csSpoolHashCmpTail(a, b);
}

static int csSpoolRecentCmp(const void *a, const void *b){
  const ChunkIndexEntry *ea = (const ChunkIndexEntry *)a;
  const ChunkIndexEntry *eb = (const ChunkIndexEntry *)b;
  int cmp = csSpoolHashCmpFast(&ea->hash, &eb->hash);
  if( cmp!=0 ) return cmp;
  if( ea->offset<eb->offset ) return -1;
  if( ea->offset>eb->offset ) return 1;
  return 0;
}

static void csSpoolSortInsertion(ChunkIndexEntry *a, int n){
  int i;
  for(i=1; i<n; i++){
    ChunkIndexEntry key = a[i];
    u64 k0 = PROLLY_GET_BE64(key.hash.data);
    int j = i - 1;
    while( j>=0 ){
      u64 j0 = PROLLY_GET_BE64(a[j].hash.data);
      if( j0<k0 ) break;
      if( j0==k0 ){
        int cmp = csSpoolHashCmpTail(&a[j].hash, &key.hash);
        if( cmp<0 || (cmp==0 && a[j].offset<=key.offset) ) break;
      }
      a[j+1] = a[j];
      j--;
    }
    a[j+1] = key;
  }
}

/* Second-pass MSB radix on hash.data[1] for oversized byte-0 buckets. */
static void csSpoolSortBucketByte1(
  const ChunkIndexEntry *aSrc,
  ChunkIndexEntry *aDst,
  int n
){
  int aCount[256];
  int aPos[256];
  int i, b, sum = 0;

  memset(aCount, 0, sizeof(aCount));
  for(i=0; i<n; i++){
    aCount[aSrc[i].hash.data[1]]++;
  }
  for(b=0; b<256; b++){
    aPos[b] = sum;
    sum += aCount[b];
  }
  for(i=0; i<n; i++){
    aDst[aPos[aSrc[i].hash.data[1]]++] = aSrc[i];
  }
  sum = 0;
  for(b=0; b<256; b++){
    int cnt = aCount[b];
    if( cnt>1 ){
      if( cnt<=CS_SPOOL_INSERTION_MAX ){
        csSpoolSortInsertion(aDst + sum, cnt);
      }else{
        qsort(aDst + sum, (size_t)cnt, sizeof(aDst[0]), csSpoolRecentCmp);
      }
    }
    sum += cnt;
  }
}

/* Adaptive 1-to-2-pass MSB radix sort + dedup keeping the highest offset on
** duplicate hashes. aTmp must have capacity for at least n entries. */
static int csSpoolRadixSortDedup(
  ChunkIndexEntry *a,
  ChunkIndexEntry *aTmp,
  int n
){
  int aCount[256];
  int aPos[256];
  int i, b, sum = 0, out = 0;

  memset(aCount, 0, sizeof(aCount));
  for(i=0; i<n; i++){
    aCount[a[i].hash.data[0]]++;
  }
  for(b=0; b<256; b++){
    aPos[b] = sum;
    sum += aCount[b];
  }
  for(i=0; i<n; i++){
    aTmp[aPos[a[i].hash.data[0]]++] = a[i];
  }
  sum = 0;
  for(b=0; b<256; b++){
    int cnt = aCount[b];
    if( cnt==0 ) continue;
    if( cnt==1 ){
      a[out++] = aTmp[sum];
    }else if( cnt<=CS_SPOOL_INSERTION_MAX ){
      ChunkIndexEntry *pB = aTmp + sum;
      csSpoolSortInsertion(pB, cnt);
      a[out++] = pB[0];
      for(i=1; i<cnt; i++){
        if( csSpoolHashCmpFast(&a[out-1].hash, &pB[i].hash)==0 ){
          a[out-1] = pB[i];
        }else{
          a[out++] = pB[i];
        }
      }
    }else{
      ChunkIndexEntry *pDst = a + sum;
      csSpoolSortBucketByte1(aTmp + sum, pDst, cnt);
      a[out++] = pDst[0];
      for(i=1; i<cnt; i++){
        if( csSpoolHashCmpFast(&a[out-1].hash, &pDst[i].hash)==0 ){
          a[out-1] = pDst[i];
        }else{
          a[out++] = pDst[i];
        }
      }
    }
    sum += cnt;
  }
  return out;
}

static int csSpoolSortDedupRecentWithScratch(
  ChunkIndexEntry *a,
  int n,
  ChunkIndexEntry *aScratch
){
  int i, out = 0;
  if( n<=1 ) return n;
  if( n<=CS_SPOOL_INSERTION_MAX ){
    csSpoolSortInsertion(a, n);
  }else if( aScratch ){
    return csSpoolRadixSortDedup(a, aScratch, n);
  }else{
    ChunkIndexEntry *aTmp;
    sqlite3BeginBenignMalloc();
    aTmp = sqlite3_malloc64((sqlite3_uint64)n * sizeof(ChunkIndexEntry));
    sqlite3EndBenignMalloc();
    if( aTmp ){
      out = csSpoolRadixSortDedup(a, aTmp, n);
      sqlite3_free(aTmp);
      return out;
    }
    qsort(a, (size_t)n, sizeof(a[0]), csSpoolRecentCmp);
  }
  for(i=0; i<n; i++){
    if( out>0 && csSpoolHashCmpFast(&a[out-1].hash, &a[i].hash)==0 ){
      out--;
    }
    a[out++] = a[i];
  }
  return out;
}

static int csSpoolSortDedupRecent(ChunkIndexEntry *a, int n){
  return csSpoolSortDedupRecentWithScratch(a, n, 0);
}

static int csSpoolSortDedup(ChunkIndexSpool *p){
  int i, n = p->nBuffer, nPrefix = 1, out = 0;
  if( n<=1 ) return n;
  while( nPrefix<n
      && csSpoolHashCmpFast(&p->aBuffer[nPrefix-1].hash,
                            &p->aBuffer[nPrefix].hash)<=0 ){
    nPrefix++;
  }
  if( nPrefix==n ){
    for(i=0; i<n; i++){
      if( out>0
       && csSpoolHashCmpFast(&p->aBuffer[out-1].hash,
                             &p->aBuffer[i].hash)==0 ){
        out--;
      }
      p->aBuffer[out++] = p->aBuffer[i];
    }
    return out;
  }
  /* Long sorted prefix (e.g. lazy checkpoint run) + small unsorted suffix
  ** (aRecent): sort only the suffix and 2-way merge backward in-place. */
  if( nPrefix>=1024 && (n - nPrefix)<=nPrefix ){
    int nTail = n - nPrefix;
    ChunkIndexEntry *aTail;
    sqlite3BeginBenignMalloc();
    aTail = sqlite3_malloc64((sqlite3_uint64)nTail * sizeof(ChunkIndexEntry));
    sqlite3EndBenignMalloc();
    if( aTail ){
      int nA = 0, nT, ia, it, dst;
      memcpy(aTail, &p->aBuffer[nPrefix],
             (size_t)nTail * sizeof(ChunkIndexEntry));
      nT = csSpoolSortDedupRecentWithScratch(aTail, nTail, &p->aBuffer[nPrefix]);
      for(i=0; i<nPrefix; i++){
        if( nA>0
         && csSpoolHashCmpFast(&p->aBuffer[nA-1].hash,
                               &p->aBuffer[i].hash)==0 ){
          nA--;
        }
        p->aBuffer[nA++] = p->aBuffer[i];
      }
      ia = nA - 1;
      it = nT - 1;
      dst = nA + nT - 1;
      while( ia>=0 && it>=0 ){
        int cmp = csSpoolHashCmpFast(&p->aBuffer[ia].hash, &aTail[it].hash);
        if( cmp>0 ){
          p->aBuffer[dst--] = p->aBuffer[ia--];
        }else if( cmp<0 ){
          p->aBuffer[dst--] = aTail[it--];
        }else{
          p->aBuffer[dst--] = aTail[it--];
          ia--;
        }
      }
      while( it>=0 ){
        p->aBuffer[dst--] = aTail[it--];
      }
      sqlite3_free(aTail);
      if( ia>=0 ){
        int nRight = (nA + nT) - (dst + 1);
        if( dst!=ia && nRight>0 ){
          memmove(&p->aBuffer[ia + 1], &p->aBuffer[dst + 1],
                  (size_t)nRight * sizeof(ChunkIndexEntry));
        }
        out = (ia + 1) + nRight;
      }else{
        out = (nA + nT) - (dst + 1);
        if( dst + 1>0 && out>0 ){
          memmove(&p->aBuffer[0], &p->aBuffer[dst + 1],
                  (size_t)out * sizeof(ChunkIndexEntry));
        }
      }
      return out;
    }
  }
  return csSpoolSortDedupRecent(p->aBuffer, n);
}

static int csSpoolFlush(ChunkIndexSpool *p){
  int n;
  int rc;
  if( p->nBuffer==0 ) return SQLITE_OK;
  if( !p->pFile ){
    rc = csSpoolOpen(p->pVfs, &p->pFile);
    if( rc!=SQLITE_OK ) return rc;
  }
  n = csSpoolSortDedup(p);
  if( p->nRun==0 || prollyHashCompare(&p->last, &p->aBuffer[0].hash)>=0 ){
    p->iRun = p->iWrite;
    p->iWrite += 8;
    p->nRunEntry = 0;
    p->nRun++;
  }
  rc = csSpoolWrite(p->pFile, p->aBuffer,
                    (i64)n*(i64)sizeof(p->aBuffer[0]), p->iWrite);
  if( rc!=SQLITE_OK ) return rc;
  p->iWrite += (i64)n*sizeof(p->aBuffer[0]);
  p->nRunEntry += n;
  rc = csSpoolHeader(p->pFile, p->iRun, p->nRunEntry);
  p->last = p->aBuffer[n-1].hash;
  p->nBuffer = 0;
  return rc;
}

int csIndexSpoolAdd(void *pCtx, const ChunkIndexEntry *e){
  ChunkIndexSpool *p = pCtx;
  int nLim = p->nBufferAlloc;
  assert( !p->ready );
  if( p->nEntry==INT_MAX ) return SQLITE_TOOBIG;
#ifdef SQLITE_TEST
  if( p->nSpoolLimit>0 && p->nSpoolLimit<nLim ) nLim = p->nSpoolLimit;
#endif
  if( p->nBuffer==nLim ){
    int bGrew = 0;
    if( p->nRun==0 && p->nBufferAlloc<p->nMemCap
#ifdef SQLITE_TEST
     && p->nSpoolLimit>p->nBufferAlloc
#endif
    ){
      int nCap = p->nMemCap;
      int nNew;
      ChunkIndexEntry *aNew;
#ifdef SQLITE_TEST
      if( p->nSpoolLimit>0 && p->nSpoolLimit<nCap ) nCap = p->nSpoolLimit;
#endif
      nNew = p->nBufferAlloc ? p->nBufferAlloc*2 : CS_SPOOL_BUFFER;
      if( nNew>nCap ) nNew = nCap;
      sqlite3BeginBenignMalloc();
      aNew = sqlite3_realloc64(p->aBuffer,
          (sqlite3_uint64)nNew * sizeof(ChunkIndexEntry));
      sqlite3EndBenignMalloc();
      if( aNew ){
        p->aBuffer = aNew;
        p->nBufferAlloc = nNew;
        bGrew = 1;
      }
    }
    if( !bGrew ){
      int rc = csSpoolFlush(p);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  p->nEntry++;
  p->aBuffer[p->nBuffer++] = *e;
  return SQLITE_OK;
}

static int csSpoolReaderInit(CsSpoolReader *p, sqlite3_file *pFile, i64 *piOff){
  u8 a[8];
  i64 n;
  int rc;
  memset(p, 0, sizeof(*p));
  p->pFile = pFile;
  rc = sqlite3OsRead(pFile, a, sizeof(a), *piOff);
  if( rc!=SQLITE_OK ) return rc;
  n = CS_READ_I64(a);
  if( n<=0 || n>INT_MAX ) return SQLITE_CORRUPT;
  p->nLeft = (int)n;
  p->iRead = *piOff+8;
  *piOff = p->iRead+n*sizeof(ChunkIndexEntry);
  return SQLITE_OK;
}

static int csSpoolPeek(CsSpoolReader *p, ChunkIndexEntry **pp){
  int rc;
  *pp = 0;
  if( p->i==p->n ){
    if( p->nLeft==0 ) return SQLITE_OK;
    p->n = MIN(p->nLeft, CS_SPOOL_BLOCK);
    rc = sqlite3OsRead(p->pFile, p->a, p->n*sizeof(p->a[0]), p->iRead);
    if( rc!=SQLITE_OK ) return rc;
    p->iRead += (i64)p->n*sizeof(p->a[0]);
    p->nLeft -= p->n;
    p->i = 0;
  }
  *pp = &p->a[p->i];
  return SQLITE_OK;
}

int csIndexSpoolFinish(ChunkIndexSpool *p){
  int rc, i;
  if( p->ready ) return SQLITE_OK;
  if( p->nRun==0
#ifdef SQLITE_TEST
   && p->nSpoolLimit>0
#endif
  ){
    p->nEntry = csSpoolSortDedup(p);
    p->nBuffer = p->nEntry;
    p->ready = 1;
    return SQLITE_OK;
  }
  rc = csSpoolFlush(p);
  if( rc!=SQLITE_OK ) return rc;
  while( p->nRun>1 ){
    sqlite3_file *pOut = 0;
    i64 iRead = 0, iWrite = 0;
    int nRun = 0;
    rc = csSpoolOpen(p->pVfs, &pOut);
    if( rc!=SQLITE_OK ) return rc;
    for(i=0; rc==SQLITE_OK && i<p->nRun; i+=2){
      CsSpoolReader a, b;
      i64 iHeader = iWrite;
      int nOut = 0, nBuffer = 0;
      memset(&b, 0, sizeof(b));
      rc = csSpoolReaderInit(&a, p->pFile, &iRead);
      if( rc==SQLITE_OK && i+1<p->nRun ){
        rc = csSpoolReaderInit(&b, p->pFile, &iRead);
      }
      iWrite += 8;
      while( rc==SQLITE_OK ){
        ChunkIndexEntry *ea, *eb, *e;
        rc = csSpoolPeek(&a, &ea);
        if( rc==SQLITE_OK ) rc = csSpoolPeek(&b, &eb);
        if( rc!=SQLITE_OK || (!ea && !eb) ) break;
        if( !eb || (ea && csIndexEntryCmp(ea, eb)<0) ){
          e = ea;
          a.i++;
        }else{
          if( ea && csIndexEntryCmp(ea, eb)==0 ) a.i++;
          e = eb;
          b.i++;
        }
        p->aBuffer[nBuffer++] = *e;
        nOut++;
        if( nBuffer==CS_SPOOL_BUFFER ){
          rc = csSpoolWrite(pOut, p->aBuffer,
                              nBuffer*sizeof(*e), iWrite);
          iWrite += (i64)nBuffer*sizeof(*e);
          nBuffer = 0;
        }
      }
      if( rc==SQLITE_OK && nBuffer>0 ){
        rc = csSpoolWrite(pOut, p->aBuffer,
                            nBuffer*sizeof(ChunkIndexEntry), iWrite);
        iWrite += (i64)nBuffer*sizeof(ChunkIndexEntry);
      }
      if( rc==SQLITE_OK ) rc = csSpoolHeader(pOut, iHeader, nOut);
      nRun++;
    }
    if( rc!=SQLITE_OK ){
      sqlite3OsCloseFree(pOut);
      return rc;
    }
    sqlite3OsCloseFree(p->pFile);
    p->pFile = pOut;
    p->iWrite = iWrite;
    p->nRun = nRun;
  }
  p->nEntry = p->nRun ? (int)((p->iWrite-8)/sizeof(ChunkIndexEntry)) : 0;
  for(i=0; i<CS_SPOOL_CACHE; i++) p->aCache[i] = -1;
  p->ready = 1;
  return SQLITE_OK;
}

static int csSpoolInitFences(ChunkIndexSpool *p){
  if( p->nEntry>0 ){
    int nBlock = (p->nEntry-1)/CS_SPOOL_BLOCK+1;
    int i, rc;
    p->nFenceStep = ((nBlock-1)/CS_SPOOL_BUFFER+1)*CS_SPOOL_BLOCK;
    p->nFence = (p->nEntry-1)/p->nFenceStep+1;
    p->aFence = sqlite3_malloc64((sqlite3_uint64)p->nFence*sizeof(ProllyHash));
    if( !p->aFence ) return SQLITE_NOMEM;
    for(i=0; i<p->nFence; i++){
      i64 off = 8+(i64)i*p->nFenceStep*sizeof(ChunkIndexEntry);
      rc = sqlite3OsRead(p->pFile, &p->aFence[i], sizeof(ProllyHash), off);
      if( rc!=SQLITE_OK ){
        sqlite3_free(p->aFence);
        p->aFence = 0;
        return rc;
      }
    }
  }
  return SQLITE_OK;
}

int csIndexSpoolCount(const ChunkIndexSpool *p){
  return p->nEntry;
}

int csIndexSpoolGet(ChunkIndexSpool *p, int i, ChunkIndexEntry *e){
  int block;
  int slot;
  int first;
  ChunkIndexEntry *a;
  assert( p->ready );
  if( i<0 || i>=p->nEntry ) return SQLITE_CORRUPT;
  if( !p->pFile ){
    *e = p->aBuffer[i];
    return SQLITE_OK;
  }
  block = i/CS_SPOOL_BLOCK;
  slot = block%CS_SPOOL_CACHE;
  first = block*CS_SPOOL_BLOCK;
  a = &p->aBuffer[slot*CS_SPOOL_BLOCK];
  if( p->aCache[slot]!=block ){
    int n = MIN(p->nEntry-first, CS_SPOOL_BLOCK);
    int rc;
    p->aCache[slot] = -1;
    rc = sqlite3OsRead(p->pFile, a, n*sizeof(*a), 8+(i64)first*sizeof(*a));
    if( rc!=SQLITE_OK ) return rc;
    p->aCache[slot] = block;
  }
  *e = a[i-first];
  return SQLITE_OK;
}

int csIndexSpoolFind(ChunkIndexSpool *p, const ProllyHash *h, int *pi){
  int lo = 0, hi;
  assert( p->ready );
  *pi = -1;
  if( !p->pFile ){
    hi = p->nEntry - 1;
    while( lo<=hi ){
      int mid = lo + (hi - lo)/2;
      int cmp = prollyHashCompare(&p->aBuffer[mid].hash, h);
      if( cmp==0 ){
        *pi = mid;
        break;
      }
      if( cmp<0 ) lo = mid + 1;
      else hi = mid - 1;
    }
    return SQLITE_OK;
  }
  if( !p->aFence ){
    int rc = csSpoolInitFences(p);
    if( rc!=SQLITE_OK ) return rc;
  }
  hi = p->nFence-1;
  while( lo<=hi ){
    int mid = lo+(hi-lo)/2;
    if( prollyHashCompare(&p->aFence[mid], h)<=0 ) lo = mid+1;
    else hi = mid-1;
  }
  if( hi<0 ) return SQLITE_OK;
  lo = hi*p->nFenceStep;
  hi = lo+MIN(p->nEntry-lo, p->nFenceStep)-1;
  while( lo<=hi ){
    int mid = lo+(hi-lo)/2;
    ChunkIndexEntry e;
    int cmp;
    int rc = csIndexSpoolGet(p, mid, &e);
    if( rc!=SQLITE_OK ) return rc;
    cmp = prollyHashCompare(&e.hash, h);
    if( cmp==0 ){
      *pi = mid;
      break;
    }
    if( cmp<0 ) lo = mid+1;
    else hi = mid-1;
  }
  return SQLITE_OK;
}

static int csIndexSpoolVisitFrom(
  ChunkStore *cs,
  i64 iFrom,
  int nMemCap,
  ChunkIndexSpool **pp
){
  ChunkIndexSpool *p = 0;
  int rc, i;
  *pp = 0;
  rc = csIndexSpoolInitCap(cs->file.pVfs, CS_SPOOL_BUFFER, nMemCap, &p);
  if( rc==SQLITE_OK ) rc = csVisitIndexFrom(cs, iFrom, csIndexSpoolAdd, p);
  for(i=0; rc==SQLITE_OK && i<cs->staging.nRecent; i++){
    if( cs->staging.aRecent[i].offset<iFrom ) continue;
    rc = csIndexSpoolAdd(p, &cs->staging.aRecent[i]);
  }
  if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
  if( rc!=SQLITE_OK ) csIndexSpoolFree(p);
  else *pp = p;
  return rc;
}

/* Merge already-sorted cs->index.aIndex with filtered aRecent directly in RAM
** when !lazy.active and the result fits within CS_SPOOL_MEM_MAX. Falls back to
** the dynamic/disk spool on large indexes, lazy indexes, OOM, or test limits. */
int csIndexSpoolFromSortedAndRecent(
  ChunkStore *cs,
  i64 iFrom,
  ChunkIndexSpool **pp
){
  *pp = 0;
#ifdef SQLITE_TEST
  {
    const char *zLimit = getenv("DOLTLITE_INDEX_SPOOL_LIMIT");
    int nEnv;
    if( zLimit && sqlite3GetInt32(zLimit, &nEnv) && nEnv>=0 ){
      return csIndexSpoolVisitFrom(cs, iFrom, CS_SPOOL_BUFFER, pp);
    }
  }
#endif
  if( !cs->index.lazy.active ){
    const ChunkIndexEntry *aIdx = cs->index.aIndex;
    int nIdx = cs->index.nIndex;
    const ChunkIndexEntry *aSrcRec = cs->staging.aRecent;
    int nSrcRec = cs->staging.nRecent;
    int nIdxKeep = 0;
    int nRecKeep = 0;
    int i;
    i64 nTotalEst;

    for(i=0; i<nIdx; i++){
      if( aIdx[i].offset>=iFrom ) nIdxKeep++;
    }
    for(i=0; i<nSrcRec; i++){
      if( aSrcRec[i].offset>=iFrom ) nRecKeep++;
    }
    nTotalEst = (i64)nIdxKeep + (i64)nRecKeep;
    if( nTotalEst==0 ){
      ChunkIndexSpool *pEmpty = 0;
      int rc = csIndexSpoolInitCap(cs->file.pVfs, 0, CS_SPOOL_MEM_MAX, &pEmpty);
      if( rc!=SQLITE_OK ) return rc;
      pEmpty->ready = 1;
      *pp = pEmpty;
      return SQLITE_OK;
    }
    if( nTotalEst<=CS_SPOOL_MEM_MAX ){
      ChunkIndexSpool *p = 0;
      ChunkIndexEntry *aRec = 0;
      int ok = 1;
      sqlite3BeginBenignMalloc();
      if( csIndexSpoolInitCap(cs->file.pVfs, (int)nTotalEst,
                              CS_SPOOL_MEM_MAX, &p)!=SQLITE_OK ){
        ok = 0;
      }
      if( ok && nRecKeep>0 ){
        aRec = sqlite3_malloc64(
            (sqlite3_uint64)nRecKeep * sizeof(ChunkIndexEntry));
        if( !aRec ) ok = 0;
      }
      sqlite3EndBenignMalloc();
      if( ok ){
        int nRec = 0;
        int ia = 0, ir = 0, nOut = 0;
        if( nRecKeep>0 ){
          for(i=0; i<nSrcRec; i++){
            if( aSrcRec[i].offset>=iFrom ) aRec[nRec++] = aSrcRec[i];
          }
          nRec = csSpoolSortDedupRecentWithScratch(aRec, nRec, p->aBuffer);
        }
        while( ia<nIdx && aIdx[ia].offset<iFrom ) ia++;
        while( ia<nIdx && ir<nRec ){
          int cmp = csSpoolHashCmpFast(&aIdx[ia].hash, &aRec[ir].hash);
          if( cmp<0 ){
            p->aBuffer[nOut++] = aIdx[ia++];
            while( ia<nIdx && aIdx[ia].offset<iFrom ) ia++;
          }else if( cmp>0 ){
            p->aBuffer[nOut++] = aRec[ir++];
          }else{
            /* aRecent is newer than aIndex: prefer aRecent on equal hash. */
            p->aBuffer[nOut++] = aRec[ir++];
            ia++;
            while( ia<nIdx && aIdx[ia].offset<iFrom ) ia++;
          }
        }
        while( ia<nIdx ){
          p->aBuffer[nOut++] = aIdx[ia++];
          while( ia<nIdx && aIdx[ia].offset<iFrom ) ia++;
        }
        while( ir<nRec ){
          p->aBuffer[nOut++] = aRec[ir++];
        }
        sqlite3_free(aRec);
        p->nEntry = nOut;
        p->nBuffer = nOut;
        p->ready = 1;
        *pp = p;
        return SQLITE_OK;
      }
      sqlite3_free(aRec);
      csIndexSpoolFree(p);
      return csIndexSpoolVisitFrom(cs, iFrom, CS_SPOOL_BUFFER, pp);
    }
  }
  return csIndexSpoolVisitFrom(cs, iFrom, CS_SPOOL_MEM_MAX, pp);
}

int csIndexSnapshot(ChunkStore *cs, int pending, ChunkIndexSpool **pp){
  ChunkIndexSpool *p = 0;
  int rc, i;
  *pp = 0;
  rc = csIndexSpoolInit(cs->file.pVfs, &p);
  if( rc==SQLITE_OK ) rc = csVisitIndex(cs, csIndexSpoolAdd, p);
  for(i=0; rc==SQLITE_OK && i<cs->staging.nRecent; i++){
    rc = csIndexSpoolAdd(p, &cs->staging.aRecent[i]);
  }
  for(i=0; pending && rc==SQLITE_OK && i<cs->staging.nPending; i++){
    rc = csIndexSpoolAdd(p, &cs->staging.aPending[i]);
  }
  if( rc==SQLITE_OK ) rc = csIndexSpoolFinish(p);
  if( rc!=SQLITE_OK ) csIndexSpoolFree(p);
  else *pp = p;
  return rc;
}

#endif
