#ifdef DOLTLITE_PROLLY

#include "prolly_hash.h"
#include "prolly_chunker.h"
#include "blake3.h"
#include <string.h>

void prollyHashCompute(const void *pData, int nData, ProllyHash *pOut){
  blake3_hash_oneshot(pData, (size_t)nData, pOut->data, PROLLY_HASH_SIZE);
}

void prollyHashComputeMany(const u8 *const *apData, const int *anData, int n,
                           ProllyHash *aOut){
  size_t aLen[64];
  u8 aBuf[64*32];
  int i, j;
  for(i=0; i<n; i+=64){
    int k = n-i < 64 ? n-i : 64;
    for(j=0; j<k; j++) aLen[j] = (size_t)anData[i+j];
    blake3_hash_oneshot_many((const void *const*)&apData[i], aLen, (size_t)k,
                             aBuf);
    for(j=0; j<k; j++) memcpy(aOut[i+j].data, &aBuf[j*32], PROLLY_HASH_SIZE);
  }
}

void prollyHashComputeManyWithCVs(const u8 *const *apData, const int *anData,
                                  int n, ProllyHash *aOut,
                                  u8 *const *apCVs, int maxCVs, int *anCVs){
  size_t aLen[64];
  size_t aNCVs[64];
  u8 aBuf[64*32];
  int i, j;
  if( !apCVs || maxCVs<2 ){
    prollyHashComputeMany(apData, anData, n, aOut);
    if( anCVs ){
      for(i=0; i<n; i++) anCVs[i] = 0;
    }
    return;
  }
  for(i=0; i<n; i+=64){
    int k = n-i < 64 ? n-i : 64;
    for(j=0; j<k; j++) aLen[j] = (size_t)anData[i+j];
    blake3_hash_oneshot_many_with_cvs((const void *const*)&apData[i], aLen,
                                      (size_t)k, aBuf,
                                      (uint8_t *const*)&apCVs[i],
                                      (size_t)maxCVs, aNCVs);
    for(j=0; j<k; j++){
      memcpy(aOut[i+j].data, &aBuf[j*32], PROLLY_HASH_SIZE);
      if( anCVs ) anCVs[i+j] = (int)aNCVs[j];
    }
  }
}

int prollyHashComputeWithCVs(const void *pData, int nData, ProllyHash *pOut,
                             u8 *aCVs, int maxCVs){
  u8 fullHash[32];
  size_t nCVs;
  nCVs = blake3_hash_with_cvs((const uint8_t *)pData, (size_t)nData,
                              fullHash, aCVs, maxCVs>0 ? (size_t)maxCVs : 0);
  memcpy(pOut->data, fullHash, PROLLY_HASH_SIZE);
  return (int)nCVs;
}

void prollyHashRehashDirty(const void *pData, int nData, u8 *aCVs,
                           u64 dirtyMask, ProllyHash *pOut){
  u8 fullHash[32];
  blake3_rehash_dirty_chunks((const uint8_t *)pData, (size_t)nData,
                             aCVs, dirtyMask, fullHash);
  memcpy(pOut->data, fullHash, PROLLY_HASH_SIZE);
}

int prollyHashComputePatched(const void *pData, int nData,
                             const u8 *aOldCVs, int nOldCVs, u64 dirtyMask,
                             ProllyHash *pOut, u8 *aCVs, int maxCVs){
  int nChunks = (nData + 1023) >> 10;
  if( aOldCVs && dirtyMask && nOldCVs>=2
   && nChunks>=2 && nChunks<=PROLLY_HASH_MAX_CVS && nChunks<=maxCVs ){
    u64 effMask = dirtyMask;
    if( nOldCVs==nChunks ){
      memcpy(aCVs, aOldCVs, (size_t)nChunks * 32);
    }else{
      int safe = (nOldCVs < nChunks ? nOldCVs : nChunks) - 1;
      if( safe<=0 ){
        return prollyHashComputeWithCVs(pData, nData, pOut, aCVs, maxCVs);
      }
      effMask |= (~(u64)0 << safe);
      memcpy(aCVs, aOldCVs, (size_t)safe * 32);
    }
    prollyHashRehashDirty(pData, nData, aCVs, effMask, pOut);
#if defined(SQLITE_DEBUG) || defined(DOLTLITE_PROLLY_CHECK)
    {
      ProllyHash dbgHash;
      prollyHashCompute(pData, nData, &dbgHash);
      assert( prollyHashCompare(pOut, &dbgHash)==0 );
    }
#endif
    return nChunks;
  }
  return prollyHashComputeWithCVs(pData, nData, pOut, aCVs, maxCVs);
}

void prollyHashRehashDirtyMany(ProllyDirtyHashItem *aItems, int n){
  blake3_dirty_item aBatch[64];
  u8 aHashes[64 * 32];
  int i, j;
  for(i=0; i<n; i+=64){
    int k = n - i < 64 ? n - i : 64;
    for(j=0; j<k; j++){
      ProllyDirtyHashItem *p = &aItems[i+j];
      aBatch[j].input = p->pData;
      aBatch[j].input_len = (size_t)p->nData;
      if( p->aOldCVs && p->nOldCVs>=2 && p->dirtyMask ){
        aBatch[j].old_cvs = p->aOldCVs;
        aBatch[j].n_old_cvs = (size_t)p->nOldCVs;
        aBatch[j].dirty_mask = p->dirtyMask;
      }else{
        aBatch[j].old_cvs = 0;
        aBatch[j].n_old_cvs = 0;
        aBatch[j].dirty_mask = 0;
      }
      aBatch[j].out_hash = &aHashes[j * 32];
      aBatch[j].out_cvs = p->aOutCVs;
      aBatch[j].max_cvs = p->maxOutCVs > 0 ? (size_t)p->maxOutCVs : 0;
      aBatch[j].out_n_cvs = 0;
    }
    blake3_rehash_dirty_many(aBatch, (size_t)k);
    for(j=0; j<k; j++){
      ProllyDirtyHashItem *p = &aItems[i+j];
      memcpy(p->pOutHash->data, &aHashes[j * 32], PROLLY_HASH_SIZE);
      p->nOutCVs = (int)aBatch[j].out_n_cvs;
#if defined(SQLITE_DEBUG) || defined(DOLTLITE_PROLLY_CHECK)
      {
        ProllyHash dbgHash;
        prollyHashCompute(p->pData, p->nData, &dbgHash);
        assert( prollyHashCompare(p->pOutHash, &dbgHash)==0 );
      }
#endif
    }
  }
}

/* Hash pData[0..nData) plus nZeroTail zeros without materializing them. */
void prollyHashComputeZeroTail(const void *pData, int nData, sqlite3_int64 nZeroTail,
                               ProllyHash *pOut){
  blake3_hasher h;
  static const u8 aZero[8192];
  blake3_hasher_init(&h);
  if( nData>0 ) blake3_hasher_update(&h, pData, (size_t)nData);
  while( nZeroTail>0 ){
    size_t n = nZeroTail > (sqlite3_int64)sizeof(aZero)
             ? sizeof(aZero) : (size_t)nZeroTail;
    blake3_hasher_update(&h, aZero, n);
    nZeroTail -= (sqlite3_int64)n;
  }
  blake3_hasher_finalize(&h, pOut->data, PROLLY_HASH_SIZE);
}

int prollyHashCompare(const ProllyHash *a, const ProllyHash *b){
  return memcmp(a->data, b->data, PROLLY_HASH_SIZE);
}

#include <math.h>

#define PROLLY_WEIBULL_L  4096.0
#define PROLLY_MAX_U32    4294967295.0

#if PROLLY_WEIBULL_MAX != PROLLY_CHUNK_MAX
# error "PROLLY_WEIBULL_MAX must match PROLLY_CHUNK_MAX"
#endif

#if defined(__GNUC__) || defined(__clang__)
double prollyWeibullTable[PROLLY_WEIBULL_MAX + 1];
int prollyWeibullInitState = 0;

SQLITE_NOINLINE void prollyWeibullEnsureInit(void){
  int expected = 0;
  if( __atomic_compare_exchange_n(&prollyWeibullInitState, &expected, 1, 0,
                                  __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE) ){
    u32 i;
    for(i=0; i<=PROLLY_WEIBULL_MAX; i++){
      double pow = (double)i / PROLLY_WEIBULL_L;
      prollyWeibullTable[i] = -expm1(-(pow * pow * pow * pow));
    }
    __atomic_store_n(&prollyWeibullInitState, 2, __ATOMIC_RELEASE);
  }else{
    while( __atomic_load_n(&prollyWeibullInitState, __ATOMIC_ACQUIRE)!=2 ){
      /* Another thread is initializing the table. */
    }
  }
}

SQLITE_NOINLINE int prollyWeibullCheckExact(double diff, double d, u32 hash){
  double p = (double)hash / PROLLY_MAX_U32;
  double target = diff / d;
  return p < target;
}

#if !defined(__wasm__)
static void __attribute__((constructor)) prollyWeibullCtor(void){
  prollyWeibullEnsureInit();
}
#endif
#else
int prollyWeibullCheckSlow(i64 size, i64 thisSize, u32 hash){
  double pow;
  double start;
  double end;
  double d;
  double p;
  double target;

  pow = (double)(size - thisSize) / PROLLY_WEIBULL_L;
  start = -expm1(-(pow * pow * pow * pow));

  pow = (double)size / PROLLY_WEIBULL_L;
  end = -expm1(-(pow * pow * pow * pow));

  d = 1.0 - start;
  if( d <= 0.0 ) return 1;

  p = (double)hash / PROLLY_MAX_U32;
  target = (end - start) / d;
  return p < target;
}
#endif

#endif
