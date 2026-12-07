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
  size_t aLen[16];
  u8 aBuf[16*32];
  int i, j;
  for(i=0; i<n; i+=16){
    int k = n-i < 16 ? n-i : 16;
    for(j=0; j<k; j++) aLen[j] = (size_t)anData[i+j];
    blake3_hash_oneshot_many((const void *const*)&apData[i], aLen, (size_t)k,
                             aBuf);
    for(j=0; j<k; j++) memcpy(aOut[i+j].data, &aBuf[j*32], PROLLY_HASH_SIZE);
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

int prollyHashIsEmpty(const ProllyHash *h){
  int i;
  for(i = 0; i < PROLLY_HASH_SIZE; i++){
    if( h->data[i] != 0 ) return 0;
  }
  return 1;
}

#include <math.h>

#define PROLLY_WEIBULL_L  4096.0
#define PROLLY_MAX_U32    4294967295.0

#if defined(__GNUC__) || defined(__clang__)
static SQLITE_NOINLINE void prollyWeibullInit(
  double *aWeibull,
  int *pInitState
){
  int expected = 0;
  if( __atomic_compare_exchange_n(pInitState, &expected, 1, 0,
                                  __ATOMIC_ACQ_REL, __ATOMIC_ACQUIRE) ){
    u32 i;
    for(i=0; i<=PROLLY_CHUNK_MAX; i++){
      double pow = (double)i / PROLLY_WEIBULL_L;
      aWeibull[i] = -expm1(-(pow * pow * pow * pow));
    }
    __atomic_store_n(pInitState, 2, __ATOMIC_RELEASE);
  }else{
    while( __atomic_load_n(pInitState, __ATOMIC_ACQUIRE)!=2 ){
      /* Another thread is initializing the table. */
    }
  }
}
#endif

int prollyWeibullCheck(i64 size, i64 thisSize, u32 hash){
#if defined(__GNUC__) || defined(__clang__)
  static double aWeibull[PROLLY_CHUNK_MAX + 1];
  static int initState = 0;
#else
  double pow;
#endif
  double start;
  double end;
  double p;
  double d;
  double target;

  if( size > PROLLY_CHUNK_MAX ) return 1;
  if( size <= 0 || thisSize <= 0 ) return 0;
  if( thisSize > size ) thisSize = size;
#if defined(__GNUC__) || defined(__clang__)
  if( __builtin_expect(__atomic_load_n(&initState, __ATOMIC_ACQUIRE)!=2, 0) ){
    prollyWeibullInit(aWeibull, &initState);
  }

  assert( size <= PROLLY_CHUNK_MAX );
  assert( thisSize <= size );
  start = aWeibull[size - thisSize];
  end = aWeibull[size];
#else
  pow = (double)(size - thisSize) / PROLLY_WEIBULL_L;
  start = -expm1(-(pow * pow * pow * pow));

  pow = (double)size / PROLLY_WEIBULL_L;
  end = -expm1(-(pow * pow * pow * pow));
#endif

  d = 1.0 - start;
  if( d <= 0.0 ) return 1;

  p = (double)hash / PROLLY_MAX_U32;
  target = (end - start) / d;
  return p < target;
}

#endif
