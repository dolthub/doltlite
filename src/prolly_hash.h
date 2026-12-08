
#ifndef SQLITE_PROLLY_HASH_H
#define SQLITE_PROLLY_HASH_H

#include "sqliteInt.h"

#define PROLLY_HASH_SIZE 20
#define PROLLY_HASH_MAX_CVS 64
#define PROLLY_WEIBULL_MAX 16384
#define PROLLY_WEIBULL_HI (4294967295.0 * (1.0 + 1e-14))
#define PROLLY_WEIBULL_LO (4294967295.0 * (1.0 - 1e-14))

typedef struct ProllyHash ProllyHash;
struct ProllyHash {
  u8 data[PROLLY_HASH_SIZE];
};

typedef struct ProllyDirtyHashItem ProllyDirtyHashItem;
struct ProllyDirtyHashItem {
  const u8 *pData;
  int nData;
  const u8 *aOldCVs;
  int nOldCVs;
  u64 dirtyMask;
  ProllyHash *pOutHash;
  u8 *aOutCVs;
  int maxOutCVs;
  int nOutCVs;
};

void prollyHashCompute(const void *pData, int nData, ProllyHash *pOut);
void prollyHashComputeMany(const u8 *const *apData, const int *anData, int n,
                           ProllyHash *aOut);
void prollyHashComputeManyWithCVs(const u8 *const *apData, const int *anData,
                                  int n, ProllyHash *aOut,
                                  u8 *const *apCVs, int maxCVs, int *anCVs);
void prollyHashComputeZeroTail(const void *pData, int nData, sqlite3_int64 nZeroTail,
                               ProllyHash *pOut);
int prollyHashComputeWithCVs(const void *pData, int nData, ProllyHash *pOut,
                             u8 *aCVs, int maxCVs);
void prollyHashRehashDirty(const void *pData, int nData, u8 *aCVs,
                           u64 dirtyMask, ProllyHash *pOut);
int prollyHashComputePatched(const void *pData, int nData,
                             const u8 *aOldCVs, int nOldCVs, u64 dirtyMask,
                             ProllyHash *pOut, u8 *aCVs, int maxCVs);
void prollyHashRehashDirtyMany(ProllyDirtyHashItem *aItems, int n);

int prollyHashCompare(const ProllyHash *a, const ProllyHash *b);

static SQLITE_INLINE int prollyHashIsEmpty(const ProllyHash *h){
  u64 w0, w1;
  u32 w2;
  assert( sizeof(h->data)==20 );
  memcpy(&w0, h->data, 8);
  memcpy(&w1, h->data + 8, 8);
  memcpy(&w2, h->data + 16, 4);
  return (w0 | w1 | (u64)w2)==0;
}

static SQLITE_INLINE u64 prollyHashDirtyRange(int off, int len){
  int c0, c1;
  if( len<=0 ) return 0;
  c0 = off >> 10;
  c1 = (off + len - 1) >> 10;
  if( c0>=PROLLY_HASH_MAX_CVS ) return 0;
  if( c1>=PROLLY_HASH_MAX_CVS ) c1 = PROLLY_HASH_MAX_CVS - 1;
  return (c1 - c0 >= 63) ? ~(u64)0
       : ((((u64)1 << (c1 - c0 + 1)) - 1) << c0);
}

#if defined(__GNUC__) || defined(__clang__)
extern double prollyWeibullTable[PROLLY_WEIBULL_MAX + 1];
extern int prollyWeibullInitState;
void prollyWeibullEnsureInit(void);
int prollyWeibullCheckExact(double diff, double d, u32 hash);
#else
int prollyWeibullCheckSlow(i64 size, i64 thisSize, u32 hash);
#endif

static SQLITE_INLINE int prollyWeibullCheck(i64 size, i64 thisSize, u32 hash){
  if( size > PROLLY_WEIBULL_MAX ) return 1;
  if( size <= 0 || thisSize <= 0 ) return 0;
  if( thisSize > size ) thisSize = size;
#if defined(__GNUC__) || defined(__clang__)
  {
    double start, end, d, diff, lhs;
#if !defined(__wasm__)
    if( __builtin_expect(
          __atomic_load_n(&prollyWeibullInitState, __ATOMIC_RELAXED)!=2, 0) ){
      prollyWeibullEnsureInit();
    }
#else
    if( __builtin_expect(
          __atomic_load_n(&prollyWeibullInitState, __ATOMIC_ACQUIRE)!=2, 0) ){
      prollyWeibullEnsureInit();
    }
#endif
    start = prollyWeibullTable[size - thisSize];
    end = prollyWeibullTable[size];
    d = 1.0 - start;
    if( d <= 0.0 ) return 1;
    diff = end - start;
    lhs = (double)hash * d;
    if( __builtin_expect(lhs > diff * PROLLY_WEIBULL_HI, 1) ) return 0;
    if( __builtin_expect(lhs < diff * PROLLY_WEIBULL_LO, 0) ) return 1;
    return prollyWeibullCheckExact(diff, d, hash);
  }
#else
  return prollyWeibullCheckSlow(size, thisSize, hash);
#endif
}

#endif
