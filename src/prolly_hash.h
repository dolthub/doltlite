
#ifndef SQLITE_PROLLY_HASH_H
#define SQLITE_PROLLY_HASH_H

#include "sqliteInt.h"

#define PROLLY_HASH_SIZE 20
#define PROLLY_HASH_MAX_CVS 64
#define PROLLY_WEIBULL_MAX 16384
#define PROLLY_WEIBULL_PAST ((u64)1<<62)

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

int prollyWeibullCheckExact(u64 d, u32 hash);

/* (size/4096)^4 in units of 2^-48, for size up to PROLLY_WEIBULL_MAX. */
static SQLITE_INLINE u64 prollyWeibullPow4(i64 size){
  u64 q = (u64)size * (u64)size;
  return q * q;
}

/* Whether a chunk that grows from x0 to x1, both from prollyWeibullPow4(),
** ends at the item hashing to hash. Integers only: a boundary has to land
** on the same item whatever machine writes it. The chance of a boundary is
** at most (x1-x0)/2^48, so a hash above that scaled to 32 bits never ends
** the chunk and the table is left alone. An x0 of PROLLY_WEIBULL_PAST
** always ends it. */
static SQLITE_INLINE int prollyWeibullStep(u64 x0, u64 x1, u32 hash){
  u64 d = x1 - x0;
  if( (u64)hash > (d >> 16) ) return 0;
  return prollyWeibullCheckExact(d, hash);
}

static SQLITE_INLINE int prollyWeibullCheck(i64 size, i64 thisSize, u32 hash){
  if( size > PROLLY_WEIBULL_MAX ) return 1;
  if( size <= 0 || thisSize <= 0 ) return 0;
  if( thisSize > size ) thisSize = size;
  return prollyWeibullStep(prollyWeibullPow4(size - thisSize),
                           prollyWeibullPow4(size), hash);
}

#endif
