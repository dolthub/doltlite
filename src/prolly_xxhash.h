
#ifndef SQLITE_PROLLY_XXHASH_H
#define SQLITE_PROLLY_XXHASH_H

#include "sqliteInt.h"
#include "prolly_encoding.h"

u32 prollyXXH32(const u8 *p, int n, u32 seed);

#define PROLLY_XXH_PRIME32_1  0x9E3779B1U
#define PROLLY_XXH_PRIME32_2  0x85EBCA77U
#define PROLLY_XXH_PRIME32_3  0xC2B2AE3DU
#define PROLLY_XXH_PRIME32_4  0x27D4EB2FU
#define PROLLY_XXH_PRIME32_5  0x165667B1U

static SQLITE_INLINE u32 prollyXxhRotl32(u32 x, int r){
  return (x << r) | (x >> (32 - r));
}

static SQLITE_INLINE u32 prollyXxhRound(u32 acc, u32 input){
  acc += input * PROLLY_XXH_PRIME32_2;
  acc = prollyXxhRotl32(acc, 13);
  acc *= PROLLY_XXH_PRIME32_1;
  return acc;
}

static SQLITE_INLINE u32 prollyXxhAvalanche(u32 h32){
  h32 ^= h32 >> 15;
  h32 *= PROLLY_XXH_PRIME32_2;
  h32 ^= h32 >> 13;
  h32 *= PROLLY_XXH_PRIME32_3;
  h32 ^= h32 >> 16;
  return h32;
}

static SQLITE_INLINE u32 prollyXXH32Inline(const u8 *p, int n, u32 seed){
  u32 h32;
  if( n==8 ){
    h32 = seed + PROLLY_XXH_PRIME32_5 + 8U;
    h32 += PROLLY_GET_U32(p) * PROLLY_XXH_PRIME32_3;
    h32 = prollyXxhRotl32(h32, 17) * PROLLY_XXH_PRIME32_4;
    h32 += PROLLY_GET_U32(p + 4) * PROLLY_XXH_PRIME32_3;
    h32 = prollyXxhRotl32(h32, 17) * PROLLY_XXH_PRIME32_4;
    return prollyXxhAvalanche(h32);
  }
  if( n>0 && n<=64 ){
    const u8 *end = p + n;
    if( n>=16 ){
      const u8 *limit = end - 16;
      u32 v1 = seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2;
      u32 v2 = seed + PROLLY_XXH_PRIME32_2;
      u32 v3 = seed;
      u32 v4 = seed - PROLLY_XXH_PRIME32_1;
      do {
        v1 = prollyXxhRound(v1, PROLLY_GET_U32(p));
        v2 = prollyXxhRound(v2, PROLLY_GET_U32(p + 4));
        v3 = prollyXxhRound(v3, PROLLY_GET_U32(p + 8));
        v4 = prollyXxhRound(v4, PROLLY_GET_U32(p + 12));
        p += 16;
      } while( p <= limit );
      h32 = prollyXxhRotl32(v1, 1)  + prollyXxhRotl32(v2, 7)
          + prollyXxhRotl32(v3, 12) + prollyXxhRotl32(v4, 18);
    }else{
      h32 = seed + PROLLY_XXH_PRIME32_5;
    }
    h32 += (u32)n;
    while( end - p >= 4 ){
      h32 += PROLLY_GET_U32(p) * PROLLY_XXH_PRIME32_3;
      h32 = prollyXxhRotl32(h32, 17) * PROLLY_XXH_PRIME32_4;
      p += 4;
    }
    while( p < end ){
      h32 += (u32)(*p) * PROLLY_XXH_PRIME32_5;
      h32 = prollyXxhRotl32(h32, 11) * PROLLY_XXH_PRIME32_1;
      p++;
    }
    return prollyXxhAvalanche(h32);
  }
  return prollyXXH32(p, n, seed);
}

#endif
