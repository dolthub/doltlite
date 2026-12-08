
#ifdef DOLTLITE_PROLLY

#include "prolly_xxhash.h"

u32 prollyXXH32(const u8 *p, int n, u32 seed){
  u32 h32;

  if( n <= 0 ){
    h32 = seed + PROLLY_XXH_PRIME32_5;
    h32 += (u32)n;
  } else {
    const u8 *end = p + n;

    if( end - p >= 16 ){
      const u8 *limit = end - 16;
      u32 v1 = seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2;
      u32 v2 = seed + PROLLY_XXH_PRIME32_2;
      u32 v3 = seed + 0;
      u32 v4 = seed - PROLLY_XXH_PRIME32_1;

      do {
        v1 = prollyXxhRound(v1, PROLLY_GET_U32(p)); p += 4;
        v2 = prollyXxhRound(v2, PROLLY_GET_U32(p)); p += 4;
        v3 = prollyXxhRound(v3, PROLLY_GET_U32(p)); p += 4;
        v4 = prollyXxhRound(v4, PROLLY_GET_U32(p)); p += 4;
      } while( p <= limit );

      h32 = prollyXxhRotl32(v1, 1)  + prollyXxhRotl32(v2, 7)
          + prollyXxhRotl32(v3, 12) + prollyXxhRotl32(v4, 18);
    } else {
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
  }

  return prollyXxhAvalanche(h32);
}

#endif
