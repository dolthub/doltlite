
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

#if (defined(__aarch64__) || defined(_M_ARM64)) \
 && (defined(__ARM_NEON) || defined(__ARM_NEON__)) && PROLLY_LITTLE_ENDIAN
#define PROLLY_HAS_SIMD_XXH32 1
#include <arm_neon.h>

#define PROLLY_XXH_ROTL_NEON(x, r) \
  vsliq_n_u32(vshrq_n_u32((x), 32 - (r)), (x), (r))
#define PROLLY_XXH_ROUND_NEON(acc, in, p1, p2) \
  vmulq_u32(PROLLY_XXH_ROTL_NEON(vmlaq_u32((acc), (in), (p2)), 13), (p1))

static SQLITE_INLINE void prollyXXH32x4SameLen(
  const u8 *p0, const u8 *p1, const u8 *p2, const u8 *p3,
  int n, u32 seed, u32 aOut[4]
){
  uint32x4_t vp1 = vdupq_n_u32(PROLLY_XXH_PRIME32_1);
  uint32x4_t vp2 = vdupq_n_u32(PROLLY_XXH_PRIME32_2);
  uint32x4_t vp3 = vdupq_n_u32(PROLLY_XXH_PRIME32_3);
  uint32x4_t vp4 = vdupq_n_u32(PROLLY_XXH_PRIME32_4);
  uint32x4_t vp5 = vdupq_n_u32(PROLLY_XXH_PRIME32_5);
  uint32x4_t h32;
  int off = 0;

  if( n==8 ){
    u32 t0[4], t1[4];
    uint32x4_t w0, w1;
    t0[0] = PROLLY_GET_U32(p0);     t0[1] = PROLLY_GET_U32(p1);
    t0[2] = PROLLY_GET_U32(p2);     t0[3] = PROLLY_GET_U32(p3);
    t1[0] = PROLLY_GET_U32(p0 + 4); t1[1] = PROLLY_GET_U32(p1 + 4);
    t1[2] = PROLLY_GET_U32(p2 + 4); t1[3] = PROLLY_GET_U32(p3 + 4);
    w0 = vld1q_u32(t0);
    w1 = vld1q_u32(t1);
    h32 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_5 + 8U);
    h32 = vmulq_u32(PROLLY_XXH_ROTL_NEON(vmlaq_u32(h32, w0, vp3), 17), vp4);
    h32 = vmulq_u32(PROLLY_XXH_ROTL_NEON(vmlaq_u32(h32, w1, vp3), 17), vp4);
  }else{
    if( n>=16 ){
      uint32x4_t v1 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2);
      uint32x4_t v2 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_2);
      uint32x4_t v3 = vdupq_n_u32(seed);
      uint32x4_t v4 = vdupq_n_u32(seed - PROLLY_XXH_PRIME32_1);
      while( off + 16 <= n ){
        u32 t0[4], t1[4], t2[4], t3[4];
        uint32x4_t r0, r1, r2, r3, a0, a1, a2, a3, w0, w1, w2, w3;
        memcpy(t0, p0 + off, 16); memcpy(t1, p1 + off, 16);
        memcpy(t2, p2 + off, 16); memcpy(t3, p3 + off, 16);
        r0 = vld1q_u32(t0); r1 = vld1q_u32(t1);
        r2 = vld1q_u32(t2); r3 = vld1q_u32(t3);
        a0 = vtrn1q_u32(r0, r1);
        a1 = vtrn2q_u32(r0, r1);
        a2 = vtrn1q_u32(r2, r3);
        a3 = vtrn2q_u32(r2, r3);
        w0 = vreinterpretq_u32_u64(vtrn1q_u64(
                 vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
        w2 = vreinterpretq_u32_u64(vtrn2q_u64(
                 vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
        w1 = vreinterpretq_u32_u64(vtrn1q_u64(
                 vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
        w3 = vreinterpretq_u32_u64(vtrn2q_u64(
                 vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
        v1 = PROLLY_XXH_ROUND_NEON(v1, w0, vp1, vp2);
        v2 = PROLLY_XXH_ROUND_NEON(v2, w1, vp1, vp2);
        v3 = PROLLY_XXH_ROUND_NEON(v3, w2, vp1, vp2);
        v4 = PROLLY_XXH_ROUND_NEON(v4, w3, vp1, vp2);
        off += 16;
      }
      h32 = vaddq_u32(
              vaddq_u32(PROLLY_XXH_ROTL_NEON(v1, 1), PROLLY_XXH_ROTL_NEON(v2, 7)),
              vaddq_u32(PROLLY_XXH_ROTL_NEON(v3, 12), PROLLY_XXH_ROTL_NEON(v4, 18)));
    }else{
      h32 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_5);
    }
    h32 = vaddq_u32(h32, vdupq_n_u32((u32)n));
    while( off + 4 <= n ){
      u32 tw[4];
      uint32x4_t w;
      tw[0] = PROLLY_GET_U32(p0 + off); tw[1] = PROLLY_GET_U32(p1 + off);
      tw[2] = PROLLY_GET_U32(p2 + off); tw[3] = PROLLY_GET_U32(p3 + off);
      w = vld1q_u32(tw);
      h32 = vmulq_u32(PROLLY_XXH_ROTL_NEON(vmlaq_u32(h32, w, vp3), 17), vp4);
      off += 4;
    }
    while( off < n ){
      u32 tb[4];
      uint32x4_t w;
      tb[0] = (u32)p0[off]; tb[1] = (u32)p1[off];
      tb[2] = (u32)p2[off]; tb[3] = (u32)p3[off];
      w = vld1q_u32(tb);
      h32 = vmulq_u32(PROLLY_XXH_ROTL_NEON(vmlaq_u32(h32, w, vp5), 11), vp1);
      off++;
    }
  }
  h32 = vmulq_u32(veorq_u32(h32, vshrq_n_u32(h32, 15)), vp2);
  h32 = vmulq_u32(veorq_u32(h32, vshrq_n_u32(h32, 13)), vp3);
  h32 = veorq_u32(h32, vshrq_n_u32(h32, 16));
  vst1q_u32(aOut, h32);
}

/* 4-way NEON XXH32 for mixed lengths sharing the same >=16 stripe count. */
static SQLITE_INLINE void prollyXXH32x4Mixed16(
  const u8 *p0, int n0, const u8 *p1, int n1,
  const u8 *p2, int n2, const u8 *p3, int n3,
  u32 seed, u32 aOut[4]
){
  uint32x4_t vp1 = vdupq_n_u32(PROLLY_XXH_PRIME32_1);
  uint32x4_t vp2 = vdupq_n_u32(PROLLY_XXH_PRIME32_2);
  uint32x4_t vp3 = vdupq_n_u32(PROLLY_XXH_PRIME32_3);
  uint32x4_t vp4 = vdupq_n_u32(PROLLY_XXH_PRIME32_4);
  uint32x4_t v1 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2);
  uint32x4_t v2 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_2);
  uint32x4_t v3 = vdupq_n_u32(seed);
  uint32x4_t v4 = vdupq_n_u32(seed - PROLLY_XXH_PRIME32_1);
  uint32x4_t h32;
  int nStripes = n0 & ~15;
  int minN = n0 < n1 ? n0 : n1;
  int minN2 = n2 < n3 ? n2 : n3;
  int nTail4, off = 0, m;
  u32 aLen[4], aH[4];
  const u8 *ap[4];
  int an[4];

  if( minN2 < minN ) minN = minN2;
  nTail4 = minN & ~3;
  while( off < nStripes ){
    u32 t0[4], t1[4], t2[4], t3[4];
    uint32x4_t r0, r1, r2, r3, a0, a1, a2, a3, w0, w1, w2, w3;
    memcpy(t0, p0 + off, 16); memcpy(t1, p1 + off, 16);
    memcpy(t2, p2 + off, 16); memcpy(t3, p3 + off, 16);
    r0 = vld1q_u32(t0); r1 = vld1q_u32(t1);
    r2 = vld1q_u32(t2); r3 = vld1q_u32(t3);
    a0 = vtrn1q_u32(r0, r1); a1 = vtrn2q_u32(r0, r1);
    a2 = vtrn1q_u32(r2, r3); a3 = vtrn2q_u32(r2, r3);
    w0 = vreinterpretq_u32_u64(vtrn1q_u64(
             vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
    w2 = vreinterpretq_u32_u64(vtrn2q_u64(
             vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
    w1 = vreinterpretq_u32_u64(vtrn1q_u64(
             vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
    w3 = vreinterpretq_u32_u64(vtrn2q_u64(
             vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
    v1 = PROLLY_XXH_ROUND_NEON(v1, w0, vp1, vp2);
    v2 = PROLLY_XXH_ROUND_NEON(v2, w1, vp1, vp2);
    v3 = PROLLY_XXH_ROUND_NEON(v3, w2, vp1, vp2);
    v4 = PROLLY_XXH_ROUND_NEON(v4, w3, vp1, vp2);
    off += 16;
  }
  aLen[0] = (u32)n0; aLen[1] = (u32)n1; aLen[2] = (u32)n2; aLen[3] = (u32)n3;
  h32 = vaddq_u32(
          vaddq_u32(PROLLY_XXH_ROTL_NEON(v1, 1), PROLLY_XXH_ROTL_NEON(v2, 7)),
          vaddq_u32(PROLLY_XXH_ROTL_NEON(v3, 12), PROLLY_XXH_ROTL_NEON(v4, 18)));
  h32 = vaddq_u32(h32, vld1q_u32(aLen));
  while( off < nTail4 ){
    u32 tw[4];
    uint32x4_t w;
    tw[0] = PROLLY_GET_U32(p0 + off); tw[1] = PROLLY_GET_U32(p1 + off);
    tw[2] = PROLLY_GET_U32(p2 + off); tw[3] = PROLLY_GET_U32(p3 + off);
    w = vld1q_u32(tw);
    h32 = vmulq_u32(PROLLY_XXH_ROTL_NEON(vmlaq_u32(h32, w, vp3), 17), vp4);
    off += 4;
  }
  vst1q_u32(aH, h32);
  ap[0] = p0; ap[1] = p1; ap[2] = p2; ap[3] = p3;
  an[0] = n0; an[1] = n1; an[2] = n2; an[3] = n3;
  for(m = 0; m < 4; m++){
    const u8 *pm = ap[m];
    int om = nTail4, nm = an[m];
    u32 hm = aH[m];
    while( om + 4 <= nm ){
      hm += PROLLY_GET_U32(pm + om) * PROLLY_XXH_PRIME32_3;
      hm = prollyXxhRotl32(hm, 17) * PROLLY_XXH_PRIME32_4;
      om += 4;
    }
    while( om < nm ){
      hm += (u32)pm[om] * PROLLY_XXH_PRIME32_5;
      hm = prollyXxhRotl32(hm, 11) * PROLLY_XXH_PRIME32_1;
      om++;
    }
    aH[m] = hm;
  }
  h32 = vld1q_u32(aH);
  h32 = vmulq_u32(veorq_u32(h32, vshrq_n_u32(h32, 15)), vp2);
  h32 = vmulq_u32(veorq_u32(h32, vshrq_n_u32(h32, 13)), vp3);
  h32 = veorq_u32(h32, vshrq_n_u32(h32, 16));
  vst1q_u32(aOut, h32);
}

/* 4-way NEON XXH32 for mixed lengths all >= 16 bytes that straddle 16-byte
** stripe boundaries (e.g. 31 vs 32 bytes). Keeps all 16-byte stripes and
** accumulator merge in SIMD using vbslq_u32 instead of spilling v1..v4. */
static SQLITE_INLINE void prollyXXH32x4Straddle16(
  const u8 *p0, int n0, const u8 *p1, int n1,
  const u8 *p2, int n2, const u8 *p3, int n3,
  u32 seed, u32 aOut[4]
){
  static const u8 aZero16[16] = {0};
  uint32x4_t vp1 = vdupq_n_u32(PROLLY_XXH_PRIME32_1);
  uint32x4_t vp2 = vdupq_n_u32(PROLLY_XXH_PRIME32_2);
  uint32x4_t vp3 = vdupq_n_u32(PROLLY_XXH_PRIME32_3);
  uint32x4_t v1 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2);
  uint32x4_t v2 = vdupq_n_u32(seed + PROLLY_XXH_PRIME32_2);
  uint32x4_t v3 = vdupq_n_u32(seed);
  uint32x4_t v4 = vdupq_n_u32(seed - PROLLY_XXH_PRIME32_1);
  uint32x4_t vLen, h32;
  int minN = n0 < n1 ? n0 : n1;
  int minN2 = n2 < n3 ? n2 : n3;
  int maxN = n0 > n1 ? n0 : n1;
  int maxN2 = n2 > n3 ? n2 : n3;
  int nCommon, nMaxStripes, off = 0, m;
  u32 aLen[4], aH[4];
  const u8 *ap[4];
  int an[4];

  if( minN2 < minN ) minN = minN2;
  if( maxN2 > maxN ) maxN = maxN2;
  nCommon = minN & ~15;
  nMaxStripes = maxN & ~15;
  aLen[0] = (u32)n0; aLen[1] = (u32)n1; aLen[2] = (u32)n2; aLen[3] = (u32)n3;
  vLen = vld1q_u32(aLen);
  while( off < nCommon ){
    uint32x4_t r0 = vreinterpretq_u32_u8(vld1q_u8(p0 + off));
    uint32x4_t r1 = vreinterpretq_u32_u8(vld1q_u8(p1 + off));
    uint32x4_t r2 = vreinterpretq_u32_u8(vld1q_u8(p2 + off));
    uint32x4_t r3 = vreinterpretq_u32_u8(vld1q_u8(p3 + off));
    uint32x4_t a0 = vtrn1q_u32(r0, r1);
    uint32x4_t a1 = vtrn2q_u32(r0, r1);
    uint32x4_t a2 = vtrn1q_u32(r2, r3);
    uint32x4_t a3 = vtrn2q_u32(r2, r3);
    uint32x4_t w0 = vreinterpretq_u32_u64(vtrn1q_u64(
                        vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
    uint32x4_t w2 = vreinterpretq_u32_u64(vtrn2q_u64(
                        vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
    uint32x4_t w1 = vreinterpretq_u32_u64(vtrn1q_u64(
                        vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
    uint32x4_t w3 = vreinterpretq_u32_u64(vtrn2q_u64(
                        vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
    v1 = PROLLY_XXH_ROUND_NEON(v1, w0, vp1, vp2);
    v2 = PROLLY_XXH_ROUND_NEON(v2, w1, vp1, vp2);
    v3 = PROLLY_XXH_ROUND_NEON(v3, w2, vp1, vp2);
    v4 = PROLLY_XXH_ROUND_NEON(v4, w3, vp1, vp2);
    off += 16;
  }
  while( off < nMaxStripes ){
    int endOff = off + 16;
    const u8 *q0 = endOff <= n0 ? (p0 + off) : aZero16;
    const u8 *q1 = endOff <= n1 ? (p1 + off) : aZero16;
    const u8 *q2 = endOff <= n2 ? (p2 + off) : aZero16;
    const u8 *q3 = endOff <= n3 ? (p3 + off) : aZero16;
    uint32x4_t r0 = vreinterpretq_u32_u8(vld1q_u8(q0));
    uint32x4_t r1 = vreinterpretq_u32_u8(vld1q_u8(q1));
    uint32x4_t r2 = vreinterpretq_u32_u8(vld1q_u8(q2));
    uint32x4_t r3 = vreinterpretq_u32_u8(vld1q_u8(q3));
    uint32x4_t a0 = vtrn1q_u32(r0, r1);
    uint32x4_t a1 = vtrn2q_u32(r0, r1);
    uint32x4_t a2 = vtrn1q_u32(r2, r3);
    uint32x4_t a3 = vtrn2q_u32(r2, r3);
    uint32x4_t w0 = vreinterpretq_u32_u64(vtrn1q_u64(
                        vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
    uint32x4_t w2 = vreinterpretq_u32_u64(vtrn2q_u64(
                        vreinterpretq_u64_u32(a0), vreinterpretq_u64_u32(a2)));
    uint32x4_t w1 = vreinterpretq_u32_u64(vtrn1q_u64(
                        vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
    uint32x4_t w3 = vreinterpretq_u32_u64(vtrn2q_u64(
                        vreinterpretq_u64_u32(a1), vreinterpretq_u64_u32(a3)));
    uint32x4_t mask = vcgeq_u32(vLen, vdupq_n_u32((u32)endOff));
    v1 = vbslq_u32(mask, PROLLY_XXH_ROUND_NEON(v1, w0, vp1, vp2), v1);
    v2 = vbslq_u32(mask, PROLLY_XXH_ROUND_NEON(v2, w1, vp1, vp2), v2);
    v3 = vbslq_u32(mask, PROLLY_XXH_ROUND_NEON(v3, w2, vp1, vp2), v3);
    v4 = vbslq_u32(mask, PROLLY_XXH_ROUND_NEON(v4, w3, vp1, vp2), v4);
    off = endOff;
  }
  h32 = vaddq_u32(
          vaddq_u32(PROLLY_XXH_ROTL_NEON(v1, 1), PROLLY_XXH_ROTL_NEON(v2, 7)),
          vaddq_u32(PROLLY_XXH_ROTL_NEON(v3, 12), PROLLY_XXH_ROTL_NEON(v4, 18)));
  h32 = vaddq_u32(h32, vLen);
  vst1q_u32(aH, h32);
  ap[0] = p0; ap[1] = p1; ap[2] = p2; ap[3] = p3;
  an[0] = n0; an[1] = n1; an[2] = n2; an[3] = n3;
  for(m = 0; m < 4; m++){
    const u8 *pm = ap[m];
    int nm = an[m], om = nm & ~15;
    u32 hm = aH[m];
    while( om + 4 <= nm ){
      hm += PROLLY_GET_U32(pm + om) * PROLLY_XXH_PRIME32_3;
      hm = prollyXxhRotl32(hm, 17) * PROLLY_XXH_PRIME32_4;
      om += 4;
    }
    while( om < nm ){
      hm += (u32)pm[om] * PROLLY_XXH_PRIME32_5;
      hm = prollyXxhRotl32(hm, 11) * PROLLY_XXH_PRIME32_1;
      om++;
    }
    aH[m] = hm;
  }
  h32 = vld1q_u32(aH);
  h32 = vmulq_u32(veorq_u32(h32, vshrq_n_u32(h32, 15)), vp2);
  h32 = vmulq_u32(veorq_u32(h32, vshrq_n_u32(h32, 13)), vp3);
  h32 = veorq_u32(h32, vshrq_n_u32(h32, 16));
  vst1q_u32(aOut, h32);
}

#undef PROLLY_XXH_ROTL_NEON
#undef PROLLY_XXH_ROUND_NEON

#elif defined(__SSE4_1__) && PROLLY_LITTLE_ENDIAN
#define PROLLY_HAS_SIMD_XXH32 1
#include <emmintrin.h>
#include <smmintrin.h>

static SQLITE_INLINE __m128i prollyXxhSse2Mul32(__m128i a, __m128i b){
  return _mm_mullo_epi32(a, b);
}

#define PROLLY_XXH_ROTL_SSE2(x, r) \
  _mm_or_si128(_mm_slli_epi32((x), (r)), _mm_srli_epi32((x), 32 - (r)))
#define PROLLY_XXH_ROUND_SSE2(acc, in, p1, p2) \
  prollyXxhSse2Mul32(PROLLY_XXH_ROTL_SSE2( \
      _mm_add_epi32((acc), prollyXxhSse2Mul32((in), (p2))), 13), (p1))

static SQLITE_INLINE void prollyXXH32x4SameLen(
  const u8 *p0, const u8 *p1, const u8 *p2, const u8 *p3,
  int n, u32 seed, u32 aOut[4]
){
  __m128i vp1 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_1);
  __m128i vp2 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_2);
  __m128i vp3 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_3);
  __m128i vp4 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_4);
  __m128i vp5 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_5);
  __m128i h32;
  int off = 0;

  if( n==8 ){
    __m128i w0 = _mm_set_epi32((int)PROLLY_GET_U32(p3), (int)PROLLY_GET_U32(p2),
                               (int)PROLLY_GET_U32(p1), (int)PROLLY_GET_U32(p0));
    __m128i w1 = _mm_set_epi32((int)PROLLY_GET_U32(p3 + 4), (int)PROLLY_GET_U32(p2 + 4),
                               (int)PROLLY_GET_U32(p1 + 4), (int)PROLLY_GET_U32(p0 + 4));
    h32 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_5 + 8U));
    h32 = _mm_add_epi32(h32, prollyXxhSse2Mul32(w0, vp3));
    h32 = prollyXxhSse2Mul32(PROLLY_XXH_ROTL_SSE2(h32, 17), vp4);
    h32 = _mm_add_epi32(h32, prollyXxhSse2Mul32(w1, vp3));
    h32 = prollyXxhSse2Mul32(PROLLY_XXH_ROTL_SSE2(h32, 17), vp4);
  }else{
    if( n>=16 ){
      __m128i v1 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2));
      __m128i v2 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_2));
      __m128i v3 = _mm_set1_epi32((int)seed);
      __m128i v4 = _mm_set1_epi32((int)(seed - PROLLY_XXH_PRIME32_1));
      while( off + 16 <= n ){
        __m128i r0 = _mm_loadu_si128((const __m128i *)(p0 + off));
        __m128i r1 = _mm_loadu_si128((const __m128i *)(p1 + off));
        __m128i r2 = _mm_loadu_si128((const __m128i *)(p2 + off));
        __m128i r3 = _mm_loadu_si128((const __m128i *)(p3 + off));
        __m128i t0 = _mm_unpacklo_epi32(r0, r1);
        __m128i t1 = _mm_unpackhi_epi32(r0, r1);
        __m128i t2 = _mm_unpacklo_epi32(r2, r3);
        __m128i t3 = _mm_unpackhi_epi32(r2, r3);
        __m128i w0 = _mm_unpacklo_epi64(t0, t2);
        __m128i w1 = _mm_unpackhi_epi64(t0, t2);
        __m128i w2 = _mm_unpacklo_epi64(t1, t3);
        __m128i w3 = _mm_unpackhi_epi64(t1, t3);
        v1 = PROLLY_XXH_ROUND_SSE2(v1, w0, vp1, vp2);
        v2 = PROLLY_XXH_ROUND_SSE2(v2, w1, vp1, vp2);
        v3 = PROLLY_XXH_ROUND_SSE2(v3, w2, vp1, vp2);
        v4 = PROLLY_XXH_ROUND_SSE2(v4, w3, vp1, vp2);
        off += 16;
      }
      h32 = _mm_add_epi32(
              _mm_add_epi32(PROLLY_XXH_ROTL_SSE2(v1, 1), PROLLY_XXH_ROTL_SSE2(v2, 7)),
              _mm_add_epi32(PROLLY_XXH_ROTL_SSE2(v3, 12), PROLLY_XXH_ROTL_SSE2(v4, 18)));
    }else{
      h32 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_5));
    }
    h32 = _mm_add_epi32(h32, _mm_set1_epi32(n));
    while( off + 4 <= n ){
      __m128i w = _mm_set_epi32(
          (int)PROLLY_GET_U32(p3 + off), (int)PROLLY_GET_U32(p2 + off),
          (int)PROLLY_GET_U32(p1 + off), (int)PROLLY_GET_U32(p0 + off));
      h32 = _mm_add_epi32(h32, prollyXxhSse2Mul32(w, vp3));
      h32 = prollyXxhSse2Mul32(PROLLY_XXH_ROTL_SSE2(h32, 17), vp4);
      off += 4;
    }
    while( off < n ){
      __m128i w = _mm_set_epi32((int)p3[off], (int)p2[off],
                                (int)p1[off], (int)p0[off]);
      h32 = _mm_add_epi32(h32, prollyXxhSse2Mul32(w, vp5));
      h32 = prollyXxhSse2Mul32(PROLLY_XXH_ROTL_SSE2(h32, 11), vp1);
      off++;
    }
  }
  h32 = prollyXxhSse2Mul32(_mm_xor_si128(h32, _mm_srli_epi32(h32, 15)), vp2);
  h32 = prollyXxhSse2Mul32(_mm_xor_si128(h32, _mm_srli_epi32(h32, 13)), vp3);
  h32 = _mm_xor_si128(h32, _mm_srli_epi32(h32, 16));
  _mm_storeu_si128((__m128i *)aOut, h32);
}

static SQLITE_INLINE void prollyXXH32x4Mixed16(
  const u8 *p0, int n0, const u8 *p1, int n1,
  const u8 *p2, int n2, const u8 *p3, int n3,
  u32 seed, u32 aOut[4]
){
  __m128i vp1 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_1);
  __m128i vp2 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_2);
  __m128i vp3 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_3);
  __m128i vp4 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_4);
  __m128i v1 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2));
  __m128i v2 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_2));
  __m128i v3 = _mm_set1_epi32((int)seed);
  __m128i v4 = _mm_set1_epi32((int)(seed - PROLLY_XXH_PRIME32_1));
  __m128i h32;
  int nStripes = n0 & ~15;
  int minN = n0 < n1 ? n0 : n1;
  int minN2 = n2 < n3 ? n2 : n3;
  int nTail4, off = 0, m;
  u32 aH[4];
  const u8 *ap[4];
  int an[4];

  if( minN2 < minN ) minN = minN2;
  nTail4 = minN & ~3;
  while( off < nStripes ){
    __m128i r0 = _mm_loadu_si128((const __m128i *)(p0 + off));
    __m128i r1 = _mm_loadu_si128((const __m128i *)(p1 + off));
    __m128i r2 = _mm_loadu_si128((const __m128i *)(p2 + off));
    __m128i r3 = _mm_loadu_si128((const __m128i *)(p3 + off));
    __m128i t0 = _mm_unpacklo_epi32(r0, r1);
    __m128i t1 = _mm_unpackhi_epi32(r0, r1);
    __m128i t2 = _mm_unpacklo_epi32(r2, r3);
    __m128i t3 = _mm_unpackhi_epi32(r2, r3);
    __m128i w0 = _mm_unpacklo_epi64(t0, t2);
    __m128i w1 = _mm_unpackhi_epi64(t0, t2);
    __m128i w2 = _mm_unpacklo_epi64(t1, t3);
    __m128i w3 = _mm_unpackhi_epi64(t1, t3);
    v1 = PROLLY_XXH_ROUND_SSE2(v1, w0, vp1, vp2);
    v2 = PROLLY_XXH_ROUND_SSE2(v2, w1, vp1, vp2);
    v3 = PROLLY_XXH_ROUND_SSE2(v3, w2, vp1, vp2);
    v4 = PROLLY_XXH_ROUND_SSE2(v4, w3, vp1, vp2);
    off += 16;
  }
  h32 = _mm_add_epi32(
          _mm_add_epi32(PROLLY_XXH_ROTL_SSE2(v1, 1), PROLLY_XXH_ROTL_SSE2(v2, 7)),
          _mm_add_epi32(PROLLY_XXH_ROTL_SSE2(v3, 12), PROLLY_XXH_ROTL_SSE2(v4, 18)));
  h32 = _mm_add_epi32(h32, _mm_set_epi32(n3, n2, n1, n0));
  while( off < nTail4 ){
    __m128i w = _mm_set_epi32(
        (int)PROLLY_GET_U32(p3 + off), (int)PROLLY_GET_U32(p2 + off),
        (int)PROLLY_GET_U32(p1 + off), (int)PROLLY_GET_U32(p0 + off));
    h32 = _mm_add_epi32(h32, prollyXxhSse2Mul32(w, vp3));
    h32 = prollyXxhSse2Mul32(PROLLY_XXH_ROTL_SSE2(h32, 17), vp4);
    off += 4;
  }
  _mm_storeu_si128((__m128i *)aH, h32);
  ap[0] = p0; ap[1] = p1; ap[2] = p2; ap[3] = p3;
  an[0] = n0; an[1] = n1; an[2] = n2; an[3] = n3;
  for(m = 0; m < 4; m++){
    const u8 *pm = ap[m];
    int om = nTail4, nm = an[m];
    u32 hm = aH[m];
    while( om + 4 <= nm ){
      hm += PROLLY_GET_U32(pm + om) * PROLLY_XXH_PRIME32_3;
      hm = prollyXxhRotl32(hm, 17) * PROLLY_XXH_PRIME32_4;
      om += 4;
    }
    while( om < nm ){
      hm += (u32)pm[om] * PROLLY_XXH_PRIME32_5;
      hm = prollyXxhRotl32(hm, 11) * PROLLY_XXH_PRIME32_1;
      om++;
    }
    aH[m] = hm;
  }
  h32 = _mm_loadu_si128((const __m128i *)aH);
  h32 = prollyXxhSse2Mul32(_mm_xor_si128(h32, _mm_srli_epi32(h32, 15)), vp2);
  h32 = prollyXxhSse2Mul32(_mm_xor_si128(h32, _mm_srli_epi32(h32, 13)), vp3);
  h32 = _mm_xor_si128(h32, _mm_srli_epi32(h32, 16));
  _mm_storeu_si128((__m128i *)aOut, h32);
}

static SQLITE_INLINE void prollyXXH32x4Straddle16(
  const u8 *p0, int n0, const u8 *p1, int n1,
  const u8 *p2, int n2, const u8 *p3, int n3,
  u32 seed, u32 aOut[4]
){
  static const u8 aZero16[16] = {0};
  __m128i vp1 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_1);
  __m128i vp2 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_2);
  __m128i vp3 = _mm_set1_epi32((int)PROLLY_XXH_PRIME32_3);
  __m128i v1 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2));
  __m128i v2 = _mm_set1_epi32((int)(seed + PROLLY_XXH_PRIME32_2));
  __m128i v3 = _mm_set1_epi32((int)seed);
  __m128i v4 = _mm_set1_epi32((int)(seed - PROLLY_XXH_PRIME32_1));
  __m128i vLen = _mm_set_epi32(n3, n2, n1, n0);
  __m128i h32;
  int minN = n0 < n1 ? n0 : n1;
  int minN2 = n2 < n3 ? n2 : n3;
  int maxN = n0 > n1 ? n0 : n1;
  int maxN2 = n2 > n3 ? n2 : n3;
  int nCommon, nMaxStripes, off = 0, m;
  u32 aH[4];
  const u8 *ap[4];
  int an[4];

  if( minN2 < minN ) minN = minN2;
  if( maxN2 > maxN ) maxN = maxN2;
  nCommon = minN & ~15;
  nMaxStripes = maxN & ~15;
  while( off < nCommon ){
    __m128i r0 = _mm_loadu_si128((const __m128i *)(p0 + off));
    __m128i r1 = _mm_loadu_si128((const __m128i *)(p1 + off));
    __m128i r2 = _mm_loadu_si128((const __m128i *)(p2 + off));
    __m128i r3 = _mm_loadu_si128((const __m128i *)(p3 + off));
    __m128i t0 = _mm_unpacklo_epi32(r0, r1);
    __m128i t1 = _mm_unpackhi_epi32(r0, r1);
    __m128i t2 = _mm_unpacklo_epi32(r2, r3);
    __m128i t3 = _mm_unpackhi_epi32(r2, r3);
    __m128i w0 = _mm_unpacklo_epi64(t0, t2);
    __m128i w1 = _mm_unpackhi_epi64(t0, t2);
    __m128i w2 = _mm_unpacklo_epi64(t1, t3);
    __m128i w3 = _mm_unpackhi_epi64(t1, t3);
    v1 = PROLLY_XXH_ROUND_SSE2(v1, w0, vp1, vp2);
    v2 = PROLLY_XXH_ROUND_SSE2(v2, w1, vp1, vp2);
    v3 = PROLLY_XXH_ROUND_SSE2(v3, w2, vp1, vp2);
    v4 = PROLLY_XXH_ROUND_SSE2(v4, w3, vp1, vp2);
    off += 16;
  }
  while( off < nMaxStripes ){
    int endOff = off + 16;
    const u8 *q0 = endOff <= n0 ? (p0 + off) : aZero16;
    const u8 *q1 = endOff <= n1 ? (p1 + off) : aZero16;
    const u8 *q2 = endOff <= n2 ? (p2 + off) : aZero16;
    const u8 *q3 = endOff <= n3 ? (p3 + off) : aZero16;
    __m128i r0 = _mm_loadu_si128((const __m128i *)q0);
    __m128i r1 = _mm_loadu_si128((const __m128i *)q1);
    __m128i r2 = _mm_loadu_si128((const __m128i *)q2);
    __m128i r3 = _mm_loadu_si128((const __m128i *)q3);
    __m128i t0 = _mm_unpacklo_epi32(r0, r1);
    __m128i t1 = _mm_unpackhi_epi32(r0, r1);
    __m128i t2 = _mm_unpacklo_epi32(r2, r3);
    __m128i t3 = _mm_unpackhi_epi32(r2, r3);
    __m128i w0 = _mm_unpacklo_epi64(t0, t2);
    __m128i w1 = _mm_unpackhi_epi64(t0, t2);
    __m128i w2 = _mm_unpacklo_epi64(t1, t3);
    __m128i w3 = _mm_unpackhi_epi64(t1, t3);
    __m128i mask = _mm_cmpgt_epi32(vLen, _mm_set1_epi32(endOff - 1));
    v1 = _mm_blendv_epi8(v1, PROLLY_XXH_ROUND_SSE2(v1, w0, vp1, vp2), mask);
    v2 = _mm_blendv_epi8(v2, PROLLY_XXH_ROUND_SSE2(v2, w1, vp1, vp2), mask);
    v3 = _mm_blendv_epi8(v3, PROLLY_XXH_ROUND_SSE2(v3, w2, vp1, vp2), mask);
    v4 = _mm_blendv_epi8(v4, PROLLY_XXH_ROUND_SSE2(v4, w3, vp1, vp2), mask);
    off = endOff;
  }
  h32 = _mm_add_epi32(
          _mm_add_epi32(PROLLY_XXH_ROTL_SSE2(v1, 1), PROLLY_XXH_ROTL_SSE2(v2, 7)),
          _mm_add_epi32(PROLLY_XXH_ROTL_SSE2(v3, 12), PROLLY_XXH_ROTL_SSE2(v4, 18)));
  h32 = _mm_add_epi32(h32, vLen);
  _mm_storeu_si128((__m128i *)aH, h32);
  ap[0] = p0; ap[1] = p1; ap[2] = p2; ap[3] = p3;
  an[0] = n0; an[1] = n1; an[2] = n2; an[3] = n3;
  for(m = 0; m < 4; m++){
    const u8 *pm = ap[m];
    int nm = an[m], om = nm & ~15;
    u32 hm = aH[m];
    while( om + 4 <= nm ){
      hm += PROLLY_GET_U32(pm + om) * PROLLY_XXH_PRIME32_3;
      hm = prollyXxhRotl32(hm, 17) * PROLLY_XXH_PRIME32_4;
      om += 4;
    }
    while( om < nm ){
      hm += (u32)pm[om] * PROLLY_XXH_PRIME32_5;
      hm = prollyXxhRotl32(hm, 11) * PROLLY_XXH_PRIME32_1;
      om++;
    }
    aH[m] = hm;
  }
  h32 = _mm_loadu_si128((const __m128i *)aH);
  h32 = prollyXxhSse2Mul32(_mm_xor_si128(h32, _mm_srli_epi32(h32, 15)), vp2);
  h32 = prollyXxhSse2Mul32(_mm_xor_si128(h32, _mm_srli_epi32(h32, 13)), vp3);
  h32 = _mm_xor_si128(h32, _mm_srli_epi32(h32, 16));
  _mm_storeu_si128((__m128i *)aOut, h32);
}

#undef PROLLY_XXH_ROTL_SSE2
#undef PROLLY_XXH_ROUND_SSE2

#else
#define PROLLY_HAS_SIMD_XXH32 0

static SQLITE_INLINE void prollyXXH32x4SameLen(
  const u8 *p0, const u8 *p1, const u8 *p2, const u8 *p3,
  int n, u32 seed, u32 aOut[4]
){
  aOut[0] = prollyXXH32Inline(p0, n, seed);
  aOut[1] = prollyXXH32Inline(p1, n, seed);
  aOut[2] = prollyXXH32Inline(p2, n, seed);
  aOut[3] = prollyXXH32Inline(p3, n, seed);
}

static SQLITE_INLINE void prollyXXH32x4Mixed16(
  const u8 *p0, int n0, const u8 *p1, int n1,
  const u8 *p2, int n2, const u8 *p3, int n3,
  u32 seed, u32 aOut[4]
){
  aOut[0] = prollyXXH32Inline(p0, n0, seed);
  aOut[1] = prollyXXH32Inline(p1, n1, seed);
  aOut[2] = prollyXXH32Inline(p2, n2, seed);
  aOut[3] = prollyXXH32Inline(p3, n3, seed);
}

static SQLITE_INLINE void prollyXXH32x4Straddle16(
  const u8 *p0, int n0, const u8 *p1, int n1,
  const u8 *p2, int n2, const u8 *p3, int n3,
  u32 seed, u32 aOut[4]
){
  aOut[0] = prollyXXH32Inline(p0, n0, seed);
  aOut[1] = prollyXXH32Inline(p1, n1, seed);
  aOut[2] = prollyXXH32Inline(p2, n2, seed);
  aOut[3] = prollyXXH32Inline(p3, n3, seed);
}

#endif

#if PROLLY_HAS_SIMD_XXH32
static SQLITE_INLINE u32 prollyXXH32Min4(const u32 a[4]){
  u32 m0 = a[0] < a[1] ? a[0] : a[1];
  u32 m1 = a[2] < a[3] ? a[2] : a[3];
  return m0 < m1 ? m0 : m1;
}
#endif

#endif
