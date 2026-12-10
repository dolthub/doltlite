/* SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception OR CC0-1.0
**
** Vendored verbatim from https://github.com/BLAKE3-team/BLAKE3 (1.8.5).
** See ext/blake3/LICENSE and ext/blake3/README.md. */

#include "blake3_impl.h"

#include <arm_neon.h>

#ifdef __ARM_BIG_ENDIAN
#error "This implementation only supports little-endian ARM."
// It might be that all we need for big-endian support here is to get the loads
// and stores right, but step zero would be finding a way to test it in CI.
#endif

INLINE uint32x4_t loadu_128(const uint8_t src[16]) {
  // vld1q_u32 has alignment requirements. Don't use it.
  return vreinterpretq_u32_u8(vld1q_u8(src));
}

INLINE void storeu_128(uint32x4_t src, uint8_t dest[16]) {
  // vst1q_u32 has alignment requirements. Don't use it.
  vst1q_u8(dest, vreinterpretq_u8_u32(src));
}

INLINE uint32x4_t add_128(uint32x4_t a, uint32x4_t b) {
  return vaddq_u32(a, b);
}

INLINE uint32x4_t xor_128(uint32x4_t a, uint32x4_t b) {
  return veorq_u32(a, b);
}

INLINE uint32x4_t set1_128(uint32_t x) { return vld1q_dup_u32(&x); }

INLINE uint32x4_t set4(uint32_t a, uint32_t b, uint32_t c, uint32_t d) {
  uint32_t array[4] = {a, b, c, d};
  return vld1q_u32(array);
}

INLINE uint32x4_t rot16_128(uint32x4_t x) {
  // The straightforward implementation would be two shifts and an or, but that's
  // slower on microarchitectures we've tested. See
  // https://github.com/BLAKE3-team/BLAKE3/pull/319.
  // return vorrq_u32(vshrq_n_u32(x, 16), vshlq_n_u32(x, 32 - 16));
  return vreinterpretq_u32_u16(vrev32q_u16(vreinterpretq_u16_u32(x)));
}

INLINE uint32x4_t rot12_128(uint32x4_t x) {
  // See comment in rot16_128.
  // return vorrq_u32(vshrq_n_u32(x, 12), vshlq_n_u32(x, 32 - 12));
  return vsriq_n_u32(vshlq_n_u32(x, 32-12), x, 12);
}

INLINE uint32x4_t rot8_128(uint32x4_t x) {
  // See comment in rot16_128.
  // return vorrq_u32(vshrq_n_u32(x, 8), vshlq_n_u32(x, 32 - 8));
#if defined(__clang__)
  return vreinterpretq_u32_u8(__builtin_shufflevector(vreinterpretq_u8_u32(x), vreinterpretq_u8_u32(x), 1,2,3,0,5,6,7,4,9,10,11,8,13,14,15,12));
#elif __GNUC__ * 10000 + __GNUC_MINOR__ * 100 >=40700
  static const uint8x16_t r8 = {1,2,3,0,5,6,7,4,9,10,11,8,13,14,15,12};
  return vreinterpretq_u32_u8(__builtin_shuffle(vreinterpretq_u8_u32(x), vreinterpretq_u8_u32(x), r8));
#else 
  return vsriq_n_u32(vshlq_n_u32(x, 32-8), x, 8);
#endif
}

INLINE uint32x4_t rot7_128(uint32x4_t x) {
  // See comment in rot16_128.
  // return vorrq_u32(vshrq_n_u32(x, 7), vshlq_n_u32(x, 32 - 7));
  return vsriq_n_u32(vshlq_n_u32(x, 32-7), x, 7);
}

// TODO: compress_neon

// TODO: hash2_neon

/*
 * ----------------------------------------------------------------------------
 * hash4_neon & hash8_neon (2x4 interleaved)
 * ----------------------------------------------------------------------------
 */

INLINE void col_step1_4(uint32x4_t v[16], const uint32x4_t m[16], size_t r) {
  v[0] = add_128(v[0], m[(size_t)MSG_SCHEDULE[r][0]]);
  v[1] = add_128(v[1], m[(size_t)MSG_SCHEDULE[r][2]]);
  v[2] = add_128(v[2], m[(size_t)MSG_SCHEDULE[r][4]]);
  v[3] = add_128(v[3], m[(size_t)MSG_SCHEDULE[r][6]]);
  v[0] = add_128(v[0], v[4]);
  v[1] = add_128(v[1], v[5]);
  v[2] = add_128(v[2], v[6]);
  v[3] = add_128(v[3], v[7]);
  v[12] = xor_128(v[12], v[0]);
  v[13] = xor_128(v[13], v[1]);
  v[14] = xor_128(v[14], v[2]);
  v[15] = xor_128(v[15], v[3]);
  v[12] = rot16_128(v[12]);
  v[13] = rot16_128(v[13]);
  v[14] = rot16_128(v[14]);
  v[15] = rot16_128(v[15]);
  v[8] = add_128(v[8], v[12]);
  v[9] = add_128(v[9], v[13]);
  v[10] = add_128(v[10], v[14]);
  v[11] = add_128(v[11], v[15]);
  v[4] = xor_128(v[4], v[8]);
  v[5] = xor_128(v[5], v[9]);
  v[6] = xor_128(v[6], v[10]);
  v[7] = xor_128(v[7], v[11]);
  v[4] = rot12_128(v[4]);
  v[5] = rot12_128(v[5]);
  v[6] = rot12_128(v[6]);
  v[7] = rot12_128(v[7]);
}

INLINE void col_step2_4(uint32x4_t v[16], const uint32x4_t m[16], size_t r) {
  v[0] = add_128(v[0], m[(size_t)MSG_SCHEDULE[r][1]]);
  v[1] = add_128(v[1], m[(size_t)MSG_SCHEDULE[r][3]]);
  v[2] = add_128(v[2], m[(size_t)MSG_SCHEDULE[r][5]]);
  v[3] = add_128(v[3], m[(size_t)MSG_SCHEDULE[r][7]]);
  v[0] = add_128(v[0], v[4]);
  v[1] = add_128(v[1], v[5]);
  v[2] = add_128(v[2], v[6]);
  v[3] = add_128(v[3], v[7]);
  v[12] = xor_128(v[12], v[0]);
  v[13] = xor_128(v[13], v[1]);
  v[14] = xor_128(v[14], v[2]);
  v[15] = xor_128(v[15], v[3]);
  v[12] = rot8_128(v[12]);
  v[13] = rot8_128(v[13]);
  v[14] = rot8_128(v[14]);
  v[15] = rot8_128(v[15]);
  v[8] = add_128(v[8], v[12]);
  v[9] = add_128(v[9], v[13]);
  v[10] = add_128(v[10], v[14]);
  v[11] = add_128(v[11], v[15]);
  v[4] = xor_128(v[4], v[8]);
  v[5] = xor_128(v[5], v[9]);
  v[6] = xor_128(v[6], v[10]);
  v[7] = xor_128(v[7], v[11]);
  v[4] = rot7_128(v[4]);
  v[5] = rot7_128(v[5]);
  v[6] = rot7_128(v[6]);
  v[7] = rot7_128(v[7]);
}

INLINE void diag_step1_4(uint32x4_t v[16], const uint32x4_t m[16], size_t r) {
  v[0] = add_128(v[0], m[(size_t)MSG_SCHEDULE[r][8]]);
  v[1] = add_128(v[1], m[(size_t)MSG_SCHEDULE[r][10]]);
  v[2] = add_128(v[2], m[(size_t)MSG_SCHEDULE[r][12]]);
  v[3] = add_128(v[3], m[(size_t)MSG_SCHEDULE[r][14]]);
  v[0] = add_128(v[0], v[5]);
  v[1] = add_128(v[1], v[6]);
  v[2] = add_128(v[2], v[7]);
  v[3] = add_128(v[3], v[4]);
  v[15] = xor_128(v[15], v[0]);
  v[12] = xor_128(v[12], v[1]);
  v[13] = xor_128(v[13], v[2]);
  v[14] = xor_128(v[14], v[3]);
  v[15] = rot16_128(v[15]);
  v[12] = rot16_128(v[12]);
  v[13] = rot16_128(v[13]);
  v[14] = rot16_128(v[14]);
  v[10] = add_128(v[10], v[15]);
  v[11] = add_128(v[11], v[12]);
  v[8] = add_128(v[8], v[13]);
  v[9] = add_128(v[9], v[14]);
  v[5] = xor_128(v[5], v[10]);
  v[6] = xor_128(v[6], v[11]);
  v[7] = xor_128(v[7], v[8]);
  v[4] = xor_128(v[4], v[9]);
  v[5] = rot12_128(v[5]);
  v[6] = rot12_128(v[6]);
  v[7] = rot12_128(v[7]);
  v[4] = rot12_128(v[4]);
}

INLINE void diag_step2_4(uint32x4_t v[16], const uint32x4_t m[16], size_t r) {
  v[0] = add_128(v[0], m[(size_t)MSG_SCHEDULE[r][9]]);
  v[1] = add_128(v[1], m[(size_t)MSG_SCHEDULE[r][11]]);
  v[2] = add_128(v[2], m[(size_t)MSG_SCHEDULE[r][13]]);
  v[3] = add_128(v[3], m[(size_t)MSG_SCHEDULE[r][15]]);
  v[0] = add_128(v[0], v[5]);
  v[1] = add_128(v[1], v[6]);
  v[2] = add_128(v[2], v[7]);
  v[3] = add_128(v[3], v[4]);
  v[15] = xor_128(v[15], v[0]);
  v[12] = xor_128(v[12], v[1]);
  v[13] = xor_128(v[13], v[2]);
  v[14] = xor_128(v[14], v[3]);
  v[15] = rot8_128(v[15]);
  v[12] = rot8_128(v[12]);
  v[13] = rot8_128(v[13]);
  v[14] = rot8_128(v[14]);
  v[10] = add_128(v[10], v[15]);
  v[11] = add_128(v[11], v[12]);
  v[8] = add_128(v[8], v[13]);
  v[9] = add_128(v[9], v[14]);
  v[5] = xor_128(v[5], v[10]);
  v[6] = xor_128(v[6], v[11]);
  v[7] = xor_128(v[7], v[8]);
  v[4] = xor_128(v[4], v[9]);
  v[5] = rot7_128(v[5]);
  v[6] = rot7_128(v[6]);
  v[7] = rot7_128(v[7]);
  v[4] = rot7_128(v[4]);
}

INLINE void round_fn4(uint32x4_t v[16], const uint32x4_t m[16], size_t r) {
  col_step1_4(v, m, r);
  col_step2_4(v, m, r);
  diag_step1_4(v, m, r);
  diag_step2_4(v, m, r);
}

INLINE void round_fn8(uint32x4_t va[16], uint32x4_t vb[16],
                      const uint32x4_t ma[16], const uint32x4_t mb[16],
                      size_t r) {
  col_step1_4(va, ma, r);
  col_step1_4(vb, mb, r);
  col_step2_4(va, ma, r);
  col_step2_4(vb, mb, r);
  diag_step1_4(va, ma, r);
  diag_step1_4(vb, mb, r);
  diag_step2_4(va, ma, r);
  diag_step2_4(vb, mb, r);
}

INLINE void compress_block4_neon(const uint32x4_t h[8], const uint32x4_t m[16],
                                 uint32x4_t ctr_lo, uint32x4_t ctr_hi,
                                 uint32x4_t blen, uint32x4_t bflags,
                                 uint32x4_t out[8]) {
  size_t w;
  uint32x4_t v[16] = {
      h[0],            h[1],            h[2],            h[3],
      h[4],            h[5],            h[6],            h[7],
      set1_128(IV[0]), set1_128(IV[1]), set1_128(IV[2]), set1_128(IV[3]),
      ctr_lo,          ctr_hi,          blen,            bflags,
  };
  round_fn4(v, m, 0);
  round_fn4(v, m, 1);
  round_fn4(v, m, 2);
  round_fn4(v, m, 3);
  round_fn4(v, m, 4);
  round_fn4(v, m, 5);
  round_fn4(v, m, 6);
  for (w = 0; w < 8; w++) {
    out[w] = xor_128(v[w], v[w + 8]);
  }
}

INLINE void compress_block8_neon(
    const uint32x4_t ha[8], const uint32x4_t hb[8],
    const uint32x4_t ma[16], const uint32x4_t mb[16],
    uint32x4_t ctr_lo_a, uint32x4_t ctr_lo_b,
    uint32x4_t ctr_hi_a, uint32x4_t ctr_hi_b,
    uint32x4_t blen_a, uint32x4_t blen_b,
    uint32x4_t bflags_a, uint32x4_t bflags_b,
    uint32x4_t out_a[8], uint32x4_t out_b[8]) {
  size_t w;
  uint32x4_t iv0 = set1_128(IV[0]);
  uint32x4_t iv1 = set1_128(IV[1]);
  uint32x4_t iv2 = set1_128(IV[2]);
  uint32x4_t iv3 = set1_128(IV[3]);
  uint32x4_t va[16] = {
      ha[0],    ha[1],    ha[2],  ha[3],  ha[4],  ha[5],  ha[6],    ha[7],
      iv0,      iv1,      iv2,    iv3,    ctr_lo_a, ctr_hi_a, blen_a, bflags_a,
  };
  uint32x4_t vb[16] = {
      hb[0],    hb[1],    hb[2],  hb[3],  hb[4],  hb[5],  hb[6],    hb[7],
      iv0,      iv1,      iv2,    iv3,    ctr_lo_b, ctr_hi_b, blen_b, bflags_b,
  };
  round_fn8(va, vb, ma, mb, 0);
  round_fn8(va, vb, ma, mb, 1);
  round_fn8(va, vb, ma, mb, 2);
  round_fn8(va, vb, ma, mb, 3);
  round_fn8(va, vb, ma, mb, 4);
  round_fn8(va, vb, ma, mb, 5);
  round_fn8(va, vb, ma, mb, 6);
  for (w = 0; w < 8; w++) {
    out_a[w] = xor_128(va[w], va[w + 8]);
    out_b[w] = xor_128(vb[w], vb[w + 8]);
  }
}

INLINE void transpose_vecs_128(uint32x4_t vecs[4]) {
  // Individually transpose the four 2x2 sub-matrices in each corner.
  uint32x4x2_t rows01 = vtrnq_u32(vecs[0], vecs[1]);
  uint32x4x2_t rows23 = vtrnq_u32(vecs[2], vecs[3]);

  // Swap the top-right and bottom-left 2x2s (which just got transposed).
  vecs[0] =
      vcombine_u32(vget_low_u32(rows01.val[0]), vget_low_u32(rows23.val[0]));
  vecs[1] =
      vcombine_u32(vget_low_u32(rows01.val[1]), vget_low_u32(rows23.val[1]));
  vecs[2] =
      vcombine_u32(vget_high_u32(rows01.val[0]), vget_high_u32(rows23.val[0]));
  vecs[3] =
      vcombine_u32(vget_high_u32(rows01.val[1]), vget_high_u32(rows23.val[1]));
}

INLINE void transpose_msg_vecs4(const uint8_t *const *inputs,
                                size_t block_offset, uint32x4_t out[16]) {
  out[0] = loadu_128(&inputs[0][block_offset + 0 * sizeof(uint32x4_t)]);
  out[1] = loadu_128(&inputs[1][block_offset + 0 * sizeof(uint32x4_t)]);
  out[2] = loadu_128(&inputs[2][block_offset + 0 * sizeof(uint32x4_t)]);
  out[3] = loadu_128(&inputs[3][block_offset + 0 * sizeof(uint32x4_t)]);
  out[4] = loadu_128(&inputs[0][block_offset + 1 * sizeof(uint32x4_t)]);
  out[5] = loadu_128(&inputs[1][block_offset + 1 * sizeof(uint32x4_t)]);
  out[6] = loadu_128(&inputs[2][block_offset + 1 * sizeof(uint32x4_t)]);
  out[7] = loadu_128(&inputs[3][block_offset + 1 * sizeof(uint32x4_t)]);
  out[8] = loadu_128(&inputs[0][block_offset + 2 * sizeof(uint32x4_t)]);
  out[9] = loadu_128(&inputs[1][block_offset + 2 * sizeof(uint32x4_t)]);
  out[10] = loadu_128(&inputs[2][block_offset + 2 * sizeof(uint32x4_t)]);
  out[11] = loadu_128(&inputs[3][block_offset + 2 * sizeof(uint32x4_t)]);
  out[12] = loadu_128(&inputs[0][block_offset + 3 * sizeof(uint32x4_t)]);
  out[13] = loadu_128(&inputs[1][block_offset + 3 * sizeof(uint32x4_t)]);
  out[14] = loadu_128(&inputs[2][block_offset + 3 * sizeof(uint32x4_t)]);
  out[15] = loadu_128(&inputs[3][block_offset + 3 * sizeof(uint32x4_t)]);
  transpose_vecs_128(&out[0]);
  transpose_vecs_128(&out[4]);
  transpose_vecs_128(&out[8]);
  transpose_vecs_128(&out[12]);
}

INLINE void load_counters4(uint64_t counter, bool increment_counter,
                           uint32x4_t *out_low, uint32x4_t *out_high) {
  uint64_t mask = (increment_counter ? ~0 : 0);
  *out_low = set4(
      counter_low(counter + (mask & 0)), counter_low(counter + (mask & 1)),
      counter_low(counter + (mask & 2)), counter_low(counter + (mask & 3)));
  *out_high = set4(
      counter_high(counter + (mask & 0)), counter_high(counter + (mask & 1)),
      counter_high(counter + (mask & 2)), counter_high(counter + (mask & 3)));
}

static void blake3_hash4_neon(const uint8_t *const *inputs, size_t blocks,
                              const uint32_t key[8], uint64_t counter,
                              bool increment_counter, uint8_t flags,
                              uint8_t flags_start, uint8_t flags_end, 
                              uint8_t *out) {
  uint32x4_t h_vecs[8] = {
      set1_128(key[0]), set1_128(key[1]), set1_128(key[2]), set1_128(key[3]),
      set1_128(key[4]), set1_128(key[5]), set1_128(key[6]), set1_128(key[7]),
  };
  uint32x4_t counter_low_vec, counter_high_vec;
  load_counters4(counter, increment_counter, &counter_low_vec,
                 &counter_high_vec);
  uint8_t block_flags = flags | flags_start;

  for (size_t block = 0; block < blocks; block++) {
    if (block + 1 == blocks) {
      block_flags |= flags_end;
    }
    uint32x4_t block_len_vec = set1_128(BLAKE3_BLOCK_LEN);
    uint32x4_t block_flags_vec = set1_128(block_flags);
    uint32x4_t msg_vecs[16];
    transpose_msg_vecs4(inputs, block * BLAKE3_BLOCK_LEN, msg_vecs);

    uint32x4_t v[16] = {
        h_vecs[0],       h_vecs[1],        h_vecs[2],       h_vecs[3],
        h_vecs[4],       h_vecs[5],        h_vecs[6],       h_vecs[7],
        set1_128(IV[0]), set1_128(IV[1]),  set1_128(IV[2]), set1_128(IV[3]),
        counter_low_vec, counter_high_vec, block_len_vec,   block_flags_vec,
    };
    round_fn4(v, msg_vecs, 0);
    round_fn4(v, msg_vecs, 1);
    round_fn4(v, msg_vecs, 2);
    round_fn4(v, msg_vecs, 3);
    round_fn4(v, msg_vecs, 4);
    round_fn4(v, msg_vecs, 5);
    round_fn4(v, msg_vecs, 6);
    h_vecs[0] = xor_128(v[0], v[8]);
    h_vecs[1] = xor_128(v[1], v[9]);
    h_vecs[2] = xor_128(v[2], v[10]);
    h_vecs[3] = xor_128(v[3], v[11]);
    h_vecs[4] = xor_128(v[4], v[12]);
    h_vecs[5] = xor_128(v[5], v[13]);
    h_vecs[6] = xor_128(v[6], v[14]);
    h_vecs[7] = xor_128(v[7], v[15]);

    block_flags = flags;
  }

  transpose_vecs_128(&h_vecs[0]);
  transpose_vecs_128(&h_vecs[4]);
  // The first four vecs now contain the first half of each output, and the
  // second four vecs contain the second half of each output.
  storeu_128(h_vecs[0], &out[0 * sizeof(uint32x4_t)]);
  storeu_128(h_vecs[4], &out[1 * sizeof(uint32x4_t)]);
  storeu_128(h_vecs[1], &out[2 * sizeof(uint32x4_t)]);
  storeu_128(h_vecs[5], &out[3 * sizeof(uint32x4_t)]);
  storeu_128(h_vecs[2], &out[4 * sizeof(uint32x4_t)]);
  storeu_128(h_vecs[6], &out[5 * sizeof(uint32x4_t)]);
  storeu_128(h_vecs[3], &out[6 * sizeof(uint32x4_t)]);
  storeu_128(h_vecs[7], &out[7 * sizeof(uint32x4_t)]);
}

static BLAKE3_NOINLINE void blake3_hash8_neon(
    const uint8_t *const *inputs, size_t n_valid, size_t blocks,
    const uint32_t key[8], uint64_t counter, bool increment_counter,
    uint8_t flags, uint8_t flags_start, uint8_t flags_end, uint8_t *out) {
  const uint8_t *in_a[4];
  const uint8_t *in_b[4];
  uint32x4_t ha[8];
  uint32x4_t hb[8];
  uint32x4_t ctr_lo_a, ctr_hi_a, ctr_lo_b, ctr_hi_b;
  uint8_t block_flags;
  size_t l, block;

  for (l = 0; l < 4; l++) {
    in_a[l] = inputs[l];
    in_b[l] = (4 + l < n_valid) ? inputs[4 + l] : inputs[0];
  }
  for (l = 0; l < 8; l++) {
    ha[l] = set1_128(key[l]);
    hb[l] = ha[l];
  }
  load_counters4(counter, increment_counter, &ctr_lo_a, &ctr_hi_a);
  load_counters4(increment_counter ? counter + 4 : counter, increment_counter,
                 &ctr_lo_b, &ctr_hi_b);
  block_flags = flags | flags_start;

  for (block = 0; block < blocks; block++) {
    uint32x4_t block_len_vec;
    uint32x4_t block_flags_vec;
    uint32x4_t ma[16], mb[16];
    if (block + 1 == blocks) {
      block_flags |= flags_end;
    }
    block_len_vec = set1_128(BLAKE3_BLOCK_LEN);
    block_flags_vec = set1_128(block_flags);
    transpose_msg_vecs4(in_a, block * BLAKE3_BLOCK_LEN, ma);
    transpose_msg_vecs4(in_b, block * BLAKE3_BLOCK_LEN, mb);
    compress_block8_neon(ha, hb, ma, mb, ctr_lo_a, ctr_lo_b, ctr_hi_a,
                         ctr_hi_b, block_len_vec, block_len_vec,
                         block_flags_vec, block_flags_vec, ha, hb);
    block_flags = flags;
  }

  transpose_vecs_128(&ha[0]);
  transpose_vecs_128(&ha[4]);
  transpose_vecs_128(&hb[0]);
  transpose_vecs_128(&hb[4]);
  for (l = 0; l < 4; l++) {
    storeu_128(ha[l], &out[l * BLAKE3_OUT_LEN]);
    storeu_128(ha[4 + l], &out[l * BLAKE3_OUT_LEN + sizeof(uint32x4_t)]);
  }
  for (l = 4; l < n_valid; l++) {
    storeu_128(hb[l - 4], &out[l * BLAKE3_OUT_LEN]);
    storeu_128(hb[l], &out[l * BLAKE3_OUT_LEN + sizeof(uint32x4_t)]);
  }
}

/*
 * ----------------------------------------------------------------------------
 * hash_many_neon
 * ----------------------------------------------------------------------------
 */

void blake3_compress_in_place_portable(uint32_t cv[8],
                                       const uint8_t block[BLAKE3_BLOCK_LEN],
                                       uint8_t block_len, uint64_t counter,
                                       uint8_t flags);

INLINE void hash_one_neon(const uint8_t *input, size_t blocks,
                          const uint32_t key[8], uint64_t counter,
                          uint8_t flags, uint8_t flags_start, uint8_t flags_end,
                          uint8_t out[BLAKE3_OUT_LEN]) {
  uint32_t cv[8];
  memcpy(cv, key, BLAKE3_KEY_LEN);
  uint8_t block_flags = flags | flags_start;
  while (blocks > 0) {
    if (blocks == 1) {
      block_flags |= flags_end;
    }
    // TODO: Implement compress_neon. However note that according to
    // https://github.com/BLAKE2/BLAKE2/commit/7965d3e6e1b4193438b8d3a656787587d2579227,
    // compress_neon might not be any faster than compress_portable.
    blake3_compress_in_place_portable(cv, input, BLAKE3_BLOCK_LEN, counter,
                                      block_flags);
    input = &input[BLAKE3_BLOCK_LEN];
    blocks -= 1;
    block_flags = flags;
  }
  memcpy(out, cv, BLAKE3_OUT_LEN);
}

void blake3_hash_many_neon(const uint8_t *const *inputs, size_t num_inputs,
                           size_t blocks, const uint32_t key[8],
                           uint64_t counter, bool increment_counter,
                           uint8_t flags, uint8_t flags_start,
                           uint8_t flags_end, uint8_t *out) {
  while (num_inputs >= 5) {
    size_t batch = (num_inputs < 8) ? num_inputs : 8;
    blake3_hash8_neon(inputs, batch, blocks, key, counter, increment_counter,
                      flags, flags_start, flags_end, out);
    if (increment_counter) {
      counter += batch;
    }
    inputs += batch;
    num_inputs -= batch;
    out = &out[batch * BLAKE3_OUT_LEN];
  }
  while (num_inputs >= 4) {
    blake3_hash4_neon(inputs, blocks, key, counter, increment_counter, flags,
                      flags_start, flags_end, out);
    if (increment_counter) {
      counter += 4;
    }
    inputs += 4;
    num_inputs -= 4;
    out = &out[4 * BLAKE3_OUT_LEN];
  }
  while (num_inputs > 0) {
    hash_one_neon(inputs[0], blocks, key, counter, flags, flags_start,
                  flags_end, out);
    if (increment_counter) {
      counter += 1;
    }
    inputs += 1;
    num_inputs -= 1;
    out = &out[BLAKE3_OUT_LEN];
  }
}

/* DOLTLITE: transpose 4 independent 64-byte blocks into 16 NEON msg vecs. */
INLINE void transpose_blk_vecs4(const uint8_t *const blk[4],
                                uint32x4_t out[16]) {
  for (size_t w = 0; w < 4; w++) {
    out[4 * w + 0] = loadu_128(blk[0] + w * sizeof(uint32x4_t));
    out[4 * w + 1] = loadu_128(blk[1] + w * sizeof(uint32x4_t));
    out[4 * w + 2] = loadu_128(blk[2] + w * sizeof(uint32x4_t));
    out[4 * w + 3] = loadu_128(blk[3] + w * sizeof(uint32x4_t));
    transpose_vecs_128(&out[4 * w]);
  }
}

/* DOLTLITE: hash 1..3 full 1024B chunks plus 1 partial tail (1..1023B) in a
** single 4-wide NEON pass. */
void blake3_hash_chunks_tail_neon(const uint8_t *const *full_chunks,
                                  size_t num_full, const uint8_t *tail,
                                  size_t tail_len, const uint32_t key[8],
                                  uint64_t counter, uint8_t flags,
                                  uint8_t *out) {
  static const uint8_t zeros[BLAKE3_BLOCK_LEN] = {0};
  uint8_t tail_last_buf[BLAKE3_BLOCK_LEN];
  const size_t tail_blocks =
      (tail_len + BLAKE3_BLOCK_LEN - 1) / BLAKE3_BLOCK_LEN;
  const size_t last_len = tail_len - (tail_blocks - 1) * BLAKE3_BLOCK_LEN;
  const uint8_t *tail_last_ptr;
  if (last_len < BLAKE3_BLOCK_LEN) {
    memcpy(tail_last_buf, tail + (tail_blocks - 1) * BLAKE3_BLOCK_LEN,
           last_len);
    memset(tail_last_buf + last_len, 0, BLAKE3_BLOCK_LEN - last_len);
    tail_last_ptr = tail_last_buf;
  } else {
    tail_last_ptr = tail + (tail_blocks - 1) * BLAKE3_BLOCK_LEN;
  }

  uint32x4_t h_vecs[8] = {
      set1_128(key[0]), set1_128(key[1]), set1_128(key[2]), set1_128(key[3]),
      set1_128(key[4]), set1_128(key[5]), set1_128(key[6]), set1_128(key[7]),
  };
  uint32x4_t saved_tail[8] = {
      h_vecs[0], h_vecs[1], h_vecs[2], h_vecs[3],
      h_vecs[4], h_vecs[5], h_vecs[6], h_vecs[7],
  };
  uint32x4_t counter_low_vec, counter_high_vec;
  load_counters4(counter, true, &counter_low_vec, &counter_high_vec);

  for (size_t b = 0; b < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN; b++) {
    const uint8_t *blk[4];
    for (size_t l = 0; l < num_full; l++) {
      blk[l] = full_chunks[l] + b * BLAKE3_BLOCK_LEN;
    }
    if (b + 1 < tail_blocks) {
      blk[num_full] = tail + b * BLAKE3_BLOCK_LEN;
    } else if (b + 1 == tail_blocks) {
      blk[num_full] = tail_last_ptr;
    } else {
      blk[num_full] = zeros;
    }
    for (size_t l = num_full + 1; l < 4; l++) {
      blk[l] = zeros;
    }

    uint8_t base_flags =
        flags | (b == 0 ? CHUNK_START : 0) |
        (b + 1 == BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN ? CHUNK_END : 0);
    uint32x4_t block_len_vec;
    uint32x4_t block_flags_vec;
    if (b + 1 == tail_blocks) {
      uint32_t bl[4], fl[4];
      for (size_t l = 0; l < 4; l++) {
        bl[l] = BLAKE3_BLOCK_LEN;
        fl[l] = base_flags;
      }
      bl[num_full] = (uint32_t)last_len;
      fl[num_full] = (uint32_t)(base_flags | CHUNK_END);
      block_len_vec = vld1q_u32(bl);
      block_flags_vec = vld1q_u32(fl);
    } else {
      block_len_vec = set1_128(BLAKE3_BLOCK_LEN);
      block_flags_vec = set1_128(base_flags);
    }

    uint32x4_t msg_vecs[16];
    transpose_blk_vecs4(blk, msg_vecs);

    uint32x4_t v[16] = {
        h_vecs[0],       h_vecs[1],        h_vecs[2],       h_vecs[3],
        h_vecs[4],       h_vecs[5],        h_vecs[6],       h_vecs[7],
        set1_128(IV[0]), set1_128(IV[1]),  set1_128(IV[2]), set1_128(IV[3]),
        counter_low_vec, counter_high_vec, block_len_vec,   block_flags_vec,
    };
    round_fn4(v, msg_vecs, 0);
    round_fn4(v, msg_vecs, 1);
    round_fn4(v, msg_vecs, 2);
    round_fn4(v, msg_vecs, 3);
    round_fn4(v, msg_vecs, 4);
    round_fn4(v, msg_vecs, 5);
    round_fn4(v, msg_vecs, 6);
    for (size_t w = 0; w < 8; w++) {
      h_vecs[w] = xor_128(v[w], v[w + 8]);
    }
    if (b + 1 == tail_blocks && tail_blocks < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN) {
      for (size_t w = 0; w < 8; w++) {
        saved_tail[w] = h_vecs[w];
      }
    }
  }

  if (tail_blocks < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN) {
    uint32_t mask_arr[4] = {0};
    mask_arr[num_full] = 0xffffffffu;
    uint32x4_t tmask = vld1q_u32(mask_arr);
    for (size_t w = 0; w < 8; w++) {
      h_vecs[w] = vbslq_u32(tmask, saved_tail[w], h_vecs[w]);
    }
  }

  transpose_vecs_128(&h_vecs[0]);
  transpose_vecs_128(&h_vecs[4]);
  for (size_t l = 0; l <= num_full; l++) {
    storeu_128(h_vecs[l], &out[l * BLAKE3_OUT_LEN]);
    storeu_128(h_vecs[4 + l], &out[l * BLAKE3_OUT_LEN + sizeof(uint32x4_t)]);
  }
}

/* DOLTLITE: hash 4..7 full 1024B chunks plus 1 partial tail (1..1023B) in a
** single 2x4 interleaved 8-wide NEON pass. */
void blake3_hash_chunks_tail8_neon(const uint8_t *const *full_chunks,
                                   size_t num_full, const uint8_t *tail,
                                   size_t tail_len, const uint32_t key[8],
                                   uint64_t counter, uint8_t flags,
                                   uint8_t *out) {
  static const uint8_t zeros[BLAKE3_BLOCK_LEN] = {0};
  uint8_t tail_last_buf[BLAKE3_BLOCK_LEN];
  const size_t tail_blocks =
      (tail_len + BLAKE3_BLOCK_LEN - 1) / BLAKE3_BLOCK_LEN;
  const size_t last_len = tail_len - (tail_blocks - 1) * BLAKE3_BLOCK_LEN;
  const size_t t_lane = num_full - 4;
  const uint8_t *tail_last_ptr;
  uint32x4_t ha[8], hb[8], saved_tail[8];
  uint32x4_t ctr_lo_a, ctr_hi_a, ctr_lo_b, ctr_hi_b;
  size_t l, b, w;

  if (last_len < BLAKE3_BLOCK_LEN) {
    memcpy(tail_last_buf, tail + (tail_blocks - 1) * BLAKE3_BLOCK_LEN,
           last_len);
    memset(tail_last_buf + last_len, 0, BLAKE3_BLOCK_LEN - last_len);
    tail_last_ptr = tail_last_buf;
  } else {
    tail_last_ptr = tail + (tail_blocks - 1) * BLAKE3_BLOCK_LEN;
  }

  for (w = 0; w < 8; w++) {
    ha[w] = set1_128(key[w]);
    hb[w] = ha[w];
    saved_tail[w] = hb[w];
  }
  load_counters4(counter, true, &ctr_lo_a, &ctr_hi_a);
  load_counters4(counter + 4, true, &ctr_lo_b, &ctr_hi_b);

  for (b = 0; b < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN; b++) {
    const uint8_t *blk_a[4];
    const uint8_t *blk_b[4];
    uint8_t base_flags;
    uint32x4_t blen_a, bflags_a, blen_b, bflags_b;
    uint32x4_t ma[16], mb[16];

    for (l = 0; l < 4; l++) {
      blk_a[l] = full_chunks[l] + b * BLAKE3_BLOCK_LEN;
    }
    for (l = 0; l < t_lane; l++) {
      blk_b[l] = full_chunks[4 + l] + b * BLAKE3_BLOCK_LEN;
    }
    if (b + 1 < tail_blocks) {
      blk_b[t_lane] = tail + b * BLAKE3_BLOCK_LEN;
    } else if (b + 1 == tail_blocks) {
      blk_b[t_lane] = tail_last_ptr;
    } else {
      blk_b[t_lane] = zeros;
    }
    for (l = t_lane + 1; l < 4; l++) {
      blk_b[l] = zeros;
    }

    base_flags =
        flags | (b == 0 ? CHUNK_START : 0) |
        (b + 1 == BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN ? CHUNK_END : 0);
    blen_a = set1_128(BLAKE3_BLOCK_LEN);
    bflags_a = set1_128(base_flags);
    if (b + 1 == tail_blocks) {
      uint32_t bl[4], fl[4];
      for (l = 0; l < 4; l++) {
        bl[l] = BLAKE3_BLOCK_LEN;
        fl[l] = base_flags;
      }
      bl[t_lane] = (uint32_t)last_len;
      fl[t_lane] = (uint32_t)(base_flags | CHUNK_END);
      blen_b = vld1q_u32(bl);
      bflags_b = vld1q_u32(fl);
    } else {
      blen_b = blen_a;
      bflags_b = bflags_a;
    }

    transpose_blk_vecs4(blk_a, ma);
    transpose_blk_vecs4(blk_b, mb);
    compress_block8_neon(ha, hb, ma, mb, ctr_lo_a, ctr_lo_b, ctr_hi_a,
                         ctr_hi_b, blen_a, blen_b, bflags_a, bflags_b, ha, hb);
    if (b + 1 == tail_blocks &&
        tail_blocks < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN) {
      for (w = 0; w < 8; w++) {
        saved_tail[w] = hb[w];
      }
    }
  }

  if (tail_blocks < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN) {
    uint32_t mask_arr[4] = {0, 0, 0, 0};
    uint32x4_t tmask;
    mask_arr[t_lane] = 0xffffffffu;
    tmask = vld1q_u32(mask_arr);
    for (w = 0; w < 8; w++) {
      hb[w] = vbslq_u32(tmask, saved_tail[w], hb[w]);
    }
  }

  transpose_vecs_128(&ha[0]);
  transpose_vecs_128(&ha[4]);
  transpose_vecs_128(&hb[0]);
  transpose_vecs_128(&hb[4]);
  for (l = 0; l < 4; l++) {
    storeu_128(ha[l], &out[l * BLAKE3_OUT_LEN]);
    storeu_128(ha[4 + l], &out[l * BLAKE3_OUT_LEN + sizeof(uint32x4_t)]);
  }
  for (l = 0; l <= t_lane; l++) {
    storeu_128(hb[l], &out[(4 + l) * BLAKE3_OUT_LEN]);
    storeu_128(hb[4 + l], &out[(4 + l) * BLAKE3_OUT_LEN + sizeof(uint32x4_t)]);
  }
}

/* DOLTLITE: hash 1..4 full 1024B chunks with arbitrary per-lane chunk counters
** in 4-wide NEON. */
static BLAKE3_NOINLINE void blake3_hash_full_chunks4_neon(
    const uint8_t *const *inputs, const uint32_t *counters, size_t n,
    uint8_t *const *outs) {
  const uint8_t *in[4];
  uint32_t ctr[4];
  uint32x4_t h_vecs[8];
  uint32x4_t counter_low_vec, counter_high_vec;
  uint8_t block_flags;
  size_t l, block;

  for (l = 0; l < 4; l++) {
    in[l] = l < n ? inputs[l] : inputs[0];
    ctr[l] = l < n ? counters[l] : 0;
  }
  for (l = 0; l < 8; l++) {
    h_vecs[l] = set1_128(IV[l]);
  }
  counter_low_vec = vld1q_u32(ctr);
  counter_high_vec = set1_128(0);
  block_flags = CHUNK_START;

  for (block = 0; block < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN; block++) {
    uint32x4_t block_len_vec;
    uint32x4_t block_flags_vec;
    uint32x4_t msg_vecs[16];
    if (block + 1 == BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN) {
      block_flags |= CHUNK_END;
    }
    block_len_vec = set1_128(BLAKE3_BLOCK_LEN);
    block_flags_vec = set1_128(block_flags);
    transpose_msg_vecs4(in, block * BLAKE3_BLOCK_LEN, msg_vecs);
    compress_block4_neon(h_vecs, msg_vecs, counter_low_vec, counter_high_vec,
                         block_len_vec, block_flags_vec, h_vecs);
    block_flags = 0;
  }

  transpose_vecs_128(&h_vecs[0]);
  transpose_vecs_128(&h_vecs[4]);
  for (l = 0; l < n; l++) {
    storeu_128(h_vecs[l], outs[l]);
    storeu_128(h_vecs[4 + l], outs[l] + sizeof(uint32x4_t));
  }
}

/* DOLTLITE: hash 5..8 full 1024B chunks with arbitrary per-lane chunk counters
** in 2x4 interleaved 8-wide NEON to hide the 32-cycle half-round dependency. */
static BLAKE3_NOINLINE void blake3_hash_full_chunks8_neon(
    const uint8_t *const *inputs, const uint32_t *counters, size_t n,
    uint8_t *const *outs) {
  const uint8_t *in_a[4];
  const uint8_t *in_b[4];
  uint32_t ctr_a[4];
  uint32_t ctr_b[4];
  uint32x4_t ha[8], hb[8];
  uint32x4_t ctr_lo_a, ctr_lo_b, ctr_hi;
  uint8_t block_flags;
  size_t l, block;

  for (l = 0; l < 4; l++) {
    in_a[l] = inputs[l];
    ctr_a[l] = counters[l];
    in_b[l] = (4 + l < n) ? inputs[4 + l] : inputs[0];
    ctr_b[l] = (4 + l < n) ? counters[4 + l] : 0;
  }
  for (l = 0; l < 8; l++) {
    ha[l] = set1_128(IV[l]);
    hb[l] = ha[l];
  }
  ctr_lo_a = vld1q_u32(ctr_a);
  ctr_lo_b = vld1q_u32(ctr_b);
  ctr_hi = set1_128(0);
  block_flags = CHUNK_START;

  for (block = 0; block < BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN; block++) {
    uint32x4_t block_len_vec;
    uint32x4_t block_flags_vec;
    uint32x4_t ma[16], mb[16];
    if (block + 1 == BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN) {
      block_flags |= CHUNK_END;
    }
    block_len_vec = set1_128(BLAKE3_BLOCK_LEN);
    block_flags_vec = set1_128(block_flags);
    transpose_msg_vecs4(in_a, block * BLAKE3_BLOCK_LEN, ma);
    transpose_msg_vecs4(in_b, block * BLAKE3_BLOCK_LEN, mb);
    compress_block8_neon(ha, hb, ma, mb, ctr_lo_a, ctr_lo_b, ctr_hi, ctr_hi,
                         block_len_vec, block_len_vec, block_flags_vec,
                         block_flags_vec, ha, hb);
    block_flags = 0;
  }

  transpose_vecs_128(&ha[0]);
  transpose_vecs_128(&ha[4]);
  transpose_vecs_128(&hb[0]);
  transpose_vecs_128(&hb[4]);
  for (l = 0; l < 4; l++) {
    storeu_128(ha[l], outs[l]);
    storeu_128(ha[4 + l], outs[l] + sizeof(uint32x4_t));
  }
  for (l = 4; l < n; l++) {
    storeu_128(hb[l - 4], outs[l]);
    storeu_128(hb[l], outs[l] + sizeof(uint32x4_t));
  }
}

/* DOLTLITE: hash n full 1024B chunks with arbitrary per-lane chunk counters
** (linear chunk packing across heterogeneous buffers in oneshot_many). */
void blake3_hash_full_chunks_neon(const uint8_t *const *inputs,
                                  const uint32_t *counters, size_t n,
                                  uint8_t *const *outs) {
  while (n > 4) {
    size_t batch = (n < 8) ? n : 8;
    blake3_hash_full_chunks8_neon(inputs, counters, batch, outs);
    inputs += batch;
    counters += batch;
    outs += batch;
    n -= batch;
  }
  if (n > 0) {
    blake3_hash_full_chunks4_neon(inputs, counters, n, outs);
  }
}

/* DOLTLITE: hash 1..4 variable-length chunk tails in 4-wide NEON.
** Idle lanes compress zeros and preserve their chaining value. */
void blake3_hash_tails4_neon(const blake3_tail *a, size_t n) {
  static const uint8_t zeros[BLAKE3_BLOCK_LEN] = {0};
  uint8_t pad[4][BLAKE3_BLOCK_LEN];
  const uint8_t *last_blk[4];
  uint32_t last_len[4];
  size_t blocks[4];
  uint32_t ctr_lo[4] = {0, 0, 0, 0};
  uint32_t ctr_hi[4] = {0, 0, 0, 0};
  uint32x4_t h_vecs[8];
  uint32x4_t counter_low_vec, counter_high_vec;
  size_t max_blocks = 0;
  size_t min_blocks = (n == 4) ? (BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN + 1) : 0;
  size_t l, b, w;

  for (l = 0; l < 4; l++) {
    if (l < n) {
      size_t blks =
          a[l].len ? (a[l].len + BLAKE3_BLOCK_LEN - 1) / BLAKE3_BLOCK_LEN : 1;
      size_t rem = a[l].len - (blks - 1) * BLAKE3_BLOCK_LEN;
      blocks[l] = blks;
      if (blks > max_blocks) max_blocks = blks;
      if (blks < min_blocks) min_blocks = blks;
      last_len[l] = (uint32_t)rem;
      if (rem < BLAKE3_BLOCK_LEN) {
        if (rem > 0) {
          memcpy(pad[l], a[l].p + (blks - 1) * BLAKE3_BLOCK_LEN, rem);
        }
        memset(pad[l] + rem, 0, BLAKE3_BLOCK_LEN - rem);
        last_blk[l] = pad[l];
      } else {
        last_blk[l] = a[l].p + (blks - 1) * BLAKE3_BLOCK_LEN;
      }
      ctr_lo[l] = counter_low(a[l].counter);
      ctr_hi[l] = counter_high(a[l].counter);
    } else {
      blocks[l] = 0;
      last_len[l] = 0;
      last_blk[l] = zeros;
    }
  }

  for (w = 0; w < 8; w++) {
    h_vecs[w] = set1_128(IV[w]);
  }
  counter_low_vec = vld1q_u32(ctr_lo);
  counter_high_vec = vld1q_u32(ctr_hi);

  for (b = 0; b < max_blocks; b++) {
    const uint8_t *blk[4];
    uint32x4_t block_len_vec;
    uint32x4_t block_flags_vec;
    uint32x4_t msg_vecs[16];
    const bool all_active = (b + 1 < min_blocks);
    uint32_t mask[4];

    if (all_active) {
      for (l = 0; l < 4; l++) {
        blk[l] = a[l].p + b * BLAKE3_BLOCK_LEN;
      }
      block_len_vec = set1_128(BLAKE3_BLOCK_LEN);
      block_flags_vec = set1_128(b == 0 ? CHUNK_START : 0);
    } else {
      uint32_t bl[4], fl[4];
      for (l = 0; l < 4; l++) {
        if (b + 1 < blocks[l]) {
          blk[l] = a[l].p + b * BLAKE3_BLOCK_LEN;
          bl[l] = BLAKE3_BLOCK_LEN;
          fl[l] = (b == 0 ? CHUNK_START : 0);
          mask[l] = 0xffffffffu;
        } else if (b + 1 == blocks[l]) {
          blk[l] = last_blk[l];
          bl[l] = last_len[l];
          fl[l] = (b == 0 ? CHUNK_START : 0) | a[l].end_flags;
          mask[l] = 0xffffffffu;
        } else {
          blk[l] = zeros;
          bl[l] = 0;
          fl[l] = 0;
          mask[l] = 0;
        }
      }
      block_len_vec = vld1q_u32(bl);
      block_flags_vec = vld1q_u32(fl);
    }

    transpose_blk_vecs4(blk, msg_vecs);

    {
      uint32x4_t new_h[8];
      compress_block4_neon(h_vecs, msg_vecs, counter_low_vec, counter_high_vec,
                           block_len_vec, block_flags_vec, new_h);
      if (all_active) {
        for (w = 0; w < 8; w++) {
          h_vecs[w] = new_h[w];
        }
      } else {
        uint32x4_t keep = vld1q_u32(mask);
        for (w = 0; w < 8; w++) {
          h_vecs[w] = vbslq_u32(keep, new_h[w], h_vecs[w]);
        }
      }
    }
  }

  transpose_vecs_128(&h_vecs[0]);
  transpose_vecs_128(&h_vecs[4]);
  for (l = 0; l < n; l++) {
    storeu_128(h_vecs[l], a[l].out);
    storeu_128(h_vecs[4 + l], a[l].out + sizeof(uint32x4_t));
  }
}

/* DOLTLITE: hash 5..8 variable-length chunk tails in 2x4 interleaved 8-wide
** NEON. Drops to 4-wide on trailing blocks once one half finishes. */
void blake3_hash_tails8_neon(const blake3_tail *a, size_t n) {
  static const uint8_t zeros[BLAKE3_BLOCK_LEN] = {0};
  uint8_t pad[8][BLAKE3_BLOCK_LEN];
  const uint8_t *last_blk[8];
  uint32_t last_len[8];
  size_t blocks[8];
  uint32_t ctr_lo[8] = {0, 0, 0, 0, 0, 0, 0, 0};
  uint32_t ctr_hi[8] = {0, 0, 0, 0, 0, 0, 0, 0};
  uint32x4_t ha[8], hb[8];
  uint32x4_t ctr_lo_a, ctr_hi_a, ctr_lo_b, ctr_hi_b;
  size_t max_blocks_a = 0, max_blocks_b = 0, max_blocks;
  size_t min_blocks_a = (n >= 4) ? (BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN + 1) : 0;
  size_t min_blocks_b = (n == 8) ? (BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN + 1) : 0;
  size_t l, b, w;

  for (l = 0; l < 8; l++) {
    if (l < n) {
      size_t blks =
          a[l].len ? (a[l].len + BLAKE3_BLOCK_LEN - 1) / BLAKE3_BLOCK_LEN : 1;
      size_t rem = a[l].len - (blks - 1) * BLAKE3_BLOCK_LEN;
      blocks[l] = blks;
      if (l < 4) {
        if (blks > max_blocks_a) max_blocks_a = blks;
        if (blks < min_blocks_a) min_blocks_a = blks;
      } else {
        if (blks > max_blocks_b) max_blocks_b = blks;
        if (blks < min_blocks_b) min_blocks_b = blks;
      }
      last_len[l] = (uint32_t)rem;
      if (rem < BLAKE3_BLOCK_LEN) {
        if (rem > 0) {
          memcpy(pad[l], a[l].p + (blks - 1) * BLAKE3_BLOCK_LEN, rem);
        }
        memset(pad[l] + rem, 0, BLAKE3_BLOCK_LEN - rem);
        last_blk[l] = pad[l];
      } else {
        last_blk[l] = a[l].p + (blks - 1) * BLAKE3_BLOCK_LEN;
      }
      ctr_lo[l] = counter_low(a[l].counter);
      ctr_hi[l] = counter_high(a[l].counter);
    } else {
      blocks[l] = 0;
      last_len[l] = 0;
      last_blk[l] = zeros;
    }
  }
  max_blocks = max_blocks_a > max_blocks_b ? max_blocks_a : max_blocks_b;

  for (w = 0; w < 8; w++) {
    ha[w] = set1_128(IV[w]);
    hb[w] = ha[w];
  }
  ctr_lo_a = vld1q_u32(&ctr_lo[0]);
  ctr_hi_a = vld1q_u32(&ctr_hi[0]);
  ctr_lo_b = vld1q_u32(&ctr_lo[4]);
  ctr_hi_b = vld1q_u32(&ctr_hi[4]);

  for (b = 0; b < max_blocks; b++) {
    const bool need_a = (b < max_blocks_a);
    const bool need_b = (b < max_blocks_b);
    uint32x4_t ma[16], mb[16];
    uint32x4_t new_a[8], new_b[8];

    if (need_a && need_b) {
      const uint8_t *blk_a[4];
      const uint8_t *blk_b[4];
      uint32x4_t blen_a, bflags_a, blen_b, bflags_b;
      const bool all_a = (b + 1 < min_blocks_a);
      const bool all_b = (b + 1 < min_blocks_b);
      uint32_t mask_a[4], mask_b[4];

      if (all_a) {
        for (l = 0; l < 4; l++) {
          blk_a[l] = a[l].p + b * BLAKE3_BLOCK_LEN;
        }
        blen_a = set1_128(BLAKE3_BLOCK_LEN);
        bflags_a = set1_128(b == 0 ? CHUNK_START : 0);
      } else {
        uint32_t bl[4], fl[4];
        for (l = 0; l < 4; l++) {
          if (b + 1 < blocks[l]) {
            blk_a[l] = a[l].p + b * BLAKE3_BLOCK_LEN;
            bl[l] = BLAKE3_BLOCK_LEN;
            fl[l] = (b == 0 ? CHUNK_START : 0);
            mask_a[l] = 0xffffffffu;
          } else if (b + 1 == blocks[l]) {
            blk_a[l] = last_blk[l];
            bl[l] = last_len[l];
            fl[l] = (b == 0 ? CHUNK_START : 0) | a[l].end_flags;
            mask_a[l] = 0xffffffffu;
          } else {
            blk_a[l] = zeros;
            bl[l] = 0;
            fl[l] = 0;
            mask_a[l] = 0;
          }
        }
        blen_a = vld1q_u32(bl);
        bflags_a = vld1q_u32(fl);
      }

      if (all_b) {
        for (l = 0; l < 4; l++) {
          blk_b[l] = a[4 + l].p + b * BLAKE3_BLOCK_LEN;
        }
        blen_b = set1_128(BLAKE3_BLOCK_LEN);
        bflags_b = set1_128(b == 0 ? CHUNK_START : 0);
      } else {
        uint32_t bl[4], fl[4];
        for (l = 0; l < 4; l++) {
          size_t idx = 4 + l;
          if (b + 1 < blocks[idx]) {
            blk_b[l] = a[idx].p + b * BLAKE3_BLOCK_LEN;
            bl[l] = BLAKE3_BLOCK_LEN;
            fl[l] = (b == 0 ? CHUNK_START : 0);
            mask_b[l] = 0xffffffffu;
          } else if (b + 1 == blocks[idx]) {
            blk_b[l] = last_blk[idx];
            bl[l] = last_len[idx];
            fl[l] = (b == 0 ? CHUNK_START : 0) | a[idx].end_flags;
            mask_b[l] = 0xffffffffu;
          } else {
            blk_b[l] = zeros;
            bl[l] = 0;
            fl[l] = 0;
            mask_b[l] = 0;
          }
        }
        blen_b = vld1q_u32(bl);
        bflags_b = vld1q_u32(fl);
      }

      transpose_blk_vecs4(blk_a, ma);
      transpose_blk_vecs4(blk_b, mb);
      compress_block8_neon(ha, hb, ma, mb, ctr_lo_a, ctr_lo_b, ctr_hi_a,
                           ctr_hi_b, blen_a, blen_b, bflags_a, bflags_b,
                           new_a, new_b);
      if (all_a) {
        for (w = 0; w < 8; w++) {
          ha[w] = new_a[w];
        }
      } else {
        uint32x4_t keep_a = vld1q_u32(mask_a);
        for (w = 0; w < 8; w++) {
          ha[w] = vbslq_u32(keep_a, new_a[w], ha[w]);
        }
      }
      if (all_b) {
        for (w = 0; w < 8; w++) {
          hb[w] = new_b[w];
        }
      } else {
        uint32x4_t keep_b = vld1q_u32(mask_b);
        for (w = 0; w < 8; w++) {
          hb[w] = vbslq_u32(keep_b, new_b[w], hb[w]);
        }
      }
    } else {
      const size_t base = need_a ? 0 : 4;
      uint32x4_t *h_cur = need_a ? ha : hb;
      const uint32x4_t clo = need_a ? ctr_lo_a : ctr_lo_b;
      const uint32x4_t chi = need_a ? ctr_hi_a : ctr_hi_b;
      const bool all_cur = (b + 1 < (need_a ? min_blocks_a : min_blocks_b));
      const uint8_t *blk[4];
      uint32x4_t blen, bflags;
      uint32_t mask[4];

      if (all_cur) {
        for (l = 0; l < 4; l++) {
          blk[l] = a[base + l].p + b * BLAKE3_BLOCK_LEN;
        }
        blen = set1_128(BLAKE3_BLOCK_LEN);
        bflags = set1_128(b == 0 ? CHUNK_START : 0);
      } else {
        uint32_t bl[4], fl[4];
        for (l = 0; l < 4; l++) {
          size_t idx = base + l;
          if (b + 1 < blocks[idx]) {
            blk[l] = a[idx].p + b * BLAKE3_BLOCK_LEN;
            bl[l] = BLAKE3_BLOCK_LEN;
            fl[l] = (b == 0 ? CHUNK_START : 0);
            mask[l] = 0xffffffffu;
          } else if (b + 1 == blocks[idx]) {
            blk[l] = last_blk[idx];
            bl[l] = last_len[idx];
            fl[l] = (b == 0 ? CHUNK_START : 0) | a[idx].end_flags;
            mask[l] = 0xffffffffu;
          } else {
            blk[l] = zeros;
            bl[l] = 0;
            fl[l] = 0;
            mask[l] = 0;
          }
        }
        blen = vld1q_u32(bl);
        bflags = vld1q_u32(fl);
      }

      transpose_blk_vecs4(blk, ma);
      compress_block4_neon(h_cur, ma, clo, chi, blen, bflags, new_a);
      if (all_cur) {
        for (w = 0; w < 8; w++) {
          h_cur[w] = new_a[w];
        }
      } else {
        uint32x4_t keep = vld1q_u32(mask);
        for (w = 0; w < 8; w++) {
          h_cur[w] = vbslq_u32(keep, new_a[w], h_cur[w]);
        }
      }
    }
  }

  transpose_vecs_128(&ha[0]);
  transpose_vecs_128(&ha[4]);
  transpose_vecs_128(&hb[0]);
  transpose_vecs_128(&hb[4]);
  for (l = 0; l < (n < 4 ? n : 4); l++) {
    storeu_128(ha[l], a[l].out);
    storeu_128(ha[4 + l], a[l].out + sizeof(uint32x4_t));
  }
  for (l = 4; l < n; l++) {
    storeu_128(hb[l - 4], a[l].out);
    storeu_128(hb[l], a[l].out + sizeof(uint32x4_t));
  }
}
