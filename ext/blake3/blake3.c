#if defined(__GNUC__)
/* Vendored blake3 uses C99 mid-block declarations; keep its style. */
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wdeclaration-after-statement"
#endif
/* SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception OR CC0-1.0
**
** Vendored verbatim from https://github.com/BLAKE3-team/BLAKE3 (1.8.5).
** See ext/blake3/LICENSE and ext/blake3/README.md. */

#include <assert.h>
#include <stdbool.h>
#include <string.h>
#include <stdint.h>

#include "blake3.h"
#include "blake3_impl.h"

const char *blake3_version(void) { return BLAKE3_VERSION_STRING; }

INLINE void chunk_state_init(blake3_chunk_state *self, const uint32_t key[8],
                             uint8_t flags) {
  memcpy(self->cv, key, BLAKE3_KEY_LEN);
  self->chunk_counter = 0;
  memset(self->buf, 0, BLAKE3_BLOCK_LEN);
  self->buf_len = 0;
  self->blocks_compressed = 0;
  self->flags = flags;
}

INLINE void chunk_state_reset(blake3_chunk_state *self, const uint32_t key[8],
                              uint64_t chunk_counter) {
  memcpy(self->cv, key, BLAKE3_KEY_LEN);
  self->chunk_counter = chunk_counter;
  self->blocks_compressed = 0;
  memset(self->buf, 0, BLAKE3_BLOCK_LEN);
  self->buf_len = 0;
}

INLINE size_t chunk_state_len(const blake3_chunk_state *self) {
  return (BLAKE3_BLOCK_LEN * (size_t)self->blocks_compressed) +
         ((size_t)self->buf_len);
}

INLINE size_t chunk_state_fill_buf(blake3_chunk_state *self,
                                   const uint8_t *input, size_t input_len) {
  size_t take = BLAKE3_BLOCK_LEN - ((size_t)self->buf_len);
  if (take > input_len) {
    take = input_len;
  }
  uint8_t *dest = self->buf + ((size_t)self->buf_len);
  memcpy(dest, input, take);
  self->buf_len += (uint8_t)take;
  return take;
}

INLINE uint8_t chunk_state_maybe_start_flag(const blake3_chunk_state *self) {
  if (self->blocks_compressed == 0) {
    return CHUNK_START;
  } else {
    return 0;
  }
}

typedef struct {
  uint32_t input_cv[8];
  uint64_t counter;
  uint8_t block[BLAKE3_BLOCK_LEN];
  uint8_t block_len;
  uint8_t flags;
} output_t;

INLINE output_t make_output(const uint32_t input_cv[8],
                            const uint8_t block[BLAKE3_BLOCK_LEN],
                            uint8_t block_len, uint64_t counter,
                            uint8_t flags) {
  output_t ret;
  memcpy(ret.input_cv, input_cv, 32);
  memcpy(ret.block, block, BLAKE3_BLOCK_LEN);
  ret.block_len = block_len;
  ret.counter = counter;
  ret.flags = flags;
  return ret;
}

INLINE void output_chaining_value(const output_t *self, uint8_t cv[32]) {
  uint32_t cv_words[8];
  memcpy(cv_words, self->input_cv, 32);
  blake3_compress_in_place(cv_words, self->block, self->block_len,
                           self->counter, self->flags);
  store_cv_words(cv, cv_words);
}

INLINE void output_root_bytes(const output_t *self, uint64_t seek, uint8_t *out,
                              size_t out_len) {
  if (out_len == 0) {
      return;
  }
  uint64_t output_block_counter = seek / 64;
  size_t offset_within_block = seek % 64;
  uint8_t wide_buf[64];
  if(offset_within_block) {
    blake3_compress_xof(self->input_cv, self->block, self->block_len, output_block_counter, self->flags | ROOT, wide_buf);
    const size_t available_bytes = 64 - offset_within_block;
    const size_t bytes = out_len > available_bytes ? available_bytes : out_len;
    memcpy(out, wide_buf + offset_within_block, bytes);
    out += bytes;
    out_len -= bytes;
    output_block_counter += 1;
  }
  if(out_len / 64) {
    blake3_xof_many(self->input_cv, self->block, self->block_len, output_block_counter, self->flags | ROOT, out, out_len / 64);
  }
  output_block_counter += out_len / 64;
  out += out_len & -64;
  out_len -= out_len & -64;
  if(out_len) {
    blake3_compress_xof(self->input_cv, self->block, self->block_len, output_block_counter, self->flags | ROOT, wide_buf);
    memcpy(out, wide_buf, out_len);
  }
}

INLINE void chunk_state_update(blake3_chunk_state *self, const uint8_t *input,
                               size_t input_len) {
  if (self->buf_len > 0) {
    size_t take = chunk_state_fill_buf(self, input, input_len);
    input += take;
    input_len -= take;
    if (input_len > 0) {
      blake3_compress_in_place(
          self->cv, self->buf, BLAKE3_BLOCK_LEN, self->chunk_counter,
          self->flags | chunk_state_maybe_start_flag(self));
      self->blocks_compressed += 1;
      self->buf_len = 0;
      memset(self->buf, 0, BLAKE3_BLOCK_LEN);
    }
  }

  while (input_len > BLAKE3_BLOCK_LEN) {
    blake3_compress_in_place(self->cv, input, BLAKE3_BLOCK_LEN,
                             self->chunk_counter,
                             self->flags | chunk_state_maybe_start_flag(self));
    self->blocks_compressed += 1;
    input += BLAKE3_BLOCK_LEN;
    input_len -= BLAKE3_BLOCK_LEN;
  }

  chunk_state_fill_buf(self, input, input_len);
}

INLINE output_t chunk_state_output(const blake3_chunk_state *self) {
  uint8_t block_flags =
      self->flags | chunk_state_maybe_start_flag(self) | CHUNK_END;
  return make_output(self->cv, self->buf, self->buf_len, self->chunk_counter,
                     block_flags);
}

INLINE output_t parent_output(const uint8_t block[BLAKE3_BLOCK_LEN],
                              const uint32_t key[8], uint8_t flags) {
  return make_output(key, block, BLAKE3_BLOCK_LEN, 0, flags | PARENT);
}

INLINE size_t left_subtree_len(size_t input_len) {
  size_t full_chunks = (input_len - 1) / BLAKE3_CHUNK_LEN;
  return round_down_to_power_of_2(full_chunks) * BLAKE3_CHUNK_LEN;
}

/* DOLTLITE: a dummy chunk to round a hash_many() batch up to a lane count.
** Its chaining value lands in an output slot the caller never reads. */
static const uint8_t blake3_dl_pad_chunk[BLAKE3_CHUNK_LEN] = {0};

/* DOLTLITE: every hash_many() backend vectorises whole groups of its lane
** count and hashes the remainder one chunk at a time, so a 2- or 3-chunk
** batch never reaches the vector path at all. Rounding the batch up to the
** next lane count is at worst the cost of the serial remainder it replaces.
** Returns n unchanged when no backend can take it. */
INLINE size_t blake3_dl_padded_batch(size_t n) {
  size_t degree = blake3_simd_degree();
  size_t lanes = 4;
  if (n < 2 || degree < 4) {
    return n;
  }
  while (lanes < n) {
    lanes *= 2;
  }
  return lanes <= degree ? lanes : n;
}

INLINE size_t compress_chunks_parallel(const uint8_t *input, size_t input_len,
                                       const uint32_t key[8],
                                       uint64_t chunk_counter, uint8_t flags,
                                       uint8_t *out) {
  const uint8_t *chunks_array[MAX_SIMD_DEGREE];
  size_t input_position = 0;
  size_t chunks_array_len = 0;
  size_t batch_len;
  size_t i;
  while (input_len - input_position >= BLAKE3_CHUNK_LEN) {
    chunks_array[chunks_array_len] = &input[input_position];
    input_position += BLAKE3_CHUNK_LEN;
    chunks_array_len += 1;
  }

  if (input_len > input_position &&
      blake3_hash_chunks_with_tail(chunks_array, chunks_array_len,
                                   &input[input_position],
                                   input_len - input_position, key,
                                   chunk_counter, flags, out)) {
    return chunks_array_len + 1;
  }

  batch_len = blake3_dl_padded_batch(chunks_array_len);
  for (i = chunks_array_len; i < batch_len; i++) {
    chunks_array[i] = blake3_dl_pad_chunk;
  }
  blake3_hash_many(chunks_array, batch_len,
                   BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN, key, chunk_counter,
                   true, flags, CHUNK_START, CHUNK_END, out);

  if (input_len > input_position) {
    uint64_t counter = chunk_counter + (uint64_t)chunks_array_len;
    blake3_chunk_state chunk_state;
    chunk_state_init(&chunk_state, key, flags);
    chunk_state.chunk_counter = counter;
    chunk_state_update(&chunk_state, &input[input_position],
                       input_len - input_position);
    output_t output = chunk_state_output(&chunk_state);
    output_chaining_value(&output, &out[chunks_array_len * BLAKE3_OUT_LEN]);
    return chunks_array_len + 1;
  } else {
    return chunks_array_len;
  }
}

INLINE size_t compress_parents_parallel(const uint8_t *child_chaining_values,
                                        size_t num_chaining_values,
                                        const uint32_t key[8], uint8_t flags,
                                        uint8_t *out) {
  const uint8_t *parents_array[MAX_SIMD_DEGREE_OR_2];
  size_t parents_array_len = 0;
  while (num_chaining_values - (2 * parents_array_len) >= 2) {
    parents_array[parents_array_len] =
        &child_chaining_values[2 * parents_array_len * BLAKE3_OUT_LEN];
    parents_array_len += 1;
  }

  blake3_hash_many(parents_array, parents_array_len, 1, key,
                   0,
                   false, flags | PARENT,
                   0,
                   0,
                   out);

  if (num_chaining_values > 2 * parents_array_len) {
    memcpy(&out[parents_array_len * BLAKE3_OUT_LEN],
           &child_chaining_values[2 * parents_array_len * BLAKE3_OUT_LEN],
           BLAKE3_OUT_LEN);
    return parents_array_len + 1;
  } else {
    return parents_array_len;
  }
}

size_t blake3_compress_subtree_wide(const uint8_t *input, size_t input_len,
                                    const uint32_t key[8],
                                    uint64_t chunk_counter, uint8_t flags,
                                    uint8_t *out, bool use_tbb) {
  (void)use_tbb;
  if (input_len <= blake3_simd_degree() * BLAKE3_CHUNK_LEN) {
    return compress_chunks_parallel(input, input_len, key, chunk_counter, flags,
                                    out);
  }

  size_t left_input_len = left_subtree_len(input_len);
  size_t right_input_len = input_len - left_input_len;
  const uint8_t *right_input = &input[left_input_len];
  uint64_t right_chunk_counter =
      chunk_counter + (uint64_t)(left_input_len / BLAKE3_CHUNK_LEN);

  uint8_t cv_array[2 * MAX_SIMD_DEGREE_OR_2 * BLAKE3_OUT_LEN];
  size_t degree = blake3_simd_degree();
  if (left_input_len > BLAKE3_CHUNK_LEN && degree == 1) {
    degree = 2;
  }
  uint8_t *right_cvs = &cv_array[degree * BLAKE3_OUT_LEN];

  size_t left_n = blake3_compress_subtree_wide(
      input, left_input_len, key, chunk_counter, flags, cv_array, use_tbb);
  size_t right_n = blake3_compress_subtree_wide(right_input, right_input_len, key,
                                         right_chunk_counter, flags, right_cvs,
                                         use_tbb);

  if (left_n == 1) {
    memcpy(out, cv_array, 2 * BLAKE3_OUT_LEN);
    return 2;
  }

  size_t num_chaining_values = left_n + right_n;
  return compress_parents_parallel(cv_array, num_chaining_values, key, flags,
                                   out);
}

INLINE void
compress_subtree_to_parent_node(const uint8_t *input, size_t input_len,
                                const uint32_t key[8], uint64_t chunk_counter,
                                uint8_t flags, uint8_t out[2 * BLAKE3_OUT_LEN],
                                bool use_tbb) {
  uint8_t cv_array[MAX_SIMD_DEGREE_OR_2 * BLAKE3_OUT_LEN];
  size_t num_cvs = blake3_compress_subtree_wide(input, input_len, key,
                                                chunk_counter, flags, cv_array, use_tbb);
  assert(num_cvs <= MAX_SIMD_DEGREE_OR_2);
#if MAX_SIMD_DEGREE_OR_2 > 2
  uint8_t out_array[MAX_SIMD_DEGREE_OR_2 * BLAKE3_OUT_LEN / 2];
  while (num_cvs > 2) {
    num_cvs =
        compress_parents_parallel(cv_array, num_cvs, key, flags, out_array);
    memcpy(cv_array, out_array, num_cvs * BLAKE3_OUT_LEN);
  }
#endif
  memcpy(out, cv_array, 2 * BLAKE3_OUT_LEN);
}

INLINE void hasher_init_base(blake3_hasher *self, const uint32_t key[8],
                             uint8_t flags) {
  memcpy(self->key, key, BLAKE3_KEY_LEN);
  chunk_state_init(&self->chunk, key, flags);
  self->cv_stack_len = 0;
}

void blake3_hasher_init(blake3_hasher *self) { hasher_init_base(self, IV, 0); }

void blake3_hasher_init_keyed(blake3_hasher *self,
                              const uint8_t key[BLAKE3_KEY_LEN]) {
  uint32_t key_words[8];
  load_key_words(key, key_words);
  hasher_init_base(self, key_words, KEYED_HASH);
}

void blake3_hasher_init_derive_key_raw(blake3_hasher *self, const void *context,
                                       size_t context_len) {
  blake3_hasher context_hasher;
  hasher_init_base(&context_hasher, IV, DERIVE_KEY_CONTEXT);
  blake3_hasher_update(&context_hasher, context, context_len);
  uint8_t context_key[BLAKE3_KEY_LEN];
  blake3_hasher_finalize(&context_hasher, context_key, BLAKE3_KEY_LEN);
  uint32_t context_key_words[8];
  load_key_words(context_key, context_key_words);
  hasher_init_base(self, context_key_words, DERIVE_KEY_MATERIAL);
}

void blake3_hasher_init_derive_key(blake3_hasher *self, const char *context) {
  blake3_hasher_init_derive_key_raw(self, context, strlen(context));
}

INLINE void hasher_merge_cv_stack(blake3_hasher *self, uint64_t total_len) {
  size_t post_merge_stack_len = (size_t)popcnt(total_len);
  while (self->cv_stack_len > post_merge_stack_len) {
    uint8_t *parent_node =
        &self->cv_stack[(self->cv_stack_len - 2) * BLAKE3_OUT_LEN];
    output_t output = parent_output(parent_node, self->key, self->chunk.flags);
    output_chaining_value(&output, parent_node);
    self->cv_stack_len -= 1;
  }
}

INLINE void hasher_push_cv(blake3_hasher *self, uint8_t new_cv[BLAKE3_OUT_LEN],
                           uint64_t chunk_counter) {
  hasher_merge_cv_stack(self, chunk_counter);
  memcpy(&self->cv_stack[self->cv_stack_len * BLAKE3_OUT_LEN], new_cv,
         BLAKE3_OUT_LEN);
  self->cv_stack_len += 1;
}

INLINE void blake3_hasher_update_base(blake3_hasher *self, const void *input,
                                      size_t input_len, bool use_tbb) {
  if (input_len == 0) {
    return;
  }

  const uint8_t *input_bytes = (const uint8_t *)input;

  if (chunk_state_len(&self->chunk) > 0) {
    size_t take = BLAKE3_CHUNK_LEN - chunk_state_len(&self->chunk);
    if (take > input_len) {
      take = input_len;
    }
    chunk_state_update(&self->chunk, input_bytes, take);
    input_bytes += take;
    input_len -= take;
    if (input_len > 0) {
      output_t output = chunk_state_output(&self->chunk);
      uint8_t chunk_cv[32];
      output_chaining_value(&output, chunk_cv);
      hasher_push_cv(self, chunk_cv, self->chunk.chunk_counter);
      chunk_state_reset(&self->chunk, self->key, self->chunk.chunk_counter + 1);
    } else {
      return;
    }
  }

  while (input_len > BLAKE3_CHUNK_LEN) {
    size_t subtree_len = round_down_to_power_of_2(input_len);
    uint64_t count_so_far = self->chunk.chunk_counter * BLAKE3_CHUNK_LEN;
    while ((((uint64_t)(subtree_len - 1)) & count_so_far) != 0) {
      subtree_len /= 2;
    }
    uint64_t subtree_chunks = subtree_len / BLAKE3_CHUNK_LEN;
    if (subtree_len <= BLAKE3_CHUNK_LEN) {
      blake3_chunk_state chunk_state;
      chunk_state_init(&chunk_state, self->key, self->chunk.flags);
      chunk_state.chunk_counter = self->chunk.chunk_counter;
      chunk_state_update(&chunk_state, input_bytes, subtree_len);
      output_t output = chunk_state_output(&chunk_state);
      uint8_t cv[BLAKE3_OUT_LEN];
      output_chaining_value(&output, cv);
      hasher_push_cv(self, cv, chunk_state.chunk_counter);
    } else {
      uint8_t cv_pair[2 * BLAKE3_OUT_LEN];
      compress_subtree_to_parent_node(input_bytes, subtree_len, self->key,
                                      self->chunk.chunk_counter,
                                      self->chunk.flags, cv_pair, use_tbb);
      hasher_push_cv(self, cv_pair, self->chunk.chunk_counter);
      hasher_push_cv(self, &cv_pair[BLAKE3_OUT_LEN],
                     self->chunk.chunk_counter + (subtree_chunks / 2));
    }
    self->chunk.chunk_counter += subtree_chunks;
    input_bytes += subtree_len;
    input_len -= subtree_len;
  }

  if (input_len > 0) {
    chunk_state_update(&self->chunk, input_bytes, input_len);
    hasher_merge_cv_stack(self, self->chunk.chunk_counter);
  }
}

void blake3_hasher_update(blake3_hasher *self, const void *input,
                          size_t input_len) {
  blake3_hasher_update_base(self, input, input_len, false);
}

void blake3_hasher_finalize(const blake3_hasher *self, uint8_t *out,
                            size_t out_len) {
  blake3_hasher_finalize_seek(self, 0, out, out_len);
}

void blake3_hasher_finalize_seek(const blake3_hasher *self, uint64_t seek,
                                 uint8_t *out, size_t out_len) {
  if (out_len == 0) {
    return;
  }

  if (self->cv_stack_len == 0) {
    output_t output = chunk_state_output(&self->chunk);
    output_root_bytes(&output, seek, out, out_len);
    return;
  }
  output_t output;
  size_t cvs_remaining;
  if (chunk_state_len(&self->chunk) > 0) {
    cvs_remaining = self->cv_stack_len;
    output = chunk_state_output(&self->chunk);
  } else {
    cvs_remaining = self->cv_stack_len - 2;
    output = parent_output(&self->cv_stack[cvs_remaining * 32], self->key,
                           self->chunk.flags);
  }
  while (cvs_remaining > 0) {
    cvs_remaining -= 1;
    uint8_t parent_block[BLAKE3_BLOCK_LEN];
    memcpy(parent_block, &self->cv_stack[cvs_remaining * 32], 32);
    output_chaining_value(&output, &parent_block[32]);
    output = parent_output(parent_block, self->key, self->chunk.flags);
  }
  output_root_bytes(&output, seek, out, out_len);
}

void blake3_hasher_reset(blake3_hasher *self) {
  chunk_state_reset(&self->chunk, self->key, 0);
  self->cv_stack_len = 0;
}

/* DOLTLITE: hash a whole buffer in one call. blake3_hasher_update() consumes
** input as a stream, so it must break a buffer into power-of-two aligned
** subtrees and compress them one after another; a 3712-byte prolly node
** becomes a 2-chunk subtree, then a 1-chunk subtree, then a partial chunk,
** none of which fill a SIMD batch. Handing the whole buffer to the wide
** compressor instead puts every full chunk in a single hash_many() call.
** Output is identical to init/update/finalize on the same bytes. */
void blake3_hash_oneshot(const void *input, size_t input_len, uint8_t *out,
                         size_t out_len) {
  output_t output;
  if (input_len <= BLAKE3_CHUNK_LEN) {
    blake3_chunk_state chunk;
    chunk_state_init(&chunk, IV, 0);
    chunk_state_update(&chunk, (const uint8_t *)input, input_len);
    output = chunk_state_output(&chunk);
  } else {
    uint8_t cv_pair[2 * BLAKE3_OUT_LEN];
    compress_subtree_to_parent_node((const uint8_t *)input, input_len, IV, 0, 0,
                                    cv_pair, false);
    output = parent_output(cv_pair, IV, 0);
  }
  output_root_bytes(&output, 0, out, out_len);
}
/* DOLTLITE: hash many buffers at once, 32-byte output each. A single prolly
** node has about four chunks, too few to fill an 8- or 16-lane SIMD batch, so
** the group is hashed column-wise instead: chunk j of every buffer goes
** through one hash_many() call, the trailing partial chunks are compressed
** four at a time, and each level of parent nodes across the group is another
** hash_many() call. Pairing adjacent chaining values and carrying an odd one
** up a level builds the same left-full tree the incremental hasher does, so
** output matches blake3_hash_oneshot(). */
#define DOLTLITE_MANY_GROUP 64
#define DOLTLITE_TINY_GROUP 32
#define DOLTLITE_MANY_MAX_CHUNKS 16
#define DOLTLITE_MANY_CV_POOL 208
#define DOLTLITE_BATCH_MAX 32

#if defined(__GNUC__) || defined(__clang__)
#define DOLTLITE_NOINLINE __attribute__((noinline))
#elif defined(_MSC_VER)
#define DOLTLITE_NOINLINE __declspec(noinline)
#else
#define DOLTLITE_NOINLINE
#endif

static void doltlite_tail_scalar(const blake3_tail *t) {
  blake3_chunk_state chunk;
  output_t output;
  if (t->end_flags & ROOT) {
    blake3_hash_oneshot(t->p, t->len, t->out, BLAKE3_OUT_LEN);
    return;
  }
  chunk_state_init(&chunk, IV, 0);
  chunk.chunk_counter = t->counter;
  chunk_state_update(&chunk, t->p, t->len);
  output = chunk_state_output(&chunk);
  output_chaining_value(&output, t->out);
}

#if defined(__GNUC__) && !defined(__wasm__)
/* hash_many() starts every lane from one key and runs every lane for the
** same number of whole blocks, which a set of partial chunks does not offer.
** This compresses one block in each of four independent chunk states. */
typedef uint32_t doltlite_v4 __attribute__((vector_size(16)));

#define DOLTLITE_ROTR(x, c) (((x) >> (c)) | ((x) << (32 - (c))))
#define DOLTLITE_G(a, b, c, d, x, y)                                           \
  do {                                                                         \
    s[a] = s[a] + s[b] + (x);                                                  \
    s[d] = DOLTLITE_ROTR(s[d] ^ s[a], 16);                                     \
    s[c] = s[c] + s[d];                                                        \
    s[b] = DOLTLITE_ROTR(s[b] ^ s[c], 12);                                     \
    s[a] = s[a] + s[b] + (y);                                                  \
    s[d] = DOLTLITE_ROTR(s[d] ^ s[a], 8);                                      \
    s[c] = s[c] + s[d];                                                        \
    s[b] = DOLTLITE_ROTR(s[b] ^ s[c], 7);                                      \
  } while (0)

static void doltlite_compress4(doltlite_v4 cv[8], const uint8_t *const blk[4],
                               const uint32_t block_len[4],
                               const uint32_t counter_lo[4],
                               const uint32_t counter_hi[4],
                               const uint32_t flags[4],
                               const uint32_t mask[4]) {
  doltlite_v4 m[16];
  doltlite_v4 s[16];
  doltlite_v4 keep = (doltlite_v4){mask[0], mask[1], mask[2], mask[3]};
  size_t r, w;
  for (w = 0; w < 16; w++) {
    m[w] = (doltlite_v4){load32(blk[0] + 4 * w), load32(blk[1] + 4 * w),
                         load32(blk[2] + 4 * w), load32(blk[3] + 4 * w)};
  }
  for (w = 0; w < 8; w++) s[w] = cv[w];
  for (w = 0; w < 4; w++) s[8 + w] = (doltlite_v4){IV[w], IV[w], IV[w], IV[w]};
  s[12] = (doltlite_v4){counter_lo[0], counter_lo[1], counter_lo[2], counter_lo[3]};
  s[13] = (doltlite_v4){counter_hi[0], counter_hi[1], counter_hi[2], counter_hi[3]};
  s[14] = (doltlite_v4){block_len[0], block_len[1], block_len[2], block_len[3]};
  s[15] = (doltlite_v4){flags[0], flags[1], flags[2], flags[3]};
  for (r = 0; r < 7; r++) {
    const uint8_t *z = MSG_SCHEDULE[r];
    DOLTLITE_G(0, 4, 8, 12, m[z[0]], m[z[1]]);
    DOLTLITE_G(1, 5, 9, 13, m[z[2]], m[z[3]]);
    DOLTLITE_G(2, 6, 10, 14, m[z[4]], m[z[5]]);
    DOLTLITE_G(3, 7, 11, 15, m[z[6]], m[z[7]]);
    DOLTLITE_G(0, 5, 10, 15, m[z[8]], m[z[9]]);
    DOLTLITE_G(1, 6, 11, 12, m[z[10]], m[z[11]]);
    DOLTLITE_G(2, 7, 8, 13, m[z[12]], m[z[13]]);
    DOLTLITE_G(3, 4, 9, 14, m[z[14]], m[z[15]]);
  }
  for (w = 0; w < 8; w++) {
    cv[w] = ((s[w] ^ s[w + 8]) & keep) | (cv[w] & ~keep);
  }
}

/* a[] is ordered longest first, so a lane only ever idles after its own
** chunk has ended. An idle lane compresses zeros and keeps its value. */
static void doltlite_tails4(const blake3_tail *a, size_t n) {
  static const uint8_t zeros[BLAKE3_BLOCK_LEN] = {0};
  uint8_t pad[4][BLAKE3_BLOCK_LEN];
  doltlite_v4 cv[8];
  size_t blocks[4];
  uint32_t ctr_lo[4] = {0};
  uint32_t ctr_hi[4] = {0};
  size_t b, l, w;
  for (w = 0; w < 8; w++) cv[w] = (doltlite_v4){IV[w], IV[w], IV[w], IV[w]};
  for (l = 0; l < 4; l++) {
    if (l < n) {
      blocks[l] =
          a[l].len ? (a[l].len + BLAKE3_BLOCK_LEN - 1) / BLAKE3_BLOCK_LEN : 1;
      ctr_lo[l] = counter_low(a[l].counter);
      ctr_hi[l] = counter_high(a[l].counter);
    } else {
      blocks[l] = 0;
    }
  }
  for (b = 0; b < blocks[0]; b++) {
    const uint8_t *blk[4];
    uint32_t block_len[4], flags[4], mask[4];
    for (l = 0; l < 4; l++) {
      size_t rem;
      if (b >= blocks[l]) {
        blk[l] = zeros;
        block_len[l] = 0;
        flags[l] = 0;
        mask[l] = 0;
        continue;
      }
      rem = a[l].len - b * BLAKE3_BLOCK_LEN;
      if (rem >= BLAKE3_BLOCK_LEN) {
        blk[l] = a[l].p + b * BLAKE3_BLOCK_LEN;
        block_len[l] = BLAKE3_BLOCK_LEN;
      } else {
        memset(pad[l], 0, BLAKE3_BLOCK_LEN);
        if (rem > 0) {
          memcpy(pad[l], a[l].p + b * BLAKE3_BLOCK_LEN, rem);
        }
        blk[l] = pad[l];
        block_len[l] = (uint32_t)rem;
      }
      flags[l] = (b == 0 ? CHUNK_START : 0)
               | (b + 1 == blocks[l] ? (uint32_t)a[l].end_flags : 0);
      mask[l] = 0xffffffffu;
    }
    doltlite_compress4(cv, blk, block_len, ctr_lo, ctr_hi, flags, mask);
  }
  for (l = 0; l < n; l++) {
    for (w = 0; w < 8; w++) store32(a[l].out + 4 * w, cv[w][l]);
  }
}
#define DOLTLITE_HAVE_TAILS4 1
#endif

INLINE size_t doltlite_tail_blocks(size_t len) {
  return len ? (len + BLAKE3_BLOCK_LEN - 1) / BLAKE3_BLOCK_LEN : 1;
}

static void doltlite_hash_tails(blake3_tail *a, size_t n) {
  size_t i, j, n_simd, deg, rem;
  if (n == 0) return;
  if (n == 1) {
    doltlite_tail_scalar(&a[0]);
    return;
  }
  for (i = 1; i < n; i++) {
    blake3_tail t = a[i];
    for (j = i; j > 0 && a[j - 1].len < t.len; j--) a[j] = a[j - 1];
    a[j] = t;
  }
  /* A lopsided 2- or 3-tail remainder under-utilizes 4-wide SIMD: when the
  ** shorter lanes add <= 0.8x the longest lane's blocks, scalar is faster. */
  n_simd = n;
  deg = blake3_simd_degree();
  if (deg > 1) {
    rem = n % deg;
    if (rem == 2) {
      size_t b0 = doltlite_tail_blocks(a[n - 2].len);
      size_t b1 = doltlite_tail_blocks(a[n - 1].len);
      if (5 * b1 <= 4 * b0) n_simd = n - 2;
    } else if (rem == 3) {
      size_t b0 = doltlite_tail_blocks(a[n - 3].len);
      size_t b1 = doltlite_tail_blocks(a[n - 2].len);
      size_t b2 = doltlite_tail_blocks(a[n - 1].len);
      if (5 * (b1 + b2) <= 4 * b0) n_simd = n - 3;
    }
  }
  i = n_simd > 0 ? blake3_hash_tails_simd(a, n_simd) : 0;
#ifdef DOLTLITE_HAVE_TAILS4
  for (; i + 1 < n_simd; i += 4) {
    doltlite_tails4(&a[i], n_simd - i < 4 ? n_simd - i : 4);
  }
#endif
  for (; i < n; i++) doltlite_tail_scalar(&a[i]);
}

/* hash_many() vectorizes whole groups of four or more and compresses the
** stragglers one at a time. Repeating the first input to fill the last group
** costs nothing a SIMD lane was not already doing. */
static void doltlite_hash_batch(const uint8_t **batch, uint8_t **dest,
                                size_t k, size_t blocks, uint64_t counter,
                                uint8_t flags, uint8_t flags_start,
                                uint8_t flags_end) {
  uint8_t cvs[DOLTLITE_BATCH_MAX * BLAKE3_OUT_LEN];
  size_t off = 0;
  if (k == 1 && blocks == 1) {
    uint32_t cv_words[8];
    memcpy(cv_words, IV, BLAKE3_KEY_LEN);
    blake3_compress_in_place(cv_words, batch[0], BLAKE3_BLOCK_LEN, counter,
                             flags | flags_start | flags_end);
    store_cv_words(dest[0], cv_words);
    return;
  }
  while (off < k) {
    const uint8_t *sub[DOLTLITE_BATCH_MAX];
    size_t chunk = (k - off < DOLTLITE_BATCH_MAX) ? (k - off) : DOLTLITE_BATCH_MAX;
    size_t padded = chunk;
    size_t i;
    for (i = 0; i < chunk; i++) sub[i] = batch[off + i];
    while (padded & 3) sub[padded++] = sub[0];
    blake3_hash_many(sub, padded, blocks, IV, counter, false, flags,
                     flags_start, flags_end, cvs);
    for (i = 0; i < chunk; i++) {
      memcpy(dest[off + i], &cvs[i * BLAKE3_OUT_LEN], BLAKE3_OUT_LEN);
    }
    off += chunk;
  }
}

static DOLTLITE_NOINLINE void doltlite_hash_group(
    const uint8_t *const *inputs, const size_t *lens, size_t n, uint8_t *out,
    uint8_t *const *out_cvs, size_t max_cvs, size_t *out_n_cvs,
    const blake3_tail *tiny_roots, size_t n_tiny) {
  uint8_t cv_pool[DOLTLITE_MANY_CV_POOL * BLAKE3_OUT_LEN];
  uint8_t *cv_src[DOLTLITE_MANY_GROUP];
  uint16_t cv_off[DOLTLITE_MANY_GROUP];
  uint8_t count[DOLTLITE_MANY_GROUP];
  blake3_tail tails[DOLTLITE_MANY_GROUP + DOLTLITE_TINY_GROUP + MAX_SIMD_DEGREE];
  const uint8_t *batch[DOLTLITE_MANY_GROUP];
  uint8_t *dest[DOLTLITE_MANY_GROUP];
  size_t width = blake3_hash_full_chunks_width();
  size_t max_len = 0;
  size_t n_tails = 0;
  size_t pool_pos = 0;
  size_t more = 1;
  size_t i, j, k;

  for (i = 0; i < n; i++) {
    size_t cnt = (lens[i] + BLAKE3_CHUNK_LEN - 1) / BLAKE3_CHUNK_LEN;
    cv_off[i] = (uint16_t)pool_pos;
    count[i] = (uint8_t)cnt;
    pool_pos += cnt;
    if (out_cvs != NULL && out_cvs[i] != NULL && cnt <= max_cvs) {
      cv_src[i] = out_cvs[i];
      out_n_cvs[i] = cnt;
    } else {
      cv_src[i] = &cv_pool[(size_t)cv_off[i] * BLAKE3_OUT_LEN];
      if (out_cvs != NULL) out_n_cvs[i] = 0;
    }
    if (lens[i] > max_len) max_len = lens[i];
  }
  if (width > 0) {
    const uint8_t *full_in[MAX_SIMD_DEGREE];
    uint32_t full_ctr[MAX_SIMD_DEGREE];
    uint8_t *full_out[MAX_SIMD_DEGREE];
    size_t full_k = 0;
    for (i = 0; i < n; i++) {
      uint8_t *cv_i = cv_src[i];
      size_t off = 0;
      for (j = 0; off + BLAKE3_CHUNK_LEN <= lens[i];
           j++, off += BLAKE3_CHUNK_LEN) {
        full_in[full_k] = inputs[i] + off;
        full_ctr[full_k] = (uint32_t)j;
        full_out[full_k] = &cv_i[j * BLAKE3_OUT_LEN];
        full_k++;
        if (full_k == width) {
          blake3_hash_full_chunks_simd(full_in, full_ctr, width, full_out);
          full_k = 0;
        }
      }
      if (off < lens[i]) {
        tails[n_tails].p = inputs[i] + off;
        tails[n_tails].len = lens[i] - off;
        tails[n_tails].counter = j;
        tails[n_tails].out = &cv_i[j * BLAKE3_OUT_LEN];
        tails[n_tails].end_flags = CHUNK_END;
        n_tails++;
      }
    }
    for (i = 0; i < n_tiny; i++) {
      tails[n_tails++] = tiny_roots[i];
    }
    if (full_k > 0 && n_tails == 0) {
      if (full_k == 1) {
        blake3_tail t;
        t.p = full_in[0];
        t.len = BLAKE3_CHUNK_LEN;
        t.counter = full_ctr[0];
        t.out = full_out[0];
        t.end_flags = CHUNK_END;
        doltlite_tail_scalar(&t);
      } else {
        blake3_hash_full_chunks_simd(full_in, full_ctr, full_k, full_out);
      }
    } else {
      for (i = 0; i < full_k; i++) {
        tails[n_tails].p = full_in[i];
        tails[n_tails].len = BLAKE3_CHUNK_LEN;
        tails[n_tails].counter = full_ctr[i];
        tails[n_tails].out = full_out[i];
        tails[n_tails].end_flags = CHUNK_END;
        n_tails++;
      }
      doltlite_hash_tails(tails, n_tails);
    }
  } else {
    for (j = 0; j * BLAKE3_CHUNK_LEN < max_len; j++) {
      size_t off = j * BLAKE3_CHUNK_LEN;
      k = 0;
      for (i = 0; i < n; i++) {
        uint8_t *cv_i = cv_src[i];
        if (off >= lens[i]) continue;
        if (lens[i] - off >= BLAKE3_CHUNK_LEN) {
          batch[k] = inputs[i] + off;
          dest[k++] = &cv_i[j * BLAKE3_OUT_LEN];
        } else {
          tails[n_tails].p = inputs[i] + off;
          tails[n_tails].len = lens[i] - off;
          tails[n_tails].counter = j;
          tails[n_tails].out = &cv_i[j * BLAKE3_OUT_LEN];
          tails[n_tails].end_flags = CHUNK_END;
          n_tails++;
        }
      }
      if (k > 0) {
        doltlite_hash_batch(batch, dest, k, BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN,
                            j, 0, CHUNK_START, CHUNK_END);
      }
    }
    for (i = 0; i < n_tiny; i++) {
      tails[n_tails++] = tiny_roots[i];
    }
    doltlite_hash_tails(tails, n_tails);
  }

  /* A parent's value lands in a slot at or below the pair it was read from,
  ** and a batch is read whole before any of it is written back. An odd
  ** value moves up only once its level is done, since the slot it moves to
  ** may be half of a pair still waiting in the batch. */
  while (more) {
    more = 0;
    k = 0;
    for (i = 0; i < n; i++) {
      const uint8_t *src_i = cv_src[i];
      uint8_t *dst_i = &cv_pool[(size_t)cv_off[i] * BLAKE3_OUT_LEN];
      size_t pairs = count[i] > 2 ? (size_t)count[i] / 2 : 0;
      for (j = 0; j < pairs; j++) {
        batch[k] = &src_i[2 * j * BLAKE3_OUT_LEN];
        dest[k++] = &dst_i[j * BLAKE3_OUT_LEN];
        if (k == DOLTLITE_MANY_GROUP) {
          doltlite_hash_batch(batch, dest, k, 1, 0, PARENT, 0, 0);
          k = 0;
        }
      }
    }
    if (k > 0) doltlite_hash_batch(batch, dest, k, 1, 0, PARENT, 0, 0);
    for (i = 0; i < n; i++) {
      const uint8_t *src_i = cv_src[i];
      uint8_t *dst_i = &cv_pool[(size_t)cv_off[i] * BLAKE3_OUT_LEN];
      size_t pairs = (size_t)count[i] / 2;
      if (count[i] <= 2) continue;
      if (count[i] & 1) {
        memcpy(&dst_i[pairs * BLAKE3_OUT_LEN],
               &src_i[((size_t)count[i] - 1) * BLAKE3_OUT_LEN], BLAKE3_OUT_LEN);
      }
      cv_src[i] = dst_i;
      count[i] = (uint8_t)(pairs + (count[i] & 1));
      if (count[i] > 2) more = 1;
    }
  }
  for (i = 0; i < n; i++) {
    batch[i] = cv_src[i];
    dest[i] = out + i * BLAKE3_OUT_LEN;
  }
  doltlite_hash_batch(batch, dest, n, 1, 0, PARENT | ROOT, 0, 0);
}

void blake3_hash_oneshot_many_with_cvs(const void *const *inputs,
                                       const size_t *input_lens, size_t n,
                                       uint8_t *out, uint8_t *const *out_cvs,
                                       size_t max_cvs, size_t *out_n_cvs) {
  const uint8_t *group[DOLTLITE_MANY_GROUP];
  size_t lens[DOLTLITE_MANY_GROUP];
  size_t at[DOLTLITE_MANY_GROUP];
  uint8_t hashes[DOLTLITE_MANY_GROUP * BLAKE3_OUT_LEN];
  uint8_t *g_cvs[DOLTLITE_MANY_GROUP];
  size_t g_ncvs[DOLTLITE_MANY_GROUP];
  blake3_tail tiny_roots[DOLTLITE_TINY_GROUP];
  size_t k = 0;
  size_t n_tiny = 0;
  size_t pool_used = 0;
  size_t i, q;

  for (i = 0; i < n; i++) {
    size_t len = input_lens[i];
    size_t n_chunks;
    if (len <= BLAKE3_CHUNK_LEN) {
      if (n_tiny == DOLTLITE_TINY_GROUP) {
        if (k > 0) {
          doltlite_hash_group(group, lens, k, hashes,
                              out_cvs != NULL ? g_cvs : NULL, max_cvs, g_ncvs,
                              tiny_roots, n_tiny);
          for (q = 0; q < k; q++) {
            memcpy(out + at[q] * BLAKE3_OUT_LEN, &hashes[q * BLAKE3_OUT_LEN],
                   BLAKE3_OUT_LEN);
            if (out_cvs != NULL) out_n_cvs[at[q]] = g_ncvs[q];
          }
          k = 0;
          pool_used = 0;
        } else {
          doltlite_hash_tails(tiny_roots, n_tiny);
        }
        n_tiny = 0;
      }
      tiny_roots[n_tiny].p = (const uint8_t *)inputs[i];
      tiny_roots[n_tiny].len = len;
      tiny_roots[n_tiny].counter = 0;
      tiny_roots[n_tiny].out = out + i * BLAKE3_OUT_LEN;
      tiny_roots[n_tiny].end_flags = CHUNK_END | ROOT;
      n_tiny++;
      if (out_cvs != NULL) out_n_cvs[i] = 0;
      continue;
    }
    if (len > DOLTLITE_MANY_MAX_CHUNKS * BLAKE3_CHUNK_LEN) {
      if (out_cvs != NULL) {
        out_n_cvs[i] = blake3_hash_with_cvs((const uint8_t *)inputs[i], len,
                                            out + i * BLAKE3_OUT_LEN,
                                            out_cvs[i], max_cvs);
      } else {
        blake3_hash_oneshot(inputs[i], len, out + i * BLAKE3_OUT_LEN,
                            BLAKE3_OUT_LEN);
      }
      continue;
    }
    n_chunks = (len + BLAKE3_CHUNK_LEN - 1) / BLAKE3_CHUNK_LEN;
    if (k == DOLTLITE_MANY_GROUP
     || pool_used + n_chunks > DOLTLITE_MANY_CV_POOL) {
      if (k == 1 && n_tiny == 0) {
        if (out_cvs != NULL) {
          out_n_cvs[at[0]] = blake3_hash_with_cvs(group[0], lens[0],
                                                  out + at[0] * BLAKE3_OUT_LEN,
                                                  g_cvs[0], max_cvs);
        } else {
          blake3_hash_oneshot(group[0], lens[0], out + at[0] * BLAKE3_OUT_LEN,
                              BLAKE3_OUT_LEN);
        }
      } else if (k > 0) {
        doltlite_hash_group(group, lens, k, hashes,
                            out_cvs != NULL ? g_cvs : NULL, max_cvs, g_ncvs,
                            tiny_roots, n_tiny);
        for (q = 0; q < k; q++) {
          memcpy(out + at[q] * BLAKE3_OUT_LEN, &hashes[q * BLAKE3_OUT_LEN],
                 BLAKE3_OUT_LEN);
          if (out_cvs != NULL) out_n_cvs[at[q]] = g_ncvs[q];
        }
        n_tiny = 0;
      }
      k = 0;
      pool_used = 0;
    }
    group[k] = (const uint8_t *)inputs[i];
    lens[k] = len;
    if (out_cvs != NULL) g_cvs[k] = out_cvs[i];
    at[k++] = i;
    pool_used += n_chunks;
  }
  if (k == 1 && n_tiny == 0) {
    if (out_cvs != NULL) {
      out_n_cvs[at[0]] = blake3_hash_with_cvs(group[0], lens[0],
                                              out + at[0] * BLAKE3_OUT_LEN,
                                              g_cvs[0], max_cvs);
    } else {
      blake3_hash_oneshot(group[0], lens[0], out + at[0] * BLAKE3_OUT_LEN,
                          BLAKE3_OUT_LEN);
    }
  } else if (k > 0) {
    doltlite_hash_group(group, lens, k, hashes,
                        out_cvs != NULL ? g_cvs : NULL, max_cvs, g_ncvs,
                        tiny_roots, n_tiny);
    for (q = 0; q < k; q++) {
      memcpy(out + at[q] * BLAKE3_OUT_LEN, &hashes[q * BLAKE3_OUT_LEN],
             BLAKE3_OUT_LEN);
      if (out_cvs != NULL) out_n_cvs[at[q]] = g_ncvs[q];
    }
  } else if (n_tiny > 0) {
    doltlite_hash_tails(tiny_roots, n_tiny);
  }
}

void blake3_hash_oneshot_many(const void *const *inputs,
                              const size_t *input_lens, size_t n,
                              uint8_t *out) {
  blake3_hash_oneshot_many_with_cvs(inputs, input_lens, n, out, NULL, 0, NULL);
}

/* DOLTLITE: fold 2..64 chunk chaining values into the exact 32-byte BLAKE3
** root hash without modifying cvs[]. */
static void doltlite_fold_cvs_small(const uint8_t *cvs, size_t n_chunks,
                                    uint8_t out_hash[BLAKE3_OUT_LEN]) {
  uint8_t buf_a[32 * BLAKE3_OUT_LEN];
  uint8_t buf_b[32 * BLAKE3_OUT_LEN];
  const uint8_t *src = cvs;
  size_t count = n_chunks;
  int flip = 0;

  while (count > 2) {
    uint8_t *dst = flip ? buf_b : buf_a;
    size_t pairs = count / 2;
    if (pairs == 1) {
      uint32_t cv_words[8];
      memcpy(cv_words, IV, BLAKE3_KEY_LEN);
      blake3_compress_in_place(cv_words, src, BLAKE3_BLOCK_LEN, 0, PARENT);
      store_cv_words(dst, cv_words);
    } else {
      const uint8_t *parents[32];
      size_t batch_len = blake3_dl_padded_batch(pairs);
      size_t i;
      for (i = 0; i < pairs; i++) {
        parents[i] = &src[2 * i * BLAKE3_OUT_LEN];
      }
      for (i = pairs; i < batch_len; i++) {
        parents[i] = parents[0];
      }
      blake3_hash_many(parents, batch_len, 1, IV, 0, false, PARENT, 0, 0, dst);
    }
    if (count & 1) {
      memcpy(&dst[pairs * BLAKE3_OUT_LEN],
             &src[(count - 1) * BLAKE3_OUT_LEN], BLAKE3_OUT_LEN);
    }
    count = pairs + (count & 1);
    src = dst;
    flip ^= 1;
  }

  {
    uint32_t cv_words[8];
    memcpy(cv_words, IV, BLAKE3_KEY_LEN);
    blake3_compress_in_place(cv_words, src, BLAKE3_BLOCK_LEN, 0,
                             PARENT | ROOT);
    store_cv_words(out_hash, cv_words);
  }
}

/* DOLTLITE: stack-based fallback for folding > 64 chunk chaining values. */
static void doltlite_fold_cvs_large(const uint8_t *cvs, size_t n_chunks,
                                    uint8_t out_hash[BLAKE3_OUT_LEN]) {
  uint8_t cv_stack[(BLAKE3_MAX_DEPTH + 1) * BLAKE3_OUT_LEN];
  size_t stack_len = 0;
  size_t i;
  for (i = 0; i < n_chunks; i++) {
    size_t post_len = (size_t)popcnt((uint64_t)i);
    while (stack_len > post_len) {
      uint8_t *p = &cv_stack[(stack_len - 2) * BLAKE3_OUT_LEN];
      uint32_t cv_words[8];
      memcpy(cv_words, IV, BLAKE3_KEY_LEN);
      blake3_compress_in_place(cv_words, p, BLAKE3_BLOCK_LEN, 0, PARENT);
      store_cv_words(p, cv_words);
      stack_len--;
    }
    memcpy(&cv_stack[stack_len * BLAKE3_OUT_LEN], &cvs[i * BLAKE3_OUT_LEN],
           BLAKE3_OUT_LEN);
    stack_len++;
  }
  while (stack_len > 2) {
    uint8_t *p = &cv_stack[(stack_len - 2) * BLAKE3_OUT_LEN];
    uint32_t cv_words[8];
    memcpy(cv_words, IV, BLAKE3_KEY_LEN);
    blake3_compress_in_place(cv_words, p, BLAKE3_BLOCK_LEN, 0, PARENT);
    store_cv_words(p, cv_words);
    stack_len--;
  }
  {
    uint32_t cv_words[8];
    memcpy(cv_words, IV, BLAKE3_KEY_LEN);
    blake3_compress_in_place(cv_words, cv_stack, BLAKE3_BLOCK_LEN, 0,
                             PARENT | ROOT);
    store_cv_words(out_hash, cv_words);
  }
}

static void doltlite_fold_cvs(const uint8_t *cvs, size_t n_chunks,
                              uint8_t out_hash[BLAKE3_OUT_LEN]) {
  if (n_chunks <= 64) {
    doltlite_fold_cvs_small(cvs, n_chunks, out_hash);
  } else {
    doltlite_fold_cvs_large(cvs, n_chunks, out_hash);
  }
}

size_t blake3_hash_with_cvs(const uint8_t *input, size_t input_len,
                            uint8_t out_hash[BLAKE3_OUT_LEN],
                            uint8_t *out_cvs, size_t max_cvs) {
  size_t n_chunks;
  size_t n_full;
  size_t tail_len;
  size_t degree;
  size_t ctr = 0;
  const uint8_t *chunks[MAX_SIMD_DEGREE];

  if (input_len <= BLAKE3_CHUNK_LEN) {
    blake3_hash_oneshot(input, input_len, out_hash, BLAKE3_OUT_LEN);
    return 0;
  }
  n_chunks = (input_len + BLAKE3_CHUNK_LEN - 1) / BLAKE3_CHUNK_LEN;
  if (out_cvs == NULL || n_chunks > max_cvs) {
    blake3_hash_oneshot(input, input_len, out_hash, BLAKE3_OUT_LEN);
    return 0;
  }

  n_full = input_len / BLAKE3_CHUNK_LEN;
  tail_len = input_len - n_full * BLAKE3_CHUNK_LEN;
  degree = blake3_simd_degree();

  while (n_full - ctr >= degree) {
    size_t i;
    for (i = 0; i < degree; i++) {
      chunks[i] = input + (ctr + i) * BLAKE3_CHUNK_LEN;
    }
    blake3_hash_many(chunks, degree, BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN, IV,
                     (uint64_t)ctr, true, 0, CHUNK_START, CHUNK_END,
                     &out_cvs[ctr * BLAKE3_OUT_LEN]);
    ctr += degree;
  }

  {
    size_t rem_full = n_full - ctr;
    size_t i;
    for (i = 0; i < rem_full; i++) {
      chunks[i] = input + (ctr + i) * BLAKE3_CHUNK_LEN;
    }
    if (tail_len > 0 &&
        blake3_hash_chunks_with_tail(chunks, rem_full,
                                     input + n_full * BLAKE3_CHUNK_LEN,
                                     tail_len, IV, (uint64_t)ctr, 0,
                                     &out_cvs[ctr * BLAKE3_OUT_LEN])) {
      tail_len = 0;
    } else {
      if (rem_full > 0) {
        size_t batch_len = blake3_dl_padded_batch(rem_full);
        if (batch_len > rem_full) {
          uint8_t tmp[MAX_SIMD_DEGREE * BLAKE3_OUT_LEN];
          for (i = rem_full; i < batch_len; i++) {
            chunks[i] = blake3_dl_pad_chunk;
          }
          blake3_hash_many(chunks, batch_len,
                           BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN, IV,
                           (uint64_t)ctr, true, 0, CHUNK_START, CHUNK_END, tmp);
          memcpy(&out_cvs[ctr * BLAKE3_OUT_LEN], tmp,
                 rem_full * BLAKE3_OUT_LEN);
        } else {
          blake3_hash_many(chunks, rem_full,
                           BLAKE3_CHUNK_LEN / BLAKE3_BLOCK_LEN, IV,
                           (uint64_t)ctr, true, 0, CHUNK_START, CHUNK_END,
                           &out_cvs[ctr * BLAKE3_OUT_LEN]);
        }
      }
      if (tail_len > 0) {
        blake3_tail t;
        t.p = input + n_full * BLAKE3_CHUNK_LEN;
        t.len = tail_len;
        t.counter = (uint64_t)n_full;
        t.out = &out_cvs[n_full * BLAKE3_OUT_LEN];
        t.end_flags = CHUNK_END;
        doltlite_tail_scalar(&t);
      }
    }
  }

  doltlite_fold_cvs(out_cvs, n_chunks, out_hash);
  return n_chunks;
}

static void doltlite_rehash_dirty_multi(const uint8_t *input, size_t input_len,
                                        uint8_t *cvs, uint64_t dirty_mask) {
  const uint8_t *full_in[64];
  uint32_t full_ctr[64];
  uint8_t *full_out[64];
  size_t n_full = input_len / BLAKE3_CHUNK_LEN;
  size_t tail_len = input_len - n_full * BLAKE3_CHUNK_LEN;
  size_t n_dirty_full = 0;
  bool has_dirty_tail = false;
  blake3_tail tail_item;
  size_t width = blake3_hash_full_chunks_width();

  tail_item.p = NULL;
  tail_item.len = 0;
  tail_item.counter = 0;
  tail_item.out = NULL;
  tail_item.end_flags = CHUNK_END;

  while (dirty_mask != 0) {
    uint64_t lsb = dirty_mask & (~dirty_mask + 1);
    size_t idx = (size_t)highest_one(lsb);
    dirty_mask ^= lsb;
    if (idx < n_full) {
      full_in[n_dirty_full] = input + idx * BLAKE3_CHUNK_LEN;
      full_ctr[n_dirty_full] = (uint32_t)idx;
      full_out[n_dirty_full] = &cvs[idx * BLAKE3_OUT_LEN];
      n_dirty_full++;
    } else {
      tail_item.p = input + n_full * BLAKE3_CHUNK_LEN;
      tail_item.len = tail_len;
      tail_item.counter = (uint64_t)n_full;
      tail_item.out = &cvs[n_full * BLAKE3_OUT_LEN];
      tail_item.end_flags = CHUNK_END;
      has_dirty_tail = true;
    }
  }

  if (width > 0) {
    size_t off = 0;
    while (n_dirty_full - off >= width) {
      blake3_hash_full_chunks_simd(&full_in[off], &full_ctr[off], width,
                                   &full_out[off]);
      off += width;
    }
    size_t rem_full = n_dirty_full - off;
    if (has_dirty_tail) {
      if (rem_full == 0) {
        doltlite_tail_scalar(&tail_item);
      } else if (rem_full == 1 && tail_len < BLAKE3_SINGLE_FULL_TAIL_MIN) {
        blake3_tail f;
        f.p = full_in[off];
        f.len = BLAKE3_CHUNK_LEN;
        f.counter = full_ctr[off];
        f.out = full_out[off];
        f.end_flags = CHUNK_END;
        doltlite_tail_scalar(&f);
        doltlite_tail_scalar(&tail_item);
      } else {
        blake3_tail tails[MAX_SIMD_DEGREE + 1];
        size_t i;
        for (i = 0; i < rem_full; i++) {
          tails[i].p = full_in[off + i];
          tails[i].len = BLAKE3_CHUNK_LEN;
          tails[i].counter = full_ctr[off + i];
          tails[i].out = full_out[off + i];
          tails[i].end_flags = CHUNK_END;
        }
        tails[rem_full] = tail_item;
        doltlite_hash_tails(tails, rem_full + 1);
      }
    } else if (rem_full == 1) {
      blake3_tail f;
      f.p = full_in[off];
      f.len = BLAKE3_CHUNK_LEN;
      f.counter = full_ctr[off];
      f.out = full_out[off];
      f.end_flags = CHUNK_END;
      doltlite_tail_scalar(&f);
    } else if (rem_full >= 2) {
      blake3_hash_full_chunks_simd(&full_in[off], &full_ctr[off], rem_full,
                                   &full_out[off]);
    }
  } else {
    size_t i;
    for (i = 0; i < n_dirty_full; i++) {
      blake3_tail f;
      f.p = full_in[i];
      f.len = BLAKE3_CHUNK_LEN;
      f.counter = full_ctr[i];
      f.out = full_out[i];
      f.end_flags = CHUNK_END;
      doltlite_tail_scalar(&f);
    }
    if (has_dirty_tail) {
      doltlite_tail_scalar(&tail_item);
    }
  }
}

void blake3_rehash_dirty_chunks(const uint8_t *input, size_t input_len,
                                uint8_t *cvs, uint64_t dirty_mask,
                                uint8_t out_hash[BLAKE3_OUT_LEN]) {
  size_t n_chunks;
  if (input_len <= BLAKE3_CHUNK_LEN) {
    blake3_hash_oneshot(input, input_len, out_hash, BLAKE3_OUT_LEN);
    return;
  }
  n_chunks = (input_len + BLAKE3_CHUNK_LEN - 1) / BLAKE3_CHUNK_LEN;
  if (n_chunks > 64) {
    blake3_hash_oneshot(input, input_len, out_hash, BLAKE3_OUT_LEN);
    return;
  }
  if (n_chunks < 64) {
    dirty_mask &= (((uint64_t)1 << n_chunks) - 1);
  }
  if (dirty_mask != 0) {
    if ((dirty_mask & (dirty_mask - 1)) == 0) {
      size_t idx = (size_t)highest_one(dirty_mask);
      size_t n_full = input_len / BLAKE3_CHUNK_LEN;
      blake3_tail t;
      t.p = input + idx * BLAKE3_CHUNK_LEN;
      t.len = (idx < n_full) ? BLAKE3_CHUNK_LEN
                             : (input_len - n_full * BLAKE3_CHUNK_LEN);
      t.counter = (uint64_t)idx;
      t.out = &cvs[idx * BLAKE3_OUT_LEN];
      t.end_flags = CHUNK_END;
      doltlite_tail_scalar(&t);
    } else {
      doltlite_rehash_dirty_multi(input, input_len, cvs, dirty_mask);
    }
  }
  doltlite_fold_cvs_small(cvs, n_chunks, out_hash);
}

static DOLTLITE_NOINLINE void doltlite_rehash_dirty_group(
    blake3_dirty_item *items, const size_t *at, size_t n,
    const blake3_tail *tiny_roots, size_t n_tiny) {
  uint8_t cv_pool[DOLTLITE_MANY_CV_POOL * BLAKE3_OUT_LEN];
  uint8_t *cv_src[DOLTLITE_MANY_GROUP];
  uint16_t cv_off[DOLTLITE_MANY_GROUP];
  uint8_t count[DOLTLITE_MANY_GROUP];
  uint64_t masks[DOLTLITE_MANY_GROUP];
  blake3_tail tails[DOLTLITE_MANY_GROUP + DOLTLITE_TINY_GROUP + MAX_SIMD_DEGREE];
  const uint8_t *batch[DOLTLITE_MANY_GROUP];
  uint8_t *dest[DOLTLITE_MANY_GROUP];
  size_t width = blake3_hash_full_chunks_width();
  size_t n_tails = 0;
  size_t pool_pos = 0;
  size_t more = 1;
  size_t i, j, k;

  for (i = 0; i < n; i++) {
    blake3_dirty_item *it = &items[at[i]];
    size_t cnt = (it->input_len + BLAKE3_CHUNK_LEN - 1) / BLAKE3_CHUNK_LEN;
    uint64_t all = (cnt == 64) ? ~(uint64_t)0 : (((uint64_t)1 << cnt) - 1);
    uint8_t *cv_i;
    uint64_t m = all;
    cv_off[i] = (uint16_t)pool_pos;
    count[i] = (uint8_t)cnt;
    pool_pos += cnt;
    if (it->out_cvs != NULL && cnt <= it->max_cvs) {
      cv_i = it->out_cvs;
      it->out_n_cvs = cnt;
    } else {
      cv_i = &cv_pool[(size_t)cv_off[i] * BLAKE3_OUT_LEN];
      it->out_n_cvs = 0;
    }
    cv_src[i] = cv_i;
    if (it->old_cvs != NULL && it->n_old_cvs >= 2) {
      if (it->n_old_cvs == cnt) {
        m = it->dirty_mask & all;
        if (m != all && cv_i != it->old_cvs) {
          memcpy(cv_i, it->old_cvs, cnt * BLAKE3_OUT_LEN);
        }
      } else {
        size_t safe = (it->n_old_cvs < cnt ? it->n_old_cvs : cnt) - 1;
        if (safe > 0) {
          uint64_t force = ~(uint64_t)0 << safe;
          m = (it->dirty_mask | force) & all;
          if (m != all && cv_i != it->old_cvs) {
            memcpy(cv_i, it->old_cvs, safe * BLAKE3_OUT_LEN);
          }
        }
      }
    }
    masks[i] = m;
  }

  if (width > 0) {
    const uint8_t *full_in[MAX_SIMD_DEGREE];
    uint32_t full_ctr[MAX_SIMD_DEGREE];
    uint8_t *full_out[MAX_SIMD_DEGREE];
    size_t full_k = 0;
    for (i = 0; i < n; i++) {
      const blake3_dirty_item *it = &items[at[i]];
      uint8_t *cv_i = cv_src[i];
      size_t n_full = it->input_len / BLAKE3_CHUNK_LEN;
      size_t tail_len = it->input_len - n_full * BLAKE3_CHUNK_LEN;
      uint64_t m = masks[i];
      while (m != 0) {
        uint64_t lsb = m & (~m + 1);
        size_t idx = (size_t)highest_one(lsb);
        m ^= lsb;
        if (idx < n_full) {
          full_in[full_k] = it->input + idx * BLAKE3_CHUNK_LEN;
          full_ctr[full_k] = (uint32_t)idx;
          full_out[full_k] = &cv_i[idx * BLAKE3_OUT_LEN];
          full_k++;
          if (full_k == width) {
            blake3_hash_full_chunks_simd(full_in, full_ctr, width, full_out);
            full_k = 0;
          }
        } else {
          tails[n_tails].p = it->input + n_full * BLAKE3_CHUNK_LEN;
          tails[n_tails].len = tail_len;
          tails[n_tails].counter = (uint64_t)n_full;
          tails[n_tails].out = &cv_i[n_full * BLAKE3_OUT_LEN];
          tails[n_tails].end_flags = CHUNK_END;
          n_tails++;
        }
      }
    }
    for (i = 0; i < n_tiny; i++) {
      tails[n_tails++] = tiny_roots[i];
    }
    if (full_k == 0) {
      doltlite_hash_tails(tails, n_tails);
    } else if (n_tails == 0) {
      if (full_k == 1) {
        blake3_tail t;
        t.p = full_in[0];
        t.len = BLAKE3_CHUNK_LEN;
        t.counter = full_ctr[0];
        t.out = full_out[0];
        t.end_flags = CHUNK_END;
        doltlite_tail_scalar(&t);
      } else {
        blake3_hash_full_chunks_simd(full_in, full_ctr, full_k, full_out);
      }
    } else if (full_k == 1 && n_tails == 1
            && tails[0].len < BLAKE3_SINGLE_FULL_TAIL_MIN) {
      blake3_tail f;
      f.p = full_in[0];
      f.len = BLAKE3_CHUNK_LEN;
      f.counter = full_ctr[0];
      f.out = full_out[0];
      f.end_flags = CHUNK_END;
      doltlite_tail_scalar(&f);
      doltlite_tail_scalar(&tails[0]);
    } else {
      for (i = 0; i < full_k; i++) {
        tails[n_tails].p = full_in[i];
        tails[n_tails].len = BLAKE3_CHUNK_LEN;
        tails[n_tails].counter = full_ctr[i];
        tails[n_tails].out = full_out[i];
        tails[n_tails].end_flags = CHUNK_END;
        n_tails++;
      }
      doltlite_hash_tails(tails, n_tails);
    }
  } else {
    for (i = 0; i < n; i++) {
      const blake3_dirty_item *it = &items[at[i]];
      uint8_t *cv_i = cv_src[i];
      size_t n_full = it->input_len / BLAKE3_CHUNK_LEN;
      size_t tail_len = it->input_len - n_full * BLAKE3_CHUNK_LEN;
      uint64_t m = masks[i];
      while (m != 0) {
        uint64_t lsb = m & (~m + 1);
        size_t idx = (size_t)highest_one(lsb);
        m ^= lsb;
        tails[n_tails].p = it->input + idx * BLAKE3_CHUNK_LEN;
        tails[n_tails].len = (idx < n_full) ? BLAKE3_CHUNK_LEN : tail_len;
        tails[n_tails].counter = (uint64_t)idx;
        tails[n_tails].out = &cv_i[idx * BLAKE3_OUT_LEN];
        tails[n_tails].end_flags = CHUNK_END;
        n_tails++;
        if (n_tails == DOLTLITE_MANY_GROUP) {
          doltlite_hash_tails(tails, n_tails);
          n_tails = 0;
        }
      }
    }
    for (i = 0; i < n_tiny; i++) {
      tails[n_tails++] = tiny_roots[i];
    }
    doltlite_hash_tails(tails, n_tails);
  }

  while (more) {
    more = 0;
    k = 0;
    for (i = 0; i < n; i++) {
      const uint8_t *src_i = cv_src[i];
      uint8_t *dst_i = &cv_pool[(size_t)cv_off[i] * BLAKE3_OUT_LEN];
      size_t pairs = count[i] > 2 ? (size_t)count[i] / 2 : 0;
      for (j = 0; j < pairs; j++) {
        batch[k] = &src_i[2 * j * BLAKE3_OUT_LEN];
        dest[k++] = &dst_i[j * BLAKE3_OUT_LEN];
        if (k == DOLTLITE_MANY_GROUP) {
          doltlite_hash_batch(batch, dest, k, 1, 0, PARENT, 0, 0);
          k = 0;
        }
      }
    }
    if (k > 0) doltlite_hash_batch(batch, dest, k, 1, 0, PARENT, 0, 0);
    for (i = 0; i < n; i++) {
      const uint8_t *src_i = cv_src[i];
      uint8_t *dst_i = &cv_pool[(size_t)cv_off[i] * BLAKE3_OUT_LEN];
      size_t pairs = (size_t)count[i] / 2;
      if (count[i] <= 2) continue;
      if (count[i] & 1) {
        memcpy(&dst_i[pairs * BLAKE3_OUT_LEN],
               &src_i[((size_t)count[i] - 1) * BLAKE3_OUT_LEN], BLAKE3_OUT_LEN);
      }
      cv_src[i] = dst_i;
      count[i] = (uint8_t)(pairs + (count[i] & 1));
      if (count[i] > 2) more = 1;
    }
  }
  for (i = 0; i < n; i++) {
    batch[i] = cv_src[i];
    dest[i] = items[at[i]].out_hash;
  }
  doltlite_hash_batch(batch, dest, n, 1, 0, PARENT | ROOT, 0, 0);
}

void blake3_rehash_dirty_many(blake3_dirty_item *items, size_t n) {
  size_t at[DOLTLITE_MANY_GROUP];
  blake3_tail tiny_roots[DOLTLITE_TINY_GROUP];
  size_t k = 0;
  size_t n_tiny = 0;
  size_t pool_used = 0;
  size_t i;

  for (i = 0; i < n; i++) {
    blake3_dirty_item *it = &items[i];
    size_t len = it->input_len;
    size_t n_chunks;
    if (len <= BLAKE3_CHUNK_LEN) {
      if (n_tiny == DOLTLITE_TINY_GROUP) {
        if (k > 0) {
          doltlite_rehash_dirty_group(items, at, k, tiny_roots, n_tiny);
          k = 0;
          pool_used = 0;
        } else {
          doltlite_hash_tails(tiny_roots, n_tiny);
        }
        n_tiny = 0;
      }
      tiny_roots[n_tiny].p = it->input;
      tiny_roots[n_tiny].len = len;
      tiny_roots[n_tiny].counter = 0;
      tiny_roots[n_tiny].out = it->out_hash;
      tiny_roots[n_tiny].end_flags = CHUNK_END | ROOT;
      n_tiny++;
      it->out_n_cvs = 0;
      continue;
    }
    n_chunks = (len + BLAKE3_CHUNK_LEN - 1) / BLAKE3_CHUNK_LEN;
    if (n_chunks > 64) {
      it->out_n_cvs = blake3_hash_with_cvs(it->input, len, it->out_hash,
                                           it->out_cvs, it->max_cvs);
      continue;
    }
    if (k == DOLTLITE_MANY_GROUP
     || pool_used + n_chunks > DOLTLITE_MANY_CV_POOL) {
      if (k == 1 && n_tiny == 0
       && (items[at[0]].old_cvs == NULL || items[at[0]].n_old_cvs < 2)) {
        blake3_dirty_item *s = &items[at[0]];
        s->out_n_cvs = blake3_hash_with_cvs(s->input, s->input_len,
                                            s->out_hash, s->out_cvs,
                                            s->max_cvs);
      } else if (k > 0) {
        doltlite_rehash_dirty_group(items, at, k, tiny_roots, n_tiny);
        n_tiny = 0;
      }
      k = 0;
      pool_used = 0;
    }
    at[k++] = i;
    pool_used += n_chunks;
  }
  if (k == 1 && n_tiny == 0
   && (items[at[0]].old_cvs == NULL || items[at[0]].n_old_cvs < 2)) {
    blake3_dirty_item *s = &items[at[0]];
    s->out_n_cvs = blake3_hash_with_cvs(s->input, s->input_len,
                                        s->out_hash, s->out_cvs, s->max_cvs);
  } else if (k > 0) {
    doltlite_rehash_dirty_group(items, at, k, tiny_roots, n_tiny);
  } else if (n_tiny > 0) {
    doltlite_hash_tails(tiny_roots, n_tiny);
  }
}
#if defined(__GNUC__)
#pragma GCC diagnostic pop
#endif
