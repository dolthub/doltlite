/* SPDX-License-Identifier: Apache-2.0 WITH LLVM-exception OR CC0-1.0
**
** Vendored verbatim from https://github.com/BLAKE3-team/BLAKE3 (1.8.5).
** See ext/blake3/LICENSE and ext/blake3/README.md. */

#ifndef BLAKE3_H
#define BLAKE3_H

#include <stddef.h>
#include <stdint.h>

#if !defined(BLAKE3_API)
# if defined(_WIN32) || defined(__CYGWIN__)
#   if defined(BLAKE3_DLL)
#     if defined(BLAKE3_DLL_EXPORTS)
#       define BLAKE3_API __declspec(dllexport)
#     else
#       define BLAKE3_API __declspec(dllimport)
#     endif
#     define BLAKE3_PRIVATE
#   else
#     define BLAKE3_API
#     define BLAKE3_PRIVATE
#   endif
# elif __GNUC__ >= 4
#   define BLAKE3_API __attribute__((visibility("default")))
#   define BLAKE3_PRIVATE __attribute__((visibility("hidden")))
# else
#   define BLAKE3_API
#   define BLAKE3_PRIVATE
# endif
#endif

#ifdef __cplusplus
extern "C" {
#endif

#define BLAKE3_VERSION_STRING "1.8.5"
#define BLAKE3_KEY_LEN 32
#define BLAKE3_OUT_LEN 32
#define BLAKE3_BLOCK_LEN 64
#define BLAKE3_CHUNK_LEN 1024
#define BLAKE3_MAX_DEPTH 54

typedef struct {
  uint32_t cv[8];
  uint64_t chunk_counter;
  uint8_t buf[BLAKE3_BLOCK_LEN];
  uint8_t buf_len;
  uint8_t blocks_compressed;
  uint8_t flags;
} blake3_chunk_state;

typedef struct {
  uint32_t key[8];
  blake3_chunk_state chunk;
  uint8_t cv_stack_len;
  uint8_t cv_stack[(BLAKE3_MAX_DEPTH + 1) * BLAKE3_OUT_LEN];
} blake3_hasher;

BLAKE3_API const char *blake3_version(void);
BLAKE3_API void blake3_hasher_init(blake3_hasher *self);
BLAKE3_API void blake3_hasher_init_keyed(blake3_hasher *self,
                                         const uint8_t key[BLAKE3_KEY_LEN]);
BLAKE3_API void blake3_hasher_init_derive_key(blake3_hasher *self, const char *context);
BLAKE3_API void blake3_hasher_init_derive_key_raw(blake3_hasher *self, const void *context,
                                                  size_t context_len);
BLAKE3_API void blake3_hasher_update(blake3_hasher *self, const void *input,
                                     size_t input_len);
BLAKE3_API void blake3_hasher_finalize(const blake3_hasher *self, uint8_t *out,
                                       size_t out_len);
BLAKE3_API void blake3_hasher_finalize_seek(const blake3_hasher *self, uint64_t seek,
                                            uint8_t *out, size_t out_len);
BLAKE3_API void blake3_hasher_reset(blake3_hasher *self);
/* DOLTLITE addition; see blake3.c. Equivalent to init/update/finalize over
** the whole buffer, but takes the wide compression path. */
BLAKE3_API void blake3_hash_oneshot(const void *input, size_t input_len,
                                    uint8_t *out, size_t out_len);
/* DOLTLITE addition; see blake3.c. out receives n 32-byte hashes. */
BLAKE3_API void blake3_hash_oneshot_many(const void *const *inputs,
                                         const size_t *input_lens, size_t n,
                                         uint8_t *out);
/* DOLTLITE addition; see blake3.c. Same as blake3_hash_oneshot_many, plus
** writes each buffer's 1 KiB chunk CVs into out_cvs[i] when non-NULL and
** chunk count <= max_cvs, storing the CV count in out_n_cvs[i] (0 otherwise). */
BLAKE3_API void blake3_hash_oneshot_many_with_cvs(const void *const *inputs,
                                                  const size_t *input_lens,
                                                  size_t n, uint8_t *out,
                                                  uint8_t *const *out_cvs,
                                                  size_t max_cvs,
                                                  size_t *out_n_cvs);
/* DOLTLITE addition; see blake3.c. Computes the 32-byte root hash into
** out_hash and, when input_len > BLAKE3_CHUNK_LEN and the 1 KiB chunk count
** fits in max_cvs, writes each chunk's 32-byte chaining value into out_cvs
** and returns the number of CVs written (otherwise returns 0). */
BLAKE3_API size_t blake3_hash_with_cvs(const uint8_t *input, size_t input_len,
                                       uint8_t out_hash[BLAKE3_OUT_LEN],
                                       uint8_t *out_cvs, size_t max_cvs);
/* DOLTLITE addition; see blake3.c. Re-hashes only the 1 KiB chunks whose bit
** is set in dirty_mask, updates cvs[] in place, and folds all chunk CVs into
** the 32-byte root hash out_hash. */
BLAKE3_API void blake3_rehash_dirty_chunks(const uint8_t *input,
                                           size_t input_len, uint8_t *cvs,
                                           uint64_t dirty_mask,
                                           uint8_t out_hash[BLAKE3_OUT_LEN]);
/* DOLTLITE addition; see blake3.c. Cross-node batched incremental BLAKE3
** rehashing (supports mixing incremental dirty-CV items with full-hash items). */
typedef struct {
  const uint8_t *input;
  size_t input_len;
  const uint8_t *old_cvs;
  size_t n_old_cvs;
  uint64_t dirty_mask;
  uint8_t *out_hash;
  uint8_t *out_cvs;
  size_t max_cvs;
  size_t out_n_cvs;
} blake3_dirty_item;

BLAKE3_API void blake3_rehash_dirty_many(blake3_dirty_item *items, size_t n);

#ifdef __cplusplus
}
#endif

#endif
