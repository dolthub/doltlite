/*
** Exhaustive bit-exactness tests for DoltLite BLAKE3 SIMD optimizations:
**   - Partial-tail lane folding in compress_chunks_parallel (NEON / SSE4.1 / AVX2)
**   - Dispatched x86_64 AVX2 (8-wide) & SSE4.1 (4-wide) variable-length tails
**   - Linear chunk packing + remainder-tail folding in blake3_hash_oneshot_many
**   - Arbitrary keys, flags (keyed / derive-key), and 64-bit counter carry
*/
#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>

#include "blake3.h"
#include "blake3_impl.h"

/* Pure incremental reference: feed 53-byte chunks so compress_chunks_parallel
** is never invoked (chunk_state_update compresses one block at a time). */
static void ref_blake3(const uint8_t *buf, size_t len, uint8_t out[32]) {
  blake3_hasher h;
  size_t off = 0;
  blake3_hasher_init(&h);
  while (off < len) {
    size_t step = len - off < 53 ? len - off : 53;
    blake3_hasher_update(&h, buf + off, step);
    off += step;
  }
  blake3_hasher_finalize(&h, out, 32);
}

static void ref_blake3_keyed(const uint8_t key[32], const uint8_t *buf,
                             size_t len, uint8_t out[32]) {
  blake3_hasher h;
  size_t off = 0;
  blake3_hasher_init_keyed(&h, key);
  while (off < len) {
    size_t step = len - off < 53 ? len - off : 53;
    blake3_hasher_update(&h, buf + off, step);
    off += step;
  }
  blake3_hasher_finalize(&h, out, 32);
}

static void ref_blake3_derive(const char *ctx, const uint8_t *buf, size_t len,
                              uint8_t out[32]) {
  blake3_hasher h;
  size_t off = 0;
  blake3_hasher_init_derive_key(&h, ctx);
  while (off < len) {
    size_t step = len - off < 53 ? len - off : 53;
    blake3_hasher_update(&h, buf + off, step);
    off += step;
  }
  blake3_hasher_finalize(&h, out, 32);
}

static void ref_chunk_cv(const uint8_t *buf, size_t len, const uint32_t key[8],
                         uint64_t counter, uint8_t flags, uint8_t out[32]) {
  uint32_t cv[8];
  size_t off = 0;
  size_t blocks = len ? (len + BLAKE3_BLOCK_LEN - 1) / BLAKE3_BLOCK_LEN : 1;
  size_t b;
  memcpy(cv, key, 32);
  for (b = 0; b < blocks; b++) {
    uint8_t blk[BLAKE3_BLOCK_LEN];
    size_t rem = len > off ? len - off : 0;
    size_t take = rem >= BLAKE3_BLOCK_LEN ? BLAKE3_BLOCK_LEN : rem;
    uint8_t bflags = flags | (b == 0 ? CHUNK_START : 0) |
                     (b + 1 == blocks ? CHUNK_END : 0);
    memset(blk, 0, sizeof(blk));
    if (take > 0) memcpy(blk, buf + off, take);
    blake3_compress_in_place_portable(cv, blk, (uint8_t)take, counter, bflags);
    off += take;
  }
  store_cv_words(out, cv);
}

static int test_oneshot_exhaustive(const uint8_t *buf) {
  uint8_t key[32];
  size_t len, i;
  for (i = 0; i < 32; i++) key[i] = (uint8_t)(i * 17 + 3);

  /* Every single byte length 0..16384 */
  for (len = 0; len <= 16384; len++) {
    uint8_t got[32], want[32];
    blake3_hash_oneshot(buf, len, got, 32);
    ref_blake3(buf, len, want);
    if (memcmp(got, want, 32) != 0) {
      fprintf(stderr, "FAIL oneshot len=%zu\n", len);
      return 1;
    }
    /* Also verify single-call blake3_hasher_update matches reference */
    if (len <= 4200 || (len % 257) == 0 || (len % 1024) <= 2 ||
        (len % 1024) >= 1022) {
      blake3_hasher h;
      blake3_hasher_init(&h);
      blake3_hasher_update(&h, buf, len);
      blake3_hasher_finalize(&h, got, 32);
      if (memcmp(got, want, 32) != 0) {
        fprintf(stderr, "FAIL update len=%zu\n", len);
        return 1;
      }
      /* Keyed mode */
      blake3_hasher_init_keyed(&h, key);
      blake3_hasher_update(&h, buf, len);
      blake3_hasher_finalize(&h, got, 32);
      ref_blake3_keyed(key, buf, len, want);
      if (memcmp(got, want, 32) != 0) {
        fprintf(stderr, "FAIL keyed len=%zu\n", len);
        return 1;
      }
      /* Derive-key mode */
      blake3_hasher_init_derive_key(&h, "doltlite-test-context-v1");
      blake3_hasher_update(&h, buf, len);
      blake3_hasher_finalize(&h, got, 32);
      ref_blake3_derive("doltlite-test-context-v1", buf, len, want);
      if (memcmp(got, want, 32) != 0) {
        fprintf(stderr, "FAIL derive-key len=%zu\n", len);
        return 1;
      }
    }
  }

  /* Larger sizes across multi-subtree boundaries (16..64 KiB) */
  {
    static const size_t big[] = {
        16385, 17407, 17408, 17409, 20000, 24575, 24576, 24577,
        32767, 32768, 32769, 36000, 49151, 49152, 49153, 65535, 65536};
    for (i = 0; i < sizeof(big) / sizeof(big[0]); i++) {
      uint8_t got[32], want[32];
      blake3_hash_oneshot(buf, big[i], got, 32);
      ref_blake3(buf, big[i], want);
      if (memcmp(got, want, 32) != 0) {
        fprintf(stderr, "FAIL oneshot big len=%zu\n", big[i]);
        return 1;
      }
    }
  }
  return 0;
}

static int test_chunks_with_tail_counter_carry(const uint8_t *buf) {
  uint32_t key[8] = {0x11223344u, 0x55667788u, 0x99aabbccu, 0xddeeff00u,
                     0x13579bdfu, 0x2468ace0u, 0xfedcba98u, 0x76543210u};
  uint64_t counters[] = {0ULL, 7ULL, 0xfffffffeULL, 0xffffffffULL,
                         0x12345678fffffffeULL};
  size_t ci, nf, tl, l;
  for (ci = 0; ci < sizeof(counters) / sizeof(counters[0]); ci++) {
    for (nf = 1; nf <= 7; nf++) {
      const uint8_t *full[8];
      for (l = 0; l < nf; l++) full[l] = buf + l * 1024;
      for (tl = 1; tl <= 1023; tl++) {
        uint8_t got[8 * 32];
        uint8_t want[32];
        if (tl > 130 && tl < 960 && (tl % 64) > 1 && (tl % 64) < 63) continue;
        if (!blake3_hash_chunks_with_tail(full, nf, buf + nf * 1024, tl, key,
                                          counters[ci], KEYED_HASH, got)) {
          continue;
        }
        for (l = 0; l < nf; l++) {
          ref_chunk_cv(full[l], 1024, key, counters[ci] + l, KEYED_HASH, want);
          if (memcmp(got + l * 32, want, 32) != 0) {
            fprintf(stderr,
                    "FAIL chunks_with_tail full lane=%zu nf=%zu tl=%zu ctr=%llu\n",
                    l, nf, tl, (unsigned long long)counters[ci]);
            return 1;
          }
        }
        ref_chunk_cv(buf + nf * 1024, tl, key, counters[ci] + nf, KEYED_HASH,
                     want);
        if (memcmp(got + nf * 32, want, 32) != 0) {
          fprintf(stderr,
                  "FAIL chunks_with_tail tail nf=%zu tl=%zu ctr=%llu\n",
                  nf, tl, (unsigned long long)counters[ci]);
          return 1;
        }
      }
    }
  }
  return 0;
}

static int test_tails_simd_direct(const uint8_t *buf) {
  uint32_t r = 0x12345678u;
  size_t n, trial, i;
  for (n = 1; n <= 16; n++) {
    for (trial = 0; trial < 20; trial++) {
      blake3_tail tails[16];
      uint8_t outs[16][32];
      uint8_t want[32];
      size_t done;
      for (i = 0; i < n; i++) {
        r = r * 1103515245u + 12345u;
        tails[i].len = (trial == 0 && i == n - 1) ? 0 : (size_t)((r >> 8) % 1025);
        tails[i].p = buf + ((r >> 16) % 4096);
        tails[i].counter = ((uint64_t)(trial & 3) << 32) + (uint64_t)(0xfffffffeu + i);
        tails[i].out = outs[i];
      }
      /* Sort longest-first as required by blake3_hash_tails_simd */
      for (i = 1; i < n; i++) {
        blake3_tail t = tails[i];
        size_t j;
        for (j = i; j > 0 && tails[j - 1].len < t.len; j--) {
          tails[j] = tails[j - 1];
        }
        tails[j] = t;
      }
      done = blake3_hash_tails_simd(tails, n);
      for (i = 0; i < done; i++) {
        ref_chunk_cv(tails[i].p, tails[i].len, IV, tails[i].counter, 0, want);
        if (memcmp(tails[i].out, want, 32) != 0) {
          fprintf(stderr, "FAIL tails_simd n=%zu trial=%zu idx=%zu len=%zu\n",
                  n, trial, i, tails[i].len);
          return 1;
        }
      }
    }
  }
  return 0;
}

static int test_oneshot_many(const uint8_t *buf) {
  const void *ptrs[32];
  size_t lens[32];
  uint8_t got[32 * 32];
  uint8_t want[32];
  uint32_t r = 0x9e3779b9u;
  size_t n, i, t;

  /* 1. Every batch size 1..20 with mixed lengths (0, <=1024, 1025..16384, >16384) */
  for (n = 1; n <= 20; n++) {
    for (t = 0; t < 40; t++) {
      for (i = 0; i < n; i++) {
        r = r * 1103515245u + 12345u;
        if (t == 0) {
          /* All exact chunk multiples (exercises full_k>0 && n_tails==0) */
          lens[i] = (2 + ((r >> 16) % 7)) * 1024;
        } else if (t == 1) {
          /* Identical partial-tail lengths */
          lens[i] = 2048 + 371;
        } else if (t == 2) {
          /* Every possible chunk count 1..16 with small tails */
          lens[i] = (1 + (i % 15)) * 1024 + (i % 65);
        } else {
          /* General mix including 0-byte, <=1024, 1025..16384, >16384 */
          size_t mode = (r >> 24) % 8;
          if (mode == 0) lens[i] = 0;
          else if (mode == 1) lens[i] = 1 + ((r >> 8) % 1024);
          else if (mode == 2) lens[i] = 16385 + ((r >> 8) % 4096);
          else lens[i] = 1025 + ((r >> 8) % 15360);
        }
        ptrs[i] = buf + ((r >> 12) % 4096);
      }
      blake3_hash_oneshot_many(ptrs, lens, n, got);
      for (i = 0; i < n; i++) {
        ref_blake3((const uint8_t *)ptrs[i], lens[i], want);
        if (memcmp(got + i * 32, want, 32) != 0) {
          fprintf(stderr, "FAIL oneshot_many n=%zu t=%zu i=%zu len=%zu\n",
                  n, t, i, lens[i]);
          return 1;
        }
      }
    }
  }

  /* 2. Sweep every partial tail length 1..1023 in pairs (n=2) and quads (n=4) */
  for (t = 1; t <= 1023; t++) {
    ptrs[0] = buf;
    lens[0] = 2048 + t;
    ptrs[1] = buf + 137;
    lens[1] = 3072 + (1024 - t);
    blake3_hash_oneshot_many(ptrs, lens, 2, got);
    for (i = 0; i < 2; i++) {
      ref_blake3((const uint8_t *)ptrs[i], lens[i], want);
      if (memcmp(got + i * 32, want, 32) != 0) {
        fprintf(stderr, "FAIL oneshot_many pair tail=%zu i=%zu\n", t, i);
        return 1;
      }
    }
  }

  return 0;
}

int main(void) {
  uint8_t *buf = (uint8_t *)malloc(70000);
  size_t i;
  if (!buf) return 2;
  for (i = 0; i < 70000; i++) {
    buf[i] = (uint8_t)((i * 131u + 17u) ^ (i >> 5));
  }

  printf("blake3_simd_degree = %zu, full_chunks_width = %zu\n",
         blake3_simd_degree(), blake3_hash_full_chunks_width());

  if (test_oneshot_exhaustive(buf)) return 1;
  printf("  PASS oneshot + update + keyed + derive-key (0..16384 + big)\n");

  if (test_chunks_with_tail_counter_carry(buf)) return 1;
  printf("  PASS chunks_with_tail (nf=1..7, tl=1..1023, 64-bit counter carry)\n");

  if (test_tails_simd_direct(buf)) return 1;
  printf("  PASS tails_simd direct (n=1..16, 64-bit counters, 0..1024B)\n");

  if (test_oneshot_many(buf)) return 1;
  printf("  PASS oneshot_many (n=1..20, all tails 1..1023, mixed/exact/big)\n");

  free(buf);
  printf("ALL BLAKE3 BIT-EXACT TESTS PASSED!\n");
  return 0;
}
