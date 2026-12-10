#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "blake3.h"

typedef struct ProllyHash { uint8_t data[20]; } ProllyHash;
typedef struct ProllyDirtyHashItem {
  const uint8_t *pData;
  int nData;
  const uint8_t *aOldCVs;
  int nOldCVs;
  uint64_t dirtyMask;
  ProllyHash *pOutHash;
  uint8_t *aOutCVs;
  int maxOutCVs;
  int nOutCVs;
} ProllyDirtyHashItem;
extern void prollyHashCompute(const void *pData, int nData, ProllyHash *pOut);
extern void prollyHashComputeMany(const uint8_t *const *apData,
                                  const int *anData, int n, ProllyHash *aOut);
extern void prollyHashComputeManyWithCVs(const uint8_t *const *apData,
                                         const int *anData, int n,
                                         ProllyHash *aOut,
                                         uint8_t *const *apCVs, int maxCVs,
                                         int *anCVs);
extern int prollyHashComputeWithCVs(const void *pData, int nData,
                                    ProllyHash *pOut, uint8_t *aCVs,
                                    int maxCVs);
extern void prollyHashRehashDirty(const void *pData, int nData, uint8_t *aCVs,
                                  uint64_t dirtyMask, ProllyHash *pOut);
extern void prollyHashRehashDirtyMany(ProllyDirtyHashItem *aItems, int n);

static void print_hex(const uint8_t *p, int n){
  int i;
  for(i=0; i<n; i++) printf("%02x", p[i]);
}

/* Pure incremental reference: feed 53-byte steps so compress_chunks_parallel
** is never invoked by the reference path. */
static void ref_blake3_inc(const uint8_t *buf, int len, uint8_t out[32]){
  blake3_hasher h;
  int off = 0;
  blake3_hasher_init(&h);
  while( off<len ){
    int step = len - off < 53 ? len - off : 53;
    blake3_hasher_update(&h, buf + off, (size_t)step);
    off += step;
  }
  blake3_hasher_finalize(&h, out, 32);
}

static int verify_rehash_mask(const uint8_t *orig, int len,
                              const uint8_t *orig_cvs, int n_cvs,
                              uint64_t mask, uint8_t salt){
  static uint8_t work[66000];
  uint8_t cvs[64 * 32];
  ProllyHash got, want;
  int c;
  memcpy(work, orig, (size_t)len);
  if( n_cvs>0 ) memcpy(cvs, orig_cvs, (size_t)n_cvs * 32);
  for(c=0; c<n_cvs; c++){
    if( mask & ((uint64_t)1 << c) ){
      int off = c * 1024;
      int clen = len - off < 1024 ? len - off : 1024;
      work[off] ^= (uint8_t)(salt + c * 17 + 1);
      work[off + clen - 1] ^= (uint8_t)(salt + c * 31 + 3);
      if( clen > 70 ) work[off + 65] ^= (uint8_t)(salt + 0x5a);
    }
  }
  prollyHashRehashDirty(work, len, cvs, mask, &got);
  prollyHashCompute(work, len, &want);
  if( memcmp(got.data, want.data, 20) ){
    printf("rehash mismatch len=%d mask=0x%llx\n", len, (unsigned long long)mask);
    return 1;
  }
  return 0;
}

static int run_cv_rehash_test(const uint8_t *buf){
  static const int sizes[] = {
    0, 1, 64, 512, 1023, 1024, 1025, 1500, 1856, 1857, 2047, 2048,
    2049, 2900, 3071, 3072, 3073, 3712, 4095, 4096, 4097, 4800,
    5120, 5952, 5953, 6143, 6144, 6500, 7168, 7900, 8192, 8193,
    9216, 10240, 11264, 12288, 13312, 14336, 15360, 16000, 16384,
    17408, 20000, 32768, 49152, 65535, 65536
  };
  static uint8_t work[70000];
  uint8_t cvs[70 * 32];
  int L, i, c;

  /* 1. Every length 0..16384: compute with CVs matches oneshot + nCVs exact. */
  for(L=0; L<=16384; L++){
    ProllyHash got, want;
    int n_cvs = prollyHashComputeWithCVs(buf, L, &got, cvs, 64);
    int exp_cvs = L > 1024 ? (L + 1023) / 1024 : 0;
    prollyHashCompute(buf, L, &want);
    if( n_cvs != exp_cvs || memcmp(got.data, want.data, 20) ){
      printf("with_cvs mismatch at L=%d n_cvs=%d exp=%d\n", L, n_cvs, exp_cvs);
      return 1;
    }
    if( L > 1024 && (L <= 2100 || (L % 1024) <= 2 || (L % 1024) >= 1022) ){
      int n0 = prollyHashComputeWithCVs(buf, L, &got, cvs, exp_cvs - 1);
      if( n0 != 0 || memcmp(got.data, want.data, 20) ){
        printf("with_cvs cap fallback mismatch at L=%d\n", L);
        return 1;
      }
      n0 = prollyHashComputeWithCVs(buf, L, &got, NULL, 64);
      if( n0 != 0 || memcmp(got.data, want.data, 20) ){
        printf("with_cvs null fallback mismatch at L=%d\n", L);
        return 1;
      }
    }
  }

  /* 2. Large (>64 chunk) folding via doltlite_fold_cvs_large. */
  for(i=0; i<70000; i++) work[i] = (uint8_t)((i * 73 + 19) ^ (i >> 7));
  {
    ProllyHash got, want;
    int n_cvs = prollyHashComputeWithCVs(work, 70000, &got, cvs, 70);
    prollyHashCompute(work, 70000, &want);
    if( n_cvs != 69 || memcmp(got.data, want.data, 20) ){
      printf("with_cvs >64 chunks mismatch n_cvs=%d\n", n_cvs);
      return 1;
    }
  }

  /* 3. Dirty-mask rehash tests across all chunk counts 1..64. */
  for(i=0; i<(int)(sizeof(sizes)/sizeof(sizes[0])); i++){
    int len = sizes[i];
    ProllyHash base;
    int n_cvs = prollyHashComputeWithCVs(buf, len, &base, cvs, 64);

    if( verify_rehash_mask(buf, len, cvs, n_cvs, 0, 1) ) return 1;
    for(c=0; c<n_cvs; c++){
      if( verify_rehash_mask(buf, len, cvs, n_cvs, (uint64_t)1 << c, 2) ){
        return 1;
      }
    }
    if( n_cvs >= 2 && n_cvs <= 8 &&
        (len==2048 || len==2900 || len==3712 || len==4096 ||
         len==4800 || len==5953 || len==6500 || len==7900 || len==8192) ){
      uint64_t max_m = ((uint64_t)1 << n_cvs) - 1;
      uint64_t m;
      for(m=1; m<=max_m; m++){
        if( verify_rehash_mask(buf, len, cvs, n_cvs, m, (uint8_t)m) ) return 1;
      }
    } else if( n_cvs >= 2 ){
      uint64_t all = n_cvs == 64 ? ~0ULL : (((uint64_t)1 << n_cvs) - 1);
      uint64_t masks[8];
      int mi;
      masks[0] = all;
      masks[1] = ~0ULL; /* includes stray bits above n_cvs */
      masks[2] = 1ULL | ((uint64_t)1 << (n_cvs - 1));
      masks[3] = 0x5555555555555555ULL & all;
      masks[4] = 0xaaaaaaaaaaaaaaaaULL & all;
      masks[5] = (n_cvs >= 5 ? 0x1fULL : all);
      masks[6] = (n_cvs >= 9 ? 0x1ffULL : all);
      masks[7] = (n_cvs >= 17 ? 0x1ffffULL : all);
      for(mi=0; mi<8; mi++){
        if( verify_rehash_mask(buf, len, cvs, n_cvs, masks[mi], (uint8_t)(mi+5)) ){
          return 1;
        }
      }
    }
  }

  /* 4. Chained in-place mutations updating cvs[] across 20 steps. */
  {
    int len = 5960;
    ProllyHash h, want;
    uint32_t r = 0x12345678u;
    int step;
    memcpy(work, buf, (size_t)len);
    if( prollyHashComputeWithCVs(work, len, &h, cvs, 64) != 6 ) return 1;
    for(step=0; step<20; step++){
      uint64_t mask = 0;
      int k;
      for(k=0; k<1 + (step % 3); k++){
        int chunk;
        int off, clen;
        r = r * 1103515245u + 12345u;
        chunk = (int)((r >> 16) % 6);
        mask |= (uint64_t)1 << chunk;
        off = chunk * 1024;
        clen = len - off < 1024 ? len - off : 1024;
        work[off + ((int)(r >> 8) % clen)] ^= (uint8_t)(step * 37 + k + 1);
      }
      prollyHashRehashDirty(work, len, cvs, mask, &h);
      prollyHashCompute(work, len, &want);
      if( memcmp(h.data, want.data, 20) ){
        printf("chained rehash mismatch at step=%d mask=0x%llx\n",
               step, (unsigned long long)mask);
        return 1;
      }
    }
  }

  /* 5. Batched blake3_hash_oneshot_many_with_cvs & blake3_rehash_dirty_many
  ** across 1..64 nodes, lengths 0B..16384B, random dirty masks, mixed full &
  ** incremental items, and length-changing (n_old_cvs != n_chunks) items. */
  {
    static uint8_t nodes[64][16384];
    static uint8_t old_cvs[64][16 * 32];
    static uint8_t out_cvs[64][16 * 32];
    static uint8_t ref_cvs[16 * 32];
    const uint8_t *ap[64];
    int an[64], n_old[64];
    uint8_t *ap_cv[64];
    ProllyHash aHash[64], refHash;
    ProllyDirtyHashItem aDirty[64];
    uint32_t r = 0x517cc1b7u;
    static const int counts[] = {
      1, 2, 3, 4, 5, 7, 8, 9, 15, 16, 17, 32, 48, 63, 64
    };
    int ci, k;

    for(ci=0; ci<(int)(sizeof(counts)/sizeof(counts[0])); ci++){
      int n = counts[ci];
      /* 5a. prollyHashComputeManyWithCVs bit-exact hashes + CVs. */
      for(k=0; k<n; k++){
        r = r * 1103515245u + 12345u;
        if( k==0 && n>1 ) an[k] = (int)((r >> 16) % 1025);
        else if( k % 7 == 0 ) an[k] = (2 + (int)((r >> 16) % 15)) * 1024;
        else an[k] = 1 + (int)((r >> 8) % 16384);
        memcpy(nodes[k], buf + ((r >> 12) % 4096), (size_t)an[k]);
        ap[k] = nodes[k];
        ap_cv[k] = old_cvs[k];
      }
      prollyHashComputeManyWithCVs(ap, an, n, aHash, ap_cv, 16, n_old);
      for(k=0; k<n; k++){
        int ref_n = prollyHashComputeWithCVs(nodes[k], an[k], &refHash,
                                             ref_cvs, 16);
        if( n_old[k] != ref_n || memcmp(aHash[k].data, refHash.data, 20)
         || (ref_n > 0 && memcmp(old_cvs[k], ref_cvs, (size_t)ref_n * 32)) ){
          printf("many_with_cvs mismatch n=%d k=%d len=%d\n", n, k, an[k]);
          return 1;
        }
      }

      /* 5b. prollyHashRehashDirtyMany with random dirty masks, mixed full/inc,
      ** and length-changing nodes (growing/shrinking tail chunks). */
      for(k=0; k<n; k++){
        int nc = an[k] > 1024 ? (an[k] + 1023) / 1024 : 0;
        uint64_t mask = 0;
        r = r * 1103515245u + 12345u;
        if( k % 5 == 0 ){
          aDirty[k].aOldCVs = NULL;
          aDirty[k].nOldCVs = 0;
          aDirty[k].dirtyMask = 0;
        }else if( nc >= 3 && (k % 6 == 1) ){
          int mod_chunk = 1 + (int)((r >> 16) % (uint32_t)(nc - 1));
          int new_len = an[k] + ((k & 1) ? 700 : -700);
          if( new_len < mod_chunk * 1024 + 1 ) new_len = mod_chunk * 1024 + 1;
          if( new_len > 16384 ) new_len = 16384;
          for(i = mod_chunk * 1024; i < new_len; i++){
            nodes[k][i] = (uint8_t)((i * 29 + k + ci) ^ 0x55);
          }
          an[k] = new_len;
          mask = (~0ULL << mod_chunk);
          aDirty[k].aOldCVs = old_cvs[k];
          aDirty[k].nOldCVs = n_old[k];
          aDirty[k].dirtyMask = mask;
        }else if( nc >= 2 ){
          int c0, nflip = 1 + (int)((r >> 20) % 4);
          for(c0 = 0; c0 < nflip; c0++){
            int ch, off, clen;
            r = r * 1103515245u + 12345u;
            ch = (int)((r >> 16) % (uint32_t)nc);
            mask |= (uint64_t)1 << ch;
            off = ch * 1024;
            clen = an[k] - off < 1024 ? an[k] - off : 1024;
            nodes[k][off + ((int)(r >> 8) % clen)] ^= (uint8_t)(k + ci + 1);
          }
          aDirty[k].aOldCVs = old_cvs[k];
          aDirty[k].nOldCVs = n_old[k];
          aDirty[k].dirtyMask = mask;
        }else{
          aDirty[k].aOldCVs = NULL;
          aDirty[k].nOldCVs = 0;
          aDirty[k].dirtyMask = 0;
        }
        aDirty[k].pData = nodes[k];
        aDirty[k].nData = an[k];
        aDirty[k].pOutHash = &aHash[k];
        aDirty[k].aOutCVs = (k % 4 == 3) ? NULL : out_cvs[k];
        aDirty[k].maxOutCVs = 16;
        aDirty[k].nOutCVs = 0;
      }
      prollyHashRehashDirtyMany(aDirty, n);
      for(k=0; k<n; k++){
        int ref_n = prollyHashComputeWithCVs(nodes[k], an[k], &refHash,
                                             ref_cvs, 16);
        int exp_out = (aDirty[k].aOutCVs != NULL) ? ref_n : 0;
        if( memcmp(aHash[k].data, refHash.data, 20)
         || aDirty[k].nOutCVs != exp_out
         || (exp_out > 0 && memcmp(out_cvs[k], ref_cvs, (size_t)exp_out * 32)) ){
          printf("rehash_dirty_many mismatch n=%d k=%d len=%d nOut=%d exp=%d\n",
                 n, k, an[k], aDirty[k].nOutCVs, exp_out);
          return 1;
        }
      }
    }
    /* 5c. Small-root SIMD batching (len <= 1024) in prollyHashRehashDirtyMany:
    ** pure small-root batches and mixed small-root + multi-chunk batches. */
    {
      static const int small_lens[] = {
        0, 1, 2, 63, 64, 65, 127, 128, 255, 256, 511, 512, 700, 1023, 1024
      };
      static const int batch_sizes[] = { 1, 2, 3, 4, 5, 7, 8, 15, 16, 64 };
      int bi;
      for(bi=0; bi<(int)(sizeof(batch_sizes)/sizeof(batch_sizes[0])); bi++){
        int nb = batch_sizes[bi];
        for(k=0; k<nb; k++){
          int L = small_lens[(k + bi * 3) % (int)(sizeof(small_lens)/sizeof(small_lens[0]))];
          an[k] = L;
          if( L > 0 ) memcpy(nodes[k], buf + ((k * 53 + bi * 17) % 4096), (size_t)L);
          aDirty[k].pData = nodes[k];
          aDirty[k].nData = L;
          aDirty[k].aOldCVs = NULL;
          aDirty[k].nOldCVs = 0;
          aDirty[k].dirtyMask = 0;
          aDirty[k].pOutHash = &aHash[k];
          aDirty[k].aOutCVs = out_cvs[k];
          aDirty[k].maxOutCVs = 16;
          aDirty[k].nOutCVs = 99;
        }
        prollyHashRehashDirtyMany(aDirty, nb);
        for(k=0; k<nb; k++){
          prollyHashCompute(nodes[k], an[k], &refHash);
          if( memcmp(aHash[k].data, refHash.data, 20) || aDirty[k].nOutCVs != 0 ){
            printf("small_root_many mismatch nb=%d k=%d len=%d nOut=%d\n",
                   nb, k, an[k], aDirty[k].nOutCVs);
            return 1;
          }
        }
      }
    }
    /* 5d. In-place out_cvs == old_cvs aliasing + zero-mask fallback. */
    {
      ProllyDirtyHashItem di[3];
      ProllyHash h3[3], ref3;
      for(k=0; k<3; k++){
        an[k] = 3500 + k * 1024;
        memcpy(nodes[k], buf + k * 97, (size_t)an[k]);
        n_old[k] = prollyHashComputeWithCVs(nodes[k], an[k], &ref3,
                                            old_cvs[k], 16);
        di[k].pData = nodes[k];
        di[k].nData = an[k];
        di[k].aOldCVs = old_cvs[k];
        di[k].nOldCVs = n_old[k];
        di[k].dirtyMask = (k == 0) ? 0ULL : (1ULL << k);
        if( k > 0 ) nodes[k][k * 1024 + 5] ^= 0x77;
        di[k].pOutHash = &h3[k];
        di[k].aOutCVs = old_cvs[k];
        di[k].maxOutCVs = 16;
        di[k].nOutCVs = 0;
      }
      prollyHashRehashDirtyMany(di, 3);
      for(k=0; k<3; k++){
        prollyHashCompute(nodes[k], an[k], &ref3);
        if( memcmp(h3[k].data, ref3.data, 20) || di[k].nOutCVs != n_old[k] ){
          printf("dirty_many zero/alias mismatch k=%d\n", k);
          return 1;
        }
      }
    }
    /* 5e. Chained in-place out_cvs == old_cvs dirty rehash across chunk counts
    ** 2..16 (including 2-chunk zero-fold path, odd/even chunk counts, length
    ** growth/shrink, and lopsided 2/3/6/7/10/11-tail scalar/SIMD batches). */
    {
      static const int init_lens[] = {
        1025, 1500, 2048, 2049, 3072, 4097, 5500, 7168, 8193, 12345, 16384
      };
      int n_init = (int)(sizeof(init_lens) / sizeof(init_lens[0]));
      int step;
      for(k=0; k<n_init; k++){
        an[k] = init_lens[k];
        memcpy(nodes[k], buf + k * 131, (size_t)an[k]);
        n_old[k] = prollyHashComputeWithCVs(nodes[k], an[k], &refHash,
                                            old_cvs[k], 16);
      }
      for(step=0; step<8; step++){
        for(k=0; k<n_init; k++){
          int nc = (an[k] + 1023) / 1024;
          uint64_t mask = 0;
          r = r * 1103515245u + 12345u;
          if( step == 4 && nc >= 3 ){
            /* Grow or shrink in-place while reusing old_cvs == out_cvs. */
            int delta = (k & 1) ? 900 : -900;
            int new_len = an[k] + delta;
            int mod_ch = (nc > 2) ? 1 : 0;
            if( new_len < 1025 ) new_len = 1025;
            if( new_len > 16384 ) new_len = 16384;
            for(i = mod_ch * 1024; i < new_len; i++){
              nodes[k][i] = (uint8_t)((i * 19 + step * 7 + k) ^ 0x3a);
            }
            an[k] = new_len;
            mask = (~0ULL << mod_ch);
          }else{
            int c0, nflip = 1 + (int)((r >> 20) % 3);
            for(c0=0; c0<nflip; c0++){
              int ch, off, clen;
              r = r * 1103515245u + 12345u;
              ch = (int)((r >> 16) % (uint32_t)nc);
              mask |= (uint64_t)1 << ch;
              off = ch * 1024;
              clen = an[k] - off < 1024 ? an[k] - off : 1024;
              nodes[k][off + ((int)(r >> 8) % clen)] ^= (uint8_t)(step * 23 + k + 1);
            }
          }
          aDirty[k].pData = nodes[k];
          aDirty[k].nData = an[k];
          aDirty[k].aOldCVs = old_cvs[k];
          aDirty[k].nOldCVs = n_old[k];
          aDirty[k].dirtyMask = mask;
          aDirty[k].pOutHash = &aHash[k];
          aDirty[k].aOutCVs = old_cvs[k];
          aDirty[k].maxOutCVs = 16;
          aDirty[k].nOutCVs = 0;
        }
        prollyHashRehashDirtyMany(aDirty, n_init);
        for(k=0; k<n_init; k++){
          int ref_n = prollyHashComputeWithCVs(nodes[k], an[k], &refHash,
                                               ref_cvs, 16);
          if( memcmp(aHash[k].data, refHash.data, 20)
           || aDirty[k].nOutCVs != ref_n
           || memcmp(old_cvs[k], ref_cvs, (size_t)ref_n * 32) ){
            printf("chained_inplace_dirty mismatch step=%d k=%d len=%d\n",
                   step, k, an[k]);
            return 1;
          }
          n_old[k] = aDirty[k].nOutCVs;
        }
      }
      /* Lopsided tail remainders (n=2,3,6,7,10,11) covering scalar vs SIMD
      ** break-even in doltlite_hash_tails. */
      {
        static const int lopsided_n[] = { 2, 3, 6, 7, 10, 11 };
        int li;
        for(li=0; li<(int)(sizeof(lopsided_n)/sizeof(lopsided_n[0])); li++){
          int nb = lopsided_n[li];
          for(k=0; k<nb; k++){
            int L;
            if( k == 0 ) L = 1024;
            else if( k == 1 && (li & 1) ) L = 833;
            else if( k == 1 ) L = 1;
            else if( k == nb - 2 ) L = 512;
            else if( k == nb - 1 ) L = (li & 1) ? 448 : 64;
            else L = 64 * (1 + (k * 3) % 14);
            an[k] = L;
            memcpy(nodes[k], buf + ((k * 71 + li * 29) % 4096), (size_t)L);
            aDirty[k].pData = nodes[k];
            aDirty[k].nData = L;
            aDirty[k].aOldCVs = NULL;
            aDirty[k].nOldCVs = 0;
            aDirty[k].dirtyMask = 0;
            aDirty[k].pOutHash = &aHash[k];
            aDirty[k].aOutCVs = NULL;
            aDirty[k].maxOutCVs = 0;
            aDirty[k].nOutCVs = 0;
          }
          prollyHashRehashDirtyMany(aDirty, nb);
          for(k=0; k<nb; k++){
            prollyHashCompute(nodes[k], an[k], &refHash);
            if( memcmp(aHash[k].data, refHash.data, 20) ){
              printf("lopsided_tails mismatch nb=%d k=%d len=%d\n",
                     nb, k, an[k]);
              return 1;
            }
          }
        }
      }
    }
    /* Mixed-size packing: <=1KB tiny roots packed with multi-chunk dirty
    ** nodes (covering 1+1 scalar/SIMD break-even, 4-wide/8-wide batches,
    ** old_cvs==NULL + tiny_roots, and crossing DOLTLITE_TINY_GROUP=32). */
    {
      static const int tiny_lens[] = {
        0, 1, 63, 64, 65, 128, 512, 832, 833, 1023, 1024
      };
      int t;
      for(t=0; t<(int)(sizeof(tiny_lens)/sizeof(tiny_lens[0])); t++){
        uint8_t nbuf[4096];
        uint8_t cv_old[4 * 32], cv_out[4 * 32];
        size_t n_old;
        ProllyDirtyHashItem di[2];
        ProllyHash h[2], r0, r1;
        int mode;
        memcpy(nbuf, buf + t * 37, 3500);
        n_old = prollyHashComputeWithCVs(nbuf, 3500, &r0, cv_old, 4);
        for(mode=0; mode<4; mode++){
          if( mode==0 ) nbuf[10] ^= 0x5a;
          else if( mode==1 ) nbuf[3200] ^= 0x3c;
          else if( mode==2 ) nbuf[1050] ^= 0xa5;
          di[0].pData = buf + 100 + t * 19;
          di[0].nData = tiny_lens[t];
          di[0].aOldCVs = 0;
          di[0].nOldCVs = 0;
          di[0].dirtyMask = ~0ULL;
          di[0].pOutHash = &h[0];
          di[0].aOutCVs = 0;
          di[0].maxOutCVs = 0;
          di[0].nOutCVs = 0;

          di[1].pData = nbuf;
          di[1].nData = 3500;
          di[1].aOldCVs = (mode==3) ? 0 : cv_old;
          di[1].nOldCVs = (mode==3) ? 0 : n_old;
          di[1].dirtyMask = (mode==0) ? 1ULL : (mode==1 ? (1ULL<<3) : (1ULL<<1));
          di[1].pOutHash = &h[1];
          di[1].aOutCVs = cv_out;
          di[1].maxOutCVs = 4;
          di[1].nOutCVs = 0;

          prollyHashRehashDirtyMany(di, 2);
          prollyHashCompute(di[0].pData, di[0].nData, &r0);
          prollyHashCompute(di[1].pData, di[1].nData, &r1);
          if( memcmp(h[0].data, r0.data, 20) || di[0].nOutCVs != 0
           || memcmp(h[1].data, r1.data, 20) || di[1].nOutCVs != n_old ){
            printf("mixed_tiny_dirty mismatch len=%d mode=%d\n",
                   tiny_lens[t], mode);
            return 1;
          }
          memcpy(cv_old, cv_out, n_old * 32);
        }
      }
    }
    {
      /* Batch of 40 items mixing 35 tiny roots (crossing 32) and 5 dirty nodes. */
      ProllyDirtyHashItem di[40];
      ProllyHash h[40], ref_h;
      uint8_t big_nodes[5][5000];
      uint8_t big_cvs[5][8 * 32];
      size_t big_ncvs[5];
      int idx = 0, b;
      for(b=0; b<5; b++){
        int blen = 2048 + b * 600 + 137;
        memcpy(big_nodes[b], buf + b * 511, (size_t)blen);
        big_ncvs[b] = prollyHashComputeWithCVs(big_nodes[b], blen, &ref_h,
                                               big_cvs[b], 8);
        big_nodes[b][blen - 17] ^= 0x42;
      }
      for(b=0; b<40; b++){
        if( (b % 8) == 3 && idx < 5 ){
          int blen = 2048 + idx * 600 + 137;
          di[b].pData = big_nodes[idx];
          di[b].nData = blen;
          di[b].aOldCVs = big_cvs[idx];
          di[b].nOldCVs = big_ncvs[idx];
          di[b].dirtyMask = (1ULL << (big_ncvs[idx] - 1));
          di[b].pOutHash = &h[b];
          di[b].aOutCVs = big_cvs[idx];
          di[b].maxOutCVs = 8;
          di[b].nOutCVs = 0;
          idx++;
        } else {
          di[b].pData = buf + b * 97;
          di[b].nData = (b == 0) ? 0 : ((b * 137) % 1025);
          di[b].aOldCVs = 0;
          di[b].nOldCVs = 0;
          di[b].dirtyMask = ~0ULL;
          di[b].pOutHash = &h[b];
          di[b].aOutCVs = 0;
          di[b].maxOutCVs = 0;
          di[b].nOutCVs = 0;
        }
      }
      prollyHashRehashDirtyMany(di, 40);
      for(b=0; b<40; b++){
        prollyHashCompute(di[b].pData, di[b].nData, &ref_h);
        if( memcmp(h[b].data, ref_h.data, 20) ){
          printf("mixed_40 mismatch b=%d len=%d\n", b, di[b].nData);
          return 1;
        }
      }
    }
  }
  return 0;
}

static int run_oneshot_ref_test(void){
  static uint8_t buf[66000];
  static const int big[] = {
    16385, 17407, 17408, 17409, 20000, 24575, 24576, 24577,
    32767, 32768, 32769, 36000, 49151, 49152, 49153, 65535, 65536
  };
  int L, i;
  for(i=0; i<(int)sizeof(buf); i++) buf[i] = (uint8_t)((i*131 + 7) ^ (i>>5));
  for(L=0; L<=16384; L++){
    blake3_hasher h;
    uint8_t ref[32], upd[32];
    ProllyHash got;
    ref_blake3_inc(buf, L, ref);
    prollyHashCompute(buf, L, &got);
    if( memcmp(got.data, ref, 20) ){
      printf("oneshot mismatch at length %d\n", L);
      return 1;
    }
    if( L<=4200 || (L%1024)<=2 || (L%1024)>=1022 || (L%257)==0 ){
      blake3_hasher_init(&h);
      blake3_hasher_update(&h, buf, (size_t)L);
      blake3_hasher_finalize(&h, upd, 32);
      if( memcmp(upd, ref, 32) ){
        printf("update mismatch at length %d\n", L);
        return 1;
      }
    }
  }
  for(i=0; i<(int)(sizeof(big)/sizeof(big[0])); i++){
    uint8_t ref[32];
    ProllyHash got;
    ref_blake3_inc(buf, big[i], ref);
    prollyHashCompute(buf, big[i], &got);
    if( memcmp(got.data, ref, 20) ){
      printf("big oneshot mismatch at length %d\n", big[i]);
      return 1;
    }
  }
  return run_cv_rehash_test(buf);
}

/* Exercise linear chunk packing edge cases: exact chunk multiples, batches up
** to 70 (crossing DOLTLITE_MANY_GROUP=64), and every partial tail 1..1023. */
static int run_many_edge_cases(const uint8_t *buf){
  const uint8_t *ap[72];
  int an[72];
  ProllyHash aMany[72], one;
  uint32_t r = 0x9e3779b9u;
  int n, k, t;
  for(n=1; n<=70; n++){
    if( n>20 && n!=31 && n!=32 && n!=33 && n!=63 && n!=64 && n!=65 && n!=70 ){
      continue;
    }
    for(t=0; t<3; t++){
      for(k=0; k<n; k++){
        r = r*1103515245u + 12345u;
        if( t==0 ) an[k] = (2 + (int)((r>>16)%7)) * 1024;
        else if( t==1 ) an[k] = 2048 + ((k * 73) % 1023) + 1;
        else an[k] = (1 + (k%15)) * 1024 + (k%65);
        ap[k] = buf + ((r>>12) % 4096);
      }
      prollyHashComputeMany(ap, an, n, aMany);
      for(k=0; k<n; k++){
        prollyHashCompute(ap[k], an[k], &one);
        if( memcmp(one.data, aMany[k].data, 20) ){
          printf("edge mismatch n=%d t=%d k=%d len=%d\n", n, t, k, an[k]);
          return 1;
        }
      }
    }
  }
  for(t=1; t<=1023; t++){
    ap[0] = buf;       an[0] = 2048 + t;
    ap[1] = buf + 137; an[1] = 3072 + (1024 - t);
    prollyHashComputeMany(ap, an, 2, aMany);
    for(k=0; k<2; k++){
      prollyHashCompute(ap[k], an[k], &one);
      if( memcmp(one.data, aMany[k].data, 20) ){
        printf("pair tail mismatch t=%d k=%d\n", t, k);
        return 1;
      }
    }
  }
  return 0;
}

int main(int argc, char **argv){
  const char *test;
  if( argc<2 ){
    fprintf(stderr, "usage: %s <test>\n", argv[0]);
    return 2;
  }
  test = argv[1];

  if( !strcmp(test, "empty-blake3-32") ){
    blake3_hasher h;
    uint8_t out[32];
    blake3_hasher_init(&h);
    blake3_hasher_update(&h, "", 0);
    blake3_hasher_finalize(&h, out, 32);
    print_hex(out, 32);
    printf("\n");
    return 0;
  }

  if( !strcmp(test, "prolly-empty") ){
    ProllyHash h;
    prollyHashCompute("", 0, &h);
    print_hex(h.data, 20);
    printf("\n");
    return 0;
  }
  if( !strcmp(test, "prolly-abc") ){
    ProllyHash h;
    prollyHashCompute("abc", 3, &h);
    print_hex(h.data, 20);
    printf("\n");
    return 0;
  }
  if( !strcmp(test, "prolly-1024") ){
    uint8_t buf[1024];
    int i;
    ProllyHash h;
    for(i=0; i<1024; i++) buf[i] = (uint8_t)(i % 256);
    prollyHashCompute(buf, 1024, &h);
    print_hex(h.data, 20);
    printf("\n");
    return 0;
  }
  if( !strcmp(test, "prolly-4096") ){
    uint8_t *buf = malloc(4096);
    int i;
    ProllyHash h;
    if( !buf ) return 1;
    for(i=0; i<4096; i++) buf[i] = (uint8_t)(i % 256);
    prollyHashCompute(buf, 4096, &h);
    free(buf);
    print_hex(h.data, 20);
    printf("\n");
    return 0;
  }
  if( !strcmp(test, "prolly-16384") ){
    uint8_t *buf = malloc(16384);
    int i;
    ProllyHash h;
    if( !buf ) return 1;
    for(i=0; i<16384; i++) buf[i] = (uint8_t)(i % 256);
    prollyHashCompute(buf, 16384, &h);
    free(buf);
    print_hex(h.data, 20);
    printf("\n");
    return 0;
  }
  /* Arbitrary length, so the suite can pin sizes whose chunk count does not
  ** fill a SIMD batch -- those take a different path through hash_many(). */
  if( !strcmp(test, "prolly-size") ){
    uint8_t *buf;
    int n;
    int i;
    ProllyHash h;
    if( argc<3 ) return 2;
    n = atoi(argv[2]);
    if( n<0 ) return 2;
    buf = malloc(n ? (size_t)n : 1);
    if( !buf ) return 1;
    for(i=0; i<n; i++) buf[i] = (uint8_t)(i % 256);
    prollyHashCompute(buf, n, &h);
    free(buf);
    print_hex(h.data, 20);
    printf("\n");
    return 0;
  }

  /* Every length 0..16384 and multi-subtree sizes up to 65536 must match pure
  ** incremental streaming BLAKE3 (fed in 53-byte steps). */
  if( !strcmp(test, "prolly-oneshot-ref") ){
    if( run_oneshot_ref_test() ) return 1;
    printf("ok\n");
    return 0;
  }

  /* Batched hashing must match one-at-a-time hashing for every length,
  ** including chunk boundaries and buffers sharing a batch with others. */
  if( !strcmp(test, "prolly-many") ){
    static uint8_t buf[40000];
    const uint8_t *ap[40];
    int an[40];
    ProllyHash aMany[40], one;
    uint32_t r = 1;
    int nCase = 0, nBad = 0;
    int L, k, i;
    for(i=0; i<(int)sizeof(buf); i++) buf[i] = (uint8_t)(i*131 + 7);
    if( run_many_edge_cases(buf) ) return 1;
    for(L=0; L<=34000; L++){
      int n, me;
      if( L>4200 && (L%1024)>1 && (L%1024)<1023 ) continue;
      r = r*1103515245u + 12345u; n = 1 + (int)((r>>16) % 40);
      r = r*1103515245u + 12345u; me = (int)((r>>16) % (uint32_t)n);
      for(k=0; k<n; k++){
        r = r*1103515245u + 12345u;
        /* Every third case lets the neighbours grow to the largest node,
        ** so parent levels of every depth share a batch. */
        an[k] = k==me ? L : (int)((r>>8) % (L%3==0 ? 16385 : 8000));
        ap[k] = buf + (r>>20) % 5000;
      }
      prollyHashComputeMany(ap, an, n, aMany);
      for(k=0; k<n; k++){
        prollyHashCompute(ap[k], an[k], &one);
        nCase++;
        if( memcmp(one.data, aMany[k].data, 20) ){
          if( !nBad ) printf("mismatch at length %d\n", an[k]);
          nBad++;
        }
      }
    }
    if( nBad ) return 1;
    printf("ok\n");
    return nCase>0 ? 0 : 1;
  }

  fprintf(stderr, "unknown test: %s\n", test);
  return 2;
}
