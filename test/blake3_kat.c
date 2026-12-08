#include <stdio.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include "blake3.h"

typedef struct ProllyHash { uint8_t data[20]; } ProllyHash;
extern void prollyHashCompute(const void *pData, int nData, ProllyHash *pOut);
extern void prollyHashComputeMany(const uint8_t *const *apData,
                                  const int *anData, int n, ProllyHash *aOut);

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
  return 0;
}

/* Exercise linear chunk packing edge cases: exact chunk multiples, small
** batches (n=1..20), and every partial tail length 1..1023 in pairs. */
static int run_many_edge_cases(const uint8_t *buf){
  const uint8_t *ap[20];
  int an[20];
  ProllyHash aMany[20], one;
  uint32_t r = 0x9e3779b9u;
  int n, k, t;
  for(n=1; n<=20; n++){
    for(t=0; t<3; t++){
      for(k=0; k<n; k++){
        r = r*1103515245u + 12345u;
        if( t==0 ) an[k] = (2 + (int)((r>>16)%7)) * 1024;
        else if( t==1 ) an[k] = 2048 + 371;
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
