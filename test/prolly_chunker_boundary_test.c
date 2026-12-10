#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#if !defined(_WIN32)
#include <pthread.h>
#endif
#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_xxhash.h"
#include "prolly_chunker.h"
#include "prolly_cursor.h"
#include "prolly_mutate.h"
#include "prolly_check.h"
#include "prolly_node.h"
#include "chunk_store.h"
#include "lib/c_test_common.h"

static void encodeIntKey(i64 v, u8 key[8]){
  int j;
  for(j=7; j>=0; j--){
    key[j] = (u8)(v & 0xff);
    v >>= 8;
  }
}

static int parseHexHash(const char *z, ProllyHash *pOut){
  int i;
  if( !z || (int)strlen(z)!=PROLLY_HASH_SIZE*2 ) return 0;
  for(i=0; i<PROLLY_HASH_SIZE; i++){
    unsigned int b = 0;
    if( sscanf(z + 2*i, "%2x", &b)!=1 ) return 0;
    pOut->data[i] = (u8)b;
  }
  return 1;
}

/* XXH32(seed=0), BE int keys 0..31. */
static const struct { int key; u32 h; } aXxh[] = {
  {0, 0xdeb39513u},
  {1, 0xf414a945u},
  {2, 0xd53c8ecbu},
  {3, 0xea0bee70u},
  {4, 0xf8cdd998u},
  {5, 0x17d5f46au},
  {6, 0xb2edcb43u},
  {7, 0x87a9925eu},
  {8, 0xa3301e1du},
  {9, 0x4c537cb4u},
  {10, 0x8b4174ddu},
  {11, 0x5ece03f1u},
  {12, 0xbb28819cu},
  {13, 0x52f7a644u},
  {14, 0x867ce427u},
  {15, 0xfd624c39u},
  {16, 0x15d91f09u},
  {17, 0x9efb9836u},
  {18, 0xd2b74cf3u},
  {19, 0x7d456185u},
  {20, 0xeaabb43du},
  {21, 0xa3f424a0u},
  {22, 0xff4b9b11u},
  {23, 0x0817d47au},
  {24, 0x10d28df6u},
  {25, 0x08ab1330u},
  {26, 0x14c039bdu},
  {27, 0x04d7fa0eu},
  {28, 0xe76e2dbdu},
  {29, 0x74e636d9u},
  {30, 0x3119a83eu},
  {31, 0xf5b8a0e0u},
};

/* Weibull grid, float bit-for-bit. */
static const struct {
  u32 size;
  u32 thisSize;
  u32 hash;
  int want;
} aWeibull[] = {
  {512u, 8u, 0x00000000u, 1},
  {512u, 8u, 0x00000001u, 1},
  {512u, 8u, 0x00000100u, 1},
  {512u, 8u, 0x7fffffffu, 0},
  {512u, 8u, 0x80000000u, 0},
  {512u, 8u, 0xffffffffu, 0},
  {512u, 8u, 0x12345678u, 0},
  {512u, 8u, 0xabcdef01u, 0},
  {512u, 8u, 0x55aa55aau, 0},
  {512u, 8u, 0x0f0f0f0fu, 0},
  {512u, 16u, 0x00000000u, 1},
  {512u, 16u, 0x00000001u, 1},
  {512u, 16u, 0x00000100u, 1},
  {512u, 16u, 0x7fffffffu, 0},
  {512u, 16u, 0x80000000u, 0},
  {512u, 16u, 0xffffffffu, 0},
  {512u, 16u, 0x12345678u, 0},
  {512u, 16u, 0xabcdef01u, 0},
  {512u, 16u, 0x55aa55aau, 0},
  {512u, 16u, 0x0f0f0f0fu, 0},
  {512u, 24u, 0x00000000u, 1},
  {512u, 24u, 0x00000001u, 1},
  {512u, 24u, 0x00000100u, 1},
  {512u, 24u, 0x7fffffffu, 0},
  {512u, 24u, 0x80000000u, 0},
  {512u, 24u, 0xffffffffu, 0},
  {512u, 24u, 0x12345678u, 0},
  {512u, 24u, 0xabcdef01u, 0},
  {512u, 24u, 0x55aa55aau, 0},
  {512u, 24u, 0x0f0f0f0fu, 0},
  {512u, 32u, 0x00000000u, 1},
  {512u, 32u, 0x00000001u, 1},
  {512u, 32u, 0x00000100u, 1},
  {512u, 32u, 0x7fffffffu, 0},
  {512u, 32u, 0x80000000u, 0},
  {512u, 32u, 0xffffffffu, 0},
  {512u, 32u, 0x12345678u, 0},
  {512u, 32u, 0xabcdef01u, 0},
  {512u, 32u, 0x55aa55aau, 0},
  {512u, 32u, 0x0f0f0f0fu, 0},
  {512u, 64u, 0x00000000u, 1},
  {512u, 64u, 0x00000001u, 1},
  {512u, 64u, 0x00000100u, 1},
  {512u, 64u, 0x7fffffffu, 0},
  {512u, 64u, 0x80000000u, 0},
  {512u, 64u, 0xffffffffu, 0},
  {512u, 64u, 0x12345678u, 0},
  {512u, 64u, 0xabcdef01u, 0},
  {512u, 64u, 0x55aa55aau, 0},
  {512u, 64u, 0x0f0f0f0fu, 0},
  {512u, 100u, 0x00000000u, 1},
  {512u, 100u, 0x00000001u, 1},
  {512u, 100u, 0x00000100u, 1},
  {512u, 100u, 0x7fffffffu, 0},
  {512u, 100u, 0x80000000u, 0},
  {512u, 100u, 0xffffffffu, 0},
  {512u, 100u, 0x12345678u, 0},
  {512u, 100u, 0xabcdef01u, 0},
  {512u, 100u, 0x55aa55aau, 0},
  {512u, 100u, 0x0f0f0f0fu, 0},
  {512u, 128u, 0x00000000u, 1},
  {512u, 128u, 0x00000001u, 1},
  {512u, 128u, 0x00000100u, 1},
  {512u, 128u, 0x7fffffffu, 0},
  {512u, 128u, 0x80000000u, 0},
  {512u, 128u, 0xffffffffu, 0},
  {512u, 128u, 0x12345678u, 0},
  {512u, 128u, 0xabcdef01u, 0},
  {512u, 128u, 0x55aa55aau, 0},
  {512u, 128u, 0x0f0f0f0fu, 0},
  {512u, 256u, 0x00000000u, 1},
  {512u, 256u, 0x00000001u, 1},
  {512u, 256u, 0x00000100u, 1},
  {512u, 256u, 0x7fffffffu, 0},
  {512u, 256u, 0x80000000u, 0},
  {512u, 256u, 0xffffffffu, 0},
  {512u, 256u, 0x12345678u, 0},
  {512u, 256u, 0xabcdef01u, 0},
  {512u, 256u, 0x55aa55aau, 0},
  {512u, 256u, 0x0f0f0f0fu, 0},
  {512u, 400u, 0x00000000u, 1},
  {512u, 400u, 0x00000001u, 1},
  {512u, 400u, 0x00000100u, 1},
  {512u, 400u, 0x7fffffffu, 0},
  {512u, 400u, 0x80000000u, 0},
  {512u, 400u, 0xffffffffu, 0},
  {512u, 400u, 0x12345678u, 0},
  {512u, 400u, 0xabcdef01u, 0},
  {512u, 400u, 0x55aa55aau, 0},
  {512u, 400u, 0x0f0f0f0fu, 0},
  {512u, 512u, 0x00000000u, 1},
  {512u, 512u, 0x00000001u, 1},
  {512u, 512u, 0x00000100u, 1},
  {512u, 512u, 0x7fffffffu, 0},
  {512u, 512u, 0x80000000u, 0},
  {512u, 512u, 0xffffffffu, 0},
  {512u, 512u, 0x12345678u, 0},
  {512u, 512u, 0xabcdef01u, 0},
  {512u, 512u, 0x55aa55aau, 0},
  {512u, 512u, 0x0f0f0f0fu, 0},
  {513u, 8u, 0x00000000u, 1},
  {513u, 8u, 0x00000001u, 1},
  {513u, 8u, 0x00000100u, 1},
  {513u, 8u, 0x7fffffffu, 0},
  {513u, 8u, 0x80000000u, 0},
  {513u, 8u, 0xffffffffu, 0},
  {513u, 8u, 0x12345678u, 0},
  {513u, 8u, 0xabcdef01u, 0},
  {513u, 8u, 0x55aa55aau, 0},
  {513u, 8u, 0x0f0f0f0fu, 0},
  {513u, 16u, 0x00000000u, 1},
  {513u, 16u, 0x00000001u, 1},
  {513u, 16u, 0x00000100u, 1},
  {513u, 16u, 0x7fffffffu, 0},
  {513u, 16u, 0x80000000u, 0},
  {513u, 16u, 0xffffffffu, 0},
  {513u, 16u, 0x12345678u, 0},
  {513u, 16u, 0xabcdef01u, 0},
  {513u, 16u, 0x55aa55aau, 0},
  {513u, 16u, 0x0f0f0f0fu, 0},
  {513u, 24u, 0x00000000u, 1},
  {513u, 24u, 0x00000001u, 1},
  {513u, 24u, 0x00000100u, 1},
  {513u, 24u, 0x7fffffffu, 0},
  {513u, 24u, 0x80000000u, 0},
  {513u, 24u, 0xffffffffu, 0},
  {513u, 24u, 0x12345678u, 0},
  {513u, 24u, 0xabcdef01u, 0},
  {513u, 24u, 0x55aa55aau, 0},
  {513u, 24u, 0x0f0f0f0fu, 0},
  {513u, 32u, 0x00000000u, 1},
  {513u, 32u, 0x00000001u, 1},
  {513u, 32u, 0x00000100u, 1},
  {513u, 32u, 0x7fffffffu, 0},
  {513u, 32u, 0x80000000u, 0},
  {513u, 32u, 0xffffffffu, 0},
  {513u, 32u, 0x12345678u, 0},
  {513u, 32u, 0xabcdef01u, 0},
  {513u, 32u, 0x55aa55aau, 0},
  {513u, 32u, 0x0f0f0f0fu, 0},
  {513u, 64u, 0x00000000u, 1},
  {513u, 64u, 0x00000001u, 1},
  {513u, 64u, 0x00000100u, 1},
  {513u, 64u, 0x7fffffffu, 0},
  {513u, 64u, 0x80000000u, 0},
  {513u, 64u, 0xffffffffu, 0},
  {513u, 64u, 0x12345678u, 0},
  {513u, 64u, 0xabcdef01u, 0},
  {513u, 64u, 0x55aa55aau, 0},
  {513u, 64u, 0x0f0f0f0fu, 0},
  {513u, 100u, 0x00000000u, 1},
  {513u, 100u, 0x00000001u, 1},
  {513u, 100u, 0x00000100u, 1},
  {513u, 100u, 0x7fffffffu, 0},
  {513u, 100u, 0x80000000u, 0},
  {513u, 100u, 0xffffffffu, 0},
  {513u, 100u, 0x12345678u, 0},
  {513u, 100u, 0xabcdef01u, 0},
  {513u, 100u, 0x55aa55aau, 0},
  {513u, 100u, 0x0f0f0f0fu, 0},
  {513u, 128u, 0x00000000u, 1},
  {513u, 128u, 0x00000001u, 1},
  {513u, 128u, 0x00000100u, 1},
  {513u, 128u, 0x7fffffffu, 0},
  {513u, 128u, 0x80000000u, 0},
  {513u, 128u, 0xffffffffu, 0},
  {513u, 128u, 0x12345678u, 0},
  {513u, 128u, 0xabcdef01u, 0},
  {513u, 128u, 0x55aa55aau, 0},
  {513u, 128u, 0x0f0f0f0fu, 0},
  {513u, 256u, 0x00000000u, 1},
  {513u, 256u, 0x00000001u, 1},
  {513u, 256u, 0x00000100u, 1},
  {513u, 256u, 0x7fffffffu, 0},
  {513u, 256u, 0x80000000u, 0},
  {513u, 256u, 0xffffffffu, 0},
  {513u, 256u, 0x12345678u, 0},
  {513u, 256u, 0xabcdef01u, 0},
  {513u, 256u, 0x55aa55aau, 0},
  {513u, 256u, 0x0f0f0f0fu, 0},
  {513u, 400u, 0x00000000u, 1},
  {513u, 400u, 0x00000001u, 1},
  {513u, 400u, 0x00000100u, 1},
  {513u, 400u, 0x7fffffffu, 0},
  {513u, 400u, 0x80000000u, 0},
  {513u, 400u, 0xffffffffu, 0},
  {513u, 400u, 0x12345678u, 0},
  {513u, 400u, 0xabcdef01u, 0},
  {513u, 400u, 0x55aa55aau, 0},
  {513u, 400u, 0x0f0f0f0fu, 0},
  {513u, 512u, 0x00000000u, 1},
  {513u, 512u, 0x00000001u, 1},
  {513u, 512u, 0x00000100u, 1},
  {513u, 512u, 0x7fffffffu, 0},
  {513u, 512u, 0x80000000u, 0},
  {513u, 512u, 0xffffffffu, 0},
  {513u, 512u, 0x12345678u, 0},
  {513u, 512u, 0xabcdef01u, 0},
  {513u, 512u, 0x55aa55aau, 0},
  {513u, 512u, 0x0f0f0f0fu, 0},
  {600u, 8u, 0x00000000u, 1},
  {600u, 8u, 0x00000001u, 1},
  {600u, 8u, 0x00000100u, 1},
  {600u, 8u, 0x7fffffffu, 0},
  {600u, 8u, 0x80000000u, 0},
  {600u, 8u, 0xffffffffu, 0},
  {600u, 8u, 0x12345678u, 0},
  {600u, 8u, 0xabcdef01u, 0},
  {600u, 8u, 0x55aa55aau, 0},
  {600u, 8u, 0x0f0f0f0fu, 0},
  {600u, 16u, 0x00000000u, 1},
  {600u, 16u, 0x00000001u, 1},
  {600u, 16u, 0x00000100u, 1},
  {600u, 16u, 0x7fffffffu, 0},
  {600u, 16u, 0x80000000u, 0},
  {600u, 16u, 0xffffffffu, 0},
  {600u, 16u, 0x12345678u, 0},
  {600u, 16u, 0xabcdef01u, 0},
  {600u, 16u, 0x55aa55aau, 0},
  {600u, 16u, 0x0f0f0f0fu, 0},
  {600u, 24u, 0x00000000u, 1},
  {600u, 24u, 0x00000001u, 1},
  {600u, 24u, 0x00000100u, 1},
  {600u, 24u, 0x7fffffffu, 0},
  {600u, 24u, 0x80000000u, 0},
  {600u, 24u, 0xffffffffu, 0},
  {600u, 24u, 0x12345678u, 0},
  {600u, 24u, 0xabcdef01u, 0},
  {600u, 24u, 0x55aa55aau, 0},
  {600u, 24u, 0x0f0f0f0fu, 0},
  {600u, 32u, 0x00000000u, 1},
  {600u, 32u, 0x00000001u, 1},
  {600u, 32u, 0x00000100u, 1},
  {600u, 32u, 0x7fffffffu, 0},
  {600u, 32u, 0x80000000u, 0},
  {600u, 32u, 0xffffffffu, 0},
  {600u, 32u, 0x12345678u, 0},
  {600u, 32u, 0xabcdef01u, 0},
  {600u, 32u, 0x55aa55aau, 0},
  {600u, 32u, 0x0f0f0f0fu, 0},
  {600u, 64u, 0x00000000u, 1},
  {600u, 64u, 0x00000001u, 1},
  {600u, 64u, 0x00000100u, 1},
  {600u, 64u, 0x7fffffffu, 0},
  {600u, 64u, 0x80000000u, 0},
  {600u, 64u, 0xffffffffu, 0},
  {600u, 64u, 0x12345678u, 0},
  {600u, 64u, 0xabcdef01u, 0},
  {600u, 64u, 0x55aa55aau, 0},
  {600u, 64u, 0x0f0f0f0fu, 0},
  {600u, 100u, 0x00000000u, 1},
  {600u, 100u, 0x00000001u, 1},
  {600u, 100u, 0x00000100u, 1},
  {600u, 100u, 0x7fffffffu, 0},
  {600u, 100u, 0x80000000u, 0},
  {600u, 100u, 0xffffffffu, 0},
  {600u, 100u, 0x12345678u, 0},
  {600u, 100u, 0xabcdef01u, 0},
  {600u, 100u, 0x55aa55aau, 0},
  {600u, 100u, 0x0f0f0f0fu, 0},
  {600u, 128u, 0x00000000u, 1},
  {600u, 128u, 0x00000001u, 1},
  {600u, 128u, 0x00000100u, 1},
  {600u, 128u, 0x7fffffffu, 0},
  {600u, 128u, 0x80000000u, 0},
  {600u, 128u, 0xffffffffu, 0},
  {600u, 128u, 0x12345678u, 0},
  {600u, 128u, 0xabcdef01u, 0},
  {600u, 128u, 0x55aa55aau, 0},
  {600u, 128u, 0x0f0f0f0fu, 0},
  {600u, 256u, 0x00000000u, 1},
  {600u, 256u, 0x00000001u, 1},
  {600u, 256u, 0x00000100u, 1},
  {600u, 256u, 0x7fffffffu, 0},
  {600u, 256u, 0x80000000u, 0},
  {600u, 256u, 0xffffffffu, 0},
  {600u, 256u, 0x12345678u, 0},
  {600u, 256u, 0xabcdef01u, 0},
  {600u, 256u, 0x55aa55aau, 0},
  {600u, 256u, 0x0f0f0f0fu, 0},
  {600u, 400u, 0x00000000u, 1},
  {600u, 400u, 0x00000001u, 1},
  {600u, 400u, 0x00000100u, 1},
  {600u, 400u, 0x7fffffffu, 0},
  {600u, 400u, 0x80000000u, 0},
  {600u, 400u, 0xffffffffu, 0},
  {600u, 400u, 0x12345678u, 0},
  {600u, 400u, 0xabcdef01u, 0},
  {600u, 400u, 0x55aa55aau, 0},
  {600u, 400u, 0x0f0f0f0fu, 0},
  {600u, 512u, 0x00000000u, 1},
  {600u, 512u, 0x00000001u, 1},
  {600u, 512u, 0x00000100u, 1},
  {600u, 512u, 0x7fffffffu, 0},
  {600u, 512u, 0x80000000u, 0},
  {600u, 512u, 0xffffffffu, 0},
  {600u, 512u, 0x12345678u, 0},
  {600u, 512u, 0xabcdef01u, 0},
  {600u, 512u, 0x55aa55aau, 0},
  {600u, 512u, 0x0f0f0f0fu, 0},
  {1024u, 8u, 0x00000000u, 1},
  {1024u, 8u, 0x00000001u, 1},
  {1024u, 8u, 0x00000100u, 1},
  {1024u, 8u, 0x7fffffffu, 0},
  {1024u, 8u, 0x80000000u, 0},
  {1024u, 8u, 0xffffffffu, 0},
  {1024u, 8u, 0x12345678u, 0},
  {1024u, 8u, 0xabcdef01u, 0},
  {1024u, 8u, 0x55aa55aau, 0},
  {1024u, 8u, 0x0f0f0f0fu, 0},
  {1024u, 16u, 0x00000000u, 1},
  {1024u, 16u, 0x00000001u, 1},
  {1024u, 16u, 0x00000100u, 1},
  {1024u, 16u, 0x7fffffffu, 0},
  {1024u, 16u, 0x80000000u, 0},
  {1024u, 16u, 0xffffffffu, 0},
  {1024u, 16u, 0x12345678u, 0},
  {1024u, 16u, 0xabcdef01u, 0},
  {1024u, 16u, 0x55aa55aau, 0},
  {1024u, 16u, 0x0f0f0f0fu, 0},
  {1024u, 24u, 0x00000000u, 1},
  {1024u, 24u, 0x00000001u, 1},
  {1024u, 24u, 0x00000100u, 1},
  {1024u, 24u, 0x7fffffffu, 0},
  {1024u, 24u, 0x80000000u, 0},
  {1024u, 24u, 0xffffffffu, 0},
  {1024u, 24u, 0x12345678u, 0},
  {1024u, 24u, 0xabcdef01u, 0},
  {1024u, 24u, 0x55aa55aau, 0},
  {1024u, 24u, 0x0f0f0f0fu, 0},
  {1024u, 32u, 0x00000000u, 1},
  {1024u, 32u, 0x00000001u, 1},
  {1024u, 32u, 0x00000100u, 1},
  {1024u, 32u, 0x7fffffffu, 0},
  {1024u, 32u, 0x80000000u, 0},
  {1024u, 32u, 0xffffffffu, 0},
  {1024u, 32u, 0x12345678u, 0},
  {1024u, 32u, 0xabcdef01u, 0},
  {1024u, 32u, 0x55aa55aau, 0},
  {1024u, 32u, 0x0f0f0f0fu, 0},
  {1024u, 64u, 0x00000000u, 1},
  {1024u, 64u, 0x00000001u, 1},
  {1024u, 64u, 0x00000100u, 1},
  {1024u, 64u, 0x7fffffffu, 0},
  {1024u, 64u, 0x80000000u, 0},
  {1024u, 64u, 0xffffffffu, 0},
  {1024u, 64u, 0x12345678u, 0},
  {1024u, 64u, 0xabcdef01u, 0},
  {1024u, 64u, 0x55aa55aau, 0},
  {1024u, 64u, 0x0f0f0f0fu, 0},
  {1024u, 100u, 0x00000000u, 1},
  {1024u, 100u, 0x00000001u, 1},
  {1024u, 100u, 0x00000100u, 1},
  {1024u, 100u, 0x7fffffffu, 0},
  {1024u, 100u, 0x80000000u, 0},
  {1024u, 100u, 0xffffffffu, 0},
  {1024u, 100u, 0x12345678u, 0},
  {1024u, 100u, 0xabcdef01u, 0},
  {1024u, 100u, 0x55aa55aau, 0},
  {1024u, 100u, 0x0f0f0f0fu, 0},
  {1024u, 128u, 0x00000000u, 1},
  {1024u, 128u, 0x00000001u, 1},
  {1024u, 128u, 0x00000100u, 1},
  {1024u, 128u, 0x7fffffffu, 0},
  {1024u, 128u, 0x80000000u, 0},
  {1024u, 128u, 0xffffffffu, 0},
  {1024u, 128u, 0x12345678u, 0},
  {1024u, 128u, 0xabcdef01u, 0},
  {1024u, 128u, 0x55aa55aau, 0},
  {1024u, 128u, 0x0f0f0f0fu, 0},
  {1024u, 256u, 0x00000000u, 1},
  {1024u, 256u, 0x00000001u, 1},
  {1024u, 256u, 0x00000100u, 1},
  {1024u, 256u, 0x7fffffffu, 0},
  {1024u, 256u, 0x80000000u, 0},
  {1024u, 256u, 0xffffffffu, 0},
  {1024u, 256u, 0x12345678u, 0},
  {1024u, 256u, 0xabcdef01u, 0},
  {1024u, 256u, 0x55aa55aau, 0},
  {1024u, 256u, 0x0f0f0f0fu, 0},
  {1024u, 400u, 0x00000000u, 1},
  {1024u, 400u, 0x00000001u, 1},
  {1024u, 400u, 0x00000100u, 1},
  {1024u, 400u, 0x7fffffffu, 0},
  {1024u, 400u, 0x80000000u, 0},
  {1024u, 400u, 0xffffffffu, 0},
  {1024u, 400u, 0x12345678u, 0},
  {1024u, 400u, 0xabcdef01u, 0},
  {1024u, 400u, 0x55aa55aau, 0},
  {1024u, 400u, 0x0f0f0f0fu, 0},
  {1024u, 512u, 0x00000000u, 1},
  {1024u, 512u, 0x00000001u, 1},
  {1024u, 512u, 0x00000100u, 1},
  {1024u, 512u, 0x7fffffffu, 0},
  {1024u, 512u, 0x80000000u, 0},
  {1024u, 512u, 0xffffffffu, 0},
  {1024u, 512u, 0x12345678u, 0},
  {1024u, 512u, 0xabcdef01u, 0},
  {1024u, 512u, 0x55aa55aau, 0},
  {1024u, 512u, 0x0f0f0f0fu, 0},
  {2048u, 8u, 0x00000000u, 1},
  {2048u, 8u, 0x00000001u, 1},
  {2048u, 8u, 0x00000100u, 1},
  {2048u, 8u, 0x7fffffffu, 0},
  {2048u, 8u, 0x80000000u, 0},
  {2048u, 8u, 0xffffffffu, 0},
  {2048u, 8u, 0x12345678u, 0},
  {2048u, 8u, 0xabcdef01u, 0},
  {2048u, 8u, 0x55aa55aau, 0},
  {2048u, 8u, 0x0f0f0f0fu, 0},
  {2048u, 16u, 0x00000000u, 1},
  {2048u, 16u, 0x00000001u, 1},
  {2048u, 16u, 0x00000100u, 1},
  {2048u, 16u, 0x7fffffffu, 0},
  {2048u, 16u, 0x80000000u, 0},
  {2048u, 16u, 0xffffffffu, 0},
  {2048u, 16u, 0x12345678u, 0},
  {2048u, 16u, 0xabcdef01u, 0},
  {2048u, 16u, 0x55aa55aau, 0},
  {2048u, 16u, 0x0f0f0f0fu, 0},
  {2048u, 24u, 0x00000000u, 1},
  {2048u, 24u, 0x00000001u, 1},
  {2048u, 24u, 0x00000100u, 1},
  {2048u, 24u, 0x7fffffffu, 0},
  {2048u, 24u, 0x80000000u, 0},
  {2048u, 24u, 0xffffffffu, 0},
  {2048u, 24u, 0x12345678u, 0},
  {2048u, 24u, 0xabcdef01u, 0},
  {2048u, 24u, 0x55aa55aau, 0},
  {2048u, 24u, 0x0f0f0f0fu, 0},
  {2048u, 32u, 0x00000000u, 1},
  {2048u, 32u, 0x00000001u, 1},
  {2048u, 32u, 0x00000100u, 1},
  {2048u, 32u, 0x7fffffffu, 0},
  {2048u, 32u, 0x80000000u, 0},
  {2048u, 32u, 0xffffffffu, 0},
  {2048u, 32u, 0x12345678u, 0},
  {2048u, 32u, 0xabcdef01u, 0},
  {2048u, 32u, 0x55aa55aau, 0},
  {2048u, 32u, 0x0f0f0f0fu, 0},
  {2048u, 64u, 0x00000000u, 1},
  {2048u, 64u, 0x00000001u, 1},
  {2048u, 64u, 0x00000100u, 1},
  {2048u, 64u, 0x7fffffffu, 0},
  {2048u, 64u, 0x80000000u, 0},
  {2048u, 64u, 0xffffffffu, 0},
  {2048u, 64u, 0x12345678u, 0},
  {2048u, 64u, 0xabcdef01u, 0},
  {2048u, 64u, 0x55aa55aau, 0},
  {2048u, 64u, 0x0f0f0f0fu, 0},
  {2048u, 100u, 0x00000000u, 1},
  {2048u, 100u, 0x00000001u, 1},
  {2048u, 100u, 0x00000100u, 1},
  {2048u, 100u, 0x7fffffffu, 0},
  {2048u, 100u, 0x80000000u, 0},
  {2048u, 100u, 0xffffffffu, 0},
  {2048u, 100u, 0x12345678u, 0},
  {2048u, 100u, 0xabcdef01u, 0},
  {2048u, 100u, 0x55aa55aau, 0},
  {2048u, 100u, 0x0f0f0f0fu, 0},
  {2048u, 128u, 0x00000000u, 1},
  {2048u, 128u, 0x00000001u, 1},
  {2048u, 128u, 0x00000100u, 1},
  {2048u, 128u, 0x7fffffffu, 0},
  {2048u, 128u, 0x80000000u, 0},
  {2048u, 128u, 0xffffffffu, 0},
  {2048u, 128u, 0x12345678u, 0},
  {2048u, 128u, 0xabcdef01u, 0},
  {2048u, 128u, 0x55aa55aau, 0},
  {2048u, 128u, 0x0f0f0f0fu, 0},
  {2048u, 256u, 0x00000000u, 1},
  {2048u, 256u, 0x00000001u, 1},
  {2048u, 256u, 0x00000100u, 1},
  {2048u, 256u, 0x7fffffffu, 0},
  {2048u, 256u, 0x80000000u, 0},
  {2048u, 256u, 0xffffffffu, 0},
  {2048u, 256u, 0x12345678u, 0},
  {2048u, 256u, 0xabcdef01u, 0},
  {2048u, 256u, 0x55aa55aau, 0},
  {2048u, 256u, 0x0f0f0f0fu, 0},
  {2048u, 400u, 0x00000000u, 1},
  {2048u, 400u, 0x00000001u, 1},
  {2048u, 400u, 0x00000100u, 1},
  {2048u, 400u, 0x7fffffffu, 0},
  {2048u, 400u, 0x80000000u, 0},
  {2048u, 400u, 0xffffffffu, 0},
  {2048u, 400u, 0x12345678u, 0},
  {2048u, 400u, 0xabcdef01u, 0},
  {2048u, 400u, 0x55aa55aau, 0},
  {2048u, 400u, 0x0f0f0f0fu, 0},
  {2048u, 512u, 0x00000000u, 1},
  {2048u, 512u, 0x00000001u, 1},
  {2048u, 512u, 0x00000100u, 1},
  {2048u, 512u, 0x7fffffffu, 0},
  {2048u, 512u, 0x80000000u, 0},
  {2048u, 512u, 0xffffffffu, 0},
  {2048u, 512u, 0x12345678u, 0},
  {2048u, 512u, 0xabcdef01u, 0},
  {2048u, 512u, 0x55aa55aau, 0},
  {2048u, 512u, 0x0f0f0f0fu, 0},
  {4096u, 8u, 0x00000000u, 1},
  {4096u, 8u, 0x00000001u, 1},
  {4096u, 8u, 0x00000100u, 1},
  {4096u, 8u, 0x7fffffffu, 0},
  {4096u, 8u, 0x80000000u, 0},
  {4096u, 8u, 0xffffffffu, 0},
  {4096u, 8u, 0x12345678u, 0},
  {4096u, 8u, 0xabcdef01u, 0},
  {4096u, 8u, 0x55aa55aau, 0},
  {4096u, 8u, 0x0f0f0f0fu, 0},
  {4096u, 16u, 0x00000000u, 1},
  {4096u, 16u, 0x00000001u, 1},
  {4096u, 16u, 0x00000100u, 1},
  {4096u, 16u, 0x7fffffffu, 0},
  {4096u, 16u, 0x80000000u, 0},
  {4096u, 16u, 0xffffffffu, 0},
  {4096u, 16u, 0x12345678u, 0},
  {4096u, 16u, 0xabcdef01u, 0},
  {4096u, 16u, 0x55aa55aau, 0},
  {4096u, 16u, 0x0f0f0f0fu, 0},
  {4096u, 24u, 0x00000000u, 1},
  {4096u, 24u, 0x00000001u, 1},
  {4096u, 24u, 0x00000100u, 1},
  {4096u, 24u, 0x7fffffffu, 0},
  {4096u, 24u, 0x80000000u, 0},
  {4096u, 24u, 0xffffffffu, 0},
  {4096u, 24u, 0x12345678u, 0},
  {4096u, 24u, 0xabcdef01u, 0},
  {4096u, 24u, 0x55aa55aau, 0},
  {4096u, 24u, 0x0f0f0f0fu, 0},
  {4096u, 32u, 0x00000000u, 1},
  {4096u, 32u, 0x00000001u, 1},
  {4096u, 32u, 0x00000100u, 1},
  {4096u, 32u, 0x7fffffffu, 0},
  {4096u, 32u, 0x80000000u, 0},
  {4096u, 32u, 0xffffffffu, 0},
  {4096u, 32u, 0x12345678u, 0},
  {4096u, 32u, 0xabcdef01u, 0},
  {4096u, 32u, 0x55aa55aau, 0},
  {4096u, 32u, 0x0f0f0f0fu, 0},
  {4096u, 64u, 0x00000000u, 1},
  {4096u, 64u, 0x00000001u, 1},
  {4096u, 64u, 0x00000100u, 1},
  {4096u, 64u, 0x7fffffffu, 0},
  {4096u, 64u, 0x80000000u, 0},
  {4096u, 64u, 0xffffffffu, 0},
  {4096u, 64u, 0x12345678u, 0},
  {4096u, 64u, 0xabcdef01u, 0},
  {4096u, 64u, 0x55aa55aau, 0},
  {4096u, 64u, 0x0f0f0f0fu, 1},
  {4096u, 100u, 0x00000000u, 1},
  {4096u, 100u, 0x00000001u, 1},
  {4096u, 100u, 0x00000100u, 1},
  {4096u, 100u, 0x7fffffffu, 0},
  {4096u, 100u, 0x80000000u, 0},
  {4096u, 100u, 0xffffffffu, 0},
  {4096u, 100u, 0x12345678u, 1},
  {4096u, 100u, 0xabcdef01u, 0},
  {4096u, 100u, 0x55aa55aau, 0},
  {4096u, 100u, 0x0f0f0f0fu, 1},
  {4096u, 128u, 0x00000000u, 1},
  {4096u, 128u, 0x00000001u, 1},
  {4096u, 128u, 0x00000100u, 1},
  {4096u, 128u, 0x7fffffffu, 0},
  {4096u, 128u, 0x80000000u, 0},
  {4096u, 128u, 0xffffffffu, 0},
  {4096u, 128u, 0x12345678u, 1},
  {4096u, 128u, 0xabcdef01u, 0},
  {4096u, 128u, 0x55aa55aau, 0},
  {4096u, 128u, 0x0f0f0f0fu, 1},
  {4096u, 256u, 0x00000000u, 1},
  {4096u, 256u, 0x00000001u, 1},
  {4096u, 256u, 0x00000100u, 1},
  {4096u, 256u, 0x7fffffffu, 0},
  {4096u, 256u, 0x80000000u, 0},
  {4096u, 256u, 0xffffffffu, 0},
  {4096u, 256u, 0x12345678u, 1},
  {4096u, 256u, 0xabcdef01u, 0},
  {4096u, 256u, 0x55aa55aau, 0},
  {4096u, 256u, 0x0f0f0f0fu, 1},
  {4096u, 400u, 0x00000000u, 1},
  {4096u, 400u, 0x00000001u, 1},
  {4096u, 400u, 0x00000100u, 1},
  {4096u, 400u, 0x7fffffffu, 0},
  {4096u, 400u, 0x80000000u, 0},
  {4096u, 400u, 0xffffffffu, 0},
  {4096u, 400u, 0x12345678u, 1},
  {4096u, 400u, 0xabcdef01u, 0},
  {4096u, 400u, 0x55aa55aau, 0},
  {4096u, 400u, 0x0f0f0f0fu, 1},
  {4096u, 512u, 0x00000000u, 1},
  {4096u, 512u, 0x00000001u, 1},
  {4096u, 512u, 0x00000100u, 1},
  {4096u, 512u, 0x7fffffffu, 0},
  {4096u, 512u, 0x80000000u, 0},
  {4096u, 512u, 0xffffffffu, 0},
  {4096u, 512u, 0x12345678u, 1},
  {4096u, 512u, 0xabcdef01u, 0},
  {4096u, 512u, 0x55aa55aau, 1},
  {4096u, 512u, 0x0f0f0f0fu, 1},
  {8192u, 8u, 0x00000000u, 1},
  {8192u, 8u, 0x00000001u, 1},
  {8192u, 8u, 0x00000100u, 1},
  {8192u, 8u, 0x7fffffffu, 0},
  {8192u, 8u, 0x80000000u, 0},
  {8192u, 8u, 0xffffffffu, 0},
  {8192u, 8u, 0x12345678u, 0},
  {8192u, 8u, 0xabcdef01u, 0},
  {8192u, 8u, 0x55aa55aau, 0},
  {8192u, 8u, 0x0f0f0f0fu, 1},
  {8192u, 16u, 0x00000000u, 1},
  {8192u, 16u, 0x00000001u, 1},
  {8192u, 16u, 0x00000100u, 1},
  {8192u, 16u, 0x7fffffffu, 0},
  {8192u, 16u, 0x80000000u, 0},
  {8192u, 16u, 0xffffffffu, 0},
  {8192u, 16u, 0x12345678u, 1},
  {8192u, 16u, 0xabcdef01u, 0},
  {8192u, 16u, 0x55aa55aau, 0},
  {8192u, 16u, 0x0f0f0f0fu, 1},
  {8192u, 24u, 0x00000000u, 1},
  {8192u, 24u, 0x00000001u, 1},
  {8192u, 24u, 0x00000100u, 1},
  {8192u, 24u, 0x7fffffffu, 0},
  {8192u, 24u, 0x80000000u, 0},
  {8192u, 24u, 0xffffffffu, 0},
  {8192u, 24u, 0x12345678u, 1},
  {8192u, 24u, 0xabcdef01u, 0},
  {8192u, 24u, 0x55aa55aau, 0},
  {8192u, 24u, 0x0f0f0f0fu, 1},
  {8192u, 32u, 0x00000000u, 1},
  {8192u, 32u, 0x00000001u, 1},
  {8192u, 32u, 0x00000100u, 1},
  {8192u, 32u, 0x7fffffffu, 0},
  {8192u, 32u, 0x80000000u, 0},
  {8192u, 32u, 0xffffffffu, 0},
  {8192u, 32u, 0x12345678u, 1},
  {8192u, 32u, 0xabcdef01u, 0},
  {8192u, 32u, 0x55aa55aau, 0},
  {8192u, 32u, 0x0f0f0f0fu, 1},
  {8192u, 64u, 0x00000000u, 1},
  {8192u, 64u, 0x00000001u, 1},
  {8192u, 64u, 0x00000100u, 1},
  {8192u, 64u, 0x7fffffffu, 0},
  {8192u, 64u, 0x80000000u, 0},
  {8192u, 64u, 0xffffffffu, 0},
  {8192u, 64u, 0x12345678u, 1},
  {8192u, 64u, 0xabcdef01u, 0},
  {8192u, 64u, 0x55aa55aau, 1},
  {8192u, 64u, 0x0f0f0f0fu, 1},
  {8192u, 100u, 0x00000000u, 1},
  {8192u, 100u, 0x00000001u, 1},
  {8192u, 100u, 0x00000100u, 1},
  {8192u, 100u, 0x7fffffffu, 1},
  {8192u, 100u, 0x80000000u, 1},
  {8192u, 100u, 0xffffffffu, 0},
  {8192u, 100u, 0x12345678u, 1},
  {8192u, 100u, 0xabcdef01u, 0},
  {8192u, 100u, 0x55aa55aau, 1},
  {8192u, 100u, 0x0f0f0f0fu, 1},
  {8192u, 128u, 0x00000000u, 1},
  {8192u, 128u, 0x00000001u, 1},
  {8192u, 128u, 0x00000100u, 1},
  {8192u, 128u, 0x7fffffffu, 1},
  {8192u, 128u, 0x80000000u, 1},
  {8192u, 128u, 0xffffffffu, 0},
  {8192u, 128u, 0x12345678u, 1},
  {8192u, 128u, 0xabcdef01u, 0},
  {8192u, 128u, 0x55aa55aau, 1},
  {8192u, 128u, 0x0f0f0f0fu, 1},
  {8192u, 256u, 0x00000000u, 1},
  {8192u, 256u, 0x00000001u, 1},
  {8192u, 256u, 0x00000100u, 1},
  {8192u, 256u, 0x7fffffffu, 1},
  {8192u, 256u, 0x80000000u, 1},
  {8192u, 256u, 0xffffffffu, 0},
  {8192u, 256u, 0x12345678u, 1},
  {8192u, 256u, 0xabcdef01u, 1},
  {8192u, 256u, 0x55aa55aau, 1},
  {8192u, 256u, 0x0f0f0f0fu, 1},
  {8192u, 400u, 0x00000000u, 1},
  {8192u, 400u, 0x00000001u, 1},
  {8192u, 400u, 0x00000100u, 1},
  {8192u, 400u, 0x7fffffffu, 1},
  {8192u, 400u, 0x80000000u, 1},
  {8192u, 400u, 0xffffffffu, 0},
  {8192u, 400u, 0x12345678u, 1},
  {8192u, 400u, 0xabcdef01u, 1},
  {8192u, 400u, 0x55aa55aau, 1},
  {8192u, 400u, 0x0f0f0f0fu, 1},
  {8192u, 512u, 0x00000000u, 1},
  {8192u, 512u, 0x00000001u, 1},
  {8192u, 512u, 0x00000100u, 1},
  {8192u, 512u, 0x7fffffffu, 1},
  {8192u, 512u, 0x80000000u, 1},
  {8192u, 512u, 0xffffffffu, 0},
  {8192u, 512u, 0x12345678u, 1},
  {8192u, 512u, 0xabcdef01u, 1},
  {8192u, 512u, 0x55aa55aau, 1},
  {8192u, 512u, 0x0f0f0f0fu, 1},
  {12000u, 8u, 0x00000000u, 1},
  {12000u, 8u, 0x00000001u, 1},
  {12000u, 8u, 0x00000100u, 1},
  {12000u, 8u, 0x7fffffffu, 1},
  {12000u, 8u, 0x80000000u, 1},
  {12000u, 8u, 0xffffffffu, 1},
  {12000u, 8u, 0x12345678u, 1},
  {12000u, 8u, 0xabcdef01u, 1},
  {12000u, 8u, 0x55aa55aau, 1},
  {12000u, 8u, 0x0f0f0f0fu, 1},
  {12000u, 16u, 0x00000000u, 1},
  {12000u, 16u, 0x00000001u, 1},
  {12000u, 16u, 0x00000100u, 1},
  {12000u, 16u, 0x7fffffffu, 1},
  {12000u, 16u, 0x80000000u, 1},
  {12000u, 16u, 0xffffffffu, 1},
  {12000u, 16u, 0x12345678u, 1},
  {12000u, 16u, 0xabcdef01u, 1},
  {12000u, 16u, 0x55aa55aau, 1},
  {12000u, 16u, 0x0f0f0f0fu, 1},
  {12000u, 24u, 0x00000000u, 1},
  {12000u, 24u, 0x00000001u, 1},
  {12000u, 24u, 0x00000100u, 1},
  {12000u, 24u, 0x7fffffffu, 1},
  {12000u, 24u, 0x80000000u, 1},
  {12000u, 24u, 0xffffffffu, 1},
  {12000u, 24u, 0x12345678u, 1},
  {12000u, 24u, 0xabcdef01u, 1},
  {12000u, 24u, 0x55aa55aau, 1},
  {12000u, 24u, 0x0f0f0f0fu, 1},
  {12000u, 32u, 0x00000000u, 1},
  {12000u, 32u, 0x00000001u, 1},
  {12000u, 32u, 0x00000100u, 1},
  {12000u, 32u, 0x7fffffffu, 1},
  {12000u, 32u, 0x80000000u, 1},
  {12000u, 32u, 0xffffffffu, 1},
  {12000u, 32u, 0x12345678u, 1},
  {12000u, 32u, 0xabcdef01u, 1},
  {12000u, 32u, 0x55aa55aau, 1},
  {12000u, 32u, 0x0f0f0f0fu, 1},
  {12000u, 64u, 0x00000000u, 1},
  {12000u, 64u, 0x00000001u, 1},
  {12000u, 64u, 0x00000100u, 1},
  {12000u, 64u, 0x7fffffffu, 1},
  {12000u, 64u, 0x80000000u, 1},
  {12000u, 64u, 0xffffffffu, 1},
  {12000u, 64u, 0x12345678u, 1},
  {12000u, 64u, 0xabcdef01u, 1},
  {12000u, 64u, 0x55aa55aau, 1},
  {12000u, 64u, 0x0f0f0f0fu, 1},
  {12000u, 100u, 0x00000000u, 1},
  {12000u, 100u, 0x00000001u, 1},
  {12000u, 100u, 0x00000100u, 1},
  {12000u, 100u, 0x7fffffffu, 1},
  {12000u, 100u, 0x80000000u, 1},
  {12000u, 100u, 0xffffffffu, 1},
  {12000u, 100u, 0x12345678u, 1},
  {12000u, 100u, 0xabcdef01u, 1},
  {12000u, 100u, 0x55aa55aau, 1},
  {12000u, 100u, 0x0f0f0f0fu, 1},
  {12000u, 128u, 0x00000000u, 1},
  {12000u, 128u, 0x00000001u, 1},
  {12000u, 128u, 0x00000100u, 1},
  {12000u, 128u, 0x7fffffffu, 1},
  {12000u, 128u, 0x80000000u, 1},
  {12000u, 128u, 0xffffffffu, 1},
  {12000u, 128u, 0x12345678u, 1},
  {12000u, 128u, 0xabcdef01u, 1},
  {12000u, 128u, 0x55aa55aau, 1},
  {12000u, 128u, 0x0f0f0f0fu, 1},
  {12000u, 256u, 0x00000000u, 1},
  {12000u, 256u, 0x00000001u, 1},
  {12000u, 256u, 0x00000100u, 1},
  {12000u, 256u, 0x7fffffffu, 1},
  {12000u, 256u, 0x80000000u, 1},
  {12000u, 256u, 0xffffffffu, 1},
  {12000u, 256u, 0x12345678u, 1},
  {12000u, 256u, 0xabcdef01u, 1},
  {12000u, 256u, 0x55aa55aau, 1},
  {12000u, 256u, 0x0f0f0f0fu, 1},
  {12000u, 400u, 0x00000000u, 1},
  {12000u, 400u, 0x00000001u, 1},
  {12000u, 400u, 0x00000100u, 1},
  {12000u, 400u, 0x7fffffffu, 1},
  {12000u, 400u, 0x80000000u, 1},
  {12000u, 400u, 0xffffffffu, 1},
  {12000u, 400u, 0x12345678u, 1},
  {12000u, 400u, 0xabcdef01u, 1},
  {12000u, 400u, 0x55aa55aau, 1},
  {12000u, 400u, 0x0f0f0f0fu, 1},
  {12000u, 512u, 0x00000000u, 1},
  {12000u, 512u, 0x00000001u, 1},
  {12000u, 512u, 0x00000100u, 1},
  {12000u, 512u, 0x7fffffffu, 1},
  {12000u, 512u, 0x80000000u, 1},
  {12000u, 512u, 0xffffffffu, 1},
  {12000u, 512u, 0x12345678u, 1},
  {12000u, 512u, 0xabcdef01u, 1},
  {12000u, 512u, 0x55aa55aau, 1},
  {12000u, 512u, 0x0f0f0f0fu, 1},
  {16383u, 8u, 0x00000000u, 1},
  {16383u, 8u, 0x00000001u, 1},
  {16383u, 8u, 0x00000100u, 1},
  {16383u, 8u, 0x7fffffffu, 1},
  {16383u, 8u, 0x80000000u, 1},
  {16383u, 8u, 0xffffffffu, 1},
  {16383u, 8u, 0x12345678u, 1},
  {16383u, 8u, 0xabcdef01u, 1},
  {16383u, 8u, 0x55aa55aau, 1},
  {16383u, 8u, 0x0f0f0f0fu, 1},
  {16383u, 16u, 0x00000000u, 1},
  {16383u, 16u, 0x00000001u, 1},
  {16383u, 16u, 0x00000100u, 1},
  {16383u, 16u, 0x7fffffffu, 1},
  {16383u, 16u, 0x80000000u, 1},
  {16383u, 16u, 0xffffffffu, 1},
  {16383u, 16u, 0x12345678u, 1},
  {16383u, 16u, 0xabcdef01u, 1},
  {16383u, 16u, 0x55aa55aau, 1},
  {16383u, 16u, 0x0f0f0f0fu, 1},
  {16383u, 24u, 0x00000000u, 1},
  {16383u, 24u, 0x00000001u, 1},
  {16383u, 24u, 0x00000100u, 1},
  {16383u, 24u, 0x7fffffffu, 1},
  {16383u, 24u, 0x80000000u, 1},
  {16383u, 24u, 0xffffffffu, 1},
  {16383u, 24u, 0x12345678u, 1},
  {16383u, 24u, 0xabcdef01u, 1},
  {16383u, 24u, 0x55aa55aau, 1},
  {16383u, 24u, 0x0f0f0f0fu, 1},
  {16383u, 32u, 0x00000000u, 1},
  {16383u, 32u, 0x00000001u, 1},
  {16383u, 32u, 0x00000100u, 1},
  {16383u, 32u, 0x7fffffffu, 1},
  {16383u, 32u, 0x80000000u, 1},
  {16383u, 32u, 0xffffffffu, 1},
  {16383u, 32u, 0x12345678u, 1},
  {16383u, 32u, 0xabcdef01u, 1},
  {16383u, 32u, 0x55aa55aau, 1},
  {16383u, 32u, 0x0f0f0f0fu, 1},
  {16383u, 64u, 0x00000000u, 1},
  {16383u, 64u, 0x00000001u, 1},
  {16383u, 64u, 0x00000100u, 1},
  {16383u, 64u, 0x7fffffffu, 1},
  {16383u, 64u, 0x80000000u, 1},
  {16383u, 64u, 0xffffffffu, 1},
  {16383u, 64u, 0x12345678u, 1},
  {16383u, 64u, 0xabcdef01u, 1},
  {16383u, 64u, 0x55aa55aau, 1},
  {16383u, 64u, 0x0f0f0f0fu, 1},
  {16383u, 100u, 0x00000000u, 1},
  {16383u, 100u, 0x00000001u, 1},
  {16383u, 100u, 0x00000100u, 1},
  {16383u, 100u, 0x7fffffffu, 1},
  {16383u, 100u, 0x80000000u, 1},
  {16383u, 100u, 0xffffffffu, 1},
  {16383u, 100u, 0x12345678u, 1},
  {16383u, 100u, 0xabcdef01u, 1},
  {16383u, 100u, 0x55aa55aau, 1},
  {16383u, 100u, 0x0f0f0f0fu, 1},
  {16383u, 128u, 0x00000000u, 1},
  {16383u, 128u, 0x00000001u, 1},
  {16383u, 128u, 0x00000100u, 1},
  {16383u, 128u, 0x7fffffffu, 1},
  {16383u, 128u, 0x80000000u, 1},
  {16383u, 128u, 0xffffffffu, 1},
  {16383u, 128u, 0x12345678u, 1},
  {16383u, 128u, 0xabcdef01u, 1},
  {16383u, 128u, 0x55aa55aau, 1},
  {16383u, 128u, 0x0f0f0f0fu, 1},
  {16383u, 256u, 0x00000000u, 1},
  {16383u, 256u, 0x00000001u, 1},
  {16383u, 256u, 0x00000100u, 1},
  {16383u, 256u, 0x7fffffffu, 1},
  {16383u, 256u, 0x80000000u, 1},
  {16383u, 256u, 0xffffffffu, 1},
  {16383u, 256u, 0x12345678u, 1},
  {16383u, 256u, 0xabcdef01u, 1},
  {16383u, 256u, 0x55aa55aau, 1},
  {16383u, 256u, 0x0f0f0f0fu, 1},
  {16383u, 400u, 0x00000000u, 1},
  {16383u, 400u, 0x00000001u, 1},
  {16383u, 400u, 0x00000100u, 1},
  {16383u, 400u, 0x7fffffffu, 1},
  {16383u, 400u, 0x80000000u, 1},
  {16383u, 400u, 0xffffffffu, 1},
  {16383u, 400u, 0x12345678u, 1},
  {16383u, 400u, 0xabcdef01u, 1},
  {16383u, 400u, 0x55aa55aau, 1},
  {16383u, 400u, 0x0f0f0f0fu, 1},
  {16383u, 512u, 0x00000000u, 1},
  {16383u, 512u, 0x00000001u, 1},
  {16383u, 512u, 0x00000100u, 1},
  {16383u, 512u, 0x7fffffffu, 1},
  {16383u, 512u, 0x80000000u, 1},
  {16383u, 512u, 0xffffffffu, 1},
  {16383u, 512u, 0x12345678u, 1},
  {16383u, 512u, 0xabcdef01u, 1},
  {16383u, 512u, 0x55aa55aau, 1},
  {16383u, 512u, 0x0f0f0f0fu, 1},
  {16384u, 8u, 0x00000000u, 1},
  {16384u, 8u, 0x00000001u, 1},
  {16384u, 8u, 0x00000100u, 1},
  {16384u, 8u, 0x7fffffffu, 1},
  {16384u, 8u, 0x80000000u, 1},
  {16384u, 8u, 0xffffffffu, 1},
  {16384u, 8u, 0x12345678u, 1},
  {16384u, 8u, 0xabcdef01u, 1},
  {16384u, 8u, 0x55aa55aau, 1},
  {16384u, 8u, 0x0f0f0f0fu, 1},
  {16384u, 16u, 0x00000000u, 1},
  {16384u, 16u, 0x00000001u, 1},
  {16384u, 16u, 0x00000100u, 1},
  {16384u, 16u, 0x7fffffffu, 1},
  {16384u, 16u, 0x80000000u, 1},
  {16384u, 16u, 0xffffffffu, 1},
  {16384u, 16u, 0x12345678u, 1},
  {16384u, 16u, 0xabcdef01u, 1},
  {16384u, 16u, 0x55aa55aau, 1},
  {16384u, 16u, 0x0f0f0f0fu, 1},
  {16384u, 24u, 0x00000000u, 1},
  {16384u, 24u, 0x00000001u, 1},
  {16384u, 24u, 0x00000100u, 1},
  {16384u, 24u, 0x7fffffffu, 1},
  {16384u, 24u, 0x80000000u, 1},
  {16384u, 24u, 0xffffffffu, 1},
  {16384u, 24u, 0x12345678u, 1},
  {16384u, 24u, 0xabcdef01u, 1},
  {16384u, 24u, 0x55aa55aau, 1},
  {16384u, 24u, 0x0f0f0f0fu, 1},
  {16384u, 32u, 0x00000000u, 1},
  {16384u, 32u, 0x00000001u, 1},
  {16384u, 32u, 0x00000100u, 1},
  {16384u, 32u, 0x7fffffffu, 1},
  {16384u, 32u, 0x80000000u, 1},
  {16384u, 32u, 0xffffffffu, 1},
  {16384u, 32u, 0x12345678u, 1},
  {16384u, 32u, 0xabcdef01u, 1},
  {16384u, 32u, 0x55aa55aau, 1},
  {16384u, 32u, 0x0f0f0f0fu, 1},
  {16384u, 64u, 0x00000000u, 1},
  {16384u, 64u, 0x00000001u, 1},
  {16384u, 64u, 0x00000100u, 1},
  {16384u, 64u, 0x7fffffffu, 1},
  {16384u, 64u, 0x80000000u, 1},
  {16384u, 64u, 0xffffffffu, 1},
  {16384u, 64u, 0x12345678u, 1},
  {16384u, 64u, 0xabcdef01u, 1},
  {16384u, 64u, 0x55aa55aau, 1},
  {16384u, 64u, 0x0f0f0f0fu, 1},
  {16384u, 100u, 0x00000000u, 1},
  {16384u, 100u, 0x00000001u, 1},
  {16384u, 100u, 0x00000100u, 1},
  {16384u, 100u, 0x7fffffffu, 1},
  {16384u, 100u, 0x80000000u, 1},
  {16384u, 100u, 0xffffffffu, 1},
  {16384u, 100u, 0x12345678u, 1},
  {16384u, 100u, 0xabcdef01u, 1},
  {16384u, 100u, 0x55aa55aau, 1},
  {16384u, 100u, 0x0f0f0f0fu, 1},
  {16384u, 128u, 0x00000000u, 1},
  {16384u, 128u, 0x00000001u, 1},
  {16384u, 128u, 0x00000100u, 1},
  {16384u, 128u, 0x7fffffffu, 1},
  {16384u, 128u, 0x80000000u, 1},
  {16384u, 128u, 0xffffffffu, 1},
  {16384u, 128u, 0x12345678u, 1},
  {16384u, 128u, 0xabcdef01u, 1},
  {16384u, 128u, 0x55aa55aau, 1},
  {16384u, 128u, 0x0f0f0f0fu, 1},
  {16384u, 256u, 0x00000000u, 1},
  {16384u, 256u, 0x00000001u, 1},
  {16384u, 256u, 0x00000100u, 1},
  {16384u, 256u, 0x7fffffffu, 1},
  {16384u, 256u, 0x80000000u, 1},
  {16384u, 256u, 0xffffffffu, 1},
  {16384u, 256u, 0x12345678u, 1},
  {16384u, 256u, 0xabcdef01u, 1},
  {16384u, 256u, 0x55aa55aau, 1},
  {16384u, 256u, 0x0f0f0f0fu, 1},
  {16384u, 400u, 0x00000000u, 1},
  {16384u, 400u, 0x00000001u, 1},
  {16384u, 400u, 0x00000100u, 1},
  {16384u, 400u, 0x7fffffffu, 1},
  {16384u, 400u, 0x80000000u, 1},
  {16384u, 400u, 0xffffffffu, 1},
  {16384u, 400u, 0x12345678u, 1},
  {16384u, 400u, 0xabcdef01u, 1},
  {16384u, 400u, 0x55aa55aau, 1},
  {16384u, 400u, 0x0f0f0f0fu, 1},
  {16384u, 512u, 0x00000000u, 1},
  {16384u, 512u, 0x00000001u, 1},
  {16384u, 512u, 0x00000100u, 1},
  {16384u, 512u, 0x7fffffffu, 1},
  {16384u, 512u, 0x80000000u, 1},
  {16384u, 512u, 0xffffffffu, 1},
  {16384u, 512u, 0x12345678u, 1},
  {16384u, 512u, 0xabcdef01u, 1},
  {16384u, 512u, 0x55aa55aau, 1},
  {16384u, 512u, 0x0f0f0f0fu, 1},
};

/* Chunker roots, N intkey rows. */
static const struct { int n; const char *zRoot; } aRoots[] = {
  {0, "0000000000000000000000000000000000000000"},
  {1, "98f292686c25a82ec24688a20fc9b9a7b63483f8"},
  {2, "799d4a707e8e69102252ce978f539f8484f29b2b"},
  {10, "82690a7d1a73a1d699ab8b6c253eccf95a4fa1b2"},
  {50, "9caeb31eaa26dcf7db5dda7644a7e64aa9b9e934"},
  {100, "c63aa536ce523cbd01f0019df5765d27e3fd4482"},
  {200, "270633c83111cc1734581ebf2e8015fc740fe8b4"},
  {500, "ec910c2cb4ed3e437c64742e8d77dad0ee9ebcb1"},
  {1000, "1473220361cee2c16f077ec4a7976ba5c50f719a"},
  {2000, "2322be9bc59995147ae8c69e62155cf7dca65f2e"},
  {5000, "8710988fa386978595f3c9faa9d8324866957acf"},
};

static void test_xxh32_golden(void){
  int i;
  char zName[64];
  for(i=0; i<(int)(sizeof(aXxh)/sizeof(aXxh[0])); i++){
    u8 key[8];
    u32 got;
    encodeIntKey(aXxh[i].key, key);
    got = prollyXXH32(key, 8, 0);
    sqlite3_snprintf(sizeof(zName), zName, "xxh32 key=%d", aXxh[i].key);
    check(zName, got==aXxh[i].h);
  }
  {
    u32 hNull = prollyXXH32(0, 0, 0);
    u32 hEmpty = prollyXXH32((const u8*)"", 0, 0);
    check("xxh32(NULL, 0, 0) == 0x02CC5D05", hNull==0x02CC5D05U);
    check("xxh32(NULL, 0, 0) == xxh32(\"\", 0, 0)", hNull==hEmpty);
    check("xxh32(NULL, 0, seed) == xxh32(\"\", 0, seed)",
        prollyXXH32(0, 0, 0x12345678U)==prollyXXH32((const u8*)"", 0, 0x12345678U));
  }
}

static void test_weibull_golden(void){
  int i;
  char zName[96];
  for(i=0; i<(int)(sizeof(aWeibull)/sizeof(aWeibull[0])); i++){
    int got = prollyWeibullCheck(
      aWeibull[i].size, aWeibull[i].thisSize, aWeibull[i].hash
    );
    sqlite3_snprintf(sizeof(zName), zName, "weibull %u/%u/0x%x",
                     aWeibull[i].size, aWeibull[i].thisSize, aWeibull[i].hash);
    check(zName, got==aWeibull[i].want);
  }
}

static void test_chunker_root_golden(void){
  ChunkStore cs;
  int i, rc;
  char zName[64];

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB);
  check("chunker: open memory store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  for(i=0; i<(int)(sizeof(aRoots)/sizeof(aRoots[0])); i++){
    ProllyChunker ch;
    ProllyHash root, want;
    int k, n = aRoots[i].n;
    int ok;

    if( !parseHexHash(aRoots[i].zRoot, &want) ){
      check("chunker: parse golden root", 0);
      continue;
    }
    prollyChunkerInit(&ch, &cs, PROLLY_NODE_INTKEY | PROLLY_NODE_SUBTREE_COUNTS);
    ok = 1;
    for(k=0; k<n; k++){
      u8 key[8];
      u8 val[4] = {1,2,3,4};
      encodeIntKey(k, key);
      if( prollyChunkerAdd(&ch, key, 8, val, 4)!=SQLITE_OK ){
        ok = 0;
        break;
      }
    }
    if( ok && prollyChunkerFinish(&ch)!=SQLITE_OK ) ok = 0;
    prollyChunkerGetRoot(&ch, &root);
    sqlite3_snprintf(sizeof(zName), zName, "chunker root n=%d", n);
    check(zName, ok && memcmp(root.data, want.data, PROLLY_HASH_SIZE)==0);
    prollyChunkerFree(&ch);
    chunkStoreRollback(&cs);
  }
  chunkStoreClose(&cs);
}

static void test_chunker_repeatable(void){
  ChunkStore cs;
  ProllyHash a, b;
  ProllyChunker ch;
  int k, rc;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB);
  check("repeatable: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  prollyChunkerInit(&ch, &cs, PROLLY_NODE_INTKEY | PROLLY_NODE_SUBTREE_COUNTS);
  for(k=0; k<777; k++){
    u8 key[8];
    u8 val[8];
    encodeIntKey(k, key);
    encodeIntKey(k*3+1, val);
    if( prollyChunkerAdd(&ch, key, 8, val, 8)!=SQLITE_OK ){
      check("repeatable: add1", 0);
      prollyChunkerFree(&ch);
      chunkStoreClose(&cs);
      return;
    }
  }
  check("repeatable: finish1", prollyChunkerFinish(&ch)==SQLITE_OK);
  prollyChunkerGetRoot(&ch, &a);
  prollyChunkerFree(&ch);
  chunkStoreRollback(&cs);

  prollyChunkerInit(&ch, &cs, PROLLY_NODE_INTKEY | PROLLY_NODE_SUBTREE_COUNTS);
  for(k=0; k<777; k++){
    u8 key[8];
    u8 val[8];
    encodeIntKey(k, key);
    encodeIntKey(k*3+1, val);
    if( prollyChunkerAdd(&ch, key, 8, val, 8)!=SQLITE_OK ){
      check("repeatable: add2", 0);
      prollyChunkerFree(&ch);
      chunkStoreClose(&cs);
      return;
    }
  }
  check("repeatable: finish2", prollyChunkerFinish(&ch)==SQLITE_OK);
  prollyChunkerGetRoot(&ch, &b);
  prollyChunkerFree(&ch);
  chunkStoreClose(&cs);

  check("repeatable: same root twice",
        memcmp(a.data, b.data, PROLLY_HASH_SIZE)==0);
}

static int storeBuiltNode(ChunkStore *cs, ProllyNodeBuilder *b, ProllyHash *hash){
  u8 *pData = 0;
  int nData = 0;
  int rc = prollyNodeBuilderFinish(b, &pData, &nData);
  if( rc==SQLITE_OK ) rc = chunkStorePut(cs, pData, nData, hash);
  sqlite3_free(pData);
  prollyNodeBuilderFree(b);
  return rc;
}

static void test_canonical_root_chain(void){
  int useCache, internal;
  for(useCache=0; useCache<2; useCache++){
    for(internal=0; internal<2; internal++){
      ChunkStore cs;
      ProllyCache cache;
      ProllyChunker ch;
      ProllyCursor cur;
      ProllyNodeBuilder b;
      ProllyHash leaves[2], want, wrapped, root;
      u8 key[8];
      u8 flags = PROLLY_NODE_INTKEY | PROLLY_NODE_SUBTREE_COUNTS;
      int rc, i, level, res = 1, nRows = 0;

      memset(&cs, 0, sizeof(cs));
      rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                         SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                         | SQLITE_OPEN_MAIN_DB);
      check("root chain: open", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ) continue;
      rc = prollyCacheInit(&cache, 1024*1024);
      check("root chain: cache init", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ){
        chunkStoreClose(&cs);
        continue;
      }
      for(i=0; i<2 && rc==SQLITE_OK; i++){
        prollyNodeBuilderInit(&b, 0, flags);
        encodeIntKey(i+1, key);
        rc = prollyNodeBuilderAdd(&b, key, 8, key, 8);
        if( rc==SQLITE_OK ) rc = storeBuiltNode(&cs, &b, &leaves[i]);
        else prollyNodeBuilderFree(&b);
      }
      if( rc==SQLITE_OK ){
        want = leaves[0];
        if( internal ){
          prollyNodeBuilderInit(&b, 1, flags);
          for(i=0; i<2 && rc==SQLITE_OK; i++){
            encodeIntKey(i+1, key);
            rc = prollyNodeBuilderAddWithCount(&b, key, 8,
                                              leaves[i].data, PROLLY_HASH_SIZE, 1);
          }
          if( rc==SQLITE_OK ) rc = storeBuiltNode(&cs, &b, &want);
          else prollyNodeBuilderFree(&b);
        }
        wrapped = want;
        encodeIntKey(internal+1, key);
        for(level=internal+1; level<=internal+3 && rc==SQLITE_OK; level++){
          prollyNodeBuilderInit(&b, (u8)level, flags);
          rc = prollyNodeBuilderAddWithCount(&b, key, 8, wrapped.data,
                                            PROLLY_HASH_SIZE, internal+1);
          if( rc==SQLITE_OK ) rc = storeBuiltNode(&cs, &b, &wrapped);
          else prollyNodeBuilderFree(&b);
        }
      }
      check("root chain: build legacy wrappers", rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        prollyCursorInit(&cur, &cs, &cache, &wrapped, flags);
        rc = prollyCursorFirst(&cur, &res);
        while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
          nRows++;
          rc = prollyCursorNext(&cur);
        }
        prollyCursorClose(&cur);
        check("root chain: legacy root remains readable",
              rc==SQLITE_OK && res==0 && nRows==internal+1);
        prollyChunkerInitWithCache(&ch, &cs, useCache ? &cache : 0, flags);
        rc = prollyChunkerAddAtLevelWithCount(&ch, internal+4, key, 8,
                                             wrapped.data, PROLLY_HASH_SIZE,
                                             internal+1);
        if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&ch);
        prollyChunkerGetRoot(&ch, &root);
        check("root chain: stop at leaf or branching node",
              rc==SQLITE_OK && memcmp(root.data, want.data, PROLLY_HASH_SIZE)==0);
        prollyChunkerFree(&ch);
      }
      prollyCacheFree(&cache);
      chunkStoreClose(&cs);
    }
  }
}

static void test_sparse_canonical_root(void){
  int useCache;
  for(useCache=0; useCache<2; useCache++){
    ChunkStore cs;
    ProllyCache cache;
    ProllyChunker ch;
    ProllyHash want, root;
    ProllyNode node;
    u8 key[8], *pData = 0;
    char zPath[256];
    sqlite3_vfs *pVfs = sqlite3_vfs_find(0);
    int rc, nData = 0, nDataPhys = 0;
    sqlite3_int64 oldLimit;

    memset(&cs, 0, sizeof(cs));
    sqlite3_snprintf(sizeof(zPath), zPath,
                     DOLTLITE_TEST_TMPDIR "/chunker-sparse-%d.db", useCache);
    pVfs->xDelete(pVfs, zPath, 0);
    rc = chunkStoreOpen(&cs, pVfs, zPath,
                       SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                       | SQLITE_OPEN_MAIN_DB);
    check("sparse root: open", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) continue;
    rc = prollyCacheInit(&cache, 1024*1024);
    check("sparse root: cache init", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ){
      chunkStoreClose(&cs);
      continue;
    }
    prollyChunkerInitWithCache(&ch, &cs, useCache ? &cache : 0,
                              PROLLY_NODE_INTKEY | PROLLY_NODE_SUBTREE_COUNTS);
    encodeIntKey(1, key);
    rc = prollyChunkerAdd(&ch, key, 8, (const u8*)"x", 1);
    if( rc==SQLITE_OK ){
      encodeIntKey(2, key);
      rc = prollyChunkerAddZeroTail(&ch, key, 8, 0, 0, 64*1024*1024);
    }
    check("sparse root: add", rc==SQLITE_OK);
    check("sparse root: last row flushed leaf",
          rc==SQLITE_OK && ch.nLevels==2
          && ch.aLevel[0].builder.nItems==0
          && ch.aLevel[1].builder.nItems==1);
    if( rc==SQLITE_OK && ch.nLevels==2
        && ch.aLevel[1].builder.nItems==1 ){
      memcpy(want.data, ch.aLevel[1].builder.pValBuf, PROLLY_HASH_SIZE);
      oldLimit = sqlite3_hard_heap_limit64(sqlite3_memory_used() + 1024*1024);
      rc = prollyChunkerFinish(&ch);
      sqlite3_hard_heap_limit64(oldLimit);
      check("sparse root: finish within memory limit", rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        prollyChunkerGetRoot(&ch, &root);
        check("sparse root: collapsed to leaf",
              memcmp(root.data, want.data, PROLLY_HASH_SIZE)==0);
        rc = chunkStoreGetSparse(&cs, &root, &pData, &nData, &nDataPhys);
        if( rc==SQLITE_OK ){
          rc = prollyNodeParseSparse(&node, pData, nData, nDataPhys);
        }
        check("sparse root: leaf remains sparse",
              rc==SQLITE_OK && node.level==0 && node.nItems==2
              && nData>64*1024*1024 && nDataPhys<1024);
        sqlite3_free(pData);
      }
    }
    prollyChunkerFree(&ch);
    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
    pVfs->xDelete(pVfs, zPath, 0);
  }
}

static void test_append_history(void){
  int largeCache, intKey;
  for(largeCache=0; largeCache<2; largeCache++){
    for(intKey=0; intKey<2; intKey++){
      ChunkStore cs;
      ProllyCache cache;
      ProllyHash root = {{0}};
      u8 key[2048], val[1004];
      u8 flags = PROLLY_NODE_SUBTREE_COUNTS;
      int nKey = intKey ? 8 : (int)sizeof(key);
      int n, rc;
      flags |= intKey ? PROLLY_NODE_INTKEY : PROLLY_NODE_BLOBKEY;
      memset(&cs, 0, sizeof(cs));
      memset(key, 'k', sizeof(key));
      memset(val, 'x', sizeof(val));
      val[0] = 4;
      val[1] = 0;
      val[2] = 0x8f;
      val[3] = 0x5d;
      rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                          SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                          | SQLITE_OPEN_MAIN_DB);
      check("append history: open", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ) continue;
      rc = prollyCacheInit(&cache, largeCache ? 1024*1024 : 4096);
      check("append history: cache", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ){
        chunkStoreClose(&cs);
        continue;
      }
      for(n=1; n<=600; n++){
        ProllyChunker ch;
        ProllyHash want;
        char zTest[100];
        int k;
        encodeIntKey(n, key+nKey-8);
        key[nKey-8] ^= 0x80;
        rc = prollyMutateInsert(&cs, &cache, &root, flags,
                                key, nKey, n, val, sizeof(val), &root);
        prollyChunkerInit(&ch, &cs, flags);
        for(k=1; rc==SQLITE_OK && k<=n; k++){
          encodeIntKey(k, key+nKey-8);
          key[nKey-8] ^= 0x80;
          rc = prollyChunkerAdd(&ch, key, nKey, val, sizeof(val));
        }
        if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&ch);
        prollyChunkerGetRoot(&ch, &want);
        prollyChunkerFree(&ch);
        sqlite3_snprintf(sizeof(zTest), zTest,
                         "append history: large-cache=%d intkey=%d prefix=%d",
                         largeCache, intKey, n);
        check(zTest, rc==SQLITE_OK && prollyHashCompare(&root, &want)==0);
        if( rc!=SQLITE_OK ) break;
      }
      prollyCacheFree(&cache);
      chunkStoreClose(&cs);
    }
  }
}

static void test_mixed_merge_history(void){
  int intKey, earlyEdits;
  for(intKey=0; intKey<2; intKey++){
    for(earlyEdits=0; earlyEdits<2; earlyEdits++){
      ChunkStore cs;
      ProllyCache cache;
      ProllyChunker ch;
      ProllyMutMap edits;
      ProllyMutator mut;
      ProllyHash root = {{0}}, want = {{0}};
      u8 key[17], val[96];
      u8 flags = PROLLY_NODE_SUBTREE_COUNTS
               | (intKey ? PROLLY_NODE_INTKEY : PROLLY_NODE_BLOBKEY);
      int nKey = intKey ? 8 : (int)sizeof(key);
      int phase, i, rc;
      char zTest[100];

      memset(&cs, 0, sizeof(cs));
      rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                          SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                          | SQLITE_OPEN_MAIN_DB);
      check("mixed merge: open", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ) continue;
      rc = prollyCacheInit(&cache, earlyEdits ? 4096 : 1024*1024);
      check("mixed merge: cache", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ){
        chunkStoreClose(&cs);
        continue;
      }
      rc = prollyMutMapInit(&edits, (u8)intKey);
      for(phase=0; phase<3 && rc==SQLITE_OK; phase++){
        prollyChunkerInit(&ch, &cs, flags);
        for(i=0; i<=4099 && rc==SQLITE_OK; i++){
          int k = phase==1 ? 4099-i : i;
          int present = k>0 && k<=4096 && k%2==0;
          int inRange = !earlyEdits || k<2048;
          int deleted = inRange && k%10==0;
          int inserted = inRange && !present && (k%5==1 || k==4099);
          int changed = inRange && present && k%7==0;
          int nVal = changed && phase ? 17+k%64 : 32;
          memset(key, 'k', sizeof(key));
          encodeIntKey(k, key+nKey-8);
          key[nKey-8] ^= 0x80;
          memset(val, changed && phase ? 'u' : 'v', sizeof(val));
          if( phase==1 ){
            if( deleted ){
              rc = prollyMutMapDelete(&edits, key, nKey, k);
            }else if( inserted || changed ){
              rc = prollyMutMapInsert(&edits, key, nKey, k, val, nVal);
            }
          }else if( phase==0 ? present : (!deleted && (present || inserted)) ){
            rc = prollyChunkerAdd(&ch, key, nKey, val, nVal);
          }
        }
        if( phase!=1 && rc==SQLITE_OK ) rc = prollyChunkerFinish(&ch);
        if( phase==0 ) prollyChunkerGetRoot(&ch, &root);
        if( phase==2 ) prollyChunkerGetRoot(&ch, &want);
        prollyChunkerFree(&ch);
      }
      memset(&mut, 0, sizeof(mut));
      mut.pStore = &cs;
      mut.pCache = &cache;
      mut.oldRoot = root;
      mut.pEdits = &edits;
      mut.flags = flags;
      if( rc==SQLITE_OK ) rc = prollyMutateFlush(&mut);
      sqlite3_snprintf(sizeof(zTest), zTest,
                      "mixed merge: intkey=%d early-edits=%d", intKey, earlyEdits);
      check(zTest, rc==SQLITE_OK && prollyHashCompare(&mut.newRoot, &want)==0);
      prollyMutMapFree(&edits);
      prollyCacheFree(&cache);
      chunkStoreClose(&cs);
    }
  }
}

static void test_weibull_large_sizes(void){
  static const struct {
    const char *zName;
    i64 size;
    i64 thisSize;
    u32 hash;
    int want;
  } aCases[] = {
    { "weibull_above_max",           PROLLY_CHUNK_MAX + 1,           8,                       0xffffffffu, 1 },
    { "weibull_over_int32_max",      (i64)0x7fffffffLL + 1,          (i64)0x7fffffffLL + 1,   0xffffffffu, 1 },
    { "weibull_over_int32_max_2",    (i64)0x7fffffffLL + 100000,     100000,                  0x80000000u, 1 },
    { "weibull_over_uint32_max",     ((i64)1 << 32) + 512,           512,                     0xffffffffu, 1 },
    { "weibull_huge_i64",            (i64)1 << 40,                   (i64)1 << 39,            0xffffffffu, 1 },
    { "weibull_int64_max",           (i64)0x7fffffffffffffffLL,      (i64)0x7fffffffffffffffLL, 0xffffffffu, 1 },
    { "weibull_size_zero",           0,                              0,                       0x00000000u, 0 },
    { "weibull_negative_size",       -1,                             1,                       0x00000000u, 0 },
    { "weibull_negative_this_size",  1024,                           -8,                      0x00000000u, 0 },
    { "weibull_this_gt_size",        512,                            1024,                    0x00000000u, 1 },
  };
  int i;
  for(i=0; i<(int)(sizeof(aCases)/sizeof(aCases[0])); i++){
    int got = prollyWeibullCheck(aCases[i].size, aCases[i].thisSize, aCases[i].hash);
    check(aCases[i].zName, got==aCases[i].want);
  }
  check("entry_bytes_no_i32_overflow",
        PROLLY_NODE_ENTRY_BYTES(0, 8, 0x7fffffff) == (i64)0x7fffffffLL + 16);
  check("chunker_level_nbytes_64bit",
        sizeof(((ProllyChunkerLevel*)0)->nBytes) == sizeof(i64));
}

#if !defined(_WIN32)
typedef struct WeibullThreadGate WeibullThreadGate;
struct WeibullThreadGate {
  pthread_mutex_t mu;
  pthread_cond_t cv;
  int nReady;
  int nTotal;
  int go;
};

typedef struct WeibullThreadArg WeibullThreadArg;
struct WeibullThreadArg {
  WeibullThreadGate *pGate;
  int id;
  int nMismatches;
};

static void *weibullConcurrentWorker(void *pArg){
  WeibullThreadArg *p = (WeibullThreadArg*)pArg;
  WeibullThreadGate *pGate = p->pGate;
  int nVec = (int)(sizeof(aWeibull)/sizeof(aWeibull[0]));
  int round, k;

  pthread_mutex_lock(&pGate->mu);
  pGate->nReady++;
  if( pGate->nReady==pGate->nTotal ){
    pthread_cond_broadcast(&pGate->cv);
  }
  while( !pGate->go ){
    pthread_cond_wait(&pGate->cv, &pGate->mu);
  }
  pthread_mutex_unlock(&pGate->mu);

  for(round=0; round<4; round++){
    for(k=0; k<nVec; k++){
      int idx = (k + p->id * 97) % nVec;
      int got = prollyWeibullCheck(
        aWeibull[idx].size, aWeibull[idx].thisSize, aWeibull[idx].hash
      );
      if( got!=aWeibull[idx].want ){
        p->nMismatches++;
      }
    }
  }
  return 0;
}

static void test_weibull_concurrent_init(void){
  enum { N_THREADS = 8 };
  pthread_t aThread[N_THREADS];
  WeibullThreadArg aArg[N_THREADS];
  WeibullThreadGate gate;
  int i, nCreated = 0, nMismatches = 0;

  memset(&gate, 0, sizeof(gate));
  pthread_mutex_init(&gate.mu, 0);
  pthread_cond_init(&gate.cv, 0);
  gate.nTotal = N_THREADS;

  for(i=0; i<N_THREADS; i++){
    aArg[i].pGate = &gate;
    aArg[i].id = i;
    aArg[i].nMismatches = 0;
    if( pthread_create(&aThread[i], 0, weibullConcurrentWorker, &aArg[i])==0 ){
      nCreated++;
    }
  }

  pthread_mutex_lock(&gate.mu);
  gate.nTotal = nCreated;
  while( gate.nReady < nCreated ){
    pthread_cond_wait(&gate.cv, &gate.mu);
  }
  gate.go = 1;
  pthread_cond_broadcast(&gate.cv);
  pthread_mutex_unlock(&gate.mu);

  for(i=0; i<nCreated; i++){
    pthread_join(aThread[i], 0);
    nMismatches += aArg[i].nMismatches;
  }

  pthread_cond_destroy(&gate.cv);
  pthread_mutex_destroy(&gate.mu);

  check("weibull_concurrent_init_threads", nCreated==N_THREADS);
  check("weibull_concurrent_init_deterministic", nMismatches==0);
}
#endif

static int putRawNode(
  ChunkStore *pStore,
  u8 level,
  u8 flags,
  int nItems,
  const i64 *aIntKey,
  const u8 *const *apKey,
  const int *anKey,
  const u8 *const *apVal,
  const int *anVal,
  const u64 *aCount,
  ProllyHash *pOut
){
  ProllyNodeBuilder b;
  u8 *pData = 0;
  int nData = 0;
  int i, rc = SQLITE_OK;

  prollyNodeBuilderInit(&b, level, flags);
  for(i=0; i<nItems && rc==SQLITE_OK; i++){
    u8 kbuf[8];
    const u8 *pK;
    int nK;
    if( flags & PROLLY_NODE_INTKEY ){
      prollyEncodeIntKey(aIntKey[i], kbuf);
      pK = kbuf;
      nK = 8;
    }else{
      pK = apKey[i];
      nK = anKey[i];
    }
    if( level>0 && aCount ){
      rc = prollyNodeBuilderAddWithCount(&b, pK, nK, apVal[i], anVal[i], aCount[i]);
    }else{
      rc = prollyNodeBuilderAdd(&b, pK, nK, apVal[i], anVal[i]);
    }
  }
  if( rc==SQLITE_OK ){
    rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(pStore, pData, nData, pOut);
  }
  sqlite3_free(pData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int runMutateEdits(
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  u8 flags,
  ProllyMutMap *pEdits
){
  ProllyMutator mut;
  memset(&mut, 0, sizeof(mut));
  mut.pStore = pStore;
  mut.pCache = pCache;
  mut.oldRoot = *pRoot;
  mut.pEdits = pEdits;
  mut.flags = flags;
  return prollyMutateFlush(&mut);
}

static void test_mutate_corrupt_validation(void){
  ChunkStore cs;
  ProllyCache cache;
  ProllyMutMap delEdits, batchEdits;
  ProllyHash validLeaf, blobLeaf, deepRoot, badSkipRoot, badSameLvlRoot;
  ProllyHash badFlagChildRoot, batchBadLvlRoot, batchBadFlagRoot;
  i64 aKeys16[16];
  u8 aVals16[16][4];
  const u8 *apVals16[16];
  int anVals16[16];
  u8 blobKey[1] = {'x'};
  const u8 *pBlobKey = blobKey;
  int nBlobKey = 1;
  u8 val4[4] = {'a', 'b', 'c', 'd'};
  const u8 *pVal4 = val4;
  int nVal4 = 4;
  i64 k1 = 1;
  int i, rc;
  const char *path = DOLTLITE_TEST_TMPDIR "/test_prolly_mutate_corrupt";

  dlTestRemoveDb(path);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("mutate_corrupt: open store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  rc = prollyCacheInit(&cache, 4 * 1024 * 1024);
  check("mutate_corrupt: init cache", rc==SQLITE_OK);

  for(i=0; i<16; i++){
    aKeys16[i] = i + 1;
    memset(aVals16[i], 'v', 4);
    apVals16[i] = aVals16[i];
    anVals16[i] = 4;
  }
  rc = putRawNode(&cs, 0, PROLLY_NODE_INTKEY, 16, aKeys16, 0, 0,
                  apVals16, anVals16, 0, &validLeaf);
  check("mutate_corrupt: validLeaf", rc==SQLITE_OK);

  rc = putRawNode(&cs, 0, PROLLY_NODE_BLOBKEY, 1, 0, &pBlobKey, &nBlobKey,
                  &pVal4, &nVal4, 0, &blobLeaf);
  check("mutate_corrupt: blobLeaf", rc==SQLITE_OK);

  /* Two deletes bypass single/pair/batch-insert fast paths into streamingMerge. */
  rc = prollyMutMapInit(&delEdits, 1);
  check("mutate_corrupt: init delEdits", rc==SQLITE_OK);
  rc = prollyMutMapDelete(&delEdits, 0, 0, 1);
  check("mutate_corrupt: delEdits 1", rc==SQLITE_OK);
  rc = prollyMutMapDelete(&delEdits, 0, 0, 2);
  check("mutate_corrupt: delEdits 2", rc==SQLITE_OK);

  /* 1. streamingMerge: root level >= PROLLY_CURSOR_MAX_DEPTH */
  {
    const u8 *pChild = validLeaf.data;
    int nChild = PROLLY_HASH_SIZE;
    u64 cnt = 16;
    rc = putRawNode(&cs, PROLLY_CURSOR_MAX_DEPTH, PROLLY_NODE_INTKEY, 1,
                    &k1, 0, 0, &pChild, &nChild, &cnt, &deepRoot);
    check("mutate_corrupt: build deepRoot", rc==SQLITE_OK);
    rc = runMutateEdits(&cs, &cache, &deepRoot, PROLLY_NODE_INTKEY, &delEdits);
    check("mutate_corrupt: streaming deep root returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
  }

  /* 2. streamingMerge: root key flags mismatch */
  rc = runMutateEdits(&cs, &cache, &blobLeaf, PROLLY_NODE_INTKEY, &delEdits);
  check("mutate_corrupt: streaming root key flags mismatch returns SQLITE_CORRUPT",
        rc==SQLITE_CORRUPT);

  /* 3. streamingMergeNode: skipped child level (level 2 -> level 0) */
  {
    const u8 *pChild = validLeaf.data;
    int nChild = PROLLY_HASH_SIZE;
    u64 cnt = 16;
    i64 bound = 16;
    rc = putRawNode(&cs, 2, PROLLY_NODE_INTKEY, 1,
                    &bound, 0, 0, &pChild, &nChild, &cnt, &badSkipRoot);
    check("mutate_corrupt: build badSkipRoot", rc==SQLITE_OK);
    rc = runMutateEdits(&cs, &cache, &badSkipRoot, PROLLY_NODE_INTKEY, &delEdits);
    check("mutate_corrupt: streaming skipped child level returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
  }

  /* 4. streamingMergeNode: same-level / non-decreasing child (level 1 -> level 1) */
  {
    ProllyHash lvl1Child;
    const u8 *pChild = validLeaf.data;
    int nChild = PROLLY_HASH_SIZE;
    u64 cnt = 16;
    i64 bound = 16;
    rc = putRawNode(&cs, 1, PROLLY_NODE_INTKEY, 1,
                    &bound, 0, 0, &pChild, &nChild, &cnt, &lvl1Child);
    check("mutate_corrupt: build lvl1Child", rc==SQLITE_OK);
    pChild = lvl1Child.data;
    rc = putRawNode(&cs, 1, PROLLY_NODE_INTKEY, 1,
                    &bound, 0, 0, &pChild, &nChild, &cnt, &badSameLvlRoot);
    check("mutate_corrupt: build badSameLvlRoot", rc==SQLITE_OK);
    rc = runMutateEdits(&cs, &cache, &badSameLvlRoot, PROLLY_NODE_INTKEY, &delEdits);
    check("mutate_corrupt: streaming same-level child returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
  }

  /* 5. streamingMergeNode: child key flags mismatch (INTKEY parent -> BLOBKEY leaf) */
  {
    const u8 *pChild = blobLeaf.data;
    int nChild = PROLLY_HASH_SIZE;
    u64 cnt = 1;
    i64 bound = 16;
    rc = putRawNode(&cs, 1, PROLLY_NODE_INTKEY, 1,
                    &bound, 0, 0, &pChild, &nChild, &cnt, &badFlagChildRoot);
    check("mutate_corrupt: build badFlagChildRoot", rc==SQLITE_OK);
    rc = runMutateEdits(&cs, &cache, &badFlagChildRoot, PROLLY_NODE_INTKEY, &delEdits);
    check("mutate_corrupt: streaming child flags mismatch returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
  }

  /* 17 same-size replacements: batchReplacementProbe checks indices 0..15
  ** (all in child 0 = validLeaf), then replaceBatchNodeNoRechunk descends
  ** into child 1 (corrupt). */
  rc = prollyMutMapInit(&batchEdits, 1);
  check("mutate_corrupt: init batchEdits", rc==SQLITE_OK);
  for(i=0; i<17 && rc==SQLITE_OK; i++){
    u8 newVal[4] = {'w', 'x', 'y', 'z'};
    rc = prollyMutMapInsert(&batchEdits, 0, 0, i + 1, newVal, 4);
  }
  check("mutate_corrupt: fill batchEdits", rc==SQLITE_OK);

  /* 6. replaceBatchNodeNoRechunk: child wrong level (miss + cache hit) */
  {
    ProllyHash lvl1Child;
    const u8 *pChild = validLeaf.data;
    int nChild = PROLLY_HASH_SIZE;
    u64 cnt1 = 16;
    i64 b1 = 16;
    i64 aBounds[2] = {16, 17};
    const u8 *apChildren[2];
    int anChildren[2] = {PROLLY_HASH_SIZE, PROLLY_HASH_SIZE};
    u64 aCounts[2] = {16, 1};

    rc = putRawNode(&cs, 1, PROLLY_NODE_INTKEY, 1,
                    &b1, 0, 0, &pChild, &nChild, &cnt1, &lvl1Child);
    check("mutate_corrupt: batch lvl1Child", rc==SQLITE_OK);
    apChildren[0] = validLeaf.data;
    apChildren[1] = lvl1Child.data;
    rc = putRawNode(&cs, 1, PROLLY_NODE_INTKEY, 2,
                    aBounds, 0, 0, apChildren, anChildren, aCounts,
                    &batchBadLvlRoot);
    check("mutate_corrupt: build batchBadLvlRoot", rc==SQLITE_OK);

    rc = runMutateEdits(&cs, &cache, &batchBadLvlRoot, PROLLY_NODE_INTKEY, &batchEdits);
    check("mutate_corrupt: batch child wrong level (cold) returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
    rc = runMutateEdits(&cs, &cache, &batchBadLvlRoot, PROLLY_NODE_INTKEY, &batchEdits);
    check("mutate_corrupt: batch child wrong level (cached) returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
  }

  /* 7. replaceBatchNodeNoRechunk: child key flags mismatch (miss + cache hit) */
  {
    i64 aBounds[2] = {16, 17};
    const u8 *apChildren[2] = {validLeaf.data, blobLeaf.data};
    int anChildren[2] = {PROLLY_HASH_SIZE, PROLLY_HASH_SIZE};
    u64 aCounts[2] = {16, 1};

    rc = putRawNode(&cs, 1, PROLLY_NODE_INTKEY, 2,
                    aBounds, 0, 0, apChildren, anChildren, aCounts,
                    &batchBadFlagRoot);
    check("mutate_corrupt: build batchBadFlagRoot", rc==SQLITE_OK);

    rc = runMutateEdits(&cs, &cache, &batchBadFlagRoot, PROLLY_NODE_INTKEY, &batchEdits);
    check("mutate_corrupt: batch child flags mismatch (cold) returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
    rc = runMutateEdits(&cs, &cache, &batchBadFlagRoot, PROLLY_NODE_INTKEY, &batchEdits);
    check("mutate_corrupt: batch child flags mismatch (cached) returns SQLITE_CORRUPT",
          rc==SQLITE_CORRUPT);
  }

  prollyMutMapFree(&batchEdits);
  prollyMutMapFree(&delEdits);
  prollyCacheFree(&cache);
  chunkStoreClose(&cs);
  dlTestRemoveDb(path);
}

typedef struct PairFuzzItem PairFuzzItem;
struct PairFuzzItem {
  u8 aKey[40];
  int nKey;
  u8 aVal[128];
  int nVal;
};

static u64 pairFuzzRng(u64 *pState){
  u64 x = *pState;
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  *pState = x;
  return x;
}

static int pairFuzzCmp(const void *pA, const void *pB){
  const PairFuzzItem *a = (const PairFuzzItem*)pA;
  const PairFuzzItem *b = (const PairFuzzItem*)pB;
  return prollyKeyCmp(a->aKey, a->nKey, b->aKey, b->nKey);
}

static void pairFuzzMakeKey(u8 flags, i64 k, u8 *pOut, int *pnOut){
  if( flags & PROLLY_NODE_INTKEY ){
    encodeIntKey(k, pOut);
    *pnOut = 8;
  }else{
    int n = (int)(12 + (k & 7));
    int i;
    encodeIntKey(k, pOut);
    for(i=8; i<n; i++){
      pOut[i] = (u8)('a' + ((k + i * 7) % 26));
    }
    *pnOut = n;
  }
}

static void pairFuzzMakeVal(u64 *pRng, int bZeroVal, u8 *pOut, int *pnOut){
  int n;
  int i;
  if( bZeroVal ){
    *pnOut = 0;
    return;
  }
  n = (int)(pairFuzzRng(pRng) % 96);
  for(i=0; i<n; i++){
    pOut[i] = (u8)(pairFuzzRng(pRng) & 0xff);
  }
  *pnOut = n;
}

static int markReachablePending(
  ChunkStore *pStore,
  const ProllyHash *pHash,
  const ChunkIndexEntry *aPend,
  int nPend,
  u8 *aSeen
){
  int i;
  int found = -1;
  u8 *pData = 0;
  int nData = 0;
  ProllyNode node;
  int rc;

  for(i=0; i<nPend; i++){
    if( prollyHashCompare(pHash, &aPend[i].hash)==0 ){
      found = i;
      break;
    }
  }
  if( found<0 ) return SQLITE_OK;
  if( aSeen[found] ) return SQLITE_OK;
  aSeen[found] = 1;

  rc = chunkStoreGet(pStore, pHash, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyNodeParse(&node, pData, nData);
  if( rc==SQLITE_OK && node.level>0 ){
    for(i=0; i<(int)node.nItems && rc==SQLITE_OK; i++){
      ProllyHash child;
      prollyNodeChildHash(&node, i, &child);
      rc = markReachablePending(pStore, &child, aPend, nPend, aSeen);
    }
  }
  sqlite3_free(pData);
  return rc;
}

static int verifyNoLeakedStagedChunks(ChunkStore *pStore, const ProllyHash *pRoot){
  int nPend = 0;
  const ChunkIndexEntry *aPend = 0;
  u8 *aSeen;
  int i;
  int nLeaked = 0;
  int rc;

  chunkStagingGetPending(&pStore->staging, &nPend, &aPend);
  if( nPend==0 ) return 0;
  aSeen = (u8*)calloc((size_t)nPend, 1);
  if( !aSeen ) return -1;
  rc = markReachablePending(pStore, pRoot, aPend, nPend, aSeen);
  if( rc!=SQLITE_OK ){
    free(aSeen);
    return -1;
  }
  for(i=0; i<nPend; i++){
    if( !aSeen[i] ) nLeaked++;
  }
  free(aSeen);
  return nLeaked;
}

static int buildCanonicalFromItems(
  ChunkStore *pStore,
  u8 flags,
  const PairFuzzItem *aItems,
  int nItems,
  ProllyHash *pRoot
){
  ProllyChunker ch;
  int i;
  int rc;

  rc = prollyChunkerInit(&ch, pStore, flags);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nItems && rc==SQLITE_OK; i++){
    rc = prollyChunkerAdd(&ch, aItems[i].aKey, aItems[i].nKey,
                          aItems[i].aVal, aItems[i].nVal);
  }
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&ch);
  if( rc==SQLITE_OK ) prollyChunkerGetRoot(&ch, pRoot);
  prollyChunkerFree(&ch);
  return rc;
}

static int stripSubtreeCountsRec(
  ChunkStore *pStore,
  const ProllyHash *pHash,
  u8 flags,
  ProllyHash *pOut
){
  u8 *pData = 0;
  int nData = 0;
  ProllyNode node;
  ProllyNodeBuilder b;
  u8 *pNewData = 0;
  int nNewData = 0;
  int i;
  int rc;

  rc = chunkStoreGet(pStore, pHash, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyNodeParse(&node, pData, nData);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pData);
    return rc;
  }
  if( node.level==0 ){
    *pOut = *pHash;
    sqlite3_free(pData);
    return SQLITE_OK;
  }
  prollyNodeBuilderInit(&b, node.level, flags);
  for(i=0; i<(int)node.nItems && rc==SQLITE_OK; i++){
    const u8 *pK;
    int nK;
    ProllyHash childHash;
    ProllyHash legacyChild;
    prollyNodeKey(&node, i, &pK, &nK);
    prollyNodeChildHash(&node, i, &childHash);
    rc = stripSubtreeCountsRec(pStore, &childHash, flags, &legacyChild);
    if( rc==SQLITE_OK ){
      rc = prollyNodeBuilderAdd(&b, pK, nK, legacyChild.data, PROLLY_HASH_SIZE);
    }
  }
  if( rc==SQLITE_OK ){
    rc = prollyNodeBuilderFinish(&b, &pNewData, &nNewData);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(pStore, pNewData, nNewData, pOut);
  }
  sqlite3_free(pNewData);
  prollyNodeBuilderFree(&b);
  sqlite3_free(pData);
  return rc;
}

static int runPairCaseCheck(
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pBaseRoot,
  u8 flags,
  const PairFuzzItem *aBase,
  int nBase,
  const PairFuzzItem *pDelItem,
  const PairFuzzItem *pInsItem,
  int *pHashMismatch,
  int *pStreamMismatch,
  int *pLeakedTotal
){
  ProllyMutMap pairMap;
  ProllyMutMap streamMap;
  ProllyMutator mut;
  ProllyHash pairRoot;
  ProllyHash streamRoot;
  ProllyHash refRoot;
  PairFuzzItem *aExpect;
  int nExpect = 0;
  int i;
  int nLeaked;
  int rc;
  u8 isInt = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;
  u8 dummyKey[8];

  rc = prollyMutMapInit(&pairMap, isInt);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapDelete(&pairMap, pDelItem->aKey, pDelItem->nKey,
                          isInt ? prollyDecodeIntKey(pDelItem->aKey) : 0);
  if( rc==SQLITE_OK ){
    rc = prollyMutMapInsert(&pairMap, pInsItem->aKey, pInsItem->nKey,
                            isInt ? prollyDecodeIntKey(pInsItem->aKey) : 0,
                            pInsItem->aVal, pInsItem->nVal);
  }
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&pairMap);
    return rc;
  }

  /* Flush pair on a clean staging buffer so every leaked/orphan chunk shows up. */
  memset(&mut, 0, sizeof(mut));
  mut.pStore = pStore;
  mut.pCache = pCache;
  mut.oldRoot = *pBaseRoot;
  mut.pEdits = &pairMap;
  mut.flags = flags;
  rc = prollyMutateFlush(&mut);
  pairRoot = mut.newRoot;
  prollyMutMapFree(&pairMap);
  if( rc!=SQLITE_OK ) return rc;

  nLeaked = verifyNoLeakedStagedChunks(pStore, &pairRoot);
  if( nLeaked!=0 ) *pLeakedTotal += (nLeaked < 0 ? 1 : nLeaked);
  chunkStoreRollback(pStore);

  /* Force streamingMerge via a 3rd no-op delete of a sentinel key. */
  rc = prollyMutMapInit(&streamMap, isInt);
  if( rc!=SQLITE_OK ) return rc;
  prollyEncodeIntKey((i64)0x7ffffffffffffff0LL, dummyKey);
  rc = prollyMutMapDelete(&streamMap, pDelItem->aKey, pDelItem->nKey,
                          isInt ? prollyDecodeIntKey(pDelItem->aKey) : 0);
  if( rc==SQLITE_OK ){
    rc = prollyMutMapInsert(&streamMap, pInsItem->aKey, pInsItem->nKey,
                            isInt ? prollyDecodeIntKey(pInsItem->aKey) : 0,
                            pInsItem->aVal, pInsItem->nVal);
  }
  if( rc==SQLITE_OK ){
    rc = prollyMutMapDelete(&streamMap, dummyKey, 8,
                            isInt ? (i64)0x7ffffffffffffff0LL : 0);
  }
  if( rc==SQLITE_OK ){
    memset(&mut, 0, sizeof(mut));
    mut.pStore = pStore;
    mut.pCache = pCache;
    mut.oldRoot = *pBaseRoot;
    mut.pEdits = &streamMap;
    mut.flags = flags;
    rc = prollyMutateFlush(&mut);
    streamRoot = mut.newRoot;
  }
  prollyMutMapFree(&streamMap);
  chunkStoreRollback(pStore);
  if( rc!=SQLITE_OK ) return rc;

  if( prollyHashCompare(&pairRoot, &streamRoot)!=0 ){
    (*pStreamMismatch)++;
  }

  /* Also compare against fresh canonical ProllyChunker rebuild. */
  aExpect = (PairFuzzItem*)malloc((size_t)(nBase + 1) * sizeof(PairFuzzItem));
  if( !aExpect ) return SQLITE_NOMEM;
  for(i=0; i<nBase; i++){
    if( prollyKeyCmp(aBase[i].aKey, aBase[i].nKey,
                     pDelItem->aKey, pDelItem->nKey)==0 ){
      continue;
    }
    if( prollyKeyCmp(aBase[i].aKey, aBase[i].nKey,
                     pInsItem->aKey, pInsItem->nKey)==0 ){
      continue;
    }
    aExpect[nExpect++] = aBase[i];
  }
  aExpect[nExpect++] = *pInsItem;
  qsort(aExpect, (size_t)nExpect, sizeof(PairFuzzItem), pairFuzzCmp);
  rc = buildCanonicalFromItems(pStore, flags, aExpect, nExpect, &refRoot);
  free(aExpect);
  chunkStoreRollback(pStore);
  if( rc!=SQLITE_OK ) return rc;

  if( prollyHashCompare(&pairRoot, &refRoot)!=0 ){
    (*pHashMismatch)++;
  }
  return SQLITE_OK;
}

static void runPairFuzzSuite(
  const char *zLabel,
  u8 flags,
  int nBase,
  int nTrials,
  int bZeroVal,
  int bStripCounts,
  int bUseCache,
  u64 seed
){
  ChunkStore cs;
  ProllyCache cache;
  PairFuzzItem *aBase;
  ProllyHash baseRoot;
  u64 rng = seed;
  int i;
  int rc;
  int nHashMismatch = 0;
  int nStreamMismatch = 0;
  int nLeaked = 0;
  int nErrors = 0;
  char zMsg[128];

  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("pair_fused: open store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  rc = prollyCacheInit(&cache, bUseCache ? (4 * 1024 * 1024) : 0);
  check("pair_fused: init cache", rc==SQLITE_OK);

  aBase = (PairFuzzItem*)calloc((size_t)nBase, sizeof(PairFuzzItem));
  check("pair_fused: alloc base items", aBase!=0);
  if( !aBase ){
    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
    return;
  }

  for(i=0; i<nBase; i++){
    i64 keyVal = (i64)(i + 1) * 10;
    pairFuzzMakeKey(flags, keyVal, aBase[i].aKey, &aBase[i].nKey);
    pairFuzzMakeVal(&rng, bZeroVal, aBase[i].aVal, &aBase[i].nVal);
  }
  qsort(aBase, (size_t)nBase, sizeof(PairFuzzItem), pairFuzzCmp);

  rc = buildCanonicalFromItems(&cs, flags, aBase, nBase, &baseRoot);
  check("pair_fused: build base tree", rc==SQLITE_OK);
  if( rc==SQLITE_OK && bStripCounts ){
    ProllyHash legacyRoot;
    rc = stripSubtreeCountsRec(&cs, &baseRoot, flags, &legacyRoot);
    check("pair_fused: strip subtree counts", rc==SQLITE_OK);
    baseRoot = legacyRoot;
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreCommit(&cs);
    check("pair_fused: commit base tree", rc==SQLITE_OK);
  }

  for(i=0; i<nTrials && rc==SQLITE_OK; i++){
    PairFuzzItem delItem;
    PairFuzzItem insItem;
    int delPick;
    int mode = i % 10;

    memset(&delItem, 0, sizeof(delItem));
    memset(&insItem, 0, sizeof(insItem));

    if( mode==0 ){
      /* Delete first item, insert near same leaf. */
      delPick = 0;
      delItem = aBase[delPick];
      pairFuzzMakeKey(flags, (i64)(delPick + 1) * 10 + 5,
                      insItem.aKey, &insItem.nKey);
    }else if( mode==1 ){
      /* Delete last item of tree (fallback path: 0 leaked chunks!). */
      delPick = nBase - 1;
      delItem = aBase[delPick];
      pairFuzzMakeKey(flags, (i64)(pairFuzzRng(&rng) % (u64)nBase + 1) * 10 + 3,
                      insItem.aKey, &insItem.nKey);
    }else if( mode==2 ){
      /* Insert greater than max key (fallback path: 0 leaked chunks!). */
      delPick = (int)(pairFuzzRng(&rng) % (u64)(nBase - 1));
      delItem = aBase[delPick];
      pairFuzzMakeKey(flags, (i64)(nBase + 10) * 10 + (i64)i,
                      insItem.aKey, &insItem.nKey);
    }else if( mode==3 ){
      /* Same-leaf nearby insert just BEFORE deleted key (insIdx == delIdx). */
      delPick = 1 + (int)(pairFuzzRng(&rng) % (u64)(nBase - 2));
      delItem = aBase[delPick];
      pairFuzzMakeKey(flags, (i64)(delPick + 1) * 10 - 3,
                      insItem.aKey, &insItem.nKey);
    }else if( mode==4 ){
      /* Same-leaf nearby insert just AFTER deleted key (insIdx == delIdx+1). */
      delPick = (int)(pairFuzzRng(&rng) % (u64)(nBase - 1));
      delItem = aBase[delPick];
      pairFuzzMakeKey(flags, (i64)(delPick + 1) * 10 + 3,
                      insItem.aKey, &insItem.nKey);
    }else if( mode==5 ){
      /* Replace an existing key (insRes == 0) with same-size value. */
      int insPick;
      delPick = (int)(pairFuzzRng(&rng) % (u64)nBase);
      insPick = (delPick + 1 + (int)(pairFuzzRng(&rng) % (u64)(nBase - 1))) % nBase;
      delItem = aBase[delPick];
      insItem = aBase[insPick];
      if( insItem.nVal>0 ) insItem.aVal[0] ^= 0x5a;
    }else if( mode==6 ){
      /* Replace an existing key (insRes == 0) with different-size value. */
      int insPick;
      delPick = (int)(pairFuzzRng(&rng) % (u64)nBase);
      insPick = (delPick + 1 + (int)(pairFuzzRng(&rng) % (u64)(nBase - 1))) % nBase;
      delItem = aBase[delPick];
      insItem = aBase[insPick];
      pairFuzzMakeVal(&rng, 0, insItem.aVal, &insItem.nVal);
    }else if( mode==7 ){
      /* Delete non-existent key (fallback path: 0 leaked chunks!). */
      pairFuzzMakeKey(flags, (i64)(pairFuzzRng(&rng) % (u64)nBase + 1) * 10 + 7,
                      delItem.aKey, &delItem.nKey);
      pairFuzzMakeKey(flags, (i64)(pairFuzzRng(&rng) % (u64)nBase + 1) * 10 + 2,
                      insItem.aKey, &insItem.nKey);
    }else if( mode==8 ){
      /* Insert before minimum key of tree. */
      delPick = (int)(pairFuzzRng(&rng) % (u64)nBase);
      delItem = aBase[delPick];
      pairFuzzMakeKey(flags, 1, insItem.aKey, &insItem.nKey);
    }else{
      /* General random pair across leaves / subtrees (hits LCA=0, LCA=1, same leaf). */
      delPick = (int)(pairFuzzRng(&rng) % (u64)nBase);
      delItem = aBase[delPick];
      pairFuzzMakeKey(flags, (i64)(pairFuzzRng(&rng) % (u64)nBase + 1) * 10 + 4,
                      insItem.aKey, &insItem.nKey);
    }

    if( mode!=5 && mode!=6 ){
      pairFuzzMakeVal(&rng, bZeroVal, insItem.aVal, &insItem.nVal);
    }
    if( prollyKeyCmp(delItem.aKey, delItem.nKey,
                     insItem.aKey, insItem.nKey)==0 ){
      continue;
    }

    rc = runPairCaseCheck(&cs, &cache, &baseRoot, flags,
                          aBase, nBase, &delItem, &insItem,
                          &nHashMismatch, &nStreamMismatch, &nLeaked);
    if( rc!=SQLITE_OK ) nErrors++;
  }

  sqlite3_snprintf((int)sizeof(zMsg), zMsg, "pair_fused[%s]: no errors", zLabel);
  check(zMsg, nErrors==0);
  sqlite3_snprintf((int)sizeof(zMsg), zMsg, "pair_fused[%s]: canonical hash match", zLabel);
  check(zMsg, nHashMismatch==0);
  sqlite3_snprintf((int)sizeof(zMsg), zMsg, "pair_fused[%s]: streamingMerge hash match", zLabel);
  check(zMsg, nStreamMismatch==0);
  sqlite3_snprintf((int)sizeof(zMsg), zMsg, "pair_fused[%s]: zero leaked/orphan chunks", zLabel);
  check(zMsg, nLeaked==0);

  free(aBase);
  prollyCacheFree(&cache);
  chunkStoreClose(&cs);
}

static void test_delete_insert_pair_fused(void){
  /* 650+ randomized + targeted edge-case (DELETE, INSERT) pairs across:
  ** - multi-level blobkey secondary index (0-byte values)
  ** - multi-level blobkey with variable-length values
  ** - multi-level intkey with variable-length values
  ** - single-leaf root tree (level 0)
  ** - legacy internal nodes without PROLLY_NODE_SUBTREE_COUNTS
  ** - uncached (pCache == NULL) mode */
  runPairFuzzSuite("blobkey_idx_3lvl", PROLLY_NODE_BLOBKEY, 2500, 200, 1, 0, 1, 0x11111111ULL);
  runPairFuzzSuite("blobkey_val_3lvl", PROLLY_NODE_BLOBKEY, 1200, 150, 0, 0, 1, 0x22222222ULL);
  runPairFuzzSuite("intkey_val_3lvl",  PROLLY_NODE_INTKEY,  1200, 150, 0, 0, 1, 0x33333333ULL);
  runPairFuzzSuite("single_leaf",      PROLLY_NODE_BLOBKEY,   24,  60, 0, 0, 1, 0x44444444ULL);
  runPairFuzzSuite("legacy_no_counts", PROLLY_NODE_INTKEY,   600,  60, 0, 1, 1, 0x55555555ULL);
  runPairFuzzSuite("uncached_blobkey", PROLLY_NODE_BLOBKEY,  800,  60, 1, 0, 0, 0x66666666ULL);
}

static u64 b3FuzzNext(u64 *pState){
  u64 x = *pState;
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  *pState = x;
  return x;
}

static void test_blake3_hash_many_differential(void){
  static const int aEdgeLens[] = {
    0, 1, 63, 64, 65, 127, 128, 129, 511, 1023, 1024, 1025,
    1087, 1088, 1089, 1500, 2047, 2048, 2049, 3712, 4095, 4096,
    4097, 8192, 8193, 16384, 16385
  };
  const int nEdge = (int)(sizeof(aEdgeLens)/sizeof(aEdgeLens[0]));
  u64 rng = 0x517cc1b727220a95ULL;
  u8 *pPool = (u8*)malloc(32 * 17000);
  int mismatches = 0;
  int batch;

  check("blake3_many_diff_alloc", pPool != 0);
  if( !pPool ) return;

  for(batch = 0; batch < 1200; batch++){
    const u8 *apData[32];
    int anData[32];
    ProllyHash aMany[32];
    int nBatch = (batch < 32) ? (batch + 1) : (1 + (int)(b3FuzzNext(&rng) % 24));
    int i;

    for(i = 0; i < nBatch; i++){
      int len;
      u8 *dst = pPool + (size_t)i * 17000;
      int j;
      if( batch < 100 || (b3FuzzNext(&rng) & 1) ){
        len = aEdgeLens[b3FuzzNext(&rng) % (u64)nEdge];
      }else{
        len = 1025 + (int)(b3FuzzNext(&rng) % 15360);
      }
      for(j = 0; j < len; j++){
        dst[j] = (u8)((j * 131 + i * 17 + batch * 7) ^ (int)(b3FuzzNext(&rng) & 0xff));
      }
      apData[i] = dst;
      anData[i] = len;
    }

    prollyHashComputeMany(apData, anData, nBatch, aMany);
    for(i = 0; i < nBatch; i++){
      ProllyHash scalar;
      prollyHashCompute(apData[i], anData[i], &scalar);
      if( memcmp(aMany[i].data, scalar.data, PROLLY_HASH_SIZE) != 0 ){
        mismatches++;
      }
    }
  }

  check("blake3_many_diff_1200_batches", mismatches == 0);
  free(pPool);
}

static void test_xxh32_inline_exact(void){
  static const u32 aSeeds[] = {0U, 1U, 2U, 0x12345678U, 0xffffffffU};
  u8 buf[256];
  int i, s, len;
  int mismatches = 0;
  for(i = 0; i < (int)sizeof(buf); i++){
    buf[i] = (u8)((i * 131 + 17) ^ (i >> 2));
  }
  for(s = 0; s < (int)(sizeof(aSeeds)/sizeof(aSeeds[0])); s++){
    for(len = 0; len <= (int)sizeof(buf); len++){
      u32 ref = prollyXXH32(buf, len, aSeeds[s]);
      u32 inl = prollyXXH32Inline(buf, len, aSeeds[s]);
      if( ref != inl ) mismatches++;
    }
  }
  check("xxh32_inline_exact_0_to_256", mismatches == 0);
}

static void test_replace_batch_cross_parent_and_splice(void){
  ChunkStore cs;
  ProllyCache cache;
  ProllyChunker ch;
  ProllyHash baseRoot, mutRoot, refRoot;
  int nRows = 5000;
  int i, rc;
  u8 aVal[128];

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0);
  check("cross_parent: open store", rc==SQLITE_OK);
  rc = prollyCacheInit(&cache, 16 * 1024 * 1024);
  check("cross_parent: init cache", rc==SQLITE_OK);

  /* Build a 3-level INTKEY tree (~110 leaves across multiple level-1 parents). */
  rc = prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_INTKEY);
  for(i = 1; i <= nRows && rc == SQLITE_OK; i++){
    u8 k[8];
    prollyEncodeIntKey(i, k);
    memset(aVal, (u8)(i & 0xff), 80);
    rc = prollyChunkerAdd(&ch, k, 8, aVal, 80);
  }
  if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
  check("cross_parent: build base tree", rc==SQLITE_OK);
  prollyChunkerGetRoot(&ch, &baseRoot);
  prollyChunkerFree(&ch);
  check("cross_parent: commit base", chunkStoreCommit(&cs)==SQLITE_OK);

  /* 1. Cross-parent same-size batch replace (>70 leaves, exercises cap 64 + L1 batch). */
  {
    ProllyMutMap mm;
    ProllyMutator mut;
    rc = prollyMutMapInit(&mm, 1);
    for(i = 1; i <= nRows && rc == SQLITE_OK; i += 17){
      u8 k[8];
      prollyEncodeIntKey(i, k);
      memset(aVal, (u8)((i ^ 0x5a) & 0xff), 80);
      rc = prollyMutMapInsert(&mm, k, 8, i, aVal, 80);
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs;
    mut.pCache = &cache;
    mut.oldRoot = baseRoot;
    mut.pEdits = &mm;
    mut.flags = PROLLY_NODE_INTKEY;
    if( rc == SQLITE_OK ) rc = prollyMutateFlush(&mut);
    check("cross_parent: batch replace flush", rc==SQLITE_OK);
    mutRoot = mut.newRoot;
    prollyMutMapFree(&mm);

    rc = prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_INTKEY);
    for(i = 1; i <= nRows && rc == SQLITE_OK; i++){
      u8 k[8];
      prollyEncodeIntKey(i, k);
      memset(aVal, (u8)(((i % 17 == 1) ? (i ^ 0x5a) : i) & 0xff), 80);
      rc = prollyChunkerAdd(&ch, k, 8, aVal, 80);
    }
    if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
    prollyChunkerGetRoot(&ch, &refRoot);
    prollyChunkerFree(&ch);
    check("cross_parent: batch replace hash matches canonical",
          rc==SQLITE_OK && prollyHashCompare(&mutRoot, &refRoot)==0);
  }

  /* 2. Single shrinking & growing replacements (exercises spliceLeafReplace + O(1) shrink). */
  {
    int aNewLens[] = {24, 120, 40};
    int t;
    for(t = 0; t < 3; t++){
      int target = 1234 + t * 500;
      int newLen = aNewLens[t];
      ProllyMutMap mm;
      ProllyMutator mut;
      u8 k[8];
      rc = prollyMutMapInit(&mm, 1);
      prollyEncodeIntKey(target, k);
      memset(aVal, (u8)(0x33 + t), (size_t)newLen);
      if( rc == SQLITE_OK ) rc = prollyMutMapInsert(&mm, k, 8, target, aVal, newLen);
      memset(&mut, 0, sizeof(mut));
      mut.pStore = &cs;
      mut.pCache = &cache;
      mut.oldRoot = baseRoot;
      mut.pEdits = &mm;
      mut.flags = PROLLY_NODE_INTKEY;
      if( rc == SQLITE_OK ) rc = prollyMutateFlush(&mut);
      check("cross_parent: single splice replace flush", rc==SQLITE_OK);
      mutRoot = mut.newRoot;
      prollyMutMapFree(&mm);

      rc = prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_INTKEY);
      for(i = 1; i <= nRows && rc == SQLITE_OK; i++){
        prollyEncodeIntKey(i, k);
        if( i == target ){
          memset(aVal, (u8)(0x33 + t), (size_t)newLen);
          rc = prollyChunkerAdd(&ch, k, 8, aVal, newLen);
        }else{
          memset(aVal, (u8)(i & 0xff), 80);
          rc = prollyChunkerAdd(&ch, k, 8, aVal, 80);
        }
      }
      if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
      prollyChunkerGetRoot(&ch, &refRoot);
      prollyChunkerFree(&ch);
      check("cross_parent: single splice replace hash matches canonical",
            rc==SQLITE_OK && prollyHashCompare(&mutRoot, &refRoot)==0);
    }
  }

  /* 3. Mid-batch fallback to streamingMerge (late insert forces fallback after holding). */
  {
    ProllyMutMap mm;
    ProllyMutator mut;
    u8 k[8];
    rc = prollyMutMapInit(&mm, 1);
    for(i = 1; i <= nRows && rc == SQLITE_OK; i += 25){
      prollyEncodeIntKey(i, k);
      memset(aVal, (u8)((i ^ 0xaa) & 0xff), 80);
      rc = prollyMutMapInsert(&mm, k, 8, i, aVal, 80);
    }
    prollyEncodeIntKey(nRows + 1, k);
    memset(aVal, 0x77, 80);
    if( rc == SQLITE_OK ) rc = prollyMutMapInsert(&mm, k, 8, nRows + 1, aVal, 80);
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs;
    mut.pCache = &cache;
    mut.oldRoot = baseRoot;
    mut.pEdits = &mm;
    mut.flags = PROLLY_NODE_INTKEY;
    if( rc == SQLITE_OK ) rc = prollyMutateFlush(&mut);
    check("cross_parent: mid-batch fallback flush", rc==SQLITE_OK);
    mutRoot = mut.newRoot;
    prollyMutMapFree(&mm);

    rc = prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_INTKEY);
    for(i = 1; i <= nRows && rc == SQLITE_OK; i++){
      prollyEncodeIntKey(i, k);
      memset(aVal, (u8)(((i % 25 == 1) ? (i ^ 0xaa) : i) & 0xff), 80);
      rc = prollyChunkerAdd(&ch, k, 8, aVal, 80);
    }
    prollyEncodeIntKey(nRows + 1, k);
    memset(aVal, 0x77, 80);
    if( rc == SQLITE_OK ) rc = prollyChunkerAdd(&ch, k, 8, aVal, 80);
    if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
    prollyChunkerGetRoot(&ch, &refRoot);
    prollyChunkerFree(&ch);
    check("cross_parent: mid-batch fallback hash matches canonical",
          rc==SQLITE_OK && prollyHashCompare(&mutRoot, &refRoot)==0);
  }

  prollyCacheFree(&cache);
  chunkStoreClose(&cs);
}

static void test_multi_edit_leaf_splice_and_dirty_batch(void){
  ChunkStore cs;
  ProllyCache cache;
  ProllyChunker ch;
  ProllyHash baseRoot, mutRoot, refRoot;
  u8 aVal[256];
  int rc, i, round;
  const int nRows = 1200;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0);
  check("multi_splice: open store", rc==SQLITE_OK);
  rc = prollyCacheInit(&cache, 4*1024*1024);
  check("multi_splice: init cache", rc==SQLITE_OK);

  rc = prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_INTKEY);
  for(i = 1; i <= nRows && rc == SQLITE_OK; i++){
    u8 k[8];
    prollyEncodeIntKey(i, k);
    memset(aVal, (u8)(i & 0xff), 80);
    rc = prollyChunkerAdd(&ch, k, 8, aVal, 80);
  }
  if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
  prollyChunkerGetRoot(&ch, &baseRoot);
  prollyChunkerFree(&ch);
  check("multi_splice: build base tree", rc==SQLITE_OK);

  /* Test 4 multi-edit length-changing scenarios on streamingMerge:
  ** round 0: all-shrink (-1..-4 bytes across multiple entries per leaf)
  ** round 1: all-grow (+1..+3 bytes across multiple entries per leaf)
  ** round 2: net-zero (+1/-1 alternating across leaves)
  ** round 3: large growth forcing occasional boundary splits + fallback */
  for(round = 0; round < 4; round++){
    ProllyMutMap mm;
    ProllyMutator mut;
    int aLen[1201];
    u8 k[8];
    rc = prollyMutMapInit(&mm, 1);
    for(i = 1; i <= nRows; i++) aLen[i] = 80;
    for(i = 1; i <= nRows && rc == SQLITE_OK; i += 7){
      int nl = 80;
      if( round == 0 ) nl = 80 - (1 + (i % 4));
      else if( round == 1 ) nl = 80 + (1 + (i % 3));
      else if( round == 2 ) nl = ((i / 7) & 1) ? 79 : 81;
      else nl = (i % 21 == 0) ? 200 : 81;
      aLen[i] = nl;
      prollyEncodeIntKey(i, k);
      memset(aVal, (u8)((i + round * 19 + 3) & 0xff), (size_t)nl);
      rc = prollyMutMapInsert(&mm, k, 8, i, aVal, nl);
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs;
    mut.pCache = &cache;
    mut.oldRoot = baseRoot;
    mut.pEdits = &mm;
    mut.flags = PROLLY_NODE_INTKEY;
    if( rc == SQLITE_OK ) rc = prollyMutateFlush(&mut);
    check("multi_splice: flush succeeds", rc==SQLITE_OK);
    mutRoot = mut.newRoot;
    prollyMutMapFree(&mm);

    rc = prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_INTKEY);
    for(i = 1; i <= nRows && rc == SQLITE_OK; i++){
      prollyEncodeIntKey(i, k);
      if( (i - 1) % 7 == 0 ){
        memset(aVal, (u8)((i + round * 19 + 3) & 0xff), (size_t)aLen[i]);
      }else{
        memset(aVal, (u8)(i & 0xff), 80);
      }
      rc = prollyChunkerAdd(&ch, k, 8, aVal, aLen[i]);
    }
    if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
    prollyChunkerGetRoot(&ch, &refRoot);
    prollyChunkerFree(&ch);
    check("multi_splice: root matches canonical chunker",
          rc==SQLITE_OK && prollyHashCompare(&mutRoot, &refRoot)==0);
  }

  prollyCacheFree(&cache);
  chunkStoreClose(&cs);
}

static void test_local_leaf_window_rechunk_equivalence(void){
  int shape;
  for(shape = 0; shape < 3; shape++){
    /* shape 0: INTKEY, shape 1: fixed-len BLOBKEY (zero-val index style),
    ** shape 2: varlen BLOBKEY with variable values */
    u8 flags = (shape == 0) ? PROLLY_NODE_INTKEY : PROLLY_NODE_BLOBKEY;
    u8 isInt = (shape == 0) ? 1 : 0;
    ChunkStore cs;
    ProllyCache cache;
    ProllyHash curRoot;
    int aPresent[4200];
    int aValLen[4200];
    u8 aValByte[4200];
    int nMaxId = 1800;
    int i, step, rc;
    u32 rng = (u32)(0x12345678u + (u32)shape * 997u);

    memset(&cs, 0, sizeof(cs));
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                        SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
    check("local_win: open store", rc==SQLITE_OK);
    rc = prollyCacheInit(&cache, 8 * 1024 * 1024);
    check("local_win: init cache", rc==SQLITE_OK);

    memset(aPresent, 0, sizeof(aPresent));
    memset(aValLen, 0, sizeof(aValLen));
    memset(aValByte, 0, sizeof(aValByte));
    {
      ProllyChunker ch;
      rc = prollyChunkerInitWithCache(&ch, &cs, &cache, flags);
      for(i = 1; i <= nMaxId && rc == SQLITE_OK; i += 2){
        u8 key[48], val[160];
        int nKey, nVal;
        if( shape == 0 ){
          prollyEncodeIntKey(i, key);
          nKey = 8;
          nVal = 40 + (i % 30);
        }else if( shape == 1 ){
          snprintf((char*)key, sizeof(key), "k%08d_%024d", i, i);
          nKey = 34;
          nVal = 0;
        }else{
          snprintf((char*)key, sizeof(key), "v%06d_%.*s", i, (i % 13) + 1, "abcdefghijklm");
          nKey = (int)strlen((char*)key);
          nVal = 20 + (i % 50);
        }
        aPresent[i] = 1;
        aValLen[i] = nVal;
        aValByte[i] = (u8)((i * 17 + 3) & 0xff);
        if( nVal > 0 ) memset(val, aValByte[i], (size_t)nVal);
        rc = prollyChunkerAdd(&ch, key, nKey, val, nVal);
      }
      if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
      prollyChunkerGetRoot(&ch, &curRoot);
      prollyChunkerFree(&ch);
      check("local_win: build base", rc==SQLITE_OK);
    }

    for(step = 0; step < 120; step++){
      ProllyMutMap mm;
      ProllyMutator mut;
      ProllyChunker ch;
      ProllyHash refRoot;
      int opType = step % 5;
      u8 key[48], val[200];
      int nKey, nVal;

      rng = rng * 1664525u + 1013904223u;
      rc = prollyMutMapInit(&mm, isInt);
      check("local_win: mm init", rc==SQLITE_OK);

      if( opType == 0 ){
        /* Single insert (including rightmost append every 10 steps) */
        int id = (step % 10 == 0) ? (nMaxId + step + 1) : ((int)(rng % (u32)nMaxId) + 1);
        while( id < 4190 && aPresent[id] ) id++;
        if( id < 4190 ){
          if( shape == 0 ){ prollyEncodeIntKey(id, key); nKey = 8; nVal = 50 + (step % 90); }
          else if( shape == 1 ){ snprintf((char*)key, sizeof(key), "k%08d_%024d", id, id); nKey = 34; nVal = 0; }
          else { snprintf((char*)key, sizeof(key), "v%06d_%.*s", id, (id % 13) + 1, "abcdefghijklm"); nKey = (int)strlen((char*)key); nVal = 30 + (step % 80); }
          aPresent[id] = 1; aValLen[id] = nVal; aValByte[id] = (u8)(step & 0xff);
          if( nVal > 0 ) memset(val, aValByte[id], (size_t)nVal);
          rc = prollyMutMapInsert(&mm, key, nKey, id, val, nVal);
        }
      }else if( opType == 1 ){
        /* Single delete (including deleting leaf last keys) */
        int id = (int)(rng % (u32)nMaxId) + 1;
        while( id > 1 && !aPresent[id] ) id--;
        if( aPresent[id] ){
          if( shape == 0 ){ prollyEncodeIntKey(id, key); nKey = 8; }
          else if( shape == 1 ){ snprintf((char*)key, sizeof(key), "k%08d_%024d", id, id); nKey = 34; }
          else { snprintf((char*)key, sizeof(key), "v%06d_%.*s", id, (id % 13) + 1, "abcdefghijklm"); nKey = (int)strlen((char*)key); }
          aPresent[id] = 0;
          rc = prollyMutMapDelete(&mm, key, nKey, id);
        }
      }else if( opType == 2 ){
        /* Single length-changing replace */
        int id = (int)(rng % (u32)nMaxId) + 1;
        while( id < nMaxId && !aPresent[id] ) id++;
        if( aPresent[id] ){
          if( shape == 0 ){ prollyEncodeIntKey(id, key); nKey = 8; nVal = (step & 1) ? 140 : 12; }
          else if( shape == 1 ){ snprintf((char*)key, sizeof(key), "k%08d_%024d", id, id); nKey = 34; nVal = 0; }
          else { snprintf((char*)key, sizeof(key), "v%06d_%.*s", id, (id % 13) + 1, "abcdefghijklm"); nKey = (int)strlen((char*)key); nVal = (step & 1) ? 150 : 8; }
          aValLen[id] = nVal; aValByte[id] = (u8)((step * 13) & 0xff);
          if( nVal > 0 ) memset(val, aValByte[id], (size_t)nVal);
          rc = prollyMutMapInsert(&mm, key, nKey, id, val, nVal);
        }
      }else{
        /* Pair edit: 1 DELETE + 1 INSERT (distinct leaves, same L1, or same leaf) */
        int delId = (int)(rng % (u32)nMaxId) + 1;
        int insId;
        rng = rng * 1664525u + 1013904223u;
        insId = (opType == 3) ? (delId + (int)(rng % 16u) + 1) : ((int)(rng % (u32)nMaxId) + 1);
        while( delId > 1 && !aPresent[delId] ) delId--;
        if( insId >= 4190 ) insId = 2;
        while( insId < 4190 && (aPresent[insId] || insId == delId) ) insId++;
        if( aPresent[delId] && insId < 4190 && !aPresent[insId] ){
          if( shape == 0 ){ prollyEncodeIntKey(delId, key); nKey = 8; }
          else if( shape == 1 ){ snprintf((char*)key, sizeof(key), "k%08d_%024d", delId, delId); nKey = 34; }
          else { snprintf((char*)key, sizeof(key), "v%06d_%.*s", delId, (delId % 13) + 1, "abcdefghijklm"); nKey = (int)strlen((char*)key); }
          aPresent[delId] = 0;
          rc = prollyMutMapDelete(&mm, key, nKey, delId);
          if( rc == SQLITE_OK ){
            if( shape == 0 ){ prollyEncodeIntKey(insId, key); nKey = 8; nVal = 55 + (step % 70); }
            else if( shape == 1 ){ snprintf((char*)key, sizeof(key), "k%08d_%024d", insId, insId); nKey = 34; nVal = 0; }
            else { snprintf((char*)key, sizeof(key), "v%06d_%.*s", insId, (insId % 13) + 1, "abcdefghijklm"); nKey = (int)strlen((char*)key); nVal = 35 + (step % 60); }
            aPresent[insId] = 1; aValLen[insId] = nVal; aValByte[insId] = (u8)((step * 29) & 0xff);
            if( nVal > 0 ) memset(val, aValByte[insId], (size_t)nVal);
            rc = prollyMutMapInsert(&mm, key, nKey, insId, val, nVal);
          }
        }
      }

      memset(&mut, 0, sizeof(mut));
      mut.pStore = &cs;
      mut.pCache = &cache;
      mut.oldRoot = curRoot;
      mut.pEdits = &mm;
      mut.flags = flags;
      if( rc == SQLITE_OK ) rc = prollyMutateFlush(&mut);
      check("local_win: flush ok", rc==SQLITE_OK);
      curRoot = mut.newRoot;
      prollyMutMapFree(&mm);

      /* Compare every 3rd step (plus final step) against full canonical rebuild */
      if( (step % 3) == 0 || step == 119 ){
        rc = prollyChunkerInitWithCache(&ch, &cs, &cache, flags);
        for(i = 1; i < 4200 && rc == SQLITE_OK; i++){
          if( !aPresent[i] ) continue;
          if( shape == 0 ){ prollyEncodeIntKey(i, key); nKey = 8; }
          else if( shape == 1 ){ snprintf((char*)key, sizeof(key), "k%08d_%024d", i, i); nKey = 34; }
          else { snprintf((char*)key, sizeof(key), "v%06d_%.*s", i, (i % 13) + 1, "abcdefghijklm"); nKey = (int)strlen((char*)key); }
          nVal = aValLen[i];
          if( nVal > 0 ) memset(val, aValByte[i], (size_t)nVal);
          rc = prollyChunkerAdd(&ch, key, nKey, val, nVal);
        }
        if( rc == SQLITE_OK ) rc = prollyChunkerFinish(&ch);
        prollyChunkerGetRoot(&ch, &refRoot);
        prollyChunkerFree(&ch);
        check("local_win: root bit-identical to canonical chunker",
              rc==SQLITE_OK && prollyHashCompare(&curRoot, &refRoot)==0);
      }
    }

    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
  }
}

static void checkTrustedMatchesParse(const char *zTag, const u8 *pData, int nData){
  ProllyNode a, b;
  int rc = prollyNodeParseSparse(&a, pData, nData, nData);
  check(zTag, rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  prollyNodeInitFromTrusted(&b, pData, nData);
  check(zTag,
        a.nData==b.nData && a.nDataPhys==b.nDataPhys && a.nValuePrefix==b.nValuePrefix
        && a.level==b.level && a.flags==b.flags && a.nItems==b.nItems
        && a.fixedKeyLen==b.fixedKeyLen && a.commonPrefixLen==b.commonPrefixLen
        && a.minKeyLen==b.minKeyLen && a.pKeyOff==b.pKeyOff && a.pValOff==b.pValOff
        && a.pKeyData==b.pKeyData && a.pValData==b.pValData
        && a.pSubtreeCounts==b.pSubtreeCounts);
}

static void test_direct_bulk_trusted_init_and_flush_many(void){
  /* 1. prollyNodeBuilderFinishInto + prollyNodeInitFromTrusted equivalence. */
  {
    int mode;
    for(mode=0; mode<4; mode++){
      ProllyNodeBuilder b;
      u8 flags = (mode & 1) ? PROLLY_NODE_BLOBKEY : PROLLY_NODE_INTKEY;
      u8 lvl = (mode & 2) ? 1 : 0;
      u8 *pRef = 0, *pInto = 0;
      int nRef = 0, nPhys = 0, nTot = 0, i;
      prollyNodeBuilderInit(&b, lvl, flags);
      for(i=0; i<40; i++){
        u8 k[24], v[32];
        int nK, nV;
        if( flags==PROLLY_NODE_INTKEY ){
          encodeIntKey(i * 3 + 1, k); nK = 8;
        }else{
          nK = (mode==3) ? (10 + (i % 7)) : 12;
          memset(k, 'x', (size_t)nK);
          k[4] = (u8)('a' + (i / 10)); k[5] = (u8)('0' + (i % 10));
        }
        memset(v, (u8)(i + 1), sizeof(v));
        nV = lvl ? PROLLY_HASH_SIZE : 20;
        if( lvl ){
          check("trusted_add_int", prollyNodeBuilderAddWithCount(&b, k, nK, v, nV, (u64)(i+1))==SQLITE_OK);
        }else{
          check("trusted_add_leaf", prollyNodeBuilderAdd(&b, k, nK, v, nV)==SQLITE_OK);
        }
      }
      check("trusted_size", prollyNodeBuilderSize(&b, &nPhys, &nTot)==SQLITE_OK);
      pInto = (u8*)sqlite3_malloc(nPhys + PROLLY_NODE_BUFFER_SLOP);
      check("trusted_alloc", pInto!=0);
      prollyNodeBuilderFinishInto(&b, pInto);
      memset(pInto + nPhys, 0, PROLLY_NODE_BUFFER_SLOP);
      check("trusted_ref", prollyNodeBuilderFinish(&b, &pRef, &nRef)==SQLITE_OK);
      check("trusted_bytes_eq", nRef==nPhys && memcmp(pRef, pInto, (size_t)nRef)==0);
      checkTrustedMatchesParse("trusted_parse_eq", pInto, nPhys);
      sqlite3_free(pInto); sqlite3_free(pRef);
      prollyNodeBuilderFree(&b);
    }
  }

  /* 2. prollyChunkerBuildFromEditsDirect root equivalence (INTKEY & BLOBKEY, single & multi-leaf). */
  {
    int tc;
    for(tc=0; tc<4; tc++){
      ChunkStore cs;
      ProllyCache cache;
      ProllyMutMap mm;
      ProllyChunker refCh;
      ProllyHash directRoot, refRoot;
      u8 flags = (tc & 1) ? PROLLY_NODE_BLOBKEY : PROLLY_NODE_INTKEY;
      int nRows = (tc < 2) ? 1200 : 5;
      int i, rc;
      check("direct_bulk open", chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
      check("direct_bulk cache", prollyCacheInit(&cache, 4*1024*1024)==SQLITE_OK);
      check("direct_bulk mm", prollyMutMapInitMode(&mm, flags==PROLLY_NODE_INTKEY, 0)==SQLITE_OK);
      check("direct_bulk refch", prollyChunkerInitWithCache(&refCh, &cs, &cache, flags)==SQLITE_OK);
      for(i=0; i<nRows; i++){
        u8 k[20], v[48];
        int nK;
        memset(v, (u8)('A' + (i % 26)), sizeof(v));
        if( flags==PROLLY_NODE_INTKEY ){
          rc = prollyMutMapInsert(&mm, 0, 0, i + 1, v, (int)sizeof(v));
        }else{
          nK = 10 + (i % 5);
          memset(k, 'k', (size_t)nK);
          k[0] = (u8)((i >> 8) & 0xff); k[1] = (u8)(i & 0xff);
          rc = prollyMutMapInsert(&mm, k, nK, 0, v, (int)sizeof(v));
        }
        check("direct_bulk mm_ins", rc==SQLITE_OK);
        check("direct_bulk ref_add",
              prollyChunkerAdd(&refCh, mm.aEntries[i].pKey, mm.aEntries[i].nKey,
                               mm.aEntries[i].pVal, mm.aEntries[i].nVal)==SQLITE_OK);
      }
      check("direct_bulk order", prollyMutMapEnsureOrder(&mm)==SQLITE_OK && mm.orderIdentity==1);
      check("direct_bulk ref_fin", prollyChunkerFinish(&refCh)==SQLITE_OK);
      prollyChunkerGetRoot(&refCh, &refRoot);
      prollyChunkerFree(&refCh);

      rc = prollyChunkerBuildFromEditsDirect(&cs, &cache, flags, &mm, &directRoot);
      check("direct_bulk run", rc==SQLITE_OK);
      check("direct_bulk root_eq", prollyHashCompare(&directRoot, &refRoot)==0);
      prollyMutMapFree(&mm);
      prollyCacheFree(&cache);
      chunkStoreClose(&cs);
    }
  }

  /* 3. prollyMutateFlushMany cross-table level-synchronous equivalence vs serial prollyMutateFlush. */
  {
    ChunkStore csA, csB;
    ProllyCache caA, caB;
    ProllyHash rA[3], rB[3];
    u8 aFlags[3] = { PROLLY_NODE_INTKEY, PROLLY_NODE_BLOBKEY, PROLLY_NODE_BLOBKEY };
    int t, i, round, nBatchHits = 0;
    u32 rng = 0x12345678u;

    check("fmulti openA", chunkStoreOpen(&csA, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    check("fmulti openB", chunkStoreOpen(&csB, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    check("fmulti caA", prollyCacheInit(&caA, 4*1024*1024)==SQLITE_OK);
    check("fmulti caB", prollyCacheInit(&caB, 4*1024*1024)==SQLITE_OK);

    for(t=0; t<3; t++){
      ProllyChunker chA, chB;
      check("fmulti chA", prollyChunkerInitWithCache(&chA, &csA, &caA, aFlags[t])==SQLITE_OK);
      check("fmulti chB", prollyChunkerInitWithCache(&chB, &csB, &caB, aFlags[t])==SQLITE_OK);
      for(i=0; i<800; i++){
        u8 k[16], v[40];
        int nK = (t==0) ? 8 : 12, nV = (t==0) ? 40 : 0;
        if( t==0 ) encodeIntKey((i + 1) * 2, k);
        else{
          memset(k, 'a' + t, 12);
          k[0] = (u8)((i >> 8) & 0xff); k[1] = (u8)(i & 0xff);
          k[2] = (u8)((i * 7) & 0xff);
        }
        memset(v, (u8)('0' + (i % 10)), sizeof(v));
        check("fmulti seedA", prollyChunkerAdd(&chA, k, nK, nV ? v : 0, nV)==SQLITE_OK);
        check("fmulti seedB", prollyChunkerAdd(&chB, k, nK, nV ? v : 0, nV)==SQLITE_OK);
      }
      check("fmulti finA", prollyChunkerFinish(&chA)==SQLITE_OK);
      check("fmulti finB", prollyChunkerFinish(&chB)==SQLITE_OK);
      prollyChunkerGetRoot(&chA, &rA[t]); prollyChunkerGetRoot(&chB, &rB[t]);
      prollyChunkerFree(&chA); prollyChunkerFree(&chB);
      check("fmulti seed_eq", prollyHashCompare(&rA[t], &rB[t])==0);
    }

    for(round=0; round<40; round++){
      ProllyMutMap mmA[3], mmB[3];
      ProllyMutator mB[3];
      u8 aDone[3];
      for(t=0; t<3; t++){
        int id, id2;
        u8 k[16], k2[16], v[44];
        rng = rng * 1664525u + 1013904223u;
        id = (int)(rng % 790) + 1;
        rng = rng * 1664525u + 1013904223u;
        id2 = (int)(rng % 790) + 1;
        if( id2==id ) id2 = (id + 17) % 790 + 1;
        check("fmulti mmA", prollyMutMapInit(&mmA[t], t==0)==SQLITE_OK);
        check("fmulti mmB", prollyMutMapInit(&mmB[t], t==0)==SQLITE_OK);
        if( t==0 ){
          int nV = (round % 5 == 0) ? 44 : 40;
          i64 ik = (round % 4 == 1) ? (i64)(1602 + round * 2) : (i64)(id * 2);
          memset(v, (u8)('A' + (round % 26)), (size_t)nV);
          check("fmulti ed0A", prollyMutMapInsert(&mmA[0], 0, 0, ik, v, nV)==SQLITE_OK);
          check("fmulti ed0B", prollyMutMapInsert(&mmB[0], 0, 0, ik, v, nV)==SQLITE_OK);
        }else{
          memset(k, 'a' + t, 12);
          k[0] = (u8)((id >> 8) & 0xff); k[1] = (u8)(id & 0xff); k[2] = (u8)((id * 7) & 0xff);
          memset(k2, 'a' + t, 12);
          k2[0] = (u8)((id2 >> 8) & 0xff); k2[1] = (u8)(id2 & 0xff); k2[2] = (u8)(round & 0xff);
          if( round % 3 == 0 ){
            /* 1-edit insert */
            check("fmulti edIA", prollyMutMapInsert(&mmA[t], k2, 12, 0, 0, 0)==SQLITE_OK);
            check("fmulti edIB", prollyMutMapInsert(&mmB[t], k2, 12, 0, 0, 0)==SQLITE_OK);
          }else{
            /* 2-edit del + ins (hits both distinct-leaf and same-leaf cases) */
            check("fmulti edDA", prollyMutMapDelete(&mmA[t], k, 12, 0)==SQLITE_OK);
            check("fmulti edDB", prollyMutMapDelete(&mmB[t], k, 12, 0)==SQLITE_OK);
            check("fmulti edIA2", prollyMutMapInsert(&mmA[t], k2, 12, 0, 0, 0)==SQLITE_OK);
            check("fmulti edIB2", prollyMutMapInsert(&mmB[t], k2, 12, 0, 0, 0)==SQLITE_OK);
          }
        }
        check("fmulti ordA", prollyMutMapEnsureOrder(&mmA[t])==SQLITE_OK);
        check("fmulti ordB", prollyMutMapEnsureOrder(&mmB[t])==SQLITE_OK);
        {
          ProllyMutator mA;
          memset(&mA, 0, sizeof(mA));
          mA.pStore = &csA; mA.pCache = &caA; mA.oldRoot = rA[t];
          mA.pEdits = &mmA[t]; mA.flags = aFlags[t];
          check("fmulti flushA", prollyMutateFlush(&mA)==SQLITE_OK);
          rA[t] = mA.newRoot;
        }
        memset(&mB[t], 0, sizeof(mB[t]));
        mB[t].pStore = &csB; mB[t].pCache = &caB; mB[t].oldRoot = rB[t];
        mB[t].pEdits = &mmB[t]; mB[t].flags = aFlags[t];
      }
      check("fmulti flushMany", prollyMutateFlushMany(mB, 3, aDone)==SQLITE_OK);
      for(t=0; t<3; t++){
        if( aDone[t] ){
          rB[t] = mB[t].newRoot; nBatchHits++;
        }else{
          check("fmulti fallbackB", prollyMutateFlush(&mB[t])==SQLITE_OK);
          rB[t] = mB[t].newRoot;
        }
        check("fmulti root_eq", prollyHashCompare(&rA[t], &rB[t])==0);
        prollyMutMapFree(&mmA[t]); prollyMutMapFree(&mmB[t]);
      }
    }
    check("fmulti batch_hit_count", nBatchHits>=60);
    prollyCacheFree(&caA); prollyCacheFree(&caB);
    chunkStoreClose(&csA); chunkStoreClose(&csB);
  }
}

static void test_simd_xxh32_and_weibull_window4(void){
  u8 aBuf[4][140];
  static const u32 aSeeds[] = {0u, 1u, 0x12345678u, 0xdeadbeefu};
  int nBadSame = 0, nBadMixed = 0, nBadWin = 0, nBadFast = 0;
  int i, len, si, align;
  for(i=0; i<4; i++){
    int j;
    for(j=0; j<140; j++) aBuf[i][j] = (u8)((i * 53 + j * 37 + 19) & 0xff);
  }
  for(si=0; si<4; si++){
    for(align=0; align<4; align++){
      for(len=1; len<=128; len++){
        u32 aGot[4];
        prollyXXH32x4SameLen(aBuf[0]+align, aBuf[1]+align, aBuf[2]+align,
                             aBuf[3]+align, len, aSeeds[si], aGot);
        for(i=0; i<4; i++){
          u32 want = prollyXXH32(aBuf[i]+align, len, aSeeds[si]);
          if( aGot[i]!=want ) nBadSame++;
        }
      }
    }
  }
  check("prollyXXH32x4SameLen matches scalar across len 1..128, 4 seeds, 4 alignments",
        nBadSame==0);

  for(si=0; si<4; si++){
    int base;
    for(base=16; base<=80; base+=16){
      int d0, d1, d2, d3;
      for(d0=0; d0<16; d0+=3){
        for(d1=0; d1<16; d1+=5){
          d2 = (d0 + d1 + 1) & 15;
          d3 = (d0 * 3 + 7) & 15;
          {
            u32 aGot[4];
            int n0 = base + d0, n1 = base + d1, n2 = base + d2, n3 = base + d3;
            prollyXXH32x4Mixed16(aBuf[0]+1, n0, aBuf[1]+2, n1,
                                 aBuf[2]+3, n2, aBuf[3]+0, n3, aSeeds[si], aGot);
            if( aGot[0]!=prollyXXH32(aBuf[0]+1, n0, aSeeds[si])
             || aGot[1]!=prollyXXH32(aBuf[1]+2, n1, aSeeds[si])
             || aGot[2]!=prollyXXH32(aBuf[2]+3, n2, aSeeds[si])
             || aGot[3]!=prollyXXH32(aBuf[3]+0, n3, aSeeds[si]) ){
              nBadMixed++;
            }
          }
        }
      }
    }
  }
  check("prollyXXH32x4Mixed16 matches scalar across all stripe buckets", nBadMixed==0);

#if defined(__GNUC__) || defined(__clang__)
  /* Verify conservative 4-key Weibull window never skips any true boundary. */
  prollyChunkerEnsureWeibull();
  {
    i64 s0;
    for(s0=512; s0<=PROLLY_CHUNK_MAX - 256; s0+=73){
      int sz = 24 + (int)(s0 % 40);
      double w0 = prollyWeibullTable[s0];
      double w4 = prollyWeibullTable[s0 + (i64)sz * 4];
      double dMin = 1.0 - w4;
      u32 aTest[6];
      int t;
      aTest[0] = 0u; aTest[1] = 1u; aTest[2] = 0x10000000u;
      aTest[3] = 0x7fffffffu; aTest[4] = 0xffffffffu;
      aTest[5] = (dMin > 0.0 && ((w4 - w0) / dMin) < 1.0)
                 ? (u32)(((w4 - w0) / dMin) * 4294967295.0) : 0u;
      for(t=0; t<6; t++){
        if( prollyChunkerWeibullSkip4(w0, w4, aTest[t]) ){
          int m;
          for(m=0; m<4; m++){
            if( prollyWeibullCheck(s0 + (i64)(m + 1) * sz, sz, aTest[t]) ){
              nBadWin++;
            }
          }
        }
      }
    }
  }
  check("prollyChunkerWeibullSkip4 never skips a true boundary", nBadWin==0);
#endif

  /* Verify prollyLeafInsertKeepsShapeFast matches prollyNodeHasSameChunkShape
  ** on valid fixed-key, mixed-key (blobpk), non-zero-val, and 1-item oversize leaves. */
  {
    int mode;
    for(mode=0; mode<4; mode++){
      ProllyNodeBuilder b;
      ProllyNode leaf;
      u8 *pLeafData = 0; int nLeafData = 0;
      int nMax = (mode==3) ? 1 : 90, nCnt = 0;
      i64 nCum = 0;
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
      for(i=0; i<nMax; i++){
        u8 kb[64], vb[64];
        int nK = (mode==0) ? 18 : (mode==1 ? (41 + (i % 3)) : 24);
        int nV = (mode==2) ? 40 : (mode==3 ? 40 : 0);
        i64 sz = (i64)nK + (i64)nV + 8;
        memset(kb, 'a' + (i % 26), (size_t)nK);
        kb[0] = (u8)(i >> 8); kb[1] = (u8)(i & 0xff);
        memset(vb, 'v', (size_t)nV);
        nCum += sz;
        check("fastshape: add", prollyNodeBuilderAdd(&b, kb, nK, vb, nV)==SQLITE_OK);
        nCnt++;
        if( nCnt>1 && (nCum>=PROLLY_CHUNK_MAX
            || (nCum>=PROLLY_CHUNK_MIN
                && prollyWeibullCheck(nCum, sz, prollyXXH32(kb, nK, 0)))) ){
          break;
        }
      }
      check("fastshape: fin", prollyNodeBuilderFinish(&b, &pLeafData, &nLeafData)==SQLITE_OK);
      prollyNodeBuilderFree(&b);
      check("fastshape: parse", prollyNodeParse(&leaf, pLeafData, nLeafData)==SQLITE_OK);
      check("fastshape: base valid", prollyNodeHasSameChunkShape(&leaf, 0)==1);
      for(i=0; i<nCnt; i += (nCnt>10 ? 3 : 1)){
        u8 insK[64];
        int nInsK = (mode==0) ? 18 : (mode==1 ? 42 : 24);
        int nInsV = (mode==3) ? PROLLY_CHUNK_MAX : (mode==2 ? 40 : 0);
        int req;
        memset(insK, 'z', (size_t)nInsK);
        insK[0] = (u8)(i >> 8); insK[1] = (u8)(i & 0xff); insK[2] = 0x7f;
        for(req=0; req<=1; req++){
          ProllyNodeBuilder b2;
          ProllyNode edited;
          u8 *pEd = 0; int nEd = 0, j;
          int got = prollyLeafInsertKeepsShapeFast(&leaf, i, insK, nInsK, nInsV, req);
          prollyNodeBuilderInit(&b2, 0, PROLLY_NODE_BLOBKEY);
          for(j=0; j<nCnt; j++){
            const u8 *pk, *pv; int nk, nv;
            if( j==i ){
              u8 *pBigV = nInsV>0 ? (u8*)sqlite3_malloc(nInsV) : 0;
              if( pBigV ) memset(pBigV, 'x', (size_t)nInsV);
              check("fastshape: add ins", prollyNodeBuilderAdd(&b2, insK, nInsK, pBigV, nInsV)==SQLITE_OK);
              sqlite3_free(pBigV);
            }
            prollyNodeKey(&leaf, j, &pk, &nk);
            prollyNodeValue(&leaf, j, &pv, &nv);
            check("fastshape: add orig", prollyNodeBuilderAdd(&b2, pk, nk, pv, nv)==SQLITE_OK);
          }
          check("fastshape: fin ed", prollyNodeBuilderFinish(&b2, &pEd, &nEd)==SQLITE_OK);
          prollyNodeBuilderFree(&b2);
          check("fastshape: parse ed", prollyNodeParse(&edited, pEd, nEd)==SQLITE_OK);
          if( got != prollyNodeHasSameChunkShape(&edited, req) ) nBadFast++;
          sqlite3_free(pEd);
        }
      }
      sqlite3_free(pLeafData);
    }
  }
  check("prollyLeafInsertKeepsShapeFast matches prollyNodeHasSameChunkShape", nBadFast==0);
}

static void verifyCanonicalRoot(
  const char *zTag, ChunkStore *pCs, ProllyCache *pCache,
  const ProllyHash *pRoot, u8 flags
){
  ProllyCursor cur;
  ProllyChunker ch;
  ProllyHash refRoot;
  int res = 0, rc;
  prollyCursorInit(&cur, pCs, pCache, pRoot, flags);
  check(zTag, prollyChunkerInitWithCache(&ch, pCs, pCache, flags)==SQLITE_OK);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pK, *pV;
    int nK, nV;
    prollyCursorKey(&cur, &pK, &nK);
    prollyCursorValue(&cur, &pV, &nV);
    rc = prollyChunkerAdd(&ch, pK, nK, pV, nV);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&ch);
  prollyChunkerGetRoot(&ch, &refRoot);
  prollyChunkerFree(&ch);
  check(zTag, rc==SQLITE_OK && prollyHashCompare(pRoot, &refRoot)==0);
}

/* Verify: (1) >256-CV leaf batches retain aChunkCV on every >1KB leaf,
** (2) level-1 root deferred patched L1 resolves canonically,
** (3) level>=2 bulk streamingMerge (nEntries>=1024, bNoLeafCache=1) with
**     variable-length value edits + inserts/deletes + batched patched L1s
**     produces 100% bit-identical Merkle roots and caches patched L1 CVs. */
static void test_cv_pool_bulk_streaming_and_batched_l1(void){
  /* 1. Large leaf batch (>256 CVs) retains aChunkCV on all >1KB leaves. */
  {
    ChunkStore cs;
    ProllyCache cache;
    ProllyMutMap mm;
    ProllyHash root;
    ProllyCacheEntry *pRootE = 0;
    u8 key[8], val[200];
    int i, nChecked = 0, nMissingCV = 0;

    check("cv_pool: open cs", chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    check("cv_pool: init cache", prollyCacheInit(&cache, 32*1024*1024)==SQLITE_OK);
    check("cv_pool: init mm", prollyMutMapInit(&mm, 1)==SQLITE_OK);
    for(i=0; i<6000; i++){
      prollyEncodeIntKey(i, key);
      memset(val, (u8)(i & 0xff), sizeof(val));
      check("cv_pool: ins", prollyMutMapInsert(&mm, key, 8, i, val, sizeof(val))==SQLITE_OK);
    }
    check("cv_pool: order", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
    check("cv_pool: buildDirect",
          prollyChunkerBuildFromEditsDirect(&cs, &cache, PROLLY_NODE_INTKEY, &mm, &root)==SQLITE_OK);
    prollyMutMapFree(&mm);

    pRootE = prollyCacheGet(&cache, &root);
    check("cv_pool: root cached level>=2", pRootE!=0 && pRootE->node.level>=2);
    if( pRootE ){
      int k;
      for(k=0; k<(int)pRootE->node.nItems; k++){
        ProllyHash h1;
        ProllyCacheEntry *pE1;
        prollyNodeChildHash(&pRootE->node, k, &h1);
        pE1 = prollyCacheGet(&cache, &h1);
        if( !pE1 ) continue;
        if( pE1->node.level==1 ){
          int m;
          for(m=0; m<(int)pE1->node.nItems; m++){
            ProllyHash h0;
            ProllyCacheEntry *pE0;
            prollyNodeChildHash(&pE1->node, m, &h0);
            pE0 = prollyCacheGet(&cache, &h0);
            if( pE0 && pE0->node.nData>1024 ){
              int expect = (pE0->node.nData + 1023) >> 10;
              nChecked++;
              if( !pE0->aChunkCV || (int)pE0->nChunkCV!=expect ) nMissingCV++;
            }
            if( pE0 ) prollyCacheRelease(&cache, pE0);
          }
        }
        prollyCacheRelease(&cache, pE1);
      }
      prollyCacheRelease(&cache, pRootE);
    }
    check("cv_pool: checked >100 leaves and 0 dropped CVs", nChecked>100 && nMissingCV==0);

    /* 2. Bulk variable-length replace via streamingMerge (nEntries>=1024, bNoLeafCache=1)
    ** + batched patched L1s. */
    {
      ProllyMutMap mm2;
      ProllyMutator mut;
      u8 vVar[220];
      check("bulk_l1: init mm2", prollyMutMapInit(&mm2, 1)==SQLITE_OK);
      for(i=0; i<6000; i+=3){
        int nV = (i % 2==0) ? 201 : 199;
        prollyEncodeIntKey(i, key);
        memset(vVar, (u8)((i + 7) & 0xff), (size_t)nV);
        check("bulk_l1: ins2", prollyMutMapInsert(&mm2, key, 8, i, vVar, nV)==SQLITE_OK);
      }
      memset(&mut, 0, sizeof(mut));
      mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root;
      mut.pEdits = &mm2; mut.flags = PROLLY_NODE_INTKEY;
      check("bulk_l1: flush var-len", prollyMutateFlush(&mut)==SQLITE_OK);
      prollyMutMapFree(&mm2);
      verifyCanonicalRoot("bulk_l1: canonical after var-len bulk merge",
                          &cs, &cache, &mut.newRoot, PROLLY_NODE_INTKEY);
      /* Verify patched L1 nodes cached with valid CVs. */
      pRootE = prollyCacheGet(&cache, &mut.newRoot);
      if( pRootE && pRootE->node.level==2 ){
        int k, nL1CV = 0;
        for(k=0; k<(int)pRootE->node.nItems; k++){
          ProllyHash h1;
          ProllyCacheEntry *pE1;
          prollyNodeChildHash(&pRootE->node, k, &h1);
          pE1 = prollyCacheGet(&cache, &h1);
          if( pE1 ){
            if( pE1->node.nData<=1024 || pE1->aChunkCV!=0 ) nL1CV++;
            prollyCacheRelease(&cache, pE1);
          }
        }
        check("bulk_l1: patched L1s cached with CVs", nL1CV==(int)pRootE->node.nItems);
      }
      if( pRootE ) prollyCacheRelease(&cache, pRootE);
      root = mut.newRoot;
    }

    /* 3. Mixed bulk streamingMerge (var-len replace + deletes + inserts, nEntries > 1024)
    ** exercising both patched-L1 batching AND abort-to-mergeLeaf transitions. */
    {
      ProllyMutMap mm3;
      ProllyMutator mut;
      u8 vVar[220];
      check("bulk_mix: init mm3", prollyMutMapInit(&mm3, 1)==SQLITE_OK);
      for(i=0; i<6000; i+=3){
        prollyEncodeIntKey(i, key);
        if( i % 99 == 0 ){
          check("bulk_mix: del", prollyMutMapDelete(&mm3, key, 8, i)==SQLITE_OK);
        }else{
          int nV = (i % 5==0) ? 202 : 198;
          memset(vVar, (u8)((i + 19) & 0xff), (size_t)nV);
          check("bulk_mix: rep", prollyMutMapInsert(&mm3, key, 8, i, vVar, nV)==SQLITE_OK);
        }
      }
      for(i=6000; i<6200; i++){
        prollyEncodeIntKey(i, key);
        memset(vVar, (u8)(i & 0xff), 200);
        check("bulk_mix: newins", prollyMutMapInsert(&mm3, key, 8, i, vVar, 200)==SQLITE_OK);
      }
      memset(&mut, 0, sizeof(mut));
      mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root;
      mut.pEdits = &mm3; mut.flags = PROLLY_NODE_INTKEY;
      check("bulk_mix: flush mixed", prollyMutateFlush(&mut)==SQLITE_OK);
      prollyMutMapFree(&mm3);
      verifyCanonicalRoot("bulk_mix: canonical after mixed bulk merge",
                          &cs, &cache, &mut.newRoot, PROLLY_NODE_INTKEY);
    }

    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
  }

  /* 4. Single-L1 root (level==1) patched L1 -> canonicalRootFromSingleChild resolution. */
  {
    ChunkStore cs;
    ProllyCache cache;
    ProllyChunker ch;
    ProllyHash root0;
    ProllyMutMap mm;
    ProllyMutator mut;
    ProllyCacheEntry *pRootE;
    u8 key[8], val[120];
    int i;

    check("l1_root: open cs", chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    check("l1_root: init cache", prollyCacheInit(&cache, 4*1024*1024)==SQLITE_OK);
    check("l1_root: init ch", prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_INTKEY)==SQLITE_OK);
    for(i=0; i<300; i++){
      prollyEncodeIntKey(i, key);
      memset(val, (u8)(i & 0xff), 100);
      check("l1_root: add", prollyChunkerAdd(&ch, key, 8, val, 100)==SQLITE_OK);
    }
    check("l1_root: fin", prollyChunkerFinish(&ch)==SQLITE_OK);
    prollyChunkerGetRoot(&ch, &root0);
    prollyChunkerFree(&ch);
    pRootE = prollyCacheGet(&cache, &root0);
    check("l1_root: is level 1", pRootE!=0 && pRootE->node.level==1);
    if( pRootE ) prollyCacheRelease(&cache, pRootE);

    check("l1_root: init mm", prollyMutMapInit(&mm, 1)==SQLITE_OK);
    for(i=10; i<300; i+=25){
      prollyEncodeIntKey(i, key);
      memset(val, (u8)((i + 3) & 0xff), 101);
      check("l1_root: ins", prollyMutMapInsert(&mm, key, 8, i, val, 101)==SQLITE_OK);
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root0;
    mut.pEdits = &mm; mut.flags = PROLLY_NODE_INTKEY;
    check("l1_root: flush", prollyMutateFlush(&mut)==SQLITE_OK);
    prollyMutMapFree(&mm);
    verifyCanonicalRoot("l1_root: canonical after level-1 patched root",
                        &cs, &cache, &mut.newRoot, PROLLY_NODE_INTKEY);
    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
  }
}

static void verifyCanonicalAndCheck(
  const char *zTag, ChunkStore *pCs, ProllyCache *pCache,
  const ProllyHash *pRoot, u8 flags, u64 expectedRows
){
  char *zErr = 0;
  u64 gotRows = 0;
  int crc = prollyCheckTree(pCs, pRoot, flags, &zErr);
  check(zTag, crc==SQLITE_OK);
  sqlite3_free(zErr);
  check(zTag, prollySubtreeCount(pCs, pCache, pRoot, &gotRows)==SQLITE_OK
              && gotRows==expectedRows);
  verifyCanonicalRoot(zTag, pCs, pCache, pRoot, flags);
}

/* Exhaustive Straddle16 XXH32 equivalence across lengths 16..128 (and SameLen/
** Inline across 0..128), plus exact-size heap allocations for ASAN OOB check. */
static void test_xxh32_straddle16_exhaustive(void){
  static const u32 aSeeds[] = { 0u, 1u, 0x12345678u, 0xdeadbeefu };
  static const int aEdge[] = {
    16, 17, 19, 20, 23, 24, 30, 31, 32, 33, 35, 36,
    46, 47, 48, 49, 63, 64, 65, 79, 80, 95, 96, 127, 128
  };
  u8 aBuf[4][144];
  int i, si, a, b, nBad = 0, nBadSame = 0, nBadExact = 0;

  for(i=0; i<4; i++){
    int j;
    for(j=0; j<144; j++){
      aBuf[i][j] = (u8)((j * 53 + i * 31 + 17) & 0xff);
    }
  }
  for(si=0; si<(int)(sizeof(aSeeds)/sizeof(aSeeds[0])); si++){
    u32 seed = aSeeds[si];
    for(a=0; a<=128; a++){
      u32 aGot[4];
      prollyXXH32x4SameLen(aBuf[0]+1, aBuf[1]+2, aBuf[2]+3, aBuf[3]+0,
                           a, seed, aGot);
      if( aGot[0]!=prollyXXH32(aBuf[0]+1, a, seed)
       || aGot[1]!=prollyXXH32(aBuf[1]+2, a, seed)
       || aGot[2]!=prollyXXH32(aBuf[2]+3, a, seed)
       || aGot[3]!=prollyXXH32(aBuf[3]+0, a, seed)
       || prollyXXH32Inline(aBuf[0]+1, a, seed)!=aGot[0] ){
        nBadSame++;
      }
    }
    for(a=0; a<(int)(sizeof(aEdge)/sizeof(aEdge[0])); a++){
      for(b=0; b<(int)(sizeof(aEdge)/sizeof(aEdge[0])); b++){
        int n0 = aEdge[a], n1 = aEdge[b];
        int n2 = aEdge[(a + b) % (int)(sizeof(aEdge)/sizeof(aEdge[0]))];
        int n3 = aEdge[(a * 3 + b + 5) % (int)(sizeof(aEdge)/sizeof(aEdge[0]))];
        u32 aGot[4];
        prollyXXH32x4Straddle16(aBuf[0]+1, n0, aBuf[1]+2, n1,
                                aBuf[2]+3, n2, aBuf[3]+0, n3, seed, aGot);
        if( aGot[0]!=prollyXXH32(aBuf[0]+1, n0, seed)
         || aGot[1]!=prollyXXH32(aBuf[1]+2, n1, seed)
         || aGot[2]!=prollyXXH32(aBuf[2]+3, n2, seed)
         || aGot[3]!=prollyXXH32(aBuf[3]+0, n3, seed) ){
          nBad++;
        }
      }
    }
  }
  /* Exact-sized heap buffers so ASAN catches any 1-byte over-read on inactive lanes. */
  for(a=16; a<=64; a+=7){
    int lens[4];
    u8 *ap[4];
    u32 aGot[4];
    lens[0] = a; lens[1] = a + 15; lens[2] = a + 16; lens[3] = a + 33;
    for(i=0; i<4; i++){
      int j;
      ap[i] = (u8*)malloc((size_t)lens[i]);
      check("straddle16: malloc", ap[i]!=0);
      for(j=0; j<lens[i]; j++) ap[i][j] = (u8)((j * 19 + i * 7 + a) & 0xff);
    }
    prollyXXH32x4Straddle16(ap[0], lens[0], ap[1], lens[1],
                            ap[2], lens[2], ap[3], lens[3], 0, aGot);
    for(i=0; i<4; i++){
      if( aGot[i]!=prollyXXH32(ap[i], lens[i], 0) ) nBadExact++;
      free(ap[i]);
    }
  }
  check("xxh32 SameLen/Inline exact 0..128", nBadSame==0);
  check("xxh32 Straddle16 exact across 16..128 stripe boundaries", nBad==0);
  check("xxh32 Straddle16 ASAN exact-heap bounds safe", nBadExact==0);
}

/* Verify Weibull shrink-run skip canonical bit-identity across <=8192 and >8192
** leaves, fixed & variable keys, zero-val & non-zero-val leaves, and post-split
** tails inside prollyChunkerAddLeafRun. */
static void test_weibull_shrink_run_skip_equivalence(void){
  int mode;
  for(mode=0; mode<4; mode++){
    /* mode 0: fixed zero-val <=8192
    ** mode 1: var zero-val <=8192
    ** mode 2: non-zero-val with large values pushing leaves >8192
    ** mode 3: var zero-val with large keys pushing leaves >8192 */
    ChunkStore cs;
    ProllyCache cache;
    ProllyChunker ch;
    ProllyHash root0;
    ProllyMutMap mm;
    ProllyMutator mut;
    u8 key[256], val[512];
    int nRows = (mode>=2) ? 260 : 800;
    int i;
    u64 expectedRows = (u64)nRows;

    check("shrink_skip: open cs", chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    check("shrink_skip: init cache", prollyCacheInit(&cache, 8*1024*1024)==SQLITE_OK);
    check("shrink_skip: init ch", prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_BLOBKEY)==SQLITE_OK);
    for(i=0; i<nRows; i++){
      int nK = (mode==0) ? 24 : (mode==1 ? (28 + (i % 9)) : (mode==2 ? 20 : (180 + (i % 40))));
      int nV = (mode==2) ? (380 + (i % 60)) : 0;
      memset(key, (u8)('a' + (i % 23)), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[nK - 1] = (u8)((i * 7) & 0x7f);
      if( nV>0 ) memset(val, (u8)(i & 0xff), (size_t)nV);
      check("shrink_skip: add", prollyChunkerAdd(&ch, key, nK, nV>0 ? val : 0, nV)==SQLITE_OK);
    }
    check("shrink_skip: fin", prollyChunkerFinish(&ch)==SQLITE_OK);
    prollyChunkerGetRoot(&ch, &root0);
    prollyChunkerFree(&ch);

    /* Apply mixed deletes (shrink runs), balanced delete+insert (exact-offset runs),
    ** and burst inserts (growth-then-split followed by shrink tail). */
    check("shrink_skip: mm init", prollyMutMapInit(&mm, 0)==SQLITE_OK);
    for(i=0; i<nRows; i++){
      int nK = (mode==0) ? 24 : (mode==1 ? (28 + (i % 9)) : (mode==2 ? 20 : (180 + (i % 40))));
      int nV = (mode==2) ? (380 + (i % 60)) : 0;
      memset(key, (u8)('a' + (i % 23)), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[nK - 1] = (u8)((i * 7) & 0x7f);
      if( i % 11 == 2 ){
        check("shrink_skip: del", prollyMutMapDelete(&mm, key, nK, 0)==SQLITE_OK);
        expectedRows--;
      }else if( i % 17 == 5 ){
        check("shrink_skip: del bal", prollyMutMapDelete(&mm, key, nK, 0)==SQLITE_OK);
        key[2] ^= 0x33;
        if( nV>0 ) memset(val, (u8)((i + 5) & 0xff), (size_t)nV);
        check("shrink_skip: ins bal", prollyMutMapInsert(&mm, key, nK, 0, nV>0 ? val : 0, nV)==SQLITE_OK);
      }else if( i % 29 == 7 ){
        int b;
        for(b=1; b<=4; b++){
          key[2] = (u8)(0x80 + b);
          if( nV>0 ) memset(val, (u8)((i + b) & 0xff), (size_t)nV);
          check("shrink_skip: ins burst", prollyMutMapInsert(&mm, key, nK, 0, nV>0 ? val : 0, nV)==SQLITE_OK);
          expectedRows++;
        }
      }
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root0;
    mut.pEdits = &mm; mut.flags = PROLLY_NODE_BLOBKEY;
    check("shrink_skip: flush", prollyMutateFlush(&mut)==SQLITE_OK);
    prollyMutMapFree(&mm);
    verifyCanonicalAndCheck("shrink_skip: canonical & tree check",
                            &cs, &cache, &mut.newRoot, PROLLY_NODE_BLOBKEY,
                            expectedRows);
    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
  }
}

/* Verify direct zero-val k_idx leaf splice + bPatchL1 subtree count patch +
** balanced-edit dirty-chunk BLAKE3 rehash + last-key-change/split fallbacks. */
static void test_zero_val_direct_splice_and_patch_l1(void){
  int varMode;
  for(varMode=0; varMode<2; varMode++){
    ChunkStore cs;
    ProllyCache cache;
    ProllyMutMap mm;
    ProllyMutator mut;
    ProllyHash root;
    u8 key[64];
    int nRows = 4500, i;
    u64 expectedRows = (u64)nRows;

    check("zv_splice: open cs", chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    check("zv_splice: init cache", prollyCacheInit(&cache, 16*1024*1024)==SQLITE_OK);
    check("zv_splice: init build mm", prollyMutMapInit(&mm, 0)==SQLITE_OK);
    for(i=0; i<nRows; i++){
      int nK = varMode ? (24 + (i % 13)) : 28;
      memset(key, (u8)('A' + (i % 26)), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[2] = 0x40;
      key[nK - 1] = (u8)((i * 13) & 0x7f);
      check("zv_splice: build ins", prollyMutMapInsert(&mm, key, nK, 0, 0, 0)==SQLITE_OK);
    }
    check("zv_splice: order", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
    check("zv_splice: buildDirect",
          prollyChunkerBuildFromEditsDirect(&cs, &cache, PROLLY_NODE_BLOBKEY, &mm, &root)==SQLITE_OK);
    prollyMutMapFree(&mm);

    /* Phase 1: Pure inserts across many interior leaves (delta > 0 on L1 counts). */
    check("zv_splice: p1 mm", prollyMutMapInit(&mm, 0)==SQLITE_OK);
    for(i=20; i<nRows - 20; i+=37){
      int nK = varMode ? (24 + (i % 13)) : 28;
      memset(key, (u8)('A' + (i % 26)), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[2] = 0x55;
      key[nK - 1] = (u8)((i * 13) & 0x7f);
      check("zv_splice: p1 ins", prollyMutMapInsert(&mm, key, nK, 0, 0, 0)==SQLITE_OK);
      expectedRows++;
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root;
    mut.pEdits = &mm; mut.flags = PROLLY_NODE_BLOBKEY;
    check("zv_splice: p1 flush", prollyMutateFlush(&mut)==SQLITE_OK);
    prollyMutMapFree(&mm);
    root = mut.newRoot;
    verifyCanonicalAndCheck("zv_splice: p1 pure inserts canonical+counts",
                            &cs, &cache, &root, PROLLY_NODE_BLOBKEY, expectedRows);

    /* Phase 2: Pure deletes across interior leaves (delta < 0 on L1 counts) + no-ops. */
    check("zv_splice: p2 mm", prollyMutMapInit(&mm, 0)==SQLITE_OK);
    for(i=15; i<nRows - 15; i+=41){
      int nK = varMode ? (24 + (i % 13)) : 28;
      memset(key, (u8)('A' + (i % 26)), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[2] = 0x40;
      key[nK - 1] = (u8)((i * 13) & 0x7f);
      check("zv_splice: p2 del", prollyMutMapDelete(&mm, key, nK, 0)==SQLITE_OK);
      expectedRows--;
      /* Also delete an absent key (no-op). */
      key[2] = 0x66;
      check("zv_splice: p2 noop del", prollyMutMapDelete(&mm, key, nK, 0)==SQLITE_OK);
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root;
    mut.pEdits = &mm; mut.flags = PROLLY_NODE_BLOBKEY;
    check("zv_splice: p2 flush", prollyMutateFlush(&mut)==SQLITE_OK);
    prollyMutMapFree(&mm);
    root = mut.newRoot;
    verifyCanonicalAndCheck("zv_splice: p2 pure deletes canonical+counts",
                            &cs, &cache, &root, PROLLY_NODE_BLOBKEY, expectedRows);

    /* Phase 3: Balanced delete+insert pairs on the same leaves (nOut == nOld ->
    ** exercises exact dirtyMask BLAKE3 incremental rehash!). Also include an
    ** append past the rightmost key to test last-key-changed fallback! */
    check("zv_splice: p3 mm", prollyMutMapInit(&mm, 0)==SQLITE_OK);
    for(i=10; i<nRows - 10; i+=19){
      int nK, nInsK;
      if( i % 41 == 15 ) continue; /* already deleted in phase 2 */
      nK = varMode ? (24 + (i % 13)) : 28;
      nInsK = varMode ? (24 + ((i + 3) % 13)) : 28;
      memset(key, (u8)('A' + (i % 26)), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[2] = 0x40;
      key[nK - 1] = (u8)((i * 13) & 0x7f);
      check("zv_splice: p3 del", prollyMutMapDelete(&mm, key, nK, 0)==SQLITE_OK);
      memset(key, (u8)('a' + (i % 26)), (size_t)nInsK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[2] = 0x42;
      key[nInsK - 1] = (u8)((i * 17) & 0x7f);
      check("zv_splice: p3 ins", prollyMutMapInsert(&mm, key, nInsK, 0, 0, 0)==SQLITE_OK);
    }
    /* Append past rightmost key (forces last-key-changed fallback after patched siblings). */
    memset(key, 0xff, 28);
    check("zv_splice: p3 append max", prollyMutMapInsert(&mm, key, 28, 0, 0, 0)==SQLITE_OK);
    expectedRows++;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root;
    mut.pEdits = &mm; mut.flags = PROLLY_NODE_BLOBKEY;
    check("zv_splice: p3 flush", prollyMutateFlush(&mut)==SQLITE_OK);
    prollyMutMapFree(&mm);
    root = mut.newRoot;
    verifyCanonicalAndCheck("zv_splice: p3 balanced dirty-rehash + max-append",
                            &cs, &cache, &root, PROLLY_NODE_BLOBKEY, expectedRows);

    /* Phase 4: Bulk (>1024 edits, bNoLeafCache=1) mixed deletes + inserts + boundary
    ** splits exercising direct ChunkWriteSlot reserve + bPatchL1 abort with patched
    ** earlier subtree counts! */
    check("zv_splice: p4 mm", prollyMutMapInit(&mm, 0)==SQLITE_OK);
    for(i=1; i<nRows - 1; i+=3){
      int nK = varMode ? (24 + (i % 13)) : 28;
      if( i % 41 != 15 && (i < 10 || i >= nRows - 10 || (i - 10) % 19 != 0) ){
        memset(key, (u8)('A' + (i % 26)), (size_t)nK);
        key[0] = (u8)((i >> 8) & 0xff);
        key[1] = (u8)(i & 0xff);
        key[2] = 0x40;
        key[nK - 1] = (u8)((i * 13) & 0x7f);
        check("zv_splice: p4 del", prollyMutMapDelete(&mm, key, nK, 0)==SQLITE_OK);
        expectedRows--;
      }
      memset(key, (u8)('m' + (i % 13)), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[2] = 0x48;
      key[nK - 1] = (u8)((i * 29) & 0x7f);
      check("zv_splice: p4 ins", prollyMutMapInsert(&mm, key, nK, 0, 0, 0)==SQLITE_OK);
      expectedRows++;
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root;
    mut.pEdits = &mm; mut.flags = PROLLY_NODE_BLOBKEY;
    check("zv_splice: p4 flush", prollyMutateFlush(&mut)==SQLITE_OK);
    prollyMutMapFree(&mm);
    root = mut.newRoot;
    verifyCanonicalAndCheck("zv_splice: p4 bulk >1024 direct-slot + abort counts",
                            &cs, &cache, &root, PROLLY_NODE_BLOBKEY, expectedRows);

    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
  }
}

/* Verify file-backed in-place leaf-steal splice + fused prollyMutateFlushMany
** deferred local rechunk (file-backed & :memory: with active ChunkWriteBatch)
** + deferred-verify bNeedVerify / SQLITE_CORRUPT_INDEX contract. */
static void test_file_leaf_steal_and_fused_flush_many(void){
  int isMem;
  for(isMem=0; isMem<2; isMem++){
    ChunkStore cs;
    ProllyCache cache;
    ProllyMutMap mmBuild, mmTab, mmIdx;
    ProllyMutator aMut[2];
    u8 aDone[2];
    ProllyHash tabRoot, idxRoot;
    u8 val[120], key[32];
    const char *zPath = DOLTLITE_TEST_TMPDIR "/test_w9_leaf_steal_flush_many";
    int nRows = 1400, i, nPairRechunk = 0, nSingleRechunk = 0;
    u64 tabRows = (u64)nRows, idxRows = (u64)nRows;

    if( !isMem ) dlTestRemoveDb(zPath);
    check("w9_flush_many: open cs",
          chunkStoreOpen(&cs, sqlite3_vfs_find(0),
                         isMem ? ":memory:" : zPath,
                         isMem ? 0 : (SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE))==SQLITE_OK);
    check("w9_flush_many: init cache", prollyCacheInit(&cache, 8*1024*1024)==SQLITE_OK);

    /* Build primary INTKEY tree and secondary BLOBKEY zero-val tree (depth >= 1). */
    check("w9_flush_many: mm tab build", prollyMutMapInit(&mmBuild, 1)==SQLITE_OK);
    for(i=1; i<=nRows; i++){
      memset(val, (u8)(0x20 + (i % 64)), sizeof(val));
      check("w9_flush_many: tab ins", prollyMutMapInsert(&mmBuild, 0, 0, i, val, sizeof(val))==SQLITE_OK);
    }
    check("w9_flush_many: tab order", prollyMutMapEnsureOrder(&mmBuild)==SQLITE_OK);
    check("w9_flush_many: tab direct",
          prollyChunkerBuildFromEditsDirect(&cs, &cache, PROLLY_NODE_INTKEY, &mmBuild, &tabRoot)==SQLITE_OK);
    prollyMutMapFree(&mmBuild);

    check("w9_flush_many: mm idx build", prollyMutMapInit(&mmBuild, 0)==SQLITE_OK);
    for(i=1; i<=nRows; i++){
      memset(key, (u8)('a' + (i % 26)), 24);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[2] = 0x30;
      check("w9_flush_many: idx ins", prollyMutMapInsert(&mmBuild, key, 24, 0, 0, 0)==SQLITE_OK);
    }
    check("w9_flush_many: idx order", prollyMutMapEnsureOrder(&mmBuild)==SQLITE_OK);
    check("w9_flush_many: idx direct",
          prollyChunkerBuildFromEditsDirect(&cs, &cache, PROLLY_NODE_BLOBKEY, &mmBuild, &idxRoot)==SQLITE_OK);
    prollyMutMapFree(&mmBuild);
    if( !isMem ){
      check("w9_flush_many: commit initial", chunkStoreCommit(&cs)==SQLITE_OK);
    }

    /* 1. Exercise 30 paired table+index updates via prollyMutateFlushMany:
    ** includes normal leaf-steal splices AND explicit leaf-last-key deletes
    ** that force single-side local rechunk (rechunkKind==3) while aMut[0]
    ** has an active ChunkWriteBatch on :memory: or stolen leaf on file-backed. */
    for(i=0; i<30; i++){
      ProllyCursor cur;
      ProllyCacheEntry *pLeafE;
      u8 delKey[32], insKey[32];
      int nDelK = 0, res = 0, targetRow = 10 + i * 31;
      int bForceBoundary = (i % 3 == 0);
      prollyCursorInit(&cur, &cs, &cache, &idxRoot, PROLLY_NODE_BLOBKEY);
      if( bForceBoundary ){
        /* Seek to an interior key, then pick the LAST key of that leaf so
        ** !bDelKeep forces applyPairLocalRechunk inside prollyMutateFlushMany. */
        memset(delKey, (u8)('a' + (targetRow % 26)), 24);
        delKey[0] = (u8)((targetRow >> 8) & 0xff);
        delKey[1] = (u8)(targetRow & 0xff);
        delKey[2] = 0x30;
        check("w9_flush_many: seek boundary",
              prollyCursorSeekBlob(&cur, delKey, 24, &res)==SQLITE_OK && prollyCursorIsValid(&cur));
        pLeafE = cur.aLevel[cur.iLevel].pEntry;
        if( pLeafE->node.nItems > 1 && cur.iLevel >= 1 ){
          const u8 *pLastK; int nLastK;
          prollyNodeKey(&pLeafE->node, (int)pLeafE->node.nItems - 1, &pLastK, &nLastK);
          memcpy(delKey, pLastK, (size_t)nLastK);
          nDelK = nLastK;
        }
      }
      if( nDelK == 0 ){
        memset(delKey, (u8)('a' + (targetRow % 26)), 24);
        delKey[0] = (u8)((targetRow >> 8) & 0xff);
        delKey[1] = (u8)(targetRow & 0xff);
        delKey[2] = 0x30;
        nDelK = 24;
      }
      prollyCursorClose(&cur);

      /* Pick an insert key in a distant leaf (far from delKey). */
      {
        int insRow = ((targetRow + 500) % (nRows - 20)) + 10;
        memset(insKey, (u8)('A' + (i % 26)), 24);
        insKey[0] = (u8)((insRow >> 8) & 0xff);
        insKey[1] = (u8)(insRow & 0xff);
        insKey[2] = (u8)(0x31 + (i & 0x0f));
      }

      check("w9_flush_many: init mmTab", prollyMutMapInit(&mmTab, 1)==SQLITE_OK);
      memset(val, (u8)(0x60 + i), sizeof(val));
      check("w9_flush_many: mmTab upd", prollyMutMapInsert(&mmTab, 0, 0, targetRow, val, sizeof(val))==SQLITE_OK);
      check("w9_flush_many: mmTab ord", prollyMutMapEnsureOrder(&mmTab)==SQLITE_OK);

      check("w9_flush_many: init mmIdx", prollyMutMapInit(&mmIdx, 0)==SQLITE_OK);
      check("w9_flush_many: mmIdx del", prollyMutMapDelete(&mmIdx, delKey, nDelK, 0)==SQLITE_OK);
      mmIdx.aEntries[0].bNeedVerify = 1;
      mmIdx.nNeedVerify = 1;
      check("w9_flush_many: mmIdx ins", prollyMutMapInsert(&mmIdx, insKey, 24, 0, 0, 0)==SQLITE_OK);
      check("w9_flush_many: mmIdx ord", prollyMutMapEnsureOrder(&mmIdx)==SQLITE_OK);

      memset(aMut, 0, sizeof(aMut));
      aMut[0].pStore = &cs; aMut[0].pCache = &cache; aMut[0].oldRoot = tabRoot;
      aMut[0].pEdits = &mmTab; aMut[0].flags = PROLLY_NODE_INTKEY;
      aMut[1].pStore = &cs; aMut[1].pCache = &cache; aMut[1].oldRoot = idxRoot;
      aMut[1].pEdits = &mmIdx; aMut[1].flags = PROLLY_NODE_BLOBKEY;
      check("w9_flush_many: flush pair", prollyMutateFlushMany(aMut, 2, aDone)==SQLITE_OK);
      check("w9_flush_many: tab done", aDone[0]==1);
      check("w9_flush_many: verified delete cleared",
            mmIdx.aEntries[0].bNeedVerify==0 && mmIdx.nNeedVerify==0);
      tabRoot = aMut[0].newRoot;
      if( aDone[1] ){
        if( bForceBoundary ) nPairRechunk++;
        idxRoot = aMut[1].newRoot;
      }else{
        check("w9_flush_many: fallback flush idx", prollyMutateFlush(&aMut[1])==SQLITE_OK);
        idxRoot = aMut[1].newRoot;
      }
      prollyMutMapFree(&mmTab);
      prollyMutMapFree(&mmIdx);
    }
    check("w9_flush_many: fused pair local rechunk executed directly", nPairRechunk>=5);
    verifyCanonicalAndCheck("w9_flush_many: tab canonical after pairs",
                            &cs, &cache, &tabRoot, PROLLY_NODE_INTKEY, tabRows);
    verifyCanonicalAndCheck("w9_flush_many: idx canonical after pairs",
                            &cs, &cache, &idxRoot, PROLLY_NODE_BLOBKEY, idxRows);

    /* 2. Single-edit local rechunk (delete last key of interior leaf, rechunkKind==1)
    ** + rightmost append (rechunkKind==2) fused in prollyMutateFlushMany. */
    for(i=0; i<6; i++){
      ProllyCursor cur;
      ProllyCacheEntry *pLeafE;
      u8 delKey[32];
      int nDelK = 0, res = 0, seekRow = 100 + i * 150;
      memset(delKey, (u8)('a' + (seekRow % 26)), 24);
      delKey[0] = (u8)((seekRow >> 8) & 0xff);
      delKey[1] = (u8)(seekRow & 0xff);
      delKey[2] = 0x30;
      prollyCursorInit(&cur, &cs, &cache, &idxRoot, PROLLY_NODE_BLOBKEY);
      check("w9_flush_many s1: seek",
            prollyCursorSeekBlob(&cur, delKey, 24, &res)==SQLITE_OK && prollyCursorIsValid(&cur));
      pLeafE = cur.aLevel[cur.iLevel].pEntry;
      {
        const u8 *pLastK; int nLastK;
        prollyNodeKey(&pLeafE->node, (int)pLeafE->node.nItems - 1, &pLastK, &nLastK);
        memcpy(delKey, pLastK, (size_t)nLastK);
        nDelK = nLastK;
      }
      prollyCursorClose(&cur);

      check("w9_flush_many s1: mmTab", prollyMutMapInit(&mmTab, 1)==SQLITE_OK);
      memset(val, (u8)(0x90 + i), sizeof(val));
      check("w9_flush_many s1: tab append",
            prollyMutMapInsert(&mmTab, 0, 0, nRows + 1 + i, val, sizeof(val))==SQLITE_OK);
      check("w9_flush_many s1: mmTab ord", prollyMutMapEnsureOrder(&mmTab)==SQLITE_OK);
      tabRows++;

      check("w9_flush_many s1: mmIdx", prollyMutMapInit(&mmIdx, 0)==SQLITE_OK);
      check("w9_flush_many s1: idx del", prollyMutMapDelete(&mmIdx, delKey, nDelK, 0)==SQLITE_OK);
      mmIdx.aEntries[0].bNeedVerify = 1;
      mmIdx.nNeedVerify = 1;
      check("w9_flush_many s1: mmIdx ord", prollyMutMapEnsureOrder(&mmIdx)==SQLITE_OK);
      idxRows--;

      memset(aMut, 0, sizeof(aMut));
      aMut[0].pStore = &cs; aMut[0].pCache = &cache; aMut[0].oldRoot = tabRoot;
      aMut[0].pEdits = &mmTab; aMut[0].flags = PROLLY_NODE_INTKEY;
      aMut[1].pStore = &cs; aMut[1].pCache = &cache; aMut[1].oldRoot = idxRoot;
      aMut[1].pEdits = &mmIdx; aMut[1].flags = PROLLY_NODE_BLOBKEY;
      check("w9_flush_many s1: flush", prollyMutateFlushMany(aMut, 2, aDone)==SQLITE_OK);
      check("w9_flush_many s1: verify cleared",
            mmIdx.aEntries[0].bNeedVerify==0 && mmIdx.nNeedVerify==0);
      if( aDone[0] ) tabRoot = aMut[0].newRoot;
      else{ check("w9_flush_many s1: fb tab", prollyMutateFlush(&aMut[0])==SQLITE_OK); tabRoot = aMut[0].newRoot; }
      if( aDone[1] ){ nSingleRechunk++; idxRoot = aMut[1].newRoot; }
      else{ check("w9_flush_many s1: fb idx", prollyMutateFlush(&aMut[1])==SQLITE_OK); idxRoot = aMut[1].newRoot; }
      prollyMutMapFree(&mmTab);
      prollyMutMapFree(&mmIdx);
    }
    check("w9_flush_many: single-edit local rechunk fused", nSingleRechunk>=3);
    verifyCanonicalAndCheck("w9_flush_many: tab canonical after single",
                            &cs, &cache, &tabRoot, PROLLY_NODE_INTKEY, tabRows);
    verifyCanonicalAndCheck("w9_flush_many: idx canonical after single",
                            &cs, &cache, &idxRoot, PROLLY_NODE_BLOBKEY, idxRows);

    /* 3. SQLITE_CORRUPT_INDEX contract: missing delete key MUST keep bNeedVerify==1!
    ** Test both 1-edit DELETE and 2-edit DELETE+INSERT. */
    {
      u8 missingKey[24], validIns[24];
      memset(missingKey, 0x7e, sizeof(missingKey));
      memset(validIns, 0x35, sizeof(validIns));
      /* 1-edit missing delete */
      check("w9_verify: init 1", prollyMutMapInit(&mmIdx, 0)==SQLITE_OK);
      check("w9_verify: del1", prollyMutMapDelete(&mmIdx, missingKey, 24, 0)==SQLITE_OK);
      mmIdx.aEntries[0].bNeedVerify = 1; mmIdx.nNeedVerify = 1;
      check("w9_verify: ord1", prollyMutMapEnsureOrder(&mmIdx)==SQLITE_OK);
      memset(&aMut[0], 0, sizeof(aMut[0]));
      aMut[0].pStore = &cs; aMut[0].pCache = &cache; aMut[0].oldRoot = idxRoot;
      aMut[0].pEdits = &mmIdx; aMut[0].flags = PROLLY_NODE_BLOBKEY;
      check("w9_verify: flush1", prollyMutateFlushMany(aMut, 1, aDone)==SQLITE_OK);
      check("w9_verify: 1-edit missing keeps bNeedVerify",
            aDone[0]==0 && mmIdx.aEntries[0].bNeedVerify==1 && mmIdx.nNeedVerify==1);
      prollyMutMapFree(&mmIdx);

      /* 2-edit missing delete + insert */
      check("w9_verify: init 2", prollyMutMapInit(&mmIdx, 0)==SQLITE_OK);
      check("w9_verify: del2", prollyMutMapDelete(&mmIdx, missingKey, 24, 0)==SQLITE_OK);
      mmIdx.aEntries[0].bNeedVerify = 1; mmIdx.nNeedVerify = 1;
      check("w9_verify: ins2", prollyMutMapInsert(&mmIdx, validIns, 24, 0, 0, 0)==SQLITE_OK);
      check("w9_verify: ord2", prollyMutMapEnsureOrder(&mmIdx)==SQLITE_OK);
      memset(&aMut[0], 0, sizeof(aMut[0]));
      aMut[0].pStore = &cs; aMut[0].pCache = &cache; aMut[0].oldRoot = idxRoot;
      aMut[0].pEdits = &mmIdx; aMut[0].flags = PROLLY_NODE_BLOBKEY;
      check("w9_verify: flush2", prollyMutateFlushMany(aMut, 1, aDone)==SQLITE_OK);
      check("w9_verify: 2-edit missing keeps bNeedVerify",
            aDone[0]==0 && mmIdx.aEntries[0].bNeedVerify==1 && mmIdx.nNeedVerify==1);
      prollyMutMapFree(&mmIdx);

      /* 2-edit existing delete + insert past rightmost key (forces fallback aDone==0),
      ** MUST STILL clear bNeedVerify because delRes==0 proved the key exists! */
      {
        ProllyCursor cur;
        u8 existKey[32], maxKey[24];
        int nExistK = 0, res = 0;
        prollyCursorInit(&cur, &cs, &cache, &idxRoot, PROLLY_NODE_BLOBKEY);
        check("w9_verify: first", prollyCursorFirst(&cur, &res)==SQLITE_OK && prollyCursorIsValid(&cur));
        {
          const u8 *pK;
          prollyCursorKey(&cur, &pK, &nExistK);
          memcpy(existKey, pK, (size_t)nExistK);
        }
        prollyCursorClose(&cur);
        memset(maxKey, 0xff, sizeof(maxKey));
        check("w9_verify: init 3", prollyMutMapInit(&mmIdx, 0)==SQLITE_OK);
        check("w9_verify: del3", prollyMutMapDelete(&mmIdx, existKey, nExistK, 0)==SQLITE_OK);
        mmIdx.aEntries[0].bNeedVerify = 1; mmIdx.nNeedVerify = 1;
        check("w9_verify: ins3 max", prollyMutMapInsert(&mmIdx, maxKey, 24, 0, 0, 0)==SQLITE_OK);
        check("w9_verify: ord3", prollyMutMapEnsureOrder(&mmIdx)==SQLITE_OK);
        memset(&aMut[0], 0, sizeof(aMut[0]));
        aMut[0].pStore = &cs; aMut[0].pCache = &cache; aMut[0].oldRoot = idxRoot;
        aMut[0].pEdits = &mmIdx; aMut[0].flags = PROLLY_NODE_BLOBKEY;
        check("w9_verify: flush3", prollyMutateFlushMany(aMut, 1, aDone)==SQLITE_OK);
        check("w9_verify: fallback after delRes==0 still clears bNeedVerify",
              aDone[0]==0 && mmIdx.aEntries[0].bNeedVerify==0 && mmIdx.nNeedVerify==0);
        prollyMutMapFree(&mmIdx);
      }
    }

    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
    if( !isMem ) dlTestRemoveDb(zPath);
  }
}

int main(void){
  sqlite3_initialize();
  printf("Prolly chunker boundary golden tests\n");
  printf("====================================\n\n");

#if !defined(_WIN32)
  test_weibull_concurrent_init();
#endif
  test_xxh32_golden();
  test_xxh32_inline_exact();
  test_weibull_golden();
  test_weibull_large_sizes();
  test_chunker_root_golden();
  test_mixed_merge_history();
  test_chunker_repeatable();
  test_canonical_root_chain();
  test_sparse_canonical_root();
  test_append_history();
  test_mutate_corrupt_validation();
  test_delete_insert_pair_fused();
  test_blake3_hash_many_differential();
  test_replace_batch_cross_parent_and_splice();
  test_multi_edit_leaf_splice_and_dirty_batch();
  test_local_leaf_window_rechunk_equivalence();
  test_direct_bulk_trusted_init_and_flush_many();

  /* Variable-length zero-value leaf run (blobpk index path) + patched L1
  ** equivalence: verify streaming merge and addLeafRunVarZeroVal produce
  ** bit-exact canonical roots against item-by-item prollyChunkerAdd. */
  {
    ChunkStore cs;
    ProllyCache cache;
    ProllyChunker ch;
    ProllyHash root0, root1, refRoot;
    ProllyMutMap mm;
    ProllyMutator mut;
    u8 key[64];
    int i, rc;
    check("var_zero_val: open cs", chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
    check("var_zero_val: init cache", prollyCacheInit(&cache, 4*1024*1024)==SQLITE_OK);
    check("var_zero_val: init ch", prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_BLOBKEY)==SQLITE_OK);
    for(i=0; i<600; i++){
      int nK = 12 + (i % 9);
      memset(key, 'a' + (i % 20), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[nK - 1] = (u8)(i & 0x7f);
      check("var_zero_val: add0", prollyChunkerAdd(&ch, key, nK, 0, 0)==SQLITE_OK);
    }
    check("var_zero_val: fin0", prollyChunkerFinish(&ch)==SQLITE_OK);
    prollyChunkerGetRoot(&ch, &root0);
    prollyChunkerFree(&ch);

    check("var_zero_val: mm init", prollyMutMapInit(&mm, 0)==SQLITE_OK);
    for(i=5; i<600; i+=13){
      int nK = 12 + (i % 9);
      memset(key, 'a' + (i % 20), (size_t)nK);
      key[0] = (u8)((i >> 8) & 0xff);
      key[1] = (u8)(i & 0xff);
      key[nK - 1] = (u8)(i & 0x7f);
      check("var_zero_val: del", prollyMutMapDelete(&mm, key, nK, 0)==SQLITE_OK);
      key[2] ^= 0x40;
      check("var_zero_val: ins", prollyMutMapInsert(&mm, key, nK, 0, 0, 0)==SQLITE_OK);
    }
    memset(&mut, 0, sizeof(mut));
    mut.pStore = &cs; mut.pCache = &cache; mut.oldRoot = root0;
    mut.pEdits = &mm; mut.flags = PROLLY_NODE_BLOBKEY;
    rc = prollyMutateFlush(&mut);
    check("var_zero_val: flush", rc==SQLITE_OK);
    root1 = mut.newRoot;
    prollyMutMapFree(&mm);

    /* Rebuild canonically via cursor scan of root1 into fresh chunker. */
    {
      ProllyCursor cur;
      int res = 0;
      prollyCursorInit(&cur, &cs, &cache, &root1, PROLLY_NODE_BLOBKEY);
      check("var_zero_val: init ref", prollyChunkerInitWithCache(&ch, &cs, &cache, PROLLY_NODE_BLOBKEY)==SQLITE_OK);
      rc = prollyCursorFirst(&cur, &res);
      while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
        const u8 *pK; int nK;
        prollyCursorKey(&cur, &pK, &nK);
        rc = prollyChunkerAdd(&ch, pK, nK, 0, 0);
        if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
      }
      prollyCursorClose(&cur);
      if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&ch);
      prollyChunkerGetRoot(&ch, &refRoot);
      prollyChunkerFree(&ch);
      check("var_zero_val: canonical root exact",
            rc==SQLITE_OK && prollyHashCompare(&root1, &refRoot)==0);
    }
    prollyCacheFree(&cache);
    chunkStoreClose(&cs);
  }

  test_simd_xxh32_and_weibull_window4();
  test_cv_pool_bulk_streaming_and_batched_l1();
  test_xxh32_straddle16_exhaustive();
  test_weibull_shrink_run_skip_equivalence();
  test_zero_val_direct_splice_and_patch_l1();
  test_file_leaf_steal_and_fused_flush_many();
  return dlTestSummary();
}
