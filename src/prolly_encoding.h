
#ifndef PROLLY_ENCODING_H
#define PROLLY_ENCODING_H

#include <string.h>

#if (defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__) \
    || (defined(SQLITE_BYTEORDER) && SQLITE_BYTEORDER == 1234)
# define PROLLY_LITTLE_ENDIAN 1
#else
# define PROLLY_LITTLE_ENDIAN 0
#endif

static SQLITE_INLINE u16 prollyGetU16(const void *p){
#if PROLLY_LITTLE_ENDIAN
  u16 v;
  memcpy(&v, p, 2);
  return v;
#else
  const u8 *b = (const u8*)p;
  return (u16)((u16)b[0] | ((u16)b[1]<<8));
#endif
}

static SQLITE_INLINE u32 prollyGetU32(const void *p){
#if PROLLY_LITTLE_ENDIAN
  u32 v;
  memcpy(&v, p, 4);
  return v;
#else
  const u8 *b = (const u8*)p;
  return (u32)b[0] | ((u32)b[1]<<8) | ((u32)b[2]<<16) | ((u32)b[3]<<24);
#endif
}

static SQLITE_INLINE u64 prollyGetU64(const void *p){
#if PROLLY_LITTLE_ENDIAN
  u64 v;
  memcpy(&v, p, 8);
  return v;
#else
  const u8 *b = (const u8*)p;
  return (u64)b[0] | ((u64)b[1]<<8) | ((u64)b[2]<<16) | ((u64)b[3]<<24)
       | ((u64)b[4]<<32) | ((u64)b[5]<<40) | ((u64)b[6]<<48) | ((u64)b[7]<<56);
#endif
}

static SQLITE_INLINE u16 prollyGetBe16(const void *p){
#if PROLLY_LITTLE_ENDIAN && (defined(__GNUC__) || defined(__clang__))
  u16 v;
  memcpy(&v, p, 2);
  return __builtin_bswap16(v);
#else
  const u8 *b = (const u8*)p;
  return (u16)(((u16)b[0]<<8) | (u16)b[1]);
#endif
}

static SQLITE_INLINE u32 prollyGetBe32(const void *p){
#if PROLLY_LITTLE_ENDIAN && (defined(__GNUC__) || defined(__clang__))
  u32 v;
  memcpy(&v, p, 4);
  return __builtin_bswap32(v);
#else
  const u8 *b = (const u8*)p;
  return ((u32)b[0]<<24) | ((u32)b[1]<<16) | ((u32)b[2]<<8) | (u32)b[3];
#endif
}

static SQLITE_INLINE u64 prollyGetBe64(const void *p){
#if PROLLY_LITTLE_ENDIAN && (defined(__GNUC__) || defined(__clang__))
  u64 v;
  memcpy(&v, p, 8);
  return __builtin_bswap64(v);
#else
  const u8 *b = (const u8*)p;
  return ((u64)b[0]<<56) | ((u64)b[1]<<48)
       | ((u64)b[2]<<40) | ((u64)b[3]<<32)
       | ((u64)b[4]<<24) | ((u64)b[5]<<16)
       | ((u64)b[6]<<8)  | (u64)b[7];
#endif
}

#define PROLLY_GET_U16(p) prollyGetU16(p)
#define PROLLY_PUT_U16(p,v) do{ \
  (p)[0]=(u8)(v); (p)[1]=(u8)((v)>>8); \
}while(0)

#define PROLLY_GET_U32(p) prollyGetU32(p)
#define PROLLY_PUT_U32(p,v) do{ \
  (p)[0]=(u8)(v); (p)[1]=(u8)((v)>>8); \
  (p)[2]=(u8)((v)>>16); (p)[3]=(u8)((v)>>24); \
}while(0)

#define PROLLY_GET_U64(p) prollyGetU64(p)
#define PROLLY_GET_BE16(p) prollyGetBe16(p)
#define PROLLY_GET_BE32(p) prollyGetBe32(p)
#define PROLLY_GET_BE64(p) prollyGetBe64(p)

#endif
