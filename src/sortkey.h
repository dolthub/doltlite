
#ifndef SQLITE_SORTKEY_H
#define SQLITE_SORTKEY_H

#include "sqliteInt.h"
#include <string.h>

#define SORTKEY_NULL    0x05
#define SORTKEY_NUM     0x15
#define SORTKEY_TEXT    0x35
#define SORTKEY_BLOB    0x45

/* Largest BLOB/TEXT byte length whose SQLite serial type fits in u32. */
#define SORTKEY_MAX_VARLEN ((u32)((0xffffffffu - 13u) / 2u))

static inline int sortKeyVarlenSerialType(u32 nLen, int isText, u32 *pSerialType){
  if( nLen > SORTKEY_MAX_VARLEN ) return SQLITE_TOOBIG;
  *pSerialType = nLen * 2u + (isText ? 13u : 12u);
  return SQLITE_OK;
}

/* Starts the exact-integer extension of a numeric whose value no double
** holds. Above every ASC and DESC field tag, so the 18-byte form sorts after
** every key that continues past the same 9-byte base. */
#define SORTKEY_NUM_EXT 0xFE

/* DESC 9-byte numeric terminator so it is not a prefix of the 18-byte form. */
#define SORTKEY_NUM_DESC_END 0x00

/* True if b can start a field in either direction (DESC inverts every byte).
** Prefix match is equality only on a field boundary. An inexact integer is
** 18 bytes, so the 9-byte IEEE base is a prefix of a smaller number. Non-tags
** are continuations so a later encoding fails onto the real comparator. */
static inline int sortKeyByteStartsField(u8 b){
  switch( b ){
    case SORTKEY_NULL:
    case SORTKEY_NUM:
    case SORTKEY_TEXT:
    case SORTKEY_BLOB:
    case (u8)~SORTKEY_NULL:
    case (u8)~SORTKEY_NUM:
    case (u8)~SORTKEY_TEXT:
    case (u8)~SORTKEY_BLOB:
      return 1;
  }
  return 0;
}

/* Smallest key above every key that starts with pKey; NULL when none exists. */
int sortKeyPrefixSuccessor(const u8 *pKey, int nKey, u8 **ppOut, int *pnOut);

int sortKeyFromRecordPrefixColl(const u8 *pRec, int nRec, int nKeyField,
                                 const KeyInfo *pKeyInfo,
                                 u8 **ppOut, int *pnOut);
static inline int sortKeyFromRecordPrefix(const u8 *pRec, int nRec, int nKeyField,
                            u8 **ppOut, int *pnOut){
  return sortKeyFromRecordPrefixColl(pRec, nRec, nKeyField, NULL, ppOut, pnOut);
}
static inline int sortKeyFromRecord(const u8 *pRec, int nRec, u8 **ppOut, int *pnOut){
  return sortKeyFromRecordPrefix(pRec, nRec, 0, ppOut, pnOut);
}
int sortKeyFromRecordPrefixCollBuffer(const u8 *pRec, int nRec, int nKeyField,
                                 const KeyInfo *pKeyInfo,
                                 u8 **ppBuf, int *pnAlloc, int *pnOut);
int sortKeyFromRecordPrefixCollLocal(
  const u8 *pRec, int nRec, int nKeyField, const KeyInfo *pKeyInfo,
  u8 *pLocal, int nLocalCap, u8 **ppBuf, int *pnAlloc,
  const u8 **ppOut, int *pnOut, int *pbHasReal
);
int sortKeyFromMemPrefixCollBuffer(
  Mem *aMem, int nMem, int nKeyField, const KeyInfo *pKeyInfo,
  u8 **ppBuf, int *pnAlloc, int *pnOut
);

int sortKeyRecordNeedsPayload(const u8 *pRec, int nRec, int nKeyField);

int sortKeyFromInt64(i64 v, u8 *pOut, int *pnOut);

static inline int sortKeyInt64FitsExact(i64 v){
  return v>=-9007199254740992LL && v<=9007199254740992LL;
}

static inline u64 sortKeyLoadBE64(const u8 *p){
  u64 v;
  memcpy(&v, p, 8);
#if defined(__GNUC__) || defined(__clang__)
# if defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_LITTLE_ENDIAN__
  return __builtin_bswap64(v);
# elif defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_BIG_ENDIAN__
  return v;
# else
  return ((u64)p[0]<<56) | ((u64)p[1]<<48) | ((u64)p[2]<<40) | ((u64)p[3]<<32)
       | ((u64)p[4]<<24) | ((u64)p[5]<<16) | ((u64)p[6]<<8)  | (u64)p[7];
# endif
#else
  return ((u64)p[0]<<56) | ((u64)p[1]<<48) | ((u64)p[2]<<40) | ((u64)p[3]<<32)
       | ((u64)p[4]<<24) | ((u64)p[5]<<16) | ((u64)p[6]<<8)  | (u64)p[7];
#endif
}

static inline void sortKeyStoreBE64(u8 *p, u64 v){
#if (defined(__GNUC__) || defined(__clang__)) \
 && defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_LITTLE_ENDIAN__
  u64 be = __builtin_bswap64(v);
  memcpy(p, &be, 8);
#elif defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_BIG_ENDIAN__
  memcpy(p, &v, 8);
#else
  p[0] = (u8)(v >> 56); p[1] = (u8)(v >> 48);
  p[2] = (u8)(v >> 40); p[3] = (u8)(v >> 32);
  p[4] = (u8)(v >> 24); p[5] = (u8)(v >> 16);
  p[6] = (u8)(v >> 8);  p[7] = (u8)(v);
#endif
}

/* Portable 8B SWAR search for 0x00 (desc==0) or 0xFF (desc!=0) in [p, pEnd).
** Hoists desc into a constant xorMask outside the loop (eliminating per-iter
** branches/cmovs) while keeping code size compact so callers never bloat
** sqlite3VdbeExec. */
static inline const u8 *sortKeyFindZeroOrFF(
  const u8 *p, const u8 *pEnd, int desc
){
  const u8 target = desc ? 0xFF : 0x00;
  const u64 xorMask = desc ? ~(u64)0 : (u64)0;
  while( p + 8 <= pEnd ){
    u64 w, m;
    memcpy(&w, p, 8);
    w ^= xorMask;
    m = (w - 0x0101010101010101ULL) & ~w & 0x8080808080808080ULL;
    if( m ){
#if (defined(__GNUC__) || defined(__clang__)) \
 && defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_LITTLE_ENDIAN__
      return p + ((unsigned)__builtin_ctzll(m) >> 3);
#else
      while( *p != target ) p++;
      return p;
#endif
    }
    p += 8;
  }
  while( p < pEnd ){
    if( *p == target ) return p;
    p++;
  }
  return 0;
}

/* 16B/8B SWAR search used by sortKeyDecodeFastField (outside sqlite3VdbeExec)
** to scan longer TEXT/BLOB index keys at 16 bytes per iteration. */
static inline const u8 *sortKeyFindZeroOrFF16(
  const u8 *p, const u8 *pEnd, int desc
){
  const u64 xorMask = desc ? ~(u64)0 : (u64)0;
  while( p + 16 <= pEnd ){
    u64 w0, w1, t0, t1;
    memcpy(&w0, p, 8);
    memcpy(&w1, p + 8, 8);
    w0 ^= xorMask;
    w1 ^= xorMask;
    t0 = (w0 - 0x0101010101010101ULL) & ~w0;
    t1 = (w1 - 0x0101010101010101ULL) & ~w1;
    if( ((t0 | t1) & 0x8080808080808080ULL)!=0 ){
      u64 m0 = t0 & 0x8080808080808080ULL;
      if( m0 ){
#if (defined(__GNUC__) || defined(__clang__)) \
 && defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_LITTLE_ENDIAN__
        return p + ((unsigned)__builtin_ctzll(m0) >> 3);
#else
        const u8 target = desc ? 0xFF : 0x00;
        while( *p != target ) p++;
        return p;
#endif
      }
      p += 8;
#if (defined(__GNUC__) || defined(__clang__)) \
 && defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_LITTLE_ENDIAN__
      return p + ((unsigned)__builtin_ctzll(t1 & 0x8080808080808080ULL) >> 3);
#else
      {
        const u8 target = desc ? 0xFF : 0x00;
        while( *p != target ) p++;
        return p;
      }
#endif
    }
    p += 16;
  }
  return sortKeyFindZeroOrFF(p, pEnd, desc);
}

static inline sqlite3_int64 sortKeyCountZerosSWAR(const u8 *p, const u8 *pEnd){
  sqlite3_int64 extra = 0;
  while( (p = sortKeyFindZeroOrFF(p, pEnd, 0))!=0 ){
    extra++;
    p++;
  }
  return extra;
}

/* Decode the 8-byte IEEE payload of a 9-byte ASC SORTKEY_NUM field into *pOut
** when it represents an exact int64. Returns 1 on success, 0 for REAL/NaN/Inf
** or out-of-range values. */
static inline int sortKeyDecodeExactInt9(const u8 *pPayload8, i64 *pOut){
  u64 x = sortKeyLoadBE64(pPayload8);
  double d;
  if( pPayload8[0] & 0x80 ){
    x ^= ((u64)1 << 63);
  }else{
    x = ~x;
  }
  memcpy(&d, &x, 8);
  if( d >= -9223372036854775808.0 && d < 9223372036854775808.0 ){
    i64 iv = (i64)d;
    if( (double)iv == d ){
      *pOut = iv;
      return 1;
    }
  }
  return 0;
}

/* Skip nSkip leading ASC 9-byte SORTKEY_NUM / 1-byte SORTKEY_NULL fields.
** Returns 1 with *pPos set when all skipped fields are fast and *pPos < nKey,
** -1 when the key ends before field nSkip, or 0 when a non-fast field is hit
** and the caller should fall back to sortKeyFieldOffset(). */
static inline int sortKeySkipAscPrefix(
  const u8 *pKey, int nKey, int nSkip, int *pPos
){
  int pos = 0;
  int i;
  for(i=0; i<nSkip; i++){
    if( pos>=nKey ) return -1;
    if( pKey[pos]==SORTKEY_NUM && pos+9<=nKey ){
      if( pos+9==nKey
       || (pKey[pos+9]!=SORTKEY_NUM_EXT
           && pKey[pos+9]!=SORTKEY_NUM_DESC_END) ){
        pos += 9;
        continue;
      }
    }else if( pKey[pos]==SORTKEY_NULL ){
      pos += 1;
      continue;
    }
    return 0;
  }
  *pPos = pos;
  return pos<nKey ? 1 : -1;
}

/* Inline fast skip for 9B ASC / 10B DESC exact SORTKEY_NUM and 1B NULL.
** Returns next byte offset, or -1 if the field needs full sortKeyFieldParse. */
static inline int sortKeySkipFastNumericOrNull(
  const u8 *pSortKey, int nSortKey, int pos, int desc
){
  u8 b = pSortKey[pos];
  if( !desc ){
    if( b==SORTKEY_NUM && pos+9<=nSortKey ){
      if( pos+9==nSortKey
       || (pSortKey[pos+9]!=SORTKEY_NUM_EXT
           && pSortKey[pos+9]!=SORTKEY_NUM_DESC_END) ){
        return pos + 9;
      }
    }else if( b==SORTKEY_NULL ){
      return pos + 1;
    }
  }else{
    if( b==(u8)~SORTKEY_NUM && pos+10<=nSortKey
     && pSortKey[pos+9]==(u8)~SORTKEY_NUM_DESC_END ){
      return pos + 10;
    }else if( b==(u8)~SORTKEY_NULL ){
      return pos + 1;
    }
  }
  return -1;
}

/* Serial class (6=int, 7=real) for a 9B ASC or 10B DESC SORTKEY_NUM payload. */
static inline u32 sortKeyFastNumSerial(const u8 *pPayload8, int desc){
  u64 x = sortKeyLoadBE64(pPayload8);
  double d;
  if( desc ) x = ~x;
  x = (x & ((u64)1 << 63)) ? (x ^ ((u64)1 << 63)) : ~x;
  memcpy(&d, &x, 8);
  if( d >= -9223372036854775808.0 && d < 9223372036854775808.0
   && (double)(i64)d == d ){
    return 6;
  }
  return 7;
}

static inline void sortKeyWriteExactInt64(i64 v, u8 *pOut){
  double d = (double)v;
  u64 x;
  pOut[0] = SORTKEY_NUM;
  memcpy(&x, &d, 8);
  if( x & ((u64)1 << 63) ){
    x = ~x;
  }else{
    x ^= ((u64)1 << 63);
  }
  sortKeyStoreBE64(pOut + 1, x);
}

int recordFromSortKeyBuffer(
  const u8 *pSortKey, int nSortKey,
  u8 **ppBuf, int *pnAlloc, int *pnOut
);
static inline int recordFromSortKey(const u8 *pSortKey, int nSortKey, u8 **ppOut, int *pnOut){
  int nAlloc = 0;
  *ppOut = 0;
  return recordFromSortKeyBuffer(pSortKey, nSortKey, ppOut, &nAlloc, pnOut);
}
int recordFromSortKeyBufferColl(
  const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo,
  u8 **ppBuf, int *pnAlloc, int *pnOut
);

/* One field read straight out of a sortkey, without building the record.
** TEXT/BLOB fields stay in their escaped, possibly DESC-complemented form;
** sortKeyFieldCopy() writes the nData plain bytes. */
typedef struct SortKeyField SortKeyField;
struct SortKeyField {
  u8 eType;          /* SORTKEY_NULL, SORTKEY_NUM, SORTKEY_TEXT or SORTKEY_BLOB */
  u8 isReal;         /* SORTKEY_NUM: rVal holds the value, else iVal */
  u8 desc;           /* field bytes are complemented in the key */
  i64 iVal;
  double rVal;
  const u8 *pEnc;    /* TEXT/BLOB: escaped bytes in the key */
  int nEnc;          /* TEXT/BLOB: escaped length, terminator excluded */
  int nData;         /* TEXT/BLOB: plain length */
};
/* Fast inline decode for common unescaped fields (9B ASC / 10B DESC numeric,
** NULL, or escape-free TEXT/BLOB). Returns next offset, or -1 for fallback. */
static SQLITE_INLINE int sortKeyDecodeFastField(
  const u8 *pKey, int nKey, int pos, int desc, SortKeyField *pField
){
  u8 b = desc ? (u8)~pKey[pos] : pKey[pos];
  if( b==SORTKEY_NUM ){
    int nextPos = sortKeySkipFastNumericOrNull(pKey, nKey, pos, desc);
    if( nextPos>0 ){
      u64 x = sortKeyLoadBE64(pKey + pos + 1);
      double d;
      if( desc ) x = ~x;
      x = (x & ((u64)1 << 63)) ? (x ^ ((u64)1 << 63)) : ~x;
      memcpy(&d, &x, 8);
      pField->eType = SORTKEY_NUM; pField->desc = (u8)desc;
      if( d >= -9223372036854775808.0 && d < 9223372036854775808.0
       && (double)(i64)d == d ){
        pField->isReal = 0; pField->iVal = (i64)d;
      }else{
        pField->isReal = 1; pField->rVal = d;
      }
      return nextPos;
    }
  }else if( b==SORTKEY_TEXT || b==SORTKEY_BLOB ){
    const u8 zero = desc ? 0xFF : 0x00;
    const u8 *pZero = sortKeyFindZeroOrFF16(pKey + pos + 1, pKey + nKey, desc);
    if( pZero && pZero + 1 < pKey + nKey && pZero[1]==zero ){
      int nData = (int)(pZero - (pKey + pos + 1));
      pField->eType = b; pField->desc = (u8)desc;
      pField->pEnc = pKey + pos + 1; pField->nEnc = nData; pField->nData = nData;
      return (int)(pZero - pKey) + 2;
    }
  }else if( b==SORTKEY_NULL ){
    pField->eType = SORTKEY_NULL; pField->desc = (u8)desc;
    return pos + 1;
  }
  return -1;
}
static inline u32 sortKeyFieldSerialClass(const SortKeyField *pField){
  switch( pField->eType ){
    case SORTKEY_NULL: return 0;
    case SORTKEY_NUM:  return pField->isReal ? 7 : 6;
    case SORTKEY_TEXT: return 13;
    default:           return 12;
  }
}
struct ProllyStats;
int sortKeyFieldAtFrom(
  const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo,
  int iStartField, int iStartPos,
  int iField, SortKeyField *pField, u32 *aSerial,
  int *piNextPos, struct ProllyStats *pStats
);
int sortKeyFieldAt(
  const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo,
  int iField, SortKeyField *pField, u32 *aSerial,
  struct ProllyStats *pStats
);
void sortKeyFieldCopy(const SortKeyField *pField, u8 *pOut);
int sortKeyFieldOffset(
  const u8 *pSortKey, int nSortKey, const KeyInfo *pKeyInfo, int iField
);

#endif
