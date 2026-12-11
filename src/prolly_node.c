
#ifdef DOLTLITE_PROLLY

#include "prolly_node.h"
#include "prolly_encoding.h"
#include <string.h>

#define PROLLY_HDR_SIZE       8
#define PROLLY_MAGIC_OFF      0
#define PROLLY_LEVEL_OFF      4
#define PROLLY_COUNT_OFF      5
#define PROLLY_FLAGS_OFF      7

typedef char prolly_node_zero_growth_check[
  (sizeof(void*)!=8 || sizeof(ProllyNode)==72) ? 1 : -1
];

static u16 computeCommonPrefix(const u8 *pA, const u8 *pB, u32 maxLen){
  u32 n = 0;
  if( maxLen > 0xffffU ) maxLen = 0xffffU;
  while( n + 8 <= maxLen ){
    u64 a = PROLLY_GET_U64(pA + n);
    u64 b = PROLLY_GET_U64(pB + n);
    if( a != b ){
#if PROLLY_LITTLE_ENDIAN && (defined(__GNUC__) || defined(__clang__))
      n += (u32)(__builtin_ctzll(a ^ b) >> 3);
#else
      while( pA[n] == pB[n] ) n++;
#endif
      return (u16)n;
    }
    n += 8;
  }
  while( n < maxLen && pA[n] == pB[n] ){
    n++;
  }
  return (u16)n;
}

int prollyNodeParseSparse(ProllyNode *pNode, const u8 *pData, int nData,
                          int nDataPhys){
  u32 magic;
  u16 count;
  int nOffsets;
  int minSize;
  i64 expectedSize;
  u32 totalKeyBytes;
  u32 totalValBytes;
  const u8 *pCur;
  int i;
  u8 keyFlag;
  int hasCounts;
  u32 fixedLen = 0;
  u32 minKeyLen = 0xffffffffU;
  int bFixedKey = 1;
  u32 prevKeyOff = 0;
  u32 prevValOff = 0;

  memset(pNode, 0, sizeof(*pNode));

  if( nData<PROLLY_HDR_SIZE || nDataPhys<PROLLY_HDR_SIZE || nDataPhys>nData ){
    return SQLITE_CORRUPT;
  }

  magic = PROLLY_GET_U32(pData + PROLLY_MAGIC_OFF);
  if( magic!=PROLLY_NODE_MAGIC ){
    return SQLITE_CORRUPT;
  }

  pNode->pData = pData;
  pNode->nData = nData;
  pNode->nDataPhys = nDataPhys;
  pNode->level = pData[PROLLY_LEVEL_OFF];
  count = PROLLY_GET_U16(pData + PROLLY_COUNT_OFF);
  if( count > PROLLY_NODE_MAX_ITEMS ){
    return SQLITE_CORRUPT;
  }
  pNode->nItems = count;
  pNode->flags = pData[PROLLY_FLAGS_OFF];
  if( pNode->flags & (u8)~(PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY
                           | PROLLY_NODE_SUBTREE_COUNTS) ){
    return SQLITE_CORRUPT;
  }
  keyFlag = pNode->flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY);
  if( keyFlag!=PROLLY_NODE_INTKEY && keyFlag!=PROLLY_NODE_BLOBKEY ){
    return SQLITE_CORRUPT;
  }
  hasCounts = (pNode->flags & PROLLY_NODE_SUBTREE_COUNTS) ? 1 : 0;
  if( hasCounts && pNode->level==0 ){
    return SQLITE_CORRUPT;
  }

  if( count==0 ){
    if( pNode->level>0 ){
      return SQLITE_CORRUPT;
    }

    pNode->pKeyOff = 0;
    pNode->pValOff = 0;
    pNode->pKeyData = pData + PROLLY_HDR_SIZE;
    pNode->pValData = pData + PROLLY_HDR_SIZE;
    return SQLITE_OK;
  }

  nOffsets = (int)(count + 1) * 4 * 2;
  minSize = PROLLY_HDR_SIZE + nOffsets;
  if( nDataPhys<minSize ){
    return SQLITE_CORRUPT;
  }

  pCur = pData + PROLLY_HDR_SIZE;
  pNode->pKeyOff = pCur;
  pCur += (count + 1) * 4;
  pNode->pValOff = pCur;
  pCur += (count + 1) * 4;

  pNode->pKeyData = pCur;

  totalKeyBytes = prollyNodeOffset(pNode->pKeyOff, count);
  totalValBytes = prollyNodeOffset(pNode->pValOff, count);
  if( totalKeyBytes > (u32)nData || totalValBytes > (u32)nData ){
    return SQLITE_CORRUPT;
  }

  pNode->pValData = pCur + totalKeyBytes;

  expectedSize = (i64)minSize + totalKeyBytes + totalValBytes;
  if( hasCounts ){
    expectedSize += (i64)count * 8;
  }
  if( expectedSize != nData ){
    return SQLITE_CORRUPT;
  }
  if( nDataPhys<nData ){
    if( pNode->level!=0 || hasCounts ){
      return SQLITE_CORRUPT;
    }
    if( nDataPhys < minSize + (int)totalKeyBytes ){
      return SQLITE_CORRUPT;
    }
  }else if( nDataPhys!=nData ){
    return SQLITE_CORRUPT;
  }

  if( hasCounts ){
    pNode->pSubtreeCounts = pCur + totalKeyBytes + totalValBytes;
  }

  if( prollyNodeOffset(pNode->pKeyOff, 0)!=0
   || prollyNodeOffset(pNode->pValOff, 0)!=0 ){
    return SQLITE_CORRUPT;
  }
  for(i=1; i<=count; i++){
    u32 keyOff = prollyNodeOffset(pNode->pKeyOff, i);
    u32 valOff = prollyNodeOffset(pNode->pValOff, i);
    u32 keyLen;
    if( keyOff < prevKeyOff || keyOff > totalKeyBytes
     || valOff < prevValOff || valOff > totalValBytes ){
      return SQLITE_CORRUPT;
    }
    keyLen = keyOff - prevKeyOff;
    if( (pNode->flags & PROLLY_NODE_INTKEY) && keyLen != 8 ){
      return SQLITE_CORRUPT;
    }
    if( pNode->level>0 && valOff - prevValOff != PROLLY_HASH_SIZE ){
      return SQLITE_CORRUPT;
    }
    if( i==1 ){
      fixedLen = keyLen;
    }else if( keyLen != fixedLen ){
      bFixedKey = 0;
    }
    if( keyLen < minKeyLen ){
      minKeyLen = keyLen;
    }
    prevKeyOff = keyOff;
    prevValOff = valOff;
  }

  pNode->minKeyLen = minKeyLen > 0xffffU ? 0xffffU : (u16)minKeyLen;
  if( bFixedKey && fixedLen > 0 && fixedLen <= 0xffffU ){
    pNode->fixedKeyLen = (u16)fixedLen;
  }
  pNode->auxFlags = (totalValBytes == 0)
      ? PROLLY_NODE_AUX_ZERO_VALUES : PROLLY_NODE_AUX_NONZERO_VALS;
  if( (pNode->flags & PROLLY_NODE_BLOBKEY) && count >= 2 && minKeyLen > 0 ){
    u32 lastOff = prollyNodeOffset(pNode->pKeyOff, count - 1);
    pNode->commonPrefixLen = computeCommonPrefix(
        pNode->pKeyData, pNode->pKeyData + lastOff, minKeyLen);
    if( pNode->commonPrefixLen > 0 ){
      pNode->firstKeyByte = pNode->pKeyData[0];
      pNode->auxFlags |= PROLLY_NODE_AUX_FIRST_BYTE;
    }
  }

  return SQLITE_OK;
}

int prollyNodeParse(ProllyNode *pNode, const u8 *pData, int nData){
  return prollyNodeParseSparse(pNode, pData, nData, nData);
}

static SQLITE_INLINE int nodeInitTrustedCore(
  ProllyNode *pNode, const u8 *pData, int nData, int bValidate
){
  u16 count;
  u8 level, flags, keyFlag;
  int hasCounts;
  const u8 *pCur;
  u32 totalKeyBytes, totalValBytes;
  if( bValidate && (nData<PROLLY_HDR_SIZE
   || PROLLY_GET_U32(pData + PROLLY_MAGIC_OFF)!=PROLLY_NODE_MAGIC) ){
    return SQLITE_CORRUPT;
  }
  level = pData[PROLLY_LEVEL_OFF];
  count = PROLLY_GET_U16(pData + PROLLY_COUNT_OFF);
  flags = pData[PROLLY_FLAGS_OFF];
  keyFlag = flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY);
  hasCounts = (flags & PROLLY_NODE_SUBTREE_COUNTS) ? 1 : 0;
  if( bValidate && (count>PROLLY_NODE_MAX_ITEMS
   || (flags & (u8)~(PROLLY_NODE_INTKEY|PROLLY_NODE_BLOBKEY|PROLLY_NODE_SUBTREE_COUNTS))
   || (keyFlag!=PROLLY_NODE_INTKEY && keyFlag!=PROLLY_NODE_BLOBKEY)
   || (hasCounts && level==0)) ){
    return SQLITE_CORRUPT;
  }
  pNode->pData = pData; pNode->nData = nData; pNode->nDataPhys = nData;
  pNode->nValuePrefix = 0; pNode->level = level; pNode->nItems = count;
  pNode->flags = flags; pNode->fixedKeyLen = 0; pNode->commonPrefixLen = 0;
  pNode->minKeyLen = 0; pNode->firstKeyByte = 0; pNode->auxFlags = 0;
  pNode->pSubtreeCounts = 0;
  if( count==0 ){
    if( bValidate && level>0 ) return SQLITE_CORRUPT;
    pNode->pKeyOff = 0; pNode->pValOff = 0;
    pNode->pKeyData = pData + PROLLY_HDR_SIZE;
    pNode->pValData = pData + PROLLY_HDR_SIZE;
    return SQLITE_OK;
  }
  if( bValidate && nData < PROLLY_HDR_SIZE + (int)(count + 1) * 8 ) return SQLITE_CORRUPT;
  pCur = pData + PROLLY_HDR_SIZE;
  pNode->pKeyOff = pCur; pCur += (count + 1) * 4;
  pNode->pValOff = pCur; pCur += (count + 1) * 4;
  pNode->pKeyData = pCur;
  totalKeyBytes = prollyNodeOffset(pNode->pKeyOff, count);
  totalValBytes = prollyNodeOffset(pNode->pValOff, count);
  if( bValidate && ((i64)PROLLY_HDR_SIZE + (i64)(count + 1) * 8
        + (i64)totalKeyBytes + (i64)totalValBytes
        + (hasCounts ? (i64)count * 8 : 0) != nData
     || prollyNodeOffset(pNode->pKeyOff, 0)!=0
     || prollyNodeOffset(pNode->pValOff, 0)!=0
     || (level>0 && totalValBytes!=(u32)count * PROLLY_HASH_SIZE)) ){
    return SQLITE_CORRUPT;
  }
  pNode->pValData = pCur + totalKeyBytes;
  pNode->auxFlags = (totalValBytes == 0)
      ? PROLLY_NODE_AUX_ZERO_VALUES : PROLLY_NODE_AUX_NONZERO_VALS;
  if( hasCounts ) pNode->pSubtreeCounts = pNode->pValData + totalValBytes;
  if( keyFlag==PROLLY_NODE_INTKEY ){
    if( bValidate && totalKeyBytes!=(u32)count * 8 ) return SQLITE_CORRUPT;
    pNode->fixedKeyLen = 8; pNode->minKeyLen = 8;
    return SQLITE_OK;
  }
  {
    u32 prev = prollyNodeOffset(pNode->pKeyOff, 1);
    u32 fixedLen = prev, minLen = prev;
    int bFixed = 1, i;
    for(i=2; i<=count; i++){
      u32 cur = prollyNodeOffset(pNode->pKeyOff, i);
      u32 klen;
      if( bValidate && cur < prev ) return SQLITE_CORRUPT;
      klen = cur - prev; prev = cur;
      if( klen!=fixedLen ) bFixed = 0;
      if( klen<minLen ) minLen = klen;
    }
    pNode->minKeyLen = minLen > 0xffffU ? 0xffffU : (u16)minLen;
    if( bFixed && fixedLen>0 && fixedLen<=0xffffU ) pNode->fixedKeyLen = (u16)fixedLen;
    if( count>=2 && minLen>0 ){
      u32 lastOff = prollyNodeOffset(pNode->pKeyOff, count - 1);
      pNode->commonPrefixLen = computeCommonPrefix(
          pNode->pKeyData, pNode->pKeyData + lastOff, minLen);
      if( pNode->commonPrefixLen > 0 ){
        pNode->firstKeyByte = pNode->pKeyData[0];
        pNode->auxFlags |= PROLLY_NODE_AUX_FIRST_BYTE;
      }
    }
  }
  return SQLITE_OK;
}
int prollyNodeParseBorrowed(ProllyNode *pNode, const u8 *pData, int nData){
  return nodeInitTrustedCore(pNode, pData, nData, 1);
}
void prollyNodeInitFromTrusted(ProllyNode *pNode, const u8 *pData, int nData){
  int rc = nodeInitTrustedCore(pNode, pData, nData, 0);
  assert( rc==SQLITE_OK ); (void)rc;
}

void prollyNodeKey(const ProllyNode *pNode, int i, const u8 **ppKey, int *pnKey){
  assert( i >= 0 && i < (int)pNode->nItems );
  if( pNode->fixedKeyLen ){
    *ppKey = pNode->pKeyData + (size_t)i * (size_t)pNode->fixedKeyLen;
    *pnKey = pNode->fixedKeyLen;
    return;
  }
  {
    u32 off0 = prollyNodeOffset(pNode->pKeyOff, i);
    u32 off1 = prollyNodeOffset(pNode->pKeyOff, i+1);
    *ppKey = pNode->pKeyData + off0;
    *pnKey = (int)(off1 - off0);
  }
}

void prollyNodeValue(const ProllyNode *pNode, int i, const u8 **ppVal, int *pnVal){
  int nAvail;
  assert( pNode->nValuePrefix==0 );
  prollyNodeValueSpan(pNode, i, ppVal, pnVal, &nAvail);
}

void prollyNodeValueSpan(const ProllyNode *pNode, int i, const u8 **ppVal,
                         int *pnVal, int *pnAvail){
  prollyNodeValueSpanInline(pNode, i, ppVal, pnVal, pnAvail);
}

void prollyEncodeIntKey(i64 v, u8 buf[8]){
  u64 u = ((u64)v) ^ ((u64)1 << 63);
  buf[0] = (u8)(u >> 56);
  buf[1] = (u8)(u >> 48);
  buf[2] = (u8)(u >> 40);
  buf[3] = (u8)(u >> 32);
  buf[4] = (u8)(u >> 24);
  buf[5] = (u8)(u >> 16);
  buf[6] = (u8)(u >> 8);
  buf[7] = (u8)u;
}

static SQLITE_INLINE u64 prollyReadEncodedIntKey(const u8 *p){
  return PROLLY_GET_BE64(p);
}

i64 prollyDecodeIntKey(const u8 *p){
  u64 u = prollyReadEncodedIntKey(p);
  return (i64)(u ^ ((u64)1 << 63));
}

i64 prollyNodeIntKey(const ProllyNode *pNode, int i){
  const u8 *p;
  assert( i >= 0 && i < (int)pNode->nItems );
  assert( (pNode->flags & PROLLY_NODE_INTKEY)!=0 );
  p = pNode->pKeyData + i*8;
  return prollyDecodeIntKey(p);
}

void prollyNodeChildHash(const ProllyNode *pNode, int i, ProllyHash *pHash){
  u32 off;
  assert( i >= 0 && i < (int)pNode->nItems );
  off = prollyNodeOffset(pNode->pValOff, i);
  memcpy(pHash->data, pNode->pValData + off, PROLLY_HASH_SIZE);
}

int prollyNodeHasSubtreeCounts(const ProllyNode *pNode){
  return (pNode->flags & PROLLY_NODE_SUBTREE_COUNTS) ? 1 : 0;
}

u64 prollyNodeChildSubtreeCount(const ProllyNode *pNode, int i){
  assert( i >= 0 && i < (int)pNode->nItems );
  assert( pNode->pSubtreeCounts != 0 );
  return PROLLY_GET_U64(pNode->pSubtreeCounts + ((size_t)i * 8));
}

#if defined(__GNUC__) || defined(__clang__)
# define PROLLY_NOINLINE __attribute__((noinline))
#else
# define PROLLY_NOINLINE
#endif

static PROLLY_NOINLINE int prollyKeyCompareLong(
  const u8 *pLeft,
  const u8 *pRight,
  int n
){
  return memcmp(pLeft, pRight, (size_t)n);
}

static SQLITE_INLINE int prollyKeyComparePrefix(
  const u8 *pLeft,
  const u8 *pRight,
  int n
){
  if( n>=8 ){
    u64 left = PROLLY_GET_BE64(pLeft);
    u64 right = PROLLY_GET_BE64(pRight);
    if( left!=right ) return left<right ? -1 : 1;
    pLeft += 8;
    pRight += 8;
    n -= 8;
    if( n>64 ) return prollyKeyCompareLong(pLeft, pRight, n);
    while( n>=8 ){
      left = PROLLY_GET_BE64(pLeft);
      right = PROLLY_GET_BE64(pRight);
      if( left!=right ) return left<right ? -1 : 1;
      pLeft += 8;
      pRight += 8;
      n -= 8;
    }
  }
  if( n>=4 ){
    u32 left = PROLLY_GET_BE32(pLeft);
    u32 right = PROLLY_GET_BE32(pRight);
    if( left!=right ) return left<right ? -1 : 1;
    pLeft += 4;
    pRight += 4;
    n -= 4;
  }
  if( n>=2 ){
    u16 left = PROLLY_GET_BE16(pLeft);
    u16 right = PROLLY_GET_BE16(pRight);
    if( left!=right ) return left<right ? -1 : 1;
    pLeft += 2;
    pRight += 2;
    n -= 2;
  }
  if( n>0 ){
    if( *pLeft!=*pRight ) return (int)*pLeft - (int)*pRight;
  }
  return 0;
}

#if defined(__GNUC__) || defined(__clang__)
# define PROLLY_PF_FIX(p) \
    __builtin_prefetch((p) + (size_t)lMid * (size_t)stride, 0, 3); \
    __builtin_prefetch((p) + (size_t)rMid * (size_t)stride, 0, 3);
# define PROLLY_PF_VAR(p) \
    __builtin_prefetch((p) + prollyNodeOffset(pKeyOff, lMid), 0, 3); \
    __builtin_prefetch((p) + prollyNodeOffset(pKeyOff, rMid), 0, 3);
# define PROLLY_HALVE_PF(PF_STMT, STEP_BODY) do { \
    while( len >= 8 ){                            \
      int half = len >> 1; int mid = base + half; \
      int q = half >> 1;                          \
      int lMid = base + q; int rMid = mid + q;    \
      nIter++; PF_STMT STEP_BODY len -= half;     \
    }                                             \
    while( len > 1 ){                             \
      int half = len >> 1; int mid = base + half; \
      nIter++; STEP_BODY len -= half;             \
    }                                             \
  } while(0)
#else
# define PROLLY_PF_FIX(p)
# define PROLLY_PF_VAR(p)
# define PROLLY_HALVE_PF(PF_STMT, STEP_BODY) do { \
    while( len > 1 ){                             \
      int half = len >> 1; int mid = base + half; \
      nIter++; STEP_BODY len -= half;             \
    }                                             \
  } while(0)
#endif

static SQLITE_INLINE int searchBlobFixedTie(
  const u8 *pMidTail, const u8 *pKeyTail, int nCmp, int ltThresh
){
  return prollyKeyComparePrefix(pMidTail + 8, pKeyTail + 8, nCmp - 8) < ltThresh;
}

static PROLLY_NOINLINE int searchBlobFixed(
  const ProllyNode *pNode, const u8 *pKey, int nKey, int prefix,
  int *pRes, ProllyStats *pStats
){
  int nItems = pNode->nItems, stride = pNode->fixedKeyLen;
  int base = 0, len = nItems;
  int nMin = nKey < stride ? nKey : stride;
  int nCmp = nMin - prefix, ltThresh = stride < nKey ? 1 : 0;
  u64 nIter = 0;
  const u8 *pKeyData = pNode->pKeyData;

  if( nMin >= 8 && nCmp <= 8 ){
    int off = nMin - 8;
    u64 keyWord = PROLLY_GET_BE64(pKey + off), baseWord;
    const u8 *pBase = pKeyData + off;
    if( ltThresh ){
      PROLLY_HALVE_PF(PROLLY_PF_FIX(pBase), {
        u64 w = PROLLY_GET_BE64(pBase + (size_t)mid * (size_t)stride);
        base = w <= keyWord ? mid : base;
      });
      baseWord = PROLLY_GET_BE64(pBase + (size_t)base * (size_t)stride);
      nIter++;
      if( baseWord <= keyWord ) base++;
      prollyStatAdd(pStats, nCompare, nIter);
      if( base >= nItems ){ *pRes = 1; return nItems - 1; }
      *pRes = -1; return base;
    }
    PROLLY_HALVE_PF(PROLLY_PF_FIX(pBase), {
      u64 w = PROLLY_GET_BE64(pBase + (size_t)mid * (size_t)stride);
      base = w < keyWord ? mid : base;
    });
    baseWord = PROLLY_GET_BE64(pBase + (size_t)base * (size_t)stride);
    nIter++;
    if( baseWord < keyWord ){
      base++;
      prollyStatAdd(pStats, nCompare, nIter);
      if( base >= nItems ){ *pRes = 1; return nItems - 1; }
      if( nKey != stride ){ *pRes = -1; return base; }
      *pRes = PROLLY_GET_BE64(pBase + (size_t)base * (size_t)stride) == keyWord ? 0 : -1;
      return base;
    }
    prollyStatAdd(pStats, nCompare, nIter);
    *pRes = (nKey == stride && baseWord == keyWord) ? 0 : -1;
    return base;
  }

  {
    const u8 *pKeyTail = prefix ? pKey + prefix : pKey;
    const u8 *pBase = pKeyData + prefix;
    if( nCmp > 8 ){
      u64 keyWord0 = PROLLY_GET_BE64(pKeyTail), baseWord0;
      const u8 *pTail;
      PROLLY_HALVE_PF(PROLLY_PF_FIX(pBase), {
        const u8 *pMidTail = pBase + (size_t)mid * (size_t)stride;
        u64 w0 = PROLLY_GET_BE64(pMidTail);
        int bLess = w0 != keyWord0 ? (w0 < keyWord0)
                  : searchBlobFixedTie(pMidTail, pKeyTail, nCmp, ltThresh);
        base = bLess ? mid : base;
      });
      pTail = pBase + (size_t)base * (size_t)stride;
      baseWord0 = PROLLY_GET_BE64(pTail);
      nIter++;
      if( baseWord0 != keyWord0 ? (baseWord0 < keyWord0)
          : searchBlobFixedTie(pTail, pKeyTail, nCmp, ltThresh) ){
        base++;
      }
    }else{
      PROLLY_HALVE_PF(PROLLY_PF_FIX(pBase), {
        int c = prollyKeyComparePrefix(pBase + (size_t)mid * (size_t)stride, pKeyTail, nCmp);
        base = (c < ltThresh) ? mid : base;
      });
      nIter++;
      if( prollyKeyComparePrefix(pBase + (size_t)base * (size_t)stride, pKeyTail, nCmp) < ltThresh ) base++;
    }
    prollyStatAdd(pStats, nCompare, nIter);
    if( base >= nItems ){ *pRes = 1; return nItems - 1; }
    if( nKey != stride ){ *pRes = -1; return base; }
    *pRes = prollyKeyComparePrefix(pBase + (size_t)base * (size_t)stride,
                                   pKeyTail, stride - prefix)==0 ? 0 : -1;
    return base;
  }
}

static SQLITE_INLINE int searchBlobVarTie(
  const u8 *pKeyOff, const u8 *pBase, int prefix,
  int mid, u32 off0, const u8 *pKeyTail, int nKeyTail
){
  u32 off1 = prollyNodeOffset(pKeyOff, mid + 1);
  int nMidTail = (int)(off1 - off0) - prefix;
  int nCmp = (nMidTail < nKeyTail ? nMidTail : nKeyTail) - 8;
  int c = prollyKeyComparePrefix(pBase + off0 + 8, pKeyTail + 8, nCmp);
  return (c != 0 ? c : nMidTail - nKeyTail) < 0;
}

static PROLLY_NOINLINE int searchBlobVar(
  const ProllyNode *pNode, const u8 *pKey, int nKey, int prefix,
  int *pRes, ProllyStats *pStats
){
  int nItems = pNode->nItems, base = 0, len = nItems;
  u64 nIter = 0;
  const u8 *pKeyOff = pNode->pKeyOff, *pBase = pNode->pKeyData + prefix;
  const u8 *pKeyTail = prefix ? pKey + prefix : pKey;
  int nKeyTail = nKey - prefix, minTail = (int)pNode->minKeyLen - prefix;

  if( nKeyTail > 0 && nKeyTail <= 8 && nKey >= 8 && (int)pNode->minKeyLen >= nKey ){
    int off = nKey - 8;
    u64 keyWord = PROLLY_GET_BE64(pKey + off), baseWord;
    const u8 *pOffBase = pNode->pKeyData + off;
    u32 off0;
    PROLLY_HALVE_PF(PROLLY_PF_VAR(pOffBase), {
      u64 w = PROLLY_GET_BE64(pOffBase + prollyNodeOffset(pKeyOff, mid));
      base = w < keyWord ? mid : base;
    });
    off0 = prollyNodeOffset(pKeyOff, base);
    baseWord = PROLLY_GET_BE64(pOffBase + off0);
    nIter++;
    if( baseWord < keyWord ){
      base++;
      prollyStatAdd(pStats, nCompare, nIter);
      if( base >= nItems ){ *pRes = 1; return nItems - 1; }
      off0 = prollyNodeOffset(pKeyOff, base);
      baseWord = PROLLY_GET_BE64(pOffBase + off0);
    }else{ prollyStatAdd(pStats, nCompare, nIter); }
    *pRes = ((int)(prollyNodeOffset(pKeyOff, base + 1) - off0) == nKey
             && baseWord == keyWord) ? 0 : -1;
    return base;
  }

  if( nKeyTail > 0 && nKeyTail <= 8 && minTail >= 8 ){
    u64 keyWord = 0, mask = ~(u64)0 << ((8 - nKeyTail) * 8), baseWord;
    u32 off0; int b;
    for(b = 0; b < nKeyTail; b++) keyWord = (keyWord << 8) | pKeyTail[b];
    keyWord <<= (8 - nKeyTail) * 8;
    PROLLY_HALVE_PF(PROLLY_PF_VAR(pBase), {
      u64 w = PROLLY_GET_BE64(pBase + prollyNodeOffset(pKeyOff, mid)) & mask;
      base = w < keyWord ? mid : base;
    });
    off0 = prollyNodeOffset(pKeyOff, base);
    baseWord = PROLLY_GET_BE64(pBase + off0) & mask;
    nIter++;
    if( baseWord < keyWord ){
      base++;
      prollyStatAdd(pStats, nCompare, nIter);
      if( base >= nItems ){ *pRes = 1; return nItems - 1; }
      off0 = prollyNodeOffset(pKeyOff, base);
      baseWord = PROLLY_GET_BE64(pBase + off0) & mask;
    }else{ prollyStatAdd(pStats, nCompare, nIter); }
    *pRes = ((int)(prollyNodeOffset(pKeyOff, base + 1) - off0) - prefix == nKeyTail
             && baseWord == keyWord) ? 0 : -1;
    return base;
  }

  if( nKeyTail > 8 && minTail >= 8 ){
    u64 keyWord0 = PROLLY_GET_BE64(pKeyTail), baseWord0;
    u32 off0;
    PROLLY_HALVE_PF(PROLLY_PF_VAR(pBase), {
      u32 mOff = prollyNodeOffset(pKeyOff, mid);
      u64 w0 = PROLLY_GET_BE64(pBase + mOff);
      int bLess = w0 != keyWord0 ? (w0 < keyWord0)
                : searchBlobVarTie(pKeyOff, pBase, prefix, mid, mOff, pKeyTail, nKeyTail);
      base = bLess ? mid : base;
    });
    off0 = prollyNodeOffset(pKeyOff, base);
    baseWord0 = PROLLY_GET_BE64(pBase + off0);
    nIter++;
    if( baseWord0 != keyWord0 ? (baseWord0 < keyWord0)
        : searchBlobVarTie(pKeyOff, pBase, prefix, base, off0, pKeyTail, nKeyTail) ){
      base++;
    }
  }else{
    PROLLY_HALVE_PF(PROLLY_PF_VAR(pBase), {
      u32 o0 = prollyNodeOffset(pKeyOff, mid);
      int nMidTail = (int)(prollyNodeOffset(pKeyOff, mid + 1) - o0) - prefix;
      int nCmp = nMidTail < nKeyTail ? nMidTail : nKeyTail;
      int c = (nCmp > 0 && pBase[o0] != pKeyTail[0])
          ? ((int)pBase[o0] - (int)pKeyTail[0])
          : prollyKeyComparePrefix(pBase + o0, pKeyTail, nCmp);
      if( c == 0 ) c = nMidTail - nKeyTail;
      base = c < 0 ? mid : base;
    });
    {
      u32 o0 = prollyNodeOffset(pKeyOff, base);
      int nMidTail = (int)(prollyNodeOffset(pKeyOff, base + 1) - o0) - prefix;
      int nCmp = nMidTail < nKeyTail ? nMidTail : nKeyTail;
      int c = prollyKeyComparePrefix(pBase + o0, pKeyTail, nCmp);
      nIter++;
      if( (c != 0 ? c : nMidTail - nKeyTail) < 0 ) base++;
    }
  }
  prollyStatAdd(pStats, nCompare, nIter);
  if( base >= nItems ){ *pRes = 1; return nItems - 1; }
  {
    u32 off0 = prollyNodeOffset(pKeyOff, base);
    int nLoTail = (int)(prollyNodeOffset(pKeyOff, base + 1) - off0) - prefix;
    *pRes = (nLoTail == nKeyTail
             && prollyKeyComparePrefix(pBase + off0, pKeyTail, nKeyTail)==0)
            ? 0 : -1;
  }
  return base;
}
#undef PROLLY_PF_FIX
#undef PROLLY_PF_VAR
#undef PROLLY_HALVE_PF

int prollyNodeSearchBlob(
  const ProllyNode *pNode,
  const u8 *pKey,
  int nKey,
  int *pRes,
  ProllyStats *pStats
){
  int nItems = pNode->nItems;
  int prefix = pNode->commonPrefixLen;

  if( nItems==0 ){
    *pRes = -1;
    return 0;
  }

  if( prefix > 0 ){
    if( prefix == 1 && nKey >= 1 && (pNode->auxFlags & PROLLY_NODE_AUX_FIRST_BYTE) ){
      if( pKey[0] != pNode->firstKeyByte ){
        prollyStatAdd(pStats, nCompare, 1);
        *pRes = pKey[0] < pNode->firstKeyByte ? -1 : 1;
        return pKey[0] < pNode->firstKeyByte ? 0 : nItems - 1;
      }
    }else{
      int nPre = nKey < prefix ? nKey : prefix;
      int c = prollyKeyComparePrefix(pKey, pNode->pKeyData, nPre);
      if( c != 0 ){
        prollyStatAdd(pStats, nCompare, 1);
        *pRes = c < 0 ? -1 : 1;
        return c < 0 ? 0 : nItems - 1;
      }
      if( nKey < prefix ){
        prollyStatAdd(pStats, nCompare, 1);
        *pRes = -1;
        return 0;
      }
    }
  }

  if( pNode->fixedKeyLen > 0 ){
    return searchBlobFixed(pNode, pKey, nKey, prefix, pRes, pStats);
  }
  return searchBlobVar(pNode, pKey, nKey, prefix, pRes, pStats);
}

int prollyNodeSearchInt(const ProllyNode *pNode, i64 intKey, int *pRes,
                        ProllyStats *pStats){
  int nItems = pNode->nItems;
  int base = 0;
  int len = nItems;
  u64 key = ((u64)intKey) ^ ((u64)1 << 63);
  const u8 *pKeyData = pNode->pKeyData;
  u64 baseKey;
  u64 nIter = 0;

  if( nItems==0 ){
    *pRes = -1;
    return 0;
  }

  while( len > 1 ){
    int half = len >> 1;
    int mid = base + half;
    u64 midKey = prollyReadEncodedIntKey(pKeyData + (size_t)mid * 8);
    nIter++;
    base = midKey < key ? mid : base;
    len -= half;
  }
  baseKey = prollyReadEncodedIntKey(pKeyData + (size_t)base * 8);
  nIter++;
  prollyStatAdd(pStats, nCompare, nIter);
  if( baseKey < key ){
    base++;
    if( base >= nItems ){
      *pRes = 1;
      return nItems - 1;
    }
    baseKey = prollyReadEncodedIntKey(pKeyData + (size_t)base * 8);
  }
  *pRes = key == baseKey ? 0 : -1;
  return base;
}

#define PROLLY_GALLOP_BISECT(idxVar, CMP_EXPR) do { \
  int idxVar = iStart;                              \
  int c_ = (CMP_EXPR);                              \
  if( c_ >= 0 ){                                    \
    *pExact = (c_ == 0);                            \
    return iStart;                                  \
  }                                                 \
  if( iStart + 1 >= nItems ) return nItems;         \
  {                                                 \
    int lo_ = iStart, step_ = 1;                    \
    int hi_ = iStart + 1;                           \
    while( hi_ < nItems ){                          \
      idxVar = hi_;                                 \
      c_ = (CMP_EXPR);                              \
      if( c_ >= 0 ){                                \
        if( c_ == 0 ){                              \
          *pExact = 1;                              \
          return hi_;                               \
        }                                           \
        break;                                      \
      }                                             \
      lo_ = hi_;                                    \
      step_ <<= 1;                                  \
      hi_ = lo_ + step_;                            \
    }                                               \
    if( hi_ >= nItems ){                            \
      if( lo_ == nItems - 1 ) return nItems;        \
      idxVar = nItems - 1;                          \
      c_ = (CMP_EXPR);                              \
      if( c_ < 0 ) return nItems;                   \
      if( c_ == 0 ){                                \
        *pExact = 1;                                \
        return nItems - 1;                          \
      }                                             \
      hi_ = nItems - 1;                             \
    }                                               \
    lo_++;                                          \
    while( lo_ < hi_ ){                             \
      idxVar = lo_ + ((hi_ - lo_) >> 1);            \
      c_ = (CMP_EXPR);                              \
      if( c_ < 0 ){                                 \
        lo_ = idxVar + 1;                           \
      }else if( c_ > 0 ){                           \
        hi_ = idxVar;                               \
      }else{                                        \
        *pExact = 1;                                \
        return idxVar;                              \
      }                                             \
    }                                               \
    return lo_;                                     \
  }                                                 \
} while(0)

static PROLLY_NOINLINE int cmpRunFixedLongTie(
  const u8 *pMid, const u8 *pKeyTail, int nCmp, int lenDiff
){
  int c = prollyKeyComparePrefix(pMid + 8, pKeyTail + 8, nCmp - 8);
  return c != 0 ? c : lenDiff;
}

static PROLLY_NOINLINE int cmpRunVarLongTie(
  const u8 *pKeyOff, const u8 *pBase, int prefix, int idx, u32 o0,
  const u8 *pKeyTail, int nKeyTail
){
  u32 o1 = prollyNodeOffset(pKeyOff, idx + 1);
  int nMidTail = (int)(o1 - o0) - prefix;
  int nCmp = (nMidTail < nKeyTail ? nMidTail : nKeyTail) - 8;
  int c = prollyKeyComparePrefix(pBase + o0 + 8, pKeyTail + 8, nCmp);
  return c != 0 ? c : (nMidTail - nKeyTail);
}

static SQLITE_INLINE int cmpRunInt(const u8 *pKeyData, int idx, u64 target){
  u64 v = PROLLY_GET_BE64(pKeyData + (size_t)idx * 8);
  return v < target ? -1 : (v > target ? 1 : 0);
}

static SQLITE_INLINE int cmpRunFixedWord(
  const u8 *pBase, int stride, int idx, u64 keyWord, int lenDiff
){
  u64 w = PROLLY_GET_BE64(pBase + (size_t)idx * (size_t)stride);
  return w < keyWord ? -1 : (w > keyWord ? 1 : lenDiff);
}

static SQLITE_INLINE int cmpRunFixedLong(
  const u8 *pBase, int stride, int idx, u64 keyWord0,
  const u8 *pKeyTail, int nCmp, int lenDiff
){
  const u8 *pMid = pBase + (size_t)idx * (size_t)stride;
  u64 w0 = PROLLY_GET_BE64(pMid);
  if( w0 != keyWord0 ) return w0 < keyWord0 ? -1 : 1;
  if( nCmp <= 48 ){
    int off = 8;
    while( off + 8 <= nCmp ){
      u64 a = PROLLY_GET_BE64(pMid + off);
      u64 b = PROLLY_GET_BE64(pKeyTail + off);
      if( a != b ) return a < b ? -1 : 1;
      off += 8;
    }
    if( off < nCmp ){
      int tailOff = nCmp - 8;
      u64 a = PROLLY_GET_BE64(pMid + tailOff);
      u64 b = PROLLY_GET_BE64(pKeyTail + tailOff);
      if( a != b ) return a < b ? -1 : 1;
    }
    return lenDiff;
  }
  return cmpRunFixedLongTie(pMid, pKeyTail, nCmp, lenDiff);
}

static SQLITE_INLINE int cmpRunFixedShort(
  const u8 *pBase, int stride, int idx,
  const u8 *pKeyTail, int nCmp, int lenDiff
){
  int c = prollyKeyComparePrefix(pBase + (size_t)idx * (size_t)stride,
                                 pKeyTail, nCmp);
  return c != 0 ? c : lenDiff;
}

static SQLITE_INLINE int cmpRunVarWord(
  const u8 *pKeyOff, const u8 *pOffBase, int idx, u64 keyWord, int nKey
){
  u32 o0 = prollyNodeOffset(pKeyOff, idx);
  u64 w = PROLLY_GET_BE64(pOffBase + o0);
  if( w != keyWord ) return w < keyWord ? -1 : 1;
  return (int)(prollyNodeOffset(pKeyOff, idx + 1) - o0) - nKey;
}

static SQLITE_INLINE int cmpRunVarLong(
  const u8 *pKeyOff, const u8 *pBase, int prefix, int idx,
  u64 keyWord0, const u8 *pKeyTail, int nKeyTail
){
  u32 o0 = prollyNodeOffset(pKeyOff, idx);
  u64 w0 = PROLLY_GET_BE64(pBase + o0);
  if( w0 != keyWord0 ) return w0 < keyWord0 ? -1 : 1;
  return cmpRunVarLongTie(pKeyOff, pBase, prefix, idx, o0, pKeyTail, nKeyTail);
}

static SQLITE_INLINE int cmpRunVarGen(
  const u8 *pKeyOff, const u8 *pBase, int prefix, int idx,
  const u8 *pKeyTail, int nKeyTail
){
  u32 o0 = prollyNodeOffset(pKeyOff, idx);
  u32 o1 = prollyNodeOffset(pKeyOff, idx + 1);
  int nMidTail = (int)(o1 - o0) - prefix;
  int nCmp = nMidTail < nKeyTail ? nMidTail : nKeyTail;
  int c = prollyKeyComparePrefix(pBase + o0, pKeyTail, nCmp);
  return c != 0 ? c : (nMidTail - nKeyTail);
}

static PROLLY_NOINLINE int findRunEndInt(
  const ProllyNode *pNode, int iStart, u64 target, int *pExact
){
  int nItems = (int)pNode->nItems;
  const u8 *pKeyData = pNode->pKeyData;
  PROLLY_GALLOP_BISECT(idx, cmpRunInt(pKeyData, idx, target));
}

static PROLLY_NOINLINE int findRunEndBlobFixed(
  const ProllyNode *pNode, int iStart,
  const u8 *pKey, int nKey, int prefix, int *pExact
){
  int nItems = (int)pNode->nItems;
  int stride = (int)pNode->fixedKeyLen;
  int nMin = nKey < stride ? nKey : stride;
  int nCmp = nMin - prefix;
  int lenDiff = stride - nKey;

  if( nMin >= 8 && nCmp <= 8 ){
    int off = nMin - 8;
    u64 keyWord = PROLLY_GET_BE64(pKey + off);
    const u8 *pBase = pNode->pKeyData + off;
    PROLLY_GALLOP_BISECT(idx, cmpRunFixedWord(pBase, stride, idx, keyWord, lenDiff));
  }
  {
    const u8 *pBase = pNode->pKeyData + prefix;
    const u8 *pKeyTail = prefix ? pKey + prefix : pKey;
    if( nCmp > 8 ){
      u64 keyWord0 = PROLLY_GET_BE64(pKeyTail);
      PROLLY_GALLOP_BISECT(idx, cmpRunFixedLong(pBase, stride, idx, keyWord0,
                                                pKeyTail, nCmp, lenDiff));
    }
    PROLLY_GALLOP_BISECT(idx, cmpRunFixedShort(pBase, stride, idx,
                                               pKeyTail, nCmp, lenDiff));
  }
}

static PROLLY_NOINLINE int findRunEndBlobVar(
  const ProllyNode *pNode, int iStart,
  const u8 *pKey, int nKey, int prefix, int *pExact
){
  int nItems = (int)pNode->nItems;
  const u8 *pKeyOff = pNode->pKeyOff;
  const u8 *pBase = pNode->pKeyData + prefix;
  const u8 *pKeyTail = prefix ? pKey + prefix : pKey;
  int nKeyTail = nKey - prefix;
  int minTail = (int)pNode->minKeyLen - prefix;

  if( nKeyTail > 0 && nKeyTail <= 8 && nKey >= 8
   && (int)pNode->minKeyLen >= nKey ){
    int off = nKey - 8;
    u64 keyWord = PROLLY_GET_BE64(pKey + off);
    const u8 *pOffBase = pNode->pKeyData + off;
    PROLLY_GALLOP_BISECT(idx, cmpRunVarWord(pKeyOff, pOffBase, idx, keyWord, nKey));
  }
  if( nKeyTail >= 8 && minTail >= 8 ){
    u64 keyWord0 = PROLLY_GET_BE64(pKeyTail);
    PROLLY_GALLOP_BISECT(idx, cmpRunVarLong(pKeyOff, pBase, prefix, idx,
                                            keyWord0, pKeyTail, nKeyTail));
  }
  PROLLY_GALLOP_BISECT(idx, cmpRunVarGen(pKeyOff, pBase, prefix, idx,
                                         pKeyTail, nKeyTail));
}

#undef PROLLY_GALLOP_BISECT

int prollyNodeFindRunEnd(
  const ProllyNode *pNode,
  int iStart,
  const u8 *pKey,
  int nKey,
  int *pExact
){
  int nItems = (int)pNode->nItems;
  int prefix;

  *pExact = 0;
  if( iStart >= nItems ) return nItems;
  if( (pNode->flags & PROLLY_NODE_INTKEY) && nKey == 8 ){
    return findRunEndInt(pNode, iStart, PROLLY_GET_BE64(pKey), pExact);
  }
  prefix = (int)pNode->commonPrefixLen;
  if( prefix > 0 ){
    if( prefix == 1 && nKey >= 1 && (pNode->auxFlags & PROLLY_NODE_AUX_FIRST_BYTE) ){
      if( pNode->firstKeyByte != pKey[0] ){
        return pNode->firstKeyByte < pKey[0] ? nItems : iStart;
      }
    }else{
      int nPre = nKey < prefix ? nKey : prefix;
      int c = prollyKeyComparePrefix(pNode->pKeyData, pKey, nPre);
      if( c != 0 ) return c < 0 ? nItems : iStart;
      if( nKey < prefix ) return iStart;
    }
  }
  if( pNode->fixedKeyLen > 0 ){
    return findRunEndBlobFixed(pNode, iStart, pKey, nKey, prefix, pExact);
  }
  return findRunEndBlobVar(pNode, iStart, pKey, nKey, prefix, pExact);
}

static void writeSplicedOffsets(
  u8 *pOut, const u8 *pOff, int nOld, int idx, int isInsert, u32 delta
){
  int i;
  memcpy(pOut, pOff, (size_t)(idx + 1) * 4);
  if( isInsert ){
    for(i=idx; i<=nOld; i++){
      PROLLY_PUT_U32(pOut + (i + 1) * 4,
                     prollyNodeOffset(pOff, i) + delta);
    }
  }else{
    for(i=idx + 1; i<nOld; i++){
      PROLLY_PUT_U32(pOut + i * 4,
                     prollyNodeOffset(pOff, i + 1) - delta);
    }
  }
}

static u8 *copySplicedBytes(
  u8 *pCur, const u8 *pSrc, u32 off0, u32 off1, u32 nOldTotal,
  const u8 *pAdd, u32 nAdd
){
  if( off0>0 ){ memcpy(pCur, pSrc, off0); pCur += off0; }
  if( nAdd>0 ){ memcpy(pCur, pAdd, nAdd); pCur += nAdd; }
  if( nOldTotal>off1 ){
    memcpy(pCur, pSrc + off1, nOldTotal - off1);
    pCur += nOldTotal - off1;
  }
  return pCur;
}

int prollyNodeSpliceLeaf(
  const ProllyNode *pLeaf, u8 flags, int idx, int isIns,
  const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  u8 **ppData, int *pnData
){
  int nOld = (int)pLeaf->nItems;
  int nNew = isIns ? nOld + 1 : nOld - 1;
  u32 nOldK = prollyNodeOffset(pLeaf->pKeyOff, nOld);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nOld);
  u32 k0 = prollyNodeOffset(pLeaf->pKeyOff, idx);
  u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx);
  u32 k1 = isIns ? k0 : prollyNodeOffset(pLeaf->pKeyOff, idx + 1);
  u32 v1 = isIns ? v0 : prollyNodeOffset(pLeaf->pValOff, idx + 1);
  u32 dk = isIns ? (u32)nKey : (k1 - k0);
  u32 dv = isIns ? (u32)nVal : (v1 - v0);
  i64 nNewK = isIns ? ((i64)nOldK + dk) : ((i64)nOldK - dk);
  i64 nNewV = isIns ? ((i64)nOldV + dv) : ((i64)nOldV - dv);
  i64 nOff = (i64)(nNew + 1) * 4, nTotal = 8 + nOff * 2 + nNewK + nNewV;
  u8 *pBuf, *pCur;

  if( nNew<=0 || nNew>PROLLY_NODE_MAX_ITEMS
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  pBuf = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;
  memcpy(pBuf, pLeaf->pData, 8);
  PROLLY_PUT_U16(pBuf + 5, (u16)nNew);
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  pCur = pBuf + 8;
  writeSplicedOffsets(pCur, pLeaf->pKeyOff, nOld, idx, isIns, dk);
  pCur += nOff;
  if( nNewV==0 ) memset(pCur, 0, (size_t)nOff);
  else writeSplicedOffsets(pCur, pLeaf->pValOff, nOld, idx, isIns, dv);
  pCur += nOff;
  pCur = copySplicedBytes(pCur, pLeaf->pKeyData, k0, k1, nOldK,
                          isIns ? pKey : 0, isIns ? dk : 0);
  if( nNewV>0 ){
    pCur = copySplicedBytes(pCur, pLeaf->pValData, v0, v1, nOldV,
                            isIns ? pVal : 0, isIns ? dv : 0);
  }
  memset(pCur, 0, PROLLY_NODE_BUFFER_SLOP);
  *ppData = pBuf;
  *pnData = (int)nTotal;
  return SQLITE_OK;
}

int prollyNodeSpliceLeafReplace(
  const ProllyNode *pLeaf, u8 flags, int idx,
  const u8 *pVal, int nVal,
  u8 **ppData, int *pnData, u64 *pDirty
){
  int nItems = (int)pLeaf->nItems;
  u32 nKeyBytes = prollyNodeOffset(pLeaf->pKeyOff, nItems);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nItems);
  u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx);
  u32 v1 = prollyNodeOffset(pLeaf->pValOff, idx + 1);
  i64 delta = (i64)nVal - (i64)(v1 - v0);
  i64 nNewV = (i64)nOldV + delta;
  i64 nOff = (i64)(nItems + 1) * 4;
  i64 nTotal = 8 + nOff * 2 + (i64)nKeyBytes + nNewV;
  u8 *pBuf, *pCur;
  int i, valOffStart, valDataStart;
  u64 dirty;

  if( nVal<0 || nNewV<0 || nNewV>(i64)0xffffffffU
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  pBuf = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;

  valOffStart = 8 + (int)nOff + (idx + 1) * 4;
  memcpy(pBuf, pLeaf->pData, (size_t)valOffStart);
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  pCur = pBuf + valOffStart;
  for(i=idx + 1; i<=nItems; i++){
    PROLLY_PUT_U32(pCur,
                   prollyNodeOffset(pLeaf->pValOff, i) + (u32)delta);
    pCur += 4;
  }
  if( nKeyBytes>0 ){
    memcpy(pCur, pLeaf->pKeyData, nKeyBytes);
    pCur += nKeyBytes;
  }
  valDataStart = (int)(pCur - pBuf) + (int)v0;
  pCur = copySplicedBytes(pCur, pLeaf->pValData, v0, v1, nOldV, pVal, (u32)nVal);
  assert( (int)(pCur - pBuf) == (int)nTotal );
  memset(pCur, 0, PROLLY_NODE_BUFFER_SLOP);

  dirty = prollyHashDirtyRange(valOffStart, (nItems - idx) * 4)
        | prollyHashDirtyRange(valDataStart, (int)nTotal - valDataStart);
  if( pBuf[7] != pLeaf->pData[7] ) dirty |= 1;
  if( valDataStart == (int)nTotal && nTotal > 0 ){
    dirty |= prollyHashDirtyRange((int)nTotal - 1, 1);
  }
  if( pDirty ) *pDirty = dirty;
  *ppData = pBuf;
  *pnData = (int)nTotal;
  return SQLITE_OK;
}

u8 *prollyNodeCopyData(const ProllyNode *pNode){
  u8 *pData;
  if( pNode->nDataPhys!=pNode->nData
   || pNode->nData>0x7fffffff - PROLLY_NODE_BUFFER_SLOP ) return 0;
  sqlite3BeginBenignMalloc();
  pData = sqlite3_malloc(pNode->nData + PROLLY_NODE_BUFFER_SLOP);
  sqlite3EndBenignMalloc();
  if( pData ){
    memcpy(pData, pNode->pData, pNode->nData);
    memset(pData + pNode->nData, 0, PROLLY_NODE_BUFFER_SLOP);
  }
  return pData;
}

int prollyNodePatchInternalSlot(
  const ProllyNode *pNode, u8 *pData,
  int idx, const ProllyHash *pHash, int countDelta, u64 *pDirty
){
  const u8 *pVal;
  int nVal, valOff;
  prollyNodeValue(pNode, idx, &pVal, &nVal);
  if( nVal!=PROLLY_HASH_SIZE ) return SQLITE_CORRUPT;
  valOff = (int)(pVal - pNode->pData);
  memcpy(pData + valOff, pHash->data, PROLLY_HASH_SIZE);
  *pDirty |= prollyHashDirtyRange(valOff, PROLLY_HASH_SIZE);
  if( countDelta!=0 ){
    int cntOff = (int)(pNode->pSubtreeCounts - pNode->pData) + idx*8;
    u64 cnt = prollyNodeChildSubtreeCount(pNode, idx);
    u8 *pCnt = pData + cntOff;
    if( countDelta<0 && cnt<(u64)(-countDelta) ) return SQLITE_CORRUPT;
    cnt = countDelta<0 ? cnt - (u64)(-countDelta) : cnt + (u64)countDelta;
    PROLLY_PUT_U32(pCnt, (u32)cnt);
    PROLLY_PUT_U32(pCnt + 4, (u32)(cnt >> 32));
    *pDirty |= prollyHashDirtyRange(cntOff, 8);
  }
  return SQLITE_OK;
}

void prollyNodeApplySameLenEditsInto(
  const ProllyNode *pLeaf, int valBase,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int n,
  u8 *pData, int *pCopied, u64 *pDirty
){
  int k, nCopied = 0;
  for(k=0; k<n; k++){
    int iVal = valBase + (int)prollyNodeOffset(pLeaf->pValOff, aIdx[k]);
    if( iVal>nCopied ) memcpy(pData+nCopied, pLeaf->pData+nCopied, iVal-nCopied);
    if( anVal[k]>0 ){
      memcpy(pData+iVal, apVal[k], anVal[k]);
      *pDirty |= prollyHashDirtyRange(iVal, anVal[k]);
    }
    nCopied = iVal + anVal[k];
  }
  *pCopied = nCopied;
}

u8 *prollyNodeApplySameLenEdits(
  const ProllyNode *pLeaf, int valBase,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int n,
  int *pCopied, u64 *pDirty
){
  u8 *pData;
  sqlite3BeginBenignMalloc();
  pData = sqlite3_malloc(pLeaf->nData + PROLLY_NODE_BUFFER_SLOP);
  sqlite3EndBenignMalloc();
  if( pData ){
    prollyNodeApplySameLenEditsInto(pLeaf, valBase, aIdx, apVal, anVal, n,
                                    pData, pCopied, pDirty);
  }
  return pData;
}

int prollyLeafSpliceMultiReplaceSize(
  const ProllyNode *pLeaf, const int *aIdx, const int *anVal,
  int nEdits, int *pnOut
){
  int nItems = (int)pLeaf->nItems, k;
  u32 nKeyBytes = prollyNodeOffset(pLeaf->pKeyOff, nItems);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nItems);
  i64 totalDelta = 0, nNewV, nTotal;
  for(k=0; k<nEdits; k++){
    int idx = aIdx[k];
    u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx);
    u32 v1 = prollyNodeOffset(pLeaf->pValOff, idx + 1);
    if( anVal[k]<0 ) return SQLITE_TOOBIG;
    totalDelta += (i64)anVal[k] - (i64)(v1 - v0);
  }
  nNewV = (i64)nOldV + totalDelta;
  nTotal = 8 + (i64)(nItems + 1) * 8 + (i64)nKeyBytes + nNewV;
  if( nNewV<0 || nNewV>(i64)0xffffffffU
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  *pnOut = (int)nTotal;
  return SQLITE_OK;
}

void prollyLeafSpliceMultiReplaceInto(
  const ProllyNode *pLeaf, u8 flags,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int nEdits,
  u8 *pBuf, int nTotal, u64 *pDirty
){
  int nItems = (int)pLeaf->nItems;
  u32 nKeyBytes = prollyNodeOffset(pLeaf->pKeyOff, nItems);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nItems);
  int nOff = (nItems + 1) * 4, valOffBase = 8 + nOff, firstOff = aIdx[0] + 1;
  i64 cumDelta = 0;
  u8 *pCur;
  int k, i, e, valBase;
  u32 oldPos = 0, newPos = 0;
  u64 dirty = 0;

  memcpy(pBuf, pLeaf->pData, (size_t)(valOffBase + firstOff * 4));
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  if( pBuf[7] != pLeaf->pData[7] ) dirty |= 1;
  pCur = pBuf + valOffBase + firstOff * 4;
  e = 0;
  for(i=firstOff; i<=nItems; i++){
    u32 oldOff = prollyNodeOffset(pLeaf->pValOff, i);
    if( e<nEdits && aIdx[e]==i - 1 ){
      u32 prevOff = prollyNodeOffset(pLeaf->pValOff, i - 1);
      cumDelta += (i64)anVal[e] - (i64)(oldOff - prevOff);
      e++;
    }
    PROLLY_PUT_U32(pCur, oldOff + (u32)cumDelta);
    if( cumDelta!=0 ) dirty |= prollyHashDirtyRange(valOffBase + i * 4, 4);
    pCur += 4;
  }
  if( nKeyBytes>0 ){ memcpy(pCur, pLeaf->pKeyData, nKeyBytes); pCur += nKeyBytes; }
  valBase = (int)(pCur - pBuf);
  for(k=0; k<nEdits; k++){
    int idx = aIdx[k];
    u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx);
    u32 v1 = prollyNodeOffset(pLeaf->pValOff, idx + 1);
    u32 gap = v0 - oldPos, nv = (u32)anVal[k];
    if( gap>0 ){
      memcpy(pCur, pLeaf->pValData + oldPos, gap);
      if( newPos!=oldPos ) dirty |= prollyHashDirtyRange(valBase + (int)newPos, (int)gap);
      pCur += gap; newPos += gap; oldPos = v0;
    }
    if( nv>0 ){
      memcpy(pCur, apVal[k], nv);
      dirty |= prollyHashDirtyRange(valBase + (int)newPos, (int)nv);
      pCur += nv; newPos += nv;
    }
    oldPos = v1;
  }
  if( oldPos<nOldV ){
    u32 tail = nOldV - oldPos;
    memcpy(pCur, pLeaf->pValData + oldPos, tail);
    if( newPos!=oldPos ) dirty |= prollyHashDirtyRange(valBase + (int)newPos, (int)tail);
    pCur += tail; newPos += tail;
  }
  assert( (int)(pCur - pBuf) == nTotal );
  if( nTotal != pLeaf->nData && nTotal>0 ) dirty |= prollyHashDirtyRange(nTotal - 1, 1);
  if( pDirty ) *pDirty = dirty;
}

int prollyLeafSpliceMultiReplace(
  const ProllyNode *pLeaf, u8 flags,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int nEdits,
  u8 **ppData, int *pnData, u64 *pDirty
){
  int nTotal = 0, rc = prollyLeafSpliceMultiReplaceSize(pLeaf, aIdx, anVal, nEdits, &nTotal);
  u8 *pBuf;
  if( rc!=SQLITE_OK ) return rc;
  pBuf = (u8*)sqlite3_malloc(nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;
  prollyLeafSpliceMultiReplaceInto(pLeaf, flags, aIdx, apVal, anVal, nEdits,
                                   pBuf, nTotal, pDirty);
  memset(pBuf + nTotal, 0, PROLLY_NODE_BUFFER_SLOP);
  *ppData = pBuf;
  *pnData = nTotal;
  return SQLITE_OK;
}

#define PROLLY_BUILDER_INIT_CAP  64
#define PROLLY_BUILDER_INIT_BUF  1024

void prollyNodeBuilderInit(ProllyNodeBuilder *b, u8 level, u8 flags){
  memset(b, 0, sizeof(*b));
  b->level = level;
  b->flags = flags;
}

static int builderGrowOffsetsN(ProllyNodeBuilder *b, int nAdd){
  i64 nNeeded = (i64)b->nItems + (i64)nAdd + 1;
  if( nAdd < 0 || nNeeded > (i64)0x7fffffff/(i64)sizeof(u32) ) return SQLITE_NOMEM;
  if( nNeeded > (i64)b->nAlloc ){
    i64 nNew = b->nAlloc ? (i64)b->nAlloc * 2 : (i64)PROLLY_BUILDER_INIT_CAP;
    u32 *aNew;
    while( nNew < nNeeded ){
      if( nNew > (i64)0x7fffffff/(i64)sizeof(u32)/2 ){
        nNew = (i64)0x7fffffff/(i64)sizeof(u32);
        break;
      }
      nNew *= 2;
    }
    if( nNew < nNeeded ) return SQLITE_NOMEM;

    aNew = (u32*)sqlite3_realloc(b->aKeyOff, (int)(nNew * (i64)sizeof(u32)));
    if( !aNew ) return SQLITE_NOMEM;
    b->aKeyOff = aNew;

    aNew = (u32*)sqlite3_realloc(b->aValOff, (int)(nNew * (i64)sizeof(u32)));
    if( !aNew ) return SQLITE_NOMEM;
    b->aValOff = aNew;

    b->nAlloc = (int)nNew;
  }
  return SQLITE_OK;
}

static int builderGrowSubtreeCounts(ProllyNodeBuilder *b){
  i64 nNeeded = (i64)b->nItems + 1;
  if( nNeeded > (i64)0x7fffffff/(i64)sizeof(u64) ) return SQLITE_NOMEM;
  if( nNeeded > (i64)b->nSubtreeCountAlloc ){
    i64 nNew = b->nSubtreeCountAlloc
                 ? (i64)b->nSubtreeCountAlloc * 2 : (i64)PROLLY_BUILDER_INIT_CAP;
    u64 *aNew;
    while( nNew < nNeeded ){
      if( nNew > (i64)0x7fffffff/(i64)sizeof(u64)/2 ){
        nNew = (i64)0x7fffffff/(i64)sizeof(u64);
        break;
      }
      nNew *= 2;
    }
    if( nNew < nNeeded ) return SQLITE_NOMEM;
    aNew = (u64*)sqlite3_realloc(b->aSubtreeCount,
                                 (int)(nNew * (i64)sizeof(u64)));
    if( !aNew ) return SQLITE_NOMEM;
    b->aSubtreeCount = aNew;
    b->nSubtreeCountAlloc = (int)nNew;
  }
  return SQLITE_OK;
}

static int builderGrowKeyBuf(ProllyNodeBuilder *b, int nAdd){
  i64 nNeeded;
  if( nAdd<0 ) return SQLITE_NOMEM;
  nNeeded = (i64)b->nKeyBytes + (i64)nAdd;
  if( nNeeded > (i64)0x7fffffff ) return SQLITE_NOMEM;
  if( nNeeded > (i64)b->nKeyBufAlloc ){
    i64 nNew = b->nKeyBufAlloc ? (i64)b->nKeyBufAlloc * 2 : (i64)PROLLY_BUILDER_INIT_BUF;
    u8 *pNew;
    while( nNew < nNeeded ){
      if( nNew > (i64)0x7fffffff/2 ){
        nNew = (i64)0x7fffffff;
        break;
      }
      nNew *= 2;
    }
    if( nNew < nNeeded ) return SQLITE_NOMEM;
    pNew = (u8*)sqlite3_realloc(b->pKeyBuf, (int)nNew);
    if( !pNew ) return SQLITE_NOMEM;
    b->pKeyBuf = pNew;
    b->nKeyBufAlloc = (int)nNew;
  }
  return SQLITE_OK;
}

static int builderGrowValBuf(ProllyNodeBuilder *b, int nAdd){
  i64 nNeeded;
  if( nAdd<0 ) return SQLITE_NOMEM;
  nNeeded = (i64)b->nValBytes + (i64)nAdd;
  if( nNeeded > (i64)0x7fffffff ) return SQLITE_NOMEM;
  if( nNeeded > (i64)b->nValBufAlloc ){
    i64 nNew = b->nValBufAlloc ? (i64)b->nValBufAlloc * 2 : (i64)PROLLY_BUILDER_INIT_BUF;
    u8 *pNew;
    while( nNew < nNeeded ){
      if( nNew > (i64)0x7fffffff/2 ){
        nNew = (i64)0x7fffffff;
        break;
      }
      nNew *= 2;
    }
    if( nNew < nNeeded ) return SQLITE_NOMEM;
    /* Size an oversize value to fit; the next add resumes doubling. */
    if( nAdd >= 1024*1024 && nNew > nNeeded ) nNew = nNeeded;
    pNew = (u8*)sqlite3_realloc(b->pValBuf, (int)nNew);
    if( !pNew ) return SQLITE_NOMEM;
    b->pValBuf = pNew;
    b->nValBufAlloc = (int)nNew;
  }
  return SQLITE_OK;
}

/* Write the last value's symbolic zero tail so pValBuf is physically complete. */
static int builderMaterializeZeroTail(ProllyNodeBuilder *b){
  int rc;
  int nTail = (int)b->nValZeroTail;
  int nPhys;
  if( nTail==0 ) return SQLITE_OK;
  nPhys = b->nValBytes - nTail;
  b->nValBytes = nPhys;
  rc = builderGrowValBuf(b, nTail);
  b->nValBytes = nPhys + nTail;
  if( rc ) return rc;
  memset(b->pValBuf + nPhys, 0, (size_t)nTail);
  b->nValZeroTail = 0;
  return SQLITE_OK;
}

static int builderAddCore(
  ProllyNodeBuilder *b,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nVal,
  u64 subtreeCount, int haveCount,
  i64 nZeroTail
){
  int rc;

  if( b->nItems>=PROLLY_NODE_MAX_ITEMS ){
    return SQLITE_FULL;
  }
  if( nZeroTail>0 ){
    assert( b->level==0 );
    if( nVal < 0 || nZeroTail > (i64)0x7fffffff
     || (i64)b->nValBytes + (i64)nVal + nZeroTail > (i64)0x7fffffff ){
      return SQLITE_NOMEM;
    }
  }

  rc = builderMaterializeZeroTail(b);
  if( rc ) return rc;

  rc = builderGrowOffsetsN(b, 1);
  if( rc ) return rc;

  rc = builderGrowKeyBuf(b, nKey);
  if( rc ) return rc;
  rc = builderGrowValBuf(b, nVal);
  if( rc ) return rc;

  if( haveCount ){
    rc = builderGrowSubtreeCounts(b);
    if( rc ) return rc;
  }

  if( b->nItems==0 ){
    b->aKeyOff[0] = 0;
    b->aValOff[0] = 0;
  }

  if( nKey > 0 ){
    memcpy(b->pKeyBuf + b->nKeyBytes, pKey, nKey);
    b->nKeyBytes += nKey;
  }
  b->aKeyOff[b->nItems + 1] = (u32)b->nKeyBytes;

  if( nVal > 0 ){
    memcpy(b->pValBuf + b->nValBytes, pVal, nVal);
  }
  b->nValBytes += nVal + (int)nZeroTail;
  if( nZeroTail>0 ){
    b->nValZeroTail = nZeroTail;
  }
  b->aValOff[b->nItems + 1] = (u32)b->nValBytes;

  if( haveCount ){
    b->aSubtreeCount[b->nItems] = subtreeCount;
  }

  b->nItems++;
  return SQLITE_OK;
}

int prollyNodeBuilderAdd(
  ProllyNodeBuilder *b,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nVal
){
  if( b->nValZeroTail==0
   && b->nItems < PROLLY_NODE_MAX_ITEMS
   && b->nItems + 2 <= b->nAlloc
   && nKey >= 0 && nVal >= 0
   && nKey <= b->nKeyBufAlloc - b->nKeyBytes
   && nVal <= b->nValBufAlloc - b->nValBytes ){
    int n = b->nItems;
    if( n==0 ){
      b->aKeyOff[0] = 0;
      b->aValOff[0] = 0;
    }
    if( nKey > 0 ){
      memcpy(b->pKeyBuf + b->nKeyBytes, pKey, (size_t)nKey);
      b->nKeyBytes += nKey;
    }
    b->aKeyOff[n + 1] = (u32)b->nKeyBytes;
    if( nVal > 0 ){
      memcpy(b->pValBuf + b->nValBytes, pVal, (size_t)nVal);
      b->nValBytes += nVal;
    }
    b->aValOff[n + 1] = (u32)b->nValBytes;
    b->nItems = n + 1;
    return SQLITE_OK;
  }
  return builderAddCore(b, pKey, nKey, pVal, nVal, 0, 0, 0);
}

int prollyNodeBuilderAddRun(
  ProllyNodeBuilder *b,
  const ProllyNode *pSrc,
  int iStart,
  int iEnd
){
  int nRun;
  int dst;
  u32 srcK0, srcK1, srcV0, srcV1;
  int nKeyAdd, nValAdd;
  u32 kDelta, vDelta;
  int k, rc;

  assert( b->level == 0 );
  assert( pSrc->level == 0 && pSrc->nValuePrefix == 0
       && pSrc->nDataPhys == pSrc->nData );
  if( iStart < 0 || iEnd < iStart || iEnd > (int)pSrc->nItems ){
    return SQLITE_ERROR;
  }
  nRun = iEnd - iStart;
  if( nRun == 0 ) return SQLITE_OK;
  if( b->nItems + nRun > PROLLY_NODE_MAX_ITEMS ){
    return SQLITE_FULL;
  }

  rc = builderMaterializeZeroTail(b);
  if( rc ) return rc;

  srcK0 = prollyNodeOffset(pSrc->pKeyOff, iStart);
  srcK1 = prollyNodeOffset(pSrc->pKeyOff, iEnd);
  srcV0 = prollyNodeOffset(pSrc->pValOff, iStart);
  srcV1 = prollyNodeOffset(pSrc->pValOff, iEnd);
  nKeyAdd = (int)(srcK1 - srcK0);
  nValAdd = (int)(srcV1 - srcV0);

  if( b->nItems + nRun + 1 > b->nAlloc ){
    rc = builderGrowOffsetsN(b, nRun);
    if( rc ) return rc;
  }
  if( nKeyAdd > b->nKeyBufAlloc - b->nKeyBytes ){
    rc = builderGrowKeyBuf(b, nKeyAdd);
    if( rc ) return rc;
  }
  if( nValAdd > b->nValBufAlloc - b->nValBytes ){
    rc = builderGrowValBuf(b, nValAdd);
    if( rc ) return rc;
  }

  dst = b->nItems;
  if( dst == 0 ){
    b->aKeyOff[0] = 0;
    b->aValOff[0] = 0;
  }

  kDelta = (u32)b->nKeyBytes - srcK0;
  vDelta = (u32)b->nValBytes - srcV0;

  if( nKeyAdd > 0 ){
    memcpy(b->pKeyBuf + b->nKeyBytes, pSrc->pKeyData + srcK0, (size_t)nKeyAdd);
    b->nKeyBytes += nKeyAdd;
  }
  if( nValAdd > 0 ){
    memcpy(b->pValBuf + b->nValBytes, pSrc->pValData + srcV0, (size_t)nValAdd);
    b->nValBytes += nValAdd;
  }

#if PROLLY_LITTLE_ENDIAN
  if( kDelta == 0 ){
    memcpy(b->aKeyOff + dst + 1,
           pSrc->pKeyOff + (iStart + 1)*4,
           (size_t)nRun * sizeof(u32));
  }else
#endif
  {
    for(k = 0; k < nRun; k++){
      b->aKeyOff[dst + 1 + k] =
          prollyNodeOffset(pSrc->pKeyOff, iStart + 1 + k) + kDelta;
    }
  }

  if( nValAdd == 0 ){
    u32 vConst = (u32)b->nValBytes;
    if( vConst == 0 ){
      memset(b->aValOff + dst + 1, 0, (size_t)nRun * sizeof(u32));
    }else{
      for(k = 0; k < nRun; k++){
        b->aValOff[dst + 1 + k] = vConst;
      }
    }
  }
#if PROLLY_LITTLE_ENDIAN
  else if( vDelta == 0 ){
    memcpy(b->aValOff + dst + 1,
           pSrc->pValOff + (iStart + 1)*4,
           (size_t)nRun * sizeof(u32));
  }
#endif
  else{
    for(k = 0; k < nRun; k++){
      b->aValOff[dst + 1 + k] =
          prollyNodeOffset(pSrc->pValOff, iStart + 1 + k) + vDelta;
    }
  }

  b->nItems = dst + nRun;
  return SQLITE_OK;
}

int prollyNodeBuilderAddWithCount(
  ProllyNodeBuilder *b,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nVal,
  u64 subtreeCount
){
  return builderAddCore(b, pKey, nKey, pVal, nVal, subtreeCount, 1, 0);
}

/* Value is pVal[0..nValPrefix) plus nZeroTail zeros, recorded symbolically
** until another entry is added or Finish materializes them. */
int prollyNodeBuilderAddZeroTail(
  ProllyNodeBuilder *b,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nValPrefix,
  i64 nZeroTail
){
  return builderAddCore(b, pKey, nKey, pVal, nValPrefix, 0, 0,
                        nZeroTail>0 ? nZeroTail : 0);
}

int prollyNodeBuilderFinish(ProllyNodeBuilder *b, u8 **ppOut, int *pnOut){
  i64 nZeroTail = 0;
  int rc = builderMaterializeZeroTail(b);
  if( rc ){
    *ppOut = 0;
    *pnOut = 0;
    return rc;
  }
  rc = prollyNodeBuilderFinishSparse(b, ppOut, pnOut, &nZeroTail);
  assert( rc!=SQLITE_OK || nZeroTail==0 );
  return rc;
}

int prollyNodeBuilderSize(const ProllyNodeBuilder *b, int *pnPhys, int *pnTotal){
  int writeCounts;
  i64 nOff, nTotal, nPhys;
  if( b->nItems==0 ){
    if( b->level!=0 ) return SQLITE_ERROR;
    assert( b->nValZeroTail==0 );
    *pnPhys = PROLLY_HDR_SIZE;
    *pnTotal = PROLLY_HDR_SIZE;
    return SQLITE_OK;
  }
  writeCounts = (b->level>0 && b->aSubtreeCount!=0) ? 1 : 0;
  nOff = (i64)(b->nItems + 1) * 4;
  nTotal = (i64)PROLLY_HDR_SIZE + nOff * 2 + (i64)b->nKeyBytes + (i64)b->nValBytes
         + (writeCounts ? (i64)b->nItems * 8 : 0);
  assert( b->nValZeroTail==0 || !writeCounts );
  nPhys = nTotal - b->nValZeroTail;
  if( nTotal<0 || nTotal>(i64)0x7fffffff
   || nPhys<0 || nPhys>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  *pnPhys = (int)nPhys;
  *pnTotal = (int)nTotal;
  return SQLITE_OK;
}

void prollyNodeBuilderFinishInto(const ProllyNodeBuilder *b, u8 *pBuf){
  int nOff, writeCounts;
  u8 flagsOut;
  u8 *pCur;
#if SQLITE_BYTEORDER!=1234
  int i;
#endif
  if( b->nItems==0 ){
    PROLLY_PUT_U32(pBuf + PROLLY_MAGIC_OFF, PROLLY_NODE_MAGIC);
    pBuf[PROLLY_LEVEL_OFF] = 0;
    PROLLY_PUT_U16(pBuf + PROLLY_COUNT_OFF, 0);
    pBuf[PROLLY_FLAGS_OFF] = (u8)(b->flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
    return;
  }
  writeCounts = (b->level>0 && b->aSubtreeCount!=0) ? 1 : 0;
  flagsOut = writeCounts ? (u8)(b->flags | PROLLY_NODE_SUBTREE_COUNTS)
                         : (u8)(b->flags & ~PROLLY_NODE_SUBTREE_COUNTS);
  nOff = (b->nItems + 1) * 4;
  PROLLY_PUT_U32(pBuf + PROLLY_MAGIC_OFF, PROLLY_NODE_MAGIC);
  pBuf[PROLLY_LEVEL_OFF] = b->level;
  PROLLY_PUT_U16(pBuf + PROLLY_COUNT_OFF, (u16)b->nItems);
  pBuf[PROLLY_FLAGS_OFF] = flagsOut;
  pCur = pBuf + PROLLY_HDR_SIZE;
#if SQLITE_BYTEORDER==1234
  memcpy(pCur, b->aKeyOff, nOff); pCur += nOff;
  memcpy(pCur, b->aValOff, nOff); pCur += nOff;
#else
  for(i=0; i<=b->nItems; i++){ PROLLY_PUT_U32(pCur, b->aKeyOff[i]); pCur += 4; }
  for(i=0; i<=b->nItems; i++){ PROLLY_PUT_U32(pCur, b->aValOff[i]); pCur += 4; }
#endif
  if( b->nKeyBytes>0 ){ memcpy(pCur, b->pKeyBuf, b->nKeyBytes); pCur += b->nKeyBytes; }
  if( b->nValBytes>0 ){
    int nValPhys = b->nValBytes - (int)b->nValZeroTail;
    if( nValPhys>0 ){ memcpy(pCur, b->pValBuf, nValPhys); pCur += nValPhys; }
  }
  if( writeCounts ){
#if SQLITE_BYTEORDER==1234
    memcpy(pCur, b->aSubtreeCount, b->nItems * 8);
#else
    for(i=0; i<b->nItems; i++){
      u64 v = b->aSubtreeCount[i];
      PROLLY_PUT_U32(pCur, (u32)v);
      PROLLY_PUT_U32(pCur + 4, (u32)(v >> 32));
      pCur += 8;
    }
#endif
  }
}

/* Like Finish, but *ppOut omits the final *pnZeroTail zeros (*pnOut is
** still logical). Only leaves: the value region is last. */
int prollyNodeBuilderFinishSparse(ProllyNodeBuilder *b, u8 **ppOut, int *pnOut,
                                  i64 *pnZeroTail){
  int nPhys = 0, nTotal = 0, rc;
  u8 *pBuf;
  *ppOut = 0; *pnOut = 0; *pnZeroTail = 0;
  rc = prollyNodeBuilderSize(b, &nPhys, &nTotal);
  if( rc!=SQLITE_OK ) return rc;
  pBuf = (u8*)sqlite3_malloc(nPhys + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;
  prollyNodeBuilderFinishInto(b, pBuf);
  memset(pBuf + nPhys, 0, PROLLY_NODE_BUFFER_SLOP);
  *ppOut = pBuf;
  *pnOut = nTotal;
  *pnZeroTail = b->nValZeroTail;
  return SQLITE_OK;
}

void prollyNodeBuilderReset(ProllyNodeBuilder *b){
  b->nItems = 0;
  b->nKeyBytes = 0;
  b->nValBytes = 0;
  b->nValZeroTail = 0;
}

void prollyNodeBuilderFree(ProllyNodeBuilder *b){
  sqlite3_free(b->aKeyOff);
  sqlite3_free(b->aValOff);
  sqlite3_free(b->pKeyBuf);
  sqlite3_free(b->pValBuf);
  sqlite3_free(b->aSubtreeCount);
  memset(b, 0, sizeof(*b));
}

int prollyCompareKeys(
  u8 flags,
  const u8 *pKey1, int nKey1, i64 iKey1,
  const u8 *pKey2, int nKey2, i64 iKey2
){
  if( flags & PROLLY_NODE_INTKEY ){
    if( iKey1 < iKey2 ) return -1;
    if( iKey1 > iKey2 ) return +1;
    return 0;
  }else{
    int n = nKey1 < nKey2 ? nKey1 : nKey2;
    int c = n>0 ? memcmp(pKey1, pKey2, n) : 0;
    if( c != 0 ) return c;
    if( nKey1 < nKey2 ) return -1;
    if( nKey1 > nKey2 ) return 1;
    return 0;
  }
}

#endif
