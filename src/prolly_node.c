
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

#define OFF16(v) (u8)((v) & 0xff), (u8)(((v) >> 8) & 0xff)
#define OFF_T1(S,b) OFF16(b), OFF16((b)+(S)), OFF16((b)+2*(S)), OFF16((b)+3*(S))
#define OFF_T2(S,b) OFF_T1(S,b), OFF_T1(S,(b)+4*(S)), \
                    OFF_T1(S,(b)+8*(S)), OFF_T1(S,(b)+12*(S))
#define OFF_T3(S,b) OFF_T2(S,b), OFF_T2(S,(b)+16*(S)), \
                    OFF_T2(S,(b)+32*(S)), OFF_T2(S,(b)+48*(S))
#define OFF_T4(S,b) OFF_T3(S,b), OFF_T3(S,(b)+64*(S)), \
                    OFF_T3(S,(b)+128*(S)), OFF_T3(S,(b)+192*(S))
#define OFF_T5(S,b) OFF_T4(S,b), OFF_T4(S,(b)+256*(S)), \
                    OFF_T4(S,(b)+512*(S)), OFF_T4(S,(b)+768*(S))
#define OFF_T6(S,b) OFF_T5(S,b), OFF_T5(S,(b)+1024*(S)), \
                    OFF_T5(S,(b)+2048*(S)), OFF_T5(S,(b)+3072*(S))
#define PROLLY_OFF_TABLE_BYTES ((PROLLY_NODE_MAX_ITEMS + 1) * 2)
/* A node that is not wide holds at most this many child addresses. */
#define PROLLY_NARROW_CHILD_MAX (0xffff / PROLLY_HASH_SIZE)
static const u8 aOffIntKey[PROLLY_OFF_TABLE_BYTES] = {
  OFF_T6(8,0), OFF16(8*PROLLY_NODE_MAX_ITEMS)
};
static const u8 aOffChild[PROLLY_OFF_TABLE_BYTES] = {
  OFF_T6(PROLLY_HASH_SIZE,0), OFF16(PROLLY_HASH_SIZE*PROLLY_NODE_MAX_ITEMS)
};
static const u8 aOffZero[PROLLY_OFF_TABLE_BYTES];
#undef OFF16
#undef OFF_T1
#undef OFF_T2
#undef OFF_T3
#undef OFF_T4
#undef OFF_T5
#undef OFF_T6

void prollyNodeLocateTables(ProllyNode *pNode){
  const u8 *pCur = pNode->pData + PROLLY_HDR_SIZE;
  u8 f = pNode->flags;
  int n = ((int)pNode->nItems + 1) * PROLLY_OFFW(f);
  if( pNode->nItems==0 ){
    pNode->pKeyOff = 0;
    pNode->pValOff = 0;
    pNode->pKeyData = pCur;
    return;
  }
  if( (f & (PROLLY_NODE_INTKEY|PROLLY_NODE_WIDE))==PROLLY_NODE_INTKEY ){
    pNode->pKeyOff = aOffIntKey;
  }else{
    pNode->pKeyOff = pCur;
    pCur += n;
  }
  if( f & PROLLY_NODE_WIDE ){
    pNode->pValOff = pCur;
    pCur += n;
  }else if( pNode->level>0 ){
    pNode->pValOff = aOffChild;
  }else if( f & PROLLY_NODE_NOVALS ){
    pNode->pValOff = aOffZero;
  }else{
    pNode->pValOff = pCur;
    pCur += n;
  }
  pNode->pKeyData = pCur;
}

/* Header checks shared by the parsers. Leaves the tables located and
** *pnHead at the bytes before the key data. */
static SQLITE_INLINE int nodeParseHeader(
  ProllyNode *pNode, const u8 *pData, int nData, int nDataPhys, int *pnHead
){
  u8 level, flags, keyFlag;
  u16 count;
  if( nData<PROLLY_HDR_SIZE || nDataPhys<PROLLY_HDR_SIZE
   || PROLLY_GET_U32(pData + PROLLY_MAGIC_OFF)!=PROLLY_NODE_MAGIC ){
    return SQLITE_CORRUPT;
  }
  level = pData[PROLLY_LEVEL_OFF];
  count = PROLLY_GET_U16(pData + PROLLY_COUNT_OFF);
  flags = pData[PROLLY_FLAGS_OFF];
  keyFlag = flags & (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY);
  if( count>PROLLY_NODE_MAX_ITEMS
   || (flags & (u8)~PROLLY_NODE_PERSIST_FLAGS)
   || (keyFlag!=PROLLY_NODE_INTKEY && keyFlag!=PROLLY_NODE_BLOBKEY)
   || ((flags & PROLLY_NODE_SUBTREE_COUNTS) && level==0)
   || ((flags & PROLLY_NODE_NOVALS)
        && (level>0 || (flags & PROLLY_NODE_WIDE)))
   || (count==0 && (level>0 || !(flags & PROLLY_NODE_NOVALS)))
   || (level>0 && !(flags & PROLLY_NODE_WIDE)
        && count>PROLLY_NARROW_CHILD_MAX) ){
    return SQLITE_CORRUPT;
  }
  pNode->pData = pData;
  pNode->level = level;
  pNode->flags = flags;
  pNode->nItems = count;
  prollyNodeLocateTables(pNode);
  *pnHead = (int)(pNode->pKeyData - pData);
  return nDataPhys<*pnHead ? SQLITE_CORRUPT : SQLITE_OK;
}

/* Whether the shape flags are the ones these sizes call for. */
static SQLITE_INLINE int nodeShapeIsCanonical(
  const ProllyNode *pNode, u32 nKey, u32 nVal
){
  ProllyNodeShape sh;
  prollyNodeShapeInit(&sh, pNode->level, pNode->flags, pNode->nItems,
                      nKey, nVal);
  return sh.flags==pNode->flags;
}

int prollyNodeParseSparse(ProllyNode *pNode, const u8 *pData, int nData,
                          int nDataPhys){
  u16 count;
  int ow;
  int minSize;
  i64 expectedSize;
  u32 totalKeyBytes;
  u32 totalValBytes;
  int i;
  int hasCounts;
  int rc;
  u32 fixedLen = 0;
  u32 minKeyLen = 0xffffffffU;
  int bFixedKey = 1;
  u32 prevKeyOff = 0;
  u32 prevValOff = 0;

  memset(pNode, 0, sizeof(*pNode));
  if( nDataPhys>nData ) return SQLITE_CORRUPT;
  rc = nodeParseHeader(pNode, pData, nData, nDataPhys, &minSize);
  if( rc!=SQLITE_OK ) return rc;
  pNode->nData = nData;
  pNode->nDataPhys = nDataPhys;
  count = pNode->nItems;
  ow = PROLLY_OFFW(pNode->flags);
  hasCounts = (pNode->flags & PROLLY_NODE_SUBTREE_COUNTS) ? 1 : 0;

  if( count==0 ){
    pNode->pValData = pNode->pKeyData;
    return SQLITE_OK;
  }

  totalKeyBytes = prollyNodeOffset(pNode->pKeyOff, count, ow);
  totalValBytes = prollyNodeOffset(pNode->pValOff, count, ow);
  if( totalKeyBytes > (u32)nData || totalValBytes > (u32)nData
   || !nodeShapeIsCanonical(pNode, totalKeyBytes, totalValBytes) ){
    return SQLITE_CORRUPT;
  }

  pNode->pValData = pNode->pKeyData + totalKeyBytes;

  expectedSize = (i64)minSize + totalKeyBytes + totalValBytes;
  if( hasCounts ) expectedSize += (i64)count * 8;
  if( expectedSize != nData ) return SQLITE_CORRUPT;
  if( nDataPhys<nData ){
    if( pNode->level!=0 || hasCounts ) return SQLITE_CORRUPT;
    if( nDataPhys < minSize + (int)totalKeyBytes ) return SQLITE_CORRUPT;
  }else if( nDataPhys!=nData ){
    return SQLITE_CORRUPT;
  }

  if( hasCounts ) pNode->pSubtreeCounts = pNode->pValData + totalValBytes;

  if( prollyNodeOffset(pNode->pKeyOff, 0, ow)!=0
   || prollyNodeOffset(pNode->pValOff, 0, ow)!=0 ){
    return SQLITE_CORRUPT;
  }
  for(i=1; i<=count; i++){
    u32 keyOff = prollyNodeOffset(pNode->pKeyOff, i, ow);
    u32 valOff = prollyNodeOffset(pNode->pValOff, i, ow);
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
    if( i==1 ) fixedLen = keyLen;
    else if( keyLen != fixedLen ) bFixedKey = 0;
    if( keyLen < minKeyLen ) minKeyLen = keyLen;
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
    u32 lastOff = prollyNodeOffset(pNode->pKeyOff, count - 1, ow);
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
  int hasCounts, ow, nHead = 0;
  u32 totalKeyBytes, totalValBytes;
  pNode->nData = nData; pNode->nDataPhys = nData;
  pNode->nValuePrefix = 0; pNode->fixedKeyLen = 0; pNode->commonPrefixLen = 0;
  pNode->minKeyLen = 0; pNode->firstKeyByte = 0; pNode->auxFlags = 0;
  pNode->pSubtreeCounts = 0;
  if( bValidate ){
    int rc = nodeParseHeader(pNode, pData, nData, nData, &nHead);
    if( rc!=SQLITE_OK ) return rc;
  }else{
    pNode->pData = pData;
    pNode->level = pData[PROLLY_LEVEL_OFF];
    pNode->nItems = PROLLY_GET_U16(pData + PROLLY_COUNT_OFF);
    pNode->flags = pData[PROLLY_FLAGS_OFF];
    prollyNodeLocateTables(pNode);
    nHead = (int)(pNode->pKeyData - pData);
  }
  count = pNode->nItems;
  hasCounts = (pNode->flags & PROLLY_NODE_SUBTREE_COUNTS) ? 1 : 0;
  if( count==0 ){
    pNode->pValData = pNode->pKeyData;
    return SQLITE_OK;
  }
  ow = PROLLY_OFFW(pNode->flags);
  totalKeyBytes = prollyNodeOffset(pNode->pKeyOff, count, ow);
  totalValBytes = prollyNodeOffset(pNode->pValOff, count, ow);
  if( bValidate && ((i64)nHead + (i64)totalKeyBytes + (i64)totalValBytes
        + (hasCounts ? (i64)count * 8 : 0) != nData
     || prollyNodeOffset(pNode->pKeyOff, 0, ow)!=0
     || prollyNodeOffset(pNode->pValOff, 0, ow)!=0
     || !nodeShapeIsCanonical(pNode, totalKeyBytes, totalValBytes)
     || (pNode->level>0 && totalValBytes!=(u32)count * PROLLY_HASH_SIZE)) ){
    return SQLITE_CORRUPT;
  }
  pNode->pValData = pNode->pKeyData + totalKeyBytes;
  pNode->auxFlags = (totalValBytes == 0)
      ? PROLLY_NODE_AUX_ZERO_VALUES : PROLLY_NODE_AUX_NONZERO_VALS;
  if( hasCounts ) pNode->pSubtreeCounts = pNode->pValData + totalValBytes;
  if( pNode->flags & PROLLY_NODE_INTKEY ){
    if( bValidate && totalKeyBytes!=(u32)count * 8 ) return SQLITE_CORRUPT;
    pNode->fixedKeyLen = 8; pNode->minKeyLen = 8;
    return SQLITE_OK;
  }
  {
    u32 prev = prollyNodeOffset(pNode->pKeyOff, 1, ow);
    u32 fixedLen = prev, minLen = prev;
    int bFixed = 1, i;
    for(i=2; i<=count; i++){
      u32 cur = prollyNodeOffset(pNode->pKeyOff, i, ow);
      u32 klen;
      if( bValidate && cur < prev ) return SQLITE_CORRUPT;
      klen = cur - prev; prev = cur;
      if( klen!=fixedLen ) bFixed = 0;
      if( klen<minLen ) minLen = klen;
    }
    pNode->minKeyLen = minLen > 0xffffU ? 0xffffU : (u16)minLen;
    if( bFixed && fixedLen>0 && fixedLen<=0xffffU ) pNode->fixedKeyLen = (u16)fixedLen;
    if( count>=2 && minLen>0 ){
      u32 lastOff = prollyNodeOffset(pNode->pKeyOff, count - 1, ow);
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
    u32 off0 = prollyNodeOffset(pNode->pKeyOff, i, PROLLY_OFFW(pNode->flags));
    u32 off1 = prollyNodeOffset(pNode->pKeyOff, i+1, PROLLY_OFFW(pNode->flags));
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
  off = prollyNodeOffset(pNode->pValOff, i, PROLLY_OFFW(pNode->flags));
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
# define PROLLY_PF_VAR(p) \
    __builtin_prefetch((p) + prollyNodeOffset(pKeyOff, lMid, ow), 0, 3); \
    __builtin_prefetch((p) + prollyNodeOffset(pKeyOff, rMid, ow), 0, 3);
# define PROLLY_BSEARCH_FIX_2PHASE(STEP_STMT) do {                 \
    while( hi - lo >= 8 ){                                         \
      int half = (hi - lo) >> 1, mid = lo + half;                  \
      size_t halfBytes = (size_t)half * uStride;                   \
      const u8 *pMid = pLo + halfBytes;                            \
      __builtin_prefetch(pLo + (halfBytes >> 1), 0, 3);            \
      __builtin_prefetch(pMid + uStride + (halfBytes >> 1), 0, 3); \
      STEP_STMT                                                    \
    }                                                              \
    while( lo < hi ){                                              \
      int half = (hi - lo) >> 1, mid = lo + half;                  \
      const u8 *pMid = pLo + (size_t)half * uStride;               \
      STEP_STMT                                                    \
    }                                                              \
  } while(0)
# define PROLLY_BSEARCH_2PHASE(PREFETCH_STMT, STEP_STMT) do { \
    while( hi - lo >= 8 ){                                    \
      int mid = lo + ((hi - lo) >> 1);                        \
      int lMid = lo + ((mid - lo) >> 1);                      \
      int rMid = (mid + 1) + ((hi - mid - 1) >> 1);           \
      PREFETCH_STMT                                           \
      STEP_STMT                                               \
    }                                                         \
    while( lo < hi ){                                         \
      int mid = lo + ((hi - lo) >> 1);                        \
      STEP_STMT                                               \
    }                                                         \
  } while(0)
#else
# define PROLLY_PF_VAR(p)
# define PROLLY_BSEARCH_FIX_2PHASE(STEP_STMT) do {                 \
    while( lo < hi ){                                              \
      int half = (hi - lo) >> 1, mid = lo + half;                  \
      const u8 *pMid = pLo + (size_t)half * uStride;               \
      STEP_STMT                                                    \
    }                                                              \
  } while(0)
# define PROLLY_BSEARCH_2PHASE(PREFETCH_STMT, STEP_STMT) do { \
    while( lo < hi ){                                         \
      int mid = lo + ((hi - lo) >> 1);                        \
      STEP_STMT                                               \
    }                                                         \
  } while(0)
#endif

static int searchBlobFixed(
  const ProllyNode *pNode, const u8 *pKey, int nKey, int prefix,
  int *pRes, ProllyStats *pStats
){
  int nItems = pNode->nItems, stride = pNode->fixedKeyLen;
  size_t uStride = (size_t)stride;
  int lo = 0, hi = nItems;
  int nMin = nKey < stride ? nKey : stride;
  int nCmp = nMin - prefix, ltThresh = stride < nKey ? 1 : 0;
  u64 nIter = 0;
  const u8 *pKeyData = pNode->pKeyData;

  if( nMin >= 8 && nCmp <= 8 ){
    int off = nMin - 8;
    u64 keyWord = PROLLY_GET_BE64(pKey + off);
    const u8 *pLo = pKeyData + off;
    if( ltThresh ){
      PROLLY_BSEARCH_FIX_2PHASE({
        u64 midWord = PROLLY_GET_BE64(pMid);
        nIter++;
        if( midWord <= keyWord ){ lo = mid + 1; pLo = pMid + uStride; }
        else{ hi = mid; }
      });
    }else{
      PROLLY_BSEARCH_FIX_2PHASE({
        u64 midWord = PROLLY_GET_BE64(pMid);
        nIter++;
        if( midWord < keyWord ){ lo = mid + 1; pLo = pMid + uStride; }
        else{ hi = mid; }
      });
    }
    prollyStatAdd(pStats, nCompare, nIter);
    if( lo >= nItems ){ *pRes = 1; return nItems - 1; }
    if( nKey != stride ){ *pRes = -1; return lo; }
    *pRes = PROLLY_GET_BE64(pLo) == keyWord ? 0 : -1;
    return lo;
  }

  {
    const u8 *pKeyTail = prefix ? pKey + prefix : pKey;
    const u8 *pLo = pKeyData + prefix;
    if( nCmp > 8 ){
      u64 keyWord0 = PROLLY_GET_BE64(pKeyTail);
      PROLLY_BSEARCH_FIX_2PHASE({
        u64 midWord0 = PROLLY_GET_BE64(pMid);
        nIter++;
        if( midWord0 != keyWord0 ){
          if( midWord0 < keyWord0 ){ lo = mid + 1; pLo = pMid + uStride; }
          else{ hi = mid; }
        }else{
          int c = prollyKeyComparePrefix(pMid + 8, pKeyTail + 8, nCmp - 8);
          if( c == 0 && nKey == stride ){
            prollyStatAdd(pStats, nCompare, nIter);
            *pRes = 0;
            return mid;
          }
          if( c < ltThresh ){ lo = mid + 1; pLo = pMid + uStride; }
          else{ hi = mid; }
        }
      });
    }else{
      while( lo < hi ){
        int half = (hi - lo) >> 1, mid = lo + half;
        const u8 *pMid = pLo + (size_t)half * uStride;
        int c = prollyKeyComparePrefix(pMid, pKeyTail, nCmp);
        nIter++;
        if( c == 0 && nKey == stride ){
          prollyStatAdd(pStats, nCompare, nIter);
          *pRes = 0;
          return mid;
        }
        if( c < ltThresh ){ lo = mid + 1; pLo = pMid + uStride; }
        else{ hi = mid; }
      }
    }
    prollyStatAdd(pStats, nCompare, nIter);
    if( lo >= nItems ){ *pRes = 1; return nItems - 1; }
    *pRes = -1;
    return lo;
  }
}

static int searchBlobVar(
  const ProllyNode *pNode,
  const u8 *pKey,
  int nKey,
  int prefix,
  int *pRes,
  ProllyStats *pStats
){
  int nItems = pNode->nItems;
  int lo = 0, hi = nItems;
  u64 nIter = 0;
  const u8 *pKeyOff = pNode->pKeyOff;
  const int ow = PROLLY_OFFW(pNode->flags);
  const u8 *pBase = pNode->pKeyData + prefix;
  const u8 *pKeyTail = prefix ? pKey + prefix : pKey;
  int nKeyTail = nKey - prefix;
  int minTail = (int)pNode->minKeyLen - prefix;

  if( nKeyTail > 0 && nKeyTail <= 8 && nKey >= 8 && (int)pNode->minKeyLen >= nKey ){
    int off = nKey - 8;
    u64 keyWord = PROLLY_GET_BE64(pKey + off);
    const u8 *pOffBase = pNode->pKeyData + off;
    PROLLY_BSEARCH_2PHASE(PROLLY_PF_VAR(pOffBase), {
      u32 off0 = prollyNodeOffset(pKeyOff, mid, ow);
      u64 midWord = PROLLY_GET_BE64(pOffBase + off0);
      nIter++;
      lo = midWord < keyWord ? (mid + 1) : lo;
      hi = midWord < keyWord ? hi : mid;
    });
    prollyStatAdd(pStats, nCompare, nIter);
    if( lo >= nItems ){ *pRes = 1; return nItems - 1; }
    {
      u32 off0 = prollyNodeOffset(pKeyOff, lo, ow);
      u32 off1 = prollyNodeOffset(pKeyOff, lo + 1, ow);
      *pRes = ((int)(off1 - off0) == nKey
               && PROLLY_GET_BE64(pOffBase + off0) == keyWord) ? 0 : -1;
    }
    return lo;
  }

  if( nKeyTail > 0 && nKeyTail <= 8 && minTail >= 8 ){
    u64 keyWord = 0;
    u64 mask = ~(u64)0 << ((8 - nKeyTail) * 8);
    int b;
    for(b = 0; b < nKeyTail; b++) keyWord = (keyWord << 8) | pKeyTail[b];
    keyWord <<= (8 - nKeyTail) * 8;
    PROLLY_BSEARCH_2PHASE(PROLLY_PF_VAR(pBase), {
      u32 off0 = prollyNodeOffset(pKeyOff, mid, ow);
      u64 midWord = PROLLY_GET_BE64(pBase + off0) & mask;
      nIter++;
      lo = midWord < keyWord ? (mid + 1) : lo;
      hi = midWord < keyWord ? hi : mid;
    });
    prollyStatAdd(pStats, nCompare, nIter);
    if( lo >= nItems ){ *pRes = 1; return nItems - 1; }
    {
      u32 off0 = prollyNodeOffset(pKeyOff, lo, ow);
      u32 off1 = prollyNodeOffset(pKeyOff, lo + 1, ow);
      int nLoTail = (int)(off1 - off0) - prefix;
      *pRes = (nLoTail == nKeyTail
               && (PROLLY_GET_BE64(pBase + off0) & mask) == keyWord) ? 0 : -1;
    }
    return lo;
  }

  if( nKeyTail > 8 && minTail >= 8 ){
    u64 keyWord0 = PROLLY_GET_BE64(pKeyTail);
    PROLLY_BSEARCH_2PHASE(PROLLY_PF_VAR(pBase), {
      u32 off0 = prollyNodeOffset(pKeyOff, mid, ow);
      u64 midWord0 = PROLLY_GET_BE64(pBase + off0);
      int bLess;
      nIter++;
      if( midWord0 != keyWord0 ){
        bLess = midWord0 < keyWord0;
      }else{
        u32 off1 = prollyNodeOffset(pKeyOff, mid + 1, ow);
        int nMidTail = (int)(off1 - off0) - prefix;
        int nCmp = (nMidTail < nKeyTail ? nMidTail : nKeyTail) - 8;
        int c = prollyKeyComparePrefix(pBase + off0 + 8, pKeyTail + 8, nCmp);
        if( c == 0 ) c = nMidTail - nKeyTail;
        bLess = c < 0;
      }
      lo = bLess ? (mid + 1) : lo;
      hi = bLess ? hi : mid;
    });
  }else{
    while( lo < hi ){
      int mid = lo + ((hi - lo) >> 1);
      u32 off0 = prollyNodeOffset(pKeyOff, mid, ow);
      u32 off1 = prollyNodeOffset(pKeyOff, mid + 1, ow);
      int nMidTail = (int)(off1 - off0) - prefix;
      int nCmp = nMidTail < nKeyTail ? nMidTail : nKeyTail;
      int c = prollyKeyComparePrefix(pBase + off0, pKeyTail, nCmp);
      if( c == 0 ) c = nMidTail - nKeyTail;
      nIter++;
      lo = c < 0 ? (mid + 1) : lo;
      hi = c < 0 ? hi : mid;
    }
  }
  prollyStatAdd(pStats, nCompare, nIter);
  if( lo >= nItems ){ *pRes = 1; return nItems - 1; }
  {
    u32 off0 = prollyNodeOffset(pKeyOff, lo, ow);
    u32 off1 = prollyNodeOffset(pKeyOff, lo + 1, ow);
    int nLoTail = (int)(off1 - off0) - prefix;
    *pRes = (nLoTail == nKeyTail
             && prollyKeyComparePrefix(pBase + off0, pKeyTail, nKeyTail)==0)
            ? 0 : -1;
  }
  return lo;
}
#undef PROLLY_PF_VAR
#undef PROLLY_BSEARCH_FIX_2PHASE
#undef PROLLY_BSEARCH_2PHASE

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
  int nItems = pNode->nItems, lo = 0, hi = nItems;
  u64 key = ((u64)intKey) ^ ((u64)1 << 63), midKey, nIter = 0;
  const u8 *pKeyData = pNode->pKeyData;

  if( nItems==0 ){ *pRes = -1; return 0; }
  while( lo<hi ){
    int mid = lo + ((hi - lo) >> 1);
    nIter++;
    midKey = prollyReadEncodedIntKey(pKeyData + (size_t)mid * 8);
    if( midKey<key ) lo = mid + 1;
    else hi = mid;
  }
  prollyStatAdd(pStats, nCompare, nIter);
  if( lo>=nItems ){ *pRes = 1; return nItems - 1; }
  midKey = prollyReadEncodedIntKey(pKeyData + (size_t)lo * 8);
  *pRes = key==midKey ? 0 : -1;
  return lo;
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
  const u8 *pKeyOff, int ow, const u8 *pBase, int prefix, int idx, u32 o0,
  const u8 *pKeyTail, int nKeyTail
){
  u32 o1 = prollyNodeOffset(pKeyOff, idx + 1, ow);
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
  const u8 *pKeyOff, int ow, const u8 *pOffBase, int idx, u64 keyWord, int nKey
){
  u32 o0 = prollyNodeOffset(pKeyOff, idx, ow);
  u64 w = PROLLY_GET_BE64(pOffBase + o0);
  if( w != keyWord ) return w < keyWord ? -1 : 1;
  return (int)(prollyNodeOffset(pKeyOff, idx + 1, ow) - o0) - nKey;
}

static SQLITE_INLINE int cmpRunVarLong(
  const u8 *pKeyOff, int ow, const u8 *pBase, int prefix, int idx,
  u64 keyWord0, const u8 *pKeyTail, int nKeyTail
){
  u32 o0 = prollyNodeOffset(pKeyOff, idx, ow);
  u64 w0 = PROLLY_GET_BE64(pBase + o0);
  if( w0 != keyWord0 ) return w0 < keyWord0 ? -1 : 1;
  return cmpRunVarLongTie(pKeyOff, ow, pBase, prefix, idx, o0, pKeyTail, nKeyTail);
}

static SQLITE_INLINE int cmpRunVarGen(
  const u8 *pKeyOff, int ow, const u8 *pBase, int prefix, int idx,
  const u8 *pKeyTail, int nKeyTail
){
  u32 o0 = prollyNodeOffset(pKeyOff, idx, ow);
  u32 o1 = prollyNodeOffset(pKeyOff, idx + 1, ow);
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
  const int ow = PROLLY_OFFW(pNode->flags);
  const u8 *pBase = pNode->pKeyData + prefix;
  const u8 *pKeyTail = prefix ? pKey + prefix : pKey;
  int nKeyTail = nKey - prefix;
  int minTail = (int)pNode->minKeyLen - prefix;

  if( nKeyTail > 0 && nKeyTail <= 8 && nKey >= 8
   && (int)pNode->minKeyLen >= nKey ){
    int off = nKey - 8;
    u64 keyWord = PROLLY_GET_BE64(pKey + off);
    const u8 *pOffBase = pNode->pKeyData + off;
    PROLLY_GALLOP_BISECT(idx, cmpRunVarWord(pKeyOff, ow, pOffBase, idx, keyWord, nKey));
  }
  if( nKeyTail >= 8 && minTail >= 8 ){
    u64 keyWord0 = PROLLY_GET_BE64(pKeyTail);
    PROLLY_GALLOP_BISECT(idx, cmpRunVarLong(pKeyOff, ow, pBase, prefix, idx,
                                            keyWord0, pKeyTail, nKeyTail));
  }
  PROLLY_GALLOP_BISECT(idx, cmpRunVarGen(pKeyOff, ow, pBase, prefix, idx,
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

int prollyNodeSpliceLeaf(
  const ProllyNode *pLeaf, u8 flags, int idx, int isIns,
  const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  u8 **ppData, int *pnData
){
  ProllyLeafSplice sp;
  u8 *pBuf;
  int rc = prollyNodeSpliceLeafPlan(&sp, pLeaf, flags, idx, isIns, nKey, nVal);
  if( rc!=SQLITE_OK ) return rc;
  pBuf = (u8*)sqlite3_malloc((int)sp.nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;
  prollyNodeSpliceLeafInto(&sp, pLeaf, idx, isIns, pKey, pVal, pBuf);
  memset(pBuf + sp.nTotal, 0, PROLLY_NODE_BUFFER_SLOP);
  *ppData = pBuf;
  *pnData = (int)sp.nTotal;
  return SQLITE_OK;
}

/* Header and offset tables of a leaf whose keys stay and whose value sizes
** change from item iFirst on. Returns the offset of value entry iFirst+1, or
** of the key data when the result has no value table; *pbSame is set when
** the bytes before that were copied unchanged. */
static int leafReplaceHead(
  const ProllyNode *pLeaf, const ProllyNodeShape *pSh, int iFirst,
  u8 *pBuf, int *pbSame
){
  int nItems = (int)pLeaf->nItems;
  int wIn = PROLLY_OFFW(pLeaf->flags);
  int iValTab = 8 + pSh->nKTab;
  int iEnd = iValTab + (pSh->nVTab ? (iFirst + 1) * pSh->ow : 0);
  *pbSame = pSh->nVTab && wIn==pSh->ow
         && !(pLeaf->flags & PROLLY_NODE_NOVALS);
  if( *pbSame ){
    memcpy(pBuf, pLeaf->pData, (size_t)iEnd);
  }else{
    memcpy(pBuf, pLeaf->pData, 8);
    if( pSh->nKTab ){
      prollyNodeCopyOffsets(pBuf + 8, pSh->ow, pLeaf->pKeyOff, wIn, nItems + 1);
    }
    if( pSh->nVTab ){
      prollyNodeCopyOffsets(pBuf + iValTab, pSh->ow, pLeaf->pValOff, wIn,
                            iFirst + 1);
    }
  }
  pBuf[7] = pSh->flags;
  return iEnd;
}

int prollyNodeSpliceLeafReplace(
  const ProllyNode *pLeaf, u8 flags, int idx,
  const u8 *pVal, int nVal,
  u8 **ppData, int *pnData, u64 *pDirty
){
  int nItems = (int)pLeaf->nItems;
  int wIn = PROLLY_OFFW(pLeaf->flags);
  u32 nKeyBytes = prollyNodeOffset(pLeaf->pKeyOff, nItems, wIn);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nItems, wIn);
  u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx, wIn);
  u32 v1 = prollyNodeOffset(pLeaf->pValOff, idx + 1, wIn);
  i64 delta = (i64)nVal - (i64)(v1 - v0);
  i64 nNewV = (i64)nOldV + delta;
  ProllyNodeShape sh;
  i64 nTotal;
  u8 *pBuf, *pCur;
  int i, valOffStart, valDataStart, bSame;
  u64 dirty;

  prollyNodeLeafShape(&sh, flags, nItems, nKeyBytes, nNewV);
  nTotal = 8 + (i64)sh.nKTab + sh.nVTab + (i64)nKeyBytes + nNewV;
  if( nVal<0 || nNewV<0 || nNewV>(i64)0xffffffffU
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  pBuf = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;

  valOffStart = leafReplaceHead(pLeaf, &sh, idx, pBuf, &bSame);
  pCur = pBuf + valOffStart;
  if( sh.nVTab ){
    for(i=idx + 1; i<=nItems; i++){
      prollyNodePutOffset(pCur, 0, sh.ow,
                          prollyNodeOffset(pLeaf->pValOff, i, wIn) + (u32)delta);
      pCur += sh.ow;
    }
  }
  if( nKeyBytes>0 ){
    memcpy(pCur, pLeaf->pKeyData, nKeyBytes);
    pCur += nKeyBytes;
  }
  valDataStart = (int)(pCur - pBuf) + (int)v0;
  pCur = prollyNodeCopySpliced(pCur, pLeaf->pValData, v0, v1, nOldV,
                               pVal, (u32)nVal);
  assert( (int)(pCur - pBuf) == (int)nTotal );
  memset(pCur, 0, PROLLY_NODE_BUFFER_SLOP);

  dirty = prollyHashDirtyRange(valOffStart, (nItems - idx) * sh.ow)
        | prollyHashDirtyRange(valDataStart, (int)nTotal - valDataStart);
  if( pBuf[7] != pLeaf->pData[7] ) dirty |= 1;
  if( valDataStart == (int)nTotal && nTotal > 0 ){
    dirty |= prollyHashDirtyRange((int)nTotal - 1, 1);
  }
  if( !bSame ) dirty = ~(u64)0;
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
    int iVal = valBase + (int)prollyNodeOffset(pLeaf->pValOff, aIdx[k], PROLLY_OFFW(pLeaf->flags));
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

static i64 leafMultiReplaceValBytes(
  const ProllyNode *pLeaf, const int *aIdx, const int *anVal, int nEdits
){
  int wIn = PROLLY_OFFW(pLeaf->flags), k;
  i64 nNewV = prollyNodeOffset(pLeaf->pValOff, pLeaf->nItems, wIn);
  for(k=0; k<nEdits; k++){
    u32 v0 = prollyNodeOffset(pLeaf->pValOff, aIdx[k], wIn);
    u32 v1 = prollyNodeOffset(pLeaf->pValOff, aIdx[k] + 1, wIn);
    if( anVal[k]<0 ) return -1;
    nNewV += (i64)anVal[k] - (i64)(v1 - v0);
  }
  return nNewV;
}

int prollyLeafSpliceMultiReplaceSize(
  const ProllyNode *pLeaf, u8 flags, const int *aIdx, const int *anVal,
  int nEdits, int *pnOut
){
  int nItems = (int)pLeaf->nItems;
  u32 nKeyBytes = prollyNodeOffset(pLeaf->pKeyOff, nItems,
                                   PROLLY_OFFW(pLeaf->flags));
  i64 nNewV = leafMultiReplaceValBytes(pLeaf, aIdx, anVal, nEdits), nTotal;
  ProllyNodeShape sh;
  prollyNodeLeafShape(&sh, flags, nItems, nKeyBytes, nNewV);
  nTotal = 8 + (i64)sh.nKTab + sh.nVTab + (i64)nKeyBytes + nNewV;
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
  int wIn = PROLLY_OFFW(pLeaf->flags);
  u32 nKeyBytes = prollyNodeOffset(pLeaf->pKeyOff, nItems, wIn);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nItems, wIn);
  ProllyNodeShape sh;
  int firstOff = aIdx[0] + 1, valOffBase, bSame;
  i64 cumDelta = 0;
  u8 *pCur;
  int k, i, e, valBase;
  u32 oldPos = 0, newPos = 0;
  u64 dirty = 0;

  prollyNodeLeafShape(&sh, flags, nItems, nKeyBytes,
                      leafMultiReplaceValBytes(pLeaf, aIdx, anVal, nEdits));
  valOffBase = 8 + sh.nKTab;
  pCur = pBuf + leafReplaceHead(pLeaf, &sh, aIdx[0], pBuf, &bSame);
  if( pBuf[7] != pLeaf->pData[7] ) dirty |= 1;
  e = 0;
  for(i=firstOff; i<=nItems; i++){
    u32 oldOff = prollyNodeOffset(pLeaf->pValOff, i, wIn);
    if( e<nEdits && aIdx[e]==i - 1 ){
      u32 prevOff = prollyNodeOffset(pLeaf->pValOff, i - 1, wIn);
      cumDelta += (i64)anVal[e] - (i64)(oldOff - prevOff);
      e++;
    }
    if( sh.nVTab ){
      prollyNodePutOffset(pCur, 0, sh.ow, oldOff + (u32)cumDelta);
      if( cumDelta!=0 ){
        dirty |= prollyHashDirtyRange(valOffBase + i * sh.ow, sh.ow);
      }
      pCur += sh.ow;
    }
  }
  if( nKeyBytes>0 ){ memcpy(pCur, pLeaf->pKeyData, nKeyBytes); pCur += nKeyBytes; }
  valBase = (int)(pCur - pBuf);
  for(k=0; k<nEdits; k++){
    int idx = aIdx[k];
    u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx, wIn);
    u32 v1 = prollyNodeOffset(pLeaf->pValOff, idx + 1, wIn);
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
  if( !bSame ) dirty = ~(u64)0;
  if( pDirty ) *pDirty = dirty;
}

int prollyLeafSpliceMultiReplace(
  const ProllyNode *pLeaf, u8 flags,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int nEdits,
  u8 **ppData, int *pnData, u64 *pDirty
){
  int nTotal = 0, rc = prollyLeafSpliceMultiReplaceSize(pLeaf, flags, aIdx, anVal, nEdits, &nTotal);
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
  int ow;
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

  ow = PROLLY_OFFW(pSrc->flags);
  srcK0 = prollyNodeOffset(pSrc->pKeyOff, iStart, ow);
  srcK1 = prollyNodeOffset(pSrc->pKeyOff, iEnd, ow);
  srcV0 = prollyNodeOffset(pSrc->pValOff, iStart, ow);
  srcV1 = prollyNodeOffset(pSrc->pValOff, iEnd, ow);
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

  for(k = 0; k < nRun; k++){
    b->aKeyOff[dst + 1 + k] =
        prollyNodeOffset(pSrc->pKeyOff, iStart + 1 + k, ow) + kDelta;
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
  else{
    for(k = 0; k < nRun; k++){
      b->aValOff[dst + 1 + k] =
          prollyNodeOffset(pSrc->pValOff, iStart + 1 + k, ow) + vDelta;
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

static void builderShape(const ProllyNodeBuilder *b, ProllyNodeShape *pSh){
  int writeCounts = (b->level>0 && b->aSubtreeCount!=0) ? 1 : 0;
  u8 f = writeCounts ? (u8)(b->flags | PROLLY_NODE_SUBTREE_COUNTS)
                     : (u8)(b->flags & ~PROLLY_NODE_SUBTREE_COUNTS);
  prollyNodeShapeInit(pSh, b->level, f, b->nItems, b->nKeyBytes, b->nValBytes);
}

int prollyNodeBuilderSize(const ProllyNodeBuilder *b, int *pnPhys, int *pnTotal){
  int writeCounts;
  i64 nTotal, nPhys;
  ProllyNodeShape sh;
  if( b->nItems==0 ){
    if( b->level!=0 ) return SQLITE_ERROR;
    assert( b->nValZeroTail==0 );
    *pnPhys = PROLLY_HDR_SIZE;
    *pnTotal = PROLLY_HDR_SIZE;
    return SQLITE_OK;
  }
  writeCounts = (b->level>0 && b->aSubtreeCount!=0) ? 1 : 0;
  builderShape(b, &sh);
  nTotal = (i64)PROLLY_HDR_SIZE + sh.nKTab + sh.nVTab
         + (i64)b->nKeyBytes + (i64)b->nValBytes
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
  int i;
  ProllyNodeShape sh;
  u8 *pCur;
  builderShape(b, &sh);
  PROLLY_PUT_U32(pBuf + PROLLY_MAGIC_OFF, PROLLY_NODE_MAGIC);
  pBuf[PROLLY_LEVEL_OFF] = b->nItems ? b->level : 0;
  PROLLY_PUT_U16(pBuf + PROLLY_COUNT_OFF, (u16)b->nItems);
  pBuf[PROLLY_FLAGS_OFF] = b->nItems ? sh.flags
      : (u8)(sh.flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  if( b->nItems==0 ) return;
  pCur = pBuf + PROLLY_HDR_SIZE;
  if( sh.nKTab ){
    for(i=0; i<=b->nItems; i++) prollyNodePutOffset(pCur, i, sh.ow, b->aKeyOff[i]);
    pCur += sh.nKTab;
  }
  if( sh.nVTab ){
    for(i=0; i<=b->nItems; i++) prollyNodePutOffset(pCur, i, sh.ow, b->aValOff[i]);
    pCur += sh.nVTab;
  }
  if( b->nKeyBytes>0 ){ memcpy(pCur, b->pKeyBuf, b->nKeyBytes); pCur += b->nKeyBytes; }
  if( b->nValBytes>0 ){
    int nValPhys = b->nValBytes - (int)b->nValZeroTail;
    if( nValPhys>0 ){ memcpy(pCur, b->pValBuf, nValPhys); pCur += nValPhys; }
  }
  if( sh.flags & PROLLY_NODE_SUBTREE_COUNTS ){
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
