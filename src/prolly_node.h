
#ifndef SQLITE_PROLLY_NODE_H
#define SQLITE_PROLLY_NODE_H

#include "sqliteInt.h"
#include "prolly_encoding.h"
#include "prolly_hash.h"
#include "prolly_stats.h"

#define PROLLY_NODE_MAGIC 0x504E4F44

#define PROLLY_NODE_INTKEY        0x01
#define PROLLY_NODE_BLOBKEY       0x02
#define PROLLY_NODE_SUBTREE_COUNTS 0x04
/* Leaf values begin with the addresses of the chunks they refer to. */
#define PROLLY_NODE_ADDRS         0x08
/* In-memory only: a cached prefix omitted field 0. Not written to the node. */
#define PROLLY_NODE_PREFIX_ELIDE  0x80
/* In-memory only metadata flags stored in ProllyNode.auxFlags (not persisted). */
#define PROLLY_NODE_AUX_FIRST_BYTE   0x01
#define PROLLY_NODE_AUX_ZERO_VALUES  0x02
#define PROLLY_NODE_AUX_NONZERO_VALS 0x04

#define PROLLY_NODE_MAX_ITEMS 4096
#define PROLLY_NODE_VALUE_PREFIX 128
/* Omitted field-0 payload restored from the key. 32 is the largest raw
** prefix this applies to; 64 is the longest field it will drop. */
#define PROLLY_PREFIX_ELIDE_MIN 8
#define PROLLY_PREFIX_ELIDE_MAX 64
#define PROLLY_PREFIX_EXPAND (32 + PROLLY_PREFIX_ELIDE_MAX)

/* Trailing zeros so parsing the last cell can over-read one varint (max 9 bytes). */
#define PROLLY_NODE_BUFFER_SLOP 8

#define PROLLY_NODE_ENTRY_BYTES(level,nKey,nVal) \
  ((i64)(nKey) + (i64)(nVal) + 8 + ((level)>0 ? 8 : 0))

static inline int prollyKeyCmp(const u8 *pA, int nA, const u8 *pB, int nB){
  int n = nA < nB ? nA : nB;
  int c = n>0 ? memcmp(pA, pB, n) : 0;
  if( c ) return c;
  return nA - nB;
}

typedef struct ProllyNode ProllyNode;
/* Serialized offsets are little-endian and may be unaligned. */
struct ProllyNode {
  const u8 *pData;
  int nData;
  int nDataPhys;
  int nValuePrefix;       /* Logical offsets survive; omitted bytes need a reload. */
  u8 level;
  u8 flags;
  u16 nItems;
  u16 fixedKeyLen;        /* >0 when all keys have equal length <= 0xffff */
  u16 commonPrefixLen;    /* LCP length of first and last keys (<= minKeyLen) */
  u16 minKeyLen;          /* Shortest key length in node (clamped to 0xffff) */
  u8 firstKeyByte;        /* Cached pKeyData[0] when AUX_FIRST_BYTE set */
  u8 auxFlags;            /* In-memory metadata flags (PROLLY_NODE_AUX_*) */
  const u8 *pKeyOff;
  const u8 *pValOff;
  const u8 *pKeyData;
  const u8 *pValData;
  const u8 *pSubtreeCounts; /* Set with PROLLY_NODE_SUBTREE_COUNTS. */
};

static SQLITE_INLINE u32 prollyNodeOffset(const u8 *pOff, int i){
  return PROLLY_GET_U32(pOff + i*4);
}

int prollyNodeParse(ProllyNode *pNode, const u8 *pData, int nData);
int prollyNodeParseSparse(ProllyNode *pNode, const u8 *pData, int nData,
                          int nDataPhys);
int prollyNodeParseBorrowed(ProllyNode *pNode, const u8 *pData, int nData);
void prollyNodeInitFromTrusted(ProllyNode *pNode, const u8 *pData, int nData);

void prollyNodeKey(const ProllyNode *pNode, int i, const u8 **ppKey, int *pnKey);

void prollyNodeValue(const ProllyNode *pNode, int i, const u8 **ppVal, int *pnVal);
static SQLITE_INLINE int prollyNodePrefixStride(const ProllyNode *pNode){
  /* Elided prefixes are only copied out into a padded cursor buffer. */
  return pNode->nValuePrefix
      + ((pNode->flags & PROLLY_NODE_PREFIX_ELIDE) ? 0 : PROLLY_NODE_BUFFER_SLOP);
}

static SQLITE_INLINE void prollyNodeValueSpanInline(
  const ProllyNode *pNode,
  int i,
  const u8 **ppVal,
  int *pnVal,
  int *pnAvail
){
  u32 off0;
  u32 off1;
  int nValPhys;
  assert( i >= 0 && i < (int)pNode->nItems );
  off0 = prollyNodeOffset(pNode->pValOff, i);
  off1 = prollyNodeOffset(pNode->pValOff, i+1);
  *pnVal = (int)(off1 - off0);
  if( pNode->nValuePrefix ){
    *ppVal = pNode->pValData + i*prollyNodePrefixStride(pNode);
    *pnAvail = MIN(*pnVal, pNode->nValuePrefix);
    return;
  }
  nValPhys = pNode->nDataPhys - (int)(pNode->pValData - pNode->pData);
  if( nValPhys<0 ) nValPhys = 0;
  if( (int)off0 < nValPhys ){
    *ppVal = pNode->pValData + off0;
    *pnAvail = nValPhys - (int)off0;
    if( *pnAvail > *pnVal ) *pnAvail = *pnVal;
  }else{
    *ppVal = pNode->pValData + nValPhys;
    *pnAvail = 0;
  }
}
void prollyNodeValueSpan(const ProllyNode *pNode, int i, const u8 **ppVal,
                         int *pnVal, int *pnAvail);

i64 prollyNodeIntKey(const ProllyNode *pNode, int i);

void prollyNodeChildHash(const ProllyNode *pNode, int i, ProllyHash *pHash);

int prollyNodeHasSubtreeCounts(const ProllyNode *pNode);

u64 prollyNodeChildSubtreeCount(const ProllyNode *pNode, int i);

int prollyNodeSearchBlob(const ProllyNode *pNode,
                         const u8 *pKey, int nKey, int *pRes,
                         ProllyStats *pStats);

int prollyNodeSearchInt(const ProllyNode *pNode, i64 intKey, int *pRes,
                        ProllyStats *pStats);

int prollyNodeFindRunEnd(const ProllyNode *pNode, int iStart,
                         const u8 *pKey, int nKey, int *pExact);

int prollyNodeSpliceLeaf(
  const ProllyNode *pLeaf, u8 flags, int idx, int isIns,
  const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  u8 **ppData, int *pnData
);

int prollyNodeSpliceLeafReplace(
  const ProllyNode *pLeaf, u8 flags, int idx,
  const u8 *pVal, int nVal,
  u8 **ppData, int *pnData, u64 *pDirty
);

void prollyEncodeIntKey(i64 v, u8 buf[8]);

i64 prollyDecodeIntKey(const u8 *p);

typedef struct ProllyNodeBuilder ProllyNodeBuilder;
struct ProllyNodeBuilder {
  u8 level;
  u8 flags;
  int nItems;
  int nKeyBytes;
  int nValBytes;
  int nAlloc;
  u32 *aKeyOff;
  u32 *aValOff;
  u8 *pKeyBuf;
  int nKeyBufAlloc;
  u8 *pValBuf;
  int nValBufAlloc;
  i64 nValZeroTail;        /* trailing zeros of the last value, not stored in pValBuf */
  u64 *aSubtreeCount;
  int nSubtreeCountAlloc;
};

void prollyNodeBuilderInit(ProllyNodeBuilder *b, u8 level, u8 flags);

int prollyNodeBuilderAdd(ProllyNodeBuilder *b,
                         const u8 *pKey, int nKey,
                         const u8 *pVal, int nVal);

int prollyNodeBuilderAddRun(ProllyNodeBuilder *b,
                            const ProllyNode *pSrc,
                            int iStart, int iEnd);

int prollyNodeBuilderAddWithCount(ProllyNodeBuilder *b,
                                  const u8 *pKey, int nKey,
                                  const u8 *pVal, int nVal,
                                  u64 subtreeCount);

int prollyNodeBuilderAddZeroTail(ProllyNodeBuilder *b,
                                 const u8 *pKey, int nKey,
                                 const u8 *pVal, int nValPrefix,
                                 i64 nZeroTail);

int prollyNodeBuilderFinish(ProllyNodeBuilder *b, u8 **ppOut, int *pnOut);

int prollyNodeBuilderFinishSparse(ProllyNodeBuilder *b, u8 **ppOut, int *pnOut,
                                  i64 *pnZeroTail);
int prollyNodeBuilderSize(const ProllyNodeBuilder *b, int *pnPhys, int *pnTotal);
void prollyNodeBuilderFinishInto(const ProllyNodeBuilder *b, u8 *pBuf);

void prollyNodeBuilderReset(ProllyNodeBuilder *b);

void prollyNodeBuilderFree(ProllyNodeBuilder *b);

int prollyCompareKeys(
  u8 flags,
  const u8 *pKey1, int nKey1, i64 iKey1,
  const u8 *pKey2, int nKey2, i64 iKey2
);

#endif
