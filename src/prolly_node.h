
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
/* Offset tables hold u32 rather than u16. Set exactly when the key bytes or
** the value bytes of the node exceed 0xffff, so a node has one encoding. */
#define PROLLY_NODE_WIDE          0x20
/* A leaf that is not wide and whose values are all empty. */
#define PROLLY_NODE_NOVALS        0x40
#define PROLLY_NODE_SHAPE_FLAGS   (PROLLY_NODE_WIDE | PROLLY_NODE_NOVALS)
#define PROLLY_NODE_PERSIST_FLAGS (PROLLY_NODE_INTKEY | PROLLY_NODE_BLOBKEY \
    | PROLLY_NODE_SUBTREE_COUNTS | PROLLY_NODE_ADDRS | PROLLY_NODE_SHAPE_FLAGS)
#define PROLLY_OFFW(flags) (((flags) & PROLLY_NODE_WIDE) ? 4 : 2)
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

static SQLITE_INLINE u32 prollyNodeOffset(const u8 *pOff, int i, int w){
  return w==2 ? (u32)PROLLY_GET_U16(pOff + i*2) : PROLLY_GET_U32(pOff + i*4);
}
static SQLITE_INLINE void prollyNodePutOffset(u8 *pOff, int i, int w, u32 v){
  if( w==2 ){ PROLLY_PUT_U16(pOff + i*2, (u16)v); }
  else{ PROLLY_PUT_U32(pOff + i*4, v); }
}

int prollyNodeParse(ProllyNode *pNode, const u8 *pData, int nData);
int prollyNodeParseSparse(ProllyNode *pNode, const u8 *pData, int nData,
                          int nDataPhys);
int prollyNodeParseBorrowed(ProllyNode *pNode, const u8 *pData, int nData);
void prollyNodeInitFromTrusted(ProllyNode *pNode, const u8 *pData, int nData);

static SQLITE_INLINE void prollyNodeSpliceOffsets(
  u8 *pOut, int wOut, const u8 *pOff, int wIn,
  int nOld, int idx, int isIns, u32 delta
){
  int i;
  if( wOut==wIn ){
    memcpy(pOut, pOff, (size_t)(idx + 1) * wIn);
  }else{
    for(i=0; i<=idx; i++){
      prollyNodePutOffset(pOut, i, wOut, prollyNodeOffset(pOff, i, wIn));
    }
  }
  if( isIns ){
    for(i=idx; i<=nOld; i++){
      prollyNodePutOffset(pOut, i + 1, wOut,
                          prollyNodeOffset(pOff, i, wIn) + delta);
    }
  }else{
    for(i=idx + 1; i<nOld; i++){
      prollyNodePutOffset(pOut, i, wOut,
                          prollyNodeOffset(pOff, i + 1, wIn) - delta);
    }
  }
}
static SQLITE_INLINE void prollyNodeCopyOffsets(
  u8 *pOut, int wOut, const u8 *pOff, int wIn, int n
){
  int i;
  if( wOut==wIn ){ memcpy(pOut, pOff, (size_t)n * wIn); return; }
  for(i=0; i<n; i++){
    prollyNodePutOffset(pOut, i, wOut, prollyNodeOffset(pOff, i, wIn));
  }
}
/* A node that is not wide stores no offset table it can derive: integer
** keys are 8 bytes each, child addresses are PROLLY_HASH_SIZE each, and
** NOVALS has no values. Readers get those offsets from a shared table. */
typedef struct ProllyNodeShape ProllyNodeShape;
struct ProllyNodeShape {
  u8 flags;
  u8 ow;
  int nKTab;
  int nVTab;
};
static SQLITE_INLINE void prollyNodeShapeInit(
  ProllyNodeShape *p, u8 level, u8 flags, int nItems, i64 nKey, i64 nVal
){
  u8 f = (u8)(flags & (u8)~PROLLY_NODE_SHAPE_FLAGS);
  int n;
  if( nKey>0xffff || nVal>0xffff ) f |= PROLLY_NODE_WIDE;
  else if( level==0 && nVal==0 ) f |= PROLLY_NODE_NOVALS;
  p->flags = f;
  p->ow = (u8)PROLLY_OFFW(f);
  n = nItems>0 ? (nItems + 1) * p->ow : 0;
  p->nKTab = (f & (PROLLY_NODE_INTKEY|PROLLY_NODE_WIDE))==PROLLY_NODE_INTKEY
           ? 0 : n;
  p->nVTab = (!(f & PROLLY_NODE_WIDE) && (level>0 || nVal==0)) ? 0 : n;
}
static SQLITE_INLINE void prollyNodeLeafShape(
  ProllyNodeShape *p, u8 flags, int nItems, i64 nKey, i64 nVal
){
  prollyNodeShapeInit(p, 0, (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS),
                      nItems, nKey, nVal);
}
static SQLITE_INLINE int prollyNodeSameKind(u8 a, u8 b){
  return ((a ^ b) & (u8)~PROLLY_NODE_SHAPE_FLAGS)==0;
}
/* Sets pKeyOff, pValOff and pKeyData from pData, level, flags and nItems. */
void prollyNodeLocateTables(ProllyNode *pNode);

static SQLITE_INLINE u8 *prollyNodeCopySpliced(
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

typedef struct ProllyLeafSplice ProllyLeafSplice;
struct ProllyLeafSplice {
  ProllyNodeShape sh;
  int nNew;
  u32 nOldK, nOldV, k0, k1, v0, v1, dk, dv;
  i64 nTotal;
};
static SQLITE_INLINE int prollyNodeSpliceLeafPlan(
  ProllyLeafSplice *p, const ProllyNode *pLeaf, u8 flags,
  int idx, int isIns, int nKey, int nVal
){
  int nOld = (int)pLeaf->nItems;
  int wIn = PROLLY_OFFW(pLeaf->flags);
  i64 nNewK, nNewV;
  p->nNew = isIns ? nOld + 1 : nOld - 1;
  p->nOldK = prollyNodeOffset(pLeaf->pKeyOff, nOld, wIn);
  p->nOldV = prollyNodeOffset(pLeaf->pValOff, nOld, wIn);
  p->k0 = prollyNodeOffset(pLeaf->pKeyOff, idx, wIn);
  p->v0 = prollyNodeOffset(pLeaf->pValOff, idx, wIn);
  p->k1 = isIns ? p->k0 : prollyNodeOffset(pLeaf->pKeyOff, idx + 1, wIn);
  p->v1 = isIns ? p->v0 : prollyNodeOffset(pLeaf->pValOff, idx + 1, wIn);
  p->dk = isIns ? (u32)nKey : (p->k1 - p->k0);
  p->dv = isIns ? (u32)nVal : (p->v1 - p->v0);
  nNewK = isIns ? ((i64)p->nOldK + p->dk) : ((i64)p->nOldK - p->dk);
  nNewV = isIns ? ((i64)p->nOldV + p->dv) : ((i64)p->nOldV - p->dv);
  prollyNodeLeafShape(&p->sh, flags, p->nNew, nNewK, nNewV);
  p->nTotal = 8 + (i64)p->sh.nKTab + p->sh.nVTab + nNewK + nNewV;
  if( p->nNew<=0 || p->nNew>PROLLY_NODE_MAX_ITEMS
   || p->nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  return SQLITE_OK;
}
static SQLITE_INLINE void prollyNodeSpliceLeafInto(
  const ProllyLeafSplice *p, const ProllyNode *pLeaf, int idx, int isIns,
  const u8 *pKey, const u8 *pVal, u8 *pBuf
){
  int nOld = (int)pLeaf->nItems;
  int wIn = PROLLY_OFFW(pLeaf->flags);
  u8 *pCur = pBuf + 8;
  memcpy(pBuf, pLeaf->pData, 8);
  PROLLY_PUT_U16(pBuf + 5, (u16)p->nNew);
  pBuf[7] = p->sh.flags;
  if( p->sh.nKTab ){
    prollyNodeSpliceOffsets(pCur, p->sh.ow, pLeaf->pKeyOff, wIn,
                            nOld, idx, isIns, p->dk);
    pCur += p->sh.nKTab;
  }
  if( p->sh.nVTab ){
    prollyNodeSpliceOffsets(pCur, p->sh.ow, pLeaf->pValOff, wIn,
                            nOld, idx, isIns, p->dv);
    pCur += p->sh.nVTab;
  }
  pCur = prollyNodeCopySpliced(pCur, pLeaf->pKeyData, p->k0, p->k1, p->nOldK,
                               isIns ? pKey : 0, isIns ? p->dk : 0);
  pCur = prollyNodeCopySpliced(pCur, pLeaf->pValData, p->v0, p->v1, p->nOldV,
                               isIns ? pVal : 0, isIns ? p->dv : 0);
  assert( (i64)(pCur - pBuf)==p->nTotal );
}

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
  off0 = prollyNodeOffset(pNode->pValOff, i, PROLLY_OFFW(pNode->flags));
  off1 = prollyNodeOffset(pNode->pValOff, i+1, PROLLY_OFFW(pNode->flags));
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
