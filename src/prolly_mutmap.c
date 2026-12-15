
#ifdef DOLTLITE_PROLLY

#include "prolly_mutmap.h"
#include "prolly_node.h"
#include <stddef.h>
#include <string.h>
#include <stdlib.h>

#define MUTMAP_INIT_CAP 16
#define MUTMAP_MIN_HASH 32
#define MUTMAP_HASH_MIN_ENTRIES 8
#define MUTMAP_HASH_TAG_MASK  0xff000000u
#define MUTMAP_HASH_PHYS_MASK 0x00ffffffu
#define MUTMAP_MAX_HASH_ENTRIES 0x00fffffe
#define MUTMAP_POS_UPDATE_LIMIT 64
#define MUTMAP_ORDER_BLOCK_SPLIT (MUTMAP_ORDER_BLOCK_CAP / 2)
#define MUTMAP_ORDER_BLOCK_BUILD_FILL 192
#define MUTMAP_RADIX_SORT_MIN 128
#define MUTMAP_MSD_RADIX_MIN 512
#define MUTMAP_MSD_LOWPASS_MIN 2048
#define MUTMAP_MSD_BUCKET_QSORT_MAX 64
#define MUTMAP_MSD_MAX_DEPTH 12
#define MUTMAP_RADIX_RELOAD_MIN 16
#define MUTMAP_RADIX_PREFIX_LIMIT 64
#define MUTMAP_SORTED_WRITE_WINDOW 64
#define MUTMAP_LARGE_ORDER_BLOCKS 16
#define MUTMAP_LARGE_SORTED_WINDOW 32
#define MUTMAP_NONMONO_DROP_MIN 8
#define MUTMAP_RETAIN_HASH_MAX 65536
#define MUTMAP_PREFIX_MAX_COLLISIONS 32
#define MUTMAP_ARENA_MIN 4096
#define MUTMAP_ARENA_MAX 262144

typedef char prolly_mutmap_entry_size_check[
  sizeof(ProllyMutMapEntry)<=48 ? 1 : -1
];

struct ProllyMutMapBlock {
  ProllyMutMapBlock *pNext;
  int nUsed;
  int nSize;
};

static SQLITE_NOINLINE u8 *arenaAllocSlow(ProllyMutMap *mm, int n){
  ProllyMutMapBlock *b = mm->pArena;
  int nSize;
  if( n > MUTMAP_ARENA_MAX/4 ){
    ProllyMutMapBlock *pBig = sqlite3_malloc64(sizeof(*pBig) + (u64)n + PROLLY_NODE_BUFFER_SLOP);
    if( !pBig ) return 0;
    pBig->nSize = pBig->nUsed = n; pBig->pNext = mm->pBigArena; mm->pBigArena = pBig;
    memset((u8*)&pBig[1] + n, 0, PROLLY_NODE_BUFFER_SLOP);
    return (u8*)&pBig[1];
  }
  if( !b ) nSize = MUTMAP_ARENA_MIN;
  else if( b->nSize >= MUTMAP_ARENA_MAX/2 ) nSize = MUTMAP_ARENA_MAX;
  else nSize = b->nSize * 2;
  while( n > nSize/4 && nSize < MUTMAP_ARENA_MAX ){
    nSize = nSize >= MUTMAP_ARENA_MAX/2 ? MUTMAP_ARENA_MAX : nSize * 2;
  }
  b = sqlite3_malloc64(sizeof(*b) + (u64)nSize + PROLLY_NODE_BUFFER_SLOP);
  if( !b ) return 0;
  b->pNext = mm->pArena; b->nSize = nSize; b->nUsed = n; mm->pArena = b;
  memset((u8*)&b[1] + n, 0, PROLLY_NODE_BUFFER_SLOP);
  return (u8*)&b[1];
}

static SQLITE_INLINE u8 *arenaAlloc(ProllyMutMap *mm, int n){
  ProllyMutMapBlock *b = mm->pArena;
  if( b ){
    if( b->nSize - b->nUsed >= n ){ u8 *p = (u8*)&b[1] + b->nUsed; b->nUsed += n; memset(p + n, 0, PROLLY_NODE_BUFFER_SLOP); return p; }
  }else if( MUTMAP_INLINE_ARENA - mm->nInlineArenaUsed >= n ){
    u8 *p = mm->aInlineArena + mm->nInlineArenaUsed; mm->nInlineArenaUsed += n; memset(p + n, 0, PROLLY_NODE_BUFFER_SLOP); return p;
  }
  return arenaAllocSlow(mm, n);
}

static void arenaFreeList(ProllyMutMapBlock *b){
  while( b ){ ProllyMutMapBlock *pNext = b->pNext; sqlite3_free(b); b = pNext; }
}

static void arenaFree(ProllyMutMap *mm){
  arenaFreeList(mm->pArena); mm->pArena = 0;
  arenaFreeList(mm->pBigArena); mm->pBigArena = 0;
}

#define keyPrefix64 prollyMutMapKeyPrefix64
#define hashKey     prollyMutMapHashKey

static SQLITE_INLINE u64 prepKeyPrefix(
  ProllyMutMap *mm, const u8 **ppKey, int *pnKey, i64 intKey
){
  if( mm->isIntKey ){
    if( *ppKey != 0 && *pnKey > 0 ){
      assert( intKey == 0 || (*pnKey==8 && prollyDecodeIntKey(*ppKey)==intKey) );
      return keyPrefix64(*ppKey, *pnKey);
    }
    *ppKey = 0; *pnKey = 8;
    return ((u64)intKey) ^ ((u64)1 << 63);
  }
  return keyPrefix64(*ppKey, *pnKey);
}

static SQLITE_INLINE ProllyMutMapEntry *entryAtOrder(ProllyMutMap *mm, int idx){
  assert( mm!=0 && mm->aEntries!=0 && (mm->orderIdentity || mm->nOrderBlocks>0) );
  assert( idx>=0 && idx<mm->nEntries );
  assert( prollyMutMapOrderPhys(mm, idx)>=0 && prollyMutMapOrderPhys(mm, idx)<mm->nEntries );
  return &mm->aEntries[prollyMutMapOrderPhys(mm, idx)];
}

static SQLITE_INLINE ProllyMutMapEntry *lastOrderedEntry(ProllyMutMap *mm){
  assert( mm!=0 && mm->nEntries>0 );
  if( mm->orderIdentity ) return &mm->aEntries[mm->nEntries - 1];
  {
    const ProllyMutMapOrderBlock *pB = &mm->aOrder[mm->nOrderBlocks - 1];
    assert( pB->nCount > 0 );
    return &mm->aEntries[pB->aPhys[pB->nCount - 1]];
  }
}

static SQLITE_INLINE int compareEntryToKey(
  ProllyMutMap *mm, const ProllyMutMapEntry *e, const u8 *pKey, int nKey, u64 keyPrefix
){
  if( e->keyPrefix != keyPrefix ) return e->keyPrefix < keyPrefix ? -1 : 1;
  if( mm->isIntKey ) return 0;
  if( e->nKey >= 8 && nKey >= 8 ){
    const u8 *pA = e->pKey + 8, *pB = pKey + 8; int nA = e->nKey - 8, nB = nKey - 8;
    while( nA >= 8 && nB >= 8 ){ u64 wA = sortKeyLoadBE64(pA), wB = sortKeyLoadBE64(pB); if( wA != wB ) return wA < wB ? -1 : 1; pA += 8; pB += 8; nA -= 8; nB -= 8; }
    while( nA > 0 && nB > 0 ){ if( *pA != *pB ) return *pA < *pB ? -1 : 1; pA++; pB++; nA--; nB--; }
    return nA - nB;
  }
  return prollyKeyCmp(e->pKey, e->nKey, pKey, nKey);
}

typedef struct OrderPair {
  u64 prefix;
  int phys;
  int pad;
} OrderPair;

static SQLITE_INLINE int orderPairCmpOff(
  ProllyMutMap *mm, const OrderPair *a, const OrderPair *b, int offset
){
  const ProllyMutMapEntry *ea, *eb;
  if( a->prefix != b->prefix ) return a->prefix < b->prefix ? -1 : 1;
  if( mm->isIntKey ) return 0;
  ea = &mm->aEntries[a->phys]; eb = &mm->aEntries[b->phys];
  if( ea->nKey >= offset && eb->nKey >= offset ){
    return prollyKeyCmp(ea->pKey + offset, ea->nKey - offset, eb->pKey + offset, eb->nKey - offset);
  }
  return prollyKeyCmp(ea->pKey, ea->nKey, eb->pKey, eb->nKey);
}

static void mutmapQuickSortPrefix(OrderPair *a, int lo, int hi){
  int i, j;
  while( hi - lo > 16 ){
    int mid = lo + ((hi - lo) >> 1); u64 piv; OrderPair t;
    i = lo; j = hi - 1;
    if( a[lo].prefix > a[mid].prefix ){ t=a[lo]; a[lo]=a[mid]; a[mid]=t; }
    if( a[lo].prefix > a[hi].prefix ){ t=a[lo]; a[lo]=a[hi]; a[hi]=t; }
    if( a[mid].prefix > a[hi].prefix ){ t=a[mid]; a[mid]=a[hi]; a[hi]=t; }
    t = a[mid]; a[mid] = a[hi-1]; a[hi-1] = t; piv = a[hi-1].prefix;
    for(;;){
      while( a[++i].prefix < piv );
      while( a[--j].prefix > piv );
      if( i >= j ) break;
      t = a[i]; a[i] = a[j]; a[j] = t;
    }
    t = a[i]; a[i] = a[hi-1]; a[hi-1] = t;
    if( i - lo < hi - i ){ mutmapQuickSortPrefix(a, lo, i - 1); lo = i + 1; }
    else{ mutmapQuickSortPrefix(a, i + 1, hi); hi = i - 1; }
  }
  for(i = lo + 1; i <= hi; i++){
    OrderPair x = a[i];
    for(j = i; j > lo && a[j-1].prefix > x.prefix; j--) a[j] = a[j-1];
    a[j] = x;
  }
}

static void mutmapQuickSort(ProllyMutMap *mm, OrderPair *a, int lo, int hi, int offset){
  int i, j;
  while( hi - lo > 16 ){
    int mid = lo + ((hi - lo) >> 1); OrderPair pivot, t;
    i = lo; j = hi - 1;
    if( orderPairCmpOff(mm, &a[lo], &a[mid], offset) > 0 ){ t=a[lo]; a[lo]=a[mid]; a[mid]=t; }
    if( orderPairCmpOff(mm, &a[lo], &a[hi], offset) > 0 ){ t=a[lo]; a[lo]=a[hi]; a[hi]=t; }
    if( orderPairCmpOff(mm, &a[mid], &a[hi], offset) > 0 ){ t=a[mid]; a[mid]=a[hi]; a[hi]=t; }
    t = a[mid]; a[mid] = a[hi-1]; a[hi-1] = t; pivot = a[hi-1];
    for(;;){
      while( orderPairCmpOff(mm, &a[++i], &pivot, offset) < 0 );
      while( orderPairCmpOff(mm, &a[--j], &pivot, offset) > 0 );
      if( i >= j ) break;
      t = a[i]; a[i] = a[j]; a[j] = t;
    }
    t = a[i]; a[i] = a[hi-1]; a[hi-1] = t;
    if( i - lo < hi - i ){ mutmapQuickSort(mm, a, lo, i - 1, offset); lo = i + 1; }
    else{ mutmapQuickSort(mm, a, i + 1, hi, offset); hi = i - 1; }
  }
  for(i = lo + 1; i <= hi; i++){
    OrderPair x = a[i];
    for(j = i; j > lo && orderPairCmpOff(mm, &a[j-1], &x, offset) > 0; j--) a[j] = a[j-1];
    a[j] = x;
  }
}

static SQLITE_INLINE int mutmapEqWords(const u8 *pA, const u8 *pB, int nBytes){
  int o;
  for(o=0; o<nBytes; o+=8) if( PROLLY_GET_U64(pA + o) != PROLLY_GET_U64(pB + o) ) return 0;
  return 1;
}

static SQLITE_INLINE int mutmapHighestDiffShift(u64 diff){
  assert( diff != 0 );
#if defined(__GNUC__) || defined(__clang__)
  return (63 - __builtin_clzll(diff)) & ~7;
#else
  { int s = 56; while( s > 0 && ((diff >> s) & 0xff) == 0 ) s -= 8; return s; }
#endif
}

static SQLITE_INLINE int mutmapCountDiffBytes(u64 diff){
  int c = 0, p;
  for(p = 0; p < 8; p++) if( ((diff >> (p * 8)) & 0xff) != 0 ) c++;
  return c;
}

static u64 mutmapReloadPrefixes(ProllyMutMap *mm, OrderPair *a, int n, int *pOffset){
  int offset = *pOffset; u64 diff = 0;
  while( offset < MUTMAP_RADIX_PREFIX_LIMIT ){
    const ProllyMutMapEntry *e0 = &mm->aEntries[a[0].phys], *eL = &mm->aEntries[a[n - 1].phys];
    int off = offset, k; u64 p0;
    while( off + 8 <= MUTMAP_RADIX_PREFIX_LIMIT && e0->nKey >= off + 8 && eL->nKey >= off + 8
        && PROLLY_GET_U64(e0->pKey + off) == PROLLY_GET_U64(eL->pKey + off) ) off += 8;
    for(k = 0; k < n; k++){
      const ProllyMutMapEntry *e = &mm->aEntries[a[k].phys];
      if( off > offset && (e->nKey < off || !mutmapEqWords(e->pKey + offset, e0->pKey + offset, off - offset)) ){
        int m = k;
        do{
          const ProllyMutMapEntry *em = &mm->aEntries[a[m].phys];
          while( off > offset && (em->nKey < off || !mutmapEqWords(em->pKey + offset, e0->pKey + offset, off - offset)) ) off -= 8;
        }while( ++m < n && off > offset );
        for(m = 0; m < n; m++){ e = &mm->aEntries[a[m].phys]; a[m].prefix = e->nKey > off ? keyPrefix64(e->pKey + off, e->nKey - off) : 0; }
        break;
      }
      a[k].prefix = e->nKey > off ? keyPrefix64(e->pKey + off, e->nKey - off) : 0;
    }
    offset = off + 8; p0 = a[0].prefix; diff = 0;
    for(k = 1; k < n; k++) diff |= a[k].prefix ^ p0;
    if( diff != 0 ) break;
  }
  *pOffset = offset;
  return diff;
}

static SQLITE_NOINLINE OrderPair *mutmapLsdSort(OrderPair *a, OrderPair *aux, int n, u64 diff){
  int hist[8][256], shifts[8];
  int nPass = 0, pass, i, p;
  for(pass = 0; pass < 8; pass++) if( ((diff >> (pass * 8)) & 0xff) != 0 ) shifts[nPass++] = pass * 8;
  memset(hist, 0, (size_t)nPass * sizeof(hist[0]));
  if( nPass == 1 ){
    int s0 = shifts[0];
    for(i = 0; i < n; i++) hist[0][(a[i].prefix >> s0) & 0xff]++;
  }else if( nPass == 2 ){
    int s0 = shifts[0], s1 = shifts[1];
    for(i = 0; i < n; i++){ u64 v = a[i].prefix; hist[0][(v >> s0) & 0xff]++; hist[1][(v >> s1) & 0xff]++; }
  }else if( nPass == 3 ){
    int s0 = shifts[0], s1 = shifts[1], s2 = shifts[2];
    for(i = 0; i < n; i++){ u64 v = a[i].prefix; hist[0][(v >> s0) & 0xff]++; hist[1][(v >> s1) & 0xff]++; hist[2][(v >> s2) & 0xff]++; }
  }else{
    for(i = 0; i < n; i++){ u64 v = a[i].prefix; for(p = 0; p < nPass; p++) hist[p][(v >> shifts[p]) & 0xff]++; }
  }
  for(p = 0; p < nPass; p++){
    int *c = hist[p], s = shifts[p], sum = 0; OrderPair *tmp;
    for(i = 0; i < 256; i++){ int v = c[i]; c[i] = sum; sum += v; }
    for(i = 0; i < n; i++) aux[c[(a[i].prefix >> s) & 0xff]++] = a[i];
    tmp = a; a = aux; aux = tmp;
  }
  return a;
}

static void mutmapSortPrefixesInto(
  ProllyMutMap *mm, OrderPair *src, OrderPair *dst,
  int n, int offset, u64 diff, int hasDiff, u64 hintRemMask, OrderPair *out, int depth
);

static void mutmapTieBreakRuns(
  ProllyMutMap *mm, OrderPair *cur, OrderPair *other, int n, int offset, int depth
){
  int i;
  if( mm->isIntKey ) return;
  for(i = 0; i < n; ){
    int j = i + 1; u64 p = cur[i].prefix;
    while( j < n && cur[j].prefix == p ) j++;
    if( j - i >= MUTMAP_RADIX_RELOAD_MIN && offset < MUTMAP_RADIX_PREFIX_LIMIT ){
      mutmapSortPrefixesInto(mm, cur + i, other + i, j - i, offset, 0, 1, 0, cur + i, depth + 1);
    }else if( j - i > 1 ){
      mutmapQuickSort(mm, cur, i, j - 1, offset);
    }
    i = j;
  }
}

static void mutmapSortPrefixesInto(
  ProllyMutMap *mm, OrderPair *src, OrderPair *dst,
  int n, int offset, u64 diff, int hasDiff, u64 hintRemMask, OrderPair *out, int depth
){
  int pos[256], hasHist = 0, histShift = 0, i, nPass;
  assert( n >= 2 );
  if( !hasDiff ){
    u64 p0 = src[0].prefix; diff = 0;
    if( n >= MUTMAP_MSD_RADIX_MIN && depth < MUTMAP_MSD_MAX_DEPTH && hintRemMask != 0 ){
      histShift = mutmapHighestDiffShift(hintRemMask);
      memset(pos, 0, sizeof(pos));
      for(i = 0; i < n; i++){ u64 p = src[i].prefix; diff |= p ^ p0; pos[(p >> histShift) & 0xff]++; }
      hasHist = 1;
    }else{
      for(i = 1; i < n; i++) diff |= src[i].prefix ^ p0;
    }
  }
  if( diff == 0 ){
    if( mm->isIntKey || offset >= MUTMAP_RADIX_PREFIX_LIMIT ){
      if( !mm->isIntKey ) mutmapQuickSort(mm, src, 0, n - 1, offset);
      if( src != out ) memcpy(out, src, (size_t)n * sizeof(*src));
      return;
    }
    diff = mutmapReloadPrefixes(mm, src, n, &offset); hasHist = 0;
    if( diff == 0 ){
      mutmapQuickSort(mm, src, 0, n - 1, offset);
      if( src != out ) memcpy(out, src, (size_t)n * sizeof(*src));
      return;
    }
  }
  nPass = mutmapCountDiffBytes(diff);
  if( n <= MUTMAP_MSD_BUCKET_QSORT_MAX || (n <= 128 && nPass >= 3) || (n <= 256 && nPass >= 5) ){
    if( src != out ) memcpy(out, src, (size_t)n * sizeof(*src));
    mutmapQuickSortPrefix(out, 0, n - 1);
    mutmapTieBreakRuns(mm, out, out == src ? dst : src, n, offset, depth);
    return;
  }
  if( n >= (nPass <= 3 ? MUTMAP_MSD_LOWPASS_MIN : MUTMAP_MSD_RADIX_MIN)
   && nPass >= 3 && depth < MUTMAP_MSD_MAX_DEPTH ){
    int hiShift = mutmapHighestDiffShift(diff), sum = 0, b, bStart = 0;
    u64 remMask = diff & ~((u64)0xff << hiShift);
    if( !hasHist || histShift != hiShift ){
      memset(pos, 0, sizeof(pos));
      for(i = 0; i < n; i++) pos[(src[i].prefix >> hiShift) & 0xff]++;
    }
    for(b = 0; b < 256; b++){ int v = pos[b]; pos[b] = sum; sum += v; }
    for(i = 0; i < n; i++) dst[pos[(src[i].prefix >> hiShift) & 0xff]++] = src[i];
    for(b = 0; b < 256; b++){
      int bEnd = pos[b], bCnt = bEnd - bStart;
      if( bCnt == 0 ) continue;
      if( bCnt == 1 ){ if( dst != out ) out[bStart] = dst[bStart]; }
      else if( bCnt <= MUTMAP_MSD_BUCKET_QSORT_MAX ){
        if( dst != out ) memcpy(out + bStart, dst + bStart, (size_t)bCnt * sizeof(*dst));
        mutmapQuickSortPrefix(out, bStart, bEnd - 1);
        mutmapTieBreakRuns(mm, out + bStart, (out == src ? dst : src) + bStart, bCnt, offset, depth + 1);
      }else{
        mutmapSortPrefixesInto(mm, dst + bStart, src + bStart, bCnt, offset, 0, 0, remMask, out + bStart, depth + 1);
      }
      bStart = bEnd;
    }
    return;
  }
  {
    OrderPair *cur = mutmapLsdSort(src, dst, n, diff);
    mutmapTieBreakRuns(mm, cur, cur == src ? dst : src, n, offset, depth);
    if( cur != out ) memcpy(out, cur, (size_t)n * sizeof(*cur));
  }
}

static void mutmapSortPrefixes(ProllyMutMap *mm, OrderPair *a, OrderPair *aux, int n, int offset, u64 diff){
  mutmapSortPrefixesInto(mm, a, aux, n, offset, diff, 1, 0, a, 0);
}

int prollyMutMapOrderPhysSlow(const ProllyMutMap *mm, int idx){
  int blkStart = 0;
  int pos = prollyMutMapOrderFindBlockForRank(mm, idx, &blkStart);
  assert( pos < mm->nOrderBlocks && idx >= blkStart && idx < blkStart + mm->aOrder[pos].nCount );
  return mm->aOrder[pos].aPhys[idx - blkStart];
}

static void orderBlocksFreeAll(ProllyMutMap *mm, int bFreeDir){
  int b;
  for(b = 0; b < mm->nOrderBlocks; b++) sqlite3_free(mm->aOrder[b].aPhys);
  mm->nOrderBlocks = 0; mm->orderBitPow2 = 0;
  if( bFreeDir ){
    sqlite3_free(mm->aOrder); mm->aOrder = 0; mm->nOrderBlockAlloc = 0;
    sqlite3_free(mm->aPos); mm->aPos = 0;
  }
}

static int orderBlocksEnsureDir(ProllyMutMap *mm, int nNeed){
  i64 nNew; ProllyMutMapOrderBlock *aNew;
  if( mm->nOrderBlockAlloc >= nNeed ) return SQLITE_OK;
  nNew = mm->nOrderBlockAlloc ? (i64)mm->nOrderBlockAlloc * 2 : 4;
  while( nNew < nNeed ) nNew *= 2;
  if( nNew > (i64)0x7fffffff / (i64)sizeof(ProllyMutMapOrderBlock) ) return SQLITE_NOMEM;
  aNew = sqlite3_realloc64(mm->aOrder, (u64)nNew * sizeof(ProllyMutMapOrderBlock));
  if( !aNew ) return SQLITE_NOMEM;
  mm->aOrder = aNew; mm->nOrderBlockAlloc = (int)nNew;
  return SQLITE_OK;
}

static int orderBlocksPrepareCount(ProllyMutMap *mm, int nBlocks){
  int rc, oldBlocks = mm->nOrderBlocks, b;
  if( nBlocks <= 0 ){ orderBlocksFreeAll(mm, 0); return SQLITE_OK; }
  rc = orderBlocksEnsureDir(mm, nBlocks);
  if( rc!=SQLITE_OK ) return rc;
  for(b = oldBlocks; b < nBlocks; b++){
    int *aP = mm->aPos;
    if( aP ){ mm->aPos = 0; }
    else if( !(aP = sqlite3_malloc64((u64)MUTMAP_ORDER_BLOCK_CAP * sizeof(int))) ){
      while( b > oldBlocks ) sqlite3_free(mm->aOrder[--b].aPhys);
      return SQLITE_NOMEM;
    }
    mm->aOrder[b].aPhys = aP; mm->aOrder[b].nCount = 0;
    mm->aOrder[b].iBit = 0; mm->aOrder[b].firstPrefix = 0;
  }
  while( oldBlocks > nBlocks ) sqlite3_free(mm->aOrder[--oldBlocks].aPhys);
  mm->nOrderBlocks = nBlocks;
  return SQLITE_OK;
}

static int orderBlocksReserveForBlock(ProllyMutMap *mm, int b){
  if( mm->nOrderBlocks > 0 && b >= 0 && b < mm->nOrderBlocks
   && mm->aOrder[b].nCount < MUTMAP_ORDER_BLOCK_CAP ) return SQLITE_OK;
  if( orderBlocksEnsureDir(mm, mm->nOrderBlocks + 1) != SQLITE_OK ) return SQLITE_NOMEM;
  if( !mm->aPos && !(mm->aPos = sqlite3_malloc64((u64)MUTMAP_ORDER_BLOCK_CAP * sizeof(int))) ) return SQLITE_NOMEM;
  return SQLITE_OK;
}

static int mutmapSortOrder(ProllyMutMap *mm){
  int n = mm->nEntries, i, b, pos, nPerBlk, nBlocks, rc;
  OrderPair *scratch; i64 nSlots, needBytes; u64 p0, diff = 0;
  if( n == 0 ){ orderBlocksFreeAll(mm, 0); return SQLITE_OK; }
  if( n == 1 ){
    if( (rc = orderBlocksPrepareCount(mm, 1))!=SQLITE_OK ) return rc;
    mm->aOrder[0].aPhys[0] = 0; mm->aOrder[0].nCount = 1;
    mm->aOrder[0].iBit = 1; mm->aOrder[0].firstPrefix = mm->aEntries[0].keyPrefix;
    mm->orderBitPow2 = 1;
    return SQLITE_OK;
  }
  nSlots = n >= MUTMAP_RADIX_SORT_MIN ? (i64)mm->nAlloc * 2 : (i64)mm->nAlloc;
  if( nSlots > (i64)0x7fffffff / (i64)sizeof(OrderPair) ) return SQLITE_NOMEM;
  needBytes = nSlots * (i64)sizeof(OrderPair);
  if( (i64)mm->nSortScratchBytes < needBytes ){
    void *p = sqlite3_realloc64(mm->aSortScratch, (u64)needBytes);
    if( !p ) return SQLITE_NOMEM;
    mm->aSortScratch = p; mm->nSortScratchBytes = (int)needBytes;
  }
  nPerBlk = n <= MUTMAP_ORDER_BLOCK_CAP ? n : MUTMAP_ORDER_BLOCK_BUILD_FILL;
  nBlocks = (n + nPerBlk - 1) / nPerBlk;
  if( (rc = orderBlocksPrepareCount(mm, nBlocks))!=SQLITE_OK ) return rc;
  scratch = (OrderPair*)mm->aSortScratch;
  p0 = mm->aEntries[0].keyPrefix;
  for(i=0; i<n; i++){ u64 p = mm->aEntries[i].keyPrefix; scratch[i].prefix = p; scratch[i].phys = i; scratch[i].pad = 0; diff |= p ^ p0; }
  if( n >= MUTMAP_RADIX_SORT_MIN ) mutmapSortPrefixes(mm, scratch, scratch + n, n, 8, diff);
  else mutmapQuickSort(mm, scratch, 0, n - 1, 8);
  for(b = 0, pos = 0; b < nBlocks; b++){
    ProllyMutMapOrderBlock *pB = &mm->aOrder[b];
    int cnt = n - pos > nPerBlk ? nPerBlk : n - pos, k;
    pB->nCount = cnt; pB->firstPrefix = mm->aEntries[scratch[pos].phys].keyPrefix;
    for(k = 0; k < cnt; k++) pB->aPhys[k] = scratch[pos + k].phys;
    pos += cnt;
  }
  prollyMutMapOrderBitRebuild(mm);
  return SQLITE_OK;
}

int prollyMutMapSortSubset(ProllyMutMap *mm, int *aPhys, int n){
  OrderPair *scratch; i64 need; int i; u64 p0, diff = 0;
  if( n<=1 ) return SQLITE_OK;
  need = (n>=MUTMAP_RADIX_SORT_MIN ? (i64)n*2 : (i64)n) * (i64)sizeof(OrderPair);
  if( need > 0x7fffffff ) return SQLITE_NOMEM;
  if( (i64)mm->nSortScratchBytes < need ){
    void *p = sqlite3_realloc64(mm->aSortScratch, (u64)need);
    if( !p ) return SQLITE_NOMEM;
    mm->aSortScratch = p; mm->nSortScratchBytes = (int)need;
  }
  scratch = (OrderPair*)mm->aSortScratch;
  p0 = mm->aEntries[aPhys[0]].keyPrefix;
  for(i=0; i<n; i++){ u64 p = mm->aEntries[aPhys[i]].keyPrefix; scratch[i].prefix = p; scratch[i].phys = aPhys[i]; scratch[i].pad = 0; diff |= p ^ p0; }
  if( n>=MUTMAP_RADIX_SORT_MIN ) mutmapSortPrefixes(mm, scratch, scratch+n, n, 8, diff);
  else mutmapQuickSort(mm, scratch, 0, n-1, 8);
  for(i=0; i<n; i++) aPhys[i] = scratch[i].phys;
  return SQLITE_OK;
}

static int encodeLevel(ProllyMutMap *mm, int level){ return level<=0 ? 0 : level + mm->levelBase; }
static int decodeLevel(ProllyMutMap *mm, int stored){ return stored<=mm->levelBase ? 0 : stored - mm->levelBase; }
static void freeEntryData(ProllyMutMapEntry *e){
  if( e->bValHeap ) sqlite3_free(e->pVal);
  e->bValHeap = 0; e->pKey = 0; e->pVal = 0; e->nKey = 0;
  e->keyPrefix = 0; e->nVal = 0; e->nValAlloc = 0; e->nZeroTail = 0;
}

static SQLITE_INLINE void mutMapSubBytes(ProllyMutMap *mm, i64 n){
  assert( n>=0 && mm->nBytes>=n );
  mm->nBytes = n>=mm->nBytes ? 0 : mm->nBytes - n;
}

static SQLITE_INLINE int copyEntryData(
  ProllyMutMap *mm, ProllyMutMapEntry *e,
  const u8 *pKey, int nKey, u64 keyPrefix, const u8 *pVal, int nVal
){
  int bInt = (mm->isIntKey && !pKey);
  int keyLen = bInt ? 8 : (pKey && nKey>0 ? nKey : 0);
  int valLen = (pVal && nVal>0) ? nVal : 0;
  e->bValHeap = 0; e->bInTree = 0; e->bNeedVerify = 0; e->keyPrefix = keyPrefix;
  e->pKey = 0; e->nKey = 0; e->pVal = 0; e->nVal = 0; e->nValAlloc = 0;
  if( keyLen > 0 && valLen > 0 && (i64)keyLen + (i64)valLen <= MUTMAP_ARENA_MAX/4 ){
    u8 *pBuf = arenaAlloc(mm, keyLen + valLen);
    if( !pBuf ) return SQLITE_NOMEM;
    e->pKey = pBuf; e->pVal = pBuf + keyLen;
    if( bInt ) prollyEncodeIntKey((i64)(keyPrefix ^ ((u64)1 << 63)), e->pKey);
    else memcpy(e->pKey, pKey, (size_t)keyLen);
    memcpy(e->pVal, pVal, (size_t)valLen);
    e->nKey = keyLen; e->nVal = valLen; e->nValAlloc = valLen;
    return SQLITE_OK;
  }
  if( keyLen > 0 ){
    if( !(e->pKey = arenaAlloc(mm, keyLen)) ) return SQLITE_NOMEM;
    if( bInt ) prollyEncodeIntKey((i64)(keyPrefix ^ ((u64)1 << 63)), e->pKey);
    else memcpy(e->pKey, pKey, (size_t)keyLen);
    e->nKey = keyLen;
  }
  if( valLen > 0 ){
    if( valLen > MUTMAP_ARENA_MAX/4 ){
      if( !(e->pVal = (u8*)sqlite3_malloc64((u64)valLen + PROLLY_NODE_BUFFER_SLOP)) ){ e->pKey = 0; e->nKey = 0; return SQLITE_NOMEM; }
      e->bValHeap = 1; mm->bHasValHeap = 1;
      memset(e->pVal + valLen, 0, PROLLY_NODE_BUFFER_SLOP);
    }else if( !(e->pVal = arenaAlloc(mm, valLen)) ){
      e->pKey = 0; e->nKey = 0; return SQLITE_NOMEM;
    }
    memcpy(e->pVal, pVal, (size_t)valLen);
    e->nVal = valLen; e->nValAlloc = valLen;
  }
  return SQLITE_OK;
}

static int replaceEntryValue(ProllyMutMap *mm, ProllyMutMapEntry *e, const u8 *pVal, int nVal){
  int oldVal = e->nVal;
  if( !pVal || nVal<=0 ){
    if( e->bValHeap ) sqlite3_free(e->pVal);
    e->pVal = 0; e->nVal = 0; e->nValAlloc = 0; e->bValHeap = 0; e->nZeroTail = 0;
    mutMapSubBytes(mm, oldVal); return SQLITE_OK;
  }
  if( e->nValAlloc < nVal ){
    u8 *pNew = (u8*)sqlite3_realloc64(e->bValHeap ? e->pVal : 0, (u64)nVal + PROLLY_NODE_BUFFER_SLOP);
    if( !pNew ) return SQLITE_NOMEM;
    e->pVal = pNew; e->nValAlloc = nVal; e->bValHeap = 1; mm->bHasValHeap = 1;
  }
  if( e->pVal != pVal ) memmove(e->pVal, pVal, (size_t)nVal);
  if( e->bValHeap ) memset(e->pVal + nVal, 0, PROLLY_NODE_BUFFER_SLOP);
  e->nVal = nVal; e->nZeroTail = 0;
  if( nVal >= oldVal ) mm->nBytes += (i64)(nVal - oldVal); else mutMapSubBytes(mm, oldVal - nVal);
  return SQLITE_OK;
}

static SQLITE_NOINLINE int bsearch_key_loc(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 prefix,
  int *pFound, int *pBlk, int *pOff, int *pPhys
){
  *pFound = 0; if( pBlk ){ *pBlk = -1; *pOff = 0; } if( pPhys ) *pPhys = -1;
  if( mm->nEntries == 0 ) return 0;
  if( mm->orderIdentity ){
    int lo = 0, hi = mm->nEntries;
    while( lo < hi ){
      int mid = lo + ((hi - lo) >> 1), c = compareEntryToKey(mm, &mm->aEntries[mid], pKey, nKey, prefix);
      if( c < 0 ) lo = mid + 1; else if( c > 0 ) hi = mid;
      else{ *pFound = 1; if( pPhys ) *pPhys = mid; return mid; }
    }
    return lo;
  }
  {
    const ProllyMutMapOrderBlock *aBlk = mm->aOrder, *pB;
    const ProllyMutMapEntry *aEntries = mm->aEntries;
    int lo = 0, hi = mm->nOrderBlocks, b, inLo, inHi;
    assert( aBlk!=0 && hi>0 );
    while( lo < hi ){
      int mid = lo + ((hi - lo) >> 1), c;
      pB = &aBlk[mid];
      c = pB->firstPrefix != prefix ? (pB->firstPrefix < prefix ? -1 : 1)
          : compareEntryToKey(mm, &aEntries[pB->aPhys[0]], pKey, nKey, prefix);
      if( c < 0 ) lo = mid + 1; else if( c > 0 ) hi = mid;
      else{ *pFound = 1; if( pBlk ){ *pBlk = mid; *pOff = 0; } if( pPhys ) *pPhys = pB->aPhys[0]; return 0; }
    }
    if( lo == 0 ){ if( pBlk ){ *pBlk = 0; *pOff = 0; } return 0; }
    b = lo - 1; pB = &aBlk[b]; inLo = 1; inHi = pB->nCount;
    while( inLo < inHi ){
      int mid = inLo + ((inHi - inLo) >> 1), c = compareEntryToKey(mm, &aEntries[pB->aPhys[mid]], pKey, nKey, prefix);
      if( c < 0 ) inLo = mid + 1; else if( c > 0 ) inHi = mid;
      else{ *pFound = 1; if( pBlk ){ *pBlk = b; *pOff = mid; } if( pPhys ) *pPhys = pB->aPhys[mid]; return 0; }
    }
    if( pBlk ){ *pBlk = b; *pOff = inLo; }
    return 0;
  }
}

static SQLITE_INLINE int bsearch_key_pos(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 prefix,
  int *pFound, int *pBlk, int *pOff, int *pBlkStart
){
  int b = -1, off = 0, idx = bsearch_key_loc(mm, pKey, nKey, prefix, pFound, &b, &off, 0);
  if( mm->nEntries == 0 || mm->orderIdentity ){
    if( pBlk ){ *pBlk = 0; *pOff = 0; } if( pBlkStart ) *pBlkStart = 0;
    return idx;
  }
  {
    int blkStart = prollyMutMapOrderBlockStart(mm, b);
    if( pBlk ){
      if( off < mm->aOrder[b].nCount ){ *pBlk = b; *pOff = off; if( pBlkStart ) *pBlkStart = blkStart; }
      else{ *pBlk = b + 1; *pOff = 0; if( pBlkStart ) *pBlkStart = blkStart + off; }
    }
    return blkStart + off;
  }
}

static SQLITE_INLINE int bsearch_key(ProllyMutMap *mm, const u8 *pKey, int nKey, u64 prefix, int *pFound){
  return bsearch_key_pos(mm, pKey, nKey, prefix, pFound, 0, 0, 0);
}

static SQLITE_INLINE u32 hashPackSlot(u32 h, int phys){ return (h & MUTMAP_HASH_TAG_MASK) | (u32)(phys + 1); }

static SQLITE_INLINE int hashEntryMatches(ProllyMutMap *mm, int phys, const u8 *pKey, int nKey, u64 keyPrefix){
  const ProllyMutMapEntry *e = &mm->aEntries[phys];
  if( e->keyPrefix != keyPrefix ) return 0;
  if( mm->isIntKey ) return 1;
  return e->nKey == nKey && (nKey <= 8 || memcmp(e->pKey + 8, pKey + 8, (size_t)(nKey - 8)) == 0);
}

static SQLITE_INLINE int findPhysLinear(ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix){
  int i, n = mm->nEntries;
  for(i = 0; i < n; i++) if( hashEntryMatches(mm, i, pKey, nKey, keyPrefix) ) return i;
  return -1;
}

static void populateHashTable(ProllyMutMap *mm, u32 *aHash, u32 *aKeyHash, int nHash, int bNeedHash){
  int i, mask = nHash - 1;
  memset(aHash, 0, (size_t)nHash * sizeof(u32));
  for(i = 0; i < mm->nEntries; i++){
    u32 h = bNeedHash ? (aKeyHash[i] = hashKey(mm->aEntries[i].pKey, mm->aEntries[i].nKey, mm->aEntries[i].keyPrefix)) : aKeyHash[i];
    int slot = (int)(h & (u32)mask);
    while( aHash[slot] != 0 ) slot = (slot + 1) & mask;
    aHash[slot] = hashPackSlot(h, i);
  }
}

static SQLITE_NOINLINE int rebuildHash(ProllyMutMap *mm){
  int bNeedHash = (mm->nHashAlloc == 0);
  i64 minHash = ((i64)mm->nEntries + 1) * 2, maxHash = (i64)0x7fffffff / (i64)sizeof(u32), nHash = MUTMAP_MIN_HASH;
  u32 *aKeyHashNew = mm->aKeyHash;
  if( mm->nEntries >= MUTMAP_MAX_HASH_ENTRIES || minHash > maxHash ) return SQLITE_NOMEM;
  while( nHash < minHash ){ nHash *= 2; if( nHash > maxHash ) return SQLITE_NOMEM; }
  if( !aKeyHashNew ){
    if( mm->nAlloc <= 0 ) return SQLITE_OK;
    if( !(aKeyHashNew = sqlite3_malloc64((u64)mm->nAlloc * sizeof(u32))) ) return SQLITE_NOMEM;
  }
  if( nHash > (i64)mm->nHashAlloc ){
    u32 *aNew = sqlite3_realloc64(mm->aHash, (u64)nHash * sizeof(u32));
    if( !aNew ){ if( !mm->aKeyHash ) sqlite3_free(aKeyHashNew); return SQLITE_NOMEM; }
    mm->aHash = aNew; mm->nHashAlloc = (int)nHash;
  }else if( mm->nHashAlloc==0 ){ if( !mm->aKeyHash ) sqlite3_free(aKeyHashNew); return SQLITE_OK; }
  mm->aKeyHash = aKeyHashNew;
  populateHashTable(mm, mm->aHash, mm->aKeyHash, mm->nHashAlloc, bNeedHash);
  mm->hashGen++;
  return SQLITE_OK;
}

static SQLITE_INLINE int prefixMatchesCachedMiss(const ProllyMutMap *mm, const u8 *pKey, int nKey){
  int nM = (int)mm->nPrefixMiss;
  return nM>0 && mm->prefixMissGen==mm->generation && mm->prefixMissHashGen==mm->prefixHashGen
      && nKey>=nM && memcmp(pKey, mm->aPrefixMiss, (size_t)nM)==0
      && (nKey==nM || sortKeyByteStartsField(pKey[nM]));
}

static SQLITE_INLINE int ensureHashForInsert(ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix, int *pHashSlot){
  if( mm->keepSorted ) return SQLITE_OK;
  if( mm->nHashAlloc==0 ){
    if( mm->nEntries < MUTMAP_HASH_MIN_ENTRIES || (!mm->orderDirty && mm->preferSorted) ) return SQLITE_OK;
    if( mm->nPrefixHashField>0 && mm->nInserts==mm->nEntries && prefixMatchesCachedMiss(mm, pKey, nKey) ) return SQLITE_OK;
    if( mm->appendSorted && (mm->nEntries==0 || compareEntryToKey(mm, &mm->aEntries[mm->nEntries-1], pKey, nKey, keyPrefix)<0) ) return SQLITE_OK;
    if( pHashSlot ) *pHashSlot = -1;
    return rebuildHash(mm);
  }
  if( ((i64)mm->nEntries + 1) * 2 > (i64)mm->nHashAlloc ){ if( pHashSlot ) *pHashSlot = -1; return rebuildHash(mm); }
  return SQLITE_OK;
}

static SQLITE_INLINE void hashInsertPhys(ProllyMutMap *mm, int phys, u32 h){
  int mask, slot;
  if( mm->keepSorted || mm->nHashAlloc==0 ) return;
  mask = mm->nHashAlloc - 1; slot = (int)(h & (u32)mask);
  while( mm->aHash[slot] != 0 ) slot = (slot + 1) & mask;
  mm->aHash[slot] = hashPackSlot(h, phys);
}

static SQLITE_INLINE int hashProbePhys(ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix, u32 *pKeyHash, int *pHashSlot){
  u32 h = hashKey(pKey, nKey, keyPrefix), wantTag = h & MUTMAP_HASH_TAG_MASK, entry;
  int mask = mm->nHashAlloc - 1, slot = (int)(h & (u32)mask);
  const u32 *aHash = mm->aHash;
  if( pKeyHash ) *pKeyHash = h;
  while( (entry = aHash[slot]) != 0 ){
    if( (entry & MUTMAP_HASH_TAG_MASK) == wantTag ){
      int phys = (int)(entry & MUTMAP_HASH_PHYS_MASK) - 1;
      if( hashEntryMatches(mm, phys, pKey, nKey, keyPrefix) ) return phys;
    }
    slot = (slot + 1) & mask;
  }
  if( pHashSlot ) *pHashSlot = slot;
  return -1;
}

static SQLITE_INLINE int findPhysLazy(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix,
  int *pPhys, u32 *pKeyHash, int *pHasHash, int *pHashSlot
){
  *pPhys = -1; if( pHasHash ) *pHasHash = 0; if( pHashSlot ) *pHashSlot = -1;
  if( mm->nEntries==0 ) return SQLITE_OK;
  if( mm->nHashAlloc==0 ){
    int rc;
    if( mm->nEntries <= MUTMAP_HASH_MIN_ENTRIES ){ *pPhys = findPhysLinear(mm, pKey, nKey, keyPrefix); return SQLITE_OK; }
    if( mm->appendSorted && compareEntryToKey(mm, &mm->aEntries[mm->nEntries-1], pKey, nKey, keyPrefix)<0 ) return SQLITE_OK;
    if( (rc = rebuildHash(mm))!=SQLITE_OK ) return rc;
  }
  if( pHasHash ) *pHasHash = 1;
  *pPhys = hashProbePhys(mm, pKey, nKey, keyPrefix, pKeyHash, pHashSlot);
  return SQLITE_OK;
}

static void prefixHashDisable(ProllyMutMap *mm){
  sqlite3_free(mm->aPrefixHash); mm->aPrefixHash = 0; mm->nPrefixHashAlloc = 0;
  mm->nPrefixHashCount = 0; mm->nPrefixHashField = 0; mm->bPrefixHashDisabled = 1;
  mm->nPrefixMiss = 0; mm->prefixHashGen++;
}

static void prefixHashInsertPhys(ProllyMutMap *mm, int phys){
  const ProllyMutMapEntry *e = &mm->aEntries[phys];
  int nPref, mask, slot, nSameTag = 0; u32 h, wantTag, *aH;
  if( mm->nPrefixHashField==0 || mm->nPrefixHashAlloc==0 ) return;
  nPref = prollyMutMapSortKeyPrefixLen(e->pKey, e->nKey, (int)mm->nPrefixHashField);
  if( nPref<=0 ){ prefixHashDisable(mm); return; }
  h = hashKey(e->pKey, nPref, nPref>=8 ? e->keyPrefix : keyPrefix64(e->pKey, nPref));
  wantTag = h & MUTMAP_HASH_TAG_MASK; aH = mm->aPrefixHash;
  mask = mm->nPrefixHashAlloc - 1; slot = (int)(h & (u32)mask);
  while( aH[slot]!=0 ){
    if( (aH[slot] & MUTMAP_HASH_TAG_MASK)==wantTag && ++nSameTag >= MUTMAP_PREFIX_MAX_COLLISIONS ){ prefixHashDisable(mm); return; }
    slot = (slot + 1) & mask;
  }
  aH[slot] = hashPackSlot(h, phys); mm->nPrefixHashCount++;
}

static SQLITE_NOINLINE int rebuildPrefixHash(ProllyMutMap *mm, int nPrefixField){
  i64 minHash = ((i64)mm->nInserts + 1) * 2, maxHash = (i64)0x7fffffff / (i64)sizeof(u32), nHash = MUTMAP_MIN_HASH;
  int i;
  if( mm->nEntries >= MUTMAP_MAX_HASH_ENTRIES || minHash > maxHash ){ prefixHashDisable(mm); return SQLITE_OK; }
  while( nHash < minHash ){ nHash *= 2; if( nHash > maxHash ){ prefixHashDisable(mm); return SQLITE_OK; } }
  if( nHash > (i64)mm->nPrefixHashAlloc ){
    u32 *aNew = sqlite3_realloc64(mm->aPrefixHash, (u64)nHash * sizeof(u32));
    if( !aNew ){ prefixHashDisable(mm); return SQLITE_OK; }
    mm->aPrefixHash = aNew; mm->nPrefixHashAlloc = (int)nHash;
  }
  memset(mm->aPrefixHash, 0, (size_t)mm->nPrefixHashAlloc * sizeof(u32));
  mm->nPrefixHashCount = 0; mm->nPrefixHashField = (u8)nPrefixField; mm->nPrefixMiss = 0; mm->prefixHashGen++;
  for(i=0; i<mm->nEntries; i++){
    if( mm->aEntries[i].op==PROLLY_EDIT_INSERT ){
      prefixHashInsertPhys(mm, i);
      if( mm->bPrefixHashDisabled ) return SQLITE_OK;
    }
  }
  return SQLITE_OK;
}

static SQLITE_INLINE void prefixHashEnsureInsert(ProllyMutMap *mm, int phys){
  if( mm->nPrefixHashField==0 ) return;
  if( ((i64)mm->nPrefixHashCount + 1) * 2 > (i64)mm->nPrefixHashAlloc ){ rebuildPrefixHash(mm, (int)mm->nPrefixHashField); return; }
  if( mm->prefixMissSlot>=0 && mm->prefixMissSlot<mm->nPrefixHashAlloc && mm->aPrefixHash[mm->prefixMissSlot]==0
   && prefixMatchesCachedMiss(mm, mm->aEntries[phys].pKey, mm->aEntries[phys].nKey) ){
    mm->aPrefixHash[mm->prefixMissSlot] = hashPackSlot(mm->prefixMissHash, phys);
    mm->nPrefixHashCount++; mm->nPrefixMiss = 0; return;
  }
  prefixHashInsertPhys(mm, phys);
}

static void prefixHashRemovePhys(ProllyMutMap *mm, int phys){
  const ProllyMutMapEntry *e; int nPref, mask, slot, next; u32 h, wantEntry, *aH;
  if( mm->nPrefixHashField==0 || mm->nPrefixHashAlloc==0 ) return;
  mm->nPrefixMiss = 0; mm->prefixHashGen++; e = &mm->aEntries[phys];
  nPref = prollyMutMapSortKeyPrefixLen(e->pKey, e->nKey, (int)mm->nPrefixHashField);
  if( nPref<=0 ){ prefixHashDisable(mm); return; }
  h = hashKey(e->pKey, nPref, nPref>=8 ? e->keyPrefix : keyPrefix64(e->pKey, nPref));
  wantEntry = hashPackSlot(h, phys); aH = mm->aPrefixHash; mask = mm->nPrefixHashAlloc - 1;
  slot = (int)(h & (u32)mask);
  while( aH[slot]!=0 && aH[slot]!=wantEntry ) slot = (slot + 1) & mask;
  if( aH[slot]!=wantEntry ) return;
  mm->nPrefixHashCount--; next = (slot + 1) & mask;
  while( aH[next]!=0 ){
    const ProllyMutMapEntry *en = &mm->aEntries[(int)(aH[next] & MUTMAP_HASH_PHYS_MASK) - 1];
    int enPref = prollyMutMapSortKeyPrefixLen(en->pKey, en->nKey, (int)mm->nPrefixHashField), ideal;
    if( enPref<=0 ){ prefixHashDisable(mm); return; }
    ideal = (int)(hashKey(en->pKey, enPref, enPref>=8 ? en->keyPrefix : keyPrefix64(en->pKey, enPref)) & (u32)mask);
    if( ((u32)(next - ideal) & (u32)mask) >= ((u32)(next - slot) & (u32)mask) ){ aH[slot] = aH[next]; slot = next; }
    next = (next + 1) & mask;
  }
  aH[slot] = 0;
}

static SQLITE_INLINE int mutMapShouldDropPreferSorted(const ProllyMutMap *mm, int bNonMono, int bPreCheck){
  u32 age;
  if( mm->keepSorted || !mm->preferSorted ) return 0;
  age = mm->generation - mm->orderGeneration;
  if( mm->nOrderBlocks > MUTMAP_LARGE_ORDER_BLOCKS ){
    return age >= MUTMAP_LARGE_SORTED_WINDOW
        && (int)mm->nNonMonoWrites >= (bPreCheck ? MUTMAP_NONMONO_DROP_MIN : MUTMAP_NONMONO_DROP_MIN - 1)
        && (bPreCheck || bNonMono);
  }
  return !bPreCheck && age >= MUTMAP_SORTED_WRITE_WINDOW && bNonMono;
}

static void mutMapDropPreferSorted(ProllyMutMap *mm){
  mm->preferSorted = 0; mm->orderDirty = 1; mm->orderIdentity = 0; mm->nNonMonoWrites = 0;
  orderBlocksFreeAll(mm, 0);
}

static int ensureOrder(ProllyMutMap *mm){
  int rc;
  mm->preferSorted = 1; mm->orderGeneration = mm->generation; mm->nNonMonoWrites = 0;
  if( mm->keepSorted || !mm->orderDirty ) return SQLITE_OK;
  mm->iLastOrderIdx = mm->nEntries;
  if( mm->appendSorted ){ mm->orderIdentity = 1; mm->orderDirty = 0; return SQLITE_OK; }
  if( (rc = mutmapSortOrder(mm))!=SQLITE_OK ) return rc;
  mm->orderIdentity = 0; mm->orderDirty = 0;
  return SQLITE_OK;
}
int prollyMutMapEnsureOrder(ProllyMutMap *mm){ return ensureOrder(mm); }

static int rankEntryWithoutOrder(ProllyMutMap *mm, int phys){
  ProllyMutMapEntry *target = &mm->aEntries[phys]; int rank = 0, i;
  for(i=0; i<mm->nEntries; i++){
    if( i!=phys && prollyKeyCmp(mm->aEntries[i].pKey, mm->aEntries[i].nKey, target->pKey, target->nKey) < 0 ) rank++;
  }
  return rank;
}

static SQLITE_NOINLINE int growCapacity(ProllyMutMap *mm){
  i64 nNew = mm->nAlloc ? (i64)mm->nAlloc * 2 : MUTMAP_INIT_CAP; ProllyMutMapEntry *aNew;
  if( nNew < MUTMAP_INIT_CAP ) nNew = MUTMAP_INIT_CAP;
  if( nNew > (i64)0x7fffffff / (i64)sizeof(ProllyMutMapEntry) || nNew > MUTMAP_MAX_HASH_ENTRIES ) return SQLITE_NOMEM;
  if( mm->aEntries == mm->aInlineEntries ){
    if( !(aNew = sqlite3_malloc64((u64)nNew * sizeof(ProllyMutMapEntry))) ) return SQLITE_NOMEM;
    if( mm->nEntries > 0 ) memcpy(aNew, mm->aInlineEntries, (size_t)mm->nEntries * sizeof(ProllyMutMapEntry));
  }else if( !(aNew = sqlite3_realloc64(mm->aEntries, (u64)nNew * sizeof(ProllyMutMapEntry))) ){ return SQLITE_NOMEM; }
  mm->aEntries = aNew;
  if( mm->aKeyHash ){
    u32 *aKhNew = sqlite3_realloc64(mm->aKeyHash, (u64)nNew * sizeof(u32));
    if( !aKhNew ) return SQLITE_NOMEM;
    mm->aKeyHash = aKhNew;
  }
  mm->nAlloc = (int)nNew;
  return SQLITE_OK;
}

static SQLITE_INLINE int ensureCapacity(ProllyMutMap *mm){
  assert( mm!=0 && mm->nEntries>=0 && mm->nAlloc>=0 && mm->nEntries<=mm->nAlloc );
  return mm->nEntries >= mm->nAlloc ? growCapacity(mm) : SQLITE_OK;
}

static SQLITE_INLINE int normalizeWriteBlock(const ProllyMutMap *mm, int *pBlk, int *pPos, int idx){
  int b = *pBlk, pos = *pPos;
  if( b < 0 ) return idx;
  if( b + 1 < mm->nOrderBlocks && pos == mm->aOrder[b].nCount && mm->aOrder[b].nCount >= MUTMAP_ORDER_BLOCK_CAP ){
    *pBlk = ++b; *pPos = pos = 0;
  }
  return mm->keepSorted ? 0 : prollyMutMapOrderBlockStart(mm, b) + pos;
}

static void insertOrderEntryAtBlock(ProllyMutMap *mm, int b, int pos, int idx, int phys){
  ProllyMutMapOrderBlock *pB;
  assert( phys>=0 && phys<=mm->nEntries );
  if( mm->nOrderBlocks == 0 ){
    assert( mm->aPos!=0 && mm->nOrderBlockAlloc>=1 );
    pB = &mm->aOrder[0]; pB->aPhys = mm->aPos; mm->aPos = 0;
    pB->aPhys[0] = phys; pB->nCount = 1; pB->iBit = 1;
    pB->firstPrefix = mm->aEntries[phys].keyPrefix;
    mm->nOrderBlocks = 1; mm->orderBitPow2 = 1; mm->iLastOrderIdx = 1;
    return;
  }
  assert( b>=0 && b<mm->nOrderBlocks );
  pB = &mm->aOrder[b]; assert( pos>=0 && pos<=pB->nCount );
  if( pB->nCount < MUTMAP_ORDER_BLOCK_CAP ){
    if( pos < pB->nCount ) memmove(&pB->aPhys[pos + 1], &pB->aPhys[pos], (size_t)(pB->nCount - pos) * sizeof(int));
    pB->aPhys[pos] = phys; pB->nCount++;
    if( pos == 0 ) pB->firstPrefix = mm->aEntries[phys].keyPrefix;
    prollyMutMapOrderBitAdd(mm, b, 1);
  }else if( b == mm->nOrderBlocks - 1 && pos == pB->nCount ){
    ProllyMutMapOrderBlock *pNew = &mm->aOrder[mm->nOrderBlocks++];
    assert( mm->aPos!=0 && mm->nOrderBlockAlloc>=mm->nOrderBlocks );
    pNew->aPhys = mm->aPos; mm->aPos = 0; pNew->aPhys[0] = phys; pNew->nCount = 1;
    pNew->firstPrefix = mm->aEntries[phys].keyPrefix;
    prollyMutMapOrderBitAppendLast(mm, 1);
  }else{
    int nLeft = MUTMAP_ORDER_BLOCK_SPLIT, nRight = pB->nCount - nLeft;
    int *aRight = mm->aPos; ProllyMutMapOrderBlock *pRight;
    assert( aRight!=0 && mm->nOrderBlockAlloc>mm->nOrderBlocks );
    mm->aPos = 0;
    if( b + 1 < mm->nOrderBlocks ){
      memmove(&mm->aOrder[b + 2], &mm->aOrder[b + 1], (size_t)(mm->nOrderBlocks - b - 1) * sizeof(ProllyMutMapOrderBlock));
    }
    mm->nOrderBlocks++; pB = &mm->aOrder[b]; pRight = &mm->aOrder[b + 1];
    memcpy(aRight, &pB->aPhys[nLeft], (size_t)nRight * sizeof(int));
    pB->nCount = nLeft; pRight->aPhys = aRight; pRight->nCount = nRight;
    if( pos <= nLeft ){
      if( pos < nLeft ) memmove(&pB->aPhys[pos + 1], &pB->aPhys[pos], (size_t)(nLeft - pos) * sizeof(int));
      pB->aPhys[pos] = phys; pB->nCount = nLeft + 1;
      if( pos == 0 ) pB->firstPrefix = mm->aEntries[phys].keyPrefix;
    }else{
      int rpos = pos - nLeft;
      if( rpos < nRight ) memmove(&aRight[rpos + 1], &aRight[rpos], (size_t)(nRight - rpos) * sizeof(int));
      aRight[rpos] = phys; pRight->nCount = nRight + 1;
    }
    pRight->firstPrefix = mm->aEntries[aRight[0]].keyPrefix;
    prollyMutMapOrderBitRebuild(mm);
  }
  mm->iLastOrderIdx = idx + 1;
}

static void materializeIdentityOrderWithInsert(ProllyMutMap *mm, int idx, int phys){
  int nTotal = mm->nEntries + 1;
  int nPerBlk = nTotal <= MUTMAP_ORDER_BLOCK_CAP ? nTotal : MUTMAP_ORDER_BLOCK_BUILD_FILL;
  int nBlocks = (nTotal + nPerBlk - 1) / nPerBlk, pos = 0, b;
  assert( mm->nOrderBlocks >= nBlocks );
  for(b = 0; b < nBlocks; b++){
    ProllyMutMapOrderBlock *pB = &mm->aOrder[b];
    int cnt = nTotal - pos > nPerBlk ? nPerBlk : nTotal - pos, k;
    pB->nCount = cnt;
    for(k = 0; k < cnt; k++){ int r = pos + k; pB->aPhys[k] = r < idx ? r : (r == idx ? phys : r - 1); }
    pB->firstPrefix = mm->aEntries[pB->aPhys[0]].keyPrefix;
    pos += cnt;
  }
  while( mm->nOrderBlocks > nBlocks ) sqlite3_free(mm->aOrder[--mm->nOrderBlocks].aPhys);
  prollyMutMapOrderBitRebuild(mm);
  mm->iLastOrderIdx = idx + 1; mm->orderIdentity = 0;
}

int prollyMutMapInit(ProllyMutMap *mm, u8 isIntKey){ return prollyMutMapInitMode(mm, isIntKey, 1); }

int prollyMutMapInitMode(ProllyMutMap *mm, u8 isIntKey, u8 keepSorted){
  memset(mm, 0, offsetof(ProllyMutMap, aInlineEntries));
  mm->isIntKey = isIntKey; mm->keepSorted = keepSorted;
  mm->appendSorted = 1; mm->orderDirty = keepSorted ? 0 : 1; mm->iFirstDel = -1;
  if( !keepSorted ){ mm->aEntries = mm->aInlineEntries; mm->nAlloc = MUTMAP_INLINE_ENTRIES; }
  return SQLITE_OK;
}

static void mutMapTrackDelete(ProllyMutMap *mm, int phys){
  int k, out;
  if( mm->iFirstDel < 0 || phys < mm->iFirstDel ) mm->iFirstDel = phys;
  if( mm->bRecentDelOverflow ) return;
  for(k = 0; k < (int)mm->nRecentDel; k++) if( mm->aRecentDel[k] == phys ) return;
  if( (int)mm->nRecentDel < MUTMAP_VERIFY_TRACK_MAX ){ mm->aRecentDel[mm->nRecentDel++] = phys; return; }
  for(k = 0, out = 0; k < (int)mm->nRecentDel; k++){
    int p = mm->aRecentDel[k];
    if( p >= 0 && p < mm->nEntries && mm->aEntries[p].bNeedVerify ) mm->aRecentDel[out++] = p;
  }
  mm->nRecentDel = (u8)out;
  if( out < MUTMAP_VERIFY_TRACK_MAX ) mm->aRecentDel[mm->nRecentDel++] = phys;
  else mm->bRecentDelOverflow = 1;
}

static SQLITE_INLINE void updateAppendSorted(ProllyMutMap *mm, int phys){
  ProllyMutMapEntry *pPrev, *pNew;
  if( mm->keepSorted || !mm->appendSorted || phys<=0 ) return;
  pPrev = &mm->aEntries[phys - 1]; pNew = &mm->aEntries[phys];
  if( pPrev->keyPrefix != pNew->keyPrefix ){ if( pPrev->keyPrefix > pNew->keyPrefix ) mm->appendSorted = 0; return; }
  if( !mm->isIntKey && compareEntryToKey(mm, pPrev, pNew->pKey, pNew->nKey, pNew->keyPrefix) > 0 ) mm->appendSorted = 0;
}

static SQLITE_INLINE int initAppendedEntry(
  ProllyMutMap *mm, ProllyMutMapEntry *e, const u8 *pKey, int nKey, u64 keyPrefix,
  const u8 *pVal, int nVal, u8 op, i64 nZeroTail
){
  e->op = op; if( op==PROLLY_EDIT_DELETE ) mm->bHasDelete = 1;
  e->bornAt = encodeLevel(mm, mm->currentSavepointLevel); e->nZeroTail = (int)nZeroTail;
  if( !mm->isIntKey && nVal==0 && pKey && nKey>0 ){
    u8 *pDst = arenaAlloc(mm, nKey);
    if( !pDst ) return SQLITE_NOMEM;
    memcpy(pDst, pKey, (size_t)nKey);
    e->bValHeap = 0; e->bInTree = 0; e->bNeedVerify = 0; e->keyPrefix = keyPrefix;
    e->pKey = pDst; e->nKey = nKey; e->pVal = 0; e->nVal = 0; e->nValAlloc = 0;
    return SQLITE_OK;
  }
  return copyEntryData(mm, e, pKey, nKey, keyPrefix, pVal, nVal);
}

static int appendEntry(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix,
  u32 keyHash, int bHasHash, int hashSlot,
  const u8 *pVal, int nVal, int idx, int blk, int blkPos, u8 op, i64 nZeroTail
){
  ProllyMutMapEntry *e; int phys, rc;
  int bNonMono = (idx - mm->iLastOrderIdx > MUTMAP_POS_UPDATE_LIMIT || mm->iLastOrderIdx - idx > MUTMAP_POS_UPDATE_LIMIT);
  int bDropPreferSorted = !mm->orderDirty && mutMapShouldDropPreferSorted(mm, bNonMono, 0);
  int bMaintainOrder = mm->keepSorted || (!mm->orderDirty && mm->preferSorted && !bDropPreferSorted);
  int bNeedMaterialize = !mm->keepSorted && bMaintainOrder && mm->orderIdentity && mm->nEntries > 0 && (!mm->appendSorted || idx < mm->nEntries);
  int bNeedOrderInsert = bMaintainOrder && !mm->orderIdentity;
  if( (rc = ensureCapacity(mm))!=SQLITE_OK ) return rc;
  if( (rc = ensureHashForInsert(mm, pKey, nKey, keyPrefix, &hashSlot))!=SQLITE_OK ) return rc;
  if( bNeedMaterialize ){
    int nTotal = mm->nEntries + 1, nPerBlk = nTotal <= MUTMAP_ORDER_BLOCK_CAP ? nTotal : MUTMAP_ORDER_BLOCK_BUILD_FILL;
    if( (rc = orderBlocksPrepareCount(mm, (nTotal + nPerBlk - 1) / nPerBlk))!=SQLITE_OK ) return rc;
  }else if( bNeedOrderInsert && (rc = orderBlocksReserveForBlock(mm, blk))!=SQLITE_OK ){ return rc; }
  phys = mm->nEntries; e = &mm->aEntries[phys];
  if( (rc = initAppendedEntry(mm, e, pKey, nKey, keyPrefix, pVal, nVal, op, nZeroTail))!=SQLITE_OK ) return rc;
  mm->nBytes += (i64)e->nKey + (i64)e->nVal + (i64)sizeof(*e);
  updateAppendSorted(mm, phys);
  if( bDropPreferSorted ) mutMapDropPreferSorted(mm);
  if( mm->keepSorted ){
    insertOrderEntryAtBlock(mm, blk, blkPos, idx, phys);
  }else if( !mm->orderDirty && mm->preferSorted ){
    if( bNonMono ){ if( mm->nNonMonoWrites < 0xffff ) mm->nNonMonoWrites++; } else mm->nNonMonoWrites = 0;
    if( mm->orderIdentity ){
      if( mm->appendSorted ) mm->iLastOrderIdx = mm->nEntries + 1;
      else materializeIdentityOrderWithInsert(mm, idx, phys);
    }else{ insertOrderEntryAtBlock(mm, blk, blkPos, idx, phys); }
  }else{
    mm->iLastOrderIdx = mm->nEntries + 1; mm->orderIdentity = 0; mm->orderDirty = 1;
  }
  mm->nEntries++;
  if( op==PROLLY_EDIT_INSERT ){ mm->nInserts++; if( mm->nPrefixHashField>0 ) prefixHashEnsureInsert(mm, phys); }
  else{ mutMapTrackDelete(mm, phys); }
  mm->nPrefixMiss = 0;
  if( !mm->keepSorted && mm->nHashAlloc>0 ){
    u32 h = bHasHash ? keyHash : hashKey(e->pKey, e->nKey, e->keyPrefix);
    mm->aKeyHash[phys] = h;
    if( hashSlot >= 0 ){ assert( mm->aHash[hashSlot] == 0 ); mm->aHash[hashSlot] = hashPackSlot(h, phys); }
    else hashInsertPhys(mm, phys, h);
  }
  mm->seekMissKind = 0;
  if( op==PROLLY_EDIT_DELETE && mm->probeMissKind && mm->probeMissGen==mm->generation ){
    int bSame = (keyPrefix==mm->probeMissPrefix)
      && (mm->isIntKey || (nKey==(int)mm->nProbeMissKey && memcmp(pKey, mm->aProbeMissKey, (size_t)nKey)==0));
    if( bSame ) mm->probeMissKind = 0; else mm->probeMissGen = mm->generation + 1;
  }else{ mm->probeMissKind = 0; }
  mm->generation++;
  return SQLITE_OK;
}

static int appendUndoRec(ProllyMutMap *mm, int idx, int *pbTransferred){
  ProllyMutMapEntry *e;
  ProllyMutMapUndoRec *rec;
  if( pbTransferred ) *pbTransferred = 0;
  if( mm->nUndo >= mm->nUndoAlloc ){
    i64 nNew = mm->nUndoAlloc ? (i64)mm->nUndoAlloc * 2 : 8;
    ProllyMutMapUndoRec *aNew;
    if( nNew > (i64)0x7fffffff / (i64)sizeof(ProllyMutMapUndoRec) ) return SQLITE_NOMEM;
    aNew = sqlite3_realloc64(mm->aUndo, (u64)nNew * sizeof(ProllyMutMapUndoRec));
    if( !aNew ) return SQLITE_NOMEM;
    mm->aUndo = aNew; mm->nUndoAlloc = (int)nNew;
  }
  e = &mm->aEntries[idx]; rec = &mm->aUndo[mm->nUndo];
  rec->level = mm->currentSavepointLevel; rec->entryIdx = idx;
  rec->prevBornAt = decodeLevel(mm, e->bornAt); rec->prevOp = e->op;
  rec->nPrevVal = e->nVal; rec->nPrevZeroTail = e->nZeroTail;
  if( e->nVal > 0 && e->pVal ){
    if( e->bValHeap ){
      rec->prevVal = e->pVal;
      e->pVal = 0; e->nVal = 0; e->nValAlloc = 0; e->bValHeap = 0;
      if( pbTransferred ) *pbTransferred = 1;
    }else{
      rec->prevVal = (u8*)sqlite3_malloc64((u64)e->nVal + PROLLY_NODE_BUFFER_SLOP);
      if( !rec->prevVal ) return SQLITE_NOMEM;
      mm->nBytes += e->nVal;
      memcpy(rec->prevVal, e->pVal, (size_t)e->nVal);
      memset(rec->prevVal + e->nVal, 0, PROLLY_NODE_BUFFER_SLOP);
    }
  }else{
    rec->prevVal = 0; rec->nPrevVal = 0;
  }
  mm->nUndo++;
  return SQLITE_OK;
}

static void popUndoRec(ProllyMutMap *mm, int bRestoreEntry, int savedValAlloc){
  ProllyMutMapUndoRec *rec;
  assert( mm->nUndo > 0 );
  rec = &mm->aUndo[--mm->nUndo];
  if( bRestoreEntry ){
    ProllyMutMapEntry *e = &mm->aEntries[rec->entryIdx];
    e->pVal = rec->prevVal; e->nVal = rec->nPrevVal;
    e->nValAlloc = savedValAlloc; e->bValHeap = 1; mm->bHasValHeap = 1;
    rec->prevVal = 0;
  }else if( rec->prevVal ){
    mutMapSubBytes(mm, rec->nPrevVal);
    sqlite3_free(rec->prevVal); rec->prevVal = 0;
  }
}

static int replaceExistingEntry(
  ProllyMutMap *mm, int phys, const u8 *pVal, int nVal, i64 nZeroTail
){
  ProllyMutMapEntry *e = &mm->aEntries[phys];
  int pushedUndo = 0, bTransferred = 0, savedValAlloc = e->nValAlloc, wasIns, rc;
  if( mm->currentSavepointLevel > 0
   && decodeLevel(mm, e->bornAt) < mm->currentSavepointLevel ){
    rc = appendUndoRec(mm, phys, &bTransferred);
    if( rc!=SQLITE_OK ) return rc;
    pushedUndo = 1;
  }
  rc = replaceEntryValue(mm, e, pVal, nVal);
  if( rc!=SQLITE_OK ){
    if( pushedUndo ) popUndoRec(mm, bTransferred, savedValAlloc);
    return rc;
  }
  wasIns = (e->op==PROLLY_EDIT_INSERT);
  e->op = PROLLY_EDIT_INSERT; e->nZeroTail = (int)nZeroTail;
  e->bornAt = encodeLevel(mm, mm->currentSavepointLevel);
  if( !wasIns ){
    mm->nInserts++;
    if( mm->nPrefixHashField>0 ) prefixHashEnsureInsert(mm, phys);
  }
  mm->seekMissKind = 0; mm->probeMissKind = 0; mm->nPrefixMiss = 0;
  return SQLITE_OK;
}

static int mutMapFindForWrite(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix, int bTryAppendEnd,
  int *pIdx, int *pBlk, int *pBlkPos, int *pPhys,
  u32 *pKeyHash, int *pHasHash, int *pHashSlot
){
  int found = 0, idx = 0, blk = -1, blkPos = 0, phys = -1;
  *pHasHash = 0; *pHashSlot = -1;
  if( mm->keepSorted || !mm->orderDirty ){
    if( bTryAppendEnd && mm->nEntries>0
     && compareEntryToKey(mm, lastOrderedEntry(mm), pKey, nKey, keyPrefix)<0 ){
      idx = mm->nEntries;
      if( !mm->orderIdentity && mm->nOrderBlocks > 0 ){ blk = mm->nOrderBlocks - 1; blkPos = mm->aOrder[blk].nCount; }
      *pIdx = idx; *pBlk = blk; *pBlkPos = blkPos; *pPhys = -1; return SQLITE_OK;
    }
    if( !mm->keepSorted && mm->nHashAlloc>0 ){
      int rc = findPhysLazy(mm, pKey, nKey, keyPrefix, &phys, pKeyHash, pHasHash, pHashSlot);
      if( rc!=SQLITE_OK ) return rc;
      if( phys >= 0 ){ *pIdx = 0; *pBlk = -1; *pBlkPos = 0; *pPhys = phys; return SQLITE_OK; }
      if( mutMapShouldDropPreferSorted(mm, 0, 1) ){
        mutMapDropPreferSorted(mm); *pIdx = 0; *pBlk = -1; *pBlkPos = 0; *pPhys = -1; return SQLITE_OK;
      }
      if( mm->nEntries > 0 ){
        idx = bsearch_key_loc(mm, pKey, nKey, keyPrefix, &found, &blk, &blkPos, 0);
        assert( !found );
        idx = normalizeWriteBlock(mm, &blk, &blkPos, idx);
      }
    }else{
      idx = bsearch_key_loc(mm, pKey, nKey, keyPrefix, &found, &blk, &blkPos, &phys);
      if( !found ) idx = normalizeWriteBlock(mm, &blk, &blkPos, idx);
    }
  }else{
    int rc = findPhysLazy(mm, pKey, nKey, keyPrefix, &phys, pKeyHash, pHasHash, pHashSlot);
    if( rc!=SQLITE_OK ) return rc;
  }
  *pIdx = idx; *pBlk = blk; *pBlkPos = blkPos; *pPhys = phys;
  return SQLITE_OK;
}

static int deleteExistingEntry(ProllyMutMap *mm, int phys){
  ProllyMutMapEntry *e = &mm->aEntries[phys];
  if( e->op!=PROLLY_EDIT_INSERT ){ mutMapTrackDelete(mm, phys); return SQLITE_OK; }
  if( mm->currentSavepointLevel > 0
   && decodeLevel(mm, e->bornAt) < mm->currentSavepointLevel ){
    int rc = appendUndoRec(mm, phys, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  mutMapSubBytes(mm, e->nVal);
  if( e->bValHeap ){ sqlite3_free(e->pVal); e->pVal = 0; e->nValAlloc = 0; e->bValHeap = 0; }
  e->op = PROLLY_EDIT_DELETE; mm->nInserts--; assert( mm->nInserts >= 0 );
  if( mm->nPrefixHashField>0 ) prefixHashRemovePhys(mm, phys);
  mm->bHasDelete = 1; e->nVal = 0; e->nZeroTail = 0;
  e->bornAt = encodeLevel(mm, mm->currentSavepointLevel);
  mm->seekMissKind = 0; mutMapTrackDelete(mm, phys);
  return SQLITE_OK;
}

static SQLITE_INLINE int mutMapAppendSortedFast(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix,
  const u8 *pVal, int nVal, ProllyMutMapEntry **ppEntry
){
  ProllyMutMapEntry *e; int phys = mm->nEntries, rc;
  assert( phys < mm->nAlloc );
  e = &mm->aEntries[phys];
  if( (rc = initAppendedEntry(mm, e, pKey, nKey, keyPrefix, pVal, nVal, PROLLY_EDIT_INSERT, 0))!=SQLITE_OK ) return rc;
  mm->nBytes += (i64)e->nKey + (i64)e->nVal + (i64)sizeof(*e);
  mm->iLastOrderIdx = phys + 1; mm->orderIdentity = 0; mm->nEntries = phys + 1; mm->nInserts++;
  mm->nPrefixMiss = 0; mm->seekMissKind = 0; mm->probeMissKind = 0; mm->generation++;
  if( ppEntry ) *ppEntry = e;
  return SQLITE_OK;
}
static int mutMapInsertCore(
  ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal, i64 nZeroTail, int bTryAppendEnd, ProllyMutMapEntry **ppEntry
){
  int idx = 0, blk = -1, blkPos = 0, phys = -1, bHasHash = 0, hashSlot = -1, rc;
  u32 keyHash = 0; u64 keyPrefix;
  if( ppEntry ) *ppEntry = 0;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( !mm->keepSorted && mm->orderDirty && mm->nHashAlloc==0 && mm->nPrefixHashField==0
   && mm->appendSorted && nZeroTail==0 && mm->nEntries < mm->nAlloc
   && (mm->nEntries==0 || compareEntryToKey(mm, &mm->aEntries[mm->nEntries-1], pKey, nKey, keyPrefix)<0) ){
    return mutMapAppendSortedFast(mm, pKey, nKey, keyPrefix, pVal, nVal, ppEntry);
  }
  if( !mm->isIntKey && !mm->keepSorted && mm->orderDirty
   && mm->nPrefixHashField>0 && mm->nInserts==mm->nEntries
   && prefixMatchesCachedMiss(mm, pKey, nKey) ){
    rc = appendEntry(mm, pKey, nKey, keyPrefix, 0, 0, -1, pVal, nVal, 0, -1, 0, PROLLY_EDIT_INSERT, nZeroTail);
    if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[mm->nEntries-1];
    return rc;
  }
  rc = mutMapFindForWrite(mm, pKey, nKey, keyPrefix, bTryAppendEnd, &idx, &blk, &blkPos, &phys, &keyHash, &bHasHash, &hashSlot);
  if( rc!=SQLITE_OK ) return rc;
  if( phys >= 0 ){
    rc = replaceExistingEntry(mm, phys, pVal, nVal, nZeroTail);
    if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[phys];
    return rc;
  }
  rc = appendEntry(mm, pKey, nKey, keyPrefix, keyHash, bHasHash, hashSlot, pVal, nVal, idx, blk, blkPos, PROLLY_EDIT_INSERT, nZeroTail);
  if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[mm->nEntries-1];
  return rc;
}
int prollyMutMapInsert(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, const u8 *pVal, int nVal){
  return prollyMutMapInsertGetEntry(mm, pKey, nKey, intKey, pVal, nVal, 0);
}
int prollyMutMapInsertGetEntry(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, const u8 *pVal, int nVal, ProllyMutMapEntry **ppEntry){
  assert( mm!=0 && nKey>=0 && nVal>=0 );
  prollyStatAdd(mm->pStats, nPendingInsert, 1);
  return mutMapInsertCore(mm, pKey, nKey, intKey, pVal, nVal, 0, 1, ppEntry);
}
static int mutMapAppendAbsentHint(
  ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, const u8 *pVal, int nVal, u8 op,
  u32 keyHash, int hashSlot, u32 hashGen, ProllyMutMapEntry **ppEntry
){
  int found = 0, idx = 0, blk = -1, blkPos = 0, rc, bHasHash = 0, useSlot = -1;
  u64 keyPrefix;
  if( ppEntry ) *ppEntry = 0;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( hashSlot>=0 && mm->nHashAlloc>0 && mm->hashGen==hashGen && hashSlot<mm->nHashAlloc && mm->aHash[hashSlot]==0 ){
    bHasHash = 1; useSlot = hashSlot;
  }
  if( mm->keepSorted || !mm->orderDirty ){
    if( !mm->keepSorted && mm->nHashAlloc>0 && !bHasHash ){
      int phys = -1;
      if( (rc = findPhysLazy(mm, pKey, nKey, keyPrefix, &phys, &keyHash, &bHasHash, &useSlot))!=SQLITE_OK ) return rc;
      if( phys >= 0 ){
        rc = op==PROLLY_EDIT_INSERT ? replaceExistingEntry(mm, phys, pVal, nVal, 0) : deleteExistingEntry(mm, phys);
        if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[phys];
        return rc;
      }
    }
    if( !mm->keepSorted && mutMapShouldDropPreferSorted(mm, 0, 1) ){ mutMapDropPreferSorted(mm); }
    else if( mm->nEntries==0 ){ idx = 0; }
    else if( compareEntryToKey(mm, lastOrderedEntry(mm), pKey, nKey, keyPrefix)<0 ){
      idx = mm->nEntries;
      if( !mm->orderIdentity && mm->nOrderBlocks > 0 ){ blk = mm->nOrderBlocks - 1; blkPos = mm->aOrder[blk].nCount; }
    }else{
      int phys = -1;
      idx = bsearch_key_loc(mm, pKey, nKey, keyPrefix, &found, &blk, &blkPos, &phys);
      if( found ){
        rc = op==PROLLY_EDIT_INSERT ? replaceExistingEntry(mm, phys, pVal, nVal, 0) : deleteExistingEntry(mm, phys);
        if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[phys];
        return rc;
      }
      idx = normalizeWriteBlock(mm, &blk, &blkPos, idx);
    }
  }
  rc = appendEntry(mm, pKey, nKey, keyPrefix, keyHash, bHasHash, useSlot, pVal, nVal, idx, blk, blkPos, op, 0);
  if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[mm->nEntries-1];
  return rc;
}
int prollyMutMapInsertAbsentGetEntryHint(
  ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, const u8 *pVal, int nVal,
  u32 keyHash, int hashSlot, u32 hashGen, ProllyMutMapEntry **ppEntry
){
  if( !mm->keepSorted && mm->orderDirty && mm->nHashAlloc==0 && mm->nPrefixHashField==0
   && mm->appendSorted && mm->nEntries < mm->nAlloc ){
    const u8 *pK = pKey; int nK = nKey;
    u64 keyPrefix = prepKeyPrefix(mm, &pK, &nK, intKey);
    if( mm->nEntries==0 || compareEntryToKey(mm, &mm->aEntries[mm->nEntries-1], pK, nK, keyPrefix)<0 ){
      return mutMapAppendSortedFast(mm, pK, nK, keyPrefix, pVal, nVal, ppEntry);
    }
  }
  return mutMapAppendAbsentHint(mm, pKey, nKey, intKey, pVal, nVal, PROLLY_EDIT_INSERT, keyHash, hashSlot, hashGen, ppEntry);
}

int prollyMutMapInsertAtOrderIdx(
  ProllyMutMap *mm, int hintIdx, const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal, ProllyMutMapEntry **ppEntry, int *pOutIdx
){
  assert( mm!=0 && nKey>=0 && nVal>=0 );
  if( pOutIdx ) *pOutIdx = -1;
  if( ppEntry ) *ppEntry = 0;
  if( (mm->keepSorted || !mm->orderDirty) && hintIdx>=0 && hintIdx<=mm->nEntries ){
    const u8 *pK = pKey; int nK = nKey, blk = -1, blkPos = 0, bValid = 0;
    u64 keyPrefix = prepKeyPrefix(mm, &pK, &nK, intKey);
    if( mm->nEntries == 0 || mm->orderIdentity ){
      bValid = (hintIdx==0 || compareEntryToKey(mm, &mm->aEntries[hintIdx-1], pK, nK, keyPrefix) < 0)
            && (hintIdx==mm->nEntries || compareEntryToKey(mm, &mm->aEntries[hintIdx], pK, nK, keyPrefix) > 0);
    }else{
      const ProllyMutMapEntry *pPrev = 0, *pNext = 0;
      if( hintIdx == mm->nEntries ){
        blk = mm->nOrderBlocks - 1; blkPos = mm->aOrder[blk].nCount;
        pPrev = &mm->aEntries[mm->aOrder[blk].aPhys[blkPos - 1]];
      }else{
        int blkStart = 0;
        blk = prollyMutMapOrderFindBlockForRank(mm, hintIdx, &blkStart);
        blkPos = hintIdx - blkStart;
        pNext = &mm->aEntries[mm->aOrder[blk].aPhys[blkPos]];
        if( hintIdx > 0 ){
          pPrev = blkPos > 0 ? &mm->aEntries[mm->aOrder[blk].aPhys[blkPos - 1]]
                : &mm->aEntries[mm->aOrder[blk - 1].aPhys[mm->aOrder[blk - 1].nCount - 1]];
        }
      }
      bValid = (!pPrev || compareEntryToKey(mm, pPrev, pK, nK, keyPrefix) < 0)
            && (!pNext || compareEntryToKey(mm, pNext, pK, nK, keyPrefix) > 0);
    }
    if( bValid ){
      int rc;
      prollyStatAdd(mm->pStats, nPendingInsert, 1);
      mm->orderGeneration = mm->generation; mm->nNonMonoWrites = 0;
      rc = appendEntry(mm, pK, nK, keyPrefix, 0, 0, -1, pVal, nVal, hintIdx, blk, blkPos, PROLLY_EDIT_INSERT, 0);
      if( rc==SQLITE_OK ){
        if( ppEntry ) *ppEntry = &mm->aEntries[mm->nEntries-1];
        if( pOutIdx && (mm->keepSorted || !mm->orderDirty) ) *pOutIdx = hintIdx;
      }
      return rc;
    }
  }
  return prollyMutMapInsertGetEntry(mm, pKey, nKey, intKey, pVal, nVal, ppEntry);
}

int prollyMutMapInsertZeroTail(ProllyMutMap *mm, i64 intKey, const u8 *pVal, int nValPrefix, i64 nZeroTail){
  assert( mm->isIntKey );
  if( nZeroTail<=0 ) return prollyMutMapInsert(mm, 0, 0, intKey, pVal, nValPrefix);
  if( nZeroTail > (i64)0x7fffffff ) return SQLITE_TOOBIG;
  return mutMapInsertCore(mm, 0, 0, intKey, pVal, nValPrefix, nZeroTail, 0, 0);
}
int prollyMutMapReplaceEntry(ProllyMutMap *mm, ProllyMutMapEntry *e, const u8 *pVal, int nVal){
  int phys;
  if( !mm || !e ) return SQLITE_MISUSE;
  phys = (int)(e - mm->aEntries);
  if( phys<0 || phys>=mm->nEntries ) return SQLITE_CORRUPT_BKPT;
  return replaceExistingEntry(mm, phys, pVal, nVal, 0);
}
int prollyMutMapDelete(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey){
  ProllyMutMapEntry *e;
  return prollyMutMapDeleteGetEntry(mm, pKey, nKey, intKey, &e);
}
int prollyMutMapDeleteGetEntry(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, ProllyMutMapEntry **ppEntry){
  int idx = 0, blk = -1, blkPos = 0, phys = -1, bHasHash = 0, hashSlot = -1, rc;
  u32 keyHash = 0;
  u64 keyPrefix;
  *ppEntry = 0;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  rc = mutMapFindForWrite(mm, pKey, nKey, keyPrefix, 0, &idx, &blk, &blkPos, &phys, &keyHash, &bHasHash, &hashSlot);
  if( rc!=SQLITE_OK ) return rc;
  if( phys >= 0 ){ rc = deleteExistingEntry(mm, phys); if( rc==SQLITE_OK ) *ppEntry = &mm->aEntries[phys]; return rc; }
  rc = appendEntry(mm, pKey, nKey, keyPrefix, keyHash, bHasHash, hashSlot, 0, 0, idx, blk, blkPos, PROLLY_EDIT_DELETE, 0);
  if( rc==SQLITE_OK ) *ppEntry = &mm->aEntries[mm->nEntries-1];
  return rc;
}
int prollyMutMapDeleteAbsentEntryHint(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, u32 keyHash, int hashSlot, u32 hashGen, ProllyMutMapEntry **ppEntry){
  return mutMapAppendAbsentHint(mm, pKey, nKey, intKey, 0, 0, PROLLY_EDIT_DELETE, keyHash, hashSlot, hashGen, ppEntry);
}
int prollyMutMapAppendAbsentUnhashed(
  ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, const u8 *pVal, int nVal, u8 op, ProllyMutMapEntry **ppEntry
){
  ProllyMutMapEntry *e; u64 keyPrefix; int phys, rc;
  if( ppEntry ) *ppEntry = 0;
  if( mm->keepSorted || !mm->orderDirty || mm->nHashAlloc>0 || mm->nPrefixHashField>0 ){
    return mutMapAppendAbsentHint(mm, pKey, nKey, intKey, pVal, nVal, op, 0, -1, 0, ppEntry);
  }
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( (rc = ensureCapacity(mm))!=SQLITE_OK ) return rc;
  phys = mm->nEntries; e = &mm->aEntries[phys];
  if( (rc = initAppendedEntry(mm, e, pKey, nKey, keyPrefix, pVal, nVal, op, 0))!=SQLITE_OK ) return rc;
  mm->nBytes += (i64)e->nKey + (i64)e->nVal + (i64)sizeof(*e);
  updateAppendSorted(mm, phys);
  mm->iLastOrderIdx = phys + 1; mm->orderIdentity = 0; mm->nEntries++;
  if( op==PROLLY_EDIT_INSERT ) mm->nInserts++; else mutMapTrackDelete(mm, phys);
  mm->seekMissKind = 0; mm->probeMissKind = 0; mm->generation++;
  if( ppEntry ) *ppEntry = e;
  return SQLITE_OK;
}
int prollyMutMapReserve(ProllyMutMap *mm, int nTarget, int bReserveHash){
  i64 nNew;
  if( !mm || mm->keepSorted || (!mm->orderDirty && !mm->orderIdentity) ) return SQLITE_OK;
  nNew = nTarget > 262144 ? 262144 : nTarget;
  if( nNew > (i64)0x7fffffff / (i64)sizeof(ProllyMutMapEntry) || nNew > MUTMAP_MAX_HASH_ENTRIES ) return SQLITE_OK;
  if( nNew > mm->nAlloc ){
    ProllyMutMapEntry *aNew;
    if( mm->aKeyHash ){ u32 *aKh = sqlite3_realloc64(mm->aKeyHash, (u64)nNew * sizeof(u32)); if( !aKh ) return SQLITE_OK; mm->aKeyHash = aKh; }
    aNew = mm->aEntries==mm->aInlineEntries
         ? sqlite3_malloc64((u64)nNew * sizeof(ProllyMutMapEntry))
         : sqlite3_realloc64(mm->aEntries, (u64)nNew * sizeof(ProllyMutMapEntry));
    if( !aNew ) return SQLITE_OK;
    if( mm->aEntries==mm->aInlineEntries && mm->nEntries>0 ) memcpy(aNew, mm->aInlineEntries, (size_t)mm->nEntries * sizeof(ProllyMutMapEntry));
    mm->aEntries = aNew; mm->nAlloc = (int)nNew;
  }
  if( (bReserveHash || mm->nHashAlloc > 0) && mm->nAlloc > 0 ){
    i64 minHash = (i64)(nNew > mm->nAlloc ? nNew : mm->nAlloc) * 2, nHash = MUTMAP_MIN_HASH;
    while( nHash < minHash && nHash < 524288 ) nHash *= 2;
    if( nHash > (i64)mm->nHashAlloc ){
      u32 *aKh = mm->aKeyHash, *aNewHash; int bOwnedKh = 0;
      if( !aKh ){ if( !(aKh = sqlite3_malloc64((u64)mm->nAlloc * sizeof(u32))) ) return SQLITE_OK; bOwnedKh = 1; }
      aNewHash = sqlite3_malloc64((u64)nHash * sizeof(u32));
      if( !aNewHash ){ if( bOwnedKh ) sqlite3_free(aKh); return SQLITE_OK; }
      populateHashTable(mm, aNewHash, aKh, (int)nHash, mm->nHashAlloc == 0);
      sqlite3_free(mm->aHash); mm->aHash = aNewHash; mm->aKeyHash = aKh; mm->nHashAlloc = (int)nHash; mm->hashGen++;
    }
  }
  return SQLITE_OK;
}
int prollyMutMapDeleteEntry(ProllyMutMap *mm, ProllyMutMapEntry *e){
  int phys;
  if( !mm || !e ) return SQLITE_MISUSE;
  phys = (int)(e - mm->aEntries);
  return (phys<0 || phys>=mm->nEntries) ? SQLITE_CORRUPT_BKPT : deleteExistingEntry(mm, phys);
}
void prollyMutMapNoteInTree(ProllyMutMap *mm, ProllyMutMapEntry *e, const ProllyHash *pRoot){
  if( !mm->bInTreeRoot || prollyHashCompare(&mm->inTreeRoot, pRoot)!=0 ){
    int i;
    for(i=0; i<mm->nEntries; i++) mm->aEntries[i].bInTree = 0;
    memcpy(&mm->inTreeRoot, pRoot, sizeof(ProllyHash)); mm->bInTreeRoot = 1;
  }
  if( e->op==PROLLY_EDIT_DELETE ) e->bInTree = 1;
}
int prollyMutMapInTreeRootIs(const ProllyMutMap *mm, const ProllyHash *pRoot){ return mm->bInTreeRoot && prollyHashCompare(&mm->inTreeRoot, pRoot)==0; }
void prollyMutMapPushSavepoint(ProllyMutMap *mm, int level){ if( mm ) mm->currentSavepointLevel = level; }
int prollyMutMapRollbackToSavepoint(ProllyMutMap *mm, int level){
  int i;
  if( !mm ) return SQLITE_OK;
  mm->syncTableRoot = 0; mm->seekMissKind = 0; mm->probeMissKind = 0;
  mm->nNonMonoWrites = 0; mm->nPrefixMiss = 0; mm->prefixHashGen++;
  if( mm->nPrefixHashField>0 || mm->bPrefixHashDisabled ){
    mm->nPrefixHashField = 0; mm->nPrefixHashCount = 0; mm->bPrefixHashDisabled = 0;
    if( mm->nPrefixHashAlloc > MUTMAP_RETAIN_HASH_MAX ){
      sqlite3_free(mm->aPrefixHash); mm->aPrefixHash = 0; mm->nPrefixHashAlloc = 0;
    }
  }
  if( mm->nEntries==0 && mm->nUndo==0 ){ mm->currentSavepointLevel = level - 1; return SQLITE_OK; }
  mm->clearEpoch++;
  while( mm->nUndo > 0 && mm->aUndo[mm->nUndo - 1].level >= level ){
    ProllyMutMapUndoRec *rec = &mm->aUndo[mm->nUndo - 1]; int idx = rec->entryIdx;
    if( idx >= 0 && idx < mm->nEntries ){
      ProllyMutMapEntry *e = &mm->aEntries[idx];
      if( e->op==PROLLY_EDIT_INSERT && rec->prevOp!=PROLLY_EDIT_INSERT ) mm->nInserts--;
      else if( e->op!=PROLLY_EDIT_INSERT && rec->prevOp==PROLLY_EDIT_INSERT ) mm->nInserts++;
      e->op = rec->prevOp; if( e->op==PROLLY_EDIT_DELETE ) mm->bHasDelete = 1;
      e->bornAt = encodeLevel(mm, rec->prevBornAt); mutMapSubBytes(mm, e->nVal);
      if( e->bValHeap ) sqlite3_free(e->pVal);
      if( rec->prevVal && rec->nPrevVal>0 ){
        e->pVal = rec->prevVal; e->nVal = rec->nPrevVal; e->nValAlloc = rec->nPrevVal;
        e->bValHeap = 1; mm->bHasValHeap = 1; rec->prevVal = 0;
      }else{ e->pVal = 0; e->nVal = 0; e->nValAlloc = 0; e->bValHeap = 0; }
      e->nZeroTail = (int)rec->nPrevZeroTail;
    }else if( rec->prevVal ){ mutMapSubBytes(mm, rec->nPrevVal); }
    sqlite3_free(rec->prevVal); rec->prevVal = 0; mm->nUndo--;
  }
  if( mm->nEntries==0 || decodeLevel(mm, mm->aEntries[mm->nEntries-1].bornAt)<level ){
    mm->generation++; mm->currentSavepointLevel = level - 1; return SQLITE_OK;
  }
  {
    int oldN = mm->nEntries, newN = 0, *aMap = 0, bUsePos = mm->keepSorted, j;
    if( !bUsePos && mm->nUndo > 0 ){
      int bSeenRemoved = 0;
      for(i=0; i<oldN; i++){
        if( decodeLevel(mm, mm->aEntries[i].bornAt) >= level ) bSeenRemoved = 1;
        else if( bSeenRemoved ){ bUsePos = 1; break; }
      }
    }
    if( bUsePos && oldN > 0 && !(aMap = sqlite3_malloc64((u64)oldN * sizeof(int))) ) return SQLITE_NOMEM;
    for(i=0; i<oldN; i++){
      if( decodeLevel(mm, mm->aEntries[i].bornAt) >= level ){
        if( mm->aEntries[i].op==PROLLY_EDIT_INSERT ) mm->nInserts--;
        if( mm->aEntries[i].bNeedVerify ) mm->nNeedVerify--;
        mutMapSubBytes(mm, (i64)mm->aEntries[i].nKey + (i64)mm->aEntries[i].nVal + (i64)sizeof(ProllyMutMapEntry));
        freeEntryData(&mm->aEntries[i]); if( aMap ) aMap[i] = -1;
      }else{
        if( newN != i ){ mm->aEntries[newN] = mm->aEntries[i]; if( mm->aKeyHash ) mm->aKeyHash[newN] = mm->aKeyHash[i]; }
        if( aMap ) aMap[i] = newN;
        newN++;
      }
    }
    if( aMap ){
      for(j=0; j<mm->nUndo; j++){ int idx = mm->aUndo[j].entryIdx; mm->aUndo[j].entryIdx = idx>=0 && idx<oldN ? aMap[idx] : -1; }
    }else{
      for(j=0; j<mm->nUndo; j++) if( mm->aUndo[j].entryIdx >= newN ) mm->aUndo[j].entryIdx = -1;
    }
    if( mm->keepSorted ){
      int b, outBlk = 0, curStart = 0;
      for(b = 0; b < mm->nOrderBlocks; b++){
        int *aP = mm->aOrder[b].aPhys, cnt = mm->aOrder[b].nCount, outK = 0, k;
        for(k = 0; k < cnt; k++){ int m = aMap[aP[k]]; if( m >= 0 ) aP[outK++] = m; }
        if( outK > 0 ){
          mm->aOrder[outBlk].aPhys = aP; mm->aOrder[outBlk].nCount = outK;
          mm->aOrder[outBlk].firstPrefix = mm->aEntries[aP[0]].keyPrefix; curStart += outK; outBlk++;
        }else{ sqlite3_free(aP); }
      }
      mm->nOrderBlocks = outBlk; mm->nEntries = curStart; mm->iLastOrderIdx = curStart;
      prollyMutMapOrderBitRebuild(mm);
    }else{
      orderBlocksFreeAll(mm, 0);
      mm->nEntries = newN; mm->orderIdentity = 0; mm->orderDirty = 1; mm->appendSorted = 0; mm->iLastOrderIdx = newN;
    }
    sqlite3_free(aMap);
  }
  mm->nRecentDel = 0; mm->bRecentDelOverflow = mm->nNeedVerify > 0 ? 1 : 0; mm->iFirstDel = mm->nNeedVerify > 0 ? 0 : -1;
  assert( mm->nInserts >= 0 && mm->nInserts <= mm->nEntries );
  if( !mm->keepSorted && mm->nHashAlloc>0 ){ int rc = rebuildHash(mm); if( rc!=SQLITE_OK ) return rc; }
  mm->generation++; mm->currentSavepointLevel = level - 1;
  return SQLITE_OK;
}

static void mutMapFreeUndo(ProllyMutMap *mm){
  int i;
  for(i=0; i<mm->nUndo; i++){
    if( mm->aUndo[i].prevVal ){ mutMapSubBytes(mm, mm->aUndo[i].nPrevVal); sqlite3_free(mm->aUndo[i].prevVal); mm->aUndo[i].prevVal = 0; }
  }
  mm->nUndo = 0;
}
void prollyMutMapReleaseSavepoint(ProllyMutMap *mm, int level){
  int i, target = level - 1;
  if( !mm ) return;
  if( level==1 && target==0 && mm->currentSavepointLevel<=1 ){
    mutMapFreeUndo(mm); mm->levelBase++; mm->currentSavepointLevel = 0; return;
  }
  if( target == 0 ) mutMapFreeUndo(mm);
  else for(i=0; i<mm->nUndo; i++) if( mm->aUndo[i].level >= level ) mm->aUndo[i].level = target;
  for(i=0; i<mm->nEntries; i++){
    if( decodeLevel(mm, mm->aEntries[i].bornAt) >= level ){
      mm->aEntries[i].bornAt = encodeLevel(mm, target);
    }
  }
  mm->currentSavepointLevel = target;
}

static SQLITE_NOINLINE int mutMapFindSlow(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix,
  ProllyMutMapEntry **ppEntry, u32 *pKeyHash, int *pHashSlot, u32 *pHashGen
){
  if( mm->keepSorted ){
    int found = 0, phys = -1;
    bsearch_key_loc(mm, pKey, nKey, keyPrefix, &found, 0, 0, &phys);
    *ppEntry = found ? &mm->aEntries[phys] : 0;
    return SQLITE_OK;
  }
  {
    int phys = -1, bHasHash = 0, slot = -1; u32 h = 0;
    int rc = findPhysLazy(mm, pKey, nKey, keyPrefix, &phys,
                          pHashSlot ? &h : 0, pHashSlot ? &bHasHash : 0, pHashSlot ? &slot : 0);
    if( rc!=SQLITE_OK ) return rc;
    *ppEntry = phys >= 0 ? &mm->aEntries[phys] : 0;
    if( phys < 0 && pHashSlot && bHasHash && slot >= 0 ){
      *pKeyHash = h; *pHashSlot = slot; *pHashGen = mm->hashGen;
    }
    return SQLITE_OK;
  }
}

static SQLITE_INLINE int mutMapFindInline(
  ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry, u32 *pKeyHash, int *pHashSlot, u32 *pHashGen,
  int bCountStat
){
  u64 keyPrefix;
  if( bCountStat ) prollyStatAdd(mm->pStats, nPendingLookup, 1);
  *ppEntry = 0;
  if( pHashSlot ){ *pKeyHash = 0; *pHashSlot = -1; *pHashGen = 0; }
  if( mm->nEntries==0 ) return SQLITE_OK;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( !mm->keepSorted ){
    if( mm->nHashAlloc>0 ){
      u32 h = 0; int slot = -1;
      int phys = hashProbePhys(mm, pKey, nKey, keyPrefix, pHashSlot ? &h : 0, pHashSlot ? &slot : 0);
      if( phys >= 0 ){ *ppEntry = &mm->aEntries[phys]; return SQLITE_OK; }
      if( pHashSlot ){ *pKeyHash = h; *pHashSlot = slot; *pHashGen = mm->hashGen; }
      return SQLITE_OK;
    }
    if( mm->nEntries <= MUTMAP_HASH_MIN_ENTRIES ){
      int phys = findPhysLinear(mm, pKey, nKey, keyPrefix);
      *ppEntry = phys >= 0 ? &mm->aEntries[phys] : 0; return SQLITE_OK;
    }
    if( mm->appendSorted && compareEntryToKey(mm, &mm->aEntries[mm->nEntries-1], pKey, nKey, keyPrefix)<0 ) return SQLITE_OK;
  }
  return mutMapFindSlow(mm, pKey, nKey, keyPrefix, ppEntry, pKeyHash, pHashSlot, pHashGen);
}

int prollyMutMapFindRc(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, ProllyMutMapEntry **ppEntry){
  return mutMapFindInline(mm, pKey, nKey, intKey, ppEntry, 0, 0, 0, 1);
}
int prollyMutMapFindHintRc(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, ProllyMutMapEntry **ppEntry, u32 *pKeyHash, int *pHashSlot, u32 *pHashGen){
  return mutMapFindInline(mm, pKey, nKey, intKey, ppEntry, pKeyHash, pHashSlot, pHashGen, 1);
}
static SQLITE_INLINE int mutMapFindScanCore(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, ProllyMutMapEntry **ppEntry, int bCountStat){
  int rc = mutMapFindInline(mm, pKey, nKey, intKey, ppEntry, 0, 0, 0, bCountStat);
  if( rc==SQLITE_OK && *ppEntry && (*ppEntry)->op==PROLLY_EDIT_DELETE ) mm->nScanSkip++;
  return rc;
}
int prollyMutMapFindScanRc(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, ProllyMutMapEntry **ppEntry){
  return mutMapFindScanCore(mm, pKey, nKey, intKey, ppEntry, 1);
}
int prollyMutMapFindDeleteOnlyRc(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, ProllyMutMapEntry **ppEntry){
  return mutMapFindScanCore(mm, pKey, nKey, intKey, ppEntry, 0);
}

static SQLITE_INLINE int entryMatchesPrefix(
  const ProllyMutMapEntry *e, const u8 *pPrefix, int nPrefix, u64 pref64
){
  if( e->op!=PROLLY_EDIT_INSERT || e->nKey<nPrefix ) return 0;
  if( nPrefix>=8 && e->keyPrefix!=pref64 ) return 0;
  if( nPrefix==9 ){
    return e->pKey[8]==pPrefix[8] && (e->nKey==9 || sortKeyByteStartsField(e->pKey[9]));
  }
  return memcmp(e->pKey, pPrefix, (size_t)nPrefix)==0
      && (e->nKey==nPrefix || sortKeyByteStartsField(e->pKey[nPrefix]));
}

int prollyMutMapFindPrefixRc(
  ProllyMutMap *mm, const u8 *pPrefix, int nPrefix, int nPrefixField,
  ProllyMutMapEntry **ppEntry, int *pHandled
){
  ProllyMutMapEntry *pBest = 0; u64 pref64;
  *ppEntry = 0; *pHandled = 0;
  if( !mm || mm->isIntKey || mm->keepSorted || nPrefix<=0 || nPrefixField<=0 || nPrefixField>255 ) return SQLITE_OK;
  if( mm->nInserts==0 ){ *pHandled = 1; return SQLITE_OK; }
  pref64 = keyPrefix64(pPrefix, nPrefix);
  if( mm->nPrefixHashField==0 ){
    if( mm->nEntries < MUTMAP_HASH_MIN_ENTRIES ){
      int i;
      for(i=0; i<mm->nEntries; i++){
        ProllyMutMapEntry *e = &mm->aEntries[i];
        if( entryMatchesPrefix(e, pPrefix, nPrefix, pref64)
         && (!pBest || prollyKeyCmp(e->pKey, e->nKey, pBest->pKey, pBest->nKey)<0) ) pBest = e;
      }
      *ppEntry = pBest; *pHandled = 1; return SQLITE_OK;
    }
    if( mm->appendSorted ){
      const ProllyMutMapEntry *pLast = &mm->aEntries[mm->nEntries - 1];
      if( pLast->keyPrefix < pref64
       || (pLast->keyPrefix==pref64 && prollyKeyCmp(pLast->pKey, pLast->nKey, pPrefix, nPrefix)<0) ){
        *pHandled = 1; return SQLITE_OK;
      }
    }
    if( mm->bPrefixHashDisabled ) return SQLITE_OK;
    rebuildPrefixHash(mm, nPrefixField);
    if( mm->bPrefixHashDisabled || mm->nPrefixHashField!=(u8)nPrefixField ) return SQLITE_OK;
  }else if( (int)mm->nPrefixHashField!=nPrefixField ){
    return SQLITE_OK;
  }
  {
    u32 h = hashKey(pPrefix, nPrefix, pref64), wantTag = h & MUTMAP_HASH_TAG_MASK, entry;
    int mask = mm->nPrefixHashAlloc - 1, slot = (int)(h & (u32)mask), nSameTag = 0;
    const u32 *aH = mm->aPrefixHash;
    ProllyMutMapEntry *aEntries = mm->aEntries;
    while( (entry = aH[slot]) != 0 ){
      if( (entry & MUTMAP_HASH_TAG_MASK) == wantTag ){
        ProllyMutMapEntry *e = &aEntries[(entry & MUTMAP_HASH_PHYS_MASK) - 1];
        nSameTag++;
        if( entryMatchesPrefix(e, pPrefix, nPrefix, pref64)
         && (!pBest || prollyKeyCmp(e->pKey, e->nKey, pBest->pKey, pBest->nKey)<0) ) pBest = e;
      }
      slot = (slot + 1) & mask;
    }
    if( !pBest && nSameTag<MUTMAP_PREFIX_MAX_COLLISIONS && nPrefix<=(int)sizeof(mm->aPrefixMiss) ){
      mm->prefixMissGen = mm->generation; mm->prefixMissHashGen = mm->prefixHashGen;
      mm->prefixMissHash = h; mm->prefixMissSlot = slot;
      mm->nPrefixMiss = (u8)nPrefix; memcpy(mm->aPrefixMiss, pPrefix, (size_t)nPrefix);
    }
  }
  *ppEntry = pBest; *pHandled = 1;
  return SQLITE_OK;
}
int prollyMutMapEntryAt(ProllyMutMap *mm, int idx, ProllyMutMapEntry **ppEntry){
  int rc;
  assert( mm!=0 && idx>=0 && idx<mm->nEntries );
  if( (rc = ensureOrder(mm))!=SQLITE_OK ) return rc;
  *ppEntry = entryAtOrder(mm, idx); return SQLITE_OK;
}
int prollyMutMapResolveSortedPos(ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey, int *pIdx, int *pFound){
  u64 keyPrefix; int rc;
  *pIdx = 0; *pFound = 0;
  if( mm->nEntries==0 ) return SQLITE_OK;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( (rc = ensureOrder(mm))!=SQLITE_OK ) return rc;
  *pIdx = bsearch_key(mm, pKey, nKey, keyPrefix, pFound); return SQLITE_OK;
}
int prollyMutMapOrderIndexFromEntry(ProllyMutMap *mm, ProllyMutMapEntry *pEntry){
  int phys;
  assert( mm!=0 && pEntry!=0 && mm->aEntries!=0 );
  phys = (int)(pEntry - mm->aEntries); assert( phys>=0 && phys<mm->nEntries );
  if( mm->orderIdentity ) return phys;
  if( mm->keepSorted || !mm->orderDirty ){
    int found = 0, idx = bsearch_key(mm, pEntry->pKey, pEntry->nKey, pEntry->keyPrefix, &found);
    return found ? idx : mm->nEntries;
  }
  return mm->appendSorted ? phys : rankEntryWithoutOrder(mm, phys);
}
i64 prollyMutMapBytes(ProllyMutMap *mm){ return mm ? mm->nBytes : 0; }
int prollyMutMapCount(ProllyMutMap *mm){ return mm->nEntries; }
int prollyMutMapIsEmpty(ProllyMutMap *mm){ return mm->nEntries == 0; }
int prollyMutMapIterFirst(ProllyMutMapIter *it, ProllyMutMap *mm){
  int rc = ensureOrder(mm);
  it->pMap = mm; it->idx = rc==SQLITE_OK ? 0 : mm->nEntries;
  it->iBlk = 0; it->iOff = 0; it->iBlkStart = 0; it->iterGen = mm->generation;
  return rc;
}
void prollyMutMapIterNext(ProllyMutMapIter *it){
  if( it->idx < it->pMap->nEntries ){
    it->idx++; it->iOff++;
    if( !it->pMap->orderIdentity && it->iBlk >= 0 && it->iBlk < it->pMap->nOrderBlocks
     && it->iOff >= it->pMap->aOrder[it->iBlk].nCount ){
      it->iBlkStart += it->pMap->aOrder[it->iBlk].nCount;
      it->iBlk++; it->iOff = 0;
    }
  }
}
int prollyMutMapIterValid(ProllyMutMapIter *it){ return it->idx >= 0 && it->idx < it->pMap->nEntries; }
ProllyMutMapEntry *prollyMutMapIterEntry(ProllyMutMapIter *it){
  ProllyMutMap *mm = it->pMap;
  assert( it!=0 && mm!=0 && prollyMutMapIterValid(it) );
  if( mm->orderIdentity ) return &mm->aEntries[it->idx];
  if( it->iterGen == mm->generation && it->iBlk >= 0 && it->iBlk < mm->nOrderBlocks ){
    const ProllyMutMapOrderBlock *pB = &mm->aOrder[it->iBlk];
    if( it->iOff >= 0 && it->iOff < pB->nCount && it->iBlkStart + it->iOff == it->idx ){
      return &mm->aEntries[pB->aPhys[it->iOff]];
    }
  }
  return entryAtOrder(mm, it->idx);
}
int prollyMutMapIterSeek(ProllyMutMapIter *it, ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey){
  int found = 0, rc = ensureOrder(mm); u64 keyPrefix;
  it->pMap = mm; it->iterGen = mm->generation;
  if( rc!=SQLITE_OK ){ it->idx = mm->nEntries; it->iBlk = -1; it->iOff = 0; it->iBlkStart = 0; return rc; }
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  it->idx = bsearch_key_pos(mm, pKey, nKey, keyPrefix, &found, &it->iBlk, &it->iOff, &it->iBlkStart);
  return SQLITE_OK;
}
int prollyMutMapIterLast(ProllyMutMapIter *it, ProllyMutMap *mm){
  int rc = ensureOrder(mm);
  it->pMap = mm; it->iterGen = mm->generation;
  if( rc==SQLITE_OK && mm->nEntries>0 ){
    it->idx = mm->nEntries - 1;
    if( !mm->orderIdentity && mm->nOrderBlocks>0 ){
      int nCnt = mm->aOrder[mm->nOrderBlocks - 1].nCount;
      it->iBlk = mm->nOrderBlocks - 1; it->iOff = nCnt - 1;
      it->iBlkStart = mm->nEntries - nCnt;
    }else{ it->iBlk = 0; it->iOff = 0; it->iBlkStart = 0; }
  }else{ it->idx = mm->nEntries; it->iBlk = -1; it->iOff = 0; it->iBlkStart = 0; }
  return rc;
}
void prollyMutMapClear(ProllyMutMap *mm){
  int i;
  if( mm->bHasValHeap ){
    for(i=0; i<mm->nEntries; i++) if( mm->aEntries[i].bValHeap ) sqlite3_free(mm->aEntries[i].pVal);
    mm->bHasValHeap = 0;
  }
  orderBlocksFreeAll(mm, mm->nOrderBlockAlloc > 16);
  mm->nEntries = 0; mm->nInserts = 0; mm->nNeedVerify = 0;
  mm->nRecentDel = 0; mm->bRecentDelOverflow = 0; mm->iFirstDel = -1;
  mm->bHasDelete = 0; mm->iLastOrderIdx = 0; mm->orderIdentity = 0;
  mm->orderDirty = mm->keepSorted ? 0 : 1; mm->preferSorted = 0; mm->appendSorted = 1; mm->nNonMonoWrites = 0;
  mm->nPrefixHashField = 0; mm->nPrefixHashCount = 0; mm->bPrefixHashDisabled = 0;
  mm->nPrefixMiss = 0; mm->prefixHashGen++; mm->generation++; mm->hashGen++; mm->clearEpoch++;
  mm->syncTableRoot = 0; mm->syncTableEpoch = 0; mm->syncTabClearEpoch = 0;
  mm->lastSyncDelToken = 0; mm->lastSyncInsToken = 0; mm->seekMissKind = 0; mm->probeMissKind = 0;
  if( mm->aHash && mm->nHashAlloc>0 ){
    if( mm->nHashAlloc > MUTMAP_RETAIN_HASH_MAX ){
      sqlite3_free(mm->aHash); mm->aHash = 0; mm->nHashAlloc = 0; sqlite3_free(mm->aKeyHash); mm->aKeyHash = 0;
    }else{ memset(mm->aHash, 0, (size_t)mm->nHashAlloc * sizeof(u32)); }
  }
  if( mm->aPrefixHash && mm->nPrefixHashAlloc > MUTMAP_RETAIN_HASH_MAX ){
    sqlite3_free(mm->aPrefixHash); mm->aPrefixHash = 0; mm->nPrefixHashAlloc = 0;
  }
  for(i=0; i<mm->nUndo; i++) sqlite3_free(mm->aUndo[i].prevVal);
  mm->nUndo = 0; mm->levelBase = 0; mm->nBytes = 0; mm->nScanSkip = 0; mm->nInlineArenaUsed = 0;
  arenaFree(mm);
}
void prollyMutMapFree(ProllyMutMap *mm){
  prollyMutMapClear(mm);
  if( mm->aEntries != mm->aInlineEntries ) sqlite3_free(mm->aEntries);
  mm->aEntries = 0; orderBlocksFreeAll(mm, 1);
  sqlite3_free(mm->aHash); mm->aHash = 0; sqlite3_free(mm->aKeyHash); mm->aKeyHash = 0; mm->nHashAlloc = 0;
  sqlite3_free(mm->aPrefixHash); mm->aPrefixHash = 0; mm->nPrefixHashAlloc = 0;
  sqlite3_free(mm->aSortScratch); mm->aSortScratch = 0; mm->nSortScratchBytes = 0;
  mm->nAlloc = 0; sqlite3_free(mm->aUndo); mm->aUndo = 0; mm->nUndoAlloc = 0; mm->currentSavepointLevel = 0;
}

#endif
