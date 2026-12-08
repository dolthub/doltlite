
#ifdef DOLTLITE_PROLLY

#include "prolly_mutmap.h"
#include "prolly_node.h"
#include <string.h>
#include <stdlib.h>

#define MUTMAP_INIT_CAP 16
#define MUTMAP_MIN_HASH 32
#define MUTMAP_POS_UPDATE_LIMIT 64
#define MUTMAP_RADIX_SORT_MIN 128
#define MUTMAP_RADIX_PREFIX_LIMIT 32
#define MUTMAP_SORTED_WRITE_WINDOW 64
#define MUTMAP_ARENA_MIN 4096
#define MUTMAP_ARENA_MAX 262144

struct ProllyMutMapBlock {
  ProllyMutMapBlock *pNext;
  int nUsed;
  int nSize;
};

static SQLITE_NOINLINE u8 *arenaAllocSlow(ProllyMutMap *mm, int n){
  ProllyMutMapBlock *b = mm->pArena;
  int nSize;
  if( n > MUTMAP_ARENA_MAX/4 ){
    ProllyMutMapBlock *pBig = sqlite3_malloc64(sizeof(*pBig) + (u64)n);
    if( !pBig ) return 0;
    pBig->nSize = pBig->nUsed = n;
    pBig->pNext = mm->pBigArena;
    mm->pBigArena = pBig;
    return (u8*)&pBig[1];
  }
  if( !b ){
    nSize = MUTMAP_ARENA_MIN;
  }else if( b->nSize >= MUTMAP_ARENA_MAX/2 ){
    nSize = MUTMAP_ARENA_MAX;
  }else{
    nSize = b->nSize * 2;
  }
  while( n > nSize/4 && nSize < MUTMAP_ARENA_MAX ){
    nSize = nSize >= MUTMAP_ARENA_MAX/2 ? MUTMAP_ARENA_MAX : nSize * 2;
  }
  b = sqlite3_malloc64(sizeof(*b) + (u64)nSize);
  if( !b ) return 0;
  b->pNext = mm->pArena;
  b->nSize = nSize;
  b->nUsed = n;
  mm->pArena = b;
  return (u8*)&b[1];
}

static SQLITE_INLINE u8 *arenaAlloc(ProllyMutMap *mm, int n){
  ProllyMutMapBlock *b = mm->pArena;
  if( b && b->nSize - b->nUsed >= n ){
    u8 *p = (u8*)&b[1] + b->nUsed;
    b->nUsed += n;
    return p;
  }
  return arenaAllocSlow(mm, n);
}

static void arenaFreeList(ProllyMutMapBlock *b){
  while( b ){
    ProllyMutMapBlock *pNext = b->pNext;
    sqlite3_free(b);
    b = pNext;
  }
}

static void arenaFree(ProllyMutMap *mm){
  arenaFreeList(mm->pArena);
  mm->pArena = 0;
  arenaFreeList(mm->pBigArena);
  mm->pBigArena = 0;
}

i64 prollyMutMapEntryIntKey(const ProllyMutMapEntry *e){
  if( e->nKey != 8 || e->pKey == 0 ) return 0;
  return prollyDecodeIntKey(e->pKey);
}

static SQLITE_INLINE u64 keyPrefix64(const u8 *pKey, int nKey){
  u64 r;
  if( nKey >= 8 ){
    return PROLLY_GET_BE64(pKey);
  }
  r = 0;
  switch( nKey ){
    case 7: r |= (u64)pKey[6] << 8;
    case 6: r |= (u64)pKey[5] << 16;
    case 5: r |= (u64)pKey[4] << 24;
    case 4: r |= (u64)pKey[3] << 32;
    case 3: r |= (u64)pKey[2] << 40;
    case 2: r |= (u64)pKey[1] << 48;
    case 1: r |= (u64)pKey[0] << 56;
    default: break;
  }
  return r;
}

static SQLITE_INLINE u64 prepKeyPrefix(
  ProllyMutMap *mm,
  const u8 **ppKey, int *pnKey,
  i64 intKey
){
  if( mm->isIntKey ){
    if( *ppKey != 0 && *pnKey > 0 ){
      /* Encoded key plus the integer it encodes must agree; the encoded key is used. */
      assert( intKey == 0
           || (*pnKey==8 && prollyDecodeIntKey(*ppKey)==intKey) );
      return keyPrefix64(*ppKey, *pnKey);
    }
    *ppKey = 0;
    *pnKey = 8;
    return ((u64)intKey) ^ ((u64)1 << 63);
  }
  return keyPrefix64(*ppKey, *pnKey);
}

static SQLITE_INLINE ProllyMutMapEntry *entryAtOrder(ProllyMutMap *mm, int idx){
  assert( mm!=0 );
  assert( mm->aEntries!=0 && (mm->orderIdentity || mm->aOrder!=0) );
  assert( idx>=0 && idx<mm->nEntries );
  assert( prollyMutMapOrderPhys(mm, idx)>=0
       && prollyMutMapOrderPhys(mm, idx)<mm->nEntries );
  return &mm->aEntries[prollyMutMapOrderPhys(mm, idx)];
}

static SQLITE_INLINE int compareEntryToKey(
  ProllyMutMap *mm,
  const ProllyMutMapEntry *e,
  const u8 *pKey, int nKey,
  u64 keyPrefix
){
  if( e->keyPrefix != keyPrefix ){
    return e->keyPrefix < keyPrefix ? -1 : 1;
  }
  if( mm->isIntKey ) return 0;
  if( e->nKey >= 8 && nKey >= 8 ){
    return prollyKeyCmp(e->pKey + 8, e->nKey - 8, pKey + 8, nKey - 8);
  }
  return prollyKeyCmp(e->pKey, e->nKey, pKey, nKey);
}

static SQLITE_INLINE u64 hashMixStep(u64 acc, u64 v){
  acc ^= v;
  acc *= 0xbf58476d1ce4e5b9ULL;
  return acc ^ (acc >> 31);
}

/* Hash-table filter only: every consumer re-checks with a full key compare,
** so a large key hashes a head+tail window instead of all of it. Bulk index
** builds carry multi-KB keys and the full scan dominated their insert cost. */
static SQLITE_INLINE u32 hashKey(const u8 *pKey, int nKey, u64 keyPrefix){
  u64 h;
  if( nKey <= 0 ) return 0;
  h = keyPrefix ^ ((u64)(u32)nKey * 0x9e3779b97f4a7c15ULL);
  if( nKey > 8 ){
    int i;
    int nHead = nKey <= 128 ? nKey : 64;
    for(i = 8; i + 8 <= nHead; i += 8){
      h = hashMixStep(h, PROLLY_GET_U64(pKey + i));
    }
    if( nKey <= 128 ){
      if( i < nKey ){
        h = hashMixStep(h, PROLLY_GET_U64(pKey + nKey - 8));
      }
    }else{
      const u8 *pTail = pKey + nKey - 64;
      for(i = 0; i < 64; i += 8){
        h = hashMixStep(h, PROLLY_GET_U64(pTail + i));
      }
    }
  }
  h ^= h >> 30;
  h *= 0xbf58476d1ce4e5b9ULL;
  h ^= h >> 27;
  h *= 0x94d049bb133111ebULL;
  return (u32)(h ^ (h >> 31));
}

typedef struct OrderPair {
  u64 prefix;
  int phys;
  int pad;
} OrderPair;

static int orderPairCmp(ProllyMutMap *mm, const OrderPair *a, const OrderPair *b){
  ProllyMutMapEntry *ea, *eb;
  if( a->prefix != b->prefix ) return a->prefix < b->prefix ? -1 : 1;
  if( mm->isIntKey ) return 0;
  ea = &mm->aEntries[a->phys];
  eb = &mm->aEntries[b->phys];
  return prollyKeyCmp(ea->pKey, ea->nKey, eb->pKey, eb->nKey);
}

static void mutmapInsertionSort(ProllyMutMap *mm, OrderPair *a, int lo, int hi){
  int i, j;
  OrderPair x;
  for(i = lo + 1; i <= hi; i++){
    x = a[i];
    for(j = i; j > lo && orderPairCmp(mm, &a[j-1], &x) > 0; j--){
      a[j] = a[j-1];
    }
    a[j] = x;
  }
}

static void mutmapQuickSort(ProllyMutMap *mm, OrderPair *a, int lo, int hi){
  while( hi - lo > 16 ){
    int mid = lo + ((hi - lo) >> 1);
    int i, j;
    OrderPair pivot, t;
    if( orderPairCmp(mm, &a[lo], &a[mid]) > 0 ){ t=a[lo]; a[lo]=a[mid]; a[mid]=t; }
    if( orderPairCmp(mm, &a[lo], &a[hi]) > 0 ){ t=a[lo]; a[lo]=a[hi]; a[hi]=t; }
    if( orderPairCmp(mm, &a[mid], &a[hi]) > 0 ){ t=a[mid]; a[mid]=a[hi]; a[hi]=t; }
    t = a[mid]; a[mid] = a[hi-1]; a[hi-1] = t;
    pivot = a[hi-1];
    i = lo;
    j = hi - 1;
    for(;;){
      while( orderPairCmp(mm, &a[++i], &pivot) < 0 );
      while( orderPairCmp(mm, &a[--j], &pivot) > 0 );
      if( i >= j ) break;
      t = a[i]; a[i] = a[j]; a[j] = t;
    }
    t = a[i]; a[i] = a[hi-1]; a[hi-1] = t;
    if( i - lo < hi - i ){
      mutmapQuickSort(mm, a, lo, i - 1);
      lo = i + 1;
    } else {
      mutmapQuickSort(mm, a, i + 1, hi);
      hi = i - 1;
    }
  }
  mutmapInsertionSort(mm, a, lo, hi);
}

static void mutmapSortPrefixes(
  ProllyMutMap *mm, OrderPair *a, OrderPair *aux, int n, int offset
){
  OrderPair *out = a;
  u64 different = 0;
  int pass, i;
  for(i=1; i<n; i++) different |= a[i].prefix ^ a[0].prefix;
  for(pass=0; pass<8; pass++){
    int count[256] = {0};
    int pos[256];
    int shift = pass * 8;
    OrderPair *tmp;
    if( ((different >> shift) & 0xff)==0 ) continue;
    for(i=0; i<n; i++) count[(a[i].prefix >> shift) & 0xff]++;
    pos[0] = 0;
    for(i=1; i<256; i++) pos[i] = pos[i-1] + count[i-1];
    for(i=0; i<n; i++){
      int b = (a[i].prefix >> shift) & 0xff;
      aux[pos[b]++] = a[i];
    }
    tmp = a;
    a = aux;
    aux = tmp;
  }
  for(i=0; i<n; ){
    int j = i + 1;
    while( j<n && a[j].prefix==a[i].prefix ) j++;
    if( j-i >= MUTMAP_RADIX_SORT_MIN && !mm->isIntKey
     && offset<MUTMAP_RADIX_PREFIX_LIMIT ){
      int k;
      for(k=i; k<j; k++){
        ProllyMutMapEntry *e = &mm->aEntries[a[k].phys];
        a[k].prefix = e->nKey>offset
            ? keyPrefix64(e->pKey+offset, e->nKey-offset) : 0;
      }
      mutmapSortPrefixes(mm, a+i, aux+i, j-i, offset+8);
    }else if( j-i > 1 ){
      mutmapQuickSort(mm, a, i, j-1);
    }
    i = j;
  }
  if( a!=out ) memcpy(out, a, n*sizeof(*a));
}

static int ensureOrderArrays(ProllyMutMap *mm){
  int need = mm->nAlloc;
  int *aOrderNew;
  int *aPosNew;
  if( need <= 0 ) return SQLITE_OK;
  if( mm->nOrderAlloc >= need && mm->aOrder && mm->aPos ) return SQLITE_OK;
  if( (i64)need > (i64)0x7fffffff / (i64)sizeof(int) ){
    return SQLITE_NOMEM;
  }
  aOrderNew = sqlite3_realloc64(mm->aOrder, (u64)need * sizeof(int));
  if( !aOrderNew ) return SQLITE_NOMEM;
  mm->aOrder = aOrderNew;
  aPosNew = sqlite3_realloc64(mm->aPos, (u64)need * sizeof(int));
  if( !aPosNew ) return SQLITE_NOMEM;
  mm->aPos = aPosNew;
  mm->nOrderAlloc = need;
  return SQLITE_OK;
}

static int mutmapSortOrder(ProllyMutMap *mm){
  int n = mm->nEntries;
  OrderPair *scratch;
  OrderPair *aux = 0;
  i64 nSlots;
  i64 needBytes;
  int i;
  int rc;
  if( n <= 1 ){
    rc = ensureOrderArrays(mm);
    if( rc!=SQLITE_OK ) return rc;
    /* Single live entry is at slot 0; reset aOrder so a stale index cannot hit a removed slot. */
    if( n == 1 ) mm->aOrder[0] = 0;
    return SQLITE_OK;
  }
  nSlots = n >= MUTMAP_RADIX_SORT_MIN ? (i64)mm->nAlloc * 2 : (i64)mm->nAlloc;
  if( nSlots > (i64)0x7fffffff / (i64)sizeof(OrderPair) ){
    return SQLITE_NOMEM;
  }
  needBytes = nSlots * (i64)sizeof(OrderPair);
  if( (i64)mm->nSortScratchBytes < needBytes ){
    void *p = sqlite3_realloc64(mm->aSortScratch, (u64)needBytes);
    if( !p ) return SQLITE_NOMEM;
    mm->aSortScratch = p;
    mm->nSortScratchBytes = (int)needBytes;
  }
  rc = ensureOrderArrays(mm);
  if( rc!=SQLITE_OK ) return rc;
  scratch = (OrderPair*)mm->aSortScratch;
  for(i=0; i<n; i++){
    ProllyMutMapEntry *e = &mm->aEntries[i];
    scratch[i].prefix = e->keyPrefix;
    scratch[i].phys = i;
    scratch[i].pad = 0;
  }
  if( n >= MUTMAP_RADIX_SORT_MIN ){
    aux = scratch + mm->nAlloc;
    mutmapSortPrefixes(mm, scratch, aux, n, 8);
  }else{
    mutmapQuickSort(mm, scratch, 0, n - 1);
  }
  for(i=0; i<n; i++){
    mm->aOrder[i] = scratch[i].phys;
  }
  return SQLITE_OK;
}

static int encodeLevel(ProllyMutMap *mm, int level){
  if( level<=0 ) return 0;
  return level + mm->levelBase;
}

static int decodeLevel(ProllyMutMap *mm, int stored){
  if( stored<=0 ) return 0;
  if( stored<=mm->levelBase ) return 0;
  return stored - mm->levelBase;
}

static int entryHasInlineKey(ProllyMutMapEntry *e){
  return e->pKey==e->aKeyInline;
}

static void fixInlinePtrs(ProllyMutMapEntry *e){
  if( e->nKey > 0 && e->nKey <= (int)sizeof(e->aKeyInline) ){
    e->pKey = e->aKeyInline;
  }
  if( e->bValInline ) e->pVal = e->aKeyInline + e->nKey;
}

static void freeEntryData(ProllyMutMapEntry *e){
  if( e->bValHeap ) sqlite3_free(e->pVal);
  e->bValHeap = 0;
  e->pKey = 0;
  e->pVal = 0;
  e->nKey = 0;
  e->keyPrefix = 0;
  e->keyHash = 0;
  e->nVal = 0;
  e->nValAlloc = 0;
  e->bValInline = 0;
  e->nZeroTail = 0;
}

static int copyEntryData(
  ProllyMutMap *mm, ProllyMutMapEntry *e,
  const u8 *pKey, int nKey, u64 keyPrefix,
  u32 keyHash, int bHasHash,
  const u8 *pVal, int nVal
){
  e->bValInline = 0;
  e->bValHeap = 0;
  e->bInTree = 0;
  e->keyPrefix = keyPrefix;
  if( mm->isIntKey && !pKey ){
    e->pKey = e->aKeyInline;
    prollyEncodeIntKey((i64)(keyPrefix ^ ((u64)1 << 63)), e->aKeyInline);
    e->nKey = 8;
    e->keyHash = mm->nHashAlloc
        ? (bHasHash ? keyHash : hashKey(0, 8, keyPrefix))
        : 0;
  }else if( pKey && nKey>0 ){
    if( nKey <= (int)sizeof(e->aKeyInline) ){
      e->pKey = e->aKeyInline;
    }else{
      e->pKey = arenaAlloc(mm, nKey);
      if( !e->pKey ){
        e->nKey = 0;
        e->pVal = 0;
        e->nVal = 0;
        e->nValAlloc = 0;
        return SQLITE_NOMEM;
      }
    }
    if( nKey == 8 ){
      memcpy(e->pKey, pKey, 8);
    }else{
      memcpy(e->pKey, pKey, (size_t)nKey);
    }
    e->nKey = nKey;
    e->keyHash = mm->nHashAlloc
        ? (bHasHash ? keyHash : hashKey(pKey, nKey, keyPrefix))
        : 0;
  }else{
    e->pKey = 0;
    e->nKey = 0;
    e->keyHash = 0;
  }
  if( pVal && nVal>0 ){
    if( entryHasInlineKey(e)
     && nVal <= (int)sizeof(e->aKeyInline) - e->nKey ){
      e->pVal = e->aKeyInline + e->nKey;
      e->bValInline = 1;
      e->nValAlloc = (int)sizeof(e->aKeyInline) - e->nKey;
    }else{
      e->pVal = arenaAlloc(mm, nVal);
      if( !e->pVal ){
        e->pKey = 0;
        e->nKey = 0;
        e->nVal = 0;
        e->nValAlloc = 0;
        return SQLITE_NOMEM;
      }
      e->nValAlloc = nVal;
    }
    memcpy(e->pVal, pVal, (size_t)nVal);
    e->nVal = nVal;
  }else{
    e->pVal = 0;
    e->nVal = 0;
    e->nValAlloc = 0;
  }
  return SQLITE_OK;
}

static int replaceEntryValue(ProllyMutMap *mm, ProllyMutMapEntry *e,
                             const u8 *pVal, int nVal){
  if( !pVal || nVal<=0 ){
    if( e->bValHeap ) sqlite3_free(e->pVal);
    e->pVal = 0;
    e->nVal = 0;
    e->nValAlloc = 0;
    e->bValInline = 0;
    e->bValHeap = 0;
    e->nZeroTail = 0;
    return SQLITE_OK;
  }
  if( e->nValAlloc < nVal ){
    u8 *pNew = (u8*)sqlite3_realloc64(e->bValHeap ? e->pVal : 0, (u64)nVal);
    if( !pNew ) return SQLITE_NOMEM;
    mm->nBytes += nVal;
    e->pVal = pNew;
    e->nValAlloc = nVal;
    e->bValInline = 0;
    e->bValHeap = 1;
    mm->bHasValHeap = 1;
  }
  memcpy(e->pVal, pVal, nVal);
  e->nVal = nVal;
  e->nZeroTail = 0;
  return SQLITE_OK;
}

static SQLITE_NOINLINE int bsearch_key(ProllyMutMap *mm,
                       const u8 *pKey, int nKey, u64 prefix,
                       int *pFound){
  int lo = 0, hi = mm->nEntries;
  *pFound = 0;
  if( mm->iOrderGap>0 && mm->iOrderGap<hi ){
    int idx = mm->iOrderGap-1;
    int c = compareEntryToKey(mm, entryAtOrder(mm, idx), pKey, nKey, prefix);
    if( c==0 ){
      *pFound = 1;
      return idx;
    }
    if( c<0 ){
      lo = idx+1;
      c = compareEntryToKey(mm, entryAtOrder(mm, lo), pKey, nKey, prefix);
      if( c>=0 ){
        *pFound = c==0;
        return lo;
      }
      lo++;
    }else{
      hi = idx;
    }
  }
  while( lo < hi ){
    int mid = lo + (hi - lo) / 2;
    ProllyMutMapEntry *e = entryAtOrder(mm, mid);
    int c = compareEntryToKey(mm, e, pKey, nKey, prefix);
    if( c < 0 ){
      lo = mid + 1;
    }else if( c > 0 ){
      hi = mid;
    }else{
      *pFound = 1;
      return mid;
    }
  }
  return lo;
}

static SQLITE_INLINE int hashEntryMatches(
  ProllyMutMap *mm, int phys,
  const u8 *pKey, int nKey, u64 keyPrefix,
  u32 h
){
  const ProllyMutMapEntry *e = &mm->aEntries[phys];
  if( e->keyHash != h ) return 0;
  if( e->keyPrefix != keyPrefix ) return 0;
  if( mm->isIntKey ) return 1;
  if( e->nKey != nKey ) return 0;
  return nKey <= 8 || memcmp(e->pKey + 8, pKey + 8, (size_t)(nKey - 8)) == 0;
}

static SQLITE_NOINLINE int rebuildHash(ProllyMutMap *mm){
  int i;
  int bNeedHash = (mm->nHashAlloc == 0);
  i64 minHash = ((i64)mm->nEntries + 1) * 2;
  i64 maxHash = (i64)0x7fffffff / (i64)sizeof(int);
  i64 nHash = MUTMAP_MIN_HASH;
  if( minHash > maxHash ) return SQLITE_NOMEM;
  while( nHash < minHash ){
    nHash *= 2;
    if( nHash > maxHash ) return SQLITE_NOMEM;
  }
  if( nHash > (i64)mm->nHashAlloc ){
    int *aNew = sqlite3_realloc64(mm->aHash, (u64)nHash * sizeof(int));
    if( !aNew ) return SQLITE_NOMEM;
    mm->aHash = aNew;
    mm->nHashAlloc = (int)nHash;
  }else if( mm->nHashAlloc==0 ){
    return SQLITE_OK;
  }
  memset(mm->aHash, 0, (size_t)mm->nHashAlloc * sizeof(int));
  {
    int mask = mm->nHashAlloc - 1;
    for(i=0; i<mm->nEntries; i++){
      ProllyMutMapEntry *e = &mm->aEntries[i];
      u32 h = bNeedHash
          ? (e->keyHash = hashKey(e->pKey, e->nKey, e->keyPrefix))
          : e->keyHash;
      int slot = (int)(h & (u32)mask);
      while( mm->aHash[slot] != 0 ){
        slot = (slot + 1) & mask;
      }
      mm->aHash[slot] = i + 1;
    }
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int ensureHashForInsert(
  ProllyMutMap *mm, const u8 *pKey, int nKey, u64 keyPrefix, int *pHashSlot
){
  if( mm->keepSorted ) return SQLITE_OK;
  if( mm->nHashAlloc==0 ){
    if( mm->appendSorted
     && (mm->nEntries==0
      || compareEntryToKey(mm, &mm->aEntries[mm->nEntries-1],
                           pKey, nKey, keyPrefix)<0) ){
      return SQLITE_OK;
    }
    if( pHashSlot ) *pHashSlot = -1;
    return rebuildHash(mm);
  }
  if( ((i64)mm->nEntries + 1) * 2 > (i64)mm->nHashAlloc ){
    if( pHashSlot ) *pHashSlot = -1;
    return rebuildHash(mm);
  }
  return SQLITE_OK;
}

static SQLITE_INLINE void hashInsertPhys(ProllyMutMap *mm, int phys){
  u32 h;
  int mask;
  int slot;
  if( mm->keepSorted || mm->nHashAlloc==0 ) return;
  h = mm->aEntries[phys].keyHash;
  mask = mm->nHashAlloc - 1;
  slot = (int)(h & (u32)mask);
  while( mm->aHash[slot] != 0 ){
    slot = (slot + 1) & mask;
  }
  mm->aHash[slot] = phys + 1;
}

static SQLITE_INLINE int findPhysLazy(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, u64 keyPrefix,
  int *pPhys, u32 *pKeyHash, int *pHasHash, int *pHashSlot
){
  *pPhys = -1;
  if( pHasHash ) *pHasHash = 0;
  if( pHashSlot ) *pHashSlot = -1;
  if( mm->nEntries==0 ) return SQLITE_OK;
  if( mm->nHashAlloc==0 ){
    int rc;
    if( mm->appendSorted
     && compareEntryToKey(mm, &mm->aEntries[mm->nEntries-1],
                          pKey, nKey, keyPrefix)<0 ){
      return SQLITE_OK;
    }
    rc = rebuildHash(mm);
    if( rc!=SQLITE_OK ) return rc;
  }
  {
    u32 h = hashKey(pKey, nKey, keyPrefix);
    int mask = mm->nHashAlloc - 1;
    int slot = (int)(h & (u32)mask);
    if( pKeyHash ) *pKeyHash = h;
    if( pHasHash ) *pHasHash = 1;
    while( mm->aHash[slot] != 0 ){
      int phys = mm->aHash[slot] - 1;
      if( hashEntryMatches(mm, phys, pKey, nKey, keyPrefix, h) ){
        *pPhys = phys;
        return SQLITE_OK;
      }
      slot = (slot + 1) & mask;
    }
    if( pHashSlot ) *pHashSlot = slot;
  }
  return SQLITE_OK;
}

static int ensureOrder(ProllyMutMap *mm){
  int i;
  int rc;
  mm->preferSorted = 1;
  mm->orderGeneration = mm->generation;
  if( mm->keepSorted ) return SQLITE_OK;
  if( !mm->orderDirty ){
    return SQLITE_OK;
  }
  mm->iOrderGap = mm->nEntries;
  if( mm->appendSorted ){
    mm->orderIdentity = 1;
    mm->orderDirty = 0;
    mm->posDirty = 0;
    return SQLITE_OK;
  }
  rc = mutmapSortOrder(mm);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<mm->nEntries; i++){
    mm->aPos[mm->aOrder[i]] = i;
  }
  mm->orderIdentity = 0;
  mm->orderDirty = 0;
  mm->posDirty = 0;
  return SQLITE_OK;
}

int prollyMutMapEnsureOrder(ProllyMutMap *mm){
  return ensureOrder(mm);
}

static int rankEntryWithoutOrder(ProllyMutMap *mm, int phys){
  ProllyMutMapEntry *target = &mm->aEntries[phys];
  int rank = 0;
  int i;
  for(i=0; i<mm->nEntries; i++){
    if( i==phys ) continue;
    if( prollyKeyCmp(mm->aEntries[i].pKey, mm->aEntries[i].nKey,
                       target->pKey, target->nKey) < 0 ){
      rank++;
    }
  }
  return rank;
}

static SQLITE_NOINLINE int growCapacity(ProllyMutMap *mm){
  i64 nNew = mm->nAlloc ? (i64)mm->nAlloc * 2 : MUTMAP_INIT_CAP;
  ProllyMutMapEntry *aNew;
  if( nNew > (i64)0x7fffffff / (i64)sizeof(ProllyMutMapEntry) ){
    return SQLITE_NOMEM;
  }
  aNew = sqlite3_realloc64(mm->aEntries,
                           (u64)nNew * sizeof(ProllyMutMapEntry));
  if( !aNew ){
    return SQLITE_NOMEM;
  }
  if( aNew != mm->aEntries && mm->nEntries > 0 ){
    int i;
    for(i=0; i<mm->nEntries; i++){
      fixInlinePtrs(&aNew[i]);
    }
  }
  mm->aEntries = aNew;
  if( mm->keepSorted || (!mm->orderDirty && !mm->orderIdentity) ){
    int *aOrderNew;
    int *aPosNew;
    aOrderNew = sqlite3_realloc64(mm->aOrder, (u64)nNew * sizeof(int));
    if( !aOrderNew ){
      return SQLITE_NOMEM;
    }
    mm->aOrder = aOrderNew;
    aPosNew = sqlite3_realloc64(mm->aPos, (u64)nNew * sizeof(int));
    if( !aPosNew ){
      return SQLITE_NOMEM;
    }
    mm->aPos = aPosNew;
    if( !mm->orderDirty && mm->nOrderAlloc > 0 ){
      memmove(&mm->aOrder[mm->iOrderGap+(int)nNew-mm->nEntries],
              &mm->aOrder[mm->iOrderGap+mm->nOrderAlloc-mm->nEntries],
              (size_t)(mm->nEntries-mm->iOrderGap) * sizeof(int));
    }
    mm->nOrderAlloc = (int)nNew;
  }
  mm->nAlloc = (int)nNew;
  return SQLITE_OK;
}

static SQLITE_INLINE int ensureCapacity(ProllyMutMap *mm){
  assert( mm!=0 );
  assert( mm->nEntries>=0 && mm->nAlloc>=0 );
  assert( mm->nEntries<=mm->nAlloc );
  if( mm->nEntries >= mm->nAlloc ){
    return growCapacity(mm);
  }
  return SQLITE_OK;
}

static void moveOrderGap(ProllyMutMap *mm, int idx){
  int gap = mm->nOrderAlloc - mm->nEntries;
  assert( mm->aOrder!=0 && mm->nOrderAlloc>=mm->nEntries );
  if( idx < mm->iOrderGap ){
    memmove(&mm->aOrder[idx+gap], &mm->aOrder[idx],
            (mm->iOrderGap-idx) * sizeof(int));
  }else if( idx > mm->iOrderGap ){
    memmove(&mm->aOrder[mm->iOrderGap], &mm->aOrder[mm->iOrderGap+gap],
            (idx-mm->iOrderGap) * sizeof(int));
  }
  mm->iOrderGap = idx;
}

static void insertOrderEntry(ProllyMutMap *mm, int idx, int phys){
  int shifted = mm->nEntries - idx;
  assert( idx>=0 && idx<=mm->nEntries );
  assert( phys>=0 && phys<=mm->nEntries );
  assert( mm->aOrder!=0 && mm->aPos!=0 && mm->nOrderAlloc>mm->nEntries );
  moveOrderGap(mm, idx);
  mm->aOrder[mm->iOrderGap++] = phys;
  mm->aPos[phys] = idx;
  if( shifted <= MUTMAP_POS_UPDATE_LIMIT ){
    int i;
    for(i=idx; i<mm->nEntries; i++){
      int slot = i+mm->nOrderAlloc-mm->nEntries;
      mm->aPos[mm->aOrder[slot]] = i+1;
    }
  }else{
    mm->posDirty = 1;
  }
}

int prollyMutMapInit(ProllyMutMap *mm, u8 isIntKey){
  return prollyMutMapInitMode(mm, isIntKey, 1);
}

int prollyMutMapInitMode(ProllyMutMap *mm, u8 isIntKey, u8 keepSorted){
  memset(mm, 0, sizeof(*mm));
  mm->isIntKey = isIntKey;
  mm->keepSorted = keepSorted;
  mm->appendSorted = 1;
  mm->orderDirty = keepSorted ? 0 : 1;
  return SQLITE_OK;
}

static SQLITE_INLINE void updateAppendSorted(ProllyMutMap *mm, int phys){
  ProllyMutMapEntry *pPrev;
  ProllyMutMapEntry *pNew;
  if( mm->keepSorted || !mm->appendSorted || phys<=0 ) return;
  pPrev = &mm->aEntries[phys - 1];
  pNew = &mm->aEntries[phys];
  if( pPrev->keyPrefix != pNew->keyPrefix ){
    if( pPrev->keyPrefix > pNew->keyPrefix ) mm->appendSorted = 0;
    return;
  }
  if( !mm->isIntKey
   && prollyKeyCmp(pPrev->pKey, pPrev->nKey, pNew->pKey, pNew->nKey) > 0 ){
    mm->appendSorted = 0;
  }
}

static int appendEntry(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, u64 keyPrefix,
  u32 keyHash, int bHasHash, int hashSlot,
  const u8 *pVal, int nVal,
  int idx, u8 op, i64 nZeroTail
){
  ProllyMutMapEntry *e;
  int phys;
  int rc;

  rc = ensureCapacity(mm);
  if( rc!=SQLITE_OK ) return rc;
  rc = ensureHashForInsert(mm, pKey, nKey, keyPrefix, &hashSlot);
  if( rc!=SQLITE_OK ) return rc;

  phys = mm->nEntries;
  e = &mm->aEntries[phys];
  e->op = op;
  if( op==PROLLY_EDIT_DELETE ) mm->bHasDelete = 1;
  e->bornAt = encodeLevel(mm, mm->currentSavepointLevel);
  e->nZeroTail = nZeroTail;
  rc = copyEntryData(mm, e, pKey, nKey, keyPrefix, keyHash, bHasHash,
                     pVal, nVal);
  if( rc!=SQLITE_OK ) return rc;
  mm->nBytes += (i64)nKey + nVal + (i64)sizeof(*e);
  updateAppendSorted(mm, phys);
  if( mm->preferSorted
   && mm->generation-mm->orderGeneration>=MUTMAP_SORTED_WRITE_WINDOW
   && (idx-mm->iOrderGap>MUTMAP_POS_UPDATE_LIMIT
       || mm->iOrderGap-idx>MUTMAP_POS_UPDATE_LIMIT) ){
    mm->preferSorted = 0;
  }
  if( mm->keepSorted ){
    insertOrderEntry(mm, idx, phys);
  }else if( !mm->orderDirty && mm->preferSorted ){
    if( mm->orderIdentity ){
      if( mm->appendSorted ){
        mm->iOrderGap = mm->nEntries + 1;
      }else{
        mm->iOrderGap = mm->nEntries + 1;
        mm->orderIdentity = 0;
        mm->orderDirty = 1;
      }
    }else{
      insertOrderEntry(mm, idx, phys);
    }
  }else{
    mm->iOrderGap = mm->nEntries + 1;
    mm->orderIdentity = 0;
    mm->orderDirty = 1;
  }

  mm->nEntries++;
  if( op==PROLLY_EDIT_INSERT ) mm->nInserts++;
  if( !mm->keepSorted && mm->nHashAlloc>0 ){
    if( hashSlot >= 0 ){
      assert( mm->aHash[hashSlot] == 0 );
      mm->aHash[hashSlot] = phys + 1;
    }else{
      hashInsertPhys(mm, phys);
    }
  }
  mm->generation++;
  return SQLITE_OK;
}

static int appendUndoRec(ProllyMutMap *mm, int idx){
  ProllyMutMapEntry *e;
  ProllyMutMapUndoRec *rec;
  if( mm->nUndo >= mm->nUndoAlloc ){
    i64 nNew = mm->nUndoAlloc ? (i64)mm->nUndoAlloc * 2 : 8;
    ProllyMutMapUndoRec *aNew;
    if( nNew > (i64)0x7fffffff / (i64)sizeof(ProllyMutMapUndoRec) ){
      return SQLITE_NOMEM;
    }
    aNew = sqlite3_realloc64(mm->aUndo,
        (u64)nNew * sizeof(ProllyMutMapUndoRec));
    if( !aNew ) return SQLITE_NOMEM;
    mm->aUndo = aNew;
    mm->nUndoAlloc = (int)nNew;
  }
  e = &mm->aEntries[idx];
  rec = &mm->aUndo[mm->nUndo];
  rec->level = mm->currentSavepointLevel;
  rec->entryIdx = idx;
  rec->prevBornAt = decodeLevel(mm, e->bornAt);
  rec->prevOp = e->op;
  rec->nPrevVal = e->nVal;
  rec->nPrevZeroTail = e->nZeroTail;
  if( e->nVal > 0 && e->pVal ){
    rec->prevVal = (u8*)sqlite3_malloc64((u64)e->nVal);
    if( !rec->prevVal ) return SQLITE_NOMEM;
    mm->nBytes += e->nVal;
    memcpy(rec->prevVal, e->pVal, e->nVal);
  }else{
    rec->prevVal = 0;
  }
  mm->nUndo++;
  return SQLITE_OK;
}

static void popUndoRec(ProllyMutMap *mm){
  ProllyMutMapUndoRec *rec;
  assert( mm->nUndo > 0 );
  mm->nUndo--;
  rec = &mm->aUndo[mm->nUndo];
  sqlite3_free(rec->prevVal);
  rec->prevVal = 0;
}

static int replaceExistingEntry(
  ProllyMutMap *mm,
  int phys,
  const u8 *pVal,
  int nVal,
  i64 nZeroTail
){
  ProllyMutMapEntry *e = &mm->aEntries[phys];
  int pushedUndo = 0;
  int rc;

  if( mm->currentSavepointLevel > 0
   && decodeLevel(mm, e->bornAt) < mm->currentSavepointLevel ){
    rc = appendUndoRec(mm, phys);
    if( rc!=SQLITE_OK ) return rc;
    pushedUndo = 1;
  }
  rc = replaceEntryValue(mm, e, pVal, nVal);
  if( rc!=SQLITE_OK ){
    if( pushedUndo ) popUndoRec(mm);
    return rc;
  }
  if( e->op!=PROLLY_EDIT_INSERT ) mm->nInserts++;
  e->op = PROLLY_EDIT_INSERT;
  e->nZeroTail = nZeroTail;
  e->bornAt = encodeLevel(mm, mm->currentSavepointLevel);
  return SQLITE_OK;
}

static int mutMapFindForWrite(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, u64 keyPrefix,
  int bTryAppendEnd,
  int *pIdx, int *pPhys,
  u32 *pKeyHash, int *pHasHash, int *pHashSlot
){
  int found = 0;
  int idx = 0;
  int phys = -1;
  *pHasHash = 0;
  *pHashSlot = -1;
  if( mm->keepSorted || !mm->orderDirty ){
    if( bTryAppendEnd ){
      idx = mm->nEntries;
      if( idx>0 && compareEntryToKey(mm, entryAtOrder(mm, idx-1),
                                     pKey, nKey, keyPrefix)>=0 ){
        idx = bsearch_key(mm, pKey, nKey, keyPrefix, &found);
      }
    }else{
      idx = bsearch_key(mm, pKey, nKey, keyPrefix, &found);
    }
    if( found ){
      phys = prollyMutMapOrderPhys(mm, idx);
    }
  }else{
    int rc = findPhysLazy(mm, pKey, nKey, keyPrefix, &phys,
                          pKeyHash, pHasHash, pHashSlot);
    if( rc!=SQLITE_OK ) return rc;
  }
  *pIdx = idx;
  *pPhys = phys;
  return SQLITE_OK;
}

static int deleteExistingEntry(ProllyMutMap *mm, int phys){
  ProllyMutMapEntry *e = &mm->aEntries[phys];
  if( e->op!=PROLLY_EDIT_INSERT ){
    return SQLITE_OK;
  }
  if( mm->currentSavepointLevel > 0
   && decodeLevel(mm, e->bornAt) < mm->currentSavepointLevel ){
    int rc = appendUndoRec(mm, phys);
    if( rc!=SQLITE_OK ) return rc;
  }
  e->op = PROLLY_EDIT_DELETE;
  mm->nInserts--;
  assert( mm->nInserts >= 0 );
  mm->bHasDelete = 1;
  e->nVal = 0;
  e->bornAt = encodeLevel(mm, mm->currentSavepointLevel);
  return SQLITE_OK;
}

static int mutMapInsertCore(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal,
  i64 nZeroTail,
  int bTryAppendEnd,
  ProllyMutMapEntry **ppEntry
){
  int idx = 0, phys = -1, bHasHash = 0, hashSlot = -1, rc;
  u32 keyHash = 0;
  u64 keyPrefix;
  if( ppEntry ) *ppEntry = 0;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  rc = mutMapFindForWrite(mm, pKey, nKey, keyPrefix, bTryAppendEnd,
                          &idx, &phys, &keyHash, &bHasHash, &hashSlot);
  if( rc!=SQLITE_OK ) return rc;
  if( phys >= 0 ){
    rc = replaceExistingEntry(mm, phys, pVal, nVal, nZeroTail);
    if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[phys];
    return rc;
  }
  rc = appendEntry(mm, pKey, nKey, keyPrefix, keyHash, bHasHash, hashSlot,
                   pVal, nVal, idx, PROLLY_EDIT_INSERT, nZeroTail);
  if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[mm->nEntries-1];
  return rc;
}

int prollyMutMapInsert(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal
){
  return prollyMutMapInsertGetEntry(mm, pKey, nKey, intKey, pVal, nVal, 0);
}

int prollyMutMapInsertGetEntry(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal,
  ProllyMutMapEntry **ppEntry
){
  assert( mm!=0 );
  assert( nKey>=0 && nVal>=0 );
  prollyStatAdd(mm->pStats, nPendingInsert, 1);
  return mutMapInsertCore(mm, pKey, nKey, intKey, pVal, nVal, 0, 1, ppEntry);
}

int prollyMutMapInsertAbsentGetEntry(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal,
  ProllyMutMapEntry **ppEntry
){
  int found = 0;
  int idx = 0;
  int rc;
  u64 keyPrefix;
  if( ppEntry ) *ppEntry = 0;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( mm->keepSorted || !mm->orderDirty ){
    idx = bsearch_key(mm, pKey, nKey, keyPrefix, &found);
    if( found ){
      return prollyMutMapInsertGetEntry(mm, pKey, nKey, intKey, pVal, nVal,
                                        ppEntry);
    }
  }
  rc = appendEntry(mm, pKey, nKey, keyPrefix, 0, 0, -1, pVal, nVal, idx,
                   PROLLY_EDIT_INSERT, 0);
  if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[mm->nEntries-1];
  return rc;
}

int prollyMutMapInsertAbsent(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal
){
  return prollyMutMapInsertAbsentGetEntry(mm, pKey, nKey, intKey,
                                          pVal, nVal, 0);
}

/* Store pVal[0..nValPrefix) plus nZeroTail zeros. Intkey maps only. */
int prollyMutMapInsertZeroTail(
  ProllyMutMap *mm, i64 intKey,
  const u8 *pVal, int nValPrefix,
  i64 nZeroTail
){
  assert( mm->isIntKey );
  if( nZeroTail<=0 ){
    return prollyMutMapInsert(mm, 0, 0, intKey, pVal, nValPrefix);
  }
  return mutMapInsertCore(mm, 0, 0, intKey, pVal, nValPrefix, nZeroTail, 0, 0);
}

int prollyMutMapReplaceEntry(
  ProllyMutMap *mm,
  ProllyMutMapEntry *e,
  const u8 *pVal,
  int nVal
){
  int phys;
  if( !mm || !e ) return SQLITE_MISUSE;
  phys = (int)(e - mm->aEntries);
  if( phys<0 || phys>=mm->nEntries ) return SQLITE_CORRUPT_BKPT;
  return replaceExistingEntry(mm, phys, pVal, nVal, 0);
}

int prollyMutMapDelete(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey
){
  ProllyMutMapEntry *e;
  return prollyMutMapDeleteGetEntry(mm, pKey, nKey, intKey, &e);
}

int prollyMutMapDeleteGetEntry(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
){
  int idx = 0, phys = -1, bHasHash = 0, hashSlot = -1, rc;
  u32 keyHash = 0;
  u64 keyPrefix;
  *ppEntry = 0;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);

  rc = mutMapFindForWrite(mm, pKey, nKey, keyPrefix, 0,
                          &idx, &phys, &keyHash, &bHasHash, &hashSlot);
  if( rc!=SQLITE_OK ) return rc;

  if( phys >= 0 ){
    rc = deleteExistingEntry(mm, phys);
    if( rc==SQLITE_OK ) *ppEntry = &mm->aEntries[phys];
    return rc;
  }

  rc = appendEntry(mm, pKey, nKey, keyPrefix, keyHash, bHasHash, hashSlot,
                   0, 0, idx, PROLLY_EDIT_DELETE, 0);
  if( rc==SQLITE_OK ) *ppEntry = &mm->aEntries[mm->nEntries-1];
  return rc;
}

int prollyMutMapDeleteAbsentEntry(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
){
  int found = 0;
  int idx = 0;
  int rc;
  u64 keyPrefix;
  if( ppEntry ) *ppEntry = 0;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( mm->keepSorted || !mm->orderDirty ){
    idx = bsearch_key(mm, pKey, nKey, keyPrefix, &found);
    if( found ){
      ProllyMutMapEntry *e = 0;
      rc = prollyMutMapDeleteGetEntry(mm, pKey, nKey, intKey, &e);
      if( rc==SQLITE_OK && ppEntry ) *ppEntry = e;
      return rc;
    }
  }
  rc = appendEntry(mm, pKey, nKey, keyPrefix, 0, 0, -1, 0, 0, idx,
                   PROLLY_EDIT_DELETE, 0);
  if( rc==SQLITE_OK && ppEntry ) *ppEntry = &mm->aEntries[mm->nEntries-1];
  return rc;
}

int prollyMutMapDeleteAbsent(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey
){
  return prollyMutMapDeleteAbsentEntry(mm, pKey, nKey, intKey, 0);
}

int prollyMutMapDeleteEntry(
  ProllyMutMap *mm,
  ProllyMutMapEntry *e
){
  int phys;
  if( !mm || !e ) return SQLITE_MISUSE;
  phys = (int)(e - mm->aEntries);
  if( phys<0 || phys>=mm->nEntries ) return SQLITE_CORRUPT_BKPT;
  return deleteExistingEntry(mm, phys);
}

void prollyMutMapNoteInTree(
  ProllyMutMap *mm,
  ProllyMutMapEntry *e,
  const ProllyHash *pRoot
){
  if( !mm->bInTreeRoot || prollyHashCompare(&mm->inTreeRoot, pRoot)!=0 ){
    int i;
    for(i=0; i<mm->nEntries; i++) mm->aEntries[i].bInTree = 0;
    memcpy(&mm->inTreeRoot, pRoot, sizeof(ProllyHash));
    mm->bInTreeRoot = 1;
  }
  if( e->op==PROLLY_EDIT_DELETE ) e->bInTree = 1;
}

int prollyMutMapInTreeRootIs(const ProllyMutMap *mm, const ProllyHash *pRoot){
  return mm->bInTreeRoot && prollyHashCompare(&mm->inTreeRoot, pRoot)==0;
}

void prollyMutMapPushSavepoint(ProllyMutMap *mm, int level){
  if( !mm ) return;
  mm->currentSavepointLevel = level;
}

int prollyMutMapRollbackToSavepoint(ProllyMutMap *mm, int level){
  int i;
  if( !mm ) return SQLITE_OK;

  if( mm->nEntries==0 && mm->nUndo==0 ){
    mm->currentSavepointLevel = level - 1;
    return SQLITE_OK;
  }

  while( mm->nUndo > 0
      && mm->aUndo[mm->nUndo - 1].level >= level ){
    ProllyMutMapUndoRec *rec = &mm->aUndo[mm->nUndo - 1];
    int idx = rec->entryIdx;
    if( idx >= 0 && idx < mm->nEntries ){
      ProllyMutMapEntry *e = &mm->aEntries[idx];
      if( e->op==PROLLY_EDIT_INSERT && rec->prevOp!=PROLLY_EDIT_INSERT ){
        mm->nInserts--;
      }else if( e->op!=PROLLY_EDIT_INSERT && rec->prevOp==PROLLY_EDIT_INSERT ){
        mm->nInserts++;
      }
      e->op = rec->prevOp;
      if( e->op==PROLLY_EDIT_DELETE ) mm->bHasDelete = 1;
      e->bornAt = encodeLevel(mm, rec->prevBornAt);
      if( e->bValHeap ) sqlite3_free(e->pVal);
      if( rec->prevVal && rec->nPrevVal>0 ){
        e->pVal = rec->prevVal;
        e->nVal = rec->nPrevVal;
        e->nValAlloc = rec->nPrevVal;
        e->bValInline = 0;
        e->bValHeap = 1;
        mm->bHasValHeap = 1;
        rec->prevVal = 0;
      }else{
        e->pVal = 0;
        e->nVal = 0;
        e->nValAlloc = 0;
        e->bValInline = 0;
        e->bValHeap = 0;
      }
      e->nZeroTail = rec->nPrevZeroTail;
    }
    sqlite3_free(rec->prevVal);
    rec->prevVal = 0;
    mm->nUndo--;
  }

  /* After undo, entries born at or above level form an append-order suffix. */
  if( mm->nEntries==0
   || decodeLevel(mm, mm->aEntries[mm->nEntries-1].bornAt)<level ){
    mm->generation++;
    mm->currentSavepointLevel = level - 1;
    return SQLITE_OK;
  }

  {
    int oldN = mm->nEntries;
    int newN = 0;
    int bUsePos = mm->keepSorted;
    if( !bUsePos && mm->nUndo > 0 ){
      int bSeenRemoved = 0;
      for(i=0; i<oldN; i++){
        if( decodeLevel(mm, mm->aEntries[i].bornAt) >= level ){
          bSeenRemoved = 1;
        }else if( bSeenRemoved ){
          int rc = ensureOrderArrays(mm);
          if( rc!=SQLITE_OK ) return rc;
          bUsePos = 1;
          break;
        }
      }
    }
    for(i=0; i<oldN; i++){
      if( decodeLevel(mm, mm->aEntries[i].bornAt) >= level ){
        if( mm->aEntries[i].op==PROLLY_EDIT_INSERT ){
          mm->nInserts--;
        }
        freeEntryData(&mm->aEntries[i]);
        if( bUsePos ) mm->aPos[i] = -1;
      }else{
        if( newN != i ){
          mm->aEntries[newN] = mm->aEntries[i];
          fixInlinePtrs(&mm->aEntries[newN]);
        }
        if( bUsePos ) mm->aPos[i] = newN;
        newN++;
      }
    }
    {
      int j;
      int out = 0;
      if( bUsePos ){
        for(j=0; j<mm->nUndo; j++){
          int idx = mm->aUndo[j].entryIdx;
          mm->aUndo[j].entryIdx = idx>=0 && idx<oldN ? mm->aPos[idx] : -1;
        }
      }else{
        for(j=0; j<mm->nUndo; j++){
          if( mm->aUndo[j].entryIdx >= newN ){
            mm->aUndo[j].entryIdx = -1;
          }
        }
      }
      if( mm->keepSorted ){
        moveOrderGap(mm, oldN);
        for(j=0; j<oldN; j++){
          int mapped = mm->aPos[mm->aOrder[j]];
          if( mapped >= 0 ){
            mm->aOrder[out++] = mapped;
          }
        }
        mm->nEntries = out;
        mm->iOrderGap = out;
        for(j=0; j<mm->nEntries; j++){
          mm->aPos[mm->aOrder[j]] = j;
        }
        mm->posDirty = 0;
      }else{
        mm->nEntries = newN;
        mm->orderIdentity = 0;
        mm->orderDirty = 1;
        mm->posDirty = 1;
        mm->appendSorted = 0;
      }
    }
  }
  assert( mm->nInserts >= 0 && mm->nInserts <= mm->nEntries );

  if( !mm->keepSorted && mm->nHashAlloc>0 ){
    int rc = rebuildHash(mm);
    if( rc!=SQLITE_OK ) return rc;
  }

  mm->generation++;

  mm->currentSavepointLevel = level - 1;
  return SQLITE_OK;
}

void prollyMutMapReleaseSavepoint(ProllyMutMap *mm, int level){
  int i;
  int target;
  if( !mm ) return;
  target = level - 1;

  /* levelBase shortcut is only safe with no nested edits. */
  if( level==1 && target==0 && mm->currentSavepointLevel<=1 ){
    for(i=0; i<mm->nUndo; i++){
      sqlite3_free(mm->aUndo[i].prevVal);
      mm->aUndo[i].prevVal = 0;
    }
    mm->nUndo = 0;
    mm->levelBase++;
    mm->currentSavepointLevel = 0;
    return;
  }

  if( target == 0 ){
    for(i=0; i<mm->nUndo; i++){
      sqlite3_free(mm->aUndo[i].prevVal);
      mm->aUndo[i].prevVal = 0;
    }
    mm->nUndo = 0;
  }else{
    for(i=0; i<mm->nUndo; i++){
      if( mm->aUndo[i].level >= level ){
        mm->aUndo[i].level = target;
      }
    }
  }

  for(i=0; i<mm->nEntries; i++){
    if( decodeLevel(mm, mm->aEntries[i].bornAt) >= level ){
      mm->aEntries[i].bornAt = encodeLevel(mm, target);
    }
  }

  mm->currentSavepointLevel = target;
}

static SQLITE_NOINLINE int mutMapFindSlow(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, u64 keyPrefix,
  ProllyMutMapEntry **ppEntry
){
  if( mm->keepSorted ){
    int found = 0;
    int idx = bsearch_key(mm, pKey, nKey, keyPrefix, &found);
    *ppEntry = found ? entryAtOrder(mm, idx) : 0;
    return SQLITE_OK;
  }
  {
    int phys = -1;
    int rc = findPhysLazy(mm, pKey, nKey, keyPrefix, &phys, 0, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
    *ppEntry = phys >= 0 ? &mm->aEntries[phys] : 0;
    return SQLITE_OK;
  }
}

int prollyMutMapFindRc(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
){
  u64 keyPrefix;
  prollyStatAdd(mm->pStats, nPendingLookup, 1);
  *ppEntry = 0;
  if( mm->nEntries==0 ) return SQLITE_OK;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  if( !mm->keepSorted && mm->nHashAlloc>0 ){
    u32 h = hashKey(pKey, nKey, keyPrefix);
    int mask = mm->nHashAlloc - 1;
    int slot = (int)(h & (u32)mask);
    const int *aHash = mm->aHash;
    ProllyMutMapEntry *aEntries = mm->aEntries;
    while( aHash[slot] != 0 ){
      ProllyMutMapEntry *e = &aEntries[aHash[slot] - 1];
      if( e->keyHash == h && e->keyPrefix == keyPrefix ){
        if( mm->isIntKey
         || (e->nKey == nKey
             && (nKey <= 8
                 || memcmp(e->pKey + 8, pKey + 8, (size_t)(nKey - 8)) == 0)) ){
          *ppEntry = e;
          return SQLITE_OK;
        }
      }
      slot = (slot + 1) & mask;
    }
    return SQLITE_OK;
  }
  return mutMapFindSlow(mm, pKey, nKey, keyPrefix, ppEntry);
}

int prollyMutMapFindScanRc(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
){
  int rc = prollyMutMapFindRc(mm, pKey, nKey, intKey, ppEntry);
  if( rc==SQLITE_OK && *ppEntry && (*ppEntry)->op==PROLLY_EDIT_DELETE ){
    mm->nScanSkip++;
  }
  return rc;
}

int prollyMutMapEntryAt(
  ProllyMutMap *mm,
  int idx,
  ProllyMutMapEntry **ppEntry
){
  int rc;
  assert( mm!=0 );
  assert( idx>=0 && idx<mm->nEntries );
  rc = ensureOrder(mm);
  if( rc!=SQLITE_OK ) return rc;
  *ppEntry = entryAtOrder(mm, idx);
  return SQLITE_OK;
}

int prollyMutMapResolveSortedPos(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  int *pIdx, int *pFound
){
  u64 keyPrefix;
  int rc;
  *pIdx = 0;
  *pFound = 0;
  if( mm->nEntries==0 ) return SQLITE_OK;
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  rc = ensureOrder(mm);
  if( rc!=SQLITE_OK ) return rc;
  *pIdx = bsearch_key(mm, pKey, nKey, keyPrefix, pFound);
  return SQLITE_OK;
}

int prollyMutMapOrderIndexFromEntry(ProllyMutMap *mm, ProllyMutMapEntry *pEntry){
  int phys;
  assert( mm!=0 && pEntry!=0 );
  assert( mm->aEntries!=0 );
  phys = (int)(pEntry - mm->aEntries);
  assert( phys>=0 && phys<mm->nEntries );
  if( mm->orderIdentity ) return phys;
  if( mm->keepSorted || (!mm->orderDirty && mm->posDirty) ){
    int found = 0;
    int idx = bsearch_key(mm, pEntry->pKey, pEntry->nKey,
                          pEntry->keyPrefix, &found);
    return found ? idx : mm->nEntries;
  }
  if( !mm->keepSorted && mm->orderDirty ){
    if( mm->appendSorted ) return phys;
    return rankEntryWithoutOrder(mm, phys);
  }
  return mm->aPos[phys];
}

i64 prollyMutMapBytes(ProllyMutMap *mm){
  return mm ? mm->nBytes : 0;
}

int prollyMutMapCount(ProllyMutMap *mm){
  return mm->nEntries;
}

int prollyMutMapIsEmpty(ProllyMutMap *mm){
  return mm->nEntries == 0;
}

int prollyMutMapIterFirst(ProllyMutMapIter *it, ProllyMutMap *mm){
  int rc = ensureOrder(mm);
  it->pMap = mm;
  it->idx = rc==SQLITE_OK ? 0 : mm->nEntries;
  return rc;
}

void prollyMutMapIterNext(ProllyMutMapIter *it){
  if( it->idx < it->pMap->nEntries ) it->idx++;
}

int prollyMutMapIterValid(ProllyMutMapIter *it){
  return it->idx >= 0 && it->idx < it->pMap->nEntries;
}

ProllyMutMapEntry *prollyMutMapIterEntry(ProllyMutMapIter *it){
  assert( it!=0 && it->pMap!=0 );
  assert( prollyMutMapIterValid(it) );
  return entryAtOrder(it->pMap, it->idx);
}

int prollyMutMapIterSeek(ProllyMutMapIter *it, ProllyMutMap *mm,
                         const u8 *pKey, int nKey, i64 intKey){
  int found = 0;
  u64 keyPrefix;
  int rc = ensureOrder(mm);
  it->pMap = mm;
  if( rc!=SQLITE_OK ){
    it->idx = mm->nEntries;
    return rc;
  }
  keyPrefix = prepKeyPrefix(mm, &pKey, &nKey, intKey);
  it->idx = bsearch_key(mm, pKey, nKey, keyPrefix, &found);
  return SQLITE_OK;
}

int prollyMutMapIterLast(ProllyMutMapIter *it, ProllyMutMap *mm){
  int rc = ensureOrder(mm);
  it->pMap = mm;
  it->idx = (rc==SQLITE_OK && mm->nEntries>0) ? mm->nEntries - 1 : mm->nEntries;
  return rc;
}

void prollyMutMapClear(ProllyMutMap *mm){
  int i;
  if( mm->bHasValHeap ){
    for(i=0; i<mm->nEntries; i++){
      if( mm->aEntries[i].bValHeap ){
        sqlite3_free(mm->aEntries[i].pVal);
      }
    }
    mm->bHasValHeap = 0;
  }
  mm->nEntries = 0;
  mm->nInserts = 0;
  mm->bHasDelete = 0;
  mm->iOrderGap = 0;
  mm->orderIdentity = 0;
  mm->orderDirty = mm->keepSorted ? 0 : 1;
  mm->preferSorted = 0;
  mm->posDirty = 0;
  mm->appendSorted = 1;
  mm->generation++;
  if( mm->aHash && mm->nHashAlloc>0 ){
    memset(mm->aHash, 0, (size_t)mm->nHashAlloc * sizeof(int));
  }
  for(i=0; i<mm->nUndo; i++){
    sqlite3_free(mm->aUndo[i].prevVal);
  }
  mm->nUndo = 0;
  mm->levelBase = 0;
  mm->nBytes = 0;
  mm->nScanSkip = 0;
  arenaFree(mm);
}

void prollyMutMapFree(ProllyMutMap *mm){
  prollyMutMapClear(mm);
  sqlite3_free(mm->aEntries);
  mm->aEntries = 0;
  sqlite3_free(mm->aOrder);
  mm->aOrder = 0;
  sqlite3_free(mm->aPos);
  mm->aPos = 0;
  mm->nOrderAlloc = 0;
  sqlite3_free(mm->aHash);
  mm->aHash = 0;
  mm->nHashAlloc = 0;
  sqlite3_free(mm->aSortScratch);
  mm->aSortScratch = 0;
  mm->nSortScratchBytes = 0;
  mm->nAlloc = 0;
  sqlite3_free(mm->aUndo);
  mm->aUndo = 0;
  mm->nUndoAlloc = 0;
  mm->currentSavepointLevel = 0;
}

#endif
