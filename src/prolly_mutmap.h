#ifndef SQLITE_PROLLY_MUTMAP_H
#define SQLITE_PROLLY_MUTMAP_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_stats.h"
#include "sortkey.h"

#define PROLLY_EDIT_INSERT 1
#define PROLLY_EDIT_DELETE 2

typedef struct ProllyMutMap ProllyMutMap;
typedef struct ProllyMutMapEntry ProllyMutMapEntry;
typedef struct ProllyMutMapIter ProllyMutMapIter;
typedef struct ProllyMutMapBlock ProllyMutMapBlock;
typedef struct ProllyMutMapOrderBlock ProllyMutMapOrderBlock;

#define MUTMAP_INLINE_ENTRIES 4
#define MUTMAP_INLINE_ARENA 384
#define MUTMAP_ARENA_SLOP 8
#define MUTMAP_ORDER_BLOCK_CAP 256
#define MUTMAP_VERIFY_TRACK_MAX 16

struct ProllyMutMapOrderBlock {
  u64 firstPrefix;
  /* 1-based Fenwick tree (BIT) sum of nCount for (b+1 - lsb(b+1), b+1]. */
  int iBit;
  int nCount;
  int *aPhys;
};

struct ProllyMutMapEntry {
  u8 *pKey;
  u8 *pVal;
  u64 keyPrefix;
  int nKey;
  int nVal;
  int nValAlloc;
  /* Logical value is pVal[0..nVal) plus nZeroTail zeros never stored in pVal.
  ** Only intkey inserts create tails. */
  int nZeroTail;
  int bornAt;
  u8 op;
  u8 bValHeap;
  u8 bInTree;
  u8 bNeedVerify;
};

static SQLITE_INLINE i64 prollyMutMapEntryIntKey(const ProllyMutMapEntry *e){
  if( e->nKey != 8 || e->pKey == 0 ) return 0;
  return (i64)(e->keyPrefix ^ ((u64)1 << 63));
}

typedef struct ProllyMutMapUndoRec ProllyMutMapUndoRec;
struct ProllyMutMapUndoRec {
  int level;
  int entryIdx;
  int prevBornAt;
  u8 prevOp;
  u8 *prevVal;
  int nPrevVal;
  i64 nPrevZeroTail;
};

struct ProllyMutMap {
  u8 isIntKey;
  u8 keepSorted;
  u8 orderDirty;
  /* Set after ordered access so mixed read/write maps keep their order. */
  u8 preferSorted;
  u8 appendSorted;
  /* Set once any entry has been a delete; cleared only by a full clear. */
  u8 bHasDelete;
  /* Set once any entry value moved to the heap; cleared by a full clear. */
  u8 bHasValHeap;
  /* Set when logical order equals physical 0..nEntries-1 (no blocks needed). */
  u8 orderIdentity;
  u8 nRecentDel;
  u8 bRecentDelOverflow;
  u8 nPrefixHashField;
  u8 bPrefixHashDisabled;
  u16 nNonMonoWrites;
  int nEntries;
  int nInserts;
  int nNeedVerify;
  int iFirstDel;
  int nAlloc;
  int nOrderBlocks;
  int nOrderBlockAlloc;
  int orderBitPow2;
  int iLastOrderIdx;
  int levelBase;
  ProllyMutMapEntry *aEntries;
  /* 2-level sorted order directory (blocks of up to 256 phys indices);
  ** aPos holds an optional pre-allocated spare block for OOM-safe splits. */
  ProllyMutMapOrderBlock *aOrder;
  int *aPos;
  u32 *aHash;
  u32 *aKeyHash;
  int nHashAlloc;
  u32 *aPrefixHash;
  int nPrefixHashAlloc;
  int nPrefixHashCount;
  u32 prefixHashGen;
  u32 prefixMissGen;
  u32 prefixMissHashGen;
  u32 prefixMissHash;
  int prefixMissSlot;
  u8 nPrefixMiss;
  u8 aPrefixMiss[32];
  int aRecentDel[MUTMAP_VERIFY_TRACK_MAX];
  void *aSortScratch;
  int nSortScratchBytes;
  int currentSavepointLevel;
  ProllyMutMapUndoRec *aUndo;
  int nUndo;
  int nUndoAlloc;
  /* Cursors detect map replacement/rollback without comparing recycled pointers. */
  u32 generation;
  u32 orderGeneration;
  u32 hashGen;
  u32 clearEpoch;
  Pgno syncTableRoot;
  u32 syncTableEpoch;
  u32 syncTabClearEpoch;
  u32 lastSyncDelToken;
  u32 lastSyncInsToken;
  u32 seekTokenSeq;
  u8 seekMissKind;     /* 0=none, 1=blob, 2=int */
  u8 nSeekMissKey;
  u8 probeMissKind;    /* 0=none, 1=blob, 2=int */
  u8 nProbeMissKey;
  u32 seekMissGen;
  u32 seekMissToken;
  i64 seekMissIntKey;
  u32 probeMissGen;
  u32 probeMissToken;
  u32 probeMissKeyHash;
  int probeMissHashSlot;
  u32 probeMissHashGen;
  u64 probeMissPrefix;
  i64 probeMissIntKey;
  u8 aSeekMissKey[64];
  u8 aProbeMissKey[64];
  /* Every entry with bInTree set deletes a key present in the tree whose
  ** root is inTreeRoot. */
  u8 bInTreeRoot;
  ProllyHash inTreeRoot;
  /* Bytes of keys, values, entries and undo copies added since the last
  ** clear; it never shrinks before then. */
  i64 nBytes;
  /* Keys and first-written values live here and are released together by
  ** a clear. A value regrown in place moves to the heap, so rewriting one
  ** row repeatedly cannot grow the arena. */
  ProllyMutMapBlock *pArena;
  ProllyMutMapBlock *pBigArena;
  u64 nScanSkip;
  ProllyStats *pStats;
  int nInlineArenaUsed;
  /* Inline small-map backing storage (kept at end so init zeroes only header). */
  ProllyMutMapEntry aInlineEntries[MUTMAP_INLINE_ENTRIES];
  u8 aInlineArena[MUTMAP_INLINE_ARENA + MUTMAP_ARENA_SLOP];
};

static SQLITE_INLINE int prollyMutMapOrderBlockStart(const ProllyMutMap *mm, int b){
  int s = 0;
  assert( b>=0 && b<=mm->nOrderBlocks );
  for(; b > 0; b -= b & -b) s += mm->aOrder[b - 1].iBit;
  return s;
}

static SQLITE_INLINE void prollyMutMapOrderBitAdd(ProllyMutMap *mm, int b, int delta){
  int j, n = mm->nOrderBlocks;
  for(j = b + 1; j <= n; j += j & -j) mm->aOrder[j - 1].iBit += delta;
}

static SQLITE_INLINE void prollyMutMapOrderBitAppendLast(ProllyMutMap *mm, int count){
  int j = mm->nOrderBlocks, low = j - (j & -j), s = count, k = j - 1;
  while( k > low ){ s += mm->aOrder[k - 1].iBit; k -= k & -k; }
  mm->aOrder[j - 1].iBit = s;
  if( (j & (j - 1)) == 0 ) mm->orderBitPow2 = j;
}

static SQLITE_INLINE void prollyMutMapOrderBitRebuild(ProllyMutMap *mm){
  int i, n = mm->nOrderBlocks, pow2 = 0;
  for(i = 0; i < n; i++) mm->aOrder[i].iBit = mm->aOrder[i].nCount;
  for(i = 1; i <= n; i++){
    int p = i + (i & -i);
    if( p <= n ) mm->aOrder[p - 1].iBit += mm->aOrder[i - 1].iBit;
  }
  if( n > 0 ){
    pow2 = 1;
    while( (pow2 << 1) <= n ) pow2 <<= 1;
  }
  mm->orderBitPow2 = pow2;
}

static SQLITE_INLINE int prollyMutMapOrderFindBlockForRank(
  const ProllyMutMap *mm, int idx, int *pBlkStart
){
  const ProllyMutMapOrderBlock *aBlk = mm->aOrder;
  int pos = 0, sum = 0, bit = mm->orderBitPow2, n = mm->nOrderBlocks;
  assert( bit>0 && (bit & (bit - 1))==0 && bit<=n && (bit<<1)>n );
  while( bit > 0 ){
    int next = pos + bit;
    if( next <= n && sum + aBlk[next - 1].iBit <= idx ){
      pos = next;
      sum += aBlk[next - 1].iBit;
    }
    bit >>= 1;
  }
  if( pBlkStart ) *pBlkStart = sum;
  return pos;
}

int prollyMutMapOrderPhysSlow(const ProllyMutMap *mm, int idx);

static SQLITE_INLINE int prollyMutMapOrderPhys(const ProllyMutMap *mm, int idx){
  assert( idx>=0 && idx<mm->nEntries );
  if( mm->orderIdentity ) return idx;
  assert( mm->aOrder!=0 && mm->nOrderBlocks>0 );
  if( mm->nOrderBlocks==1 ){
    assert( idx<mm->aOrder[0].nCount );
    return mm->aOrder[0].aPhys[idx];
  }
  return prollyMutMapOrderPhysSlow(mm, idx);
}

/* One row edit by tree key; a NULL pVal deletes. */
typedef struct DoltliteRawRow DoltliteRawRow;
struct DoltliteRawRow {
  const u8 *pKey; int nKey;
  i64 intKey;
  const u8 *pVal; int nVal;
};

int prollyMutMapInit(ProllyMutMap *mm, u8 isIntKey);
int prollyMutMapInitMode(ProllyMutMap *mm, u8 isIntKey, u8 keepSorted);

int prollyMutMapInsert(ProllyMutMap *mm,
                       const u8 *pKey, int nKey, i64 intKey,
                       const u8 *pVal, int nVal);

int prollyMutMapInsertGetEntry(ProllyMutMap *mm,
                               const u8 *pKey, int nKey, i64 intKey,
                               const u8 *pVal, int nVal,
                               ProllyMutMapEntry **ppEntry);

int prollyMutMapInsertAbsentGetEntryHint(ProllyMutMap *mm,
                                         const u8 *pKey, int nKey, i64 intKey,
                                         const u8 *pVal, int nVal,
                                         u32 keyHash, int hashSlot, u32 hashGen,
                                         ProllyMutMapEntry **ppEntry);

static SQLITE_INLINE int prollyMutMapInsertAbsentGetEntry(
  ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal, ProllyMutMapEntry **ppEntry
){
  return prollyMutMapInsertAbsentGetEntryHint(mm, pKey, nKey, intKey,
                                              pVal, nVal, 0, -1, 0, ppEntry);
}

int prollyMutMapInsertAtOrderIdx(ProllyMutMap *mm, int hintIdx,
                                 const u8 *pKey, int nKey, i64 intKey,
                                 const u8 *pVal, int nVal,
                                 ProllyMutMapEntry **ppEntry, int *pOutIdx);

int prollyMutMapInsertZeroTail(ProllyMutMap *mm, i64 intKey,
                               const u8 *pVal, int nValPrefix,
                               i64 nZeroTail);

int prollyMutMapReplaceEntry(
  ProllyMutMap *mm,
  ProllyMutMapEntry *e,
  const u8 *pVal,
  int nVal
);

int prollyMutMapDelete(ProllyMutMap *mm,
                       const u8 *pKey, int nKey, i64 intKey);

int prollyMutMapDeleteAbsentEntryHint(ProllyMutMap *mm,
                                      const u8 *pKey, int nKey, i64 intKey,
                                      u32 keyHash, int hashSlot, u32 hashGen,
                                      ProllyMutMapEntry **ppEntry);

int prollyMutMapAppendAbsentUnhashed(ProllyMutMap *mm,
                                     const u8 *pKey, int nKey, i64 intKey,
                                     const u8 *pVal, int nVal, u8 op,
                                     ProllyMutMapEntry **ppEntry);

int prollyMutMapReserve(ProllyMutMap *mm, int nTarget, int bReserveHash);

static SQLITE_INLINE int prollyMutMapDeleteAbsentEntry(
  ProllyMutMap *mm, const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
){
  return prollyMutMapDeleteAbsentEntryHint(mm, pKey, nKey, intKey,
                                           0, -1, 0, ppEntry);
}

int prollyMutMapDeleteEntry(
  ProllyMutMap *mm,
  ProllyMutMapEntry *e
);

int prollyMutMapDeleteGetEntry(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
);

void prollyMutMapNoteInTree(
  ProllyMutMap *mm,
  ProllyMutMapEntry *e,
  const ProllyHash *pRoot
);

int prollyMutMapInTreeRootIs(const ProllyMutMap *mm, const ProllyHash *pRoot);

int prollyMutMapFindRc(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
);

int prollyMutMapFindHintRc(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry,
  u32 *pKeyHash, int *pHashSlot, u32 *pHashGen
);

int prollyMutMapFindDeleteOnlyRc(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
);

static SQLITE_INLINE u64 prollyMutMapLoadU64(const u8 *p){
  u64 v; memcpy(&v, p, 8); return v;
}

static SQLITE_INLINE u64 prollyMutMapKeyPrefix64(const u8 *pKey, int nKey){
  u64 r;
  if( nKey >= 8 ) return sortKeyLoadBE64(pKey);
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

static SQLITE_INLINE u64 prollyMutMapHashMix(u64 acc, u64 v){
  acc ^= v;
  acc *= 0xbf58476d1ce4e5b9ULL;
  return acc ^ (acc >> 31);
}

/* Hash-table filter only: every consumer re-checks with a full key compare,
** so a large key hashes a head+tail window instead of all of it. */
static SQLITE_INLINE u32 prollyMutMapHashKey(const u8 *pKey, int nKey, u64 keyPrefix){
  u64 h;
  if( nKey <= 0 ) return 0;
  h = keyPrefix ^ ((u64)(u32)nKey * 0x9e3779b97f4a7c15ULL);
  if( nKey > 8 ){
    int i, nHead = nKey <= 128 ? nKey : 64;
    for(i = 8; i + 8 <= nHead; i += 8){
      h = prollyMutMapHashMix(h, prollyMutMapLoadU64(pKey + i));
    }
    if( nKey <= 128 ){
      if( i < nKey ) h = prollyMutMapHashMix(h, prollyMutMapLoadU64(pKey + nKey - 8));
    }else{
      const u8 *pTail = pKey + nKey - 64;
      for(i = 0; i < 64; i += 8) h = prollyMutMapHashMix(h, prollyMutMapLoadU64(pTail + i));
    }
  }
  h ^= h >> 30;
  h *= 0xbf58476d1ce4e5b9ULL;
  h ^= h >> 27;
  h *= 0x94d049bb133111ebULL;
  return (u32)(h ^ (h >> 31));
}

/* Byte length of the first nPrefixField SortKey fields in pKey[0..nKey),
** or -1 if malformed / shorter than nPrefixField fields. */
static SQLITE_INLINE int prollyMutMapSortKeyPrefixLen(
  const u8 *pKey, int nKey, int nPrefixField
){
  int pos = 0, f;
  if( !pKey || nKey<=0 || nPrefixField<=0 ) return -1;
  if( nPrefixField==1 && pKey[0]==SORTKEY_NUM && nKey>=9 ){
    if( nKey==9
     || (pKey[9]!=0x01 && pKey[9]!=0x80 && pKey[9]!=SORTKEY_NUM_DESC_END) ){
      return 9;
    }
  }
  for(f=0; f<nPrefixField; f++){
    u8 b, tag;
    int desc;
    if( pos>=nKey ) return -1;
    b = pKey[pos];
    desc = (b >= 0x80);
    tag = desc ? (u8)~b : b;
    if( tag==SORTKEY_NULL ){
      pos += 1;
    }else if( tag==SORTKEY_NUM ){
      if( pos+9>nKey ) return -1;
      if( !desc ){
        if( pos+18<=nKey && (pKey[pos+9]==0x01 || pKey[pos+9]==0x80) ) pos += 18;
        else if( pos+10<=nKey && pKey[pos+9]==SORTKEY_NUM_DESC_END ) pos += 10;
        else pos += 9;
      }else{
        if( pos+10<=nKey && pKey[pos+9]==(u8)~SORTKEY_NUM_DESC_END ) pos += 10;
        else if( pos+18<=nKey
              && (pKey[pos+9]==(u8)~0x01 || pKey[pos+9]==(u8)~0x80) ) pos += 18;
        else pos += 9;
      }
    }else if( tag==SORTKEY_TEXT || tag==SORTKEY_BLOB ){
      const u8 zero = desc ? 0xFF : 0x00;
      const u8 esc = desc ? 0xFE : 0x01;
      pos++;
      for(;;){
        const u8 *pZ;
        if( pos>=nKey ) return -1;
        pZ = sortKeyFindZeroOrFF(pKey + pos, pKey + nKey, desc);
        if( !pZ ) return -1;
        pos = (int)(pZ - pKey);
        if( pos+1>=nKey ) return -1;
        if( pKey[pos+1]==zero ){ pos += 2; break; }
        if( pKey[pos+1]!=esc ) return -1;
        pos += 2;
      }
    }else{
      return -1;
    }
  }
  return pos;
}

int prollyMutMapFindScanRc(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
);

int prollyMutMapFindPrefixRc(
  ProllyMutMap *mm,
  const u8 *pPrefix, int nPrefix, int nPrefixField,
  ProllyMutMapEntry **ppEntry, int *pHandled
);

int prollyMutMapResolveSortedPos(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  int *pIdx, int *pFound
);

int prollyMutMapEntryAt(ProllyMutMap *mm, int idx, ProllyMutMapEntry **ppEntry);

int prollyMutMapOrderIndexFromEntry(ProllyMutMap *mm, ProllyMutMapEntry *pEntry);

int prollyMutMapCount(ProllyMutMap *mm);
i64 prollyMutMapBytes(ProllyMutMap *mm);

int prollyMutMapIsEmpty(ProllyMutMap *mm);

struct ProllyMutMapIter {
  ProllyMutMap *pMap;
  int idx;
  int iBlk;
  int iOff;
  int iBlkStart;
  u32 iterGen;
};

int prollyMutMapEnsureOrder(ProllyMutMap *mm);
int prollyMutMapSortSubset(ProllyMutMap *mm, int *aPhys, int n);

/* Iterator init materializes sort order; on OOM the iterator is past-end. */
int prollyMutMapIterFirst(ProllyMutMapIter *it, ProllyMutMap *mm);

void prollyMutMapIterNext(ProllyMutMapIter *it);

int prollyMutMapIterValid(ProllyMutMapIter *it);

ProllyMutMapEntry *prollyMutMapIterEntry(ProllyMutMapIter *it);

int prollyMutMapIterSeek(ProllyMutMapIter *it, ProllyMutMap *mm,
                         const u8 *pKey, int nKey, i64 intKey);

int prollyMutMapIterLast(ProllyMutMapIter *it, ProllyMutMap *mm);

void prollyMutMapPushSavepoint(ProllyMutMap *mm, int level);
int  prollyMutMapRollbackToSavepoint(ProllyMutMap *mm, int level);
void prollyMutMapReleaseSavepoint(ProllyMutMap *mm, int level);

void prollyMutMapClear(ProllyMutMap *mm);

void prollyMutMapFree(ProllyMutMap *mm);

#endif
