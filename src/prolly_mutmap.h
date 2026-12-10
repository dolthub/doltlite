#ifndef SQLITE_PROLLY_MUTMAP_H
#define SQLITE_PROLLY_MUTMAP_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_stats.h"

#define PROLLY_EDIT_INSERT 1
#define PROLLY_EDIT_DELETE 2

typedef struct ProllyMutMap ProllyMutMap;
typedef struct ProllyMutMapEntry ProllyMutMapEntry;
typedef struct ProllyMutMapIter ProllyMutMapIter;
typedef struct ProllyMutMapBlock ProllyMutMapBlock;
typedef struct ProllyMutMapOrderBlock ProllyMutMapOrderBlock;

#define MUTMAP_INLINE_ENTRIES 4
#define MUTMAP_INLINE_ARENA 384
#define MUTMAP_ORDER_BLOCK_CAP 256
#define MUTMAP_VERIFY_TRACK_MAX 16

struct ProllyMutMapOrderBlock {
  u64 firstPrefix;
  int iStart;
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
  int nEntries;
  int nInserts;
  int nNeedVerify;
  int iFirstDel;
  int nAlloc;
  int nOrderBlocks;
  int nOrderBlockAlloc;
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
  u8 aInlineArena[MUTMAP_INLINE_ARENA];
};

static SQLITE_INLINE int prollyMutMapOrderPhys(const ProllyMutMap *mm, int idx){
  assert( idx>=0 && idx<mm->nEntries );
  if( mm->orderIdentity ) return idx;
  assert( mm->aOrder!=0 && mm->nOrderBlocks>0 );
  if( mm->nOrderBlocks==1 ){
    assert( idx<mm->aOrder[0].nCount );
    return mm->aOrder[0].aPhys[idx];
  }
  {
    const ProllyMutMapOrderBlock *aBlk = mm->aOrder;
    int lo = 0, hi = mm->nOrderBlocks - 1;
    while( lo < hi ){
      int mid = lo + ((hi - lo + 1) >> 1);
      if( aBlk[mid].iStart <= idx ){
        lo = mid;
      }else{
        hi = mid - 1;
      }
    }
    assert( idx>=aBlk[lo].iStart && idx<aBlk[lo].iStart+aBlk[lo].nCount );
    return aBlk[lo].aPhys[idx - aBlk[lo].iStart];
  }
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

int prollyMutMapFindScanRc(
  ProllyMutMap *mm,
  const u8 *pKey, int nKey, i64 intKey,
  ProllyMutMapEntry **ppEntry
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
