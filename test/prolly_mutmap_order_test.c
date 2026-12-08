#include "prolly_mutmap.h"
#include "prolly_node.h"
#include "lib/c_test_common.h"

typedef struct TestKey {
  u8 key[256];
  int nKey;
  int value;
} TestKey;

static sqlite3_mem_methods oomOrigAlloc;
static int oomFailCountdown;

static int oomShouldFail(void){
  if( oomFailCountdown<=0 ) return 0;
  oomFailCountdown--;
  return oomFailCountdown==0;
}

static void *oomMalloc(int n){
  if( oomShouldFail() ) return 0;
  return oomOrigAlloc.xMalloc(n);
}

static void *oomRealloc(void *p, int n){
  if( oomShouldFail() ) return 0;
  return oomOrigAlloc.xRealloc(p, n);
}

static int keyCmp(const void *a, const void *b){
  const TestKey *ka = a;
  const TestKey *kb = b;
  int c = memcmp(ka->key, kb->key, MIN(ka->nKey, kb->nKey));
  return c ? c : ka->nKey-kb->nKey;
}

static i64 intKey(ProllyMutMap *mm, const TestKey *k){
  return mm->isIntKey ? prollyDecodeIntKey(k->key) : 0;
}

static void verify(ProllyMutMap *mm, TestKey *keys, int n, int edited){
  ProllyMutMapIter it;
  int i;
  if( !check("sort map", prollyMutMapIterFirst(&it, mm)==SQLITE_OK) ) return;
  for(i=0; i<n; i++){
    ProllyMutMapEntry *e;
    int deleted = edited && i%3==0;
    int value = edited && i%3!=0 && i%5==0 ? -1 : keys[i].value;
    if( !check("iterator valid", prollyMutMapIterValid(&it)) ) break;
    e = prollyMutMapIterEntry(&it);
    check("iteration matches bytewise oracle",
          e->nKey==keys[i].nKey
          && (e->nKey==0 || memcmp(e->pKey, keys[i].key, e->nKey)==0));
    check("operation survives sorting",
          e->op==(deleted ? PROLLY_EDIT_DELETE : PROLLY_EDIT_INSERT));
    if( !deleted ){
      check("value survives sorting",
            e->nVal==sizeof(value) && memcmp(e->pVal, &value, sizeof(value))==0);
    }
    e = 0;
    check("lookup succeeds", prollyMutMapFindRc(mm, keys[i].key,
          keys[i].nKey, intKey(mm, &keys[i]), &e)==SQLITE_OK);
    check("lookup matches iteration", e==prollyMutMapIterEntry(&it));
    prollyMutMapIterNext(&it);
  }
  check("iterator exhausted", !prollyMutMapIterValid(&it));
}

static void testOrder(int nPrefix, int nKeys, int wide, int isInt){
  TestKey keys[1024];
  ProllyMutMap mm;
  int order[1024];
  int n = nKeys;
  unsigned state = 42;
  int i;
  memset(keys, 0, sizeof(keys));
  prollyMutMapInitMode(&mm, isInt, 0);
  for(i=0; i<nKeys; i++){
    TestKey *k = &keys[i];
    u32 x = wide ? (u32)(i+1)*2654435761u : (u32)(i+1);
    k->value = i;
    if( isInt ){
      i64 v = ((i64)(x & 0x7fffffff) << 32) | (u32)(x*97u);
      if( i%2 ) v = -v;
      if( i==0 ) v = SMALLEST_INT64;
      if( i==1 ) v = LARGEST_INT64;
      if( i==2 ) v = 0;
      prollyEncodeIntKey(v, k->key);
      k->nKey = 8;
    }else{
      k->key[nPrefix] = (u8)(x >> 24);
      k->key[nPrefix+1] = (u8)(x >> 16);
      k->key[nPrefix+2] = (u8)(x >> 8);
      k->key[nPrefix+3] = (u8)x;
      k->nKey = nPrefix==128 ? sizeof(k->key) : nPrefix+4+i%3;
    }
  }
  if( !isInt ){
    for(i=0; i<nPrefix+4; i++){
      keys[n].nKey = i;
      keys[n].value = n;
      n++;
    }
  }
  for(i=0; i<n; i++) order[i] = i;
  for(i=n-1; i>0; i--){
    int j, tmp;
    state = state*1664525u + 1013904223u;
    j = (int)(state % (unsigned)(i+1));
    tmp = order[i]; order[i] = order[j]; order[j] = tmp;
  }
  for(i=0; i<n; i++){
    TestKey *k = &keys[order[i]];
    ProllyMutMapEntry *e = 0;
    check("insert shuffled key", prollyMutMapInsertGetEntry(&mm, k->key, k->nKey,
          intKey(&mm, k), (const u8*)&k->value, sizeof(k->value), &e)==SQLITE_OK);
    check("insert returns stored entry", e && e->nKey==k->nKey
          && (e->nKey==0 || memcmp(e->pKey, k->key, e->nKey)==0)
          && e->nVal==sizeof(k->value)
          && memcmp(e->pVal, &k->value, sizeof(k->value))==0);
  }
  qsort(keys, n, sizeof(keys[0]), keyCmp);
  check("distinct keys retained", prollyMutMapCount(&mm)==n);
  verify(&mm, keys, n, 0);
  prollyMutMapPushSavepoint(&mm, 1);
  for(i=n-1; i>=0; i--){
    TestKey *k = &keys[i];
    if( i%3==0 ){
      check("delete key", prollyMutMapDelete(&mm, k->key, k->nKey,
            intKey(&mm, k))==SQLITE_OK);
    }else if( i%5==0 ){
      int value = -1;
      ProllyMutMapEntry *e = 0;
      check("replace key", prollyMutMapInsertGetEntry(&mm, k->key, k->nKey,
            intKey(&mm, k), (const u8*)&value, sizeof(value), &e)==SQLITE_OK);
      check("replacement returns stored entry", e && e->op==PROLLY_EDIT_INSERT
            && e->nVal==sizeof(value) && memcmp(e->pVal, &value, sizeof(value))==0);
    }
  }
  verify(&mm, keys, n, 1);
  check("rollback edits", prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  verify(&mm, keys, n, 0);
  prollyMutMapFree(&mm);
}

static void testWritePhases(int isInt){
  ProllyMutMap mm;
  TestKey keys[768];
  int phase, i;
  prollyMutMapInitMode(&mm, isInt, 0);
  for(phase=0; phase<3; phase++){
    if( phase==1 ) prollyMutMapPushSavepoint(&mm, 1);
    for(i=0; i<256; i++){
      int value = phase*256 + (i%2 ? 255-i/2 : i/2);
      TestKey *k = &keys[phase*256+i];
      memset(k, 0, sizeof(*k));
      prollyEncodeIntKey(value, k->key);
      k->nKey = 8;
      k->value = value;
      check("insert after ordered scan", prollyMutMapInsert(&mm,
            k->key, k->nKey, intKey(&mm, k),
            (const u8*)&value, sizeof(value))==SQLITE_OK);
    }
    qsort(keys, (phase+1)*256, sizeof(keys[0]), keyCmp);
    verify(&mm, keys, (phase+1)*256, 0);
  }
  check("rollback write phases", prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  verify(&mm, keys, 256, 0);
  prollyMutMapFree(&mm);
}

static void testReinsertDeleteOom(void){
  sqlite3_mem_methods methods;
  sqlite3_int64 nBefore;
  u8 bigVal[128];
  u8 smallVal[4] = {1, 2, 3, 4};
  u8 otherVal[4] = {9, 8, 7, 6};
  ProllyMutMap mm;
  ProllyMutMapEntry *e;
  ProllyMutMapEntry *out;
  int rc;
  int bornBefore;
  int undoBefore;

  memset(bigVal, 0xab, sizeof(bigVal));
  check("get oom allocator",
        sqlite3_config(SQLITE_CONFIG_GETMALLOC, &oomOrigAlloc)==SQLITE_OK);
  methods = oomOrigAlloc;
  methods.xMalloc = oomMalloc;
  methods.xRealloc = oomRealloc;
  check("install oom allocator",
        sqlite3_config(SQLITE_CONFIG_MALLOC, &methods)==SQLITE_OK);
  check("init oom allocator", sqlite3_initialize()==SQLITE_OK);
  nBefore = sqlite3_memory_used();

  prollyMutMapInit(&mm, 1);

  check("delete key 1 without savepoint",
        prollyMutMapDelete(&mm, 0, 0, 1)==SQLITE_OK);
  check("delete key 2 without savepoint",
        prollyMutMapDelete(&mm, 0, 0, 2)==SQLITE_OK);
  check("delete key 3 without savepoint",
        prollyMutMapDelete(&mm, 0, 0, 3)==SQLITE_OK);

  e = 0;
  check("find deleted key 1", prollyMutMapFindRc(&mm, 0, 0, 1, &e)==SQLITE_OK && e);
  bornBefore = e->bornAt;
  out = (ProllyMutMapEntry*)1;
  oomFailCountdown = 1;
  rc = prollyMutMapInsertGetEntry(&mm, 0, 0, 1, bigVal, sizeof(bigVal), &out);
  oomFailCountdown = 0;
  check("reinsert InsertGetEntry OOM returns NOMEM", rc==SQLITE_NOMEM);
  check("reinsert InsertGetEntry OOM clears ppEntry", out==0);
  check("reinsert InsertGetEntry OOM keeps DELETE",
        e->op==PROLLY_EDIT_DELETE && e->nVal==0 && e->nZeroTail==0
        && e->bornAt==bornBefore);

  e = 0;
  check("find deleted key 2", prollyMutMapFindRc(&mm, 0, 0, 2, &e)==SQLITE_OK && e);
  bornBefore = e->bornAt;
  oomFailCountdown = 1;
  rc = prollyMutMapInsertZeroTail(&mm, 2, bigVal, sizeof(bigVal), 64);
  oomFailCountdown = 0;
  check("reinsert InsertZeroTail OOM returns NOMEM", rc==SQLITE_NOMEM);
  check("reinsert InsertZeroTail OOM keeps DELETE",
        e->op==PROLLY_EDIT_DELETE && e->nVal==0 && e->nZeroTail==0
        && e->bornAt==bornBefore);

  e = 0;
  check("find deleted key 3", prollyMutMapFindRc(&mm, 0, 0, 3, &e)==SQLITE_OK && e);
  bornBefore = e->bornAt;
  oomFailCountdown = 1;
  rc = prollyMutMapReplaceEntry(&mm, e, bigVal, sizeof(bigVal));
  oomFailCountdown = 0;
  check("reinsert ReplaceEntry OOM returns NOMEM", rc==SQLITE_NOMEM);
  check("reinsert ReplaceEntry OOM keeps DELETE",
        e->op==PROLLY_EDIT_DELETE && e->nVal==0 && e->nZeroTail==0
        && e->bornAt==bornBefore);

  check("insert key 4 for savepoint undo warm-up",
        prollyMutMapInsert(&mm, 0, 0, 4, smallVal, sizeof(smallVal))==SQLITE_OK);
  check("insert key 5 for live replace OOM",
        prollyMutMapInsert(&mm, 0, 0, 5, smallVal, sizeof(smallVal))==SQLITE_OK);

  prollyMutMapPushSavepoint(&mm, 1);
  check("warm undo array via key 4",
        prollyMutMapInsert(&mm, 0, 0, 4, otherVal, sizeof(otherVal))==SQLITE_OK);
  undoBefore = mm.nUndo;
  check("undo array warmed", undoBefore==1 && mm.nUndoAlloc>undoBefore);

  e = 0;
  check("find deleted key 1 in savepoint",
        prollyMutMapFindRc(&mm, 0, 0, 1, &e)==SQLITE_OK && e);
  bornBefore = e->bornAt;
  out = (ProllyMutMapEntry*)1;
  oomFailCountdown = 1;
  rc = prollyMutMapInsertGetEntry(&mm, 0, 0, 1, bigVal, sizeof(bigVal), &out);
  oomFailCountdown = 0;
  check("sp reinsert InsertGetEntry OOM returns NOMEM", rc==SQLITE_NOMEM);
  check("sp reinsert InsertGetEntry OOM clears ppEntry", out==0);
  check("sp reinsert InsertGetEntry OOM keeps DELETE and undo count",
        e->op==PROLLY_EDIT_DELETE && e->nVal==0 && e->nZeroTail==0
        && e->bornAt==bornBefore && mm.nUndo==undoBefore);

  e = 0;
  check("find deleted key 2 in savepoint",
        prollyMutMapFindRc(&mm, 0, 0, 2, &e)==SQLITE_OK && e);
  bornBefore = e->bornAt;
  oomFailCountdown = 1;
  rc = prollyMutMapInsertZeroTail(&mm, 2, bigVal, sizeof(bigVal), 64);
  oomFailCountdown = 0;
  check("sp reinsert InsertZeroTail OOM returns NOMEM", rc==SQLITE_NOMEM);
  check("sp reinsert InsertZeroTail OOM keeps DELETE and undo count",
        e->op==PROLLY_EDIT_DELETE && e->nVal==0 && e->nZeroTail==0
        && e->bornAt==bornBefore && mm.nUndo==undoBefore);

  e = 0;
  check("find deleted key 3 in savepoint",
        prollyMutMapFindRc(&mm, 0, 0, 3, &e)==SQLITE_OK && e);
  bornBefore = e->bornAt;
  oomFailCountdown = 1;
  rc = prollyMutMapReplaceEntry(&mm, e, bigVal, sizeof(bigVal));
  oomFailCountdown = 0;
  check("sp reinsert ReplaceEntry OOM returns NOMEM", rc==SQLITE_NOMEM);
  check("sp reinsert ReplaceEntry OOM keeps DELETE and undo count",
        e->op==PROLLY_EDIT_DELETE && e->nVal==0 && e->nZeroTail==0
        && e->bornAt==bornBefore && mm.nUndo==undoBefore);

  e = 0;
  check("find live key 5 in savepoint",
        prollyMutMapFindRc(&mm, 0, 0, 5, &e)==SQLITE_OK && e);
  bornBefore = e->bornAt;
  oomFailCountdown = 2;
  rc = prollyMutMapInsertGetEntry(&mm, 0, 0, 5, bigVal, sizeof(bigVal), &out);
  oomFailCountdown = 0;
  check("sp replace live key OOM returns NOMEM", rc==SQLITE_NOMEM);
  check("sp replace live key OOM preserves value and pops undo",
        e->op==PROLLY_EDIT_INSERT && e->nVal==sizeof(smallVal)
        && memcmp(e->pVal, smallVal, sizeof(smallVal))==0
        && e->bornAt==bornBefore && mm.nUndo==undoBefore);

  check("rollback savepoint after OOM",
        prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  check("undo log empty after rollback", mm.nUndo==0);

  e = 0;
  check("key 1 still DELETE after rollback",
        prollyMutMapFindRc(&mm, 0, 0, 1, &e)==SQLITE_OK
        && e && e->op==PROLLY_EDIT_DELETE && e->nVal==0);
  check("key 4 restored after rollback",
        prollyMutMapFindRc(&mm, 0, 0, 4, &e)==SQLITE_OK
        && e && e->op==PROLLY_EDIT_INSERT && e->nVal==sizeof(smallVal)
        && memcmp(e->pVal, smallVal, sizeof(smallVal))==0);

  check("reinsert key 1 succeeds after OOM clears",
        prollyMutMapInsert(&mm, 0, 0, 1, bigVal, sizeof(bigVal))==SQLITE_OK);
  check("key 1 is INSERT with full value",
        prollyMutMapFindRc(&mm, 0, 0, 1, &e)==SQLITE_OK
        && e && e->op==PROLLY_EDIT_INSERT && e->nVal==sizeof(bigVal)
        && memcmp(e->pVal, bigVal, sizeof(bigVal))==0);

  prollyMutMapFree(&mm);

  /* OOM during identity-order materialization (aOrder and aPos) must propagate
  ** SQLITE_NOMEM cleanly and leave the map intact for retry. */
  {
    int failStep;
    for(failStep = 1; failStep <= 2; failStep++){
      prollyMutMapInitMode(&mm, 1, 0);
      check("id-oom seed 10", prollyMutMapDelete(&mm, 0, 0, 10)==SQLITE_OK);
      check("id-oom seed 20", prollyMutMapDelete(&mm, 0, 0, 20)==SQLITE_OK);
      check("id-oom ensureOrder identity",
            prollyMutMapEnsureOrder(&mm)==SQLITE_OK
            && mm.orderIdentity==1 && mm.orderDirty==0 && mm.aOrder==0);
      oomFailCountdown = failStep;
      rc = prollyMutMapInsert(&mm, 0, 0, 5, smallVal, sizeof(smallVal));
      oomFailCountdown = 0;
      check("id-oom propagates NOMEM", rc==SQLITE_NOMEM);
      check("id-oom preserves entry count and identity",
            mm.nEntries==2 && mm.orderIdentity==1 && mm.orderDirty==0);
      check("id-oom retry succeeds",
            prollyMutMapInsert(&mm, 0, 0, 5, smallVal, sizeof(smallVal))==SQLITE_OK);
      check("id-oom post-retry ordered",
            mm.nEntries==3 && mm.orderIdentity==0 && mm.orderDirty==0);
      prollyMutMapFree(&mm);
    }
  }

  check("oom test releases all allocations", sqlite3_memory_used()==nBefore);
  check("shutdown oom allocator", sqlite3_shutdown()==SQLITE_OK);
  check("restore oom allocator",
        sqlite3_config(SQLITE_CONFIG_MALLOC, &oomOrigAlloc)==SQLITE_OK);
}

static void testHashGrowthThresholds(void){
  ProllyMutMap mm;
  int i;
  prollyMutMapInitMode(&mm, 1, 0);
  /* Insert keys in descending order so appendSorted becomes 0 and the hash
  ** table is created on the second insert (nHashAlloc == 32). */
  for(i=0; i<130; i++){
    i64 k = 1000 - i;
    int v = i;
    check("hash growth insert succeeds",
          prollyMutMapInsert(&mm, 0, 0, k, (const u8*)&v, sizeof(v))==SQLITE_OK);
    if( mm.nEntries==8 ){
      check("hash table deferred up to 8 entries", mm.nHashAlloc==0);
    }else if( mm.nEntries==9 ){
      check("hash table initialized at 32", mm.nHashAlloc==32);
    }else if( mm.nEntries==16 ){
      check("hash table stays 32 at 16 entries", mm.nHashAlloc==32);
    }else if( mm.nEntries==17 ){
      check("hash table grows immediately to 64 at 17 entries", mm.nHashAlloc==64);
    }else if( mm.nEntries==32 ){
      check("hash table stays 64 at 32 entries", mm.nHashAlloc==64);
    }else if( mm.nEntries==33 ){
      check("hash table grows immediately to 128 at 33 entries", mm.nHashAlloc==128);
    }else if( mm.nEntries==64 ){
      check("hash table stays 128 at 64 entries", mm.nHashAlloc==128);
    }else if( mm.nEntries==65 ){
      check("hash table grows immediately to 256 at 65 entries", mm.nHashAlloc==256);
    }else if( mm.nEntries==128 ){
      check("hash table stays 256 at 128 entries", mm.nHashAlloc==256);
    }else if( mm.nEntries==129 ){
      check("hash table grows immediately to 512 at 129 entries", mm.nHashAlloc==512);
    }
  }
  for(i=0; i<130; i++){
    ProllyMutMapEntry *e = 0;
    check("hash growth lookup succeeds",
          prollyMutMapFindRc(&mm, 0, 0, 1000 - i, &e)==SQLITE_OK
          && e && e->nVal==sizeof(i) && memcmp(e->pVal, &i, sizeof(i))==0);
  }
  prollyMutMapFree(&mm);
}

static void testOverflowBounds(void){
  ProllyMutMap mm;
  u8 val[4] = {1, 2, 3, 4};
  u8 val2[4] = {5, 6, 7, 8};
  int rc;

  /* 1. ensureCapacity: nNew * sizeof(ProllyMutMapEntry) overflow */
  prollyMutMapInitMode(&mm, 1, 0);
  mm.nAlloc = (int)((i64)0x7fffffff / (i64)sizeof(ProllyMutMapEntry));
  mm.nEntries = mm.nAlloc;
  rc = prollyMutMapInsertAbsentGetEntry(&mm, 0, 0, 1, val, sizeof(val), 0);
  check("ensureCapacity rejects entry-size overflow", rc==SQLITE_NOMEM);
  mm.nAlloc = 0x40000000;
  mm.nEntries = mm.nAlloc;
  rc = prollyMutMapInsertAbsentGetEntry(&mm, 0, 0, 1, val, sizeof(val), 0);
  check("ensureCapacity rejects 32-bit doubling overflow", rc==SQLITE_NOMEM);
  mm.nEntries = 0;
  mm.nAlloc = 0;
  prollyMutMapFree(&mm);

  /* 2. rebuildHash: nHash * sizeof(int) overflow (both minHash>maxHash and doubling) */
  prollyMutMapInitMode(&mm, 1, 0);
  mm.appendSorted = 0;
  mm.nAlloc = 0x40000000;
  mm.nEntries = (int)((i64)0x7fffffff / (i64)sizeof(int) / 2);
  rc = prollyMutMapInsertAbsentGetEntry(&mm, 0, 0, 1, val, sizeof(val), 0);
  check("rebuildHash rejects minHash overflow", rc==SQLITE_NOMEM);
  mm.nEntries = 1 << 27; /* minHash = 2^28 + 2 -> next pow2 is 2^29 > maxHash */
  rc = prollyMutMapInsertAbsentGetEntry(&mm, 0, 0, 1, val, sizeof(val), 0);
  check("rebuildHash rejects power-of-2 doubling overflow", rc==SQLITE_NOMEM);
  mm.nEntries = 0;
  mm.nAlloc = 0;
  prollyMutMapFree(&mm);

  /* 3. mutmapSortOrder: both non-radix (<128) and radix (>=128) paths */
  prollyMutMapInitMode(&mm, 1, 0);
  mm.appendSorted = 0;
  mm.orderDirty = 1;
  mm.nEntries = 2;
  mm.nAlloc = (int)((i64)0x7fffffff / 16) + 1;
  rc = prollyMutMapEnsureOrder(&mm);
  check("mutmapSortOrder rejects non-radix overflow", rc==SQLITE_NOMEM);
  mm.nEntries = 128;
  mm.nAlloc = (int)((i64)0x7fffffff / 32) + 1;
  rc = prollyMutMapEnsureOrder(&mm);
  check("mutmapSortOrder rejects radix overflow", rc==SQLITE_NOMEM);
  mm.nEntries = 0;
  mm.nAlloc = 0;
  prollyMutMapFree(&mm);

  /* 4. appendUndoRec: nNew * sizeof(ProllyMutMapUndoRec) overflow */
  prollyMutMapInit(&mm, 1);
  check("undo overflow setup insert",
        prollyMutMapInsert(&mm, 0, 0, 1, val, sizeof(val))==SQLITE_OK);
  prollyMutMapPushSavepoint(&mm, 1);
  mm.nUndoAlloc = (int)((i64)0x7fffffff / (i64)sizeof(ProllyMutMapUndoRec));
  mm.nUndo = mm.nUndoAlloc;
  rc = prollyMutMapInsert(&mm, 0, 0, 1, val2, sizeof(val2));
  check("appendUndoRec rejects undo-size overflow", rc==SQLITE_NOMEM);
  mm.nUndoAlloc = 0x40000000;
  mm.nUndo = mm.nUndoAlloc;
  rc = prollyMutMapInsert(&mm, 0, 0, 1, val2, sizeof(val2));
  check("appendUndoRec rejects 32-bit doubling overflow", rc==SQLITE_NOMEM);
  mm.nUndo = 0;
  mm.nUndoAlloc = 0;
  prollyMutMapFree(&mm);

  /* 5. arenaAlloc: oversized first block (nSize > INT_MAX/2) must clamp to
  ** MUTMAP_ARENA_MAX (262144) instead of overflowing signed 32-bit int. */
  {
    typedef struct TestMutMapBlock {
      void *pNext;
      int nUsed;
      int nSize;
    } TestMutMapBlock;
    static const int aBigSizes[2] = { 0x40000000, 0x7fffffff };
    u8 firstVal[2048];
    u8 smallVal[128];
    u8 smallVal2[128];
    int si;

    memset(firstVal, 0x41, sizeof(firstVal));
    memset(smallVal, 0x42, sizeof(smallVal));
    memset(smallVal2, 0x43, sizeof(smallVal2));

    for(si=0; si<2; si++){
      TestMutMapBlock hdr;
      void *pOldHead;
      void *pNewHead;
      ProllyMutMapEntry *e = 0;

      prollyMutMapInit(&mm, 1);
      rc = prollyMutMapInsert(&mm, 0, 0, 1, firstVal, (int)sizeof(firstVal));
      check("arena_overflow_first_insert", rc==SQLITE_OK && mm.pArena!=0);
      pOldHead = mm.pArena;
      memcpy(&hdr, pOldHead, sizeof(hdr));
      check("arena_overflow_first_block_layout",
            hdr.pNext==0 && hdr.nUsed==(int)(8 + sizeof(firstVal))
            && hdr.nSize==16384);

      hdr.nUsed = aBigSizes[si];
      hdr.nSize = aBigSizes[si];
      memcpy(pOldHead, &hdr, sizeof(hdr));

      rc = prollyMutMapInsert(&mm, 0, 0, 2, smallVal, (int)sizeof(smallVal));
      check("arena_overflow_second_insert_ok", rc==SQLITE_OK);
      pNewHead = mm.pArena;
      check("arena_overflow_allocates_pooled_head", pNewHead!=0 && pNewHead!=pOldHead);
      if( pNewHead ){
        memcpy(&hdr, pNewHead, sizeof(hdr));
        check("arena_overflow_clamps_to_max_arena",
              hdr.pNext==pOldHead && hdr.nSize==262144
              && hdr.nUsed==(int)(8 + sizeof(smallVal)));
      }

      rc = prollyMutMapInsert(&mm, 0, 0, 3, smallVal2, (int)sizeof(smallVal2));
      check("arena_overflow_third_insert_reuses_pool",
            rc==SQLITE_OK && mm.pArena==pNewHead);
      if( mm.pArena ){
        memcpy(&hdr, mm.pArena, sizeof(hdr));
        check("arena_overflow_pool_used_advances",
              hdr.nUsed==(int)(16 + sizeof(smallVal) + sizeof(smallVal2)));
      }

      check("arena_overflow_find_key2",
            prollyMutMapFindRc(&mm, 0, 0, 2, &e)==SQLITE_OK
            && e && e->nVal==(int)sizeof(smallVal)
            && memcmp(e->pVal, smallVal, sizeof(smallVal))==0);
      check("arena_overflow_find_key3",
            prollyMutMapFindRc(&mm, 0, 0, 3, &e)==SQLITE_OK
            && e && e->nVal==(int)sizeof(smallVal2)
            && memcmp(e->pVal, smallVal2, sizeof(smallVal2))==0);

      prollyMutMapFree(&mm);
    }
  }
}

static void testLazyHashTransitionAndClear(void){
  static const int aLens[] = {0, 1, 3, 7, 8, 9, 15, 16, 39, 40, 41, 128, 129, 256};
  ProllyMutMap mm;
  sqlite3_int64 nMemBefore;
  u8 aKey[256];
  u8 aVal[64];
  int i;

  /* Ascending blob keys stay appendSorted with nHashAlloc == 0, then an
  ** out-of-order lookup materializes the hash table lazily for all lengths. */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=0; i<(int)(sizeof(aLens)/sizeof(aLens[0])); i++){
    int nKey = aLens[i];
    memset(aKey, 0x10 + i, (size_t)nKey);
    if( nKey>0 ) aKey[0] = (u8)(0x10 + i);
    memset(aVal, 0x80 + i, sizeof(aVal));
    check("lazy-hash ascending blob insert",
          prollyMutMapInsert(&mm, aKey, nKey, 0, aVal, 16)==SQLITE_OK);
  }
  check("ascending blob inserts defer hash table", mm.nHashAlloc==0);
  for(i=0; i<(int)(sizeof(aLens)/sizeof(aLens[0])); i++){
    ProllyMutMapEntry *e = 0;
    int nKey = aLens[i];
    memset(aKey, 0x10 + i, (size_t)nKey);
    if( nKey>0 ) aKey[0] = (u8)(0x10 + i);
    check("lazy-hash lookup finds pre-hash key",
          prollyMutMapFindRc(&mm, aKey, nKey, 0, &e)==SQLITE_OK
          && e && e->nKey==nKey && e->nVal==16
          && e->pVal[0]==(u8)(0x80 + i));
  }
  check("lazy-hash materialized table", mm.nHashAlloc>=32);
  prollyMutMapFree(&mm);

  /* Verify prollyMutMapClear releases heap-promoted values and handles
  ** arena-only clear without leaks. */
  nMemBefore = sqlite3_memory_used();
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=1; i<=64; i++){
    memset(aVal, i, 16);
    check("arena-only clear insert",
          prollyMutMapInsert(&mm, 0, 0, i, aVal, 16)==SQLITE_OK);
  }
  check("arena-only map has bHasValHeap==0", mm.bHasValHeap==0);
  prollyMutMapClear(&mm);
  check("arena-only clear resets count", prollyMutMapCount(&mm)==0);
  for(i=1; i<=32; i++){
    memset(aVal, i, 16);
    check("heap-promote setup insert",
          prollyMutMapInsert(&mm, 0, 0, i, aVal, 16)==SQLITE_OK);
    memset(aVal, i+1, sizeof(aVal));
    check("heap-promote replace",
          prollyMutMapInsert(&mm, 0, 0, i, aVal, (int)sizeof(aVal))==SQLITE_OK);
  }
  check("heap-promoted map sets bHasValHeap", mm.bHasValHeap==1);
  prollyMutMapClear(&mm);
  check("heap-promoted clear resets bHasValHeap", mm.bHasValHeap==0);
  prollyMutMapFree(&mm);
  check("lazy-hash and clear release all memory",
        sqlite3_memory_used()==nMemBefore);
}

static int countLiveInserts(ProllyMutMap *mm){
  int i, n = 0;
  for(i=0; i<mm->nEntries; i++){
    if( mm->aEntries[i].op==PROLLY_EDIT_INSERT ) n++;
  }
  return n;
}

static void testArenaPoolingAndOversize(void){
  typedef struct TestArenaHdr {
    struct TestArenaHdr *pNext;
    int nUsed;
    int nSize;
  } TestArenaHdr;
  ProllyMutMap mm;
  u8 row[1080];
  u8 *huge;
  int i, nBlocks = 0;
  TestArenaHdr *b;
  sqlite3_int64 nMemBefore = sqlite3_memory_used();

  memset(row, 0x5a, sizeof(row));
  huge = sqlite3_malloc(70000);
  check("alloc huge payload", huge!=0);
  if( !huge ) return;
  memset(huge, 0x7c, 70000);

  prollyMutMapInitMode(&mm, 1, 0);
  /* First insert is oversized (> MUTMAP_ARENA_MAX/4): must not pin pArena. */
  check("oversize first insert",
        prollyMutMapInsert(&mm, 0, 0, 1, huge, 70000)==SQLITE_OK);
  check("oversize goes to pBigArena", mm.pBigArena!=0 && mm.pArena==0);

  /* Next 600 inserts of 1080B must pool into growing blocks up to 262144. */
  for(i=2; i<=601; i++){
    row[0] = (u8)(i & 0xff);
    check("pooled 1080B insert",
          prollyMutMapInsert(&mm, 0, 0, i, row, (int)sizeof(row))==SQLITE_OK);
  }
  check("pooled arena head present", mm.pArena!=0);
  b = (TestArenaHdr*)mm.pArena;
  check("pooled arena grew to max 262144", b->nSize==262144);
  while( b ){
    nBlocks++;
    b = b->pNext;
  }
  check("600 x 1080B batched into <= 10 arena blocks", nBlocks<=10);

  /* Another oversized insert must not disturb pooled head. */
  {
    void *pHeadBefore = mm.pArena;
    check("second oversize insert",
          prollyMutMapInsert(&mm, 0, 0, 602, huge, 70000)==SQLITE_OK);
    check("second oversize leaves pArena head intact", mm.pArena==pHeadBefore);
  }
  prollyMutMapFree(&mm);
  sqlite3_free(huge);
  check("arena pooling frees all memory", sqlite3_memory_used()==nMemBefore);
}

static void testNInsertsAndLazyOrder(void){
  ProllyMutMap mm;
  ProllyMutMapEntry *e = 0;
  ProllyMutMapIter it;
  u8 v1[4] = {1, 2, 3, 4};
  u8 v2[4] = {5, 6, 7, 8};
  int i;

  /* 1. Lazy aOrder/aPos with append-sorted writes and identity iteration. */
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=1; i<=64; i++){
    if( i%2==0 ){
      check("lazy insert absent",
            prollyMutMapInsertAbsentGetEntry(&mm, 0, 0, i, v1, 4, &e)==SQLITE_OK
            && e && e->op==PROLLY_EDIT_INSERT);
    }else{
      check("lazy delete absent",
            prollyMutMapDeleteAbsentEntry(&mm, 0, 0, i, &e)==SQLITE_OK
            && e && e->op==PROLLY_EDIT_DELETE);
    }
    check("nInserts exact during build", mm.nInserts==countLiveInserts(&mm));
  }
  check("aOrder/aPos deferred while appendSorted",
        mm.aOrder==0 && mm.aPos==0 && mm.nOrderAlloc==0);
  check("ensureOrder uses orderIdentity without allocating aOrder",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK
        && mm.orderIdentity==1 && mm.aOrder==0 && mm.aPos==0);
  check("identity iter first", prollyMutMapIterFirst(&it, &mm)==SQLITE_OK);
  for(i=1; i<=64; i++){
    check("identity iter valid", prollyMutMapIterValid(&it));
    e = prollyMutMapIterEntry(&it);
    check("identity iter key", prollyMutMapEntryIntKey(e)==i);
    prollyMutMapIterNext(&it);
  }
  check("identity iter done", !prollyMutMapIterValid(&it));

  /* Savepoint: replace-over-delete, delete-over-insert, append new, rollback. */
  prollyMutMapPushSavepoint(&mm, 1);
  check("replace over delete",
        prollyMutMapInsert(&mm, 0, 0, 1, v2, 4)==SQLITE_OK);
  check("nInserts after replace-over-delete", mm.nInserts==33);
  check("delete over insert",
        prollyMutMapDelete(&mm, 0, 0, 2)==SQLITE_OK);
  check("nInserts after delete-over-insert", mm.nInserts==32);
  check("delete over delete no-op",
        prollyMutMapDelete(&mm, 0, 0, 3)==SQLITE_OK);
  check("nInserts after delete-over-delete", mm.nInserts==32);
  check("replace over insert no-op count",
        prollyMutMapInsert(&mm, 0, 0, 4, v2, 4)==SQLITE_OK);
  check("nInserts after replace-over-insert", mm.nInserts==32);
  check("append new insert in sp1",
        prollyMutMapInsert(&mm, 0, 0, 65, v1, 4)==SQLITE_OK);
  check("append new delete in sp1",
        prollyMutMapDelete(&mm, 0, 0, 66)==SQLITE_OK);
  check("nInserts after sp1 appends", mm.nInserts==33);
  check("still no aOrder/aPos allocated", mm.aOrder==0 && mm.aPos==0);

  /* Nested sp2 rollback with aPos==NULL. */
  prollyMutMapPushSavepoint(&mm, 2);
  check("sp2 out-of-order insert",
        prollyMutMapInsert(&mm, 0, 0, 0, v2, 4)==SQLITE_OK);
  check("sp2 delete key 1",
        prollyMutMapDelete(&mm, 0, 0, 1)==SQLITE_OK);
  check("sp2 nInserts exact", mm.nInserts==countLiveInserts(&mm));
  check("rollback sp2 with aPos==NULL",
        prollyMutMapRollbackToSavepoint(&mm, 2)==SQLITE_OK);
  check("post-sp2 nInserts exact",
        mm.nInserts==33 && mm.nInserts==countLiveInserts(&mm));

  /* Rollback sp1 -> restores original 32 inserts and 64 entries. */
  check("rollback sp1 with aPos==NULL",
        prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  check("post-sp1 count and nInserts exact",
        mm.nEntries==64 && mm.nInserts==32
        && mm.nInserts==countLiveInserts(&mm));

  /* Unsorted insert materializes aOrder/aPos lazily on ensureOrder. */
  check("unsorted insert",
        prollyMutMapInsert(&mm, 0, 0, -5, v1, 4)==SQLITE_OK);
  check("ensureOrder materializes aOrder/aPos when unsorted",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK
        && mm.orderIdentity==0 && mm.aOrder!=0 && mm.aPos!=0);
  check("unsorted nInserts exact", mm.nInserts==33);

  /* Clear resets nInserts and returns to lazy orderDirty state. */
  prollyMutMapClear(&mm);
  check("clear resets nInserts and orderDirty",
        mm.nEntries==0 && mm.nInserts==0 && mm.orderDirty==1
        && mm.orderIdentity==0 && mm.appendSorted==1);

  /* Reused map after clear uses orderIdentity again without writing aOrder. */
  for(i=10; i<=20; i++){
    check("post-clear ascending insert",
          prollyMutMapInsert(&mm, 0, 0, i, v1, 4)==SQLITE_OK);
  }
  check("post-clear ensureOrder uses orderIdentity",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK && mm.orderIdentity==1);
  check("post-clear iter first", prollyMutMapIterFirst(&it, &mm)==SQLITE_OK);
  for(i=10; i<=20; i++){
    e = prollyMutMapIterEntry(&it);
    check("post-clear iter key", prollyMutMapEntryIntKey(e)==i);
    prollyMutMapIterNext(&it);
  }
  prollyMutMapFree(&mm);
}

static void testIdentityOrderGapAndInlineStorage(void){
  ProllyMutMap mm;
  ProllyMutMapIter it;
  ProllyMutMapEntry *e = 0;
  sqlite3_int64 nMemBefore;
  u8 val[32];
  int i;

  /* 1. Small autocommit-sized map (<=4 entries, <=384B) uses zero heap memory
  ** while sorted or unordered without ensureOrder. */
  memset(val, 0x33, sizeof(val));
  nMemBefore = sqlite3_memory_used();
  prollyMutMapInitMode(&mm, 1, 0);
  check("inline small insert 1", prollyMutMapInsert(&mm, 0, 0, 10, val, 32)==SQLITE_OK);
  check("inline small insert 2", prollyMutMapInsert(&mm, 0, 0, 20, val, 32)==SQLITE_OK);
  check("inline small find hit",
        prollyMutMapFindRc(&mm, 0, 0, 10, &e)==SQLITE_OK && e && e->nVal==32);
  check("inline small find miss",
        prollyMutMapFindRc(&mm, 0, 0, 15, &e)==SQLITE_OK && e==0);
  check("inline small ensureOrder", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  check("inline small uses zero heap allocations",
        sqlite3_memory_used()==nMemBefore);
  /* Crossing inline capacity promotes cleanly to heap and releases cleanly. */
  for(i=3; i<=12; i++){
    check("inline promote insert",
          prollyMutMapInsert(&mm, 0, 0, i*7, val, 32)==SQLITE_OK);
  }
  check("promoted map lookup works",
        prollyMutMapFindRc(&mm, 0, 0, 20, &e)==SQLITE_OK && e && e->nVal==32);
  prollyMutMapFree(&mm);
  check("promoted map releases all memory", sqlite3_memory_used()==nMemBefore);

  /* 2. Sorted tombstones + interleaved scan updates materialize order in O(N)
  ** without marking orderDirty or allocating aHash. */
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=2; i<=2048; i+=2){
    check("sorted tombstone delete", prollyMutMapDelete(&mm, 0, 0, i)==SQLITE_OK);
  }
  check("tombstones stay orderIdentity",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK
        && mm.orderIdentity==1 && mm.orderDirty==0 && mm.nHashAlloc==0);
  for(i=1; i<=2047; i+=2){
    val[0] = (u8)(i & 0xff);
    check("interleaved scan insert",
          prollyMutMapInsert(&mm, 0, 0, i, val, 16)==SQLITE_OK);
  }
  check("interleaved inserts stay ordered without hash",
        mm.orderIdentity==0 && mm.orderDirty==0 && mm.nHashAlloc==0);
  check("interleaved iter first", prollyMutMapIterFirst(&it, &mm)==SQLITE_OK);
  for(i=1; i<=2048; i++){
    check("interleaved iter valid", prollyMutMapIterValid(&it));
    e = prollyMutMapIterEntry(&it);
    check("interleaved iter key", prollyMutMapEntryIntKey(e)==i);
    check("interleaved iter op",
          e->op == ((i&1) ? PROLLY_EDIT_INSERT : PROLLY_EDIT_DELETE));
    prollyMutMapIterNext(&it);
  }
  check("interleaved iter done", !prollyMutMapIterValid(&it));
  prollyMutMapFree(&mm);
  check("interleaved map releases all memory", sqlite3_memory_used()==nMemBefore);
}

int main(void){
  static const int prefixes[] = {0, 7, 8, 15, 16, 23, 24, 31, 32, 64, 128};
  int i, wide;
  testReinsertDeleteOom();
  sqlite3_initialize();
  testHashGrowthThresholds();
  testOverflowBounds();
  testLazyHashTransitionAndClear();
  testArenaPoolingAndOversize();
  testNInsertsAndLazyOrder();
  testIdentityOrderGapAndInlineStorage();
  testWritePhases(0);
  testWritePhases(1);
  check("empty keys compare equal", prollyKeyCmp(0, 0, 0, 0)==0);
  check("empty key sorts first", prollyKeyCmp(0, 0, (const u8*)"x", 1)<0);
  check("nonempty key sorts last", prollyKeyCmp((const u8*)"x", 1, 0, 0)>0);
  for(wide=0; wide<=1; wide++){
    for(i=0; i<(int)(sizeof(prefixes)/sizeof(prefixes[0])); i++){
      testOrder(prefixes[i], 512, wide, 0);
    }
    testOrder(0, 512, wide, 1);
    testOrder(0, 16, wide, 0);
    testOrder(0, 123, wide, 0);
    testOrder(0, 124, wide, 0);
  }
  sqlite3_shutdown();
  return dlTestSummary();
}
