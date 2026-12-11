#include "prolly_mutmap.h"
#include "prolly_node.h"
#include "prolly_btree_int.h"
#include "prolly_chunker.h"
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

  /* OOM during identity-order materialization (aOrder dir and block 0)
  ** must propagate SQLITE_NOMEM cleanly and leave the map intact for retry. */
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

  /* Zero-copy heap-value undo OOM: transferring e->pVal to undo uses zero
  ** allocations, so failing alloc #1 hits replaceEntryValue and popUndoRec
  ** must restore e->pVal, nVal, nValAlloc, bValHeap, and mm->nBytes intact. */
  {
    u8 *pBig1 = (u8*)sqlite3_malloc(70000);
    u8 *pBig2 = (u8*)sqlite3_malloc(72000);
    check("alloc big payloads for undo oom", pBig1!=0 && pBig2!=0);
    if( pBig1 && pBig2 ){
      u8 *pOrigPtr;
      i64 nBytesBefore;
      memset(pBig1, 0x31, 70000);
      memset(pBig2, 0x42, 72000);
      prollyMutMapInitMode(&mm, 1, 0);
      check("zcopy-oom seed key 1",
            prollyMutMapInsert(&mm, 0, 0, 1, pBig1, 70000)==SQLITE_OK);
      check("zcopy-oom seed key 2",
            prollyMutMapInsert(&mm, 0, 0, 2, smallVal, sizeof(smallVal))==SQLITE_OK);
      prollyMutMapPushSavepoint(&mm, 1);
      /* Fail undo-array realloc before transfer touches entry 1. */
      e = 0;
      check("zcopy-oom find key 1",
            prollyMutMapFindRc(&mm, 0, 0, 1, &e)==SQLITE_OK && e && e->bValHeap==1);
      pOrigPtr = e->pVal;
      nBytesBefore = prollyMutMapBytes(&mm);
      oomFailCountdown = 1;
      rc = prollyMutMapInsert(&mm, 0, 0, 1, pBig2, 72000);
      oomFailCountdown = 0;
      check("zcopy-oom undo-array grow NOMEM", rc==SQLITE_NOMEM);
      check("zcopy-oom undo-array NOMEM preserves entry",
            e->pVal==pOrigPtr && e->nVal==70000 && e->nValAlloc==70000
            && e->bValHeap==1 && mm.nUndo==0
            && prollyMutMapBytes(&mm)==nBytesBefore);
      /* Warm undo array via key 2, then fail replaceEntryValue on key 1. */
      check("zcopy-oom warm undo array",
            prollyMutMapInsert(&mm, 0, 0, 2, otherVal, sizeof(otherVal))==SQLITE_OK);
      undoBefore = mm.nUndo;
      nBytesBefore = prollyMutMapBytes(&mm);
      oomFailCountdown = 1;
      rc = prollyMutMapInsertGetEntry(&mm, 0, 0, 1, pBig2, 72000, &out);
      oomFailCountdown = 0;
      check("zcopy-oom replace NOMEM", rc==SQLITE_NOMEM && out==0);
      check("zcopy-oom replace NOMEM restores transferred heap buffer",
            e->pVal==pOrigPtr && e->nVal==70000 && e->nValAlloc==70000
            && e->bValHeap==1 && mm.nUndo==undoBefore
            && prollyMutMapBytes(&mm)==nBytesBefore
            && memcmp(e->pVal, pBig1, 70000)==0);
      /* Fail copyEntryData large-value malloc on new key 3. */
      nBytesBefore = prollyMutMapBytes(&mm);
      oomFailCountdown = 1;
      rc = prollyMutMapInsert(&mm, 0, 0, 3, pBig2, 72000);
      oomFailCountdown = 0;
      check("zcopy-oom copyEntryData large value NOMEM", rc==SQLITE_NOMEM);
      check("zcopy-oom copyEntryData NOMEM preserves count and bytes",
            mm.nEntries==2 && prollyMutMapBytes(&mm)==nBytesBefore);
      prollyMutMapFree(&mm);
    }
    sqlite3_free(pBig1);
    sqlite3_free(pBig2);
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

  /* 3. mutmapSortOrder: radix overflow (sized by nEntries, not nAlloc) */
  prollyMutMapInitMode(&mm, 1, 0);
  mm.appendSorted = 0;
  mm.orderDirty = 1;
  mm.nEntries = (int)((i64)0x7fffffff / 32) + 1;
  mm.nAlloc = mm.nEntries;
  rc = prollyMutMapEnsureOrder(&mm);
  check("mutmapSortOrder rejects radix overflow", rc==SQLITE_NOMEM);
  rc = prollyMutMapSortSubset(&mm, 0, (int)((i64)0x7fffffff / 32) + 1);
  check("prollyMutMapSortSubset rejects radix overflow", rc==SQLITE_NOMEM);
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
  /* Oversized values (> MUTMAP_ARENA_MAX/4) go directly to heap so savepoint
  ** undo can transfer ownership zero-copy and never pin pArena. */
  check("oversize first insert",
        prollyMutMapInsert(&mm, 0, 0, 1, huge, 70000)==SQLITE_OK);
  check("oversize value goes to heap without pinning pArena",
        mm.bHasValHeap==1 && mm.pArena==0 && mm.pBigArena==0);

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

  /* Oversized blob keys (> MUTMAP_ARENA_MAX/4) still use pBigArena. */
  prollyMutMapInitMode(&mm, 0, 0);
  check("oversize blob key insert",
        prollyMutMapInsert(&mm, huge, 70000, 0, row, 16)==SQLITE_OK);
  check("oversize blob key goes to pBigArena", mm.pBigArena!=0 && mm.pArena==0);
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
  check("order blocks deferred while appendSorted",
        mm.aOrder==0 && mm.nOrderBlocks==0 && mm.nOrderBlockAlloc==0);
  check("ensureOrder uses orderIdentity without allocating blocks",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK
        && mm.orderIdentity==1 && mm.aOrder==0 && mm.nOrderBlocks==0);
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
  check("still no order blocks allocated", mm.aOrder==0 && mm.nOrderBlocks==0);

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

  /* Unsorted insert materializes order blocks lazily on ensureOrder. */
  check("unsorted insert",
        prollyMutMapInsert(&mm, 0, 0, -5, v1, 4)==SQLITE_OK);
  check("ensureOrder materializes blocks when unsorted",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK
        && mm.orderIdentity==0 && mm.aOrder!=0 && mm.nOrderBlocks>=1);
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

static void verifyBlockInvariants(const char *tag, const ProllyMutMap *mm){
  int b, expectStart = 0;
  if( mm->orderDirty || mm->orderIdentity ) return;
  if( mm->nEntries==0 ){
    check(tag, mm->nOrderBlocks==0);
    return;
  }
  check(tag, mm->nOrderBlocks>=1 && mm->aOrder!=0);
  for(b = 0; b < mm->nOrderBlocks; b++){
    const ProllyMutMapOrderBlock *pB = &mm->aOrder[b];
    int k;
    if( pB->iStart!=expectStart || pB->nCount<=0
     || pB->nCount>MUTMAP_ORDER_BLOCK_CAP || pB->aPhys==0
     || pB->firstPrefix!=mm->aEntries[pB->aPhys[0]].keyPrefix ){
      check(tag, 0);
      return;
    }
    for(k = 1; k < pB->nCount; k++){
      const ProllyMutMapEntry *a = &mm->aEntries[pB->aPhys[k-1]];
      const ProllyMutMapEntry *c = &mm->aEntries[pB->aPhys[k]];
      if( prollyKeyCmp(a->pKey, a->nKey, c->pKey, c->nKey)>=0 ){
        check(tag, 0);
        return;
      }
    }
    if( b>0 ){
      const ProllyMutMapOrderBlock *pPrev = &mm->aOrder[b-1];
      const ProllyMutMapEntry *a = &mm->aEntries[pPrev->aPhys[pPrev->nCount-1]];
      const ProllyMutMapEntry *c = &mm->aEntries[pB->aPhys[0]];
      if( prollyKeyCmp(a->pKey, a->nKey, c->pKey, c->nKey)>=0 ){
        check(tag, 0);
        return;
      }
    }
    expectStart += pB->nCount;
  }
  check(tag, expectStart==mm->nEntries);
}

static void testTwoLevelBlocksRandom50k(int isIntKey){
  enum { N = 50000 };
  ProllyMutMap mm;
  ProllyMutMapIter it;
  ProllyMutMapEntry *e = 0;
  int *order;
  u8 kbuf[16], vbuf[8];
  u32 rng = isIntKey ? 0x12345678u : 0x87654321u;
  int i, idx, found;

  order = (int*)sqlite3_malloc64((u64)N * sizeof(int));
  check("alloc 50k order", order!=0);
  if( !order ) return;
  for(i=0; i<N; i++) order[i] = i;
  for(i=N-1; i>0; i--){
    int j, tmp;
    rng = rng * 1664525u + 1013904223u;
    j = (int)(rng % (u32)(i + 1));
    tmp = order[i]; order[i] = order[j]; order[j] = tmp;
  }

  prollyMutMapInitMode(&mm, (u8)isIntKey, 0);
  for(i=0; i<N; i++){
    int k = order[i] * 2 + 10;
    int rc;
    memcpy(vbuf, &k, 4);
    memcpy(vbuf + 4, &i, 4);
    if( isIntKey ){
      rc = prollyMutMapResolveSortedPos(&mm, 0, 0, k, &idx, &found);
      if( rc!=SQLITE_OK || found!=0 ){ check("50k int resolve miss", 0); break; }
      rc = prollyMutMapInsert(&mm, 0, 0, k, vbuf, 8);
    }else{
      memset(kbuf, 0, sizeof(kbuf));
      kbuf[0] = (u8)((k >> 24) & 0xff); kbuf[1] = (u8)((k >> 16) & 0xff);
      kbuf[2] = (u8)((k >> 8) & 0xff);  kbuf[3] = (u8)(k & 0xff);
      kbuf[8] = (u8)(k & 0x7f);         kbuf[11] = (u8)((k >> 7) & 0xff);
      rc = prollyMutMapResolveSortedPos(&mm, kbuf, 12, 0, &idx, &found);
      if( rc!=SQLITE_OK || found!=0 ){ check("50k blob resolve miss", 0); break; }
      rc = prollyMutMapInsert(&mm, kbuf, 12, 0, vbuf, 8);
    }
    if( rc!=SQLITE_OK ){ check("50k insert ok", 0); break; }
  }
  check("50k count exact", mm.nEntries==N && mm.orderDirty==0 && mm.orderIdentity==0);
  check("50k split into many blocks", mm.nOrderBlocks>=150);
  verifyBlockInvariants("50k block invariants", &mm);

  /* Duplicate updates + deletes on random entries */
  for(i=0; i<200; i++){
    int k = (i * 251 % N) * 2 + 10;
    int nv = k + 777;
    if( isIntKey ){
      check("50k dup update", prollyMutMapInsert(&mm, 0, 0, k, (u8*)&nv, 4)==SQLITE_OK);
      if( i%2==0 ) check("50k del", prollyMutMapDelete(&mm, 0, 0, k)==SQLITE_OK);
    }else{
      memset(kbuf, 0, sizeof(kbuf));
      kbuf[0] = (u8)((k >> 24) & 0xff); kbuf[1] = (u8)((k >> 16) & 0xff);
      kbuf[2] = (u8)((k >> 8) & 0xff);  kbuf[3] = (u8)(k & 0xff);
      kbuf[8] = (u8)(k & 0x7f);         kbuf[11] = (u8)((k >> 7) & 0xff);
      check("50k blob dup update", prollyMutMapInsert(&mm, kbuf, 12, 0, (u8*)&nv, 4)==SQLITE_OK);
      if( i%2==0 ) check("50k blob del", prollyMutMapDelete(&mm, kbuf, 12, 0)==SQLITE_OK);
    }
  }
  check("50k count unchanged after updates/deletes", mm.nEntries==N);

  /* Forward iteration check across all 50,000 entries */
  check("50k iter first", prollyMutMapIterFirst(&it, &mm)==SQLITE_OK);
  for(i=0; i<N; i++){
    int want = i * 2 + 10;
    int got;
    if( !prollyMutMapIterValid(&it) ){ check("50k iter valid", 0); break; }
    e = prollyMutMapIterEntry(&it);
    if( isIntKey ){
      got = (int)prollyMutMapEntryIntKey(e);
    }else{
      got = ((int)e->pKey[0] << 24) | ((int)e->pKey[1] << 16)
          | ((int)e->pKey[2] << 8)  | (int)e->pKey[3];
    }
    if( got!=want ){ check("50k iter sorted exact", 0); break; }
    prollyMutMapIterNext(&it);
  }
  check("50k iter finished", i==N && !prollyMutMapIterValid(&it));

  /* Backward walk + IterLast + EntryAt + OrderIndexFromEntry + IterSeek */
  check("50k iter last", prollyMutMapIterLast(&it, &mm)==SQLITE_OK && prollyMutMapIterValid(&it));
  check("50k last idx", it.idx==N-1);
  for(i=0; i<100; i++){
    int pos = (i * 503) % N;
    int want = pos * 2 + 10;
    int got;
    check("50k entryAt", prollyMutMapEntryAt(&mm, pos, &e)==SQLITE_OK && e!=0);
    check("50k orderIdxFromEntry", prollyMutMapOrderIndexFromEntry(&mm, e)==pos);
    if( isIntKey ){
      got = (int)prollyMutMapEntryIntKey(e);
      check("50k seek exact", prollyMutMapIterSeek(&it, &mm, 0, 0, want)==SQLITE_OK
            && it.idx==pos && prollyMutMapIterEntry(&it)==e);
      check("50k seek upper", prollyMutMapIterSeek(&it, &mm, 0, 0, want+1)==SQLITE_OK
            && it.idx==pos+1);
    }else{
      got = ((int)e->pKey[0] << 24) | ((int)e->pKey[1] << 16)
          | ((int)e->pKey[2] << 8)  | (int)e->pKey[3];
      check("50k blob seek exact", prollyMutMapIterSeek(&it, &mm, e->pKey, e->nKey, 0)==SQLITE_OK
            && it.idx==pos && prollyMutMapIterEntry(&it)==e);
    }
    if( got!=want ){ check("50k entryAt value", 0); break; }
  }
  /* Seek before first and after last */
  if( isIntKey ){
    check("50k seek before first", prollyMutMapIterSeek(&it, &mm, 0, 0, 1)==SQLITE_OK
          && it.idx==0 && prollyMutMapEntryIntKey(prollyMutMapIterEntry(&it))==10);
    check("50k seek after last", prollyMutMapIterSeek(&it, &mm, 0, 0, N*2+100)==SQLITE_OK
          && !prollyMutMapIterValid(&it));
  }

  /* Seek at exact block boundaries (first and last of each block) */
  if( isIntKey ){
    int b;
    for(b=0; b<mm.nOrderBlocks; b++){
      const ProllyMutMapOrderBlock *pB = &mm.aOrder[b];
      i64 kFirst = prollyMutMapEntryIntKey(&mm.aEntries[pB->aPhys[0]]);
      i64 kLast = prollyMutMapEntryIntKey(&mm.aEntries[pB->aPhys[pB->nCount-1]]);
      check("50k seek blk first", prollyMutMapIterSeek(&it, &mm, 0, 0, kFirst)==SQLITE_OK
            && it.idx==pB->iStart && prollyMutMapEntryIntKey(prollyMutMapIterEntry(&it))==kFirst);
      check("50k seek blk after last", prollyMutMapIterSeek(&it, &mm, 0, 0, kLast+1)==SQLITE_OK
            && it.idx==pB->iStart + pB->nCount);
    }
  }

  prollyMutMapFree(&mm);
  sqlite3_free(order);
}

static void testTwoLevelBlocksOrderedAndKeepSorted(void){
  ProllyMutMap mm;
  ProllyMutMapIter it;
  ProllyMutMapEntry *e = 0;
  u8 v[8] = {1,2,3,4,5,6,7,8};
  int i, outIdx;

  /* 1. keepSorted=1 sequential right-edge appends across 4 full blocks (1030 entries) */
  prollyMutMapInitMode(&mm, 1, 1);
  for(i=0; i<1030; i++){
    check("ks seq append", prollyMutMapInsert(&mm, 0, 0, (i64)i * 10, v, 8)==SQLITE_OK);
  }
  check("ks right-edge block count", mm.nOrderBlocks==5);
  verifyBlockInvariants("ks seq invariants", &mm);

  /* 2. Insert into beginning, middle, and right-half of full blocks to hit all split paths */
  check("ks split pos==0", prollyMutMapInsert(&mm, 0, 0, -100, v, 8)==SQLITE_OK);
  check("ks split left half", prollyMutMapInsert(&mm, 0, 0, 55, v, 8)==SQLITE_OK);
  check("ks split right half", prollyMutMapInsert(&mm, 0, 0, 2600 + 2005, v, 8)==SQLITE_OK);
  check("ks split mid-block", prollyMutMapInsert(&mm, 0, 0, 5120 + 1285, v, 8)==SQLITE_OK);
  verifyBlockInvariants("ks split invariants", &mm);

  /* 3. prollyMutMapInsertAtOrderIdx on multi-block map */
  check("ks insertAtOrderIdx hit",
        prollyMutMapInsertAtOrderIdx(&mm, 0, 0, 0, -200, v, 8, &e, &outIdx)==SQLITE_OK
        && outIdx==0 && e!=0);
  check("ks insertAtOrderIdx miss fallback",
        prollyMutMapInsertAtOrderIdx(&mm, 0, 0, 0, 999999, v, 8, &e, &outIdx)==SQLITE_OK
        && e!=0);
  verifyBlockInvariants("ks insertAtOrderIdx invariants", &mm);

  /* 4. Direct it.idx mutation fallback in prollyMutMapIterEntry */
  check("ks iter first", prollyMutMapIterFirst(&it, &mm)==SQLITE_OK);
  it.idx = 500;
  e = prollyMutMapIterEntry(&it);
  check("ks iter direct idx mutation matches orderPhys",
        e==&mm.aEntries[prollyMutMapOrderPhys(&mm, 500)]);

  /* 5. Savepoint push/rollback on keepSorted=1 freeing empty blocks + partial blocks */
  prollyMutMapPushSavepoint(&mm, 1);
  for(i=0; i<600; i++){
    check("ks sp1 insert", prollyMutMapInsert(&mm, 0, 0, 2000000 + i, v, 8)==SQLITE_OK);
  }
  check("ks sp1 grew blocks", mm.nOrderBlocks>=7);
  check("ks sp1 rollback", prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  check("ks sp1 rollback count", mm.nEntries==1036);
  verifyBlockInvariants("ks sp1 rollback invariants", &mm);
  prollyMutMapFree(&mm);

  /* 6. keepSorted=0: identity -> multi-block materialize (>256 entries) -> rollback -> clear */
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=1; i<=600; i++){
    check("id multi append", prollyMutMapInsert(&mm, 0, 0, i*2, v, 8)==SQLITE_OK);
  }
  check("id multi ensureOrder identity",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK && mm.orderIdentity==1 && mm.nOrderBlocks==0);
  /* Out-of-order insert materializes 601 entries into multiple blocks */
  check("id multi materialize", prollyMutMapInsert(&mm, 0, 0, 1, v, 8)==SQLITE_OK);
  check("id multi materialized blocks", mm.orderIdentity==0 && mm.nOrderBlocks>=3);
  verifyBlockInvariants("id multi materialize invariants", &mm);

  /* Empty and 1-entry sortOrder when appendSorted==0 */
  prollyMutMapPushSavepoint(&mm, 1);
  prollyMutMapClear(&mm);
  mm.appendSorted = 0; mm.orderDirty = 1;
  check("sortOrder 0 entries", prollyMutMapEnsureOrder(&mm)==SQLITE_OK && mm.nOrderBlocks==0);
  check("insert 1", prollyMutMapInsert(&mm, 0, 0, 42, v, 8)==SQLITE_OK);
  mm.appendSorted = 0; mm.orderDirty = 1;
  check("sortOrder 1 entry", prollyMutMapEnsureOrder(&mm)==SQLITE_OK && mm.nOrderBlocks==1);
  verifyBlockInvariants("sortOrder 1 entry invariants", &mm);

  /* IterLast on empty map */
  prollyMutMapClear(&mm);
  check("iterLast empty", prollyMutMapIterLast(&it, &mm)==SQLITE_OK && !prollyMutMapIterValid(&it));
  prollyMutMapFree(&mm);
}

static void testTwoLevelBlocksOom(void){
  sqlite3_mem_methods methods;
  sqlite3_int64 nBefore;
  ProllyMutMap mm;
  u8 v[4] = {1,2,3,4};
  int i, rc;

  check("blk-oom get malloc", sqlite3_config(SQLITE_CONFIG_GETMALLOC, &oomOrigAlloc)==SQLITE_OK);
  methods = oomOrigAlloc;
  methods.xMalloc = oomMalloc;
  methods.xRealloc = oomRealloc;
  check("blk-oom set malloc", sqlite3_config(SQLITE_CONFIG_MALLOC, &methods)==SQLITE_OK);
  check("blk-oom init", sqlite3_initialize()==SQLITE_OK);
  nBefore = sqlite3_memory_used();

  /* 1. Multi-block orderBlocksPrepareCount partial OOM + cleanup */
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=500; i>=1; i--){
    check("blk-oom seed desc", prollyMutMapInsert(&mm, 0, 0, i, v, 4)==SQLITE_OK);
  }
  /* ensureOrder allocates: 1=sortScratch, 2=dir, 3=blk0, 4=blk1, 5=blk2 */
  oomFailCountdown = 4;
  rc = prollyMutMapEnsureOrder(&mm);
  oomFailCountdown = 0;
  check("blk-oom prepareCount partial fail", rc==SQLITE_NOMEM && mm.orderDirty==1);
  check("blk-oom ensureOrder retry succeeds", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  verifyBlockInvariants("blk-oom post-retry invariants", &mm);
  prollyMutMapFree(&mm);

  /* 2. keepSorted split OOM (dir realloc & spare block malloc) + spare reuse */
  prollyMutMapInitMode(&mm, 1, 1);
  for(i=0; i<256; i++){
    check("blk-oom fill blk0", prollyMutMapInsert(&mm, 0, 0, i*2, v, 4)==SQLITE_OK);
  }
  /* Next insert needs spare block (dir already has cap 4, entries has cap 256 -> growCapacity is #1, spare block is #2) */
  oomFailCountdown = 2;
  rc = prollyMutMapInsert(&mm, 0, 0, 1, v, 4);
  oomFailCountdown = 0;
  check("blk-oom split spare malloc fail", rc==SQLITE_NOMEM && mm.nEntries==256);
  check("blk-oom split retry succeeds", prollyMutMapInsert(&mm, 0, 0, 1, v, 4)==SQLITE_OK);
  verifyBlockInvariants("blk-oom split retry invariants", &mm);

  /* 3. keepSorted rollback aMap OOM */
  prollyMutMapPushSavepoint(&mm, 1);
  check("blk-oom sp1 insert", prollyMutMapInsert(&mm, 0, 0, 9999, v, 4)==SQLITE_OK);
  oomFailCountdown = 1;
  rc = prollyMutMapRollbackToSavepoint(&mm, 1);
  oomFailCountdown = 0;
  check("blk-oom rollback aMap fail", rc==SQLITE_NOMEM);
  check("blk-oom rollback retry ok", prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  verifyBlockInvariants("blk-oom rollback invariants", &mm);
  prollyMutMapFree(&mm);

  check("blk-oom zero leaks", sqlite3_memory_used()==nBefore);
  check("blk-oom shutdown", sqlite3_shutdown()==SQLITE_OK);
  check("blk-oom restore malloc", sqlite3_config(SQLITE_CONFIG_MALLOC, &oomOrigAlloc)==SQLITE_OK);
}

static void makeBlobKey(u8 *buf, int k){
  buf[0] = (u8)((k >> 24) & 0xff);
  buf[1] = (u8)((k >> 16) & 0xff);
  buf[2] = (u8)((k >> 8) & 0xff);
  buf[3] = (u8)(k & 0xff);
  buf[4] = 0x55; buf[5] = 0xaa; buf[6] = (u8)(k & 0xff); buf[7] = (u8)((k >> 8) & 0xff);
}

static void testDeleteVerifyTrackingAndO1Verify(void){
  ChunkStore cs;
  BtShared bt;
  ProllyChunker ch;
  ProllyHash root, emptyRoot;
  ProllyMutMap mm;
  ProllyMutMapEntry *e = 0;
  u8 kbuf[8], vbuf[4] = {1,2,3,4};
  int i;

  memset(&cs, 0, sizeof(cs));
  memset(&bt, 0, sizeof(bt));
  memset(&emptyRoot, 0, sizeof(emptyRoot));
  check("verify-test open mem cs", chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0)==SQLITE_OK);
  bt.pStore = &cs;
  check("verify-test cache init", prollyCacheInit(&bt.cache, 64)==SQLITE_OK);

  /* Build a prolly blob-key tree with keys 0..1999 */
  check("verify-test chunker init", prollyChunkerInitWithCache(&ch, &cs, &bt.cache, PROLLY_NODE_BLOBKEY)==SQLITE_OK);
  for(i=0; i<2000; i++){
    makeBlobKey(kbuf, i);
    check("verify-test chunker add", prollyChunkerAdd(&ch, kbuf, 8, vbuf, 4)==SQLITE_OK);
  }
  check("verify-test chunker finish", prollyChunkerFinish(&ch)==SQLITE_OK);
  prollyChunkerGetRoot(&ch, &root);
  prollyChunkerFree(&ch);

  /* 1. Seed 1500 inserts, then 20 non-verified deletes (tests compaction in mutMapTrackDelete),
  ** then 5 verified deletes -> O(1) fast path! */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=0; i<1500; i++){
    makeBlobKey(kbuf, 10000 + i);
    check("verify-test seed ins", prollyMutMapInsert(&mm, kbuf, 8, 0, vbuf, 4)==SQLITE_OK);
  }
  for(i=0; i<20; i++){
    makeBlobKey(kbuf, i);
    check("verify-test non-verify del", prollyMutMapDelete(&mm, kbuf, 8, 0)==SQLITE_OK);
  }
  check("non-verify deletes compacted without overflow", mm.bRecentDelOverflow==0);
  for(i=100; i<105; i++){
    makeBlobKey(kbuf, i);
    check("verify-test add del", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK && e!=0);
    e->bNeedVerify = 1; mm.nNeedVerify++;
  }
  /* Duplicate delete on same key must not overflow or duplicate */
  makeBlobKey(kbuf, 100);
  check("verify-test dup del", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK);
  check("verify-test tracked <=16", mm.bRecentDelOverflow==0 && mm.nNeedVerify==5);
  check("verify-test O(1) fast path ok",
        prollyVerifyMutMapDeletes(&bt, &root, PROLLY_NODE_BLOBKEY, &mm)==SQLITE_OK);
  check("verify-test cleared state",
        mm.nNeedVerify==0 && mm.nRecentDel==0 && mm.bRecentDelOverflow==0 && mm.iFirstDel==-1);

  /* 2. REPLACE-style interleaved loop (50 rounds of 1 delete + verify) */
  for(i=200; i<250; i++){
    makeBlobKey(kbuf, i);
    check("verify-test replace del",
          prollyMutMapAppendAbsentUnhashed(&mm, kbuf, 8, 0, 0, 0, PROLLY_EDIT_DELETE, &e)==SQLITE_OK && e!=0);
    e->bNeedVerify = 1; mm.nNeedVerify++;
    check("verify-test replace tracked", mm.nRecentDel==1 && mm.bRecentDelOverflow==0);
    check("verify-test replace verify",
          prollyVerifyMutMapDeletes(&bt, &root, PROLLY_NODE_BLOBKEY, &mm)==SQLITE_OK);
    check("verify-test replace cleared", mm.nNeedVerify==0 && mm.nRecentDel==0);
  }

  /* 3. >16 verified deletes -> overflow + bulk sorted-leaf-walk (unsorted order) */
  for(i=30; i>=0; i--){
    makeBlobKey(kbuf, 500 + i * 7);
    check("verify-test bulk del", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK && e!=0);
    e->bNeedVerify = 1; mm.nNeedVerify++;
  }
  check("verify-test overflow set", mm.bRecentDelOverflow==1 && mm.nNeedVerify==31);
  check("verify-test bulk verify ok",
        prollyVerifyMutMapDeletes(&bt, &root, PROLLY_NODE_BLOBKEY, &mm)==SQLITE_OK);
  check("verify-test bulk cleared",
        mm.nNeedVerify==0 && mm.nRecentDel==0 && mm.bRecentDelOverflow==0 && mm.iFirstDel==-1);

  /* 4. Manual bNeedVerify before iFirstDel triggers wrap-around fallback cleanly */
  makeBlobKey(kbuf, 900);
  check("verify-test early entry", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK && e!=0);
  {
    ProllyMutMapEntry *eEarly = e;
    makeBlobKey(kbuf, 901);
    check("verify-test later entry", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK && e!=0);
    mm.nRecentDel = 0; mm.bRecentDelOverflow = 1;
    mm.iFirstDel = (int)(e - mm.aEntries);
    eEarly->bNeedVerify = 1; e->bNeedVerify = 1; mm.nNeedVerify = 2;
    check("verify-test wrap-around <=16 ok",
          prollyVerifyMutMapDeletes(&bt, &root, PROLLY_NODE_BLOBKEY, &mm)==SQLITE_OK);
    check("verify-test wrap-around cleared", mm.nNeedVerify==0 && mm.bRecentDelOverflow==0);
  }

  /* 5. Savepoint rollback with pending verified deletes */
  prollyMutMapPushSavepoint(&mm, 1);
  makeBlobKey(kbuf, 1000);
  check("verify-test sp del 1", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK && e!=0);
  e->bNeedVerify = 1; mm.nNeedVerify++;
  prollyMutMapPushSavepoint(&mm, 2);
  makeBlobKey(kbuf, 1001);
  check("verify-test sp del 2", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK && e!=0);
  e->bNeedVerify = 1; mm.nNeedVerify++;
  check("verify-test sp2 rollback", prollyMutMapRollbackToSavepoint(&mm, 2)==SQLITE_OK);
  check("verify-test post-sp2 nNeedVerify==1", mm.nNeedVerify==1 && mm.bRecentDelOverflow==1);
  check("verify-test post-sp2 verify ok",
        prollyVerifyMutMapDeletes(&bt, &root, PROLLY_NODE_BLOBKEY, &mm)==SQLITE_OK);
  prollyMutMapReleaseSavepoint(&mm, 1);

  /* 6. Missing key returns SQLITE_CORRUPT_INDEX (both non-empty and empty root) */
  makeBlobKey(kbuf, 999999);
  check("verify-test corrupt del", prollyMutMapDeleteGetEntry(&mm, kbuf, 8, 0, &e)==SQLITE_OK && e!=0);
  e->bNeedVerify = 1; mm.nNeedVerify++;
  check("verify-test empty root corrupt",
        prollyVerifyMutMapDeletes(&bt, &emptyRoot, PROLLY_NODE_BLOBKEY, &mm)==SQLITE_CORRUPT_INDEX);
  check("verify-test missing key corrupt",
        prollyVerifyMutMapDeletes(&bt, &root, PROLLY_NODE_BLOBKEY, &mm)==SQLITE_CORRUPT_INDEX);
  check("verify-test corrupt leaves nNeedVerify>0", mm.nNeedVerify==1);

  prollyMutMapFree(&mm);
  prollyCacheFree(&bt.cache);
  chunkStoreClose(&cs);
}

static i64 mutmapExactBytes(const ProllyMutMap *mm){
  i64 n = 0;
  int i;
  for(i=0; i<mm->nEntries; i++){
    n += (i64)mm->aEntries[i].nKey + (i64)mm->aEntries[i].nVal
       + (i64)sizeof(ProllyMutMapEntry);
  }
  for(i=0; i<mm->nUndo; i++){
    if( mm->aUndo[i].prevVal ) n += (i64)mm->aUndo[i].nPrevVal;
  }
  return n;
}

static void testSavepointZeroCopyAndBytes(void){
  ProllyMutMap mm;
  ProllyMutMapEntry *e = 0;
  u8 *pBuf;
  sqlite3_int64 nMemBase, nMemAfterFirst;
  i64 nBytesAfterFirst;
  int round, i;
  const int nRows = 16;
  const int nValSz = 70000;

  pBuf = (u8*)sqlite3_malloc(nValSz + 4096);
  check("zcopy alloc buf", pBuf!=0);
  if( !pBuf ) return;
  nMemBase = sqlite3_memory_used();

  prollyMutMapInitMode(&mm, 1, 0);
  prollyMutMapPushSavepoint(&mm, 1);
  for(i=1; i<=nRows; i++){
    memset(pBuf, (u8)i, (size_t)nValSz);
    check("zcopy initial insert",
          prollyMutMapInsert(&mm, 0, 0, i, pBuf, nValSz)==SQLITE_OK);
  }
  prollyMutMapReleaseSavepoint(&mm, 1);
  nBytesAfterFirst = prollyMutMapBytes(&mm);
  nMemAfterFirst = sqlite3_memory_used();
  check("zcopy exact bytes after initial insert",
        nBytesAfterFirst==mutmapExactBytes(&mm));

  /* Repeated large-value UPDATEs inside savepoints must transfer e->pVal
  ** zero-copy into undo and keep mm->nBytes and heap usage bounded. */
  for(round=1; round<=10; round++){
    int curSz = nValSz + (round % 3) * 1024;
    prollyMutMapPushSavepoint(&mm, 1);
    for(i=1; i<=nRows; i++){
      u8 *pOldVal;
      check("zcopy find row",
            prollyMutMapFindRc(&mm, 0, 0, i, &e)==SQLITE_OK && e!=0);
      pOldVal = e->pVal;
      check("zcopy row is heap backed", e->bValHeap==1 && pOldVal!=0);
      memset(pBuf, (u8)(round * 17 + i), (size_t)curSz);
      check("zcopy update row",
            prollyMutMapInsert(&mm, 0, 0, i, pBuf, curSz)==SQLITE_OK);
      check("zcopy undo stole exact pointer",
            mm.nUndo==i && mm.aUndo[i-1].prevVal==pOldVal
            && e->pVal!=pOldVal && e->bValHeap==1);
      check("zcopy exact bytes during update",
            prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    }
    prollyMutMapReleaseSavepoint(&mm, 1);
    check("zcopy undo empty after release", mm.nUndo==0);
    check("zcopy exact bytes after release",
          prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    check("zcopy bytes bounded after release",
          prollyMutMapBytes(&mm)<=nBytesAfterFirst + (i64)nRows * 2048);
    check("zcopy memory bounded after release",
          sqlite3_memory_used()<=nMemAfterFirst + (sqlite3_int64)nRows * 4096);
  }

  /* Savepoint rollback restores exact bytes and heap payloads. */
  {
    i64 nBytesBeforeSp = prollyMutMapBytes(&mm);
    prollyMutMapPushSavepoint(&mm, 1);
    for(i=1; i<=nRows; i++){
      memset(pBuf, 0xee, (size_t)(nValSz + 2048));
      check("zcopy rb update",
            prollyMutMapInsert(&mm, 0, 0, i, pBuf, nValSz + 2048)==SQLITE_OK);
    }
    memset(pBuf, 0xdd, (size_t)nValSz);
    check("zcopy rb insert new row",
          prollyMutMapInsert(&mm, 0, 0, 999, pBuf, nValSz)==SQLITE_OK);
    check("zcopy rb bytes before rollback",
          prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    check("zcopy rollback sp1",
          prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
    check("zcopy bytes restored exactly after rollback",
          prollyMutMapBytes(&mm)==nBytesBeforeSp
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    check("zcopy row 1 content restored",
          prollyMutMapFindRc(&mm, 0, 0, 1, &e)==SQLITE_OK
          && e && e->bValHeap==1 && e->pVal[0]==(u8)(10 * 17 + 1));
    check("zcopy new row removed",
          prollyMutMapFindRc(&mm, 0, 0, 999, &e)==SQLITE_OK && e==0);
  }

  /* Delete of heap-backed entry inside and outside savepoints, shrinking
  ** replace, empty replace, and nested savepoint release/rollback. */
  {
    u8 *pDelPtr;
    i64 nBytesBeforeDel = prollyMutMapBytes(&mm);
    prollyMutMapPushSavepoint(&mm, 1);
    check("zcopy find row 2 for sp delete",
          prollyMutMapFindRc(&mm, 0, 0, 2, &e)==SQLITE_OK && e && e->bValHeap==1);
    pDelPtr = e->pVal;
    check("zcopy sp delete transfers ptr",
          prollyMutMapDelete(&mm, 0, 0, 2)==SQLITE_OK
          && mm.nUndo==1 && mm.aUndo[0].prevVal==pDelPtr
          && e->bValHeap==0 && e->nVal==0
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    check("zcopy rollback sp delete",
          prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
    check("zcopy sp delete rollback restores bytes and val",
          prollyMutMapBytes(&mm)==nBytesBeforeDel
          && prollyMutMapFindRc(&mm, 0, 0, 2, &e)==SQLITE_OK
          && e && e->op==PROLLY_EDIT_INSERT && e->bValHeap==1
          && e->pVal==pDelPtr);

    /* Nested savepoint: push 1 -> push 2 -> update -> release 1 directly
    ** (exercises non-shortcut target==0 release) and push 1 -> push 2 ->
    ** update -> release 2 -> rollback 1. */
    prollyMutMapPushSavepoint(&mm, 1);
    memset(pBuf, 0xaa, 100);
    check("zcopy shrink replace in sp1",
          prollyMutMapInsert(&mm, 0, 0, 3, pBuf, 100)==SQLITE_OK
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    prollyMutMapPushSavepoint(&mm, 2);
    check("zcopy empty replace in sp2",
          prollyMutMapInsert(&mm, 0, 0, 3, 0, 0)==SQLITE_OK
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    prollyMutMapReleaseSavepoint(&mm, 2);
    check("zcopy bytes after nested release 2",
          prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    check("zcopy rollback outer sp1",
          prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
    check("zcopy bytes restored after nested rollback",
          prollyMutMapBytes(&mm)==nBytesBeforeDel
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));

    prollyMutMapPushSavepoint(&mm, 1);
    prollyMutMapPushSavepoint(&mm, 2);
    memset(pBuf, 0xbb, (size_t)nValSz);
    check("zcopy update at sp2",
          prollyMutMapInsert(&mm, 0, 0, 4, pBuf, nValSz)==SQLITE_OK);
    prollyMutMapReleaseSavepoint(&mm, 1);
    check("zcopy general target==0 release frees undo and adjusts bytes",
          mm.nUndo==0 && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));

    /* Delete outside savepoint frees heap buffer and adjusts nBytes. */
    check("zcopy non-sp delete heap entry",
          prollyMutMapDelete(&mm, 0, 0, 4)==SQLITE_OK
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    check("zcopy non-sp replace with empty value",
          prollyMutMapInsert(&mm, 0, 0, 5, 0, 0)==SQLITE_OK
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
    memset(pBuf, 0xcc, 32);
    check("zcopy non-sp shrink heap value",
          prollyMutMapInsert(&mm, 0, 0, 6, pBuf, 32)==SQLITE_OK
          && prollyMutMapBytes(&mm)==mutmapExactBytes(&mm));
  }

  prollyMutMapFree(&mm);
  check("zcopy frees all memory", sqlite3_memory_used()==nMemBase);
  sqlite3_free(pBuf);
}

static void makeNumPairSortKey(u8 *out, i64 col0, i64 rowid){
  sortKeyWriteExactInt64(col0, out);
  sortKeyWriteExactInt64(rowid, out + 9);
}

static int testExecSql(sqlite3 *db, const char *sql){
  char *zErr = 0;
  int rc = sqlite3_exec(db, sql, 0, 0, &zErr);
  if( zErr ){
    if( rc!=SQLITE_CONSTRAINT ) fprintf(stderr, "SQL ERR (%d): %s\n", rc, zErr);
    sqlite3_free(zErr);
  }
  return rc;
}

static int testQueryInt(sqlite3 *db, const char *sql, int *pOut){
  sqlite3_stmt *st = 0;
  int rc = sqlite3_prepare_v2(db, sql, -1, &st, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_step(st);
  if( rc==SQLITE_ROW ){ *pOut = sqlite3_column_int(st, 0); rc = SQLITE_OK; }
  else if( rc==SQLITE_DONE ){ *pOut = -999999; rc = SQLITE_DONE; }
  sqlite3_finalize(st);
  return rc;
}

static void testPrefixHashAndSortKeyPrefixLen(void){
  ProllyMutMap mm;
  ProllyMutMapEntry *e = 0;
  u8 kbuf[64], pbuf[32], vbuf[8] = {1,2,3,4,5,6,7,8};
  int handled = 0, i;
  sqlite3_int64 nMemBefore = sqlite3_memory_used();

  /* 1. prollyMutMapSortKeyPrefixLen across all field types (ASC & DESC) and invalid inputs. */
  check("skplen null input", prollyMutMapSortKeyPrefixLen(0, 0, 1)==-1);
  check("skplen zero fields", prollyMutMapSortKeyPrefixLen(vbuf, 8, 0)==-1);
  {
    /* ASC NULL + 9B NUM + 18B wide NUM + TEXT w/ NUL + BLOB w/ NUL */
    u8 sk[64];
    int pos = 0;
    sk[pos++] = SORTKEY_NULL;
    sortKeyWriteExactInt64(42, sk + pos); pos += 9;
    sortKeyWriteExactInt64(9007199254740992LL, sk + pos); pos += 9;
    sk[pos++] = 0x80; memset(sk + pos, 0x11, 8); pos += 8;
    sk[pos++] = SORTKEY_TEXT; sk[pos++] = 'a'; sk[pos++] = 0x00; sk[pos++] = 0x01;
    sk[pos++] = 'b'; sk[pos++] = 0x00; sk[pos++] = 0x00;
    sk[pos++] = SORTKEY_BLOB; sk[pos++] = 0x00; sk[pos++] = 0x01;
    sk[pos++] = 0x00; sk[pos++] = 0x00;
    check("skplen asc f1 NULL", prollyMutMapSortKeyPrefixLen(sk, pos, 1)==1);
    check("skplen asc f2 9B NUM", prollyMutMapSortKeyPrefixLen(sk, pos, 2)==10);
    check("skplen asc f3 18B NUM", prollyMutMapSortKeyPrefixLen(sk, pos, 3)==28);
    check("skplen asc f4 TEXT", prollyMutMapSortKeyPrefixLen(sk, pos, 4)==35);
    check("skplen asc f5 BLOB", prollyMutMapSortKeyPrefixLen(sk, pos, 5)==40);
    check("skplen asc f6 past end", prollyMutMapSortKeyPrefixLen(sk, pos, 6)==-1);

    /* Invert all bytes -> DESC encoding (adjust 9B NUM to 10B DESC NUM). */
    pos = 0;
    sk[pos++] = (u8)~SORTKEY_NULL;
    sortKeyWriteExactInt64(42, sk + pos);
    sk[pos + 9] = SORTKEY_NUM_DESC_END;
    for(i=0; i<10; i++) sk[pos + i] = (u8)~sk[pos + i];
    pos += 10;
    sortKeyWriteExactInt64(9007199254740992LL, sk + pos);
    sk[pos + 9] = 0x80; memset(sk + pos + 10, 0x22, 8);
    for(i=0; i<18; i++) sk[pos + i] = (u8)~sk[pos + i];
    pos += 18;
    sk[pos++] = (u8)~SORTKEY_TEXT; sk[pos++] = (u8)~'z'; sk[pos++] = 0xFF; sk[pos++] = 0xFE;
    sk[pos++] = 0xFF; sk[pos++] = 0xFF;
    check("skplen desc f1 NULL", prollyMutMapSortKeyPrefixLen(sk, pos, 1)==1);
    check("skplen desc f2 10B NUM", prollyMutMapSortKeyPrefixLen(sk, pos, 2)==11);
    check("skplen desc f3 18B NUM", prollyMutMapSortKeyPrefixLen(sk, pos, 3)==29);
    check("skplen desc f4 TEXT", prollyMutMapSortKeyPrefixLen(sk, pos, 4)==35);
    /* Malformed tags, truncated NUM, bad escape, unterminated TEXT */
    {
      u8 badTag[2] = {0x77, 0x00};
      u8 truncNum[4] = {SORTKEY_NUM, 1, 2, 3};
      u8 badEsc[4] = {SORTKEY_TEXT, 0x00, 0x02, 0x00};
      u8 unterm[3] = {SORTKEY_TEXT, 'a', 'b'};
      u8 truncEnd[2] = {SORTKEY_TEXT, 0x00};
      u8 asc10[10];
      sortKeyWriteExactInt64(1, asc10); asc10[9] = SORTKEY_NUM_DESC_END;
      check("skplen bad tag", prollyMutMapSortKeyPrefixLen(badTag, 2, 1)==-1);
      check("skplen trunc num", prollyMutMapSortKeyPrefixLen(truncNum, 4, 1)==-1);
      check("skplen bad esc", prollyMutMapSortKeyPrefixLen(badEsc, 4, 1)==-1);
      check("skplen unterm", prollyMutMapSortKeyPrefixLen(unterm, 3, 1)==-1);
      check("skplen trunc end", prollyMutMapSortKeyPrefixLen(truncEnd, 2, 1)==-1);
      check("skplen asc 10B num", prollyMutMapSortKeyPrefixLen(asc10, 10, 1)==10);
    }
  }

  /* 2. Guard checks: intKey / keepSorted / invalid args / delete-only map. */
  prollyMutMapInitMode(&mm, 1, 0);
  check("pfh intKey unhandled",
        prollyMutMapFindPrefixRc(&mm, vbuf, 4, 1, &e, &handled)==SQLITE_OK && !handled);
  prollyMutMapFree(&mm);

  prollyMutMapInitMode(&mm, 0, 1);
  check("pfh keepSorted unhandled",
        prollyMutMapFindPrefixRc(&mm, vbuf, 4, 1, &e, &handled)==SQLITE_OK && !handled);
  prollyMutMapFree(&mm);

  prollyMutMapInitMode(&mm, 0, 0);
  makeNumPairSortKey(kbuf, 10, 1);
  check("pfh del-only seed", prollyMutMapDelete(&mm, kbuf, 18, 0)==SQLITE_OK);
  check("pfh del-only handled miss",
        prollyMutMapFindPrefixRc(&mm, kbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e==0 && mm.nPrefixHashField==0);
  prollyMutMapClear(&mm);

  /* 3. Small map (<=8) linear scan: multi-match picks smallest, rejects 18B wide int. */
  makeNumPairSortKey(kbuf, 20, 50);
  check("pfh small ins 1", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
  makeNumPairSortKey(kbuf, 20, 10);
  check("pfh small ins 2", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
  sortKeyWriteExactInt64(20, pbuf);
  check("pfh small multi-match smallest",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e!=0 && mm.nPrefixHashField==0);
  if( e ){
    i64 rid = 0;
    check("pfh small picked rowid 10", sortKeyDecodeExactInt9(e->pKey + 10, &rid) && rid==10);
  }
  /* 18B wide int starting with same 9 bytes must NOT match 9B probe. */
  sortKeyWriteExactInt64(9007199254740992LL, kbuf);
  kbuf[9] = 0x80; memset(kbuf + 10, 0x33, 8);
  sortKeyWriteExactInt64(1, kbuf + 18);
  check("pfh small ins 18B", prollyMutMapInsert(&mm, kbuf, 26, 0, vbuf, 8)==SQLITE_OK);
  sortKeyWriteExactInt64(9007199254740992LL, pbuf);
  check("pfh small rejects 18B prefix",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e==0);
  prollyMutMapFree(&mm);

  /* 4. appendSorted fast path defers aPrefixHash while probing strictly above max. */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=1; i<=30; i++){
    sortKeyWriteExactInt64(i * 10, pbuf);
    check("pfh asc probe miss",
          prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
          && handled && e==0);
    makeNumPairSortKey(kbuf, i * 10, i);
    check("pfh asc ins", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
  }
  check("pfh appendSorted deferred prefix hash", mm.nPrefixHashField==0 && mm.orderDirty==1);
  /* Out-of-order probe lazily materializes aPrefixHash without sorting map! */
  sortKeyWriteExactInt64(50, pbuf);
  check("pfh lazy build hit",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e!=0 && mm.nPrefixHashField==1 && mm.orderDirty==1);
  /* Probing with a different nPrefixField falls back cleanly (*pHandled==0). */
  check("pfh mismatched field fallback",
        prollyMutMapFindPrefixRc(&mm, kbuf, 18, 2, &e, &handled)==SQLITE_OK && !handled);
  prollyMutMapFree(&mm);

  /* 5. Prefix-miss absent fast path (no aHash allocated), growth, delete+reinsert,
  **    backward-shift deletion, savepoint rollback, and collision disable. */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=0; i<200; i++){
    int k = ((i * 73) % 200) + 1;
    sortKeyWriteExactInt64(k, pbuf);
    check("pfh rand probe miss",
          prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
          && handled && e==0);
    makeNumPairSortKey(kbuf, k, i + 1);
    check("pfh rand ins", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
  }
  check("pfh rand kept orderDirty and avoided aHash",
        mm.orderDirty==1 && mm.nPrefixHashField==1 && mm.nPrefixHashCount==200
        && mm.nHashAlloc==0);
  /* Verify all 200 keys hit via prefix hash. */
  for(i=1; i<=200; i++){
    sortKeyWriteExactInt64(i, pbuf);
    check("pfh rand verify hit",
          prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
          && handled && e!=0);
  }
  /* Delete every even key (tests Knuth backward-shift delete across whole table),
  ** then verify even keys miss and odd keys still hit! */
  for(i=0; i<200; i++){
    int k = ((i * 73) % 200) + 1;
    if( (k & 1)==0 ){
      makeNumPairSortKey(kbuf, k, i + 1);
      check("pfh del even", prollyMutMapDelete(&mm, kbuf, 18, 0)==SQLITE_OK);
    }
  }
  check("pfh count after deletes", mm.nPrefixHashCount==100);
  for(i=1; i<=200; i++){
    sortKeyWriteExactInt64(i, pbuf);
    check("pfh post-del check",
          prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
          && handled && ((i & 1) ? (e!=0) : (e==0)));
  }
  /* Re-insert deleted key (DELETE -> INSERT via replaceExistingEntry) and
  ** insert new key with same prefix as deleted key (REPLACE pattern). */
  makeNumPairSortKey(kbuf, 2, 9999);
  check("pfh replace-style new rowid", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
  sortKeyWriteExactInt64(2, pbuf);
  check("pfh finds replaced key 2",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e!=0);
  /* Re-insert exact deleted key (DELETE->INSERT). */
  for(i=0; i<200; i++){
    int k = ((i * 73) % 200) + 1;
    if( k==4 ){
      makeNumPairSortKey(kbuf, 4, i + 1);
      check("pfh reinsert exact deleted key 4",
            prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
      break;
    }
  }
  sortKeyWriteExactInt64(4, pbuf);
  check("pfh finds reinserted key 4",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e!=0);

  /* Savepoint rollback invalidates & cleanly rebuilds aPrefixHash. */
  prollyMutMapPushSavepoint(&mm, 1);
  makeNumPairSortKey(kbuf, 5000, 1);
  check("pfh sp1 ins 5000", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
  makeNumPairSortKey(kbuf, 2, 9999);
  check("pfh sp1 del 2", prollyMutMapDelete(&mm, kbuf, 18, 0)==SQLITE_OK);
  sortKeyWriteExactInt64(5000, pbuf);
  check("pfh sp1 sees 5000",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK && handled && e!=0);
  check("pfh sp1 rollback", prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  check("pfh sp1 rollback invalidated prefix hash", mm.nPrefixHashField==0);
  sortKeyWriteExactInt64(5000, pbuf);
  check("pfh post-rb 5000 gone",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK && handled && e==0);
  sortKeyWriteExactInt64(2, pbuf);
  check("pfh post-rb 2 restored",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK && handled && e!=0);

  /* Pathological 40 duplicate prefixes (like NULLs) disable prefix hash cleanly. */
  for(i=1; i<=40; i++){
    kbuf[0] = SORTKEY_NULL;
    sortKeyWriteExactInt64(i, kbuf + 1);
    check("pfh dup null ins", prollyMutMapInsert(&mm, kbuf, 10, 0, vbuf, 8)==SQLITE_OK);
  }
  check("pfh collision cap disables prefix hash",
        mm.bPrefixHashDisabled==1 && mm.aPrefixHash==0 && mm.nPrefixHashField==0);
  kbuf[0] = SORTKEY_NULL;
  check("pfh disabled returns unhandled",
        prollyMutMapFindPrefixRc(&mm, kbuf, 1, 1, &e, &handled)==SQLITE_OK && !handled);
  prollyMutMapFree(&mm);

  /* Malformed key during active prefix hash disables cleanly. */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=1; i<=16; i++){
    makeNumPairSortKey(kbuf, 100 - i, i);
    check("pfh badkey seed", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 8)==SQLITE_OK);
  }
  sortKeyWriteExactInt64(90, pbuf);
  check("pfh badkey activate",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK && handled && e!=0);
  {
    u8 badKey[3] = {0x77, 0x01, 0x02};
    check("pfh badkey insert disables cleanly",
          prollyMutMapInsert(&mm, badKey, 3, 0, vbuf, 8)==SQLITE_OK
          && mm.bPrefixHashDisabled==1);
  }
  prollyMutMapFree(&mm);
  check("pfh releases all memory", sqlite3_memory_used()==nMemBefore);
}

static void testHashFirstNonStickyAndClearRetain(void){
  ProllyMutMap mm;
  ProllyMutMapEntry *e = 0;
  u8 kbuf[18], pbuf[9], v1[4] = {1,2,3,4}, v2[4] = {9,8,7,6};
  u32 rng = 0x51515151u, kh = 0, hg = 0;
  int i, slot = -1, handled = 0;
  sqlite3_int64 nMemBefore = sqlite3_memory_used();

  /* 1. Large ordered map (>16 order blocks, >3500 entries) + random non-monotonic
  ** writes without ensureOrder(): hash-first replace/delete works in O(1),
  ** and preferSorted drops cleanly to orderDirty==1 with order blocks freed! */
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=0; i<4000; i++){
    rng = rng * 1664525u + 1013904223u;
    check("ns seed rand", prollyMutMapInsert(&mm, 0, 0, (i64)(rng & 0x3ffffu) * 2, v1, 4)==SQLITE_OK);
  }
  check("ns ensureOrder >16 blocks",
        prollyMutMapEnsureOrder(&mm)==SQLITE_OK && mm.nOrderBlocks>16
        && mm.orderDirty==0 && mm.preferSorted==1 && mm.nHashAlloc>0);
  /* Hash-first in-place replace and delete while !orderDirty && nHashAlloc>0 */
  {
    i64 existingKey = prollyMutMapEntryIntKey(&mm.aEntries[10]);
    check("ns hash-first replace",
          prollyMutMapInsertGetEntry(&mm, 0, 0, existingKey, v2, 4, &e)==SQLITE_OK
          && e && e->pVal[0]==9);
    check("ns hash-first absent-hint on existing key",
          prollyMutMapInsertAbsentGetEntry(&mm, 0, 0, existingKey, v1, 4, &e)==SQLITE_OK
          && e && e->pVal[0]==1);
    check("ns hash-first delete-absent-hint on existing key",
          prollyMutMapDeleteAbsentEntry(&mm, 0, 0, existingKey, &e)==SQLITE_OK
          && e && e->op==PROLLY_EDIT_DELETE);
    /* Append-at-end fast path while !orderDirty */
    check("ns append-end fast path",
          prollyMutMapInsert(&mm, 0, 0, 99999999LL, v1, 4)==SQLITE_OK);
  }
  /* 40 random non-monotonic inserts without ensureOrder() must drop preferSorted! */
  for(i=0; i<40; i++){
    i64 rk = (i & 1) ? (i64)(i * 17 + 1) : (i64)(500000 - i * 19);
    check("ns drop write", prollyMutMapInsert(&mm, 0, 0, rk, v1, 4)==SQLITE_OK);
  }
  check("ns preferSorted dropped cleanly on large map",
        mm.preferSorted==0 && mm.orderDirty==1 && mm.nOrderBlocks==0);

  /* 2. prollyMutMapClear retains aHash/aKeyHash up to 64K slots and frees >64K. */
  check("clear-retain hash before clear <=64K", mm.nHashAlloc>256 && mm.nHashAlloc<=65536);
  {
    u32 *pSavedHash = mm.aHash;
    int nSavedAlloc = mm.nHashAlloc;
    prollyMutMapClear(&mm);
    check("clear retains aHash <=64K",
          mm.aHash==pSavedHash && mm.nHashAlloc==nSavedAlloc && mm.aKeyHash!=0);
    /* Post-clear inserts/lookups reuse retained hash cleanly. */
    for(i=1; i<=100; i++){
      check("post-clear retained insert",
            prollyMutMapInsert(&mm, 0, 0, i * 3, v2, 4)==SQLITE_OK);
    }
    check("post-clear retained find",
          prollyMutMapFindHintRc(&mm, 0, 0, 99999, &e, &kh, &slot, &hg)==SQLITE_OK
          && e==0 && slot>=0);
    check("post-clear retained hint insert",
          prollyMutMapInsertAbsentGetEntryHint(&mm, 0, 0, 99999, v2, 4, kh, slot, hg, &e)==SQLITE_OK
          && e!=0);
  }
  /* Grow past 64K slots (33000 entries -> nHashAlloc == 131072 > 65536), then clear -> freed! */
  for(i=0; i<33000; i++){
    check("grow >64K insert", prollyMutMapInsert(&mm, 0, 0, (i64)(i * 5 + 1), v1, 4)==SQLITE_OK);
  }
  check("hash grew to 131072", mm.nHashAlloc==131072);
  prollyMutMapClear(&mm);
  check("clear frees aHash >64K", mm.aHash==0 && mm.aKeyHash==0 && mm.nHashAlloc==0);
  prollyMutMapFree(&mm);

  /* 3. Prefix hash retention <=64K and free >64K across prollyMutMapClear. */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=0; i<500; i++){
    makeNumPairSortKey(kbuf, 1000 - i, i + 1);
    check("pfh-ret seed", prollyMutMapInsert(&mm, kbuf, 18, 0, v1, 4)==SQLITE_OK);
  }
  sortKeyWriteExactInt64(700, pbuf);
  check("pfh-ret build",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e!=0 && mm.nPrefixHashAlloc>=1024 && mm.nPrefixHashAlloc<=65536);
  {
    u32 *pSavedPfh = mm.aPrefixHash;
    int nSavedPfh = mm.nPrefixHashAlloc;
    prollyMutMapClear(&mm);
    check("clear retains aPrefixHash <=64K",
          mm.aPrefixHash==pSavedPfh && mm.nPrefixHashAlloc==nSavedPfh && mm.nPrefixHashField==0);
  }
  /* Oversize prefix hash (>64K) is freed on clear. */
  for(i=0; i<33000; i++){
    makeNumPairSortKey(kbuf, 50000 - i, i + 1);
    check("pfh-big seed", prollyMutMapInsert(&mm, kbuf, 18, 0, v1, 4)==SQLITE_OK);
  }
  sortKeyWriteExactInt64(30000, pbuf);
  check("pfh-big build >64K",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK
        && handled && e!=0 && mm.nPrefixHashAlloc==131072);
  prollyMutMapClear(&mm);
  check("clear frees aPrefixHash >64K", mm.aPrefixHash==0 && mm.nPrefixHashAlloc==0);
  prollyMutMapFree(&mm);
  check("hash-first and retain release all memory", sqlite3_memory_used()==nMemBefore);
}

static void testSqlDeleteOnlySeekAndUniquePrefixHash(void){
  sqlite3 *db = 0;
  int v = 0, i;
  char sql[256];

  check("sql open memdb", sqlite3_open(":memory:", &db)==SQLITE_OK && db!=0);
  if( !db ) return;

  /* 1. Delete-only MutMap seeks: forward/reverse, GE/GT/LE/LT/EQ, all-deleted
  **    leaf, delete-last, delete-all, savepoint rollback + re-seek. */
  check("sql del-only schema", testExecSql(db,
      "CREATE TABLE t(a INTEGER UNIQUE, b INTEGER, c TEXT);"
      "CREATE INDEX tb ON t(b);"
      "CREATE UNIQUE INDEX tbu ON t(b, a);")==SQLITE_OK);
  check("sql del-only begin seed", testExecSql(db, "BEGIN;")==SQLITE_OK);
  for(i=1; i<=600; i++){
    sqlite3_snprintf((int)sizeof(sql), sql,
        "INSERT INTO t VALUES(%d, %d, 'row_%04d');", i, i * 10, i);
    check("sql del-only seed row", testExecSql(db, sql)==SQLITE_OK);
  }
  check("sql del-only commit seed", testExecSql(db, "COMMIT;")==SQLITE_OK);

  check("sql del-only begin txn", testExecSql(db, "BEGIN;")==SQLITE_OK);
  /* Delete first 50, middle 200 (full leaf), and last 50 rows! */
  check("sql del-only first/mid/last", testExecSql(db,
      "DELETE FROM t WHERE a BETWEEN 1 AND 50;"
      "DELETE FROM t WHERE a BETWEEN 200 AND 400;"
      "DELETE FROM t WHERE a BETWEEN 551 AND 600;")==SQLITE_OK);
  /* Verify forward/reverse GE/GT/LE/LT/EQ on delete-only MutMap */
  check("sql del-only min GE", testQueryInt(db, "SELECT a FROM t WHERE b>=10 ORDER BY b ASC LIMIT 1;", &v)==SQLITE_OK && v==51);
  check("sql del-only max LE", testQueryInt(db, "SELECT a FROM t WHERE b<=6000 ORDER BY b DESC LIMIT 1;", &v)==SQLITE_OK && v==550);
  check("sql del-only GT mid", testQueryInt(db, "SELECT a FROM t WHERE b>1990 ORDER BY b ASC LIMIT 1;", &v)==SQLITE_OK && v==401);
  check("sql del-only LT mid", testQueryInt(db, "SELECT a FROM t WHERE b<4010 ORDER BY b DESC LIMIT 1;", &v)==SQLITE_OK && v==199);
  check("sql del-only EQ hit", testQueryInt(db, "SELECT b FROM t WHERE a=100;", &v)==SQLITE_OK && v==1000);
  check("sql del-only EQ miss deleted", testQueryInt(db, "SELECT b FROM t WHERE a=300;", &v)==SQLITE_DONE);
  check("sql del-only EQ miss tail", testQueryInt(db, "SELECT b FROM t WHERE a=600;", &v)==SQLITE_DONE);
  check("sql del-only LE noneBelow", testQueryInt(db, "SELECT a FROM t WHERE b<=500 ORDER BY b DESC LIMIT 1;", &v)==SQLITE_DONE);
  check("sql del-only GE noneAbove", testQueryInt(db, "SELECT a FROM t WHERE b>=5510 ORDER BY b ASC LIMIT 1;", &v)==SQLITE_DONE);
  check("sql del-only count", testQueryInt(db, "SELECT count(*) FROM t;", &v)==SQLITE_OK && v==299);
  /* Individual DELETE WHERE a=? including already-deleted and tail rows */
  check("sql del-only indiv existing", testExecSql(db, "DELETE FROM t WHERE a=550; DELETE FROM t WHERE a=51;")==SQLITE_OK);
  check("sql del-only indiv already-del", testExecSql(db, "DELETE FROM t WHERE a=550; DELETE FROM t WHERE a=600;")==SQLITE_OK);
  check("sql del-only after indiv", testQueryInt(db, "SELECT max(b) FROM t;", &v)==SQLITE_OK && v==5490);
  /* Savepoint: delete ALL remaining rows, check empty, rollback, re-seek! */
  check("sql del-only sp all", testExecSql(db, "SAVEPOINT sp_all; DELETE FROM t WHERE b>=0;")==SQLITE_OK);
  check("sql del-only empty GE", testQueryInt(db, "SELECT a FROM t WHERE b>=0 ORDER BY b ASC LIMIT 1;", &v)==SQLITE_DONE);
  check("sql del-only empty LE", testQueryInt(db, "SELECT a FROM t WHERE b<=9999 ORDER BY b DESC LIMIT 1;", &v)==SQLITE_DONE);
  check("sql del-only empty count", testQueryInt(db, "SELECT count(*) FROM t;", &v)==SQLITE_OK && v==0);
  check("sql del-only rb sp_all", testExecSql(db, "ROLLBACK TO sp_all; RELEASE sp_all;")==SQLITE_OK);
  check("sql del-only post-rb count", testQueryInt(db, "SELECT count(*) FROM t;", &v)==SQLITE_OK && v==297);
  check("sql del-only post-rb max", testQueryInt(db, "SELECT a FROM t WHERE b<=6000 ORDER BY b DESC LIMIT 1;", &v)==SQLITE_OK && v==549);
  check("sql del-only commit", testExecSql(db, "COMMIT;")==SQLITE_OK);

  /* 2. Unique-prefix hash SQL semantics: REPLACE INTO, INSERT OR IGNORE,
  **    DELETE+reinsert, savepoint rollback, NULLs, multi-col, NOCASE, RTRIM,
  **    wide int64 vs double, -0.0, DESC, WITHOUT ROWID. */
  check("sql uniq schema", testExecSql(db,
      "CREATE TABLE u(id INTEGER PRIMARY KEY, k INT UNIQUE, s TEXT UNIQUE COLLATE NOCASE,"
      " r TEXT UNIQUE COLLATE RTRIM, m1 INT, m2 TEXT, d INT UNIQUE,"
      " UNIQUE(m1, m2));"
      "CREATE UNIQUE INDEX ud_desc ON u(d DESC);"
      "CREATE TABLE wr(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;")==SQLITE_OK);
  check("sql uniq begin", testExecSql(db, "BEGIN;")==SQLITE_OK);
  for(i=1; i<=30; i++){
    sqlite3_snprintf((int)sizeof(sql), sql,
        "INSERT INTO u VALUES(%d, %d, 'Key_%d', 'rt_%d ', %d, 'm_%d', %d);",
        i, i, i, i, i % 5, i, i * 2);
    check("sql uniq ins", testExecSql(db, sql)==SQLITE_OK);
  }
  /* NOCASE conflict in pending MutMap */
  check("sql uniq nocase conflict",
        testExecSql(db, "INSERT INTO u VALUES(101, 101, 'KEY_5', 'rt_101', 9, 'm101', 202);")==SQLITE_CONSTRAINT);
  /* RTRIM conflict in pending MutMap */
  check("sql uniq rtrim conflict",
        testExecSql(db, "INSERT INTO u VALUES(102, 102, 'key_102', 'rt_7   ', 9, 'm102', 204);")==SQLITE_CONSTRAINT);
  /* Multi-column UNIQUE(m1, m2) conflict & INSERT OR IGNORE */
  check("sql uniq multi conflict",
        testExecSql(db, "INSERT INTO u VALUES(103, 103, 'key_103', 'rt_103', 3, 'm_3', 206);")==SQLITE_CONSTRAINT);
  check("sql uniq insert or ignore",
        testExecSql(db, "INSERT OR IGNORE INTO u VALUES(103, 103, 'key_103', 'rt_103', 3, 'm_3', 206);")==SQLITE_OK);
  /* DESC unique index conflict */
  check("sql uniq desc conflict",
        testExecSql(db, "INSERT INTO u VALUES(104, 104, 'key_104', 'rt_104', 9, 'm104', 20);")==SQLITE_CONSTRAINT);
  /* REPLACE INTO replacing pending MutMap row, then again replacing the replacement! */
  check("sql uniq replace pending 1",
        testExecSql(db, "REPLACE INTO u VALUES(201, 5, 'key_201', 'rt_201', 9, 'm201', 402);")==SQLITE_OK);
  check("sql uniq replace pending 2",
        testExecSql(db, "REPLACE INTO u VALUES(202, 5, 'key_202', 'rt_202', 9, 'm202', 404);")==SQLITE_OK);
  check("sql uniq replaced id is 202", testQueryInt(db, "SELECT id FROM u WHERE k=5;", &v)==SQLITE_OK && v==202);
  /* Multiple NULLs allowed in UNIQUE columns (>40 to also exercise collision disable!) */
  for(i=0; i<45; i++){
    sqlite3_snprintf((int)sizeof(sql), sql,
        "INSERT INTO u VALUES(%d, NULL, NULL, NULL, NULL, NULL, NULL);", 300 + i);
    check("sql uniq multi-null ins", testExecSql(db, sql)==SQLITE_OK);
  }
  check("sql uniq multi-null count",
        testQueryInt(db, "SELECT count(*) FROM u WHERE k IS NULL;", &v)==SQLITE_OK && v==45);
  /* Wide int64 vs IEEE double & -0.0 vs 0 */
  check("sql uniq wide int ins",
        testExecSql(db, "INSERT INTO u(id, k) VALUES(400, 9007199254740992), (401, 9007199254740993), (402, 0);")==SQLITE_OK);
  check("sql uniq wide double conflict 2^53",
        testExecSql(db, "INSERT INTO u(id, k) VALUES(403, 9007199254740992.0);")==SQLITE_CONSTRAINT);
  check("sql uniq negzero conflict 0",
        testExecSql(db, "INSERT INTO u(id, k) VALUES(404, -0.0);")==SQLITE_CONSTRAINT);
  /* Savepoint rollback on REPLACE + DELETE + reinsert */
  check("sql uniq sp", testExecSql(db,
      "SAVEPOINT sp_u;"
      "DELETE FROM u WHERE k=10;"
      "INSERT INTO u(id, k) VALUES(500, 10);"
      "REPLACE INTO u(id, k) VALUES(501, 11);")==SQLITE_OK);
  check("sql uniq sp sees 500", testQueryInt(db, "SELECT id FROM u WHERE k=10;", &v)==SQLITE_OK && v==500);
  check("sql uniq sp rb", testExecSql(db, "ROLLBACK TO sp_u; RELEASE sp_u;")==SQLITE_OK);
  check("sql uniq post-rb sees 10", testQueryInt(db, "SELECT id FROM u WHERE k=10;", &v)==SQLITE_OK && v==10);
  check("sql uniq post-rb sees 11", testQueryInt(db, "SELECT id FROM u WHERE k=11;", &v)==SQLITE_OK && v==11);
  /* WITHOUT ROWID partial-PK IN/Found */
  for(i=1; i<=20; i++){
    sqlite3_snprintf((int)sizeof(sql), sql, "INSERT INTO wr VALUES(%d, %d, 'v%d');", i, i * 2, i);
    check("sql wr ins", testExecSql(db, sql)==SQLITE_OK);
  }
  check("sql wr partial-pk found",
        testQueryInt(db, "SELECT count(*) FROM wr WHERE a IN (3, 7, 15, 99);", &v)==SQLITE_OK && v==3);
  check("sql uniq commit", testExecSql(db, "COMMIT;")==SQLITE_OK);
  /* Post-commit REPLACE INTO (tree conflict + pending conflict in same txn) */
  check("sql uniq tree+pending replace", testExecSql(db,
      "BEGIN;"
      "REPLACE INTO u(id, k, s) VALUES(601, 1, 'key_601');"
      "REPLACE INTO u(id, k, s) VALUES(602, 1, 'KEY_601');"
      "COMMIT;")==SQLITE_OK);
  check("sql uniq post-commit id 602", testQueryInt(db, "SELECT id FROM u WHERE k=1;", &v)==SQLITE_OK && v==602);
  check("sql integrity_check", testQueryInt(db, "SELECT count(*) FROM pragma_integrity_check WHERE integrity_check='ok';", &v)==SQLITE_OK && v==1);

  sqlite3_close(db);
}

static void testExactSortScratchAnd15xGrowth(void){
  ProllyMutMap mm;
  ProllyMutMapEntry *e = 0;
  u8 v[4] = {1, 2, 3, 4};
  int aPhys[200];
  int i;
  sqlite3_int64 nMemBefore = sqlite3_memory_used();

  /* 1. Exact sort scratch sizing: sized by nEntries, NOT nAlloc. */
  prollyMutMapInitMode(&mm, 1, 0);
  check("scratch reserve 4096", prollyMutMapReserve(&mm, 4096, 0)==SQLITE_OK && mm.nAlloc==4096);
  for(i=0; i<10; i++){
    check("scratch small ins", prollyMutMapInsert(&mm, 0, 0, 100 - i, v, 4)==SQLITE_OK);
  }
  check("scratch small sort", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  check("scratch small exact 10*16 bytes", mm.nSortScratchBytes==10 * 16);
  /* Grow to 130 entries -> radix path allocates 130*32, NOT 4096*32! */
  mm.orderDirty = 1; mm.preferSorted = 0;
  for(i=10; i<130; i++){
    check("scratch radix ins", prollyMutMapInsert(&mm, 0, 0, 1000 - i, v, 4)==SQLITE_OK);
  }
  check("scratch radix sort", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  check("scratch radix exact 130*32 bytes", mm.nSortScratchBytes==130 * 32);
  /* SortSubset with 200 entries grows scratch cleanly via free+malloc. */
  for(i=130; i<200; i++){
    check("scratch subset ins", prollyMutMapInsert(&mm, 0, 0, 2000 - i, v, 4)==SQLITE_OK);
  }
  for(i=0; i<200; i++) aPhys[i] = i;
  check("scratch subset sort", prollyMutMapSortSubset(&mm, aPhys, 200)==SQLITE_OK);
  check("scratch subset exact 200*32 bytes", mm.nSortScratchBytes==200 * 32);
  for(i=1; i<200; i++){
    check("scratch subset sorted",
          prollyMutMapEntryIntKey(&mm.aEntries[aPhys[i-1]])
          < prollyMutMapEntryIntKey(&mm.aEntries[aPhys[i]]));
  }
  prollyMutMapFree(&mm);

  /* 2. 1.5x growth above 16,384 (16384 -> 24576 -> 36864 -> 55296 -> 82944). */
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=1; i<=56000; i++){
    if( prollyMutMapInsert(&mm, 0, 0, i, v, 4)!=SQLITE_OK ){
      check("15x growth insert ok", 0);
      break;
    }
    if( i==4 ) check("15x inline cap 4", mm.nAlloc==4 && mm.aEntries==mm.aInlineEntries);
    else if( i==5 ) check("15x init heap cap 16", mm.nAlloc==16);
    else if( i==16384 ) check("15x thresh cap 16384", mm.nAlloc==16384);
    else if( i==16385 ) check("15x step 1 -> 24576", mm.nAlloc==24576);
    else if( i==24577 ) check("15x step 2 -> 36864", mm.nAlloc==36864);
    else if( i==36865 ) check("15x step 3 -> 55296", mm.nAlloc==55296);
    else if( i==55297 ) check("15x step 4 -> 82944", mm.nAlloc==82944);
  }
  prollyMutMapFree(&mm);

  /* 3. Non-monotonic inserts past 16,384: aEntries uses 1.5x, aHash stays pow2! */
  prollyMutMapInitMode(&mm, 1, 0);
  for(i=0; i<25000; i++){
    if( prollyMutMapInsert(&mm, 0, 0, (i64)(30000 - i), v, 4)!=SQLITE_OK ){
      check("15x hashed insert ok", 0);
      break;
    }
  }
  check("15x hashed nAlloc==36864 and nHashAlloc==65536 (pow2)",
        mm.nAlloc==36864 && mm.nHashAlloc==65536 && mm.aKeyHash!=0);
  check("15x hashed find first",
        prollyMutMapFindRc(&mm, 0, 0, 30000, &e)==SQLITE_OK && e!=0);
  check("15x hashed find last",
        prollyMutMapFindRc(&mm, 0, 0, 5001, &e)==SQLITE_OK && e!=0);
  prollyMutMapFree(&mm);
  check("exact scratch & 1.5x release all memory", sqlite3_memory_used()==nMemBefore);
}

static void testResetForReuseAndRetainedBudget(void){
  typedef struct TestArenaHdr {
    struct TestArenaHdr *pNext;
    int nUsed;
    int nSize;
  } TestArenaHdr;
  ProllyMutMap mm;
  ProllyMutMapEntry *e = 0;
  ProllyMutMapEntry *pSavedEntries;
  void *pSavedArena;
  void *pSavedScratch;
  u8 kbuf[18], pbuf[9], vbuf[64];
  u8 *huge;
  int i, handled = 0;
  sqlite3_int64 nMemBefore = sqlite3_memory_used();

  check("retainedBytes null is 0", prollyMutMapRetainedBytes(0)==0);
  huge = (u8*)sqlite3_malloc(270000);
  check("reuse alloc huge", huge!=0);
  if( !huge ) return;
  memset(huge, 0x55, 270000);
  huge[0] = SORTKEY_BLOB;
  huge[269998] = 0x00;
  huge[269999] = 0x00;
  memset(vbuf, 0xaa, sizeof(vbuf));

  /* 1. Retain within caps: aEntries, aHash, aKeyHash, aPrefixHash, aSortScratch,
  **    1 head arena slab (nUsed==0, pNext==0), small aUndo; free pBigArena. */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=0; i<2000; i++){
    makeNumPairSortKey(kbuf, 5000 - i, i + 1);
    check("reuse seed ins", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 64)==SQLITE_OK);
  }
  /* Add a big blob key (>MUTMAP_ARENA_MAX -> pBigArena) and savepoint undo (aUndo <= 64). */
  check("reuse big key", prollyMutMapInsert(&mm, huge, 270000, 0, vbuf, 8)==SQLITE_OK);
  sortKeyWriteExactInt64(4000, pbuf);
  check("reuse build prefix hash",
        prollyMutMapFindPrefixRc(&mm, pbuf, 9, 1, &e, &handled)==SQLITE_OK && handled && e!=0);
  prollyMutMapPushSavepoint(&mm, 1);
  makeNumPairSortKey(kbuf, 5000, 1);
  check("reuse sp update", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 32)==SQLITE_OK);
  prollyMutMapReleaseSavepoint(&mm, 1);
  check("reuse ensureOrder", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  check("reuse has multi-buffers before reset",
        mm.aEntries!=mm.aInlineEntries && mm.aHash!=0 && mm.aPrefixHash!=0
        && mm.aSortScratch!=0 && mm.pArena!=0 && mm.pBigArena!=0 && mm.aUndo!=0);

  pSavedEntries = mm.aEntries;
  pSavedArena = mm.pArena;
  pSavedScratch = mm.aSortScratch;
  prollyMutMapResetForReuse(&mm);
  check("reuse retains entries/arena/scratch/prefixHash and clears aHash",
        mm.nEntries==0 && mm.aEntries==pSavedEntries && mm.pArena==pSavedArena
        && mm.aSortScratch==pSavedScratch && mm.pBigArena==0
        && mm.aHash==0 && mm.aKeyHash==0 && mm.nHashAlloc==0
        && mm.aPrefixHash!=0 && mm.aUndo!=0 && prollyMutMapRetainedBytes(&mm)>0);
  {
    TestArenaHdr *b = (TestArenaHdr*)mm.pArena;
    check("reuse resets retained arena head cleanly", b->pNext==0 && b->nUsed==0);
  }
  /* Steal retained buffers from mm into dst, then steal back! */
  {
    ProllyMutMap dst;
    void *pSavedPfh = mm.aPrefixHash;
    prollyMutMapInitMode(&dst, 0, 0);
    prollyMutMapStealRetained(&dst, &mm);
    check("steal moved entries/arena/scratch/prefixHash",
          dst.aEntries==pSavedEntries && dst.pArena==pSavedArena
          && dst.aSortScratch==pSavedScratch && dst.aPrefixHash==pSavedPfh
          && mm.aEntries==mm.aInlineEntries && mm.nAlloc==MUTMAP_INLINE_ENTRIES
          && mm.pArena==0 && mm.aSortScratch==0 && mm.aPrefixHash==0);
    /* Steal back into mm (tests stealing into a map whose dst already has smaller scratch). */
    prollyMutMapStealRetained(&mm, &dst);
    check("steal back restored mm buffers",
          mm.aEntries==pSavedEntries && mm.pArena==pSavedArena
          && mm.aSortScratch==pSavedScratch && mm.aPrefixHash==pSavedPfh);
    prollyMutMapFree(&dst);
  }
  /* Second transaction reuses retained aEntries and pArena head! */
  for(i=0; i<100; i++){
    makeNumPairSortKey(kbuf, 1000 - i, i + 1);
    check("reuse round2 ins", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 32)==SQLITE_OK);
  }
  check("reuse round2 kept same pointers",
        mm.aEntries==pSavedEntries && mm.pArena==pSavedArena);
  makeNumPairSortKey(kbuf, 950, 51);
  check("reuse round2 find",
        prollyMutMapFindRc(&mm, kbuf, 18, 0, &e)==SQLITE_OK && e!=0 && e->nVal==32);

  /* 2. Exceed all caps: >65536 entries, >2MiB sortScratch, >64 undo -> freed! */
  prollyMutMapPushSavepoint(&mm, 1);
  for(i=0; i<70; i++){
    makeNumPairSortKey(kbuf, 1000 - i, i + 1);
    check("reuse grow undo", prollyMutMapInsert(&mm, kbuf, 18, 0, vbuf, 16)==SQLITE_OK);
  }
  prollyMutMapReleaseSavepoint(&mm, 1);
  check("reuse undo alloc >64", mm.nUndoAlloc > 64);
  prollyMutMapResetForReuse(&mm);
  check("reuse frees undo >64", mm.aUndo==0 && mm.nUndoAlloc==0);
  prollyMutMapFree(&mm);

  prollyMutMapInitMode(&mm, 1, 0);
  for(i=0; i<66000; i++){
    if( prollyMutMapInsert(&mm, 0, 0, (i64)(70000 - i), vbuf, 8)!=SQLITE_OK ){
      check("reuse >64k ins", 0);
      break;
    }
  }
  check("reuse >64k sort", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  check("reuse >64k allocs exceed caps",
        mm.nAlloc==82944 && mm.nSortScratchBytes==66000 * 32);
  prollyMutMapResetForReuse(&mm);
  check("reuse frees >cap entries/hash/scratch",
        mm.aEntries==mm.aInlineEntries && mm.nAlloc==MUTMAP_INLINE_ENTRIES
        && mm.aHash==0 && mm.aKeyHash==0 && mm.nHashAlloc==0
        && mm.aSortScratch==0 && mm.nSortScratchBytes==0 && mm.pArena!=0);
  /* prollyMutMapReleaseRetained drops remaining arena & order dir to 0 bytes. */
  prollyMutMapReleaseRetained(&mm);
  check("releaseRetained drops to 0 bytes",
        prollyMutMapRetainedBytes(&mm)==0 && mm.pArena==0 && mm.aOrder==0 && mm.aPos==0);
  /* Reusable again after releaseRetained. */
  check("post-releaseRetained insert", prollyMutMapInsert(&mm, 0, 0, 42, vbuf, 8)==SQLITE_OK);
  check("post-releaseRetained find",
        prollyMutMapFindRc(&mm, 0, 0, 42, &e)==SQLITE_OK && e!=0 && e->nVal==8);
  prollyMutMapFree(&mm);

  /* keepSorted over-cap reset + releaseRetained */
  prollyMutMapInitMode(&mm, 1, 1);
  mm.nAlloc = 70000;
  mm.aEntries = (ProllyMutMapEntry*)sqlite3_malloc64(16);
  prollyMutMapResetForReuse(&mm);
  check("reuse keepSorted over-cap resets to NULL", mm.aEntries==0 && mm.nAlloc==0);
  prollyMutMapReleaseRetained(&mm);
  check("releaseRetained keepSorted keeps NULL", mm.aEntries==0 && mm.nAlloc==0);
  prollyMutMapFree(&mm);

  /* 3. SQL-level multi-table reuse, >16 table cap, soft/hard heap limit eviction,
  **    and zero leaks after sqlite3_close(). */
  {
    sqlite3 *db = 0;
    char sql[256];
    int t, v = 0;
    sqlite3_int64 nDbBase = sqlite3_memory_used();
    check("reuse sql open", sqlite3_open(":memory:", &db)==SQLITE_OK && db!=0);
    if( db ){
      /* 18 tables exercises both <16 retain and >=16 tableEntryFreePending. */
      for(t=0; t<18; t++){
        sqlite3_snprintf((int)sizeof(sql), sql,
            "CREATE TABLE rt%d(id INTEGER PRIMARY KEY, x INT, s TEXT);"
            "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<200)"
            " INSERT INTO rt%d SELECT i, (i*37)%%200, printf('val_%04d', i) FROM c;",
            t, t, t);
        check("reuse sql create+fill", testExecSql(db, sql)==SQLITE_OK);
      }
      /* Repeated updates on rt0..rt3 reuse retained maps across commits. */
      for(i=0; i<3; i++){
        check("reuse sql update round", testExecSql(db,
            "BEGIN;"
            "UPDATE rt0 SET x = x + 1, s = s || 'a';"
            "UPDATE rt1 SET x = x + 2;"
            "DELETE FROM rt2 WHERE id > 150;"
            "INSERT INTO rt2 SELECT id + 500, id, 'new' FROM rt0 WHERE id <= 50;"
            "COMMIT;")==SQLITE_OK);
      }
      /* Tight soft_heap_limit exercises nTight < nBudget and eviction of pO! */
      sqlite3_soft_heap_limit64(sqlite3_memory_used() + 512 * 1024);
      check("reuse sql soft-limit flush", testExecSql(db,
          "BEGIN;"
          "UPDATE rt3 SET x = x + 10;"
          "COMMIT;")==SQLITE_OK);
      /* Tight hard_heap_limit with memory_used >= nLim/2 exercises nBudget=0! */
      {
        sqlite3_int64 cur = sqlite3_memory_used();
        sqlite3_hard_heap_limit64(cur + cur / 2);
        check("reuse sql hard-limit flush", testExecSql(db,
            "BEGIN;"
            "UPDATE rt4 SET x = x + 10;"
            "COMMIT;")==SQLITE_OK);
        sqlite3_hard_heap_limit64(0);
      }
      sqlite3_soft_heap_limit64(0);
      check("reuse sql rt0 count", testQueryInt(db, "SELECT count(*) FROM rt0;", &v)==SQLITE_OK && v==200);
      check("reuse sql integrity", testQueryInt(db,
          "SELECT count(*) FROM pragma_integrity_check WHERE integrity_check='ok';", &v)==SQLITE_OK && v==1);
      sqlite3_close(db);
    }
    check("reuse sql zero leaks after close", sqlite3_memory_used()==nDbBase);
  }

  sqlite3_free(huge);
  check("reuse test releases all memory", sqlite3_memory_used()==nMemBefore);
}

static void testSinglePassRadixEdgeCases(void){
  ProllyMutMap mm;
  ProllyMutMapIter it;
  u8 kbuf[48], vbuf[4] = {1, 2, 3, 4};
  int i, nPassCase;
  sqlite3_int64 nMemBefore = sqlite3_memory_used();

  /* 1. Varying 1, 2, 3, 4, and 8 bytes (tests all nPass specializations + odd/even pass copy). */
  for(nPassCase=1; nPassCase<=5; nPassCase++){
    int nKeys = nPassCase==1 ? 200 : 400;
    prollyMutMapInitMode(&mm, 1, 0);
    for(i=0; i<nKeys; i++){
      u32 r = (u32)(i * 2654435761u);
      u64 k;
      if( nPassCase==1 ) k = 0x1122334455667700ULL | (u64)((nKeys - i) & 0xff);
      else if( nPassCase==2 ) k = 0x1122334400550077ULL | ((u64)(r & 0xff) << 8) | ((u64)((r >> 8) & 0xff) << 24);
      else if( nPassCase==3 ) k = 0x1100330055007788ULL | ((u64)(r & 0xff) << 16) | ((u64)((r >> 8) & 0xff) << 32) | ((u64)((r >> 16) & 0xff) << 48);
      else if( nPassCase==4 ) k = 0x1100330055007700ULL | (u64)(r & 0xff) | ((u64)((r >> 8) & 0xff) << 16) | ((u64)((r >> 16) & 0xff) << 32) | ((u64)((r >> 24) & 0xff) << 48);
      else k = ((u64)r << 32) ^ (u64)(r * 2246822519u);
      check("radix pass-case ins", prollyMutMapInsert(&mm, 0, 0, (i64)k, vbuf, 4)==SQLITE_OK);
    }
    check("radix pass-case iterFirst", prollyMutMapIterFirst(&it, &mm)==SQLITE_OK);
    {
      i64 prev = SMALLEST_INT64;
      int cnt = 0;
      while( prollyMutMapIterValid(&it) ){
        i64 cur = prollyMutMapEntryIntKey(prollyMutMapIterEntry(&it));
        if( cnt>0 && cur<=prev ){ check("radix pass-case strictly ascending", 0); break; }
        prev = cur; cnt++;
        prollyMutMapIterNext(&it);
      }
      check("radix pass-case count", cnt==mm.nEntries);
    }
    prollyMutMapFree(&mm);
  }

  /* 2. Deep shared prefixes: 16B identical (top-level bDiff==0 + offset advance),
  **    mixed tie groups (>=128 recursive bAllSame==1, <128 quicksort, >32B fallback),
  **    plus savepoint undo + re-sort on reused map. */
  prollyMutMapInitMode(&mm, 0, 0);
  for(i=0; i<200; i++){
    memset(kbuf, 0x42, 40);
    kbuf[16] = (u8)((200 - i) >> 8);
    kbuf[17] = (u8)((200 - i) & 0xff);
    check("radix deep16 ins", prollyMutMapInsert(&mm, kbuf, 24, 0, vbuf, 4)==SQLITE_OK);
  }
  check("radix deep16 sort", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  verifyBlockInvariants("radix deep16 invariants", &mm);

  /* Reuse same map for mixed tie groups + >32B shared prefix + savepoint undo. */
  prollyMutMapResetForReuse(&mm);
  for(i=0; i<160; i++){
    memset(kbuf, 0x31, 40);
    kbuf[33] = (u8)(200 - i);
    kbuf[34] = (u8)(i & 0xff);
    check("radix >32B group A", prollyMutMapInsert(&mm, kbuf, 40, 0, vbuf, 4)==SQLITE_OK);
  }
  for(i=0; i<160; i++){
    memset(kbuf, 0x32, 40);
    kbuf[9] = (u8)(160 - i);
    kbuf[20] = (u8)((i * 13) & 0xff);
    check("radix recursive group B", prollyMutMapInsert(&mm, kbuf, 28, 0, vbuf, 4)==SQLITE_OK);
  }
  for(i=0; i<40; i++){
    memset(kbuf, 0x33, 20);
    kbuf[12] = (u8)(40 - i);
    check("radix small-tie group C", prollyMutMapInsert(&mm, kbuf, 16, 0, vbuf, 4)==SQLITE_OK);
  }
  prollyMutMapPushSavepoint(&mm, 1);
  for(i=0; i<50; i++){
    memset(kbuf, 0x32, 40);
    kbuf[9] = (u8)(200 + i);
    check("radix sp1 ins", prollyMutMapInsert(&mm, kbuf, 28, 0, vbuf, 4)==SQLITE_OK);
  }
  check("radix pre-rb sort", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  verifyBlockInvariants("radix pre-rb invariants", &mm);
  check("radix sp1 rollback", prollyMutMapRollbackToSavepoint(&mm, 1)==SQLITE_OK);
  check("radix post-rb sort", prollyMutMapEnsureOrder(&mm)==SQLITE_OK);
  check("radix post-rb count", mm.nEntries==360);
  verifyBlockInvariants("radix post-rb invariants", &mm);
  prollyMutMapFree(&mm);
  check("radix edge cases release all memory", sqlite3_memory_used()==nMemBefore);
}

int main(void){
  static const int prefixes[] = {0, 7, 8, 15, 16, 23, 24, 31, 32, 64, 128};
  int i, wide;
  testReinsertDeleteOom();
  testTwoLevelBlocksOom();
  sqlite3_initialize();
  testHashGrowthThresholds();
  testOverflowBounds();
  testLazyHashTransitionAndClear();
  testArenaPoolingAndOversize();
  testSavepointZeroCopyAndBytes();
  testNInsertsAndLazyOrder();
  testIdentityOrderGapAndInlineStorage();
  testPrefixHashAndSortKeyPrefixLen();
  testHashFirstNonStickyAndClearRetain();
  testExactSortScratchAnd15xGrowth();
  testResetForReuseAndRetainedBudget();
  testSinglePassRadixEdgeCases();
  testSqlDeleteOnlySeekAndUniquePrefixHash();
  testTwoLevelBlocksRandom50k(1);
  testTwoLevelBlocksRandom50k(0);
  testTwoLevelBlocksOrderedAndKeepSorted();
  testDeleteVerifyTrackingAndO1Verify();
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
