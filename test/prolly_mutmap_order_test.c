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
    check("verify-test chunker add", prollyChunkerAddStored(&ch, kbuf, 8, vbuf, 4, 0)==SQLITE_OK);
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
