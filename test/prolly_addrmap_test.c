#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_addrmap.h"
#include "prolly_mutate.h"
#include "prolly_overflow.h"
#include "prolly_chunk_walk.h"
#include "chunk_store.h"
#include "lib/c_test_common.h"

static int prollyAddrMapGet(
  ChunkStore *cs, ProllyCache *pCache, const ProllyHash *pRoot,
  const u8 *pKey, int nKey,
  u8 **ppVal, int *pnVal
){
  ProllyCursor cur;
  int res = 0;
  int rc;
  *ppVal = 0;
  *pnVal = -1;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  prollyCursorInit(&cur, cs, pCache, pRoot, PROLLY_ADDRMAP_FLAGS);
  rc = prollyCursorSeekBlob(&cur, pKey, nKey, &res);
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ){
      u8 *p = sqlite3_malloc64((sqlite3_uint64)nVal + 1);
      if( !p ){
        rc = SQLITE_NOMEM;
      }else{
        if( nVal>0 ) memcpy(p, pVal, (size_t)nVal);
        p[nVal] = 0;
        *ppVal = p;
        *pnVal = nVal;
      }
    }
  }
  prollyCursorClose(&cur);
  return rc;
}

static int addrMapEditOne(
  ChunkStore *cs, ProllyCache *pCache, const ProllyHash *pRoot,
  const u8 *pKey, int nKey, const u8 *pVal, int nVal, int bDelete,
  ProllyHash *pNewRoot
){
  ProllyMutMap mm;
  int rc = prollyMutMapInit(&mm, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = bDelete ? prollyMutMapDelete(&mm, pKey, nKey, 0)
               : prollyMutMapInsert(&mm, pKey, nKey, 0, pVal, nVal);
  if( rc==SQLITE_OK ){
    rc = prollyAddrMapApply(cs, pCache, pRoot, &mm, pNewRoot);
  }
  prollyMutMapFree(&mm);
  return rc;
}

static int prollyAddrMapPut(
  ChunkStore *cs, ProllyCache *pCache, const ProllyHash *pRoot,
  const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  ProllyHash *pNewRoot
){
  if( nVal<1 || pVal[0]==0 ) return SQLITE_MISUSE;
  return addrMapEditOne(cs, pCache, pRoot, pKey, nKey, pVal, nVal, 0,
                        pNewRoot);
}

static int prollyAddrMapDelete(
  ChunkStore *cs, ProllyCache *pCache, const ProllyHash *pRoot,
  const u8 *pKey, int nKey,
  ProllyHash *pNewRoot
){
  return addrMapEditOne(cs, pCache, pRoot, pKey, nKey, 0, 0, 1, pNewRoot);
}


static void fillHash(ProllyHash *h, int seed){
  int i;
  for(i=0; i<PROLLY_HASH_SIZE; i++) h->data[i] = (u8)(seed*31 + i + 1);
}

static int putEntry(
  ChunkStore *cs, ProllyCache *pCache, ProllyHash *pRoot,
  const char *zKey, const ProllyHash *aAddr, int nAddr,
  const u8 *pPayload, int nPayload
){
  u8 *pVal = 0;
  int nVal = 0;
  ProllyHash next;
  int rc = prollyAddrMapEncode(aAddr, nAddr, pPayload, nPayload, &pVal, &nVal);
  if( rc==SQLITE_OK ){
    rc = prollyAddrMapPut(cs, pCache, pRoot, (const u8*)zKey,
                          (int)strlen(zKey), pVal, nVal, &next);
  }
  sqlite3_free(pVal);
  if( rc==SQLITE_OK ) *pRoot = next;
  return rc;
}

typedef struct Seen Seen;
struct Seen {
  ProllyHash a[64];
  int n;
};

static int seenChild(void *ctx, const ProllyHash *h){
  Seen *p = (Seen*)ctx;
  if( p->n<64 ) p->a[p->n++] = *h;
  return SQLITE_OK;
}

static int seenHas(const Seen *p, const ProllyHash *h){
  int i;
  for(i=0; i<p->n; i++){
    if( memcmp(p->a[i].data, h->data, PROLLY_HASH_SIZE)==0 ) return 1;
  }
  return 0;
}

static void test_values(void){
  ProllyHash a[3];
  const u8 *pAddr, *pPayload;
  u8 *pVal = 0;
  int nVal = 0, nAddr = 0, nPayload = 0, rc;
  fillHash(&a[0], 1); fillHash(&a[1], 2); fillHash(&a[2], 3);

  rc = prollyAddrMapEncode(a, 3, (const u8*)"tail", 4, &pVal, &nVal);
  check("encode", rc==SQLITE_OK && nVal==1+3*PROLLY_HASH_SIZE+4);
  check("encoded value is never an out-of-band reference",
        pVal && !prollyValueIsOverflow(pVal, nVal));
  rc = prollyAddrMapDecode(pVal, nVal, &pAddr, &nAddr, &pPayload, &nPayload);
  check("decode", rc==SQLITE_OK && nAddr==3 && nPayload==4
        && memcmp(pAddr, a, 3*PROLLY_HASH_SIZE)==0
        && memcmp(pPayload, "tail", 4)==0);
  check("truncated value is corrupt",
        prollyAddrMapDecode(pVal, 1+2*PROLLY_HASH_SIZE, &pAddr, &nAddr,
                            &pPayload, &nPayload)==SQLITE_CORRUPT);
  sqlite3_free(pVal);

  rc = prollyAddrMapEncode(0, 0, 0, 0, &pVal, &nVal);
  check("empty value", rc==SQLITE_OK && nVal==1 && pVal[0]==1);
  sqlite3_free(pVal);
  check("too many addresses refused",
        prollyAddrMapEncode(a, PROLLY_ADDRMAP_MAX_ADDRS+1, 0, 0, &pVal, &nVal)
          ==SQLITE_MISUSE);
}

static void test_map(void){
  ChunkStore cs;
  ProllyCache cache;
  ProllyHash root, a[2], rootA, rootB;
  u8 *pVal = 0;
  int nVal = 0, rc, i;
  char zKey[32];
  u8 *pBig;
  int nBig = 200000;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:",
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                      | SQLITE_OPEN_MAIN_DB);
  check("open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  rc = prollyCacheInit(&cache, 1024*1024);
  check("cache", rc==SQLITE_OK);
  memset(&root, 0, sizeof(root));
  fillHash(&a[0], 7); fillHash(&a[1], 8);

  rc = prollyAddrMapGet(&cs, &cache, &root, (const u8*)"x", 1, &pVal, &nVal);
  check("get from empty map", rc==SQLITE_OK && pVal==0 && nVal==-1);

  for(i=0; i<5000 && rc==SQLITE_OK; i++){
    sqlite3_snprintf(sizeof(zKey), zKey, "b/branch%05d", (i*7919)%5000);
    rc = putEntry(&cs, &cache, &root, zKey, a, 2, (const u8*)zKey,
                  (int)strlen(zKey));
  }
  check("insert 5000 keys one at a time", rc==SQLITE_OK);
  rootA = root;

  rc = prollyAddrMapGet(&cs, &cache, &root, (const u8*)"b/branch01234", 13,
                        &pVal, &nVal);
  {
    const u8 *pAddr = 0, *pPayload = 0;
    int nAddr = 0, nPayload = 0;
    int ok = rc==SQLITE_OK && pVal
          && prollyAddrMapDecode(pVal, nVal, &pAddr, &nAddr, &pPayload,
                                 &nPayload)==SQLITE_OK
          && nAddr==2 && nPayload==13
          && memcmp(pPayload, "b/branch01234", 13)==0;
    check("get one of many", ok);
  }
  sqlite3_free(pVal);
  rc = prollyAddrMapGet(&cs, &cache, &root, (const u8*)"b/branch0123", 12,
                        &pVal, &nVal);
  check("a prefix of a key is absent", rc==SQLITE_OK && pVal==0);

  /* The same entries in another order give the same tree. */
  memset(&rootB, 0, sizeof(rootB));
  rc = SQLITE_OK;
  for(i=4999; i>=0 && rc==SQLITE_OK; i--){
    sqlite3_snprintf(sizeof(zKey), zKey, "b/branch%05d", i);
    rc = putEntry(&cs, &cache, &rootB, zKey, a, 2, (const u8*)zKey,
                  (int)strlen(zKey));
  }
  check("history independent",
        rc==SQLITE_OK && memcmp(&rootA, &rootB, sizeof(rootA))==0);

  rc = prollyAddrMapDelete(&cs, &cache, &root, (const u8*)"b/branch01234", 13,
                           &root);
  check("delete", rc==SQLITE_OK);
  rc = prollyAddrMapGet(&cs, &cache, &root, (const u8*)"b/branch01234", 13,
                        &pVal, &nVal);
  check("deleted key is absent", rc==SQLITE_OK && pVal==0);
  rc = putEntry(&cs, &cache, &root, "b/branch01234", a, 2,
                (const u8*)"b/branch01234", 13);
  check("put back restores the tree",
        rc==SQLITE_OK && memcmp(&root, &rootA, sizeof(root))==0);

  /* A value too long for a leaf keeps its addresses where a walker that
  ** has only the leaf can find them. */
  pBig = sqlite3_malloc(nBig);
  for(i=0; i<nBig; i++) pBig[i] = (u8)(i*13 + 5);
  rc = putEntry(&cs, &cache, &root, "t/long", a, 2, pBig, nBig);
  check("put a long value", rc==SQLITE_OK);
  rc = prollyAddrMapGet(&cs, &cache, &root, (const u8*)"t/long", 6, &pVal,
                        &nVal);
  {
    const u8 *pAddr = 0, *pPayload = 0;
    int nAddr = 0, nPayload = 0;
    int ok = rc==SQLITE_OK && pVal
          && prollyAddrMapDecode(pVal, nVal, &pAddr, &nAddr, &pPayload,
                                 &nPayload)==SQLITE_OK
          && nAddr==2 && nPayload==nBig && memcmp(pPayload, pBig, nBig)==0;
    check("long value reads back whole", ok);
  }
  sqlite3_free(pVal);
  sqlite3_free(pBig);

  {
    ProllyCursor cur;
    int res = 0, found = 0, wrong = 0;
    Seen seen;
    prollyCursorInit(&cur, &cs, &cache, &root, PROLLY_ADDRMAP_FLAGS);
    rc = prollyCursorSeekBlob(&cur, (const u8*)"t/long", 6, &res);
    if( rc==SQLITE_OK && res==0 ){
      u8 *pNode = 0;
      int nNode = 0;
      ProllyHash leaf = cur.aLevel[cur.iLevel].pEntry->hash;
      rc = chunkStoreGet(&cs, &leaf, &pNode, &nNode);
      memset(&seen, 0, sizeof(seen));
      if( rc==SQLITE_OK ){
        rc = doltliteEnumerateChunkChildren(pNode, nNode, seenChild, &seen);
      }
      found = rc==SQLITE_OK && seenHas(&seen, &a[0]) && seenHas(&seen, &a[1]);
      sqlite3_free(pNode);
    }else{
      wrong = 1;
    }
    prollyCursorClose(&cur);
    check("walker finds the addresses in a leaf", found && !wrong);
  }

  prollyCacheFree(&cache);
  chunkStoreClose(&cs);
}

int main(void){
  sqlite3_initialize();
  test_values();
  test_map();
  return dlTestSummary();
}
