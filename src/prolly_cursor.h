
#ifndef SQLITE_PROLLY_CURSOR_H
#define SQLITE_PROLLY_CURSOR_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "prolly_cache.h"
#include "chunk_store.h"

#define PROLLY_CURSOR_MAX_DEPTH 20

typedef struct ProllyCursor ProllyCursor;
typedef struct ProllyCursorLevel ProllyCursorLevel;

struct ProllyCursorLevel {
  ProllyCacheEntry *pEntry;
  int idx;
};

struct ProllyCursor {
  ChunkStore *pStore;
  ProllyCache *pCache;
  ProllyHash root;
  u8 flags;
  u8 bAllowSparse;
  u8 bAllowPrefix;
  u8 nAdvance;
  u8 bLargeScan;
  u8 bDropScan;
  u8 bScanFromStart;
  u8 bWriteScan;
  u8 nFarSeek;

  int iLevel;
  ProllyCursorLevel aLevel[PROLLY_CURSOR_MAX_DEPTH];

  u8 eState;
  /* One restored prefix. OP_Column holds this until the cursor moves. */
  u8 aPrefixExpand[PROLLY_PREFIX_EXPAND + PROLLY_NODE_BUFFER_SLOP];
  /* The last value prollyCursorValueFull() had to fetch. */
  u8 *pFullVal;
};

#define PROLLY_CURSOR_VALID    0
#define PROLLY_CURSOR_INVALID  1
#define PROLLY_CURSOR_EOF      2

void prollyCursorInit(ProllyCursor *cur, ChunkStore *pStore,
                      ProllyCache *pCache, const ProllyHash *pRoot, u8 flags);
void prollyCursorAllowSparse(ProllyCursor *cur, int bAllowSparse);

int prollyCursorFirst(ProllyCursor *cur, int *pRes);

int prollyCursorLast(ProllyCursor *cur, int *pRes);

int prollyCursorNext(ProllyCursor *cur);

int prollyCursorPrev(ProllyCursor *cur);

int prollyCursorSeekInt(ProllyCursor *cur, i64 intKey, int *pRes);

int prollyCursorSeekBlob(ProllyCursor *cur,
                         const u8 *pKey, int nKey, int *pRes);

int prollyCursorIsValid(ProllyCursor *cur);

void prollyCursorKey(ProllyCursor *cur, const u8 **ppKey, int *pnKey);

i64 prollyCursorIntKey(ProllyCursor *cur);

void prollyCursorValue(ProllyCursor *cur, const u8 **ppVal, int *pnVal);

/* The value itself where prollyCursorValue() would give a reference to it.
** It stays valid until the next call on this cursor or its close. */
int prollyCursorValueFull(ProllyCursor *cur, const u8 **ppVal, int *pnVal);

void prollyCursorReleaseAll(ProllyCursor *cur);

void prollyCursorClose(ProllyCursor *cur);

int prollySubtreeCount(ChunkStore *pStore, ProllyCache *pCache,
                       const ProllyHash *pHash, u64 *pCount);

/* Cache get, faulting from the store. Caller must release *ppEntry. */
int prollyLoadNode(ChunkStore *pStore, ProllyCache *pCache,
                   const ProllyHash *pHash, ProllyCacheEntry **ppEntry);

#endif
