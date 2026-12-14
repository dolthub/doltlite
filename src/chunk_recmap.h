#ifndef DOLTLITE_CHUNK_RECMAP_H
#define DOLTLITE_CHUNK_RECMAP_H

#include "chunk_store.h"

/* A record the engine reads and writes whole, stored as an address map with
** an entry per item. A codec says what the record's items are and how each
** becomes a key and a value; this layer keeps the map, edits the entries a
** new record changed, and puts a record back together from the map.
**
** Items come in groups, in the record's order: every item of group 0, then
** group 1, and so on. Nothing in the map says where in its group an item
** was, so two records that hold the same items have the same map, and the
** record a map gives back lists each group in key order. */
#define RECMAP_MAX_GROUP 8

typedef struct RecMapEnt RecMapEnt;
struct RecMapEnt {
  u8 group;
  u32 idx;
  /* Which one this is of a run of items a codec gives the same key. */
  u32 nth;
  int off;
  int end;
};

typedef struct RecMapItem RecMapItem;
struct RecMapItem {
  int iKey;
  int nKey;
  int iVal;
  int nVal;
};

/* What a map held, grouped and in key order. Keys and values are offsets
** into pBuf. */
typedef struct RecMapLoad RecMapLoad;
struct RecMapLoad {
  u8 *pBuf;
  i64 nBuf;
  i64 nAlloc;
  RecMapItem *aItem[RECMAP_MAX_GROUP];
  int nItem[RECMAP_MAX_GROUP];
  int nItemAlloc[RECMAP_MAX_GROUP];
};

typedef struct RecMapCodec RecMapCodec;
struct RecMapCodec {
  int nGroup;
  /* The record's items in order. *paEnt is from sqlite3_malloc(). */
  int (*xParse)(const u8 *p, int n, RecMapEnt **paEnt, int *pnEnt);
  /* An item's key, and its value when ppVal is given. */
  int (*xKeyValue)(const u8 *p, const RecMapEnt *pEnt,
                   u8 **ppKey, int *pnKey, u8 **ppVal, int *pnVal);
  /* The group a key belongs to, or -1. */
  int (*xGroup)(const u8 *pKey, int nKey);
  /* Writes the record; with pOut NULL it only measures. */
  int (*xEmit)(const RecMapLoad *p, u8 *pOut, i64 *pnOut);
};

int csRecMapPut(ChunkStore *cs, void **ppCache, const RecMapCodec *pCodec,
                const u8 *pBlob, int nBlob, ProllyHash *pOut);
int csRecMapGet(ChunkStore *cs, void **ppCache, const RecMapCodec *pCodec,
                const ProllyHash *pHash, u8 **ppBlob, int *pnBlob);
/* One item to store in, or remove from, a record's map. p holds the item
** at ent.off..ent.end; ent.idx is its position in its group. */
typedef struct RecMapEdit RecMapEdit;
struct RecMapEdit {
  const u8 *p;
  RecMapEnt ent;
  int bDelete;
};
/* The map pBase with the edits applied. It is the map csRecMapPut() gives
** the record those edits turn pBase's record into. */
int csRecMapEdit(ChunkStore *cs, void **ppCache, const RecMapCodec *pCodec,
                 const ProllyHash *pBase, const RecMapEdit *aEdit, int nEdit,
                 ProllyHash *pOut);
/* The value a map holds for a key, from sqlite3_malloc(); *ppVal is NULL
** when the map has no such key. */
int csRecMapFind(ChunkStore *cs, void **ppCache, const ProllyHash *pRoot,
                 const u8 *pKey, int nKey, u8 **ppVal, int *pnVal);
/* The address csRecMapPut() would give the record. */
int csRecMapAddress(const RecMapCodec *pCodec, const u8 *pBlob, int nBlob,
                    ProllyHash *pOut);
/* True, with the address, when the cache holds this record. */
int csRecMapCachedAddress(ChunkStore *cs, void **ppCache, const u8 *pBlob,
                          int nBlob, ProllyHash *pOut);
void csRecMapCacheFree(void **ppCache);

#endif
