
#ifndef SQLITE_PROLLY_CHUNK_WALK_H
#define SQLITE_PROLLY_CHUNK_WALK_H

#include "sqliteInt.h"
#include "prolly_hash.h"

typedef enum {
  CHUNK_UNKNOWN = 0,
  CHUNK_COMMIT,
  CHUNK_PROLLY_NODE,
  CHUNK_CATALOG,
  CHUNK_WORKING_SET,
  CHUNK_REFS,
  CHUNK_CONFLICTS,
  CHUNK_CONSTRAINT_VIOLATIONS,
  CHUNK_OVERFLOW_DATA,
  CHUNK_OVERFLOW_INDEX,
  CHUNK_REFS_SEGMENT,
  CHUNK_CATALOG_HEADER,
  CHUNK_CATALOG_SEGMENT,
  CHUNK_SEGMENT_INDEX
} DoltliteChunkType;

typedef int (*DoltliteChildCb)(void *ctx, const ProllyHash *pHash);

DoltliteChunkType doltliteClassifyChunk(const u8 *data, int nData);

int doltliteEnumerateChunkChildren(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  void *ctx
);

/* As above, with xLeaf called in place of xChild for a child the parent
** says has no children of its own. */
int doltliteEnumerateChunkChildrenEx(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  DoltliteChildCb xLeaf,
  void *ctx
);

#endif
