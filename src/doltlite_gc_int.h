#ifndef DOLTLITE_GC_INT_H
#define DOLTLITE_GC_INT_H

#include "sqliteInt.h"
#include "chunk_store.h"
#include "chunk_store_int.h"

typedef struct GcSlots GcSlots;
struct GcSlots {
  i64 *a;
  sqlite3_file *pFile;
};

typedef struct GcMarks GcMarks;
struct GcMarks {
  ChunkIndexSpool *pIndex;
  Bitvec *pBits;
  int nEntries;
  int keepAll;
  GcSlots order;
  int nOrder;
};

/* Defined in doltlite_gc.c */
int doltliteGcMarksInit(GcMarks *p, ChunkStore *cs);
void doltliteGcMarksFree(GcMarks *p);
int doltliteGcMarkReachable(sqlite3 *db, ChunkStore *cs, GcMarks *marked);
/* What a compacted file holds, in the terms a store that adopts it needs. */
typedef struct GcCompacted {
  int nKept;
  i64 nData;
  i64 finalSize;
  WalState wal;
  ChunkIndexLazy lazy;
} GcCompacted;
int doltliteGcLockAndRefresh(
  sqlite3 *db,
  ChunkStore *cs,
  int bBusyRetry,
  int *pChanged
);
int doltliteGcWriteCompactedTo(
  ChunkStore *cs,
  GcMarks *marked,
  sqlite3_vfs *pVfs,
  const char *zPath,
  int bDeleteExisting,
  int *pbTargetNonEmpty,
  sqlite3_file **ppFileOut,
  GcCompacted *pOut
);

#endif
