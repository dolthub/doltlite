#ifndef DOLTLITE_CONFLICTS_INT_H
#define DOLTLITE_CONFLICTS_INT_H

#include "doltlite_internal.h"
#include "doltlite_merge_int.h"
#include "doltlite_framed.h"

typedef DoltliteConflictTable ConflictTableInfo;

#define CF_SCHEMA_OBJECT_VIEW    1
#define CF_SCHEMA_OBJECT_TRIGGER 2

typedef struct ConflictSchemaSides ConflictSchemaSides;
struct ConflictSchemaSides {
  SchemaEntry *aBase;
  int nBase;
  SchemaEntry *aOurs;
  int nOurs;
  SchemaEntry *aTheirs;
  int nTheirs;
  int hasSides;
};

/* Defined in doltlite_conflicts.c */
sqlite3_int64 doltliteConflictRowid(const DoltliteConflictRow *cr);
const DlFramedCodec *doltliteConflictCodec(void);
void doltliteConflictsFreeTablesVoid(void *aTables, int nTables);
int doltliteConflictsStoreBytes(
  sqlite3 *db,
  ChunkStore *cs,
  const u8 *pData,
  int nData,
  int nTables
);
int doltliteConflictsLoadAll(
  sqlite3 *db,
  ChunkStore *cs,
  ConflictTableInfo **ppTables,
  int *pnTables
);
int doltliteConflictsLoadTable(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  ConflictTableInfo *pTable,
  int *pFound
);
void doltliteConflictsFreeTable(ConflictTableInfo *pTable);
void doltliteConflictsFreeTables(ConflictTableInfo *aTables, int nTables);
int doltliteConflictsRemoveTable(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  int *pFound
);
SchemaEntry *doltliteConflictsSchemaTableEntry(
  SchemaEntry *aSchema,
  int nSchema,
  const char *zTable
);
void doltliteConflictsFreeSchemaSides(ConflictSchemaSides *pSides);
int doltliteConflictsLoadSchemaSides(
  sqlite3 *db,
  ConflictSchemaSides *pSides
);
int doltliteConflictsSchemaObjectType(
  const ConflictSchemaSides *pSides,
  const char *zName
);

/* Defined in doltlite_conflicts_resolve.c */
void doltliteConflictsResolveRegisterBuiltins(void);

#endif
