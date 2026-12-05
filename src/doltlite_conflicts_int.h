#ifndef DOLTLITE_CONFLICTS_INT_H
#define DOLTLITE_CONFLICTS_INT_H

#include "doltlite_internal.h"
#include "doltlite_merge_int.h"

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
int doltliteConflictsResolveRegister(sqlite3 *db);

#endif
