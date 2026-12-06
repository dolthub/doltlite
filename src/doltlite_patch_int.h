#ifndef DOLTLITE_PATCH_INT_H
#define DOLTLITE_PATCH_INT_H

#include "sqliteInt.h"
#include "doltlite_internal.h"
#include "doltlite_export_int.h"
#include "doltlite_record.h"

typedef struct PatchRow PatchRow;
typedef struct PatchCursor PatchCursor;
typedef struct PatchTable PatchTable;
typedef struct PatchSchema PatchSchema;

struct PatchRow {
  char *zTable;
  char *zType;
  char *zSql;
};

struct PatchCursor {
  DoltliteRowCursor row;
  PatchRow *aRow;
  int nAlloc;
  char *zFrom;
  char *zTo;
};

struct PatchTable {
  SchemaEntry *pFromSchema;
  SchemaEntry *pToSchema;
  struct TableEntry *pFromTable;
  struct TableEntry *pToTable;
  const char *zFromName;
  const char *zToName;
  int isVirtual;
  int isShadowVtab;
  int vtabDataChanged;
  int isFkParent;
  int isFkChild;
  int bHasUnique;
  int vtabNeedsRebuild;
};

struct PatchSchema {
  sqlite3 *db;
  Table *pTab;
  DoltliteColInfo col;
  int *aPk;
};

/* Defined in doltlite_patch.c */
int patchAppendRow(
  PatchCursor *pCur,
  const char *zTable,
  const char *zType,
  const char *zSql
);

/* Defined in doltlite_patch_schema.c */
SchemaEntry *patchFindTableSchema(
  SchemaEntry *a,
  int n,
  const char *zName
);
int patchBuildTables(
  sqlite3 *db,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  struct TableEntry *aFromTable, int nFromTable,
  struct TableEntry *aToTable, int nToTable,
  PatchTable **ppTable, int *pnTable
);
int patchOrderTables(
  PatchTable *aTable, int nTable,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  int *pnFkEdge, int *pbAnyFkUnique
);
void patchSchemaClear(PatchSchema *p);
int patchSchemaLoad(const SchemaEntry *pEntry, PatchSchema *pOut);
int patchAppendAssociated(
  PatchCursor *pCur,
  const char *zTable,
  SchemaEntry *aSchema,
  int nSchema
);
int patchAppendAllObjectDrops(
  PatchCursor *pCur,
  const char *zTable,
  SchemaEntry *aFrom, int nFrom
);
int patchAppendObjectDrops(
  PatchCursor *pCur,
  const char *zTable,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo
);
int patchAppendIndexCreates(
  PatchCursor *pCur,
  const char *zTable,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo
);
int patchAppendViewTriggers(
  PatchCursor *pCur,
  const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int bDrop, int *pFound
);
int patchAppendViewObjects(
  PatchCursor *pCur,
  const char *zFilter,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  int bDrop, int *pFound
);
int patchAppendTargetTriggers(
  PatchCursor *pCur,
  const PatchTable *pTable,
  SchemaEntry *aTo,
  int nTo
);
int patchObjectsDiffer(
  const char *zTable,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo
);
int patchNativeAlter(
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  char **pzAlter,
  int *piAddedDefault
);

#endif
