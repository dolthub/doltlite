#ifndef DOLTLITE_CHECKOUT_INT_H
#define DOLTLITE_CHECKOUT_INT_H

#include "doltlite_internal.h"

int doltliteCheckoutTables(
  sqlite3 *db, sqlite3_context *context, const char *zSourceRef,
  sqlite3_value **argv, int iFirstName, int nNames,
  char **pzMissing, int bSourceHead, int bDropIfAbsent
);
int doltliteRefuseShadowTableArgs(
  sqlite3_context*, sqlite3*, sqlite3_value**, int, int
);
int doltliteRefuseShadowTableArgsFromRef(
  sqlite3_context*, sqlite3*, const char*, sqlite3_value**, int, int
);
int doltliteCheckoutRebuildTable(
  sqlite3 *db, const char *zName, int hasCurrent, const char *zSourceSql
);
int doltliteCheckoutDot(
  sqlite3 *db, sqlite3_context *context, const char *zSourceRef,
  char **pzMissing
);
int doltliteCheckoutDropSchemas(sqlite3 *db, sqlite3_context *context);
int doltliteCheckoutRestoreSchemas(
  sqlite3 *db, sqlite3_context *context,
  struct SchemaEntry *aSourceSchema, int nSourceSchema
);
int doltliteCheckoutReconcileTableIndexes(
  sqlite3 *db,
  struct SchemaEntry *aSourceSchema,
  int nSourceSchema,
  const char *zTable
);
int doltliteCheckoutBranchForRebase(sqlite3 *db, const char *zBranch);
int doltliteCheckoutPersistedRebase(sqlite3 *db, const char *zBranch);
int doltliteCheckoutBranchForRebaseWithOldCatalog(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pOldCatHash
);

#endif
