#ifndef DOLTLITE_ADD_INT_H
#define DOLTLITE_ADD_INT_H

#include "doltlite_internal.h"

void addRemoveIndexEntriesOfTable(
  struct TableEntry *aStaged, int *pnStaged,
  SchemaEntry *aStagedSchema, int nStagedSchema, const char *zTable
);
int addAppendIndexEntriesOfTable(
  sqlite3_context *context,
  struct TableEntry **paStaged, int *pnStaged,
  struct TableEntry *aWorking, int nWorking,
  SchemaEntry *aWorkSchema, int nWorkSchema,
  const char *zTable
);
int doltliteStageNamedTables(
  sqlite3 *db, sqlite3_context *context, ChunkStore *cs,
  const ProllyHash *pWorkingHash, int argc, sqlite3_value **argv,
  int bForce, int bStageDrop
);
int doltliteAddStageAll(sqlite3 *db, sqlite3_context *context, int bForce);
int doltliteComposeStageAll(sqlite3*, sqlite3_context*, const ProllyHash*,
    const ProllyHash*, const ProllyHash*, int, ProllyHash*);
int doltliteDisjoinCatalogWithSchema(sqlite3 *db,
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged, int nStaged,
  SchemaEntry *aStagedSchema, int nStagedSchema);
int doltliteComposeAndInstallMaster(sqlite3 *db,
  struct TableEntry *aSrc, int nSrc,
  struct TableEntry **paDst, int *pnDst,
  const char **azTouched, int nTouched,
  int bSchemas, int bAlignToSrc, int bAllowEmptySrcMaster,
  char **pzErr);
int doltliteWriteCatalogEntries(sqlite3 *db, ChunkStore *cs,
  struct TableEntry *aEntries, int nEntries,
  const ProllyHash *pMetaSource, ProllyHash *pHashOut);

#endif /* DOLTLITE_ADD_INT_H */
