#ifndef DOLTLITE_EXPORT_INT_H
#define DOLTLITE_EXPORT_INT_H

#include "sqliteInt.h"

#define DOLTLITE_VTAB_MODE_NONE         0
#define DOLTLITE_VTAB_MODE_RTREE        1
#define DOLTLITE_VTAB_MODE_FTS_CONTENT  2
#define DOLTLITE_VTAB_MODE_FTS_EXTERNAL 3
#define DOLTLITE_VTAB_MODE_SHADOW       4
#define DOLTLITE_VTAB_MODE_OTHER        5

int doltliteTextIsUtf8(const unsigned char *z, int n);
int doltliteVtabContentMode(const Table *t);
char *doltliteFormatStatement(const char *zSql, int bTrailingNewline);
const char *doltlitePickRowidAlias(Table *t);
int doltliteExportVtabInserts(
  sqlite3 *db,
  const char *zName,
  int bIncludeRowid,
  const char *zInsertPrefixFmt,
  int (*xEmitRow)(void *pCtx, const char *zPrefix, sqlite3_stmt *pStmt, int nCol),
  void *pCtx
);

#endif /* DOLTLITE_EXPORT_INT_H */
