#ifndef DOLTLITE_DIFF_VTAB_H
#define DOLTLITE_DIFF_VTAB_H

#include "doltlite_internal.h"

#define DOLTLITE_RANGE_F_TABLE_ARG  0x01
#define DOLTLITE_RANGE_F_TIMESTAMPS 0x02
#define DOLTLITE_RANGE_F_LABELS     0x04
#define DOLTLITE_RANGE_F_MAP_CS_ERR 0x08

#define DOLTLITE_RANGE_ERR_DIFF_STAT   0
#define DOLTLITE_RANGE_ERR_SCHEMA_DIFF 1
#define DOLTLITE_RANGE_ERR_PATCH       2
#define DOLTLITE_RANGE_ERR_DIFF_TABLE  3
#define DOLTLITE_RANGE_ERR_SCHEMAS     4

typedef struct DoltliteRefEnd DoltliteRefEnd;
struct DoltliteRefEnd {
  ProllyHash catHash;
  ProllyHash commitHash;
  char zLabel[PROLLY_HASH_SIZE*2+1];
  i64 date;
  u8 isWorking;
  u8 isStaged;
  u8 hasDate;
};

typedef struct DoltliteRefRange DoltliteRefRange;
struct DoltliteRefRange {
  DoltliteRefEnd from;
  DoltliteRefEnd to;
  const char *zTableFilter;
  int rangeType;
};

typedef struct DoltliteRefRangeOpts DoltliteRefRangeOpts;
struct DoltliteRefRangeOpts {
  const char *zVtabPrefix;
  const char *zVtabSuffix;
  int eErrStyle;
  int flags;
};

int doltliteResolveRefRange(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  int idxMask,
  int argc,
  sqlite3_value **argv,
  const DoltliteRefRangeOpts *pOpts,
  DoltliteRefRange *pOut
);

/* Shallow copies of the virtual-table rows of aSchema: the strings stay owned
** by aSchema, so release *paVtab with sqlite3_free() before aSchema. */
int doltliteSchemaVtabView(
  const SchemaEntry *aSchema, int nSchema, SchemaEntry **paVtab, int *pnVtab
);

typedef struct DoltliteCatalogView DoltliteCatalogView;
struct DoltliteCatalogView {
  struct TableEntry *aCat;
  int nCat;
  SchemaEntry *aSchema;
  int nSchema;
  SchemaEntry *aVtab;
  int nVtab;
  AddNameIndex idx;
};

#define DOLTLITE_CATVIEW_TABLES 0x01
#define DOLTLITE_CATVIEW_SCHEMA 0x02
#define DOLTLITE_CATVIEW_VTAB   0x04
#define DOLTLITE_CATVIEW_INDEX  0x08

void doltliteCatalogViewClear(DoltliteCatalogView *p);
int doltliteCatalogViewLoad(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  int flags,
  DoltliteCatalogView *p
);
int doltliteCatalogViewLoadPair(
  sqlite3 *db,
  const ProllyHash *pFromCat,
  const ProllyHash *pToCat,
  int flags,
  DoltliteCatalogView *pFrom,
  DoltliteCatalogView *pTo
);

int doltliteCatalogMasterRoots(
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const ProllyHash **ppOld, u8 *pOldFlags,
  const ProllyHash **ppNew, u8 *pNewFlags
);
int doltliteCountRootRows(sqlite3 *db, const ProllyHash *pRoot, i64 *pnRow);
void doltliteVtabCompareShadows(
  sqlite3 *db,
  const SchemaEntry *pFromVtab, struct TableEntry *aFrom, int nFrom,
  const SchemaEntry *pToVtab, struct TableEntry *aTo, int nTo,
  int *pbDataChanged, int *pbSchemaChanged
);
int doltliteVtabShadowsHaveRows(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  struct TableEntry *aTables,
  int nTables,
  int *pHasRows
);
int doltliteMasterHasViewOrTrigger(
  sqlite3 *db,
  const ProllyHash *pMasterRoot,
  u8 masterFlags,
  int *pFound
);
int doltliteMasterViewTriggerRowsDiffer(sqlite3 *db, const ProllyHash *pOldRoot,
                                        const ProllyHash *pNewRoot, u8 flags,
                                        int *pDiffer);
int doltliteSchemasRowDiff(
  sqlite3 *db,
  const ProllyHash *pOldRoot, u8 oldFlags,
  const ProllyHash *pNewRoot, u8 newFlags,
  int *pOldCount, int *pNewCount,
  int *pAdded, int *pDeleted, int *pModified
);
int doltliteCatalogRenamePartner(
  sqlite3 *db,
  const struct TableEntry *aBase, int nBase,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const struct TableEntry *pKnown,
  int bKnownIsFrom,
  struct TableEntry **ppMate
);

#endif /* DOLTLITE_DIFF_VTAB_H */
