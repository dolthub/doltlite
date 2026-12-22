#ifndef DOLTLITE_CATALOG_TYPES_H
#define DOLTLITE_CATALOG_TYPES_H

#include "sqliteInt.h"
#include "prolly_hash.h"

typedef struct DoltliteReplaySeries DoltliteReplaySeries;
struct DoltliteReplaySeries {
  ProllyHash snapshot;
  ProllyHash staged;
  ProllyHash violations;
  ProllyHash remaining;
};

typedef struct DoltliteSessionVcSnapshot DoltliteSessionVcSnapshot;
struct DoltliteSessionVcSnapshot {
  ProllyHash stagedCatalog;
  u8 isMerging;
  u8 pendingReplayCommit;
  u8 replayKind;
  ProllyHash replaySnapshot;
  ProllyHash replayStaged;
  ProllyHash replayViolations;
  ProllyHash replayWorkingSetBasis;
  DoltliteReplaySeries replaySeries;
  ProllyHash mergeCommitHash;
  ProllyHash conflictsCatalogHash;
  ProllyHash constraintViolationsHash;
};

struct ProllyMutMap;

#define ORDERED_PLAN_NOCASE  0x01
#define ORDERED_PLAN_PENDING 0x04

typedef struct TableEntry TableEntry;
typedef struct SchemaEntry SchemaEntry;

struct TableEntry {
  Pgno iTable;
  Pgno iCommitTable;
  /* Set while a schema commit serializes: the table's addColOffset in its
  ** canonical SQL, or 0xffffffff when the in-place schema remap must not
  ** be used. Zero when canonicalizing changed nothing. */
  Pgno iCanonAddColOffset;
  /* Given when the table is created, from its name then, and kept when it
  ** is renamed. Zero on an index, and on a table not yet written. */
  u64 iIdent;
  ProllyHash root;
  ProllyHash schemaHash;
  u8 flags;
  u8 pendingFlushSeekEdits;
  u8 appendSeekFloorValid;
  i64 appendSeekFloor;
  ProllyHash appendSeekRoot;
  u8 tableRootKnown;
  u8 isTableRoot;
  u8 nocaseNulState;
  /* Which key columns of the index the memo was taken for collate NOCASE, so
  ** a flush can re-answer it without the Index that supplied the names. */
  u8 nocaseNulMaskValid;
  u32 nocaseNulMask;
  ProllyHash nocaseNulRoot;
  /* A plan was told this index is ordered by its NOCASE keys, and whether
  ** pending edits were part of that answer. The memos above can be dropped
  ** while such a plan is still cached. */
  u8 orderedPlanMask;
  u8 bHasMaxInsertedRowid;
  i64 iMaxInsertedRowid;
  u32 flushEpoch;
  char *zName;
  struct ProllyMutMap *pPending;
};
u64 catalogMintIdent(const struct TableEntry *aTables, int nTables,
                     const char *zName);

struct SchemaEntry {
  char *zName;
  char *zTblName;
  char *zSql;
  char *zType;
  Pgno iRootpage;
};

typedef struct DoltliteBranchCommitState DoltliteBranchCommitState;
struct DoltliteBranchCommitState {
  ProllyHash head;
  ProllyHash headCatalog;
  ProllyHash working;
  ProllyHash staged;
  ProllyHash workingSet;
  ProllyHash merge;
  ProllyHash conflicts;
  ProllyHash violations;
  u8 merging;
  u8 rebaseFlags;
  u8 onRebasePlan;
};

/* The authorizer judges the user's statement, not the statements a version
** control surface issues to implement it. Stock ALTER and VACUUM likewise
** rewrite sqlite_master without authorizing the rows they touch, so a
** sandboxing authorizer must not see, or be able to refuse, our internals.
** Calling the dolt_* function itself is still authorized as SQLITE_FUNCTION. */
typedef struct DoltliteAuthShield DoltliteAuthShield;
struct DoltliteAuthShield {
  sqlite3 *db;
  int nExprDepth;
#ifndef SQLITE_OMIT_AUTHORIZATION
  sqlite3_xauth xAuth;
#endif
};
void doltliteAuthShieldEnter(sqlite3 *db, DoltliteAuthShield *p);
void doltliteAuthShieldLeave(DoltliteAuthShield *p);

#endif
