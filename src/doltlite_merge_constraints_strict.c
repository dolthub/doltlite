#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_constraints_int.h"

/* Merge can pair a STRICT schema with a forbidden stored type. NULL
** is the NOT NULL detector's; ANY admits everything. */

int doltliteDetectMergeStrictViolations(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  int *pnFound,
  const char **azTables,
  int nTables
){
  return doltliteDetectMergeColumnFlagViolations(
      db, pAncCatHash, pzErrMsg, pnFound, azTables, nTables, 1);
}

#endif
