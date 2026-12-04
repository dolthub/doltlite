#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_constraints_int.h"

/* Merge can pair a NOT NULL schema with a NULL from the other side.
** Use typeof(c)='null': IS NULL is strength-reduced away on NOT NULL
** columns, so the obvious query never sees these rows. */

int doltliteDetectMergeNotNullViolations(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  int *pnFound,
  const char **azTables,
  int nTables
){
  return doltliteDetectMergeColumnFlagViolations(
      db, pAncCatHash, pzErrMsg, pnFound, azTables, nTables, 0);
}

#endif
