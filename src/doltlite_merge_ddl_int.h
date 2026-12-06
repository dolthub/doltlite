#ifndef DOLTLITE_MERGE_DDL_INT_H
#define DOLTLITE_MERGE_DDL_INT_H

#include "doltlite_merge_int.h"

/* Span of a single CHECK constraint clause found in CREATE TABLE SQL. */
typedef struct CheckClauseSpan CheckClauseSpan;
struct CheckClauseSpan {
  const char *zRawStart;
  const char *zRawEnd;
  const char *zExprStart;
  const char *zExprEnd;
  const char *zName;
  int nName;
};

int dlScanNextCheckSpan(
  const char *zSql,
  int *pOffset,
  CheckClauseSpan *pSpan
);

/* Table-level FOREIGN KEY text collected while composing a merge. */
typedef struct DlFk DlFk;
struct DlFk {
  char *zName;
  char *zRaw;
  char *zCols;
};

int dlColsAppend(char **pzCols, const char *zName, int bDequote, int nLen);
int dlCoresMatch(const char *zA, const char *zB, int bStripUnique);
int dlNeutralSame(const char *zA, const char *zB, int *pb);
int dlMergedNames(
  ParsedColumn *aAnc, int nAnc,
  ParsedColumn *aWin, int nWin,
  ParsedColumn *aOth, int nOth,
  char ***paz, int *pn
);
int dlUnionCols(
  ParsedColumn *a, int na, ParsedColumn *b, int nb, ParsedColumn *c, int nc,
  ParsedColumn **pp, int *pn
);
int dlRefClass(
  const char *zCols, char **azMerged, int nMerged,
  ParsedColumn *aWin, int nWin
);
int dlCutSpan(char **pzSql, const char *hit, const char *end);
int dlCutRaw(char **pzSql, const char *zRaw);
const char *dlFindClause(const char *zSql, const char *zRaw);
int dlRewriteColumns(
  const char *zSql, char **azName, char **azDef, int nRep,
  char **pzOut, int *pChanged
);
int dlDeferRaw(
  SchemaMergeAction *a, int n, const char *zTable, const char *zRaw
);
void dlFksFree(DlFk *a, int n);
int dlCollectFks(const char *zSql, DlFk **pp, int *pn);
int dlFkSame(const DlFk *a, const DlFk *b);
int dlFkCorresponds(const DlFk *a, const DlFk *b);
int dlPushRaw(char ***paz, int *pn, int *pAlloc, const char *z);
int dlTableOptions(
  const char *zSql, int *pnBody, int *pbStrict, int *pbWithoutRowid
);

#endif /* DOLTLITE_MERGE_DDL_INT_H */
