#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_constraints_int.h"
#include "doltlite_merge_ddl_int.h"

static int nextCheckClause(
  const char *zSql, int *pOffset, char **pzExpr, char **pzName
){
  CheckClauseSpan span;
  int got;

  *pzExpr = 0;
  *pzName = 0;
  got = dlScanNextCheckSpan(zSql, pOffset, &span);
  if( got<=0 ) return got;
  *pzExpr = sqlite3_mprintf("%.*s",
      (int)(span.zExprEnd - span.zExprStart), span.zExprStart);
  if( !*pzExpr ) return -SQLITE_NOMEM;
  if( span.zName ){
    *pzName = sqlite3_mprintf("%.*s", span.nName, span.zName);
    if( !*pzName ){
      sqlite3_free(*pzExpr);
      *pzExpr = 0;
      return -SQLITE_NOMEM;
    }
    sqlite3Dequote(*pzName);
  }
  return 1;
}

typedef struct CheckViolationCtx CheckViolationCtx;
struct CheckViolationCtx {
  sqlite3 *db;
  const char *zCkName;
  const char *zExpr;
  char *zInfo;
};

static int checkViolationRowCb(
  sqlite3_stmt *pStmt,
  int preExisting,
  const char **pzInfo,
  int *pbFreeInfo,
  void *pCtx
){
  CheckViolationCtx *p = (CheckViolationCtx*)pCtx;
  (void)pStmt; (void)preExisting;
  if( !p->zInfo ){
    sqlite3_str *pJson = sqlite3_str_new(p->db);
    sqlite3_str_appendall(pJson, "{\"Name\": ");
    doltliteMergeAppendJsonString(pJson, p->zCkName ? p->zCkName : "");
    sqlite3_str_appendall(pJson, ", \"Expression\": ");
    doltliteMergeAppendJsonString(pJson, p->zExpr);
    sqlite3_str_appendchar(pJson, 1, '}');
    p->zInfo = sqlite3_str_finish(pJson);
    if( !p->zInfo ) return SQLITE_NOMEM;
  }
  *pzInfo = p->zInfo;
  *pbFreeInfo = 0;
  return SQLITE_OK;
}

static int checkWalkTable(
  sqlite3 *db,
  const char *zTable,
  const char *zSql,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  void *pCtx
){
  MergeConstraintWalk *pWalk = (MergeConstraintWalk*)pCtx;
  MergeConstraintTableState st;
  int offset = 0;
  int rc;

  rc = mergeConstraintTableStateInit(
      db, zTable, 0, aAnc, nAnc, aCur, nCur, 1, 0, pWalk->pzErrMsg, &st);
  if( rc!=SQLITE_OK ) return rc;

  for(;;){
    char *zExpr = 0;
    char *zCkName = 0;
    int clauseRc = nextCheckClause(zSql, &offset, &zExpr, &zCkName);
    char *zQuery;
    sqlite3_stmt *pQ = 0;
    CheckViolationCtx rowCtx;

    if( clauseRc <= 0 ){
      sqlite3_free(zExpr);
      sqlite3_free(zCkName);
      if( clauseRc<0 ) rc = -clauseRc;
      break;
    }

    if( st.hasRowid && !st.zRowid ){
      rc = loadMergeRowidSql(db, zTable, &st.zRowid, pWalk->pzErrMsg);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zExpr);
        sqlite3_free(zCkName);
        break;
      }
    }
    zQuery = sqlite3_mprintf(
        "SELECT %s FROM main.\"%w\" NOT INDEXED WHERE %s%sNOT (%s)",
        st.hasRowid ? st.zRowid : st.pkInfo.zPkCols, zTable,
        st.rows.bUsable ? st.rows.zKeyPred : "",
        st.rows.bUsable ? " AND " : "", zExpr);
    if( !zQuery ){
      sqlite3_free(zExpr);
      sqlite3_free(zCkName);
      rc = SQLITE_NOMEM;
      break;
    }
    rc = mergeConstraintPrepareNoStrict(db, zTable, 0, 0, zQuery, 1, &pQ);
    sqlite3_free(zQuery);
    if( rc != SQLITE_OK ){
      setConstraintError(db, pWalk->pzErrMsg, rc);
      sqlite3_free(zExpr);
      sqlite3_free(zCkName);
      break;
    }

    rowCtx.db = db;
    rowCtx.zCkName = zCkName;
    rowCtx.zExpr = zExpr;
    rowCtx.zInfo = 0;
    rc = mergeConstraintScanViolationStmt(
        db, pQ, zTable, DOLTLITE_CV_CHECK_CONSTRAINT, st.hasRowid,
        &st.pkInfo, &st.rows, aAnc, nAnc, st.bSchemaUnchanged, 0,
        checkViolationRowCb, &rowCtx, pWalk->pnFound);
    sqlite3_free(rowCtx.zInfo);
    setConstraintError(db, pWalk->pzErrMsg, rc);
    rc = finishConstraintStmt(pQ, rc);
    setConstraintError(db, pWalk->pzErrMsg, rc);
    sqlite3_free(zExpr);
    sqlite3_free(zCkName);
    if( rc != SQLITE_OK ) break;
  }

  mergeConstraintTableStateClear(&st);
  return rc;
}

int doltliteDetectMergeCheckViolations(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  int *pnFound,
  const char **azTables,
  int nTables
){
  MergeConstraintWalk walk;
  if( pnFound ) *pnFound = 0;
  walk.pzErrMsg = pzErrMsg;
  walk.pnFound = pnFound;
  return walkMergeUserTables(db, pAncCatHash, pzErrMsg, azTables, nTables,
                             1, 1, checkWalkTable, &walk);
}

#endif /* DOLTLITE_PROLLY */
