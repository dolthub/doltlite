#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_ddl_int.h"
#include <ctype.h>

/* A CHECK clause. zCols is newline-separated referenced column names. */
typedef struct DlCheck DlCheck;
struct DlCheck {
  char *zName;
  char *zExpr;
  char *zRaw;
  char *zCols;
  int iOffset;
};

static void dlChecksFree(DlCheck *a, int n){
  int i;
  if( !a ) return;
  for(i=0; i<n; i++){
    sqlite3_free(a[i].zName);
    sqlite3_free(a[i].zExpr);
    sqlite3_free(a[i].zRaw);
    sqlite3_free(a[i].zCols);
  }
  sqlite3_free(a);
}

static int dlChecksOverlap(const DlCheck *pA, const DlCheck *pB){
  const char *p;
  if( !pA->zCols || !pB->zCols ) return 0;
  for(p=pA->zCols; *p; ){
    const char *e = strchr(p, '\n');
    int n = e ? (int)(e-p) : (int)strlen(p);
    const char *q;
    for(q=pB->zCols; *q; ){
      const char *f = strchr(q, '\n');
      int m = f ? (int)(f-q) : (int)strlen(q);
      if( n>0 && m==n && sqlite3_strnicmp(p, q, n)==0 ) return 1;
      if( !f ) break;
      q = f+1;
    }
    if( !e ) break;
    p = e+1;
  }
  return 0;
}

typedef struct DlCheckCols DlCheckCols;
struct DlCheckCols {
  Walker walker;
  DlCheck *pCheck;
  ParsedColumn *aCols;
  int nCols;
  int rc;
};

static int dlCheckColumnExpr(Walker *pWalker, Expr *pExpr){
  DlCheckCols *p = (DlCheckCols*)pWalker;
  int result = WRC_Continue;
  if( pExpr->op==TK_DOT ){
    pExpr = pExpr->pRight;
    result = WRC_Prune;
  }
  if( pExpr->op==TK_ID
   && parsedColumnIndexByName(p->aCols, p->nCols, pExpr->u.zToken)>=0 ){
    p->rc = dlColsAppend(&p->pCheck->zCols, pExpr->u.zToken, 0, -1);
    if( p->rc!=SQLITE_OK ) return WRC_Abort;
  }
  return result;
}

static int dlCheckNoteCols(DlCheck *p, ParsedColumn *aCols, int nCols){
  sqlite3 *tmp = 0;
  char *zSql;
  int rc;
  /* A view retains the unresolved expression without evaluating functions. */
  zSql = sqlite3_mprintf("CREATE TEMP VIEW dl_check AS SELECT (%s\n)",
                        p->zExpr ? p->zExpr : "");
  if( !zSql ) return SQLITE_NOMEM;
  rc = doltliteOpenSchemaScratchDb(0, &tmp);
  if( rc==SQLITE_OK ) rc = sqlite3_exec(tmp, zSql, 0, 0, 0);
  if( rc==SQLITE_OK ){
    Table *pTab;
    DlCheckCols walk;
    memset(&walk, 0, sizeof(walk));
    walk.walker.xExprCallback = dlCheckColumnExpr;
    walk.pCheck = p;
    walk.aCols = aCols;
    walk.nCols = nCols;
    pTab = sqlite3FindTable(tmp, "dl_check", "temp");
    if( !pTab || !IsView(pTab) || !pTab->u.view.pSelect ){
      rc = SQLITE_CORRUPT;
    }else{
      sqlite3WalkExprList(&walk.walker, pTab->u.view.pSelect->pEList);
      rc = walk.rc;
    }
  }
  sqlite3_close(tmp);
  sqlite3_free(zSql);
  return rc;
}

static int dlChecksSame(const DlCheck *pA, const DlCheck *pB){
  if( (pA->zName==0)!=(pB->zName==0) ) return 0;
  if( pA->zName && sqlite3_stricmp(pA->zName, pB->zName)!=0 ) return 0;
  return schemaDefinitionsEquivalent(pA->zExpr ? pA->zExpr : "",
                                     pB->zExpr ? pB->zExpr : "");
}

/* Next CHECK in zSql. 1 found, 0 done, negative sqlite rc on failure.
** A CONSTRAINT name applies only when CHECK is the next clause. */
static int nextDlCheck(
  const char *zSql,
  int *pOffset,
  DlCheck *pChk,
  ParsedColumn *aCols,
  int nCols
){
  CheckClauseSpan span;
  int got, rc;

  memset(pChk, 0, sizeof(*pChk));
  got = dlScanNextCheckSpan(zSql, pOffset, &span);
  if( got<=0 ) return got;
  pChk->zExpr = sqlite3_mprintf("%.*s",
      (int)(span.zExprEnd - span.zExprStart), span.zExprStart);
  pChk->zRaw = sqlite3_mprintf("%.*s",
      (int)(span.zRawEnd - span.zRawStart), span.zRawStart);
  pChk->iOffset = (int)(span.zRawStart - zSql);
  if( !pChk->zExpr || !pChk->zRaw ) return -SQLITE_NOMEM;
  if( span.zName ){
    int i;
    pChk->zName = sqlite3_mprintf("%.*s", span.nName, span.zName);
    if( !pChk->zName ) return -SQLITE_NOMEM;
    sqlite3Dequote(pChk->zName);
    for(i=0; pChk->zName[i]; i++){
      pChk->zName[i] = (char)tolower((unsigned char)pChk->zName[i]);
    }
    if( !pChk->zName[0] ){
      sqlite3_free(pChk->zName);
      pChk->zName = 0;
    }
  }
  rc = dlCheckNoteCols(pChk, aCols, nCols);
  if( rc!=SQLITE_OK ) return -rc;
  return 1;
}

static int dlCollectChecks(
  const char *zSql,
  ParsedColumn *aCols,
  int nCols,
  DlCheck **pp,
  int *pn
){
  int offset = 0, nAlloc = 0, rc = SQLITE_OK;
  *pp = 0;
  *pn = 0;
  for(;;){
    DlCheck chk;
    int got = nextDlCheck(zSql, &offset, &chk, aCols, nCols);
    if( got==0 ) return SQLITE_OK;
    if( got<0 ){
      sqlite3_free(chk.zName);
      sqlite3_free(chk.zExpr);
      sqlite3_free(chk.zRaw);
      sqlite3_free(chk.zCols);
      dlChecksFree(*pp, *pn);
      *pp = 0;
      *pn = 0;
      return -got;
    }
    rc = DOLTLITE_GROW_ARRAY(pp, &nAlloc, *pn+1, 4);
    if( rc!=SQLITE_OK ){
      sqlite3_free(chk.zName);
      sqlite3_free(chk.zExpr);
      sqlite3_free(chk.zRaw);
      sqlite3_free(chk.zCols);
      dlChecksFree(*pp, *pn);
      *pp = 0;
      *pn = 0;
      return rc;
    }
    (*pp)[(*pn)++] = chk;
  }
}

static int dlCoverAncestor(
  DlCheck *aAnc, int nAnc,
  DlCheck *aSide, int nSide,
  u8 *aUsed
){
  int i, j;
  if( nSide ) memset(aUsed, 0, (size_t)nSide);
  for(i=0; i<nAnc; i++){
    for(j=0; j<nSide; j++){
      if( aUsed[j] ) continue;
      if( dlChecksSame(&aAnc[i], &aSide[j]) ){
        aUsed[j] = 1;
        break;
      }
    }
    if( j==nSide ) return 0;
  }
  return 1;
}

static int dlSpliceChecks(
  const char *zSql,
  const char *const *azRaw,
  int n,
  char **pzOut
){
  const char *p = zSql;
  const char *zEnd = zSql + strlen(zSql);
  const char *zRp = 0;
  sqlite3_str *pAdd;
  char *zAdd;
  int depth = 0, i;
  *pzOut = 0;
  while( p<zEnd ){
    int type, nTok = sqlite3GetToken((const u8*)p, &type);
    if( nTok<=0 || type==TK_ILLEGAL ) return SQLITE_CORRUPT;
    if( type==TK_LP ){ depth = 1; p += nTok; break; }
    p += nTok;
  }
  while( p<zEnd && depth ){
    int type, nTok = sqlite3GetToken((const u8*)p, &type);
    if( nTok<=0 || type==TK_ILLEGAL ) return SQLITE_CORRUPT;
    if( type==TK_LP ) depth++;
    else if( type==TK_RP && --depth==0 ){ zRp = p; break; }
    p += nTok;
  }
  if( !zRp ) return SQLITE_CORRUPT;
  pAdd = sqlite3_str_new(0);
  if( !pAdd ) return SQLITE_NOMEM;
  for(i=0; i<n; i++){
    sqlite3_str_appendall(pAdd, ", ");
    sqlite3_str_appendall(pAdd, azRaw[i] ? azRaw[i] : "");
    if( azRaw[i] && dlEndsWithLineComment(azRaw[i], (int)strlen(azRaw[i])) ){
      sqlite3_str_appendchar(pAdd, 1, '\n');
    }
  }
  if( sqlite3_str_errcode(pAdd) ){
    sqlite3_free(sqlite3_str_finish(pAdd));
    return SQLITE_NOMEM;
  }
  zAdd = sqlite3_str_finish(pAdd);
  if( !zAdd ) return SQLITE_NOMEM;
  *pzOut = sqlite3_mprintf("%.*s%s%s", (int)(zRp-zSql), zSql, zAdd, zRp);
  sqlite3_free(zAdd);
  return *pzOut ? SQLITE_OK : SQLITE_NOMEM;
}

/* 1 when both sides only added CHECK constraints, every ancestor check is
** still on both sides, and the new checks do not share a column or a name.
** *pzMerged is our CREATE with their missing checks inserted, or NULL when
** ours already has them. Other schema differences leave *pbUnion at 0. */
static int dlComposeDisjointChecks(
  const char *zAnc,
  const char *zOurs,
  const char *zTheirs,
  char **pzMerged,
  int *pbUnion
){
  ParsedColumn *aCols = 0;
  DlCheck *aAnc = 0, *aOurs = 0, *aTheirs = 0;
  const char **azAdd = 0;
  u8 *aUseOurs = 0, *aUseTheirs = 0;
  int nCols = 0, nAnc = 0, nOurs = 0, nTheirs = 0, nAdd = 0, nAddAlloc = 0;
  int i, j, rc, bMatch = 0, bUnion = 0;

  if( pzMerged ) *pzMerged = 0;
  *pbUnion = 0;
  rc = parseColumns(zOurs, &aCols, &nCols);
  if( rc!=SQLITE_OK ) return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
  rc = schemaNonCheckTextMatches(zAnc, zOurs, &bMatch);
  if( rc==SQLITE_OK && bMatch ) rc = schemaNonCheckTextMatches(zAnc, zTheirs, &bMatch);
  if( rc!=SQLITE_OK || !bMatch ) goto done;
  rc = dlCollectChecks(zAnc, aCols, nCols, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = dlCollectChecks(zOurs, aCols, nCols, &aOurs, &nOurs);
  if( rc==SQLITE_OK ) rc = dlCollectChecks(zTheirs, aCols, nCols, &aTheirs, &nTheirs);
  if( rc!=SQLITE_OK ){
    if( rc!=SQLITE_NOMEM ) rc = SQLITE_OK;
    goto done;
  }
  aUseOurs = sqlite3_malloc(nOurs ? nOurs : 1);
  aUseTheirs = sqlite3_malloc(nTheirs ? nTheirs : 1);
  if( !aUseOurs || !aUseTheirs ){ rc = SQLITE_NOMEM; goto done; }
  if( !dlCoverAncestor(aAnc, nAnc, aOurs, nOurs, aUseOurs)
   || !dlCoverAncestor(aAnc, nAnc, aTheirs, nTheirs, aUseTheirs) ){
    goto done;
  }
  for(i=0; i<nTheirs; i++){
    int seen = 0;
    if( aUseTheirs[i] ) continue;
    for(j=0; j<nOurs; j++){
      if( dlChecksSame(&aTheirs[i], &aOurs[j]) ){ seen = 1; break; }
    }
    if( seen ) continue;
    for(j=0; j<nOurs; j++){
      if( aUseOurs[j] ) continue;
      if( aTheirs[i].zName && aOurs[j].zName
       && sqlite3_stricmp(aTheirs[i].zName, aOurs[j].zName)==0 ){
        goto done;
      }
      if( dlChecksOverlap(&aTheirs[i], &aOurs[j]) ) goto done;
    }
    if( pzMerged ){
      rc = DOLTLITE_GROW_ARRAY(&azAdd, &nAddAlloc, nAdd+1, 4);
      if( rc!=SQLITE_OK ) goto done;
      azAdd[nAdd++] = aTheirs[i].zRaw;
    }
  }
  if( pzMerged && nAdd>0 ){
    rc = dlSpliceChecks(zOurs, (const char *const *)azAdd, nAdd, pzMerged);
    if( rc!=SQLITE_OK ){
      if( rc!=SQLITE_NOMEM ) rc = SQLITE_OK;
      goto done;
    }
  }
  bUnion = 1;
done:
  if( rc==SQLITE_OK ) *pbUnion = bUnion;
  sqlite3_free((void*)azAdd);
  dlChecksFree(aAnc, nAnc);
  dlChecksFree(aOurs, nOurs);
  dlChecksFree(aTheirs, nTheirs);
  sqlite3_free(aUseOurs);
  sqlite3_free(aUseTheirs);
  freeColumns(aCols, nCols);
  return rc;
}

static int dlMergeColumnChecks(
  const char *zWin, const char *zOther, ParsedColumn *aCols, int nCols,
  char **pzOut
){
  DlCheck *aChecks = 0;
  char *zCore = 0;
  sqlite3_str *pStr = 0;
  int nChecks = 0, i, rc;
  *pzOut = 0;
  rc = schemaColumnWithoutChecks(zOther, &zCore);
  if( rc==SQLITE_OK ){
    rc = dlCollectChecks(zWin, aCols, nCols, &aChecks, &nChecks);
  }
  if( rc==SQLITE_OK ){
    pStr = sqlite3_str_new(0);
    if( !pStr ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ){
    sqlite3_str_appendall(pStr, zCore);
    if( nChecks>0 && dlEndsWithLineComment(zCore, (int)strlen(zCore)) ){
      sqlite3_str_appendchar(pStr, 1, '\n');
    }
    for(i=0; i<nChecks; i++){
      sqlite3_str_appendf(pStr, " %s", aChecks[i].zRaw);
      if( i+1<nChecks && aChecks[i].zRaw
       && dlEndsWithLineComment(aChecks[i].zRaw, (int)strlen(aChecks[i].zRaw)) ){
        sqlite3_str_appendchar(pStr, 1, '\n');
      }
    }
    rc = sqlite3_str_errcode(pStr);
  }
  if( rc==SQLITE_OK ){
    *pzOut = sqlite3_str_finish(pStr);
    if( !*pzOut ) rc = SQLITE_NOMEM;
  }else{
    sqlite3_free(sqlite3_str_finish(pStr));
  }
  sqlite3_free(zCore);
  dlChecksFree(aChecks, nChecks);
  return rc;
}

static int dlComposeRetained(
  const char *zAnc, const char *zOurs, const char *zTheirs,
  int schemaChoice, const char *zTable,
  SchemaMergeAction *aAct, int nAct,
  char **pzSql, char **pzErr, int *pbConflict, int *pbHandled
);

int schemaApplyDisjointCheckUnions(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs
){
  int i, rc = SQLITE_OK;
  for(i=0; i<nOurs && rc==SQLITE_OK; i++){
    SchemaEntry *pOurs = &aOurs[i];
    SchemaEntry *pAnc, *pTheirs;
    char *zNew = 0;
    int bUnion = 0;
    if( !pOurs->zName || !pOurs->zSql || !pOurs->zType ) continue;
    if( strcmp(pOurs->zType, "table")!=0 ) continue;
    pAnc = findSchemaEntry(aAnc, nAnc, pOurs->zName);
    pTheirs = findSchemaEntry(aTheirs, nTheirs, pOurs->zName);
    if( !pAnc || !pAnc->zSql || !pTheirs || !pTheirs->zSql ) continue;
    if( !schemaEntryChangedByName(aAnc, nAnc, aOurs, nOurs, pOurs->zName)
     || !schemaEntryChangedByName(aAnc, nAnc, aTheirs, nTheirs, pOurs->zName) ){
      continue;
    }
    rc = dlComposeDisjointChecks(pAnc->zSql, pOurs->zSql, pTheirs->zSql,
                                 &zNew, &bUnion);
    if( rc==SQLITE_OK && bUnion && zNew ){
      sqlite3_free(pOurs->zSql);
      pOurs->zSql = zNew;
      zNew = 0;
    }
    sqlite3_free(zNew);
    if( rc!=SQLITE_OK ) break;
    {
      char *zKept = 0, *zErr = 0;
      int bConflict = 0, bHandled = 0;
      rc = dlComposeRetained(pAnc->zSql, pOurs->zSql, pTheirs->zSql,
                             SCHEMA_MERGE_DEFAULT, pOurs->zName,
                             0, 0, &zKept, &zErr, &bConflict, &bHandled);
      sqlite3_free(zErr);
      if( rc==SQLITE_OK && bHandled && !bConflict && zKept ){
        sqlite3_free(pOurs->zSql);
        pOurs->zSql = zKept;
      }else{
        sqlite3_free(zKept);
      }
    }
  }
  return rc;
}

static DlCheck *dlCheckByName(DlCheck *a, int n, const char *zName){
  int i;
  for(i=0; i<n; i++){
    DlCheck *p = &a[i];
    if( zName && p->zName && sqlite3_stricmp(p->zName, zName)==0 ) return p;
  }
  return 0;
}

static int dlCheckIsNew(const DlCheck *p, DlCheck *aAnc, int nAnc){
  int i;
  for(i=0; i<nAnc; i++){
    if( dlChecksSame(p, &aAnc[i]) ) return 0;
    if( p->zName && aAnc[i].zName
     && sqlite3_stricmp(p->zName, aAnc[i].zName)==0 ) return 0;
  }
  return 1;
}

static int dlCutCheck(char **pzSql, const DlCheck *p){
  char *zSql = *pzSql;
  const char *hit = zSql + p->iOffset;
  return dlCutSpan(pzSql, hit, hit + strlen(p->zRaw));
}

static int dlHalfGone(DlCheck *aAnc, int nAnc, DlCheck *aA, int nA,
                      DlCheck *aB, int nB){
  int i, j;
  for(i=0; i<nAnc; i++){
    int inA = 0, inB = 0;
    if( !aAnc[i].zName ) continue;
    for(j=0; j<nA; j++){
      if( dlChecksSame(&aAnc[i], &aA[j])
       || (aAnc[i].zName && aA[j].zName
           && sqlite3_stricmp(aAnc[i].zName, aA[j].zName)==0) ) inA = 1;
    }
    for(j=0; j<nB; j++){
      if( dlChecksSame(&aAnc[i], &aB[j])
       || (aAnc[i].zName && aB[j].zName
           && sqlite3_stricmp(aAnc[i].zName, aB[j].zName)==0) ) inB = 1;
    }
    if( inA!=inB ) return 1;
  }
  return 0;
}

#define DL_SKIP 0
#define DL_KEEP 1
#define DL_REPLACE 2
#define DL_CONFLICT 3

static int dlOtherFate(const DlCheck *p, DlCheck *aWin, int nWin,
                       DlCheck *aAnc, int nAnc){
  DlCheck *pWin, *pAnc;
  int i, j;
  for(i=0; i<nWin; i++){
    if( dlChecksSame(p, &aWin[i]) ) return DL_SKIP;
  }
  for(i=0; i<nAnc; i++){
    if( !dlChecksSame(p, &aAnc[i]) ) continue;
    for(j=0; j<nWin; j++){
      if( dlChecksSame(&aAnc[i], &aWin[j]) ) break;
    }
    if( j==nWin ) return DL_SKIP;
  }
  pWin = dlCheckByName(aWin, nWin, p->zName);
  pAnc = dlCheckByName(aAnc, nAnc, p->zName);
  if( pWin && pAnc && dlChecksSame(pAnc, pWin) && !dlChecksSame(pAnc, p) ){
    return DL_REPLACE;
  }
  if( pWin && pAnc && !dlChecksSame(pAnc, pWin) && !dlChecksSame(pAnc, p)
   && !dlChecksSame(pWin, p) ){
    return DL_CONFLICT;
  }
  if( pWin && !dlChecksSame(p, pWin) ) return DL_CONFLICT;
  if( dlCheckIsNew(p, aAnc, nAnc) ){
    for(i=0; i<nWin; i++){
      if( !dlCheckIsNew(&aWin[i], aAnc, nAnc) ) continue;
      if( p->zName && aWin[i].zName
       && sqlite3_stricmp(p->zName, aWin[i].zName)==0
       && !dlChecksSame(p, &aWin[i]) ) return DL_CONFLICT;
      if( dlChecksOverlap(p, &aWin[i]) ) return DL_CONFLICT;
    }
  }
  return DL_KEEP;
}

/* 1 when zRaw is written in the definition of a column only the other side
** has and the ancestor lacks: the merge adds that column with its whole
** definition, so the clause arrives with it. */
static int dlRidesAddedColumn(
  const char *zRaw,
  ParsedColumn *aOth, int nOth,
  ParsedColumn *aWin, int nWin,
  ParsedColumn *aAnc, int nAnc
){
  int i;
  for(i=0; zRaw && i<nOth; i++){
    if( parsedColumnIndexByName(aWin, nWin, aOth[i].zName)>=0
     || parsedColumnIndexByName(aAnc, nAnc, aOth[i].zName)>=0 ) continue;
    if( aOth[i].zDef && dlFindClause(aOth[i].zDef, zRaw) ) return 1;
  }
  return 0;
}

/* Shared state across the phases of dlComposeRetained(). */
typedef struct DlRetainedCtx DlRetainedCtx;
struct DlRetainedCtx {
  const char *zAnc;
  const char *zOurs;
  const char *zTheirs;
  const char *zWin;
  const char *zOth;
  const char *zTable;
  int schemaChoice;
  SchemaMergeAction *aAct;
  int nAct;

  ParsedColumn *aAnc;    int nAnc;
  ParsedColumn *aOurs;   int nOurs;
  ParsedColumn *aTheirs; int nTheirs;
  ParsedColumn *aWin;    int nWin;
  ParsedColumn *aOth;    int nOth;
  ParsedColumn *aUnion;  int nUnion;
  char **azMerged;       int nMerged;

  DlCheck *aCkAnc;       int nCkAnc;
  DlCheck *aCkWin;       int nCkWin;
  DlCheck *aCkOth;       int nCkOth;
  u8 *aReplaced;

  DlFk *aFkAnc;          int nFkAnc;
  DlFk *aFkWin;          int nFkWin;
  DlFk *aFkOth;          int nFkOth;

  char *zWork;
  char **azCut;          int nCut;    int nCutAlloc;
  char **azSplice;       int nSplice; int nSpliceAlloc;
  char **azDefer;        int nDefer;  int nDeferAlloc;

  char **pzErr;
  int bConflict;
  int bHandled;
  int changed;
  int bNeutral;
  int bCoreDiff;
  int bHalf;
  int bStop;
};

static void dlRetainedCtxClear(DlRetainedCtx *p){
  sqlite3_free(p->zWork);
  doltliteFreeStringArray(p->azCut, p->nCut);
  doltliteFreeStringArray(p->azSplice, p->nSplice);
  doltliteFreeStringArray(p->azDefer, p->nDefer);
  sqlite3_free(p->aReplaced);
  dlFksFree(p->aFkAnc, p->nFkAnc);
  dlFksFree(p->aFkWin, p->nFkWin);
  dlFksFree(p->aFkOth, p->nFkOth);
  dlChecksFree(p->aCkAnc, p->nCkAnc);
  dlChecksFree(p->aCkWin, p->nCkWin);
  dlChecksFree(p->aCkOth, p->nCkOth);
  sqlite3_free(p->aUnion);
  doltliteFreeStringArray(p->azMerged, p->nMerged);
  freeColumns(p->aAnc, p->nAnc);
  freeColumns(p->aOurs, p->nOurs);
  freeColumns(p->aTheirs, p->nTheirs);
}

static int dlRetainedSetConflict(
  DlRetainedCtx *p, const char *zFmt, const char *zArg
){
  p->bConflict = 1;
  if( p->pzErr && !*p->pzErr ){
    *p->pzErr = zArg ? sqlite3_mprintf(zFmt, zArg)
                     : sqlite3_mprintf("%s", zFmt);
    if( !*p->pzErr ) return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

/* Phase 1: merge column-level CHECKs on shared columns and rewrite zWin. */
static int dlRetainedMergeSharedColumns(DlRetainedCtx *p){
  char **azRepName = 0, **azRepDef = 0;
  int nRep = 0, nNameAlloc = 0, nDefAlloc = 0;
  int uniqueChoice = SCHEMA_MERGE_DEFAULT;
  int i, rc = SQLITE_OK;

  if( p->schemaChoice!=SCHEMA_MERGE_DEFAULT ){
    rc = schemaUniqueSideChoice(p->zAnc, p->zOurs, p->zTheirs, &uniqueChoice);
    if( rc!=SQLITE_OK ) return rc;
  }

  for(i=0; i<p->nWin; i++){
    int j = parsedColumnIndexByName(p->aOth, p->nOth, p->aWin[i].zName);
    int k, cores, same;
    if( j<0 ) continue;
    if( schemaDefinitionsEquivalent(p->aWin[i].zDef, p->aOth[j].zDef) ) continue;
    cores = dlCoresMatch(p->aWin[i].zDef, p->aOth[j].zDef,
        uniqueChoice!=SCHEMA_MERGE_DEFAULT && uniqueChoice==p->schemaChoice);
    if( cores<0 ){
      if( -cores==SQLITE_NOMEM ){
        rc = SQLITE_NOMEM;
      }else{
        p->bStop = 1;
      }
      break;
    }
    k = parsedColumnIndexByName(p->aAnc, p->nAnc, p->aWin[i].zName);
    if( !cores ){
      p->bCoreDiff = 1;
      if( k>=0 ){
        rc = dlRetainedSetConflict(p,
            "incompatible definitions for column '%s'", p->aWin[i].zName);
        if( rc!=SQLITE_OK ) break;
      }
      continue;
    }
    if( k<0 ) continue;
    rc = schemaColumnNonCheckTextMatches(p->aAnc[k].zDef, p->aWin[i].zDef, &same);
    if( rc!=SQLITE_OK ) break;
    if( !same ) continue;
    rc = schemaColumnNonCheckTextMatches(p->aWin[i].zDef, p->aOth[j].zDef, &same);
    if( rc!=SQLITE_OK ) break;
    if( same ) continue;
    rc = DOLTLITE_GROW_ARRAY(&azRepName, &nNameAlloc, nRep+1, 4);
    if( rc==SQLITE_OK ){
      rc = DOLTLITE_GROW_ARRAY(&azRepDef, &nDefAlloc, nRep+1, 4);
    }
    if( rc!=SQLITE_OK ) break;
    azRepName[nRep] = p->aWin[i].zName;
    rc = dlMergeColumnChecks(p->aWin[i].zDef, p->aOth[j].zDef,
                             p->aWin, p->nWin, &azRepDef[nRep]);
    if( rc!=SQLITE_OK ) break;
    nRep++;
  }

  if( rc==SQLITE_OK && !p->bStop ){
    rc = dlRewriteColumns(p->zWin, azRepName, azRepDef, nRep,
                          &p->zWork, &p->changed);
    if( rc!=SQLITE_OK && rc!=SQLITE_NOMEM ){
      p->bStop = 1;
      rc = SQLITE_OK;
    }
  }

  sqlite3_free(azRepName);
  for(i=0; i<nRep; i++) sqlite3_free(azRepDef[i]);
  sqlite3_free(azRepDef);
  return rc;
}

/* Phase 2: 3-way CHECK clause reconciliation between winner, other, and anc. */
static int dlRetainedReconcileChecks(DlRetainedCtx *p){
  int i, rc;

  rc = dlMergedNames(p->aAnc, p->nAnc, p->aWin, p->nWin, p->aOth, p->nOth,
                     &p->azMerged, &p->nMerged);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlUnionCols(p->aAnc, p->nAnc, p->aOurs, p->nOurs, p->aTheirs, p->nTheirs,
                   &p->aUnion, &p->nUnion);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlCollectChecks(p->zAnc, p->aUnion, p->nUnion, &p->aCkAnc, &p->nCkAnc);
  if( rc==SQLITE_OK ){
    rc = dlCollectChecks(p->zWork, p->aUnion, p->nUnion, &p->aCkWin, &p->nCkWin);
  }
  if( rc==SQLITE_OK ){
    rc = dlCollectChecks(p->zOth, p->aUnion, p->nUnion, &p->aCkOth, &p->nCkOth);
  }
  if( rc!=SQLITE_OK ){
    if( rc!=SQLITE_NOMEM ){
      p->bStop = 1;
      return SQLITE_OK;
    }
    return rc;
  }
  if( dlHalfGone(p->aCkAnc, p->nCkAnc, p->aCkWin, p->nCkWin,
                 p->aCkOth, p->nCkOth) ){
    p->bHalf = 1;
  }
  if( p->nCkWin ){
    p->aReplaced = sqlite3_malloc(p->nCkWin);
    if( !p->aReplaced ) return SQLITE_NOMEM;
    memset(p->aReplaced, 0, (size_t)p->nCkWin);
  }

  for(i=0; i<p->nCkOth; i++){
    int fate = dlOtherFate(&p->aCkOth[i], p->aCkWin, p->nCkWin,
                           p->aCkAnc, p->nCkAnc);
    int cls;
    DlCheck *pOld;
    if( fate==DL_SKIP ) continue;
    if( fate==DL_CONFLICT ){
      rc = dlRetainedSetConflict(p, "incompatible check constraints", 0);
      if( rc!=SQLITE_OK ) return rc;
      continue;
    }
    cls = dlRefClass(p->aCkOth[i].zCols, p->azMerged, p->nMerged,
                     p->aWin, p->nWin);
    if( cls<0 ) return SQLITE_NOMEM;
    if( cls==2 ){
      rc = dlRetainedSetConflict(p,
          "check '%s' references a column that will be deleted after merge",
          p->aCkOth[i].zName ? p->aCkOth[i].zName : "");
      if( rc!=SQLITE_OK ) return rc;
      continue;
    }
    if( fate==DL_REPLACE ){
      pOld = dlCheckByName(p->aCkWin, p->nCkWin, p->aCkOth[i].zName);
      if( pOld && pOld->zRaw ){
        int idx = (int)(pOld - p->aCkWin);
        if( idx>=0 && idx<p->nCkWin ) p->aReplaced[idx] = 1;
        rc = dlPushRaw(&p->azCut, &p->nCut, &p->nCutAlloc, pOld->zRaw);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    if( cls==1 ){
      rc = dlPushRaw(&p->azDefer, &p->nDefer, &p->nDeferAlloc,
                     p->aCkOth[i].zRaw);
    }else if( !p->aCkOth[i].zRaw
           || (!dlFindClause(p->zWork, p->aCkOth[i].zRaw)
               && !dlRidesAddedColumn(p->aCkOth[i].zRaw, p->aOth, p->nOth,
                                      p->aWin, p->nWin, p->aAnc, p->nAnc)) ){
      rc = dlPushRaw(&p->azSplice, &p->nSplice, &p->nSpliceAlloc,
                     p->aCkOth[i].zRaw);
    }
    if( rc!=SQLITE_OK ) return rc;
  }

  for(i=0; i<p->nCkWin && !p->bConflict; i++){
    int cls, j;
    if( p->aReplaced && p->aReplaced[i] ) continue;
    if( !p->aCkWin[i].zName ){
      for(j=0; j<p->nCkAnc; j++){
        if( dlChecksSame(&p->aCkWin[i], &p->aCkAnc[j]) ) break;
      }
      if( j<p->nCkAnc ){
        for(j=0; j<p->nCkOth; j++){
          if( dlChecksSame(&p->aCkWin[i], &p->aCkOth[j]) ) break;
        }
        if( j==p->nCkOth ){
          p->aReplaced[i] = 2;
          continue;
        }
      }
    }
    cls = dlRefClass(p->aCkWin[i].zCols, p->azMerged, p->nMerged,
                     p->aWin, p->nWin);
    if( cls<0 ) return SQLITE_NOMEM;
    if( cls==2 ){
      rc = dlRetainedSetConflict(p,
          "check '%s' references a column that will be deleted after merge",
          p->aCkWin[i].zName ? p->aCkWin[i].zName : "");
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

/* Phase 3: 3-way table-level FOREIGN KEY clause reconciliation. */
static int dlRetainedReconcileFks(DlRetainedCtx *p){
  int i, rc;

  rc = dlCollectFks(p->zAnc, &p->aFkAnc, &p->nFkAnc);
  if( rc==SQLITE_OK ) rc = dlCollectFks(p->zWork, &p->aFkWin, &p->nFkWin);
  if( rc==SQLITE_OK ) rc = dlCollectFks(p->zOth, &p->aFkOth, &p->nFkOth);
  if( rc!=SQLITE_OK ){
    if( rc!=SQLITE_NOMEM ){
      p->bStop = 1;
      return SQLITE_OK;
    }
    return rc;
  }

  for(i=0; i<p->nFkAnc; i++){
    int inW = 0, inO = 0, j;
    for(j=0; j<p->nFkWin; j++){
      if( dlFkCorresponds(&p->aFkAnc[i], &p->aFkWin[j]) ) inW = 1;
    }
    for(j=0; j<p->nFkOth; j++){
      if( dlFkCorresponds(&p->aFkAnc[i], &p->aFkOth[j]) ) inO = 1;
    }
    if( inW!=inO ) p->bHalf = 1;
  }

  for(i=0; i<p->nFkOth && !p->bConflict; i++){
    int j, cls;
    DlFk *pWin = 0, *pAnc = 0;
    for(j=0; j<p->nFkWin; j++){
      if( dlFkSame(&p->aFkOth[i], &p->aFkWin[j]) ) break;
    }
    if( j<p->nFkWin ) continue;
    for(j=0; j<p->nFkAnc; j++){
      if( dlFkCorresponds(&p->aFkAnc[j], &p->aFkOth[i]) ){
        pAnc = &p->aFkAnc[j];
        break;
      }
    }
    for(j=0; j<p->nFkWin; j++){
      if( dlFkCorresponds(&p->aFkWin[j], &p->aFkOth[i]) ){
        pWin = &p->aFkWin[j];
        break;
      }
    }
    /* The winner already dropped this constraint, including a one-sided
    ** edit of it. Leave the deletion in place. */
    if( pAnc && !pWin ) continue;
    if( pWin && !dlFkSame(pWin, &p->aFkOth[i]) ){
      if( !(pAnc && dlFkSame(pAnc, pWin)) ){
        rc = dlRetainedSetConflict(p, "incompatible foreign key constraints", 0);
        if( rc!=SQLITE_OK ) return rc;
        continue;
      }
      rc = dlPushRaw(&p->azCut, &p->nCut, &p->nCutAlloc, pWin->zRaw);
      if( rc!=SQLITE_OK ) return rc;
    }
    cls = dlRefClass(p->aFkOth[i].zCols, p->azMerged, p->nMerged,
                     p->aWin, p->nWin);
    if( cls<0 ) return SQLITE_NOMEM;
    if( cls==2 ) continue;
    if( cls==1 ){
      rc = dlPushRaw(&p->azDefer, &p->nDefer, &p->nDeferAlloc,
                     p->aFkOth[i].zRaw);
    }else if( !p->aFkOth[i].zRaw || !dlFindClause(p->zWork, p->aFkOth[i].zRaw) ){
      rc = dlPushRaw(&p->azSplice, &p->nSplice, &p->nSpliceAlloc,
                     p->aFkOth[i].zRaw);
    }
    if( rc!=SQLITE_OK ) return rc;
  }

  /* A constraint the other side dropped and the winner left as the
  ** ancestor had it is dropped, as any one-sided delete is. */
  for(i=0; i<p->nFkWin && !p->bConflict; i++){
    DlFk *pAnc = 0;
    int j;
    for(j=0; j<p->nFkAnc && !pAnc; j++){
      if( dlFkCorresponds(&p->aFkAnc[j], &p->aFkWin[i]) ) pAnc = &p->aFkAnc[j];
    }
    if( !pAnc || !dlFkSame(pAnc, &p->aFkWin[i]) ) continue;
    for(j=0; j<p->nFkOth; j++){
      if( dlFkCorresponds(pAnc, &p->aFkOth[j]) ) break;
    }
    if( j<p->nFkOth ) continue;
    rc = dlPushRaw(&p->azCut, &p->nCut, &p->nCutAlloc, p->aFkWin[i].zRaw);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

/* Phase 4: check whether all non-clause text matches once columns that are
** not present in all three schemas are trimmed out. */
static int dlRetainedCheckTrimmedNeutral(DlRetainedCtx *p){
  const char *azSql[3];
  ParsedColumn *aCols[3];
  int anCols[3];
  char *azTrim[3] = {0, 0, 0};
  int i, j, rc = SQLITE_OK;

  if( p->bConflict || p->bCoreDiff || p->bHalf || p->bNeutral ){
    return SQLITE_OK;
  }
  azSql[0] = p->zAnc;   azSql[1] = p->zOurs;   azSql[2] = p->zTheirs;
  aCols[0] = p->aAnc;   aCols[1] = p->aOurs;   aCols[2] = p->aTheirs;
  anCols[0] = p->nAnc;  anCols[1] = p->nOurs;  anCols[2] = p->nTheirs;

  for(i=0; i<3 && rc==SQLITE_OK; i++){
    char **azDrop = sqlite3_malloc64((u64)(anCols[i]+1)*sizeof(char*));
    int nDrop = 0, bChanged = 0;
    if( !azDrop ){ rc = SQLITE_NOMEM; break; }
    for(j=0; j<anCols[i]; j++){
      const char *zName = aCols[i][j].zName;
      if( parsedColumnIndexByName(p->aAnc, p->nAnc, zName)>=0
       && parsedColumnIndexByName(p->aOurs, p->nOurs, zName)>=0
       && parsedColumnIndexByName(p->aTheirs, p->nTheirs, zName)>=0 ) continue;
      azDrop[nDrop++] = aCols[i][j].zName;
    }
    rc = dlRewriteColumns(azSql[i], azDrop, 0, nDrop, &azTrim[i], &bChanged);
    sqlite3_free(azDrop);
  }
  if( rc==SQLITE_OK ) rc = dlNeutralSame(azTrim[0], azTrim[1], &p->bNeutral);
  if( rc==SQLITE_OK && p->bNeutral ){
    rc = dlNeutralSame(azTrim[0], azTrim[2], &p->bNeutral);
  }
  for(i=0; i<3; i++) sqlite3_free(azTrim[i]);
  return rc;
}

/* Phase 5: apply collected cuts, splices, and deferred clauses onto zWork. */
static int dlRetainedApplyClauseEdits(DlRetainedCtx *p){
  int i, rc = SQLITE_OK;

  /* Remove clauses from right to left to preserve their recorded offsets. */
  for(i=p->nCkWin-1; i>=0 && rc==SQLITE_OK; i--){
    if( p->aReplaced[i]!=2 ) continue;
    rc = dlCutCheck(&p->zWork, &p->aCkWin[i]);
    p->changed = 1;
  }
  for(i=0; i<p->nCut && rc==SQLITE_OK; i++){
    rc = dlCutRaw(&p->zWork, p->azCut[i]);
  }
  if( rc==SQLITE_OK && p->nSplice>0 ){
    char *zNew = 0;
    rc = dlSpliceChecks(p->zWork, (const char *const *)p->azSplice,
                        p->nSplice, &zNew);
    if( rc==SQLITE_OK && zNew ){
      sqlite3_free(p->zWork);
      p->zWork = zNew;
      p->changed = 1;
    }else if( rc==SQLITE_CORRUPT ){
      rc = SQLITE_OK;
    }
  }
  if( rc==SQLITE_OK ){
    for(i=0; i<p->nDefer; i++){
      rc = dlDeferRaw(p->aAct, p->nAct, p->zTable, p->azDefer[i]);
      if( rc!=SQLITE_OK ) break;
    }
  }
  if( p->nCut>0 ) p->changed = 1;
  return rc;
}

/* Compose one-sided defaults and the checks/FKs Dolt keeps.
** *pzSql is the winning CREATE, or NULL when nothing changes.
** A kept check that names a column the merge drops sets *pbConflict
** and *pzErr. An FK in that spot is omitted. *pbHandled is 1 when the
** only differences are clauses this function can apply, so a master-row
** conflict over them is not a schema conflict. */
static int dlComposeRetained(
  const char *zAnc, const char *zOurs, const char *zTheirs,
  int schemaChoice, const char *zTable,
  SchemaMergeAction *aAct, int nAct,
  char **pzSql, char **pzErr, int *pbConflict, int *pbHandled
){
  DlRetainedCtx ctx;
  int rc;

  if( pzSql ) *pzSql = 0;
  if( pbConflict ) *pbConflict = 0;
  if( pbHandled ) *pbHandled = 0;
  if( !zAnc || !zOurs || !zTheirs ) return SQLITE_OK;

  memset(&ctx, 0, sizeof(ctx));
  ctx.zAnc = zAnc;
  ctx.zOurs = zOurs;
  ctx.zTheirs = zTheirs;
  ctx.zWin = schemaChoice==SCHEMA_MERGE_THEIRS ? zTheirs : zOurs;
  ctx.zOth = schemaChoice==SCHEMA_MERGE_THEIRS ? zOurs : zTheirs;
  ctx.zTable = zTable;
  ctx.schemaChoice = schemaChoice;
  ctx.aAct = aAct;
  ctx.nAct = nAct;
  ctx.pzErr = pzErr;

  rc = parseColumns(zAnc, &ctx.aAnc, &ctx.nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(zOurs, &ctx.aOurs, &ctx.nOurs);
  if( rc==SQLITE_OK ) rc = parseColumns(zTheirs, &ctx.aTheirs, &ctx.nTheirs);
  if( rc!=SQLITE_OK ){
    if( rc!=SQLITE_NOMEM ) rc = SQLITE_OK;
    goto done;
  }
  ctx.aWin = schemaChoice==SCHEMA_MERGE_THEIRS ? ctx.aTheirs : ctx.aOurs;
  ctx.aOth = schemaChoice==SCHEMA_MERGE_THEIRS ? ctx.aOurs : ctx.aTheirs;
  ctx.nWin = schemaChoice==SCHEMA_MERGE_THEIRS ? ctx.nTheirs : ctx.nOurs;
  ctx.nOth = schemaChoice==SCHEMA_MERGE_THEIRS ? ctx.nOurs : ctx.nTheirs;

  rc = dlNeutralSame(zAnc, zOurs, &ctx.bNeutral);
  if( rc==SQLITE_OK && ctx.bNeutral ){
    rc = dlNeutralSame(zAnc, zTheirs, &ctx.bNeutral);
  }
  if( rc!=SQLITE_OK ){
    if( rc!=SQLITE_NOMEM ) rc = SQLITE_OK;
    goto done;
  }

  rc = dlRetainedMergeSharedColumns(&ctx);
  if( rc!=SQLITE_OK || ctx.bStop ) goto done;
  rc = dlRetainedReconcileChecks(&ctx);
  if( rc!=SQLITE_OK || ctx.bStop ) goto done;
  rc = dlRetainedReconcileFks(&ctx);
  if( rc!=SQLITE_OK || ctx.bStop ) goto done;
  rc = dlRetainedCheckTrimmedNeutral(&ctx);
  if( rc!=SQLITE_OK ) goto done;

  if( !ctx.bConflict && ctx.bNeutral && !ctx.bCoreDiff && !ctx.bHalf ){
    ctx.bHandled = 1;
  }
  if( ctx.bConflict || !pzSql ){
    ctx.changed = 0;
  }else{
    rc = dlRetainedApplyClauseEdits(&ctx);
  }

done:
  if( rc==SQLITE_OK ){
    if( pbConflict ) *pbConflict = ctx.bConflict;
    if( pbHandled ) *pbHandled = ctx.bHandled;
    if( pzSql && ctx.changed && ctx.zWork && !ctx.bConflict ){
      *pzSql = ctx.zWork;
      ctx.zWork = 0;
    }
  }
  dlRetainedCtxClear(&ctx);
  return rc;
}

static int dlRetainedUnified(const char *zAnc, const char *zOurs,
                             const char *zTheirs, int *pbUnion){
  int bConflict = 0, bHandled = 0, rc;
  *pbUnion = 0;
  rc = dlComposeRetained(zAnc, zOurs, zTheirs, SCHEMA_MERGE_DEFAULT,
                         0, 0, 0, 0, 0, &bConflict, &bHandled);
  if( rc==SQLITE_OK && bHandled && !bConflict ) *pbUnion = 1;
  return rc;
}

int schemaRetainedClauseConflict(
  const char *zAnc, const char *zOurs, const char *zTheirs,
  int schemaChoice, char **pzErr
){
  int bConflict = 0, bHandled = 0, rc;
  rc = dlComposeRetained(zAnc, zOurs, zTheirs, schemaChoice,
                         0, 0, 0, 0, pzErr, &bConflict, &bHandled);
  if( rc!=SQLITE_OK ) return rc;
  return bConflict ? SQLITE_ERROR : SQLITE_OK;
}

/* The merged definition is composed from column lists and constraints,
** so it carries the STRICT of whichever side supplied its text. Give it
** the three-way result instead. */
static int dlMergeStrictOption(
  int bAnc, int bOurs, int bTheirs, char **pzSql
){
  int nBody, bHas, bWr;
  int bWant = bTheirs==bAnc ? bOurs : bTheirs;
  char *zNew;
  if( !dlTableOptions(*pzSql, &nBody, &bHas, &bWr) || bHas==bWant ){
    return SQLITE_OK;
  }
  zNew = sqlite3_mprintf("%.*s%s%s", nBody, *pzSql,
      bWr ? " WITHOUT ROWID" : "",
      bWant ? (bWr ? ", STRICT" : " STRICT") : "");
  if( !zNew ) return SQLITE_NOMEM;
  sqlite3_free(*pzSql);
  *pzSql = zNew;
  return SQLITE_OK;
}

int schemaAdoptMergedTableSql(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zName, const char *zFallback, int iTable,
  int schemaChoice, char **pzOursPrev,
  SchemaMergeAction *aAct, int nAct
){
  SchemaEntry *pOurs, *pTheirs, *pAnc;
  const char *zAncSql, *zOursSql, *zTheirsSql;
  char *zNew = 0, *zErr = 0, *zOldOursSql = 0;
  int bConflict = 0, bHandled = 0, rc = SQLITE_OK;
  int nBody, bWr, bStrictAnc, bStrictOurs, bStrictTheirs;

  pOurs = zName ? findSchemaEntry(aOurs, nOurs, zName) : 0;
  if( !pOurs && zFallback ) pOurs = findSchemaEntry(aOurs, nOurs, zFallback);
  pTheirs = zName ? findSchemaEntry(aTheirs, nTheirs, zName) : 0;
  if( !pTheirs && zFallback ){
    pTheirs = findSchemaEntry(aTheirs, nTheirs, zFallback);
  }
  if( !pTheirs ) pTheirs = findSchemaEntryByRootpage(aTheirs, nTheirs, iTable);
  pAnc = zName ? findSchemaEntry(aAnc, nAnc, zName) : 0;
  if( !pAnc && zFallback ) pAnc = findSchemaEntry(aAnc, nAnc, zFallback);

  zAncSql = pAnc && pAnc->zSql ? pAnc->zSql : 0;
  zOursSql = pOurs && pOurs->zSql ? pOurs->zSql : 0;
  zTheirsSql = pTheirs && pTheirs->zSql ? pTheirs->zSql : 0;

  if( schemaChoice==SCHEMA_MERGE_THEIRS ){
    char *zCopy = zTheirsSql ? sqlite3_mprintf("%s", zTheirsSql) : 0;
    if( !pOurs || !zCopy ){
      sqlite3_free(zCopy);
      return pOurs ? SQLITE_NOMEM : SQLITE_CORRUPT;
    }
    if( pzOursPrev ){
      *pzOursPrev = pOurs->zSql;
    }else{
      zOldOursSql = pOurs->zSql;
    }
    pOurs->zSql = zCopy;
  }

  if( !pOurs || !pOurs->zType || strcmp(pOurs->zType, "table")!=0 ){
    sqlite3_free(zOldOursSql);
    return SQLITE_OK;
  }
  if( !zAncSql || !zOursSql || !zTheirsSql ){
    sqlite3_free(zOldOursSql);
    return SQLITE_OK;
  }
  dlTableOptions(zAncSql, &nBody, &bStrictAnc, &bWr);
  dlTableOptions(zOursSql, &nBody, &bStrictOurs, &bWr);
  dlTableOptions(zTheirsSql, &nBody, &bStrictTheirs, &bWr);
  rc = dlComposeRetained(zAncSql, zOursSql, zTheirsSql, schemaChoice,
                         zName ? zName : zFallback, aAct, nAct,
                         &zNew, &zErr, &bConflict, &bHandled);
  sqlite3_free(zErr);
  sqlite3_free(zOldOursSql);
  if( rc!=SQLITE_OK || bConflict ){
    sqlite3_free(zNew);
    return rc;
  }
  if( zNew ){
    sqlite3_free(pOurs->zSql);
    pOurs->zSql = zNew;
  }
  return dlMergeStrictOption(bStrictAnc, bStrictOurs, bStrictTheirs,
                             &pOurs->zSql);
}

int schemaInstallDeferredClauses(
  sqlite3 *db, const char *zTable, char **azClauses, int nClauses
){
  sqlite3_stmt *pUp = 0;
  const char **azAdd = 0;
  char *zSql = 0;
  char *zNew = 0;
  u64 savedFlags;
  int i, nAdd = 0, nChange = 0, rc;
  if( nClauses<=0 || !zTable ) return SQLITE_OK;
  rc = doltliteLoadLiveSchemaSql(db, "table", "main", zTable, 0, &zSql);
  if( rc!=SQLITE_OK || !zSql ) return rc;
  azAdd = sqlite3_malloc64((u64)nClauses * sizeof(const char*));
  if( !azAdd ){
    sqlite3_free(zSql);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nClauses; i++){
    if( !azClauses[i] || !azClauses[i][0] ) continue;
    if( dlFindClause(zSql, azClauses[i]) ) continue;
    azAdd[nAdd++] = azClauses[i];
  }
  if( nAdd>0 ){
    rc = dlSpliceChecks(zSql, azAdd, nAdd, &zNew);
  }
  sqlite3_free((void*)azAdd);
  sqlite3_free(zSql);
  if( nAdd==0 || rc!=SQLITE_OK ){
    sqlite3_free(zNew);
    return rc;
  }
  /* Defensive mode ignores PRAGMA writable_schema=ON. The flag itself
  ** is what lets this one schema-text update through. */
  savedFlags = db->flags;
  db->flags = (savedFlags & ~(u64)SQLITE_Defensive) | SQLITE_WriteSchema;
  rc = sqlite3_prepare_v2(db,
      "UPDATE main.sqlite_master SET sql=?"
      " WHERE type='table' AND name=? COLLATE NOCASE",
      -1, &pUp, 0);
  if( rc==SQLITE_OK ){
    char *zKeep = 0;
    sqlite3_bind_text(pUp, 1, zNew, -1, SQLITE_STATIC);
    sqlite3_bind_text(pUp, 2, zTable, -1, SQLITE_STATIC);
    rc = sqlite3_step(pUp);
    if( rc==SQLITE_DONE ){
      rc = SQLITE_OK;
      nChange = sqlite3_changes(db);
    }
    if( rc!=SQLITE_OK ) zKeep = sqlite3_mprintf("%s", sqlite3_errmsg(db));
    sqlite3_finalize(pUp);
    if( zKeep ){
      sqlite3ErrorWithMsg(db, rc, "%s", zKeep);
      sqlite3_free(zKeep);
    }
  }
  db->flags = savedFlags;
  sqlite3_free(zNew);
  if( rc==SQLITE_OK && nChange ){
    sqlite3ResetAllSchemasOfConnection(db);
  }
  return rc;
}

int schemaTableChecksUnified(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zName,
  int *pbUnion
){
  SchemaEntry *pAnc, *pOurs, *pTheirs;
  int rc;
  *pbUnion = 0;
  if( !zName ) return SQLITE_OK;
  pAnc = findSchemaEntry(aAnc, nAnc, zName);
  pOurs = findSchemaEntry(aOurs, nOurs, zName);
  pTheirs = findSchemaEntry(aTheirs, nTheirs, zName);
  if( !pAnc || !pAnc->zSql || !pOurs || !pOurs->zSql
   || !pTheirs || !pTheirs->zSql ){
    return SQLITE_OK;
  }
  rc = dlComposeDisjointChecks(pAnc->zSql, pOurs->zSql, pTheirs->zSql,
                               0, pbUnion);
  if( rc!=SQLITE_OK || *pbUnion ) return rc;
  return dlRetainedUnified(pAnc->zSql, pOurs->zSql, pTheirs->zSql, pbUnion);
}

#endif /* DOLTLITE_PROLLY */
