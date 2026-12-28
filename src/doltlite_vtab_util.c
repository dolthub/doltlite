#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "doltlite_diff_vtab.h"
#include <stdarg.h>
#include <string.h>

int doltliteSplitRevisionRange(
  const char *zSpec,
  char **pzLeft,
  char **pzRight,
  int *pRangeType
){
  const char *zSep;
  int nLeft;
  int nSep;

  *pzLeft = 0;
  *pzRight = 0;
  *pRangeType = DOLTLITE_RANGE_NONE;
  if( !zSpec ) return SQLITE_MISMATCH;

  zSep = strstr(zSpec, "...");
  nSep = 3;
  if( !zSep ){
    zSep = strstr(zSpec, "..");
    nSep = 2;
  }
  if( !zSep ) return SQLITE_NOTFOUND;
  if( strstr(zSep + nSep, "..") ) return SQLITE_ERROR;

  nLeft = (int)(zSep - zSpec);
  if( nLeft==0 || zSep[nSep]==0 ) return SQLITE_ERROR;
  *pzLeft = sqlite3_mprintf("%.*s", nLeft, zSpec);
  *pzRight = sqlite3_mprintf("%s", zSep + nSep);
  if( !*pzLeft || !*pzRight ){
    sqlite3_free(*pzLeft);
    sqlite3_free(*pzRight);
    *pzLeft = 0;
    *pzRight = 0;
    return SQLITE_NOMEM;
  }
  *pRangeType = nSep==3 ? DOLTLITE_RANGE_THREE_DOT : DOLTLITE_RANGE_TWO_DOT;
  return SQLITE_OK;
}

void doltliteCommitQueueClear(DoltliteCommitQueue *q){
  sqlite3_free(q->aQueue);
  q->aQueue = 0;
  q->qHead = q->qTail = q->qAlloc = 0;
  if( q->visitedInit ){
    prollyHashSetFree(&q->visited);
    q->visitedInit = 0;
  }
  if( q->queuedInit ){
    prollyHashSetFree(&q->queued);
    q->queuedInit = 0;
  }
}

int doltliteCommitQueueEnqueue(
  DoltliteCommitQueue *q,
  const ProllyHash *pHash
){
  int rc;
  if( !pHash || prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  if( prollyHashSetContains(&q->visited, pHash) ) return SQLITE_OK;
  if( prollyHashSetContains(&q->queued, pHash) ) return SQLITE_OK;
  rc = DOLTLITE_GROW_ARRAY(&q->aQueue, &q->qAlloc, q->qTail + 1, 16);
  if( rc!=SQLITE_OK ) return rc;
  q->aQueue[q->qTail++] = *pHash;
  rc = prollyHashSetAdd(&q->queued, pHash);
  return rc;
}

int doltliteCommitQueueInit(
  DoltliteCommitQueue *q,
  const ProllyHash *pHead
){
  int rc;
  doltliteCommitQueueClear(q);
  rc = prollyHashSetInit(&q->visited, 64);
  if( rc!=SQLITE_OK ) return rc;
  q->visitedInit = 1;
  rc = prollyHashSetInit(&q->queued, 64);
  if( rc!=SQLITE_OK ){
    doltliteCommitQueueClear(q);
    return rc;
  }
  q->queuedInit = 1;
  rc = doltliteCommitQueueEnqueue(q, pHead);
  if( rc!=SQLITE_OK ) doltliteCommitQueueClear(q);
  return rc;
}

int doltliteCommitQueueNext(
  DoltliteCommitQueue *q,
  ProllyHash *pHash,
  int *pHas
){
  int rc;
  *pHas = 0;
  while( q->qHead < q->qTail ){
    ProllyHash cur = q->aQueue[q->qHead++];
    if( prollyHashSetContains(&q->visited, &cur) ) continue;
    rc = prollyHashSetAdd(&q->visited, &cur);
    if( rc!=SQLITE_OK ) return rc;
    *pHash = cur;
    *pHas = 1;
    return SQLITE_OK;
  }
  return SQLITE_OK;
}

int doltliteCommitQueueEnqueueParents(
  DoltliteCommitQueue *q,
  const DoltliteCommit *pCommit
){
  int i, rc;
  for(i=0; i<doltliteCommitParentCount(pCommit); i++){
    const ProllyHash *pParent = doltliteCommitParentHash(pCommit, i);
    rc = doltliteCommitQueueEnqueue(q, pParent);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

void doltliteCatalogRemoveAt(
  struct TableEntry *a, int *pn, int idx
){
  assert( a!=0 && pn!=0 && idx>=0 && idx<*pn );
  sqlite3_free(a[idx].zName);
  if( idx+1 < *pn ){
    memmove(&a[idx], &a[idx+1],
            (size_t)(*pn - idx - 1) * sizeof(struct TableEntry));
  }
  (*pn)--;
}

int doltliteCatalogReplaceEntry(
  struct TableEntry *pDst, const struct TableEntry *pSrc
){
  char *zDup = 0;
  if( pSrc->zName ){
    zDup = sqlite3_mprintf("%s", pSrc->zName);
    if( !zDup ) return SQLITE_NOMEM;
  }
  sqlite3_free(pDst->zName);
  *pDst = *pSrc;
  pDst->zName = zDup;
  return SQLITE_OK;
}

int doltliteCatalogAppendEntry(
  struct TableEntry **pa, int *pn, const struct TableEntry *pSrc
){
  struct TableEntry *aNew;
  char *zDup = 0;
  if( pSrc->zName ){
    zDup = sqlite3_mprintf("%s", pSrc->zName);
    if( !zDup ) return SQLITE_NOMEM;
  }
  aNew = sqlite3_realloc(*pa, (*pn + 1) * (int)sizeof(struct TableEntry));
  if( !aNew ){
    sqlite3_free(zDup);
    return SQLITE_NOMEM;
  }
  *pa = aNew;
  (*pa)[*pn] = *pSrc;
  (*pa)[*pn].zName = zDup;
  (*pn)++;
  return SQLITE_OK;
}

static int vtabConstraintMatchesCollation(
  sqlite3_index_info *pInfo,
  int iConstraint,
  const char *zExpected
){
  const char *zColl = sqlite3_vtab_collation(pInfo, iConstraint);
  return zColl && zExpected && sqlite3_stricmp(zColl, zExpected)==0;
}

int doltliteVtabConstraintIsBinary(
  sqlite3_index_info *pInfo,
  int iConstraint
){
  return vtabConstraintMatchesCollation(pInfo, iConstraint, "BINARY");
}

int doltliteVtabArgUsable(
  sqlite3_index_info *pInfo,
  int iColumn
){
  int i, found = 0;
  for(i=0; i<pInfo->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[i];
    if( pC->iColumn!=iColumn || pC->op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pC->usable ) return 1;
    found = 1;
  }
  return !found;
}

int doltliteBestIndexRefs(
  sqlite3_index_info *pInfo,
  int iFromCol,
  int iToCol,
  int iTableCol
){
  int i;
  int iFrom = -1;
  int iTo = -1;
  int iTbl = -1;
  int argvIdx = 1;

  if( !doltliteVtabArgUsable(pInfo, iFromCol)
   || !doltliteVtabArgUsable(pInfo, iToCol)
   || (iTableCol>=0 && !doltliteVtabArgUsable(pInfo, iTableCol)) ){
    return SQLITE_CONSTRAINT;
  }

  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable ) continue;
    if( pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pInfo->aConstraint[i].iColumn==iFromCol ){
      iFrom = i;
    }else if( pInfo->aConstraint[i].iColumn==iToCol ){
      iTo = i;
    }else if( iTableCol>=0 && pInfo->aConstraint[i].iColumn==iTableCol ){
      iTbl = i;
    }
  }

  if( iFrom>=0 ){
    pInfo->aConstraintUsage[iFrom].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iFrom].omit = 1;
  }
  if( iTo>=0 ){
    pInfo->aConstraintUsage[iTo].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iTo].omit = 1;
  }
  if( iTbl>=0 ){
    pInfo->aConstraintUsage[iTbl].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iTbl].omit = 1;
  }

  pInfo->idxNum = (iFrom>=0 ? 1 : 0) | (iTo>=0 ? 2 : 0) | (iTbl>=0 ? 4 : 0);
  pInfo->estimatedCost = 1000.0;
  return SQLITE_OK;
}

int doltliteBestIndexEq(
  sqlite3_index_info *pInfo,
  int iColumn
){
  int i;
  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable ) continue;
    if( pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pInfo->aConstraint[i].iColumn!=iColumn ) continue;
    if( !doltliteVtabConstraintIsBinary(pInfo, i) ) continue;
    pInfo->aConstraintUsage[i].argvIndex = 1;
    pInfo->aConstraintUsage[i].omit = 0;
    pInfo->idxNum = 1;
    pInfo->estimatedCost = 1.0;
    pInfo->estimatedRows = 1;
    return SQLITE_OK;
  }
  pInfo->idxNum = 0;
  return SQLITE_OK;
}

int doltliteBestIndexIntPkRange(
  sqlite3_index_info *pInfo,
  int iPkCol,
  int idxEq,
  int idxGe,
  int idxLe,
  int idxGt,
  int idxLt,
  double fullCost,
  sqlite3_int64 fullRows,
  double eqCost,
  sqlite3_int64 eqRows,
  double rangeCost,
  sqlite3_int64 rangeRows,
  int *pnArg
){
  int iEq = -1, iGe = -1, iLe = -1, iGt = -1, iLt = -1;
  int i, nArg, idxNum = 0;

  pInfo->estimatedCost = fullCost;
  pInfo->estimatedRows = fullRows;

  if( iPkCol < 0 ){
    if( !pnArg ) pInfo->idxNum = 0;
    return SQLITE_OK;
  }

  nArg = (pnArg && *pnArg > 1) ? (*pnArg - 1) : 0;

  for(i=0; i<pInfo->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[i];
    if( !pC->usable ) continue;
    if( pC->iColumn != iPkCol ) continue;
    switch( pC->op ){
      case SQLITE_INDEX_CONSTRAINT_EQ: if( iEq<0 ) iEq = i; break;
      case SQLITE_INDEX_CONSTRAINT_GE: if( iGe<0 ) iGe = i; break;
      case SQLITE_INDEX_CONSTRAINT_LE: if( iLe<0 ) iLe = i; break;
      case SQLITE_INDEX_CONSTRAINT_GT: if( iGt<0 ) iGt = i; break;
      case SQLITE_INDEX_CONSTRAINT_LT: if( iLt<0 ) iLt = i; break;
      default: break;
    }
  }

  if( iEq >= 0 ){
    pInfo->aConstraintUsage[iEq].argvIndex = ++nArg;
    /* Apply to rendered values: visited key shape may not match the
    ** declared rowid alias. Seek stays a pushdown fast path. */
    pInfo->aConstraintUsage[iEq].omit = 0;
    idxNum |= idxEq;
    pInfo->estimatedCost = eqCost;
    pInfo->estimatedRows = eqRows;
  }else{
    if( iGe >= 0 ){
      pInfo->aConstraintUsage[iGe].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iGe].omit = 0;
      idxNum |= idxGe;
    }
    if( iGt >= 0 ){
      pInfo->aConstraintUsage[iGt].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iGt].omit = 0;
      idxNum |= idxGt;
    }
    if( iLe >= 0 ){
      pInfo->aConstraintUsage[iLe].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iLe].omit = 0;
      idxNum |= idxLe;
    }
    if( iLt >= 0 ){
      pInfo->aConstraintUsage[iLt].argvIndex = ++nArg;
      pInfo->aConstraintUsage[iLt].omit = 0;
      idxNum |= idxLt;
    }
    if( idxNum != 0 ){
      pInfo->estimatedCost = rangeCost;
      pInfo->estimatedRows = rangeRows;
    }
  }

  if( pnArg ){
    *pnArg = nArg + 1;
    pInfo->idxNum |= idxNum;
  }else{
    pInfo->idxNum = idxNum;
  }
  return SQLITE_OK;
}

int doltliteExactInt64Arg(
  sqlite3_value *pArg,
  i64 *pValue
){
  if( sqlite3_value_type(pArg)==SQLITE_NULL ) return -1;
  if( sqlite3_value_numeric_type(pArg)!=SQLITE_INTEGER ) return 0;
  *pValue = sqlite3_value_int64(pArg);
  return 1;
}

static int pkRangeIsEmptyIntKey(const DoltlitePkRange *pRange){
  if( pRange->isEmpty ) return 1;
  if( pRange->hasPkLo && pRange->pkLoStrict && pRange->pkLo==LARGEST_INT64 ){
    return 1;
  }
  if( pRange->hasPkHi && pRange->pkHiStrict && pRange->pkHi==SMALLEST_INT64 ){
    return 1;
  }
  return 0;
}

static int pkRangeMatchesUpper(const DoltlitePkRange *pRange, i64 k){
  if( !pRange->hasPkHi ) return 1;
  if( pRange->pkHiStrict ) return k < pRange->pkHi;
  return k <= pRange->pkHi;
}

static int pkRangeMatchesCursorUpper(
  const DoltlitePkRange *pRange,
  ProllyCursor *pCur
){
  return pkRangeMatchesUpper(pRange, prollyCursorIntKey(pCur));
}

static int pkRangeApplyBound(
  int argc,
  sqlite3_value **argv,
  int *piArg,
  DoltlitePkRange *pRange,
  int isUpper,
  int isStrict
){
  int eArg;
  i64 v;
  if( *piArg >= argc ) return 1;
  eArg = doltliteExactInt64Arg(argv[(*piArg)++], &v);
  if( eArg<0 ){
    pRange->isEmpty = 1;
    return 0;
  }
  if( eArg>0 ){
    if( isUpper ){
      if( !isStrict || !pRange->hasPkHi || v <= pRange->pkHi ){
        pRange->pkHi = v;
        pRange->hasPkHi = 1;
        pRange->pkHiStrict = isStrict;
      }
    }else{
      if( !isStrict || !pRange->hasPkLo || v >= pRange->pkLo ){
        pRange->pkLo = v;
        pRange->hasPkLo = 1;
        pRange->pkLoStrict = isStrict;
      }
    }
  }
  return 1;
}

static void pkRangeFromArgs(
  int idxNum,
  int idxEq,
  int idxGe,
  int idxLe,
  int idxGt,
  int idxLt,
  int argc,
  sqlite3_value **argv,
  DoltlitePkRange *pRange
){
  int iArg = 0;
  memset(pRange, 0, sizeof(*pRange));

  if( idxNum & idxEq ){
    pkRangeApplyBound(argc, argv, &iArg, pRange, 0, 0);
  }else{
    if( (idxNum & idxGe) && !pkRangeApplyBound(argc, argv, &iArg, pRange, 0, 0) ) return;
    if( (idxNum & idxGt) && !pkRangeApplyBound(argc, argv, &iArg, pRange, 0, 1) ) return;
    if( (idxNum & idxLe) && !pkRangeApplyBound(argc, argv, &iArg, pRange, 1, 0) ) return;
    if( (idxNum & idxLt) && !pkRangeApplyBound(argc, argv, &iArg, pRange, 1, 1) ) return;
  }
}

/* Proleptic Gregorian arithmetic: the C library cannot convert the full
** range of commit dates on every platform. */
void doltliteResultTimestamp(sqlite3_context *ctx, i64 timestamp){
  i64 days = timestamp/86400;
  i64 sec = timestamp - days*86400;
  i64 z, era, doe, yoe, doy, mp, y;
  int m, d;
  char buf[48];
  if( sec<0 ){ sec += 86400; days--; }
  z = days + 719468;
  era = (z>=0 ? z : z-146096)/146097;
  doe = z - era*146097;
  yoe = (doe - doe/1460 + doe/36524 - doe/146096)/365;
  doy = doe - (365*yoe + yoe/4 - yoe/100);
  mp = (5*doy + 2)/153;
  d = (int)(doy - (153*mp + 2)/5 + 1);
  m = (int)(mp<10 ? mp+3 : mp-9);
  y = yoe + era*400 + (m<=2);
  sqlite3_snprintf(sizeof(buf), buf, "%04lld-%02d-%02d %02d:%02d:%02d",
                   y, m, d, (int)(sec/3600), (int)(sec/60%60), (int)(sec%60));
  sqlite3_result_text(ctx, buf, -1, SQLITE_TRANSIENT);
}

void doltliteRefResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zNotFound,
  const char *zExists
){
  if( rc==SQLITE_NOTFOUND ){
    sqlite3_result_error(ctx, zNotFound, -1);
  }else if( rc==SQLITE_ERROR && zExists ){
    sqlite3_result_error(ctx, zExists, -1);
  }else{
    /* Order matters: result_error_code only supplies text when the result is
    ** still NULL, so it keeps the message and corrects the code a caller
    ** tests with sqlite3_errcode(). */
    sqlite3_result_error(ctx, sqlite3_errstr(rc), -1);
    sqlite3_result_error_code(ctx, rc);
  }
}

void doltliteLookupResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zNotFound
){
  if( doltliteLookupRcIsStoreError(rc) ){
    sqlite3_result_error(ctx, sqlite3_errstr(rc), -1);
    sqlite3_result_error_code(ctx, rc);
  }else{
    sqlite3_result_error(ctx, zNotFound, -1);
  }
}

int doltliteVtabDisconnect(sqlite3_vtab *pVtab){
  sqlite3_free(pVtab);
  return SQLITE_OK;
}

int doltliteVtabClose(sqlite3_vtab_cursor *pCur){
  sqlite3_free(pCur);
  return SQLITE_OK;
}

int doltliteVtabZeroRowid(
  sqlite3_vtab_cursor *pCursor,
  sqlite3_int64 *pRowid
){
  (void)pCursor;
  *pRowid = 0;
  return SQLITE_OK;
}

int doltliteVtabOpenCursor(
  sqlite3_vtab_cursor **ppCursor,
  int nByte
){
  sqlite3_vtab_cursor *pCur;
  pCur = sqlite3_malloc(nByte);
  if( !pCur ) return SQLITE_NOMEM;
  memset(pCur, 0, nByte);
  *ppCursor = pCur;
  return SQLITE_OK;
}

/* The placeholder table in a declared schema does not exist, so authorizing
** reads of it only gives a sandbox a way to fail the constructor. */
int doltliteDeclareVtab(sqlite3 *db, const char *zSchema){
  DoltliteAuthShield shield;
  int nColumnLimit = db->aLimit[SQLITE_LIMIT_COLUMN];
  int rc;
  doltliteAuthShieldEnter(db, &shield);
  /* dolt_conflicts_<t> carries three copies of the table's columns and
  ** dolt_diff_<t> two, so a table at the column limit needs more. */
  db->aLimit[SQLITE_LIMIT_COLUMN] = 3*nColumnLimit + 16;
  rc = sqlite3_declare_vtab(db, zSchema);
  db->aLimit[SQLITE_LIMIT_COLUMN] = nColumnLimit;
  doltliteAuthShieldLeave(&shield);
  return rc;
}

int doltliteVtabConnectSimple(
  sqlite3 *db,
  const char *zSchema,
  int nByte,
  sqlite3_vtab **ppVtab
){
  sqlite3_vtab *pVtab;
  int rc = doltliteDeclareVtab(db, zSchema);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_vtab_config(db, SQLITE_VTAB_INNOCUOUS);
  pVtab = sqlite3_malloc(nByte);
  if( !pVtab ) return SQLITE_NOMEM;
  memset(pVtab, 0, nByte);
  *ppVtab = pVtab;
  return SQLITE_OK;
}

int doltliteVtabConnectSpec(
  sqlite3 *db, void *pAux, int argc, const char *const *argv,
  sqlite3_vtab **ppVtab, char **pzErr
){
  const DoltliteSimpleVtabSpec *pSpec = (const DoltliteSimpleVtabSpec*)pAux;
  DoltliteSimpleVtab *pVtab;
  int rc;
  (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db, pSpec->zSchema, sizeof(*pVtab), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  pVtab = (DoltliteSimpleVtab*)*ppVtab;
  pVtab->db = db;
  pVtab->szCursor = pSpec->szCursor;
  return SQLITE_OK;
}

int doltliteVtabOpenSpec(
  sqlite3_vtab *pVtab,
  sqlite3_vtab_cursor **ppCursor
){
  return doltliteVtabOpenCursor(ppCursor, ((DoltliteSimpleVtab*)pVtab)->szCursor);
}

int doltliteRowCursorNext(sqlite3_vtab_cursor *pCur){
  ((DoltliteRowCursor*)pCur)->iRow++;
  return SQLITE_OK;
}

int doltliteRowCursorEof(sqlite3_vtab_cursor *pCur){
  DoltliteRowCursor *c = (DoltliteRowCursor*)pCur;
  return c->iRow >= c->nRows;
}

int doltliteRowCursorRowid0(sqlite3_vtab_cursor *pCur, sqlite3_int64 *pRowid){
  *pRowid = ((DoltliteRowCursor*)pCur)->iRow;
  return SQLITE_OK;
}

int doltliteRowCursorRowid1(sqlite3_vtab_cursor *pCur, sqlite3_int64 *pRowid){
  *pRowid = ((DoltliteRowCursor*)pCur)->iRow + 1;
  return SQLITE_OK;
}

static int vtabColumnNameUsed(
  char *const *azName,
  int nName,
  int iName,
  const char *zPrefix,
  const char *const *azReserved,
  int nReserved,
  const char *zCandidate
){
  int i;
  int nPrefix = (int)strlen(zPrefix);
  if( (int)strlen(zCandidate)>=nPrefix
   && sqlite3_strnicmp(zCandidate,zPrefix,nPrefix)==0 ){
    for(i=0; i<nName; i++){
      if( i!=iName
       && sqlite3_stricmp(zCandidate+nPrefix,azName[i])==0 ){
        return 1;
      }
    }
  }
  for(i=0; i<nReserved; i++){
    if( sqlite3_stricmp(zCandidate,azReserved[i])==0 ) return 1;
  }
  return 0;
}

char *doltliteDisambiguatedColumnName(
  char *const *azName,
  int nName,
  int iName,
  const char *zPrefix,
  const char *const *azReserved,
  int nReserved
){
  char *zBase;
  char *zColumn;
  int iSuffix = 1;
  if( !zPrefix ) zPrefix = "";
  zBase = sqlite3_mprintf("%s%s",zPrefix,azName[iName]);
  zColumn = zBase;
  if( !zBase ) return 0;
  while( vtabColumnNameUsed(azName,nName,iName,zPrefix,
                            azReserved,nReserved,zColumn) ){
    if( zColumn!=zBase ) sqlite3_free(zColumn);
    zColumn = sqlite3_mprintf("%s_%d",zBase,iSuffix++);
    if( !zColumn ){
      sqlite3_free(zBase);
      return 0;
    }
  }
  if( zColumn!=zBase ) sqlite3_free(zBase);
  return zColumn;
}

int doltliteAppendDisambiguatedColumnList(
  sqlite3_str *pStr,
  char *const *azName,
  int nName,
  const char *zPrefix,
  const char *zSep,
  const char *const *azReserved,
  int nReserved,
  int iIntegerPk,
  char *const *azDecl
){
  int i;
  if( !zSep ) zSep = ", ";
  for(i=0; i<nName; i++){
    char *zColumn = doltliteDisambiguatedColumnName(azName,nName,i,zPrefix,
                                                    azReserved,nReserved);
    if( !zColumn ) return SQLITE_NOMEM;
    if( i>0 ) sqlite3_str_appendall(pStr,zSep);
    sqlite3_str_appendf(pStr,"\"%w\"%s",zColumn,
                        azDecl ? azDecl[i]
                          : i==iIntegerPk ? " INTEGER" : "");
    sqlite3_free(zColumn);
    if( sqlite3_str_errcode(pStr)!=SQLITE_OK ) return sqlite3_str_errcode(pStr);
  }
  return SQLITE_OK;
}

int doltliteVtabSetErr(
  sqlite3_vtab *pVtab,
  int rc,
  const char *zFmt,
  ...
){
  va_list ap;
  if( !pVtab ) return rc;
  sqlite3_free(pVtab->zErrMsg);
  va_start(ap, zFmt);
  pVtab->zErrMsg = sqlite3_vmprintf(zFmt, ap);
  va_end(ap);
  return pVtab->zErrMsg ? rc : SQLITE_NOMEM;
}

int doltliteVtabSetErrmsgFromDb(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int rc
){
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf("%s", sqlite3_errmsg(db));
  return rc;
}

int doltliteVtabRejectStockSqlite(
  sqlite3_vtab *pVtab,
  sqlite3 *db
){
  if( !doltliteIsStockSqliteDb(db) ) return SQLITE_OK;
  return doltliteVtabSetErr(pVtab, SQLITE_ERROR, "%s",
                            doltliteVcUnavailableMessage(db));
}

int doltliteGrowArrayImpl(
  void **ppArr, int *pnAlloc, int nNeeded, int elemSize, int seed
){
  i64 nNew;
  void *pNew;
  if( nNeeded <= *pnAlloc ) return SQLITE_OK;
  if( elemSize <= 0 || nNeeded < 0 || seed <= 0 ) return SQLITE_NOMEM;
  nNew = *pnAlloc>0 ? (i64)*pnAlloc * 2 : (i64)seed;
  while( nNew < (i64)nNeeded ){
    if( nNew > (i64)0x7fffffff/2 ){ nNew = (i64)0x7fffffff; break; }
    nNew *= 2;
  }
  if( nNew < (i64)nNeeded ) return SQLITE_NOMEM;
  if( nNew > (i64)0x7fffffff/(i64)elemSize ) return SQLITE_NOMEM;
  pNew = sqlite3_realloc(*ppArr, (int)(nNew * (i64)elemSize));
  if( !pNew ) return SQLITE_NOMEM;
  *ppArr = pNew;
  *pnAlloc = (int)nNew;
  return SQLITE_OK;
}

int doltliteAppendUniqueName(
  char ***paz, int *pn, int *pnAlloc, const char *zName
){
  char *zCopy;
  if( !paz || !zName ) return SQLITE_OK;
  if( doltliteNameInListNoCase(*paz, *pn, zName) ) return SQLITE_OK;
  zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  if( pnAlloc ){
    int rc = DOLTLITE_GROW_ARRAY(paz, pnAlloc, *pn + 1, 8);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zCopy);
      return rc;
    }
  }else{
    char **aNew = sqlite3_realloc64(*paz, (sqlite3_uint64)(*pn + 1) * sizeof(char*));
    if( !aNew ){
      sqlite3_free(zCopy);
      return SQLITE_NOMEM;
    }
    *paz = aNew;
  }
  (*paz)[(*pn)++] = zCopy;
  return SQLITE_OK;
}

void doltliteVtabCommonReset(DoltliteVtabCursorCommon *c){
  if( c->tblCurOpen ){
    prollyCursorClose(&c->tblCur);
    c->tblCurOpen = 0;
  }
  sqlite3_free(c->pVal);
  c->pVal = 0;
  c->nVal = 0;
  c->hasRow = 0;
  c->iRowid = 0;
  c->rootIntKey = 0;
}

int doltliteVtabCommonCaptureRowSide(
  DoltliteVtabCursorCommon *c, sqlite3 *db, const char *zTableName,
  const DoltliteSideCols *pSide
){
  const u8 *pVal; int nVal;
  const u8 *pRowKey; int nRowKey;
  sqlite3_free(c->pVal);
  c->pVal = 0; c->nVal = 0;
  prollyCursorKey(&c->tblCur, &pRowKey, &nRowKey);
  c->keyHash = doltliteFnv1aBytes(DOLTLITE_FNV1A_OFFSET, pRowKey, nRowKey);
  /* Blob-key nodes have no integer key; follow the node, not the table, when
  ** history spans a key-shape change. */
  c->intKey = c->rootIntKey ? prollyCursorIntKey(&c->tblCur) : 0;
  {
    int rc = prollyCursorValueFull(&c->tblCur, &pVal, &nVal);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pVal && nVal>0 ){
    c->pVal = sqlite3_malloc(nVal);
    if( !c->pVal ) return SQLITE_NOMEM;
    memcpy(c->pVal, pVal, nVal);
    c->nVal = nVal;
  }else{
    /* Clustered all-PK rows store an empty value; rebuild the record from the key. */
    const u8 *pKey; int nKey;
    int rc;
    prollyCursorKey(&c->tblCur, &pKey, &nKey);
    rc = pSide && pSide->valid
      ? doltliteRecordFromClusteredKeyCols(db, &pSide->ci, pKey, nKey,
                                           &c->pVal, &c->nVal)
      : doltliteRecordFromClusteredKey(db, zTableName, pKey, nKey,
                                       &c->pVal, &c->nVal);
    if( rc!=SQLITE_OK ) return rc;
  }
  c->hasRow = 1;
  return SQLITE_OK;
}

int doltliteSideColsMatchIntPk(
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared
){
  int iPk = pDeclared->iPkCol;
  return iPk>=0 && (!pSide->valid
      || (pSide->ci.iPkCol>=0
          && pSide->aDeclToSide[iPk]==pSide->ci.iPkCol));
}

static int pkSlotToDeclCol(const DoltliteColInfo *ci, int slot){
  int i;
  if( !ci->aColToRec ) return -1;
  for(i=0; i<ci->nCol; i++){
    if( ci->aColToRec[i]==slot ) return i;
  }
  return -1;
}

/* 1 if a clustered sort-key seek using the live PK is valid on this side. */
static int sideColsMatchClusteredPk(
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared,
  const Index *pPk
){
  const DoltliteColInfo *pStored;
  int i;
  if( pDeclared->bHasRowid || pDeclared->nPk<=0 ) return 0;
  if( !pPk || HasRowid(pPk->pTable) || pPk->nKeyCol!=pDeclared->nPk ){
    return 0;
  }
  pStored = pSide && pSide->valid ? &pSide->ci : pDeclared;
  if( pStored->bHasRowid || pStored->nPk!=pDeclared->nPk ) return 0;
  if( !pDeclared->azName || !pStored->azName ) return 0;
  if( !pStored->aPkSortFlags || !pStored->azPkColl || !pStored->aAffinity ){
    return 0;
  }
  for(i=0; i<pDeclared->nPk; i++){
    int iDecl = pkSlotToDeclCol(pDeclared, i);
    int iSide = pkSlotToDeclCol(pStored, i);
    int iKey = pPk->aiColumn[i];
    if( iDecl<0 || iSide<0 ) return 0;
    if( iKey<0
     || sqlite3_stricmp(pDeclared->azName[iDecl], pStored->azName[iSide])!=0
     || sqlite3_stricmp(pDeclared->azName[iDecl],
                        pPk->pTable->aCol[iKey].zCnName)!=0 ){
      return 0;
    }
    if( pPk->aSortOrder[i]!=pStored->aPkSortFlags[i]
     || sqlite3_stricmp(pPk->azColl[i], pStored->azPkColl[i])!=0
     || pPk->pTable->aCol[iKey].affinity!=pStored->aAffinity[iSide] ){
      return 0;
    }
  }
  return 1;
}

int doltliteBestIndexClusteredPkEq(
  sqlite3_index_info *pInfo,
  const DoltliteColInfo *ci,
  const Index *pPk,
  int idxEq,
  int *pnArg
){
  int *aDecl = 0;
  int *aEq = 0;
  int i, j, nArg, nPk;

  if( !pInfo || !pPk ) return SQLITE_OK;
  if( ci ){
    if( ci->bHasRowid || ci->nPk<=0 || !ci->aColToRec ) return SQLITE_OK;
    if( pPk->nKeyCol!=ci->nPk ) return SQLITE_OK;
    nPk = ci->nPk;
  }else{
    if( pPk->nKeyCol<=0 ) return SQLITE_OK;
    nPk = pPk->nKeyCol;
  }

  aDecl = sqlite3_malloc64((sqlite3_int64)nPk * sizeof(int));
  aEq = sqlite3_malloc64((sqlite3_int64)nPk * sizeof(int));
  if( !aDecl || !aEq ){
    sqlite3_free(aDecl);
    sqlite3_free(aEq);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nPk; i++){
    aDecl[i] = ci ? -1 : i;
    aEq[i] = -1;
  }
  if( ci ){
    for(i=0; i<ci->nCol; i++){
      int slot = ci->aColToRec[i];
      if( slot>=0 && slot<nPk ) aDecl[slot] = i;
    }
    for(i=0; i<nPk; i++){
      if( aDecl[i]<0 ) goto clustered_done;
    }
  }
  for(i=0; i<nPk; i++){
    for(j=0; j<pInfo->nConstraint; j++){
      const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[j];
      if( !pC->usable ) continue;
      if( pC->iColumn!=aDecl[i] ) continue;
      if( pC->op==SQLITE_INDEX_CONSTRAINT_EQ
       && vtabConstraintMatchesCollation(pInfo, j, pPk->azColl[i]) ){
        aEq[i] = j;
        break;
      }
    }
    if( aEq[i]<0 ) goto clustered_done;
  }
  nArg = (pnArg && *pnArg>=1) ? *pnArg : 1;
  for(i=0; i<nPk; i++){
    pInfo->aConstraintUsage[aEq[i]].argvIndex = nArg++;
    pInfo->aConstraintUsage[aEq[i]].omit = 0;
  }
  if( pnArg ) *pnArg = nArg;
  pInfo->idxNum |= idxEq;
  pInfo->estimatedCost = 10.0;
  pInfo->estimatedRows = 1;

clustered_done:
  sqlite3_free(aDecl);
  sqlite3_free(aEq);
  return SQLITE_OK;
}

void doltlitePkScanClear(DoltlitePkScan *p){
  sqlite3_free(p->pPkBlob);
  memset(p, 0, sizeof(*p));
}

int doltlitePkScanParseArgs(
  DoltlitePkScan *pScan,
  sqlite3 *db,
  const char *zTableName,
  int bIntPk,
  int nPkCols,
  int idxNum,
  int idxEq, int idxGe, int idxLe, int idxGt, int idxLt,
  int argc, sqlite3_value **argv,
  int bBuildBlob,
  int *piArg,
  int *pEmpty
){
  int iArg = 0;
  int empty = 0;

  pScan->idxNum = idxNum;
  if( (idxNum & idxEq) && !bIntPk && nPkCols>0 ){
    int iPk;
    if( argc<nPkCols ){
      empty = 1;
    }else{
      for(iPk=0; iPk<nPkCols; iPk++){
        if( sqlite3_value_type(argv[iPk])==SQLITE_NULL ){
          empty = 1;
          break;
        }
      }
      if( !empty && bBuildBlob ){
        int rc = doltliteSortKeyFromPkValues(db, zTableName,
                                             nPkCols, argv,
                                             &pScan->pPkBlob, &pScan->nPkBlob);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    iArg = nPkCols;
  }else{
    pkRangeFromArgs(idxNum, idxEq, idxGe, idxLe, idxGt, idxLt,
                    argc, argv, &pScan->pkRange);
    if( pScan->pkRange.isEmpty ) empty = 1;
    if( idxNum & idxEq ){
      iArg = 1;
    }else{
      if( idxNum & idxGe ) iArg++;
      if( idxNum & idxGt ) iArg++;
      if( idxNum & idxLe ) iArg++;
      if( idxNum & idxLt ) iArg++;
    }
  }
  if( piArg ) *piArg = iArg;
  if( pEmpty ) *pEmpty = empty;
  return SQLITE_OK;
}

int doltliteVtabParsePkArgs(
  DoltlitePkScan *pScan,
  const DoltliteVtabCommon *v,
  int idxNum,
  int idxEq, int idxGe, int idxLe, int idxGt, int idxLt,
  int argc, sqlite3_value **argv,
  int bBuildBlob,
  int *piArg,
  int *pEmpty
){
  return doltlitePkScanParseArgs(pScan, v->db, v->zTableName,
                                 v->cols.iPkCol>=0, v->cols.nPk,
                                 idxNum, idxEq, idxGe, idxLe, idxGt, idxLt,
                                 argc, argv, bBuildBlob, piArg, pEmpty);
}

int doltlitePkCursorOpen(
  ProllyCursor *pCur,
  int *pCurOpen,
  DoltlitePkScan *pScan,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pTableRoot,
  u8 flags,
  int bAllowIntSeek,
  int bAllowBlobSeek,
  int idxEq,
  int idxAny
){
  int rootIntKey;
  int rc = SQLITE_OK, res;
  *pCurOpen = 0;
  pScan->pkSeekable = 0;
  pScan->pkBlobSeekable = 0;
  if( prollyHashIsEmpty(pTableRoot) ) return SQLITE_OK;

  prollyCursorInit(pCur, cs, pCache, pTableRoot, flags);
  rootIntKey = (flags & PROLLY_NODE_INTKEY) != 0;

  if( !rootIntKey && bAllowBlobSeek && pScan->pPkBlob && pScan->nPkBlob>0
   && (pScan->idxNum & idxEq) ){
    rc = prollyCursorSeekBlob(pCur, pScan->pPkBlob, pScan->nPkBlob, &res);
    if( rc!=SQLITE_OK || res!=0 || !prollyCursorIsValid(pCur) ) goto close_done;
    *pCurOpen = 1;
    pScan->pkBlobSeekable = 1;
    return SQLITE_OK;
  }

  pScan->pkSeekable = rootIntKey
                  && bAllowIntSeek
                  && (pScan->idxNum & idxAny) != 0;

  if( pScan->pkSeekable && pkRangeIsEmptyIntKey(&pScan->pkRange) ){
    goto close_done;
  }

  if( pScan->pkSeekable && (pScan->idxNum & idxEq) && pScan->pkRange.hasPkLo ){
    rc = prollyCursorSeekInt(pCur, pScan->pkRange.pkLo, &res);
    if( rc!=SQLITE_OK || res!=0 || !prollyCursorIsValid(pCur) ) goto close_done;
    *pCurOpen = 1;
    return SQLITE_OK;
  }

  if( pScan->pkSeekable && pScan->pkRange.hasPkLo ){
    i64 startKey = pScan->pkRange.pkLo;
    if( pScan->pkRange.pkLoStrict ) startKey++;
    rc = prollyCursorSeekInt(pCur, startKey, &res);
    if( rc!=SQLITE_OK ) goto close_done;
    if( res<0 ){
      rc = prollyCursorNext(pCur);
      if( rc!=SQLITE_OK ) goto close_done;
    }
    if( !prollyCursorIsValid(pCur)
     || !pkRangeMatchesCursorUpper(&pScan->pkRange, pCur) ){
      goto close_done;
    }
    *pCurOpen = 1;
    return SQLITE_OK;
  }

  rc = prollyCursorFirst(pCur, &res);
  if( rc!=SQLITE_OK || res ) goto close_done;
  if( pScan->pkSeekable && pScan->pkRange.hasPkHi
   && !pkRangeMatchesCursorUpper(&pScan->pkRange, pCur) ){
    goto close_done;
  }
  *pCurOpen = 1;
  return SQLITE_OK;

close_done:
  prollyCursorClose(pCur);
  return rc;
}

int doltlitePkCursorNext(
  ProllyCursor *pCur,
  int *pCurOpen,
  const DoltlitePkScan *pScan,
  int idxEq
){
  int rc;
  if( !*pCurOpen ) return SQLITE_OK;
  if( (pScan->idxNum & idxEq)
   && ((pScan->pkSeekable && pScan->pkRange.hasPkLo) || pScan->pkBlobSeekable) ){
    prollyCursorClose(pCur);
    *pCurOpen = 0;
    return SQLITE_OK;
  }
  rc = prollyCursorNext(pCur);
  if( rc!=SQLITE_OK ){
    prollyCursorClose(pCur);
    *pCurOpen = 0;
    return rc;
  }
  if( !prollyCursorIsValid(pCur)
   || (pScan->pkSeekable
       && !pkRangeMatchesCursorUpper(&pScan->pkRange, pCur)) ){
    prollyCursorClose(pCur);
    *pCurOpen = 0;
  }
  return SQLITE_OK;
}

int doltliteVtabOpenPkScan(
  DoltliteVtabCursorCommon *c,
  DoltlitePkScan *pScan,
  const DoltliteVtabCommon *v,
  const DoltliteSideCols *pSide,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pTableRoot,
  u8 flags,
  Table *pLiveTab,
  int idxEq,
  int idxAny
){
  int bAllowBlob = sideColsMatchClusteredPk(pSide, &v->cols,
                       pLiveTab ? sqlite3PrimaryKeyIndex(pLiveTab) : 0);
  int bAllowInt = doltliteSideColsMatchIntPk(pSide, &v->cols);
  if( !prollyHashIsEmpty(pTableRoot) ){
    c->rootIntKey = (flags & PROLLY_NODE_INTKEY) != 0;
  }
  return doltlitePkCursorOpen(&c->tblCur, &c->tblCurOpen, pScan,
                              cs, pCache, pTableRoot, flags,
                              bAllowInt, bAllowBlob, idxEq, idxAny);
}

int doltliteVtabCommonDisconnect(sqlite3_vtab *pVtab){
  DoltliteVtabCommon *v = (DoltliteVtabCommon*)pVtab;
  sqlite3_free(v->zTableName);
  doltliteFreeColInfo(&v->cols);
  sqlite3_free(v);
  return SQLITE_OK;
}

int doltliteVtabCommonEof(sqlite3_vtab_cursor *cur){
  DoltliteVtabCursorCommon *c = (DoltliteVtabCursorCommon*)cur;
  return !c->hasRow;
}

int doltliteVtabCommonRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  *r = ((DoltliteVtabCursorCommon*)cur)->iRowid;
  return SQLITE_OK;
}

int doltliteVtabConnectTable(
  sqlite3 *db, int argc, const char *const *argv,
  const char *zPrefix, int nByte,
  char *(*xBuildSchema)(const DoltliteColInfo*),
  int historical,
  sqlite3_vtab **ppVtab, char **pzErr
){
  DoltliteVtabCommon *v;
  const char *zMod = argv[0];
  size_t nPrefix = strlen(zPrefix);
  char *zSchema;
  int rc;

  v = sqlite3_malloc(nByte);
  if( !v ) return SQLITE_NOMEM;
  memset(v, 0, nByte);
  v->db = db;

  if( zMod && strncmp(zMod, zPrefix, nPrefix)==0 ){
    v->zTableName = sqlite3_mprintf("%s", zMod + nPrefix);
  }else if( argc > 3 ){
    v->zTableName = sqlite3_mprintf("%s", argv[3]);
  }else{
    v->zTableName = sqlite3_mprintf("");
  }
  if( !v->zTableName ){
    doltliteVtabCommonDisconnect(&v->base);
    return SQLITE_NOMEM;
  }

  {
    Table *pLiveTab = sqlite3FindTable(db, v->zTableName, "main");
    if( pLiveTab && IsVirtual(pLiveTab) ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf("virtual table '%s' is not supported by %s",
                                 v->zTableName, zMod ? zMod : zPrefix);
      }
      doltliteVtabCommonDisconnect(&v->base);
      return SQLITE_ERROR;
    }
  }

  if( historical ){
    rc = doltliteLoadHistoricalTableColumns(db, zMod, v->zTableName,
                                             &v->cols, pzErr);
  }else{
    rc = doltliteLoadUserTableColumns(db, v->zTableName, &v->cols, pzErr);
  }
  if( rc==SQLITE_OK && v->cols.nCol<=0 ) rc = SQLITE_NOTFOUND;
  if( rc==SQLITE_NOTFOUND
   || (rc==SQLITE_ERROR && v->cols.nCol<=0
    && !(pzErr && *pzErr && strncmp(*pzErr, "virtual table ", 14)==0)) ){
    if( pzErr ){
      sqlite3_free(*pzErr);
      *pzErr = sqlite3_mprintf("no such table: %s", zMod);
      rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
    }else{
      rc = SQLITE_ERROR;
    }
  }
  if( rc==SQLITE_OK ){
    zSchema = xBuildSchema(&v->cols);
    if( !zSchema ){
      rc = SQLITE_NOMEM;
    }else{
      rc = doltliteDeclareVtab(db, zSchema);
      sqlite3_free(zSchema);
    }
  }
  if( rc!=SQLITE_OK ){
    doltliteVtabCommonDisconnect(&v->base);
    return rc;
  }
  sqlite3_vtab_config(db, SQLITE_VTAB_INNOCUOUS);
  *ppVtab = &v->base;
  return SQLITE_OK;
}

int doltliteVtabArgText2(
  sqlite3_vtab *pVtab,
  sqlite3_value *pVal,
  const char *zPrefix,
  const char *zSuffix,
  const char **pzOut
){
  const char *z;
  if( !pVal || sqlite3_value_type(pVal)==SQLITE_NULL ){
    return doltliteVtabSetErr(pVtab, SQLITE_ERROR,
        "%s%s: invalid argument: NULL", zPrefix, zSuffix ? zSuffix : "");
  }
  z = (const char*)sqlite3_value_text(pVal);
  if( !z ) return SQLITE_NOMEM;
  if( memchr(z, 0, (size_t)sqlite3_value_bytes(pVal))!=0 ){
    return doltliteVtabSetErr(pVtab, SQLITE_ERROR,
        "%s%s: invalid argument: contains a NUL byte",
        zPrefix, zSuffix ? zSuffix : "");
  }
  *pzOut = z;
  return SQLITE_OK;
}

int doltliteVtabSetNotFoundError(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int rc,
  const char *zFmt,
  ...
){
  int csRc;
  va_list ap;
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = 0;
  csRc = doltliteVtabMapChunkSourceError(pVtab, db, rc, SQLITE_OK);
  if( csRc!=SQLITE_OK ) return csRc;
  va_start(ap, zFmt);
  pVtab->zErrMsg = sqlite3_vmprintf(zFmt, ap);
  va_end(ap);
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

void doltliteCatalogViewClear(DoltliteCatalogView *p){
  addNameIndexFree(&p->idx);
  doltliteFreeCatalog(p->aCat, p->nCat);
  sqlite3_free(p->aVtab);
  freeSchemaEntries(p->aSchema, p->nSchema);
  memset(p, 0, sizeof(*p));
}

int doltliteCatalogViewLoad(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  int flags,
  DoltliteCatalogView *p
){
  int rc = SQLITE_OK;
  memset(p, 0, sizeof(*p));
  if( !pCatHash ) return SQLITE_OK;
  if( flags & (DOLTLITE_CATVIEW_TABLES | DOLTLITE_CATVIEW_INDEX) ){
    rc = doltliteLoadCatalog(db, pCatHash, &p->aCat, &p->nCat, 0);
    if( rc!=SQLITE_OK ) goto fail;
  }
  if( flags & (DOLTLITE_CATVIEW_SCHEMA | DOLTLITE_CATVIEW_VTAB) ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    if( cs && pCache && !prollyHashIsEmpty(pCatHash) ){
      rc = loadSchemaFromCatalog(db, cs, pCache, pCatHash,
                                 &p->aSchema, &p->nSchema);
      if( rc!=SQLITE_OK ) goto fail;
    }
  }
  if( flags & DOLTLITE_CATVIEW_VTAB ){
    rc = doltliteSchemaVtabView(p->aSchema, p->nSchema, &p->aVtab, &p->nVtab);
    if( rc!=SQLITE_OK ) goto fail;
  }
  if( flags & DOLTLITE_CATVIEW_INDEX ){
    rc = addNameIndexInit(&p->idx, p->aCat, p->nCat);
    if( rc!=SQLITE_OK ) goto fail;
  }
  return SQLITE_OK;

fail:
  doltliteCatalogViewClear(p);
  return rc;
}

int doltliteCatalogViewLoadPair(
  sqlite3 *db,
  const ProllyHash *pFromCat,
  const ProllyHash *pToCat,
  int flags,
  DoltliteCatalogView *pFrom,
  DoltliteCatalogView *pTo
){
  int rc;
  memset(pFrom, 0, sizeof(*pFrom));
  memset(pTo, 0, sizeof(*pTo));
  rc = doltliteCatalogViewLoad(db, pFromCat, flags, pFrom);
  if( rc==SQLITE_OK ){
    rc = doltliteCatalogViewLoad(db, pToCat, flags, pTo);
  }
  if( rc!=SQLITE_OK ){
    doltliteCatalogViewClear(pFrom);
    doltliteCatalogViewClear(pTo);
  }
  return rc;
}

int doltliteVtabLoadTableRootOrEmpty(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTableName,
  int loadFlags,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash,
  int *pFound
){
  int rc;
  if( pFound ) *pFound = 0;
  if( loadFlags & DOLTLITE_LOAD_ROOT_WORKING ){
    rc = doltliteGetWorkingTableState(db, zTableName, pRoot, pFlags, pSchemaHash);
  }else if( !pCatHash || prollyHashIsEmpty(pCatHash) ){
    memset(pRoot, 0, sizeof(*pRoot));
    if( pFlags ) *pFlags = 0;
    if( pSchemaHash ) memset(pSchemaHash, 0, sizeof(*pSchemaHash));
    return SQLITE_OK;
  }else if( loadFlags & DOLTLITE_LOAD_ROOT_EXACT ){
    rc = doltliteLoadTableRootByNameExact(db, pCatHash, zTableName,
                                          pRoot, pFlags, pSchemaHash);
  }else{
    rc = doltliteLoadTableRootByName(db, pCatHash, zTableName,
                                     pRoot, pFlags, pSchemaHash);
  }
  if( rc==SQLITE_OK ){
    if( pFound ) *pFound = 1;
    return SQLITE_OK;
  }
  if( rc==SQLITE_NOTFOUND ){
    return doltliteVtabMapChunkSourceError(pVtab, db, rc, SQLITE_OK);
  }
  return rc;
}

int doltliteCatalogMasterRoots(
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const ProllyHash **ppOld, u8 *pOldFlags,
  const ProllyHash **ppNew, u8 *pNewFlags
){
  static const ProllyHash empty;
  struct TableEntry *pOld = doltliteFindTableByNumber(aFrom, nFrom, 1);
  struct TableEntry *pNew = doltliteFindTableByNumber(aTo, nTo, 1);
  if( ppOld ) *ppOld = pOld ? &pOld->root : &empty;
  if( ppNew ) *ppNew = pNew ? &pNew->root : &empty;
  if( pOldFlags ) *pOldFlags = pOld ? pOld->flags : (pNew ? pNew->flags : 0);
  if( pNewFlags ) *pNewFlags = pNew ? pNew->flags : (pOld ? pOld->flags : 0);
  return (pOld || pNew) ? 1 : 0;
}

int doltliteCountRootRows(sqlite3 *db, const ProllyHash *pRoot, i64 *pnRow){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  u64 n = 0;
  int rc;
  if( pnRow ) *pnRow = 0;
  if( !cs || !pCache ) return SQLITE_ERROR;
  if( !pRoot || prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  rc = prollySubtreeCount(cs, pCache, pRoot, &n);
  if( rc==SQLITE_OK && pnRow ) *pnRow = (i64)n;
  return rc;
}

#endif
