#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"
#include "vdbeInt.h"

/* Index key encoding for merge and DML row-delta. VIRTUAL generated
** columns are not record fields; table column numbers after them are not
** record field numbers. This module maps storage columns and evaluates
** VIRTUAL expressions so a rebuild matches incremental maintenance. */

/* KeyInfo without Parse. Matches sqlite3KeyInfoOfIndex so VC paths
** encode the same sort keys as VDBE. */
KeyInfo *doltliteKeyInfoOfIndex(sqlite3 *db, Index *pIdx){
  int i;
  int nCol;
  int nKey;
  KeyInfo *pKey;

  if( !db || !pIdx ) return 0;
  nCol = pIdx->nColumn;
  nKey = pIdx->nKeyCol;
  if( pIdx->uniqNotNull ){
    pKey = sqlite3KeyInfoAlloc(db, nKey, nCol - nKey);
  }else{
    pKey = sqlite3KeyInfoAlloc(db, nCol, 0);
  }
  if( !pKey ) return 0;
  for(i=0; i<nCol; i++){
    const char *zColl = pIdx->azColl ? pIdx->azColl[i] : 0;
    if( !zColl || zColl==sqlite3StrBINARY
     || sqlite3StrICmp(zColl, "BINARY")==0 ){
      pKey->aColl[i] = 0;
    }else{
      pKey->aColl[i] = sqlite3FindCollSeq(db, ENC(db), zColl, 0);
    }
    pKey->aSortFlags[i] = pIdx->aSortOrder ? pIdx->aSortOrder[i] : 0;
  }
  return pKey;
}

static int indexKeyInfoNeedsPayload(
  const KeyInfo *pKeyInfo,
  const u8 *pIdxRec,
  int nIdxRec
){
  int i;
  if( pKeyInfo ){
    if( pKeyInfo->nKeyField < pKeyInfo->nAllField ) return 1;
    for(i=0; i<pKeyInfo->nAllField; i++){
      const CollSeq *pColl = pKeyInfo->aColl[i];
      if( pColl && pColl->zName
       && (sqlite3StrICmp(pColl->zName, "NOCASE")==0
        || sqlite3StrICmp(pColl->zName, "RTRIM")==0) ){
        return 1;
      }
    }
  }
  return sortKeyRecordNeedsPayload(pIdxRec, nIdxRec, 0);
}

static int indexColumnIsExpr(const i16 *aiColumn, int nIdxCol){
  int i;
  for(i=0; i<nIdxCol; i++){
    if( aiColumn[i]==XN_EXPR ) return 1;
  }
  return 0;
}

static int indexNeedsExprBuild(Index *pIdx, const i16 *aiColumn, int nIdxCol){
  Table *pTab = pIdx ? pIdx->pTable : 0;
  if( indexColumnIsExpr(aiColumn, nIdxCol) ) return 1;
  /* VIRTUAL columns are not record fields, so table column numbers after
  ** them are not record field numbers. Evaluate those keys through the
  ** expression path, which maps storage columns and computes VIRTUAL. */
  if( pTab && (pTab->tabFlags & TF_HasVirtual) ) return 1;
  return 0;
}

int doltliteColumnIsVirtual(const Table *pTab, int iCol){
#ifndef SQLITE_OMIT_GENERATED_COLUMNS
  return (pTab->aCol[iCol].colFlags & COLFLAG_VIRTUAL)!=0;
#else
  (void)pTab;
  (void)iCol;
  return 0;
#endif
}

#ifndef SQLITE_OMIT_GENERATED_COLUMNS
static int indexExprMarkNeededVirtual(Walker *pWalker, Expr *pExpr){
  if( pExpr->op==TK_COLUMN && pExpr->iColumn>=0 ){
    Table *pTab = pWalker->u.pTab;
    if( pExpr->iColumn<pTab->nCol ){
      Column *pCol = &pTab->aCol[pExpr->iColumn];
      if( (pCol->colFlags & (COLFLAG_VIRTUAL|COLFLAG_NOTAVAIL))==COLFLAG_VIRTUAL ){
        pCol->colFlags |= COLFLAG_NOTAVAIL;
        pWalker->eCode = 1;
      }
    }
  }
  return WRC_Continue;
}

static int indexExprColFlagUnion(Walker *pWalker, Expr *pExpr){
  if( pExpr->op==TK_COLUMN && pExpr->iColumn>=0 ){
    Table *pTab = pWalker->u.pTab;
    if( pExpr->iColumn<pTab->nCol ){
      pWalker->eCode |= pTab->aCol[pExpr->iColumn].colFlags;
    }
  }
  return WRC_Continue;
}
#endif

int doltlitePrepareIndexExpr(
  sqlite3 *db,
  Table *pTab,
  Expr *pExpr,
  int iGenerated,
  sqlite3_stmt **ppStmt
){
  Parse sParse;
  Vdbe *v;
  int regOut = pTab->nCol+2;
  int i, iParam = 1, rc;
  u32 savedStrict;

  *ppStmt = 0;
  sqlite3ParseObjectInit(&sParse, db);
  v = sqlite3GetVdbe(&sParse);
  if( !v ){
    sqlite3ParseObjectReset(&sParse);
    return SQLITE_NOMEM;
  }
  sParse.nVar = pTab->nNVCol+1;
  sParse.nMem = regOut;
  sqlite3VdbeAddOp2(v, OP_Variable, sParse.nVar, 1);
  for(i=0; i<pTab->nCol; i++){
    if( !doltliteColumnIsVirtual(pTab, i) ){
      sqlite3VdbeAddOp2(v, OP_Variable, iParam++,
          2+sqlite3TableColumnToStorage(pTab, i));
    }
  }
  savedStrict = pTab->tabFlags & TF_Strict;
  if( savedStrict ) pTab->tabFlags &= ~TF_Strict;
  sParse.iSelfTab = -2;
#ifndef SQLITE_OMIT_GENERATED_COLUMNS
  if( pTab->tabFlags & TF_HasVirtual ){
    Walker w;
    Column *pRedo;
    int eProgress;
    Expr *pRoot = iGenerated>=0
        ? sqlite3ColumnExpr(pTab, &pTab->aCol[iGenerated]) : pExpr;
    memset(&w, 0, sizeof(w));
    w.u.pTab = pTab;
    w.xExprCallback = indexExprMarkNeededVirtual;
    if( iGenerated>=0 && doltliteColumnIsVirtual(pTab, iGenerated) ){
      pTab->aCol[iGenerated].colFlags |= COLFLAG_NOTAVAIL;
    }
    if( pRoot ) sqlite3WalkExpr(&w, pRoot);
    do{
      w.eCode = 0;
      for(i=0; i<pTab->nCol; i++){
        if( pTab->aCol[i].colFlags & COLFLAG_NOTAVAIL ){
          Expr *pColExpr = sqlite3ColumnExpr(pTab, &pTab->aCol[i]);
          if( pColExpr ) sqlite3WalkExpr(&w, pColExpr);
        }
      }
    }while( w.eCode );

    w.xExprCallback = indexExprColFlagUnion;
    do{
      eProgress = 0;
      pRedo = 0;
      for(i=0; i<pTab->nCol; i++){
        Column *pCol = pTab->aCol + i;
        if( (pCol->colFlags & COLFLAG_NOTAVAIL)!=0 ){
          int x;
          pCol->colFlags |= COLFLAG_BUSY;
          w.eCode = 0;
          sqlite3WalkExpr(&w, sqlite3ColumnExpr(pTab, pCol));
          pCol->colFlags &= ~COLFLAG_BUSY;
          if( w.eCode & COLFLAG_NOTAVAIL ){
            pRedo = pCol;
            continue;
          }
          eProgress = 1;
          x = 2 + sqlite3TableColumnToStorage(pTab, i);
          sqlite3ExprCodeGeneratedColumn(&sParse, pTab, pCol, x);
          pCol->colFlags &= ~COLFLAG_NOTAVAIL;
        }
      }
    }while( pRedo && eProgress );
    if( pRedo ){
      sqlite3ErrorMsg(&sParse, "generated column loop on \"%s\"", pRedo->zCnName);
    }
  }
  if( iGenerated>=0 ){
    if( doltliteColumnIsVirtual(pTab, iGenerated) ){
      sqlite3VdbeAddOp2(v, OP_SCopy,
          2 + sqlite3TableColumnToStorage(pTab, iGenerated), regOut);
    }else{
      sqlite3ExprCodeGeneratedColumn(&sParse, pTab,
          &pTab->aCol[iGenerated], regOut);
    }
  }else
#else
  UNUSED_PARAMETER(iGenerated);
#endif
  {
    sqlite3ExprCode(&sParse, pExpr, regOut);
  }
  for(i=0; i<pTab->nCol; i++){
    if( doltliteColumnIsVirtual(pTab, i) ){
      pTab->aCol[i].colFlags &= ~COLFLAG_NOTAVAIL;
    }
  }
  sParse.iSelfTab = 0;
  if( savedStrict ) pTab->tabFlags |= savedStrict;
  sqlite3VdbeAddOp2(v, OP_ResultRow, regOut, 1);
  sqlite3VdbeSetNumCols(v, 1);
  sqlite3FinishCoding(&sParse);
  rc = db->mallocFailed ? SQLITE_NOMEM : sParse.rc;
  sqlite3DbFree(db, sParse.zErrMsg);
  sqlite3ParseObjectReset(&sParse);
  if( rc!=SQLITE_DONE ){
    sqlite3VdbeFinalize(v);
    return rc;
  }
  *ppStmt = (sqlite3_stmt*)v;
  return SQLITE_OK;
}

static int indexRecordField(Table *pTab, int iCol){
  if( !pTab ) return iCol;
  if( HasRowid(pTab) ) return sqlite3TableColumnToStorage(pTab, iCol);
  return sqlite3TableColumnToIndex(sqlite3PrimaryKeyIndex(pTab), iCol);
}

int doltliteColumnDefaultSerialValue(
  sqlite3 *db,
  Table *pTab,
  int iCol,
  DoltliteSerialValue *pOut,
  u8 **ppKeep
){
  Column *pCol;
  Expr *pDflt;
  sqlite3_value *pVal = 0;
  int eType, rc;

  memset(pOut, 0, sizeof(*pOut));
  pOut->eType = SQLITE_NULL;
  if( ppKeep ) *ppKeep = 0;
  if( !db || !pTab || iCol<0 || iCol>=pTab->nCol ) return SQLITE_OK;
  pCol = &pTab->aCol[iCol];
  if( !pCol->iDflt || (pCol->colFlags & COLFLAG_GENERATED)!=0 ){
    return SQLITE_OK;
  }
  pDflt = sqlite3ColumnExpr(pTab, pCol);
  if( !pDflt ) return SQLITE_OK;
  rc = sqlite3ValueFromExpr(db, pDflt, SQLITE_UTF8, pCol->affinity, &pVal);
  if( rc!=SQLITE_OK ){
    sqlite3ValueFree(pVal);
    return rc;
  }
  if( !pVal ) return SQLITE_OK;
  eType = sqlite3_value_type(pVal);
  if( eType==SQLITE_INTEGER ){
#ifndef SQLITE_OMIT_FLOATING_POINT
    if( pCol->affinity==SQLITE_AFF_REAL ){
      pOut->eType = SQLITE_FLOAT;
      pOut->r = sqlite3_value_double(pVal);
    }else
#endif
    {
      pOut->eType = SQLITE_INTEGER;
      pOut->i = sqlite3_value_int64(pVal);
    }
  }else if( eType==SQLITE_FLOAT ){
    pOut->eType = SQLITE_FLOAT;
    pOut->r = sqlite3_value_double(pVal);
  }else if( eType==SQLITE_TEXT || eType==SQLITE_BLOB ){
    const void *pSrc = 0;
    int n = 0;
    u8 *pCopy;
    rc = doltliteValueTextOrBlob(pVal, eType, &pSrc, &n);
    if( rc!=SQLITE_OK ){
      sqlite3ValueFree(pVal);
      return rc;
    }
    pCopy = sqlite3_malloc(n ? n : 1);
    if( !pCopy ){
      sqlite3ValueFree(pVal);
      return SQLITE_NOMEM;
    }
    if( n>0 && pSrc ) memcpy(pCopy, pSrc, n);
    if( ppKeep ) *ppKeep = pCopy;
    pOut->eType = eType;
    pOut->p = pCopy;
    pOut->n = n;
  }else{
    pOut->eType = SQLITE_NULL;
  }
  sqlite3ValueFree(pVal);
  return SQLITE_OK;
}

static int doltliteBindColumnDefault(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  int iParam,
  Table *pTab,
  int iCol
){
  Column *pCol;
  Expr *pDflt;
  sqlite3_value *pVal = 0;
  int rc;

  if( !db || !pTab || iCol<0 || iCol>=pTab->nCol ){
    return sqlite3_bind_null(pStmt, iParam);
  }
  pCol = &pTab->aCol[iCol];
  if( !pCol->iDflt || (pCol->colFlags & COLFLAG_GENERATED)!=0 ){
    return sqlite3_bind_null(pStmt, iParam);
  }
  pDflt = sqlite3ColumnExpr(pTab, pCol);
  if( !pDflt ){
    return sqlite3_bind_null(pStmt, iParam);
  }
  rc = sqlite3ValueFromExpr(db, pDflt, SQLITE_UTF8, pCol->affinity, &pVal);
  if( rc!=SQLITE_OK ){
    sqlite3ValueFree(pVal);
    return rc;
  }
  if( !pVal ){
    return sqlite3_bind_null(pStmt, iParam);
  }
#ifndef SQLITE_OMIT_FLOATING_POINT
  if( pCol->affinity==SQLITE_AFF_REAL
   && sqlite3_value_type(pVal)==SQLITE_INTEGER ){
    rc = sqlite3_bind_double(pStmt, iParam, sqlite3_value_double(pVal));
  }else
#endif
  {
    rc = sqlite3_bind_value(pStmt, iParam, pVal);
  }
  sqlite3ValueFree(pVal);
  return rc;
}

/* DoltliteColInfo omits VIRTUAL columns, so aColToRec[i] is not declared
** column i. Match the stored column by name. */
static int partialNamedField(const DoltliteColInfo *pCols, const char *zName){
  int j;
  if( !pCols || !pCols->azName || !zName ) return -1;
  for(j=0; j<pCols->nCol; j++){
    if( pCols->azName[j] && sqlite3_stricmp(pCols->azName[j], zName)==0 ){
      return pCols->aColToRec ? pCols->aColToRec[j] : j;
    }
  }
  return -1;
}

static int partialStoredSlot(
  const Table *pTab,
  const DoltliteColInfo *pCols,
  int iCol
){
  int j, nBefore = 0;
  int iField = partialNamedField(pCols, pTab->aCol[iCol].zCnName);
  if( iField>=0 ) return iField;
  if( pCols->bHasRowid ){
    for(j=0; j<iCol; j++){
      if( !doltliteColumnIsVirtual(pTab, j) ) nBefore++;
    }
    return nBefore;
  }
  for(j=0; j<iCol; j++){
    if( doltliteColumnIsVirtual(pTab, j) ) continue;
    if( pTab->aCol[j].colFlags & COLFLAG_PRIMKEY ) continue;
    nBefore++;
  }
  return pCols->nPk + nBefore;
}

int doltliteBindRecordToExprStmt(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  Table *pTab,
  const u8 *pRec, int nRec,
  const DoltliteRecordInfo *pInfo,
  const DoltliteColInfo *pCols,
  int iPKey,
  int bBindRowid,
  i64 intKey
){
  DoltliteRecordInfo localInfo = {0};
  const DoltliteRecordInfo *pUse = pInfo;
  int i, iParam, rc = SQLITE_OK;

  if( !pUse ){
    doltliteParseRecord(pRec, nRec, &localInfo);
    pUse = &localInfo;
  }
  for(i=0, iParam=1; i<pTab->nCol && rc==SQLITE_OK; i++){
    int iField;
    DoltliteSerialValue v;
    if( doltliteColumnIsVirtual(pTab, i) ) continue;
    if( iPKey>=0 && i==iPKey ){
      rc = sqlite3_bind_int64(pStmt, iParam++, intKey);
      continue;
    }
    iField = pCols ? partialStoredSlot(pTab, pCols, i)
                   : indexRecordField(pTab, i);
    if( iField>=0 && iField<pUse->nField ){
      rc = doltliteSerialValueFromField(pRec, nRec, pUse, iField, &v);
      if( rc!=SQLITE_OK ) break;
      if( v.eType==SQLITE_NULL ){
        rc = sqlite3_bind_null(pStmt, iParam);
      }else if( v.eType==SQLITE_INTEGER ){
        rc = sqlite3_bind_int64(pStmt, iParam, v.i);
      }else if( v.eType==SQLITE_FLOAT ){
        rc = sqlite3_bind_double(pStmt, iParam, v.r);
      }else if( v.eType==SQLITE_TEXT ){
        rc = sqlite3_bind_text(pStmt, iParam, (const char*)v.p, v.n,
                               SQLITE_TRANSIENT);
      }else{
        rc = sqlite3_bind_blob(pStmt, iParam, v.p, v.n, SQLITE_TRANSIENT);
      }
    }else{
      rc = doltliteBindColumnDefault(db, pStmt, iParam, pTab, i);
    }
    iParam++;
  }
  if( rc==SQLITE_OK && bBindRowid ){
    rc = sqlite3_bind_int64(pStmt, pTab->nNVCol+1, intKey);
  }
  if( !pInfo ) doltliteRecordInfoClear(&localInfo);
  return rc;
}

int doltliteStepExprToSerialValue(
  sqlite3_stmt *pStmt,
  int bFinalize,
  DoltliteSerialValue *pOut,
  u8 **ppKeep
){
  sqlite3_value *pVal;
  int eType, n, rc;

  *ppKeep = 0;
  memset(pOut, 0, sizeof(*pOut));
  rc = sqlite3_step(pStmt);
  if( rc!=SQLITE_ROW ){
    if( bFinalize ) sqlite3_finalize(pStmt);
    else sqlite3_reset(pStmt);
    return rc==SQLITE_DONE ? SQLITE_ERROR : rc;
  }
  pVal = sqlite3_column_value(pStmt, 0);
  eType = sqlite3_value_type(pVal);
  if( eType==SQLITE_INTEGER ){
    pOut->eType = SQLITE_INTEGER;
    pOut->i = sqlite3_value_int64(pVal);
  }else if( eType==SQLITE_FLOAT ){
    pOut->eType = SQLITE_FLOAT;
    pOut->r = sqlite3_value_double(pVal);
  }else if( eType==SQLITE_TEXT || eType==SQLITE_BLOB ){
    const void *pSrc = 0;
    rc = doltliteValueTextOrBlob(pVal, eType, &pSrc, &n);
    if( rc!=SQLITE_OK ){
      if( bFinalize ) sqlite3_finalize(pStmt);
      else sqlite3_reset(pStmt);
      return rc;
    }
    *ppKeep = sqlite3_malloc(n ? n : 1);
    if( !*ppKeep ){
      if( bFinalize ) sqlite3_finalize(pStmt);
      else sqlite3_reset(pStmt);
      return SQLITE_NOMEM;
    }
    if( n>0 ){
      memcpy(*ppKeep, pSrc, (size_t)n);
    }
    pOut->eType = eType;
    pOut->p = *ppKeep;
    pOut->n = n;
  }else{
    pOut->eType = SQLITE_NULL;
  }
  if( bFinalize ) sqlite3_finalize(pStmt);
  else sqlite3_reset(pStmt);
  return SQLITE_OK;
}

static int evalExprOnRecord(
  sqlite3 *db,
  Table *pTab,
  Expr *pExpr,
  int iGenerated,
  const u8 *pRec, int nRec,
  int iPKey, i64 intKey,
  DoltliteSerialValue *pOut,
  u8 **ppKeep
){
  sqlite3_stmt *pStmt = 0;
  int rc;

  *ppKeep = 0;
  memset(pOut, 0, sizeof(*pOut));
  if( !pTab || !pExpr ) return SQLITE_ERROR;
  rc = doltlitePrepareIndexExpr(db, pTab, pExpr, iGenerated, &pStmt);
  if( rc==SQLITE_OK ){
    rc = doltliteBindRecordToExprStmt(db, pStmt, pTab, pRec, nRec, 0, 0,
                                      iPKey, 1, intKey);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_finalize(pStmt);
    return rc;
  }
  return doltliteStepExprToSerialValue(pStmt, 1, pOut, ppKeep);
}

static int evalIndexExprColumn(
  sqlite3 *db,
  Index *pIdx,
  const u8 *pRec, int nRec,
  int iPKey, i64 intKey,
  int iIdxCol,
  DoltliteSerialValue *pOut,
  u8 **ppKeep
){
  if( !pIdx || !pIdx->pTable || !pIdx->aColExpr
   || iIdxCol<0 || iIdxCol>=pIdx->aColExpr->nExpr ){
    return SQLITE_ERROR;
  }
  return evalExprOnRecord(db, pIdx->pTable, pIdx->aColExpr->a[iIdxCol].pExpr, -1,
                          pRec, nRec, iPKey, intKey, pOut, ppKeep);
}

#ifndef SQLITE_OMIT_GENERATED_COLUMNS
static int evalGeneratedColumn(
  sqlite3 *db,
  Table *pTab,
  const u8 *pRec, int nRec,
  int iPKey, i64 intKey,
  int iCol,
  DoltliteSerialValue *pOut,
  u8 **ppKeep
){
  Expr *pExpr;
  if( !pTab || iCol<0 || iCol>=pTab->nCol ) return SQLITE_ERROR;
  pExpr = sqlite3ColumnExpr(pTab, &pTab->aCol[iCol]);
  if( !pExpr ) return SQLITE_ERROR;
  return evalExprOnRecord(db, pTab, pExpr, iCol, pRec, nRec, iPKey, intKey,
                          pOut, ppKeep);
}
#endif

static int doltliteBuildIndexEntryWithExpr(
  sqlite3 *db,
  Index *pIdx,
  const u8 *pRec, int nRec,
  const i16 *aiColumn, int nIdxCol,
  KeyInfo *pKeyInfo,
  int iPKey, i64 intKey,
  u8 **ppSortKey, int *pnSortKey,
  u8 **ppIdxRec, int *pnIdxRec,
  int *pStorePayload
){
  DoltliteRecordInfo info = {0};
  DoltliteSerialValue *aMem = 0;
  u8 **apKeep = 0;
  u8 *pIdxRec = 0;
  int nIdxRec = 0;
  int nOut = 0;
  int nAlloc;
  int hasRowid;
  int storePayload = 0;
  int i, rc;

  /* A parsed record with no fields is every column NULL. */
  rc = doltliteParseRecordStrict(pRec, nRec, &info);
  if( rc!=SQLITE_OK ){
    doltliteRecordInfoClear(&info);
    return rc;
  }
  hasRowid = pIdx && pIdx->pTable && HasRowid(pIdx->pTable);

  nAlloc = nIdxCol + 1;
  if( pIdx && pIdx->nColumn+1>nAlloc ) nAlloc = pIdx->nColumn + 1;
  aMem = sqlite3_malloc(nAlloc * (int)sizeof(DoltliteSerialValue));
  apKeep = sqlite3_malloc(nAlloc * (int)sizeof(u8*));
  if( !aMem || !apKeep ){
    sqlite3_free(aMem); sqlite3_free(apKeep);
    doltliteRecordInfoClear(&info); return SQLITE_NOMEM;
  }
  memset(aMem, 0, nAlloc * (int)sizeof(DoltliteSerialValue));
  memset(apKeep, 0, nAlloc * (int)sizeof(u8*));

  for(i=0; i<nIdxCol; i++){
    int col = aiColumn[i];
    Table *pTab = pIdx ? pIdx->pTable : 0;
    if( col==XN_EXPR ){
      rc = evalIndexExprColumn(db, pIdx, pRec, nRec, iPKey, intKey,
                               i, &aMem[nOut], &apKeep[nOut]);
      if( rc!=SQLITE_OK ) goto expr_fail;
      nOut++;
    }else if( col==XN_ROWID || col==iPKey ){
      aMem[nOut].eType = SQLITE_INTEGER;
      aMem[nOut].i = intKey;
      nOut++;
#ifndef SQLITE_OMIT_GENERATED_COLUMNS
    }else if( pTab && col>=0 && col<pTab->nCol
           && (pTab->aCol[col].colFlags & COLFLAG_VIRTUAL) ){
      rc = evalGeneratedColumn(db, pTab, pRec, nRec, iPKey, intKey, col,
                               &aMem[nOut], &apKeep[nOut]);
      if( rc!=SQLITE_OK ) goto expr_fail;
      nOut++;
#endif
    }else if( pTab && col>=0 && col<pTab->nCol ){
      int iStore = indexRecordField(pTab, col);
      if( iPKey>=0 && col==iPKey ){
        aMem[nOut].eType = SQLITE_INTEGER;
        aMem[nOut].i = intKey;
      }else if( iStore>=0 && iStore<info.nField ){
        rc = doltliteSerialValueFromField(pRec, nRec, &info, iStore, &aMem[nOut]);
        if( rc!=SQLITE_OK ) goto expr_fail;
      }else{
        rc = doltliteColumnDefaultSerialValue(db, pTab, col, &aMem[nOut], &apKeep[nOut]);
        if( rc!=SQLITE_OK ) goto expr_fail;
      }
      nOut++;
    }else if( col>=0 && col<info.nField ){
      rc = doltliteSerialValueFromField(pRec, nRec, &info, col, &aMem[nOut]);
      if( rc!=SQLITE_OK ) goto expr_fail;
      nOut++;
    }else if( col>=0 ){
      aMem[nOut].eType = SQLITE_NULL;
      nOut++;
    }
  }
  /* SQLite appends rowid even when an IPK is already an index term. */
  if( hasRowid ){
    aMem[nOut].eType = SQLITE_INTEGER;
    aMem[nOut].i = intKey;
    nOut++;
  }
  /* Primary-key columns live in the value record. A payload that omits
  ** them makes a covering read return NULL for the key. */
  if( !hasRowid && pIdx && pIdx->aiColumn ){
    for(i=nIdxCol; i<pIdx->nColumn && nOut<nAlloc; i++){
      int col = pIdx->aiColumn[i];
      Table *pTab = pIdx->pTable;
      if( col<0 || !pTab || col>=pTab->nCol ) continue;
      {
        int iStore = indexRecordField(pTab, col);
        if( iStore>=0 && iStore<info.nField ){
          rc = doltliteSerialValueFromField(
              pRec, nRec, &info, iStore, &aMem[nOut]);
          if( rc!=SQLITE_OK ) goto expr_fail;
        }else{
          rc = doltliteColumnDefaultSerialValue(db, pTab, col, &aMem[nOut], &apKeep[nOut]);
          if( rc!=SQLITE_OK ) goto expr_fail;
        }
      }
      nOut++;
    }
  }

  pIdxRec = doltliteBuildRecord(aMem, nOut, &nIdxRec);
  if( !pIdxRec ){
    rc = SQLITE_NOMEM;
    goto expr_fail;
  }
  for(i=0; i<nOut; i++) sqlite3_free(apKeep[i]);
  sqlite3_free(apKeep);
  sqlite3_free(aMem);
  apKeep = 0;
  aMem = 0;

  storePayload = indexKeyInfoNeedsPayload(pKeyInfo, pIdxRec, nIdxRec);
  rc = sortKeyFromRecordPrefixColl(
      pIdxRec, nIdxRec, 0, pKeyInfo, ppSortKey, pnSortKey);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pIdxRec);
    doltliteRecordInfoClear(&info);
    return rc;
  }
  if( pStorePayload ) *pStorePayload = storePayload;
  if( storePayload && ppIdxRec ){
    *ppIdxRec = pIdxRec;
    if( pnIdxRec ) *pnIdxRec = nIdxRec;
  }else{
    sqlite3_free(pIdxRec);
  }
  doltliteRecordInfoClear(&info);
  return SQLITE_OK;

expr_fail:
  if( apKeep ){
    for(i=0; i<nAlloc; i++) sqlite3_free(apKeep[i]);
  }
  sqlite3_free(apKeep);
  sqlite3_free(aMem);
  sqlite3_free(pIdxRec);
  doltliteRecordInfoClear(&info);
  return rc;
}

static int doltliteBuildIndexEntry(
  sqlite3 *db,
  Index *pIdx,
  const u8 *pRec, int nRec,
  const i16 *aiColumn, int nIdxCol,
  KeyInfo *pKeyInfo,
  int iPKey, i64 intKey,
  u8 **ppSortKey, int *pnSortKey,
  u8 **ppIdxRec, int *pnIdxRec,
  int *pStorePayload
){
  DoltliteRecordInfo info = {0};
  u8 *pIdxRec = 0;
  int nIdxRec = 0;
  u32 ipkType = 0;
  u32 ipkLen = 0;
  int useIpk = 0;
  int storePayload = 0;
  int nOutField = 0;
  int rc;

  if( ppSortKey ) *ppSortKey = 0;
  if( pnSortKey ) *pnSortKey = 0;
  if( ppIdxRec ) *ppIdxRec = 0;
  if( pnIdxRec ) *pnIdxRec = 0;
  if( pStorePayload ) *pStorePayload = 0;

  if( indexNeedsExprBuild(pIdx, aiColumn, nIdxCol)
   || (iPKey<0 && pIdx && pIdx->pTable && HasRowid(pIdx->pTable)) ){
    return doltliteBuildIndexEntryWithExpr(
        db, pIdx, pRec, nRec, aiColumn, nIdxCol, pKeyInfo, iPKey, intKey,
        ppSortKey, pnSortKey, ppIdxRec, pnIdxRec, pStorePayload);
  }

  /* A record may stop short of the table's last columns; the missing
  ** trailing fields are NULL, and the index key must still carry them.
  ** A parsed record with no fields is every column NULL. */
  rc = doltliteParseRecordStrict(pRec, nRec, &info);
  if( rc!=SQLITE_OK ){
    doltliteRecordInfoClear(&info);
    return rc;
  }
  if( iPKey>=0 ){
    int st = iPKey<info.nField ? info.aType[iPKey] : 0;
    if( st==0 || st==8 || st==9 ){
      useIpk = 1;
      dlIpkSerialType(intKey, &ipkType, &ipkLen);
    }
  }

  {
    int i, nHdrLen;
    u64 hdrBody = 0, hdrSize, bodyLen = 0, totalSize;
    u8 *p;

    int nOrderAlloc;
    int *aFieldOrder;
    nOrderAlloc = nIdxCol + 1;
    if( pIdx && pIdx->nColumn+1>nOrderAlloc ) nOrderAlloc = pIdx->nColumn + 1;
    aFieldOrder = sqlite3_malloc64((sqlite3_uint64)nOrderAlloc * sizeof(int));
    if( !aFieldOrder ){ doltliteRecordInfoClear(&info); return SQLITE_NOMEM; }

    {
      int out = 0;
      Table *pTab = pIdx ? pIdx->pTable : 0;
      for(i=0; i<nIdxCol; i++){
        int col = aiColumn[i];
        if( col>=0 ){
          int iField = indexRecordField(pTab, col);
          if( iField>=info.nField && col!=iPKey && pTab && col<pTab->nCol
           && pTab->aCol[col].iDflt ){
            sqlite3_free(aFieldOrder);
            doltliteRecordInfoClear(&info);
            return doltliteBuildIndexEntryWithExpr(
                db, pIdx, pRec, nRec, aiColumn, nIdxCol, pKeyInfo,
                iPKey, intKey, ppSortKey, pnSortKey,
                ppIdxRec, pnIdxRec, pStorePayload);
          }
          aFieldOrder[out++] = iField;
        }
      }
      if( iPKey>=0 ){
        aFieldOrder[out++] = iPKey;
      }
      if( pTab && !HasRowid(pTab) ){
        for(i=nIdxCol; i<pIdx->nColumn; i++){
          int col = pIdx->aiColumn[i];
          if( col>=0 ){
            int iField = indexRecordField(pTab, col);
            if( iField>=info.nField && col<pTab->nCol
             && pTab->aCol[col].iDflt ){
              sqlite3_free(aFieldOrder);
              doltliteRecordInfoClear(&info);
              return doltliteBuildIndexEntryWithExpr(
                  db, pIdx, pRec, nRec, aiColumn, nIdxCol, pKeyInfo,
                  iPKey, intKey, ppSortKey, pnSortKey,
                  ppIdxRec, pnIdxRec, pStorePayload);
            }
            aFieldOrder[out++] = iField;
          }
        }
      }
      nOutField = out;
    }

    for(i=0; i<nOutField; i++){
      int col = aFieldOrder[i];
      u64 st = (useIpk && col==iPKey) ? (u64)ipkType
             : (col>=0 && col<info.nField ? (u64)(u32)info.aType[col] : 0);
      int flen = st>0 ? dlSerialTypeLen(st) : 0;
      if( flen<0 ){
        sqlite3_free(aFieldOrder);
        doltliteRecordInfoClear(&info);
        return SQLITE_CORRUPT;
      }
      hdrBody += (u64)sqlite3VarintLen(st);
      bodyLen += (u64)flen;
    }

    nHdrLen = sqlite3VarintLen(hdrBody + 1);
    while( sqlite3VarintLen(hdrBody + (u64)nHdrLen) != nHdrLen ){
      nHdrLen = sqlite3VarintLen(hdrBody + (u64)nHdrLen);
    }
    hdrSize = hdrBody + (u64)nHdrLen;

    totalSize = hdrSize + bodyLen;
    if( totalSize < hdrSize || totalSize > 0x7fffffff ){
      sqlite3_free(aFieldOrder);
      doltliteRecordInfoClear(&info);
      return SQLITE_TOOBIG;
    }
    pIdxRec = sqlite3_malloc64(totalSize);
    if( !pIdxRec ){
      sqlite3_free(aFieldOrder);
      doltliteRecordInfoClear(&info);
      return SQLITE_NOMEM;
    }

    p = pIdxRec;
    p += sqlite3PutVarint(p, hdrSize);
    for(i=0; i<nOutField; i++){
      int col = aFieldOrder[i];
      u64 st = (useIpk && col==iPKey) ? (u64)ipkType
             : (col>=0 && col<info.nField ? (u64)(u32)info.aType[col] : 0);
      p += sqlite3PutVarint(p, st);
    }

    for(i=0; i<nOutField; i++){
      int col = aFieldOrder[i];
      u64 st;
      int flen;
      if( useIpk && col==iPKey ){
        flen = (int)ipkLen;
        if( flen>0 ){
          dlIpkWriteBE(p, intKey, flen);
          p += flen;
        }
        continue;
      }
      if( col<0 || col>=info.nField ) continue;
      st = (u64)(u32)info.aType[col];
      flen = st>0 ? dlSerialTypeLen(st) : 0;
      if( flen>0 ){
        memcpy(p, pRec + info.aOffset[col], flen);
        p += flen;
      }
    }
    nIdxRec = (int)(p - pIdxRec);
    sqlite3_free(aFieldOrder);
  }
  doltliteRecordInfoClear(&info);

  storePayload = indexKeyInfoNeedsPayload(pKeyInfo, pIdxRec, nIdxRec);
  rc = sortKeyFromRecordPrefixColl(
      pIdxRec, nIdxRec, 0, pKeyInfo, ppSortKey, pnSortKey);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pIdxRec);
    return rc;
  }
  if( pStorePayload ) *pStorePayload = storePayload;
  if( storePayload && ppIdxRec ){
    *ppIdxRec = pIdxRec;
    if( pnIdxRec ) *pnIdxRec = nIdxRec;
  }else{
    sqlite3_free(pIdxRec);
  }
  return SQLITE_OK;
}

/* Apply old/new row values to one index mutmap. Shared so NOCASE/
** RTRIM/DESC match VDBE. */
/* A partial index holds only the rows its WHERE clause admits. The VDBE
** applies that test for ordinary DML; index maintenance that builds entries
** directly has to apply it too, or a merge files rows the index excludes and
** constraint checks read violations that do not exist. */
int doltlitePartialIndexLoad(
  sqlite3 *db,
  Index *pIdx,
  DoltlitePartialIndex *pOut
){
  int rc;
  memset(pOut, 0, sizeof(*pOut));
  if( !pIdx || !pIdx->pPartIdxWhere || !pIdx->pTable || !pIdx->pTable->zName ){
    return SQLITE_OK;
  }
  rc = doltlitePartialIndexWhereSql(db, pIdx, &pOut->zWhere);
  if( rc==SQLITE_OK ){
    rc = doltliteGetColumnNames(db, pIdx->pTable->zName, &pOut->cols);
    if( rc==SQLITE_OK ) pOut->colsInit = 1;
  }
  if( rc!=SQLITE_OK ) doltlitePartialIndexClear(pOut);
  return rc;
}

void doltlitePartialIndexClear(DoltlitePartialIndex *p){
  if( !p ) return;
  sqlite3_free(p->zWhere);
  if( p->colsInit ) doltliteFreeColInfo(&p->cols);
  if( p->pStmt ) sqlite3_finalize(p->pStmt);
  memset(p, 0, sizeof(*p));
}

static int indexRowInPartialIndex(
  sqlite3 *db,
  Index *pIdx,
  DoltlitePartialIndex *pPart,
  const u8 *pRec, int nRec,
  i64 intKey,
  int *pIn
){
  *pIn = 1;
  if( !pPart->zWhere ) return SQLITE_OK;
  if( !pRec || nRec<=0 ) return SQLITE_OK;
  return doltlitePartialIndexMatchesRecord(
      db, pIdx, pPart->zWhere, pRec, nRec, intKey,
      pPart->colsInit ? &pPart->cols : 0, &pPart->pStmt, pIn);
}

int doltliteIndexMutMapRowDelta(
  sqlite3 *db,
  Index *pIdx,
  ProllyMutMap *pMap,
  const i16 *aiColumn, int nIdxCol,
  KeyInfo *pKeyInfo,
  int iPKey, i64 intKey,
  const u8 *pTreeKey, int nTreeKey,
  const u8 *pOldVal, int nOldVal,
  const u8 *pNewVal, int nNewVal,
  DoltlitePartialIndex *pPart
){
  DoltlitePartialIndex partLocal;
  int partLocalInit = 0;
  int oldIn = 1, newIn = 1;
  int rc = SQLITE_OK;

  UNUSED_PARAMETER(pTreeKey);
  UNUSED_PARAMETER(nTreeKey);
  if( !pMap ) return SQLITE_MISUSE;

  if( pIdx && pIdx->pPartIdxWhere ){
    if( !pPart ){
      rc = doltlitePartialIndexLoad(db, pIdx, &partLocal);
      if( rc!=SQLITE_OK ) return rc;
      partLocalInit = 1;
      pPart = &partLocal;
    }
    if( rc==SQLITE_OK ){
      rc = indexRowInPartialIndex(db, pIdx, pPart, pOldVal, nOldVal, intKey,
                                  &oldIn);
    }
    if( rc==SQLITE_OK ){
      rc = indexRowInPartialIndex(db, pIdx, pPart, pNewVal, nNewVal, intKey,
                                  &newIn);
    }
    if( rc!=SQLITE_OK ){
      if( partLocalInit ) doltlitePartialIndexClear(&partLocal);
      return rc;
    }
    if( !oldIn ){ pOldVal = 0; nOldVal = 0; }
    if( !newIn ){ pNewVal = 0; nNewVal = 0; }
  }

  if( pOldVal && nOldVal>0 ){
    u8 *pSK = 0;
    int nSK = 0;
    rc = doltliteBuildIndexEntry(
        db, pIdx, pOldVal, nOldVal, aiColumn, nIdxCol, pKeyInfo, iPKey, intKey,
        &pSK, &nSK, 0, 0, 0);
    if( rc==SQLITE_OK ){
      rc = prollyMutMapDelete(pMap, pSK, nSK, 0);
    }
    sqlite3_free(pSK);
    if( rc!=SQLITE_OK ){
      if( partLocalInit ) doltlitePartialIndexClear(&partLocal);
      return rc;
    }
  }

  if( pNewVal && nNewVal>0 ){
    u8 *pSK = 0;
    u8 *pRec = 0;
    int nSK = 0, nRec = 0, store = 0;
    rc = doltliteBuildIndexEntry(
        db, pIdx, pNewVal, nNewVal, aiColumn, nIdxCol, pKeyInfo, iPKey, intKey,
        &pSK, &nSK, &pRec, &nRec, &store);
    if( rc==SQLITE_OK ){
      if( store ){
        rc = prollyMutMapInsert(pMap, pSK, nSK, 0, pRec, nRec);
      }else{
        rc = prollyMutMapInsert(pMap, pSK, nSK, 0, 0, 0);
      }
    }
    sqlite3_free(pSK);
    sqlite3_free(pRec);
  }
  if( partLocalInit ) doltlitePartialIndexClear(&partLocal);
  return rc;
}

static int indexCheckUniqueInsert(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *cache,
  const ProllyHash *pRoot,
  u8 flags,
  Index *pIdx,
  KeyInfo *pKeyInfo,
  const ProllyMutMapEntry *pEntry
){
  ProllyCursor cur;
  UnpackedRecord *pUnpacked = 0;
  const u8 *pRecord = pEntry->pVal;
  int nRecord = pEntry->nVal;
  u8 *pDecoded = 0, *pPrefix = 0, *pRow = 0;
  int nDecoded = 0, nPrefix = 0, nRowAlloc = 0;
  int i, res, scan = 0, rc = SQLITE_OK;

  if( nRecord==0 ){
    rc = recordFromSortKeyBufferColl(pEntry->pKey, pEntry->nKey, pKeyInfo,
                                     &pDecoded, &nDecoded, &nRecord);
    if( rc!=SQLITE_OK ) goto done;
    pRecord = pDecoded;
  }
  pUnpacked = sqlite3VdbeAllocUnpackedRecord(pKeyInfo);
  if( !pUnpacked ){ rc = SQLITE_NOMEM; goto done; }
  memset(pUnpacked->aMem, 0,
         (pKeyInfo->nKeyField+1) * sizeof(Mem));
  sqlite3VdbeRecordUnpack(nRecord, pRecord, pUnpacked);
  if( pUnpacked->nField<pIdx->nKeyCol ){
    rc = SQLITE_CORRUPT;
    goto done;
  }
  pUnpacked->nField = pIdx->nKeyCol;
  for(i=0; i<pIdx->nKeyCol; i++){
    Mem *pMem = &pUnpacked->aMem[i];
    CollSeq *pColl = pKeyInfo->aColl[i];
    if( pMem->flags & MEM_Null ) goto done;
    if( pColl && sqlite3_stricmp(pColl->zName,"NOCASE")==0
     && (pMem->flags & MEM_Str) && pMem->n>0
     && memchr(pMem->z,0,(size_t)pMem->n) ){
      scan = 1;
    }
  }
  rc = sortKeyFromRecordPrefixColl(pRecord, nRecord, pIdx->nKeyCol,
                                   pKeyInfo, &pPrefix, &nPrefix);
  if( rc!=SQLITE_OK ) goto done;
  prollyCursorInit(&cur, cs, cache, pRoot, flags);
  /* NOCASE equality ignores bytes after NUL that remain in the sort key. */
  if( scan ) rc = prollyCursorFirst(&cur, &res);
  else{
    rc = prollyCursorSeekBlob(&cur, pPrefix, nPrefix, &res);
    if( rc==SQLITE_OK && res<0 ) rc = prollyCursorNext(&cur);
  }
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pKey, *pVal;
    int nKey, nVal, cmp;
    prollyCursorKey(&cur, &pKey, &nKey);
    if( !scan && (nKey<nPrefix || memcmp(pKey,pPrefix,nPrefix)!=0) ) break;
    if( nKey!=pEntry->nKey || memcmp(pKey,pEntry->pKey,nKey)!=0 ){
      prollyCursorValue(&cur, &pVal, &nVal);
      if( nVal==0 ){
        rc = recordFromSortKeyBufferColl(pKey, nKey, pKeyInfo,
                                         &pRow, &nRowAlloc, &nVal);
        if( rc!=SQLITE_OK ) break;
        pVal = pRow;
      }
      pUnpacked->errCode = 0;
      cmp = sqlite3VdbeRecordCompare(nVal, pVal, pUnpacked);
      rc = pUnpacked->errCode;
      if( rc==SQLITE_OK && cmp==0 ) rc = SQLITE_CONSTRAINT_UNIQUE;
      if( rc!=SQLITE_OK ) break;
    }
    rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
done:
  sqlite3DbFree(db, pUnpacked);
  sqlite3_free(pDecoded);
  sqlite3_free(pPrefix);
  sqlite3_free(pRow);
  return rc;
}

int doltliteIndexAccumRowDelta(
  sqlite3 *db,
  Index *pIdx,
  ProllyMutMap *pMap,
  int iPKey, i64 intKey,
  const u8 *pOldVal, int nOldVal,
  const u8 *pNewVal, int nNewVal
){
  KeyInfo *pKeyInfo;
  int rc;
  if( (!pOldVal || nOldVal<=0) && (!pNewVal || nNewVal<=0) ) return SQLITE_OK;
  pKeyInfo = doltliteKeyInfoOfIndex(db, pIdx);
  if( !pKeyInfo ) return SQLITE_NOMEM;
  rc = doltliteIndexMutMapRowDelta(
      db, pIdx, pMap, pIdx->aiColumn, pIdx->nKeyCol, pKeyInfo,
      iPKey, intKey, 0, 0,
      pOldVal, nOldVal, pNewVal, nNewVal, 0);
  sqlite3KeyInfoUnref(pKeyInfo);
  return rc;
}

int doltliteIndexFlushDelta(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *cache,
  ProllyHash *pIdxRoot,
  u8 idxFlags,
  Index *pIdx,
  ProllyMutMap *pMap,
  int checkUnique
){
  KeyInfo *pKeyInfo = 0;
  ProllyMutator mut;
  int rc;

  if( !cs || !cache || !pIdxRoot || !pIdx ) return SQLITE_MISUSE;
  if( prollyMutMapIsEmpty(pMap) ) return SQLITE_OK;
  memset(&mut, 0, sizeof(mut));
  mut.pStore = cs;
  mut.pCache = cache;
  mut.oldRoot = *pIdxRoot;
  mut.pEdits = pMap;
  mut.flags = idxFlags ? idxFlags : (u8)PROLLY_NODE_BLOBKEY;
  rc = prollyMutateFlush(&mut);
  if( rc==SQLITE_OK && checkUnique && IsUniqueIndex(pIdx) ){
    int i;
    pKeyInfo = doltliteKeyInfoOfIndex(db, pIdx);
    if( !pKeyInfo ) rc = SQLITE_NOMEM;
    for(i=0; i<pMap->nEntries && rc==SQLITE_OK; i++){
      if( pMap->aEntries[i].op==PROLLY_EDIT_INSERT ){
        rc = indexCheckUniqueInsert(db, cs, cache, &mut.newRoot,
            mut.flags, pIdx, pKeyInfo, &pMap->aEntries[i]);
      }
    }
    if( pKeyInfo ) sqlite3KeyInfoUnref(pKeyInfo);
  }
  if( rc==SQLITE_OK ) *pIdxRoot = mut.newRoot;
  return rc;
}

char *doltliteQualifyCreateObjectMain(const char *zSql, int wantTok){
  const char *p = zSql, *q;
  int tt = 0, n = doltliteMergeNextSqlToken(&p, &tt);
  if( tt!=TK_CREATE ) return sqlite3_mprintf("%s", zSql);
  p += n; n = doltliteMergeNextSqlToken(&p, &tt);
  if( wantTok==TK_INDEX && tt==TK_UNIQUE ){
    p += n; n = doltliteMergeNextSqlToken(&p, &tt);
  }
  if( tt!=wantTok ) return sqlite3_mprintf("%s", zSql);
  p += n; n = doltliteMergeNextSqlToken(&p, &tt);
  if( tt==TK_IF ){
    p += n; n = doltliteMergeNextSqlToken(&p, &tt);
    if( tt!=TK_NOT ) return sqlite3_mprintf("%s", zSql);
    p += n; n = doltliteMergeNextSqlToken(&p, &tt);
    if( tt!=TK_EXISTS ) return sqlite3_mprintf("%s", zSql);
    p += n; n = doltliteMergeNextSqlToken(&p, &tt);
  }
  if( n<=0 ) return sqlite3_mprintf("%s", zSql);
  q = p + n;
  if( doltliteMergeNextSqlToken(&q, &tt)>0 && tt==TK_DOT ){
    return sqlite3_mprintf("%s", zSql);
  }
  return sqlite3_mprintf("%.*smain.%s", (int)(p - zSql), zSql, p);
}


#endif /* DOLTLITE_PROLLY */
