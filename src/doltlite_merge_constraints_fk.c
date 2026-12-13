#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_constraints_int.h"
#include "doltlite_merge_int.h"
#include "vdbeInt.h"

/* Unnamed azTo slots are the parent PK by position. */
static int backfillParentPk(sqlite3 *db, const char *zParent,
                            char **azTo, int nCol){
  int i, needParentPk = 0;
  MergePkInfo parentPk;
  int rc;
  for(i=0; i<nCol; i++) if( !azTo[i] ) needParentPk = 1;
  if( !needParentPk ) return SQLITE_OK;
  memset(&parentPk, 0, sizeof(parentPk));
  rc = loadMergePkInfo(db, zParent, &parentPk);
  if( rc == SQLITE_OK ){
    for(i=0; i<nCol; i++){
      if( !azTo[i] && i < parentPk.nPk ){
        azTo[i] = sqlite3_mprintf("%s", parentPk.azPk[i]);
        if( !azTo[i] ){
          rc = SQLITE_NOMEM;
          break;
        }
      }else if( !azTo[i] ){
        rc = SQLITE_CORRUPT;
        break;
      }
    }
  }
  freeMergePkInfo(&parentPk);
  return rc;
}


/* Declared column, including generated ones. */
static int tableDeclIndex(const Table *pTab, const char *zName){
  int i;
  if( !pTab || !zName ) return -1;
  for(i=0; i<pTab->nCol; i++){
    const char *zCol = pTab->aCol[i].zCnName;
    if( zCol && sqlite3_stricmp(zCol, zName)==0 ) return i;
  }
  return -1;
}

static int fkDecodeClusteredKey(
  sqlite3 *db,
  Table *pTab,
  const u8 *pKey, int nKey,
  u8 **ppRec, int *pnRec
){
  Index *pPk;
  KeyInfo *pKI;
  u8 *pBuf = 0;
  int nAlloc = 0, nRec = 0;
  int i, rc;

  *ppRec = 0;
  *pnRec = 0;
  if( !pKey || nKey<=0 || !pTab || HasRowid(pTab) ) return SQLITE_OK;
  pPk = sqlite3PrimaryKeyIndex(pTab);
  if( !pPk ) return SQLITE_OK;
  pKI = sqlite3KeyInfoAlloc(db, pPk->nKeyCol, 0);
  if( !pKI ) return SQLITE_NOMEM;
  for(i=0; i<pPk->nKeyCol; i++){
    pKI->aSortFlags[i] = pPk->aSortOrder[i];
  }
  rc = recordFromSortKeyBufferColl(pKey, nKey, pKI, &pBuf, &nAlloc, &nRec);
  sqlite3KeyInfoUnref(pKI);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pBuf);
    return rc;
  }
  *ppRec = pBuf;
  *pnRec = nRec;
  return SQLITE_OK;
}

typedef struct FkParentLookup FkParentLookup;
struct FkParentLookup {
  int ready;
  int hasParent;
  int isIntPk;
  int cursorOpen;
  int nCol;
  ProllyHash parentRoot;
  u8 parentFlags;
  Table *pTab;
  int *aiDecl;      /* Index in Table.aCol, collation and affinity */
  ProllyCursor cur;
  Btree *pIndex;
  BtCursor *pIndexCur;
  KeyInfo *pKeyInfo;
  UnpackedRecord *pProbe;
};

static void fkParentLookupClear(sqlite3 *db, FkParentLookup *p){
  if( p->cursorOpen ){
    sqlite3BtreeCloseCursor(p->pIndexCur);
  }else if( p->pIndex ){
    sqlite3BtreeClose(p->pIndex);
  }
  sqlite3_free(p->pIndexCur);
  if( p->pProbe ){
    for(int i=0; i<p->nCol; i++){
      sqlite3VdbeMemRelease(&p->pProbe->aMem[i]);
    }
    sqlite3DbFree(db, p->pProbe);
  }
  sqlite3KeyInfoUnref(p->pKeyInfo);
  if( p->ready && p->hasParent ) prollyCursorClose(&p->cur);
  sqlite3_free(p->aiDecl);
}

static int fkParentLookupInit(
  sqlite3 *db,
  struct TableEntry *aCur, int nCur,
  const char *zParentTable,
  char **azTo, int nCol,
  FkParentLookup *p
){
  Table *pTab;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  DoltliteSerialValue *aValue = 0;
  u8 **apOwned = 0;
  sqlite3_stmt **apVirtStmt = 0;
  const char *zSchema = "main";
  const char *zTable = zParentTable;
  Pgno root;
  int rc, res = 0;

  /* A dolt_nonlocal_tables parent is the target ref's table, as this
  ** connection sees it, not one in the catalog under check. */
  if( doltliteNonlocalFkParent(db, zParentTable, &zSchema, &zTable) ){
    int iDb = sqlite3FindDbName(db, zSchema);
    Btree *pBt = iDb>=0 ? db->aDb[iDb].pBt : 0;
    pTab = iDb>=0 ? sqlite3FindTable(db, zTable, zSchema) : 0;
    if( pBt && pTab ){
      cs = doltliteBtreeChunkStore(pBt);
      pCache = doltliteBtreeCache(pBt);
      rc = doltliteBtreeTableLiveRoot(pBt, pTab->tnum, &p->parentRoot,
                                      &p->parentFlags);
      if( rc==SQLITE_NOTFOUND ){
        rc = SQLITE_OK;
      }else if( rc!=SQLITE_OK ){
        return rc;
      }else{
        p->hasParent = 1;
      }
    }
  }else{
    struct TableEntry *pParent = doltliteFindTableByNameNoCase(aCur, nCur,
                                                         zParentTable);
    if( pParent ){
      p->parentRoot = pParent->root;
      p->parentFlags = pParent->flags;
      p->hasParent = 1;
    }
  }
  if( !p->hasParent || prollyHashIsEmpty(&p->parentRoot) ){
    p->hasParent = 0;
    p->ready = 1;
    return SQLITE_OK;
  }
  if( !cs || !pCache ) return SQLITE_ERROR;
  prollyCursorInit(&p->cur, cs, pCache, &p->parentRoot, p->parentFlags);
  p->ready = 1;
  p->nCol = nCol;
  pTab = sqlite3FindTable(db, zTable, zSchema);
  if( !pTab ) return SQLITE_ERROR;
  p->pTab = pTab;
  p->aiDecl = sqlite3_malloc64((sqlite3_int64)nCol * sizeof(int));
  p->pKeyInfo = sqlite3KeyInfoAlloc(db, nCol, 0);
  if( !p->aiDecl || !p->pKeyInfo ) return SQLITE_NOMEM;
  for(int i=0; i<nCol; i++){
    int decl = tableDeclIndex(pTab, azTo[i]);
    const char *zColl;
    if( decl<0 ) return SQLITE_ERROR;
    p->aiDecl[i] = decl;
    zColl = sqlite3ColumnColl(&pTab->aCol[decl]);
    p->pKeyInfo->aColl[i] = sqlite3FindCollSeq(db, ENC(db),
                                            zColl ? zColl : "BINARY", 0);
    if( !p->pKeyInfo->aColl[i] || !p->pKeyInfo->aColl[i]->xCmp ){
      return SQLITE_ERROR;
    }
  }
  p->pProbe = sqlite3VdbeAllocUnpackedRecord(p->pKeyInfo);
  if( !p->pProbe ) return SQLITE_NOMEM;
  p->pProbe->nField = nCol;
  p->pProbe->default_rc = 0;
  for(int i=0; i<nCol; i++){
    sqlite3VdbeMemInit(&p->pProbe->aMem[i], db, MEM_Null);
  }
  p->isIntPk = nCol==1 && (p->parentFlags & PROLLY_NODE_INTKEY)
      && pTab->iPKey==p->aiDecl[0];
  if( p->isIntPk ) return SQLITE_OK;

  /* Rebuilt secondary indexes need not yet reflect the merged table root. */
  rc = sqlite3BtreeOpen(db->pVfs, 0, db, &p->pIndex,
      BTREE_OMIT_JOURNAL | BTREE_SINGLE,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_EXCLUSIVE
      | SQLITE_OPEN_DELETEONCLOSE | SQLITE_OPEN_TRANSIENT_DB);
  if( rc==SQLITE_OK ) rc = sqlite3BtreeBeginTrans(p->pIndex, 1, 0);
  if( rc==SQLITE_OK ) rc = sqlite3BtreeCreateTable(p->pIndex, &root, BTREE_BLOBKEY);
  if( rc!=SQLITE_OK ) return rc;
  p->pIndexCur = sqlite3MallocZero(sqlite3BtreeCursorSize());
  if( !p->pIndexCur ) return SQLITE_NOMEM;
  rc = sqlite3BtreeCursor(p->pIndex, root, BTREE_WRCSR, p->pKeyInfo, p->pIndexCur);
  if( rc!=SQLITE_OK ) return rc;
  p->cursorOpen = 1;
  aValue = sqlite3_malloc64((sqlite3_int64)nCol * sizeof(*aValue));
  apOwned = sqlite3_malloc64((sqlite3_int64)nCol * sizeof(*apOwned));
  apVirtStmt = sqlite3_malloc64((sqlite3_int64)nCol * sizeof(*apVirtStmt));
  if( !aValue || !apOwned || !apVirtStmt ){
    sqlite3_free(aValue);
    sqlite3_free(apOwned);
    sqlite3_free(apVirtStmt);
    return SQLITE_NOMEM;
  }
  memset(apVirtStmt, 0, (size_t)nCol * sizeof(*apVirtStmt));
#ifndef SQLITE_OMIT_GENERATED_COLUMNS
  for(int i=0; i<nCol && rc==SQLITE_OK; i++){
    int decl = p->aiDecl[i];
    if( doltliteColumnIsVirtual(pTab, decl) ){
      Expr *pExpr = sqlite3ColumnExpr(pTab, &pTab->aCol[decl]);
      if( !pExpr ){
        rc = SQLITE_CORRUPT;
        break;
      }
      rc = doltlitePrepareIndexExpr(db, pTab, pExpr, decl, &apVirtStmt[i]);
    }
  }
#endif
  if( rc==SQLITE_OK ) rc = prollyCursorFirst(&p->cur, &res);
  while( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&p->cur) ){
    const u8 *pVal;
    int nVal;
    int bHasRowid = (p->parentFlags & PROLLY_NODE_INTKEY)!=0;
    i64 intKey = bHasRowid ? prollyCursorIntKey(&p->cur) : 0;
    u8 *pDecoded = 0;
    u8 *pRecord = 0;
    int nRecord = 0;
    DoltliteRecordInfo info = {0};
    BtreePayload payload;
    rc = prollyCursorValueFull(&p->cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ) break;
    if( nVal==0 && !bHasRowid ){
      const u8 *pKey;
      int nKey;
      prollyCursorKey(&p->cur, &pKey, &nKey);
      rc = fkDecodeClusteredKey(db, pTab, pKey, nKey, &pDecoded, &nVal);
      pVal = pDecoded;
    }
    if( rc==SQLITE_OK ) rc = doltliteParseRecordStrict(pVal, nVal, &info);
    memset(aValue, 0, (size_t)nCol * sizeof(*aValue));
    memset(apOwned, 0, (size_t)nCol * sizeof(*apOwned));
    for(int i=0; i<nCol && rc==SQLITE_OK; i++){
      rc = doltliteExtractTableColumnValue(
          db, pTab, pVal, nVal, &info, p->aiDecl[i],
          bHasRowid ? pTab->iPKey : -1, bHasRowid, intKey, 0,
          apVirtStmt[i], &aValue[i], &apOwned[i]);
    }
    if( rc==SQLITE_OK ){
      pRecord = doltliteBuildRecord(aValue, nCol, &nRecord);
      if( !pRecord ) rc = SQLITE_NOMEM;
    }
    if( rc==SQLITE_OK ){
      memset(&payload, 0, sizeof(payload));
      payload.pKey = pRecord;
      payload.nKey = nRecord;
      rc = sqlite3BtreeInsert(p->pIndexCur, &payload, 0, 0);
    }
    for(int i=0; i<nCol; i++) sqlite3_free(apOwned[i]);
    sqlite3_free(pRecord);
    sqlite3_free(pDecoded);
    doltliteRecordInfoClear(&info);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&p->cur);
  }
  for(int i=0; i<nCol; i++) sqlite3_finalize(apVirtStmt[i]);
  sqlite3_free(apVirtStmt);
  sqlite3_free(apOwned);
  sqlite3_free(aValue);
  prollyCursorClose(&p->cur);
  return rc==SQLITE_DONE ? SQLITE_OK : rc;
}

static int fkParentExistsInCatalog(
  sqlite3 *db,
  FkParentLookup *p,
  sqlite3_stmt *pStmt,
  int iFirst,
  int *pExists
){
  int rc = SQLITE_OK;
  int res = 0;
  *pExists = 0;
  if( !p->hasParent ) return SQLITE_OK;
  for(int i=0; i<p->nCol; i++){
    Mem *pValue = &p->pProbe->aMem[i];
    rc = sqlite3VdbeMemCopy(pValue, (Mem*)sqlite3_column_value(pStmt, iFirst+i));
    if( rc!=SQLITE_OK ) return rc;
    sqlite3ValueApplyAffinity(pValue, p->pTab->aCol[p->aiDecl[i]].affinity, ENC(db));
    if( db->mallocFailed ) return SQLITE_NOMEM;
  }
  if( p->isIntPk ){
    Mem *pValue = &p->pProbe->aMem[0];
    if( (pValue->flags & MEM_Int)==0 ) return SQLITE_OK;
    rc = prollyCursorSeekInt(&p->cur, pValue->u.i, &res);
    *pExists = rc==SQLITE_OK && res==0 && prollyCursorIsValid(&p->cur);
  }else{
    p->pProbe->errCode = 0;
    rc = sqlite3BtreeIndexMoveto(p->pIndexCur, p->pProbe, &res);
    if( rc==SQLITE_OK && p->pProbe->errCode ) rc = p->pProbe->errCode;
    *pExists = rc==SQLITE_OK && res==0;
  }
  return rc;
}

static char *buildFkViolationInfo(
  sqlite3 *db,
  const char *zChildTable,
  int fkid,
  char **azTo,
  int nCol,
  int bParentMissing,
  int *pRc
){
  sqlite3_stmt *pStmt = 0;
  sqlite3_str *pJson;
  sqlite3_str *pCols;
  sqlite3_str *pRefCols;
  char *zColsBuf = 0;
  char *zRefColsBuf = 0;
  char *zParentBuf = 0;
  char *zOnUpBuf = 0;
  char *zOnDelBuf = 0;
  char *zQuery;
  char *zResult;
  int rc;
  int nMatches = 0;
  int stepRc = SQLITE_DONE;

  *pRc = SQLITE_OK;

  pJson = sqlite3_str_new(0);
  pCols = sqlite3_str_new(0);
  pRefCols = sqlite3_str_new(0);

  zQuery = sqlite3_mprintf("PRAGMA main.foreign_key_list(%Q)", zChildTable);
  if( !zQuery ){
    *pRc = SQLITE_NOMEM;
  }else{
    rc = sqlite3_prepare_v2(db, zQuery, -1, &pStmt, 0);
    sqlite3_free(zQuery);
    if( rc != SQLITE_OK ){
      *pRc = rc;
    }else{
      while( (stepRc = sqlite3_step(pStmt)) == SQLITE_ROW ){
        int id = sqlite3_column_int(pStmt, 0);
        const char *zParent, *zFrom, *zTo, *zOnUp, *zOnDel;
        if( id != fkid ) continue;
        zParent = (const char*)sqlite3_column_text(pStmt, 2);
        zFrom   = (const char*)sqlite3_column_text(pStmt, 3);
        zTo     = (const char*)sqlite3_column_text(pStmt, 4);
        if( !zTo ){
          int seq = sqlite3_column_int(pStmt, 1);
          if( seq<0 || seq>=nCol || (!azTo[seq] && !bParentMissing) ){
            *pRc = SQLITE_CORRUPT;
            break;
          }
          zTo = azTo[seq];
        }
        zOnUp   = (const char*)sqlite3_column_text(pStmt, 5);
        zOnDel  = (const char*)sqlite3_column_text(pStmt, 6);
        if( nMatches>0 ){
          sqlite3_str_appendall(pCols, ", ");
          sqlite3_str_appendall(pRefCols, ", ");
        }
        doltliteMergeAppendJsonString(pCols, zFrom ? zFrom : "");
        doltliteMergeAppendJsonString(pRefCols, zTo ? zTo : "");
        if( nMatches==0 ){
          if( zParent ) zParentBuf = sqlite3_mprintf("%s", zParent);
          zOnUpBuf  = sqlite3_mprintf("%s", zOnUp  ? zOnUp  : "NO ACTION");
          zOnDelBuf = sqlite3_mprintf("%s", zOnDel ? zOnDel : "NO ACTION");
          if( (zParent && !zParentBuf) || !zOnUpBuf || !zOnDelBuf ){
            *pRc = SQLITE_NOMEM;
            break;
          }
        }
        nMatches++;
      }
      if( *pRc==SQLITE_OK && stepRc!=SQLITE_DONE ) *pRc = stepRc;
    }
  }
  *pRc = finishConstraintStmt(pStmt, *pRc);

  zColsBuf    = sqlite3_str_finish(pCols);
  zRefColsBuf = sqlite3_str_finish(pRefCols);

  if( *pRc!=SQLITE_OK || !zColsBuf || !zRefColsBuf ){
    if( *pRc==SQLITE_OK ) *pRc = SQLITE_NOMEM;
    sqlite3_free(sqlite3_str_finish(pJson));
    sqlite3_free(zColsBuf);
    sqlite3_free(zRefColsBuf);
    sqlite3_free(zParentBuf);
    sqlite3_free(zOnUpBuf);
    sqlite3_free(zOnDelBuf);
    return 0;
  }

  sqlite3_str_appendall(pJson, "{\"Columns\": [");
  sqlite3_str_appendall(pJson, zColsBuf);
  sqlite3_str_appendall(pJson, "], \"ReferencedTable\": ");
  doltliteMergeAppendJsonString(pJson, zParentBuf ? zParentBuf : "");
  sqlite3_str_appendall(pJson, ", \"ReferencedColumns\": [");
  sqlite3_str_appendall(pJson, zRefColsBuf);
  sqlite3_str_appendall(pJson, "], \"OnUpdate\": ");
  doltliteMergeAppendJsonString(pJson, zOnUpBuf ? zOnUpBuf : "NO ACTION");
  sqlite3_str_appendall(pJson, ", \"OnDelete\": ");
  doltliteMergeAppendJsonString(pJson, zOnDelBuf ? zOnDelBuf : "NO ACTION");
  sqlite3_str_appendchar(pJson, 1, '}');
  zResult = sqlite3_str_finish(pJson);
  if( !zResult ) *pRc = SQLITE_NOMEM;
  sqlite3_free(zColsBuf);
  sqlite3_free(zRefColsBuf);
  sqlite3_free(zParentBuf);
  sqlite3_free(zOnUpBuf);
  sqlite3_free(zOnDelBuf);
  return zResult;
}

/* Whether the parent key a pre-existing child row references was in the
** ancestor. Only then can the merge have orphaned that row. */
static int fkParentExistedInAncestor(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  const char *zParentTable,
  char **azTo, int nCol,
  FkParentLookup *pAnc,
  sqlite3_stmt *pStmt, int iFirst,
  int *pExisted
){
  const char *zSchema = 0, *zTarget = 0;
  struct TableEntry *pA, *pC;
  *pExisted = 1;
  if( doltliteNonlocalFkParent(db, zParentTable, &zSchema, &zTarget) ){
    return SQLITE_OK;
  }
  pA = doltliteFindTableByNameNoCase(aAnc, nAnc, zParentTable);
  pC = doltliteFindTableByNameNoCase(aCur, nCur, zParentTable);
  if( !pA && pC && pC->iTable>1 ){
    pA = doltliteFindTableByNumber(aAnc, nAnc, pC->iTable);
  }
  if( !pA ){
    *pExisted = 0;
    return SQLITE_OK;
  }
  if( !pC || pA->flags!=pC->flags
   || (pA->zName && sqlite3_stricmp(pA->zName, zParentTable)!=0)
   || prollyHashCompare(&pA->schemaHash, &pC->schemaHash)!=0 ){
    return SQLITE_OK;
  }
  if( !pAnc->ready ){
    int rc = fkParentLookupInit(db, aAnc, nAnc, zParentTable, azTo, nCol, pAnc);
    if( rc!=SQLITE_OK ) return rc;
  }
  return fkParentExistsInCatalog(db, pAnc, pStmt, iFirst, pExisted);
}

typedef struct FkViolationRowCtx FkViolationRowCtx;
struct FkViolationRowCtx {
  sqlite3 *db;
  struct TableEntry *aCur;
  int nCur;
  struct TableEntry *aAnc;
  int nAnc;
  const char *zChildTable;
  const char *zParentTable;
  int fkid;
  char **azTo;
  int nCol;
  int nKeyCol;
  int bParentKeysRemoved;
  int bParentMissing;
  FkParentLookup parent;
  FkParentLookup ancParent;
  char *zInfo;
};

static int fkViolationRowCb(
  sqlite3_stmt *pStmt,
  int preExisting,
  const char **pzInfo,
  int *pbFreeInfo,
  void *pCtx
){
  FkViolationRowCtx *p = (FkViolationRowCtx*)pCtx;
  int iCol, rc = SQLITE_OK;

  for(iCol=0; iCol<p->nCol; iCol++){
    if( sqlite3_column_type(pStmt, p->nKeyCol + iCol)==SQLITE_NULL ){
      return SQLITE_OK;
    }
  }
  if( !p->bParentMissing ){
    int parentExists = 0;
    if( !p->parent.ready ){
      rc = fkParentLookupInit(p->db, p->aCur, p->nCur, p->zParentTable,
                              p->azTo, p->nCol, &p->parent);
    }
    if( rc==SQLITE_OK ){
      rc = fkParentExistsInCatalog(p->db, &p->parent, pStmt, p->nKeyCol,
                                   &parentExists);
    }
    if( rc!=SQLITE_OK || parentExists ) return rc;
  }
  if( preExisting ){
    int existed = 0;
    if( p->bParentKeysRemoved ){
      rc = fkParentExistedInAncestor(p->db, p->aAnc, p->nAnc, p->aCur, p->nCur,
          p->zParentTable, p->azTo, p->nCol, &p->ancParent, pStmt,
          p->nKeyCol, &existed);
    }
    if( rc!=SQLITE_OK || !existed ) return rc;
  }
  if( !p->zInfo ){
    p->zInfo = buildFkViolationInfo(p->db, p->zChildTable, p->fkid,
                                    p->azTo, p->nCol, p->bParentMissing, &rc);
    if( rc!=SQLITE_OK ) return rc;
  }
  *pzInfo = p->zInfo;
  *pbFreeInfo = 0;
  return SQLITE_OK;
}

static int detectFkViolationsForSpec(
  sqlite3 *db,
  struct TableEntry *aCur, int nCur,
  struct TableEntry *aAnc, int nAnc,
  const char *zChildTable,
  MergeConstraintTableState *pSt,
  const char *zParentTable,
  int fkid,
  char **azFrom,
  char **azTo,
  int nCol,
  MergeChangedRows *pRows,
  int bParentKeysRemoved,
  int bParentMissing,
  int *pnFound,
  char **pzErrMsg
){
  sqlite3_str *pSql = 0;
  char *zQuery = 0;
  sqlite3_stmt *pStmt = 0;
  FkViolationRowCtx rowCtx;
  int rc;

  if( pSt->hasRowid && !pSt->zRowid ){
    rc = loadMergeRowidSql(db, zChildTable, &pSt->zRowid, pzErrMsg);
    if( rc!=SQLITE_OK ) return rc;
  }
  pSql = sqlite3_str_new(0);
  sqlite3_str_appendf(pSql, "SELECT %s",
                      pSt->hasRowid ? pSt->zRowid : pSt->pkInfo.zPkCols);
  for(int i=0; i<nCol; i++){
    sqlite3_str_appendf(pSql, ", c.\"%w\"", azFrom[i]);
  }
  sqlite3_str_appendf(pSql, " FROM main.\"%w\" AS c WHERE ", zChildTable);
  if( pRows ) sqlite3_str_appendf(pSql, "%s AND ", pRows->zKeyPred);
  for(int i=0; i<nCol; i++){
    if( i>0 ) sqlite3_str_appendall(pSql, " AND ");
    sqlite3_str_appendf(pSql, "typeof(c.\"%w\")!='null'", azFrom[i]);
  }
  if( !bParentMissing ){
    sqlite3_str_appendf(pSql, " AND NOT EXISTS (SELECT 1 FROM main.\"%w\" AS p WHERE ",
        zParentTable);
    for(int i=0; i<nCol; i++){
      if( i>0 ) sqlite3_str_appendall(pSql, " AND ");
      /* Only the parent key contributes comparison affinity. */
      sqlite3_str_appendf(pSql, "p.\"%w\" = +c.\"%w\"", azTo[i], azFrom[i]);
    }
    sqlite3_str_appendall(pSql, ")");
  }
  zQuery = sqlite3_str_finish(pSql);
  if( !zQuery ) return SQLITE_NOMEM;

  {
    const char *zParentSchema = "main";
    const char *zParentTarget = zParentTable;
    if( !bParentMissing ){
      (void)doltliteNonlocalFkParent(db, zParentTable,
                                     &zParentSchema, &zParentTarget);
    }
    rc = mergeConstraintPrepareNoStrict(
        db, zChildTable, zParentSchema,
        bParentMissing ? 0 : zParentTarget, zQuery, 0, &pStmt);
  }
  sqlite3_free(zQuery);
  if( rc!=SQLITE_OK ) return rc;

  memset(&rowCtx, 0, sizeof(rowCtx));
  rowCtx.db = db;
  rowCtx.aCur = aCur;
  rowCtx.nCur = nCur;
  rowCtx.aAnc = aAnc;
  rowCtx.nAnc = nAnc;
  rowCtx.zChildTable = zChildTable;
  rowCtx.zParentTable = zParentTable;
  rowCtx.fkid = fkid;
  rowCtx.azTo = azTo;
  rowCtx.nCol = nCol;
  rowCtx.nKeyCol = pSt->hasRowid ? 1 : pSt->pkInfo.nPk;
  rowCtx.bParentKeysRemoved = bParentKeysRemoved;
  rowCtx.bParentMissing = bParentMissing;

  rc = mergeConstraintScanViolationStmt(
      db, pStmt, zChildTable, DOLTLITE_CV_FOREIGN_KEY, pSt->hasRowid,
      &pSt->pkInfo, pRows, aAnc, nAnc, pSt->bSchemaUnchanged,
      bParentKeysRemoved, fkViolationRowCb, &rowCtx, pnFound);

  fkParentLookupClear(db, &rowCtx.parent);
  fkParentLookupClear(db, &rowCtx.ancParent);
  sqlite3_free(rowCtx.zInfo);
  rc = finishConstraintStmt(pStmt, rc);
  return rc;
}

typedef struct FkSchemaConflict FkSchemaConflict;
struct FkSchemaConflict {
  const char *zTable;
  int found;
};

static int fkFindSchemaConflict(void *pCtx, const char *zTable, int nConflicts){
  FkSchemaConflict *p = (FkSchemaConflict*)pCtx;
  if( nConflicts==0 && sqlite3_stricmp(p->zTable, zTable)==0 ) p->found = 1;
  return SQLITE_OK;
}

/* A merge can only orphan a child row it changed, or one whose parent key it
** removed. With no key removed, the changed child rows are the candidates. */
static int fkCheckSpec(
  sqlite3 *db,
  const char *zTable,
  MergeConstraintTableState *pSt,
  int childChanged,
  const char *zParent,
  int fkid,
  char **azFrom, char **azTo, int nCol,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  MergeConstraintWalk *pWalk
){
  int parentChanged = catalogTableChanged(aAnc, nAnc, aCur, nCur, zParent);
  int bParentMissing;
  int keysKept = 1;
  int rc;
  const char *zSchema, *zTarget;
  if( !childChanged && !parentChanged ) return SQLITE_OK;
  bParentMissing = !doltliteFindTableByNameNoCase(aCur, nCur, zParent)
      && !doltliteNonlocalFkParent(db, zParent, &zSchema, &zTarget);
  if( bParentMissing ){
    FkSchemaConflict conflict = {zTable, 0};
    rc = doltliteForEachConflict(db, fkFindSchemaConflict, &conflict);
    if( rc!=SQLITE_OK || conflict.found ) return rc;
    if( pWalk->bAllowMissingParent ){
      if( parentChanged ) keysKept = 0;
    }else{
      bParentMissing = 0;
    }
  }
  if( !bParentMissing ){
    rc = backfillParentPk(db, zParent, azTo, nCol);
    if( rc!=SQLITE_OK ) return rc;
    if( parentChanged ){
      rc = mergeParentKeysKept(db, zParent, azTo, nCol,
                               aAnc, nAnc, aCur, nCur, &keysKept);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( keysKept && !childChanged ) return SQLITE_OK;
  return detectFkViolationsForSpec(db, aCur, nCur, aAnc, nAnc,
      zTable, pSt, zParent, fkid, azFrom, azTo, nCol,
      keysKept && pSt->rows.bUsable ? &pSt->rows : 0, !keysKept,
      bParentMissing, pWalk->pnFound, pWalk->pzErrMsg);
}

static int fkWalkTable(
  sqlite3 *db,
  const char *zTable,
  const char *zSql,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  void *pCtx
){
  char *zFkQ = 0;
  sqlite3_stmt *pFk = 0;
  MergeConstraintTableState st;
  int curId = -1;
  char *zParent = 0;
  char **azFrom = 0;
  char **azTo = 0;
  int nCol = 0;
  int nAlloc = 0;
  int childChanged;
  int fkStepRc;
  int rc;
  MergeConstraintWalk *pWalk = (MergeConstraintWalk*)pCtx;
  (void)zSql;

  childChanged = catalogTableChanged(aAnc, nAnc, aCur, nCur, zTable);
  rc = mergeConstraintTableStateInit(
      db, zTable, "c", aAnc, nAnc, aCur, nCur, childChanged, 0,
      pWalk->pzErrMsg, &st);
  if( rc!=SQLITE_OK ) return rc;

  zFkQ = sqlite3_mprintf("PRAGMA main.foreign_key_list(%Q)", zTable);
  if( !zFkQ ){
    mergeConstraintTableStateClear(&st);
    return SQLITE_NOMEM;
  }
  rc = sqlite3_prepare_v2(db, zFkQ, -1, &pFk, 0);
  sqlite3_free(zFkQ);
  if( rc != SQLITE_OK ){
    mergeConstraintTableStateClear(&st);
    return rc;
  }

  while( (fkStepRc = sqlite3_step(pFk)) == SQLITE_ROW ){
    int id = sqlite3_column_int(pFk, 0);
    const char *zParentRaw = (const char*)sqlite3_column_text(pFk, 2);
    const char *zFromRaw = (const char*)sqlite3_column_text(pFk, 3);
    const char *zToRaw = (const char*)sqlite3_column_text(pFk, 4);

    if( curId>=0 && id!=curId ){
      rc = fkCheckSpec(db, zTable, &st, childChanged,
          zParent, curId, azFrom, azTo, nCol,
          aAnc, nAnc, aCur, nCur, pWalk);
      doltliteFreeStringArray(azFrom, nCol);
      doltliteFreeStringArray(azTo, nCol);
      azFrom = 0; azTo = 0; nCol = 0; nAlloc = 0;
      sqlite3_free(zParent); zParent = 0;
      if( rc != SQLITE_OK ) break;
    }

    if( curId != id ){
      curId = id;
      sqlite3_free(zParent);
      zParent = sqlite3_mprintf("%s", zParentRaw ? zParentRaw : "");
      if( !zParent ){ rc = SQLITE_NOMEM; break; }
    }

    if( nCol >= nAlloc ){
      int nAllocTmp = nAlloc;
      rc = DOLTLITE_GROW_ARRAY(&azFrom, &nAllocTmp, nCol + 1, 4);
      if( rc!=SQLITE_OK ) break;
      rc = DOLTLITE_GROW_ARRAY(&azTo, &nAlloc, nCol + 1, 4);
      if( rc!=SQLITE_OK ) break;
    }
    azFrom[nCol] = sqlite3_mprintf("%s", zFromRaw ? zFromRaw : "");
    azTo[nCol] = zToRaw ? sqlite3_mprintf("%s", zToRaw) : 0;
    if( !azFrom[nCol] || (zToRaw && !azTo[nCol]) ){
      sqlite3_free(azFrom[nCol]);
      sqlite3_free(azTo[nCol]);
      rc = SQLITE_NOMEM;
      break;
    }
    nCol++;
  }

  if( rc==SQLITE_OK && fkStepRc!=SQLITE_DONE ) rc = fkStepRc;
  if( rc==SQLITE_OK && curId>=0 ){
    rc = fkCheckSpec(db, zTable, &st, childChanged,
        zParent, curId, azFrom, azTo, nCol,
        aAnc, nAnc, aCur, nCur, pWalk);
  }

  doltliteFreeStringArray(azFrom, nCol);
  doltliteFreeStringArray(azTo, nCol);
  sqlite3_free(zParent);
  setConstraintError(db, pWalk->pzErrMsg, rc);
  rc = finishConstraintStmt(pFk, rc);
  mergeConstraintTableStateClear(&st);
  return rc;
}

int doltliteDetectMergeFkViolations(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  int *pnFound,
  const char **azTables,
  int nTables,
  int bAllowMissingParent
){
  MergeConstraintWalk walk;
  walk.pnFound = pnFound;
  walk.pzErrMsg = pzErrMsg;
  walk.bAllowMissingParent = bAllowMissingParent;
  if( pnFound ) *pnFound = 0;
  return walkMergeUserTables(db, pAncCatHash, pzErrMsg, azTables, nTables,
                             0, 0, fkWalkTable, &walk);
}

#endif /* DOLTLITE_PROLLY */
