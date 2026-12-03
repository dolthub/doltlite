#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_constraints_int.h"
#include "doltlite_merge_int.h"
#include "vdbeInt.h"
#include <ctype.h>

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

#ifndef SQLITE_OMIT_GENERATED_COLUMNS
static int fkEvalVirtualColumn(
  sqlite3 *db,
  Table *pTab,
  sqlite3_stmt *pStmt,
  const u8 *pVal,
  int nVal,
  const DoltliteRecordInfo *pInfo,
  int bHasRowid,
  i64 intKey,
  DoltliteSerialValue *pOut,
  u8 **ppOwned
){
  sqlite3_value *pRes;
  int i, iParam, eType, n, rc = SQLITE_OK;

  *ppOwned = 0;
  memset(pOut, 0, sizeof(*pOut));
  sqlite3_reset(pStmt);
  sqlite3_clear_bindings(pStmt);
  for(i=0, iParam=1; i<pTab->nCol && rc==SQLITE_OK; i++){
    int iField;
    DoltliteSerialValue v;
    if( doltliteColumnIsVirtual(pTab, i) ) continue;
    if( bHasRowid && i==pTab->iPKey ){
      rc = sqlite3_bind_int64(pStmt, iParam++, intKey);
      continue;
    }
    iField = mergeConstraintStoredField(pTab, i);
    if( iField<0 || iField>=pInfo->nField ){
      rc = doltliteBindColumnDefault(db, pStmt, iParam++, pTab, i);
      continue;
    }
    rc = doltliteSerialValueFromField(pVal, nVal, pInfo, iField, &v);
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
    iParam++;
  }
  if( rc==SQLITE_OK && bHasRowid ){
    rc = sqlite3_bind_int64(pStmt, pTab->nNVCol+1, intKey);
  }
  if( rc==SQLITE_OK ) rc = sqlite3_step(pStmt);
  if( rc!=SQLITE_ROW ){
    sqlite3_reset(pStmt);
    return rc==SQLITE_DONE ? SQLITE_ERROR : rc;
  }
  pRes = sqlite3_column_value(pStmt, 0);
  eType = sqlite3_value_type(pRes);
  if( eType==SQLITE_INTEGER ){
    pOut->eType = SQLITE_INTEGER;
    pOut->i = sqlite3_value_int64(pRes);
  }else if( eType==SQLITE_FLOAT ){
    pOut->eType = SQLITE_FLOAT;
    pOut->r = sqlite3_value_double(pRes);
  }else if( eType==SQLITE_TEXT || eType==SQLITE_BLOB ){
    const void *pSrc = 0;
    rc = doltliteValueTextOrBlob(pRes, eType, &pSrc, &n);
    if( rc!=SQLITE_OK ){
      sqlite3_reset(pStmt);
      return rc;
    }
    *ppOwned = sqlite3_malloc(n ? n : 1);
    if( !*ppOwned ){
      sqlite3_reset(pStmt);
      return SQLITE_NOMEM;
    }
    if( n>0 ){
      memcpy(*ppOwned, pSrc, (size_t)n);
    }
    pOut->eType = eType;
    pOut->p = *ppOwned;
    pOut->n = n;
  }else{
    pOut->eType = SQLITE_NULL;
  }
  sqlite3_reset(pStmt);
  return SQLITE_OK;
}
#endif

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
    prollyCursorValue(&p->cur, &pVal, &nVal);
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
      int decl = p->aiDecl[i];
      if( bHasRowid && decl==pTab->iPKey ){
        aValue[i].eType = SQLITE_INTEGER;
        aValue[i].i = intKey;
#ifndef SQLITE_OMIT_GENERATED_COLUMNS
      }else if( doltliteColumnIsVirtual(pTab, decl) ){
        rc = fkEvalVirtualColumn(db, pTab, apVirtStmt[i], pVal, nVal, &info,
                                 bHasRowid, intKey, &aValue[i], &apOwned[i]);
#endif
      }else{
        int iField = mergeConstraintStoredField(pTab, decl);
        if( iField<0 || iField>=info.nField ){
          rc = doltliteColumnDefaultSerialValue(db, pTab, decl,
                                                &aValue[i], &apOwned[i]);
        }else{
          rc = doltliteSerialValueFromField(pVal, nVal, &info,
                                            iField, &aValue[i]);
        }
      }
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

static int detectFkViolationsForSpec(
  sqlite3 *db,
  struct TableEntry *aCur, int nCur,
  struct TableEntry *aAnc, int nAnc,
  const char *zChildTable,
  int hasRowid,
  const MergePkInfo *pChildPk,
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
  int nKeyCol;
  char *zRowid = 0;
  FkParentLookup parent = {0};
  FkParentLookup ancParent = {0};
  char *zInfo = 0;
  int rc;
  int stepRc = SQLITE_DONE;
  int iRow;
  int bChildSchemaUnchanged = aAnc
      && catalogTableSchemaMatches(aAnc, nAnc, aCur, nCur, zChildTable);

  if( hasRowid ){
    rc = loadMergeRowidSql(db, zChildTable, &zRowid, pzErrMsg);
    if( rc!=SQLITE_OK ) return rc;
  }
  pSql = sqlite3_str_new(0);
  sqlite3_str_appendf(pSql, "SELECT %s", hasRowid ? zRowid : pChildPk->zPkCols);
  sqlite3_free(zRowid);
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
  nKeyCol = hasRowid ? 1 : pChildPk->nPk;

  for(iRow=0; rc==SQLITE_OK && iRow<(pRows ? pRows->nRow : 1); iRow++){
    if( pRows ){
      rc = mergeChangedRowBind(pRows, iRow, pStmt);
      if( rc!=SQLITE_OK ) break;
    }
    while( (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
      u8 *pKey = 0; int nKey = 0;
      u8 *pVal = 0; int nVal = 0;
      i64 intKey = 0;
      int appendRc;
      int bAnyNull = 0;
      int iCol;

      for(iCol=0; iCol<nCol; iCol++){
        if( sqlite3_column_type(pStmt, nKeyCol + iCol)==SQLITE_NULL ){
          bAnyNull = 1;
          break;
        }
      }
      if( bAnyNull ) continue;

      if( hasRowid ){
        intKey = sqlite3_column_int64(pStmt, 0);
        rc = fetchOrphanRow(db, zChildTable, intKey, &pKey, &nKey, &pVal, &nVal);
      }else{
        u8 *pPkRec = 0; int nPkRec = 0;
        pPkRec = buildRecordFromStmtCols(pStmt, 0, pChildPk->nPk, &nPkRec);
        if( !pPkRec ){ rc = SQLITE_NOMEM; break; }
        rc = fetchRowByPkFromTable(db, zChildTable, pPkRec, nPkRec, pChildPk->nPk,
                                   &pKey, &nKey, &pVal, &nVal);
        sqlite3_free(pPkRec);
      }
      if( rc == SQLITE_NOTFOUND ){ rc = SQLITE_OK; continue; }
      if( rc != SQLITE_OK ){
        sqlite3_free(pKey);
        sqlite3_free(pVal);
        break;
      }

      if( !bParentMissing ){
        int parentExists = 0;
        if( !parent.ready ){
          rc = fkParentLookupInit(db, aCur, nCur, zParentTable, azTo, nCol, &parent);
        }
        if( rc==SQLITE_OK ){
          rc = fkParentExistsInCatalog(db, &parent, pStmt, nKeyCol, &parentExists);
        }
        if( rc!=SQLITE_OK || parentExists ){
          sqlite3_free(pKey);
          sqlite3_free(pVal);
          if( rc!=SQLITE_OK ) break;
          continue;
        }
      }

      if( bChildSchemaUnchanged ){
        u8 *pAncVal = 0; int nAncVal = 0;
        int ancRc = hasRowid
            ? fetchAncestorRowByName(db, aAnc, nAnc, zChildTable,
                                     intKey, &pAncVal, &nAncVal)
            : fetchAncestorRowByKey(db, aAnc, nAnc, zChildTable,
                                    pKey, nKey, &pAncVal, &nAncVal);
        int preExisting = (ancRc==SQLITE_OK)
            && isRowPreExisting(pVal, nVal, pAncVal, nAncVal);
        int existed = 0;
        sqlite3_free(pAncVal);
        if( ancRc!=SQLITE_OK && ancRc!=SQLITE_NOTFOUND ){
          sqlite3_free(pKey);
          sqlite3_free(pVal);
          rc = ancRc;
          break;
        }
        if( preExisting && bParentKeysRemoved ){
          rc = fkParentExistedInAncestor(db, aAnc, nAnc, aCur, nCur,
              zParentTable, azTo, nCol, &ancParent, pStmt, nKeyCol, &existed);
          if( rc!=SQLITE_OK ){
            sqlite3_free(pKey);
            sqlite3_free(pVal);
            break;
          }
        }
        if( preExisting && !existed ){
          sqlite3_free(pKey);
          sqlite3_free(pVal);
          continue;
        }
      }

      if( !zInfo ){
        zInfo = buildFkViolationInfo(db, zChildTable, fkid, azTo, nCol,
                                     bParentMissing, &rc);
      }
      if( rc!=SQLITE_OK ){
        sqlite3_free(pKey);
        sqlite3_free(pVal);
        break;
      }
      appendRc = doltliteAppendConstraintViolation(
          db, zChildTable, DOLTLITE_CV_FOREIGN_KEY,
          intKey, pKey, nKey, pVal, nVal, zInfo);
      sqlite3_free(pKey);
      sqlite3_free(pVal);
      if( appendRc != SQLITE_OK ){
        rc = appendRc;
        break;
      }
      if( pnFound ) (*pnFound)++;
    }
    if( rc==SQLITE_OK && stepRc!=SQLITE_DONE ) rc = stepRc;
  }

  fkParentLookupClear(db, &parent);
  fkParentLookupClear(db, &ancParent);
  sqlite3_free(zInfo);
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
  int hasRowid,
  const MergePkInfo *pChildPk,
  int childChanged,
  MergeChangedRows *pRows,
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
      zTable, hasRowid, pChildPk, zParent, fkid, azFrom, azTo, nCol,
      keysKept && pRows->bUsable ? pRows : 0, !keysKept, bParentMissing,
      pWalk->pnFound, pWalk->pzErrMsg);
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
  int hasRowid = 1;
  MergePkInfo childPk;
  int curId = -1;
  char *zParent = 0;
  char **azFrom = 0;
  char **azTo = 0;
  int nCol = 0;
  int nAlloc = 0;
  int childChanged;
  int fkStepRc;
  int rc;
  MergeChangedRows rows;
  MergeConstraintWalk *pWalk = (MergeConstraintWalk*)pCtx;
  (void)zSql;

  childChanged = catalogTableChanged(aAnc, nAnc, aCur, nCur, zTable);
  memset(&childPk, 0, sizeof(childPk));
  memset(&rows, 0, sizeof(rows));
  rc = tableHasRowid(db, zTable, &hasRowid);
  if( rc!=SQLITE_OK ) return rc;
  if( !hasRowid ){
    rc = loadMergePkInfo(db, zTable, &childPk);
    if( rc != SQLITE_OK ) return rc;
  }
  if( childChanged ){
    rc = mergeChangedRowsLoad(db, zTable, "c", aAnc, nAnc, aCur, nCur, &rows);
    if( rc!=SQLITE_OK ){
      freeMergePkInfo(&childPk);
      return rc;
    }
  }

  zFkQ = sqlite3_mprintf("PRAGMA main.foreign_key_list(%Q)", zTable);
  if( !zFkQ ){
    freeMergePkInfo(&childPk);
    mergeChangedRowsClear(&rows);
    return SQLITE_NOMEM;
  }
  rc = sqlite3_prepare_v2(db, zFkQ, -1, &pFk, 0);
  sqlite3_free(zFkQ);
  if( rc != SQLITE_OK ){
    freeMergePkInfo(&childPk);
    mergeChangedRowsClear(&rows);
    return rc;
  }

  while( (fkStepRc = sqlite3_step(pFk)) == SQLITE_ROW ){
    int id = sqlite3_column_int(pFk, 0);
    const char *zParentRaw = (const char*)sqlite3_column_text(pFk, 2);
    const char *zFromRaw = (const char*)sqlite3_column_text(pFk, 3);
    const char *zToRaw = (const char*)sqlite3_column_text(pFk, 4);

    if( curId>=0 && id!=curId ){
      rc = fkCheckSpec(db, zTable, hasRowid, &childPk, childChanged, &rows,
          zParent, curId, azFrom, azTo, nCol, aAnc, nAnc, aCur, nCur, pWalk);
      doltliteFreeStringArray(azFrom, nCol);
      doltliteFreeStringArray(azTo, nCol);
      azFrom = 0; azTo = 0; nCol = 0; nAlloc = 0;
      sqlite3_free(zParent); zParent = 0;
      if( rc != SQLITE_OK ) break;
    }

    if( curId != id ){
      curId = id;
      zParent = sqlite3_mprintf("%s", zParentRaw ? zParentRaw : "");
      if( !zParent ){ rc = SQLITE_NOMEM; break; }
    }

    if( nCol >= nAlloc ){
      int nNew = nAlloc ? nAlloc*2 : 4;
      char **azFromNew;
      char **azToNew;
      azFromNew = sqlite3_realloc64(azFrom, (sqlite3_int64)nNew * sizeof(char*));
      if( !azFromNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      azFrom = azFromNew;
      azToNew = sqlite3_realloc64(azTo, (sqlite3_int64)nNew * sizeof(char*));
      if( !azToNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      azTo = azToNew;
      nAlloc = nNew;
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
    rc = fkCheckSpec(db, zTable, hasRowid, &childPk, childChanged, &rows,
        zParent, curId, azFrom, azTo, nCol, aAnc, nAnc, aCur, nCur, pWalk);
  }

  doltliteFreeStringArray(azFrom, nCol);
  doltliteFreeStringArray(azTo, nCol);
  sqlite3_free(zParent);
  setConstraintError(db, pWalk->pzErrMsg, rc);
  rc = finishConstraintStmt(pFk, rc);
  freeMergePkInfo(&childPk);
  mergeChangedRowsClear(&rows);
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



/* Clause text shared with check-constraint merge. */
static int dlNext(const char **pz, const char *zEnd, int *pType){
  int n;
  while( *pz<zEnd && **pz ){
    n = sqlite3GetToken((const u8*)*pz, pType);
    if( n<=0 || *pType==TK_ILLEGAL ) return -1;
    if( *pz + n > zEnd ) return 0;
    if( *pType!=TK_SPACE && *pType!=TK_COMMENT ) return n;
    *pz += n;
  }
  return 0;
}

static int dlSkipParen(const char **pz, const char *zEnd){
  int type, n, depth = 0;
  const char *p;
  n = dlNext(pz, zEnd, &type);
  if( n<=0 || type!=TK_LP ) return SQLITE_CORRUPT;
  p = *pz;
  while( p<zEnd ){
    int t, k = sqlite3GetToken((const u8*)p, &t);
    if( k<=0 || p+k>zEnd ) return SQLITE_CORRUPT;
    if( t==TK_LP ) depth++;
    if( t==TK_RP ){
      depth--;
      p += k;
      if( depth==0 ){ *pz = p; return SQLITE_OK; }
      continue;
    }
    p += k;
  }
  return SQLITE_CORRUPT;
}

static int dlSkipDefault(const char **pz, const char *zEnd){
  int type, n;
  n = dlNext(pz, zEnd, &type);
  if( n<=0 ) return n<0 ? SQLITE_CORRUPT : SQLITE_OK;
  if( type==TK_LP ) return dlSkipParen(pz, zEnd);
  if( type==TK_PLUS || type==TK_MINUS ){
    *pz += n;
    n = dlNext(pz, zEnd, &type);
    if( n<=0 ) return n<0 ? SQLITE_CORRUPT : SQLITE_OK;
  }
  *pz += n;
  return SQLITE_OK;
}

static int dlRefStop(const char *z, const char *zEnd, int type, int n){
  if( type==TK_CONSTRAINT || type==TK_PRIMARY || type==TK_UNIQUE
   || type==TK_CHECK || type==TK_DEFAULT || type==TK_COLLATE
   || type==TK_FOREIGN || type==TK_AS ) return 1;
  if( n==9 && sqlite3_strnicmp(z, "GENERATED", 9)==0 ) return 1;
  if( type==TK_NOT ){
    const char *q = z + n;
    int t2, n2 = dlNext(&q, zEnd, &t2);
    if( n2>0 && t2==TK_NULL ) return 1;
  }
  return 0;
}

static int dlSkipReferences(const char **pz, const char *zEnd){
  int type, n, depth = 0;
  while( (n = dlNext(pz, zEnd, &type))>0 ){
    if( depth==0 && dlRefStop(*pz, zEnd, type, n) ) return SQLITE_OK;
    if( type==TK_LP ) depth++;
    else if( type==TK_RP && depth>0 ) depth--;
    *pz += n;
  }
  return n<0 ? SQLITE_CORRUPT : SQLITE_OK;
}

static int dlStripColumn(const char *zDef, int bStripUnique, char **pzOut){
  sqlite3_str *pStr;
  const char *z = zDef ? zDef : "";
  const char *zEnd = z + strlen(z);
  int rc = SQLITE_OK, nOut = 0;
  *pzOut = 0;
  pStr = sqlite3_str_new(0);
  if( !pStr ) return SQLITE_NOMEM;
  while( rc==SQLITE_OK ){
    int type, n;
    const char *tok;
    n = dlNext(&z, zEnd, &type);
    if( n==0 ) break;
    if( n<0 ){ rc = SQLITE_CORRUPT; break; }
    tok = z;
    if( type==TK_CONSTRAINT ){
      const char *q = z + n;
      int nt, nn, kt, kn;
      nn = dlNext(&q, zEnd, &nt);
      if( nn<=0 ){ rc = nn<0 ? SQLITE_CORRUPT : SQLITE_OK; break; }
      q += nn;
      kn = dlNext(&q, zEnd, &kt);
      if( kn<=0 ){ rc = kn<0 ? SQLITE_CORRUPT : SQLITE_OK; break; }
      if( kt==TK_CHECK || kt==TK_DEFAULT || kt==TK_REFERENCES
       || kt==TK_FOREIGN || kt==TK_COLLATE || kt==TK_NOT
       || (bStripUnique && kt==TK_UNIQUE) ){
        z = q;
        continue;
      }
    }
    if( type==TK_COLLATE ){
      z += n;
      n = dlNext(&z, zEnd, &type);
      if( n<=0 ){ rc = SQLITE_CORRUPT; break; }
      z += n;
      continue;
    }
    if( type==TK_NOT || (bStripUnique && type==TK_UNIQUE) ){
      const char *q = z + n;
      int t, k = dlNext(&q, zEnd, &t);
      if( type==TK_UNIQUE || (k>0 && t==TK_NULL) ){
        z = type==TK_UNIQUE ? z+n : q+k;
        q = z;
        k = dlNext(&q, zEnd, &t);
        if( k>0 && t==TK_ON ){
          q += k;
          k = dlNext(&q, zEnd, &t);
          if( k<=0 || t!=TK_CONFLICT ){ rc = SQLITE_CORRUPT; break; }
          q += k;
          k = dlNext(&q, zEnd, &t);
          if( k<=0 ){ rc = SQLITE_CORRUPT; break; }
          z = q + k;
        }
        continue;
      }
    }
    if( type==TK_CHECK ){
      z += n;
      rc = dlSkipParen(&z, zEnd);
      continue;
    }
    if( type==TK_DEFAULT ){
      z += n;
      rc = dlSkipDefault(&z, zEnd);
      continue;
    }
    if( type==TK_REFERENCES || type==TK_FOREIGN ){
      z += n;
      rc = dlSkipReferences(&z, zEnd);
      continue;
    }
    if( nOut ) sqlite3_str_appendchar(pStr, 1, ' ');
    sqlite3_str_append(pStr, tok, n);
    nOut++;
    z += n;
  }
  if( rc==SQLITE_OK && sqlite3_str_errcode(pStr) ) rc = SQLITE_NOMEM;
  if( rc!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return rc==SQLITE_NOMEM ? rc : SQLITE_CORRUPT;
  }
  *pzOut = sqlite3_str_finish(pStr);
  if( !*pzOut ) *pzOut = sqlite3_mprintf("");
  return *pzOut ? SQLITE_OK : SQLITE_NOMEM;
}

int dlCoresMatch(const char *zA, const char *zB, int bStripUnique){
  char *a = 0, *b = 0;
  int rc, same = 0;
  rc = dlStripColumn(zA ? zA : "", bStripUnique, &a);
  if( rc==SQLITE_OK ) rc = dlStripColumn(zB ? zB : "", bStripUnique, &b);
  if( rc==SQLITE_OK && a && b ) same = schemaDefinitionsEquivalent(a, b);
  sqlite3_free(a);
  sqlite3_free(b);
  return rc==SQLITE_OK ? same : -rc;
}

typedef struct DlPiece DlPiece;
struct DlPiece {
  const char *z;
  int n;
  int kind; /* 0 column, 1 drop (check/fk), 2 other table constraint */
};

static int dlSegmentKind(const char *z, int n){
  const char *p = z, *e = z + n;
  int type, k, t2, n2;
  k = dlNext(&p, e, &type);
  if( k<=0 ) return 0;
  if( type==TK_CHECK || type==TK_FOREIGN ) return 1;
  if( type==TK_PRIMARY || type==TK_UNIQUE ) return 2;
  if( type==TK_CONSTRAINT ){
    p += k;
    k = dlNext(&p, e, &type);
    if( k<=0 ) return 2;
    p += k;
    n2 = dlNext(&p, e, &t2);
    if( n2<=0 ) return 2;
    if( t2==TK_CHECK || t2==TK_FOREIGN ) return 1;
    return 2;
  }
  return 0;
}

static int dlPushPiece(DlPiece **pp, int *pn, int *pAlloc,
                          const char *z, int n){
  while( n>0 && isspace((unsigned char)*z) ){ z++; n--; }
  while( n>0 && isspace((unsigned char)z[n-1]) ) n--;
  if( n<=0 ) return SQLITE_OK;
  if( DOLTLITE_GROW_ARRAY(pp, pAlloc, *pn+1, 8)!=SQLITE_OK ) return SQLITE_NOMEM;
  (*pp)[*pn].z = z;
  (*pp)[*pn].n = n;
  (*pp)[*pn].kind = dlSegmentKind(z, n);
  (*pn)++;
  return SQLITE_OK;
}

static int dlParsePieces(
  const char *zSql, const char **pzHead, int *pnHead,
  DlPiece **pp, int *pn, const char **pzTail
){
  const char *q, *end, *seg;
  int depth = 0, nAlloc = 0, rc = SQLITE_OK;
  *pzHead = zSql;
  *pnHead = 0;
  *pp = 0;
  *pn = 0;
  *pzTail = 0;
  if( !zSql ) return SQLITE_CORRUPT;
  q = zSql;
  end = zSql + strlen(zSql);
  while( q<end ){
    int type, n = sqlite3GetToken((const u8*)q, &type);
    if( n<=0 || type==TK_ILLEGAL ) return SQLITE_CORRUPT;
    if( type==TK_LP ){
      *pnHead = (int)((q + n) - zSql);
      q += n;
      depth = 1;
      break;
    }
    q += n;
  }
  if( depth==0 ) return SQLITE_CORRUPT;
  seg = q;
  while( q<end && depth ){
    int type, n = sqlite3GetToken((const u8*)q, &type);
    if( n<=0 || type==TK_ILLEGAL ){ rc = SQLITE_CORRUPT; break; }
    if( type==TK_LP ){
      depth++;
    }else if( type==TK_RP ){
      depth--;
      if( depth==0 ){
        rc = dlPushPiece(pp, pn, &nAlloc, seg, (int)(q - seg));
        *pzTail = q;
        break;
      }
    }else if( type==TK_COMMA && depth==1 ){
      rc = dlPushPiece(pp, pn, &nAlloc, seg, (int)(q - seg));
      if( rc!=SQLITE_OK ) break;
      seg = q + n;
    }
    q += n;
  }
  if( rc==SQLITE_OK && depth!=0 ) rc = SQLITE_CORRUPT;
  if( rc!=SQLITE_OK ){
    sqlite3_free(*pp);
    *pp = 0;
    *pn = 0;
  }
  return rc;
}

int dlEndsWithLineComment(const char *z, int n){
  const char *p = z;
  const char *e = z + n;
  int lastLineComment = 0;
  while( p<e ){
    int type, k = (int)sqlite3GetToken((const u8*)p, &type);
    if( k<=0 ) break;
    if( p+k>e ) k = (int)(e - p);
    if( type==TK_COMMENT && k>=2 && p[0]=='-' && p[1]=='-' ){
      lastLineComment = 1;
    }else{
      lastLineComment = 0;
    }
    p += k;
  }
  return lastLineComment;
}

static int dlNeutralSql(const char *zSql, char **pzOut){
  DlPiece *a = 0;
  const char *zHead = 0, *zTail = 0;
  sqlite3_str *pStr;
  int nHead = 0, n = 0, i, rc, nKept = 0;
  *pzOut = 0;
  rc = dlParsePieces(zSql, &zHead, &nHead, &a, &n, &zTail);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(0);
  if( !pStr ){ sqlite3_free(a); return SQLITE_NOMEM; }
  sqlite3_str_append(pStr, zHead, nHead);
  for(i=0; i<n && rc==SQLITE_OK; i++){
    char *zPiece = 0, *zCol = 0;
    if( a[i].kind==1 ) continue;
    if( nKept ) sqlite3_str_appendchar(pStr, 1, ',');
    nKept++;
    if( a[i].kind==2 ){
      sqlite3_str_append(pStr, a[i].z, a[i].n);
      if( dlEndsWithLineComment(a[i].z, a[i].n) ){
        sqlite3_str_appendchar(pStr, 1, '\n');
      }
      continue;
    }
    zPiece = sqlite3_mprintf("%.*s", a[i].n, a[i].z);
    if( !zPiece ){ rc = SQLITE_NOMEM; break; }
    rc = dlStripColumn(zPiece, 0, &zCol);
    sqlite3_free(zPiece);
    if( rc!=SQLITE_OK ) break;
    sqlite3_str_appendall(pStr, zCol ? zCol : "");
    sqlite3_free(zCol);
  }
  if( rc==SQLITE_OK && zTail ) sqlite3_str_appendall(pStr, zTail);
  sqlite3_free(a);
  if( rc==SQLITE_OK && sqlite3_str_errcode(pStr) ) rc = SQLITE_NOMEM;
  if( rc!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return rc==SQLITE_NOMEM ? rc : SQLITE_CORRUPT;
  }
  *pzOut = sqlite3_str_finish(pStr);
  if( !*pzOut ) *pzOut = sqlite3_mprintf("");
  return *pzOut ? SQLITE_OK : SQLITE_NOMEM;
}

int dlNeutralSame(const char *zA, const char *zB, int *pb){
  char *a = 0, *b = 0;
  int rc;
  *pb = 0;
  rc = dlNeutralSql(zA, &a);
  if( rc==SQLITE_OK ) rc = dlNeutralSql(zB, &b);
  if( rc==SQLITE_OK && a && b ) *pb = schemaDefinitionsEquivalent(a, b);
  sqlite3_free(a);
  sqlite3_free(b);
  return rc;
}

static char *dlTokName(const char *z, int n){
  char *s = sqlite3_mprintf("%.*s", n, z);
  int i;
  if( !s ) return 0;
  sqlite3Dequote(s);
  for(i=0; s[i]; i++) s[i] = (char)tolower((unsigned char)s[i]);
  return s;
}

static char *dlPieceName(const char *z, int n){
  const char *p = z, *e = z + n;
  int type, k = dlNext(&p, e, &type);
  if( k<=0 ) return 0;
  return dlTokName(p, k);
}

static int dlHasName(char **az, int n, const char *z){
  int i;
  if( !z ) return 0;
  for(i=0; i<n; i++){
    if( az[i] && sqlite3_stricmp(az[i], z)==0 ) return 1;
  }
  return 0;
}

static int dlAddName(char ***paz, int *pn, int *pAlloc, const char *z){
  char *c;
  int rc;
  if( !z || !z[0] || dlHasName(*paz, *pn, z) ) return SQLITE_OK;
  rc = DOLTLITE_GROW_ARRAY(paz, pAlloc, *pn+1, 4);
  if( rc!=SQLITE_OK ) return rc;
  c = sqlite3_mprintf("%s", z);
  if( !c ) return SQLITE_NOMEM;
  (*paz)[(*pn)++] = c;
  return SQLITE_OK;
}

static void dlRemoveName(char **az, int *pn, const char *z){
  int i;
  for(i=0; i<*pn; i++){
    if( az[i] && sqlite3_stricmp(az[i], z)==0 ){
      sqlite3_free(az[i]);
      memmove(az+i, az+i+1, (size_t)(*pn-i-1)*sizeof(char*));
      (*pn)--;
      return;
    }
  }
}

void dlFreeNames(char **az, int n){
  int i;
  for(i=0; i<n; i++) sqlite3_free(az[i]);
  sqlite3_free(az);
}

int dlMergedNames(
  ParsedColumn *aAnc, int nAnc,
  ParsedColumn *aWin, int nWin,
  ParsedColumn *aOth, int nOth,
  char ***paz, int *pn
){
  int i, nAlloc = 0, rc = SQLITE_OK;
  *paz = 0;
  *pn = 0;
  for(i=0; i<nWin && rc==SQLITE_OK; i++){
    rc = dlAddName(paz, pn, &nAlloc, aWin[i].zName);
  }
  for(i=0; i<nOth && rc==SQLITE_OK; i++){
    if( parsedColumnIndexByName(aAnc, nAnc, aOth[i].zName)>=0 ) continue;
    if( parsedColumnIndexByName(aWin, nWin, aOth[i].zName)>=0 ) continue;
    rc = dlAddName(paz, pn, &nAlloc, aOth[i].zName);
  }
  for(i=0; i<nAnc && rc==SQLITE_OK; i++){
    if( parsedColumnIndexByName(aWin, nWin, aAnc[i].zName)<0 ) continue;
    if( parsedColumnIndexByName(aOth, nOth, aAnc[i].zName)>=0 ) continue;
    if( columnRenamedAt(aOth, nOth, aAnc, nAnc, i, aWin, nWin) ){
      dlRemoveName(*paz, pn, aAnc[i].zName);
      if( i<nOth ) rc = dlAddName(paz, pn, &nAlloc, aOth[i].zName);
    }else{
      dlRemoveName(*paz, pn, aAnc[i].zName);
    }
  }
  return rc;
}

int dlUnionCols(
  ParsedColumn *a, int na, ParsedColumn *b, int nb, ParsedColumn *c, int nc,
  ParsedColumn **pp, int *pn
){
  int n = na + nb + nc, i, k = 0;
  ParsedColumn *u;
  *pp = 0;
  *pn = 0;
  if( n<=0 ) return SQLITE_OK;
  u = sqlite3_malloc(sizeof(ParsedColumn) * n);
  if( !u ) return SQLITE_NOMEM;
  memset(u, 0, sizeof(ParsedColumn) * n);
  for(i=0; i<na; i++) u[k++].zName = a[i].zName;
  for(i=0; i<nb; i++) u[k++].zName = b[i].zName;
  for(i=0; i<nc; i++) u[k++].zName = c[i].zName;
  *pp = u;
  *pn = k;
  return SQLITE_OK;
}

/* 0 every noted column is already in the winning CREATE.
** 1 every noted column survives, but one arrives via ADD COLUMN.
** 2 a noted column is not in the merged set. */
int dlRefClass(
  const char *zCols, char **azMerged, int nMerged,
  ParsedColumn *aWin, int nWin
){
  const char *p;
  int pending = 0;
  if( !zCols || !zCols[0] ) return 0;
  for(p=zCols; *p; ){
    const char *e = strchr(p, '\n');
    int n = e ? (int)(e-p) : (int)strlen(p);
    char *z = sqlite3_mprintf("%.*s", n, p);
    int inWin;
    if( !z ) return -SQLITE_NOMEM;
    if( !dlHasName(azMerged, nMerged, z) ){
      sqlite3_free(z);
      return 2;
    }
    inWin = parsedColumnIndexByName(aWin, nWin, z)>=0;
    sqlite3_free(z);
    if( !inWin ) pending = 1;
    if( !e ) break;
    p = e + 1;
  }
  return pending ? 1 : 0;
}
/* First occurrence of zRaw starting and ending on token boundaries, so a
** copy inside a string literal or identifier never matches. */
const char *dlFindClause(const char *zSql, const char *zRaw){
  const char *p;
  int nRaw;
  if( !zSql || !zRaw || !zRaw[0] ) return 0;
  nRaw = (int)strlen(zRaw);
  for(p=zSql; *p; ){
    int type, n = sqlite3GetToken((const u8*)p, &type);
    if( n<=0 ) return 0;
    if( type!=TK_SPACE && type!=TK_COMMENT && strncmp(p, zRaw, nRaw)==0 ){
      const char *q = p;
      while( q<p+nRaw ){
        int t2, m = sqlite3GetToken((const u8*)q, &t2);
        if( m<=0 ) break;
        q += m;
      }
      if( q==p+nRaw ) return p;
    }
    p += n;
  }
  return 0;
}

int dlCutSpan(char **pzSql, const char *hit, const char *end){
  char *zSql, *zNew;
  const char *p, *prevPos = 0, *start = hit;
  int prevType = 0;
  if( !pzSql || !*pzSql || !hit || !end || hit>end ) return SQLITE_OK;
  zSql = *pzSql;
  for(p=zSql; p<hit; ){
    int type, n = (int)sqlite3GetToken((const u8*)p, &type);
    if( n<=0 || p+n>hit ) break;
    if( type!=TK_SPACE && type!=TK_COMMENT ){
      prevPos = p;
      prevType = type;
    }
    p += n;
  }
  if( prevPos && prevType==TK_COMMA ){
    start = prevPos;
  }else if( prevPos && prevType==TK_LP ){
    const char *q = end;
    while( *q ){
      int type, n = (int)sqlite3GetToken((const u8*)q, &type);
      if( n<=0 ) break;
      if( type==TK_SPACE || type==TK_COMMENT ){
        q += n;
        continue;
      }
      if( type==TK_COMMA ){
        end = q + n;
      }
      break;
    }
  }
  zNew = sqlite3_mprintf("%.*s%s", (int)(start-zSql), zSql, end);
  if( !zNew ) return SQLITE_NOMEM;
  sqlite3_free(zSql);
  *pzSql = zNew;
  return SQLITE_OK;
}

int dlCutRaw(char **pzSql, const char *zRaw){
  const char *hit;
  if( !pzSql || !*pzSql || !zRaw || !zRaw[0] ) return SQLITE_OK;
  hit = dlFindClause(*pzSql, zRaw);
  if( !hit ) return SQLITE_OK;
  return dlCutSpan(pzSql, hit, hit + strlen(zRaw));
}

int dlRewriteColumns(
  const char *zSql, char **azName, char **azDef, int nRep,
  char **pzOut, int *pChanged
){
  DlPiece *a = 0;
  const char *zHead = 0, *zTail = 0;
  sqlite3_str *pStr;
  int nHead = 0, n = 0, i, rc, nKept = 0;
  *pzOut = 0;
  *pChanged = 0;
  rc = dlParsePieces(zSql, &zHead, &nHead, &a, &n, &zTail);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(0);
  if( !pStr ){ sqlite3_free(a); return SQLITE_NOMEM; }
  sqlite3_str_append(pStr, zHead, nHead);
  for(i=0; i<n && rc==SQLITE_OK; i++){
    char *zName = 0;
    const char *zEmit = a[i].z;
    int nEmit = a[i].n;
    int r;
    if( a[i].kind==0 && nRep>0 ){
      zName = dlPieceName(a[i].z, a[i].n);
      if( !zName ){ rc = SQLITE_NOMEM; break; }
      for(r=0; r<nRep; r++){
        if( azName[r] && sqlite3_stricmp(azName[r], zName)==0 ){
          zEmit = azDef ? azDef[r] : 0;
          nEmit = zEmit ? (int)strlen(zEmit) : 0;
          *pChanged = 1;
          break;
        }
      }
    }
    sqlite3_free(zName);
    if( !zEmit ) continue;
    if( nKept ) sqlite3_str_appendchar(pStr, 1, ',');
    nKept++;
    sqlite3_str_append(pStr, zEmit, nEmit);
    if( dlEndsWithLineComment(zEmit, nEmit) ){
      sqlite3_str_appendchar(pStr, 1, '\n');
    }
  }
  if( rc==SQLITE_OK && zTail ) sqlite3_str_appendall(pStr, zTail);
  sqlite3_free(a);
  if( rc==SQLITE_OK && sqlite3_str_errcode(pStr) ) rc = SQLITE_NOMEM;
  if( rc!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return rc==SQLITE_NOMEM ? rc : SQLITE_CORRUPT;
  }
  *pzOut = sqlite3_str_finish(pStr);
  if( !*pzOut ) return SQLITE_NOMEM;
  return SQLITE_OK;
}

int dlDeferRaw(SchemaMergeAction *a, int n, const char *zTable,
                      const char *zRaw){
  int i, hit = -1, nHave;
  char **az;
  char *zCopy;
  if( !a || !zTable || !zRaw || !zRaw[0] ) return SQLITE_OK;
  for(i=0; i<n; i++){
    if( !a[i].zTableName || sqlite3_stricmp(a[i].zTableName, zTable)!=0
     || a[i].nCreateIndexes ){
      continue;
    }
    if( !a[i].zRenameTable ){ hit = i; break; }
    if( hit<0 ) hit = i;
  }
  if( hit<0 ) return SQLITE_OK;
  for(i=0; i<a[hit].nClauses; i++){
    if( a[hit].azClauses[i] && strcmp(a[hit].azClauses[i], zRaw)==0 ){
      return SQLITE_OK;
    }
  }
  nHave = a[hit].nClauses;
  az = sqlite3_realloc(a[hit].azClauses, (nHave+1)*(int)sizeof(char*));
  if( !az ) return SQLITE_NOMEM;
  a[hit].azClauses = az;
  zCopy = sqlite3_mprintf("%s", zRaw);
  if( !zCopy ) return SQLITE_NOMEM;
  az[nHave] = zCopy;
  a[hit].nClauses = nHave + 1;
  return SQLITE_OK;
}

void dlFksFree(DlFk *a, int n){
  int i;
  if( !a ) return;
  for(i=0; i<n; i++){
    sqlite3_free(a[i].zName);
    sqlite3_free(a[i].zRaw);
    sqlite3_free(a[i].zCols);
  }
  sqlite3_free(a);
}

static int dlFkAddCol(DlFk *p, const char *z, int n){
  char *zName = dlTokName(z, n);
  char *zNew;
  if( !zName ) return SQLITE_NOMEM;
  if( !zName[0] || dlColsContain(p->zCols, zName) ){
    sqlite3_free(zName);
    return SQLITE_OK;
  }
  zNew = sqlite3_mprintf("%s%s%s", p->zCols ? p->zCols : "",
                         p->zCols ? "\n" : "", zName);
  sqlite3_free(zName);
  if( !zNew ) return SQLITE_NOMEM;
  sqlite3_free(p->zCols);
  p->zCols = zNew;
  return SQLITE_OK;
}

static int dlFillFk(const char *z, int n, DlFk *p){
  const char *q = z, *e = z + n, *zName = 0;
  int type, k, nName = 0, depth, rc;
  memset(p, 0, sizeof(*p));
  p->zRaw = sqlite3_mprintf("%.*s", n, z);
  if( !p->zRaw ) return SQLITE_NOMEM;
  k = dlNext(&q, e, &type);
  if( k>0 && type==TK_CONSTRAINT ){
    q += k;
    k = dlNext(&q, e, &type);
    if( k<=0 ) return SQLITE_CORRUPT;
    zName = q;
    nName = k;
    q += k;
  }
  if( zName ){
    p->zName = dlTokName(zName, nName);
    if( !p->zName ) return SQLITE_NOMEM;
    if( !p->zName[0] ){ sqlite3_free(p->zName); p->zName = 0; }
  }
  while( (k = dlNext(&q, e, &type))>0 ){
    if( type==TK_FOREIGN ) break;
    q += k;
  }
  if( k<=0 ) return SQLITE_CORRUPT;
  q += k;
  k = dlNext(&q, e, &type);
  if( k<=0 ) return SQLITE_CORRUPT;
  q += k;
  k = dlNext(&q, e, &type);
  if( k<=0 || type!=TK_LP ) return SQLITE_CORRUPT;
  q += k;
  depth = 1;
  while( depth>0 ){
    const char *tok;
    k = dlNext(&q, e, &type);
    if( k<=0 ) return SQLITE_CORRUPT;
    tok = q;
    q += k;
    if( type==TK_LP ) depth++;
    else if( type==TK_RP ) depth--;
    else if( depth==1 && type!=TK_COMMA ){
      rc = dlFkAddCol(p, tok, k);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

int dlCollectFks(const char *zSql, DlFk **pp, int *pn){
  DlPiece *a = 0;
  const char *zHead = 0, *zTail = 0;
  int nHead = 0, n = 0, i, nAlloc = 0, rc;
  *pp = 0;
  *pn = 0;
  rc = dlParsePieces(zSql, &zHead, &nHead, &a, &n, &zTail);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<n && rc==SQLITE_OK; i++){
    DlFk fk;
    if( a[i].kind!=1 || dlSegmentKind(a[i].z, a[i].n)!=1 ) continue;
    if( dlSegmentKind(a[i].z, a[i].n)==1 ){
      const char *p = a[i].z, *e = a[i].z + a[i].n;
      int type, k, t2, n2, isFk = 0;
      k = dlNext(&p, e, &type);
      if( k>0 && type==TK_FOREIGN ) isFk = 1;
      if( k>0 && type==TK_CONSTRAINT ){
        p += k;
        k = dlNext(&p, e, &type);
        if( k>0 ){
          p += k;
          n2 = dlNext(&p, e, &t2);
          if( n2>0 && t2==TK_FOREIGN ) isFk = 1;
        }
      }
      if( !isFk ) continue;
    }
    rc = dlFillFk(a[i].z, a[i].n, &fk);
    if( rc!=SQLITE_OK ){
      sqlite3_free(fk.zName);
      sqlite3_free(fk.zRaw);
      sqlite3_free(fk.zCols);
      if( rc==SQLITE_CORRUPT ) rc = SQLITE_OK;
      break;
    }
    rc = DOLTLITE_GROW_ARRAY(pp, &nAlloc, *pn+1, 4);
    if( rc!=SQLITE_OK ){
      sqlite3_free(fk.zName);
      sqlite3_free(fk.zRaw);
      sqlite3_free(fk.zCols);
      break;
    }
    (*pp)[(*pn)++] = fk;
  }
  sqlite3_free(a);
  if( rc!=SQLITE_OK ){
    dlFksFree(*pp, *pn);
    *pp = 0;
    *pn = 0;
  }
  return rc;
}

int dlFkSame(const DlFk *a, const DlFk *b){
  if( !a->zRaw || !b->zRaw ) return 0;
  return schemaDefinitionsEquivalent(a->zRaw, b->zRaw);
}

/* Same constraint: a shared name, or the same child columns. */
int dlFkCorresponds(const DlFk *a, const DlFk *b){
  if( !a || !b ) return 0;
  if( a->zName && b->zName && sqlite3_stricmp(a->zName, b->zName)==0 ){
    return 1;
  }
  if( a->zCols && b->zCols && strcmp(a->zCols, b->zCols)==0 ) return 1;
  return 0;
}

int dlPushRaw(char ***paz, int *pn, int *pAlloc, const char *z){
  char *c;
  int rc, i;
  if( !z ) return SQLITE_OK;
  for(i=0; i<*pn; i++){
    if( (*paz)[i] && strcmp((*paz)[i], z)==0 ) return SQLITE_OK;
  }
  rc = DOLTLITE_GROW_ARRAY(paz, pAlloc, *pn+1, 4);
  if( rc!=SQLITE_OK ) return rc;
  c = sqlite3_mprintf("%s", z);
  if( !c ) return SQLITE_NOMEM;
  (*paz)[(*pn)++] = c;
  return SQLITE_OK;
}

void dlFreeRaws(char **az, int n){
  int i;
  for(i=0; i<n; i++) sqlite3_free(az[i]);
  sqlite3_free(az);
}
#endif
