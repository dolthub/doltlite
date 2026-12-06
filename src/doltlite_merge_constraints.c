#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_constraints_int.h"
#include "vdbeInt.h"

void doltliteMergeAppendJsonString(sqlite3_str *pJson, const char *z){
  sqlite3_str_appendchar(pJson, 1, '"');
  for(; z && *z; z++){
    unsigned char c = (unsigned char)*z;
    if( c=='"' || c=='\\' ){
      sqlite3_str_appendchar(pJson, 1, '\\');
      sqlite3_str_appendchar(pJson, 1, c);
    }else if( c<0x20 ){
      sqlite3_str_appendf(pJson, "\\u%04x", c);
    }else{
      sqlite3_str_appendchar(pJson, 1, c);
    }
  }
  sqlite3_str_appendchar(pJson, 1, '"');
}

static int copyCursorRow(
  ProllyCursor *pCur,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  const u8 *pKey = 0, *pVal = 0;
  int nKey = 0, nVal = 0;
  int rc;

  *ppKey = 0; *pnKey = 0;
  *ppVal = 0; *pnVal = 0;

  prollyCursorKey(pCur, &pKey, &nKey);
  rc = prollyCursorValueFull(pCur, &pVal, &nVal);
  if( rc!=SQLITE_OK ) return rc;
  if( pKey && nKey>0 ){
    *ppKey = sqlite3_malloc(nKey);
    if( !*ppKey ) return SQLITE_NOMEM;
    memcpy(*ppKey, pKey, nKey);
    *pnKey = nKey;
  }
  if( pVal && nVal>0 ){
    *ppVal = sqlite3_malloc(nVal);
    if( !*ppVal ){
      sqlite3_free(*ppKey);
      *ppKey = 0; *pnKey = 0;
      return SQLITE_NOMEM;
    }
    memcpy(*ppVal, pVal, nVal);
    *pnVal = nVal;
  }
  return SQLITE_OK;
}

static int fetchRowAtCursor(
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  u8 flags,
  int bIntKey,
  i64 iKey,
  const u8 *pBlob, int nBlob,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  ProllyCursor cur;
  int res, rc;

  *ppKey = 0; *pnKey = 0;
  *ppVal = 0; *pnVal = 0;

  if( prollyHashIsEmpty(pRoot) ) return SQLITE_NOTFOUND;

  prollyCursorInit(&cur, cs, pCache, pRoot, flags);
  rc = bIntKey
      ? prollyCursorSeekInt(&cur, iKey, &res)
      : prollyCursorSeekBlob(&cur, pBlob, nBlob, &res);
  if( rc!=SQLITE_OK || res!=0 ){
    prollyCursorClose(&cur);
    return rc!=SQLITE_OK ? rc : SQLITE_NOTFOUND;
  }
  rc = copyCursorRow(&cur, ppKey, pnKey, ppVal, pnVal);
  prollyCursorClose(&cur);
  return rc;
}



int catalogTableChanged(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  const char *zTable
){
  return doltliteTableEntryDiffers(
      doltliteFindTableByNameNoCase(aAnc, nAnc, zTable),
      doltliteFindTableByNameNoCase(aCur, nCur, zTable));
}

static int catalogTableSchemaMatches(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  const char *zTable
){
  struct TableEntry *pA = doltliteFindTableByNameNoCase(aAnc, nAnc, zTable);
  struct TableEntry *pC = doltliteFindTableByNameNoCase(aCur, nCur, zTable);
  if( !pA || !pC || pA->flags!=pC->flags ) return 0;
  return prollyHashCompare(&pA->schemaHash, &pC->schemaHash)==0;
}

typedef struct SavedTableFlags SavedTableFlags;
struct SavedTableFlags {
  const char *zDb;
  const char *zTable;
  u32 savedStrict;
  int nCol;
  u8 aSmall[32];
  u8 *aNotNull;
};

static int saveAndClearTableFlags(
  sqlite3 *db,
  const char *zDb,
  const char *zTable,
  Table *pSkip,
  SavedTableFlags *pOut
){
  Table *pTab;
  int i;

  memset(pOut, 0, sizeof(*pOut));
  if( !zTable ) return SQLITE_OK;
  pTab = sqlite3FindTable(db, zTable, zDb);
  if( !pTab || pTab==pSkip ) return SQLITE_OK;

  pOut->zDb = zDb;
  pOut->zTable = zTable;
  pOut->savedStrict = pTab->tabFlags & TF_Strict;
  if( pTab->aCol && pTab->nCol>0 ){
    if( pTab->nCol<=(int)sizeof(pOut->aSmall) ){
      pOut->aNotNull = pOut->aSmall;
    }else{
      pOut->aNotNull = sqlite3_malloc64((u64)pTab->nCol);
      if( !pOut->aNotNull ){
        pOut->zTable = 0;
        pOut->savedStrict = 0;
        return SQLITE_NOMEM;
      }
    }
    pOut->nCol = pTab->nCol;
    for(i=0; i<pTab->nCol; i++){
      pOut->aNotNull[i] = (u8)pTab->aCol[i].notNull;
      pTab->aCol[i].notNull = 0;
    }
  }
  if( pOut->savedStrict ) pTab->tabFlags &= ~TF_Strict;
  return SQLITE_OK;
}

static void restoreTableFlags(sqlite3 *db, SavedTableFlags *pSaved){
  if( pSaved->zTable ){
    Table *pTab = sqlite3FindTable(db, pSaved->zTable, pSaved->zDb);
    if( pTab ){
      if( pSaved->savedStrict ) pTab->tabFlags |= pSaved->savedStrict;
      if( pSaved->aNotNull && pTab->aCol && pTab->nCol==pSaved->nCol ){
        int i;
        for(i=0; i<pSaved->nCol; i++){
          pTab->aCol[i].notNull = pSaved->aNotNull[i];
        }
      }
    }
  }
  if( pSaved->aNotNull && pSaved->aNotNull!=pSaved->aSmall ){
    sqlite3_free(pSaved->aNotNull);
  }
  pSaved->aNotNull = 0;
  pSaved->nCol = 0;
  pSaved->savedStrict = 0;
  pSaved->zTable = 0;
}

int mergeConstraintPrepareNoStrict(
  sqlite3 *db,
  const char *zTable1,
  const char *zSchema2,
  const char *zTable2,
  const char *zSql,
  int bStoredSql,
  sqlite3_stmt **ppStmt
){
  const char *zDb2 = zSchema2 ? zSchema2 : "main";
  Table *pTab1 = zTable1 ? sqlite3FindTable(db, zTable1, "main") : 0;
  SavedTableFlags saved1, saved2;
  int rc;

  memset(&saved1, 0, sizeof(saved1));
  memset(&saved2, 0, sizeof(saved2));
  if( !zSql ) return SQLITE_NOMEM;
  rc = saveAndClearTableFlags(db, "main", zTable1, 0, &saved1);
  if( rc==SQLITE_OK ){
    rc = saveAndClearTableFlags(db, zDb2, zTable2, pTab1, &saved2);
  }
  if( rc==SQLITE_OK ){
    if( bStoredSql ){
      rc = doltlitePrepareStoredSql(db, zSql, ppStmt);
    }else{
      rc = sqlite3_prepare_v2(db, zSql, -1, ppStmt, 0);
    }
  }
  restoreTableFlags(db, &saved2);
  restoreTableFlags(db, &saved1);
  return rc;
}


static int cvTableAllowed(
  const char *zTable,
  const char **azTables,
  int nTables
){
  if( !zTable ) return 0;
  if( nTables<=0 || !azTables ) return 1;
  return doltliteNameInListNoCase((char *const *)azTables, nTables, zTable);
}

static int loadAncestorAndCurrentCatalogs(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  struct TableEntry **paAnc, int *pnAnc,
  struct TableEntry **paCur, int *pnCur,
  ProllyHash *pCurHash
){
  ProllyHash curHash;
  int rc;

  *paAnc = 0;
  *pnAnc = 0;
  *paCur = 0;
  *pnCur = 0;
  if( pCurHash ) memset(pCurHash, 0, sizeof(*pCurHash));

  if( pAncCatHash && !prollyHashIsEmpty(pAncCatHash) ){
    rc = doltliteLoadCatalog(db, pAncCatHash, paAnc, pnAnc, 0);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = doltliteFlushCatalogToHash(db, &curHash);
  if( rc==SQLITE_OK ){
    rc = doltliteLoadCatalog(db, &curHash, paCur, pnCur, 0);
  }
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(*paAnc, *pnAnc);
    *paAnc = 0;
    *pnAnc = 0;
    return rc;
  }
  if( pCurHash ) *pCurHash = curHash;
  return rc;
}

static int walkMergeUserTablesCore(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  const char **azTables,
  int nTables,
  int skipUnchanged,
  int wantSql,
  MergeUserTableWalk xWalk,
  void *pCtx,
  char ***pazDropped,
  int *pnDropped
){
  sqlite3_stmt *pTbls = 0;
  struct TableEntry *aAnc = 0, *aCur = 0;
  SchemaEntry *aAncSchema = 0, *aCurSchema = 0;
  int nAnc = 0, nCur = 0, nAncSchema = 0, nCurSchema = 0;
  ProllyHash curHash;
  int rc, stepRc = SQLITE_DONE;

  if( pazDropped ) *pazDropped = 0;
  if( pnDropped ) *pnDropped = 0;

  rc = loadAncestorAndCurrentCatalogs(db, pAncCatHash, &aAnc, &nAnc,
                                      &aCur, &nCur, &curHash);
  if( rc!=SQLITE_OK ) return rc;

  if( skipUnchanged && pAncCatHash && !prollyHashIsEmpty(pAncCatHash) ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    if( !cs || !pCache ){
      rc = SQLITE_ERROR;
    }else{
      rc = loadSchemaFromCatalog(db, cs, pCache, pAncCatHash,
                                 &aAncSchema, &nAncSchema);
      if( rc==SQLITE_OK ){
        rc = loadSchemaFromCatalog(db, cs, pCache, &curHash,
                                   &aCurSchema, &nCurSchema);
      }
    }
    if( rc!=SQLITE_OK ) goto walk_done;
  }

  rc = sqlite3_prepare_v2(db,
      wantSql ? "SELECT name, sql" MERGE_USER_TABLES_FROM
              : "SELECT name" MERGE_USER_TABLES_FROM,
      -1, &pTbls, 0);
  if( rc!=SQLITE_OK ) goto walk_done;

  while( (stepRc = sqlite3_step(pTbls))==SQLITE_ROW ){
    const char *zTableRaw = (const char*)sqlite3_column_text(pTbls, 0);
    const char *zSqlRaw = wantSql ? (const char*)sqlite3_column_text(pTbls, 1) : 0;
    char *zTable, *zSql = 0;

    if( !zTableRaw || (wantSql && !zSqlRaw) ) continue;
    zTable = sqlite3_mprintf("%s", zTableRaw);
    if( !zTable ){ rc = SQLITE_NOMEM; break; }
    if( wantSql ){
      zSql = sqlite3_mprintf("%s", zSqlRaw);
      if( !zSql ){ sqlite3_free(zTable); rc = SQLITE_NOMEM; break; }
    }
    if( cvTableAllowed(zTable, azTables, nTables)
     && (!skipUnchanged
         || catalogTableChanged(aAnc, nAnc, aCur, nCur, zTable)
         || doltliteIndexSchemaRowsDifferForTable(
                aAncSchema, nAncSchema, aCurSchema, nCurSchema, zTable)) ){
      rc = xWalk(db, zTable, zSql, aAnc, nAnc, aCur, nCur, pCtx);
    }
    sqlite3_free(zTable);
    sqlite3_free(zSql);
    if( rc!=SQLITE_OK ) break;
  }
  if( rc==SQLITE_OK && stepRc!=SQLITE_DONE && stepRc!=SQLITE_ROW ){
    rc = stepRc;
  }
  rc = finishConstraintStmt(pTbls, rc);
  if( rc==SQLITE_OK && pazDropped && pnDropped ){
    int i, nDropAlloc = 0;
    for(i=0; rc==SQLITE_OK && i<nAnc; i++){
      const char *zName = aAnc[i].zName;
      if( !zName
       || sqlite3_strnicmp(zName, "sqlite_", 7)==0
       || sqlite3_strnicmp(zName, "dolt_", 5)==0 ){
        continue;
      }
      if( doltliteFindTableByNameNoCase(aCur, nCur, zName) ) continue;
      rc = doltliteAppendUniqueName(pazDropped, pnDropped, &nDropAlloc, zName);
    }
    if( rc!=SQLITE_OK ){
      doltliteFreeStringArray(*pazDropped, *pnDropped);
      *pazDropped = 0;
      *pnDropped = 0;
    }
  }
walk_done:
  freeSchemaEntries(aAncSchema, nAncSchema);
  freeSchemaEntries(aCurSchema, nCurSchema);
  doltliteFreeCatalog(aAnc, nAnc);
  doltliteFreeCatalog(aCur, nCur);
  setConstraintError(db, pzErrMsg, rc);
  return rc;
}

int walkMergeUserTables(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  const char **azTables,
  int nTables,
  int skipUnchanged,
  int wantSql,
  MergeUserTableWalk xWalk,
  void *pCtx
){
  return walkMergeUserTablesCore(db, pAncCatHash, pzErrMsg, azTables, nTables,
                                 skipUnchanged, wantSql, xWalk, pCtx, 0, 0);
}

typedef struct CollectChangedCtx CollectChangedCtx;
struct CollectChangedCtx {
  char **az;
  int n;
  int nAlloc;
};

static int collectChangedTableWalk(
  sqlite3 *db,
  const char *zTable,
  const char *zSql,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  void *pCtx
){
  CollectChangedCtx *p = (CollectChangedCtx*)pCtx;
  (void)db; (void)zSql; (void)aAnc; (void)nAnc; (void)aCur; (void)nCur;
  return doltliteAppendUniqueName(&p->az, &p->n, &p->nAlloc, zTable);
}

int doltliteCollectChangedUserTables(
  sqlite3 *db,
  const ProllyHash *pAncCat,
  char ***pazOut,
  int *pnOut,
  char ***pazDropped,
  int *pnDropped
){
  CollectChangedCtx ctx;
  int rc;
  memset(&ctx, 0, sizeof(ctx));
  *pazOut = 0;
  *pnOut = 0;
  *pazDropped = 0;
  *pnDropped = 0;
  rc = walkMergeUserTablesCore(db, pAncCat, 0, 0, 0, 1, 0,
                               collectChangedTableWalk, &ctx,
                               pazDropped, pnDropped);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(ctx.az, ctx.n);
    return rc;
  }
  *pazOut = ctx.az;
  *pnOut = ctx.n;
  return SQLITE_OK;
}

void freeMergePkInfo(MergePkInfo *pPk){
  if( !pPk ) return;
  doltliteFreeStringArray(pPk->azPk, pPk->nPk);
  sqlite3_free(pPk->zPkCols);
  memset(pPk, 0, sizeof(*pPk));
}

int finishConstraintStmt(sqlite3_stmt *pStmt, int rc){
  int finalizeRc = sqlite3_finalize(pStmt);
  return rc==SQLITE_OK ? finalizeRc : rc;
}

void setConstraintError(sqlite3 *db, char **pzErrMsg, int rc){
  if( rc!=SQLITE_OK && pzErrMsg && !*pzErrMsg ){
    const char *zErr = (sqlite3_errcode(db) & 0xff)==rc
        ? sqlite3_errmsg(db) : sqlite3_errstr(rc);
    *pzErrMsg = sqlite3_mprintf("%s", zErr);
  }
}

int loadMergePkInfo(sqlite3 *db, const char *zTable, MergePkInfo *pPk){
  sqlite3_stmt *pStmt = 0;
  sqlite3_str *pCols = 0;
  char *zQuery = 0;
  int rc;
  int stepRc;
  int nPk = 0;
  char **azPk = 0;
  int i;

  memset(pPk, 0, sizeof(*pPk));
  zQuery = sqlite3_mprintf("PRAGMA main.table_info(%Q)", zTable);
  if( !zQuery ) return SQLITE_NOMEM;
  rc = sqlite3_prepare_v2(db, zQuery, -1, &pStmt, 0);
  sqlite3_free(zQuery);
  if( rc!=SQLITE_OK ) return rc;

  while( (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
    int pk = sqlite3_column_int(pStmt, 5);
    if( pk>nPk ) nPk = pk;
  }
  if( stepRc!=SQLITE_DONE ){
    return finishConstraintStmt(pStmt, stepRc);
  }
  rc = sqlite3_reset(pStmt);
  if( rc!=SQLITE_OK ){
    return finishConstraintStmt(pStmt, rc);
  }
  if( nPk<=0 ){
    rc = finishConstraintStmt(pStmt, SQLITE_OK);
    return rc==SQLITE_OK ? SQLITE_NOTFOUND : rc;
  }

  azPk = sqlite3_malloc64((sqlite3_int64)nPk * sizeof(char*));
  if( !azPk ){
    return finishConstraintStmt(pStmt, SQLITE_NOMEM);
  }
  memset(azPk, 0, (size_t)nPk * sizeof(char*));

  while( (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zCol = (const char*)sqlite3_column_text(pStmt, 1);
    int pk = sqlite3_column_int(pStmt, 5);
    if( pk<=0 || pk>nPk ) continue;
    azPk[pk-1] = sqlite3_mprintf("%s", zCol ? zCol : "");
    if( !azPk[pk-1] ){
      rc = SQLITE_NOMEM;
      break;
    }
  }
  if( rc==SQLITE_OK && stepRc!=SQLITE_DONE ) rc = stepRc;
  rc = finishConstraintStmt(pStmt, rc);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azPk, nPk);
    return rc;
  }

  pCols = sqlite3_str_new(0);
  for(i=0; i<nPk; i++){
    if( !azPk[i] ){
      sqlite3_free(sqlite3_str_finish(pCols));
      doltliteFreeStringArray(azPk, nPk);
      return SQLITE_CORRUPT;
    }
    if( i>0 ) sqlite3_str_appendall(pCols, ", ");
    sqlite3_str_appendf(pCols, "\"%w\"", azPk[i]);
  }

  pPk->nPk = nPk;
  pPk->azPk = azPk;
  pPk->zPkCols = sqlite3_str_finish(pCols);
  if( !pPk->zPkCols ){
    freeMergePkInfo(pPk);
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

u8 *buildRecordFromStmtCols(
  sqlite3_stmt *pStmt,
  int iStart,
  int nField,
  int *pnOut
){
  DoltliteSerialValue *aMem = 0;
  u8 *pOut;
  int i;

  *pnOut = 0;
  if( nField<=0 ) return 0;

  aMem = sqlite3_malloc64((sqlite3_int64)nField * sizeof(DoltliteSerialValue));
  if( !aMem ) return 0;
  memset(aMem, 0, (size_t)nField * sizeof(DoltliteSerialValue));

  for(i=0; i<nField; i++){
    int iCol = iStart + i;
    int eType = sqlite3_column_type(pStmt, iCol);
    aMem[i].eType = eType;
    switch( eType ){
      case SQLITE_INTEGER:
        aMem[i].i = sqlite3_column_int64(pStmt, iCol);
        break;
      case SQLITE_FLOAT:
        aMem[i].r = sqlite3_column_double(pStmt, iCol);
        break;
      case SQLITE_BLOB:
        aMem[i].n = sqlite3_column_bytes(pStmt, iCol);
        aMem[i].p = sqlite3_column_blob(pStmt, iCol);
        break;
      case SQLITE_TEXT:
        aMem[i].p = sqlite3_column_text(pStmt, iCol);
        aMem[i].n = sqlite3_column_bytes(pStmt, iCol);
        break;
      case SQLITE_NULL:
      default:
        break;
    }
  }

  pOut = doltliteBuildRecord(aMem, nField, pnOut);
  sqlite3_free(aMem);
  return pOut;
}

static int recordPrefixEquals(
  const u8 *pLeft, int nLeft,
  const u8 *pRight, int nRight,
  int nField
){
  DoltliteRecordInfo a = {0}, b = {0};
  int i;

  if( nField<=0 ) return 1;
  if( doltliteParseRecordStrict(pLeft, nLeft, &a)!=SQLITE_OK ) return 0;
  if( doltliteParseRecordStrict(pRight, nRight, &b)!=SQLITE_OK ){
    doltliteRecordInfoClear(&a);
    return 0;
  }
  if( a.nField < nField || b.nField < nField ){
    doltliteRecordInfoClear(&a);
    doltliteRecordInfoClear(&b);
    return 0;
  }

  for(i=0; i<nField; i++){
    int nA = dlSerialTypeLen((u64)a.aType[i]);
    int nB = dlSerialTypeLen((u64)b.aType[i]);
    if( a.aType[i]==b.aType[i] && nA==nB
     && (nA==0 || memcmp(pLeft + a.aOffset[i], pRight + b.aOffset[i], (size_t)nA)==0) ){
      continue;
    }
    {
      DoltliteSerialValue vA, vB;
      int eq = 0;
      if( doltliteSerialValueFromField(pLeft, nLeft, &a, i, &vA)==SQLITE_OK
       && doltliteSerialValueFromField(pRight, nRight, &b, i, &vB)==SQLITE_OK ){
        if( vA.eType==SQLITE_INTEGER && vB.eType==SQLITE_INTEGER ){
          eq = (vA.i == vB.i);
        }else if( vA.eType==SQLITE_INTEGER && vB.eType==SQLITE_FLOAT ){
          eq = (sqlite3IntFloatCompare(vA.i, vB.r)==0);
        }else if( vA.eType==SQLITE_FLOAT && vB.eType==SQLITE_INTEGER ){
          eq = (sqlite3IntFloatCompare(vB.i, vA.r)==0);
        }else if( vA.eType==SQLITE_FLOAT && vB.eType==SQLITE_FLOAT ){
          eq = (vA.r == vB.r);
        }
      }
      if( !eq ){
        doltliteRecordInfoClear(&a);
        doltliteRecordInfoClear(&b);
        return 0;
      }
    }
  }
  doltliteRecordInfoClear(&a);
  doltliteRecordInfoClear(&b);
  return 1;
}

/* PK-equals-all-columns rows store an empty value; match the sort-key
** record instead or callers skip the check as "no such row". */
static int fetchRowByPkRecord(
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  u8 flags,
  sqlite3 *db,
  const char *zTable,
  const u8 *pPkRec, int nPkRec,
  int nPkField,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  ProllyCursor cur;
  int rc, res;

  *ppKey = 0; *pnKey = 0;
  *ppVal = 0; *pnVal = 0;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_NOTFOUND;

  prollyCursorInit(&cur, cs, pCache, pRoot, flags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK ){
    prollyCursorClose(&cur);
    return rc;
  }
  while( res==0 && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(&cur);
      return rc;
    }
    if( pVal && nVal>0
     && recordPrefixEquals(pVal, nVal, pPkRec, nPkRec, nPkField) ){
      rc = copyCursorRow(&cur, ppKey, pnKey, ppVal, pnVal);
      prollyCursorClose(&cur);
      return rc;
    }
    if( (!pVal || nVal==0) && db && zTable ){
      const u8 *pKey = 0;
      int nKey = 0;
      u8 *pKeyRec = 0;
      int nKeyRec = 0;
      prollyCursorKey(&cur, &pKey, &nKey);
      rc = doltliteRecordFromClusteredKey(db, zTable, pKey, nKey,
                                          &pKeyRec, &nKeyRec);
      if( rc!=SQLITE_OK ){
        prollyCursorClose(&cur);
        return rc;
      }
      if( pKeyRec
       && recordPrefixEquals(pKeyRec, nKeyRec, pPkRec, nPkRec, nPkField) ){
        u8 *pKeyCopy = 0;
        if( nKey>0 ){
          pKeyCopy = sqlite3_malloc(nKey);
          if( !pKeyCopy ){
            sqlite3_free(pKeyRec);
            prollyCursorClose(&cur);
            return SQLITE_NOMEM;
          }
          memcpy(pKeyCopy, pKey, nKey);
        }
        *ppKey = pKeyCopy;
        *pnKey = nKey;
        *ppVal = pKeyRec;
        *pnVal = nKeyRec;
        prollyCursorClose(&cur);
        return SQLITE_OK;
      }
      sqlite3_free(pKeyRec);
    }
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(&cur);
      return rc;
    }
  }
  prollyCursorClose(&cur);
  return SQLITE_NOTFOUND;
}

static int fetchAncestorRow(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  const char *zTable,
  int bIntKey,
  i64 rowid,
  const u8 *pKey, int nKey,
  u8 **ppAncVal, int *pnAncVal
){
  ChunkStore *cs;
  ProllyCache *pCache;
  struct TableEntry *pTE;
  u8 *pAncKey = 0; int nAncKey = 0;
  int rc;

  *ppAncVal = 0;
  *pnAncVal = 0;

  if( !aAnc || nAnc==0 ) return SQLITE_NOTFOUND;

  cs = doltliteGetChunkStore(db);
  pCache = doltliteGetCache(db);
  if( !cs || !pCache ) return SQLITE_ERROR;

  pTE = doltliteFindTableByNameNoCase(aAnc, nAnc, zTable);
  if( !pTE ) return SQLITE_NOTFOUND;
  if( !bIntKey && (pTE->flags & PROLLY_NODE_INTKEY) ) return SQLITE_NOTFOUND;

  rc = fetchRowAtCursor(cs, pCache, &pTE->root, pTE->flags,
                        bIntKey, rowid, pKey, nKey,
                        &pAncKey, &nAncKey, ppAncVal, pnAncVal);
  if( rc==SQLITE_OK && !bIntKey && (!*ppAncVal || *pnAncVal==0)
   && pAncKey && nAncKey>0 ){
    rc = doltliteRecordFromClusteredKey(db, zTable, pAncKey, nAncKey,
                                        ppAncVal, pnAncVal);
  }
  sqlite3_free(pAncKey);
  return rc;
}

static int fetchAncestorRowByName(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  const char *zTable,
  i64 rowid,
  u8 **ppAncVal, int *pnAncVal
){
  return fetchAncestorRow(db, aAnc, nAnc, zTable, 1, rowid, 0, 0,
                          ppAncVal, pnAncVal);
}

static int fetchAncestorRowByKey(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  const char *zTable,
  const u8 *pKey, int nKey,
  u8 **ppAncVal, int *pnAncVal
){
  return fetchAncestorRow(db, aAnc, nAnc, zTable, 0, 0, pKey, nKey,
                          ppAncVal, pnAncVal);
}

static int isRowPreExisting(
  const u8 *pMergedVal, int nMergedVal,
  const u8 *pAncVal, int nAncVal
){
  if( !pMergedVal || !pAncVal ) return 0;
  if( nMergedVal != nAncVal ) return 0;
  if( nMergedVal == 0 ) return 1;
  return memcmp(pMergedVal, pAncVal, nMergedVal)==0 ? 1 : 0;
}

static int tableHasRowid(sqlite3 *db, const char *zTable, int *pHasRowid){
  Table *pTab = sqlite3FindTable(db, zTable, "main");
  *pHasRowid = 0;
  if( !pTab ) return SQLITE_NOTFOUND;
  *pHasRowid = HasRowid(pTab) ? 1 : 0;
  return SQLITE_OK;
}

int loadMergeRowidSql(
  sqlite3 *db, const char *zTable, char **pzSql, char **pzErrMsg
){
  Table *pTab = sqlite3FindTable(db, zTable, "main");
  const char *zColumn;

  *pzSql = 0;
  if( !pTab ) return SQLITE_NOTFOUND;
  if( !HasRowid(pTab) ) return SQLITE_ERROR;
  zColumn = pTab->iPKey>=0 ? pTab->aCol[pTab->iPKey].zCnName
                          : sqlite3RowidAlias(pTab);
  if( !zColumn ){
    if( pzErrMsg && !*pzErrMsg ){
      *pzErrMsg = sqlite3_mprintf(
          "cannot verify constraints on %s: table shadows every rowid alias "
          "(rowid, _rowid_, oid)", zTable);
      if( !*pzErrMsg ) return SQLITE_NOMEM;
    }
    return SQLITE_ERROR;
  }
  *pzSql = sqlite3_mprintf("\"%w\"", zColumn);
  return *pzSql ? SQLITE_OK : SQLITE_NOMEM;
}

static int lookupSessionTableRoot(
  sqlite3 *db,
  const char *zTable,
  ChunkStore **ppCs,
  ProllyCache **ppCache,
  ProllyHash *pRoot,
  u8 *pFlags
){
  Pgno iTable;
  int rc;

  *ppCs = doltliteGetChunkStore(db);
  *ppCache = doltliteGetCache(db);
  if( !*ppCs || !*ppCache ) return SQLITE_ERROR;
  rc = doltliteResolveTableName(db, zTable, &iTable);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteGetSessionTableRoot(db, iTable, pRoot, pFlags);
}

int fetchOrphanRow(
  sqlite3 *db,
  const char *zTable,
  i64 rowid,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  ChunkStore *cs;
  ProllyCache *pCache;
  ProllyHash root;
  u8 flags = 0;
  int rc;

  *ppKey = 0; *pnKey = 0;
  *ppVal = 0; *pnVal = 0;

  rc = lookupSessionTableRoot(db, zTable, &cs, &pCache, &root, &flags);
  if( rc!=SQLITE_OK ) return rc;

  return fetchRowAtCursor(cs, pCache, &root, flags, 1, rowid, 0, 0,
                          ppKey, pnKey, ppVal, pnVal);
}

int fetchRowByPkFromTable(
  sqlite3 *db,
  const char *zTable,
  const u8 *pPkRec, int nPkRec,
  int nPkField,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  ChunkStore *cs;
  ProllyCache *pCache;
  ProllyHash root;
  u8 flags = 0;
  int rc;

  *ppKey = 0; *pnKey = 0;
  *ppVal = 0; *pnVal = 0;

  rc = lookupSessionTableRoot(db, zTable, &cs, &pCache, &root, &flags);
  if( rc!=SQLITE_OK ) return rc;
  if( flags & PROLLY_NODE_INTKEY ) return SQLITE_NOTFOUND;

  return fetchRowByPkRecord(cs, pCache, &root, flags, db, zTable,
                            pPkRec, nPkRec, nPkField,
                            ppKey, pnKey, ppVal, pnVal);
}

static int fetchMergeConstraintRow(
  sqlite3 *db,
  const char *zTable,
  int hasRowid,
  const MergePkInfo *pPk,
  sqlite3_stmt *pStmt,
  i64 *pIntKey,
  u8 **ppKey, int *pnKey,
  u8 **ppVal, int *pnVal
){
  *pIntKey = 0;
  *ppKey = 0; *pnKey = 0;
  *ppVal = 0; *pnVal = 0;
  if( hasRowid ){
    *pIntKey = sqlite3_column_int64(pStmt, 0);
    return fetchOrphanRow(db, zTable, *pIntKey, ppKey, pnKey, ppVal, pnVal);
  }else{
    u8 *pPkRec;
    int nPkRec = 0;
    int rc;
    pPkRec = buildRecordFromStmtCols(pStmt, 0, pPk->nPk, &nPkRec);
    if( !pPkRec ) return SQLITE_NOMEM;
    rc = fetchRowByPkFromTable(db, zTable, pPkRec, nPkRec, pPk->nPk,
                               ppKey, pnKey, ppVal, pnVal);
    sqlite3_free(pPkRec);
    return rc;
  }
}

static int checkMergeConstraintRowPreExisting(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  const char *zTable,
  int hasRowid,
  i64 intKey,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nVal,
  int *pPreExisting
){
  u8 *pAncVal = 0;
  int nAncVal = 0;
  int ancRc = hasRowid
      ? fetchAncestorRowByName(db, aAnc, nAnc, zTable,
                               intKey, &pAncVal, &nAncVal)
      : fetchAncestorRowByKey(db, aAnc, nAnc, zTable,
                              pKey, nKey, &pAncVal, &nAncVal);
  *pPreExisting = (ancRc==SQLITE_OK)
      && isRowPreExisting(pVal, nVal, pAncVal, nAncVal);
  sqlite3_free(pAncVal);
  if( ancRc!=SQLITE_OK && ancRc!=SQLITE_NOTFOUND ) return ancRc;
  return SQLITE_OK;
}

int doltliteMergeMainTableExists(sqlite3 *db, const char *zTable, int *pExists){
  sqlite3_stmt *pStmt = 0;
  int rc;

  *pExists = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT 1 FROM main.sqlite_master "
      "WHERE type='table' AND name=?1 COLLATE NOCASE",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_bind_text(pStmt, 1, zTable, -1, SQLITE_TRANSIENT);
  if( rc==SQLITE_OK ){
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      *pExists = 1;
      rc = SQLITE_OK;
    }else if( rc==SQLITE_DONE ){
      rc = SQLITE_OK;
    }
  }
  sqlite3_finalize(pStmt);
  return rc;
}

/* Above this many changed rows a full scan is cheaper than a lookup per row. */
#define MERGE_CHANGED_ROWS_MAX 16384

static void mergeChangedRowsClear(MergeChangedRows *p){
  int i;
  if( p->apRec ){
    for(i=0; i<p->nRow; i++) sqlite3_free(p->apRec[i]);
  }
  sqlite3_free(p->aRowid);
  sqlite3_free(p->apRec);
  sqlite3_free(p->anRec);
  sqlite3_free(p->aiField);
  sqlite3_free(p->zKeyPred);
  memset(p, 0, sizeof(*p));
}

static int mergeChangedRowsPush(
  sqlite3 *db, const char *zTable, MergeChangedRows *p,
  const ProllyDiffChange *pChange
){
  if( p->nRow==p->nAlloc ){
    if( p->bIntKey ){
      int rc = DOLTLITE_GROW_ARRAY(&p->aRowid, &p->nAlloc, p->nRow + 1, 64);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      int nAllocTmp = p->nAlloc;
      int rc = DOLTLITE_GROW_ARRAY(&p->apRec, &nAllocTmp, p->nRow + 1, 64);
      if( rc!=SQLITE_OK ) return rc;
      rc = DOLTLITE_GROW_ARRAY(&p->anRec, &p->nAlloc, p->nRow + 1, 64);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( p->bIntKey ){
    p->aRowid[p->nRow++] = pChange->intKey;
    return SQLITE_OK;
  }
  if( pChange->nNewVal>0 ){
    u8 *pRec = sqlite3_malloc(pChange->nNewVal);
    if( !pRec ) return SQLITE_NOMEM;
    memcpy(pRec, pChange->pNewVal, pChange->nNewVal);
    p->apRec[p->nRow] = pRec;
    p->anRec[p->nRow] = pChange->nNewVal;
  }else{
    int rc = doltliteRecordFromClusteredKey(db, zTable,
        pChange->pKey, pChange->nKey, &p->apRec[p->nRow], &p->anRec[p->nRow]);
    if( rc!=SQLITE_OK ) return rc;
    if( !p->apRec[p->nRow] ) return SQLITE_NOTFOUND;
  }
  p->nRow++;
  return SQLITE_OK;
}

static int mergeChangedRowsKeys(
  sqlite3 *db, const char *zTable, const char *zAlias, MergeChangedRows *p
){
  sqlite3_str *pPred = sqlite3_str_new(0);
  const char *zDot = zAlias ? "." : "";
  int rc = SQLITE_OK;
  if( !zAlias ) zAlias = "";
  if( p->bIntKey ){
    char *zRowid = 0;
    rc = loadMergeRowidSql(db, zTable, &zRowid, 0);
    if( rc==SQLITE_OK ) sqlite3_str_appendf(pPred, "%s%s%s=?", zAlias, zDot, zRowid);
    if( rc==SQLITE_ERROR ) rc = SQLITE_NOTFOUND;
    sqlite3_free(zRowid);
  }else{
    MergePkInfo pk;
    DoltliteColInfo ci;
    int i, j;
    memset(&ci, 0, sizeof(ci));
    rc = loadMergePkInfo(db, zTable, &pk);
    if( rc==SQLITE_OK ){
      rc = doltliteGetColumnNames(db, zTable, &ci);
      if( rc==SQLITE_OK ){
        p->nPk = pk.nPk;
        p->aiField = sqlite3_malloc64((sqlite3_uint64)pk.nPk*sizeof(int));
        if( !p->aiField ) rc = SQLITE_NOMEM;
        for(i=0; rc==SQLITE_OK && i<pk.nPk; i++){
          for(j=0; j<ci.nCol; j++){
            if( sqlite3_stricmp(ci.azName[j], pk.azPk[i])==0 ) break;
          }
          if( j==ci.nCol || !ci.aColToRec || ci.aColToRec[j]<0 ){
            rc = SQLITE_NOTFOUND;
            break;
          }
          p->aiField[i] = ci.aColToRec[j];
          sqlite3_str_appendf(pPred, "%s%s%s\"%w\" IS ?",
              i ? " AND " : "", zAlias, zDot, pk.azPk[i]);
        }
        doltliteFreeColInfo(&ci);
      }
      freeMergePkInfo(&pk);
    }
  }
  p->zKeyPred = sqlite3_str_finish(pPred);
  if( rc==SQLITE_OK && !p->zKeyPred ) rc = SQLITE_NOMEM;
  return rc;
}

/* Collects the rows the merge added or changed relative to the ancestor, and
** a WHERE term naming one of them by the table's own key. bUsable stays 0
** when only a full scan can answer: no ancestor table, a schema change, or
** too many rows. */
static int mergeChangedRowsLoad(
  sqlite3 *db, const char *zTable, const char *zAlias,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  MergeChangedRows *p
){
  struct TableEntry *pA, *pC;
  ProllyDiffIter it;
  ProllyDiffChange *pChange = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  int rc;

  memset(p, 0, sizeof(*p));
  if( !aAnc || !cs || !pCache ) return SQLITE_OK;
  pA = doltliteFindTableByNameNoCase(aAnc, nAnc, zTable);
  pC = doltliteFindTableByNameNoCase(aCur, nCur, zTable);
  if( !pA || !pC || pA->flags!=pC->flags
   || prollyHashCompare(&pA->schemaHash, &pC->schemaHash)!=0 ){
    return SQLITE_OK;
  }
  p->bIntKey = (pC->flags & PROLLY_NODE_INTKEY)!=0;
  rc = prollyDiffIterOpen(&it, cs, pCache, &pA->root, &pC->root,
                          pA->flags, pC->flags);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = prollyDiffIterStep(&it, &pChange))==SQLITE_ROW ){
    if( pChange->type==PROLLY_DIFF_DELETE ) continue;
    if( p->nRow>=MERGE_CHANGED_ROWS_MAX ){
      rc = SQLITE_NOTFOUND;
      break;
    }
    rc = mergeChangedRowsPush(db, zTable, p, pChange);
    if( rc!=SQLITE_OK ) break;
  }
  prollyDiffIterClose(&it);
  if( rc==SQLITE_DONE ) rc = mergeChangedRowsKeys(db, zTable, zAlias, p);
  if( rc==SQLITE_OK ){
    p->bUsable = 1;
  }else{
    mergeChangedRowsClear(p);
    if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
  }
  return rc;
}

static int mergeChangedRowBind(MergeChangedRows *p, int iRow, sqlite3_stmt *pStmt){
  DoltliteRecordInfo info = {0};
  int i, rc;
  sqlite3_reset(pStmt);
  if( p->bIntKey ){
    return sqlite3_bind_int64(pStmt, 1, p->aRowid[iRow]);
  }
  rc = doltliteParseRecordStrict(p->apRec[iRow], p->anRec[iRow], &info);
  for(i=0; rc==SQLITE_OK && i<p->nPk; i++){
    DoltliteSerialValue v;
    if( p->aiField[i]>=info.nField ){
      rc = sqlite3_bind_null(pStmt, i+1);
      continue;
    }
    rc = doltliteSerialValueFromField(p->apRec[iRow], p->anRec[iRow], &info,
                                      p->aiField[i], &v);
    if( rc!=SQLITE_OK ) break;
    switch( v.eType ){
      case SQLITE_INTEGER: rc = sqlite3_bind_int64(pStmt, i+1, v.i); break;
      case SQLITE_FLOAT:   rc = sqlite3_bind_double(pStmt, i+1, v.r); break;
      case SQLITE_TEXT:
        rc = sqlite3_bind_text(pStmt, i+1, (const char*)v.p, v.n, SQLITE_TRANSIENT);
        break;
      case SQLITE_BLOB:
        rc = sqlite3_bind_blob(pStmt, i+1, v.p, v.n, SQLITE_TRANSIENT);
        break;
      default:             rc = sqlite3_bind_null(pStmt, i+1); break;
    }
  }
  doltliteRecordInfoClear(&info);
  return rc;
}

/* 1 when the merge removed no parent key: rows were only added, or changed
** without touching a key the child references. */
int mergeParentKeysKept(
  sqlite3 *db, const char *zParent, char **azTo, int nCol,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  int *pbKept
){
  struct TableEntry *pA, *pC;
  ProllyDiffIter it;
  ProllyDiffChange *pChange = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  const char *zSchema = 0, *zTarget = 0;
  int bKeyIsStorageKey = 0;
  int rc;

  *pbKept = 0;
  if( !aAnc || !cs || !pCache ) return SQLITE_OK;
  if( doltliteNonlocalFkParent(db, zParent, &zSchema, &zTarget) ) return SQLITE_OK;
  pA = doltliteFindTableByNameNoCase(aAnc, nAnc, zParent);
  pC = doltliteFindTableByNameNoCase(aCur, nCur, zParent);
  if( !pA || !pC || pA->flags!=pC->flags
   || prollyHashCompare(&pA->schemaHash, &pC->schemaHash)!=0 ){
    return SQLITE_OK;
  }
  if( pC->flags & PROLLY_NODE_INTKEY ){
    Table *pTab = sqlite3FindTable(db, zParent, "main");
    bKeyIsStorageKey = pTab && nCol==1 && azTo[0] && pTab->iPKey>=0
        && sqlite3StrICmp(pTab->aCol[pTab->iPKey].zCnName, azTo[0])==0;
  }else{
    MergePkInfo pk;
    rc = loadMergePkInfo(db, zParent, &pk);
    if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
    else if( rc!=SQLITE_OK ) return rc;
    else{
      int i, j;
      bKeyIsStorageKey = pk.nPk==nCol;
      for(i=0; bKeyIsStorageKey && i<nCol; i++){
        for(j=0; j<pk.nPk; j++){
          if( azTo[i] && sqlite3StrICmp(azTo[i], pk.azPk[j])==0 ) break;
        }
        if( j==pk.nPk ) bKeyIsStorageKey = 0;
      }
      freeMergePkInfo(&pk);
    }
  }
  rc = prollyDiffIterOpen(&it, cs, pCache, &pA->root, &pC->root,
                          pA->flags, pC->flags);
  if( rc!=SQLITE_OK ) return rc;
  *pbKept = 1;
  while( (rc = prollyDiffIterStep(&it, &pChange))==SQLITE_ROW ){
    if( pChange->type==PROLLY_DIFF_DELETE
     || (pChange->type==PROLLY_DIFF_MODIFY && !bKeyIsStorageKey) ){
      *pbKept = 0;
      break;
    }
  }
  prollyDiffIterClose(&it);
  return rc==SQLITE_DONE || rc==SQLITE_ROW ? SQLITE_OK : rc;
}

static void appendColumnFlagViolationPred(
  sqlite3_str *pStr,
  const char *zCol,
  const char *zExtra
){
  if( !zExtra ){
    sqlite3_str_appendf(pStr, "typeof(\"%w\")='null'", zCol);
  }else if( strcmp(zExtra, "real")==0 ){
    sqlite3_str_appendf(pStr, "typeof(\"%w\") NOT IN ('null','real','integer')",
                        zCol);
  }else{
    sqlite3_str_appendf(pStr, "typeof(\"%w\") NOT IN ('null','%s')",
                        zCol, zExtra);
  }
}

int mergeConstraintTableStateInit(
  sqlite3 *db,
  const char *zTable,
  const char *zAlias,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  int bLoadChangedRows,
  int bLoadRowidSql,
  char **pzErrMsg,
  MergeConstraintTableState *pState
){
  int rc;
  memset(pState, 0, sizeof(*pState));
  pState->hasRowid = 1;
  pState->bSchemaUnchanged = aAnc
      && catalogTableSchemaMatches(aAnc, nAnc, aCur, nCur, zTable);
  rc = tableHasRowid(db, zTable, &pState->hasRowid);
  if( rc!=SQLITE_OK ) return rc;
  if( !pState->hasRowid ){
    rc = loadMergePkInfo(db, zTable, &pState->pkInfo);
    if( rc!=SQLITE_OK ) return rc;
  }else if( bLoadRowidSql ){
    rc = loadMergeRowidSql(db, zTable, &pState->zRowid, pzErrMsg);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( bLoadChangedRows ){
    rc = mergeChangedRowsLoad(
        db, zTable, zAlias, aAnc, nAnc, aCur, nCur, &pState->rows);
    if( rc!=SQLITE_OK ){
      mergeConstraintTableStateClear(pState);
      return rc;
    }
  }
  return SQLITE_OK;
}

void mergeConstraintTableStateClear(MergeConstraintTableState *pState){
  freeMergePkInfo(&pState->pkInfo);
  mergeChangedRowsClear(&pState->rows);
  sqlite3_free(pState->zRowid);
  pState->zRowid = 0;
}

int mergeConstraintScanViolationStmt(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  const char *zTable,
  u8 cvType,
  int hasRowid,
  const MergePkInfo *pPk,
  MergeChangedRows *pRows,
  struct TableEntry *aAnc,
  int nAnc,
  int bSchemaUnchanged,
  int bDeferPreExisting,
  MergeConstraintRowCb xRow,
  void *pCtx,
  int *pnFound
){
  int useRows = pRows && pRows->bUsable;
  int nIter = useRows ? pRows->nRow : 1;
  int iRow, stepRc = SQLITE_DONE, rc = SQLITE_OK;

  for(iRow=0; rc==SQLITE_OK && iRow<nIter; iRow++){
    if( useRows ){
      rc = mergeChangedRowBind(pRows, iRow, pStmt);
      if( rc!=SQLITE_OK ) break;
    }
    while( (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
      u8 *pKey = 0, *pVal = 0;
      int nKey = 0, nVal = 0;
      i64 intKey = 0;
      int preExisting = 0;
      const char *zInfo = 0;
      int bFreeInfo = 0;

      rc = fetchMergeConstraintRow(db, zTable, hasRowid, pPk, pStmt,
                                   &intKey, &pKey, &nKey, &pVal, &nVal);
      if( rc==SQLITE_NOTFOUND ){ rc = SQLITE_OK; continue; }
      if( rc==SQLITE_OK && bSchemaUnchanged ){
        rc = checkMergeConstraintRowPreExisting(
            db, aAnc, nAnc, zTable, hasRowid, intKey, pKey, nKey, pVal, nVal,
            &preExisting);
      }
      if( rc==SQLITE_OK && (!preExisting || bDeferPreExisting) ){
        rc = xRow(pStmt, preExisting, &zInfo, &bFreeInfo, pCtx);
      }
      if( rc==SQLITE_OK && zInfo ){
        rc = doltliteAppendConstraintViolation(
            db, zTable, cvType, intKey, pKey, nKey, pVal, nVal, zInfo);
        if( rc==SQLITE_OK && pnFound ) (*pnFound)++;
      }
      if( bFreeInfo ) sqlite3_free((char*)zInfo);
      sqlite3_free(pKey);
      sqlite3_free(pVal);
      if( rc!=SQLITE_OK ) break;
    }
    if( rc==SQLITE_OK && stepRc!=SQLITE_DONE ) rc = stepRc;
  }
  return rc;
}

typedef struct ColFlagViolationCtx ColFlagViolationCtx;
struct ColFlagViolationCtx {
  sqlite3 *db;
  char **azCols;
  int nCols;
  int nKeyCol;
};

static int colFlagViolationRowCb(
  sqlite3_stmt *pStmt,
  int preExisting,
  const char **pzInfo,
  int *pbFreeInfo,
  void *pCtx
){
  ColFlagViolationCtx *p = (ColFlagViolationCtx*)pCtx;
  sqlite3_str *pInfo = sqlite3_str_new(p->db);
  char *zInfo;
  int i, nNamed = 0;
  (void)preExisting;
  sqlite3_str_appendall(pInfo, "{\"Columns\": [");
  for(i=0; i<p->nCols; i++){
    if( sqlite3_column_int(pStmt, p->nKeyCol + i) ){
      if( nNamed ) sqlite3_str_appendall(pInfo, ", ");
      doltliteMergeAppendJsonString(pInfo, p->azCols[i]);
      nNamed++;
    }
  }
  sqlite3_str_appendall(pInfo, "]}");
  zInfo = sqlite3_str_finish(pInfo);
  if( !zInfo ) return SQLITE_NOMEM;
  *pzInfo = zInfo;
  *pbFreeInfo = 1;
  return SQLITE_OK;
}

static int scanMergeColumnFlagViolations(
  sqlite3 *db,
  const char *zTable,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  char **azCols, char **azExtra, int nCols,
  u8 cvType,
  int *pnFound,
  char **pzErrMsg
){
  MergeConstraintTableState st;
  ColFlagViolationCtx rowCtx;
  sqlite3_str *pStr;
  char *zQuery = 0;
  sqlite3_stmt *pQ = 0;
  int i, rc;

  rc = mergeConstraintTableStateInit(
      db, zTable, 0, aAnc, nAnc, aCur, nCur, 1, 1, pzErrMsg, &st);
  if( rc!=SQLITE_OK ) return rc;

  pStr = sqlite3_str_new(db);
  sqlite3_str_appendf(pStr, "SELECT %s",
                      st.hasRowid ? st.zRowid : st.pkInfo.zPkCols);
  for(i=0; i<nCols; i++){
    sqlite3_str_appendall(pStr, ", ");
    appendColumnFlagViolationPred(pStr, azCols[i], azExtra ? azExtra[i] : 0);
  }
  sqlite3_str_appendf(pStr, " FROM main.\"%w\" NOT INDEXED WHERE ", zTable);
  if( st.rows.bUsable ) sqlite3_str_appendf(pStr, "%s AND ", st.rows.zKeyPred);
  sqlite3_str_appendall(pStr, "(0");
  for(i=0; i<nCols; i++){
    sqlite3_str_appendall(pStr, " OR ");
    appendColumnFlagViolationPred(pStr, azCols[i], azExtra ? azExtra[i] : 0);
  }
  sqlite3_str_appendall(pStr, ")");
  zQuery = sqlite3_str_finish(pStr);
  rc = mergeConstraintPrepareNoStrict(db, zTable, 0, 0, zQuery, 0, &pQ);
  sqlite3_free(zQuery);
  if( rc!=SQLITE_OK ){
    mergeConstraintTableStateClear(&st);
    return rc;
  }

  rowCtx.db = db;
  rowCtx.azCols = azCols;
  rowCtx.nCols = nCols;
  rowCtx.nKeyCol = st.hasRowid ? 1 : st.pkInfo.nPk;
  rc = mergeConstraintScanViolationStmt(
      db, pQ, zTable, cvType, st.hasRowid, &st.pkInfo, &st.rows,
      aAnc, nAnc, st.bSchemaUnchanged, 0, colFlagViolationRowCb,
      &rowCtx, pnFound);
  rc = finishConstraintStmt(pQ, rc);
  mergeConstraintTableStateClear(&st);
  return rc;
}

/* STRICT storage class, or 0 for ANY. */
static const char *strictAllowedTypeof(const char *zDecl){
  if( sqlite3_stricmp(zDecl, "INT")==0
   || sqlite3_stricmp(zDecl, "INTEGER")==0 ){
    return "integer";
  }
  if( sqlite3_stricmp(zDecl, "TEXT")==0 ) return "text";
  if( sqlite3_stricmp(zDecl, "REAL")==0 ) return "real";
  if( sqlite3_stricmp(zDecl, "BLOB")==0 ) return "blob";
  return 0;
}

static int loadMergeTableColumnFlags(
  sqlite3 *db,
  const char *zTable,
  int bStrict,
  char ***pazCols,
  char ***pazExtra,
  int *pnCols
){
  sqlite3_stmt *pQ = 0;
  char *zSql;
  char **azCols = 0;
  char **azExtra = 0;
  int n = 0;
  int nAlloc = 0;
  int rc;
  int stepRc;

  *pazCols = 0;
  if( pazExtra ) *pazExtra = 0;
  *pnCols = 0;
  zSql = sqlite3_mprintf("PRAGMA main.table_xinfo(\"%w\")", zTable);
  if( !zSql ) return SQLITE_NOMEM;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pQ, 0);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return rc;

  while( (stepRc = sqlite3_step(pQ))==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pQ, 1);
    int hidden = sqlite3_column_int(pQ, 6);
    const char *zAllowed = 0;
    if( !zName || hidden==1 ) continue;
    if( bStrict ){
      const char *zType = (const char*)sqlite3_column_text(pQ, 2);
      if( !zType ) continue;
      zAllowed = strictAllowedTypeof(zType);
      if( !zAllowed ) continue;
    }else if( !sqlite3_column_int(pQ, 3) ){
      continue;
    }
    if( n==nAlloc ){
      int nAllocTmp = nAlloc;
      rc = DOLTLITE_GROW_ARRAY(&azCols, &nAllocTmp, n + 1, 4);
      if( rc!=SQLITE_OK ) break;
      if( pazExtra ){
        rc = DOLTLITE_GROW_ARRAY(&azExtra, &nAlloc, n + 1, 4);
        if( rc!=SQLITE_OK ) break;
      }else{
        nAlloc = nAllocTmp;
      }
    }
    azCols[n] = sqlite3_mprintf("%s", zName);
    if( !azCols[n] ){ rc = SQLITE_NOMEM; break; }
    if( pazExtra ){
      azExtra[n] = sqlite3_mprintf("%s", zAllowed);
      if( !azExtra[n] ){
        sqlite3_free(azCols[n]);
        rc = SQLITE_NOMEM;
        break;
      }
    }
    n++;
  }
  if( rc==SQLITE_OK && stepRc!=SQLITE_DONE ) rc = stepRc;
  rc = finishConstraintStmt(pQ, rc);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azCols, n);
    if( pazExtra ) doltliteFreeStringArray(azExtra, n);
    return rc;
  }
  *pazCols = azCols;
  if( pazExtra ) *pazExtra = azExtra;
  *pnCols = n;
  return SQLITE_OK;
}

typedef struct MergeColFlagWalk MergeColFlagWalk;
struct MergeColFlagWalk {
  char **pzErrMsg;
  int *pnFound;
  int bStrict;
};

static int columnFlagWalkTable(
  sqlite3 *db,
  const char *zTable,
  const char *zSql,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aCur, int nCur,
  void *pCtx
){
  MergeColFlagWalk *pWalk = (MergeColFlagWalk*)pCtx;
  char **azCols = 0;
  char **azExtra = 0;
  int nCols = 0;
  int rc;
  (void)zSql;
  if( pWalk->bStrict ){
    Table *pTab = sqlite3FindTable(db, zTable, "main");
    if( !pTab ) return SQLITE_NOTFOUND;
    if( (pTab->tabFlags & TF_Strict)==0 ) return SQLITE_OK;
  }
  rc = loadMergeTableColumnFlags(
      db, zTable, pWalk->bStrict, &azCols,
      pWalk->bStrict ? &azExtra : 0, &nCols);
  if( rc!=SQLITE_OK ) return rc;
  if( nCols==0 ) return SQLITE_OK;
  rc = scanMergeColumnFlagViolations(
      db, zTable, aAnc, nAnc, aCur, nCur, azCols, azExtra, nCols,
      pWalk->bStrict ? DOLTLITE_CV_STRICT_TYPE : DOLTLITE_CV_NOT_NULL,
      pWalk->pnFound, pWalk->pzErrMsg);
  doltliteFreeStringArray(azCols, nCols);
  if( azExtra ) doltliteFreeStringArray(azExtra, nCols);
  return rc;
}

int doltliteDetectMergeColumnFlagViolations(
  sqlite3 *db,
  const ProllyHash *pAncCatHash,
  char **pzErrMsg,
  int *pnFound,
  const char **azTables,
  int nTables,
  int bStrict
){
  MergeColFlagWalk walk;
  if( pnFound ) *pnFound = 0;
  walk.pzErrMsg = pzErrMsg;
  walk.pnFound = pnFound;
  walk.bStrict = bStrict;
  return walkMergeUserTables(db, pAncCatHash, pzErrMsg, azTables, nTables,
                             1, 0, columnFlagWalkTable, &walk);
}


#endif
