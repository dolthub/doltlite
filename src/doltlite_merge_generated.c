#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"

static void replayTableIndexSql(
  sqlite3 *tmp,
  SchemaEntry *aSchema,
  int nSchema,
  const char *zTable
){
  int i;
  for(i=0; i<nSchema; i++){
    SchemaEntry *pSe = &aSchema[i];
    if( !pSe->zType || strcmp(pSe->zType, "index")!=0 ) continue;
    if( !pSe->zSql || !pSe->zTblName ) continue;
    if( sqlite3_stricmp(pSe->zTblName, zTable)!=0 ) continue;
    sqlite3_exec(tmp, pSe->zSql, 0, 0, 0);
  }
}

int mergeRowTable(
  MergePass1Ctx *c,
  const char *zName,
  int schemaChanged,
  int useTheirs,
  sqlite3 **ppSchemaDb,
  Table **ppTab
){
  SchemaEntry *pSchema;
  sqlite3 *tmp = 0;
  char *zErr = 0;
  int i, j, rc;

  *ppSchemaDb = 0;
  *ppTab = zName ? sqlite3FindTable(c->db, zName, "main") : 0;
  if( !zName || !schemaChanged ) return SQLITE_OK;
  pSchema = useTheirs
      ? findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zName)
      : findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
  if( !pSchema || !pSchema->zSql ) return SQLITE_CORRUPT;
  rc = doltliteOpenSchemaScratchDb(c->db, &tmp);
  if( rc==SQLITE_OK ) rc = sqlite3_exec(tmp, pSchema->zSql, 0, 0, &zErr);
  /* Bind pre-rename indexes first so RENAME COLUMN rewrites them alongside the
  ** table, then retry after actions for indexes already using post-rename names. */
  if( rc==SQLITE_OK ){
    replayTableIndexSql(tmp, c->aOursSchema, c->nOursSchema, zName);
  }
  for(i=0; rc==SQLITE_OK && c->pnSchemaActions && i<*c->pnSchemaActions; i++){
    SchemaMergeAction *pAction = &(*c->ppSchemaActions)[i];
    if( sqlite3_stricmp(pAction->zTableName, zName)!=0 ) continue;
    for(j=0; j+1<pAction->nRenameColumns && rc==SQLITE_OK; j+=2){
      char *zSql = sqlite3_mprintf("ALTER TABLE \"%w\" RENAME COLUMN \"%w\" TO \"%w\"",
                                    zName, pAction->azRenameColumns[j],
                                    pAction->azRenameColumns[j+1]);
      rc = zSql ? sqlite3_exec(tmp, zSql, 0, 0, &zErr) : SQLITE_NOMEM;
      sqlite3_free(zSql);
    }
    for(j=0; j<pAction->nAddColumns && rc==SQLITE_OK; j++){
      char *zSql = sqlite3_mprintf("ALTER TABLE \"%w\" ADD COLUMN %s",
                                    zName, pAction->azAddColumns[j]);
      rc = zSql ? sqlite3_exec(tmp, zSql, 0, 0, &zErr) : SQLITE_NOMEM;
      sqlite3_free(zSql);
    }
  }
  if( rc==SQLITE_OK ){
    replayTableIndexSql(tmp, c->aOursSchema, c->nOursSchema, zName);
  }
  if( rc==SQLITE_OK ){
    Parse sParse;
    sqlite3ParseObjectInit(&sParse, tmp);
    *ppTab = sqlite3LocateTable(&sParse, 0, zName, "main");
    rc = sParse.rc;
    if( !*ppTab && rc==SQLITE_OK ) rc = SQLITE_CORRUPT;
    sqlite3DbFree(tmp, sParse.zErrMsg);
    sqlite3ParseObjectReset(&sParse);
  }
  if( rc!=SQLITE_OK ){
    if( zErr && c->pzErrMsg ){
      *c->pzErrMsg = sqlite3_mprintf(
          "cannot merge: schema change could not be applied: %s", zErr);
      if( !*c->pzErrMsg ) rc = SQLITE_NOMEM;
    }
    sqlite3_free(zErr);
    sqlite3_close(tmp);
    return rc;
  }
  *ppSchemaDb = tmp;
  return SQLITE_OK;
}

int mergeRowAddedDefaults(
  MergePass1Ctx *c, const char *zName, sqlite3 *pSchemaDb,
  const struct TableEntry *pOurs, const struct TableEntry *pAnc,
  const ProllyHash *pTheirsRoot, int useTheirs,
  ProllyHash *pOurOut, ProllyHash *pAncOut, ProllyHash *pTheirOut
){
  SchemaEntry *aOriginal = 0, *pOriginal, *pOther, *pAncestor, *pSelected;
  ProllyHash ancestor;
  struct TableEntry *pAncestorTable;
  int nOriginal = 0, nOurs = 0, nOther = 0, i, rc = SQLITE_OK;
  ParsedColumn *aOurs = 0, *aOther = 0;
  sqlite3_str *shared = 0;
  char *zShared = 0, *zSql = 0;
  int bAdds = 0;

  *pOurOut = pOurs->root;
  *pAncOut = pAnc->root;
  *pTheirOut = *pTheirsRoot;
  if( !zName || !pSchemaDb ) return SQLITE_OK;
  for(i=0; c->pnSchemaActions && i<*c->pnSchemaActions; i++){
    SchemaMergeAction *pAction = &(*c->ppSchemaActions)[i];
    if( sqlite3_stricmp(pAction->zTableName, zName)==0
     && pAction->nAddColumns>0 ) bAdds = 1;
  }
  if( !bAdds ) return SQLITE_OK;
  pAncestor = findSchemaEntry(c->aAncSchema, c->nAncSchema, zName);
  pOther = findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zName);
  pSelected = useTheirs ? pOther
      : findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
  pAncestorTable = doltliteFindTableByNumber(c->aAnc, c->nAnc, pAnc->iTable);
  if( !pAncestor || !pOther || !pSelected || !pAncestorTable ) return SQLITE_CORRUPT;
  rc = loadSchemaFromCatalog(c->db, doltliteGetChunkStore(c->db),
      doltliteGetCache(c->db), c->pCatOurs, &aOriginal, &nOriginal);
  if( rc!=SQLITE_OK ) goto done;
  pOriginal = findSchemaEntry(aOriginal, nOriginal, zName);
  if( !pOriginal || !pOriginal->zSql ){ rc = SQLITE_CORRUPT; goto done; }
  rc = parseColumns(pOriginal->zSql, &aOurs, &nOurs);
  if( rc==SQLITE_OK ) rc = parseColumns(pOther->zSql, &aOther, &nOther);
  if( rc!=SQLITE_OK ) goto done;
  shared = sqlite3_str_new(0);
  sqlite3_str_appendf(shared, "CREATE TABLE \"%w\"(", zName);
  bAdds = 0;
  for(i=0; i<nOurs; i++){
    if( parsedColumnIndexByName(aOther, nOther, aOurs[i].zName)<0 ) continue;
    sqlite3_str_appendf(shared, "%s\"%w\"", bAdds ? "," : "", aOurs[i].zName);
    bAdds = 1;
  }
  sqlite3_str_appendall(shared, ")");
  zShared = sqlite3_str_finish(shared);
  shared = 0;
  if( !zShared ){ rc = SQLITE_NOMEM; goto done; }
  rc = doltliteLoadLiveSchemaSql(pSchemaDb, "table", "main", zName, 0, &zSql);
  if( rc==SQLITE_OK && !zSql ) rc = SQLITE_CORRUPT;
  if( rc!=SQLITE_OK ) goto done;
  rc = normalizeSideToMergedLayout(c->db, zName, &pOurs->root, &pOurs->root,
      pOurs->flags, pOurs->flags, zSql, zSql, zSql,
      1, 0, 0, pAncestorTable->flags, pOurOut, c->pzErrMsg);
  if( rc==SQLITE_OK ){
    rc = normalizeSideToMergedLayout(c->db, zName, &pOurs->root, pTheirsRoot,
        pOurs->flags, pOurs->flags, zSql, zSql, zSql,
        1, 0, 0, pAncestorTable->flags, pTheirOut, c->pzErrMsg);
  }
  if( rc==SQLITE_OK ){
    rc = normalizeSideToMergedLayout(c->db, zName,
        &pOurs->root, &pAncestorTable->root,
        pOurs->flags, pAncestorTable->flags,
        pAncestor->zSql, pSelected->zSql, pAncestor->zSql,
        1, zShared, &pAncestorTable->root, pAncestorTable->flags,
        &ancestor, c->pzErrMsg);
  }
  if( rc==SQLITE_OK ){
    rc = normalizeSideToMergedLayout(c->db, zName, &pOurs->root, &ancestor,
        pOurs->flags, pOurs->flags, pAncestor->zSql, zSql, pSelected->zSql,
        1, zShared, 0, pAncestorTable->flags, pAncOut, c->pzErrMsg);
  }
done:
  sqlite3_free(sqlite3_str_finish(shared));
  sqlite3_free(zSql);
  sqlite3_free(zShared);
  freeColumns(aOurs, nOurs);
  freeColumns(aOther, nOther);
  freeSchemaEntries(aOriginal, nOriginal);
  return rc;
}

int mergeRowPolicy(
  MergePass1Ctx *c,
  const char *zName,
  sqlite3 *pSchemaDb,
  Table *pTab,
  int useTheirs,
  MergeRowPolicy *pPolicy
){
  SchemaEntry *pAnc = findSchemaEntry(c->aAncSchema, c->nAncSchema, zName);
  SchemaEntry *pSelected = useTheirs
      ? findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zName)
      : findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
  SchemaEntry *pOther = useTheirs
      ? findSchemaEntry(c->aOursSchema, c->nOursSchema, zName)
      : findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zName);
  ParsedColumn *aAnc = 0, *aSelected = 0, *aOther = 0;
  ParsedColumn *aOriginal = 0;
  SchemaEntry *aOriginalSchema = 0, *pOriginal;
  int nOriginalSchema = 0, nOriginal = 0;
  int nAnc = 0, nSelected = 0, nOther = 0;
  int i, j, k, rc;

  if( !pAnc || !pAnc->zSql || !pSelected || !pTab ) return SQLITE_OK;
  rc = loadSchemaFromCatalog(c->db, doltliteGetChunkStore(c->db),
      doltliteGetCache(c->db), c->pCatOurs, &aOriginalSchema, &nOriginalSchema);
  if( rc!=SQLITE_OK ) return rc;
  pOriginal = findSchemaEntry(aOriginalSchema, nOriginalSchema, zName);
  if( !pOriginal ){
    SchemaEntry *pOur = findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
    if( pOur ) pOriginal = findSchemaEntryByRootpage(
        aOriginalSchema, nOriginalSchema, pOur->iRootpage);
  }
  if( pOriginal && pOriginal->zSql ){
    rc = parseColumns(pOriginal->zSql, &aOriginal, &nOriginal);
  }
  freeSchemaEntries(aOriginalSchema, nOriginalSchema);
  if( rc!=SQLITE_OK ) return rc;
  pPolicy->bSchemaIsTheirs = useTheirs;
  rc = parseColumns(pAnc->zSql, &aAnc, &nAnc);
  if( rc!=SQLITE_OK ){ freeColumns(aOriginal, nOriginal); return rc; }
  rc = parseColumns(pSelected->zSql, &aSelected, &nSelected);
  if( rc!=SQLITE_OK ){
    freeColumns(aAnc, nAnc);
    freeColumns(aOriginal, nOriginal);
    return rc;
  }
  if( pOther && pOther->zSql ){
    rc = parseColumns(pOther->zSql, &aOther, &nOther);
    if( rc!=SQLITE_OK ){
      freeColumns(aAnc, nAnc);
      freeColumns(aSelected, nSelected);
      freeColumns(aOriginal, nOriginal);
      return rc;
    }
  }
  pPolicy->aiDeleteCompareFields = sqlite3_malloc(pTab->nNVCol*sizeof(int));
  pPolicy->aiDropFields = sqlite3_malloc(pTab->nNVCol*sizeof(int));
  pPolicy->aiUnknownBaseFields = sqlite3_malloc(pTab->nNVCol*sizeof(int));
  pPolicy->aInsertSides = sqlite3_malloc(pTab->nNVCol);
  if( !pPolicy->aiDeleteCompareFields || !pPolicy->aiDropFields
   || !pPolicy->aiUnknownBaseFields || !pPolicy->aInsertSides ){
    freeColumns(aAnc, nAnc);
    freeColumns(aSelected, nSelected);
    freeColumns(aOther, nOther);
    freeColumns(aOriginal, nOriginal);
    return SQLITE_NOMEM;
  }
  /* A virtual-base marker keeps its row key and record slot through relayout. */
  if( nAnc<=nSelected && nAnc<=pTab->nCol
   && doltliteVirtualBaseMergeChecks(c->db, zName)
   && (!HasRowid(pTab) || pTab->iPKey>=0 || sqlite3PrimaryKeyIndex(pTab)) ){
    sqlite3 *pBaseDb = 0;
    Table *pBase = 0;
    for(i=0; i<nAnc; i++){
      if( sqlite3_stricmp(aAnc[i].zName, pTab->aCol[i].zCnName)!=0
       || sqlite3_stricmp(aAnc[i].zName, aSelected[i].zName)!=0
       || !parsedColumnDefinitionsMatch(&aAnc[i], &aSelected[i]) ) break;
    }
    if( i==nAnc ){
      rc = doltliteOpenScratchTable(c->db, pAnc->zSql, pAnc->zName, &pBaseDb, &pBase);
      if( rc==SQLITE_OK ){
        pPolicy->bPreservesBaseFields = schemaPrimaryKeySame(pBase, pTab);
      }
      sqlite3_close(pBaseDb);
    }
  }
  pPolicy->nInsertFields = pTab->nNVCol;
  memset(pPolicy->aInsertSides, 0, pPolicy->nInsertFields);
  for(i=0; rc==SQLITE_OK && i<pTab->nCol; i++){
    const char *zCol = pTab->aCol[i].zCnName;
    int iAnc = parsedColumnIndexByName(aAnc, nAnc, zCol);
    int bDrop = 0;
    int iField;
    if( pTab->aCol[i].colFlags & COLFLAG_VIRTUAL ) continue;
    iField = doltliteTableRecordField(pTab, i);
    if( iAnc<0 && i<nAnc && i<nSelected
     && parsedColumnDefinitionsMatch(&aAnc[i], &aSelected[i]) ){
      for(j=0; j<pTab->nCol; j++){
        if( sqlite3_stricmp(pTab->aCol[j].zCnName, aAnc[i].zName)==0 ) break;
      }
      if( j==pTab->nCol ) iAnc = i;
    }
    if( iAnc<0 ){
      ParsedColumn *aTheirs = useTheirs ? aSelected : aOther;
      int nTheirs = useTheirs ? nSelected : nOther;
      int oursHas = parsedColumnIndexByName(aOriginal, nOriginal, zCol)>=0;
      int theirsHas = parsedColumnIndexByName(aTheirs, nTheirs, zCol)>=0;
      if( oursHas!=theirsHas ){
        pPolicy->aInsertSides[iField] =
            oursHas ? SCHEMA_MERGE_OURS : SCHEMA_MERGE_THEIRS;
      }
    }
    if( iAnc<0 && aOther
     && parsedColumnIndexByName(aSelected, nSelected, zCol)>=0
     && parsedColumnIndexByName(aOther, nOther, zCol)>=0
     && parsedColumnIndexByName(aOriginal, nOriginal, zCol)>=0 ){
      int bKnown;
      sqlite3_mutex_enter(pSchemaDb->mutex);
      rc = mergeColBackfillKnown(pSchemaDb, pTab, i, &bKnown);
      sqlite3_mutex_leave(pSchemaDb->mutex);
      if( rc!=SQLITE_OK ) break;
      if( !bKnown ){
        pPolicy->aiUnknownBaseFields[pPolicy->nUnknownBaseFields++] = iField;
      }
    }
    if( iAnc<0 ) continue;
    for(j=0; c->pnSchemaActions && j<*c->pnSchemaActions; j++){
      SchemaMergeAction *pAction = &(*c->ppSchemaActions)[j];
      if( sqlite3_stricmp(pAction->zTableName, zName)!=0 ) continue;
      for(k=0; k<pAction->nDropColumns; k++){
        if( sqlite3_stricmp(pAction->azDropColumns[k], zCol)==0 ) bDrop = 1;
      }
    }
    if( bDrop ){
      pPolicy->aiDropFields[pPolicy->nDropFields++] =
          iField;
    }
    pPolicy->aiDeleteCompareFields[pPolicy->nDeleteCompareFields++] =
        iField;
  }
  freeColumns(aAnc, nAnc);
  freeColumns(aSelected, nSelected);
  freeColumns(aOther, nOther);
  freeColumns(aOriginal, nOriginal);
  return rc;
}

static int mergeIndexColumnSemanticsChanged(Table *pOurs, Table *pMerged){
  int i;
  for(i=0; i<pOurs->nCol; i++){
    Column *pOld = &pOurs->aCol[i];
    int j = sqlite3ColumnIndex(pMerged, pOld->zCnName);
    const char *zOldColl, *zNewColl;
    if( j<0 ) continue;
    if( pOld->affinity!=pMerged->aCol[j].affinity ) return 1;
    if( (pOld->colFlags & COLFLAG_GENERATED)
     != (pMerged->aCol[j].colFlags & COLFLAG_GENERATED) ){
      return 1;
    }
    if( (pOld->colFlags & COLFLAG_GENERATED)!=0
     && sqlite3ExprCompare(0, sqlite3ColumnExpr(pOurs, pOld),
                           sqlite3ColumnExpr(pMerged, &pMerged->aCol[j]),
                           -1)!=0 ){
      return 1;
    }
    zOldColl = sqlite3ColumnColl(pOld);
    zNewColl = sqlite3ColumnColl(&pMerged->aCol[j]);
    if( sqlite3_stricmp(zOldColl ? zOldColl : "BINARY",
                       zNewColl ? zNewColl : "BINARY")!=0 ) return 1;
  }
  return 0;
}

static int mergeIndexDefChanged(Index *pOld, Index *pNew){
  int i;
  if( pOld->nKeyCol!=pNew->nKeyCol ) return 1;
  for(i=0; i<pOld->nKeyCol; i++){
    int cOld = pOld->aiColumn[i];
    int cNew = pNew->aiColumn[i];
    if( (cOld<0)!=(cNew<0) ) return 1;
    if( cOld>=0 && cOld<pOld->pTable->nCol
     && cNew>=0 && cNew<pNew->pTable->nCol
     && sqlite3_stricmp(pOld->pTable->aCol[cOld].zCnName,
                        pNew->pTable->aCol[cNew].zCnName)!=0 ){
      return 1;
    }
    if( pOld->aSortOrder[i]!=pNew->aSortOrder[i] ) return 1;
    if( sqlite3_stricmp(pOld->azColl[i] ? pOld->azColl[i] : "BINARY",
                        pNew->azColl[i] ? pNew->azColl[i] : "BINARY")!=0 ){
      return 1;
    }
  }
  return 0;
}

/* mergePass1CollectIndexes reads the live table, whose record layout is
** ours. Once mergeRowTable has produced the merged-layout table, every
** index has to be read through it or a column dropped on their side shifts
** every later index column onto the wrong field. */
int mergeRebindIndexes(
  MergePass1Ctx *c,
  MergeIndexInfo *aIdxInfo,
  int nIdxInfo,
  sqlite3 *pSchemaDb,
  Table *pTab
){
  int i;
  if( !pSchemaDb || !pTab ) return SQLITE_OK;
  for(i=0; i<nIdxInfo; i++){
    MergeIndexInfo *mi = &aIdxInfo[i];
    Index *pMerged;
    KeyInfo *pKeyInfo;
    int rc;
    if( !mi->pIdx || !mi->pIdx->zName ) continue;
    for(pMerged=pTab->pIndex; pMerged; pMerged=pMerged->pNext){
      if( pMerged->zName && sqlite3_stricmp(pMerged->zName, mi->pIdx->zName)==0 ){
        break;
      }
    }
    if( !pMerged ) continue;
    if( mergeIndexColumnSemanticsChanged(mi->pIdx->pTable, pTab)
     || mergeIndexDefChanged(mi->pIdx, pMerged) ){
      rc = mergeAppendReindexName(c->pazReindex, c->pnReindex, pMerged->zName);
      if( rc!=SQLITE_OK ) return rc;
    }
    pKeyInfo = doltliteKeyInfoOfIndex(c->db, pMerged);
    if( !pKeyInfo ) return SQLITE_NOMEM;
    sqlite3KeyInfoUnref(mi->pKeyInfo);
    mi->pKeyInfo = pKeyInfo;
    doltlitePartialIndexClear(&mi->part);
    rc = doltlitePartialIndexLoad(pSchemaDb, pMerged, &mi->part);
    if( rc!=SQLITE_OK ) return rc;
    mi->nColumn = pMerged->nKeyCol;
    mi->aiColumn = pMerged->aiColumn;
    mi->iPKey = pTab->iPKey;
    mi->pIdx = pMerged;
  }
  return SQLITE_OK;
}

static int mergeGeneratedPrepare(
  sqlite3 *db, Table *pTab, sqlite3_stmt **ppStmt
){
#ifndef SQLITE_OMIT_GENERATED_COLUMNS
  Parse sParse;
  Vdbe *v;
  int regRecord = pTab->nCol+2;
  char *zAffinity;
  int i, rc;
  u32 savedStrict;

  zAffinity = sqlite3DbMallocRaw(db, pTab->nNVCol+1);
  if( !zAffinity ) return SQLITE_NOMEM;
  sqlite3ParseObjectInit(&sParse, db);
  v = sqlite3GetVdbe(&sParse);
  if( !v ){
    sqlite3DbFree(db, zAffinity);
    sqlite3ParseObjectReset(&sParse);
    return SQLITE_NOMEM;
  }
  sParse.nVar = 2;
  sParse.nTab = 1;
  sParse.nMem = regRecord+pTab->nNVCol;
  sqlite3VdbeAddOp2(v, OP_Variable, 1, regRecord);
  sqlite3VdbeAddOp2(v, OP_Variable, 2, 1);
  sqlite3VdbeAddOp3(v, OP_OpenPseudo, 0, regRecord, pTab->nNVCol);
  for(i=0; i<pTab->nCol; i++){
    int iField;
    int reg = 2+sqlite3TableColumnToStorage(pTab, i);
    if( pTab->aCol[i].colFlags & COLFLAG_GENERATED ) continue;
    if( i==pTab->iPKey ){
      sqlite3VdbeAddOp2(v, OP_Copy, 1, reg);
      continue;
    }
    iField = doltliteTableRecordField(pTab, i);
    sqlite3VdbeAddOp3(v, OP_Column, 0, iField, reg);
    sqlite3ColumnDefault(v, pTab, i, reg);
  }
  savedStrict = pTab->tabFlags & TF_Strict;
  if( savedStrict ) pTab->tabFlags &= ~TF_Strict;
  sqlite3ComputeGeneratedColumns(&sParse, 2, pTab);
  if( savedStrict ) pTab->tabFlags |= savedStrict;
  for(i=0; i<pTab->nNVCol; i++){
    int iCol = HasRowid(pTab) ? sqlite3StorageColumnToTable(pTab, i)
        : sqlite3PrimaryKeyIndex(pTab)->aiColumn[i];
    zAffinity[i] = pTab->aCol[iCol].affinity;
    if( iCol==pTab->iPKey ){
      sqlite3VdbeAddOp2(v, OP_Null, 0, regRecord+1+i);
    }else{
      sqlite3VdbeAddOp2(v, OP_Copy,
          2+sqlite3TableColumnToStorage(pTab, iCol), regRecord+1+i);
    }
  }
  zAffinity[pTab->nNVCol] = 0;
  sqlite3VdbeAddOp4(v, OP_MakeRecord, regRecord+1,
                    pTab->nNVCol, regRecord, zAffinity, P4_DYNAMIC);
  sqlite3VdbeAddOp2(v, OP_ResultRow, regRecord, 1);
  sqlite3VdbeSetNumCols(v, 1);
  sqlite3FinishCoding(&sParse);
  rc = db->mallocFailed ? SQLITE_NOMEM : sParse.rc;
  sqlite3DbFree(db, sParse.zErrMsg);
  sqlite3ParseObjectReset(&sParse);
  if( rc!=SQLITE_DONE ){
    sqlite3_finalize((sqlite3_stmt*)v);
    return rc;
  }
  *ppStmt = (sqlite3_stmt*)v;
  return SQLITE_OK;
#else
  UNUSED_PARAMETER(db);
  UNUSED_PARAMETER(pTab);
  UNUSED_PARAMETER(ppStmt);
  return SQLITE_ERROR;
#endif
}

static int mergeGeneratedRecord(
  sqlite3 *db, Table *pTab, sqlite3_stmt **ppStmt, i64 intKey,
  u8 **ppRecord, int *pnRecord
){
  sqlite3_stmt *pStmt;
  u8 *pOut = 0;
  int nOut = 0;
  int rc;
  if( !pTab ) return SQLITE_OK;
  if( !*ppStmt ){
    rc = mergeGeneratedPrepare(db, pTab, ppStmt);
    if( rc!=SQLITE_OK ) return rc;
  }
  pStmt = *ppStmt;
  rc = sqlite3_bind_blob(pStmt, 1, *ppRecord, *pnRecord, SQLITE_TRANSIENT);
  if( rc==SQLITE_OK ) rc = sqlite3_bind_int64(pStmt, 2, intKey);
  if( rc==SQLITE_OK ) rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    const u8 *pBlob = sqlite3_column_blob(pStmt, 0);
    nOut = sqlite3_column_bytes(pStmt, 0);
    rc = pBlob ? doltliteDupBytes(pBlob, nOut, &pOut) : SQLITE_NOMEM;
  }
  sqlite3_reset(pStmt);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_free(*ppRecord);
  *ppRecord = pOut;
  *pnRecord = nOut;
  return SQLITE_OK;
}

/* Relayout can fill a newly added generated column with its default instead
** of its expression value. Recompute before updating rows or indexes. */
int mergeGeneratedSideRow(
  sqlite3 *db, Table *pTab, sqlite3_stmt **ppStmt, i64 intKey,
  const u8 **ppVal, int *pnVal, u8 **ppOwned
){
  int rc;
  *ppOwned = 0;
  if( !pTab || !*ppVal || *pnVal<=0 ) return SQLITE_OK;
  rc = doltliteDupBytes(*ppVal, *pnVal, ppOwned);
  if( rc!=SQLITE_OK ) return rc;
  rc = mergeGeneratedRecord(db, pTab, ppStmt, intKey, ppOwned, pnVal);
  if( rc!=SQLITE_OK ){
    sqlite3_free(*ppOwned);
    *ppOwned = 0;
    return rc;
  }
  *ppVal = *ppOwned;
  return SQLITE_OK;
}

int mergeFinishRecord(
  sqlite3 *db, Table *pTab, Table *pGenerated, sqlite3_stmt **ppStmt,
  int bIntKey, i64 intKey, u8 **ppRecord, int *pnRecord
){
  int rc = mergeGeneratedRecord(db, pGenerated, ppStmt, intKey,
                                ppRecord, pnRecord);
  if( rc==SQLITE_OK ){
    rc = doltliteCanonicalRowValue(db, pTab, bIntKey, ppRecord, pnRecord);
  }
  return rc;
}

/* Relayout builds rows field by field, so a row can come out wider than
** an insert of the same values would store it. */
int mergeCanonicalRows(sqlite3 *db, Table *pTab, u8 flags, ProllyHash *pRoot){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *cache = doltliteGetCache(db);
  int bIntKey = (flags & PROLLY_NODE_INTKEY)!=0;
  ProllyMutMap mm;
  ProllyCursor cur;
  int res = 0, rc;

  if( !pTab || prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  rc = prollyMutMapInit(&mm, (u8)bIntKey);
  if( rc!=SQLITE_OK ) return rc;
  prollyCursorInit(&cur, cs, cache, pRoot, flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0, *pKey = 0;
    int nVal = 0, nKey = 0, nRec;
    i64 intKey = 0;
    u8 *pRec = 0;

    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK && nVal>0 ){
      nRec = nVal;
      rc = doltliteDupBytes(pVal, nVal, &pRec);
      if( rc==SQLITE_OK ){
        rc = doltliteCanonicalRowValue(db, pTab, bIntKey, &pRec, &nRec);
      }
      if( rc==SQLITE_OK && nRec!=nVal ){
        if( bIntKey ){
          intKey = prollyCursorIntKey(&cur);
        }else{
          prollyCursorKey(&cur, &pKey, &nKey);
        }
        rc = prollyMutMapInsert(&mm, pKey, nKey, intKey, pRec, nRec);
      }
      sqlite3_free(pRec);
    }
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK && !prollyMutMapIsEmpty(&mm) ){
    ProllyMutator mut;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = cs;
    mut.pCache = cache;
    memcpy(&mut.oldRoot, pRoot, sizeof(ProllyHash));
    mut.pEdits = &mm;
    mut.flags = flags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) memcpy(pRoot, &mut.newRoot, sizeof(ProllyHash));
  }
  prollyMutMapFree(&mm);
  return rc;
}

int mergeDefaultRecordInit(sqlite3 *db, Table *pTab, u8 **ppRec, int *pnRec){
  Index *pPk = 0;
  DoltliteSerialValue *aMem = 0;
  sqlite3_value **apVal = 0;
  int nField, i, hasNonNull = 0, rc = SQLITE_OK;

  *ppRec = 0;
  *pnRec = 0;
  if( !db || !pTab || pTab->nNVCol<=0 ) return SQLITE_OK;
  if( HasRowid(pTab) ){
    nField = pTab->nNVCol;
  }else{
    pPk = sqlite3PrimaryKeyIndex(pTab);
    if( !pPk || pPk->nColumn<=0 ) return SQLITE_OK;
    nField = pPk->nColumn;
  }

  for(i=0; i<nField; i++){
    int iCol = HasRowid(pTab) ? sqlite3StorageColumnToTable(pTab, (i16)i)
                              : pPk->aiColumn[i];
    if( iCol>=0 && iCol<pTab->nCol && iCol!=pTab->iPKey
     && !(pTab->aCol[iCol].colFlags & (COLFLAG_PRIMKEY|COLFLAG_GENERATED))
     && pTab->aCol[iCol].iDflt ){
      hasNonNull = 1;
      break;
    }
  }
  if( !hasNonNull ) return SQLITE_OK;

  aMem = sqlite3_malloc64((u64)nField * sizeof(*aMem));
  apVal = sqlite3_malloc64((u64)nField * sizeof(*apVal));
  if( !aMem || !apVal ){
    sqlite3_free(aMem);
    sqlite3_free(apVal);
    return SQLITE_NOMEM;
  }
  memset(aMem, 0, (size_t)nField * sizeof(*aMem));
  memset(apVal, 0, (size_t)nField * sizeof(*apVal));

  hasNonNull = 0;
  for(i=0; i<nField && rc==SQLITE_OK; i++){
    int iCol = HasRowid(pTab) ? sqlite3StorageColumnToTable(pTab, (i16)i)
                              : pPk->aiColumn[i];
    Column *pCol;
    aMem[i].eType = SQLITE_NULL;
    if( iCol<0 || iCol>=pTab->nCol || iCol==pTab->iPKey ) continue;
    pCol = &pTab->aCol[iCol];
    if( (pCol->colFlags & (COLFLAG_PRIMKEY|COLFLAG_GENERATED)) || !pCol->iDflt ){
      continue;
    }
    rc = sqlite3ValueFromExpr(db, sqlite3ColumnExpr(pTab, pCol),
                              SQLITE_UTF8, pCol->affinity, &apVal[i]);
    if( rc!=SQLITE_OK || !apVal[i] ) continue;
    rc = doltliteSerialValueFromSqliteValue(apVal[i], 0, 0, &aMem[i], 0);
    if( rc!=SQLITE_OK ) break;
    if( aMem[i].eType!=SQLITE_NULL ) hasNonNull = 1;
  }

  if( rc==SQLITE_OK && hasNonNull ){
    *ppRec = doltliteBuildRecord(aMem, nField, pnRec);
    if( !*ppRec ) rc = SQLITE_NOMEM;
  }

  for(i=0; i<nField; i++) sqlite3ValueFree(apVal[i]);
  sqlite3_free(apVal);
  sqlite3_free(aMem);
  return rc;
}

int mergeDefaultRecordInitFromColInfo(
  const DoltliteColInfo *ci,
  u8 **ppRec,
  int *pnRec
){
  DoltliteSerialValue *aMem = 0;
  int nField = 0, i, hasNonNull = 0;

  *ppRec = 0;
  *pnRec = 0;
  if( !ci || !ci->aDefault || ci->nCol<=0 ) return SQLITE_OK;
  for(i=0; i<ci->nCol; i++){
    int slot = ci->aColToRec ? ci->aColToRec[i] : i;
    if( slot<0 ) continue;
    if( slot+1>nField ) nField = slot + 1;
    if( ci->bHasRowid && i==ci->iPkCol ) continue;
    if( !ci->bHasRowid && slot<ci->nPk ) continue;
    if( ci->aDefault[i].eType!=SQLITE_NULL ) hasNonNull = 1;
  }
  if( !hasNonNull || nField<=0 ) return SQLITE_OK;

  aMem = sqlite3_malloc64((u64)nField * sizeof(*aMem));
  if( !aMem ) return SQLITE_NOMEM;
  memset(aMem, 0, (size_t)nField * sizeof(*aMem));
  for(i=0; i<nField; i++) aMem[i].eType = SQLITE_NULL;

  for(i=0; i<ci->nCol; i++){
    int slot = ci->aColToRec ? ci->aColToRec[i] : i;
    if( slot<0 || slot>=nField ) continue;
    if( ci->bHasRowid && i==ci->iPkCol ) continue;
    if( !ci->bHasRowid && slot<ci->nPk ) continue;
    if( ci->aDefault[i].eType!=SQLITE_NULL ) aMem[slot] = ci->aDefault[i];
  }

  *ppRec = doltliteBuildRecord(aMem, nField, pnRec);
  sqlite3_free(aMem);
  if( !*ppRec ){
    *pnRec = 0;
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

int canFastMerge(
  sqlite3 *db,
  const char *zName,
  int schemaUnchangedBothSides
){
  Table *pTab;
  FKey *pFK;
  int i;

  if( !schemaUnchangedBothSides ) return 0;
  if( !zName || !db ) return 0;

  pTab = sqlite3FindTable(db, zName, "main");
  if( !pTab ) return 0;
  if( !HasRowid(pTab) ) return 0;
  if( pTab->tabFlags & TF_HasStored ) return 0;

  if( pTab->pCheck && pTab->pCheck->nExpr>0 ) return 0;

  for(i=0; i<pTab->nCol; i++){
    Column *pCol = &pTab->aCol[i];
    if( (pCol->colFlags & COLFLAG_PRIMKEY)!=0 ) continue;
    if( pCol->notNull!=OE_None ) return 0;
  }

  for(pFK=pTab->u.tab.pFKey; pFK; pFK=pFK->pNextFrom){
    if( pFK->aAction[0]!=OE_None || pFK->aAction[1]!=OE_None ) return 0;
  }
  for(pFK=sqlite3FkReferences(pTab); pFK; pFK=pFK->pNextTo){
    if( pFK->aAction[0]!=OE_None || pFK->aAction[1]!=OE_None ) return 0;
  }

  return 1;
}

static int mergePass1MatchIndexTriplet(
  MergeCatalogCtx *c, const char *zTable, const MergeIndexInfo *mi,
  struct TableEntry **ppAnc, struct TableEntry **ppOurs,
  struct TableEntry **ppTheirs
){
  Index *pIdx = mi->pIdx;
  struct TableEntry *pA, *pO, *pT;
  if( !pIdx || !pIdx->zName ) return 0;
  if( hasSchemaConflictObject(*c->ppConflictTables,
                              *c->pnConflictTables, pIdx->zName) ) return 0;
  if( schemaEntryChangedByType(c->aAncSchema, c->nAncSchema,
          c->aOursSchema, c->nOursSchema, "index", pIdx->zName)
   || schemaEntryChangedByType(c->aAncSchema, c->nAncSchema,
          c->aTheirsSchema, c->nTheirsSchema, "index", pIdx->zName) ) return 0;
  pA = findCatalogEntryBySchemaObject(c->aAnc, c->nAnc,
           c->aAncSchema, c->nAncSchema, "index", pIdx->zName, zTable);
  pO = findCatalogEntryBySchemaObject(c->aOurs, c->nOurs,
           c->aOursSchema, c->nOursSchema, "index", pIdx->zName, zTable);
  pT = findCatalogEntryBySchemaObject(c->aTheirs, c->nTheirs,
           c->aTheirsSchema, c->nTheirsSchema, "index", pIdx->zName, zTable);
  if( !pA || !pO || !pT || pO->iTable!=mi->iTable ) return 0;
  if( prollyHashCompare(&pA->schemaHash, &pO->schemaHash)!=0
   || prollyHashCompare(&pA->schemaHash, &pT->schemaHash)!=0 ) return 0;
  if( pA->flags!=pO->flags || pT->flags!=pO->flags
   || (pO->flags & PROLLY_NODE_INTKEY)!=0 ) return 0;
  if( ppAnc ) *ppAnc = pA;
  if( ppOurs ) *ppOurs = pO;
  if( ppTheirs ) *ppTheirs = pT;
  return 1;
}

/* Stream the primary table and matching secondary indexes through
** prollyThreeWayMergeFast. Because every rowid-table secondary index key
** carries rowid as its suffix, distinct rows occupy disjoint index keys;
** when the primary table fast-merges cleanly with identical schema and
** index definitions across anc/ours/theirs, each secondary index's merged
** tree equals the direct 3-way merge of its anc/ours/theirs trees. */
int mergePass1TryFastMerge(
  MergeCatalogCtx *c, const char *zName,
  struct TableEntry *pOurs, struct TableEntry *pAnc,
  const ProllyHash *pTheirsRoot, struct TableEntry *pTheirsEntry,
  int ourSchemaChanged, int theirSchemaChanged,
  MergeIndexInfo *aIdxInfo, int nIdxInfo,
  ProllyHash *pMergedTableRoot, int *pHandled
){
  ChunkStore *cs;
  ProllyCache *cache;
  Table *pTab;
  Index *pIdx;
  int nTabIdx = 0, primaryHandled = 0, ix, rc;

  *pHandled = 0;
  if( doltliteVirtualBaseMergeTouches(c->db, zName)
   || !pAnc->zName || sqlite3_stricmp(pAnc->zName, zName)!=0
   || !pTheirsEntry->zName || sqlite3_stricmp(pTheirsEntry->zName, zName)!=0
   || pOurs->flags!=pAnc->flags || pTheirsEntry->flags!=pOurs->flags
   || prollyHashCompare(&pOurs->schemaHash, &pAnc->schemaHash)!=0
   || prollyHashCompare(&pTheirsEntry->schemaHash, &pAnc->schemaHash)!=0 ){
    return SQLITE_OK;
  }
  pTab = sqlite3FindTable(c->db, zName, "main");
  if( !pTab ) return SQLITE_OK;
  for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext) nTabIdx++;
  if( nTabIdx!=nIdxInfo ) return SQLITE_OK;
  for(ix=0; ix<nIdxInfo; ix++){
    if( !mergePass1MatchIndexTriplet(c, zName, &aIdxInfo[ix], 0, 0, 0) ){
      return SQLITE_OK;
    }
  }

  cs = doltliteGetChunkStore(c->db);
  cache = doltliteGetCache(c->db);
  rc = prollyThreeWayMergeFast(cs, cache, &pAnc->root, &pOurs->root,
      pTheirsRoot, pOurs->flags, pMergedTableRoot, &primaryHandled);
  if( rc!=SQLITE_OK || !primaryHandled ) return rc;

  for(ix=0; ix<nIdxInfo; ix++){
    struct TableEntry *pA = 0, *pO = 0, *pT = 0;
    int idxHandled = 0;
    mergePass1MatchIndexTriplet(c, zName, &aIdxInfo[ix], &pA, &pO, &pT);
    rc = prollyThreeWayMergeFast(cs, cache, &pA->root, &pO->root, &pT->root,
        pO->flags ? pO->flags : (u8)PROLLY_NODE_BLOBKEY,
        &aIdxInfo[ix].mergedRoot, &idxHandled);
    if( rc!=SQLITE_OK || !idxHandled ) return rc;
  }
  *pHandled = 1;
  return SQLITE_OK;
}

/* Without column tags a column is matched by name, so a rename onto a name
** another ancestor column had (a swap, or b->c then a->b) would route the
** other side's cells into the wrong column. A name that moved slots can
** also come from dropping and re-adding a column; refuse only when a row the
** side kept rules that out. Fewer columns are the same trap when the rename
** took a dropped column's name: the kept cells no longer match that name.
** Only the incoming side is refused then. The branch that did the rename
** still accepts the other side's rows, mapped by those cells. */
int mergePass1CheckRenameReusingColumnName(MergePass1Ctx *c){
  int side, i, j;

  for(side=0; side<2; side++){
    SchemaEntry *aRen = side ? c->aTheirsSchema : c->aOursSchema;
    int nRen = side ? c->nTheirsSchema : c->nOursSchema;
    SchemaEntry *aOth = side ? c->aOursSchema : c->aTheirsSchema;
    int nOth = side ? c->nOursSchema : c->nTheirsSchema;
    struct TableEntry *aRenCat = side ? c->aTheirs : c->aOurs;
    int nRenCat = side ? c->nTheirs : c->nOurs;
    struct TableEntry *aOthCat = side ? c->aOurs : c->aTheirs;
    int nOthCat = side ? c->nOurs : c->nTheirs;

    for(i=0; i<c->nAncSchema; i++){
      const char *zTable = c->aAncSchema[i].zName;
      SchemaEntry *pRenSe, *pOthSe;
      struct TableEntry *pAncCat, *pRenCatEnt, *pOthCatEnt;
      ParsedColumn *aAncCols = 0, *aRenCols = 0;
      int nAncCols = 0, nRenCols = 0;
      const char *zMoved = 0;
      int bKept = 0;
      int bReuseDecided = 0;
      int rc;

      if( !zTable || !c->aAncSchema[i].zType ) continue;
      if( strcmp(c->aAncSchema[i].zType, "table")!=0 ) continue;
      pRenSe = findSchemaEntry(aRen, nRen, zTable);
      pOthSe = findSchemaEntry(aOth, nOth, zTable);
      if( !pRenSe || !pOthSe || !pRenSe->zSql || !pOthSe->zSql ) continue;
      if( strcmp(pRenSe->zSql, c->aAncSchema[i].zSql)==0 ) continue;
      if( strcmp(pRenSe->zSql, pOthSe->zSql)==0 ) continue;
      pAncCat = doltliteFindTableByNameNoCase(c->aAnc, c->nAnc, zTable);
      pRenCatEnt = doltliteFindTableByNameNoCase(aRenCat, nRenCat, zTable);
      pOthCatEnt = doltliteFindTableByNameNoCase(aOthCat, nOthCat, zTable);
      if( !pAncCat || !pRenCatEnt || !pOthCatEnt ) continue;
      if( strcmp(pOthSe->zSql, c->aAncSchema[i].zSql)==0
       && prollyHashCompare(&pAncCat->root, &pOthCatEnt->root)==0 ){
        continue;
      }
      if( parseColumns(c->aAncSchema[i].zSql, &aAncCols, &nAncCols)!=SQLITE_OK ){
        continue;
      }
      if( parseColumns(pRenSe->zSql, &aRenCols, &nRenCols)!=SQLITE_OK ){
        freeColumns(aAncCols, nAncCols);
        continue;
      }
      if( nRenCols>=nAncCols ){
        for(j=0; j<nAncCols && !zMoved; j++){
          int k;
          if( sqlite3_stricmp(aRenCols[j].zName, aAncCols[j].zName)==0 ) continue;
          k = parsedColumnIndexByName(aAncCols, nAncCols, aRenCols[j].zName);
          if( k>=0 && k!=j ) zMoved = aRenCols[j].zName;
        }
      }else if( side==1 ){
        char *zReuse = 0;
        rc = mergeRenameHoldingDroppedName(
            c->db, &pAncCat->root, &pRenCatEnt->root,
            pAncCat->flags, pRenCatEnt->flags,
            c->aAncSchema[i].zSql, pRenSe->zSql, zTable,
            0, 0, &zReuse);
        if( rc!=SQLITE_OK ){
          freeColumns(aAncCols, nAncCols);
          freeColumns(aRenCols, nRenCols);
          return rc;
        }
        if( zReuse ){
          int kReuse = parsedColumnIndexByName(aRenCols, nRenCols, zReuse);
          sqlite3_free(zReuse);
          if( kReuse>=0 ){
            zMoved = aRenCols[kReuse].zName;
            bKept = 1;
            bReuseDecided = 1;
          }
        }
      }
      rc = SQLITE_OK;
      if( zMoved && !bReuseDecided ){
        rc = mergeSchemaReusesColumnSlots(c->db,
            &pAncCat->root, &pRenCatEnt->root,
            pAncCat->flags, pRenCatEnt->flags,
            c->aAncSchema[i].zSql, pRenSe->zSql, zTable,
            strcmp(pOthSe->zSql, c->aAncSchema[i].zSql)==0, &bKept);
      }

      if( rc==SQLITE_OK && zMoved && c->pzErrMsg && bKept ){
        sqlite3_free(*c->pzErrMsg);
        *c->pzErrMsg = sqlite3_mprintf(
            "cannot %s: table '%s' renames a column to '%s', a name another "
            "of its columns had, so the column each change belongs to is "
            "ambiguous; make the same renames on both branches first",
            c->bBranchMerge ? "merge" : "apply", zTable, zMoved);
      }
      freeColumns(aAncCols, nAncCols);
      freeColumns(aRenCols, nRenCols);
      if( rc!=SQLITE_OK ) return rc;
      if( zMoved && bKept ) return SQLITE_ERROR;
    }
  }
  return SQLITE_OK;
}

#endif
