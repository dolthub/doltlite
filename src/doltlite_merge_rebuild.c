#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"
#include "vdbeInt.h"

/* A side column standing where an ancestor column of the same definition
** stood reads as a rename, but a drop followed by an add leaves the same
** schema. The side's own rows tell them apart: a renamed column still holds
** the ancestor's values. *pbLost is set when some such column had values in
** the ancestor's rows and this side kept none of them, so it was dropped.
** Rows with nothing to show, or no shared rows, leave it a rename.
** aGuess[i] names the ancestor column for side column i, or is NULL to
** take every same-slot candidate; aLost[i], when given, flags each one. */
typedef struct RenamedLostCtx RenamedLostCtx;
struct RenamedLostCtx {
  const DoltliteColInfo *pAncCi;
  const DoltliteColInfo *pSideCi;
  const int *aFrom;
  u8 *aSeen;
  int nSide;
  int nOpen;
};

static int renamedLostRowCb(
  const u8 *pAncVal, int nAncVal, const DoltliteRecordInfo *pAncInfo,
  const u8 *pSideVal, int nSideVal, const DoltliteRecordInfo *pSideInfo,
  void *pCtx
){
  RenamedLostCtx *p = (RenamedLostCtx*)pCtx;
  int i;
  for(i=0; i<p->nSide; i++){
    int a, b;
    if( p->aFrom[i]<0 || p->aSeen[i]==1 ) continue;
    a = mergeReaderRecordSlot(p->pAncCi, p->aFrom[i]);
    b = mergeReaderRecordSlot(p->pSideCi, i);
    if( a<0 || b<0 || a>=pAncInfo->nField || pAncInfo->aType[a]==0 ) continue;
    if( mergeStoredFieldsEqual(pAncVal, nAncVal, pAncInfo, a,
                               pSideVal, nSideVal, pSideInfo, b) ){
      p->aSeen[i] = 1;
      p->nOpen--;
    }else{
      p->aSeen[i] = 2;
    }
  }
  return p->nOpen>0 ? SQLITE_OK : SQLITE_DONE;
}

int mergeRenamedValuesLost(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pSideRoot,
  u8 ancFlags, u8 sideFlags,
  const char *zAncSql, const char *zSideSql, const char *zTable,
  const int *aGuess, u8 *aLost, int *pbLost
){
  ParsedColumn *aAnc = 0, *aSide = 0;
  DoltliteColInfo ancCi, sideCi;
  int *aFrom = 0;
  u8 *aSeen = 0;
  int nAnc = 0, nSide = 0, nOpen = 0, i, rc;

  *pbLost = 0;
  memset(&ancCi, 0, sizeof(ancCi));
  memset(&sideCi, 0, sizeof(sideCi));
  if( !pAncRoot || !pSideRoot || prollyHashIsEmpty(pAncRoot)
   || prollyHashIsEmpty(pSideRoot)
   || ((ancFlags ^ sideFlags) & PROLLY_NODE_INTKEY)!=0 ){
    return SQLITE_OK;
  }
  rc = parseColumns(zAncSql, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(zSideSql, &aSide, &nSide);
  if( rc!=SQLITE_OK || nSide==0 ) goto done;
  aFrom = sqlite3_malloc64((u64)nSide*sizeof(int));
  aSeen = sqlite3_malloc64((u64)nSide);
  if( !aFrom || !aSeen ){ rc = SQLITE_NOMEM; goto done; }
  memset(aSeen, 0, (size_t)nSide);
  for(i=0; i<nSide; i++){
    if( aGuess ){
      aFrom[i] = aGuess[i];
    }else{
      aFrom[i] = i<nAnc
          && parsedColumnIndexByName(aAnc, nAnc, aSide[i].zName)<0
          && parsedColumnIndexByName(aSide, nSide, aAnc[i].zName)<0
          && parsedColumnDefinitionsMatch(&aSide[i], &aAnc[i]) ? i : -1;
    }
    if( aFrom[i]>=nAnc ) aFrom[i] = -1;
    if( aFrom[i]>=0 ) nOpen++;
  }
  if( nOpen==0 ) goto done;
  rc = mergeLoadReaderColumns(zAncSql, zTable, &ancCi);
  if( rc==SQLITE_OK ) rc = mergeLoadReaderColumns(zSideSql, zTable, &sideCi);
  if( rc!=SQLITE_OK || ancCi.nCol!=nAnc || sideCi.nCol!=nSide ) goto done;
  {
    RenamedLostCtx ctx;
    ctx.pAncCi = &ancCi;
    ctx.pSideCi = &sideCi;
    ctx.aFrom = aFrom;
    ctx.aSeen = aSeen;
    ctx.nSide = nSide;
    ctx.nOpen = nOpen;
    rc = mergeWalkSharedRows(db, pAncRoot, pSideRoot, ancFlags, sideFlags,
                             MERGE_WALK_PARSE_STRICT, renamedLostRowCb, &ctx);
  }
  for(i=0; rc==SQLITE_OK && i<nSide; i++){
    if( aLost ) aLost[i] = aSeen[i]==2;
    if( aSeen[i]==2 ) *pbLost = 1;
  }
done:
  doltliteFreeColInfo(&ancCi);
  doltliteFreeColInfo(&sideCi);
  freeColumns(aAnc, nAnc);
  freeColumns(aSide, nSide);
  sqlite3_free(aFrom);
  sqlite3_free(aSeen);
  return rc;
}

/* Assembly of the merged catalog's schema rows: the master root is
** rewritten from the merge's own schema arrays so the serialized blob
** never depends on this connection's live schema. */

static Pgno remapSchemaRootpage(
  SchemaRootpageRemap *aRemap,
  int nRemap,
  Pgno iRootpage
){
  int i;
  for(i=0; i<nRemap; i++){
    if( aRemap[i].oldPg==iRootpage ) return aRemap[i].newPg;
  }
  return iRootpage;
}

static int tableSqlClusteredPkAutoindex(
  const char *zSql,
  const char *zName,
  char **pzName
){
  sqlite3 *tmp = 0;
  InitData initData;
  char *zErr = 0;
  char *azRow[5];
  Table *pTab;
  int rc;

  *pzName = 0;
  /* Open READONLY so the scratch :memory: db never seeds a DoltLite commit. */
  rc = sqlite3_open_v2(":memory:", &tmp, SQLITE_OPEN_READONLY, 0);
  if( rc==SQLITE_OK ){
    sqlite3_mutex_enter(tmp->mutex);
    rc = sqlite3Init(tmp, &zErr);
    if( rc==SQLITE_OK ){
      memset(&initData, 0, sizeof(initData));
      initData.db = tmp;
      initData.pzErrMsg = &zErr;
      azRow[0] = "table";
      azRow[1] = (char*)zName;
      azRow[2] = (char*)zName;
      azRow[3] = "2";
      azRow[4] = (char*)zSql;
      tmp->init.busy = 1;
      sqlite3InitCallback(&initData, 5, azRow, 0);
      tmp->init.busy = 0;
      rc = initData.rc;
      pTab = sqlite3FindTable(tmp, zName, "main");
      if( !pTab && rc==SQLITE_OK ) rc = SQLITE_CORRUPT;
      if( rc==SQLITE_OK ){
        Index *pPk = sqlite3PrimaryKeyIndex(pTab);
        if( IsDoltClusteredPk(pTab) && pTab->iPKey<0 && pPk ){
          *pzName = sqlite3_mprintf("%s", pPk->zName);
          if( !*pzName ) rc = SQLITE_NOMEM;
        }
      }
    }
    sqlite3DbFree(tmp, zErr);
    sqlite3_mutex_leave(tmp->mutex);
  }
  sqlite3_close(tmp);
  return rc;
}

static u8 *mergeBuildSchemaCatalogRecord(
  const char *zType,
  const char *zName,
  const char *zTblName,
  i64 iRootpage,
  const char *zSql,
  int *pnOut
){
  DoltliteSerialValue aMem[5];

  memset(aMem, 0, sizeof(aMem));

  aMem[0].eType = SQLITE_TEXT;    aMem[0].p = zType;    aMem[0].n = (int)strlen(zType);
  aMem[1].eType = SQLITE_TEXT;    aMem[1].p = zName;    aMem[1].n = (int)strlen(zName);
  aMem[2].eType = SQLITE_TEXT;    aMem[2].p = zTblName; aMem[2].n = (int)strlen(zTblName);
  aMem[3].eType = SQLITE_INTEGER; aMem[3].i = iRootpage;
  if( zSql ){
    aMem[4].eType = SQLITE_TEXT;
    aMem[4].p = zSql;
    aMem[4].n = (int)strlen(zSql);
  }else{
    aMem[4].eType = SQLITE_NULL;
    aMem[4].p = 0;
    aMem[4].n = 0;
  }

  return doltliteBuildRecord(aMem, 5, pnOut);
}

static SchemaEntry *mergedSchemaChoice(
  sqlite3 *db,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  MergeConflictTable *aConflictTables, int nConflictTables,
  const char *zType, const char *zName
){
  SchemaEntry *pAnc = findSchemaEntryInNamespace(aAncSchema, nAncSchema, zType, zName);
  SchemaEntry *pOurs = findSchemaEntryInNamespace(aOursSchema, nOursSchema, zType, zName);
  SchemaEntry *pTheirs = findSchemaEntryInNamespace(aTheirsSchema, nTheirsSchema, zType, zName);
  int oursChanged = schemaEntryChangedByType(aAncSchema, nAncSchema,
                                             aOursSchema, nOursSchema, zType, zName);
  int theirsChanged = schemaEntryChangedByType(aAncSchema, nAncSchema,
                                               aTheirsSchema, nTheirsSchema, zType, zName);
  int isTrig = zType && sqlite3_stricmp(zType, "trigger")==0;
  if( isTrig ){
    if( hasTriggerSchemaConflict(aConflictTables, nConflictTables, zName) ){
      return pOurs;
    }
  }else if( hasSchemaConflictObject(aConflictTables, nConflictTables, zName)
   || hasSchemaConflictTable(aConflictTables, nConflictTables, zName)
   || mergeShadowHasVtabSchemaConflict(db, aOursSchema, nOursSchema,
                                       aConflictTables, nConflictTables, zName)
   || mergeShadowHasVtabSchemaConflict(db, aTheirsSchema, nTheirsSchema,
                                       aConflictTables, nConflictTables, zName) ){
    return pOurs;
  }
  if( oursChanged && !theirsChanged ) return pOurs;
  if( theirsChanged && !oursChanged ) return pTheirs;
  /* Both sides dropped it: ancestor fallback would resurrect it. */
  if( oursChanged && theirsChanged && !pOurs && !pTheirs ) return 0;
  if( pOurs ) return pOurs;
  if( pTheirs ) return pTheirs;
  return pAnc;
}

static int indexIdentEq(const char *z, int n, const char *zName){
  if( n>=2 && (z[0]=='"' || z[0]=='`' || z[0]=='[') ){
    char q = z[0];
    char qEnd = (q=='[') ? ']' : q;
    int i = 1, j = 0;
    while( i<n-1 ){
      char c = z[i++];
      if( q!='[' && c==q && i<n-1 && z[i]==q ) i++;
      if( zName[j]==0
       || sqlite3UpperToLower[(u8)c]!=sqlite3UpperToLower[(u8)zName[j]] ){
        return 0;
      }
      j++;
    }
    return z[n-1]==qEnd && zName[j]==0;
  }
  return (int)strlen(zName)==n && sqlite3_strnicmp(z, zName, n)==0;
}

static int isIndexColIdentToken(const char *z, int type){
  if( type==TK_ID ) return 1;
  if( !sqlite3Isalpha((u8)*z) ) return 0;
  switch( type ){
    case TK_BLOB: case TK_WHERE: case TK_COLLATE: case TK_ASC: case TK_DESC:
    case TK_AND: case TK_OR: case TK_NOT: case TK_NULL: case TK_IS:
    case TK_IN: case TK_CASE: case TK_WHEN: case TK_THEN: case TK_ELSE:
    case TK_END: case TK_LIKE_KW: case TK_MATCH: case TK_BETWEEN:
    case TK_CAST: case TK_AS: case TK_NULLS: case TK_FIRST: case TK_LAST:
    case TK_ISNULL: case TK_NOTNULL: case TK_ESCAPE: case TK_CTIME_KW:
    case TK_DISTINCT: case TK_FROM: case TK_EXISTS:
      return 0;
    default:
      return 1;
  }
}

static int retargetIndexSqlToRenamedSlots(
  sqlite3 *db,
  const char *zIndexSql,
  const SchemaEntry *pSource,
  const SchemaEntry *pNew,
  const ProllyHash *pSourceCatalog,
  struct TableEntry *aMerged, int nMerged,
  char **pzOut
){
  ParsedColumn *aAnc = 0, *aNew = 0;
  int nAnc = 0, nNew = 0, i, changed = 0, bSlots = 0;
  int *aMap = 0;
  sqlite3_str *pOut = 0;
  const char *z;
  struct TableEntry *aSource = 0, *pSourceEntry, *pNewEntry;
  int nSource = 0;
  int rc;

  *pzOut = 0;
  rc = parseColumns(pSource->zSql, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(pNew->zSql, &aNew, &nNew);
  if( rc!=SQLITE_OK || nAnc!=nNew ) goto retarget_done;
  for(i=0; i<nAnc; i++){
    if( !parsedColumnDefinitionsMatch(&aNew[i], &aAnc[i]) ) goto retarget_done;
    if( sqlite3_stricmp(aAnc[i].zName, aNew[i].zName)!=0 ) changed = 1;
  }
  if( !changed ) goto retarget_done;
  pNewEntry = doltliteFindTableByNameNoCase(aMerged, nMerged, pNew->zName);
  if( !pNewEntry ) goto retarget_done;
  rc = doltliteLoadCatalog(db, pSourceCatalog, &aSource, &nSource, 0);
  if( rc!=SQLITE_OK ) goto retarget_done;
  pSourceEntry = doltliteFindTableByNumber(aSource, nSource, pSource->iRootpage);
  if( !pSourceEntry ){ rc = SQLITE_CORRUPT; goto retarget_done; }
  rc = mergeSchemaReusesColumnSlots(db, &pSourceEntry->root, &pNewEntry->root,
      pSourceEntry->flags, pNewEntry->flags, pSource->zSql, pNew->zSql,
      pNew->zName, 1, &bSlots);
  if( rc!=SQLITE_OK ) goto retarget_done;
  aMap = sqlite3_malloc64((u64)nNew*sizeof(*aMap));
  if( !aMap ){ rc = SQLITE_NOMEM; goto retarget_done; }
  if( bSlots ){
    for(i=0; i<nNew; i++) aMap[i] = i;
  }else{
    mergeMapColumnsToAncestor(aAnc, nAnc, aNew, nNew, aMap);
  }
  pOut = sqlite3_str_new(0);
  if( !pOut ){ rc = SQLITE_NOMEM; goto retarget_done; }
  z = zIndexSql;
  {
    int inBody = 0;
    int afterCollate = 0;
    while( *z ){
      int type, nTok, slot = -1;
      nTok = sqlite3GetToken((const u8*)z, &type);
      if( nTok<=0 ) break;
      if( !inBody ){
        sqlite3_str_append(pOut, z, nTok);
        if( type==TK_LP ) inBody = 1;
        z += nTok;
        continue;
      }
      if( type==TK_SPACE || type==TK_COMMENT ){
        sqlite3_str_append(pOut, z, nTok);
        z += nTok;
        continue;
      }
      if( afterCollate ){
        afterCollate = 0;
        sqlite3_str_append(pOut, z, nTok);
        z += nTok;
        continue;
      }
      if( type==TK_COLLATE || type==TK_AS ){
        afterCollate = 1;
        sqlite3_str_append(pOut, z, nTok);
        z += nTok;
        continue;
      }
      if( isIndexColIdentToken(z, type) ){
        const char *zNext = z + nTok;
        int nextType = 0;
        while( *zNext ){
          int nNext = sqlite3GetToken((const u8*)zNext, &nextType);
          if( nNext<=0 ) break;
          if( nextType!=TK_SPACE && nextType!=TK_COMMENT ) break;
          zNext += nNext;
        }
        if( nextType!=TK_LP ){
          for(i=0; i<nNew; i++){
            if( aMap[i]>=0
             && sqlite3_stricmp(aAnc[aMap[i]].zName, aNew[i].zName)!=0
             && indexIdentEq(z, nTok, aAnc[aMap[i]].zName) ){
              slot = i;
              break;
            }
          }
        }
      }
      if( slot>=0 ){
        sqlite3_str_appendf(pOut, "\"%w\"", aNew[slot].zName);
      }else{
        sqlite3_str_append(pOut, z, nTok);
      }
      z += nTok;
    }
  }
  *pzOut = sqlite3_str_finish(pOut);
  if( !*pzOut ) rc = SQLITE_NOMEM;
retarget_done:
  doltliteFreeCatalog(aSource, nSource);
  sqlite3_free(aMap);
  freeColumns(aAnc, nAnc);
  freeColumns(aNew, nNew);
  return rc;
}

static int retargetRelayoutIndexBeforeActions(
  sqlite3 *db, SchemaEntry *pIndex, const SchemaEntry *pTable,
  const ProllyHash *pSourceCatalog,
  SchemaMergeAction *aActions, int nActions,
  char ***pazReindex, int *pnReindex
){
  SchemaEntry *aSource = 0, *pSource;
  int nSource = 0;
  ParsedColumn *aCol = 0, *aSrcCol = 0;
  int nCol = 0, nSrcCol = 0, i, j, rc = SQLITE_OK, bRewrite = 0;
  sqlite3 *tmp = 0;
  sqlite3_stmt *stmt = 0;

  if( !pTable || !pTable->zSql || !pIndex->zSql ) return SQLITE_OK;
  for(i=0; i<nActions; i++){
    SchemaMergeAction *pAction = &aActions[i];
    if( sqlite3_stricmp(pAction->zTableName, pTable->zName)!=0
     || pAction->nRenameColumns==0 ) continue;
    if( !aCol ){
      rc = parseColumns(pTable->zSql, &aCol, &nCol);
      if( rc!=SQLITE_OK ) goto done;
    }
    for(j=0; j+1<pAction->nRenameColumns; j+=2){
      const char *zOld = pAction->azRenameColumns[j];
      const char *zNew = pAction->azRenameColumns[j+1];
      Table *pSrcTable;
      char *zSql;
      int bUses;
      if( parsedColumnIndexByName(aCol, nCol, zOld)<0
       || parsedColumnIndexByName(aCol, nCol, zNew)>=0 ) continue;
      rc = mergeIndexNamesColumn(pIndex->zSql, zNew, &bUses);
      if( rc!=SQLITE_OK ) goto done;
      if( !bUses ) continue;
      if( !tmp ){
        rc = loadSchemaFromCatalog(db, doltliteGetChunkStore(db),
            doltliteGetCache(db), pSourceCatalog, &aSource, &nSource);
        if( rc!=SQLITE_OK ) goto done;
        pSource = findSchemaEntry(aSource, nSource, pIndex->zTblName);
        if( !pSource || !pSource->zSql ){ rc = SQLITE_CORRUPT; goto done; }
        rc = parseColumns(pSource->zSql, &aSrcCol, &nSrcCol);
        if( rc!=SQLITE_OK ) goto done;
        rc = doltliteOpenScratchTable(db, pSource->zSql, pIndex->zTblName,
                                      &tmp, &pSrcTable);
        if( rc!=SQLITE_OK ) goto done;
      }else{
        rc = doltlitePrimeSchemaCache(tmp);
        if( rc!=SQLITE_OK ) goto done;
        pSrcTable = sqlite3FindTable(tmp, pIndex->zTblName, "main");
        if( !pSrcTable ){ rc = SQLITE_CORRUPT; goto done; }
      }
      if( sqlite3ColumnIndex(pSrcTable, zNew)<0
       || sqlite3ColumnIndex(pSrcTable, zOld)>=0 ) continue;
      if( !bRewrite ){
        rc = sqlite3_exec(tmp, pIndex->zSql, 0, 0, 0);
        if( rc!=SQLITE_OK ) goto done;
        bRewrite = 1;
      }
      zSql = sqlite3_mprintf("ALTER TABLE \"%w\" RENAME COLUMN \"%w\" TO \"%w\"",
                             pIndex->zTblName, zNew, zOld);
      if( !zSql ){ rc = SQLITE_NOMEM; goto done; }
      rc = sqlite3_exec(tmp, zSql, 0, 0, 0);
      sqlite3_free(zSql);
      if( rc!=SQLITE_OK ) goto done;
    }
  }
  if( bRewrite ){
    rc = sqlite3_prepare_v2(tmp,
        "SELECT sql FROM main.sqlite_schema WHERE type='index' AND name=? COLLATE NOCASE",
        -1, &stmt, 0);
    if( rc==SQLITE_OK ) rc = sqlite3_bind_text(stmt, 1, pIndex->zName, -1, SQLITE_STATIC);
    if( rc==SQLITE_OK ){
      rc = sqlite3_step(stmt);
      if( rc==SQLITE_ROW ){
        char *zSql = sqlite3_mprintf("%s", sqlite3_column_text(stmt, 0));
        if( !zSql ){ rc = SQLITE_NOMEM; goto done; }
        sqlite3_free(pIndex->zSql);
        pIndex->zSql = zSql;
        rc = mergeAppendReindexName(pazReindex, pnReindex, pIndex->zName);
      }else if( rc==SQLITE_DONE ){
        rc = SQLITE_CORRUPT;
      }
    }
  }
done:
  sqlite3_finalize(stmt);
  sqlite3_close(tmp);
  freeColumns(aCol, nCol);
  freeColumns(aSrcCol, nSrcCol);
  freeSchemaEntries(aSource, nSource);
  return rc;
}

static int appendMergedSchemaCatalogRecord(
  sqlite3 *db,
  ProllyHash *pRoot,
  u8 flags,
  i64 iRowid,
  const SchemaEntry *pSe,
  Pgno iRootpage
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  u8 *pRec = 0;
  int nRec = 0;
  int rc;

  if( !pSe || !pSe->zName || !pSe->zType ) return SQLITE_OK;
  pRec = mergeBuildSchemaCatalogRecord(pSe->zType, pSe->zName,
                                  pSe->zTblName ? pSe->zTblName : pSe->zName,
                                  (i64)iRootpage, pSe->zSql, &nRec);
  if( !pRec ) return SQLITE_NOMEM;
  rc = prollyMutateInsert(cs, pCache, pRoot, flags, 0, 0,
                          iRowid, pRec, nRec, pRoot);
  sqlite3_free(pRec);
  return rc;
}

/* A UNIQUE constraint's autoindex exists only while the table definition
** declares the constraint. The merged table may be the other side's, or
** ours kept through a schema conflict, and then the row would name an
** index the schema cannot load. Unknown when the definition does not
** compile on its own. */
static int tableSqlLacksIndex(const char *zSql, const char *zIndex){
  sqlite3 *tmp = 0;
  int bLacks = 0;
  if( doltliteOpenScratchTable(0, zSql, 0, &tmp, 0)==SQLITE_OK ){
    bLacks = sqlite3FindIndex(tmp, zIndex, "main")==0;
  }
  sqlite3_close(tmp);
  return bLacks;
}

static int appendMergedHiddenIndexRow(
  MergeCatalogCtx *c,
  ProllyHash *pRoot,
  u8 flags,
  i64 *piNextRowid,
  const char *zName
){
  SchemaEntry *pSe;
  SchemaEntry *pTblSe;
  Pgno iRootpage;
  struct TableEntry *pTable;
  MergeConflictTable *aConflictTables = *c->ppConflictTables;
  int nConflictTables = *c->pnConflictTables;

  if( !zName ) return SQLITE_OK;
  pSe = mergedSchemaChoice(c->db, c->aAncSchema, c->nAncSchema,
                           c->aOursSchema, c->nOursSchema,
                           c->aTheirsSchema, c->nTheirsSchema,
                           aConflictTables, nConflictTables,
                           0, zName);
  if( !pSe || !pSe->zType || !pSe->zName ) return SQLITE_OK;
  if( strcmp(pSe->zType, "index")!=0 ) return SQLITE_OK;
  if( pSe->zSql ) return SQLITE_OK;
  if( !pSe->zTblName
   || !doltliteFindTableByNameNoCase(c->aMerged, *c->pnMerged, pSe->zTblName) ){
    return SQLITE_OK;
  }

  iRootpage = pSe->iRootpage;
  if( pSe>=c->aTheirsSchema && pSe<c->aTheirsSchema+c->nTheirsSchema ){
    iRootpage = remapSchemaRootpage(*c->ppaRemap, *c->pnRemap, iRootpage);
  }
  pTable = doltliteFindTableByNameNoCase(c->aMerged, *c->pnMerged, pSe->zTblName);
  if( iRootpage==pTable->iTable ) return SQLITE_OK;
  pTblSe = mergedSchemaChoice(c->db, c->aAncSchema, c->nAncSchema,
                              c->aOursSchema, c->nOursSchema,
                              c->aTheirsSchema, c->nTheirsSchema,
                              aConflictTables, nConflictTables,
                              0, pSe->zTblName);
  if( pTblSe && pTblSe->zSql && tableSqlLacksIndex(pTblSe->zSql, zName) ){
    return SQLITE_OK;
  }
  return appendMergedSchemaCatalogRecord(c->db, pRoot, flags, (*piNextRowid)++,
                                         pSe, iRootpage);
}

int mergeTriggerTargetSurvives(
  MergeCatalogCtx *c,
  const char *zTblName,
  const char *zTriggerSql
){
  SchemaEntry *pTarget;
  int bInsteadOf;
  int i;
  if( !zTblName ) return 0;
  bInsteadOf = mergeTriggerIsInsteadOf(zTriggerSql);
  for(i=0; i<*c->pnMerged; i++){
    if( c->aMerged[i].iTable>1 && c->aMerged[i].zName
     && sqlite3_stricmp(c->aMerged[i].zName, zTblName)==0 ){
      return !bInsteadOf;
    }
  }
  if( !bInsteadOf ) return 0;
  pTarget = mergedSchemaChoice(0, c->aAncSchema, c->nAncSchema,
                               c->aOursSchema, c->nOursSchema,
                               c->aTheirsSchema, c->nTheirsSchema,
                               *c->ppConflictTables, *c->pnConflictTables,
                               0, zTblName);
  return pTarget && pTarget->zType && strcmp(pTarget->zType, "view")==0;
}

static int appendMergedAuxSchemaRow(
  MergeCatalogCtx *c,
  ProllyHash *pRoot,
  u8 flags,
  i64 *piNextRowid,
  const char *zType, const char *zName
){
  SchemaEntry *pSe;
  Pgno iRootpage;

  if( !zName ) return SQLITE_OK;
  pSe = mergedSchemaChoice(c->db, c->aAncSchema, c->nAncSchema,
                           c->aOursSchema, c->nOursSchema,
                           c->aTheirsSchema, c->nTheirsSchema,
                           *c->ppConflictTables, *c->pnConflictTables,
                           zType, zName);
  if( !pSe || !pSe->zType || !pSe->zName ) return SQLITE_OK;
  /* Virtual tables have no catalog entry; their schema rows (type "table",
  ** rootpage 0) ride with storage-free objects here. */
  if( strcmp(pSe->zType, "index")==0 ) return SQLITE_OK;
  if( strcmp(pSe->zType, "table")==0 && pSe->iRootpage!=0 ){
    return SQLITE_OK;
  }
  /* A trigger follows its target table or view: when the merge drops it,
  ** the trigger goes with it rather than orphaning the catalog. Views are
  ** resolved lazily and stay, matching how a plain DROP TABLE leaves them. */
  if( strcmp(pSe->zType, "trigger")==0
   && pSe->zTblName
   && !mergeTriggerTargetSurvives(c, pSe->zTblName, pSe->zSql) ){
    return SQLITE_OK;
  }

  iRootpage = pSe->iRootpage;
  if( pSe>=c->aTheirsSchema && pSe<c->aTheirsSchema+c->nTheirsSchema ){
    iRootpage = remapSchemaRootpage(*c->ppaRemap, *c->pnRemap, iRootpage);
  }
  return appendMergedSchemaCatalogRecord(c->db, pRoot, flags, (*piNextRowid)++,
                                         pSe, iRootpage);
}

static int retargetMergedIndexEntry(
  MergeCatalogCtx *c,
  SchemaEntry *pSe,
  SchemaEntry *aSrcSchema,
  int nSrcSchema,
  const ProllyHash *pSrcCat
){
  SchemaMergeAction *aActions = c->ppSchemaActions ? *c->ppSchemaActions : 0;
  int nActions = c->pnSchemaActions ? *c->pnSchemaActions : 0;
  SchemaEntry *pSrcTbl = findSchemaEntry(aSrcSchema, nSrcSchema, pSe->zTblName);
  SchemaEntry *pWinTbl = mergedSchemaChoice(
      c->db, c->aAncSchema, c->nAncSchema, c->aOursSchema, c->nOursSchema,
      c->aTheirsSchema, c->nTheirsSchema, *c->ppConflictTables,
      *c->pnConflictTables, 0, pSe->zTblName);
  char *zSql = 0;
  int rc;

  rc = retargetRelayoutIndexBeforeActions(
      c->db, pSe, pWinTbl, pSrcCat, aActions, nActions,
      c->pazReindex, c->pnReindex);
  if( rc!=SQLITE_OK ) return rc;
  if( pSrcTbl && pWinTbl && pSrcTbl->zSql && pWinTbl->zSql
   && pSrcTbl!=pWinTbl ){
    rc = retargetIndexSqlToRenamedSlots(
        c->db, pSe->zSql, pSrcTbl, pWinTbl, pSrcCat,
        c->aMerged, *c->pnMerged, &zSql);
    if( rc!=SQLITE_OK ) return rc;
    if( zSql ){
      sqlite3_free(pSe->zSql);
      pSe->zSql = zSql;
    }
  }
  return SQLITE_OK;
}

static int appendMergedThreeWaySchemaRows(
  MergeCatalogCtx *c,
  ProllyHash *pRoot,
  u8 flags,
  i64 *piNextRowid,
  int bAux
){
  SchemaEntry *aaSchema[3];
  int anSchema[3];
  int s, prev, i, rc = SQLITE_OK;

  aaSchema[0] = c->aAncSchema;    anSchema[0] = c->nAncSchema;
  aaSchema[1] = c->aOursSchema;   anSchema[1] = c->nOursSchema;
  aaSchema[2] = c->aTheirsSchema; anSchema[2] = c->nTheirsSchema;

  for(s=0; s<3 && rc==SQLITE_OK; s++){
    for(i=0; i<anSchema[s] && rc==SQLITE_OK; i++){
      const char *zType = bAux ? aaSchema[s][i].zType : 0;
      const char *zName = aaSchema[s][i].zName;
      int seen = 0;
      for(prev=0; prev<s; prev++){
        if( findSchemaEntryInNamespace(aaSchema[prev], anSchema[prev],
                                       zType, zName) ){
          seen = 1;
          break;
        }
      }
      if( seen ) continue;
      rc = bAux
          ? appendMergedAuxSchemaRow(c, pRoot, flags, piNextRowid, zType, zName)
          : appendMergedHiddenIndexRow(c, pRoot, flags, piNextRowid, zName);
    }
  }
  return rc;
}

static int rebuildDisjointOursIndexes(
  MergeCatalogCtx *c,
  ProllyHash *pRoot,
  u8 flags,
  i64 *piNextRowid
){
  struct TableEntry *aMerged = c->aMerged;
  int nMerged = *c->pnMerged;
  MergeConflictTable *aConflictTables = *c->ppConflictTables;
  int nConflictTables = *c->pnConflictTables;
  int i, rc;

  /* Build surviving index rows from the merged arrays so a live-schema
  ** top-up cannot restore pre-merge column names. Match by name
  ** because a drop and recreate can reuse a rootpage. */
  for(i=0; i<c->nOursSchema; i++){
    SchemaEntry *pSe = &c->aOursSchema[i];
    if( !pSe->zName || !pSe->zType || !pSe->zSql ) continue;
    if( strcmp(pSe->zType, "index")!=0 ) continue;
    if( !pSe->zTblName
     || !doltliteFindTableByNameNoCase(aMerged, nMerged, pSe->zTblName) ){
      continue;
    }
    if( !hasSchemaConflictTable(aConflictTables, nConflictTables, pSe->zTblName)
     && findSchemaEntry(c->aAncSchema, c->nAncSchema, pSe->zName)
     && !findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, pSe->zName)
     && (!schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                   c->aOursSchema, c->nOursSchema,
                                   pSe->zName)
      || mergeIndexRenamedOnly(c->aAncSchema, c->nAncSchema,
                               c->aOursSchema, c->nOursSchema,
                               pSe->zName)) ){
      /* Theirs dropped it. */
      continue;
    }
    /* Pass 1 dropped the catalog entry of an index over a column the
    ** other side dropped; its row would name a column the merged table
    ** lacks. */
    if( !hasSchemaConflictTable(aConflictTables, nConflictTables, pSe->zTblName)
     && mergeIndexOverGoneColumn(c->aAncSchema, c->nAncSchema,
          c->aOursSchema, c->nOursSchema, c->aTheirsSchema, c->nTheirsSchema,
          pSe->zName, pSe->zTblName) ){
      continue;
    }
    if( !hasSchemaConflictTable(aConflictTables, nConflictTables, pSe->zTblName)
     && !schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                  c->aOursSchema, c->nOursSchema,
                                  pSe->zName) ){
      /* Unchanged here: theirs' loop writes it when they changed it.
      ** A schema conflict must not skip the row. The live-schema top-up
      ** would otherwise put this connection's pre-merge text beside a
      ** table the merge already rewrote. */
      if( findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, pSe->zName)
       && schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                   c->aTheirsSchema, c->nTheirsSchema,
                                   pSe->zName) ){
        continue;
      }
    }
    rc = retargetMergedIndexEntry(c, pSe, c->aOursSchema, c->nOursSchema,
                                  c->pCatOurs);
    if( rc!=SQLITE_OK ) return rc;
    rc = appendMergedSchemaCatalogRecord(c->db, pRoot, flags,
                                         (*piNextRowid)++, pSe, pSe->iRootpage);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int rebuildDisjointTheirsIndexes(
  MergeCatalogCtx *c,
  ProllyHash *pRoot,
  u8 flags,
  i64 *piNextRowid
){
  struct TableEntry *aMerged = c->aMerged;
  int nMerged = *c->pnMerged;
  MergeConflictTable *aConflictTables = *c->ppConflictTables;
  int nConflictTables = *c->pnConflictTables;
  SchemaRootpageRemap *aRemap = *c->ppaRemap;
  int nRemap = *c->pnRemap;
  int i, rc;

  for(i=0; i<c->nTheirsSchema; i++){
    SchemaEntry *pSe = &c->aTheirsSchema[i];
    Pgno iRootpage;
    if( !pSe->zName || !pSe->zType || !pSe->zSql ) continue;
    if( strcmp(pSe->zType, "index")!=0 ) continue;
    if( !pSe->zTblName
     || !doltliteFindTableByNameNoCase(aMerged, nMerged, pSe->zTblName) ){
      continue;
    }
    if( hasSchemaConflictObject(aConflictTables, nConflictTables, pSe->zName)
     || hasSchemaConflictTable(aConflictTables, nConflictTables,
                               pSe->zTblName) ){
      continue;
    }
    if( !schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                  c->aTheirsSchema, c->nTheirsSchema,
                                  pSe->zName) ){
      continue;
    }
    if( findSchemaEntry(c->aOursSchema, c->nOursSchema, pSe->zName)
     && schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                 c->aOursSchema, c->nOursSchema,
                                 pSe->zName) ){
      continue;
    }
    /* We dropped it and they only renamed a column under it. */
    if( findSchemaEntry(c->aAncSchema, c->nAncSchema, pSe->zName)
     && !findSchemaEntry(c->aOursSchema, c->nOursSchema, pSe->zName)
     && mergeIndexRenamedOnly(c->aAncSchema, c->nAncSchema,
                              c->aTheirsSchema, c->nTheirsSchema, pSe->zName) ){
      continue;
    }
    /* Pass 2 already declined this index: writing it here would displace
    ** one of ours with an index the catalog cannot load. */
    {
      SchemaEntry *pAncTbl = findSchemaEntry(c->aAncSchema, c->nAncSchema,
                                             pSe->zTblName);
      SchemaEntry *pOurTbl = findSchemaEntry(c->aOursSchema, c->nOursSchema,
                                             pSe->zTblName);
      if( pAncTbl && pOurTbl
       && mergeIndexColumnGoneFrom(pSe->zSql, pAncTbl->zSql,
                                   pOurTbl->zSql, 0) ){
        continue;
      }
    }
    /* Rootpages are branch-local. Use the pass-2 remap first, then our
    ** number for an index already adopted by name in pass 1. */
    {
      int bMapped = 0;
      int j;
      for(j=0; j<nRemap; j++){
        if( aRemap[j].oldPg==pSe->iRootpage ){
          iRootpage = aRemap[j].newPg;
          bMapped = 1;
          break;
        }
      }
      if( !bMapped ){
        /* Mirror pass 2's adoption test: it declines theirs' entry only
        ** when ours holds the same object by name AND table, so a
        ** same-named index on a different table stays pass-2-installed
        ** at theirs' own number. */
        SchemaEntry *pOurSe = findSchemaEntry(c->aOursSchema, c->nOursSchema,
                                              pSe->zName);
        if( pOurSe && pOurSe->zType && strcmp(pOurSe->zType, "index")==0
         && pOurSe->zTblName && pSe->zTblName
         && sqlite3_stricmp(pOurSe->zTblName, pSe->zTblName)==0 ){
          iRootpage = pOurSe->iRootpage;
        }else{
          iRootpage = pSe->iRootpage;
        }
      }
    }
    rc = retargetMergedIndexEntry(c, pSe, c->aTheirsSchema, c->nTheirsSchema,
                                  c->pCatTheirs);
    if( rc!=SQLITE_OK ) return rc;
    rc = appendMergedSchemaCatalogRecord(c->db, pRoot, flags,
                                         (*piNextRowid)++, pSe, iRootpage);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

int rebuildDisjointSchemaRows(MergeCatalogCtx *c){
  struct TableEntry *aMerged = c->aMerged;
  int nMerged = *c->pnMerged;
  MergeConflictTable *aConflictTables = *c->ppConflictTables;
  int nConflictTables = *c->pnConflictTables;
  struct TableEntry *pMaster = 0;
  ProllyHash root;
  i64 iNextRowid = 1;
  int i, rc = SQLITE_OK;

  for(i=0; i<nMerged; i++){
    if( aMerged[i].iTable==1 ){
      pMaster = &aMerged[i];
      break;
    }
  }
  if( !pMaster ) return SQLITE_OK;
  memset(&root, 0, sizeof(root));

  for(i=0; i<nMerged; i++){
    const char *zName = aMerged[i].zName;
    SchemaEntry *pSe = 0;
    char *zAuto = 0;

    if( aMerged[i].iTable<=1 || !zName ) continue;
    pSe = mergedSchemaChoice(c->db, c->aAncSchema, c->nAncSchema,
                             c->aOursSchema, c->nOursSchema,
                             c->aTheirsSchema, c->nTheirsSchema,
                             aConflictTables, nConflictTables,
                             0, zName);
    rc = appendMergedSchemaCatalogRecord(c->db, &root, pMaster->flags,
                                         iNextRowid++, pSe, aMerged[i].iTable);
    if( rc!=SQLITE_OK ) return rc;
    if( pSe && pSe->zType && strcmp(pSe->zType, "table")==0
     && pSe->zSql ){
      rc = tableSqlClusteredPkAutoindex(pSe->zSql, zName, &zAuto);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( zAuto ){
      SchemaEntry autoIdx;
      memset(&autoIdx, 0, sizeof(autoIdx));
      autoIdx.zType = "index";
      autoIdx.zName = zAuto;
      autoIdx.zTblName = (char*)zName;
      autoIdx.zSql = 0;
      rc = appendMergedSchemaCatalogRecord(c->db, &root, pMaster->flags,
                                           iNextRowid++, &autoIdx,
                                           aMerged[i].iTable);
      sqlite3_free(zAuto);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  rc = rebuildDisjointOursIndexes(c, &root, pMaster->flags, &iNextRowid);
  if( rc==SQLITE_OK ){
    rc = rebuildDisjointTheirsIndexes(c, &root, pMaster->flags, &iNextRowid);
  }
  if( rc==SQLITE_OK ){
    rc = appendMergedThreeWaySchemaRows(c, &root, pMaster->flags,
                                        &iNextRowid, 0);
  }
  if( rc==SQLITE_OK ){
    rc = appendMergedThreeWaySchemaRows(c, &root, pMaster->flags,
                                        &iNextRowid, 1);
  }
  if( rc!=SQLITE_OK ) return rc;

  memcpy(&pMaster->root, &root, sizeof(root));
  return rc;
}


/* Evaluate declared defaults once. A pre-ADD-COLUMN row omits the
** new field; reads materialize the default. Rewriting into a wider
** record covers that slot, so leaving NULL would replace the default. */
void mergeColDefaultsFree(MergeColDefaults *p){
  int i;
  if( p->apOwned ){
    for(i=0; i<p->nCol; i++) sqlite3_free(p->apOwned[i]);
    sqlite3_free(p->apOwned);
  }
  sqlite3_free(p->aVal);
  sqlite3_free(p->aKnown);
  memset(p, 0, sizeof(*p));
}

int mergeColBackfillKnown(sqlite3 *db, Table *pTab, int iCol, int *pbKnown){
  Column *pCol = &pTab->aCol[iCol];
  Expr *pDflt = sqlite3ColumnExpr(pTab, pCol);
  sqlite3_value *pValue = 0;
  int rc = SQLITE_OK;

  if( pDflt ){
    rc = sqlite3ValueFromExpr(db, pDflt, SQLITE_UTF8, pCol->affinity, &pValue);
    *pbKnown = pValue!=0;
  }else{
    *pbKnown = !pCol->notNull;
  }
  sqlite3ValueFree(pValue);
  return rc;
}

int mergeColDefaultsLoad(
  const char *zSql,
  const char *zTable,
  int bTrackKnown,
  MergeColDefaults *pOut
){
  sqlite3 *tmp = 0;
  sqlite3_stmt *pStmt = 0;
  Table *pTab = 0;
  char *zQuery = 0;
  int nCol = 0;
  int rc;

  memset(pOut, 0, sizeof(*pOut));
  rc = doltliteOpenScratchTable(0, zSql, zTable, &tmp, &pTab);
  if( rc!=SQLITE_OK ) goto done;

  zQuery = sqlite3_mprintf("PRAGMA main.table_xinfo(\"%w\")", zTable);
  if( !zQuery ){ rc = SQLITE_NOMEM; goto done; }
  rc = sqlite3_prepare_v2(tmp, zQuery, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) goto done;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ) nCol++;
  if( rc!=SQLITE_DONE ) goto done;
  sqlite3_reset(pStmt);

  if( nCol>0 ){
    if( !pTab || pTab->nCol!=nCol ){ rc = SQLITE_CORRUPT; goto done; }
    if( bTrackKnown ){
      pOut->aKnown = sqlite3_malloc(nCol);
      if( !pOut->aKnown ){ rc = SQLITE_NOMEM; goto done; }
    }
    pOut->aVal = sqlite3_malloc(nCol * (int)sizeof(DoltliteSerialValue));
    pOut->apOwned = sqlite3_malloc(nCol * (int)sizeof(u8*));
    if( !pOut->aVal || !pOut->apOwned ){ rc = SQLITE_NOMEM; goto done; }
    memset(pOut->aVal, 0, nCol * (int)sizeof(DoltliteSerialValue));
    memset(pOut->apOwned, 0, nCol * (int)sizeof(u8*));
    pOut->nCol = nCol;
    do{
      pOut->aVal[--nCol].eType = SQLITE_NULL;
    }while( nCol>0 );
  }

  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    int cid = sqlite3_column_int(pStmt, 0);
    const char *zDflt = (const char*)sqlite3_column_text(pStmt, 4);
    Column *pCol;
    Expr *pDflt;
    sqlite3_value *pVal = 0;
    if( cid<0 || cid>=pOut->nCol ) continue;
    if( bTrackKnown ){
      int bKnown;
      rc = mergeColBackfillKnown(tmp, pTab, cid, &bKnown);
      if( rc!=SQLITE_OK ) goto done;
      pOut->aKnown[cid] = (u8)bKnown;
    }
    if( !zDflt || !zDflt[0] ) continue;
    pCol = &pTab->aCol[cid];
    pDflt = (pCol->iDflt && (pCol->colFlags & COLFLAG_GENERATED)==0)
        ? sqlite3ColumnExpr(pTab, pCol) : 0;
    if( pDflt ){
      rc = sqlite3ValueFromExpr(tmp, pDflt, SQLITE_UTF8, pCol->affinity, &pVal);
      if( rc!=SQLITE_OK ){
        sqlite3ValueFree(pVal);
        goto done;
      }
    }
    if( pVal ){
      int vrc = doltliteSerialValueFromSqliteValue(
          pVal, pCol->affinity, 1, &pOut->aVal[cid], &pOut->apOwned[cid]);
      sqlite3ValueFree(pVal);
      if( vrc!=SQLITE_OK ){ rc = vrc; goto done; }
    }else{
      sqlite3_stmt *pEval = 0;
      char *zEval = sqlite3_mprintf("SELECT %s", zDflt);
      int vrc = SQLITE_OK;
      if( !zEval ){ rc = SQLITE_NOMEM; goto done; }
      if( sqlite3_prepare_v2(tmp, zEval, -1, &pEval, 0)==SQLITE_OK
       && sqlite3_step(pEval)==SQLITE_ROW ){
        vrc = doltliteSerialValueFromSqliteValue(
            sqlite3_column_value(pEval, 0), pCol->affinity, 1,
            &pOut->aVal[cid], &pOut->apOwned[cid]);
      }
      sqlite3_finalize(pEval);
      sqlite3_free(zEval);
      if( vrc!=SQLITE_OK ){ rc = vrc; goto done; }
    }
  }
  rc = rc==SQLITE_DONE ? SQLITE_OK : rc;

done:
  if( pStmt ) sqlite3_finalize(pStmt);
  sqlite3_free(zQuery);
  sqlite3_close(tmp);
  if( rc!=SQLITE_OK ) mergeColDefaultsFree(pOut);
  return rc;
}


/* True when a column kept its position but the merged declaration
** would store a different serial type than this side wrote. */
static int sideAffinityDiffers(
  const char *aMergedAff, int nMerged,
  const char *aSideAff, int nSide,
  const int *aMap
){
  int j;
  for(j=0; j<nSide; j++){
    int dst = aMap[j];
    if( dst<0 || dst>=nMerged ) continue;
    if( aMergedAff[dst]!=aSideAff[j] ) return 1;
  }
  return 0;
}

static void clearOwnedFields(u8 **apOwned, int n){
  int i;
  if( !apOwned ) return;
  for(i=0; i<n; i++){
    sqlite3_free(apOwned[i]);
    apOwned[i] = 0;
  }
}

/* Apply the merged column affinity. TEXT turns the other side's
** integer into text; a numeric column turns convertible text into
** a number. *ppOwned is the buffer for a converted text or blob. */
static int relayoutApplyAffinity(
  sqlite3 *db,
  DoltliteSerialValue *m,
  char aff,
  u8 **ppOwned
){
  sqlite3_value *pVal;
  int rc = SQLITE_OK;

  *ppOwned = 0;
  if( !m || m->eType==SQLITE_NULL || aff==SQLITE_AFF_BLOB
   || aff==SQLITE_AFF_NONE ){
    return SQLITE_OK;
  }
  pVal = sqlite3ValueNew(db);
  if( !pVal ) return SQLITE_NOMEM;
  switch( m->eType ){
    case SQLITE_INTEGER:
      sqlite3VdbeMemSetInt64(pVal, m->i);
      break;
    case SQLITE_FLOAT:
      sqlite3VdbeMemSetDouble(pVal, m->r);
      break;
    case SQLITE_TEXT:
      rc = sqlite3VdbeMemSetStr(pVal, (const char*)m->p, m->n,
                                SQLITE_UTF8, SQLITE_TRANSIENT);
      break;
    case SQLITE_BLOB:
      rc = sqlite3VdbeMemSetStr(pVal, (const char*)m->p, m->n,
                                0, SQLITE_TRANSIENT);
      break;
    default:
      break;
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSerialValueFromSqliteValue(pVal, (u8)aff, 1, m, ppOwned);
  }
  sqlite3ValueFree(pVal);
  return rc;
}

static int relayoutProjectRecord(
  sqlite3 *db,
  const u8 *pRec, int nRec,
  const DoltliteRecordInfo *pInfo,
  const int *aTheirsRecord, const int *aMap, const int *aMergedRecord,
  int nTheirs, int nOurs, int bSameKey,
  const char *aOursAff, const char *aTheirsAff,
  DoltliteSerialValue *aMem, u8 *aSupplied, u8 **apOwned,
  int *pnEmit
){
  int j;
  for(j=0; j<nTheirs; j++){
    int src = aTheirsRecord[j];
    int tgt;
    DoltliteSerialValue *m;
    int rc;
    if( src<0 || src>=pInfo->nField || aMap[j]<0 ) continue;
    tgt = aMergedRecord[aMap[j]];
    if( tgt<0 ) continue;
    m = &aMem[tgt];
    rc = doltliteSerialValueFromField(pRec, nRec, pInfo, src, m);
    if( rc!=SQLITE_OK ) return rc;
    aSupplied[tgt] = 1;
    if( bSameKey && aMap[j]<nOurs ){
      char affTo = aOursAff[aMap[j]];
      char affFrom = aTheirsAff[j];
      if( affTo!=affFrom ){
        u8 *pOwned = 0;
        rc = relayoutApplyAffinity(db, m, affTo, &pOwned);
        if( rc!=SQLITE_OK ) return rc;
        sqlite3_free(apOwned[tgt]);
        apOwned[tgt] = pOwned;
      }
    }
    if( tgt+1>*pnEmit ) *pnEmit = tgt+1;
  }
  return SQLITE_OK;
}

static int sideUsesSlotRenames(
  sqlite3 *db,
  const ProllyHash *pAncRoot, const ProllyHash *pSideRoot,
  u8 ancFlags, u8 sideFlags,
  const char *zAncSql, const char *zSideSql, const char *zTable,
  int *pbSlots
){
  int bLost = 0, rc;
  *pbSlots = 0;
  if( strcmp(zAncSql, zSideSql)==0 ) return SQLITE_OK;
  rc = mergeSchemaReusesColumnSlots(db, pAncRoot, pSideRoot,
      ancFlags, sideFlags, zAncSql, zSideSql, zTable, 1, pbSlots);
  if( rc==SQLITE_OK && *pbSlots ){
    rc = mergeRenamedValuesLost(db, pAncRoot, pSideRoot, ancFlags, sideFlags,
        zAncSql, zSideSql, zTable, 0, 0, &bLost);
    if( bLost ) *pbSlots = 0;
  }
  return rc;
}

static int mergeRecordLayoutLoad(
  const char *zSql, const char *zTable, int nCol,
  int *aRecord, int *pnRecord, char *aAff, DoltliteColInfo *pCi
){
  sqlite3 *tmp = 0;
  Table *pTab = 0;
  int i, rc;
  rc = doltliteOpenScratchTable(0, zSql, zTable, &tmp, &pTab);
  if( rc==SQLITE_OK ){
    if( pTab->nCol!=nCol ){
      rc = SQLITE_CORRUPT;
    }else{
      if( aRecord && pnRecord ){
        *pnRecord = pTab->nNVCol;
        for(i=0; i<nCol; i++){
          aRecord[i] = (pTab->aCol[i].colFlags & COLFLAG_VIRTUAL) ? -1
              : doltliteTableRecordField(pTab, i);
        }
      }
      if( aAff ){
        for(i=0; i<nCol; i++){
          aAff[i] = pTab->aCol[i].affinity;
        }
      }
      if( pCi ) rc = doltliteGetColumnNames(tmp, zTable, pCi);
    }
  }
  sqlite3_close(tmp);
  return rc;
}

typedef struct SideRelayoutPlan SideRelayoutPlan;
struct SideRelayoutPlan {
  ParsedColumn *aAnc, *aOurs, *aTheirs;
  int nAnc, nOurs, nTheirs;
  int *aMap, *aMergedRecord, *aTheirsRecord, *aOursAnc, *aTheirsAnc;
  char *aOursAff, *aTheirsAff;
  int nMerged, nMergedRecord, nTheirsRecord, nDropped;
  int isIntKey, bSameKey, bReuse, bSlotRenames, bAncestorGap, sideCiInit;
  MergeColDefaults oursDefaults, theirsDefaults;
  DoltliteColInfo sideCi;
};

static void sideRelayoutPlanClear(SideRelayoutPlan *p){
  mergeColDefaultsFree(&p->oursDefaults);
  mergeColDefaultsFree(&p->theirsDefaults);
  if( p->sideCiInit ) doltliteFreeColInfo(&p->sideCi);
  sqlite3_free(p->aMap);
  sqlite3_free(p->aMergedRecord);
  sqlite3_free(p->aTheirsRecord);
  sqlite3_free(p->aOursAnc);
  sqlite3_free(p->aTheirsAnc);
  sqlite3_free(p->aOursAff);
  sqlite3_free(p->aTheirsAff);
  freeColumns(p->aAnc, p->nAnc);
  freeColumns(p->aOurs, p->nOurs);
  freeColumns(p->aTheirs, p->nTheirs);
}

static int sideRelayoutInitColumns(
  SideRelayoutPlan *p,
  sqlite3 *db,
  const char *zTable,
  const ProllyHash *pOursRoot,
  const ProllyHash *pTheirsRoot,
  u8 flags,
  u8 srcFlags,
  const char *zAncSql,
  const char *zOursSql,
  const char *zTheirsSql,
  const ProllyHash *pAncRoot,
  u8 ancFlags,
  char **pzErrMsg
){
  int rc, j;

  /* Reading an int-key tree with a clustered-key cursor (or the reverse)
  ** is not a place to rewrite values. The fast copy stays. */
  p->isIntKey = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;
  p->bSameKey = ((flags ^ srcFlags) & PROLLY_NODE_INTKEY)==0;
  rc = parseColumns(zAncSql, &p->aAnc, &p->nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(zOursSql, &p->aOurs, &p->nOurs);
  if( rc==SQLITE_OK ) rc = parseColumns(zTheirsSql, &p->aTheirs, &p->nTheirs);
  if( rc!=SQLITE_OK ) return rc;

  p->bSlotRenames = p->nAnc==p->nOurs && p->nOurs==p->nTheirs;
  for(j=0; p->bSlotRenames && j<p->nAnc; j++){
    p->bSlotRenames = parsedColumnDefinitionsMatch(&p->aOurs[j], &p->aAnc[j])
                   && parsedColumnDefinitionsMatch(&p->aTheirs[j], &p->aAnc[j]);
  }
  if( p->bSlotRenames && pAncRoot ){
    int bOurSlots = 0, bTheirSlots = 0;
    rc = sideUsesSlotRenames(db, pAncRoot, pOursRoot, ancFlags, flags,
                             zAncSql, zOursSql, zTable, &bOurSlots);
    if( rc==SQLITE_OK ){
      rc = sideUsesSlotRenames(db, pAncRoot, pTheirsRoot, ancFlags, srcFlags,
                               zAncSql, zTheirsSql, zTable, &bTheirSlots);
    }
    if( rc!=SQLITE_OK ) return rc;
    p->bSlotRenames = bOurSlots || bTheirSlots;
  }

  p->nMerged = p->nOurs;
  p->aMap = sqlite3_malloc((p->nTheirs>0 ? p->nTheirs : 1) * (int)sizeof(int));
  p->aMergedRecord = sqlite3_malloc(
      (p->nOurs+p->nTheirs>0 ? p->nOurs+p->nTheirs : 1) * (int)sizeof(int));
  p->aTheirsRecord = sqlite3_malloc(
      (p->nTheirs>0 ? p->nTheirs : 1) * (int)sizeof(int));
  p->aOursAnc = sqlite3_malloc((p->nOurs>0 ? p->nOurs : 1) * (int)sizeof(int));
  p->aTheirsAnc = sqlite3_malloc(
      (p->nTheirs>0 ? p->nTheirs : 1) * (int)sizeof(int));
  p->aOursAff = sqlite3_malloc(p->nOurs>0 ? p->nOurs : 1);
  p->aTheirsAff = sqlite3_malloc(p->nTheirs>0 ? p->nTheirs : 1);
  if( !p->aMap || !p->aMergedRecord || !p->aTheirsRecord
   || !p->aOursAnc || !p->aTheirsAnc || !p->aOursAff || !p->aTheirsAff ){
    return SQLITE_NOMEM;
  }
  mergeMapColumnsToAncestor(p->aAnc, p->nAnc, p->aOurs, p->nOurs, p->aOursAnc);
  mergeMapColumnsToAncestor(p->aAnc, p->nAnc,
                            p->aTheirs, p->nTheirs, p->aTheirsAnc);
  /* Dropping b and renaming a to b leaves the same names as dropping a.
  ** Kept cells tell them apart. Pair by those cells so the dropped
  ** column's values do not overwrite the renamed column. */
  if( p->nOurs<p->nAnc && pAncRoot ){
    char *zReuse = 0;
    rc = mergeRenameHoldingDroppedName(
        db, pAncRoot, pOursRoot, ancFlags, flags,
        zAncSql, zOursSql, zTable, p->aOursAnc, p->nOurs, &zReuse);
    p->bReuse = zReuse!=0;
    sqlite3_free(zReuse);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pAncRoot ){
    rc = mergeMapUnmatchedColumns(db, pAncRoot, pOursRoot, ancFlags, flags,
                                  zAncSql, zOursSql, zTable,
                                  p->aOursAnc, p->nOurs, pzErrMsg);
    if( rc==SQLITE_OK ){
      rc = mergeMapUnmatchedColumns(db, pAncRoot, pTheirsRoot, ancFlags, srcFlags,
                                    zAncSql, zTheirsSql, zTable,
                                    p->aTheirsAnc, p->nTheirs, pzErrMsg);
    }
    if( rc!=SQLITE_OK ) return rc;
  }
  for(j=0; j<p->nOurs; j++){
    p->aMergedRecord[j] = parsedColumnIsVirtual(&p->aOurs[j])
        ? -1 : p->nMergedRecord++;
  }
  for(j=0; j<p->nTheirs; j++){
    p->aTheirsRecord[j] = parsedColumnIsVirtual(&p->aTheirs[j])
        ? -1 : p->nTheirsRecord++;
  }
  if( !p->isIntKey || p->bSameKey ){
    rc = mergeRecordLayoutLoad(zOursSql, zTable, p->nOurs,
        p->isIntKey ? 0 : p->aMergedRecord,
        p->isIntKey ? 0 : &p->nMergedRecord,
        p->bSameKey ? p->aOursAff : 0, 0);
    if( rc==SQLITE_OK ){
      rc = mergeRecordLayoutLoad(zTheirsSql, zTable, p->nTheirs,
          p->isIntKey ? 0 : p->aTheirsRecord,
          p->isIntKey ? 0 : &p->nTheirsRecord,
          p->bSameKey ? p->aTheirsAff : 0,
          p->isIntKey ? 0 : &p->sideCi);
    }
    if( !p->isIntKey ) p->sideCiInit = 1;
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int sideRelayoutMapColumns(SideRelayoutPlan *p){
  int j;
  for(j=0; j<p->nTheirs; j++){
    int found = -1;
    int bInAnc = 0;
    if( p->bReuse ){
      int ai = parsedColumnIndexByName(p->aAnc, p->nAnc, p->aTheirs[j].zName);
      if( ai>=0 ){
        int k;
        bInAnc = 1;
        for(k=0; k<p->nOurs; k++){
          if( p->aOursAnc[k]==ai ){ found = k; break; }
        }
        goto mapped;
      }
    }
    found = parsedColumnIndexByName(p->aOurs, p->nOurs, p->aTheirs[j].zName);
    if( p->aTheirsAnc[j]>=0
     && (found<0 || p->aOursAnc[found]!=p->aTheirsAnc[j]) ){
      int k;
      bInAnc = 1;
      for(k=0; k<p->nOurs; k++){
        if( p->aOursAnc[k]==p->aTheirsAnc[j]
         && parsedColumnIndexByName(p->aTheirs, p->nTheirs,
                                    p->aOurs[k].zName)<0 ){
          found = k;
          break;
        }
      }
    }
    /* A swap keeps each value in its slot. Matching by name would move
    ** the cell onto the column that inherited the old name. Same column
    ** count: a drop shifts later same-typed columns and is not a swap. */
    if( p->bSlotRenames
     && j<p->nAnc
     && sqlite3_stricmp(p->aTheirs[j].zName, p->aOurs[j].zName)!=0
     && parsedColumnDefinitionsMatch(&p->aTheirs[j], &p->aAnc[j])
     && parsedColumnDefinitionsMatch(&p->aOurs[j], &p->aAnc[j]) ){
      int dstOfSrcName = parsedColumnIndexByName(
          p->aOurs, p->nOurs, p->aTheirs[j].zName);
      int srcOfDstName = parsedColumnIndexByName(
          p->aTheirs, p->nTheirs, p->aOurs[j].zName);
      if( dstOfSrcName>=0 && dstOfSrcName!=j
       && srcOfDstName>=0 && srcOfDstName!=j ){
        found = j;
        bInAnc = 1;
      }
    }
    /* The side being moved still has the ancestor name in this slot, and
    ** the merged slot kept that definition under a new name (a->b then
    ** b->c). The value did not follow the old name. A dropped column's
    ** neighbor fails the ancestor-name test and is not pulled along. */
    if( p->bSlotRenames
     && j<p->nAnc
     && sqlite3_stricmp(p->aTheirs[j].zName, p->aAnc[j].zName)==0
     && sqlite3_stricmp(p->aOurs[j].zName, p->aAnc[j].zName)!=0
     && parsedColumnDefinitionsMatch(&p->aTheirs[j], &p->aAnc[j])
     && parsedColumnDefinitionsMatch(&p->aOurs[j], &p->aAnc[j]) ){
      found = j;
      bInAnc = 1;
    }
mapped:
    if( found>=0 ){
      p->aMap[j] = found;
    }else if( bInAnc ){
      /* Merged layout dropped it. Appending would resurrect dropped data. */
      p->aMap[j] = -1;
      p->nDropped++;
    }else{
      p->aMap[j] = p->nMerged;
      p->aMergedRecord[p->nMerged] = parsedColumnIsVirtual(&p->aTheirs[j])
          ? -1 : p->nMergedRecord++;
      p->nMerged++;
    }
  }
  for(j=0; j<p->nTheirs; j++){
    int k;
    if( p->aMap[j]<0 ) continue;
    for(k=0; k<j; k++){
      if( p->aMap[k]==p->aMap[j] ) return SQLITE_ERROR;
    }
  }
  if( p->nMergedRecord > DOLTLITE_MAX_RECORD_FIELDS ) return SQLITE_ERROR;
  return SQLITE_OK;
}

static int sideRelayoutLoadDefaults(
  SideRelayoutPlan *p,
  const char *zTable,
  const char *zOursSql,
  const char *zTheirsSql,
  const char *zSharedSql
){
  int rc, j;
  /* Unsupplied slots take the owning schema's declared default. */
  rc = mergeColDefaultsLoad(zOursSql, zTable, zSharedSql!=0, &p->oursDefaults);
  if( rc!=SQLITE_OK ) return rc;
  rc = mergeColDefaultsLoad(zTheirsSql, zTable, 0, &p->theirsDefaults);
  if( rc!=SQLITE_OK ) return rc;

  if( zSharedSql ){
    ParsedColumn *aShared = 0;
    int nShared = 0;
    rc = parseColumns(zSharedSql, &aShared, &nShared);
    if( rc!=SQLITE_OK ) return rc;
    /* Use the backfill default for shared additions when SQLite can supply
    ** one. Keep the synthetic field for additions with no known base. */
    for(j=0; j<p->nOurs && j<p->oursDefaults.nCol; j++){
      if( !p->oursDefaults.aKnown[j]
       && parsedColumnIndexByName(p->aAnc, p->nAnc, p->aOurs[j].zName)<0
       && parsedColumnIndexByName(aShared, nShared, p->aOurs[j].zName)>=0 ){
        p->oursDefaults.aVal[j].eType = SQLITE_NULL;
        p->bAncestorGap = 1;
      }
    }
    freeColumns(aShared, nShared);
  }
  return SQLITE_OK;
}

static int sideRelayoutBuildRowRecord(
  const SideRelayoutPlan *p,
  sqlite3 *db,
  const u8 *pKey,
  int nKey,
  const u8 *pVal,
  int nVal,
  int rowOnlyTheirs,
  int bFillSharedDefaults,
  DoltliteRecordInfo *pInfo,
  DoltliteRecordInfo *pKinfo,
  DoltliteSerialValue *aMem,
  u8 *aSupplied,
  u8 **apOwned,
  u8 **ppNew,
  int *pnNew
){
  u8 *pKeyRec = 0;
  int nEmit = 0, k, j, rc;

  *ppNew = 0;
  *pnNew = 0;
  clearOwnedFields(apOwned, p->nMergedRecord);
  doltliteParseRecord(pVal, nVal, pInfo);
  for(k=0; k<p->nMergedRecord; k++){
    memset(&aMem[k], 0, sizeof(aMem[k]));
    aMem[k].eType = SQLITE_NULL;
    aSupplied[k] = 0;
  }
  if( rowOnlyTheirs || bFillSharedDefaults ){
    for(k=0; k<p->nOurs && k<p->oursDefaults.nCol; k++){
      int tgt = p->aMergedRecord[k];
      if( tgt>=0 ) aMem[tgt] = p->oursDefaults.aVal[k];
    }
    for(j=0; j<p->nTheirs; j++){
      if( p->aMap[j]>=p->nOurs && j<p->theirsDefaults.nCol ){
        int tgt = p->aMergedRecord[p->aMap[j]];
        if( tgt>=0 ) aMem[tgt] = p->theirsDefaults.aVal[j];
      }
    }
  }
  /* Copied from the source record, so an encoded NULL is present.
  ** A column this loop skipped stays omitted and keeps its default. */
  rc = relayoutProjectRecord(db, pVal, nVal, pInfo,
      p->aTheirsRecord, p->aMap, p->aMergedRecord, p->nTheirs, p->nOurs,
      p->bSameKey, p->aOursAff, p->aTheirsAff, aMem, aSupplied, apOwned,
      &nEmit);
  if( rc!=SQLITE_OK ) goto done;
  for(k=0; k<p->nMergedRecord; k++){
    if( aMem[k].eType!=SQLITE_NULL && k+1>nEmit ) nEmit = k+1;
  }

  /* A PK-covering row stores an empty record; once a filled default or
  ** synthetic ancestor gap makes the record non-empty its key columns
  ** must be spelled out too. */
  if( (nEmit>0 || p->bAncestorGap) && nVal==0 && p->sideCiInit ){
    int nKeyRec = 0;
    rc = doltliteRecordFromClusteredKeyCols(db, &p->sideCi, pKey, nKey,
                                            &pKeyRec, &nKeyRec);
    if( rc!=SQLITE_OK ) goto done;
    doltliteParseRecord(pKeyRec, nKeyRec, pKinfo);
    rc = relayoutProjectRecord(db, pKeyRec, nKeyRec, pKinfo,
        p->aTheirsRecord, p->aMap, p->aMergedRecord, p->nTheirs, p->nOurs,
        p->bSameKey, p->aOursAff, p->aTheirsAff, aMem, aSupplied, apOwned,
        &nEmit);
    doltliteRecordInfoClear(pKinfo);
    if( rc!=SQLITE_OK ) goto done;
  }

  /* Only a PK-covering clustered row may store an empty record. */
  if( nEmit==0 && p->isIntKey && p->nMergedRecord>0 ) nEmit = 1;

  /* A field before the last emitted one is stored, not omitted: a slot
  ** this row never supplied must hold the default a reader would see. */
  k = p->bAncestorGap ? p->nMergedRecord : nEmit;
  for(j=0; j<p->nOurs && j<p->oursDefaults.nCol; j++){
    int tgt = p->aMergedRecord[j];
    if( tgt<0 || tgt>=k || aSupplied[tgt] || aMem[tgt].eType!=SQLITE_NULL ){
      continue;
    }
    aMem[tgt] = p->oursDefaults.aVal[j];
  }
  for(j=0; j<p->nTheirs; j++){
    int tgt = (p->aMap[j]>=0 && j<p->theirsDefaults.nCol)
        ? p->aMergedRecord[p->aMap[j]] : -1;
    if( tgt<0 || tgt>=k || aSupplied[tgt] ) continue;
    aMem[tgt] = p->theirsDefaults.aVal[j];
  }

  /* Past the real columns, so neither side has this field. The diff
  ** then sees both branches as edits, and the cell merge leaves it off. */
  if( p->bAncestorGap ){
    memset(&aMem[p->nMergedRecord], 0, sizeof(aMem[0]));
    aMem[p->nMergedRecord].eType = SQLITE_INTEGER;
    aMem[p->nMergedRecord].i = 1;
    nEmit = p->nMergedRecord + 1;
  }

  if( nEmit>0 ){
    *ppNew = doltliteBuildRecord(aMem, nEmit, pnNew);
    if( !*ppNew ) rc = SQLITE_NOMEM;
  }
done:
  sqlite3_free(pKeyRec);
  doltliteRecordInfoClear(pInfo);
  return rc;
}

static int sideRelayoutRewriteRows(
  const SideRelayoutPlan *p,
  sqlite3 *db,
  const ProllyHash *pOursRoot,
  const ProllyHash *pTheirsRoot,
  u8 flags,
  int bFillSharedDefaults,
  ProllyHash *pOutRoot
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *cache = doltliteGetCache(db);
  ProllyMutMap mm;
  int mmInit = 0;
  ProllyCursor cur, oursCur;
  int curInit = 0, oursCurInit = 0;
  DoltliteRecordInfo info, kinfo;
  DoltliteSerialValue *aMem = 0;
  u8 **apOwned = 0;
  u8 *aSupplied = 0;
  int nMem = p->nMergedRecord + p->bAncestorGap;
  int rc, res;

  doltliteRecordInfoInit(&info);
  doltliteRecordInfoInit(&kinfo);

  rc = prollyMutMapInit(&mm, (u8)p->isIntKey);
  if( rc!=SQLITE_OK ) goto done;
  mmInit = 1;

  if( !prollyHashIsEmpty(pOursRoot) ){
    prollyCursorInit(&oursCur, cs, cache, pOursRoot, flags);
    oursCurInit = 1;
  }
  if( nMem>0
   && !(aMem = sqlite3_malloc64((sqlite3_uint64)nMem * sizeof(*aMem))) ){
    rc = SQLITE_NOMEM; goto done;
  }
  if( p->nMergedRecord>0 ){
    apOwned = sqlite3_malloc64(
        (sqlite3_uint64)p->nMergedRecord * sizeof(*apOwned));
    if( !apOwned ){ rc = SQLITE_NOMEM; goto done; }
    memset(apOwned, 0, (size_t)p->nMergedRecord * sizeof(*apOwned));
    aSupplied = sqlite3_malloc64((sqlite3_uint64)p->nMergedRecord);
    if( !aSupplied ){ rc = SQLITE_NOMEM; goto done; }
  }

  prollyCursorInit(&cur, cs, cache, pTheirsRoot, flags);
  curInit = 1;
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK ) goto done;

  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0; int nVal = 0;
    const u8 *pKey = 0; int nKey = 0; i64 intKey = 0;
    int rowOnlyTheirs;
    u8 *pNew = 0; int nNew = 0;

    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ) goto done;
    if( p->isIntKey ) intKey = prollyCursorIntKey(&cur);
    else prollyCursorKey(&cur, &pKey, &nKey);

    /* Dual-schema relayout fills defaults only for rows unique to this side.
    ** A one-sided append projects every row into the wider logical layout. */
    if( oursCurInit ){
      int oursRes = 0;
      rc = p->isIntKey
          ? prollyCursorSeekInt(&oursCur, intKey, &oursRes)
          : prollyCursorSeekBlob(&oursCur, pKey, nKey, &oursRes);
      if( rc!=SQLITE_OK ) goto done;
      rowOnlyTheirs = !(oursRes==0 && prollyCursorIsValid(&oursCur));
    }else{
      rowOnlyTheirs = 1;
    }

    rc = sideRelayoutBuildRowRecord(p, db, pKey, nKey, pVal, nVal,
        rowOnlyTheirs, bFillSharedDefaults, &info, &kinfo,
        aMem, aSupplied, apOwned, &pNew, &nNew);
    if( rc==SQLITE_OK ){
      rc = prollyMutMapInsert(&mm, pKey, nKey, intKey, pNew, nNew);
    }
    sqlite3_free(pNew);
    if( rc!=SQLITE_OK ) goto done;

    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) goto done;
  }

  {
    ProllyMutator mut;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = cs;
    mut.pCache = cache;
    mut.pEdits = &mm;
    mut.flags = flags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) memcpy(pOutRoot, &mut.newRoot, sizeof(ProllyHash));
  }

done:
  doltliteRecordInfoClear(&info);
  doltliteRecordInfoClear(&kinfo);
  clearOwnedFields(apOwned, p->nMergedRecord);
  sqlite3_free(apOwned);
  sqlite3_free(aSupplied);
  sqlite3_free(aMem);
  if( oursCurInit ) prollyCursorClose(&oursCur);
  if( curInit ) prollyCursorClose(&cur);
  if( mmInit ) prollyMutMapFree(&mm);
  return rc;
}

int normalizeSideToMergedLayout(
  sqlite3 *db,
  const char *zTable,
  const ProllyHash *pOursRoot,
  const ProllyHash *pTheirsRoot,
  u8 flags,
  u8 srcFlags,
  const char *zAncSql,
  const char *zOursSql,
  const char *zTheirsSql,
  int bFillSharedDefaults,
  const char *zSharedSql,
  const ProllyHash *pAncRoot,
  u8 ancFlags,
  ProllyHash *pOutRoot,
  char **pzErrMsg
){
  SideRelayoutPlan plan;
  int rc, j;

  memset(&plan, 0, sizeof(plan));
  memset(pOutRoot, 0, sizeof(*pOutRoot));

  rc = sideRelayoutInitColumns(&plan, db, zTable, pOursRoot, pTheirsRoot,
      flags, srcFlags, zAncSql, zOursSql, zTheirsSql,
      pAncRoot, ancFlags, pzErrMsg);
  if( rc!=SQLITE_OK ) goto done;

  rc = sideRelayoutMapColumns(&plan);
  if( rc!=SQLITE_OK ) goto done;

  /* Already at merged positions; trailing adds read as absent anyway.
  ** A changed affinity still rewrites each field, so a TEXT column
  ** does not keep the other side's integer. */
  if( plan.nDropped==0 && !bFillSharedDefaults
   && !(plan.bSameKey && sideAffinityDiffers(plan.aOursAff, plan.nOurs,
                                             plan.aTheirsAff, plan.nTheirs,
                                             plan.aMap)) ){
    int bSamePositions = 1;
    for(j=0; j<plan.nTheirs; j++){
      if( plan.aMap[j]!=j
       || plan.aTheirsRecord[j]!=plan.aMergedRecord[plan.aMap[j]] ){
        bSamePositions = 0;
        break;
      }
    }
    if( bSamePositions ){
      memcpy(pOutRoot, pTheirsRoot, sizeof(*pOutRoot));
      goto done;
    }
  }

  rc = sideRelayoutLoadDefaults(&plan, zTable, zOursSql, zTheirsSql,
                                zSharedSql);
  if( rc!=SQLITE_OK ) goto done;

  rc = sideRelayoutRewriteRows(&plan, db, pOursRoot, pTheirsRoot,
                               flags, bFillSharedDefaults, pOutRoot);

done:
  sideRelayoutPlanClear(&plan);
  return rc;
}

#endif /* DOLTLITE_PROLLY */
