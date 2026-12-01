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
  DoltliteRecordInfo ancInfo, sideInfo;
  ProllyCursor ancCur, sideCur;
  int *aFrom = 0;
  u8 *aSeen = 0;
  int nAnc = 0, nSide = 0, nOpen = 0, i, res, rc;

  *pbLost = 0;
  memset(&ancCi, 0, sizeof(ancCi));
  memset(&sideCi, 0, sizeof(sideCi));
  doltliteRecordInfoInit(&ancInfo);
  doltliteRecordInfoInit(&sideInfo);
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
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *cache = doltliteGetCache(db);
    prollyCursorInit(&ancCur, cs, cache, pAncRoot, ancFlags);
    prollyCursorInit(&sideCur, cs, cache, pSideRoot, sideFlags);
    rc = prollyCursorFirst(&ancCur, &res);
    while( rc==SQLITE_OK && !res && nOpen>0 && prollyCursorIsValid(&ancCur) ){
      const u8 *pAncVal, *pSideVal, *pKey;
      int nAncVal, nSideVal, nKey, sideRes;
      if( ancFlags & PROLLY_NODE_INTKEY ){
        rc = prollyCursorSeekInt(&sideCur, prollyCursorIntKey(&ancCur), &sideRes);
      }else{
        prollyCursorKey(&ancCur, &pKey, &nKey);
        rc = prollyCursorSeekBlob(&sideCur, pKey, nKey, &sideRes);
      }
      if( rc!=SQLITE_OK ) break;
      if( sideRes==0 && prollyCursorIsValid(&sideCur) ){
        prollyCursorValue(&ancCur, &pAncVal, &nAncVal);
        prollyCursorValue(&sideCur, &pSideVal, &nSideVal);
        doltliteRecordInfoClear(&ancInfo);
        doltliteRecordInfoClear(&sideInfo);
        if( nAncVal>0 ) rc = doltliteParseRecordStrict(pAncVal, nAncVal, &ancInfo);
        if( rc==SQLITE_OK && nSideVal>0 ){
          rc = doltliteParseRecordStrict(pSideVal, nSideVal, &sideInfo);
        }
        if( rc!=SQLITE_OK ) break;
        for(i=0; i<nSide; i++){
          int a, b;
          if( aFrom[i]<0 || aSeen[i]==1 ) continue;
          a = mergeReaderRecordSlot(&ancCi, aFrom[i]);
          b = mergeReaderRecordSlot(&sideCi, i);
          if( a<0 || b<0 || a>=ancInfo.nField || ancInfo.aType[a]==0 ) continue;
          if( mergeStoredFieldsEqual(pAncVal, nAncVal, &ancInfo, a,
                                     pSideVal, nSideVal, &sideInfo, b) ){
            aSeen[i] = 1;
            nOpen--;
          }else{
            aSeen[i] = 2;
          }
        }
      }
      rc = prollyCursorNext(&ancCur);
    }
    prollyCursorClose(&ancCur);
    prollyCursorClose(&sideCur);
  }
  for(i=0; rc==SQLITE_OK && i<nSide; i++){
    if( aLost ) aLost[i] = aSeen[i]==2;
    if( aSeen[i]==2 ) *pbLost = 1;
  }
done:
  doltliteRecordInfoClear(&ancInfo);
  doltliteRecordInfoClear(&sideInfo);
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
  if( (!isTrig || (oursChanged && theirsChanged))
   && (hasSchemaConflictObject(aConflictTables, nConflictTables, zName)
    || hasSchemaConflictTable(aConflictTables, nConflictTables, zName)
    || (!isTrig && (mergeShadowHasVtabSchemaConflict(db, aOursSchema, nOursSchema,
                                       aConflictTables, nConflictTables, zName)
     || mergeShadowHasVtabSchemaConflict(db, aTheirsSchema, nTheirsSchema,
                                       aConflictTables, nConflictTables, zName)))) ){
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
  pNewEntry = doltliteFindTableByName(aMerged, nMerged, pNew->zName);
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
      if( !inBody ){
        sqlite3_str_append(pOut, z, nTok);
        if( type==TK_LP ) inBody = 1;
        z += nTok;
        continue;
      }
      if( type==TK_SPACE ){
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
      if( type==TK_COLLATE ){
        afterCollate = 1;
        sqlite3_str_append(pOut, z, nTok);
        z += nTok;
        continue;
      }
      if( type==TK_ID ){
        const char *zNext = z + nTok;
        int nextType = 0;
        while( *zNext ){
          int nNext = sqlite3GetToken((const u8*)zNext, &nextType);
          if( nextType!=TK_SPACE ) break;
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
        rc = sqlite3_open(":memory:", &tmp);
        if( rc==SQLITE_OK ){
          /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
          tmp->mDbFlags |= DBFLAG_DoltliteDump;
          rc = sqlite3_exec(tmp, pSource->zSql, 0, 0, 0);
        }
        if( rc!=SQLITE_OK ) goto done;
      }
      rc = sqlite3_exec(tmp, "SELECT 1 FROM main.sqlite_schema LIMIT 1", 0, 0, 0);
      if( rc!=SQLITE_OK ) goto done;
      pSrcTable = sqlite3FindTable(tmp, pIndex->zTblName, "main");
      if( !pSrcTable ){ rc = SQLITE_CORRUPT; goto done; }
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
  if( sqlite3_open(":memory:", &tmp)==SQLITE_OK ){
    /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
    tmp->mDbFlags |= DBFLAG_DoltliteDump;
    if( sqlite3_exec(tmp, zSql, 0, 0, 0)==SQLITE_OK
     && sqlite3_exec(tmp, "SELECT 1 FROM main.sqlite_schema LIMIT 1", 0, 0, 0)
          ==SQLITE_OK ){
      sqlite3_mutex_enter(tmp->mutex);
      bLacks = sqlite3FindIndex(tmp, zIndex, "main")==0;
      sqlite3_mutex_leave(tmp->mutex);
    }
  }
  sqlite3_close(tmp);
  return bLacks;
}

static int appendMergedHiddenIndexRow(
  sqlite3 *db,
  ProllyHash *pRoot,
  u8 flags,
  i64 *piNextRowid,
  struct TableEntry *aMerged, int nMerged,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  MergeConflictTable *aConflictTables, int nConflictTables,
  SchemaRootpageRemap *aRemap, int nRemap,
  const char *zName
){
  SchemaEntry *pSe;
  SchemaEntry *pTblSe;
  Pgno iRootpage;
  struct TableEntry *pTable;

  if( !zName ) return SQLITE_OK;
  pSe = mergedSchemaChoice(db, aAncSchema, nAncSchema,
                           aOursSchema, nOursSchema,
                           aTheirsSchema, nTheirsSchema,
                           aConflictTables, nConflictTables,
                           0, zName);
  if( !pSe || !pSe->zType || !pSe->zName ) return SQLITE_OK;
  if( strcmp(pSe->zType, "index")!=0 ) return SQLITE_OK;
  if( pSe->zSql ) return SQLITE_OK;
  if( !pSe->zTblName
   || !doltliteFindTableByName(aMerged, nMerged, pSe->zTblName) ){
    return SQLITE_OK;
  }

  iRootpage = pSe->iRootpage;
  if( pSe>=aTheirsSchema && pSe<aTheirsSchema+nTheirsSchema ){
    iRootpage = remapSchemaRootpage(aRemap, nRemap, iRootpage);
  }
  pTable = doltliteFindTableByName(aMerged, nMerged, pSe->zTblName);
  if( iRootpage==pTable->iTable ) return SQLITE_OK;
  pTblSe = mergedSchemaChoice(db, aAncSchema, nAncSchema,
                              aOursSchema, nOursSchema,
                              aTheirsSchema, nTheirsSchema,
                              aConflictTables, nConflictTables,
                              0, pSe->zTblName);
  if( pTblSe && pTblSe->zSql && tableSqlLacksIndex(pTblSe->zSql, zName) ){
    return SQLITE_OK;
  }
  return appendMergedSchemaCatalogRecord(db, pRoot, flags, (*piNextRowid)++, pSe, iRootpage);
}

int mergeTriggerTargetSurvives(
  struct TableEntry *aMerged, int nMerged,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  MergeConflictTable *aConflictTables, int nConflictTables,
  const char *zTblName,
  const char *zTriggerSql
){
  SchemaEntry *pTarget;
  int bInsteadOf;
  int i;
  if( !zTblName ) return 0;
  bInsteadOf = mergeTriggerIsInsteadOf(zTriggerSql);
  for(i=0; i<nMerged; i++){
    if( aMerged[i].iTable>1 && aMerged[i].zName
     && sqlite3_stricmp(aMerged[i].zName, zTblName)==0 ){
      return !bInsteadOf;
    }
  }
  if( !bInsteadOf ) return 0;
  pTarget = mergedSchemaChoice(0, aAncSchema, nAncSchema,
                               aOursSchema, nOursSchema,
                               aTheirsSchema, nTheirsSchema,
                               aConflictTables, nConflictTables,
                               0, zTblName);
  return pTarget && pTarget->zType && strcmp(pTarget->zType, "view")==0;
}

static int appendMergedAuxSchemaRow(
  sqlite3 *db,
  ProllyHash *pRoot,
  u8 flags,
  i64 *piNextRowid,
  struct TableEntry *aMerged, int nMerged,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  MergeConflictTable *aConflictTables, int nConflictTables,
  SchemaRootpageRemap *aRemap, int nRemap,
  const char *zType, const char *zName
){
  SchemaEntry *pSe;
  Pgno iRootpage;

  if( !zName ) return SQLITE_OK;
  pSe = mergedSchemaChoice(db, aAncSchema, nAncSchema,
                           aOursSchema, nOursSchema,
                           aTheirsSchema, nTheirsSchema,
                           aConflictTables, nConflictTables,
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
   && !mergeTriggerTargetSurvives(aMerged, nMerged,
                                  aAncSchema, nAncSchema,
                                  aOursSchema, nOursSchema,
                                  aTheirsSchema, nTheirsSchema,
                                  aConflictTables, nConflictTables,
                                  pSe->zTblName, pSe->zSql) ){
    return SQLITE_OK;
  }

  iRootpage = pSe->iRootpage;
  if( pSe>=aTheirsSchema && pSe<aTheirsSchema+nTheirsSchema ){
    iRootpage = remapSchemaRootpage(aRemap, nRemap, iRootpage);
  }
  return appendMergedSchemaCatalogRecord(db, pRoot, flags, (*piNextRowid)++, pSe, iRootpage);
}

int rebuildDisjointSchemaRows(
  sqlite3 *db,
  struct TableEntry *aMerged, int nMerged,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  MergeConflictTable *aConflictTables, int nConflictTables,
  SchemaRootpageRemap *aRemap, int nRemap,
  const ProllyHash *pOurCatalog, const ProllyHash *pTheirCatalog,
  SchemaMergeAction *aActions, int nActions,
  char ***pazReindex, int *pnReindex
){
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
    pSe = mergedSchemaChoice(db, aAncSchema, nAncSchema,
                             aOursSchema, nOursSchema,
                             aTheirsSchema, nTheirsSchema,
                             aConflictTables, nConflictTables,
                             0, zName);
    rc = appendMergedSchemaCatalogRecord(db, &root, pMaster->flags, iNextRowid++,
                                         pSe, aMerged[i].iTable);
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
      rc = appendMergedSchemaCatalogRecord(db, &root, pMaster->flags, iNextRowid++,
                                           &autoIdx, aMerged[i].iTable);
      sqlite3_free(zAuto);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  /* Build surviving index rows from the merged arrays so a live-schema
  ** top-up cannot restore pre-merge column names. Match by name
  ** because a drop and recreate can reuse a rootpage. */
  for(i=0; i<nOursSchema; i++){
    SchemaEntry *pSe = &aOursSchema[i];
    if( !pSe->zName || !pSe->zType || !pSe->zSql ) continue;
    if( strcmp(pSe->zType, "index")!=0 ) continue;
    if( !pSe->zTblName
     || !doltliteFindTableByName(aMerged, nMerged, pSe->zTblName) ){
      continue;
    }
    if( !hasSchemaConflictTable(aConflictTables, nConflictTables, pSe->zTblName)
     && findSchemaEntry(aAncSchema, nAncSchema, pSe->zName)
     && !findSchemaEntry(aTheirsSchema, nTheirsSchema, pSe->zName)
     && (!schemaEntryChangedByName(aAncSchema, nAncSchema,
                                   aOursSchema, nOursSchema,
                                   pSe->zName)
      || mergeIndexRenamedOnly(aAncSchema, nAncSchema,
                               aOursSchema, nOursSchema,
                               pSe->zName)) ){
      /* Theirs dropped it. */
      continue;
    }
    /* Pass 1 dropped the catalog entry of an index over a column the
    ** other side dropped; its row would name a column the merged table
    ** lacks. */
    if( !hasSchemaConflictTable(aConflictTables, nConflictTables, pSe->zTblName)
     && mergeIndexOverGoneColumn(aAncSchema, nAncSchema,
          aOursSchema, nOursSchema, aTheirsSchema, nTheirsSchema,
          pSe->zName, pSe->zTblName) ){
      continue;
    }
    if( !hasSchemaConflictTable(aConflictTables, nConflictTables, pSe->zTblName)
     && !schemaEntryChangedByName(aAncSchema, nAncSchema,
                                  aOursSchema, nOursSchema,
                                  pSe->zName) ){
      /* Unchanged here: theirs' loop writes it when they changed it.
      ** A schema conflict must not skip the row. The live-schema top-up
      ** would otherwise put this connection's pre-merge text beside a
      ** table the merge already rewrote. */
      if( findSchemaEntry(aTheirsSchema, nTheirsSchema, pSe->zName)
       && schemaEntryChangedByName(aAncSchema, nAncSchema,
                                   aTheirsSchema, nTheirsSchema,
                                   pSe->zName) ){
        continue;
      }
    }
    {
      SchemaEntry *pSrcTbl = findSchemaEntry(aOursSchema, nOursSchema, pSe->zTblName);
      SchemaEntry *pWinTbl = mergedSchemaChoice(
          db, aAncSchema, nAncSchema, aOursSchema, nOursSchema,
          aTheirsSchema, nTheirsSchema, aConflictTables, nConflictTables,
          0, pSe->zTblName);
      char *zSql;
      rc = retargetRelayoutIndexBeforeActions(db, pSe, pWinTbl,
          pOurCatalog, aActions, nActions, pazReindex, pnReindex);
      if( rc!=SQLITE_OK ) return rc;
      if( pSrcTbl && pWinTbl && pSrcTbl->zSql && pWinTbl->zSql
       && pSrcTbl!=pWinTbl ){
        rc = retargetIndexSqlToRenamedSlots(db, pSe->zSql, pSrcTbl, pWinTbl,
            pOurCatalog, aMerged, nMerged, &zSql);
        if( rc!=SQLITE_OK ) return rc;
        if( zSql ){
          sqlite3_free(pSe->zSql);
          pSe->zSql = zSql;
        }
      }
    }
    rc = appendMergedSchemaCatalogRecord(db, &root, pMaster->flags, iNextRowid++,
                                         pSe, pSe->iRootpage);
    if( rc!=SQLITE_OK ) return rc;
  }

  for(i=0; i<nTheirsSchema; i++){
    SchemaEntry *pSe = &aTheirsSchema[i];
    Pgno iRootpage;
    if( !pSe->zName || !pSe->zType || !pSe->zSql ) continue;
    if( strcmp(pSe->zType, "index")!=0 ) continue;
    if( !pSe->zTblName
     || !doltliteFindTableByName(aMerged, nMerged, pSe->zTblName) ){
      continue;
    }
    if( hasSchemaConflictObject(aConflictTables, nConflictTables, pSe->zName)
     || hasSchemaConflictTable(aConflictTables, nConflictTables,
                               pSe->zTblName) ){
      continue;
    }
    if( !schemaEntryChangedByName(aAncSchema, nAncSchema,
                                  aTheirsSchema, nTheirsSchema,
                                  pSe->zName) ){
      continue;
    }
    if( findSchemaEntry(aOursSchema, nOursSchema, pSe->zName)
     && schemaEntryChangedByName(aAncSchema, nAncSchema,
                                 aOursSchema, nOursSchema,
                                 pSe->zName) ){
      continue;
    }
    /* We dropped it and they only renamed a column under it. */
    if( findSchemaEntry(aAncSchema, nAncSchema, pSe->zName)
     && !findSchemaEntry(aOursSchema, nOursSchema, pSe->zName)
     && mergeIndexRenamedOnly(aAncSchema, nAncSchema,
                              aTheirsSchema, nTheirsSchema, pSe->zName) ){
      continue;
    }
    /* Pass 2 already declined this index: writing it here would displace
    ** one of ours with an index the catalog cannot load. */
    {
      SchemaEntry *pAncTbl = findSchemaEntry(aAncSchema, nAncSchema,
                                             pSe->zTblName);
      SchemaEntry *pOurTbl = findSchemaEntry(aOursSchema, nOursSchema,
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
        SchemaEntry *pOurSe = findSchemaEntry(aOursSchema, nOursSchema,
                                              pSe->zName);
        if( pOurSe && pOurSe->zType && strcmp(pOurSe->zType, "index")==0
         && pOurSe->zTblName && pSe->zTblName
         && strcmp(pOurSe->zTblName, pSe->zTblName)==0 ){
          iRootpage = pOurSe->iRootpage;
        }else{
          iRootpage = pSe->iRootpage;
        }
      }
    }
    {
      SchemaEntry *pSrcTbl = findSchemaEntry(aTheirsSchema, nTheirsSchema, pSe->zTblName);
      SchemaEntry *pWinTbl = mergedSchemaChoice(
          db, aAncSchema, nAncSchema, aOursSchema, nOursSchema,
          aTheirsSchema, nTheirsSchema, aConflictTables, nConflictTables,
          0, pSe->zTblName);
      char *zSql;
      rc = retargetRelayoutIndexBeforeActions(db, pSe, pWinTbl,
          pTheirCatalog, aActions, nActions, pazReindex, pnReindex);
      if( rc!=SQLITE_OK ) return rc;
      if( pSrcTbl && pWinTbl && pSrcTbl->zSql && pWinTbl->zSql
       && pSrcTbl!=pWinTbl ){
        rc = retargetIndexSqlToRenamedSlots(db, pSe->zSql, pSrcTbl, pWinTbl,
            pTheirCatalog, aMerged, nMerged, &zSql);
        if( rc!=SQLITE_OK ) return rc;
        if( zSql ){
          sqlite3_free(pSe->zSql);
          pSe->zSql = zSql;
        }
      }
    }
    rc = appendMergedSchemaCatalogRecord(db, &root, pMaster->flags, iNextRowid++,
                                         pSe, iRootpage);
    if( rc!=SQLITE_OK ) return rc;
  }

  for(i=0; i<nAncSchema; i++){
    rc = appendMergedHiddenIndexRow(db, &root, pMaster->flags, &iNextRowid,
                                    aMerged, nMerged,
                                    aAncSchema, nAncSchema,
                                    aOursSchema, nOursSchema,
                                    aTheirsSchema, nTheirsSchema,
                                    aConflictTables, nConflictTables,
                                    aRemap, nRemap,
                                    aAncSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<nOursSchema; i++){
    if( findSchemaEntry(aAncSchema, nAncSchema, aOursSchema[i].zName) ) continue;
    rc = appendMergedHiddenIndexRow(db, &root, pMaster->flags, &iNextRowid,
                                    aMerged, nMerged,
                                    aAncSchema, nAncSchema,
                                    aOursSchema, nOursSchema,
                                    aTheirsSchema, nTheirsSchema,
                                    aConflictTables, nConflictTables,
                                    aRemap, nRemap,
                                    aOursSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<nTheirsSchema; i++){
    if( findSchemaEntry(aAncSchema, nAncSchema, aTheirsSchema[i].zName) ) continue;
    if( findSchemaEntry(aOursSchema, nOursSchema, aTheirsSchema[i].zName) ) continue;
    rc = appendMergedHiddenIndexRow(db, &root, pMaster->flags, &iNextRowid,
                                    aMerged, nMerged,
                                    aAncSchema, nAncSchema,
                                    aOursSchema, nOursSchema,
                                    aTheirsSchema, nTheirsSchema,
                                    aConflictTables, nConflictTables,
                                    aRemap, nRemap,
                                    aTheirsSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }

  for(i=0; i<nAncSchema; i++){
    rc = appendMergedAuxSchemaRow(db, &root, pMaster->flags, &iNextRowid,
                                  aMerged, nMerged, aAncSchema, nAncSchema,
                                  aOursSchema, nOursSchema, aTheirsSchema, nTheirsSchema,
                                  aConflictTables, nConflictTables, aRemap, nRemap,
                                  aAncSchema[i].zType, aAncSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<nOursSchema; i++){
    if( findSchemaEntryInNamespace(aAncSchema, nAncSchema,
                                   aOursSchema[i].zType, aOursSchema[i].zName) ){
      continue;
    }
    rc = appendMergedAuxSchemaRow(db, &root, pMaster->flags, &iNextRowid,
                                  aMerged, nMerged, aAncSchema, nAncSchema,
                                  aOursSchema, nOursSchema, aTheirsSchema, nTheirsSchema,
                                  aConflictTables, nConflictTables, aRemap, nRemap,
                                  aOursSchema[i].zType, aOursSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<nTheirsSchema; i++){
    if( findSchemaEntryInNamespace(aAncSchema, nAncSchema,
                                   aTheirsSchema[i].zType, aTheirsSchema[i].zName) ){
      continue;
    }
    if( findSchemaEntryInNamespace(aOursSchema, nOursSchema,
                                   aTheirsSchema[i].zType, aTheirsSchema[i].zName) ){
      continue;
    }
    rc = appendMergedAuxSchemaRow(db, &root, pMaster->flags, &iNextRowid,
                                  aMerged, nMerged, aAncSchema, nAncSchema,
                                  aOursSchema, nOursSchema, aTheirsSchema, nTheirsSchema,
                                  aConflictTables, nConflictTables, aRemap, nRemap,
                                  aTheirsSchema[i].zType, aTheirsSchema[i].zName);
    if( rc!=SQLITE_OK ) return rc;
  }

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
  rc = sqlite3_open(":memory:", &tmp);
  if( tmp ) sqlite3_mutex_enter(tmp->mutex);
  if( rc!=SQLITE_OK ) goto done;
  /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
  tmp->mDbFlags |= DBFLAG_DoltliteDump;
  rc = sqlite3_exec(tmp, zSql, 0, 0, 0);
  if( rc!=SQLITE_OK ) goto done;

  zQuery = sqlite3_mprintf("PRAGMA main.table_xinfo(\"%w\")", zTable);
  if( !zQuery ){ rc = SQLITE_NOMEM; goto done; }
  rc = sqlite3_prepare_v2(tmp, zQuery, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) goto done;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ) nCol++;
  if( rc!=SQLITE_DONE ) goto done;
  sqlite3_reset(pStmt);

  if( nCol>0 ){
    pTab = sqlite3FindTable(tmp, zTable, "main");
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
    sqlite3_stmt *pEval = 0;
    char *zEval;
    if( cid<0 || cid>=pOut->nCol ) continue;
    if( bTrackKnown ){
      int bKnown;
      rc = mergeColBackfillKnown(tmp, pTab, cid, &bKnown);
      if( rc!=SQLITE_OK ) goto done;
      pOut->aKnown[cid] = (u8)bKnown;
    }
    if( !zDflt || !zDflt[0] ) continue;
    zEval = sqlite3_mprintf("SELECT %s", zDflt);
    if( !zEval ){ rc = SQLITE_NOMEM; goto done; }
    if( sqlite3_prepare_v2(tmp, zEval, -1, &pEval, 0)==SQLITE_OK
     && sqlite3_step(pEval)==SQLITE_ROW ){
      DoltliteSerialValue *m = &pOut->aVal[cid];
      sqlite3_value *pVal = sqlite3_column_value(pEval, 0);
      sqlite3ValueApplyAffinity(pVal, pTab->aCol[cid].affinity, SQLITE_UTF8);
      switch( sqlite3_value_type(pVal) ){
        case SQLITE_INTEGER:
          m->eType = SQLITE_INTEGER;
          m->i = sqlite3_value_int64(pVal);
          break;
        case SQLITE_FLOAT:
          m->eType = SQLITE_FLOAT;
          m->r = sqlite3_value_double(pVal);
          break;
        case SQLITE_TEXT:
        case SQLITE_BLOB: {
          int eValType = sqlite3_value_type(pVal);
          const void *p = 0;
          int n = 0;
          u8 *pCopy = 0;
          rc = doltliteValueTextOrBlob(pVal, eValType, &p, &n);
          if( rc!=SQLITE_OK ){
            sqlite3_finalize(pEval);
            sqlite3_free(zEval);
            goto done;
          }
          if( n>0 ){
            pCopy = sqlite3_malloc(n);
            if( !pCopy ){
              sqlite3_finalize(pEval);
              sqlite3_free(zEval);
              rc = SQLITE_NOMEM;
              goto done;
            }
            memcpy(pCopy, p, n);
          }
          pOut->apOwned[cid] = pCopy;
          m->eType = eValType;
          m->p = pCopy;
          m->n = n;
          break;
        }
        default:
          break;
      }
    }
    sqlite3_finalize(pEval);
    sqlite3_free(zEval);
  }
  rc = rc==SQLITE_DONE ? SQLITE_OK : rc;

done:
  if( pStmt ) sqlite3_finalize(pStmt);
  sqlite3_free(zQuery);
  if( tmp ){
    sqlite3_mutex_leave(tmp->mutex);
    sqlite3_close(tmp);
  }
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
  int eType;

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
    const void *p = 0;
    int n = 0;
    u8 *pCopy = 0;
    sqlite3ValueApplyAffinity(pVal, (u8)aff, SQLITE_UTF8);
    eType = sqlite3_value_type(pVal);
    memset(m, 0, sizeof(*m));
    m->eType = eType;
    if( eType==SQLITE_INTEGER ){
      m->i = sqlite3_value_int64(pVal);
    }else if( eType==SQLITE_FLOAT ){
      m->r = sqlite3_value_double(pVal);
    }else if( eType==SQLITE_TEXT || eType==SQLITE_BLOB ){
      rc = doltliteValueTextOrBlob(pVal, eType, &p, &n);
      if( rc==SQLITE_OK && n>0 ){
        pCopy = sqlite3_malloc(n);
        if( !pCopy ) rc = SQLITE_NOMEM;
        else memcpy(pCopy, p, n);
      }
      if( rc==SQLITE_OK ){
        m->p = pCopy;
        m->n = n;
        *ppOwned = pCopy;
      }
    }else{
      m->eType = SQLITE_NULL;
    }
  }
  sqlite3ValueFree(pVal);
  return rc;
}

static void relayoutFieldValue(
  const u8 *pRec,
  const DoltliteRecordInfo *pInfo,
  int src,
  DoltliteSerialValue *m
){
  int st = pInfo->aType[src];
  const u8 *body = pRec + pInfo->aOffset[src];
  memset(m, 0, sizeof(*m));
  m->eType = SQLITE_NULL;
  if( st==0 ) return;
  if( dlSerialIsInt(st) ){
    m->eType = SQLITE_INTEGER;
    if( st==8 ) m->i = 0;
    else if( st==9 ) m->i = 1;
    else m->i = dlReadIntBytes(body, dlSerialTypeLen((u64)st));
  }else if( st==7 ){
    u64 bits = (u64)dlReadIntBytes(body, 8);
    double d;
    memcpy(&d, &bits, sizeof(d));
    m->eType = SQLITE_FLOAT;
    m->r = d;
  }else if( st>=12 ){
    m->eType = (st & 1) ? SQLITE_TEXT : SQLITE_BLOB;
    m->p = body;
    m->n = dlSerialTypeLen((u64)st);
  }
}

static int mergeRecordLayoutLoad(
  const char *zSql, const char *zTable, int nCol,
  int *aRecord, int *pnRecord, char *aAff, DoltliteColInfo *pCi
){
  sqlite3 *tmp = 0;
  Table *pTab;
  int i, rc;
  rc = sqlite3_open(":memory:", &tmp);
  if( rc==SQLITE_OK ){
    /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
    tmp->mDbFlags |= DBFLAG_DoltliteDump;
    rc = sqlite3_exec(tmp, zSql, 0, 0, 0);
  }
  if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(tmp);
  if( rc==SQLITE_OK ){
    pTab = sqlite3FindTable(tmp, zTable, "main");
    if( !pTab || pTab->nCol!=nCol ){
      rc = SQLITE_CORRUPT;
    }else{
      if( aRecord && pnRecord ){
        Index *pPk = HasRowid(pTab) ? 0 : sqlite3PrimaryKeyIndex(pTab);
        *pnRecord = pTab->nNVCol;
        for(i=0; i<nCol; i++){
          aRecord[i] = (pTab->aCol[i].colFlags & COLFLAG_VIRTUAL) ? -1
              : pPk ? sqlite3TableColumnToIndex(pPk, i)
              : sqlite3TableColumnToStorage(pTab, i);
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
  if( tmp ) sqlite3_close(tmp);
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
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *cache = doltliteGetCache(db);
  ParsedColumn *aAnc = 0, *aOurs = 0, *aTheirs = 0;
  int nAnc = 0, nOurs = 0, nTheirs = 0;
  int *aMap = 0;
  int *aMergedRecord = 0;
  int *aTheirsRecord = 0;
  char *aOursAff = 0;
  char *aTheirsAff = 0;
  int nMerged;
  int nMergedRecord = 0;
  int nTheirsRecord = 0;
  int nDropped = 0;
  ProllyMutMap mm;
  int mmInit = 0;
  ProllyCursor cur;
  int curInit = 0;
  int isIntKey = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;
  MergeColDefaults oursDefaults;
  MergeColDefaults theirsDefaults;
  DoltliteColInfo sideCi;
  int sideCiInit = 0;
  DoltliteRecordInfo info, kinfo;
  u8 *pKeyRec = 0;
  ProllyCursor oursCur;
  int oursCurInit = 0;
  DoltliteSerialValue *aMem = 0;
  u8 **apOwned = 0;
  u8 *aSupplied = 0;
  int bSameKey;
  int bAncestorGap;
  int nMem;
  int *aOursAnc;
  int *aTheirsAnc = 0;
  int bReuse;
  int bSlotRenames;
  int rc, res, j;

  bAncestorGap = 0;
  aOursAnc = 0;
  bReuse = 0;
  memset(&oursDefaults, 0, sizeof(oursDefaults));
  memset(&theirsDefaults, 0, sizeof(theirsDefaults));
  memset(&sideCi, 0, sizeof(sideCi));
  doltliteRecordInfoInit(&info);
  doltliteRecordInfoInit(&kinfo);

  memset(pOutRoot, 0, sizeof(*pOutRoot));
  /* Reading an int-key tree with a clustered-key cursor (or the reverse)
  ** is not a place to rewrite values. The fast copy stays. */
  bSameKey = ((flags ^ srcFlags) & PROLLY_NODE_INTKEY)==0;
  rc = parseColumns(zAncSql, &aAnc, &nAnc);
  if( rc!=SQLITE_OK ) return rc;
  rc = parseColumns(zOursSql, &aOurs, &nOurs);
  if( rc!=SQLITE_OK ){ freeColumns(aAnc, nAnc); return rc; }
  rc = parseColumns(zTheirsSql, &aTheirs, &nTheirs);
  if( rc!=SQLITE_OK ){
    freeColumns(aAnc, nAnc); freeColumns(aOurs, nOurs); return rc;
  }

  bSlotRenames = nAnc==nOurs && nOurs==nTheirs;
  for(j=0; bSlotRenames && j<nAnc; j++){
    bSlotRenames = parsedColumnDefinitionsMatch(&aOurs[j], &aAnc[j])
                && parsedColumnDefinitionsMatch(&aTheirs[j], &aAnc[j]);
  }

  if( bSlotRenames && pAncRoot ){
    int bOurSlots = 0, bTheirSlots = 0;
    int bLost = 0;
    if( strcmp(zAncSql, zOursSql)!=0 ){
      rc = mergeSchemaReusesColumnSlots(db, pAncRoot, pOursRoot,
          ancFlags, flags, zAncSql, zOursSql, zTable, 1, &bOurSlots);
      if( rc==SQLITE_OK && bOurSlots ){
        rc = mergeRenamedValuesLost(db, pAncRoot, pOursRoot, ancFlags, flags,
            zAncSql, zOursSql, zTable, 0, 0, &bLost);
        if( bLost ) bOurSlots = 0;
      }
      if( rc!=SQLITE_OK ) goto done;
    }
    if( strcmp(zAncSql, zTheirsSql)!=0 ){
      rc = mergeSchemaReusesColumnSlots(db, pAncRoot, pTheirsRoot,
          ancFlags, srcFlags, zAncSql, zTheirsSql, zTable, 1, &bTheirSlots);
      if( rc==SQLITE_OK && bTheirSlots ){
        rc = mergeRenamedValuesLost(db, pAncRoot, pTheirsRoot, ancFlags,
            srcFlags, zAncSql, zTheirsSql, zTable, 0, 0, &bLost);
        if( bLost ) bTheirSlots = 0;
      }
      if( rc!=SQLITE_OK ) goto done;
    }
    bSlotRenames = bOurSlots || bTheirSlots;
  }

  nMerged = nOurs;
  aMap = sqlite3_malloc((nTheirs>0 ? nTheirs : 1) * (int)sizeof(int));
  aMergedRecord = sqlite3_malloc(
      (nOurs+nTheirs>0 ? nOurs+nTheirs : 1) * (int)sizeof(int));
  aTheirsRecord = sqlite3_malloc(
      (nTheirs>0 ? nTheirs : 1) * (int)sizeof(int));
  aOursAnc = sqlite3_malloc((nOurs>0 ? nOurs : 1) * (int)sizeof(int));
  aTheirsAnc = sqlite3_malloc((nTheirs>0 ? nTheirs : 1) * (int)sizeof(int));
  aOursAff = sqlite3_malloc(nOurs>0 ? nOurs : 1);
  aTheirsAff = sqlite3_malloc(nTheirs>0 ? nTheirs : 1);
  if( !aMap || !aMergedRecord || !aTheirsRecord
   || !aOursAnc || !aTheirsAnc || !aOursAff || !aTheirsAff ){
    rc = SQLITE_NOMEM;
    goto done;
  }
  mergeMapColumnsToAncestor(aAnc, nAnc, aOurs, nOurs, aOursAnc);
  mergeMapColumnsToAncestor(aAnc, nAnc, aTheirs, nTheirs, aTheirsAnc);
  /* Dropping b and renaming a to b leaves the same names as dropping a.
  ** Kept cells tell them apart. Pair by those cells so the dropped
  ** column's values do not overwrite the renamed column. */
  if( nOurs<nAnc && pAncRoot ){
    char *zReuse = 0;
    rc = mergeRenameHoldingDroppedName(
        db, pAncRoot, pOursRoot, ancFlags, flags,
        zAncSql, zOursSql, zTable, aOursAnc, nOurs, &zReuse);
    if( rc!=SQLITE_OK ){ sqlite3_free(zReuse); goto done; }
    bReuse = zReuse!=0;
    sqlite3_free(zReuse);
  }
  if( pAncRoot ){
    rc = mergeMapUnmatchedColumns(db, pAncRoot, pOursRoot, ancFlags, flags,
                                  zAncSql, zOursSql, zTable, aOursAnc, nOurs, pzErrMsg);
    if( rc==SQLITE_OK ){
      rc = mergeMapUnmatchedColumns(db, pAncRoot, pTheirsRoot, ancFlags, srcFlags,
                                    zAncSql, zTheirsSql, zTable, aTheirsAnc, nTheirs, pzErrMsg);
    }
    if( rc!=SQLITE_OK ) goto done;
  }
  for(j=0; j<nOurs; j++){
    aMergedRecord[j] = parsedColumnIsVirtual(&aOurs[j])
        ? -1 : nMergedRecord++;
  }
  for(j=0; j<nTheirs; j++){
    aTheirsRecord[j] = parsedColumnIsVirtual(&aTheirs[j])
        ? -1 : nTheirsRecord++;
  }
  if( !isIntKey || bSameKey ){
    rc = mergeRecordLayoutLoad(zOursSql, zTable, nOurs,
        isIntKey ? 0 : aMergedRecord,
        isIntKey ? 0 : &nMergedRecord,
        bSameKey ? aOursAff : 0, 0);
    if( rc==SQLITE_OK ){
      rc = mergeRecordLayoutLoad(zTheirsSql, zTable, nTheirs,
          isIntKey ? 0 : aTheirsRecord,
          isIntKey ? 0 : &nTheirsRecord,
          bSameKey ? aTheirsAff : 0,
          isIntKey ? 0 : &sideCi);
    }
    if( !isIntKey ) sideCiInit = 1;
    if( rc!=SQLITE_OK ) goto done;
  }
  for(j=0; j<nTheirs; j++){
    int found = -1;
    int bInAnc = 0;
    if( bReuse ){
      int ai = parsedColumnIndexByName(aAnc, nAnc, aTheirs[j].zName);
      if( ai>=0 ){
        int k;
        bInAnc = 1;
        for(k=0; k<nOurs; k++){
          if( aOursAnc[k]==ai ){ found = k; break; }
        }
        goto mapped;
      }
    }
    found = parsedColumnIndexByName(
        aOurs, nOurs, aTheirs[j].zName);
    if( aTheirsAnc[j]>=0
     && (found<0 || aOursAnc[found]!=aTheirsAnc[j]) ){
      int k;
      bInAnc = 1;
      for(k=0; k<nOurs; k++){
        if( aOursAnc[k]==aTheirsAnc[j]
         && parsedColumnIndexByName(aTheirs, nTheirs, aOurs[k].zName)<0 ){
          found = k;
          break;
        }
      }
    }
    /* A swap keeps each value in its slot. Matching by name would move
    ** the cell onto the column that inherited the old name. Same column
    ** count: a drop shifts later same-typed columns and is not a swap. */
    if( bSlotRenames
     && j<nAnc
     && sqlite3_stricmp(aTheirs[j].zName, aOurs[j].zName)!=0
     && parsedColumnDefinitionsMatch(&aTheirs[j], &aAnc[j])
     && parsedColumnDefinitionsMatch(&aOurs[j], &aAnc[j]) ){
      int dstOfSrcName = parsedColumnIndexByName(
          aOurs, nOurs, aTheirs[j].zName);
      int srcOfDstName = parsedColumnIndexByName(
          aTheirs, nTheirs, aOurs[j].zName);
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
    if( bSlotRenames
     && j<nAnc
     && sqlite3_stricmp(aTheirs[j].zName, aAnc[j].zName)==0
     && sqlite3_stricmp(aOurs[j].zName, aAnc[j].zName)!=0
     && parsedColumnDefinitionsMatch(&aTheirs[j], &aAnc[j])
     && parsedColumnDefinitionsMatch(&aOurs[j], &aAnc[j]) ){
      found = j;
      bInAnc = 1;
    }
mapped:
    if( found>=0 ){
      aMap[j] = found;
    }else if( bInAnc ){
      /* Merged layout dropped it. Appending would resurrect dropped data. */
      aMap[j] = -1;
      nDropped++;
    }else{
      aMap[j] = nMerged;
      aMergedRecord[nMerged] = parsedColumnIsVirtual(&aTheirs[j])
          ? -1 : nMergedRecord++;
      nMerged++;
    }
  }
  for(j=0; j<nTheirs; j++){
    int k;
    if( aMap[j]<0 ) continue;
    for(k=0; k<j; k++){
      if( aMap[k]==aMap[j] ){ rc = SQLITE_ERROR; goto done; }
    }
  }
  if( nMergedRecord > DOLTLITE_MAX_RECORD_FIELDS ){
    rc = SQLITE_ERROR;
    goto done;
  }

  /* Already at merged positions; trailing adds read as absent anyway.
  ** A changed affinity still rewrites each field, so a TEXT column
  ** does not keep the other side's integer. */
  if( nDropped==0 && !bFillSharedDefaults
   && !(bSameKey && sideAffinityDiffers(aOursAff, nOurs, aTheirsAff, nTheirs, aMap)) ){
    int bSamePositions = 1;
    for(j=0; j<nTheirs; j++){
      if( aMap[j]!=j || aTheirsRecord[j]!=aMergedRecord[aMap[j]] ){
        bSamePositions = 0;
        break;
      }
    }
    if( bSamePositions ){
      memcpy(pOutRoot, pTheirsRoot, sizeof(*pOutRoot));
      goto done;
    }
  }

  /* Unsupplied slots take the owning schema's declared default. */
  rc = mergeColDefaultsLoad(zOursSql, zTable, zSharedSql!=0, &oursDefaults);
  if( rc!=SQLITE_OK ) goto done;
  rc = mergeColDefaultsLoad(zTheirsSql, zTable, 0, &theirsDefaults);
  if( rc!=SQLITE_OK ) goto done;

  if( zSharedSql ){
    ParsedColumn *aShared = 0;
    int nShared = 0;
    rc = parseColumns(zSharedSql, &aShared, &nShared);
    if( rc!=SQLITE_OK ) goto done;
    /* Use the backfill default for shared additions when SQLite can supply
    ** one. Keep the synthetic field for additions with no known base. */
    for(j=0; j<nOurs && j<oursDefaults.nCol; j++){
      if( !oursDefaults.aKnown[j]
       && parsedColumnIndexByName(aAnc, nAnc, aOurs[j].zName)<0
       && parsedColumnIndexByName(aShared, nShared, aOurs[j].zName)>=0 ){
        oursDefaults.aVal[j].eType = SQLITE_NULL;
        bAncestorGap = 1;
      }
    }
    freeColumns(aShared, nShared);
  }

  rc = prollyMutMapInit(&mm, (u8)isIntKey);
  if( rc!=SQLITE_OK ) goto done;
  mmInit = 1;

  if( !prollyHashIsEmpty(pOursRoot) ){
    prollyCursorInit(&oursCur, cs, cache, pOursRoot, flags);
    oursCurInit = 1;
  }

  nMem = nMergedRecord + bAncestorGap;
  if( nMem>0
   && !(aMem = sqlite3_malloc64((sqlite3_uint64)nMem * sizeof(*aMem))) ){
    rc = SQLITE_NOMEM; goto done;
  }
  if( nMergedRecord>0 ){
    apOwned = sqlite3_malloc64((sqlite3_uint64)nMergedRecord * sizeof(*apOwned));
    if( !apOwned ){ rc = SQLITE_NOMEM; goto done; }
    memset(apOwned, 0, (size_t)nMergedRecord * sizeof(*apOwned));
    aSupplied = sqlite3_malloc64((sqlite3_uint64)nMergedRecord);
    if( !aSupplied ){ rc = SQLITE_NOMEM; goto done; }
  }

  prollyCursorInit(&cur, cs, cache, pTheirsRoot, flags);
  curInit = 1;
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK ) goto done;

  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0; int nVal = 0;
    const u8 *pKey = 0; int nKey = 0; i64 intKey = 0;
    int nEmit = 0, k;
    int rowOnlyTheirs;
    u8 *pNew = 0; int nNew = 0;

    prollyCursorValue(&cur, &pVal, &nVal);
    if( isIntKey ){
      intKey = prollyCursorIntKey(&cur);
    }else{
      prollyCursorKey(&cur, &pKey, &nKey);
    }

    /* Dual-schema relayout fills defaults only for rows unique to this side.
    ** A one-sided append projects every row into the wider logical layout. */
    rowOnlyTheirs = 0;
    if( oursCurInit ){
      int oursRes = 0;
      if( isIntKey ){
        rc = prollyCursorSeekInt(&oursCur, intKey, &oursRes);
      }else{
        rc = prollyCursorSeekBlob(&oursCur, pKey, nKey, &oursRes);
      }
      if( rc!=SQLITE_OK ) goto done;
      rowOnlyTheirs = !(oursRes==0 && prollyCursorIsValid(&oursCur));
    }else{
      rowOnlyTheirs = 1;
    }

    clearOwnedFields(apOwned, nMergedRecord);
    doltliteParseRecord(pVal, nVal, &info);
    for(k=0; k<nMergedRecord; k++){
      memset(&aMem[k], 0, sizeof(aMem[k]));
      aMem[k].eType = SQLITE_NULL;
      aSupplied[k] = 0;
    }
    if( rowOnlyTheirs || bFillSharedDefaults ){
      for(k=0; k<nOurs && k<oursDefaults.nCol; k++){
        int tgt = aMergedRecord[k];
        if( tgt>=0 ) aMem[tgt] = oursDefaults.aVal[k];
      }
      for(j=0; j<nTheirs; j++){
        if( aMap[j]>=nOurs && j<theirsDefaults.nCol ){
          int tgt = aMergedRecord[aMap[j]];
          if( tgt>=0 ) aMem[tgt] = theirsDefaults.aVal[j];
        }
      }
    }
    for(j=0; j<nTheirs; j++){
      int src = aTheirsRecord[j];
      int tgt;
      DoltliteSerialValue *m;
      if( src<0 || src>=info.nField || aMap[j]<0 ) continue;
      tgt = aMergedRecord[aMap[j]];
      if( tgt<0 ) continue;
      m = &aMem[tgt];
      relayoutFieldValue(pVal, &info, src, m);
      aSupplied[tgt] = 1;
      if( bSameKey && aMap[j]<nOurs ){
        char affTo = aOursAff[aMap[j]];
        char affFrom = aTheirsAff[j];
        if( affTo!=affFrom ){
          u8 *pOwned = 0;
          rc = relayoutApplyAffinity(db, m, affTo, &pOwned);
          if( rc!=SQLITE_OK ) goto done;
          sqlite3_free(apOwned[tgt]);
          apOwned[tgt] = pOwned;
        }
      }
      /* Copied from the source record, so an encoded NULL is present.
      ** A column this loop skipped stays omitted and keeps its default. */
      if( tgt+1>nEmit ) nEmit = tgt+1;
    }
    for(k=0; k<nMergedRecord; k++){
      if( aMem[k].eType!=SQLITE_NULL && k+1>nEmit ) nEmit = k+1;
    }

    /* A PK-covering row stores an empty record; once a filled default or
    ** synthetic ancestor gap makes the record non-empty its key columns
    ** must be spelled out too. */
    if( (nEmit>0 || bAncestorGap) && nVal==0 && sideCiInit ){
      int nKeyRec = 0;
      rc = doltliteRecordFromClusteredKeyCols(db, &sideCi, pKey, nKey,
                                              &pKeyRec, &nKeyRec);
      if( rc!=SQLITE_OK ) goto done;
      doltliteParseRecord(pKeyRec, nKeyRec, &kinfo);
      for(j=0; j<nTheirs; j++){
        int src = aTheirsRecord[j];
        int tgt;
        if( src<0 || src>=kinfo.nField || aMap[j]<0 ) continue;
        tgt = aMergedRecord[aMap[j]];
        if( tgt<0 ) continue;
        relayoutFieldValue(pKeyRec, &kinfo, src, &aMem[tgt]);
        aSupplied[tgt] = 1;
        if( bSameKey && aMap[j]<nOurs ){
          char affTo = aOursAff[aMap[j]];
          char affFrom = aTheirsAff[j];
          if( affTo!=affFrom ){
            u8 *pOwned = 0;
            rc = relayoutApplyAffinity(db, &aMem[tgt], affTo, &pOwned);
            if( rc!=SQLITE_OK ) goto done;
            sqlite3_free(apOwned[tgt]);
            apOwned[tgt] = pOwned;
          }
        }
        /* Parsed from the key record, including an encoded NULL. */
        if( tgt+1>nEmit ) nEmit = tgt+1;
      }
      doltliteRecordInfoClear(&kinfo);
    }

    /* Only a PK-covering clustered row may store an empty record. */
    if( nEmit==0 && isIntKey && nMergedRecord>0 ) nEmit = 1;

    /* A field before the last emitted one is stored, not omitted: a slot
    ** this row never supplied must hold the default a reader would see. */
    k = bAncestorGap ? nMergedRecord : nEmit;
    for(j=0; j<nOurs && j<oursDefaults.nCol; j++){
      int tgt = aMergedRecord[j];
      if( tgt<0 || tgt>=k || aSupplied[tgt] || aMem[tgt].eType!=SQLITE_NULL ){
        continue;
      }
      aMem[tgt] = oursDefaults.aVal[j];
    }
    for(j=0; j<nTheirs; j++){
      int tgt = (aMap[j]>=0 && j<theirsDefaults.nCol) ? aMergedRecord[aMap[j]] : -1;
      if( tgt<0 || tgt>=k || aSupplied[tgt] ) continue;
      aMem[tgt] = theirsDefaults.aVal[j];
    }

    /* Past the real columns, so neither side has this field. The diff
    ** then sees both branches as edits, and the cell merge leaves it off. */
    if( bAncestorGap ){
      memset(&aMem[nMergedRecord], 0, sizeof(aMem[0]));
      aMem[nMergedRecord].eType = SQLITE_INTEGER;
      aMem[nMergedRecord].i = 1;
      nEmit = nMergedRecord + 1;
    }

    if( nEmit>0 ){
      pNew = doltliteBuildRecord(aMem, nEmit, &nNew);
      if( !pNew ){ rc = SQLITE_NOMEM; goto done; }
    }
    rc = prollyMutMapInsert(&mm, pKey, nKey, intKey, pNew, nNew);
    sqlite3_free(pNew);
    sqlite3_free(pKeyRec);
    pKeyRec = 0;
    doltliteRecordInfoClear(&info);
    if( rc!=SQLITE_OK ) goto done;

    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) goto done;
  }

  {
    ProllyMutator mut;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = cs;
    mut.pCache = cache;
    memset(&mut.oldRoot, 0, sizeof(mut.oldRoot));
    mut.pEdits = &mm;
    mut.flags = flags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) memcpy(pOutRoot, &mut.newRoot, sizeof(ProllyHash));
  }

done:
  doltliteRecordInfoClear(&info);
  doltliteRecordInfoClear(&kinfo);
  clearOwnedFields(apOwned, nMergedRecord);
  sqlite3_free(apOwned);
  sqlite3_free(aSupplied);
  sqlite3_free(aMem); sqlite3_free(pKeyRec);
  mergeColDefaultsFree(&oursDefaults);
  mergeColDefaultsFree(&theirsDefaults);
  if( sideCiInit ) doltliteFreeColInfo(&sideCi);
  if( oursCurInit ) prollyCursorClose(&oursCur);
  if( curInit ) prollyCursorClose(&cur);
  if( mmInit ) prollyMutMapFree(&mm);
  sqlite3_free(aMap);
  sqlite3_free(aMergedRecord);
  sqlite3_free(aTheirsRecord);
  sqlite3_free(aOursAnc);
  sqlite3_free(aTheirsAnc);
  sqlite3_free(aOursAff);
  sqlite3_free(aTheirsAff);
  freeColumns(aAnc, nAnc);
  freeColumns(aOurs, nOurs);
  freeColumns(aTheirs, nTheirs);
  return rc;
}

#endif /* DOLTLITE_PROLLY */
