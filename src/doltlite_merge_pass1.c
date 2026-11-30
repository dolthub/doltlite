#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"

static void mergePass1Free(MergePass1Ctx *c){
  sqlite3_free(c->aPatches);
  c->aPatches = 0;
  c->nPatches = c->nPatchesAlloc = 0;
}

static int mergePass1NoteSchemaConflict(
  MergePass1Ctx *c,
  const char *zTable,
  const char *zObject
){
  int added = 0;
  int rc = appendSchemaConflict(
      c->ppConflictTables, c->pnConflictTables,
      zTable ? zTable : "", zObject ? zObject : "", &added);
  if( rc!=SQLITE_OK ) return rc;
  if( added ) (*c->pTotalConflicts)++;
  return SQLITE_OK;
}

static void mergePass1FreeIdxInfo(MergeIndexInfo *aIdxInfo, int nIdxInfo){
  int i;
  if( !aIdxInfo ) return;
  for(i=0; i<nIdxInfo; i++){
    if( aIdxInfo[i].pKeyInfo ){
      sqlite3KeyInfoUnref(aIdxInfo[i].pKeyInfo);
      aIdxInfo[i].pKeyInfo = 0;
    }
    doltlitePartialIndexClear(&aIdxInfo[i].part);
  }
  sqlite3_free(aIdxInfo);
}

static int mergePass1CollectIndexes(
  MergePass1Ctx *c,
  const char *zName,
  MergeIndexInfo **paIdxInfo,
  int *pnIdxInfo
){
  Table *pTab;
  Index *pIdx;
  int nIdx = 0;
  MergeIndexInfo *aIdxInfo = 0;
  int nIdxInfo = 0;
  int rc = SQLITE_OK;

  *paIdxInfo = 0;
  *pnIdxInfo = 0;
  if( !zName || !c->db ) return SQLITE_OK;

  pTab = sqlite3FindTable(c->db, zName, "main");
  /* Ours renamed the table and the rename was lifted out of the merge:
  ** the live table still carries the new name. */
  if( !pTab && c->ppSchemaActions && c->pnSchemaActions ){
    int i;
    for(i=0; i<*c->pnSchemaActions && !pTab; i++){
      SchemaMergeAction *pAct = &(*c->ppSchemaActions)[i];
      if( pAct->zRenameTable && pAct->zTableName
       && sqlite3_stricmp(pAct->zTableName, zName)==0 ){
        pTab = sqlite3FindTable(c->db, pAct->zRenameTable, "main");
      }
    }
  }
  if( !pTab ) return SQLITE_OK;

  for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext) nIdx++;
  if( nIdx<=0 ) return SQLITE_OK;

  aIdxInfo = sqlite3_malloc(nIdx * (int)sizeof(MergeIndexInfo));
  if( !aIdxInfo ){
    /* Else table rows merge with stale secondary indexes. */
    return SQLITE_NOMEM;
  }
  memset(aIdxInfo, 0, nIdx*(int)sizeof(MergeIndexInfo));

  for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext){
    struct TableEntry *oursIdx;
    /* WITHOUT ROWID PK is the table tree; skip it. */
    if( pIdx->idxType==SQLITE_IDXTYPE_PRIMARYKEY && !HasRowid(pTab) ) continue;
    oursIdx = findCatalogEntryBySchemaObject(
        c->aOurs, c->nOurs, c->aOursSchema, c->nOursSchema,
        "index", pIdx->zName, zName);
    if( oursIdx ){
      MergeIndexInfo *mi = &aIdxInfo[nIdxInfo];
      mi->iTable = oursIdx->iTable;
      memcpy(&mi->oursRoot, &oursIdx->root, sizeof(ProllyHash));
      mi->nColumn = pIdx->nKeyCol;
      mi->aiColumn = pIdx->aiColumn;
      mi->pKeyInfo = doltliteKeyInfoOfIndex(c->db, pIdx);
      if( !mi->pKeyInfo ){
        mergePass1FreeIdxInfo(aIdxInfo, nIdxInfo);
        return SQLITE_NOMEM;
      }
      mi->iPKey = pTab->iPKey;
      mi->pIdx = pIdx;
      nIdxInfo++;
      rc = doltlitePartialIndexLoad(c->db, pIdx, &mi->part);
      if( rc!=SQLITE_OK ){
        mergePass1FreeIdxInfo(aIdxInfo, nIdxInfo);
        return rc;
      }
    }
  }

  *paIdxInfo = aIdxInfo;
  *pnIdxInfo = nIdxInfo;
  return rc;
}

static int mergePass1RecordIndexPatches(
  MergePass1Ctx *c,
  MergeIndexInfo *aIdxInfo,
  int nIdxInfo
){
  int ix;
  for(ix=0; ix<nIdxInfo; ix++){
    if( c->nPatches >= c->nPatchesAlloc ){
      int newAlloc = c->nPatchesAlloc ? c->nPatchesAlloc*2 : 4;
      void *pNew = sqlite3_realloc(c->aPatches,
          newAlloc * (int)sizeof(IndexMergePatch));
      if( !pNew ) return SQLITE_NOMEM;
      c->aPatches = pNew;
      c->nPatchesAlloc = newAlloc;
    }
    c->aPatches[c->nPatches].iTable = aIdxInfo[ix].iTable;
    memcpy(&c->aPatches[c->nPatches].mergedRoot,
           &aIdxInfo[ix].mergedRoot, sizeof(ProllyHash));
    c->nPatches++;
  }
  return SQLITE_OK;
}

static int mergePass1MergeTableData(
  MergePass1Ctx *c,
  const char *zName,
  const char *zLogicalName,
  struct TableEntry *pOurs,
  struct TableEntry *pAnc,
  const ProllyHash *pTheirsRoot,
  int ourSchemaChanged,
  int theirSchemaChanged,
  int schemaChoice,
  struct TableEntry *pTheirsEntry
){
  ProllyHash mergedTableRoot, theirRelayout;
  struct TableEntry ourRelayout, ancRelayout;
  int nConflicts = 0;
  DoltliteConflictRow *aConflictRows = 0;
  MergeIndexInfo *aIdxInfo = 0;
  int nIdxInfo = 0;
  MergeRowPolicy rowPolicy;
  const MergeRowPolicy *pRowPolicy = 0;
  int rc;
  int handled = 0;

  memset(&rowPolicy, 0, sizeof(rowPolicy));

  rc = mergePass1CollectIndexes(c, zName, &aIdxInfo, &nIdxInfo);
  if( rc!=SQLITE_OK ) return rc;

  if( nIdxInfo==0
   && !doltliteVirtualBaseMergeTouches(c->db, zName)
   && canFastMerge(c->db, zName, !ourSchemaChanged && !theirSchemaChanged) ){
    rc = prollyThreeWayMergeFast(
      doltliteGetChunkStore(c->db), doltliteGetCache(c->db),
      &pAnc->root, &pOurs->root, pTheirsRoot,
      pOurs->flags, &mergedTableRoot, &handled);
    if( rc!=SQLITE_OK ){
      mergePass1FreeIdxInfo(aIdxInfo, nIdxInfo);
      return rc;
    }
  }

  if( !handled ){
    sqlite3 *pSchemaDb = 0;
    Table *pTab = 0;
    rc = mergeRowTable(c, zName,
        ourSchemaChanged || theirSchemaChanged,
        schemaChoice==SCHEMA_MERGE_THEIRS
          || (theirSchemaChanged && !ourSchemaChanged),
        &pSchemaDb, &pTab);
    if( rc==SQLITE_OK ){
      rc = mergeRebindIndexes(c, aIdxInfo, nIdxInfo, pSchemaDb, pTab);
    }
    if( rc==SQLITE_OK && zName && (ourSchemaChanged || theirSchemaChanged) ){
      rc = mergeRowPolicy(c, zName, pSchemaDb, pTab,
          schemaChoice==SCHEMA_MERGE_THEIRS
            || (theirSchemaChanged && !ourSchemaChanged), &rowPolicy);
      pRowPolicy = &rowPolicy;
    }
    ourRelayout = *pOurs;
    ancRelayout = *pAnc;
    if( rc==SQLITE_OK ){
      rc = mergeRowAddedDefaults(c, zName, pSchemaDb, pOurs, pAnc,
          pTheirsRoot, schemaChoice==SCHEMA_MERGE_THEIRS
            || (theirSchemaChanged && !ourSchemaChanged),
          &ourRelayout.root, &ancRelayout.root, &theirRelayout);
      pOurs = &ourRelayout;
      pAnc = &ancRelayout;
      pTheirsRoot = &theirRelayout;
    }
    if( rc==SQLITE_OK ) rc = mergeTableRows(c->db, pTab,
                        &pAnc->root, &pOurs->root,
                        pTheirsRoot, pOurs->flags,
                        pAnc->flags, pTheirsEntry->flags,
                        &mergedTableRoot, &nConflicts, &aConflictRows,
                        aIdxInfo, nIdxInfo, pRowPolicy);
    if( rc==SQLITE_OK && pRowPolicy ){
      rc = mergeCanonicalRows(c->db, pTab, pOurs->flags, &mergedTableRoot);
    }
    if( rc==SQLITE_OK ) rc = mergePass1RecordIndexPatches(c, aIdxInfo, nIdxInfo);
    mergePass1FreeIdxInfo(aIdxInfo, nIdxInfo);
    aIdxInfo = 0;
    nIdxInfo = 0;
    sqlite3_free(rowPolicy.aiDeleteCompareFields);
    sqlite3_free(rowPolicy.aiDropFields);
    sqlite3_free(rowPolicy.aiUnknownBaseFields);
    sqlite3_free(rowPolicy.aInsertSides);
    sqlite3_close(pSchemaDb);
    if( rc!=SQLITE_OK ){
      freeConflictRows(aConflictRows, nConflicts);
      return rc;
    }
  }

  rc = mergePass1RecordIndexPatches(c, aIdxInfo, nIdxInfo);
  mergePass1FreeIdxInfo(aIdxInfo, nIdxInfo);
  if( rc!=SQLITE_OK ){
    freeConflictRows(aConflictRows, nConflicts);
    return rc;
  }

  {
    struct TableEntry merged = *pOurs;
    memcpy(&merged.root, &mergedTableRoot, sizeof(ProllyHash));
    if( schemaChoice==SCHEMA_MERGE_THEIRS
     || (theirSchemaChanged && !ourSchemaChanged) ){
      memcpy(&merged.schemaHash, &pTheirsEntry->schemaHash, sizeof(ProllyHash));
      merged.flags = pTheirsEntry->flags;
    }
    c->aMerged[(*c->pnMerged)++] = merged;
  }

  /* An index tree is rebuilt from its merged table, so key collisions that
  ** compare equal but differ in bytes (1 vs 1.0, NOCASE) are not conflicts. */
  if( !zName && nConflicts>0 ){
    freeConflictRows(aConflictRows, nConflicts);
    return SQLITE_OK;
  }

  if( nConflicts>0 ){
    *c->pTotalConflicts += nConflicts;
    rc = appendConflictTable(c->ppConflictTables, c->pnConflictTables,
                             zLogicalName ? zLogicalName : "",
                             nConflicts, aConflictRows);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int mergePass1ResolveOursEntry(
  MergePass1Ctx *c,
  int iOurs,
  const char **pzName,
  const char **pzLogicalName,
  const char **pzSchemaMergeName,
  const char **pzSchemaConflictTable,
  struct TableEntry **ppAnc,
  struct TableEntry **ppTheirs,
  int *pbSkipMaster
){
  const char *zName = c->aOurs[iOurs].zName;

  *pzName = zName;
  *pzLogicalName = zName;
  *pzSchemaMergeName = zName;
  *pzSchemaConflictTable = zName;
  *ppAnc = 0;
  *ppTheirs = 0;
  *pbSkipMaster = 0;

  if( c->aOurs[iOurs].iTable==1 ){
    *pbSkipMaster = 1;
    return SQLITE_OK;
  }

  if( !zName ){
    SchemaEntry *pOurSe = findSchemaEntryByRootpage(
        c->aOursSchema, c->nOursSchema, c->aOurs[iOurs].iTable);
    if( pOurSe && pOurSe->zName && pOurSe->zType
     && strcmp(pOurSe->zType, "index")==0 ){
      *pzLogicalName = pOurSe->zName;
      *pzSchemaMergeName = pOurSe->zName;
      *pzSchemaConflictTable = pOurSe->zTblName
          ? pOurSe->zTblName : pOurSe->zName;
      *ppAnc = findCatalogEntryBySchemaObject(
          c->aAnc, c->nAnc, c->aAncSchema, c->nAncSchema,
          pOurSe->zType, pOurSe->zName, pOurSe->zTblName);
      *ppTheirs = findCatalogEntryBySchemaObject(
          c->aTheirs, c->nTheirs, c->aTheirsSchema, c->nTheirsSchema,
          pOurSe->zType, pOurSe->zName, pOurSe->zTblName);
      return SQLITE_OK;
    }
    *ppAnc = doltliteFindTableByNumber(c->aAnc, c->nAnc, c->aOurs[iOurs].iTable);
    *ppTheirs = doltliteFindTableByNumber(
        c->aTheirs, c->nTheirs, c->aOurs[iOurs].iTable);
    return SQLITE_OK;
  }

  *ppAnc = doltliteFindTableByName(c->aAnc, c->nAnc, zName);
  *ppTheirs = doltliteFindTableByName(c->aTheirs, c->nTheirs, zName);
  if( !c->bBranchMerge && !*ppAnc && !*ppTheirs ){
    int rc = doltliteCatalogRenameMate(c->db, c->aAnc, c->nAnc,
        c->aAnc, c->nAnc, c->aOurs, c->nOurs,
        &c->aOurs[iOurs], 0, ppAnc);
    if( rc!=SQLITE_OK ) return rc;
    if( *ppAnc && !*ppTheirs ){
      *ppTheirs = doltliteFindTableByName(
          c->aTheirs, c->nTheirs, (*ppAnc)->zName);
      if( !*ppTheirs ){
        rc = doltliteCatalogRenameMate(c->db, c->aAnc, c->nAnc,
            c->aAnc, c->nAnc, c->aTheirs, c->nTheirs,
            *ppAnc, 1, ppTheirs);
        if( rc!=SQLITE_OK ) return rc;
        if( *ppTheirs ){
          *ppAnc = 0;
          *ppTheirs = 0;
        }
      }
    }
  }
  if( c->bBranchMerge && !*ppAnc ){
    struct TableEntry *pByNo = doltliteFindTableByNumber(
        c->aAnc, c->nAnc, c->aOurs[iOurs].iTable);
    if( pByNo && pByNo->zName && strcmp(pByNo->zName, zName)!=0
     && !doltliteFindTableByName(c->aOurs, c->nOurs, pByNo->zName) ){
      struct TableEntry *pTheirsByNo;
      /* Drop plus a dual add: the new name is on both sides and was not
      ** in the ancestor. Reusing the dropped table's number is not a rename. */
      if( doltliteFindTableByName(c->aTheirs, c->nTheirs, zName)
       && !doltliteFindTableByName(c->aAnc, c->nAnc, zName) ){
        return SQLITE_OK;
      }
      pTheirsByNo = doltliteFindTableByNumber(
          c->aTheirs, c->nTheirs, c->aOurs[iOurs].iTable);
      if( pTheirsByNo && !pTheirsByNo->zName ){
        pTheirsByNo = 0;
        pByNo = 0;
      }else if( pTheirsByNo
             && strcmp(pTheirsByNo->zName, pByNo->zName)!=0
             && strcmp(pTheirsByNo->zName, zName)!=0 ){
        pTheirsByNo = 0;
        pByNo = 0;
      }
      if( pByNo ){
        *ppAnc = pByNo;
        if( !*ppTheirs && pTheirsByNo ) *ppTheirs = pTheirsByNo;
      }
    }
  }
  return SQLITE_OK;
}

static int mergePass1AddedSchemaMatches(
  MergePass1Ctx *c,
  const char *zObjectName,
  int iOurs,
  struct TableEntry *theirsEntry
){
  SchemaEntry *ourSE;
  SchemaEntry *theirSE;
  if( prollyHashCompare(&c->aOurs[iOurs].schemaHash,
                        &theirsEntry->schemaHash)==0 ){
    return 1;
  }
  if( !zObjectName ) return 0;
  ourSE = findSchemaEntry(c->aOursSchema, c->nOursSchema, zObjectName);
  theirSE = findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zObjectName);
  if( !ourSE || !theirSE || !ourSE->zSql || !theirSE->zSql ) return 0;
  return strcmp(ourSE->zSql, theirSE->zSql)==0
      || schemaAddedTablesEquivalent(ourSE, theirSE);
}

/* An index kept from ours was built over ours' rows and ours' column
** semantics. Their row changes reach it only through index patches computed
** against the ancestor's definition, and their change to a column's
** affinity, collation or generated expression reaches it not at all, so an
** index that has no patches must be rebuilt. */
static int mergePass1ReindexIfTheirRowsMoved(
  MergePass1Ctx *c,
  const char *zIndex,
  const char *zTable
){
  struct TableEntry *pAncTable;
  struct TableEntry *pTheirTable;
  if( !zIndex || !zIndex[0] || !zTable || !zTable[0] ) return SQLITE_OK;
  pAncTable = doltliteFindTableByName(c->aAnc, c->nAnc, zTable);
  pTheirTable = doltliteFindTableByName(c->aTheirs, c->nTheirs, zTable);
  if( !pTheirTable || (pAncTable
   && prollyHashCompare(&pTheirTable->root, &pAncTable->root)==0
   && !schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                c->aTheirsSchema, c->nTheirsSchema, zTable)) ){
    return SQLITE_OK;
  }
  return mergeAppendReindexName(c->pazReindex, c->pnReindex, zIndex);
}

static int mergeSequenceThreeWay(
  sqlite3 *db,
  const ProllyHash *pAnc,
  const ProllyHash *pOurs,
  const ProllyHash *pTheirs,
  u8 flags,
  ProllyHash *pRoot
);

static int mergePass1OursAdded(
  MergePass1Ctx *c,
  int iOurs,
  const char *zName,
  const char *zSchemaMergeName,
  const char *zSchemaConflictTable,
  struct TableEntry *theirsEntry
){
  int rc;

  if( theirsEntry ){
    if( !zName && c->bDisjointSchemaChanges ){
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
      return SQLITE_OK;
    }
    if( zName
     && (strcmp(zName, "sqlite_stat1")==0
      || strcmp(zName, "sqlite_stat4")==0) ){
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
      return SQLITE_OK;
    }
    /* Each side made its first AUTOINCREMENT table. The counters are for
    ** different tables, so merge them by name from an empty ancestor. */
    if( zName && strcmp(zName, "sqlite_sequence")==0 ){
      struct TableEntry seq = c->aOurs[iOurs];
      ProllyHash noAnc;
      memset(&noAnc, 0, sizeof(noAnc));
      rc = mergeSequenceThreeWay(c->db, &noAnc, &c->aOurs[iOurs].root,
                                 &theirsEntry->root, seq.flags, &seq.root);
      if( rc!=SQLITE_OK ) return rc;
      c->aMerged[(*c->pnMerged)++] = seq;
      return SQLITE_OK;
    }
    if( mergePass1AddedSchemaMatches(
          c, zName ? zName : zSchemaMergeName, iOurs, theirsEntry) ){
      if( prollyHashCompare(&c->aOurs[iOurs].root, &theirsEntry->root)==0 ){
        c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
        return SQLITE_OK;
      }
      if( !zName ){
        if( zSchemaMergeName && zSchemaMergeName[0] ){
          rc = mergeAppendReindexName(
              c->pazReindex, c->pnReindex, zSchemaMergeName);
          if( rc!=SQLITE_OK ) return rc;
        }
        c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
        return SQLITE_OK;
      }
      if( ((c->aOurs[iOurs].flags ^ theirsEntry->flags)
           & PROLLY_NODE_INTKEY)!=0 ){
        if( c->pzErrMsg ){
          sqlite3_free(*c->pzErrMsg);
          *c->pzErrMsg = sqlite3_mprintf(
              "cannot merge because table '%s' has different primary keys",
              zName);
        }
        return SQLITE_ERROR;
      }
      {
        struct TableEntry ancEmpty;
        memset(&ancEmpty, 0, sizeof(ancEmpty));
        ancEmpty.flags = c->aOurs[iOurs].flags;
        return mergePass1MergeTableData(
            c, zName, zName, &c->aOurs[iOurs], &ancEmpty,
            &theirsEntry->root, 0, 0, SCHEMA_MERGE_DEFAULT, theirsEntry);
      }
    }
    rc = mergePass1NoteSchemaConflict(c, zSchemaConflictTable, zSchemaMergeName);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( !theirsEntry && !zName ){
    rc = mergePass1ReindexIfTheirRowsMoved(
        c, zSchemaMergeName, zSchemaConflictTable);
    if( rc!=SQLITE_OK ) return rc;
  }
  c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
  return SQLITE_OK;
}

static int mergePass1OursModifyTheirsDelete(
  MergePass1Ctx *c,
  int iOurs,
  const char *zName,
  const char *zSchemaMergeName,
  const char *zSchemaConflictTable,
  struct TableEntry *ancEntry
){
  int oursChanged = prollyHashCompare(&c->aOurs[iOurs].root, &ancEntry->root)!=0
                 || prollyHashCompare(&c->aOurs[iOurs].schemaHash,
                                      &ancEntry->schemaHash)!=0;
  int rc;

  if( zName && mergeTableRenameOtherDrop(
        c->aAnc, c->nAnc, c->aTheirs, c->nTheirs, c->aOurs, c->nOurs,
        c->aAncSchema, c->nAncSchema, c->aOursSchema, c->nOursSchema,
        &c->aOurs[iOurs], 0) ){
    c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
    return SQLITE_OK;
  }

  if( !oursChanged ) return SQLITE_OK;

  /* Index root moves with table data. Only a definition change conflicts; otherwise DROP wins. */
  if( !zName && zSchemaMergeName && zSchemaMergeName[0]
   && !schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                c->aOursSchema, c->nOursSchema,
                                zSchemaMergeName) ){
    return SQLITE_OK;
  }
  /* Our rename of a column the index covers rewrote its text. That is not
  ** a change of definition either. */
  if( !zName && zSchemaMergeName && zSchemaMergeName[0]
   && mergeIndexRenamedOnly(c->aAncSchema, c->nAncSchema,
                            c->aOursSchema, c->nOursSchema,
                            zSchemaMergeName) ){
    return SQLITE_OK;
  }
  if( !zName && zSchemaMergeName && zSchemaMergeName[0] ){
    if( c->ppSchemaActions && c->pnSchemaActions ){
      rc = recordSchemaAddColumns(c->ppSchemaActions, c->pnSchemaActions,
                                  zSchemaMergeName, 0, 0);
      if( rc!=SQLITE_OK ) return rc;
    }
    rc = mergePass1ReindexIfTheirRowsMoved(
        c, zSchemaMergeName, zSchemaConflictTable);
    if( rc!=SQLITE_OK ) return rc;
    c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
    return SQLITE_OK;
  }
  rc = mergePass1NoteSchemaConflict(c, zSchemaConflictTable, zSchemaMergeName);
  if( rc!=SQLITE_OK ) return rc;
  c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
  return SQLITE_OK;
}

/* PK signature: key columns in order, types, collations, sort dirs.
** No declared PK yields empty, matching SQLite rowid-keyed tables. */
static int mergePass1AppendSigRow(
  char **pzSig,
  const char *zName,
  const char *zType,
  const char *zColl,
  int bDesc
){
  char *zNew = sqlite3_mprintf("%s%s%s %s %s %s", *pzSig ? *pzSig : "",
                               *pzSig ? "," : "",
                               zName ? zName : "",
                               zType ? zType : "",
                               zColl ? zColl : "BINARY",
                               bDesc ? "DESC" : "ASC");
  sqlite3_free(*pzSig);
  *pzSig = zNew;
  return zNew ? SQLITE_OK : SQLITE_NOMEM;
}

int doltliteTablePkSignature(
  const char *zSql,
  const char *zTableName,
  char **pzSig
){
  sqlite3 *tmp = 0;
  sqlite3_stmt *pStmt = 0;
  char *zQuery = 0;
  char *zSig = 0;
  int rc;

  *pzSig = 0;
  rc = sqlite3_open(":memory:", &tmp);
  if( rc!=SQLITE_OK ) goto done;
  /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
  tmp->mDbFlags |= DBFLAG_DoltliteDump;
  rc = sqlite3_exec(tmp, zSql, 0, 0, 0);
  if( rc!=SQLITE_OK ) goto done;

  zQuery = sqlite3_mprintf(
      "SELECT x.name, i.type, x.coll, x.desc "
      "FROM pragma_index_list(%Q) AS l "
      "JOIN pragma_index_xinfo(l.name) AS x "
      "LEFT JOIN pragma_table_info(%Q) AS i ON i.name = x.name "
      "WHERE l.origin='pk' AND x.key=1 ORDER BY x.seqno",
      zTableName, zTableName);
  if( !zQuery ){ rc = SQLITE_NOMEM; goto done; }
  rc = sqlite3_prepare_v2(tmp, zQuery, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) goto done;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    rc = mergePass1AppendSigRow(&zSig,
             (const char*)sqlite3_column_text(pStmt, 0),
             (const char*)sqlite3_column_text(pStmt, 1),
             (const char*)sqlite3_column_text(pStmt, 2),
             sqlite3_column_int(pStmt, 3));
    if( rc!=SQLITE_OK ) goto done;
  }
  if( rc!=SQLITE_DONE ) goto done;
  sqlite3_finalize(pStmt);
  pStmt = 0;
  sqlite3_free(zQuery);
  zQuery = 0;

  if( !zSig ){
    zQuery = sqlite3_mprintf(
        "SELECT name, type FROM pragma_table_info(%Q) WHERE pk>0 ORDER BY pk",
        zTableName);
    if( !zQuery ){ rc = SQLITE_NOMEM; goto done; }
    rc = sqlite3_prepare_v2(tmp, zQuery, -1, &pStmt, 0);
    if( rc!=SQLITE_OK ) goto done;
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      rc = mergePass1AppendSigRow(&zSig,
               (const char*)sqlite3_column_text(pStmt, 0),
               (const char*)sqlite3_column_text(pStmt, 1),
               0, 0);
      if( rc!=SQLITE_OK ) goto done;
    }
  }
  rc = rc==SQLITE_DONE ? SQLITE_OK : rc;

done:
  if( pStmt ) sqlite3_finalize(pStmt);
  sqlite3_free(zQuery);
  if( tmp ) sqlite3_close(tmp);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zSig);
    return rc;
  }
  *pzSig = zSig ? zSig : sqlite3_mprintf("");
  return *pzSig ? SQLITE_OK : SQLITE_NOMEM;
}

/* Different PKs are different keyspaces; refuse, as Dolt does. */
static int mergePass1CheckPrimaryKeysMatch(
  MergePass1Ctx *c,
  const char *zName,
  struct TableEntry *pOurs,
  struct TableEntry *pAnc,
  struct TableEntry *pTheirs
){
  SchemaEntry *ancSE = findSchemaEntry(c->aAncSchema, c->nAncSchema, zName);
  SchemaEntry *ourSE = findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
  SchemaEntry *theirSE = findSchemaEntry(
      c->aTheirsSchema, c->nTheirsSchema, zName);
  char *zAncSig = 0, *zOursSig = 0, *zTheirsSig = 0;
  int vsTheirs = 0, vsAncestor = 0;
  int rc = SQLITE_OK;

  if( !ancSE || !ancSE->zSql || !ourSE || !ourSE->zSql
   || !theirSE || !theirSE->zSql ){
    return SQLITE_OK;
  }

  rc = doltliteTablePkSignature(ancSE->zSql, zName, &zAncSig);
  if( rc==SQLITE_OK ) rc = doltliteTablePkSignature(ourSE->zSql, zName, &zOursSig);
  if( rc==SQLITE_OK ){
    rc = doltliteTablePkSignature(theirSE->zSql, zName, &zTheirsSig);
  }
  if( rc==SQLITE_OK ){
    vsTheirs = sqlite3_stricmp(zOursSig, zTheirsSig)!=0
            || ((pOurs->flags ^ pTheirs->flags) & PROLLY_NODE_INTKEY)!=0;
    vsAncestor = sqlite3_stricmp(zOursSig, zAncSig)!=0
              || ((pOurs->flags ^ pAnc->flags) & PROLLY_NODE_INTKEY)!=0;
  }
  sqlite3_free(zAncSig);
  sqlite3_free(zOursSig);
  sqlite3_free(zTheirsSig);
  if( rc!=SQLITE_OK ) return rc;
  if( !vsTheirs && !vsAncestor ) return SQLITE_OK;
  if( c->pzErrMsg ){
    sqlite3_free(*c->pzErrMsg);
    *c->pzErrMsg = sqlite3_mprintf(
        "cannot merge because table '%s' has different primary keys%s",
        zName, vsTheirs ? "" : " in its common ancestor");
  }
  return SQLITE_ERROR;
}

static int mergePass1SchemaAddsColumns(
  const char *zAncSql,
  const char *zSideSql,
  int *pbAdds
);

/* Cell merge is by merged column position. Relayout the unmerged side
** first or dropped columns shift later values and the ancestor looks
** changed. zOtherSql is that side's layout, not always the schema array
** (adopting theirs overwrites our SQL). */
static int mergePass1RelayoutToMergedSchema(
  MergePass1Ctx *c,
  const char *zName,
  const char *zAncSql,
  const char *zMergedSql,
  const char *zOtherSql,
  u8 flags, u8 otherFlags, u8 ancFlags,
  const ProllyHash *pMergedRoot,
  const ProllyHash *pOtherRoot,
  const ProllyHash *pAncRoot,
  ProllyHash *pOtherOut,
  ProllyHash *pAncOut,
  int *pbRelaid
){
  int bFillSharedDefaults = 0;
  int rc;

  *pbRelaid = 0;
  if( !zAncSql || !zMergedSql || !zOtherSql ) return SQLITE_OK;

  rc = mergePass1SchemaAddsColumns(
      zAncSql, zMergedSql, &bFillSharedDefaults);
  if( rc!=SQLITE_OK ) return rc;

  rc = normalizeSideToMergedLayout(c->db, zName, pMergedRoot, pOtherRoot,
                                   flags, otherFlags, zAncSql, zMergedSql, zOtherSql,
                                   bFillSharedDefaults, 0, pAncRoot, ancFlags,
                                   pOtherOut, c->pzErrMsg);
  if( rc!=SQLITE_OK ) return rc;
  rc = normalizeSideToMergedLayout(c->db, zName, pMergedRoot, pAncRoot,
                                   flags, ancFlags, zAncSql, zMergedSql, zAncSql,
                                   bFillSharedDefaults, zOtherSql, pAncRoot, ancFlags,
                                   pAncOut, c->pzErrMsg);
  if( rc!=SQLITE_OK ) return rc;
  *pbRelaid = 1;
  return SQLITE_OK;
}

static int mergePass1SchemaAddsColumns(
  const char *zAncSql,
  const char *zSideSql,
  int *pbAdds
){
  ParsedColumn *aAnc = 0, *aSide = 0;
  int nAnc = 0, nSide = 0, i;
  int rc;

  *pbAdds = 0;
  rc = parseColumns(zAncSql, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(zSideSql, &aSide, &nSide);
  for(i=0; rc==SQLITE_OK && i<nSide; i++){
    if( parsedColumnIndexByName(aAnc, nAnc, aSide[i].zName)<0 ){
      *pbAdds = 1;
      break;
    }
  }
  freeColumns(aAnc, nAnc);
  freeColumns(aSide, nSide);
  return rc;
}

/* One side changed columns: that layout wins; move the other and ancestor. */
static int mergePass1RelayoutOneSidedSchema(
  MergePass1Ctx *c,
  const char *zName,
  int bMergedIsOurs,
  struct TableEntry *pOurs,
  struct TableEntry *pAnc,
  struct TableEntry *pTheirs,
  ProllyHash *pOtherOut,
  ProllyHash *pAncOut,
  int *pbRelaid
){
  SchemaEntry *ourSE = findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
  SchemaEntry *theirSE = findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zName);
  SchemaEntry *ancSE = findSchemaEntry(c->aAncSchema, c->nAncSchema, zName);

  *pbRelaid = 0;
  if( !ancSE || !ourSE || !theirSE ) return SQLITE_OK;

  return mergePass1RelayoutToMergedSchema(c, zName, ancSE->zSql,
      bMergedIsOurs ? ourSE->zSql : theirSE->zSql,
      bMergedIsOurs ? theirSE->zSql : ourSE->zSql,
      pOurs->flags, bMergedIsOurs ? pTheirs->flags : pOurs->flags, pAnc->flags,
      bMergedIsOurs ? &pOurs->root : &pTheirs->root,
      bMergedIsOurs ? &pTheirs->root : &pOurs->root,
      &pAnc->root,
      pOtherOut, pAncOut, pbRelaid);
}

typedef struct MergeSeqRow MergeSeqRow;
struct MergeSeqRow {
  char *zName;
  i64 seq;
  u8 *pRec;
  int nRec;
};

static void mergeSeqRowsFree(MergeSeqRow *a, int n){
  int i;
  for(i=0; i<n; i++){
    sqlite3_free(a[i].zName);
    sqlite3_free(a[i].pRec);
  }
  sqlite3_free(a);
}

static int mergeSeqLoad(
  sqlite3 *db,
  const ProllyHash *pRoot,
  u8 flags,
  MergeSeqRow **paRow,
  int *pnRow
){
  ProllyCursor cur;
  MergeSeqRow *a = 0;
  int n = 0, nAlloc = 0;
  int res = 0;
  int rc;

  *paRow = 0;
  *pnRow = 0;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
                   pRoot, flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    DoltliteRecordInfo info = {0};
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = doltliteParseRecordStrict(pVal, nVal, &info);
    if( rc==SQLITE_OK && info.nField<2 ) rc = SQLITE_CORRUPT;
    if( rc==SQLITE_OK && n>=nAlloc ){
      MergeSeqRow *aNew;
      nAlloc = nAlloc ? nAlloc*2 : 16;
      aNew = sqlite3_realloc64(a, (sqlite3_uint64)nAlloc*sizeof(*a));
      if( !aNew ) rc = SQLITE_NOMEM;
      else a = aNew;
    }
    if( rc==SQLITE_OK ){
      memset(&a[n], 0, sizeof(a[n]));
      rc = dlRecordTextField(pVal, nVal, &info, 0, &a[n].zName);
      if( rc==SQLITE_OK && !a[n].zName ) rc = SQLITE_CORRUPT;
      if( rc==SQLITE_OK ){
        a[n].seq = dlRecordIntField(pVal, nVal, &info, 1);
        a[n].pRec = sqlite3_malloc(nVal>0 ? nVal : 1);
        if( !a[n].pRec ) rc = SQLITE_NOMEM;
        else memcpy(a[n].pRec, pVal, nVal);
        a[n].nRec = nVal;
      }
      n++;
      if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
    }
    doltliteRecordInfoClear(&info);
  }
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ){
    mergeSeqRowsFree(a, n);
    return rc;
  }
  *paRow = a;
  *pnRow = n;
  return SQLITE_OK;
}

static const MergeSeqRow *mergeSeqFind(
  const MergeSeqRow *a, int n, const char *zName
){
  int i;
  for(i=0; i<n; i++){
    if( strcmp(a[i].zName, zName)==0 ) return &a[i];
  }
  return 0;
}

static int mergeSeqCmp(const void *pA, const void *pB){
  return strcmp((*(const MergeSeqRow**)pA)->zName,
                (*(const MergeSeqRow**)pB)->zName);
}

/* sqlite_sequence has no key but the rowid, so the two sides' rows for one
** table do not line up for a row merge. Merge it by table name instead: a
** counter both sides kept takes the higher value, as Dolt does for
** AUTO_INCREMENT; a row one side added is kept; a row one side dropped stays
** dropped unless the other side advanced it. */
static int mergeSequenceThreeWay(
  sqlite3 *db,
  const ProllyHash *pAnc,
  const ProllyHash *pOurs,
  const ProllyHash *pTheirs,
  u8 flags,
  ProllyHash *pRoot
){
  MergeSeqRow *aAnc = 0, *aOurs = 0, *aTheirs = 0;
  const MergeSeqRow **aKeep = 0;
  int nAnc = 0, nOurs = 0, nTheirs = 0, nKeep = 0;
  ProllyMutMap rows;
  int i;
  int rc;

  memset(pRoot, 0, sizeof(*pRoot));
  rc = mergeSeqLoad(db, pAnc, flags, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = mergeSeqLoad(db, pOurs, flags, &aOurs, &nOurs);
  if( rc==SQLITE_OK ) rc = mergeSeqLoad(db, pTheirs, flags, &aTheirs, &nTheirs);
  if( rc==SQLITE_OK && nOurs+nTheirs>0 ){
    aKeep = sqlite3_malloc64((sqlite3_uint64)(nOurs+nTheirs)*sizeof(*aKeep));
    if( !aKeep ) rc = SQLITE_NOMEM;
  }
  for(i=0; rc==SQLITE_OK && i<nOurs; i++){
    const MergeSeqRow *pT = mergeSeqFind(aTheirs, nTheirs, aOurs[i].zName);
    const MergeSeqRow *pA = mergeSeqFind(aAnc, nAnc, aOurs[i].zName);
    if( pT ){
      aKeep[nKeep++] = pT->seq>aOurs[i].seq ? pT : &aOurs[i];
    }else if( !pA || pA->seq!=aOurs[i].seq ){
      aKeep[nKeep++] = &aOurs[i];
    }
  }
  for(i=0; rc==SQLITE_OK && i<nTheirs; i++){
    const MergeSeqRow *pA;
    if( mergeSeqFind(aOurs, nOurs, aTheirs[i].zName) ) continue;
    pA = mergeSeqFind(aAnc, nAnc, aTheirs[i].zName);
    if( !pA || pA->seq!=aTheirs[i].seq ) aKeep[nKeep++] = &aTheirs[i];
  }
  if( rc==SQLITE_OK && nKeep>0 ){
    qsort(aKeep, nKeep, sizeof(*aKeep), mergeSeqCmp);
    rc = prollyMutMapInit(&rows, 1);
    for(i=0; rc==SQLITE_OK && i<nKeep; i++){
      rc = prollyMutMapInsert(&rows, 0, 0, (i64)i+1,
                              aKeep[i]->pRec, aKeep[i]->nRec);
    }
    if( rc==SQLITE_OK ){
      ProllyMutator mut;
      memset(&mut, 0, sizeof(mut));
      mut.pStore = doltliteGetChunkStore(db);
      mut.pCache = doltliteGetCache(db);
      mut.pEdits = &rows;
      mut.flags = flags;
      rc = prollyMutateFlush(&mut);
      if( rc==SQLITE_OK ) *pRoot = mut.newRoot;
    }
    prollyMutMapFree(&rows);
  }
  sqlite3_free(aKeep);
  mergeSeqRowsFree(aAnc, nAnc);
  mergeSeqRowsFree(aOurs, nOurs);
  mergeSeqRowsFree(aTheirs, nTheirs);
  return rc;
}

static int mergePass1BothSides(
  MergePass1Ctx *c,
  int iOurs,
  const char *zName,
  const char *zLogicalName,
  const char *zSchemaMergeName,
  const char *zSchemaConflictTable,
  struct TableEntry *ancEntry,
  struct TableEntry *theirsEntry
){
  int oursChanged = prollyHashCompare(&c->aOurs[iOurs].root, &ancEntry->root)!=0
                 || prollyHashCompare(&c->aOurs[iOurs].schemaHash,
                                      &ancEntry->schemaHash)!=0;
  int theirsChanged = prollyHashCompare(&theirsEntry->root, &ancEntry->root)!=0;
  int ourSchemaChanged = prollyHashCompare(
      &c->aOurs[iOurs].schemaHash, &ancEntry->schemaHash)!=0;
  int theirSchemaChanged = prollyHashCompare(
      &theirsEntry->schemaHash, &ancEntry->schemaHash)!=0;
  int bNamedSchemaObject = (!zName && zSchemaMergeName && zSchemaMergeName[0]);
  int skipRowMerge = 0;
  int schemaChoice = SCHEMA_MERGE_DEFAULT;
  int bDualAddColMerge = 0;
  int bSchemaConflict = 0;
  ProllyHash theirsNormRoot;
  ProllyHash otherNormRoot;
  ProllyHash ancNormRoot;
  char *zOursPrevSql = 0;
  struct TableEntry oursAdj;
  struct TableEntry ancAdj;
  struct TableEntry *pMergeOurs = &c->aOurs[iOurs];
  struct TableEntry *pMergeAnc = ancEntry;
  const ProllyHash *pMergeTheirsRoot = &theirsEntry->root;
  int rc = SQLITE_OK;

  if( zSchemaMergeName && zSchemaMergeName[0]
   && !(ancEntry && ancEntry->zName && zName
        && strcmp(ancEntry->zName, zName)!=0) ){
    ourSchemaChanged = ourSchemaChanged || schemaEntryChangedByName(
        c->aAncSchema, c->nAncSchema, c->aOursSchema, c->nOursSchema,
        zSchemaMergeName);
    theirSchemaChanged = theirSchemaChanged || schemaEntryChangedByName(
        c->aAncSchema, c->nAncSchema, c->aTheirsSchema, c->nTheirsSchema,
        zSchemaMergeName);
  }

  /* A cherry-pick or revert pairs a table ours renamed with its old name.
  ** Its rows merge across the rename, but every schema step below looks
  ** the three sides up under one name and would drop the row changes. */
  if( !c->bBranchMerge && zName && ancEntry->zName
   && strcmp(ancEntry->zName, zName)!=0
   && (theirSchemaChanged || doltliteIndexSchemaRowsDifferForTable(
         c->aAncSchema, c->nAncSchema, c->aTheirsSchema, c->nTheirsSchema,
         ancEntry->zName)) ){
    if( c->pzErrMsg && !*c->pzErrMsg ){
      *c->pzErrMsg = sqlite3_mprintf(
          "schema conflict on table '%s': it was renamed to '%s' and the"
          " change being applied alters its schema", ancEntry->zName, zName);
    }
    return SQLITE_ERROR;
  }

  /* Untouched theirs keeps ours verbatim; PKs need not agree. */
  if( zName && (ourSchemaChanged || theirSchemaChanged)
   && (theirsChanged || theirSchemaChanged) ){
    rc = mergePass1CheckPrimaryKeysMatch(
        c, zName, &c->aOurs[iOurs], ancEntry, theirsEntry);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( ourSchemaChanged && theirSchemaChanged
   && (bNamedSchemaObject
       || prollyHashCompare(&c->aOurs[iOurs].schemaHash,
                            &theirsEntry->schemaHash)!=0) ){
    rc = tryResolveSchemaDivergence(
      c->db, zSchemaMergeName, ancEntry, &c->aOurs[iOurs], theirsEntry,
      c->pCatAnc, c->pCatOurs, c->pCatTheirs, c->ppSchemaActions,
      c->pnSchemaActions, &skipRowMerge, &schemaChoice, c->pzErrMsg);
    if( rc==SQLITE_ERROR ){
      sqlite3_free(c->pzErrMsg ? *c->pzErrMsg : 0);
      if( c->pzErrMsg ) *c->pzErrMsg = 0;
      rc = mergePass1NoteSchemaConflict(c, zSchemaConflictTable, zSchemaMergeName);
      if( rc!=SQLITE_OK ) return rc;
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
      skipRowMerge = 1;
      bSchemaConflict = 1;
    }else if( rc!=SQLITE_OK ){
      return rc;
    }
    if( !bSchemaConflict ){
      rc = schemaAdoptMergedTableSql(
          c->aAncSchema, c->nAncSchema,
          c->aOursSchema, c->nOursSchema,
          c->aTheirsSchema, c->nTheirsSchema,
          zSchemaMergeName,
          zName ? zName : (ancEntry ? ancEntry->zName : 0),
          c->aOurs[iOurs].iTable, schemaChoice, &zOursPrevSql,
          c->ppSchemaActions ? *c->ppSchemaActions : 0,
          c->pnSchemaActions ? *c->pnSchemaActions : 0);
      if( rc!=SQLITE_OK ) goto fail;
    }
    if( !bSchemaConflict && skipRowMerge && zName ){
      SchemaEntry *ourSE = findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
      SchemaEntry *theirSE = findSchemaEntry(
          c->aTheirsSchema, c->nTheirsSchema, zName);
      SchemaEntry *ancSE = findSchemaEntry(c->aAncSchema, c->nAncSchema, zName);
      if( ancSE && ancSE->zSql && ourSE && ourSE->zSql
       && theirSE && theirSE->zSql ){
        int bRelaid = 0;
        rc = mergePass1RelayoutToMergedSchema(c, zName,
            ancSE->zSql, ourSE->zSql, theirSE->zSql,
            c->aOurs[iOurs].flags, theirsEntry->flags, ancEntry->flags,
            &c->aOurs[iOurs].root, &theirsEntry->root, &ancEntry->root,
            &theirsNormRoot, &ancNormRoot, &bRelaid);
        if( rc!=SQLITE_OK ) goto fail;
        ancAdj = *ancEntry;
        memcpy(&ancAdj.root, &ancNormRoot, sizeof(ProllyHash));
        pMergeAnc = &ancAdj;
        pMergeTheirsRoot = &theirsNormRoot;
        bDualAddColMerge = 1;
        skipRowMerge = 0;
      }else{
        c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
      }
    }else if( !bSchemaConflict && skipRowMerge ){
      if( bNamedSchemaObject ){
        rc = mergePass1ReindexIfTheirRowsMoved(
            c, zSchemaMergeName, zSchemaConflictTable);
        if( rc!=SQLITE_OK ) goto fail;
      }
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
    }
  }

  if( !skipRowMerge && zName
   && strcmp(zName, "sqlite_sequence")==0
   && oursChanged && theirsChanged ){
    struct TableEntry seq = c->aOurs[iOurs];
    rc = mergeSequenceThreeWay(c->db, &ancEntry->root, &c->aOurs[iOurs].root,
                               &theirsEntry->root, seq.flags, &seq.root);
    if( rc!=SQLITE_OK ) goto fail;
    c->aMerged[(*c->pnMerged)++] = seq;
    skipRowMerge = 1;
  }
  /* sqlite_stat* are derived; skip row merge. */
  if( !skipRowMerge && zName
   && oursChanged && theirsChanged
   && (strcmp(zName, "sqlite_stat1")==0
    || strcmp(zName, "sqlite_stat4")==0) ){
    c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
    skipRowMerge = 1;
  }

  if( skipRowMerge ){
    sqlite3_free(zOursPrevSql);
    return SQLITE_OK;
  }

  if( bNamedSchemaObject && !bSchemaConflict ){
    rc = mergeNoteRedefinedIndex(c, zSchemaMergeName);
    if( rc!=SQLITE_OK ) goto fail;
  }
  /* Adopted their schema for a rename: our rows are off-layout. Judge
  ** the move on the schema, not on whether either side wrote rows. */
  if( zName && zOursPrevSql ){
    SchemaEntry *ancSE = findSchemaEntry(c->aAncSchema, c->nAncSchema, zName);
    SchemaEntry *mergedSE = findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
    int bRelaid = 0;
    if( ancSE && mergedSE ){
      rc = mergePass1RelayoutToMergedSchema(c, zName, ancSE->zSql,
          mergedSE->zSql, zOursPrevSql,
          c->aOurs[iOurs].flags, c->aOurs[iOurs].flags, ancEntry->flags,
          &theirsEntry->root, &c->aOurs[iOurs].root, &ancEntry->root,
          &otherNormRoot, &ancNormRoot, &bRelaid);
      if( rc!=SQLITE_OK ) goto fail;
    }
    if( bRelaid ){
      ancAdj = *ancEntry;
      memcpy(&ancAdj.root, &ancNormRoot, sizeof(ProllyHash));
      pMergeAnc = &ancAdj;
      oursAdj = c->aOurs[iOurs];
      memcpy(&oursAdj.root, &otherNormRoot, sizeof(ProllyHash));
      pMergeOurs = &oursAdj;
    }
  }
  sqlite3_free(zOursPrevSql);
  zOursPrevSql = 0;

  /* Mirror: we kept our schema, so theirs is the off-layout side. */
  if( zName && !bSchemaConflict && !bDualAddColMerge
   && (schemaChoice==SCHEMA_MERGE_OURS
       || (schemaChoice==SCHEMA_MERGE_DEFAULT
           && ourSchemaChanged && theirSchemaChanged
           && prollyHashCompare(&c->aOurs[iOurs].schemaHash,
                                &theirsEntry->schemaHash)!=0)) ){
    SchemaEntry *ancSE = findSchemaEntry(c->aAncSchema, c->nAncSchema, zName);
    SchemaEntry *ourSE = findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
    SchemaEntry *theirSE = findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zName);
    int bRelaid = 0;
    if( ancSE && ourSE && theirSE ){
      rc = mergePass1RelayoutToMergedSchema(c, zName, ancSE->zSql,
          ourSE->zSql, theirSE->zSql,
          c->aOurs[iOurs].flags, theirsEntry->flags, ancEntry->flags,
          &c->aOurs[iOurs].root, &theirsEntry->root, &ancEntry->root,
          &otherNormRoot, &ancNormRoot, &bRelaid);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( bRelaid ){
      ancAdj = *ancEntry;
      memcpy(&ancAdj.root, &ancNormRoot, sizeof(ProllyHash));
      pMergeAnc = &ancAdj;
      pMergeTheirsRoot = &otherNormRoot;
    }
  }

  if( zName && ourSchemaChanged && theirSchemaChanged
   && prollyHashCompare(&c->aOurs[iOurs].schemaHash,
                        &theirsEntry->schemaHash)==0 ){
    int bRelaid = 0;
    rc = mergePass1RelayoutOneSidedSchema(
        c, zName, 1, &c->aOurs[iOurs], ancEntry, theirsEntry,
        &otherNormRoot, &ancNormRoot, &bRelaid);
    if( rc!=SQLITE_OK ) return rc;
    if( bRelaid ){
      ancAdj = *ancEntry;
      ancAdj.root = ancNormRoot;
      pMergeAnc = &ancAdj;
      pMergeTheirsRoot = &otherNormRoot;
    }
  }

  if( zName && oursChanged && theirsChanged
   && ourSchemaChanged!=theirSchemaChanged ){
    int bRelaid = 0;
    rc = mergePass1RelayoutOneSidedSchema(
        c, zName, ourSchemaChanged, &c->aOurs[iOurs], ancEntry, theirsEntry,
        &otherNormRoot, &ancNormRoot, &bRelaid);
    if( rc!=SQLITE_OK ) return rc;
    if( bRelaid ){
      ancAdj = *ancEntry;
      memcpy(&ancAdj.root, &ancNormRoot, sizeof(ProllyHash));
      pMergeAnc = &ancAdj;
      if( ourSchemaChanged ){
        pMergeTheirsRoot = &otherNormRoot;
      }else{
        oursAdj = c->aOurs[iOurs];
        memcpy(&oursAdj.root, &otherNormRoot, sizeof(ProllyHash));
        pMergeOurs = &oursAdj;
      }
    }
  }

  /* A theirs-only schema change moves no rows, so theirsChanged hides it. */
  if( zName && theirSchemaChanged && !ourSchemaChanged && !theirsChanged
   && !bDualAddColMerge && pMergeOurs==&c->aOurs[iOurs] ){
    int bRelaid = 0;
    oursAdj = c->aOurs[iOurs];
    rc = mergePass1RelayoutOneSidedSchema(c, zName, 0, &c->aOurs[iOurs],
        ancEntry, theirsEntry, &oursAdj.root, &ancNormRoot, &bRelaid);
    if( rc!=SQLITE_OK ) return rc;
    if( bRelaid ) pMergeOurs = &oursAdj;
  }

  /* Both index roots moved though at most one side changed the table's
  ** rows: the other side rebuilt the index under different column
  ** semantics, and the two trees do not share an encoding to merge in. */
  if( bNamedSchemaObject && oursChanged && theirsChanged
   && zSchemaConflictTable && zSchemaConflictTable[0] ){
    struct TableEntry *pAncTable = doltliteFindTableByName(
        c->aAnc, c->nAnc, zSchemaConflictTable);
    struct TableEntry *pOurTable = doltliteFindTableByName(
        c->aOurs, c->nOurs, zSchemaConflictTable);
    struct TableEntry *pTheirTable = doltliteFindTableByName(
        c->aTheirs, c->nTheirs, zSchemaConflictTable);
    if( pAncTable && pOurTable && pTheirTable
     && (prollyHashCompare(&pOurTable->root, &pAncTable->root)==0
      || prollyHashCompare(&pTheirTable->root, &pAncTable->root)==0) ){
      rc = mergeAppendReindexName(
          c->pazReindex, c->pnReindex, zSchemaMergeName);
      if( rc!=SQLITE_OK ) return rc;
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
      return SQLITE_OK;
    }
  }

  /* Identical schemas still merge when a NULL add left the data root unchanged. */
  if( bDualAddColMerge || (oursChanged && theirsChanged)
   || (ourSchemaChanged && theirSchemaChanged &&
       !prollyHashCompare(&c->aOurs[iOurs].schemaHash, &theirsEntry->schemaHash)) ){
    return mergePass1MergeTableData(
        c, zName, zLogicalName, pMergeOurs, pMergeAnc,
        pMergeTheirsRoot, ourSchemaChanged, theirSchemaChanged,
        schemaChoice, theirsEntry);
  }
  /* Their index tree is adopted because ours did not move. Under the
  ** ancestor's table definition our row changes left this index alone;
  ** under their definition the same name may index what our rows changed. */
  if( bNamedSchemaObject && theirsChanged
   && zSchemaConflictTable && zSchemaConflictTable[0] ){
    struct TableEntry *pAncTable = doltliteFindTableByName(
        c->aAnc, c->nAnc, zSchemaConflictTable);
    struct TableEntry *pOurTable = doltliteFindTableByName(
        c->aOurs, c->nOurs, zSchemaConflictTable);
    if( pAncTable && pOurTable
     && prollyHashCompare(&pOurTable->root, &pAncTable->root)!=0
     && schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
            c->aTheirsSchema, c->nTheirsSchema, zSchemaConflictTable) ){
      rc = mergeAppendReindexName(
          c->pazReindex, c->pnReindex, zSchemaMergeName);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  {
    struct TableEntry merged = *pMergeOurs;
    if( theirsChanged ) merged.root = theirsEntry->root;
    if( theirsChanged || schemaChoice==SCHEMA_MERGE_THEIRS
     || (theirSchemaChanged && !ourSchemaChanged) ){
      merged.schemaHash = theirsEntry->schemaHash;
      merged.flags = theirsEntry->flags;
    }
    c->aMerged[(*c->pnMerged)++] = merged;
  }
  return SQLITE_OK;
fail:
  sqlite3_free(zOursPrevSql);
  return rc;
}

static int mergePass1MergeOursEntry(MergePass1Ctx *c, int iOurs){
  const char *zName = 0;
  const char *zLogicalName = 0;
  const char *zSchemaMergeName = 0;
  const char *zSchemaConflictTable = 0;
  struct TableEntry *ancEntry = 0;
  struct TableEntry *theirsEntry = 0;
  int bSkipMaster = 0;
  int rc;

  rc = mergePass1ResolveOursEntry(c, iOurs,
      &zName, &zLogicalName, &zSchemaMergeName, &zSchemaConflictTable,
      &ancEntry, &theirsEntry, &bSkipMaster);
  if( rc!=SQLITE_OK ) return rc;
  if( bSkipMaster ) return SQLITE_OK;

  if( c->bBranchMerge && zName && ancEntry && ancEntry->zName
   && strcmp(zName, ancEntry->zName)!=0
   && theirsEntry && theirsEntry->zName
   && strcmp(theirsEntry->zName, ancEntry->zName)==0
   && (prollyHashCompare(&theirsEntry->root, &ancEntry->root)!=0
    || prollyHashCompare(&theirsEntry->schemaHash, &ancEntry->schemaHash)!=0) ){
    rc = mergePass1NoteSchemaConflict(c, ancEntry->zName, zName);
    if( rc==SQLITE_OK ){
      rc = mergePass1NoteSchemaConflict(c, ancEntry->zName, ancEntry->zName);
    }
    if( rc==SQLITE_OK ) c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
    return rc;
  }

  if( hasSchemaConflictObject(*c->ppConflictTables, *c->pnConflictTables,
                              zSchemaMergeName)
   || (zName && hasSchemaConflictTable(*c->ppConflictTables,
                                       *c->pnConflictTables, zName)) ){
    c->aMerged[(*c->pnMerged)++] = c->aOurs[iOurs];
    return SQLITE_OK;
  }

  /* Index over a column the other side dropped cannot load. Dolt drops
  ** it too. */
  if( !zName && zSchemaMergeName && zSchemaConflictTable
   && mergeIndexOverGoneColumn(c->aAncSchema, c->nAncSchema,
        c->aOursSchema, c->nOursSchema, c->aTheirsSchema, c->nTheirsSchema,
        zSchemaMergeName, zSchemaConflictTable) ){
    return SQLITE_OK;
  }

  if( !ancEntry ){
    return mergePass1OursAdded(c, iOurs, zName, zSchemaMergeName,
                               zSchemaConflictTable, theirsEntry);
  }
  if( !theirsEntry ){
    return mergePass1OursModifyTheirsDelete(c, iOurs, zName,
        zSchemaMergeName, zSchemaConflictTable, ancEntry);
  }
  return mergePass1BothSides(c, iOurs, zName, zLogicalName,
      zSchemaMergeName, zSchemaConflictTable, ancEntry, theirsEntry);
}

static int mergePass1TheirsModifyDelete(MergePass1Ctx *c){
  int i, rc;

  for(i=0; i<c->nTheirs; i++){
    const char *zObject = c->aTheirs[i].zName;
    const char *zTable = zObject;
    struct TableEntry *pAncEntry = 0;
    struct TableEntry *pOurEntry = 0;
    int changed = 0;

    if( c->aTheirs[i].iTable<=1 ) continue;
    if( zObject ){
      pAncEntry = doltliteFindTableByName(c->aAnc, c->nAnc, zObject);
      pOurEntry = doltliteFindTableByName(c->aOurs, c->nOurs, zObject);
      if( !pOurEntry ){
        struct TableEntry *pByNo = doltliteFindTableByNumber(
            c->aOurs, c->nOurs, c->aTheirs[i].iTable);
        if( pByNo && pByNo->zName
         && doltliteFindTableByName(c->aTheirs, c->nTheirs, pByNo->zName)
         && doltliteFindTableByName(c->aOurs, c->nOurs, pByNo->zName)
         && !doltliteFindTableByName(c->aAnc, c->nAnc, pByNo->zName) ){
          pByNo = 0;
        }
        if( pByNo && pByNo->zName && pAncEntry && pAncEntry->zName
         && strcmp(pByNo->zName, pAncEntry->zName)!=0
         && strcmp(zObject, pAncEntry->zName)!=0 ){
          pByNo = 0;
        }
        if( pByNo && pByNo->zName
         && doltliteFindTableByName(c->aAnc, c->nAnc, pByNo->zName) ){
          pByNo = 0;
        }
        pOurEntry = pByNo;
      }
      if( pAncEntry ){
        changed = prollyHashCompare(&c->aTheirs[i].root, &pAncEntry->root)!=0
               || prollyHashCompare(&c->aTheirs[i].schemaHash,
                                    &pAncEntry->schemaHash)!=0;
      }
    }else{
      SchemaEntry *pTheirSe = findSchemaEntryByRootpage(
          c->aTheirsSchema, c->nTheirsSchema, c->aTheirs[i].iTable);
      if( !pTheirSe || !pTheirSe->zName || !pTheirSe->zType
       || strcmp(pTheirSe->zType, "index")!=0 ){
        continue;
      }
      zObject = pTheirSe->zName;
      zTable = pTheirSe->zTblName ? pTheirSe->zTblName : pTheirSe->zName;
      pAncEntry = findCatalogEntryBySchemaObject(
          c->aAnc, c->nAnc, c->aAncSchema, c->nAncSchema,
          pTheirSe->zType, pTheirSe->zName, pTheirSe->zTblName);
      pOurEntry = findCatalogEntryBySchemaObject(
          c->aOurs, c->nOurs, c->aOursSchema, c->nOursSchema,
          pTheirSe->zType, pTheirSe->zName, pTheirSe->zTblName);
      if( pAncEntry ){
        changed = schemaEntryChangedByName(c->aAncSchema, c->nAncSchema,
                                           c->aTheirsSchema, c->nTheirsSchema,
                                           pTheirSe->zName);
      }
      /* Their rename of a covered column rewrote the index's text and
      ** nothing else; our drop of it stands. */
      if( changed
       && mergeIndexRenamedOnly(c->aAncSchema, c->nAncSchema,
                                c->aTheirsSchema, c->nTheirsSchema,
                                pTheirSe->zName) ){
        changed = 0;
      }
    }
    if( !pAncEntry || pOurEntry || !changed ) continue;
    if( !c->aTheirs[i].zName ){
      if( c->ppSchemaActions && c->pnSchemaActions ){
        rc = recordSchemaAddColumns(c->ppSchemaActions, c->pnSchemaActions,
                                    zObject, 0, 0);
        if( rc!=SQLITE_OK ) return rc;
      }
      continue;
    }
    rc = mergePass1NoteSchemaConflict(c, zTable, zObject);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

/* Ancestor names one side renamed and the other dropped. Dolt keeps
** the renamed table from either branch. */
static int mergePass1CollectRenameOverDrop(
  MergePass1Ctx *c,
  MergeRowPolicy *pPolicy
){
  int dir;
  for(dir=0; dir<2; dir++){
    struct TableEntry *aRenamed = dir ? c->aOurs : c->aTheirs;
    int nRenamed = dir ? c->nOurs : c->nTheirs;
    struct TableEntry *aDropped = dir ? c->aTheirs : c->aOurs;
    int nDropped = dir ? c->nTheirs : c->nOurs;
    SchemaEntry *aRenamedSchema = dir ? c->aOursSchema : c->aTheirsSchema;
    int nRenamedSchema = dir ? c->nOursSchema : c->nTheirsSchema;
    int i;
    for(i=0; i<nRenamed; i++){
      const char *zAnc = 0;
      const char **azNew;
      if( aRenamed[i].iTable<=1 ) continue;
      if( !mergeTableRenameOtherDrop(
            c->aAnc, c->nAnc, aDropped, nDropped, aRenamed, nRenamed,
            c->aAncSchema, c->nAncSchema,
            aRenamedSchema, nRenamedSchema, &aRenamed[i], &zAnc) ){
        continue;
      }
      if( !zAnc ) continue;
      azNew = sqlite3_realloc(
          (void*)pPolicy->azRenameOverDrop,
          (pPolicy->nRenameOverDrop + 1) * (int)sizeof(char*));
      if( !azNew ) return SQLITE_NOMEM;
      pPolicy->azRenameOverDrop = azNew;
      pPolicy->azRenameOverDrop[pPolicy->nRenameOverDrop++] = zAnc;
    }
  }
  return SQLITE_OK;
}

static int mergePass1CollectDualRename(
  MergePass1Ctx *c,
  MergeRowPolicy *pPolicy
){
  int i;
  for(i=0; i<c->nAnc; i++){
    struct TableEntry *pOurs;
    struct TableEntry *pTheirs;
    const char **azNew;
    if( c->aAnc[i].iTable<=1 || !c->aAnc[i].zName ) continue;
    pOurs = doltliteFindTableByNumber(c->aOurs, c->nOurs, c->aAnc[i].iTable);
    pTheirs = doltliteFindTableByNumber(c->aTheirs, c->nTheirs, c->aAnc[i].iTable);
    if( !pOurs || !pTheirs || !pOurs->zName || !pTheirs->zName ) continue;
    if( sqlite3_stricmp(pOurs->zName, c->aAnc[i].zName)==0 ) continue;
    if( sqlite3_stricmp(pTheirs->zName, c->aAnc[i].zName)==0 ) continue;
    if( sqlite3_stricmp(pOurs->zName, pTheirs->zName)==0 ) continue;
    azNew = sqlite3_realloc(
        (void*)pPolicy->azDualRename,
        (pPolicy->nDualRename + 1) * (int)sizeof(char*));
    if( !azNew ) return SQLITE_NOMEM;
    pPolicy->azDualRename = azNew;
    pPolicy->azDualRename[pPolicy->nDualRename++] = c->aAnc[i].zName;
  }
  return SQLITE_OK;
}

static void mergePass1FreeRowPolicy(MergeRowPolicy *pPolicy){
  sqlite3_free((void*)pPolicy->azRenameOverDrop);
  sqlite3_free((void*)pPolicy->azDualRename);
  pPolicy->azRenameOverDrop = 0;
  pPolicy->azDualRename = 0;
  pPolicy->nRenameOverDrop = 0;
  pPolicy->nDualRename = 0;
  pPolicy->nDeleteCompareFields = 0;
}

static int mergePass1IsAuxSchemaType(const char *zType){
  return zType && (strcmp(zType, "view")==0 || strcmp(zType, "trigger")==0);
}

static int mergePass1AuxSchemaSame(const SchemaEntry *pA, const SchemaEntry *pB){
  const char *zASql;
  const char *zBSql;
  const char *zATbl;
  const char *zBTbl;
  if( !pA || !pB ) return 0;
  zASql = pA->zSql ? pA->zSql : "";
  zBSql = pB->zSql ? pB->zSql : "";
  zATbl = pA->zTblName ? pA->zTblName : "";
  zBTbl = pB->zTblName ? pB->zTblName : "";
  return strcmp(zASql, zBSql)==0 && sqlite3_stricmp(zATbl, zBTbl)==0;
}

/* Views/triggers are catalog-only; competing defs are schema conflicts. */
static int mergePass1NoteAuxSchemaConflicts(MergePass1Ctx *c){
  int side, i, rc;

  for(side=0; side<2; side++){
    SchemaEntry *a = side==0 ? c->aOursSchema : c->aTheirsSchema;
    int n = side==0 ? c->nOursSchema : c->nTheirsSchema;
    for(i=0; i<n; i++){
      SchemaEntry *pOurs;
      SchemaEntry *pTheirs;
      const char *zName = a[i].zName;
      int oursChanged;
      int theirsChanged;
      if( !mergePass1IsAuxSchemaType(a[i].zType) || !zName ) continue;
      if( side==1
       && findSchemaEntry(c->aOursSchema, c->nOursSchema, zName) ){
        continue;
      }
      pOurs = findSchemaEntry(c->aOursSchema, c->nOursSchema, zName);
      pTheirs = findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zName);
      if( !pOurs && !pTheirs ) continue;
      if( pOurs && pTheirs && mergePass1AuxSchemaSame(pOurs, pTheirs) ){
        continue;
      }
      oursChanged = schemaEntryChangedByName(
          c->aAncSchema, c->nAncSchema, c->aOursSchema, c->nOursSchema, zName);
      theirsChanged = schemaEntryChangedByName(
          c->aAncSchema, c->nAncSchema, c->aTheirsSchema, c->nTheirsSchema,
          zName);
      if( !oursChanged || !theirsChanged ) continue;
      rc = mergePass1NoteSchemaConflict(c, zName, zName);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int mergePass1MergeMaster(MergePass1Ctx *c, int iTable1Idx){
  struct TableEntry *ancEntry;
  struct TableEntry *theirsEntry;
  int bPreferOurMasterHere;
  int rc = SQLITE_OK;

  ancEntry = doltliteFindTableByNumber(c->aAnc, c->nAnc, 1);
  theirsEntry = doltliteFindTableByNumber(c->aTheirs, c->nTheirs, 1);
  if( iTable1Idx < 0 ){
    /* Ours never had a table, so its only master entry is theirs. */
    if( theirsEntry ) c->aMerged[(*c->pnMerged)++] = *theirsEntry;
    return SQLITE_OK;
  }
  bPreferOurMasterHere = hasAnySchemaConflict(
      *c->ppConflictTables, *c->pnConflictTables)
      || (c->bPreferOurMaster
      && replayDropsDisjointSchemaObject(c->aAncSchema, c->nAncSchema,
                                         c->aTheirsSchema, c->nTheirsSchema));

  if( !ancEntry ){
    /* Both sides built sqlite_master with no ancestor copy. Table roots
    ** are already merged; keep ours and let the schema rebuild write the
    ** rows. A root mismatch is not a failure by itself. */
    c->aMerged[(*c->pnMerged)++] = c->aOurs[iTable1Idx];
    if( theirsEntry
     && (prollyHashCompare(&c->aOurs[iTable1Idx].root, &theirsEntry->root)!=0
      || prollyHashCompare(&c->aOurs[iTable1Idx].schemaHash,
                           &theirsEntry->schemaHash)!=0) ){
      return mergePass1NoteAuxSchemaConflicts(c);
    }
    return SQLITE_OK;
  }
  if( !theirsEntry ){
    int oursChanged = prollyHashCompare(
        &c->aOurs[iTable1Idx].root, &ancEntry->root)!=0;
    if( oursChanged ) return SQLITE_ERROR;
    return SQLITE_OK;
  }

  {
    int oursChanged = prollyHashCompare(
        &c->aOurs[iTable1Idx].root, &ancEntry->root)!=0;
    int theirsChanged = prollyHashCompare(
        &theirsEntry->root, &ancEntry->root)!=0;
    int hasSchemaActions = (c->ppSchemaActions && c->pnSchemaActions
                            && *c->pnSchemaActions > 0);
    if( bPreferOurMasterHere ){
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iTable1Idx];
      rc = mergePass1NoteAuxSchemaConflicts(c);
      if( rc!=SQLITE_OK ) return rc;
      return SQLITE_DONE;
    }
    if( oursChanged && theirsChanged
     && (hasSchemaActions || c->bDisjointSchemaChanges) ){
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iTable1Idx];
      rc = mergePass1NoteAuxSchemaConflicts(c);
    }else if( oursChanged && theirsChanged ){
      ProllyHash mergedTableRoot;
      int nConflicts = 0;
      DoltliteConflictRow *aConflictRows = 0;
      int theirSchemaChanged2 = prollyHashCompare(
          &theirsEntry->schemaHash, &ancEntry->schemaHash)!=0;
      MergeRowPolicy policy;

      memset(&policy, 0, sizeof(policy));
      rc = mergePass1CollectRenameOverDrop(c, &policy);
      if( rc==SQLITE_OK ) rc = mergePass1CollectDualRename(c, &policy);
      if( rc!=SQLITE_OK ){
        mergePass1FreeRowPolicy(&policy);
        return rc;
      }
      rc = mergeTableRows(c->db, 0, &ancEntry->root, &c->aOurs[iTable1Idx].root,
                          &theirsEntry->root, c->aOurs[iTable1Idx].flags,
                          ancEntry->flags, theirsEntry->flags,
                          &mergedTableRoot, &nConflicts, &aConflictRows,
                          NULL, 0, &policy);
      mergePass1FreeRowPolicy(&policy);
      if( rc!=SQLITE_OK ) return rc;

      {
        struct TableEntry merged = c->aOurs[iTable1Idx];
        memcpy(&merged.root, &mergedTableRoot, sizeof(ProllyHash));
        if( theirSchemaChanged2
         && prollyHashCompare(&c->aOurs[iTable1Idx].schemaHash,
                              &ancEntry->schemaHash)==0 ){
          memcpy(&merged.schemaHash, &theirsEntry->schemaHash,
                 sizeof(ProllyHash));
          merged.flags = theirsEntry->flags;
        }
        c->aMerged[(*c->pnMerged)++] = merged;
      }

      freeConflictRows(aConflictRows, nConflicts);
      rc = mergePass1NoteAuxSchemaConflicts(c);
      if( rc!=SQLITE_OK ) return rc;
      if( nConflicts>0
       && !hasAnySchemaConflict(*c->ppConflictTables, *c->pnConflictTables) ){
        rc = mergePromoteMasterSchemaConflicts(
            c->aAnc, c->nAnc,
            c->aAncSchema, c->nAncSchema,
            c->aOursSchema, c->nOursSchema,
            c->aTheirsSchema, c->nTheirsSchema,
            c->ppConflictTables, c->pnConflictTables, c->pTotalConflicts);
      }
    }else if( theirsChanged ){
      struct TableEntry merged = c->aOurs[iTable1Idx];
      memcpy(&merged.root, &theirsEntry->root, sizeof(ProllyHash));
      memcpy(&merged.schemaHash, &theirsEntry->schemaHash, sizeof(ProllyHash));
      merged.flags = theirsEntry->flags;
      c->aMerged[(*c->pnMerged)++] = merged;
    }else{
      c->aMerged[(*c->pnMerged)++] = c->aOurs[iTable1Idx];
    }
  }
  return rc;
}

static void mergePass1ApplyIndexPatches(MergePass1Ctx *c){
  int ip, k;
  for(ip=0; ip<c->nPatches; ip++){
    for(k=0; k<*c->pnMerged; k++){
      if( c->aMerged[k].iTable==c->aPatches[ip].iTable ){
        memcpy(&c->aMerged[k].root, &c->aPatches[ip].mergedRoot,
               sizeof(ProllyHash));
        break;
      }
    }
  }
}

static int mergePass1KeepSchemaConflictRoots(MergePass1Ctx *c){
  int i, k;
  if( !hasAnySchemaConflict(*c->ppConflictTables, *c->pnConflictTables) ){
    return SQLITE_OK;
  }
  for(i=0; i<c->nOurs; i++){
    struct TableEntry *pOur = &c->aOurs[i];
    const char *zTable = pOur->zName;
    if( pOur->iTable<=1 ) continue;
    if( !zTable ){
      SchemaEntry *pSe = findSchemaEntryByRootpage(
          c->aOursSchema, c->nOursSchema, pOur->iTable);
      if( pSe ) zTable = pSe->zTblName;
      if( zTable && pSe && pSe->zName
       && hasSchemaConflictTable(*c->ppConflictTables,
                                  *c->pnConflictTables, zTable) ){
        int rc = mergePass1NoteSchemaConflict(c, zTable, pSe->zName);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    if( !zTable || !hasSchemaConflictTable(
          *c->ppConflictTables, *c->pnConflictTables, zTable) ) continue;
    for(k=0; k<*c->pnMerged; k++){
      if( c->aMerged[k].iTable==pOur->iTable ) break;
    }
    if( k==*c->pnMerged ) (*c->pnMerged)++;
    c->aMerged[k] = *pOur;
  }
  return SQLITE_OK;
}

int mergeCatalogPass1(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aOurs, int nOurs,
  struct TableEntry *aTheirs, int nTheirs,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  struct TableEntry *aMerged, int *pnMerged,
  MergeConflictTable **ppConflictTables, int *pnConflictTables,
  int *pTotalConflicts,
  char **pzErrMsg,
  const ProllyHash *pCatAnc,
  const ProllyHash *pCatOurs,
  const ProllyHash *pCatTheirs,
  SchemaMergeAction **ppSchemaActions, int *pnSchemaActions,
  int bDisjointSchemaChanges,
  int bPreferOurMaster,
  int bBranchMerge,
  char ***pazReindex, int *pnReindex
){
  MergePass1Ctx c;
  int i, rc = SQLITE_OK;
  int iTable1Idx = -1;

  memset(&c, 0, sizeof(c));
  c.db = db;
  c.aAnc = aAnc; c.nAnc = nAnc;
  c.aOurs = aOurs; c.nOurs = nOurs;
  c.aTheirs = aTheirs; c.nTheirs = nTheirs;
  c.aAncSchema = aAncSchema; c.nAncSchema = nAncSchema;
  c.aOursSchema = aOursSchema; c.nOursSchema = nOursSchema;
  c.aTheirsSchema = aTheirsSchema; c.nTheirsSchema = nTheirsSchema;
  c.aMerged = aMerged; c.pnMerged = pnMerged;
  c.ppConflictTables = ppConflictTables;
  c.pnConflictTables = pnConflictTables;
  c.pTotalConflicts = pTotalConflicts;
  c.pzErrMsg = pzErrMsg;
  c.pCatAnc = pCatAnc; c.pCatOurs = pCatOurs; c.pCatTheirs = pCatTheirs;
  c.ppSchemaActions = ppSchemaActions; c.pnSchemaActions = pnSchemaActions;
  c.bDisjointSchemaChanges = bDisjointSchemaChanges;
  c.bPreferOurMaster = bPreferOurMaster;
  c.bBranchMerge = bBranchMerge;
  c.pazReindex = pazReindex; c.pnReindex = pnReindex;

  rc = mergePass1RunChecks(&c);
  if( rc!=SQLITE_OK ){
    mergePass1Free(&c);
    return rc;
  }

  for(i=0; i<nOurs; i++){
    if( aOurs[i].iTable==1 ){
      iTable1Idx = i;
      continue;
    }
    rc = mergePass1MergeOursEntry(&c, i);
    if( rc!=SQLITE_OK ){
      mergePass1Free(&c);
      return rc;
    }
  }

  /* Record theirs-surviving conflicts before choosing the master root. */
  rc = mergePass1TheirsModifyDelete(&c);
  if( rc!=SQLITE_OK ){
    mergePass1Free(&c);
    return rc;
  }

  rc = mergePass1MergeMaster(&c, iTable1Idx);
  if( rc==SQLITE_DONE ){
    mergePass1ApplyIndexPatches(&c);
    rc = mergePass1KeepSchemaConflictRoots(&c);
    mergePass1Free(&c);
    return rc;
  }
  if( rc!=SQLITE_OK ){
    mergePass1Free(&c);
    return rc;
  }

  /* Inline index roots already include row conflicts. */
  mergePass1ApplyIndexPatches(&c);
  rc = mergePass1KeepSchemaConflictRoots(&c);
  mergePass1Free(&c);
  return rc;
}

#endif
