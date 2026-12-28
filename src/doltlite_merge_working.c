#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"
#include "prolly_record.h"
#include "record_codec.h"
#include "doltlite_ignore.h"

static int mergeStoreCatalog(
  sqlite3 *db, struct TableEntry *aCatalog, int nCatalog,
  SchemaEntry *aSchema, int nSchema, ProllyHash *pHash
){
  u8 *pData = 0;
  int nData = 0;
  int rc = doltliteSerializeCatalogEntriesForeignDomain(
      db, aCatalog, nCatalog, aSchema, nSchema, &pData, &nData);
  if( rc==SQLITE_OK ){
    rc = chunkStorePutCatalog(doltliteGetChunkStore(db), pData, nData, pHash);
  }
  sqlite3_free(pData);
  return rc;
}

static const char *mergeVirtualOwner(
  sqlite3 *db, const SchemaEntry *aSchema, int nSchema, const char *zName
){
  const SchemaEntry *pOwner;
  if( !zName || doltliteFindVtabSchemaByName(aSchema, nSchema, zName) ){
    return zName;
  }
  pOwner = doltliteFindShadowOwner(db, aSchema, nSchema, zName);
  return pOwner ? pOwner->zName : zName;
}

static int mergeOwnerListed(
  const DoltliteCatSchema *pBase, const char *zOwner
){
  int i;
  if( !zOwner ) return 0;
  if( doltliteFindTableByNameNoCase(pBase->aCat, pBase->nCat, zOwner) ) return 1;
  for(i=0; i<pBase->nSchema; i++){
    if( pBase->aSchema[i].zType && pBase->aSchema[i].zName
     && strcmp(pBase->aSchema[i].zType, "table")==0
     && strcmp(pBase->aSchema[i].zName, zOwner)==0 ){
      return 1;
    }
  }
  return 0;
}

static int mergeOwnerIgnored(
  sqlite3 *db, const DoltliteCatSchema *pBase, int bIgnoreListed,
  const char *zOwner, int *pIgnored, char **pzErr
){
  int listed;
  *pIgnored = 0;
  if( !zOwner ) return SQLITE_OK;
  listed = mergeOwnerListed(pBase, zOwner);
  if( bIgnoreListed ){
    *pIgnored = listed;
    return SQLITE_OK;
  }
  if( listed ) return SQLITE_OK;
  return doltliteCheckIgnore(db, zOwner, pIgnored, pzErr);
}

static int mergeAppendSchemaEntry(
  sqlite3 *db, ProllyHash *pRoot, u8 flags,
  i64 iRowid, const SchemaEntry *pSchema
){
  DoltliteSerialValue aMem[5];
  const char *azTxt[5];
  u8 *pRec;
  int i, nRec = 0, rc;

  if( !pSchema->zType || !pSchema->zName ) return SQLITE_OK;
  azTxt[0] = pSchema->zType;
  azTxt[1] = pSchema->zName;
  azTxt[2] = pSchema->zTblName ? pSchema->zTblName : pSchema->zName;
  azTxt[3] = 0;
  azTxt[4] = pSchema->zSql;
  memset(aMem, 0, sizeof(aMem));
  for(i=0; i<5; i++){
    if( i==3 ){
      aMem[3].eType = SQLITE_INTEGER;
      aMem[3].i = pSchema->iRootpage;
    }else if( azTxt[i] ){
      aMem[i].eType = SQLITE_TEXT;
      aMem[i].p = azTxt[i];
      aMem[i].n = (int)strlen(azTxt[i]);
    }else{
      aMem[i].eType = SQLITE_NULL;
    }
  }
  pRec = doltliteBuildRecord(aMem, 5, &nRec);
  if( !pRec ) return SQLITE_NOMEM;
  rc = prollyMutateInsert(doltliteGetChunkStore(db), doltliteGetCache(db),
                          pRoot, flags, 0, 0, iRowid, pRec, nRec, pRoot);
  sqlite3_free(pRec);
  return rc;
}

static int mergeFlushSequenceMap(
  sqlite3 *db, ProllyMutMap *pMap, u8 flags, ProllyHash *pRoot
){
  ProllyMutator mut;
  int rc;
  if( pMap->nEntries==0 ){
    memset(pRoot, 0, sizeof(*pRoot));
    return SQLITE_OK;
  }
  memset(&mut, 0, sizeof(mut));
  mut.pStore = doltliteGetChunkStore(db);
  mut.pCache = doltliteGetCache(db);
  mut.pEdits = pMap;
  mut.flags = flags;
  rc = prollyMutateFlush(&mut);
  if( rc!=SQLITE_OK ) return rc;
  *pRoot = mut.newRoot;
  return SQLITE_OK;
}

static int mergeSplitSequenceRoot(
  sqlite3 *db, const struct TableEntry *pSequence,
  const DoltliteCatSchema *pBase, int bIgnoreListed,
  ProllyHash *pTrackedRoot, int *pnTracked,
  ProllyHash *pIgnoredRoot, int *pnIgnored, char **pzErr
){
  ProllyCursor cur;
  ProllyMutMap tracked;
  ProllyMutMap ignored;
  int res = 0;
  int rc;

  *pnTracked = 0;
  *pnIgnored = 0;
  memset(pTrackedRoot, 0, sizeof(*pTrackedRoot));
  memset(pIgnoredRoot, 0, sizeof(*pIgnoredRoot));
  rc = prollyMutMapInit(&tracked, 1);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapInit(&ignored, 1);
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&tracked);
    return rc;
  }
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
                   &pSequence->root, pSequence->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    i64 intKey = prollyCursorIntKey(&cur);
    DoltliteRecordInfo info = {0};
    char *zOwner = 0;
    int isIgnored = 0;
    ProllyMutMap *pMap;

    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc==SQLITE_OK ) rc = doltliteParseRecordStrict(pVal, nVal, &info);
    if( rc==SQLITE_OK && info.nField<1 ) rc = SQLITE_CORRUPT;
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &info, 0, &zOwner);
    if( rc==SQLITE_OK ){
      rc = mergeOwnerIgnored(db, pBase, bIgnoreListed, zOwner, &isIgnored, pzErr);
    }
    pMap = isIgnored ? &ignored : &tracked;
    if( rc==SQLITE_OK ) rc = prollyMutMapInsert(pMap, 0, 0, intKey, pVal, nVal);
    if( rc==SQLITE_OK ){
      if( isIgnored ) (*pnIgnored)++;
      else (*pnTracked)++;
      rc = prollyCursorNext(&cur);
    }
    sqlite3_free(zOwner);
    doltliteRecordInfoClear(&info);
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK ){
    rc = mergeFlushSequenceMap(db, &tracked, pSequence->flags, pTrackedRoot);
  }
  if( rc==SQLITE_OK ){
    rc = mergeFlushSequenceMap(db, &ignored, pSequence->flags, pIgnoredRoot);
  }
  prollyMutMapFree(&tracked);
  prollyMutMapFree(&ignored);
  return rc;
}

static int mergeAppendSequenceRows(
  sqlite3 *db, const struct TableEntry *pSequence,
  ProllyMutMap *pMap, i64 *piNext
){
  ProllyCursor cur;
  int res = 0, rc;
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
                   &pSequence->root, pSequence->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ) break;
    rc = prollyMutMapInsert(pMap, 0, 0, (*piNext)++, pVal, nVal);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  return rc;
}

static int mergeSequenceRoots(
  sqlite3 *db, const struct TableEntry *pTarget,
  const struct TableEntry *pIgnored, ProllyHash *pRoot
){
  ProllyMutMap rows;
  i64 iNext = 1;
  int rc = prollyMutMapInit(&rows, 1);
  if( rc!=SQLITE_OK ) return rc;
  rc = mergeAppendSequenceRows(db, pTarget, &rows, &iNext);
  if( rc==SQLITE_OK ) rc = mergeAppendSequenceRows(db, pIgnored, &rows, &iNext);
  if( rc==SQLITE_OK ) rc = mergeFlushSequenceMap(db, &rows, pTarget->flags, pRoot);
  prollyMutMapFree(&rows);
  return rc;
}

int mergeSplitWorkingCatalog(
  sqlite3 *db, const ProllyHash *pBase, const ProllyHash *pTrackedBase,
  int bIgnoreListed, ProllyHash *pTracked, ProllyHash *pIgnored, char **pzErr
){
  DoltliteCatSchema baseCs = {0}, workCs = {0};
  struct TableEntry *aTrackedBase = 0;
  struct TableEntry *aTracked = 0, *aIgnored = 0;
  ProllyHash workingHash, trackedSequenceRoot, ignoredSequenceRoot;
  ProllyHash trackedSchemaRoot, ignoredSchemaRoot;
  int nTrackedBase = 0;
  int nTracked = 0, nIgnored = 0, nTrackedSequence = 0, nIgnoredSequence = 0;
  int hasTrackedSequence = 0, hasIgnoredSequence = 0, i, rc;
  const struct TableEntry *pWorkingSequence = 0;
  u8 masterFlags = 0;

  memset(pIgnored, 0, sizeof(*pIgnored));
  rc = doltliteFlushCatalogToHash(db, &workingHash);
  if( rc!=SQLITE_OK ) return rc;
  *pTracked = workingHash;
  rc = doltliteLoadCatalogAndSchema(db, pBase, 1, &baseCs);
  if( rc==SQLITE_OK ){
    rc = doltliteLoadCatalog(db, pTrackedBase, &aTrackedBase, &nTrackedBase, 0);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteLoadCatalogAndSchema(db, &workingHash, 1, &workCs);
  }
  if( rc!=SQLITE_OK || workCs.nCat==0 ) goto split_done;
  aTracked = sqlite3_malloc64((sqlite3_uint64)workCs.nCat * sizeof(*aTracked));
  aIgnored = sqlite3_malloc64((sqlite3_uint64)workCs.nCat * sizeof(*aIgnored));
  if( !aTracked || !aIgnored ){
    rc = SQLITE_NOMEM;
    goto split_done;
  }
  pWorkingSequence = doltliteFindTableByNameNoCase(workCs.aCat, workCs.nCat,
                                              "sqlite_sequence");
  if( pWorkingSequence ){
    rc = mergeSplitSequenceRoot(db, pWorkingSequence, &baseCs, bIgnoreListed,
                                &trackedSequenceRoot, &nTrackedSequence,
                                &ignoredSequenceRoot, &nIgnoredSequence,
                                pzErr);
    if( rc!=SQLITE_OK ) goto split_done;
    hasTrackedSequence = nTrackedSequence>0
      || doltliteFindTableByNameNoCase(aTrackedBase, nTrackedBase,
                                 "sqlite_sequence")!=0;
    hasIgnoredSequence = nIgnoredSequence>0;
    if( !hasIgnoredSequence ){
      for(i=0; i<workCs.nSchema; i++){
        const char *zOwner;
        Table *pTab;
        int ignored = 0;
        if( !workCs.aSchema[i].zType || !workCs.aSchema[i].zName
         || strcmp(workCs.aSchema[i].zType, "table")!=0
         || strcmp(workCs.aSchema[i].zName, "sqlite_sequence")==0 ){
          continue;
        }
        pTab = sqlite3FindTable(db, workCs.aSchema[i].zName, "main");
        if( !pTab || (pTab->tabFlags & TF_Autoincrement)==0 ) continue;
        zOwner = mergeVirtualOwner(db, workCs.aSchema, workCs.nSchema,
                                   workCs.aSchema[i].zName);
        rc = mergeOwnerIgnored(db, &baseCs, bIgnoreListed, zOwner,
                               &ignored, pzErr);
        if( rc!=SQLITE_OK ) goto split_done;
        if( ignored ){
          hasIgnoredSequence = 1;
          break;
        }
      }
    }
  }
  for(i=0; i<workCs.nCat; i++){
    const char *zOwner = workCs.aCat[i].zName;
    int ignored = 0;
    if( workCs.aCat[i].iTable==1 ){
      aTracked[nTracked++] = workCs.aCat[i];
      aIgnored[nIgnored++] = workCs.aCat[i];
      masterFlags = workCs.aCat[i].flags;
      continue;
    }
    if( zOwner && strcmp(zOwner, "sqlite_sequence")==0 ){
      if( hasTrackedSequence ){
        aTracked[nTracked] = workCs.aCat[i];
        aTracked[nTracked++].root = trackedSequenceRoot;
      }
      if( hasIgnoredSequence ){
        aIgnored[nIgnored] = workCs.aCat[i];
        aIgnored[nIgnored++].root = ignoredSequenceRoot;
      }
      continue;
    }
    if( !zOwner ){
      SchemaEntry *pSe = findSchemaEntryByRootpage(
          workCs.aSchema, workCs.nSchema, workCs.aCat[i].iTable);
      if( pSe && pSe->zType && strcmp(pSe->zType, "index")==0 ){
        zOwner = pSe->zTblName;
      }
    }
    zOwner = mergeVirtualOwner(db, workCs.aSchema, workCs.nSchema, zOwner);
    rc = mergeOwnerIgnored(db, &baseCs, bIgnoreListed, zOwner, &ignored, pzErr);
    if( rc!=SQLITE_OK ) goto split_done;
    if( ignored ) aIgnored[nIgnored++] = workCs.aCat[i];
    else aTracked[nTracked++] = workCs.aCat[i];
  }
  if( nIgnored>1 ){
    struct TableEntry *pM;
    i64 trackedRowid = 1;
    i64 ignoredRowid = 1;
    memset(&trackedSchemaRoot, 0, sizeof(trackedSchemaRoot));
    memset(&ignoredSchemaRoot, 0, sizeof(ignoredSchemaRoot));
    for(i=0; i<workCs.nSchema; i++){
      const char *zOwner = 0;
      int ignored = 0;
      int keepTracked = 1;
      int keepIgnored = 0;
      if( !workCs.aSchema[i].zType || !workCs.aSchema[i].zName ) continue;
      if( strcmp(workCs.aSchema[i].zName, "sqlite_sequence")==0 ){
        keepTracked = hasTrackedSequence;
        keepIgnored = hasIgnoredSequence;
      }else if( strcmp(workCs.aSchema[i].zType, "table")==0 ){
        zOwner = workCs.aSchema[i].zName;
      }else if( strcmp(workCs.aSchema[i].zType, "index")==0 ){
        zOwner = workCs.aSchema[i].zTblName;
      }else if( strcmp(workCs.aSchema[i].zType, "trigger")==0
             && workCs.aSchema[i].zTblName ){
        zOwner = workCs.aSchema[i].zTblName;
      }
      if( zOwner ){
        zOwner = mergeVirtualOwner(db, workCs.aSchema, workCs.nSchema, zOwner);
        rc = mergeOwnerIgnored(db, &baseCs, bIgnoreListed, zOwner,
                               &ignored, pzErr);
        if( rc!=SQLITE_OK ) goto split_done;
        keepTracked = !ignored;
        keepIgnored = ignored;
      }
      if( keepTracked ){
        rc = mergeAppendSchemaEntry(db, &trackedSchemaRoot, masterFlags,
                                    trackedRowid++, &workCs.aSchema[i]);
      }
      if( rc==SQLITE_OK && keepIgnored ){
        rc = mergeAppendSchemaEntry(db, &ignoredSchemaRoot, masterFlags,
                                    ignoredRowid++, &workCs.aSchema[i]);
      }
      if( rc!=SQLITE_OK ) goto split_done;
    }
    pM = doltliteFindTableByNumber(aTracked, nTracked, 1);
    if( pM ) pM->root = trackedSchemaRoot;
    pM = doltliteFindTableByNumber(aIgnored, nIgnored, 1);
    if( pM ) pM->root = ignoredSchemaRoot;
    rc = mergeStoreCatalog(db, aTracked, nTracked, 0, 0, pTracked);
    if( rc==SQLITE_OK ){
      rc = mergeStoreCatalog(db, aIgnored, nIgnored, 0, 0, pIgnored);
    }
  }

split_done:
  sqlite3_free(aTracked);
  sqlite3_free(aIgnored);
  doltliteFreeCatalog(aTrackedBase, nTrackedBase);
  doltliteFreeCatalogAndSchema(&baseCs);
  doltliteFreeCatalogAndSchema(&workCs);
  return rc;
}

static int mergeWorkingCatalog(
  sqlite3 *db, const ProllyHash *pIgnored, const ProllyHash *pTarget,
  ProllyHash *pWorking, char **pzErr
){
  DoltliteCatSchema ignCs = {0}, tgtCs = {0};
  ProllyHash schemaRoot;
  int i, j, nKeep = 0, rc;
  i64 iSchemaRowid = 1;
  u8 masterFlags = 0;
  Pgno iNext = 2;

  *pWorking = *pTarget;
  if( prollyHashIsEmpty(pIgnored) ) return SQLITE_OK;
  rc = doltliteLoadCatalogAndSchema(db, pIgnored, 1, &ignCs);
  if( rc==SQLITE_OK ){
    rc = doltliteLoadCatalogAndSchema(db, pTarget, 1, &tgtCs);
  }
  if( rc!=SQLITE_OK ) goto working_done;
  for(i=0; i<ignCs.nSchema; i++){
    if( !ignCs.aSchema[i].zType || !ignCs.aSchema[i].zName ){
      clearSchemaEntry(&ignCs.aSchema[i]);
      continue;
    }
    for(j=0; j<tgtCs.nSchema; j++){
      if( ignCs.aSchema[i].zName && tgtCs.aSchema[j].zName
       && sqlite3_stricmp(ignCs.aSchema[i].zName, tgtCs.aSchema[j].zName)==0 ){
        if( sqlite3_stricmp(ignCs.aSchema[i].zName, "sqlite_sequence")==0 ){
          clearSchemaEntry(&ignCs.aSchema[i]);
          break;
        }
        *pzErr = sqlite3_mprintf("merge would overwrite ignored object: %s",
                                 ignCs.aSchema[i].zName);
        rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
        goto working_done;
      }
    }
    if( !ignCs.aSchema[i].zName ) continue;
    if( i!=nKeep ){
      ignCs.aSchema[nKeep] = ignCs.aSchema[i];
      memset(&ignCs.aSchema[i], 0, sizeof(ignCs.aSchema[i]));
    }
    nKeep++;
  }
  ignCs.nSchema = nKeep;
  for(i=0; i<tgtCs.nCat; i++){
    if( tgtCs.aCat[i].iTable>=iNext ) iNext = tgtCs.aCat[i].iTable+1;
  }
  for(i=0; i<ignCs.nCat; i++){
    if( ignCs.aCat[i].iTable>=iNext ) iNext = ignCs.aCat[i].iTable+1;
  }
  for(i=0; i<ignCs.nCat; i++){
    struct TableEntry ent;
    struct TableEntry *pTargetSequence;
    Pgno iOld;
    if( ignCs.aCat[i].iTable<=1 ) continue;
    if( ignCs.aCat[i].zName
     && strcmp(ignCs.aCat[i].zName, "sqlite_sequence")==0
     && (pTargetSequence = doltliteFindTableByNameNoCase(
                              tgtCs.aCat, tgtCs.nCat, "sqlite_sequence"))!=0 ){
      rc = mergeSequenceRoots(db, pTargetSequence, &ignCs.aCat[i],
                              &pTargetSequence->root);
      if( rc!=SQLITE_OK ) goto working_done;
      continue;
    }
    ent = ignCs.aCat[i];
    ent.iTable = iNext;
    rc = doltliteCatalogAppendEntry(&tgtCs.aCat, &tgtCs.nCat, &ent);
    if( rc!=SQLITE_OK ) goto working_done;
    iOld = ignCs.aCat[i].iTable;
    /* Table and clustered primary-key rows share a number. */
    for(j=0; j<ignCs.nSchema; j++){
      if( ignCs.aSchema[j].iRootpage==iOld ) ignCs.aSchema[j].iRootpage = iNext;
    }
    iNext++;
  }
  memset(&schemaRoot, 0, sizeof(schemaRoot));
  {
    struct TableEntry *pM = doltliteFindTableByNumber(tgtCs.aCat, tgtCs.nCat, 1);
    if( pM ) masterFlags = pM->flags;
    for(i=0; i<tgtCs.nSchema && rc==SQLITE_OK; i++){
      rc = mergeAppendSchemaEntry(db, &schemaRoot, masterFlags,
                                  iSchemaRowid++, &tgtCs.aSchema[i]);
    }
    for(i=0; i<ignCs.nSchema && rc==SQLITE_OK; i++){
      rc = mergeAppendSchemaEntry(db, &schemaRoot, masterFlags,
                                  iSchemaRowid++, &ignCs.aSchema[i]);
    }
    if( pM ) pM->root = schemaRoot;
  }
  if( rc==SQLITE_OK ){
    rc = mergeStoreCatalog(db, tgtCs.aCat, tgtCs.nCat, 0, 0, pWorking);
  }

working_done:
  doltliteFreeCatalogAndSchema(&ignCs);
  doltliteFreeCatalogAndSchema(&tgtCs);
  return rc;
}

static const char *mergeSchemaOwner(const SchemaEntry *p){
  if( !p->zType ) return 0;
  return strcmp(p->zType,"index")==0 || strcmp(p->zType,"trigger")==0
      ? p->zTblName : p->zName;
}

static int mergeOwnerSame(
  const DoltliteCatSchema *pA,
  const DoltliteCatSchema *pB,
  const char *zOwner
){
  int side, i;
  for(side=0; side<2; side++){
    const DoltliteCatSchema *pFrom = side ? pB : pA;
    const DoltliteCatSchema *pTo = side ? pA : pB;
    for(i=0; i<pFrom->nSchema; i++){
      const char *z = mergeSchemaOwner(&pFrom->aSchema[i]);
      SchemaEntry *pOther;
      struct TableEntry *pEntA, *pEntB;
      if( !z || sqlite3_stricmp(z,zOwner)!=0 ) continue;
      if( schemaEntryChangedByType(pFrom->aSchema, pFrom->nSchema,
                                   pTo->aSchema, pTo->nSchema,
                                   pFrom->aSchema[i].zType,
                                   pFrom->aSchema[i].zName) ){
        return 0;
      }
      pOther = findSchemaEntryInNamespace(pTo->aSchema, pTo->nSchema,
          pFrom->aSchema[i].zType, pFrom->aSchema[i].zName);
      if( pFrom->aSchema[i].iRootpage<=1 || !pOther ) continue;
      pEntA = doltliteFindTableByNumber(pFrom->aCat, pFrom->nCat,
          pFrom->aSchema[i].iRootpage);
      pEntB = doltliteFindTableByNumber(pTo->aCat, pTo->nCat,
          pOther->iRootpage);
      if( (pEntA==0)!=(pEntB==0) ) return 0;
      if( pEntA && (pEntA->flags!=pEntB->flags
       || prollyHashCompare(&pEntA->root,&pEntB->root)!=0
       || prollyHashCompare(&pEntA->schemaHash,&pEntB->schemaHash)!=0) ){
        return 0;
      }
    }
  }
  return 1;
}

static int mergeLocalOwnerCollides(
  SchemaEntry *aWorking, int nWorking,
  SchemaEntry *aOther, int nOther,
  struct TableEntry *aLocal, int nLocal,
  const char *zOwner
){
  int i;
  for(i=0; i<nWorking; i++){
    const char *z = mergeSchemaOwner(&aWorking[i]);
    SchemaEntry *pOther;
    const char *zOther;
    if( !z || sqlite3_stricmp(z, zOwner)!=0 ) continue;
    pOther = findSchemaEntryInNamespace(
        aOther, nOther, aWorking[i].zType, aWorking[i].zName);
    if( !pOther ) continue;
    zOther = mergeSchemaOwner(pOther);
    if( !zOther || !doltliteFindTableByNameNoCase(aLocal, nLocal, zOther) ){
      return 1;
    }
  }
  return 0;
}

int mergeStagedDiffersFromWorking(
  sqlite3 *db, const ProllyHash *pStaged, const ProllyHash *pWorking,
  struct TableEntry *aTables, int nTables, const char **pzDiff
){
  const ProllyHash *apHash[2] = {pStaged, pWorking};
  DoltliteCatSchema aCs[2];
  int i, rc = SQLITE_OK;
  memset(aCs, 0, sizeof(aCs));
  *pzDiff = 0;
  for(i=0; i<2 && rc==SQLITE_OK; i++){
    rc = doltliteLoadCatalogAndSchema(db, apHash[i], 1, &aCs[i]);
  }
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    if( !mergeOwnerSame(&aCs[0], &aCs[1], aTables[i].zName) ){
      *pzDiff = aTables[i].zName;
      break;
    }
  }
  for(i=0; i<2; i++) doltliteFreeCatalogAndSchema(&aCs[i]);
  return rc;
}

int mergeFindLocalTables(
  sqlite3 *db, const ProllyHash *pHead, const ProllyHash *pWorking,
  const ProllyHash *pTheirHead, struct TableEntry **paLocal, int *pnLocal,
  int bRefuse, char **pzErr
){
  const ProllyHash *apHash[3] = {pHead,pWorking,pTheirHead};
  DoltliteCatSchema aCs[3];
  int side, i, rc = SQLITE_OK;
  memset(aCs, 0, sizeof(aCs));
  for(i=0; i<3 && rc==SQLITE_OK; i++){
    rc = doltliteLoadCatalogAndSchema(db, apHash[i], 1, &aCs[i]);
  }
  for(side=0; side<2 && rc==SQLITE_OK; side++){
    for(i=0; i<aCs[side].nSchema && rc==SQLITE_OK; i++){
      const char *z = mergeSchemaOwner(&aCs[side].aSchema[i]);
      struct TableEntry ent;
      int ignored;
      if( !z || strcmp(z,"sqlite_sequence")==0
       || doltliteFindTableByNameNoCase(*paLocal,*pnLocal,z) ) continue;
      if( mergeOwnerSame(&aCs[0], &aCs[1], z) ) continue;
      rc = mergeOwnerIgnored(db, &aCs[0], 0,
          mergeVirtualOwner(db, aCs[side].aSchema, aCs[side].nSchema, z),
          &ignored, pzErr);
      if( rc!=SQLITE_OK || ignored ) continue;
      if( !mergeOwnerSame(&aCs[0], &aCs[2], z) ){
        if( !bRefuse ) continue;
        *pzErr = sqlite3_mprintf(
            "uncommitted changes would be stomped by merge: %s",z);
        rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
        break;
      }
      memset(&ent, 0, sizeof(ent));
      ent.zName = (char*)z;
      rc = doltliteCatalogAppendEntry(paLocal, pnLocal, &ent);
    }
  }
  while( rc==SQLITE_OK ){
    int removed = 0;
    for(i=0; i<*pnLocal; i++){
      const char *z = (*paLocal)[i].zName;
      if( mergeLocalOwnerCollides(aCs[1].aSchema, aCs[1].nSchema,
                                  aCs[2].aSchema, aCs[2].nSchema,
                                  *paLocal, *pnLocal, z)
       || mergeLocalOwnerCollides(aCs[1].aSchema, aCs[1].nSchema,
                                  aCs[0].aSchema, aCs[0].nSchema,
                                  *paLocal, *pnLocal, z) ){
        if( bRefuse ){
          *pzErr = sqlite3_mprintf(
              "uncommitted changes would be stomped by merge: %s",z);
          rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
          break;
        }
        sqlite3_free((*paLocal)[i].zName);
        (*paLocal)[i] = (*paLocal)[--(*pnLocal)];
        i--;
        removed = 1;
      }
    }
    if( !removed ) break;
  }
  for(i=0; i<3; i++) doltliteFreeCatalogAndSchema(&aCs[i]);
  return rc;
}

int mergeCopyLocalTables(
  sqlite3 *db, const ProllyHash *pSource, const ProllyHash *pTarget,
  struct TableEntry *aLocal, int nLocal, ProllyHash *pOut, char **pzErr
){
  const ProllyHash *apHash[2] = {pTarget,pSource};
  DoltliteCatSchema aCs[2];
  struct TableEntry *aFinal = 0;
  struct TableEntry sequence, *pMaster, *pSequence[2] = {0,0};
  SchemaEntry *pSequenceSchema[2] = {0,0};
  ProllyHash root;
  Pgno offset;
  i64 rowid = 1;
  int side, i, nFinal = 0, rc = SQLITE_OK;
  memset(aCs, 0, sizeof(aCs));
  *pOut = *pTarget;
  if( nLocal==0 ) return SQLITE_OK;
  for(i=0; i<2 && rc==SQLITE_OK; i++){
    rc = doltliteLoadCatalogAndSchema(db, apHash[i], 1, &aCs[i]);
  }
  if( rc!=SQLITE_OK ) goto copy_done;
  rc = doltliteDisjoinCatalogEntries(db, aCs[1].aCat, aCs[1].nCat,
                                     aCs[0].aCat, aCs[0].nCat, &offset);
  if( rc!=SQLITE_OK ) goto copy_done;
  for(i=0; i<aCs[0].nSchema; i++){
    if( aCs[0].aSchema[i].iRootpage>1 ) aCs[0].aSchema[i].iRootpage += offset;
  }
  aFinal = sqlite3_malloc64(((sqlite3_uint64)aCs[0].nCat+aCs[1].nCat+1)
                            * sizeof(*aFinal));
  if( !aFinal ){ rc = SQLITE_NOMEM; goto copy_done; }
  pMaster = doltliteFindTableByNumber(aCs[0].aCat, aCs[0].nCat, 1);
  if( !pMaster ){ rc = SQLITE_CORRUPT; goto copy_done; }
  aFinal[nFinal++] = *pMaster;
  memset(&root,0,sizeof(root));
  for(side=0; side<2; side++){
    for(i=0; i<aCs[side].nCat; i++){
      struct TableEntry *p = &aCs[side].aCat[i];
      const char *z = p->zName;
      if( p->iTable<=1 ) continue;
      if( z && strcmp(z,"sqlite_sequence")==0 ){
        pSequence[side] = p;
        pSequenceSchema[side] = findSchemaEntry(
            aCs[side].aSchema, aCs[side].nSchema, z);
        continue;
      }
      if( !z ){
        SchemaEntry *pSe = findSchemaEntryByRootpage(
            aCs[side].aSchema, aCs[side].nSchema, p->iTable);
        if( pSe ) z = mergeSchemaOwner(pSe);
      }
      if( (doltliteFindTableByNameNoCase(aLocal,nLocal,z)!=0)==side ){
        aFinal[nFinal++] = *p;
      }
    }
    for(i=0; i<aCs[side].nSchema && rc==SQLITE_OK; i++){
      SchemaEntry *p = &aCs[side].aSchema[i];
      const char *z = mergeSchemaOwner(p);
      if( z && strcmp(z,"sqlite_sequence")==0 ) continue;
      if( (doltliteFindTableByNameNoCase(aLocal,nLocal,z)!=0)==side ){
        if( side==1 ){
          SchemaEntry *pDup = findSchemaEntryInNamespace(
              aCs[0].aSchema, aCs[0].nSchema, p->zType, p->zName);
          if( pDup ){
            const char *zDupOwner = mergeSchemaOwner(pDup);
            if( !zDupOwner
             || !doltliteFindTableByNameNoCase(aLocal,nLocal,zDupOwner) ){
              if( pzErr && !*pzErr ){
                *pzErr = sqlite3_mprintf(
                    "uncommitted changes would be stomped by merge: %s",
                    z ? z : p->zName);
              }
              rc = (pzErr && !*pzErr) ? SQLITE_NOMEM : SQLITE_ERROR;
              break;
            }
          }
        }
        rc = mergeAppendSchemaEntry(db,&root,pMaster->flags,rowid++,p);
      }
    }
  }
  if( rc==SQLITE_OK && (pSequence[0] || pSequence[1]) ){
    DoltliteCatSchema localCs = {aLocal, nLocal, 0, 0};
    struct TableEntry parts[2];
    int nDiscard, nKeep;
    ProllyHash discard;
    memset(parts,0,sizeof(parts));
    for(side=0; side<2 && rc==SQLITE_OK; side++){
      if( !pSequence[side] ) continue;
      parts[side] = *pSequence[side];
      rc = mergeSplitSequenceRoot(db, pSequence[side], &localCs, 1,
          side ? &discard : &parts[side].root, &nDiscard,
          side ? &parts[side].root : &discard, &nKeep, pzErr);
    }
    side = pSequence[0] ? 0 : 1;
    sequence = *pSequence[side];
    parts[0].flags = parts[1].flags = sequence.flags;
    if( rc==SQLITE_OK ){
      rc = mergeSequenceRoots(db,&parts[0],&parts[1],&sequence.root);
    }
    if( rc==SQLITE_OK ){
      aFinal[nFinal++] = sequence;
      rc = mergeAppendSchemaEntry(db,&root,pMaster->flags,rowid++,
                                  pSequenceSchema[side]);
    }
  }
  aFinal[0].root = root;
  if( rc==SQLITE_OK ) rc = mergeStoreCatalog(db,aFinal,nFinal,0,0,pOut);
copy_done:
  sqlite3_free(aFinal);
  for(i=0; i<2; i++) doltliteFreeCatalogAndSchema(&aCs[i]);
  return rc;
}

int doltliteSeparateIgnoredChanges(
  sqlite3 *db,
  int *pDirty,
  ProllyHash *pIgnored,
  char **pzErr
){
  ProllyHash headCatHash, stagedHash, trackedHash;
  char *zErr = 0;
  int rc;

  if( pzErr ) *pzErr = 0;
  *pDirty = 0;
  memset(pIgnored, 0, sizeof(*pIgnored));
  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&headCatHash) ){
    return doltliteHasUncommittedChanges(db, pDirty);
  }
  /* A staged edit is a real change. An ignored table is not staged. */
  doltliteGetSessionStaged(db, &stagedHash);
  if( !prollyHashIsEmpty(&stagedHash)
   && prollyHashCompare(&headCatHash, &stagedHash)!=0 ){
    *pDirty = 1;
    return SQLITE_OK;
  }
  /* Peel untracked ignored tables into *pIgnored. A tracked edit, including
  ** one whose name matches dolt_ignore, stays in the tracked catalog.
  ** Copying that catalog back from head would hide the edit. */
  rc = mergeSplitWorkingCatalog(db, &headCatHash, &headCatHash, 0,
                                &trackedHash, pIgnored, &zErr);
  if( rc==SQLITE_OK && prollyHashCompare(&trackedHash, &headCatHash)!=0 ){
    *pDirty = 1;
  }
  if( pzErr ) *pzErr = zErr;
  else sqlite3_free(zErr);
  return rc;
}

int doltliteAttachIgnoredCatalog(
  sqlite3 *db, const ProllyHash *pTarget, const ProllyHash *pIgnored,
  ProllyHash *pWorking, char **pzErr
){
  char *zErr = 0;
  int rc;

  if( pzErr ) *pzErr = 0;
  rc = mergeWorkingCatalog(db, pIgnored, pTarget, pWorking, &zErr);
  if( pzErr ) *pzErr = zErr;
  else sqlite3_free(zErr);
  return rc;
}

int mergeOverlayWorking(
  sqlite3 *db, const ProllyHash *pBase, const ProllyHash *pIgnored,
  const ProllyHash *pLocalCatalog, struct TableEntry *aLocal, int nLocal,
  int bSwitch, ProllyHash *pWorking, char **pzErr
){
  int rc = bSwitch ? doltliteSwitchCatalog(db, pBase) : SQLITE_OK;
  *pWorking = *pBase;
  if( rc==SQLITE_OK && !prollyHashIsEmpty(pIgnored) ){
    rc = mergeWorkingCatalog(db, pIgnored, pBase, pWorking, pzErr);
    if( rc==SQLITE_OK && bSwitch ) rc = doltliteSwitchCatalog(db, pWorking);
  }
  if( rc==SQLITE_OK && nLocal>0 ){
    rc = mergeCopyLocalTables(db, pLocalCatalog, pWorking,
                              aLocal, nLocal, pWorking, pzErr);
    if( rc==SQLITE_OK && bSwitch ) rc = doltliteSwitchCatalog(db, pWorking);
  }
  return rc;
}

#endif
