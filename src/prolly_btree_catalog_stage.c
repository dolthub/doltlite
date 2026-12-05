#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

int doltliteDisjoinCatalogEntries(
  sqlite3 *db,
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged, int nStaged,
  Pgno *pOffset
){
  Btree *pBtree = db->aDb[0].pBt;
  SchemaCatalogRow *aRows = 0;
  struct TableEntry master;
  struct TableEntry *pMaster = 0;
  ProllyMutMap mm;
  Pgno offset = 0;
  int nRows = 0;
  int i, rc;

  *pOffset = 0;
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable==1 ) pMaster = &aStaged[i];
  }
  if( !pMaster ) return SQLITE_OK;
  for(i=0; i<nWorking; i++){
    if( aWorking[i].iTable>offset ) offset = aWorking[i].iTable;
  }
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable>0xffffffff-offset ) return SQLITE_FULL;
  }
  master = *pMaster;
  rc = loadSchemaCatalogRows(pBtree, aStaged, nStaged, &aRows, &nRows,
                             &master.root, &master.flags);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapInit(&mm, 1);
  if( rc!=SQLITE_OK ){
    freeSchemaCatalogRows(aRows, nRows);
    return rc;
  }
  for(i=0; i<nRows && rc==SQLITE_OK; i++){
    Pgno pg = aRows[i].oldPg;
    u8 *pRec;
    int nRec;
    if( pg>1 ){
      if( pg>0xffffffff-offset ){
        rc = SQLITE_FULL;
        break;
      }
      pg += offset;
    }
    pRec = buildSchemaCatalogRecord(aRows[i].zType, aRows[i].zName,
                                    aRows[i].zTblName, pg, aRows[i].zSql,
                                    &nRec);
    if( !pRec ){
      rc = SQLITE_NOMEM;
      break;
    }
    rc = prollyMutMapInsert(&mm, 0, 0, aRows[i].iRowid, pRec, nRec);
    sqlite3_free(pRec);
  }
  if( rc==SQLITE_OK ) rc = applyMutMapToTableRoot(pBtree->pBt, &master, &mm);
  prollyMutMapFree(&mm);
  freeSchemaCatalogRows(aRows, nRows);
  if( rc==SQLITE_OK ){
    pMaster->root = master.root;
    for(i=0; i<nStaged; i++){
      if( aStaged[i].iTable>1 ){
        if( aStaged[i].iRenameTable==0 ){
          aStaged[i].iRenameTable = aStaged[i].iTable;
        }
        aStaged[i].iTable += offset;
      }
    }
    *pOffset = offset;
  }
  return rc;
}

/* Touched objects come from the working master; everything else from staged. */
static int stageMasterRowEmitted(
  const SchemaCatalogRow *pRow,
  int fromWorking,
  const char **azTouched,
  int nTouched,
  int bEntrylessFromWorking
){
  int isEntryless;
  int touched = 0;
  int t;
  const char *zParent;
  if( !pRow->zType ) return 0;
  isEntryless = strcmp(pRow->zType, "view")==0
             || strcmp(pRow->zType, "trigger")==0;
  /* Named add keeps views and triggers staged; -A and -a take them from working. */
  if( isEntryless ) return fromWorking==(bEntrylessFromWorking!=0);
  zParent = strcmp(pRow->zType, "index")==0 ? pRow->zTblName : pRow->zName;
  for(t=0; t<nTouched; t++){
    if( zParent && azTouched[t] && sqlite3_stricmp(zParent, azTouched[t])==0 ){
      touched = 1;
      break;
    }
  }
  return fromWorking==touched;
}

static SchemaCatalogRow *stageMasterRowAt(
  SchemaCatalogRow *aWork,
  int nWork,
  SchemaCatalogRow *aOld,
  int i
){
  return i<nWork ? &aWork[i] : &aOld[i-nWork];
}

/* Table rootpages follow the final catalog entry. A touched row can come
** from a master whose numbers are not the ones being written. */
static Pgno stageMasterTablePg(
  const SchemaCatalogRow *pRow,
  int fromWorking,
  SchemaCatalogRow *aWork,
  int nWork,
  struct TableEntry *aFinal,
  int nFinal
){
  int t;
  if( !pRow->zName ) return pRow->oldPg;
  for(t=0; t<nFinal; t++){
    if( aFinal[t].zName && sqlite3_stricmp(aFinal[t].zName, pRow->zName)==0 ){
      return aFinal[t].iTable;
    }
  }
  if( !fromWorking ){
    for(t=0; t<nWork; t++){
      if( aWork[t].zType && strcmp(aWork[t].zType, "table")==0
       && aWork[t].zName && sqlite3_stricmp(aWork[t].zName, pRow->zName)==0 ){
        return aWork[t].oldPg;
      }
    }
  }
  return pRow->oldPg;
}

static int stageMasterNamedInFinal(
  struct TableEntry *aFinal,
  int nFinal,
  const char *zName
){
  int i;
  if( !aFinal || !zName ) return 0;
  for(i=0; i<nFinal; i++){
    if( aFinal[i].zName && sqlite3_stricmp(aFinal[i].zName, zName)==0 ) return 1;
  }
  return 0;
}

static int stageMasterPgTaken(
  const Pgno *aPg,
  const u8 *aKeep,
  int n,
  Pgno iPg
){
  int i;
  if( iPg<=1 ) return 1;
  for(i=0; i<n; i++){
    if( aKeep[i] && aPg[i]==iPg ) return 1;
  }
  return 0;
}

static int stageMasterPgUsed(
  const Pgno *aPg,
  const u8 *aKeep,
  int n,
  struct TableEntry *aFinal,
  int nFinal,
  Pgno iPg
){
  int i;
  if( stageMasterPgTaken(aPg, aKeep, n, iPg) ) return 1;
  for(i=0; i<nFinal; i++){
    if( aFinal[i].iTable==iPg ) return 1;
  }
  return 0;
}

/* The index entry is unnamed. Two domains can share one number; the copy
** appended from the working side is the later entry. */
static void stageMasterRetargetIndex(
  struct TableEntry *aFinal,
  int nFinal,
  Pgno oldPg,
  Pgno newPg,
  int takeLast
){
  int i;
  int hit = -1;
  for(i=0; i<nFinal; i++){
    if( aFinal[i].zName || aFinal[i].iTable!=oldPg ) continue;
    hit = i;
    if( !takeLast ) break;
  }
  if( hit>=0 ) aFinal[hit].iTable = newPg;
}

static int stageMasterRowNamesObject(
  SchemaCatalogRow *pRow,
  struct TableEntry *aFinal,
  int nFinal
){
  if( !pRow->zType || !pRow->zName ) return 0;
  if( strcmp(pRow->zType, "view")==0 ) return 1;
  if( strcmp(pRow->zType, "table")==0 ){
    return pRow->oldPg==0
        || stageMasterNamedInFinal(aFinal, nFinal, pRow->zName);
  }
  if( strcmp(pRow->zType, "index")==0 ){
    return stageMasterNamedInFinal(aFinal, nFinal, pRow->zTblName);
  }
  return 0;
}

/* Named staging master: touched objects from working, the rest from staged. */
int doltliteBuildNamedStageMasterRoot(
  sqlite3 *db,
  const ProllyHash *pWorkingMaster, u8 workingFlags,
  const ProllyHash *pOldMaster, u8 oldFlags,
  const char **azTouched, int nTouched,
  struct TableEntry *aFinal, int nFinal,
  int bEntrylessFromWorking,
  ProllyHash *pNewRoot,
  char **pzErr
){
  Btree *pBtree;
  struct TableEntry m;
  SchemaCatalogRow *aWork = 0, *aOld = 0;
  int nWork = 0, nOld = 0;
  ProllyHash ignoreRoot;
  u8 ignoreFlags;
  ProllyMutMap mm;
  struct TableEntry masterEntry;
  i64 iRowid = 1;
  int nAll;
  u8 *aKeep = 0;
  Pgno *aPg = 0;
  Pgno iNextPg;
  int i, t, rc;

  if( pzErr ) *pzErr = 0;
  if( !db || db->nDb<=0 || !db->aDb[0].pBt ) return SQLITE_ERROR;
  pBtree = db->aDb[0].pBt;
  memset(pNewRoot, 0, sizeof(*pNewRoot));

  memset(&m, 0, sizeof(m));
  m.iTable = 1;
  m.root = *pWorkingMaster;
  m.flags = workingFlags;
  rc = loadSchemaCatalogRows(pBtree, &m, 1, &aWork, &nWork,
                             &ignoreRoot, &ignoreFlags);
  if( rc!=SQLITE_OK ) return rc;
  if( pOldMaster && !prollyHashIsEmpty(pOldMaster) ){
    m.root = *pOldMaster;
    m.flags = oldFlags;
    rc = loadSchemaCatalogRows(pBtree, &m, 1, &aOld, &nOld,
                               &ignoreRoot, &ignoreFlags);
    if( rc!=SQLITE_OK ){
      freeSchemaCatalogRows(aWork, nWork);
      return rc;
    }
  }

  for(i=0; i<nWork; i++){
    SchemaCatalogRow *pWork = &aWork[i];
    if( !pWork->zType || strcmp(pWork->zType, "index")!=0
     || !pWork->zName || !pWork->zTblName
     || !stageMasterRowEmitted(pWork, 1, azTouched, nTouched,
                                bEntrylessFromWorking)
     || !stageMasterNamedInFinal(aFinal, nFinal, pWork->zTblName) ) continue;
    for(t=0; t<nOld; t++){
      SchemaCatalogRow *pOld = &aOld[t];
      if( !pOld->zType || strcmp(pOld->zType, "index")!=0
       || !pOld->zName || !pOld->zTblName
       || sqlite3_stricmp(pWork->zName, pOld->zName)!=0
       || sqlite3_stricmp(pWork->zTblName, pOld->zTblName)==0
       || !stageMasterRowEmitted(pOld, 0, azTouched, nTouched,
                                  bEntrylessFromWorking)
       || !stageMasterNamedInFinal(aFinal, nFinal, pOld->zTblName) ) continue;
      rc = SQLITE_CONSTRAINT;
      if( pzErr ){
        *pzErr = sqlite3_mprintf(
            "cannot stage index '%s' for table '%s': name conflicts with "
            "table '%s' in staged schema; stage both table changes together",
            pWork->zName, pWork->zTblName, pOld->zTblName);
        if( !*pzErr ) rc = SQLITE_NOMEM;
      }
      freeSchemaCatalogRows(aWork, nWork);
      freeSchemaCatalogRows(aOld, nOld);
      return rc;
    }
  }

  memset(&mm, 0, sizeof(mm));
  rc = prollyMutMapInit(&mm, 1);
  if( rc!=SQLITE_OK ){
    freeSchemaCatalogRows(aWork, nWork);
    freeSchemaCatalogRows(aOld, nOld);
    return rc;
  }
  nAll = nWork + nOld;
  if( nAll>0 ){
    aKeep = sqlite3_malloc(nAll);
    aPg = sqlite3_malloc(nAll * (int)sizeof(Pgno));
    if( !aKeep || !aPg ){
      sqlite3_free(aKeep);
      sqlite3_free(aPg);
      prollyMutMapFree(&mm);
      freeSchemaCatalogRows(aWork, nWork);
      freeSchemaCatalogRows(aOld, nOld);
      return SQLITE_NOMEM;
    }
    memset(aKeep, 0, (size_t)nAll);
    memset(aPg, 0, (size_t)nAll * sizeof(Pgno));
  }
  for(i=0; i<nAll; i++){
    SchemaCatalogRow *pRow = stageMasterRowAt(aWork, nWork, aOld, i);
    int fromWorking = i<nWork;
    if( !stageMasterRowEmitted(pRow, fromWorking, azTouched, nTouched,
                               bEntrylessFromWorking) ){
      continue;
    }
    aKeep[i] = 1;
    if( strcmp(pRow->zType, "table")==0 ){
      aPg[i] = stageMasterTablePg(pRow, fromWorking, aWork, nWork,
                                  aFinal, nFinal);
    }else if( strcmp(pRow->zType, "index")!=0 ){
      aPg[i] = pRow->oldPg;
    }
  }
  /* A reset table adopts the staged number, which can be another object's
  ** root in the HEAD master. Clustered autoindexes follow the table. A real
  ** index keeps its root unless that number was taken, and then the catalog
  ** entry moves with the schema row. */
  iNextPg = 2;
  for(t=0; t<nFinal; t++){
    if( aFinal[t].iTable>=iNextPg ) iNextPg = aFinal[t].iTable + 1;
  }
  for(i=0; i<nAll; i++){
    if( aKeep[i] && aPg[i]>=iNextPg ) iNextPg = aPg[i] + 1;
  }
  for(i=0; i<nAll; i++){
    SchemaCatalogRow *pRow = stageMasterRowAt(aWork, nWork, aOld, i);
    SchemaCatalogRow *pParent;
    int fromWorking;
    int iParent;
    int clustered;
    int taken;
    int selfKept;
    Pgno iPg;
    if( !aKeep[i] || strcmp(pRow->zType, "index")!=0 ) continue;
    fromWorking = i<nWork;
    iParent = -1;
    for(t=0; t<nAll; t++){
      if( !aKeep[t] ) continue;
      pParent = stageMasterRowAt(aWork, nWork, aOld, t);
      if( strcmp(pParent->zType, "table")!=0 || !pParent->zName ) continue;
      if( pRow->zTblName && sqlite3_stricmp(pParent->zName, pRow->zTblName)==0 ){
        iParent = t;
        break;
      }
    }
    clustered = iParent>=0
             && schemaNameIsInternalAutoindex(pRow->zName)
             && stageMasterRowAt(aWork, nWork, aOld, iParent)->oldPg
                ==pRow->oldPg;
    if( clustered ){
      aPg[i] = aPg[iParent];
      continue;
    }
    iPg = pRow->oldPg;
    /* Move this index only when its table is in the catalog being written
    ** and the rootpage is already a table root, or an index of another table
    ** that is also being written. A schema row for a table that was just
    ** removed (the old name of a rename) shares numbers and must not take
    ** the surviving entry with it. */
    selfKept = stageMasterNamedInFinal(aFinal, nFinal, pRow->zTblName);
    taken = 0;
    if( selfKept ){
      for(t=0; t<nAll && !taken; t++){
        SchemaCatalogRow *pOther;
        if( !aKeep[t] || aPg[t]!=iPg ) continue;
        pOther = stageMasterRowAt(aWork, nWork, aOld, t);
        if( !pOther->zType ) continue;
        if( strcmp(pOther->zType, "table")==0 ){
          taken = 1;
        }else if( strcmp(pOther->zType, "index")==0
               && stageMasterNamedInFinal(aFinal, nFinal, pOther->zTblName) ){
          taken = 1;
        }
      }
    }
    if( taken ){
      while( stageMasterPgUsed(aPg, aKeep, nAll, aFinal, nFinal, iNextPg) ){
        iNextPg++;
      }
      stageMasterRetargetIndex(aFinal, nFinal, pRow->oldPg, iNextPg,
                               fromWorking);
      iPg = iNextPg++;
    }
    aPg[i] = iPg;
  }
  /* Tables, views and indexes share one namespace. Staging one side of a
  ** name that moved between objects would write both. */
  for(i=0; i<nWork && rc==SQLITE_OK; i++){
    SchemaCatalogRow *pWork = &aWork[i];
    if( !aKeep[i] || !stageMasterRowNamesObject(pWork, aFinal, nFinal) ){
      continue;
    }
    for(t=nWork; t<nAll; t++){
      SchemaCatalogRow *pOld = &aOld[t-nWork];
      if( !aKeep[t] || !stageMasterRowNamesObject(pOld, aFinal, nFinal)
       || sqlite3_stricmp(pWork->zName, pOld->zName)!=0 ) continue;
      rc = SQLITE_CONSTRAINT;
      if( pzErr ){
        *pzErr = sqlite3_mprintf(
            "cannot stage %s '%s': name conflicts with %s '%s' in staged "
            "schema; stage both changes together",
            pWork->zType, pWork->zName, pOld->zType, pOld->zName);
        if( !*pzErr ) rc = SQLITE_NOMEM;
      }
      break;
    }
  }
  for(i=0; i<nAll && rc==SQLITE_OK; i++){
    SchemaCatalogRow *pRow = stageMasterRowAt(aWork, nWork, aOld, i);
    u8 *pRec;
    int nRec = 0;
    if( !aKeep[i] ) continue;
    pRec = buildSchemaCatalogRecord(pRow->zType, pRow->zName,
                                    pRow->zTblName, aPg[i],
                                    pRow->zSql, &nRec);
    if( !pRec ){
      rc = SQLITE_NOMEM;
      break;
    }
    rc = prollyMutMapInsert(&mm, 0, 0, iRowid++, pRec, nRec);
    sqlite3_free(pRec);
  }
  sqlite3_free(aKeep);
  sqlite3_free(aPg);
  freeSchemaCatalogRows(aWork, nWork);
  freeSchemaCatalogRows(aOld, nOld);
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&mm);
    return rc;
  }

  memset(&masterEntry, 0, sizeof(masterEntry));
  masterEntry.iTable = 1;
  masterEntry.flags = workingFlags;
  rc = applyMutMapToTableRoot(pBtree->pBt, &masterEntry, &mm);
  prollyMutMapFree(&mm);
  if( rc==SQLITE_OK ) *pNewRoot = masterEntry.root;
  return rc;
}

#endif /* DOLTLITE_PROLLY */
