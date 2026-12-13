
#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"

void mergeColDefaultsFree(MergeColDefaults *p){
  int i;
  if( p->apOwned ){
    for(i=0; i<p->nCol; i++) sqlite3_free(p->apOwned[i]);
    sqlite3_free(p->apOwned);
  }
  sqlite3_free(p->aVal);
  sqlite3_free(p->aKnown);
  sqlite3_free(p->aAbsent);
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
    pOut->aAbsent = sqlite3_malloc(nCol);
    if( !pOut->aVal || !pOut->apOwned || !pOut->aAbsent ){
      rc = SQLITE_NOMEM;
      goto done;
    }
    memset(pOut->aAbsent, MERGE_ABSENT_NONE, nCol);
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
    pCol = &pTab->aCol[cid];
    if( (pCol->colFlags & (COLFLAG_PRIMKEY|COLFLAG_GENERATED))==0
     && pCol->iDflt==0 ){
      pOut->aAbsent[cid] = MERGE_ABSENT_NULL;
    }
    if( !zDflt || !zDflt[0] ) continue;
    pDflt = (pCol->iDflt && (pCol->colFlags & COLFLAG_GENERATED)==0)
        ? sqlite3ColumnExpr(pTab, pCol) : 0;
    if( pDflt ){
      rc = sqlite3ValueFromExpr(tmp, pDflt, SQLITE_UTF8, pCol->affinity, &pVal);
      if( rc!=SQLITE_OK ){
        sqlite3ValueFree(pVal);
        goto done;
      }
    }
    if( pVal && (pCol->colFlags & COLFLAG_PRIMKEY)==0 ){
      pOut->aAbsent[cid] = sqlite3_value_type(pVal)==SQLITE_NULL
          ? MERGE_ABSENT_NULL : MERGE_ABSENT_VALUE;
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


/* A relaid record ends where a reader of the merged schema would see the
** same values anyway. nKeyField<0 for an integer-keyed row, which keeps one
** field; otherwise a row left with only its key fields stores no record. */
int mergeTrimAbsentTail(
  const MergeColDefaults *pOurs, const int *aMergedRecord, int nOurs,
  const MergeColDefaults *pTheirs, const int *aMap, int nTheirs,
  const DoltliteSerialValue *aMem, const u8 *aSupplied,
  int nEmit, int nKeyField
){
  int nMin = nKeyField<0 ? 1 : 0;
  while( nEmit>nMin ){
    const DoltliteSerialValue *pDflt = 0;
    int slot = nEmit-1;
    int eAbsent = MERGE_ABSENT_NONE;
    int j;
    for(j=0; j<nOurs && j<pOurs->nCol; j++){
      if( aMergedRecord[j]==slot ){
        eAbsent = pOurs->aAbsent[j];
        pDflt = &pOurs->aVal[j];
        break;
      }
    }
    for(j=0; !pDflt && j<nTheirs && j<pTheirs->nCol; j++){
      if( aMap[j]>=nOurs && aMergedRecord[aMap[j]]==slot ){
        eAbsent = pTheirs->aAbsent[j];
        pDflt = &pTheirs->aVal[j];
      }
    }
    if( eAbsent==MERGE_ABSENT_VALUE ){
      if( !doltliteSerialValuesEqual(&aMem[slot], pDflt) ) break;
    }else if( eAbsent==MERGE_ABSENT_NULL ){
      if( aMem[slot].eType!=SQLITE_NULL || aSupplied[slot] ) break;
    }else{
      break;
    }
    nEmit--;
  }
  if( nKeyField>=0 && nEmit<=nKeyField ) nEmit = 0;
  return nEmit;
}

static const DoltliteSerialValue *mergeAbsentReads(
  const MergeColDefaults *p, int iCol
){
  return p->aAbsent[iCol]==MERGE_ABSENT_VALUE ? &p->aVal[iCol] : 0;
}

/* Whether a record that ends before a column reads differently under the
** two schemas. Columns are paired by name; with bOneSided a column only one
** schema has counts when it reads as a constant there. Only a table dropped
** and created again can change a column's default, so the usual answer
** comes from the text. */
static int mergeDefaultsDisagree(
  const char *zTableA, const char *zSqlA,
  const char *zTableB, const char *zSqlB,
  int bOneSided,
  int *pbDisagree
){
  ParsedColumn *aA = 0, *aB = 0;
  MergeColDefaults dA, dB;
  int nA = 0, nB = 0, bLoad = 0, i, rc;

  memset(&dA, 0, sizeof(dA));
  memset(&dB, 0, sizeof(dB));
  if( !zSqlA || !zSqlB || strcmp(zSqlA, zSqlB)==0 ) return SQLITE_OK;
  rc = parseColumns(zSqlA, &aA, &nA);
  if( rc==SQLITE_OK ) rc = parseColumns(zSqlB, &aB, &nB);
  for(i=0; rc==SQLITE_OK && i<nA && !bLoad; i++){
    int j = parsedColumnIndexByName(aB, nB, aA[i].zName);
    bLoad = j<0 ? bOneSided : !parsedColumnDefinitionsMatch(&aA[i], &aB[j]);
  }
  for(i=0; rc==SQLITE_OK && bOneSided && i<nB && !bLoad; i++){
    bLoad = parsedColumnIndexByName(aA, nA, aB[i].zName)<0;
  }
  if( rc==SQLITE_OK && bLoad ){
    rc = mergeColDefaultsLoad(zSqlA, zTableA, 0, &dA);
    if( rc==SQLITE_OK ) rc = mergeColDefaultsLoad(zSqlB, zTableB, 0, &dB);
  }
  for(i=0; rc==SQLITE_OK && bLoad && i<nA && i<dA.nCol; i++){
    const DoltliteSerialValue *pA = mergeAbsentReads(&dA, i);
    const DoltliteSerialValue *pB = 0;
    int j = parsedColumnIndexByName(aB, nB, aA[i].zName);
    if( j<0 ? !bOneSided : j>=dB.nCol ) continue;
    if( j>=0 ) pB = mergeAbsentReads(&dB, j);
    if( (pA==0)!=(pB==0) || (pA && !doltliteSerialValuesEqual(pA, pB)) ){
      *pbDisagree = 1;
    }
  }
  for(i=0; rc==SQLITE_OK && bLoad && bOneSided && i<nB && i<dB.nCol; i++){
    if( parsedColumnIndexByName(aA, nA, aB[i].zName)<0
     && mergeAbsentReads(&dB, i) ){
      *pbDisagree = 1;
    }
  }
  mergeColDefaultsFree(&dA);
  mergeColDefaultsFree(&dB);
  freeColumns(aA, nA);
  freeColumns(aB, nB);
  return rc;
}

/* Rows left untouched by a schema change still read differently when a
** column that was added or dropped has a constant default. */
int doltliteSchemaDefaultsAlterRows(
  const char *zFromTable, const char *zFromSql,
  const char *zToTable, const char *zToSql, int *pbAlter
){
  *pbAlter = 0;
  return mergeDefaultsDisagree(zFromTable, zFromSql, zToTable, zToSql, 1,
                               pbAlter);
}

/* Store every field that stands for a constant default, through the last
** column that has one. The rows then mean the same under any schema. */
static int mergeExpandRowDefaults(
  sqlite3 *db,
  const char *zTable,
  const char *zSql,
  const ProllyHash *pRoot,
  u8 flags,
  ProllyHash *pOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *cache = doltliteGetCache(db);
  int bIntKey = (flags & PROLLY_NODE_INTKEY)!=0;
  MergeColDefaults d;
  DoltliteColInfo ci;
  DoltliteRecordInfo info;
  DoltliteSerialValue *aMem = 0;
  const DoltliteSerialValue **apDflt = 0;
  int *aRec = 0;
  ProllyMutMap mm;
  ProllyCursor cur;
  int nRec = 0, iLast = -1, mmInit = 0, curInit = 0, ciInit = 0, res = 0;
  int i, rc;

  *pOut = *pRoot;
  memset(&d, 0, sizeof(d));
  memset(&ci, 0, sizeof(ci));
  doltliteRecordInfoInit(&info);
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  rc = mergeColDefaultsLoad(zSql, zTable, 0, &d);
  if( rc!=SQLITE_OK || d.nCol==0 ) goto done;
  aRec = sqlite3_malloc(d.nCol * (int)sizeof(int));
  if( !aRec ){ rc = SQLITE_NOMEM; goto done; }
  rc = mergeRecordLayoutLoad(zSql, zTable, d.nCol, aRec, &nRec, 0,
                             bIntKey ? 0 : &ci);
  if( rc!=SQLITE_OK ) goto done;
  ciInit = !bIntKey;
  if( nRec<=0 ) goto done;
  aMem = sqlite3_malloc64((sqlite3_uint64)nRec * sizeof(*aMem));
  apDflt = sqlite3_malloc64((sqlite3_uint64)nRec * sizeof(*apDflt));
  if( !aMem || !apDflt ){ rc = SQLITE_NOMEM; goto done; }
  memset((void*)apDflt, 0, (size_t)nRec * sizeof(*apDflt));
  for(i=0; i<d.nCol; i++){
    if( aRec[i]<0 || aRec[i]>=nRec || !mergeAbsentReads(&d, i) ) continue;
    apDflt[aRec[i]] = &d.aVal[i];
    if( aRec[i]>iLast ) iLast = aRec[i];
  }
  if( iLast<0 ) goto done;

  rc = prollyMutMapInit(&mm, (u8)bIntKey);
  if( rc!=SQLITE_OK ) goto done;
  mmInit = 1;
  prollyCursorInit(&cur, cs, cache, pRoot, flags);
  curInit = 1;
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0, *pKey = 0;
    u8 *pKeyRec = 0, *pNew = 0;
    int nVal = 0, nKey = 0, nNew = 0;
    i64 intKey = 0;

    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ) break;
    if( bIntKey ){
      intKey = prollyCursorIntKey(&cur);
    }else{
      prollyCursorKey(&cur, &pKey, &nKey);
      if( nVal==0 ){
        rc = doltliteRecordFromClusteredKeyCols(db, &ci, pKey, nKey,
                                                &pKeyRec, &nVal);
        if( rc!=SQLITE_OK ) break;
        pVal = pKeyRec;
      }
    }
    doltliteParseRecord(pVal, nVal, &info);
    if( info.nField<=iLast ){
      for(i=0; i<=iLast && rc==SQLITE_OK; i++){
        memset(&aMem[i], 0, sizeof(aMem[i]));
        aMem[i].eType = SQLITE_NULL;
        if( i<info.nField ){
          rc = doltliteSerialValueFromField(pVal, nVal, &info, i, &aMem[i]);
        }else if( apDflt[i] ){
          aMem[i] = *apDflt[i];
        }
      }
      if( rc==SQLITE_OK ){
        pNew = doltliteBuildRecord(aMem, iLast+1, &nNew);
        rc = pNew ? prollyMutMapInsert(&mm, pKey, nKey, intKey, pNew, nNew)
                  : SQLITE_NOMEM;
      }
    }
    sqlite3_free(pNew);
    sqlite3_free(pKeyRec);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  if( rc==SQLITE_OK && !prollyMutMapIsEmpty(&mm) ){
    ProllyMutator mut;
    memset(&mut, 0, sizeof(mut));
    mut.pStore = cs;
    mut.pCache = cache;
    memcpy(&mut.oldRoot, pRoot, sizeof(ProllyHash));
    mut.pEdits = &mm;
    mut.flags = flags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) *pOut = mut.newRoot;
  }

done:
  if( curInit ) prollyCursorClose(&cur);
  if( mmInit ) prollyMutMapFree(&mm);
  if( ciInit ) doltliteFreeColInfo(&ci);
  doltliteRecordInfoClear(&info);
  mergeColDefaultsFree(&d);
  sqlite3_free(aRec);
  sqlite3_free(aMem);
  sqlite3_free((void*)apDflt);
  return rc;
}

/* Rows that end before a column stand for that column's default, so they
** cannot be compared across schemas that give the column different
** defaults. When the three sides of a table disagree that way, merge
** expanded copies of their rows instead; mergeDefaultsRestoreSides() puts
** back what the merge did not rewrite. */
int mergeDefaultsExpandSides(
  MergeCatalogCtx *c,
  int iOurs,
  const char *zName,
  struct TableEntry *pAnc,
  struct TableEntry *pTheirs,
  MergeDefaultsExpand *p
){
  struct TableEntry *pOurs = &c->aOurs[iOurs];
  const char *zAncName = pAnc->zName ? pAnc->zName : zName;
  const char *zTheirsName = pTheirs->zName ? pTheirs->zName : zName;
  SchemaEntry *aOrig = 0, *pO, *pA, *pT;
  int nOrig = 0, bDisagree = 0, rc;

  memset(p, 0, sizeof(*p));
  if( !zName
   || (prollyHashCompare(&pOurs->schemaHash, &pAnc->schemaHash)==0
    && prollyHashCompare(&pTheirs->schemaHash, &pAnc->schemaHash)==0) ){
    return SQLITE_OK;
  }
  rc = loadSchemaFromCatalog(c->db, doltliteGetChunkStore(c->db),
      doltliteGetCache(c->db), c->pCatOurs, &aOrig, &nOrig);
  if( rc!=SQLITE_OK ) return rc;
  pO = findSchemaEntry(aOrig, nOrig, zName);
  pA = findSchemaEntry(c->aAncSchema, c->nAncSchema, zAncName);
  pT = findSchemaEntry(c->aTheirsSchema, c->nTheirsSchema, zTheirsName);
  if( pO && pA && pT && pO->zSql && pA->zSql && pT->zSql ){
    rc = mergeDefaultsDisagree(zName, pO->zSql, zAncName, pA->zSql, 0,
                               &bDisagree);
    if( rc==SQLITE_OK && !bDisagree ){
      rc = mergeDefaultsDisagree(zTheirsName, pT->zSql, zAncName, pA->zSql,
                                 0, &bDisagree);
    }
    if( rc==SQLITE_OK && !bDisagree ){
      rc = mergeDefaultsDisagree(zName, pO->zSql, zTheirsName, pT->zSql,
                                 0, &bDisagree);
    }
  }
  if( rc==SQLITE_OK && bDisagree ){
    p->origOurs = pOurs->root;
    p->origAnc = pAnc->root;
    p->origTheirs = pTheirs->root;
    rc = mergeExpandRowDefaults(c->db, zName, pO->zSql, &p->origOurs,
                                pOurs->flags, &p->expOurs);
    if( rc==SQLITE_OK ){
      rc = mergeExpandRowDefaults(c->db, zTheirsName, pT->zSql,
                                  &p->origTheirs, pTheirs->flags,
                                  &p->expTheirs);
    }
    if( rc==SQLITE_OK ){
      ProllyHash expAnc;
      rc = mergeExpandRowDefaults(c->db, zAncName, pA->zSql, &p->origAnc,
                                  pAnc->flags, &expAnc);
      if( rc==SQLITE_OK ){
        pOurs->root = p->expOurs;
        pTheirs->root = p->expTheirs;
        pAnc->root = expAnc;
        p->nMergedBefore = *c->pnMerged;
        p->bActive = 1;
        c->bDefaultsExpanded = 1;
      }
    }
  }
  freeSchemaEntries(aOrig, nOrig);
  return rc;
}

void mergeDefaultsRestoreSides(
  MergeCatalogCtx *c,
  int iOurs,
  struct TableEntry *pAnc,
  struct TableEntry *pTheirs,
  MergeDefaultsExpand *p
){
  struct TableEntry *pOurs = &c->aOurs[iOurs];
  int i;
  if( !p->bActive ) return;
  pOurs->root = p->origOurs;
  pAnc->root = p->origAnc;
  pTheirs->root = p->origTheirs;
  c->bDefaultsExpanded = 0;
  /* A side taken whole, while the other left the schema alone, is already
  ** stored the way the merged schema stores it. */
  for(i=p->nMergedBefore; i<*c->pnMerged; i++){
    struct TableEntry *pM = &c->aMerged[i];
    if( prollyHashCompare(&pM->root, &p->expOurs)==0
     && prollyHashCompare(&pTheirs->schemaHash, &pAnc->schemaHash)==0 ){
      pM->root = p->origOurs;
    }else if( prollyHashCompare(&pM->root, &p->expTheirs)==0
     && prollyHashCompare(&pOurs->schemaHash, &pAnc->schemaHash)==0 ){
      pM->root = p->origTheirs;
    }
  }
}

#endif /* DOLTLITE_PROLLY */
