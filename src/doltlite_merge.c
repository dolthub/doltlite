#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"

/* Rewrite theirs' records into merged column order so cell-level merge
** reads added columns at the right ordinal. Missing fields take declared
** defaults; encoded NULLs stay NULL. */

static int mergeNextSqlTok(const unsigned char **pz, int *pType){
  int n;
  while( **pz ){
    n = sqlite3GetToken(*pz, pType);
    if( n<=0 || *pType==TK_ILLEGAL ) return 0;
    *pz += n;
    if( *pType!=TK_SPACE && *pType!=TK_COMMENT ) return 1;
  }
  return 0;
}

int mergeTriggerIsInsteadOf(const char *zSql){
  const unsigned char *z = (const unsigned char*)zSql;
  int tt = 0;
  if( !z ) return 0;
  if( !mergeNextSqlTok(&z, &tt) || tt!=TK_CREATE ) return 0;
  if( !mergeNextSqlTok(&z, &tt) ) return 0;
  if( tt==TK_TEMP && !mergeNextSqlTok(&z, &tt) ) return 0;
  if( tt!=TK_TRIGGER ) return 0;
  if( !mergeNextSqlTok(&z, &tt) ) return 0;
  if( tt==TK_IF ){
    if( !mergeNextSqlTok(&z, &tt) || tt!=TK_NOT ) return 0;
    if( !mergeNextSqlTok(&z, &tt) || tt!=TK_EXISTS ) return 0;
    if( !mergeNextSqlTok(&z, &tt) ) return 0;
  }
  if( !mergeNextSqlTok(&z, &tt) ) return 0;
  if( tt==TK_DOT ){
    if( !mergeNextSqlTok(&z, &tt) ) return 0;
    if( !mergeNextSqlTok(&z, &tt) ) return 0;
  }
  return tt==TK_INSTEAD;
}

static int serializeMergedCatalog(
  sqlite3 *db,
  struct TableEntry *aMerged,
  int nMerged,
  SchemaEntry *aFallbackSchema,
  int nFallbackSchema,
  ProllyHash *pOutHash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 *buf = 0;
  int nBuf = 0;
  int rc;

  rc = doltliteSerializeCatalogEntriesWithFallbackSchema(
      db, aMerged, nMerged, aFallbackSchema, nFallbackSchema, 0, &buf, &nBuf);
  if( rc!=SQLITE_OK ) return rc;

  rc = chunkStorePut(cs, buf, nBuf, pOutHash);
  sqlite3_free(buf);
  return rc;
}

void freeConflictRows(DoltliteConflictRow *aRows, int nRows){
  int i;
  for(i=0; i<nRows; i++){
    doltliteConflictRowFree(&aRows[i]);
  }
  sqlite3_free(aRows);
}

void freeAddedColumns(char **azCols, int nCols){
  int i;
  for(i=0; i<nCols; i++) sqlite3_free(azCols[i]);
  sqlite3_free(azCols);
}

int appendConflictTable(
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  const char *zName,
  int nConflicts,
  DoltliteConflictRow *aConflictRows
){
  MergeConflictTable *aNew;
  aNew = sqlite3_realloc(*ppConflictTables,
    (*pnConflictTables+1)*(int)sizeof(MergeConflictTable));
  if( !aNew ){
    freeConflictRows(aConflictRows, nConflicts);
    return SQLITE_NOMEM;
  }
  *ppConflictTables = aNew;
  aNew[*pnConflictTables].zName = sqlite3_mprintf("%s", zName);
  if( !aNew[*pnConflictTables].zName ){
    freeConflictRows(aConflictRows, nConflicts);
    return SQLITE_NOMEM;
  }
  aNew[*pnConflictTables].nConflicts = nConflicts;
  aNew[*pnConflictTables].aRows = aConflictRows;
  aNew[*pnConflictTables].azSchemaObjects = 0;
  aNew[*pnConflictTables].aSchemaObjectMasks = 0;
  aNew[*pnConflictTables].nSchemaObjects = 0;
  (*pnConflictTables)++;
  return SQLITE_OK;
}

static int appendSchemaConflictKind(
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  const char *zTable,
  const char *zObject,
  u8 kind,
  int *pAddedTable
){
  MergeConflictTable *pTable = 0;
  char **azNew;
  u8 *aNewMask;
  int i, rc;

  *pAddedTable = 0;
  for(i=0; i<*pnConflictTables; i++){
    if( (*ppConflictTables)[i].nConflicts==0
     && (*ppConflictTables)[i].zName
     && sqlite3_stricmp((*ppConflictTables)[i].zName, zTable)==0 ){
      pTable = &(*ppConflictTables)[i];
      break;
    }
  }
  if( !pTable ){
    rc = appendConflictTable(ppConflictTables, pnConflictTables,
                             zTable, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
    pTable = &(*ppConflictTables)[*pnConflictTables-1];
    *pAddedTable = 1;
  }

  for(i=0; i<pTable->nSchemaObjects; i++){
    if( sqlite3_stricmp(pTable->azSchemaObjects[i], zObject)==0 ){
      if( pTable->aSchemaObjectMasks ) pTable->aSchemaObjectMasks[i] |= kind;
      return SQLITE_OK;
    }
  }
  azNew = sqlite3_realloc(pTable->azSchemaObjects,
      (pTable->nSchemaObjects+1)*(int)sizeof(char*));
  if( !azNew ) return SQLITE_NOMEM;
  pTable->azSchemaObjects = azNew;
  aNewMask = sqlite3_realloc(pTable->aSchemaObjectMasks,
      (pTable->nSchemaObjects+1)*(int)sizeof(u8));
  if( !aNewMask ) return SQLITE_NOMEM;
  pTable->aSchemaObjectMasks = aNewMask;
  azNew[pTable->nSchemaObjects] = sqlite3_mprintf("%s", zObject);
  if( !azNew[pTable->nSchemaObjects] ) return SQLITE_NOMEM;
  aNewMask[pTable->nSchemaObjects] = kind;
  pTable->nSchemaObjects++;
  return SQLITE_OK;
}

int appendSchemaConflict(
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  const char *zTable,
  const char *zObject,
  int *pAddedTable
){
  return appendSchemaConflictKind(ppConflictTables, pnConflictTables,
      zTable, zObject, MERGE_SCHEMA_CONFLICT_NONTRIGGER, pAddedTable);
}

static int hasSchemaConflictObjectKind(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zObject,
  u8 kind
){
  int i, j;
  if( !zObject ) return 0;
  for(i=0; i<nConflictTables; i++){
    for(j=0; j<aConflictTables[i].nSchemaObjects; j++){
      if( sqlite3_stricmp(aConflictTables[i].azSchemaObjects[j], zObject)==0
       && (!aConflictTables[i].aSchemaObjectMasks
           || (aConflictTables[i].aSchemaObjectMasks[j] & kind)!=0) ){
        return 1;
      }
    }
  }
  return 0;
}

int hasSchemaConflictObject(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zObject
){
  return hasSchemaConflictObjectKind(aConflictTables, nConflictTables,
      zObject, MERGE_SCHEMA_CONFLICT_NONTRIGGER);
}

int hasTriggerSchemaConflict(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zTrigger
){
  return hasSchemaConflictObjectKind(aConflictTables, nConflictTables,
      zTrigger, MERGE_SCHEMA_CONFLICT_TRIGGER);
}

int hasSchemaConflictTable(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zTable
){
  int i, j;
  if( !zTable ) return 0;
  for(i=0; i<nConflictTables; i++){
    if( aConflictTables[i].nSchemaObjects>0
     && aConflictTables[i].zName
     && sqlite3_stricmp(aConflictTables[i].zName, zTable)==0 ){
      for(j=0; j<aConflictTables[i].nSchemaObjects; j++){
        if( !aConflictTables[i].aSchemaObjectMasks
         || (aConflictTables[i].aSchemaObjectMasks[j]
             & MERGE_SCHEMA_CONFLICT_NONTRIGGER)!=0 ){
          return 1;
        }
      }
    }
  }
  return 0;
}

int hasAnySchemaConflict(
  MergeConflictTable *aConflictTables,
  int nConflictTables
){
  int i;
  for(i=0; i<nConflictTables; i++){
    if( aConflictTables[i].nSchemaObjects>0 ) return 1;
  }
  return 0;
}

static int mergeSchemaObjectIsViewOrTrigger(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zName
){
  SchemaEntry *aSide[3];
  SchemaEntry *pTB, *pTO, *pTT;
  int k, eType = 0;
  if( !zName ) return 0;
  aSide[0] = findSchemaEntry(aAnc, nAnc, zName);
  aSide[1] = findSchemaEntry(aOurs, nOurs, zName);
  aSide[2] = findSchemaEntry(aTheirs, nTheirs, zName);
  for(k=0; k<3; k++){
    if( !aSide[k] ) continue;
    if( aSide[k]->zType && strcmp(aSide[k]->zType, "view")==0 ){
      eType = 1;
    }else{
      eType = -1;
      break;
    }
  }
  if( eType==1 ) return 1;
  pTB = findSchemaEntryByType(aAnc, nAnc, "trigger", zName);
  pTO = findSchemaEntryByType(aOurs, nOurs, "trigger", zName);
  pTT = findSchemaEntryByType(aTheirs, nTheirs, "trigger", zName);
  if( pTB || pTO || pTT ){
    if( eType==0 ) return 1;
    if( !doltliteSchemaEntriesSame(pTO, pTT)
     && !doltliteSchemaEntriesSame(pTB, pTO)
     && !doltliteSchemaEntriesSame(pTB, pTT)
     && doltliteSchemaEntriesSame(aSide[1], aSide[2]) ){
      return 1;
    }
  }
  return 0;
}

static int hasAnyTableSchemaConflict(
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs
){
  int i;
  for(i=0; i<nConflictTables; i++){
    if( aConflictTables[i].nSchemaObjects>0
     && !mergeSchemaObjectIsViewOrTrigger(
            aAnc, nAnc, aOurs, nOurs, aTheirs, nTheirs,
            aConflictTables[i].zName) ){
      return 1;
    }
  }
  return 0;
}

int mergeShadowHasVtabSchemaConflict(
  sqlite3 *db,
  SchemaEntry *aSchema,
  int nSchema,
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zShadow
){
  int i;
  if( !db || !zShadow ) return 0;
  for(i=0; i<nSchema; i++){
    if( doltliteVtabShadowNameMatch(db, &aSchema[i], zShadow)
     && hasSchemaConflictObject(aConflictTables, nConflictTables,
                                aSchema[i].zName) ){
      return 1;
    }
  }
  return 0;
}

static int mergeIsAuxSchemaEntry(const SchemaEntry *p){
  if( !p || !p->zType ) return 0;
  return strcmp(p->zType, "view")==0
      || strcmp(p->zType, "trigger")==0
      || doltliteSchemaEntryIsVtab(p);
}

static int mergeAuxSchemaSame(const SchemaEntry *pA, const SchemaEntry *pB){
  const char *zAType;
  const char *zBType;
  const char *zASql;
  const char *zBSql;
  const char *zATbl;
  const char *zBTbl;
  if( !pA || !pB ) return 0;
  zAType = pA->zType ? pA->zType : "";
  zBType = pB->zType ? pB->zType : "";
  zASql = pA->zSql ? pA->zSql : "";
  zBSql = pB->zSql ? pB->zSql : "";
  zATbl = pA->zTblName ? pA->zTblName : "";
  zBTbl = pB->zTblName ? pB->zTblName : "";
  return strcmp(zAType, zBType)==0
      && (pA->iRootpage==0)==(pB->iRootpage==0)
      && strcmp(zASql, zBSql)==0
      && sqlite3_stricmp(zATbl, zBTbl)==0;
}

static int mergeVtabAnyShadowChanged(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aSide, int nSide
){
  int i;
  if( !doltliteSchemaEntryIsVtab(pVtab) ) return 0;
  for(i=0; i<nSide; i++){
    struct TableEntry *pAnc;
    if( aSide[i].iTable<=1 || !aSide[i].zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pVtab, aSide[i].zName) ) continue;
    pAnc = doltliteFindTableByNameNoCase(aAnc, nAnc, aSide[i].zName);
    if( !pAnc
     || prollyHashCompare(&aSide[i].root, &pAnc->root)!=0
     || prollyHashCompare(&aSide[i].schemaHash, &pAnc->schemaHash)!=0 ){
      return 1;
    }
  }
  for(i=0; i<nAnc; i++){
    if( aAnc[i].iTable<=1 || !aAnc[i].zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pVtab, aAnc[i].zName) ) continue;
    if( !doltliteFindTableByNameNoCase(aSide, nSide, aAnc[i].zName) ) return 1;
  }
  return 0;
}

static int mergeRegularTableDataChanged(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aSide, int nSide,
  const char *zName
){
  struct TableEntry *pAnc = doltliteFindTableByNameNoCase(aAnc, nAnc, zName);
  struct TableEntry *pSide = doltliteFindTableByNameNoCase(aSide, nSide, zName);
  if( !pAnc || !pSide ) return 0;
  return prollyHashCompare(&pSide->root, &pAnc->root)!=0
      || prollyHashCompare(&pSide->schemaHash, &pAnc->schemaHash)!=0;
}

/* Views, triggers, and virtual tables are catalog-only; competing defs
** (including table-vs-vtab collisions and vtab delete/modify) are schema
** conflicts. */
int mergeNoteAuxSchemaConflicts(MergePass1Ctx *c){
  int side, i, rc;

  for(side=0; side<2; side++){
    SchemaEntry *a = side==0 ? c->aOursSchema : c->aTheirsSchema;
    int n = side==0 ? c->nOursSchema : c->nTheirsSchema;
    for(i=0; i<n; i++){
      SchemaEntry *pAnc;
      SchemaEntry *pOurs;
      SchemaEntry *pTheirs;
      const char *zName = a[i].zName;
      const char *zType = a[i].zType;
      int oursChanged;
      int theirsChanged;
      int added = 0;
      if( !mergeIsAuxSchemaEntry(&a[i]) || !zName ) continue;
      pOurs = findSchemaEntryInNamespace(c->aOursSchema, c->nOursSchema,
                                         zType, zName);
      if( side==1 && mergeIsAuxSchemaEntry(pOurs) ){
        continue;
      }
      pAnc = findSchemaEntryInNamespace(c->aAncSchema, c->nAncSchema,
                                        zType, zName);
      pTheirs = findSchemaEntryInNamespace(c->aTheirsSchema, c->nTheirsSchema,
                                           zType, zName);
      if( !pOurs && !pTheirs ) continue;
      if( pOurs && pTheirs && mergeAuxSchemaSame(pOurs, pTheirs) ){
        continue;
      }
      oursChanged = schemaEntryChangedByType(
          c->aAncSchema, c->nAncSchema, c->aOursSchema, c->nOursSchema,
          zType, zName);
      theirsChanged = schemaEntryChangedByType(
          c->aAncSchema, c->nAncSchema, c->aTheirsSchema, c->nTheirsSchema,
          zType, zName);
      if( !oursChanged && pAnc && pOurs ){
        if( doltliteSchemaEntryIsVtab(pAnc) ){
          oursChanged = mergeVtabAnyShadowChanged(
              c->db, pAnc, c->aAnc, c->nAnc, c->aOurs, c->nOurs);
        }else if( !mergeIsAuxSchemaEntry(pAnc)
               && !mergeIsAuxSchemaEntry(pOurs) ){
          oursChanged = mergeRegularTableDataChanged(
              c->aAnc, c->nAnc, c->aOurs, c->nOurs, zName);
        }
      }
      if( !theirsChanged && pAnc && pTheirs ){
        if( doltliteSchemaEntryIsVtab(pAnc) ){
          theirsChanged = mergeVtabAnyShadowChanged(
              c->db, pAnc, c->aAnc, c->nAnc, c->aTheirs, c->nTheirs);
        }else if( !mergeIsAuxSchemaEntry(pAnc)
               && !mergeIsAuxSchemaEntry(pTheirs) ){
          theirsChanged = mergeRegularTableDataChanged(
              c->aAnc, c->nAnc, c->aTheirs, c->nTheirs, zName);
        }
      }
      if( !oursChanged || !theirsChanged ) continue;
      rc = appendSchemaConflictKind(c->ppConflictTables, c->pnConflictTables,
          zName, zName,
          (zType && strcmp(zType, "trigger")==0)
              ? MERGE_SCHEMA_CONFLICT_TRIGGER
              : MERGE_SCHEMA_CONFLICT_NONTRIGGER,
          &added);
      if( rc!=SQLITE_OK ) return rc;
      if( added ) (*c->pTotalConflicts)++;
    }
  }
  return SQLITE_OK;
}

int mergePromoteMasterSchemaConflicts(
  struct TableEntry *aAnc, int nAnc,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  int *pTotalConflicts
){
  int i, rc = SQLITE_OK;
  for(i=0; i<nAnc && rc==SQLITE_OK; i++){
    const char *zName = aAnc[i].zName;
    int bUnion = 0;
    int added = 0;
    if( !zName || aAnc[i].iTable<=1 ) continue;
    if( !schemaEntryChangedByName(aAncSchema, nAncSchema,
                                  aOursSchema, nOursSchema, zName)
     || !schemaEntryChangedByName(aAncSchema, nAncSchema,
                                  aTheirsSchema, nTheirsSchema, zName) ){
      continue;
    }
    if( hasSchemaConflictObject(*ppConflictTables, *pnConflictTables, zName) ){
      continue;
    }
    rc = schemaTableChecksUnified(
        aAncSchema, nAncSchema, aOursSchema, nOursSchema,
        aTheirsSchema, nTheirsSchema, zName, &bUnion);
    if( rc!=SQLITE_OK || bUnion ) continue;
    rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                              zName, zName, &added);
    if( rc==SQLITE_OK && added ) (*pTotalConflicts)++;
  }
  return rc;
}



static int mergeIndexColListSame(const char *zA, const char *zB){
  if( !zA || !zB ) return zA==zB;
  while( *zA && *zB ){
    while( *zA=='"' || *zA=='\'' || *zA=='`' || *zA=='[' || *zA==']'
        || *zA==' ' || *zA=='\t' ){
      zA++;
    }
    while( *zB=='"' || *zB=='\'' || *zB=='`' || *zB=='[' || *zB==']'
        || *zB==' ' || *zB=='\t' ){
      zB++;
    }
    if( sqlite3UpperToLower[(u8)*zA]!=sqlite3UpperToLower[(u8)*zB] ){
      return 0;
    }
    if( *zA==0 ) return 1;
    zA++;
    zB++;
  }
  while( *zA=='"' || *zA=='\'' || *zA=='`' || *zA=='[' || *zA==']'
      || *zA==' ' || *zA=='\t' ){
    zA++;
  }
  while( *zB=='"' || *zB=='\'' || *zB=='`' || *zB=='[' || *zB==']'
      || *zB==' ' || *zB=='\t' ){
    zB++;
  }
  return *zA==0 && *zB==0;
}

static const char *mergeFindIndexColList(const char *zSql){
  const unsigned char *z = (const unsigned char*)zSql;
  int tt = 0;
  if( !z ) return 0;
  while( *z ){
    int n = sqlite3GetToken(z, &tt);
    if( n<=0 || tt==TK_ILLEGAL ) return 0;
    if( tt==TK_LP ) return (const char*)z;
    z += n;
  }
  return 0;
}

int mergeIndexFollowsDualRename(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const SchemaEntry *pAnc,
  const SchemaEntry *pOurs,
  const SchemaEntry *pTheirs
){
  const char *zAncBody;
  const char *zOursBody;
  const char *zTheirsBody;
  SchemaEntry *pAncTable;
  SchemaEntry *pOursTable;
  SchemaEntry *pTheirsTable;
  if( !pAnc || !pOurs || !pTheirs || !pAnc->zTblName
   || !pOurs->zTblName || !pTheirs->zTblName ){
    return 0;
  }
  if( sqlite3_stricmp(pAnc->zTblName, pOurs->zTblName)==0
   || sqlite3_stricmp(pAnc->zTblName, pTheirs->zTblName)==0
   || sqlite3_stricmp(pOurs->zTblName, pTheirs->zTblName)==0 ){
    return 0;
  }
  pAncTable = findSchemaEntry(aAnc, nAnc, pAnc->zTblName);
  pOursTable = findSchemaEntry(aOurs, nOurs, pOurs->zTblName);
  pTheirsTable = findSchemaEntry(aTheirs, nTheirs, pTheirs->zTblName);
  zAncBody = mergeFindIndexColList(pAnc->zSql);
  zOursBody = mergeFindIndexColList(pOurs->zSql);
  zTheirsBody = mergeFindIndexColList(pTheirs->zSql);
  if( !pAncTable || !pAncTable->zType || strcmp(pAncTable->zType, "table")!=0
   || !pOursTable || !pOursTable->zType || strcmp(pOursTable->zType, "table")!=0
   || !pTheirsTable || !pTheirsTable->zType
   || strcmp(pTheirsTable->zType, "table")!=0
   || findSchemaEntry(aAnc, nAnc, pOurs->zTblName)
   || findSchemaEntry(aAnc, nAnc, pTheirs->zTblName) ){
    return 0;
  }
  if( zAncBody && zOursBody && zTheirsBody
   && mergeIndexColListSame(zAncBody, zOursBody)
   && mergeIndexColListSame(zAncBody, zTheirsBody) ){
    return 1;
  }
  return zAncBody==0 && zOursBody==0 && zTheirsBody==0;
}

static int preDetectIndexSchemaConflicts(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  int *pTotalConflicts
){
  int side, i, j, rc;
  for(side=0; side<3; side++){
    SchemaEntry *a = side==0 ? aAnc : (side==1 ? aOurs : aTheirs);
    int n = side==0 ? nAnc : (side==1 ? nOurs : nTheirs);
    for(i=0; i<n; i++){
      SchemaEntry *pAnc;
      SchemaEntry *pOurs;
      SchemaEntry *pTheirs;
      SchemaEntry *pAncTable;
      SchemaEntry *pOursTable;
      SchemaEntry *pTheirsTable;
      SchemaEntry *pRenamedTable;
      const char *zTable;
      int oursChanged;
      int theirsChanged;
      int seen = 0;
      int addedSchemaTable = 0;
      if( !a[i].zType || strcmp(a[i].zType, "index")!=0
       || !a[i].zName || !a[i].zSql ){
        continue;
      }
      for(j=0; j<i; j++){
        if( a[j].zType && strcmp(a[j].zType, "index")==0
         && a[j].zName
         && sqlite3_stricmp(a[j].zName, a[i].zName)==0 ){
          seen = 1;
          break;
        }
      }
      if( seen ) continue;
      pAnc = findSchemaEntry(aAnc, nAnc, a[i].zName);
      pOurs = findSchemaEntry(aOurs, nOurs, a[i].zName);
      pTheirs = findSchemaEntry(aTheirs, nTheirs, a[i].zName);
      oursChanged = !doltliteSchemaEntriesSame(pAnc, pOurs);
      theirsChanged = !doltliteSchemaEntriesSame(pAnc, pTheirs);
      if( mergeIndexFollowsDualRename(
            aAnc, nAnc, aOurs, nOurs, aTheirs, nTheirs,
            pAnc, pOurs, pTheirs) ){
        continue;
      }
      if( pAnc && pAnc->zTblName && !pOurs
       && pTheirs && pTheirs->zTblName
       && sqlite3_stricmp(pAnc->zTblName, pTheirs->zTblName)!=0 ){
        pAncTable = findSchemaEntry(aAnc, nAnc, pAnc->zTblName);
        pOursTable = findSchemaEntry(aOurs, nOurs, pAnc->zTblName);
        pTheirsTable = findSchemaEntry(aTheirs, nTheirs, pAnc->zTblName);
        pRenamedTable = findSchemaEntry(aTheirs, nTheirs,
                                        pTheirs->zTblName);
        if( pAncTable && pAncTable->zType
         && strcmp(pAncTable->zType, "table")==0
         && pOursTable && !pTheirsTable
         && pRenamedTable && pRenamedTable->zType
         && strcmp(pRenamedTable->zType, "table")==0
         && !findSchemaEntry(aAnc, nAnc, pTheirs->zTblName) ){
          rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                    pAnc->zTblName, pAnc->zTblName,
                                    &addedSchemaTable);
          if( rc!=SQLITE_OK ) return rc;
          if( addedSchemaTable ) (*pTotalConflicts)++;
          rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                    pAnc->zTblName, pTheirs->zTblName,
                                    &addedSchemaTable);
          if( rc!=SQLITE_OK ) return rc;
          rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                    pAnc->zTblName, a[i].zName,
                                    &addedSchemaTable);
          if( rc!=SQLITE_OK ) return rc;
          continue;
        }
      }
      zTable = pOurs && pOurs->zTblName ? pOurs->zTblName
             : (pTheirs && pTheirs->zTblName ? pTheirs->zTblName
             : (pAnc && pAnc->zTblName ? pAnc->zTblName : a[i].zName));
      pAncTable = findSchemaEntry(aAnc, nAnc, zTable);
      pOursTable = findSchemaEntry(aOurs, nOurs, zTable);
      pTheirsTable = findSchemaEntry(aTheirs, nTheirs, zTable);
      if( pAncTable && pAncTable->zType
       && strcmp(pAncTable->zType, "table")==0
       && ((pOursTable && !pTheirsTable && oursChanged)
        || (!pOursTable && pTheirsTable && theirsChanged)) ){
        rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                  zTable, zTable, &addedSchemaTable);
        if( rc!=SQLITE_OK ) return rc;
        if( addedSchemaTable ) (*pTotalConflicts)++;
        rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                  zTable, a[i].zName, &addedSchemaTable);
        if( rc!=SQLITE_OK ) return rc;
        continue;
      }
      if( !oursChanged || !theirsChanged
       || doltliteSchemaEntriesSame(pOurs, pTheirs) ){
        continue;
      }
      /* Dolt keeps the modified index when the other branch drops it. */
      if( pAnc && (!pOurs || !pTheirs) ) continue;
      rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                zTable, a[i].zName, &addedSchemaTable);
      if( rc!=SQLITE_OK ) return rc;
      if( addedSchemaTable ) (*pTotalConflicts)++;
    }
  }
  return SQLITE_OK;
}

int recordSchemaColumnChanges(
  SchemaMergeAction **ppSchemaActions,
  int *pnSchemaActions,
  const char *zName,
  char **azAddCols,
  int nAddCols,
  char **azDropCols,
  int nDropCols,
  char **azRenameCols,
  int nRenameCols
){
  SchemaMergeAction *aNew;
  aNew = sqlite3_realloc(*ppSchemaActions,
    (*pnSchemaActions+1)*(int)sizeof(SchemaMergeAction));
  if( !aNew ) return SQLITE_NOMEM;
  *ppSchemaActions = aNew;
  memset(&aNew[*pnSchemaActions], 0, sizeof(SchemaMergeAction));
  aNew[*pnSchemaActions].zTableName = sqlite3_mprintf("%s", zName);
  if( !aNew[*pnSchemaActions].zTableName ) return SQLITE_NOMEM;
  aNew[*pnSchemaActions].azAddColumns = azAddCols;
  aNew[*pnSchemaActions].nAddColumns = nAddCols;
  aNew[*pnSchemaActions].azDropColumns = azDropCols;
  aNew[*pnSchemaActions].nDropColumns = nDropCols;
  aNew[*pnSchemaActions].azRenameColumns = azRenameCols;
  aNew[*pnSchemaActions].nRenameColumns = nRenameCols;
  (*pnSchemaActions)++;
  return SQLITE_OK;
}

int recordSchemaAddColumns(
  SchemaMergeAction **ppSchemaActions,
  int *pnSchemaActions,
  const char *zName,
  char **azAddCols,
  int nAddCols
){
  return recordSchemaColumnChanges(ppSchemaActions, pnSchemaActions, zName,
                                   azAddCols, nAddCols, 0, 0, 0, 0);
}

int schemaEntryChangedByType(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aSide, int nSide,
  const char *zType,
  const char *zName
){
  SchemaEntry *pAnc = findSchemaEntryInNamespace(aAnc, nAnc, zType, zName);
  SchemaEntry *pSide = findSchemaEntryInNamespace(aSide, nSide, zType, zName);
  if( pAnc==0 && pSide==0 ) return 0;
  if( pAnc==0 || pSide==0 ) return 1;
  if( pAnc->zType && pSide->zType
   && strcmp(pAnc->zType, pSide->zType)!=0 ) return 1;
  if( pAnc->zTblName && pSide->zTblName
   && strcmp(pAnc->zTblName, pSide->zTblName)!=0 ) return 1;
  if( (pAnc->zSql==0) != (pSide->zSql==0) ) return 1;
  if( pAnc->zSql && strcmp(pAnc->zSql, pSide->zSql)!=0 ) return 1;
  return 0;
}

int schemaEntryChangedByName(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aSide, int nSide,
  const char *zName
){
  return schemaEntryChangedByType(aAnc, nAnc, aSide, nSide, 0, zName);
}

static int hasSchemaObject(
  SchemaEntry *aSchema,
  int nSchema,
  const char *zType,
  const char *zName,
  const char *zTblName
){
  int i;
  for(i=0; i<nSchema; i++){
    if( strcmp(aSchema[i].zType ? aSchema[i].zType : "", zType ? zType : "")!=0 ) continue;
    if( sqlite3_stricmp(aSchema[i].zName ? aSchema[i].zName : "", zName ? zName : "")!=0 ) continue;
    if( sqlite3_stricmp(aSchema[i].zTblName ? aSchema[i].zTblName : "",
               zTblName ? zTblName : "")!=0 ) continue;
    return 1;
  }
  return 0;
}

int replayDropsDisjointSchemaObject(
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema
){
  int i;
  for(i=0; i<nAncSchema; i++){
    const char *zType = aAncSchema[i].zType;
    if( !zType ) continue;
    if( strcmp(zType, "table")!=0 && strcmp(zType, "index")!=0 ) continue;
    if( !hasSchemaObject(aTheirsSchema, nTheirsSchema,
                         aAncSchema[i].zType,
                         aAncSchema[i].zName,
                         aAncSchema[i].zTblName) ){
      return 1;
    }
  }
  return 0;
}

SchemaEntry *findSchemaEntryByRootpage(
  SchemaEntry *aSchema,
  int nSchema,
  Pgno iRootpage
){
  SchemaEntry *pOther = 0;
  int i;
  for(i=0; i<nSchema; i++){
    if( aSchema[i].iRootpage!=iRootpage ) continue;
    if( aSchema[i].zType && strcmp(aSchema[i].zType, "table")==0 ){
      return &aSchema[i];
    }
    if( !pOther ) pOther = &aSchema[i];
  }
  return pOther;
}

static int mergeTableSchemaBodiesSame(
  const SchemaEntry *pA,
  const SchemaEntry *pB
){
  const char *zA;
  const char *zB;
  if( !pA || !pA->zType || !pA->zSql
   || !pB || !pB->zType || !pB->zSql
   || strcmp(pA->zType, "table")!=0
   || strcmp(pB->zType, "table")!=0 ){
    return 0;
  }
  zA = strchr(pA->zSql, '(');
  zB = strchr(pB->zSql, '(');
  return zA && zB && strcmp(zA, zB)==0;
}

static int mergeRenameNamesExclusive(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aDropped, int nDropped,
  struct TableEntry *aRenamed, int nRenamed,
  const char *zOld,
  const char *zNew
){
  return !doltliteFindTableByNameNoCase(aRenamed, nRenamed, zOld)
      && !doltliteFindTableByNameNoCase(aAnc, nAnc, zNew)
      && !doltliteFindTableByNameNoCase(aDropped, nDropped, zOld)
      && !doltliteFindTableByNameNoCase(aDropped, nDropped, zNew);
}

int mergeTableRenameOtherDrop(
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aDropped, int nDropped,
  struct TableEntry *aRenamed, int nRenamed,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aRenamedSchema, int nRenamedSchema,
  struct TableEntry *pRenamed,
  const char **pzAncName
){
  struct TableEntry *pAnc;
  SchemaEntry *pAncSe;
  SchemaEntry *pRenamedSe;
  int i;

  if( !pRenamed || !pRenamed->zName || pRenamed->iTable<=1 ) return 0;
  pAnc = doltliteFindTableByNumber(aAnc, nAnc, pRenamed->iTable);
  pAncSe = pAnc ? findSchemaEntryByRootpage(
      aAncSchema, nAncSchema, pAnc->iTable) : 0;
  pRenamedSe = findSchemaEntryByRootpage(
      aRenamedSchema, nRenamedSchema, pRenamed->iTable);
  if( !pRenamedSe || !pRenamedSe->zType
   || strcmp(pRenamedSe->zType, "table")!=0 ) return 0;
  if( !pAnc || !pAnc->zName
   || sqlite3_stricmp(pAnc->zName, pRenamed->zName)==0
   || prollyHashCompare(&pAnc->root, &pRenamed->root)!=0
   || !mergeTableSchemaBodiesSame(pAncSe, pRenamedSe) ){
    pAnc = 0;
    pAncSe = 0;
  }
  if( pAnc && !mergeRenameNamesExclusive(
        aAnc, nAnc, aDropped, nDropped, aRenamed, nRenamed,
        pAnc->zName, pRenamed->zName) ){
    pAnc = 0;
    pAncSe = 0;
  }
  if( !pAnc ){
    for(i=0; i<nRenamedSchema; i++){
      SchemaEntry *pAncIdx;
      SchemaEntry *pCandidate;
      struct TableEntry *pCandidateEntry;
      if( !aRenamedSchema[i].zType || !aRenamedSchema[i].zName
       || !aRenamedSchema[i].zTblName
       || strcmp(aRenamedSchema[i].zType, "index")!=0
       || sqlite3_stricmp(aRenamedSchema[i].zTblName,
                          pRenamed->zName)!=0 ){
        continue;
      }
      pAncIdx = findSchemaEntry(
          aAncSchema, nAncSchema, aRenamedSchema[i].zName);
      if( !pAncIdx || !pAncIdx->zType || !pAncIdx->zTblName
       || strcmp(pAncIdx->zType, "index")!=0
       || sqlite3_stricmp(pAncIdx->zTblName, pRenamed->zName)==0 ){
        continue;
      }
      pCandidate = findSchemaEntry(
          aAncSchema, nAncSchema, pAncIdx->zTblName);
      if( !mergeTableSchemaBodiesSame(pCandidate, pRenamedSe) ){
        continue;
      }
      pCandidateEntry = doltliteFindTableByNameNoCase(
          aAnc, nAnc, pCandidate->zName);
      if( pCandidateEntry
       && mergeRenameNamesExclusive(
            aAnc, nAnc, aDropped, nDropped, aRenamed, nRenamed,
            pCandidate->zName, pRenamed->zName) ){
        pAnc = pCandidateEntry;
        pAncSe = pCandidate;
        break;
      }
    }
  }
  if( !pAnc || !pAncSe ) return 0;
  /* Ancestor name. Row merge sees rename as delete+add, so it cannot
  ** distinguish this from a dual rename. */
  if( pzAncName ) *pzAncName = pAnc->zName;
  return 1;
}

struct TableEntry *findCatalogEntryBySchemaObject(
  struct TableEntry *aCat,
  int nCat,
  SchemaEntry *aSchema,
  int nSchema,
  const char *zType,
  const char *zName,
  const char *zTblName
){
  int i;
  for(i=0; i<nSchema; i++){
    if( strcmp(aSchema[i].zType ? aSchema[i].zType : "", zType ? zType : "")!=0 ) continue;
    if( sqlite3_stricmp(aSchema[i].zName ? aSchema[i].zName : "", zName ? zName : "")!=0 ) continue;
    if( sqlite3_stricmp(aSchema[i].zTblName ? aSchema[i].zTblName : "", zTblName ? zTblName : "")!=0 ) continue;
    return doltliteFindTableByNumber(aCat, nCat, aSchema[i].iRootpage);
  }
  return 0;
}

static int schemaChangesOverlapByName(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs
){
  int i;
  for(i=0; i<nOurs; i++){
    const char *zName = aOurs[i].zName;
    const char *zType = aOurs[i].zType;
    if( !zName ) continue;
    if( schemaEntryChangedByType(aAnc, nAnc, aOurs, nOurs, zType, zName)
     && schemaEntryChangedByType(aAnc, nAnc, aTheirs, nTheirs, zType, zName) ){
      return 1;
    }
  }
  for(i=0; i<nAnc; i++){
    const char *zName = aAnc[i].zName;
    const char *zType = aAnc[i].zType;
    if( !zName ) continue;
    if( findSchemaEntryInNamespace(aOurs, nOurs, zType, zName) ) continue;
    if( schemaEntryChangedByType(aAnc, nAnc, aTheirs, nTheirs, zType, zName) ){
      return 1;
    }
  }
  return 0;
}

static int catalogHasDisjointSchemaChanges(
  sqlite3 *db,
  const ProllyHash *pCatAnc,
  const ProllyHash *pCatOurs,
  const ProllyHash *pCatTheirs
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry *aAncSchema = 0, *aOursSchema = 0, *aTheirsSchema = 0;
  int nAncSchema = 0, nOursSchema = 0, nTheirsSchema = 0;
  int i, rc;
  int sawOursChanged = 0, sawTheirsChanged = 0;
  int result = 0;

  if( !cs || !pCache ) return 0;
  rc = loadSchemaFromCatalog(db, cs, pCache, pCatAnc, &aAncSchema, &nAncSchema);
  if( rc!=SQLITE_OK ) goto done;
  rc = loadSchemaFromCatalog(db, cs, pCache, pCatOurs, &aOursSchema, &nOursSchema);
  if( rc!=SQLITE_OK ) goto done;
  rc = loadSchemaFromCatalog(db, cs, pCache, pCatTheirs, &aTheirsSchema, &nTheirsSchema);
  if( rc!=SQLITE_OK ) goto done;

  for(i=0; i<nOursSchema; i++){
    if( aOursSchema[i].zName
     && schemaEntryChangedByType(aAncSchema, nAncSchema,
                                 aOursSchema, nOursSchema,
                                 aOursSchema[i].zType,
                                 aOursSchema[i].zName) ){
      sawOursChanged = 1;
      break;
    }
  }
  if( !sawOursChanged ){
    for(i=0; i<nAncSchema; i++){
      if( aAncSchema[i].zName
       && !findSchemaEntryInNamespace(aOursSchema, nOursSchema,
                                      aAncSchema[i].zType,
                                      aAncSchema[i].zName) ){
        sawOursChanged = 1;
        break;
      }
    }
  }

  for(i=0; i<nTheirsSchema; i++){
    if( aTheirsSchema[i].zName
     && schemaEntryChangedByType(aAncSchema, nAncSchema,
                                 aTheirsSchema, nTheirsSchema,
                                 aTheirsSchema[i].zType,
                                 aTheirsSchema[i].zName) ){
      sawTheirsChanged = 1;
      break;
    }
  }
  if( !sawTheirsChanged ){
    for(i=0; i<nAncSchema; i++){
      if( aAncSchema[i].zName
       && !findSchemaEntryInNamespace(aTheirsSchema, nTheirsSchema,
                                      aAncSchema[i].zType,
                                      aAncSchema[i].zName) ){
        sawTheirsChanged = 1;
        break;
      }
    }
  }

  if( sawOursChanged && sawTheirsChanged
   && !schemaChangesOverlapByName(aAncSchema, nAncSchema,
                                  aOursSchema, nOursSchema,
                                  aTheirsSchema, nTheirsSchema) ){
    result = 1;
  }
done:
  freeSchemaEntries(aAncSchema, nAncSchema);
  freeSchemaEntries(aOursSchema, nOursSchema);
  freeSchemaEntries(aTheirsSchema, nTheirsSchema);
  return result;
}


int doltliteTableSchemaConflictDetail(
  const char *zAncestorSql,
  const char *zOurSql,
  const char *zTheirSql,
  char **pzDetail
){
  char **azAdd = 0;
  int nAdd = 0;
  int schemaChoice = SCHEMA_MERGE_DEFAULT;
  int resolvedDivergence = 0;
  int i, rc;

  *pzDetail = 0;
  if( !zAncestorSql || !zOurSql || !zTheirSql ) return SQLITE_OK;
  rc = trySchemaColumnMerge(zAncestorSql, zOurSql, zTheirSql,
                            &azAdd, &nAdd, 0, 0, 0, 0, &schemaChoice,
                            &resolvedDivergence, pzDetail);
  for(i=0; i<nAdd; i++) sqlite3_free(azAdd[i]);
  sqlite3_free(azAdd);
  if( rc==SQLITE_ERROR ) return SQLITE_OK;
  return rc;
}


static int schemaEntrySameType(const SchemaEntry *pA, const SchemaEntry *pB){
  return pA && pB && pA->zType && pB->zType && strcmp(pA->zType, pB->zType)==0;
}

static int mergeResolveColumnRenames(
  sqlite3 *db, const char *zName,
  const struct TableEntry *pAnc,
  const struct TableEntry *pOurs,
  const struct TableEntry *pTheirs,
  const char *zAncSql, const char *zOursSql, const char *zTheirsSql,
  int bTheirs,
  char ***pazAdd, int *pnAdd,
  char ***pazDrop, int *pnDrop,
  char ***pazRename, int *pnRename, char **pzErrMsg
){
  ParsedColumn *aAnc = 0, *aOurs = 0, *aTheirs = 0;
  ParsedColumn *aSide, *aSelected;
  int nAnc = 0, nOurs = 0, nTheirs = 0, nSide, nSelected;
  int *aOurMap = 0, *aTheirMap = 0, *aMap;
  int i, j, k, rc;

  if( !pAnc || !pOurs || !pTheirs ) return SQLITE_OK;
  rc = parseColumns(zAncSql, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(zOursSql, &aOurs, &nOurs);
  if( rc==SQLITE_OK ) rc = parseColumns(zTheirsSql, &aTheirs, &nTheirs);
  if( rc!=SQLITE_OK || nAnc==0 || nOurs==0 || nTheirs==0 ) goto done;
  aOurMap = sqlite3_malloc64((u64)nOurs * sizeof(int));
  aTheirMap = sqlite3_malloc64((u64)nTheirs * sizeof(int));
  if( !aOurMap || !aTheirMap ){ rc = SQLITE_NOMEM; goto done; }
  mergeMapColumnsToAncestor(aAnc, nAnc, aOurs, nOurs, aOurMap);
  mergeMapColumnsToAncestor(aAnc, nAnc, aTheirs, nTheirs, aTheirMap);
  rc = mergeMapUnmatchedColumns(db, &pAnc->root, &pOurs->root,
                                pAnc->flags, pOurs->flags,
                                zAncSql, zOursSql, zName, aOurMap, nOurs, pzErrMsg);
  if( rc==SQLITE_OK ){
    rc = mergeMapUnmatchedColumns(db, &pAnc->root, &pTheirs->root,
                                  pAnc->flags, pTheirs->flags,
                                  zAncSql, zTheirsSql, zName, aTheirMap, nTheirs, pzErrMsg);
  }
  if( rc!=SQLITE_OK ){
    if( rc==SQLITE_ERROR && pzErrMsg && *pzErrMsg ) rc = SQLITE_ABORT;
    goto done;
  }
  for(k=0; k<nAnc; k++){
    int iOur = -1, iTheir = -1, ourRen, theirRen;
    for(j=0; j<nOurs; j++){ if( aOurMap[j]==k ){ iOur = j; break; } }
    for(j=0; j<nTheirs; j++){ if( aTheirMap[j]==k ){ iTheir = j; break; } }
    ourRen = iOur>=0 && sqlite3_stricmp(aOurs[iOur].zName, aAnc[k].zName)!=0;
    theirRen = iTheir>=0 && sqlite3_stricmp(aTheirs[iTheir].zName, aAnc[k].zName)!=0;
    if( !ourRen && !theirRen ) continue;
    if( (ourRen && theirRen
         && (sqlite3_stricmp(aOurs[iOur].zName, aTheirs[iTheir].zName)!=0
             || !parsedColumnDefinitionsMatch(&aOurs[iOur], &aTheirs[iTheir])))
     || (ourRen && !theirRen
         && (iTheir<0 || !schemaDefinitionsEquivalent(aAnc[k].zDef, aTheirs[iTheir].zDef)))
     || (theirRen && !ourRen
         && (iOur<0 || !schemaDefinitionsEquivalent(aAnc[k].zDef, aOurs[iOur].zDef))) ){
      if( pzErrMsg ){
        *pzErrMsg = sqlite3_mprintf(
          "column '%s' renamed on one branch and modified on another",
          aAnc[k].zName);
      }
      rc = SQLITE_ERROR;
      goto done;
    }
  }
  aSide = bTheirs ? aOurs : aTheirs;
  nSide = bTheirs ? nOurs : nTheirs;
  aMap = bTheirs ? aOurMap : aTheirMap;
  aSelected = bTheirs ? aTheirs : aOurs;
  nSelected = bTheirs ? nTheirs : nOurs;
  for(i=0; i<nSide; i++){
    char **azNew;
    const char *zOld;
    int kReadd;
    if( aMap[i]<0 ) continue;
    zOld = aAnc[aMap[i]].zName;
    if( parsedColumnIndexByName(aAnc, nAnc, aSide[i].zName)>=0
     || parsedColumnIndexByName(aSelected, nSelected, aSide[i].zName)>=0
     || parsedColumnIndexByName(aSelected, nSelected, zOld)<0 ) continue;
    for(j=0; j<*pnRename; j+=2){
      if( sqlite3_stricmp((*pazRename)[j], zOld)==0 ) break;
    }
    if( j<*pnRename ) continue;
    azNew = sqlite3_realloc64(*pazRename, (u64)(*pnRename+2) * sizeof(char*));
    if( !azNew ){ rc = SQLITE_NOMEM; goto done; }
    *pazRename = azNew;
    azNew[*pnRename] = sqlite3_mprintf("%s", zOld);
    azNew[*pnRename+1] = sqlite3_mprintf("%s", aSide[i].zName);
    *pnRename += 2;
    if( !azNew[*pnRename-2] || !azNew[*pnRename-1] ){
      rc = SQLITE_NOMEM;
      goto done;
    }
    kReadd = parsedColumnIndexByName(aSide, nSide, zOld);
    for(j=0; j<*pnAdd; j++){
      if( strcmp((*pazAdd)[j], aSide[i].zDef)==0 ){
        sqlite3_free((*pazAdd)[j]);
        if( kReadd>=0 ){
          (*pazAdd)[j] = sqlite3_mprintf("%s", aSide[kReadd].zDef);
          if( !(*pazAdd)[j] ){ rc = SQLITE_NOMEM; goto done; }
        }else{
          (*pnAdd)--;
          memmove(*pazAdd+j, *pazAdd+j+1, (size_t)(*pnAdd-j) * sizeof(char*));
        }
        break;
      }
    }
    if( kReadd<0 ){
      for(j=0; j<*pnDrop; j++){
        if( sqlite3_stricmp((*pazDrop)[j], zOld)==0 ){
          sqlite3_free((*pazDrop)[j]);
          (*pnDrop)--;
          memmove(*pazDrop+j, *pazDrop+j+1, (size_t)(*pnDrop-j) * sizeof(char*));
          break;
        }
      }
    }
  }
done:
  sqlite3_free(aOurMap);
  sqlite3_free(aTheirMap);
  freeColumns(aAnc, nAnc);
  freeColumns(aOurs, nOurs);
  freeColumns(aTheirs, nTheirs);
  return rc;
}

int tryResolveSchemaDivergence(
  sqlite3 *db,
  const char *zName,
  const struct TableEntry *pAnc,
  const struct TableEntry *pOurs,
  const struct TableEntry *pTheirs,
  const ProllyHash *pCatAnc,
  const ProllyHash *pCatOurs,
  const ProllyHash *pCatTheirs,
  SchemaMergeAction **ppSchemaActions,
  int *pnSchemaActions,
  int *pSkipRowMerge,
  int *pSchemaChoice,
  char **pzErrMsg
){
  ChunkStore *csLocal;
  ProllyCache *cacheLocal;
  SchemaEntry *aAncSchema = 0;
  SchemaEntry *aOursSchema = 0;
  SchemaEntry *aTheirsSchema = 0;
  int nAncSchema = 0;
  int nOursSchema = 0;
  int nTheirsSchema = 0;
  SchemaEntry *ancSchEntry;
  SchemaEntry *ourSchEntry;
  SchemaEntry *theirSchEntry;
  char **azAddCols = 0;
  int nAddCols = 0;
  char **azDropCols = 0;
  int nDropCols = 0;
  char **azRenameCols = 0;
  int nRenameCols = 0;
  int schemaChoice = SCHEMA_MERGE_DEFAULT;
  int resolvedDivergence = 0;
  char *zSchemaErr = 0;
  int rc;

  *pSkipRowMerge = 0;
  *pSchemaChoice = SCHEMA_MERGE_DEFAULT;
  csLocal = doltliteGetChunkStore(db);
  cacheLocal = doltliteGetCache(db);
  rc = loadSchemaFromCatalog(db, csLocal, cacheLocal, pCatAnc, &aAncSchema, &nAncSchema);
  if( rc==SQLITE_OK ){
    rc = loadSchemaFromCatalog(db, csLocal, cacheLocal, pCatOurs, &aOursSchema, &nOursSchema);
  }
  if( rc==SQLITE_OK ){
    rc = loadSchemaFromCatalog(db, csLocal, cacheLocal, pCatTheirs, &aTheirsSchema, &nTheirsSchema);
  }
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(aAncSchema, nAncSchema);
    freeSchemaEntries(aOursSchema, nOursSchema);
    freeSchemaEntries(aTheirsSchema, nTheirsSchema);
    return rc;
  }

  ancSchEntry = findSchemaEntry(aAncSchema, nAncSchema, zName);
  ourSchEntry = findSchemaEntry(aOursSchema, nOursSchema, zName);
  theirSchEntry = findSchemaEntry(aTheirsSchema, nTheirsSchema, zName);
  /* Rootpages are per-branch numbering, so only fall back to one when the
  ** name no longer finds an object of the same type. */
  if( ourSchEntry && ourSchEntry->iRootpage ){
    if( !schemaEntrySameType(ancSchEntry, ourSchEntry) ){
      ancSchEntry = findSchemaEntryByRootpage(
          aAncSchema, nAncSchema, ourSchEntry->iRootpage);
    }
    if( !schemaEntrySameType(theirSchEntry, ourSchEntry) ){
      theirSchEntry = findSchemaEntryByRootpage(
          aTheirsSchema, nTheirsSchema, ourSchEntry->iRootpage);
    }
  }

  if( ancSchEntry && ancSchEntry->zSql
   && ourSchEntry && ourSchEntry->zSql
   && theirSchEntry && theirSchEntry->zSql ){
    rc = trySchemaColumnMerge(
      ancSchEntry->zSql, ourSchEntry->zSql, theirSchEntry->zSql,
      &azAddCols, &nAddCols, &azDropCols, &nDropCols,
      &azRenameCols, &nRenameCols, &schemaChoice,
      &resolvedDivergence, &zSchemaErr);
    if( rc==SQLITE_OK
     && ourSchEntry->zType && strcmp(ourSchEntry->zType, "table")==0 ){
      int bTheirs = schemaChoice==SCHEMA_MERGE_THEIRS;
      rc = mergeResolveColumnRenames(db, zName, pAnc, pOurs, pTheirs,
          ancSchEntry->zSql, ourSchEntry->zSql, theirSchEntry->zSql, bTheirs,
          &azAddCols, &nAddCols, &azDropCols, &nDropCols,
          &azRenameCols, &nRenameCols, &zSchemaErr);
    }
  }else{
    rc = SQLITE_ERROR;
    zSchemaErr = sqlite3_mprintf("cannot load schemas for merge");
  }

  freeSchemaEntries(aAncSchema, nAncSchema);
  freeSchemaEntries(aOursSchema, nOursSchema);
  freeSchemaEntries(aTheirsSchema, nTheirsSchema);

  if( rc!=SQLITE_OK ){
    if( rc==SQLITE_ABORT && pzErrMsg && zSchemaErr ){
      *pzErrMsg = zSchemaErr;
      zSchemaErr = 0;
    }else if( rc==SQLITE_ERROR && pzErrMsg ){
      if( zSchemaErr ){
        *pzErrMsg = sqlite3_mprintf(
          "schema conflict on table '%s' \xe2\x80\x94 %s",
          zName ? zName : "(unknown)", zSchemaErr);
      }else{
        *pzErrMsg = sqlite3_mprintf(
          "schema conflict on table '%s'",
          zName ? zName : "(unknown)");
      }
    }
    sqlite3_free(zSchemaErr);
    freeAddedColumns(azAddCols, nAddCols);
    freeAddedColumns(azDropCols, nDropCols);
    freeAddedColumns(azRenameCols, nRenameCols);
    return rc;
  }
  sqlite3_free(zSchemaErr);

  if( schemaChoice!=SCHEMA_MERGE_DEFAULT ){
    if( ppSchemaActions && pnSchemaActions ){
      rc = recordSchemaColumnChanges(ppSchemaActions, pnSchemaActions, zName,
                                     azAddCols, nAddCols,
                                     azDropCols, nDropCols,
                                     azRenameCols, nRenameCols);
      if( rc!=SQLITE_OK ){
        freeAddedColumns(azAddCols, nAddCols);
        freeAddedColumns(azDropCols, nDropCols);
        freeAddedColumns(azRenameCols, nRenameCols);
        return rc;
      }
      azAddCols = 0;
      nAddCols = 0;
      azDropCols = 0;
      nDropCols = 0;
      azRenameCols = 0;
      nRenameCols = 0;
    }
    *pSchemaChoice = schemaChoice;
    freeAddedColumns(azAddCols, nAddCols);
    freeAddedColumns(azDropCols, nDropCols);
    freeAddedColumns(azRenameCols, nRenameCols);
    return SQLITE_OK;
  }

  /* Record their deletions too, or sqlite_master conflicts over a
  ** table that merged cleanly. */
  if( nAddCols>0 || nDropCols>0 || nRenameCols>0 || resolvedDivergence ){
    if( ppSchemaActions && pnSchemaActions ){
      rc = recordSchemaColumnChanges(ppSchemaActions, pnSchemaActions, zName,
                                     azAddCols, nAddCols,
                                     azDropCols, nDropCols,
                                     azRenameCols, nRenameCols);
      if( rc!=SQLITE_OK ){
        freeAddedColumns(azAddCols, nAddCols);
        freeAddedColumns(azDropCols, nDropCols);
        freeAddedColumns(azRenameCols, nRenameCols);
        return rc;
      }
      azAddCols = 0;
      nAddCols = 0;
      azDropCols = 0;
      nDropCols = 0;
      azRenameCols = 0;
      nRenameCols = 0;
    }
    freeAddedColumns(azAddCols, nAddCols);
    freeAddedColumns(azDropCols, nDropCols);
    freeAddedColumns(azRenameCols, nRenameCols);
    *pSkipRowMerge = 1;
    return SQLITE_OK;
  }

  freeAddedColumns(azAddCols, nAddCols);
  freeAddedColumns(azDropCols, nDropCols);
  freeAddedColumns(azRenameCols, nRenameCols);
  return SQLITE_OK;
}


static void mergeFreeConflictTables(
  MergeConflictTable *aConflictTables,
  int nConflictTables
){
  int ci;
  for(ci=0; ci<nConflictTables; ci++){
    int oi;
    freeConflictRows(aConflictTables[ci].aRows, aConflictTables[ci].nConflicts);
    for(oi=0; oi<aConflictTables[ci].nSchemaObjects; oi++){
      sqlite3_free(aConflictTables[ci].azSchemaObjects[oi]);
    }
    sqlite3_free(aConflictTables[ci].azSchemaObjects);
    sqlite3_free(aConflictTables[ci].aSchemaObjectMasks);
    sqlite3_free(aConflictTables[ci].zName);
  }
  sqlite3_free(aConflictTables);
}

static int loadMergeCatalogs(
  sqlite3 *db,
  const ProllyHash *ancestor,
  const ProllyHash *ours,
  const ProllyHash *theirs,
  struct TableEntry **paAnc, int *pnAnc, Pgno *piNextAnc,
  struct TableEntry **paOurs, int *pnOurs, Pgno *piNextOurs,
  struct TableEntry **paTheirs, int *pnTheirs, Pgno *piNextTheirs
){
  int rc;
  rc = doltliteLoadCatalog(db, ancestor, paAnc, pnAnc, piNextAnc);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteLoadCatalog(db, ours, paOurs, pnOurs, piNextOurs);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteLoadCatalog(db, theirs, paTheirs, pnTheirs, piNextTheirs);
}

static int allocMergedCatalogEntries(
  int nOurs,
  int nTheirs,
  struct TableEntry **paMerged
){
  int nMergedAlloc = nOurs + nTheirs;
  if( nMergedAlloc==0 ) nMergedAlloc = 1;
  *paMerged = sqlite3_malloc(nMergedAlloc * (int)sizeof(struct TableEntry));
  return *paMerged ? SQLITE_OK : SQLITE_NOMEM;
}

static int recordMergeConflicts(
  sqlite3 *db,
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  const ProllyHash *pBaseCatalog,
  const ProllyHash *pTheirCatalog
){
  ProllyHash conflictsHash;
  int rc;

  rc = doltliteSerializeConflicts(
      doltliteGetChunkStore(db),
      aConflictTables, nConflictTables,
      &conflictsHash);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionConflictsTheirCatalog(db, pTheirCatalog);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionConflictsBaseCatalog(db, pBaseCatalog);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteSetSessionConflictsCatalog(db, &conflictsHash);
}

int doltliteMergeCatalogs(
  sqlite3 *db,
  const ProllyHash *ancestor,
  const ProllyHash *ours,
  const ProllyHash *theirs,
  ProllyHash *pMergedHash,
  int *pnConflicts,
  char **pzErrMsg,
  SchemaMergeAction **ppActions,
  int *pnActions,
  int bPreferOurMaster,
  int bBranchMerge,
  char ***pazReindex,
  int *pnReindex,
  char ***pazRebuildVtabs,
  int *pnRebuildVtabs
){
  struct TableEntry *aAnc = 0, *aOurs = 0, *aTheirs = 0;
  int nAnc = 0, nOurs = 0, nTheirs = 0;
  Pgno iNextAnc = 2, iNextOurs = 2, iNextTheirs = 2;
  struct TableEntry *aMerged = 0;
  int nMerged = 0;
  Pgno iNextMerged;
  int rc;
  int totalConflicts = 0;
  int bDisjointSchemaChanges = 0;
  SchemaRootpageRemap *aRemap = 0;
  int nRemap = 0;
  SchemaEntry *aAncSchema = 0, *aOursSchema = 0, *aTheirsSchema = 0;
  int nAncSchema = 0, nOursSchema = 0, nTheirsSchema = 0;
  MergeLiftedIndex *aLifted = 0;
  int nLifted = 0;

  MergeConflictTable *aConflictTables = 0;
  int nConflictTables = 0;

  assert( db!=0 && ancestor!=0 && ours!=0 && theirs!=0 && pMergedHash!=0 );
  if( sqlite3FaultSim(963) ) return SQLITE_NOMEM;
  rc = doltlitePrimeSchemaCache(db);
  if( rc!=SQLITE_OK ) return rc;
  rc = loadMergeCatalogs(db, ancestor, ours, theirs,
                         &aAnc, &nAnc, &iNextAnc,
                         &aOurs, &nOurs, &iNextOurs,
                         &aTheirs, &nTheirs, &iNextTheirs);
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  rc = allocMergedCatalogEntries(nOurs, nTheirs, &aMerged);
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  {
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *pCache = doltliteGetCache(db);
    rc = loadSchemaFromCatalog(db, cs, pCache, ancestor, &aAncSchema, &nAncSchema);
    if( rc==SQLITE_OK ) rc = loadSchemaFromCatalog(db, cs, pCache, ours, &aOursSchema, &nOursSchema);
    if( rc==SQLITE_OK ) rc = loadSchemaFromCatalog(db, cs, pCache, theirs, &aTheirsSchema, &nTheirsSchema);
    if( rc!=SQLITE_OK ) goto merge_cleanup;
  }

  /* Renames with dependents in play are lifted out of the merge here and
  ** re-applied as post-load schema actions, so every later pass sees a
  ** world where the rename never happened. Only callers that collect
  ** actions re-apply them; a table rename is lifted only for a branch
  ** merge, as Dolt's cherry-pick conflicts on it. */
  if( ppActions && pnActions ){
    rc = mergePreNormalizeRenamedDependents(db, aAnc, nAnc, aOurs, nOurs,
                                            aTheirs, nTheirs,
                                            aAncSchema, nAncSchema,
                                            aOursSchema, nOursSchema,
                                            aTheirsSchema, nTheirsSchema,
                                            ppActions, pnActions,
                                            bBranchMerge, pzErrMsg);
    if( rc==SQLITE_OK ){
      rc = mergePreLiftIndexOverAddedColumn(aOurs, &nOurs, aTheirs, &nTheirs,
          aAncSchema, nAncSchema, aOursSchema, &nOursSchema,
          aTheirsSchema, &nTheirsSchema, ppActions, pnActions,
          &aLifted, &nLifted);
    }
    if( rc!=SQLITE_OK ) goto merge_cleanup;
  }

  iNextMerged = iNextOurs > iNextTheirs ? iNextOurs : iNextTheirs;
  bDisjointSchemaChanges = catalogHasDisjointSchemaChanges(db, ancestor, ours, theirs);

  rc = mergePreDetectDualIndexOverlap(
      aAncSchema, nAncSchema, aOursSchema, nOursSchema,
      aTheirsSchema, nTheirsSchema,
      &aConflictTables, &nConflictTables, &totalConflicts);
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  rc = preDetectIndexSchemaConflicts(
      aAncSchema, nAncSchema, aOursSchema, nOursSchema,
      aTheirsSchema, nTheirsSchema,
      &aConflictTables, &nConflictTables, &totalConflicts);
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  rc = schemaApplyDisjointCheckUnions(
      aAncSchema, nAncSchema, aOursSchema, nOursSchema,
      aTheirsSchema, nTheirsSchema);
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  rc = mergeCatalogPass1(db, aAnc, nAnc, aOurs, nOurs, aTheirs, nTheirs,
                          aAncSchema, nAncSchema,
                          aOursSchema, nOursSchema,
                          aTheirsSchema, nTheirsSchema,
                          aMerged, &nMerged,
                          &aConflictTables, &nConflictTables,
                          &totalConflicts, pzErrMsg,
                          ancestor, ours, theirs,
                          ppActions, pnActions,
                          bDisjointSchemaChanges,
                          bPreferOurMaster,
                          bBranchMerge,
                          pazReindex, pnReindex);
  if( rc!=SQLITE_OK ){
    int k;
    for(k=0; k<nMerged; k++) aMerged[k].zName = 0;
    goto merge_cleanup;
  }

  {
    int k;
    for(k=0; k<nMerged; k++){
      if( aMerged[k].zName ){
        char *z = sqlite3_mprintf("%s", aMerged[k].zName);
        if( !z ){
          /* Remaining names still alias aOurs; null them so cleanup frees once. */
          int j;
          for(j=k; j<nMerged; j++) aMerged[j].zName = 0;
          rc = SQLITE_NOMEM;
          goto merge_cleanup;
        }
        aMerged[k].zName = z;
      }
    }
  }

  if( nLifted>0 && ppActions && pnActions ){
    rc = mergeReconcileLiftedIndexes(aLifted, nLifted,
        &aOurs, &nOurs, &aOursSchema, &nOursSchema,
        aMerged, &nMerged, &aConflictTables, &nConflictTables,
        ppActions, pnActions);
    if( rc!=SQLITE_OK ) goto merge_cleanup;
  }

  rc = mergeCatalogPass2(db, aAnc, nAnc, aOurs, nOurs, aTheirs, nTheirs,
                          aAncSchema, nAncSchema,
                          aOursSchema, nOursSchema,
                          aTheirsSchema, nTheirsSchema,
                          aMerged, &nMerged, &iNextMerged,
                          bDisjointSchemaChanges, bBranchMerge,
                          aConflictTables, nConflictTables,
                          &aRemap, &nRemap,
                          pazReindex, pnReindex,
                          pzErrMsg);
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  if( !bBranchMerge && hasAnyTableSchemaConflict(
        aConflictTables, nConflictTables,
        aAncSchema, nAncSchema,
        aOursSchema, nOursSchema,
        aTheirsSchema, nTheirsSchema) ){
    if( pzErrMsg ){
      sqlite3_free(*pzErrMsg);
      *pzErrMsg = sqlite3_mprintf("cannot apply: schema conflicts detected");
      if( !*pzErrMsg ){
        rc = SQLITE_NOMEM;
        goto merge_cleanup;
      }
    }
    rc = SQLITE_ERROR;
    goto merge_cleanup;
  }

  rc = rebuildDisjointSchemaRows(db, aMerged, nMerged,
                                 aTheirsSchema, nTheirsSchema,
                                 aAncSchema, nAncSchema,
                                 aOursSchema, nOursSchema,
                                 aConflictTables, nConflictTables,
                                 aRemap, nRemap, ours, theirs,
                                 ppActions ? *ppActions : 0,
                                 pnActions ? *pnActions : 0,
                                 pazReindex, pnReindex);
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  if( rc==SQLITE_OK && nConflictTables>0 && pazRebuildVtabs ){
    char *zRefuse = 0;
    rc = mergeFilterDerivedShadowConflicts(db, aMerged, nMerged,
        aConflictTables, &nConflictTables, &totalConflicts,
        pazRebuildVtabs, pnRebuildVtabs, &zRefuse);
    if( rc==SQLITE_OK && zRefuse ){
      if( pzErrMsg ){
        sqlite3_free(*pzErrMsg);
        *pzErrMsg = zRefuse;
      }else{
        sqlite3_free(zRefuse);
      }
      rc = SQLITE_ERROR;
    }
  }
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  if( pazRebuildVtabs ){
    char *zRefuse = 0;
    rc = mergeScheduleChangedDerivedShadows(db,
        aAnc, nAnc, aOurs, nOurs, aTheirs, nTheirs,
        aMerged, nMerged, aConflictTables, nConflictTables,
        pazRebuildVtabs, pnRebuildVtabs, &zRefuse);
    if( rc==SQLITE_OK && zRefuse ){
      if( pzErrMsg ){
        sqlite3_free(*pzErrMsg);
        *pzErrMsg = zRefuse;
      }else{
        sqlite3_free(zRefuse);
      }
      rc = SQLITE_ERROR;
    }
  }
  if( rc!=SQLITE_OK ) goto merge_cleanup;

  /* Their schema would reinstall objects we deleted; drop those their
  ** side left alone. Tables/indexes are already excluded. A deletion
  ** racing their change keeps today's behaviour. */
  {
    SchemaEntry *aFallback = aTheirsSchema;
    int nFallback = nTheirsSchema;
    SchemaEntry *aKept = 0;
    int k;
    if( nTheirsSchema>0 ){
      aKept = sqlite3_malloc(nTheirsSchema*(int)sizeof(SchemaEntry));
      if( !aKept ){ rc = SQLITE_NOMEM; goto merge_cleanup; }
      nFallback = 0;
      for(k=0; k<nTheirsSchema; k++){
        SchemaEntry *pT = &aTheirsSchema[k];
        SchemaEntry *pAnc;
        if( pT->zType && pT->zName
         && strcmp(pT->zType, "table")!=0 && strcmp(pT->zType, "index")!=0
         && findSchemaEntryInNamespace(aOursSchema, nOursSchema,
                                       pT->zType, pT->zName)==0
         && (pAnc = findSchemaEntryInNamespace(aAncSchema, nAncSchema,
                                               pT->zType, pT->zName))!=0
         && pAnc->zType && strcmp(pAnc->zType, pT->zType)==0
         && (pAnc->zSql==0)==(pT->zSql==0)
         && (pAnc->zSql==0 || strcmp(pAnc->zSql, pT->zSql)==0) ){
          continue;
        }
        /* They put a view or virtual table where the merge kept a table
        ** or recorded a schema conflict on that name. */
        if( pT->zType && pT->zName && strcmp(pT->zType, "view")==0
         && (doltliteFindTableByNameNoCase(aMerged, nMerged, pT->zName)
          || hasSchemaConflictObject(aConflictTables, nConflictTables,
                                     pT->zName)) ){
          continue;
        }
        if( doltliteSchemaEntryIsVtab(pT)
         && (doltliteFindTableByNameNoCase(aMerged, nMerged, pT->zName)
          || hasSchemaConflictObject(aConflictTables, nConflictTables,
                                     pT->zName)) ){
          continue;
        }
        /* Triggers follow their target table or view, and conflicted
        ** triggers keep ours' state rather than adopting theirs. */
        if( pT->zType && strcmp(pT->zType, "trigger")==0
         && pT->zTblName && pT->zName
         && (hasTriggerSchemaConflict(aConflictTables, nConflictTables,
                                      pT->zName)
          || !mergeTriggerTargetSurvives(aMerged, nMerged,
                                         aAncSchema, nAncSchema,
                                         aOursSchema, nOursSchema,
                                         aTheirsSchema, nTheirsSchema,
                                         aConflictTables, nConflictTables,
                                         pT->zTblName, pT->zSql)) ){
          continue;
        }
        aKept[nFallback++] = *pT;
      }
      aFallback = aKept;
    }
    rc = serializeMergedCatalog(db, aMerged, nMerged,
                                aFallback, nFallback, pMergedHash);
    sqlite3_free(aKept);
  }

  if( totalConflicts>0 && nConflictTables>0 && rc==SQLITE_OK ){
    rc = recordMergeConflicts(db, aConflictTables, nConflictTables, ancestor, theirs);
  }
  if( pnConflicts && rc==SQLITE_OK ) *pnConflicts = totalConflicts;

merge_cleanup:
  mergeFreeLiftedIndexes(aLifted, nLifted);
  sqlite3_free(aRemap);
  freeSchemaEntries(aAncSchema, nAncSchema);
  freeSchemaEntries(aOursSchema, nOursSchema);
  freeSchemaEntries(aTheirsSchema, nTheirsSchema);
  mergeFreeConflictTables(aConflictTables, nConflictTables);
  doltliteFreeCatalog(aAnc, nAnc);
  doltliteFreeCatalog(aOurs, nOurs);
  doltliteFreeCatalog(aTheirs, nTheirs);
  doltliteFreeCatalog(aMerged, nMerged);
  return rc;
}


#endif

void doltliteFreeNameList(char **az, int n){
  int i;
  for(i=0; i<n; i++) sqlite3_free(az[i]);
  sqlite3_free(az);
}

/* Rebuild adopted indexes with uniqueness off. Collisions must surface
** as constraint violations, as Dolt does, not abort the merge. */
int doltliteReindexNamedIndexes(sqlite3 *db, char **az, int n,
                                int bSkipMissing){
  int i, rc = SQLITE_OK;
  if( n>0 ){
    /* Reload schema so FindIndex sees the just-switched catalog. */
    rc = sqlite3_exec(db, "SELECT 1 FROM main.sqlite_master LIMIT 1", 0, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<n && rc==SQLITE_OK; i++){
    Index *pIdx = sqlite3FindIndex(db, az[i], "main");
    u8 savedOnError = pIdx ? pIdx->onError : 0;
    int suppressed = pIdx!=0;
    char *zSql;
    if( !pIdx && bSkipMissing ) continue;
    zSql = sqlite3_mprintf("REINDEX main.\"%w\"", az[i]);
    if( !zSql ) return SQLITE_NOMEM;
    if( pIdx ) pIdx->onError = OE_None;
    rc = doltliteMergeInstallStepFails() ? SQLITE_BUSY
                                          : sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
    if( suppressed ){
      /* Re-find: a failed exec can reset the schema and free the Index. */
      pIdx = sqlite3FindIndex(db, az[i], "main");
      if( pIdx ) pIdx->onError = savedOnError;
    }
  }
  return rc;
}
