#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"

int mergeAppendReindexName(char ***paz, int *pn, const char *zName){
  char **azNew;
  char *zDup;
  int i;
  if( !paz ) return SQLITE_OK;
  for(i=0; i<*pn; i++){
    if( strcmp((*paz)[i], zName)==0 ) return SQLITE_OK;
  }
  azNew = sqlite3_realloc(*paz, (*pn+1)*(int)sizeof(char*));
  if( !azNew ) return SQLITE_NOMEM;
  *paz = azNew;
  zDup = sqlite3_mprintf("%s", zName);
  if( !zDup ) return SQLITE_NOMEM;
  (*paz)[(*pn)++] = zDup;
  return SQLITE_OK;
}

/* A same-name index redefined on either side pairs trees built from
** different definitions; neither one indexes the merged rows. */
int mergeNoteRedefinedIndex(MergePass1Ctx *c, const char *zIndex){
  SchemaEntry *pAnc = findSchemaEntry(c->aAncSchema, c->nAncSchema, zIndex);
  SchemaEntry *pOurs = findSchemaEntry(c->aOursSchema, c->nOursSchema, zIndex);
  SchemaEntry *pTheirs = findSchemaEntry(
      c->aTheirsSchema, c->nTheirsSchema, zIndex);
  if( !pAnc || !pOurs || !pTheirs
   || !pAnc->zSql || !pOurs->zSql || !pTheirs->zSql ){
    return SQLITE_OK;
  }
  if( strcmp(pAnc->zSql, pOurs->zSql)==0
   && strcmp(pAnc->zSql, pTheirs->zSql)==0 ){
    return SQLITE_OK;
  }
  return mergeAppendReindexName(c->pazReindex, c->pnReindex, zIndex);
}

static int mergeIndexNextToken(const char **pz, int *pType){
  int n;
  while( **pz ){
    n = sqlite3GetToken((const u8*)*pz, pType);
    if( n<=0 ) return 0;
    if( *pType!=TK_SPACE && *pType!=TK_COMMENT ) return n;
    *pz += n;
  }
  return 0;
}

static int mergeIndexIsSortKeyword(const char *z, int n){
  static const char *const azKw[] = {
    "ASC", "COLLATE", "DESC", "FIRST", "LAST", "NULLS"
  };
  int i;
  for(i=0; i<(int)(sizeof(azKw)/sizeof(azKw[0])); i++){
    if( sqlite3_strnicmp(z, azKw[i], n)==0 && azKw[i][n]==0 ) return 1;
  }
  return 0;
}

static int mergeIndexIsExprKeyword(int type){
  switch( type ){
    case TK_WHERE:
    case TK_AND:
    case TK_OR:
    case TK_IS:
    case TK_NOT:
    case TK_NULL:
    case TK_BETWEEN:
    case TK_IN:
    case TK_CASE:
    case TK_WHEN:
    case TK_THEN:
    case TK_ELSE:
    case TK_AS:
    case TK_EXISTS:
    case TK_DISTINCT:
    case TK_ISNULL:
    case TK_NOTNULL:
    case TK_ESCAPE:
      return 1;
    default:
      return 0;
  }
}

static char *mergeIndexDupIdent(const char *z, int n){
  char *zOut = n>0 ? sqlite3_malloc(n+1) : 0;
  if( zOut ){ memcpy(zOut, z, n); zOut[n] = 0; }
  return zOut;
}

static int mergeIndexEachColumn(
  const char *zIndexSql,
  int bIncludeWhere,
  int (*xEach)(void*, const char*),
  void *pCtx
){
  const char *zOpen = 0;
  const char *zEnd, *z;
  char *zCol;
  int depth, rc = SQLITE_OK;

  if( zIndexSql ){
    const char *p = zIndexSql;
    int type, nTok;
    while( (nTok = mergeIndexNextToken(&p, &type))>0 ){
      if( type==TK_LP ){
        zOpen = p;
        break;
      }
      p += nTok;
    }
  }
  if( !zOpen ) return SQLITE_OK;
  depth = 1;
  zEnd = zOpen + 1;
  while( depth>0 ){
    int type, nTok = mergeIndexNextToken(&zEnd, &type);
    if( nTok<=0 ) return SQLITE_OK;
    if( type==TK_LP ) depth++;
    else if( type==TK_RP ) depth--;
    if( depth>0 ) zEnd += nTok;
  }

  z = zOpen + 1;
  if( bIncludeWhere ) zEnd = zIndexSql + strlen(zIndexSql);
  while( z<zEnd && rc==SQLITE_OK ){
    int type, nTok = mergeIndexNextToken(&z, &type);
    if( nTok<=0 || z>=zEnd ) break;
    if( type==TK_ID && (*z=='"' || *z=='`' || *z=='[') ){
      zCol = mergeIndexDupIdent(z, nTok);
      if( !zCol ) return SQLITE_NOMEM;
      sqlite3Dequote(zCol);
      if( zCol[0] ) rc = xEach(pCtx, zCol);
      sqlite3_free(zCol);
      z += nTok;
      continue;
    }
    if( type==TK_STRING || type==TK_BLOB || type==TK_INTEGER || type==TK_FLOAT
     || mergeIndexIsExprKeyword(type)
     || !(type==TK_ID || sqlite3Isalpha(*z) || *z=='_' || *z=='$') ){
      z += nTok;
      continue;
    }
    {
      const char *zLook = z + nTok;
      int lookType, nLook = mergeIndexNextToken(&zLook, &lookType);
      if( nLook>0 && zLook<zEnd && lookType==TK_LP ){
        z += nTok;
        continue;
      }
    }
    if( mergeIndexIsSortKeyword(z, nTok) ){
      z += nTok;
      if( type==TK_COLLATE ){
        const char *zCollate = z;
        int cType, nCollate = mergeIndexNextToken(&zCollate, &cType);
        if( nCollate>0 && zCollate+nCollate<=zEnd ) z = zCollate + nCollate;
      }
      continue;
    }
    zCol = mergeIndexDupIdent(z, nTok);
    if( !zCol ) return SQLITE_NOMEM;
    rc = xEach(pCtx, zCol);
    sqlite3_free(zCol);
    z += nTok;
  }
  return rc;
}

typedef struct MergeIndexColumnName MergeIndexColumnName;
struct MergeIndexColumnName { const char *zName; int bFound; };

static int mergeIndexMatchColumnName(void *pCtx, const char *zName){
  MergeIndexColumnName *p = pCtx;
  if( sqlite3_stricmp(p->zName, zName)==0 ) p->bFound = 1;
  return SQLITE_OK;
}

int mergeIndexNamesColumn(const char *zSql, const char *zName, int *pbFound){
  MergeIndexColumnName ctx;
  int rc;
  ctx.zName = zName;
  ctx.bFound = 0;
  rc = mergeIndexEachColumn(zSql, 1, mergeIndexMatchColumnName, &ctx);
  *pbFound = ctx.bFound;
  return rc;
}

typedef struct MergeIndexColCtx MergeIndexColCtx;
struct MergeIndexColCtx {
  ParsedColumn *aAnc; int nAnc;
  ParsedColumn *aSide; int nSide;
  char *zMissing;
};

static int mergeIndexColSurvives(void *pCtx, const char *zCol){
  MergeIndexColCtx *p = (MergeIndexColCtx*)pCtx;
  int iAnc;
  if( p->zMissing ) return SQLITE_OK;
  if( parsedColumnIndexByName(p->aSide, p->nSide, zCol)>=0 ) return SQLITE_OK;
  /* Other side added it; merge carries additions. */
  iAnc = parsedColumnIndexByName(p->aAnc, p->nAnc, zCol);
  if( iAnc<0 ) return SQLITE_OK;
  /* Same position, same definition: a rename, not a drop. Index
  ** retarget is not expressible here yet. */
  if( iAnc<p->nSide
   && parsedColumnIndexByName(p->aAnc, p->nAnc, p->aSide[iAnc].zName)<0
   && parsedColumnDefinitionsMatch(&p->aSide[iAnc], &p->aAnc[iAnc]) ){
    return SQLITE_OK;
  }
  p->zMissing = sqlite3_mprintf("%s", zCol);
  return p->zMissing ? SQLITE_OK : SQLITE_NOMEM;
}

static int mergeIndexColRenamed(void *pCtx, const char *zCol){
  MergeIndexColCtx *p = (MergeIndexColCtx*)pCtx;
  int iAnc;
  if( p->zMissing ) return SQLITE_OK;
  if( parsedColumnIndexByName(p->aSide, p->nSide, zCol)>=0 ) return SQLITE_OK;
  iAnc = parsedColumnIndexByName(p->aAnc, p->nAnc, zCol);
  if( iAnc<0 ) return SQLITE_OK;
  if( iAnc<p->nSide
   && parsedColumnIndexByName(p->aAnc, p->nAnc, p->aSide[iAnc].zName)<0
   && parsedColumnDefinitionsMatch(&p->aSide[iAnc], &p->aAnc[iAnc]) ){
    p->zMissing = sqlite3_mprintf("%s", zCol);
    return p->zMissing ? SQLITE_OK : SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

static int mergeIndexColumnScan(
  const char *zIndexSql,
  const char *zAncTableSql,
  const char *zSideTableSql,
  int (*xEach)(void*, const char*),
  char **pzColumn
){
  MergeIndexColCtx ctx;
  int rc;

  if( pzColumn ) *pzColumn = 0;
  if( !zIndexSql || !zAncTableSql || !zSideTableSql ) return 0;
  memset(&ctx, 0, sizeof(ctx));
  if( parseColumns(zAncTableSql, &ctx.aAnc, &ctx.nAnc)!=SQLITE_OK ) return 0;
  if( parseColumns(zSideTableSql, &ctx.aSide, &ctx.nSide)!=SQLITE_OK ){
    freeColumns(ctx.aAnc, ctx.nAnc);
    return 0;
  }
  rc = mergeIndexEachColumn(zIndexSql, 1, xEach, &ctx);
  freeColumns(ctx.aAnc, ctx.nAnc);
  freeColumns(ctx.aSide, ctx.nSide);
  if( rc!=SQLITE_OK || !ctx.zMissing ){
    sqlite3_free(ctx.zMissing);
    return 0;
  }
  if( pzColumn ){
    *pzColumn = ctx.zMissing;
  }else{
    sqlite3_free(ctx.zMissing);
  }
  return 1;
}

typedef struct MergeIndexNameList MergeIndexNameList;
struct MergeIndexNameList { char **az; int n; };

static int mergeIndexCollectName(void *pCtx, const char *zCol){
  MergeIndexNameList *p = (MergeIndexNameList*)pCtx;
  char **azNew = sqlite3_realloc(p->az, (p->n+1)*(int)sizeof(char*));
  if( !azNew ) return SQLITE_NOMEM;
  p->az = azNew;
  p->az[p->n] = sqlite3_mprintf("%s", zCol);
  if( !p->az[p->n] ) return SQLITE_NOMEM;
  p->n++;
  return SQLITE_OK;
}

static void mergeIndexNameListFree(MergeIndexNameList *p){
  int i;
  for(i=0; i<p->n; i++) sqlite3_free(p->az[i]);
  sqlite3_free(p->az);
}

static int mergeIndexColumnsMatch(
  const char *zSqlA,
  const char *zSqlB,
  int *pbMatch
){
  MergeIndexNameList a;
  MergeIndexNameList b;
  int i, rc;

  *pbMatch = 0;
  if( !zSqlA || !zSqlB ) return SQLITE_OK;
  memset(&a, 0, sizeof(a));
  memset(&b, 0, sizeof(b));
  rc = mergeIndexEachColumn(zSqlA, 0, mergeIndexCollectName, &a);
  if( rc==SQLITE_OK ){
    rc = mergeIndexEachColumn(zSqlB, 0, mergeIndexCollectName, &b);
  }
  if( rc==SQLITE_OK && a.n>0 && a.n==b.n ){
    *pbMatch = 1;
    for(i=0; i<a.n && *pbMatch; i++){
      if( sqlite3_stricmp(a.az[i], b.az[i])!=0 ) *pbMatch = 0;
    }
  }
  mergeIndexNameListFree(&a);
  mergeIndexNameListFree(&b);
  return rc;
}

int mergePreDetectDualIndexOverlap(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  MergeConflictTable **ppConflictTables,
  int *pnConflictTables,
  int *pTotalConflicts
){
  int i, j, rc;

  for(i=0; i<nOurs; i++){
    if( !aOurs[i].zType || strcmp(aOurs[i].zType, "index")!=0 ) continue;
    if( !aOurs[i].zName || !aOurs[i].zSql || !aOurs[i].zTblName ) continue;
    if( findSchemaEntry(aAnc, nAnc, aOurs[i].zName) ) continue;
    /* Both sides added this name: it is one index, even if another of
    ** their new indexes touches the same column. */
    if( findSchemaEntry(aTheirs, nTheirs, aOurs[i].zName) ) continue;
    for(j=0; j<nTheirs; j++){
      int added = 0;
      int bMatch;
      if( !aTheirs[j].zType || strcmp(aTheirs[j].zType, "index")!=0 ) continue;
      if( !aTheirs[j].zName || !aTheirs[j].zSql || !aTheirs[j].zTblName ) continue;
      if( findSchemaEntry(aAnc, nAnc, aTheirs[j].zName) ) continue;
      if( sqlite3_stricmp(aOurs[i].zName, aTheirs[j].zName)==0 ) continue;
      if( findSchemaEntry(aOurs, nOurs, aTheirs[j].zName) ) continue;
      if( sqlite3_stricmp(aOurs[i].zTblName, aTheirs[j].zTblName)!=0 ) continue;
      rc = mergeIndexColumnsMatch(aOurs[i].zSql, aTheirs[j].zSql, &bMatch);
      if( rc!=SQLITE_OK ) return rc;
      if( !bMatch ) continue;
      rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                aOurs[i].zTblName, aOurs[i].zName, &added);
      if( rc!=SQLITE_OK ) return rc;
      if( pTotalConflicts ) *pTotalConflicts += added;
      break;
    }
  }
  return SQLITE_OK;
}

int mergeIndexColumnRenamedAway(
  const char *zIndexSql,
  const char *zAncTableSql,
  const char *zSideTableSql,
  char **pzColumn
){
  return mergeIndexColumnScan(zIndexSql, zAncTableSql, zSideTableSql,
                              mergeIndexColRenamed, pzColumn);
}

int mergeIndexColumnGoneFrom(
  const char *zIndexSql,
  const char *zAncTableSql,
  const char *zSideTableSql,
  char **pzColumn
){
  return mergeIndexColumnScan(zIndexSql, zAncTableSql, zSideTableSql,
                              mergeIndexColSurvives, pzColumn);
}

/* Whether the merged index zIndex would name a column of zTable that the
** side not supplying its text dropped. Dolt drops such an index with the
** column. Our text is the merged one unless only theirs changed it. */
int mergeIndexOverGoneColumn(
  SchemaEntry *aAnc, int nAnc,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zIndex,
  const char *zTable
){
  SchemaEntry *pAncTbl = findSchemaEntry(aAnc, nAnc, zTable);
  SchemaEntry *pOurTbl = findSchemaEntry(aOurs, nOurs, zTable);
  SchemaEntry *pTheirTbl = findSchemaEntry(aTheirs, nTheirs, zTable);
  SchemaEntry *pOur = findSchemaEntry(aOurs, nOurs, zIndex);
  SchemaEntry *pTheir = findSchemaEntry(aTheirs, nTheirs, zIndex);
  int bOurs;
  if( !pOur || !pAncTbl || !pOurTbl || !pTheirTbl ) return 0;
  bOurs = !findSchemaEntry(aAnc, nAnc, zIndex)
       || schemaEntryChangedByName(aAnc, nAnc, aOurs, nOurs, zIndex);
  if( bOurs ){
    return mergeIndexColumnGoneFrom(pOur->zSql, pAncTbl->zSql,
                                    pTheirTbl->zSql, 0);
  }
  return pTheir
      && schemaEntryChangedByName(aAnc, nAnc, aTheirs, nTheirs, zIndex)
      && mergeIndexColumnGoneFrom(pTheir->zSql, pAncTbl->zSql,
                                  pOurTbl->zSql, 0);
}

int mergeCatalogPass2(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aOurs, int nOurs,
  struct TableEntry *aTheirs, int nTheirs,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int nOursSchema,
  SchemaEntry *aTheirsSchema, int nTheirsSchema,
  struct TableEntry *aMerged, int *pnMerged,
  Pgno *piNextMerged,
  int bDisjointSchemaChanges,
  int bBranchMerge,
  MergeConflictTable *aConflictTables,
  int nConflictTables,
  SchemaRootpageRemap **ppaRemap,
  int *pnRemap,
  char ***pazReindex,
  int *pnReindex,
  char **pzErrMsg
){
  int i, rc = SQLITE_OK;

  for(i=0; i<nTheirs; i++){
    const char *zName = aTheirs[i].zName;
    struct TableEntry *oursEntry;

    if( aTheirs[i].iTable<=1 ) continue;

    if( !zName ){
      SchemaEntry *pTheirSe = findSchemaEntryByRootpage(
          aTheirsSchema, nTheirsSchema, aTheirs[i].iTable);
      if( pTheirSe && pTheirSe->zName && pTheirSe->zType
       && strcmp(pTheirSe->zType, "index")==0 ){
        SchemaEntry *pAncSe = findSchemaEntry(
            aAncSchema, nAncSchema, pTheirSe->zName);
        SchemaEntry *pOurSe = findSchemaEntry(
            aOursSchema, nOursSchema, pTheirSe->zName);
        struct TableEntry *pTheirTable = doltliteFindTableByName(
            aTheirs, nTheirs, pTheirSe->zTblName);
        if( hasSchemaConflictObject(aConflictTables, nConflictTables,
                                    pTheirSe->zName)
         || hasSchemaConflictObject(aConflictTables, nConflictTables,
                                    pTheirSe->zTblName)
         || hasSchemaConflictTable(aConflictTables, nConflictTables,
                                   pTheirSe->zTblName)
         || !pTheirTable
         || !doltliteFindTableByName(aMerged, *pnMerged,
                                     pTheirSe->zTblName)
         ){
          continue;
        }
        if( mergeIndexFollowsDualRename(
              aAncSchema, nAncSchema, aOursSchema, nOursSchema,
              aTheirsSchema, nTheirsSchema, pAncSe, pOurSe, pTheirSe) ){
          continue;
        }
        /* Index over a column we dropped or renamed cannot load.
        ** Dolt drops it with the column. */
        {
          SchemaEntry *pAncTbl = findSchemaEntry(
              aAncSchema, nAncSchema, pTheirSe->zTblName);
          SchemaEntry *pOurTbl = findSchemaEntry(
              aOursSchema, nOursSchema, pTheirSe->zTblName);
          char *zGone = 0;
          if( pAncTbl && pOurTbl
           && mergeIndexColumnGoneFrom(pTheirSe->zSql, pAncTbl->zSql,
                                           pOurTbl->zSql, &zGone) ){
            sqlite3_free(zGone);
            continue;
          }
          sqlite3_free(zGone);
        }
        oursEntry = findCatalogEntryBySchemaObject(
            aOurs, nOurs, aOursSchema, nOursSchema,
            pTheirSe->zType, pTheirSe->zName, pTheirSe->zTblName);
        if( oursEntry ) continue;

        {
          struct TableEntry *ancEntry = findCatalogEntryBySchemaObject(
              aAnc, nAnc, aAncSchema, nAncSchema,
              pTheirSe->zType, pTheirSe->zName, pTheirSe->zTblName);
          if( !ancEntry ){
            struct TableEntry newEntry = aTheirs[i];
            int j, conflict = 0;
            Pgno oldPg = newEntry.iTable;
            int forceRemap = bDisjointSchemaChanges;
            for(j=0; j<*pnMerged; j++){
              if( aMerged[j].iTable==newEntry.iTable ){
                conflict = 1;
                break;
              }
            }
            if( conflict || forceRemap ){
              SchemaRootpageRemap *aNew;
              int nOld = *pnRemap;
              newEntry.iTable = (*piNextMerged)++;
              aNew = sqlite3_realloc(*ppaRemap,
                                     (nOld+1)*(int)sizeof(SchemaRootpageRemap));
              if( !aNew ) return SQLITE_NOMEM;
              *ppaRemap = aNew;
              aNew[nOld].oldPg = oldPg;
              aNew[nOld].newPg = newEntry.iTable;
              *pnRemap = nOld + 1;
            }
            if( newEntry.iTable >= *piNextMerged ) *piNextMerged = newEntry.iTable + 1;
            aMerged[(*pnMerged)++] = newEntry;
            /* Adopted tree is theirs-only; rebuild over merged rows. */
            rc = mergeAppendReindexName(pazReindex, pnReindex, pTheirSe->zName);
            if( rc!=SQLITE_OK ) return rc;
          }else if( schemaEntryChangedByName(
                        aAncSchema, nAncSchema,
                        aTheirsSchema, nTheirsSchema,
                        pTheirSe->zName)
                 && !mergeIndexRenamedOnly(aAncSchema, nAncSchema,
                                           aTheirsSchema, nTheirsSchema,
                                           pTheirSe->zName) ){
            struct TableEntry newEntry = aTheirs[i];
            int j, conflict = 0;
            Pgno oldPg = newEntry.iTable;
            for(j=0; j<*pnMerged; j++){
              if( aMerged[j].iTable==newEntry.iTable ){
                conflict = 1;
                break;
              }
            }
            if( conflict ){
              SchemaRootpageRemap *aNew;
              int nOld = *pnRemap;
              newEntry.iTable = (*piNextMerged)++;
              aNew = sqlite3_realloc(*ppaRemap,
                  (nOld+1)*(int)sizeof(SchemaRootpageRemap));
              if( !aNew ) return SQLITE_NOMEM;
              *ppaRemap = aNew;
              aNew[nOld].oldPg = oldPg;
              aNew[nOld].newPg = newEntry.iTable;
              *pnRemap = nOld + 1;
            }
            if( newEntry.iTable >= *piNextMerged ){
              *piNextMerged = newEntry.iTable + 1;
            }
            aMerged[(*pnMerged)++] = newEntry;
            rc = mergeAppendReindexName(pazReindex, pnReindex, pTheirSe->zName);
            if( rc!=SQLITE_OK ) return rc;
          }else{
            /* Unmodified index does not override our DROP. */
          }
        }
        continue;
      }

      if( !doltliteFindTableByNumber(aOurs, nOurs, aTheirs[i].iTable) ){
        struct TableEntry newEntry = aTheirs[i];
        int j, conflict = 0;
        Pgno oldPg = newEntry.iTable;
        int forceRemap = bDisjointSchemaChanges;
        for(j=0; j<*pnMerged; j++){
          if( aMerged[j].iTable==newEntry.iTable ){
            conflict = 1;
            break;
          }
        }
        if( conflict || forceRemap ){
          SchemaRootpageRemap *aNew;
          int nOld = *pnRemap;
          Pgno newPg = *piNextMerged;
          aNew = sqlite3_realloc(*ppaRemap,
                                 (nOld+1)*(int)sizeof(SchemaRootpageRemap));
          if( !aNew ) return SQLITE_NOMEM;
          *ppaRemap = aNew;
          aNew[nOld].oldPg = oldPg;
          aNew[nOld].newPg = newPg;
          *pnRemap = nOld + 1;
          newEntry.iTable = newPg;
          (*piNextMerged)++;
        }
        if( newEntry.iTable >= *piNextMerged ) *piNextMerged = newEntry.iTable + 1;
        aMerged[(*pnMerged)++] = newEntry;
      }else if( bDisjointSchemaChanges ){
        struct TableEntry *oursIdx = doltliteFindTableByNumber(aOurs, nOurs, aTheirs[i].iTable);
        struct TableEntry *ancIdx = doltliteFindTableByNumber(aAnc, nAnc, aTheirs[i].iTable);
        if( oursIdx && !ancIdx
         && (prollyHashCompare(&oursIdx->root, &aTheirs[i].root)!=0
             || prollyHashCompare(&oursIdx->schemaHash, &aTheirs[i].schemaHash)!=0) ){
          struct TableEntry newEntry = aTheirs[i];
          SchemaRootpageRemap *aNew;
          int nOld = *pnRemap;
          Pgno newPg = *piNextMerged;
          aNew = sqlite3_realloc(*ppaRemap,
                                 (nOld+1)*(int)sizeof(SchemaRootpageRemap));
          if( !aNew ) return SQLITE_NOMEM;
          *ppaRemap = aNew;
          aNew[nOld].oldPg = aTheirs[i].iTable;
          aNew[nOld].newPg = newPg;
          *pnRemap = nOld + 1;
          newEntry.iTable = newPg;
          (*piNextMerged)++;
          aMerged[(*pnMerged)++] = newEntry;
        }
      }
      continue;
    }

    if( hasSchemaConflictObject(aConflictTables, nConflictTables, zName)
     || mergeShadowHasVtabSchemaConflict(db, aTheirsSchema, nTheirsSchema,
                                         aConflictTables, nConflictTables,
                                         zName) ){
      continue;
    }
    oursEntry = doltliteFindTableByName(aOurs, nOurs, zName);
    if( oursEntry ) continue;
    if( bBranchMerge ){
      struct TableEntry *pOursSame = doltliteFindTableByNumber(
          aOurs, nOurs, aTheirs[i].iTable);
      struct TableEntry *pAncSame = doltliteFindTableByNumber(
          aAnc, nAnc, aTheirs[i].iTable);
      if( pOursSame && zName && pAncSame && pAncSame->zName
       && strcmp(zName, pAncSame->zName)==0 ){
        continue;
      }
      if( pOursSame && pOursSame->zName && zName
       && strcmp(pOursSame->zName, zName)==0 ){
        continue;
      }
    }

    {
      struct TableEntry *ancEntry = doltliteFindTableByName(aAnc, nAnc, zName);
      if( !bBranchMerge && ancEntry ){
        rc = doltliteCatalogRenameMate(db, aAnc, nAnc,
            aAnc, nAnc, aOurs, nOurs, ancEntry, 1, &oursEntry);
        if( rc!=SQLITE_OK ) return rc;
        if( oursEntry ) continue;
      }
      if( !ancEntry ){
        struct TableEntry newEntry = aTheirs[i];
        int forceRemap = bDisjointSchemaChanges;
        {
          int j, conflict = 0;
          for(j=0; j<*pnMerged; j++){
            if( aMerged[j].iTable==newEntry.iTable ){ conflict = 1; break; }
          }
          if( conflict || forceRemap ) newEntry.iTable = (*piNextMerged)++;
        }
        if( newEntry.iTable >= *piNextMerged ) *piNextMerged = newEntry.iTable + 1;

        newEntry.zName = sqlite3_mprintf("%s", zName);
        if( !newEntry.zName ) return SQLITE_NOMEM;
        aMerged[(*pnMerged)++] = newEntry;
      }else{

        int theirsChanged = prollyHashCompare(&aTheirs[i].root, &ancEntry->root)!=0;
        /* Pass 1 misses this when ours reused theirs' rootpage for a new
        ** table. Theirs changed an ancestor table ours no longer has. */
        if( theirsChanged ){
          SchemaEntry *pAncSe;
          SchemaEntry *pTheirSe;
          const char *zKind;
          pAncSe = findSchemaEntry(aAncSchema, nAncSchema, zName);
          pTheirSe = findSchemaEntry(aTheirsSchema, nTheirsSchema, zName);
          if( pAncSe && pTheirSe && pAncSe->zSql && pTheirSe->zSql
           && strcmp(pAncSe->zSql, pTheirSe->zSql)==0 ){
            zKind = "data modification";
          }else{
            zKind = "schema modification";
          }
          if( pzErrMsg && !*pzErrMsg ){
            *pzErrMsg = sqlite3_mprintf(
                "schema conflict on table '%s' \xe2\x80\x94 "
                "cannot merge a table deletion with %s",
                zName, zKind);
            if( !*pzErrMsg ) return SQLITE_NOMEM;
          }
          return SQLITE_ERROR;
        }

      }
    }
  }
  return SQLITE_OK;
}

/* Contentless FTS has no source to rebuild from; fts5 refuses 'rebuild'. */
int doltliteFtsIsContentless(Table *pTab){
  int i;
  for(i=3; i<pTab->u.vtab.nArg; i++){
    const char *z = pTab->u.vtab.azArg[i];
    const char *zEq;
    if( !z ) continue;
    while( *z==' ' ) z++;
    if( sqlite3_strnicmp(z, "content", 7)!=0 ) continue;
    zEq = &z[7];
    while( *zEq==' ' ) zEq++;
    if( *zEq!='=' ) continue;
    zEq++;
    while( *zEq==' ' ) zEq++;
    /* content='' is contentless; content='x' is not. */
    if( (zEq[0]=='\'' && zEq[1]=='\'') || (zEq[0]=='"' && zEq[1]=='"')
     || zEq[0]==0 ){
      return 1;
    }
    return 0;
  }
  return 0;
}

/* Derived shadow of a vtab (not %_content/%_base). Sets *pbRebuildable
** if the owner can regenerate it. Authoritative shadows stay loud. */
#define MERGE_DERIVED_REFUSE        0
#define MERGE_DERIVED_REBUILD       1
#define MERGE_DERIVED_KEEP_CONFLICT 2

static int mergeVec1Field1SerialType(const u8 *pVal, int nVal, u32 *pSt){
  u32 hdrSize = 0, st0 = 0, st1 = 0;
  int off = 0, n;
  if( !pVal || nVal<=0 ) return 0;
  n = getVarint32(pVal, hdrSize);
  if( n<=0 || (int)hdrSize>nVal ) return 0;
  off += n;
  if( off>=(int)hdrSize ) return 0;
  n = getVarint32(pVal + off, st0);
  if( n<=0 ) return 0;
  off += n;
  if( off>=(int)hdrSize ) return 0;
  n = getVarint32(pVal + off, st1);
  if( n<=0 || off+n>(int)hdrSize ) return 0;
  *pSt = st1;
  return 1;
}

static int mergeVec1IsEligibleInCatalog(
  sqlite3 *db,
  struct TableEntry *aMerged,
  int nMerged,
  const char *zOwner
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  char *zBase = sqlite3_mprintf("%s_base", zOwner);
  char *zModel = sqlite3_mprintf("%s_model", zOwner);
  struct TableEntry *pBase = zBase
      ? doltliteFindTableByName(aMerged, nMerged, zBase) : 0;
  struct TableEntry *pModel = zModel
      ? doltliteFindTableByName(aMerged, nMerged, zModel) : 0;
  int bEligible = 0;

  if( cs && pCache && pBase && pModel && !prollyHashIsEmpty(&pModel->root) ){
    ProllyCursor cur;
    int res = 0;
    int rc;
    prollyCursorInit(&cur, cs, pCache, &pModel->root, pModel->flags);
    rc = prollyCursorSeekInt(&cur, 1, &res);
    if( rc==SQLITE_OK && res==0 ){
      const u8 *pVal = 0;
      int nVal = 0;
      u32 st = 0;
      prollyCursorValue(&cur, &pVal, &nVal);
      if( mergeVec1Field1SerialType(pVal, nVal, &st)
       && st>=14 && (st & 1)==0 ){
        bEligible = 1;
      }
    }
    prollyCursorClose(&cur);
  }

  if( bEligible && !prollyHashIsEmpty(&pBase->root) ){
    ProllyCursor cur;
    int res = 0;
    int rc;
    prollyCursorInit(&cur, cs, pCache, &pBase->root, pBase->flags);
    rc = prollyCursorFirst(&cur, &res);
    while( rc==SQLITE_OK && res==0 ){
      const u8 *pVal = 0;
      int nVal = 0;
      u32 st = 0;
      prollyCursorValue(&cur, &pVal, &nVal);
      if( !mergeVec1Field1SerialType(pVal, nVal, &st)
       || st<12 || (st & 1)!=0 ){
        bEligible = 0;
        break;
      }
      rc = prollyCursorNext(&cur);
      if( rc==SQLITE_OK && !prollyCursorIsValid(&cur) ) break;
    }
    if( rc!=SQLITE_OK ) bEligible = 0;
    prollyCursorClose(&cur);
  }

  sqlite3_free(zBase);
  sqlite3_free(zModel);
  return bEligible;
}

static char *mergeDerivedShadowOwner(
  sqlite3 *db,
  struct TableEntry *aMerged,
  int nMerged,
  const char *zTable,
  int *pbRebuildable
){
  static const char *azSuffix[] = {
    /* vec1 */   "_idx", "_meta", "_model", "_config",
    /* fts5 */   "_data", "_docsize",
    /* fts3/4 */ "_segments", "_segdir", "_stat",
    /* rtree */  "_node", "_parent", "_rowid"
  };
  unsigned int i;
  size_t nTable = strlen(zTable);

  *pbRebuildable = MERGE_DERIVED_REFUSE;
  for(i=0; i<sizeof(azSuffix)/sizeof(azSuffix[0]); i++){
    size_t nSfx = strlen(azSuffix[i]);
    const char *zModule;
    char *zOwner;
    Table *pTab;
    if( nTable<=nSfx || strcmp(&zTable[nTable-nSfx], azSuffix[i])!=0 ){
      continue;
    }
    zOwner = sqlite3_mprintf("%.*s", (int)(nTable-nSfx), zTable);
    if( !zOwner ) return 0;
    pTab = sqlite3FindTable(db, zOwner, "main");
    if( !pTab || !IsVirtual(pTab) || pTab->u.vtab.nArg<=0
     || !sqlite3IsShadowTableOf(db, pTab, zTable) ){
      sqlite3_free(zOwner);
      return 0;
    }
    zModule = pTab->u.vtab.azArg[0];

    if( sqlite3_stricmp(zModule, "fts5")==0
     || sqlite3_stricmp(zModule, "fts4")==0
     || sqlite3_stricmp(zModule, "fts3")==0 ){
      /* Rebuild from merged content; contentless has none. */
      *pbRebuildable = doltliteFtsIsContentless(pTab)
          ? MERGE_DERIVED_REFUSE : MERGE_DERIVED_REBUILD;
      return zOwner;
    }
    if( sqlite3_stricmp(zModule, "rtree")==0
     || sqlite3_stricmp(zModule, "rtree_i32")==0 ){
      /* r-tree coordinates live in %_node; no rebuild. */
      *pbRebuildable = MERGE_DERIVED_REFUSE;
      return zOwner;
    }
    if( sqlite3_stricmp(zModule, "vec1")!=0 ){
      sqlite3_free(zOwner);
      return 0;
    }
    /* Rebuild only if merged %_base holds raw vectors and %_model id=1
    ** is present. Otherwise keep shadow conflicts loud, and refuse
    ** non-conflicting dual shadow edits instead of row-merging them. */
    *pbRebuildable = mergeVec1IsEligibleInCatalog(db, aMerged, nMerged, zOwner)
        ? MERGE_DERIVED_REBUILD : MERGE_DERIVED_KEEP_CONFLICT;
    return zOwner;
  }
  return 0;
}

static int mergeVtabHasConflict(
  sqlite3 *db,
  const MergeConflictTable *aConflictTables,
  int nConflictTables,
  const char *zOwner
){
  Table *pTab = sqlite3FindTable(db, zOwner, "main");
  int i;
  if( !pTab || !IsVirtual(pTab) ) return 0;
  for(i=0; i<nConflictTables; i++){
    if( aConflictTables[i].nConflicts>0 && aConflictTables[i].zName
     && sqlite3IsShadowTableOf(db, pTab, aConflictTables[i].zName) ){
      return 1;
    }
  }
  return 0;
}

static int mergeVtabAnyShadowChangedOnSide(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aSide, int nSide,
  const char *zOwner
){
  Table *pTab = sqlite3FindTable(db, zOwner, "main");
  int i;
  if( !pTab || !IsVirtual(pTab) ) return 0;
  for(i=0; i<nAnc; i++){
    struct TableEntry *pSide;
    if( !aAnc[i].zName ) continue;
    if( !sqlite3IsShadowTableOf(db, pTab, aAnc[i].zName) ) continue;
    pSide = doltliteFindTableByName(aSide, nSide, aAnc[i].zName);
    if( pSide && prollyHashCompare(&aAnc[i].root, &pSide->root)!=0 ){
      return 1;
    }
  }
  return 0;
}

int mergeScheduleChangedDerivedShadows(
  sqlite3 *db,
  struct TableEntry *aAnc, int nAnc,
  struct TableEntry *aOurs, int nOurs,
  struct TableEntry *aTheirs, int nTheirs,
  struct TableEntry *aMerged, int nMerged,
  const MergeConflictTable *aConflictTables, int nConflictTables,
  char ***pazRebuild,
  int *pnRebuild,
  char **pzRefuse
){
  int i;
  for(i=0; i<nAnc; i++){
    struct TableEntry *pOurs;
    struct TableEntry *pTheirs;
    char *zOwner;
    int bOursChanged;
    int bTheirsChanged;
    int bRebuildable;
    int rc;
    if( !aAnc[i].zName ) continue;
    pOurs = doltliteFindTableByName(aOurs, nOurs, aAnc[i].zName);
    pTheirs = doltliteFindTableByName(aTheirs, nTheirs, aAnc[i].zName);
    if( !pOurs || !pTheirs ) continue;
    bOursChanged = prollyHashCompare(&aAnc[i].root, &pOurs->root)!=0;
    bTheirsChanged = prollyHashCompare(&aAnc[i].root, &pTheirs->root)!=0;
    if( !bOursChanged && !bTheirsChanged ) continue;
    zOwner = mergeDerivedShadowOwner(db, aMerged, nMerged,
                                     aAnc[i].zName, &bRebuildable);
    if( !zOwner ) continue;
    /* One side may rebuild a vtab's derived shadow while the other only
    ** edits its authoritative base table (e.g. vec1 raw %_base insert vs
    ** flat/trained rebuild). Taking the derived shadow without rebuilding
    ** or refusing would leave %_base and %_idx/%_meta out of sync. */
    if( !bOursChanged
     && !mergeVtabAnyShadowChangedOnSide(db, aAnc, nAnc, aOurs, nOurs, zOwner) ){
      sqlite3_free(zOwner);
      continue;
    }
    if( !bTheirsChanged
     && !mergeVtabAnyShadowChangedOnSide(db, aAnc, nAnc, aTheirs, nTheirs, zOwner) ){
      sqlite3_free(zOwner);
      continue;
    }
    if( hasSchemaConflictObject((MergeConflictTable*)aConflictTables,
                                nConflictTables, zOwner) ){
      sqlite3_free(zOwner);
      continue;
    }
    if( bRebuildable==MERGE_DERIVED_KEEP_CONFLICT
     && mergeVtabHasConflict(db, aConflictTables, nConflictTables, zOwner) ){
      sqlite3_free(zOwner);
      continue;
    }
    if( bRebuildable!=MERGE_DERIVED_REBUILD ){
      if( pzRefuse && *pzRefuse==0 ){
        *pzRefuse = sqlite3_mprintf(
            "cannot merge: '%s' indexes data that cannot be rebuilt from the "
            "merged rows, and both sides changed it. Merge on one branch, or "
            "drop and recreate '%s' after merging",
            zOwner, zOwner);
      }
      sqlite3_free(zOwner);
      return SQLITE_OK;
    }
    rc = mergeAppendReindexName(pazRebuild, pnRebuild, zOwner);
    sqlite3_free(zOwner);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

/* Refuse unrebuildable derived-shadow conflicts even alongside other
** conflicts; drop rebuildable derived-shadow conflicts and schedule
** their owning vtabs for rebuild. */
int mergeFilterDerivedShadowConflicts(
  sqlite3 *db,
  struct TableEntry *aMerged, int nMerged,
  MergeConflictTable *aConflictTables,
  int *pnConflictTables,
  int *pTotalConflicts,
  char ***pazRebuild,
  int *pnRebuild,
  char **pzRefuse
){
  int i, iOut, rc = SQLITE_OK;
  int nOrig = *pnConflictTables;
  char **azOwner = 0;
  u8 *aMode = 0;

  azOwner = sqlite3_malloc(nOrig*(int)sizeof(char*));
  aMode = sqlite3_malloc(nOrig*(int)sizeof(u8));
  if( !azOwner || !aMode ){
    sqlite3_free(azOwner);
    sqlite3_free(aMode);
    return SQLITE_NOMEM;
  }
  memset(azOwner, 0, nOrig*sizeof(char*));
  memset(aMode, 0, nOrig*sizeof(u8));

  for(i=0; i<nOrig; i++){
    int bRebuildable = MERGE_DERIVED_REFUSE;
    if( aConflictTables[i].nSchemaObjects>0
     || aConflictTables[i].nConflicts<=0 ){
      continue;
    }
    azOwner[i] = mergeDerivedShadowOwner(
        db, aMerged, nMerged, aConflictTables[i].zName, &bRebuildable);
    if( !azOwner[i] ) continue;
    aMode[i] = (u8)bRebuildable;
    if( bRebuildable==MERGE_DERIVED_REFUSE ){
      /* Neither resolution is valid: the discarded side cannot be
      ** regenerated. Refuse rather than commit a disagreeing index. */
      if( pzRefuse && *pzRefuse==0 ){
        *pzRefuse = sqlite3_mprintf(
            "cannot merge: '%s' indexes data that cannot be rebuilt from the "
            "merged rows, and both sides changed it. Merge on one branch, or "
            "drop and recreate '%s' after merging",
            azOwner[i], azOwner[i]);
      }
      doltliteFreeNameList(azOwner, nOrig);
      sqlite3_free(aMode);
      return SQLITE_OK;
    }
  }

  for(i=0; i<nOrig && rc==SQLITE_OK; i++){
    if( azOwner[i] && aMode[i]==MERGE_DERIVED_REBUILD ){
      rc = mergeAppendReindexName(pazRebuild, pnRebuild, azOwner[i]);
    }
  }
  if( rc!=SQLITE_OK ){
    doltliteFreeNameList(azOwner, nOrig);
    sqlite3_free(aMode);
    return rc;
  }

  iOut = 0;
  for(i=0; i<nOrig; i++){
    if( azOwner[i] && aMode[i]==MERGE_DERIVED_REBUILD ){
      *pTotalConflicts -= aConflictTables[i].nConflicts;
      sqlite3_free(aConflictTables[i].zName);
      freeConflictRows(aConflictTables[i].aRows, aConflictTables[i].nConflicts);
    }else{
      if( iOut!=i ) aConflictTables[iOut] = aConflictTables[i];
      iOut++;
    }
  }
  for(i=iOut; i<nOrig; i++){
    memset(&aConflictTables[i], 0, sizeof(aConflictTables[i]));
  }
  *pnConflictTables = iOut;
  doltliteFreeNameList(azOwner, nOrig);
  sqlite3_free(aMode);
  return SQLITE_OK;
}

static int mergeIsIdentifierToken(const char *z, int type){
  return type==TK_ID || (sqlite3Isalpha(*z) && type!=TK_BLOB);
}

static int mergeIdentifiersEqual(
  const char *a, int nA,
  const char *b, int nB,
  int bToken
){
  char aQuote = 0, bQuote = 0;
  if( nA>=2 && (*a=='"' || *a=='`' || *a=='[') ){
    aQuote = *a=='[' ? ']' : *a;
    a++; nA -= 2;
  }
  if( bToken && nB>=2 && (*b=='"' || *b=='`' || *b=='[') ){
    bQuote = *b=='[' ? ']' : *b;
    b++; nB -= 2;
  }
  while( nA>0 && nB>0 ){
    u8 ca = (u8)*a++, cb = (u8)*b++;
    nA--; nB--;
    if( aQuote && aQuote!=']' && ca==aQuote && nA>0 && *a==aQuote ){
      a++; nA--;
    }
    if( bQuote && bQuote!=']' && cb==bQuote && nB>0 && *b==bQuote ){
      b++; nB--;
    }
    if( sqlite3UpperToLower[ca]!=sqlite3UpperToLower[cb] ) return 0;
  }
  return nA==0 && nB==0;
}

static int mergeNextNonTriviaType(const char *z){
  int nextType = 0;
  if( mergeIndexNextToken(&z, &nextType)>0 ) return nextType;
  return 0;
}

/* Identifier scan, quoted or bare (SQLite may quote). Indexes start
** at the column list so the index/table name cannot match; collation
** names after COLLATE and function names before '(' are skipped. */
int mergeSqlNamesColumn(const char *zSql, const char *zType,
                        const char *zColumn){
  const char *z;
  int nCol;
  int afterCollate = 0;

  if( !zSql || !zType || !zColumn || !zColumn[0] ) return 0;
  nCol = (int)strlen(zColumn);
  z = zSql;
  if( strcmp(zType, "index")==0 ){
    while( *z ){
      int type, nTok = sqlite3GetToken((const u8*)z, &type);
      if( nTok<=0 ) return 0;
      z += nTok;
      if( type==TK_LP ) break;
    }
    if( !*z ) return 0;
  }
  while( *z ){
    int type, nTok = sqlite3GetToken((const u8*)z, &type);
    if( nTok<=0 ) break;
    if( type==TK_SPACE || type==TK_COMMENT ){
      z += nTok;
      continue;
    }
    if( afterCollate ){
      afterCollate = 0;
      z += nTok;
      continue;
    }
    if( type==TK_COLLATE ){
      afterCollate = 1;
      z += nTok;
      continue;
    }
    if( mergeIsIdentifierToken(z, type)
     && mergeIdentifiersEqual(z, nTok, zColumn, nCol, 0)
     && mergeNextNonTriviaType(z + nTok)!=TK_LP ){
      return 1;
    }
    z += nTok;
  }
  return 0;
}

int mergeTextsEqualModuloRenames(
  const char *zAnc,
  const char *zSide,
  char **azPairs, int nPairs
){
  const char *a = zAnc;
  const char *s = zSide;

  if( !zAnc || !zSide ) return 0;
  while( *a && *s ){
    int aType, sType, i;
    int nA = sqlite3GetToken((const u8*)a, &aType);
    int nS = sqlite3GetToken((const u8*)s, &sType);
    if( nA==nS && memcmp(a, s, nA)==0 ){
      a += nA; s += nS;
      continue;
    }
    if( !mergeIsIdentifierToken(a, aType)
     || !mergeIsIdentifierToken(s, sType) ) return 0;
    if( !mergeIdentifiersEqual(a, nA, s, nS, 1) ){
      for(i=0; i+1<nPairs; i+=2){
        if( mergeIdentifiersEqual(a, nA, azPairs[i],
                                   (int)strlen(azPairs[i]), 0)
         && mergeIdentifiersEqual(s, nS, azPairs[i+1],
                                   (int)strlen(azPairs[i+1]), 0) ) break;
      }
      if( i+1>=nPairs ) return 0;
    }
    a += nA; s += nS;
  }
  return *a==0 && *s==0;
}

static char *mergeRewriteTokens(
  const char *zSql,
  int bColRewrite,
  int bIndexHeader,
  char **az,
  int n
){
  sqlite3_str *pOut = sqlite3_str_new(0);
  const char *z = zSql ? zSql : "";
  int inBody = !bIndexHeader;
  int afterCollate = 0;
  if( !pOut ) return 0;
  while( *z ){
    int type, i;
    int nTok = sqlite3GetToken((const u8*)z, &type);
    const char *zRep = 0;
    if( nTok<=0 ) break;
    if( !inBody ){
      sqlite3_str_append(pOut, z, nTok);
      if( type==TK_LP ) inBody = 1;
      z += nTok;
      continue;
    }
    if( bColRewrite ){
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
      if( type==TK_COLLATE ){
        afterCollate = 1;
        sqlite3_str_append(pOut, z, nTok);
        z += nTok;
        continue;
      }
    }
    if( mergeIsIdentifierToken(z, type)
     && (!bColRewrite || mergeNextNonTriviaType(z + nTok)!=TK_LP) ){
      for(i=0; i+1<n; i+=2){
        if( mergeIdentifiersEqual(z, nTok, az[i+1], (int)strlen(az[i+1]), 0) ){
          zRep = az[i];
          break;
        }
      }
    }
    if( zRep ){
      int newType;
      int nNew = sqlite3GetToken((const u8*)zRep, &newType);
      if( *z!='"' && *z!='`' && *z!='[' && newType==TK_ID
       && (sqlite3Isalpha(*zRep) || *zRep=='_')
       && nNew==(int)strlen(zRep) ){
        sqlite3_str_appendall(pOut, zRep);
      }else{
        sqlite3_str_appendf(pOut, "\"%w\"", zRep);
      }
    }else{
      sqlite3_str_append(pOut, z, nTok);
    }
    z += nTok;
  }
  return sqlite3_str_finish(pOut);
}

/* Pairs are (ancestor, side). One pass maps a post-rename dependent back. */
char *mergeRewriteInverse(
  const char *zSql,
  const char *zType,
  char **az,
  int n
){
  int bIndexHeader = zType && strcmp(zType, "index")==0;
  return mergeRewriteTokens(zSql, 1, bIndexHeader, az, n);
}

char *mergeRewriteIdent(
  const char *zSql,
  const char *zOld,
  const char *zNew
){
  char *az[2];
  az[0] = (char*)zNew;
  az[1] = (char*)zOld;
  return mergeRewriteTokens(zSql, 0, 0, az, 2);
}

#endif
