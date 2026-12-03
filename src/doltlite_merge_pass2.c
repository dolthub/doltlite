#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"

int mergeAppendReindexName(char ***paz, int *pn, const char *zName){
  char **azNew;
  char *zDup;
  int i;
  if( !paz ) return SQLITE_OK;
  for(i=0; i<*pn; i++){
    if( sqlite3_stricmp((*paz)[i], zName)==0 ) return SQLITE_OK;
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
        struct TableEntry *pTheirTable = doltliteFindTableByNameNoCase(
            aTheirs, nTheirs, pTheirSe->zTblName);
        if( hasSchemaConflictObject(aConflictTables, nConflictTables,
                                    pTheirSe->zName)
         || hasSchemaConflictObject(aConflictTables, nConflictTables,
                                    pTheirSe->zTblName)
         || hasSchemaConflictTable(aConflictTables, nConflictTables,
                                   pTheirSe->zTblName)
         || !pTheirTable
         || !doltliteFindTableByNameNoCase(aMerged, *pnMerged,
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
    oursEntry = doltliteFindTableByNameNoCase(aOurs, nOurs, zName);
    if( oursEntry ) continue;
    if( bBranchMerge ){
      struct TableEntry *pOursSame = doltliteFindTableByNumber(
          aOurs, nOurs, aTheirs[i].iTable);
      struct TableEntry *pAncSame = doltliteFindTableByNumber(
          aAnc, nAnc, aTheirs[i].iTable);
      if( pOursSame && pOursSame->zName && zName && pAncSame && pAncSame->zName
       && sqlite3_stricmp(zName, pAncSame->zName)==0 ){
        continue;
      }
      if( pOursSame && pOursSame->zName && zName
       && sqlite3_stricmp(pOursSame->zName, zName)==0 ){
        continue;
      }
    }

    {
      struct TableEntry *ancEntry = doltliteFindTableByNameNoCase(aAnc, nAnc, zName);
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

        int theirsChanged = prollyHashCompare(&aTheirs[i].root, &ancEntry->root)!=0
                         || prollyHashCompare(&aTheirs[i].schemaHash,
                                              &ancEntry->schemaHash)!=0;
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
      ? doltliteFindTableByNameNoCase(aMerged, nMerged, zBase) : 0;
  struct TableEntry *pModel = zModel
      ? doltliteFindTableByNameNoCase(aMerged, nMerged, zModel) : 0;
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
    if( nTable<=nSfx || sqlite3_stricmp(&zTable[nTable-nSfx], azSuffix[i])!=0 ){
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
    pSide = doltliteFindTableByNameNoCase(aSide, nSide, aAnc[i].zName);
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
    pOurs = doltliteFindTableByNameNoCase(aOurs, nOurs, aAnc[i].zName);
    pTheirs = doltliteFindTableByNameNoCase(aTheirs, nTheirs, aAnc[i].zName);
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

void mergeFreeLiftedIndexes(MergeLiftedIndex *aLifted, int nLifted){
  int i;
  for(i=0; i<nLifted; i++){
    clearSchemaEntry(&aLifted[i].se);
    sqlite3_free(aLifted[i].ent.zName);
  }
  sqlite3_free(aLifted);
}

/* Defer indexes over newly added columns until replayed ADD COLUMN runs.
** Skip names colliding with the other side so preDetectIndexSchemaConflicts
** records the conflict; keep lifted entries so conflicted tables can drop
** their CREATE INDEX actions and restore ours' indexes. */
int mergePreLiftIndexOverAddedColumn(
  struct TableEntry *aOurs, int *pnOurs,
  struct TableEntry *aTheirs, int *pnTheirs,
  SchemaEntry *aAncSchema, int nAncSchema,
  SchemaEntry *aOursSchema, int *pnOursSchema,
  SchemaEntry *aTheirsSchema, int *pnTheirsSchema,
  SchemaMergeAction **ppActions, int *pnActions,
  MergeLiftedIndex **paLifted, int *pnLifted
){
  int side;
  for(side=0; side<2; side++){
    SchemaEntry *aNew = side ? aTheirsSchema : aOursSchema;
    int *pnNew = side ? pnTheirsSchema : pnOursSchema;
    SchemaEntry *aOther = side ? aOursSchema : aTheirsSchema;
    int nOther = side ? *pnOursSchema : *pnTheirsSchema;
    struct TableEntry *aEnt = side ? aTheirs : aOurs;
    int *pnEnt = side ? pnTheirs : pnOurs;
    int i = 0, bMixed = 0;
    while( (i = mergeIndexOverDivergentAdd(aAncSchema, nAncSchema,
                aNew, *pnNew, aOther, nOther, i, 0, &bMixed))>=0 ){
      SchemaMergeAction *pAct;
      MergeLiftedIndex *aNewLifted;
      MergeLiftedIndex *pLift;
      char *zSqlDup;
      int j, rc;
      for(j=0; j<*pnActions; j++){
        if( (*ppActions)[j].zRenameTable && sqlite3_stricmp(
              (*ppActions)[j].zTableName, aNew[i].zTblName)==0 ) break;
      }
      if( j<*pnActions || bMixed
       || findSchemaEntry(aOther, nOther, aNew[i].zName)!=0 ){
        i++;
        continue;
      }
      zSqlDup = sqlite3_mprintf("%s", aNew[i].zSql);
      if( !zSqlDup ) return SQLITE_NOMEM;
      aNewLifted = sqlite3_realloc(*paLifted,
          (*pnLifted+1)*(int)sizeof(MergeLiftedIndex));
      if( !aNewLifted ){
        sqlite3_free(zSqlDup);
        return SQLITE_NOMEM;
      }
      *paLifted = aNewLifted;
      rc = recordSchemaColumnChanges(ppActions, pnActions, aNew[i].zTblName,
                                     0, 0, 0, 0, 0, 0);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zSqlDup);
        return rc;
      }
      pAct = &(*ppActions)[*pnActions-1];
      pAct->azCreateIndexes = sqlite3_malloc(sizeof(char*));
      if( !pAct->azCreateIndexes ){
        sqlite3_free(zSqlDup);
        return SQLITE_NOMEM;
      }
      pAct->azCreateIndexes[0] = zSqlDup;
      pAct->nCreateIndexes = 1;

      pLift = &(*paLifted)[*pnLifted];
      memset(pLift, 0, sizeof(*pLift));
      pLift->isTheirs = side;
      pLift->se = aNew[i];
      for(j=0; j<*pnEnt; j++){
        if( aEnt[j].iTable!=aNew[i].iRootpage ) continue;
        pLift->hasEnt = 1;
        pLift->ent = aEnt[j];
        memmove(&aEnt[j], &aEnt[j+1], (*pnEnt-j-1)*sizeof(aEnt[0]));
        (*pnEnt)--;
        break;
      }
      (*pnLifted)++;
      memmove(&aNew[i], &aNew[i+1], (*pnNew-i-1)*sizeof(aNew[0]));
      (*pnNew)--;
    }
  }
  return SQLITE_OK;
}

int mergeReconcileLiftedIndexes(
  MergeLiftedIndex *aLifted, int nLifted,
  struct TableEntry **paOurs, int *pnOurs,
  SchemaEntry **paOursSchema, int *pnOursSchema,
  struct TableEntry *aMerged, int *pnMerged,
  MergeConflictTable **ppConflictTables, int *pnConflictTables,
  SchemaMergeAction **ppActions, int *pnActions
){
  int k, j, rc;
  for(k=0; k<nLifted; k++){
    MergeLiftedIndex *p = &aLifted[k];
    int bConflict;
    int bTableExists;
    if( !p->se.zTblName || !p->se.zSql ) continue;
    bConflict = hasSchemaConflictTable(
        *ppConflictTables, *pnConflictTables, p->se.zTblName);
    bTableExists = doltliteFindTableByNameNoCase(
        aMerged, *pnMerged, p->se.zTblName)!=0;
    if( !bConflict && bTableExists ) continue;

    for(j=0; j<*pnActions; j++){
      SchemaMergeAction *pAct = &(*ppActions)[j];
      if( pAct->nCreateIndexes==1 && pAct->nAddColumns==0
       && pAct->nDropColumns==0 && pAct->nRenameColumns==0
       && !pAct->zRenameTable && pAct->zTableName
       && sqlite3_stricmp(pAct->zTableName, p->se.zTblName)==0
       && pAct->azCreateIndexes && pAct->azCreateIndexes[0]
       && strcmp(pAct->azCreateIndexes[0], p->se.zSql)==0 ){
        sqlite3_free(pAct->zTableName);
        sqlite3_free(pAct->azCreateIndexes[0]);
        sqlite3_free(pAct->azCreateIndexes);
        memmove(&(*ppActions)[j], &(*ppActions)[j+1],
                (*pnActions - j - 1)*(int)sizeof(SchemaMergeAction));
        (*pnActions)--;
        break;
      }
    }

    if( !p->isTheirs && bTableExists ){
      int added = 0;
      SchemaEntry *aNewSch;
      if( p->se.zName ){
        rc = appendSchemaConflict(ppConflictTables, pnConflictTables,
                                  p->se.zTblName, p->se.zName, &added);
        if( rc!=SQLITE_OK ) return rc;
      }
      aNewSch = sqlite3_realloc(*paOursSchema,
          (*pnOursSchema + 1)*(int)sizeof(SchemaEntry));
      if( !aNewSch ) return SQLITE_NOMEM;
      *paOursSchema = aNewSch;
      aNewSch[(*pnOursSchema)++] = p->se;
      memset(&p->se, 0, sizeof(p->se));

      if( p->hasEnt ){
        struct TableEntry *aNewOurs;
        struct TableEntry mergedEnt = p->ent;
        if( mergedEnt.zName ){
          mergedEnt.zName = sqlite3_mprintf("%s", mergedEnt.zName);
          if( !mergedEnt.zName ) return SQLITE_NOMEM;
        }
        aNewOurs = sqlite3_realloc(*paOurs,
            (*pnOurs + 1)*(int)sizeof(struct TableEntry));
        if( !aNewOurs ){
          sqlite3_free(mergedEnt.zName);
          return SQLITE_NOMEM;
        }
        *paOurs = aNewOurs;
        aNewOurs[(*pnOurs)++] = p->ent;
        aMerged[(*pnMerged)++] = mergedEnt;
        memset(&p->ent, 0, sizeof(p->ent));
        p->hasEnt = 0;
      }
    }
  }
  return SQLITE_OK;
}

#define MERGE_TOK_OTHER  0
#define MERGE_TOK_COLUMN 1
#define MERGE_TOK_TABLE  2

static int mergeTokenIsQuoted(const char *z, int nTok){
  return nTok>=2 && (*z=='"' || *z=='`' || *z=='[');
}

static int mergeIsFallbackIdent(int type){
  return type==TK_ID || type==TK_JOIN_KW || type==TK_WINDOW || type==TK_OVER
      || sqlite3ParserFallback(type)==TK_ID;
}

static int mergePrevExpectsExpr(int prevType){
  switch( prevType ){
    case 0:
    case TK_DOT:
    case TK_COMMA:
    case TK_LP:
    case TK_SELECT:
    case TK_WHERE:
    case TK_AND:
    case TK_OR:
    case TK_NOT:
    case TK_SET:
    case TK_EQ:
    case TK_NE:
    case TK_LT:
    case TK_LE:
    case TK_GT:
    case TK_GE:
    case TK_PLUS:
    case TK_MINUS:
    case TK_STAR:
    case TK_SLASH:
    case TK_REM:
    case TK_CONCAT:
    case TK_BITAND:
    case TK_BITOR:
    case TK_LSHIFT:
    case TK_RSHIFT:
    case TK_BITNOT:
    case TK_CASE:
    case TK_WHEN:
    case TK_THEN:
    case TK_ELSE:
    case TK_HAVING:
    case TK_ON:
    case TK_BY:
    case TK_LIMIT:
    case TK_IN:
    case TK_IS:
    case TK_BETWEEN:
    case TK_DISTINCT:
    case TK_ALL:
    case TK_VALUES:
    case TK_RETURNING:
    case TK_COLLATE:
    case TK_BEGIN:
    case TK_SEMI:
      return 1;
    default:
      return 0;
  }
}

static int mergeIsFallbackKeywordUse(
  int type, int prevType, int nextType, int caseDepth
){
  switch( type ){
    case TK_END:
      return prevType==TK_SEMI || (caseDepth>0 && prevType!=TK_DOT);
    case TK_ROW:
      return prevType==TK_EACH || nextType==TK_BETWEEN
          || nextType==TK_UNBOUNDED || nextType==TK_CURRENT;
    case TK_ROWS:
    case TK_RANGE:
    case TK_GROUPS:
      return nextType==TK_BETWEEN || nextType==TK_UNBOUNDED
          || nextType==TK_CURRENT;
    case TK_EACH:
      return prevType==TK_FOR;
    case TK_FOR:
      return nextType==TK_EACH;
    case TK_BEGIN:
      return prevType!=TK_DOT && !mergePrevExpectsExpr(prevType);
    case TK_BY:
      return prevType==TK_ORDER || prevType==TK_GROUP
          || prevType==TK_PARTITION;
    case TK_ASC:
    case TK_DESC:
    case TK_OFFSET:
    case TK_LIKE_KW:
    case TK_MATCH:
    case TK_PRECEDING:
    case TK_FOLLOWING:
    case TK_WINDOW:
      return !mergePrevExpectsExpr(prevType);
    case TK_NULLS:
      return nextType==TK_FIRST || nextType==TK_LAST;
    case TK_FIRST:
    case TK_LAST:
      return prevType==TK_NULLS;
    case TK_ABORT:
    case TK_FAIL:
    case TK_IGNORE:
    case TK_ROLLBACK:
      return prevType==TK_OR;
    case TK_REPLACE:
      return prevType==TK_OR || nextType==TK_INTO;
    case TK_CONFLICT:
      return prevType==TK_ON;
    case TK_DO:
      return nextType==TK_NOTHING || nextType==TK_UPDATE;
    case TK_JOIN_KW:
      return nextType==TK_JOIN || nextType==TK_JOIN_KW;
    case TK_WITH:
      return prevType==0 || prevType==TK_AS || prevType==TK_SEMI
          || prevType==TK_BEGIN || prevType==TK_LP;
    case TK_RECURSIVE:
      return prevType==TK_WITH;
    case TK_OVER:
      return nextType==TK_LP
          || (!mergePrevExpectsExpr(prevType) && nextType==TK_ID);
    case TK_PARTITION:
      return nextType==TK_BY;
    case TK_CURRENT:
      return nextType==TK_ROW;
    case TK_UNBOUNDED:
      return nextType==TK_PRECEDING || nextType==TK_FOLLOWING;
    case TK_EXCLUDE:
      return nextType==TK_NO || nextType==TK_CURRENT
          || nextType==TK_GROUP || nextType==TK_TIES;
    case TK_NO:
      return prevType==TK_EXCLUDE || nextType==TK_ACTION;
    case TK_OTHERS:
      return prevType==TK_NO;
    case TK_TIES:
      return prevType==TK_EXCLUDE;
    case TK_CAST:
    case TK_RAISE:
      return nextType==TK_LP;
    case TK_IF:
      return nextType==TK_NOT || nextType==TK_EXISTS;
    default:
      return 0;
  }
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

typedef struct MergeTokScanner MergeTokScanner;
struct MergeTokScanner {
  int hdrKind;       /* 0=none, 1=index, 2=view, 3=trigger */
  int hdrState;
  int inBody;
  int bIndexBody;
  int bTrigger;
  int inWhen;
  int parenDepth;
  int caseDepth;
  int afterCollate;
  int afterAs;
  int expectTable;
  int afterTableName;
  u32 fromMask;
  int prevType;
};

static void mergeTokScannerInit(MergeTokScanner *s, const char *zSql){
  const char *p = zSql ? zSql : "";
  int t = 0, n;
  memset(s, 0, sizeof(*s));
  n = mergeIndexNextToken(&p, &t);
  if( n<=0 || t!=TK_CREATE ){ s->inBody = 1; return; }
  p += n;
  n = mergeIndexNextToken(&p, &t);
  if( n>0 && (t==TK_TEMP || t==TK_UNIQUE) ){
    p += n;
    n = mergeIndexNextToken(&p, &t);
  }
  if( n<=0 ){ s->inBody = 1; return; }
  if( t==TK_INDEX ){ s->hdrKind = 1; }
  else if( t==TK_VIEW ){ s->hdrKind = 2; }
  else if( t==TK_TRIGGER ){ s->hdrKind = 3; s->bTrigger = 1; }
  else { s->inBody = 1; }
}

static int mergeTokScannerStep(
  MergeTokScanner *s,
  const char *z,
  int nTok,
  int type,
  int nextType
){
  int bQuoted = mergeTokenIsQuoted(z, nTok);
  int bIdent = bQuoted || mergeIsFallbackIdent(type);
  int role = MERGE_TOK_OTHER;

  if( type==TK_SPACE || type==TK_COMMENT ) return MERGE_TOK_OTHER;

  if( !s->inBody ){
    if( s->hdrKind==1 ){
      if( type==TK_LP ){
        s->inBody = 1;
        s->bIndexBody = 1;
        s->parenDepth = 1;
      }else if( s->hdrState==0 && type==TK_ON ){
        s->hdrState = 1;
      }else if( s->hdrState==1 ){
        if( nextType==TK_DOT ) s->hdrState = 2;
        else { role = MERGE_TOK_TABLE; s->hdrState = 3; }
      }else if( s->hdrState==2 && type==TK_DOT ){
        s->hdrState = 1;
      }
    }else if( s->hdrKind==2 ){
      if( type==TK_LP ) s->parenDepth++;
      else if( type==TK_RP && s->parenDepth>0 ) s->parenDepth--;
      else if( type==TK_AS && s->parenDepth==0 ) s->inBody = 1;
    }else if( s->hdrKind==3 ){
      if( s->hdrState==0 ){
        if( type==TK_UPDATE ) s->hdrState = 10;
        else if( type==TK_ON ) s->hdrState = 20;
      }else if( s->hdrState==10 ){
        if( type==TK_OF ) s->hdrState = 11;
        else if( type==TK_ON ) s->hdrState = 20;
      }else if( s->hdrState==11 ){
        if( type==TK_ON ) s->hdrState = 20;
        else if( type!=TK_COMMA && bIdent ) role = MERGE_TOK_COLUMN;
      }else if( s->hdrState==20 ){
        if( nextType==TK_DOT ) s->hdrState = 21;
        else { role = MERGE_TOK_TABLE; s->hdrState = 30; }
      }else if( s->hdrState==21 && type==TK_DOT ){
        s->hdrState = 20;
      }else if( s->hdrState==30 ){
        if( type==TK_WHEN ){ s->inBody = 1; s->inWhen = 1; }
        else if( type==TK_BEGIN ){ s->inBody = 1; s->inWhen = 0; }
      }
    }
    s->prevType = type;
    return role;
  }

  if( s->inWhen && type==TK_BEGIN && s->parenDepth==0 ){
    s->inWhen = 0;
    s->prevType = type;
    return MERGE_TOK_OTHER;
  }

  if( s->afterCollate ){
    s->afterCollate = 0;
    s->prevType = type;
    return MERGE_TOK_OTHER;
  }
  if( type==TK_COLLATE ){
    s->afterCollate = 1;
    s->prevType = type;
    return MERGE_TOK_OTHER;
  }

  if( s->afterAs ){
    s->afterAs = 0;
    s->prevType = type;
    return MERGE_TOK_OTHER;
  }

  if( s->bIndexBody ){
    if( type==TK_LP ) s->parenDepth++;
    else if( type==TK_RP && s->parenDepth>0 ) s->parenDepth--;
    else if( !bQuoted && type==TK_CASE ) s->caseDepth++;
    else if( !bQuoted && type==TK_END && s->caseDepth>0 && s->prevType!=TK_DOT ){
      s->caseDepth--;
    }else if( type==TK_AS ){
      s->afterAs = 1;
    }else if( bIdent && nextType!=TK_LP && nextType!=TK_DOT
           && (bQuoted || type==TK_ID
               || !mergeIsFallbackKeywordUse(type, s->prevType, nextType,
                                             s->caseDepth)) ){
      role = MERGE_TOK_COLUMN;
    }
    s->prevType = type;
    return role;
  }

  if( s->expectTable==2 ){
    if( type==TK_OR ){
      s->expectTable = 3;
      s->prevType = type;
      return MERGE_TOK_OTHER;
    }
    s->expectTable = 1;
  }else if( s->expectTable==3 ){
    s->expectTable = 1;
    s->prevType = type;
    return MERGE_TOK_OTHER;
  }else if( s->expectTable==4 ){
    if( type==TK_DOT ) s->expectTable = 1;
    else s->expectTable = 0;
    s->prevType = type;
    return MERGE_TOK_OTHER;
  }

  if( s->expectTable==1 ){
    if( type==TK_LP ){
      s->expectTable = 0;
      s->parenDepth++;
      s->prevType = type;
      return MERGE_TOK_OTHER;
    }
    if( bIdent && (bQuoted || type==TK_ID
                   || !mergeIsFallbackKeywordUse(type, s->prevType, nextType,
                                                 s->caseDepth)) ){
      if( nextType==TK_LP ){
        s->expectTable = 0;
      }else if( nextType==TK_DOT ){
        s->expectTable = 4;
      }else{
        role = MERGE_TOK_TABLE;
        s->expectTable = 0;
        s->afterTableName = 1;
      }
      s->prevType = type;
      return role;
    }
    s->expectTable = 0;
  }

  if( s->afterTableName ){
    s->afterTableName = 0;
    if( type==TK_AS ){
      s->afterAs = 1;
      s->prevType = type;
      return MERGE_TOK_OTHER;
    }
    if( bIdent
     && (bQuoted || type==TK_ID
         || !mergeIsFallbackKeywordUse(type, s->prevType, nextType,
                                       s->caseDepth))
     && type!=TK_JOIN_KW ){
      s->prevType = type;
      return MERGE_TOK_OTHER;
    }
  }

  if( type==TK_LP ){
    s->parenDepth++;
  }else if( type==TK_RP ){
    if( s->parenDepth<32 ) s->fromMask &= ~(1u << s->parenDepth);
    if( s->parenDepth>0 ) s->parenDepth--;
  }else if( !bQuoted && type==TK_CASE ){
    s->caseDepth++;
  }else if( !bQuoted && type==TK_END
         && (s->prevType==TK_SEMI || (s->caseDepth>0 && s->prevType!=TK_DOT)) ){
    if( s->caseDepth>0 && s->prevType!=TK_SEMI ) s->caseDepth--;
  }else if( type==TK_AS ){
    s->afterAs = 1;
  }else if( type==TK_FROM ){
    s->expectTable = 1;
    if( s->parenDepth<32 ) s->fromMask |= (1u << s->parenDepth);
  }else if( type==TK_JOIN || type==TK_INTO ){
    s->expectTable = 1;
  }else if( type==TK_UPDATE && s->prevType!=TK_DO ){
    s->expectTable = 2;
  }else if( type==TK_COMMA ){
    if( s->parenDepth<32 && (s->fromMask & (1u << s->parenDepth)) ){
      s->expectTable = 1;
    }
  }else if( type==TK_WHERE || type==TK_GROUP || type==TK_HAVING
         || type==TK_ORDER || type==TK_LIMIT || type==TK_UNION
         || type==TK_EXCEPT || type==TK_INTERSECT || type==TK_SEMI
         || type==TK_WINDOW || type==TK_SET || type==TK_VALUES
         || type==TK_SELECT ){
    if( s->parenDepth<32 ) s->fromMask &= ~(1u << s->parenDepth);
  }else if( s->prevType!=TK_DOT && nextType==TK_DOT && bIdent ){
    if( !(s->bTrigger && !bQuoted && nTok==3
          && (sqlite3_strnicmp(z, "NEW", 3)==0
           || sqlite3_strnicmp(z, "OLD", 3)==0)) ){
      role = MERGE_TOK_TABLE;
    }
  }else if( bIdent && nextType!=TK_LP
         && (bQuoted || type==TK_ID
             || !mergeIsFallbackKeywordUse(type, s->prevType, nextType,
                                           s->caseDepth)) ){
    role = MERGE_TOK_COLUMN;
  }

  s->prevType = type;
  return role;
}

static int mergeSqlNamesRole(
  const char *zSql,
  const char *zName,
  int wantRole
){
  MergeTokScanner sc;
  const char *z;
  int nName;

  if( !zSql || !zName || !zName[0] ) return 0;
  nName = (int)strlen(zName);
  mergeTokScannerInit(&sc, zSql);
  z = zSql;
  while( *z ){
    int type, nTok = sqlite3GetToken((const u8*)z, &type);
    int role;
    if( nTok<=0 ) break;
    role = mergeTokScannerStep(&sc, z, nTok, type,
                               mergeNextNonTriviaType(z + nTok));
    if( role==wantRole && mergeIdentifiersEqual(z, nTok, zName, nName, 0) ){
      return 1;
    }
    z += nTok;
  }
  return 0;
}

int mergeSqlNamesColumn(const char *zSql, const char *zType,
                        const char *zColumn){
  (void)zType;
  return mergeSqlNamesRole(zSql, zColumn, MERGE_TOK_COLUMN);
}

int mergeSqlNamesTable(const char *zSql, const char *zType,
                       const char *zTable){
  (void)zType;
  return mergeSqlNamesRole(zSql, zTable, MERGE_TOK_TABLE);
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
    if( (!mergeTokenIsQuoted(a, nA) && !mergeIsFallbackIdent(aType))
     || (!mergeTokenIsQuoted(s, nS) && !mergeIsFallbackIdent(sType)) ){
      return 0;
    }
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
  int wantRole,
  char **az,
  int n
){
  sqlite3_str *pOut = sqlite3_str_new(0);
  MergeTokScanner sc;
  const char *z = zSql ? zSql : "";
  if( !pOut ) return 0;
  mergeTokScannerInit(&sc, z);
  while( *z ){
    int type, i, role;
    int nTok = sqlite3GetToken((const u8*)z, &type);
    const char *zRep = 0;
    if( nTok<=0 ) break;
    role = mergeTokScannerStep(&sc, z, nTok, type,
                               mergeNextNonTriviaType(z + nTok));
    if( role==wantRole ){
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
      if( !mergeTokenIsQuoted(z, nTok) && newType==TK_ID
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
  (void)zType;
  return mergeRewriteTokens(zSql, MERGE_TOK_COLUMN, az, n);
}

char *mergeRewriteIdent(
  const char *zSql,
  const char *zOld,
  const char *zNew
){
  char *az[2];
  az[0] = (char*)zNew;
  az[1] = (char*)zOld;
  return mergeRewriteTokens(zSql, MERGE_TOK_TABLE, az, 2);
}

#endif
