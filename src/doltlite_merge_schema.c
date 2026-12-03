#ifdef DOLTLITE_PROLLY

#include "doltlite_merge_int.h"
#include "vdbeInt.h"

#define SCHEMA_IR_OTHER 0
#define SCHEMA_IR_FK    1
#define SCHEMA_IR_CHECK 2

typedef struct SchemaIr SchemaIr;
struct SchemaIr {
  ParsedColumn *aCols;
  int nCols;
  char *zFkSig;
  char *zCheckSig;
  int hasFk;
  int hasCheck;
};

static int schemaIrBuild(const char *zSql, SchemaIr *pIr);

int parseColumns(
  const char *zSql,
  ParsedColumn **ppCols, int *pnCols
){
  SchemaIr ir;
  int rc;

  *ppCols = 0;
  *pnCols = 0;
  rc = schemaIrBuild(zSql, &ir);
  if( rc!=SQLITE_OK ) return rc;
  *ppCols = ir.aCols;
  *pnCols = ir.nCols;
  sqlite3_free(ir.zFkSig);
  sqlite3_free(ir.zCheckSig);
  return SQLITE_OK;
}

void freeColumns(ParsedColumn *aCols, int nCols){
  int i;
  for(i=0; i<nCols; i++){
    sqlite3_free(aCols[i].zName);
    sqlite3_free(aCols[i].zDef);
  }
  sqlite3_free(aCols);
}

int parsedColumnIndexByName(
  ParsedColumn *aCols,
  int nCols,
  const char *zName
){
  int i;
  for(i=0; i<nCols; i++){
    if( aCols[i].zName && zName
     && sqlite3_stricmp(aCols[i].zName, zName)==0 ){
      return i;
    }
  }
  return -1;
}

/* Omitted trailing fields are NULL. VIRTUAL slots are not compared. */
int mergeStoredFieldsEqual(
  const u8 *pA, int nA, const DoltliteRecordInfo *pAi, int iA,
  const u8 *pB, int nB, const DoltliteRecordInfo *pBi, int iB
){
  int aNull, bNull;
  if( iA<0 || iB<0 ) return 1;
  aNull = iA>=pAi->nField || pAi->aType[iA]==0;
  bNull = iB>=pBi->nField || pBi->aType[iB]==0;
  if( aNull || bNull ) return aNull && bNull;
  return doltliteFieldValuesEqual(
      pAi->aType[iA], pA, nA, pAi->aOffset[iA],
      pBi->aType[iB], pB, nB, pBi->aOffset[iB]);
}

int mergeLoadReaderColumns(
  const char *zSql, const char *zTable, DoltliteColInfo *ci
){
  sqlite3 *tmp = 0;
  int rc;
  memset(ci, 0, sizeof(*ci));
  if( !zSql || !zTable ) return SQLITE_OK;
  rc = sqlite3_open(":memory:", &tmp);
  if( rc==SQLITE_OK ){
    /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
    tmp->mDbFlags |= DBFLAG_DoltliteDump;
    rc = sqlite3_exec(tmp, zSql, 0, 0, 0);
  }
  if( rc==SQLITE_OK ) rc = doltliteGetReaderColumnNames(tmp, zTable, ci);
  if( tmp ) sqlite3_close(tmp);
  return rc;
}

int mergeReaderRecordSlot(const DoltliteColInfo *ci, int i){
  if( !ci || i<0 || i>=ci->nCol ) return -1;
  return ci->aColToRec ? ci->aColToRec[i] : i;
}

typedef struct MergeReaddedColumn MergeReaddedColumn;
struct MergeReaddedColumn {
  int iNameSlot;
  int seenSlot;
  int seenName;
};

int mergeMapUnmatchedColumns(
  sqlite3 *db,
  const ProllyHash *pAncRoot,
  const ProllyHash *pSideRoot,
  u8 ancFlags, u8 sideFlags,
  const char *zAncSql, const char *zSideSql, const char *zTable,
  int *aSideAnc, int nSide, char **pzErrMsg
){
  ParsedColumn *aAnc = 0, *aSide = 0;
  int nAnc = 0, nParsed = 0;
  DoltliteColInfo ancCi, sideCi;
  DoltliteRecordInfo ancInfo, sideInfo;
  ProllyCursor ancCur, sideCur;
  u8 *aCandidate = 0;
  MergeReaddedColumn *aReadded = 0;
  int i, k, j, res, rc, bPending = 0, bReadded = 0, bCleared, curInit = 0, nLone;
  int *aLone = 0;
  u8 *aLost = 0;
  const char *zAmbiguous = 0;

  memset(&ancCi, 0, sizeof(ancCi));
  memset(&sideCi, 0, sizeof(sideCi));
  doltliteRecordInfoInit(&ancInfo);
  doltliteRecordInfoInit(&sideInfo);
  rc = parseColumns(zAncSql, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(zSideSql, &aSide, &nParsed);
  if( rc!=SQLITE_OK || nParsed!=nSide || nAnc==0 ) goto done;
  aCandidate = sqlite3_malloc64((u64)nSide * nAnc);
  aReadded = sqlite3_malloc64((u64)nSide * sizeof(*aReadded));
  aLone = sqlite3_malloc64((u64)nSide * (sizeof(int)+1));
  if( !aCandidate || !aReadded || !aLone ){ rc = SQLITE_NOMEM; goto done; }
  aLost = (u8*)&aLone[nSide];
  memset(aCandidate, 0, (size_t)nSide * nAnc);
  memset(aReadded, 0, (size_t)nSide * sizeof(*aReadded));
  for(i=0; i<nSide; i++) aReadded[i].iNameSlot = -1;
  if( nSide>nAnc ){
    for(i=0; i<nAnc; i++){
      if( !parsedColumnDefinitionsMatch(&aSide[i], &aAnc[i]) ) break;
    }
    if( i==nAnc ){
      for(i=0; i<nAnc; i++){
        if( aSideAnc[i]>=0 ) continue;
        k = parsedColumnIndexByName(aSide, nSide, aAnc[i].zName);
        if( k<nAnc || aSideAnc[k]!=i ) continue;
        aReadded[i].iNameSlot = k;
        bReadded = 1;
      }
    }
  }
  do {
    bCleared = 0;
    bPending = bReadded;
    nLone = 0;
    for(i=0; i<nSide; i++){
      aLone[i] = -1;
      for(k=0; k<nAnc; k++){
        if( aCandidate[i*nAnc+k]==1 ) aCandidate[i*nAnc+k] = 0;
      }
    }
    for(i=0; i<nSide; i++){
      int nHit = 0, hit = -1, first = 0, end = nAnc;
      if( aSideAnc[i]>=0 || aReadded[i].iNameSlot>=0 ) continue;
      for(j=i-1; j>=0; j--){
        if( aSideAnc[j]>=0 ){ first = aSideAnc[j]+1; break; }
      }
      for(j=i+1; j<nSide; j++){
        if( aSideAnc[j]>=0 ){ end = aSideAnc[j]; break; }
      }
      for(k=first; k<end; k++){
        for(j=0; j<nSide && aSideAnc[j]!=k; j++){}
        if( j<nSide || aCandidate[i*nAnc+k]==2
         || !parsedColumnDefinitionsMatch(&aSide[i], &aAnc[k]) ){
          continue;
        }
        aCandidate[i*nAnc+k] = 1;
        nHit++;
        hit = k;
      }
      if( nHit==1 ){
        aSideAnc[i] = hit;
        aCandidate[i*nAnc+hit] = 0;
      }else if( nHit>1 ){
        bPending = 1;
      }
    }
    for(i=0; i<nSide; i++){
      if( aSideAnc[i]>=0 && aSideAnc[i]<nAnc && aReadded[i].iNameSlot<0
       && sqlite3_stricmp(aSide[i].zName, aAnc[aSideAnc[i]].zName)!=0 ){
        aLone[i] = aSideAnc[i];
        nLone++;
      }
    }
    if( nLone ){
      int bLost = 0;
      rc = mergeRenamedValuesLost(db, pAncRoot, pSideRoot, ancFlags, sideFlags,
          zAncSql, zSideSql, zTable, aLone, aLost, &bLost);
      if( rc!=SQLITE_OK ) goto done;
      for(i=0; bLost && i<nSide; i++){
        if( aLone[i]>=0 && aLost[i] ){
          aCandidate[i*nAnc+aLone[i]] = 2;
          aSideAnc[i] = -1;
          bCleared = 1;
        }
      }
    }
  } while( bCleared );
  if( !bPending ) goto done;
  rc = mergeLoadReaderColumns(zAncSql, zTable, &ancCi);
  if( rc==SQLITE_OK ) rc = mergeLoadReaderColumns(zSideSql, zTable, &sideCi);
  if( rc!=SQLITE_OK ) goto done;
  if( ancCi.nCol!=nAnc || sideCi.nCol!=nSide ){
    rc = SQLITE_ERROR;
    goto done;
  }
  if( !prollyHashIsEmpty(pAncRoot) && !prollyHashIsEmpty(pSideRoot)
   && ((ancFlags ^ sideFlags) & PROLLY_NODE_INTKEY)==0 ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyCache *cache = doltliteGetCache(db);
    prollyCursorInit(&ancCur, cs, cache, pAncRoot, ancFlags);
    prollyCursorInit(&sideCur, cs, cache, pSideRoot, sideFlags);
    curInit = 1;
    rc = prollyCursorFirst(&ancCur, &res);
    while( rc==SQLITE_OK && !res && prollyCursorIsValid(&ancCur) ){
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
        if( nAncVal>0 ){
          rc = doltliteParseRecordStrict(pAncVal, nAncVal, &ancInfo);
        }
        if( rc==SQLITE_OK && nSideVal>0 ){
          rc = doltliteParseRecordStrict(pSideVal, nSideVal, &sideInfo);
        }
        if( rc!=SQLITE_OK ) break;
        for(i=0; i<nSide; i++){
          if( aReadded[i].iNameSlot>=0 ){
            int bySlot = mergeStoredFieldsEqual(
                pSideVal, nSideVal, &sideInfo, mergeReaderRecordSlot(&sideCi, i),
                pAncVal, nAncVal, &ancInfo, mergeReaderRecordSlot(&ancCi, i));
            int byName = mergeStoredFieldsEqual(
                pSideVal, nSideVal, &sideInfo,
                mergeReaderRecordSlot(&sideCi, aReadded[i].iNameSlot),
                pAncVal, nAncVal, &ancInfo, mergeReaderRecordSlot(&ancCi, i));
            if( bySlot && !byName ) aReadded[i].seenSlot = 1;
            if( byName && !bySlot ) aReadded[i].seenName = 1;
            continue;
          }
          for(k=0; k<nAnc; k++){
            if( aCandidate[i*nAnc+k]==1
             && !mergeStoredFieldsEqual(
                  pSideVal, nSideVal, &sideInfo, mergeReaderRecordSlot(&sideCi, i),
                  pAncVal, nAncVal, &ancInfo, mergeReaderRecordSlot(&ancCi, k)) ){
              aCandidate[i*nAnc+k] = 2;
            }
          }
        }
      }
      rc = prollyCursorNext(&ancCur);
    }
  }
  if( rc!=SQLITE_OK ) goto done;
  for(i=0; i<nSide; i++){
    int nHit = 0, hit = -1, bPossible = 0, first = 0, end = nAnc;
    if( aReadded[i].iNameSlot>=0 ){
      if( aReadded[i].seenSlot==aReadded[i].seenName ){
        zAmbiguous = aSide[i].zName;
        rc = SQLITE_ERROR;
        goto done;
      }
      if( aReadded[i].seenSlot ){
        aSideAnc[aReadded[i].iNameSlot] = -1;
        aSideAnc[i] = i;
      }
      continue;
    }
    if( aSideAnc[i]>=0 ) continue;
    for(j=i-1; j>=0; j--){
      if( aSideAnc[j]>=0 ){ first = aSideAnc[j]+1; break; }
    }
    for(j=i+1; j<nSide; j++){
      if( aSideAnc[j]>=0 ){ end = aSideAnc[j]; break; }
    }
    for(k=first; k<end; k++){
      if( aCandidate[i*nAnc+k] ) bPossible = 1;
      if( aCandidate[i*nAnc+k]==1 ){ nHit++; hit = k; }
    }
    if( !bPossible || nHit==0 ) continue;
    if( nHit>1 ){
      zAmbiguous = aSide[i].zName;
      rc = SQLITE_ERROR;
      goto done;
    }
    for(j=0; j<nSide; j++){
      if( aSideAnc[j]==hit ){
        zAmbiguous = aSide[i].zName;
        rc = SQLITE_ERROR;
        goto done;
      }
    }
    aSideAnc[i] = hit;
  }
done:
  if( zAmbiguous && pzErrMsg ){
    sqlite3_free(*pzErrMsg);
    *pzErrMsg = sqlite3_mprintf(
        "cannot merge: column '%s' in table '%s' has ambiguous ancestry",
        zAmbiguous, zTable);
    if( !*pzErrMsg ) rc = SQLITE_NOMEM;
  }
  if( curInit ){
    prollyCursorClose(&ancCur);
    prollyCursorClose(&sideCur);
  }
  doltliteRecordInfoClear(&ancInfo);
  doltliteRecordInfoClear(&sideInfo);
  doltliteFreeColInfo(&ancCi);
  doltliteFreeColInfo(&sideCi);
  freeColumns(aAnc, nAnc);
  freeColumns(aSide, nParsed);
  sqlite3_free(aCandidate);
  sqlite3_free(aReadded);
  sqlite3_free(aLone);
  return rc;
}

void mergeMapColumnsToAncestor(
  ParsedColumn *aAnc, int nAnc,
  ParsedColumn *aSide, int nSide,
  int *aSideAnc
){
  int i, start = 0, last = -1;
  for(i=0; i<nSide; i++){
    aSideAnc[i] = parsedColumnIndexByName(aAnc, nAnc, aSide[i].zName);
  }
  while( start<nSide ){
    int end = start, next, nMissing = 0, k;
    if( aSideAnc[start]>=0 ){ last = aSideAnc[start++]; continue; }
    while( end<nSide && aSideAnc[end]<0 ) end++;
    next = end<nSide ? aSideAnc[end] : nAnc;
    for(k=last+1; k<next; k++){
      if( parsedColumnIndexByName(aSide, nSide, aAnc[k].zName)<0 ) nMissing++;
    }
    if( nMissing==end-start && nMissing>0 ){
      int bUnique = 1, k2;
      i = start;
      for(k=last+1; k<next && bUnique; k++){
        if( parsedColumnIndexByName(aSide, nSide, aAnc[k].zName)>=0 ) continue;
        if( !parsedColumnDefinitionsMatch(&aSide[i], &aAnc[k]) ) bUnique = 0;
        for(k2=k+1; k2<next && bUnique; k2++){
          if( parsedColumnIndexByName(aSide, nSide, aAnc[k2].zName)<0
           && parsedColumnDefinitionsMatch(&aAnc[k], &aAnc[k2]) ) bUnique = 0;
        }
        i++;
      }
      if( bUnique ){
        i = start;
        for(k=last+1; k<next; k++){
          if( parsedColumnIndexByName(aSide, nSide, aAnc[k].zName)<0 ){
            aSideAnc[i++] = k;
          }
        }
      }
    }
    start = end;
  }
}

static ParsedColumn *findColumn(ParsedColumn *aCols, int nCols, const char *zName){
  int i = parsedColumnIndexByName(aCols, nCols, zName);
  return i>=0 ? &aCols[i] : 0;
}

static int schemaGetToken(
  const char *z,
  const char *zEnd,
  int *pType,
  int *pnToken
){
  i64 n;
  if( z>=zEnd ) return SQLITE_CORRUPT;
  n = sqlite3GetToken((const u8*)z, pType);
  if( n<=0 || n>zEnd-z || *pType==TK_ILLEGAL ) return SQLITE_CORRUPT;
  *pnToken = (int)n;
  return SQLITE_OK;
}

static int schemaNextSignificantToken(
  const char *z,
  const char *zEnd,
  const char **pzToken,
  int *pType,
  int *pnToken
){
  int rc;
  while( z<zEnd ){
    rc = schemaGetToken(z, zEnd, pType, pnToken);
    if( rc!=SQLITE_OK ) return rc;
    if( *pType!=TK_SPACE && *pType!=TK_COMMENT ){
      *pzToken = z;
      return SQLITE_OK;
    }
    z += *pnToken;
  }
  return SQLITE_CORRUPT;
}

static const char *schemaSkipTrivia(const char *z, const char *zEnd){
  int type, n;
  while( z<zEnd && schemaGetToken(z, zEnd, &type, &n)==SQLITE_OK
      && (type==TK_SPACE || type==TK_COMMENT) ){
    z += n;
  }
  return z;
}

static int schemaTokensEquivalent(
  const char *zLeft,
  const char *zLeftEnd,
  const char *zRight,
  const char *zRightEnd
){
  while( 1 ){
    int leftType, leftLen;
    int rightType, rightLen;
    zLeft = schemaSkipTrivia(zLeft, zLeftEnd);
    zRight = schemaSkipTrivia(zRight, zRightEnd);
    if( zLeft==zLeftEnd || zRight==zRightEnd ){
      return zLeft==zLeftEnd && zRight==zRightEnd;
    }
    if( schemaGetToken(zLeft, zLeftEnd, &leftType, &leftLen)!=SQLITE_OK
     || schemaGetToken(zRight, zRightEnd, &rightType, &rightLen)!=SQLITE_OK
     || leftType!=rightType || leftLen!=rightLen ){
      return 0;
    }
    if( leftType==TK_STRING || leftType==TK_BLOB
     || leftType==TK_INTEGER || leftType==TK_FLOAT ){
      if( memcmp(zLeft, zRight, leftLen)!=0 ) return 0;
    }else if( sqlite3_strnicmp(zLeft, zRight, leftLen)!=0 ){
      return 0;
    }
    zLeft += leftLen;
    zRight += rightLen;
  }
}

int schemaDefinitionsEquivalent(const char *zLeft, const char *zRight){
  return schemaTokensEquivalent(
      zLeft, zLeft + strlen(zLeft), zRight, zRight + strlen(zRight));
}

static int schemaSkipParenthesized(
  const char *z,
  const char *zEnd,
  const char **pzAfter
){
  int depth = 0;
  while( z<zEnd ){
    int type, n;
    int rc = schemaGetToken(z, zEnd, &type, &n);
    if( rc!=SQLITE_OK ) return rc;
    if( type==TK_LP ){
      depth++;
    }else if( type==TK_RP ){
      if( --depth==0 ){
        *pzAfter = z + n;
        return SQLITE_OK;
      }
      if( depth<0 ) return SQLITE_CORRUPT;
    }
    z += n;
  }
  return SQLITE_CORRUPT;
}

static int schemaSegmentIsTableConstraint(
  const char *s,
  const char *e,
  int *pIsConstraint
){
  const char *zToken;
  int type, n;
  int rc = schemaNextSignificantToken(s, e, &zToken, &type, &n);
  if( rc!=SQLITE_OK ) return rc;
  *pIsConstraint = type==TK_PRIMARY || type==TK_UNIQUE || type==TK_CHECK
                || type==TK_FOREIGN || type==TK_CONSTRAINT;
  return SQLITE_OK;
}

static const char *schemaColumnDefinitionTail(const char *zDef){
  const char *zEnd = zDef + strlen(zDef);
  const char *zToken = zDef;
  int type, n;
  if( schemaNextSignificantToken(zDef, zEnd, &zToken, &type, &n)!=SQLITE_OK ){
    return zEnd;
  }
  return schemaSkipTrivia(zToken + n, zEnd);
}

static int schemaTokenNamesColumn(const char *z, int n, const char *zName){
  char q = 0;
  int i = 0, j = 0;
  if( n>=2 && (*z=='"' || *z=='`' || *z=='[') ){
    q = *z=='[' ? 0 : *z;
    z++;
    n -= 2;
  }
  while( i<n && zName[j] ){
    if( tolower((unsigned char)z[i])!=tolower((unsigned char)zName[j]) ){
      return 0;
    }
    if( q && z[i]==q && i+1<n && z[i+1]==q ) i++;
    i++;
    j++;
  }
  return i==n && zName[j]==0;
}

/* A renamed column's own CHECK names it, so the rename rewrites the
** definition. Equal when the only difference is each column naming itself. */
static int schemaTailsEquivalentRenamed(
  const char *zL, const char *zNameL,
  const char *zR, const char *zNameR
){
  const char *zLEnd = zL + strlen(zL);
  const char *zREnd = zR + strlen(zR);
  while( 1 ){
    int lType, lLen, rType, rLen;
    zL = schemaSkipTrivia(zL, zLEnd);
    zR = schemaSkipTrivia(zR, zREnd);
    if( zL==zLEnd || zR==zREnd ) return zL==zLEnd && zR==zREnd;
    if( schemaGetToken(zL, zLEnd, &lType, &lLen)!=SQLITE_OK
     || schemaGetToken(zR, zREnd, &rType, &rLen)!=SQLITE_OK ){
      return 0;
    }
    if( !schemaTokensEquivalent(zL, zL+lLen, zR, zR+rLen)
     && !(lType==TK_ID && rType==TK_ID
          && schemaTokenNamesColumn(zL, lLen, zNameL)
          && schemaTokenNamesColumn(zR, rLen, zNameR)) ){
      return 0;
    }
    zL += lLen;
    zR += rLen;
  }
}

int parsedColumnDefinitionsMatch(
  const ParsedColumn *pA,
  const ParsedColumn *pB
){
  const char *zA = schemaColumnDefinitionTail(pA->zDef);
  const char *zB = schemaColumnDefinitionTail(pB->zDef);
  if( schemaDefinitionsEquivalent(zA, zB) ) return 1;
  if( !pA->zName || !pB->zName
   || sqlite3_stricmp(pA->zName, pB->zName)==0 ) return 0;
  return schemaTailsEquivalentRenamed(zA, pA->zName, zB, pB->zName);
}

static const char *schemaFindToken(
  const char *z,
  const char *zEnd,
  const char *zKw,
  int nKw
);

static int schemaTokenTextIs(const char *z, int n, const char *zText){
  int nText = (int)strlen(zText);
  return n==nText && sqlite3_strnicmp(z, zText, n)==0;
}

static int schemaParseGeneratedClause(
  const char *zDef,
  const char **pzStart,
  const char **pzExpr,
  const char **pzExprEnd,
  const char **pzEnd,
  int *pbVirtual
){
  const char *zDefEnd = zDef + strlen(zDef);
  const char *p = schemaColumnDefinitionTail(zDef);
  while( p<zDefEnd ){
    const char *zStart = 0;
    const char *zAs = 0;
    const char *q = 0;
    int type, n;
    p = schemaSkipTrivia(p, zDefEnd);
    if( p>=zDefEnd ) break;
    if( schemaGetToken(p, zDefEnd, &type, &n)!=SQLITE_OK ) return 0;
    if( type==TK_LP ){
      if( schemaSkipParenthesized(p, zDefEnd, &p)!=SQLITE_OK ) return 0;
      continue;
    }
    if( type!=TK_STRING && type!=TK_BLOB
     && schemaTokenTextIs(p, n, "GENERATED") ){
      int t2, n2;
      q = schemaSkipTrivia(p + n, zDefEnd);
      if( q<zDefEnd && schemaGetToken(q, zDefEnd, &t2, &n2)==SQLITE_OK
       && t2==TK_ALWAYS ){
        q = schemaSkipTrivia(q + n2, zDefEnd);
      }
      if( q<zDefEnd && schemaGetToken(q, zDefEnd, &t2, &n2)==SQLITE_OK
       && t2==TK_AS ){
        zStart = p;
        zAs = q;
        q = schemaSkipTrivia(q + n2, zDefEnd);
      }
    }else if( type==TK_AS ){
      zStart = p;
      zAs = p;
      q = schemaSkipTrivia(p + n, zDefEnd);
    }
    if( zAs ){
      int t2, n2;
      if( q<zDefEnd && schemaGetToken(q, zDefEnd, &t2, &n2)==SQLITE_OK
       && t2==TK_LP ){
        const char *zExpr = q;
        const char *zExprEnd;
        int bVirtual = 1;
        if( schemaSkipParenthesized(zExpr, zDefEnd, &zExprEnd)!=SQLITE_OK ){
          return 0;
        }
        q = schemaSkipTrivia(zExprEnd, zDefEnd);
        if( q<zDefEnd && schemaGetToken(q, zDefEnd, &t2, &n2)==SQLITE_OK
         && (t2==TK_VIRTUAL || schemaTokenTextIs(q, n2, "STORED")) ){
          if( schemaTokenTextIs(q, n2, "STORED") ) bVirtual = 0;
          q += n2;
        }
        if( pzStart ) *pzStart = zStart;
        if( pzExpr ) *pzExpr = zExpr;
        if( pzExprEnd ) *pzExprEnd = zExprEnd;
        if( pzEnd ) *pzEnd = q;
        if( pbVirtual ) *pbVirtual = bVirtual;
        return 1;
      }
    }
    p += n;
  }
  return 0;
}

int parsedColumnIsVirtual(const ParsedColumn *pCol){
  int bVirtual = 0;
  if( !pCol || !pCol->zDef ) return 0;
  return schemaParseGeneratedClause(pCol->zDef, 0, 0, 0, 0, &bVirtual)
      && bVirtual;
}

int parsedColumnAddsAsNull(const ParsedColumn *pCol){
  const char *p, *zEnd;
  int prevType = 0, bNull = 1;
  if( !pCol || !pCol->zDef ) return 1;
  zEnd = pCol->zDef + strlen(pCol->zDef);
  p = schemaColumnDefinitionTail(pCol->zDef);
  while( p<zEnd ){
    int type, n;
    p = schemaSkipTrivia(p, zEnd);
    if( p>=zEnd || schemaGetToken(p, zEnd, &type, &n)!=SQLITE_OK ) break;
    if( type==TK_LP ){
      if( schemaSkipParenthesized(p, zEnd, &p)!=SQLITE_OK ) break;
      prevType = TK_RP;
      continue;
    }
    if( type==TK_DEFAULT && prevType!=TK_SET ){
      const char *q = schemaSkipTrivia(p + n, zEnd);
      int t2, n2;
      bNull = 0;
      if( q<zEnd && schemaGetToken(q, zEnd, &t2, &n2)==SQLITE_OK ){
        if( t2==TK_NULL ){
          bNull = 1;
        }else if( t2==TK_LP ){
          const char *r = schemaSkipTrivia(q + n2, zEnd);
          int t3, n3;
          if( r<zEnd && schemaGetToken(r, zEnd, &t3, &n3)==SQLITE_OK
           && t3==TK_NULL ){
            r = schemaSkipTrivia(r + n3, zEnd);
            if( r<zEnd && schemaGetToken(r, zEnd, &t3, &n3)==SQLITE_OK
             && t3==TK_RP ){
              bNull = 1;
            }
          }
        }
      }
    }
    prevType = type;
    p += n;
  }
  return bNull && !schemaParseGeneratedClause(pCol->zDef, 0, 0, 0, 0, 0);
}

/* Both branches added the column. As Dolt, a generated column merges only
** with one of the same expression and VIRTUAL/STORED mode. */
static int schemaColumnsMergeEquivalent(
  const char *zOurs,
  const char *zTheirs
){
  const char *zOurStart, *zOurExpr, *zOurExprEnd, *zOurEnd;
  const char *zTheirStart, *zTheirExpr, *zTheirExprEnd, *zTheirEnd;
  int bOurVirtual = 1, bTheirVirtual = 1;

  if( schemaDefinitionsEquivalent(zOurs, zTheirs) ) return 1;
  if( !schemaParseGeneratedClause(zOurs, &zOurStart, &zOurExpr,
                                  &zOurExprEnd, &zOurEnd, &bOurVirtual)
   || !schemaParseGeneratedClause(zTheirs, &zTheirStart, &zTheirExpr,
                                  &zTheirExprEnd, &zTheirEnd, &bTheirVirtual) ){
    return 0;
  }
  if( bOurVirtual!=bTheirVirtual ) return 0;
  if( !schemaTokensEquivalent(zOurs, zOurStart, zTheirs, zTheirStart) ) return 0;
  if( !schemaTokensEquivalent(zOurExpr, zOurExprEnd,
                              zTheirExpr, zTheirExprEnd) ) return 0;
  return schemaTokensEquivalent(zOurEnd, zOurs + strlen(zOurs),
                                zTheirEnd, zTheirs + strlen(zTheirs));
}

static const char *schemaFindToken(
  const char *z,
  const char *zEnd,
  const char *zKw,
  int nKw
){
  const char *p = z;
  if( !z || !zEnd || zEnd<=z || nKw<=0 ) return 0;
  while( p<zEnd ){
    int type, n;
    if( schemaGetToken(p, zEnd, &type, &n)!=SQLITE_OK ) return 0;
    if( type!=TK_STRING && type!=TK_BLOB && type!=TK_COMMENT
     && type!=TK_SPACE && n==nKw && sqlite3_strnicmp(p, zKw, nKw)==0 ){
      return p;
    }
    p += n;
  }
  return 0;
}

static int schemaAppendSig(char **pzSig, const char *zText, int nText){
  char *zNew;
  int nOld = *pzSig ? (int)strlen(*pzSig) : 0;
  if( nText<0 ) nText = (int)strlen(zText);
  if( nText<=0 ) return SQLITE_OK;
  zNew = sqlite3_realloc(*pzSig, nOld + nText + 2);
  if( !zNew ) return SQLITE_NOMEM;
  if( nOld ) zNew[nOld++] = '\n';
  memcpy(zNew + nOld, zText, nText);
  zNew[nOld + nText] = 0;
  *pzSig = zNew;
  return SQLITE_OK;
}

static int schemaConstraintKind(const char *s, int len){
  const char *e = s + len;
  const char *p;
  int type, n;
  if( schemaNextSignificantToken(s, e, &p, &type, &n)!=SQLITE_OK ){
    return SCHEMA_IR_OTHER;
  }
  if( type==TK_CONSTRAINT ){
    if( schemaNextSignificantToken(p+n, e, &p, &type, &n)!=SQLITE_OK ){
      return SCHEMA_IR_OTHER;
    }
    if( schemaNextSignificantToken(p+n, e, &p, &type, &n)!=SQLITE_OK ){
      return SCHEMA_IR_OTHER;
    }
  }
  if( type==TK_FOREIGN ) return SCHEMA_IR_FK;
  if( type==TK_CHECK ) return SCHEMA_IR_CHECK;
  if( schemaFindToken(p, e, "REFERENCES", 10) ) return SCHEMA_IR_FK;
  if( schemaFindToken(p, e, "CHECK", 5) ) return SCHEMA_IR_CHECK;
  return SCHEMA_IR_OTHER;
}

static void schemaIrClear(SchemaIr *pIr){
  assert( pIr!=0 );
  freeColumns(pIr->aCols, pIr->nCols);
  sqlite3_free(pIr->zFkSig);
  sqlite3_free(pIr->zCheckSig);
  memset(pIr, 0, sizeof(*pIr));
}

static int schemaIrNoteColumnConstraints(SchemaIr *pIr, const char *zDef){
  const char *zEnd;
  const char *zFk;
  const char *zCk;
  int rc;
  assert( pIr!=0 && zDef!=0 );
  zEnd = zDef + strlen(zDef);
  zFk = schemaFindToken(zDef, zEnd, "REFERENCES", 10);
  zCk = zDef;
  if( zFk ){
    pIr->hasFk = 1;
    rc = schemaAppendSig(&pIr->zFkSig, zFk, (int)(zEnd - zFk));
    if( rc!=SQLITE_OK ) return rc;
  }
  while( (zCk = schemaFindToken(zCk, zEnd, "CHECK", 5))!=0 ){
    const char *zStart = zCk;
    const char *z = zCk + 5;
    pIr->hasCheck = 1;
    z = schemaSkipTrivia(z, zEnd);
    if( z<zEnd ){
      int type, nToken;
      const char *zAfter;
      rc = schemaGetToken(z, zEnd, &type, &nToken);
      if( rc!=SQLITE_OK ) return rc;
      if( type==TK_LP ){
        rc = schemaSkipParenthesized(z, zEnd, &zAfter);
        if( rc!=SQLITE_OK ) return rc;
        z = zAfter;
      }
    }
    rc = schemaAppendSig(&pIr->zCheckSig, zStart, (int)(z - zStart));
    if( rc!=SQLITE_OK ) return rc;
    zCk = z;
  }
  return SQLITE_OK;
}

static int schemaIrAddSegment(
  SchemaIr *pIr,
  int *pnAlloc,
  const char *s,
  const char *e
){
  const char *zNameToken;
  char *zDef;
  char *zName;
  int isConstraint;
  int nameType;
  int nName;
  int len;
  int rc;
  int i;

  while( s<e && isspace((unsigned char)*s) ) s++;
  while( e>s && isspace((unsigned char)e[-1]) ) e--;
  if( s==e ) return SQLITE_OK;
  rc = schemaSegmentIsTableConstraint(s, e, &isConstraint);
  if( rc!=SQLITE_OK ) return rc;
  len = (int)(e - s);
  if( isConstraint ){
    int kind = schemaConstraintKind(s, len);
    if( kind==SCHEMA_IR_FK ){
      pIr->hasFk = 1;
      return schemaAppendSig(&pIr->zFkSig, s, len);
    }
    if( kind==SCHEMA_IR_CHECK ){
      pIr->hasCheck = 1;
      return schemaAppendSig(&pIr->zCheckSig, s, len);
    }
    return SQLITE_OK;
  }

  rc = schemaNextSignificantToken(
      s, e, &zNameToken, &nameType, &nName);
  if( rc!=SQLITE_OK ) return rc;
  zDef = sqlite3_malloc(len + 1);
  zName = sqlite3_malloc(nName + 1);
  if( !zDef || !zName ){
    sqlite3_free(zDef);
    sqlite3_free(zName);
    return SQLITE_NOMEM;
  }
  memcpy(zDef, s, len);
  zDef[len] = 0;
  memcpy(zName, zNameToken, nName);
  zName[nName] = 0;
  sqlite3Dequote(zName);
  for(i=0; zName[i]; i++){
    zName[i] = (char)tolower((unsigned char)zName[i]);
  }
  rc = DOLTLITE_GROW_ARRAY(&pIr->aCols, pnAlloc, pIr->nCols+1, 8);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zDef);
    sqlite3_free(zName);
    return rc;
  }
  pIr->aCols[pIr->nCols].zName = zName;
  pIr->aCols[pIr->nCols].zDef = zDef;
  pIr->nCols++;
  return schemaIrNoteColumnConstraints(pIr, zDef);
}

static int schemaIrBuild(const char *zSql, SchemaIr *pIr){
  const char *p, *zEnd, *segStart;
  int depth = 0, nAlloc = 0, rc;
  assert( pIr!=0 );
  memset(pIr, 0, sizeof(*pIr));
  if( !zSql ) return SQLITE_OK;
  p = zSql;
  zEnd = zSql + strlen(zSql);
  while( p<zEnd ){
    int type, n;
    rc = schemaGetToken(p, zEnd, &type, &n);
    if( rc!=SQLITE_OK ) goto schema_ir_build_error;
    p += n;
    if( type==TK_LP ){ depth = 1; break; }
  }
  if( depth==0 ){ rc = SQLITE_CORRUPT; goto schema_ir_build_error; }
  segStart = p;
  while( p<zEnd ){
    int type, n;
    rc = schemaGetToken(p, zEnd, &type, &n);
    if( rc!=SQLITE_OK ) goto schema_ir_build_error;
    if( type==TK_LP ){
      depth++;
    }else if( type==TK_RP ){
      if( --depth==0 ){
        rc = schemaIrAddSegment(pIr, &nAlloc, segStart, p);
        if( rc!=SQLITE_OK ) goto schema_ir_build_error;
        return SQLITE_OK;
      }
      if( depth<0 ){ rc = SQLITE_CORRUPT; goto schema_ir_build_error; }
    }else if( type==TK_COMMA && depth==1 ){
      rc = schemaIrAddSegment(pIr, &nAlloc, segStart, p);
      if( rc!=SQLITE_OK ) goto schema_ir_build_error;
      segStart = p + n;
    }
    p += n;
  }
  rc = SQLITE_CORRUPT;
schema_ir_build_error:
  schemaIrClear(pIr);
  return rc;
}

static int schemaIrAncestorColumnsSame(
  const SchemaIr *pAncestor,
  const SchemaIr *pSide,
  int ignoreChecks,
  int *pSame
){
  int i;
  *pSame = 1;
  for(i=0; i<pAncestor->nCols; i++){
    ParsedColumn *pSideCol = findColumn(
        pSide->aCols, pSide->nCols, pAncestor->aCols[i].zName);
    if( !pSideCol ){
      *pSame = 0;
      break;
    }
    if( ignoreChecks ){
      int same = 0;
      int rc = schemaColumnNonCheckTextMatches(
          pAncestor->aCols[i].zDef, pSideCol->zDef, &same);
      if( rc!=SQLITE_OK ) return rc;
      if( !same ) *pSame = 0;
    }else if( !schemaDefinitionsEquivalent(
                 pAncestor->aCols[i].zDef, pSideCol->zDef) ){
      *pSame = 0;
    }
    if( !*pSame ) break;
  }
  return SQLITE_OK;
}

static int schemaIrSignaturesSame(const char *zLeft, const char *zRight){
  const char *zL = zLeft ? zLeft : "";
  const char *zR = zRight ? zRight : "";
  return schemaDefinitionsEquivalent(zL, zR);
}

static int schemaConstraintModifyDeleteChoice(
  const char *zAncSql, const char *zOursSql, const char *zTheirsSql,
  int *pChoice
){
  SchemaIr anc, ours, theirs;
  int sameAO = 0, sameAT = 0, rc;
  *pChoice = SCHEMA_MERGE_DEFAULT;
  memset(&anc, 0, sizeof(anc));
  memset(&ours, 0, sizeof(ours));
  memset(&theirs, 0, sizeof(theirs));
  rc = schemaIrBuild(zAncSql, &anc);
  if( rc==SQLITE_OK ) rc = schemaIrBuild(zOursSql, &ours);
  if( rc==SQLITE_OK ) rc = schemaIrBuild(zTheirsSql, &theirs);
  if( rc==SQLITE_OK && anc.hasFk && ours.hasFk!=theirs.hasFk
   && schemaIrSignaturesSame(anc.zCheckSig, ours.zCheckSig)
   && schemaIrSignaturesSame(anc.zCheckSig, theirs.zCheckSig) ){
    rc = schemaIrAncestorColumnsSame(&anc, &ours, 0, &sameAO);
    if( rc==SQLITE_OK ) rc = schemaIrAncestorColumnsSame(&anc, &theirs, 0, &sameAT);
    if( rc==SQLITE_OK && sameAO && sameAT ){
      *pChoice = ours.hasFk ? SCHEMA_MERGE_THEIRS : SCHEMA_MERGE_OURS;
      goto done;
    }
  }
  if( rc==SQLITE_OK && anc.hasCheck && ours.hasCheck!=theirs.hasCheck
   && schemaIrSignaturesSame(anc.zFkSig, ours.zFkSig)
   && schemaIrSignaturesSame(anc.zFkSig, theirs.zFkSig) ){
    const SchemaIr *pSurvivor = ours.hasCheck ? &ours : &theirs;
    rc = schemaIrAncestorColumnsSame(&anc, &ours, 1, &sameAO);
    if( rc==SQLITE_OK ) rc = schemaIrAncestorColumnsSame(&anc, &theirs, 1, &sameAT);
    if( rc==SQLITE_OK && sameAO && sameAT ){
      if( schemaIrSignaturesSame(anc.zCheckSig, pSurvivor->zCheckSig) ){
        *pChoice = ours.hasCheck ? SCHEMA_MERGE_THEIRS : SCHEMA_MERGE_OURS;
      }else{
        *pChoice = ours.hasCheck ? SCHEMA_MERGE_OURS : SCHEMA_MERGE_THEIRS;
      }
    }
  }
done:
  schemaIrClear(&anc);
  schemaIrClear(&ours);
  schemaIrClear(&theirs);
  return rc;
}

static int schemaUniqueIndexesSame(Table *pA, Table *pB){
  Index *pLeft, *pRight;
  int nA = 0, nB = 0;
  for(pRight=pB->pIndex; pRight; pRight=pRight->pNext){
    if( pRight->idxType==SQLITE_IDXTYPE_UNIQUE ) nB++;
  }
  for(pLeft=pA->pIndex; pLeft; pLeft=pLeft->pNext){
    int i;
    if( pLeft->idxType!=SQLITE_IDXTYPE_UNIQUE ) continue;
    nA++;
    for(pRight=pB->pIndex; pRight; pRight=pRight->pNext){
      if( pRight->idxType!=SQLITE_IDXTYPE_UNIQUE
       || pLeft->nKeyCol!=pRight->nKeyCol
       || pLeft->onError!=pRight->onError ) continue;
      for(i=0; i<pLeft->nKeyCol; i++){
        if( sqlite3_stricmp(pA->aCol[pLeft->aiColumn[i]].zCnName,
                           pB->aCol[pRight->aiColumn[i]].zCnName)!=0
         || sqlite3_stricmp(pLeft->azColl[i],pRight->azColl[i])!=0
         || pLeft->aSortOrder[i]!=pRight->aSortOrder[i] ) break;
      }
      if( i==pLeft->nKeyCol ) break;
    }
    if( !pRight ) return 0;
  }
  return nA==nB;
}

static int schemaCompileTable(const char *zSql, sqlite3 **ppDb, Table **ppTab){
  sqlite3_stmt *pStmt = 0;
  int rc = sqlite3_open(":memory:", ppDb);
  *ppTab = 0;
  if( rc==SQLITE_OK ){
    /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
    (*ppDb)->mDbFlags |= DBFLAG_DoltliteDump;
    rc = sqlite3_exec(*ppDb, zSql, 0, 0, 0);
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_prepare_v2(*ppDb,
        "SELECT name FROM main.sqlite_schema WHERE type='table'"
        " AND name<>'sqlite_sequence' LIMIT 1", -1, &pStmt, 0);
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      *ppTab = sqlite3FindTable(*ppDb,
          (const char*)sqlite3_column_text(pStmt, 0), "main");
      rc = *ppTab ? SQLITE_OK : SQLITE_CORRUPT;
    }else if( rc==SQLITE_DONE ){
      rc = SQLITE_CORRUPT;
    }
  }
  sqlite3_finalize(pStmt);
  return rc;
}

int schemaUniqueSideChoice(
  const char *zAnc, const char *zOurs, const char *zTheirs, int *pChoice
){
  const char *azSql[3] = {zAnc, zOurs, zTheirs};
  sqlite3 *aDb[3] = {0, 0, 0};
  Table *aTab[3] = {0, 0, 0};
  int i, rc = SQLITE_OK, sameOurs, sameTheirs;
  *pChoice = SCHEMA_MERGE_DEFAULT;
  for(i=0; i<3; i++){
    if( schemaFindToken(azSql[i],azSql[i]+strlen(azSql[i]),"UNIQUE",6) ) break;
  }
  if( i==3 ) return SQLITE_OK;
  for(i=0; i<3 && rc==SQLITE_OK; i++){
    rc = schemaCompileTable(azSql[i], &aDb[i], &aTab[i]);
  }
  if( rc==SQLITE_OK ){
    sameOurs = schemaUniqueIndexesSame(aTab[0], aTab[1]);
    sameTheirs = schemaUniqueIndexesSame(aTab[0], aTab[2]);
    if( sameOurs!=sameTheirs ){
      *pChoice = sameOurs ? SCHEMA_MERGE_THEIRS : SCHEMA_MERGE_OURS;
    }
  }
  for(i=0; i<3; i++) sqlite3_close(aDb[i]);
  return rc==SQLITE_NOMEM ? rc : SQLITE_OK;
}

static int schemaKeyIndexesSame(Table *pA, Table *pB, u8 idxType){
  Index *pLeft, *pRight;
  int i;
  for(pLeft=pA->pIndex; pLeft && pLeft->idxType!=idxType; pLeft=pLeft->pNext);
  for(pRight=pB->pIndex; pRight && pRight->idxType!=idxType;
      pRight=pRight->pNext);
  if( !pLeft || !pRight ) return pLeft==pRight;
  if( pLeft->nKeyCol!=pRight->nKeyCol
   || pLeft->onError!=pRight->onError ) return 0;
  for(i=0; i<pLeft->nKeyCol; i++){
    if( pLeft->aiColumn[i]!=pRight->aiColumn[i]
     || sqlite3_stricmp(pLeft->azColl[i], pRight->azColl[i])!=0
     || pLeft->aSortOrder[i]!=pRight->aSortOrder[i] ) return 0;
  }
  return 1;
}

/* Two spellings of one table: the same columns in the same order with the
** same types, defaults and constraints, so a row of one is a row of the
** other. Foreign keys are not compared and count as a difference. */
static int schemaTablesSame(Table *pA, Table *pB){
  const u32 mFlags = TF_WithoutRowid|TF_Autoincrement|TF_Strict;
  /* COLFLAG_UNIQUE records where a key was declared, not what it is; the
  ** index comparison below covers uniqueness. */
  const u16 mCol = COLFLAG_PRIMKEY|COLFLAG_HIDDEN|COLFLAG_VIRTUAL
                 |COLFLAG_STORED;
  int i;
  if( pA->nCol!=pB->nCol || pA->iPKey!=pB->iPKey || pA->keyConf!=pB->keyConf
   || (pA->tabFlags & mFlags)!=(pB->tabFlags & mFlags) ) return 0;
  if( !IsOrdinaryTable(pA) || !IsOrdinaryTable(pB) ) return 0;
  if( pA->u.tab.pFKey || pB->u.tab.pFKey ) return 0;
  if( sqlite3ExprListCompare(pA->pCheck, pB->pCheck, -1)!=0 ) return 0;
  for(i=0; i<pA->nCol; i++){
    Column *a = &pA->aCol[i];
    Column *b = &pB->aCol[i];
    if( sqlite3_stricmp(a->zCnName, b->zCnName)!=0
     || sqlite3_stricmp(sqlite3ColumnType(a, ""), sqlite3ColumnType(b, ""))!=0
     || a->affinity!=b->affinity
     || a->notNull!=b->notNull
     || (a->colFlags & mCol)!=(b->colFlags & mCol)
     || sqlite3_stricmp(sqlite3ColumnColl(a) ? sqlite3ColumnColl(a) : "",
                        sqlite3ColumnColl(b) ? sqlite3ColumnColl(b) : "")!=0
     || sqlite3ExprCompare(0, sqlite3ColumnExpr(pA, a),
                           sqlite3ColumnExpr(pB, b), -1)!=0 ){
      return 0;
    }
  }
  return schemaKeyIndexesSame(pA, pB, SQLITE_IDXTYPE_PRIMARYKEY)
      && schemaUniqueIndexesSame(pA, pB);
}

/* The same table can be spelled two ways: case, spacing, or a key declared
** on the column or on the table. Compile both and compare what they make. */
int schemaAddedTablesEquivalent(const SchemaEntry *pA, const SchemaEntry *pB){
  const char *azSql[2];
  sqlite3 *aDb[2] = {0, 0};
  Table *aTab[2] = {0, 0};
  int i, rc = SQLITE_OK, bSame = 0;
  if( !pA->zType || !pB->zType || strcmp(pA->zType, "table")!=0
   || strcmp(pB->zType, "table")!=0 ) return 0;
  azSql[0] = pA->zSql;
  azSql[1] = pB->zSql;
  for(i=0; i<2 && rc==SQLITE_OK; i++){
    rc = schemaCompileTable(azSql[i], &aDb[i], &aTab[i]);
  }
  if( rc==SQLITE_OK ) bSame = schemaTablesSame(aTab[0], aTab[1]);
  for(i=0; i<2; i++) sqlite3_close(aDb[i]);
  return bSame;
}

static void schemaAncGapBounds(
  ParsedColumn *aSide, int nSide, ParsedColumn *aAnc, int nAnc, int i,
  int *pStart, int *pEnd, int *pPrev, int *pNext
){
  int s = i, e = i + 1;
  while( s>0 && !findColumn(aAnc, nAnc, aSide[s-1].zName) ) s--;
  while( e<nSide && !findColumn(aAnc, nAnc, aSide[e].zName) ) e++;
  *pStart = s;
  *pEnd = e;
  *pPrev = s>0 ? parsedColumnIndexByName(aAnc, nAnc, aSide[s-1].zName) : -1;
  *pNext = e<nSide ? parsedColumnIndexByName(aAnc, nAnc, aSide[e].zName) : nAnc;
}

/* True when zName sits on this side as a plain addition: absent from the
** ancestor, and no vanished ancestor column of matching definition lies in
** its gap between adjacent surviving ancestor columns. */
static int columnPlainlyAdded(
  ParsedColumn *aSide, int nSide,
  ParsedColumn *aAnc, int nAnc,
  const char *zName
){
  int i = parsedColumnIndexByName(aSide, nSide, zName);
  int k, start, end, prev, next;
  if( i<0 || findColumn(aAnc, nAnc, zName) ) return 0;
  schemaAncGapBounds(aSide, nSide, aAnc, nAnc, i, &start, &end, &prev, &next);
  for(k=prev+1; k<next; k++){
    if( !findColumn(aSide, nSide, aAnc[k].zName)
     && parsedColumnDefinitionsMatch(&aSide[i], &aAnc[k]) ) return 0;
  }
  return 1;
}

/* True when the ancestor column at iAnc left this side by being renamed
** rather than dropped. The other side decides the ambiguous case: if the
** replacement's name is a plain addition over there, both sides added it
** and this side really did drop a column. */
int columnRenamedAt(
  ParsedColumn *aSide, int nSide,
  ParsedColumn *aAnc, int nAnc,
  int iAnc,
  ParsedColumn *aOther, int nOther
){
  int k, start, end, prev, next, nMiss = 0;
  if( iAnc<0 || iAnc>=nSide || iAnc>=nAnc ) return 0;
  if( findColumn(aAnc, nAnc, aSide[iAnc].zName) ) return 0;
  if( findColumn(aSide, nSide, aAnc[iAnc].zName) ) return 0;
  if( !parsedColumnDefinitionsMatch(&aSide[iAnc], &aAnc[iAnc]) ) return 0;
  if( columnPlainlyAdded(aOther, nOther, aAnc, nAnc, aSide[iAnc].zName) ) return 0;
  schemaAncGapBounds(aSide, nSide, aAnc, nAnc, iAnc, &start, &end, &prev, &next);
  if( iAnc<=prev || iAnc>=next || end-start!=1 ) return 0;
  for(k=prev+1; k<next; k++){
    if( !findColumn(aSide, nSide, aAnc[k].zName) ) nMiss++;
  }
  return nMiss==1;
}

static int schemaColumnChangesConflict(
  const char *zAnc, const char *zOurs, const char *zTheirs, int *pConflict
){
  char *a = 0, *o = 0, *t = 0;
  int rc;
  *pConflict = 0;
  rc = schemaColumnWithoutChecks(zAnc, &a);
  if( rc==SQLITE_OK ) rc = schemaColumnWithoutChecks(zOurs, &o);
  if( rc==SQLITE_OK ) rc = schemaColumnWithoutChecks(zTheirs, &t);
  if( rc==SQLITE_OK ){
    *pConflict = !schemaDefinitionsEquivalent(a, o)
             && !schemaDefinitionsEquivalent(a, t)
             && !schemaDefinitionsEquivalent(o, t);
  }
  sqlite3_free(a);
  sqlite3_free(o);
  sqlite3_free(t);
  return rc;
}

/* Adopting a renaming side's schema keeps the other side's rows in the
** ancestor's layout. A side whose surviving columns changed places, by a
** rebuild or by trading names, has rows that layout does not describe. */
static int schemaSideReordersAncestor(
  ParsedColumn *aAnc, int nAnc, ParsedColumn *aSide, int nSide
){
  int i, iPrev = -1;
  for(i=0; i<nSide; i++){
    int iAnc = parsedColumnIndexByName(aAnc, nAnc, aSide[i].zName);
    if( iAnc<0 ) continue;
    if( iAnc<iPrev ) return 1;
    iPrev = iAnc;
  }
  return 0;
}

static int schemaAppendStr(
  char ***paz, int *pn, int *pnAlloc, const char *z
){
  int rc = DOLTLITE_GROW_ARRAY(paz, pnAlloc, *pn + 1, 4);
  if( rc!=SQLITE_OK ) return rc;
  (*paz)[*pn] = sqlite3_mprintf("%s", z);
  if( !(*paz)[*pn] ) return SQLITE_NOMEM;
  (*pn)++;
  return SQLITE_OK;
}

static int schemaMappedSideCol(const int *aSideAnc, int nSide, int iAnc){
  int j;
  for(j=0; j<nSide; j++){
    if( aSideAnc[j]==iAnc ) return j;
  }
  return -1;
}

static int schemaCheckRenameTarget(
  ParsedColumn *aAnc, int nAnc, int iAnc,
  ParsedColumn *aOther, int nOther,
  int choice, int *pSchemaChoice, char **pzErrDetail
){
  ParsedColumn *pOther = findColumn(aOther, nOther, aAnc[iAnc].zName);
  if( pOther && schemaDefinitionsEquivalent(pOther->zDef, aAnc[iAnc].zDef) ){
    if( schemaSideReordersAncestor(aAnc, nAnc, aOther, nOther) ){
      if( pzErrDetail ){
        *pzErrDetail = sqlite3_mprintf(
          "column '%s' renamed on one branch and columns reordered on another",
          aAnc[iAnc].zName);
      }
      return SQLITE_ERROR;
    }
    *pSchemaChoice = choice;
    return SQLITE_OK;
  }
  if( pzErrDetail ){
    *pzErrDetail = sqlite3_mprintf(
      "column '%s' renamed on one branch and modified on another",
      aAnc[iAnc].zName);
  }
  return SQLITE_ERROR;
}

int trySchemaColumnMerge(
  const char *zAncSql,
  const char *zOursSql,
  const char *zTheirsSql,
  char ***ppAddCols, int *pnAddCols,
  char ***ppDropCols, int *pnDropCols,
  char ***ppRenameCols, int *pnRenameCols,
  int *pSchemaChoice,
  int *pResolvedDivergence,
  char **pzErrDetail
){
  ParsedColumn *aAnc=0, *aOurs=0, *aTheirs=0;
  int nAnc=0, nOurs=0, nTheirs=0;
  int *aOursAnc = 0, *aTheirsAnc = 0;
  int rc;
  char **azAdd = 0, **azDrop = 0, **azRename = 0;
  int nAdd = 0, nAddAlloc = 0;
  int nDrop = 0, nDropAlloc = 0;
  int nRename = 0, nRenameAlloc = 0;
  int i;

  *ppAddCols = 0;
  *pnAddCols = 0;
  if( ppDropCols ) *ppDropCols = 0;
  if( pnDropCols ) *pnDropCols = 0;
  if( ppRenameCols ) *ppRenameCols = 0;
  if( pnRenameCols ) *pnRenameCols = 0;
  *pSchemaChoice = SCHEMA_MERGE_DEFAULT;
  *pResolvedDivergence = 0;

  rc = schemaConstraintModifyDeleteChoice(
      zAncSql, zOursSql, zTheirsSql, pSchemaChoice);
  if( rc!=SQLITE_OK ) return rc;

  rc = parseColumns(zAncSql, &aAnc, &nAnc);
  if( rc==SQLITE_OK ) rc = parseColumns(zOursSql, &aOurs, &nOurs);
  if( rc==SQLITE_OK ) rc = parseColumns(zTheirsSql, &aTheirs, &nTheirs);
  if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
  aOursAnc = sqlite3_malloc64((u64)(nOurs ? nOurs : 1) * sizeof(int));
  aTheirsAnc = sqlite3_malloc64((u64)(nTheirs ? nTheirs : 1) * sizeof(int));
  if( !aOursAnc || !aTheirsAnc ){ rc = SQLITE_NOMEM; goto schema_merge_cleanup; }
  mergeMapColumnsToAncestor(aAnc, nAnc, aOurs, nOurs, aOursAnc);
  mergeMapColumnsToAncestor(aAnc, nAnc, aTheirs, nTheirs, aTheirsAnc);

  if( *pSchemaChoice!=SCHEMA_MERGE_DEFAULT ){
    ParsedColumn *aSelected = *pSchemaChoice==SCHEMA_MERGE_OURS
                            ? aOurs : aTheirs;
    ParsedColumn *aOther = *pSchemaChoice==SCHEMA_MERGE_OURS
                         ? aTheirs : aOurs;
    int nSelected = *pSchemaChoice==SCHEMA_MERGE_OURS ? nOurs : nTheirs;
    int nOther = *pSchemaChoice==SCHEMA_MERGE_OURS ? nTheirs : nOurs;
    for(i=0; i<nOther; i++){
      ParsedColumn *pSelected;
      if( findColumn(aAnc, nAnc, aOther[i].zName) ) continue;
      pSelected = findColumn(aSelected, nSelected, aOther[i].zName);
      if( pSelected ){
        if( !schemaColumnsMergeEquivalent(pSelected->zDef, aOther[i].zDef) ){
          if( pzErrDetail ){
            *pzErrDetail = sqlite3_mprintf(
              "both branches add column '%s' with different definitions",
              aOther[i].zName);
          }
          rc = SQLITE_ERROR;
          goto schema_merge_cleanup;
        }
        if( strcmp(pSelected->zDef, aOther[i].zDef)!=0 ){
          *pResolvedDivergence = 1;
        }
        continue;
      }
      rc = schemaAppendStr(&azAdd, &nAdd, &nAddAlloc, aOther[i].zDef);
      if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
    }
    goto schema_merge_done;
  }

  for(i=0; i<nTheirs; i++){
    ParsedColumn *ancCol = findColumn(aAnc, nAnc, aTheirs[i].zName);
    if( !ancCol ){
      ParsedColumn *ourCol = findColumn(aOurs, nOurs, aTheirs[i].zName);
      if( ourCol ){
        if( !schemaColumnsMergeEquivalent(ourCol->zDef, aTheirs[i].zDef) ){
          if( pzErrDetail ){
            *pzErrDetail = sqlite3_mprintf(
              "both branches add column '%s' with different definitions",
              aTheirs[i].zName);
          }
          rc = SQLITE_ERROR;
          goto schema_merge_cleanup;
        }
        *pResolvedDivergence = 1;
      }else if( aTheirsAnc[i]>=0 ){
        rc = schemaCheckRenameTarget(aAnc, nAnc, aTheirsAnc[i], aOurs, nOurs,
            SCHEMA_MERGE_THEIRS, pSchemaChoice, pzErrDetail);
        if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
      }else{
        rc = schemaAppendStr(&azAdd, &nAdd, &nAddAlloc, aTheirs[i].zDef);
        if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
      }
    }else{
      ParsedColumn *ourCol = findColumn(aOurs, nOurs, aTheirs[i].zName);
      if( ourCol ){
        int ancToTheirs = !schemaDefinitionsEquivalent(ancCol->zDef, aTheirs[i].zDef);
        int ancToOurs = !schemaDefinitionsEquivalent(ancCol->zDef, ourCol->zDef);
        if( ancToTheirs && ancToOurs ){
          int conflict = 0;
          rc = schemaColumnChangesConflict(ancCol->zDef, ourCol->zDef,
                                           aTheirs[i].zDef, &conflict);
          if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
          if( conflict ){
            if( pzErrDetail ){
              *pzErrDetail = sqlite3_mprintf(
                "both branches modified column '%s' differently",
                aTheirs[i].zName);
            }
            rc = SQLITE_ERROR;
            goto schema_merge_cleanup;
          }
        }
      }else if( !schemaDefinitionsEquivalent(ancCol->zDef, aTheirs[i].zDef) ){
        if( pzErrDetail ){
          *pzErrDetail = sqlite3_mprintf(
            "column '%s' modified on one branch and dropped on another",
            aTheirs[i].zName);
        }
        rc = SQLITE_ERROR;
        goto schema_merge_cleanup;
      }
    }
  }

  /* The scan above missed our rename. Ours mapped to a vanished ancestor
  ** column via an unambiguous gap is that rename. */
  if( *pSchemaChoice==SCHEMA_MERGE_DEFAULT ){
    for(i=0; i<nOurs; i++){
      if( aOursAnc[i]<0
       || findColumn(aAnc, nAnc, aOurs[i].zName)
       || findColumn(aTheirs, nTheirs, aOurs[i].zName) ){
        continue;
      }
      rc = schemaCheckRenameTarget(aAnc, nAnc, aOursAnc[i], aTheirs, nTheirs,
          SCHEMA_MERGE_OURS, pSchemaChoice, pzErrDetail);
      if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
    }
  }

  for(i=0; i<nOurs; i++){
    ParsedColumn *ancCol = findColumn(aAnc, nAnc, aOurs[i].zName);
    if( ancCol && !findColumn(aTheirs, nTheirs, aOurs[i].zName)
     && !schemaDefinitionsEquivalent(ancCol->zDef, aOurs[i].zDef) ){
      if( pzErrDetail ){
        *pzErrDetail = sqlite3_mprintf(
          "column '%s' modified on one branch and dropped on another",
          aOurs[i].zName);
      }
      rc = SQLITE_ERROR;
      goto schema_merge_cleanup;
    }
  }

  {
    int uniqueChoice = SCHEMA_MERGE_DEFAULT;
    rc = schemaUniqueSideChoice(zAncSql, zOursSql, zTheirsSql, &uniqueChoice);
    if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
    if( uniqueChoice!=SCHEMA_MERGE_DEFAULT ) *pSchemaChoice = uniqueChoice;
  }

  if( *pSchemaChoice==SCHEMA_MERGE_THEIRS ){
    int j;
    for(j=0; j<nAdd; j++) sqlite3_free(azAdd[j]);
    sqlite3_free(azAdd);
    azAdd = 0; nAdd = 0; nAddAlloc = 0;
    for(i=0; i<nOurs; i++){
      /* Our rename: adopted schema still uses the old name, so do not
      ** replay the new name as an ADD. The rename pass carries it. */
      if( aOursAnc[i]>=0
       && !findColumn(aAnc, nAnc, aOurs[i].zName)
       && findColumn(aTheirs, nTheirs, aAnc[aOursAnc[i]].zName) ){
        continue;
      }
      if( !findColumn(aAnc, nAnc, aOurs[i].zName)
       && !findColumn(aTheirs, nTheirs, aOurs[i].zName) ){
        rc = schemaAppendStr(&azAdd, &nAdd, &nAddAlloc, aOurs[i].zDef);
        if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
      }
    }
  }

schema_merge_done:
  /* Both branches independently adding a column of the same name is only
  ** mergeable when they dropped the same number of ancestor columns; Dolt
  ** reports a schema conflict otherwise, whichever columns went and wherever
  ** the added one sits. Renames must not be counted as drops. */
  {
    int nDropOurs = 0, nDropTheirs = 0, iAsym = -1;
    for(i=0; i<nAnc; i++){
      int inOurs = findColumn(aOurs, nOurs, aAnc[i].zName)!=0;
      int inTheirs = findColumn(aTheirs, nTheirs, aAnc[i].zName)!=0;
      int renOurs = schemaMappedSideCol(aOursAnc, nOurs, i);
      int renTheirs = schemaMappedSideCol(aTheirsAnc, nTheirs, i);
      if( !inOurs && !(renOurs>=0
           && !columnPlainlyAdded(aTheirs, nTheirs, aAnc, nAnc, aOurs[renOurs].zName)) ){
        nDropOurs++;
      }
      if( !inTheirs && !(renTheirs>=0
           && !columnPlainlyAdded(aOurs, nOurs, aAnc, nAnc, aTheirs[renTheirs].zName)) ){
        nDropTheirs++;
      }
      if( inOurs!=inTheirs && iAsym<0 ) iAsym = i;
    }
    if( nDropOurs!=nDropTheirs && iAsym>=0 ){
      for(i=0; i<nOurs; i++){
        if( findColumn(aAnc, nAnc, aOurs[i].zName) ) continue;
        if( !findColumn(aTheirs, nTheirs, aOurs[i].zName) ) continue;
        if( !columnPlainlyAdded(aOurs, nOurs, aAnc, nAnc, aOurs[i].zName)
         && !columnPlainlyAdded(aTheirs, nTheirs, aAnc, nAnc, aOurs[i].zName) ){
          continue;
        }
        if( pzErrDetail ){
          *pzErrDetail = sqlite3_mprintf(
            "column '%s' dropped on one branch while both branches add column '%s'",
            aAnc[iAsym].zName, aOurs[i].zName);
        }
        rc = SQLITE_ERROR;
        goto schema_merge_cleanup;
      }
    }
  }

  /* Carry the other side's deletions and unambiguous renames. */
  if( ppDropCols && pnDropCols ){
    ParsedColumn *aSel = *pSchemaChoice==SCHEMA_MERGE_THEIRS ? aTheirs : aOurs;
    ParsedColumn *aOth = *pSchemaChoice==SCHEMA_MERGE_THEIRS ? aOurs : aTheirs;
    int *aOthAnc = *pSchemaChoice==SCHEMA_MERGE_THEIRS ? aOursAnc : aTheirsAnc;
    int nSel = *pSchemaChoice==SCHEMA_MERGE_THEIRS ? nTheirs : nOurs;
    int nOth = *pSchemaChoice==SCHEMA_MERGE_THEIRS ? nOurs : nTheirs;
    for(i=0; i<nAnc; i++){
      int iRen;
      if( !findColumn(aSel, nSel, aAnc[i].zName) ) continue;
      if( findColumn(aOth, nOth, aAnc[i].zName) ) continue;
      iRen = schemaMappedSideCol(aOthAnc, nOth, i);
      if( iRen>=0
       && !columnPlainlyAdded(aSel, nSel, aAnc, nAnc, aOth[iRen].zName) ){
        if( ppRenameCols && pnRenameCols ){
          rc = schemaAppendStr(&azRename, &nRename, &nRenameAlloc, aAnc[i].zName);
          if( rc==SQLITE_OK ){
            rc = schemaAppendStr(&azRename, &nRename, &nRenameAlloc, aOth[iRen].zName);
          }
          if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
        }
        continue;
      }
      rc = schemaAppendStr(&azDrop, &nDrop, &nDropAlloc, aAnc[i].zName);
      if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
    }
  }
  if( rc==SQLITE_OK ){
    rc = schemaRetainedClauseConflict(
        zAncSql, zOursSql, zTheirsSql, *pSchemaChoice, pzErrDetail);
    if( rc!=SQLITE_OK ) goto schema_merge_cleanup;
  }
  *ppAddCols = azAdd;
  *pnAddCols = nAdd;
  azAdd = 0; nAdd = 0;
  if( ppDropCols && pnDropCols ){
    *ppDropCols = azDrop;
    *pnDropCols = nDrop;
    azDrop = 0; nDrop = 0;
  }
  if( ppRenameCols && pnRenameCols ){
    *ppRenameCols = azRename;
    *pnRenameCols = nRename;
    azRename = 0; nRename = 0;
  }

schema_merge_cleanup:
  sqlite3_free(aOursAnc);
  sqlite3_free(aTheirsAnc);
  freeColumns(aAnc, nAnc);
  freeColumns(aOurs, nOurs);
  freeColumns(aTheirs, nTheirs);
  { int j; for(j=0;j<nDrop;j++) sqlite3_free(azDrop[j]); }
  sqlite3_free(azDrop);
  { int j; for(j=0;j<nRename;j++) sqlite3_free(azRename[j]); }
  sqlite3_free(azRename);
  if( rc!=SQLITE_OK ){
    { int j; for(j=0;j<nAdd;j++) sqlite3_free(azAdd[j]); }
    sqlite3_free(azAdd);
  }
  return rc;
}

/* 1 when p starts [CONSTRAINT name] CHECK(...). *pzAfter is past the clause. */
static int schemaSkipCheckClause(
  const char *p,
  const char *e,
  const char **pzAfter
){
  const char *tok;
  int type, n;
  if( schemaNextSignificantToken(p, e, &tok, &type, &n)!=SQLITE_OK ) return 0;
  if( type==TK_CONSTRAINT ){
    if( schemaNextSignificantToken(tok+n, e, &tok, &type, &n)!=SQLITE_OK ) return 0;
    if( schemaNextSignificantToken(tok+n, e, &tok, &type, &n)!=SQLITE_OK ) return 0;
    if( type!=TK_CHECK ) return 0;
  }else if( type!=TK_CHECK ){
    return 0;
  }
  tok = schemaSkipTrivia(tok+n, e);
  if( tok>=e || schemaGetToken(tok, e, &type, &n)!=SQLITE_OK || type!=TK_LP ){
    return 0;
  }
  return schemaSkipParenthesized(tok, e, pzAfter)==SQLITE_OK;
}

static int schemaAppendSansChecks(sqlite3_str *pOut, const char *s, const char *e){
  const char *p = s;
  while( p<e ){
    int type, n;
    const char *after = 0;
    if( schemaGetToken(p, e, &type, &n)!=SQLITE_OK ) return SQLITE_CORRUPT;
    if( (type==TK_CHECK || type==TK_CONSTRAINT)
     && schemaSkipCheckClause(p, e, &after) ){
      p = after;
      continue;
    }
    sqlite3_str_append(pOut, p, n);
    p += n;
  }
  return SQLITE_OK;
}

int schemaColumnWithoutChecks(const char *zDef, char **pzOut){
  sqlite3_str *pStr = sqlite3_str_new(0);
  int rc;
  *pzOut = 0;
  if( !pStr ) return SQLITE_NOMEM;
  rc = schemaAppendSansChecks(pStr, zDef, zDef + strlen(zDef));
  if( rc==SQLITE_OK ) rc = sqlite3_str_errcode(pStr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return rc;
  }
  *pzOut = sqlite3_str_finish(pStr);
  return *pzOut ? SQLITE_OK : SQLITE_NOMEM;
}

int schemaColumnNonCheckTextMatches(
  const char *zA, const char *zB, int *pbMatch
){
  char *a = 0, *b = 0;
  int rc;
  *pbMatch = 0;
  rc = schemaColumnWithoutChecks(zA, &a);
  if( rc==SQLITE_OK ) rc = schemaColumnWithoutChecks(zB, &b);
  if( rc==SQLITE_OK ) *pbMatch = schemaDefinitionsEquivalent(a, b);
  sqlite3_free(a);
  sqlite3_free(b);
  return rc;
}

static int schemaEmitKeptSegment(
  sqlite3_str *pOut,
  const char *s,
  const char *e,
  int *pnKept
){
  const char *ts = s, *te = e;
  int isConstraint = 0, rc;
  while( ts<te && isspace((unsigned char)*ts) ) ts++;
  while( te>ts && isspace((unsigned char)te[-1]) ) te--;
  if( ts==te ) return SQLITE_OK;
  rc = schemaSegmentIsTableConstraint(ts, te, &isConstraint);
  if( rc!=SQLITE_OK ) return rc;
  if( isConstraint && schemaConstraintKind(ts, (int)(te-ts))==SCHEMA_IR_CHECK ){
    const char *after = 0;
    if( !schemaSkipCheckClause(ts, te, &after) ) return SQLITE_CORRUPT;
    return SQLITE_OK;
  }
  if( *pnKept ) sqlite3_str_appendall(pOut, ",");
  (*pnKept)++;
  {
    int nBefore = sqlite3_str_length(pOut);
    const char *zCur;
    if( !isConstraint ){
      rc = schemaAppendSansChecks(pOut, ts, te);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      sqlite3_str_append(pOut, ts, (int)(te-ts));
    }
    zCur = sqlite3_str_value(pOut);
    if( zCur && dlEndsWithLineComment(zCur + nBefore,
                                      sqlite3_str_length(pOut) - nBefore) ){
      sqlite3_str_appendchar(pOut, 1, '\n');
    }
  }
  return SQLITE_OK;
}

static int schemaSqlWithoutChecks(const char *zSql, char **pzOut){
  sqlite3_str *pOut;
  const char *p, *zEnd, *seg, *zLp = 0;
  int depth = 0, nKept = 0, rc = SQLITE_OK;
  *pzOut = 0;
  if( !zSql ) return SQLITE_OK;
  p = zSql;
  zEnd = zSql + strlen(zSql);
  while( p<zEnd ){
    int type, n;
    rc = schemaGetToken(p, zEnd, &type, &n);
    if( rc!=SQLITE_OK ) return SQLITE_OK;
    if( type==TK_LP ){ zLp = p; p += n; depth = 1; break; }
    p += n;
  }
  if( !zLp ) return SQLITE_OK;
  pOut = sqlite3_str_new(0);
  if( !pOut ) return SQLITE_NOMEM;
  sqlite3_str_append(pOut, zSql, (int)((zLp+1)-zSql));
  seg = p;
  while( p<zEnd && depth>0 ){
    int type, n;
    rc = schemaGetToken(p, zEnd, &type, &n);
    if( rc!=SQLITE_OK ) break;
    if( type==TK_LP ){
      depth++;
    }else if( type==TK_RP ){
      depth--;
      if( depth==0 ){
        rc = schemaEmitKeptSegment(pOut, seg, p, &nKept);
        if( rc==SQLITE_OK ) sqlite3_str_append(pOut, p, (int)(zEnd-p));
        break;
      }
    }else if( type==TK_COMMA && depth==1 ){
      rc = schemaEmitKeptSegment(pOut, seg, p, &nKept);
      if( rc!=SQLITE_OK ) break;
      seg = p + n;
    }
    p += n;
  }
  if( rc==SQLITE_OK && depth!=0 ) rc = SQLITE_CORRUPT;
  {
    int strRc = sqlite3_str_errcode(pOut);
    if( rc!=SQLITE_OK || strRc ){
      sqlite3_free(sqlite3_str_finish(pOut));
      return (rc==SQLITE_NOMEM || strRc) ? SQLITE_NOMEM : SQLITE_OK;
    }
  }
  *pzOut = sqlite3_str_finish(pOut);
  if( !*pzOut ) *pzOut = sqlite3_mprintf("");
  return *pzOut ? SQLITE_OK : SQLITE_NOMEM;
}

int schemaNonCheckTextMatches(const char *zA, const char *zB, int *pbMatch){
  char *zLeft = 0, *zRight = 0;
  int rc;
  *pbMatch = 0;
  rc = schemaSqlWithoutChecks(zA, &zLeft);
  if( rc==SQLITE_OK ) rc = schemaSqlWithoutChecks(zB, &zRight);
  if( rc==SQLITE_OK && zLeft && zRight ){
    *pbMatch = schemaDefinitionsEquivalent(zLeft, zRight);
  }
  sqlite3_free(zLeft);
  sqlite3_free(zRight);
  return rc;
}

#endif
