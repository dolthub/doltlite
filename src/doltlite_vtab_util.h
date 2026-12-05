#ifndef DOLTLITE_VTAB_UTIL_H
#define DOLTLITE_VTAB_UTIL_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"

int sqlite3DoltliteVtabConstraintIsCorrelated(sqlite3_index_info *pIdxInfo,
                                              int iConstraint);
int sqlite3DoltliteVtabConstraintIsParam(sqlite3_index_info *pIdxInfo,
                                         int iConstraint);

/* Shared (db, zTableName, cols) prefix; AtVtab and HistVtab start with this. */
typedef struct DoltliteVtabCommon DoltliteVtabCommon;
struct DoltliteVtabCommon {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  DoltliteColInfo cols;
};

/* Shared cursor prefix (prolly cursor, intKey, pVal/nVal, hasRow, iRowid). */
typedef struct DoltliteVtabCursorCommon DoltliteVtabCursorCommon;
struct DoltliteVtabCursorCommon {
  sqlite3_vtab_cursor base;
  ProllyCursor tblCur;
  int tblCurOpen;
  u8 rootIntKey;
  i64 intKey;
  u8 *pVal;
  int nVal;
  int hasRow;
  i64 iRowid;
  u64 keyHash;
};

static SQLITE_INLINE void doltliteVtabCommonReset(
  DoltliteVtabCursorCommon *c
){
  if( c->tblCurOpen ){
    prollyCursorClose(&c->tblCur);
    c->tblCurOpen = 0;
  }
  sqlite3_free(c->pVal);
  c->pVal = 0;
  c->nVal = 0;
  c->hasRow = 0;
  c->iRowid = 0;
  c->rootIntKey = 0;
}

static SQLITE_INLINE int doltliteVtabCommonCaptureRowSide(
  DoltliteVtabCursorCommon *c, sqlite3 *db, const char *zTableName,
  const DoltliteSideCols *pSide
){
  const u8 *pVal; int nVal;
  const u8 *pRowKey; int nRowKey;
  sqlite3_free(c->pVal);
  c->pVal = 0; c->nVal = 0;
  prollyCursorKey(&c->tblCur, &pRowKey, &nRowKey);
  c->keyHash = doltliteFnv1aBytes(DOLTLITE_FNV1A_OFFSET, pRowKey, nRowKey);
  /* Blob-key nodes have no integer key; follow the node, not the table, when
  ** history spans a key-shape change. */
  c->intKey = c->rootIntKey ? prollyCursorIntKey(&c->tblCur) : 0;
  prollyCursorValue(&c->tblCur, &pVal, &nVal);
  if( pVal && nVal>0 ){
    c->pVal = sqlite3_malloc(nVal);
    if( !c->pVal ) return SQLITE_NOMEM;
    memcpy(c->pVal, pVal, nVal);
    c->nVal = nVal;
  }else{
    /* Clustered all-PK rows store an empty value; rebuild the record from the key. */
    const u8 *pKey; int nKey;
    int rc;
    prollyCursorKey(&c->tblCur, &pKey, &nKey);
    rc = pSide && pSide->valid
      ? doltliteRecordFromClusteredKeyCols(db, &pSide->ci, pKey, nKey,
                                           &c->pVal, &c->nVal)
      : doltliteRecordFromClusteredKey(db, zTableName, pKey, nKey,
                                       &c->pVal, &c->nVal);
    if( rc!=SQLITE_OK ) return rc;
  }
  c->hasRow = 1;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteSideColsMatchIntPk(
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared
){
  int iPk = pDeclared->iPkCol;
  return iPk>=0 && (!pSide->valid
      || (pSide->ci.iPkCol>=0
          && pSide->aDeclToSide[iPk]==pSide->ci.iPkCol));
}

static SQLITE_INLINE int doltlitePkSlotToDeclCol(
  const DoltliteColInfo *ci,
  int slot
){
  int i;
  if( !ci->aColToRec ) return -1;
  for(i=0; i<ci->nCol; i++){
    if( ci->aColToRec[i]==slot ) return i;
  }
  return -1;
}

/* 1 if a clustered sort-key seek using the live PK is valid on this side. */
static SQLITE_INLINE int doltliteSideColsMatchClusteredPk(
  const DoltliteSideCols *pSide,
  const DoltliteColInfo *pDeclared,
  const Index *pPk
){
  const DoltliteColInfo *pStored;
  int i;
  if( pDeclared->bHasRowid || pDeclared->nPk<=0 ) return 0;
  if( !pPk || HasRowid(pPk->pTable) || pPk->nKeyCol!=pDeclared->nPk ){
    return 0;
  }
  pStored = pSide && pSide->valid ? &pSide->ci : pDeclared;
  if( pStored->bHasRowid || pStored->nPk!=pDeclared->nPk ) return 0;
  if( !pDeclared->azName || !pStored->azName ) return 0;
  if( !pStored->aPkSortFlags || !pStored->azPkColl || !pStored->aAffinity ){
    return 0;
  }
  for(i=0; i<pDeclared->nPk; i++){
    int iDecl = doltlitePkSlotToDeclCol(pDeclared, i);
    int iSide = doltlitePkSlotToDeclCol(pStored, i);
    int iKey = pPk->aiColumn[i];
    if( iDecl<0 || iSide<0 ) return 0;
    if( iKey<0
     || sqlite3_stricmp(pDeclared->azName[iDecl], pStored->azName[iSide])!=0
     || sqlite3_stricmp(pDeclared->azName[iDecl],
                        pPk->pTable->aCol[iKey].zCnName)!=0 ){
      return 0;
    }
    if( pPk->aSortOrder[i]!=pStored->aPkSortFlags[i]
     || sqlite3_stricmp(pPk->azColl[i], pStored->azPkColl[i])!=0
     || pPk->pTable->aCol[iKey].affinity!=pStored->aAffinity[iSide] ){
      return 0;
    }
  }
  return 1;
}

static SQLITE_INLINE int doltlitePkRangeMatchesCursorUpper(
  const DoltlitePkRange *pRange,
  ProllyCursor *pCur
){
  return doltlitePkRangeMatchesUpper(pRange, prollyCursorIntKey(pCur));
}

/* Equality on every clustered PK column, in key order. INTEGER PRIMARY KEY
** uses doltliteBestIndexIntPkRange instead (iPkCol>=0).
** When ci is NULL, PK columns are assumed to be vtab columns 0..pPk->nKeyCol-1. */
static SQLITE_INLINE int doltliteBestIndexClusteredPkEq(
  sqlite3_index_info *pInfo,
  const DoltliteColInfo *ci,
  const Index *pPk,
  int idxEq,
  int *pnArg
){
  int *aDecl = 0;
  int *aEq = 0;
  int i, j, nArg, nPk;

  if( !pInfo || !pPk ) return SQLITE_OK;
  if( ci ){
    if( ci->bHasRowid || ci->nPk<=0 || !ci->aColToRec ) return SQLITE_OK;
    if( pPk->nKeyCol!=ci->nPk ) return SQLITE_OK;
    nPk = ci->nPk;
  }else{
    if( pPk->nKeyCol<=0 ) return SQLITE_OK;
    nPk = pPk->nKeyCol;
  }

  aDecl = sqlite3_malloc64((sqlite3_int64)nPk * sizeof(int));
  aEq = sqlite3_malloc64((sqlite3_int64)nPk * sizeof(int));
  if( !aDecl || !aEq ){
    sqlite3_free(aDecl);
    sqlite3_free(aEq);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nPk; i++){
    aDecl[i] = ci ? -1 : i;
    aEq[i] = -1;
  }
  if( ci ){
    for(i=0; i<ci->nCol; i++){
      int slot = ci->aColToRec[i];
      if( slot>=0 && slot<nPk ) aDecl[slot] = i;
    }
    for(i=0; i<nPk; i++){
      if( aDecl[i]<0 ) goto clustered_done;
    }
  }
  for(i=0; i<nPk; i++){
    for(j=0; j<pInfo->nConstraint; j++){
      const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[j];
      if( !pC->usable ) continue;
      if( pC->iColumn!=aDecl[i] ) continue;
      if( pC->op==SQLITE_INDEX_CONSTRAINT_EQ
       && doltliteVtabConstraintMatchesCollation(pInfo, j, pPk->azColl[i]) ){
        aEq[i] = j;
        break;
      }
    }
    if( aEq[i]<0 ) goto clustered_done;
  }
  nArg = (pnArg && *pnArg>=1) ? *pnArg : 1;
  for(i=0; i<nPk; i++){
    pInfo->aConstraintUsage[aEq[i]].argvIndex = nArg++;
    pInfo->aConstraintUsage[aEq[i]].omit = 0;
  }
  if( pnArg ) *pnArg = nArg;
  pInfo->idxNum |= idxEq;
  pInfo->estimatedCost = 10.0;
  pInfo->estimatedRows = 1;

clustered_done:
  sqlite3_free(aDecl);
  sqlite3_free(aEq);
  return SQLITE_OK;
}

typedef struct DoltlitePkScan DoltlitePkScan;
struct DoltlitePkScan {
  DoltlitePkRange pkRange;
  u8 *pPkBlob;
  int nPkBlob;
  int idxNum;
  int pkSeekable;
  int pkBlobSeekable;
};

static SQLITE_INLINE void doltlitePkScanClear(DoltlitePkScan *p){
  sqlite3_free(p->pPkBlob);
  memset(p, 0, sizeof(*p));
}

static SQLITE_INLINE int doltlitePkScanParseArgs(
  DoltlitePkScan *pScan,
  sqlite3 *db,
  const char *zTableName,
  int bIntPk,
  int nPkCols,
  int idxNum,
  int idxEq, int idxGe, int idxLe, int idxGt, int idxLt,
  int argc, sqlite3_value **argv,
  int bBuildBlob,
  int *piArg,
  int *pEmpty
){
  int iArg = 0;
  int empty = 0;

  pScan->idxNum = idxNum;
  if( (idxNum & idxEq) && !bIntPk && nPkCols>0 ){
    int iPk;
    if( argc<nPkCols ){
      empty = 1;
    }else{
      for(iPk=0; iPk<nPkCols; iPk++){
        if( sqlite3_value_type(argv[iPk])==SQLITE_NULL ){
          empty = 1;
          break;
        }
      }
      if( !empty && bBuildBlob ){
        int rc = doltliteSortKeyFromPkValues(db, zTableName,
                                             nPkCols, argv,
                                             &pScan->pPkBlob, &pScan->nPkBlob);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    iArg = nPkCols;
  }else{
    doltlitePkRangeFromArgs(idxNum, idxEq, idxGe, idxLe, idxGt, idxLt,
                            argc, argv, &pScan->pkRange);
    if( pScan->pkRange.isEmpty ) empty = 1;
    if( idxNum & idxEq ){
      iArg = 1;
    }else{
      if( idxNum & idxGe ) iArg++;
      if( idxNum & idxGt ) iArg++;
      if( idxNum & idxLe ) iArg++;
      if( idxNum & idxLt ) iArg++;
    }
  }
  if( piArg ) *piArg = iArg;
  if( pEmpty ) *pEmpty = empty;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabParsePkArgs(
  DoltlitePkScan *pScan,
  const DoltliteVtabCommon *v,
  int idxNum,
  int idxEq, int idxGe, int idxLe, int idxGt, int idxLt,
  int argc, sqlite3_value **argv,
  int bBuildBlob,
  int *piArg,
  int *pEmpty
){
  return doltlitePkScanParseArgs(pScan, v->db, v->zTableName,
                                 v->cols.iPkCol>=0, v->cols.nPk,
                                 idxNum, idxEq, idxGe, idxLe, idxGt, idxLt,
                                 argc, argv, bBuildBlob, piArg, pEmpty);
}

static SQLITE_INLINE int doltlitePkCursorOpen(
  ProllyCursor *pCur,
  int *pCurOpen,
  DoltlitePkScan *pScan,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pTableRoot,
  u8 flags,
  int bAllowIntSeek,
  int bAllowBlobSeek,
  int idxEq,
  int idxAny
){
  int rootIntKey;
  int rc, res;
  *pCurOpen = 0;
  pScan->pkSeekable = 0;
  pScan->pkBlobSeekable = 0;
  if( prollyHashIsEmpty(pTableRoot) ) return SQLITE_OK;

  prollyCursorInit(pCur, cs, pCache, pTableRoot, flags);
  rootIntKey = (flags & PROLLY_NODE_INTKEY) != 0;

  if( !rootIntKey && bAllowBlobSeek && pScan->pPkBlob && pScan->nPkBlob>0
   && (pScan->idxNum & idxEq) ){
    rc = prollyCursorSeekBlob(pCur, pScan->pPkBlob, pScan->nPkBlob, &res);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(pCur);
      return rc;
    }
    if( res!=0 || !prollyCursorIsValid(pCur) ){
      prollyCursorClose(pCur);
      return SQLITE_OK;
    }
    *pCurOpen = 1;
    pScan->pkBlobSeekable = 1;
    return SQLITE_OK;
  }

  pScan->pkSeekable = rootIntKey
                  && bAllowIntSeek
                  && (pScan->idxNum & idxAny) != 0;

  if( pScan->pkSeekable && doltlitePkRangeIsEmptyIntKey(&pScan->pkRange) ){
    prollyCursorClose(pCur);
    return SQLITE_OK;
  }

  if( pScan->pkSeekable && (pScan->idxNum & idxEq) && pScan->pkRange.hasPkLo ){
    rc = prollyCursorSeekInt(pCur, pScan->pkRange.pkLo, &res);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(pCur);
      return rc;
    }
    if( res!=0 || !prollyCursorIsValid(pCur) ){
      prollyCursorClose(pCur);
      return SQLITE_OK;
    }
    *pCurOpen = 1;
    return SQLITE_OK;
  }

  if( pScan->pkSeekable && pScan->pkRange.hasPkLo ){
    i64 startKey = pScan->pkRange.pkLo;
    if( pScan->pkRange.pkLoStrict ) startKey++;
    rc = prollyCursorSeekInt(pCur, startKey, &res);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(pCur);
      return rc;
    }
    if( res<0 ){
      rc = prollyCursorNext(pCur);
      if( rc!=SQLITE_OK ){
        prollyCursorClose(pCur);
        return rc;
      }
    }
    if( !prollyCursorIsValid(pCur)
     || !doltlitePkRangeMatchesCursorUpper(&pScan->pkRange, pCur) ){
      prollyCursorClose(pCur);
      return SQLITE_OK;
    }
    *pCurOpen = 1;
    return SQLITE_OK;
  }

  rc = prollyCursorFirst(pCur, &res);
  if( rc!=SQLITE_OK ){
    prollyCursorClose(pCur);
    return rc;
  }
  if( res ){
    prollyCursorClose(pCur);
    return SQLITE_OK;
  }
  if( pScan->pkSeekable && pScan->pkRange.hasPkHi
   && !doltlitePkRangeMatchesCursorUpper(&pScan->pkRange, pCur) ){
    prollyCursorClose(pCur);
    return SQLITE_OK;
  }
  *pCurOpen = 1;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltlitePkCursorNext(
  ProllyCursor *pCur,
  int *pCurOpen,
  const DoltlitePkScan *pScan,
  int idxEq
){
  int rc;
  if( !*pCurOpen ) return SQLITE_OK;
  if( (pScan->idxNum & idxEq)
   && ((pScan->pkSeekable && pScan->pkRange.hasPkLo) || pScan->pkBlobSeekable) ){
    prollyCursorClose(pCur);
    *pCurOpen = 0;
    return SQLITE_OK;
  }
  rc = prollyCursorNext(pCur);
  if( rc!=SQLITE_OK ){
    prollyCursorClose(pCur);
    *pCurOpen = 0;
    return rc;
  }
  if( !prollyCursorIsValid(pCur)
   || (pScan->pkSeekable
       && !doltlitePkRangeMatchesCursorUpper(&pScan->pkRange, pCur)) ){
    prollyCursorClose(pCur);
    *pCurOpen = 0;
  }
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabOpenPkScan(
  DoltliteVtabCursorCommon *c,
  DoltlitePkScan *pScan,
  const DoltliteVtabCommon *v,
  const DoltliteSideCols *pSide,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pTableRoot,
  u8 flags,
  Table *pLiveTab,
  int idxEq,
  int idxAny
){
  int bAllowBlob = doltliteSideColsMatchClusteredPk(pSide, &v->cols,
                       pLiveTab ? sqlite3PrimaryKeyIndex(pLiveTab) : 0);
  int bAllowInt = doltliteSideColsMatchIntPk(pSide, &v->cols);
  if( !prollyHashIsEmpty(pTableRoot) ){
    c->rootIntKey = (flags & PROLLY_NODE_INTKEY) != 0;
  }
  return doltlitePkCursorOpen(&c->tblCur, &c->tblCurOpen, pScan,
                              cs, pCache, pTableRoot, flags,
                              bAllowInt, bAllowBlob, idxEq, idxAny);
}

static SQLITE_INLINE int doltliteVtabStepPkScan(
  DoltliteVtabCursorCommon *c,
  const DoltlitePkScan *pScan,
  int idxEq
){
  return doltlitePkCursorNext(&c->tblCur, &c->tblCurOpen, pScan, idxEq);
}

static SQLITE_INLINE int doltliteVtabCommonDisconnect(
  sqlite3_vtab *pVtab
){
  DoltliteVtabCommon *v = (DoltliteVtabCommon*)pVtab;
  sqlite3_free(v->zTableName);
  doltliteFreeColInfo(&v->cols);
  sqlite3_free(v);
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabCommonEof(
  sqlite3_vtab_cursor *cur
){
  DoltliteVtabCursorCommon *c = (DoltliteVtabCursorCommon*)cur;
  return !c->hasRow;
}

static SQLITE_INLINE int doltliteVtabCommonRowid(
  sqlite3_vtab_cursor *cur,
  sqlite3_int64 *r
){
  *r = ((DoltliteVtabCursorCommon*)cur)->iRowid;
  return SQLITE_OK;
}

/* Allocates nByte (>= sizeof(DoltliteVtabCommon)); caller fills trailing fields. */
int doltliteLoadHistoricalTableColumns(sqlite3*, const char*, const char*,
                                       DoltliteColInfo*, char**);

static SQLITE_INLINE int doltliteVtabConnectTable(
  sqlite3 *db, int argc, const char *const *argv,
  const char *zPrefix, int nByte,
  char *(*xBuildSchema)(const DoltliteColInfo*),
  int historical,
  sqlite3_vtab **ppVtab, char **pzErr
){
  DoltliteVtabCommon *v;
  const char *zMod = argv[0];
  size_t nPrefix = strlen(zPrefix);
  char *zSchema;
  int rc;

  v = sqlite3_malloc(nByte);
  if( !v ) return SQLITE_NOMEM;
  memset(v, 0, nByte);
  v->db = db;

  if( zMod && strncmp(zMod, zPrefix, nPrefix)==0 ){
    v->zTableName = sqlite3_mprintf("%s", zMod + nPrefix);
  }else if( argc > 3 ){
    v->zTableName = sqlite3_mprintf("%s", argv[3]);
  }else{
    v->zTableName = sqlite3_mprintf("");
  }
  if( !v->zTableName ){
    doltliteVtabCommonDisconnect(&v->base);
    return SQLITE_NOMEM;
  }

  {
    Table *pLiveTab = sqlite3FindTable(db, v->zTableName, "main");
    if( pLiveTab && IsVirtual(pLiveTab) ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf("virtual table '%s' is not supported by %s",
                                 v->zTableName, zMod ? zMod : zPrefix);
      }
      doltliteVtabCommonDisconnect(&v->base);
      return SQLITE_ERROR;
    }
  }

  if( historical ){
    rc = doltliteLoadHistoricalTableColumns(db, zMod, v->zTableName,
                                             &v->cols, pzErr);
  }else{
    rc = doltliteLoadUserTableColumns(db, v->zTableName, &v->cols, pzErr);
  }
  if( rc==SQLITE_OK && v->cols.nCol<=0 ) rc = SQLITE_NOTFOUND;
  if( rc==SQLITE_NOTFOUND
   || (rc==SQLITE_ERROR && v->cols.nCol<=0
    && !(pzErr && *pzErr && strncmp(*pzErr, "virtual table ", 14)==0)) ){
    if( pzErr ){
      sqlite3_free(*pzErr);
      *pzErr = sqlite3_mprintf("no such table: %s", zMod);
      rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
    }else{
      rc = SQLITE_ERROR;
    }
  }
  if( rc==SQLITE_OK ){
    zSchema = xBuildSchema(&v->cols);
    if( !zSchema ){
      rc = SQLITE_NOMEM;
    }else{
      rc = doltliteDeclareVtab(db, zSchema);
      sqlite3_free(zSchema);
    }
  }
  if( rc!=SQLITE_OK ){
    doltliteVtabCommonDisconnect(&v->base);
    return rc;
  }
  sqlite3_vtab_config(db, SQLITE_VTAB_INNOCUOUS);
  *ppVtab = &v->base;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabConnectUserTable(
  sqlite3 *db, int argc, const char *const *argv,
  const char *zPrefix, int nByte,
  char *(*xBuildSchema)(const DoltliteColInfo*),
  sqlite3_vtab **ppVtab, char **pzErr
){
  return doltliteVtabConnectTable(db, argc, argv, zPrefix, nByte,
                                  xBuildSchema, 0, ppVtab, pzErr);
}

static SQLITE_INLINE int doltliteVtabConnectHistoricalTable(
  sqlite3 *db, int argc, const char *const *argv,
  const char *zPrefix, int nByte,
  char *(*xBuildSchema)(const DoltliteColInfo*),
  sqlite3_vtab **ppVtab, char **pzErr
){
  return doltliteVtabConnectTable(db, argc, argv, zPrefix, nByte,
                                  xBuildSchema, 1, ppVtab, pzErr);
}

static SQLITE_INLINE int doltliteVtabArgText2(
  sqlite3_vtab *pVtab,
  sqlite3_value *pVal,
  const char *zPrefix,
  const char *zSuffix,
  const char **pzOut
){
  const char *z;
  if( !pVal || sqlite3_value_type(pVal)==SQLITE_NULL ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf(
        "%s%s: invalid argument: NULL", zPrefix, zSuffix ? zSuffix : "");
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  z = (const char*)sqlite3_value_text(pVal);
  if( !z ) return SQLITE_NOMEM;
  if( memchr(z, 0, (size_t)sqlite3_value_bytes(pVal))!=0 ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = sqlite3_mprintf(
        "%s%s: invalid argument: contains a NUL byte",
        zPrefix, zSuffix ? zSuffix : "");
    return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  *pzOut = z;
  return SQLITE_OK;
}

static SQLITE_INLINE int doltliteVtabArgText(
  sqlite3_vtab *pVtab,
  sqlite3_value *pVal,
  const char *zVtabName,
  const char **pzOut
){
  return doltliteVtabArgText2(pVtab, pVal, zVtabName, "", pzOut);
}

static SQLITE_INLINE int doltliteVtabSetNotFoundError(
  sqlite3_vtab *pVtab,
  sqlite3 *db,
  int rc,
  const char *zFmt,
  ...
){
  int csRc;
  va_list ap;
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = 0;
  csRc = doltliteVtabMapChunkSourceError(pVtab, db, rc, SQLITE_OK);
  if( csRc!=SQLITE_OK ) return csRc;
  va_start(ap, zFmt);
  pVtab->zErrMsg = sqlite3_vmprintf(zFmt, ap);
  va_end(ap);
  return pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

#endif
