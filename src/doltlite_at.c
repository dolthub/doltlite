
#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "doltlite_commit.h"
#include "doltlite_ancestor.h"
#include "doltlite_internal.h"

#include <string.h>
#include <time.h>

#define AT_IDX_REF    0x01
#define AT_IDX_PK_EQ  0x02
#define AT_IDX_PK_GE  0x04
#define AT_IDX_PK_LE  0x08
#define AT_IDX_PK_GT  0x10
#define AT_IDX_PK_LT  0x20
#define AT_IDX_PK_ANY \
  (AT_IDX_PK_EQ|AT_IDX_PK_GE|AT_IDX_PK_LE|AT_IDX_PK_GT|AT_IDX_PK_LT)

/* A table without a rowid is declared WITHOUT ROWID with its primary key,
** so SQLite identifies its rows by key: a RIGHT or FULL JOIN records which
** right-hand rows matched by rowid, or by primary key for WITHOUT ROWID, and
** a scan position is not stable across the PK seeks xFilter does. Tables
** with a rowid report their integer key from atRowid instead. */
static int atAppendPrimaryKey(sqlite3_str *pStr, const DoltliteColInfo *ci,
                              const char *const *azReserved, int nReserved){
  int k, i;
  if( ci->bHasRowid || ci->nPk<=0 || !ci->aColToRec ) return SQLITE_OK;
  for(k=0; k<ci->nPk; k++){
    for(i=0; i<ci->nCol && ci->aColToRec[i]!=k; i++){}
    if( i==ci->nCol ) return SQLITE_OK;
  }
  sqlite3_str_appendall(pStr, ", PRIMARY KEY(");
  for(k=0; k<ci->nPk; k++){
    char *zColumn;
    for(i=0; ci->aColToRec[i]!=k; i++){}
    zColumn = doltliteDisambiguatedColumnName(ci->azName,ci->nCol,i,"",
                                              azReserved,nReserved);
    if( !zColumn ) return SQLITE_NOMEM;
    sqlite3_str_appendf(pStr, "%s\"%w\"", k>0 ? ", " : "", zColumn);
    sqlite3_free(zColumn);
  }
  sqlite3_str_appendall(pStr, ")");
  return sqlite3_str_errcode(pStr);
}

static char *atBuildSchema(const DoltliteColInfo *ci){
  static const char *const azReserved[] = {"commit_ref"};
  sqlite3_str *pStr = sqlite3_str_new(0);
  char *z;
  int bWithoutRowid = 0;
  if( !pStr ) return 0;
  sqlite3_str_appendall(pStr, "CREATE TABLE x(");
  if( doltliteAppendDisambiguatedColumnList(
          pStr,ci->azName,ci->nCol,"",", ",azReserved,
          ArraySize(azReserved),ci->iPkCol,ci->azDecl)!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return 0;
  }
  sqlite3_str_appendall(pStr, ", commit_ref TEXT HIDDEN");
  {
    sqlite3_uint64 nBefore = (sqlite3_uint64)sqlite3_str_length(pStr);
    if( atAppendPrimaryKey(pStr,ci,azReserved,ArraySize(azReserved))
          !=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
    bWithoutRowid = (sqlite3_uint64)sqlite3_str_length(pStr)>nBefore;
  }
  sqlite3_str_appendall(pStr, bWithoutRowid ? ") WITHOUT ROWID" : ")");
  z = sqlite3_str_finish(pStr);
  return z;
}

typedef struct AtVtab AtVtab;
struct AtVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  DoltliteColInfo cols;
};

typedef struct AtCursor AtCursor;
struct AtCursor {
  DoltliteVtabCursorCommon common;
  /* Invalid renders with the declared layout. */
  DoltliteSideCols side;
  char *zCommitRef;
  int idxNum;
  int pkSeekable;
  int pkBlobSeekable;
  DoltlitePkRange pkRange;
  u8 *pPkBlob;
  int nPkBlob;
};

static int atTakeChunkSourceError(
  ChunkStore *cs,
  char **pzErr,
  int *pRc
){
  int sourceRc = SQLITE_OK;
  char *zErr = chunkStoreSourceTakeError(cs, &sourceRc);
  if( !zErr && sourceRc==SQLITE_OK ) return 0;
  if( pzErr ) *pzErr = zErr;
  else sqlite3_free(zErr);
  if( pRc && sourceRc!=SQLITE_OK ) *pRc = sourceRc;
  return 1;
}

static int atEnqueueReachableRoots(
  sqlite3 *db,
  DoltliteCommitQueue *pQueue
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const BranchRef *aBr = 0;
  const TagRef *aTag = 0;
  const TrackingBranch *aTracking = 0;
  int nBr = 0, nTag = 0, nTracking = 0;
  int i, rc = SQLITE_OK;
  ProllyHash head;

  if( !cs ) return SQLITE_OK;
  memset(&head, 0, sizeof(head));
  doltliteGetSessionHead(db, &head);
  rc = doltliteCommitQueueEnqueue(pQueue, &head);
  refsTableGetBranches(&cs->refs, &nBr, &aBr);
  for(i=0; i<nBr && rc==SQLITE_OK; i++){
    rc = doltliteCommitQueueEnqueue(pQueue, &aBr[i].commitHash);
  }
  refsTableGetTags(&cs->refs, &nTag, &aTag);
  for(i=0; i<nTag && rc==SQLITE_OK; i++){
    rc = doltliteCommitQueueEnqueue(pQueue, &aTag[i].commitHash);
  }
  refsTableGetTracking(&cs->refs, &nTracking, &aTracking);
  for(i=0; i<nTracking && rc==SQLITE_OK; i++){
    rc = doltliteCommitQueueEnqueue(pQueue, &aTracking[i].commitHash);
  }
  return rc;
}

/* True if the live table schema hashes to pSchemaHash (safe to render as declared). */
static int sideColsDeclaredSchemaMatches(
  sqlite3 *db,
  const char *zTable,
  const ProllyHash *pSchemaHash,
  int *pbMatch
){
  sqlite3_stmt *pStmt = 0;
  char *zQ;
  int rc;

  *pbMatch = 0;
  zQ = sqlite3_mprintf(
      "SELECT sql, name FROM main.sqlite_master"
      " WHERE type='table' AND name=%Q COLLATE NOCASE",
      zTable);
  if( !zQ ) return SQLITE_NOMEM;
  rc = sqlite3_prepare_v2(db, zQ, -1, &pStmt, 0);
  sqlite3_free(zQ);
  if( rc!=SQLITE_OK ) return rc;
  if( sqlite3_step(pStmt)==SQLITE_ROW ){
    const char *zSql = (const char*)sqlite3_column_text(pStmt, 0);
    const char *zActualName = (const char*)sqlite3_column_text(pStmt, 1);
    if( zSql && zSql[0] ){
      char *zCanon = doltliteCanonicalizeSchemaSql(
          zSql, zActualName ? zActualName : zTable);
      if( zCanon ){
        ProllyHash h;
        prollyHashCompute((const u8*)zCanon, (int)strlen(zCanon), &h);
        *pbMatch = prollyHashCompare(&h, pSchemaHash)==0;
        sqlite3_free(zCanon);
      }
    }
  }
  sqlite3_finalize(pStmt);
  return SQLITE_OK;
}

static int atOpenSchemaDb(sqlite3 *db, sqlite3 **ppTmp){
  sqlite3 *tmp = 0;
  HashElem *pElem;
  int i, rc;
  *ppTmp = 0;
  rc = sqlite3_open(":memory:", &tmp);
  if( rc==SQLITE_OK ){
    /* Bypass stock-SQLite dolt_* rejection on the scratch :memory: db. */
    tmp->mDbFlags |= DBFLAG_DoltliteDump;
  }
  sqlite3_mutex_enter(db->mutex);
  for(pElem=sqliteHashFirst(&db->aCollSeq); rc==SQLITE_OK && pElem;
      pElem=sqliteHashNext(pElem)){
    CollSeq *aColl = sqliteHashData(pElem);
    for(i=0; i<3 && rc==SQLITE_OK; i++){
      CollSeq *pColl = &aColl[i];
      int enc = pColl->enc & SQLITE_UTF16_ALIGNED
          ? SQLITE_UTF16_ALIGNED : pColl->enc;
      if( !pColl->xCmp ) continue;
      /* The caller owns collation contexts; this connection only borrows them. */
      rc = sqlite3_create_collation(tmp, pColl->zName, enc,
                                    pColl->pUser, pColl->xCmp);
    }
  }
  sqlite3_mutex_leave(db->mutex);
  if( rc!=SQLITE_OK ){
    sqlite3_close(tmp);
    return rc;
  }
  *ppTmp = tmp;
  return SQLITE_OK;
}

static int atCreateSchemaTable(sqlite3 *db, const SchemaEntry *entry){
  const char *sql = entry->zSql;
  if( sqlite3_stricmp(entry->zName,"sqlite_sequence")==0 ){
    sql = "CREATE TABLE doltlite_sequence_schema(id INTEGER PRIMARY KEY AUTOINCREMENT)";
  }else if( sqlite3_stricmp(entry->zName,"sqlite_stat1")==0
         || sqlite3_stricmp(entry->zName,"sqlite_stat4")==0 ){
    sql = "ANALYZE main.sqlite_schema";
  }
  return sqlite3_exec(db,sql,0,0,0);
}

/* Load columns as pCatHash declares them. Invalid-side fallback to declared
** layout is allowed only when the table is absent or the live schema is
** identical; otherwise fail rather than decode with the wrong layout. */
int doltliteSideColsLoad(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const ProllyHash *pSchemaHash,
  const char *zTable,
  const DoltliteColInfo *pDeclared,
  int bSideHasData,
  DoltliteSideCols *pSide
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry entry;
  int found = 0;
  sqlite3 *tmp = 0;
  int i, j;
  int rc;

  if( pSide->valid
   && prollyHashCompare(&pSide->schemaHash, pSchemaHash)==0 ){
    return SQLITE_OK;
  }
  doltliteSideColsClear(pSide);
  if( !cs || !pCache || prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;

  rc = loadSchemaEntryFromCatalog(db, cs, pCache, pCatHash, zTable,
                                  &entry, &found);
  if( rc!=SQLITE_OK ) return rc;
  if( !found || !entry.zSql
   || (entry.zType && sqlite3_stricmp(entry.zType, "table")!=0) ){
    clearSchemaEntry(&entry);
    return bSideHasData ? SQLITE_CORRUPT : SQLITE_OK;
  }

  rc = atOpenSchemaDb(db, &tmp);
  if( rc==SQLITE_OK ) rc = atCreateSchemaTable(tmp, &entry);
  if( rc==SQLITE_OK ) rc = doltliteGetReaderColumnNames(tmp, zTable, &pSide->ci);
  /* Affinity belongs to this commit. The live REAL affinity rounds an
  ** integer the commit stored exactly. */
  if( rc==SQLITE_OK ) rc = doltliteLoadColumnDeclarations(tmp, zTable, &pSide->ci);
  if( tmp ) sqlite3_close(tmp);
  clearSchemaEntry(&entry);
  if( rc!=SQLITE_OK || pSide->ci.nCol<=0 ){
    int match = 0;
    int rc2;
    doltliteSideColsClear(pSide);
    rc2 = sideColsDeclaredSchemaMatches(db, zTable, pSchemaHash, &match);
    if( rc2==SQLITE_OK && match ) return SQLITE_OK;
    if( rc2!=SQLITE_OK ) return rc2;
    return rc==SQLITE_OK ? SQLITE_ERROR : rc;
  }

  if( pDeclared->nCol>0 ){
    pSide->aDeclToSide = sqlite3_malloc(pDeclared->nCol * (int)sizeof(int));
    if( !pSide->aDeclToSide ){
      doltliteSideColsClear(pSide);
      return SQLITE_NOMEM;
    }
    for(i=0; i<pDeclared->nCol; i++){
      pSide->aDeclToSide[i] = -1;
      for(j=0; j<pSide->ci.nCol; j++){
        if( sqlite3_stricmp(pDeclared->azName[i], pSide->ci.azName[j])==0 ){
          pSide->aDeclToSide[i] = j;
          break;
        }
      }
    }
  }
  memcpy(&pSide->schemaHash, pSchemaHash, sizeof(ProllyHash));
  pSide->valid = 1;
  return SQLITE_OK;
}

static const char *atHistoricalLiteralArg(sqlite3 *db, int iArg){
  ExprList *pArgs = db->pDoltliteHistoricalArgs;
  Expr *pExpr;
  if( !pArgs || iArg<0 || iArg>=pArgs->nExpr ) return 0;
  pExpr = pArgs->a[iArg].pExpr;
  return pExpr && pExpr->op==TK_STRING ? pExpr->u.zToken : 0;
}

static int atResolveSchemaRef(
  sqlite3 *db,
  const char *zRef,
  int allowWorkspace,
  ProllyHash *pCommit,
  ProllyHash *pCatalog
){
  DoltliteCommit commit;
  int rc;

  memset(&commit, 0, sizeof(commit));
  memset(pCommit, 0, sizeof(*pCommit));
  memset(pCatalog, 0, sizeof(*pCatalog));
  if( allowWorkspace
   && (doltliteRefIsWorking(zRef) || doltliteRefIsStaged(zRef)) ){
    rc = doltliteResolveCatalogHashForRef(db, zRef, pCatalog);
    if( rc==SQLITE_OK ) doltliteGetSessionHead(db, pCommit);
    return rc;
  }

  rc = doltliteResolveRef(db, zRef, pCommit);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, pCommit, &commit);
  if( rc==SQLITE_OK ) *pCatalog = commit.catalogHash;
  doltliteCommitClear(&commit);
  return rc;
}

static int atResolveLiteralScope(
  sqlite3 *db,
  const char *zModule,
  ProllyHash *aCommit,
  ProllyHash *aCatalog,
  int *pnRef,
  int *pScoped,
  char **pzErr
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ExprList *pArgs = db->pDoltliteHistoricalArgs;
  const char *azRef[2] = {0, 0};
  char *zLeft = 0;
  char *zRight = 0;
  int allowWorkspace = 0;
  int nRef = 0;
  int rangeType = DOLTLITE_RANGE_NONE;
  int primary;
  int i;
  int rc = SQLITE_OK;

  *pnRef = 0;
  *pScoped = 0;
  if( !pArgs || !zModule ) return SQLITE_OK;
  if( sqlite3_strnicmp(zModule, "dolt_at_", 8)==0 ){
    if( pArgs->nExpr!=1 ) return SQLITE_OK;
    azRef[0] = atHistoricalLiteralArg(db, 0);
    allowWorkspace = 1;
    nRef = azRef[0] ? 1 : 0;
  }else if( sqlite3_strnicmp(zModule, "dolt_history_", 13)==0 ){
    if( pArgs->nExpr!=1 ) return SQLITE_OK;
    azRef[0] = atHistoricalLiteralArg(db, 0);
    nRef = azRef[0] ? 1 : 0;
  }else if( sqlite3_strnicmp(zModule, "dolt_diff_", 10)==0 ){
    allowWorkspace = 1;
    if( pArgs->nExpr==2 ){
      azRef[0] = atHistoricalLiteralArg(db, 1);
      azRef[1] = atHistoricalLiteralArg(db, 0);
      nRef = azRef[0] && azRef[1] ? 2 : 0;
    }else if( pArgs->nExpr==1 ){
      const char *zSpec = atHistoricalLiteralArg(db, 0);
      if( zSpec ){
        rc = doltliteSplitRevisionRange(
            zSpec, &zLeft, &zRight, &rangeType);
        if( rc==SQLITE_OK ){
          azRef[0] = zRight;
          azRef[1] = zLeft;
          nRef = 2;
        }else if( rc==SQLITE_NOMEM ){
          goto done;
        }else{
          rc = SQLITE_OK;
        }
      }
    }
  }
  if( nRef==0 ) goto done;

  for(i=0; i<nRef; i++){
    rc = atResolveSchemaRef(db, azRef[i], allowWorkspace,
                            &aCommit[i], &aCatalog[i]);
    if( rc!=SQLITE_OK ) goto resolve_failed;
  }
  if( rangeType==DOLTLITE_RANGE_THREE_DOT ){
    DoltliteCommit ancestorCommit;
    ProllyHash ancestor;
    memset(&ancestorCommit, 0, sizeof(ancestorCommit));
    rc = doltliteFindAncestor(db, &aCommit[1], &aCommit[0], &ancestor);
    if( rc==SQLITE_OK ){
      rc = doltliteLoadCommit(db, &ancestor, &ancestorCommit);
    }
    if( rc==SQLITE_OK ){
      aCommit[1] = ancestor;
      aCatalog[1] = ancestorCommit.catalogHash;
    }
    doltliteCommitClear(&ancestorCommit);
    if( rc!=SQLITE_OK ) goto resolve_failed;
  }
  *pnRef = nRef;
  *pScoped = 1;
  goto done;

resolve_failed:
  primary = rc & 0xff;
  if( atTakeChunkSourceError(cs, pzErr, &rc) ) goto done;
  if( primary==SQLITE_ERROR || primary==SQLITE_NOTFOUND ) rc = SQLITE_OK;

done:
  sqlite3_free(zLeft);
  sqlite3_free(zRight);
  return rc;
}

static Table *atFindLiveTable(sqlite3 *db, const char *zName){
  Table *p = sqlite3FindTable(db, zName, "main");
  if( !p || IsView(p) || IsVirtual(p) ) return 0;
  return p;
}

int doltliteLoadColumnDeclarations(
  sqlite3 *db, const char *zTable, DoltliteColInfo *ci
){
  Table *pTab;
  int i, rc = SQLITE_OK;
  if( ci->nCol==0 ) return SQLITE_OK;
  ci->azDecl = sqlite3_malloc64(ci->nCol*sizeof(char*));
  if( !ci->azDecl ) return SQLITE_NOMEM;
  memset(ci->azDecl, 0, ci->nCol*sizeof(char*));
  ci->aAffinity = sqlite3_malloc(ci->nCol);
  if( !ci->aAffinity ) return SQLITE_NOMEM;
  sqlite3_mutex_enter(db->mutex);
  pTab = atFindLiveTable(db, zTable);
  if( !pTab ) rc = SQLITE_NOTFOUND;
  for(i=0; rc==SQLITE_OK && i<ci->nCol; i++){
    int iCol = sqlite3ColumnIndex(pTab, ci->azName[i]);
    const char *zType = "BLOB";
    const char *zColl;
    if( iCol<0 ){
      rc = SQLITE_CORRUPT;
      break;
    }
    ci->aAffinity[i] = pTab->aCol[iCol].affinity;
    switch( ci->aAffinity[i] ){
      case SQLITE_AFF_TEXT: zType = "TEXT"; break;
      case SQLITE_AFF_NUMERIC: zType = "NUMERIC"; break;
      case SQLITE_AFF_INTEGER: zType = "INTEGER"; break;
      case SQLITE_AFF_REAL: zType = "REAL"; break;
    }
    zColl = sqlite3ColumnColl(&pTab->aCol[iCol]);
    ci->azDecl[i] = sqlite3_mprintf(" %s COLLATE \"%w\"",
                                     zType,zColl ? zColl : "BINARY");
    if( !ci->azDecl[i] ) rc = SQLITE_NOMEM;
  }
  sqlite3_mutex_leave(db->mutex);
  return rc;
}

static int atLoadSchemaColumns(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pCatalog,
  const char *zTableName,
  DoltliteColInfo *pCols,
  int *pbIsVtab
){
  SchemaEntry entry;
  int found = 0;
  sqlite3 *tmp = 0;
  int rc;

  if( pbIsVtab ) *pbIsVtab = 0;
  memset(&entry, 0, sizeof(entry));
  if( prollyHashIsEmpty(pCatalog) ) return SQLITE_OK;
  rc = loadSchemaEntryFromCatalog(db, cs, pCache, pCatalog,
                                  zTableName, &entry, &found);
  if( rc==SQLITE_OK && found && entry.zSql
   && (!entry.zType || sqlite3_stricmp(entry.zType, "table")==0) ){
    if( doltliteSchemaEntryIsVtab(&entry) ){
      if( pbIsVtab ) *pbIsVtab = 1;
      clearSchemaEntry(&entry);
      return SQLITE_ERROR;
    }
    rc = atOpenSchemaDb(db, &tmp);
    if( rc==SQLITE_OK ) rc = atCreateSchemaTable(tmp, &entry);
    if( rc==SQLITE_OK ) rc = doltliteGetReaderColumnNames(tmp, zTableName, pCols);
    if( rc==SQLITE_OK ) rc = doltliteLoadColumnDeclarations(tmp, zTableName, pCols);
    if( rc!=SQLITE_OK ){
      doltliteFreeColInfo(pCols);
    }else if( pCols->nCol<=0 ){
      doltliteFreeColInfo(pCols);
      rc = SQLITE_NOTFOUND;
    }
  }
  if( tmp ) sqlite3_close(tmp);
  clearSchemaEntry(&entry);
  return rc;
}

/* Columns present on the current tip but not on the requested snapshot
** stay in the declaration so a later rename or add still projects as
** NULL. Their record slot is absent on this snapshot. */
static int atAppendMissingColumns(
  DoltliteColInfo *pDst,
  const DoltliteColInfo *pSrc
){
  int i, j, nAdd, nOld, nOut;
  char **azName, **azDecl;
  u8 *aAffinity;
  u8 *aGenerated;
  DoltliteSerialValue *aDefault;
  int *aColToRec;
  int nameWasNull, declWasNull, affWasNull, recWasNull, genWasNull, dfltWasNull;

  if( !pSrc || pSrc->nCol<=0 || !pSrc->azName ) return SQLITE_OK;
  nAdd = 0;
  for(i=0; i<pSrc->nCol; i++){
    int seen = 0;
    if( !pSrc->azName[i] ) continue;
    for(j=0; j<pDst->nCol; j++){
      if( pDst->azName && pDst->azName[j]
       && sqlite3_stricmp(pDst->azName[j], pSrc->azName[i])==0 ){
        seen = 1;
        break;
      }
    }
    if( !seen ) nAdd++;
  }
  if( nAdd==0 ) return SQLITE_OK;

  nOld = pDst->nCol;
  nOut = nOld + nAdd;
  nameWasNull = pDst->azName==0;
  declWasNull = pDst->azDecl==0;
  affWasNull = pDst->aAffinity==0;
  recWasNull = pDst->aColToRec==0;
  genWasNull = pDst->aGenerated==0;
  dfltWasNull = pDst->aDefault==0;
  azName = sqlite3_realloc(pDst->azName, nOut*(int)sizeof(char*));
  azDecl = sqlite3_realloc(pDst->azDecl, nOut*(int)sizeof(char*));
  aAffinity = sqlite3_realloc(pDst->aAffinity, nOut);
  aColToRec = sqlite3_realloc(pDst->aColToRec, nOut*(int)sizeof(int));
  aGenerated = genWasNull ? 0 : sqlite3_realloc(pDst->aGenerated, nOut);
  aDefault = dfltWasNull ? 0 : sqlite3_realloc64(
      pDst->aDefault, (sqlite3_uint64)nOut * sizeof(DoltliteSerialValue));
  if( !azName || !azDecl || !aAffinity || !aColToRec
   || (!genWasNull && !aGenerated) || (!dfltWasNull && !aDefault) ){
    if( azName ){
      if( nameWasNull ) sqlite3_free(azName);
      else pDst->azName = azName;
    }
    if( azDecl ){
      if( declWasNull ) sqlite3_free(azDecl);
      else pDst->azDecl = azDecl;
    }
    if( aAffinity ){
      if( affWasNull ) sqlite3_free(aAffinity);
      else pDst->aAffinity = aAffinity;
    }
    if( aColToRec ){
      if( recWasNull ) sqlite3_free(aColToRec);
      else pDst->aColToRec = aColToRec;
    }
    if( aGenerated ) pDst->aGenerated = aGenerated;
    if( aDefault ) pDst->aDefault = aDefault;
    return SQLITE_NOMEM;
  }
  pDst->azName = azName;
  pDst->azDecl = azDecl;
  pDst->aAffinity = aAffinity;
  pDst->aColToRec = aColToRec;
  pDst->aGenerated = aGenerated;
  pDst->aDefault = aDefault;
  if( nameWasNull ){
    for(i=0; i<nOld; i++) pDst->azName[i] = 0;
  }
  if( declWasNull ){
    for(i=0; i<nOld; i++) pDst->azDecl[i] = 0;
  }
  if( affWasNull ){
    for(i=0; i<nOld; i++) pDst->aAffinity[i] = SQLITE_AFF_BLOB;
  }
  if( recWasNull ){
    for(i=0; i<nOld; i++) pDst->aColToRec[i] = i;
  }
  for(i=nOld; i<nOut; i++){
    pDst->azName[i] = 0;
    pDst->azDecl[i] = 0;
    pDst->aAffinity[i] = SQLITE_AFF_BLOB;
    pDst->aColToRec[i] = -1;
    if( pDst->aGenerated ) pDst->aGenerated[i] = DOLTLITE_GEN_NONE;
    if( pDst->aDefault ){
      memset(&pDst->aDefault[i], 0, sizeof(pDst->aDefault[i]));
      pDst->aDefault[i].eType = SQLITE_NULL;
    }
  }

  nOut = nOld;
  for(i=0; i<pSrc->nCol; i++){
    int seen = 0;
    if( !pSrc->azName[i] ) continue;
    for(j=0; j<nOut; j++){
      if( pDst->azName[j]
       && sqlite3_stricmp(pDst->azName[j], pSrc->azName[i])==0 ){
        seen = 1;
        break;
      }
    }
    if( seen ) continue;
    pDst->azName[nOut] = sqlite3_mprintf("%s", pSrc->azName[i]);
    if( !pDst->azName[nOut] ) return SQLITE_NOMEM;
    if( pSrc->azDecl && pSrc->azDecl[i] ){
      pDst->azDecl[nOut] = sqlite3_mprintf("%s", pSrc->azDecl[i]);
      if( !pDst->azDecl[nOut] ){
        sqlite3_free(pDst->azName[nOut]);
        pDst->azName[nOut] = 0;
        return SQLITE_NOMEM;
      }
    }
    if( pSrc->aAffinity ) pDst->aAffinity[nOut] = pSrc->aAffinity[i];
    if( pDst->aGenerated ){
      pDst->aGenerated[nOut] = (pSrc->aGenerated && i<pSrc->nCol)
          ? pSrc->aGenerated[i] : DOLTLITE_GEN_NONE;
    }
    pDst->aColToRec[nOut] = -1;
    nOut++;
    pDst->nCol = nOut;
  }
  return SQLITE_OK;
}

static int atMergeCommittedHeadColumns(
  sqlite3 *db,
  ChunkStore *cs,
  ProllyCache *pCache,
  const char *zTable,
  DoltliteColInfo *pCols
){
  ProllyHash headCat;
  DoltliteColInfo head;
  int rc;

  memset(&head, 0, sizeof(head));
  rc = doltliteResolveCatalogHashForRef(db, "HEAD", &headCat);
  if( rc==SQLITE_NOTFOUND ) return SQLITE_OK;
  if( rc!=SQLITE_OK ) return rc;
  rc = atLoadSchemaColumns(db, cs, pCache, &headCat, zTable, &head, 0);
  if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
  if( rc==SQLITE_OK ) rc = atAppendMissingColumns(pCols, &head);
  doltliteFreeColInfo(&head);
  return rc;
}

int doltliteLoadHistoricalTableColumns(
  sqlite3 *db,
  const char *zModule,
  const char *zTableName,
  DoltliteColInfo *pCols,
  char **pzErr
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash aCommit[2];
  ProllyHash aCatalog[2];
  DoltliteCommitQueue q;
  ProllyHash cur;
  int nRef = 0;
  int scoped = 0;
  int skipLive = 0;
  int staged = 0;
  int isVtab = 0;
  int has;
  int i;
  int rc;

  memset(pCols, 0, sizeof(*pCols));
  pCols->iPkCol = -1;
  /* A literal commit ref must declare that snapshot's columns. The live
  ** table is the working schema, so it can hide a column that exists
  ** only on the requested tip. Columns added on the current tip are
  ** still declared and read as NULL. WORKING keeps the live declaration. */
  if( zModule
   && (sqlite3_strnicmp(zModule, "dolt_at_", 8)==0
    || sqlite3_strnicmp(zModule, "dolt_history_", 13)==0) ){
    const char *zScoped = atHistoricalLiteralArg(db, 0);
    if( zScoped
     && !doltliteRefIsWorking(zScoped) ){
      skipLive = 1;
      staged = doltliteRefIsStaged(zScoped);
    }
  }
  if( !skipLive && atFindLiveTable(db, zTableName) ){
    rc = doltliteGetReaderColumnNames(db, zTableName, pCols);
    if( rc==SQLITE_OK ) rc = doltliteLoadColumnDeclarations(db, zTableName, pCols);
    if( rc!=SQLITE_OK ) return rc;
    if( pCols->nCol>0 ) return SQLITE_OK;
    doltliteFreeColInfo(pCols);
  }

  memset(aCommit, 0, sizeof(aCommit));
  memset(aCatalog, 0, sizeof(aCatalog));
  rc = atResolveLiteralScope(db, zModule, aCommit, aCatalog,
                             &nRef, &scoped, pzErr);
  for(i=0; rc==SQLITE_OK && i<nRef && pCols->nCol<=0; i++){
    rc = atLoadSchemaColumns(
        db, cs, pCache, &aCatalog[i], zTableName, pCols, &isVtab);
    if( isVtab ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf("virtual table '%s' is not supported by %s",
                                 zTableName, zModule ? zModule : "");
      }
      return SQLITE_ERROR;
    }
    if( rc==SQLITE_NOTFOUND ){
      if( !atTakeChunkSourceError(cs, pzErr, &rc) ) rc = SQLITE_OK;
    }else if( rc!=SQLITE_OK ){
      atTakeChunkSourceError(cs, pzErr, &rc);
    }
  }
  if( rc!=SQLITE_OK ) return rc;
  if( pCols->nCol>0 ){
    if( skipLive ){
      rc = atMergeCommittedHeadColumns(
          db, cs, pCache, zTableName, pCols);
      if( rc==SQLITE_OK && staged && atFindLiveTable(db, zTableName) ){
        DoltliteColInfo live;
        memset(&live,0,sizeof(live));
        rc = doltliteGetReaderColumnNames(db,zTableName,&live);
        if( rc==SQLITE_OK ) rc = doltliteLoadColumnDeclarations(db,zTableName,&live);
        if( rc==SQLITE_OK ) rc = atAppendMissingColumns(pCols,&live);
        doltliteFreeColInfo(&live);
      }
    }
    return rc;
  }

  memset(&q, 0, sizeof(q));
  memset(&cur, 0, sizeof(cur));
  rc = doltliteCommitQueueInit(&q, &cur);
  if( scoped ){
    for(i=0; i<nRef && rc==SQLITE_OK; i++){
      rc = doltliteCommitQueueEnqueue(&q, &aCommit[i]);
    }
  }else if( rc==SQLITE_OK ){
    rc = atEnqueueReachableRoots(db, &q);
  }
  while( rc==SQLITE_OK && pCols->nCol<=0 ){
    DoltliteCommit commit;
    memset(&commit, 0, sizeof(commit));
    rc = doltliteCommitQueueNext(&q, &cur, &has);
    if( rc!=SQLITE_OK || !has ) break;
    rc = doltliteLoadCommit(db, &cur, &commit);
    if( rc==SQLITE_OK ) rc = doltliteCommitQueueEnqueueParents(&q, &commit);
    if( rc==SQLITE_OK ){
      rc = atLoadSchemaColumns(
          db, cs, pCache, &commit.catalogHash, zTableName, pCols, &isVtab);
    }
    doltliteCommitClear(&commit);
    if( isVtab ){
      doltliteCommitQueueClear(&q);
      if( pzErr ){
        *pzErr = sqlite3_mprintf("virtual table '%s' is not supported by %s",
                                 zTableName, zModule ? zModule : "");
      }
      return SQLITE_ERROR;
    }
    if( rc==SQLITE_NOTFOUND ){
      if( !atTakeChunkSourceError(cs, pzErr, &rc) ) rc = SQLITE_OK;
    }else if( rc!=SQLITE_OK ){
      atTakeChunkSourceError(cs, pzErr, &rc);
    }
  }
  doltliteCommitQueueClear(&q);

  if( rc==SQLITE_OK && skipLive && pCols->nCol>0 ){
    rc = atMergeCommittedHeadColumns(db, cs, pCache, zTableName, pCols);
  }
  /* The snapshot never had this table. Declare the live columns anyway
  ** so the query can report that the table is absent at the ref. */
  if( rc==SQLITE_OK && pCols->nCol<=0
   && atFindLiveTable(db, zTableName) ){
    rc = doltliteGetReaderColumnNames(db, zTableName, pCols);
    if( rc==SQLITE_OK ) rc = doltliteLoadColumnDeclarations(db, zTableName, pCols);
    if( rc==SQLITE_OK && pCols->nCol<=0 ) doltliteFreeColInfo(pCols);
  }
  if( rc==SQLITE_OK && pCols->nCol<=0 ) return SQLITE_NOTFOUND;
  return rc;
}

static void atCursorReset(AtCursor *c){
  doltliteSideColsClear(&c->side);
  doltliteVtabCommonReset(&c->common);
  sqlite3_free(c->zCommitRef);
  c->zCommitRef = 0;
  sqlite3_free(c->pPkBlob);
  c->pPkBlob = 0;
  c->nPkBlob = 0;
  c->pkSeekable = 0;
  c->pkBlobSeekable = 0;
}

static int atConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  (void)pAux;
  return doltliteVtabConnectHistoricalTable(db, argc, argv,
                                            "dolt_at_",
                                            sizeof(AtVtab), atBuildSchema,
                                            ppVtab, pzErr);
}

static int atOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **pp){
  (void)pVtab;
  return doltliteVtabOpenCursor(pp, sizeof(AtCursor));
}

static int atClose(sqlite3_vtab_cursor *cur){
  AtCursor *c=(AtCursor*)cur;
  atCursorReset(c); sqlite3_free(c); return SQLITE_OK;
}

static int atBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  DoltliteVtabCommon *v=(DoltliteVtabCommon*)pVtab;
  int nCols=v->cols.nCol;
  int iRef=-1, iEq=-1, iGe=-1, iLe=-1, iGt=-1, iLt=-1;
  int i, argvIdx=1, idxNum=0;
  int iPkCol = v->cols.iPkCol;

  int refCol = nCols > 0 ? nCols : 2;
  (void)pVtab;

  if( !doltliteVtabArgUsable(pInfo, refCol) ) return SQLITE_CONSTRAINT;

  for(i=0;i<pInfo->nConstraint;i++){
    if(!pInfo->aConstraint[i].usable) continue;
    if( pInfo->aConstraint[i].iColumn==refCol
     && pInfo->aConstraint[i].op==SQLITE_INDEX_CONSTRAINT_EQ ){
      iRef=i;
    }else if( iPkCol>=0 && pInfo->aConstraint[i].iColumn==iPkCol ){
      switch( pInfo->aConstraint[i].op ){
        case SQLITE_INDEX_CONSTRAINT_EQ: if( iEq<0 ) iEq=i; break;
        case SQLITE_INDEX_CONSTRAINT_GE: if( iGe<0 ) iGe=i; break;
        case SQLITE_INDEX_CONSTRAINT_LE: if( iLe<0 ) iLe=i; break;
        case SQLITE_INDEX_CONSTRAINT_GT: if( iGt<0 ) iGt=i; break;
        case SQLITE_INDEX_CONSTRAINT_LT: if( iLt<0 ) iLt=i; break;
        default: break;
      }
    }
  }

  if(iRef>=0){
    pInfo->aConstraintUsage[iRef].argvIndex=argvIdx++;
    pInfo->aConstraintUsage[iRef].omit=1;
    idxNum |= AT_IDX_REF;
    /* Historical roots may differ in key shape: never omit PK constraints. */
    if( iPkCol<0 ){
      Table *pTab = atFindLiveTable(v->db, v->zTableName);
      Index *pPk = pTab ? sqlite3PrimaryKeyIndex(pTab) : 0;
      pInfo->idxNum = idxNum;
      if( doltliteBestIndexClusteredPkEq(pInfo, &v->cols, pPk, AT_IDX_PK_EQ,
                                         &argvIdx)!=SQLITE_OK ){
        return SQLITE_NOMEM;
      }
      idxNum = pInfo->idxNum;
    }else if( iEq>=0 ){
      pInfo->aConstraintUsage[iEq].argvIndex=argvIdx++;
      idxNum |= AT_IDX_PK_EQ;
    }else{
      if( iGe>=0 ){
        pInfo->aConstraintUsage[iGe].argvIndex=argvIdx++;
        idxNum |= AT_IDX_PK_GE;
      }
      if( iGt>=0 ){
        pInfo->aConstraintUsage[iGt].argvIndex=argvIdx++;
        idxNum |= AT_IDX_PK_GT;
      }
      if( iLe>=0 ){
        pInfo->aConstraintUsage[iLe].argvIndex=argvIdx++;
        idxNum |= AT_IDX_PK_LE;
      }
      if( iLt>=0 ){
        pInfo->aConstraintUsage[iLt].argvIndex=argvIdx++;
        idxNum |= AT_IDX_PK_LT;
      }
    }
    pInfo->idxNum=idxNum;
    pInfo->estimatedCost=1000.0;
    pInfo->estimatedRows=1000;
    if( idxNum & AT_IDX_PK_EQ ){
      pInfo->estimatedCost=10.0;
      pInfo->estimatedRows=1;
    }else if( idxNum & AT_IDX_PK_ANY ){
      pInfo->estimatedCost=100.0;
      pInfo->estimatedRows=100;
    }
  }else{
    pInfo->idxNum=0;
    pInfo->estimatedCost=1e12;
  }
  return SQLITE_OK;
}

static int atFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  AtCursor *c=(AtCursor*)cur;
  DoltliteVtabCommon *v=(DoltliteVtabCommon*)cur->pVtab;
  sqlite3 *db=v->db;
  ChunkStore *cs=doltliteGetChunkStore(db);
  void *pBt; ProllyCache *pCache;
  const char *zRef;
  ProllyHash catHash;
  ProllyHash tableRoot; u8 flags=0;
  ProllyHash schemaHash;
  Table *pTab;
  int rc, res;
  (void)idxStr;

  memset(&schemaHash, 0, sizeof(schemaHash));

  atCursorReset(c);
  c->idxNum = idxNum;
  if(!cs||(idxNum & AT_IDX_REF)==0||argc<1) return SQLITE_OK;

  pBt=doltliteGetBtShared(db);
  if(!pBt) return SQLITE_OK;
  pCache=doltliteGetCache(db);

  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_free(cur->pVtab->zErrMsg);
    cur->pVtab->zErrMsg = sqlite3_mprintf(
        "dolt_at_%s: invalid argument: NULL", v->zTableName);
    return cur->pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  zRef=(const char*)sqlite3_value_text(argv[0]);
  if(!zRef) return SQLITE_NOMEM;
  if( doltliteValueHasNul(argv[0]) ){
    sqlite3_free(cur->pVtab->zErrMsg);
    cur->pVtab->zErrMsg = sqlite3_mprintf(
        "dolt_at_%s: invalid argument: contains a NUL byte", v->zTableName);
    return cur->pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  c->zCommitRef = sqlite3_mprintf("%s", zRef);
  if( !c->zCommitRef ) return SQLITE_NOMEM;

  rc=doltliteResolveCatalogHashForRef(db,zRef,&catHash);
  if(rc==SQLITE_NOTFOUND){
    sqlite3_free(cur->pVtab->zErrMsg);
    cur->pVtab->zErrMsg = 0;
    if( atTakeChunkSourceError(cs, &cur->pVtab->zErrMsg, &rc) ) return rc;
    cur->pVtab->zErrMsg = sqlite3_mprintf("ref not found: %s", zRef);
    return SQLITE_ERROR;
  }
  if(rc!=SQLITE_OK) return rc;

  /* A branch name is that branch's tip. WORKING and STAGED are the refs
  ** that read a dirty catalog. */
  rc=doltliteLoadTableRootByName(db,&catHash,v->zTableName,&tableRoot,
                                 &flags,&schemaHash);
  if( rc==SQLITE_OK ){
    rc = doltliteSideColsLoad(db, &catHash, &schemaHash,
                              v->zTableName, &v->cols,
                              !prollyHashIsEmpty(&tableRoot), &c->side);
  }
  if(rc==SQLITE_NOTFOUND){
    sqlite3_free(cur->pVtab->zErrMsg);
    cur->pVtab->zErrMsg = 0;
    if( atTakeChunkSourceError(cs, &cur->pVtab->zErrMsg, &rc) ) return rc;
    cur->pVtab->zErrMsg = sqlite3_mprintf(
        "table not found: %s at %s", v->zTableName, zRef);
    return cur->pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if(rc!=SQLITE_OK) return rc;

  if( prollyHashIsEmpty(&tableRoot) ) return SQLITE_OK;

  if( (idxNum & AT_IDX_PK_EQ) && v->cols.iPkCol<0 && v->cols.nPk>0 ){
    int iPk;
    if( argc<1+v->cols.nPk ) return SQLITE_OK;
    for(iPk=0; iPk<v->cols.nPk; iPk++){
      if( sqlite3_value_type(argv[1+iPk])==SQLITE_NULL ) return SQLITE_OK;
    }
    rc = doltliteSortKeyFromPkValues(v->db, v->zTableName,
                                     v->cols.nPk, argv+1,
                                     &c->pPkBlob, &c->nPkBlob);
    if( rc!=SQLITE_OK ) return rc;
  }else{
    doltlitePkRangeFromArgs(idxNum,
        AT_IDX_PK_EQ, AT_IDX_PK_GE, AT_IDX_PK_LE,
        AT_IDX_PK_GT, AT_IDX_PK_LT,
        argc-1, argv+1, &c->pkRange);
    if( c->pkRange.isEmpty ) return SQLITE_OK;
  }

  prollyCursorInit(&c->common.tblCur, cs, pCache, &tableRoot, flags);
  c->common.rootIntKey = (flags & PROLLY_NODE_INTKEY) != 0;
  pTab = atFindLiveTable(db, v->zTableName);

  if( !c->common.rootIntKey && c->pPkBlob
   && (idxNum & AT_IDX_PK_EQ)
   && doltliteSideColsMatchClusteredPk(&c->side, &v->cols,
                        pTab ? sqlite3PrimaryKeyIndex(pTab) : 0) ){
    rc = prollyCursorSeekBlob(&c->common.tblCur, c->pPkBlob, c->nPkBlob, &res);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(&c->common.tblCur);
      return rc;
    }
    if( res!=0 || !prollyCursorIsValid(&c->common.tblCur) ){
      prollyCursorClose(&c->common.tblCur);
      return SQLITE_OK;
    }
    c->common.tblCurOpen = 1;
    c->pkBlobSeekable = 1;
    return doltliteVtabCommonCaptureRowSide(&c->common, v->db, v->zTableName,
                                            &c->side);
  }

  c->pkSeekable = c->common.rootIntKey
              && (idxNum & AT_IDX_PK_ANY) != 0
              && doltliteSideColsMatchIntPk(&c->side, &v->cols);

  if( c->pkSeekable && doltlitePkRangeIsEmptyIntKey(&c->pkRange) ){
    prollyCursorClose(&c->common.tblCur);
    return SQLITE_OK;
  }

  if( c->pkSeekable && (idxNum & AT_IDX_PK_EQ) && c->pkRange.hasPkLo ){
    rc = prollyCursorSeekInt(&c->common.tblCur, c->pkRange.pkLo, &res);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(&c->common.tblCur);
      return rc;
    }
    if( res!=0 || !prollyCursorIsValid(&c->common.tblCur) ){
      prollyCursorClose(&c->common.tblCur);
      return SQLITE_OK;
    }
    c->common.tblCurOpen = 1;
    return doltliteVtabCommonCaptureRowSide(&c->common, v->db, v->zTableName,
                                            &c->side);
  }

  if( c->pkSeekable && c->pkRange.hasPkLo ){
    i64 startKey = c->pkRange.pkLo;
    if( c->pkRange.pkLoStrict ) startKey++;
    rc = prollyCursorSeekInt(&c->common.tblCur, startKey, &res);
    if( rc!=SQLITE_OK ){
      prollyCursorClose(&c->common.tblCur);
      return rc;
    }
    if( res<0 ){
      rc = prollyCursorNext(&c->common.tblCur);
      if( rc!=SQLITE_OK ){
        prollyCursorClose(&c->common.tblCur);
        return rc;
      }
    }
    if( !prollyCursorIsValid(&c->common.tblCur) || !doltlitePkRangeMatchesCursorUpper(&c->pkRange, &c->common.tblCur) ){
      prollyCursorClose(&c->common.tblCur);
      return SQLITE_OK;
    }
    c->common.tblCurOpen = 1;
    return doltliteVtabCommonCaptureRowSide(&c->common, v->db, v->zTableName,
                                            &c->side);
  }

  rc = prollyCursorFirst(&c->common.tblCur, &res);
  if( rc!=SQLITE_OK ){
    prollyCursorClose(&c->common.tblCur);
    return rc;
  }
  if( res ){
    prollyCursorClose(&c->common.tblCur);
    return SQLITE_OK;
  }
  if( c->pkSeekable && c->pkRange.hasPkHi && !doltlitePkRangeMatchesCursorUpper(&c->pkRange, &c->common.tblCur) ){
    prollyCursorClose(&c->common.tblCur);
    return SQLITE_OK;
  }
  c->common.tblCurOpen = 1;
  return doltliteVtabCommonCaptureRowSide(&c->common, v->db, v->zTableName,
                                          &c->side);
}

static int atNext(sqlite3_vtab_cursor *cur){
  AtCursor *c=(AtCursor*)cur;
  DoltliteVtabCommon *v=(DoltliteVtabCommon*)cur->pVtab;
  int rc;
  c->common.iRowid++;
  if( !c->common.tblCurOpen ){
    c->common.hasRow = 0;
    return SQLITE_OK;
  }
  if( (c->idxNum & AT_IDX_PK_EQ)
   && ((c->pkSeekable && c->pkRange.hasPkLo) || c->pkBlobSeekable) ){
    prollyCursorClose(&c->common.tblCur);
    c->common.tblCurOpen = 0;
    c->common.hasRow = 0;
    return SQLITE_OK;
  }
  rc = prollyCursorNext(&c->common.tblCur);
  if( rc!=SQLITE_OK ){
    prollyCursorClose(&c->common.tblCur);
    c->common.tblCurOpen = 0;
    c->common.hasRow = 0;
    return rc;
  }
  if( !prollyCursorIsValid(&c->common.tblCur) ){
    prollyCursorClose(&c->common.tblCur);
    c->common.tblCurOpen = 0;
    c->common.hasRow = 0;
    return SQLITE_OK;
  }
  if( c->pkSeekable
   && !doltlitePkRangeMatchesCursorUpper(&c->pkRange, &c->common.tblCur) ){
    prollyCursorClose(&c->common.tblCur);
    c->common.tblCurOpen = 0;
    c->common.hasRow = 0;
    return SQLITE_OK;
  }
  return doltliteVtabCommonCaptureRowSide(&c->common, v->db, v->zTableName,
                                          &c->side);
}

static int atColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  AtCursor *c=(AtCursor*)cur;
  DoltliteVtabCommon *v=(DoltliteVtabCommon*)cur->pVtab;
  int nCols=v->cols.nCol;

  if( !c->common.hasRow ) return SQLITE_OK;

  if( col==nCols ){
    sqlite3_result_text(ctx, c->zCommitRef ? c->zCommitRef : "",
                        -1, SQLITE_TRANSIENT);
  }else if(nCols>0 && col<nCols){
    doltliteResultHistoricalCol(ctx, &c->side, &v->cols,
                          c->common.pVal, c->common.nVal,
                          c->common.intKey, c->common.rootIntKey, col,
                          doltliteHistoricalColAffinity(&c->side, &v->cols, col));
  }

  return SQLITE_OK;
}

/* A rowid table's rows are identified by their integer key, which is stable
** however the scan reached the row; see atAppendPrimaryKey. */
static int atRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *pRowid){
  AtCursor *c=(AtCursor*)cur;
  if( c->common.rootIntKey && c->common.tblCurOpen
   && prollyCursorIsValid(&c->common.tblCur) ){
    *pRowid = prollyCursorIntKey(&c->common.tblCur);
    return SQLITE_OK;
  }
  return doltliteVtabCommonRowid(cur, pRowid);
}

static sqlite3_module atModule = {
  0, atConnect, atConnect, atBestIndex,
  doltliteVtabCommonDisconnect, doltliteVtabCommonDisconnect,
  atOpen, atClose,
  atFilter, atNext,
  doltliteVtabCommonEof, atColumn, atRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

static int atRegisterModule(
  sqlite3 *db,
  const char *zPrefix,
  const char *zName,
  const sqlite3_module *pModule
){
  char *zMod;
  int rc;
  zMod = sqlite3_mprintf("%s%s", zPrefix, zName);
  if( !zMod ) return SQLITE_NOMEM;
  rc = doltliteCreateShieldedModule(db, zMod, pModule, 0);
  sqlite3_free(zMod);
  return rc;
}

Module *doltliteHistoricalModuleRegister(sqlite3 *db, const char *zName){
  const sqlite3_module *pModule;
  const char *zPrefix;
  int nPrefix;
  int rc;

  if( db->nDb<=0 || !sqlite3BtreeIsDoltliteFormat(db->aDb[0].pBt) ){
    return 0;
  }
  if( sqlite3_strnicmp(zName, "dolt_at_", 8)==0 ){
    zPrefix = "dolt_at_";
    nPrefix = 8;
    pModule = &atModule;
  }else if( sqlite3_strnicmp(zName, "dolt_diff_", 10)==0 && zName[10] ){
    zPrefix = "dolt_diff_";
    nPrefix = 10;
    pModule = doltliteDiffTableModule();
  }else if( sqlite3_strnicmp(zName, "dolt_history_", 13)==0 && zName[13] ){
    zPrefix = "dolt_history_";
    nPrefix = 13;
    pModule = doltliteHistoryTableModule();
  }else if( sqlite3_strnicmp(zName, "dolt_workspace_", 15)==0 && zName[15] ){
    zPrefix = "dolt_workspace_";
    nPrefix = 15;
    pModule = doltliteWorkspaceTableModule();
  }else if( sqlite3_strnicmp(zName, "dolt_blame_", 11)==0 && zName[11] ){
    zPrefix = "dolt_blame_";
    nPrefix = 11;
    pModule = doltliteBlameTableModule();
  }else if( sqlite3_strnicmp(zName, "dolt_constraint_violations_", 27)==0
         && zName[27] ){
    zPrefix = "dolt_constraint_violations_";
    nPrefix = 27;
    pModule = doltliteConstraintViolationTableModule();
  }else{
    return 0;
  }

  rc = atRegisterModule(db, zPrefix, zName+nPrefix, pModule);
  if( rc!=SQLITE_OK ) return 0;
  return (Module*)sqlite3HashFind(&db->aModule, zName);
}

/* The eponymous table keeps the columns from its first xConnect.
** Compare those with the columns a new connect would declare.
** Callers rebuild only when the declarations differ. */
int doltliteHistoricalModuleStale(sqlite3 *db, Module *pMod){
  Table *pTab;
  VTable *pVt;
  DoltliteVtabCommon *v;
  DoltliteColInfo want;
  char *zErr = 0;
  const char *zName;
  int i, differ, rc;
  int bLive = 0;

  if( !db || !pMod || !pMod->pEpoTab || db->bDoltliteHistoricalCheck ) return 0;
  zName = pMod->zName;
  if( !zName ) return 0;
  if( sqlite3_strnicmp(zName, "dolt_workspace_", 15)==0 ){
    if( zName[15]==0 ) return 0;
    bLive = 1;
  }else if( sqlite3_strnicmp(zName, "dolt_history_", 13)==0 ){
    if( zName[13]==0 || sqlite3_stricmp(&zName[13], "dolt_schemas")==0 ){
      return 0;
    }
  }else if( sqlite3_strnicmp(zName, "dolt_diff_", 10)==0 ){
    if( zName[10]==0 || sqlite3_stricmp(&zName[10], "dolt_schemas")==0 ){
      return 0;
    }
    /* The count functions keep a fixed schema. A user table of the same
    ** suffix uses the per-table diff module, whose columns follow the table. */
    if( (sqlite3_stricmp(zName, "dolt_diff_stat")==0
      || sqlite3_stricmp(zName, "dolt_diff_summary")==0)
     && doltliteShieldInner(pMod)!=doltliteDiffTableModule() ){
      return 0;
    }
  }else if( sqlite3_strnicmp(zName, "dolt_blame_", 11)==0 ){
    if( zName[11]==0
     || doltliteShieldInner(pMod)!=doltliteBlameTableModule() ){
      return 0;
    }
    return doltliteBlameModuleStale(db, pMod);
  }else if( sqlite3_strnicmp(zName, "dolt_at_", 8)!=0 ){
    return 0;
  }

  pTab = pMod->pEpoTab;
  pVt = pTab->u.vtab.p;
  if( !pVt || !pVt->pVtab ) return 1;
  v = (DoltliteVtabCommon *)pVt->pVtab;
  if( !v->zTableName ) return 1;

  memset(&want, 0, sizeof(want));
  want.iPkCol = -1;
  db->bDoltliteHistoricalCheck = 1;
  if( bLive ){
    rc = doltliteLoadUserTableColumns(db, v->zTableName, &want, &zErr);
  }else{
    rc = doltliteLoadHistoricalTableColumns(
        db, zName, v->zTableName, &want, &zErr);
  }
  db->bDoltliteHistoricalCheck = 0;
  sqlite3_free(zErr);
  /* A snapshot that never contained the table leaves the cached
  ** declaration in place. The cursor then reports the table absent
  ** at that ref. Dropping it here makes the module disappear. A table
  ** found nowhere, as after the rollback that created it, is gone. */
  if( rc!=SQLITE_OK ){
    int bGone = bLive
        || (rc==SQLITE_NOTFOUND
            && !(db->pDoltliteHistoricalArgs
                 && db->pDoltliteHistoricalArgs->nExpr>0));
    doltliteFreeColInfo(&want);
    return bGone;
  }
  differ = want.nCol!=v->cols.nCol
        || (want.bHasRowid!=0)!=(v->cols.bHasRowid!=0)
        || want.iPkCol!=v->cols.iPkCol
        || want.nPk!=v->cols.nPk;
  for(i=0; !differ && i<want.nCol; i++){
    const char *zHave = v->cols.azName ? v->cols.azName[i] : 0;
    const char *zNeed = want.azName ? want.azName[i] : 0;
    const char *zHaveDecl = v->cols.azDecl ? v->cols.azDecl[i] : 0;
    const char *zNeedDecl = want.azDecl ? want.azDecl[i] : 0;
    u8 haveAffinity = v->cols.aAffinity
        ? v->cols.aAffinity[i] : SQLITE_AFF_BLOB;
    u8 needAffinity = want.aAffinity ? want.aAffinity[i] : SQLITE_AFF_BLOB;
    int haveRec = v->cols.aColToRec ? v->cols.aColToRec[i] : -1;
    int needRec = want.aColToRec ? want.aColToRec[i] : -1;
    if( !zHave || !zNeed || sqlite3_stricmp(zHave, zNeed)!=0 ) differ = 1;
    if( haveAffinity!=needAffinity
     || haveRec!=needRec
     || sqlite3_stricmp(zHaveDecl ? zHaveDecl : "",
                        zNeedDecl ? zNeedDecl : "")!=0 ) differ = 1;
  }
  doltliteFreeColInfo(&want);
  return differ;
}

void doltliteHistoricalModulesReset(sqlite3 *db){
  HashElem *pElem;
  for(pElem=sqliteHashFirst(&db->aModule); pElem;
      pElem=sqliteHashNext(pElem)){
    Module *pModule = (Module*)sqliteHashData(pElem);
    const char *zName = pModule->zName;
    if( sqlite3_strnicmp(zName, "dolt_at_", 8)==0
     || sqlite3_strnicmp(zName, "dolt_diff_", 10)==0
     || sqlite3_strnicmp(zName, "dolt_history_", 13)==0
     || sqlite3_strnicmp(zName, "dolt_workspace_", 15)==0
     || sqlite3_strnicmp(zName, "dolt_blame_", 11)==0
     || sqlite3_strnicmp(zName, "dolt_constraint_violations_", 27)==0 ){
      sqlite3VtabEponymousTableClear(db, pModule);
    }
  }
}

#endif
