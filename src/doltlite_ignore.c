
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "doltlite_internal.h"
#include "doltlite_ignore.h"
#include "prolly_cursor.h"
#include "doltlite_record.h"
#include "sortkey.h"
#include <string.h>

typedef struct IgnoreMatch IgnoreMatch;
struct IgnoreMatch {
  char *zPattern;
  u8 ignored;
  u8 removed;
};

static const char *ignoreUtf8Next(const char *z){
  z++;
  while( ((unsigned char)*z & 0xc0)==0x80 ) z++;
  return z;
}

static int ignorePatternMatchMode(
  const char *zPat,
  const char *zStr,
  int patternMode
){
  const char *pStar = 0;
  const char *sStar = 0;

  while( *zStr ){
    unsigned char c = (unsigned char)*zPat;
    if( c=='*' || c=='%' ){
      while( *(zPat+1)=='*' || *(zPat+1)=='%' ) zPat++;
      pStar = zPat;
      sStar = zStr;
      zPat++;
    }else if( c=='?' && (!patternMode || (*zStr!='*' && *zStr!='%')) ){
      zPat++;
      zStr = ignoreUtf8Next(zStr);
    }else if( c==(unsigned char)*zStr ){
      zPat++;
      zStr++;
    }else if( pStar ){
      zPat = pStar + 1;
      sStar = ignoreUtf8Next(sStar);
      zStr = sStar;
    }else{
      return 0;
    }
  }
  while( *zPat=='*' || *zPat=='%' ) zPat++;
  return *zPat == 0;
}

static int ignorePatternMatch(const char *zPat, const char *zStr){
  return ignorePatternMatchMode(zPat, zStr, 0);
}

int doltliteTablePatternMatch(const char *zPat, const char *zStr){
  return ignorePatternMatch(zPat, zStr);
}

static int ignorePatternCovers(const char *zLess, const char *zMore){
  return ignorePatternMatchMode(zLess, zMore, 1);
}

static unsigned char ignorePatternNext(const char **pzPattern){
  unsigned char c = (unsigned char)**pzPattern;
  if( !c ) return 0;
  (*pzPattern)++;
  if( c=='*' || c=='%' ){
    while( **pzPattern=='*' || **pzPattern=='%' ) (*pzPattern)++;
    return '%';
  }
  return c;
}

static int ignorePatternsEquivalent(const char *zA, const char *zB){
  unsigned char a, b;
  do{
    a = ignorePatternNext(&zA);
    b = ignorePatternNext(&zB);
    if( a!=b ) return 0;
  }while( a );
  return 1;
}

static void ignoreMatchesClear(IgnoreMatch *aMatch, int nMatch){
  int i;
  for(i=0; i<nMatch; i++) sqlite3_free(aMatch[i].zPattern);
  sqlite3_free(aMatch);
}

static int ignoreMatchAppend(
  IgnoreMatch **paMatch,
  int *pnMatch,
  int *pnAlloc,
  const char *zPattern,
  int ignored
){
  IgnoreMatch *p;
  int rc;
  rc = DOLTLITE_GROW_ARRAY(paMatch, pnAlloc, *pnMatch+1, 8);
  if( rc!=SQLITE_OK ) return rc;
  p = &(*paMatch)[*pnMatch];
  memset(p, 0, sizeof(*p));
  p->zPattern = sqlite3_mprintf("%s", zPattern);
  if( !p->zPattern ) return SQLITE_NOMEM;
  p->ignored = ignored!=0;
  (*pnMatch)++;
  return SQLITE_OK;
}

static int ignoreConflict(
  const char *zTable,
  const char *zIgnored,
  const char *zKept,
  char **pzErr
){
  if( pzErr ){
    *pzErr = sqlite3_mprintf(
        "the table %s matches conflicting patterns in dolt_ignore:\n"
        "ignored:     %s\nnot ignored: %s",
        zTable, zIgnored, zKept);
    if( !*pzErr ) return SQLITE_NOMEM;
  }
  return SQLITE_CONSTRAINT;
}

static int ignoreResolveMatches(
  IgnoreMatch *aMatch,
  int nMatch,
  const char *zTable,
  int *pIgnored,
  char **pzErr
){
  int i, j;
  int nIgnored = 0;
  int nKept = 0;
  int nIgnoredRemoved = 0;
  int nKeptRemoved = 0;
  const char *zIgnored = 0;
  const char *zKept = 0;

  for(i=0; i<nMatch; i++){
    if( aMatch[i].ignored ) nIgnored++;
    else nKept++;
  }
  if( nIgnored==0 ) return SQLITE_OK;
  if( nKept==0 ){
    *pIgnored = 1;
    return SQLITE_OK;
  }

  for(i=0; i<nMatch; i++){
    if( !aMatch[i].ignored ) continue;
    for(j=0; j<nMatch; j++){
      if( aMatch[j].ignored ) continue;
      if( ignorePatternsEquivalent(aMatch[i].zPattern, aMatch[j].zPattern) ){
        return ignoreConflict(zTable, aMatch[i].zPattern,
                              aMatch[j].zPattern, pzErr);
      }
      if( ignorePatternCovers(aMatch[i].zPattern, aMatch[j].zPattern) ){
        aMatch[i].removed = 1;
      }
      if( ignorePatternCovers(aMatch[j].zPattern, aMatch[i].zPattern) ){
        aMatch[j].removed = 1;
      }
    }
  }

  for(i=0; i<nMatch; i++){
    if( aMatch[i].ignored ){
      if( aMatch[i].removed ) nIgnoredRemoved++;
      else if( !zIgnored ) zIgnored = aMatch[i].zPattern;
    }else{
      if( aMatch[i].removed ) nKeptRemoved++;
      else if( !zKept ) zKept = aMatch[i].zPattern;
    }
  }
  if( nIgnoredRemoved==nIgnored ) return SQLITE_OK;
  if( nKeptRemoved==nKept ){
    *pIgnored = 1;
    return SQLITE_OK;
  }
  return ignoreConflict(zTable, zIgnored, zKept, pzErr);
}

enum DoltliteIgnoreSchemaState {
  DOLTLITE_IGNORE_SCHEMA_ABSENT = 0,
  DOLTLITE_IGNORE_SCHEMA_OK = 1,
  DOLTLITE_IGNORE_SCHEMA_BAD = 2
};

static int doltliteIgnoreSchemaState(sqlite3 *db, int *pState){
  sqlite3_stmt *pStmt = 0;
  int rc;
  int nCol;
  *pState = DOLTLITE_IGNORE_SCHEMA_ABSENT;
  rc = sqlite3_prepare_v2(db, "PRAGMA main.table_info(\"dolt_ignore\")",
                          -1, &pStmt, 0);
  if( rc!=SQLITE_OK ){
    return rc;
  }
  nCol = 0;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
    const char *zType = (const char*)sqlite3_column_text(pStmt, 2);
    char aff;
    int notNull = sqlite3_column_int(pStmt, 3);
    int pkPos = sqlite3_column_int(pStmt, 5);
    if( !zName ) goto bad;
    aff = sqlite3AffinityType(zType ? zType : "", 0);
    if( nCol==0 ){
      if( sqlite3_stricmp(zName, "pattern")!=0 ) goto bad;
      if( aff!=SQLITE_AFF_TEXT && aff!=SQLITE_AFF_BLOB ) goto bad;
      if( !notNull ) goto bad;
      if( pkPos!=1 ) goto bad;
    }else if( nCol==1 ){
      if( sqlite3_stricmp(zName, "ignored")!=0 ) goto bad;
      if( aff!=SQLITE_AFF_INTEGER && aff!=SQLITE_AFF_NUMERIC ) goto bad;
      if( !notNull ) goto bad;
      if( pkPos!=0 ) goto bad;
    }else{
      goto bad;
    }
    nCol++;
  }
  if( rc!=SQLITE_DONE ){
    sqlite3_finalize(pStmt);
    return rc;
  }
  if( nCol==0 ){
    *pState = DOLTLITE_IGNORE_SCHEMA_ABSENT;
  }else if( nCol==2 ){
    *pState = DOLTLITE_IGNORE_SCHEMA_OK;
  }else{
    *pState = DOLTLITE_IGNORE_SCHEMA_BAD;
  }
  sqlite3_finalize(pStmt);
  return SQLITE_OK;

bad:
  *pState = DOLTLITE_IGNORE_SCHEMA_BAD;
  sqlite3_finalize(pStmt);
  return SQLITE_OK;
}

struct DoltliteIgnoreSet {
  IgnoreMatch *a;
  int n;
  int nAlloc;
};

void doltliteIgnoreSetFree(DoltliteIgnoreSet *p){
  if( !p ) return;
  ignoreMatchesClear(p->a, p->n);
  sqlite3_free(p);
}

static int ignoreBadSchema(char **pzErr){
  if( pzErr ){
    *pzErr = sqlite3_mprintf(
        "dolt_ignore has an unexpected schema; expected: "
        "CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, "
        "ignored TINYINT NOT NULL, PRIMARY KEY(pattern))");
    if( !*pzErr ) return SQLITE_NOMEM;
  }
  return SQLITE_CONSTRAINT;
}

static int ignoreRecordIsOne(
  const u8 *pRec,
  int nRec,
  const DoltliteRecordInfo *pInfo,
  int iField
){
  int st, off;
  if( iField>=pInfo->nField ) return 0;
  st = pInfo->aType[iField];
  if( st==7 ){
    u64 bits = 0;
    double d;
    int i;
    off = pInfo->aOffset[iField];
    if( off<0 || off+8>nRec ) return 0;
    for(i=0; i<8; i++) bits = (bits<<8) | pRec[off+i];
    memcpy(&d, &bits, 8);
    return d==1.0;
  }
  return dlRecordIntField(pRec, nRec, pInfo, iField)==1;
}

static int ignoreSetLoadLive(sqlite3 *db, DoltliteIgnoreSet *p, char **pzErr){
  sqlite3_stmt *pStmt = 0;
  int rc;
  int rc2;
  int schemaState;

  rc = doltliteIgnoreSchemaState(db, &schemaState);
  if( rc!=SQLITE_OK ){
    return rc;
  }
  if( schemaState==DOLTLITE_IGNORE_SCHEMA_ABSENT ){
    return SQLITE_OK;
  }
  if( schemaState!=DOLTLITE_IGNORE_SCHEMA_OK ){
    return ignoreBadSchema(pzErr);
  }
  rc = sqlite3_prepare_v2(db,
      "SELECT pattern, ignored=1 FROM main.dolt_ignore", -1, &pStmt, 0);
  if( rc!=SQLITE_OK ){
    return rc;
  }

  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zPat = (const char*)sqlite3_column_text(pStmt, 0);
    int ign = sqlite3_column_int(pStmt, 1);
    if( !zPat ) continue;
    rc = ignoreMatchAppend(&p->a, &p->n, &p->nAlloc, zPat, ign);
    if( rc!=SQLITE_OK ) break;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  rc2 = sqlite3_finalize(pStmt);
  if( rc==SQLITE_OK && rc2!=SQLITE_OK ) rc = rc2;
  return rc;
}

static int ignoreCatalogValidateSchema(
  sqlite3 *db,
  const ProllyHash *pCatalog,
  DoltliteColInfo *pCi,
  char **pzErr
){
  SchemaEntry entry;
  sqlite3 *tmp = 0;
  int found = 0;
  int schemaState = DOLTLITE_IGNORE_SCHEMA_ABSENT;
  int rc;

  memset(&entry, 0, sizeof(entry));
  rc = loadSchemaEntryFromCatalog(db, doltliteGetChunkStore(db),
      doltliteGetCache(db), pCatalog, "dolt_ignore", &entry, &found);
  if( rc!=SQLITE_OK ) return rc;
  if( !found || !entry.zSql ){
    clearSchemaEntry(&entry);
    return SQLITE_CORRUPT;
  }
  rc = doltliteOpenSchemaScratchDb(db, &tmp);
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(tmp, entry.zSql, 0, 0, 0);
    if( rc!=SQLITE_OK ){
      rc = (rc==SQLITE_NOMEM) ? SQLITE_NOMEM : ignoreBadSchema(pzErr);
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteIgnoreSchemaState(tmp, &schemaState);
    if( rc==SQLITE_OK && schemaState!=DOLTLITE_IGNORE_SCHEMA_OK ){
      rc = ignoreBadSchema(pzErr);
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteGetReaderColumnNames(tmp, "dolt_ignore", pCi);
  }
  if( tmp ) sqlite3_close(tmp);
  clearSchemaEntry(&entry);
  return rc;
}

static int ignoreSetLoadCatalog(
  sqlite3 *db,
  const ProllyHash *pCatalog,
  DoltliteIgnoreSet *p,
  char **pzErr
){
  struct TableEntry *aTables = 0, *pTable;
  DoltliteColInfo ci;
  ProllyCursor cur;
  int nTables = 0;
  int res = 0, rc;
  memset(&ci, 0, sizeof(ci));
  rc = doltliteLoadCatalog(db, pCatalog, &aTables, &nTables, 0);
  if( rc!=SQLITE_OK ) return rc;
  pTable = doltliteFindTableByNameNoCase(aTables, nTables, "dolt_ignore");
  if( !pTable ){
    doltliteFreeCatalog(aTables, nTables);
    return SQLITE_OK;
  }
  rc = ignoreCatalogValidateSchema(db, pCatalog, &ci, pzErr);
  if( rc!=SQLITE_OK ){
    doltliteFreeColInfo(&ci);
    doltliteFreeCatalog(aTables, nTables);
    return rc;
  }
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
      &pTable->root, pTable->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    const u8 *pRec = 0;
    u8 *pKeyRec = 0;
    int nVal = 0;
    int nRec = 0;
    DoltliteRecordInfo info = {0};
    char *zPattern = 0;
    rc = prollyCursorValueFull(&cur, &pVal, &nVal);
    if( rc!=SQLITE_OK ) break;
    if( (!pVal || nVal==0) && !(pTable->flags & PROLLY_NODE_INTKEY) ){
      const u8 *pKey = 0;
      int nKey = 0;
      prollyCursorKey(&cur, &pKey, &nKey);
      if( !pKey || nKey<=0 ){
        rc = ignoreBadSchema(pzErr);
      }else if( !ci.bHasRowid && ci.nPk>0 && ci.aPkSortFlags ){
        rc = doltliteRecordFromClusteredKeyCols(db, &ci, pKey, nKey,
            &pKeyRec, &nRec);
      }else{
        rc = recordFromSortKey(pKey, nKey, &pKeyRec, &nRec);
      }
      pRec = pKeyRec;
    }else{
      pRec = pVal;
      nRec = nVal;
    }
    if( rc==SQLITE_OK ) rc = doltliteParseRecordStrict(pRec, nRec, &info);
    if( rc==SQLITE_OK && info.nField!=2 ) rc = ignoreBadSchema(pzErr);
    if( rc==SQLITE_OK ){
      int st = info.aType[0];
      if( st<13 || (st&1)==0 ){
        rc = ignoreBadSchema(pzErr);
      }else{
        rc = dlRecordTextField(pRec, nRec, &info, 0, &zPattern);
        if( rc==SQLITE_OK && !zPattern ) rc = ignoreBadSchema(pzErr);
      }
    }
    if( rc==SQLITE_OK ){
      rc = ignoreMatchAppend(&p->a, &p->n, &p->nAlloc, zPattern,
          ignoreRecordIsOne(pRec, nRec, &info, 1));
    }
    sqlite3_free(zPattern);
    sqlite3_free(pKeyRec);
    doltliteRecordInfoClear(&info);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  doltliteFreeColInfo(&ci);
  doltliteFreeCatalog(aTables, nTables);
  return rc;
}

static int doltliteIgnoreSetLoad(
  sqlite3 *db,
  const ProllyHash *pCatalog,
  DoltliteIgnoreSet **ppSet,
  char **pzErr
){
  DoltliteIgnoreSet *p;
  int rc;
  *ppSet = 0;
  if( pzErr ) *pzErr = 0;
  p = sqlite3_malloc64(sizeof(*p));
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  rc = pCatalog ? ignoreSetLoadCatalog(db, pCatalog, p, pzErr)
                : ignoreSetLoadLive(db, p, pzErr);
  if( rc!=SQLITE_OK ){
    doltliteIgnoreSetFree(p);
    return rc;
  }
  *ppSet = p;
  return SQLITE_OK;
}

static int doltliteIgnoreSetCheck(
  const DoltliteIgnoreSet *p,
  const char *zTable,
  int *pIgnored,
  char **pzErr
){
  IgnoreMatch *aMatch = 0;
  int nMatch = 0;
  int nAlloc = 0;
  int rc = SQLITE_OK;
  int i;
  *pIgnored = 0;
  if( pzErr ) *pzErr = 0;
  for(i=0; rc==SQLITE_OK && i<p->n; i++){
    if( !ignorePatternMatch(p->a[i].zPattern, zTable) ) continue;
    rc = ignoreMatchAppend(&aMatch, &nMatch, &nAlloc,
        p->a[i].zPattern, p->a[i].ignored);
  }
  if( rc==SQLITE_OK ){
    rc = ignoreResolveMatches(aMatch, nMatch, zTable, pIgnored, pzErr);
  }
  ignoreMatchesClear(aMatch, nMatch);
  return rc;
}

int doltliteCheckIgnoreAt(
  sqlite3 *db,
  const char *zName,
  int *pIgnored,
  const ProllyHash *pCatalog,
  DoltliteIgnoreSet **ppSet,
  char **pzErr
){
  DoltliteIgnoreSet *pOwn = 0;
  int rc = SQLITE_OK;
  *pIgnored = 0;
  if( !ppSet ) ppSet = &pOwn;
  if( !*ppSet ) rc = doltliteIgnoreSetLoad(db, pCatalog, ppSet, pzErr);
  if( rc==SQLITE_OK ){
    rc = doltliteIgnoreSetCheck(*ppSet, zName, pIgnored, pzErr);
  }
  doltliteIgnoreSetFree(pOwn);
  return rc;
}

int doltliteCheckIgnore(
  sqlite3 *db,
  const char *zTable,
  int *pIgnored,
  char **pzErr
){
  return doltliteCheckIgnoreAt(db, zTable, pIgnored, 0, 0, pzErr);
}

typedef struct DoltliteLazyVtab DoltliteLazyVtab;
struct DoltliteLazyVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  const DoltliteLazyTableSpec *pSpec;
};

static const char *lazyOnConflictClause(sqlite3 *db){
  switch( sqlite3_vtab_on_conflict(db) ){
    case SQLITE_REPLACE: return " OR REPLACE";
    case SQLITE_IGNORE: return " OR IGNORE";
    case SQLITE_FAIL: return " OR FAIL";
    case SQLITE_ROLLBACK: return " OR ROLLBACK";
    default: return "";
  }
}

static int lazyCreateTable(
  sqlite3_vtab *pBase,
  sqlite3 *db,
  const char *zName,
  const char *zCreate
){
  char *zErr = 0;
  int rc = doltliteVtabRejectStockSqlite(pBase, db);
  if( rc!=SQLITE_OK ) return rc;
  if( sqlite3FindTable(db, zName, "main") ) return SQLITE_OK;
  rc = sqlite3_exec(db, zCreate, 0, 0, &zErr);
  if( rc!=SQLITE_OK ){
    doltliteVtabSetErr(pBase, rc, "%s", zErr ? zErr : sqlite3_errstr(rc));
    sqlite3_free(zErr);
  }
  return rc;
}

static int lazyBestIndexEmpty(
  sqlite3_vtab *pVtab,
  sqlite3_index_info *pInfo
){
  (void)pVtab;
  pInfo->estimatedCost = 10.0;
  pInfo->estimatedRows = 0;
  return SQLITE_OK;
}

static int lazyEmptyFilter(
  sqlite3_vtab_cursor *pCursor,
  int idxNum,
  const char *idxStr,
  int argc,
  sqlite3_value **argv
){
  (void)pCursor; (void)idxNum; (void)idxStr; (void)argc; (void)argv;
  return SQLITE_OK;
}

static int lazyEmptyNext(sqlite3_vtab_cursor *pCursor){
  (void)pCursor;
  return SQLITE_OK;
}

static int lazyEofAlways(sqlite3_vtab_cursor *pCursor){
  (void)pCursor;
  return 1;
}

static int lazyEmptyColumn(
  sqlite3_vtab_cursor *pCursor,
  sqlite3_context *ctx,
  int iCol
){
  (void)pCursor; (void)ctx; (void)iCol;
  return SQLITE_OK;
}

static int lazyExecBoundN(
  sqlite3_vtab *pBase,
  sqlite3 *db,
  const char *zSql,
  int nBind,
  sqlite3_value **apVal,
  sqlite3_value *pExtra
){
  sqlite3_stmt *pStmt = 0;
  int i, rc = sqlite3_prepare_v3(db, zSql, -1, SQLITE_PREPARE_NO_VTAB,
                                 &pStmt, 0);
  if( rc!=SQLITE_OK ) return doltliteVtabSetErrmsgFromDb(pBase, db, rc);
  for(i=0; i<nBind; i++){
    sqlite3_bind_value(pStmt, i+1, apVal[i]);
  }
  if( pExtra ){
    sqlite3_bind_value(pStmt, nBind+1, pExtra);
  }
  sqlite3_step(pStmt);
  rc = sqlite3_finalize(pStmt);
  if( rc!=SQLITE_OK ) return doltliteVtabSetErrmsgFromDb(pBase, db, rc);
  return SQLITE_OK;
}

int doltliteLazyTableUpdate(
  sqlite3_vtab *pBase,
  sqlite3 *db,
  const DoltliteLazyTableSpec *pSpec,
  int argc,
  sqlite3_value **argv,
  sqlite3_int64 *pRowid
){
  int existed = sqlite3FindTable(db, pSpec->zTable, "main")!=0;
  int rc = lazyCreateTable(pBase, db, pSpec->zTable, pSpec->zCreateSql);
  char *zSql;
  if( rc!=SQLITE_OK ) return rc;
  if( !existed && pSpec->xAfterCreate ){
    rc = pSpec->xAfterCreate(pBase, db);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( argc==1 ){
    if( !pSpec->zDeleteSql ) return SQLITE_OK;
    return lazyExecBoundN(pBase, db, pSpec->zDeleteSql, 1, argv, 0);
  }
  if( sqlite3_value_type(argv[0])!=SQLITE_NULL ){
    if( !pSpec->zUpdateFmt ) return SQLITE_OK;
    zSql = sqlite3_mprintf(pSpec->zUpdateFmt, lazyOnConflictClause(db));
    if( !zSql ) return SQLITE_NOMEM;
    rc = lazyExecBoundN(pBase, db, zSql, pSpec->nCol, argv+2, argv[0]);
    sqlite3_free(zSql);
    return rc;
  }
  zSql = sqlite3_mprintf(pSpec->zInsertFmt, lazyOnConflictClause(db));
  if( !zSql ) return SQLITE_NOMEM;
  rc = lazyExecBoundN(pBase, db, zSql, pSpec->nCol, argv+2, 0);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return rc;
  if( pRowid ) *pRowid = sqlite3_last_insert_rowid(db);
  return SQLITE_OK;
}

static int doltliteLazyConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  const DoltliteLazyTableSpec *pSpec = (const DoltliteLazyTableSpec*)pAux;
  DoltliteLazyVtab *pVtab;
  int rc;
  (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db, pSpec->zVtabSchema, sizeof(*pVtab), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  if( pSpec->bConstraintSupport ){
    sqlite3_vtab_config(db, SQLITE_VTAB_CONSTRAINT_SUPPORT, 1);
  }
  pVtab = (DoltliteLazyVtab*)*ppVtab;
  pVtab->db = db;
  pVtab->pSpec = pSpec;
  return SQLITE_OK;
}

static int doltliteLazyOpen(sqlite3_vtab *pVtab,
                            sqlite3_vtab_cursor **ppCursor){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCursor, sizeof(sqlite3_vtab_cursor));
}

static int doltliteLazyUpdate(sqlite3_vtab *pBase, int argc,
                              sqlite3_value **argv, sqlite3_int64 *pRowid){
  DoltliteLazyVtab *p = (DoltliteLazyVtab*)pBase;
  return doltliteLazyTableUpdate(pBase, p->db, p->pSpec, argc, argv, pRowid);
}

static sqlite3_module lazyTableModule = {
  0, 0, doltliteLazyConnect, lazyBestIndexEmpty,
  doltliteVtabDisconnect, 0,
  doltliteLazyOpen, doltliteVtabClose, lazyEmptyFilter,
  lazyEmptyNext, lazyEofAlways, lazyEmptyColumn,
  doltliteVtabZeroRowid, doltliteLazyUpdate,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

const sqlite3_module *doltliteLazyTableModule(void){
  return &lazyTableModule;
}

static const DoltliteLazyTableSpec ignoreLazySpec = {
  "dolt_ignore",
  "CREATE TABLE x(pattern TEXT NOT NULL PRIMARY KEY, "
    "ignored TINYINT NOT NULL) WITHOUT ROWID",
  "CREATE TABLE main.dolt_ignore("
    "pattern TEXT NOT NULL, ignored TINYINT NOT NULL, PRIMARY KEY(pattern))",
  2,
  0,
  0,
  "DELETE FROM main.dolt_ignore WHERE pattern=?1",
  "UPDATE%s main.dolt_ignore SET pattern=?1, ignored=?2 WHERE pattern=?3",
  "INSERT%s INTO main.dolt_ignore(pattern, ignored) VALUES(?1, ?2)"
};

int doltliteVtabSkipIgnored(
  sqlite3 *db, sqlite3_vtab *pVtab, const char *zName, int *pSkip
){
  const char *zTail;
  char *zOwner = 0;
  char *zErr = 0;
  int ignored = 0;
  int rc;
  *pSkip = 0;
  if( !zName ) return SQLITE_OK;
  zTail = strrchr(zName, '_');
  if( zTail && sqlite3ShadowTableName(db, zName, "main") ){
    zOwner = sqlite3_mprintf("%.*s", (int)(zTail - zName), zName);
    if( !zOwner ) return SQLITE_NOMEM;
  }
  rc = doltliteCheckIgnore(db, zOwner ? zOwner : zName, &ignored, &zErr);
  sqlite3_free(zOwner);
  if( rc==SQLITE_CONSTRAINT ){
    sqlite3_free(pVtab->zErrMsg);
    pVtab->zErrMsg = zErr;
    return SQLITE_ERROR;
  }
  sqlite3_free(zErr);
  if( rc!=SQLITE_OK ) return rc;
  *pSkip = ignored;
  return SQLITE_OK;
}

int doltliteCheckIgnoreContextAt(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zName,
  int *pIgnored,
  const ProllyHash *pCatalog,
  DoltliteIgnoreSet **ppSet
){
  char *zIgnErr = 0;
  int rc = doltliteCheckIgnoreAt(db, zName, pIgnored, pCatalog, ppSet, &zIgnErr);
  if( rc==SQLITE_CONSTRAINT ){
    if( zIgnErr ){
      sqlite3_result_error(context, zIgnErr, -1);
      sqlite3_free(zIgnErr);
    }else{
      sqlite3_result_error(context, "dolt_ignore conflict", -1);
    }
  }else if( rc!=SQLITE_OK ){
    sqlite3_free(zIgnErr);
    sqlite3_result_error_code(context, rc);
  }
  return rc;
}

int doltliteIgnoreRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_ignore",
                                      doltliteLazyTableModule(),
                                      (void*)&ignoreLazySpec);
}

#endif
