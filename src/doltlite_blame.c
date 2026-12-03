
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "prolly_diff.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_ancestor.h"
#include "doltlite_internal.h"
#include "doltlite_vtab_util.h"
#include <string.h>
#include <time.h>

#define BLAME_IDX_PK_EQ 0x01
#define BLAME_IDX_PK_GE 0x02
#define BLAME_IDX_PK_LE 0x04
#define BLAME_IDX_PK_GT 0x08
#define BLAME_IDX_PK_LT 0x10
#define BLAME_IDX_PK_ANY (BLAME_IDX_PK_EQ|BLAME_IDX_PK_GE|BLAME_IDX_PK_LE|BLAME_IDX_PK_GT|BLAME_IDX_PK_LT)
#define BLAME_METADATA_COLUMNS 5

typedef struct BlameRow BlameRow;
struct BlameRow {
  i64 intKey;
  u8 *pKey;    int nKey;
  u8 *pCurVal; int nCurVal;
  u8  blamed;

  char zCommit[PROLLY_HASH_SIZE*2+1];
  char *zCommitter;
  char *zEmail;
  char *zMessage;
  i64  commitDate;
};

typedef struct BlameVtab BlameVtab;
struct BlameVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  char **azPkNames;
  char **azPkColl;
  int   *aPkColIdx;
  char  *aPkAff;
  int    nPkCols;
  int    intPkCid;
  int    bHasRowid;
};

typedef struct BlameCursor BlameCursor;
struct BlameCursor {
  sqlite3_vtab_cursor base;
  BlameRow *aRows;
  int nRows;
  int nAlloc;
  int nUnresolved;
  int iRow;
  /* A live row whose stored value was empty had its record rebuilt from the
  ** key, so stored bytes no longer decide equality and the diff walk cannot
  ** stand in for the per-row comparison. */
  u8 rebuiltKeyVals;
  u8 changedLayout;
};



static int blameIntPkEnabled(const BlameVtab *v){
  if( v->nPkCols != 1 ) return 0;
  if( v->intPkCid < 0 ) return 0;
  return 1;
}

typedef struct BlamePkTmp BlamePkTmp;
struct BlamePkTmp {
  int cid;
  char *zName;
  char *zColl;
  int pkPos;
};

static int blameGrowPkTmp(
  BlamePkTmp **paTmp,
  int *pnAlloc,
  int nLimit
){
  BlamePkTmp *aNew;
  int nNew;
  if( *pnAlloc>=nLimit ) return SQLITE_TOOBIG;
  nNew = *pnAlloc ? *pnAlloc * 2 : 8;
  if( nNew>nLimit ) nNew = nLimit;
  aNew = sqlite3_realloc64(*paTmp, (sqlite3_uint64)nNew * sizeof(*aNew));
  if( !aNew ) return SQLITE_NOMEM;
  *paTmp = aNew;
  *pnAlloc = nNew;
  return SQLITE_OK;
}

static int blameLoadPkColumns(
  sqlite3 *db,
  const char *zTable,
  char ***pazNames,
  char ***pazColl,
  int **paColIdx,
  int *pnCols,
  int *pIntPkCid
){
  char *zSql;
  sqlite3_stmt *pStmt = 0;
  int rc;
  int n = 0;
  char **azNames = 0;
  char **azColl = 0;
  int *aCid = 0;
  int intPkCid = -1;
  BlamePkTmp *aTmp = 0;
  int nTmp = 0;
  int nTmpAlloc = 0;
  int nColumnLimit;
  int finalizeRc;
  int i, j;

  *pazNames = 0;
  *pazColl = 0;
  *paColIdx = 0;
  *pnCols = 0;
  *pIntPkCid = -1;

  zSql = sqlite3_mprintf("PRAGMA main.table_xinfo(\"%w\")", zTable);
  if( !zSql ) return SQLITE_NOMEM;
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return rc;

  nColumnLimit = sqlite3_limit(db, SQLITE_LIMIT_COLUMN, -1);
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    int cid = sqlite3_column_int(pStmt, 0);
    const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
    int pkPos = sqlite3_column_int(pStmt, 5);
    if( pkPos <= 0 ) continue;
    if( nTmp>=nTmpAlloc ){
      rc = blameGrowPkTmp(&aTmp, &nTmpAlloc, nColumnLimit);
      if( rc!=SQLITE_OK ) break;
    }
    aTmp[nTmp].cid = cid;
    aTmp[nTmp].zName = sqlite3_mprintf("%s", zName ? zName : "");
    aTmp[nTmp].zColl = 0;
    aTmp[nTmp].pkPos = pkPos;
    if( !aTmp[nTmp].zName ){ rc = SQLITE_NOMEM; break; }
    {
      const char *zColl = 0;
      if( sqlite3_table_column_metadata(db, "main", zTable,
            aTmp[nTmp].zName, 0, &zColl, 0, 0, 0)==SQLITE_OK
       && zColl && zColl[0]
       && sqlite3_stricmp(zColl, "BINARY")!=0 ){
        aTmp[nTmp].zColl = sqlite3_mprintf("%s", zColl);
        if( !aTmp[nTmp].zColl ){ rc = SQLITE_NOMEM; break; }
      }
    }
    nTmp++;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  finalizeRc = sqlite3_finalize(pStmt);
  if( rc==SQLITE_OK ) rc = finalizeRc;
  if( rc==SQLITE_OK
   && (nColumnLimit<BLAME_METADATA_COLUMNS
       || nTmp>nColumnLimit-BLAME_METADATA_COLUMNS) ){
    rc = SQLITE_TOOBIG;
  }
  if( rc!=SQLITE_OK ){
    for(i=0; i<nTmp; i++){
      sqlite3_free(aTmp[i].zName);
      sqlite3_free(aTmp[i].zColl);
    }
    sqlite3_free(aTmp);
    return rc;
  }

  for(i=1; i<nTmp; i++){
    BlamePkTmp t = aTmp[i];
    j = i - 1;
    while( j>=0 && aTmp[j].pkPos > t.pkPos ){
      aTmp[j+1] = aTmp[j];
      j--;
    }
    aTmp[j+1] = t;
  }

  if( nTmp > 0 ){
    azNames = sqlite3_malloc(nTmp * (int)sizeof(char*));
    azColl = sqlite3_malloc(nTmp * (int)sizeof(char*));
    aCid = sqlite3_malloc(nTmp * (int)sizeof(int));
    if( !azNames || !azColl || !aCid ){
      sqlite3_free(azNames);
      sqlite3_free(azColl);
      sqlite3_free(aCid);
      for(i=0; i<nTmp; i++){
        sqlite3_free(aTmp[i].zName);
        sqlite3_free(aTmp[i].zColl);
      }
      sqlite3_free(aTmp);
      return SQLITE_NOMEM;
    }
  }
  for(i=0; i<nTmp; i++){
    azNames[i] = aTmp[i].zName;
    azColl[i] = aTmp[i].zColl;
    aCid[i] = aTmp[i].cid;
    n++;
  }

  /* Only a rowid alias comes from the integer key. WITHOUT ROWID never sets intKey. */
  {
    Table *pTab = sqlite3FindTable(db, zTable, "main");
    if( pTab && HasRowid(pTab) ) intPkCid = pTab->iPKey;
  }
  sqlite3_free(aTmp);

  *pazNames = azNames;
  *pazColl = azColl;
  *paColIdx = aCid;
  *pnCols = n;
  *pIntPkCid = intPkCid;
  return SQLITE_OK;
}

static void blameFreePkColumns(
  char **azNames,
  char **azColl,
  int *aColIdx,
  int nCols
){
  doltliteFreeStringArray(azNames, nCols);
  doltliteFreeStringArray(azColl, nCols);
  sqlite3_free(aColIdx);
}

static char *blameBuildSchema(BlameVtab *v, Table *pTab){
  static const char *const azReserved[] = {
    "commit", "commit_date", "committer", "email", "message"
  };
  sqlite3_str *pStr = sqlite3_str_new(0);
  char **azDecl;
  int i, rc;
  if( !pStr ) return 0;
  azDecl = sqlite3_malloc64(v->nPkCols * sizeof(char*));
  if( !azDecl ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return 0;
  }
  memset(azDecl, 0, v->nPkCols * sizeof(char*));
  sqlite3_str_appendall(pStr, "CREATE TABLE x(");
  for(i=0; i<v->nPkCols; i++){
    const char *zType = "BLOB";
    switch( v->aPkAff[i] ){
      case SQLITE_AFF_TEXT: zType = "TEXT"; break;
      case SQLITE_AFF_NUMERIC: zType = "NUMERIC"; break;
      case SQLITE_AFF_INTEGER: zType = "INTEGER"; break;
      case SQLITE_AFF_REAL: zType = "REAL"; break;
    }
    if( v->azPkColl && v->azPkColl[i] ){
      azDecl[i] = sqlite3_mprintf(" %s COLLATE \"%w\"", zType, v->azPkColl[i]);
    }else{
      azDecl[i] = sqlite3_mprintf(" %s", zType);
    }
    if( !azDecl[i] ){
      doltliteFreeStringArray(azDecl, v->nPkCols);
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  rc = doltliteAppendDisambiguatedColumnList(pStr, v->azPkNames,
         v->nPkCols, "", ", ", azReserved, ArraySize(azReserved), -1, azDecl);
  doltliteFreeStringArray(azDecl, v->nPkCols);
  if( rc!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return 0;
  }
  if( v->nPkCols>0 ) sqlite3_str_appendall(pStr, ", ");
  sqlite3_str_appendall(pStr,
    "\"commit\" TEXT, commit_date TEXT, committer TEXT, email TEXT, message TEXT)");
  return sqlite3_str_finish(pStr);
}

static void blameFreeRow(BlameRow *r){
  sqlite3_free(r->pKey);
  sqlite3_free(r->pCurVal);
  sqlite3_free(r->zCommitter);
  sqlite3_free(r->zEmail);
  sqlite3_free(r->zMessage);
  memset(r, 0, sizeof(*r));
}

static void blameFreeRows(BlameCursor *c){
  int i;
  for(i=0; i<c->nRows; i++) blameFreeRow(&c->aRows[i]);
  sqlite3_free(c->aRows);
  c->aRows = 0;
  c->nRows = 0;
  c->nAlloc = 0;
  c->rebuiltKeyVals = 0;
  c->changedLayout = 0;
}

static int blameCollectLiveRows(
  BlameCursor *pCur,
  ChunkStore *cs,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  u8 flags,
  int idxNum,
  i64 pkLo, int hasPkLo, int pkLoStrict,
  i64 pkHi, int hasPkHi, int pkHiStrict,
  const u8 *pPkBlob, int nPkBlob
){
  ProllyCursor cur;
  int res, rc;
  int pushIntKey = (flags & PROLLY_NODE_INTKEY) != 0
                  && (idxNum & BLAME_IDX_PK_ANY) != 0;
  int pushBlob = (flags & PROLLY_NODE_INTKEY)==0
                  && (idxNum & BLAME_IDX_PK_EQ)!=0
                  && pPkBlob && nPkBlob>0;

  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  if( pushIntKey
   && ((hasPkLo && pkLoStrict && pkLo==LARGEST_INT64)
    || (hasPkHi && pkHiStrict && pkHi==SMALLEST_INT64)) ){
    return SQLITE_OK;
  }
  prollyCursorInit(&cur, cs, pCache, pRoot, flags);

  if( pushBlob ){
    rc = prollyCursorSeekBlob(&cur, pPkBlob, nPkBlob, &res);
    if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
    if( res!=0 || !prollyCursorIsValid(&cur) ){
      prollyCursorClose(&cur);
      return SQLITE_OK;
    }
  }else if( pushIntKey && (idxNum & BLAME_IDX_PK_EQ) && hasPkLo ){
    rc = prollyCursorSeekInt(&cur, pkLo, &res);
    if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
    if( res!=0 || !prollyCursorIsValid(&cur) ){
      prollyCursorClose(&cur);
      return SQLITE_OK;
    }
  }else if( pushIntKey && hasPkLo ){
    i64 startKey = pkLo;
    if( pkLoStrict ) startKey++;
    rc = prollyCursorSeekInt(&cur, startKey, &res);
    if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
    if( res<0 ){
      rc = prollyCursorNext(&cur);
      if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
    }
  }else{
    rc = prollyCursorFirst(&cur, &res);
    if( rc!=SQLITE_OK || res ){ prollyCursorClose(&cur); return rc; }
  }

  while( prollyCursorIsValid(&cur) ){
    const u8 *pKey = 0, *pVal = 0;
    int nKey = 0, nVal = 0;
    BlameRow *r;

    if( pushBlob ){
      /* Equality probe: one row. */
    }else if( pushIntKey && (idxNum & BLAME_IDX_PK_EQ) && hasPkLo ){
      i64 k = prollyCursorIntKey(&cur);
      if( k != pkLo ) break;
    }else if( pushIntKey && hasPkHi ){
      i64 k = prollyCursorIntKey(&cur);
      if( pkHiStrict ){ if( k >= pkHi ) break; }
      else { if( k > pkHi ) break; }
    }

    rc = DOLTLITE_GROW_ARRAY(&pCur->aRows, &pCur->nAlloc, pCur->nRows + 1, 64);
    if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
    r = &pCur->aRows[pCur->nRows];
    memset(r, 0, sizeof(*r));

    if( flags & PROLLY_NODE_INTKEY ){
      r->intKey = prollyCursorIntKey(&cur);
    }else{
      prollyCursorKey(&cur, &pKey, &nKey);
      if( pKey && nKey>0 ){
        r->pKey = sqlite3_malloc(nKey);
        if( !r->pKey ){ prollyCursorClose(&cur); return SQLITE_NOMEM; }
        memcpy(r->pKey, pKey, nKey);
        r->nKey = nKey;
      }
    }

    prollyCursorValue(&cur, &pVal, &nVal);
    if( pVal && nVal>0 ){
      r->pCurVal = sqlite3_malloc(nVal);
      if( !r->pCurVal ){ prollyCursorClose(&cur); return SQLITE_NOMEM; }
      memcpy(r->pCurVal, pVal, nVal);
      r->nCurVal = nVal;
    }else if( r->pKey && r->nKey>0 ){
      /* All-column-PK rows store an empty value; rebuild from the key. */
      BlameVtab *v = (BlameVtab*)pCur->base.pVtab;
      rc = doltliteRecordFromClusteredKey(v->db, v->zTableName,
                                          r->pKey, r->nKey,
                                          &r->pCurVal, &r->nCurVal);
      if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
      pCur->rebuiltKeyVals = 1;
    }

    pCur->nRows++;
    if( pushBlob ) break;
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ){ prollyCursorClose(&cur); return rc; }
  }
  prollyCursorClose(&cur);
  return SQLITE_OK;
}

static int blameBlobKeyCmp(
  const u8 *pA, int nA,
  const u8 *pB, int nB
){
  int n = (nA < nB) ? nA : nB;
  int c = memcmp(pA, pB, n);
  if( c ) return c;
  return nA - nB;
}

static int blameCursorCompareRowKey(
  ProllyCursor *pRefCur,
  u8 flags,
  const BlameRow *pRow
){
  if( flags & PROLLY_NODE_INTKEY ){
    i64 refKey = prollyCursorIntKey(pRefCur);
    if( refKey < pRow->intKey ) return -1;
    if( refKey > pRow->intKey ) return 1;
    return 0;
  }else{
    const u8 *pRefKey = 0;
    int nRefKey = 0;
    prollyCursorKey(pRefCur, &pRefKey, &nRefKey);
    return blameBlobKeyCmp(pRefKey, nRefKey, pRow->pKey, pRow->nKey);
  }
}

static int blameResolveRow(
  BlameRow *pRow,
  const ProllyHash *pCommitHash,
  const DoltliteCommit *pCommit
){
  if( !pCommit ){
    pRow->blamed = 1;
    return SQLITE_OK;
  }
  if( pRow->zCommitter ) sqlite3_free(pRow->zCommitter);
  if( pRow->zEmail ) sqlite3_free(pRow->zEmail);
  if( pRow->zMessage ) sqlite3_free(pRow->zMessage);

  doltliteHashToHex(pCommitHash, pRow->zCommit);
  pRow->zCommitter = sqlite3_mprintf("%s", pCommit->zName ? pCommit->zName : "");
  pRow->zEmail     = sqlite3_mprintf("%s", pCommit->zEmail ? pCommit->zEmail : "");
  pRow->zMessage   = sqlite3_mprintf("%s", pCommit->zMessage ? pCommit->zMessage : "");
  pRow->commitDate = pCommit->timestamp;
  pRow->blamed = 1;
  if( !pRow->zCommitter || !pRow->zEmail || !pRow->zMessage ) return SQLITE_NOMEM;
  return SQLITE_OK;
}

/* The rows are collected by a forward cursor scan, so they are in key order. */
static BlameRow *blameFindRow(
  BlameCursor *pCur,
  u8 flags,
  const ProllyDiffChange *pChange
){
  int lo = 0;
  int hi = pCur->nRows - 1;
  while( lo<=hi ){
    int mid = lo + (hi-lo)/2;
    BlameRow *r = &pCur->aRows[mid];
    int cmp;
    if( flags & PROLLY_NODE_INTKEY ){
      cmp = pChange->intKey<r->intKey ? -1 : pChange->intKey>r->intKey;
    }else{
      cmp = blameBlobKeyCmp(pChange->pKey, pChange->nKey, r->pKey, r->nKey);
    }
    if( cmp==0 ) return r;
    if( cmp<0 ) hi = mid-1; else lo = mid+1;
  }
  return 0;
}

/* Unattributed rows match the current root, so the diff can skip shared
** subtrees. Switch to a scan when stepping changes costs more. Rows already
** attributed by the diff stay attributed. */
#define BLAME_DIFF_BUDGET 128
static int blameCompareByDiff(
  sqlite3 *db,
  BlameCursor *pCur,
  const ProllyHash *pRefRoot,
  u8 refFlags,
  const ProllyHash *pCurRoot,
  u8 curFlags,
  const ProllyHash *pCommitHash,
  const DoltliteCommit *pCommit,
  DoltliteDiffLayout *pLayout,
  int *pDone
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyDiffIter iter;
  int nBudget = BLAME_DIFF_BUDGET;
  int rc;

  *pDone = 0;

  rc = prollyDiffIterOpenCompare(&iter, cs, pCache, pRefRoot, pCurRoot,
          refFlags, curFlags,
          pLayout->nSlot ? doltliteDiffRecordsEqual : 0, pLayout);
  if( rc!=SQLITE_OK ){
    prollyDiffIterClose(&iter);
    return rc;
  }
  while( pCur->nUnresolved>0 ){
    ProllyDiffChange *pChange = 0;
    BlameRow *r;
    rc = prollyDiffIterStep(&iter, &pChange);
    if( rc!=SQLITE_ROW || !pChange ) break;
    if( !pCur->changedLayout && nBudget-- <= 0 ){
      prollyDiffIterClose(&iter);
      return SQLITE_OK;
    }
    r = blameFindRow(pCur, curFlags, pChange);
    if( !r || r->blamed ) continue;
    rc = blameResolveRow(r, pCommitHash, pCommit);
    if( rc!=SQLITE_OK ) break;
    pCur->nUnresolved--;
  }
  if( rc==SQLITE_ROW || rc==SQLITE_DONE ) rc = SQLITE_OK;
  prollyDiffIterClose(&iter);
  if( rc==SQLITE_OK ) *pDone = 1;
  return rc;
}

/* With few rows left, asking the diff about each key reads less than
** walking everything the commit changed. */
#define BLAME_POINT_ROWS 16
static int blameCompareByKey(
  sqlite3 *db,
  BlameCursor *pCur,
  const ProllyHash *pRefRoot,
  const ProllyHash *pCurRoot,
  const ProllyHash *pCommitHash,
  const DoltliteCommit *pCommit,
  DoltliteDiffLayout *pLayout
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  int rc = SQLITE_OK;
  int i;

  for(i=0; i<pCur->nRows && rc==SQLITE_OK; i++){
    BlameRow *r = &pCur->aRows[i];
    ProllyDiffIter iter;
    ProllyDiffChange *pChange = 0;
    if( r->blamed ) continue;
    rc = prollyDiffIterOpenIntKey(&iter, cs, pCache, pRefRoot, pCurRoot,
            pLayout->nSlot ? doltliteDiffRecordsEqual : 0, pLayout,
            r->intKey);
    if( rc==SQLITE_OK ) rc = prollyDiffIterStep(&iter, &pChange);
    prollyDiffIterClose(&iter);
    if( rc==SQLITE_ROW && pChange ){
      rc = blameResolveRow(r, pCommitHash, pCommit);
      if( rc==SQLITE_OK ) pCur->nUnresolved--;
    }else if( rc==SQLITE_DONE || rc==SQLITE_ROW ){
      rc = SQLITE_OK;
    }
  }
  return rc;
}

static int blameLoadDiffLayout(
  sqlite3 *db,
  const char *zTable,
  const ProllyHash *pRefCat,
  const ProllyHash *pRefSchema,
  const ProllyHash *pCurCat,
  const ProllyHash *pCurSchema,
  DoltliteDiffLayout *pLayout
){
  DoltliteSideCols from = {0}, to = {0};
  DoltliteColInfo declared = {0};
  int rc = doltliteSideColsLoad(db, pRefCat, pRefSchema, zTable,
                                &declared, 1, &from);
  if( rc==SQLITE_OK ){
    rc = doltliteSideColsLoad(db, pCurCat, pCurSchema, zTable,
                              &declared, 1, &to);
  }
  if( rc==SQLITE_OK && from.valid && to.valid ){
    rc = doltliteDiffLayoutInit(pLayout, &from.ci, &to.ci);
  }
  doltliteSideColsClear(&from);
  doltliteSideColsClear(&to);
  return rc;
}

static int blameCompareAgainstRef(
  sqlite3 *db,
  BlameCursor *pCur,
  const char *zTableName,
  const ProllyHash *pCurRoot,
  u8 curFlags,
  const ProllyHash *pCurCatHash,
  const ProllyHash *pCurSchemaHash,
  const ProllyHash *pRefCatHash,
  const ProllyHash *pCommitHash,
  const DoltliteCommit *pCommit
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyCursor refCur;
  ProllyHash refRoot, refSchemaHash;
  DoltliteDiffLayout layout = {0};
  u8 refFlags = 0;
  int haveRef = 0;
  int refCurOpen = 0;
  int refCurValid = 0;
  int canCompareRef = 0;
  int rc = SQLITE_OK;
  int i;

  if( pRefCatHash && !prollyHashIsEmpty(pRefCatHash) ){
    rc = doltliteLoadTableRootByName(db, pRefCatHash, zTableName,
                                     &refRoot, &refFlags, &refSchemaHash);
    if( rc==SQLITE_OK ) haveRef = 1;
    else if( rc==SQLITE_NOTFOUND ){
      rc = doltliteVtabMapChunkSourceError(pCur->base.pVtab, db, rc, SQLITE_OK);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      return rc;
    }
  }

  canCompareRef = haveRef
      && pCurRoot
      && !prollyHashIsEmpty(&refRoot)
      && ((refFlags & PROLLY_NODE_INTKEY)==(curFlags & PROLLY_NODE_INTKEY));
  if( !canCompareRef ){
    for(i=0; i<pCur->nRows; i++){
      BlameRow *r = &pCur->aRows[i];
      if( r->blamed ) continue;
      rc = blameResolveRow(r, pCommitHash, pCommit);
      if( rc!=SQLITE_OK ) return rc;
      pCur->nUnresolved--;
    }
    return SQLITE_OK;
  }

  if( curFlags==refFlags
   && prollyHashCompare(&refSchemaHash, pCurSchemaHash)!=0 ){
    rc = blameLoadDiffLayout(db, zTableName, pRefCatHash, &refSchemaHash,
                             pCurCatHash, pCurSchemaHash, &layout);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( curFlags==refFlags
   && !layout.nSlot
   && prollyHashCompare(pCurRoot, &refRoot)==0 ){
    return SQLITE_OK;
  }

  /* After crossing a layout change the fallback's working records may
  ** use different slots than the historical pair. */
  if( layout.nSlot ) pCur->changedLayout = 1;
  if( (curFlags & PROLLY_NODE_INTKEY) && (refFlags & PROLLY_NODE_INTKEY)
   && pCur->nUnresolved<=BLAME_POINT_ROWS ){
    rc = blameCompareByKey(db, pCur, &refRoot, pCurRoot,
                           pCommitHash, pCommit, &layout);
    doltliteDiffLayoutClear(&layout);
    return rc;
  }
  if( !pCur->rebuiltKeyVals || pCur->changedLayout ){
    int done = 0;
    rc = blameCompareByDiff(db, pCur, &refRoot, refFlags,
                pCurRoot, curFlags, pCommitHash, pCommit, &layout, &done);
    doltliteDiffLayoutClear(&layout);
    if( rc!=SQLITE_OK ) return rc;
    if( done ) return SQLITE_OK;
    if( pCur->nUnresolved<=0 ) return SQLITE_OK;
  }
  doltliteDiffLayoutClear(&layout);

  {
    int res = 0;
    BlameRow *r;
    for(i=0; i<pCur->nRows && pCur->aRows[i].blamed; i++){}
    if( i==pCur->nRows ) return SQLITE_OK;
    r = &pCur->aRows[i];
    prollyCursorInit(&refCur, cs, pCache, &refRoot, refFlags);
    refCurOpen = 1;
    if( refFlags & PROLLY_NODE_INTKEY ){
      rc = prollyCursorSeekInt(&refCur, r->intKey, &res);
    }else{
      rc = prollyCursorSeekBlob(&refCur, r->pKey, r->nKey, &res);
    }
    if( rc!=SQLITE_OK ) goto blame_compare_done;
    refCurValid = prollyCursorIsValid(&refCur);
  }

  for(i=0; i<pCur->nRows; i++){
    BlameRow *r = &pCur->aRows[i];
    const u8 *pRefVal = 0;
    int nRefVal = 0;
    int refFound = 0;
    u8 *pRefRebuilt = 0;
    const u8 *pRefEff;
    int nRefEff;
    int equal;
    int cmp = 1;
    if( r->blamed ) continue;

    while( refCurValid ){
      cmp = blameCursorCompareRowKey(&refCur, refFlags, r);
      if( cmp>=0 ) break;
      rc = prollyCursorNext(&refCur);
      if( rc!=SQLITE_OK ) goto blame_compare_done;
      refCurValid = prollyCursorIsValid(&refCur);
    }
    if( refCurValid && cmp==0 ){
      refFound = 1;
      prollyCursorValue(&refCur, &pRefVal, &nRefVal);
    }

    /* Rebuild the ref's all-column-PK empty value from the key too, or it
    ** compares unequal to the live record. An absent ref stays empty. */
    pRefEff = pRefVal;
    nRefEff = nRefVal;
    if( refFound && !(pRefVal && nRefVal>0)
     && !(refFlags & PROLLY_NODE_INTKEY) && r->pKey && r->nKey>0 ){
      int nR = 0;
      rc = doltliteRecordFromClusteredKey(db, zTableName, r->pKey, r->nKey,
                                          &pRefRebuilt, &nR);
      if( rc!=SQLITE_OK ) goto blame_compare_done;
      pRefEff = pRefRebuilt;
      nRefEff = nR;
    }

    equal = 0;
    if( refFound ){
      rc = prollyValuesEqual(r->pCurVal, r->nCurVal,
                             pRefEff, nRefEff, &equal);
    }
    if( rc!=SQLITE_OK ){
      sqlite3_free(pRefRebuilt);
      goto blame_compare_done;
    }
    if( !equal ){
      rc = blameResolveRow(r, pCommitHash, pCommit);
      if( rc!=SQLITE_OK ){ sqlite3_free(pRefRebuilt); goto blame_compare_done; }
      pCur->nUnresolved--;
    }
    sqlite3_free(pRefRebuilt);
  }

blame_compare_done:
  if( refCurOpen ) prollyCursorClose(&refCur);
  return rc;
}

static int blameUnresolvedCount(BlameCursor *pCur){
  return pCur->nUnresolved;
}

static int blameFindAllParentMergeBase(
  BlameCursor *pCur,
  sqlite3 *db,
  const DoltliteCommit *pCommit,
  ProllyHash *pBaseHash
){
  ProllyHash base;
  int i;
  int rc;

  memset(&base, 0, sizeof(base));
  if( doltliteCommitParentCount(pCommit) < 2 ){
    memset(pBaseHash, 0, sizeof(*pBaseHash));
    return SQLITE_OK;
  }

  base = *doltliteCommitParentHash(pCommit, 0);
  for(i=1; i<doltliteCommitParentCount(pCommit); i++){
    ProllyHash nextBase;
    const ProllyHash *pParent = doltliteCommitParentHash(pCommit, i);
    if( !pParent || prollyHashIsEmpty(pParent) || prollyHashIsEmpty(&base) ){
      memset(&base, 0, sizeof(base));
      break;
    }
    memset(&nextBase, 0, sizeof(nextBase));
    rc = doltliteFindAncestor(db, &base, pParent, &nextBase);
    if( rc==SQLITE_NOTFOUND ){
      rc = doltliteVtabMapChunkSourceError(pCur->base.pVtab, db, rc, SQLITE_OK);
      if( rc!=SQLITE_OK ) return rc;
      memset(&base, 0, sizeof(base));
      break;
    }
    if( rc!=SQLITE_OK ) return rc;
    if( prollyHashIsEmpty(&nextBase) ){
      memset(&base, 0, sizeof(base));
      break;
    }
    base = nextBase;
  }

  *pBaseHash = base;
  return SQLITE_OK;
}

static int blameWalk(
  BlameCursor *pCur,
  sqlite3 *db,
  const char *zTableName
){
  ProllyHash walk;
  ProllyHashSet visited;
  int rc = SQLITE_OK;

  doltliteGetSessionHead(db, &walk);
  if( prollyHashIsEmpty(&walk) ) return SQLITE_OK;

  memset(&visited, 0, sizeof(visited));
  rc = prollyHashSetInit(&visited, 64);
  if( rc!=SQLITE_OK ) return rc;

  while( !prollyHashIsEmpty(&walk) && blameUnresolvedCount(pCur)>0 ){
    DoltliteCommit commit;
    ProllyHash curTableRoot, curSchemaHash;
    u8 curFlags = 0;
    int haveCurTable = 0;

    if( prollyHashSetContains(&visited, &walk) ){
      rc = SQLITE_CORRUPT;
      goto done;
    }
    rc = prollyHashSetAdd(&visited, &walk);
    if( rc!=SQLITE_OK ) goto done;

    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &walk, &commit);
    if( rc!=SQLITE_OK ) goto done;

    rc = doltliteLoadTableRootByName(db, &commit.catalogHash, zTableName,
                                     &curTableRoot, &curFlags, &curSchemaHash);
    if( rc==SQLITE_OK ) haveCurTable = 1;
    else if( rc==SQLITE_NOTFOUND ){
      rc = doltliteVtabMapChunkSourceError(pCur->base.pVtab, db, rc, SQLITE_OK);
      if( rc!=SQLITE_OK ){
        doltliteCommitClear(&commit);
        goto done;
      }
    }else{
      doltliteCommitClear(&commit);
      goto done;
    }

    if( doltliteCommitParentCount(&commit) >= 2 ){
      ProllyHash baseHash;
      memset(&baseHash, 0, sizeof(baseHash));
      rc = blameFindAllParentMergeBase(pCur, db, &commit, &baseHash);
      if( rc!=SQLITE_OK ){
        doltliteCommitClear(&commit);
        goto done;
      }

      /* The first parent had no work of its own, so the rows came from
      ** the second parent's commits. Only what the merge commit itself
      ** changed belongs to it; the walk goes on down the second parent. */
      if( doltliteCommitParentCount(&commit)==2
       && prollyHashCompare(&baseHash,
                            doltliteCommitParentHash(&commit, 0))==0 ){
        ProllyHash second = *doltliteCommitParentHash(&commit, 1);
        ProllyHash secondCatHash;
        rc = doltliteCommitCatalogHash(db, &second, &secondCatHash);
        if( rc==SQLITE_OK ){
          rc = blameCompareAgainstRef(db, pCur, zTableName,
                                      haveCurTable ? &curTableRoot : 0,
                                      curFlags,
                                      &commit.catalogHash, &curSchemaHash,
                                      &secondCatHash, &walk, &commit);
        }
        doltliteCommitClear(&commit);
        if( rc!=SQLITE_OK ) goto done;
        walk = second;
        continue;
      }

      if( haveCurTable && !prollyHashIsEmpty(&baseHash) ){
        ProllyHash baseCatHash;
        rc = doltliteCommitCatalogHash(db, &baseHash, &baseCatHash);
        if( rc==SQLITE_OK ){
          rc = blameCompareAgainstRef(db, pCur, zTableName,
                                      &curTableRoot,
                                      curFlags,
                                      &commit.catalogHash, &curSchemaHash,
                                      &baseCatHash,
                                      &walk, &commit);
        }
        if( rc!=SQLITE_OK ){
          doltliteCommitClear(&commit);
          goto done;
        }
      }else if( haveCurTable ){
        rc = blameCompareAgainstRef(db, pCur, zTableName,
                                    &curTableRoot,
                                    curFlags,
                                    &commit.catalogHash, &curSchemaHash,
                                    0, &walk, &commit);
        if( rc!=SQLITE_OK ){
          doltliteCommitClear(&commit);
          goto done;
        }
      }
      walk = baseHash;
      doltliteCommitClear(&commit);
      continue;
    }else{
      const ProllyHash *pParent = doltliteCommitParentHash(&commit, 0);
      if( pParent && !prollyHashIsEmpty(pParent) ){
        ProllyHash parentCatHash;
        rc = doltliteCommitCatalogHash(db, pParent, &parentCatHash);
        if( rc==SQLITE_OK ){
          rc = blameCompareAgainstRef(db, pCur, zTableName,
                                      haveCurTable ? &curTableRoot : 0,
                                      curFlags,
                                      &commit.catalogHash, &curSchemaHash,
                                      &parentCatHash,
                                      &walk, &commit);
        }
        if( rc!=SQLITE_OK ){
          doltliteCommitClear(&commit);
          goto done;
        }
      }else if( haveCurTable ){
        rc = blameCompareAgainstRef(db, pCur, zTableName,
                                    &curTableRoot,
                                    curFlags,
                                    &commit.catalogHash, &curSchemaHash,
                                    0, &walk, &commit);
        if( rc!=SQLITE_OK ){
          doltliteCommitClear(&commit);
          goto done;
        }
      }
    }

    {
      const ProllyHash *pParent = doltliteCommitParentHash(&commit, 0);
      if( pParent && !prollyHashIsEmpty(pParent) ){
        walk = *pParent;
      }else{
        memset(&walk, 0, sizeof(walk));
      }
    }
    doltliteCommitClear(&commit);
  }

done:
  prollyHashSetFree(&visited);
  return rc;
}

static int bmConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  BlameVtab *v;
  Table *pTab;
  int rc;
  const char *zMod;
  char *zSchema;
  (void)pAux;

  v = sqlite3_malloc(sizeof(*v));
  if( !v ) return SQLITE_NOMEM;
  memset(v, 0, sizeof(*v));
  v->db = db;
  v->intPkCid = -1;

  zMod = argv[0];
  if( zMod && strncmp(zMod, "dolt_blame_", 11)==0 ){
    v->zTableName = sqlite3_mprintf("%s", zMod + 11);
  }else if( argc>3 ){
    v->zTableName = sqlite3_mprintf("%s", argv[3]);
  }else{
    v->zTableName = sqlite3_mprintf("");
  }
  if( !v->zTableName ){ sqlite3_free(v); return SQLITE_NOMEM; }

  pTab = sqlite3FindTable(db, v->zTableName, "main");
  if( pTab && IsVirtual(pTab) ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf(
          "virtual table '%s' is not supported by dolt_blame_%s",
          v->zTableName, v->zTableName);
    }
    sqlite3_free(v->zTableName);
    sqlite3_free(v);
    return SQLITE_ERROR;
  }
  if( pTab && IsView(pTab) ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf("no such table: dolt_blame_%s", v->zTableName);
    }
    sqlite3_free(v->zTableName);
    sqlite3_free(v);
    return SQLITE_ERROR;
  }

  rc = blameLoadPkColumns(db, v->zTableName,
                          &v->azPkNames, &v->azPkColl, &v->aPkColIdx, &v->nPkCols,
                          &v->intPkCid);
  if( rc!=SQLITE_OK ){
    if( pzErr ){
      if( rc==SQLITE_TOOBIG ){
        *pzErr = sqlite3_mprintf(
            "dolt_blame_%s: output schema exceeds column limit",
            v->zTableName);
      }else{
        *pzErr = sqlite3_mprintf(
            "dolt_blame_%s: failed to read schema", v->zTableName);
      }
    }
    sqlite3_free(v->zTableName);
    sqlite3_free(v);
    return rc;
  }
  pTab = sqlite3FindTable(db, v->zTableName, "main");
  if( pTab && IsView(pTab) ) pTab = 0;
  v->bHasRowid = pTab && HasRowid(pTab);
  if( !pTab || v->nPkCols == 0 ){
    if( pzErr ){
      *pzErr = pTab
          ? sqlite3_mprintf("dolt_blame_%s: table has no primary key",
                            v->zTableName)
          : sqlite3_mprintf("no such table: dolt_blame_%s", v->zTableName);
    }
    blameFreePkColumns(v->azPkNames, v->azPkColl, v->aPkColIdx, v->nPkCols);
    sqlite3_free(v->zTableName);
    sqlite3_free(v);
    return SQLITE_ERROR;
  }

  v->aPkAff = sqlite3_malloc(v->nPkCols);
  if( !v->aPkAff ){
    blameFreePkColumns(v->azPkNames, v->azPkColl, v->aPkColIdx, v->nPkCols);
    sqlite3_free(v->zTableName);
    sqlite3_free(v);
    return SQLITE_NOMEM;
  }
  {
    int i;
    for(i=0; i<v->nPkCols; i++){
      int cid = v->aPkColIdx[i];
      v->aPkAff[i] = (cid>=0 && cid<pTab->nCol)
                     ? pTab->aCol[cid].affinity : SQLITE_AFF_BLOB;
    }
  }

  zSchema = blameBuildSchema(v, pTab);
  if( !zSchema ){
    sqlite3_free(v->aPkAff);
    blameFreePkColumns(v->azPkNames, v->azPkColl, v->aPkColIdx, v->nPkCols);
    sqlite3_free(v->zTableName);
    sqlite3_free(v);
    return SQLITE_NOMEM;
  }
  rc = doltliteDeclareVtab(db, zSchema);
  sqlite3_free(zSchema);
  if( rc!=SQLITE_OK ){
    sqlite3_free(v->aPkAff);
    blameFreePkColumns(v->azPkNames, v->azPkColl, v->aPkColIdx, v->nPkCols);
    sqlite3_free(v->zTableName);
    sqlite3_free(v);
    return rc;
  }
  sqlite3_vtab_config(db, SQLITE_VTAB_INNOCUOUS);

  *ppVtab = &v->base;
  return SQLITE_OK;
}

static int bmDisconnect(sqlite3_vtab *pVtab){
  BlameVtab *v = (BlameVtab*)pVtab;
  sqlite3_free(v->aPkAff);
  blameFreePkColumns(v->azPkNames, v->azPkColl, v->aPkColIdx, v->nPkCols);
  sqlite3_free(v->zTableName);
  sqlite3_free(v);
  return SQLITE_OK;
}

static int bmBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  BlameVtab *v = (BlameVtab*)pVtab;
  Table *pTab;
  Index *pPk;
  int *aEq = 0;
  int i, j, nArg = 0;

  if( blameIntPkEnabled(v) ){
    return doltliteBestIndexIntPkRange(pInfo, 0,
        BLAME_IDX_PK_EQ, BLAME_IDX_PK_GE, BLAME_IDX_PK_LE,
        BLAME_IDX_PK_GT, BLAME_IDX_PK_LT,
        100000.0, 1000, 100.0, 1, 1000.0, 100);
  }

  pInfo->estimatedCost = 100000.0;
  pInfo->estimatedRows = 1000;
  pInfo->idxNum = 0;
  if( v->bHasRowid || v->nPkCols<=0 ) return SQLITE_OK;
  pTab = sqlite3FindTable(v->db, v->zTableName, "main");
  pPk = pTab ? sqlite3PrimaryKeyIndex(pTab) : 0;
  if( !pPk || pPk->nKeyCol!=v->nPkCols ) return SQLITE_OK;
  aEq = sqlite3_malloc64((sqlite3_int64)v->nPkCols * sizeof(int));
  if( !aEq ) return SQLITE_NOMEM;
  for(i=0; i<v->nPkCols; i++){
    int iEq = -1;
    for(j=0; j<pInfo->nConstraint; j++){
      const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[j];
      if( !pC->usable ) continue;
      if( pC->iColumn!=i ) continue;
      if( pC->op==SQLITE_INDEX_CONSTRAINT_EQ
       && doltliteVtabConstraintMatchesCollation(pInfo, j, pPk->azColl[i]) ){
        iEq = j;
        break;
      }
    }
    if( iEq<0 ){
      sqlite3_free(aEq);
      return SQLITE_OK;
    }
    aEq[i] = iEq;
  }
  for(i=0; i<v->nPkCols; i++){
    pInfo->aConstraintUsage[aEq[i]].argvIndex = ++nArg;
    pInfo->aConstraintUsage[aEq[i]].omit = 0;
  }
  sqlite3_free(aEq);
  pInfo->idxNum = BLAME_IDX_PK_EQ;
  pInfo->estimatedCost = 10.0;
  pInfo->estimatedRows = 1;
  return SQLITE_OK;
}

static int bmOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCursor, sizeof(BlameCursor));
}

static int bmClose(sqlite3_vtab_cursor *pCursor){
  BlameCursor *c = (BlameCursor*)pCursor;
  blameFreeRows(c);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int bmFilter(sqlite3_vtab_cursor *pCursor,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  BlameCursor *c = (BlameCursor*)pCursor;
  BlameVtab *v = (BlameVtab*)pCursor->pVtab;
  sqlite3 *db = v->db;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash headHash;
  ProllyHash headCatHash;
  ProllyHash workingCatHash;
  ProllyHash tableRoot, schemaHash;
  u8 tableFlags = 0;
  int rc;
  DoltlitePkRange pkRange;
  (void)idxStr;

  blameFreeRows(c);
  c->iRow = 0;
  memset(&pkRange, 0, sizeof(pkRange));

  {
    u8 *pPkBlob = 0;
    int nPkBlob = 0;
    if( (idxNum & BLAME_IDX_PK_EQ) && !blameIntPkEnabled(v) && v->nPkCols>0 ){
      int iPk;
      if( argc<v->nPkCols ) return SQLITE_OK;
      for(iPk=0; iPk<v->nPkCols; iPk++){
        if( sqlite3_value_type(argv[iPk])==SQLITE_NULL ) return SQLITE_OK;
      }
      rc = doltliteSortKeyFromPkValues(v->db, v->zTableName,
                                       v->nPkCols, argv, &pPkBlob, &nPkBlob);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      doltlitePkRangeFromArgs(idxNum,
          BLAME_IDX_PK_EQ, BLAME_IDX_PK_GE, BLAME_IDX_PK_LE,
          BLAME_IDX_PK_GT, BLAME_IDX_PK_LT,
          argc, argv, &pkRange);
      if( pkRange.isEmpty ) return SQLITE_OK;
    }

    if( !cs || !pCache ){
      sqlite3_free(pPkBlob);
      return SQLITE_OK;
    }

    doltliteGetSessionHead(db, &headHash);
    if( prollyHashIsEmpty(&headHash) ){
      sqlite3_free(pPkBlob);
      return SQLITE_OK;
    }

    rc = doltliteCommitCatalogHash(db, &headHash, &headCatHash);
    if( rc!=SQLITE_OK ){
      sqlite3_free(pPkBlob);
      return rc;
    }

    rc = doltliteResolveCatalogHashForRef(db, "WORKING", &workingCatHash);
    if( rc==SQLITE_OK ){
      rc = doltliteLoadTableRootByName(db, &workingCatHash, v->zTableName,
                                       &tableRoot, &tableFlags, &schemaHash);
    }
    if( rc!=SQLITE_OK ){
      sqlite3_free(pPkBlob);
      return rc;
    }

    rc = blameCollectLiveRows(c, cs, pCache, &tableRoot, tableFlags,
                              idxNum,
                              pkRange.pkLo, pkRange.hasPkLo,
                              pkRange.pkLoStrict,
                              pkRange.pkHi, pkRange.hasPkHi,
                              pkRange.pkHiStrict,
                              pPkBlob, nPkBlob);
    sqlite3_free(pPkBlob);
    if( rc!=SQLITE_OK ){ blameFreeRows(c); return rc; }
  }
  c->nUnresolved = c->nRows;
  rc = blameCompareAgainstRef(db, c, v->zTableName, &tableRoot, tableFlags,
                               &workingCatHash, &schemaHash,
                               &headCatHash, 0, 0);
  if( rc!=SQLITE_OK ){ blameFreeRows(c); return rc; }
  {
    int i, n = 0;
    for(i=0; i<c->nRows; i++){
      if( c->aRows[i].blamed ){
        blameFreeRow(&c->aRows[i]);
      }else{
        if( n!=i ){
          c->aRows[n] = c->aRows[i];
          memset(&c->aRows[i], 0, sizeof(c->aRows[i]));
        }
        n++;
      }
    }
    c->nRows = c->nUnresolved = n;
  }

  rc = blameWalk(c, db, v->zTableName);
  if( rc!=SQLITE_OK ){ blameFreeRows(c); return rc; }

  return SQLITE_OK;
}

static int bmNext(sqlite3_vtab_cursor *pCursor){
  ((BlameCursor*)pCursor)->iRow++;
  return SQLITE_OK;
}

static int bmEof(sqlite3_vtab_cursor *pCursor){
  BlameCursor *c = (BlameCursor*)pCursor;
  return c->iRow >= c->nRows;
}

static int bmColumn(sqlite3_vtab_cursor *pCursor,
    sqlite3_context *ctx, int iCol){
  BlameCursor *c = (BlameCursor*)pCursor;
  BlameVtab *v = (BlameVtab*)pCursor->pVtab;
  BlameRow *r;
  int nPk = v->nPkCols;

  if( c->iRow >= c->nRows ) return SQLITE_OK;
  r = &c->aRows[c->iRow];

  if( iCol < nPk ){
    int cid = v->aPkColIdx[iCol];
    if( cid == v->intPkCid ){
      sqlite3_result_int64(ctx, r->intKey);
    }else if( r->pCurVal && r->nCurVal>0 ){
      DoltliteRecordInfo ri = {0};
      Table *pTab = sqlite3FindTable(v->db, v->zTableName, "main");
      int iField = iCol;
      if( v->bHasRowid ){
        if( pTab && cid>=0 && cid<pTab->nCol ){
          iField = sqlite3TableColumnToStorage(pTab, cid);
        }else{
          iField = -1;
        }
      }
      doltliteParseRecord(r->pCurVal, r->nCurVal, &ri);
      if( iField>=0 && iField<ri.nField ){
        if( pTab && cid>=0 && cid<pTab->nCol
         && pTab->aCol[cid].affinity==SQLITE_AFF_REAL ){
          DoltliteSerialValue f;
          if( doltliteSerialValueFromPayload(r->pCurVal, r->nCurVal,
                  ri.aType[iField], ri.aOffset[iField], &f)==SQLITE_OK
           && f.eType==SQLITE_INTEGER ){
            doltliteRecordInfoClear(&ri);
            sqlite3_result_double(ctx, (double)f.i);
            return SQLITE_OK;
          }
        }
        doltliteResultField(ctx, r->pCurVal, r->nCurVal,
                            ri.aType[iField], ri.aOffset[iField]);
      }else{
        sqlite3_result_null(ctx);
      }
      doltliteRecordInfoClear(&ri);
    }else{
      sqlite3_result_null(ctx);
    }
    return SQLITE_OK;
  }

  switch( iCol - nPk ){
    case 0:
      if( r->blamed ) sqlite3_result_text(ctx, r->zCommit, -1, SQLITE_TRANSIENT);
      else sqlite3_result_null(ctx);
      break;
    case 1: {
      if( !r->blamed ){ sqlite3_result_null(ctx); break; }
      doltliteResultTimestamp(ctx, r->commitDate);
      break;
    }
    case 2:
      sqlite3_result_text(ctx, r->zCommitter ? r->zCommitter : "", -1, SQLITE_TRANSIENT);
      break;
    case 3:
      sqlite3_result_text(ctx, r->zEmail ? r->zEmail : "", -1, SQLITE_TRANSIENT);
      break;
    case 4:
      sqlite3_result_text(ctx, r->zMessage ? r->zMessage : "", -1, SQLITE_TRANSIENT);
      break;
    default:
      sqlite3_result_null(ctx);
      break;
  }
  return SQLITE_OK;
}

static int bmRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  BlameCursor *c = (BlameCursor*)pCursor;
  BlameRow *r = &c->aRows[c->iRow];
  if( r->pKey ){
    u64 h = doltliteFnv1aBytes(DOLTLITE_FNV1A_OFFSET, r->pKey, r->nKey);
    *pRowid = doltliteFnv1aRowid(h);
  }else{
    *pRowid = r->intKey;
  }
  return SQLITE_OK;
}

static sqlite3_module doltliteBlameModule = {
  0, bmConnect, bmConnect, bmBestIndex, bmDisconnect, bmDisconnect,
  bmOpen, bmClose, bmFilter, bmNext, bmEof, bmColumn, bmRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

const sqlite3_module *doltliteBlameTableModule(void){
  return &doltliteBlameModule;
}

/* The eponymous table keeps the key columns from its first xConnect. A
** merge, a reset or a peer's commit can put a table with another primary
** key under the same name without re-registering the module. */
int doltliteBlameModuleStale(sqlite3 *db, Module *pMod){
  VTable *pVt = pMod->pEpoTab->u.vtab.p;
  BlameVtab *v;
  Table *pTab;
  Index *pPk = 0;
  int n, i;

  if( !pVt || !pVt->pVtab ) return 1;
  v = (BlameVtab*)pVt->pVtab;
  pTab = sqlite3FindTable(db, v->zTableName, "main");
  if( !pTab || IsVirtual(pTab) || IsView(pTab) ) return 1;
  if( (HasRowid(pTab)!=0)!=(v->bHasRowid!=0) ) return 1;
  if( v->bHasRowid ){
    if( pTab->iPKey!=v->intPkCid ) return 1;
  }else if( v->intPkCid>=0 ){
    return 1;
  }
  if( pTab->iPKey>=0 ){
    n = 1;
  }else{
    pPk = sqlite3PrimaryKeyIndex(pTab);
    n = pPk ? pPk->nKeyCol : 0;
  }
  if( n!=v->nPkCols ) return 1;
  for(i=0; i<n; i++){
    int iCol = pPk ? pPk->aiColumn[i] : pTab->iPKey;
    const char *zTabColl;
    const char *zCachedColl;
    if( iCol<0 || iCol>=pTab->nCol
     || iCol!=v->aPkColIdx[i]
     || sqlite3_stricmp(pTab->aCol[iCol].zCnName, v->azPkNames[i])!=0
     || !v->aPkAff
     || pTab->aCol[iCol].affinity!=v->aPkAff[i] ){
      return 1;
    }
    zTabColl = sqlite3ColumnColl(&pTab->aCol[iCol]);
    if( zTabColl && (!zTabColl[0] || sqlite3_stricmp(zTabColl, "BINARY")==0) ){
      zTabColl = 0;
    }
    zCachedColl = (v->azPkColl && v->azPkColl[i]) ? v->azPkColl[i] : 0;
    if( (zTabColl!=0)!=(zCachedColl!=0)
     || (zTabColl && sqlite3_stricmp(zTabColl, zCachedColl)!=0) ){
      return 1;
    }
  }
  return 0;
}

int doltliteRegisterBlameTables(sqlite3 *db){
  return doltliteForEachUserTable(db, "dolt_blame_", &doltliteBlameModule);
}

#endif
