
#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "prolly_diff.h"
#include "prolly_mutate.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "vdbeInt.h"

#include <string.h>

#define WS_IDX_STAGED_EQ 0x01

typedef struct WorkspaceRow WorkspaceRow;
struct WorkspaceRow {
  i64 id;
  i64 xRowid;
  int staged;
  u8 diffType;
  u8 flags;
  u8 *pKey; int nKey; i64 intKey;
  u8 keyIsIntKey;
  u8 *pOldVal; int nOldVal;
  u8 *pNewVal; int nNewVal;
  /* Display record was rebuilt from the key; the stored value is empty. */
  u8 oldEmpty;
  u8 newEmpty;
};

/* Rows shared by the producing cursor and the table (xUpdate rowids). A
** second cursor must not free the first's array. */
typedef struct WorkspaceRows WorkspaceRows;
struct WorkspaceRows {
  int nRef;
  WorkspaceRow *a;
  int n;
  int nAlloc;
  WorkspaceRows *pNext;
  DoltliteSideCols headSide, stagedSide, workingSide;
};

typedef struct WorkspaceVtab WorkspaceVtab;
struct WorkspaceVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  DoltliteColInfo cols;
  WorkspaceRows *pRows;
  i64 nextRowid;
  DoltliteSideCols applySide;
};

typedef struct WorkspaceChange WorkspaceChange;
struct WorkspaceChange {
  WorkspaceVtab *pVtab;
  WorkspaceRows *pRows;
  int iRow;
  int staged;
  u8 discard;
};

typedef struct WorkspaceChanges WorkspaceChanges;
struct WorkspaceChanges {
  WorkspaceChange *a;
  int n;
  int nAlloc;
  WorkspaceVtab *pSchemaChecked;
  int *aSlot;
  int nSlot;
};

typedef struct WorkspaceCursor WorkspaceCursor;
struct WorkspaceCursor {
  sqlite3_vtab_cursor base;
  int iRow;
  int eof;
  int phase;
  int iterOpen;
  int iterStaged;
  u8 iterFlags;
  ProllyDiffIter iter;
  ProllyHash headRoot, stagedRoot, workingRoot;
  u8 headFlags, stagedFlags, workingFlags;
  int stagedOnly;
  int nextId;
  WorkspaceRows *pRows;
};



static int wsLoadTableRootOrEmpty(
  WorkspaceCursor *pCur,
  WorkspaceVtab *pVtab,
  const ProllyHash *pCatHash,
  ProllyHash *pRoot,
  u8 *pFlags,
  ProllyHash *pSchemaHash
){
  int rc = doltliteLoadTableRootByName(
      pVtab->db, pCatHash, pVtab->zTableName,
      pRoot, pFlags, pSchemaHash);
  if( rc==SQLITE_NOTFOUND ){
    rc = doltliteVtabMapChunkSourceError(&pVtab->base, pVtab->db, rc, SQLITE_OK);
  }
  return rc;
}

static void wsFreeRows(WorkspaceRow *aRow, int nRow){
  int i;
  for(i=0; i<nRow; i++){
    sqlite3_free(aRow[i].pKey);
    sqlite3_free(aRow[i].pOldVal);
    sqlite3_free(aRow[i].pNewVal);
  }
  sqlite3_free(aRow);
}

static WorkspaceRows *wsRowsNew(void){
  WorkspaceRows *p = sqlite3_malloc(sizeof(*p));
  if( !p ) return 0;
  memset(p, 0, sizeof(*p));
  p->nRef = 1;
  return p;
}

static void wsRowsRelease(WorkspaceRows *p){
  if( !p ) return;
  if( --p->nRef > 0 ) return;
  wsFreeRows(p->a, p->n);
  doltliteSideColsClear(&p->headSide);
  doltliteSideColsClear(&p->stagedSide);
  doltliteSideColsClear(&p->workingSide);
  sqlite3_free(p);
}

static void wsRowsPrune(WorkspaceVtab *p){
  WorkspaceRows **pp = &p->pRows;
  while( *pp ){
    WorkspaceRows *pRows = *pp;
    if( pRows->nRef==1 ){
      *pp = pRows->pNext;
      wsRowsRelease(pRows);
    }else{
      pp = &pRows->pNext;
    }
  }
}

static void wsRowsRetainForUpdate(WorkspaceVtab *p, WorkspaceRows *pRows){
  pRows->pNext = p->pRows;
  p->pRows = pRows;
  pRows->nRef++;
}

static char *wsBuildSchema(const DoltliteColInfo *ci){
  sqlite3_str *pStr = sqlite3_str_new(0);
  char *z;
  if( !pStr ) return 0;
  sqlite3_str_appendall(pStr, "CREATE TABLE x(id INTEGER, staged INTEGER, diff_type TEXT");
  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(pStr, ci->azName, ci->nCol,
               "to_", ", ", 0, 0, -1, ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(pStr, ci->azName, ci->nCol,
               "from_", ", ", 0, 0, -1, ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  sqlite3_str_appendall(pStr, ")");
  z = sqlite3_str_finish(pStr);
  return z;
}

static int wsAppendRow(
  WorkspaceCursor *c,
  int id,
  int staged,
  u8 flags,
  const ProllyDiffChange *pChange
){
  WorkspaceVtab *pVtab = (WorkspaceVtab*)c->base.pVtab;
  WorkspaceRows *pRows = c->pRows;
  WorkspaceRow row;
  WorkspaceRow *aNew;
  int nNew;

  memset(&row, 0, sizeof(row));
  row.id = id;
  row.staged = staged;
  row.diffType = pChange->type;
  row.flags = flags;
  row.intKey = pChange->intKey;
  row.keyIsIntKey = pChange->keyIsIntKey;
  if( pChange->nKey>0 ){
    row.pKey = sqlite3_malloc(pChange->nKey);
    if( !row.pKey ) goto nomem;
    memcpy(row.pKey, pChange->pKey, pChange->nKey);
    row.nKey = pChange->nKey;
  }
  if( pChange->nOldVal>0 ){
    row.pOldVal = sqlite3_malloc(pChange->nOldVal);
    if( !row.pOldVal ) goto nomem;
    memcpy(row.pOldVal, pChange->pOldVal, pChange->nOldVal);
    row.nOldVal = pChange->nOldVal;
  }
  if( pChange->nNewVal>0 ){
    row.pNewVal = sqlite3_malloc(pChange->nNewVal);
    if( !row.pNewVal ) goto nomem;
    memcpy(row.pNewVal, pChange->pNewVal, pChange->nNewVal);
    row.nNewVal = pChange->nNewVal;
  }
  /* PK-only clustered rows store an empty value; rebuild from the key. */
  if( (row.nOldVal==0 && pChange->type!=PROLLY_DIFF_ADD)
   || (row.nNewVal==0 && pChange->type!=PROLLY_DIFF_DELETE) ){
    const DoltliteSideCols *pFromSide = staged
        ? &pRows->headSide : &pRows->stagedSide;
    const DoltliteSideCols *pToSide = staged
        ? &pRows->stagedSide : &pRows->workingSide;
    if( row.nOldVal==0 && pChange->type!=PROLLY_DIFF_ADD ){
      u8 *pRec = 0; int nRec = 0;
      int rc2 = pFromSide->valid
        ? doltliteRecordFromClusteredKeyCols(pVtab->db, &pFromSide->ci,
              pChange->pKey, pChange->nKey, &pRec, &nRec)
        : doltliteRecordFromClusteredKey(pVtab->db, pVtab->zTableName,
              pChange->pKey, pChange->nKey, &pRec, &nRec);
      if( rc2!=SQLITE_OK ) goto nomem;
      if( pRec ){
        row.pOldVal = pRec;
        row.nOldVal = nRec;
        row.oldEmpty = 1;
      }
    }
    if( row.nNewVal==0 && pChange->type!=PROLLY_DIFF_DELETE ){
      u8 *pRec = 0; int nRec = 0;
      int rc2 = pToSide->valid
        ? doltliteRecordFromClusteredKeyCols(pVtab->db, &pToSide->ci,
              pChange->pKey, pChange->nKey, &pRec, &nRec)
        : doltliteRecordFromClusteredKey(pVtab->db, pVtab->zTableName,
              pChange->pKey, pChange->nKey, &pRec, &nRec);
      if( rc2!=SQLITE_OK ) goto nomem;
      if( pRec ){
        row.pNewVal = pRec;
        row.nNewVal = nRec;
        row.newEmpty = 1;
      }
    }
  }
  /* An empty stored value and the record rebuilt from its key are the
  ** same clustered row. */
  if( pChange->type==PROLLY_DIFF_MODIFY ){
    int equal = 0;
    int rcEq = prollyValuesEqual(row.pOldVal, row.nOldVal,
                                 row.pNewVal, row.nNewVal, &equal);
    if( rcEq!=SQLITE_OK ){
      sqlite3_free(row.pKey);
      sqlite3_free(row.pOldVal);
      sqlite3_free(row.pNewVal);
      return rcEq;
    }
    if( equal ){
      sqlite3_free(row.pKey);
      sqlite3_free(row.pOldVal);
      sqlite3_free(row.pNewVal);
      return SQLITE_DONE;
    }
  }
  row.xRowid = ++pVtab->nextRowid;
  if( pRows->n>=pRows->nAlloc ){
    nNew = pRows->nAlloc ? pRows->nAlloc*2 : 16;
    aNew = sqlite3_realloc(pRows->a, nNew*(int)sizeof(WorkspaceRow));
    if( !aNew ) goto nomem;
    pRows->a = aNew;
    pRows->nAlloc = nNew;
  }
  pRows->a[pRows->n] = row;
  pRows->n++;
  return SQLITE_OK;

nomem:
  sqlite3_free(row.pKey);
  sqlite3_free(row.pOldVal);
  sqlite3_free(row.pNewVal);
  return SQLITE_NOMEM;
}

static void wsCloseIter(WorkspaceCursor *c){
  if( c->iterOpen ){
    prollyDiffIterClose(&c->iter);
    c->iterOpen = 0;
  }
}

static int wsInitCursorRoots(WorkspaceCursor *c, WorkspaceVtab *pVtab){
  sqlite3 *db = pVtab->db;
  ProllyHash headHash, headCat, stagedCat, workingCat;
  ProllyHash headSchema, stagedSchema, workingSchema;

  int rc;

  memset(&headCat, 0, sizeof(headCat));
  memset(&stagedCat, 0, sizeof(stagedCat));
  memset(&workingCat, 0, sizeof(workingCat));
  memset(&c->headRoot, 0, sizeof(c->headRoot));
  memset(&c->stagedRoot, 0, sizeof(c->stagedRoot));
  memset(&c->workingRoot, 0, sizeof(c->workingRoot));
  memset(&headSchema, 0, sizeof(headSchema));
  memset(&stagedSchema, 0, sizeof(stagedSchema));
  memset(&workingSchema, 0, sizeof(workingSchema));
  c->headFlags = 0;
  c->stagedFlags = 0;
  c->workingFlags = 0;

  doltliteGetSessionHead(db, &headHash);
  if( prollyHashIsEmpty(&headHash) ){
    c->eof = 1;
    return SQLITE_OK;
  }
  rc = doltliteCommitCatalogHash(db, &headHash, &headCat);
  if( rc!=SQLITE_OK ) return rc;

  doltliteGetSessionStaged(db, &stagedCat);
  if( c->stagedOnly==1 && prollyHashIsEmpty(&stagedCat) ){
    c->eof = 1;
    return SQLITE_OK;
  }
  if( prollyHashIsEmpty(&stagedCat) ) stagedCat = headCat;
  if( c->stagedOnly!=1 ){
    rc = doltliteFlushCatalogToHash(db, &workingCat);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = wsLoadTableRootOrEmpty(
      c, pVtab, &headCat, &c->headRoot, &c->headFlags, &headSchema);
  if( rc!=SQLITE_OK ) return rc;
  rc = wsLoadTableRootOrEmpty(
      c, pVtab, &stagedCat, &c->stagedRoot, &c->stagedFlags, &stagedSchema);
  if( rc!=SQLITE_OK ) return rc;
  if( c->stagedOnly!=1 ){
    rc = wsLoadTableRootOrEmpty(c, pVtab, &workingCat,
                                &c->workingRoot, &c->workingFlags,
                                &workingSchema);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = doltliteSideColsLoad(db, &headCat, &headSchema, pVtab->zTableName,
                            &pVtab->cols,
                            !prollyHashIsEmpty(&c->headRoot), &c->pRows->headSide);
  if( rc==SQLITE_OK ){
    rc = doltliteSideColsLoad(db, &stagedCat, &stagedSchema,
                              pVtab->zTableName, &pVtab->cols,
                              !prollyHashIsEmpty(&c->stagedRoot),
                              &c->pRows->stagedSide);
  }
  if( rc==SQLITE_OK && c->stagedOnly!=1 ){
    rc = doltliteSideColsLoad(db, &workingCat, &workingSchema,
                              pVtab->zTableName, &pVtab->cols,
                              !prollyHashIsEmpty(&c->workingRoot),
                              &c->pRows->workingSide);
  }
  if( rc!=SQLITE_OK ) return rc;

  if( !c->headFlags ){
    c->headFlags = c->stagedFlags ? c->stagedFlags : c->workingFlags;
  }
  if( !c->stagedFlags ){
    c->stagedFlags = c->headFlags ? c->headFlags : c->workingFlags;
  }
  if( !c->workingFlags ){
    c->workingFlags = c->stagedFlags ? c->stagedFlags : c->headFlags;
  }
  return SQLITE_OK;
}

static int wsOpenNextIter(WorkspaceCursor *c, WorkspaceVtab *pVtab){
  ChunkStore *cs = doltliteGetChunkStore(pVtab->db);
  ProllyCache *pCache = doltliteGetCache(pVtab->db);
  const ProllyHash *pFromRoot;
  const ProllyHash *pToRoot;
  u8 fromFlags;
  u8 toFlags;
  int staged;
  int rc;

  if( !cs || !pCache ){
    c->eof = 1;
    return SQLITE_OK;
  }
  while( c->phase<2 ){
    if( c->phase==1 && c->stagedOnly==1 ) break;
    if( c->phase==0 ){
      pFromRoot = &c->headRoot;
      pToRoot = &c->stagedRoot;
      fromFlags = c->headFlags;
      toFlags = c->stagedFlags;
      staged = 1;
    }else{
      pFromRoot = &c->stagedRoot;
      pToRoot = &c->workingRoot;
      fromFlags = c->stagedFlags;
      toFlags = c->workingFlags;
      staged = 0;
    }
    c->phase++;
    if( prollyHashCompare(pFromRoot, pToRoot)==0 ) continue;
    rc = prollyDiffIterOpen(&c->iter, cs, pCache, pFromRoot, pToRoot,
                            fromFlags, toFlags);
    if( rc!=SQLITE_OK ) return rc;
    c->iterOpen = 1;
    c->iterStaged = staged;
    c->iterFlags = toFlags;
    return SQLITE_OK;
  }
  c->eof = 1;
  return SQLITE_OK;
}

static int wsChangeIsRealDiff(
  WorkspaceCursor *c,
  int staged,
  const ProllyDiffChange *pChange,
  int *pIsReal
){
  WorkspaceVtab *pVtab = (WorkspaceVtab*)c->base.pVtab;
  WorkspaceRows *pRows = c->pRows;
  const u8 *pOld = pChange->pOldVal;
  int nOld = pChange->nOldVal;
  const u8 *pNew = pChange->pNewVal;
  int nNew = pChange->nNewVal;
  u8 *pOldBuf = 0;
  u8 *pNewBuf = 0;
  int equal = 0;
  int rc = SQLITE_OK;

  *pIsReal = 1;
  if( pChange->type!=PROLLY_DIFF_MODIFY ) return SQLITE_OK;
  if( nOld==0 ){
    const DoltliteSideCols *pFromSide = staged
        ? &pRows->headSide : &pRows->stagedSide;
    rc = pFromSide->valid
      ? doltliteRecordFromClusteredKeyCols(pVtab->db, &pFromSide->ci,
            pChange->pKey, pChange->nKey, &pOldBuf, &nOld)
      : doltliteRecordFromClusteredKey(pVtab->db, pVtab->zTableName,
            pChange->pKey, pChange->nKey, &pOldBuf, &nOld);
    if( rc!=SQLITE_OK ) goto real_done;
    if( pOldBuf ) pOld = pOldBuf;
  }
  if( nNew==0 ){
    const DoltliteSideCols *pToSide = staged
        ? &pRows->stagedSide : &pRows->workingSide;
    rc = pToSide->valid
      ? doltliteRecordFromClusteredKeyCols(pVtab->db, &pToSide->ci,
            pChange->pKey, pChange->nKey, &pNewBuf, &nNew)
      : doltliteRecordFromClusteredKey(pVtab->db, pVtab->zTableName,
            pChange->pKey, pChange->nKey, &pNewBuf, &nNew);
    if( rc!=SQLITE_OK ) goto real_done;
    if( pNewBuf ) pNew = pNewBuf;
  }
  rc = prollyValuesEqual(pOld, nOld, pNew, nNew, &equal);
  if( rc==SQLITE_OK ) *pIsReal = !equal;
real_done:
  sqlite3_free(pOldBuf);
  sqlite3_free(pNewBuf);
  return rc;
}

static int wsLoadNextRow(WorkspaceCursor *c, WorkspaceVtab *pVtab){
  ProllyDiffChange *pChange = 0;
  int rc;

  if( c->iRow < c->pRows->n ) return SQLITE_OK;
  while( !c->eof ){
    if( !c->iterOpen ){
      rc = wsOpenNextIter(c, pVtab);
      if( rc!=SQLITE_OK || c->eof ) return rc;
    }
    rc = prollyDiffIterStep(&c->iter, &pChange);
    if( rc==SQLITE_ROW && pChange ){
      /* A filtered scan still numbers rows as the full scan does.
      ** A modify whose two display records are the same row is not one. */
      if( c->stagedOnly<0 || c->stagedOnly==c->iterStaged ){
        int arc = wsAppendRow(c, c->nextId + 1, c->iterStaged,
                              c->iterFlags, pChange);
        if( arc==SQLITE_DONE ){
          continue;
        }
        if( arc!=SQLITE_OK ) return arc;
        c->nextId++;
        return SQLITE_OK;
      }else{
        int isReal = 1;
        int rcReal = wsChangeIsRealDiff(c, c->iterStaged, pChange, &isReal);
        if( rcReal!=SQLITE_OK ) return rcReal;
        if( isReal ) c->nextId++;
      }
      continue;
    }
    if( rc!=SQLITE_DONE && rc!=SQLITE_ROW ) return rc;
    wsCloseIter(c);
  }
  return SQLITE_OK;
}

static int wsConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  (void)pAux;
  return doltliteVtabConnectUserTable(db, argc, argv, "dolt_workspace_",
                                      sizeof(WorkspaceVtab), wsBuildSchema,
                                      ppVtab, pzErr);
}

static int wsDisconnect(sqlite3_vtab *pBase){
  WorkspaceVtab *p = (WorkspaceVtab*)pBase;
  while( p->pRows ){
    WorkspaceRows *pRows = p->pRows;
    p->pRows = pRows->pNext;
    wsRowsRelease(pRows);
  }
  doltliteSideColsClear(&p->applySide);
  doltliteFreeColInfo(&p->cols);
  sqlite3_free(p->zTableName);
  sqlite3_free(p);
  return SQLITE_OK;
}

static int wsBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  int i;
  int iStagedEq = -1;
  (void)pVtab;

  for(i=0; i<pInfo->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[i];
    if( !pC->usable ) continue;
    if( pC->iColumn==1 && pC->op==SQLITE_INDEX_CONSTRAINT_EQ ){
      iStagedEq = i;
      break;
    }
  }

  if( iStagedEq>=0 ){
    pInfo->aConstraintUsage[iStagedEq].argvIndex = 1;
    pInfo->idxNum = WS_IDX_STAGED_EQ;
    pInfo->estimatedCost = 500.0;
    pInfo->estimatedRows = 100;
  }else{
    pInfo->idxNum = 0;
    pInfo->estimatedCost = 1000.0;
  }
  return SQLITE_OK;
}

static int wsOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **pp){
  (void)pVtab;
  return doltliteVtabOpenCursor(pp, sizeof(WorkspaceCursor));
}

static int wsClose(sqlite3_vtab_cursor *cur){
  WorkspaceCursor *c = (WorkspaceCursor*)cur;
  wsCloseIter(c);
  wsRowsRelease(c->pRows);
  sqlite3_free(cur);
  return SQLITE_OK;
}

static int wsFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  WorkspaceCursor *c = (WorkspaceCursor*)cur;
  WorkspaceVtab *p = (WorkspaceVtab*)cur->pVtab;
  int rc;
  int eStagedArg;
  i64 stagedArg;
  (void)idxStr;
  wsCloseIter(c);
  wsRowsRelease(c->pRows);
  wsRowsPrune(p);
  c->pRows = wsRowsNew();
  if( !c->pRows ) return SQLITE_NOMEM;
  wsRowsRetainForUpdate(p, c->pRows);
  c->iRow = 0;
  c->eof = 0;
  c->phase = 0;
  c->iterStaged = 0;
  c->iterFlags = 0;
  c->stagedOnly = -1;
  c->nextId = 0;
  if( idxNum & WS_IDX_STAGED_EQ ){
    if( argc<1 ) return SQLITE_OK;
    eStagedArg = doltliteExactInt64Arg(argv[0], &stagedArg);
    if( eStagedArg<0 || (eStagedArg>0 && stagedArg!=0 && stagedArg!=1) ){
      c->eof = 1;
      return SQLITE_OK;
    }
    if( eStagedArg>0 ) c->stagedOnly = (int)stagedArg;
  }
  rc = wsInitCursorRoots(c, p);
  if( rc!=SQLITE_OK ) return rc;
  return wsLoadNextRow(c, p);
}

static int wsNext(sqlite3_vtab_cursor *cur){
  WorkspaceCursor *c = (WorkspaceCursor*)cur;
  WorkspaceVtab *p = (WorkspaceVtab*)cur->pVtab;
  c->iRow++;
  return wsLoadNextRow(c, p);
}

static int wsEof(sqlite3_vtab_cursor *cur){
  WorkspaceCursor *c = (WorkspaceCursor*)cur;
  return c->eof && (!c->pRows || c->iRow >= c->pRows->n);
}

static int wsResultColumn(WorkspaceVtab *p, WorkspaceRows *pRows,
                          WorkspaceRow *r, sqlite3_context *ctx, int col){
  int nCols = p->cols.nCol;
  if( col==0 ){
    sqlite3_result_int64(ctx, r->id);
  }else if( col==1 ){
    sqlite3_result_int(ctx, r->staged);
  }else if( col==2 ){
    const char *zType = prollyDiffTypeName(r->diffType);
    if( zType ) sqlite3_result_text(ctx, zType, -1, SQLITE_STATIC);
    else sqlite3_result_null(ctx);
  }else if( col>=3 && col<3+nCols ){
    const DoltliteSideCols *pSide = r->staged
        ? &pRows->stagedSide : &pRows->workingSide;
    doltliteResultHistoricalCol(ctx, pSide,
                                &p->cols, r->pNewVal, r->nNewVal,
                                r->intKey, r->keyIsIntKey, col-3,
                                doltliteHistoricalColAffinity(pSide, &p->cols,
                                                              col-3));
  }else if( col>=3+nCols && col<3+2*nCols ){
    const DoltliteSideCols *pSide = r->staged
        ? &pRows->headSide : &pRows->stagedSide;
    doltliteResultHistoricalCol(ctx, pSide,
                                &p->cols, r->pOldVal, r->nOldVal,
                                r->intKey, r->keyIsIntKey, col-3-nCols,
                                doltliteHistoricalColAffinity(pSide, &p->cols,
                                                              col-3-nCols));
  }else{
    sqlite3_result_null(ctx);
  }
  return SQLITE_OK;
}

static int wsColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  WorkspaceCursor *c = (WorkspaceCursor*)cur;
  WorkspaceVtab *p = (WorkspaceVtab*)cur->pVtab;
  if( col!=1 && sqlite3_vtab_nochange(ctx) ) return SQLITE_OK;
  if( !c->pRows || c->iRow<0 || c->iRow>=c->pRows->n ){
    sqlite3_result_null(ctx);
    return SQLITE_OK;
  }
  return wsResultColumn(p, c->pRows, &c->pRows->a[c->iRow], ctx, col);
}

static int wsRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *pRowid){
  WorkspaceCursor *c = (WorkspaceCursor*)cur;
  if( !c->pRows || c->iRow<0 || c->iRow>=c->pRows->n ) return SQLITE_ERROR;
  *pRowid = c->pRows->a[c->iRow].xRowid;
  return SQLITE_OK;
}

static WorkspaceRow *wsFindCachedRow(WorkspaceVtab *p, i64 rowid,
                                     WorkspaceRows **ppRows){
  WorkspaceRows *pRows;
  for(pRows=p->pRows; pRows; pRows=pRows->pNext){
    int lo = 0;
    int hi = pRows->n - 1;
    while( lo<=hi ){
      int mid = lo + (hi-lo)/2;
      if( pRows->a[mid].xRowid<rowid ){
        lo = mid + 1;
      }else if( pRows->a[mid].xRowid>rowid ){
        hi = mid - 1;
      }else{
        if( ppRows ) *ppRows = pRows;
        return &pRows->a[mid];
      }
    }
  }
  return 0;
}

static void wsEmptyEntryRoot(struct TableEntry *p){
  memset(&p->root, 0, sizeof(p->root));
  p->pPending = 0;
  p->pendingFlushSeekEdits = 0;
  p->tableRootKnown = 0;
  p->appendSeekFloorValid = 0;
  memset(&p->appendSeekRoot, 0, sizeof(p->appendSeekRoot));
  memset(&p->nocaseNulRoot, 0, sizeof(p->nocaseNulRoot));
}

static int wsCloneEmptyEntry(
  struct TableEntry **pa, int *pn, const struct TableEntry *pSrc
){
  struct TableEntry *aNew;
  struct TableEntry e;
  char *zDup = 0;
  if( pSrc->zName ){
    zDup = sqlite3_mprintf("%s", pSrc->zName);
    if( !zDup ) return SQLITE_NOMEM;
  }
  aNew = sqlite3_realloc(*pa, (*pn + 1) * (int)sizeof(struct TableEntry));
  if( !aNew ){
    sqlite3_free(zDup);
    return SQLITE_NOMEM;
  }
  *pa = aNew;
  e = *pSrc;
  e.zName = zDup;
  wsEmptyEntryRoot(&e);
  (*pa)[*pn] = e;
  (*pn)++;
  return SQLITE_OK;
}

static int wsIndexSchemaChangedBetween(
  sqlite3 *db,
  const ProllyHash *pCatA,
  const ProllyHash *pCatB,
  const char *zTable,
  int *pChanged
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry *aA = 0, *aB = 0;
  int nA = 0, nB = 0;
  int rc;

  *pChanged = 0;
  if( prollyHashCompare(pCatA, pCatB)==0 ) return SQLITE_OK;
  if( !cs || !pCache ) return SQLITE_ERROR;
  rc = loadSchemaFromCatalog(db, cs, pCache, pCatA, &aA, &nA);
  if( rc==SQLITE_OK ){
    rc = loadSchemaFromCatalog(db, cs, pCache, pCatB, &aB, &nB);
  }
  if( rc==SQLITE_OK ){
    *pChanged = doltliteIndexSchemaRowsDifferForTable(aA, nA, aB, nB, zTable);
  }
  freeSchemaEntries(aA, nA);
  freeSchemaEntries(aB, nB);
  return rc;
}

static Pgno wsFindStagedIndexRootpage(
  const SchemaEntry *aSchema,
  int nSchema,
  const char *zTable,
  const char *zIndex
){
  int i;
  for(i=0; i<nSchema; i++){
    if( aSchema[i].zType && strcmp(aSchema[i].zType, "index")==0
     && aSchema[i].zTblName && sqlite3_stricmp(aSchema[i].zTblName, zTable)==0
     && aSchema[i].zName && sqlite3_stricmp(aSchema[i].zName, zIndex)==0 ){
      return aSchema[i].iRootpage;
    }
  }
  return 0;
}

static int wsRecordFieldCount(const DoltliteColInfo *ci){
  int i;
  int n = 0;
  if( !ci || ci->nCol<=0 ) return 0;
  if( ci->aColToRec ){
    for(i=0; i<ci->nCol; i++){
      if( ci->aColToRec[i]>=n ) n = ci->aColToRec[i]+1;
    }
    return n;
  }
  if( ci->bHasRowid && ci->iPkCol>=0 ) return ci->nCol-1;
  return ci->nCol;
}

/* Narrower staged schema on a newly staged table (absent in HEAD) is safe for
** wsProjectRecord only when working merely appended trailing columns to the
** exact staged column prefix with identical key shape and record slots. */
static int wsSchemaIsPureTrailingAdd(
  sqlite3 *db,
  const ProllyHash *pStagedCat,
  const ProllyHash *pStagedSchema,
  const ProllyHash *pWorkCat,
  const ProllyHash *pWorkSchema,
  const char *zTable,
  const DoltliteColInfo *pDeclared,
  int *pbTrailingAdd
){
  DoltliteSideCols stagedSide, workSide;
  const DoltliteColInfo *s, *w;
  int nKeep, i, rc;

  *pbTrailingAdd = 0;
  memset(&stagedSide, 0, sizeof(stagedSide));
  memset(&workSide, 0, sizeof(workSide));
  rc = doltliteSideColsLoad(db, pStagedCat, pStagedSchema, zTable,
                            pDeclared, 1, &stagedSide);
  if( rc==SQLITE_OK ){
    rc = doltliteSideColsLoad(db, pWorkCat, pWorkSchema, zTable,
                              pDeclared, 1, &workSide);
  }
  if( rc!=SQLITE_OK || !stagedSide.valid || !workSide.valid ){
    doltliteSideColsClear(&stagedSide);
    doltliteSideColsClear(&workSide);
    return rc;
  }
  s = &stagedSide.ci;
  w = &workSide.ci;
  if( s->bHasRowid!=w->bHasRowid
   || s->iPkCol!=w->iPkCol
   || s->nPk!=w->nPk
   || s->nCol<=0
   || s->nCol>=w->nCol
   || !s->azName || !w->azName
   || !s->aColToRec || !w->aColToRec
   || !s->aAffinity || !w->aAffinity
   || !s->aGenerated || !w->aGenerated ){
    goto trailing_done;
  }
  if( !s->bHasRowid && s->nPk>0 ){
    if( !s->aPkSortFlags || !w->aPkSortFlags
     || !s->azPkColl || !w->azPkColl ){
      goto trailing_done;
    }
    for(i=0; i<s->nPk; i++){
      if( s->aPkSortFlags[i]!=w->aPkSortFlags[i]
       || !s->azPkColl[i] || !w->azPkColl[i]
       || sqlite3_stricmp(s->azPkColl[i], w->azPkColl[i])!=0 ){
        goto trailing_done;
      }
    }
  }
  nKeep = wsRecordFieldCount(s);
  for(i=0; i<s->nCol; i++){
    const char *zDeclS = s->azDecl ? s->azDecl[i] : 0;
    const char *zDeclW = w->azDecl ? w->azDecl[i] : 0;
    if( !s->azName[i] || !w->azName[i]
     || sqlite3_stricmp(s->azName[i], w->azName[i])!=0
     || s->aColToRec[i]!=w->aColToRec[i]
     || s->aAffinity[i]!=w->aAffinity[i]
     || s->aGenerated[i]!=w->aGenerated[i] ){
      goto trailing_done;
    }
    if( (zDeclS==0)!=(zDeclW==0)
     || (zDeclS && strcmp(zDeclS, zDeclW)!=0) ){
      goto trailing_done;
    }
  }
  for(i=s->nCol; i<w->nCol; i++){
    if( w->aColToRec[i]>=0 && w->aColToRec[i]<nKeep ){
      goto trailing_done;
    }
  }
  *pbTrailingAdd = 1;

trailing_done:
  doltliteSideColsClear(&stagedSide);
  doltliteSideColsClear(&workSide);
  return SQLITE_OK;
}

static int wsTableSchemaChanged(
  sqlite3 *db, const char *zTable, const DoltliteColInfo *pDeclared,
  int *pChanged
){
  ProllyHash headHash, headCat, stagedCat, workCat;
  ProllyHash headRoot, stagedRoot, workRoot;
  ProllyHash headSchema, stagedSchema, workSchema;
  u8 headFlags = 0, stagedFlags = 0, workFlags = 0;
  int headRc, stagedRc = SQLITE_NOTFOUND, workRc, rc;
  int hasSeparateStaged;

  *pChanged = 0;
  doltliteGetSessionHead(db, &headHash);
  if( prollyHashIsEmpty(&headHash) ) return SQLITE_OK;
  rc = doltliteCommitCatalogHash(db, &headHash, &headCat);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &stagedCat);
  if( prollyHashIsEmpty(&stagedCat) ) stagedCat = headCat;
  hasSeparateStaged = (prollyHashCompare(&stagedCat, &headCat)!=0);
  rc = doltliteFlushCatalogToHash(db, &workCat);
  if( rc!=SQLITE_OK ) return rc;
  memset(&headRoot, 0, sizeof(headRoot));
  memset(&stagedRoot, 0, sizeof(stagedRoot));
  memset(&workRoot, 0, sizeof(workRoot));
  memset(&headSchema, 0, sizeof(headSchema));
  memset(&stagedSchema, 0, sizeof(stagedSchema));
  memset(&workSchema, 0, sizeof(workSchema));
  headRc = doltliteLoadTableRootByName(
      db, &headCat, zTable, &headRoot, &headFlags, &headSchema);
  workRc = doltliteLoadTableRootByName(
      db, &workCat, zTable, &workRoot, &workFlags, &workSchema);
  if( hasSeparateStaged ){
    stagedRc = doltliteLoadTableRootByName(
        db, &stagedCat, zTable, &stagedRoot, &stagedFlags, &stagedSchema);
    if( stagedRc!=SQLITE_OK && stagedRc!=SQLITE_NOTFOUND ) return stagedRc;
  }
  if( headRc==SQLITE_NOTFOUND && workRc==SQLITE_OK ){
    if( hasSeparateStaged && stagedRc==SQLITE_OK ){
      if( prollyHashCompare(&stagedSchema, &workSchema)!=0 ){
        int bTrailingAdd = 0;
        rc = wsSchemaIsPureTrailingAdd(db, &stagedCat, &stagedSchema,
                                       &workCat, &workSchema, zTable,
                                       pDeclared, &bTrailingAdd);
        if( rc!=SQLITE_OK ) return rc;
        if( !bTrailingAdd ){
          *pChanged = 1;
          return SQLITE_OK;
        }
      }
      return wsIndexSchemaChangedBetween(db, &stagedCat, &workCat, zTable,
                                         pChanged);
    }
    return SQLITE_OK;
  }
  if( headRc==SQLITE_NOTFOUND && workRc==SQLITE_NOTFOUND ){
    if( hasSeparateStaged && stagedRc==SQLITE_OK ) *pChanged = 1;
    return SQLITE_OK;
  }
  if( headRc==SQLITE_NOTFOUND || workRc==SQLITE_NOTFOUND ){
    *pChanged = 1;
    return SQLITE_OK;
  }
  if( headRc!=SQLITE_OK ) return headRc;
  if( workRc!=SQLITE_OK ) return workRc;
  if( prollyHashCompare(&headSchema, &workSchema)!=0 ){
    *pChanged = 1;
    return SQLITE_OK;
  }
  rc = wsIndexSchemaChangedBetween(db, &headCat, &workCat, zTable, pChanged);
  if( rc!=SQLITE_OK || *pChanged ) return rc;
  if( hasSeparateStaged ){
    if( stagedRc==SQLITE_NOTFOUND ){
      *pChanged = 1;
      return SQLITE_OK;
    }
    if( prollyHashCompare(&stagedSchema, &workSchema)!=0 ){
      *pChanged = 1;
      return SQLITE_OK;
    }
    rc = wsIndexSchemaChangedBetween(db, &stagedCat, &workCat, zTable,
                                     pChanged);
  }
  return rc;
}

static int wsEnsureEmptyStagedTable(
  sqlite3 *db,
  const char *zTable,
  struct TableEntry **paStaged,
  int *pnStaged
){
  ProllyHash workCat, composedRoot;
  struct TableEntry *aWork = 0;
  struct TableEntry *pWork;
  struct TableEntry *pWorkMaster;
  struct TableEntry *pStagedMaster;
  SchemaEntry *aWorkSchema = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  const char *azTouched[1];
  Pgno offset = 0;
  int nWork = 0, nWorkSchema = 0, nBefore, i, rc;

  if( !cs || !pCache ) return SQLITE_ERROR;
  rc = doltliteFlushCatalogToHash(db, &workCat);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteLoadCatalog(db, &workCat, &aWork, &nWork, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = loadSchemaFromCatalog(db, cs, pCache, &workCat, &aWorkSchema, &nWorkSchema);
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(aWork, nWork);
    return rc;
  }
  pWork = doltliteFindTableByName(aWork, nWork, zTable);
  if( !pWork ){
    freeSchemaEntries(aWorkSchema, nWorkSchema);
    doltliteFreeCatalog(aWork, nWork);
    return SQLITE_NOTFOUND;
  }
  rc = doltliteDisjoinCatalogEntries(db, aWork, nWork, *paStaged, *pnStaged,
                                     &offset);
  nBefore = *pnStaged;
  if( rc==SQLITE_OK ) rc = wsCloneEmptyEntry(paStaged, pnStaged, pWork);
  if( rc==SQLITE_OK ){
    rc = addAppendIndexEntriesOfTable(0, paStaged, pnStaged,
                                      aWork, nWork, aWorkSchema, nWorkSchema,
                                      zTable);
  }
  for(i=nBefore+1; i<*pnStaged; i++) wsEmptyEntryRoot(&(*paStaged)[i]);
  if( rc==SQLITE_OK ){
    doltliteAlignStagedEntriesToWorking(aWork, nWork, *paStaged, *pnStaged);
    doltliteRenumberStaleStagedEntries(*paStaged, *pnStaged, aWork, nWork);
    pWorkMaster = doltliteFindTableByNumber(aWork, nWork, 1);
    pStagedMaster = doltliteFindTableByNumber(*paStaged, *pnStaged, 1);
    if( !pWorkMaster ){
      rc = SQLITE_CORRUPT;
    }else{
      azTouched[0] = zTable;
      rc = doltliteBuildNamedStageMasterRoot(
          db, &pWorkMaster->root, pWorkMaster->flags,
          pStagedMaster ? &pStagedMaster->root : 0,
          pStagedMaster ? pStagedMaster->flags : 0,
          azTouched, 1, *paStaged, *pnStaged, 0, &composedRoot, 0);
      if( rc==SQLITE_OK && pStagedMaster ){
        pStagedMaster->root = composedRoot;
        pStagedMaster->schemaHash = pWorkMaster->schemaHash;
        pStagedMaster->flags = pWorkMaster->flags;
      }else if( rc==SQLITE_OK ){
        struct TableEntry composed = *pWorkMaster;
        composed.zName = 0;
        composed.root = composedRoot;
        rc = wsCloneEmptyEntry(paStaged, pnStaged, &composed);
        if( rc==SQLITE_OK ){
          (*paStaged)[*pnStaged-1].root = composedRoot;
        }
      }
    }
  }
  freeSchemaEntries(aWorkSchema, nWorkSchema);
  doltliteFreeCatalog(aWork, nWork);
  return rc;
}

static int wsProjectRecord(
  const u8 *pRec, int nRec, int nKeep,
  u8 **ppOut, int *pnOut
){
  DoltliteRecordInfo ri;
  DoltliteSerialValue *aMem = 0;
  int i;
  int rc;

  *ppOut = 0;
  *pnOut = 0;
  if( !pRec || nRec<=0 || nKeep<=0 ) return SQLITE_OK;
  doltliteRecordInfoInit(&ri);
  rc = doltliteParseRecordStrict(pRec, nRec, &ri);
  if( rc!=SQLITE_OK ){
    doltliteRecordInfoClear(&ri);
    return rc;
  }
  if( ri.nField<=nKeep ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_OK;
  }
  aMem = sqlite3_malloc(nKeep * (int)sizeof(DoltliteSerialValue));
  if( !aMem ){
    doltliteRecordInfoClear(&ri);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nKeep; i++){
    rc = doltliteSerialValueFromField(pRec, nRec, &ri, i, &aMem[i]);
    if( rc!=SQLITE_OK ){
      sqlite3_free(aMem);
      doltliteRecordInfoClear(&ri);
      return rc;
    }
  }
  *ppOut = doltliteBuildRecord(aMem, nKeep, pnOut);
  sqlite3_free(aMem);
  doltliteRecordInfoClear(&ri);
  if( !*ppOut ) return SQLITE_NOMEM;
  return SQLITE_OK;
}

static int wsUniqueConstraintError(WorkspaceVtab *p, Index *pIdx){
  sqlite3_str *pMsg = sqlite3_str_new(p->db);
  int i, rc;
  sqlite3_str_appendall(pMsg, "UNIQUE constraint failed: ");
  if( pIdx->aColExpr ){
    sqlite3_str_appendf(pMsg, "index '%q'", pIdx->zName);
  }else{
    for(i=0; i<pIdx->nKeyCol; i++){
      int col = pIdx->aiColumn[i];
      assert( col>=0 );
      sqlite3_str_appendf(pMsg, "%s%s.%s", i ? ", " : "",
          pIdx->pTable->zName, pIdx->pTable->aCol[col].zCnName);
    }
  }
  rc = sqlite3_str_errcode(pMsg);
  sqlite3_free(p->base.zErrMsg);
  p->base.zErrMsg = sqlite3_str_finish(pMsg);
  return rc==SQLITE_OK ? SQLITE_CONSTRAINT_UNIQUE : rc;
}

typedef struct WorkspaceIndexEdits WorkspaceIndexEdits;
struct WorkspaceIndexEdits {
  Index *pIdx;
  struct TableEntry *pEntry;
  ProllyMutMap mm;
};

/* Apply every queued change of one table to the staged catalog: one edit
** map per tree, flushed once. Unique indexes are checked after all of the
** statement's old entries are gone, so rows may trade values. */
static int wsApplyChangesToStaged(
  WorkspaceVtab *p, WorkspaceChange *aChange, int nChange
){
  sqlite3 *db = p->db;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash headHash, headCat, stagedCat, newCat;
  struct TableEntry *aTables = 0;
  int nTables = 0;
  struct TableEntry *pData;
  Table *pTab;
  Index *pIdx;
  SchemaEntry *aStagedSchema = 0;
  int nStagedSchema = 0;
  WorkspaceIndexEdits *aIdx = 0;
  int nIdx = 0;
  ProllyMutMap mm;
  ProllyMutator mut;
  DoltliteSideCols *pSide = &p->applySide;
  u8 *pCatBuf = 0;
  int nCatBuf = 0;
  int mmInit = 0;
  int stagedExisted;
  int anyStaged = 0;
  int nKeep = 0;
  int i, k;
  int rc;

  if( !cs || !pCache ) return SQLITE_ERROR;
  doltliteGetSessionHead(db, &headHash);
  if( prollyHashIsEmpty(&headHash) ) return SQLITE_ERROR;
  rc = doltliteCommitCatalogHash(db, &headHash, &headCat);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &stagedCat);
  if( prollyHashIsEmpty(&stagedCat) ) stagedCat = headCat;

  rc = doltliteLoadCatalog(db, &stagedCat, &aTables, &nTables, 0);
  if( rc!=SQLITE_OK ) return rc;
  for(k=0; k<nChange; k++){
    if( aChange[k].pVtab==p && !aChange[k].discard && aChange[k].staged ){
      anyStaged = 1;
    }
  }
  pData = doltliteFindTableByName(aTables, nTables, p->zTableName);
  stagedExisted = pData!=0;
  if( !pData && anyStaged ){
    rc = wsEnsureEmptyStagedTable(db, p->zTableName, &aTables, &nTables);
    if( rc!=SQLITE_OK ) goto apply_done;
    pData = doltliteFindTableByName(aTables, nTables, p->zTableName);
  }
  if( !pData ){
    rc = SQLITE_NOTFOUND;
    goto apply_done;
  }
  if( anyStaged && stagedExisted ){
    rc = doltliteSideColsLoad(db, &stagedCat, &pData->schemaHash,
                              p->zTableName, &p->cols, 1, pSide);
    if( rc!=SQLITE_OK ) goto apply_done;
    if( pSide->valid ) nKeep = wsRecordFieldCount(&pSide->ci);
  }

  pTab = sqlite3FindTable(db, p->zTableName, "main");
  if( stagedExisted && pTab && pTab->pIndex ){
    rc = loadSchemaFromCatalog(db, cs, pCache, &stagedCat,
                               &aStagedSchema, &nStagedSchema);
    if( rc!=SQLITE_OK ) goto apply_done;
  }
  for(pIdx=pTab ? pTab->pIndex : 0; pIdx; pIdx=pIdx->pNext) nIdx++;
  if( nIdx>0 ){
    aIdx = sqlite3_malloc64(sizeof(*aIdx)*(sqlite3_uint64)nIdx);
    if( !aIdx ){
      rc = SQLITE_NOMEM;
      goto apply_done;
    }
    nIdx = 0;
  }
  for(pIdx=pTab ? pTab->pIndex : 0; pIdx && rc==SQLITE_OK; pIdx=pIdx->pNext){
    struct TableEntry *pEntry;
    Pgno iIdxRoot;
    /* WITHOUT ROWID PK is the table tree, not a secondary index. Rowid-table PK is. */
    if( pIdx->idxType==SQLITE_IDXTYPE_PRIMARYKEY && !HasRowid(pTab) ) continue;
    iIdxRoot = stagedExisted
        ? wsFindStagedIndexRootpage(aStagedSchema, nStagedSchema,
                                    p->zTableName, pIdx->zName)
        : pIdx->tnum;
    pEntry = iIdxRoot ? doltliteFindTableByNumber(aTables, nTables, iIdxRoot) : 0;
    if( !pEntry ) continue;
    rc = prollyMutMapInit(&aIdx[nIdx].mm, 0);
    if( rc==SQLITE_OK ){
      aIdx[nIdx].pIdx = pIdx;
      aIdx[nIdx].pEntry = pEntry;
      nIdx++;
    }
  }
  if( rc==SQLITE_OK ){
    rc = prollyMutMapInit(&mm, (pData->flags & PROLLY_NODE_INTKEY) ? 1 : 0);
    mmInit = rc==SQLITE_OK;
  }

  for(k=0; k<nChange && rc==SQLITE_OK; k++){
    WorkspaceRow *r;
    const u8 *pHeadVal, *pWorkVal, *pSrc, *pTgt;
    int nHeadVal, nWorkVal, nSrc, nTgt;
    int makeStaged;
    u8 *pProj = 0;
    int nProj = 0;
    if( aChange[k].pVtab!=p || aChange[k].discard ) continue;
    r = &aChange[k].pRows->a[aChange[k].iRow];
    makeStaged = aChange[k].staged;
    assert( makeStaged==0 || makeStaged==1 );
    pHeadVal = (r->diffType==PROLLY_DIFF_ADD)    ? 0 : r->pOldVal;
    nHeadVal = (r->diffType==PROLLY_DIFF_ADD)    ? 0 : r->nOldVal;
    pWorkVal = (r->diffType==PROLLY_DIFF_DELETE) ? 0 : r->pNewVal;
    nWorkVal = (r->diffType==PROLLY_DIFF_DELETE) ? 0 : r->nNewVal;
    pSrc = makeStaged ? pHeadVal : pWorkVal;
    nSrc = makeStaged ? nHeadVal : nWorkVal;
    pTgt = makeStaged ? pWorkVal : pHeadVal;
    nTgt = makeStaged ? nWorkVal : nHeadVal;

    if( pTgt && makeStaged && nKeep>0 ){
      rc = wsProjectRecord(pTgt, nTgt, nKeep, &pProj, &nProj);
      if( rc==SQLITE_OK && pProj ){
        pTgt = pProj;
        nTgt = nProj;
      }
    }
    if( rc==SQLITE_OK && pTgt ){
      /* The table stores an empty value when every column is in the key.
      ** The index update keeps the record rebuilt for display. */
      int storeEmpty = (pProj==0) && (
          (makeStaged && r->newEmpty) || (!makeStaged && r->oldEmpty));
      rc = prollyMutMapInsert(&mm, r->pKey, r->nKey, r->intKey,
                              pTgt, storeEmpty ? 0 : nTgt);
    }else if( rc==SQLITE_OK ){
      rc = prollyMutMapDelete(&mm, r->pKey, r->nKey, r->intKey);
    }
    for(i=0; i<nIdx && rc==SQLITE_OK; i++){
      rc = doltliteIndexAccumRowDelta(db, aIdx[i].pIdx, &aIdx[i].mm,
          pTab->iPKey, r->intKey, pSrc, nSrc, pTgt, nTgt);
    }
    sqlite3_free(pProj);
  }

  if( rc==SQLITE_OK && !prollyMutMapIsEmpty(&mm) ){
    memset(&mut, 0, sizeof(mut));
    mut.pStore = cs;
    mut.pCache = pCache;
    mut.oldRoot = pData->root;
    mut.pEdits = &mm;
    mut.flags = pData->flags;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) pData->root = mut.newRoot;
  }
  for(i=0; i<nIdx && rc==SQLITE_OK; i++){
    rc = doltliteIndexFlushDelta(db, cs, pCache, &aIdx[i].pEntry->root,
        aIdx[i].pEntry->flags, aIdx[i].pIdx, &aIdx[i].mm, 1);
    if( rc==SQLITE_CONSTRAINT_UNIQUE ){
      rc = wsUniqueConstraintError(p, aIdx[i].pIdx);
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSerializeCatalogEntries(db, aTables, nTables,
                                         &pCatBuf, &nCatBuf);
  }
  if( rc==SQLITE_OK ) rc = chunkStorePut(cs, pCatBuf, nCatBuf, &newCat);
  sqlite3_free(pCatBuf);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionStaged(db, &newCat);

apply_done:
  if( mmInit ) prollyMutMapFree(&mm);
  for(i=0; i<nIdx; i++) prollyMutMapFree(&aIdx[i].mm);
  sqlite3_free(aIdx);
  freeSchemaEntries(aStagedSchema, nStagedSchema);
  doltliteFreeCatalog(aTables, nTables);
  return rc;
}

static int wsDiscardRow(WorkspaceVtab *p, WorkspaceRow *r, Table *pTab);

typedef struct WsFkViolation WsFkViolation;
struct WsFkViolation {
  char *zKey;
  i64 n;
};

typedef struct WsFkSnapshot WsFkSnapshot;
struct WsFkSnapshot {
  WsFkViolation *aImm;
  int nImm;
  int nImmAlloc;
  i64 nImmTotal;
  i64 nDefTotal;
  i64 nDefImmTotal;
};

static void wsFkSnapshotFree(WsFkSnapshot *pSnap){
  int i;
  if( !pSnap ) return;
  for(i=0; i<pSnap->nImm; i++){
    sqlite3_free(pSnap->aImm[i].zKey);
  }
  sqlite3_free(pSnap->aImm);
  memset(pSnap, 0, sizeof(*pSnap));
}

static int wsFkSnapshotAddImm(WsFkSnapshot *pSnap, char *zKey){
  int i;
  if( !zKey ) return SQLITE_NOMEM;
  for(i=0; i<pSnap->nImm; i++){
    if( strcmp(pSnap->aImm[i].zKey, zKey)==0 ){
      pSnap->aImm[i].n++;
      sqlite3_free(zKey);
      return SQLITE_OK;
    }
  }
  if( pSnap->nImm>=pSnap->nImmAlloc ){
    int nNew = pSnap->nImmAlloc ? pSnap->nImmAlloc*2 : 8;
    WsFkViolation *aNew = sqlite3_realloc64(
        pSnap->aImm, sizeof(*aNew)*(sqlite3_uint64)nNew);
    if( !aNew ){
      sqlite3_free(zKey);
      return SQLITE_NOMEM;
    }
    pSnap->aImm = aNew;
    pSnap->nImmAlloc = nNew;
  }
  pSnap->aImm[pSnap->nImm].zKey = zKey;
  pSnap->aImm[pSnap->nImm].n = 1;
  pSnap->nImm++;
  return SQLITE_OK;
}

static int wsFkAppendCheckTable(Table ***pap, int *pn, Table *pTab){
  Table **aNew;
  int i;
  for(i=0; i<*pn; i++){
    if( (*pap)[i]==pTab ) return SQLITE_OK;
  }
  aNew = sqlite3_realloc64(*pap, sizeof(*aNew)*(sqlite3_uint64)(*pn + 1));
  if( !aNew ) return SQLITE_NOMEM;
  *pap = aNew;
  (*pap)[(*pn)++] = pTab;
  return SQLITE_OK;
}

static int wsFkSnapshotCollect(
  sqlite3 *db,
  Table *pTab,
  int bStopOnImm,
  WsFkSnapshot *pSnap,
  char **pzErr
){
  Table **apTables = 0;
  int nTables = 0;
  FKey *pFk;
  DoltliteAuthShield shield;
  int i, rc = SQLITE_OK;

  memset(pSnap, 0, sizeof(*pSnap));
  if( pTab->u.tab.pFKey ){
    rc = wsFkAppendCheckTable(&apTables, &nTables, pTab);
  }
  for(pFk=sqlite3FkReferences(pTab); rc==SQLITE_OK && pFk; pFk=pFk->pNextTo){
    if( pFk->pFrom && IsOrdinaryTable(pFk->pFrom) ){
      rc = wsFkAppendCheckTable(&apTables, &nTables, pFk->pFrom);
    }
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(apTables);
    return rc;
  }

  doltliteAuthShieldEnter(db, &shield);
  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    Table *pChild = apTables[i];
    sqlite3_stmt *pStmt = 0;
    char *zPragma = sqlite3_mprintf(
        "PRAGMA main.foreign_key_check(\"%w\")", pChild->zName);
    if( !zPragma ){
      rc = SQLITE_NOMEM;
      break;
    }
    rc = sqlite3_prepare_v2(db, zPragma, -1, &pStmt, 0);
    sqlite3_free(zPragma);
    if( rc!=SQLITE_OK ){
      if( pzErr ){
        sqlite3_free(*pzErr);
        *pzErr = sqlite3_mprintf("%s", sqlite3_errmsg(db));
        if( !*pzErr ) rc = SQLITE_NOMEM;
      }
      break;
    }
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      i64 fkid = sqlite3_column_int64(pStmt, 3);
      i64 idx;
      for(idx=0, pFk=pChild->u.tab.pFKey; pFk && idx<fkid;
          idx++, pFk=pFk->pNextFrom){}
      if( !pFk ) continue;
      if( pChild!=pTab
       && (!pFk->zTo || sqlite3_stricmp(pFk->zTo, pTab->zName)!=0) ){
        continue;
      }
      if( pFk->isDeferred ){
        pSnap->nDefTotal++;
      }else if( (db->flags & SQLITE_DeferFKs)!=0 ){
        pSnap->nDefImmTotal++;
      }else{
        char *zKey;
        pSnap->nImmTotal++;
        if( bStopOnImm ){
          rc = SQLITE_DONE;
          break;
        }
        if( sqlite3_column_type(pStmt, 1)!=SQLITE_NULL ){
          zKey = sqlite3_mprintf("%s\x1fr%lld\x1f%lld",
              pChild->zName, sqlite3_column_int64(pStmt, 1), fkid);
        }else{
          zKey = sqlite3_mprintf("%s\x1fn\x1f%lld", pChild->zName, fkid);
        }
        rc = wsFkSnapshotAddImm(pSnap, zKey);
        if( rc!=SQLITE_OK ) break;
      }
    }
    sqlite3_finalize(pStmt);
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
    else if( rc==SQLITE_ROW ) rc = SQLITE_ERROR;
    if( rc==SQLITE_OK && bStopOnImm && pSnap->nImmTotal>0 ) break;
  }
  doltliteAuthShieldLeave(&shield);
  sqlite3_free(apTables);
  if( rc!=SQLITE_OK ) wsFkSnapshotFree(pSnap);
  return rc;
}

static int wsFkImmediateAdded(
  const WsFkSnapshot *pBefore,
  const WsFkSnapshot *pAfter
){
  int i, j;
  if( pBefore->nImmTotal==0 ) return pAfter->nImmTotal>0;
  for(i=0; i<pAfter->nImm; i++){
    i64 nPrior = 0;
    for(j=0; j<pBefore->nImm; j++){
      if( strcmp(pAfter->aImm[i].zKey, pBefore->aImm[j].zKey)==0 ){
        nPrior = pBefore->aImm[j].n;
        break;
      }
    }
    if( pAfter->aImm[i].n > nPrior ) return 1;
  }
  return 0;
}

static int wsFkUpdateMayTouchParentKey(Table *pTab, const FKey *pFk){
  if( HasRowid(pTab) && pTab->iPKey>=0 && pFk->nCol==1 ){
    const char *zCol = pFk->aCol[0].zCol;
    if( !zCol || sqlite3_stricmp(zCol, pTab->aCol[pTab->iPKey].zCnName)==0 ){
      return 0;
    }
  }
  return 1;
}

static void wsBatchSqlFkActionFlags(
  Table *pTab,
  WorkspaceVtab *p,
  WorkspaceChange *aChange,
  int nChange,
  int *pbSqlDelete,
  int *pbSqlUpdate
){
  int hasAdd = 0, hasMod = 0, k;
  FKey *pFk;
  *pbSqlDelete = 0;
  *pbSqlUpdate = 0;
  for(k=0; k<nChange; k++){
    WorkspaceRow *r;
    if( aChange[k].pVtab!=p || !aChange[k].discard ) continue;
    r = &aChange[k].pRows->a[aChange[k].iRow];
    if( r->diffType==PROLLY_DIFF_ADD ) hasAdd = 1;
    else if( r->diffType==PROLLY_DIFF_MODIFY ) hasMod = 1;
  }
  for(pFk=sqlite3FkReferences(pTab); pFk; pFk=pFk->pNextTo){
    if( hasAdd && pFk->aAction[0]!=OE_None ) *pbSqlDelete = 1;
    if( hasMod && pFk->aAction[1]!=OE_None
     && wsFkUpdateMayTouchParentKey(pTab, pFk) ){
      *pbSqlUpdate = 1;
    }
  }
}

/* Restore the staged (or HEAD) value of every row the statement discards
** from one table, writing the working trees once. */
static int wsApplyDiscards(
  WorkspaceVtab *p, WorkspaceChange *aChange, int nChange
){
  static const u8 zEmpty = 0;
  sqlite3 *db = p->db;
  Table *pTab = sqlite3FindTable(db, p->zTableName, "main");
  int bCheckFk = 0;
  int bSqlDelete = 0;
  int bSqlUpdate = 0;
  DoltliteRawRow *aRow = 0;
  Index *pUniqueViolation = 0;
  WsFkSnapshot fkBefore;
  WsFkSnapshot fkAfter;
  int nRow = 0;
  int k, rc = SQLITE_OK;

  memset(&fkBefore, 0, sizeof(fkBefore));
  memset(&fkAfter, 0, sizeof(fkAfter));
  if( pTab && IsOrdinaryTable(pTab)
   && (db->flags & SQLITE_ForeignKeys)
   && (pTab->u.tab.pFKey || sqlite3FkReferences(pTab)) ){
    bCheckFk = 1;
    wsBatchSqlFkActionFlags(pTab, p, aChange, nChange,
                            &bSqlDelete, &bSqlUpdate);
  }

  /* Execute SQL DML for rows whose parent keys trigger ON DELETE / ON UPDATE
  ** FK actions (CASCADE, SET NULL, SET DEFAULT, RESTRICT). */
  if( bSqlDelete ){
    for(k=0; k<nChange && rc==SQLITE_OK; k++){
      WorkspaceRow *r;
      if( aChange[k].pVtab!=p || !aChange[k].discard ) continue;
      r = &aChange[k].pRows->a[aChange[k].iRow];
      if( r->diffType==PROLLY_DIFF_ADD ){
        rc = wsDiscardRow(p, r, pTab);
      }
    }
  }
  if( bSqlUpdate && rc==SQLITE_OK ){
    for(k=0; k<nChange && rc==SQLITE_OK; k++){
      WorkspaceRow *r;
      if( aChange[k].pVtab!=p || !aChange[k].discard ) continue;
      r = &aChange[k].pRows->a[aChange[k].iRow];
      if( r->diffType==PROLLY_DIFF_MODIFY ){
        rc = wsDiscardRow(p, r, pTab);
      }
    }
  }
  if( rc!=SQLITE_OK ) return rc;

  aRow = sqlite3_malloc64(sizeof(*aRow)*(sqlite3_uint64)nChange);
  if( !aRow ) return SQLITE_NOMEM;
  for(k=0; k<nChange; k++){
    WorkspaceRow *r;
    DoltliteRawRow *pRow;
    if( aChange[k].pVtab!=p || !aChange[k].discard ) continue;
    r = &aChange[k].pRows->a[aChange[k].iRow];
    if( (bSqlDelete && r->diffType==PROLLY_DIFF_ADD)
     || (bSqlUpdate && r->diffType==PROLLY_DIFF_MODIFY) ){
      continue;
    }
    pRow = &aRow[nRow++];
    pRow->pKey = r->pKey;
    pRow->nKey = r->nKey;
    pRow->intKey = r->intKey;
    if( r->diffType==PROLLY_DIFF_ADD ){
      pRow->pVal = 0;
      pRow->nVal = 0;
    }else if( r->oldEmpty ){
      pRow->pVal = &zEmpty;
      pRow->nVal = 0;
    }else{
      pRow->pVal = r->pOldVal;
      pRow->nVal = r->nOldVal;
    }
  }
  if( nRow>0 ){
    if( bCheckFk ){
      rc = wsFkSnapshotCollect(db, pTab, 0, &fkBefore, &p->base.zErrMsg);
    }
    if( rc==SQLITE_OK ){
      rc = doltliteApplyRawRowMutations(db, p->zTableName, aRow, nRow,
                                        1, &pUniqueViolation);
      if( rc==SQLITE_CONSTRAINT_UNIQUE && pUniqueViolation ){
        rc = wsUniqueConstraintError(p, pUniqueViolation);
      }
    }
    if( rc==SQLITE_OK && bCheckFk ){
      rc = wsFkSnapshotCollect(db, pTab, fkBefore.nImmTotal==0,
                               &fkAfter, &p->base.zErrMsg);
      if( rc==SQLITE_OK ){
        if( wsFkImmediateAdded(&fkBefore, &fkAfter) ){
          sqlite3_free(p->base.zErrMsg);
          p->base.zErrMsg = sqlite3_mprintf("FOREIGN KEY constraint failed");
          rc = p->base.zErrMsg ? SQLITE_CONSTRAINT_FOREIGNKEY : SQLITE_NOMEM;
        }else{
          i64 dDef = fkAfter.nDefTotal - fkBefore.nDefTotal;
          i64 dDefImm = fkAfter.nDefImmTotal - fkBefore.nDefImmTotal;
          if( dDef!=0 ){
            db->nDeferredCons += dDef;
            if( db->nDeferredCons<0 ) db->nDeferredCons = 0;
          }
          if( dDefImm!=0 ){
            db->nDeferredImmCons += dDefImm;
            if( db->nDeferredImmCons<0 ) db->nDeferredImmCons = 0;
          }
        }
      }
    }
  }
  wsFkSnapshotFree(&fkBefore);
  wsFkSnapshotFree(&fkAfter);
  sqlite3_free(aRow);
  return rc;
}

static WorkspaceChanges *wsStatementChanges(sqlite3 *db){
  Vdbe *pStmt = db->pWorkspaceStatement;
  WorkspaceChanges *pChanges;
  assert( pStmt );
  pChanges = pStmt->pWorkspaceChanges;
  if( !pChanges ){
    pChanges = sqlite3_malloc(sizeof(*pChanges));
    if( !pChanges ) return 0;
    memset(pChanges, 0, sizeof(*pChanges));
    pStmt->pWorkspaceChanges = pChanges;
  }
  return pChanges;
}

/* Row writes cannot change the table's schema, so one check covers every
** row a statement sends to this table. */
static int wsRefuseSchemaChange(WorkspaceVtab *p){
  WorkspaceChanges *pChanges = wsStatementChanges(p->db);
  int schemaChanged = 0;
  int rc;
  if( !pChanges ) return SQLITE_NOMEM;
  if( pChanges->pSchemaChecked==p ) return SQLITE_OK;
  rc = wsTableSchemaChanged(p->db, p->zTableName, &p->cols, &schemaChanged);
  if( rc!=SQLITE_OK ) return rc;
  if( schemaChanged ){
    p->base.zErrMsg = sqlite3_mprintf(
        "dolt_workspace_%s table is not modifiable due to schema change",
        p->zTableName);
    return SQLITE_ERROR;
  }
  pChanges->pSchemaChecked = p;
  return SQLITE_OK;
}

static u32 wsRowSlot(const WorkspaceRow *r, int nSlot){
  u32 h = 2166136261u;
  int i;
  if( r->keyIsIntKey ){
    u64 k = (u64)r->intKey;
    h = (u32)(k ^ (k>>32)) * 2654435761u;
  }else{
    for(i=0; i<r->nKey; i++) h = (h ^ r->pKey[i]) * 16777619u;
  }
  return h & (u32)(nSlot-1);
}

static int wsChangesGrowSlots(WorkspaceChanges *pChanges){
  int nSlot = pChanges->nSlot ? pChanges->nSlot*2 : 64;
  int *aSlot = sqlite3_malloc64((sqlite3_uint64)nSlot*sizeof(int));
  int i;
  if( !aSlot ) return SQLITE_NOMEM;
  memset(aSlot, 0, (size_t)nSlot*sizeof(int));
  for(i=0; i<pChanges->n; i++){
    WorkspaceChange *pChange = &pChanges->a[i];
    u32 iSlot = wsRowSlot(&pChange->pRows->a[pChange->iRow], nSlot);
    while( aSlot[iSlot] ) iSlot = (iSlot+1) & (u32)(nSlot-1);
    aSlot[iSlot] = i+1;
  }
  sqlite3_free(pChanges->aSlot);
  pChanges->aSlot = aSlot;
  pChanges->nSlot = nSlot;
  return SQLITE_OK;
}

static int wsQueueChange(
  WorkspaceVtab *p, WorkspaceRows *pRows, WorkspaceRow *r,
  int staged, int discard
){
  WorkspaceChanges *pChanges = wsStatementChanges(p->db);
  WorkspaceChange *pChange;
  u32 iSlot;
  int i;
  if( !pChanges ) return SQLITE_NOMEM;
  if( (pChanges->n+1)*2>pChanges->nSlot ){
    int rc = wsChangesGrowSlots(pChanges);
    if( rc!=SQLITE_OK ) return rc;
  }
  iSlot = wsRowSlot(r, pChanges->nSlot);
  for(; pChanges->aSlot[iSlot]; iSlot = (iSlot+1) & (u32)(pChanges->nSlot-1)){
    WorkspaceRow *pOld;
    pChange = &pChanges->a[pChanges->aSlot[iSlot]-1];
    pOld = &pChange->pRows->a[pChange->iRow];
    if( r->keyIsIntKey!=pOld->keyIsIntKey ) continue;
    if( r->keyIsIntKey ? r->intKey!=pOld->intKey
        : r->nKey!=pOld->nKey || memcmp(r->pKey,pOld->pKey,r->nKey)!=0 ){
      continue;
    }
    if( sqlite3_stricmp(pChange->pVtab->zTableName,p->zTableName)!=0 ) continue;
    break;
  }
  if( pChanges->aSlot[iSlot]==0 ){
    if( pChanges->n==pChanges->nAlloc ){
      int nAlloc = pChanges->nAlloc ? pChanges->nAlloc*2 : 8;
      WorkspaceChange *a = sqlite3_realloc64(pChanges->a,
          (sqlite3_uint64)nAlloc*sizeof(*a));
      if( !a ) return SQLITE_NOMEM;
      pChanges->a = a;
      pChanges->nAlloc = nAlloc;
    }
    i = pChanges->n++;
    pChanges->aSlot[iSlot] = i+1;
  }else{
    i = pChanges->aSlot[iSlot]-1;
    wsRowsRelease(pChanges->a[i].pRows);
  }
  pChange = &pChanges->a[i];
  pChange->pVtab = p;
  pChange->pRows = pRows;
  pChange->iRow = (int)(r-pRows->a);
  pChange->staged = staged;
  pChange->discard = (u8)discard;
  pRows->nRef++;
  return SQLITE_OK;
}

void doltliteWorkspaceFinishStatement(Vdbe *pStmt){
  WorkspaceChanges *pChanges = pStmt->pWorkspaceChanges;
  ProllyHash stagedHash;
  int i, j, rc = SQLITE_OK;
  if( pStmt->rc==SQLITE_OK ){
    doltliteGetSessionStaged(pStmt->db, &stagedHash);
    for(i=0; i<pChanges->n && rc==SQLITE_OK; i++){
      WorkspaceVtab *pVtab = pChanges->a[i].pVtab;
      int discard = pChanges->a[i].discard;
      for(j=0; j<i; j++){
        if( pChanges->a[j].pVtab==pVtab && pChanges->a[j].discard==discard ){
          break;
        }
      }
      if( j<i ) continue;
      rc = discard
          ? wsApplyDiscards(pVtab, &pChanges->a[i], pChanges->n-i)
          : wsApplyChangesToStaged(pVtab, &pChanges->a[i], pChanges->n-i);
      if( rc!=SQLITE_OK ) sqlite3VtabImportErrmsg(pStmt, &pVtab->base);
    }
    if( rc!=SQLITE_OK ){
      doltliteSetSessionStaged(pStmt->db, &stagedHash);
      pStmt->rc = rc;
      pStmt->errorAction = OE_Abort;
    }
  }
  for(i=0; i<pChanges->n; i++) wsRowsRelease(pChanges->a[i].pRows);
  sqlite3_free(pChanges->a);
  sqlite3_free(pChanges->aSlot);
  sqlite3_free(pChanges);
  pStmt->pWorkspaceChanges = 0;
}


static int wsBindDiscardDefault(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  int iParam,
  Table *pTab,
  int iCol
){
  Column *pCol;
  Expr *pDflt;
  sqlite3_value *pVal = 0;
  int rc;

  if( !pTab || iCol<0 || iCol>=pTab->nCol ){
    return sqlite3_bind_null(pStmt, iParam);
  }
  pCol = &pTab->aCol[iCol];
  if( !pCol->iDflt || (pCol->colFlags & COLFLAG_GENERATED)!=0 ){
    return sqlite3_bind_null(pStmt, iParam);
  }
  pDflt = sqlite3ColumnExpr(pTab, pCol);
  if( !pDflt ){
    return sqlite3_bind_null(pStmt, iParam);
  }
  rc = sqlite3ValueFromExpr(db, pDflt, ENC(db), pCol->affinity, &pVal);
  if( rc!=SQLITE_OK ){
    sqlite3ValueFree(pVal);
    return rc;
  }
  if( !pVal ){
    return sqlite3_bind_null(pStmt, iParam);
  }
#ifndef SQLITE_OMIT_FLOATING_POINT
  if( pCol->affinity==SQLITE_AFF_REAL
   && sqlite3_value_type(pVal)==SQLITE_INTEGER ){
    rc = sqlite3_bind_double(pStmt, iParam, sqlite3_value_double(pVal));
  }else
#endif
  {
    rc = sqlite3_bind_value(pStmt, iParam, pVal);
  }
  sqlite3ValueFree(pVal);
  return rc;
}

static int wsBindDiscardColumn(
  sqlite3 *db,
  sqlite3_stmt *pStmt, int iParam,
  Table *pTab,
  const DoltliteColInfo *pCols, int iCol,
  const u8 *pRec, int nRec, const DoltliteRecordInfo *pInfo,
  i64 intKey
){
  DoltliteSerialValue v;
  int iField;
  int rc;
  if( iCol==pCols->iPkCol ){
    return sqlite3_bind_int64(pStmt, iParam, intKey);
  }
  /* Short records omit trailing columns added with ALTER TABLE ADD COLUMN. */
  iField = pCols->aColToRec ? pCols->aColToRec[iCol] : iCol;
  if( iField<0 || !pInfo || iField>=pInfo->nField ){
    return wsBindDiscardDefault(db, pStmt, iParam, pTab, iCol);
  }
  rc = doltliteSerialValueFromField(pRec, nRec, pInfo, iField, &v);
  if( rc!=SQLITE_OK ) return rc;
  switch( v.eType ){
    case SQLITE_NULL: return sqlite3_bind_null(pStmt, iParam);
    case SQLITE_INTEGER: return sqlite3_bind_int64(pStmt, iParam, v.i);
    case SQLITE_FLOAT: return sqlite3_bind_double(pStmt, iParam, v.r);
    case SQLITE_TEXT:
      return sqlite3_bind_text(pStmt, iParam, v.p, v.n, SQLITE_TRANSIENT);
    default:
      return sqlite3_bind_blob(pStmt, iParam, v.p, v.n, SQLITE_TRANSIENT);
  }
}

static int wsDiscardRow(WorkspaceVtab *p, WorkspaceRow *r, Table *pTab){
  sqlite3 *db = p->db;
  const DoltliteColInfo *pCols = &p->cols;
  sqlite3_str *pSql;
  sqlite3_stmt *pStmt = 0;
  DoltliteRecordInfo info = {0};
  DoltliteAuthShield shield;
  const u8 *pRec;
  const char *zRowid = 0;
  const char *zSavedRowid = db->zInternalRowid;
  Table *pSavedRowidTable = db->pInternalRowidTable;
  char *zHiddenRowid = 0;
  char *zSql;
  int nRec, i, nCol = 0, rc;
  u32 savedDmlFlags = db->mDbFlags & (DBFLAG_InternalDml|DBFLAG_CanonicalInternalDml);
  i64 nChange = db->nChange;
  i64 nTotalChange = db->nTotalChange;
  i64 lastRowid = db->lastRowid;

  if( HasRowid(pTab) ){
    zRowid = pTab->iPKey>=0 ? pTab->aCol[pTab->iPKey].zCnName
                           : sqlite3RowidAlias(pTab);
    if( !zRowid ){
      i = 0;
      do {
        sqlite3_free(zHiddenRowid);
        zHiddenRowid = sqlite3_mprintf("dolt_workspace_rowid_%d", i++);
        if( !zHiddenRowid ) return SQLITE_NOMEM;
      } while( sqlite3ColumnIndex(pTab, zHiddenRowid)>=0 );
      zRowid = zHiddenRowid;
    }
  }
  pRec = r->diffType==PROLLY_DIFF_ADD ? r->pNewVal : r->pOldVal;
  nRec = r->diffType==PROLLY_DIFF_ADD ? r->nNewVal : r->nOldVal;
  rc = doltliteParseRecordStrict(pRec, nRec, &info);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zHiddenRowid);
    return rc;
  }
  pSql = sqlite3_str_new(db);
  if( r->diffType==PROLLY_DIFF_DELETE ){
    sqlite3_str_appendf(pSql, "INSERT OR ABORT INTO main.\"%w\"(", p->zTableName);
    if( zRowid && pTab->iPKey<0 ){
      sqlite3_str_appendf(pSql, "\"%w\",", zRowid);
    }
    for(i=0; i<pCols->nCol; i++){
      if( pCols->aGenerated[i]!=DOLTLITE_GEN_NONE ) continue;
      sqlite3_str_appendf(pSql, "%s\"%w\"", nCol++ ? "," : "", pCols->azName[i]);
    }
    sqlite3_str_appendall(pSql, ") VALUES (");
    if( zRowid && pTab->iPKey<0 ){
      sqlite3_str_appendf(pSql, "?%d,", pCols->nCol+1);
    }
    nCol = 0;
    for(i=0; i<pCols->nCol; i++){
      if( pCols->aGenerated[i]!=DOLTLITE_GEN_NONE ) continue;
      sqlite3_str_appendf(pSql, "%s?%d", nCol++ ? "," : "", i+1);
    }
    sqlite3_str_appendchar(pSql, 1, ')');
  }else{
    if( r->diffType==PROLLY_DIFF_ADD ){
      sqlite3_str_appendf(pSql, "DELETE FROM main.\"%w\"", p->zTableName);
    }else{
      sqlite3_str_appendf(pSql, "UPDATE OR ABORT main.\"%w\" SET ", p->zTableName);
      for(i=0; i<pCols->nCol; i++){
        if( pCols->aGenerated[i]!=DOLTLITE_GEN_NONE ) continue;
        sqlite3_str_appendf(pSql, "%s\"%w\"=?%d",
            nCol++ ? "," : "", pCols->azName[i], i+1);
      }
    }
    sqlite3_str_appendall(pSql, " WHERE ");
    if( zRowid ){
      sqlite3_str_appendf(pSql, "\"%w\"=?%d", zRowid, pCols->nCol+1);
    }else{
      Index *pPk = sqlite3PrimaryKeyIndex(pTab);
      for(i=0; i<pPk->nKeyCol; i++){
        int col = pPk->aiColumn[i];
        const char *zColl = pPk->azColl ? pPk->azColl[i] : 0;
        if( zColl && zColl[0] ){
          sqlite3_str_appendf(pSql, "%s\"%w\" COLLATE \"%w\" IS ?%d",
              i ? " AND " : "", pCols->azName[col], zColl, col+1);
        }else{
          sqlite3_str_appendf(pSql, "%s\"%w\" IS ?%d",
              i ? " AND " : "", pCols->azName[col], col+1);
        }
      }
    }
  }
  zSql = sqlite3_str_finish(pSql);
  if( !zSql ){
    doltliteRecordInfoClear(&info);
    sqlite3_free(zHiddenRowid);
    return SQLITE_NOMEM;
  }

  /* Discards must enforce constraints without firing user triggers or row hooks. */
  db->mDbFlags |= DBFLAG_InternalDml | DBFLAG_CanonicalInternalDml;
  db->pInternalRowidTable = pTab;
  db->zInternalRowid = zHiddenRowid;
  doltliteAuthShieldEnter(db, &shield);
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  for(i=0; i<pCols->nCol && rc==SQLITE_OK; i++){
    if( pCols->aGenerated[i]!=DOLTLITE_GEN_NONE ) continue;
    if( sqlite3_bind_parameter_name(pStmt, i+1)==0 ) continue;
    rc = wsBindDiscardColumn(db, pStmt, i+1, pTab, pCols, i,
                             pRec, nRec, &info, r->intKey);
  }
  if( rc==SQLITE_OK && zRowid
   && (r->diffType!=PROLLY_DIFF_DELETE || pTab->iPKey<0) ){
    rc = sqlite3_bind_int64(pStmt, pCols->nCol+1, r->intKey);
  }
  if( rc==SQLITE_OK ) rc = sqlite3_step(pStmt);
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  if( rc!=SQLITE_OK ){
    if( (rc&0xff)==SQLITE_CONSTRAINT ) rc = sqlite3_extended_errcode(db);
    sqlite3_free(p->base.zErrMsg);
    p->base.zErrMsg = sqlite3_mprintf("%s", sqlite3_errmsg(db));
    if( !p->base.zErrMsg ) rc = SQLITE_NOMEM;
  }
  sqlite3_finalize(pStmt);
  doltliteAuthShieldLeave(&shield);
  db->pInternalRowidTable = pSavedRowidTable;
  db->zInternalRowid = zSavedRowid;
  sqlite3_free(zHiddenRowid);
  db->mDbFlags = (db->mDbFlags & ~(DBFLAG_InternalDml|DBFLAG_CanonicalInternalDml))
               | savedDmlFlags;
  db->nChange = nChange;
  db->nTotalChange = nTotalChange;
  db->lastRowid = lastRowid;
  sqlite3_free(zSql);
  doltliteRecordInfoClear(&info);
  return rc;
}

static int wsValidateUpdate(WorkspaceVtab *p, WorkspaceRows *pRows,
                            WorkspaceRow *r, sqlite3_value **argv){
  sqlite3_context ctx;
  sqlite3_value *pOld;
  int i, rc = SQLITE_OK;
  if( sqlite3_value_type(argv[1])!=SQLITE_INTEGER
   || sqlite3_value_int64(argv[1])!=r->xRowid ) goto invalid;
  pOld = sqlite3ValueNew(p->db);
  if( !pOld ) return SQLITE_NOMEM;
  memset(&ctx, 0, sizeof(ctx));
  ctx.pOut = pOld;
  ctx.enc = ENC(p->db);
  for(i=0; i<3+p->cols.nCol*2; i++){
    if( i==1 || sqlite3_value_nochange(argv[i+2]) ) continue;
    sqlite3VdbeMemSetNull(pOld);
    wsResultColumn(p, pRows, r, &ctx, i);
    if( ctx.isError ){
      rc = ctx.isError;
      break;
    }
    if( sqlite3_value_type(pOld)==SQLITE_TEXT
     && sqlite3_value_type(argv[i+2])==SQLITE_TEXT ){
      rc = sqlite3VdbeChangeEncoding(pOld, argv[i+2]->enc);
      if( rc!=SQLITE_OK ) break;
    }
    if( sqlite3_value_type(pOld)!=sqlite3_value_type(argv[i+2])
     || sqlite3MemCompare(pOld, argv[i+2], 0)!=0 ){
      rc = SQLITE_ERROR;
      break;
    }
  }
  sqlite3_value_free(pOld);
  if( rc!=SQLITE_ERROR ) return rc;
invalid:
  p->base.zErrMsg = sqlite3_mprintf("only update of column 'staged' is allowed");
  return p->base.zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
}

static int wsUpdate(sqlite3_vtab *pBase, int argc, sqlite3_value **argv,
                    sqlite3_int64 *pRowid){
  WorkspaceVtab *p = (WorkspaceVtab*)pBase;
  WorkspaceRow *r;
  WorkspaceRows *pRows;
  int newStaged, rc;
  assert( pBase!=0 && argv!=0 );
  assert( p->db!=0 && p->zTableName!=0 );
  (void)pRowid;
  if( argc==1 ){
    int rc;
    r = wsFindCachedRow(p, sqlite3_value_int64(argv[0]), &pRows);
    if( !r ){
      pBase->zErrMsg = sqlite3_mprintf("workspace row is no longer available");
      return SQLITE_ABORT;
    }
    if( r->staged ){
      pBase->zErrMsg = sqlite3_mprintf(
          "cannot delete staged rows from workspace");
      return SQLITE_ERROR;
    }
    rc = wsRefuseSchemaChange(p);
    if( rc!=SQLITE_OK ) return rc;
    return wsQueueChange(p, pRows, r, 0, 1);
  }
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    pBase->zErrMsg = sqlite3_mprintf(
        "INSERT into dolt_workspace_%s is not supported", p->zTableName);
    return SQLITE_CONSTRAINT;
  }
  if( argc < 2 + 3 + p->cols.nCol*2 ) return SQLITE_MISUSE;
  r = wsFindCachedRow(p, sqlite3_value_int64(argv[0]), &pRows);
  if( !r ){
    pBase->zErrMsg = sqlite3_mprintf("workspace row is no longer available");
    return SQLITE_ABORT;
  }
  rc = wsValidateUpdate(p, pRows, r, argv);
  if( rc!=SQLITE_OK ) return rc;
  newStaged = sqlite3_value_int(argv[2 + 1]) ? 1 : 0;
  if( newStaged==r->staged ) return SQLITE_OK;
  rc = wsRefuseSchemaChange(p);
  if( rc!=SQLITE_OK ) return rc;
  return wsQueueChange(p, pRows, r, newStaged, 0);
}

static sqlite3_module workspaceModule = {
  0, wsConnect, wsConnect, wsBestIndex, wsDisconnect, wsDisconnect,
  wsOpen, wsClose, wsFilter, wsNext, wsEof, wsColumn, wsRowid,
  wsUpdate,0,0,0,0,0,0,0,0,0,0,0
};

const sqlite3_module *doltliteWorkspaceTableModule(void){
  return &workspaceModule;
}

int doltliteRegisterWorkspaceTables(sqlite3 *db){
  return doltliteForEachUserTable(db, "dolt_workspace_", &workspaceModule);
}

#endif
