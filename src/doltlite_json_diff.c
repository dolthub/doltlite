#ifdef DOLTLITE_PROLLY

#include "doltlite_json.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_vtab_util.h"
#include <string.h>

#define DLJDIFF_ADDED    0
#define DLJDIFF_MODIFIED 1
#define DLJDIFF_REMOVED  2

static const char *const azDiffType[3] = {
  "added", "modified", "removed"
};

typedef struct JsonDiffRow JsonDiffRow;
struct JsonDiffRow {
  u8 eType;
  char *zPath;
  int nPath;
  char *zFrom;
  int nFrom;
  char *zTo;
  int nTo;
};

typedef struct JsonDiffCursor JsonDiffCursor;
struct JsonDiffCursor {
  sqlite3_vtab_cursor base;
  JsonDiffRow *aRow;
  int nRow;
  int nAlloc;
  int iRow;
  sqlite3_value *aArg[2];
};

static const DoltliteSimpleVtabSpec jsonDiffSpec = {
  "CREATE TABLE x("
  "diff_type TEXT,"
  "path TEXT,"
  "from_value,"
  "to_value,"
  "from_doc HIDDEN,"
  "to_doc HIDDEN"
  ")",
  sizeof(JsonDiffCursor)
};

static void jsonDiffReset(JsonDiffCursor *pCur){
  int i;
  for(i=0; i<pCur->nRow; i++){
    sqlite3_free(pCur->aRow[i].zPath);
    sqlite3_free(pCur->aRow[i].zFrom);
    sqlite3_free(pCur->aRow[i].zTo);
  }
  sqlite3_free(pCur->aRow);
  sqlite3_value_free(pCur->aArg[0]);
  sqlite3_value_free(pCur->aArg[1]);
  pCur->aRow = 0;
  pCur->nRow = 0;
  pCur->nAlloc = 0;
  pCur->iRow = 0;
  pCur->aArg[0] = 0;
  pCur->aArg[1] = 0;
}

static int jsonDiffEmitNodeStr(
  sqlite3 *db,
  const DoltliteJsonDoc *pDoc,
  int iNode,
  char **pzOut,
  int *pnOut
){
  sqlite3_str *pStr = sqlite3_str_new(db);
  int rc;
  if( !pStr ) return SQLITE_NOMEM;
  rc = doltliteJsonEmitText(pDoc, iNode, pStr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return rc;
  }
  *pnOut = sqlite3_str_length(pStr);
  *pzOut = sqlite3_str_finish(pStr);
  return *pzOut ? SQLITE_OK : SQLITE_NOMEM;
}

static int jsonDiffAddRow(
  sqlite3 *db,
  JsonDiffCursor *pCur,
  u8 eType,
  sqlite3_str *pPath,
  const DoltliteJsonDoc *pFrom, int iFrom,
  const DoltliteJsonDoc *pTo, int iTo
){
  JsonDiffRow *pRow;
  const char *zPath;
  int nPath;
  int rc = sqlite3_str_errcode(pPath);
  if( rc!=SQLITE_OK ) return rc;
  rc = DOLTLITE_GROW_ARRAY(&pCur->aRow, &pCur->nAlloc, pCur->nRow + 1, 16);
  if( rc!=SQLITE_OK ) return rc;

  pRow = &pCur->aRow[pCur->nRow];
  memset(pRow, 0, sizeof(*pRow));
  pRow->eType = eType;

  zPath = sqlite3_str_value(pPath);
  nPath = sqlite3_str_length(pPath);
  pRow->zPath = sqlite3_malloc64((u64)nPath + 1);
  if( !pRow->zPath ) return SQLITE_NOMEM;
  if( nPath>0 ) memcpy(pRow->zPath, zPath, (size_t)nPath);
  pRow->zPath[nPath] = 0;
  pRow->nPath = nPath;

  if( pFrom ){
    rc = jsonDiffEmitNodeStr(db, pFrom, iFrom, &pRow->zFrom, &pRow->nFrom);
    if( rc!=SQLITE_OK ){
      sqlite3_free(pRow->zPath);
      pRow->zPath = 0;
      return rc;
    }
  }
  if( pTo ){
    rc = jsonDiffEmitNodeStr(db, pTo, iTo, &pRow->zTo, &pRow->nTo);
    if( rc!=SQLITE_OK ){
      sqlite3_free(pRow->zPath);
      sqlite3_free(pRow->zFrom);
      pRow->zPath = 0;
      pRow->zFrom = 0;
      return rc;
    }
  }
  pCur->nRow++;
  return SQLITE_OK;
}

static int jsonDiffWalk(
  sqlite3 *db,
  JsonDiffCursor *pCur,
  const DoltliteJsonDoc *pA, int iA,
  const DoltliteJsonDoc *pB, int iB,
  sqlite3_str *pPath
){
  const DoltliteJsonNode *nA = &pA->aNode[iA];
  const DoltliteJsonNode *nB = &pB->aNode[iB];
  int nSaved = sqlite3_str_length(pPath);
  int rc = SQLITE_OK;

  if( nA->pRawJsonb && nB->pRawJsonb
   && nA->nRawJsonb == nB->nRawJsonb
   && memcmp(nA->pRawJsonb, nB->pRawJsonb, (size_t)nA->nRawJsonb)==0 ){
    return SQLITE_OK;
  }

  if( nA->eType==DLJSON_OBJECT && nB->eType==DLJSON_OBJECT ){
    int ia = 0, ib = 0;
    int na = nA->u.obj.nMember;
    int nb = nB->u.obj.nMember;
    while( (ia<na || ib<nb) && rc==SQLITE_OK ){
      const DoltliteJsonMember *mA = ia<na ? &pA->aMember[nA->u.obj.iFirst+ia] : 0;
      const DoltliteJsonMember *mB = ib<nb ? &pB->aMember[nB->u.obj.iFirst+ib] : 0;
      int cmp;
      if( !mB )      cmp = -1;
      else if( !mA ) cmp = 1;
      else           cmp = doltliteJsonKeyCmp(pA->zStr + mA->iKeyOff, mA->nKey,
                                              pB->zStr + mB->iKeyOff, mB->nKey);
      sqlite3_str_appendchar(pPath, 1, '.');
      if( cmp<0 ){
        sqlite3_str_append(pPath, pA->zStr + mA->iKeyOff, mA->nKey);
        rc = jsonDiffAddRow(db, pCur, DLJDIFF_REMOVED, pPath, pA, mA->iVal, 0, 0);
        ia++;
      }else if( cmp>0 ){
        sqlite3_str_append(pPath, pB->zStr + mB->iKeyOff, mB->nKey);
        rc = jsonDiffAddRow(db, pCur, DLJDIFF_ADDED, pPath, 0, 0, pB, mB->iVal);
        ib++;
      }else{
        sqlite3_str_append(pPath, pA->zStr + mA->iKeyOff, mA->nKey);
        rc = jsonDiffWalk(db, pCur, pA, mA->iVal, pB, mB->iVal, pPath);
        ia++;
        ib++;
      }
      sqlite3_str_truncate(pPath, nSaved);
    }
    return rc;
  }

  if( nA->eType==DLJSON_ARRAY && nB->eType==DLJSON_ARRAY ){
    int i = 0;
    int na = nA->u.arr.nElem;
    int nb = nB->u.arr.nElem;
    int nMax = na > nb ? na : nb;
    for(i=0; i<nMax && rc==SQLITE_OK; i++){
      sqlite3_str_appendf(pPath, "[%d]", i);
      if( i<na && i<nb ){
        rc = jsonDiffWalk(db, pCur,
                          pA, pA->aElem[nA->u.arr.iFirst + i],
                          pB, pB->aElem[nB->u.arr.iFirst + i],
                          pPath);
      }else if( i<na ){
        rc = jsonDiffAddRow(db, pCur, DLJDIFF_REMOVED, pPath,
                            pA, pA->aElem[nA->u.arr.iFirst + i], 0, 0);
      }else{
        rc = jsonDiffAddRow(db, pCur, DLJDIFF_ADDED, pPath,
                            0, 0, pB, pB->aElem[nB->u.arr.iFirst + i]);
      }
      sqlite3_str_truncate(pPath, nSaved);
    }
    return rc;
  }

  if( !doltliteJsonEqual(pA, iA, pB, iB) ){
    rc = jsonDiffAddRow(db, pCur, DLJDIFF_MODIFIED, pPath, pA, iA, pB, iB);
  }
  return rc;
}

static int jsonDiffClose(sqlite3_vtab_cursor *pCursor){
  jsonDiffReset((JsonDiffCursor*)pCursor);
  sqlite3_free(pCursor);
  return SQLITE_OK;
}

static int jsonDiffBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  int rc = doltliteBestIndexRefs(pInfo, 4, 5, -1);
  if( rc!=SQLITE_OK ) return rc;
  if( pInfo->idxNum!=3 ){
    return doltliteVtabSetErr(pVtab, SQLITE_ERROR,
                              "dolt_json_diff requires 2 arguments");
  }
  return SQLITE_OK;
}

static int jsonDiffFilter(
  sqlite3_vtab_cursor *pCursor, int idxNum, const char *idxStr,
  int argc, sqlite3_value **argv
){
  JsonDiffCursor *pCur = (JsonDiffCursor*)pCursor;
  sqlite3_vtab *pVtab = pCursor->pVtab;
  sqlite3 *db = ((DoltliteSimpleVtab*)pVtab)->db;
  DoltliteJsonDoc docA, docB;
  sqlite3_str *pPath = 0;
  int t0, t1, rc;
  (void)idxNum;
  (void)idxStr;
  assert( argc==2 );
  (void)argc;

  jsonDiffReset(pCur);
  pCur->aArg[0] = sqlite3_value_dup(argv[0]);
  pCur->aArg[1] = sqlite3_value_dup(argv[1]);
  if( !pCur->aArg[0] || !pCur->aArg[1] ) return SQLITE_NOMEM;

  t0 = sqlite3_value_type(argv[0]);
  t1 = sqlite3_value_type(argv[1]);
  if( t0==SQLITE_NULL && t1==SQLITE_NULL ) return SQLITE_OK;

  if( t0==SQLITE_BLOB && t1==SQLITE_BLOB ){
    int n0 = sqlite3_value_bytes(argv[0]);
    int n1 = sqlite3_value_bytes(argv[1]);
    if( n0==n1 && n0>0 ){
      const u8 *b0 = (const u8*)sqlite3_value_blob(argv[0]);
      const u8 *b1 = (const u8*)sqlite3_value_blob(argv[1]);
      if( !b0 || !b1 ) return SQLITE_NOMEM;
      if( memcmp(b0, b1, (size_t)n0)==0 ){
        rc = doltliteJsonParseJsonb(b0, n0, &docA);
        doltliteJsonDocFree(&docA);
        if( rc==SQLITE_NOMEM ) return SQLITE_NOMEM;
        if( rc!=SQLITE_OK ){
          return doltliteVtabSetErr(pVtab, SQLITE_ERROR, "malformed JSON");
        }
        return SQLITE_OK;
      }
    }
  }

  doltliteJsonDocInit(&docA);
  doltliteJsonDocInit(&docB);
  rc = doltliteJsonParseValue(argv[0], &docA);
  if( rc==SQLITE_OK ){
    rc = doltliteJsonParseValue(argv[1], &docB);
  }
  if( rc!=SQLITE_OK ){
    doltliteJsonDocFree(&docA);
    doltliteJsonDocFree(&docB);
    if( rc==SQLITE_NOMEM ) return SQLITE_NOMEM;
    return doltliteVtabSetErr(pVtab, SQLITE_ERROR, "malformed JSON");
  }

  pPath = sqlite3_str_new(db);
  if( !pPath ){
    rc = SQLITE_NOMEM;
  }else{
    sqlite3_str_appendchar(pPath, 1, '$');
    rc = jsonDiffWalk(db, pCur, &docA, docA.iRoot, &docB, docB.iRoot, pPath);
    sqlite3_free(sqlite3_str_finish(pPath));
  }
  doltliteJsonDocFree(&docA);
  doltliteJsonDocFree(&docB);
  return rc;
}

static int jsonDiffNext(sqlite3_vtab_cursor *pCursor){
  ((JsonDiffCursor*)pCursor)->iRow++;
  return SQLITE_OK;
}

static int jsonDiffEof(sqlite3_vtab_cursor *pCursor){
  JsonDiffCursor *pCur = (JsonDiffCursor*)pCursor;
  return pCur->iRow >= pCur->nRow;
}

static int jsonDiffColumn(
  sqlite3_vtab_cursor *pCursor, sqlite3_context *ctx, int iCol
){
  JsonDiffCursor *pCur = (JsonDiffCursor*)pCursor;
  const JsonDiffRow *pRow = &pCur->aRow[pCur->iRow];
  switch( iCol ){
    case 0:
      sqlite3_result_text(ctx, azDiffType[pRow->eType], -1, SQLITE_STATIC);
      break;
    case 1:
      sqlite3_result_text(ctx, pRow->zPath, pRow->nPath, SQLITE_TRANSIENT);
      break;
    case 2:
      if( pRow->zFrom ){
        sqlite3_result_text(ctx, pRow->zFrom, pRow->nFrom, SQLITE_TRANSIENT);
      }else{
        sqlite3_result_null(ctx);
      }
      break;
    case 3:
      if( pRow->zTo ){
        sqlite3_result_text(ctx, pRow->zTo, pRow->nTo, SQLITE_TRANSIENT);
      }else{
        sqlite3_result_null(ctx);
      }
      break;
    case 4:
      sqlite3_result_value(ctx, pCur->aArg[0]);
      break;
    default:
      sqlite3_result_value(ctx, pCur->aArg[1]);
      break;
  }
  return SQLITE_OK;
}

static int jsonDiffRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  *pRowid = ((JsonDiffCursor*)pCursor)->iRow + 1;
  return SQLITE_OK;
}

static const sqlite3_module jsonDiffModule = {
  0, 0,
  doltliteVtabConnectSpec, jsonDiffBestIndex, doltliteVtabDisconnect, 0,
  doltliteVtabOpenSpec, jsonDiffClose, jsonDiffFilter, jsonDiffNext,
  jsonDiffEof, jsonDiffColumn, jsonDiffRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

int doltliteJsonDiffRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_json_diff", &jsonDiffModule,
                                      (void*)&jsonDiffSpec);
}

#endif
