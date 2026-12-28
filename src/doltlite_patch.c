#ifdef DOLTLITE_PROLLY

#include "doltlite_patch_int.h"
#include "doltlite_register.h"
#include "doltlite_diff_vtab.h"
#include "doltlite_vtab_util.h"
#include "record_codec.h"
#include "prolly_cursor.h"
#include "prolly_diff.h"
#include "prolly_record.h"
#include <math.h>
#include <string.h>

static void patchRowsClear(PatchCursor *pCur){
  int i;
  for(i=0; i<pCur->row.nRows; i++){
    sqlite3_free(pCur->aRow[i].zTable);
    sqlite3_free(pCur->aRow[i].zType);
    sqlite3_free(pCur->aRow[i].zSql);
  }
  sqlite3_free(pCur->aRow);
  sqlite3_free(pCur->zFrom);
  sqlite3_free(pCur->zTo);
  pCur->aRow = 0;
  pCur->row.nRows = 0;
  pCur->nAlloc = 0;
  pCur->row.iRow = 0;
  pCur->zFrom = 0;
  pCur->zTo = 0;
}

int patchAppendRow(
  PatchCursor *pCur,
  const char *zTable,
  const char *zType,
  const char *zSql
){
  PatchRow *p;
  int rc;
  if( !zSql || !zSql[0] ) return SQLITE_OK;
  rc = DOLTLITE_GROW_ARRAY(&pCur->aRow, &pCur->nAlloc, pCur->row.nRows+1, 32);
  if( rc!=SQLITE_OK ) return rc;
  p = &pCur->aRow[pCur->row.nRows];
  memset(p, 0, sizeof(*p));
  p->zTable = sqlite3_mprintf("%s", zTable ? zTable : "");
  p->zType = sqlite3_mprintf("%s", zType ? zType : "");
  p->zSql = doltliteFormatStatement(zSql, 0);
  if( !p->zTable || !p->zType || !p->zSql ){
    sqlite3_free(p->zTable);
    sqlite3_free(p->zType);
    sqlite3_free(p->zSql);
    memset(p, 0, sizeof(*p));
    return SQLITE_NOMEM;
  }
  pCur->row.nRows++;
  return SQLITE_OK;
}

static void patchSetError(sqlite3_vtab *pVtab, const char *zFmt,
                          const char *zArg){
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = sqlite3_mprintf(zFmt, zArg ? zArg : "");
}

static void patchAppendIdent(sqlite3_str *pStr, const char *zName){
  sqlite3_str_appendf(pStr, "\"%w\"", zName);
}

static int patchColumnIndex(const PatchSchema *p, const char *zName){
  int i;
  for(i=0; i<p->col.nCol; i++){
    if( strcmp(p->col.azName[i], zName)==0 ) return i;
  }
  return -1;
}

static const char *patchRowidName(const PatchSchema *p){
  static const char *const azRowid[] = {"rowid", "_rowid_", "oid"};
  int i, j;
  if( p->pTab ) return doltlitePickRowidAlias(p->pTab);
  for(i=0; i<ArraySize(azRowid); i++){
    for(j=0; j<p->col.nCol; j++){
      if( sqlite3_stricmp(p->col.azName[j],azRowid[i])==0 ) break;
    }
    if( j==p->col.nCol ) return azRowid[i];
  }
  return 0;
}

static int patchHasPrimaryKey(const PatchSchema *p){
  int i;
  for(i=0; i<p->col.nCol; i++) if( p->aPk[i]>0 ) return 1;
  return 0;
}

static void patchGetValue(
  const PatchSchema *pSchema,
  const u8 *pRec, int nRec,
  i64 intKey,
  int iCol,
  DoltliteSerialValue *pOut
){
  DoltliteRecordInfo ri = {0};
  int iField;
  memset(pOut, 0, sizeof(*pOut));
  pOut->eType = SQLITE_NULL;
  if( iCol==pSchema->col.iPkCol && iCol>=0 ){
    pOut->eType = SQLITE_INTEGER;
    pOut->i = intKey;
    return;
  }
  if( !pRec || nRec<=0 ){
    if( pSchema->col.aDefault && iCol>=0 && iCol<pSchema->col.nCol ){
      *pOut = pSchema->col.aDefault[iCol];
    }
    return;
  }
  doltliteParseRecord(pRec, nRec, &ri);
  iField = pSchema->col.aColToRec ? pSchema->col.aColToRec[iCol] : iCol;
  if( iField>=ri.nField ){
    if( pSchema->col.aDefault && iCol>=0 && iCol<pSchema->col.nCol ){
      *pOut = pSchema->col.aDefault[iCol];
    }
    doltliteRecordInfoClear(&ri);
    return;
  }
  if( doltliteSerialValueFromField(pRec, nRec, &ri, iField, pOut)!=SQLITE_OK ){
    doltliteRecordInfoClear(&ri);
    return;
  }
#ifndef SQLITE_OMIT_FLOATING_POINT
  if( pOut->eType==SQLITE_INTEGER
   && pSchema->col.aAffinity && iCol>=0 && iCol<pSchema->col.nCol
   && pSchema->col.aAffinity[iCol]==SQLITE_AFF_REAL ){
    pOut->eType = SQLITE_FLOAT;
    pOut->r = (double)pOut->i;
  }
#endif
  doltliteRecordInfoClear(&ri);
}

static void patchAppendHex(sqlite3_str *pStr, const u8 *p, int n){
  static const char zHex[] = "0123456789ABCDEF";
  int i;
  for(i=0; i<n; i++){
    char z[2];
    z[0] = zHex[p[i]>>4];
    z[1] = zHex[p[i]&15];
    sqlite3_str_append(pStr, z, 2);
  }
}

static void patchAppendValue(sqlite3_str *pStr, const DoltliteSerialValue *pVal){
  int i, hasControl = 0;
  switch( pVal->eType ){
    case SQLITE_INTEGER:
      sqlite3_str_appendf(pStr, "%lld", pVal->i);
      break;
    case SQLITE_FLOAT: {
      sqlite3_uint64 bits = 0;
      if( sqlite3IsNaN(pVal->r) ) sqlite3_str_appendall(pStr, "NULL");
      else if( isinf(pVal->r) ) sqlite3_str_appendf(pStr,
          pVal->r<0 ? "-9.0e999" : "9.0e999");
      else{
        memcpy(&bits, &pVal->r, sizeof(bits));
        /* %!.17g prints -0.0 as 0.0, and replaying that stores +0.0. */
        if( bits==((sqlite3_uint64)1)<<63 ){
          sqlite3_str_appendall(pStr, "-0.0");
        }else{
          sqlite3_str_appendf(pStr, "%!.17g", pVal->r);
        }
      }
      break;
    }
    case SQLITE_TEXT: {
      const u8 *pBytes = (const u8*)pVal->p;
      for(i=0; i<pVal->n; i++){
        if( pBytes[i]<0x20 || pBytes[i]==0x7f ){
          hasControl = 1;
          break;
        }
      }
      if( hasControl || (pVal->n>0 && !doltliteTextIsUtf8(pBytes, pVal->n)) ){
        sqlite3_str_appendall(pStr, "CAST(X'");
        patchAppendHex(pStr,pBytes,pVal->n);
        sqlite3_str_appendall(pStr, "' AS TEXT)");
      }else{
        sqlite3_str_appendchar(pStr,1,'\'');
        for(i=0; i<pVal->n; i++){
          if( pBytes[i]=='\'' ) sqlite3_str_appendchar(pStr,1,'\'');
          sqlite3_str_appendchar(pStr,1,(char)pBytes[i]);
        }
        sqlite3_str_appendchar(pStr,1,'\'');
      }
      break;
    }
    case SQLITE_BLOB:
      sqlite3_str_appendall(pStr,"X'");
      patchAppendHex(pStr,(const u8*)pVal->p,pVal->n);
      sqlite3_str_appendchar(pStr,1,'\'');
      break;
    default:
      sqlite3_str_appendall(pStr,"NULL");
      break;
  }
}

static int patchHasNullPk(
  const PatchSchema *pSchema,
  const u8 *pRec, int nRec,
  i64 intKey
){
  int i;
  DoltliteSerialValue v;
  for(i=0; i<pSchema->col.nCol; i++){
    if( pSchema->aPk[i]<=0 ) continue;
    patchGetValue(pSchema, pRec, nRec, intKey, i, &v);
    if( v.eType==SQLITE_NULL ) return 1;
  }
  return 0;
}

static void patchAppendWhere(
  sqlite3_str *pStr,
  const PatchSchema *pSchema,
  const PatchSchema *pTo,
  const u8 *pRec, int nRec,
  i64 intKey,
  int isIntKey
){
  int i, j, nPk = 0, bNullPk = 0;
  DoltliteSerialValue v;
  sqlite3_str_appendall(pStr," WHERE ");
  for(i=0; i<pSchema->col.nCol; i++) if( pSchema->aPk[i]>0 ) nPk++;
  if( nPk==0 ){
    const char *zRowid = patchRowidName(pTo);
    assert( zRowid!=0 );
    patchAppendIdent(pStr,zRowid);
    sqlite3_str_appendf(pStr,"=%lld",intKey);
    return;
  }
  nPk = 0;
  for(i=0; i<pSchema->col.nCol; i++){
    if( pSchema->aPk[i]<=0 ) continue;
    if( nPk++ ) sqlite3_str_appendall(pStr," AND ");
    for(j=0; j<pTo->col.nCol && pTo->aPk[j]!=pSchema->aPk[i]; j++){}
    assert( j<pTo->col.nCol );
    patchAppendIdent(pStr,pTo->col.azName[j]);
    patchGetValue(pSchema,pRec,nRec,intKey,i,&v);
    if( v.eType==SQLITE_NULL ){
      sqlite3_str_appendall(pStr," IS NULL");
      bNullPk = 1;
    }else{
      sqlite3_str_appendchar(pStr,1,'=');
      patchAppendValue(pStr,&v);
    }
  }
  if( bNullPk && isIntKey ){
    const char *zRowid = patchRowidName(pTo);
    assert( zRowid!=0 );
    sqlite3_str_appendall(pStr," AND ");
    patchAppendIdent(pStr,zRowid);
    sqlite3_str_appendf(pStr,"=%lld",intKey);
  }
}

static int patchCheckRowidAlias(
  PatchCursor *pCur, const char *zTable,
  const PatchSchema *pPkSchema, const PatchSchema *pTo,
  const u8 *pRec, int nRec, i64 intKey, int isIntKey,
  const char **pzRowid
){
  int bNeedRowid = !patchHasPrimaryKey(pTo)
                || (isIntKey && patchHasNullPk(pPkSchema, pRec, nRec, intKey));
  const char *zRowid = bNeedRowid ? patchRowidName(pTo) : 0;
  if( bNeedRowid && !zRowid ){
    patchSetError(pCur->row.base.pVtab,
      "dolt_patch: table '%s' shadows every rowid alias", zTable);
    return SQLITE_ERROR;
  }
  if( pzRowid ) *pzRowid = zRowid;
  return SQLITE_OK;
}

static int patchFinishDataRow(PatchCursor *pCur, const char *zTable,
                              sqlite3_str *pStr){
  char *zSql = sqlite3_str_finish(pStr);
  int rc;
  if( !zSql ) return SQLITE_NOMEM;
  rc = patchAppendRow(pCur, zTable, "data", zSql);
  sqlite3_free(zSql);
  return rc;
}

static int patchAppendInsert(PatchCursor *pCur, const char *zTable,
  const PatchSchema *pTo, const u8 *pRec, int nRec, i64 intKey, int isIntKey){
  sqlite3_str *pStr;
  DoltliteSerialValue v;
  const char *zRowid = 0;
  int i, rc;
  rc = patchCheckRowidAlias(pCur, zTable, pTo, pTo, pRec, nRec, intKey,
                            isIntKey, &zRowid);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(0);
  sqlite3_str_appendall(pStr,"INSERT INTO ");
  patchAppendIdent(pStr,zTable);
  sqlite3_str_appendchar(pStr,1,'(');
  if( zRowid ) patchAppendIdent(pStr,zRowid);
  for(i=0; i<pTo->col.nCol; i++){
    if( i || zRowid ) sqlite3_str_appendall(pStr,",");
    patchAppendIdent(pStr,pTo->col.azName[i]);
  }
  sqlite3_str_appendall(pStr,") VALUES (");
  if( zRowid ) sqlite3_str_appendf(pStr,"%lld",intKey);
  for(i=0; i<pTo->col.nCol; i++){
    if( i || zRowid ) sqlite3_str_appendall(pStr,",");
    patchGetValue(pTo,pRec,nRec,intKey,i,&v);
    patchAppendValue(pStr,&v);
  }
  sqlite3_str_appendchar(pStr,1,')');
  return patchFinishDataRow(pCur, zTable, pStr);
}

static int patchAppendDelete(PatchCursor *pCur, const char *zTable,
  const PatchSchema *pFrom, const PatchSchema *pTo,
  const u8 *pRec, int nRec, i64 intKey, int isIntKey){
  sqlite3_str *pStr;
  int rc = patchCheckRowidAlias(pCur, zTable, pFrom, pTo, pRec, nRec, intKey,
                                isIntKey, 0);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(0);
  sqlite3_str_appendall(pStr,"DELETE FROM ");
  patchAppendIdent(pStr,zTable);
  patchAppendWhere(pStr,pFrom,pTo,pRec,nRec,intKey,isIntKey);
  return patchFinishDataRow(pCur, zTable, pStr);
}

static int patchAppendUpdate(PatchCursor *pCur, const char *zTable,
  const PatchSchema *pFrom, const PatchSchema *pTo,
  const u8 *pOld, int nOld, const u8 *pNew, int nNew, i64 intKey,
  int isIntKey){
  sqlite3_str *pStr;
  DoltliteSerialValue oldV, newV;
  int i, j, nSet = 0, rc;
  rc = patchCheckRowidAlias(pCur, zTable, pFrom, pTo, pOld, nOld, intKey,
                            isIntKey, 0);
  if( rc!=SQLITE_OK ) return rc;
  pStr = sqlite3_str_new(0);
  sqlite3_str_appendall(pStr,"UPDATE ");
  patchAppendIdent(pStr,zTable);
  sqlite3_str_appendall(pStr," SET ");
  for(i=0; i<pTo->col.nCol; i++){
    j = patchColumnIndex(pFrom,pTo->col.azName[i]);
    patchGetValue(pTo,pNew,nNew,intKey,i,&newV);
    if( j>=0 ) patchGetValue(pFrom,pOld,nOld,intKey,j,&oldV);
    else memset(&oldV,0,sizeof(oldV));
    if( j>=0 && doltliteSerialValuesEqual(&oldV,&newV) ) continue;
    if( nSet++ ) sqlite3_str_appendall(pStr,",");
    patchAppendIdent(pStr,pTo->col.azName[i]);
    sqlite3_str_appendchar(pStr,1,'=');
    patchAppendValue(pStr,&newV);
  }
  if( nSet==0 ){
    char *zSql;
    rc = sqlite3_str_errcode(pStr);
    zSql = sqlite3_str_finish(pStr);
    sqlite3_free(zSql);
    return rc;
  }
  patchAppendWhere(pStr,pFrom,pTo,pOld,nOld,intKey,isIntKey);
  return patchFinishDataRow(pCur, zTable, pStr);
}

#define PATCH_DML_ALL            0
#define PATCH_DML_DELETE         1
#define PATCH_DML_UPDATE         2
#define PATCH_DML_INSERT         3
#define PATCH_DML_DELETE_AND_MOD 4
#define PATCH_DML_INSERT_AND_MOD 5

static int patchModifyHasChange(
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  const u8 *pOld, int nOld,
  const u8 *pNew, int nNew,
  i64 intKey
){
  int i;
  for(i=0; i<pTo->col.nCol; i++){
    DoltliteSerialValue oldV, newV;
    int j = patchColumnIndex(pFrom, pTo->col.azName[i]);
    patchGetValue(pTo, pNew, nNew, intKey, i, &newV);
    if( j>=0 ){
      patchGetValue(pFrom, pOld, nOld, intKey, j, &oldV);
      if( doltliteSerialValuesEqual(&oldV, &newV) ) continue;
    }
    return 1;
  }
  return 0;
}

static int patchAppendChange(
  PatchCursor *pCur,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  const ProllyDiffChange *pChange,
  int eDmlMode
){
  const u8 *pOld = pChange->pOldVal;
  const u8 *pNew = pChange->pNewVal;
  int nOld = pChange->nOldVal;
  int nNew = pChange->nNewVal;
  u8 *pOldKey = 0, *pNewKey = 0;
  int isIntKey = ((pTable->pToTable ? pTable->pToTable->flags
                                    : pTable->pFromTable->flags)
                  & PROLLY_NODE_INTKEY)!=0;
  int rc = SQLITE_OK;
  if( eDmlMode==PATCH_DML_DELETE ){
    if( pChange->type!=PROLLY_DIFF_DELETE ) return SQLITE_OK;
  }else if( eDmlMode==PATCH_DML_UPDATE ){
    if( pChange->type!=PROLLY_DIFF_MODIFY ) return SQLITE_OK;
  }else if( eDmlMode==PATCH_DML_INSERT ){
    if( pChange->type!=PROLLY_DIFF_ADD ) return SQLITE_OK;
  }else if( eDmlMode==PATCH_DML_DELETE_AND_MOD ){
    if( pChange->type!=PROLLY_DIFF_DELETE && pChange->type!=PROLLY_DIFF_MODIFY ){
      return SQLITE_OK;
    }
  }else if( eDmlMode==PATCH_DML_INSERT_AND_MOD ){
    if( pChange->type!=PROLLY_DIFF_ADD && pChange->type!=PROLLY_DIFF_MODIFY ){
      return SQLITE_OK;
    }
  }
  if( pTable->pFromSchema && pChange->type!=PROLLY_DIFF_ADD ){
    rc = doltliteMaterializeClusteredVal(pFrom->db, 0, pTable->zFromName,
              pChange->pKey, pChange->nKey, &pOld, &nOld, &pOldKey, 0);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( pTable->pToSchema && pChange->type!=PROLLY_DIFF_DELETE ){
    rc = doltliteMaterializeClusteredVal(pTo->db, 0, pTable->zToName,
              pChange->pKey, pChange->nKey, &pNew, &nNew, &pNewKey, 0);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( pChange->type==PROLLY_DIFF_ADD ){
    rc = patchAppendInsert(pCur,pTable->zToName,pTo,pNew,nNew,pChange->intKey,
                           isIntKey);
  }else if( pChange->type==PROLLY_DIFF_DELETE ){
    rc = patchAppendDelete(pCur,pTable->zToName,pFrom,pTo,
                           pOld,nOld,pChange->intKey,isIntKey);
  }else if( eDmlMode==PATCH_DML_DELETE_AND_MOD ){
    if( patchModifyHasChange(pFrom,pTo,pOld,nOld,pNew,nNew,pChange->intKey) ){
      rc = patchAppendDelete(pCur,pTable->zToName,pFrom,pTo,
                             pOld,nOld,pChange->intKey,isIntKey);
    }
  }else if( eDmlMode==PATCH_DML_INSERT_AND_MOD ){
    if( patchModifyHasChange(pFrom,pTo,pOld,nOld,pNew,nNew,pChange->intKey) ){
      rc = patchAppendInsert(pCur,pTable->zToName,pTo,pNew,nNew,pChange->intKey,
                             isIntKey);
    }
  }else{
    rc = patchAppendUpdate(pCur,pTable->zToName,pFrom,pTo,pOld,nOld,pNew,nNew,
                           pChange->intKey,isIntKey);
  }
done:
  sqlite3_free(pOldKey);
  sqlite3_free(pNewKey);
  return rc;
}

static int patchShouldSwapModifies(
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  int *pbSwap
){
  ProllyDiffIter it;
  ProllyDiffChange *pChange = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash oldRoot, newRoot;
  u8 fromFlags, toFlags;
  int nMod = 0, rc;
  *pbSwap = 0;
  if( !pTable->bHasUnique || pTable->isFkParent ) return SQLITE_OK;
  if( !pTable->pFromTable || !pTable->pToTable ) return SQLITE_OK;
  oldRoot = pTable->pFromTable->root;
  newRoot = pTable->pToTable->root;
  fromFlags = pTable->pFromTable->flags;
  toFlags = pTable->pToTable->flags;
  rc = prollyDiffIterOpen(&it, cs, pCache, &oldRoot, &newRoot,
                          fromFlags, toFlags);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = prollyDiffIterStep(&it, &pChange))==SQLITE_ROW ){
    const u8 *pOld = pChange->pOldVal;
    const u8 *pNew = pChange->pNewVal;
    int nOld = pChange->nOldVal;
    int nNew = pChange->nNewVal;
    u8 *pOldKey = 0, *pNewKey = 0;
    if( pChange->type!=PROLLY_DIFF_MODIFY ) continue;
    if( pTable->pFromSchema ){
      rc = doltliteMaterializeClusteredVal(pFrom->db, 0, pTable->zFromName,
                pChange->pKey, pChange->nKey, &pOld, &nOld, &pOldKey, 0);
      if( rc!=SQLITE_OK ){ sqlite3_free(pOldKey); break; }
    }
    if( pTable->pToSchema ){
      rc = doltliteMaterializeClusteredVal(pTo->db, 0, pTable->zToName,
                pChange->pKey, pChange->nKey, &pNew, &nNew, &pNewKey, 0);
      if( rc!=SQLITE_OK ){
        sqlite3_free(pOldKey);
        sqlite3_free(pNewKey);
        break;
      }
    }
    if( patchModifyHasChange(pFrom, pTo, pOld, nOld, pNew, nNew,
                             pChange->intKey) ){
      nMod++;
    }
    sqlite3_free(pOldKey);
    sqlite3_free(pNewKey);
    if( nMod>=2 ){
      *pbSwap = 1;
      rc = SQLITE_DONE;
      break;
    }
  }
  prollyDiffIterClose(&it);
  return rc==SQLITE_DONE ? SQLITE_OK : rc;
}

static int patchAppendData(
  PatchCursor *pCur,
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  int eDmlMode
){
  ProllyDiffIter it;
  ProllyDiffChange *pChange = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyHash oldRoot, newRoot;
  DoltliteDiffLayout layout;
  u8 fromFlags;
  u8 toFlags;
  int rc;
  memset(&oldRoot,0,sizeof(oldRoot));
  memset(&newRoot,0,sizeof(newRoot));
  memset(&layout,0,sizeof(layout));
  if( pTable->pFromTable ) oldRoot = pTable->pFromTable->root;
  if( pTable->pToTable ) newRoot = pTable->pToTable->root;
  fromFlags = pTable->pFromTable ? pTable->pFromTable->flags
                                 : pTable->pToTable->flags;
  toFlags = pTable->pToTable ? pTable->pToTable->flags
                             : pTable->pFromTable->flags;
  if( pTable->pFromTable && pTable->pToTable ){
    rc = doltliteDiffLayoutInit(&layout, &pFrom->col, &pTo->col);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = prollyDiffIterOpenCompare(&it,cs,pCache,&oldRoot,&newRoot,
          fromFlags,toFlags,
          layout.nSlot ? doltliteDiffRecordsEqual : 0,&layout);
  if( rc!=SQLITE_OK ){
    doltliteDiffLayoutClear(&layout);
    return rc;
  }
  while( (rc=prollyDiffIterStep(&it,&pChange))==SQLITE_ROW ){
    rc = patchAppendChange(pCur,pTable,pFrom,pTo,pChange,eDmlMode);
    if( rc!=SQLITE_OK ) break;
  }
  prollyDiffIterClose(&it);
  doltliteDiffLayoutClear(&layout);
  return rc==SQLITE_DONE ? SQLITE_OK : rc;
}

static int patchRecordHasExplicitNull(
  const PatchSchema *pSchema,
  const u8 *pRec, int nRec,
  int iCol
){
  DoltliteRecordInfo ri = {0};
  int iField, isNull;
  if( !pRec || nRec<=0 ) return 0;
  if( iCol<0 || iCol>=pSchema->col.nCol ) return 0;
  if( iCol==pSchema->col.iPkCol ) return 0;
  doltliteParseRecord(pRec, nRec, &ri);
  iField = pSchema->col.aColToRec ? pSchema->col.aColToRec[iCol] : iCol;
  isNull = (iField>=0 && iField<ri.nField && ri.aType[iField]==0);
  doltliteRecordInfoClear(&ri);
  return isNull;
}

static int patchAppendDefaultNulls(
  PatchCursor *pCur,
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pFrom,
  const PatchSchema *pTo,
  int iAdded
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  const struct TableEntry *pOld = pTable->pFromTable;
  const struct TableEntry *pNew = pTable->pToTable;
  ProllyCursor oldCur, newCur;
  int res, rc;

  if( prollyHashIsEmpty(&pOld->root) || prollyHashIsEmpty(&pNew->root) ){
    return SQLITE_OK;
  }
  prollyCursorInit(&oldCur,cs,pCache,&pOld->root,pOld->flags);
  prollyCursorInit(&newCur,cs,pCache,&pNew->root,pNew->flags);
  rc = prollyCursorFirst(&newCur,&res);
  for(; rc==SQLITE_OK && prollyCursorIsValid(&newCur);
      rc=prollyCursorNext(&newCur)){
    ProllyDiffChange change = {0};
    int equal;
    rc = prollyCursorValueFull(&newCur,&change.pNewVal,&change.nNewVal);
    if( rc!=SQLITE_OK ) break;
    if( !patchRecordHasExplicitNull(pTo,change.pNewVal,change.nNewVal,iAdded) ){
      continue;
    }

    if( pNew->flags & PROLLY_NODE_INTKEY ){
      change.intKey = prollyCursorIntKey(&newCur);
      rc = prollyCursorSeekInt(&oldCur,change.intKey,&res);
    }else{
      prollyCursorKey(&newCur,&change.pKey,&change.nKey);
      rc = prollyCursorSeekBlob(&oldCur,change.pKey,change.nKey,&res);
    }
    if( rc!=SQLITE_OK ) break;
    if( res!=0 || !prollyCursorIsValid(&oldCur) ) continue;

    /* The ordinary diff already emits inserts and unequal records. */
    rc = prollyCursorValueFull(&oldCur,&change.pOldVal,&change.nOldVal);
    if( rc!=SQLITE_OK ) break;
    rc = prollyValuesEqual(change.pOldVal,change.nOldVal,
                           change.pNewVal,change.nNewVal,&equal);
    if( rc!=SQLITE_OK ) break;
    if( equal ){
      change.type = PROLLY_DIFF_MODIFY;
      rc = patchAppendChange(pCur,pTable,pFrom,pTo,&change,PATCH_DML_ALL);
      if( rc!=SQLITE_OK ) break;
    }
  }
  prollyCursorClose(&oldCur);
  prollyCursorClose(&newCur);
  return rc;
}

static int patchAppendAllData(
  PatchCursor *pCur,
  sqlite3 *db,
  const PatchTable *pTable,
  const PatchSchema *pTo
){
  PatchTable allTo = *pTable;
  PatchSchema empty;
  memset(&empty,0,sizeof(empty));
  allTo.pFromSchema = 0;
  allTo.pFromTable = 0;
  allTo.zFromName = 0;
  return patchAppendData(pCur,db,&allTo,&empty,pTo,PATCH_DML_ALL);
}

static int patchTableUnchanged(
  const PatchTable*, SchemaEntry*, int, SchemaEntry*, int
);

/* Index, trigger and table names are global to the schema, and ALTER TABLE
** re-reads every view. So the patch frees names before any statement reuses
** one, and keeps each table in place while another is altered: creates of
** new tables come before the alters and drops of old/rebuilt ones after. */
#define PATCH_PHASE_DROP_OBJECTS  0
#define PATCH_PHASE_CREATE        1
#define PATCH_PHASE_ALTER         2
#define PATCH_PHASE_DROP_TABLE    3
#define PATCH_PHASE_CREATE_FREED  4
#define PATCH_PHASE_DATA_DEL_PRE  5
#define PATCH_PHASE_DATA          6
#define PATCH_PHASE_DATA_DEL_POST 7
#define PATCH_PHASE_VTAB_DATA     8
#define PATCH_PHASE_INDEX         9
#define PATCH_NPHASE             10

typedef struct DoltliteSimpleVtabEmitCtx DoltliteSimpleVtabEmitCtx;
struct DoltliteSimpleVtabEmitCtx {
  PatchCursor *pCur;
  sqlite3 *tmp;
  const char *zTable;
};

static int patchEmitVtabRow(
  void *pCtx,
  const char *zPrefix,
  sqlite3_stmt *pSel,
  int nCol
){
  DoltliteSimpleVtabEmitCtx *p = (DoltliteSimpleVtabEmitCtx*)pCtx;
  sqlite3_str *pIns = sqlite3_str_new(0);
  char *zIns;
  int i, rc;
  if( !pIns ) return SQLITE_NOMEM;
  sqlite3_str_appendall(pIns, zPrefix);
  for(i=0; i<nCol; i++){
    DoltliteSerialValue v;
    memset(&v, 0, sizeof(v));
    if( i>0 ) sqlite3_str_appendchar(pIns, 1, ',');
    v.eType = sqlite3_column_type(pSel, i);
    if( v.eType==SQLITE_INTEGER ){
      v.i = sqlite3_column_int64(pSel, i);
    }else if( v.eType==SQLITE_FLOAT ){
      v.r = sqlite3_column_double(pSel, i);
    }else if( v.eType==SQLITE_TEXT ){
      v.p = sqlite3_column_text(pSel, i);
      v.n = sqlite3_column_bytes(pSel, i);
      if( p->tmp->mallocFailed || (v.n>0 && !v.p) ){
        sqlite3_free(sqlite3_str_finish(pIns));
        return SQLITE_NOMEM;
      }
    }else if( v.eType==SQLITE_BLOB ){
      v.p = (const u8*)sqlite3_column_blob(pSel, i);
      v.n = sqlite3_column_bytes(pSel, i);
      if( p->tmp->mallocFailed || (v.n>0 && !v.p) ){
        sqlite3_free(sqlite3_str_finish(pIns));
        return SQLITE_NOMEM;
      }
    }
    patchAppendValue(pIns, &v);
  }
  sqlite3_str_appendchar(pIns, 1, ')');
  zIns = sqlite3_str_finish(pIns);
  if( !zIns ) return SQLITE_NOMEM;
  rc = patchAppendRow(p->pCur, p->zTable, "data", zIns);
  sqlite3_free(zIns);
  return rc;
}

/* Replay owned shadow tables of a virtual table: when pExecDb is NULL,
** emit DELETE + INSERT rows directly into pCur (contentless shadow vtabs);
** when pExecDb is non-NULL, execute them against the scratch DB so the
** vtab can then be queried logically. */
static int patchReplayShadowTables(
  PatchCursor *pCur,
  sqlite3 *db,
  sqlite3 *pExecDb,
  const PatchTable *pTable,
  struct TableEntry *aToTable, int nToTable,
  SchemaEntry *aToSchema, int nToSchema
){
  int i, rc = SQLITE_OK;
  for(i=0; i<nToTable && rc==SQLITE_OK; i++){
    SchemaEntry *pShadowSchema;
    PatchSchema shadowSchema;
    PatchTable shadowPt;
    PatchCursor shadowCur;
    char *zDel;
    if( aToTable[i].iTable<=1 || !aToTable[i].zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pTable->pToSchema, aToTable[i].zName) ){
      continue;
    }
    pShadowSchema = patchFindTableSchema(aToSchema, nToSchema, aToTable[i].zName);
    if( !pShadowSchema ) continue;
    zDel = sqlite3_mprintf(pExecDb ? "DELETE FROM main.\"%w\""
                                   : "DELETE FROM \"%w\"",
                           aToTable[i].zName);
    if( !zDel ){ rc = SQLITE_NOMEM; break; }
    if( pExecDb ){
      rc = sqlite3_exec(pExecDb, zDel, 0, 0, 0);
    }else{
      rc = patchAppendRow(pCur, aToTable[i].zName, "data", zDel);
    }
    sqlite3_free(zDel);
    if( rc!=SQLITE_OK ) break;

    memset(&shadowSchema, 0, sizeof(shadowSchema));
    memset(&shadowPt, 0, sizeof(shadowPt));
    memset(&shadowCur, 0, sizeof(shadowCur));
    shadowCur.row.base.pVtab = pCur->row.base.pVtab;
    shadowPt.pToTable = &aToTable[i];
    shadowPt.pToSchema = pShadowSchema;
    shadowPt.zToName = aToTable[i].zName;
    rc = patchSchemaLoad(pShadowSchema, &shadowSchema);
    if( rc==SQLITE_OK ){
      rc = patchAppendAllData(pExecDb ? &shadowCur : pCur, db,
                              &shadowPt, &shadowSchema);
    }
    if( pExecDb ){
      int k;
      for(k=0; rc==SQLITE_OK && k<shadowCur.row.nRows; k++){
        rc = sqlite3_exec(pExecDb, shadowCur.aRow[k].zSql, 0, 0, 0);
      }
      patchRowsClear(&shadowCur);
    }
    patchSchemaClear(&shadowSchema);
  }
  return rc;
}

static int patchAppendVtabData(
  PatchCursor *pCur,
  sqlite3 *db,
  PatchTable *pTable,
  struct TableEntry *aToTable, int nToTable,
  SchemaEntry *aToSchema, int nToSchema,
  int bDeleteFirst
){
  sqlite3 *tmp = 0;
  Table *t;
  int hasShadows = 0;
  int mode, i, rc = SQLITE_OK;

  for(i=0; i<nToTable; i++){
    if( aToTable[i].iTable>1 && aToTable[i].zName
     && doltliteVtabShadowNameMatch(db, pTable->pToSchema, aToTable[i].zName) ){
      hasShadows = 1;
      break;
    }
  }
  if( !hasShadows ) return SQLITE_OK;

  rc = sqlite3_open_v2("", &tmp, SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE, 0);
  if( rc!=SQLITE_OK ) goto done;
  tmp->mDbFlags |= DBFLAG_DoltliteDump;
  rc = doltliteExecStoredSql(tmp, pTable->pToSchema->zSql);
  if( rc!=SQLITE_OK ){
    patchSetError(pCur->row.base.pVtab, "dolt_patch: %s", sqlite3_errmsg(tmp));
    goto done;
  }
  t = sqlite3FindTable(tmp, pTable->zToName, "main");
  mode = doltliteVtabContentMode(t);
  if( mode==DOLTLITE_VTAB_MODE_NONE ) goto done;
  if( mode==DOLTLITE_VTAB_MODE_FTS_EXTERNAL ){
    /* Defer external-content FTS rebuild until after views are created. */
    pTable->vtabNeedsRebuild = 1;
    goto done;
  }
  if( mode==DOLTLITE_VTAB_MODE_SHADOW ){
    /* Contentless FTS4/FTS5 tables cannot be queried for source text, so
    ** patch their owned shadow tables directly (matching doltlite_dump.c). */
    rc = patchReplayShadowTables(pCur, db, 0, pTable, aToTable, nToTable,
                                 aToSchema, nToSchema);
    goto done;
  }

  rc = patchReplayShadowTables(pCur, db, tmp, pTable, aToTable, nToTable,
                               aToSchema, nToSchema);
  if( rc!=SQLITE_OK ) goto done;

  if( bDeleteFirst ){
    char *zDel = sqlite3_mprintf("DELETE FROM \"%w\"", pTable->zToName);
    if( !zDel ){ rc = SQLITE_NOMEM; goto done; }
    rc = patchAppendRow(pCur, pTable->zToName, "data", zDel);
    sqlite3_free(zDel);
    if( rc!=SQLITE_OK ) goto done;
  }

  {
    DoltliteSimpleVtabEmitCtx emitCtx;
    emitCtx.pCur = pCur;
    emitCtx.tmp = tmp;
    emitCtx.zTable = pTable->zToName;
    rc = doltliteExportVtabInserts(
        tmp, pTable->zToName,
        mode!=DOLTLITE_VTAB_MODE_RTREE,
        "INSERT INTO \"%w\"(%s) VALUES (",
        patchEmitVtabRow, &emitCtx);
  }

done:
  if( tmp ) sqlite3_close(tmp);
  return rc;
}

static int patchGenerateTable(
  PatchCursor *pCur,
  sqlite3 *db,
  PatchTable *pTable,
  struct TableEntry *aToTable, int nToTable,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  int ePhase,
  int nFkEdge,
  int bAnyFkUnique
){
  PatchSchema from, to;
  char *zNativeAlter = 0;
  int schemaChanged, bRebuild = 0;
  int iAddedDefault = -1;
  int rc = SQLITE_OK;
  memset(&from,0,sizeof(from));
  memset(&to,0,sizeof(to));
  if( patchTableUnchanged(pTable,aFromSchema,nFromSchema,
                          aToSchema,nToSchema) ){
    return SQLITE_OK;
  }
  if( pTable->isVirtual ){
    if( !pTable->pToSchema ){
      if( ePhase==PATCH_PHASE_DROP_TABLE ){
        char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"", pTable->zFromName);
        if( !zSql ) return SQLITE_NOMEM;
        rc = patchAppendRow(pCur, pTable->zFromName, "schema", zSql);
        sqlite3_free(zSql);
      }
      return rc;
    }
    if( !pTable->pFromSchema ){
      int bNameTaken = findSchemaEntry(aFromSchema, nFromSchema,
                                       pTable->zToName)!=0;
      if( ePhase==(bNameTaken ? PATCH_PHASE_CREATE_FREED : PATCH_PHASE_CREATE) ){
        rc = patchAppendRow(pCur, pTable->zToName, "schema",
                            pTable->pToSchema->zSql);
      }else if( ePhase==PATCH_PHASE_VTAB_DATA ){
        rc = patchAppendVtabData(pCur, db, pTable, aToTable, nToTable,
                                 aToSchema, nToSchema, 0);
      }
      return rc;
    }
    schemaChanged = strcmp(pTable->zFromName, pTable->zToName)!=0
        || strcmp(pTable->pFromSchema->zSql, pTable->pToSchema->zSql)!=0
        || (pTable->vtabDataChanged && pTable->isShadowVtab);
    if( ePhase==PATCH_PHASE_DROP_TABLE && schemaChanged ){
      char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"", pTable->zFromName);
      if( !zSql ) return SQLITE_NOMEM;
      rc = patchAppendRow(pCur, pTable->zToName, "schema", zSql);
      sqlite3_free(zSql);
    }else if( ePhase==PATCH_PHASE_CREATE_FREED && schemaChanged ){
      rc = patchAppendRow(pCur, pTable->zToName, "schema",
                          pTable->pToSchema->zSql);
    }else if( ePhase==PATCH_PHASE_VTAB_DATA ){
      rc = patchAppendVtabData(pCur, db, pTable, aToTable, nToTable,
                               aToSchema, nToSchema, !schemaChanged);
    }
    return rc;
  }
  if( pTable->pFromSchema ){
    rc = patchSchemaLoad(pTable->pFromSchema,&from);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( pTable->pToSchema ){
    rc = patchSchemaLoad(pTable->pToSchema,&to);
    if( rc!=SQLITE_OK ) goto done;
  }
  if( !pTable->pToSchema ){
    if( ePhase==PATCH_PHASE_DROP_OBJECTS ){
      rc = patchAppendAllObjectDrops(pCur, pTable->zFromName,
                                     aFromSchema, nFromSchema);
    }else if( ePhase==PATCH_PHASE_DROP_TABLE ){
      char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"",pTable->zFromName);
      if( !zSql ){ rc=SQLITE_NOMEM; goto done; }
      rc = patchAppendRow(pCur,pTable->zFromName,"schema",zSql);
      sqlite3_free(zSql);
    }
    goto done;
  }
  if( !pTable->pFromSchema ){
    int bNameTaken = findSchemaEntry(aFromSchema,nFromSchema,
                                     pTable->zToName)!=0;
    if( ePhase==(bNameTaken ? PATCH_PHASE_CREATE_FREED : PATCH_PHASE_CREATE) ){
      rc = patchAppendRow(pCur,pTable->zToName,"schema",
                          pTable->pToSchema->zSql);
    }else if( ePhase==PATCH_PHASE_DATA ){
      rc = patchAppendData(pCur,db,pTable,&from,&to,PATCH_DML_ALL);
    }else if( ePhase==PATCH_PHASE_INDEX ){
      rc = patchAppendAssociated(pCur,pTable->zToName,aToSchema,nToSchema);
    }
    goto done;
  }
  schemaChanged = strcmp(pTable->zFromName,pTable->zToName)!=0
      || strcmp(pTable->pFromSchema->zSql,pTable->pToSchema->zSql)!=0;
  if( schemaChanged ){
    rc = patchNativeAlter(pTable,&from,&to,&zNativeAlter,&iAddedDefault);
    if( rc!=SQLITE_OK ) goto done;
    bRebuild = !zNativeAlter
            || pTable->pFromTable->flags!=pTable->pToTable->flags;
  }
  switch( ePhase ){
    case PATCH_PHASE_DROP_OBJECTS:
      if( !bRebuild ){
        rc = patchAppendObjectDrops(pCur,pTable->zFromName,
                aFromSchema,nFromSchema,aToSchema,nToSchema);
      }else{
        rc = patchAppendAllObjectDrops(pCur,pTable->zFromName,
                aFromSchema,nFromSchema);
      }
      break;
    case PATCH_PHASE_ALTER:
      if( !bRebuild && schemaChanged ){
        rc = patchAppendRow(pCur,pTable->zToName,"schema",zNativeAlter);
      }
      break;
    case PATCH_PHASE_DROP_TABLE:
      if( bRebuild ){
        char *zSql = sqlite3_mprintf("DROP TABLE \"%w\"", pTable->zFromName);
        if( !zSql ){ rc = SQLITE_NOMEM; goto done; }
        rc = patchAppendRow(pCur, pTable->zToName, "schema", zSql);
        sqlite3_free(zSql);
      }
      break;
    case PATCH_PHASE_CREATE_FREED:
      if( bRebuild ){
        rc = patchAppendRow(pCur, pTable->zToName, "schema",
                            pTable->pToSchema->zSql);
      }
      break;
    case PATCH_PHASE_DATA_DEL_PRE:
      if( !bRebuild && nFkEdge>0 && (bAnyFkUnique || pTable->bHasUnique) ){
        int bSwapMod = 0;
        rc = patchShouldSwapModifies(db, pTable, &from, &to, &bSwapMod);
        if( rc==SQLITE_OK ){
          rc = patchAppendData(pCur, db, pTable, &from, &to,
                               bSwapMod ? PATCH_DML_DELETE_AND_MOD
                                        : PATCH_DML_DELETE);
        }
      }
      break;
    case PATCH_PHASE_DATA:
      if( bRebuild ){
        rc = patchAppendAllData(pCur,db,pTable,&to);
      }else if( nFkEdge>0 || pTable->bHasUnique ){
        int bSwapMod = 0;
        rc = patchShouldSwapModifies(db, pTable, &from, &to, &bSwapMod);
        if( rc==SQLITE_OK && !(nFkEdge>0) ){
          rc = patchAppendData(pCur, db, pTable, &from, &to,
                               bSwapMod ? PATCH_DML_DELETE_AND_MOD
                                        : PATCH_DML_DELETE);
        }
        if( rc==SQLITE_OK && !bSwapMod ){
          rc = patchAppendData(pCur, db, pTable, &from, &to, PATCH_DML_UPDATE);
        }
        if( rc==SQLITE_OK && iAddedDefault>=0 ){
          rc = patchAppendDefaultNulls(pCur, db, pTable, &from, &to,
                                       iAddedDefault);
        }
        if( rc==SQLITE_OK ){
          rc = patchAppendData(pCur, db, pTable, &from, &to,
                               bSwapMod ? PATCH_DML_INSERT_AND_MOD
                                        : PATCH_DML_INSERT);
        }
      }else{
        rc = patchAppendData(pCur,db,pTable,&from,&to,PATCH_DML_ALL);
        if( rc==SQLITE_OK && iAddedDefault>=0 ){
          rc = patchAppendDefaultNulls(pCur,db,pTable,&from,&to,iAddedDefault);
        }
      }
      break;
    case PATCH_PHASE_DATA_DEL_POST:
      if( !bRebuild && nFkEdge>0 && !bAnyFkUnique && !pTable->bHasUnique ){
        rc = patchAppendData(pCur, db, pTable, &from, &to, PATCH_DML_DELETE);
      }
      break;
    case PATCH_PHASE_INDEX:
      if( bRebuild ){
        rc = patchAppendAssociated(pCur,pTable->zToName,aToSchema,nToSchema);
      }else{
        rc = patchAppendIndexCreates(pCur,pTable->zToName,
                aFromSchema,nFromSchema,aToSchema,nToSchema);
      }
      break;
    default:
      break;
  }
done:
  sqlite3_free(zNativeAlter);
  patchSchemaClear(&from);
  patchSchemaClear(&to);
  return rc;
}

static int patchTableUnchanged(
  const PatchTable *pTable,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema
){
  if( pTable->isVirtual ){
    return pTable->pFromSchema && pTable->pToSchema
        && strcmp(pTable->zFromName,pTable->zToName)==0
        && strcmp(pTable->pFromSchema->zSql,pTable->pToSchema->zSql)==0
        && !pTable->vtabDataChanged
        && !patchObjectsDiffer(pTable->zToName,aFromSchema,nFromSchema,
                               aToSchema,nToSchema);
  }
  return pTable->pFromSchema && pTable->pToSchema
      && strcmp(pTable->zFromName,pTable->zToName)==0
      && strcmp(pTable->pFromSchema->zSql,pTable->pToSchema->zSql)==0
      && prollyHashCompare(&pTable->pFromTable->root,
                           &pTable->pToTable->root)==0
      && !patchObjectsDiffer(pTable->zToName,aFromSchema,nFromSchema,
                             aToSchema,nToSchema);
}

/* Replaying a DROP deletes the object's statistics rows, even when the
** patch re-creates the object and both ends hold the same statistics. */
static int patchDropsObject(PatchCursor *pCur){
  int i;
  for(i=0; i<pCur->row.nRows; i++){
    if( strcmp(pCur->aRow[i].zType,"schema")==0
     && sqlite3_strnicmp(pCur->aRow[i].zSql,"DROP ",5)==0 ) return 1;
  }
  return 0;
}

/* Return whether any CREATE statement already emitted in pCur creates
** sqlite_sequence (i.e. creates an AUTOINCREMENT table). */
static int patchHasCreatedSequence(PatchCursor *pCur, int *pbCreated){
  sqlite3 *tmp = 0;
  int i, hasCreate = 0, rc = SQLITE_OK;
  *pbCreated = 0;
  for(i=0; i<pCur->row.nRows; i++){
    if( strcmp(pCur->aRow[i].zType, "schema")==0
     && sqlite3_strnicmp(pCur->aRow[i].zSql, "CREATE ", 7)==0 ){
      hasCreate = 1;
      break;
    }
  }
  if( !hasCreate ) return SQLITE_OK;
  rc = doltliteOpenSchemaScratchDb(0, &tmp);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<pCur->row.nRows; i++){
    if( strcmp(pCur->aRow[i].zType, "schema")!=0 ) continue;
    if( sqlite3_strnicmp(pCur->aRow[i].zSql, "CREATE ", 7)!=0 ) continue;
    rc = sqlite3_exec(tmp, pCur->aRow[i].zSql, 0, 0, 0);
    if( rc==SQLITE_NOMEM ) break;
    rc = SQLITE_OK;
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_exec(tmp, "SELECT 1 FROM main.sqlite_schema LIMIT 1", 0, 0, 0);
    if( rc==SQLITE_OK && sqlite3FindTable(tmp, "sqlite_sequence", "main") ){
      *pbCreated = 1;
    }
  }
  sqlite3_close(tmp);
  return rc;
}

/* SQLite's own bookkeeping tables are versioned but cannot be created by
** name, so a change replaces the whole content of the one the replaying
** database already has. */
static int patchAppendSystemTable(
  PatchCursor *pCur,
  sqlite3 *db,
  const char *zName,
  const char *zCreate,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  struct TableEntry *aFromTable, int nFromTable,
  struct TableEntry *aToTable, int nToTable,
  int *pbStat
){
  struct TableEntry *pFrom = doltliteFindTableByName(aFromTable,nFromTable,zName);
  struct TableEntry *pTo = doltliteFindTableByName(aToTable,nToTable,zName);
  int bStat = sqlite3_strnicmp(zName,"sqlite_stat",11)==0;
  SchemaEntry entry;
  PatchTable table;
  PatchSchema to;
  char *zSql;
  int rc = SQLITE_OK;
  if( !pFrom && !pTo ) return SQLITE_OK;
  if( pFrom && pTo && prollyHashCompare(&pFrom->root,&pTo->root)==0
   && !patchDropsObject(pCur) ){
    return SQLITE_OK;
  }
  if( !pTo ){
    if( !bStat ) return SQLITE_OK;
    zSql = sqlite3_mprintf("DROP TABLE \"%w\"",zName);
    if( !zSql ) return SQLITE_NOMEM;
    rc = patchAppendRow(pCur,zName,"schema",zSql);
    sqlite3_free(zSql);
    return rc;
  }
  if( bStat ){
    if( !pFrom ) rc = patchAppendRow(pCur,zName,"schema","ANALYZE sqlite_schema");
    *pbStat = 1;
  }else if( !pFrom ){
    int bCreated = 0;
    rc = patchHasCreatedSequence(pCur, &bCreated);
    if( rc==SQLITE_OK && !bCreated ){
      char *zTmp = 0;
      char *zCreateTmp = 0;
      char *zDropTmp = 0;
      int suffix = 0;
      do{
        sqlite3_free(zTmp);
        zTmp = sqlite3_mprintf("doltlite_patch_sequence_%d", suffix++);
      }while( zTmp && (findSchemaEntry(aFromSchema, nFromSchema, zTmp)
                    || findSchemaEntry(aToSchema, nToSchema, zTmp)) );
      if( !zTmp ) return SQLITE_NOMEM;
      zCreateTmp = sqlite3_mprintf(
          "CREATE TABLE \"%w\"(id INTEGER PRIMARY KEY AUTOINCREMENT)", zTmp);
      zDropTmp = sqlite3_mprintf("DROP TABLE \"%w\"", zTmp);
      sqlite3_free(zTmp);
      if( !zCreateTmp || !zDropTmp ){
        sqlite3_free(zCreateTmp);
        sqlite3_free(zDropTmp);
        return SQLITE_NOMEM;
      }
      rc = patchAppendRow(pCur, zName, "schema", zCreateTmp);
      if( rc==SQLITE_OK ){
        rc = patchAppendRow(pCur, zName, "schema", zDropTmp);
      }
      sqlite3_free(zCreateTmp);
      sqlite3_free(zDropTmp);
    }
  }
  if( rc!=SQLITE_OK ) return rc;
  zSql = sqlite3_mprintf("DELETE FROM \"%w\"",zName);
  if( !zSql ) return SQLITE_NOMEM;
  rc = patchAppendRow(pCur,zName,"data",zSql);
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ) return rc;
  memset(&entry,0,sizeof(entry));
  entry.zName = (char*)"t";
  entry.zSql = (char*)zCreate;
  rc = patchSchemaLoad(&entry,&to);
  if( rc!=SQLITE_OK ) return rc;
  memset(&table,0,sizeof(table));
  table.pToTable = pTo;
  table.pToSchema = &entry;
  table.zToName = zName;
  rc = patchAppendAllData(pCur,db,&table,&to);
  patchSchemaClear(&to);
  return rc;
}

static int patchAppendSystem(
  PatchCursor *pCur,
  sqlite3 *db,
  const char *zFilter,
  const ProllyHash *pFromCat,
  const ProllyHash *pToCat,
  SchemaEntry *aFromSchema, int nFromSchema,
  SchemaEntry *aToSchema, int nToSchema,
  struct TableEntry *aFromTable, int nFromTable,
  struct TableEntry *aToTable, int nToTable,
  int *pFound
){
  static const struct { const char *zName; const char *zCreate; } aSys[] = {
    { "sqlite_sequence", "CREATE TABLE t(name,seq)" },
    { "sqlite_stat1", "CREATE TABLE t(tbl,idx,stat)" },
    { "sqlite_stat4", "CREATE TABLE t(tbl,idx,neq,nlt,ndlt,sample)" },
  };
  int bStat = 0;
  int rc = SQLITE_OK;
  int i;
  for(i=0; rc==SQLITE_OK && i<ArraySize(aSys); i++){
    if( zFilter && sqlite3_stricmp(zFilter,aSys[i].zName)!=0 ) continue;
    if( zFilter ) *pFound = 1;
    rc = patchAppendSystemTable(pCur,db,aSys[i].zName,aSys[i].zCreate,
            aFromSchema,nFromSchema,aToSchema,nToSchema,
            aFromTable,nFromTable,aToTable,nToTable,&bStat);
  }
  if( rc==SQLITE_OK && bStat ){
    rc = patchAppendRow(pCur,"sqlite_stat1","schema","ANALYZE sqlite_schema");
  }
  if( rc==SQLITE_OK && !zFilter ){
    u32 aFrom[2] = {0,0};
    u32 aTo[2] = {0,0};
    static const char *const azMeta[] = { "user_version", "application_id" };
    rc = doltliteCatalogReadMeta(db,pFromCat,&aFrom[0],&aFrom[1]);
    if( rc==SQLITE_OK ) rc = doltliteCatalogReadMeta(db,pToCat,&aTo[0],&aTo[1]);
    for(i=0; rc==SQLITE_OK && i<2; i++){
      char zSql[64];
      if( aFrom[i]==aTo[i] ) continue;
      sqlite3_snprintf(sizeof(zSql),zSql,"PRAGMA %s=%d",azMeta[i],(int)aTo[i]);
      rc = patchAppendRow(pCur,"","schema",zSql);
    }
  }
  return rc;
}

static const char patchSchemaSql[] =
  "CREATE TABLE x("
  "statement_order INTEGER,"
  "from_commit_hash TEXT,"
  "to_commit_hash TEXT,"
  "table_name TEXT,"
  "diff_type TEXT,"
  "statement TEXT,"
  "arg1 TEXT HIDDEN,"
  "arg2 TEXT HIDDEN,"
  "arg3 TEXT HIDDEN)";

static int patchBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  int i, iFrom=-1, iTo=-1, iTable=-1, iType=-1, iArg=1;
  (void)pVtab;
  if( !doltliteVtabArgUsable(pInfo, 6)
   || !doltliteVtabArgUsable(pInfo, 7)
   || !doltliteVtabArgUsable(pInfo, 8) ) return SQLITE_CONSTRAINT;
  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable
     || pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    switch( pInfo->aConstraint[i].iColumn ){
      case 4:
        if( doltliteVtabConstraintIsBinary(pInfo, i) ){
          iType=i;
        }
        break;
      case 6: iFrom=i; break;
      case 7: iTo=i; break;
      case 8: iTable=i; break;
    }
  }
  if( iFrom>=0 ){
    pInfo->aConstraintUsage[iFrom].argvIndex=iArg++;
    pInfo->aConstraintUsage[iFrom].omit=1;
  }
  if( iTo>=0 ){
    pInfo->aConstraintUsage[iTo].argvIndex=iArg++;
    pInfo->aConstraintUsage[iTo].omit=1;
  }
  if( iTable>=0 ){
    pInfo->aConstraintUsage[iTable].argvIndex=iArg++;
    pInfo->aConstraintUsage[iTable].omit=1;
  }
  if( iType>=0 ){
    pInfo->aConstraintUsage[iType].argvIndex=iArg++;
    pInfo->aConstraintUsage[iType].omit=0;
  }
  pInfo->idxNum=(iFrom>=0?1:0)|(iTo>=0?2:0)|(iTable>=0?4:0)|(iType>=0?8:0);
  pInfo->estimatedCost=1000.0;
  return SQLITE_OK;
}

static int patchClose(sqlite3_vtab_cursor *pCursor){
  PatchCursor *pCur=(PatchCursor*)pCursor;
  patchRowsClear(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int patchFilter(sqlite3_vtab_cursor *pCursor, int idxNum,
    const char *idxStr, int argc, sqlite3_value **argv){
  PatchCursor *pCur=(PatchCursor*)pCursor;
  DoltliteSimpleVtab *pVtab=(DoltliteSimpleVtab*)pCursor->pVtab;
  const char *zFilter=0;
  const char *zTypeFilter=0;
  DoltliteRefRangeOpts opts;
  DoltliteRefRange range;
  ProllyHash fromCat,toCat;
  SchemaEntry *aFromSchema=0,*aToSchema=0;
  struct TableEntry *aFromTable=0,*aToTable=0;
  PatchTable *aTable=0;
  int nFromSchema=0,nToSchema=0,nFromTable=0,nToTable=0,nTable=0;
  int nFkEdge=0,bAnyFkUnique=0;
  int nTvArgs,i,ePhase,found=0,rc=SQLITE_OK;
  int bTypeFilter=(idxNum&8)!=0;
  ChunkStore *cs=doltliteGetChunkStore(pVtab->db);
  ProllyCache *pCache=doltliteGetCache(pVtab->db);
  (void)idxStr;
  patchRowsClear(pCur);
  if( !cs ) return SQLITE_OK;
  nTvArgs=((idxNum&1)?1:0)+((idxNum&2)?1:0)+((idxNum&4)?1:0);
  if( bTypeFilter && nTvArgs<argc ){
    sqlite3_value *pTypeVal=argv[nTvArgs];
    const char *zType = 0;
    rc = doltliteValueText(pTypeVal, &zType);
    if( rc!=SQLITE_OK ) return rc;
    if( zType && !doltliteValueHasNul(pTypeVal) ){
      zTypeFilter = zType;
    }
  }
  opts.zVtabPrefix = "dolt_patch";
  opts.zVtabSuffix = 0;
  opts.eErrStyle = DOLTLITE_RANGE_ERR_PATCH;
  opts.flags = DOLTLITE_RANGE_F_TABLE_ARG | DOLTLITE_RANGE_F_LABELS;
  rc = doltliteResolveRefRange(pVtab->db, &pVtab->base, idxNum & 7,
                               nTvArgs<argc ? nTvArgs : argc, argv,
                               &opts, &range);
  if( rc!=SQLITE_OK ) goto done;
  fromCat = range.from.catHash;
  toCat = range.to.catHash;
  zFilter = range.zTableFilter;
  pCur->zFrom = sqlite3_mprintf("%s", range.from.zLabel);
  pCur->zTo = sqlite3_mprintf("%s", range.to.zLabel);
  if( !pCur->zFrom || !pCur->zTo ){ rc = SQLITE_NOMEM; goto done; }
  rc=doltliteLoadCatalog(pVtab->db,&fromCat,&aFromTable,&nFromTable,0);
  if( rc==SQLITE_OK ) rc=doltliteLoadCatalog(pVtab->db,&toCat,&aToTable,&nToTable,0);
  if( rc==SQLITE_OK ) rc=loadSchemaFromCatalog(pVtab->db,cs,pCache,&fromCat,
                                               &aFromSchema,&nFromSchema);
  if( rc==SQLITE_OK ) rc=loadSchemaFromCatalog(pVtab->db,cs,pCache,&toCat,
                                               &aToSchema,&nToSchema);
  if( rc==SQLITE_OK ) rc=patchBuildTables(pVtab->db,aFromSchema,nFromSchema,
      aToSchema,nToSchema,aFromTable,nFromTable,aToTable,nToTable,&aTable,&nTable);
  if( rc==SQLITE_OK ) rc=patchOrderTables(aTable,nTable,
      aFromSchema,nFromSchema,aToSchema,nToSchema,&nFkEdge,&bAnyFkUnique);
  if( rc==SQLITE_OK ){
    rc=patchAppendViewTriggers(pCur,zFilter,aFromSchema,nFromSchema,
                               aToSchema,nToSchema,1,&found);
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendViewObjects(pCur,zFilter,aFromSchema,nFromSchema,
                              aToSchema,nToSchema,1,&found);
  }
  for(ePhase=0; ePhase<PATCH_NPHASE; ePhase++){
    int bReverse;
    if( nFkEdge==0
     && (ePhase==PATCH_PHASE_DATA_DEL_PRE || ePhase==PATCH_PHASE_DATA_DEL_POST) ){
      continue;
    }
    if( bAnyFkUnique && ePhase==PATCH_PHASE_DATA_DEL_POST ){
      continue;
    }
    bReverse = nFkEdge>0
        && (ePhase==PATCH_PHASE_DROP_TABLE
         || ePhase==PATCH_PHASE_DATA_DEL_PRE
         || ePhase==PATCH_PHASE_DATA_DEL_POST);
    for(i = bReverse ? nTable-1 : 0;
        rc==SQLITE_OK && (bReverse ? i>=0 : i<nTable);
        i += bReverse ? -1 : 1){
      if( zFilter && (!aTable[i].zFromName
                   || sqlite3_stricmp(zFilter,aTable[i].zFromName)!=0)
                  && (!aTable[i].zToName
                   || sqlite3_stricmp(zFilter,aTable[i].zToName)!=0) ){
        continue;
      }
      found=1;
      rc=patchGenerateTable(pCur,pVtab->db,&aTable[i],aToTable,nToTable,
                            aFromSchema,nFromSchema,
                            aToSchema,nToSchema,ePhase,nFkEdge,bAnyFkUnique);
    }
  }
  /* Recreate triggers after all table data, or replayed DML would fire them. */
  for(i=0; rc==SQLITE_OK && i<nTable; i++){
    if( zFilter && (!aTable[i].zFromName
                 || sqlite3_stricmp(zFilter,aTable[i].zFromName)!=0)
                && (!aTable[i].zToName
                 || sqlite3_stricmp(zFilter,aTable[i].zToName)!=0) ){
      continue;
    }
    if( patchTableUnchanged(&aTable[i],aFromSchema,nFromSchema,
                            aToSchema,nToSchema) ) continue;
    rc=patchAppendTargetTriggers(pCur,&aTable[i],aToSchema,nToSchema);
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendViewObjects(pCur,zFilter,aFromSchema,nFromSchema,
                              aToSchema,nToSchema,0,&found);
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendViewTriggers(pCur,zFilter,aFromSchema,nFromSchema,
                               aToSchema,nToSchema,0,&found);
  }
  /* Emit deferred external-content FTS rebuilds after views are created. */
  for(i=0; rc==SQLITE_OK && i<nTable; i++){
    if( aTable[i].vtabNeedsRebuild ){
      char *zReb = sqlite3_mprintf("INSERT INTO \"%w\"(\"%w\") VALUES('rebuild')",
                                   aTable[i].zToName, aTable[i].zToName);
      if( !zReb ){ rc = SQLITE_NOMEM; break; }
      rc = patchAppendRow(pCur, aTable[i].zToName, "data", zReb);
      sqlite3_free(zReb);
    }
  }
  if( rc==SQLITE_OK ){
    rc=patchAppendSystem(pCur,pVtab->db,zFilter,&fromCat,&toCat,
                         aFromSchema,nFromSchema,aToSchema,nToSchema,
                         aFromTable,nFromTable,aToTable,nToTable,&found);
  }
  if( rc==SQLITE_OK && zFilter && !found ){
    patchSetError(&pVtab->base,"dolt_patch: table '%s' does not exist",zFilter);
    rc=SQLITE_ERROR;
  }
  if( rc==SQLITE_OK && bTypeFilter ){
    int iRead, iWrite=0;
    for(iRead=0; iRead<pCur->row.nRows; iRead++){
      PatchRow *pRow=&pCur->aRow[iRead];
      if( zTypeFilter && strcmp(pRow->zType,zTypeFilter)==0 ){
        if( iWrite!=iRead ){
          pCur->aRow[iWrite]=*pRow;
          memset(pRow,0,sizeof(*pRow));
        }
        iWrite++;
      }else{
        sqlite3_free(pRow->zTable);
        sqlite3_free(pRow->zType);
        sqlite3_free(pRow->zSql);
        memset(pRow,0,sizeof(*pRow));
      }
    }
    pCur->row.nRows=iWrite;
  }
done:
  sqlite3_free(aTable);
  freeSchemaEntries(aFromSchema,nFromSchema);
  freeSchemaEntries(aToSchema,nToSchema);
  doltliteFreeCatalog(aFromTable,nFromTable);
  doltliteFreeCatalog(aToTable,nToTable);
  return rc;
}

static int patchColumn(sqlite3_vtab_cursor *p, sqlite3_context *ctx, int iCol){
  PatchCursor *c=(PatchCursor*)p;
  PatchRow *r=&c->aRow[c->row.iRow];
  switch(iCol){
    case 0: sqlite3_result_int64(ctx,c->row.iRow+1); break;
    case 1: sqlite3_result_text(ctx,c->zFrom,-1,SQLITE_TRANSIENT); break;
    case 2: sqlite3_result_text(ctx,c->zTo,-1,SQLITE_TRANSIENT); break;
    case 3: sqlite3_result_text(ctx,r->zTable,-1,SQLITE_TRANSIENT); break;
    case 4: sqlite3_result_text(ctx,r->zType,-1,SQLITE_TRANSIENT); break;
    case 5: sqlite3_result_text(ctx,r->zSql,-1,SQLITE_TRANSIENT); break;
  }
  return SQLITE_OK;
}
static int patchRowid(sqlite3_vtab_cursor *p, sqlite3_int64 *pRowid){
  PatchCursor *c=(PatchCursor*)p;
  PatchRow *r=&c->aRow[c->row.iRow];
  u64 h=DOLTLITE_FNV1A_OFFSET;
  h=doltliteFnv1aStr(h, c->zFrom);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, c->zTo);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, r->zTable);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, r->zType);
  h=doltliteFnv1aSep(h);
  h=doltliteFnv1aStr(h, r->zSql);
  *pRowid=doltliteFnv1aRowid(h);
  return SQLITE_OK;
}

static const DoltliteSimpleVtabSpec patchVtabSpec = {
  patchSchemaSql,
  sizeof(PatchCursor)
};

static sqlite3_module patchModule = {
  0,0,doltliteVtabConnectSpec,patchBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,patchClose,patchFilter,
  doltliteRowCursorNext,doltliteRowCursorEof,patchColumn,patchRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

int doltlitePatchRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db,"dolt_patch",&patchModule,
                                      (void*)&patchVtabSpec);
}

#endif
