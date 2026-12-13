#ifdef DOLTLITE_PROLLY

#include "doltlite_json.h"
#include <string.h>

static int dlJsonParseBuf(
  const u8 *pBuf, int nBuf, int bJsonb, DoltliteJsonDoc *pDoc
){
  if( !pBuf || nBuf<=0 ) return SQLITE_ERROR;
  if( bJsonb ){
    return doltliteJsonParseJsonb(pBuf, nBuf, pDoc);
  }
  return doltliteJsonParseText((const char*)pBuf, nBuf, pDoc);
}

static int dlJsonMergeEmitKey(
  const char *zKey, int nKey, int bNeedComma,
  sqlite3_str *pStrOut, DoltliteJsonBuf *pJsonbOut
){
  if( pStrOut ){
    if( bNeedComma ) sqlite3_str_appendchar(pStrOut, 1, ',');
    doltliteJsonEmitStringText(zKey, nKey, pStrOut);
    sqlite3_str_appendchar(pStrOut, 1, ':');
    return sqlite3_str_errcode(pStrOut);
  }
  doltliteJsonbAppendString(pJsonbOut, zKey, nKey);
  return pJsonbOut->rc;
}

static int dlJsonMergeEmitVal(
  const DoltliteJsonDoc *pDoc, int iNode,
  sqlite3_str *pStrOut, DoltliteJsonBuf *pJsonbOut
){
  if( pStrOut ){
    return doltliteJsonEmitText(pDoc, iNode, pStrOut);
  }
  return doltliteJsonEmitJsonbNode(pDoc, iNode, pJsonbOut);
}

static int dlJsonMergeObj(
  const DoltliteJsonDoc *pB, int iB,
  const DoltliteJsonDoc *pO, int iO,
  const DoltliteJsonDoc *pT, int iT,
  int iDepth,
  sqlite3_str *pStrOut,
  DoltliteJsonBuf *pJsonbOut,
  int *pbConflict
){
  const DoltliteJsonNode *nB = &pB->aNode[iB];
  const DoltliteJsonNode *nO = &pO->aNode[iO];
  const DoltliteJsonNode *nT = &pT->aNode[iT];
  int ib = 0, io = 0, it = 0;
  int nb = nB->u.obj.nMember;
  int no = nO->u.obj.nMember;
  int nt = nT->u.obj.nMember;
  int nEmitted = 0;
  int iStart = 0;
  int rc = SQLITE_OK;

  if( iDepth > DOLTLITE_JSON_MAX_DEPTH ){
    *pbConflict = 1;
    return SQLITE_OK;
  }

  if( pStrOut ){
    sqlite3_str_appendchar(pStrOut, 1, '{');
    rc = sqlite3_str_errcode(pStrOut);
  }else{
    iStart = doltliteJsonbBeginContainer(pJsonbOut, DLJSONB_OBJECT);
    rc = pJsonbOut->rc;
  }

  while( (ib<nb || io<no || it<nt) && rc==SQLITE_OK && !*pbConflict ){
    const DoltliteJsonMember *mB = ib<nb ? &pB->aMember[nB->u.obj.iFirst+ib] : 0;
    const DoltliteJsonMember *mO = io<no ? &pO->aMember[nO->u.obj.iFirst+io] : 0;
    const DoltliteJsonMember *mT = it<nt ? &pT->aMember[nT->u.obj.iFirst+it] : 0;
    const char *zKey = 0;
    int nKey = 0;
    int hasB = 0, hasO = 0, hasT = 0;
    int vB = -1, vO = -1, vT = -1;
    int bOursEqBase, bTheirsEqBase;

    if( mB ){
      zKey = pB->zStr + mB->iKeyOff;
      nKey = mB->nKey;
    }
    if( mO && (!zKey || doltliteJsonKeyCmp(pO->zStr + mO->iKeyOff, mO->nKey,
                                           zKey, nKey) < 0) ){
      zKey = pO->zStr + mO->iKeyOff;
      nKey = mO->nKey;
    }
    if( mT && (!zKey || doltliteJsonKeyCmp(pT->zStr + mT->iKeyOff, mT->nKey,
                                           zKey, nKey) < 0) ){
      zKey = pT->zStr + mT->iKeyOff;
      nKey = mT->nKey;
    }

    if( mB && doltliteJsonKeyCmp(pB->zStr + mB->iKeyOff, mB->nKey,
                                 zKey, nKey)==0 ){
      hasB = 1; vB = mB->iVal; ib++;
    }
    if( mO && doltliteJsonKeyCmp(pO->zStr + mO->iKeyOff, mO->nKey,
                                 zKey, nKey)==0 ){
      hasO = 1; vO = mO->iVal; io++;
    }
    if( mT && doltliteJsonKeyCmp(pT->zStr + mT->iKeyOff, mT->nKey,
                                 zKey, nKey)==0 ){
      hasT = 1; vT = mT->iVal; it++;
    }

    /* 1. Convergent: both absent or semantically equal. */
    if( !hasO && !hasT ) continue;
    if( hasO && hasT && doltliteJsonEqual(pO, vO, pT, vT) ){
      rc = dlJsonMergeEmitKey(zKey, nKey, nEmitted>0, pStrOut, pJsonbOut);
      if( rc==SQLITE_OK ) rc = dlJsonMergeEmitVal(pO, vO, pStrOut, pJsonbOut);
      nEmitted++;
      continue;
    }

    bOursEqBase = (!hasB && !hasO)
        || (hasB && hasO && doltliteJsonEqual(pB, vB, pO, vO));
    if( bOursEqBase ){
      if( hasT ){
        rc = dlJsonMergeEmitKey(zKey, nKey, nEmitted>0, pStrOut, pJsonbOut);
        if( rc==SQLITE_OK ) rc = dlJsonMergeEmitVal(pT, vT, pStrOut, pJsonbOut);
        nEmitted++;
      }
      continue;
    }

    bTheirsEqBase = (!hasB && !hasT)
        || (hasB && hasT && doltliteJsonEqual(pB, vB, pT, vT));
    if( bTheirsEqBase ){
      if( hasO ){
        rc = dlJsonMergeEmitKey(zKey, nKey, nEmitted>0, pStrOut, pJsonbOut);
        if( rc==SQLITE_OK ) rc = dlJsonMergeEmitVal(pO, vO, pStrOut, pJsonbOut);
        nEmitted++;
      }
      continue;
    }

    /* 4. Both sides modified an existing object key: recurse. */
    if( hasB && hasO && hasT
     && pB->aNode[vB].eType==DLJSON_OBJECT
     && pO->aNode[vO].eType==DLJSON_OBJECT
     && pT->aNode[vT].eType==DLJSON_OBJECT ){
      rc = dlJsonMergeEmitKey(zKey, nKey, nEmitted>0, pStrOut, pJsonbOut);
      if( rc==SQLITE_OK ){
        rc = dlJsonMergeObj(pB, vB, pO, vO, pT, vT, iDepth + 1,
                            pStrOut, pJsonbOut, pbConflict);
      }
      nEmitted++;
      continue;
    }

    *pbConflict = 1;
  }

  if( rc==SQLITE_OK && !*pbConflict ){
    if( pStrOut ){
      sqlite3_str_appendchar(pStrOut, 1, '}');
      rc = sqlite3_str_errcode(pStrOut);
    }else{
      doltliteJsonbEndContainer(pJsonbOut, iStart);
      rc = pJsonbOut->rc;
    }
  }
  return rc;
}

static int doltliteJsonThreeWayMerge(
  const u8 *pBase, int nBase, int bBaseJsonb,
  const u8 *pOurs, int nOurs, int bOursJsonb,
  const u8 *pTheirs, int nTheirs, int bTheirsJsonb,
  int *pbMerged,
  u8 **ppOut, int *pnOut, int *pbOutJsonb
){
  DoltliteJsonDoc docB, docO, docT;
  sqlite3_str *pStr = 0;
  DoltliteJsonBuf jbuf;
  int bConflict = 0;
  int bOutJsonb = bOursJsonb ? 1 : 0;
  int rc;

  *pbMerged = 0;
  *ppOut = 0;
  *pnOut = 0;
  *pbOutJsonb = 0;
  doltliteJsonDocInit(&docB);
  doltliteJsonDocInit(&docO);
  doltliteJsonDocInit(&docT);
  memset(&jbuf, 0, sizeof(jbuf));

  rc = dlJsonParseBuf(pBase, nBase, bBaseJsonb, &docB);
  if( rc==SQLITE_OK ) rc = dlJsonParseBuf(pOurs, nOurs, bOursJsonb, &docO);
  if( rc==SQLITE_OK ) rc = dlJsonParseBuf(pTheirs, nTheirs, bTheirsJsonb, &docT);
  if( rc!=SQLITE_OK ){
    rc = (rc==SQLITE_NOMEM) ? SQLITE_NOMEM : SQLITE_OK;
    goto done;
  }

  if( docB.aNode[docB.iRoot].eType!=DLJSON_OBJECT
   || docO.aNode[docO.iRoot].eType!=DLJSON_OBJECT
   || docT.aNode[docT.iRoot].eType!=DLJSON_OBJECT ){
    if( doltliteJsonEqual(&docO, docO.iRoot, &docT, docT.iRoot) ){
      *pbMerged = 1;
    }
    goto done;
  }

  if( !bOutJsonb ){
    pStr = sqlite3_str_new(0);
    if( !pStr ){
      rc = SQLITE_NOMEM;
      goto done;
    }
  }

  rc = dlJsonMergeObj(&docB, docB.iRoot, &docO, docO.iRoot, &docT, docT.iRoot,
                      0, pStr, bOutJsonb ? &jbuf : 0, &bConflict);
  if( rc==SQLITE_OK && !bConflict ){
    if( bOutJsonb ){
      *ppOut = jbuf.a;
      *pnOut = jbuf.n;
      jbuf.a = 0;
    }else{
      *pnOut = sqlite3_str_length(pStr);
      *ppOut = (u8*)sqlite3_str_finish(pStr);
      pStr = 0;
      if( !*ppOut ){
        *pnOut = 0;
        rc = SQLITE_NOMEM;
        goto done;
      }
    }
    *pbOutJsonb = bOutJsonb;
    *pbMerged = 1;
  }

done:
  if( pStr ) sqlite3_free(sqlite3_str_finish(pStr));
  doltliteJsonBufFree(&jbuf);
  doltliteJsonDocFree(&docB);
  doltliteJsonDocFree(&docO);
  doltliteJsonDocFree(&docT);
  return rc;
}

static int doltliteJsonBytesEqual(
  const u8 *pA, int nA, int bAJsonb,
  const u8 *pB, int nB, int bBJsonb,
  int *pbEqual
){
  DoltliteJsonDoc docA, docB;
  int rc;

  *pbEqual = 0;
  doltliteJsonDocInit(&docA);
  doltliteJsonDocInit(&docB);
  rc = dlJsonParseBuf(pA, nA, bAJsonb, &docA);
  if( rc==SQLITE_OK ) rc = dlJsonParseBuf(pB, nB, bBJsonb, &docB);
  if( rc==SQLITE_OK ){
    *pbEqual = doltliteJsonEqual(&docA, docA.iRoot, &docB, docB.iRoot);
  }else if( rc!=SQLITE_NOMEM ){
    rc = SQLITE_OK;
  }
  doltliteJsonDocFree(&docA);
  doltliteJsonDocFree(&docB);
  return rc;
}

static int doltliteColumnIsJson(Table *pTab, int iField){
  int iCol;
  const char *zType;
  if( !pTab || iField<0 || iField>=pTab->nNVCol ) return 0;
  if( HasRowid(pTab) ){
    iCol = sqlite3StorageColumnToTable(pTab, iField);
  }else{
    Index *pPk = sqlite3PrimaryKeyIndex(pTab);
    if( !pPk || iField>=pPk->nColumn ) return 0;
    iCol = pPk->aiColumn[iField];
  }
  if( iCol<0 || iCol>=pTab->nCol ) return 0;
  zType = sqlite3ColumnType(&pTab->aCol[iCol], "");
  return zType!=0 && (sqlite3StrICmp(zType, "JSON")==0
                   || sqlite3StrICmp(zType, "JSONB")==0);
}

static int dlFieldIsJsonBytes(u64 st, int *pbJsonb){
  if( st<12 ) return 0;
  *pbJsonb = ((st & 1)==0) ? 1 : 0;
  return 1;
}

int doltliteMergeJsonCell(
  Table *pTab, int iField,
  int bHasBase, u64 stB, const u8 *pRecB, int offB, int lenB,
  u64 stO, const u8 *pRecO, int offO, int lenO,
  u64 stT, const u8 *pRecT, int offT, int lenT,
  int *pbMerged, u8 **ppOut, u64 *pOutSt, int *pOutLen
){
  int bOJsonb = 0, bTJsonb = 0, bBJsonb = 0;
  int bEqual = 0, bOutJsonb = 0, rc;

  *pbMerged = 0;
  *ppOut = 0;
  *pOutSt = 0;
  *pOutLen = 0;

  if( !doltliteColumnIsJson(pTab, iField) ) return SQLITE_OK;
  if( !dlFieldIsJsonBytes(stO, &bOJsonb) || !dlFieldIsJsonBytes(stT, &bTJsonb) ){
    return SQLITE_OK;
  }

  if( bHasBase && dlFieldIsJsonBytes(stB, &bBJsonb) ){
    rc = doltliteJsonThreeWayMerge(
        pRecB + offB, lenB, bBJsonb,
        pRecO + offO, lenO, bOJsonb,
        pRecT + offT, lenT, bTJsonb,
        pbMerged, ppOut, pOutLen, &bOutJsonb);
    if( rc==SQLITE_OK && *pbMerged && *ppOut ){
      *pOutSt = (u64)(*pOutLen) * 2 + (bOutJsonb ? 12 : 13);
    }
    return rc;
  }

  rc = doltliteJsonBytesEqual(pRecO + offO, lenO, bOJsonb,
                              pRecT + offT, lenT, bTJsonb, &bEqual);
  if( rc==SQLITE_OK && bEqual ){
    *pbMerged = 1;
  }
  return rc;
}

#endif
