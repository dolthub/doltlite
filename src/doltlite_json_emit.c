#ifdef DOLTLITE_PROLLY

#include "doltlite_json.h"
#include "vdbeInt.h"
#include <string.h>

int doltliteJsonKeyCmp(const char *zA, int nA, const char *zB, int nB){
  int nMin = nA < nB ? nA : nB;
  int c = nMin>0 ? memcmp(zA, zB, (size_t)nMin) : 0;
  if( c!=0 ) return c;
  return nA < nB ? -1 : (nA > nB ? 1 : 0);
}

int doltliteJsonEqual(
  const DoltliteJsonDoc *pA, int iA,
  const DoltliteJsonDoc *pB, int iB
){
  const DoltliteJsonNode *nA = &pA->aNode[iA];
  const DoltliteJsonNode *nB = &pB->aNode[iB];
  int i;

  if( nA->pRawJsonb && nB->pRawJsonb
   && nA->nRawJsonb == nB->nRawJsonb
   && memcmp(nA->pRawJsonb, nB->pRawJsonb, (size_t)nA->nRawJsonb)==0 ){
    return 1;
  }

  if( nA->eType==DLJSON_INT && nB->eType==DLJSON_FLOAT ){
    return sqlite3IntFloatCompare(nA->u.iVal, nB->u.rVal)==0;
  }
  if( nA->eType==DLJSON_FLOAT && nB->eType==DLJSON_INT ){
    return sqlite3IntFloatCompare(nB->u.iVal, nA->u.rVal)==0;
  }
  if( nA->eType != nB->eType ) return 0;

  switch( nA->eType ){
    case DLJSON_NULL:
    case DLJSON_TRUE:
    case DLJSON_FALSE:
      return 1;
    case DLJSON_INT:
      return nA->u.iVal == nB->u.iVal;
    case DLJSON_FLOAT:
      return nA->u.rVal == nB->u.rVal;
    case DLJSON_STRING:
      return nA->u.str.nLen == nB->u.str.nLen
          && (nA->u.str.nLen==0
              || memcmp(pA->zStr + nA->u.str.iOff,
                        pB->zStr + nB->u.str.iOff,
                        (size_t)nA->u.str.nLen)==0);
    case DLJSON_ARRAY:
      if( nA->u.arr.nElem != nB->u.arr.nElem ) return 0;
      for(i=0; i<nA->u.arr.nElem; i++){
        if( !doltliteJsonEqual(pA, pA->aElem[nA->u.arr.iFirst + i],
                               pB, pB->aElem[nB->u.arr.iFirst + i]) ){
          return 0;
        }
      }
      return 1;
    case DLJSON_OBJECT:
      if( nA->u.obj.nMember != nB->u.obj.nMember ) return 0;
      for(i=0; i<nA->u.obj.nMember; i++){
        const DoltliteJsonMember *mA = &pA->aMember[nA->u.obj.iFirst + i];
        const DoltliteJsonMember *mB = &pB->aMember[nB->u.obj.iFirst + i];
        if( mA->nKey != mB->nKey ) return 0;
        if( mA->nKey>0 && memcmp(pA->zStr + mA->iKeyOff,
                                 pB->zStr + mB->iKeyOff,
                                 (size_t)mA->nKey)!=0 ){
          return 0;
        }
        if( !doltliteJsonEqual(pA, mA->iVal, pB, mB->iVal) ) return 0;
      }
      return 1;
  }
  return 0;
}

static int dlJsonFormatFloat(double r, char *zBuf, int nBuf, int *pbIsInt){
  *pbIsInt = 0;
  if( r==r*2.0 && r!=0.0 ){
    sqlite3_snprintf(nBuf, zBuf, "%s", r<0.0 ? "-9e999" : "9e999");
    return (int)strlen(zBuf);
  }
  if( r >= -9007199254740992.0 && r <= 9007199254740992.0 ){
    i64 iv = (i64)r;
    if( (double)iv == r ){
      *pbIsInt = 1;
      sqlite3_snprintf(nBuf, zBuf, "%lld", iv);
      return (int)strlen(zBuf);
    }
  }
  sqlite3_snprintf(nBuf, zBuf, "%!.15g", r);
  return (int)strlen(zBuf);
}

void doltliteJsonEmitStringText(const char *z, int n, sqlite3_str *pOut){
  int i, iRun = 0;
  sqlite3_str_appendchar(pOut, 1, '"');
  for(i=0; i<n; i++){
    u8 c = (u8)z[i];
    if( c=='"' || c=='\\' || c<0x20 ){
      if( i>iRun ){
        sqlite3_str_append(pOut, z + iRun, i - iRun);
      }
      if( c=='"' )       sqlite3_str_append(pOut, "\\\"", 2);
      else if( c=='\\' ) sqlite3_str_append(pOut, "\\\\", 2);
      else if( c=='\b' ) sqlite3_str_append(pOut, "\\b", 2);
      else if( c=='\f' ) sqlite3_str_append(pOut, "\\f", 2);
      else if( c=='\n' ) sqlite3_str_append(pOut, "\\n", 2);
      else if( c=='\r' ) sqlite3_str_append(pOut, "\\r", 2);
      else if( c=='\t' ) sqlite3_str_append(pOut, "\\t", 2);
      else {
        static const char zHex[] = "0123456789abcdef";
        char esc[6];
        esc[0] = '\\'; esc[1] = 'u'; esc[2] = '0'; esc[3] = '0';
        esc[4] = zHex[(c >> 4) & 0x0f];
        esc[5] = zHex[c & 0x0f];
        sqlite3_str_append(pOut, esc, 6);
      }
      iRun = i + 1;
    }
  }
  if( i>iRun ){
    sqlite3_str_append(pOut, z + iRun, i - iRun);
  }
  sqlite3_str_appendchar(pOut, 1, '"');
}

int doltliteJsonEmitText(
  const DoltliteJsonDoc *pDoc, int iNode, sqlite3_str *pOut
){
  const DoltliteJsonNode *p = &pDoc->aNode[iNode];
  char zNum[64];
  int i, rc;

  switch( p->eType ){
    case DLJSON_NULL:
      sqlite3_str_append(pOut, "null", 4);
      break;
    case DLJSON_TRUE:
      sqlite3_str_append(pOut, "true", 4);
      break;
    case DLJSON_FALSE:
      sqlite3_str_append(pOut, "false", 5);
      break;
    case DLJSON_INT:
      sqlite3_snprintf(sizeof(zNum), zNum, "%lld", p->u.iVal);
      sqlite3_str_appendall(pOut, zNum);
      break;
    case DLJSON_FLOAT: {
      int bIsInt = 0;
      int nNum = dlJsonFormatFloat(p->u.rVal, zNum, sizeof(zNum), &bIsInt);
      sqlite3_str_append(pOut, zNum, nNum);
      break;
    }
    case DLJSON_STRING:
      doltliteJsonEmitStringText(pDoc->zStr + p->u.str.iOff,
                                 p->u.str.nLen, pOut);
      break;
    case DLJSON_ARRAY:
      sqlite3_str_appendchar(pOut, 1, '[');
      for(i=0; i<p->u.arr.nElem; i++){
        if( i>0 ) sqlite3_str_appendchar(pOut, 1, ',');
        rc = doltliteJsonEmitText(pDoc, pDoc->aElem[p->u.arr.iFirst + i], pOut);
        if( rc!=SQLITE_OK ) return rc;
      }
      sqlite3_str_appendchar(pOut, 1, ']');
      break;
    case DLJSON_OBJECT:
      sqlite3_str_appendchar(pOut, 1, '{');
      for(i=0; i<p->u.obj.nMember; i++){
        const DoltliteJsonMember *m = &pDoc->aMember[p->u.obj.iFirst + i];
        if( i>0 ) sqlite3_str_appendchar(pOut, 1, ',');
        doltliteJsonEmitStringText(pDoc->zStr + m->iKeyOff, m->nKey, pOut);
        sqlite3_str_appendchar(pOut, 1, ':');
        rc = doltliteJsonEmitText(pDoc, m->iVal, pOut);
        if( rc!=SQLITE_OK ) return rc;
      }
      sqlite3_str_appendchar(pOut, 1, '}');
      break;
  }
  return sqlite3_str_errcode(pOut);
}

/* ==================== JSONB Encoder ==================== */

void doltliteJsonBufFree(DoltliteJsonBuf *pBuf){
  if( !pBuf ) return;
  sqlite3_free(pBuf->a);
  memset(pBuf, 0, sizeof(*pBuf));
}

static int dlJsonBufReserve(DoltliteJsonBuf *pBuf, int nAdd){
  int nNew;
  u8 *aNew;
  if( pBuf->rc!=SQLITE_OK ) return pBuf->rc;
  if( nAdd<=0 ) return SQLITE_OK;
  if( pBuf->n > 0x7fffffff - nAdd ){
    pBuf->rc = SQLITE_NOMEM;
    return SQLITE_NOMEM;
  }
  if( pBuf->n + nAdd <= pBuf->nAlloc ) return SQLITE_OK;
  nNew = pBuf->nAlloc ? pBuf->nAlloc * 2 : 64;
  while( nNew < pBuf->n + nAdd ){
    if( nNew > 0x3fffffff ){
      nNew = pBuf->n + nAdd;
      break;
    }
    nNew *= 2;
  }
  aNew = sqlite3_realloc64(pBuf->a, (u64)nNew);
  if( !aNew ){
    pBuf->rc = SQLITE_NOMEM;
    return SQLITE_NOMEM;
  }
  pBuf->a = aNew;
  pBuf->nAlloc = nNew;
  return SQLITE_OK;
}

static void dlJsonbAppendAtom(
  DoltliteJsonBuf *pBuf, u8 eType, const void *pPay, int nPay
){
  int nHdr;
  u8 *a;
  if( pBuf->rc!=SQLITE_OK ) return;
  if( nPay<=11 )         nHdr = 1;
  else if( nPay<=0xff )  nHdr = 2;
  else if( nPay<=0xffff ) nHdr = 3;
  else                   nHdr = 5;
  if( dlJsonBufReserve(pBuf, nHdr + nPay)!=SQLITE_OK ) return;
  a = pBuf->a + pBuf->n;
  if( nHdr==1 ){
    a[0] = (u8)(eType | (nPay << 4));
  }else if( nHdr==2 ){
    a[0] = (u8)(eType | 0xc0);
    a[1] = (u8)(nPay & 0xff);
  }else if( nHdr==3 ){
    a[0] = (u8)(eType | 0xd0);
    a[1] = (u8)((nPay >> 8) & 0xff);
    a[2] = (u8)(nPay & 0xff);
  }else{
    a[0] = (u8)(eType | 0xe0);
    a[1] = (u8)((nPay >> 24) & 0xff);
    a[2] = (u8)((nPay >> 16) & 0xff);
    a[3] = (u8)((nPay >> 8) & 0xff);
    a[4] = (u8)(nPay & 0xff);
  }
  if( nPay>0 && pPay ){
    memcpy(a + nHdr, pPay, (size_t)nPay);
  }
  pBuf->n += nHdr + nPay;
}

void doltliteJsonbAppendString(DoltliteJsonBuf *pBuf, const char *z, int n){
  u8 eType = DLJSONB_TEXT;
  int i;
  for(i=0; i<n; i++){
    u8 c = (u8)z[i];
    if( c<0x20 || c=='"' || c=='\\' ){
      eType = DLJSONB_TEXTRAW;
      break;
    }
  }
  dlJsonbAppendAtom(pBuf, eType, z, n);
}

int doltliteJsonbBeginContainer(DoltliteJsonBuf *pBuf, u8 eType){
  int iStart = pBuf->n;
  if( dlJsonBufReserve(pBuf, 1)==SQLITE_OK ){
    pBuf->a[pBuf->n++] = eType;
  }
  return iStart;
}

void doltliteJsonbEndContainer(DoltliteJsonBuf *pBuf, int iStart){
  int nPay, nExtra;
  u8 *a;
  if( pBuf->rc!=SQLITE_OK ) return;
  nPay = pBuf->n - (iStart + 1);
  if( nPay<=11 ){
    pBuf->a[iStart] = (u8)((pBuf->a[iStart] & 0x0f) | (nPay << 4));
    return;
  }
  if( nPay<=0xff )        nExtra = 1;
  else if( nPay<=0xffff ) nExtra = 2;
  else                    nExtra = 4;
  if( dlJsonBufReserve(pBuf, nExtra)!=SQLITE_OK ) return;
  a = pBuf->a + iStart;
  memmove(a + 1 + nExtra, a + 1, (size_t)nPay);
  if( nExtra==1 ){
    a[0] = (u8)((a[0] & 0x0f) | 0xc0);
    a[1] = (u8)(nPay & 0xff);
  }else if( nExtra==2 ){
    a[0] = (u8)((a[0] & 0x0f) | 0xd0);
    a[1] = (u8)((nPay >> 8) & 0xff);
    a[2] = (u8)(nPay & 0xff);
  }else{
    a[0] = (u8)((a[0] & 0x0f) | 0xe0);
    a[1] = (u8)((nPay >> 24) & 0xff);
    a[2] = (u8)((nPay >> 16) & 0xff);
    a[3] = (u8)((nPay >> 8) & 0xff);
    a[4] = (u8)(nPay & 0xff);
  }
  pBuf->n += nExtra;
}

int doltliteJsonEmitJsonbNode(
  const DoltliteJsonDoc *pDoc, int iNode, DoltliteJsonBuf *pBuf
){
  const DoltliteJsonNode *p = &pDoc->aNode[iNode];
  char zNum[64];
  int i, iStart, rc;

  switch( p->eType ){
    case DLJSON_NULL:
    case DLJSON_TRUE:
    case DLJSON_FALSE:
      dlJsonbAppendAtom(pBuf, p->eType, 0, 0);
      break;
    case DLJSON_INT:
      sqlite3_snprintf(sizeof(zNum), zNum, "%lld", p->u.iVal);
      dlJsonbAppendAtom(pBuf, DLJSONB_INT, zNum, (int)strlen(zNum));
      break;
    case DLJSON_FLOAT: {
      int bIsInt = 0;
      int nNum = dlJsonFormatFloat(p->u.rVal, zNum, sizeof(zNum), &bIsInt);
      dlJsonbAppendAtom(pBuf, bIsInt ? DLJSONB_INT : DLJSONB_FLOAT, zNum, nNum);
      break;
    }
    case DLJSON_STRING:
      doltliteJsonbAppendString(pBuf, pDoc->zStr + p->u.str.iOff, p->u.str.nLen);
      break;
    case DLJSON_ARRAY:
      iStart = doltliteJsonbBeginContainer(pBuf, DLJSONB_ARRAY);
      for(i=0; i<p->u.arr.nElem && pBuf->rc==SQLITE_OK; i++){
        rc = doltliteJsonEmitJsonbNode(pDoc, pDoc->aElem[p->u.arr.iFirst + i],
                                       pBuf);
        if( rc!=SQLITE_OK ) return rc;
      }
      doltliteJsonbEndContainer(pBuf, iStart);
      break;
    case DLJSON_OBJECT:
      iStart = doltliteJsonbBeginContainer(pBuf, DLJSONB_OBJECT);
      for(i=0; i<p->u.obj.nMember && pBuf->rc==SQLITE_OK; i++){
        const DoltliteJsonMember *m = &pDoc->aMember[p->u.obj.iFirst + i];
        doltliteJsonbAppendString(pBuf, pDoc->zStr + m->iKeyOff, m->nKey);
        rc = doltliteJsonEmitJsonbNode(pDoc, m->iVal, pBuf);
        if( rc!=SQLITE_OK ) return rc;
      }
      doltliteJsonbEndContainer(pBuf, iStart);
      break;
  }
  return pBuf->rc;
}

int doltliteJsonParseValue(sqlite3_value *pVal, DoltliteJsonDoc *pDoc){
  int eType = sqlite3_value_type(pVal);
  doltliteJsonDocInit(pDoc);
  if( eType==SQLITE_NULL ){
    return doltliteJsonParseText("null", 4, pDoc);
  }
  if( eType==SQLITE_TEXT ){
    const char *z = (const char*)sqlite3_value_text(pVal);
    int n = sqlite3_value_bytes(pVal);
    if( !z ) return SQLITE_NOMEM;
    return doltliteJsonParseText(z, n, pDoc);
  }
  if( eType==SQLITE_BLOB ){
    const u8 *p = (const u8*)sqlite3_value_blob(pVal);
    int n = sqlite3_value_bytes(pVal);
    if( !p && n>0 ) return SQLITE_NOMEM;
    return doltliteJsonParseJsonb(p, n, pDoc);
  }
  if( eType==SQLITE_INTEGER ){
    char zNum[32];
    sqlite3_snprintf(sizeof(zNum), zNum, "%lld", sqlite3_value_int64(pVal));
    return doltliteJsonParseText(zNum, (int)strlen(zNum), pDoc);
  }
  if( eType==SQLITE_FLOAT ){
    char zNum[64];
    int bIsInt = 0;
    double r = sqlite3_value_double(pVal);
    int nNum = dlJsonFormatFloat(r, zNum, sizeof(zNum), &bIsInt);
    return doltliteJsonParseText(zNum, nNum, pDoc);
  }
  return SQLITE_ERROR;
}

#endif
