#ifdef DOLTLITE_PROLLY

#include "doltlite_json.h"
#include "doltlite_internal.h"
#include <string.h>

typedef struct DlJsonTmpMember DlJsonTmpMember;
struct DlJsonTmpMember {
  int iKeyOff;
  int nKey;
  int iVal;
  int iSeq;
};

void doltliteJsonDocInit(DoltliteJsonDoc *pDoc){
  memset(pDoc, 0, sizeof(*pDoc));
  pDoc->iRoot = -1;
}

void doltliteJsonDocFree(DoltliteJsonDoc *pDoc){
  if( !pDoc ) return;
  sqlite3_free(pDoc->aNode);
  sqlite3_free(pDoc->aElem);
  sqlite3_free(pDoc->aMember);
  sqlite3_free(pDoc->zStr);
  memset(pDoc, 0, sizeof(*pDoc));
  pDoc->iRoot = -1;
}

static int dlJsonAllocNode(DoltliteJsonDoc *pDoc, int *piNode){
  int rc = DOLTLITE_GROW_ARRAY(&pDoc->aNode, &pDoc->nNodeAlloc,
                               pDoc->nNode + 1, 16);
  if( rc!=SQLITE_OK ) return rc;
  *piNode = pDoc->nNode++;
  memset(&pDoc->aNode[*piNode], 0, sizeof(DoltliteJsonNode));
  return SQLITE_OK;
}

static int dlJsonReserveStr(DoltliteJsonDoc *pDoc, int nNeed){
  int nNew;
  char *zNew;
  if( nNeed<=0 ) return SQLITE_OK;
  if( pDoc->nStr > 0x7fffffff - nNeed ) return SQLITE_NOMEM;
  if( pDoc->nStr + nNeed <= pDoc->nStrAlloc ) return SQLITE_OK;
  nNew = pDoc->nStrAlloc ? pDoc->nStrAlloc * 2 : 64;
  while( nNew < pDoc->nStr + nNeed ){
    if( nNew > 0x3fffffff ){
      nNew = pDoc->nStr + nNeed;
      break;
    }
    nNew *= 2;
  }
  zNew = sqlite3_realloc64(pDoc->zStr, (u64)nNew);
  if( !zNew ) return SQLITE_NOMEM;
  pDoc->zStr = zNew;
  pDoc->nStrAlloc = nNew;
  return SQLITE_OK;
}

static int dlJsonAppendStr(
  DoltliteJsonDoc *pDoc, const char *pBytes, int nBytes
){
  int rc = dlJsonReserveStr(pDoc, nBytes);
  if( rc!=SQLITE_OK ) return rc;
  if( nBytes>0 ){
    memcpy(pDoc->zStr + pDoc->nStr, pBytes, (size_t)nBytes);
    pDoc->nStr += nBytes;
  }
  return SQLITE_OK;
}

static int dlJsonTmpMemberCmp(
  const char *zStr,
  const DlJsonTmpMember *pA,
  const DlJsonTmpMember *pB
){
  int c = doltliteJsonKeyCmp(zStr + pA->iKeyOff, pA->nKey,
                             zStr + pB->iKeyOff, pB->nKey);
  if( c!=0 ) return c;
  return pA->iSeq < pB->iSeq ? -1 : (pA->iSeq > pB->iSeq ? 1 : 0);
}

static void dlJsonSiftDown(
  const char *zStr, DlJsonTmpMember *a, int iRoot, int n
){
  while( 1 ){
    int iChild = iRoot * 2 + 1;
    DlJsonTmpMember tmp;
    if( iChild>=n ) break;
    if( iChild + 1 < n
     && dlJsonTmpMemberCmp(zStr, &a[iChild], &a[iChild+1]) < 0 ){
      iChild++;
    }
    if( dlJsonTmpMemberCmp(zStr, &a[iRoot], &a[iChild]) >= 0 ) break;
    tmp = a[iRoot];
    a[iRoot] = a[iChild];
    a[iChild] = tmp;
    iRoot = iChild;
  }
}

static int dlJsonCommitMembers(
  DoltliteJsonDoc *pDoc,
  DlJsonTmpMember *aTmp,
  int nTmp,
  int *piFirst,
  int *pnMember
){
  int i, nKeep = 0, bSorted = 1, rc;
  if( nTmp==0 ){
    *piFirst = 0;
    *pnMember = 0;
    return SQLITE_OK;
  }
  for(i=1; i<nTmp; i++){
    if( doltliteJsonKeyCmp(pDoc->zStr + aTmp[i-1].iKeyOff, aTmp[i-1].nKey,
                           pDoc->zStr + aTmp[i].iKeyOff, aTmp[i].nKey) >= 0 ){
      bSorted = 0;
      break;
    }
  }
  if( !bSorted ){
    for(i=nTmp/2 - 1; i>=0; i--){
      dlJsonSiftDown(pDoc->zStr, aTmp, i, nTmp);
    }
    for(i=nTmp-1; i>0; i--){
      DlJsonTmpMember tmp = aTmp[0];
      aTmp[0] = aTmp[i];
      aTmp[i] = tmp;
      dlJsonSiftDown(pDoc->zStr, aTmp, 0, i);
    }
  }
  rc = DOLTLITE_GROW_ARRAY(&pDoc->aMember, &pDoc->nMemberAlloc,
                           pDoc->nMember + nTmp, 16);
  if( rc!=SQLITE_OK ) return rc;
  *piFirst = pDoc->nMember;
  for(i=0; i<nTmp; i++){
    if( i + 1 < nTmp
     && doltliteJsonKeyCmp(pDoc->zStr + aTmp[i].iKeyOff, aTmp[i].nKey,
                           pDoc->zStr + aTmp[i+1].iKeyOff, aTmp[i+1].nKey)==0 ){
      continue;
    }
    pDoc->aMember[pDoc->nMember].iKeyOff = aTmp[i].iKeyOff;
    pDoc->aMember[pDoc->nMember].nKey = aTmp[i].nKey;
    pDoc->aMember[pDoc->nMember].iVal = aTmp[i].iVal;
    pDoc->nMember++;
    nKeep++;
  }
  *pnMember = nKeep;
  return SQLITE_OK;
}

static int dlJsonCommitElems(
  DoltliteJsonDoc *pDoc, const int *aTmp, int nTmp, int *piFirst
){
  int rc;
  if( nTmp==0 ){
    *piFirst = 0;
    return SQLITE_OK;
  }
  rc = DOLTLITE_GROW_ARRAY(&pDoc->aElem, &pDoc->nElemAlloc,
                           pDoc->nElem + nTmp, 16);
  if( rc!=SQLITE_OK ) return rc;
  *piFirst = pDoc->nElem;
  memcpy(&pDoc->aElem[pDoc->nElem], aTmp, (size_t)nTmp * sizeof(int));
  pDoc->nElem += nTmp;
  return SQLITE_OK;
}

static int dlJsonHexVal(u8 c){
  if( c>='0' && c<='9' ) return c - '0';
  if( c>='a' && c<='f' ) return 10 + (c - 'a');
  if( c>='A' && c<='F' ) return 10 + (c - 'A');
  return -1;
}

static int dlJsonParseHex4(const char *z, u32 *pOut){
  int d0, d1, d2, d3;
  d0 = dlJsonHexVal((u8)z[0]);
  d1 = dlJsonHexVal((u8)z[1]);
  d2 = dlJsonHexVal((u8)z[2]);
  d3 = dlJsonHexVal((u8)z[3]);
  if( d0<0 || d1<0 || d2<0 || d3<0 ) return 0;
  *pOut = (u32)((d0<<12) | (d1<<8) | (d2<<4) | d3);
  return 1;
}

static int dlJsonAppendUtf8(DoltliteJsonDoc *pDoc, u32 cp){
  char buf[4];
  int n;
  if( cp<=0x7f ){
    buf[0] = (char)cp;
    n = 1;
  }else if( cp<=0x7ff ){
    buf[0] = (char)(0xc0 | (cp >> 6));
    buf[1] = (char)(0x80 | (cp & 0x3f));
    n = 2;
  }else if( cp<=0xffff ){
    buf[0] = (char)(0xe0 | (cp >> 12));
    buf[1] = (char)(0x80 | ((cp >> 6) & 0x3f));
    buf[2] = (char)(0x80 | (cp & 0x3f));
    n = 3;
  }else{
    buf[0] = (char)(0xf0 | (cp >> 18));
    buf[1] = (char)(0x80 | ((cp >> 12) & 0x3f));
    buf[2] = (char)(0x80 | ((cp >> 6) & 0x3f));
    buf[3] = (char)(0x80 | (cp & 0x3f));
    n = 4;
  }
  return dlJsonAppendStr(pDoc, buf, n);
}

static int dlJsonDecodeEscaped(
  DoltliteJsonDoc *pDoc,
  const char *z,
  int n,
  int bJson5,
  int *piOff,
  int *pnLen
){
  int i = 0, iRun = 0, rc;
  *piOff = pDoc->nStr;
  while( i<n ){
    u8 c = (u8)z[i];
    if( !bJson5 && (c<0x20 || c=='"') ) return SQLITE_ERROR;
    if( c!='\\' ){
      i++;
      continue;
    }
    if( i>iRun ){
      rc = dlJsonAppendStr(pDoc, z + iRun, i - iRun);
      if( rc!=SQLITE_OK ) return rc;
    }
    i++;
    if( i>=n ) return SQLITE_ERROR;
    c = (u8)z[i++];
    if( c=='"' || c=='\\' || c=='/' ){
      char ch = (char)c;
      rc = dlJsonAppendStr(pDoc, &ch, 1);
    }else if( c=='b' ){
      rc = dlJsonAppendStr(pDoc, "\b", 1);
    }else if( c=='f' ){
      rc = dlJsonAppendStr(pDoc, "\f", 1);
    }else if( c=='n' ){
      rc = dlJsonAppendStr(pDoc, "\n", 1);
    }else if( c=='r' ){
      rc = dlJsonAppendStr(pDoc, "\r", 1);
    }else if( c=='t' ){
      rc = dlJsonAppendStr(pDoc, "\t", 1);
    }else if( c=='u' ){
      u32 cp = 0;
      if( i + 4 > n || !dlJsonParseHex4(z + i, &cp) ) return SQLITE_ERROR;
      i += 4;
      if( cp>=0xd800 && cp<=0xdbff && i + 6 <= n
       && z[i]=='\\' && z[i+1]=='u' ){
        u32 lo = 0;
        if( dlJsonParseHex4(z + i + 2, &lo) && lo>=0xdc00 && lo<=0xdfff ){
          cp = 0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00);
          i += 6;
        }
      }
      rc = dlJsonAppendUtf8(pDoc, cp);
    }else if( bJson5 ){
      if( c=='\n' ){
        rc = SQLITE_OK;
      }else if( c=='\r' ){
        if( i<n && z[i]=='\n' ) i++;
        rc = SQLITE_OK;
      }else if( c=='v' ){
        rc = dlJsonAppendStr(pDoc, "\v", 1);
      }else if( c=='0' ){
        char z0 = 0;
        rc = dlJsonAppendStr(pDoc, &z0, 1);
      }else if( c=='x' ){
        int d0, d1;
        if( i + 2 > n ) return SQLITE_ERROR;
        d0 = dlJsonHexVal((u8)z[i]);
        d1 = dlJsonHexVal((u8)z[i+1]);
        if( d0<0 || d1<0 ) return SQLITE_ERROR;
        i += 2;
        rc = dlJsonAppendUtf8(pDoc, (u32)((d0<<4) | d1));
      }else{
        char ch = (char)c;
        rc = dlJsonAppendStr(pDoc, &ch, 1);
      }
    }else{
      return SQLITE_ERROR;
    }
    if( rc!=SQLITE_OK ) return rc;
    iRun = i;
  }
  if( i>iRun ){
    rc = dlJsonAppendStr(pDoc, z + iRun, i - iRun);
    if( rc!=SQLITE_OK ) return rc;
  }
  *pnLen = pDoc->nStr - *piOff;
  return SQLITE_OK;
}

/* ==================== RFC-8259 JSON TEXT Parser ==================== */

typedef struct DlJsonTextParser DlJsonTextParser;
struct DlJsonTextParser {
  const char *z;
  int n;
  int pos;
  DoltliteJsonDoc *pDoc;
};

static void dlTextSkipWs(DlJsonTextParser *p){
  while( p->pos < p->n ){
    u8 c = (u8)p->z[p->pos];
    if( c==' ' || c=='\t' || c=='\n' || c=='\r' ){
      p->pos++;
    }else{
      break;
    }
  }
}

static int dlTextParseString(DlJsonTextParser *p, int *piOff, int *pnLen){
  int iStart, iScan;
  int bHasEsc = 0;
  if( p->pos >= p->n || p->z[p->pos]!='"' ) return SQLITE_ERROR;
  p->pos++;
  iStart = p->pos;
  iScan = iStart;
  while( iScan < p->n ){
    u8 c = (u8)p->z[iScan];
    if( c=='"' ) break;
    if( c<0x20 ) return SQLITE_ERROR;
    if( c=='\\' ){
      bHasEsc = 1;
      iScan += 2;
      if( iScan > p->n ) return SQLITE_ERROR;
      continue;
    }
    iScan++;
  }
  if( iScan >= p->n || p->z[iScan]!='"' ) return SQLITE_ERROR;
  p->pos = iScan + 1;
  if( !bHasEsc ){
    *piOff = p->pDoc->nStr;
    *pnLen = iScan - iStart;
    return dlJsonAppendStr(p->pDoc, p->z + iStart, *pnLen);
  }
  return dlJsonDecodeEscaped(p->pDoc, p->z + iStart, iScan - iStart, 0,
                             piOff, pnLen);
}

static int dlJsonSetNumber(
  DoltliteJsonNode *pNode, const char *zNum, int nNum, int bFloat
){
  i64 iv = 0;
  double rv = 0.0;
  char zStack[128];
  char *zCopy = zStack;
  if( !bFloat && sqlite3Atoi64(zNum, &iv, nNum, SQLITE_UTF8)==0 ){
    pNode->eType = DLJSON_INT;
    pNode->u.iVal = iv;
    return SQLITE_OK;
  }
  if( nNum >= (int)sizeof(zStack) ){
    zCopy = sqlite3_malloc64((u64)nNum + 1);
    if( !zCopy ) return SQLITE_NOMEM;
  }
  memcpy(zCopy, zNum, (size_t)nNum);
  zCopy[nNum] = 0;
  sqlite3AtoF(zCopy, &rv);
  if( zCopy!=zStack ) sqlite3_free(zCopy);
  if( rv==0.0 ) rv = 0.0;
  pNode->eType = DLJSON_FLOAT;
  pNode->u.rVal = rv;
  return SQLITE_OK;
}

static int dlTextParseNumber(DlJsonTextParser *p, int iNode){
  int iStart = p->pos;
  int bFloat = 0;
  if( p->pos < p->n && p->z[p->pos]=='-' ) p->pos++;
  if( p->pos >= p->n ) return SQLITE_ERROR;
  if( p->z[p->pos]=='0' ){
    p->pos++;
  }else if( p->z[p->pos]>='1' && p->z[p->pos]<='9' ){
    p->pos++;
    while( p->pos < p->n && sqlite3Isdigit((u8)p->z[p->pos]) ) p->pos++;
  }else{
    return SQLITE_ERROR;
  }
  if( p->pos < p->n && p->z[p->pos]=='.' ){
    bFloat = 1;
    p->pos++;
    if( p->pos >= p->n || !sqlite3Isdigit((u8)p->z[p->pos]) ){
      return SQLITE_ERROR;
    }
    while( p->pos < p->n && sqlite3Isdigit((u8)p->z[p->pos]) ) p->pos++;
  }
  if( p->pos < p->n && (p->z[p->pos]=='e' || p->z[p->pos]=='E') ){
    bFloat = 1;
    p->pos++;
    if( p->pos < p->n && (p->z[p->pos]=='+' || p->z[p->pos]=='-') ){
      p->pos++;
    }
    if( p->pos >= p->n || !sqlite3Isdigit((u8)p->z[p->pos]) ){
      return SQLITE_ERROR;
    }
    while( p->pos < p->n && sqlite3Isdigit((u8)p->z[p->pos]) ) p->pos++;
  }
  return dlJsonSetNumber(&p->pDoc->aNode[iNode],
                         p->z + iStart, p->pos - iStart, bFloat);
}

static int dlTextParseValue(DlJsonTextParser *p, int iDepth, int *piNode){
  int iNode = -1, rc;
  u8 c;
  if( iDepth > DOLTLITE_JSON_MAX_DEPTH ) return SQLITE_ERROR;
  dlTextSkipWs(p);
  if( p->pos >= p->n ) return SQLITE_ERROR;
  rc = dlJsonAllocNode(p->pDoc, &iNode);
  if( rc!=SQLITE_OK ) return rc;
  c = (u8)p->z[p->pos];
  if( c=='{' ){
    DlJsonTmpMember *aTmp = 0;
    int nTmp = 0, nAlloc = 0, iFirst = 0, nMem = 0;
    p->pos++;
    dlTextSkipWs(p);
    if( p->pos < p->n && p->z[p->pos]=='}' ){
      p->pos++;
    }else{
      while( 1 ){
        int iKeyOff = 0, nKey = 0, iVal = -1;
        dlTextSkipWs(p);
        rc = dlTextParseString(p, &iKeyOff, &nKey);
        if( rc!=SQLITE_OK ) break;
        dlTextSkipWs(p);
        if( p->pos >= p->n || p->z[p->pos]!=':' ){
          rc = SQLITE_ERROR;
          break;
        }
        p->pos++;
        rc = dlTextParseValue(p, iDepth + 1, &iVal);
        if( rc!=SQLITE_OK ) break;
        rc = DOLTLITE_GROW_ARRAY(&aTmp, &nAlloc, nTmp + 1, 8);
        if( rc!=SQLITE_OK ) break;
        aTmp[nTmp].iKeyOff = iKeyOff;
        aTmp[nTmp].nKey = nKey;
        aTmp[nTmp].iVal = iVal;
        aTmp[nTmp].iSeq = nTmp;
        nTmp++;
        dlTextSkipWs(p);
        if( p->pos < p->n && p->z[p->pos]==',' ){
          p->pos++;
          continue;
        }
        if( p->pos < p->n && p->z[p->pos]=='}' ){
          p->pos++;
          break;
        }
        rc = SQLITE_ERROR;
        break;
      }
    }
    if( rc==SQLITE_OK ){
      rc = dlJsonCommitMembers(p->pDoc, aTmp, nTmp, &iFirst, &nMem);
    }
    sqlite3_free(aTmp);
    if( rc!=SQLITE_OK ) return rc;
    p->pDoc->aNode[iNode].eType = DLJSON_OBJECT;
    p->pDoc->aNode[iNode].u.obj.iFirst = iFirst;
    p->pDoc->aNode[iNode].u.obj.nMember = nMem;
  }else if( c=='[' ){
    int *aTmp = 0;
    int nTmp = 0, nAlloc = 0, iFirst = 0;
    p->pos++;
    dlTextSkipWs(p);
    if( p->pos < p->n && p->z[p->pos]==']' ){
      p->pos++;
    }else{
      while( 1 ){
        int iVal = -1;
        rc = dlTextParseValue(p, iDepth + 1, &iVal);
        if( rc!=SQLITE_OK ) break;
        rc = DOLTLITE_GROW_ARRAY(&aTmp, &nAlloc, nTmp + 1, 8);
        if( rc!=SQLITE_OK ) break;
        aTmp[nTmp++] = iVal;
        dlTextSkipWs(p);
        if( p->pos < p->n && p->z[p->pos]==',' ){
          p->pos++;
          continue;
        }
        if( p->pos < p->n && p->z[p->pos]==']' ){
          p->pos++;
          break;
        }
        rc = SQLITE_ERROR;
        break;
      }
    }
    if( rc==SQLITE_OK ){
      rc = dlJsonCommitElems(p->pDoc, aTmp, nTmp, &iFirst);
    }
    sqlite3_free(aTmp);
    if( rc!=SQLITE_OK ) return rc;
    p->pDoc->aNode[iNode].eType = DLJSON_ARRAY;
    p->pDoc->aNode[iNode].u.arr.iFirst = iFirst;
    p->pDoc->aNode[iNode].u.arr.nElem = nTmp;
  }else if( c=='"' ){
    int iOff = 0, nLen = 0;
    rc = dlTextParseString(p, &iOff, &nLen);
    if( rc!=SQLITE_OK ) return rc;
    p->pDoc->aNode[iNode].eType = DLJSON_STRING;
    p->pDoc->aNode[iNode].u.str.iOff = iOff;
    p->pDoc->aNode[iNode].u.str.nLen = nLen;
  }else if( c=='t' && p->pos + 4 <= p->n
         && memcmp(p->z + p->pos, "true", 4)==0 ){
    p->pos += 4;
    p->pDoc->aNode[iNode].eType = DLJSON_TRUE;
  }else if( c=='f' && p->pos + 5 <= p->n
         && memcmp(p->z + p->pos, "false", 5)==0 ){
    p->pos += 5;
    p->pDoc->aNode[iNode].eType = DLJSON_FALSE;
  }else if( c=='n' && p->pos + 4 <= p->n
         && memcmp(p->z + p->pos, "null", 4)==0 ){
    p->pos += 4;
    p->pDoc->aNode[iNode].eType = DLJSON_NULL;
  }else if( c=='-' || (c>='0' && c<='9') ){
    rc = dlTextParseNumber(p, iNode);
    if( rc!=SQLITE_OK ) return rc;
  }else{
    return SQLITE_ERROR;
  }
  *piNode = iNode;
  return SQLITE_OK;
}

int doltliteJsonParseText(const char *zJson, int nJson, DoltliteJsonDoc *pDoc){
  DlJsonTextParser p;
  int rc;
  doltliteJsonDocInit(pDoc);
  if( !zJson || nJson<0 ) return SQLITE_ERROR;
  p.z = zJson;
  p.n = nJson;
  p.pos = 0;
  p.pDoc = pDoc;
  rc = dlTextParseValue(&p, 0, &pDoc->iRoot);
  if( rc==SQLITE_OK ){
    dlTextSkipWs(&p);
    if( p.pos != p.n ) rc = SQLITE_ERROR;
  }
  if( rc!=SQLITE_OK ) doltliteJsonDocFree(pDoc);
  return rc;
}

/* ==================== SQLite JSONB Binary Parser ==================== */

static int dlJsonbReadHdr(
  const u8 *a, int nBlob, int iPos,
  u8 *peType, int *pnHdr, int *pnPayload
){
  u8 b0, szCode;
  u64 sz;
  int nHdr;
  if( iPos >= nBlob ) return 0;
  b0 = a[iPos];
  *peType = b0 & 0x0f;
  szCode = b0 >> 4;
  if( szCode<=11 ){
    nHdr = 1;
    sz = szCode;
  }else if( szCode==12 ){
    if( iPos + 2 > nBlob ) return 0;
    nHdr = 2;
    sz = a[iPos+1];
  }else if( szCode==13 ){
    if( iPos + 3 > nBlob ) return 0;
    nHdr = 3;
    sz = ((u64)a[iPos+1]<<8) | (u64)a[iPos+2];
  }else if( szCode==14 ){
    if( iPos + 5 > nBlob ) return 0;
    nHdr = 5;
    sz = ((u64)a[iPos+1]<<24) | ((u64)a[iPos+2]<<16)
       | ((u64)a[iPos+3]<<8)  | (u64)a[iPos+4];
  }else{
    if( iPos + 9 > nBlob ) return 0;
    nHdr = 9;
    sz = ((u64)a[iPos+1]<<56) | ((u64)a[iPos+2]<<48)
       | ((u64)a[iPos+3]<<40) | ((u64)a[iPos+4]<<32)
       | ((u64)a[iPos+5]<<24) | ((u64)a[iPos+6]<<16)
       | ((u64)a[iPos+7]<<8)  | (u64)a[iPos+8];
  }
  if( sz > (u64)(nBlob - iPos - nHdr) ) return 0;
  *pnHdr = nHdr;
  *pnPayload = (int)sz;
  return 1;
}

static int dlJsonbValidateInt(const u8 *z, int n){
  int i = 0;
  if( n<1 ) return 0;
  if( z[0]=='-' ){
    if( n<2 ) return 0;
    i = 1;
  }
  if( z[i]=='0' && i < n-1 ) return 0;
  for(; i<n; i++){
    if( !sqlite3Isdigit(z[i]) ) return 0;
  }
  return 1;
}

static int dlJsonbParseInt5(DoltliteJsonNode *pNode, const u8 *z, int n){
  int i = 0, bNeg = 0, bOverflow = 0;
  u64 acc = 0;
  double rAcc = 0.0;
  if( n<3 ) return SQLITE_ERROR;
  if( z[0]=='-' ){
    if( n<4 ) return SQLITE_ERROR;
    bNeg = 1;
    i = 1;
  }
  if( z[i]!='0' || (z[i+1]!='x' && z[i+1]!='X') ) return SQLITE_ERROR;
  i += 2;
  for(; i<n; i++){
    int d = dlJsonHexVal(z[i]);
    if( d<0 ) return SQLITE_ERROR;
    if( !bOverflow ){
      if( acc > ((u64)LARGEST_INT64 - (u64)d + (u64)bNeg) / 16 ){
        bOverflow = 1;
        rAcc = (double)acc * 16.0 + (double)d;
      }else{
        acc = acc * 16 + (u64)d;
      }
    }else{
      rAcc = rAcc * 16.0 + (double)d;
    }
  }
  if( !bOverflow ){
    pNode->eType = DLJSON_INT;
    if( bNeg ){
      pNode->u.iVal = (acc==(u64)LARGEST_INT64 + 1) ? SMALLEST_INT64 : -(i64)acc;
    }else{
      pNode->u.iVal = (i64)acc;
    }
  }else{
    pNode->eType = DLJSON_FLOAT;
    pNode->u.rVal = bNeg ? -rAcc : rAcc;
  }
  return SQLITE_OK;
}

static int dlJsonbValidateFloat(const u8 *z, int n, int bFloat5){
  int i = 0, seen = 0;
  if( n<2 ) return 0;
  if( z[0]=='-' ){
    if( n<3 ) return 0;
    i = 1;
  }
  if( z[i]=='.' ){
    if( !bFloat5 || !sqlite3Isdigit(z[i+1]) ) return 0;
    i += 2;
    seen = 1;
  }else if( z[i]=='0' ){
    if( !bFloat5 ){
      if( i + 2 >= n ) return 0;
      if( z[i+1]!='.' && z[i+1]!='e' && z[i+1]!='E' ) return 0;
      i++;
    }else if( i + 1 < n && sqlite3Isdigit(z[i+1]) ){
      return 0;
    }
  }
  for(; i<n; i++){
    if( sqlite3Isdigit(z[i]) ) continue;
    if( z[i]=='.' ){
      if( seen>0 ) return 0;
      if( !bFloat5 && (i==n-1 || !sqlite3Isdigit(z[i+1])) ) return 0;
      seen = 1;
      continue;
    }
    if( z[i]=='e' || z[i]=='E' ){
      if( seen==2 || i==0 || (i==1 && z[0]=='-') || i==n-1 ) return 0;
      if( z[i+1]=='+' || z[i+1]=='-' ){
        i++;
        if( i==n-1 ) return 0;
      }
      seen = 2;
      continue;
    }
    return 0;
  }
  return seen!=0;
}

static int dlJsonbDecodeText(
  DoltliteJsonDoc *pDoc, u8 eType, const u8 *pPay, int nPay,
  int *piOff, int *pnLen
){
  int i;
  if( eType==DLJSONB_TEXT ){
    for(i=0; i<nPay; i++){
      if( pPay[i]<0x20 || pPay[i]=='"' || pPay[i]=='\\' ) return SQLITE_ERROR;
    }
    *piOff = pDoc->nStr;
    *pnLen = nPay;
    return dlJsonAppendStr(pDoc, (const char*)pPay, nPay);
  }
  if( eType==DLJSONB_TEXTRAW ){
    *piOff = pDoc->nStr;
    *pnLen = nPay;
    return dlJsonAppendStr(pDoc, (const char*)pPay, nPay);
  }
  if( eType==DLJSONB_TEXTJ ){
    return dlJsonDecodeEscaped(pDoc, (const char*)pPay, nPay, 0, piOff, pnLen);
  }
  if( eType==DLJSONB_TEXT5 ){
    return dlJsonDecodeEscaped(pDoc, (const char*)pPay, nPay, 1, piOff, pnLen);
  }
  return SQLITE_ERROR;
}

static int dlJsonbParseNode(
  const u8 *a, int nBlob, int iPos, int iDepth,
  DoltliteJsonDoc *pDoc, int *piNode, int *piEnd
){
  u8 eType = 0;
  int nHdr = 0, nPay = 0, iPay, iEnd, iNode = -1, rc;
  if( iDepth > DOLTLITE_JSON_MAX_DEPTH ) return SQLITE_ERROR;
  if( !dlJsonbReadHdr(a, nBlob, iPos, &eType, &nHdr, &nPay) ){
    return SQLITE_ERROR;
  }
  iPay = iPos + nHdr;
  iEnd = iPay + nPay;
  rc = dlJsonAllocNode(pDoc, &iNode);
  if( rc!=SQLITE_OK ) return rc;
  pDoc->aNode[iNode].pRawJsonb = a + iPos;
  pDoc->aNode[iNode].nRawJsonb = iEnd - iPos;

  switch( eType ){
    case DLJSONB_NULL:
    case DLJSONB_TRUE:
    case DLJSONB_FALSE:
      if( nHdr!=1 || nPay!=0 ) return SQLITE_ERROR;
      pDoc->aNode[iNode].eType = eType;
      break;
    case DLJSONB_INT:
      if( !dlJsonbValidateInt(a + iPay, nPay) ) return SQLITE_ERROR;
      rc = dlJsonSetNumber(&pDoc->aNode[iNode], (const char*)(a + iPay), nPay, 0);
      if( rc!=SQLITE_OK ) return rc;
      break;
    case DLJSONB_INT5:
      rc = dlJsonbParseInt5(&pDoc->aNode[iNode], a + iPay, nPay);
      if( rc!=SQLITE_OK ) return rc;
      break;
    case DLJSONB_FLOAT:
    case DLJSONB_FLOAT5:
      if( !dlJsonbValidateFloat(a + iPay, nPay, eType==DLJSONB_FLOAT5) ){
        return SQLITE_ERROR;
      }
      rc = dlJsonSetNumber(&pDoc->aNode[iNode], (const char*)(a + iPay), nPay, 1);
      if( rc!=SQLITE_OK ) return rc;
      break;
    case DLJSONB_TEXT:
    case DLJSONB_TEXTJ:
    case DLJSONB_TEXT5:
    case DLJSONB_TEXTRAW: {
      int iOff = 0, nLen = 0;
      rc = dlJsonbDecodeText(pDoc, eType, a + iPay, nPay, &iOff, &nLen);
      if( rc!=SQLITE_OK ) return rc;
      pDoc->aNode[iNode].eType = DLJSON_STRING;
      pDoc->aNode[iNode].u.str.iOff = iOff;
      pDoc->aNode[iNode].u.str.nLen = nLen;
      break;
    }
    case DLJSONB_ARRAY: {
      int *aTmp = 0;
      int nTmp = 0, nAlloc = 0, j = iPay, iFirst = 0;
      while( j < iEnd ){
        int iChild = -1, jNext = 0;
        rc = dlJsonbParseNode(a, iEnd, j, iDepth + 1, pDoc, &iChild, &jNext);
        if( rc!=SQLITE_OK ) break;
        rc = DOLTLITE_GROW_ARRAY(&aTmp, &nAlloc, nTmp + 1, 8);
        if( rc!=SQLITE_OK ) break;
        aTmp[nTmp++] = iChild;
        j = jNext;
      }
      if( rc==SQLITE_OK && j!=iEnd ) rc = SQLITE_ERROR;
      if( rc==SQLITE_OK ) rc = dlJsonCommitElems(pDoc, aTmp, nTmp, &iFirst);
      sqlite3_free(aTmp);
      if( rc!=SQLITE_OK ) return rc;
      pDoc->aNode[iNode].eType = DLJSON_ARRAY;
      pDoc->aNode[iNode].u.arr.iFirst = iFirst;
      pDoc->aNode[iNode].u.arr.nElem = nTmp;
      break;
    }
    case DLJSONB_OBJECT: {
      DlJsonTmpMember *aTmp = 0;
      int nTmp = 0, nAlloc = 0, j = iPay, iFirst = 0, nMem = 0;
      while( j < iEnd ){
        u8 kType = 0;
        int kHdr = 0, kPay = 0, iKeyOff = 0, nKey = 0, iVal = -1, jNext = 0;
        if( !dlJsonbReadHdr(a, iEnd, j, &kType, &kHdr, &kPay)
         || kType<DLJSONB_TEXT || kType>DLJSONB_TEXTRAW ){
          rc = SQLITE_ERROR;
          break;
        }
        rc = dlJsonbDecodeText(pDoc, kType, a + j + kHdr, kPay, &iKeyOff, &nKey);
        if( rc!=SQLITE_OK ) break;
        j += kHdr + kPay;
        if( j >= iEnd ){
          rc = SQLITE_ERROR;
          break;
        }
        rc = dlJsonbParseNode(a, iEnd, j, iDepth + 1, pDoc, &iVal, &jNext);
        if( rc!=SQLITE_OK ) break;
        rc = DOLTLITE_GROW_ARRAY(&aTmp, &nAlloc, nTmp + 1, 8);
        if( rc!=SQLITE_OK ) break;
        aTmp[nTmp].iKeyOff = iKeyOff;
        aTmp[nTmp].nKey = nKey;
        aTmp[nTmp].iVal = iVal;
        aTmp[nTmp].iSeq = nTmp;
        nTmp++;
        j = jNext;
      }
      if( rc==SQLITE_OK && j!=iEnd ) rc = SQLITE_ERROR;
      if( rc==SQLITE_OK ){
        rc = dlJsonCommitMembers(pDoc, aTmp, nTmp, &iFirst, &nMem);
      }
      sqlite3_free(aTmp);
      if( rc!=SQLITE_OK ) return rc;
      pDoc->aNode[iNode].eType = DLJSON_OBJECT;
      pDoc->aNode[iNode].u.obj.iFirst = iFirst;
      pDoc->aNode[iNode].u.obj.nMember = nMem;
      break;
    }
    default:
      return SQLITE_ERROR;
  }
  *piNode = iNode;
  *piEnd = iEnd;
  return SQLITE_OK;
}

int doltliteJsonParseJsonb(const u8 *pBlob, int nBlob, DoltliteJsonDoc *pDoc){
  int iEnd = 0, rc;
  doltliteJsonDocInit(pDoc);
  if( !pBlob || nBlob<=0 ) return SQLITE_ERROR;
  rc = dlJsonbParseNode(pBlob, nBlob, 0, 0, pDoc, &pDoc->iRoot, &iEnd);
  if( rc==SQLITE_OK && iEnd!=nBlob ) rc = SQLITE_ERROR;
  if( rc!=SQLITE_OK ) doltliteJsonDocFree(pDoc);
  return rc;
}

#endif
