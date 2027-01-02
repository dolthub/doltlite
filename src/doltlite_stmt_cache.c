/*
** Per-connection auto-parameterized statement template cache.
*/
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "vdbeInt.h"
#include "opcodes.h"
#include "doltlite_stmt_cache.h"

#define DL_SC_SETS            16
#define DL_SC_WAYS            4
#define DL_SC_SLOTS           (DL_SC_SETS * DL_SC_WAYS)
#define DL_SC_MAX_SQL         4096
#define DL_SC_MAX_PARAMS      256
#define DL_SC_MAX_OPS         2000
#define DL_SC_FAST_MAX_PARAMS 24
#define DL_SC_MRU_SIZE        4
#define DL_SC_ZERO_SEEN_SIZE  8
#define DL_SC_INLINE_TPL      512
#define DL_SC_INLINE_PARAMS   32

#define DL_PARAM_INT64     0
#define DL_PARAM_REAL      1
#define DL_PARAM_TEXT      2
#define DL_PARAM_BLOB      3
#define DL_PARAM_TEXT_ORIG 4

#define DL_STMT_SELECT   1
#define DL_STMT_INSERT   2
#define DL_STMT_UPDATE   3
#define DL_STMT_DELETE   4

#define DL_CL_SEL_HEAD   1
#define DL_CL_INS_HEAD   2
#define DL_CL_INS_VALUES 3
#define DL_CL_UPD_HEAD   4
#define DL_CL_UPD_SET    5
#define DL_CL_DEL_HEAD   6
#define DL_CL_WHERE      7
#define DL_CL_NO_PARAM   8

#define DL_PTOK_OTHER    0
#define DL_PTOK_CMP_OP   1
#define DL_PTOK_DELIM    2
#define DL_PTOK_ARITH    3
#define DL_PTOK_IDENT    4

typedef struct DoltliteStmtParam DoltliteStmtParam;
struct DoltliteStmtParam {
  u8 eType;
  u32 iOff;
  u32 nLen;
  union {
    i64 iVal;
    double rVal;
  } u;
};

typedef struct DoltliteStmtCacheSlot DoltliteStmtCacheSlot;
struct DoltliteStmtCacheSlot {
  Vdbe *pVdbe;
  char *zTemplate;
  int nTemplate;
  int capTemplate;
  u64 hash;
  u64 dbFlags;
  u32 mDbFlags;
  u32 dbOptFlags;
  u32 schemaHash;
  u32 gen;
  u8 nDb;
  u8 prepFlags;
  u8 hookMask;
  u8 inUse;
  u8 bFastMatch;
  u16 nParams;
  u32 lruTick;
  char *zOrigSql;
  int capOrigSql;
  char *valBuf;
  int capValBuf;
  u32 arithMask;
};

struct DoltliteStmtCache {
  u32 lruClock;
  u32 specialCheckGen;
  u32 specialCheckSchemaHash;
  u8 specialCheckValid;
  u8 hasSpecialIdxOrStat4;
  u8 hasVtab;
  u8 nMru;
  u8 aMru[DL_SC_MRU_SIZE];
  u8 iZeroSeen;
  u8 tmpFastMatchOk;
  u32 tmpArithMask;
  u64 aZeroSeen[DL_SC_ZERO_SEEN_SIZE];
  u16 aTmpSegOff[DL_SC_FAST_MAX_PARAMS + 1];
  u16 aTmpSegLen[DL_SC_FAST_MAX_PARAMS + 1];
  DoltliteStmtCacheSlot aSlot[DL_SC_SLOTS];
  char *pTmpTemplate;
  int capTmpTemplate;
  DoltliteStmtParam *aTmpParams;
  int capTmpParams;
  char *pTmpValBuf;
  int capTmpValBuf;
  char zInlineTemplate[DL_SC_INLINE_TPL];
  DoltliteStmtParam aInlineParams[DL_SC_INLINE_PARAMS];
};

typedef struct ScCanonState ScCanonState;
struct ScCanonState {
  sqlite3 *db;
  DoltliteStmtCache *pCache;
  const char *zSql;
  const char *zEnd;
  const char *p;
  int nOut;
  int nParams;
  int nValBytes;
  int maxLenLimit;
  int parenDepth;
  u32 funcParenMask;
  u32 betweenMask;
  u32 arithMask;
  u8 stmtKind;
  u8 clause;
  u8 prevTok;
  u8 bAfterLike;
  u8 bExpectTbl;
  u8 bInFrom;
  u8 bFastMatchBlocked;
};

static void *stmtCacheMalloc(int n){
  void *p;
  sqlite3BeginBenignMalloc();
  p = sqlite3_malloc(n);
  sqlite3EndBenignMalloc();
  return p;
}

static void *stmtCacheRealloc(void *pOld, int n){
  void *p;
  sqlite3BeginBenignMalloc();
  p = sqlite3_realloc(pOld, n);
  sqlite3EndBenignMalloc();
  return p;
}

static SQLITE_NOINLINE int stmtCacheGrowBuf(char **ppBuf, int *pCap, int nNeed){
  int newCap = *pCap ? (*pCap * 2) : 128;
  char *pNew;
  while( newCap<nNeed ){
    if( newCap > (1<<28) ) return 0;
    newCap *= 2;
  }
  pNew = (char*)stmtCacheRealloc(*ppBuf, newCap);
  if( !pNew ) return 0;
  *ppBuf = pNew;
  *pCap = newCap;
  return 1;
}

static SQLITE_INLINE int stmtCacheEnsureBuf(char **ppBuf, int *pCap, int nNeed){
  if( nNeed<=*pCap ) return 1;
  return stmtCacheGrowBuf(ppBuf, pCap, nNeed);
}

static SQLITE_NOINLINE int stmtCacheGrowParams(DoltliteStmtCache *pCache, int nNeed){
  int newCap = pCache->capTmpParams * 2;
  DoltliteStmtParam *pNew;
  while( newCap<nNeed ) newCap *= 2;
  if( newCap>DL_SC_MAX_PARAMS ) newCap = DL_SC_MAX_PARAMS;
  if( pCache->aTmpParams==pCache->aInlineParams ){
    pNew = (DoltliteStmtParam*)stmtCacheMalloc(
        newCap * (int)sizeof(DoltliteStmtParam));
    if( !pNew ) return 0;
    memcpy(pNew, pCache->aInlineParams,
           DL_SC_INLINE_PARAMS * sizeof(DoltliteStmtParam));
  }else{
    pNew = (DoltliteStmtParam*)stmtCacheRealloc(
        pCache->aTmpParams, newCap * (int)sizeof(DoltliteStmtParam));
    if( !pNew ) return 0;
  }
  pCache->aTmpParams = pNew;
  pCache->capTmpParams = newCap;
  return 1;
}

static SQLITE_INLINE int stmtCacheEnsureParams(DoltliteStmtCache *pCache, int nNeed){
  if( nNeed<=pCache->capTmpParams ) return 1;
  return stmtCacheGrowParams(pCache, nNeed);
}

static u64 stmtCacheHashBytes(const char *z, int n){
  u64 h = 14695981039346656037ULL;
  const unsigned char *p = (const unsigned char*)z;
  int i;
  for(i=0; i<n; i++){
    h ^= (u64)p[i];
    h *= 1099511628211ULL;
  }
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdULL;
  h ^= h >> 33;
  return h;
}

static u8 stmtCacheHookMask(sqlite3 *db){
  u8 m = 0;
  if( db->xUpdateCallback ) m |= 1;
#ifdef SQLITE_ENABLE_PREUPDATE_HOOK
  if( db->xPreUpdateCallback ) m |= 2;
#endif
  return m;
}

static int stmtCacheComputeSchemaHash(sqlite3 *db, u32 *pOut){
  u32 h = 2166136261U;
  int i;
  if( db->nDb<=0 || db->nDb>255 ) return 0;
  for(i=0; i<db->nDb; i++){
    Schema *pSchema = db->aDb[i].pSchema;
    u32 v;
    if( pSchema==0 ) return 0;
    if( db->aDb[i].pBt!=0 ){
      if( (pSchema->schemaFlags & DB_SchemaLoaded)==0 ) return 0;
      if( sqlite3BtreeSchemaLocked(db->aDb[i].pBt) ) return 0;
    }
    v = (u32)pSchema->schema_cookie;
    h = (h ^ v) * 16777619U;
    v = (u32)pSchema->iGeneration;
    h = (h ^ v) * 16777619U;
    v = ((u32)pSchema->file_format << 8) | (u32)pSchema->enc
        | (db->aDb[i].pBt ? 0x10000U : 0U);
    h = (h ^ v) * 16777619U;
  }
  *pOut = h;
  return 1;
}

static void stmtCacheScanSchemaFlags(
  sqlite3 *db,
  u8 *pHasSpecial,
  u8 *pHasVtab
){
  int i;
  u8 hasSpecial = 0;
  u8 hasVtab = 0;
  for(i=0; i<db->nDb; i++){
    Schema *pSchema = db->aDb[i].pSchema;
    HashElem *e;
    if( !pSchema ) continue;
    for(e=sqliteHashFirst(&pSchema->tblHash); e; e=sqliteHashNext(e)){
      Table *pTab = (Table*)sqliteHashData(e);
      if( !pTab ) continue;
      if( IsVirtual(pTab) ){
        hasVtab = 1;
      }
      if( !hasSpecial && pTab->zName
       && sqlite3StrICmp(pTab->zName, "sqlite_stat4")==0 ){
        hasSpecial = 1;
      }
    }
    if( !hasSpecial ){
      for(e=sqliteHashFirst(&pSchema->idxHash); e; e=sqliteHashNext(e)){
        Index *pIdx = (Index*)sqliteHashData(e);
        if( pIdx && (pIdx->pPartIdxWhere!=0 || pIdx->aColExpr!=0) ){
          hasSpecial = 1;
          break;
        }
      }
    }
  }
  *pHasSpecial = hasSpecial;
  *pHasVtab = hasVtab;
}

static int stmtCacheSchemaBlocksParam(
  sqlite3 *db,
  DoltliteStmtCache *pCache,
  u32 schemaHash
){
  if( !pCache->specialCheckValid
   || pCache->specialCheckGen!=db->iStmtCacheGen
   || pCache->specialCheckSchemaHash!=schemaHash
  ){
    stmtCacheScanSchemaFlags(db, &pCache->hasSpecialIdxOrStat4, &pCache->hasVtab);
    pCache->specialCheckValid = 1;
    pCache->specialCheckGen = db->iStmtCacheGen;
    pCache->specialCheckSchemaHash = schemaHash;
  }
  return pCache->hasVtab || pCache->hasSpecialIdxOrStat4;
}

static void stmtCacheFreeIdleVdbe(sqlite3 *db, DoltliteStmtCacheSlot *pSlot){
  Vdbe *p = pSlot->pVdbe;
  if( !p ) return;
  assert( !pSlot->inUse );
  assert( p->ppVPrev==0 );
  pSlot->pVdbe = 0;
  p->pStmtCacheSlot = 0;
  if( p->zSql==pSlot->zOrigSql ){
    p->zSql = 0;
  }
  if( db->pVdbe ){
    db->pVdbe->ppVPrev = &p->pVNext;
  }
  p->pVNext = db->pVdbe;
  p->ppVPrev = &db->pVdbe;
  db->pVdbe = p;
  sqlite3VdbeDelete(p);
}

static int scIsSpace(unsigned char c){
  return c==' ' || c=='\t' || c=='\r' || c=='\n' || c=='\f' || c=='\v';
}

static int scIsDigit(unsigned char c){
  return c>='0' && c<='9';
}

static int scIsIdentStart(unsigned char c){
  return (c>='a' && c<='z') || (c>='A' && c<='Z') || c=='_' || c>=0x80;
}

static int scIsIdentCont(unsigned char c){
  return scIsIdentStart(c) || scIsDigit(c);
}

static const signed char aHexLut[256] = {
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
   0, 1, 2, 3, 4, 5, 6, 7, 8, 9,-1,-1,-1,-1,-1,-1,
  -1,10,11,12,13,14,15,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,10,11,12,13,14,15,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,
  -1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1,-1
};

static int scHexVal(unsigned char c){
  return (int)aHexLut[c];
}

static int scKwEq(const char *zTok, int nTok, const char *zKw, int nKw){
  int i;
  if( nTok!=nKw ) return 0;
  for(i=0; i<nTok; i++){
    unsigned char a = (unsigned char)zTok[i];
    if( a>='a' && a<='z' ) a = (unsigned char)(a - 'a' + 'A');
    if( a!=(unsigned char)zKw[i] ) return 0;
  }
  return 1;
}

static int scAtEnd(const char *p, const char *zEnd){
  return zEnd ? (p>=zEnd || *p=='\0') : (*p=='\0');
}

static int scNextNonSpaceIsOp(const char *p, const char *zEnd){
  while( !scAtEnd(p, zEnd) ){
    unsigned char c = (unsigned char)*p;
    if( !scIsSpace(c) ){
      return c=='+' || c=='-' || c=='*' || c=='/' || c=='%'
          || c=='&' || c=='|' || c=='~' || c=='<' || c=='>';
    }
    p++;
  }
  return 0;
}

static int scNextNonSpaceIsCommaOrRparen(const char *p, const char *zEnd){
  while( !scAtEnd(p, zEnd) ){
    unsigned char c = (unsigned char)*p;
    if( !scIsSpace(c) ){
      return c==',' || c==')';
    }
    p++;
  }
  return 0;
}

static int scKeywordIsForbidden(const char *z, int n){
  switch( n ){
    case 4:
      return scKwEq(z,4,"WITH",4)
          || scKwEq(z,4,"CASE",4)
          || scKwEq(z,4,"CAST",4)
          || scKwEq(z,4,"OVER",4);
    case 5:
      return scKwEq(z,5,"UNION",5);
    case 6:
      return scKwEq(z,6,"SELECT",6)
          || scKwEq(z,6,"PRAGMA",6)
          || scKwEq(z,6,"EXISTS",6)
          || scKwEq(z,6,"EXCEPT",6)
          || scKwEq(z,6,"WINDOW",6)
          || scKwEq(z,6,"ESCAPE",6)
          || scKwEq(z,6,"ATTACH",6)
          || scKwEq(z,6,"DETACH",6)
          || scKwEq(z,6,"VACUUM",6);
    case 7:
      return scKwEq(z,7,"EXPLAIN",7)
          || scKwEq(z,7,"COLLATE",7)
          || scKwEq(z,7,"ANALYZE",7)
          || scKwEq(z,7,"REINDEX",7);
    case 8:
      return scKwEq(z,8,"CONFLICT",8);
    case 9:
      return scKwEq(z,9,"RETURNING",9)
          || scKwEq(z,9,"INTERSECT",9)
          || scKwEq(z,9,"RECURSIVE",9);
    default:
      return 0;
  }
}

static int scKeywordIsNonFuncKw(const char *z, int n){
  switch( n ){
    case 2:
      return scKwEq(z,2,"IN",2) || scKwEq(z,2,"IS",2)
          || scKwEq(z,2,"AS",2) || scKwEq(z,2,"ON",2)
          || scKwEq(z,2,"BY",2);
    case 3:
      return scKwEq(z,3,"NOT",3) || scKwEq(z,3,"ALL",3)
          || scKwEq(z,3,"ASC",3);
    case 4:
      return scKwEq(z,4,"NULL",4) || scKwEq(z,4,"TRUE",4)
          || scKwEq(z,4,"JOIN",4) || scKwEq(z,4,"LEFT",4)
          || scKwEq(z,4,"FROM",4) || scKwEq(z,4,"INTO",4)
          || scKwEq(z,4,"DESC",4);
    case 5:
      return scKwEq(z,5,"FALSE",5) || scKwEq(z,5,"RIGHT",5)
          || scKwEq(z,5,"INNER",5) || scKwEq(z,5,"OUTER",5)
          || scKwEq(z,5,"CROSS",5) || scKwEq(z,5,"USING",5);
    case 7:
      return scKwEq(z,7,"NATURAL",7);
    case 8:
      return scKwEq(z,8,"DISTINCT",8);
    default:
      return 0;
  }
}

static int scAppendOut(ScCanonState *st, const char *zSrc, int nSrc){
  int need = st->nOut + nSrc;
  if( need >= DL_SC_MAX_SQL + 16 ) return 0;
  if( need + 1 > st->pCache->capTmpTemplate ){
    DoltliteStmtCache *pCache = st->pCache;
    if( pCache->pTmpTemplate==pCache->zInlineTemplate ){
      int newCap = DL_SC_INLINE_TPL * 2;
      char *pNew;
      while( newCap < need + 16 ) newCap *= 2;
      pNew = (char*)stmtCacheMalloc(newCap);
      if( !pNew ) return 0;
      if( st->nOut>0 ){
        memcpy(pNew, pCache->zInlineTemplate, (size_t)st->nOut);
      }
      pCache->pTmpTemplate = pNew;
      pCache->capTmpTemplate = newCap;
    }else if( !stmtCacheEnsureBuf(&pCache->pTmpTemplate,
                                  &pCache->capTmpTemplate, need + 16) ){
      return 0;
    }
  }
  memcpy(st->pCache->pTmpTemplate + st->nOut, zSrc, (size_t)nSrc);
  st->nOut = need;
  return 1;
}

static int scEmitParamPlaceholder(ScCanonState *st){
  int idx = st->nParams - 1;
  if( idx>=0 && idx<DL_SC_FAST_MAX_PARAMS ){
    int segStart = (idx==0) ? 0 : (int)st->pCache->aTmpSegOff[idx];
    st->pCache->aTmpSegOff[idx] = (u16)segStart;
    st->pCache->aTmpSegLen[idx] = (u16)(st->nOut - segStart);
    st->pCache->aTmpSegOff[idx + 1] = (u16)(st->nOut + 1);
  }
  if( !scAppendOut(st, "?", 1) ) return 0;
  if( !scAtEnd(st->p, st->zEnd) && scIsIdentStart((unsigned char)*st->p) ){
    st->bFastMatchBlocked = 1;
    if( !scAppendOut(st, " ", 1) ) return 0;
  }
  return 1;
}

static int scCanParamLiteral(
  const ScCanonState *st,
  const char *pAfter,
  int allowArith
){
  if( st->funcParenMask!=0 || st->bAfterLike ) return 0;
  if( st->nParams>=DL_SC_MAX_PARAMS ) return 0;
  if( st->clause==DL_CL_WHERE ){
    return (st->prevTok==DL_PTOK_CMP_OP || st->prevTok==DL_PTOK_DELIM)
        && !scNextNonSpaceIsOp(pAfter, st->zEnd);
  }
  if( st->clause==DL_CL_INS_VALUES ){
    return st->parenDepth==1 && st->prevTok==DL_PTOK_DELIM
        && scNextNonSpaceIsCommaOrRparen(pAfter, st->zEnd);
  }
  if( st->clause==DL_CL_UPD_SET ){
    if( st->prevTok==DL_PTOK_CMP_OP || st->prevTok==DL_PTOK_DELIM
     || (allowArith && st->prevTok==DL_PTOK_ARITH) ){
      return !scNextNonSpaceIsOp(pAfter, st->zEnd);
    }
  }
  return 0;
}

static int scNameIsVtabModule(sqlite3 *db, const char *zTok, int nTok){
#ifndef SQLITE_OMIT_VIRTUALTABLE
  char zBuf[64];
  if( nTok<=0 || nTok>=(int)sizeof(zBuf) ) return 0;
  memcpy(zBuf, zTok, (size_t)nTok);
  zBuf[nTok] = '\0';
  return sqlite3HashFind(&db->aModule, zBuf)!=0;
#else
  (void)db; (void)zTok; (void)nTok;
  return 0;
#endif
}

static int scNextNonSpaceIsDot(const char *p, const char *zEnd){
  while( !scAtEnd(p, zEnd) ){
    unsigned char c = (unsigned char)*p;
    if( !scIsSpace(c) ) return c=='.';
    p++;
  }
  return 0;
}

static int scHandleQuotedIdent(ScCanonState *st){
  const char *qStart = st->p;
  char closeCh = (*st->p=='[') ? ']' : *st->p;
  st->p++;
  while( !scAtEnd(st->p, st->zEnd) ){
    if( *st->p==closeCh ){
      st->p++;
      if( closeCh!=']' && !scAtEnd(st->p, st->zEnd) && *st->p==closeCh ){
        st->p++;
        continue;
      }
      break;
    }
    st->p++;
  }
  if( st->p==qStart+1 || st->p[-1]!=closeCh ) return 0;
  if( st->bExpectTbl ){
    int nInner = (int)(st->p - qStart) - 2;
    if( nInner>0 && scNameIsVtabModule(st->db, qStart+1, nInner) ){
      return 0;
    }
    if( !scNextNonSpaceIsDot(st->p, st->zEnd) ){
      st->bExpectTbl = 0;
    }
  }
  if( !scAppendOut(st, qStart, (int)(st->p - qStart)) ) return 0;
  st->prevTok = DL_PTOK_IDENT;
  return 1;
}

static int scHandleHexBlob(ScCanonState *st){
  const char *bStart = st->p;
  const char *q = st->p + 2;
  int nDecoded = 0;
  int mayParam;
  int canParam;

  mayParam = st->funcParenMask==0 && !st->bAfterLike
          && st->nParams<DL_SC_MAX_PARAMS
          && (st->clause==DL_CL_WHERE || st->clause==DL_CL_INS_VALUES
              || st->clause==DL_CL_UPD_SET)
          && (st->prevTok==DL_PTOK_CMP_OP || st->prevTok==DL_PTOK_DELIM);

  while( !scAtEnd(q, st->zEnd) && *q!='\'' ){
    int hi = (int)aHexLut[(unsigned char)q[0]];
    int lo;
    if( hi<0 ) return 0;
    if( scAtEnd(q + 1, st->zEnd) ) return 0;
    lo = (int)aHexLut[(unsigned char)q[1]];
    if( lo<0 ) return 0;
    if( mayParam && nDecoded<st->maxLenLimit ){
      if( st->nValBytes + nDecoded >= st->pCache->capTmpValBuf ){
        if( !stmtCacheEnsureBuf(&st->pCache->pTmpValBuf,
                                &st->pCache->capTmpValBuf,
                                st->nValBytes + nDecoded + 64) ){
          return 0;
        }
      }
      st->pCache->pTmpValBuf[st->nValBytes + nDecoded] = (char)((hi<<4) | lo);
    }
    nDecoded++;
    q += 2;
  }
  if( scAtEnd(q, st->zEnd) || *q!='\'' ) return 0;
  st->p = q + 1;

  canParam = scCanParamLiteral(st, st->p, 0);
  if( canParam && !scAtEnd(st->p, st->zEnd) && scIsDigit((unsigned char)*st->p) ){
    return 0;
  }
  if( canParam && nDecoded<=st->maxLenLimit ){
    u32 iOff = (u32)st->nValBytes;
    assert( mayParam );
    if( !stmtCacheEnsureParams(st->pCache, st->nParams + 1) ) return 0;
    st->nValBytes += nDecoded;
    st->pCache->aTmpParams[st->nParams].eType = DL_PARAM_BLOB;
    st->pCache->aTmpParams[st->nParams].iOff = iOff;
    st->pCache->aTmpParams[st->nParams].nLen = (u32)nDecoded;
    st->nParams++;
    if( !scEmitParamPlaceholder(st) ) return 0;
  }else{
    if( !scAppendOut(st, bStart, (int)(st->p - bStart)) ) return 0;
  }
  st->prevTok = DL_PTOK_OTHER;
  return 1;
}

static int scHandleString(ScCanonState *st){
  const char *sStart = st->p;
  const char *q = st->p + 1;
  int hasEsc = 0;
  int nUnesc = 0;
  int canParam;
  while( !scAtEnd(q, st->zEnd) ){
    if( *q=='\'' ){
      if( !scAtEnd(q+1, st->zEnd) && q[1]=='\'' ){
        hasEsc = 1;
        nUnesc++;
        q += 2;
        continue;
      }
      break;
    }
    nUnesc++;
    q++;
  }
  if( scAtEnd(q, st->zEnd) || *q!='\'' ) return 0;
  st->p = q + 1;

  canParam = scCanParamLiteral(st, st->p, 0);
  if( canParam && !scAtEnd(st->p, st->zEnd) && scIsDigit((unsigned char)*st->p) ){
    return 0;
  }
  if( canParam && nUnesc<=st->maxLenLimit ){
    u32 iOff = (u32)st->nValBytes;
    if( !stmtCacheEnsureParams(st->pCache, st->nParams + 1)
     || !stmtCacheEnsureBuf(&st->pCache->pTmpValBuf, &st->pCache->capTmpValBuf,
                            st->nValBytes + nUnesc + 1) ){
      return 0;
    }
    if( !hasEsc ){
      if( nUnesc>0 ){
        memcpy(st->pCache->pTmpValBuf + st->nValBytes, sStart+1, (size_t)nUnesc);
      }
      st->pCache->pTmpValBuf[st->nValBytes + nUnesc] = '\0';
    }else{
      const char *r = sStart + 1;
      char *w = st->pCache->pTmpValBuf + st->nValBytes;
      while( r < q ){
        if( *r=='\'' ){
          *w++ = '\'';
          r += 2;
        }else{
          *w++ = *r++;
        }
      }
      *w = '\0';
    }
    st->nValBytes += nUnesc + 1;
    st->pCache->aTmpParams[st->nParams].eType = DL_PARAM_TEXT;
    st->pCache->aTmpParams[st->nParams].iOff = iOff;
    st->pCache->aTmpParams[st->nParams].nLen = (u32)nUnesc;
    st->nParams++;
    if( !scEmitParamPlaceholder(st) ) return 0;
  }else{
    if( !scAppendOut(st, sStart, (int)(st->p - sStart)) ) return 0;
  }
  st->prevTok = DL_PTOK_OTHER;
  return 1;
}

static int scTryParamNumber(
  ScCanonState *st,
  const char *numStart,
  const char *numEnd,
  int isFloat,
  int isNeg
){
  int nNum = (int)(numEnd - numStart);
  if( !isFloat && nNum<=18 ){
    i64 val = 0;
    int k;
    for(k=0; k<nNum; k++){
      val = val*10 + (i64)(numStart[k] - '0');
    }
    if( !isNeg && st->prevTok==DL_PTOK_ARITH
     && st->nParams<DL_SC_FAST_MAX_PARAMS ){
      st->arithMask |= (1U << st->nParams);
    }
    if( !stmtCacheEnsureParams(st->pCache, st->nParams + 1) ) return -1;
    st->pCache->aTmpParams[st->nParams].eType = DL_PARAM_INT64;
    st->pCache->aTmpParams[st->nParams].u.iVal = isNeg ? -val : val;
    st->nParams++;
    st->p = numEnd;
    if( !scEmitParamPlaceholder(st) ) return -1;
    st->prevTok = DL_PTOK_OTHER;
    return 1;
  }
  if( isFloat && nNum<=60 ){
    char aNum[64];
    double rVal = 0.0;
    int aRc;
    memcpy(aNum, numStart, (size_t)nNum);
    aNum[nNum] = '\0';
    aRc = sqlite3AtoF(aNum, &rVal);
    if( aRc>0 && !sqlite3IsNaN(rVal)
     && !(rVal!=0.0 && rVal==rVal*2.0)
     && !(isNeg && rVal==0.0)
    ){
      if( !isNeg && st->prevTok==DL_PTOK_ARITH
       && st->nParams<DL_SC_FAST_MAX_PARAMS ){
        st->arithMask |= (1U << st->nParams);
      }
      if( !stmtCacheEnsureParams(st->pCache, st->nParams + 1) ) return -1;
      st->pCache->aTmpParams[st->nParams].eType = DL_PARAM_REAL;
      st->pCache->aTmpParams[st->nParams].u.rVal = isNeg ? -rVal : rVal;
      st->nParams++;
      st->p = numEnd;
      if( !scEmitParamPlaceholder(st) ) return -1;
      st->prevTok = DL_PTOK_OTHER;
      return 1;
    }
  }
  return 0;
}

static const char *scScanDecimalNum(
  const char *q,
  const char *zEnd,
  int *pIsFloat,
  int *pBadNum
){
  *pIsFloat = 0;
  *pBadNum = 0;
  while( !scAtEnd(q, zEnd) && scIsDigit((unsigned char)*q) ) q++;
  if( !scAtEnd(q, zEnd) && *q=='_' ){
    *pBadNum = 1;
    while( !scAtEnd(q, zEnd) && (scIsDigit((unsigned char)*q) || *q=='_') ) q++;
  }
  if( !*pBadNum && !scAtEnd(q, zEnd) && *q=='.' ){
    if( !scAtEnd(q+1, zEnd) && scIsDigit((unsigned char)q[1]) ){
      *pIsFloat = 1;
      q++;
      while( !scAtEnd(q, zEnd) && scIsDigit((unsigned char)*q) ) q++;
      if( !scAtEnd(q, zEnd) && *q=='_' ){
        *pBadNum = 1;
        while( !scAtEnd(q, zEnd) && (scIsDigit((unsigned char)*q) || *q=='_') ) q++;
      }
    }else{
      *pBadNum = 1;
      q++;
    }
  }
  if( !*pBadNum && !scAtEnd(q, zEnd) && (*q=='e' || *q=='E') ){
    const char *ePos = q + 1;
    if( !scAtEnd(ePos, zEnd) && (*ePos=='+' || *ePos=='-') ) ePos++;
    if( !scAtEnd(ePos, zEnd) && scIsDigit((unsigned char)*ePos) ){
      *pIsFloat = 1;
      q = ePos;
      while( !scAtEnd(q, zEnd) && scIsDigit((unsigned char)*q) ) q++;
    }else{
      *pBadNum = 1;
    }
  }
  if( !scAtEnd(q, zEnd) && (scIsIdentStart((unsigned char)*q) || *q=='.') ){
    *pBadNum = 1;
  }
  return q;
}

static int scHandleMinus(ScCanonState *st){
  if( !scAtEnd(st->p+1, st->zEnd) && st->p[1]=='-' ) return 0;
  if( (st->prevTok==DL_PTOK_CMP_OP || st->prevTok==DL_PTOK_DELIM)
   && st->funcParenMask==0 && !st->bAfterLike && st->nParams<DL_SC_MAX_PARAMS
  ){
    const char *q = st->p + 1;
    while( !scAtEnd(q, st->zEnd) && scIsSpace((unsigned char)*q) ) q++;
    if( !scAtEnd(q, st->zEnd) && scIsDigit((unsigned char)*q)
     && !(*q=='0' && !scAtEnd(q+1, st->zEnd) && (q[1]=='x' || q[1]=='X'))
    ){
      int isFloat = 0;
      int badNum = 0;
      const char *numEnd = scScanDecimalNum(q, st->zEnd, &isFloat, &badNum);
      if( !badNum && scCanParamLiteral(st, numEnd, 0) ){
        int rc = scTryParamNumber(st, q, numEnd, isFloat, 1);
        if( rc<0 ) return 0;
        if( rc>0 ) return 1;
      }
    }
  }
  if( !scAppendOut(st, "-", 1) ) return 0;
  st->p++;
  if( st->clause==DL_CL_UPD_SET
   && (st->prevTok==DL_PTOK_IDENT || st->prevTok==DL_PTOK_OTHER) ){
    st->prevTok = DL_PTOK_ARITH;
  }else{
    st->prevTok = DL_PTOK_OTHER;
  }
  return 1;
}

static int scHandleUnsignedNumber(ScCanonState *st){
  const char *numStart = st->p;
  if( *st->p=='0' && !scAtEnd(st->p+1, st->zEnd)
   && (st->p[1]=='x' || st->p[1]=='X')
  ){
    st->p += 2;
    while( !scAtEnd(st->p, st->zEnd)
        && (scHexVal((unsigned char)*st->p)>=0 || *st->p=='_') ){
      st->p++;
    }
  }else{
    int isFloat = 0;
    int badNum = 0;
    const char *numEnd = scScanDecimalNum(st->p, st->zEnd, &isFloat, &badNum);
    if( !badNum && scCanParamLiteral(st, numEnd, 1) ){
      int rc = scTryParamNumber(st, numStart, numEnd, isFloat, 0);
      if( rc<0 ) return 0;
      if( rc>0 ) return 1;
    }
    st->p = numEnd;
  }
  if( !scAppendOut(st, numStart, (int)(st->p - numStart)) ) return 0;
  st->prevTok = DL_PTOK_OTHER;
  return 1;
}

static int scHandleKeywordOrIdent(ScCanonState *st){
  const char *zTok = st->p;
  int nTok;
  while( !scAtEnd(st->p, st->zEnd) && scIsIdentCont((unsigned char)*st->p) ){
    st->p++;
  }
  nTok = (int)(st->p - zTok);
  if( scKeywordIsForbidden(zTok, nTok) ) return 0;
  if( !scAppendOut(st, zTok, nTok) ) return 0;

  if( st->stmtKind==DL_STMT_INSERT ){
    if( st->clause==DL_CL_INS_HEAD && scKwEq(zTok, nTok, "DEFAULT", 7) ) return 0;
    if( st->clause==DL_CL_INS_VALUES && scKwEq(zTok, nTok, "ON", 2) ) return 0;
  }else if( st->stmtKind==DL_STMT_UPDATE ){
    if( scKwEq(zTok, nTok, "FROM", 4) || scKwEq(zTok, nTok, "ON", 2) ) return 0;
  }

  if( st->bExpectTbl ){
    int keepExpect = 0;
    if( (st->stmtKind==DL_STMT_INSERT && st->clause==DL_CL_INS_HEAD)
     || (st->stmtKind==DL_STMT_UPDATE && st->clause==DL_CL_UPD_HEAD) ){
      if( scKwEq(zTok, nTok, "OR", 2) || scKwEq(zTok, nTok, "INTO", 4)
       || scKwEq(zTok, nTok, "REPLACE", 7) || scKwEq(zTok, nTok, "IGNORE", 6)
       || scKwEq(zTok, nTok, "ABORT", 5) || scKwEq(zTok, nTok, "FAIL", 4)
       || scKwEq(zTok, nTok, "ROLLBACK", 8) ){
        keepExpect = 1;
      }
    }
    if( !keepExpect ){
      if( scNameIsVtabModule(st->db, zTok, nTok) ) return 0;
      if( !scNextNonSpaceIsDot(st->p, st->zEnd) ){
        st->bExpectTbl = 0;
      }
    }
  }

  if( st->parenDepth==0 ){
    if( scKwEq(zTok, nTok, "WHERE", 5)
     && (st->clause==DL_CL_SEL_HEAD || st->clause==DL_CL_UPD_SET
         || st->clause==DL_CL_DEL_HEAD)
    ){
      st->clause = DL_CL_WHERE;
      st->bInFrom = 0;
      st->bExpectTbl = 0;
      st->bAfterLike = 0;
      st->betweenMask = 0;
      st->prevTok = DL_PTOK_OTHER;
      return 1;
    }
    if( st->stmtKind==DL_STMT_INSERT && st->clause==DL_CL_INS_HEAD
     && scKwEq(zTok, nTok, "VALUES", 6) ){
      st->clause = DL_CL_INS_VALUES;
      st->bExpectTbl = 0;
      st->prevTok = DL_PTOK_OTHER;
      return 1;
    }
    if( st->stmtKind==DL_STMT_UPDATE && st->clause==DL_CL_UPD_HEAD
     && scKwEq(zTok, nTok, "SET", 3) ){
      st->clause = DL_CL_UPD_SET;
      st->bExpectTbl = 0;
      st->prevTok = DL_PTOK_OTHER;
      return 1;
    }
    if( scKwEq(zTok, nTok, "GROUP", 5) || scKwEq(zTok, nTok, "ORDER", 5)
     || scKwEq(zTok, nTok, "HAVING", 6) || scKwEq(zTok, nTok, "LIMIT", 5)
     || scKwEq(zTok, nTok, "OFFSET", 6) ){
      st->clause = DL_CL_NO_PARAM;
      st->bInFrom = 0;
      st->bExpectTbl = 0;
      st->bAfterLike = 0;
      st->betweenMask = 0;
      st->prevTok = DL_PTOK_OTHER;
      return 1;
    }
  }

  if( (st->clause==DL_CL_SEL_HEAD || st->clause==DL_CL_DEL_HEAD)
   && (scKwEq(zTok, nTok, "FROM", 4) || scKwEq(zTok, nTok, "JOIN", 4)) ){
    if( st->clause==DL_CL_SEL_HEAD && scKwEq(zTok, nTok, "FROM", 4)
     && st->parenDepth==0 ){
      st->bInFrom = 1;
    }
    st->bExpectTbl = 1;
    st->prevTok = DL_PTOK_OTHER;
    return 1;
  }

  if( scKwEq(zTok, nTok, "BETWEEN", 7) ){
    st->betweenMask |= (1U << st->parenDepth);
    st->prevTok = DL_PTOK_CMP_OP;
  }else if( scKwEq(zTok, nTok, "AND", 3) ){
    if( st->betweenMask & (1U << st->parenDepth) ){
      st->betweenMask &= ~(1U << st->parenDepth);
      st->prevTok = DL_PTOK_CMP_OP;
    }else{
      if( st->parenDepth==0 ) st->bAfterLike = 0;
      st->prevTok = DL_PTOK_OTHER;
    }
  }else if( scKwEq(zTok, nTok, "OR", 2) ){
    /* Reject OR in WHERE so SQLite's whereOrTerm constant-simplification
    ** (e.g. a>2 OR (a=2 AND b>2), a=1 OR a=2) retains identical plans. */
    if( st->clause==DL_CL_WHERE ) return 0;
    if( st->parenDepth==0 ) st->bAfterLike = 0;
    st->prevTok = DL_PTOK_OTHER;
  }else if( scKwEq(zTok, nTok, "LIKE", 4) || scKwEq(zTok, nTok, "GLOB", 4)
         || scKwEq(zTok, nTok, "REGEXP", 6) || scKwEq(zTok, nTok, "MATCH", 5) ){
    st->bAfterLike = 1;
    st->prevTok = DL_PTOK_OTHER;
  }else if( scKeywordIsNonFuncKw(zTok, nTok) ){
    st->prevTok = DL_PTOK_OTHER;
  }else{
    st->prevTok = DL_PTOK_IDENT;
  }
  return 1;
}

static int stmtCacheCanonicalize(
  sqlite3 *db,
  DoltliteStmtCache *pCache,
  const char *zSql,
  int nBytes,
  DoltliteStmtCanon *pOut
){
  ScCanonState st;
  const char *zTok;
  int nTok;

  memset(&st, 0, sizeof(st));
  st.db = db;
  st.pCache = pCache;
  st.zSql = zSql;
  st.zEnd = nBytes>=0 ? (zSql + nBytes) : 0;
  st.p = zSql;
  st.maxLenLimit = db->aLimit[SQLITE_LIMIT_LENGTH];

  while( !scAtEnd(st.p, st.zEnd) && scIsSpace((unsigned char)*st.p) ){
    st.p++;
    if( (int)(st.p - zSql) > DL_SC_MAX_SQL ) return 0;
  }
  if( scAtEnd(st.p, st.zEnd) || !scIsIdentStart((unsigned char)*st.p) ) return 0;

  zTok = st.p;
  while( !scAtEnd(st.p, st.zEnd) && scIsIdentCont((unsigned char)*st.p) ) st.p++;
  nTok = (int)(st.p - zTok);
  if( scKwEq(zTok, nTok, "SELECT", 6) ){
    st.stmtKind = DL_STMT_SELECT;
    st.clause = DL_CL_SEL_HEAD;
  }else if( scKwEq(zTok, nTok, "INSERT", 6) || scKwEq(zTok, nTok, "REPLACE", 7) ){
    st.stmtKind = DL_STMT_INSERT;
    st.clause = DL_CL_INS_HEAD;
    st.bExpectTbl = 1;
  }else if( scKwEq(zTok, nTok, "UPDATE", 6) ){
    st.stmtKind = DL_STMT_UPDATE;
    st.clause = DL_CL_UPD_HEAD;
    st.bExpectTbl = 1;
  }else if( scKwEq(zTok, nTok, "DELETE", 6) ){
    st.stmtKind = DL_STMT_DELETE;
    st.clause = DL_CL_DEL_HEAD;
  }else{
    return 0;
  }
  if( !scAppendOut(&st, zTok, nTok) ) return 0;

  while( !scAtEnd(st.p, st.zEnd) ){
    unsigned char c;
    if( (int)(st.p - zSql) > DL_SC_MAX_SQL ) return 0;
    c = (unsigned char)*st.p;
    if( scIsSpace(c) ){
      const char *wsStart = st.p;
      do{ st.p++; }while( !scAtEnd(st.p, st.zEnd) && scIsSpace((unsigned char)*st.p) );
      if( !scAppendOut(&st, wsStart, (int)(st.p - wsStart)) ) return 0;
    }else if( c==';' ){
      st.p++;
      break;
    }else if( c=='?' || c==':' || c=='@' || c=='$' || c=='#' ){
      return 0;
    }else if( c=='/' && !scAtEnd(st.p+1, st.zEnd) && st.p[1]=='*' ){
      return 0;
    }else if( c=='"' || c=='`' || c=='[' ){
      if( !scHandleQuotedIdent(&st) ) return 0;
    }else if( (c=='X' || c=='x') && !scAtEnd(st.p+1, st.zEnd) && st.p[1]=='\'' ){
      if( !scHandleHexBlob(&st) ) return 0;
    }else if( c=='\'' ){
      if( !scHandleString(&st) ) return 0;
    }else if( c=='-' ){
      if( !scHandleMinus(&st) ) return 0;
    }else if( scIsDigit(c) ){
      if( !scHandleUnsignedNumber(&st) ) return 0;
    }else if( c=='(' ){
      if( st.parenDepth>=31 ) return 0;
      if( st.prevTok==DL_PTOK_IDENT ){
        st.funcParenMask |= (1U << st.parenDepth);
      }else{
        st.funcParenMask &= ~(1U << st.parenDepth);
      }
      st.parenDepth++;
      st.betweenMask &= ~(1U << st.parenDepth);
      if( !scAppendOut(&st, "(", 1) ) return 0;
      st.p++;
      st.prevTok = DL_PTOK_DELIM;
    }else if( c==')' ){
      if( st.parenDepth<=0 ) return 0;
      st.betweenMask &= ~(1U << st.parenDepth);
      st.parenDepth--;
      st.funcParenMask &= ~(1U << st.parenDepth);
      if( !scAppendOut(&st, ")", 1) ) return 0;
      st.p++;
      st.prevTok = DL_PTOK_OTHER;
    }else if( c==',' ){
      if( !scAppendOut(&st, ",", 1) ) return 0;
      st.p++;
      st.prevTok = DL_PTOK_DELIM;
      if( st.bInFrom && st.parenDepth==0 ) st.bExpectTbl = 1;
    }else if( c=='=' || c=='<' || c=='>' || c=='!' ){
      const char *opStart = st.p;
      int opLen = 1;
      if( !scAtEnd(st.p+1, st.zEnd) ){
        char c2 = st.p[1];
        if( (c=='=' && c2=='=') || (c=='!' && c2=='=')
         || (c=='<' && (c2=='=' || c2=='>' || c2=='<'))
         || (c=='>' && (c2=='=' || c2=='>')) ){
          opLen = 2;
        }
      }
      if( !scAppendOut(&st, opStart, opLen) ) return 0;
      st.p += opLen;
      st.prevTok = ((c=='<' && opLen==2 && opStart[1]=='<')
                 || (c=='>' && opLen==2 && opStart[1]=='>')
                 || (c=='!' && opLen==1)) ? DL_PTOK_OTHER : DL_PTOK_CMP_OP;
    }else if( c=='+' || c=='*' ){
      if( !scAppendOut(&st, st.p, 1) ) return 0;
      st.p++;
      st.prevTok = (st.clause==DL_CL_UPD_SET
                 && (st.prevTok==DL_PTOK_IDENT || st.prevTok==DL_PTOK_OTHER))
                 ? DL_PTOK_ARITH : DL_PTOK_OTHER;
    }else if( scIsIdentStart(c) ){
      if( !scHandleKeywordOrIdent(&st) ) return 0;
    }else{
      if( !scAppendOut(&st, st.p, 1) ) return 0;
      st.p++;
      st.prevTok = DL_PTOK_OTHER;
    }
  }

  if( st.parenDepth!=0 || st.nOut<=0 ) return 0;
  pCache->pTmpTemplate[st.nOut] = '\0';
  if( st.nParams==0 ){
    pCache->aTmpSegOff[0] = 0;
    pCache->aTmpSegLen[0] = (u16)st.nOut;
    pCache->tmpArithMask = 0;
    pCache->tmpFastMatchOk = 1;
  }else if( !st.bFastMatchBlocked && st.nParams<=DL_SC_FAST_MAX_PARAMS ){
    int lastOff = (int)pCache->aTmpSegOff[st.nParams];
    pCache->aTmpSegLen[st.nParams] = (u16)(st.nOut - lastOff);
    pCache->tmpArithMask = st.arithMask;
    pCache->tmpFastMatchOk = 1;
  }else{
    pCache->tmpFastMatchOk = 0;
  }
  pOut->zTemplate = pCache->pTmpTemplate;
  pOut->nTemplate = st.nOut;
  pOut->zOrigSql = zSql;
  pOut->nOrigSql = (int)(st.p - zSql);
  pOut->zOrigTail = st.p;
  pOut->hash = stmtCacheHashBytes(pCache->pTmpTemplate, st.nOut);
  pOut->nParams = (u16)st.nParams;
  pOut->nValBytes = st.nValBytes;
  return 1;
}

static void stmtCacheBindParams(
  sqlite3 *db,
  Vdbe *pVdbe,
  const DoltliteStmtParam *aParams,
  int nParams,
  char *valBuf,
  char *zOrigSql
){
  int i;
  for(i=0; i<nParams; i++){
    Mem *pVar = &pVdbe->aVar[i];
    const DoltliteStmtParam *pP = &aParams[i];
    assert( pVar->db==db );
    assert( (pVar->flags & (MEM_Dyn|MEM_Agg))==0 && pVar->szMalloc==0 );
    if( pP->eType==DL_PARAM_INT64 ){
      pVar->u.i = pP->u.iVal;
      pVar->flags = MEM_Int;
    }else if( pP->eType==DL_PARAM_TEXT_ORIG ){
      pVar->z = zOrigSql + pP->iOff;
      pVar->n = (int)pP->nLen;
      pVar->enc = SQLITE_UTF8;
      pVar->flags = MEM_Str | MEM_Static;
      pVar->xDel = 0;
    }else if( pP->eType==DL_PARAM_REAL ){
      pVar->u.r = pP->u.rVal;
      pVar->flags = MEM_Real;
    }else if( pP->eType==DL_PARAM_TEXT ){
      pVar->z = valBuf + pP->iOff;
      pVar->n = (int)pP->nLen;
      pVar->enc = SQLITE_UTF8;
      pVar->flags = MEM_Str | MEM_Static | MEM_Term;
      pVar->xDel = 0;
    }else{
      assert( pP->eType==DL_PARAM_BLOB );
      pVar->z = pP->nLen ? (valBuf + pP->iOff) : (char*)"";
      pVar->n = (int)pP->nLen;
      pVar->enc = SQLITE_UTF8;
      pVar->flags = MEM_Blob | MEM_Static;
      pVar->xDel = 0;
    }
  }
}

static int stmtCacheVdbeIsSafe(Vdbe *p, int nExpectedParams){
  int i;
  if( p==0 || p->explain || p->expired ) return 0;
  if( p->nVar!=nExpectedParams ) return 0;
  for(i=0; i<p->nVar; i++){
    if( p->aVar[i].uTemp!=0 ) return 0;
  }
  if( p->nOp<=0 || p->nOp>DL_SC_MAX_OPS ) return 0;
  if( p->pProgram!=0 ) return 0;
  for(i=0; i<p->nOp; i++){
    switch( p->aOp[i].opcode ){
      case OP_VBegin:
      case OP_VCheck:
      case OP_VColumn:
      case OP_VCreate:
      case OP_VDestroy:
      case OP_VFilter:
      case OP_VInitIn:
      case OP_VNext:
      case OP_VOpen:
      case OP_VRename:
      case OP_VUpdate:
      case OP_Program:
      case OP_Param:
      case OP_ParseSchema:
      case OP_Expire:
      case OP_DropTable:
      case OP_DropIndex:
      case OP_DropTrigger:
      case OP_CreateBtree:
      case OP_Clear:
      case OP_Destroy:
      case OP_Vacuum:
      case OP_JournalMode:
      case OP_Pagecount:
      case OP_MaxPgcnt:
      case OP_LoadAnalysis:
      case OP_Savepoint:
      case OP_AutoCommit:
      case OP_SetCookie:
      case OP_SqlExec:
        return 0;
      default:
        break;
    }
  }
  return 1;
}

static int stmtCacheQuickMayHaveParam(const char *p, const char *zEnd){
  const char *pStart = p;
  int hasLit = 0;
  unsigned char prev = 0;
  while( !scAtEnd(p, zEnd) ){
    unsigned char c = (unsigned char)*p;
    if( (int)(p - pStart) > DL_SC_MAX_SQL ) return 0;
    if( c==';' ) break;
    if( c=='?' || c==':' || c=='@' || c=='$' || c=='#' ) return 0;
    if( c=='-' && !scAtEnd(p+1, zEnd) && p[1]=='-' ) return 0;
    if( c=='/' && !scAtEnd(p+1, zEnd) && p[1]=='*' ) return 0;
    if( c=='\'' || (scIsDigit(c) && !scIsIdentCont(prev)) ){
      hasLit = 1;
    }
    prev = c;
    p++;
  }
  return hasLit;
}

static void stmtCacheTouchMru(DoltliteStmtCache *pCache, u8 slotIdx){
  int i;
  int n = (int)pCache->nMru;
  if( n>0 && pCache->aMru[0]==slotIdx ) return;
  for(i=1; i<n; i++){
    if( pCache->aMru[i]==slotIdx ){
      memmove(&pCache->aMru[1], &pCache->aMru[0], (size_t)i);
      pCache->aMru[0] = slotIdx;
      return;
    }
  }
  if( n<DL_SC_MRU_SIZE ){
    if( n>0 ) memmove(&pCache->aMru[1], &pCache->aMru[0], (size_t)n);
    pCache->nMru = (u8)(n + 1);
  }else{
    memmove(&pCache->aMru[1], &pCache->aMru[0], (size_t)(DL_SC_MRU_SIZE - 1));
  }
  pCache->aMru[0] = slotIdx;
}

static SQLITE_INLINE int scMatchSeg(
  const char *p,
  const char *zEnd,
  const char *zSeg,
  int nSeg
){
  if( nSeg==0 ) return 1;
  if( !zEnd ){
    int k;
    for(k=0; k<nSeg; k++){
      if( p[k]!=zSeg[k] ) return 0;
    }
    return 1;
  }
  if( (int)(zEnd - p)<nSeg ) return 0;
  if( nSeg==1 ) return p[0]==zSeg[0];
  if( nSeg==2 ) return p[0]==zSeg[0] && p[1]==zSeg[1];
  return p[0]==zSeg[0] && memcmp(p, zSeg, (size_t)nSeg)==0;
}

static SQLITE_NOINLINE int scFastParseStringSlow(
  const char **pp,
  const char *zOrigSql,
  const char *zEnd,
  int maxLenLimit,
  DoltliteStmtCacheSlot *pSlot,
  int *pnValBytes,
  DoltliteStmtParam *pParam
){
  const char *sStart = *pp + 1;
  const char *q = sStart;
  const char *p;
  int hasEsc = 0;
  int nUnesc = 0;
  u32 iOff;

  while( !scAtEnd(q, zEnd) ){
    if( *q=='\'' ){
      if( !scAtEnd(q + 1, zEnd) && q[1]=='\'' ){
        hasEsc = 1;
        nUnesc++;
        q += 2;
        continue;
      }
      break;
    }
    nUnesc++;
    q++;
  }
  if( scAtEnd(q, zEnd) || *q!='\'' ) return 0;
  p = q + 1;
  if( nUnesc>maxLenLimit ) return 0;
  if( !scAtEnd(p, zEnd) && scIsDigit((unsigned char)*p) ) return 0;
  if( !hasEsc ){
    pParam->eType = DL_PARAM_TEXT_ORIG;
    pParam->iOff = (u32)(sStart - zOrigSql);
    pParam->nLen = (u32)nUnesc;
    *pp = p;
    return 1;
  }
  iOff = (u32)*pnValBytes;
  if( !stmtCacheEnsureBuf(&pSlot->valBuf, &pSlot->capValBuf,
                          *pnValBytes + nUnesc + 1) ){
    return 0;
  }
  {
    const char *r = sStart;
    char *w = pSlot->valBuf + *pnValBytes;
    while( r<q ){
      if( *r=='\'' ){ *w++ = '\''; r += 2; }
      else { *w++ = *r++; }
    }
    *w = '\0';
  }
  *pnValBytes += nUnesc + 1;
  pParam->eType = DL_PARAM_TEXT;
  pParam->iOff = iOff;
  pParam->nLen = (u32)nUnesc;
  *pp = p;
  return 1;
}

static SQLITE_INLINE int scFastParseString(
  const char **pp,
  const char *zOrigSql,
  const char *zEnd,
  int maxLenLimit,
  DoltliteStmtCacheSlot *pSlot,
  int *pnValBytes,
  DoltliteStmtParam *pParam
){
  if( !zEnd ){
    const char *sStart = *pp + 1;
    const char *q = strchr(sStart, '\'');
    if( !q ) return 0;
    if( q[1]!='\'' ){
      const char *p = q + 1;
      int nUnesc = (int)(q - sStart);
      if( nUnesc>maxLenLimit || scIsDigit((unsigned char)*p) ) return 0;
      pParam->eType = DL_PARAM_TEXT_ORIG;
      pParam->iOff = (u32)(sStart - zOrigSql);
      pParam->nLen = (u32)nUnesc;
      *pp = p;
      return 1;
    }
  }
  return scFastParseStringSlow(pp, zOrigSql, zEnd, maxLenLimit,
                               pSlot, pnValBytes, pParam);
}

static SQLITE_NOINLINE int scFastParseHexBlobSlow(
  const char **pp,
  const char *zEnd,
  int maxLenLimit,
  DoltliteStmtCacheSlot *pSlot,
  int *pnValBytes,
  DoltliteStmtParam *pParam
){
  const char *p = *pp;
  const char *q = p + 2;
  u32 iOff = (u32)*pnValBytes;
  int nDecoded = 0;
  while( !scAtEnd(q, zEnd) && *q!='\'' ){
    int hi = (int)aHexLut[(unsigned char)q[0]];
    int lo;
    if( hi<0 || scAtEnd(q + 1, zEnd) ) return 0;
    lo = (int)aHexLut[(unsigned char)q[1]];
    if( lo<0 || nDecoded>=maxLenLimit ) return 0;
    if( *pnValBytes + nDecoded >= pSlot->capValBuf
     && !stmtCacheEnsureBuf(&pSlot->valBuf, &pSlot->capValBuf,
                            *pnValBytes + nDecoded + 64) ){
      return 0;
    }
    pSlot->valBuf[*pnValBytes + nDecoded] = (char)((hi<<4) | lo);
    nDecoded++;
    q += 2;
  }
  if( scAtEnd(q, zEnd) || *q!='\'' ) return 0;
  p = q + 1;
  if( !scAtEnd(p, zEnd) && scIsDigit((unsigned char)*p) ) return 0;
  *pnValBytes += nDecoded;
  pParam->eType = DL_PARAM_BLOB;
  pParam->iOff = iOff;
  pParam->nLen = (u32)nDecoded;
  *pp = p;
  return 1;
}

static SQLITE_INLINE int scFastParseHexBlob(
  const char **pp,
  const char *zEnd,
  int maxLenLimit,
  DoltliteStmtCacheSlot *pSlot,
  int *pnValBytes,
  DoltliteStmtParam *pParam
){
  if( !zEnd ){
    const char *p = *pp;
    const char *q = strchr(p + 2, '\'');
    u32 iOff = (u32)*pnValBytes;
    int nHex, nDecoded, k, err = 0;
    const unsigned char *s;
    char *w;
    if( !q ) return 0;
    nHex = (int)(q - (p + 2));
    if( (nHex & 1)!=0 ) return 0;
    nDecoded = nHex >> 1;
    if( nDecoded>maxLenLimit ) return 0;
    if( nDecoded>0
     && !stmtCacheEnsureBuf(&pSlot->valBuf, &pSlot->capValBuf,
                            *pnValBytes + nDecoded) ){
      return 0;
    }
    s = (const unsigned char*)(p + 2);
    w = pSlot->valBuf + *pnValBytes;
    for(k=0; k<nDecoded; k++){
      int hi = (int)aHexLut[s[0]];
      int lo = (int)aHexLut[s[1]];
      err |= hi | lo;
      w[k] = (char)((hi << 4) | lo);
      s += 2;
    }
    if( err<0 ) return 0;
    p = q + 1;
    if( scIsDigit((unsigned char)*p) ) return 0;
    *pnValBytes += nDecoded;
    pParam->eType = DL_PARAM_BLOB;
    pParam->iOff = iOff;
    pParam->nLen = (u32)nDecoded;
    *pp = p;
    return 1;
  }
  return scFastParseHexBlobSlow(pp, zEnd, maxLenLimit,
                                pSlot, pnValBytes, pParam);
}

static SQLITE_INLINE int scFastParseParam(
  const char **pp,
  const char *zOrigSql,
  const char *zEnd,
  int allowNonUnsigned,
  int maxLenLimit,
  DoltliteStmtCacheSlot *pSlot,
  int *pnValBytes,
  DoltliteStmtParam *pParam
){
  const char *p = *pp;
  unsigned char c;
  if( scAtEnd(p, zEnd) ) return 0;
  c = (unsigned char)*p;

  if( scIsDigit(c)
   || (c=='-' && allowNonUnsigned && !scAtEnd(p + 1, zEnd)
       && scIsDigit((unsigned char)p[1]))
  ){
    int isNeg = (c=='-');
    i64 val = 0;
    int nDig = 0;
    if( isNeg ) p++;
    if( !zEnd ){
      unsigned char d;
      while( (unsigned)((d = (unsigned char)*p) - '0') <= 9U ){
        if( ++nDig > 18 ) return 0;
        val = val * 10 + (i64)(d - '0');
        p++;
      }
      if( d=='.' || d=='e' || d=='E' || d=='_' || scIsIdentStart(d) ){
        return 0;
      }
    }else{
      while( !scAtEnd(p, zEnd) && scIsDigit((unsigned char)*p) ){
        if( ++nDig > 18 ) return 0;
        val = val * 10 + (i64)(*p - '0');
        p++;
      }
      if( !scAtEnd(p, zEnd) ){
        unsigned char nx = (unsigned char)*p;
        if( nx=='.' || nx=='e' || nx=='E' || nx=='_' || scIsIdentStart(nx) ){
          return 0;
        }
      }
    }
    pParam->eType = DL_PARAM_INT64;
    pParam->u.iVal = isNeg ? -val : val;
    *pp = p;
    return 1;
  }

  if( !allowNonUnsigned ) return 0;

  if( c=='\'' ){
    return scFastParseString(pp, zOrigSql, zEnd, maxLenLimit,
                             pSlot, pnValBytes, pParam);
  }

  if( (c=='X' || c=='x') && !scAtEnd(p + 1, zEnd) && p[1]=='\'' ){
    return scFastParseHexBlob(pp, zEnd, maxLenLimit,
                              pSlot, pnValBytes, pParam);
  }

  return 0;
}

static int stmtCacheFinishCheckout(
  sqlite3 *db,
  DoltliteStmtCache *pCache,
  DoltliteStmtCacheSlot *pSlot,
  u8 slotIdx,
  const char *zOrigSql,
  int nOrigSql,
  const char *zOrigTail,
  int nCopyValBytes,
  sqlite3_stmt **ppStmt,
  const char **pzTail
){
  Vdbe *pVdbe = pSlot->pVdbe;
  if( !stmtCacheEnsureBuf(&pSlot->zOrigSql, &pSlot->capOrigSql,
                          nOrigSql + 1) ){
    return -1;
  }
  if( nCopyValBytes>0 ){
    if( !stmtCacheEnsureBuf(&pSlot->valBuf, &pSlot->capValBuf, nCopyValBytes) ){
      return -1;
    }
    memcpy(pSlot->valBuf, pCache->pTmpValBuf, (size_t)nCopyValBytes);
  }
  memcpy(pSlot->zOrigSql, zOrigSql, (size_t)nOrigSql);
  pSlot->zOrigSql[nOrigSql] = '\0';

  if( pSlot->nParams>0 ){
    stmtCacheBindParams(db, pVdbe, pCache->aTmpParams,
                        (int)pSlot->nParams, pSlot->valBuf, pSlot->zOrigSql);
  }
  pVdbe->zSql = pSlot->zOrigSql;
  pVdbe->bAutoParam = 1;
  pVdbe->pStmtCacheSlot = pSlot;
  pVdbe->rc = SQLITE_OK;
  pVdbe->eVdbeState = VDBE_READY_STATE;
  pVdbe->pResultRow = 0;
  pVdbe->nChange = 0;
  pVdbe->nBindTooBig = 0;

  assert( pVdbe->ppVPrev==0 );
  if( db->pVdbe ){
    db->pVdbe->ppVPrev = &pVdbe->pVNext;
  }
  pVdbe->pVNext = db->pVdbe;
  pVdbe->ppVPrev = &db->pVdbe;
  db->pVdbe = pVdbe;

  pSlot->inUse = 1;
  pSlot->lruTick = ++pCache->lruClock;
  if( pSlot->bFastMatch ){
    stmtCacheTouchMru(pCache, slotIdx);
  }
  sqlite3ErrorClear(db);
  *ppStmt = (sqlite3_stmt*)pVdbe;
  if( pzTail ) *pzTail = zOrigTail;
  return 1;
}

static int stmtCacheTryFastMru(
  sqlite3 *db,
  DoltliteStmtCache *pCache,
  const char *zSql,
  const char *pLead,
  const char *zEnd,
  u32 schemaHash,
  u8 prepFlags,
  u8 hookMask,
  sqlite3_stmt **ppStmt,
  const char **pzTail
){
  int m;
  int nMru = (int)pCache->nMru;
  int maxSqlLen = db->aLimit[SQLITE_LIMIT_SQL_LENGTH];
  int maxVar = db->aLimit[SQLITE_LIMIT_VARIABLE_NUMBER];
  int maxLen = db->aLimit[SQLITE_LIMIT_LENGTH];
  u32 gen = db->iStmtCacheGen;

  if( nMru==0 || (int)(pLead - zSql) > DL_SC_MAX_SQL ) return 0;

  for(m=0; m<nMru; m++){
    u8 slotIdx = pCache->aMru[m];
    DoltliteStmtCacheSlot *pSlot = &pCache->aSlot[slotIdx];
    const u16 *aSegOff;
    const u16 *aSegLen;
    const char *p;
    int i, nParams, nValBytes, nOrigSql;

    if( pSlot->pVdbe==0 || pSlot->inUse || !pSlot->bFastMatch ) continue;
    if( pSlot->gen!=gen || pSlot->schemaHash!=schemaHash ) continue;
    if( pSlot->dbFlags!=db->flags || pSlot->mDbFlags!=db->mDbFlags ) continue;
    if( pSlot->dbOptFlags!=db->dbOptFlags || pSlot->nDb!=(u8)db->nDb ) continue;
    if( pSlot->prepFlags!=prepFlags || pSlot->hookMask!=hookMask ) continue;
    nParams = (int)pSlot->nParams;
    if( nParams==0 ){
      if( !scMatchSeg(pLead, zEnd, pSlot->zTemplate, pSlot->nTemplate) ){
        continue;
      }
      p = pLead + pSlot->nTemplate;
    }else{
      if( nParams>maxVar ) continue;
      if( !stmtCacheEnsureParams(pCache, nParams) ) continue;
      aSegOff = (const u16*)(pSlot->zTemplate + ((pSlot->nTemplate + 2) & ~1));
      aSegLen = aSegOff + (nParams + 1);
      if( !scMatchSeg(pLead, zEnd, pSlot->zTemplate, (int)aSegLen[0]) ){
        continue;
      }

      p = pLead + aSegLen[0];
      nValBytes = 0;
      for(i=0; i<nParams; i++){
        int allowNonUnsigned = (pSlot->arithMask & (1U << i))==0;
        if( !scFastParseParam(&p, zSql, zEnd, allowNonUnsigned, maxLen,
                              pSlot, &nValBytes, &pCache->aTmpParams[i]) ){
          break;
        }
        if( !scMatchSeg(p, zEnd,
                        pSlot->zTemplate + aSegOff[i + 1],
                        (int)aSegLen[i + 1]) ){
          break;
        }
        p += aSegLen[i + 1];
      }
      if( i<nParams ) continue;
    }

    if( !scAtEnd(p, zEnd) ){
      if( *p==';' ){
        p++;
      }else{
        continue;
      }
    }
    nOrigSql = (int)(p - zSql);
    if( nOrigSql>DL_SC_MAX_SQL || nOrigSql>maxSqlLen ) return 0;

    return stmtCacheFinishCheckout(db, pCache, pSlot, slotIdx,
                                   zSql, nOrigSql, p, 0, ppStmt, pzTail);
  }
  return 0;
}

int doltliteStmtCacheCheckout(
  sqlite3 *db,
  const char *zSql,
  int nBytes,
  u32 prepFlags,
  sqlite3_stmt **ppStmt,
  const char **pzTail,
  DoltliteStmtCanon *pOut
){
  const char *pLead;
  const char *zEnd;
  unsigned char firstCh;
  u32 schemaHash;
  u8 hookMask;
  DoltliteStmtCache *pCache;
  u32 setIdx;
  int w;

  assert( sqlite3_mutex_held(db->mutex) );
  if( zSql==0 || nBytes==0 ) return -1;
  if( ENC(db)!=SQLITE_UTF8 ) return -1;
#ifndef SQLITE_OMIT_VIRTUALTABLE
  if( db->pVtabCtx!=0 || db->pDisconnect!=0 ) return -1;
#endif
  if( db->pInternalRowidTable!=0 || db->bDoltliteHistoricalCheck ) return -1;
  if( (db->mDbFlags & ~(DBFLAG_PreferBuiltin|DBFLAG_SchemaKnownOk|DBFLAG_EncodingFixed))!=0 ){
    return -1;
  }
  if( db->flags & SQLITE_StmtScanStatus ) return -1;
#ifdef SQLITE_DEBUG
  if( db->flags & (SQLITE_VdbeListing|SQLITE_ParserTrace|SQLITE_VdbeEQP) ){
    return -1;
  }
#endif
  if( nBytes>0 && nBytes>db->aLimit[SQLITE_LIMIT_SQL_LENGTH] ) return -1;

  zEnd = nBytes>=0 ? (zSql + nBytes) : 0;
  pLead = zSql;
  while( !scAtEnd(pLead, zEnd) && scIsSpace((unsigned char)*pLead) ){
    pLead++;
  }
  if( scAtEnd(pLead, zEnd) ) return -1;
  firstCh = (unsigned char)*pLead;
  if( firstCh>='a' && firstCh<='z' ) firstCh = (unsigned char)(firstCh - 'a' + 'A');
  if( firstCh!='S' && firstCh!='I' && firstCh!='U' && firstCh!='D' && firstCh!='R' ){
    return -1;
  }

  if( !stmtCacheComputeSchemaHash(db, &schemaHash) ) return -1;

  pCache = db->pStmtCache;
  if( pCache==0 ){
    u8 hasSpecial = 0;
    u8 hasVtab = 0;
    if( !stmtCacheQuickMayHaveParam(pLead, zEnd) ) return -1;
    stmtCacheScanSchemaFlags(db, &hasSpecial, &hasVtab);
    if( hasVtab || hasSpecial ) return -1;
    pCache = (DoltliteStmtCache*)stmtCacheMalloc(sizeof(DoltliteStmtCache));
    if( pCache==0 ) return -1;
    memset(pCache, 0, sizeof(DoltliteStmtCache));
    pCache->specialCheckValid = 1;
    pCache->specialCheckGen = db->iStmtCacheGen;
    pCache->specialCheckSchemaHash = schemaHash;
    pCache->hasSpecialIdxOrStat4 = hasSpecial;
    pCache->hasVtab = hasVtab;
    pCache->pTmpTemplate = pCache->zInlineTemplate;
    pCache->capTmpTemplate = DL_SC_INLINE_TPL;
    pCache->aTmpParams = pCache->aInlineParams;
    pCache->capTmpParams = DL_SC_INLINE_PARAMS;
    db->pStmtCache = pCache;
  }else if( stmtCacheSchemaBlocksParam(db, pCache, schemaHash) ){
    return -1;
  }

  hookMask = stmtCacheHookMask(db);
  if( pCache->nMru>0 ){
    int fastRc = stmtCacheTryFastMru(db, pCache, zSql, pLead, zEnd,
                                     schemaHash, (u8)prepFlags, hookMask,
                                     ppStmt, pzTail);
    if( fastRc!=0 ) return fastRc;
  }

  if( !stmtCacheCanonicalize(db, pCache, zSql, nBytes, pOut) ){
    return -1;
  }
  if( pOut->nOrigSql > db->aLimit[SQLITE_LIMIT_SQL_LENGTH] ) return -1;
  if( (int)pOut->nParams > db->aLimit[SQLITE_LIMIT_VARIABLE_NUMBER] ) return -1;

  pOut->schemaHash = schemaHash;
  pOut->gen = db->iStmtCacheGen;
  pOut->prepFlags = (u8)prepFlags;
  pOut->hookMask = hookMask;

  setIdx = (u32)((pOut->hash ^ (pOut->hash >> 32)) & (DL_SC_SETS - 1));
  for(w=0; w<DL_SC_WAYS; w++){
    u8 slotIdx = (u8)(setIdx * DL_SC_WAYS + w);
    DoltliteStmtCacheSlot *pSlot = &pCache->aSlot[slotIdx];
    Vdbe *pVdbe = pSlot->pVdbe;
    if( pVdbe==0 || pSlot->inUse ) continue;
    if( pSlot->hash!=pOut->hash ) continue;
    if( pSlot->nTemplate!=pOut->nTemplate ) continue;
    if( pSlot->gen!=pOut->gen ) continue;
    if( pSlot->schemaHash!=schemaHash ) continue;
    if( pSlot->dbFlags!=db->flags ) continue;
    if( pSlot->mDbFlags!=db->mDbFlags ) continue;
    if( pSlot->dbOptFlags!=db->dbOptFlags ) continue;
    if( pSlot->nDb!=(u8)db->nDb ) continue;
    if( pSlot->prepFlags!=pOut->prepFlags ) continue;
    if( pSlot->hookMask!=hookMask ) continue;
    if( pSlot->nParams!=pOut->nParams ) continue;
    if( memcmp(pSlot->zTemplate, pOut->zTemplate, (size_t)pOut->nTemplate)!=0 ){
      continue;
    }

    return stmtCacheFinishCheckout(db, pCache, pSlot, slotIdx,
                                   pOut->zOrigSql, pOut->nOrigSql,
                                   pOut->zOrigTail, pOut->nValBytes,
                                   ppStmt, pzTail);
  }

  /* Admit exact-SQL (0-param) statements on their second execution so
  ** one-shot queries never pollute cache/MRU slots or trigger extra store
  ** allocations during single-fault OOM tests (e.g. walvfs-3.2). */
  if( pOut->nParams==0 ){
    u64 h = pOut->hash ? pOut->hash : 1;
    int k, seen = 0;
    for(k=0; k<DL_SC_ZERO_SEEN_SIZE; k++){
      if( pCache->aZeroSeen[k]==h ){
        seen = 1;
        break;
      }
    }
    if( !seen ){
      pCache->aZeroSeen[pCache->iZeroSeen & (DL_SC_ZERO_SEEN_SIZE - 1)] = h;
      pCache->iZeroSeen++;
      return -1;
    }
  }

  return 0;
}

int doltliteStmtCacheStore(
  sqlite3 *db,
  Vdbe *pVdbe,
  const DoltliteStmtCanon *pCanon
){
  DoltliteStmtCache *pCache = db->pStmtCache;
  u32 setIdx;
  int w;
  DoltliteStmtCacheSlot *pVictim = 0;

  assert( sqlite3_mutex_held(db->mutex) );
  if( pCache==0 ) return 0;
  if( pCanon->gen!=db->iStmtCacheGen ) return 0;
  if( !stmtCacheVdbeIsSafe(pVdbe, (int)pCanon->nParams) ) return 0;

  setIdx = (u32)((pCanon->hash ^ (pCanon->hash >> 32)) & (DL_SC_SETS - 1));
  for(w=0; w<DL_SC_WAYS; w++){
    DoltliteStmtCacheSlot *pSlot = &pCache->aSlot[setIdx * DL_SC_WAYS + w];
    if( pSlot->pVdbe==0 ){
      pVictim = pSlot;
      break;
    }
    if( !pSlot->inUse ){
      if( pVictim==0 || (int)(pSlot->lruTick - pVictim->lruTick)<0 ){
        pVictim = pSlot;
      }
    }
  }
  if( pVictim==0 ) return 0;

  if( pVictim->pVdbe ){
    stmtCacheFreeIdleVdbe(db, pVictim);
  }

  {
    int bFast = (pCache->tmpFastMatchOk && pCanon->nParams<=DL_SC_FAST_MAX_PARAMS);
    int bNeedSegs = (bFast && pCanon->nParams>0);
    int segPad = (pCanon->nTemplate + 2) & ~1;
    int nSeg = (int)pCanon->nParams + 1;
    int needTpl = bNeedSegs ? (segPad + 2 * nSeg * (int)sizeof(u16))
                            : (pCanon->nTemplate + 1);
    if( !stmtCacheEnsureBuf(&pVictim->zTemplate, &pVictim->capTemplate, needTpl)
     || !stmtCacheEnsureBuf(&pVictim->zOrigSql, &pVictim->capOrigSql,
                            pCanon->nOrigSql + 1)
     || (pCanon->nValBytes>0
         && !stmtCacheEnsureBuf(&pVictim->valBuf, &pVictim->capValBuf,
                                pCanon->nValBytes))
    ){
      return 0;
    }
    memcpy(pVictim->zTemplate, pCanon->zTemplate, (size_t)pCanon->nTemplate);
    pVictim->zTemplate[pCanon->nTemplate] = '\0';
    if( bNeedSegs ){
      u16 *aDst = (u16*)(pVictim->zTemplate + segPad);
      memcpy(aDst, pCache->aTmpSegOff, (size_t)nSeg * sizeof(u16));
      memcpy(aDst + nSeg, pCache->aTmpSegLen, (size_t)nSeg * sizeof(u16));
      pVictim->arithMask = pCache->tmpArithMask;
      pVictim->bFastMatch = 1;
    }else{
      pVictim->bFastMatch = bFast ? 1 : 0;
      pVictim->arithMask = 0;
    }
  }
  memcpy(pVictim->zOrigSql, pCanon->zOrigSql, (size_t)pCanon->nOrigSql);
  pVictim->zOrigSql[pCanon->nOrigSql] = '\0';
  if( pCanon->nValBytes>0 ){
    memcpy(pVictim->valBuf, pCache->pTmpValBuf, (size_t)pCanon->nValBytes);
  }

  if( pVdbe->zSql ){
    sqlite3DbFree(db, pVdbe->zSql);
  }
  pVdbe->zSql = pVictim->zOrigSql;

  if( pCanon->nParams>0 ){
    stmtCacheBindParams(db, pVdbe, pCache->aTmpParams,
                        (int)pCanon->nParams, pVictim->valBuf, pVictim->zOrigSql);
  }

  pVictim->pVdbe = pVdbe;
  pVictim->nTemplate = pCanon->nTemplate;
  pVictim->hash = pCanon->hash;
  pVictim->dbFlags = db->flags;
  pVictim->mDbFlags = db->mDbFlags;
  pVictim->dbOptFlags = db->dbOptFlags;
  pVictim->schemaHash = pCanon->schemaHash;
  pVictim->gen = pCanon->gen;
  pVictim->nDb = (u8)db->nDb;
  pVictim->prepFlags = pCanon->prepFlags;
  pVictim->hookMask = pCanon->hookMask;
  pVictim->nParams = pCanon->nParams;
  pVictim->inUse = 1;
  pVictim->lruTick = ++pCache->lruClock;
  if( pVictim->bFastMatch ){
    stmtCacheTouchMru(pCache, (u8)(pVictim - pCache->aSlot));
  }

  pVdbe->prepFlags = pCanon->prepFlags;
  pVdbe->bAutoParam = 1;
  pVdbe->pStmtCacheSlot = pVictim;
  return 1;
}

int doltliteStmtCacheRelease(Vdbe *p, int rc){
  sqlite3 *db = p->db;
  DoltliteStmtCacheSlot *pSlot = (DoltliteStmtCacheSlot*)p->pStmtCacheSlot;
  int i;

  assert( pSlot!=0 );
  assert( sqlite3_mutex_held(db->mutex) );

  if( rc!=SQLITE_OK
   || p->expired
   || p->eVdbeState<VDBE_READY_STATE
   || pSlot->gen!=db->iStmtCacheGen
   || db->eOpenState!=SQLITE_STATE_OPEN
   || db->mallocFailed
   || p->pFrame!=0
   || p->pDelFrame!=0
   || p->explain
  ){
    doltliteStmtCacheDetach(p);
    return 0;
  }

  if( p->pAuxData ){
    sqlite3VdbeDeleteAuxData(db, &p->pAuxData, -1, 0);
  }
#ifdef SQLITE_ENABLE_NORMALIZE
  if( p->zNormSql ){
    sqlite3DbFree(db, p->zNormSql);
    p->zNormSql = 0;
  }
#endif
  for(i=0; i<p->nVar; i++){
    Mem *pVar = &p->aVar[i];
    if( (pVar->flags & (MEM_Dyn|MEM_Agg))!=0 || pVar->szMalloc!=0 ){
      sqlite3VdbeMemRelease(pVar);
    }
    pVar->flags = MEM_Null;
  }

  sqlite3VdbeRewind(p);
#ifndef SQLITE_OMIT_TRACE
  p->startTime = 0;
#endif
  p->nBindTooBig = 0;
  p->nStmtDefCons = 0;
  p->nStmtDefImmCons = 0;
  p->iCurrentTime = 0;
  memset(p->aCounter, 0, sizeof(p->aCounter));

  assert( p->ppVPrev!=0 );
  *p->ppVPrev = p->pVNext;
  if( p->pVNext ){
    p->pVNext->ppVPrev = p->ppVPrev;
  }
  p->pVNext = 0;
  p->ppVPrev = 0;

  pSlot->inUse = 0;
  if( db->pStmtCache ){
    pSlot->lruTick = ++db->pStmtCache->lruClock;
  }
  return 1;
}

void doltliteStmtCacheDetach(Vdbe *p){
  DoltliteStmtCacheSlot *pSlot = (DoltliteStmtCacheSlot*)p->pStmtCacheSlot;
  if( !pSlot ) return;
  if( pSlot->pVdbe==p ){
    pSlot->pVdbe = 0;
    pSlot->inUse = 0;
  }
  if( p->zSql==pSlot->zOrigSql ){
    p->zSql = 0;
  }
  p->pStmtCacheSlot = 0;
}

int doltliteStmtIsAutoParam(Vdbe *p){
  return p!=0 && p->bAutoParam!=0;
}

void doltliteStmtCacheFinishReprepare(Vdbe *pOld, Vdbe *pActive){
  if( pActive->zSql==0 && pOld->zSql!=0 ){
    pActive->zSql = pOld->zSql;
    pOld->zSql = 0;
  }
}

void doltliteStmtCacheFlushIdle(sqlite3 *db){
  DoltliteStmtCache *pCache = db->pStmtCache;
  int i;
  if( !pCache ) return;
  assert( sqlite3_mutex_held(db->mutex) );
  pCache->specialCheckValid = 0;
  pCache->nMru = 0;
  pCache->iZeroSeen = 0;
  memset(pCache->aZeroSeen, 0, sizeof(pCache->aZeroSeen));
  for(i=0; i<DL_SC_SLOTS; i++){
    DoltliteStmtCacheSlot *pSlot = &pCache->aSlot[i];
    if( pSlot->pVdbe && !pSlot->inUse ){
      stmtCacheFreeIdleVdbe(db, pSlot);
    }
  }
}

void doltliteStmtCacheDestroy(sqlite3 *db){
  DoltliteStmtCache *pCache = db->pStmtCache;
  int i;
  if( !pCache ) return;
  assert( sqlite3_mutex_held(db->mutex) );
  for(i=0; i<DL_SC_SLOTS; i++){
    DoltliteStmtCacheSlot *pSlot = &pCache->aSlot[i];
    if( pSlot->pVdbe ){
      if( !pSlot->inUse ){
        stmtCacheFreeIdleVdbe(db, pSlot);
      }else{
        doltliteStmtCacheDetach(pSlot->pVdbe);
      }
    }
    sqlite3_free(pSlot->zTemplate);
    sqlite3_free(pSlot->zOrigSql);
    sqlite3_free(pSlot->valBuf);
  }
  if( pCache->pTmpTemplate!=pCache->zInlineTemplate ){
    sqlite3_free(pCache->pTmpTemplate);
  }
  if( pCache->aTmpParams!=pCache->aInlineParams ){
    sqlite3_free(pCache->aTmpParams);
  }
  sqlite3_free(pCache->pTmpValBuf);
  sqlite3_free(pCache);
  db->pStmtCache = 0;
}

#endif /* DOLTLITE_PROLLY */
