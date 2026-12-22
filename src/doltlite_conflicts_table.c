
#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "doltlite_cmd.h"
#include "doltlite_conflicts_int.h"
#include "vdbeInt.h"
#include <string.h>

#define CFR_IDX_SCAN         0
#define CFR_IDX_ROWID        1
#define CFR_IDX_CONFLICT_ID  2
#define CFR_IDX_INT_PK       3
#define CFR_IDX_CLUSTERED_PK 4

#define CFR_CUR_EMPTY        0
#define CFR_CUR_SCAN         1
#define CFR_CUR_ID_CHAIN     2
#define CFR_CUR_PK_INT_CHAIN 3
#define CFR_CUR_PK_BLOB_CHAIN 4

typedef struct CfRowCache CfRowCache;
struct CfRowCache {
  int nRef;
  ProllyHash catalogHash;
  int hasTable;
  ConflictTableInfo table;
  i64 *aRowid;
  u8 *aDeleted;
  int nLive;
  int nDeleted;
  int iFirstLive;
  int *aIdHead;
  int *aIdNext;
  int nIdMask;
  int bPkIndexBuilt;
  int bPkIsInt;
  int bPkBlobIncomplete;
  int *aPkHead;
  int *aPkNext;
  int nPkMask;
};

typedef struct CfRowVtab CfRowVtab;
struct CfRowVtab {
  DoltliteVtabCommon base;
  CfRowCache *pCache;
};

typedef struct CfRowCur CfRowCur;
struct CfRowCur {
  sqlite3_vtab_cursor base;
  CfRowCache *pCache;
  int iMode;
  int iSlot;
  i64 targetKey;
  u8 *pTargetBlob;
  int nTargetBlob;
};

static sqlite3_module cfRowModule;

static int cfrHashBuckets(int nRows){
  int n = 16;
  while( n < (1<<29) && n/2 < nRows ) n <<= 1;
  return n;
}

static int cfrHashI64(i64 k, int mask){
  u64 h = (u64)k;
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdULL;
  h ^= h >> 33;
  return (int)(h & (u64)mask);
}

static int cfrHashBytes(const u8 *p, int n, int mask){
  u64 h = doltliteFnv1aBytes(DOLTLITE_FNV1A_OFFSET, p, n);
  h ^= h >> 33;
  return (int)(h & (u64)mask);
}

static void cfrCacheClearPkIndex(CfRowCache *p){
  sqlite3_free(p->aPkHead);
  sqlite3_free(p->aPkNext);
  p->aPkHead = 0;
  p->aPkNext = 0;
  p->nPkMask = 0;
  p->bPkIndexBuilt = 0;
  p->bPkIsInt = 0;
  p->bPkBlobIncomplete = 0;
}

static void cfrCacheClearData(CfRowCache *p){
  doltliteConflictsFreeTable(&p->table);
  sqlite3_free(p->aRowid);
  sqlite3_free(p->aDeleted);
  sqlite3_free(p->aIdHead);
  sqlite3_free(p->aIdNext);
  p->aRowid = 0;
  p->aDeleted = 0;
  p->aIdHead = 0;
  p->aIdNext = 0;
  p->nIdMask = 0;
  p->hasTable = 0;
  p->nLive = 0;
  p->nDeleted = 0;
  p->iFirstLive = 0;
  cfrCacheClearPkIndex(p);
}

static void cfrCacheUnref(CfRowCache *p){
  if( !p ) return;
  p->nRef--;
  if( p->nRef<=0 ){
    cfrCacheClearData(p);
    sqlite3_free(p);
  }
}

static int cfrCacheBuildIdIndex(CfRowCache *p){
  int nRows = p->table.nConflicts;
  int nBuckets, i;
  int *aHead, *aNext;

  sqlite3_free(p->aIdHead);
  sqlite3_free(p->aIdNext);
  p->aIdHead = 0;
  p->aIdNext = 0;
  p->nIdMask = 0;
  if( nRows<=0 ) return SQLITE_OK;

  nBuckets = cfrHashBuckets(nRows);
  aHead = sqlite3_malloc64((sqlite3_uint64)nBuckets * sizeof(int));
  aNext = sqlite3_malloc64((sqlite3_uint64)nRows * sizeof(int));
  if( !aHead || !aNext ){
    sqlite3_free(aHead);
    sqlite3_free(aNext);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nBuckets; i++) aHead[i] = -1;
  for(i=0; i<nRows; i++) aNext[i] = -1;

  /* Reverse insertion keeps bucket chains in ascending row order. */
  for(i=nRows-1; i>=0; i--){
    int b;
    if( p->aDeleted && p->aDeleted[i] ) continue;
    b = cfrHashI64(p->aRowid[i], nBuckets - 1);
    aNext[i] = aHead[b];
    aHead[b] = i;
  }
  p->aIdHead = aHead;
  p->aIdNext = aNext;
  p->nIdMask = nBuckets - 1;
  return SQLITE_OK;
}

static int cfrCacheBuildPkIndex(CfRowCache *p, int bWantInt){
  int nRows = p->table.nConflicts;
  int nBuckets, i;
  int *aHead, *aNext;

  if( p->bPkIndexBuilt && p->bPkIsInt==bWantInt ) return SQLITE_OK;
  cfrCacheClearPkIndex(p);
  if( nRows<=0 ){
    p->bPkIndexBuilt = 1;
    p->bPkIsInt = bWantInt;
    return SQLITE_OK;
  }

  nBuckets = cfrHashBuckets(p->nLive>0 ? p->nLive : 1);
  aHead = sqlite3_malloc64((sqlite3_uint64)nBuckets * sizeof(int));
  aNext = sqlite3_malloc64((sqlite3_uint64)nRows * sizeof(int));
  if( !aHead || !aNext ){
    sqlite3_free(aHead);
    sqlite3_free(aNext);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nBuckets; i++) aHead[i] = -1;
  for(i=0; i<nRows; i++) aNext[i] = -1;

  for(i=nRows-1; i>=0; i--){
    DoltliteConflictRow *cr;
    int b;
    if( p->aDeleted && p->aDeleted[i] ) continue;
    cr = &p->table.aRows[i];
    if( bWantInt ){
      b = cfrHashI64(cr->intKey, nBuckets - 1);
    }else{
      if( !cr->pKey || cr->nKey<=0 ){
        p->bPkBlobIncomplete = 1;
        continue;
      }
      b = cfrHashBytes(cr->pKey, cr->nKey, nBuckets - 1);
    }
    aNext[i] = aHead[b];
    aHead[b] = i;
  }
  p->aPkHead = aHead;
  p->aPkNext = aNext;
  p->nPkMask = nBuckets - 1;
  p->bPkIndexBuilt = 1;
  p->bPkIsInt = bWantInt;
  return SQLITE_OK;
}

static int cfrCacheLoad(
  sqlite3 *db,
  const char *zTableName,
  const ProllyHash *pHash,
  CfRowCache **ppOut
){
  CfRowCache *p;
  void *aRows = 0;
  int i, rc = SQLITE_OK;

  *ppOut = 0;
  p = sqlite3_malloc(sizeof(*p));
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  p->nRef = 1;
  p->catalogHash = *pHash;

  if( !prollyHashIsEmpty(pHash) ){
    rc = dlFramedLoadNamedHash(doltliteGetChunkStore(db), pHash,
                               doltliteConflictCodec(), zTableName,
                               &p->table.zName, &p->table.nConflicts,
                               &aRows, &p->hasTable);
    p->table.aRows = (DoltliteConflictRow*)aRows;
    if( rc!=SQLITE_OK ){
      cfrCacheUnref(p);
      return rc;
    }
  }

  p->nLive = p->hasTable ? p->table.nConflicts : 0;
  if( p->nLive>0 ){
    p->aRowid = sqlite3_malloc64((sqlite3_uint64)p->nLive * sizeof(i64));
    if( !p->aRowid ){
      cfrCacheUnref(p);
      return SQLITE_NOMEM;
    }
    for(i=0; i<p->nLive; i++){
      p->aRowid[i] = doltliteConflictRowid(&p->table.aRows[i]);
    }
    rc = cfrCacheBuildIdIndex(p);
    if( rc!=SQLITE_OK ){
      cfrCacheUnref(p);
      return rc;
    }
  }
  *ppOut = p;
  return SQLITE_OK;
}

static int cfrEnsureCache(CfRowVtab *vt, CfRowCache **ppCache){
  ProllyHash curHash;
  CfRowCache *pNew = 0;
  int rc;

  memset(&curHash, 0, sizeof(curHash));
  rc = doltliteGetSessionConflictsCatalog(vt->base.db, &curHash);
  if( rc!=SQLITE_OK ) return rc;
  if( vt->pCache && prollyHashCompare(&vt->pCache->catalogHash, &curHash)==0 ){
    *ppCache = vt->pCache;
    return SQLITE_OK;
  }
  rc = cfrCacheLoad(vt->base.db, vt->base.zTableName, &curHash, &pNew);
  if( rc!=SQLITE_OK ) return rc;
  cfrCacheUnref(vt->pCache);
  vt->pCache = pNew;
  *ppCache = pNew;
  return SQLITE_OK;
}

static int cfrCacheCompact(CfRowCache *p){
  int i, w = 0;
  for(i=0; i<p->table.nConflicts; i++){
    if( p->aDeleted && p->aDeleted[i] ) continue;
    if( w!=i ){
      p->table.aRows[w] = p->table.aRows[i];
      memset(&p->table.aRows[i], 0, sizeof(p->table.aRows[i]));
      p->aRowid[w] = p->aRowid[i];
    }
    w++;
  }
  p->table.nConflicts = w;
  sqlite3_free(p->aDeleted);
  p->aDeleted = 0;
  p->nDeleted = 0;
  p->iFirstLive = 0;
  cfrCacheClearPkIndex(p);
  return cfrCacheBuildIdIndex(p);
}

static int cfrCacheApplyDeletes(
  CfRowCache *p,
  const i64 *aRowid,
  int nRowid,
  int nExpectedDeleted
){
  int k, nDone = 0;
  if( !p->hasTable || !p->aIdHead || p->table.nConflicts<=0 ){
    return SQLITE_ERROR;
  }
  if( !p->aDeleted ){
    p->aDeleted = sqlite3_malloc64((sqlite3_uint64)p->table.nConflicts);
    if( !p->aDeleted ) return SQLITE_NOMEM;
    memset(p->aDeleted, 0, (size_t)p->table.nConflicts);
  }
  for(k=0; k<nRowid; k++){
    int idx = p->aIdHead[cfrHashI64(aRowid[k], p->nIdMask)];
    while( idx>=0 ){
      if( !p->aDeleted[idx] && p->aRowid[idx]==aRowid[k] ){
        p->aDeleted[idx] = 1;
        doltliteConflictRowFree(&p->table.aRows[idx]);
        memset(&p->table.aRows[idx], 0, sizeof(p->table.aRows[idx]));
        p->nLive--;
        p->nDeleted++;
        nDone++;
        if( idx==p->iFirstLive ){
          while( p->iFirstLive < p->table.nConflicts
              && p->aDeleted[p->iFirstLive] ){
            p->iFirstLive++;
          }
        }
        break;
      }
      idx = p->aIdNext[idx];
    }
  }
  if( nDone!=nExpectedDeleted ) return SQLITE_ERROR;
  if( p->nLive<=0 ){
    cfrCacheClearData(p);
    return SQLITE_OK;
  }
  if( p->nDeleted > p->table.nConflicts/2 && p->table.nConflicts > 64 ){
    return cfrCacheCompact(p);
  }
  return SQLITE_OK;
}

static CfRowVtab *cfrFindVtab(sqlite3 *db, const char *zTableName){
  char *zMod;
  Module *pMod;
  VTable *pVt;
  if( !db || !zTableName ) return 0;
  zMod = sqlite3_mprintf("dolt_conflicts_%s", zTableName);
  if( !zMod ) return 0;
  pMod = (Module*)sqlite3HashFind(&db->aModule, zMod);
  sqlite3_free(zMod);
  if( !pMod || !pMod->pEpoTab ) return 0;
  if( doltliteShieldInner(pMod)!=&cfRowModule ) return 0;
  pVt = pMod->pEpoTab->u.vtab.p;
  if( !pVt || !pVt->pVtab ) return 0;
  return (CfRowVtab*)pVt->pVtab;
}

static void cfrCacheAfterDelete(
  sqlite3 *db,
  const char *zTableName,
  const ProllyHash *pBefore,
  const ProllyHash *pAfter,
  const i64 *aRowid,
  int nRowid,
  int nDeleted,
  int bSuccess
){
  CfRowVtab *vt = cfrFindVtab(db, zTableName);
  if( !vt || !vt->pCache ) return;
  /* Mutate in-place only when no other open cursor holds this snapshot. */
  if( !bSuccess || !pBefore || !pAfter || vt->pCache->nRef!=1
   || prollyHashCompare(&vt->pCache->catalogHash, pBefore)!=0
   || cfrCacheApplyDeletes(vt->pCache, aRowid, nRowid, nDeleted)!=SQLITE_OK ){
    cfrCacheUnref(vt->pCache);
    vt->pCache = 0;
    return;
  }
  vt->pCache->catalogHash = *pAfter;
}

static char *cfrBuildSchema(const DoltliteColInfo *ci){
  static const char *const azReserved[] = {
    "from_root_ish", "our_diff_type", "their_diff_type", "dolt_conflict_id"
  };
  sqlite3_str *pStr = sqlite3_str_new(0);
  char *z;
  if( !pStr ) return 0;
  sqlite3_str_appendall(pStr, "CREATE TABLE x(from_root_ish TEXT");

  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr,ci->azName,ci->nCol,"base_",", ",azReserved,
            ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }

    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr,ci->azName,ci->nCol,"our_",", ",azReserved,
            ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  sqlite3_str_appendall(pStr, ", our_diff_type TEXT");

  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr,ci->azName,ci->nCol,"their_",", ",azReserved,
            ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  sqlite3_str_appendall(pStr, ", their_diff_type TEXT");
  sqlite3_str_appendall(pStr, ", dolt_conflict_id TEXT");
  sqlite3_str_appendall(pStr, ")");
  z = sqlite3_str_finish(pStr);
  return z;
}

static int cfrConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  (void)pAux;
  return doltliteVtabConnectTable(db, argc, argv, "dolt_conflicts_",
                                  sizeof(CfRowVtab), cfrBuildSchema, 0,
                                  ppVtab, pzErr);
}

static int cfrDisconnect(sqlite3_vtab *pVtab){
  CfRowVtab *vt = (CfRowVtab*)pVtab;
  cfrCacheUnref(vt->pCache);
  vt->pCache = 0;
  return doltliteVtabCommonDisconnect(pVtab);
}

static int cfrTryBestIndexClusteredPk(
  CfRowVtab *vt,
  sqlite3_index_info *pInfo
){
  const DoltliteColInfo *ci = &vt->base.cols;
  int aSide[3];
  int s, i;

  aSide[0] = 1;
  aSide[1] = 1 + ci->nCol;
  aSide[2] = 2 + 2*ci->nCol;
  for(s=0; s<3; s++){
    int *aEq = 0;
    int rc = doltliteVtabClusteredPkEq(vt->base.db, vt->base.zTableName, ci,
                                       pInfo, aSide[s], &aEq);
    if( rc!=SQLITE_OK ) return rc;
    if( !aEq ) continue;
    for(i=0; i<ci->nPk; i++){
      pInfo->aConstraintUsage[aEq[i]].argvIndex = i + 1;
      pInfo->aConstraintUsage[aEq[i]].omit = 0;
    }
    sqlite3_free(aEq);
    pInfo->idxNum = CFR_IDX_CLUSTERED_PK;
    pInfo->idxStr = "pk";
    pInfo->needToFreeIdxStr = 0;
    pInfo->estimatedCost = 2.0;
    pInfo->estimatedRows = 1;
    break;
  }
  return SQLITE_OK;
}

static int cfrBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  CfRowVtab *vt = (CfRowVtab*)pVtab;
  const DoltliteColInfo *ci = &vt->base.cols;
  int nUserCols = ci->nCol;
  int colConflictId = 3 + 3*nUserCols;
  int iRowidEq = -1;
  int iIntPkEq = -1;
  int i;

  pInfo->idxNum = CFR_IDX_SCAN;
  pInfo->estimatedCost = 1000.0;
  pInfo->estimatedRows = 1000;

  for(i=0; i<pInfo->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[i];
    if( !pC->usable || pC->op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pC->iColumn==colConflictId
     && doltliteVtabConstraintIsBinary(pInfo, i) ){
      pInfo->aConstraintUsage[i].argvIndex = 1;
      pInfo->aConstraintUsage[i].omit = 0;
      pInfo->idxNum = CFR_IDX_CONFLICT_ID;
      pInfo->idxStr = "dolt_conflict_id";
      pInfo->needToFreeIdxStr = 0;
      pInfo->estimatedCost = 1.0;
      pInfo->estimatedRows = 1;
      return SQLITE_OK;
    }
    if( pC->iColumn==-1 && iRowidEq<0 ){
      iRowidEq = i;
    }else if( ci->bHasRowid && ci->iPkCol>=0 && iIntPkEq<0 ){
      int iPk = ci->iPkCol;
      if( pC->iColumn == 1 + iPk
       || pC->iColumn == 1 + nUserCols + iPk
       || pC->iColumn == 2 + 2*nUserCols + iPk ){
        iIntPkEq = i;
      }
    }
  }

  if( iRowidEq>=0 ){
    pInfo->aConstraintUsage[iRowidEq].argvIndex = 1;
    pInfo->aConstraintUsage[iRowidEq].omit = 0;
    pInfo->idxNum = CFR_IDX_ROWID;
    pInfo->idxStr = "rowid";
    pInfo->needToFreeIdxStr = 0;
    pInfo->estimatedCost = 1.0;
    pInfo->estimatedRows = 1;
    return SQLITE_OK;
  }
  if( iIntPkEq>=0 ){
    pInfo->aConstraintUsage[iIntPkEq].argvIndex = 1;
    pInfo->aConstraintUsage[iIntPkEq].omit = 0;
    pInfo->idxNum = CFR_IDX_INT_PK;
    pInfo->idxStr = "int_pk";
    pInfo->needToFreeIdxStr = 0;
    pInfo->estimatedCost = 2.0;
    pInfo->estimatedRows = 1;
    return SQLITE_OK;
  }
  return cfrTryBestIndexClusteredPk(vt, pInfo);
}

static int cfrOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **pp){
  CfRowCur *c;
  (void)pVtab;
  if( doltliteVtabOpenCursor(pp, sizeof(CfRowCur))!=SQLITE_OK ){
    return SQLITE_NOMEM;
  }
  c = (CfRowCur*)*pp;
  c->iSlot = -1;
  return SQLITE_OK;
}

static int cfrClose(sqlite3_vtab_cursor *cur){
  CfRowCur *c = (CfRowCur*)cur;
  cfrCacheUnref(c->pCache);
  sqlite3_free(c->pTargetBlob);
  sqlite3_free(c);
  return SQLITE_OK;
}

static void cfrCurAdvance(CfRowCur *c){
  CfRowCache *p = c->pCache;
  if( !p || !p->hasTable ){
    c->iSlot = -1;
    return;
  }
  switch( c->iMode ){
    case CFR_CUR_SCAN:
      while( c->iSlot>=0 && c->iSlot<p->table.nConflicts ){
        if( !p->aDeleted || !p->aDeleted[c->iSlot] ) return;
        c->iSlot++;
      }
      c->iSlot = -1;
      break;
    case CFR_CUR_ID_CHAIN:
      while( c->iSlot>=0 ){
        if( (!p->aDeleted || !p->aDeleted[c->iSlot])
         && p->aRowid[c->iSlot]==c->targetKey ){
          return;
        }
        c->iSlot = p->aIdNext[c->iSlot];
      }
      break;
    case CFR_CUR_PK_INT_CHAIN:
      while( c->iSlot>=0 ){
        if( (!p->aDeleted || !p->aDeleted[c->iSlot])
         && p->table.aRows[c->iSlot].intKey==c->targetKey ){
          return;
        }
        c->iSlot = p->aPkNext[c->iSlot];
      }
      break;
    case CFR_CUR_PK_BLOB_CHAIN:
      while( c->iSlot>=0 ){
        DoltliteConflictRow *cr = &p->table.aRows[c->iSlot];
        if( (!p->aDeleted || !p->aDeleted[c->iSlot])
         && cr->nKey==c->nTargetBlob
         && (cr->nKey==0 || memcmp(cr->pKey, c->pTargetBlob, cr->nKey)==0) ){
          return;
        }
        c->iSlot = p->aPkNext[c->iSlot];
      }
      break;
    default:
      c->iSlot = -1;
      break;
  }
}

static int cfrParseConflictId(sqlite3_value *pVal, i64 *pRowid){
  int eType = sqlite3_value_type(pVal);
  const char *z;
  int n, i;
  u64 v = 0;

  if( eType==SQLITE_NULL || eType==SQLITE_BLOB || eType==SQLITE_FLOAT ){
    return 0;
  }
  z = (const char*)sqlite3_value_text(pVal);
  if( !z ) return 0;
  n = sqlite3_value_bytes(pVal);
  if( n!=16 ) return 0;
  for(i=0; i<16; i++){
    unsigned char ch = (unsigned char)z[i];
    u64 d;
    if( ch>='0' && ch<='9' ){
      d = (u64)(ch - '0');
    }else if( ch>='a' && ch<='f' ){
      d = (u64)(ch - 'a' + 10);
    }else{
      return 0;
    }
    v = (v << 4) | d;
  }
  if( v > 0x7fffffffffffffffULL ) return 0;
  *pRowid = (i64)v;
  return 1;
}

#define CFR_SEEK_NONE  0
#define CFR_SEEK_ROWID 1
#define CFR_SEEK_INT   2
#define CFR_SEEK_BLOB  3

/* The conflicts one key names, read from the map by that key. The cursor
** owns the result; the table's cache of every conflict is left alone. */
static int cfrCacheLoadMatching(
  sqlite3 *db,
  const char *zTableName,
  const ProllyHash *pHash,
  int eSeek,
  i64 iKey,
  const u8 *pBlob, int nBlob,
  CfRowCache **ppOut
){
  CfRowCache *p;
  void *aRows = 0;
  u8 aInt[8];
  int i, rc;

  *ppOut = 0;
  p = sqlite3_malloc(sizeof(*p));
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  p->nRef = 1;
  p->catalogHash = *pHash;
  if( eSeek==CFR_SEEK_INT ){
    u64 k = (u64)iKey ^ ((u64)1<<63);
    for(i=0; i<8; i++) aInt[i] = (u8)(k >> (56 - 8*i));
    pBlob = aInt;
    nBlob = 8;
  }
  rc = dlFramedLoadMatching(doltliteGetChunkStore(db),
                            doltliteGetCache(db), pHash,
                            doltliteConflictCodec(), zTableName,
                            eSeek==CFR_SEEK_ROWID ? 0 : pBlob, nBlob, iKey,
                            &aRows, &p->table.nConflicts);
  p->table.aRows = (DoltliteConflictRow*)aRows;
  p->nLive = p->table.nConflicts;
  p->hasTable = p->nLive>0;
  if( rc==SQLITE_OK && p->nLive>0 ){
    p->aRowid = sqlite3_malloc64((sqlite3_uint64)p->nLive * sizeof(i64));
    if( !p->aRowid ) rc = SQLITE_NOMEM;
    for(i=0; rc==SQLITE_OK && i<p->nLive; i++){
      p->aRowid[i] = doltliteConflictRowid(&p->table.aRows[i]);
    }
  }
  if( rc!=SQLITE_OK ){
    cfrCacheUnref(p);
    return rc;
  }
  *ppOut = p;
  return SQLITE_OK;
}

static int cfrFilter(
  sqlite3_vtab_cursor *cur,
  int idxNum,
  const char *idxStr,
  int argc,
  sqlite3_value **argv
){
  CfRowCur *c = (CfRowCur*)cur;
  CfRowVtab *vt = (CfRowVtab*)cur->pVtab;
  CfRowCache *pCache = 0;
  ProllyHash curHash;
  int eSeek = CFR_SEEK_NONE;
  int rc;
  (void)idxStr;

  sqlite3_free(c->pTargetBlob);
  c->pTargetBlob = 0;
  c->nTargetBlob = 0;
  c->iMode = CFR_CUR_EMPTY;
  c->iSlot = -1;
  cfrCacheUnref(c->pCache);
  c->pCache = 0;

  if( idxNum==CFR_IDX_CONFLICT_ID && argc>=1 ){
    if( !cfrParseConflictId(argv[0], &c->targetKey) ) return SQLITE_OK;
    eSeek = CFR_SEEK_ROWID;
  }else if( (idxNum==CFR_IDX_ROWID || idxNum==CFR_IDX_INT_PK) && argc>=1 ){
    int e = doltliteExactInt64Arg(argv[0], &c->targetKey);
    if( e<0 ) return SQLITE_OK;
    if( e>0 ) eSeek = idxNum==CFR_IDX_ROWID ? CFR_SEEK_ROWID : CFR_SEEK_INT;
  }else if( idxNum==CFR_IDX_CLUSTERED_PK && argc>0 ){
    int k;
    for(k=0; k<argc; k++){
      if( sqlite3_value_type(argv[k])==SQLITE_NULL ) return SQLITE_OK;
    }
    rc = doltliteSortKeyFromPkValues(vt->base.db, vt->base.zTableName,
                                     argc, argv,
                                     &c->pTargetBlob, &c->nTargetBlob);
    if( rc!=SQLITE_OK ) return rc;
    if( c->pTargetBlob && c->nTargetBlob>0 ) eSeek = CFR_SEEK_BLOB;
  }

  memset(&curHash, 0, sizeof(curHash));
  rc = doltliteGetSessionConflictsCatalog(vt->base.db, &curHash);
  if( rc!=SQLITE_OK ) return rc;
  if( eSeek!=CFR_SEEK_NONE
   && !(vt->pCache
        && prollyHashCompare(&vt->pCache->catalogHash, &curHash)==0) ){
    rc = cfrCacheLoadMatching(vt->base.db, vt->base.zTableName, &curHash,
                              eSeek, c->targetKey,
                              c->pTargetBlob, c->nTargetBlob, &c->pCache);
    if( rc!=SQLITE_OK ) return rc;
    if( c->pCache->nLive>0 ){
      c->iMode = CFR_CUR_SCAN;
      c->iSlot = 0;
    }
    return SQLITE_OK;
  }

  rc = cfrEnsureCache(vt, &pCache);
  if( rc!=SQLITE_OK ) return rc;
  c->pCache = pCache;
  if( pCache ) pCache->nRef++;
  if( !pCache || !pCache->hasTable || pCache->nLive<=0 ) return SQLITE_OK;

  if( eSeek==CFR_SEEK_ROWID ){
    c->iMode = CFR_CUR_ID_CHAIN;
    c->iSlot = pCache->aIdHead[cfrHashI64(c->targetKey, pCache->nIdMask)];
    cfrCurAdvance(c);
    return SQLITE_OK;
  }
  if( eSeek==CFR_SEEK_INT ){
    rc = cfrCacheBuildPkIndex(pCache, 1);
    if( rc!=SQLITE_OK ) return rc;
    c->iMode = CFR_CUR_PK_INT_CHAIN;
    c->iSlot = pCache->aPkHead[cfrHashI64(c->targetKey, pCache->nPkMask)];
    cfrCurAdvance(c);
    return SQLITE_OK;
  }
  if( eSeek==CFR_SEEK_BLOB ){
    rc = cfrCacheBuildPkIndex(pCache, 0);
    if( rc!=SQLITE_OK ) return rc;
    if( !pCache->bPkBlobIncomplete ){
      c->iMode = CFR_CUR_PK_BLOB_CHAIN;
      c->iSlot = pCache->aPkHead[cfrHashBytes(c->pTargetBlob,
                                              c->nTargetBlob,
                                              pCache->nPkMask)];
      cfrCurAdvance(c);
      return SQLITE_OK;
    }
  }

  c->iMode = CFR_CUR_SCAN;
  c->iSlot = pCache->iFirstLive;
  cfrCurAdvance(c);
  return SQLITE_OK;
}

static int cfrNext(sqlite3_vtab_cursor *cur){
  CfRowCur *c = (CfRowCur*)cur;
  if( c->iSlot<0 || !c->pCache ) return SQLITE_OK;
  switch( c->iMode ){
    case CFR_CUR_SCAN:
      c->iSlot++;
      break;
    case CFR_CUR_ID_CHAIN:
      c->iSlot = c->pCache->aIdNext[c->iSlot];
      break;
    case CFR_CUR_PK_INT_CHAIN:
    case CFR_CUR_PK_BLOB_CHAIN:
      c->iSlot = c->pCache->aPkNext[c->iSlot];
      break;
    default:
      c->iSlot = -1;
      break;
  }
  cfrCurAdvance(c);
  return SQLITE_OK;
}

static int cfrEof(sqlite3_vtab_cursor *cur){
  CfRowCur *c = (CfRowCur*)cur;
  return c->iSlot<0;
}

static void cfrEmitRecordCol(
  sqlite3_context *ctx,
  const u8 *pRec, int nRec,
  int iUserCol,
  const DoltliteColInfo *pCols,
  i64 intKey
){
  doltliteResultSideCol(ctx, 0, pCols, pRec, nRec, intKey, 1, iUserCol,
      pCols->aAffinity ? pCols->aAffinity[iUserCol] : SQLITE_AFF_BLOB);
}

static const char *cfrDiffType(const u8 *pBase, int nBase,
                               const u8 *pSide, int nSide){
  int baseHas = (pBase && nBase>0);
  int sideHas = (pSide && nSide>0);
  if( !sideHas ) return "removed";
  if( !baseHas ) return "added";
  return "modified";
}

static int cfrColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  CfRowCur *c = (CfRowCur*)cur;
  DoltliteVtabCommon *v = (DoltliteVtabCommon*)cur->pVtab;
  DoltliteConflictRow *cr;
  int nUserCols;
  int colBaseStart, colOurStart, colOurDiff;
  int colTheirStart, colTheirDiff, colConflictId;

  if( !c->pCache || !c->pCache->hasTable ) return SQLITE_OK;
  if( c->iSlot<0 || c->iSlot>=c->pCache->table.nConflicts ) return SQLITE_OK;
  cr = &c->pCache->table.aRows[c->iSlot];

  nUserCols = v->cols.nCol;
  colBaseStart  = 1;
  colOurStart   = 1 + nUserCols;
  colOurDiff    = 1 + 2*nUserCols;
  colTheirStart = 2 + 2*nUserCols;
  colTheirDiff  = 2 + 3*nUserCols;
  colConflictId = 3 + 3*nUserCols;

  if( col==0 ){
    ProllyHash source;
    doltliteGetSessionConflictsSourceCommit(v->db, &source);
    if( !prollyHashIsEmpty(&source) ){
      char hex[PROLLY_HASH_SIZE*2+1];
      doltliteHashToHex(&source, hex);
      sqlite3_result_text(ctx, hex, -1, SQLITE_TRANSIENT);
    }else{
      sqlite3_result_null(ctx);
    }
  }else if( col>=colBaseStart && col<colOurStart ){
    cfrEmitRecordCol(ctx, cr->pBaseVal, cr->nBaseVal,
                     col - colBaseStart, &v->cols, cr->intKey);
  }else if( col>=colOurStart && col<colOurDiff ){
    cfrEmitRecordCol(ctx, cr->pOurVal, cr->nOurVal,
                     col - colOurStart, &v->cols, cr->intKey);
  }else if( col==colOurDiff ){
    sqlite3_result_text(ctx,
      cfrDiffType(cr->pBaseVal, cr->nBaseVal, cr->pOurVal, cr->nOurVal),
      -1, SQLITE_STATIC);
  }else if( col>=colTheirStart && col<colTheirDiff ){
    cfrEmitRecordCol(ctx, cr->pTheirVal, cr->nTheirVal,
                     col - colTheirStart, &v->cols, cr->intKey);
  }else if( col==colTheirDiff ){
    sqlite3_result_text(ctx,
      cfrDiffType(cr->pBaseVal, cr->nBaseVal, cr->pTheirVal, cr->nTheirVal),
      -1, SQLITE_STATIC);
  }else if( col==colConflictId ){
    char buf[64];
    sqlite3_snprintf(sizeof(buf), buf, "%016llx",
                     (sqlite3_uint64)c->pCache->aRowid[c->iSlot]);
    sqlite3_result_text(ctx, buf, -1, SQLITE_TRANSIENT);
  }else{
    sqlite3_result_null(ctx);
  }
  return SQLITE_OK;
}

static int cfrRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  CfRowCur *c = (CfRowCur*)cur;
  if( c->pCache && c->pCache->hasTable
   && c->iSlot>=0 && c->iSlot<c->pCache->table.nConflicts ){
    *r = c->pCache->aRowid[c->iSlot];
  }else{
    *r = 0;
  }
  return SQLITE_OK;
}

/* A statement's deletes are applied together when it halts, like
** dolt_workspace changes. */
void doltliteConflictsFinishStatement(Vdbe *pStmt){
  dlRowDeletesFinishStatement(pStmt, &pStmt->pConflictDeletes,
      doltliteConflictCodec(), doltliteGetSessionConflictsCatalog,
      doltliteSetSessionConflictsCatalog, doltliteConflictsStoreRoot,
      cfrCacheAfterDelete);
}

static int cfrUpdate(
  sqlite3_vtab *pVtab,
  int nArg,
  sqlite3_value **apArg,
  sqlite3_int64 *pRowid
){
  DoltliteVtabCommon *v = (DoltliteVtabCommon*)pVtab;
  (void)pRowid;
  return dlRowDeletesVtabUpdate(pVtab, v->db, v->zTableName, 0,
      "only DELETE is supported on conflict tables", nArg, apArg);
}

static sqlite3_module cfRowModule = {
  0,
  cfrConnect,
  cfrConnect,
  cfrBestIndex,
  cfrDisconnect,
  cfrDisconnect,
  cfrOpen,
  cfrClose,
  cfrFilter,
  cfrNext,
  cfrEof,
  cfrColumn,
  cfrRowid,
  cfrUpdate,
  0,0,0,0,0,0,0,0,0,0,0
};

static int registerConflictTablesImpl(sqlite3 *db, int bSkipExisting){
  ProllyHash hash;
  ChunkStore *cs;
  ConflictTableInfo *aTables = 0;
  int nTables = 0, i, rc;

  rc = bSkipExisting
     ? doltliteForEachUserTableMissing(db, "dolt_conflicts_", &cfRowModule)
     : doltliteForEachUserTable(db, "dolt_conflicts_", &cfRowModule);
  if( rc!=SQLITE_OK ) return rc;
  memset(&hash, 0, sizeof(hash));
  doltliteGetSessionMergeState(db, 0, 0, &hash);
  if( prollyHashIsEmpty(&hash) ) return SQLITE_OK;
  cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_OK;
  rc = dlFramedLoadAllHash(cs, &hash, doltliteConflictCodec(),
      DL_FRAMED_TABLE(ConflictTableInfo, zName, nConflicts, aRows),
      (void**)&aTables, &nTables, doltliteConflictsFreeTablesVoid);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    if( aTables[i].nConflicts>0 && aTables[i].zName ){
      char *zMod = sqlite3_mprintf("dolt_conflicts_%s", aTables[i].zName);
      if( !zMod ){
        rc = SQLITE_NOMEM;
      }else{
        if( !bSkipExisting || sqlite3HashFind(&db->aModule, zMod)==0 ){
          rc = doltliteCreateShieldedModule(db, zMod, &cfRowModule, 0);
        }
        sqlite3_free(zMod);
      }
    }
  }
  doltliteConflictsFreeTables(aTables, nTables);
  return rc;
}

int doltliteRegisterConflictTables(sqlite3 *db){
  return registerConflictTablesImpl(db, 0);
}

int doltliteRegisterMissingConflictTables(sqlite3 *db){
  return registerConflictTablesImpl(db, 1);
}

static int vtabClusteredPkMatchesLive(
  const DoltliteColInfo *ci,
  const Index *pPk,
  int *aDecl
){
  int i;
  if( ci->bHasRowid || ci->nPk<=0 || !ci->aColToRec ) return 0;
  if( !pPk || HasRowid(pPk->pTable) || pPk->nKeyCol!=ci->nPk ) return 0;
  if( !ci->azName || !ci->aPkSortFlags || !ci->azPkColl || !ci->aAffinity ){
    return 0;
  }
  for(i=0; i<ci->nPk; i++) aDecl[i] = -1;
  for(i=0; i<ci->nCol; i++){
    int slot = ci->aColToRec[i];
    if( slot>=0 && slot<ci->nPk ) aDecl[slot] = i;
  }
  for(i=0; i<ci->nPk; i++){
    int iDecl = aDecl[i];
    int iKey = pPk->aiColumn[i];
    if( iDecl<0 || iKey<0 ) return 0;
    if( sqlite3_stricmp(ci->azName[iDecl],
                        pPk->pTable->aCol[iKey].zCnName)!=0 ){
      return 0;
    }
    if( pPk->aSortOrder[i]!=ci->aPkSortFlags[i]
     || sqlite3_stricmp(pPk->azColl[i], ci->azPkColl[i])!=0
     || pPk->pTable->aCol[iKey].affinity!=ci->aAffinity[iDecl] ){
      return 0;
    }
  }
  return 1;
}

/* A usable equality on every column of zTable's clustered primary key, under
** each column's own collation, where user column i is vtab column
** iFirstCol+i. *paEq, which the caller frees, holds the constraint for each
** key column in key order; it is NULL when the key is not covered or the
** live table's key is no longer the one ci describes. */
int doltliteVtabClusteredPkEq(
  sqlite3 *db,
  const char *zTable,
  const DoltliteColInfo *ci,
  sqlite3_index_info *pInfo,
  int iFirstCol,
  int **paEq
){
  Table *pTab;
  Index *pPk;
  int nPk = ci->nPk;
  int *aDecl, *aEq;
  int i, j;

  *paEq = 0;
  if( ci->bHasRowid || nPk<=0 || !ci->aColToRec ) return SQLITE_OK;
  pTab = sqlite3FindTable(db, zTable, "main");
  pPk = (pTab && !HasRowid(pTab)) ? sqlite3PrimaryKeyIndex(pTab) : 0;
  if( !pPk || pPk->nKeyCol!=nPk ) return SQLITE_OK;
  aDecl = sqlite3_malloc64((sqlite3_uint64)nPk * sizeof(int));
  aEq = sqlite3_malloc64((sqlite3_uint64)nPk * sizeof(int));
  if( !aDecl || !aEq ){
    sqlite3_free(aDecl);
    sqlite3_free(aEq);
    return SQLITE_NOMEM;
  }
  if( !vtabClusteredPkMatchesLive(ci, pPk, aDecl) ){
    sqlite3_free(aEq);
    aEq = 0;
  }
  for(i=0; aEq && i<nPk; i++){
    int wantCol = iFirstCol + aDecl[i];
    aEq[i] = -1;
    for(j=0; j<pInfo->nConstraint; j++){
      const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[j];
      const char *zColl;
      if( !pC->usable || pC->op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
      if( pC->iColumn!=wantCol ) continue;
      zColl = sqlite3_vtab_collation(pInfo, j);
      if( zColl && pPk->azColl[i]
       && sqlite3_stricmp(zColl, pPk->azColl[i])==0 ){
        aEq[i] = j;
        break;
      }
    }
    if( aEq[i]<0 ){
      sqlite3_free(aEq);
      aEq = 0;
    }
  }
  sqlite3_free(aDecl);
  *paEq = aEq;
  return SQLITE_OK;
}

#endif
