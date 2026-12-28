
#ifdef DOLTLITE_PROLLY

#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include <string.h>

#define DLC_PUT_U16(p,v) do{ (p)[0]=(u8)(v); (p)[1]=(u8)((v)>>8); }while(0)
#define DLC_GET_U16(p) ((u16)((p)[0] | ((p)[1]<<8)))
#define DLC_PUT_I64(p,v) do{ \
  (p)[0]=(u8)(v); (p)[1]=(u8)((v)>>8); (p)[2]=(u8)((v)>>16); \
  (p)[3]=(u8)((v)>>24); (p)[4]=(u8)((v)>>32); (p)[5]=(u8)((v)>>40); \
  (p)[6]=(u8)((v)>>48); (p)[7]=(u8)((v)>>56); }while(0)
#define DLC_GET_I64(p) ((i64)( \
  (u64)(p)[0] | ((u64)(p)[1]<<8) | ((u64)(p)[2]<<16) | ((u64)(p)[3]<<24) | \
  ((u64)(p)[4]<<32) | ((u64)(p)[5]<<40) | ((u64)(p)[6]<<48) | ((u64)(p)[7]<<56)))

static int commitSerialize(const DoltliteCommit *c, int bSign, u8 **ppOut, int *pnOut);

int doltliteCommitSerialize(const DoltliteCommit *c, u8 **ppOut, int *pnOut){
  return commitSerialize(c, 1, ppOut, pnOut);
}

int doltliteCommitSignedPayload(const DoltliteCommit *c, u8 **ppOut, int *pnOut){
  return commitSerialize(c, 0, ppOut, pnOut);
}

static int commitSerialize(const DoltliteCommit *c, int bSign, u8 **ppOut, int *pnOut){
  int nSig = bSign ? c->nSignature : 0;
  int nName = c->zName ? (int)strlen(c->zName) : 0;
  int nEmail = c->zEmail ? (int)strlen(c->zEmail) : 0;
  int nMsg = c->zMessage ? (int)strlen(c->zMessage) : 0;
  int nPar;
  int sz;
  u8 *buf;
  u8 *p;
  int i;
  if( nName > 0xFFFF || nEmail > 0xFFFF || nMsg > 0xFFFF ){
    return SQLITE_TOOBIG;
  }
  nPar = c->nParents > 0 ? c->nParents : (prollyHashIsEmpty(&c->parentHash) ? 0 : 1);
  if( nPar > DOLTLITE_MAX_PARENTS || nPar > 0xFF ){
    return SQLITE_TOOBIG;
  }

  sz = DOLTLITE_COMMIT_HDR_SIZE + 1 + PROLLY_HASH_SIZE*nPar + PROLLY_HASH_SIZE + 8
         + 2 + nName + 2 + nEmail + 2 + nMsg;
  if( nSig<0 || nSig > 0x100000 ) return SQLITE_TOOBIG;
  if( nSig>0 ) sz += 5 + nSig;
  if( c->bClosure ) sz += 5 + DOLTLITE_COMMIT_CLOSURE_SIZE;
  if( c->nExtra>0 ) sz += c->nExtra;
  buf = sqlite3_malloc(sz);
  if( !buf ) return SQLITE_NOMEM;
  p = buf;

  *p++ = DOLTLITE_COMMIT_MAGIC0;
  *p++ = DOLTLITE_COMMIT_MAGIC1;
  *p++ = DOLTLITE_COMMIT_MAGIC2;
  *p++ = DOLTLITE_COMMIT_V3;

  *p++ = (u8)nPar;
  if( nPar > 0 && c->nParents > 0 ){
    for(i=0; i<nPar; i++){
      memcpy(p, c->aParents[i].data, PROLLY_HASH_SIZE);
      p += PROLLY_HASH_SIZE;
    }
  }else if( nPar == 1 ){

    memcpy(p, c->parentHash.data, PROLLY_HASH_SIZE);
    p += PROLLY_HASH_SIZE;
  }

  memcpy(p, c->catalogHash.data, PROLLY_HASH_SIZE); p += PROLLY_HASH_SIZE;

  if( c->iMillis<0 || c->iMillis>999
   || c->timestamp > (LARGEST_INT64-999)/1000
   || c->timestamp < SMALLEST_INT64/1000 ){
    sqlite3_free(buf);
    return SQLITE_TOOBIG;
  }
  DLC_PUT_I64(p, c->timestamp*1000 + c->iMillis); p += 8;

  DLC_PUT_U16(p, (u16)nName); p += 2;
  if( nName>0 ){ memcpy(p, c->zName, nName); p += nName; }

  DLC_PUT_U16(p, (u16)nEmail); p += 2;
  if( nEmail>0 ){ memcpy(p, c->zEmail, nEmail); p += nEmail; }

  DLC_PUT_U16(p, (u16)nMsg); p += 2;
  if( nMsg>0 ){ memcpy(p, c->zMessage, nMsg); p += nMsg; }

  if( c->bClosure ){
    *p++ = DOLTLITE_COMMIT_EXT_CLOSURE;
    p[0] = DOLTLITE_COMMIT_CLOSURE_SIZE; p[1] = 0; p[2] = 0; p[3] = 0;
    p += 4;
    DLC_PUT_I64(p, c->height); p += 8;
    memcpy(p, c->closure.data, PROLLY_HASH_SIZE); p += PROLLY_HASH_SIZE;
  }
  if( nSig>0 ){
    *p++ = DOLTLITE_COMMIT_EXT_SIGNATURE;
    p[0] = (u8)nSig; p[1] = (u8)(nSig>>8); p[2] = (u8)(nSig>>16); p[3] = (u8)(nSig>>24);
    p += 4;
    memcpy(p, c->aSignature, nSig); p += nSig;
  }
  if( c->nExtra>0 ){ memcpy(p, c->aExtra, c->nExtra); p += c->nExtra; }

  *ppOut = buf;
  *pnOut = (int)(p - buf);
  return SQLITE_OK;
}

int doltliteCommitDeserialize(const u8 *data, int nData, DoltliteCommit *c){
  const u8 *p = data;
  int nName, nEmail, nMsg;
  int version;
  int i;

  memset(c, 0, sizeof(*c));
  if( nData < DOLTLITE_COMMIT_HDR_SIZE + 1 ) return SQLITE_CORRUPT;
  if( p[0]!=DOLTLITE_COMMIT_MAGIC0 || p[1]!=DOLTLITE_COMMIT_MAGIC1
   || p[2]!=DOLTLITE_COMMIT_MAGIC2 ){
    return SQLITE_CORRUPT;
  }
  version = p[3];
  p += DOLTLITE_COMMIT_HDR_SIZE;
  if( version != DOLTLITE_COMMIT_V3 ) return SQLITE_CORRUPT;

  {

    int nPar;
    nPar = *p++;
    if( nPar > DOLTLITE_MAX_PARENTS ) return SQLITE_CORRUPT;
    if( p + nPar*PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + 8 + 6 > data + nData ){
      return SQLITE_CORRUPT;
    }
    c->nParents = nPar;
    for(i=0; i<nPar; i++){
      memcpy(c->aParents[i].data, p, PROLLY_HASH_SIZE);
      p += PROLLY_HASH_SIZE;
    }

    if( nPar > 0 ) c->parentHash = c->aParents[0];

    memcpy(c->catalogHash.data, p, PROLLY_HASH_SIZE); p += PROLLY_HASH_SIZE;
  }

  {
    i64 ms = DLC_GET_I64(p);
    i64 sec = ms/1000;
    int rem = (int)(ms%1000);
    if( rem<0 ){ sec--; rem += 1000; }
    c->timestamp = sec;
    c->iMillis = rem;
    p += 8;
  }

  nName = DLC_GET_U16(p); p += 2;
  if( p + nName > data + nData ) return SQLITE_CORRUPT;
  c->zName = sqlite3_malloc(nName + 1);
  if( !c->zName ) return SQLITE_NOMEM;
  if( nName>0 ) memcpy(c->zName, p, nName);
  c->zName[nName] = 0;
  p += nName;

  if( p + 2 > data + nData ){ doltliteCommitClear(c); return SQLITE_CORRUPT; }
  nEmail = DLC_GET_U16(p); p += 2;
  if( p + nEmail > data + nData ){ doltliteCommitClear(c); return SQLITE_CORRUPT; }
  c->zEmail = sqlite3_malloc(nEmail + 1);
  if( !c->zEmail ){ doltliteCommitClear(c); return SQLITE_NOMEM; }
  if( nEmail>0 ) memcpy(c->zEmail, p, nEmail);
  c->zEmail[nEmail] = 0;
  p += nEmail;

  if( p + 2 > data + nData ){ doltliteCommitClear(c); return SQLITE_CORRUPT; }
  nMsg = DLC_GET_U16(p); p += 2;
  if( p + nMsg > data + nData ){ doltliteCommitClear(c); return SQLITE_CORRUPT; }
  c->zMessage = sqlite3_malloc(nMsg + 1);
  if( !c->zMessage ){ doltliteCommitClear(c); return SQLITE_NOMEM; }
  if( nMsg>0 ) memcpy(c->zMessage, p, nMsg);
  c->zMessage[nMsg] = 0;
  p += nMsg;
  {
    int prevTag = -1;
    while( p != data + nData ){
      int tag;
      u32 nExt;
      if( data + nData - p < 5 ){ doltliteCommitClear(c); return SQLITE_CORRUPT; }
      tag = p[0];
      nExt = (u32)p[1] | ((u32)p[2]<<8) | ((u32)p[3]<<16) | ((u32)p[4]<<24);
      p += 5;
      if( tag<=prevTag || nExt > (u32)(data + nData - p)
       || !(tag & DOLTLITE_COMMIT_EXT_IGNORABLE) ){
        doltliteCommitClear(c);
        return SQLITE_CORRUPT;
      }
      prevTag = tag;
      if( tag==DOLTLITE_COMMIT_EXT_CLOSURE ){
        if( nExt!=DOLTLITE_COMMIT_CLOSURE_SIZE ){
          doltliteCommitClear(c);
          return SQLITE_CORRUPT;
        }
        c->height = DLC_GET_I64(p);
        memcpy(c->closure.data, p+8, PROLLY_HASH_SIZE);
        if( c->height<1
         || (c->nParents==0)!=(c->height==1)
         || (c->nParents==0)!=prollyHashIsEmpty(&c->closure) ){
          doltliteCommitClear(c);
          return SQLITE_CORRUPT;
        }
        c->bClosure = 1;
      }
      if( tag==DOLTLITE_COMMIT_EXT_SIGNATURE ){
        if( nExt==0 || nExt>0x100000 ){ doltliteCommitClear(c); return SQLITE_CORRUPT; }
        c->aSignature = sqlite3_malloc((int)nExt);
        if( !c->aSignature ){ doltliteCommitClear(c); return SQLITE_NOMEM; }
        memcpy(c->aSignature, p, nExt);
        c->nSignature = (int)nExt;
      }
      if( tag>DOLTLITE_COMMIT_EXT_SIGNATURE
       && (tag & DOLTLITE_COMMIT_EXT_HAS_ADDRS)
       && (nExt<1 || 1+(u32)p[0]*PROLLY_HASH_SIZE>nExt) ){
        doltliteCommitClear(c);
        return SQLITE_CORRUPT;
      }
      if( tag>DOLTLITE_COMMIT_EXT_SIGNATURE && !c->aExtra ){
        c->nExtra = (int)(data + nData - (p - 5));
        c->aExtra = sqlite3_malloc(c->nExtra);
        if( !c->aExtra ){ doltliteCommitClear(c); return SQLITE_NOMEM; }
        memcpy(c->aExtra, p - 5, c->nExtra);
      }
      p += nExt;
    }
  }

  return SQLITE_OK;
}

int doltliteCommitExtraAddrs(
  const DoltliteCommit *c, int (*x)(void*, const ProllyHash*), void *pArg
){
  const u8 *p = c->aExtra;
  const u8 *pEnd = p + c->nExtra;
  int rc = SQLITE_OK;
  while( rc==SQLITE_OK && p<pEnd ){
    u32 nExt = (u32)p[1] | ((u32)p[2]<<8) | ((u32)p[3]<<16) | ((u32)p[4]<<24);
    if( p[0] & DOLTLITE_COMMIT_EXT_HAS_ADDRS ){
      int i;
      for(i=0; i<p[5] && rc==SQLITE_OK; i++){
        ProllyHash h;
        memcpy(h.data, p+6+i*PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
        if( !prollyHashIsEmpty(&h) ) rc = x(pArg, &h);
      }
    }
    p += 5 + nExt;
  }
  return rc;
}

void doltliteCommitClear(DoltliteCommit *c){
  sqlite3_free(c->zName);
  sqlite3_free(c->zEmail);
  sqlite3_free(c->zMessage);
  sqlite3_free(c->aSignature);
  sqlite3_free(c->aExtra);
  c->aSignature = 0;
  c->nSignature = 0;
  c->aExtra = 0;
  c->nExtra = 0;
  c->zName = 0;
  c->zEmail = 0;
  c->zMessage = 0;
}

int doltliteCommitCatalogHash(sqlite3 *db, const ProllyHash *pCommit,
                              ProllyHash *pCatHash){
  DoltliteCommit commit;
  int rc = doltliteLoadCommit(db, pCommit, &commit);
  if( rc!=SQLITE_OK ) return rc;
  memcpy(pCatHash, &commit.catalogHash, sizeof(ProllyHash));
  doltliteCommitClear(&commit);
  return SQLITE_OK;
}

static int doltliteRefToCatalogHash(sqlite3 *db, const char *zRef,
                             ProllyHash *pCatHash){
  ProllyHash commitHash;
  int rc = doltliteResolveRef(db, zRef, &commitHash);
  if( rc!=SQLITE_OK ) return rc;
  return doltliteCommitCatalogHash(db, &commitHash, pCatHash);
}

int doltliteRefIsWorking(const char *zRef){
  return zRef && sqlite3_stricmp(zRef, "WORKING")==0;
}

int doltliteRefIsStaged(const char *zRef){
  return zRef && sqlite3_stricmp(zRef, "STAGED")==0;
}

int doltliteResolveCatalogHashForRef(sqlite3 *db, const char *zRef,
                                     ProllyHash *pCatHash){
  int dirty;
  int rc;
  if( !zRef ){
    return doltliteGetHeadCatalogHash(db, pCatHash);
  }
  /* A detached snapshot is read-only: its working and staged roots are its
  ** HEAD, as in Dolt. */
  if( (doltliteRefIsWorking(zRef) || doltliteRefIsStaged(zRef))
   && doltliteIsDetached(db) ){
    return doltliteGetHeadCatalogHash(db, pCatHash);
  }
  if( doltliteRefIsWorking(zRef) ){
    rc = doltliteHasUncommittedChanges(db, &dirty);
    if( rc!=SQLITE_OK ) return rc;
    if( dirty ){
      return doltliteFlushCatalogToHash(db, pCatHash);
    }
    /* Clean means the live catalog equals HEAD. The persisted working
    ** catalog can still be the dirty one from before this transaction. */
    rc = doltliteGetHeadCatalogHash(db, pCatHash);
    if( rc==SQLITE_OK && prollyHashIsEmpty(pCatHash) ){
      rc = doltliteGetPersistedWorkingCatalogHash(db, pCatHash);
      if( rc==SQLITE_NOTFOUND ) rc = SQLITE_OK;
    }
    return rc;
  }
  if( doltliteRefIsStaged(zRef) ){
    doltliteGetSessionStaged(db, pCatHash);
    if( prollyHashIsEmpty(pCatHash) ){
      return doltliteGetHeadCatalogHash(db, pCatHash);
    }
    return SQLITE_OK;
  }
  return doltliteRefToCatalogHash(db, zRef, pCatHash);
}

static const char hexchars[] = "0123456789abcdef";

void doltliteHashToHex(const ProllyHash *h, char *buf){
  int i;
  for(i=0; i<PROLLY_HASH_SIZE; i++){
    buf[i*2]   = hexchars[(h->data[i]>>4) & 0xf];
    buf[i*2+1] = hexchars[h->data[i] & 0xf];
  }
  buf[PROLLY_HASH_SIZE*2] = 0;
}

int doltliteHexToHash(const char *hex, ProllyHash *h){
  int i;
  if( !hex || strlen(hex) != PROLLY_HASH_SIZE*2 ) return SQLITE_ERROR;
  for(i=0; i<PROLLY_HASH_SIZE; i++){
    int hi, lo;
    char ch = hex[i*2];
    char cl = hex[i*2+1];
    if( ch>='0' && ch<='9' ) hi = ch - '0';
    else if( ch>='a' && ch<='f' ) hi = ch - 'a' + 10;
    else if( ch>='A' && ch<='F' ) hi = ch - 'A' + 10;
    else return SQLITE_ERROR;
    if( cl>='0' && cl<='9' ) lo = cl - '0';
    else if( cl>='a' && cl<='f' ) lo = cl - 'a' + 10;
    else if( cl>='A' && cl<='F' ) lo = cl - 'A' + 10;
    else return SQLITE_ERROR;
    h->data[i] = (u8)((hi<<4) | lo);
  }
  return SQLITE_OK;
}

#endif
