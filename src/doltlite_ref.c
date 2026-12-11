
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_parse.h"
#include "prolly_btree_int.h"

static int doltliteRefComponentEndsLock(const char *zStart, const char *zEnd){
  return zEnd-zStart>=5 && memcmp(zEnd-5, ".lock", 5)==0;
}

static int doltliteLoadCommitFromStore(
  ChunkStore *cs,
  const ProllyHash *pHash,
  DoltliteCommit *pCommit,
  int *pMissing,
  int eMissing
){
  u8 *data = 0;
  int nData = 0;
  int rc = chunkStoreGet(cs, pHash, &data, &nData);
  if( rc==SQLITE_NOTFOUND && pMissing ) *pMissing = eMissing;
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteCommitDeserialize(data, nData, pCommit);
  sqlite3_free(data);
  return rc;
}

static int doltliteFindTrackingRef(
  ChunkStore *cs,
  const char *zRef,
  ProllyHash *pCommit
);

static int doltliteOpenRevisionBase(
  ChunkStore *cs,
  const char *zRef,
  ProllyHash *pCommit,
  char **pzBranch,
  int *pMissing
){
  DoltliteCommit commit;
  const char *zBranch = zRef;
  int eMissing = OPEN_REVISION_MISSING_CHUNK;
  int rc;

  *pzBranch = 0;
  if( strcmp(zRef, "HEAD")==0 || strcmp(zRef, "head")==0 ){
    zBranch = chunkStoreGetDefaultBranch(cs);
    if( !zBranch ) return SQLITE_NOTFOUND;
  }
  rc = chunkStoreFindBranch(cs, zBranch, pCommit);
  if( rc==SQLITE_OK && !prollyHashIsEmpty(pCommit) ){
    *pzBranch = sqlite3_mprintf("%s", zBranch);
    if( !*pzBranch ) return SQLITE_NOMEM;
  }else{
    rc = chunkStoreFindTag(cs, zRef, pCommit);
    if( rc==SQLITE_NOTFOUND ){
      rc = doltliteFindTrackingRef(cs, zRef, pCommit);
      if( rc==SQLITE_NOMEM ) return SQLITE_NOMEM;
    }
    if( rc!=SQLITE_OK && strlen(zRef)==PROLLY_HASH_SIZE*2 ){
      rc = doltliteHexToHash(zRef, pCommit);
      eMissing = OPEN_REVISION_MISSING_HASH;
    }
  }
  if( rc!=SQLITE_OK || prollyHashIsEmpty(pCommit) ) return SQLITE_NOTFOUND;
  memset(&commit, 0, sizeof(commit));
  rc = doltliteLoadCommitFromStore(cs, pCommit, &commit, pMissing, eMissing);
  if( rc==SQLITE_OK ) doltliteCommitClear(&commit);
  return rc;
}

/* Peel ~N/^N suffixes right-to-left so the base ref and suffix span can be
** processed iteratively (a long ^^^... argument cannot exhaust the stack). */
static int refPeelSuffixes(const char *zRef, int nRef){
  int nBase = nRef;
  for(;;){
    int q = nBase;
    while( q>0 && zRef[q-1]>='0' && zRef[q-1]<='9' ) q--;
    if( q>0 && (zRef[q-1]=='~' || zRef[q-1]=='^') ){
      nBase = q - 1;
    }else{
      break;
    }
  }
  return nBase;
}

static int refWalkSuffixes(
  const char *zRef,
  int nBase,
  int nRef,
  ProllyHash *pCommit,
  int (*xStepParent)(void*, ProllyHash*, int),
  void *pCtx,
  int errRc
){
  int i;
  for(i=nBase; i<nRef; ){
    char op = zRef[i++];
    int d = i;
    int n, j;
    int rc = SQLITE_OK;
    while( i<nRef && zRef[i]>='0' && zRef[i]<='9' ) i++;
    if( i==d ){
      n = 1;
    }else{
      uint64_t value;
      if( doltliteParseDecimal(zRef+d, zRef+i, 0x7fffffff, &value)
          !=DOLTLITE_DECIMAL_OK ){
        return errRc;
      }
      n = (int)value;
      if( n==0 && op=='^' ) return errRc;
    }
    if( op=='~' ){
      for(j=0; j<n && rc==SQLITE_OK; j++){
        rc = xStepParent(pCtx, pCommit, 0);
      }
    }else{
      rc = xStepParent(pCtx, pCommit, n-1);
    }
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

typedef struct OpenRevParentCtx OpenRevParentCtx;
struct OpenRevParentCtx {
  ChunkStore *cs;
  int *pMissing;
};

static int doltliteOpenRevisionParent(
  void *pCtx,
  ProllyHash *pCommit,
  int iParent
){
  OpenRevParentCtx *p = (OpenRevParentCtx*)pCtx;
  DoltliteCommit commit;
  const ProllyHash *pParent;
  int rc;

  memset(&commit, 0, sizeof(commit));
  rc = doltliteLoadCommitFromStore(p->cs, pCommit, &commit, p->pMissing,
                                   OPEN_REVISION_MISSING_CHUNK);
  if( rc!=SQLITE_OK ) return rc;
  pParent = doltliteCommitParentHash(&commit, iParent);
  if( !pParent ){
    doltliteCommitClear(&commit);
    return SQLITE_NOTFOUND;
  }
  memcpy(pCommit, pParent, sizeof(*pCommit));
  doltliteCommitClear(&commit);
  return SQLITE_OK;
}

int doltliteResolveOpenRevision(
  ChunkStore *cs,
  const char *zRef,
  ProllyHash *pCommit,
  ProllyHash *pCatalog,
  char **pzBranch,
  int *pMissing
){
  DoltliteCommit commit;
  OpenRevParentCtx parentCtx;
  char *zBase = 0;
  int nRef, nBase, rc;

  if( !cs || !zRef || !pCommit || !pCatalog || !pzBranch ){
    return SQLITE_MISUSE;
  }
  *pzBranch = 0;
  if( pMissing ) *pMissing = OPEN_REVISION_MISSING_NONE;
  nRef = (int)strlen(zRef);
  nBase = refPeelSuffixes(zRef, nRef);
  if( nBase==0 ) return SQLITE_NOTFOUND;
  if( nBase==nRef ){
    rc = doltliteOpenRevisionBase(cs, zRef, pCommit, pzBranch, pMissing);
  }else{
    zBase = sqlite3_mprintf("%.*s", nBase, zRef);
    if( !zBase ) return SQLITE_NOMEM;
    rc = doltliteOpenRevisionBase(cs, zBase, pCommit, pzBranch, pMissing);
    sqlite3_free(*pzBranch);
    *pzBranch = 0;
    sqlite3_free(zBase);
  }
  if( rc!=SQLITE_OK ) return rc;

  parentCtx.cs = cs;
  parentCtx.pMissing = pMissing;
  rc = refWalkSuffixes(zRef, nBase, nRef, pCommit,
                       doltliteOpenRevisionParent, &parentCtx,
                       SQLITE_NOTFOUND);
  if( rc!=SQLITE_OK ) return rc;

  memset(&commit, 0, sizeof(commit));
  rc = doltliteLoadCommitFromStore(cs, pCommit, &commit, pMissing,
                                   OPEN_REVISION_MISSING_CHUNK);
  if( rc==SQLITE_OK ) memcpy(pCatalog, &commit.catalogHash, sizeof(*pCatalog));
  doltliteCommitClear(&commit);
  return rc;
}

int doltliteUserRefNameIsValid(const char *zName){
  const unsigned char *z;
  const char *zComponent;
  int n, i;
  int isHash = 1;

  if( !zName || !zName[0] ) return 0;
  if( strcmp(zName, "HEAD")==0 || strcmp(zName, "head")==0
   || sqlite3_stricmp(zName, "WORKING")==0
   || sqlite3_stricmp(zName, "STAGED")==0
   || strcmp(zName, "-")==0 || strcmp(zName, "@")==0 ){
    return 0;
  }
  n = (int)strlen(zName);
  if( zName[0]=='/' || zName[n-1]=='/' || zName[n-1]=='.' ) return 0;
  if( n==PROLLY_HASH_SIZE*2 ){
    for(i=0; i<n; i++){
      unsigned char c = (unsigned char)zName[i];
      if( !((c>='0' && c<='9') || (c>='a' && c<='f')
         || (c>='A' && c<='F')) ){
        isHash = 0;
        break;
      }
    }
    if( isHash ) return 0;
  }

  zComponent = zName;
  for(z=(const unsigned char*)zName; *z; z++){
    unsigned char c = *z;
    if( c<=0x20 || c>=0x7f || c==':' || c=='?' || c=='[' || c=='\\'
     || c=='^' || c=='~' || c=='*' ){
      return 0;
    }
    if( z==(const unsigned char*)zComponent && c=='.' ) return 0;
    if( c=='.' && z[1]=='.' ) return 0;
    if( c=='@' && z[1]=='{' ) return 0;
    if( c=='/' ){
      if( z==(const unsigned char*)zComponent
       || doltliteRefComponentEndsLock(zComponent, (const char*)z) ){
        return 0;
      }
      zComponent = (const char*)z + 1;
    }
  }
  return !doltliteRefComponentEndsLock(zComponent, (const char*)z);
}

static int doltliteValidateCommitHash(
  sqlite3 *db,
  const ProllyHash *pHash
){
  DoltliteCommit commit;
  int rc;

  memset(&commit, 0, sizeof(commit));
  rc = doltliteLoadCommit(db, pHash, &commit);
  if( rc==SQLITE_OK ){
    doltliteCommitClear(&commit);
  }
  return rc;
}

static int doltliteFindTrackingRef(
  ChunkStore *cs,
  const char *zRef,
  ProllyHash *pCommit
){
  const char *zSlash = strchr(zRef, '/');
  char *zRemote;
  int rc;
  if( !zSlash || zSlash==zRef || !zSlash[1] ) return SQLITE_NOTFOUND;
  zRemote = sqlite3_mprintf("%.*s", (int)(zSlash-zRef), zRef);
  if( !zRemote ) return SQLITE_NOMEM;
  rc = chunkStoreFindTracking(cs, zRemote, zSlash+1, pCommit);
  sqlite3_free(zRemote);
  return rc;
}

static int doltliteFindRefInNamespace(
  ChunkStore *cs,
  const char *zPath,
  ProllyHash *pCommit
){
  if( strncmp(zPath, "heads/", 6)==0 ){
    return chunkStoreFindBranch(cs, zPath+6, pCommit);
  }
  if( strncmp(zPath, "tags/", 5)==0 ){
    return chunkStoreFindTag(cs, zPath+5, pCommit);
  }
  if( strncmp(zPath, "remotes/", 8)==0 ){
    return doltliteFindTrackingRef(cs, zPath+8, pCommit);
  }
  return SQLITE_NOTFOUND;
}

static int doltliteResolveBaseRef(
  sqlite3 *db,
  const char *zRef,
  ProllyHash *pCommit
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int i, rc;

  if( strcmp(zRef, "HEAD")==0 || strcmp(zRef, "head")==0 ){
    doltliteGetSessionHead(db, pCommit);
    if( prollyHashIsEmpty(pCommit) ) return SQLITE_NOTFOUND;
    return SQLITE_OK;
  }

  if( strlen(zRef)==PROLLY_HASH_SIZE*2 ){
    rc = doltliteHexToHash(zRef, pCommit);
    if( rc==SQLITE_OK ){
      rc = doltliteValidateCommitHash(db, pCommit);
      if( rc==SQLITE_OK ) return SQLITE_OK;
      if( rc!=SQLITE_NOTFOUND ) return rc;
    }
  }

  for(i=0; i<5; i++){
    switch( i ){
      case 0:
        if( strncmp(zRef, "refs/", 5)!=0 ) continue;
        rc = doltliteFindRefInNamespace(cs, zRef+5, pCommit);
        break;
      case 1:
        rc = doltliteFindRefInNamespace(cs, zRef, pCommit);
        break;
      case 2:
        rc = chunkStoreFindBranch(cs, zRef, pCommit);
        break;
      case 3:
        rc = chunkStoreFindTag(cs, zRef, pCommit);
        break;
      default:
        rc = doltliteFindTrackingRef(cs, zRef, pCommit);
        break;
    }
    if( rc==SQLITE_OK && !prollyHashIsEmpty(pCommit) ){
      return doltliteValidateCommitHash(db, pCommit);
    }
    if( rc!=SQLITE_OK && rc!=SQLITE_NOTFOUND ) return rc;
  }

  if( sqlite3_stricmp(zRef, "HEAD")==0 ){
    doltliteGetSessionHead(db, pCommit);
    if( prollyHashIsEmpty(pCommit) ) return SQLITE_NOTFOUND;
    return SQLITE_OK;
  }

  return SQLITE_NOTFOUND;
}

static int doltliteSelectParent(
  void *pCtx,
  ProllyHash *pCommit,
  int iParent
){
  sqlite3 *db = (sqlite3*)pCtx;
  DoltliteCommit commit;
  const ProllyHash *pParent;
  int rc;

  memset(&commit, 0, sizeof(commit));
  rc = doltliteLoadCommit(db, pCommit, &commit);
  if( rc!=SQLITE_OK ) return rc;
  pParent = doltliteCommitParentHash(&commit, iParent);
  if( !pParent ){
    doltliteCommitClear(&commit);
    return SQLITE_ERROR;
  }
  memcpy(pCommit, pParent, sizeof(ProllyHash));
  doltliteCommitClear(&commit);
  return SQLITE_OK;
}

int doltliteResolveRef(sqlite3 *db, const char *zRef, ProllyHash *pCommit){
  ChunkStore *cs = doltliteGetChunkStore(db);
  int len, base_len, rc;
  char *base_buf = 0;

  if( !zRef || !cs ) return SQLITE_ERROR;

  len = (int)strlen(zRef);
  base_len = refPeelSuffixes(zRef, len);

  if( base_len==len ){
    /* No suffix: resolve as-is. "" is not HEAD. */
    rc = doltliteResolveBaseRef(db, zRef, pCommit);
  }else if( base_len==0 ){
    /* Parent-walk operators require an explicit base ref. */
    rc = SQLITE_ERROR;
  }else{
    base_buf = sqlite3_malloc(base_len + 1);
    if( !base_buf ) return SQLITE_NOMEM;
    memcpy(base_buf, zRef, base_len);
    base_buf[base_len] = '\0';
    rc = doltliteResolveBaseRef(db, base_buf, pCommit);
    sqlite3_free(base_buf);
  }
  if( rc!=SQLITE_OK ) return rc;

  rc = refWalkSuffixes(zRef, base_len, len, pCommit,
                       doltliteSelectParent, db, SQLITE_ERROR);
  if( rc==SQLITE_NOTFOUND && !cs->pChunkSource ) rc = SQLITE_ERROR;
  if( rc!=SQLITE_OK ) return rc;
  if( db->pVcCommand && !prollyHashIsEmpty(pCommit) ){
    chunkStoreNoteSourceCommit(cs, pCommit);
  }
  return rc;
}

/* The caller holds the refreshed refs lock through the ref install. */
int doltliteResolveRefForMutation(
  sqlite3 *db, const char *zRef, ProllyHash *pCommit
){
  char *zBranchRef = 0;
  int rc;
  if( !zRef ) zRef = "HEAD";
  if( db->autoCommit && sqlite3_txn_state(db, "main")==SQLITE_TXN_NONE
   && sqlite3_strnicmp(zRef, "HEAD", 4)==0
   && (zRef[4]==0 || zRef[4]=='~' || zRef[4]=='^') ){
    int isHeadAlias = (strncmp(zRef, "HEAD", 4)==0 || strncmp(zRef, "head", 4)==0);
    if( !isHeadAlias ){
      ChunkStore *cs = doltliteGetChunkStore(db);
      char base[5];
      ProllyHash tmp;
      memcpy(base, zRef, 4);
      base[4] = 0;
      if( cs
       && chunkStoreFindBranch(cs, base, &tmp)==SQLITE_NOTFOUND
       && chunkStoreFindTag(cs, base, &tmp)==SQLITE_NOTFOUND ){
        isHeadAlias = 1;
      }
    }
    if( isHeadAlias ){
      zBranchRef = sqlite3_mprintf("refs/heads/%s%s",
                                  doltliteGetSessionBranch(db), zRef+4);
      if( !zBranchRef ) return SQLITE_NOMEM;
      zRef = zBranchRef;
    }
  }
  rc = doltliteResolveRef(db, zRef, pCommit);
  sqlite3_free(zBranchRef);
  if( rc==SQLITE_OK ) rc = doltliteValidateCommitHash(db, pCommit);
  return rc;
}

int doltliteLoadCommit(sqlite3 *db, const ProllyHash *pHash,
                       DoltliteCommit *pCommit){
  ChunkStore *cs = doltliteGetChunkStore(db);
  u8 *data = 0;
  int nData = 0;
  int rc;
  if( !cs ) return SQLITE_ERROR;
  rc = chunkStoreGet(cs, pHash, &data, &nData);
  if( rc==SQLITE_NOTFOUND && doltliteIsDetached(db) ){
    ProllyHash head;
    doltliteGetSessionHead(db, &head);
    if( prollyHashCompare(pHash,&head)==0 ){
      return btreeReadResult(db->aDb[0].pBt,rc);
    }
  }
  if( rc==SQLITE_NOTFOUND && !doltliteIsDetached(db) ){
    ProllyHash head;
    doltliteGetSessionHead(db, &head);
    if( prollyHashCompare(pHash, &head)==0 ){
      rc = chunkStoreEnsureRefsFresh(cs);
      if( rc!=SQLITE_OK ) return rc;
      if( chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)
          ==SQLITE_NOTFOUND ){
        sqlite3_free(chunkStoreSourceTakeError(cs, 0));
        doltliteBtreeNoteMissingWriteBranch(db->aDb[0].pBt);
        return SQLITE_BUSY;
      }
      return SQLITE_NOTFOUND;
    }
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteCommitDeserialize(data, nData, pCommit);
  sqlite3_free(data);
  if( rc==SQLITE_OK && pCommit->bClosure ){
    rc = chunkStoreSourceHydrateKeyTree(cs, &pCommit->closure);
    if( rc!=SQLITE_OK ) doltliteCommitClear(pCommit);
  }
  return rc;
}

static int forEachUserTableInCatalog(
  sqlite3 *db,
  const char *zPrefix,
  const sqlite3_module *pModule,
  const ProllyHash *pCatalog,
  int bSkipExisting
){
  struct TableEntry *aTables = 0;
  int nTables = 0, i, rc;

  rc = doltliteLoadCatalog(db, pCatalog, &aTables, &nTables, 0);
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nTables; i++){
    if( aTables[i].zName && aTables[i].iTable > 1 ){
      char *zMod = sqlite3_mprintf("%s%s", zPrefix, aTables[i].zName);
      if( !zMod ){
        doltliteFreeCatalog(aTables, nTables);
        return SQLITE_NOMEM;
      }
      if( !bSkipExisting || sqlite3HashFind(&db->aModule, zMod)==0 ){
        rc = doltliteCreateShieldedModule(db, zMod, pModule, 0);
      }
      sqlite3_free(zMod);
      if( rc!=SQLITE_OK ){
        doltliteFreeCatalog(aTables, nTables);
        return rc;
      }
    }
  }
  doltliteFreeCatalog(aTables, nTables);
  return SQLITE_OK;
}

int doltliteForEachUserTableInCatalog(
  sqlite3 *db,
  const char *zPrefix,
  const sqlite3_module *pModule,
  const ProllyHash *pCatalog
){
  return forEachUserTableInCatalog(db, zPrefix, pModule, pCatalog, 0);
}

int doltliteForEachUserTable(
  sqlite3 *db,
  const char *zPrefix,
  const sqlite3_module *pModule
){
  ProllyHash headCommit, headCat;
  int rc;
  doltliteGetSessionHead(db, &headCommit);
  if( prollyHashIsEmpty(&headCommit) ) return SQLITE_OK;
  rc = doltliteCommitCatalogHash(db, &headCommit, &headCat);
  if( rc!=SQLITE_OK ) return rc;
  return forEachUserTableInCatalog(db, zPrefix, pModule, &headCat, 0);
}

int doltliteForEachUserTableMissing(
  sqlite3 *db,
  const char *zPrefix,
  const sqlite3_module *pModule
){
  ProllyHash headCommit, headCat;
  int rc;
  doltliteGetSessionHead(db, &headCommit);
  if( prollyHashIsEmpty(&headCommit) ) return SQLITE_OK;
  rc = doltliteCommitCatalogHash(db, &headCommit, &headCat);
  if( rc!=SQLITE_OK ) return rc;
  return forEachUserTableInCatalog(db, zPrefix, pModule, &headCat, 1);
}

#endif
