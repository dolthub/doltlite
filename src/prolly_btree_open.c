#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static int registerDoltiteFunctions(sqlite3 *db);
int deserializeCatalogWithHash(Btree*, const u8*, int, const ProllyHash*);

static int btreeApplyChunkSourceError(
  sqlite3 *db,
  ChunkStore *cs,
  int rc
){
  char *zErr;
  int sourceRc = SQLITE_OK;
  zErr = chunkStoreSourceTakeError(cs, &sourceRc);
  if( sourceRc!=SQLITE_OK ) rc = sourceRc;
  if( zErr ){
    sqlite3ErrorWithMsg(db, rc, "%s", zErr);
    sqlite3_free(zErr);
  }else if( sourceRc!=SQLITE_OK ){
    sqlite3Error(db, rc);
  }
  return rc;
}


/* A revision reached a chunk the store lacks. CANTOPEN is the one open
** failure whose message sqlite3_open keeps. */
static int btreeOpenRevisionMissingError(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zRev,
  int eMissing
){
  char *zDetail;
  zDetail = chunkStoreSourceTakeError(cs, 0);
  if( !zDetail ) zDetail = chunkStoreTakeMissingChunkError(cs);
  cs->bMissingChunk = 0;
  if( eMissing==OPEN_REVISION_MISSING_HASH && zDetail
   && !chunkStoreSourceEnabled(cs) ){
    sqlite3ErrorWithMsg(db, SQLITE_CANTOPEN,
                        "branch or revision \"%s\" not found: %s",
                        zRev, zDetail);
  }else if( eMissing==OPEN_REVISION_MISSING_CHUNK && zDetail ){
    sqlite3ErrorWithMsg(db, SQLITE_CANTOPEN, "%s", zDetail);
  }else{
    sqlite3ErrorWithMsg(db, SQLITE_CANTOPEN,
                        "branch or revision \"%s\" not found", zRev);
  }
  sqlite3_free(zDetail);
  return SQLITE_CANTOPEN;
}

static int doltliteFileExists(sqlite3_vfs *pVfs, const char *zFilename,
                              int *pExists){
  int rc;
  *pExists = 0;
  if( !zFilename || zFilename[0]=='\0' || strcmp(zFilename, ":memory:")==0 ){
    return SQLITE_OK;
  }
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_CANTOPEN;
  }
  rc = sqlite3OsAccess(pVfs, zFilename, SQLITE_ACCESS_EXISTS, pExists);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ) return rc;
  if( rc!=SQLITE_OK ) *pExists = 0;
  return SQLITE_OK;
}

static int doltliteIsChunkStoreFile(sqlite3_vfs *pVfs, const char *zFilename,
                                    int *pIsStore){
  u8 aMagic[4];
  int nRead = 0;
  int rc;

  *pIsStore = 0;
  rc = chunkStoreReadFileHeader(pVfs, zFilename, aMagic, sizeof(aMagic),
                                &nRead);
  if( rc!=SQLITE_OK ) return rc;
  *pIsStore = nRead && CS_READ_U32(aMagic)==CHUNK_STORE_MAGIC;
  return SQLITE_OK;
}

/* sqlite3_uri_parameter walks back to the four zero bytes in front of a
** ParseUri name. zDatabase is the store path; zFrom is the open name,
** which carries that prefix when SQLITE_OPEN_URI is set. The result is
** the store path plus zFrom's query parameters. Free it with
** sqlite3_free_filename. */
static int doltliteUriStoreFilename(
  const char *zDatabase,
  const char *zFrom,
  char **pzOut
){
  const char *zTail;
  const char *zEnd;
  int nDb, nTail, nByte;
  char *p;

  *pzOut = 0;
  zTail = zFrom + strlen(zFrom) + 1;
  zEnd = zTail;
  while( zEnd[0] ){
    zEnd += strlen(zEnd) + 1;
    zEnd += strlen(zEnd) + 1;
  }
  nDb = (int)strlen(zDatabase);
  nTail = (int)(zEnd - zTail) + 1;
  nByte = 4 + nDb + 1 + nTail + 1;
  if( nByte<0 ) return SQLITE_NOMEM;
  p = sqlite3_malloc(nByte);
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, 4);
  memcpy(p + 4, zDatabase, (size_t)nDb);
  p[4 + nDb] = 0;
  memcpy(p + 5 + nDb, zTail, (size_t)nTail);
  p[4 + nDb + 1 + nTail] = 0;
  *pzOut = p + 4;
  return SQLITE_OK;
}

static void releaseOpenStoreFilename(char *z, int bUri){
  if( bUri ) sqlite3_free_filename(z);
  else sqlite3_free(z);
}

/* A path that exists names itself. Otherwise the longest existing prefix
** decides: a DoltLite store makes the rest a branch or revision, and any
** other file or directory means an ordinary open. */
static int doltliteResolveOpenBranchPath(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  char **pzStoreFilename,
  const char **pzBranch,
  int *pbWholeExists
){
  const char *zSep;
  const char *zEnd;
  int exists = 0;
  int checkedWhole = 0;
  int isDir = 0;
  int isStore = 0;
  int rc = SQLITE_OK;
  char *zParent;

  *pzStoreFilename = 0;
  *pzBranch = 0;
  if( pbWholeExists ) *pbWholeExists = 0;
  if( !zFilename || zFilename[0]=='\0' || strcmp(zFilename, ":memory:")==0 ){
    return SQLITE_OK;
  }

  zEnd = zFilename + strlen(zFilename);
  for(zSep=zEnd; zSep>zFilename; ){
    zSep--;
    if( *zSep!='/' && *zSep!='\\' && *zSep!='@' ) continue;
    if( zSep==zFilename || zSep[1]=='\0' ) continue;
    /* Windows resolves "x.db/" to x.db, so an empty component would hand
    ** the store "x.db//main" as branch "main" instead of "/main". */
    if( zSep[-1]=='/' || zSep[-1]=='\\' ) continue;
    if( !checkedWhole ){
      checkedWhole = 1;
      rc = doltliteFileExists(pVfs, zFilename, &exists);
      if( rc!=SQLITE_OK || exists ){
        if( rc==SQLITE_OK && exists && pbWholeExists ) *pbWholeExists = 1;
        return rc;
      }
    }
    zParent = sqlite3_mprintf("%.*s", (int)(zSep - zFilename), zFilename);
    if( !zParent ) return SQLITE_NOMEM;
    rc = doltliteFileExists(pVfs, zParent, &exists);
    if( rc==SQLITE_OK && exists ){
      rc = chunkStorePathIsDirectory(pVfs, zParent, &isDir);
    }
    if( rc==SQLITE_OK && exists && !isDir ){
      rc = doltliteIsChunkStoreFile(pVfs, zParent, &isStore);
    }
    if( rc!=SQLITE_OK || !exists ){
      sqlite3_free(zParent);
      if( rc!=SQLITE_OK ) return rc;
      continue;
    }
    if( isDir || !isStore ){
      sqlite3_free(zParent);
      return SQLITE_OK;
    }
    *pzStoreFilename = zParent;
    *pzBranch = zSep + 1;
    return SQLITE_OK;
  }
  return SQLITE_OK;
}

int doltliteStoreLacksRefCommit(ChunkStore *cs){
  const BranchRef *aBr;
  const TagRef *aTag;
  int n, i, has;
  refsTableGetBranches(&cs->refs, &n, &aBr);
  for(i=0; i<n; i++){
    if( prollyHashIsEmpty(&aBr[i].commitHash) ) continue;
    if( chunkStoreHas(cs, &aBr[i].commitHash, &has)==SQLITE_OK && !has ){
      return 1;
    }
  }
  refsTableGetTags(&cs->refs, &n, &aTag);
  for(i=0; i<n; i++){
    if( chunkStoreHas(cs, &aTag[i].commitHash, &has)==SQLITE_OK && !has ){
      return 1;
    }
  }
  return 0;
}

static int btreeOpenCanonicalReadonly(
  sqlite3_vfs *pVfs, const char *zFilename,
  sqlite3_file **ppFile, char **pzDup, int *pbOpened
){
  int outFlags = 0, rc;
  *ppFile = 0; *pzDup = 0; *pbOpened = 0;
  rc = chunkStoreCanonicalFilename(pVfs, zFilename, pzDup, 0);
  if( rc!=SQLITE_OK ) return rc;
  /* The handle stores zPath, not a copy; unixClose logs it on close. */
  rc = sqlite3OsOpenMalloc(pVfs, *pzDup, ppFile,
                           SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                           &outFlags);
  if( rc!=SQLITE_OK ){
    if( *ppFile ){ sqlite3OsCloseFree(*ppFile); *ppFile = 0; }
    sqlite3_free(*pzDup); *pzDup = 0;
    return SQLITE_OK;
  }
  *pbOpened = 1;
  return SQLITE_OK;
}

/* Non-empty file: keep doltlite_engine from reinterpreting an existing db. */
static int doltliteFileHasContent(
  sqlite3_vfs *pVfs, const char *zFilename, int *pHasContent
){
  sqlite3_file *pFile = 0;
  int exists = 0, bOpened = 0, rc;
  i64 sz = 0;
  char *zDup = 0;

  *pHasContent = 0;
  if( !pVfs && !(pVfs = sqlite3_vfs_find(0)) ) return SQLITE_OK;
  rc = sqlite3OsAccess(pVfs, zFilename, SQLITE_ACCESS_EXISTS, &exists);
  if( rc!=SQLITE_OK || !exists ) return rc;
  rc = btreeOpenCanonicalReadonly(pVfs, zFilename, &pFile, &zDup, &bOpened);
  if( rc!=SQLITE_OK ) return rc;
  if( !bOpened ){ *pHasContent = 1; return SQLITE_OK; }
  rc = sqlite3OsFileSize(pFile, &sz);
  sqlite3OsCloseFree(pFile);
  sqlite3_free(zDup);
  if( rc!=SQLITE_OK ) return rc;
  *pHasContent = sz>0;
  return SQLITE_OK;
}

/* Only a real journal or WAL counts; stray bytes beside a store are not
** SQLite's. */
static int doltliteSqliteSidecar(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pbSqlite
){
  static const char *const azSuffix[] = { "-journal", "-wal" };
  int res = 0;
  int i;
  int rc = SQLITE_OK;

  for(i=0; rc==SQLITE_OK && !res && i<ArraySize(azSuffix); i++){
    static const u8 aJournalMagic[] = {
      0xd9, 0xd5, 0x05, 0xf9, 0x20, 0xa1, 0x63, 0xd7 };
    u8 aHdr[8];
    int nRead = 0;
    char *z = sqlite3_mprintf("%s%s", zFilename, azSuffix[i]);
    if( !z ) return SQLITE_NOMEM;
    memset(aHdr, 0, sizeof(aHdr));
    rc = chunkStoreReadFileHeader(pVfs, z, aHdr, sizeof(aHdr), &nRead);
    sqlite3_free(z);
    if( rc!=SQLITE_OK ) break;
    if( i==0 ){
      res = nRead && memcmp(aHdr, aJournalMagic, 8)==0;
    }else{
      res = nRead && aHdr[0]==0x37 && aHdr[1]==0x7f && aHdr[2]==0x06
         && (aHdr[3]==0x82 || aHdr[3]==0x83);
    }
  }
  *pbSqlite = rc==SQLITE_OK && res;
  return rc;
}

/* A SQLite connection creating a 0-byte file holds its RESERVED lock or
** has a valid journal or WAL beside it; DoltLite leaves neither. Opening that
** file as a new DoltLite store would never see the tables it commits. */
static int doltliteEmptyFileInSqliteCreation(
  sqlite3_vfs *pVfs, const char *zFilename, int *pbSqlite
){
  sqlite3_file *pFile = 0;
  char *zDup = 0;
  int bOpened = 0, res = 0, rc;

  *pbSqlite = 0;
  if( !chunkStoreHostFileIsZero(zFilename) ) return SQLITE_OK;
  if( !pVfs && !(pVfs = sqlite3_vfs_find(0)) ) return SQLITE_OK;
  rc = btreeOpenCanonicalReadonly(pVfs, zFilename, &pFile, &zDup, &bOpened);
  if( rc!=SQLITE_OK ) return rc;
  if( bOpened ){
    rc = sqlite3OsCheckReservedLock(pFile, &res);
    sqlite3OsCloseFree(pFile);
    sqlite3_free(zDup);
  }
  if( rc==SQLITE_OK && res ){ *pbSqlite = 1; return SQLITE_OK; }
  if( rc!=SQLITE_OK ) return rc;
  return doltliteSqliteSidecar(pVfs, zFilename, pbSqlite);
}

/* A crash mid-checkpoint can tear page 1 of a SQLite file while its WAL or
** hot journal still holds the page; stock recovers the file from there. */
static int doltliteTornSqliteFile(
  sqlite3_vfs *pVfs, const char *zFilename, int *pbSqlite
){
  u8 aHdr[CS_MANIFEST_MAGIC_OFF+4];
  int nRead = 0, rc;

  *pbSqlite = 0;
  if( !pVfs && !(pVfs = sqlite3_vfs_find(0)) ) return SQLITE_OK;
  rc = chunkStoreReadFileHeader(pVfs, zFilename, aHdr, sizeof(aHdr), &nRead);
  if( rc!=SQLITE_OK ) return rc;
  if( nRead==0 ){
    if( !zFilename || !chunkStoreHostFileIsShort(zFilename, sizeof(aHdr)) ){
      return SQLITE_OK;
    }
  }else if( CS_READ_U32(aHdr+CS_MANIFEST_MAGIC_OFF)==CHUNK_STORE_MAGIC ){
    return SQLITE_OK;
  }
  return doltliteSqliteSidecar(pVfs, zFilename, pbSqlite);
}

/* Single-open file probe: identifies Stock SQLite, DoltLite chunk store,
** empty file in SQLite creation, or torn SQLite page 1 with sidecar. */
static int doltliteProbeSqliteFile(
  sqlite3_vfs *pVfs, const char *zFilename, int vfsFlags,
  int bCheckTorn, int bKnownExists, int *pbSqlite, ChunkStoreProbedOpen *pKeep
){
  u8 aHdr[CHUNK_MANIFEST_SIZE];
  int nRead = 0;
  int rc;

  *pbSqlite = 0;
  if( !zFilename || zFilename[0]=='\0'
   || strcmp(zFilename, ":memory:")==0 ){
    return SQLITE_OK;
  }
  assert( pVfs!=0 );
  rc = chunkStoreProbeFile(pVfs, zFilename, vfsFlags, bKnownExists,
                           aHdr, pKeep ? (int)sizeof(aHdr) : 16, &nRead, pKeep);
  if( rc!=SQLITE_OK ) return rc;
  if( nRead ){
    if( memcmp(aHdr, "SQLite format 3\000", 16)==0 ){
      chunkStoreProbedOpenClear(pKeep);
      *pbSqlite = 1;
      return SQLITE_OK;
    }
    if( CS_READ_U32(aHdr + CS_MANIFEST_MAGIC_OFF)==CHUNK_STORE_MAGIC ){
      return SQLITE_OK;
    }
    if( bCheckTorn ){
      rc = doltliteSqliteSidecar(pVfs, zFilename, pbSqlite);
      if( rc!=SQLITE_OK || *pbSqlite ) chunkStoreProbedOpenClear(pKeep);
      return rc;
    }
    return SQLITE_OK;
  }
  rc = doltliteEmptyFileInSqliteCreation(pVfs, zFilename, pbSqlite);
  if( rc==SQLITE_OK && !*pbSqlite && bCheckTorn ){
    rc = doltliteTornSqliteFile(pVfs, zFilename, pbSqlite);
  }
  if( rc!=SQLITE_OK || *pbSqlite ) chunkStoreProbedOpenClear(pKeep);
  return rc;
}

/* Version-control writes never pass OP_Transaction, so the connection's
** query_only flag has to be re-checked where the store persists. */
static int prollyBtreeQueryOnlyWriteGate(void *pArg){
  BtShared *pBt = (BtShared*)pArg;
  return pBt->db!=0 && (pBt->db->flags & SQLITE_QueryOnly)!=0;
}

static void btreeReleaseStoreOwner(BtShared *pOwner){
  pOwner->nRef--;
  if( pOwner->nRef<=0 ){
    if( pOwner->pPagerShim ) pagerShimDestroy(pOwner->pPagerShim);
    prollyCacheFree(&pOwner->cache);
    btreeCloseStore(pOwner);
    sqlite3_free(pOwner);
  }
}

void btreeCloseStore(BtShared *pBt){
  if( pBt->pStoreOwner ){
    BtShared *pOwner = pBt->pStoreOwner;
    chunkStoreDetachWsSession(pBt->pStore, &pBt->wsSession);
    pBt->pStoreOwner = 0;
    pBt->pStore = &pBt->store;
    btreeReleaseStoreOwner(pOwner);
  }else{
    chunkStoreClose(&pBt->store);
  }
}

static int btreeSameFile(
  sqlite3_vfs *pVfs,
  const char *zA,
  const char *zB,
  int *pSame
){
  int n = pVfs->mxPathname + 1;
  char *zFullA, *zFullB;
  int rc;
  *pSame = 0;
  if( !zA || !zB ) return SQLITE_OK;
  zFullA = sqlite3_malloc(n*2);
  if( !zFullA ) return SQLITE_NOMEM;
  zFullB = zFullA + n;
  rc = pVfs->xFullPathname(pVfs, zA, n, zFullA);
  if( (rc&0xff)==SQLITE_OK ){
    rc = pVfs->xFullPathname(pVfs, zB, n, zFullB);
    if( (rc&0xff)==SQLITE_OK ){
      *pSame = strcmp(zFullA, zFullB)==0;
      rc = SQLITE_OK;
    }
  }
  sqlite3_free(zFullA);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ) return rc;
  return SQLITE_OK;
}

/* One store per file per connection lets a transaction write several
** branches and publish them as one root. Only a different, existing
** branch of a writable store already open here shares it. */
static int btreeFindStoreOwner(
  sqlite3 *db,
  sqlite3_vfs *pVfs,
  const char *zOpenFilename,
  const char *zBranch,
  int vfsFlags,
  BtShared **ppOwner
){
  int i;
  *ppOwner = 0;
  if( !db ) return SQLITE_OK;
  if( (vfsFlags & SQLITE_OPEN_READONLY)!=0 ) return SQLITE_OK;
  for(i=0; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    BtShared *pOwner;
    const char *zTarget;
    int same = 0;
    int rc, j;
    if( !q || q->pOps!=&prollyBtreeOps || !q->pBt ) continue;
    pOwner = q->pBt->pStoreOwner ? q->pBt->pStoreOwner : q->pBt;
    if( pOwner->pStore->readOnly || pOwner->pStore->openPending
     || pOwner->pStore->isMemory || pOwner->pStore->isBuffer
     || q->bDeferredOpen || q->isDetached
     || pOwner->pStore->file.pVfs!=pVfs ){
      continue;
    }
    rc = btreeSameFile(pVfs, pOwner->pStore->file.zFilename,
                       zOpenFilename, &same);
    if( rc!=SQLITE_OK ) return rc;
    if( !same ) continue;
    zTarget = (!zBranch || !zBranch[0]
               || strcmp(zBranch, "HEAD")==0 || strcmp(zBranch, "head")==0)
            ? chunkStoreGetDefaultBranch(pOwner->pStore)
            : zBranch;
    if( !zTarget || !zTarget[0] ) zTarget = "main";
    if( chunkStoreFindBranch(pOwner->pStore, zTarget, 0)!=SQLITE_OK ){
      return SQLITE_OK;
    }
    for(j=0; j<db->nDb; j++){
      Btree *r = db->aDb[j].pBt;
      if( r && r->pOps==&prollyBtreeOps && r->pBt
       && r->pBt->pStore==pOwner->pStore
       && !r->isDetached
       && strcmp(r->zBranch ? r->zBranch : "main", zTarget)==0 ){
        if( zBranch && zBranch[0] ) return SQLITE_CONSTRAINT;
        return SQLITE_OK;
      }
    }
    *ppOwner = pOwner;
    return SQLITE_OK;
  }
  return SQLITE_OK;
}

typedef struct BtreeOpenTarget BtreeOpenTarget;
struct BtreeOpenTarget {
  sqlite3_vfs *pVfs;
  const char *zFilename;
  const char *zOpenFilename;
  const char *zBranchFromPath;
  char *zStoreFilename;
  char *zSharedFilename;
  int vfsFlags;
  int useOrig;
  int useOriginSource;
  int bStoreUri;
  ChunkStoreProbedOpen probe;
};

static int btreeResolveOpenTarget(
  sqlite3 *db,
  int flags,
  BtreeOpenTarget *pT
){
  int rc = SQLITE_OK;
  int bProbeFile = 0;
  int bWholeExists = 0;

  pT->useOrig = !pT->zFilename || pT->zFilename[0]=='\0'
   || (strcmp(pT->zFilename, ":memory:")==0 && db->aDb[0].pBt!=0)
   || (flags & BTREE_SINGLE)
   || (pT->vfsFlags & SQLITE_OPEN_TEMP_DB)
   /* VACUUM copies pages; the target must match the legacy source engine. */
   || (db && (db->mDbFlags & DBFLAG_VacuumOrig)!=0)
   /* sqlite3_deserialize reopening a stock image over memdb: the pager gets
   ** the bytes after this open, and its "x" name is not a ParseUri name. */
   || (db && db->init.reopenMemdb);
  /* doltlite_engine=sqlite selects stock for a new empty file (backup /
  ** VACUUM INTO). Ignored once the file has content. sqlite3_uri_parameter
  ** only works on ParseUri names (MAIN_DB / ATTACH); a plain C string is
  ** under-read. */
  if( !pT->useOrig && (pT->vfsFlags & SQLITE_OPEN_MAIN_DB)!=0 ){
    const char *zEngine = sqlite3_uri_parameter(pT->zFilename, "doltlite_engine");
    pT->useOriginSource = sqlite3_uri_boolean(pT->zFilename, "lazy_origin", 0);
    if( sqlite3_uri_boolean(pT->zFilename, "immutable", 0)
     && (pT->vfsFlags & SQLITE_OPEN_MEMORY)==0
     && strcmp(pT->zFilename, ":memory:")!=0
     && !sqlite3IsMemdb(pT->pVfs) ){
      pT->vfsFlags &= ~(SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE);
      pT->vfsFlags |= SQLITE_OPEN_READONLY;
    }
    if( zEngine && sqlite3StrICmp(zEngine, "sqlite")==0 ){
      if( (pT->vfsFlags & SQLITE_OPEN_MEMORY)!=0
       || strcmp(pT->zFilename, ":memory:")==0 ){
        pT->useOrig = 1;
      }else{
        int hasContent = 1;
        rc = doltliteFileHasContent(pT->pVfs, pT->zFilename, &hasContent);
        if( rc!=SQLITE_OK ) return rc;
        if( !hasContent ) pT->useOrig = 1;
      }
    }
  }
  /* Stock shares an in-memory database between connections that name it:
  ** mode=memory (or :memory:) under shared cache, or the memdb VFS with a
  ** leading slash. Route those onto the shared-memory VFS as an ordinary
  ** named file so every connection reads and writes the same store. */
  if( !pT->useOrig && sqlite3IsMemdb(pT->pVfs) && pT->zFilename[0]!='/' ){
    /* A slash-less memdb name is private in stock too; keep it in the
    ** connection's own memory store. */
    pT->pVfs = sqlite3_vfs_find(0);
    pT->zOpenFilename = ":memory:";
    pT->vfsFlags |= SQLITE_OPEN_MEMORY;
  }else if( !pT->useOrig
   && (sqlite3IsMemdb(pT->pVfs)
       || (((pT->vfsFlags & SQLITE_OPEN_SHAREDCACHE)!=0
            || ((pT->vfsFlags & SQLITE_OPEN_PRIVATECACHE)==0
                && sqlite3GlobalConfig.sharedCacheEnabled))
           && (pT->vfsFlags & SQLITE_OPEN_URI)!=0
           && ((pT->vfsFlags & SQLITE_OPEN_MEMORY)!=0
               || strcmp(pT->zFilename, ":memory:")==0))) ){
    int n = sqlite3Strlen30(pT->zFilename);
    int bSlash = pT->zFilename[0]=='/';
    pT->zSharedFilename = sqlite3_malloc(n + 3);
    if( !pT->zSharedFilename ) return SQLITE_NOMEM;
    pT->zSharedFilename[0] = '/';
    memcpy(pT->zSharedFilename + (bSlash ? 0 : 1), pT->zFilename, n);
    pT->zSharedFilename[n + (bSlash ? 0 : 1)] = 0;
    pT->zSharedFilename[n + (bSlash ? 0 : 1) + 1] = 0;
    pT->pVfs = sqlite3DoltliteSharedMemVfs();
    rc = doltliteResolveOpenBranchPath(pT->pVfs, pT->zSharedFilename,
                                       &pT->zStoreFilename,
                                       &pT->zBranchFromPath, 0);
    if( rc!=SQLITE_OK ) return rc;
    pT->zOpenFilename = pT->zStoreFilename ? pT->zStoreFilename
                                           : pT->zSharedFilename;
    /* mode=memory replaces the access mode; the store still needs to create. */
    pT->vfsFlags &= ~SQLITE_OPEN_MEMORY;
    if( (pT->vfsFlags & SQLITE_OPEN_READONLY)==0 ){
      pT->vfsFlags |= SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
    }
  }else if( !pT->useOrig ){
    int bDirectOk = 0;
    /* On standard unix VFS without CREATE, probe/open the existing file
    ** directly to avoid a separate xAccess in doltliteResolveOpenBranchPath;
    ** fall back on CANTOPEN (missing file, directory, or store.db/branch). */
    if( pT->pVfs && pT->pVfs->zName && strcmp(pT->pVfs->zName, "unix")==0
     && (pT->vfsFlags & (SQLITE_OPEN_CREATE|SQLITE_OPEN_MEMORY))==0
     && pT->zFilename && pT->zFilename[0]
     && strcmp(pT->zFilename, ":memory:")!=0 ){
      rc = doltliteProbeSqliteFile(pT->pVfs, pT->zOpenFilename, pT->vfsFlags,
                                   1, 1, &pT->useOrig, &pT->probe);
      if( rc==SQLITE_OK ){
        bDirectOk = 1;
      }else if( (rc & 0xff)!=SQLITE_CANTOPEN || rc==SQLITE_CANTOPEN_SYMLINK ){
        return rc;
      }else{
        chunkStoreProbedOpenClear(&pT->probe);
      }
    }
    if( !bDirectOk ){
      rc = doltliteResolveOpenBranchPath(pT->pVfs, pT->zFilename,
                                         &pT->zStoreFilename,
                                         &pT->zBranchFromPath, &bWholeExists);
      if( rc!=SQLITE_OK ) return rc;
      if( pT->zStoreFilename ) pT->zOpenFilename = pT->zStoreFilename;
      bProbeFile = 1;
    }
  }
  if( !pT->useOrig && pT->zOpenFilename!=pT->zFilename
   && (pT->vfsFlags & SQLITE_OPEN_URI)!=0 ){
    char *zUri = 0;
    rc = doltliteUriStoreFilename(pT->zOpenFilename, pT->zFilename, &zUri);
    if( rc!=SQLITE_OK ) return rc;
    sqlite3_free(pT->zStoreFilename);
    pT->zOpenFilename = pT->zStoreFilename = zUri;
    pT->bStoreUri = 1;
  }
  if( bProbeFile && !pT->zStoreFilename ){
    rc = doltliteProbeSqliteFile(pT->pVfs, pT->zOpenFilename, pT->vfsFlags,
                                 1, bWholeExists, &pT->useOrig, &pT->probe);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int btreeOpenOrig(
  const BtreeOpenTarget *pT,
  sqlite3 *db,
  int flags,
  int hasMainBtree,
  Btree **ppBtree
){
  Btree *p;
  int rc;

  p = sqlite3_malloc(sizeof(Btree));
  if( !p ) return SQLITE_NOMEM;
  memset(p, 0, sizeof(*p));
  p->db = db;
  p->pOps = &origBtreeVtOps;
  rc = origBtreeOpen(pT->pVfs, pT->zFilename, db, &p->pOrigBtree,
                     flags, pT->vfsFlags);
  if( rc!=SQLITE_OK ){
    sqlite3_free(p);
    return rc;
  }
  *ppBtree = p;  /* registerDoltiteFunctions reads db->aDb[0].pBt */
  rc = hasMainBtree ? SQLITE_OK : registerDoltiteFunctions(db);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
    *ppBtree = 0;
    sqlite3BtreeClose(p);
    return rc;
  }
  return SQLITE_OK;
}

static int btreeOpenInitStoreAndShared(
  Btree *p,
  BtShared *pBt,
  sqlite3 *db,
  BtreeOpenTarget *pT,
  int *pbStoreOpen,
  int *pbCacheInit,
  u8 *pPoisonAfterOpen
){
  int rc = SQLITE_OK;

  if( !pT->useOriginSource ){
    rc = btreeFindStoreOwner(db, pT->pVfs, pT->zOpenFilename,
                             pT->zBranchFromPath, pT->vfsFlags,
                             &pBt->pStoreOwner);
  }
  if( rc==SQLITE_OK ){
    if( pBt->pStoreOwner ){
      chunkStoreProbedOpenClear(&pT->probe);
      pBt->pStore = pBt->pStoreOwner->pStore;
      pBt->pStoreOwner->nRef++;
      chunkStoreAttachWsSession(pBt->pStore, &pBt->wsSession);
    }else{
      rc = chunkStoreOpenDeferred(pBt->pStore, pT->pVfs,
                                  pT->zOpenFilename, pT->vfsFlags,
                                  &pT->probe);
    }
  }
  if( rc!=SQLITE_OK ) return rc;
  *pbStoreOpen = 1;
  if( pT->useOriginSource ){
    rc = doltliteOriginSourceEnable(pBt->pStore, db, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  /* Serve the recovered prefix to open-time catalog reads, then re-arm. */
  if( pBt->pStoreOwner ){
    rc = prollyCacheInit(&pBt->cache, PROLLY_DEFAULT_CACHE_BYTES);
  }else{
    *pPoisonAfterOpen = pBt->pStore->corruptMidStream;
    pBt->pStore->corruptMidStream = 0;
    rc = prollyCacheInit(&pBt->cache, PROLLY_DEFAULT_CACHE_BYTES
        - csIndexCacheSetBudget(pBt->pStore,
              csIndexCacheBudgetFor(pBt->pStore, PROLLY_DEFAULT_CACHE_BYTES)));
  }
  if( rc!=SQLITE_OK ) return rc;
  *pbCacheInit = 1;

  pBt->pPagerShim = pagerShimCreate(pT->pVfs, pT->zOpenFilename,
                                    chunkFileGetHandle(&pBt->pStore->file));
  if( !pBt->pPagerShim ) return SQLITE_NOMEM;
  pagerShimSetStore(pBt->pPagerShim, pBt->pStore, &pBt->cache);
  pBt->cache.pStats = &pBt->stats;
  pBt->pPagerShim->pStats = &pBt->stats;

  pBt->db = db;
  if( !pBt->pStoreOwner ){
    pBt->pStore->pStats = &pBt->stats;
    pBt->pStore->xWriteGate = prollyBtreeQueryOnlyWriteGate;
    pBt->pStore->pWriteGateArg = pBt;
    pBt->pStore->xDefaultBusy = prollyInvokeBusyHandler;
    pBt->pStore->pDefaultBusyArg = pBt;
  }
  pBt->pageSize = PROLLY_DEFAULT_PAGE_SIZE;
  pBt->cacheSize = DOLTLITE_DEFAULT_CACHE_SIZE;
  pBt->indexBudgetActive = pBt->pStore->index.lazy.active;
  pBt->nIndexBudgetEntries = pBt->pStore->index.lazy.nEntries;
  pBt->iWorkingStateVersion = 1;
  pBt->nRef = 1;
  p->inTransaction = TRANS_NONE;
  p->bSchemaChangedTxn = 0;
  p->bMasterRootChangedTxn = 0;
  p->bFilterSchemaPlaceholders = 0;
  p->mxPageCount = SQLITE_MAX_PAGE_COUNT;

  if( pBt->pStore->readOnly ){
    pBt->btsFlags |= BTS_READ_ONLY;
  }

  initDefaultMeta(p);
  return SQLITE_OK;
}

static int btreeOpenLoadInitialState(
  Btree *p,
  BtShared *pBt,
  sqlite3 *db,
  const char **pzBranchFromPath,
  char **pzResolvedBranch,
  BtreeBranchState *pState
){
  ProllyHash branchCommit;
  ProllyHash revisionCatalog;
  u8 bDeferredOpen = 0;
  u8 bDeferredRevision = 0;
  int eMissing = OPEN_REVISION_MISSING_NONE;
  int rc = SQLITE_OK;
  const char *zBranchFromPath = *pzBranchFromPath;
  const char *zDef = zBranchFromPath ? zBranchFromPath :
    chunkStoreGetDefaultBranch(pBt->pStore);

  if( !zDef ) zDef = "main";
  memset(&branchCommit, 0, sizeof(branchCommit));
  memset(&revisionCatalog, 0, sizeof(revisionCatalog));
  if( zBranchFromPath && !pBt->pStore->openPending ){
    rc = doltliteResolveOpenRevision(pBt->pStore, zDef, &branchCommit,
                                     &revisionCatalog, pzResolvedBranch,
                                     &eMissing);
#if DOLTLITE_ENABLE_CHUNK_SOURCE
    if( rc==SQLITE_NOTFOUND && *pzResolvedBranch
     && !chunkStoreOriginSourceEnabled(pBt->pStore) ){
      bDeferredOpen = 1;
      rc = SQLITE_OK;
    }else if( rc==SQLITE_NOTFOUND
     && !chunkStoreOriginSourceEnabled(pBt->pStore)
     && (eMissing==OPEN_REVISION_MISSING_CHUNK
         || (eMissing==OPEN_REVISION_MISSING_HASH
             && doltliteStoreLacksRefCommit(pBt->pStore))) ){
      sqlite3_free(chunkStoreSourceTakeError(pBt->pStore, 0));
      sqlite3_free(chunkStoreTakeMissingChunkError(pBt->pStore));
      bDeferredRevision = 1;
      rc = SQLITE_OK;
    }
#endif
  }
  if( zBranchFromPath && rc!=SQLITE_OK ){
    int openRc;
    if( rc==SQLITE_NOTFOUND && eMissing!=OPEN_REVISION_MISSING_NONE ){
      rc = btreeOpenRevisionMissingError(db, pBt->pStore, zDef, eMissing);
    }else{
      rc = btreeApplyChunkSourceError(db, pBt->pStore, rc);
    }
    if( rc==SQLITE_CANTOPEN ){
      openRc = rc;
    }else if( rc==SQLITE_NOTFOUND ){
      openRc = SQLITE_CANTOPEN;
      sqlite3ErrorWithMsg(db, openRc,
                          "branch or revision \"%s\" not found", zDef);
    }else{
      openRc = rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM
             || rc==SQLITE_IOERR_CHUNK_SOURCE ? rc : SQLITE_ERROR;
      if( openRc==SQLITE_ERROR ){
        sqlite3ErrorWithMsg(db, openRc,
                            "unable to select branch \"%s\"", zDef);
      }
    }
    return openRc;
  }
  if( *pzResolvedBranch ){
    zDef = zBranchFromPath = *pzResolvedBranch;
    *pzBranchFromPath = zBranchFromPath;
  }
  if( pBt->pStore->openPending || bDeferredRevision ){
    memset(pState, 0, sizeof(*pState));
    bDeferredOpen = 1;
  }else if( zBranchFromPath && !*pzResolvedBranch ){
    memset(pState, 0, sizeof(*pState));
    pState->catalog = revisionCatalog;
    pState->stagedCatalog = revisionCatalog;
    pState->headCommit = branchCommit;
    p->isDetached = 1;
    rc = SQLITE_OK;
  }else{
    rc = btreeLoadBranchState(pBt->pStore, zDef, 1, pState);
    if( rc==SQLITE_OK ){
      CsWsSession *pPrior = chunkStoreUseWsSession(pBt->pStore,
          pBt->pStoreOwner ? &pBt->wsSession : 0);
      chunkStoreAdoptWorkingSetBasis(pBt->pStore, zDef);
      chunkStoreUseWsSession(pBt->pStore, pPrior);
    }
#if DOLTLITE_ENABLE_CHUNK_SOURCE
    if( rc==SQLITE_NOTFOUND
     && !chunkStoreOriginSourceEnabled(pBt->pStore) ){
      bDeferredOpen = 1;
      rc = SQLITE_OK;
    }
#endif
  }
  if( rc!=SQLITE_OK ){
    return btreeApplyChunkSourceError(db, pBt->pStore, rc);
  }
  if( !bDeferredOpen && !prollyHashIsEmpty(&pState->catalog) ){
    u8 *catData = 0;
    int nCatData = 0;
    rc = chunkStoreGet(pBt->pStore, &pState->catalog, &catData, &nCatData);
    if( rc==SQLITE_OK && catData ){
      rc = deserializeCatalogWithHash(p, catData, nCatData, &pState->catalog);
      sqlite3_free(catData);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      sqlite3_free(catData);
#if DOLTLITE_ENABLE_CHUNK_SOURCE
      if( rc==SQLITE_NOTFOUND && !p->isDetached
       && !chunkStoreOriginSourceEnabled(pBt->pStore) ){
        bDeferredOpen = 1;
        rc = SQLITE_OK;
      }
#endif
      if( rc==SQLITE_NOTFOUND && p->isDetached ){
        rc = btreeOpenRevisionMissingError(db, pBt->pStore, zDef,
                                           OPEN_REVISION_MISSING_CHUNK);
      }else if( rc!=SQLITE_OK ){
        rc = btreeApplyChunkSourceError(db, pBt->pStore, rc);
      }
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  if( bDeferredOpen ){
    btreeClearBranchState(pState);
  }else{
    p->headCommit = pState->headCommit;
    btreeApplyBranchStateToSession(p, pState, 0);
  }
  p->bDeferredOpen = bDeferredOpen;
  if( bDeferredOpen && db ) db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
  p->bDeferredDefaultBranch = pBt->pStore->openPending && !zBranchFromPath;
  p->bDeferredRevision = (pBt->pStore->openPending || bDeferredRevision)
                      && zBranchFromPath;
  return SQLITE_OK;
}

static int prollyBtreeOpenImpl(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  sqlite3 *db,
  Btree **ppBtree,
  int flags,
  int vfsFlags
){
  Btree *p = 0;
  BtShared *pBt = 0;
  BtreeBranchState state;
  BtreeOpenTarget target;
  int rc = SQLITE_OK;
  int hasMainBtree;
  u8 poisonAfterOpen = 0;
  char *zResolvedBranch = 0;
  int bStoreOpen = 0;
  int bCacheInit = 0;
  int bBtreeReady = 0;

  *ppBtree = 0;
  memset(&state, 0, sizeof(state));
  memset(&target, 0, sizeof(target));
  target.pVfs = pVfs;
  target.zFilename = zFilename;
  target.zOpenFilename = zFilename;
  target.vfsFlags = vfsFlags;
  hasMainBtree = db && db->nDb>0 && db->aDb[0].pBt!=0;

  rc = btreeResolveOpenTarget(db, flags, &target);
  if( rc!=SQLITE_OK ) goto open_err;

  if( target.useOrig ){
    chunkStoreProbedOpenClear(&target.probe);
    rc = btreeOpenOrig(&target, db, flags, hasMainBtree, ppBtree);
    if( rc!=SQLITE_OK ) goto open_err;
    releaseOpenStoreFilename(target.zStoreFilename, target.bStoreUri);
    sqlite3_free(target.zSharedFilename);
    return SQLITE_OK;
  }

  p = sqlite3_malloc(sizeof(Btree));
  if( !p ){
    rc = SQLITE_NOMEM;
    goto open_err;
  }
  memset(p, 0, sizeof(*p));

  pBt = sqlite3_malloc(sizeof(BtShared));
  if( !pBt ){
    rc = SQLITE_NOMEM;
    goto open_err;
  }
  memset(pBt, 0, sizeof(*pBt));
  pBt->pStore = &pBt->store;

  if( !target.zFilename || target.zFilename[0]=='\0' ){
    target.zFilename = ":memory:";
    target.zOpenFilename = target.zFilename;
  }

  rc = btreeOpenInitStoreAndShared(p, pBt, db, &target,
                                   &bStoreOpen, &bCacheInit, &poisonAfterOpen);
  if( rc!=SQLITE_OK ) goto open_err;

  rc = btreeOpenLoadInitialState(p, pBt, db, &target.zBranchFromPath,
                                 &zResolvedBranch, &state);
  if( rc!=SQLITE_OK ) goto open_err;

  if( p->cat.iNextTable<2 ) p->cat.iNextTable = 2;
  if( !addTable(p, 1, BTREE_INTKEY) ){
    rc = SQLITE_NOMEM;
    goto open_err;
  }

  p->db = db;
  p->pBt = pBt;
  p->pOps = &prollyBtreeOps;
  p->inTrans = TRANS_NONE;
  p->iBDataVersion = pBt->pPagerShim ? 0 : 1;
  p->iLoadedWorkingStateVersion = pBt->iWorkingStateVersion;
  p->nSeek = 0;
  bBtreeReady = 1;

  {
    const char *defBranch = target.zBranchFromPath ? target.zBranchFromPath :
      chunkStoreGetDefaultBranch(pBt->pStore);
    ProllyHash branchCommit;
    if( !defBranch ) defBranch = "main";
    if( zResolvedBranch ){ p->zBranch = zResolvedBranch; zResolvedBranch = 0; }
    else{
      size_t nBr = strlen(defBranch);
      if( (p->zBranch = (char*)sqlite3_malloc64((sqlite3_uint64)nBr + 1))!=0 ){
        memcpy(p->zBranch, defBranch, nBr + 1);
      }
    }
    if( p->zBranch==0 ){ rc = SQLITE_NOMEM; goto open_err; }

    if( prollyHashIsEmpty(&p->headCommit)
     && chunkStoreFindBranch(pBt->pStore, defBranch, &branchCommit)==SQLITE_OK ){
      memcpy(&p->headCommit, &branchCommit, sizeof(ProllyHash));
    }
  }

  if( !pBt->pStoreOwner ) pBt->pStore->corruptMidStream = poisonAfterOpen;
  if( hasMainBtree
   && !pBt->pStoreOwner
   && !p->isDetached
   && !pBt->pStore->openPending
   && !pBt->pStore->notADatabase
   && !pBt->pStore->corruptMidStream ){
    ProllyHash seedHash;
    int seeded = 0;
    rc = doltliteSeedStoreIfNeeded(db, pBt->pStore, p->zBranch,
                                    &seedHash, &seeded);
    if( rc!=SQLITE_OK ) goto open_err;
    if( seeded ) p->headCommit = seedHash;
  }

  *ppBtree = p;

  rc = hasMainBtree ? SQLITE_OK : registerDoltiteFunctions(db);
  if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
    *ppBtree = 0;
    goto open_err;
  }
  if( rc!=SQLITE_OK && chunkStoreOriginSourceEnabled(pBt->pStore) ){
    p->bDeferredRegister = 1;
    if( db ) db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
  }

  p->iLoadedRefreshGen = pBt->pStore->refreshGen;
  if( pBt->pStore->readOnly && !pBt->pStore->file.pFile
   && !pBt->pStore->isMemory && !pBt->pStore->isBuffer
   && !pBt->pStore->isSharedMemory && !target.useOriginSource
   && !target.zBranchFromPath ){
    rc = doltliteUriStoreFilename(pBt->pStore->file.zFilename,
                                  target.zFilename,
                                  &p->zPendingEngineFilename);
    if( rc!=SQLITE_OK ){
      *ppBtree = 0;
      goto open_err;
    }
    p->pendingEngineFlags = flags;
    p->pendingEngineVfsFlags = target.vfsFlags;
    if( db ) db->mDoltlitePending |= DOLTLITE_PEND_DEFERRED_WORK;
  }
  chunkStoreProbedOpenClear(&target.probe);
  releaseOpenStoreFilename(target.zStoreFilename, target.bStoreUri);
  sqlite3_free(target.zSharedFilename);
  return SQLITE_OK;

open_err:
  chunkStoreProbedOpenClear(&target.probe);
  btreeClearBranchState(&state);
  if( bBtreeReady ){
    sqlite3BtreeClose(p);
  }else{
    if( p ){
      btreeFreeCatalogTables(p);
      sqlite3_free(p->zRebaseOrigBranch);
      sqlite3_free(p->zRebaseReturnBranch);
    }
    if( pBt ){
      if( pBt->pPagerShim ) pagerShimDestroy(pBt->pPagerShim);
      if( bCacheInit ) prollyCacheFree(&pBt->cache);
      if( bStoreOpen ) btreeCloseStore(pBt);
      sqlite3_free(pBt);
    }
    sqlite3_free(p);
  }
  releaseOpenStoreFilename(target.zStoreFilename, target.bStoreUri);
  sqlite3_free(target.zSharedFilename);
  sqlite3_free(zResolvedBranch);
  return rc;
}

/* A chunk the store's own refs point to is gone: report corruption, not the
** store's internal "no such chunk" sentinel. */
int sqlite3BtreeOpen(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  sqlite3 *db,
  Btree **ppBtree,
  int flags,
  int vfsFlags
){
  int rc = prollyBtreeOpenImpl(pVfs, zFilename, db, ppBtree, flags, vfsFlags);
  if( rc==SQLITE_NOTFOUND ){
    if( db && db->errCode==SQLITE_NOTFOUND && db->pErr
     && sqlite3_value_type(db->pErr)==SQLITE_TEXT ){
      db->errCode = SQLITE_CORRUPT;
    }
    return SQLITE_CORRUPT;
  }
  return rc;
}

static void doltiteEngineFunc(
  sqlite3_context *context, int argc, sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  int iDb = 0;
  Btree *pBt;
  if( argc>1 ){
    sqlite3_result_error(context,
        "wrong number of arguments to function doltlite_engine()", -1);
    return;
  }
  if( argc==1 ){
    const char *zDb;
    if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
      sqlite3_result_null(context);
      return;
    }
    zDb = (const char*)sqlite3_value_text(argv[0]);
    if( !zDb ){ sqlite3_result_error_nomem(context); return; }
    if( memchr(zDb, 0, (size_t)sqlite3_value_bytes(argv[0])) ){
      sqlite3_result_null(context);
      return;
    }
    iDb = db ? sqlite3FindDbName(db, zDb) : -1;
    if( iDb<0 || iDb>=db->nDb ){ sqlite3_result_null(context); return; }
  }else if( !db || db->nDb<=0 ){
    sqlite3_result_text(context, "prolly", -1, SQLITE_STATIC);
    return;
  }
  pBt = db->aDb[iDb].pBt;
  sqlite3_result_text(context,
      (!pBt || sqlite3BtreeUsesOrig(pBt)) ? "orig" : "prolly",
      -1, SQLITE_STATIC);
}

void doltliteBtreeRegistrationDone(sqlite3 *db){
  Btree *p;
  if( !db || db->nDb<=0 ) return;
  p = db->aDb[0].pBt;
  if( p && sqlite3BtreeIsDoltliteFormat(p) ){
    p->bDeferredRegister = 0;
    doltliteBtreeSyncPresence(p);
  }
}
int doltliteBtreeCheckEmptyEngine(Btree *p){
  int useOrig = 0;
  int rc;
  if( !p || !p->zPendingEngineFilename || p->pOrigBtree
   || p->inTrans!=TRANS_NONE || p->pBt->pStore->file.pFile ) return SQLITE_OK;
  rc = doltliteProbeSqliteFile(p->pBt->pStore->file.pVfs,
                               p->zPendingEngineFilename,
                               SQLITE_OPEN_READONLY, 0, 0, &useOrig, 0);
  return rc==SQLITE_OK && useOrig ? SQLITE_SCHEMA : rc;
}
static int btreeAdoptSqliteEngine(Btree *p, int iDb){
  void *inner = 0;
  Schema *schema;
  int rc = origBtreeOpen(p->pBt->pStore->file.pVfs,
      p->zPendingEngineFilename,p->db,&inner,
      p->pendingEngineFlags,p->pendingEngineVfsFlags);
  if( rc!=SQLITE_OK ) return rc;
  origBtreeEnter(inner);
  schema = origBtreeSchema(inner,sizeof(Schema),sqlite3SchemaClear);
  origBtreeLeave(inner);
  if( !schema ){ origBtreeClose(inner); return SQLITE_NOMEM; }
  if( schema->file_format==0 ){
    sqlite3HashInit(&schema->tblHash);
    sqlite3HashInit(&schema->idxHash);
    sqlite3HashInit(&schema->trigHash);
    sqlite3HashInit(&schema->fkeyHash);
    schema->enc = SQLITE_UTF8;
  }
  doltliteBtreeReleasePresence(p);
  if( p->pSchema ) sqlite3SchemaClear(p->pSchema);
  p->pOrigBtree = inner;
  p->pOps = &origBtreeVtOps;
  p->db->aDb[iDb].pSchema = schema;
  sqlite3ExpirePreparedStatements(p->db,0);
  return SQLITE_OK;
}
int doltliteBtreeRunDeferredWork(sqlite3 *db){
  int i, rc = SQLITE_OK;
  Btree *pMain;
  if( !db || db->init.busy || db->nVdbeExec ) return SQLITE_OK;
  for(i=0; i<db->nDb; i++){
    Btree *p = db->aDb[i].pBt;
    if( db->nVdbeRead==0 ){
      rc = doltliteBtreeCheckEmptyEngine(p);
      if( rc==SQLITE_SCHEMA ){
        sqlite3BtreeLeaveAll(db);
        rc = btreeAdoptSqliteEngine(p,i);
        sqlite3BtreeEnterAll(db);
      }
      if( rc!=SQLITE_OK ) break;
    }
    if( p && sqlite3BtreeIsDeferred(p) ){
      rc = doltliteBtreeHydrateDeferred(p);
      if( rc!=SQLITE_OK ) break;
    }
  }
  pMain = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( rc==SQLITE_OK && pMain && sqlite3BtreeIsDoltliteFormat(pMain)
   && pMain->bDeferredRegister ){
    rc = doltliteRegister(db);
  }
  if( rc==SQLITE_OK ){
    int bStillPending = 0;
    for(i=0; i<db->nDb; i++){
      Btree *p = db->aDb[i].pBt;
      if( !p ) continue;
      if( sqlite3BtreeIsDeferred(p)
       || (p->zPendingEngineFilename && !p->pOrigBtree
           && !p->pBt->pStore->file.pFile) ){
        bStillPending = 1;
        break;
      }
    }
    if( !bStillPending && pMain && sqlite3BtreeIsDoltliteFormat(pMain)
     && pMain->bDeferredRegister ){
      bStillPending = 1;
    }
    if( !bStillPending ){
      db->mDoltlitePending &= (u8)~DOLTLITE_PEND_DEFERRED_WORK;
    }
  }
  if( rc!=SQLITE_OK ){
    char *zErr = doltliteTakeChunkSourceError(db, 0);
    if( zErr ){
      sqlite3ErrorWithMsg(db, rc, "%s", zErr);
      sqlite3_free(zErr);
      sqlite3_free(doltliteTakeMissingChunkError(db, SQLITE_OK));
    }else if( (zErr = doltliteTakeMissingChunkError(db, rc))!=0 ){
      sqlite3ErrorWithMsg(db, rc, "%s", zErr);
      sqlite3_free(zErr);
    }else{
      sqlite3Error(db, rc);
    }
  }
  return rc;
}
void doltliteRegisterEngineBuiltin(void){
  static FuncDef aEngineFunc[] = {
    { -1, SQLITE_FUNC_BUILTIN|SQLITE_UTF8|SQLITE_FUNC_UNSAFE, 0, 0,
      doltiteEngineFunc, 0, 0, 0, "doltlite_engine", {0} }
  };
  sqlite3InsertBuiltinFuncs(aEngineFunc, ArraySize(aEngineFunc));
}
static int registerDoltiteFunctions(sqlite3 *db){
  return doltliteRegister(db);
}
static int doltliteExtInit(
  sqlite3 *db, char **pzErrMsg, const sqlite3_api_routines *pApi
){
  int rc;
  (void)pzErrMsg; (void)pApi;
  rc = registerDoltiteFunctions(db);
  return (rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM) ? rc : SQLITE_OK;
}
int doltliteInstallAutoExt(void){
  return sqlite3_auto_extension((void(*)(void))doltliteExtInit);
}
#endif
