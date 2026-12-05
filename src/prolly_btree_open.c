#ifdef DOLTLITE_PROLLY

#include "prolly_btree_int.h"

static int registerDoltiteFunctions(sqlite3 *db);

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
  const char **pzBranch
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
      if( rc!=SQLITE_OK || exists ) return rc;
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
  sqlite3_vfs *pVfs,
  const char *zFilename,
  sqlite3_file **ppFile,
  char **pzDup,
  int *pbOpened
){
  int outFlags = 0;
  int rc;
  *ppFile = 0;
  *pzDup = 0;
  *pbOpened = 0;
  rc = chunkStoreCanonicalFilename(pVfs, zFilename, pzDup, 0);
  if( rc!=SQLITE_OK ) return rc;
  /* The handle stores zPath, not a copy; unixClose logs it on close. */
  rc = sqlite3OsOpenMalloc(pVfs, *pzDup, ppFile,
                           SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                           &outFlags);
  if( rc!=SQLITE_OK ){
    if( *ppFile ){
      sqlite3OsCloseFree(*ppFile);
      *ppFile = 0;
    }
    sqlite3_free(*pzDup);
    *pzDup = 0;
    return SQLITE_OK;
  }
  *pbOpened = 1;
  return SQLITE_OK;
}

/* Non-empty file: keep doltlite_engine from reinterpreting an existing db. */
static int doltliteFileHasContent(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pHasContent
){
  sqlite3_file *pFile = 0;
  int exists = 0;
  int bOpened = 0;
  i64 sz = 0;
  char *zDup = 0;
  int rc;

  *pHasContent = 0;
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_OK;
  }
  rc = sqlite3OsAccess(pVfs, zFilename, SQLITE_ACCESS_EXISTS, &exists);
  if( rc!=SQLITE_OK ) return rc;
  if( !exists ) return SQLITE_OK;

  rc = btreeOpenCanonicalReadonly(pVfs, zFilename, &pFile, &zDup, &bOpened);
  if( rc!=SQLITE_OK ) return rc;
  if( !bOpened ){
    *pHasContent = 1;  /* unreadable is not empty */
    return SQLITE_OK;
  }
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
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pbSqlite
){
  sqlite3_file *pFile = 0;
  char *zDup = 0;
  int bOpened = 0;
  int res = 0;
  int rc;

  *pbSqlite = 0;
  if( !chunkStoreHostFileIsZero(zFilename) ) return SQLITE_OK;
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_OK;
  }
  rc = btreeOpenCanonicalReadonly(pVfs, zFilename, &pFile, &zDup, &bOpened);
  if( rc!=SQLITE_OK ) return rc;
  if( bOpened ){
    rc = sqlite3OsCheckReservedLock(pFile, &res);
    sqlite3OsCloseFree(pFile);
    sqlite3_free(zDup);
  }
  if( rc==SQLITE_OK && res ){
    *pbSqlite = 1;
    return SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
  return doltliteSqliteSidecar(pVfs, zFilename, pbSqlite);
}

/* A crash mid-checkpoint can tear page 1 of a SQLite file while its WAL or
** hot journal still holds the page; stock recovers the file from there. */
static int doltliteTornSqliteFile(
  sqlite3_vfs *pVfs,
  const char *zFilename,
  int *pbSqlite
){
  u8 aHdr[CS_MANIFEST_MAGIC_OFF+4];
  int nRead = 0;
  int rc;

  *pbSqlite = 0;
  if( !pVfs ){
    pVfs = sqlite3_vfs_find(0);
    if( !pVfs ) return SQLITE_OK;
  }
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
  int rc = SQLITE_OK;
  int useOrig;
  int useOriginSource = 0;
  int hasMainBtree;
  u8 poisonAfterOpen = 0;
  char *zStoreFilename = 0;
  char *zSharedFilename = 0;
  char *zResolvedBranch = 0;
  const char *zBranchFromPath = 0;
  const char *zOpenFilename = zFilename;
  int bStoreUri = 0;
  int bProbeFile = 0;
  int bStoreOpen = 0;
  int bCacheInit = 0;
  int bBtreeReady = 0;

  *ppBtree = 0;
  memset(&state, 0, sizeof(state));
  hasMainBtree = db && db->nDb>0 && db->aDb[0].pBt!=0;

  useOrig = !zFilename || zFilename[0]=='\0'
   || (strcmp(zFilename, ":memory:")==0 && db->aDb[0].pBt!=0)
   || (flags & BTREE_SINGLE)
   || (vfsFlags & SQLITE_OPEN_TEMP_DB)
   /* VACUUM copies pages; the target must match the legacy source engine. */
   || (db && (db->mDbFlags & DBFLAG_VacuumOrig)!=0)
   /* sqlite3_deserialize reopening a stock image over memdb: the pager gets
   ** the bytes after this open, and its "x" name is not a ParseUri name. */
   || (db && db->init.reopenMemdb);
  /* doltlite_engine=sqlite selects stock for a new empty file (backup /
  ** VACUUM INTO). Ignored once the file has content. sqlite3_uri_parameter
  ** only works on ParseUri names (MAIN_DB / ATTACH); a plain C string is
  ** under-read. */
  if( !useOrig && (vfsFlags & SQLITE_OPEN_MAIN_DB)!=0 ){
    const char *zEngine = sqlite3_uri_parameter(zFilename, "doltlite_engine");
    useOriginSource = sqlite3_uri_boolean(zFilename, "lazy_origin", 0);
    if( sqlite3_uri_boolean(zFilename, "immutable", 0)
     && (vfsFlags & SQLITE_OPEN_MEMORY)==0
     && strcmp(zFilename, ":memory:")!=0
     && !sqlite3IsMemdb(pVfs) ){
      vfsFlags &= ~(SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE);
      vfsFlags |= SQLITE_OPEN_READONLY;
    }
    if( zEngine && sqlite3StrICmp(zEngine, "sqlite")==0 ){
      if( (vfsFlags & SQLITE_OPEN_MEMORY)!=0 || strcmp(zFilename, ":memory:")==0 ){
        useOrig = 1;
      }else{
        int hasContent = 1;
        rc = doltliteFileHasContent(pVfs, zFilename, &hasContent);
        if( rc!=SQLITE_OK ) return rc;
        if( !hasContent ) useOrig = 1;
      }
    }
  }
  /* Stock shares an in-memory database between connections that name it:
  ** mode=memory (or :memory:) under shared cache, or the memdb VFS with a
  ** leading slash. Route those onto the shared-memory VFS as an ordinary
  ** named file so every connection reads and writes the same store. */
  if( !useOrig && sqlite3IsMemdb(pVfs) && zFilename[0]!='/' ){
    /* A slash-less memdb name is private in stock too; keep it in the
    ** connection's own memory store. */
    pVfs = sqlite3_vfs_find(0);
    zOpenFilename = ":memory:";
    vfsFlags |= SQLITE_OPEN_MEMORY;
  }else if( !useOrig
   && (sqlite3IsMemdb(pVfs)
       || (((vfsFlags & SQLITE_OPEN_SHAREDCACHE)!=0
            || ((vfsFlags & SQLITE_OPEN_PRIVATECACHE)==0
                && sqlite3GlobalConfig.sharedCacheEnabled))
           && (vfsFlags & SQLITE_OPEN_URI)!=0
           && ((vfsFlags & SQLITE_OPEN_MEMORY)!=0
               || strcmp(zFilename, ":memory:")==0))) ){
    int n = sqlite3Strlen30(zFilename);
    int bSlash = zFilename[0]=='/';
    zSharedFilename = sqlite3_malloc(n + 3);
    if( !zSharedFilename ) return SQLITE_NOMEM;
    zSharedFilename[0] = '/';
    memcpy(zSharedFilename + (bSlash ? 0 : 1), zFilename, n);
    zSharedFilename[n + (bSlash ? 0 : 1)] = 0;
    zSharedFilename[n + (bSlash ? 0 : 1) + 1] = 0;
    pVfs = sqlite3DoltliteSharedMemVfs();
    rc = doltliteResolveOpenBranchPath(pVfs, zSharedFilename, &zStoreFilename,
                                       &zBranchFromPath);
    if( rc!=SQLITE_OK ) goto open_err;
    zOpenFilename = zStoreFilename ? zStoreFilename : zSharedFilename;
    /* mode=memory replaces the access mode; the store still needs to create. */
    vfsFlags &= ~SQLITE_OPEN_MEMORY;
    if( (vfsFlags & SQLITE_OPEN_READONLY)==0 ){
      vfsFlags |= SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
    }
  }else if( !useOrig ){
    rc = doltliteResolveOpenBranchPath(pVfs, zFilename, &zStoreFilename,
                                       &zBranchFromPath);
    if( rc!=SQLITE_OK ) return rc;
    if( zStoreFilename ) zOpenFilename = zStoreFilename;
    bProbeFile = 1;
  }
  if( !useOrig && zOpenFilename!=zFilename && (vfsFlags & SQLITE_OPEN_URI)!=0 ){
    char *zUri = 0;
    rc = doltliteUriStoreFilename(zOpenFilename, zFilename, &zUri);
    if( rc!=SQLITE_OK ) goto open_err;
    sqlite3_free(zStoreFilename);
    zOpenFilename = zStoreFilename = zUri;
    bStoreUri = 1;
  }
  if( bProbeFile ){
    rc = origBtreeIsSqliteFile(pVfs, zOpenFilename, &useOrig);
    if( rc==SQLITE_OK && !useOrig && !zStoreFilename ){
      rc = doltliteEmptyFileInSqliteCreation(pVfs, zOpenFilename, &useOrig);
    }
    if( rc==SQLITE_OK && !useOrig && !zStoreFilename ){
      rc = doltliteTornSqliteFile(pVfs, zOpenFilename, &useOrig);
    }
    if( useOrig && zStoreFilename ){
      useOrig = 0;
    }
    if( rc!=SQLITE_OK ) goto open_err;
  }
  if( useOrig ){
    p = sqlite3_malloc(sizeof(Btree));
    if( !p ){
      rc = SQLITE_NOMEM;
      goto open_err;
    }
    memset(p, 0, sizeof(*p));
    p->db = db;
    p->pOps = &origBtreeVtOps;
    rc = origBtreeOpen(pVfs, zFilename, db, &p->pOrigBtree, flags, vfsFlags);
    if( rc!=SQLITE_OK ) goto open_err;
    *ppBtree = p;  /* registerDoltiteFunctions reads db->aDb[0].pBt */
    bBtreeReady = 1;
    rc = hasMainBtree ? SQLITE_OK : registerDoltiteFunctions(db);
    if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
      *ppBtree = 0;
      goto open_err;
    }
    releaseOpenStoreFilename(zStoreFilename, bStoreUri);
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

  if( !zFilename || zFilename[0]=='\0' ){
    zFilename = ":memory:";
    zOpenFilename = zFilename;
  }

  if( !useOriginSource ){
    rc = btreeFindStoreOwner(db, pVfs, zOpenFilename, zBranchFromPath,
                             vfsFlags, &pBt->pStoreOwner);
  }
  if( rc==SQLITE_OK ){
    if( pBt->pStoreOwner ){
      pBt->pStore = pBt->pStoreOwner->pStore;
      pBt->pStoreOwner->nRef++;
      chunkStoreAttachWsSession(pBt->pStore, &pBt->wsSession);
    }else{
      rc = chunkStoreOpenDeferred(pBt->pStore, pVfs, zOpenFilename, vfsFlags);
    }
  }
  if( rc!=SQLITE_OK ) goto open_err;
  bStoreOpen = 1;
  if( useOriginSource ){
    rc = doltliteOriginSourceEnable(pBt->pStore, db, 0);
    if( rc!=SQLITE_OK ) goto open_err;
  }
  /* Serve the recovered prefix to open-time catalog reads, then re-arm. */
  if( pBt->pStoreOwner ){
    rc = prollyCacheInit(&pBt->cache, PROLLY_DEFAULT_CACHE_BYTES);
  }else{
    poisonAfterOpen = pBt->pStore->corruptMidStream;
    pBt->pStore->corruptMidStream = 0;
    rc = prollyCacheInit(&pBt->cache, PROLLY_DEFAULT_CACHE_BYTES
        - csIndexCacheSetBudget(pBt->pStore,
              csIndexCacheBudgetFor(pBt->pStore, PROLLY_DEFAULT_CACHE_BYTES)));
  }
  if( rc!=SQLITE_OK ) goto open_err;
  bCacheInit = 1;

  pBt->pPagerShim = pagerShimCreate(pVfs, zOpenFilename, chunkFileGetHandle(&pBt->pStore->file));
  if( !pBt->pPagerShim ){
    rc = SQLITE_NOMEM;
    goto open_err;
  }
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

  {
    ProllyHash branchCommit;
    ProllyHash revisionCatalog;
    u8 bDeferredOpen = 0;
    u8 bDeferredRevision = 0;
    int eMissing = OPEN_REVISION_MISSING_NONE;
    const char *zDef = zBranchFromPath ? zBranchFromPath :
      chunkStoreGetDefaultBranch(pBt->pStore);
    if( !zDef ) zDef = "main";
    memset(&branchCommit, 0, sizeof(branchCommit));
    memset(&revisionCatalog, 0, sizeof(revisionCatalog));
    if( zBranchFromPath && !pBt->pStore->openPending ){
      rc = doltliteResolveOpenRevision(pBt->pStore, zDef, &branchCommit,
                                       &revisionCatalog, &zResolvedBranch,
                                       &eMissing);
#if DOLTLITE_ENABLE_CHUNK_SOURCE
      if( rc==SQLITE_NOTFOUND && zResolvedBranch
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
      rc = openRc;
      goto open_err;
    }
    if( zResolvedBranch ) zDef = zBranchFromPath = zResolvedBranch;
    if( pBt->pStore->openPending || bDeferredRevision ){
      memset(&state, 0, sizeof(state));
      bDeferredOpen = 1;
    }else if( zBranchFromPath && !zResolvedBranch ){
      memset(&state, 0, sizeof(state));
      state.catalog = revisionCatalog;
      state.stagedCatalog = revisionCatalog;
      state.headCommit = branchCommit;
      p->isDetached = 1;
      rc = SQLITE_OK;
    }else{
      rc = btreeLoadBranchState(pBt->pStore, zDef, 1, &state);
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
      rc = btreeApplyChunkSourceError(db, pBt->pStore, rc);
      goto open_err;
    }
    if( !bDeferredOpen && !prollyHashIsEmpty(&state.catalog) ){
      u8 *catData = 0;
      int nCatData = 0;
      rc = chunkStoreGet(pBt->pStore, &state.catalog, &catData, &nCatData);
      if( rc==SQLITE_OK && catData ){
        rc = deserializeCatalog(p, catData, nCatData);
        sqlite3_free(catData);
        if( rc!=SQLITE_OK ) goto open_err;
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
        if( rc!=SQLITE_OK ) goto open_err;
      }
    }

    if( bDeferredOpen ){
      btreeClearBranchState(&state);
    }else{
      p->headCommit = state.headCommit;
      btreeApplyBranchStateToSession(p, &state, 0);
    }
    p->bDeferredOpen = bDeferredOpen;
    p->bDeferredDefaultBranch = pBt->pStore->openPending && !zBranchFromPath;
    p->bDeferredRevision = (pBt->pStore->openPending || bDeferredRevision)
                        && zBranchFromPath;
  }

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
    const char *defBranch = zBranchFromPath ? zBranchFromPath :
      chunkStoreGetDefaultBranch(pBt->pStore);
    ProllyHash branchCommit;
    if( !defBranch ) defBranch = "main";
    p->zBranch = zResolvedBranch ? zResolvedBranch :
      sqlite3_mprintf("%s", defBranch);
    zResolvedBranch = 0;
    if( p->zBranch==0 ){
      rc = SQLITE_NOMEM;
      goto open_err;
    }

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
  }

  p->iLoadedRefreshGen = pBt->pStore->refreshGen;
  if( pBt->pStore->readOnly && !pBt->pStore->file.pFile
   && !pBt->pStore->isMemory && !pBt->pStore->isBuffer
   && !pBt->pStore->isSharedMemory && !useOriginSource && !zBranchFromPath ){
    rc = doltliteUriStoreFilename(pBt->pStore->file.zFilename, zFilename,
                                    &p->zPendingEngineFilename);
    if( rc!=SQLITE_OK ){
      *ppBtree = 0;
      goto open_err;
    }
    p->pendingEngineFlags = flags;
    p->pendingEngineVfsFlags = vfsFlags;
  }
  releaseOpenStoreFilename(zStoreFilename, bStoreUri);
  sqlite3_free(zSharedFilename);
  return SQLITE_OK;

open_err:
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
  releaseOpenStoreFilename(zStoreFilename, bStoreUri);
  sqlite3_free(zSharedFilename);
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
  return rc==SQLITE_NOTFOUND ? SQLITE_CORRUPT : rc;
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
  rc = origBtreeIsSqliteFile(p->pBt->pStore->file.pVfs,
                              p->zPendingEngineFilename, &useOrig);
  if( rc==SQLITE_OK && !useOrig ){
    rc = doltliteEmptyFileInSqliteCreation(p->pBt->pStore->file.pVfs,
                                            p->zPendingEngineFilename, &useOrig);
  }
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
static int registerDoltiteFunctions(sqlite3 *db){
  int rc = sqlite3_create_function(db, "doltlite_engine", -1, SQLITE_UTF8, 0,
                                   doltiteEngineFunc, 0, 0);
  if( rc!=SQLITE_OK ) return rc;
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
