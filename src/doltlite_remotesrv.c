
#ifdef DOLTLITE_PROLLY

#include "doltlite_remotesrv_int.h"

#include <string.h>
#include <stdio.h>
#include <stdlib.h>

#ifndef DOLTLITE_HAVE_AUTH

int doltliteServerPort(DoltliteServer *s){ (void)s; return 0; }
#else
#ifndef _WIN32
#include <sys/stat.h>
#endif

#define SERVER_PENDING_MAX 64
#define SERVER_LISTEN_BACKLOG 128
#define SERVER_HEADER_TIMEOUT_MS 2000
#define SERVER_DB_CACHE_MAX 32
/* A push asks about every child of each node it sends, and those hashes
** land on index pages at random. The cache grows only as far as a store's
** index needs, and every cached store holds one. */
#define SERVER_INDEX_CACHE_BYTES ((i64)16*1024*1024)
#define SERVER_HOOK_TIMEOUT_MS 10000

#define SERVER_BODY_BUFFER_MAX   (MAX_REQUEST_BYTES * SERVER_WORKERS)
#define SERVER_RESP_BUFFER_MAX   MAX_RESPONSE_BYTES

REMOTESRV_TLS DoltliteServer *remotesrvCurrent;

static void remoteDbHandleCloseStore(DoltliteServer *pSrv, RemoteDbHandle *h){
  if( h->bOpen ){
    chunkStoreClose(&h->store);
    memset(&h->store, 0, sizeof(h->store));
    h->bOpen = 0;
    h->bWritable = 0;
  }
#ifndef _WIN32
  if( pSrv ){
    pthread_mutex_lock(&pSrv->mutex);
    h->hasIno = 0;
    pthread_mutex_unlock(&pSrv->mutex);
  }else{
    h->hasIno = 0;
  }
#else
  (void)pSrv;
#endif
}

static int remoteDbHandleOpenStore(
  DoltliteServer *pSrv,
  RemoteDbHandle *h,
  const char *zPath,
  int bWritable,
  int bCreate
){
  sqlite3_vfs *pVfs = sqlite3_vfs_find(0);
  int flags;
  int rc;

  if( !pVfs ) return SQLITE_ERROR;
  flags = bWritable
        ? (SQLITE_OPEN_READWRITE
           | (bCreate ? SQLITE_OPEN_CREATE : 0)
           | SQLITE_OPEN_MAIN_DB)
        : (SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB);
  memset(&h->store, 0, sizeof(h->store));
  rc = chunkStoreOpen(&h->store, pVfs, zPath, flags);
  if( rc==SQLITE_OK ){
    csIndexCacheSetBudget(&h->store,
        csIndexCacheBudgetFor(&h->store, SERVER_INDEX_CACHE_BYTES));
    h->bOpen = 1;
    h->bWritable = bWritable ? 1 : 0;
#ifndef _WIN32
    {
      struct stat st;
      int hasIno = (stat(zPath, &st)==0);
      pthread_mutex_lock(&pSrv->mutex);
      if( hasIno ){
        h->dev = st.st_dev;
        h->ino = st.st_ino;
        h->hasIno = 1;
      }else{
        h->hasIno = 0;
      }
      pthread_mutex_unlock(&pSrv->mutex);
    }
#else
    (void)pSrv;
#endif
  }
  return rc;
}

static void remoteDbHandleFree(RemoteDbHandle *h){
  if( !h ) return;
  remoteDbHandleCloseStore(0, h);
  if( h->muInit ){
    pthread_mutex_destroy(&h->mu);
    h->muInit = 0;
  }
  sqlite3_free(h->zPath);
  sqlite3_free(h);
}

static void remoteDbCacheClear(DoltliteServer *pSrv){
  RemoteDbHandle *h = pSrv->pDbCache;
  pSrv->pDbCache = 0;
  pSrv->nDbCache = 0;
  while( h ){
    RemoteDbHandle *pNext = h->pNext;
    remoteDbHandleFree(h);
    h = pNext;
  }
}

/* Evict one idle handle; skip busy DBs via non-blocking locks. */
static void remoteDbCacheEvictOne(DoltliteServer *pSrv){
  RemoteDbHandle *h;
  RemoteDbHandle *pPrev = 0;
  RemoteDbHandle *pBestPrev = 0;
  RemoteDbHandle *pBest = 0;
  i64 bestAge = 0;

  for(h=pSrv->pDbCache; h; pPrev=h, h=h->pNext){
    if( h->nReservations>0 ) continue;
    if( pthread_mutex_trylock(&h->mu)!=0 ) continue;
    if( !pBest || h->lastUseMs < bestAge ){
      if( pBest ) pthread_mutex_unlock(&pBest->mu);
      pBest = h;
      pBestPrev = pPrev;
      bestAge = h->lastUseMs;
    }else{
      pthread_mutex_unlock(&h->mu);
    }
  }
  if( !pBest ) return;
  if( pBestPrev ) pBestPrev->pNext = pBest->pNext;
  else pSrv->pDbCache = pBest->pNext;
  pSrv->nDbCache--;
  pthread_mutex_unlock(&pBest->mu);
  remoteDbHandleFree(pBest);
}

/* Look up or create a handle; *ppOut is locked. Caller remoteDbRelease. */
int remoteDbAcquire(
  DoltliteServer *pSrv,
  const char *zPath,
  int bWritable,
  int bCreate,
  RemoteDbHandle **ppOut
){
  RemoteDbHandle *h = 0;
  int rc;
#ifndef _WIN32
  struct stat st;
  int hasIno = (stat(zPath, &st)==0);
#endif

  *ppOut = 0;
  pthread_mutex_lock(&pSrv->mutex);
  for(h=pSrv->pDbCache; h; h=h->pNext){
    if( strcmp(h->zPath, zPath)==0 ) break;
    if( pSrv->bCaseInsensitive && sqlite3_stricmp(h->zPath, zPath)==0 ) break;
#ifndef _WIN32
    if( hasIno && h->hasIno && h->dev==st.st_dev && h->ino==st.st_ino ) break;
#endif
  }
  if( h && h->nReservations==0 && pSrv->bCaseInsensitive
   && strcmp(h->zPath, zPath)!=0 && sqlite3_stricmp(h->zPath, zPath)==0 ){
    char *zNewPath = sqlite3_mprintf("%s", zPath);
    if( zNewPath ){
      sqlite3_free(h->zPath);
      h->zPath = zNewPath;
    }
  }
  if( !h ){
    while( pSrv->nDbCache >= SERVER_DB_CACHE_MAX ){
      int nBefore = pSrv->nDbCache;
      remoteDbCacheEvictOne(pSrv);
      if( pSrv->nDbCache >= nBefore ) break;
    }
    h = (RemoteDbHandle*)sqlite3_malloc(sizeof(*h));
    if( !h ){
      pthread_mutex_unlock(&pSrv->mutex);
      return SQLITE_NOMEM;
    }
    memset(h, 0, sizeof(*h));
    h->zPath = sqlite3_mprintf("%s", zPath);
    if( !h->zPath || pthread_mutex_init(&h->mu, 0)!=0 ){
      sqlite3_free(h->zPath);
      sqlite3_free(h);
      pthread_mutex_unlock(&pSrv->mutex);
      return SQLITE_NOMEM;
    }
#ifndef _WIN32
    if( hasIno ){
      h->dev = st.st_dev;
      h->ino = st.st_ino;
      h->hasIno = 1;
    }
#endif
    h->muInit = 1;
    h->pNext = pSrv->pDbCache;
    pSrv->pDbCache = h;
    pSrv->nDbCache++;
  }
  h->nReservations++;
  pthread_mutex_unlock(&pSrv->mutex);

  pthread_mutex_lock(&h->mu);
  h->lastUseMs = doltliteMonotonicMs();

  /* Drop any leftover staging from a failed prior request before refresh. */
  if( h->bOpen
   && (h->store.staging.nPending>0 || h->store.staging.nRecentUncommitted>0) ){
    chunkStoreRollback(&h->store);
  }

  if( h->bOpen && bWritable && !h->bWritable ){
    remoteDbHandleCloseStore(pSrv, h);
  }

  if( !h->bOpen ){
    rc = remoteDbHandleOpenStore(pSrv, h, h->zPath, bWritable, bCreate);
    if( rc!=SQLITE_OK ) goto acquire_error;
  }else if( bWritable ){
    rc = remoteSrvLockAndForceRefresh(&h->store);
    if( rc==SQLITE_OK ){
      chunkStoreUnlock(&h->store);
    }else if( h->store.movedReadOnly ){
      remoteDbHandleCloseStore(pSrv, h);
      rc = remoteDbHandleOpenStore(pSrv, h, h->zPath, bWritable, bCreate);
      if( rc!=SQLITE_OK ) goto acquire_error;
    }else{
      goto acquire_error;
    }
  }else{
    int changed = 0;
    rc = chunkStoreRefreshIfChanged(&h->store, &changed);
    if( rc!=SQLITE_OK || h->store.movedReadOnly ){
      remoteDbHandleCloseStore(pSrv, h);
      rc = remoteDbHandleOpenStore(pSrv, h, h->zPath, bWritable, bCreate);
      if( rc!=SQLITE_OK ) goto acquire_error;
    }
  }

  *ppOut = h;
  return SQLITE_OK;

acquire_error:
#if SQLITE_OS_WIN
  remoteDbHandleCloseStore(pSrv, h);
#endif
  pthread_mutex_unlock(&h->mu);
  pthread_mutex_lock(&pSrv->mutex);
  h->nReservations--;
  pthread_mutex_unlock(&pSrv->mutex);
  return rc;
}

void remoteDbRelease(DoltliteServer *pSrv, RemoteDbHandle *h){
  if( !h ) return;
  if( h->bOpen
   && (h->store.staging.nPending>0 || h->store.staging.nRecentUncommitted>0) ){
    chunkStoreRollback(&h->store);
  }
#if SQLITE_OS_WIN
  /* An idle open handle prevents a Windows peer from replacing the file. */
  remoteDbHandleCloseStore(pSrv, h);
#endif
  pthread_mutex_unlock(&h->mu);
  pthread_mutex_lock(&pSrv->mutex);
  h->nReservations--;
  pthread_mutex_unlock(&pSrv->mutex);
}

static void serverCleanup(DoltliteServer *pSrv);

static void *serverWorkerEntry(void *pArg){
  DoltliteWorkerArg *pWorker = (DoltliteWorkerArg*)pArg;
  DoltliteServer *pSrv = pWorker->pSrv;

  for(;;){
    DoltliteConn *conn;
    struct ServerJob job;

    pthread_mutex_lock(&pSrv->mutex);
    while( pSrv->nQueue==0 && pSrv->running ){
      pthread_cond_wait(&pSrv->workReady, &pSrv->mutex);
    }
    if( pSrv->nQueue==0 ){
      pthread_mutex_unlock(&pSrv->mutex);
      break;
    }
    job = pSrv->queue[pSrv->queueHead];
    pSrv->queueHead = (pSrv->queueHead + 1) % SERVER_QUEUE_SIZE;
    pSrv->nQueue--;
    pSrv->activeFd[pWorker->index] = job.fd;
    pthread_mutex_unlock(&pSrv->mutex);

    conn = job.conn ? job.conn : doltliteConnFromFd(job.fd);
    if( conn ){
      remotesrvCurrent = pSrv;
      handleRequest(pSrv, conn, job.zPrefix, job.nPrefix, job.nHeader,
                    job.pBody, job.nBody, job.requestStatus);
      remotesrvCurrent = 0;
    }
    sqlite3_free(job.zPrefix);
    sqlite3_free(job.pBody);

    pthread_mutex_lock(&pSrv->mutex);
    pSrv->nBodyAlloc -= job.nBodyAlloc;
    pSrv->activeFd[pWorker->index] = -1;
    pthread_mutex_unlock(&pSrv->mutex);

    if( conn ){
      doltliteConnClose(conn);
    }
  }
  return 0;
}

static int serverStartWorkers(DoltliteServer *pSrv){
  int i;
  for(i=0; i<SERVER_WORKERS; i++){
    pSrv->workerArgs[i].pSrv = pSrv;
    pSrv->workerArgs[i].index = i;
    if( pthread_create(&pSrv->workers[i], 0, serverWorkerEntry,
                       &pSrv->workerArgs[i])!=0 ){
      pthread_mutex_lock(&pSrv->mutex);
      pSrv->running = 0;
      pthread_cond_broadcast(&pSrv->workReady);
      pthread_mutex_unlock(&pSrv->mutex);
      while( pSrv->nWorkers>0 ){
        pthread_join(pSrv->workers[--pSrv->nWorkers], 0);
      }
      return SQLITE_ERROR;
    }
    pSrv->nWorkers++;
  }
  return SQLITE_OK;
}

static void serverRequestStop(DoltliteServer *pSrv){
  int i;
  pthread_mutex_lock(&pSrv->mutex);
  pSrv->running = 0;
  while( pSrv->nQueue>0 ){
    struct ServerJob job;
    job = pSrv->queue[pSrv->queueHead];
    pSrv->queueHead = (pSrv->queueHead + 1) % SERVER_QUEUE_SIZE;
    pSrv->nQueue--;
    if( job.fd>=0 ) doltliteShutdownSocket(job.fd);
    if( job.conn ) doltliteConnClose(job.conn);
    else if( job.fd>=0 ) doltliteCloseSocket(job.fd);
    sqlite3_free(job.zPrefix);
    sqlite3_free(job.pBody);
    pSrv->nBodyAlloc -= job.nBodyAlloc;
  }
  /* shutdown() wakes blocking I/O without descriptor reuse. */
  for(i=0; i<pSrv->nWorkers; i++){
    if( pSrv->activeFd[i]>=0 ){
      doltliteShutdownSocket(pSrv->activeFd[i]);
    }
  }
  pthread_cond_broadcast(&pSrv->workReady);
  pthread_mutex_unlock(&pSrv->mutex);
}

static void serverJoinWorkers(DoltliteServer *pSrv){
  int i;
  for(i=0; i<pSrv->nWorkers; i++){
    pthread_join(pSrv->workers[i], 0);
  }
  pSrv->nWorkers = 0;
}

static int serverIsRunning(DoltliteServer *pSrv){
  int running;
  pthread_mutex_lock(&pSrv->mutex);
  running = pSrv->running;
  pthread_mutex_unlock(&pSrv->mutex);
  return running;
}

static char *dupStr(const char *z){
  int n;
  char *s;
  if( !z ) return 0;
  n = (int)strlen(z);
  s = sqlite3_malloc(n + 1);
  if( s ) memcpy(s, z, n + 1);
  return s;
}

static int remoteSrvIsDirectory(const char *zDir){
#ifdef _WIN32
  int nWide = MultiByteToWideChar(CP_UTF8, 0, zDir, -1, 0, 0);
  WCHAR *wPath;
  DWORD attrs;
  int i;
  if( nWide<=0 ){
    attrs = GetFileAttributesA(zDir);
    return attrs != INVALID_FILE_ATTRIBUTES
        && (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0;
  }
  wPath = sqlite3_malloc64((sqlite3_uint64)nWide * sizeof(WCHAR));
  if( !wPath ) return 0;
  MultiByteToWideChar(CP_UTF8, 0, zDir, -1, wPath, nWide);
  for(i=0; i<nWide; i++){
    if( wPath[i]==L'/' ) wPath[i] = L'\\';
  }
  attrs = GetFileAttributesW(wPath);
  if( attrs==INVALID_FILE_ATTRIBUTES
   && !(wPath[0]==L'\\' && wPath[1]==L'\\' && wPath[2]==L'?' && wPath[3]==L'\\') ){
    if( wPath[0] && wPath[1]==L':' && wPath[2]==L'\\' ){
      WCHAR *wExt = sqlite3_malloc64(((sqlite3_uint64)nWide + 4) * sizeof(WCHAR));
      if( wExt ){
        wExt[0] = L'\\'; wExt[1] = L'\\'; wExt[2] = L'?'; wExt[3] = L'\\';
        memcpy(wExt + 4, wPath, (size_t)nWide * sizeof(WCHAR));
        attrs = GetFileAttributesW(wExt);
        sqlite3_free(wExt);
      }
    }else if( wPath[0]==L'\\' && wPath[1]==L'\\' && wPath[2] ){
      WCHAR *wExt = sqlite3_malloc64(((sqlite3_uint64)nWide + 6) * sizeof(WCHAR));
      if( wExt ){
        memcpy(wExt, L"\\\\?\\UNC\\", 8 * sizeof(WCHAR));
        memcpy(wExt + 8, wPath + 2, (size_t)(nWide - 2) * sizeof(WCHAR));
        attrs = GetFileAttributesW(wExt);
        sqlite3_free(wExt);
      }
    }
  }
  sqlite3_free(wPath);
  return attrs != INVALID_FILE_ATTRIBUTES
      && (attrs & FILE_ATTRIBUTE_DIRECTORY) != 0;
#else
  struct stat st;
  return stat(zDir, &st)==0 && S_ISDIR(st.st_mode);
#endif
}

static int serverInit(DoltliteServer *pSrv, const DoltliteServeOpts *o){
  struct sockaddr_in addr;
  socklen_t addrLen;
  struct in_addr bindIn;
  int opt = 1;
  int i;
  int rc = SQLITE_ERROR;
  const char *zBindAddr;
  int hasCert;
  int hasKey;

  memset(pSrv, 0, sizeof(*pSrv));
  pSrv->listenFd = -1;
  if( !o || !o->zDir || !o->zDir[0] ) return SQLITE_ERROR;
  if( o->port < 0 || o->port > 65535 ) return SQLITE_ERROR;
  if( !remoteSrvIsDirectory(o->zDir) ) return SQLITE_ERROR;
  if( (!o->authKeysDir || !o->authKeysDir[0])
   && (o->audience && o->audience[0]) ){
    return SQLITE_ERROR;
  }

  zBindAddr = o->zBindAddr;
  hasCert = (o->certFile!=0 && o->certFile[0]!='\0');
  hasKey = (o->keyFile!=0 && o->keyFile[0]!='\0');
#ifdef _WIN32
  pSrv->bCaseInsensitive = 1;
#elif defined(__APPLE__)
  pSrv->bCaseInsensitive = (pathconf(o->zDir, _PC_CASE_SENSITIVE)==0);
#endif
  pSrv->timeoutMs = o->timeoutMs>0 ? o->timeoutMs
                                   : SERVER_DEFAULT_TIMEOUT_MS;
  pSrv->nRespBufferMax = SERVER_RESP_BUFFER_MAX;
  {
    const char *zEnv = getenv("DOLTLITE_REMOTESRV_RESP_BUFFER_MAX");
    uint64_t nVal = 0;
    if( zEnv && zEnv[0]
     && doltliteParseDecimal(zEnv, zEnv + strlen(zEnv),
                             (uint64_t)SERVER_RESP_BUFFER_MAX, &nVal)
          == DOLTLITE_DECIMAL_OK
     && nVal > 0 ){
      pSrv->nRespBufferMax = (i64)nVal;
    }
  }
  for(i=0; i<SERVER_WORKERS; i++) pSrv->activeFd[i] = -1;
  if( pthread_mutex_init(&pSrv->mutex, 0)!=0 ) return SQLITE_ERROR;
  pSrv->mutexInit = 1;
  if( pthread_cond_init(&pSrv->workReady, 0)!=0 ) goto fail;
  pSrv->condInit = 1;
  pSrv->aPending = sqlite3_malloc(sizeof(PendingConn) * SERVER_PENDING_MAX);
  if( !pSrv->aPending ){ rc = SQLITE_NOMEM; goto fail; }
  for(i=0; i<SERVER_PENDING_MAX; i++) pSrv->aPending[i].fd = -1;

  if( zBindAddr==0 || zBindAddr[0]=='\0' ){
    zBindAddr = "127.0.0.1";
  }
  if( inet_pton(AF_INET, zBindAddr, &bindIn)!=1 ) goto fail;

  pSrv->zDir = dupStr(o->zDir);
  if( !pSrv->zDir ){ rc = SQLITE_NOMEM; goto fail; }

  if( o->authKeysDir && o->authKeysDir[0] ){
    if( !o->audience || !o->audience[0] ) goto fail;
    if( doltliteCredsValidateAuthDir(o->authKeysDir)!=0 ) goto fail;
    pSrv->authKeysDir = dupStr(o->authKeysDir);
    if( !pSrv->authKeysDir ){ rc = SQLITE_NOMEM; goto fail; }
  }
  if( o->audience && o->audience[0] ){
    pSrv->audience = dupStr(o->audience);
    if( !pSrv->audience ){ rc = SQLITE_NOMEM; goto fail; }
  }
  if( hasCert != hasKey ) goto fail;
  if( hasCert ){
    pSrv->tls = doltliteTlsServerNew(o->certFile, o->keyFile);
    if( !pSrv->tls ) goto fail;
  }

  /* Loopback is 127/8, not just 127.0.0.1. Warn TLS and auth separately;
  ** unauthenticated writes open the store READWRITE|CREATE. */
  if( (ntohl(bindIn.s_addr) >> 24) != 127 ){
    if( pSrv->tls==0 ){
      fprintf(stderr,
        "WARNING: doltlite-remotesrv bound to %s without TLS — traffic is "
        "unencrypted. Use --cert/--key, or only do this on trusted networks "
        "or behind a reverse proxy.\n",
        zBindAddr);
    }
    if( pSrv->authKeysDir==0 ){
      fprintf(stderr,
        "WARNING: doltlite-remotesrv bound to %s without authentication — "
        "anyone who can reach it may read these databases and push to them. "
        "Use --auth-keys DIR, or bind 127.0.0.1 to stay local.\n",
        zBindAddr);
    }
  }

  if( doltliteNetInit()!=0 ) goto fail;
  pSrv->listenFd = (int)socket(AF_INET, SOCK_STREAM, 0);
  if( pSrv->listenFd < 0 ) goto fail;

  setsockopt(pSrv->listenFd, SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));

  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr = bindIn;
  addr.sin_port = htons((u16)o->port);

  if( bind(pSrv->listenFd, (struct sockaddr*)&addr, sizeof(addr)) < 0 ) goto fail;
  if( listen(pSrv->listenFd, SERVER_LISTEN_BACKLOG) < 0 ) goto fail;
  if( doltliteSocketSetBlocking(pSrv->listenFd, 0)!=0 ) goto fail;

  addrLen = sizeof(addr);
  if( getsockname(pSrv->listenFd, (struct sockaddr*)&addr, &addrLen)==0 ){
    pSrv->port = ntohs(addr.sin_port);
  }else{
    pSrv->port = o->port;
  }

  pSrv->running = 1;
  if( serverStartWorkers(pSrv)!=SQLITE_OK ) goto fail;
  return SQLITE_OK;

fail:
  serverCleanup(pSrv);
  return rc;
}

static int serverHeaderBudget(const DoltliteServer *pSrv){
  if( pSrv->timeoutMs < SERVER_HEADER_TIMEOUT_MS ) return pSrv->timeoutMs;
  return SERVER_HEADER_TIMEOUT_MS;
}

static i64 pendingBudget(const DoltliteServer *pSrv, const PendingConn *p){
  i64 budget;
  if( p->bHandshake ) return pSrv->timeoutMs;
  if( p->nHeader ){
    budget = serverHeaderBudget(pSrv) + (i64)p->nBody * 1000 / SERVER_BODY_MIN_RATE;
    return budget<pSrv->timeoutMs ? budget : pSrv->timeoutMs;
  }
  return serverHeaderBudget(pSrv);
}

static void pendingClose(DoltliteServer *pSrv, PendingConn *p){
  if( p->conn ){
    doltliteConnClose(p->conn);
    p->conn = 0;
    p->fd = -1;
  }else if( p->fd>=0 ){
    doltliteCloseSocket(p->fd);
    p->fd = -1;
  }
  p->nBuf = 0;
  p->bHandshake = 0;
  p->bWantWrite = 0;
  sqlite3_free(p->pBody);
  p->pBody = 0;
  pthread_mutex_lock(&pSrv->mutex);
  pSrv->nBodyAlloc -= p->nBodyAlloc;
  pthread_mutex_unlock(&pSrv->mutex);
  p->nBodyAlloc = 0;
}

static int pendingAppendBody(DoltliteServer *pSrv, PendingConn *p,
                             const u8 *aData, int nData){
  i64 need = (i64)p->nBody + nData;
  i64 nAlloc = p->nBodyAlloc;
  int rc;

  if( need>nAlloc ){
    if( nAlloc==0 ) nAlloc = 4096;
    while( nAlloc<need ) nAlloc *= 2;
    pthread_mutex_lock(&pSrv->mutex);
    if( nAlloc-p->nBodyAlloc > SERVER_BODY_BUFFER_MAX-pSrv->nBodyAlloc ){
      pthread_mutex_unlock(&pSrv->mutex);
      return SQLITE_NOMEM;
    }
    pSrv->nBodyAlloc += nAlloc-p->nBodyAlloc;
    pthread_mutex_unlock(&pSrv->mutex);
    rc = remoteSrvGrowRespBuf(0, &p->pBody, &p->nBodyAlloc, nAlloc);
    if( rc!=SQLITE_OK ){
      pthread_mutex_lock(&pSrv->mutex);
      pSrv->nBodyAlloc -= nAlloc-p->nBodyAlloc;
      pthread_mutex_unlock(&pSrv->mutex);
      return rc;
    }
  }
  if( nData>0 ) memcpy(p->pBody+p->nBody, aData, (size_t)nData);
  p->nBody += nData;
  return SQLITE_OK;
}

static int enqueueJob(
  DoltliteServer *pSrv,
  int fd,
  DoltliteConn *conn,
  char *zPrefix,
  int nPrefix,
  int nHeader,
  u8 *pBody,
  int nBody,
  i64 nBodyAlloc,
  int requestStatus
){
  int idx;
  struct ServerJob *job;

  pthread_mutex_lock(&pSrv->mutex);
  if( !pSrv->running || pSrv->nQueue==SERVER_QUEUE_SIZE ){
    pSrv->nBodyAlloc -= nBodyAlloc;
    pthread_mutex_unlock(&pSrv->mutex);
    sqlite3_free(zPrefix);
    sqlite3_free(pBody);
    if( conn ) doltliteConnClose(conn);
    else if( fd>=0 ) doltliteCloseSocket(fd);
    return -1;
  }
  idx = (pSrv->queueHead + pSrv->nQueue) % SERVER_QUEUE_SIZE;
  job = &pSrv->queue[idx];
  job->fd = fd;
  job->conn = conn;
  job->zPrefix = zPrefix;
  job->nPrefix = nPrefix;
  job->nHeader = nHeader;
  job->pBody = pBody;
  job->nBody = nBody;
  job->nBodyAlloc = nBodyAlloc;
  job->requestStatus = requestStatus;
  pSrv->nQueue++;
  pthread_cond_signal(&pSrv->workReady);
  pthread_mutex_unlock(&pSrv->mutex);
  return 0;
}

/* Move a finished request onto the worker queue. 0 means this slot no longer
** owns the connection. -1 leaves it in place for the caller to close. */
static int pendingPromote(
  DoltliteServer *pSrv,
  PendingConn *p,
  int nHeader
){
  char *zCopy;
  int nPrefix;
  int fd;
  DoltliteConn *conn;

  nPrefix = p->nBuf;
  zCopy = sqlite3_malloc(nPrefix + 1);
  if( !zCopy ) return -1;
  memcpy(zCopy, p->aBuf, (size_t)nPrefix);
  zCopy[nPrefix] = 0;
  /* Response write deadlines start inside handleRequest right before writing,
  ** uniformly for plain HTTP and HTTPS, so queueing/locking/hooks do not eat
  ** into the write budget. */
  if( doltliteSocketSetBlocking(p->fd, 1)!=0 ){
    sqlite3_free(zCopy);
    return -1;
  }
  fd = p->fd;
  conn = p->conn;
  p->fd = -1;
  p->conn = 0;
  p->nBuf = 0;
  p->bHandshake = 0;
  p->bWantWrite = 0;
  enqueueJob(pSrv, fd, conn, zCopy, nPrefix, nHeader,
             p->pBody, p->nBody, p->nBodyAlloc, p->requestStatus);
  p->pBody = 0;
  p->nBodyAlloc = 0;
  return 0;
}

static int pendingIngest(DoltliteServer *pSrv, PendingConn *p){
  int nHeader = 0;

  if( p->fd<0 ) return 1;
  if( p->bHandshake ){
    int step = doltliteConnHandshakeStep(p->conn);
    if( step<0 ){
      pendingClose(pSrv, p);
      return 1;
    }
    if( step==2 ){
      p->bWantWrite = 1;
      return 0;
    }
    if( step==1 ){
      p->bWantWrite = 0;
      return 0;
    }
    p->bHandshake = 0;
    p->bWantWrite = 0;
    p->startMs = doltliteMonotonicMs();
  }
  while( p->nHeader==0 && p->nBuf < MAX_HEADER_SIZE-1 ){
    int n;
    int space = MAX_HEADER_SIZE - 1 - p->nBuf;
    if( p->conn ){
      n = doltliteConnReadNonblock(p->conn, p->aBuf + p->nBuf, space);
    }else{
      n = doltliteSocketRecv(p->fd, p->aBuf + p->nBuf, space);
    }
    if( n==-2 || n==-3 ){
      p->bWantWrite = (n==-3);
      return 0;
    }
    p->bWantWrite = 0;
    if( n<=0 ){
      pendingClose(pSrv, p);
      return 1;
    }
    p->nBuf += n;
    nHeader = doltliteHttpFindHeaderEnd(p->aBuf, p->nBuf);
    if( nHeader ){
      int nCopy;
      p->nHeader = nHeader;
      p->requestStatus = requestHeaderStatus(
          pSrv, p->aBuf, p->nBuf, nHeader, &p->contentLength);
      if( p->requestStatus!=200 ){
        if( pendingPromote(pSrv, p, nHeader)!=0 ) pendingClose(pSrv, p);
        return 1;
      }
      nCopy = p->nBuf - nHeader;
      if( nCopy>p->contentLength ) nCopy = p->contentLength;
      if( pendingAppendBody(pSrv, p, (const u8*)p->aBuf+nHeader, nCopy)!=SQLITE_OK ){
        pendingClose(pSrv, p);
        return 1;
      }
      p->nBuf = nHeader;
      p->startMs = doltliteMonotonicMs();
    }
  }
  if( p->nHeader ){
    u8 aData[8192];
    int n;
    int nRead = p->contentLength-p->nBody;
    p->bReadAgain = 0;
    if( doltliteMonotonicMs()-p->startMs >= pendingBudget(pSrv, p) ){
      p->requestStatus = 400;
    }else if( nRead>0 ){
      if( nRead>(int)sizeof(aData) ) nRead = sizeof(aData);
      n = p->conn ? doltliteConnReadNonblock(p->conn, aData, nRead)
                  : doltliteSocketRecv(p->fd, aData, nRead);
      if( n==-2 || n==-3 ){
        p->bWantWrite = (n==-3);
        return 0;
      }
      p->bWantWrite = 0;
      if( n<=0 ){
        p->requestStatus = 400;
      }else if( pendingAppendBody(pSrv, p, aData, n)!=SQLITE_OK ){
        pendingClose(pSrv, p);
        return 1;
      }else if( p->nBody<p->contentLength ){
        p->bReadAgain = 1;
        return 0;
      }
    }
    if( pendingPromote(pSrv, p, p->nHeader)!=0 ) pendingClose(pSrv, p);
  }else{
    pendingClose(pSrv, p);
  }
  return 1;
}

static int pendingAdd(
  DoltliteServer *pSrv,
  PendingConn *aPending,
  int *pnPending,
  int clientFd
){
  PendingConn *p;

  if( *pnPending>=SERVER_PENDING_MAX ){
    doltliteCloseSocket(clientFd);
    return -1;
  }
  if( doltliteSocketSetBlocking(clientFd, 0)!=0 ){
    doltliteCloseSocket(clientFd);
    return -1;
  }
  p = &aPending[*pnPending];
  memset(p, 0, sizeof(*p));
  p->fd = clientFd;
  p->startMs = doltliteMonotonicMs();
  if( pSrv->tls ){
    p->conn = doltliteConnServerAttach(pSrv->tls, clientFd);
    if( !p->conn ){
      p->fd = -1;
      return -1;
    }
    p->bHandshake = 1;
  }
  (*pnPending)++;
  return 0;
}

static void serverLoop(DoltliteServer *pSrv){
  PendingConn *aPending = pSrv->aPending;
  doltlite_pollfd aPoll[SERVER_PENDING_MAX + 1];
  int nPending = 0;
  int i;

  if( !aPending ) return;
  while( serverIsRunning(pSrv) ){
    int nReady;
    int nPolled;
    int clientFd;
    int pollMs = 100;

    nPolled = nPending;
    aPoll[0].fd = pSrv->listenFd;
    aPoll[0].events = POLLIN;
    aPoll[0].revents = 0;
    for(i=0; i<nPending; i++){
      aPoll[i+1].fd = aPending[i].fd;
      aPoll[i+1].events = POLLIN;
      if( aPending[i].bWantWrite ) aPoll[i+1].events |= POLLOUT;
      aPoll[i+1].revents = 0;
      if( aPending[i].bReadAgain ) pollMs = 0;
    }
    nReady = doltlitePoll(aPoll, 1 + nPending, pollMs);
    if( nReady<0 ) continue;

    if( (aPoll[0].revents & POLLIN)!=0 ){
      int nAccept;
      for(nAccept=0; nAccept<SERVER_PENDING_MAX; nAccept++){
        clientFd = (int)accept(pSrv->listenFd, 0, 0);
        if( clientFd<0 ) break;
        if( pendingAdd(pSrv, aPending, &nPending, clientFd)==0
         && pendingIngest(pSrv, &aPending[nPending-1]) ){
          nPending--;
        }
      }
    }

    for(i=nPolled-1; i>=0; i--){
      int remove = 0;
      int ready = aPoll[i+1].revents;
      PendingConn *p = &aPending[i];
      if( p->bReadAgain || (ready & (POLLIN|POLLERR|POLLHUP|POLLNVAL))!=0
       || (p->bWantWrite && (ready & POLLOUT)!=0) ){
        remove = pendingIngest(pSrv, p);
      }
      if( !remove && doltliteMonotonicMs() - p->startMs > pendingBudget(pSrv, p) ){
        p->requestStatus = 400;
        if( !p->nHeader || pendingPromote(pSrv, p, p->nHeader)!=0 ){
          pendingClose(pSrv, p);
        }
        remove = 1;
      }
      if( remove ){
        nPending--;
        aPending[i] = aPending[nPending];
      }
    }
  }
  for(i=0; i<nPending; i++) pendingClose(pSrv, &aPending[i]);
}

static void serverCleanup(DoltliteServer *pSrv){
  assert( pSrv->nRespAlloc == 0 );
  if( pSrv->listenFd >= 0 ){
    doltliteCloseSocket(pSrv->listenFd);
    pSrv->listenFd = -1;
  }
  if( pSrv->tls ){
    doltliteTlsServerFree(pSrv->tls);
    pSrv->tls = 0;
  }
  remoteDbCacheClear(pSrv);
  sqlite3_free(pSrv->zDir);
  pSrv->zDir = 0;
  sqlite3_free(pSrv->authKeysDir);
  pSrv->authKeysDir = 0;
  sqlite3_free(pSrv->audience);
  pSrv->audience = 0;
  sqlite3_free(pSrv->zPreReceive);
  pSrv->zPreReceive = 0;
  sqlite3_free(pSrv->aPending);
  pSrv->aPending = 0;
  if( pSrv->condInit ){
    pthread_cond_destroy(&pSrv->workReady);
    pSrv->condInit = 0;
  }
  if( pSrv->mutexInit ){
    pthread_mutex_destroy(&pSrv->mutex);
    pSrv->mutexInit = 0;
  }
}

static void serverStopAndFree(DoltliteServer *pSrv, int bJoinThread, int bFree){
  serverRequestStop(pSrv);
  if( bJoinThread ) pthread_join(pSrv->thread, 0);
  serverJoinWorkers(pSrv);
  serverCleanup(pSrv);
  if( bFree ) sqlite3_free(pSrv);
}

static int remoteSrvProbeInitForTest(
  const DoltliteServeOpts *o,
  int *pMutexInit,
  int *pCondInit,
  int *pNonBlock
){
  DoltliteServer server;
  int rc;

  if( pNonBlock ) *pNonBlock = 0;
  rc = serverInit(&server, o);
  if( pMutexInit ) *pMutexInit = server.mutexInit;
  if( pCondInit ) *pCondInit = server.condInit;
  if( rc==SQLITE_OK ){
    if( pNonBlock ) *pNonBlock = doltliteSocketIsNonBlocking(server.listenFd);
    serverStopAndFree(&server, 0, 0);
  }else{
    serverCleanup(&server);
  }
  return rc;
}

int doltliteRemoteSrvInitForTest(
  const DoltliteServeOpts *o,
  int *pMutexInit,
  int *pCondInit
){
  return remoteSrvProbeInitForTest(o, pMutexInit, pCondInit, 0);
}

int doltliteRemoteSrvDbCacheCountForTest(DoltliteServer *pSrv){
  int n;
  if( !pSrv ) return 0;
  pthread_mutex_lock(&pSrv->mutex);
  n = pSrv->nDbCache;
  pthread_mutex_unlock(&pSrv->mutex);
  return n;
}

int doltliteRemoteSrvListenNonBlockForTest(
  const DoltliteServeOpts *o,
  int *pNonBlock
){
  return remoteSrvProbeInitForTest(o, 0, 0, pNonBlock);
}

int doltliteServeOpts(const DoltliteServeOpts *o){
  DoltliteServer server;
  int rc;

  rc = serverInit(&server, o);
  if( rc!=SQLITE_OK ) return rc;

  serverLoop(&server);
  serverStopAndFree(&server, 0, 0);
  return SQLITE_OK;
}

int doltliteServe(const char *zDir, int port, const char *zBindAddr){
  DoltliteServeOpts o;
  memset(&o, 0, sizeof(o));
  o.zDir = zDir;
  o.port = port;
  o.zBindAddr = zBindAddr;
  return doltliteServeOpts(&o);
}

static void *serverThreadEntry(void *pArg){
  DoltliteServer *pSrv = (DoltliteServer*)pArg;
  serverLoop(pSrv);
  return 0;
}

DoltliteServer *doltliteServeAsyncHooks(
  const DoltliteServeOpts *o,
  const DoltliteServeHooks *pHooks
){
  DoltliteServer *pSrv;
  int rc;

  pSrv = (DoltliteServer*)sqlite3_malloc(sizeof(DoltliteServer));
  if( !pSrv ) return 0;

  rc = serverInit(pSrv, o);
  if( rc!=SQLITE_OK ){
    sqlite3_free(pSrv);
    return 0;
  }
  if( pHooks && pHooks->zPreReceive && pHooks->zPreReceive[0] ){
    pSrv->zPreReceive = dupStr(pHooks->zPreReceive);
    pSrv->preReceiveTimeoutMs = pHooks->preReceiveTimeoutMs>0
        ? pHooks->preReceiveTimeoutMs : SERVER_HOOK_TIMEOUT_MS;
    if( !pSrv->zPreReceive ){
      serverStopAndFree(pSrv, 0, 1);
      return 0;
    }
  }

  if( pthread_create(&pSrv->thread, 0, serverThreadEntry, pSrv)!=0 ){
    serverStopAndFree(pSrv, 0, 1);
    return 0;
  }

  return pSrv;
}

DoltliteServer *doltliteServeAsyncOpts(const DoltliteServeOpts *o){
  return doltliteServeAsyncHooks(o, 0);
}

DoltliteServer *doltliteServeAsync(const char *zDir, int port,
                                   const char *zBindAddr){
  DoltliteServeOpts o;
  memset(&o, 0, sizeof(o));
  o.zDir = zDir;
  o.port = port;
  o.zBindAddr = zBindAddr;
  return doltliteServeAsyncOpts(&o);
}

void doltliteServerStop(DoltliteServer *pServer){
  if( !pServer ) return;
  serverStopAndFree(pServer, 1, 1);
}

int doltliteServerPort(DoltliteServer *pServer){
  return pServer ? pServer->port : 0;
}

#endif
#endif
