
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "chunk_store.h"
#include "prolly_hash.h"
#include "doltlite_remotesrv.h"
#include "doltlite_remote.h"
#include "doltlite_commit.h"
#include "doltlite_tls.h"
#include "doltlite_creds.h"
#include "doltlite_parse.h"

#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#include <time.h>

#ifndef DOLTLITE_HAVE_AUTH

int doltliteServerPort(DoltliteServer *s){ (void)s; return 0; }
#else
#include "doltlite_net.h"
#include <pthread.h>
#include <errno.h>
#ifndef _WIN32
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#ifdef __APPLE__
#include <sys/attr.h>
/* A shared library on macOS cannot name environ directly. */
#include <crt_externs.h>
#define environ (*_NSGetEnviron())
#else
#ifdef __linux__
#include <sys/syscall.h>
#endif
extern char **environ;
#endif
#endif

/* Workers run only after the request has arrived. Idle connections
** stay on the accept thread, so they cannot fill the pool. */
#define SERVER_WORKERS 4
#define SERVER_QUEUE_SIZE 16
#define SERVER_PENDING_MAX 64
#define SERVER_LISTEN_BACKLOG 128
#define SERVER_DEFAULT_TIMEOUT_MS 30000
#define SERVER_HEADER_TIMEOUT_MS 2000
#define SERVER_DB_CACHE_MAX 32
/* A push asks about every child of each node it sends, and those hashes
** land on index pages at random. The cache grows only as far as a store's
** index needs, and every cached store holds one. */
#define SERVER_INDEX_CACHE_BYTES ((i64)16*1024*1024)
#define SERVER_HOOK_TIMEOUT_MS 10000
#define SERVER_HOOK_MESSAGE_MAX 160
#define MAX_HEADER_SIZE 4096

/* Unauthenticated protocol caps. Response matches HTTP_RESP_MAX_BYTES so
** batch get-chunks cannot materialize an unbounded reply. */
#define MAX_CHUNK_BYTES    ((i64)1024 * 1024 * 1024)
#define MAX_REQUEST_BYTES  MAX_CHUNK_BYTES
#define MAX_RESPONSE_BYTES MAX_REQUEST_BYTES

#define SERVER_BODY_MIN_RATE     (64 * 1024)
#define SERVER_BODY_BUFFER_MAX   (MAX_REQUEST_BYTES * SERVER_WORKERS)
#define SERVER_RESP_BUFFER_MAX   MAX_RESPONSE_BYTES
#define SERVER_RESP_WRITE_SLICE  16384

typedef struct DoltliteWorkerArg DoltliteWorkerArg;
typedef struct RemoteDbHandle RemoteDbHandle;
typedef struct PendingConn PendingConn;

struct ServerJob {
  int fd;
  DoltliteConn *conn;
  char *zPrefix;
  int nPrefix;
  int nHeader;
  u8 *pBody;
  int nBody;
  i64 nBodyAlloc;
  int requestStatus;
};

/* Request bytes collected before a worker is taken. conn is set for TLS. */
struct PendingConn {
  int fd;
  DoltliteConn *conn;
  i64 startMs;
  char aBuf[MAX_HEADER_SIZE];
  int nBuf;
  int bHandshake;
  int bWantWrite;
  int nHeader;
  int contentLength;
  u8 *pBody;
  int nBody;
  i64 nBodyAlloc;
  int requestStatus;
  int bReadAgain;
};

struct DoltliteWorkerArg {
  DoltliteServer *pSrv;
  int index;
};

/* Open ChunkStore cache keyed by db path. Workers serialize store access
** on h->mu. The HTTP write runs after that lock is dropped, so a client
** that does not read stalls only its own worker. */
struct RemoteDbHandle {
  char *zPath;
  ChunkStore store;
  int bOpen;
  int bWritable;
  int nReservations;
  i64 lastUseMs;
#ifndef _WIN32
  dev_t dev;
  ino_t ino;
  int hasIno;
#endif
  pthread_mutex_t mu;
  int muInit;
  RemoteDbHandle *pNext;
};

struct DoltliteServer {
  int listenFd;
  int port;
  int running;
  char *zDir;
  pthread_t thread;
  pthread_t workers[SERVER_WORKERS];
  DoltliteWorkerArg workerArgs[SERVER_WORKERS];
  int nWorkers;
  pthread_mutex_t mutex;
  pthread_cond_t workReady;
  int mutexInit;
  int condInit;
  struct ServerJob queue[SERVER_QUEUE_SIZE];
  int queueHead;
  int nQueue;
  int activeFd[SERVER_WORKERS];
  int timeoutMs;
  PendingConn *aPending;
  i64 nBodyAlloc;
  i64 nRespAlloc;
  i64 nRespBufferMax;

  DoltliteTlsServer *tls;
  char *authKeysDir;
  char *audience;
  char *zPreReceive;
  int preReceiveTimeoutMs;

  RemoteDbHandle *pDbCache;
  int nDbCache;
  int bCaseInsensitive;
};

/* One assembled HTTP response for the worker that is inside handleRequest.
** Filled while h->mu is held; flushed after remoteDbRelease. Large bodies
** transfer ownership instead of copying into a second buffer. */
typedef struct RemoteSrvPending RemoteSrvPending;
struct RemoteSrvPending {
  DoltliteServer *pSrv;
  char zHeader[384];
  int nHeader;
  u8 aSmallBody[512];
  u8 *pBody;
  int nBody;
  i64 nBodyAlloc;
  int failRc;
};

#if defined(_MSC_VER)
#define REMOTESRV_TLS __declspec(thread)
#else
#define REMOTESRV_TLS __thread
#endif
static REMOTESRV_TLS RemoteSrvPending *remotesrvPending;
static REMOTESRV_TLS DoltliteServer *remotesrvCurrent;

static int remoteSrvRespReserve(DoltliteServer *pSrv, i64 nDelta){
  if( !pSrv || nDelta<=0 ) return SQLITE_OK;
  pthread_mutex_lock(&pSrv->mutex);
  if( nDelta > pSrv->nRespBufferMax - pSrv->nRespAlloc ){
    pthread_mutex_unlock(&pSrv->mutex);
    return SQLITE_BUSY;
  }
  pSrv->nRespAlloc += nDelta;
  pthread_mutex_unlock(&pSrv->mutex);
  return SQLITE_OK;
}

static void remoteSrvRespRelease(DoltliteServer *pSrv, i64 nDelta){
  if( !pSrv || nDelta<=0 ) return;
  pthread_mutex_lock(&pSrv->mutex);
  pSrv->nRespAlloc -= nDelta;
  assert( pSrv->nRespAlloc >= 0 );
  pthread_mutex_unlock(&pSrv->mutex);
}

/* Enforce both an idle timeout (timeoutMs) and a minimum sustained drain rate
** (SERVER_BODY_MIN_RATE) uniformly for plain HTTP and HTTPS response writes.
** Clamping *pBudgetMs to now + timeoutMs prevents kernel send-buffer fills or
** fast prefixes from banking unbounded credit for a later trickle. */
static int remoteSrvWriteSlice(
  DoltliteConn *conn,
  const u8 *pBuf,
  int nBuf,
  int timeoutMs,
  i64 *pBudgetMs,
  i64 *pCreditNum
){
  int off = 0;
  while( off < nBuf ){
    i64 now = doltliteMonotonicMs();
    i64 rem = *pBudgetMs - now;
    int chunk = nBuf - off;
    int sliceMs;
    if( rem <= 0 ) return 1;
    if( chunk > SERVER_RESP_WRITE_SLICE ) chunk = SERVER_RESP_WRITE_SLICE;
    sliceMs = rem > 0x7fffffff ? 0x7fffffff : (int)rem;
    if( doltliteConnSetTimeout(conn, sliceMs)!=0 ) return 1;
    if( doltliteConnWriteAll(conn, pBuf + off, chunk)!=0 ) return 1;
    off += chunk;
    now = doltliteMonotonicMs();
    *pCreditNum += (i64)chunk * 1000;
    *pBudgetMs += *pCreditNum / SERVER_BODY_MIN_RATE;
    *pCreditNum %= SERVER_BODY_MIN_RATE;
    if( *pBudgetMs > now + timeoutMs ){
      *pBudgetMs = now + timeoutMs;
      *pCreditNum = 0;
    }
  }
  return 0;
}

static int remoteSrvWriteResponse(
  DoltliteServer *pSrv,
  DoltliteConn *conn,
  const char *zHeader,
  int nHeader,
  const u8 *pBody,
  int nBody
){
  int timeoutMs = (pSrv && pSrv->timeoutMs>0)
                  ? pSrv->timeoutMs : SERVER_DEFAULT_TIMEOUT_MS;
  i64 budgetMs = doltliteMonotonicMs() + timeoutMs;
  i64 creditNum = 0;

  if( nHeader>0 && pBody && nBody>0 && nHeader + nBody <= 896 ){
    u8 aSmall[896];
    memcpy(aSmall, zHeader, (size_t)nHeader);
    memcpy(aSmall + nHeader, pBody, (size_t)nBody);
    return remoteSrvWriteSlice(conn, aSmall, nHeader + nBody,
                               timeoutMs, &budgetMs, &creditNum);
  }
  if( nHeader>0
   && remoteSrvWriteSlice(conn, (const u8*)zHeader, nHeader,
                          timeoutMs, &budgetMs, &creditNum)!=0 ){
    return 1;
  }
  if( pBody && nBody>0
   && remoteSrvWriteSlice(conn, pBody, nBody,
                          timeoutMs, &budgetMs, &creditNum)!=0 ){
    return 1;
  }
  return 0;
}

static int formatResponseHeader(
  char *zHeader,
  int nHeaderMax,
  int status,
  const char *zStatus,
  const char *zContentType,
  int nBody
){
  if( zContentType && zContentType[0] ){
    sqlite3_snprintf(nHeaderMax, zHeader,
      "HTTP/1.1 %d %s\r\n"
      "Content-Type: %s\r\n"
      "Content-Length: %d\r\n"
      "Connection: close\r\n"
      "\r\n",
      status, zStatus, zContentType, nBody);
  }else{
    sqlite3_snprintf(nHeaderMax, zHeader,
      "HTTP/1.1 %d %s\r\n"
      "Content-Length: %d\r\n"
      "Connection: close\r\n"
      "\r\n",
      status, zStatus, nBody);
  }
  return (int)strlen(zHeader);
}

/* Takes ownership of pBody and its nBodyAlloc reservation in pSrv->nRespAlloc. */
static void sendResponseOwned(
  DoltliteConn *fd,
  int status,
  const char *zStatus,
  const char *zContentType,
  u8 *pBody,
  int nBody,
  i64 nBodyAlloc
){
  char zHeader[384];
  int nHeader = formatResponseHeader(zHeader, (int)sizeof(zHeader),
                                     status, zStatus, zContentType, nBody);
  if( remotesrvPending ){
    RemoteSrvPending *pend = remotesrvPending;
    if( pend->failRc || pend->nHeader>0 ){
      sqlite3_free(pBody);
      remoteSrvRespRelease(pend->pSrv, nBodyAlloc);
      return;
    }
    memcpy(pend->zHeader, zHeader, (size_t)nHeader);
    pend->nHeader = nHeader;
    pend->pBody = pBody;
    pend->nBody = nBody;
    pend->nBodyAlloc = nBodyAlloc;
    return;
  }
  remoteSrvWriteResponse(remotesrvCurrent, fd, zHeader, nHeader, pBody, nBody);
  sqlite3_free(pBody);
  remoteSrvRespRelease(remotesrvCurrent, nBodyAlloc);
}

static void sendResponseEx(
  DoltliteConn *fd,
  int status,
  const char *zStatus,
  const char *zContentType,
  const u8 *pBody,
  int nBody
){
  char zHeader[384];
  int nHeader = formatResponseHeader(zHeader, (int)sizeof(zHeader),
                                     status, zStatus, zContentType, nBody);
  /* Database handle is still locked. Keep the bytes and let handleRequest
  ** write them after remoteDbRelease. */
  if( remotesrvPending ){
    RemoteSrvPending *pend = remotesrvPending;
    if( pend->failRc || pend->nHeader>0 ) return;
    if( pBody && nBody>0 ){
      if( nBody <= (int)sizeof(pend->aSmallBody) ){
        memcpy(pend->aSmallBody, pBody, (size_t)nBody);
        pend->pBody = 0;
        pend->nBody = nBody;
        pend->nBodyAlloc = 0;
      }else{
        int rc = remoteSrvRespReserve(pend->pSrv, nBody);
        u8 *pCopy;
        if( rc!=SQLITE_OK ){
          pend->failRc = rc;
          return;
        }
        pCopy = (u8*)sqlite3_malloc64((sqlite3_uint64)nBody);
        if( !pCopy ){
          remoteSrvRespRelease(pend->pSrv, nBody);
          pend->failRc = SQLITE_NOMEM;
          return;
        }
        memcpy(pCopy, pBody, (size_t)nBody);
        pend->pBody = pCopy;
        pend->nBody = nBody;
        pend->nBodyAlloc = nBody;
      }
    }
    memcpy(pend->zHeader, zHeader, (size_t)nHeader);
    pend->nHeader = nHeader;
    return;
  }
  remoteSrvWriteResponse(remotesrvCurrent, fd, zHeader, nHeader, pBody, nBody);
}

static void sendResponse(DoltliteConn *fd, int status, const char *zStatus,
                         const u8 *pBody, int nBody){
  sendResponseEx(fd, status, zStatus, 0, pBody, nBody);
}

static void sendOk(DoltliteConn *fd, const u8 *pBody, int nBody){
  sendResponse(fd, 200, "OK", pBody, nBody);
}

static void sendOkOwned(DoltliteConn *fd, u8 *pBody, int nBody, i64 nBodyAlloc){
  sendResponseOwned(fd, 200, "OK", 0, pBody, nBody, nBodyAlloc);
}

/* Structured error body: {"code","sqlite","message"}. */
static void sendStructuredError(
  DoltliteConn *fd,
  int httpStatus,
  const char *zHttpReason,
  const char *zCode,
  int sqliteRc,
  const char *zMessage
){
  char zBody[512];
  int nBody;
  const char *zMsg = zMessage && zMessage[0] ? zMessage : "error";
  const char *zC = zCode && zCode[0] ? zCode : "error";
  /* Plain ASCII so known strings need no JSON escaping. */
  sqlite3_snprintf(sizeof(zBody), zBody,
    "{\"code\":\"%s\",\"sqlite\":%d,\"message\":\"%s\"}",
    zC, sqliteRc, zMsg);
  nBody = (int)strlen(zBody);
  sendResponseEx(fd, httpStatus, zHttpReason, "application/json",
                 (const u8*)zBody, nBody);
}

static void sendNotFound(DoltliteConn *fd){
  sendStructuredError(fd, 404, "Not Found", "not_found", SQLITE_NOTFOUND,
                      "not found");
}

static void sendBadRequest(DoltliteConn *fd){
  sendStructuredError(fd, 400, "Bad Request", "bad_request", SQLITE_ERROR,
                      "bad request");
}

static void sendSqliteError(DoltliteConn *fd, int rc){
  switch( rc ){
    case SQLITE_LOCKED:
      sendStructuredError(fd, 409, "Conflict", "working_set", rc,
                          "remote branch has uncommitted changes and cannot be "
                          "overwritten by push");
      return;
    case SQLITE_BUSY:
      sendStructuredError(fd, 503, "Service Unavailable", "busy", rc,
                          "database is locked by another connection");
      return;
    case SQLITE_BUSY_SNAPSHOT:
      sendStructuredError(fd, 409, "Conflict", "refs_changed", rc,
                          "remote refs changed; pull and retry");
      return;
    case SQLITE_CONSTRAINT:
      sendStructuredError(fd, 400, "Bad Request", "non_ff", rc,
                          "not a fast-forward of the remote branch "
                          "(use force to overwrite)");
      return;
    case SQLITE_NOMEM:
      sendStructuredError(fd, 500, "Internal Server Error", "nomem", rc,
                          "out of memory");
      return;
    case SQLITE_READONLY:
      sendStructuredError(fd, 500, "Internal Server Error", "readonly", rc,
                          "database is read-only");
      return;
    case SQLITE_CORRUPT:
      sendStructuredError(fd, 500, "Internal Server Error", "corrupt", rc,
                          "database is corrupt");
      return;
    case SQLITE_NOTADB:
      sendStructuredError(fd, 500, "Internal Server Error", "notadb", rc,
                          "file is not a database");
      return;
    case SQLITE_IOERR:
      sendStructuredError(fd, 500, "Internal Server Error", "io", rc,
                          "I/O error");
      return;
    case SQLITE_TOOBIG:
      sendStructuredError(fd, 413, "Payload Too Large", "toobig", rc,
                          "payload too large");
      return;
    case SQLITE_AUTH:
      sendStructuredError(fd, 401, "Unauthorized", "unauthorized", rc,
                          "unauthorized");
      return;
    case SQLITE_NOTFOUND:
      sendNotFound(fd);
      return;
    default:
      sendStructuredError(fd, 500, "Internal Server Error", "error",
                          rc ? rc : SQLITE_ERROR, "internal error");
      return;
  }
}

static void sendPayloadTooLarge(DoltliteConn *fd){
  sendStructuredError(fd, 413, "Payload Too Large", "toobig", SQLITE_TOOBIG,
                      "payload too large");
}

static void sendResponseBudgetExceeded(DoltliteConn *fd){
  sendStructuredError(fd, 503, "Service Unavailable", "busy", SQLITE_BUSY,
                      "server response buffer limit reached; retry");
}

static void sendUnauthorized(DoltliteConn *fd){
  sendStructuredError(fd, 401, "Unauthorized", "unauthorized", SQLITE_AUTH,
                      "unauthorized");
}

static int remoteSrvBusyRetry(int nBusy){
  if( nBusy>=20 ) return 0;
  sqlite3_sleep(50);
  return 1;
}

static int remoteSrvCommitPending(ChunkStore *pStore){
  int nBusy = 0;
  int rc;
  do {
    rc = chunkStoreCommit(pStore);
  }while( rc==SQLITE_BUSY && remoteSrvBusyRetry(nBusy++) );
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(pStore);
  }
  return rc;
}

/* Grow *pp to need bytes, capped at MAX_RESPONSE_BYTES (realloc64). */
static int remoteSrvGrowBuf(u8 **pp, i64 *pnAlloc, i64 need){
  i64 nNew;
  u8 *pTmp;

  if( need<0 || need>MAX_RESPONSE_BYTES ) return SQLITE_TOOBIG;
  if( need<=*pnAlloc ) return SQLITE_OK;

  nNew = *pnAlloc>0 ? *pnAlloc : (i64)4096;
  while( nNew<need ){
    if( nNew > MAX_RESPONSE_BYTES/2 ){
      nNew = MAX_RESPONSE_BYTES;
      break;
    }
    nNew *= 2;
  }
  if( nNew<need ) return SQLITE_TOOBIG;

  pTmp = (u8*)sqlite3_realloc64(*pp, (sqlite3_uint64)nNew);
  if( !pTmp ) return SQLITE_NOMEM;
  *pp = pTmp;
  *pnAlloc = nNew;
  return SQLITE_OK;
}

/* Grow a response buffer while accounting its allocation against the shared
** global response-buffer budget across workers. */
static int remoteSrvGrowRespBuf(
  DoltliteServer *pSrv,
  u8 **pp,
  i64 *pnAlloc,
  i64 need
){
  i64 nOld = *pnAlloc;
  i64 nNew;
  i64 nDelta = 0;
  u8 *pTmp;

  if( need<0 || need>MAX_RESPONSE_BYTES ) return SQLITE_TOOBIG;
  if( need<=nOld ) return SQLITE_OK;

  nNew = nOld>0 ? nOld : (i64)4096;
  while( nNew<need ){
    if( nNew > MAX_RESPONSE_BYTES/2 ){
      nNew = MAX_RESPONSE_BYTES;
      break;
    }
    nNew *= 2;
  }
  if( nNew<need ) return SQLITE_TOOBIG;

  if( pSrv ){
    pthread_mutex_lock(&pSrv->mutex);
    if( nNew - nOld > pSrv->nRespBufferMax - pSrv->nRespAlloc ){
      i64 nMinDelta = need - nOld;
      if( nMinDelta > pSrv->nRespBufferMax - pSrv->nRespAlloc ){
        pthread_mutex_unlock(&pSrv->mutex);
        return SQLITE_BUSY;
      }
      nNew = need;
    }
    nDelta = nNew - nOld;
    pSrv->nRespAlloc += nDelta;
    pthread_mutex_unlock(&pSrv->mutex);
  }

  pTmp = (u8*)sqlite3_realloc64(*pp, (sqlite3_uint64)nNew);
  if( !pTmp ){
    remoteSrvRespRelease(pSrv, nDelta);
    return SQLITE_NOMEM;
  }
  *pp = pTmp;
  *pnAlloc = nNew;
  return SQLITE_OK;
}

static int headerNameEquals(
  const char *zName,
  int nName,
  const char *zExpected
){
  int nExpected = (int)strlen(zExpected);
  return nName==nExpected
      && sqlite3_strnicmp(zName, zExpected, nExpected)==0;
}

static int parseContentLength(
  const char *zValue,
  const char *zEnd,
  int *pnValue
){
  const char *p = zValue;
  uint64_t nValue;
  int rc;

  while( p<zEnd && (*p==' ' || *p=='\t') ) p++;
  while( zEnd>p && (zEnd[-1]==' ' || zEnd[-1]=='\t') ) zEnd--;
  rc = doltliteParseDecimal(p, zEnd, MAX_REQUEST_BYTES, &nValue);
  if( rc==DOLTLITE_DECIMAL_RANGE ) return -2;
  if( rc!=DOLTLITE_DECIMAL_OK ) return -1;
  *pnValue = (int)nValue;
  return 0;
}

/* zPrefix holds the header block plus any body bytes already read with it.
** nHeader is the index just past the blank line. Body bytes are not
** copied out here: a token check has to be able to reject the request
** before Content-Length is allocated. */
static int parseRequestHeaders(
  const char *zPrefix, int nPrefix, int nHeader,
  char *zMethod, int nMethodMax,
  char *zPath, int nPathMax,
  char *zAuth, int nAuthMax,
  int *pContentLength,
  int *pContentRc
){
  char aBuf[MAX_HEADER_SIZE];
  int contentLength = 0;
  int contentRc = 0;
  int seenContentLength = 0;
  int seenAuthorization = 0;
  char *p;

  *pContentLength = 0;
  *pContentRc = 0;
  if( zAuth && nAuthMax>0 ) zAuth[0] = '\0';
  if( nHeader<=0 || nHeader>nPrefix || nHeader>=MAX_HEADER_SIZE ) return -1;
  memcpy(aBuf, zPrefix, (size_t)nHeader);
  aBuf[nHeader] = '\0';

  p = aBuf;
  {
    char *pLineEnd = strstr(aBuf, "\r\n");
    char *pSpace;
    int len;
    int nVer;
    if( !pLineEnd ) return -1;

    pSpace = (char*)memchr(p, ' ', (size_t)(pLineEnd - p));
    if( !pSpace ) return -1;
    len = (int)(pSpace - p);
    if( len<=0 || len>=nMethodMax ) return -1;
    memcpy(zMethod, p, len);
    zMethod[len] = '\0';
    p = pSpace + 1;

    pSpace = (char*)memchr(p, ' ', (size_t)(pLineEnd - p));
    if( !pSpace ) return -1;
    len = (int)(pSpace - p);
    if( len<=0 || len>=nPathMax ) return -1;
    memcpy(zPath, p, len);
    zPath[len] = '\0';
    p = pSpace + 1;

    nVer = (int)(pLineEnd - p);
    if( nVer!=8
     || (memcmp(p, "HTTP/1.1", 8)!=0 && memcmp(p, "HTTP/1.0", 8)!=0) ){
      return -1;
    }

    p = pLineEnd + 2;
  }
  while( p[0]!='\r' || p[1]!='\n' ){
    char *pEnd = strstr(p, "\r\n");
    char *pColon;
    char *pValue;
    char *pValueEnd;
    int nName;
    int i;

    if( !pEnd ) return -1;
    pColon = (char*)memchr(p, ':', (size_t)(pEnd - p));
    if( !pColon || pColon==p ) return -1;
    nName = (int)(pColon - p);
    for(i=0; i<nName; i++){
      if( p[i]==' ' || p[i]=='\t' ) return -1;
    }
    pValue = pColon + 1;
    pValueEnd = pEnd;

    if( headerNameEquals(p, nName, "Content-Length") ){
      int rc;
      if( seenContentLength ){
        if( contentRc==0 ) contentRc = -1;
      }else{
        seenContentLength = 1;
        rc = parseContentLength(pValue, pValueEnd, &contentLength);
        if( rc!=0 ) contentRc = rc;
      }
    }else if( headerNameEquals(p, nName, "Transfer-Encoding") ){
      /* Chunked request bodies are not implemented. */
      if( contentRc==0 ) contentRc = -1;
    }else if( zAuth && nAuthMax>0
           && headerNameEquals(p, nName, "Authorization") ){
      int len;
      if( seenAuthorization ) return -1;
      seenAuthorization = 1;
      while( pValue<pValueEnd && (*pValue==' ' || *pValue=='\t') ) pValue++;
      while( pValueEnd>pValue
          && (pValueEnd[-1]==' ' || pValueEnd[-1]=='\t') ) pValueEnd--;
      len = (int)(pValueEnd - pValue);
      if( len >= nAuthMax ) return -1;
      memcpy(zAuth, pValue, len);
      zAuth[len] = '\0';
    }
    p = pEnd + 2;
  }

  *pContentLength = contentRc==0 ? contentLength : 0;
  *pContentRc = contentRc;
  return 0;
}

static int requestHeaderStatus(
  DoltliteServer *pSrv,
  const char *zPrefix, int nPrefix, int nHeader,
  int *pContentLength
){
  char zMethod[16], zPath[512], zAuth[1024];
  int contentRc;
  int rc;

  rc = parseRequestHeaders(zPrefix, nPrefix, nHeader,
                           zMethod, sizeof(zMethod), zPath, sizeof(zPath),
                           zAuth, sizeof(zAuth), pContentLength, &contentRc);
  if( rc!=0 ) return 400;
  if( pSrv->authKeysDir
   && doltliteCredsVerifyBearer(zAuth, pSrv->audience, pSrv->authKeysDir,
                               (long)time(NULL), 0)!=0 ){
    return 401;
  }
  if( contentRc==-2 ) return 413;
  return contentRc==0 ? 200 : 400;
}

static int parsePath(
  const char *zPath,
  char *zDbName, int nDbNameMax,
  char *zEndpoint, int nEndpointMax
){
  const char *p = zPath;
  const char *dbStart;
  const char *epStart;
  int dbLen, epLen;

  if( *p != '/' ) return -1;
  p++;

  dbStart = p;
  while( *p && *p != '/' ) p++;
  dbLen = (int)(p - dbStart);
  if( dbLen <= 0 || dbLen >= nDbNameMax ) return -1;
  memcpy(zDbName, dbStart, dbLen);
  zDbName[dbLen] = '\0';

  if( *p != '/' ) return -1;
  p++;

  epStart = p;
  epLen = (int)strlen(epStart);
  if( epLen <= 0 || epLen >= nEndpointMax ) return -1;
  memcpy(zEndpoint, epStart, epLen);
  zEndpoint[epLen] = '\0';

  return 0;
}

static int isWindowsDeviceBase(const char *zName, int nBase){
  if( nBase==3 ){
    return sqlite3_strnicmp(zName, "CON", 3)==0
        || sqlite3_strnicmp(zName, "PRN", 3)==0
        || sqlite3_strnicmp(zName, "AUX", 3)==0
        || sqlite3_strnicmp(zName, "NUL", 3)==0;
  }
  if( nBase==4 ){
    return (sqlite3_strnicmp(zName, "COM", 3)==0
         || sqlite3_strnicmp(zName, "LPT", 3)==0)
        && zName[3]>='1' && zName[3]<='9';
  }
  return 0;
}

static int isSafeDbName(const char *zDbName){
  int i;
  int nBase = -1;
  if( !zDbName || !zDbName[0] ) return 0;
  /* Reject leading-dot names (., .., and dotfiles). */
  if( zDbName[0]=='.' ) return 0;
  for(i=0; zDbName[i]; i++){
    char c = zDbName[i];
    if( c=='.' && nBase<0 ) nBase = i;
    if( (c>='a' && c<='z')
     || (c>='A' && c<='Z')
     || (c>='0' && c<='9')
     || c=='_' || c=='-' || c=='.' ){
      continue;
    }
    return 0;
  }
  /* Reject trailing dots (silently stripped on Windows). */
  if( zDbName[i-1]=='.' ) return 0;
  if( nBase<0 ) nBase = i;
  if( isWindowsDeviceBase(zDbName, nBase) ) return 0;
  return 1;
}

/* Canonicalize zDbName to the exact on-disk directory entry name when the
** file already exists, so case-insensitive filesystems (APFS, NTFS) cannot
** alias pDbCache entries or bypass DOLTLITE_DB pre-receive policies. Never
** opens the database file itself (a host open+close on POSIX would drop
** fcntl locks held by other workers in this process). */
static int remoteSrvCanonicalizeDbName(
  const char *zDir,
  char *zDbName,
  int nDbNameMax,
  char *zDbPath,
  int nDbPathMax
){
#ifdef _WIN32
  WIN32_FIND_DATAA ffd;
  HANDLE hFind = FindFirstFileA(zDbPath, &ffd);
  if( hFind!=INVALID_HANDLE_VALUE ){
    FindClose(hFind);
    if( ffd.cFileName[0] && strcmp(ffd.cFileName, zDbName)!=0 ){
      size_t nCanon = strlen(ffd.cFileName);
      if( !isSafeDbName(ffd.cFileName)
       || (int)nCanon>=nDbNameMax
       || strlen(zDir) + 1 + nCanon >= (size_t)nDbPathMax ){
        return SQLITE_ERROR;
      }
      memcpy(zDbName, ffd.cFileName, nCanon + 1);
      sqlite3_snprintf(nDbPathMax, zDbPath, "%s/%s", zDir, zDbName);
    }
  }
  return SQLITE_OK;
#elif defined(__APPLE__)
  struct attrlist al;
  struct {
    u_int32_t length;
    attrreference_t nameRef;
    char aName[1024];
  } buf;
  memset(&al, 0, sizeof(al));
  al.bitmapcount = ATTR_BIT_MAP_COUNT;
  al.commonattr = ATTR_CMN_NAME;
  if( getattrlist(zDbPath, &al, &buf, sizeof(buf), FSOPT_NOFOLLOW)==0 ){
    size_t baseOff = (size_t)((const char*)&buf.nameRef - (const char*)&buf);
    if( buf.nameRef.attr_dataoffset>=0
     && baseOff + (size_t)buf.nameRef.attr_dataoffset < sizeof(buf) ){
      const char *zOnDisk = (const char*)&buf.nameRef
                          + buf.nameRef.attr_dataoffset;
      size_t nAvail = sizeof(buf)
                    - (baseOff + (size_t)buf.nameRef.attr_dataoffset);
      size_t nCanon = 0;
      while( nCanon<nAvail && zOnDisk[nCanon] ) nCanon++;
      if( nCanon>0 && nCanon<nAvail && strcmp(zOnDisk, zDbName)!=0 ){
        if( !isSafeDbName(zOnDisk)
         || (int)nCanon>=nDbNameMax
         || strlen(zDir) + 1 + nCanon >= (size_t)nDbPathMax ){
          return SQLITE_ERROR;
        }
        memcpy(zDbName, zOnDisk, nCanon + 1);
        sqlite3_snprintf(nDbPathMax, zDbPath, "%s/%s", zDir, zDbName);
      }
    }
  }
  return SQLITE_OK;
#else
  (void)zDir;
  (void)zDbName;
  (void)nDbNameMax;
  (void)zDbPath;
  (void)nDbPathMax;
  return SQLITE_OK;
#endif
}

static int remoteSrvResolveRoot(ChunkStore *pStore, ProllyHash *pRoot){
  const char *zDef = chunkStoreGetDefaultBranch(pStore);
  int rc = zDef ? chunkStoreFindBranch(pStore, zDef, pRoot) : SQLITE_NOTFOUND;
  if( rc==SQLITE_NOTFOUND && refsTableBranchCount(&pStore->refs)==0 ){
    memset(pRoot, 0, sizeof(*pRoot));
    return SQLITE_OK;
  }
  return rc==SQLITE_NOTFOUND ? SQLITE_CORRUPT : rc;
}

int doltliteRemoteSrvResolveRootForTest(
  ChunkStore *pStore,
  ProllyHash *pRoot
){
  return remoteSrvResolveRoot(pStore, pRoot);
}

static void handleGetRoot(ChunkStore *pStore, DoltliteConn *fd){
  ProllyHash root;
  int rc = remoteSrvResolveRoot(pStore, &root);
  if( rc==SQLITE_OK ) sendOk(fd, root.data, PROLLY_HASH_SIZE);
  else sendSqliteError(fd, rc);
}

static void handleHasChunks(DoltliteServer *pSrv, ChunkStore *pStore,
                            DoltliteConn *fd, const u8 *pBody, int nBody){
  int nHashes;
  u8 *aResult;
  int rc;

  if( nBody % PROLLY_HASH_SIZE != 0 ){
    sendBadRequest(fd);
    return;
  }
  nHashes = nBody / PROLLY_HASH_SIZE;
  if( nHashes == 0 ){
    sendOk(fd, 0, 0);
    return;
  }

  if( remoteSrvRespReserve(pSrv, nHashes)!=SQLITE_OK ){
    sendResponseBudgetExceeded(fd);
    return;
  }
  aResult = (u8*)sqlite3_malloc64((sqlite3_uint64)nHashes);
  if( !aResult ){
    remoteSrvRespRelease(pSrv, nHashes);
    sendSqliteError(fd, SQLITE_NOMEM);
    return;
  }
  memset(aResult, 0, (size_t)nHashes);
  if( !pStore ){
    sendOkOwned(fd, aResult, nHashes, nHashes);
    return;
  }

  rc = chunkStoreHasMany(pStore, (const ProllyHash*)pBody,
                         nHashes, aResult);
  if( rc!=SQLITE_OK ){
    sqlite3_free(aResult);
    remoteSrvRespRelease(pSrv, nHashes);
    sendSqliteError(fd, rc);
    return;
  }
  sendOkOwned(fd, aResult, nHashes, nHashes);
}

/* Body is N concatenated hashes; reply is per-hash [u32be len][bytes],
** 0xFFFFFFFF if absent. Capped at MAX_RESPONSE_BYTES (413) and bounded
** globally across workers by pSrv->nRespBufferMax (503). */
static void handleGetChunks(DoltliteServer *pSrv, ChunkStore *pStore,
                            DoltliteConn *fd, const u8 *pBody, int nBody){
  int nHashes, i, j, rc = SQLITE_OK;
  int bTooLarge = 0;
  int bBudgetExceeded = 0;
  u8 *pOut = 0;
  u8 *apData[CHUNK_READ_BATCH_MAX] = {0};
  int anData[CHUNK_READ_BATCH_MAX];
  i64 nOut = 0, nAlloc = 0;

  if( nBody % PROLLY_HASH_SIZE != 0 ){
    sendBadRequest(fd);
    return;
  }
  nHashes = nBody / PROLLY_HASH_SIZE;
  for(i=0; i<nHashes; ){
    int nRead = MIN(nHashes-i, CHUNK_READ_BATCH_MAX);
    if( pStore ){
      rc = chunkStoreReadBatch(pStore, (const ProllyHash*)pBody+i, nRead,
                               apData, anData, &nRead);
      if( rc!=SQLITE_OK ) goto get_chunks_done;
    }else{
      memset(anData, 0, sizeof(anData));
    }
    for(j=0; j<nRead; j++){
      int nData = anData[j];
      u32 len = apData[j] ? (u32)nData : 0xFFFFFFFFu;
      i64 add = 4 + (apData[j] ? (i64)nData : 0);
      if( add<0 || nOut > MAX_RESPONSE_BYTES-add ){
        bTooLarge = 1;
        goto get_chunks_done;
      }
      rc = remoteSrvGrowRespBuf(pSrv, &pOut, &nAlloc, nOut+add);
      if( rc!=SQLITE_OK ){
        bTooLarge = (rc==SQLITE_TOOBIG);
        bBudgetExceeded = (rc==SQLITE_BUSY);
        goto get_chunks_done;
      }
      pOut[nOut++] = (u8)(len >> 24);
      pOut[nOut++] = (u8)(len >> 16);
      pOut[nOut++] = (u8)(len >> 8);
      pOut[nOut++] = (u8)len;
      if( apData[j] && nData>0 ){
        memcpy(pOut+nOut, apData[j], nData);
        nOut += nData;
      }
      sqlite3_free(apData[j]);
      apData[j] = 0;
    }
    i += nRead;
  }
get_chunks_done:
  for(j=0; j<CHUNK_READ_BATCH_MAX; j++) sqlite3_free(apData[j]);
  if( bTooLarge ){
    sqlite3_free(pOut);
    remoteSrvRespRelease(pSrv, nAlloc);
    sendPayloadTooLarge(fd);
  }else if( bBudgetExceeded ){
    sqlite3_free(pOut);
    remoteSrvRespRelease(pSrv, nAlloc);
    sendResponseBudgetExceeded(fd);
  }else if( rc!=SQLITE_OK ){
    sqlite3_free(pOut);
    remoteSrvRespRelease(pSrv, nAlloc);
    sendSqliteError(fd, rc);
  }else{
    sendOkOwned(fd, pOut, (int)nOut, nAlloc);
  }
}

static void handleGetChunk(DoltliteServer *pSrv, ChunkStore *pStore,
                           DoltliteConn *fd, const char *zHexHash){
  ProllyHash hash;
  u8 *pData = 0;
  int nData = 0;
  int rc;

  if( (int)strlen(zHexHash) != PROLLY_HASH_SIZE*2 ){
    sendBadRequest(fd);
    return;
  }

  if( doltliteHexToHash(zHexHash, &hash)!=SQLITE_OK ){
    sendBadRequest(fd);
    return;
  }

  rc = chunkStoreGet(pStore, &hash, &pData, &nData);
  if( rc==SQLITE_NOTFOUND ){
    sendNotFound(fd);
    return;
  }
  if( rc!=SQLITE_OK ){
    sendSqliteError(fd, rc);
    return;
  }
  if( nData<0 || (i64)nData>MAX_RESPONSE_BYTES ){
    sqlite3_free(pData);
    sendPayloadTooLarge(fd);
    return;
  }
  if( nData>0 && remoteSrvRespReserve(pSrv, nData)!=SQLITE_OK ){
    sqlite3_free(pData);
    sendResponseBudgetExceeded(fd);
    return;
  }

  sendOkOwned(fd, pData, nData, nData);
}

static int remoteSrvStoreChunkBatch(
  ChunkStore *pStore,
  const u8 *pBody,
  int nBody
){
  int offset = 0;
  int rc;

  while( offset<nBody ){
    u32 len;
    ProllyHash declared;
    ProllyHash computed;

    if( nBody-offset < PROLLY_HASH_SIZE+4 ){
      rc = SQLITE_PROTOCOL;
      goto store_error;
    }
    memcpy(declared.data, pBody+offset, PROLLY_HASH_SIZE);
    offset += PROLLY_HASH_SIZE;

    len = (u32)pBody[offset]
        | ((u32)pBody[offset+1] << 8)
        | ((u32)pBody[offset+2] << 16)
        | ((u32)pBody[offset+3] << 24);
    offset += 4;

    if( (i64)len > MAX_CHUNK_BYTES
     || len > (u32)(nBody - offset) ){
      rc = SQLITE_PROTOCOL;
      goto store_error;
    }

    prollyHashCompute(pBody+offset, (int)len, &computed);
    if( prollyHashCompare(&declared, &computed)!=0 ){
      rc = SQLITE_PROTOCOL;
      goto store_error;
    }
    rc = chunkStorePutHashed(pStore, pBody+offset, (int)len, &computed);
    if( rc!=SQLITE_OK ) goto store_error;
    offset += (int)len;
  }

  return remoteSrvCommitPending(pStore);

store_error:
  chunkStoreRollback(pStore);
  return rc;
}

static void handlePostChunks(ChunkStore *pStore, DoltliteConn *fd,
                             const u8 *pBody, int nBody){
  int rc = remoteSrvStoreChunkBatch(pStore, pBody, nBody);
  if( rc==SQLITE_PROTOCOL ){
    sendBadRequest(fd);
    return;
  }
  if( rc!=SQLITE_OK ){
    sendSqliteError(fd, rc);
    return;
  }

  sendOk(fd, 0, 0);
}

static void handleGetRefs(DoltliteServer *pSrv, ChunkStore *pStore,
                          DoltliteConn *fd){
  u8 *pData = 0;
  int nData = 0;
  int rc;

  if( prollyHashIsEmpty(refsTableGetHash(&pStore->refs)) ){
    sendNotFound(fd);
    return;
  }

  rc = chunkStoreGet(pStore, refsTableGetHash(&pStore->refs), &pData, &nData);
  if( rc==SQLITE_NOTFOUND ){
    sendNotFound(fd);
    return;
  }
  if( rc!=SQLITE_OK ){
    sendSqliteError(fd, rc);
    return;
  }
  if( nData<0 || (i64)nData>MAX_RESPONSE_BYTES ){
    sqlite3_free(pData);
    sendPayloadTooLarge(fd);
    return;
  }
  if( nData>0 && remoteSrvRespReserve(pSrv, nData)!=SQLITE_OK ){
    sqlite3_free(pData);
    sendResponseBudgetExceeded(fd);
    return;
  }

  sendOkOwned(fd, pData, nData, nData);
}

/* One ref update put to the pre-receive hook. zMessage carries the first
** line the hook printed back to the client. */
typedef struct RemoteSrvHook RemoteSrvHook;
struct RemoteSrvHook {
  const char *zProgram;
  int timeoutMs;
  const char *zDb;
  const char *zDbPath;
  const char *zKid;
  char zMessage[SERVER_HOOK_MESSAGE_MAX];
};

#ifndef _WIN32
static int remoteSrvMakePipe(int aFd[2]){
  if( pipe(aFd)!=0 ) return -1;
  if( fcntl(aFd[0], F_SETFD, FD_CLOEXEC)!=0
   || fcntl(aFd[1], F_SETFD, FD_CLOEXEC)!=0 ){
    close(aFd[0]);
    close(aFd[1]);
    return -1;
  }
  return 0;
}

static void remoteSrvCloseFrom(int lowFd, long maxFd){
#if defined(__FreeBSD__) || defined(__OpenBSD__) || defined(__NetBSD__)
  (void)maxFd;
  closefrom(lowFd);
#else
  long fd;
#if defined(__linux__) && defined(SYS_close_range)
  if( syscall(SYS_close_range, (unsigned int)lowFd, ~0U, 0U)==0 ){
    return;
  }
#endif
  if( maxFd<=0 || maxFd>65536 ) maxFd = 65536;
  if( maxFd<1024 ) maxFd = 1024;
  for(fd=lowFd; fd<maxFd; fd++){
    close((int)fd);
  }
#endif
}

/* Runs the hook with azEnv and waits for it. Returns 0 only when it exited
** with status 0 inside the time allowed: a hook that cannot be started,
** crashes or hangs must not let the push through. */
static int remoteSrvRunHook(RemoteSrvHook *p, char **azEnv){
  char *azArg[2];
  char aBuf[512];
  struct pollfd pfd;
  int aIn[2], aOut[2];
  int nMsg = 0, bLine = 0, bEof = 0, bTimedOut = 0, status = 0, bReaped = 0;
  long maxFd = sysconf(_SC_OPEN_MAX);
  i64 deadline = doltliteMonotonicMs() + p->timeoutMs;
  pid_t pid;

  if( remoteSrvMakePipe(aIn)!=0 ) return 1;
  if( remoteSrvMakePipe(aOut)!=0 ){
    close(aIn[0]);
    close(aIn[1]);
    return 1;
  }
  azArg[0] = (char*)p->zProgram;
  azArg[1] = 0;
  pid = fork();
  if( pid<0 ){
    close(aIn[0]);
    close(aIn[1]);
    close(aOut[0]);
    close(aOut[1]);
    return 1;
  }
  if( pid==0 ){
    /* Only async-signal-safe calls from here: other threads of the server
    ** may have held any lock at the fork. */
    int inFd = aIn[0];
    int outFd = aOut[1];
    int bPipeOnFd2 = (aIn[0]==2 || aIn[1]==2 || aOut[0]==2 || aOut[1]==2);
    setpgid(0, 0);
    /* Relocate pipe ends above fd 2 before dup2 so closed 0/1/2 in a daemon
    ** cannot cause collisions or leave FD_CLOEXEC set when old==new. */
    if( inFd<=2 ){
      inFd = fcntl(inFd, F_DUPFD, 3);
      if( inFd<0 ) _exit(127);
    }
    if( outFd<=2 ){
      outFd = fcntl(outFd, F_DUPFD, 3);
      if( outFd<0 ) _exit(127);
    }
    if( dup2(inFd, 0)<0 ) _exit(127);
    if( dup2(outFd, 1)<0 ) _exit(127);
    if( bPipeOnFd2 ) close(2);
    remoteSrvCloseFrom(3, maxFd);
    execve(p->zProgram, azArg, azEnv);
    _exit(127);
  }
  (void)setpgid(pid, pid);
  close(aIn[0]);
  close(aIn[1]);
  close(aOut[1]);
  pfd.fd = aOut[0];
  pfd.events = POLLIN;
  while( !bEof ){
    i64 left = deadline - doltliteMonotonicMs();
    int n;
    if( left<=0 ){
      bTimedOut = 1;
      break;
    }
    pfd.revents = 0;
    n = doltlitePoll(&pfd, 1, (int)(left>1000 ? 1000 : left));
    if( n<0 && errno!=EINTR ) break;
    if( n<=0 ) continue;
    n = (int)read(aOut[0], aBuf, sizeof(aBuf));
    if( n<0 ){
      if( errno==EINTR ) continue;
      break;
    }
    if( n==0 ){
      bEof = 1;
    }else{
      int i;
      for(i=0; i<n && !bLine; i++){
        char c = aBuf[i];
        if( c=='\n' || c=='\r' ){
          bLine = 1;
        }else if( nMsg<SERVER_HOOK_MESSAGE_MAX-1 ){
          /* The message goes into a JSON string unescaped. */
          if( c=='"' ) c = '\'';
          if( c=='\\' ) c = '/';
          p->zMessage[nMsg++] = (c>=0x20 && c<0x7f) ? c : ' ';
        }
      }
    }
  }
  close(aOut[0]);
  p->zMessage[nMsg] = 0;
  if( !bEof ){
    kill(-pid, SIGKILL);
    kill(pid, SIGKILL);
    while( waitpid(pid, &status, 0)<0 && errno==EINTR ){}
    if( bTimedOut || doltliteMonotonicMs()>=deadline ){
      sqlite3_snprintf(sizeof(p->zMessage), p->zMessage,
                       "pre-receive hook timed out");
    }
    return 1;
  }
  while( !bReaped ){
    pid_t r = waitpid(pid, &status, WNOHANG);
    if( r==pid ){
      bReaped = 1;
    }else if( r<0 && errno!=EINTR ){
      return 1;
    }else if( doltliteMonotonicMs()>=deadline ){
      kill(-pid, SIGKILL);
      kill(pid, SIGKILL);
      while( waitpid(pid, &status, 0)<0 && errno==EINTR ){}
      sqlite3_snprintf(sizeof(p->zMessage), p->zMessage,
                       "pre-receive hook timed out");
      return 1;
    }else{
      sqlite3_sleep(5);
    }
  }
  return !(WIFEXITED(status) && WEXITSTATUS(status)==0);
}

/* Asks the hook about the update of zRef that installing pBlob would make.
** The caller holds the store lock, so the old commit reported is the one
** the install replaces. SQLITE_AUTH refuses the push. */
static int remoteSrvPreReceive(
  ChunkStore *pStore,
  RemoteSrvHook *p,
  const char *zRef,
  int bForce,
  const u8 *pBlob,
  int nBlob
){
  static const char *const azOwn[] = {
    "DOLTLITE_DB=", "DOLTLITE_DB_PATH=", "DOLTLITE_REF=", "DOLTLITE_BRANCH=",
    "DOLTLITE_TAG=", "DOLTLITE_OLD=", "DOLTLITE_NEW=", "DOLTLITE_FORCE=",
    "DOLTLITE_KID="
  };
  const char *zName = zRef + (zRef[0]==':');
  int bTag = strncmp(zName, "tag:", 4)==0 && zName[4];
  ChunkStore view;
  ProllyHash oldHash, newHash;
  char zOld[PROLLY_HASH_SIZE*2+1];
  char zNew[PROLLY_HASH_SIZE*2+1];
  char *azSet[ArraySize(azOwn)];
  char **azEnv = 0;
  int nEnv = 0, nKeep = 0, i, j, rc;

  if( bTag ) zName += 4;
  memset(&view, 0, sizeof(view));
  memset(azSet, 0, sizeof(azSet));
  zOld[0] = 0;
  zNew[0] = 0;
  rc = chunkStoreLoadRefsFromBlob(&view, pBlob, nBlob);
  if( rc!=SQLITE_OK ){
    chunkStoreClose(&view);
    return rc;
  }
  if( (bTag ? chunkStoreFindTag(pStore, zName, &oldHash)
            : chunkStoreFindBranch(pStore, zName, &oldHash))==SQLITE_OK ){
    doltliteHashToHex(&oldHash, zOld);
  }
  if( (bTag ? chunkStoreFindTag(&view, zName, &newHash)
            : chunkStoreFindBranch(&view, zName, &newHash))==SQLITE_OK ){
    doltliteHashToHex(&newHash, zNew);
  }
  chunkStoreClose(&view);

  azSet[0] = sqlite3_mprintf("DOLTLITE_DB=%s", p->zDb);
  azSet[1] = sqlite3_mprintf("DOLTLITE_DB_PATH=%s", p->zDbPath);
  azSet[2] = sqlite3_mprintf("DOLTLITE_REF=refs/%s/%s",
                             bTag ? "tags" : "heads", zName);
  azSet[3] = sqlite3_mprintf("DOLTLITE_BRANCH=%s", bTag ? "" : zName);
  azSet[4] = sqlite3_mprintf("DOLTLITE_TAG=%s", bTag ? zName : "");
  azSet[5] = sqlite3_mprintf("DOLTLITE_OLD=%s", zOld);
  azSet[6] = sqlite3_mprintf("DOLTLITE_NEW=%s", zNew);
  azSet[7] = sqlite3_mprintf("DOLTLITE_FORCE=%d", bForce ? 1 : 0);
  azSet[8] = sqlite3_mprintf("DOLTLITE_KID=%s", p->zKid ? p->zKid : "");
  while( environ && environ[nEnv] ) nEnv++;
  azEnv = sqlite3_malloc64(
      (sqlite3_uint64)(nEnv + ArraySize(azOwn) + 1)*sizeof(char*));
  rc = azEnv ? SQLITE_OK : SQLITE_NOMEM;
  for(i=0; i<ArraySize(azOwn); i++){
    if( !azSet[i] ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ){
    for(i=0; i<nEnv; i++){
      for(j=0; j<ArraySize(azOwn); j++){
        if( strncmp(environ[i], azOwn[j], strlen(azOwn[j]))==0 ) break;
      }
      if( j==ArraySize(azOwn) ) azEnv[nKeep++] = environ[i];
    }
    for(i=0; i<ArraySize(azOwn); i++) azEnv[nKeep++] = azSet[i];
    azEnv[nKeep] = 0;
    p->zMessage[0] = 0;
    if( remoteSrvRunHook(p, azEnv) ){
      if( !p->zMessage[0] ){
        sqlite3_snprintf(sizeof(p->zMessage), p->zMessage,
                         "push refused by the pre-receive hook");
      }
      rc = SQLITE_AUTH;
    }
  }
  for(i=0; i<ArraySize(azOwn); i++) sqlite3_free(azSet[i]);
  sqlite3_free(azEnv);
  return rc;
}
#else
static int remoteSrvPreReceive(
  ChunkStore *pStore, RemoteSrvHook *p, const char *zRef, int bForce,
  const u8 *pBlob, int nBlob
){
  (void)pStore; (void)zRef; (void)bForce; (void)pBlob; (void)nBlob;
  sqlite3_snprintf(sizeof(p->zMessage), p->zMessage,
                   "pre-receive hooks are not supported on Windows");
  return SQLITE_AUTH;
}
#endif

static int remoteSrvLockAndForceRefresh(ChunkStore *pStore){
  int nBusy = 0;
  int rc;
  do {
    rc = chunkStoreLockAndRefresh(pStore);
  }while( rc==SQLITE_BUSY && remoteSrvBusyRetry(nBusy++) );
  if( rc==SQLITE_OK ){
    rc = chunkStoreForceRefresh(pStore);
    if( rc==SQLITE_CANTOPEN || rc==SQLITE_NOTADB ) rc = SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) chunkStoreUnlock(pStore);
  return rc;
}

static int remoteSrvStoreHasPendingWork(const ChunkStore *pStore){
  return pStore->staging.nPending > 0
      || pStore->staging.nRecentUncommitted > 0
      || prollyHashCompare(&pStore->refs.refsHash,
                           &pStore->refs.committedRefsHash) != 0;
}

static int remoteSrvPersistRefs(ChunkStore *pStore){
  int rc;
  int bHasRefs;
  if( !remoteSrvStoreHasPendingWork(pStore) ){
    return SQLITE_OK;
  }
  rc = remoteSrvLockAndForceRefresh(pStore);
  if( rc!=SQLITE_OK ) return rc;
  if( !remoteSrvStoreHasPendingWork(pStore) ){
    chunkStoreUnlock(pStore);
    return SQLITE_OK;
  }
  bHasRefs = !prollyHashIsEmpty(&pStore->refs.refsHash)
          || !prollyHashIsEmpty(&pStore->refs.committedRefsHash)
          || pStore->refs.nBranches>0
          || pStore->refs.nTags>0
          || pStore->refs.nRemotes>0
          || pStore->refs.nTracking>0
          || pStore->refs.nSequences>0;
  if( bHasRefs ){
    rc = chunkStoreSerializeRefs(pStore);
  }
  if( rc==SQLITE_OK ){
    rc = remoteSrvCommitPending(pStore);
  }else{
    chunkStoreRollback(pStore);
  }
  chunkStoreUnlock(pStore);
  return rc;
}

static int remoteSrvApplyRefsLocked(ChunkStore *pStore, const char *zBranch,
                                    int bForce, const u8 *pBody, int nBody,
                                    int *pbMissing, RemoteSrvHook *pHook){
  ProllyHash refsHash;
  int rc;

  if( nBody<=0 ) return SQLITE_ERROR;
  rc = doltliteValidateScopedRefsUpdate(pStore, pBody, nBody, zBranch,
                                        bForce, pbMissing);
  if( rc==SQLITE_OK ){
    prollyHashCompute(pBody, nBody, &refsHash);
    if( prollyHashCompare(refsTableGetHash(&pStore->refs), &refsHash)==0 ){
      return SQLITE_OK;
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteValidateRefsTargetGraph(pStore, pBody, nBody, zBranch,
                                         pbMissing);
    if( rc==SQLITE_CORRUPT && *pbMissing ) rc = SQLITE_BUSY_SNAPSHOT;
  }
  if( rc==SQLITE_OK && pHook ){
    rc = remoteSrvPreReceive(pStore, pHook, zBranch, bForce, pBody, nBody);
  }
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(pStore);
    return rc;
  }
  rc = doltliteInstallPushedRefsBlob(pStore, pBody, nBody, zBranch);
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(pStore);
    return rc;
  }
  return remoteSrvCommitPending(pStore);
}

static int remoteSrvApplyRefs(ChunkStore *pStore, const char *zBranch,
                              int bForce, const u8 *pBody, int nBody,
                              int *pbMissing, RemoteSrvHook *pHook){
  int rc;
  if( nBody<=0 ) return SQLITE_ERROR;
  rc = remoteSrvLockAndForceRefresh(pStore);
  if( rc!=SQLITE_OK ) return rc;
  rc = remoteSrvApplyRefsLocked(pStore, zBranch, bForce, pBody, nBody,
                                pbMissing, pHook);
  chunkStoreUnlock(pStore);
  return rc;
}

static int remoteSrvApplyRefsIf(
  ChunkStore *pStore,
  const ProllyHash *pExpectedRefsHash,
  const char *zBranch,
  int bForce,
  const u8 *pBody,
  int nBody,
  int *pbMissing,
  RemoteSrvHook *pHook
){
  u8 *pMerged = 0;
  int nMerged = 0;
  int rc;
  if( nBody<=0 ) return SQLITE_ERROR;
  rc = remoteSrvLockAndForceRefresh(pStore);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(refsTableGetHash(&pStore->refs), pExpectedRefsHash)!=0 ){
    rc = doltliteMergeScopedRefsUpdate(pStore, pExpectedRefsHash, pBody, nBody,
                                      zBranch, bForce, &pMerged, &nMerged,
                                      pbMissing);
    if( rc==SQLITE_OK ){
      rc = remoteSrvApplyRefsLocked(pStore, zBranch, bForce, pMerged, nMerged,
                                    pbMissing, pHook);
    }
  }else{
    rc = remoteSrvApplyRefsLocked(pStore, zBranch, bForce, pBody, nBody,
                                  pbMissing, pHook);
  }
  sqlite3_free(pMerged);
  chunkStoreUnlock(pStore);
  return rc;
}

/* Parse [u16 branchLen][branch][u8 force]; *pzBranch is owned. */
static int remoteSrvParseRefsPrefix(
  const u8 *pBody, int nBody,
  char **pzBranch, int *pbForce, const u8 **ppRest, int *pnRest
){
  int nBranch;
  *pzBranch = 0;
  if( nBody < 3 ) return SQLITE_ERROR;
  nBranch = pBody[0] | (pBody[1] << 8);
  if( 2 + nBranch + 1 > nBody ) return SQLITE_ERROR;
  *pzBranch = sqlite3_mprintf("%.*s", nBranch, (const char*)pBody + 2);
  if( !*pzBranch ) return SQLITE_NOMEM;
  *pbForce = pBody[2 + nBranch] ? 1 : 0;
  *ppRest = pBody + 2 + nBranch + 1;
  *pnRest = nBody - (2 + nBranch + 1);
  return SQLITE_OK;
}

/* 409 + BUSY_SNAPSHOT keeps older clients retrying; the code tells newer
** ones to rescan below chunks this server already holds. */
static void remoteSrvSendRefsError(
  DoltliteConn *fd, int rc, int bMissing, RemoteSrvHook *pHook
){
  if( rc==SQLITE_AUTH && pHook ){
    sendStructuredError(fd, 403, "Forbidden", "rejected", rc, pHook->zMessage);
    return;
  }
  if( rc==SQLITE_BUSY_SNAPSHOT && bMissing ){
    sendStructuredError(fd, 409, "Conflict", "missing_chunks", rc,
                        "remote is missing chunks of the pushed history; "
                        "retry the push");
    return;
  }
  sendSqliteError(fd, rc);
}

static void handlePutRefs(ChunkStore *pStore, DoltliteConn *fd,
                          const u8 *pBody, int nBody, RemoteSrvHook *pHook){
  int bMissing = 0;
  char *zBranch = 0;
  int bForce = 0;
  const u8 *pRest = 0;
  int nRest = 0;
  int rc;

  rc = remoteSrvParseRefsPrefix(pBody, nBody, &zBranch, &bForce,
                                &pRest, &nRest);
  if( rc!=SQLITE_OK || nRest<=0 ){
    sqlite3_free(zBranch);
    sendBadRequest(fd);
    return;
  }

  rc = remoteSrvApplyRefs(pStore, zBranch, bForce, pRest, nRest, &bMissing,
                          pHook);
  sqlite3_free(zBranch);
  if( rc!=SQLITE_OK ){
    remoteSrvSendRefsError(fd, rc, bMissing, pHook);
    return;
  }

  sendOk(fd, 0, 0);
}

static void handlePutRefsIf(ChunkStore *pStore, DoltliteConn *fd,
                            const u8 *pBody, int nBody, RemoteSrvHook *pHook){
  int bMissing = 0;
  ProllyHash expectedRefsHash;
  char *zBranch = 0;
  int bForce = 0;
  const u8 *pRest = 0;
  int nRest = 0;
  int rc;

  rc = remoteSrvParseRefsPrefix(pBody, nBody, &zBranch, &bForce,
                                &pRest, &nRest);
  if( rc!=SQLITE_OK || nRest<=PROLLY_HASH_SIZE ){
    sqlite3_free(zBranch);
    sendBadRequest(fd);
    return;
  }
  memcpy(expectedRefsHash.data, pRest, PROLLY_HASH_SIZE);

  rc = remoteSrvApplyRefsIf(pStore, &expectedRefsHash, zBranch, bForce,
                            pRest + PROLLY_HASH_SIZE,
                            nRest - PROLLY_HASH_SIZE, &bMissing, pHook);
  sqlite3_free(zBranch);
  if( rc!=SQLITE_OK ){
    remoteSrvSendRefsError(fd, rc, bMissing, pHook);
    return;
  }

  sendOk(fd, 0, 0);
}

int doltliteRemoteSrvCommitPendingForTest(ChunkStore *pStore){
  return remoteSrvCommitPending(pStore);
}

int doltliteRemoteSrvStoreChunkBatchForTest(
  ChunkStore *pStore, const u8 *pBody, int nBody
){
  return remoteSrvStoreChunkBatch(pStore, pBody, nBody);
}

int doltliteRemoteSrvApplyScopedRefsForTest(
  ChunkStore *pStore,
  const char *zBranch,
  int bForce,
  const u8 *pBody,
  int nBody
){
  int bMissing = 0;
  return remoteSrvApplyRefs(pStore, zBranch, bForce, pBody, nBody, &bMissing,
                            0);
}

int doltliteRemoteSrvApplyRefsForTest(
  ChunkStore *pStore, const u8 *pBody, int nBody
){
  /* Install/rollback path only; scope validation is covered separately. */
  int rc;
  if( nBody<=0 ) return SQLITE_ERROR;
  rc = chunkStoreInstallRefsBlob(pStore, pBody, nBody);
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(pStore);
    return rc;
  }
  return remoteSrvCommitPending(pStore);
}

static void handleCommit(ChunkStore *pStore, DoltliteConn *fd){
  int rc;

  rc = remoteSrvPersistRefs(pStore);
  if( rc!=SQLITE_OK ){
    sendSqliteError(fd, rc);
    return;
  }

  sendOk(fd, 0, 0);
}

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
static int remoteDbAcquire(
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

static void remoteDbRelease(DoltliteServer *pSrv, RemoteDbHandle *h){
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

enum RemoteSrvRoute {
  REMOTE_ROUTE_BAD_METHOD = 0,
  REMOTE_ROUTE_NOT_FOUND,
  REMOTE_ROUTE_GET_ROOT,
  REMOTE_ROUTE_GET_CHUNK,
  REMOTE_ROUTE_GET_REFS,
  REMOTE_ROUTE_POST_HAS_CHUNKS,
  REMOTE_ROUTE_POST_GET_CHUNKS,
  REMOTE_ROUTE_POST_CHUNKS,
  REMOTE_ROUTE_POST_COMMIT,
  REMOTE_ROUTE_PUT_REFS,
  REMOTE_ROUTE_PUT_REFS_IF
};

static int classifyRemoteRoute(const char *zMethod, const char *zEndpoint){
  if( strcmp(zMethod, "GET")==0 ){
    if( strcmp(zEndpoint, "root")==0 ) return REMOTE_ROUTE_GET_ROOT;
    if( strncmp(zEndpoint, "chunk/", 6)==0 ) return REMOTE_ROUTE_GET_CHUNK;
    if( strcmp(zEndpoint, "refs")==0 ) return REMOTE_ROUTE_GET_REFS;
    return REMOTE_ROUTE_NOT_FOUND;
  }
  if( strcmp(zMethod, "POST")==0 ){
    if( strcmp(zEndpoint, "has-chunks")==0 ) return REMOTE_ROUTE_POST_HAS_CHUNKS;
    if( strcmp(zEndpoint, "get-chunks")==0 ) return REMOTE_ROUTE_POST_GET_CHUNKS;
    if( strcmp(zEndpoint, "chunks")==0 ) return REMOTE_ROUTE_POST_CHUNKS;
    if( strcmp(zEndpoint, "commit")==0 ) return REMOTE_ROUTE_POST_COMMIT;
    return REMOTE_ROUTE_NOT_FOUND;
  }
  if( strcmp(zMethod, "PUT")==0 ){
    if( strcmp(zEndpoint, "refs")==0 ) return REMOTE_ROUTE_PUT_REFS;
    if( strcmp(zEndpoint, "refs-if")==0 ) return REMOTE_ROUTE_PUT_REFS_IF;
    return REMOTE_ROUTE_NOT_FOUND;
  }
  return REMOTE_ROUTE_BAD_METHOD;
}

static void handleRequest(
  DoltliteServer *pSrv,
  DoltliteConn *fd,
  char *zPrefix,
  int nPrefix,
  int nHeader,
  u8 *pBody,
  int nBody,
  int requestStatus
){
  char zMethod[16];
  char zPath[512];
  char zDbName[256];
  char zEndpoint[256];
  ChunkStore *pStore = 0;
  RemoteDbHandle *pHandle = 0;
  char zDbPath[1024];
  int rc;
  int route;
  int isReadOnlyEndpoint = 0;
  int isHasChunksEndpoint = 0;
  int isCommitEndpoint = 0;
  int exists = 0;
  int contentLength = 0;
  int contentRc = 0;
  sqlite3_vfs *pVfs;
  RemoteSrvPending pending;
  RemoteSrvHook hook;
  RemoteSrvHook *pHook = 0;
  char zAuth[1024];
  char zHookPath[1024];
  char *zKid = 0;

  if( requestStatus!=200 ){
    if( requestStatus==401 ) sendUnauthorized(fd);
    else if( requestStatus==413 ) sendPayloadTooLarge(fd);
    else sendBadRequest(fd);
    return;
  }
  rc = parseRequestHeaders(zPrefix, nPrefix, nHeader,
                           zMethod, sizeof(zMethod),
                           zPath, sizeof(zPath),
                           zAuth, sizeof(zAuth),
                           &contentLength, &contentRc);
  if( rc!=0 || contentRc!=0 || contentLength!=nBody ){
    sendBadRequest(fd);
    return;
  }

  if( parsePath(zPath, zDbName, sizeof(zDbName),
                zEndpoint, sizeof(zEndpoint))!=0 ){
    sendNotFound(fd);
    return;
  }
  if( !isSafeDbName(zDbName) ){
    sendNotFound(fd);
    return;
  }

  route = classifyRemoteRoute(zMethod, zEndpoint);
  if( route==REMOTE_ROUTE_BAD_METHOD ){
    sendBadRequest(fd);
    return;
  }
  if( route==REMOTE_ROUTE_NOT_FOUND ){
    sendNotFound(fd);
    return;
  }

  if( strlen(pSrv->zDir) + 1 + strlen(zDbName) >= sizeof(zDbPath) ){
    sendBadRequest(fd);
    return;
  }
  sqlite3_snprintf(sizeof(zDbPath), zDbPath, "%s/%s", pSrv->zDir, zDbName);
  isHasChunksEndpoint = (route==REMOTE_ROUTE_POST_HAS_CHUNKS);
  isCommitEndpoint = (route==REMOTE_ROUTE_POST_COMMIT);
  isReadOnlyEndpoint = (route==REMOTE_ROUTE_GET_ROOT
                     || route==REMOTE_ROUTE_GET_CHUNK
                     || route==REMOTE_ROUTE_GET_REFS
                     || route==REMOTE_ROUTE_POST_HAS_CHUNKS
                     || route==REMOTE_ROUTE_POST_GET_CHUNKS);
  pVfs = sqlite3_vfs_find(0);
  rc = pVfs->xAccess(pVfs, zDbPath, SQLITE_ACCESS_EXISTS, &exists);
  if( rc!=SQLITE_OK ){
    sendSqliteError(fd, rc);
    return;
  }
  if( exists
   && remoteSrvCanonicalizeDbName(pSrv->zDir, zDbName, sizeof(zDbName),
                                  zDbPath, sizeof(zDbPath))!=SQLITE_OK ){
    sendBadRequest(fd);
    return;
  }
  if( !exists && isHasChunksEndpoint ){
    handleHasChunks(pSrv, 0, fd, pBody, nBody);
    return;
  }
  if( !exists && (isReadOnlyEndpoint || isCommitEndpoint) ){
    sendNotFound(fd);
    return;
  }

  if( pSrv->zPreReceive
   && (route==REMOTE_ROUTE_PUT_REFS || route==REMOTE_ROUTE_PUT_REFS_IF) ){
    /* The hook is told which key pushed. The accept thread only kept the
    ** verdict, so the token is read again for its key id. */
    if( pSrv->authKeysDir
     && doltliteCredsVerifyBearer(zAuth, pSrv->audience, pSrv->authKeysDir,
                                  (long)time(NULL), &zKid)!=0 ){
      sqlite3_free(zKid);
      sendUnauthorized(fd);
      return;
    }
    memset(&hook, 0, sizeof(hook));
    hook.zProgram = pSrv->zPreReceive;
    hook.timeoutMs = pSrv->preReceiveTimeoutMs;
    hook.zKid = zKid;
    pHook = &hook;
  }

  rc = remoteDbAcquire(pSrv, zDbPath, !isReadOnlyEndpoint,
                       !isReadOnlyEndpoint && !isCommitEndpoint, &pHandle);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zKid);
    if( isCommitEndpoint && rc==SQLITE_CANTOPEN ){
      int stillExists = 0;
      if( pVfs->xAccess(pVfs, zDbPath, SQLITE_ACCESS_EXISTS,
                        &stillExists)==SQLITE_OK && !stillExists ){
        sendNotFound(fd);
        return;
      }
    }
    sendSqliteError(fd, rc);
    return;
  }
  pStore = &pHandle->store;
  if( pHook ){
    const char *zHookDbPath = pHandle->zPath;
    const char *zSlash = strrchr(zHookDbPath, '/');
    hook.zDb = (zSlash && zSlash[1]) ? zSlash + 1 : zDbName;
    hook.zDbPath = zHookDbPath;
    if( pVfs->xFullPathname(pVfs, zHookDbPath, sizeof(zHookPath), zHookPath)
          ==SQLITE_OK ){
      hook.zDbPath = zHookPath;
    }
  }

  memset(&pending, 0, sizeof(pending));
  pending.pSrv = pSrv;
  remotesrvPending = &pending;

  switch( route ){
    case REMOTE_ROUTE_GET_ROOT:
      handleGetRoot(pStore, fd);
      break;
    case REMOTE_ROUTE_GET_CHUNK:
      handleGetChunk(pSrv, pStore, fd, zEndpoint + 6);
      break;
    case REMOTE_ROUTE_GET_REFS:
      handleGetRefs(pSrv, pStore, fd);
      break;
    case REMOTE_ROUTE_POST_HAS_CHUNKS:
      handleHasChunks(pSrv, pStore, fd, pBody, nBody);
      break;
    case REMOTE_ROUTE_POST_GET_CHUNKS:
      handleGetChunks(pSrv, pStore, fd, pBody, nBody);
      break;
    case REMOTE_ROUTE_POST_CHUNKS:
      handlePostChunks(pStore, fd, pBody, nBody);
      break;
    case REMOTE_ROUTE_POST_COMMIT:
      handleCommit(pStore, fd);
      break;
    case REMOTE_ROUTE_PUT_REFS:
      handlePutRefs(pStore, fd, pBody, nBody, pHook);
      break;
    case REMOTE_ROUTE_PUT_REFS_IF:
      handlePutRefsIf(pStore, fd, pBody, nBody, pHook);
      break;
    default:
      sendNotFound(fd);
      break;
  }

  remotesrvPending = 0;
  remoteDbRelease(pSrv, pHandle);
  sqlite3_free(zKid);
  if( pending.failRc ){
    sqlite3_free(pending.pBody);
    remoteSrvRespRelease(pSrv, pending.nBodyAlloc);
    if( pending.failRc==SQLITE_BUSY ){
      sendResponseBudgetExceeded(fd);
    }else{
      sendSqliteError(fd, pending.failRc);
    }
  }else if( pending.nHeader>0 ){
    const u8 *pRespBody = pending.pBody ? pending.pBody : pending.aSmallBody;
    remoteSrvWriteResponse(pSrv, fd, pending.zHeader, pending.nHeader,
                           pRespBody, pending.nBody);
    sqlite3_free(pending.pBody);
    remoteSrvRespRelease(pSrv, pending.nBodyAlloc);
  }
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
  if( pthread_cond_init(&pSrv->workReady, 0)!=0 ){
    serverCleanup(pSrv);
    return SQLITE_ERROR;
  }
  pSrv->condInit = 1;
  pSrv->aPending = sqlite3_malloc(sizeof(PendingConn) * SERVER_PENDING_MAX);
  if( !pSrv->aPending ){
    serverCleanup(pSrv);
    return SQLITE_NOMEM;
  }
  for(i=0; i<SERVER_PENDING_MAX; i++) pSrv->aPending[i].fd = -1;

  if( zBindAddr==0 || zBindAddr[0]=='\0' ){
    zBindAddr = "127.0.0.1";
  }
  if( inet_pton(AF_INET, zBindAddr, &bindIn)!=1 ){
    serverCleanup(pSrv);
    return SQLITE_ERROR;
  }

  pSrv->zDir = dupStr(o->zDir);
  if( !pSrv->zDir ){
    serverCleanup(pSrv);
    return SQLITE_NOMEM;
  }

  if( o->authKeysDir && o->authKeysDir[0] ){
    if( !o->audience || !o->audience[0] ){
      serverCleanup(pSrv);
      return SQLITE_ERROR;
    }
    if( doltliteCredsValidateAuthDir(o->authKeysDir)!=0 ){
      serverCleanup(pSrv);
      return SQLITE_ERROR;
    }
    pSrv->authKeysDir = dupStr(o->authKeysDir);
    if( !pSrv->authKeysDir ){ serverCleanup(pSrv); return SQLITE_NOMEM; }
  }
  if( o->audience && o->audience[0] ){
    pSrv->audience = dupStr(o->audience);
    if( !pSrv->audience ){ serverCleanup(pSrv); return SQLITE_NOMEM; }
  }
  if( hasCert != hasKey ){
    serverCleanup(pSrv);
    return SQLITE_ERROR;
  }
  if( hasCert ){
    pSrv->tls = doltliteTlsServerNew(o->certFile, o->keyFile);
    if( !pSrv->tls ){ serverCleanup(pSrv); return SQLITE_ERROR; }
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

  if( doltliteNetInit()!=0 ){ serverCleanup(pSrv); return SQLITE_ERROR; }
  pSrv->listenFd = (int)socket(AF_INET, SOCK_STREAM, 0);
  if( pSrv->listenFd < 0 ){ serverCleanup(pSrv); return SQLITE_ERROR; }

  setsockopt(pSrv->listenFd, SOL_SOCKET, SO_REUSEADDR, (const char*)&opt, sizeof(opt));

  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr = bindIn;
  addr.sin_port = htons((u16)o->port);

  if( bind(pSrv->listenFd, (struct sockaddr*)&addr, sizeof(addr)) < 0 ){
    serverCleanup(pSrv);
    return SQLITE_ERROR;
  }
  if( listen(pSrv->listenFd, SERVER_LISTEN_BACKLOG) < 0 ){
    serverCleanup(pSrv);
    return SQLITE_ERROR;
  }
  if( doltliteSocketSetBlocking(pSrv->listenFd, 0)!=0 ){
    serverCleanup(pSrv);
    return SQLITE_ERROR;
  }

  addrLen = sizeof(addr);
  if( getsockname(pSrv->listenFd, (struct sockaddr*)&addr, &addrLen)==0 ){
    pSrv->port = ntohs(addr.sin_port);
  }else{
    pSrv->port = o->port;
  }

  pSrv->running = 1;
  if( serverStartWorkers(pSrv)!=SQLITE_OK ){
    serverCleanup(pSrv);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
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
    rc = remoteSrvGrowBuf(&p->pBody, &p->nBodyAlloc, nAlloc);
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

static int pendingHeaderEnd(const char *aBuf, int nBuf){
  int i;
  for(i=0; i+3<nBuf; i++){
    if( aBuf[i]=='\r' && aBuf[i+1]=='\n'
     && aBuf[i+2]=='\r' && aBuf[i+3]=='\n' ){
      return i + 4;
    }
  }
  return 0;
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
    nHeader = pendingHeaderEnd(p->aBuf, p->nBuf);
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

int doltliteRemoteSrvInitForTest(
  const DoltliteServeOpts *o,
  int *pMutexInit,
  int *pCondInit
){
  DoltliteServer server;
  int rc;

  rc = serverInit(&server, o);
  *pMutexInit = server.mutexInit;
  *pCondInit = server.condInit;
  if( rc==SQLITE_OK ){
    serverRequestStop(&server);
    serverJoinWorkers(&server);
  }
  serverCleanup(&server);
  return rc;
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
  DoltliteServer server;
  int rc;

  *pNonBlock = 0;
  rc = serverInit(&server, o);
  if( rc==SQLITE_OK ){
    *pNonBlock = doltliteSocketIsNonBlocking(server.listenFd);
    serverRequestStop(&server);
    serverJoinWorkers(&server);
  }
  serverCleanup(&server);
  return rc;
}

int doltliteServeOpts(const DoltliteServeOpts *o){
  DoltliteServer server;
  int rc;

  rc = serverInit(&server, o);
  if( rc!=SQLITE_OK ) return rc;

  serverLoop(&server);
  serverRequestStop(&server);
  serverJoinWorkers(&server);
  serverCleanup(&server);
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
      serverRequestStop(pSrv);
      serverJoinWorkers(pSrv);
      serverCleanup(pSrv);
      sqlite3_free(pSrv);
      return 0;
    }
  }

  if( pthread_create(&pSrv->thread, 0, serverThreadEntry, pSrv)!=0 ){
    serverRequestStop(pSrv);
    serverJoinWorkers(pSrv);
    serverCleanup(pSrv);
    sqlite3_free(pSrv);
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
  serverRequestStop(pServer);
  pthread_join(pServer->thread, 0);
  serverJoinWorkers(pServer);
  serverCleanup(pServer);
  sqlite3_free(pServer);
}

int doltliteServerPort(DoltliteServer *pServer){
  return pServer ? pServer->port : 0;
}

#endif
#endif
