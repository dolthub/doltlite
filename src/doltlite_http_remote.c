
#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_remote.h"
#include "doltlite_commit.h"
#include "doltlite_creds.h"
#include "doltlite_net.h"
#include "doltlite_parse.h"
#ifdef DOLTLITE_HAVE_AUTH
#include "doltlite_tls.h"
#endif
#include <string.h>
#include <stdio.h>
#include <stdlib.h>
#ifndef _WIN32
#include <errno.h>
#endif

#ifdef DOLTLITE_HAVE_AUTH
typedef DoltliteConn HttpConn;
#else
typedef struct HttpConn HttpConn;
#endif

typedef struct HttpRemote HttpRemote;
struct HttpRemote {
  DoltliteRemote base;
  char *zHost;
  int port;
  int useTls;
  int timeoutMs;
  i64 retryDeadlineMs;
  char *zBasePath;
#if !defined(__EMSCRIPTEN__)
  HttpConn *pConn;
#endif

#ifdef DOLTLITE_HAVE_AUTH
  DoltliteCreds *cred;
  char *zAudience;      /* JWT audience */
  sqlite3 *db;
  int authState;
  int authResolved;
#endif

  u8 *pUploadBuf;
  i64 nUploadBuf;
  i64 nUploadBufAlloc;

  u8 *pPendingRefs;
  int nPendingRefs;
  ProllyHash expectedRefsHash;
  u8 hasExpectedRefsHash;
  char *zPushBranch;
  int bPushForce;
  char *zLastError;
};

static int httpPrepareAuth(HttpRemote*, const char*, const char*);

#define HTTP_RESP_MAX_BYTES ((i64)1024 * 1024 * 1024)
#define HTTP_HEADER_MAX_BYTES ((i64)64 * 1024)
#define HTTP_MAX_INTERIM_RESPONSES 8
#define HTTP_UPLOAD_BATCH_MAX ((i64)32 * 1024 * 1024)
#define HTTP_TIMEOUT_MS 30000
#define HTTP_BUSY_RETRY_MAX 20
#define HTTP_BUSY_RETRY_MS 50

static int httpBusyRetry(int nBusy){
  if( nBusy>=HTTP_BUSY_RETRY_MAX ) return 0;
  sqlite3_sleep(HTTP_BUSY_RETRY_MS);
  return 1;
}

static void httpClearLastError(HttpRemote *p){
  sqlite3_free(p->zLastError);
  p->zLastError = 0;
}

static void httpSetLastError(HttpRemote *p, const char *zMsg){
  httpClearLastError(p);
  if( zMsg && zMsg[0] ){
    p->zLastError = sqlite3_mprintf("%s", zMsg);
  }
}

static char *httpJsonStringField(const u8 *p, int n, const char *zKey){
  char zNeedle[64];
  int nNeedle;
  int i;
  if( !p || n<=0 || !zKey ) return 0;
  sqlite3_snprintf(sizeof(zNeedle), zNeedle, "\"%s\"", zKey);
  nNeedle = (int)strlen(zNeedle);
  for(i=0; i+nNeedle<n; i++){
    int j, k, start, end;
    if( memcmp(p+i, zNeedle, (size_t)nNeedle)!=0 ) continue;
    j = i + nNeedle;
    while( j<n && (p[j]==' ' || p[j]=='\t' || p[j]=='\r' || p[j]=='\n') ) j++;
    if( j>=n || p[j]!=':' ) continue;
    j++;
    while( j<n && (p[j]==' ' || p[j]=='\t' || p[j]=='\r' || p[j]=='\n') ) j++;
    if( j>=n || p[j]!='"' ) continue;
    start = ++j;
    while( j<n && p[j]!='"' ){
      if( p[j]=='\\' ) j++;
      j++;
    }
    if( j>=n ) return 0;
    end = j;
    {
      char *z = sqlite3_malloc(end - start + 1);
      if( !z ) return 0;
      /* Emitted bodies are plain ASCII (no escapes). */
      for(k=0; k<end-start; k++) z[k] = (char)p[start+k];
      z[end-start] = 0;
      return z;
    }
  }
  return 0;
}

static int httpJsonIntField(const u8 *p, int n, const char *zKey, int *pOut){
  char zNeedle[64];
  int nNeedle;
  int i;
  if( !p || n<=0 || !zKey || !pOut ) return 0;
  sqlite3_snprintf(sizeof(zNeedle), zNeedle, "\"%s\"", zKey);
  nNeedle = (int)strlen(zNeedle);
  for(i=0; i+nNeedle<n; i++){
    int j;
    uint64_t value;
    int neg = 0;
    if( memcmp(p+i, zNeedle, (size_t)nNeedle)!=0 ) continue;
    j = i + nNeedle;
    while( j<n && (p[j]==' ' || p[j]=='\t' || p[j]=='\r' || p[j]=='\n') ) j++;
    if( j>=n || p[j]!=':' ) continue;
    j++;
    while( j<n && (p[j]==' ' || p[j]=='\t' || p[j]=='\r' || p[j]=='\n') ) j++;
    if( j<n && p[j]=='-' ){ neg = 1; j++; }
    if( j>=n || p[j]<'0' || p[j]>'9' ) continue;
    {
      int k = j;
      while( k<n && p[k]>='0' && p[k]<='9' ) k++;
      if( doltliteParseDecimal((const char*)p+j, (const char*)p+k,
                              0x7fffffff, &value)!=DOLTLITE_DECIMAL_OK ){
        return 0;
      }
      *pOut = neg ? -(int)value : (int)value;
      return 1;
    }
  }
  return 0;
}

/* Map HTTP status to an SQLite code; stash xErrMsg. */
static int httpMapError(
  HttpRemote *p,
  int status,
  const u8 *pResp,
  int nResp
){
  char *zCode = 0;
  char *zMsg = 0;
  int sqliteRc = 0;
  int hasSqlite = 0;
  int rc;

  httpClearLastError(p);
  if( pResp && nResp>0 && pResp[0]=='{' ){
    zCode = httpJsonStringField(pResp, nResp, "code");
    zMsg = httpJsonStringField(pResp, nResp, "message");
    hasSqlite = httpJsonIntField(pResp, nResp, "sqlite", &sqliteRc);
  }

  if( zMsg ){
    httpSetLastError(p, zMsg);
  }else if( pResp && nResp>0 && pResp[0]!='{' ){
    /* Plain-text body from older servers. */
    char *zPlain = sqlite3_malloc(nResp + 1);
    if( zPlain ){
      memcpy(zPlain, pResp, (size_t)nResp);
      zPlain[nResp] = 0;
      while( nResp>0 && (zPlain[nResp-1]=='\n' || zPlain[nResp-1]=='\r') ){
        zPlain[--nResp] = 0;
      }
      if( zPlain[0] ) httpSetLastError(p, zPlain);
      sqlite3_free(zPlain);
    }
  }

  if( (zCode && strcmp(zCode, "working_set")==0)
   || (hasSqlite && sqliteRc==SQLITE_LOCKED) ){
    rc = SQLITE_LOCKED;
    if( !p->zLastError ){
      httpSetLastError(p,
        "remote branch has uncommitted changes and cannot be overwritten by push");
    }
  }else if( (zCode && strcmp(zCode, "busy")==0)
         || (hasSqlite && sqliteRc==SQLITE_BUSY
             && !(zCode && strcmp(zCode, "refs_changed")==0)) ){
    rc = SQLITE_BUSY;
    if( !p->zLastError ){
      httpSetLastError(p, "database is locked by another connection");
    }
  }else if( zCode && strcmp(zCode, "missing_chunks")==0 ){
    rc = SQLITE_BUSY_SNAPSHOT;
    p->base.bForceResumeScan = 1;
    if( !p->zLastError ){
      httpSetLastError(p,
        "remote is missing chunks of the pushed history; retry the push");
    }
  }else if( (zCode && strcmp(zCode, "refs_changed")==0)
         || (hasSqlite && sqliteRc==SQLITE_BUSY_SNAPSHOT)
         || status==409 ){
    rc = SQLITE_BUSY_SNAPSHOT;
    if( !p->zLastError ){
      httpSetLastError(p, "remote refs changed; pull and retry");
    }
  }else if( status==401 || status==403
         || (zCode && (strcmp(zCode, "unauthorized")==0
                    || strcmp(zCode, "forbidden")==0))
         || (hasSqlite && sqliteRc==SQLITE_AUTH) ){
    /* 403 is auth failure; SQLite has no authz code. */
    rc = SQLITE_AUTH;
    if( !p->zLastError ){
      httpSetLastError(p, status==403 ? "forbidden" : "unauthorized");
    }
  }else if( status==404
         || (zCode && strcmp(zCode, "not_found")==0)
         || (hasSqlite && sqliteRc==SQLITE_NOTFOUND) ){
    rc = SQLITE_NOTFOUND;
    if( !p->zLastError ) httpSetLastError(p, "not found");
  }else if( status==413
         || (zCode && strcmp(zCode, "toobig")==0)
         || (hasSqlite && sqliteRc==SQLITE_TOOBIG) ){
    rc = SQLITE_TOOBIG;
    if( !p->zLastError ) httpSetLastError(p, "payload too large");
  }else if( (zCode && strcmp(zCode, "non_ff")==0)
         || (hasSqlite && sqliteRc==SQLITE_CONSTRAINT) ){
    rc = SQLITE_CONSTRAINT;
    if( !p->zLastError ){
      httpSetLastError(p,
        "not a fast-forward of the remote branch (use force to overwrite)");
    }
  }else if( hasSqlite && sqliteRc!=0 ){
    rc = sqliteRc;
  }else if( status>=500 ){
    rc = SQLITE_IOERR;
    if( !p->zLastError ) httpSetLastError(p, "remote server error");
  }else{
    rc = SQLITE_ERROR;
    if( !p->zLastError ) httpSetLastError(p, "remote request failed");
  }

  sqlite3_free(zCode);
  sqlite3_free(zMsg);
  return rc;
}

static int httpHeaderNameEquals(
  const u8 *zName,
  int nName,
  const char *zExpected
){
  int nExpected = (int)strlen(zExpected);
  return nName==nExpected
      && sqlite3_strnicmp((const char*)zName, zExpected, nExpected)==0;
}

char *doltliteHttpFormatHostHeader(const char *zHost, int port, int useTls){
  int isDefaultPort;
  int needsBrackets;
  if( !zHost ) return 0;
  isDefaultPort = useTls ? (port == 443) : (port == 80);
  needsBrackets = strchr(zHost, ':') != 0 && zHost[0] != '[';
  if( isDefaultPort ){
    return sqlite3_mprintf(needsBrackets ? "[%s]" : "%s", zHost);
  }
  return sqlite3_mprintf(needsBrackets ? "[%s]:%d" : "%s:%d", zHost, port);
}

static int httpRequestInterrupted(void *pArg){
  return doltliteRemoteInterrupted(&((HttpRemote*)pArg)->base);
}

#ifdef DOLTLITE_HAVE_AUTH
#define httpConnOpen(P,M) doltliteConnOpenTimeout( \
    (P)->zHost,(P)->port,(P)->useTls,(M), \
    (P)->base.db ? httpRequestInterrupted : 0,(P))
#define httpConnWriteAll(C,B,N) doltliteConnWriteAll((C),(B),(N))
#define httpConnRead(C,B,N) doltliteConnRead((C),(B),(N))
#define httpConnSetTimeout(C,M,I) doltliteConnSetIdleTimeout((C),(M),(I))
#define httpConnTimeoutRemaining(C) doltliteConnTimeoutRemaining((C))
#define httpConnIsStale(C) doltliteConnIsStale((C))
#define httpConnClose(C) doltliteConnClose((C))
#else
struct HttpConn {
  int fd;
  HttpRemote *remote;
  i64 deadlineMs;
  int timeoutMs;
  int timedOut;
};

static int httpConnApplyDeadline(HttpConn *pConn){
  i64 remaining = pConn->deadlineMs - doltliteMonotonicMs();
  if( httpRequestInterrupted(pConn->remote) ) return 1;
  if( remaining<=0 ){ pConn->timedOut = 1; return 1; }
  if( pConn->remote->base.db ) return 0;
  if( remaining>0x7fffffff ) remaining = 0x7fffffff;
  return doltliteSocketSetTimeout(pConn->fd, (int)remaining);
}

static HttpConn *httpConnOpen(HttpRemote *remote, int timeoutMs){
  char zPort[16];
  i64 deadlineMs = doltliteMonotonicMs() + timeoutMs;
  int fd;
  HttpConn *pConn;

  if( remote->useTls ) return 0;
  sqlite3_snprintf(sizeof(zPort), zPort, "%d", remote->port);
  fd = doltliteTcpConnect(remote->zHost, zPort, timeoutMs,
      remote->base.db ? httpRequestInterrupted : 0, remote);
  if( fd<0 ) return 0;
  if( remote->base.db && doltliteSocketSetBlocking(fd, 0)!=0 ){
    doltliteCloseSocket(fd);
    return 0;
  }
#if !defined(_WIN32) && defined(SO_NOSIGPIPE)
  {
    int one = 1;
    setsockopt(fd, SOL_SOCKET, SO_NOSIGPIPE, &one, sizeof(one));
  }
#endif

  pConn = sqlite3_malloc(sizeof(HttpConn));
  if( !pConn ){
    doltliteCloseSocket(fd);
    return 0;
  }
  memset(pConn, 0, sizeof(*pConn));
  pConn->fd = fd;
  pConn->remote = remote;
  pConn->deadlineMs = deadlineMs;
  if( httpConnApplyDeadline(pConn)!=0 ){
    doltliteCloseSocket(fd);
    sqlite3_free(pConn);
    return 0;
  }
  return pConn;
}

static int httpConnSetTimeout(HttpConn *pConn, int timeoutMs, int initialMs){
  pConn->timeoutMs = timeoutMs;
  pConn->timedOut = 0;
  pConn->deadlineMs = initialMs>0 ? doltliteMonotonicMs() + initialMs : 0;
  if( initialMs<=0 ) return doltliteSocketSetTimeout(pConn->fd, 0);
  return httpConnApplyDeadline(pConn);
}

static int httpSocketInterrupted(void){
#ifdef _WIN32
  return WSAGetLastError()==WSAEINTR;
#else
  return errno==EINTR;
#endif
}

static int httpConnWait(HttpConn *pConn, short events){
  doltlite_pollfd pfd;
  int rc;
  pfd.fd = pConn->fd;
  pfd.events = events;
  rc = doltlitePollUntil(&pfd, pConn->deadlineMs,
                          httpRequestInterrupted, pConn->remote);
  if( rc==0 ) pConn->timedOut = 1;
  return rc<=0;
}

static int httpConnWriteAll(HttpConn *pConn, const void *pBuf, int nBuf){
  const char *z = (const char*)pBuf;
  int nSent = 0;
  int flags = 0;
#ifdef MSG_NOSIGNAL
  flags = MSG_NOSIGNAL;
#endif
  while( nSent<nBuf ){
    int n;
    if( httpConnApplyDeadline(pConn)!=0 ) return 1;
    n = send(pConn->fd, z+nSent, nBuf-nSent, flags);
    if( n<0 && httpSocketInterrupted() ) continue;
    if( n<0 && pConn->remote->base.db && doltliteSocketWouldBlock(pConn->fd) ){
      if( httpConnWait(pConn, POLLOUT) ) return 1;
      continue;
    }
    if( n<=0 ){
      pConn->timedOut = n<0 && doltliteSocketTimedOut();
      return 1;
    }
    if( pConn->timeoutMs ) pConn->deadlineMs = doltliteMonotonicMs() + pConn->timeoutMs;
    nSent += n;
  }
  return 0;
}

static int httpConnRead(HttpConn *pConn, void *pBuf, int nBuf){
  int n;
  for(;;){
    if( httpConnApplyDeadline(pConn)!=0 ) return -1;
    n = recv(pConn->fd, (char*)pBuf, nBuf, 0);
    if( n<0 && httpSocketInterrupted() ) continue;
    if( n<0 && pConn->remote->base.db && doltliteSocketWouldBlock(pConn->fd) ){
      if( httpConnWait(pConn, POLLIN) ) return -1;
      continue;
    }
    if( n>0 && pConn->timeoutMs ) pConn->deadlineMs = doltliteMonotonicMs() + pConn->timeoutMs;
    else if( n<0 ) pConn->timedOut = doltliteSocketTimedOut();
    return n;
  }
}

static int httpConnTimeoutRemaining(HttpConn *pConn){
  i64 remaining = pConn->deadlineMs - doltliteMonotonicMs();
  if( pConn->timedOut || remaining<=0 ) return 0;
  return remaining>0x7fffffff ? 0x7fffffff : (int)remaining;
}

static int httpConnIsStale(HttpConn *pConn){
  return !pConn || doltliteSocketPollIdle(pConn->fd, 0);
}

static void httpConnClose(HttpConn *pConn){
  if( pConn ){
    doltliteCloseSocket(pConn->fd);
    sqlite3_free(pConn);
  }
}
#endif

typedef struct HttpResponseInfo HttpResponseInfo;
struct HttpResponseInfo {
  int status;
  int bodyStart;
  int contentLength;
  int chunked;
  int closeConnection;
};

static int httpHeaderValueHasToken(
  const u8 *zValue,
  int nValue,
  const char *zToken
){
  int i = 0;
  int nToken = (int)strlen(zToken);
  while( i<nValue ){
    int start;
    int end;
    while( i<nValue && (zValue[i]==' ' || zValue[i]=='\t' || zValue[i]==',') ){
      i++;
    }
    start = i;
    while( i<nValue && zValue[i]!=',' ) i++;
    end = i;
    while( end>start && (zValue[end-1]==' ' || zValue[end-1]=='\t') ) end--;
    if( end-start==nToken
     && sqlite3_strnicmp((const char*)zValue+start, zToken, nToken)==0 ){
      return 1;
    }
  }
  return 0;
}

static int httpParseResponseHeaders(
  const u8 *pRaw,
  int nRaw,
  HttpResponseInfo *pInfo
){
  int i = 0;
  int seenContentLength = 0;
  int seenTransferEncoding = 0;
  int isHttp11 = 0;
  int statusStart;
  int statusEnd;
  int versionEnd;
  uint64_t value;

  memset(pInfo, 0, sizeof(*pInfo));
  pInfo->bodyStart = -1;
  pInfo->contentLength = -1;

  while( i<nRaw && pRaw[i]!=' ' && pRaw[i]!='\r' && pRaw[i]!='\n' ) i++;
  if( i>=nRaw || pRaw[i]!=' ' ) return SQLITE_PROTOCOL;
  versionEnd = i;
  if( versionEnd==8 && memcmp(pRaw, "HTTP/1.1", 8)==0 ){
    isHttp11 = 1;
  }else{
    pInfo->closeConnection = 1;
  }
  statusStart = ++i;
  while( i<nRaw && pRaw[i]!=' ' && pRaw[i]!='\r' && pRaw[i]!='\n' ) i++;
  statusEnd = i;
  if( statusEnd-statusStart!=3
   || doltliteParseDecimal(
        (const char*)pRaw+statusStart, (const char*)pRaw+statusEnd,
        999, &value)!=DOLTLITE_DECIMAL_OK
   || value<100 ){
    return SQLITE_PROTOCOL;
  }
  pInfo->status = (int)value;

  while( i+1<nRaw && !(pRaw[i]=='\r' && pRaw[i+1]=='\n') ) i++;
  if( i+1>=nRaw ) return SQLITE_PROTOCOL;
  i += 2;
  while( i<nRaw ){
    int lineStart = i;
    int lineEnd;
    int colon;
    int valueStart;
    int valueEnd;
    int parseRc;

    if( i+1<nRaw && pRaw[i]=='\r' && pRaw[i+1]=='\n' ){
      pInfo->bodyStart = i + 2;
      break;
    }
    while( i+1<nRaw && !(pRaw[i]=='\r' && pRaw[i+1]=='\n') ) i++;
    if( i+1>=nRaw ) return SQLITE_PROTOCOL;
    lineEnd = i;
    i += 2;

    colon = lineStart;
    while( colon<lineEnd && pRaw[colon]!=':' ) colon++;
    if( colon==lineStart || colon==lineEnd ) continue;

    valueStart = colon + 1;
    while( valueStart<lineEnd
        && (pRaw[valueStart]==' ' || pRaw[valueStart]=='\t') ){
      valueStart++;
    }
    valueEnd = lineEnd;
    while( valueEnd>valueStart
        && (pRaw[valueEnd-1]==' ' || pRaw[valueEnd-1]=='\t') ){
      valueEnd--;
    }

    if( httpHeaderNameEquals(
          pRaw+lineStart, colon-lineStart, "Content-Length") ){
      if( seenContentLength ) return SQLITE_PROTOCOL;
      seenContentLength = 1;
      parseRc = doltliteParseDecimal(
          (const char*)pRaw+valueStart, (const char*)pRaw+valueEnd,
          (uint64_t)HTTP_RESP_MAX_BYTES, &value);
      if( parseRc!=DOLTLITE_DECIMAL_OK ){
        return parseRc==DOLTLITE_DECIMAL_RANGE
             ? SQLITE_TOOBIG : SQLITE_PROTOCOL;
      }
      pInfo->contentLength = (int)value;
    }else if( httpHeaderNameEquals(
                 pRaw+lineStart, colon-lineStart, "Transfer-Encoding") ){
      if( seenTransferEncoding ) return SQLITE_PROTOCOL;
      seenTransferEncoding = 1;
      if( valueEnd-valueStart!=7
       || sqlite3_strnicmp((const char*)pRaw+valueStart, "chunked", 7)!=0 ){
        return SQLITE_PROTOCOL;
      }
      pInfo->chunked = 1;
    }else if( httpHeaderNameEquals(
                 pRaw+lineStart, colon-lineStart, "Connection")
           && httpHeaderValueHasToken(
                pRaw+valueStart, valueEnd-valueStart, "close") ){
      pInfo->closeConnection = 1;
    }
  }

  if( pInfo->bodyStart<0 ) return SQLITE_PROTOCOL;
  if( seenTransferEncoding ){
    if( seenContentLength || !isHttp11 ) return SQLITE_PROTOCOL;
  }
  if( (pInfo->status>=100 && pInfo->status<200) || pInfo->status==204 ){
    if( seenTransferEncoding || pInfo->contentLength>0 ){
      return SQLITE_PROTOCOL;
    }
    pInfo->contentLength = 0;
    if( pInfo->status==101 ) pInfo->closeConnection = 1;
  }else if( pInfo->status==304 ){
    pInfo->contentLength = 0;
    pInfo->chunked = 0;
  }
  return SQLITE_OK;
}

typedef enum HttpChunkedState HttpChunkedState;
enum HttpChunkedState {
  HTTP_CHUNK_SIZE_HEX = 0,
  HTTP_CHUNK_SIZE_BWS,
  HTTP_CHUNK_EXT,
  HTTP_CHUNK_SIZE_LF,
  HTTP_CHUNK_DATA,
  HTTP_CHUNK_DATA_CR,
  HTTP_CHUNK_DATA_LF,
  HTTP_CHUNK_TRAILER_LINE,
  HTTP_CHUNK_TRAILER_LF,
  HTTP_CHUNK_DONE
};

typedef struct HttpChunkedParser HttpChunkedParser;
struct HttpChunkedParser {
  HttpChunkedState state;
  uint64_t chunkSize;
  i64 chunkRemain;
  i64 totalBody;
  i64 lineBytes;
  i64 trailerBytes;
  int hasHexDigit;
  int trailerLineLen;
  int trailerHasColon;
};

static void httpChunkedInit(HttpChunkedParser *p){
  memset(p, 0, sizeof(*p));
  p->state = HTTP_CHUNK_SIZE_HEX;
}

static int httpHexDigit(u8 c){
  if( c>='0' && c<='9' ) return (int)(c - '0');
  if( c>='a' && c<='f' ) return 10 + (int)(c - 'a');
  if( c>='A' && c<='F' ) return 10 + (int)(c - 'A');
  return -1;
}

static int httpChunkedAppend(
  u8 **ppOut,
  i64 *pnOut,
  i64 *pnAlloc,
  const u8 *pData,
  i64 nData
){
  if( nData<=0 ) return SQLITE_OK;
  if( *pnOut + nData > HTTP_RESP_MAX_BYTES ) return SQLITE_TOOBIG;
  if( *pnOut + nData > *pnAlloc ){
    i64 nNew = *pnAlloc ? *pnAlloc : 4096;
    u8 *pNew;
    while( nNew < *pnOut + nData ){
      if( nNew >= HTTP_RESP_MAX_BYTES / 2 ){
        nNew = HTTP_RESP_MAX_BYTES;
        break;
      }
      nNew *= 2;
    }
    if( nNew < *pnOut + nData ) nNew = *pnOut + nData;
    pNew = sqlite3_realloc64(*ppOut, (sqlite3_uint64)nNew);
    if( !pNew ) return SQLITE_NOMEM;
    *ppOut = pNew;
    *pnAlloc = nNew;
  }
  memcpy(*ppOut + *pnOut, pData, (size_t)nData);
  *pnOut += nData;
  return SQLITE_OK;
}

static int httpChunkedFeed(
  HttpChunkedParser *p,
  const u8 *pIn,
  int nIn,
  u8 **ppOut,
  i64 *pnOut,
  i64 *pnAlloc
){
  int i = 0;
  if( nIn<0 ) return SQLITE_PROTOCOL;
  while( i<nIn ){
    u8 c = pIn[i];
    switch( p->state ){
      case HTTP_CHUNK_SIZE_HEX: {
        int d = httpHexDigit(c);
        p->lineBytes++;
        if( p->lineBytes > HTTP_HEADER_MAX_BYTES ) return SQLITE_TOOBIG;
        if( d>=0 ){
          uint64_t maxChunk = (uint64_t)(HTTP_RESP_MAX_BYTES - p->totalBody);
          if( (uint64_t)d > maxChunk
           || p->chunkSize > (maxChunk - (uint64_t)d) / 16 ){
            return SQLITE_TOOBIG;
          }
          p->chunkSize = p->chunkSize * 16 + (uint64_t)d;
          p->hasHexDigit = 1;
        }else if( c=='\r' ){
          if( !p->hasHexDigit ) return SQLITE_PROTOCOL;
          p->state = HTTP_CHUNK_SIZE_LF;
        }else if( c==';' ){
          if( !p->hasHexDigit ) return SQLITE_PROTOCOL;
          p->state = HTTP_CHUNK_EXT;
        }else if( c==' ' || c=='\t' ){
          if( !p->hasHexDigit ) return SQLITE_PROTOCOL;
          p->state = HTTP_CHUNK_SIZE_BWS;
        }else{
          return SQLITE_PROTOCOL;
        }
        i++;
        break;
      }
      case HTTP_CHUNK_SIZE_BWS: {
        p->lineBytes++;
        if( p->lineBytes > HTTP_HEADER_MAX_BYTES ) return SQLITE_TOOBIG;
        if( c==' ' || c=='\t' ){
          /* continue skipping BWS before ';' */
        }else if( c==';' ){
          p->state = HTTP_CHUNK_EXT;
        }else{
          return SQLITE_PROTOCOL;
        }
        i++;
        break;
      }
      case HTTP_CHUNK_EXT: {
        p->lineBytes++;
        if( p->lineBytes > HTTP_HEADER_MAX_BYTES ) return SQLITE_TOOBIG;
        if( c=='\r' ){
          p->state = HTTP_CHUNK_SIZE_LF;
        }else if( c=='\n' ){
          return SQLITE_PROTOCOL;
        }
        i++;
        break;
      }
      case HTTP_CHUNK_SIZE_LF: {
        p->lineBytes++;
        if( p->lineBytes > HTTP_HEADER_MAX_BYTES ) return SQLITE_TOOBIG;
        if( c!='\n' ) return SQLITE_PROTOCOL;
        if( p->chunkSize==0 ){
          p->trailerBytes = 0;
          p->trailerLineLen = 0;
          p->trailerHasColon = 0;
          p->state = HTTP_CHUNK_TRAILER_LINE;
        }else{
          p->chunkRemain = (i64)p->chunkSize;
          p->state = HTTP_CHUNK_DATA;
        }
        i++;
        break;
      }
      case HTTP_CHUNK_DATA: {
        i64 nAvail = (i64)(nIn - i);
        i64 nTake = nAvail < p->chunkRemain ? nAvail : p->chunkRemain;
        int rc = httpChunkedAppend(ppOut, pnOut, pnAlloc, pIn + i, nTake);
        if( rc!=SQLITE_OK ) return rc;
        p->totalBody += nTake;
        p->chunkRemain -= nTake;
        i += (int)nTake;
        if( p->chunkRemain==0 ) p->state = HTTP_CHUNK_DATA_CR;
        break;
      }
      case HTTP_CHUNK_DATA_CR: {
        if( c!='\r' ) return SQLITE_PROTOCOL;
        p->state = HTTP_CHUNK_DATA_LF;
        i++;
        break;
      }
      case HTTP_CHUNK_DATA_LF: {
        if( c!='\n' ) return SQLITE_PROTOCOL;
        p->chunkSize = 0;
        p->hasHexDigit = 0;
        p->lineBytes = 0;
        p->state = HTTP_CHUNK_SIZE_HEX;
        i++;
        break;
      }
      case HTTP_CHUNK_TRAILER_LINE: {
        p->trailerBytes++;
        if( p->trailerBytes > HTTP_HEADER_MAX_BYTES ) return SQLITE_TOOBIG;
        if( c=='\r' ){
          p->state = HTTP_CHUNK_TRAILER_LF;
        }else if( c=='\n' ){
          return SQLITE_PROTOCOL;
        }else{
          if( c==':' && p->trailerLineLen>0 ) p->trailerHasColon = 1;
          p->trailerLineLen++;
        }
        i++;
        break;
      }
      case HTTP_CHUNK_TRAILER_LF: {
        p->trailerBytes++;
        if( p->trailerBytes > HTTP_HEADER_MAX_BYTES ) return SQLITE_TOOBIG;
        if( c!='\n' ) return SQLITE_PROTOCOL;
        if( p->trailerLineLen==0 ){
          p->state = HTTP_CHUNK_DONE;
        }else{
          if( !p->trailerHasColon ) return SQLITE_PROTOCOL;
          p->trailerLineLen = 0;
          p->trailerHasColon = 0;
          p->state = HTTP_CHUNK_TRAILER_LINE;
        }
        i++;
        break;
      }
      case HTTP_CHUNK_DONE: {
        return SQLITE_PROTOCOL;
      }
    }
  }
  return SQLITE_OK;
}

#if !defined(__EMSCRIPTEN__)
static int readHttpResponse(
  HttpConn *conn,
  int *pStatus,
  u8 **ppBody,
  int *pnBody,
  int *pCloseConnection,
  int *pTransportError,
  int *pReceivedBytes
){
  i64 nAlloc = 4096;
  i64 nUsed = 0;
  i64 nTarget = -1;
  i64 nMax = HTTP_HEADER_MAX_BYTES + HTTP_RESP_MAX_BYTES;
  HttpResponseInfo info;
  HttpChunkedParser chunked;
  u8 *pChunkOut = 0;
  i64 nChunkOut = 0;
  i64 nChunkOutAlloc = 0;
  int headersParsed = 0;
  int nInterim = 0;
  int rc = SQLITE_OK;
  u8 *pBuf = sqlite3_malloc64((sqlite3_uint64)nAlloc);

  memset(&info, 0, sizeof(info));
  *pStatus = 0;
  *ppBody = 0;
  *pnBody = 0;
  *pCloseConnection = 0;
  *pTransportError = 0;
  if( pReceivedBytes ) *pReceivedBytes = 0;
  if( !pBuf ) return SQLITE_NOMEM;

  for(;;){
    int n;
    int nRead;
    if( headersParsed ){
      if( info.chunked ){
        if( chunked.state==HTTP_CHUNK_DONE ) break;
      }else if( nTarget>=0 && nUsed==nTarget ){
        break;
      }
    }
    if( headersParsed && info.chunked ){
      nRead = (int)nAlloc;
      n = httpConnRead(conn, pBuf, nRead);
    }else{
      if( nUsed==nAlloc ){
        u8 *pNew;
        i64 nNew = nAlloc * 2;
        if( nNew>nMax ) nNew = nMax;
        if( nNew<=nAlloc ){
          rc = SQLITE_TOOBIG;
          break;
        }
        pNew = sqlite3_realloc64(pBuf, (sqlite3_uint64)nNew);
        if( !pNew ){
          rc = SQLITE_NOMEM;
          break;
        }
        pBuf = pNew;
        nAlloc = nNew;
      }
      nRead = (int)(nAlloc - nUsed);
      if( nTarget>=0 && nTarget-nUsed<nRead ) nRead = (int)(nTarget-nUsed);
      n = httpConnRead(conn, pBuf+nUsed, nRead);
    }
    if( n<0 ){
      *pTransportError = 1;
      rc = SQLITE_IOERR;
      break;
    }
    if( n==0 ){
      *pCloseConnection = 1;
      if( !headersParsed ){
        *pTransportError = 1;
        rc = SQLITE_PROTOCOL;
      }else if( info.chunked ){
        if( chunked.state!=HTTP_CHUNK_DONE ){
          *pTransportError = 1;
          rc = SQLITE_PROTOCOL;
        }
      }else if( nTarget>=0 && nUsed!=nTarget ){
        *pTransportError = 1;
        rc = SQLITE_PROTOCOL;
      }
      break;
    }
    if( pReceivedBytes ) *pReceivedBytes = 1;

    if( headersParsed && info.chunked ){
      rc = httpChunkedFeed(&chunked, pBuf, n,
                           &pChunkOut, &nChunkOut, &nChunkOutAlloc);
      if( rc!=SQLITE_OK ) break;
      continue;
    }

    nUsed += n;
    if( !headersParsed ){
      while( !headersParsed ){
        int i;
        int found = 0;
        for(i=0; i+3<nUsed; i++){
          if( pBuf[i]=='\r' && pBuf[i+1]=='\n'
           && pBuf[i+2]=='\r' && pBuf[i+3]=='\n' ){
            int hdrEnd = i + 4;
            found = 1;
            if( hdrEnd > HTTP_HEADER_MAX_BYTES ){
              rc = SQLITE_TOOBIG;
              break;
            }
            rc = httpParseResponseHeaders(pBuf, hdrEnd, &info);
            if( rc!=SQLITE_OK ) break;
            if( info.status>=100 && info.status<200 && info.status!=101 ){
              nInterim++;
              if( nInterim > HTTP_MAX_INTERIM_RESPONSES ){
                rc = SQLITE_PROTOCOL;
                break;
              }
              nUsed -= info.bodyStart;
              if( nUsed>0 ){
                memmove(pBuf, pBuf + info.bodyStart, (size_t)nUsed);
              }
              break;
            }
            headersParsed = 1;
            *pCloseConnection = info.closeConnection;
            if( info.chunked ){
              httpChunkedInit(&chunked);
              if( nUsed > info.bodyStart ){
                rc = httpChunkedFeed(&chunked,
                                     pBuf + info.bodyStart,
                                     (int)(nUsed - info.bodyStart),
                                     &pChunkOut, &nChunkOut, &nChunkOutAlloc);
              }
              nUsed = 0;
            }else if( info.contentLength>=0 ){
              nTarget = (i64)info.bodyStart + info.contentLength;
              if( nTarget>nMax ) rc = SQLITE_TOOBIG;
              else if( nUsed>nTarget ) rc = SQLITE_PROTOCOL;
            }else if( nUsed - info.bodyStart > HTTP_RESP_MAX_BYTES ){
              rc = SQLITE_TOOBIG;
            }
            break;
          }
        }
        if( rc!=SQLITE_OK ) break;
        if( !found ){
          if( nUsed>=HTTP_HEADER_MAX_BYTES ) rc = SQLITE_TOOBIG;
          break;
        }
      }
      if( rc!=SQLITE_OK ) break;
    }else if( nTarget<0 && nUsed - info.bodyStart > HTTP_RESP_MAX_BYTES ){
      rc = SQLITE_TOOBIG;
      break;
    }
  }

  if( rc==SQLITE_OK && !headersParsed ) rc = SQLITE_PROTOCOL;
  if( rc==SQLITE_OK && info.chunked && chunked.state!=HTTP_CHUNK_DONE ){
    rc = SQLITE_PROTOCOL;
  }
  if( rc==SQLITE_OK && !info.chunked && info.contentLength<0 ){
    *pCloseConnection = 1;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(pBuf);
    sqlite3_free(pChunkOut);
    return rc;
  }
  *pStatus = info.status;
  if( info.chunked ){
    sqlite3_free(pBuf);
    if( nChunkOut>0 ){
      *ppBody = pChunkOut;
      *pnBody = (int)nChunkOut;
    }else{
      sqlite3_free(pChunkOut);
    }
    return SQLITE_OK;
  }
  {
    i64 nBody = nUsed - info.bodyStart;
    if( info.contentLength>=0 && nBody!=info.contentLength ){
      sqlite3_free(pBuf);
      return SQLITE_PROTOCOL;
    }
    if( nBody>0 ){
      u8 *pOut = sqlite3_malloc64((sqlite3_uint64)nBody);
      if( !pOut ){
        sqlite3_free(pBuf);
        return SQLITE_NOMEM;
      }
      memcpy(pOut, pBuf + info.bodyStart, (size_t)nBody);
      *ppBody = pOut;
      *pnBody = (int)nBody;
    }
  }
  sqlite3_free(pBuf);
  return SQLITE_OK;
}
#endif

static int httpParseResponse(
  const u8 *pRaw,
  int nRaw,
  int *pStatus,
  u8 **ppResp,
  int *pnResp
){
  HttpResponseInfo info;
  const u8 *pCur = pRaw;
  int nCur = nRaw;
  int nInterim = 0;
  int rc;
  int nAvail;
  int nCopy;

  *pStatus = 0;
  *ppResp = 0;
  *pnResp = 0;

  for(;;){
    rc = httpParseResponseHeaders(pCur, nCur, &info);
    if( rc!=SQLITE_OK ) return rc;
    if( info.status>=100 && info.status<200 && info.status!=101 ){
      nInterim++;
      if( nInterim > HTTP_MAX_INTERIM_RESPONSES ) return SQLITE_PROTOCOL;
      pCur += info.bodyStart;
      nCur -= info.bodyStart;
      continue;
    }
    break;
  }
  nAvail = nCur - info.bodyStart;
  if( info.chunked ){
    HttpChunkedParser chunked;
    u8 *pOut = 0;
    i64 nOut = 0;
    i64 nOutAlloc = 0;
    httpChunkedInit(&chunked);
    rc = httpChunkedFeed(&chunked, pCur + info.bodyStart, nAvail,
                         &pOut, &nOut, &nOutAlloc);
    if( rc!=SQLITE_OK || chunked.state!=HTTP_CHUNK_DONE ){
      sqlite3_free(pOut);
      return rc!=SQLITE_OK ? rc : SQLITE_PROTOCOL;
    }
    *pStatus = info.status;
    if( nOut>0 ){
      *ppResp = pOut;
      *pnResp = (int)nOut;
    }else{
      sqlite3_free(pOut);
    }
    return SQLITE_OK;
  }
  nCopy = info.contentLength>=0 ? info.contentLength : nAvail;
  if( info.contentLength>=0 && info.contentLength!=nAvail ){
    return SQLITE_PROTOCOL;
  }
  if( nCopy > HTTP_RESP_MAX_BYTES ) return SQLITE_TOOBIG;
  *pStatus = info.status;
  if( nCopy>0 ){
    *ppResp = sqlite3_malloc(nCopy);
    if( !*ppResp ) return SQLITE_NOMEM;
    memcpy(*ppResp, pCur + info.bodyStart, (size_t)nCopy);
    *pnResp = nCopy;
  }

  return SQLITE_OK;
}

/* Emscripten sockets use WebSockets. Plain HTTP and HTTPS use the host
** stack. SQL needs a synchronous result: XHR where available or a Node
** worker signalled through Atomics.wait. */
#if defined(__EMSCRIPTEN__)
#include <emscripten.h>

EM_JS(int, doltliteWasmHttpSend, (const char *zUrl, const char *zMethod,
                                  const char *zAuth,
                                  const unsigned char *pBody, int nBody,
                                  int timeoutMs), {
  var st = Module.__doltliteHttp || (Module.__doltliteHttp = {});
  st.resp = null;
  var url = UTF8ToString(zUrl);
  var method = UTF8ToString(zMethod);
  var auth = zAuth ? UTF8ToString(zAuth) : "";
  var body = null;
  if (nBody > 0) {
    body = new Uint8Array(nBody);
    body.set(HEAPU8.subarray(pBody, pBody + nBody));
  }
  try {
    if (typeof XMLHttpRequest !== "undefined") {
      var xhr = new XMLHttpRequest();
      xhr.open(method, url, false);
      var binaryString = false;
      try {
        xhr.responseType = "arraybuffer";
      } catch (e) {
        binaryString = true;
      }
      if (xhr.responseType !== "arraybuffer") binaryString = true;
      if (binaryString && xhr.overrideMimeType) {
        xhr.overrideMimeType("text/plain; charset=x-user-defined");
      }
      if (auth) xhr.setRequestHeader("Authorization", auth);
      if (body) xhr.setRequestHeader("Content-Type", "application/octet-stream");
      xhr.send(body);
      if (binaryString) {
        var text = xhr.responseText || "";
        var out = new Uint8Array(text.length);
        for (var i = 0; i < text.length; i++) out[i] = text.charCodeAt(i) & 0xff;
        st.resp = out;
      } else {
        st.resp = xhr.response ? new Uint8Array(xhr.response) : new Uint8Array(0);
      }
      return xhr.status;
    }
    if (typeof require === "function" && typeof SharedArrayBuffer !== "undefined") {
      var maxSab = 1024 * 1024 * 1024;
      if (!st.node) {
        var wt = require("node:worker_threads");
        var src = [
          "const { workerData } = require('node:worker_threads');",
          "const ctl = new Int32Array(workerData.ctl);",
          "const req = workerData.req;",
          "const data = workerData.data;",
          "const maxSab = workerData.maxSab;",
          "const dec = new TextDecoder();",
          "(async function(){ for(;;){",
          "  Atomics.wait(ctl, 0, 0);",
          "  if(Atomics.load(ctl,0) !== 1) continue;",
          "  let status = 0, len = 0, over = 0, bad = 0;",
          "  try {",
          "    const nj = Atomics.load(ctl,4), nb = Atomics.load(ctl,5);",
          "    const spec = JSON.parse(dec.decode(new Uint8Array(req, 0, nj)));",
          "    const opt = { method: spec.method };",
          "    if(spec.timeoutMs > 0 && typeof AbortSignal !== 'undefined'",
          "       && AbortSignal.timeout) opt.signal = AbortSignal.timeout(spec.timeoutMs);",
          "    if(spec.auth) opt.headers = { Authorization: spec.auth };",
          "    if(nb > 0){",
          "      opt.body = Buffer.from(new Uint8Array(req, nj, nb));",
          "      opt.headers = Object.assign({}, opt.headers, {'Content-Type':'application/octet-stream'});",
          "    }",
          "    const r = await fetch(spec.url, opt);",
          "    status = r.status;",
          "    const b = new Uint8Array(await r.arrayBuffer());",
          "    len = b.length;",
          "    if(len > maxSab){ bad = 1; len = 0; }",
          "    else if(len > data.byteLength){ over = 1; }",
          "    else { new Uint8Array(data).set(b); }",
          "  } catch(e){ bad = 1; }",
          "  Atomics.store(ctl,1,status); Atomics.store(ctl,2,len);",
          "  Atomics.store(ctl,3,bad); Atomics.store(ctl,6,over);",
          "  Atomics.store(ctl,0,2); Atomics.notify(ctl,0);",
          "} })();"
        ].join("\n");
        var node = {
          ctl: null,
          ctlSab: null,
          req: new SharedArrayBuffer(8 * 1024 * 1024),
          data: new SharedArrayBuffer(8 * 1024 * 1024),
          src: src,
          wt: wt,
          worker: null,
          spawn: function(newReq, newData) {
            var req = newReq || this.req;
            var data = newData || this.data;
            var ctlSab = new SharedArrayBuffer(32);
            var worker = new this.wt.Worker(this.src, {
              eval: true,
              workerData: { ctl: ctlSab, req: req, data: data, maxSab: maxSab }
            });
            worker.unref();
            var oldWorker = this.worker;
            this.req = req;
            this.data = data;
            this.ctlSab = ctlSab;
            this.ctl = new Int32Array(ctlSab);
            this.worker = worker;
            if (oldWorker) oldWorker.terminate();
          }
        };
        node.spawn(null, null);
        st.node = node;
      }
      var n = st.node;
      var spec = JSON.stringify({ url: url, method: method, auth: auth,
                                  timeoutMs: timeoutMs });
      var enc = new TextEncoder().encode(spec);
      var bodyLen = body ? body.length : 0;
      var reqNeed = enc.length + bodyLen;
      if (reqNeed > maxSab) return 0;
      if (reqNeed > n.req.byteLength) {
        var reqGrow = n.req.byteLength;
        while (reqGrow < reqNeed && reqGrow < maxSab) reqGrow *= 2;
        if (reqGrow > maxSab) reqGrow = maxSab;
        n.spawn(new SharedArrayBuffer(reqGrow), null);
      }
      for (;;) {
        new Uint8Array(n.req).set(enc, 0);
        if (body) new Uint8Array(n.req).set(body, enc.length);
        Atomics.store(n.ctl, 4, enc.length);
        Atomics.store(n.ctl, 5, bodyLen);
        Atomics.store(n.ctl, 6, 0);
        Atomics.store(n.ctl, 0, 1);
        Atomics.notify(n.ctl, 0);
        Atomics.wait(n.ctl, 0, 1);
        var over = Atomics.load(n.ctl, 6);
        var need = Atomics.load(n.ctl, 2);
        var bad = Atomics.load(n.ctl, 3);
        var status = Atomics.load(n.ctl, 1);
        Atomics.store(n.ctl, 0, 0);
        if (over) {
          if (need <= 0 || need > maxSab) return 0;
          var grow = n.data.byteLength;
          while (grow < need && grow < maxSab) grow *= 2;
          if (grow > maxSab) grow = maxSab;
          n.spawn(null, new SharedArrayBuffer(grow));
          continue;
        }
        if (bad || need < 0 || need > maxSab) return 0;
        st.resp = new Uint8Array(need);
        st.resp.set(new Uint8Array(n.data, 0, need));
        return status;
      }
    }
  } catch (e) {
    st.resp = null;
    return 0;
  }
  return 0;
});

EM_JS(int, doltliteWasmHttpRespLen, (void), {
  var st = Module.__doltliteHttp;
  return (st && st.resp) ? st.resp.length : 0;
});

EM_JS(void, doltliteWasmHttpRespTake, (unsigned char *pDest), {
  var st = Module.__doltliteHttp;
  if (st && st.resp) HEAPU8.set(st.resp, pDest);
  if (st) st.resp = null;
});

static int httpRequest(
  HttpRemote *p,
  const char *zMethod,
  const char *zPath,
  const u8 *pBody, i64 nBody,
  int *pStatus,
  u8 **ppResp, int *pnResp
){
  char *zHost;
  char *zUrl;
  char *zAuth = 0;
  int status;
  int nResp;

  *pStatus = 0;
  *ppResp = 0;
  *pnResp = 0;
  httpClearLastError(p);
  if( httpRequestInterrupted(p) ) return SQLITE_INTERRUPT;
  status = httpPrepareAuth(p, zMethod, zPath);
  if( status!=SQLITE_OK ) return status;

  if( nBody > 0x7fffffff ) return SQLITE_TOOBIG;

  zHost = doltliteHttpFormatHostHeader(p->zHost, p->port, p->useTls);
  if( !zHost ) return SQLITE_NOMEM;
  zUrl = sqlite3_mprintf("%s%s%s", p->useTls ? "https://" : "http://",
                         zHost, zPath);
  sqlite3_free(zHost);
  if( !zUrl ) return SQLITE_NOMEM;

#ifdef DOLTLITE_HAVE_AUTH
  if( p->useTls && p->cred ){
    char *jwt = 0;
    if( doltliteCredsBearerToken(p->cred, p->zAudience, &jwt)!=0 || !jwt ){
      sqlite3_free(jwt);
      sqlite3_free(zUrl);
      httpSetLastError(p, "failed to create bearer token");
      return SQLITE_AUTH;
    }
    zAuth = sqlite3_mprintf("Bearer %s", jwt);
    sqlite3_free(jwt);
    if( !zAuth ){ sqlite3_free(zUrl); return SQLITE_NOMEM; }
  }
#endif

  status = doltliteWasmHttpSend(zUrl, zMethod, zAuth, pBody, (int)nBody,
                                p->timeoutMs);
  sqlite3_free(zUrl);
  sqlite3_free(zAuth);
  if( status<=0 ){
    httpSetLastError(p, "could not connect to remote");
    return SQLITE_ERROR;
  }

  nResp = doltliteWasmHttpRespLen();
  if( nResp<0 || (i64)nResp>HTTP_RESP_MAX_BYTES ) return SQLITE_TOOBIG;
  if( nResp>0 ){
    /* One extra byte: callers scan the body as a C string. */
    u8 *pResp = sqlite3_malloc(nResp + 1);
    if( !pResp ) return SQLITE_NOMEM;
    doltliteWasmHttpRespTake(pResp);
    pResp[nResp] = 0;
    *ppResp = pResp;
    *pnResp = nResp;
  }
  *pStatus = status;
  return SQLITE_OK;
}

#else
static void httpDisconnect(HttpRemote *p){
  httpConnClose(p->pConn);
  p->pConn = 0;
}

static int httpTimeout(HttpRemote *p, const char *phase){
  char *message = sqlite3_mprintf("remote %s timed out after %d ms without progress",
                                 phase, p->timeoutMs);
  httpSetLastError(p, message);
  sqlite3_free(message);
  return SQLITE_ERROR;
}

static int httpConnectionLost(HttpRemote *p, int *pTransportError, const char *phase){
  int remaining = p->pConn ? httpConnTimeoutRemaining(p->pConn) : 0;
  *pTransportError = remaining>0;
  p->retryDeadlineMs = doltliteMonotonicMs() + remaining;
  httpDisconnect(p);
  if( httpRequestInterrupted(p) ){
    *pTransportError = 0;
    return SQLITE_INTERRUPT;
  }
  if( !remaining ) return httpTimeout(p, phase);
  httpSetLastError(p, "connection to remote lost");
  return SQLITE_ERROR;
}

static int httpRetryTimeout(HttpRemote *p, i64 deadlineMs){
  i64 remaining = deadlineMs ? deadlineMs-doltliteMonotonicMs() : p->timeoutMs;
  if( remaining<=0 ) return 0;
  return remaining>p->timeoutMs ? p->timeoutMs : (int)remaining;
}

static int httpRequestMayRetry(const char *zMethod, const char *zPath){
  int nPath = (int)strlen(zPath);
  if( sqlite3_stricmp(zMethod, "GET")==0 ) return 1;
  if( sqlite3_stricmp(zMethod, "PUT")==0 ){
    return nPath>=8 && strcmp(zPath+nPath-8, "/refs-if")==0;
  }
  if( sqlite3_stricmp(zMethod, "POST")!=0 ) return 0;
  return (nPath>=11 && strcmp(zPath+nPath-11, "/get-chunks")==0)
      || (nPath>=11 && strcmp(zPath+nPath-11, "/has-chunks")==0)
      || (nPath>=7 && strcmp(zPath+nPath-7, "/chunks")==0)
      || (nPath>=7 && strcmp(zPath+nPath-7, "/commit")==0);
}

static int httpRequestOnce(
  HttpRemote *p,
  const char *zMethod,
  const char *zPath,
  const u8 *pBody, i64 nBody,
  int *pStatus,
  u8 **ppResp, int *pnResp,
  i64 retryDeadlineMs,
  int *pTransportError,
  int *pReusedConn,
  int *pReceivedBytes
){
  char *zAuth = 0;
  char *zHost = 0;
  char *zHdr;
  int closeConnection = 0;
  int reusedConn = 0;
  int receivedBytes = 0;
  i64 connectStart;
  int timeoutMs = httpRetryTimeout(p, retryDeadlineMs);
  int rc = SQLITE_ERROR;

  *pStatus = 0;
  *ppResp = 0;
  *pnResp = 0;
  *pTransportError = 0;
  if( pReusedConn ) *pReusedConn = 0;
  if( pReceivedBytes ) *pReceivedBytes = 0;
  if( httpRequestInterrupted(p) ) return SQLITE_INTERRUPT;
  if( !timeoutMs ){
    httpDisconnect(p);
    return httpTimeout(p, "request");
  }

  if( p->pConn && httpConnIsStale(p->pConn) ){
    httpDisconnect(p);
  }
  if( p->pConn ){
    reusedConn = 1;
  }else{
    connectStart = doltliteMonotonicMs();
    p->pConn = httpConnOpen(p, timeoutMs);
    if( !p->pConn ){
      if( httpRequestInterrupted(p) ) return SQLITE_INTERRUPT;
      httpSetLastError(p, doltliteMonotonicMs()-connectStart>=timeoutMs
          ? "connection to remote timed out" : "could not connect to remote");
      return SQLITE_ERROR;
    }
  }
  if( pReusedConn ) *pReusedConn = reusedConn;
  timeoutMs = httpRetryTimeout(p, retryDeadlineMs);
  if( !timeoutMs ){
    httpDisconnect(p);
    return httpTimeout(p, "request");
  }
  if( httpConnSetTimeout(p->pConn, retryDeadlineMs ? 0 : p->timeoutMs, timeoutMs)!=0 ){
    return httpConnectionLost(p, pTransportError, "request");
  }

#ifdef DOLTLITE_HAVE_AUTH
  if( p->useTls && p->cred ){
    char *jwt = 0;
    if( doltliteCredsBearerToken(p->cred, p->zAudience, &jwt)!=0 || !jwt ){
      sqlite3_free(jwt);
      httpSetLastError(p, "failed to create bearer token");
      return SQLITE_AUTH;
    }
    zAuth = sqlite3_mprintf("Authorization: Bearer %s\r\n", jwt);
    sqlite3_free(jwt);
    if( !zAuth ) return SQLITE_NOMEM;
  }
#endif

  zHost = doltliteHttpFormatHostHeader(p->zHost, p->port, p->useTls);
  if( !zHost ){
    sqlite3_free(zAuth);
    return SQLITE_NOMEM;
  }

  if( pBody && nBody > 0 ){
    zHdr = sqlite3_mprintf(
      "%s %s HTTP/1.1\r\n"
      "Host: %s\r\n"
      "%s"
      "Content-Length: %lld\r\n"
      "Content-Type: application/octet-stream\r\n"
      "Connection: keep-alive\r\n"
      "\r\n",
      zMethod, zPath, zHost, zAuth ? zAuth : "", nBody);
  }else{
    zHdr = sqlite3_mprintf(
      "%s %s HTTP/1.1\r\n"
      "Host: %s\r\n"
      "%s"
      "%s"
      "Connection: keep-alive\r\n"
      "\r\n",
      zMethod, zPath, zHost, zAuth ? zAuth : "",
      sqlite3_stricmp(zMethod, "GET")==0 ? "" : "Content-Length: 0\r\n");
  }
  sqlite3_free(zHost);
  sqlite3_free(zAuth);
  if( !zHdr ) return SQLITE_NOMEM;

  rc = httpConnWriteAll(p->pConn, zHdr, (int)strlen(zHdr))
     ? SQLITE_IOERR : SQLITE_OK;
  sqlite3_free(zHdr);
  if( rc != SQLITE_OK ){
    return httpConnectionLost(p, pTransportError, "upload");
  }
  if( pBody && nBody > 0 ){
    i64 off = 0;
    while( off<nBody ){
      i64 nRemain = nBody - off;
      int nWrite = nRemain>0x7fffffff ? 0x7fffffff : (int)nRemain;
      if( httpConnWriteAll(p->pConn, pBody+off, nWrite) ){
        return httpConnectionLost(p, pTransportError, "upload");
      }
      off += nWrite;
    }
  }

  if( retryDeadlineMs ){
    timeoutMs = httpRetryTimeout(p, retryDeadlineMs);
    if( !timeoutMs ){
      httpDisconnect(p);
      return httpTimeout(p, "request");
    }
    if( httpConnSetTimeout(p->pConn, p->timeoutMs, timeoutMs)!=0 ){
      return httpConnectionLost(p, pTransportError, "response");
    }
  }
  rc = readHttpResponse(p->pConn, pStatus, ppResp, pnResp, &closeConnection,
                        pTransportError, &receivedBytes);
  if( pReceivedBytes ) *pReceivedBytes = receivedBytes;
  if( rc != SQLITE_OK ){
    if( *pTransportError && (rc==SQLITE_IOERR || rc==SQLITE_PROTOCOL) ){
      return httpConnectionLost(p, pTransportError, "response");
    }
    httpDisconnect(p);
    return rc;
  }
  if( closeConnection ) httpDisconnect(p);
  return SQLITE_OK;
}

static int httpRequest(
  HttpRemote *p,
  const char *zMethod,
  const char *zPath,
  const u8 *pBody, i64 nBody,
  int *pStatus,
  u8 **ppResp, int *pnResp
){
  int transportError = 0;
  int reusedConn = 0;
  int receivedBytes = 0;
  int rc;

  httpClearLastError(p);
  *pStatus = 0;
  *ppResp = 0;
  *pnResp = 0;
  if( httpRequestInterrupted(p) ) return SQLITE_INTERRUPT;
  rc = httpPrepareAuth(p, zMethod, zPath);
  if( rc!=SQLITE_OK ) return rc;
  rc = httpRequestOnce(p, zMethod, zPath, pBody, nBody,
                       pStatus, ppResp, pnResp, 0,
                       &transportError, &reusedConn, &receivedBytes);
  if( rc!=SQLITE_OK && transportError
   && (httpRequestMayRetry(zMethod, zPath) || (reusedConn && !receivedBytes)) ){
    int nPath = (int)strlen(zPath);
    i64 deadline = sqlite3_stricmp(zMethod, "POST")==0
        && nPath>=7 && strcmp(zPath+nPath-7, "/chunks")==0 ? 0 : p->retryDeadlineMs;
    httpClearLastError(p);
    rc = httpRequestOnce(p, zMethod, zPath, pBody, nBody,
                         pStatus, ppResp, pnResp, deadline,
                         &transportError, 0, 0);
  }
  return rc;
}
#endif /* __EMSCRIPTEN__ */

static int uploadBufAppend(HttpRemote *p, const u8 *pData, int nData){
  if( p->nUploadBuf + nData > p->nUploadBufAlloc ){
    i64 nNew = p->nUploadBufAlloc ? p->nUploadBufAlloc * 2 : 4096;
    u8 *pNew;
    while( nNew < p->nUploadBuf + nData ) nNew *= 2;
    pNew = sqlite3_realloc64(p->pUploadBuf, nNew);
    if( !pNew ) return SQLITE_NOMEM;
    p->pUploadBuf = pNew;
    p->nUploadBufAlloc = nNew;
  }
  memcpy(p->pUploadBuf + p->nUploadBuf, pData, nData);
  p->nUploadBuf += nData;
  return SQLITE_OK;
}

static char *buildPath(HttpRemote *p, const char *zSuffix){
  int nBase = (int)strlen(p->zBasePath);
  int nSuffix = (int)strlen(zSuffix);
  char *z = sqlite3_malloc(nBase + nSuffix + 1);
  if( z ){
    memcpy(z, p->zBasePath, nBase);
    memcpy(z + nBase, zSuffix, nSuffix + 1);
  }
  return z;
}

static int httpFlushUploadBatch(HttpRemote *p){
  char *zPath;
  int status = 0;
  u8 *pResp = 0;
  int nResp = 0;
  int rc;

  if( p->nUploadBuf==0 ) return SQLITE_OK;
  zPath = buildPath(p, "/chunks");
  if( !zPath ) return SQLITE_NOMEM;
  {
    int nBusy = 0;
    do {
      sqlite3_free(pResp);
      pResp = 0;
      nResp = 0;
      status = 0;
      rc = httpRequest(p, "POST", zPath, p->pUploadBuf, p->nUploadBuf,
                       &status, &pResp, &nResp);
      if( rc==SQLITE_OK && status!=200 && status!=204 ){
        rc = httpMapError(p, status, pResp, nResp);
      }
    }while( rc==SQLITE_BUSY && httpBusyRetry(nBusy++) );
  }
  sqlite3_free(zPath);
  sqlite3_free(pResp);
  if( rc==SQLITE_OK ) p->nUploadBuf = 0;
  return rc;
}

static int httpHasChunks(DoltliteRemote *pRemote, const ProllyHash *aHash,
                         int nHash, u8 *aResult){
  HttpRemote *p = (HttpRemote*)pRemote;
  char *zPath;
  u8 *pReqBody;
  int nReqBody;
  int status = 0;
  u8 *pResp = 0;
  int nResp = 0;
  int rc;

  if( nHash <= 0 ) return SQLITE_OK;

  nReqBody = nHash * PROLLY_HASH_SIZE;
  pReqBody = sqlite3_malloc(nReqBody);
  if( !pReqBody ) return SQLITE_NOMEM;
  memcpy(pReqBody, aHash, nReqBody);

  zPath = buildPath(p, "/has-chunks");
  if( !zPath ){
    sqlite3_free(pReqBody);
    return SQLITE_NOMEM;
  }

  rc = httpRequest(p, "POST", zPath,
                   pReqBody, nReqBody, &status, &pResp, &nResp);
  sqlite3_free(pReqBody);
  sqlite3_free(zPath);

  if( rc != SQLITE_OK ){
    sqlite3_free(pResp);
    return rc;
  }
  if( status != 200 ){
    rc = httpMapError(p, status, pResp, nResp);
    sqlite3_free(pResp);
    return rc;
  }

  if( nResp!=nHash ){
    sqlite3_free(pResp);
    return SQLITE_PROTOCOL;
  }
  {
    int i;
    for(i=0; i<nHash; i++){
      if( pResp[i]>1 ){
        sqlite3_free(pResp);
        return SQLITE_PROTOCOL;
      }
    }
  }
  memcpy(aResult, pResp, nHash);
  sqlite3_free(pResp);
  return SQLITE_OK;
}

static int httpGetChunk(DoltliteRemote *pRemote, const ProllyHash *pHash,
                        u8 **ppData, int *pnData){
  HttpRemote *p = (HttpRemote*)pRemote;
  char zHex[PROLLY_HASH_SIZE*2+1];
  char zSuffix[PROLLY_HASH_SIZE*2+10];
  char *zPath;
  int status = 0;
  u8 *pResp = 0;
  int nResp = 0;
  int rc;

  *ppData = 0;
  *pnData = 0;

  doltliteHashToHex(pHash, zHex);
  snprintf(zSuffix, sizeof(zSuffix), "/chunk/%s", zHex);
  zPath = buildPath(p, zSuffix);
  if( !zPath ) return SQLITE_NOMEM;

  rc = httpRequest(p, "GET", zPath,
                   0, 0, &status, &pResp, &nResp);
  sqlite3_free(zPath);

  if( rc != SQLITE_OK ){
    sqlite3_free(pResp);
    return rc;
  }
  if( status != 200 ){
    rc = httpMapError(p, status, pResp, nResp);
    sqlite3_free(pResp);
    return rc;
  }

  *ppData = pResp;
  *pnData = nResp;
  return SQLITE_OK;
}

static int httpPutChunk(DoltliteRemote *pRemote, const ProllyHash *pHash,
                        const u8 *pData, int nData){
  HttpRemote *p = (HttpRemote*)pRemote;
  u8 aLen[4];
  i64 nRecord;
  i64 nSaved;
  int rc;

  if( nData<0 ) return SQLITE_CORRUPT;
  nRecord = PROLLY_HASH_SIZE + 4 + (i64)nData;
  if( p->nUploadBuf>0
   && p->nUploadBuf + nRecord > HTTP_UPLOAD_BATCH_MAX ){
    rc = httpFlushUploadBatch(p);
    if( rc!=SQLITE_OK ) return rc;
  }
  nSaved = p->nUploadBuf;

  rc = uploadBufAppend(p, pHash->data, PROLLY_HASH_SIZE);
  if( rc != SQLITE_OK ) goto put_error;

  aLen[0] = (u8)(nData & 0xff);
  aLen[1] = (u8)((nData >> 8) & 0xff);
  aLen[2] = (u8)((nData >> 16) & 0xff);
  aLen[3] = (u8)((nData >> 24) & 0xff);
  rc = uploadBufAppend(p, aLen, 4);
  if( rc != SQLITE_OK ) goto put_error;

  rc = uploadBufAppend(p, pData, nData);
  if( rc != SQLITE_OK ) goto put_error;
  return SQLITE_OK;

put_error:
  p->nUploadBuf = nSaved;
  return rc;
}

static int httpParseChunkBatch(
  const u8 *pResp,
  int nResp,
  int nHash,
  u8 **apData,
  int *anData
){
  i64 poff = 0;
  int rc = SQLITE_OK;
  int i;

  for(i=0; i<nHash; i++){ apData[i] = 0; anData[i] = 0; }
  for(i=0; i<nHash; i++){
    u32 len;
    if( poff + 4 > nResp ){ rc = SQLITE_ERROR; break; }
    len = ((u32)pResp[poff] << 24) | ((u32)pResp[poff+1] << 16)
        | ((u32)pResp[poff+2] << 8) | (u32)pResp[poff+3];
    poff += 4;
    if( len == 0xFFFFFFFFu ) continue;
    if( poff + (i64)len > nResp ){ rc = SQLITE_ERROR; break; }
    apData[i] = sqlite3_malloc(len ? (int)len : 1);
    if( !apData[i] ){ rc = SQLITE_NOMEM; break; }
    memcpy(apData[i], pResp + poff, len);
    anData[i] = (int)len;
    poff += len;
  }
  return rc;
}

int doltliteHttpParseResponseForTest(
  const u8 *pRaw,
  int nRaw,
  int nHash
){
  u8 *apData[64];
  int anData[64];
  u8 *pResp = 0;
  int nResp = 0;
  int status = 0;
  int rc;
  int i;

  if( nHash<0 || nHash>64 ) return SQLITE_MISUSE;
  rc = httpParseResponse(pRaw, nRaw, &status, &pResp, &nResp);
  if( rc==SQLITE_OK && status==200 ){
    rc = httpParseChunkBatch(pResp, nResp, nHash, apData, anData);
    for(i=0; i<nHash; i++) sqlite3_free(apData[i]);
  }
  sqlite3_free(pResp);
  return rc;
}

/* POST hashes to /get-chunks; reply is per-hash [u32be len][bytes],
** 0xFFFFFFFF if absent. */
static int httpGetChunks(DoltliteRemote *pRemote, const ProllyHash *aHash,
                         int nHash, u8 **apData, int *anData){
  HttpRemote *p = (HttpRemote*)pRemote;
  char *zPath;
  u8 *pReq = 0;
  u8 *pResp = 0;
  int nResp = 0;
  int status = 0;
  int rc;
  int i;

  for(i=0; i<nHash; i++){ apData[i] = 0; anData[i] = 0; }
  if( nHash <= 0 ) return SQLITE_OK;

  pReq = sqlite3_malloc(nHash * PROLLY_HASH_SIZE);
  if( !pReq ) return SQLITE_NOMEM;
  for(i=0; i<nHash; i++){
    memcpy(pReq + (i * PROLLY_HASH_SIZE), aHash[i].data, PROLLY_HASH_SIZE);
  }

  zPath = buildPath(p, "/get-chunks");
  if( !zPath ){ sqlite3_free(pReq); return SQLITE_NOMEM; }

  rc = httpRequest(p, "POST", zPath, pReq, nHash * PROLLY_HASH_SIZE,
                   &status, &pResp, &nResp);
  sqlite3_free(zPath);
  sqlite3_free(pReq);
  if( rc != SQLITE_OK ){ sqlite3_free(pResp); return rc; }
  if( status != 200 ){
    rc = httpMapError(p, status, pResp, nResp);
    sqlite3_free(pResp);
    return rc;
  }
  rc = httpParseChunkBatch(pResp, nResp, nHash, apData, anData);
  sqlite3_free(pResp);
  return rc;   /* caller frees apData[i] set before an error */
}

static int httpGetRefs(DoltliteRemote *pRemote, u8 **ppData, int *pnData){
  HttpRemote *p = (HttpRemote*)pRemote;
  char *zPath;
  int status = 0;
  u8 *pResp = 0;
  int nResp = 0;
  int rc;

  *ppData = 0;
  *pnData = 0;

  zPath = buildPath(p, "/refs");
  if( !zPath ) return SQLITE_NOMEM;

  rc = httpRequest(p, "GET", zPath,
                   0, 0, &status, &pResp, &nResp);
  sqlite3_free(zPath);

  if( rc != SQLITE_OK ){
    sqlite3_free(pResp);
    return rc;
  }
  if( status != 200 ){
    rc = httpMapError(p, status, pResp, nResp);
    sqlite3_free(pResp);
    return rc;
  }

  *ppData = pResp;
  *pnData = nResp;
  return SQLITE_OK;
}

static int httpSetRefs(DoltliteRemote *pRemote, const char *zBranch,
                       int bForce, const u8 *pData, int nData){
  HttpRemote *p = (HttpRemote*)pRemote;

  sqlite3_free(p->pPendingRefs);
  p->pPendingRefs = 0;
  p->nPendingRefs = 0;
  p->hasExpectedRefsHash = 0;
  sqlite3_free(p->zPushBranch);
  p->zPushBranch = zBranch ? sqlite3_mprintf("%s", zBranch) : 0;
  if( zBranch && !p->zPushBranch ) return SQLITE_NOMEM;
  p->bPushForce = bForce;

  if( pData && nData > 0 ){
    p->pPendingRefs = sqlite3_malloc(nData);
    if( !p->pPendingRefs ) return SQLITE_NOMEM;
    memcpy(p->pPendingRefs, pData, nData);
    p->nPendingRefs = nData;
  }
  return SQLITE_OK;
}

static int httpSetRefsIf(
  DoltliteRemote *pRemote,
  const ProllyHash *pExpectedRefsHash,
  const char *zBranch,
  int bForce,
  const u8 *pData,
  int nData
){
  HttpRemote *p = (HttpRemote*)pRemote;
  int rc = httpSetRefs(pRemote, zBranch, bForce, pData, nData);
  if( rc!=SQLITE_OK ) return rc;
  if( pExpectedRefsHash ){
    memcpy(&p->expectedRefsHash, pExpectedRefsHash, sizeof(ProllyHash));
  }else{
    memset(&p->expectedRefsHash, 0, sizeof(ProllyHash));
  }
  p->hasExpectedRefsHash = 1;
  return SQLITE_OK;
}

static int httpSendPendingRefs(HttpRemote *p, int bPublish){
  size_t nBranchLen;
  int nBranch;
  int nHashPart;
  i64 nReq64;
  int nReq;
  int status = 0;
  int nResp = 0;
  int off = 0;
  int rc;
  u8 *pReq;
  u8 *pResp = 0;
  char *zPath;

  if( !p->pPendingRefs || p->nPendingRefs<=0 ) return SQLITE_OK;
  nBranchLen = p->zPushBranch ? strlen(p->zPushBranch) : 0;
  if( nBranchLen > 0xffff ) return SQLITE_TOOBIG;
  nBranch = (int)nBranchLen;
  nHashPart = p->hasExpectedRefsHash ? PROLLY_HASH_SIZE : 0;
  nReq64 = 2 + (i64)nBranch + 1 + nHashPart + (i64)p->nPendingRefs;
  if( nReq64 > 0x7fffffff ) return SQLITE_TOOBIG;
  nReq = (int)nReq64;
  zPath = buildPath(p, p->hasExpectedRefsHash ? "/refs-if" : "/refs");
  if( !zPath ) return SQLITE_NOMEM;
  pReq = sqlite3_malloc(nReq);
  if( !pReq ){
    sqlite3_free(zPath);
    return SQLITE_NOMEM;
  }
  pReq[off++] = (u8)(nBranch & 0xff);
  pReq[off++] = (u8)((nBranch >> 8) & 0xff);
  if( nBranch>0 ){
    memcpy(pReq+off, p->zPushBranch, nBranch);
    off += nBranch;
  }
  pReq[off++] = (u8)(p->bPushForce ? 1 : 0);
  if( nHashPart ){
    memcpy(pReq+off, p->expectedRefsHash.data, PROLLY_HASH_SIZE);
    off += PROLLY_HASH_SIZE;
  }
  memcpy(pReq+off, p->pPendingRefs, p->nPendingRefs);
  {
    int nBusy = 0;
    do {
      sqlite3_free(pResp);
      pResp = 0;
      nResp = 0;
      status = 0;
      if( httpRequestInterrupted(p) ){
        rc = SQLITE_INTERRUPT;
        break;
      }
      /* A lost reply cannot tell us whether the server published the refs. */
      if( bPublish ) doltliteRemoteInstalled(&p->base);
      rc = httpRequest(p, "PUT", zPath, pReq, nReq, &status, &pResp, &nResp);
      if( rc==SQLITE_OK && status!=200 && status!=204 ){
        rc = httpMapError(p, status, pResp, nResp);
      }
    }while( rc==SQLITE_BUSY && httpBusyRetry(nBusy++) );
  }
  sqlite3_free(pReq);
  sqlite3_free(zPath);
  sqlite3_free(pResp);
  return rc;
}

static int httpCheckRefsIf(
  DoltliteRemote *pRemote,
  const ProllyHash *pExpectedRefsHash,
  const char *zBranch,
  int bForce,
  const u8 *pData,
  int nData
){
  HttpRemote *p = (HttpRemote*)pRemote;
  int rc = httpSetRefsIf(pRemote, pExpectedRefsHash, zBranch, bForce,
                         pData, nData);
  if( rc==SQLITE_OK ) rc = httpSendPendingRefs(p, 0);
  sqlite3_free(p->pPendingRefs);
  p->pPendingRefs = 0;
  p->nPendingRefs = 0;
  p->hasExpectedRefsHash = 0;
  sqlite3_free(p->zPushBranch);
  p->zPushBranch = 0;
  return rc;
}

static int httpCommit(DoltliteRemote *pRemote){
  HttpRemote *p = (HttpRemote*)pRemote;
  int status = 0;
  u8 *pResp = 0;
  int nResp = 0;
  int rc;
  char *zPath;

  rc = httpFlushUploadBatch(p);
  if( rc!=SQLITE_OK ) return rc;

  rc = httpSendPendingRefs(p, 1);
  if( rc!=SQLITE_OK ) return rc;

  {
    int nBusy = 0;
    zPath = buildPath(p, "/commit");
    if( !zPath ) return SQLITE_NOMEM;
    do {
      sqlite3_free(pResp);
      pResp = 0;
      nResp = 0;
      status = 0;
      rc = httpRequest(p, "POST", zPath,
                       0, 0, &status, &pResp, &nResp);
      if( rc==SQLITE_OK && status!=200 && status!=204 ){
        rc = httpMapError(p, status, pResp, nResp);
      }
    }while( rc==SQLITE_BUSY && httpBusyRetry(nBusy++) );
    sqlite3_free(zPath);
    sqlite3_free(pResp);
    if( rc != SQLITE_OK ) return rc;
  }

  sqlite3_free(p->pUploadBuf);
  p->pUploadBuf = 0;
  p->nUploadBuf = 0;
  p->nUploadBufAlloc = 0;
  p->hasExpectedRefsHash = 0;

  sqlite3_free(p->pPendingRefs);
  p->pPendingRefs = 0;
  p->nPendingRefs = 0;
  sqlite3_free(p->zPushBranch);
  p->zPushBranch = 0;

  return SQLITE_OK;
}

static const char *httpErrMsg(DoltliteRemote *pRemote){
  HttpRemote *p = (HttpRemote*)pRemote;
  return p->zLastError;
}

static void httpClose(DoltliteRemote *pRemote){
  HttpRemote *p = (HttpRemote*)pRemote;
#if !defined(__EMSCRIPTEN__)
  httpDisconnect(p);
#endif
#ifdef DOLTLITE_HAVE_AUTH
  doltliteCredsFree(p->cred);
  sqlite3_free(p->zAudience);
#endif
  sqlite3_free(p->zHost);
  sqlite3_free(p->zBasePath);
  sqlite3_free(p->pUploadBuf);
  sqlite3_free(p->pPendingRefs);
  sqlite3_free(p->zPushBranch);
  httpClearLastError(p);
  sqlite3_free(p);
}

static int httpPrepareAuth(HttpRemote *p, const char *method, const char *path){
#ifdef DOLTLITE_HAVE_AUTH
  const char *selected = 0;
  const char *aud;
  char *zHost, *url, *error = 0;
  int nPath = (int)strlen(path);
  int readOnly = strcmp(method, "GET")==0
      || (nPath>=11 && strcmp(path+nPath-11, "/get-chunks")==0)
      || (nPath>=11 && strcmp(path+nPath-11, "/has-chunks")==0);
  if( !p->useTls ) return SQLITE_OK;
  if( !p->authResolved ){
    if( p->db ) selected = sqlite3_get_clientdata(p->db, DOLTLITE_CREDS_SESSION);
    doltliteCredsFree(p->cred);
    p->cred = 0;
    sqlite3_free(p->zAudience);
    p->zAudience = 0;
    zHost = doltliteHttpFormatHostHeader(p->zHost, p->port, p->useTls);
    if( !zHost ) return SQLITE_NOMEM;
    url = sqlite3_mprintf("https://%s%s", zHost, p->zBasePath);
    sqlite3_free(zHost);
    if( !url ) return SQLITE_NOMEM;
    p->authState = doltliteCredsResolve(0, selected, url, &p->cred, 0, &error);
    sqlite3_free(url);
    if( p->authState==DOLTLITE_CREDS_ERROR ){
      httpSetLastError(p, error ? error : "failed to resolve credentials");
      sqlite3_free(error);
      return SQLITE_AUTH;
    }
    sqlite3_free(error);
    if( p->cred ){
      const unsigned char *q;
      aud = getenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE");
      if( aud && *aud ) p->zAudience = sqlite3_mprintf("%s", aud);
      else if( strncmp(p->zHost, "doltliteremoteapi.", 18)==0 ){
        p->zAudience = sqlite3_mprintf("doltremoteapi.%s", p->zHost+18);
      }else p->zAudience = sqlite3_mprintf("%s", p->zHost);
      if( !p->zAudience ) return SQLITE_NOMEM;
      for(q=(const unsigned char*)p->zAudience; *q; q++){
        if( *q<0x20 || *q==0x7f || *q=='"' || *q=='\\' ){
          sqlite3_free(p->zAudience);
          p->zAudience = 0;
          httpSetLastError(p, "invalid JWT audience");
          return SQLITE_AUTH;
        }
      }
    }
    p->authResolved = 1;
  }
  if( p->authState==DOLTLITE_CREDS_NONE && !readOnly ){
    httpSetLastError(p, "no credential selected; use dolt_creds_use() or explicitly select 'anonymous'");
    return SQLITE_AUTH;
  }
#else
  (void)p; (void)method; (void)path;
#endif
  return SQLITE_OK;
}

void doltliteHttpRemoteSetConnection(DoltliteRemote *remote, sqlite3 *db){
#ifdef DOLTLITE_HAVE_AUTH
  if( remote && remote->xClose==httpClose ){
    HttpRemote *p = (HttpRemote*)remote;
    p->db = db;
    p->authResolved = 0;
  }
#else
  (void)remote; (void)db;
#endif
}

int doltliteHttpRemotePrepareAuthForTest(
  DoltliteRemote *pRemote,
  char **ppHost,
  char **ppAudience
){
  HttpRemote *p = (HttpRemote*)pRemote;
  char *zHostCopy = 0;
  char *zAudCopy = 0;
  if( ppHost ) *ppHost = 0;
  if( ppAudience ) *ppAudience = 0;
  if( !p || p->base.xClose!=httpClose ) return SQLITE_MISUSE;
#ifdef DOLTLITE_HAVE_AUTH
  {
    int rc = httpPrepareAuth(p, "GET", "/refs");
    if( rc!=SQLITE_OK ) return rc;
    if( ppAudience && p->zAudience ){
      zAudCopy = sqlite3_mprintf("%s", p->zAudience);
      if( !zAudCopy ) return SQLITE_NOMEM;
    }
  }
#endif
  if( ppHost ){
    zHostCopy = sqlite3_mprintf("%s", p->zHost);
    if( !zHostCopy ){
      sqlite3_free(zAudCopy);
      return SQLITE_NOMEM;
    }
    *ppHost = zHostCopy;
  }
  if( ppAudience ) *ppAudience = zAudCopy;
  return SQLITE_OK;
}

static int httpValidUrlComponent(const char *z, int n){
  int i;
  for(i=0; i<n; i++){
    unsigned char c = (unsigned char)z[i];
    if( c <= 0x20 || c == 0x7f || c == '?' || c == '#' ||
        c == '"' || c == '\\' ){
      return 0;
    }
  }
  return 1;
}

static int httpValidHost(const char *z, int n){
  int i;
  if( n<=0 ) return 0;
  for(i=0; i<n; i++){
    unsigned char c = (unsigned char)z[i];
    if( c <= 0x20 || c == 0x7f || c == '?' || c == '#' ||
        c == '"' || c == '\\' || c == '@' || c == '[' || c == ']' ){
      return 0;
    }
  }
  return 1;
}

DoltliteRemote *doltliteHttpRemoteOpen(const char *zUrl){
  HttpRemote *p;
  const char *zAfterScheme;
  const char *zHostStart;
  const char *zPortStart;
  const char *zPathStart;
  int nHost;
  int port;
  int useTls;
  int nUserPath;
  int nBasePath;
  const char *zTimeout;
  uint64_t timeoutMs;

  if( !zUrl ) return 0;

  if( sqlite3_strnicmp(zUrl, "https://", 8) == 0 ){
#ifndef DOLTLITE_HAVE_AUTH
    return 0;
#else
    useTls = 1;
    port = 443;
    zAfterScheme = zUrl + 8;
#endif
  }else if( sqlite3_strnicmp(zUrl, "http://", 7) == 0 ){
    useTls = 0;
    port = 80;
    zAfterScheme = zUrl + 7;
  }else{
    return 0;
  }
  zHostStart = zAfterScheme;

  zPortStart = 0;
  zPathStart = 0;
  {
    const char *c = zHostStart;
    if( *c == '[' ){
      zHostStart = c + 1;
      c = zHostStart;
      while( *c && *c != ']' && *c != '[' && *c != '/' ) c++;
      if( *c != ']' ) return 0;
      nHost = (int)(c - zHostStart);
      c++;
      if( *c && *c != ':' && *c != '/' ) return 0;
    }else{
      while( *c && *c != ':' && *c != '/' ) c++;
      nHost = (int)(c - zHostStart);
    }
    if( *c == ':' ){
      uint64_t value;
      zPortStart = c + 1;
      c = zPortStart;
      while( *c && *c != '/' ) c++;
      if( doltliteParseDecimal(zPortStart, c, 65535, &value)
          !=DOLTLITE_DECIMAL_OK
       || value==0 ){
        return 0;
      }
      port = (int)value;
      if( *c == '/' ) zPathStart = c;
    }else if( *c == '/' ){
      zPathStart = c;
    }
  }

  if( !httpValidHost(zHostStart, nHost) ) return 0;

  nUserPath = 0;
  if( zPathStart ){
    nUserPath = (int)strlen(zPathStart);
    if( !httpValidUrlComponent(zPathStart, nUserPath) ) return 0;

    while( nUserPath > 0 && zPathStart[nUserPath-1] == '/' ){
      nUserPath--;
    }
  }

  p = sqlite3_malloc(sizeof(HttpRemote));
  if( !p ) return 0;
  memset(p, 0, sizeof(HttpRemote));

  p->zHost = sqlite3_malloc(nHost + 1);
  if( !p->zHost ){
    sqlite3_free(p);
    return 0;
  }
  {
    int i;
    for(i=0; i<nHost; i++){
      unsigned char ch = (unsigned char)zHostStart[i];
      if( ch>='A' && ch<='Z' ) ch = (unsigned char)(ch + ('a' - 'A'));
      p->zHost[i] = (char)ch;
    }
    p->zHost[nHost] = 0;
  }

  p->port = port;
  timeoutMs = HTTP_TIMEOUT_MS;
  zTimeout = getenv("DOLTLITE_HTTP_TIMEOUT_MS");
  if( zTimeout && zTimeout[0] ){
    if( doltliteParseDecimal(
          zTimeout, zTimeout+strlen(zTimeout), 0x7fffffff, &timeoutMs)
          !=DOLTLITE_DECIMAL_OK
     || timeoutMs==0 ){
      timeoutMs = HTTP_TIMEOUT_MS;
    }
  }
  p->timeoutMs = (int)timeoutMs;

  nBasePath = nUserPath;
  if( nBasePath <= 0 ){

    sqlite3_free(p->zHost);
    sqlite3_free(p);
    return 0;
  }
  p->zBasePath = sqlite3_malloc(nBasePath + 1);
  if( !p->zBasePath ){
    sqlite3_free(p->zHost);
    sqlite3_free(p);
    return 0;
  }
  memcpy(p->zBasePath, zPathStart, nBasePath);
  p->zBasePath[nBasePath] = '\0';

  p->useTls = useTls;

  p->base.xGetChunk = httpGetChunk;
  p->base.xPutChunk = httpPutChunk;
  p->base.xHasChunks = httpHasChunks;
  p->base.xGetChunks = httpGetChunks;
  p->base.xGetRefs = httpGetRefs;
  p->base.xSetRefs = httpSetRefs;
  p->base.xSetRefsIf = httpSetRefsIf;
  p->base.xCheckRefsIf = httpCheckRefsIf;
  p->base.xCommit = httpCommit;
  p->base.xClose = httpClose;
  p->base.xErrMsg = httpErrMsg;
  p->base.bResumePartialPuts = 1;
  p->base.bCacheForChunkSource = 1;

  return &p->base;
}

#endif
