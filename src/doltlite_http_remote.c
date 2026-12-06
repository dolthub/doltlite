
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
#include "doltlite_tls.h"
#include <string.h>
#include <stdio.h>
#include <stdlib.h>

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
  DoltliteConn *pConn;
#endif

  DoltliteCreds *cred;
  char *zAudience;      /* JWT audience */
  sqlite3 *db;
  int authState;
  int authResolved;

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

static char *httpJsonStringField(const char *zJson, const char *zKey){
  const char *p = doltliteJsonObjectValue(zJson, zKey);
  const char *end;
  if( !p || *p!='"' ) return 0;
  end = doltliteJsonSkipString(p);
  if( !end ) return 0;
  /* Emitted bodies are plain ASCII (no escapes). */
  return sqlite3_mprintf("%.*s", (int)(end - p - 2), p + 1);
}

static int httpJsonIntField(const char *zJson, const char *zKey, int *pOut){
  const char *p = doltliteJsonObjectValue(zJson, zKey);
  const char *k;
  uint64_t value;
  int neg = 0;
  if( !p || !pOut ) return 0;
  if( *p=='-' ){ neg = 1; p++; }
  k = p;
  while( *k>='0' && *k<='9' ) k++;
  if( k==p || doltliteParseDecimal(p, k, 0x7fffffff, &value)!=DOLTLITE_DECIMAL_OK ){
    return 0;
  }
  *pOut = neg ? -(int)value : (int)value;
  return 1;
}

/* Map HTTP status to an SQLite code; stash xErrMsg. */
static int httpMapError(
  HttpRemote *p,
  int status,
  const u8 *pResp,
  int nResp
){
  static const struct {
    const char *zCode;
    const char *zCode2;
    int sqliteMatch;
    int status1;
    int status2;
    int rc;
    int bResumeScan;
    const char *zFallback;
  } aMap[] = {
    { "working_set", 0, SQLITE_LOCKED, 0, 0, SQLITE_LOCKED, 0,
      "remote branch has uncommitted changes and cannot be overwritten by push" },
    { "busy", 0, SQLITE_BUSY, 0, 0, SQLITE_BUSY, 0,
      "database is locked by another connection" },
    { "missing_chunks", 0, 0, 0, 0, SQLITE_BUSY_SNAPSHOT, 1,
      "remote is missing chunks of the pushed history; retry the push" },
    { "refs_changed", 0, SQLITE_BUSY_SNAPSHOT, 409, 0, SQLITE_BUSY_SNAPSHOT, 0,
      "remote refs changed; pull and retry" },
    /* 403 is auth failure; SQLite has no authz code. */
    { "unauthorized", "forbidden", SQLITE_AUTH, 401, 403, SQLITE_AUTH, 0, 0 },
    { "not_found", 0, SQLITE_NOTFOUND, 404, 0, SQLITE_NOTFOUND, 0,
      "not found" },
    { "toobig", 0, SQLITE_TOOBIG, 413, 0, SQLITE_TOOBIG, 0,
      "payload too large" },
    { "non_ff", 0, SQLITE_CONSTRAINT, 0, 0, SQLITE_CONSTRAINT, 0,
      "not a fast-forward of the remote branch (use force to overwrite)" },
  };
  char *zBody = 0;
  char *zCode = 0;
  char *zMsg = 0;
  int sqliteRc = 0;
  int hasSqlite = 0;
  int bRefsChanged;
  int rc = SQLITE_ERROR;
  int i;

  httpClearLastError(p);
  if( pResp && nResp>0 ){
    zBody = sqlite3_malloc64((sqlite3_uint64)nResp + 1);
    if( zBody ){
      memcpy(zBody, pResp, (size_t)nResp);
      zBody[nResp] = 0;
      if( zBody[0]=='{' ){
        zCode = httpJsonStringField(zBody, "code");
        zMsg = httpJsonStringField(zBody, "message");
        hasSqlite = httpJsonIntField(zBody, "sqlite", &sqliteRc);
      }else{
        /* Plain-text body from older servers. */
        int nPlain = nResp;
        while( nPlain>0 && (zBody[nPlain-1]=='\n' || zBody[nPlain-1]=='\r') ){
          zBody[--nPlain] = 0;
        }
        if( zBody[0] ) httpSetLastError(p, zBody);
      }
    }
  }
  if( zMsg ) httpSetLastError(p, zMsg);

  bRefsChanged = zCode && strcmp(zCode, "refs_changed")==0;
  for(i=0; i<ArraySize(aMap); i++){
    if( (zCode && strcmp(zCode, aMap[i].zCode)==0)
     || (zCode && aMap[i].zCode2 && strcmp(zCode, aMap[i].zCode2)==0)
     || (hasSqlite && aMap[i].sqliteMatch && sqliteRc==aMap[i].sqliteMatch
         && !(aMap[i].sqliteMatch==SQLITE_BUSY && bRefsChanged))
     || (aMap[i].status1 && status==aMap[i].status1)
     || (aMap[i].status2 && status==aMap[i].status2) ){
      rc = aMap[i].rc;
      if( aMap[i].bResumeScan ) p->base.bForceResumeScan = 1;
      if( !p->zLastError ){
        httpSetLastError(p, aMap[i].zFallback ? aMap[i].zFallback
            : (status==403 ? "forbidden" : "unauthorized"));
      }
      break;
    }
  }
  if( i==ArraySize(aMap) ){
    if( hasSqlite && sqliteRc!=0 ){
      rc = sqliteRc;
    }else if( status>=500 ){
      rc = SQLITE_IOERR;
      if( !p->zLastError ) httpSetLastError(p, "remote server error");
    }else{
      rc = SQLITE_ERROR;
      if( !p->zLastError ) httpSetLastError(p, "remote request failed");
    }
  }

  sqlite3_free(zBody);
  sqlite3_free(zCode);
  sqlite3_free(zMsg);
  return rc;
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

static int httpPathEndsWith(const char *zPath, const char *zSuffix){
  size_t nPath = strlen(zPath);
  size_t nSuffix = strlen(zSuffix);
  return nPath>=nSuffix && memcmp(zPath + nPath - nSuffix, zSuffix, nSuffix)==0;
}

static int httpBufReserve(u8 **pp, i64 *pnAlloc, i64 need, i64 maxBytes){
  i64 nNew;
  u8 *pNew;
  if( need<0 || need>maxBytes ) return SQLITE_TOOBIG;
  if( need<=*pnAlloc ) return SQLITE_OK;
  nNew = *pnAlloc>0 ? *pnAlloc : 4096;
  while( nNew<need ){
    if( nNew>=maxBytes/2 ){
      nNew = maxBytes;
      break;
    }
    nNew *= 2;
  }
  if( nNew<need ) nNew = need;
  pNew = sqlite3_realloc64(*pp, (sqlite3_uint64)nNew);
  if( !pNew ) return SQLITE_NOMEM;
  *pp = pNew;
  *pnAlloc = nNew;
  return SQLITE_OK;
}

typedef struct HttpResponseInfo HttpResponseInfo;
struct HttpResponseInfo {
  int status;
  int bodyStart;
  int contentLength;
  int chunked;
  int closeConnection;
};

static int httpHeaderValueHasToken(
  const char *zValue,
  size_t nValue,
  const char *zToken
){
  const char *p = zValue;
  const char *pEnd = zValue + nValue;
  while( p<pEnd ){
    const char *start;
    const char *end;
    while( p<pEnd && (*p==' ' || *p=='\t' || *p==',') ) p++;
    start = p;
    while( p<pEnd && *p!=',' ) p++;
    end = p;
    doltliteTrimOws(&start, &end);
    if( doltliteHttpHeaderNameEquals(start, (int)(end - start), zToken) ){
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
  const char *pCur;
  const char *pEnd;
  DoltliteHttpHeader hdr;
  int hrc;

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
  pCur = (const char*)pRaw + i + 2;
  pEnd = (const char*)pRaw + nRaw;
  while( (hrc = doltliteHttpNextHeader(&pCur, pEnd, 0, &hdr))!=0 ){
    if( hrc==-1 ) return SQLITE_PROTOCOL;
    if( hrc==-2 ) continue;
    if( doltliteHttpHeaderNameEquals(hdr.zName, (int)hdr.nName, "Content-Length") ){
      int parseRc;
      if( seenContentLength ) return SQLITE_PROTOCOL;
      seenContentLength = 1;
      parseRc = doltliteParseDecimal(
          hdr.zValue, hdr.zValue + hdr.nValue,
          (uint64_t)HTTP_RESP_MAX_BYTES, &value);
      if( parseRc!=DOLTLITE_DECIMAL_OK ){
        return parseRc==DOLTLITE_DECIMAL_RANGE
             ? SQLITE_TOOBIG : SQLITE_PROTOCOL;
      }
      pInfo->contentLength = (int)value;
    }else if( doltliteHttpHeaderNameEquals(
                 hdr.zName, (int)hdr.nName, "Transfer-Encoding") ){
      if( seenTransferEncoding ) return SQLITE_PROTOCOL;
      seenTransferEncoding = 1;
      if( !doltliteHttpHeaderNameEquals(hdr.zValue, (int)hdr.nValue, "chunked") ){
        return SQLITE_PROTOCOL;
      }
      pInfo->chunked = 1;
    }else if( doltliteHttpHeaderNameEquals(
                 hdr.zName, (int)hdr.nName, "Connection")
           && httpHeaderValueHasToken(hdr.zValue, hdr.nValue, "close") ){
      pInfo->closeConnection = 1;
    }
  }
  pInfo->bodyStart = (int)(pCur - (const char*)pRaw);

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
  int rc;
  if( nData<=0 ) return SQLITE_OK;
  if( nData > HTTP_RESP_MAX_BYTES - *pnOut ) return SQLITE_TOOBIG;
  rc = httpBufReserve(ppOut, pnAlloc, *pnOut + nData, HTTP_RESP_MAX_BYTES);
  if( rc!=SQLITE_OK ) return rc;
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

static int readHttpResponse(
  int (*xRead)(void*, void*, int),
  void *pCtx,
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
      n = xRead(pCtx, pBuf, nRead);
    }else{
      if( nUsed==nAlloc ){
        rc = httpBufReserve(&pBuf, &nAlloc, nAlloc + 1, nMax);
        if( rc!=SQLITE_OK ) break;
      }
      nRead = (int)(nAlloc - nUsed);
      if( nTarget>=0 && nTarget-nUsed<nRead ) nRead = (int)(nTarget-nUsed);
      n = xRead(pCtx, pBuf+nUsed, nRead);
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
        int hdrEnd = doltliteHttpFindHeaderEnd(pBuf, (int)nUsed);
        if( !hdrEnd ){
          if( nUsed>=HTTP_HEADER_MAX_BYTES ) rc = SQLITE_TOOBIG;
          break;
        }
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
          continue;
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
        if( rc!=SQLITE_OK ) break;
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

static int httpFormatAuthHeader(
  HttpRemote *p,
  int bIncludeHeaderName,
  char **pzAuth
){
  *pzAuth = 0;
  if( p->useTls && p->cred ){
    char *jwt = 0;
    if( doltliteCredsBearerToken(p->cred, p->zAudience, &jwt)!=0 || !jwt ){
      sqlite3_free(jwt);
      httpSetLastError(p, "failed to create bearer token");
      return SQLITE_AUTH;
    }
    *pzAuth = sqlite3_mprintf(
        bIncludeHeaderName ? "Authorization: Bearer %s\r\n" : "Bearer %s",
        jwt);
    sqlite3_free(jwt);
    if( !*pzAuth ) return SQLITE_NOMEM;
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

  status = httpFormatAuthHeader(p, 0, &zAuth);
  if( status!=SQLITE_OK ){
    sqlite3_free(zUrl);
    return status;
  }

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
  doltliteConnClose(p->pConn);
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
  int remaining = p->pConn ? doltliteConnTimeoutRemaining(p->pConn) : 0;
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
  if( sqlite3_stricmp(zMethod, "GET")==0 ) return 1;
  if( sqlite3_stricmp(zMethod, "PUT")==0 ){
    return httpPathEndsWith(zPath, "/refs-if");
  }
  if( sqlite3_stricmp(zMethod, "POST")!=0 ) return 0;
  return httpPathEndsWith(zPath, "/get-chunks")
      || httpPathEndsWith(zPath, "/has-chunks")
      || httpPathEndsWith(zPath, "/chunks")
      || httpPathEndsWith(zPath, "/commit");
}

static int httpConnReadAdapter(void *pCtx, void *pBuf, int nBuf){
  return doltliteConnRead((DoltliteConn*)pCtx, pBuf, nBuf);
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

  if( p->pConn && doltliteConnIsStale(p->pConn) ){
    httpDisconnect(p);
  }
  if( p->pConn ){
    reusedConn = 1;
  }else{
    connectStart = doltliteMonotonicMs();
    p->pConn = doltliteConnOpenTimeout(
        p->zHost, p->port, p->useTls, timeoutMs,
        p->base.db ? httpRequestInterrupted : 0, p);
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
  if( doltliteConnSetIdleTimeout(p->pConn, retryDeadlineMs ? 0 : p->timeoutMs, timeoutMs)!=0 ){
    return httpConnectionLost(p, pTransportError, "request");
  }

  rc = httpFormatAuthHeader(p, 1, &zAuth);
  if( rc!=SQLITE_OK ) return rc;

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

  rc = doltliteConnWriteAll(p->pConn, zHdr, (int)strlen(zHdr))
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
      if( doltliteConnWriteAll(p->pConn, pBody+off, nWrite) ){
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
    if( doltliteConnSetIdleTimeout(p->pConn, p->timeoutMs, timeoutMs)!=0 ){
      return httpConnectionLost(p, pTransportError, "response");
    }
  }
  rc = readHttpResponse(httpConnReadAdapter, p->pConn, pStatus, ppResp, pnResp,
                        &closeConnection, pTransportError, &receivedBytes);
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
    i64 deadline = sqlite3_stricmp(zMethod, "POST")==0
        && httpPathEndsWith(zPath, "/chunks") ? 0 : p->retryDeadlineMs;
    httpClearLastError(p);
    rc = httpRequestOnce(p, zMethod, zPath, pBody, nBody,
                         pStatus, ppResp, pnResp, deadline,
                         &transportError, 0, 0);
  }
  return rc;
}
#endif /* __EMSCRIPTEN__ */

static int uploadBufAppend(HttpRemote *p, const u8 *pData, int nData){
  int rc;
  if( nData<=0 ) return SQLITE_OK;
  if( (i64)nData > (i64)0x7fffffff - p->nUploadBuf ) return SQLITE_TOOBIG;
  rc = httpBufReserve(&p->pUploadBuf, &p->nUploadBufAlloc,
                      p->nUploadBuf + nData, (i64)0x7fffffff);
  if( rc!=SQLITE_OK ) return rc;
  memcpy(p->pUploadBuf + p->nUploadBuf, pData, (size_t)nData);
  p->nUploadBuf += nData;
  return SQLITE_OK;
}

static char *buildPath(HttpRemote *p, const char *zSuffix){
  return sqlite3_mprintf("%s%s", p->zBasePath, zSuffix);
}

#define HTTP_REQ_RETRY_BUSY  0x01
#define HTTP_REQ_ALLOW_204   0x02
#define HTTP_REQ_PUBLISH     0x04

static int httpRequestChecked(
  HttpRemote *p,
  const char *zMethod,
  const char *zSuffix,
  const u8 *pBody,
  int nBody,
  int flags,
  u8 **ppResp,
  int *pnResp
){
  char *zPath = buildPath(p, zSuffix);
  u8 *pResp = 0;
  int nResp = 0;
  int nBusy = 0;
  int rc;

  if( ppResp ) *ppResp = 0;
  if( pnResp ) *pnResp = 0;
  if( !zPath ) return SQLITE_NOMEM;

  do {
    int status = 0;
    sqlite3_free(pResp);
    pResp = 0;
    nResp = 0;
    if( (flags & HTTP_REQ_PUBLISH) && httpRequestInterrupted(p) ){
      rc = SQLITE_INTERRUPT;
      break;
    }
    /* A lost reply cannot tell us whether the server published the refs. */
    if( flags & HTTP_REQ_PUBLISH ) doltliteRemoteInstalled(&p->base);
    rc = httpRequest(p, zMethod, zPath, pBody, nBody, &status, &pResp, &nResp);
    if( rc==SQLITE_OK
     && status!=200
     && !((flags & HTTP_REQ_ALLOW_204) && status==204) ){
      rc = httpMapError(p, status, pResp, nResp);
    }
  }while( (flags & HTTP_REQ_RETRY_BUSY)
       && rc==SQLITE_BUSY && doltliteRemoteDefaultBusyRetry(nBusy++) );

  sqlite3_free(zPath);
  if( rc==SQLITE_OK && ppResp && pnResp ){
    *ppResp = pResp;
    *pnResp = nResp;
  }else{
    sqlite3_free(pResp);
  }
  return rc;
}

static int httpFlushUploadBatch(HttpRemote *p){
  int rc;
  if( p->nUploadBuf==0 ) return SQLITE_OK;
  rc = httpRequestChecked(p, "POST", "/chunks", p->pUploadBuf, p->nUploadBuf,
                          HTTP_REQ_RETRY_BUSY | HTTP_REQ_ALLOW_204, 0, 0);
  if( rc==SQLITE_OK ) p->nUploadBuf = 0;
  return rc;
}

static int httpHasChunks(DoltliteRemote *pRemote, const ProllyHash *aHash,
                         int nHash, u8 *aResult){
  HttpRemote *p = (HttpRemote*)pRemote;
  u8 *pReqBody;
  int nReqBody;
  u8 *pResp = 0;
  int nResp = 0;
  int rc;

  if( nHash <= 0 ) return SQLITE_OK;

  nReqBody = nHash * PROLLY_HASH_SIZE;
  pReqBody = sqlite3_malloc(nReqBody);
  if( !pReqBody ) return SQLITE_NOMEM;
  memcpy(pReqBody, aHash, nReqBody);

  rc = httpRequestChecked(p, "POST", "/has-chunks",
                          pReqBody, nReqBody, 0, &pResp, &nResp);
  sqlite3_free(pReqBody);
  if( rc != SQLITE_OK ) return rc;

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

  doltliteHashToHex(pHash, zHex);
  snprintf(zSuffix, sizeof(zSuffix), "/chunk/%s", zHex);
  return httpRequestChecked(p, "GET", zSuffix, 0, 0, 0, ppData, pnData);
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

typedef struct HttpMemReader HttpMemReader;
struct HttpMemReader {
  const u8 *pRaw;
  int nRaw;
  int off;
};

static int httpMemRead(void *pCtx, void *pBuf, int nBuf){
  HttpMemReader *p = (HttpMemReader*)pCtx;
  int nAvail = p->nRaw - p->off;
  if( !p->pRaw || nAvail<=0 ) return 0;
  if( nAvail>nBuf ) nAvail = nBuf;
  memcpy(pBuf, p->pRaw + p->off, (size_t)nAvail);
  p->off += nAvail;
  return nAvail;
}

int doltliteHttpParseResponseForTest(
  const u8 *pRaw,
  int nRaw,
  int nHash
){
  HttpMemReader mem;
  u8 *apData[64];
  int anData[64];
  u8 *pResp = 0;
  int nResp = 0;
  int status = 0;
  int closeConn = 0;
  int transportErr = 0;
  int rc;
  int i;

  if( nHash<0 || nHash>64 ) return SQLITE_MISUSE;
  mem.pRaw = pRaw;
  mem.nRaw = nRaw;
  mem.off = 0;
  rc = readHttpResponse(httpMemRead, &mem, &status, &pResp, &nResp,
                        &closeConn, &transportErr, 0);
  if( rc==SQLITE_OK && mem.off != nRaw ) rc = SQLITE_PROTOCOL;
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
  u8 *pReq = 0;
  u8 *pResp = 0;
  int nResp = 0;
  int rc;
  int i;

  for(i=0; i<nHash; i++){ apData[i] = 0; anData[i] = 0; }
  if( nHash <= 0 ) return SQLITE_OK;

  pReq = sqlite3_malloc(nHash * PROLLY_HASH_SIZE);
  if( !pReq ) return SQLITE_NOMEM;
  for(i=0; i<nHash; i++){
    memcpy(pReq + (i * PROLLY_HASH_SIZE), aHash[i].data, PROLLY_HASH_SIZE);
  }

  rc = httpRequestChecked(p, "POST", "/get-chunks",
                          pReq, nHash * PROLLY_HASH_SIZE, 0, &pResp, &nResp);
  sqlite3_free(pReq);
  if( rc != SQLITE_OK ) return rc;
  rc = httpParseChunkBatch(pResp, nResp, nHash, apData, anData);
  sqlite3_free(pResp);
  return rc;   /* caller frees apData[i] set before an error */
}

static int httpGetRefs(DoltliteRemote *pRemote, u8 **ppData, int *pnData){
  return httpRequestChecked((HttpRemote*)pRemote, "GET", "/refs",
                            0, 0, 0, ppData, pnData);
}

static void httpClearPendingRefs(HttpRemote *p){
  sqlite3_free(p->pPendingRefs);
  p->pPendingRefs = 0;
  p->nPendingRefs = 0;
  p->hasExpectedRefsHash = 0;
  sqlite3_free(p->zPushBranch);
  p->zPushBranch = 0;
}

static int httpSetRefs(DoltliteRemote *pRemote, const char *zBranch,
                       int bForce, const u8 *pData, int nData){
  HttpRemote *p = (HttpRemote*)pRemote;

  httpClearPendingRefs(p);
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
  int off = 0;
  int flags;
  int rc;
  u8 *pReq;

  if( !p->pPendingRefs || p->nPendingRefs<=0 ) return SQLITE_OK;
  nBranchLen = p->zPushBranch ? strlen(p->zPushBranch) : 0;
  if( nBranchLen > 0xffff ) return SQLITE_TOOBIG;
  nBranch = (int)nBranchLen;
  nHashPart = p->hasExpectedRefsHash ? PROLLY_HASH_SIZE : 0;
  nReq64 = 2 + (i64)nBranch + 1 + nHashPart + (i64)p->nPendingRefs;
  if( nReq64 > 0x7fffffff ) return SQLITE_TOOBIG;
  nReq = (int)nReq64;
  pReq = sqlite3_malloc(nReq);
  if( !pReq ) return SQLITE_NOMEM;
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
  flags = HTTP_REQ_RETRY_BUSY | HTTP_REQ_ALLOW_204
        | (bPublish ? HTTP_REQ_PUBLISH : 0);
  rc = httpRequestChecked(p, "PUT",
                          p->hasExpectedRefsHash ? "/refs-if" : "/refs",
                          pReq, nReq, flags, 0, 0);
  sqlite3_free(pReq);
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
  httpClearPendingRefs(p);
  return rc;
}

static int httpCommit(DoltliteRemote *pRemote){
  HttpRemote *p = (HttpRemote*)pRemote;
  int rc;

  rc = httpFlushUploadBatch(p);
  if( rc!=SQLITE_OK ) return rc;

  rc = httpSendPendingRefs(p, 1);
  if( rc!=SQLITE_OK ) return rc;

  rc = httpRequestChecked(p, "POST", "/commit", 0, 0,
                          HTTP_REQ_RETRY_BUSY | HTTP_REQ_ALLOW_204, 0, 0);
  if( rc!=SQLITE_OK ) return rc;

  sqlite3_free(p->pUploadBuf);
  p->pUploadBuf = 0;
  p->nUploadBuf = 0;
  p->nUploadBufAlloc = 0;
  httpClearPendingRefs(p);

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
  doltliteCredsFree(p->cred);
  sqlite3_free(p->zAudience);
  sqlite3_free(p->zHost);
  sqlite3_free(p->zBasePath);
  sqlite3_free(p->pUploadBuf);
  httpClearPendingRefs(p);
  httpClearLastError(p);
  sqlite3_free(p);
}

static int httpPrepareAuth(HttpRemote *p, const char *method, const char *path){
  const char *selected = 0;
  const char *aud;
  char *zHost, *url, *error = 0;
  int readOnly = strcmp(method, "GET")==0
      || httpPathEndsWith(path, "/get-chunks")
      || httpPathEndsWith(path, "/has-chunks");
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
      aud = getenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE");
      if( aud && *aud ) p->zAudience = sqlite3_mprintf("%s", aud);
      else if( strncmp(p->zHost, "doltliteremoteapi.", 18)==0 ){
        p->zAudience = sqlite3_mprintf("doltremoteapi.%s", p->zHost+18);
      }else p->zAudience = sqlite3_mprintf("%s", p->zHost);
      if( !p->zAudience ) return SQLITE_NOMEM;
      if( !doltliteJwtAudienceValid(p->zAudience) ){
        sqlite3_free(p->zAudience);
        p->zAudience = 0;
        httpSetLastError(p, "invalid JWT audience");
        return SQLITE_AUTH;
      }
    }
    p->authResolved = 1;
  }
  if( p->authState==DOLTLITE_CREDS_NONE && !readOnly ){
    httpSetLastError(p, "no credential selected; use dolt_creds_use() or explicitly select 'anonymous'");
    return SQLITE_AUTH;
  }
  return SQLITE_OK;
}

void doltliteHttpRemoteSetConnection(DoltliteRemote *remote, sqlite3 *db){
  if( remote && remote->xClose==httpClose ){
    HttpRemote *p = (HttpRemote*)remote;
    p->db = db;
    p->authResolved = 0;
  }
}

int doltliteHttpRemotePrepareAuthForTest(
  DoltliteRemote *pRemote,
  char **ppHost,
  char **ppAudience
){
  HttpRemote *p = (HttpRemote*)pRemote;
  char *zHostCopy = 0;
  char *zAudCopy = 0;
  int rc;
  if( ppHost ) *ppHost = 0;
  if( ppAudience ) *ppAudience = 0;
  if( !p || p->base.xClose!=httpClose ) return SQLITE_MISUSE;
  rc = httpPrepareAuth(p, "GET", "/refs");
  if( rc!=SQLITE_OK ) return rc;
  if( ppAudience && p->zAudience ){
    zAudCopy = sqlite3_mprintf("%s", p->zAudience);
    if( !zAudCopy ) return SQLITE_NOMEM;
  }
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

DoltliteRemote *doltliteHttpRemoteOpen(const char *zUrl){
  HttpRemote *p;
  DoltliteHttpUrl parsed;
  const char *zTimeout;
  uint64_t timeoutMs;
  size_t i;

  if( !doltliteParseHttpUrl(zUrl, &parsed) ) return 0;
  if( parsed.nPath==0
   || parsed.nHost > (size_t)0x7fffffff - 1
   || parsed.nPath > (size_t)0x7fffffff - 1 ){
    return 0;
  }

  p = sqlite3_malloc(sizeof(HttpRemote));
  if( !p ) return 0;
  memset(p, 0, sizeof(HttpRemote));

  p->zHost = sqlite3_malloc((int)parsed.nHost + 1);
  if( !p->zHost ){
    sqlite3_free(p);
    return 0;
  }
  for(i=0; i<parsed.nHost; i++){
    p->zHost[i] = (char)doltliteAsciiLower((unsigned char)parsed.zHost[i]);
  }
  p->zHost[parsed.nHost] = 0;

  p->port = parsed.port;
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

  p->zBasePath = sqlite3_malloc((int)parsed.nPath + 1);
  if( !p->zBasePath ){
    sqlite3_free(p->zHost);
    sqlite3_free(p);
    return 0;
  }
  memcpy(p->zBasePath, parsed.zPath, parsed.nPath);
  p->zBasePath[parsed.nPath] = '\0';

  p->useTls = parsed.useTls;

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
