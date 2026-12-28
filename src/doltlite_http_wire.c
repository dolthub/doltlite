#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "sqliteInt.h"
#include "doltlite_remote.h"
#include "doltlite_http_wire.h"
#include "doltlite_parse.h"
#include <string.h>

#define HTTP_HEADER_MAX_BYTES ((i64)64 * 1024)
#define HTTP_MAX_INTERIM_RESPONSES 8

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

char *doltliteHttpFormatRequestHeaders(
  const char *zMethod,
  const char *zPath,
  const char *zHost,
  int port,
  int useTls,
  const char *zAuthHeader,
  i64 nBody
){
  char *zHostHdr;
  char *zHdr;

  zHostHdr = doltliteHttpFormatHostHeader(zHost, port, useTls);
  if( !zHostHdr ) return 0;

  if( nBody > 0 ){
    zHdr = sqlite3_mprintf(
      "%s %s HTTP/1.1\r\n"
      "Host: %s\r\n"
      "%s"
      "Content-Length: %lld\r\n"
      "Content-Type: application/octet-stream\r\n"
      DOLTLITE_HTTP_FORMAT_HEADER ": %d\r\n"
      "Connection: keep-alive\r\n"
      "\r\n",
      zMethod, zPath, zHostHdr, zAuthHeader ? zAuthHeader : "", nBody,
      CHUNK_STORE_VERSION);
  }else{
    zHdr = sqlite3_mprintf(
      "%s %s HTTP/1.1\r\n"
      "Host: %s\r\n"
      "%s"
      "%s"
      DOLTLITE_HTTP_FORMAT_HEADER ": %d\r\n"
      "Connection: keep-alive\r\n"
      "\r\n",
      zMethod, zPath, zHostHdr, zAuthHeader ? zAuthHeader : "",
      sqlite3_stricmp(zMethod, "GET")==0 ? "" : "Content-Length: 0\r\n",
      CHUNK_STORE_VERSION);
  }
  sqlite3_free(zHostHdr);
  return zHdr;
}

int doltliteHttpBufReserve(u8 **pp, i64 *pnAlloc, i64 need, i64 maxBytes){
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
  int formatVersion;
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
    }else if( doltliteHttpHeaderNameEquals(
                 hdr.zName, (int)hdr.nName, DOLTLITE_HTTP_FORMAT_HEADER) ){
      if( doltliteParseDecimal(hdr.zValue, hdr.zValue + hdr.nValue, 0x7fffffff,
                               &value)!=DOLTLITE_DECIMAL_OK ){
        return SQLITE_PROTOCOL;
      }
      pInfo->formatVersion = (int)value;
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
  rc = doltliteHttpBufReserve(ppOut, pnAlloc, *pnOut + nData, HTTP_RESP_MAX_BYTES);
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

int doltliteHttpReadResponse(
  int (*xRead)(void*, void*, int),
  void *pCtx,
  int *pStatus,
  u8 **ppBody,
  int *pnBody,
  int *pCloseConnection,
  int *pTransportError,
  int *pReceivedBytes,
  int *pFormatVersion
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
        rc = doltliteHttpBufReserve(&pBuf, &nAlloc, nAlloc + 1, nMax);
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
  if( pFormatVersion ) *pFormatVersion = info.formatVersion;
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

int doltliteHttpParseChunkBatch(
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
  rc = doltliteHttpReadResponse(httpMemRead, &mem, &status, &pResp, &nResp,
                                &closeConn, &transportErr, 0, 0);
  if( rc==SQLITE_OK && mem.off != nRaw ) rc = SQLITE_PROTOCOL;
  if( rc==SQLITE_OK && status==200 ){
    rc = doltliteHttpParseChunkBatch(pResp, nResp, nHash, apData, anData);
    for(i=0; i<nHash; i++) sqlite3_free(apData[i]);
  }
  sqlite3_free(pResp);
  return rc;
}

#endif
