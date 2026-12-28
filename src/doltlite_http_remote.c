
#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_remote.h"
#include "doltlite_http_wire.h"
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
  /* What the last response said the remote reads; 0 when it did not say. */
  int iRemoteFormat;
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

static int httpRequestInterrupted(void *pArg){
  return doltliteRemoteInterrupted(&((HttpRemote*)pArg)->base);
}

static int httpPathEndsWith(const char *zPath, const char *zSuffix){
  size_t nPath = strlen(zPath);
  size_t nSuffix = strlen(zSuffix);
  return nPath>=nSuffix && memcmp(zPath + nPath - nSuffix, zSuffix, nSuffix)==0;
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
#if CHUNK_STORE_VERSION!=13
# error "the format version the JavaScript below sends is out of date"
#endif

EM_JS(int, doltliteWasmHttpSend, (const char *zUrl, const char *zMethod,
                                  const char *zAuth,
                                  const unsigned char *pBody, int nBody,
                                  int timeoutMs), {
  var st = Module.__doltliteHttp || (Module.__doltliteHttp = {});
  st.resp = null;
  st.fmt = 0;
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
      xhr.setRequestHeader("X-Doltlite-Format-Version", "13");
      if (body) xhr.setRequestHeader("Content-Type", "application/octet-stream");
      xhr.send(body);
      st.fmt = parseInt(xhr.getResponseHeader("X-Doltlite-Format-Version"), 10) || 0;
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
          "  let status = 0, len = 0, over = 0, bad = 0, fmt = 0;",
          "  try {",
          "    const nj = Atomics.load(ctl,4), nb = Atomics.load(ctl,5);",
          "    const spec = JSON.parse(dec.decode(new Uint8Array(req, 0, nj)));",
          "    const opt = { method: spec.method };",
          "    if(spec.timeoutMs > 0 && typeof AbortSignal !== 'undefined'",
          "       && AbortSignal.timeout) opt.signal = AbortSignal.timeout(spec.timeoutMs);",
          "    opt.headers = { 'X-Doltlite-Format-Version': '13' };",
          "    if(spec.auth) opt.headers.Authorization = spec.auth;",
          "    if(nb > 0){",
          "      opt.body = Buffer.from(new Uint8Array(req, nj, nb));",
          "      opt.headers = Object.assign({}, opt.headers, {'Content-Type':'application/octet-stream'});",
          "    }",
          "    const r = await fetch(spec.url, opt);",
          "    status = r.status;",
          "    fmt = parseInt(r.headers.get('X-Doltlite-Format-Version'), 10) || 0;",
          "    const b = new Uint8Array(await r.arrayBuffer());",
          "    len = b.length;",
          "    if(len > maxSab){ bad = 1; len = 0; }",
          "    else if(len > data.byteLength){ over = 1; }",
          "    else { new Uint8Array(data).set(b); }",
          "  } catch(e){ bad = 1; }",
          "  Atomics.store(ctl,1,status); Atomics.store(ctl,2,len);",
          "  Atomics.store(ctl,3,bad); Atomics.store(ctl,6,over);",
          "  Atomics.store(ctl,7,fmt);",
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
        st.fmt = Atomics.load(n.ctl, 7);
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

EM_JS(int, doltliteWasmHttpRespFormat, (void), {
  var st = Module.__doltliteHttp;
  return st ? (st.fmt | 0) : 0;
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
  p->iRemoteFormat = doltliteWasmHttpRespFormat();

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

  zHdr = doltliteHttpFormatRequestHeaders(
      zMethod, zPath, p->zHost, p->port, p->useTls, zAuth,
      (pBody && nBody > 0) ? nBody : 0);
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
  rc = doltliteHttpReadResponse(httpConnReadAdapter, p->pConn, pStatus, ppResp,
                                pnResp, &closeConnection, pTransportError,
                                &receivedBytes, &p->iRemoteFormat);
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
  rc = doltliteHttpBufReserve(&p->pUploadBuf, &p->nUploadBufAlloc,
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
    /* A remote that names no format predates the header, and so this
    ** format. */
    if( rc==SQLITE_OK && p->iRemoteFormat!=CHUNK_STORE_VERSION ){
      char *zMsg = p->iRemoteFormat
        ? sqlite3_mprintf(
            "remote serves storage format %d; this build reads %d",
            p->iRemoteFormat, CHUNK_STORE_VERSION)
        : sqlite3_mprintf(
            "remote does not name its storage format; this build needs"
            " format %d", CHUNK_STORE_VERSION);
      if( zMsg ) httpSetLastError(p, zMsg);
      sqlite3_free(zMsg);
      rc = SQLITE_ERROR;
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
  rc = doltliteHttpParseChunkBatch(pResp, nResp, nHash, apData, anData);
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
