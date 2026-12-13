
#ifdef DOLTLITE_PROLLY

#include "doltlite_remotesrv_int.h"

#ifdef DOLTLITE_HAVE_AUTH

#include "doltlite_commit.h"

#include <string.h>
#include <stdlib.h>
#include <time.h>
#include <errno.h>
#ifndef _WIN32
#include <signal.h>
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

#define SERVER_HOOK_MESSAGE_MAX 160
#define SERVER_RESP_WRITE_SLICE 16384

REMOTESRV_TLS RemoteSrvPending *remotesrvPending;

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
      DOLTLITE_HTTP_FORMAT_HEADER ": %d\r\n"
      "Connection: close\r\n"
      "\r\n",
      status, zStatus, zContentType, nBody, CHUNK_STORE_VERSION);
  }else{
    sqlite3_snprintf(nHeaderMax, zHeader,
      "HTTP/1.1 %d %s\r\n"
      "Content-Length: %d\r\n"
      DOLTLITE_HTTP_FORMAT_HEADER ": %d\r\n"
      "Connection: close\r\n"
      "\r\n",
      status, zStatus, nBody, CHUNK_STORE_VERSION);
  }
  return (int)strlen(zHeader);
}

/* Format the HTTP header and either stage into remotesrvPending (while the DB
** handle lock is held) or write immediately. When bOwned is set, takes
** ownership of pOwnedBody and its nBodyAlloc reservation in pSrv->nRespAlloc. */
static void sendResponseStageOrWrite(
  DoltliteConn *fd,
  int status,
  const char *zStatus,
  const char *zContentType,
  const u8 *pBody,
  u8 *pOwnedBody,
  int nBody,
  i64 nBodyAlloc,
  int bOwned
){
  char zHeader[384];
  int nHeader = formatResponseHeader(zHeader, (int)sizeof(zHeader),
                                     status, zStatus, zContentType, nBody);
  const u8 *pSrc = bOwned ? pOwnedBody : pBody;
  if( remotesrvPending ){
    RemoteSrvPending *pend = remotesrvPending;
    if( pend->failRc || pend->nHeader>0 ){
      if( bOwned ){
        sqlite3_free(pOwnedBody);
        remoteSrvRespRelease(pend->pSrv, nBodyAlloc);
      }
      return;
    }
    if( bOwned ){
      pend->pBody = pOwnedBody;
      pend->nBody = nBody;
      pend->nBodyAlloc = nBodyAlloc;
    }else if( pBody && nBody>0 ){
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
  remoteSrvWriteResponse(remotesrvCurrent, fd, zHeader, nHeader, pSrc, nBody);
  if( bOwned ){
    sqlite3_free(pOwnedBody);
    remoteSrvRespRelease(remotesrvCurrent, nBodyAlloc);
  }
}

static void sendResponseEx(
  DoltliteConn *fd,
  int status,
  const char *zStatus,
  const char *zContentType,
  const u8 *pBody,
  int nBody
){
  sendResponseStageOrWrite(fd, status, zStatus, zContentType,
                           pBody, 0, nBody, 0, 0);
}

static void sendResponse(DoltliteConn *fd, int status, const char *zStatus,
                         const u8 *pBody, int nBody){
  sendResponseEx(fd, status, zStatus, 0, pBody, nBody);
}

static void sendOk(DoltliteConn *fd, const u8 *pBody, int nBody){
  sendResponse(fd, 200, "OK", pBody, nBody);
}

static void sendOkOwned(DoltliteConn *fd, u8 *pBody, int nBody, i64 nBodyAlloc){
  sendResponseStageOrWrite(fd, 200, "OK", 0, 0, pBody, nBody, nBodyAlloc, 1);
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

static void sendFormatMismatch(DoltliteConn *fd){
  char zMsg[96];
  sqlite3_snprintf(sizeof(zMsg), zMsg, "this remote serves storage format %d;"
                   " the client reads a different one", CHUNK_STORE_VERSION);
  sendStructuredError(fd, 426, "Upgrade Required", "format_version",
                      SQLITE_ERROR, zMsg);
}

static void sendBadRequest(DoltliteConn *fd){
  sendStructuredError(fd, 400, "Bad Request", "bad_request", SQLITE_ERROR,
                      "bad request");
}

static void sendSqliteError(DoltliteConn *fd, int rc){
  static const struct {
    int rc;
    int status;
    const char *zStatusText;
    const char *zCode;
    const char *zMsg;
  } aMap[] = {
    { SQLITE_LOCKED,        409, "Conflict",              "working_set",
      "remote branch has uncommitted changes and cannot be overwritten by push" },
    { SQLITE_BUSY,          503, "Service Unavailable",   "busy",
      "database is locked by another connection" },
    { SQLITE_BUSY_SNAPSHOT, 409, "Conflict",              "refs_changed",
      "remote refs changed; pull and retry" },
    { SQLITE_CONSTRAINT,    400, "Bad Request",           "non_ff",
      "not a fast-forward of the remote branch (use force to overwrite)" },
    { SQLITE_NOMEM,         500, "Internal Server Error", "nomem",
      "out of memory" },
    { SQLITE_READONLY,      500, "Internal Server Error", "readonly",
      "database is read-only" },
    { SQLITE_CORRUPT,       500, "Internal Server Error", "corrupt",
      "database is corrupt" },
    { SQLITE_NOTADB,        500, "Internal Server Error", "notadb",
      "file is not a database" },
    { SQLITE_IOERR,         500, "Internal Server Error", "io",
      "I/O error" },
    { SQLITE_TOOBIG,        413, "Payload Too Large",     "toobig",
      "payload too large" },
    { SQLITE_AUTH,          401, "Unauthorized",          "unauthorized",
      "unauthorized" },
    { SQLITE_NOTFOUND,      404, "Not Found",             "not_found",
      "not found" },
  };
  int i;
  for(i=0; i<(int)(sizeof(aMap)/sizeof(aMap[0])); i++){
    if( aMap[i].rc==rc ){
      sendStructuredError(fd, aMap[i].status, aMap[i].zStatusText,
                          aMap[i].zCode, rc, aMap[i].zMsg);
      return;
    }
  }
  sendStructuredError(fd, 500, "Internal Server Error", "error",
                      rc ? rc : SQLITE_ERROR, "internal error");
}

static void sendResponseBudgetExceeded(DoltliteConn *fd){
  sendStructuredError(fd, 503, "Service Unavailable", "busy", SQLITE_BUSY,
                      "server response buffer limit reached; retry");
}

static int remoteSrvCommitPending(ChunkStore *pStore){
  int nBusy = 0;
  int rc;
  do {
    rc = chunkStoreCommit(pStore);
  }while( rc==SQLITE_BUSY && doltliteRemoteDefaultBusyRetry(nBusy++) );
  if( rc!=SQLITE_OK ){
    chunkStoreRollback(pStore);
  }
  return rc;
}

/* Grow a response buffer while accounting its allocation against the shared
** global response-buffer budget across workers (skipped when pSrv==0). */
int remoteSrvGrowRespBuf(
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
  int *pContentRc,
  int *pFormat
){
  int contentLength = 0;
  int contentRc = 0;
  int seenContentLength = 0;
  int seenAuthorization = 0;
  const char *p = zPrefix;
  const char *pEnd;
  const char *pLineEnd = 0;
  const char *pScan;
  DoltliteHttpHeader hdr;
  int hrc;

  *pContentLength = 0;
  *pContentRc = 0;
  *pFormat = 0;
  if( zAuth && nAuthMax>0 ) zAuth[0] = '\0';
  if( nHeader<=0 || nHeader>nPrefix || nHeader>=MAX_HEADER_SIZE ) return -1;
  if( memchr(zPrefix, '\0', (size_t)nHeader)!=0 ) return -1;
  pEnd = zPrefix + nHeader;

  for(pScan=p; pScan+1<pEnd; pScan++){
    if( pScan[0]=='\r' && pScan[1]=='\n' ){
      pLineEnd = pScan;
      break;
    }
  }
  {
    const char *pSpace;
    int len;
    int nVer;
    if( !pLineEnd ) return -1;

    pSpace = (const char*)memchr(p, ' ', (size_t)(pLineEnd - p));
    if( !pSpace ) return -1;
    len = (int)(pSpace - p);
    if( len<=0 || len>=nMethodMax ) return -1;
    memcpy(zMethod, p, (size_t)len);
    zMethod[len] = '\0';
    p = pSpace + 1;

    pSpace = (const char*)memchr(p, ' ', (size_t)(pLineEnd - p));
    if( !pSpace ) return -1;
    len = (int)(pSpace - p);
    if( len<=0 || len>=nPathMax ) return -1;
    memcpy(zPath, p, (size_t)len);
    zPath[len] = '\0';
    p = pSpace + 1;

    nVer = (int)(pLineEnd - p);
    if( nVer!=8
     || (memcmp(p, "HTTP/1.1", 8)!=0 && memcmp(p, "HTTP/1.0", 8)!=0) ){
      return -1;
    }

    p = pLineEnd + 2;
  }
  while( (hrc = doltliteHttpNextHeader(&p, pEnd, 1, &hdr))!=0 ){
    if( hrc<0 ) return -1;
    if( doltliteHttpHeaderNameEquals(hdr.zName, (int)hdr.nName, "Content-Length") ){
      if( seenContentLength ){
        if( contentRc==0 ) contentRc = -1;
      }else{
        uint64_t nValue = 0;
        int rc = doltliteParseDecimal(
            hdr.zValue, hdr.zValue + hdr.nValue, MAX_REQUEST_BYTES, &nValue);
        seenContentLength = 1;
        if( rc==DOLTLITE_DECIMAL_RANGE ) contentRc = -2;
        else if( rc!=DOLTLITE_DECIMAL_OK ) contentRc = -1;
        else contentLength = (int)nValue;
      }
    }else if( doltliteHttpHeaderNameEquals(
                 hdr.zName, (int)hdr.nName, "Transfer-Encoding") ){
      /* Chunked request bodies are not implemented. */
      if( contentRc==0 ) contentRc = -1;
    }else if( doltliteHttpHeaderNameEquals(
                 hdr.zName, (int)hdr.nName, DOLTLITE_HTTP_FORMAT_HEADER) ){
      uint64_t nValue = 0;
      *pFormat = doltliteParseDecimal(hdr.zValue, hdr.zValue + hdr.nValue,
                                      0x7fffffff, &nValue)==DOLTLITE_DECIMAL_OK
               ? (int)nValue : -1;
    }else if( zAuth && nAuthMax>0
           && doltliteHttpHeaderNameEquals(
                hdr.zName, (int)hdr.nName, "Authorization") ){
      if( seenAuthorization ) return -1;
      seenAuthorization = 1;
      if( (int)hdr.nValue >= nAuthMax ) return -1;
      memcpy(zAuth, hdr.zValue, hdr.nValue);
      zAuth[hdr.nValue] = '\0';
    }
  }

  *pContentLength = contentRc==0 ? contentLength : 0;
  *pContentRc = contentRc;
  return 0;
}

int requestHeaderStatus(
  DoltliteServer *pSrv,
  const char *zPrefix, int nPrefix, int nHeader,
  int *pContentLength
){
  char zMethod[16], zPath[512], zAuth[1024];
  int contentRc;
  int iFormat;
  int rc;

  rc = parseRequestHeaders(zPrefix, nPrefix, nHeader,
                           zMethod, sizeof(zMethod), zPath, sizeof(zPath),
                           zAuth, sizeof(zAuth), pContentLength, &contentRc,
                           &iFormat);
  if( rc!=0 ) return 400;
  if( pSrv->authKeysDir
   && doltliteCredsVerifyBearer(zAuth, pSrv->audience, pSrv->authKeysDir,
                               (long)time(NULL), 0)!=0 ){
    return 401;
  }
  if( contentRc==-2 ) return 413;
  if( contentRc!=0 ) return 400;
  /* A client that names no format predates the header and is let through. */
  return iFormat==0 || iFormat==CHUNK_STORE_VERSION ? 200 : 426;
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
    sendSqliteError(fd, SQLITE_TOOBIG);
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

static void sendStoredChunk(DoltliteServer *pSrv, ChunkStore *pStore,
                            DoltliteConn *fd, const ProllyHash *pHash){
  u8 *pData = 0;
  int nData = 0;
  int rc = chunkStoreGet(pStore, pHash, &pData, &nData);
  if( rc!=SQLITE_OK ){
    sendSqliteError(fd, rc);
    return;
  }
  if( nData<0 || (i64)nData>MAX_RESPONSE_BYTES ){
    sqlite3_free(pData);
    sendSqliteError(fd, SQLITE_TOOBIG);
    return;
  }
  if( nData>0 && remoteSrvRespReserve(pSrv, nData)!=SQLITE_OK ){
    sqlite3_free(pData);
    sendResponseBudgetExceeded(fd);
    return;
  }

  sendOkOwned(fd, pData, nData, nData);
}

static void handleGetChunk(DoltliteServer *pSrv, ChunkStore *pStore,
                           DoltliteConn *fd, const char *zHexHash){
  ProllyHash hash;

  if( (int)strlen(zHexHash) != PROLLY_HASH_SIZE*2 ){
    sendBadRequest(fd);
    return;
  }

  if( doltliteHexToHash(zHexHash, &hash)!=SQLITE_OK ){
    sendBadRequest(fd);
    return;
  }

  sendStoredChunk(pSrv, pStore, fd, &hash);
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
  if( prollyHashIsEmpty(refsTableGetHash(&pStore->refs)) ){
    sendSqliteError(fd, SQLITE_NOTFOUND);
    return;
  }
  {
    u8 *pData = 0;
    int nData = 0;
    int rc = chunkStoreGetRefsBlob(pStore, refsTableGetHash(&pStore->refs),
                                   &pData, &nData);
    if( rc==SQLITE_OK && (i64)nData>MAX_RESPONSE_BYTES ) rc = SQLITE_TOOBIG;
    if( rc!=SQLITE_OK ){
      sqlite3_free(pData);
      sendSqliteError(fd, rc);
    }else if( nData>0 && remoteSrvRespReserve(pSrv, nData)!=SQLITE_OK ){
      sqlite3_free(pData);
      sendResponseBudgetExceeded(fd);
    }else{
      sendOkOwned(fd, pData, nData, nData);
    }
  }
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

int remoteSrvLockAndForceRefresh(ChunkStore *pStore){
  int nBusy = 0;
  int rc;
  do {
    rc = chunkStoreLockAndRefresh(pStore);
  }while( rc==SQLITE_BUSY && doltliteRemoteDefaultBusyRetry(nBusy++) );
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
    rc = chunkStoreRefsAddress(pBody, nBody, &refsHash);
    if( rc==SQLITE_OK
     && prollyHashCompare(refsTableGetHash(&pStore->refs), &refsHash)==0 ){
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

static int remoteSrvApplyRefs(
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
  if( pExpectedRefsHash
   && prollyHashCompare(refsTableGetHash(&pStore->refs), pExpectedRefsHash)!=0 ){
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
                          const u8 *pBody, int nBody, RemoteSrvHook *pHook,
                          int bConditional){
  int bMissing = 0;
  ProllyHash expectedRefsHash;
  const ProllyHash *pExpected = 0;
  char *zBranch = 0;
  int bForce = 0;
  const u8 *pRest = 0;
  int nRest = 0;
  int nMinRest = bConditional ? PROLLY_HASH_SIZE : 0;
  int rc;

  rc = remoteSrvParseRefsPrefix(pBody, nBody, &zBranch, &bForce,
                                &pRest, &nRest);
  if( rc!=SQLITE_OK || nRest<=nMinRest ){
    sqlite3_free(zBranch);
    sendBadRequest(fd);
    return;
  }
  if( bConditional ){
    memcpy(expectedRefsHash.data, pRest, PROLLY_HASH_SIZE);
    pExpected = &expectedRefsHash;
    pRest += PROLLY_HASH_SIZE;
    nRest -= PROLLY_HASH_SIZE;
  }

  rc = remoteSrvApplyRefs(pStore, pExpected, zBranch, bForce,
                          pRest, nRest, &bMissing, pHook);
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
  return remoteSrvApplyRefs(pStore, 0, zBranch, bForce, pBody, nBody,
                            &bMissing, 0);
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

static void sendRequestStatus(DoltliteConn *fd, int requestStatus){
  if( requestStatus==401 ) sendSqliteError(fd, SQLITE_AUTH);
  else if( requestStatus==413 ) sendSqliteError(fd, SQLITE_TOOBIG);
  else if( requestStatus==426 ) sendFormatMismatch(fd);
  else sendBadRequest(fd);
}

void handleRequest(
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
  int iFormat = 0;
  sqlite3_vfs *pVfs;
  RemoteSrvPending pending;
  RemoteSrvHook hook;
  RemoteSrvHook *pHook = 0;
  char zAuth[1024];
  char zHookPath[1024];
  char *zKid = 0;

  if( requestStatus!=200 ){
    sendRequestStatus(fd, requestStatus);
    return;
  }
  rc = parseRequestHeaders(zPrefix, nPrefix, nHeader,
                           zMethod, sizeof(zMethod),
                           zPath, sizeof(zPath),
                           zAuth, sizeof(zAuth),
                           &contentLength, &contentRc, &iFormat);
  if( rc!=0 || contentRc!=0 || contentLength!=nBody ){
    sendBadRequest(fd);
    return;
  }

  if( parsePath(zPath, zDbName, sizeof(zDbName),
                zEndpoint, sizeof(zEndpoint))!=0
   || !isSafeDbName(zDbName) ){
    sendSqliteError(fd, SQLITE_NOTFOUND);
    return;
  }

  route = classifyRemoteRoute(zMethod, zEndpoint);
  if( route==REMOTE_ROUTE_BAD_METHOD ){
    sendBadRequest(fd);
    return;
  }
  if( route==REMOTE_ROUTE_NOT_FOUND ){
    sendSqliteError(fd, SQLITE_NOTFOUND);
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
    sendSqliteError(fd, SQLITE_NOTFOUND);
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
      sendSqliteError(fd, SQLITE_AUTH);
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
        sendSqliteError(fd, SQLITE_NOTFOUND);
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
      handlePutRefs(pStore, fd, pBody, nBody, pHook, 0);
      break;
    case REMOTE_ROUTE_PUT_REFS_IF:
      handlePutRefs(pStore, fd, pBody, nBody, pHook, 1);
      break;
    default:
      sendSqliteError(fd, SQLITE_NOTFOUND);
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

#endif
#endif
