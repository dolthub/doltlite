#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#ifndef _WIN32
#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <unistd.h>
#endif
#include "sqlite3.h"
#include "doltlite_remotesrv.h"
#include "lib/c_test_common.h"

extern int doltliteRemoteSrvInitForTest(
  const DoltliteServeOpts *o,
  int *pMutexInit,
  int *pCondInit
);
extern int doltliteRemoteSrvDbCacheCountForTest(DoltliteServer *pSrv);
extern int doltliteRemoteSrvListenNonBlockForTest(
  const DoltliteServeOpts *o,
  int *pNonBlock
);

typedef struct FaultAllocator FaultAllocator;
struct FaultAllocator {
  sqlite3_mem_methods real;
  sqlite3_int64 nOutstanding;
  int nCall;
  int failAt;
  int triggered;
};

static FaultAllocator gFault;

static int shouldFail(void){
  gFault.nCall++;
  if( gFault.nCall==gFault.failAt ){
    gFault.triggered = 1;
    return 1;
  }
  return 0;
}

static void *faultMalloc(int n){
  void *p;
  if( shouldFail() ) return 0;
  p = gFault.real.xMalloc(n);
  if( p ) gFault.nOutstanding++;
  return p;
}

static void faultFree(void *p){
  if( !p ) return;
  gFault.nOutstanding--;
  gFault.real.xFree(p);
}

static void *faultRealloc(void *p, int n){
  void *pNew;
  if( !p ) return faultMalloc(n);
  if( shouldFail() ) return 0;
  pNew = gFault.real.xRealloc(p, n);
  return pNew;
}

static int faultSize(void *p){
  return gFault.real.xSize(p);
}

static int faultRoundup(int n){
  return gFault.real.xRoundup(n);
}

static int faultInit(void *pArg){
  (void)pArg;
  return gFault.real.xInit
       ? gFault.real.xInit(gFault.real.pAppData) : SQLITE_OK;
}

static void faultShutdown(void *pArg){
  (void)pArg;
  if( gFault.real.xShutdown ){
    gFault.real.xShutdown(gFault.real.pAppData);
  }
}

static int installFaultAllocator(void){
  sqlite3_mem_methods wrapped;
  int rc;

  sqlite3_shutdown();
  memset(&gFault, 0, sizeof(gFault));
  gFault.failAt = -1;
  rc = sqlite3_config(SQLITE_CONFIG_GETMALLOC, &gFault.real);
  if( rc!=SQLITE_OK ) return rc;
  wrapped = gFault.real;
  wrapped.xMalloc = faultMalloc;
  wrapped.xFree = faultFree;
  wrapped.xRealloc = faultRealloc;
  wrapped.xSize = faultSize;
  wrapped.xRoundup = faultRoundup;
  wrapped.xInit = faultInit;
  wrapped.xShutdown = faultShutdown;
  wrapped.pAppData = 0;
  rc = sqlite3_config(SQLITE_CONFIG_MALLOC, &wrapped);
  if( rc!=SQLITE_OK ) return rc;
  return sqlite3_initialize();
}

static void setFailure(int failAt){
  gFault.nCall = 0;
  gFault.failAt = failAt;
  gFault.triggered = 0;
}

#ifndef _WIN32
/* Sent with every request when set. */
static const char *zExtraHeader = "X-Doltlite-Format-Version: 13\r\n";

static int httpExchangeStatus(int port, const char *zMethod, const char *zPath){
  int fd;
  struct sockaddr_in sa;
  char zReq[512];
  char zResp[512];
  int nReq, nSent = 0, nRead = 0, status = 0;

  fd = socket(AF_INET, SOCK_STREAM, 0);
  if( fd<0 ) return -1;
  memset(&sa, 0, sizeof(sa));
  sa.sin_family = AF_INET;
  sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  sa.sin_port = htons((unsigned short)port);
  if( connect(fd, (struct sockaddr*)&sa, sizeof(sa))!=0 ){
    close(fd);
    return -1;
  }
  nReq = snprintf(zReq, sizeof(zReq),
                  "%s %s HTTP/1.1\r\nHost: localhost\r\n%sContent-Length: 0\r\n\r\n",
                  zMethod, zPath, zExtraHeader);
  while( nSent<nReq ){
    ssize_t w = send(fd, zReq + nSent, (size_t)(nReq - nSent), 0);
    if( w<=0 ) break;
    nSent += (int)w;
  }
  shutdown(fd, SHUT_WR);
  while( nRead < (int)sizeof(zResp)-1 ){
    ssize_t r = recv(fd, zResp + nRead, sizeof(zResp) - 1 - (size_t)nRead, 0);
    if( r<=0 ) break;
    nRead += (int)r;
  }
  close(fd);
  zResp[nRead] = '\0';
  if( sscanf(zResp, "HTTP/%*d.%*d %d", &status)!=1 ) return -1;
  return status;
}

static int httpConnectSendPartial(int port, const char *zPart){
  int fd;
  struct sockaddr_in sa;
  size_t n = strlen(zPart);
  size_t sent = 0;
  fd = socket(AF_INET, SOCK_STREAM, 0);
  if( fd<0 ) return -1;
  memset(&sa, 0, sizeof(sa));
  sa.sin_family = AF_INET;
  sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  sa.sin_port = htons((unsigned short)port);
  if( connect(fd, (struct sockaddr*)&sa, sizeof(sa))!=0 ){
    close(fd);
    return -1;
  }
  while( sent<n ){
    ssize_t w = send(fd, zPart + sent, n - sent, 0);
    if( w<=0 ){ close(fd); return -1; }
    sent += (size_t)w;
  }
  return fd;
}

static int httpFinishAndReadStatus(int fd, const char *zRest){
  char zResp[512];
  size_t n = strlen(zRest), sent = 0;
  int nRead = 0, status = -1;
  while( sent<n ){
    ssize_t w = send(fd, zRest + sent, n - sent, 0);
    if( w<=0 ){ close(fd); return -1; }
    sent += (size_t)w;
  }
  shutdown(fd, SHUT_WR);
  while( nRead < (int)sizeof(zResp)-1 ){
    ssize_t r = recv(fd, zResp + nRead, sizeof(zResp) - 1 - (size_t)nRead, 0);
    if( r<=0 ) break;
    nRead += (int)r;
  }
  close(fd);
  zResp[nRead] = '\0';
  sscanf(zResp, "HTTP/%*d.%*d %d", &status);
  return status;
}
#endif

int main(void){
  DoltliteServeOpts opts;
  sqlite3_int64 nBaseline;
  int mutexInit;
  int condInit;
  int cleanFailures = 1;
  int rc;
  int i;

  printf("=== RemoteSrv Initialization Failure Tests ===\n\n");
  rc = installFaultAllocator();
  check("install_fault_allocator", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return 1;

  memset(&opts, 0, sizeof(opts));
  opts.zDir = ".";
  opts.zBindAddr = "not-a-numeric-address";
  nBaseline = gFault.nOutstanding;

  setFailure(-1);
  for(i=0; i<1000; i++){
    rc = doltliteServeOpts(&opts);
    if( rc!=SQLITE_ERROR ) cleanFailures = 0;
    if( doltliteServeAsyncOpts(&opts)!=0 ) cleanFailures = 0;
  }
  check("repeated_invalid_address_fails", cleanFailures);
  check("repeated_invalid_address_frees_allocations",
        gFault.nOutstanding==nBaseline);

  mutexInit = -1;
  condInit = -1;
  rc = doltliteRemoteSrvInitForTest(&opts, &mutexInit, &condInit);
  check("invalid_address_init_fails", rc==SQLITE_ERROR);
  check("invalid_address_destroys_mutex", mutexInit==0);
  check("invalid_address_destroys_condition", condInit==0);

  opts.zBindAddr = "127.0.0.1";
  opts.authKeysDir = ".";
  opts.audience = 0;
  setFailure(-1);
  mutexInit = -1;
  condInit = -1;
  rc = doltliteRemoteSrvInitForTest(&opts, &mutexInit, &condInit);
  check("auth_keys_without_audience_fails", rc==SQLITE_ERROR);
  check("auth_keys_without_audience_destroys_mutex", mutexInit==0);
  check("auth_keys_without_audience_destroys_condition", condInit==0);
  check("auth_keys_without_audience_frees_allocations",
        gFault.nOutstanding==nBaseline);
  opts.authKeysDir = 0;

  opts.certFile = "cert.pem";
  opts.keyFile = 0;
  setFailure(-1);
  mutexInit = -1;
  condInit = -1;
  rc = doltliteRemoteSrvInitForTest(&opts, &mutexInit, &condInit);
  check("cert_without_key_fails", rc==SQLITE_ERROR);
  check("cert_without_key_destroys_mutex", mutexInit==0);
  check("cert_without_key_destroys_condition", condInit==0);
  check("cert_without_key_serve_opts_fails",
        doltliteServeOpts(&opts)==SQLITE_ERROR);
  check("cert_without_key_async_returns_null",
        doltliteServeAsyncOpts(&opts)==0);
  check("cert_without_key_frees_allocations",
        gFault.nOutstanding==nBaseline);

  opts.certFile = 0;
  opts.keyFile = "key.pem";
  setFailure(-1);
  mutexInit = -1;
  condInit = -1;
  rc = doltliteRemoteSrvInitForTest(&opts, &mutexInit, &condInit);
  check("key_without_cert_fails", rc==SQLITE_ERROR);
  check("key_without_cert_destroys_mutex", mutexInit==0);
  check("key_without_cert_destroys_condition", condInit==0);
  check("key_without_cert_serve_opts_fails",
        doltliteServeOpts(&opts)==SQLITE_ERROR);
  check("key_without_cert_async_returns_null",
        doltliteServeAsyncOpts(&opts)==0);
  check("key_without_cert_frees_allocations",
        gFault.nOutstanding==nBaseline);

  opts.certFile = "cert.pem";
  opts.keyFile = "";
  setFailure(-1);
  mutexInit = -1;
  condInit = -1;
  rc = doltliteRemoteSrvInitForTest(&opts, &mutexInit, &condInit);
  check("cert_with_empty_key_fails", rc==SQLITE_ERROR);
  check("cert_with_empty_key_destroys_mutex", mutexInit==0);
  check("cert_with_empty_key_destroys_condition", condInit==0);
  check("cert_with_empty_key_async_returns_null",
        doltliteServeAsyncOpts(&opts)==0);
  check("cert_with_empty_key_frees_allocations",
        gFault.nOutstanding==nBaseline);

  opts.certFile = "";
  opts.keyFile = "key.pem";
  setFailure(-1);
  mutexInit = -1;
  condInit = -1;
  rc = doltliteRemoteSrvInitForTest(&opts, &mutexInit, &condInit);
  check("empty_cert_with_key_fails", rc==SQLITE_ERROR);
  check("empty_cert_with_key_destroys_mutex", mutexInit==0);
  check("empty_cert_with_key_destroys_condition", condInit==0);
  check("empty_cert_with_key_async_returns_null",
        doltliteServeAsyncOpts(&opts)==0);
  check("empty_cert_with_key_frees_allocations",
        gFault.nOutstanding==nBaseline);

  opts.certFile = 0;
  opts.keyFile = 0;

  setFailure(1);
  mutexInit = -1;
  condInit = -1;
  rc = doltliteRemoteSrvInitForTest(&opts, &mutexInit, &condInit);
  check("directory_copy_oom_injected", gFault.triggered);
  check("directory_copy_oom_reported", rc==SQLITE_NOMEM);
  check("directory_copy_oom_destroys_mutex", mutexInit==0);
  check("directory_copy_oom_destroys_condition", condInit==0);
  check("directory_copy_oom_frees_allocations",
        gFault.nOutstanding==nBaseline);

  setFailure(2);
  check("async_directory_copy_oom_returns_null",
        doltliteServeAsyncOpts(&opts)==0);
  check("async_directory_copy_oom_injected", gFault.triggered);
  check("async_directory_copy_oom_frees_allocations",
        gFault.nOutstanding==nBaseline);

  /* ListenFd must be non-blocking so a client
  ** abort/RST between poll() and accept() cannot stall serverLoop() or
  ** deadlock doltliteServerStop(). */
  setFailure(-1);
  {
    int nonBlock = 0;
    DoltliteServer *pSrv;
    rc = doltliteRemoteSrvListenNonBlockForTest(&opts, &nonBlock);
    check("listen_fd_init_ok", rc==SQLITE_OK);
    check("listen_fd_is_nonblocking", nonBlock==1);
    check("listen_fd_test_frees_allocations",
          gFault.nOutstanding==nBaseline);

    pSrv = doltliteServeAsyncOpts(&opts);
    check("async_serve_for_rst_starts", pSrv!=0);
    if( pSrv ){
#ifndef _WIN32
      int port = doltliteServerPort(pSrv);
      int k;
      for(k=0; k<8; k++){
        int fd = socket(AF_INET, SOCK_STREAM, 0);
        if( fd>=0 ){
          struct sockaddr_in sa;
          struct linger lg;
          memset(&sa, 0, sizeof(sa));
          sa.sin_family = AF_INET;
          sa.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
          sa.sin_port = htons((unsigned short)port);
          lg.l_onoff = 1;
          lg.l_linger = 0;
          setsockopt(fd, SOL_SOCKET, SO_LINGER, &lg, sizeof(lg));
          if( connect(fd, (struct sockaddr*)&sa, sizeof(sa))==0 ){
            close(fd);
          }else{
            close(fd);
          }
        }
      }
#endif
      doltliteServerStop(pSrv);
    }
    check("async_serve_after_rst_frees_allocations",
          gFault.nOutstanding==nBaseline);
  }

  /* Startup validation (#6166): NULL opts, empty/missing/non-directory zDir,
  ** out-of-range port, and audience without authKeysDir must fail cleanly. */
  setFailure(-1);
  {
    DoltliteServeOpts bad;
    char zNotDir[256];
    FILE *fp;

    mutexInit = -1;
    condInit = -1;
    rc = doltliteRemoteSrvInitForTest(0, &mutexInit, &condInit);
    check("null_opts_init_fails", rc==SQLITE_ERROR);
    check("null_opts_destroys_mutex", mutexInit==0);
    check("null_opts_destroys_condition", condInit==0);
    check("null_opts_serve_fails", doltliteServeOpts(0)==SQLITE_ERROR);
    check("null_opts_async_returns_null", doltliteServeAsyncOpts(0)==0);
    check("null_opts_frees_allocations", gFault.nOutstanding==nBaseline);

    memset(&bad, 0, sizeof(bad));
    bad.zDir = 0;
    mutexInit = -1;
    condInit = -1;
    rc = doltliteRemoteSrvInitForTest(&bad, &mutexInit, &condInit);
    check("null_dir_init_fails", rc==SQLITE_ERROR);
    check("null_dir_destroys_mutex", mutexInit==0);
    check("null_dir_destroys_condition", condInit==0);
    check("null_dir_async_returns_null", doltliteServeAsyncOpts(&bad)==0);

    bad.zDir = "";
    mutexInit = -1;
    condInit = -1;
    rc = doltliteRemoteSrvInitForTest(&bad, &mutexInit, &condInit);
    check("empty_dir_init_fails", rc==SQLITE_ERROR);
    check("empty_dir_destroys_mutex", mutexInit==0);
    check("empty_dir_destroys_condition", condInit==0);
    check("empty_dir_serve_fails", doltliteServeOpts(&bad)==SQLITE_ERROR);
    check("empty_dir_async_returns_null", doltliteServeAsyncOpts(&bad)==0);

    bad.zDir = "/nonexistent-doltlite-remotesrv-dir-6166";
    rc = doltliteRemoteSrvInitForTest(&bad, &mutexInit, &condInit);
    check("missing_dir_init_fails", rc==SQLITE_ERROR);
    check("missing_dir_async_returns_null", doltliteServeAsyncOpts(&bad)==0);

    snprintf(zNotDir, sizeof(zNotDir), "remotesrv_not_a_dir_%d.tmp", 6166);
    fp = fopen(zNotDir, "wb");
    check("create_regular_file_for_dir_check", fp!=0);
    if( fp ) fclose(fp);
    bad.zDir = zNotDir;
    rc = doltliteRemoteSrvInitForTest(&bad, &mutexInit, &condInit);
    check("regular_file_dir_init_fails", rc==SQLITE_ERROR);
    check("regular_file_dir_async_returns_null",
          doltliteServeAsyncOpts(&bad)==0);
    remove(zNotDir);

    bad.zDir = ".";
    bad.port = -1;
    rc = doltliteRemoteSrvInitForTest(&bad, &mutexInit, &condInit);
    check("negative_port_init_fails", rc==SQLITE_ERROR);
    check("negative_port_async_returns_null", doltliteServeAsyncOpts(&bad)==0);

    bad.port = 65536;
    rc = doltliteRemoteSrvInitForTest(&bad, &mutexInit, &condInit);
    check("port_above_65535_init_fails", rc==SQLITE_ERROR);
    check("port_above_65535_async_returns_null",
          doltliteServeAsyncOpts(&bad)==0);

    bad.port = 0;
    bad.audience = "localhost";
    bad.authKeysDir = 0;
    rc = doltliteRemoteSrvInitForTest(&bad, &mutexInit, &condInit);
    check("audience_without_auth_keys_init_fails", rc==SQLITE_ERROR);
    check("audience_without_auth_keys_async_returns_null",
          doltliteServeAsyncOpts(&bad)==0);

    check("startup_validation_frees_allocations",
          gFault.nOutstanding==nBaseline);
  }

#ifndef _WIN32
  /* DB name safety & case-insensitive pDbCache deduplication (#6154). */
  setFailure(-1);
  {
    char zDirTmpl[] = DOLTLITE_TEST_TMPDIR "/doltlite-remotesrv-6154-XXXXXX";
    char *zTmpDir = mkdtemp(zDirTmpl);
    check("mkdtemp_for_aliasing_test", zTmpDir!=0);
    if( zTmpDir ){
      char zDbFile[256];
      char zUpperFile[256];
      sqlite3 *db = 0;
      DoltliteServeOpts aliasOpts;
      DoltliteServer *pSrv;

      snprintf(zDbFile, sizeof(zDbFile), "%s/app.db", zTmpDir);
      snprintf(zUpperFile, sizeof(zUpperFile), "%s/APP.DB", zTmpDir);
      rc = sqlite3_open(zDbFile, &db);
      check("create_aliasing_test_db", rc==SQLITE_OK && db!=0);
      if( db ){
        rc = sqlite3_exec(db, "CREATE TABLE t(x INT); INSERT INTO t VALUES(1);",
                          0, 0, 0);
        check("populate_aliasing_test_db", rc==SQLITE_OK);
        sqlite3_close(db);
      }

      memset(&aliasOpts, 0, sizeof(aliasOpts));
      aliasOpts.zDir = zTmpDir;
      aliasOpts.zBindAddr = "127.0.0.1";
      aliasOpts.port = 0;
      pSrv = doltliteServeAsyncOpts(&aliasOpts);
      check("start_aliasing_test_server", pSrv!=0);
      if( pSrv ){
        int port = doltliteServerPort(pSrv);
        static const char *const azUnsafe[] = {
          "/app.db./root",
          "/foo./has-chunks",
          "/CON/root",
          "/con.db/has-chunks",
          "/PRN/has-chunks",
          "/AUX.db/root",
          "/NUL/has-chunks",
          "/NUL.db/chunks",
          "/COM1/has-chunks",
          "/com9.db/has-chunks",
          "/LPT1/has-chunks",
          "/lpt9.db/has-chunks"
        };
        int allUnsafe404 = 1;
        int k;
        for(k=0; k<(int)(sizeof(azUnsafe)/sizeof(azUnsafe[0])); k++){
          const char *zMethod = strstr(azUnsafe[k], "/root") ? "GET" : "POST";
          if( httpExchangeStatus(port, zMethod, azUnsafe[k])!=404 ){
            allUnsafe404 = 0;
          }
        }
        check("unsafe_db_names_rejected_404", allUnsafe404);
        check("unsafe_db_names_no_cache_entries",
              doltliteRemoteSrvDbCacheCountForTest(pSrv)==0);

        check("canonical_app_db_root_200",
              httpExchangeStatus(port, "GET", "/app.db/root")==200);
        check("canonical_app_db_creates_one_cache_entry",
              doltliteRemoteSrvDbCacheCountForTest(pSrv)==1);

        zExtraHeader = "X-Doltlite-Format-Version: 12\r\n";
        check("other_format_version_refused_426",
              httpExchangeStatus(port, "GET", "/app.db/root")==426);
        zExtraHeader = "";
        check("no_format_version_refused_426",
              httpExchangeStatus(port, "GET", "/app.db/root")==426);
        zExtraHeader = "X-Doltlite-Format-Version: 13\r\n";
        check("same_format_version_200",
              httpExchangeStatus(port, "GET", "/app.db/root")==200);

        /* Split-write pending connections exercise both i < nPending (swap)
        ** and i == nPending (skip self-assignment) in serverLoop() (#6503). */
        {
          int fd1 = httpConnectSendPartial(port, "GET /app.db/root ");
          int fd2 = httpConnectSendPartial(port, "GET /app.db/root ");
          check("split_pending_connects_ok", fd1>=0 && fd2>=0);
          if( fd1>=0 && fd2>=0 ){
            const char *zTail = "HTTP/1.1\r\nHost: localhost\r\n"
                                "X-Doltlite-Format-Version: 13\r\n"
                                "Content-Length: 0\r\n\r\n";
            usleep(20000);
            check("split_pending_first_200",
                  httpFinishAndReadStatus(fd1, zTail)==200);
            usleep(20000);
            check("split_pending_second_200",
                  httpFinishAndReadStatus(fd2, zTail)==200);
          }else{
            if( fd1>=0 ) close(fd1);
            if( fd2>=0 ) close(fd2);
          }
        }

        if( access(zUpperFile, F_OK)==0 ){
          check("mixed_case_App_db_200",
                httpExchangeStatus(port, "GET", "/App.db/root")==200);
          check("mixed_case_APP_db_200",
                httpExchangeStatus(port, "GET", "/APP.db/root")==200);
          check("mixed_case_aPp_dB_200",
                httpExchangeStatus(port, "GET", "/aPp.dB/root")==200);
          check("mixed_case_ApP_DB_has_chunks_200",
                httpExchangeStatus(port, "POST", "/ApP.DB/has-chunks")==200);
          check("case_aliasing_does_not_duplicate_db_cache",
                doltliteRemoteSrvDbCacheCountForTest(pSrv)==1);
        }
        doltliteServerStop(pSrv);
      }
      dlTestRemoveDb(zDbFile);
      rmdir(zTmpDir);
    }
    check("aliasing_test_frees_allocations",
          gFault.nOutstanding==nBaseline);
  }
#endif

  setFailure(-1);
  sqlite3_shutdown();
  sqlite3_config(SQLITE_CONFIG_MALLOC, &gFault.real);

  return dlTestSummary();
}
