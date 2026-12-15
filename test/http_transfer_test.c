#include "sqlite3.h"
#include "doltlite_remote.h"
#include "doltlite_creds.h"
#include "doltlite_tls.h"
#include "doltlite_net.h"
#include "lib/c_test_sql.h"

extern int doltliteHttpRemotePrepareAuthForTest(
  DoltliteRemote *pRemote,
  char **ppHost,
  char **ppAudience
);
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <sys/socket.h>
#include <sys/select.h>
#include <sys/time.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <errno.h>

enum {
  SLOW_READ, STALL_READ, SLOW_UPLOAD, STALL_UPLOAD, STALE_UPLOAD, DROP_UPLOAD, DROP_ACK,
  DROP_ALWAYS, DROP_REFS, DROP_REFS_IF, DROP_COMMIT, REJECT_UPLOAD,
  RETRY_REFS_IF, RETRY_COMMIT, STALE_REFS, STALE_REFS_IF, STALE_COMMIT,
  STALE_REFS_RACE, BUSY_COMMIT, INTERIM_100_SPLIT, INTERIM_COALESCED,
  INTERIM_TOO_MANY, STATUS_304_CL, CHUNKED_KEEPALIVE, CHUNKED_1BYTE,
  CHUNKED_PREMATURE_EOF
};
typedef struct TransferServer TransferServer;
struct TransferServer {
  int fd, port, stop, mode, connections, uploads, commits, refs, reads, stored, bad;
  unsigned char *body;
  int nBody;
  pthread_mutex_t mutex;
  pthread_t thread;
  DoltliteTlsServer *tls;
  sqlite3 *cancelDb;
};
static int stopped(TransferServer *s){
  int stop;
  pthread_mutex_lock(&s->mutex);
  stop = s->stop;
  pthread_mutex_unlock(&s->mutex);
  return stop;
}
static int reply(DoltliteConn *c, int status, const void *body, int size){
  char header[160];
  int n = snprintf(header, sizeof(header),
      "HTTP/1.1 %d Result\r\nContent-Length: %d\r\n"
      "X-Doltlite-Format-Version: 13\r\nConnection: keep-alive\r\n\r\n",
      status, size);
  return doltliteConnWriteAll(c, header, n)
      || (body && size && doltliteConnWriteAll(c, body, size));
}
static void handle(TransferServer *s, DoltliteConn *c){
  while( !stopped(s) ){
    char header[8192], method[16], path[128], expectedHost[64];
    const char *length;
    unsigned char *body = 0;
    int n = 0, size = 0, offset = 0, isUpload;
    while( n<(int)sizeof(header)-1 ){
      if( doltliteConnRead(c, header+n, 1)!=1 ) return;
      n++;
      if( n>=4 && memcmp(header+n-4, "\r\n\r\n", 4)==0 ) break;
    }
    header[n] = 0;
    if( sscanf(header, "%15s %127s", method, path)!=2 ){ s->bad++; return; }
    snprintf(expectedHost, sizeof(expectedHost), "\r\nHost: localhost:%d\r\n", s->port);
    if( !strstr(header, expectedHost) ){ s->bad++; return; }
    length = strstr(header, "Content-Length:");
    if( length ) size = atoi(length+15);
    if( size<0 || size>40*1024*1024 ){ s->bad++; return; }
    isUpload = strcmp(method, "POST")==0 && strcmp(path, "/repo.db/chunks")==0;
    if( isUpload ) s->uploads++;
    if( isUpload && s->mode==STALL_UPLOAD ){
      if( s->cancelDb ){
        sqlite3_sleep(50);
        sqlite3_interrupt(s->cancelDb);
      }
      while( !stopped(s) ) sqlite3_sleep(10);
      return;
    }
    if( isUpload && (s->mode==DROP_ALWAYS || (s->mode==DROP_UPLOAD && s->uploads==1)) ) return;
    if( size ) body = malloc(size);
    if( size && !body ){ s->bad++; return; }
    while( offset<size ){
      int want = size-offset;
      int got;
      if( want>32768 ) want = 32768;
      got = doltliteConnRead(c, body+offset, want);
      if( got<=0 ){ free(body); return; }
      offset += got;
      if( s->mode==SLOW_UPLOAD && size-offset>4*1024*1024 ) sqlite3_sleep(15);
    }
    if( isUpload ){
      ProllyHash computed;
      if( size<PROLLY_HASH_SIZE+4 ){ s->bad++; free(body); return; }
      prollyHashCompute(body+PROLLY_HASH_SIZE+4, size-PROLLY_HASH_SIZE-4, &computed);
      if( memcmp(body, computed.data, PROLLY_HASH_SIZE) ) s->bad++;
      if( s->mode==REJECT_UPLOAD ){
        free(body);
        reply(c, 403, 0, 0);
        return;
      }
      if( s->body ){
        if( size!=s->nBody || memcmp(body, s->body, size) ) s->bad++;
        free(body);
      }else{
        s->body = body;
        s->nBody = size;
        s->stored++;
      }
      if( s->mode==DROP_ACK && s->uploads==1 ) return;
      if( reply(c, 200, 0, 0) ) return;
    }else{
      free(body);
      if( strcmp(method, "PUT")==0 ){
        s->refs++;
        if( s->mode==DROP_REFS || s->mode==DROP_REFS_IF ) return;
        if( s->mode==RETRY_REFS_IF && s->refs==1 ) return;
        if( s->mode==STALE_REFS_RACE && s->refs==1 ) return;
        if( reply(c, 200, 0, 0) ) return;
      }else if( strcmp(path, "/repo.db/commit")==0 ){
        s->commits++;
        if( s->mode==DROP_COMMIT ) return;
        if( s->mode==RETRY_COMMIT && s->commits==1 ) return;
        if( s->mode==BUSY_COMMIT && s->commits<=2 ){
          const char *busy = "{\"code\":\"busy\",\"sqlite\":5,\"message\":\"database is locked\"}";
          if( reply(c, 503, busy, (int)strlen(busy)) ) return;
          continue;
        }
        if( reply(c, 200, 0, 0) ) return;
      }else if( strcmp(path, "/repo.db/refs")==0 ){
        s->reads++;
        if( s->mode==SLOW_READ || s->mode==STALL_READ ){
          int i;
          if( reply(c, 200, 0, 24) ) return;
          if( s->mode==STALL_READ ){
            char ignored;
            if( s->cancelDb ){
              sqlite3_sleep(50);
              sqlite3_interrupt(s->cancelDb);
            }
            doltliteConnRead(c, &ignored, 1);
            return;
          }
          for(i=0; i<24; i++){
            sqlite3_sleep(150);
            if( doltliteConnWriteAll(c, "x", 1) ) return;
          }
        }else if( s->mode==INTERIM_100_SPLIT ){
          const char *interim = "HTTP/1.1 100 Continue\r\n\r\n";
          const char *payload = s->reads==1 ? "abcd" : "efgh";
          if( doltliteConnWriteAll(c, interim, (int)strlen(interim)) ) return;
          sqlite3_sleep(20);
          if( reply(c, 200, payload, 4) ) return;
        }else if( s->mode==INTERIM_COALESCED ){
          const char *msg = s->reads==1
              ? "HTTP/1.1 100 Continue\r\n\r\n"
                "HTTP/1.1 103 Early Hints\r\nLink: </x>\r\n\r\n"
                "HTTP/1.1 200 OK\r\nX-Doltlite-Format-Version: 13\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\nwxyz"
              : "HTTP/1.1 100 Continue\r\n\r\n"
                "HTTP/1.1 200 OK\r\nX-Doltlite-Format-Version: 13\r\nContent-Length: 4\r\nConnection: keep-alive\r\n\r\n1234";
          if( doltliteConnWriteAll(c, msg, (int)strlen(msg)) ) return;
        }else if( s->mode==INTERIM_TOO_MANY ){
          int i;
          const char *interim = "HTTP/1.1 100 Continue\r\n\r\n";
          for(i=0; i<9; i++){
            if( doltliteConnWriteAll(c, interim, (int)strlen(interim)) ) return;
          }
          if( reply(c, 200, "ok", 2) ) return;
        }else if( s->mode==STATUS_304_CL ){
          if( s->reads==1 ){
            const char *msg = "HTTP/1.1 304 Not Modified\r\nContent-Length: 500\r\nConnection: keep-alive\r\n\r\n";
            if( doltliteConnWriteAll(c, msg, (int)strlen(msg)) ) return;
          }else{
            if( reply(c, 200, "ok", 2) ) return;
          }
        }else if( s->mode==CHUNKED_KEEPALIVE ){
          if( s->reads==1 ){
            static const unsigned char msg[] =
                "HTTP/1.1 200 OK\r\nX-Doltlite-Format-Version: 13\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n"
                "4;ext=foo\r\nWi\0i\r\n"
                "05 ; bar=\"baz\"\r\npedia\r\n"
                "0;last=1\r\nX-Trailer: value\r\n\r\n";
            if( doltliteConnWriteAll(c, msg, (int)sizeof(msg)-1) ) return;
          }else{
            const char *msg =
                "HTTP/1.1 200 OK\r\nX-Doltlite-Format-Version: 13\r\nTransfer-Encoding: CHUNKED\r\nConnection: keep-alive\r\n\r\n"
                "A\r\n0123456789\r\n0\r\n\r\n";
            if( doltliteConnWriteAll(c, msg, (int)strlen(msg)) ) return;
          }
        }else if( s->mode==CHUNKED_1BYTE ){
          const char *msg =
              "HTTP/1.1 200 OK\r\nX-Doltlite-Format-Version: 13\r\nTransfer-Encoding: chunked\r\nConnection: keep-alive\r\n\r\n"
              "3;k=v\r\nabc\r\n2\r\nde\r\n0\r\nX-T: 1\r\n\r\n";
          int i, nMsg = (int)strlen(msg);
          for(i=0; i<nMsg; i++){
            if( doltliteConnWriteAll(c, msg+i, 1) ) return;
          }
        }else if( s->mode==CHUNKED_PREMATURE_EOF ){
          const char *msg =
              "HTTP/1.1 200 OK\r\nX-Doltlite-Format-Version: 13\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n"
              "5\r\nhel";
          (void)doltliteConnWriteAll(c, msg, (int)strlen(msg));
          return;
        }else{
          if( reply(c, 200, "x", 1)
           || s->mode==STALE_UPLOAD
           || s->mode==STALE_REFS
           || s->mode==STALE_REFS_IF
           || s->mode==STALE_COMMIT ) return;
        }
      }else if( strncmp(path, "/repo.db/chunk/", 15)==0 ){
        if( s->nBody<PROLLY_HASH_SIZE+4 ){ s->bad++; return; }
        if( reply(c, 200, s->body+PROLLY_HASH_SIZE+4, s->nBody-PROLLY_HASH_SIZE-4) ) return;
      }else{
        s->bad++;
        return;
      }
    }
  }
}
static void *serve(void *arg){
  TransferServer *s = arg;
  while( !stopped(s) ){
    fd_set reads;
    struct timeval wait = {0, 100000};
    int fd, small = 32768;
    struct timeval timeout = {5, 0};
    DoltliteConn *c;
    FD_ZERO(&reads);
    FD_SET(s->fd, &reads);
    if( select(s->fd+1, &reads, 0, 0, &wait)<=0 ) continue;
    fd = accept(s->fd, 0, 0);
    if( fd<0 ) continue;
    s->connections++;
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
    if( s->mode==SLOW_UPLOAD || s->mode==STALL_UPLOAD ) setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &small, sizeof(small));
    c = s->tls ? doltliteConnServerAttach(s->tls, fd) : doltliteConnFromFd(fd);
    if( !c ){ s->bad++; continue; }
    if( !s->tls || doltliteConnHandshakeStep(c)==0 ) handle(s, c);
    doltliteConnClose(c);
  }
  return 0;
}
static int start(TransferServer *s, int mode, DoltliteTlsServer *tls,
                 sqlite3 *cancelDb){
  struct sockaddr_in addr;
  socklen_t len = sizeof(addr);
  memset(s, 0, sizeof(*s));
  s->mode = mode;
  s->tls = tls;
  s->cancelDb = cancelDb;
  pthread_mutex_init(&s->mutex, 0);
  s->fd = socket(AF_INET, SOCK_STREAM, 0);
  memset(&addr, 0, sizeof(addr));
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if( s->fd<0 || bind(s->fd, (struct sockaddr*)&addr, sizeof(addr))
   || listen(s->fd, 8) || getsockname(s->fd, (struct sockaddr*)&addr, &len) ) return 0;
  s->port = ntohs(addr.sin_port);
  return pthread_create(&s->thread, 0, serve, s)==0;
}
static void stop(TransferServer *s){
  pthread_mutex_lock(&s->mutex);
  s->stop = 1;
  pthread_mutex_unlock(&s->mutex);
  pthread_join(s->thread, 0);
  close(s->fd);
  pthread_mutex_destroy(&s->mutex);
}
static void runCase(int mode, const char *name, DoltliteTlsServer *tls){
  TransferServer s;
  DoltliteRemote *r;
  char url[128];
  int before = nFail, rc = SQLITE_ERROR, n = 0;
  unsigned char *data = 0, *out = 0;
  ProllyHash hash;
  check("start test server", start(&s, mode, tls, 0));
  if( nFail!=before ) return;
  snprintf(url, sizeof(url), "%s://localhost:%d/repo.db", tls ? "https" : "http", s.port);
  r = doltliteHttpRemoteOpen(url);
  check("open HTTP remote", r!=0);
  if( !r ){ stop(&s); return; }
  if( mode==SLOW_READ || mode==STALL_READ ){
    rc = r->xGetRefs(r, &out, &n);
    if( mode==SLOW_READ ) check("response progresses beyond total timeout", rc==SQLITE_OK && n==24);
    else check("stalled response names timeout", rc!=SQLITE_OK && r->xErrMsg(r)
        && strstr(r->xErrMsg(r), "timed out")!=0);
    sqlite3_free(out);
  }else if( mode==DROP_REFS || mode==DROP_REFS_IF || mode==RETRY_REFS_IF ){
    memset(&hash, 0, sizeof(hash));
    rc = mode==DROP_REFS
        ? r->xSetRefs(r, "main", 0, (const unsigned char*)"x", 1)
        : r->xSetRefsIf(r, &hash, "main", 0, (const unsigned char*)"x", 1);
    check("queue refs update", rc==SQLITE_OK);
    rc = r->xCommit(r);
    if( mode==RETRY_REFS_IF ) check("CAS refs retry succeeds", rc==SQLITE_OK);
    else check("ambiguous ref update fails", rc!=SQLITE_OK);
  }else if( mode==DROP_COMMIT || mode==RETRY_COMMIT || mode==BUSY_COMMIT ){
    rc = r->xCommit(r);
    if( mode==DROP_COMMIT ) check("ambiguous commit fails", rc!=SQLITE_OK);
    else check("commit retry succeeds", rc==SQLITE_OK);
  }else if( mode==STALE_REFS || mode==STALE_REFS_IF || mode==STALE_COMMIT
         || mode==STALE_REFS_RACE ){
    memset(&hash, 0, sizeof(hash));
    check("prime cached connection", r->xGetRefs(r, &out, &n)==SQLITE_OK);
    sqlite3_free(out);
    out = 0;
    if( mode!=STALE_REFS_RACE ) sqlite3_sleep(20);
    if( mode==STALE_REFS || mode==STALE_REFS_RACE ){
      check("queue refs", r->xSetRefs(r, "main", 0, (const unsigned char*)"x", 1)==SQLITE_OK);
    }else if( mode==STALE_REFS_IF ){
      check("queue refs-if", r->xSetRefsIf(r, &hash, "main", 0, (const unsigned char*)"x", 1)==SQLITE_OK);
    }
    rc = r->xCommit(r);
    check("stale keep-alive push succeeds", rc==SQLITE_OK);
  }else if( mode==INTERIM_100_SPLIT || mode==INTERIM_COALESCED ){
    const char *want1 = mode==INTERIM_100_SPLIT ? "abcd" : "wxyz";
    const char *want2 = mode==INTERIM_100_SPLIT ? "efgh" : "1234";
    rc = r->xGetRefs(r, &out, &n);
    check("interim response 1", rc==SQLITE_OK && n==4 && memcmp(out, want1, 4)==0);
    sqlite3_free(out);
    out = 0;
    rc = r->xGetRefs(r, &out, &n);
    check("interim response 2 keep-alive", rc==SQLITE_OK && n==4 && memcmp(out, want2, 4)==0);
    sqlite3_free(out);
  }else if( mode==INTERIM_TOO_MANY ){
    rc = r->xGetRefs(r, &out, &n);
    check("too many 1xx rejected", rc==SQLITE_PROTOCOL);
    sqlite3_free(out);
  }else if( mode==STATUS_304_CL ){
    long long t0 = doltliteMonotonicMs();
    long long elapsed;
    rc = r->xGetRefs(r, &out, &n);
    elapsed = doltliteMonotonicMs() - t0;
    check("304 with Content-Length does not hang", rc!=SQLITE_OK && elapsed<1000);
    sqlite3_free(out);
    out = 0;
    rc = r->xGetRefs(r, &out, &n);
    check("keep-alive healthy after 304", rc==SQLITE_OK && n==2 && memcmp(out, "ok", 2)==0);
    sqlite3_free(out);
  }else if( mode==CHUNKED_KEEPALIVE ){
    static const unsigned char want1[] = {'W','i','\0','i','p','e','d','i','a'};
    rc = r->xGetRefs(r, &out, &n);
    check("chunked response 1", rc==SQLITE_OK && n==9 && memcmp(out, want1, 9)==0);
    sqlite3_free(out);
    out = 0;
    rc = r->xGetRefs(r, &out, &n);
    check("chunked response 2 keep-alive", rc==SQLITE_OK && n==10 && memcmp(out, "0123456789", 10)==0);
    sqlite3_free(out);
  }else if( mode==CHUNKED_1BYTE ){
    rc = r->xGetRefs(r, &out, &n);
    check("1-byte chunked response", rc==SQLITE_OK && n==5 && memcmp(out, "abcde", 5)==0);
    sqlite3_free(out);
  }else if( mode==CHUNKED_PREMATURE_EOF ){
    rc = r->xGetRefs(r, &out, &n);
    check("premature chunked EOF fails", rc!=SQLITE_OK);
    sqlite3_free(out);
  }else{
    int size = mode==SLOW_UPLOAD || mode==STALL_UPLOAD || mode==DROP_UPLOAD
             || mode==DROP_ALWAYS ? 16*1024*1024 : 128*1024;
    data = malloc(size);
    check("allocate chunk", data!=0);
    if( data ){
      if( mode==STALE_UPLOAD ){
        check("prime cached connection", r->xGetRefs(r, &out, &n)==SQLITE_OK);
        sqlite3_free(out);
        out = 0;
      }
      memset(data, 'a', size);
      prollyHashCompute(data, size, &hash);
      check("queue upload", r->xPutChunk(r, &hash, data, size)==SQLITE_OK);
      rc = r->xCommit(r);
      if( mode==STALL_UPLOAD ) check("stalled upload names timeout", rc!=SQLITE_OK && r->xErrMsg(r)
          && strstr(r->xErrMsg(r), "upload timed out")!=0);
      else if( mode==DROP_ALWAYS || mode==REJECT_UPLOAD ) check("failed upload is bounded", rc!=SQLITE_OK);
      else{
        check("upload succeeds", rc==SQLITE_OK);
        if( rc==SQLITE_OK ){
          rc = r->xGetChunk(r, &hash, &out, &n);
          check("retried chunk is unchanged", rc==SQLITE_OK && n==size && memcmp(out, data, size)==0);
          sqlite3_free(out);
        }
      }
      free(data);
    }
  }
  if( nFail!=before ) fprintf(stderr, "%s: %s\n", name, r->xErrMsg(r) ? r->xErrMsg(r) : "no transport error");
  r->xClose(r);
  stop(&s);
  check("server protocol", s.bad==0);
  if( mode==DROP_REFS ) check("non-CAS refs update is not replayed", s.refs==1 && s.commits==0);
  if( mode==DROP_REFS_IF ) check("CAS refs retry is bounded", s.refs==2 && s.commits==0);
  if( mode==RETRY_REFS_IF ) check("CAS refs retried once", s.refs==2 && s.commits==1);
  if( mode==DROP_COMMIT ) check("commit retry is bounded", s.commits==2);
  if( mode==RETRY_COMMIT ) check("commit retried once", s.commits==2);
  if( mode==BUSY_COMMIT ) check("commit retried on SQLITE_BUSY", s.commits==3);
  if( mode==STALE_REFS ) check("stale refs connection reopened", s.connections==2 && s.refs==1 && s.commits==1);
  if( mode==STALE_REFS_IF ) check("stale refs-if connection reopened", s.connections==2 && s.refs==1 && s.commits==1);
  if( mode==STALE_COMMIT ) check("stale commit connection reopened", s.connections==2 && s.commits==1);
  if( mode==STALE_REFS_RACE ) check("reused refs race retried on fresh conn", s.connections==2 && s.refs==2 && s.commits==1);
  if( mode==INTERIM_100_SPLIT || mode==INTERIM_COALESCED ) check("interim responses preserved keep-alive", s.connections==1 && s.reads==2);
  if( mode==STATUS_304_CL ) check("304 preserved keep-alive", s.connections==1 && s.reads==2);
  if( mode==CHUNKED_KEEPALIVE ) check("chunked preserved keep-alive", s.connections==1 && s.reads==2);
  if( mode==STALL_READ ) check("stalled read is not replayed", s.reads==1);
  if( mode==STALL_UPLOAD ) check("stalled upload is not replayed", s.uploads==1);
  if( mode==STALE_UPLOAD ) check("stale upload connection reopened", s.connections==2 && s.uploads==1);
  if( mode==DROP_ALWAYS ) check("upload retry limit", s.uploads==2);
  if( mode==REJECT_UPLOAD ) check("HTTP rejection is not replayed", s.uploads==1);
  if( mode==DROP_UPLOAD || mode==DROP_ACK ) check("upload retried once", s.uploads==2 && s.stored==1 && s.commits==1);
  free(s.body);
  printf("%s %s: %s\n", tls ? "HTTPS" : "HTTP", name, nFail==before ? "PASS" : "FAIL");
}

static void testInterruptSocket(DoltliteTlsServer *tls, int upload){
  TransferServer s;
  sqlite3 *db = 0;
  DoltliteRemote *r = 0;
  char url[128], sql[192];
  long long began;
  int before = nFail;
  int rc = SQLITE_ERROR;
  check("interrupt: open database", sqlite3_open(":memory:", &db)==SQLITE_OK);
  if( nFail!=before ){ sqlite3_close(db); return; }
  check("interrupt: start server", start(&s, upload ? STALL_UPLOAD : STALL_READ,
                                         tls, db));
  if( nFail!=before ){ sqlite3_close(db); return; }
  snprintf(url, sizeof(url), "%s://localhost:%d/repo.db", tls ? "HTTPS" : "HTTP", s.port);
  began = doltliteMonotonicMs();
  if( upload ){
    int nData = 16*1024*1024;
    u8 *data = sqlite3_malloc(nData);
    ProllyHash hash;
    r = doltliteHttpRemoteOpen(url);
    check("interrupt: open upload and allocate chunk", r && data);
    if( r && data ){
      r->db = db;
      memset(data, 'x', nData);
      prollyHashCompute(data, nData, &hash);
      rc = r->xPutChunk(r, &hash, data, nData);
      if( rc==SQLITE_OK ) rc = r->xCommit(r);
    }
    sqlite3_free(data);
  }else{
    sqlite3_snprintf(sizeof(sql), sql, "SELECT dolt_clone(%Q)", url);
    rc = sqlite3_exec(db, sql, 0, 0, 0);
  }
  check(upload ? "stalled socket write is interrupted"
               : "stalled clone read returns SQLITE_INTERRUPT",
        rc==SQLITE_INTERRUPT && doltliteMonotonicMs()-began<3000);
  if( r ) r->xClose(r);
  stop(&s);
  check("interrupt: request reached server once",
        upload ? s.uploads==1 && s.refs==0 : s.reads==1);
  check("interrupt: connection is usable",
        sqlite3_get_autocommit(db)
        && sqlite3_exec(db, "CREATE TABLE reuse(id INTEGER PRIMARY KEY)", 0, 0, 0)==SQLITE_OK);
  sqlite3_close(db);
  printf("%s interrupt %s: %s\n", tls ? "HTTPS" : "HTTP",
         upload ? "write" : "read", nFail==before ? "PASS" : "FAIL");
}
static void testHostHeaderFormat(void){
  static const struct {
    const char *zHost;
    int port;
    int useTls;
    const char *zExpected;
  } cases[] = {
    { "example.com", 80,   0, "example.com" },
    { "example.com", 8080, 0, "example.com:8080" },
    { "example.com", 443,  0, "example.com:443" },
    { "example.com", 443,  1, "example.com" },
    { "example.com", 8443, 1, "example.com:8443" },
    { "example.com", 80,   1, "example.com:80" },
    { "127.0.0.1",   80,   0, "127.0.0.1" },
    { "127.0.0.1",   8080, 0, "127.0.0.1:8080" },
    { "::1",         80,   0, "[::1]" },
    { "::1",         8080, 0, "[::1]:8080" },
    { "::1",         443,  1, "[::1]" },
    { "::1",         8443, 1, "[::1]:8443" },
    { "[::1]",       8080, 0, "[::1]:8080" },
  };
  int i;
  int before = nFail;
  for(i=0; i<(int)(sizeof(cases)/sizeof(cases[0])); i++){
    char *zGot = doltliteHttpFormatHostHeader(
        cases[i].zHost, cases[i].port, cases[i].useTls);
    int ok = zGot!=0 && strcmp(zGot, cases[i].zExpected)==0;
    if( !ok ){
      fprintf(stderr, "Host format mismatch for %s:%d (tls=%d): got '%s', expected '%s'\n",
              cases[i].zHost, cases[i].port, cases[i].useTls,
              zGot ? zGot : "(null)", cases[i].zExpected);
    }
    check("format Host header", ok);
    sqlite3_free(zGot);
  }
  printf("Host header formatting: %s\n", nFail==before ? "PASS" : "FAIL");
}

typedef struct Ipv6ProbeServer Ipv6ProbeServer;
struct Ipv6ProbeServer {
  int fd;
  int port;
  int hostOk;
  const char *zFormat;
};

static void *serveIpv6Once(void *arg){
  Ipv6ProbeServer *s = (Ipv6ProbeServer*)arg;
  int fd = accept(s->fd, 0, 0);
  if( fd>=0 ){
    char buf[4096];
    char expectedHost[64];
    int n = 0;
    char resp[160];
    struct timeval tv = {5, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
    while( n<(int)sizeof(buf)-1 ){
      ssize_t got = recv(fd, buf+n, 1, 0);
      if( got<=0 ) break;
      n++;
      if( n>=4 && memcmp(buf+n-4, "\r\n\r\n", 4)==0 ) break;
    }
    buf[n] = 0;
    snprintf(expectedHost, sizeof(expectedHost), "\r\nHost: [::1]:%d\r\n", s->port);
    s->hostOk = strstr(buf, expectedHost)!=0;
    snprintf(resp, sizeof(resp), "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n%s"
             "Connection: close\r\n\r\nok", s->zFormat);
    (void)send(fd, resp, strlen(resp), 0);
    close(fd);
  }
  return 0;
}

static void testIpv6UrlParsing(void){
  static const char *validUrls[] = {
    "http://[::1]:8080/mydb",
    "http://[::1]/mydb",
    "http://[2001:db8::1]:9000/mydb",
    "https://[::1]/mydb",
    "https://[2001:db8::1]:8443/mydb",
  };
  static const char *invalidUrls[] = {
    "http://[::1/mydb",
    "http://[]/mydb",
    "http://[::1]junk/mydb",
    "http://[::1]:0/mydb",
    "http://[::1]:99999/mydb",
    "http://[::1/foo]/mydb",
    "http://[[::1]]/mydb",
    "http://[2001:db8::1]:9000",
  };
  int i;
  int before = nFail;
  for(i=0; i<(int)(sizeof(validUrls)/sizeof(validUrls[0])); i++){
    DoltliteRemote *r = doltliteHttpRemoteOpen(validUrls[i]);
    if( !r ){
      fprintf(stderr, "expected valid IPv6 URL to open: %s\n", validUrls[i]);
    }
    check("open valid IPv6 URL", r!=0);
    if( r ) r->xClose(r);
  }
  for(i=0; i<(int)(sizeof(invalidUrls)/sizeof(invalidUrls[0])); i++){
    DoltliteRemote *r = doltliteHttpRemoteOpen(invalidUrls[i]);
    if( r ){
      fprintf(stderr, "expected invalid IPv6 URL to fail: %s\n", invalidUrls[i]);
      r->xClose(r);
    }
    check("reject invalid IPv6 URL", r==0);
  }
  for(i=0; i<3; i++){
    static const char *const azFormat[3] = {
      "", "X-Doltlite-Format-Version: 13\r\n", "X-Doltlite-Format-Version: 99\r\n"
    };
    Ipv6ProbeServer s;
    struct sockaddr_in6 addr;
    socklen_t len = sizeof(addr);
    memset(&s, 0, sizeof(s));
    s.zFormat = azFormat[i];
    s.fd = socket(AF_INET6, SOCK_STREAM, 0);
    memset(&addr, 0, sizeof(addr));
    addr.sin6_family = AF_INET6;
    addr.sin6_addr = in6addr_loopback;
    if( s.fd>=0 && bind(s.fd, (struct sockaddr*)&addr, sizeof(addr))==0
     && listen(s.fd, 4)==0
     && getsockname(s.fd, (struct sockaddr*)&addr, &len)==0 ){
      pthread_t thr;
      char url[128];
      DoltliteRemote *r;
      unsigned char *out = 0;
      int n = 0;
      int rc;
      s.port = ntohs(addr.sin6_port);
      if( pthread_create(&thr, 0, serveIpv6Once, &s)==0 ){
        snprintf(url, sizeof(url), "http://[::1]:%d/repo.db", s.port);
        r = doltliteHttpRemoteOpen(url);
        check("open IPv6 loopback remote", r!=0);
        if( r ){
          rc = r->xGetRefs(r, &out, &n);
          if( i!=1 ){
            check("remote of another or no named format is refused",
                  rc==SQLITE_ERROR);
          }else{
            check("IPv6 loopback GET refs", rc==SQLITE_OK && n==2 && memcmp(out, "ok", 2)==0);
          }
          sqlite3_free(out);
          r->xClose(r);
        }
        pthread_join(thr, 0);
        check("IPv6 loopback bracketed Host header", s.hostOk);
      }
    }
    if( s.fd>=0 ) close(s.fd);
  }
  printf("IPv6 URL parsing: %s\n", nFail==before ? "PASS" : "FAIL");
}

static void testHttpResponseParser(void){
  static const struct {
    const char *zName;
    const char *zRaw;
    int expectedRc;
  } cases[] = {
    { "chunked empty",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
      SQLITE_OK },
    { "chunked multi with ext and trailers",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"
      "2;ext=1\r\nab\r\n03 ; b=\"c\"\r\ncde\r\n0;last=1\r\nX-A: 1\r\nX-B: 2\r\n\r\n",
      SQLITE_OK },
    { "chunked uppercase header value",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: CHUNKED\r\n\r\n1\r\nx\r\n0\r\n\r\n",
      SQLITE_OK },
    { "100 + 200 chunked coalesced",
      "HTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n",
      SQLITE_OK },
    { "8x 100 + 200 accepted",
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
      SQLITE_OK },
    { "9x 100 rejected",
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 100 Continue\r\n\r\n"
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "100 with non-zero Content-Length rejected",
      "HTTP/1.1 100 Continue\r\nContent-Length: 5\r\n\r\n"
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "100 with Transfer-Encoding rejected",
      "HTTP/1.1 100 Continue\r\nTransfer-Encoding: chunked\r\n\r\n"
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "204 with Content-Length 0 accepted",
      "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n",
      SQLITE_OK },
    { "204 with non-zero Content-Length rejected",
      "HTTP/1.1 204 No Content\r\nContent-Length: 1\r\n\r\n",
      SQLITE_PROTOCOL },
    { "204 with Transfer-Encoding rejected",
      "HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n",
      SQLITE_PROTOCOL },
    { "304 with non-zero Content-Length and empty body accepted",
      "HTTP/1.1 304 Not Modified\r\nContent-Length: 123\r\n\r\n",
      SQLITE_OK },
    { "304 with Content-Length and Transfer-Encoding rejected",
      "HTTP/1.1 304 Not Modified\r\nContent-Length: 123\r\nTransfer-Encoding: chunked\r\n\r\n",
      SQLITE_PROTOCOL },
    { "combined TE and CL rejected",
      "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "unsupported TE gzip rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip\r\n\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "unsupported TE gzip, chunked rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "duplicate TE chunked rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "HTTP/1.0 with TE chunked rejected",
      "HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "chunked hex overflow rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\nfffffffffffffffff\r\n",
      SQLITE_TOOBIG },
    { "chunked over HTTP_RESP_MAX_BYTES rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n40000001\r\n",
      SQLITE_TOOBIG },
    { "chunked bare LF in size rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\na\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "chunked missing CRLF after data rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\naX0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "chunked leading space in size rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n 1\r\na\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "chunked trailing space without ext rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1 \r\na\r\n0\r\n\r\n",
      SQLITE_PROTOCOL },
    { "chunked premature EOF mid-chunk rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nabc",
      SQLITE_PROTOCOL },
    { "chunked premature EOF missing final CRLF rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n",
      SQLITE_PROTOCOL },
    { "chunked malformed trailer rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nnot-a-header\r\n\r\n",
      SQLITE_PROTOCOL },
    { "chunked trailing bytes after final CRLF rejected",
      "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nextra",
      SQLITE_PROTOCOL },
  };
  int i;
  int before = nFail;
  for(i=0; i<(int)(sizeof(cases)/sizeof(cases[0])); i++){
    int rc = doltliteHttpParseResponseForTest(
        (const unsigned char*)cases[i].zRaw, (int)strlen(cases[i].zRaw), 0);
    if( rc!=cases[i].expectedRc ){
      fprintf(stderr, "parser case '%s': got rc=%d, expected %d\n",
              cases[i].zName, rc, cases[i].expectedRc);
    }
    check(cases[i].zName, rc==cases[i].expectedRc);
  }
  printf("HTTP response parser (1xx/304/chunked): %s\n", nFail==before ? "PASS" : "FAIL");
}

static void testTcpConnectBudget(void){
  int before = nFail;
  int srvFd;
  int closedFd;
  struct sockaddr_in srvAddr;
  struct sockaddr_in closedAddr;
  struct sockaddr_in blackholeAddr;
  socklen_t len = sizeof(srvAddr);

  /* Unit-test fair per-address deadline division. */
  check("connect budget 1 addr",
        doltliteConnectAttemptDeadline(1000, 31000, 1)==31000);
  check("connect budget 2 addrs",
        doltliteConnectAttemptDeadline(1000, 31000, 2)==16000);
  check("connect budget 4 addrs",
        doltliteConnectAttemptDeadline(1000, 31000, 4)==8500);
  check("connect budget 2nd of 4 after 7500ms",
        doltliteConnectAttemptDeadline(8500, 31000, 3)==16000);
  check("connect budget floor 1ms",
        doltliteConnectAttemptDeadline(1000, 1005, 100)==1001);
  check("connect budget expired",
        doltliteConnectAttemptDeadline(31000, 31000, 2)==31000);

  /* Live listener on 127.0.0.1 as fallback address #2. */
  srvFd = socket(AF_INET, SOCK_STREAM, 0);
  memset(&srvAddr, 0, sizeof(srvAddr));
  srvAddr.sin_family = AF_INET;
  srvAddr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  check("connect fallback listener",
        srvFd>=0 && bind(srvFd, (struct sockaddr*)&srvAddr, sizeof(srvAddr))==0
        && listen(srvFd, 4)==0
        && getsockname(srvFd, (struct sockaddr*)&srvAddr, &len)==0);

  /* Obtain a closed loopback port for fast-fail fallback test. */
  closedFd = socket(AF_INET, SOCK_STREAM, 0);
  memset(&closedAddr, 0, sizeof(closedAddr));
  closedAddr.sin_family = AF_INET;
  closedAddr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  len = sizeof(closedAddr);
  if( closedFd>=0 && bind(closedFd, (struct sockaddr*)&closedAddr, sizeof(closedAddr))==0
   && getsockname(closedFd, (struct sockaddr*)&closedAddr, &len)==0 ){
    close(closedFd);
    closedFd = -1;
  }

  if( srvFd>=0 && nFail==before ){
    struct addrinfo ai1;
    struct addrinfo ai2;
    int cliFd;
    int accFd;
    long long t0;
    long long elapsed;

    memset(&ai1, 0, sizeof(ai1));
    memset(&ai2, 0, sizeof(ai2));
    ai1.ai_family = AF_INET;
    ai1.ai_socktype = SOCK_STREAM;
    ai1.ai_addr = (struct sockaddr*)&closedAddr;
    ai1.ai_addrlen = sizeof(closedAddr);
    ai1.ai_next = &ai2;

    ai2.ai_family = AF_INET;
    ai2.ai_socktype = SOCK_STREAM;
    ai2.ai_addr = (struct sockaddr*)&srvAddr;
    ai2.ai_addrlen = sizeof(srvAddr);

    cliFd = doltliteTcpConnectAddrs(&ai1, 1000, 0, 0);
    check("fallback past refused address connects", cliFd>=0);
    if( cliFd>=0 ){
      accFd = accept(srvFd, 0, 0);
      check("fallback past refused accepted", accFd>=0);
      if( accFd>=0 ) close(accFd);
      close(cliFd);
    }

    /* Non-routable TEST-NET-1 first address (drops SYNs or fails fast) + live 2nd address. */
    memset(&blackholeAddr, 0, sizeof(blackholeAddr));
    blackholeAddr.sin_family = AF_INET;
    blackholeAddr.sin_port = htons(81);
    inet_pton(AF_INET, "192.0.2.1", &blackholeAddr.sin_addr);
    ai1.ai_addr = (struct sockaddr*)&blackholeAddr;
    ai1.ai_addrlen = sizeof(blackholeAddr);

    t0 = doltliteMonotonicMs();
    cliFd = doltliteTcpConnectAddrs(&ai1, 1000, 0, 0);
    elapsed = doltliteMonotonicMs() - t0;
    check("fallback past blackhole/unreachable address connects within timeout",
          cliFd>=0 && elapsed<1000);
    if( cliFd>=0 ){
      accFd = accept(srvFd, 0, 0);
      check("fallback past blackhole accepted", accFd>=0);
      if( accFd>=0 ) close(accFd);
      close(cliFd);
    }
  }
  if( closedFd>=0 ) close(closedFd);
  if( srvFd>=0 ) close(srvFd);
  printf("TCP connect dual-stack budget: %s\n", nFail==before ? "PASS" : "FAIL");
}

static void testUrlAuthNormalization(DoltliteTlsServer *tls){
  static const char *validUrls[] = {
    "HTTP://LOCALHOST:8080/mydb",
    "HtTp://Example.COM:080/mydb",
    "HTTPS://LOCALHOST:8443/mydb",
    "HtTpS://Example.COM:0443/mydb",
    "HTTPS://[2001:DB8::1]:0443/mydb",
    "https://example.com:08443/mydb",
    "https://example.com/@org/repo.db",
  };
  static const char *invalidUrls[] = {
    "https://trusted.host@evil.example/repo.db",
    "http://user@127.0.0.1:8080/repo.db",
    "https://user:pass@evil.example/repo.db",
    "https://user:443@evil.example/repo.db",
    "https://@evil.example/repo.db",
    "https://trusted.host@/repo.db",
    "https://[user@::1]/repo.db",
    "https://foo[1]/repo.db",
    "https://foo]1/repo.db",
    "https://example.com:0/repo.db",
    "https://example.com:00/repo.db",
    "https://example.com:65536/repo.db",
    "https://example.com:/repo.db",
    "https://example.com:abc/repo.db",
  };
  static const struct {
    const char *zName;
    const char *zUrl;
    const char *zWantHost;
    const char *zWantAud;
  } authCases[] = {
    { "mixed-case doltliteremoteapi rewrite",
      "https://DoltLiteRemoteApi.DoltHub.COM/org/repo",
      "doltliteremoteapi.dolthub.com",
      "doltremoteapi.dolthub.com" },
    { "uppercase HTTPS scheme and mixed-case host",
      "HTTPS://LOCALHOST:8443/repo.db",
      "localhost",
      "localhost" },
    { "mixed-case IPv6 hex host with leading-zero port",
      "HtTpS://[2001:DB8::1]:0443/repo.db",
      "2001:db8::1",
      "2001:db8::1" },
  };
  static const char *badAudiences[] = {
    "bad\"aud",
    "bad\\aud",
    "bad\naud",
    ("bad\x7f" "aud"),
  };
  int i;
  int before = nFail;
  const char *savedAud = getenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE");
  const char *savedCredsDir = getenv("DOLTLITE_CREDS_DIR");
  const char *savedCredsKid = getenv("DOLTLITE_CREDS_KID");
  char *savedAudCopy = savedAud ? strdup(savedAud) : 0;
  char *savedCredsDirCopy = savedCredsDir ? strdup(savedCredsDir) : 0;
  char *savedCredsKidCopy = savedCredsKid ? strdup(savedCredsKid) : 0;
  char credsDirBuf[] = DOLTLITE_TEST_TMPDIR "/dl_http_norm_creds_XXXXXX";
  char *credsDir = mkdtemp(credsDirBuf);
  char *credKid = 0;

  check("create temp creds dir for auth normalization test", credsDir!=0);
  if( credsDir ){
    DoltliteCreds *cred = 0;
    check("generate test credential", doltliteCredsGenerate(&cred)==0 && cred!=0);
    if( cred ){
      credKid = doltliteCredsKid(cred);
      check("save test credential", doltliteCredsSave(cred, credsDir)==0);
      doltliteCredsFree(cred);
    }
    setenv("DOLTLITE_CREDS_DIR", credsDir, 1);
    unsetenv("DOLTLITE_CREDS_KID");
  }

  for(i=0; i<(int)(sizeof(validUrls)/sizeof(validUrls[0])); i++){
    DoltliteRemote *r = doltliteHttpRemoteOpen(validUrls[i]);
    if( !r ){
      fprintf(stderr, "expected valid normalized URL to open: %s\n", validUrls[i]);
    }
    check("open valid normalized URL", r!=0);
    if( r ) r->xClose(r);
  }
  for(i=0; i<(int)(sizeof(invalidUrls)/sizeof(invalidUrls[0])); i++){
    DoltliteRemote *r = doltliteHttpRemoteOpen(invalidUrls[i]);
    if( r ){
      fprintf(stderr, "expected invalid URL to fail: %s\n", invalidUrls[i]);
      r->xClose(r);
    }
    check("reject invalid userinfo/port URL", r==0);
  }

  unsetenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE");
  for(i=0; i<(int)(sizeof(authCases)/sizeof(authCases[0])); i++){
    DoltliteRemote *r = doltliteHttpRemoteOpen(authCases[i].zUrl);
    char *zHost = 0;
    char *zAud = 0;
    int rc;
    check(authCases[i].zName, r!=0);
    if( r ){
      rc = doltliteHttpRemotePrepareAuthForTest(r, &zHost, &zAud);
      check(authCases[i].zName,
            rc==SQLITE_OK && zHost!=0 && strcmp(zHost, authCases[i].zWantHost)==0
            && zAud!=0 && strcmp(zAud, authCases[i].zWantAud)==0);
      if( rc!=SQLITE_OK || !zHost || strcmp(zHost, authCases[i].zWantHost)!=0
       || !zAud || strcmp(zAud, authCases[i].zWantAud)!=0 ){
        fprintf(stderr, "%s: rc=%d host='%s' aud='%s'\n",
                authCases[i].zName, rc, zHost ? zHost : "(null)",
                zAud ? zAud : "(null)");
      }
      sqlite3_free(zHost);
      sqlite3_free(zAud);
      r->xClose(r);
    }
  }

  for(i=0; i<(int)(sizeof(badAudiences)/sizeof(badAudiences[0])); i++){
    DoltliteRemote *r;
    char *zHost = 0;
    char *zAud = 0;
    int rc;
    setenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE", badAudiences[i], 1);
    r = doltliteHttpRemoteOpen("https://localhost:8443/repo.db");
    check("open remote for bad audience test", r!=0);
    if( r ){
      rc = doltliteHttpRemotePrepareAuthForTest(r, &zHost, &zAud);
      check("bad override audience returns SQLITE_AUTH not SQLITE_NOMEM",
            rc==SQLITE_AUTH && rc!=SQLITE_NOMEM);
      sqlite3_free(zHost);
      sqlite3_free(zAud);
      r->xClose(r);
    }
  }
  unsetenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE");

  /* Live request with uppercase scheme, mixed-case host, and leading-zero port. */
  {
    TransferServer s;
    if( start(&s, STALE_UPLOAD, tls, 0) ){
      char url[128];
      DoltliteRemote *r;
      unsigned char *out = 0;
      int n = 0;
      int rc;
      snprintf(url, sizeof(url), "%s://LOCALHOST:0%d/repo.db",
               tls ? "HTTPS" : "HTTP", s.port);
      r = doltliteHttpRemoteOpen(url);
      check("open uppercase scheme + mixed-case host + leading-zero port", r!=0);
      if( r ){
        rc = r->xGetRefs(r, &out, &n);
        check("GET refs with normalized scheme/host/port succeeds",
              rc==SQLITE_OK && n==1 && out && out[0]=='x');
        sqlite3_free(out);
        r->xClose(r);
      }
      if( tls ){
        setenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE", "bad\"aud", 1);
        r = doltliteHttpRemoteOpen(url);
        check("open TLS remote for live bad audience test", r!=0);
        if( r ){
          out = 0;
          n = 0;
          rc = r->xGetRefs(r, &out, &n);
          check("live GET refs with bad override audience returns SQLITE_AUTH",
                rc==SQLITE_AUTH);
          sqlite3_free(out);
          r->xClose(r);
        }
        unsetenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE");
      }
      stop(&s);
      check("normalized request sent canonical Host header", s.bad==0);
    }else{
      check("start normalization test server", 0);
    }
  }

  if( savedAudCopy ){
    setenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE", savedAudCopy, 1);
    free(savedAudCopy);
  }else{
    unsetenv("DOLT_OVERRIDE_GRPC_JWT_AUDIENCE");
  }
  if( savedCredsDirCopy ){
    setenv("DOLTLITE_CREDS_DIR", savedCredsDirCopy, 1);
    free(savedCredsDirCopy);
  }else{
    unsetenv("DOLTLITE_CREDS_DIR");
  }
  if( savedCredsKidCopy ){
    setenv("DOLTLITE_CREDS_KID", savedCredsKidCopy, 1);
    free(savedCredsKidCopy);
  }else{
    unsetenv("DOLTLITE_CREDS_KID");
  }
  if( credsDir ){
    if( credKid ){
      doltliteCredsRemove(credsDir, credKid);
      sqlite3_free(credKid);
    }
    rmdir(credsDir);
  }
  printf("URL/host/auth normalization: %s\n", nFail==before ? "PASS" : "FAIL");
}

int main(int argc, char **argv){
  DoltliteTlsServer *tls = 0;
  int i;
  const char *names[] = {
    "slow response", "stalled response", "slow upload", "stalled upload",
    "stale upload connection", "dropped upload", "lost upload acknowledgement",
    "repeated disconnect", "ambiguous refs", "ambiguous refs CAS",
    "ambiguous commit", "HTTP rejection",
    "retry refs CAS", "retry commit", "stale refs connection",
    "stale refs-if connection", "stale commit connection",
    "stale refs keep-alive race", "busy commit retry",
    "interim 100 split", "interim 100+103 coalesced",
    "interim too many", "304 with Content-Length",
    "chunked keep-alive", "chunked 1-byte", "chunked premature EOF"
  };
  testHostHeaderFormat();
  testIpv6UrlParsing();
  testHttpResponseParser();
  testTcpConnectBudget();
  if( argc==3 ){
    tls = doltliteTlsServerNew(argv[1], argv[2]);
    if( !tls ){ fprintf(stderr, "cannot initialize test TLS server\n"); return 1; }
  }
  setenv("DOLTLITE_HTTP_TIMEOUT_MS", "2000", 1);
  testUrlAuthNormalization(tls);
  for(i=SLOW_READ; i<=CHUNKED_PREMATURE_EOF; i++) runCase(i, names[i], tls);
  setenv("DOLTLITE_HTTP_TIMEOUT_MS", "6000", 1);
  testInterruptSocket(tls, 0);
  testInterruptSocket(tls, 1);
  if( tls ) doltliteTlsServerFree(tls);
  return dlTestSummary();
}
