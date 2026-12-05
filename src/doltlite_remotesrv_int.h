#ifndef DOLTLITE_REMOTESRV_INT_H
#define DOLTLITE_REMOTESRV_INT_H

#include "sqliteInt.h"
#include "chunk_store.h"
#include "prolly_hash.h"
#include "doltlite_remotesrv.h"
#include "doltlite_remote.h"
#include "doltlite_tls.h"
#include "doltlite_creds.h"
#include "doltlite_parse.h"

#ifdef DOLTLITE_HAVE_AUTH

#include "doltlite_net.h"
#include <pthread.h>
#ifndef _WIN32
#include <sys/types.h>
#endif

/* Workers run only after the request has arrived. Idle connections
** stay on the accept thread, so they cannot fill the pool. */
#define SERVER_WORKERS 4
#define SERVER_QUEUE_SIZE 16
#define SERVER_DEFAULT_TIMEOUT_MS 30000
#define MAX_HEADER_SIZE 4096

/* Unauthenticated protocol caps. Response matches HTTP_RESP_MAX_BYTES so
** batch get-chunks cannot materialize an unbounded reply. */
#define MAX_CHUNK_BYTES    ((i64)1024 * 1024 * 1024)
#define MAX_REQUEST_BYTES  MAX_CHUNK_BYTES
#define MAX_RESPONSE_BYTES MAX_REQUEST_BYTES

#define SERVER_BODY_MIN_RATE     (64 * 1024)

typedef struct DoltliteWorkerArg DoltliteWorkerArg;
typedef struct RemoteDbHandle RemoteDbHandle;
typedef struct PendingConn PendingConn;
typedef struct RemoteSrvPending RemoteSrvPending;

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
extern REMOTESRV_TLS DoltliteServer *remotesrvCurrent;
extern REMOTESRV_TLS RemoteSrvPending *remotesrvPending;

/* HTTP request framing, routing, ref/chunk handlers (doltlite_remotesrv_http.c). */
void handleRequest(
  DoltliteServer *pSrv,
  DoltliteConn *fd,
  char *zPrefix,
  int nPrefix,
  int nHeader,
  u8 *pBody,
  int nBody,
  int requestStatus
);
int requestHeaderStatus(
  DoltliteServer *pSrv,
  const char *zPrefix,
  int nPrefix,
  int nHeader,
  int *pContentLength
);
int remoteSrvGrowRespBuf(
  DoltliteServer *pSrv,
  u8 **pp,
  i64 *pnAlloc,
  i64 need
);
int remoteSrvLockAndForceRefresh(ChunkStore *pStore);

/* Open DB handle cache acquire/release (doltlite_remotesrv.c). */
int remoteDbAcquire(
  DoltliteServer *pSrv,
  const char *zPath,
  int bWritable,
  int bCreate,
  RemoteDbHandle **ppOut
);
void remoteDbRelease(DoltliteServer *pSrv, RemoteDbHandle *h);

#endif
#endif
