#ifndef DOLTLITE_NET_H
#define DOLTLITE_NET_H

#include <errno.h>
#include <string.h>
#include <time.h>

/* Socket shim for tls and remotesrv. int handles match mbedtls_net_context
 * fd on Windows. */

#ifdef _WIN32

#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>

typedef WSAPOLLFD doltlite_pollfd;
#define doltliteCloseSocket closesocket
#define doltlitePoll(fds, n, ms) WSAPoll((fds), (n), (ms))
#define doltliteShutdownSocket(fd) shutdown((fd), SD_BOTH)

static inline long long doltliteMonotonicMs(void) {
  return (long long)GetTickCount64();
}

static inline int doltliteSocketSetTimeout(int fd, int timeoutMs) {
  DWORD timeout = (DWORD)timeoutMs;
  int rc1 = setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO,
                       (const char *)&timeout, sizeof(timeout));
  int rc2 = setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO,
                       (const char *)&timeout, sizeof(timeout));
  return rc1 == 0 && rc2 == 0 ? 0 : 1;
}

/* WSAStartup is refcounted; process exit reclaims it. */
static inline int doltliteNetInit(void) {
  static int done = 0;
  WSADATA wsa;
  if (done) return 0;
  if (WSAStartup(MAKEWORD(2, 2), &wsa) != 0) return 1;
  done = 1;
  return 0;
}

#else

#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <netdb.h>
#include <fcntl.h>
#include <poll.h>
#include <sys/time.h>
#include <unistd.h>

typedef struct pollfd doltlite_pollfd;
#define doltliteCloseSocket close
#define doltlitePoll(fds, n, ms) poll((fds), (n), (ms))
#define doltliteShutdownSocket(fd) shutdown((fd), SHUT_RDWR)

static inline long long doltliteMonotonicMs(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static inline int doltliteSocketSetTimeout(int fd, int timeoutMs) {
  struct timeval timeout;
  int rc1, rc2;
  timeout.tv_sec = timeoutMs / 1000;
  timeout.tv_usec = (timeoutMs % 1000) * 1000;
  rc1 = setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  rc2 = setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
  return rc1 == 0 && rc2 == 0 ? 0 : 1;
}

static inline int doltliteNetInit(void) { return 0; }

#endif

static inline int doltliteSocketTimedOut(void) {
#ifdef _WIN32
  int err = WSAGetLastError();
  return err == WSAETIMEDOUT || err == WSAEWOULDBLOCK;
#else
  return errno == EAGAIN || errno == EWOULDBLOCK || errno == ETIMEDOUT;
#endif
}

static inline int doltliteSocketWouldBlock(int fd) {
#ifdef _WIN32
  int err = WSAGetLastError();
  (void)fd;
  return err == WSAEWOULDBLOCK || err == WSAEINTR;
#else
  int err = errno;
  if (err == EINTR) return 1;
  if (err == EAGAIN || err == EWOULDBLOCK) {
    int flags = fcntl(fd, F_GETFL, 0);
    errno = err;
    return flags >= 0 && (flags & O_NONBLOCK) != 0;
  }
  return 0;
#endif
}

static inline int doltliteSocketSetBlocking(int fd, int blocking) {
#ifdef _WIN32
  u_long mode = blocking ? 0 : 1;
  return ioctlsocket(fd, FIONBIO, &mode) == 0 ? 0 : 1;
#else
  int flags = fcntl(fd, F_GETFL, 0);
  if (flags < 0) return 1;
  if (blocking) {
    flags &= ~O_NONBLOCK;
  } else {
    flags |= O_NONBLOCK;
  }
  return fcntl(fd, F_SETFL, flags) == 0 ? 0 : 1;
#endif
}

static inline int doltliteSocketIsNonBlocking(int fd) {
#ifdef _WIN32
  (void)fd;
  return 1;
#else
  int flags = fcntl(fd, F_GETFL, 0);
  return flags >= 0 && (flags & O_NONBLOCK) != 0;
#endif
}

/* >0 bytes, 0 on EOF, -1 on error, -2 if the nonblocking socket would wait. */
static inline int doltliteSocketRecv(int fd, void *buf, int nBuf) {
#ifdef _WIN32
  int n;
  if (nBuf <= 0) return -1;
  n = recv(fd, (char *)buf, nBuf, 0);
  if (n == 0) return 0;
  if (n > 0) return n;
  n = WSAGetLastError();
  if (n == WSAEWOULDBLOCK || n == WSAEINTR) return -2;
  return -1;
#else
  int n;
  if (nBuf <= 0) return -1;
  n = (int)recv(fd, buf, (size_t)nBuf, 0);
  if (n == 0) return 0;
  if (n > 0) return n;
  if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return -2;
  return -1;
#endif
}

static inline int doltliteSocketConnectPending(void) {
#ifdef _WIN32
  int err = WSAGetLastError();
  return err == WSAEWOULDBLOCK || err == WSAEINPROGRESS
      || err == WSAEALREADY;
#else
  return errno == EINPROGRESS || errno == EWOULDBLOCK
      || errno == EALREADY || errno == EINTR;
#endif
}

static inline int doltlitePollUntil(
  doltlite_pollfd *pfd, long long deadline, int (*xCancel)(void*), void *pArg
) {
  for (;;) {
    long long remaining = deadline - doltliteMonotonicMs();
    int waitMs;
    int rc;
    if (xCancel && xCancel(pArg)) return -1;
    if (remaining <= 0) return 0;
    waitMs = remaining > 0x7fffffff ? 0x7fffffff : (int)remaining;
    if (xCancel && waitMs > 100) waitMs = 100;
    pfd->revents = 0;
    rc = doltlitePoll(pfd, 1, waitMs);
#ifndef _WIN32
    if (rc < 0 && errno == EINTR) continue;
#endif
    if (rc == 0 && xCancel) continue;
    return rc;
  }
}

/* Returns 0 if an idle keep-alive socket has no pending EOF, error, or
 * unexpected data; returns 1 if stale or unreadable. */
static inline int doltliteSocketPollIdle(int fd, short *pRevents) {
  doltlite_pollfd pfd;
  int rc;
  if (pRevents) *pRevents = 0;
  if (fd < 0) return 1;
  for (;;) {
    pfd.fd = fd;
    pfd.events = POLLIN;
    pfd.revents = 0;
    rc = doltlitePoll(&pfd, 1, 0);
#ifndef _WIN32
    if (rc < 0 && errno == EINTR) continue;
#endif
    if (rc < 0) return 1;
    if (pRevents) *pRevents = pfd.revents;
    return rc > 0 ? 1 : 0;
  }
}

static inline long long doltliteConnectAttemptDeadline(
  long long now,
  long long deadline,
  int nRemaining
) {
  long long remaining = deadline - now;
  long long budget;
  if (remaining <= 0) return now;
  if (nRemaining <= 1) return deadline;
  budget = remaining / nRemaining;
  if (budget < 1) budget = 1;
  return now + budget;
}

static inline int doltliteTcpConnectAddrs(
  const struct addrinfo *res,
  int timeoutMs,
  int (*xCancel)(void*),
  void *pArg
) {
  const struct addrinfo *ai;
  long long deadline = timeoutMs > 0
                     ? doltliteMonotonicMs() + timeoutMs : 0;
  int nRemaining = 0;
  int fd = -1;

  for (ai = res; ai != NULL; ai = ai->ai_next) nRemaining++;

  for (ai = res; ai != NULL; ai = ai->ai_next, nRemaining--) {
    int connected = 0;
    int rc;
    if (xCancel && xCancel(pArg)) break;
    fd = (int)socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) continue;

    if (timeoutMs <= 0) {
      connected = connect(fd, ai->ai_addr, (int)ai->ai_addrlen) == 0;
    } else if (doltliteSocketSetBlocking(fd, 0) == 0) {
      long long attemptDeadline = doltliteConnectAttemptDeadline(
          doltliteMonotonicMs(), deadline, nRemaining);
      rc = connect(fd, ai->ai_addr, (int)ai->ai_addrlen);
      if (rc == 0) {
        connected = 1;
      } else if (doltliteSocketConnectPending()) {
        doltlite_pollfd pfd;
        int soError = 0;
#ifdef _WIN32
        int nSoError = (int)sizeof(soError);
#else
        socklen_t nSoError = (socklen_t)sizeof(soError);
#endif
        pfd.fd = fd;
        pfd.events = POLLOUT;
        pfd.revents = 0;
        if (doltlitePollUntil(&pfd, attemptDeadline, xCancel, pArg) > 0
         && getsockopt(fd, SOL_SOCKET, SO_ERROR,
#ifdef _WIN32
                       (char *)&soError,
#else
                       &soError,
#endif
                       &nSoError) == 0
         && soError == 0) {
          connected = 1;
        }
      }
      if (doltliteSocketSetBlocking(fd, 1) != 0) connected = 0;
    }

    if (connected) break;
    doltliteCloseSocket(fd);
    fd = -1;
    if (deadline && doltliteMonotonicMs() >= deadline) break;
  }

  return fd;
}

static inline int doltliteTcpConnect(
  const char *host,
  const char *port,
  int timeoutMs,
  int (*xCancel)(void*),
  void *pArg
) {
  struct addrinfo hints;
  struct addrinfo *res = NULL;
  int fd;

  if (doltliteNetInit() != 0) return -1;
  memset(&hints, 0, sizeof(hints));
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  if (getaddrinfo(host, port, &hints, &res) != 0) return -1;

  fd = doltliteTcpConnectAddrs(res, timeoutMs, xCancel, pArg);
  freeaddrinfo(res);
  return fd;
}

#endif
