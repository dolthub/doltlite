#ifndef DOLTLITE_HTTP_WIRE_H
#define DOLTLITE_HTTP_WIRE_H

#include "sqliteInt.h"

#define HTTP_RESP_MAX_BYTES ((i64)1024 * 1024 * 1024)

int doltliteHttpBufReserve(u8 **pp, i64 *pnAlloc, i64 need, i64 maxBytes);

char *doltliteHttpFormatRequestHeaders(
  const char *zMethod,
  const char *zPath,
  const char *zHost,
  int port,
  int useTls,
  const char *zAuthHeader,
  i64 nBody
);

int doltliteHttpReadResponse(
  int (*xRead)(void*, void*, int),
  void *pCtx,
  int *pStatus,
  u8 **ppBody,
  int *pnBody,
  int *pCloseConnection,
  int *pTransportError,
  int *pReceivedBytes
);

int doltliteHttpParseChunkBatch(
  const u8 *pResp,
  int nResp,
  int nHash,
  u8 **apData,
  int *anData
);

#endif
