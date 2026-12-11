#ifndef DOLTLITE_REMOTE_SQL_INT_H
#define DOLTLITE_REMOTE_SQL_INT_H

#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "sqliteInt.h"
#include "chunk_store.h"
#include "doltlite_remote.h"
#include "doltlite_internal.h"
#include "doltlite_creds.h"

int remoteSqlNameIsValid(const char *zName);
int remoteSqlBusyHandler(void *pArg);
DoltliteRemote *openRemoteByUrl(
  sqlite3 *db,
  sqlite3_vfs *pVfs,
  const char *zUrl,
  int bWrite
);
void remoteSqlResultError(
  sqlite3_context *ctx,
  int rc,
  const char *zMsg
);
const char *remoteSqlRemoteMsg(DoltliteRemote *pRemote, int rc);
void remoteSqlRestoreAndReport(
  sqlite3_context *ctx,
  sqlite3 *db,
  DoltliteTxnState *pSavedState,
  int opRc,
  const char *zMsg
);
static inline void remoteSqlSealAndReport(
  sqlite3_context *ctx,
  sqlite3 *db,
  int opRc,
  const char *zMsg
){
  remoteSqlRestoreAndReport(ctx, db, 0, opRc, zMsg);
}
int remoteSqlCmdPreamble(
  sqlite3_context *ctx,
  const char *zCmd,
  int bCheckStockMsg,
  ChunkStore **ppCs
);
void remoteSqlSealAutocommitResult(sqlite3_context *ctx, sqlite3 *db);
int remoteSqlOpenNamedRemote(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zRemoteName,
  int bWrite,
  const char **pzUrl,
  DoltliteRemote **ppRemote
);
int remoteSqlReportOpenError(
  sqlite3_context *ctx,
  sqlite3 *db,
  int rc,
  DoltliteTxnState *pSaved
);

int parseRemoteBranchNames(
  DoltliteRemote *pRemote,
  char ***pazNames,
  int *pnNames
);
int fetchSpecNamePresent(char **azNames, int nNames, const char *zBranch);
void doltliteRemoteSyncSqlRegisterBuiltins(void);

#ifdef DOLTLITE_HAVE_AUTH
void doltliteCredsSqlRegisterBuiltins(void);
int doltliteCredsSqlRegister(sqlite3 *db);
#endif

#endif
#endif
