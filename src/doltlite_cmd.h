#ifndef DOLTLITE_CMD_H
#define DOLTLITE_CMD_H

#include "doltlite_internal.h"

int doltliteDeferJoinedCommandSeal(sqlite3*);
int doltliteDeferJoinedCommandSealOnError(sqlite3*);
int doltlitePrepareJoinedCommit(sqlite3*);
void doltliteKeepJoinedTxnOnError(sqlite3*);
int doltliteVcSealPrecheck(sqlite3_context*, int*);
int doltliteInAtomicCommand(sqlite3*);
int doltliteAtomicCommandIsTopLevelSavepoint(sqlite3*);
int doltliteCommandHasUserSavepoint(sqlite3*);
int doltliteDeferJoinedSavepointRelease(sqlite3*);
void *doltliteSaveRollbackBaseline(sqlite3*);
void doltliteRestoreRollbackBaseline(sqlite3*, void*);

typedef struct DoltliteCmdScope DoltliteCmdScope;
struct DoltliteCmdScope {
  u8 bScope;
  u8 bJoined;
  u8 bInBegin;
  u8 bAtomic;
};
int doltliteCommandScopeEnter(sqlite3_context*, DoltliteCmdScope*);
void doltliteCommandScopeLeave(sqlite3_context*, DoltliteCmdScope*);

void doltliteRegisterBuiltinCommandFunc(
  FuncDef *pDef,
  const char *zName,
  int nArg,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
);
void doltliteRegisterBuiltinShieldedFunc(
  FuncDef *pDef,
  const char *zName,
  int nArg,
  int eTextRep,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
);
void doltliteRegisterBuiltinScalarFunc(
  FuncDef *pDef,
  const char *zName,
  int nArg,
  int eTextRep,
  u32 extraInternalFlags,
  void (*xFunc)(sqlite3_context*,int,sqlite3_value**)
);

#define DOLTLITE_CMD_OPTION_FLAG 0
#define DOLTLITE_CMD_OPTION_VALUE 1
#define DOLTLITE_CMD_OPTION_OPTIONAL_VALUE 2
#define DOLTLITE_CMD_PARSE_SHORT_GROUPS 0x01
#define DOLTLITE_CMD_PARSE_IGNORE_NULLS 0x02

typedef struct DoltliteCmdOption DoltliteCmdOption;
struct DoltliteCmdOption {
  const char *zLong;
  char shortName;
  u8 eType;
  int *pSeen;
  const char **pzValue;
};

typedef struct DoltliteCmdArgs DoltliteCmdArgs;
struct DoltliteCmdArgs {
  sqlite3_value **apPositional;
  const char **azPositional;
  int nPositional;
  /* Count of positional arguments before `--`, or -1 when `--` is absent.
  ** Zero means `--` preceded every name. */
  int iEndOptions;
};

int doltliteCmdParseArgs(
  sqlite3_context *ctx, int argc, sqlite3_value **argv,
  DoltliteCmdOption *aOption, int nOption, int flags,
  DoltliteCmdArgs *pArgs
);
void doltliteCmdArgsClear(DoltliteCmdArgs *pArgs);
int doltliteCmdRejectDetached(sqlite3_context *ctx);
int doltliteCmdRejectReadOnly(sqlite3_context *ctx);
int doltliteCmdRejectInWriteStatement(sqlite3_context *ctx, const char *zVerb);

int doltliteCmdParseAuthor(
  sqlite3_context *ctx, const char *zAuthor,
  char **pzName, char **pzEmail
);
void doltliteCmdResultPeerBranchBusy(sqlite3_context *ctx, const char *zOp);
void doltliteCmdResultWriteTxnError(sqlite3_context *ctx, sqlite3 *db, int rc);
void doltliteCmdResultBranchBusyOrGone(
  sqlite3_context *ctx, sqlite3 *db, const char *zOp
);
int doltliteCmdSourceResultError(
  sqlite3_context *ctx, ChunkStore *cs, int *pRc
);
void doltliteCmdSourceResultErrorOrCode(
  sqlite3_context *ctx, ChunkStore *cs, int rc
);
void doltliteCmdReportInvalidCommitHash(
  sqlite3_context *ctx, ChunkStore *cs, int rc
);
int doltliteCmdReportLoadParentedCommitError(
  sqlite3_context *ctx, ChunkStore *cs, int rc,
  DoltliteCommit *pTarget, DoltliteCommit *pParent, DoltliteCommit *pOurs,
  const char *zInitialMsg
);
void doltliteCmdFinishApplyMerged(
  sqlite3_context *ctx, ChunkStore *cs, int rc, int nConflicts,
  char *zApplyErr, const char *zOp, const char *zRef,
  const char *zDoneMsg, const char *zFailFmt, const char *zFailFallback,
  const char *hexBuf
);

int doltliteCmdFinishWithConflicts(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  int nConflicts, const char *zOp, int bSealOnPlain
);
int doltliteCmdFinishWithConstraintViolations(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  const char *zOp, int bSealOnPlain, const char *zNestedMsg
);
int doltliteCmdFinishWithConflictsAndConstraintViolations(
  sqlite3 *db, sqlite3_context *ctx, DoltliteTxnState *pSaved,
  int nConflicts, const char *zOp, int bSealOnPlain,
  const char *zNestedMsg
);

int doltliteSavepointIsTopLevelTxn(sqlite3 *db);
void doltliteFinishAutocommitWrite(sqlite3 *db);
int doltliteVcSealTopLevelSavepointTxn(sqlite3 *db);
int doltliteRegisterConflictTables(sqlite3 *db);
int doltliteCheckpointCommand(sqlite3_context*);

DoltliteVcTxnMode doltliteVcTxnMode(sqlite3 *db);
int doltliteVcSealActiveSavepoints(sqlite3 *db);
int doltliteVcSealEnclosingTxn(sqlite3 *db);
int doltliteVcSealAutocommitSavepoint(sqlite3 *db);
int doltliteVcSealSavepointError(sqlite3 *db);
void doltliteVcResultError(sqlite3_context *ctx, sqlite3 *db, const char *zMsg);
void doltliteVcResultSealError(sqlite3_context *ctx, sqlite3 *db, int rc);
void doltliteVcResultErrorCode(sqlite3_context *ctx, sqlite3 *db,
                               const char *zMsg, int rc);
int doltliteVcSealBranchStyleTxn(sqlite3 *db);
int doltlitePushResolveUpstream(sqlite3_context *ctx, sqlite3 *db,
                                const DoltliteCmdArgs *pArgs,
                                char **pzUpRemote, char **pzUpSpec);

#endif /* DOLTLITE_CMD_H */
