#ifndef DOLTLITE_REBASE_INT_H
#define DOLTLITE_REBASE_INT_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"

typedef struct RebaseAbortRefsCtx RebaseAbortRefsCtx;
struct RebaseAbortRefsCtx {
  const char *zOrigBranch;
  const char *zReturnBranch;
  const char *zWorkingBranch;
};

typedef struct RebaseResetWorkingCtx RebaseResetWorkingCtx;
struct RebaseResetWorkingCtx {
  const char *zWorkingBranch;
  const ProllyHash *pHead;
  const ProllyHash *pCatalog;
};

typedef struct RebaseStartSetup RebaseStartSetup;
struct RebaseStartSetup {
  ProllyHash upstreamHash;
  ProllyHash headHash;
  ProllyHash origCat;
  ProllyHash *aReplay;
  int nReplay;
  char *zOrig;
  char *zReturnBranch;
  char *zWorking;
  int graphLocked;
};

typedef struct RebasePlanRow RebasePlanRow;
struct RebasePlanRow {
  double order;
  char *zAction;
  ProllyHash commitHash;
  char *zCommitMessage;
};

/* Layer 1: commit-graph walk and dolt_rebase plan table (doltlite_rebase_plan.c) */
int doltliteRebaseCollectReplaySet(
  sqlite3 *db,
  const ProllyHash *pHeadHash,
  const ProllyHash *pUpstreamHash,
  ProllyHash **paReplay,
  int *pnReplay
);
int doltliteValidateRebasePlanTable(sqlite3 *db, char **pzErr);
void rebaseFreePlan(RebasePlanRow *aPlan, int nPlan);
int rebaseReadPlan(sqlite3 *db, RebasePlanRow **paPlan, int *pnPlan);
char *rebaseBuildWorkingBranchName(const char *zOrigBranch);
int rebaseWritePlanRows(
  sqlite3 *db,
  const RebasePlanRow *aPlan,
  int nPlan
);
int rebaseCreateAndPopulatePlanTable(
  sqlite3 *db,
  const ProllyHash *aReplay,
  int nReplay
);
int rebaseDropPlan(sqlite3 *db);
int rebaseStripPlanFromCatalog(
  sqlite3 *db,
  const ProllyHash *pWorkingCat,
  ProllyHash *pCat
);
int rebaseValidatePlan(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *aPlan,
  int nPlan,
  int seenAnchor,
  int bPaused
);

/* Layer 2: ref callbacks, start setup, and commit replay (doltlite_rebase_replay.c) */
int rebaseAbortLinearRefs(sqlite3 *db, ChunkStore *cs, void *pArg);
int rebaseRestoreReturnBranchWorkingState(sqlite3 *db, const char *zBranch);
int rebaseMutateFinalizeRefs(
  sqlite3 *db,
  const char *zOrigBranch,
  const char *zReturnBranch,
  const char *zWorkingBranch,
  const ProllyHash *pExpectedOrigHead,
  const ProllyHash *pExpectedOrigCat,
  const ProllyHash *pCurHead,
  const ProllyHash *pCurCat,
  int bLinear
);
int rebaseDeleteWorkingBranchRefs(sqlite3 *db, ChunkStore *cs, void *pArg);
int rebaseResetWorkingBranchRefs(sqlite3 *db, ChunkStore *cs, void *pArg);
int rebaseRejectAttachedBranch(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zBranch
);
int rebaseLoadBranchState(sqlite3 *db, const char *zBranch, int bRestore);
void rebaseStartSetupClear(RebaseStartSetup *p);
int rebasePrepareStart(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zUpstream,
  int bInteractive,
  u8 createFlags,
  RebaseStartSetup *pOut
);
int doltliteRebaseLinearReplay(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zUpstream,
  int keepEmpty,
  char **pzFinalMessage,
  int *pbPaused
);
int rebaseRefreshWorkingRefs(sqlite3 *db);
int rebaseAdvanceWorkingBranch(
  sqlite3 *db,
  const ProllyHash *pExpectedHead,
  const ProllyHash *pNewHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pWorkingCatHash
);
int rebaseAmendStep(
  sqlite3 *db,
  const ProllyHash *pStepHead,
  const ProllyHash *pCatalog,
  const ProllyHash *pWorkingCat,
  const DoltliteCommit *pPrev,
  const char *zSquashMsg
);
int rebaseEnterEditPause(
  sqlite3 *db,
  sqlite3_context *context,
  const RebasePlanRow *aRest,
  int nRest,
  const RebasePlanRow *pEdited,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  int keepEmpty
);
int rebaseReplayPlanLoop(
  sqlite3 *db,
  sqlite3_context *context,
  RebasePlanRow *aPlan,
  int iStart,
  int nPlan,
  int keepEmpty,
  int hasReplayedCommit,
  int bAlreadyPaused,
  const ProllyHash *pOrigCat,
  const ProllyHash *pOrigHead,
  const char *zOrig,
  const char *zReturn,
  char **pzReplayErr,
  int *pbPaused,
  int *pbConflict
);

#endif
