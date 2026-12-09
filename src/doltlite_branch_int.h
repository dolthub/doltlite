#ifndef DOLTLITE_BRANCH_INT_H
#define DOLTLITE_BRANCH_INT_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_internal.h"

typedef struct BranchMutationCtx BranchMutationCtx;
struct BranchMutationCtx {
  const char *zName;
  ProllyHash head;
  int isDelete;
  int force;
  int dryRun;
  const char *zTrackRemote;
  const char *zTrackBranch;
};

int branchNameEmpty(const char *zName);
int doltliteBranchRefIsDirty(sqlite3 *db, ChunkStore *cs, const BranchRef *br,
                             int *pDirty);
int doltliteRefreshBranchScopedTables(sqlite3 *db);
int mutateBranchRef(sqlite3 *db, ChunkStore *cs, void *pArg);

int doltliteRunRefPrecheck(
  sqlite3_context *ctx,
  int hadExplicitTxn,
  int *pbHookApproved,
  int *pbPrecheckFailed,
  DoltliteRefsMutation xValidate,
  void *pArg,
  int *pDryRun
);
int doltliteVcSealRefMutationTxn(
  sqlite3_context *ctx,
  int hadExplicitTxn,
  int bHookApproved
);

int doltliteBranchesRegister(sqlite3 *db);

int doltliteRestoreSessionFields(
  sqlite3 *db,
  const DoltliteTxnState *p,
  int bSetWsBasis
);

void doltCheckoutFunc(sqlite3_context*, int, sqlite3_value**);
void doltConnectBranchFunc(sqlite3_context*, int, sqlite3_value**);

#endif

