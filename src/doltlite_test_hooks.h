#ifndef DOLTLITE_TEST_HOOKS_H
#define DOLTLITE_TEST_HOOKS_H

#include "sqliteInt.h"

u64 doltliteBtreeSqlRowidScanCountForTest(Btree*);
i64 doltliteBtreeSqlRowidCacheBytesForTest(Btree*);
int doltliteDeserializeCatalogForTest(sqlite3 *db, const u8 *data, int nData);
int doltliteDeserializeConflictsForTest(const u8 *data, int nData);
int doltliteDeserializeConstraintViolationsForTest(
  const u8 *data, int nData
);
int doltliteRecordHasNocaseNulForTest(
  const u8 *pRec, int nRec, int nKeyCol, const char *const *azColl, int *pHas
);

void doltliteTestFailNextVcSeal(void);
void doltliteTestSetBeforeRefInstallHook(void (*xHook)(void*), void *pArg);
void doltliteTestSetBeforeCloneRefsHook(void (*xHook)(void*), void *pArg);
void doltliteTestFailNextHeadConfirm(void);
void doltliteTestFailNextRestore(void);
void doltliteTestFailNextCreateCommit(void);
void doltliteTestFailPersistAtCall(int n);
void doltliteTestClearFaults(void);
void doltliteTestFailNextGetBranchWorkingSet(void);
void doltliteTestSetMergeInstallHook(void (*xHook)(void*), void *pArg);
void doltliteTestFailMergeInstallStepAt(int n);

void doltliteTestCrashFinalize(const char *zOperation);
void doltliteTestRunBeforeRefInstallHook(void);
void doltliteTestRunBeforeCloneRefsHook(void);
int doltliteMergeInstallStepFails(void);

#endif /* DOLTLITE_TEST_HOOKS_H */
