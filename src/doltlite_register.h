#ifndef DOLTLITE_REGISTER_H
#define DOLTLITE_REGISTER_H

#include "sqliteInt.h"

int doltliteAddRegister(sqlite3 *db);
int doltliteCleanRegister(sqlite3 *db);
int doltliteCommitCmdRegister(sqlite3 *db);
int doltliteSignRegister(sqlite3 *db);
int doltliteResetRegister(sqlite3 *db);
int doltliteMergeCmdRegister(sqlite3 *db);
int doltliteCherryPickRegister(sqlite3 *db);
int doltliteRevertRegister(sqlite3 *db);
int doltliteRebaseRegister(sqlite3 *db);
int doltliteConfigRegister(sqlite3 *db);
int doltliteLogRegister(sqlite3 *db);
int doltliteCommitAncestorsRegister(sqlite3 *db);
int doltliteStatusRegister(sqlite3 *db);
int doltliteMergeStatusRegister(sqlite3 *db);
int doltliteDiffRegister(sqlite3 *db);
int doltliteSchemasRegister(sqlite3 *db);
int doltliteDiffStatRegister(sqlite3 *db);
int doltliteBranchRegister(sqlite3 *db);
int doltliteConflictsRegister(sqlite3 *db);
int doltliteTagRegister(sqlite3 *db);
int doltliteGcRegister(sqlite3 *db);
int doltliteAncestorRegister(sqlite3 *db);
int doltliteSchemaDiffRegister(sqlite3 *db);
int doltlitePatchRegister(sqlite3 *db);
int doltliteDumpRegister(sqlite3 *db);
int doltliteRemoteSqlRegister(sqlite3 *db);
int doltliteHashofRegister(sqlite3 *db);
int doltliteEngineStatsRegister(sqlite3 *db);
int doltliteDocsRegister(sqlite3 *db);
int doltliteTestsRegister(sqlite3 *db);
int doltliteVerifyConstraintsRegister(sqlite3 *db);
int doltliteNonlocalRegister(sqlite3 *db);
int doltliteMaybeSeedRepo(sqlite3 *db);
int doltliteRegisterWorkspaceTables(sqlite3 *db);
int doltliteRegisterBlameTables(sqlite3 *db);

#endif /* DOLTLITE_REGISTER_H */
