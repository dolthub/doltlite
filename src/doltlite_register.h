#ifndef DOLTLITE_REGISTER_H
#define DOLTLITE_REGISTER_H

#include "sqliteInt.h"

void doltliteRegisterBuiltinFunctions(void);
void doltliteRegisterEngineBuiltin(void);
Module *doltliteLazyModuleRegister(sqlite3 *db, const char *zName);
int doltliteRegisterAllModules(sqlite3 *db);

void doltliteAddRegisterBuiltins(void);
void doltliteCleanRegisterBuiltins(void);
void doltliteCommitCmdRegisterBuiltins(void);
void doltliteSignRegisterBuiltins(void);
void doltliteResetRegisterBuiltins(void);
void doltliteMergeCmdRegisterBuiltins(void);
void doltliteCherryPickRegisterBuiltins(void);
void doltliteRevertRegisterBuiltins(void);
void doltliteRebaseRegisterBuiltins(void);
void doltliteConfigRegisterBuiltins(void);
void doltliteBranchRegisterBuiltins(void);
void doltliteTagRegisterBuiltins(void);
void doltliteConflictsRegisterBuiltins(void);
void doltliteGcRegisterBuiltins(void);
void doltliteAncestorRegisterBuiltins(void);
void doltliteDumpRegisterBuiltins(void);
void doltliteRemoteSqlRegisterBuiltins(void);
void doltliteHashofRegisterBuiltins(void);
void doltliteVerifyConstraintsRegisterBuiltins(void);

int doltliteLogRegister(sqlite3 *db);
int doltliteCommitAncestorsRegister(sqlite3 *db);
int doltliteStatusRegister(sqlite3 *db);
int doltliteMergeStatusRegister(sqlite3 *db);
int doltliteDiffRegister(sqlite3 *db);
int doltliteSchemasRegister(sqlite3 *db);
int doltliteDiffStatRegister(sqlite3 *db);
int doltliteJsonDiffRegister(sqlite3 *db);
int doltliteBranchesRegister(sqlite3 *db);
int doltliteConflictsRegister(sqlite3 *db);
int doltliteTagRegister(sqlite3 *db);
int doltliteAncestorRegister(sqlite3 *db);
int doltliteSchemaDiffRegister(sqlite3 *db);
int doltlitePatchRegister(sqlite3 *db);
int doltliteRemotesModuleRegister(sqlite3 *db);
int doltliteCredsModuleRegister(sqlite3 *db);
int doltliteEngineStatsRegister(sqlite3 *db);
int doltliteDocsRegister(sqlite3 *db);
int doltliteTestsRegister(sqlite3 *db);
int doltliteNonlocalRegister(sqlite3 *db);
int doltliteMaybeSeedRepo(sqlite3 *db);
int doltliteRegisterWorkspaceTables(sqlite3 *db);
int doltliteRegisterBlameTables(sqlite3 *db);
int doltliteRegisterMissingConflictTables(sqlite3 *db);

#endif /* DOLTLITE_REGISTER_H */
