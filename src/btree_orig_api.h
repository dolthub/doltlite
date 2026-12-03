
#ifndef BTREE_ORIG_API_H
#define BTREE_ORIG_API_H

#include "sqliteInt.h"

int origBtreeOpen(sqlite3_vfs *pVfs, const char *zFilename,
                  sqlite3 *db, void **ppBtree, int flags, int vfsFlags);
int origBtreeClose(void *pBtree);
int origBtreeNewDb(void *pBtree);
int origBtreeSetCacheSize(void *p, int mxPage);
int origBtreeSetSpillSize(void *p, int mxPage);
int origBtreeSetMmapLimit(void *p, sqlite3_int64 szMmap);
int origBtreeSetPagerFlags(void *p, unsigned pgFlags);
int origBtreeSetPageSize(void *p, int nPagesize, int nReserve, int eFix);
int origBtreeGetPageSize(void *p);
Pgno origBtreeMaxPageCount(void *p, Pgno mxPage);
Pgno origBtreeLastPage(void *p);
int origBtreeSecureDelete(void *p, int newFlag);
int origBtreeGetRequestedReserve(void *p);
int origBtreeGetReserveNoMutex(void *p);
int origBtreeSetAutoVacuum(void *p, int autoVacuum);
int origBtreeGetAutoVacuum(void *p);
int origBtreeIncrVacuum(void *p);
const char *origBtreeGetFilename(void *p);
const char *origBtreeGetJournalname(void *p);
int origBtreeIsReadonly(void *p);
int origBtreeSetVersion(void *p, int iVersion);
int origBtreeBeginTrans(void *p, int wrFlag, int *pSchemaVersion);
int origBtreeCommitPhaseOne(void *p, const char *zSuperJrnl);
int origBtreeCommitPhaseTwo(void *p, int bCleanup);
int origBtreeCommit(void *p);
int origBtreeRollback(void *p, int tripCode, int writeOnly);
int origBtreeBeginStmt(void *p, int iStatement);
int origBtreeSavepoint(void *p, int op, int iSavepoint);
#ifndef SQLITE_OMIT_WAL
int origBtreeCheckpoint(void *p, int eMode, int *pnLog, int *pnCkpt);
#endif
int origBtreeTxnState(void *p);
int origBtreeIsInBackup(void *p);
int origBtreeCreateTable(void *p, Pgno *piTable, int flags);
int origBtreeDropTable(void *p, int iTable, int *piMoved);
int origBtreeClearTable(void *p, int iTable, i64 *pnChange);
void origBtreeGetMeta(void *p, int idx, u32 *pValue);
int origBtreeUpdateMeta(void *p, int idx, u32 value);
int origBtreeSchemaLocked(void *p);
int origBtreeSharable(void *p);
int origBtreeConnectionCount(void *p);
void origBtreeEnterCursor(void *pCur);
void origBtreeLeaveCursor(void *pCur);
int origBtreeLockTable(void *p, int iTab, u8 isWriteLock);
Schema *origBtreeSchema(void *p, int nBytes, void(*xFree)(void*));
int origBtreeCursor(void *p, Pgno iTable, int wrFlag,
                    struct KeyInfo *pKeyInfo, void *pCur);
int origBtreeCloseCursor(void *pCur);
void origBtreeClearCursor(void *pCur);
void origBtreeClearCache(void *p);
int origBtreeCursorHasMoved(void *pCur);
int origBtreeCursorRestore(void *pCur, int *pDifferentRow);
int origBtreeFirst(void *pCur, int *pRes);
int origBtreeLast(void *pCur, int *pRes);
int origBtreeNext(void *pCur, int flags);
int origBtreePrevious(void *pCur, int flags);
int origBtreeEof(void *pCur);
int origBtreeTableMoveto(void *pCur, i64 intKey, int biasRight, int *pRes);
int origBtreeIndexMoveto(void *pCur, UnpackedRecord *pIdxKey, int *pRes);
int origBtreeInsert(void *pCur, const BtreePayload *pPayload,
                    int flags, int seekResult);
int origBtreeDelete(void *pCur, u8 flags);
u32 origBtreePayloadSize(void *pCur);
int origBtreePayload(void *pCur, u32 offset, u32 amt, void *pBuf);
const void *origBtreePayloadFetch(void *pCur, u32 *pAmt);
i64 origBtreeIntegerKey(void *pCur);
i64 origBtreeOffset(void *pCur);
#ifndef SQLITE_OMIT_INCRBLOB
int origBtreePayloadChecked(void *pCur, u32 offset, u32 amt, void *pBuf);
int origBtreePutData(void *pCur, u32 offset, u32 amt, void *pBuf);
void origBtreeIncrblobCursor(void *pCur);
#endif
int origBtreeCount(sqlite3 *db, void *pCur, i64 *pnEntry);
int origBtreeCountRange(sqlite3 *db, void *pCur, i64 iLower, i64 iUpper,
                        i64 *pnEntry);
int origBtreeCountIndexRange(sqlite3 *db, void *pCur, UnpackedRecord *pLower,
                             UnpackedRecord *pUpper, i64 *pnEntry);
void origBtreeTripAllCursors(void *p, int errCode, int writeOnly);
void origBtreeCursorPin(void *pCur);
void origBtreeCursorUnpin(void *pCur);
int origBtreeCursorIsValidNN(void *pCur);
int origBtreeTransferRow(void *pDest, void *pSrc, i64 iKey);
int origBtreeIsEmpty(void *pCur, int *pRes);
void origBtreeCursorHintFlags(void *pCur, unsigned x);
int origBtreeCursorHasHint(void *pCur, unsigned int mask);
i64 origBtreeRowCountEst(void *pCur);
int origBtreeClearTableOfCursor(void *pCur);
sqlite3_int64 origBtreeMaxRecordSize(void *pCur);

int origBtreeCursorSize(void);
int origBtreeCursorIsLastOnSingle(void *pCur);
void origBtreeEnter(void *p);
void origBtreeLeave(void *p);
void *origBtreePager(void *p);

int origBtreeIntegrityCheck(sqlite3 *db, void *p, Pgno *aRoot,
                            sqlite3_value *aCnt, int nRoot, int mxErr,
                            int *pnErr, char **pzOut);

int origBtreeIsSqliteFile(sqlite3_vfs *pVfs, const char *zFilename,
                          int *pIsSqliteFile);

#ifndef SQLITE_OMIT_VACUUM
int origBtreeCopyFile(void *pTo, void *pFrom);
#endif

#endif
