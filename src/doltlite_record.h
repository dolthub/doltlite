
#ifndef DOLTLITE_RECORD_H
#define DOLTLITE_RECORD_H

#include "record_codec.h"

int doltliteSyntheticRowidFromRecord(const u8 *pRec, int nRec,
    const KeyInfo *pKeyInfo, i64 *pRowid);
int doltliteSyntheticRowidFromSortKey(const u8 *pSortKey, int nSortKey,
    const KeyInfo *pKeyInfo, i64 *pRowid);
int doltliteSerialValuesEqual(const DoltliteSerialValue *pA,
    const DoltliteSerialValue *pB);
int doltliteMaterializeClusteredVal(sqlite3 *db, const DoltliteColInfo *pCi,
    const char *zTable, const u8 *pKey, int nKey,
    const u8 **ppVal, int *pnVal, u8 **ppOwned, int *pnOwned);

typedef struct DoltliteRecordColMap DoltliteRecordColMap;
struct DoltliteRecordColMap {
  /* Record-field index via aColToRec, or -2 for VIRTUAL, or -1 if absent. */
  int *aToRecTo;
  int *aToRecFrom;
  int *aToColFrom;
  int *aFromRec;
  u8 *aFromMatched;
  int nTo;
  int nFrom;
};

int doltliteRecordColMapInit(
  const DoltliteColInfo *pFrom,
  const DoltliteColInfo *pTo,
  DoltliteRecordColMap *pMap
);
void doltliteRecordColMapClear(DoltliteRecordColMap *pMap);
void doltliteCompareSchemaRecords(
  const u8 *pFromRec, int nFromRec,
  const u8 *pToRec,   int nToRec,
  const DoltliteColInfo *pFromCi,
  const DoltliteColInfo *pToCi,
  const DoltliteRecordColMap *pColMap,
  int bShortCircuit,
  int *pnDiffer,
  int *pnModified
);
int doltliteRecordBindColumnDefault(
  sqlite3 *db,
  sqlite3_stmt *pStmt,
  int iParam,
  Table *pTab,
  int iCol
);
void doltliteResultFieldAffinity(
  sqlite3_context *ctx,
  const u8 *pData,
  int nData,
  int st,
  int off,
  u8 affinity
);

int doltliteVtabClusteredPkEq(
  sqlite3 *db,
  const char *zTable,
  const DoltliteColInfo *ci,
  sqlite3_index_info *pInfo,
  int iFirstCol,
  int **paEq
);

#endif
