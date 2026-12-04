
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

#endif
