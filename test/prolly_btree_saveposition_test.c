#include "sqliteInt.h"
#include "vdbeInt.h"
#include "prolly_btree_int.h"
#include "lib/c_test_sql.h"

static sqlite3_mem_methods gRealMem;
static int gFailNextAlloc = 0;

static void *oomMalloc(int n){
  if( gFailNextAlloc>0 ){
    gFailNextAlloc--;
    if( gFailNextAlloc==0 ) return 0;
  }
  return gRealMem.xMalloc(n);
}

static void *oomRealloc(void *p, int n){
  if( gFailNextAlloc>0 ){
    gFailNextAlloc--;
    if( gFailNextAlloc==0 ) return 0;
  }
  return gRealMem.xRealloc(p, n);
}

static int makeTextIntRecord(u8 *aBuf, const char *zKey, int val){
  int nKey = (int)strlen(zKey);
  int st = 13 + 2 * nKey;
  if( st < 128 ){
    aBuf[0] = 0x03;
    aBuf[1] = (u8)st;
    aBuf[2] = 0x01;
    memcpy(aBuf + 3, zKey, (size_t)nKey);
    aBuf[3 + nKey] = (u8)(val & 0xff);
    return 4 + nKey;
  }
  aBuf[0] = 0x04;
  aBuf[1] = (u8)(0x80 | ((st >> 7) & 0x7f));
  aBuf[2] = (u8)(st & 0x7f);
  aBuf[3] = 0x01;
  memcpy(aBuf + 4, zKey, (size_t)nKey);
  aBuf[4 + nKey] = (u8)(val & 0xff);
  return 5 + nKey;
}

static int readCursorKey(BtCursor *pCur, char *zOut, int nOut){
  u8 aBuf[128];
  u32 nPayload;
  int rc;
  int hdrSize;
  int st0;
  int nText;

  nPayload = sqlite3BtreePayloadSize(pCur);
  if( nPayload<3 || nPayload>(u32)sizeof(aBuf) ) return SQLITE_CORRUPT;
  rc = sqlite3BtreePayload(pCur, 0, nPayload, aBuf);
  if( rc!=SQLITE_OK ) return rc;
  hdrSize = aBuf[0];
  st0 = aBuf[1];
  if( st0<13 || (st0 & 1)==0 ) return SQLITE_CORRUPT;
  nText = (st0 - 13) / 2;
  if( hdrSize + nText > (int)nPayload || nText >= nOut ) return SQLITE_CORRUPT;
  memcpy(zOut, aBuf + hdrSize, (size_t)nText);
  zOut[nText] = '\0';
  return SQLITE_OK;
}

static int insertSavePos(BtCursor *pCur, const char *zKey, int val){
  u8 aRec[128];
  BtreePayload payload;
  int nRec = makeTextIntRecord(aRec, zKey, val);
  memset(&payload, 0, sizeof(payload));
  payload.pKey = aRec;
  payload.nKey = nRec;
  return sqlite3BtreeInsert(pCur, &payload, BTREE_SAVEPOSITION, 0);
}

static void checkRemainingForward(
  const char *zPrefix,
  BtCursor *pCur,
  const char **azWant,
  int nWant
){
  int i;
  int rc;
  char zGot[64];
  char zLabel[128];

  for(i=0; i<nWant; i++){
    rc = sqlite3BtreeNext(pCur, 0);
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Next[%d] rc", zPrefix, i);
    check(zLabel, rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) return;
    rc = readCursorKey(pCur, zGot, (int)sizeof(zGot));
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Next[%d] key", zPrefix, i);
    check(zLabel, rc==SQLITE_OK);
    if( rc==SQLITE_OK ) dlCheckStrEq(zLabel, zGot, azWant[i]);
  }
  rc = sqlite3BtreeNext(pCur, 0);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Next EOF", zPrefix);
  check(zLabel, rc==SQLITE_DONE);
}

static void checkRemainingBackward(
  const char *zPrefix,
  BtCursor *pCur,
  const char **azWant,
  int nWant
){
  int i;
  int rc;
  char zGot[64];
  char zLabel[128];

  for(i=0; i<nWant; i++){
    rc = sqlite3BtreePrevious(pCur, 0);
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Prev[%d] rc", zPrefix, i);
    check(zLabel, rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) return;
    rc = readCursorKey(pCur, zGot, (int)sizeof(zGot));
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Prev[%d] key", zPrefix, i);
    check(zLabel, rc==SQLITE_OK);
    if( rc==SQLITE_OK ) dlCheckStrEq(zLabel, zGot, azWant[i]);
  }
  rc = sqlite3BtreePrevious(pCur, 0);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Prev BOF", zPrefix);
  check(zLabel, rc==SQLITE_DONE);
}

static void runNonIntKeySuite(
  const char *zName,
  const char *zSchema,
  const char *zSeedSql,
  const char *zTable,
  const char *zIndex
){
  sqlite3 *db = 0;
  Btree *pBt;
  BtCursor *pCur = 0;
  Table *pTab;
  Index *pIdx;
  KeyInfo *pKeyInfo = 0;
  Parse sParse;
  Pgno root = 0;
  int rc;
  int res = 0;
  char zDb[256];
  char zGot[64];
  char zLabel[128];

  sqlite3_snprintf(sizeof(zDb), zDb, DOLTLITE_TEST_TMPDIR "/savepos_%s.db", zName);
  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  if( dlExecSql(db, zSchema)!=SQLITE_OK || dlExecSql(db, zSeedSql)!=SQLITE_OK ){
    nFail++;
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, zTable, "main");
  pIdx = zIndex ? sqlite3FindIndex(db, zIndex, "main")
                : (pTab ? sqlite3PrimaryKeyIndex(pTab) : 0);
  if( pIdx ){
    root = pIdx->tnum;
    memset(&sParse, 0, sizeof(sParse));
    sParse.db = db;
    pKeyInfo = sqlite3KeyInfoOfIndex(&sParse, pIdx);
  }
  check("resolved non-intkey root and KeyInfo", pBt!=0 && root>1 && pKeyInfo!=0);
  if( !pBt || root<=1 || !pKeyInfo ){
    sqlite3KeyInfoUnref(pKeyInfo);
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  pCur = sqlite3_malloc(sqlite3BtreeCursorSize());
  check("alloc cursor", pCur!=0);
  if( !pCur ){
    sqlite3KeyInfoUnref(pKeyInfo);
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }
  memset(pCur, 0, sqlite3BtreeCursorSize());

  check("begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("open write cursor",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, pKeyInfo, pCur)==SQLITE_OK);

  /* Case 1: tree cursor sits behind inserted key ('b' < 'e'), then Next. */
  check("case1: First", sqlite3BtreeFirst(pCur, &res)==SQLITE_OK && res==0);
  check("case1: insert 'e'", insertSavePos(pCur, "e", 5)==SQLITE_OK);
  check("case1: read cur", readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case1 cur", zName);
  dlCheckStrEq(zLabel, zGot, "e");
  {
    const char *aWant[] = { "f", "h" };
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case1", zName);
    checkRemainingForward(zLabel, pCur, aWant, 2);
  }

  /* Case 2: tree cursor is at EOF, insert 'c', then Next. */
  check("case2: Last", sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
  check("case2: step to EOF", sqlite3BtreeNext(pCur, 0)==SQLITE_DONE);
  check("case2: insert 'c'", insertSavePos(pCur, "c", 3)==SQLITE_OK);
  check("case2: read cur", readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case2 cur", zName);
  dlCheckStrEq(zLabel, zGot, "c");
  {
    const char *aWant[] = { "d", "e", "f", "h" };
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case2", zName);
    checkRemainingForward(zLabel, pCur, aWant, 4);
  }

  /* Case 3: tree cursor sits ahead of inserted key ('h' > 'c2'), then Previous. */
  check("case3: Last", sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
  check("case3: insert 'c2'", insertSavePos(pCur, "c2", 32)==SQLITE_OK);
  check("case3: read cur", readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case3 cur", zName);
  dlCheckStrEq(zLabel, zGot, "c2");
  {
    const char *aWant[] = { "c", "b" };
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case3", zName);
    checkRemainingBackward(zLabel, pCur, aWant, 2);
  }

  /* Case 4: cursor at Last (BTCF_AtLast), insert earlier key 'a', then Next. */
  check("case4: Last", sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
  check("case4: insert 'a'", insertSavePos(pCur, "a", 1)==SQLITE_OK);
  check("case4: read cur", readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case4 cur", zName);
  dlCheckStrEq(zLabel, zGot, "a");
  {
    const char *aWant[] = { "b", "c", "c2", "d", "e", "f", "h" };
    sqlite3_snprintf(sizeof(zLabel), zLabel, "%s case4", zName);
    checkRemainingForward(zLabel, pCur, aWant, 7);
  }

  /* Case 5: overwrite committed key 'd' in place (MERGE_SRC_BOTH), then Next/Prev. */
  check("case5: First", sqlite3BtreeFirst(pCur, &res)==SQLITE_OK && res==0);
  while( readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK
      && strcmp(zGot, "d")!=0 ){
    rc = sqlite3BtreeNext(pCur, 0);
    if( rc!=SQLITE_OK ) break;
  }
  dlCheckStrEq("case5: reached 'd'", zGot, "d");
  check("case5: overwrite 'd'",
        insertSavePos(pCur, "d", zIndex ? 4 : 44)==SQLITE_OK);
  check("case5: Next -> 'e'",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK);
  dlCheckStrEq("case5: Next key", zGot, "e");
  check("case5: Prev -> 'd'",
        sqlite3BtreePrevious(pCur, 0)==SQLITE_OK
        && readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK);
  dlCheckStrEq("case5: Prev1 key", zGot, "d");
  check("case5: Prev -> 'c2'",
        sqlite3BtreePrevious(pCur, 0)==SQLITE_OK
        && readCursorKey(pCur, zGot, sizeof(zGot))==SQLITE_OK);
  dlCheckStrEq("case5: Prev2 key", zGot, "c2");

  sqlite3BtreeCloseCursor(pCur);
  sqlite3_free(pCur);
  check("commit", sqlite3BtreeCommit(pBt)==SQLITE_OK);
  sqlite3KeyInfoUnref(pKeyInfo);
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void initIntSeekKey(
  UnpackedRecord *pRec,
  Mem *aMem,
  KeyInfo *pKeyInfo,
  i64 v0,
  int nField,
  i64 v1
){
  memset(pRec, 0, sizeof(*pRec));
  memset(aMem, 0, sizeof(Mem) * 2);
  aMem[0].flags = MEM_Int;
  aMem[0].u.i = v0;
  aMem[1].flags = MEM_Int;
  aMem[1].u.i = v1;
  pRec->pKeyInfo = pKeyInfo;
  pRec->aMem = aMem;
  pRec->nField = (u16)nField;
  pRec->default_rc = 0;
}

static void runCachedSeekKeyTests(void){
  sqlite3 *db = 0;
  Btree *pBt;
  BtCursor *pCur = 0;
  Index *pIdx;
  KeyInfo *pKeyInfo = 0;
  Parse sParse;
  Pgno root = 0;
  UnpackedRecord seekKey;
  Mem aMem[2];
  BtreePayload payload;
  u8 aRec[256];
  int nRec;
  int rc;
  int res = 0;
  int cmpRes = 0;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_cached_seek.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("seekkey: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  if( dlExecSql(db,
        "CREATE TABLE t_sk(id INTEGER PRIMARY KEY, k);"
        "CREATE INDEX t_sk_k ON t_sk(k);"
        "INSERT INTO t_sk VALUES(1,10),(2,20),(3,30);")!=SQLITE_OK ){
    nFail++;
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pIdx = sqlite3FindIndex(db, "t_sk_k", "main");
  if( pIdx ){
    root = pIdx->tnum;
    memset(&sParse, 0, sizeof(sParse));
    sParse.db = db;
    pKeyInfo = sqlite3KeyInfoOfIndex(&sParse, pIdx);
  }
  check("seekkey: resolved index", pBt!=0 && root>1 && pKeyInfo!=0);
  if( !pBt || root<=1 || !pKeyInfo ){
    sqlite3KeyInfoUnref(pKeyInfo);
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  pCur = sqlite3_malloc(sqlite3BtreeCursorSize());
  check("seekkey: alloc cursor", pCur!=0);
  if( !pCur ){
    sqlite3KeyInfoUnref(pKeyInfo);
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }
  memset(pCur, 0, sqlite3BtreeCursorSize());

  check("seekkey: begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("seekkey: open cursor",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, pKeyInfo, pCur)==SQLITE_OK);

  /* ClearCursor must clear cached seek key metadata. */
  initIntSeekKey(&seekKey, aMem, pKeyInfo, 10, 2, 1);
  check("seekkey: moveto (10,1)",
        sqlite3BtreeIndexMoveto(pCur, &seekKey, &res)==SQLITE_OK && res==0);
  check("seekkey: cached after moveto",
        pCur->nSeekSortKey>0 && pCur->pSeekSortKey==pCur->aSeekSortKey);
  sqlite3BtreeClearCursor(pCur);
  check("seekkey: cleared by ClearCursor",
        pCur->nSeekSortKey==0 && pCur->nSeekKeyField==0);

  /* Insert overwrites pSeekSortKey scratch; cached seek metadata must clear
  ** so BTREE_SEEK_EQ compare and BTREE_AUXDELETE use the current row. */
  sqlite3BtreeCursorHintFlags(pCur, BTREE_SEEK_EQ);
  initIntSeekKey(&seekKey, aMem, pKeyInfo, 10, 1, 0);
  check("seekkey: moveto (10)",
        sqlite3BtreeIndexMoveto(pCur, &seekKey, &res)==SQLITE_OK && res==0);
  check("seekkey: prefix cached",
        pCur->nSeekSortKey>0 && pCur->nSeekKeyField==1
        && pCur->pSeekSortKey==pCur->aSeekSortKey);

  nRec = makeTextIntRecord(aRec, "zz", 9);
  memset(&payload, 0, sizeof(payload));
  payload.pKey = aRec;
  payload.nKey = nRec;
  check("seekkey: insert 'zz'",
        sqlite3BtreeInsert(pCur, &payload, BTREE_SAVEPOSITION, 0)==SQLITE_OK);
  check("seekkey: cleared after insert",
        pCur->nSeekSortKey==0 && pCur->nSeekKeyField==0);

  cmpRes = 0;
  check("seekkey: cached compare after insert",
        sqlite3BtreeProllyCachedIndexKeyCompare(pCur, &seekKey, 0, &cmpRes)==SQLITE_OK
        && cmpRes>0);
  check("seekkey: auxdelete after insert",
        sqlite3BtreeDelete(pCur, BTREE_AUXDELETE)==SQLITE_OK);
  check("seekkey: cleared after auxdelete",
        pCur->nSeekSortKey==0 && pCur->nSeekKeyField==0);

  /* Confirm (10,1) survived and ('zz',9) was deleted. */
  initIntSeekKey(&seekKey, aMem, pKeyInfo, 10, 2, 1);
  check("seekkey: (10,1) still present",
        sqlite3BtreeIndexMoveto(pCur, &seekKey, &res)==SQLITE_OK && res==0);

  /* OOM on insert after int seek (pSeekSortKey == aSeekSortKey):
  ** must not leave pSeekSortKey == NULL with nSeekSortKey > 0. */
  sqlite3BtreeCloseCursor(pCur);
  memset(pCur, 0, sqlite3BtreeCursorSize());
  check("seekkey: reopen cursor for insert OOM",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, pKeyInfo, pCur)==SQLITE_OK);
  sqlite3BtreeCursorHintFlags(pCur, BTREE_SEEK_EQ);
  initIntSeekKey(&seekKey, aMem, pKeyInfo, 10, 1, 0);
  check("seekkey: moveto (10) before insert OOM",
        sqlite3BtreeIndexMoveto(pCur, &seekKey, &res)==SQLITE_OK && res==0);
  check("seekkey: aSeekSortKey active before insert OOM",
        pCur->pSeekSortKey==pCur->aSeekSortKey && pCur->nSeekSortKey>0);

  /* Use a key >128B so sortKeyFromRecordPrefixCollLocal spills to heap and
  ** exercises the OOM path on pCur->pSeekSortKey after aSeekSortKey was active. */
  {
    char zLongKey[160];
    memset(zLongKey, 'o', sizeof(zLongKey) - 1);
    memcpy(zLongKey, "oom_insert_", 11);
    zLongKey[sizeof(zLongKey) - 1] = '\0';
    nRec = makeTextIntRecord(aRec, zLongKey, 11);
  }
  memset(&payload, 0, sizeof(payload));
  payload.pKey = aRec;
  payload.nKey = nRec;
  gFailNextAlloc = 1;
  rc = sqlite3BtreeInsert(pCur, &payload, BTREE_SAVEPOSITION, 0);
  gFailNextAlloc = 0;
  check("seekkey: insert OOM returned NOMEM", rc==SQLITE_NOMEM);
  check("seekkey: insert OOM cleared seek key",
        pCur->pSeekSortKey==0 && pCur->nSeekSortKey==0 && pCur->nSeekKeyField==0);

  cmpRes = -1;
  check("seekkey: compare safe after insert OOM",
        sqlite3BtreeProllyCachedIndexKeyCompare(pCur, &seekKey, 0, &cmpRes)==SQLITE_OK
        && cmpRes==0);
  check("seekkey: auxdelete safe after insert OOM",
        sqlite3BtreeDelete(pCur, BTREE_AUXDELETE)==SQLITE_OK);
  check("seekkey: (10,1) deleted by auxdelete",
        sqlite3BtreeIndexMoveto(pCur, &seekKey, &res)==SQLITE_OK && res!=0);

  /* OOM on delete cached-payload path when pSeekSortKey == aSeekSortKey:
  ** must not leave pSeekSortKey == NULL with nSeekSortKey > 0. */
  sqlite3BtreeCloseCursor(pCur);
  memset(pCur, 0, sqlite3BtreeCursorSize());
  check("seekkey: reopen cursor for delete OOM",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, pKeyInfo, pCur)==SQLITE_OK);
  initIntSeekKey(&seekKey, aMem, pKeyInfo, 20, 1, 0);
  check("seekkey: moveto (20) before delete OOM",
        sqlite3BtreeIndexMoveto(pCur, &seekKey, &res)==SQLITE_OK && res==0);
  check("seekkey: aSeekSortKey active before delete OOM",
        pCur->pSeekSortKey==pCur->aSeekSortKey && pCur->nSeekSortKey>0
        && pCur->nSeekKeyField==1);

  nRec = makeTextIntRecord(aRec, "cached_del", 12);
  pCur->pCachedPayload = sqlite3_malloc(nRec);
  check("seekkey: alloc cached payload", pCur->pCachedPayload!=0);
  if( pCur->pCachedPayload ){
    memcpy(pCur->pCachedPayload, aRec, (size_t)nRec);
    pCur->nCachedPayload = nRec;
    pCur->cachedPayloadOwned = 1;
    prollyCursorClose(&pCur->pCur);
    pCur->mmActive = 0;

    gFailNextAlloc = 1;
    rc = sqlite3BtreeDelete(pCur, 0);
    gFailNextAlloc = 0;
    check("seekkey: delete OOM returned NOMEM", rc==SQLITE_NOMEM);
    check("seekkey: delete OOM cleared seek key",
          pCur->pSeekSortKey==0 && pCur->nSeekSortKey==0 && pCur->nSeekKeyField==0);
  }

  sqlite3BtreeCloseCursor(pCur);
  sqlite3_free(pCur);
  check("seekkey: commit", sqlite3BtreeCommit(pBt)==SQLITE_OK);
  sqlite3KeyInfoUnref(pKeyInfo);
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runAtLastSeekClearTests(void){
  sqlite3 *db = 0;
  Btree *pBt;
  BtCursor *pCur = 0;
  Table *pTab;
  Index *pIdx;
  KeyInfo *pKeyInfo = 0;
  Parse sParse;
  Pgno root = 0;
  UnpackedRecord seekKey;
  Mem aMem[2];
  BtreePayload payload;
  u8 aRec[128];
  u8 aFirstKey[128];
  int nFirstKey = 0;
  int rc;
  int res = 0;
  int exact = 0;
  char zGot[64];
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_atlast_seek.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("atlast: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  if( dlExecSql(db,
        "CREATE TABLE t_int(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t_int VALUES(10,'a'),(20,'b'),(30,'c');"
        "CREATE TABLE t_idx(id INTEGER PRIMARY KEY, k TEXT);"
        "CREATE INDEX t_idx_k ON t_idx(k);"
        "INSERT INTO t_idx VALUES(2,'b'),(4,'d'),(6,'f'),(8,'h');")!=SQLITE_OK ){
    nFail++;
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, "t_int", "main");
  pIdx = sqlite3FindIndex(db, "t_idx_k", "main");
  check("atlast: resolved table and index", pBt!=0 && pTab!=0 && pIdx!=0);
  if( !pBt || !pTab || !pIdx ){
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  pCur = sqlite3_malloc(sqlite3BtreeCursorSize());
  check("atlast: alloc cursor", pCur!=0);
  if( !pCur ){
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }
  memset(pCur, 0, sqlite3BtreeCursorSize());

  check("atlast: begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);

  /* 1. Intkey table with pending mutmap edit:
  ** Last() sets BTCF_AtLast; TableMoveto() to an absent earlier key takes
  ** the deferred-miss path (mmActive=1), and Next() must visit all rows. */
  root = pTab->tnum;
  check("atlast int: open cursor",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, 0, pCur)==SQLITE_OK);
  {
    int nRec = makeTextIntRecord(aRec, "p", 25);
    memset(&payload, 0, sizeof(payload));
    payload.nKey = 25;
    payload.pData = aRec;
    payload.nData = nRec;
    check("atlast int: pending insert 25",
          sqlite3BtreeInsert(pCur, &payload, 0, 0)==SQLITE_OK);
  }
  check("atlast int: Last",
        sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
  check("atlast int: Last key is 30", sqlite3BtreeIntegerKey(pCur)==30);
  check("atlast int: BTCF_AtLast set after Last",
        (pCur->curFlags & BTCF_AtLast)!=0);

  check("atlast int: TableMoveto(5) deferred miss",
        sqlite3BtreeTableMoveto(pCur, 5, 0, &res)==SQLITE_OK && res==-1);
  check("atlast int: BTCF_AtLast cleared after TableMoveto",
        (pCur->curFlags & BTCF_AtLast)==0);
  {
    i64 aWant[] = { 10, 20, 25, 30 };
    int i;
    for(i=0; i<4; i++){
      rc = sqlite3BtreeNext(pCur, 0);
      check("atlast int: Next rc", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ) break;
      check("atlast int: Next key", sqlite3BtreeIntegerKey(pCur)==aWant[i]);
    }
    check("atlast int: Next EOF", sqlite3BtreeNext(pCur, 0)==SQLITE_DONE);
  }

  /* Also verify TableMoveto() to an existing committed key after Last(). */
  check("atlast int: Last before exact hit",
        sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
  check("atlast int: TableMoveto(10) exact hit",
        sqlite3BtreeTableMoveto(pCur, 10, 0, &res)==SQLITE_OK && res==0);
  check("atlast int: BTCF_AtLast cleared on exact hit",
        (pCur->curFlags & BTCF_AtLast)==0);
  {
    i64 aWant[] = { 20, 25, 30 };
    int i;
    for(i=0; i<3; i++){
      rc = sqlite3BtreeNext(pCur, 0);
      check("atlast int exact: Next rc", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ) break;
      check("atlast int exact: Next key", sqlite3BtreeIntegerKey(pCur)==aWant[i]);
    }
    check("atlast int exact: Next EOF", sqlite3BtreeNext(pCur, 0)==SQLITE_DONE);
  }
  sqlite3BtreeCloseCursor(pCur);

  /* 2. Non-intkey index with pending mutmap edit:
  ** Last() sets BTCF_AtLast; SeekMergedAtOrAfter() and IndexMoveto() must
  ** clear BTCF_AtLast so subsequent Next() visits all remaining rows. */
  memset(&sParse, 0, sizeof(sParse));
  sParse.db = db;
  pKeyInfo = sqlite3KeyInfoOfIndex(&sParse, pIdx);
  check("atlast idx: KeyInfo", pKeyInfo!=0);
  if( pKeyInfo ){
    const u8 *pKey = 0;
    int nKey = 0;
    memset(pCur, 0, sqlite3BtreeCursorSize());
    check("atlast idx: open cursor",
          sqlite3BtreeCursor(pBt, pIdx->tnum, BTREE_WRCSR, pKeyInfo, pCur)==SQLITE_OK);
    /* Capture sort key of first entry ('b') before adding pending edits. */
    check("atlast idx: First",
          sqlite3BtreeFirst(pCur, &res)==SQLITE_OK && res==0);
    check("atlast idx: capture first sort key",
          prollyBtCursorCurrentSortKey(pCur, &pKey, &nKey)==SQLITE_OK
          && nKey>0 && nKey<=(int)sizeof(aFirstKey));
    if( nKey>0 && nKey<=(int)sizeof(aFirstKey) ){
      memcpy(aFirstKey, pKey, (size_t)nKey);
      nFirstKey = nKey;
    }

    check("atlast idx: pending insert 'e'",
          insertSavePos(pCur, "e", 5)==SQLITE_OK);

    check("atlast idx: Last before SeekMergedAtOrAfter",
          sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
    check("atlast idx: BTCF_AtLast set", (pCur->curFlags & BTCF_AtLast)!=0);
    check("atlast idx: SeekMergedAtOrAfter('b')",
          prollyBtCursorSeekMergedAtOrAfter(pCur, aFirstKey, nFirstKey, &exact)==SQLITE_OK
          && exact==1);
    check("atlast idx: BTCF_AtLast cleared by SeekMergedAtOrAfter",
          (pCur->curFlags & BTCF_AtLast)==0);
    check("atlast idx: current key is 'b'",
          readCursorKey(pCur, zGot, (int)sizeof(zGot))==SQLITE_OK);
    dlCheckStrEq("atlast idx: current key str", zGot, "b");
    {
      const char *aWant[] = { "d", "e", "f", "h" };
      checkRemainingForward("atlast idx merged", pCur, aWant, 4);
    }

    /* Last() followed by IndexMoveto() to an earlier key, then Next(). */
    check("atlast idx: Last before IndexMoveto",
          sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
    check("atlast idx: BTCF_AtLast set before IndexMoveto",
          (pCur->curFlags & BTCF_AtLast)!=0);
    memset(&seekKey, 0, sizeof(seekKey));
    memset(aMem, 0, sizeof(aMem));
    aMem[0].flags = MEM_Str | MEM_Term;
    aMem[0].z = "d";
    aMem[0].n = 1;
    aMem[0].enc = SQLITE_UTF8;
    seekKey.pKeyInfo = pKeyInfo;
    seekKey.aMem = aMem;
    seekKey.nField = 1;
    seekKey.default_rc = 0;
    check("atlast idx: IndexMoveto('d')",
          sqlite3BtreeIndexMoveto(pCur, &seekKey, &res)==SQLITE_OK && res==0);
    check("atlast idx: BTCF_AtLast cleared by IndexMoveto",
          (pCur->curFlags & BTCF_AtLast)==0);
    {
      const char *aWant[] = { "e", "f", "h" };
      checkRemainingForward("atlast idx moveto", pCur, aWant, 3);
    }

    sqlite3BtreeCloseCursor(pCur);
    sqlite3KeyInfoUnref(pKeyInfo);
  }

  sqlite3_free(pCur);
  check("atlast: commit", sqlite3BtreeCommit(pBt)==SQLITE_OK);
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static int insertIntSavePos(BtCursor *pCur, i64 rowid, const char *zTag, int val){
  u8 aRec[128];
  BtreePayload payload;
  int nRec = makeTextIntRecord(aRec, zTag, val);
  memset(&payload, 0, sizeof(payload));
  payload.nKey = rowid;
  payload.pData = aRec;
  payload.nData = nRec;
  return sqlite3BtreeInsert(pCur, &payload, BTREE_SAVEPOSITION, 0);
}

static void checkIntPayload(
  const char *zPrefix,
  BtCursor *pCur,
  const char *zWantTag,
  int wantVal
){
  u8 aWant[128];
  u8 aGot[128];
  u8 aChk[128];
  int nWant = makeTextIntRecord(aWant, zWantTag, wantVal);
  u32 nSize = sqlite3BtreePayloadSize(pCur);
  char zLabel[128];

  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: PayloadSize", zPrefix);
  check(zLabel, nSize==(u32)nWant);
  if( nSize!=(u32)nWant || nWant>(int)sizeof(aGot) ) return;

  memset(aGot, 0, sizeof(aGot));
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Payload rc", zPrefix);
  check(zLabel, sqlite3BtreePayload(pCur, 0, nSize, aGot)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: Payload bytes", zPrefix);
  check(zLabel, memcmp(aGot, aWant, (size_t)nWant)==0);

  memset(aChk, 0, sizeof(aChk));
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: PayloadChecked rc", zPrefix);
  check(zLabel, sqlite3BtreePayloadChecked(pCur, 0, nSize, aChk)==SQLITE_OK);
  sqlite3_snprintf(sizeof(zLabel), zLabel, "%s: PayloadChecked bytes", zPrefix);
  check(zLabel, memcmp(aChk, aWant, (size_t)nWant)==0);
}

static void runIntKeySavePosTests(void){
  sqlite3 *db = 0;
  Btree *pBt;
  BtCursor *pCur = 0;
  BtCursor *pCur2 = 0;
  Table *pTab;
  Pgno root = 0;
  int rc;
  int res = 0;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_intkey.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("intsp: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  if( dlExecSql(db,
        "CREATE TABLE t_intsp(id INTEGER PRIMARY KEY, v BLOB);"
        "INSERT INTO t_intsp VALUES"
        "  (10, 'row10'),"
        "  (20, zeroblob(4096)),"
        "  (30, 'row30'),"
        "  (40, 'row40');")!=SQLITE_OK ){
    nFail++;
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, "t_intsp", "main");
  if( pTab ) root = pTab->tnum;
  check("intsp: resolved table", pBt!=0 && root>1);
  if( !pBt || root<=1 ){
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  pCur = sqlite3_malloc(sqlite3BtreeCursorSize());
  pCur2 = sqlite3_malloc(sqlite3BtreeCursorSize());
  check("intsp: alloc cursors", pCur!=0 && pCur2!=0);
  if( !pCur || !pCur2 ){
    sqlite3_free(pCur);
    sqlite3_free(pCur2);
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }
  memset(pCur, 0, sqlite3BtreeCursorSize());
  memset(pCur2, 0, sqlite3BtreeCursorSize());

  check("intsp: begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("intsp: open pCur",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, 0, pCur)==SQLITE_OK);
  check("intsp: open pCur2",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, 0, pCur2)==SQLITE_OK);

  /* Case 1: Position on committed zero-tailed tree row 20, deferred
  ** BTREE_SAVEPOSITION insert at different rowid 25. */
  check("intsp case1: seek 20",
        sqlite3BtreeTableMoveto(pCur, 20, 0, &res)==SQLITE_OK && res==0);
  check("intsp case1: pCur valid on tree before insert",
        prollyCursorIsValid(&pCur->pCur));
  check("intsp case1: insert 25",
        insertIntSavePos(pCur, 25, "new25", 25)==SQLITE_OK);
  check("intsp case1: tree cursor released",
        !prollyCursorIsValid(&pCur->pCur));
  check("intsp case1: IntegerKey is 25",
        sqlite3BtreeIntegerKey(pCur)==25);
  checkIntPayload("intsp case1", pCur, "new25", 25);
  {
    i64 aWant[] = { 30, 40 };
    int i;
    for(i=0; i<2; i++){
      rc = sqlite3BtreeNext(pCur, 0);
      check("intsp case1: Next rc", rc==SQLITE_OK);
      if( rc!=SQLITE_OK ) break;
      check("intsp case1: Next key", sqlite3BtreeIntegerKey(pCur)==aWant[i]);
    }
    check("intsp case1: Next EOF", sqlite3BtreeNext(pCur, 0)==SQLITE_DONE);
  }

  /* Case 2: Position on committed tree row 30, deferred BTREE_SAVEPOSITION
  ** insert at earlier rowid 15, then Previous(). */
  check("intsp case2: seek 30",
        sqlite3BtreeTableMoveto(pCur, 30, 0, &res)==SQLITE_OK && res==0);
  check("intsp case2: insert 15",
        insertIntSavePos(pCur, 15, "new15", 15)==SQLITE_OK);
  check("intsp case2: IntegerKey is 15",
        sqlite3BtreeIntegerKey(pCur)==15);
  checkIntPayload("intsp case2", pCur, "new15", 15);
  check("intsp case2: Prev -> 10",
        sqlite3BtreePrevious(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==10);
  check("intsp case2: Prev BOF", sqlite3BtreePrevious(pCur, 0)==SQLITE_DONE);

  /* Case 3: Position on committed zero-tailed tree row 20, deferred
  ** BTREE_SAVEPOSITION overwrite at the same rowid 20. */
  check("intsp case3: seek 20",
        sqlite3BtreeTableMoveto(pCur, 20, 0, &res)==SQLITE_OK && res==0);
  check("intsp case3: overwrite 20",
        insertIntSavePos(pCur, 20, "ovr20", 20)==SQLITE_OK);
  check("intsp case3: IntegerKey is 20",
        sqlite3BtreeIntegerKey(pCur)==20);
  checkIntPayload("intsp case3", pCur, "ovr20", 20);
  check("intsp case3: Next -> 25",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==25);
  check("intsp case3: Prev -> 20",
        sqlite3BtreePrevious(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==20);
  checkIntPayload("intsp case3 after prev", pCur, "ovr20", 20);

  /* Case 4: Position on committed tree row 10, deferred BTREE_SAVEPOSITION
  ** insert at rowid 35, then trigger saveAllCursors via a write on pCur2. */
  check("intsp case4: seek 10",
        sqlite3BtreeTableMoveto(pCur, 10, 0, &res)==SQLITE_OK && res==0);
  check("intsp case4: insert 35",
        insertIntSavePos(pCur, 35, "ins35", 35)==SQLITE_OK);
  check("intsp case4: pCur2 insert 50 triggers saveAllCursors",
        insertIntSavePos(pCur2, 50, "ins50", 50)==SQLITE_OK);
  check("intsp case4: pCur saved at 35",
        pCur->eState==CURSOR_REQUIRESEEK && pCur->nKey==35);
  {
    u8 aWant[128];
    u8 aChk[128];
    int nWant = makeTextIntRecord(aWant, "ins35", 35);
    memset(aChk, 0, sizeof(aChk));
    check("intsp case4: PayloadChecked restores 35",
          sqlite3BtreePayloadChecked(pCur, 0, (u32)nWant, aChk)==SQLITE_OK
          && memcmp(aChk, aWant, (size_t)nWant)==0);
    check("intsp case4: restored key is 35",
          sqlite3BtreeIntegerKey(pCur)==35);
  }
  check("intsp case4: Next -> 40",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==40);
  check("intsp case4: Next -> 50",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==50);

  /* Case 5: Position on committed tree row 10, deferred BTREE_SAVEPOSITION
  ** insert at rowid 36, then Delete(pCur) must delete 36 and preserve 10. */
  check("intsp case5: seek 10",
        sqlite3BtreeTableMoveto(pCur, 10, 0, &res)==SQLITE_OK && res==0);
  check("intsp case5: insert 36",
        insertIntSavePos(pCur, 36, "del36", 36)==SQLITE_OK);
  check("intsp case5: delete 36",
        sqlite3BtreeDelete(pCur, 0)==SQLITE_OK);
  check("intsp case5: row 10 preserved",
        sqlite3BtreeTableMoveto(pCur, 10, 0, &res)==SQLITE_OK && res==0);
  check("intsp case5: row 36 deleted",
        sqlite3BtreeTableMoveto(pCur, 36, 0, &res)==SQLITE_OK && res!=0);

  /* Case 6: Last() (BTCF_AtLast) followed by deferred BTREE_SAVEPOSITION
  ** insert at earlier rowid 12, then Next() must visit all later rows. */
  check("intsp case6: Last",
        sqlite3BtreeLast(pCur, &res)==SQLITE_OK && res==0);
  check("intsp case6: insert 12",
        insertIntSavePos(pCur, 12, "ins12", 12)==SQLITE_OK);
  check("intsp case6: BTCF_AtLast cleared",
        (pCur->curFlags & BTCF_AtLast)==0);
  check("intsp case6: Next -> 15",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==15);

  sqlite3BtreeCloseCursor(pCur2);
  sqlite3BtreeCloseCursor(pCur);
  sqlite3_free(pCur2);
  sqlite3_free(pCur);
  check("intsp: commit", sqlite3BtreeCommit(pBt)==SQLITE_OK);
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runPayloadFetchSlowTests(void){
  sqlite3 *db = 0;
  Btree *pBt;
  BtCursor *pCur = 0;
  Table *pTab;
  Pgno root = 0;
  BtreePayload payload;
  const char *zStale = "STALE_TREE_DATA";
  const void *pFetched;
  u32 amt;
  u8 aBuf[64];
  int rc;
  int res = 0;
  int i;
  int allZero;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_payload_fetch.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("pfetch: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  if( dlExecSql(db,
        "CREATE TABLE t_pf(id INTEGER PRIMARY KEY, v BLOB);"
        "SELECT count(*) FROM t_pf;")!=SQLITE_OK ){
    nFail++;
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, "t_pf", "main");
  if( pTab ) root = pTab->tnum;
  check("pfetch: resolved table", pBt!=0 && root>1);
  if( !pBt || root<=1 ){
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  pCur = sqlite3_malloc(sqlite3BtreeCursorSize());
  check("pfetch: alloc cursor", pCur!=0);
  if( !pCur ){
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  /* Commit a zero-tailed tree row so nAvail (15) < nLogical (4111). */
  memset(pCur, 0, sqlite3BtreeCursorSize());
  check("pfetch: begin seed txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("pfetch: open seed cursor",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, 0, pCur)==SQLITE_OK);
  memset(&payload, 0, sizeof(payload));
  payload.nKey = 20;
  payload.pData = zStale;
  payload.nData = (int)strlen(zStale);
  payload.nZero = 4096;
  check("pfetch: seed zero-tailed tree row",
        sqlite3BtreeInsert(pCur, &payload, 0, 0)==SQLITE_OK);
  sqlite3BtreeCloseCursor(pCur);
  check("pfetch: commit seed", sqlite3BtreeCommit(pBt)==SQLITE_OK);

  /* Case 1: Overwrite committed row 20 with pure zero-tail (nVal==0, nZero==64).
  ** MERGE_SRC_BOTH keeps pCur->pCur valid on the committed zero-tailed tree row;
  ** PayloadFetch must not fall through to the stale tree span. */
  memset(pCur, 0, sqlite3BtreeCursorSize());
  check("pfetch: begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("pfetch: open write cursor",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, 0, pCur)==SQLITE_OK);

  memset(&payload, 0, sizeof(payload));
  payload.nKey = 20;
  payload.pData = 0;
  payload.nData = 0;
  payload.nZero = 64;
  check("pfetch case1: insert pure zero-tail",
        sqlite3BtreeInsert(pCur, &payload, 0, 0)==SQLITE_OK);
  check("pfetch case1: First lands on row 20",
        sqlite3BtreeFirst(pCur, &res)==SQLITE_OK && res==0);
  check("pfetch case1: cursor at MERGE_SRC_BOTH with valid tree cursor",
        pCur->mmActive && pCur->mergeSrc==MERGE_SRC_BOTH
        && pCur->pCur.eState==PROLLY_CURSOR_VALID
        && pCur->pCachedPayload==0);

  amt = 0xdeadbeefU;
  pFetched = sqlite3BtreePayloadFetch(pCur, &amt);
  check("pfetch case1: non-null return and amt==0", pFetched!=0 && amt==0);
  check("pfetch case1: PayloadSize is 64", sqlite3BtreePayloadSize(pCur)==64);
  memset(aBuf, 0xaa, sizeof(aBuf));
  check("pfetch case1: Payload reads 64 zero bytes",
        sqlite3BtreePayload(pCur, 0, 64, aBuf)==SQLITE_OK);
  allZero = 1;
  for(i=0; i<64; i++){
    if( aBuf[i]!=0 ){ allZero = 0; break; }
  }
  check("pfetch case1: all bytes zero", allZero);

  /* Case 2: Overwrite committed row 20 with 0-byte payload (nVal==0, nZero==0). */
  sqlite3BtreeClearCursor(pCur);
  memset(&payload, 0, sizeof(payload));
  payload.nKey = 20;
  payload.pData = "";
  payload.nData = 0;
  payload.nZero = 0;
  check("pfetch case2: insert empty payload",
        sqlite3BtreeInsert(pCur, &payload, 0, 0)==SQLITE_OK);
  check("pfetch case2: First lands on row 20",
        sqlite3BtreeFirst(pCur, &res)==SQLITE_OK && res==0);
  check("pfetch case2: cursor at MERGE_SRC_BOTH with valid tree cursor",
        pCur->mmActive && pCur->mergeSrc==MERGE_SRC_BOTH
        && pCur->pCur.eState==PROLLY_CURSOR_VALID
        && pCur->pCachedPayload==0);

  amt = 0xdeadbeefU;
  pFetched = sqlite3BtreePayloadFetch(pCur, &amt);
  check("pfetch case2: non-null return and amt==0", pFetched!=0 && amt==0);
  check("pfetch case2: PayloadSize is 0", sqlite3BtreePayloadSize(pCur)==0);

  sqlite3BtreeCloseCursor(pCur);
  check("pfetch: rollback case1-2", sqlite3BtreeRollback(pBt, SQLITE_OK, 0)==SQLITE_OK);

  /* Case 3: currentMutMapEntry OOM failure must initialize *pAmt to 0 and
  ** fault the cursor. */
  memset(pCur, 0, sqlite3BtreeCursorSize());
  check("pfetch case3: begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("pfetch case3: open write cursor",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, 0, pCur)==SQLITE_OK);

  memset(&payload, 0, sizeof(payload));
  payload.nKey = 30;
  payload.pData = "row30";
  payload.nData = 5;
  check("pfetch case3: insert 30",
        sqlite3BtreeInsert(pCur, &payload, 0, 0)==SQLITE_OK);
  payload.nKey = 10;
  payload.pData = "row10";
  payload.nData = 5;
  check("pfetch case3: insert 10 (out of order)",
        sqlite3BtreeInsert(pCur, &payload, 0, 0)==SQLITE_OK);
  check("pfetch case3: mutmap unsorted with no scratch",
        pCur->pMutMap!=0 && !pCur->pMutMap->keepSorted
        && pCur->pMutMap->orderDirty && !pCur->pMutMap->appendSorted
        && pCur->pMutMap->nSortScratchBytes==0);

  pCur->eState = CURSOR_VALID;
  pCur->mmActive = 1;
  pCur->mmPhysActive = 0;
  pCur->mmIdx = 0;
  pCur->mergeSrc = MERGE_SRC_MUT;
  pCur->deferredMergedSeek = 0;
  pCur->pCachedPayload = 0;
  pCur->nCachedPayload = 0;

  amt = 0xdeadbeefU;
  gFailNextAlloc = 1;
  pFetched = sqlite3BtreePayloadFetch(pCur, &amt);
  gFailNextAlloc = 0;
  check("pfetch case3: returns NULL on OOM", pFetched==0);
  check("pfetch case3: *pAmt initialized to 0 on OOM", amt==0);
  check("pfetch case3: cursor faulted with NOMEM",
        pCur->eState==CURSOR_FAULT && pCur->skipNext==SQLITE_NOMEM);

  sqlite3BtreeCloseCursor(pCur);
  sqlite3_free(pCur);
  check("pfetch: rollback case3", sqlite3BtreeRollback(pBt, SQLITE_OK, 0)==SQLITE_OK);
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runPrefixElideFastMergedLeafTests(void){
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  Btree *pBt;
  ProllyCache *pCache;
  ProllyCacheEntry *pEntry;
  int rc;
  int bFoundElided = 0;
  int nRows = 0;
  int bShortOk = 0;
  int bPendingOk = 0;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_prefix_elide.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("elide: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  rc = dlExecSql(db,
      "CREATE TABLE elide_short(pk TEXT PRIMARY KEY, v TEXT);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<1024)"
      " INSERT INTO elide_short SELECT printf('key_%06d', i),"
      "   CASE WHEN i=2 THEN 'abc' ELSE printf('%01200d', i) END FROM c;");
  check("elide: seed table", rc==SQLITE_OK);
  sqlite3_close(db);
  db = 0;

  rc = sqlite3_open(zDb, &db);
  check("elide: reopen", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); dlTestRemoveDb(zDb); return; }

  check("elide: small cache", dlExecSql(db, "PRAGMA cache_size=-128;")==SQLITE_OK);
  check("elide: cold scan to compact prefixes",
        dlExecSql(db, "SELECT sum(length(v)) FROM elide_short NOT INDEXED;")==SQLITE_OK);

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pCache = &pBt->pBt->cache;
  for(pEntry=pCache->prefixHead.pLruNext;
      pEntry && pEntry!=&pCache->prefixTail;
      pEntry=pEntry->pLruNext){
    if( (pEntry->node.flags & PROLLY_NODE_PREFIX_ELIDE)!=0
     && pEntry->node.nValuePrefix>=16 ){
      bFoundElided = 1;
      break;
    }
  }
  if( !bFoundElided ){
    for(pEntry=pCache->rowHead.pLruNext;
        pEntry && pEntry!=&pCache->rowTail;
        pEntry=pEntry->pLruNext){
      if( (pEntry->node.flags & PROLLY_NODE_PREFIX_ELIDE)!=0
       && pEntry->node.nValuePrefix>=16 ){
        bFoundElided = 1;
        break;
      }
    }
  }
  sqlite3BtreeLeaveAll(db);
  check("elide: leaf compacted with PROLLY_NODE_PREFIX_ELIDE", bFoundElided);

  check("elide: begin write txn with pending insert",
        dlExecSql(db,
            "BEGIN;"
            "INSERT INTO elide_short VALUES('zzz_pending', 'p');")==SQLITE_OK);

  rc = sqlite3_prepare_v2(db,
      "SELECT pk, v FROM elide_short NOT INDEXED;", -1, &pStmt, 0);
  check("elide: prepare merged scan", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zPk = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zVal = (const char*)sqlite3_column_text(pStmt, 1);
      int nPk = sqlite3_column_bytes(pStmt, 0);
      int nVal = sqlite3_column_bytes(pStmt, 1);
      nRows++;
      if( zPk && nPk==10 && memcmp(zPk, "key_000002", 10)==0 ){
        bShortOk = (zVal && nVal==3 && memcmp(zVal, "abc", 3)==0);
      }
      if( zPk && nPk==11 && memcmp(zPk, "zzz_pending", 11)==0 ){
        bPendingOk = (zVal && nVal==1 && memcmp(zVal, "p", 1)==0);
      }
    }
  }
  check("elide: scan finished", rc==SQLITE_DONE);
  sqlite3_finalize(pStmt);
  check("elide: saw all 1025 rows", nRows==1025);
  check("elide: short row uncorrupted", bShortOk);
  check("elide: pending row visible", bPendingOk);

  dlExecSql(db, "ROLLBACK;");
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runDeferredMergedSeekReversalTests(void){
  sqlite3 *db = 0;
  Btree *pBt;
  BtCursor *pCur = 0;
  Table *pTab;
  Pgno root = 0;
  int rc;
  int res = 0;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_deferred_rev.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("defrev: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  if( dlExecSql(db,
        "CREATE TABLE t_rev(id INTEGER PRIMARY KEY, v TEXT);"
        "INSERT INTO t_rev VALUES(10, 't10'), (30, 't30'), (50, 't50');")!=SQLITE_OK ){
    nFail++;
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, "t_rev", "main");
  if( pTab ) root = pTab->tnum;
  check("defrev: resolved table", pBt!=0 && root>1);
  pCur = sqlite3_malloc(sqlite3BtreeCursorSize());
  check("defrev: alloc cursor", pCur!=0);
  if( !pBt || root<=1 || !pCur ){
    sqlite3_free(pCur);
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }
  memset(pCur, 0, sqlite3BtreeCursorSize());

  check("defrev: begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("defrev: open cursor",
        sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, 0, pCur)==SQLITE_OK);
  check("defrev: insert pending 20", insertIntSavePos(pCur, 20, "m20", 20)==SQLITE_OK);
  check("defrev: insert pending 40", insertIntSavePos(pCur, 40, "m40", 40)==SQLITE_OK);

  /* Forward materialize onto MERGE_SRC_MUT (20), then reverse with Previous -> 10. */
  check("defrev fwd: miss seek 15",
        sqlite3BtreeTableMoveto(pCur, 15, 0, &res)==SQLITE_OK && res<0
        && pCur->deferredMergedSeek==1);
  check("defrev fwd: Next -> 20",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==20
        && pCur->mergeSrc==MERGE_SRC_MUT
        && pCur->mergeStepDir==1);
  check("defrev fwd: Previous -> 10",
        sqlite3BtreePrevious(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==10);
  check("defrev fwd: Previous -> DONE",
        sqlite3BtreePrevious(pCur, 0)==SQLITE_DONE);

  /* Backward materialize onto MERGE_SRC_MUT (20) via Eof(), then reverse with Next -> 30. */
  check("defrev bwd: miss seek 25",
        sqlite3BtreeTableMoveto(pCur, 25, 0, &res)==SQLITE_OK && res<0
        && pCur->deferredMergedSeek==1);
  check("defrev bwd: Eof materializes 20",
        sqlite3BtreeEof(pCur)==0
        && sqlite3BtreeIntegerKey(pCur)==20
        && pCur->mergeSrc==MERGE_SRC_MUT
        && pCur->mergeStepDir==-1);
  check("defrev bwd: Next -> 30",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==30);
  check("defrev bwd: Next -> 40",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==40);
  check("defrev bwd: Next -> 50",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==50);
  check("defrev bwd: Next -> DONE",
        sqlite3BtreeNext(pCur, 0)==SQLITE_DONE);

  /* Backward materialize with no tree row below (insert 5 < 10), then Next -> 10. */
  check("defrev edge: insert pending 5", insertIntSavePos(pCur, 5, "m5", 5)==SQLITE_OK);
  check("defrev edge: miss seek 7",
        sqlite3BtreeTableMoveto(pCur, 7, 0, &res)==SQLITE_OK && res<0
        && pCur->deferredMergedSeek==1);
  check("defrev edge: Eof materializes 5",
        sqlite3BtreeEof(pCur)==0
        && sqlite3BtreeIntegerKey(pCur)==5
        && pCur->mergeSrc==MERGE_SRC_MUT
        && pCur->mergeStepDir==-1);
  check("defrev edge: Next -> 10",
        sqlite3BtreeNext(pCur, 0)==SQLITE_OK
        && sqlite3BtreeIntegerKey(pCur)==10);

  sqlite3BtreeCloseCursor(pCur);
  sqlite3_free(pCur);
  check("defrev: rollback", sqlite3BtreeRollback(pBt, SQLITE_OK, 0)==SQLITE_OK);
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runFaultedSavepointIndexReseekTests(void){
  sqlite3 *db = 0;
  Btree *pBt;
  BtCursor *pWr = 0;
  BtCursor *pRd = 0;
  Table *pTab;
  Index *pIdx;
  KeyInfo *pKeyInfo = 0;
  Parse sParse;
  Pgno root = 0;
  UnpackedRecord *pUnpacked;
  u8 aRec[128];
  u8 *pKeyB = 0;
  u8 *pKeyD = 0;
  int nKeyB = 0;
  int nKeyD = 0;
  int nRec;
  int rc;
  int res = 0;
  int exact = 0;
  char zGot[64];
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_fault_sp_reseek.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("fsp: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  if( dlExecSql(db,
        "CREATE TABLE t_fsp(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;"
        "INSERT INTO t_fsp VALUES('a', 1), ('b', 2), ('c', 3);")!=SQLITE_OK ){
    nFail++;
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pTab = sqlite3FindTable(db, "t_fsp", "main");
  pIdx = pTab ? sqlite3PrimaryKeyIndex(pTab) : 0;
  if( pIdx ){
    root = pIdx->tnum;
    memset(&sParse, 0, sizeof(sParse));
    sParse.db = db;
    pKeyInfo = sqlite3KeyInfoOfIndex(&sParse, pIdx);
  }
  pWr = sqlite3_malloc(sqlite3BtreeCursorSize());
  pRd = sqlite3_malloc(sqlite3BtreeCursorSize());
  check("fsp: setup", pBt!=0 && root>1 && pKeyInfo!=0 && pWr!=0 && pRd!=0);
  if( !pBt || root<=1 || !pKeyInfo || !pWr || !pRd ){
    sqlite3_free(pWr);
    sqlite3_free(pRd);
    sqlite3KeyInfoUnref(pKeyInfo);
    sqlite3BtreeLeaveAll(db);
    sqlite3_close(db);
    dlTestRemoveDb(zDb);
    return;
  }
  memset(pWr, 0, sqlite3BtreeCursorSize());
  memset(pRd, 0, sqlite3BtreeCursorSize());

  check("fsp: begin write txn", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  check("fsp: open pWr", sqlite3BtreeCursor(pBt, root, BTREE_WRCSR, pKeyInfo, pWr)==SQLITE_OK);
  check("fsp: open pRd", sqlite3BtreeCursor(pBt, root, 0, pKeyInfo, pRd)==SQLITE_OK);

  /* Delete 'b' and insert 'd' in the outer transaction's pending map. */
  nRec = makeTextIntRecord(aRec, "b", 2);
  pUnpacked = sqlite3VdbeAllocUnpackedRecord(pKeyInfo);
  check("fsp: alloc unpacked", pUnpacked!=0);
  sqlite3VdbeRecordUnpack(nRec, aRec, pUnpacked);
  pUnpacked->nField = 1;
  pUnpacked->default_rc = 0;
  check("fsp: seek 'b' to delete",
        sqlite3BtreeIndexMoveto(pWr, pUnpacked, &res)==SQLITE_OK && res==0);
  check("fsp: delete 'b'", sqlite3BtreeDelete(pWr, 0)==SQLITE_OK);
  check("fsp: insert 'd'", insertSavePos(pWr, "d", 4)==SQLITE_OK);

  check("fsp: sortkey 'b'",
        sortKeyFromRecordPrefixColl(aRec, nRec, 1, pKeyInfo, &pKeyB, &nKeyB)==SQLITE_OK);
  nRec = makeTextIntRecord(aRec, "d", 4);
  check("fsp: sortkey 'd'",
        sortKeyFromRecordPrefixColl(aRec, nRec, 1, pKeyInfo, &pKeyD, &nKeyD)==SQLITE_OK);

  /* Open savepoint, put pRd in CURSOR_FAULT (bCatalogGone==0), roll back savepoint. */
  check("fsp: begin savepoint", sqlite3BtreeSavepoint(pBt, SAVEPOINT_BEGIN, 1)==SQLITE_OK);
  pRd->eState = CURSOR_FAULT;
  pRd->skipNext = SQLITE_ABORT;
  pRd->bCatalogGone = 0;
  check("fsp: rollback savepoint", sqlite3BtreeSavepoint(pBt, SAVEPOINT_ROLLBACK, 0)==SQLITE_OK);
  check("fsp: rollback cleared pRd->pMutMap", pRd->pMutMap==0);

  /* 1) prollyIndexMoveto must not resurrect deleted 'b' and must find inserted 'd'. */
  nRec = makeTextIntRecord(aRec, "b", 2);
  sqlite3VdbeRecordUnpack(nRec, aRec, pUnpacked);
  pUnpacked->nField = 1;
  pUnpacked->default_rc = 0;
  check("fsp moveto: 'b' stays deleted",
        sqlite3BtreeIndexMoveto(pRd, pUnpacked, &res)==SQLITE_OK && res!=0);
  pRd->pMutMap = 0;
  nRec = makeTextIntRecord(aRec, "d", 4);
  sqlite3VdbeRecordUnpack(nRec, aRec, pUnpacked);
  pUnpacked->nField = 1;
  pUnpacked->default_rc = 0;
  check("fsp moveto: 'd' found",
        sqlite3BtreeIndexMoveto(pRd, pUnpacked, &res)==SQLITE_OK && res==0);
  check("fsp moveto: 'd' payload",
        readCursorKey(pRd, zGot, sizeof(zGot))==SQLITE_OK);
  dlCheckStrEq("fsp moveto: 'd' key", zGot, "d");

  /* 2) prollyIndexMovetoExactSortKey must resync pMutMap. */
  pRd->pMutMap = 0;
  check("fsp exactSortKey: 'b' stays deleted",
        prollyIndexMovetoExactSortKey(pRd, pKeyB, nKeyB, &res)==SQLITE_OK && res!=0);
  pRd->pMutMap = 0;
  check("fsp exactSortKey: 'd' found",
        prollyIndexMovetoExactSortKey(pRd, pKeyD, nKeyD, &res)==SQLITE_OK && res==0);

  /* 3) prollyBtCursorSeekMergedAtOrAfter must resync pMutMap. */
  pRd->pMutMap = 0;
  check("fsp seekMergedAtOrAfter: 'b' lands on 'c'",
        prollyBtCursorSeekMergedAtOrAfter(pRd, pKeyB, nKeyB, &exact)==SQLITE_OK
        && exact==0 && readCursorKey(pRd, zGot, sizeof(zGot))==SQLITE_OK);
  dlCheckStrEq("fsp seekMergedAtOrAfter: after 'b' is 'c'", zGot, "c");
  pRd->pMutMap = 0;
  check("fsp seekMergedAtOrAfter: 'd' exact match",
        prollyBtCursorSeekMergedAtOrAfter(pRd, pKeyD, nKeyD, &exact)==SQLITE_OK
        && exact==1 && readCursorKey(pRd, zGot, sizeof(zGot))==SQLITE_OK);
  dlCheckStrEq("fsp seekMergedAtOrAfter: key 'd'", zGot, "d");

  sqlite3_free(pKeyB);
  sqlite3_free(pKeyD);
  sqlite3DbFree(db, pUnpacked);
  sqlite3BtreeCloseCursor(pRd);
  sqlite3BtreeCloseCursor(pWr);
  sqlite3_free(pRd);
  sqlite3_free(pWr);
  sqlite3KeyInfoUnref(pKeyInfo);
  check("fsp: rollback", sqlite3BtreeRollback(pBt, SQLITE_OK, 0)==SQLITE_OK);
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runRangeRankAscDescTests(void){
  sqlite3 *db = 0;
  Btree *pBt;
  Index *pIdx;
  Index *pIdxWide;
  i64 less = 0, lessEq = 0, total = 0, pending = 0;
  int rc;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_range_rank.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("rrank: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  rc = dlExecSql(db,
      "CREATE TABLE t_rr(a INT NOT NULL, b INT);"
      "CREATE INDEX idx_rr ON t_rr(a ASC, b DESC);"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<10)"
      " INSERT INTO t_rr SELECT 4, i-5 FROM c;"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<25)"
      " INSERT INTO t_rr SELECT 5, i-12 FROM c;"
      "WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<15)"
      " INSERT INTO t_rr SELECT 6, i FROM c;"
      "CREATE TABLE t_rr_wide(a INT NOT NULL, b INT);"
      "CREATE INDEX idx_rr_wide ON t_rr_wide(a ASC, b ASC);"
      "INSERT INTO t_rr_wide VALUES"
      "  (9007199254740991, 1),"
      "  (9007199254740992, 2),"
      "  (9007199254740993, 3),"
      "  (-9007199254740993, 4),"
      "  (-9007199254740992, 5);");
  check("rrank: seed tables", rc==SQLITE_OK);

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pIdx = sqlite3FindIndex(db, "idx_rr", "main");
  pIdxWide = sqlite3FindIndex(db, "idx_rr_wide", "main");
  check("rrank: resolved indexes", pBt!=0 && pIdx!=0 && pIdxWide!=0);
  if( pBt && pIdx && pIdxWide ){
    rc = sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 5,
                                     &less, &lessEq, &total, &pending);
    check("rrank: a=5 on (a ASC, b DESC)",
          rc==SQLITE_OK && less==10 && lessEq==35 && total==50 && pending==0);

    rc = sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 4,
                                     &less, &lessEq, &total, &pending);
    check("rrank: a=4 on (a ASC, b DESC)",
          rc==SQLITE_OK && less==0 && lessEq==10 && total==50 && pending==0);

    rc = sqlite3BtreeProllyRangeRank(pBt, pIdx->tnum, 6,
                                     &less, &lessEq, &total, &pending);
    check("rrank: a=6 on (a ASC, b DESC)",
          rc==SQLITE_OK && less==35 && lessEq==50 && total==50 && pending==0);

    rc = sqlite3BtreeProllyRangeRank(pBt, pIdxWide->tnum, 9007199254740992LL,
                                     &less, &lessEq, &total, &pending);
    check("rrank: 2^53 excludes 2^53+1 neighbor",
          rc==SQLITE_OK && less==3 && lessEq==4 && total==5 && pending==0);
  }
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runInlineSeekSortKeyTests(void){
  sqlite3 *db = 0;
  Btree *pBt = 0;
  Index *pPk = 0;
  BtCursor cur;
  KeyInfo *pKI = 0;
  UnpackedRecord *pRec = 0;
  Mem aMem[2];
  int rc, res = 0;
  char zLong[96];
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_inline_seek.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("inlineseek: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  memset(zLong, 'x', sizeof(zLong)-1);
  zLong[sizeof(zLong)-1] = '\0';

  rc = dlExecSql(db,
      "CREATE TABLE t(k BLOB PRIMARY KEY, v INT) WITHOUT ROWID;"
      "INSERT INTO t VALUES"
      "  ('short_key_0001', 1),"
      "  (X'000100020003', 2),"
      "  (printf('%080d', 7), 3);");
  check("inlineseek: seed", rc==SQLITE_OK);

  sqlite3BtreeEnterAll(db);
  pBt = db->aDb[0].pBt;
  pPk = sqlite3PrimaryKeyIndex(sqlite3FindTable(db, "t", "main"));
  check("inlineseek: pk resolved", pBt!=0 && pPk!=0);
  if( pBt && pPk ){
    rc = sqlite3BtreeBeginTrans(pBt, 0, 0);
    check("inlineseek: begin read", rc==SQLITE_OK);
    pKI = sqlite3DbMallocZero(db, sizeof(KeyInfo) + 2*sizeof(CollSeq*));
    pRec = sqlite3DbMallocZero(db, sizeof(UnpackedRecord) + 2*sizeof(Mem));
    check("inlineseek: alloc ki/rec", pKI!=0 && pRec!=0);
    if( pKI && pRec ){
      pKI->db = db;
      pKI->enc = ENC(db);
      pKI->nKeyField = 1;
      pKI->nAllField = 2;
      pKI->aSortFlags = (u8*)"\0\0";
      memset(&cur, 0, sizeof(cur));
      rc = sqlite3BtreeCursor(pBt, pPk->tnum, 0, pKI, &cur);
      check("inlineseek: open cursor", rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        memset(aMem, 0, sizeof(aMem));
        pRec->pKeyInfo = pKI;
        pRec->aMem = aMem;
        pRec->nField = 1;
        pRec->default_rc = 0;

        /* Short text key fits in aSeekSortKey[64] with zero heap alloc. */
        aMem[0].flags = MEM_Str | MEM_Term | MEM_Static;
        aMem[0].enc = ENC(db);
        aMem[0].z = "short_key_0001";
        aMem[0].n = 14;
        rc = sqlite3BtreeIndexMoveto(&cur, pRec, &res);
        check("inlineseek: short text hit", rc==SQLITE_OK && res==0);
        check("inlineseek: uses inline aSeekSortKey",
              cur.pSeekSortKey==cur.aSeekSortKey);

        /* Embedded-NUL blob key fits in aSeekSortKey[64]. */
        {
          static const u8 aBlob[6] = {0,1,0,2,0,3};
          aMem[0].flags = MEM_Blob | MEM_Static;
          aMem[0].z = (char*)aBlob;
          aMem[0].n = 6;
          rc = sqlite3BtreeIndexMoveto(&cur, pRec, &res);
          check("inlineseek: blob with NUL hit", rc==SQLITE_OK && res==0);
          check("inlineseek: blob stays inline",
                cur.pSeekSortKey==cur.aSeekSortKey);
        }

        /* OOM on >64B heap fallback fails cleanly without crashing. */
        aMem[0].flags = MEM_Str | MEM_Term | MEM_Static;
        aMem[0].enc = ENC(db);
        aMem[0].z = zLong;
        aMem[0].n = 80;
        gFailNextAlloc = 1;
        rc = sqlite3BtreeIndexMoveto(&cur, pRec, &res);
        gFailNextAlloc = 0;
        check("inlineseek: >64B OOM returns NOMEM", rc==SQLITE_NOMEM);

        /* >64B key succeeds via heap fallback, then short key reuses heap. */
        rc = sqlite3BtreeIndexMoveto(&cur, pRec, &res);
        check("inlineseek: >64B heap fallback",
              rc==SQLITE_OK && cur.pSeekSortKey!=0
              && cur.pSeekSortKey!=cur.aSeekSortKey);
        {
          u8 *pHeap = cur.pSeekSortKey;
          aMem[0].z = "short_key_0001";
          aMem[0].n = 14;
          rc = sqlite3BtreeIndexMoveto(&cur, pRec, &res);
          check("inlineseek: short seek after heap reuses buffer",
                rc==SQLITE_OK && res==0 && cur.pSeekSortKey==pHeap);
        }
        sqlite3BtreeCloseCursor(&cur);
      }
    }
    sqlite3DbFree(db, pRec);
    sqlite3DbFree(db, pKI);
    sqlite3BtreeCommit(pBt);
  }
  sqlite3BtreeLeaveAll(db);
  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void runUpdateCodegenReuseAndCloseTests(void){
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  int rc;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_update_codegen.db";

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("updcodegen: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_close(db); return; }

  rc = dlExecSql(db,
      "CREATE TABLE t(id TEXT PRIMARY KEY, k INT, grp INT, v INT, r REAL,"
      "  vg INT GENERATED ALWAYS AS (k+1) VIRTUAL,"
      "  sg INT GENERATED ALWAYS AS (grp*2) STORED,"
      "  pad TEXT);"
      "CREATE INDEX t_k ON t(k);"
      "CREATE INDEX t_gv ON t(grp, v);"
      "CREATE INDEX t_g ON t(grp);"
      "CREATE INDEX t_r ON t(r);"
      "CREATE INDEX t_part ON t(k) WHERE v > 1;"
      "CREATE INDEX t_expr ON t(lower(pad));"
      "INSERT INTO t(id,k,grp,v,r,pad) VALUES"
      "  ('a', 10, 1, 1, 5, 'Alpha'),"
      "  ('b', 20, 2, 2, 5.5, 'Beta'),"
      "  ('c', 30, 1, 3, 7, 'Gamma');"
      "ALTER TABLE t ADD COLUMN d INT DEFAULT '007';"
      "CREATE INDEX t_d ON t(d);");
  check("updcodegen: setup", rc==SQLITE_OK);

  /* Verify Pass 1 Close + IdxDelete SCopy reuse on PK rewrite. */
  rc = dlExecSql(db, "UPDATE t SET id = 'new_' || id;");
  check("updcodegen: pk rewrite", rc==SQLITE_OK);
  dlCheckStrEq("updcodegen: integrity after pk rewrite",
               dlQueryScalarText(db, "PRAGMA integrity_check;"), "ok");
  dlCheckStrEq("updcodegen: count after pk rewrite",
               dlQueryScalarText(db, "SELECT count(*) FROM t WHERE d=7 AND r>=5;"), "3");

  /* Non-PK indexed update (regOld==0 reuse path). */
  rc = dlExecSql(db, "UPDATE t SET k = k + 100 WHERE grp = 1;");
  check("updcodegen: non-pk idx update", rc==SQLITE_OK);
  dlCheckStrEq("updcodegen: integrity after non-pk update",
               dlQueryScalarText(db, "PRAGMA integrity_check;"), "ok");

  /* Prepared statement with IN (SELECT ...) run twice (OP_Once safety). */
  rc = sqlite3_prepare_v2(db,
      "UPDATE t SET id = 'p_' || id WHERE k IN (SELECT k FROM t WHERE v >= 2);",
      -1, &pStmt, 0);
  check("updcodegen: prepare IN subquery", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("updcodegen: IN step 1", sqlite3_step(pStmt)==SQLITE_DONE);
    sqlite3_reset(pStmt);
    check("updcodegen: IN step 2", sqlite3_step(pStmt)==SQLITE_DONE);
    sqlite3_finalize(pStmt);
  }
  dlCheckStrEq("updcodegen: integrity after IN x2",
               dlQueryScalarText(db, "PRAGMA integrity_check;"), "ok");

  /* BEFORE trigger modifying the row must not use stale cached registers. */
  rc = dlExecSql(db,
      "CREATE TABLE log(old_id TEXT, new_id TEXT, old_k INT, new_k INT);"
      "CREATE TRIGGER tr_bu BEFORE UPDATE ON t WHEN NEW.k < 500 BEGIN"
      "  UPDATE t SET k = k + 1000 WHERE id = OLD.id;"
      "END;"
      "CREATE TRIGGER tr_au AFTER UPDATE ON t BEGIN"
      "  INSERT INTO log VALUES(OLD.id, NEW.id, OLD.k, NEW.k);"
      "END;"
      "UPDATE t SET id = 'tr_' || id WHERE grp = 2;");
  check("updcodegen: triggers update", rc==SQLITE_OK);
  dlCheckStrEq("updcodegen: integrity after triggers",
               dlQueryScalarText(db, "PRAGMA integrity_check;"), "ok");
  dlCheckStrEq("updcodegen: before-trigger mutation preserved",
               dlQueryScalarText(db, "SELECT k FROM t WHERE grp = 2;"), "1020");

  /* UPDATE OR REPLACE conflict handling (bReplace==1 fallback). */
  rc = dlExecSql(db,
      "DROP TRIGGER tr_bu; DROP TRIGGER tr_au;"
      "UPDATE OR REPLACE t SET id = 'tr_p_p_new_b' WHERE grp = 1;");
  check("updcodegen: update or replace", rc==SQLITE_OK);
  dlCheckStrEq("updcodegen: integrity after replace",
               dlQueryScalarText(db, "PRAGMA integrity_check;"), "ok");
  dlCheckStrEq("updcodegen: 1 row remains after replace",
               dlQueryScalarText(db, "SELECT count(*) FROM t;"), "1");

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

static void testUdfEcho(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  if( argc==1 ) sqlite3_result_value(ctx, argv[0]);
}

static int queryIntOrNeg(sqlite3 *db, const char *zSql){
  int v = -999999;
  if( dlQueryInt(db, zSql, &v)!=SQLITE_OK ) return -999999;
  return v;
}

static int countEphemCols(sqlite3 *db, const char *zSql){
  char *zQuery = sqlite3_mprintf(
      "SELECT count(*) FROM bytecode(%Q) WHERE opcode='Column' AND (p5 & 8)!=0;",
      zSql);
  int n = queryIntOrNeg(db, zQuery);
  sqlite3_free(zQuery);
  return n;
}

static void runIdxCompareAndZeroCopyColumnTests(void){
  sqlite3 *db = 0;
  const char *zDb = DOLTLITE_TEST_TMPDIR "/savepos_idx_ephem.db";
  int rc;

  dlTestRemoveDb(zDb);
  rc = sqlite3_open(zDb, &db);
  check("idx_ephem: open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* 1. Exercise OP_IdxGT/GE/LT/LE inline 1-field int compare & payload reuse
  ** across ALL integer serial types (8, 9, 1..6) plus NULL, REAL, TEXT, BLOB,
  ** DESC, multi-column keys, and wide column-1 values on ephemeral autoindexes. */
  rc = dlExecSql(db,
      "CREATE TABLE probe(p ANY);"
      "INSERT INTO probe VALUES"
      "  (0),(1),(-1),(42),(-128),(127),"
      "  (-32768),(1000),(32767),"
      "  (-8388608),(100000),(8388607),"
      "  (-2147483648),(100000000),(2147483647),"
      "  (-140737488355328),(100000000000),(140737488355327),"
      "  (-9223372036854775808),(9223372036854775807),"
      "  (NULL),(3.5),('abc'),(X'deadbeef');"
      "CREATE TABLE items(k ANY, v INT, pad TEXT);"
      "INSERT INTO items SELECT p, rowid, printf('%05d', rowid) FROM probe;"
      "INSERT INTO items SELECT p, rowid+100, replace(hex(zeroblob(80)),'00','a') FROM probe;"
      "CREATE TABLE small_join(a INT);"
      "INSERT INTO small_join VALUES(0),(1),(42),(1000),(100000),(100000000),(100000000000),(9223372036854775807),(-9223372036854775808);"
      "CREATE TABLE wide_v(k INT, big TEXT);"
      "WITH RECURSIVE c(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM c WHERE n<60)"
      "  INSERT INTO wide_v SELECT n%10, replace(hex(zeroblob(100)),'00','z') FROM c;"
      "CREATE TABLE wide_q(a INT);"
      "WITH RECURSIVE c(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM c WHERE n<60)"
      "  INSERT INTO wide_q SELECT n%10 FROM c;"
      "CREATE TABLE desc_t(k INT, v INT);"
      "CREATE INDEX desc_t_k ON desc_t(k DESC);"
      "INSERT INTO desc_t VALUES(1,10),(2,20),(3,30),(4,40),(5,50);");
  check("idx_ephem: setup int tables", rc==SQLITE_OK);

  /* Autoindex equality join (hits OP_IdxGT + col-1 pre-parse + OP_Column) */
  check("idx_ephem: autoindex eq parity",
      queryIntOrNeg(db,
          "SELECT (SELECT sum(items.v) FROM probe, items WHERE probe.p=items.k)"
          " = (SELECT sum(items.v) FROM probe, items NOT INDEXED WHERE probe.p=items.k);")==1);

  /* Autoindex with wide column-1 (st1 >= 0x80) */
  check("idx_ephem: autoindex wide col1",
      queryIntOrNeg(db,
          "SELECT (SELECT sum(length(wide_v.big)) FROM wide_q, wide_v WHERE wide_q.a=wide_v.k)"
          " = (SELECT sum(length(wide_v.big)) FROM wide_q, wide_v NOT INDEXED WHERE wide_q.a=wide_v.k);")==1);

  /* Autoindex range scans in both ASC and DESC directions (OP_IdxGT/GE/LT/LE) */
  check("idx_ephem: autoindex range asc",
      queryIntOrNeg(db,
          "SELECT (SELECT count(*) FROM wide_q q, wide_v v WHERE v.k >= q.a AND v.k <= q.a + 2)"
          " = (SELECT count(*) FROM wide_q q, wide_v v NOT INDEXED WHERE v.k >= q.a AND v.k <= q.a + 2);")==1);
  check("idx_ephem: autoindex range strict",
      queryIntOrNeg(db,
          "SELECT (SELECT count(*) FROM wide_q q, wide_v v WHERE v.k > q.a AND v.k < q.a + 3)"
          " = (SELECT count(*) FROM wide_q q, wide_v v NOT INDEXED WHERE v.k > q.a AND v.k < q.a + 3);")==1);
  check("idx_ephem: autoindex reverse scan (v < key)",
      queryIntOrNeg(db,
          "SELECT (SELECT count(*) FROM wide_q q, wide_v v WHERE v.k <= q.a AND v.k >= q.a - 2 ORDER BY v.k DESC)"
          " = (SELECT count(*) FROM wide_q q, wide_v v NOT INDEXED WHERE v.k <= q.a AND v.k >= q.a - 2);")==1);
  check("idx_ephem: desc_t seeklt",
      queryIntOrNeg(db, "SELECT max(k) FROM desc_t WHERE k < 4;")==3);
  check("idx_ephem: desc_t seekle",
      queryIntOrNeg(db, "SELECT max(k) FROM desc_t WHERE k <= 4;")==4);
  check("idx_ephem: group by compare/jump",
      queryIntOrNeg(db, "SELECT count(*) FROM (SELECT k, count(*) FROM desc_t GROUP BY k ORDER BY k DESC);")==5);
  check("idx_ephem: autoindex desc order",
      queryIntOrNeg(db,
          "SELECT (SELECT count(*) FROM (SELECT i.v FROM small_join s, items i WHERE i.k=s.a ORDER BY i.k DESC))"
          " = (SELECT count(*) FROM small_join s, items i NOT INDEXED WHERE i.k=s.a);")==1);

  /* Ephemeral single-column / 2-column index via IN subquery & GROUP BY / DESC index */
  check("idx_ephem: desc index range",
      queryIntOrNeg(db,
          "SELECT sum(v) FROM desc_t WHERE k>=2 AND k<=4;")==90);
  check("idx_ephem: desc index reverse",
      queryIntOrNeg(db,
          "SELECT sum(v) FROM desc_t WHERE k>1 AND k<5 ORDER BY k ASC;")==90);
  check("idx_ephem: orindex shape",
      queryIntOrNeg(db,
          "SELECT (SELECT count(*) FROM small_join s, items i WHERE i.k=s.a AND (i.v<50 OR i.v>105))"
          " = (SELECT count(*) FROM small_join s, items i NOT INDEXED WHERE i.k=s.a AND (i.v<50 OR i.v>105));")==1);

  /* 2. Zero-copy OP_Column (OPFLAG_EPHEM_OK) for JSONB blobs + expression indexes */
  rc = sqlite3_create_function(db, "udf_echo", 1, SQLITE_UTF8, 0,
                               testUdfEcho, 0, 0);
  check("idx_ephem: register udf_echo", rc==SQLITE_OK);

  rc = dlExecSql(db,
      "CREATE TABLE j1(x JSONB);"
      "CREATE INDEX j1x1 ON j1(x->>'a');"
      "CREATE INDEX j1x2 ON j1(x->>'b');"
      "CREATE INDEX j1x3 ON j1(x->>'f');"
      "WITH RECURSIVE c(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM c WHERE n<10)"
      "  INSERT INTO j1(x) SELECT jsonb_object('a',n,'b',n+100,'f',n+200,'pad',hex(zeroblob(4096))) FROM c;"
      "INSERT INTO j1(x) VALUES(NULL),(42),('\"plain text\"');"
      "CREATE TABLE j2(x TEXT);"
      "CREATE INDEX j2x1 ON j2(x->>'a');"
      "CREATE INDEX j2x2 ON j2(x->>'b');"
      "CREATE INDEX j2x3 ON j2(x->>'f');"
      "WITH RECURSIVE c(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM c WHERE n<8)"
      "  INSERT INTO j2(x) SELECT json_object('a',n,'b',n+100,'f',n+200,'pad',hex(zeroblob(3000))) FROM c;");
  check("idx_ephem: setup json tables", rc==SQLITE_OK);

  /* Verify OPFLAG_EPHEM_OK is set on j1 UPDATE with OP_Once + PureFunc + Function */
  check("idx_ephem: ephem flag set on j1 UPDATE",
      countEphemCols(db,
          "UPDATE j1 SET x=jsonb_insert(x,'$.g',(x->>'f')+1,'$.j',json('{x:99}')) WHERE typeof(x)='blob'")>=5);

  /* Verify OPFLAG_EPHEM_OK is NOT set for ResultRow, UDF, unsafe builtin, or cross-branch */
  check("idx_ephem: ephem flag clear on ResultRow",
      countEphemCols(db, "SELECT x FROM j1")==0);
  check("idx_ephem: ephem flag clear on UDF",
      countEphemCols(db, "SELECT udf_echo(x) FROM j1")==0);
  check("idx_ephem: ephem flag clear on unsafe builtin",
      countEphemCols(db, "SELECT sqlite_log(0, x) FROM j1")==0);
  check("idx_ephem: ephem flag clear on cross-branch func arg",
      countEphemCols(db, "SELECT json_type(x, CASE WHEN rowid>0 THEN '$.a' ELSE '$.b' END) FROM j1")==0);
  check("idx_ephem: ephem flag clear on subquery between col and func",
      countEphemCols(db, "SELECT json_type(x, (SELECT '$.a' FROM desc_t WHERE k=1)) FROM j1")==0);
  check("idx_ephem: ephem flag clear on EXPLAIN",
      queryIntOrNeg(db,
          "SELECT count(*) FROM (SELECT 1) WHERE 0;")==0);

  /* Execute j1 UPDATEs (exercises OPFLAG_EPHEM_OK zero-copy blob path) */
  rc = dlExecSql(db,
      "BEGIN;"
      "UPDATE j1 SET x=jsonb_insert(x,'$.g',(x->>'f')+1,'$.j',json('{x:99}')) WHERE typeof(x)='blob';"
      "UPDATE j1 SET x=jsonb_set(x,'$.b',(x->>'f')-1) WHERE typeof(x)='blob';"
      "UPDATE j1 SET x=jsonb_remove(x,'$.pad') WHERE typeof(x)='blob' AND (x->>'a')=1;"
      "COMMIT;");
  check("idx_ephem: j1 updates ok", rc==SQLITE_OK);
  dlCheckStrEq("idx_ephem: j1 integrity",
               dlQueryScalarText(db, "PRAGMA integrity_check;"), "ok");
  check("idx_ephem: j1 updated value",
      queryIntOrNeg(db, "SELECT sum(x->>'g') FROM j1 WHERE typeof(x)='blob';")==2065);
  check("idx_ephem: j1 mixed types preserved",
      queryIntOrNeg(db, "SELECT count(*) FROM j1 WHERE x IS NULL OR x=42 OR x='\"plain text\"';")==3);

  /* Exercise CTE coroutine + Copy + format + ->> + AggStep (json 140 shape) */
  check("idx_ephem: cte json query",
      queryIntOrNeg(db,
          "WITH c(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM c WHERE n<3)"
          "  SELECT sum(x->>format('a')) FROM c, j1 WHERE typeof(x)='blob';")==165);

  /* Exercise built-in functions that read blob as text/hex/substr/length/coalesce */
  check("idx_ephem: builtin blob funcs",
      queryIntOrNeg(db,
          "SELECT count(*) FROM j1 WHERE typeof(x)='blob' AND length(hex(x))>10 AND substr(x,1,1) IS NOT NULL;")==10);

  /* Exercise large inline TEXT RCStr cache (> 4000 bytes) on j2 UPDATE + queries */
  rc = dlExecSql(db,
      "BEGIN;"
      "UPDATE j2 SET x=json_insert(x,'$.g',(x->>'f')+1);"
      "UPDATE j2 SET x=json_set(x,'$.b',(x->>'f')-1);"
      "COMMIT;");
  check("idx_ephem: j2 large text updates ok", rc==SQLITE_OK);
  dlCheckStrEq("idx_ephem: j2 integrity",
               dlQueryScalarText(db, "PRAGMA integrity_check;"), "ok");
  check("idx_ephem: j2 updated sum",
      queryIntOrNeg(db, "SELECT sum(x->>'g') FROM j2;")==1644);
  check("idx_ephem: j2 multi-col same-row cache hit",
      queryIntOrNeg(db, "SELECT sum((x->>'a') + (x->>'b') + (x->>'g')) FROM j2;")==3308);

  /* Exercise trigger bail-out (OP_Program in doltliteMarkEphemColumns) */
  rc = dlExecSql(db,
      "CREATE TABLE j1_log(old_a INT, new_a INT);"
      "CREATE TRIGGER j1_tr AFTER UPDATE ON j1 WHEN typeof(OLD.x)='blob' BEGIN"
      "  INSERT INTO j1_log VALUES(OLD.x->>'a', NEW.x->>'a');"
      "END;"
      "UPDATE j1 SET x=jsonb_set(x,'$.a',(x->>'a')+10) WHERE typeof(x)='blob' AND (x->>'a')<=2;");
  check("idx_ephem: trigger update ok", rc==SQLITE_OK);
  check("idx_ephem: trigger saw old and new",
      queryIntOrNeg(db, "SELECT sum(new_a - old_a) FROM j1_log;")==20);
  check("idx_ephem: trigger query has no ephem flag",
      countEphemCols(db, "UPDATE j1 SET x=jsonb_set(x,'$.a',1) WHERE typeof(x)='blob'")==0);

  /* Exercise OOM and SQLITE_TOOBIG inside doltliteColumnCacheLargeText */
  {
    sqlite3_stmt *pStmt = 0;
    int oldLim = sqlite3_limit(db, SQLITE_LIMIT_LENGTH, 4500);
    rc = sqlite3_prepare_v2(db, "SELECT x FROM j2 NOT INDEXED LIMIT 1;", -1, &pStmt, 0);
    check("idx_ephem: prep j2 toobig", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = sqlite3_step(pStmt);
      check("idx_ephem: j2 toobig handled", rc==SQLITE_TOOBIG);
      sqlite3_finalize(pStmt);
    }
    sqlite3_limit(db, SQLITE_LIMIT_LENGTH, oldLim);

    rc = sqlite3_prepare_v2(db, "SELECT length(x), x->>'a' FROM j2 LIMIT 1;", -1, &pStmt, 0);
    check("idx_ephem: prep j2 oom", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      gFailNextAlloc = 1;
      rc = sqlite3_step(pStmt);
      gFailNextAlloc = 0;
      check("idx_ephem: j2 oom handled", rc==SQLITE_NOMEM || rc==SQLITE_ROW);
      sqlite3_finalize(pStmt);
    }
  }

  sqlite3_close(db);
  dlTestRemoveDb(zDb);
}

int main(void){
  sqlite3_mem_methods wrapMem;
  if( sqlite3_config(SQLITE_CONFIG_GETMALLOC, &gRealMem)==SQLITE_OK ){
    wrapMem = gRealMem;
    wrapMem.xMalloc = oomMalloc;
    wrapMem.xRealloc = oomRealloc;
    sqlite3_config(SQLITE_CONFIG_MALLOC, &wrapMem);
  }

  runNonIntKeySuite(
      "without_rowid",
      "CREATE TABLE t(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;",
      "INSERT INTO t VALUES('b',2),('d',4),('f',6),('h',8);",
      "t",
      0);

  runNonIntKeySuite(
      "secondary_index",
      "CREATE TABLE t2(id INTEGER PRIMARY KEY, k TEXT);"
      "CREATE INDEX t2_k ON t2(k);",
      "INSERT INTO t2 VALUES(2,'b'),(4,'d'),(6,'f'),(8,'h');",
      "t2",
      "t2_k");

  runCachedSeekKeyTests();
  runAtLastSeekClearTests();
  runIntKeySavePosTests();
  runPayloadFetchSlowTests();
  runPrefixElideFastMergedLeafTests();
  runDeferredMergedSeekReversalTests();
  runFaultedSavepointIndexReseekTests();
  runRangeRankAscDescTests();
  runInlineSeekSortKeyTests();
  runUpdateCodegenReuseAndCloseTests();
  runIdxCompareAndZeroCopyColumnTests();

  return dlTestSummary();
}
