#include "sqlite3.h"
#include "doltlite_merge_int.h"
#include "prolly_mutate.h"
#include "lib/c_test_common.h"

static void test_build_record_overflow(void){
  DoltliteSerialValue aWrap[8];
  DoltliteSerialValue v;
  DoltliteSerialValue aValid[5];
  DoltliteRecordInfo info = {0};
  u8 *pRec;
  int nOut;
  int i;

  memset(aWrap, 0, sizeof(aWrap));
  for(i=0; i<4; i++){
    aWrap[i].eType = SQLITE_BLOB;
    aWrap[i].p = 0;
    aWrap[i].n = 600000000;
  }
  nOut = 12345;
  pRec = doltliteBuildRecord(aWrap, 4, &nOut);
  check("build_record_rejects_sum_overflow_4x600m", pRec==0 && nOut==0);
  sqlite3_free(pRec);

  for(i=0; i<8; i++){
    aWrap[i].eType = SQLITE_BLOB;
    aWrap[i].p = 0;
    aWrap[i].n = 0x20000000;
  }
  nOut = 12345;
  pRec = doltliteBuildRecord(aWrap, 8, &nOut);
  check("build_record_rejects_sum_wrap_to_small_pos", pRec==0 && nOut==0);
  sqlite3_free(pRec);

  memset(&v, 0, sizeof(v));
  v.eType = SQLITE_TEXT;
  v.p = 0;
  v.n = 0x40000000;
  nOut = 12345;
  pRec = doltliteBuildRecord(&v, 1, &nOut);
  check("build_record_rejects_text_serial_type_overflow", pRec==0 && nOut==0);
  sqlite3_free(pRec);

  v.eType = SQLITE_BLOB;
  v.n = 0x40000000;
  nOut = 12345;
  pRec = doltliteBuildRecord(&v, 1, &nOut);
  check("build_record_rejects_blob_serial_type_overflow", pRec==0 && nOut==0);
  sqlite3_free(pRec);

  v.eType = SQLITE_TEXT;
  v.n = 1073741818;
  nOut = 12345;
  pRec = doltliteBuildRecord(&v, 1, &nOut);
  check("build_record_rejects_text_serial_type_boundary", pRec==0 && nOut==0);
  sqlite3_free(pRec);

  v.eType = SQLITE_BLOB;
  v.n = 1073741818;
  nOut = 12345;
  pRec = doltliteBuildRecord(&v, 1, &nOut);
  check("build_record_rejects_blob_serial_type_boundary", pRec==0 && nOut==0);
  sqlite3_free(pRec);

  v.eType = SQLITE_TEXT;
  v.n = -1;
  nOut = 12345;
  pRec = doltliteBuildRecord(&v, 1, &nOut);
  check("build_record_rejects_negative_len", pRec==0 && nOut==0);
  sqlite3_free(pRec);

  memset(aValid, 0, sizeof(aValid));
  aValid[0].eType = SQLITE_NULL;
  aValid[1].eType = SQLITE_INTEGER;
  aValid[1].i = 42;
  aValid[2].eType = SQLITE_FLOAT;
  aValid[2].r = 3.5;
  aValid[3].eType = SQLITE_TEXT;
  aValid[3].p = "hello";
  aValid[3].n = 5;
  aValid[4].eType = SQLITE_BLOB;
  aValid[4].p = "\x01\x02\x03";
  aValid[4].n = 3;
  nOut = 0;
  pRec = doltliteBuildRecord(aValid, 5, &nOut);
  check("build_record_valid_roundtrip",
        pRec!=0 && nOut>0
        && doltliteParseRecordStrict(pRec, nOut, &info)==SQLITE_OK
        && info.nField==5);
  doltliteRecordInfoClear(&info);
  sqlite3_free(pRec);
}

static void test_build_index_entry_wide_header(void){
  static const struct {
    const char *zName;
    int nIdxCol;
    u64 expectedHdrSize;
    int expectedHdrVarintLen;
  } aCases[] = {
    { "index_entry_hdr_1byte_max_127",     125,   127, 1 },
    { "index_entry_hdr_2byte_min_129",     126,   129, 2 },
    { "index_entry_hdr_3byte_over_16383", 16384, 16388, 3 },
  };
  sqlite3 *db = 0;
  KeyInfo *pKeyInfo = 0;
  u8 rowRec[2] = { 0x02, 0x00 }; /* 1-field record: NULL (IPK placeholder) */
  int c;

  check("index_entry_open_memdb", sqlite3_open(":memory:", &db)==SQLITE_OK);
  if( !db ) return;
  sqlite3_mutex_enter(sqlite3_db_mutex(db));
  /* nKeyField < nAllField forces doltliteBuildIndexEntry to store the raw
  ** index record payload in the mutmap so we can inspect its header varint. */
  pKeyInfo = sqlite3KeyInfoAlloc(db, 1, 1);
  check("index_entry_alloc_keyinfo", pKeyInfo!=0);
  if( !pKeyInfo ){
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
    sqlite3_close(db);
    return;
  }

  for(c=0; c<(int)(sizeof(aCases)/sizeof(aCases[0])); c++){
    int nIdxCol = aCases[c].nIdxCol;
    int nOut = nIdxCol + 1;
    i16 *aiColumn = (i16*)calloc((size_t)nIdxCol, sizeof(i16));
    ProllyMutMap mm;
    int rc;
    check(aCases[c].zName, aiColumn!=0);
    if( !aiColumn ) continue;

    prollyMutMapInit(&mm, 0);
    rc = doltliteIndexMutMapRowDelta(
        db, 0, &mm, aiColumn, nIdxCol, pKeyInfo,
        0, 42, 0, 0, 0, 0, rowRec, (int)sizeof(rowRec), 0);
    check(aCases[c].zName, rc==SQLITE_OK && mm.nEntries==1);
    if( rc==SQLITE_OK && mm.nEntries==1 ){
      const u8 *pVal = mm.aEntries[0].pVal;
      int nVal = mm.aEntries[0].nVal;
      u64 hdrSize = 0;
      int nVar = 0;
      int ok = (pVal!=0 && nVal==(int)(aCases[c].expectedHdrSize + (u64)nOut));
      if( ok ){
        nVar = dlReadVarint(pVal, pVal + nVal, &hdrSize);
        ok = (nVar==aCases[c].expectedHdrVarintLen
              && hdrSize==aCases[c].expectedHdrSize);
      }
      if( ok ){
        int j;
        for(j=0; j<nOut; j++){
          if( pVal[nVar + j]!=1 || pVal[(int)hdrSize + j]!=42 ){
            ok = 0;
            break;
          }
        }
      }
      check(aCases[c].zName, ok);
    }
    prollyMutMapFree(&mm);
    free(aiColumn);
  }

  sqlite3KeyInfoUnref(pKeyInfo);
  sqlite3_mutex_leave(sqlite3_db_mutex(db));
  sqlite3_close(db);
}

static void test_record_int_field_signed(void){
  static const struct {
    const char *zName;
    i64 val;
    int expectedType;
  } aCases[] = {
    { "int_field_zero",             0,                        8 },
    { "int_field_one",              1,                        9 },
    { "int_field_neg_1",            -1,                       1 },
    { "int_field_neg_128",          -128,                     1 },
    { "int_field_pos_127",          127,                      1 },
    { "int_field_neg_129",          -129,                     2 },
    { "int_field_neg_32768",        -32768,                   2 },
    { "int_field_pos_32767",        32767,                    2 },
    { "int_field_neg_32769",        -32769,                   3 },
    { "int_field_neg_8388608",      -8388608,                 3 },
    { "int_field_pos_8388607",      8388607,                  3 },
    { "int_field_neg_8388609",      -8388609,                 4 },
    { "int_field_neg_2147483648",   -2147483648LL,            4 },
    { "int_field_pos_2147483647",   2147483647LL,             4 },
    { "int_field_neg_2147483649",   -2147483649LL,            5 },
    { "int_field_neg_6byte_min",    -140737488355328LL,       5 },
    { "int_field_pos_6byte_max",    140737488355327LL,        5 },
    { "int_field_neg_6byte_under",  -140737488355329LL,       6 },
    { "int_field_int64_min",        (-9223372036854775807LL - 1), 6 },
    { "int_field_int64_max",        9223372036854775807LL,    6 },
  };
  int i;

  for(i=0; i<(int)(sizeof(aCases)/sizeof(aCases[0])); i++){
    DoltliteSerialValue sv;
    DoltliteRecordInfo info = {0};
    u8 *pRec;
    int nRec = 0;
    i64 got;

    memset(&sv, 0, sizeof(sv));
    sv.eType = SQLITE_INTEGER;
    sv.i = aCases[i].val;
    pRec = doltliteBuildRecord(&sv, 1, &nRec);
    check(aCases[i].zName,
          pRec!=0 && nRec>0
          && doltliteParseRecordStrict(pRec, nRec, &info)==SQLITE_OK
          && info.nField==1
          && info.aType[0]==aCases[i].expectedType);
    if( pRec && info.nField==1 ){
      got = dlRecordIntField(pRec, nRec, &info, 0);
      check(aCases[i].zName, got==aCases[i].val);
    }
    doltliteRecordInfoClear(&info);
    sqlite3_free(pRec);
  }
}

static int build_master_tree_with_record(
  ChunkStore *cs,
  ProllyCache *pCache,
  const u8 *pRec,
  int nRec,
  ProllyHash *pRootOut
){
  ProllyMutMap mm;
  ProllyMutator mut;
  int rc;

  memset(pRootOut, 0, sizeof(*pRootOut));
  rc = prollyMutMapInit(&mm, 1);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapInsert(&mm, 0, 0, 1, pRec, nRec);
  if( rc==SQLITE_OK ){
    memset(&mut, 0, sizeof(mut));
    mut.pStore = cs;
    mut.pCache = pCache;
    mut.pEdits = &mm;
    mut.flags = PROLLY_NODE_INTKEY;
    rc = prollyMutateFlush(&mut);
    if( rc==SQLITE_OK ) *pRootOut = mut.newRoot;
  }
  prollyMutMapFree(&mm);
  return rc;
}

static void test_schema_loader_wide_record_no_leak(void){
  sqlite3 *db = 0;
  ChunkStore *cs;
  ProllyCache *pCache;
  DoltliteSerialValue aVals[40];
  u8 *pValidWide = 0;
  u8 *pCorruptWide = 0;
  int nValidWide = 0;
  int nCorruptWide = 0;
  ProllyHash validMasterRoot, corruptMasterRoot, catHash;
  SchemaEntry entry;
  SchemaEntry *aEntries = 0;
  int nEntries = 0;
  int found = 0;
  sqlite3_int64 memBefore, memAfter;
  struct TableEntry master;
  u8 *pCatData = 0;
  int nCatData = 0;
  int i, rc;

  check("schema_loader_open_memdb", sqlite3_open(":memory:", &db)==SQLITE_OK);
  if( !db ) return;
  sqlite3_mutex_enter(sqlite3_db_mutex(db));
  cs = doltliteGetChunkStore(db);
  pCache = doltliteGetCache(db);
  check("schema_loader_has_store_and_cache", cs!=0 && pCache!=0);
  if( !cs || !pCache ){
    sqlite3_mutex_leave(sqlite3_db_mutex(db));
    sqlite3_close(db);
    return;
  }

  memset(aVals, 0, sizeof(aVals));
  aVals[0].eType = SQLITE_TEXT;
  aVals[0].p = "table";
  aVals[0].n = 5;
  aVals[1].eType = SQLITE_TEXT;
  aVals[1].p = "t1";
  aVals[1].n = 2;
  aVals[2].eType = SQLITE_TEXT;
  aVals[2].p = "t1";
  aVals[2].n = 2;
  aVals[3].eType = SQLITE_INTEGER;
  aVals[3].i = 2;
  aVals[4].eType = SQLITE_TEXT;
  aVals[4].p = "CREATE TABLE t1(a INT)";
  aVals[4].n = 22;
  for(i=5; i<40; i++){
    aVals[i].eType = SQLITE_INTEGER;
    aVals[i].i = 0;
  }
  pValidWide = doltliteBuildRecord(aVals, 40, &nValidWide);
  check("schema_loader_build_valid_wide", pValidWide!=0 && nValidWide>0);

  aVals[2].eType = SQLITE_INTEGER;
  aVals[2].i = 123;
  pCorruptWide = doltliteBuildRecord(aVals, 40, &nCorruptWide);
  check("schema_loader_build_corrupt_wide", pCorruptWide!=0 && nCorruptWide>0);

  if( pValidWide && pCorruptWide ){
    rc = build_master_tree_with_record(cs, pCache, pValidWide, nValidWide,
                                       &validMasterRoot);
    check("schema_loader_build_valid_tree", rc==SQLITE_OK);

    rc = build_master_tree_with_record(cs, pCache, pCorruptWide, nCorruptWide,
                                       &corruptMasterRoot);
    check("schema_loader_build_corrupt_tree", rc==SQLITE_OK);

    /* Warm cache once, then assert 0 leaked bytes on break early-exit path. */
    memset(&entry, 0, sizeof(entry));
    rc = loadSchemaEntryFromMaster(cs, pCache, &validMasterRoot,
                                   PROLLY_NODE_INTKEY, "t1", &entry, &found);
    check("schema_entry_wide_break_warmup", rc==SQLITE_OK && found==1);
    clearSchemaEntry(&entry);

    memBefore = sqlite3_memory_used();
    rc = loadSchemaEntryFromMaster(cs, pCache, &validMasterRoot,
                                   PROLLY_NODE_INTKEY, "t1", &entry, &found);
    check("schema_entry_wide_break_ok", rc==SQLITE_OK && found==1);
    clearSchemaEntry(&entry);
    memAfter = sqlite3_memory_used();
    check("schema_entry_wide_break_no_leak", memAfter==memBefore);

    /* Warm cache once, then assert 0 leaked bytes on error goto path. */
    rc = loadSchemaEntryFromMaster(cs, pCache, &corruptMasterRoot,
                                   PROLLY_NODE_INTKEY, "t1", &entry, &found);
    check("schema_entry_wide_error_warmup", rc==SQLITE_CORRUPT && found==0);

    memBefore = sqlite3_memory_used();
    rc = loadSchemaEntryFromMaster(cs, pCache, &corruptMasterRoot,
                                   PROLLY_NODE_INTKEY, "t1", &entry, &found);
    check("schema_entry_wide_error_corrupt", rc==SQLITE_CORRUPT && found==0);
    memAfter = sqlite3_memory_used();
    check("schema_entry_wide_error_no_leak", memAfter==memBefore);

    /* Serialize a valid 1-entry catalog, then point master.root at
    ** corruptMasterRoot directly via its catalog entry slot. */
    memset(&master, 0, sizeof(master));
    master.iTable = 1;
    master.flags = PROLLY_NODE_INTKEY;
    memset(&catHash, 0, sizeof(catHash));
    rc = doltliteSerializeCatalogEntries(db, &master, 1, &pCatData, &nCatData);
    if( rc==SQLITE_OK ){
      int nCatTables = 0;
      const u8 *pEntries = 0;
      int patched = 0;
      if( catalogParseHeader(pCatData, nCatData, &nCatTables, &pEntries)
       && nCatTables==1
       && (int)(pEntries - pCatData) + 5 + PROLLY_HASH_SIZE <= nCatData
       && pEntries[0]==1 && pEntries[1]==0 && pEntries[2]==0 && pEntries[3]==0
       && pEntries[4]==PROLLY_NODE_INTKEY ){
        memcpy(pCatData + (pEntries - pCatData) + 5,
               corruptMasterRoot.data, PROLLY_HASH_SIZE);
        patched = 1;
      }
      rc = patched ? chunkStorePutCatalog(cs, pCatData, nCatData, &catHash)
                   : SQLITE_ERROR;
    }
    sqlite3_free(pCatData);
    check("schema_catalog_wide_setup", rc==SQLITE_OK);

    if( rc==SQLITE_OK ){
      rc = loadSchemaFromCatalog(db, cs, pCache, &catHash, &aEntries, &nEntries);
      check("schema_catalog_wide_error_warmup",
            rc==SQLITE_CORRUPT && aEntries==0 && nEntries==0);

      memBefore = sqlite3_memory_used();
      rc = loadSchemaFromCatalog(db, cs, pCache, &catHash, &aEntries, &nEntries);
      check("schema_catalog_wide_error_corrupt",
            rc==SQLITE_CORRUPT && aEntries==0 && nEntries==0);
      memAfter = sqlite3_memory_used();
      check("schema_catalog_wide_error_no_leak", memAfter==memBefore);
    }
  }

  sqlite3_free(pValidWide);
  sqlite3_free(pCorruptWide);
  sqlite3_mutex_leave(sqlite3_db_mutex(db));
  sqlite3_close(db);
}

static void test_swar_record_header_edge_cases(void){
  DoltliteRecordInfo info = {0};
  int pos, stBad, nCols;

  /* Reserved serial types 10 and 11 at every lane of 8-byte and 4-byte SWAR. */
  for(nCols=4; nCols<=12; nCols+=4){
    for(pos=0; pos<nCols; pos++){
      for(stBad=10; stBad<=11; stBad++){
        u8 *pBuf = (u8*)sqlite3_malloc(1 + nCols);
        int rc;
        check("swar_reserved_alloc", pBuf!=0);
        if( !pBuf ) continue;
        pBuf[0] = (u8)(1 + nCols);
        memset(pBuf + 1, 8, (size_t)nCols);
        pBuf[1 + pos] = (u8)stBad;
        rc = doltliteParseRecordStrict(pBuf, 1 + nCols, &info);
        check("swar_rejects_reserved_type",
              rc==SQLITE_CORRUPT && info.nField==0);
        doltliteRecordInfoClear(&info);
        sqlite3_free(pBuf);
      }
    }
  }

  /* Exact-sized heap buffers (zero trailing slop) across all header widths,
  ** mixed 1-byte, 2-byte, 3-byte, and redundant varints, plus truncation. */
  {
    int widths[] = { 1, 3, 4, 5, 7, 8, 9, 12, 15, 16, 31, 32, 33, 40, 72, 96 };
    int w;
    for(w=0; w<(int)(sizeof(widths)/sizeof(widths[0])); w++){
      int nf = widths[w];
      DoltliteSerialValue *aVal = (DoltliteSerialValue*)calloc(
          (size_t)nf, sizeof(DoltliteSerialValue));
      char bigTxt[9000];
      char medTxt[100];
      u8 *pRec = 0;
      int nRec = 0;
      int k, ok = 1;
      memset(bigTxt, 'B', sizeof(bigTxt));
      memset(medTxt, 'M', sizeof(medTxt));
      check("swar_exact_alloc_vals", aVal!=0);
      if( !aVal ) continue;
      for(k=0; k<nf; k++){
        int m = k % 11;
        if( m==0 ){ aVal[k].eType = SQLITE_NULL; }
        else if( m==1 ){ aVal[k].eType = SQLITE_INTEGER; aVal[k].i = 0; }
        else if( m==2 ){ aVal[k].eType = SQLITE_INTEGER; aVal[k].i = 1; }
        else if( m==3 ){ aVal[k].eType = SQLITE_INTEGER; aVal[k].i = -42; }
        else if( m==4 ){ aVal[k].eType = SQLITE_INTEGER; aVal[k].i = 123456; }
        else if( m==5 ){ aVal[k].eType = SQLITE_FLOAT; aVal[k].r = 3.25; }
        else if( m==6 ){ aVal[k].eType = SQLITE_TEXT; aVal[k].p = "short"; aVal[k].n = 5; }
        else if( m==7 ){ aVal[k].eType = SQLITE_BLOB; aVal[k].p = "\xaa\xbb"; aVal[k].n = 2; }
        else if( m==8 ){ aVal[k].eType = SQLITE_TEXT; aVal[k].p = medTxt; aVal[k].n = 90; }
        else if( m==9 && k==nf-1 ){ aVal[k].eType = SQLITE_TEXT; aVal[k].p = bigTxt; aVal[k].n = 8500; }
        else{ aVal[k].eType = SQLITE_INTEGER; aVal[k].i = 1000000000000LL + k; }
      }
      pRec = doltliteBuildRecord(aVal, nf, &nRec);
      check("swar_build_mixed", pRec!=0 && nRec>0);
      if( pRec ){
        /* Copy into an exact-sized buffer so ASan catches any 1-byte overread. */
        u8 *pExact = (u8*)sqlite3_malloc(nRec);
        check("swar_exact_buf", pExact!=0);
        if( pExact ){
          int rc;
          memcpy(pExact, pRec, (size_t)nRec);
          rc = doltliteParseRecordStrict(pExact, nRec, &info);
          if( rc!=SQLITE_OK || info.nField!=nf ){
            ok = 0;
          }else{
            for(k=0; k<nf; k++){
              DoltliteSerialValue got;
              if( doltliteSerialValueFromField(pExact, nRec, &info, k, &got)!=SQLITE_OK
               || !doltliteSerialValuesEqual(&aVal[k], &got) ){
                ok = 0;
                break;
              }
            }
          }
          check("swar_exact_parse_roundtrip", ok);
          doltliteRecordInfoClear(&info);

          if( nRec>1 ){
            u8 *pTrunc = (u8*)sqlite3_malloc(nRec - 1);
            if( pTrunc ){
              memcpy(pTrunc, pRec, (size_t)(nRec - 1));
              check("swar_rejects_truncated",
                    doltliteParseRecordStrict(pTrunc, nRec - 1, &info)==SQLITE_CORRUPT);
              doltliteRecordInfoClear(&info);
              sqlite3_free(pTrunc);
            }
          }
          {
            u8 *pExtra = (u8*)sqlite3_malloc(nRec + 1);
            if( pExtra ){
              memcpy(pExtra, pRec, (size_t)nRec);
              pExtra[nRec] = 0;
              check("swar_rejects_trailing_garbage",
                    doltliteParseRecordStrict(pExtra, nRec + 1, &info)==SQLITE_CORRUPT);
              doltliteRecordInfoClear(&info);
              sqlite3_free(pExtra);
            }
          }
          sqlite3_free(pExact);
        }
        sqlite3_free(pRec);
      }
      free(aVal);
    }
  }

  /* Redundant 2-byte varint 0x80 0x01 (serial type 1 = 1-byte int) inside header. */
  {
    u8 rec[13] = { 12, 8, 8, 8, 8, 8, 8, 8, 8, 0x80, 0x01, 8, 0x2a };
    int rc = doltliteParseRecordStrict(rec, (int)sizeof(rec), &info);
    check("swar_redundant_varint",
          rc==SQLITE_OK && info.nField==10
          && info.aType[8]==1 && info.aOffset[8]==12
          && dlRecordIntField(rec, (int)sizeof(rec), &info, 8)==42);
    doltliteRecordInfoClear(&info);
  }

  /* End-to-end SQL OP_Column SWAR + speculative parse-ahead + ADD COLUMN + dolt_diff
  ** on an 80-column table (>64 columns) with mixed 1B/2B/3B varint serial types. */
  {
    sqlite3 *db = 0;
    sqlite3_stmt *stmt = 0;
    char zSql[8192];
    int nSql = 0;
    int k, rc;

    check("swar_sql_open", sqlite3_open(":memory:", &db)==SQLITE_OK);
    if( db ){
      nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql,
                       "CREATE TABLE w80(id INTEGER PRIMARY KEY");
      for(k=1; k<80; k++){
        nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql,
                         ", c%d", k);
      }
      nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql, ");");
      check("swar_sql_create_w80",
            sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK);

      nSql = 0;
      nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql,
                       "INSERT INTO w80 VALUES(1");
      for(k=1; k<80; k++){
        if( k==10 || k==45 ){
          nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql,
                           ", zeroblob(100)");
        }else if( k==30 ){
          nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql,
                           ", printf('%%09000d', %d)", k);
        }else if( k%13==0 ){
          nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql, ", NULL");
        }else if( k%7==0 ){
          nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql, ", %d.5", k);
        }else{
          nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql, ", %d", k * 10);
        }
      }
      nSql += snprintf(zSql+nSql, sizeof(zSql)-(size_t)nSql, ");");
      check("swar_sql_insert_w80",
            sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK);

      check("swar_sql_commit_1",
            sqlite3_exec(db, "SELECT dolt_commit('-A','-m','c1');", 0, 0, 0)==SQLITE_OK);
      check("swar_sql_update_w80",
            sqlite3_exec(db, "UPDATE w80 SET c79 = 9999 WHERE id = 1;", 0, 0, 0)==SQLITE_OK);
      check("swar_sql_commit_2",
            sqlite3_exec(db, "SELECT dolt_commit('-A','-m','c2');", 0, 0, 0)==SQLITE_OK);

      /* Late-column read + ascending multi-column read + 2B/3B varint columns. */
      rc = sqlite3_prepare_v2(db,
          "SELECT c1, c5, length(c10), c13, c14, length(c30), length(c45), c65, c76, c78, c79 FROM w80;",
          -1, &stmt, 0);
      check("swar_sql_prep_multi", rc==SQLITE_OK && stmt!=0);
      if( stmt ){
        check("swar_sql_step_multi", sqlite3_step(stmt)==SQLITE_ROW);
        check("swar_sql_multi_vals",
              sqlite3_column_int(stmt, 0)==10
              && sqlite3_column_int(stmt, 1)==50
              && sqlite3_column_int(stmt, 2)==100
              && sqlite3_column_type(stmt, 3)==SQLITE_NULL
              && sqlite3_column_double(stmt, 4)==14.5
              && sqlite3_column_int(stmt, 5)==9000
              && sqlite3_column_int(stmt, 6)==100
              && sqlite3_column_type(stmt, 7)==SQLITE_NULL
              && sqlite3_column_int(stmt, 8)==760
              && sqlite3_column_type(stmt, 9)==SQLITE_NULL
              && sqlite3_column_int(stmt, 10)==9999);
        sqlite3_finalize(stmt);
      }

      /* ALTER TABLE ADD COLUMN: record has fewer fields than cursor nField. */
      check("swar_sql_alter_1",
            sqlite3_exec(db, "ALTER TABLE w80 ADD COLUMN c80 INT DEFAULT 777;", 0, 0, 0)==SQLITE_OK);
      check("swar_sql_alter_2",
            sqlite3_exec(db, "ALTER TABLE w80 ADD COLUMN c81 TEXT;", 0, 0, 0)==SQLITE_OK);
      rc = sqlite3_prepare_v2(db,
          "SELECT c1, c79, c80, c81 FROM w80;", -1, &stmt, 0);
      check("swar_sql_prep_alter", rc==SQLITE_OK && stmt!=0);
      if( stmt ){
        check("swar_sql_step_alter", sqlite3_step(stmt)==SQLITE_ROW);
        check("swar_sql_alter_vals",
              sqlite3_column_int(stmt, 0)==10
              && sqlite3_column_int(stmt, 1)==9999
              && sqlite3_column_int(stmt, 2)==777
              && sqlite3_column_type(stmt, 3)==SQLITE_NULL);
        sqlite3_finalize(stmt);
      }

      /* dolt_diff_w80 exercises doltliteParseRecordStrict on 80-col rows. */
      rc = sqlite3_prepare_v2(db,
          "SELECT from_c79, to_c79, length(to_c30) FROM dolt_diff_w80 "
          "WHERE to_commit!='WORKING' AND diff_type='modified';",
          -1, &stmt, 0);
      check("swar_sql_prep_diff", rc==SQLITE_OK && stmt!=0);
      if( stmt ){
        check("swar_sql_step_diff", sqlite3_step(stmt)==SQLITE_ROW);
        check("swar_sql_diff_vals",
              sqlite3_column_int(stmt, 0)==790
              && sqlite3_column_int(stmt, 1)==9999
              && sqlite3_column_int(stmt, 2)==9000);
        sqlite3_finalize(stmt);
      }

      sqlite3_close(db);
    }
  }
}

int main(void){
  DoltliteRecordInfo info = {0};
  u8 rec[512];
  int i, n, rc;

  sqlite3_initialize();

  check("record_info_fits_small_stack", sizeof(DoltliteRecordInfo) < 1024);
  check("record_info_not_max_column_arrays",
        sizeof(DoltliteRecordInfo) < (size_t)SQLITE_MAX_COLUMN);

  n = 1;
  rec[0] = 1;
  for(i=0; i<40; i++){
    rec[n++] = 8;
  }
  rec[0] = (u8)n;
  rc = doltliteParseRecordStrict(rec, n, &info);
  check("record_info_grows_past_inline",
        rc==SQLITE_OK && info.nField==40
        && info.aType!=info.aTypeSpace);
  doltliteRecordInfoClear(&info);
  check("record_info_clear_returns_to_inline",
        info.aType==info.aTypeSpace);

  test_build_record_overflow();
  test_build_index_entry_wide_header();
  test_record_int_field_signed();
  test_schema_loader_wide_record_no_leak();
  test_swar_record_header_edge_cases();

  return dlTestSummary();
}
