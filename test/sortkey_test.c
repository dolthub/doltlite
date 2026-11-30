#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "sortkey.h"
#include "vdbeInt.h"

static int nPass = 0;
static int nFail = 0;

static sqlite3_mem_methods gRealMem;
static int gOomFailNext = 0;
static int gOomTriggered = 0;

static void *oomMalloc(int n){
  if( gOomFailNext ){
    gOomTriggered = 1;
    return 0;
  }
  return gRealMem.xMalloc(n);
}

static void oomFree(void *p){
  if( p==0 ) return;
  gRealMem.xFree(p);
}

static void *oomRealloc(void *p, int n){
  if( gOomFailNext ){
    gOomTriggered = 1;
    return 0;
  }
  return gRealMem.xRealloc(p, n);
}

static int oomSize(void *p){ return gRealMem.xSize(p); }
static int oomRoundup(int n){ return gRealMem.xRoundup(n); }
static int oomInit(void *p){ return gRealMem.xInit ? gRealMem.xInit(p) : SQLITE_OK; }
static void oomShutdown(void *p){ if( gRealMem.xShutdown ) gRealMem.xShutdown(p); }

static sqlite3_mem_methods gOomMem = {
  oomMalloc, oomFree, oomRealloc, oomSize, oomRoundup, oomInit, oomShutdown, 0
};

static void check(const char *zName, int ok){
  if( ok ){
    nPass++;
  }else{
    nFail++;
    fprintf(stderr, "FAIL: %s\n", zName);
  }
}

static KeyInfo *allocKeyInfo(int nField, const u8 *aFlags){
  KeyInfo *p = (KeyInfo*)sqlite3_malloc64(SZ_KEYINFO(nField) + (size_t)nField);
  if( !p ) return 0;
  memset(p, 0, SZ_KEYINFO(nField) + (size_t)nField);
  p->nRef = 1;
  p->enc = SQLITE_UTF8;
  p->nKeyField = (u16)nField;
  p->nAllField = (u16)nField;
  p->aSortFlags = (u8*)p + SZ_KEYINFO(nField);
  if( aFlags ) memcpy(p->aSortFlags, aFlags, (size_t)nField);
  return p;
}

static void checkCorruptAsc(const char *zName, const u8 *pKey, int nKey){
  u8 *pOut = 0;
  int nAlloc = 0;
  int nOut = -1;
  int rc = recordFromSortKeyBuffer(pKey, nKey, &pOut, &nAlloc, &nOut);
  check(zName, rc==SQLITE_CORRUPT);
  sqlite3_free(pOut);
}

static void checkCorruptColl(
  const char *zName,
  const u8 *pKey,
  int nKey,
  const KeyInfo *pKeyInfo
){
  u8 *pOut = 0;
  int nAlloc = 0;
  int nOut = -1;
  int rc = recordFromSortKeyBufferColl(pKey, nKey, pKeyInfo, &pOut, &nAlloc, &nOut);
  check(zName, rc==SQLITE_CORRUPT);
  sqlite3_free(pOut);
}

static void checkRoundTrip(
  const char *zName,
  const u8 *pRec,
  int nRec,
  const KeyInfo *pKeyInfo
){
  u8 *pKey = 0;
  int nKey = 0;
  u8 *pOut = 0;
  int nAlloc = 0;
  int nOut = 0;
  int rc;

  rc = sortKeyFromRecordPrefixColl(pRec, nRec, 0, pKeyInfo, &pKey, &nKey);
  if( rc!=SQLITE_OK ){
    check(zName, 0);
    sqlite3_free(pKey);
    return;
  }
  if( pKeyInfo ){
    rc = recordFromSortKeyBufferColl(pKey, nKey, pKeyInfo, &pOut, &nAlloc, &nOut);
  }else{
    rc = recordFromSortKeyBuffer(pKey, nKey, &pOut, &nAlloc, &nOut);
  }
  check(zName, rc==SQLITE_OK && nOut==nRec && memcmp(pOut, pRec, (size_t)nRec)==0);
  sqlite3_free(pKey);
  sqlite3_free(pOut);
}

static void testUnterminatedAsc(void){
  static const u8 aTextTagOnly[] = { SORTKEY_TEXT };
  static const u8 aBlobTagOnly[] = { SORTKEY_BLOB };
  static const u8 aTextMid[] = { SORTKEY_TEXT, 'a', 'b' };
  static const u8 aBlobMid[] = { SORTKEY_BLOB, 0x11, 0x22 };
  static const u8 aTextSingleZero[] = { SORTKEY_TEXT, 'a', 0x00 };
  static const u8 aBlobSingleZero[] = { SORTKEY_BLOB, 0x11, 0x00 };
  static const u8 aTextAfterEsc[] = { SORTKEY_TEXT, 'a', 0x00, 0x01 };
  static const u8 aBlobAfterEsc[] = { SORTKEY_BLOB, 0x11, 0x00, 0x01 };
  static const u8 aTextBadEsc[] = { SORTKEY_TEXT, 'a', 0x00, 0x02, 0x00, 0x00 };
  static const u8 aBlobBadEsc[] = { SORTKEY_BLOB, 0x11, 0x00, 0x02, 0x00, 0x00 };

  checkCorruptAsc("asc_text_tag_only", aTextTagOnly, sizeof(aTextTagOnly));
  checkCorruptAsc("asc_blob_tag_only", aBlobTagOnly, sizeof(aBlobTagOnly));
  checkCorruptAsc("asc_text_mid_payload", aTextMid, sizeof(aTextMid));
  checkCorruptAsc("asc_blob_mid_payload", aBlobMid, sizeof(aBlobMid));
  checkCorruptAsc("asc_text_single_zero", aTextSingleZero, sizeof(aTextSingleZero));
  checkCorruptAsc("asc_blob_single_zero", aBlobSingleZero, sizeof(aBlobSingleZero));
  checkCorruptAsc("asc_text_after_escape", aTextAfterEsc, sizeof(aTextAfterEsc));
  checkCorruptAsc("asc_blob_after_escape", aBlobAfterEsc, sizeof(aBlobAfterEsc));
  checkCorruptAsc("asc_text_bad_escape", aTextBadEsc, sizeof(aTextBadEsc));
  checkCorruptAsc("asc_blob_bad_escape", aBlobBadEsc, sizeof(aBlobBadEsc));
}

static void testUnterminatedNumericFastPath(void){
  u8 aNum[18];
  int nNum = 0;
  u8 aBuf[32];

  check("encode_int64_42", sortKeyFromInt64(42, aNum, &nNum)==SQLITE_OK && nNum==9);

  /* NUM + BLOB + 2 bytes (12 bytes total, hits recordFromNumericSmallBlobSortKeyBuffer) */
  memcpy(aBuf, aNum, 9);
  aBuf[9] = SORTKEY_BLOB;
  aBuf[10] = 'a';
  aBuf[11] = 'b';
  checkCorruptAsc("num_small_blob_mid_payload", aBuf, 12);

  /* NUM + BLOB + payload + single 0x00 */
  aBuf[10] = 'a';
  aBuf[11] = 0x00;
  checkCorruptAsc("num_small_blob_single_zero", aBuf, 12);

  /* NUM + BLOB + payload + escaped NUL (0x00 0x01) at EOF */
  aBuf[10] = 'a';
  aBuf[11] = 0x00;
  aBuf[12] = 0x01;
  checkCorruptAsc("num_small_blob_after_escape", aBuf, 13);

  /* NUM + BLOB + bad escape */
  aBuf[10] = 'a';
  aBuf[11] = 0x00;
  aBuf[12] = 0x02;
  aBuf[13] = 0x00;
  aBuf[14] = 0x00;
  checkCorruptAsc("num_small_blob_bad_escape", aBuf, 15);

  /* NUM + TEXT + 2 bytes (unterminated) */
  aBuf[9] = SORTKEY_TEXT;
  aBuf[10] = 'a';
  aBuf[11] = 'b';
  checkCorruptAsc("num_text_mid_payload", aBuf, 12);

  /* NUM + TEXT + escaped NUL at EOF */
  aBuf[10] = 'a';
  aBuf[11] = 0x00;
  aBuf[12] = 0x01;
  checkCorruptAsc("num_text_after_escape", aBuf, 13);
}

static void testUnterminatedDesc(void){
  u8 aFlagDesc[1] = { KEYINFO_ORDER_DESC };
  u8 aFlagDescAsc[2] = { KEYINFO_ORDER_DESC, 0 };
  u8 aFlagAscDesc[2] = { 0, KEYINFO_ORDER_DESC };
  KeyInfo *pDesc = allocKeyInfo(1, aFlagDesc);
  KeyInfo *pDescAsc = allocKeyInfo(2, aFlagDescAsc);
  KeyInfo *pAscDesc = allocKeyInfo(2, aFlagAscDesc);

  static const u8 aDescTextTagOnly[] = { (u8)~SORTKEY_TEXT };
  static const u8 aDescBlobTagOnly[] = { (u8)~SORTKEY_BLOB };
  static const u8 aDescTextMid[] = { (u8)~SORTKEY_TEXT, (u8)~'a', (u8)~'b' };
  static const u8 aDescBlobMid[] = { (u8)~SORTKEY_BLOB, (u8)~0x11, (u8)~0x22 };
  static const u8 aDescTextSingleFF[] = { (u8)~SORTKEY_TEXT, (u8)~'a', 0xFF };
  static const u8 aDescBlobSingleFF[] = { (u8)~SORTKEY_BLOB, (u8)~0x11, 0xFF };
  static const u8 aDescTextAfterEsc[] = { (u8)~SORTKEY_TEXT, (u8)~'a', 0xFF, 0xFE };
  static const u8 aDescBlobAfterEsc[] = { (u8)~SORTKEY_BLOB, (u8)~0x11, 0xFF, 0xFE };
  static const u8 aDescTextBadEsc[] = { (u8)~SORTKEY_TEXT, (u8)~'a', 0xFF, 0xFD, 0xFF, 0xFF };
  static const u8 aDescBlobBadEsc[] = { (u8)~SORTKEY_BLOB, (u8)~0x11, 0xFF, 0xFD, 0xFF, 0xFF };

  static const u8 aMixedDescNullAscTextTag[] = { (u8)~SORTKEY_NULL, SORTKEY_TEXT };
  static const u8 aMixedDescNullAscTextMid[] = { (u8)~SORTKEY_NULL, SORTKEY_TEXT, 'x', 'y' };
  static const u8 aMixedDescNullAscTextZero[] = { (u8)~SORTKEY_NULL, SORTKEY_TEXT, 'x', 0x00 };
  static const u8 aMixedDescNullAscTextEsc[] = { (u8)~SORTKEY_NULL, SORTKEY_TEXT, 'x', 0x00, 0x01 };

  static const u8 aMixedAscTextDescBlobTag[] = { SORTKEY_TEXT, 'a', 0x00, 0x00, (u8)~SORTKEY_BLOB };
  static const u8 aMixedAscTextDescBlobMid[] = { SORTKEY_TEXT, 'a', 0x00, 0x00, (u8)~SORTKEY_BLOB, (u8)~0x11 };
  static const u8 aMixedAscTextDescBlobFF[] = { SORTKEY_TEXT, 'a', 0x00, 0x00, (u8)~SORTKEY_BLOB, 0xFF };
  static const u8 aMixedAscTextDescBlobEsc[] = { SORTKEY_TEXT, 'a', 0x00, 0x00, (u8)~SORTKEY_BLOB, 0xFF, 0xFE };

  check("alloc_keyinfo", pDesc!=0 && pDescAsc!=0 && pAscDesc!=0);
  if( !pDesc || !pDescAsc || !pAscDesc ){
    sqlite3_free(pDesc);
    sqlite3_free(pDescAsc);
    sqlite3_free(pAscDesc);
    return;
  }

  checkCorruptColl("desc_text_tag_only", aDescTextTagOnly, sizeof(aDescTextTagOnly), pDesc);
  checkCorruptColl("desc_blob_tag_only", aDescBlobTagOnly, sizeof(aDescBlobTagOnly), pDesc);
  checkCorruptColl("desc_text_mid_payload", aDescTextMid, sizeof(aDescTextMid), pDesc);
  checkCorruptColl("desc_blob_mid_payload", aDescBlobMid, sizeof(aDescBlobMid), pDesc);
  checkCorruptColl("desc_text_single_ff", aDescTextSingleFF, sizeof(aDescTextSingleFF), pDesc);
  checkCorruptColl("desc_blob_single_ff", aDescBlobSingleFF, sizeof(aDescBlobSingleFF), pDesc);
  checkCorruptColl("desc_text_after_escape", aDescTextAfterEsc, sizeof(aDescTextAfterEsc), pDesc);
  checkCorruptColl("desc_blob_after_escape", aDescBlobAfterEsc, sizeof(aDescBlobAfterEsc), pDesc);
  checkCorruptColl("desc_text_bad_escape", aDescTextBadEsc, sizeof(aDescTextBadEsc), pDesc);
  checkCorruptColl("desc_blob_bad_escape", aDescBlobBadEsc, sizeof(aDescBlobBadEsc), pDesc);

  checkCorruptColl("mixed_desc_null_asc_text_tag", aMixedDescNullAscTextTag, sizeof(aMixedDescNullAscTextTag), pDescAsc);
  checkCorruptColl("mixed_desc_null_asc_text_mid", aMixedDescNullAscTextMid, sizeof(aMixedDescNullAscTextMid), pDescAsc);
  checkCorruptColl("mixed_desc_null_asc_text_zero", aMixedDescNullAscTextZero, sizeof(aMixedDescNullAscTextZero), pDescAsc);
  checkCorruptColl("mixed_desc_null_asc_text_esc", aMixedDescNullAscTextEsc, sizeof(aMixedDescNullAscTextEsc), pDescAsc);

  checkCorruptColl("mixed_asc_text_desc_blob_tag", aMixedAscTextDescBlobTag, sizeof(aMixedAscTextDescBlobTag), pAscDesc);
  checkCorruptColl("mixed_asc_text_desc_blob_mid", aMixedAscTextDescBlobMid, sizeof(aMixedAscTextDescBlobMid), pAscDesc);
  checkCorruptColl("mixed_asc_text_desc_blob_ff", aMixedAscTextDescBlobFF, sizeof(aMixedAscTextDescBlobFF), pAscDesc);
  checkCorruptColl("mixed_asc_text_desc_blob_esc", aMixedAscTextDescBlobEsc, sizeof(aMixedAscTextDescBlobEsc), pAscDesc);

  sqlite3_free(pDesc);
  sqlite3_free(pDescAsc);
  sqlite3_free(pAscDesc);
}

static void testValidRoundTrips(void){
  u8 aFlagDesc[1] = { KEYINFO_ORDER_DESC };
  u8 aFlagDescAsc[2] = { KEYINFO_ORDER_DESC, 0 };
  u8 aFlagAscDesc[2] = { 0, KEYINFO_ORDER_DESC };
  KeyInfo *pDesc = allocKeyInfo(1, aFlagDesc);
  KeyInfo *pDescAsc = allocKeyInfo(2, aFlagDescAsc);
  KeyInfo *pAscDesc = allocKeyInfo(2, aFlagAscDesc);

  /* Single-field records: [hdrSize=2, serialType, payload...] */
  static const u8 rEmptyText[] = { 2, 13 };
  static const u8 rEmptyBlob[] = { 2, 12 };
  static const u8 rTextHello[] = { 2, 23, 'h', 'e', 'l', 'l', 'o' };
  static const u8 rBlobPlain[] = { 2, 18, 0x01, 0x02, 0x03 };
  static const u8 rTextNul[] = { 2, 19, 'a', 0x00, 'b' };
  static const u8 rTextOnlyNuls[] = { 2, 17, 0x00, 0x00 };
  static const u8 rBlobNul[] = { 2, 18, 0x00, 0x42, 0x00 };

  /* 2-field records: (INT 42, BLOB/TEXT) exercising small-blob and varlen fast paths */
  static const u8 rNumEmptyBlob[] = { 3, 1, 12, 42 };
  static const u8 rNumSmallBlob[] = { 3, 1, 16, 42, 'h', 'i' };
  static const u8 rNumSmallBlobNul[] = { 3, 1, 18, 42, 'a', 0x00, 'b' };
  static const u8 rNumEmptyText[] = { 3, 1, 13, 42 };
  static const u8 rNumText[] = { 3, 1, 23, 42, 'h', 'e', 'l', 'l', 'o' };
  static const u8 rNumTextNul[] = { 3, 1, 19, 42, 'a', 0x00, 'b' };

  /* 2-field mixed: (TEXT "a\0b", BLOB "\0x\0") */
  static const u8 rTextBlobMixed[] = { 3, 19, 18, 'a', 0x00, 'b', 0x00, 'x', 0x00 };

  check("alloc_keyinfo_rt", pDesc!=0 && pDescAsc!=0 && pAscDesc!=0);
  if( !pDesc || !pDescAsc || !pAscDesc ){
    sqlite3_free(pDesc);
    sqlite3_free(pDescAsc);
    sqlite3_free(pAscDesc);
    return;
  }

  checkRoundTrip("rt_asc_empty_text", rEmptyText, sizeof(rEmptyText), 0);
  checkRoundTrip("rt_asc_empty_blob", rEmptyBlob, sizeof(rEmptyBlob), 0);
  checkRoundTrip("rt_asc_text_hello", rTextHello, sizeof(rTextHello), 0);
  checkRoundTrip("rt_asc_blob_plain", rBlobPlain, sizeof(rBlobPlain), 0);
  checkRoundTrip("rt_asc_text_nul", rTextNul, sizeof(rTextNul), 0);
  checkRoundTrip("rt_asc_text_only_nuls", rTextOnlyNuls, sizeof(rTextOnlyNuls), 0);
  checkRoundTrip("rt_asc_blob_nul", rBlobNul, sizeof(rBlobNul), 0);

  checkRoundTrip("rt_num_empty_blob", rNumEmptyBlob, sizeof(rNumEmptyBlob), 0);
  checkRoundTrip("rt_num_small_blob", rNumSmallBlob, sizeof(rNumSmallBlob), 0);
  checkRoundTrip("rt_num_small_blob_nul", rNumSmallBlobNul, sizeof(rNumSmallBlobNul), 0);
  checkRoundTrip("rt_num_empty_text", rNumEmptyText, sizeof(rNumEmptyText), 0);
  checkRoundTrip("rt_num_text", rNumText, sizeof(rNumText), 0);
  checkRoundTrip("rt_num_text_nul", rNumTextNul, sizeof(rNumTextNul), 0);

  checkRoundTrip("rt_desc_empty_text", rEmptyText, sizeof(rEmptyText), pDesc);
  checkRoundTrip("rt_desc_empty_blob", rEmptyBlob, sizeof(rEmptyBlob), pDesc);
  checkRoundTrip("rt_desc_text_hello", rTextHello, sizeof(rTextHello), pDesc);
  checkRoundTrip("rt_desc_blob_plain", rBlobPlain, sizeof(rBlobPlain), pDesc);
  checkRoundTrip("rt_desc_text_nul", rTextNul, sizeof(rTextNul), pDesc);
  checkRoundTrip("rt_desc_text_only_nuls", rTextOnlyNuls, sizeof(rTextOnlyNuls), pDesc);
  checkRoundTrip("rt_desc_blob_nul", rBlobNul, sizeof(rBlobNul), pDesc);

  checkRoundTrip("rt_mixed_desc_num_asc_text", rNumTextNul, sizeof(rNumTextNul), pDescAsc);
  checkRoundTrip("rt_mixed_asc_text_desc_blob", rTextBlobMixed, sizeof(rTextBlobMixed), pAscDesc);

  sqlite3_free(pDesc);
  sqlite3_free(pDescAsc);
  sqlite3_free(pAscDesc);
}

static void testSerialTypeOverflowHelper(void){
  u32 st = 0;
  static const u32 aOverflow[] = {
    0x7ffffffau, 0x7ffffffbu, 0x7ffffffcu, 0x7ffffffdu,
    0x7ffffffeu, 0x7fffffffu, 0x80000000u, 0xffffffffu
  };
  size_t i;

  check("st_blob_0", sortKeyVarlenSerialType(0, 0, &st)==SQLITE_OK && st==12u);
  check("st_text_0", sortKeyVarlenSerialType(0, 1, &st)==SQLITE_OK && st==13u);
  check("st_blob_1", sortKeyVarlenSerialType(1, 0, &st)==SQLITE_OK && st==14u);
  check("st_text_1", sortKeyVarlenSerialType(1, 1, &st)==SQLITE_OK && st==15u);
  check("st_blob_max_minus_1",
        sortKeyVarlenSerialType(SORTKEY_MAX_VARLEN - 1u, 0, &st)==SQLITE_OK
        && st==0xfffffffcu);
  check("st_text_max_minus_1",
        sortKeyVarlenSerialType(SORTKEY_MAX_VARLEN - 1u, 1, &st)==SQLITE_OK
        && st==0xfffffffdu);
  check("st_blob_max",
        sortKeyVarlenSerialType(SORTKEY_MAX_VARLEN, 0, &st)==SQLITE_OK
        && st==0xfffffffeu);
  check("st_text_max",
        sortKeyVarlenSerialType(SORTKEY_MAX_VARLEN, 1, &st)==SQLITE_OK
        && st==0xffffffffu);

  for(i = 0; i < sizeof(aOverflow)/sizeof(aOverflow[0]); i++){
    check("st_blob_overflow",
          sortKeyVarlenSerialType(aOverflow[i], 0, &st)==SQLITE_TOOBIG);
    check("st_text_overflow",
          sortKeyVarlenSerialType(aOverflow[i], 1, &st)==SQLITE_TOOBIG);
  }
}

static void testMemSerialTypeOverflow(void){
  static char dummy[4] = { 'a', 'b', 'c', 'd' };
  static const int aOverflowLen[] = {
    0x7ffffffa, 0x7ffffffb, 0x7ffffffc, 0x7ffffffd, 0x7ffffffe, INT_MAX
  };
  u8 aFlagDesc[1] = { KEYINFO_ORDER_DESC };
  KeyInfo *pDesc = allocKeyInfo(1, aFlagDesc);
  u8 *pBuf = 0;
  int nAlloc = 0;
  int nOut = -1;
  size_t i;

  check("alloc_keyinfo_overflow", pDesc!=0);
  if( !pDesc ) return;

  for(i = 0; i < sizeof(aOverflowLen)/sizeof(aOverflowLen[0]); i++){
    Mem aMem[2];
    int n = aOverflowLen[i];
    int rc;

    /* Single-field ASC BLOB/TEXT (fast path) */
    memset(aMem, 0, sizeof(aMem));
    aMem[0].flags = MEM_Blob;
    aMem[0].z = dummy;
    aMem[0].n = n;
    rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, 0, &pBuf, &nAlloc, &nOut);
    check("mem_fast_blob_overflow", rc==SQLITE_TOOBIG && nOut==0);

    aMem[0].flags = MEM_Str;
    rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, 0, &pBuf, &nAlloc, &nOut);
    check("mem_fast_text_overflow", rc==SQLITE_TOOBIG && nOut==0);

    /* Single-field DESC BLOB/TEXT (sortKeyEncodeMemArray -> sortKeyMemSerialType) */
    aMem[0].flags = MEM_Blob;
    rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, pDesc, &pBuf, &nAlloc, &nOut);
    check("mem_desc_blob_overflow", rc==SQLITE_TOOBIG && nOut==0);

    aMem[0].flags = MEM_Str;
    rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, pDesc, &pBuf, &nAlloc, &nOut);
    check("mem_desc_text_overflow", rc==SQLITE_TOOBIG && nOut==0);

    /* Multi-field [INT, BLOB/TEXT] (sortKeyEncodeMemArray -> sortKeyMemSerialType) */
    memset(aMem, 0, sizeof(aMem));
    aMem[0].flags = MEM_Int;
    aMem[0].u.i = 1;
    aMem[1].flags = MEM_Blob;
    aMem[1].z = dummy;
    aMem[1].n = n;
    rc = sortKeyFromMemPrefixCollBuffer(aMem, 2, 0, 0, &pBuf, &nAlloc, &nOut);
    check("mem_multi_blob_overflow", rc==SQLITE_TOOBIG && nOut==0);

    aMem[1].flags = MEM_Str;
    rc = sortKeyFromMemPrefixCollBuffer(aMem, 2, 0, 0, &pBuf, &nAlloc, &nOut);
    check("mem_multi_text_overflow", rc==SQLITE_TOOBIG && nOut==0);
  }

  /* Zeroblob whose total length overflows u32 serial type */
  {
    Mem m;
    int rc;
    memset(&m, 0, sizeof(m));
    m.flags = MEM_Blob | MEM_Zero;
    m.z = dummy;
    m.n = 0;
    m.u.nZero = 0x7ffffffa;
    rc = sortKeyFromMemPrefixCollBuffer(&m, 1, 0, 0, &pBuf, &nAlloc, &nOut);
    check("mem_zeroblob_overflow_exact", rc==SQLITE_TOOBIG && nOut==0);

    m.n = 4;
    m.u.nZero = 0x7ffffff6;
    rc = sortKeyFromMemPrefixCollBuffer(&m, 1, 0, 0, &pBuf, &nAlloc, &nOut);
    check("mem_zeroblob_overflow_sum", rc==SQLITE_TOOBIG && nOut==0);
  }

  sqlite3_free(pBuf);
  sqlite3_free(pDesc);
}

static void testMemZeroOom(void){
  static char aPrefix[4] = { 'a', 'b', 'c', 'd' };
  u8 aFlagDesc[1] = { KEYINFO_ORDER_DESC };
  KeyInfo *pDesc = allocKeyInfo(1, aFlagDesc);
  u8 *pBuf = 0;
  int nAlloc = 0;
  int nOut = -1;
  Mem aMem[2];
  int rc;

  check("alloc_keyinfo_zero_oom", pDesc!=0);
  if( !pDesc ) return;

  /* Pure zeroblob under OOM must return SQLITE_NOMEM, not SQLITE_CORRUPT. */
  memset(aMem, 0, sizeof(aMem));
  aMem[0].flags = MEM_Blob | MEM_Zero;
  aMem[0].n = 0;
  aMem[0].u.nZero = 64;
  gOomTriggered = 0;
  gOomFailNext = 1;
  rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, 0, &pBuf, &nAlloc, &nOut);
  gOomFailNext = 0;
  check("mem_zero_oom_single", rc==SQLITE_NOMEM && nOut==0 && gOomTriggered);
  sqlite3VdbeMemRelease(&aMem[0]);

  /* Static prefix + zeroblob tail under OOM. */
  memset(aMem, 0, sizeof(aMem));
  aMem[0].flags = MEM_Blob | MEM_Zero | MEM_Static;
  aMem[0].z = aPrefix;
  aMem[0].n = 4;
  aMem[0].u.nZero = 64;
  gOomTriggered = 0;
  gOomFailNext = 1;
  rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, 0, &pBuf, &nAlloc, &nOut);
  gOomFailNext = 0;
  check("mem_zero_oom_prefix", rc==SQLITE_NOMEM && nOut==0 && gOomTriggered);
  sqlite3VdbeMemRelease(&aMem[0]);

  /* Multi-field [INT, zeroblob] under OOM. */
  memset(aMem, 0, sizeof(aMem));
  aMem[0].flags = MEM_Int;
  aMem[0].u.i = 7;
  aMem[1].flags = MEM_Blob | MEM_Zero;
  aMem[1].n = 0;
  aMem[1].u.nZero = 64;
  gOomTriggered = 0;
  gOomFailNext = 1;
  rc = sortKeyFromMemPrefixCollBuffer(aMem, 2, 0, 0, &pBuf, &nAlloc, &nOut);
  gOomFailNext = 0;
  check("mem_zero_oom_multi", rc==SQLITE_NOMEM && nOut==0 && gOomTriggered);
  sqlite3VdbeMemRelease(&aMem[1]);

  /* DESC single-field zeroblob under OOM. */
  memset(aMem, 0, sizeof(aMem));
  aMem[0].flags = MEM_Blob | MEM_Zero;
  aMem[0].n = 0;
  aMem[0].u.nZero = 64;
  gOomTriggered = 0;
  gOomFailNext = 1;
  rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, pDesc, &pBuf, &nAlloc, &nOut);
  gOomFailNext = 0;
  check("mem_zero_oom_desc", rc==SQLITE_NOMEM && nOut==0 && gOomTriggered);
  sqlite3VdbeMemRelease(&aMem[0]);

  /* Without OOM, the same zeroblob encodes normally. */
  memset(aMem, 0, sizeof(aMem));
  aMem[0].flags = MEM_Blob | MEM_Zero;
  aMem[0].n = 0;
  aMem[0].u.nZero = 16;
  rc = sortKeyFromMemPrefixCollBuffer(&aMem[0], 1, 0, 0, &pBuf, &nAlloc, &nOut);
  check("mem_zero_ok", rc==SQLITE_OK && nOut>0);
  sqlite3VdbeMemRelease(&aMem[0]);

  sqlite3_free(pBuf);
  sqlite3_free(pDesc);
}

static void checkRecordCorrupt(
  const char *zName,
  const u8 *pRec,
  int nRec,
  int nKeyField,
  const KeyInfo *pKeyInfo
){
  u8 *pKey = 0;
  int nKey = -1;
  int rc = sortKeyFromRecordPrefixColl(pRec, nRec, nKeyField, pKeyInfo, &pKey, &nKey);
  check(zName, rc==SQLITE_CORRUPT && nKey==0);
  sqlite3_free(pKey);
}

static void testVarint32Overflow(void){
  u8 aFlagDesc[1] = { KEYINFO_ORDER_DESC };
  KeyInfo *pDesc = allocKeyInfo(1, aFlagDesc);

  check("alloc_keyinfo_varint32", pDesc!=0);
  if( !pDesc ) return;

  /* Valid 1-byte and 5-byte varints <= 0xffffffffu decode identically. */
  {
    /* [hdr=2, st=0 (NULL)] vs [hdr=6, st=5-byte(0)] */
    static const u8 aNull1[] = { 0x02, 0x00 };
    static const u8 aNull5[] = { 0x06, 0x80, 0x80, 0x80, 0x80, 0x00 };
    /* [hdr=5-byte(6), st=0 (NULL)] */
    static const u8 aHdr5Null[] = { 0x80, 0x80, 0x80, 0x80, 0x06, 0x00 };
    /* [hdr=2, st=15 (1-byte TEXT "a")] vs [hdr=6, st=5-byte(15), 'a'] */
    static const u8 aText1[] = { 0x02, 0x0f, 'a' };
    static const u8 aText5[] = { 0x06, 0x80, 0x80, 0x80, 0x80, 0x0f, 'a' };
    u8 *pK1 = 0, *pK2 = 0, *pK3 = 0;
    int nK1 = 0, nK2 = 0, nK3 = 0;

    check("varint32_valid_null_1b",
          sortKeyFromRecord(aNull1, sizeof(aNull1), &pK1, &nK1)==SQLITE_OK);
    check("varint32_valid_null_5b",
          sortKeyFromRecord(aNull5, sizeof(aNull5), &pK2, &nK2)==SQLITE_OK);
    check("varint32_valid_hdr_5b",
          sortKeyFromRecord(aHdr5Null, sizeof(aHdr5Null), &pK3, &nK3)==SQLITE_OK);
    check("varint32_valid_null_eq",
          nK1==nK2 && nK1==nK3
          && memcmp(pK1, pK2, (size_t)nK1)==0
          && memcmp(pK1, pK3, (size_t)nK1)==0);
    sqlite3_free(pK1);
    sqlite3_free(pK2);
    sqlite3_free(pK3);

    pK1 = pK2 = 0;
    nK1 = nK2 = 0;
    check("varint32_valid_text_1b",
          sortKeyFromRecord(aText1, sizeof(aText1), &pK1, &nK1)==SQLITE_OK);
    check("varint32_valid_text_5b",
          sortKeyFromRecord(aText5, sizeof(aText5), &pK2, &nK2)==SQLITE_OK);
    check("varint32_valid_text_eq",
          nK1==nK2 && memcmp(pK1, pK2, (size_t)nK1)==0);
    sqlite3_free(pK1);
    sqlite3_free(pK2);
  }

  /* 5-byte varints >= 2^32 in serialType (previously wrapped modulo 2^32):
  ** 0x100000000ULL -> wrapped to 0 (NULL)
  ** 0x100000001ULL -> wrapped to 1 (1-byte int)
  ** 0x10000000dULL -> wrapped to 13 (empty TEXT, hits single-field fast path)
  ** 0x10000000cULL -> wrapped to 12 (empty BLOB, hits single-field fast path)
  */
  {
    static const u8 aWrapNull[] = { 0x06, 0x90, 0x80, 0x80, 0x80, 0x00 };
    static const u8 aWrapInt1[] = { 0x06, 0x90, 0x80, 0x80, 0x80, 0x01, 0x2a };
    static const u8 aWrapText0[] = { 0x06, 0x90, 0x80, 0x80, 0x80, 0x0d };
    static const u8 aWrapBlob0[] = { 0x06, 0x90, 0x80, 0x80, 0x80, 0x0c };
    /* 2-field record so sortKeyFromSingleBinaryFieldFast defers to sortKeyEncode */
    static const u8 aWrap2Field[] = { 0x07, 0x00, 0x90, 0x80, 0x80, 0x80, 0x00 };

    checkRecordCorrupt("varint32_overflow_st_2p32_asc",
                       aWrapNull, sizeof(aWrapNull), 0, 0);
    checkRecordCorrupt("varint32_overflow_st_2p32_desc",
                       aWrapNull, sizeof(aWrapNull), 0, pDesc);
    checkRecordCorrupt("varint32_overflow_st_2p32_plus1_asc",
                       aWrapInt1, sizeof(aWrapInt1), 0, 0);
    checkRecordCorrupt("varint32_overflow_st_2p32_plus1_desc",
                       aWrapInt1, sizeof(aWrapInt1), 0, pDesc);
    checkRecordCorrupt("varint32_overflow_st_fast_text",
                       aWrapText0, sizeof(aWrapText0), 0, 0);
    checkRecordCorrupt("varint32_overflow_st_fast_blob",
                       aWrapBlob0, sizeof(aWrapBlob0), 0, 0);
    checkRecordCorrupt("varint32_overflow_st_2field",
                       aWrap2Field, sizeof(aWrap2Field), 0, 0);
  }

  /* 5-byte varint >= 2^32 in hdrSize (previously wrapped to hdrSize=6): */
  {
    static const u8 aWrapHdr[] = { 0x90, 0x80, 0x80, 0x80, 0x06, 0x00 };
    static const u8 aWrapHdrFast[] = { 0x90, 0x80, 0x80, 0x80, 0x06, 0x0d };
    checkRecordCorrupt("varint32_overflow_hdr_asc",
                       aWrapHdr, sizeof(aWrapHdr), 0, 0);
    checkRecordCorrupt("varint32_overflow_hdr_desc",
                       aWrapHdr, sizeof(aWrapHdr), 0, pDesc);
    checkRecordCorrupt("varint32_overflow_hdr_fast",
                       aWrapHdrFast, sizeof(aWrapHdrFast), 0, 0);
  }

  /* 9-byte varints (0xffffffffffffffffULL and (1ULL<<57)+1 wrapping to 1): */
  {
    static const u8 aMaxU64Hdr[] = {
      0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x00
    };
    static const u8 aMaxU64St[] = {
      0x0a, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff
    };
    static const u8 aWrap9bSt[] = {
      0x0a, 0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01, 0x2a
    };
    static const u8 aWrap9bHdr[] = {
      0x81, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x0a, 0x00
    };
    checkRecordCorrupt("varint32_9b_maxu64_hdr",
                       aMaxU64Hdr, sizeof(aMaxU64Hdr), 0, 0);
    checkRecordCorrupt("varint32_9b_maxu64_st",
                       aMaxU64St, sizeof(aMaxU64St), 0, 0);
    checkRecordCorrupt("varint32_9b_wrap_st_asc",
                       aWrap9bSt, sizeof(aWrap9bSt), 0, 0);
    checkRecordCorrupt("varint32_9b_wrap_st_desc",
                       aWrap9bSt, sizeof(aWrap9bSt), 0, pDesc);
    checkRecordCorrupt("varint32_9b_wrap_hdr",
                       aWrap9bHdr, sizeof(aWrap9bHdr), 0, 0);
  }

  /* Valid 5-byte max u32 (0xffffffffu) serialType does not wrap to small type;
  ** payload length exceeds record size so it returns SQLITE_CORRUPT. */
  {
    static const u8 aMaxU32St[] = { 0x06, 0x8f, 0xff, 0xff, 0xff, 0x7f };
    checkRecordCorrupt("varint32_max_u32_st_oob",
                       aMaxU32St, sizeof(aMaxU32St), 0, 0);
  }

  /* Truncated varints in hdrSize and serialType still return SQLITE_CORRUPT. */
  {
    static const u8 aTruncHdr1[] = { 0x80 };
    static const u8 aTruncHdr8[] = {
      0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80
    };
    static const u8 aTruncSt[] = { 0x03, 0x80, 0x80 };
    checkRecordCorrupt("varint32_trunc_hdr_1b",
                       aTruncHdr1, sizeof(aTruncHdr1), 0, 0);
    checkRecordCorrupt("varint32_trunc_hdr_8b",
                       aTruncHdr8, sizeof(aTruncHdr8), 0, 0);
    checkRecordCorrupt("varint32_trunc_st_asc",
                       aTruncSt, sizeof(aTruncSt), 0, 0);
    checkRecordCorrupt("varint32_trunc_st_desc",
                       aTruncSt, sizeof(aTruncSt), 0, pDesc);
  }

  /* sortKeyRecordNeedsPayload: valid serialType 7 returns 1, while
  ** overflowing (1ULL<<32)+7 and overflowing hdrSize return 0. */
  {
    static const u8 aRealValid[] = {
      0x02, 0x07, 0, 0, 0, 0, 0, 0, 0, 0
    };
    static const u8 aRealOverflowSt[] = {
      0x06, 0x90, 0x80, 0x80, 0x80, 0x07, 0, 0, 0, 0, 0, 0, 0, 0
    };
    static const u8 aRealOverflowHdr[] = {
      0x90, 0x80, 0x80, 0x80, 0x06, 0x07, 0, 0, 0, 0, 0, 0, 0, 0
    };
    static const u8 aRealTrunc[] = { 0x03, 0x80, 0x80 };
    check("varint32_needs_payload_valid",
          sortKeyRecordNeedsPayload(aRealValid, sizeof(aRealValid), 0)==1);
    check("varint32_needs_payload_overflow_st",
          sortKeyRecordNeedsPayload(aRealOverflowSt, sizeof(aRealOverflowSt), 0)==0);
    check("varint32_needs_payload_overflow_hdr",
          sortKeyRecordNeedsPayload(aRealOverflowHdr, sizeof(aRealOverflowHdr), 0)==0);
    check("varint32_needs_payload_trunc",
          sortKeyRecordNeedsPayload(aRealTrunc, sizeof(aRealTrunc), 0)==0);
  }

  sqlite3_free(pDesc);
}

int main(void){
  check("install_oom_getmalloc",
        sqlite3_config(SQLITE_CONFIG_GETMALLOC, &gRealMem)==SQLITE_OK);
  check("install_oom_malloc",
        sqlite3_config(SQLITE_CONFIG_MALLOC, &gOomMem)==SQLITE_OK);
  testUnterminatedAsc();
  testUnterminatedNumericFastPath();
  testUnterminatedDesc();
  testValidRoundTrips();
  testSerialTypeOverflowHelper();
  testMemSerialTypeOverflow();
  testMemZeroOom();
  testVarint32Overflow();
  printf("sortkey_test: %d passed, %d failed\n", nPass, nFail);
  return nFail ? 1 : 0;
}
