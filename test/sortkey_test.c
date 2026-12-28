#include <limits.h>
#include "sortkey.h"
#include "prolly_record.h"
#include "prolly_stats.h"
#include "vdbeInt.h"
#include "lib/c_test_common.h"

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

static u64 skFuzzRng(u64 *pState){
  u64 x = *pState;
  x ^= x << 13;
  x ^= x >> 7;
  x ^= x << 17;
  *pState = x;
  return x;
}

static int skPutVarint(u8 *p, u64 v){
  u8 tmp[9];
  int n = 0;
  int i;
  if( v <= 0x7f ){
    p[0] = (u8)v;
    return 1;
  }
  do {
    tmp[n++] = (u8)(v & 0x7f);
    v >>= 7;
  } while( v > 0 );
  for(i = 0; i < n; i++){
    p[i] = tmp[n - 1 - i] | (i + 1 < n ? 0x80 : 0);
  }
  return n;
}

/* Reference ASC/BINARY sortkey encoder for a single field, independent of the
** single-pass implementation in sortkey.c. */
static int refEncodeFieldAsc(
  u32 st, const u8 *pData, u32 nData, u8 *pOut
){
  if( st == 0 || st == 10 || st == 11 ){
    pOut[0] = SORTKEY_NULL;
    return 1;
  }
  if( st == 7 ){
    u8 buf[8];
    int i;
    pOut[0] = SORTKEY_NUM;
    memcpy(buf, pData, 8);
    if( buf[0]==0x80 && buf[1]==0 && buf[2]==0 && buf[3]==0
     && buf[4]==0 && buf[5]==0 && buf[6]==0 && buf[7]==0 ){
      buf[0] = 0;
    }
    if( buf[0] & 0x80 ){
      for(i = 0; i < 8; i++) buf[i] = (u8)~buf[i];
    }else{
      buf[0] ^= 0x80;
    }
    memcpy(pOut + 1, buf, 8);
    return 9;
  }
  if( st <= 6 || st == 8 || st == 9 ){
    i64 v;
    double d;
    int exact;
    int above = 0;
    u64 x;
    u8 buf[8];
    int i;
    if( st == 8 ) v = 0;
    else if( st == 9 ) v = 1;
    else {
      u64 uv = (pData[0] & 0x80) ? ~(u64)0 : 0;
      u32 j;
      for(j = 0; j < nData; j++) uv = (uv << 8) | pData[j];
      v = (i64)uv;
    }
    d = (double)v;
    exact = d >= -9223372036854775808.0 && d < 9223372036854775808.0
         && ((i64)d) == v;
    if( !exact ){
      if( d >= 9223372036854775808.0 ) above = 1;
      else if( d >= -9223372036854775808.0 ) above = ((i64)d) > v;
    }
    memcpy(&x, &d, 8);
    if( above ){
      if( x & ((u64)1 << 63) ) x++; else x--;
    }
    for(i = 0; i < 8; i++) buf[i] = (u8)(x >> (56 - i * 8));
    if( buf[0] & 0x80 ){
      for(i = 0; i < 8; i++) buf[i] = (u8)~buf[i];
    }else{
      buf[0] ^= 0x80;
    }
    pOut[0] = SORTKEY_NUM;
    memcpy(pOut + 1, buf, 8);
    if( !exact ){
      u64 u = ((u64)v) ^ ((u64)1 << 63);
      pOut[9] = SORTKEY_NUM_EXT;
      for(i = 0; i < 8; i++) pOut[10 + i] = (u8)(u >> (56 - i * 8));
      return 18;
    }
    return 9;
  }
  {
    int pos = 0;
    u32 j;
    pOut[pos++] = (st & 1) ? SORTKEY_TEXT : SORTKEY_BLOB;
    for(j = 0; j < nData; j++){
      if( pData[j] == 0x00 ){
        pOut[pos++] = 0x00;
        pOut[pos++] = 0x01;
      }else{
        pOut[pos++] = pData[j];
      }
    }
    pOut[pos++] = 0x00;
    pOut[pos++] = 0x00;
    return pos;
  }
}

static void testSinglePassDifferentialFuzz(void){
  static const i64 aEdgeInts[] = {
    0, 1, -1, 127, -128, 128, -129, 32767, -32768, 8388607, -8388608,
    2147483647LL, -2147483648LL, 140737488355327LL, -140737488355328LL,
    9007199254740991LL, 9007199254740992LL, 9007199254740993LL,
    -9007199254740991LL, -9007199254740992LL, -9007199254740993LL,
    (1LL << 54), -(1LL << 54), (1LL << 54) + 1,
    9223372036854775807LL, (-9223372036854775807LL - 1)
  };
  static const u64 aEdgeRealBits[] = {
    0x0000000000000000ULL, /* +0.0 */
    0x8000000000000000ULL, /* -0.0 */
    0x3ff0000000000000ULL, /* +1.0 */
    0xbff0000000000000ULL, /* -1.0 */
    0x3ff8000000000000ULL, /* +1.5 */
    0x0000000000000001ULL, /* +min subnormal */
    0x8000000000000001ULL, /* -min subnormal */
    0x7ff0000000000000ULL, /* +Inf */
    0xfff0000000000000ULL, /* -Inf */
    0x7ff8000000000000ULL, /* +qNaN */
    0xfff8000000000001ULL  /* -qNaN */
  };
  u64 rng = 0x9e3779b97f4a7c15ULL;
  u8 *pRec = (u8*)sqlite3_malloc(8192);
  u8 *pRef = (u8*)sqlite3_malloc(16384);
  u8 *pBuf = 0;
  u8 *pLocalHeap = 0;
  u8 *pMemBuf = 0;
  int nBufAlloc = 0, nLocalHeapAlloc = 0, nMemAlloc = 0;
  int mismatches = 0;
  int iter;

  check("fuzz_alloc", pRec!=0 && pRef!=0);
  if( !pRec || !pRef ){
    sqlite3_free(pRec);
    sqlite3_free(pRef);
    return;
  }

  for(iter = 0; iter < 600; iter++){
    int nFields = 1 + (int)(skFuzzRng(&rng) % 6);
    u32 aSt[6];
    u32 aLen[6];
    u8 aBody[6][400];
    Mem aMem[6];
    u8 hdrBuf[64];
    int hdrBodyLen = 0;
    int recPos;
    int f;
    int nPrefix;

    memset(aMem, 0, sizeof(aMem));
    for(f = 0; f < nFields; f++){
      int kind = (iter < 50 && f == 0) ? (iter % 7) : (int)(skFuzzRng(&rng) % 7);
      if( kind == 0 ){
        /* NULL */
        aSt[f] = 0;
        aLen[f] = 0;
        aMem[f].flags = MEM_Null;
      }else if( kind == 1 || kind == 2 ){
        /* INTEGER (edge values + random) */
        i64 v = (kind == 1)
          ? aEdgeInts[skFuzzRng(&rng) % (sizeof(aEdgeInts)/sizeof(aEdgeInts[0]))]
          : (i64)skFuzzRng(&rng);
        int i;
        if( v == 0 ){ aSt[f] = 8; aLen[f] = 0; }
        else if( v == 1 ){ aSt[f] = 9; aLen[f] = 0; }
        else if( v >= -128 && v <= 127 ){ aSt[f] = 1; aLen[f] = 1; }
        else if( v >= -32768 && v <= 32767 ){ aSt[f] = 2; aLen[f] = 2; }
        else if( v >= -8388608 && v <= 8388607 ){ aSt[f] = 3; aLen[f] = 3; }
        else if( v >= -2147483648LL && v <= 2147483647LL ){ aSt[f] = 4; aLen[f] = 4; }
        else if( v >= -140737488355328LL && v <= 140737488355327LL ){ aSt[f] = 5; aLen[f] = 6; }
        else { aSt[f] = 6; aLen[f] = 8; }
        {
          u64 uv = (u64)v;
          for(i = (int)aLen[f] - 1; i >= 0; i--){
            aBody[f][i] = (u8)(uv & 0xff);
            uv >>= 8;
          }
        }
        aMem[f].flags = (skFuzzRng(&rng) & 7) == 0 ? MEM_IntReal : MEM_Int;
        aMem[f].u.i = v;
      }else if( kind == 3 ){
        /* REAL */
        u64 bits = aEdgeRealBits[skFuzzRng(&rng) % (sizeof(aEdgeRealBits)/sizeof(aEdgeRealBits[0]))];
        int i;
        aSt[f] = 7;
        aLen[f] = 8;
        for(i = 0; i < 8; i++) aBody[f][i] = (u8)(bits >> (56 - i * 8));
        aMem[f].flags = MEM_Real;
        memcpy(&aMem[f].u.r, &bits, 8);
      }else{
        /* TEXT (kind 4, 5) or BLOB (kind 6), including empty, NUL-free, NUL-heavy, >256B */
        int isText = (kind != 6);
        int mode = (int)(skFuzzRng(&rng) % 5);
        u32 len;
        u32 j;
        if( mode == 0 ) len = 0;
        else if( mode == 1 ) len = 1 + (u32)(skFuzzRng(&rng) % 48);
        else if( mode == 2 ) len = 1 + (u32)(skFuzzRng(&rng) % 48);
        else if( mode == 3 ) len = 260 + (u32)(skFuzzRng(&rng) % 120);
        else len = 1 + (u32)(skFuzzRng(&rng) % 16);
        for(j = 0; j < len; j++){
          if( mode == 1 ){
            aBody[f][j] = (u8)('a' + (skFuzzRng(&rng) % 26));
          }else if( mode == 4 ){
            aBody[f][j] = 0x00;
          }else{
            u8 b = (u8)(skFuzzRng(&rng) & 0xff);
            if( (skFuzzRng(&rng) % 5) == 0 ) b = 0x00;
            aBody[f][j] = b;
          }
        }
        aLen[f] = len;
        aSt[f] = len * 2u + (isText ? 13u : 12u);
        aMem[f].flags = isText ? MEM_Str : MEM_Blob;
        aMem[f].z = (char*)aBody[f];
        aMem[f].n = (int)len;
      }
      hdrBodyLen += skPutVarint(hdrBuf + hdrBodyLen, aSt[f]);
    }

    if( hdrBodyLen <= 0 || hdrBodyLen > (int)sizeof(hdrBuf) ){
      nFail++;
      continue;
    }
    recPos = skPutVarint(pRec, (u64)(hdrBodyLen + 1));
    memcpy(pRec + recPos, hdrBuf, (size_t)hdrBodyLen);
    recPos += hdrBodyLen;
    for(f = 0; f < nFields; f++){
      if( aLen[f] > 0 ){
        memcpy(pRec + recPos, aBody[f], aLen[f]);
        recPos += (int)aLen[f];
      }
    }

    for(nPrefix = 0; nPrefix <= nFields; nPrefix++){
      int nUse = (nPrefix == 0) ? nFields : nPrefix;
      int refLen = 0;
      int nOutBuf = 0, nOutLoc = 0, nOutSmall = 0, nOutMem = 0;
      const u8 *pOutLoc = 0;
      const u8 *pOutSmall = 0;
      u8 aLocal128[128];
      u8 aLocal8[8];
      int hasRealRef = 0, hasRealLoc = -1, hasRealSmall = -1;
      int rc1, rc2, rc3, rc4;

      for(f = 0; f < nUse; f++){
        if( aSt[f] == 7 ) hasRealRef = 1;
        refLen += refEncodeFieldAsc(aSt[f], aBody[f], aLen[f], pRef + refLen);
      }

      rc1 = sortKeyFromRecordPrefixCollBuffer(
          pRec, recPos, nPrefix, 0, &pBuf, &nBufAlloc, &nOutBuf);
      rc2 = sortKeyFromRecordPrefixCollLocal(
          pRec, recPos, nPrefix, 0, aLocal128, (int)sizeof(aLocal128),
          &pLocalHeap, &nLocalHeapAlloc, &pOutLoc, &nOutLoc, &hasRealLoc);
      rc3 = sortKeyFromRecordPrefixCollLocal(
          pRec, recPos, nPrefix, 0, aLocal8, (int)sizeof(aLocal8),
          &pLocalHeap, &nLocalHeapAlloc, &pOutSmall, &nOutSmall, &hasRealSmall);
      rc4 = sortKeyFromMemPrefixCollBuffer(
          aMem, nFields, nPrefix, 0, &pMemBuf, &nMemAlloc, &nOutMem);

      if( rc1!=SQLITE_OK || rc2!=SQLITE_OK || rc3!=SQLITE_OK || rc4!=SQLITE_OK
       || nOutBuf!=refLen || nOutLoc!=refLen || nOutSmall!=refLen || nOutMem!=refLen
       || memcmp(pBuf, pRef, (size_t)refLen)!=0
       || memcmp(pOutLoc, pRef, (size_t)refLen)!=0
       || memcmp(pOutSmall, pRef, (size_t)refLen)!=0
       || memcmp(pMemBuf, pRef, (size_t)refLen)!=0
       || hasRealLoc!=hasRealRef || hasRealSmall!=hasRealRef ){
        mismatches++;
      }
    }
  }

  check("singlepass_diff_fuzz_600_records", mismatches == 0);
  sqlite3_free(pRec);
  sqlite3_free(pRef);
  sqlite3_free(pBuf);
  sqlite3_free(pLocalHeap);
  sqlite3_free(pMemBuf);
}

typedef struct HookLog HookLog;
struct HookLog {
  int count;
  i64 lastRowid;
};

static void testUpdateHookCb(
  void *pArg, int op, const char *zDb, const char *zTab, sqlite3_int64 rowid
){
  HookLog *p = (HookLog*)pArg;
  (void)op; (void)zDb; (void)zTab;
  p->count++;
  p->lastRowid = rowid;
}

static i64 queryInt64(sqlite3 *db, const char *zSql){
  sqlite3_stmt *pStmt = 0;
  i64 v = -999999999LL;
  if( sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0) == SQLITE_OK ){
    if( sqlite3_step(pStmt) == SQLITE_ROW ){
      v = sqlite3_column_int64(pStmt, 0);
    }
  }
  sqlite3_finalize(pStmt);
  return v;
}

static void testLastInsertRowidReuse(void){
  sqlite3 *db = 0;
  HookLog hook;
  int rc;

  memset(&hook, 0, sizeof(hook));
  rc = sqlite3_open(":memory:", &db);
  check("rowid_reuse_open", rc == SQLITE_OK && db != 0);
  if( rc != SQLITE_OK ) return;
  sqlite3_update_hook(db, testUpdateHookCb, &hook);

  /* 1. TEXT PK with payload + secondary index */
  check("rowid_reuse_ddl_textpk",
        sqlite3_exec(db,
          "CREATE TABLE t_text(id TEXT PRIMARY KEY, k INT, pad TEXT);"
          "CREATE INDEX k_idx ON t_text(k);", 0, 0, 0) == SQLITE_OK);
  hook.count = 0;
  check("rowid_reuse_ins_textpk",
        sqlite3_exec(db, "INSERT INTO t_text VALUES('uuid-0001', 42, 'hello');",
                     0, 0, 0) == SQLITE_OK);
  {
    i64 apiRowid = sqlite3_last_insert_rowid(db);
    i64 sqlRowid = queryInt64(db, "SELECT rowid FROM t_text WHERE id='uuid-0001'");
    check("rowid_reuse_textpk_match",
          apiRowid > 0 && apiRowid == sqlRowid && hook.count == 1
          && hook.lastRowid == apiRowid);
  }

  /* 2. Single-column TEXT PK (splitKey == 0) */
  check("rowid_reuse_ddl_text1",
        sqlite3_exec(db, "CREATE TABLE t_text1(id TEXT PRIMARY KEY);", 0, 0, 0) == SQLITE_OK);
  hook.count = 0;
  check("rowid_reuse_ins_text1",
        sqlite3_exec(db, "INSERT INTO t_text1 VALUES('only-col');", 0, 0, 0) == SQLITE_OK);
  {
    i64 apiRowid = sqlite3_last_insert_rowid(db);
    i64 sqlRowid = queryInt64(db, "SELECT rowid FROM t_text1 WHERE id='only-col'");
    check("rowid_reuse_text1_match",
          apiRowid > 0 && apiRowid == sqlRowid && hook.count == 1
          && hook.lastRowid == apiRowid);
  }

  /* 3. BLOB PK with embedded NULs + secondary index */
  check("rowid_reuse_ddl_blobpk",
        sqlite3_exec(db,
          "CREATE TABLE t_blob(id BLOB PRIMARY KEY, k INT);"
          "CREATE INDEX kb_idx ON t_blob(k);", 0, 0, 0) == SQLITE_OK);
  hook.count = 0;
  check("rowid_reuse_ins_blobpk",
        sqlite3_exec(db, "INSERT INTO t_blob VALUES(X'0000000000010203', 99);",
                     0, 0, 0) == SQLITE_OK);
  {
    i64 apiRowid = sqlite3_last_insert_rowid(db);
    i64 sqlRowid = queryInt64(db, "SELECT rowid FROM t_blob WHERE k=99");
    check("rowid_reuse_blobpk_match",
          apiRowid > 0 && apiRowid == sqlRowid && hook.count == 1
          && hook.lastRowid == apiRowid);
  }

  /* 4. TEXT PK with NOCASE and DESC */
  check("rowid_reuse_ddl_nocase_desc",
        sqlite3_exec(db,
          "CREATE TABLE t_nc(id TEXT COLLATE NOCASE, v INT, PRIMARY KEY(id DESC));",
          0, 0, 0) == SQLITE_OK);
  hook.count = 0;
  check("rowid_reuse_ins_nocase_desc",
        sqlite3_exec(db, "INSERT INTO t_nc VALUES('AbCdEf', 7);", 0, 0, 0) == SQLITE_OK);
  {
    i64 apiRowid = sqlite3_last_insert_rowid(db);
    i64 sqlRowid = queryInt64(db, "SELECT rowid FROM t_nc WHERE v=7");
    check("rowid_reuse_nocase_desc_match",
          apiRowid > 0 && apiRowid == sqlRowid && hook.count == 1
          && hook.lastRowid == apiRowid);
  }

  /* 5. Composite PK (INT, TEXT) with rowid + secondary index */
  check("rowid_reuse_ddl_comp",
        sqlite3_exec(db,
          "CREATE TABLE t_comp(a INT, b TEXT, c INT, PRIMARY KEY(a, b));"
          "CREATE INDEX kc_idx ON t_comp(c);", 0, 0, 0) == SQLITE_OK);
  hook.count = 0;
  check("rowid_reuse_ins_comp",
        sqlite3_exec(db, "INSERT INTO t_comp VALUES(10, 'key-b', 55);", 0, 0, 0) == SQLITE_OK);
  {
    i64 apiRowid = sqlite3_last_insert_rowid(db);
    i64 sqlRowid = queryInt64(db, "SELECT rowid FROM t_comp WHERE a=10 AND b='key-b'");
    check("rowid_reuse_comp_match",
          apiRowid > 0 && apiRowid == sqlRowid && hook.count == 1
          && hook.lastRowid == apiRowid);
  }

  /* 6. INTEGER PRIMARY KEY & REAL PRIMARY KEY */
  check("rowid_reuse_ddl_int_real",
        sqlite3_exec(db,
          "CREATE TABLE t_int(id INTEGER PRIMARY KEY, v TEXT);"
          "CREATE TABLE t_real(id REAL PRIMARY KEY, v TEXT);", 0, 0, 0) == SQLITE_OK);
  check("rowid_reuse_ins_int",
        sqlite3_exec(db, "INSERT INTO t_int VALUES(12345, 'x');", 0, 0, 0) == SQLITE_OK);
  check("rowid_reuse_int_match", sqlite3_last_insert_rowid(db) == 12345);
  check("rowid_reuse_ins_real_int",
        sqlite3_exec(db, "INSERT INTO t_real VALUES(77.0, 'y');", 0, 0, 0) == SQLITE_OK);
  check("rowid_reuse_real_int_match",
        sqlite3_last_insert_rowid(db) == 77
        && queryInt64(db, "SELECT rowid FROM t_real WHERE v='y'") == 77);
  check("rowid_reuse_ins_real_frac",
        sqlite3_exec(db, "INSERT INTO t_real VALUES(3.5, 'z');", 0, 0, 0) == SQLITE_OK);
  {
    i64 apiRowid = sqlite3_last_insert_rowid(db);
    i64 sqlRowid = queryInt64(db, "SELECT rowid FROM t_real WHERE v='z'");
    check("rowid_reuse_real_frac_match", apiRowid > 0 && apiRowid == sqlRowid);
  }

  /* 7. WITHOUT ROWID must NOT change last_insert_rowid() */
  {
    i64 before = sqlite3_last_insert_rowid(db);
    check("rowid_reuse_ddl_wor",
          sqlite3_exec(db,
            "CREATE TABLE t_wor(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;",
            0, 0, 0) == SQLITE_OK);
    check("rowid_reuse_ins_wor",
          sqlite3_exec(db, "INSERT INTO t_wor VALUES('wor-1', 1);", 0, 0, 0) == SQLITE_OK);
    check("rowid_reuse_wor_unchanged", sqlite3_last_insert_rowid(db) == before);
  }

  sqlite3_close(db);
}

static void testDecodeExactInt9Edges(void){
  static const i64 aExact[] = {
    0, 1, -1, 42, -42, 65536, -65536,
    9007199254740992LL, -9007199254740992LL,
    9007199254740994LL, -9007199254740994LL,
    (-9223372036854775807LL - 1LL)
  };
  static const u64 aNonIntBits[] = {
    0x3ff8000000000000ULL, /* +1.5 */
    0xbfd0000000000000ULL, /* -0.25 */
    0x7ff0000000000000ULL, /* +Inf */
    0xfff0000000000000ULL, /* -Inf */
    0x7ff8000000000000ULL, /* NaN */
    0x43e0000000000000ULL, /* +2^63 (INT64_MAX + 1) */
    0xc415af1d78b58c40ULL  /* -1e20 */
  };
  int i;

  for(i=0; i<(int)(sizeof(aExact)/sizeof(aExact[0])); i++){
    u8 aKey[18];
    int nKey = 0;
    i64 decoded = 0;
    check("decode9_encode_ok", sortKeyFromInt64(aExact[i], aKey, &nKey)==SQLITE_OK);
    check("decode9_len9", nKey==9 && aKey[0]==SORTKEY_NUM);
    check("decode9_exact_match",
          sortKeyDecodeExactInt9(aKey + 1, &decoded) && decoded==aExact[i]);
  }
  /* Wide int64s (INT64_MAX, 2^53+1, -2^53-1) must encode to 18 bytes. */
  {
    static const i64 aWide[] = {
      9223372036854775807LL, 9007199254740993LL, -9007199254740993LL
    };
    for(i=0; i<(int)(sizeof(aWide)/sizeof(aWide[0])); i++){
      u8 aKey[18];
      int nKey = 0;
      SortKeyField f;
      check("decode9_wide_enc", sortKeyFromInt64(aWide[i], aKey, &nKey)==SQLITE_OK);
      check("decode9_wide_len18", nKey==18);
      check("decode9_wide_fieldat",
            sortKeyFieldAt(aKey, nKey, 0, -1, &f, 0, 0)==SQLITE_OK
            && f.eType==SORTKEY_NUM && !f.isReal && f.iVal==aWide[i]);
    }
  }
  /* Fractional floats, Inf, NaN, and out-of-range doubles must return 0. */
  for(i=0; i<(int)(sizeof(aNonIntBits)/sizeof(aNonIntBits[0])); i++){
    u64 x = aNonIntBits[i];
    u8 aEnc[8];
    i64 out = 123;
    if( x & ((u64)1 << 63) ) x = ~x;
    else x ^= ((u64)1 << 63);
    aEnc[0] = (u8)(x >> 56); aEnc[1] = (u8)(x >> 48);
    aEnc[2] = (u8)(x >> 40); aEnc[3] = (u8)(x >> 32);
    aEnc[4] = (u8)(x >> 24); aEnc[5] = (u8)(x >> 16);
    aEnc[6] = (u8)(x >> 8);  aEnc[7] = (u8)(x);
    check("decode9_reject_nonint", sortKeyDecodeExactInt9(aEnc, &out)==0);
  }
}

static void testFieldAtAndOffsetFastPaths(void){
  /* 1. All-ASC 9B numeric + trailing wide INT64_MAX: single parse, no double-parse. */
  {
    u8 aKey[36];
    int n0 = 0, n1 = 0, n2 = 0, pos = 0;
    SortKeyField f;
    ProllyStats stats;
    KeyInfo *pKi = allocKeyInfo(3, 0);
    memset(&stats, 0, sizeof(stats));
    sortKeyFromInt64(7, aKey, &n0);
    sortKeyFromInt64(-99, aKey + n0, &n1);
    sortKeyFromInt64(9223372036854775807LL, aKey + n0 + n1, &n2);
    check("fast_skip_asc_prefix",
          sortKeySkipAscPrefix(aKey, n0 + n1 + n2, 2, &pos)==1 && pos==n0 + n1);
    check("fast_offset_asc",
          sortKeyFieldOffset(aKey, n0 + n1 + n2, pKi, 2)==n0 + n1);
    check("fast_fieldat_last_wide",
          sortKeyFieldAt(aKey, n0 + n1 + n2, pKi, -1, &f, 0, &stats)==SQLITE_OK
          && f.eType==SORTKEY_NUM && !f.isReal
          && f.iVal==9223372036854775807LL);
    check("fast_fieldat_no_double_parse", stats.nSortKeyParse==1);
    /* Corrupt/extra trailing field when pKi->nAllField < actual fields:
    ** sortKeyFieldAt(-1) must still return the true final field. */
    {
      KeyInfo *pSmall = allocKeyInfo(2, 0);
      memset(&f, 0, sizeof(f));
      check("fast_fieldat_extra_trailing",
            sortKeyFieldAt(aKey, n0 + n1 + n2, pSmall, -1, &f, 0, 0)==SQLITE_OK
            && f.eType==SORTKEY_NUM && !f.isReal
            && f.iVal==9223372036854775807LL);
      sqlite3_free(pSmall);
    }
    /* aSerial populated alongside iField==-1: fast numeric prefix skipped inline. */
    {
      u32 aSer[3] = {0, 0, 0};
      memset(&stats, 0, sizeof(stats));
      check("fast_fieldat_aserial",
            sortKeyFieldAt(aKey, n0 + n1 + n2, pKi, -1, &f, aSer, &stats)==SQLITE_OK
            && aSer[0]==6 && aSer[1]==6 && aSer[2]==6
            && f.iVal==9223372036854775807LL
            && stats.nSortKeyParse==1);
    }
    sqlite3_free(pKi);
  }

  /* 1b. aSerial with NULL, REAL (float/Inf), INT, wide INT, DESC, and BLOB/TEXT. */
  {
    u8 aFlags[6] = { 0, KEYINFO_ORDER_DESC, 0, KEYINFO_ORDER_DESC, 0, 0 };
    KeyInfo *pKi = allocKeyInfo(6, aFlags);
    /* Build 6-col record: (NULL, 3.5, 42, -2.25, 9223372036854775807, X'00000000000000000000000000001234') */
    u8 aRec[64];
    int nRec = 0;
    double d1 = 3.5, d3 = -2.25;
    u64 u1, u3;
    u8 *pKey = 0;
    int nKey = 0;
    u32 aSer[6] = {99, 99, 99, 99, 99, 99};
    SortKeyField f;
    ProllyStats stats;
    u8 aDecoded[16];
    memcpy(&u1, &d1, 8);
    memcpy(&u3, &d3, 8);
    aRec[nRec++] = 7; /* hdr len */
    aRec[nRec++] = 0; /* NULL */
    aRec[nRec++] = 7; /* REAL 3.5 */
    aRec[nRec++] = 1; /* INT 42 */
    aRec[nRec++] = 7; /* REAL -2.25 */
    aRec[nRec++] = 6; /* INT64_MAX (18B wide) */
    aRec[nRec++] = 12 + 2*16; /* 16-byte BLOB */
    for(int b=7; b>=0; b--) aRec[nRec++] = (u8)(u1 >> (b*8));
    aRec[nRec++] = 42;
    for(int b=7; b>=0; b--) aRec[nRec++] = (u8)(u3 >> (b*8));
    aRec[nRec++] = 0x7f;
    for(int b=0; b<7; b++) aRec[nRec++] = 0xff;
    for(int b=0; b<14; b++) aRec[nRec++] = 0x00;
    aRec[nRec++] = 0x12; aRec[nRec++] = 0x34;
    check("aserial_mixed_encode",
          sortKeyFromRecordPrefixColl(aRec, nRec, 0, pKi, &pKey, &nKey)==SQLITE_OK);
    memset(&stats, 0, sizeof(stats));
    check("aserial_mixed_fieldat",
          sortKeyFieldAt(pKey, nKey, pKi, 5, &f, aSer, &stats)==SQLITE_OK
          && aSer[0]==0 && aSer[1]==7 && aSer[2]==6
          && aSer[3]==7 && aSer[4]==6 && aSer[5]==12
          && f.eType==SORTKEY_BLOB && f.nData==16
          && stats.nSortKeyParse==2); /* only col 4 (18B wide) + col 5 (target) */
    sortKeyFieldCopy(&f, aDecoded);
    check("aserial_mixed_blob_bytes",
          memcmp(aDecoded, aRec + nRec - 16, 16)==0);
    /* Also test iField==-1 with pKeyInfo==NULL and aSerial!=NULL on 2-col ASC key. */
    {
      u8 aTwo[18];
      int na = 0, nb = 0;
      u32 aS2[2] = {99, 99};
      sortKeyFromInt64(11, aTwo, &na);
      sortKeyFromInt64(22, aTwo + na, &nb);
      memset(&stats, 0, sizeof(stats));
      check("aserial_last_nokeyinfo",
            sortKeyFieldAt(aTwo, na + nb, 0, -1, &f, aS2, &stats)==SQLITE_OK
            && aS2[0]==6 && aS2[1]==6 && f.iVal==22 && stats.nSortKeyParse==1);
    }
    sqlite3_free(pKey);
    sqlite3_free(pKi);
  }

  /* 1c. Escaped-zero fast path in sortKeyFieldParse: ASC & DESC, short & long,
  **     all-zeros, empty, embedded runs, invalid escapes, and truncated inputs. */
  {
    int desc;
    for(desc=0; desc<=1; desc++){
      u8 aFlag[1] = { desc ? KEYINFO_ORDER_DESC : 0 };
      KeyInfo *pKi = allocKeyInfo(1, aFlag);
      const u8 zero = desc ? 0xFF : 0x00;
      const u8 esc  = desc ? 0xFE : 0x01;
      const u8 tag  = desc ? (u8)~SORTKEY_BLOB : SORTKEY_BLOB;
      SortKeyField f;
      /* Empty, 16B all-zeros, 16B big-endian with embedded zero, 40B long tail. */
      static const u8 b0[1] = {0};
      u8 b16z[16];
      u8 b16m[16];
      u8 b40[40];
      const u8 *aPay[4];
      const int aLen[4] = { 0, 16, 16, 40 };
      int i, k;
      memset(b16z, 0, sizeof(b16z));
      memset(b16m, 0, sizeof(b16m));
      b16m[12] = 0x01; b16m[13] = 0x00; b16m[14] = 0xAB; b16m[15] = 0xCD;
      for(i=0; i<40; i++) b40[i] = (u8)((i<6 || (i>=20 && i<24)) ? 0 : ('a' + (i%26)));
      aPay[0] = b0; aPay[1] = b16z; aPay[2] = b16m; aPay[3] = b40;
      for(k=0; k<4; k++){
        u8 aRec[64];
        u8 *pKey = 0;
        int nKey = 0;
        u8 aOut[40];
        aRec[0] = 2;
        aRec[1] = (u8)(12 + 2*aLen[k]);
        if( aLen[k]>0 ) memcpy(aRec + 2, aPay[k], aLen[k]);
        check("esc_zero_enc",
              sortKeyFromRecordPrefixColl(aRec, 2 + aLen[k], 0, pKi, &pKey, &nKey)==SQLITE_OK);
        check("esc_zero_parse",
              sortKeyFieldAt(pKey, nKey, pKi, 0, &f, 0, 0)==SQLITE_OK
              && f.eType==SORTKEY_BLOB && f.nData==aLen[k]);
        if( aLen[k]>0 ){
          sortKeyFieldCopy(&f, aOut);
          check("esc_zero_bytes", memcmp(aOut, aPay[k], aLen[k])==0);
        }
        sqlite3_free(pKey);
      }
      /* Malformed: invalid escape, dangling zero, missing terminator (short & long). */
      {
        u8 badEsc[5] = { tag, zero, esc, zero, (u8)(desc ? 0xFD : 0x02) };
        u8 badDang[4] = { tag, zero, esc, zero };
        u8 badShort[4] = { tag, (u8)(desc ? 0xBE : 0x41), (u8)(desc ? 0xBD : 0x42), (u8)(desc ? 0xBC : 0x43) };
        u8 badLong[32];
        badLong[0] = tag;
        memset(badLong + 1, desc ? 0xBE : 0x41, 31);
        check("esc_zero_bad_esc", sortKeyFieldAt(badEsc, 5, pKi, 0, &f, 0, 0)==SQLITE_CORRUPT);
        check("esc_zero_bad_dang", sortKeyFieldAt(badDang, 4, pKi, 0, &f, 0, 0)==SQLITE_CORRUPT);
        check("esc_zero_bad_short", sortKeyFieldAt(badShort, 4, pKi, 0, &f, 0, 0)==SQLITE_CORRUPT);
        check("esc_zero_bad_long", sortKeyFieldAt(badLong, 32, pKi, 0, &f, 0, 0)==SQLITE_CORRUPT);
      }
      sqlite3_free(pKi);
    }
  }

  /* 2. Mixed DESC numeric (10B exact & 18B wide), NULL, TEXT(with NUL), BLOB. */
  {
    u8 aFlags[3] = { KEYINFO_ORDER_DESC, KEYINFO_ORDER_DESC, 0 };
    KeyInfo *pKi = allocKeyInfo(3, aFlags);
    /* Build 3-col record: (-5, 9223372036854775807, 12345) */
    static const u8 aRecDesc[] = {
      4, 1, 6, 2,
      0xfb,
      0x7f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff,
      0x30, 0x39
    };
    u8 *pKey = 0;
    int nKey = 0;
    SortKeyField f;
    ProllyStats stats;
    memset(&stats, 0, sizeof(stats));
    check("desc_encode_ok",
          sortKeyFromRecordPrefixColl(aRecDesc, sizeof(aRecDesc), 0, pKi,
                                      &pKey, &nKey)==SQLITE_OK);
    check("desc_offset_col1", sortKeyFieldOffset(pKey, nKey, pKi, 1)==10);
    check("desc_offset_col2", sortKeyFieldOffset(pKey, nKey, pKi, 2)==28);
    check("desc_fieldat_last",
          sortKeyFieldAt(pKey, nKey, pKi, -1, &f, 0, &stats)==SQLITE_OK
          && f.eType==SORTKEY_NUM && !f.isReal && f.iVal==12345);
    /* Col 0 skipped inline (10B DESC), col 1 parsed (18B DESC), col 2 parsed once. */
    check("desc_fieldat_no_double_parse", stats.nSortKeyParse==2);
    sqlite3_free(pKey);
    sqlite3_free(pKi);
  }
}

static void testRowidAndSeekSqlEdgeCases(void){
  sqlite3 *db = 0;
  check("sql_edge_open", sqlite3_open(":memory:", &db)==SQLITE_OK);

  /* 1. Rowid table with boundary rowids (INT64_MIN, INT64_MAX, 2^53+1, 0, -1, 1)
  **    and ASC, DESC, NULL, TEXT, BLOB, REAL secondary indexes. */
  check("sql_edge_ddl1", sqlite3_exec(db,
    "CREATE TABLE t1(id INTEGER PRIMARY KEY, a, b, payload TEXT);"
    "CREATE INDEX t1_asc ON t1(a, b);"
    "CREATE INDEX t1_desc ON t1(a DESC, b ASC);"
    "INSERT INTO t1 VALUES(-9223372036854775808, 1, 10, 'min');"
    "INSERT INTO t1 VALUES(-9007199254740993, 1, 20, 'neg_wide');"
    "INSERT INTO t1 VALUES(-1, 1, 30, 'neg1');"
    "INSERT INTO t1 VALUES(0, 1, 40, 'zero');"
    "INSERT INTO t1 VALUES(1, 1, 50, 'one');"
    "INSERT INTO t1 VALUES(9007199254740992, 1, 60, 'exact53');"
    "INSERT INTO t1 VALUES(9007199254740993, 1, 70, 'pos_wide');"
    "INSERT INTO t1 VALUES(9223372036854775807, 1, 80, 'max');"
    "INSERT INTO t1 VALUES(100, NULL, 'txt', 'null_a');"
    "INSERT INTO t1 VALUES(101, 1.5, X'00010200', 'float_blob');"
    "INSERT INTO t1 VALUES(102, 'abc', 9223372036854775807, 'text_wide');",
    0, 0, 0)==SQLITE_OK);
  check("sql_edge_asc_range",
        queryInt64(db,
          "SELECT count(*) FROM t1 INDEXED BY t1_asc WHERE a=1 AND b BETWEEN 10 AND 80")==8);
  check("sql_edge_asc_sum_id",
        queryInt64(db,
          "SELECT count(*) FROM t1 INDEXED BY t1_asc "
          "WHERE a=1 AND id IN (-9223372036854775808, -9007199254740993, -1, 0, 1, "
          "9007199254740992, 9007199254740993, 9223372036854775807)")==8);
  check("sql_edge_desc_range",
        queryInt64(db,
          "SELECT count(*) FROM t1 INDEXED BY t1_desc WHERE a=1 AND b BETWEEN 10 AND 80")==8);
  check("sql_edge_null_text_blob",
        queryInt64(db,
          "SELECT id FROM t1 INDEXED BY t1_asc WHERE a IS NULL AND b='txt'")==100
        && queryInt64(db,
          "SELECT id FROM t1 INDEXED BY t1_asc WHERE a=1.5 AND b=X'00010200'")==101
        && queryInt64(db,
          "SELECT id FROM t1 INDEXED BY t1_desc WHERE a='abc'")==102);

  /* 2. WITHOUT ROWID tables (TEXT PK, composite ASC/DESC PK, BLOB PK)
  **    exercising sqlite3BtreeProllyMovetoIndexPk + clean-tree SeekGE. */
  check("sql_edge_ddl2", sqlite3_exec(db,
    "CREATE TABLE wor_txt(id TEXT PRIMARY KEY, grp INT, v INT, p TEXT) WITHOUT ROWID;"
    "CREATE INDEX wor_txt_idx ON wor_txt(grp, v);"
    "INSERT INTO wor_txt VALUES('k01', 1, 10, 'p1'), ('k02', 1, 20, 'p2'), "
    "  ('k03', 1, 30, 'p3'), ('k04', 2, 10, 'p4');"
    "CREATE TABLE wor_comp(k1 INT, k2 TEXT, g INT, v INT, "
    "  PRIMARY KEY(k1 DESC, k2 ASC)) WITHOUT ROWID;"
    "CREATE INDEX wor_comp_idx ON wor_comp(g, v);"
    "INSERT INTO wor_comp VALUES(10, 'a', 1, 5), (20, 'b', 1, 15), (30, 'c', 2, 25);"
    "CREATE TABLE wor_blob(id BLOB PRIMARY KEY, g INT, v INT) WITHOUT ROWID;"
    "CREATE INDEX wor_blob_idx ON wor_blob(g, v);"
    "INSERT INTO wor_blob VALUES(X'0001', 1, 10), (X'000002', 1, 20), (X'ff', 2, 30);",
    0, 0, 0)==SQLITE_OK);
  check("sql_edge_wor_txt_seek",
        queryInt64(db,
          "SELECT sum(length(p)) FROM wor_txt INDEXED BY wor_txt_idx "
          "WHERE grp=1 AND v BETWEEN 10 AND 30")==6);
  check("sql_edge_wor_txt_miss",
        queryInt64(db,
          "SELECT count(*) FROM wor_txt INDEXED BY wor_txt_idx WHERE grp=99")==0);
  check("sql_edge_wor_comp_seek",
        queryInt64(db,
          "SELECT sum(k1) FROM wor_comp INDEXED BY wor_comp_idx "
          "WHERE g=1 AND v BETWEEN 5 AND 15")==30);
  check("sql_edge_wor_blob_seek",
        queryInt64(db,
          "SELECT count(*) FROM wor_blob INDEXED BY wor_blob_idx "
          "WHERE g=1 AND v BETWEEN 10 AND 20")==2);

  /* 2b. eqSeekMatch, delete-only pending index probes, and merged-leaf BOTH next. */
  check("sql_edge_ddl3", sqlite3_exec(db,
    "CREATE TABLE eq_t(id INTEGER PRIMARY KEY, k INT, v INT, pad TEXT);"
    "CREATE INDEX eq_t_k ON eq_t(k);"
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<600) "
    "INSERT INTO eq_t SELECT x, x/3, x*10, printf('%064d', x) FROM c;",
    0, 0, 0)==SQLITE_OK);
  /* Repeated SeekGE->IdxGT hits, misses, and SeekScan IN() probes. */
  check("sql_edge_eq_join",
        queryInt64(db,
          "SELECT count(*) FROM eq_t a JOIN eq_t b ON a.k=b.k WHERE a.id<=60")==178);
  check("sql_edge_eq_in_scan",
        queryInt64(db,
          "SELECT sum(v) FROM eq_t INDEXED BY eq_t_k WHERE k IN (-1, 0, 50, 199, 999)")==22500);
  /* Delete-only pending map (nInserts==0) index probes for deleted & live keys. */
  check("sql_edge_del_probes_begin", sqlite3_exec(db,
    "BEGIN; DELETE FROM eq_t WHERE id%3=0;", 0, 0, 0)==SQLITE_OK);
  check("sql_edge_del_probes_cnt",
        queryInt64(db,
          "SELECT count(*) FROM eq_t a WHERE EXISTS("
          "SELECT 1 FROM eq_t b INDEXED BY eq_t_k WHERE b.k=a.k)")==400);
  check("sql_edge_del_probes_miss",
        queryInt64(db,
          "SELECT count(*) FROM eq_t INDEXED BY eq_t_k WHERE k=200")==0);
  /* Sequential UPDATE across multiple leaves (MERGE_SRC_BOTH fast merged-leaf next). */
  check("sql_edge_upd_both_full", sqlite3_exec(db,
    "ROLLBACK; BEGIN; UPDATE eq_t SET v=v+1;", 0, 0, 0)==SQLITE_OK);
  check("sql_edge_upd_both_sum",
        queryInt64(db, "SELECT sum(v) FROM eq_t")==1803600);
  /* Partial WHERE UPDATE (mix of MERGE_SRC_BOTH and MERGE_SRC_TREE tail steps). */
  check("sql_edge_upd_both_partial", sqlite3_exec(db,
    "ROLLBACK; BEGIN; UPDATE eq_t SET v=v+5 WHERE id%2=0;", 0, 0, 0)==SQLITE_OK);
  check("sql_edge_upd_both_partial_sum",
        queryInt64(db, "SELECT sum(v) FROM eq_t")==1804500);
  check("sql_edge_upd_both_commit", sqlite3_exec(db, "COMMIT;", 0, 0, 0)==SQLITE_OK);

  /* 3. PRAGMA integrity_check across all tables/indexes. */
  {
    sqlite3_stmt *pStmt = 0;
    check("sql_edge_ic_prep",
          sqlite3_prepare_v2(db, "PRAGMA integrity_check", -1, &pStmt, 0)==SQLITE_OK);
    check("sql_edge_ic_ok",
          sqlite3_step(pStmt)==SQLITE_ROW
          && sqlite3_column_text(pStmt, 0)!=0
          && strcmp((const char*)sqlite3_column_text(pStmt, 0), "ok")==0);
    sqlite3_finalize(pStmt);
  }

  sqlite3_close(db);
}

static void testSwarVarlenAndFindZeroEdges(void){
  static const int aLens[] = {
    0, 1, 2, 7, 8, 9, 15, 16, 17, 23, 24, 31, 32, 63, 64, 65, 96, 128, 300
  };
  u8 aData[304];
  u8 aRec[340];
  u8 aCopy[304];
  u8 aLocal24[24];
  u8 *pHeap = 0;
  int nHeapAlloc = 0;
  u8 flagsDesc[1] = { KEYINFO_ORDER_DESC };
  KeyInfo *pKiDesc = allocKeyInfo(1, flagsDesc);
  int li, zp, isText, isDesc;

  check("swar_ki_desc", pKiDesc!=0);
  for(li=0; li<(int)(sizeof(aLens)/sizeof(aLens[0])); li++){
    int len = aLens[li];
    int nZeroPos[6];
    int nCases = 0;
    nZeroPos[nCases++] = -1;       /* no zeros */
    if( len > 0 ) nZeroPos[nCases++] = 0;
    if( len > 1 ) nZeroPos[nCases++] = len - 1;
    if( len > 7 ) nZeroPos[nCases++] = 7;
    if( len > 8 ) nZeroPos[nCases++] = 8;
    if( len > 20 ) nZeroPos[nCases++] = 19;

    for(zp=0; zp<nCases; zp++){
      int pos = nZeroPos[zp];
      int i;
      for(i=0; i<len; i++){
        /* Include 0x01, 0x80, 0xFE, 0xFF to stress SWAR borrow & high-bit masks */
        u8 b = (u8)((i % 4 == 0) ? 0x01 :
                    (i % 4 == 1) ? 0x80 :
                    (i % 4 == 2) ? 0xFE : 0xFF);
        aData[i] = b;
      }
      if( pos >= 0 ){
        aData[pos] = 0x00;
        if( pos + 1 < len ) aData[pos + 1] = 0x01;
        if( pos + 3 < len ) aData[pos + 3] = 0x00;
      }
      for(isText=0; isText<=1; isText++){
        u32 st = (u32)len * 2u + (isText ? 13u : 12u);
        int nStLen = sqlite3VarintLen(st);
        int nHdr = 1 + nStLen;
        int nRec = nHdr + len;
        u8 *p = aRec;
        *p++ = (u8)nHdr;
        p += sqlite3PutVarint(p, st);
        if( len > 0 ) memcpy(p, aData, (size_t)len);

        for(isDesc=0; isDesc<=1; isDesc++){
          const KeyInfo *pKi = isDesc ? pKiDesc : 0;
          const u8 *pSk = 0;
          int nSk = 0;
          u8 *pOut = 0;
          int nOutAlloc = 0, nOut = 0;
          SortKeyField f;
          int rc;

          /* Small 24B local buffer stresses pLocal->heap growth mid-SWAR */
          rc = sortKeyFromRecordPrefixCollLocal(
              aRec, nRec, 0, pKi, aLocal24, (int)sizeof(aLocal24),
              &pHeap, &nHeapAlloc, &pSk, &nSk, 0);
          check("swar_local_enc", rc==SQLITE_OK && pSk!=0 && nSk>=3);

          /* Verify round-trip via recordFromSortKeyBufferColl */
          rc = recordFromSortKeyBufferColl(
              pSk, nSk, pKi, &pOut, &nOutAlloc, &nOut);
          check("swar_roundtrip",
                rc==SQLITE_OK && nOut==nRec && memcmp(pOut, aRec, (size_t)nRec)==0);

          /* Verify sortKeyFieldAt + sortKeyFieldCopy */
          memset(&f, 0, sizeof(f));
          rc = sortKeyFieldAt(pSk, nSk, pKi, 0, &f, 0, 0);
          check("swar_field_at", rc==SQLITE_OK && f.nData==len);
          if( len > 0 ){
            sortKeyFieldCopy(&f, aCopy);
            check("swar_field_copy", memcmp(aCopy, aData, (size_t)len)==0);
          }

          /* Verify Mem-array encoder matches record encoder byte-for-byte */
          {
            Mem m;
            u8 *pMemBuf = 0;
            int nMemAlloc = 0, nMemSk = 0;
            memset(&m, 0, sizeof(m));
            m.flags = isText ? MEM_Str : MEM_Blob;
            m.z = (char*)aData;
            m.n = len;
            rc = sortKeyFromMemPrefixCollBuffer(
                &m, 1, 0, pKi, &pMemBuf, &nMemAlloc, &nMemSk);
            check("swar_mem_match",
                  rc==SQLITE_OK && nMemSk==nSk && memcmp(pMemBuf, pSk, (size_t)nSk)==0);
            sqlite3_free(pMemBuf);
          }
          sqlite3_free(pOut);
        }
      }
    }
  }
  /* All-zero blob of 80 bytes (crosses rem>64 exact zero counting path) */
  memset(aData, 0, 80);
  {
    u32 st = 80u * 2u + 12u;
    int nHdr = 1 + sqlite3VarintLen(st);
    int nRec = nHdr + 80;
    const u8 *pSk = 0;
    int nSk = 0;
    u8 *pOut = 0;
    int nOutAlloc = 0, nOut = 0;
    aRec[0] = (u8)nHdr;
    sqlite3PutVarint(aRec + 1, st);
    memcpy(aRec + nHdr, aData, 80);
    check("swar_allzero80_enc",
          sortKeyFromRecordPrefixCollLocal(aRec, nRec, 0, 0, aLocal24, 24,
              &pHeap, &nHeapAlloc, &pSk, &nSk, 0)==SQLITE_OK
          && nSk == 1 + 160 + 2);
    check("swar_allzero80_rt",
          recordFromSortKeyBuffer(pSk, nSk, &pOut, &nOutAlloc, &nOut)==SQLITE_OK
          && nOut==nRec && memcmp(pOut, aRec, (size_t)nRec)==0);
    sqlite3_free(pOut);
  }
  sqlite3_free(pHeap);
  sqlite3_free(pKiDesc);
}

static KeyInfo *allocKeyInfoColl(int nField, const u8 *aFlags, CollSeq **aColl){
  KeyInfo *p = allocKeyInfo(nField, aFlags);
  int i;
  if( !p ) return 0;
  for(i = 0; i < nField; i++){
    p->aColl[i] = aColl ? aColl[i] : 0;
  }
  return p;
}

static int buildSingleIntRec(u8 *aRec, i64 v){
  u32 st = 0, len = 0;
  int nHdr;
  dlIpkSerialType(v, &st, &len);
  nHdr = 1 + sqlite3VarintLen(st);
  aRec[0] = (u8)nHdr;
  sqlite3PutVarint(aRec + 1, st);
  if( len > 0 ) dlIpkWriteBE(aRec + nHdr, v, (int)len);
  return nHdr + (int)len;
}

static int buildSingleRealRec(u8 *aRec, u64 bits){
  aRec[0] = 2;
  aRec[1] = 7;
  sortKeyStoreBE64(aRec + 2, bits);
  return 10;
}

static void testWave6SortKeyEncodingEdges(void){
  CollSeq collNocase, collRtrim;
  CollSeq *aNocase[1];
  CollSeq *aRtrim[1];
  u8 aAsc[1] = { 0 };
  u8 aDesc[1] = { KEYINFO_ORDER_DESC };
  KeyInfo *apKi[6];
  u8 *pHeap = 0;
  int nHeapAlloc = 0;
  int i, k;

  memset(&collNocase, 0, sizeof(collNocase));
  memset(&collRtrim, 0, sizeof(collRtrim));
  collNocase.zName = "NOCASE";
  collRtrim.zName = "RTRIM";
  aNocase[0] = &collNocase;
  aRtrim[0] = &collRtrim;

  apKi[0] = 0;                                         /* BINARY ASC */
  apKi[1] = allocKeyInfoColl(1, aDesc, 0);             /* BINARY DESC */
  apKi[2] = allocKeyInfoColl(1, aAsc, aNocase);        /* NOCASE ASC */
  apKi[3] = allocKeyInfoColl(1, aDesc, aNocase);       /* NOCASE DESC */
  apKi[4] = allocKeyInfoColl(1, aAsc, aRtrim);         /* RTRIM ASC */
  apKi[5] = allocKeyInfoColl(1, aDesc, aRtrim);        /* RTRIM DESC */

  /* 1. NUL-byte memchr hit/miss across short & >=64B lengths, local & heap,
  **    all 6 collation/direction combinations, Record vs Mem parity. */
  {
    static const int aLens[] = { 0, 1, 7, 8, 16, 63, 64, 65, 96, 128 };
    u8 aData[136];
    u8 aRec[160];
    u8 aLocal16[16];
    u8 aLocal256[256];
    int li, mode, hasNul, useSmallLocal;
    for(li = 0; li < (int)(sizeof(aLens)/sizeof(aLens[0])); li++){
      int len = aLens[li];
      for(hasNul = 0; hasNul <= 1; hasNul++){
        if( hasNul && len == 0 ) continue;
        for(i = 0; i < len; i++){
          aData[i] = (u8)((i % 3 == 0) ? ('A' + (i % 26))
                       : ((i % 3 == 1) ? ('a' + (i % 26)) : ' '));
        }
        if( hasNul ){
          aData[len / 2] = 0x00;
          if( len > 4 ) aData[len - 2] = 0x00;
        }
        {
          u32 st = (u32)len * 2u + 13u; /* TEXT */
          int nHdr = 1 + sqlite3VarintLen(st);
          int nRec = nHdr + len;
          aRec[0] = (u8)nHdr;
          sqlite3PutVarint(aRec + 1, st);
          if( len > 0 ) memcpy(aRec + nHdr, aData, (size_t)len);

          for(mode = 0; mode < 6; mode++){
            for(useSmallLocal = 0; useSmallLocal <= 1; useSmallLocal++){
              const u8 *pSk = 0;
              int nSk = 0;
              int hasReal = 1;
              u8 *pMemBuf = 0;
              int nMemAlloc = 0, nMemSk = 0;
              Mem m;
              int rc = sortKeyFromRecordPrefixCollLocal(
                  aRec, nRec, 0, apKi[mode],
                  useSmallLocal ? aLocal16 : aLocal256,
                  useSmallLocal ? (int)sizeof(aLocal16) : (int)sizeof(aLocal256),
                  &pHeap, &nHeapAlloc, &pSk, &nSk, &hasReal);
              check("w6_varlen_rec_ok", rc==SQLITE_OK && pSk!=0 && nSk>=3 && hasReal==0);

              memset(&m, 0, sizeof(m));
              m.flags = MEM_Str;
              m.z = (char*)aData;
              m.n = len;
              rc = sortKeyFromMemPrefixCollBuffer(
                  &m, 1, 0, apKi[mode], &pMemBuf, &nMemAlloc, &nMemSk);
              check("w6_varlen_mem_parity",
                    rc==SQLITE_OK && nMemSk==nSk && memcmp(pMemBuf, pSk, (size_t)nSk)==0);

              if( mode <= 1 ){
                u8 *pRt = 0;
                int nRtAlloc = 0, nRt = 0;
                rc = recordFromSortKeyBufferColl(
                    pSk, nSk, apKi[mode], &pRt, &nRtAlloc, &nRt);
                check("w6_varlen_binary_rt",
                      rc==SQLITE_OK && nRt==nRec && memcmp(pRt, aRec, (size_t)nRec)==0);
                sqlite3_free(pRt);
              }
              sqlite3_free(pMemBuf);
            }
          }
        }
      }
    }
  }

  /* 2. IEEE-754 double edge cases: -Inf, negative finite, negative subnormal,
  **    -0.0 == +0.0, positive subnormal, positive finite, +Inf, +/-NaN. */
  {
    static const u64 aOrderedBits[] = {
      0xfff0000000000000ULL, /* -Inf */
      0xffefffffffffffffULL, /* -DBL_MAX */
      0xbff8000000000000ULL, /* -1.5 */
      0xbff0000000000000ULL, /* -1.0 */
      0x8000000000000001ULL, /* -subnormal */
      0x0000000000000000ULL, /* +0.0 */
      0x0000000000000001ULL, /* +subnormal */
      0x3ff0000000000000ULL, /* +1.0 */
      0x3ff8000000000000ULL, /* +1.5 */
      0x7fefffffffffffffULL, /* +DBL_MAX */
      0x7ff0000000000000ULL, /* +Inf */
    };
    int nBits = (int)(sizeof(aOrderedBits)/sizeof(aOrderedBits[0]));
    u8 aPrevAsc[16], aPrevDesc[16];
    int nPrevAsc = 0, nPrevDesc = 0;

    for(i = 0; i < nBits; i++){
      u8 aRec[16];
      u8 aLoc[32];
      const u8 *pAsc = 0, *pDesc = 0;
      int nAsc = 0, nDesc = 0, hasReal = 0;
      Mem m;
      u8 *pMemBuf = 0;
      int nMemAlloc = 0, nMemSk = 0;
      int nRec = buildSingleRealRec(aRec, aOrderedBits[i]);

      check("w6_real_asc",
            sortKeyFromRecordPrefixCollLocal(aRec, nRec, 0, 0, aLoc, sizeof(aLoc),
                &pHeap, &nHeapAlloc, &pAsc, &nAsc, &hasReal)==SQLITE_OK
            && nAsc==9 && hasReal==1);
      if( i > 0 ){
        check("w6_real_asc_order", memcmp(aPrevAsc, pAsc, 9) < 0);
      }
      memcpy(aPrevAsc, pAsc, 9);
      nPrevAsc = nAsc;

      hasReal = 0;
      check("w6_real_desc",
            sortKeyFromRecordPrefixCollLocal(aRec, nRec, 0, apKi[1], aLoc, sizeof(aLoc),
                &pHeap, &nHeapAlloc, &pDesc, &nDesc, &hasReal)==SQLITE_OK
            && nDesc==10 && hasReal==1);
      if( i > 0 ){
        check("w6_real_desc_order", memcmp(aPrevDesc, pDesc, 10) > 0);
      }
      memcpy(aPrevDesc, pDesc, 10);
      nPrevDesc = nDesc;

      /* Mem parity for REAL */
      memset(&m, 0, sizeof(m));
      m.flags = MEM_Real;
      memcpy(&m.u.r, &aOrderedBits[i], 8);
      check("w6_real_mem_asc",
            sortKeyFromMemPrefixCollBuffer(&m, 1, 0, 0, &pMemBuf, &nMemAlloc, &nMemSk)==SQLITE_OK
            && nMemSk==nPrevAsc && memcmp(pMemBuf, aPrevAsc, 9)==0);
      check("w6_real_mem_desc",
            sortKeyFromMemPrefixCollBuffer(&m, 1, 0, apKi[1], &pMemBuf, &nMemAlloc, &nMemSk)==SQLITE_OK
            && nMemSk==nPrevDesc && memcmp(pMemBuf, aPrevDesc, 10)==0);
      sqlite3_free(pMemBuf);
    }

    /* -0.0 must encode identically to +0.0 (both ASC and DESC, Record and Mem) */
    {
      u8 aRecPos[16], aRecNeg[16], aLoc1[16], aLoc2[16];
      const u8 *pPos = 0, *pNeg = 0;
      int nPos = 0, nNeg = 0;
      buildSingleRealRec(aRecPos, 0x0000000000000000ULL);
      buildSingleRealRec(aRecNeg, 0x8000000000000000ULL);
      for(k = 0; k < 2; k++){
        const KeyInfo *pKi = k==0 ? 0 : apKi[1];
        check("w6_negzero_enc",
              sortKeyFromRecordPrefixCollLocal(aRecPos, 10, 0, pKi, aLoc1, sizeof(aLoc1),
                  &pHeap, &nHeapAlloc, &pPos, &nPos, 0)==SQLITE_OK
              && sortKeyFromRecordPrefixCollLocal(aRecNeg, 10, 0, pKi, aLoc2, sizeof(aLoc2),
                  &pHeap, &nHeapAlloc, &pNeg, &nNeg, 0)==SQLITE_OK
              && nPos==nNeg && memcmp(pPos, pNeg, (size_t)nPos)==0);
      }
      /* +NaN and -NaN must encode without crashing */
      buildSingleRealRec(aRecPos, 0x7ff8000000000000ULL);
      buildSingleRealRec(aRecNeg, 0xfff8000000000000ULL);
      check("w6_nan_enc",
            sortKeyFromRecordPrefixCollLocal(aRecPos, 10, 0, 0, aLoc1, sizeof(aLoc1),
                &pHeap, &nHeapAlloc, &pPos, &nPos, 0)==SQLITE_OK && nPos==9
            && sortKeyFromRecordPrefixCollLocal(aRecNeg, 10, 0, apKi[1], aLoc2, sizeof(aLoc2),
                &pHeap, &nHeapAlloc, &pNeg, &nNeg, 0)==SQLITE_OK && nNeg==10);
    }
  }

  /* 3. serialType 1..5 & serialType 6 (8-byte int64) boundary values:
  **    strict ASC & DESC order, round-trip, and Mem/Int64 parity. */
  {
    static const i64 aInts[] = {
      LLONG_MIN,
      LLONG_MIN + 1,
      -(1LL << 54) - 1,
      -(1LL << 54),
      -(1LL << 53) - 1,
      -(1LL << 53),
      -(1LL << 47),
      -2147483649LL,
      -2147483648LL,
      -8388609LL,
      -8388608LL,
      -32769LL,
      -32768LL,
      -129LL,
      -128LL,
      -1LL,
      0LL,
      1LL,
      127LL,
      128LL,
      32767LL,
      32768LL,
      8388607LL,
      8388608LL,
      2147483647LL,
      2147483648LL,
      (1LL << 47) - 1,
      (1LL << 53),
      (1LL << 53) + 1,
      (1LL << 54),
      (1LL << 54) + 1,
      LLONG_MAX - 1,
      LLONG_MAX
    };
    int nInts = (int)(sizeof(aInts)/sizeof(aInts[0]));
    u8 aPrevAsc[20], aPrevDesc[20];
    int nPrevAsc = 0, nPrevDesc = 0;

    for(i = 0; i < nInts; i++){
      u8 aRec[16], aLoc[32], aI64[20];
      const u8 *pAsc = 0, *pDesc = 0;
      int nAsc = 0, nDesc = 0, nI64 = 0;
      int nRec = buildSingleIntRec(aRec, aInts[i]);
      u8 *pRt = 0, *pMemBuf = 0;
      int nRtAlloc = 0, nRt = 0, nMemAlloc = 0, nMemSk = 0;
      Mem m;

      check("w6_int_asc_enc",
            sortKeyFromRecordPrefixCollLocal(aRec, nRec, 0, 0, aLoc, sizeof(aLoc),
                &pHeap, &nHeapAlloc, &pAsc, &nAsc, 0)==SQLITE_OK);
      check("w6_int_fromi64",
            sortKeyFromInt64(aInts[i], aI64, &nI64)==SQLITE_OK
            && nI64==nAsc && memcmp(aI64, pAsc, (size_t)nAsc)==0);
      if( i > 0 ){
        int nMin = nPrevAsc < nAsc ? nPrevAsc : nAsc;
        int c = memcmp(aPrevAsc, pAsc, (size_t)nMin);
        if( c == 0 ) c = nPrevAsc - nAsc;
        check("w6_int_asc_order", c < 0);
      }
      memcpy(aPrevAsc, pAsc, (size_t)nAsc);
      nPrevAsc = nAsc;

      check("w6_int_asc_rt",
            recordFromSortKeyBuffer(pAsc, nAsc, &pRt, &nRtAlloc, &nRt)==SQLITE_OK
            && nRt==nRec && memcmp(pRt, aRec, (size_t)nRec)==0);

      check("w6_int_desc_enc",
            sortKeyFromRecordPrefixCollLocal(aRec, nRec, 0, apKi[1], aLoc, sizeof(aLoc),
                &pHeap, &nHeapAlloc, &pDesc, &nDesc, 0)==SQLITE_OK);
      if( i > 0 ){
        int nMin = nPrevDesc < nDesc ? nPrevDesc : nDesc;
        int c = memcmp(aPrevDesc, pDesc, (size_t)nMin);
        if( c == 0 ) c = nPrevDesc - nDesc;
        check("w6_int_desc_order", c > 0);
      }
      memcpy(aPrevDesc, pDesc, (size_t)nDesc);
      nPrevDesc = nDesc;

      check("w6_int_desc_rt",
            recordFromSortKeyBufferColl(pDesc, nDesc, apKi[1], &pRt, &nRtAlloc, &nRt)==SQLITE_OK
            && nRt==nRec && memcmp(pRt, aRec, (size_t)nRec)==0);

      memset(&m, 0, sizeof(m));
      m.flags = MEM_Int;
      m.u.i = aInts[i];
      check("w6_int_mem_desc_parity",
            sortKeyFromMemPrefixCollBuffer(&m, 1, 0, apKi[1], &pMemBuf, &nMemAlloc, &nMemSk)==SQLITE_OK
            && nMemSk==nDesc && memcmp(pMemBuf, pDesc, (size_t)nDesc)==0);

      sqlite3_free(pRt);
      sqlite3_free(pMemBuf);
    }
  }

  /* 4. Multi-field DESC/NOCASE/RTRIM mixed record (NULL, 0, 1, int, real, text, blob)
  **    + corrupt record cleanup in sortKeyFromRecordPrefixColl + MemColl error paths. */
  {
    u8 aMultiFlags[4] = { KEYINFO_ORDER_DESC, 0, KEYINFO_ORDER_DESC, KEYINFO_ORDER_DESC };
    CollSeq *aMultiColl[4] = { 0, &collNocase, &collRtrim, 0 };
    KeyInfo *pMultiKi = allocKeyInfoColl(4, aMultiFlags, aMultiColl);
    /* Record: [NULL, 'AbC', 'xy  ', 0] -> hdrSize=5, types=[0, 19, 21, 8], payload="AbCxy  " */
    static const u8 aMultiRec[] = { 5, 0, 19, 21, 8, 'A', 'b', 'C', 'x', 'y', ' ', ' ' };
    u8 aSmall[4];
    const u8 *pSk = 0;
    int nSk = 0, hasReal = 1;
    check("w6_multi_coll_enc",
          sortKeyFromRecordPrefixCollLocal(aMultiRec, (int)sizeof(aMultiRec), 0, pMultiKi,
              aSmall, sizeof(aSmall), &pHeap, &nHeapAlloc, &pSk, &nSk, &hasReal)==SQLITE_OK
          && pSk!=0 && nSk>0 && hasReal==0);
    /* Prefix truncation (nKeyField=2) */
    check("w6_multi_coll_prefix",
          sortKeyFromRecordPrefixCollLocal(aMultiRec, (int)sizeof(aMultiRec), 2, pMultiKi,
              aSmall, sizeof(aSmall), &pHeap, &nHeapAlloc, &pSk, &nSk, 0)==SQLITE_OK
          && nSk == 1 + (1 + 3 + 2));

    /* Corrupt record where field 0 is valid and field 1 is truncated: must free *ppOut */
    {
      static const u8 aCorrupt2[] = { 3, 8, 25 }; /* int 0 + 6B text, missing payload */
      u8 *pOut = (u8*)1;
      int nOut = -1;
      check("w6_corrupt_cleans_out",
            sortKeyFromRecordPrefixColl(aCorrupt2, (int)sizeof(aCorrupt2), 0, pMultiKi,
                &pOut, &nOut)==SQLITE_CORRUPT && pOut==0);
    }

    /* MemColl error paths: MEM_Null, MEM_Undefined, negative n, MEM_Zero overflow */
    {
      Mem m;
      u8 *pBuf = 0;
      int nAlloc = 0, nOut = 0;
      memset(&m, 0, sizeof(m));
      m.flags = MEM_Null;
      check("w6_mem_desc_null",
            sortKeyFromMemPrefixCollBuffer(&m, 1, 0, apKi[1], &pBuf, &nAlloc, &nOut)==SQLITE_OK
            && nOut==1 && pBuf[0]==(u8)~SORTKEY_NULL);
      memset(&m, 0, sizeof(m));
      m.flags = 0;
      check("w6_mem_desc_undef",
            sortKeyFromMemPrefixCollBuffer(&m, 1, 0, apKi[1], &pBuf, &nAlloc, &nOut)==SQLITE_NOTFOUND);
      memset(&m, 0, sizeof(m));
      m.flags = MEM_Blob;
      m.n = -1;
      check("w6_mem_desc_neglen",
            sortKeyFromMemPrefixCollBuffer(&m, 1, 0, apKi[1], &pBuf, &nAlloc, &nOut)==SQLITE_CORRUPT);
      memset(&m, 0, sizeof(m));
      m.flags = MEM_Blob | MEM_Zero;
      m.n = 1;
      m.u.nZero = INT_MAX;
      check("w6_mem_desc_zero_toobig",
            sortKeyFromMemPrefixCollBuffer(&m, 1, 0, apKi[1], &pBuf, &nAlloc, &nOut)==SQLITE_TOOBIG);
      sqlite3_free(pBuf);
    }
    sqlite3_free(pMultiKi);
  }

  sqlite3_free(pHeap);
  for(i = 1; i < 6; i++) sqlite3_free(apKi[i]);
}

static void testWave7Swar16FindZeroOrFF(void){
  u8 buf[64];
  int len, pos, desc;

  /* Exhaustively test sortKeyFindZeroOrFF16 and sortKeyFindZeroOrFF across
  ** 0..48 byte spans, every match position (lane 0, lane 1, 8B tail, <8B tail),
  ** and not-found, for both ASC (0x00) and DESC (0xFF). */
  for(desc=0; desc<=1; desc++){
    u8 fill = desc ? 0x42 : 0x42;
    u8 target = desc ? 0xFF : 0x00;
    for(len=0; len<=48; len++){
      memset(buf, fill, sizeof(buf));
      check("w7_swar16_none", sortKeyFindZeroOrFF16(buf, buf + len, desc)==0);
      check("w7_swar8_none", sortKeyFindZeroOrFF(buf, buf + len, desc)==0);
      for(pos=0; pos<len; pos++){
        buf[pos] = target;
        if( sortKeyFindZeroOrFF16(buf, buf + len, desc)!=buf + pos ){
          check("w7_swar16_hit_mismatch", 0);
        }
        if( sortKeyFindZeroOrFF(buf, buf + len, desc)!=buf + pos ){
          check("w7_swar8_hit_mismatch", 0);
        }
        buf[pos] = fill;
      }
    }
    check("w7_swar16_exhaustive_ok", 1);
  }

  /* Exercise sortKeyDecodeFastField with >16B and >32B ASC/DESC TEXT/BLOB keys. */
  for(desc=0; desc<=1; desc++){
    u8 key[80];
    SortKeyField f;
    int nextPos;
    int tlen;
    for(tlen=0; tlen<=40; tlen+=7){
      int j;
      key[0] = desc ? (u8)~SORTKEY_TEXT : SORTKEY_TEXT;
      for(j=0; j<tlen; j++){
        u8 ch = (u8)('a' + (j % 26));
        key[1 + j] = desc ? (u8)~ch : ch;
      }
      key[1 + tlen] = desc ? 0xFF : 0x00;
      key[2 + tlen] = desc ? 0xFF : 0x00;
      memset(&f, 0, sizeof(f));
      nextPos = sortKeyDecodeFastField(key, tlen + 3, 0, desc, &f);
      check("w7_fastfield_text",
            nextPos==tlen + 3 && f.eType==SORTKEY_TEXT && f.nData==tlen
            && f.nEnc==tlen && f.desc==(u8)desc);
    }
    /* Escaped 0x00 0x01 inside long (>16B) text must fall back (-1). */
    key[0] = desc ? (u8)~SORTKEY_BLOB : SORTKEY_BLOB;
    memset(key + 1, desc ? (u8)~0x55 : 0x55, 20);
    key[21] = desc ? 0xFF : 0x00;
    key[22] = desc ? 0xFE : 0x01;
    key[23] = desc ? 0xFF : 0x00;
    key[24] = desc ? 0xFF : 0x00;
    check("w7_fastfield_escaped_fallback",
          sortKeyDecodeFastField(key, 25, 0, desc, &f)==-1);
  }
}

static void testRecordSlopZeroPadding(void){
  /* Verify all 5 recordFromSortKeyBuffer emission paths allocate and zero
  ** 8 trailing slop bytes (issue #6595), both on fresh allocation and on
  ** reused dirty buffers. */
  u8 aNum[9];
  u8 aNumBlob[16];
  u8 aNumText[18];
  u8 aNullText[10];
  u8 *pBuf = 0;
  int nAlloc = 0;
  int nOut = 0;
  int i, pass;

  aNum[0] = SORTKEY_NUM;
  memset(aNum + 1, 0, 8);
  aNum[1] = 0xC0; /* +2.0 / int */

  memcpy(aNumBlob, aNum, 9);
  aNumBlob[9] = SORTKEY_BLOB;
  aNumBlob[10] = 'a'; aNumBlob[11] = 'b'; aNumBlob[12] = 'c';
  aNumBlob[13] = 0x00; aNumBlob[14] = 0x00;

  memcpy(aNumText, aNum, 9);
  aNumText[9] = SORTKEY_TEXT;
  memcpy(aNumText + 10, "hello", 5);
  aNumText[15] = 0x00; aNumText[16] = 0x00;

  aNullText[0] = SORTKEY_NULL;
  aNullText[1] = SORTKEY_TEXT;
  aNullText[2] = 'x';
  aNullText[3] = 0x00; aNullText[4] = 0x00;

  {
    const u8 *aCases[5];
    int aLens[5];
    aCases[0] = (const u8*)""; aLens[0] = 0;
    aCases[1] = aNum;          aLens[1] = 9;
    aCases[2] = aNumBlob;      aLens[2] = 15;
    aCases[3] = aNumText;      aLens[3] = 17;
    aCases[4] = aNullText;     aLens[4] = 5;

    for(i = 0; i < 5; i++){
      for(pass = 0; pass < 2; pass++){
        int j, allZero = 1;
        if( pass==0 ){
          sqlite3_free(pBuf); pBuf = 0; nAlloc = 0;
        }else{
          memset(pBuf, 0xFF, (size_t)nAlloc);
        }
        check("slop_rc",
              recordFromSortKeyBuffer(aCases[i], aLens[i],
                                      &pBuf, &nAlloc, &nOut)==SQLITE_OK);
        check("slop_alloc", pBuf!=0 && nOut>0 && nAlloc>=nOut + 8);
        for(j = 0; j < 8; j++){
          if( pBuf[nOut + j]!=0 ) allZero = 0;
        }
        check("slop_zeroed", allZero);
      }
    }
    sqlite3_free(pBuf);
  }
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
  testSinglePassDifferentialFuzz();
  testLastInsertRowidReuse();
  testDecodeExactInt9Edges();
  testFieldAtAndOffsetFastPaths();
  testRowidAndSeekSqlEdgeCases();
  testSwarVarlenAndFindZeroEdges();
  testWave6SortKeyEncodingEdges();
  testWave7Swar16FindZeroOrFF();
  testRecordSlopZeroPadding();
  return dlTestSummary();
}
