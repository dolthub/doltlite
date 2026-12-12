#ifndef DOLTLITE_JSON_H
#define DOLTLITE_JSON_H

#include "sqliteInt.h"

#define DOLTLITE_JSON_MAX_DEPTH 1000

/* Decoded JSON value types. */
#define DLJSON_NULL   0
#define DLJSON_TRUE   1
#define DLJSON_FALSE  2
#define DLJSON_INT    3
#define DLJSON_FLOAT  4
#define DLJSON_STRING 5
#define DLJSON_ARRAY  6
#define DLJSON_OBJECT 7

/* SQLite JSONB wire element types (matching src/json.c). */
#define DLJSONB_NULL    0
#define DLJSONB_TRUE    1
#define DLJSONB_FALSE   2
#define DLJSONB_INT     3
#define DLJSONB_INT5    4
#define DLJSONB_FLOAT   5
#define DLJSONB_FLOAT5  6
#define DLJSONB_TEXT    7
#define DLJSONB_TEXTJ   8
#define DLJSONB_TEXT5   9
#define DLJSONB_TEXTRAW 10
#define DLJSONB_ARRAY   11
#define DLJSONB_OBJECT  12

typedef struct DoltliteJsonMember DoltliteJsonMember;
struct DoltliteJsonMember {
  int iKeyOff;
  int nKey;
  int iVal;
};

typedef struct DoltliteJsonNode DoltliteJsonNode;
struct DoltliteJsonNode {
  u8 eType;
  const u8 *pRawJsonb;
  int nRawJsonb;
  union {
    i64 iVal;
    double rVal;
    struct {
      int iOff;
      int nLen;
    } str;
    struct {
      int iFirst;
      int nElem;
    } arr;
    struct {
      int iFirst;
      int nMember;
    } obj;
  } u;
};

typedef struct DoltliteJsonDoc DoltliteJsonDoc;
struct DoltliteJsonDoc {
  DoltliteJsonNode *aNode;
  int nNode;
  int nNodeAlloc;
  int *aElem;
  int nElem;
  int nElemAlloc;
  DoltliteJsonMember *aMember;
  int nMember;
  int nMemberAlloc;
  char *zStr;
  int nStr;
  int nStrAlloc;
  int iRoot;
};

typedef struct DoltliteJsonBuf DoltliteJsonBuf;
struct DoltliteJsonBuf {
  u8 *a;
  int n;
  int nAlloc;
  int rc;
};

void doltliteJsonDocInit(DoltliteJsonDoc *pDoc);
void doltliteJsonDocFree(DoltliteJsonDoc *pDoc);

/* Parse RFC-8259 JSON text or SQLite JSONB blob into pDoc.
** Returns SQLITE_OK on success, SQLITE_NOMEM on OOM, SQLITE_ERROR on
** malformed input or depth exceeding DOLTLITE_JSON_MAX_DEPTH. */
int doltliteJsonParseText(const char *zJson, int nJson, DoltliteJsonDoc *pDoc);
int doltliteJsonParseJsonb(const u8 *pBlob, int nBlob, DoltliteJsonDoc *pDoc);
int doltliteJsonParseValue(sqlite3_value *pVal, DoltliteJsonDoc *pDoc);

/* Lexicographic unsigned-byte comparison for JSON object keys. */
int doltliteJsonKeyCmp(const char *zA, int nA, const char *zB, int nB);

/* Canonical semantic equality with O(len) JSONB raw-slice fast path. */
int doltliteJsonEqual(
  const DoltliteJsonDoc *pA, int iA,
  const DoltliteJsonDoc *pB, int iB
);

/* Emit canonical compact RFC-8259 JSON text into pOut. */
int doltliteJsonEmitText(
  const DoltliteJsonDoc *pDoc, int iNode, sqlite3_str *pOut
);
void doltliteJsonEmitStringText(const char *z, int n, sqlite3_str *pOut);

/* JSONB growable output buffer helpers shared by emit and merge. */
void doltliteJsonBufFree(DoltliteJsonBuf *pBuf);
void doltliteJsonbAppendString(DoltliteJsonBuf *pBuf, const char *z, int n);
int doltliteJsonbBeginContainer(DoltliteJsonBuf *pBuf, u8 eType);
void doltliteJsonbEndContainer(DoltliteJsonBuf *pBuf, int iStart);
int doltliteJsonEmitJsonbNode(
  const DoltliteJsonDoc *pDoc, int iNode, DoltliteJsonBuf *pBuf
);

/* Attempt key-level JSON 3-way merge (or convergent semantic equality) for a
** conflicting cell. Sets *pbMerged=1 when resolved; when *ppOut!=0, caller
** owns *ppOut (with *pOutSt and *pOutLen). When *pbMerged=1 and *ppOut==0, ours
** won as-is (convergent edit). */
int doltliteMergeJsonCell(
  Table *pTab, int iField,
  int bHasBase, u64 stB, const u8 *pRecB, int offB, int lenB,
  u64 stO, const u8 *pRecO, int offO, int lenO,
  u64 stT, const u8 *pRecT, int offT, int lenT,
  int *pbMerged, u8 **ppOut, u64 *pOutSt, int *pOutLen
);

#endif /* DOLTLITE_JSON_H */
