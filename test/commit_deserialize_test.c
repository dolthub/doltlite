/* Bounds checks for the commit-chunk deserializer. Commit chunks are
** content-addressed only by hash, not by internal layout, so a corrupt or
** crafted chunk can carry a length prefix that runs past the buffer. Each
** case places the crafted buffer against a PROT_NONE guard page, so a read
** past the final byte faults instead of silently over-reading: an unfixed
** deserializer crashes here, a fixed one returns SQLITE_CORRUPT. */

#ifdef DOLTLITE_PROLLY

#include "doltlite_commit.h"
#include "prolly_chunk_walk.h"
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <sys/mman.h>
#include <unistd.h>

static int failures = 0;

/* Return a pointer to an nData-byte region whose last byte abuts a
** PROT_NONE page, so any access at data[nData] or beyond faults. */
static u8 *guardedBuffer(int nData, void **ppMap, long *pMapLen){
  long pg = sysconf(_SC_PAGESIZE);
  long mapLen = pg * 2;
  u8 *base = mmap(0, mapLen, PROT_READ|PROT_WRITE, MAP_ANON|MAP_PRIVATE, -1, 0);
  if( base==MAP_FAILED ){ perror("mmap"); exit(2); }
  if( mprotect(base+pg, pg, PROT_NONE)!=0 ){ perror("mprotect"); exit(2); }
  *ppMap = base;
  *pMapLen = mapLen;
  return base + pg - nData;
}

static void expectCorrupt(const char *label, const u8 *tmpl, int nData){
  void *pMap; long mapLen;
  u8 *data = guardedBuffer(nData, &pMap, &mapLen);
  DoltliteCommit c;
  int rc;
  memcpy(data, tmpl, nData);
  rc = doltliteCommitDeserialize(data, nData, &c);
  if( rc!=SQLITE_CORRUPT ){
    fprintf(stderr, "FAIL %s: expected SQLITE_CORRUPT(%d), got %d\n",
            label, SQLITE_CORRUPT, rc);
    doltliteCommitClear(&c);
    failures++;
  }else{
    printf("ok %s -> SQLITE_CORRUPT\n", label);
  }
  munmap(pMap, mapLen);
}

/* Header up to and including the timestamp for a 0-parent commit; the
** minimum size the length-prefix bounds check requires is 19+H. */
static int fillHeader(u8 *buf){
  int H = PROLLY_HASH_SIZE;
  int off = 0;
  buf[off++] = DOLTLITE_COMMIT_MAGIC0;
  buf[off++] = DOLTLITE_COMMIT_MAGIC1;
  buf[off++] = DOLTLITE_COMMIT_MAGIC2;
  buf[off++] = DOLTLITE_COMMIT_V3;
  buf[off++] = 0;                    /* nParents */
  memset(buf+off, 0xAB, H); off += H;/* catalogHash */
  memset(buf+off, 0, 8); off += 8;   /* timestamp */
  return off;                        /* 13+H */
}

static void testValidRoundTrip(void){
  DoltliteCommit in, out;
  u8 *buf = 0;
  int n = 0, rc;
  memset(&in, 0, sizeof(in));
  memset(in.catalogHash.data, 0x11, PROLLY_HASH_SIZE);
  in.timestamp = 123456789;
  in.iMillis = 987;
  in.zName = "alice";
  in.zEmail = "alice@example.com";
  in.zMessage = "a commit message";
  rc = doltliteCommitSerialize(&in, &buf, &n);
  if( rc!=SQLITE_OK ){ fprintf(stderr,"FAIL roundtrip: serialize rc=%d\n",rc); failures++; return; }
  rc = doltliteCommitDeserialize(buf, n, &out);
  if( rc!=SQLITE_OK
   || strcmp(out.zName,"alice")!=0
   || strcmp(out.zEmail,"alice@example.com")!=0
   || strcmp(out.zMessage,"a commit message")!=0
   || out.timestamp!=123456789 || out.iMillis!=987 || out.nSignature!=0 ){
    fprintf(stderr,"FAIL roundtrip: rc=%d name=%s email=%s msg=%s ts=%lld\n",
            rc, out.zName?out.zName:"(null)", out.zEmail?out.zEmail:"(null)",
            out.zMessage?out.zMessage:"(null)", (long long)out.timestamp);
    failures++;
  }else{
    printf("ok valid round-trip\n");
  }
  doltliteCommitClear(&out);
  sqlite3_free(buf);
}

/* A signature round-trips, leaves the signed payload unchanged, and negative
** times keep their sub-second part. */
static void testSignatureAndPayload(void){
  DoltliteCommit in, out;
  u8 *buf = 0, *bare = 0, *payload = 0;
  int n = 0, nBare = 0, nPayload = 0, rc;
  static u8 aSig[] = "-----BEGIN PGP SIGNATURE-----";
  memset(&in, 0, sizeof(in));
  in.timestamp = -5;
  in.iMillis = 250;
  in.zName = "a"; in.zEmail = "b"; in.zMessage = "c";
  rc = doltliteCommitSerialize(&in, &bare, &nBare);
  in.aSignature = aSig;
  in.nSignature = (int)sizeof(aSig);
  if( rc==SQLITE_OK ) rc = doltliteCommitSerialize(&in, &buf, &n);
  if( rc==SQLITE_OK ) rc = doltliteCommitSignedPayload(&in, &payload, &nPayload);
  if( rc==SQLITE_OK ) rc = doltliteCommitDeserialize(buf, n, &out);
  if( rc!=SQLITE_OK
   || out.nSignature!=(int)sizeof(aSig)
   || memcmp(out.aSignature, aSig, sizeof(aSig))!=0
   || out.timestamp!=-5 || out.iMillis!=250
   || n!=nBare+5+(int)sizeof(aSig)
   || nPayload!=nBare || memcmp(payload, bare, nBare)!=0 ){
    fprintf(stderr, "FAIL signature round-trip: rc=%d\n", rc);
    failures++;
  }else{
    printf("ok signature round-trip\n");
    /* An extension a reader may not skip, and one out of order. */
    buf[nBare] = 0x01;
    expectCorrupt("unknown_required_extension", buf, n);
    buf[nBare] = DOLTLITE_COMMIT_EXT_SIGNATURE;
    expectCorrupt("truncated_extension", buf, n-1);
    doltliteCommitClear(&out);
  }
  sqlite3_free(buf);
  sqlite3_free(bare);
  sqlite3_free(payload);
}

/* An extension this reader does not know is still part of the record: what
** was signed includes it, and writing the commit back keeps it. */
static void testUnknownExtensionKept(void){
  DoltliteCommit in, out;
  u8 *buf = 0, *ext = 0, *back = 0, *payload = 0;
  int n = 0, nBack = 0, nPayload = 0, nBare, rc;
  static u8 aSig[] = "sig";
  static const u8 aExt[] = {0x82, 3, 0, 0, 0, 'x', 'y', 'z'};
  memset(&in, 0, sizeof(in));
  memset(&out, 0, sizeof(out));
  in.timestamp = 7;
  in.zName = "a"; in.zEmail = "b"; in.zMessage = "c";
  in.aSignature = aSig;
  in.nSignature = (int)sizeof(aSig);
  rc = doltliteCommitSerialize(&in, &buf, &n);
  nBare = n - 5 - (int)sizeof(aSig);
  ext = malloc(n + sizeof(aExt));
  if( rc==SQLITE_OK ){
    memcpy(ext, buf, n);
    memcpy(ext+n, aExt, sizeof(aExt));
    rc = doltliteCommitDeserialize(ext, n+(int)sizeof(aExt), &out);
  }
  if( rc==SQLITE_OK ) rc = doltliteCommitSerialize(&out, &back, &nBack);
  if( rc==SQLITE_OK ) rc = doltliteCommitSignedPayload(&out, &payload, &nPayload);
  if( rc!=SQLITE_OK
   || nBack!=n+(int)sizeof(aExt) || memcmp(back, ext, nBack)!=0
   || nPayload!=nBare+(int)sizeof(aExt)
   || memcmp(payload, ext, nBare)!=0
   || memcmp(payload+nBare, aExt, sizeof(aExt))!=0 ){
    fprintf(stderr, "FAIL unknown extension kept: rc=%d\n", rc);
    failures++;
  }else{
    printf("ok unknown extension kept\n");
  }
  doltliteCommitClear(&out);
  free(ext);
  sqlite3_free(buf);
  sqlite3_free(back);
  sqlite3_free(payload);
}

static int countAddrCb(void *pCtx, const ProllyHash *pHash){
  if( pHash->data[0]==0xAB ) (*(int*)pCtx)++;
  return SQLITE_OK;
}

/* An extension this reader does not know, marked as holding addresses, has
** them walked; one whose count overruns it is refused. */
static void testUnknownExtensionAddrs(void){
  DoltliteCommit in;
  u8 *buf = 0, *ext = 0;
  int n = 0, nSeen = 0, nExt = 5 + 1 + 2*PROLLY_HASH_SIZE + 3, rc;
  memset(&in, 0, sizeof(in));
  in.timestamp = 7;
  in.zName = "a"; in.zEmail = "b"; in.zMessage = "c";
  rc = doltliteCommitSerialize(&in, &buf, &n);
  ext = malloc(n + nExt);
  if( rc==SQLITE_OK ){
    u8 *q = ext + n;
    memcpy(ext, buf, n);
    q[0] = 0xC2;
    q[1] = (u8)(nExt-5); q[2] = 0; q[3] = 0; q[4] = 0;
    q[5] = 2;
    memset(q+6, 0xAB, 2*PROLLY_HASH_SIZE);
    memset(q+6+2*PROLLY_HASH_SIZE, 'x', 3);
    rc = doltliteEnumerateChunkChildren(ext, n+nExt, countAddrCb, &nSeen);
  }
  if( rc!=SQLITE_OK || nSeen!=2 ){
    fprintf(stderr, "FAIL unknown extension addresses: rc=%d seen=%d\n",
            rc, nSeen);
    failures++;
  }else{
    printf("ok unknown extension addresses\n");
    ext[n+5] = 3;
    expectCorrupt("extension_address_count_overruns", ext, n+nExt);
  }
  free(ext);
  sqlite3_free(buf);
}

/* The closure field round-trips, is part of what a signature covers, and is
** refused when it disagrees with the parent list. */
static void testClosure(void){
  DoltliteCommit in, out;
  u8 *buf = 0, *payload = 0;
  int n = 0, nPayload = 0, rc;
  memset(&in, 0, sizeof(in));
  in.zName = "a"; in.zEmail = "b"; in.zMessage = "c";
  in.nParents = 1;
  memset(in.aParents[0].data, 0x11, PROLLY_HASH_SIZE);
  in.parentHash = in.aParents[0];
  in.bClosure = 1;
  in.height = 7;
  memset(in.closure.data, 0x22, PROLLY_HASH_SIZE);
  rc = doltliteCommitSerialize(&in, &buf, &n);
  if( rc==SQLITE_OK ) rc = doltliteCommitSignedPayload(&in, &payload, &nPayload);
  if( rc==SQLITE_OK ) rc = doltliteCommitDeserialize(buf, n, &out);
  if( rc!=SQLITE_OK || !out.bClosure || out.height!=7
   || memcmp(out.closure.data, in.closure.data, PROLLY_HASH_SIZE)!=0
   || nPayload!=n || memcmp(payload, buf, n)!=0 ){
    fprintf(stderr, "FAIL closure round-trip: rc=%d\n", rc);
    failures++;
  }else{
    int iHeight = n - DOLTLITE_COMMIT_CLOSURE_SIZE;
    printf("ok closure round-trip\n");
    doltliteCommitClear(&out);
    buf[iHeight] = 1;
    expectCorrupt("closure_height_of_a_root_on_a_child", buf, n);
    buf[iHeight] = 0;
    expectCorrupt("closure_height_zero", buf, n);
    buf[iHeight] = 7;
    memset(buf+iHeight+8, 0, PROLLY_HASH_SIZE);
    expectCorrupt("closure_empty_on_a_child", buf, n);
    buf[iHeight-4] = DOLTLITE_COMMIT_CLOSURE_SIZE-1;
    expectCorrupt("closure_wrong_length", buf, n-1);
  }
  sqlite3_free(buf);
  sqlite3_free(payload);
  buf = 0;
  in.nParents = 0;
  memset(&in.parentHash, 0, sizeof(in.parentHash));
  in.height = 2;
  memset(&in.closure, 0, sizeof(in.closure));
  rc = doltliteCommitSerialize(&in, &buf, &n);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL closure root: serialize rc=%d\n", rc);
    failures++;
  }else{
    expectCorrupt("closure_height_of_a_child_on_a_root", buf, n);
  }
  sqlite3_free(buf);
}

static void testTrailingByte(void){
  DoltliteCommit in;
  u8 *buf = 0;
  u8 *pNew;
  int n = 0;
  int rc;

  memset(&in, 0, sizeof(in));
  in.zName = "alice";
  in.zEmail = "alice@example.com";
  in.zMessage = "message";
  rc = doltliteCommitSerialize(&in, &buf, &n);
  if( rc!=SQLITE_OK ){
    fprintf(stderr, "FAIL trailing_byte: serialize rc=%d\n", rc);
    failures++;
    return;
  }
  pNew = sqlite3_realloc(buf, n + 1);
  if( !pNew ){
    fprintf(stderr, "FAIL trailing_byte: realloc\n");
    failures++;
    sqlite3_free(buf);
    return;
  }
  buf = pNew;
  buf[n] = 0;
  expectCorrupt("trailing_byte", buf, n + 1);
  sqlite3_free(buf);
}

int main(void){
  int H = PROLLY_HASH_SIZE;
  int nData = 19 + H;               /* minimum that clears the header check */
  u8 *tmpl = malloc(nData);
  int off;

  testValidRoundTrip();
  testSignatureAndPayload();
  testClosure();
  testUnknownExtensionKept();
  testUnknownExtensionAddrs();
  testTrailingByte();

  /* Truncated after a non-empty name: the email length prefix would be read
  ** at data[nData]. */
  off = fillHeader(tmpl);
  tmpl[off++] = 4; tmpl[off++] = 0;  /* nName = 4 */
  memset(tmpl+off, 'x', 4); off += 4;/* name body reaches exactly nData */
  expectCorrupt("trunc_before_email_len", tmpl, nData);

  /* Truncated after name+empty email: the message length prefix would be
  ** read at data[nData]. */
  off = fillHeader(tmpl);
  tmpl[off++] = 2; tmpl[off++] = 0;  /* nName = 2 */
  memset(tmpl+off, 'y', 2); off += 2;/* name body */
  tmpl[off++] = 0; tmpl[off++] = 0;  /* nEmail = 0, reaches exactly nData */
  expectCorrupt("trunc_before_msg_len", tmpl, nData);

  free(tmpl);
  if( failures ){
    fprintf(stderr, "commit_deserialize_test: %d failure(s)\n", failures);
    return 1;
  }
  printf("commit_deserialize_test: all passed\n");
  return 0;
}

#else
int main(void){ return 0; }
#endif
