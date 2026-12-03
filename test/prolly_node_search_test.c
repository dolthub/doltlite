#include "prolly_node.h"
#include "prolly_check.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "lib/test_tmpdir.h"
#include <stdio.h>
#include <string.h>

static int nPass;
static int nFail;

static void check(const char *zName, int ok){
  if( ok ){
    nPass++;
  }else{
    fprintf(stderr, "FAIL: %s\n", zName);
    nFail++;
  }
}

static void search(const ProllyNode *pNode, const u8 *pKey, int nKey){
  int expected = 0;
  int expectedRes = -1;
  int actualRes;
  int actual;
  int i;
  for(i=0; i<pNode->nItems; i++){
    const u8 *pStored;
    int nStored;
    int c;
    prollyNodeKey(pNode, i, &pStored, &nStored);
    c = memcmp(pKey, pStored, MIN(nKey, nStored));
    if( c==0 ) c = nKey-nStored;
    expected = i;
    expectedRes = c<0 ? -1 : c>0;
    if( c<=0 ) break;
  }
  actual = prollyNodeSearchBlob(pNode, pKey, nKey, &actualRes, 0);
  check("search matches linear comparison",
        actual==expected && actualRes==expectedRes);
}

static void testKeys(int nPrefix, int nItems){
  ProllyNodeBuilder builder;
  ProllyNode node;
  u8 key[1100];
  u8 *pData = 0;
  int nData = 0;
  int rc;
  int i, j, k;
  static const u8 bytes[] = {0, 0x7f, 0x80, 0xff};

  if( nItems==0 ){
    memset(key, 0, 8);
    PROLLY_PUT_U32(key, PROLLY_NODE_MAGIC);
    key[7] = PROLLY_NODE_BLOBKEY;
    check("parse empty node", prollyNodeParse(&node, key, 8)==SQLITE_OK);
    search(&node, (const u8*)"", 0);
    search(&node, (const u8*)"key", 3);
    return;
  }
  prollyNodeBuilderInit(&builder, 0, PROLLY_NODE_BLOBKEY);
  check("add empty key", prollyNodeBuilderAdd(&builder,
        (const u8*)"", 0, (const u8*)"v", 1)==SQLITE_OK);
  for(i=0; i<nItems; i++){
    memset(key, 0x80, sizeof(key));
    key[nPrefix] = (u8)(i*2);
    rc = prollyNodeBuilderAdd(&builder, key, nPrefix+1+i%9,
                             (const u8*)"v", 1);
    check("add key", rc==SQLITE_OK);
  }
  rc = prollyNodeBuilderFinish(&builder, &pData, &nData);
  check("finish node", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = prollyNodeParse(&node, pData, nData);
    check("parse node", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      search(&node, (const u8*)"", 0);
      for(i=0; i<node.nItems; i++){
        const u8 *pStored;
        int nStored;
        prollyNodeKey(&node, i, &pStored, &nStored);
        memcpy(key, pStored, nStored);
        key[nStored] = 0;
        for(j=0; j<=nStored+1; j++) search(&node, key, j);
        for(j=0; j<nStored; j++){
          for(k=0; k<(int)sizeof(bytes); k++){
            key[j] = bytes[k];
            search(&node, key, nStored);
          }
          key[j] = pStored[j];
        }
      }
    }
  }
  sqlite3_free(pData);
  prollyNodeBuilderFree(&builder);
}

static void testFinishSparseOverflow(void){
  ProllyNodeBuilder builder;
  ProllyNode node;
  u8 key[8];
  u8 val[1] = {0x42};
  u8 *pData = 0;
  int nData = 0;
  i64 nZero = 0;
  int rc;
  const i64 maxAllowedZeroTail = (i64)0x7fffffff - 8 - 16 - 8 - 1;

  memset(key, 0x11, sizeof(key));

  prollyNodeBuilderInit(&builder, 0, PROLLY_NODE_INTKEY);
  rc = prollyNodeBuilderAddZeroTail(&builder, key, 8, val, 1,
                                    (i64)0x7fffffff - 1);
  check("add_zero_tail_large", rc==SQLITE_OK);
  rc = prollyNodeBuilderFinishSparse(&builder, &pData, &nData, &nZero);
  check("finish_sparse_overflow_toobig",
        rc==SQLITE_TOOBIG && pData==0 && nData==0 && nZero==0);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&builder);

  pData = 0;
  nData = 0;
  nZero = 0;
  prollyNodeBuilderInit(&builder, 0, PROLLY_NODE_INTKEY);
  rc = prollyNodeBuilderAddZeroTail(&builder, key, 8, val, 1,
                                    maxAllowedZeroTail + 1);
  check("add_zero_tail_max_plus_one", rc==SQLITE_OK);
  rc = prollyNodeBuilderFinishSparse(&builder, &pData, &nData, &nZero);
  check("finish_sparse_max_plus_one_toobig",
        rc==SQLITE_TOOBIG && pData==0 && nData==0 && nZero==0);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&builder);

  pData = 0;
  nData = 0;
  nZero = 0;
  prollyNodeBuilderInit(&builder, 0, PROLLY_NODE_INTKEY);
  rc = prollyNodeBuilderAddZeroTail(&builder, key, 8, val, 1,
                                    maxAllowedZeroTail);
  check("add_zero_tail_exact_max", rc==SQLITE_OK);
  rc = prollyNodeBuilderFinishSparse(&builder, &pData, &nData, &nZero);
  check("finish_sparse_exact_max_ok",
        rc==SQLITE_OK && pData!=0 && nData==0x7fffffff
        && nZero==maxAllowedZeroTail);
  if( rc==SQLITE_OK ){
    rc = prollyNodeParseSparse(&node, pData, nData, nData - (int)nZero);
    check("parse_sparse_exact_max_ok", rc==SQLITE_OK && node.nItems==1);
  }
  sqlite3_free(pData);
  prollyNodeBuilderFree(&builder);

  prollyNodeBuilderInit(&builder, 0, PROLLY_NODE_INTKEY);
  rc = prollyNodeBuilderAddZeroTail(&builder, key, 8, val, 1,
                                    (i64)0x7fffffffffffffffLL);
  check("add_zero_tail_i64_max_nomem", rc==SQLITE_NOMEM);
  rc = prollyNodeBuilderAddZeroTail(&builder, key, 8, val, -1, 16);
  check("add_zero_tail_neg_prefix_nomem", rc==SQLITE_NOMEM);
  prollyNodeBuilderFree(&builder);
}

#ifdef DOLTLITE_PROLLY_CHECK
static void testProllyCheckSparseAndNullErr(void){
  static const u8 aCorruptPrefix[7] = {
    0xde, 0xad, 0xbe, 0xef, 0x02, 0x03, 0x04
  };
  static const int aPhysLen[4] = { 0, 4, 5, 7 };
  sqlite3_vfs *pVfs = sqlite3_vfs_find(0);
  const char *zPath = DOLTLITE_TEST_TMPDIR "/prolly_check_sparse_test.db";
  ChunkStore cs;
  ProllyHash h;
  u8 aEmptyNode[8];
  char *zErr = 0;
  int rc;
  int i;

  check("prolly_check_vfs", pVfs!=0);
  if( !pVfs ) return;
  pVfs->xDelete(pVfs, zPath, 0);

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, pVfs, zPath,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
  check("prolly_check_store_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* Missing root hash with NULL pzErr must fail cleanly without crashing. */
  memset(&h, 0xab, sizeof(h));
  rc = prollyCheckTree(&cs, &h, PROLLY_NODE_INTKEY, 0);
  check("prolly_check_missing_null_err", rc!=SQLITE_OK);

  /* Corrupt sparse chunks with nData >= 8 and nDataPhys < 8 must not
  ** over-read pData when formatting parse failure diagnostics, and must
  ** also handle NULL pzErr cleanly. */
  for(i=0; i<4; i++){
    int nPhys = aPhysLen[i];
    i64 nZeroTail = 16 - nPhys;
    rc = chunkStorePutSparse(&cs, aCorruptPrefix, nPhys, nZeroTail, &h);
    check("prolly_check_put_sparse", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) continue;

    zErr = 0;
    rc = prollyCheckTree(&cs, &h, PROLLY_NODE_INTKEY, &zErr);
    check("prolly_check_sparse_corrupt_err", rc==SQLITE_CORRUPT && zErr!=0);
    sqlite3_free(zErr);

    rc = prollyCheckTree(&cs, &h, PROLLY_NODE_INTKEY, 0);
    check("prolly_check_sparse_corrupt_null_err", rc==SQLITE_CORRUPT);
  }

  /* Empty node (nItems == 0) with NULL pzErr must return SQLITE_CORRUPT. */
  memset(aEmptyNode, 0, sizeof(aEmptyNode));
  PROLLY_PUT_U32(aEmptyNode, PROLLY_NODE_MAGIC);
  aEmptyNode[7] = PROLLY_NODE_INTKEY;
  rc = chunkStorePut(&cs, aEmptyNode, sizeof(aEmptyNode), &h);
  check("prolly_check_put_empty_node", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = prollyCheckTree(&cs, &h, PROLLY_NODE_INTKEY, 0);
    check("prolly_check_empty_node_null_err", rc==SQLITE_CORRUPT);
  }

  chunkStoreClose(&cs);
  pVfs->xDelete(pVfs, zPath, 0);
}

static int putIntLeaf2(ChunkStore *pCs, i64 k0, i64 k1, ProllyHash *pOut){
  ProllyNodeBuilder b;
  u8 aKey[8];
  u8 v[1] = { 'v' };
  u8 *pData = 0;
  int nData = 0;
  int rc;

  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  prollyEncodeIntKey(k0, aKey);
  rc = prollyNodeBuilderAdd(&b, aKey, 8, v, 1);
  if( rc==SQLITE_OK ){
    prollyEncodeIntKey(k1, aKey);
    rc = prollyNodeBuilderAdd(&b, aKey, 8, v, 1);
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  if( rc==SQLITE_OK ) rc = chunkStorePut(pCs, pData, nData, pOut);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int putBlobLeaf2(ChunkStore *pCs, const char *z0, const char *z1,
                        ProllyHash *pOut){
  ProllyNodeBuilder b;
  u8 v[1] = { 'v' };
  u8 *pData = 0;
  int nData = 0;
  int rc;

  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
  rc = prollyNodeBuilderAdd(&b, (const u8*)z0, (int)strlen(z0), v, 1);
  if( rc==SQLITE_OK ){
    rc = prollyNodeBuilderAdd(&b, (const u8*)z1, (int)strlen(z1), v, 1);
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  if( rc==SQLITE_OK ) rc = chunkStorePut(pCs, pData, nData, pOut);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int putIntInternal2(ChunkStore *pCs, u8 level, int withCounts,
                           i64 k0, const ProllyHash *h0, u64 c0,
                           i64 k1, const ProllyHash *h1, u64 c1,
                           ProllyHash *pOut){
  ProllyNodeBuilder b;
  u8 aKey[8];
  u8 *pData = 0;
  int nData = 0;
  int rc;

  prollyNodeBuilderInit(&b, level, PROLLY_NODE_INTKEY);
  prollyEncodeIntKey(k0, aKey);
  rc = withCounts
     ? prollyNodeBuilderAddWithCount(&b, aKey, 8, h0->data, PROLLY_HASH_SIZE, c0)
     : prollyNodeBuilderAdd(&b, aKey, 8, h0->data, PROLLY_HASH_SIZE);
  if( rc==SQLITE_OK ){
    prollyEncodeIntKey(k1, aKey);
    rc = withCounts
       ? prollyNodeBuilderAddWithCount(&b, aKey, 8, h1->data, PROLLY_HASH_SIZE, c1)
       : prollyNodeBuilderAdd(&b, aKey, 8, h1->data, PROLLY_HASH_SIZE);
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  if( rc==SQLITE_OK ) rc = chunkStorePut(pCs, pData, nData, pOut);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int putBlobInternal2(ChunkStore *pCs, u8 level,
                            const char *z0, const ProllyHash *h0,
                            const char *z1, const ProllyHash *h1,
                            ProllyHash *pOut){
  ProllyNodeBuilder b;
  u8 *pData = 0;
  int nData = 0;
  int rc;

  prollyNodeBuilderInit(&b, level, PROLLY_NODE_BLOBKEY);
  rc = prollyNodeBuilderAdd(&b, (const u8*)z0, (int)strlen(z0),
                            h0->data, PROLLY_HASH_SIZE);
  if( rc==SQLITE_OK ){
    rc = prollyNodeBuilderAdd(&b, (const u8*)z1, (int)strlen(z1),
                              h1->data, PROLLY_HASH_SIZE);
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  if( rc==SQLITE_OK ) rc = chunkStorePut(pCs, pData, nData, pOut);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static int putIntInternal1(ChunkStore *pCs, u8 level,
                           i64 k0, const ProllyHash *h0, u64 c0,
                           ProllyHash *pOut){
  ProllyNodeBuilder b;
  u8 aKey[8];
  u8 *pData = 0;
  int nData = 0;
  int rc;

  prollyNodeBuilderInit(&b, level, PROLLY_NODE_INTKEY);
  prollyEncodeIntKey(k0, aKey);
  rc = prollyNodeBuilderAddWithCount(&b, aKey, 8, h0->data, PROLLY_HASH_SIZE, c0);
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  if( rc==SQLITE_OK ) rc = chunkStorePut(pCs, pData, nData, pOut);
  sqlite3_free(pData);
  prollyNodeBuilderFree(&b);
  return rc;
}

static void testProllyCheckCrossSubtreeAndCountsAndDepth(void){
  ChunkStore cs;
  ProllyHash leafA, leafB, leafOverlap, leafDup, leafC, leafCOverlap, leafD;
  ProllyHash int0, int1Valid, int1Overlap, root;
  ProllyHash bLeaf0, bLeafOverlap, bRoot;
  ProllyHash chainHash;
  char *zErr = 0;
  int rc;
  int lvl;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0);
  check("prolly_check_mem_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;

  /* #6293: 2-level INTKEY valid, overlapping [1,10]+[5,20], and duplicate [1,10]+[10,20] */
  check("put_leaf_1_10", putIntLeaf2(&cs, 1, 10, &leafA)==SQLITE_OK);
  check("put_leaf_11_20", putIntLeaf2(&cs, 11, 20, &leafB)==SQLITE_OK);
  check("put_leaf_5_20", putIntLeaf2(&cs, 5, 20, &leafOverlap)==SQLITE_OK);
  check("put_leaf_10_20", putIntLeaf2(&cs, 10, 20, &leafDup)==SQLITE_OK);

  check("put_valid_2lvl_root",
        putIntInternal2(&cs, 1, 0, 10, &leafA, 0, 20, &leafB, 0, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_valid_2lvl_ok", rc==SQLITE_OK && zErr==0);
  sqlite3_free(zErr);

  check("put_overlap_2lvl_root",
        putIntInternal2(&cs, 1, 0, 10, &leafA, 0, 20, &leafOverlap, 0, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_overlap_2lvl_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);
  check("check_overlap_2lvl_null_err",
        prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, 0)==SQLITE_CORRUPT);

  check("put_dup_boundary_2lvl_root",
        putIntInternal2(&cs, 1, 0, 10, &leafA, 0, 20, &leafDup, 0, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_dup_boundary_2lvl_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);

  /* #6293: 3-level INTKEY cross-subtree overlap (internal node must propagate
  ** leftmost leaf's first key, not its own first separator key) */
  check("put_leaf_21_30", putIntLeaf2(&cs, 21, 30, &leafC)==SQLITE_OK);
  check("put_leaf_15_30", putIntLeaf2(&cs, 15, 30, &leafCOverlap)==SQLITE_OK);
  check("put_leaf_31_40", putIntLeaf2(&cs, 31, 40, &leafD)==SQLITE_OK);
  check("put_int0_valid",
        putIntInternal2(&cs, 1, 1, 10, &leafA, 2, 20, &leafB, 2, &int0)==SQLITE_OK);
  check("put_int1_valid",
        putIntInternal2(&cs, 1, 1, 30, &leafC, 2, 40, &leafD, 2, &int1Valid)==SQLITE_OK);
  check("put_int1_overlap",
        putIntInternal2(&cs, 1, 1, 30, &leafCOverlap, 2, 40, &leafD, 2, &int1Overlap)==SQLITE_OK);

  check("put_3lvl_valid_root",
        putIntInternal2(&cs, 2, 1, 20, &int0, 4, 40, &int1Valid, 4, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_3lvl_valid_ok", rc==SQLITE_OK && zErr==0);
  sqlite3_free(zErr);

  check("put_3lvl_overlap_root",
        putIntInternal2(&cs, 2, 1, 20, &int0, 4, 40, &int1Overlap, 4, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_3lvl_overlap_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);

  /* #6293: BLOBKEY overlapping sibling ranges */
  check("put_blob_leaf_a_m", putBlobLeaf2(&cs, "a", "m", &bLeaf0)==SQLITE_OK);
  check("put_blob_leaf_f_z", putBlobLeaf2(&cs, "f", "z", &bLeafOverlap)==SQLITE_OK);
  check("put_blob_overlap_root",
        putBlobInternal2(&cs, 1, "m", &bLeaf0, "z", &bLeafOverlap, &bRoot)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &bRoot, PROLLY_NODE_BLOBKEY, &zErr);
  check("check_blob_overlap_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);

  /* #6303: PROLLY_NODE_SUBTREE_COUNTS verification (valid vs off-by-1) */
  check("put_counts_valid_root",
        putIntInternal2(&cs, 1, 1, 10, &leafA, 2, 20, &leafB, 2, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_counts_valid_ok", rc==SQLITE_OK && zErr==0);
  sqlite3_free(zErr);

  check("put_counts_bad_hi_root",
        putIntInternal2(&cs, 1, 1, 10, &leafA, 2, 20, &leafB, 3, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_counts_off_by_one_hi_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);

  check("put_counts_bad_lo_root",
        putIntInternal2(&cs, 1, 1, 10, &leafA, 1, 20, &leafB, 2, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_counts_off_by_one_lo_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);

  check("put_3lvl_bad_count_root",
        putIntInternal2(&cs, 2, 1, 20, &int0, 4, 40, &int1Valid, 5, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_3lvl_bad_count_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);

  /* #6303: PROLLY_CURSOR_MAX_DEPTH boundary (level 19 ok, level 20 corrupt) */
  chainHash = leafA;
  for(lvl=1; lvl<PROLLY_CURSOR_MAX_DEPTH; lvl++){
    ProllyHash nextHash;
    check("put_depth_chain_node",
          putIntInternal1(&cs, (u8)lvl, 10, &chainHash, 2, &nextHash)==SQLITE_OK);
    chainHash = nextHash;
  }
  zErr = 0;
  rc = prollyCheckTree(&cs, &chainHash, PROLLY_NODE_INTKEY, &zErr);
  check("check_max_valid_depth_ok", rc==SQLITE_OK && zErr==0);
  sqlite3_free(zErr);

  check("put_excess_depth_root",
        putIntInternal1(&cs, (u8)PROLLY_CURSOR_MAX_DEPTH, 10, &chainHash, 2, &root)==SQLITE_OK);
  zErr = 0;
  rc = prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, &zErr);
  check("check_excess_depth_corrupt", rc==SQLITE_CORRUPT && zErr!=0);
  sqlite3_free(zErr);
  check("check_excess_depth_null_err",
        prollyCheckTree(&cs, &root, PROLLY_NODE_INTKEY, 0)==SQLITE_CORRUPT);

  chunkStoreClose(&cs);
}
#endif

static void testCursorPrevBofDoesNotWrap(void){
  ChunkStore cs;
  ProllyCache cache;
  ProllyCursor cur;
  ProllyNodeBuilder b;
  ProllyHash leaf0, leaf1, root;
  u8 aKey[8];
  u8 v[1] = { 'v' };
  u8 *pData = 0;
  int nData = 0;
  int rc;
  int res = 99;

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0);
  check("cursor_bof_open_store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  rc = prollyCacheInit(&cache, 8*4096);
  check("cursor_bof_init_cache", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){
    chunkStoreClose(&cs);
    return;
  }

  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  prollyEncodeIntKey(10, aKey);
  check("cursor_bof_add_10", prollyNodeBuilderAdd(&b, aKey, 8, v, 1)==SQLITE_OK);
  prollyEncodeIntKey(20, aKey);
  check("cursor_bof_add_20", prollyNodeBuilderAdd(&b, aKey, 8, v, 1)==SQLITE_OK);
  check("cursor_bof_fin_leaf0", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
  check("cursor_bof_put_leaf0", chunkStorePut(&cs, pData, nData, &leaf0)==SQLITE_OK);
  sqlite3_free(pData);
  pData = 0;
  prollyNodeBuilderFree(&b);

  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  prollyEncodeIntKey(30, aKey);
  check("cursor_bof_add_30", prollyNodeBuilderAdd(&b, aKey, 8, v, 1)==SQLITE_OK);
  prollyEncodeIntKey(40, aKey);
  check("cursor_bof_add_40", prollyNodeBuilderAdd(&b, aKey, 8, v, 1)==SQLITE_OK);
  check("cursor_bof_fin_leaf1", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
  check("cursor_bof_put_leaf1", chunkStorePut(&cs, pData, nData, &leaf1)==SQLITE_OK);
  sqlite3_free(pData);
  pData = 0;
  prollyNodeBuilderFree(&b);

  prollyNodeBuilderInit(&b, 1, PROLLY_NODE_INTKEY);
  prollyEncodeIntKey(20, aKey);
  check("cursor_bof_root_0",
        prollyNodeBuilderAdd(&b, aKey, 8, leaf0.data, PROLLY_HASH_SIZE)==SQLITE_OK);
  prollyEncodeIntKey(40, aKey);
  check("cursor_bof_root_1",
        prollyNodeBuilderAdd(&b, aKey, 8, leaf1.data, PROLLY_HASH_SIZE)==SQLITE_OK);
  check("cursor_bof_fin_root", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
  check("cursor_bof_put_root", chunkStorePut(&cs, pData, nData, &root)==SQLITE_OK);
  sqlite3_free(pData);
  pData = 0;
  prollyNodeBuilderFree(&b);

  /* Multi-level tree: First -> Prev -> Prev stays invalid (no wrap to Last). */
  prollyCursorInit(&cur, &cs, &cache, &root, PROLLY_NODE_INTKEY);
  rc = prollyCursorFirst(&cur, &res);
  check("cursor_bof_first_ok",
        rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==10);

  rc = prollyCursorPrev(&cur);
  check("cursor_bof_first_prev_invalid",
        rc==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_INVALID);

  rc = prollyCursorPrev(&cur);
  check("cursor_bof_second_prev_stays_invalid",
        rc==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_INVALID);

  /* Past-end EOF -> Prev still lands on Last. */
  rc = prollyCursorLast(&cur, &res);
  check("cursor_eof_last_ok",
        rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==40);

  rc = prollyCursorNext(&cur);
  check("cursor_eof_next_sets_eof",
        rc==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_EOF);

  rc = prollyCursorPrev(&cur);
  check("cursor_eof_prev_lands_on_last",
        rc==SQLITE_OK && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==40);

  /* Walk all the way back to BOF and ensure extra Prev does not wrap. */
  check("cursor_walk_back_30",
        prollyCursorPrev(&cur)==SQLITE_OK && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==30);
  check("cursor_walk_back_20",
        prollyCursorPrev(&cur)==SQLITE_OK && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==20);
  check("cursor_walk_back_10",
        prollyCursorPrev(&cur)==SQLITE_OK && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==10);
  check("cursor_walk_back_bof",
        prollyCursorPrev(&cur)==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_INVALID);
  check("cursor_walk_back_bof_again",
        prollyCursorPrev(&cur)==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_INVALID);
  prollyCursorClose(&cur);

  /* Single-leaf tree (level 0): First -> Prev -> Prev stays invalid,
  ** Last -> Next -> Prev lands on Last. */
  prollyCursorInit(&cur, &cs, &cache, &leaf0, PROLLY_NODE_INTKEY);
  rc = prollyCursorFirst(&cur, &res);
  check("cursor_leaf_first_ok",
        rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==10);
  check("cursor_leaf_prev_bof",
        prollyCursorPrev(&cur)==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_INVALID);
  check("cursor_leaf_prev_bof_again",
        prollyCursorPrev(&cur)==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_INVALID);
  rc = prollyCursorLast(&cur, &res);
  check("cursor_leaf_last_ok",
        rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==20);
  check("cursor_leaf_next_eof",
        prollyCursorNext(&cur)==SQLITE_OK && !prollyCursorIsValid(&cur)
        && cur.eState==PROLLY_CURSOR_EOF);
  check("cursor_leaf_eof_prev_last",
        prollyCursorPrev(&cur)==SQLITE_OK && prollyCursorIsValid(&cur)
        && prollyCursorIntKey(&cur)==20);
  prollyCursorClose(&cur);

  prollyCacheFree(&cache);
  chunkStoreClose(&cs);
}

static void testCompareKeysNullZeroLen(void){
  static const u8 key[] = { 0x01, 0x02, 0x03 };
  static const u8 key2[] = { 0x01, 0x02, 0x04 };
  static const u8 empty[] = { 0 };

  check("compare_null_vs_nonempty",
        prollyCompareKeys(PROLLY_NODE_BLOBKEY, 0, 0, 0, key, 3, 0) < 0);
  check("compare_nonempty_vs_null",
        prollyCompareKeys(PROLLY_NODE_BLOBKEY, key, 3, 0, 0, 0, 0) > 0);
  check("compare_null_vs_null",
        prollyCompareKeys(PROLLY_NODE_BLOBKEY, 0, 0, 0, 0, 0, 0) == 0);
  check("compare_null_vs_empty",
        prollyCompareKeys(PROLLY_NODE_BLOBKEY, 0, 0, 0, empty, 0, 0) == 0);
  check("compare_empty_vs_null",
        prollyCompareKeys(PROLLY_NODE_BLOBKEY, empty, 0, 0, 0, 0, 0) == 0);
  check("compare_nonempty_order",
        prollyCompareKeys(PROLLY_NODE_BLOBKEY, key, 3, 0, key2, 3, 0) < 0);
  check("compare_nonempty_eq",
        prollyCompareKeys(PROLLY_NODE_BLOBKEY, key, 3, 0, key, 3, 0) == 0);
}

int main(void){
  int i;
  sqlite3_initialize();
  testKeys(0, 0);
  testKeys(0, 1);
  for(i=0; i<=40; i++) testKeys(i, 64);
  for(i=63; i<=73; i++) testKeys(i, 64);
  testKeys(255, 64);
  testKeys(1024, 64);
  testFinishSparseOverflow();
  testCompareKeysNullZeroLen();
  testCursorPrevBofDoesNotWrap();
#ifdef DOLTLITE_PROLLY_CHECK
  testProllyCheckSparseAndNullErr();
  testProllyCheckCrossSubtreeAndCountsAndDepth();
#endif
  printf("%d passed, %d failed\n", nPass, nFail);
  return nFail ? 1 : 0;
}
