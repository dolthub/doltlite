#include <limits.h>
#include "prolly_node.h"
#include "prolly_xxhash.h"
#include "prolly_check.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "lib/c_test_common.h"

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
    c = MIN(nKey, nStored)>0 ? memcmp(pKey, pStored, (size_t)MIN(nKey, nStored)) : 0;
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
    key[7] = PROLLY_NODE_BLOBKEY | PROLLY_NODE_NOVALS;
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
  dlTestRemoveDb(zPath);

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
  aEmptyNode[7] = PROLLY_NODE_INTKEY | PROLLY_NODE_NOVALS;
  rc = chunkStorePut(&cs, aEmptyNode, sizeof(aEmptyNode), &h);
  check("prolly_check_put_empty_node", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = prollyCheckTree(&cs, &h, PROLLY_NODE_INTKEY, 0);
    check("prolly_check_empty_node_null_err", rc==SQLITE_CORRUPT);
  }

  chunkStoreClose(&cs);
  dlTestRemoveDb(zPath);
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

static void testEncodingHelpers(void){
  u8 buf[32];
  int off;
  for(off=0; off<8; off++){
    u8 *p = buf + off;
    p[0] = 0x11; p[1] = 0x22; p[2] = 0x33; p[3] = 0x44;
    p[4] = 0x55; p[5] = 0x66; p[6] = 0x77; p[7] = 0x88;
    check("get_u16_unaligned", PROLLY_GET_U16(p) == 0x2211U);
    check("get_u32_unaligned", PROLLY_GET_U32(p) == 0x44332211U);
    check("get_u64_unaligned", PROLLY_GET_U64(p) == 0x8877665544332211ULL);
    check("get_be16_unaligned", PROLLY_GET_BE16(p) == 0x1122U);
    check("get_be32_unaligned", PROLLY_GET_BE32(p) == 0x11223344U);
    check("get_be64_unaligned", PROLLY_GET_BE64(p) == 0x1122334455667788ULL);
  }
}

static void testFixedKeySearchCase(int keyLen, int prefixLen, int nItems){
  ProllyNodeBuilder builder;
  ProllyNode node;
  u8 key[256];
  u8 *pData = 0;
  int nData = 0;
  int rc;
  int i;

  assert( keyLen > 0 && keyLen < (int)sizeof(key) - 4 );
  assert( prefixLen >= 0 && prefixLen < keyLen );

  prollyNodeBuilderInit(&builder, 0, PROLLY_NODE_BLOBKEY);
  for(i=0; i<nItems; i++){
    memset(key, '0', (size_t)keyLen);
    if( keyLen - prefixLen >= 2 ){
      key[prefixLen] = (u8)('0' + (i / 4));
      key[keyLen - 1] = (u8)('0' + (i % 4) * 2 + 1);
    }else{
      key[keyLen - 1] = (u8)(i * 2 + 1);
    }
    rc = prollyNodeBuilderAdd(&builder, key, keyLen, (const u8*)"v", 1);
    check("fixed_add_key", rc==SQLITE_OK);
  }
  rc = prollyNodeBuilderFinish(&builder, &pData, &nData);
  check("fixed_finish", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = prollyNodeParse(&node, pData, nData);
    check("fixed_parse", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("fixed_key_len_set", (int)node.fixedKeyLen == keyLen);
      if( nItems >= 2 ){
        check("fixed_common_prefix_ge", (int)node.commonPrefixLen >= prefixLen);
      }else{
        check("fixed_common_prefix_single", node.commonPrefixLen == 0);
      }
      /* Empty key (NULL and non-NULL) */
      search(&node, 0, 0);
      search(&node, (const u8*)"", 0);

      /* Prefix < commonPrefix and > commonPrefix */
      memset(key, '0', (size_t)keyLen);
      key[0] = 0x00;
      search(&node, key, keyLen);
      key[0] = 0xff;
      search(&node, key, keyLen);

      /* Test exact, shorter, longer, and +/-1 around every stored key */
      for(i=0; i<node.nItems; i++){
        const u8 *pStored;
        int nStored;
        prollyNodeKey(&node, i, &pStored, &nStored);
        check("fixed_node_key_len", nStored == keyLen);
        memcpy(key, pStored, (size_t)nStored);
        search(&node, key, nStored);
        if( nStored > 1 ) search(&node, key, nStored - 1);
        if( prefixLen > 0 ) search(&node, key, prefixLen);
        if( prefixLen > 1 ) search(&node, key, prefixLen - 1);
        key[nStored] = 0x00;
        search(&node, key, nStored + 1);
        key[nStored] = 0xff;
        search(&node, key, nStored + 1);
        if( key[nStored - 1] > 0 ){
          key[nStored - 1]--;
          search(&node, key, nStored);
          key[nStored - 1]++;
        }
        if( key[nStored - 1] < 0xff ){
          key[nStored - 1]++;
          search(&node, key, nStored);
          key[nStored - 1]--;
        }
      }
    }
  }
  sqlite3_free(pData);
  prollyNodeBuilderFree(&builder);
}

static void testFixedKeyBlobSearch(void){
  static const int aLen[] = { 1, 2, 3, 4, 5, 7, 8, 9, 10, 15, 16, 17, 18, 27, 32, 33, 64, 72, 80, 128 };
  int i;
  for(i=0; i<(int)(sizeof(aLen)/sizeof(aLen[0])); i++){
    int len = aLen[i];
    testFixedKeySearchCase(len, 0, 1);
    testFixedKeySearchCase(len, 0, 32);
    if( len >= 4 ) testFixedKeySearchCase(len, len - 2, 32);
    if( len >= 10 ) testFixedKeySearchCase(len, len - 4, 64);
    if( len >= 16 ) testFixedKeySearchCase(len, len - 9, 64);
  }
}

static int build3LevelIntTree(ChunkStore *pCs, i64 baseVal, ProllyHash *pRoot){
  ProllyHash aLeaf[4];
  ProllyHash aMid[2];
  ProllyNodeBuilder b;
  u8 aKey[8];
  u8 v[1] = { 'v' };
  u8 *pData = 0;
  int nData = 0;
  int i, j, rc;

  for(i=0; i<4; i++){
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    for(j=0; j<4; j++){
      prollyEncodeIntKey(baseVal + (i64)(i*10 + j*2 + 1), aKey);
      rc = prollyNodeBuilderAdd(&b, aKey, 8, v, 1);
      if( rc!=SQLITE_OK ){ prollyNodeBuilderFree(&b); return rc; }
    }
    rc = prollyNodeBuilderFinish(&b, &pData, &nData);
    prollyNodeBuilderFree(&b);
    if( rc!=SQLITE_OK ) return rc;
    rc = chunkStorePut(pCs, pData, nData, &aLeaf[i]);
    sqlite3_free(pData); pData = 0;
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<2; i++){
    prollyNodeBuilderInit(&b, 1, PROLLY_NODE_INTKEY);
    for(j=0; j<2; j++){
      int leafIdx = i*2 + j;
      prollyEncodeIntKey(baseVal + (i64)(leafIdx*10 + 7), aKey);
      rc = prollyNodeBuilderAdd(&b, aKey, 8, aLeaf[leafIdx].data, PROLLY_HASH_SIZE);
      if( rc!=SQLITE_OK ){ prollyNodeBuilderFree(&b); return rc; }
    }
    rc = prollyNodeBuilderFinish(&b, &pData, &nData);
    prollyNodeBuilderFree(&b);
    if( rc!=SQLITE_OK ) return rc;
    rc = chunkStorePut(pCs, pData, nData, &aMid[i]);
    sqlite3_free(pData); pData = 0;
    if( rc!=SQLITE_OK ) return rc;
  }
  prollyNodeBuilderInit(&b, 2, PROLLY_NODE_INTKEY);
  prollyEncodeIntKey(baseVal + 17, aKey);
  rc = prollyNodeBuilderAdd(&b, aKey, 8, aMid[0].data, PROLLY_HASH_SIZE);
  if( rc==SQLITE_OK ){
    prollyEncodeIntKey(baseVal + 37, aKey);
    rc = prollyNodeBuilderAdd(&b, aKey, 8, aMid[1].data, PROLLY_HASH_SIZE);
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  prollyNodeBuilderFree(&b);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStorePut(pCs, pData, nData, pRoot);
  sqlite3_free(pData);
  return rc;
}

static int build3LevelBlobTree(ChunkStore *pCs, char tag, ProllyHash *pRoot){
  ProllyHash aLeaf[4];
  ProllyHash aMid[2];
  ProllyNodeBuilder b;
  char key[33];
  u8 v[1] = { 'v' };
  u8 *pData = 0;
  int nData = 0;
  int i, j, rc;

  for(i=0; i<4; i++){
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
    for(j=0; j<4; j++){
      sqlite3_snprintf(sizeof(key), key, "%c000000000000000000000000000%04x",
                       tag, i*10 + j*2 + 1);
      rc = prollyNodeBuilderAdd(&b, (const u8*)key, 32, v, 1);
      if( rc!=SQLITE_OK ){ prollyNodeBuilderFree(&b); return rc; }
    }
    rc = prollyNodeBuilderFinish(&b, &pData, &nData);
    prollyNodeBuilderFree(&b);
    if( rc!=SQLITE_OK ) return rc;
    rc = chunkStorePut(pCs, pData, nData, &aLeaf[i]);
    sqlite3_free(pData); pData = 0;
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<2; i++){
    prollyNodeBuilderInit(&b, 1, PROLLY_NODE_BLOBKEY);
    for(j=0; j<2; j++){
      int leafIdx = i*2 + j;
      sqlite3_snprintf(sizeof(key), key, "%c000000000000000000000000000%04x",
                       tag, leafIdx*10 + 7);
      rc = prollyNodeBuilderAdd(&b, (const u8*)key, 32,
                                aLeaf[leafIdx].data, PROLLY_HASH_SIZE);
      if( rc!=SQLITE_OK ){ prollyNodeBuilderFree(&b); return rc; }
    }
    rc = prollyNodeBuilderFinish(&b, &pData, &nData);
    prollyNodeBuilderFree(&b);
    if( rc!=SQLITE_OK ) return rc;
    rc = chunkStorePut(pCs, pData, nData, &aMid[i]);
    sqlite3_free(pData); pData = 0;
    if( rc!=SQLITE_OK ) return rc;
  }
  prollyNodeBuilderInit(&b, 2, PROLLY_NODE_BLOBKEY);
  sqlite3_snprintf(sizeof(key), key, "%c000000000000000000000000000%04x", tag, 17);
  rc = prollyNodeBuilderAdd(&b, (const u8*)key, 32, aMid[0].data, PROLLY_HASH_SIZE);
  if( rc==SQLITE_OK ){
    sqlite3_snprintf(sizeof(key), key, "%c000000000000000000000000000%04x", tag, 37);
    rc = prollyNodeBuilderAdd(&b, (const u8*)key, 32, aMid[1].data, PROLLY_HASH_SIZE);
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, &pData, &nData);
  prollyNodeBuilderFree(&b);
  if( rc!=SQLITE_OK ) return rc;
  rc = chunkStorePut(pCs, pData, nData, pRoot);
  sqlite3_free(pData);
  return rc;
}

static void testCursorAncestorReuse(void){
  ChunkStore cs;
  ProllyCache cache;
  ProllyCursor cur;
  ProllyHash intRoot1, intRoot2, blobRoot1, blobRoot2;
  ProllyCacheEntry *pRoot0, *pMid0, *pLeaf0;
  int rc, res;
  char key[33];

  memset(&cs, 0, sizeof(cs));
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), ":memory:", 0);
  check("ancestor_open_store", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  rc = prollyCacheInit(&cache, 64*4096);
  check("ancestor_init_cache", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ chunkStoreClose(&cs); return; }

  check("ancestor_int_tree1", build3LevelIntTree(&cs, 0, &intRoot1)==SQLITE_OK);
  check("ancestor_int_tree2", build3LevelIntTree(&cs, 1000, &intRoot2)==SQLITE_OK);
  check("ancestor_blob_tree1", build3LevelBlobTree(&cs, 'a', &blobRoot1)==SQLITE_OK);
  check("ancestor_blob_tree2", build3LevelBlobTree(&cs, 'b', &blobRoot2)==SQLITE_OK);

  /* INTKEY 3-level ancestor reuse */
  prollyCursorInit(&cur, &cs, &cache, &intRoot1, PROLLY_NODE_INTKEY);
  rc = prollyCursorSeekInt(&cur, 3, &res);
  check("ancestor_int_seek_3", rc==SQLITE_OK && res==0 && cur.iLevel==2
        && prollyCursorIntKey(&cur)==3);
  pRoot0 = cur.aLevel[0].pEntry;
  pMid0 = cur.aLevel[1].pEntry;
  pLeaf0 = cur.aLevel[2].pEntry;

  /* Same mid subtree, sibling leaf: root and mid reused! */
  rc = prollyCursorSeekInt(&cur, 13, &res);
  check("ancestor_int_seek_13", rc==SQLITE_OK && res==0 && cur.iLevel==2
        && prollyCursorIntKey(&cur)==13);
  check("ancestor_int_reuse_root_mid",
        cur.aLevel[0].pEntry==pRoot0 && cur.aLevel[1].pEntry==pMid0
        && cur.aLevel[2].pEntry!=pLeaf0);

  /* Different mid subtree: root reused, mid replaced! */
  rc = prollyCursorSeekInt(&cur, 33, &res);
  check("ancestor_int_seek_33", rc==SQLITE_OK && res==0 && cur.iLevel==2
        && prollyCursorIntKey(&cur)==33);
  check("ancestor_int_reuse_root_only",
        cur.aLevel[0].pEntry==pRoot0 && cur.aLevel[1].pEntry!=pMid0);

  /* Root hash changes: must NOT reuse stale root or ancestors! */
  cur.root = intRoot2;
  rc = prollyCursorSeekInt(&cur, 1003, &res);
  check("ancestor_int_new_root_seek", rc==SQLITE_OK && res==0 && cur.iLevel==2
        && prollyCursorIntKey(&cur)==1003);
  check("ancestor_int_no_stale_reuse",
        cur.aLevel[0].pEntry!=pRoot0 && cur.aLevel[1].pEntry!=pMid0);
  prollyCursorClose(&cur);

  /* BLOBKEY 3-level ancestor reuse + nFarSeek path */
  prollyCursorInit(&cur, &cs, &cache, &blobRoot1, PROLLY_NODE_BLOBKEY);
  sqlite3_snprintf(sizeof(key), key, "a000000000000000000000000000%04x", 3);
  rc = prollyCursorSeekBlob(&cur, (const u8*)key, 32, &res);
  check("ancestor_blob_seek_3", rc==SQLITE_OK && res==0 && cur.iLevel==2);
  pRoot0 = cur.aLevel[0].pEntry;
  pMid0 = cur.aLevel[1].pEntry;
  pLeaf0 = cur.aLevel[2].pEntry;

  sqlite3_snprintf(sizeof(key), key, "a000000000000000000000000000%04x", 13);
  rc = prollyCursorSeekBlob(&cur, (const u8*)key, 32, &res);
  check("ancestor_blob_seek_13", rc==SQLITE_OK && res==0 && cur.iLevel==2);
  check("ancestor_blob_reuse_root_mid",
        cur.aLevel[0].pEntry==pRoot0 && cur.aLevel[1].pEntry==pMid0
        && cur.aLevel[2].pEntry!=pLeaf0);

  /* Force nFarSeek >= 3 by bouncing across leaves, then hit same leaf */
  sqlite3_snprintf(sizeof(key), key, "a000000000000000000000000000%04x", 23);
  check("ancestor_blob_far1", prollyCursorSeekBlob(&cur, (const u8*)key, 32, &res)==SQLITE_OK && res==0);
  sqlite3_snprintf(sizeof(key), key, "a000000000000000000000000000%04x", 33);
  check("ancestor_blob_far2", prollyCursorSeekBlob(&cur, (const u8*)key, 32, &res)==SQLITE_OK && res==0);
  sqlite3_snprintf(sizeof(key), key, "a000000000000000000000000000%04x", 3);
  check("ancestor_blob_far3", prollyCursorSeekBlob(&cur, (const u8*)key, 32, &res)==SQLITE_OK && res==0);
  check("ancestor_blob_far_same_leaf",
        prollyCursorSeekBlob(&cur, (const u8*)key, 32, &res)==SQLITE_OK && res==0
        && cur.aLevel[2].pEntry==pLeaf0);

  /* Root hash changes: must NOT reuse stale root or ancestors! */
  cur.root = blobRoot2;
  sqlite3_snprintf(sizeof(key), key, "b000000000000000000000000000%04x", 13);
  rc = prollyCursorSeekBlob(&cur, (const u8*)key, 32, &res);
  check("ancestor_blob_new_root", rc==SQLITE_OK && res==0 && cur.iLevel==2);
  check("ancestor_blob_no_stale_reuse", cur.aLevel[0].pEntry!=pRoot0);
  prollyCursorClose(&cur);

  /* Verify all cache pins were released cleanly (shrink to 0 evicts everything). */
  prollyCacheSetBudget(&cache, 0);
  prollyCacheShrink(&cache);
  check("ancestor_no_pinned_leaks", cache.nUsed==0);

  prollyCacheFree(&cache);
  chunkStoreClose(&cs);
}

static void testSearchBlobVarWordHoist(void){
  /* Variable-length keys all >= 16 bytes so minKeyLen >= 16, exercising both
  ** the maskless (nKey >= 8 && nKeyTail <= 8), masked (nKeyTail <= 8 && minTail >= 8),
  ** and word0-hoisted (nKeyTail > 8 && minTail >= 8) paths in searchBlobVar. */
  int prefixes[] = {0, 1, 3, 5, 7, 10};
  int pi;
  for(pi = 0; pi < (int)(sizeof(prefixes)/sizeof(prefixes[0])); pi++){
    int nPre = prefixes[pi];
    ProllyNodeBuilder b;
    ProllyNode node;
    u8 *pData = 0;
    int nData = 0;
    u8 key[48];
    int i, rc;

    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
    for(i = 0; i < 64; i++){
      int klen = nPre + 10 + (i % 9);
      memset(key, 0x20, (size_t)klen);
      key[nPre] = (u8)(0x10 + (i * 3) / 4);
      key[nPre + 1] = (u8)(i * 7);
      key[nPre + 2] = (u8)(i * 13);
      key[nPre + 8] = (u8)(i ^ 0x55);
      rc = prollyNodeBuilderAdd(&b, key, klen, (const u8*)"", 0);
      check("var_hoist_add", rc==SQLITE_OK);
    }
    rc = prollyNodeBuilderFinish(&b, &pData, &nData);
    check("var_hoist_finish", rc==SQLITE_OK);
    rc = prollyNodeParse(&node, pData, nData);
    check("var_hoist_parse", rc==SQLITE_OK && node.fixedKeyLen==0 && node.minKeyLen==(u16)(nPre + 10));
    for(i = 0; i < node.nItems; i++){
      const u8 *pK;
      int nK, probeLen;
      prollyNodeKey(&node, i, &pK, &nK);
      memcpy(key, pK, (size_t)nK);
      /* Exact match, short prefix probes (triggering nKeyTail 1..8), and long probes. */
      for(probeLen = 0; probeLen <= nK; probeLen++){
        search(&node, key, probeLen);
      }
      /* Neighbor probes: +/- 1 on first differing byte and byte 8. */
      if( key[nPre] > 0 ){
        key[nPre]--;
        search(&node, key, nPre + 4);
        search(&node, key, nK);
        key[nPre]++;
      }
      if( key[nPre] < 0xff ){
        key[nPre]++;
        search(&node, key, nPre + 4);
        search(&node, key, nK);
        key[nPre]--;
      }
    }
    sqlite3_free(pData);
    prollyNodeBuilderFree(&b);
  }
}

static void testFindRunEndAndBuilderAddRun(void){
  int mode;
  for(mode = 0; mode < 3; mode++){
    ProllyNodeBuilder srcB;
    ProllyNode src;
    u8 *pSrc = 0;
    int nSrc = 0;
    u8 flags = (mode==0) ? PROLLY_NODE_INTKEY : PROLLY_NODE_BLOBKEY;
    int nItems = 40;
    int i, rc;

    prollyNodeBuilderInit(&srcB, 0, flags);
    for(i = 0; i < nItems; i++){
      u8 kbuf[32], vbuf[32];
      int klen, vlen;
      if( mode==0 ){
        prollyEncodeIntKey((i64)(i * 4 + 2), kbuf);
        klen = 8;
        vlen = 4 + (i % 7);
      }else if( mode==1 ){
        sqlite3_snprintf(sizeof(kbuf), (char*)kbuf, "fix_%08d", i * 4 + 2);
        klen = 12;
        vlen = 0; /* zero-value secondary index leaf */
      }else{
        klen = 8 + (i % 9);
        memset(kbuf, 'a', (size_t)klen);
        kbuf[0] = (u8)('A' + i / 4);
        kbuf[1] = (u8)('0' + (i % 4) * 2);
        vlen = 3 + (i % 11);
      }
      memset(vbuf, (u8)(i + 1), (size_t)vlen);
      rc = prollyNodeBuilderAdd(&srcB, kbuf, klen, vbuf, vlen);
      check("run_src_add", rc==SQLITE_OK);
    }
    rc = prollyNodeBuilderFinish(&srcB, &pSrc, &nSrc);
    check("run_src_finish", rc==SQLITE_OK);
    rc = prollyNodeParse(&src, pSrc, nSrc);
    check("run_src_parse", rc==SQLITE_OK);

    /* Verify prollyNodeFindRunEnd against linear scan across all start/key pairs. */
    for(i = 0; i < nItems; i += 5){
      int t;
      for(t = 0; t < nItems; t++){
        const u8 *pK;
        int nK, exact = -1, got, exp = nItems, expExact = 0, s;
        u8 modK[32];
        prollyNodeKey(&src, t, &pK, &nK);
        for(s = i; s < nItems; s++){
          const u8 *pS; int nS; int c;
          prollyNodeKey(&src, s, &pS, &nS);
          c = prollyKeyCmp(pS, nS, pK, nK);
          if( c >= 0 ){ exp = s; expExact = (c==0); break; }
        }
        got = prollyNodeFindRunEnd(&src, i, pK, nK, &exact);
        check("find_run_end_exact", got==exp && exact==expExact);

        memcpy(modK, pK, (size_t)nK);
        if( modK[nK - 1] > 0 ){
          modK[nK - 1]--;
          exp = nItems; expExact = 0;
          for(s = i; s < nItems; s++){
            const u8 *pS; int nS; int c;
            prollyNodeKey(&src, s, &pS, &nS);
            c = prollyKeyCmp(pS, nS, modK, nK);
            if( c >= 0 ){ exp = s; expExact = (c==0); break; }
          }
          got = prollyNodeFindRunEnd(&src, i, modK, nK, &exact);
          check("find_run_end_minus1", got==exp && exact==expExact);
        }
      }
      {
        u8 hiK[16];
        int exact = -1;
        memset(hiK, 0xff, sizeof(hiK));
        check("find_run_end_past_max",
              prollyNodeFindRunEnd(&src, i, hiK, mode==0 ? 8 : 12, &exact)==nItems
              && exact==0);
      }
    }

    /* Verify prollyNodeBuilderAddRun produces byte-identical node vs per-item Add. */
    {
      ProllyNodeBuilder bRun, bRef;
      u8 *pRun = 0, *pRef = 0;
      int nRun = 0, nRef = 0;
      int slices[][2] = {{0, 12}, {15, 29}, {30, 40}};
      int si;
      prollyNodeBuilderInit(&bRun, 0, flags);
      prollyNodeBuilderInit(&bRef, 0, flags);
      for(si = 0; si < 3; si++){
        int a = slices[si][0], bEnd = slices[si][1];
        rc = prollyNodeBuilderAddRun(&bRun, &src, a, bEnd);
        check("add_run_slice", rc==SQLITE_OK);
        for(i = a; i < bEnd; i++){
          const u8 *pK, *pV; int nK, nV;
          prollyNodeKey(&src, i, &pK, &nK);
          prollyNodeValue(&src, i, &pV, &nV);
          rc = prollyNodeBuilderAdd(&bRef, pK, nK, pV, nV);
          check("add_ref_item", rc==SQLITE_OK);
        }
      }
      check("add_run_finish", prollyNodeBuilderFinish(&bRun, &pRun, &nRun)==SQLITE_OK);
      check("add_ref_finish", prollyNodeBuilderFinish(&bRef, &pRef, &nRef)==SQLITE_OK);
      check("add_run_bit_identical",
            nRun==nRef && memcmp(pRun, pRef, (size_t)nRef)==0);
      sqlite3_free(pRun);
      sqlite3_free(pRef);
      prollyNodeBuilderFree(&bRun);
      prollyNodeBuilderFree(&bRef);
    }

    sqlite3_free(pSrc);
    prollyNodeBuilderFree(&srcB);
  }
}

static void checkRunEndLinear(
  const ProllyNode *pNode, int iStart, const u8 *pKey, int nKey
){
  int expIdx = (int)pNode->nItems;
  int expExact = 0;
  int gotExact = -1;
  int gotIdx, i;
  for(i = iStart; i < (int)pNode->nItems; i++){
    const u8 *pK;
    int nK, c;
    prollyNodeKey(pNode, i, &pK, &nK);
    c = prollyKeyCmp(pK, nK, pKey, nKey);
    if( c >= 0 ){
      expIdx = i;
      expExact = (c == 0);
      break;
    }
  }
  gotIdx = prollyNodeFindRunEnd(pNode, iStart, pKey, nKey, &gotExact);
  check("find_run_end_linear_match",
        gotIdx == expIdx && gotExact == expExact);
}

static void testFindRunEndPrefixAndWordPaths(void){
  int mode;
  for(mode = 0; mode < 4; mode++){
    ProllyNodeBuilder b;
    ProllyNode node;
    u8 *pData = 0;
    int nData = 0;
    int nItems = 48;
    int i, s;
    u8 key[64];

    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
    for(i = 0; i < nItems; i++){
      int nK;
      memset(key, 'A', sizeof(key));
      if( mode == 0 ){
        /* Fixed 24B with 18B common prefix -> nCmp <= 8 word path */
        nK = 24;
        key[19] = (u8)(i >> 4);
        key[20] = (u8)((i & 15) * 4);
      }else if( mode == 1 ){
        /* Fixed 44B with 6B common prefix -> nCmp > 8 long word-hoist + ties */
        nK = 44;
        key[6] = (u8)(i / 4);
        key[20] = (u8)((i % 4) * 16);
      }else if( mode == 2 ){
        /* Variable 20..26B with 14B common prefix -> var word & long paths */
        nK = 20 + (i % 7);
        key[14] = (u8)(i / 3);
        key[18] = (u8)((i % 3) * 20);
      }else{
        /* Short fixed 6B keys with 2B prefix -> nMin < 8 short path */
        nK = 6;
        key[2] = (u8)(i * 3);
      }
      check("run_end_pref_add",
            prollyNodeBuilderAdd(&b, key, nK, (const u8*)"v", 1)==SQLITE_OK);
    }
    check("run_end_pref_fin",
          prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("run_end_pref_parse",
          prollyNodeParse(&node, pData, nData)==SQLITE_OK);

    for(s = 0; s <= nItems; s += 7){
      /* Probe < prefix, == prefix, exact keys, between keys, and > prefix */
      memset(key, '@', 16);
      checkRunEndLinear(&node, s, key, 16);
      memset(key, 'Z', 16);
      checkRunEndLinear(&node, s, key, 16);
      memset(key, 'A', 4);
      checkRunEndLinear(&node, s, key, 4);
      if( node.commonPrefixLen > 0 ){
        memset(key, 'A', node.commonPrefixLen);
        checkRunEndLinear(&node, s, key, node.commonPrefixLen);
      }
      for(i = 0; i < nItems; i += 5){
        const u8 *pK;
        int nK;
        prollyNodeKey(&node, i, &pK, &nK);
        checkRunEndLinear(&node, s, pK, nK);
        memcpy(key, pK, (size_t)nK);
        key[nK - 1] = (u8)(key[nK - 1] + 1);
        checkRunEndLinear(&node, s, key, nK);
        if( nK > 1 ) checkRunEndLinear(&node, s, pK, nK - 1);
        key[nK] = 0x01;
        checkRunEndLinear(&node, s, key, nK + 1);
      }
    }
    sqlite3_free(pData);
    prollyNodeBuilderFree(&b);
  }
}

static void testSpliceLeafReplaceExact(void){
  ProllyNodeBuilder b;
  ProllyNode leaf;
  u8 *pLeafData = 0;
  int nLeafData = 0;
  u8 aOldCVs[PROLLY_HASH_MAX_CVS * 32];
  ProllyHash oldHash;
  int nOldCVs;
  int nItems = 60;
  int i, ci;
  int aIdx[] = {0, 1, 29, 58, 59};
  int aNewLen[] = {0, 5, 47, 130, 512};

  prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
  for(i = 0; i < nItems; i++){
    u8 k[8], v[96];
    prollyEncodeIntKey(i * 10 + 1, k);
    memset(v, (u8)(i + 1), sizeof(v));
    check("splice_rep_add",
          prollyNodeBuilderAdd(&b, k, 8, v, 64 + (i % 17))==SQLITE_OK);
  }
  check("splice_rep_fin",
        prollyNodeBuilderFinish(&b, &pLeafData, &nLeafData)==SQLITE_OK);
  check("splice_rep_parse",
        prollyNodeParse(&leaf, pLeafData, nLeafData)==SQLITE_OK);
  nOldCVs = prollyHashComputeWithCVs(pLeafData, nLeafData, &oldHash,
                                     aOldCVs, PROLLY_HASH_MAX_CVS);
  check("splice_rep_old_cvs", nOldCVs >= 2);

  for(ci = 0; ci < (int)(sizeof(aIdx)/sizeof(aIdx[0])); ci++){
    int idx = aIdx[ci];
    int li;
    for(li = 0; li < (int)(sizeof(aNewLen)/sizeof(aNewLen[0])); li++){
      int newLen = aNewLen[li];
      u8 newVal[512];
      u8 *pSpl = 0, *pRef = 0;
      int nSpl = 0, nRef = 0;
      u64 dirty = 0;
      ProllyNodeBuilder bRef;
      ProllyHash hFull, hPatched;
      u8 aNewCVs[PROLLY_HASH_MAX_CVS * 32];

      memset(newVal, (u8)(0xa0 + ci * 7 + li), (size_t)newLen);
      check("splice_rep_call",
            prollyNodeSpliceLeafReplace(&leaf, PROLLY_NODE_INTKEY, idx,
                                        newVal, newLen, &pSpl, &nSpl,
                                        &dirty)==SQLITE_OK);
      prollyNodeBuilderInit(&bRef, 0, PROLLY_NODE_INTKEY);
      for(i = 0; i < nItems; i++){
        const u8 *pK, *pV;
        int nK, nV;
        prollyNodeKey(&leaf, i, &pK, &nK);
        if( i == idx ){
          check("splice_rep_ref_ed",
                prollyNodeBuilderAdd(&bRef, pK, nK, newVal, newLen)==SQLITE_OK);
        }else{
          prollyNodeValue(&leaf, i, &pV, &nV);
          check("splice_rep_ref_cp",
                prollyNodeBuilderAdd(&bRef, pK, nK, pV, nV)==SQLITE_OK);
        }
      }
      check("splice_rep_ref_fin",
            prollyNodeBuilderFinish(&bRef, &pRef, &nRef)==SQLITE_OK);
      check("splice_rep_byte_exact",
            nSpl == nRef && memcmp(pSpl, pRef, (size_t)nRef)==0);
      prollyHashCompute(pSpl, nSpl, &hFull);
      prollyHashComputePatched(pSpl, nSpl, aOldCVs, nOldCVs, dirty,
                               &hPatched, aNewCVs, PROLLY_HASH_MAX_CVS);
      check("splice_rep_dirty_hash_exact",
            prollyHashCompare(&hFull, &hPatched)==0);
      sqlite3_free(pSpl);
      sqlite3_free(pRef);
      prollyNodeBuilderFree(&bRef);
    }
  }
  sqlite3_free(pLeafData);
  prollyNodeBuilderFree(&b);
}

static void testFindRunEndFixedLongTies(void){
  static const int aKeyLen[] = { 9, 10, 15, 16, 17, 24, 31, 32, 34, 40, 48, 49, 64 };
  int li;
  for(li = 0; li < (int)(sizeof(aKeyLen)/sizeof(aKeyLen[0])); li++){
    int kLen = aKeyLen[li];
    ProllyNodeBuilder b;
    ProllyNode node;
    u8 *pData = 0;
    int nData = 0;
    int i, pfx;
    u8 key[80];

    for(pfx = 0; pfx <= 3; pfx += 3){
      prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
      for(i = 0; i < 40; i++){
        memset(key, 0x41, (size_t)kLen);
        /* Group keys into 4-entry buckets sharing the first 8..24 bytes so
        ** cmpRunFixedLong exercises both word-loop and overlapping tail ties. */
        if( pfx < kLen ) key[pfx] = 0x50;
        if( pfx + 1 < kLen ) key[pfx + 1] = (u8)('A' + (i / 10));
        if( pfx + 9 < kLen ) key[pfx + 9] = (u8)('0' + ((i / 4) % 10));
        key[kLen - 1] = (u8)(0x20 + i);
        check("fixed_long_ties_add",
              prollyNodeBuilderAdd(&b, key, kLen, (const u8*)"", 0)==SQLITE_OK);
      }
      check("fixed_long_ties_fin",
            prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
      check("fixed_long_ties_parse",
            prollyNodeParse(&node, pData, nData)==SQLITE_OK);
      check("fixed_long_ties_is_fixed", node.fixedKeyLen == (u16)kLen);

      for(i = 0; i < (int)node.nItems; i++){
        const u8 *pK;
        int nK, d;
        prollyNodeKey(&node, i, &pK, &nK);
        for(d = -1; d <= 1; d++){
          int qLen = kLen + d;
          int jStart;
          if( qLen < 1 || qLen >= (int)sizeof(key) ) continue;
          memcpy(key, pK, (size_t)(qLen < kLen ? qLen : kLen));
          if( d > 0 ) key[kLen] = 0x10;
          for(jStart = 0; jStart <= i; jStart += 7){
            int gotExact = 0, gotIdx, expExact = 0, expIdx = (int)node.nItems, j;
            for(j = jStart; j < (int)node.nItems; j++){
              const u8 *pStored;
              int nStored, c;
              prollyNodeKey(&node, j, &pStored, &nStored);
              c = prollyKeyCmp(pStored, nStored, key, qLen);
              if( c >= 0 ){
                expIdx = j;
                expExact = (c == 0);
                break;
              }
            }
            gotIdx = prollyNodeFindRunEnd(&node, jStart, key, qLen, &gotExact);
            check("fixed_long_ties_match",
                  gotIdx == expIdx && gotExact == expExact);
          }
        }
      }
      sqlite3_free(pData);
      prollyNodeBuilderFree(&b);
    }
  }
}

static void testFindRunEndGallopEdges(void){
  static const int aN[] = { 1, 2, 3, 17, 65 };
  int ni;
  for(ni = 0; ni < (int)(sizeof(aN)/sizeof(aN[0])); ni++){
    int n = aN[ni], i, jStart;
    ProllyNodeBuilder b;
    ProllyNode node;
    u8 *pData = 0;
    int nData = 0;
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    for(i = 0; i < n; i++){
      u8 k[8];
      prollyEncodeIntKey((i64)(i * 2 + 2), k);
      check("gallop_edge_add", prollyNodeBuilderAdd(&b, k, 8, (const u8*)"x", 1)==SQLITE_OK);
    }
    check("gallop_edge_fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("gallop_edge_parse", prollyNodeParse(&node, pData, nData)==SQLITE_OK);
    for(jStart = 0; jStart < n; jStart++){
      int q;
      for(q = 0; q <= n * 2 + 2; q++){
        u8 kq[8];
        int gotExact = 0, gotIdx, expExact = 0, expIdx = n, j;
        prollyEncodeIntKey((i64)q, kq);
        for(j = jStart; j < n; j++){
          i64 v = (i64)(j * 2 + 2);
          if( v >= q ){
            expIdx = j;
            expExact = (v == q);
            break;
          }
        }
        gotIdx = prollyNodeFindRunEnd(&node, jStart, kq, 8, &gotExact);
        check("gallop_edge_int_match", gotIdx == expIdx && gotExact == expExact);
      }
    }
    sqlite3_free(pData);
    prollyNodeBuilderFree(&b);
  }
}

static void testFirstKeyByteAndAuxFlags(void){
  int bZeroVal;
  if( sizeof(void*)==8 ){
    check("prolly_node_zero_growth", sizeof(ProllyNode)==72);
  }
  for(bZeroVal = 0; bZeroVal <= 1; bZeroVal++){
    ProllyNodeBuilder b;
    ProllyNode nParsed, nTrusted, nFallback;
    u8 *pData = 0;
    int nData = 0, i;
    static const u8 aProbeFirst[4] = { 0x00, 0x14, 0x15, 0x16 };

    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
    for(i = 0; i < 40; i++){
      u8 k[9];
      u8 v[3] = { 1, 2, 3 };
      k[0] = 0x15;
      memset(k + 1, 0, 8);
      k[1] = (u8)(0x10 + i * 3);
      k[8] = (u8)(i * 5 + 1);
      check("fkb_add", prollyNodeBuilderAdd(&b, k, 9, v, bZeroVal ? 0 : 3)==SQLITE_OK);
    }
    check("fkb_fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("fkb_parse", prollyNodeParse(&nParsed, pData, nData)==SQLITE_OK);
    prollyNodeInitFromTrusted(&nTrusted, pData, nData);

    check("fkb_prefix_len", nParsed.commonPrefixLen==1 && nTrusted.commonPrefixLen==1);
    check("fkb_first_byte",
          (nParsed.auxFlags & PROLLY_NODE_AUX_FIRST_BYTE)!=0
          && nParsed.firstKeyByte==0x15
          && (nTrusted.auxFlags & PROLLY_NODE_AUX_FIRST_BYTE)!=0
          && nTrusted.firstKeyByte==0x15);
    if( bZeroVal ){
      check("fkb_zero_val_flag",
            (nParsed.auxFlags & PROLLY_NODE_AUX_ZERO_VALUES)!=0
            && (nTrusted.auxFlags & PROLLY_NODE_AUX_ZERO_VALUES)!=0);
    }else{
      check("fkb_nonzero_val_flag",
            (nParsed.auxFlags & PROLLY_NODE_AUX_NONZERO_VALS)!=0
            && (nTrusted.auxFlags & PROLLY_NODE_AUX_NONZERO_VALS)!=0);
    }

    /* Simulate a spliced node where auxFlags==0: search & runEnd must still match. */
    nFallback = nParsed;
    nFallback.auxFlags = 0;
    nFallback.firstKeyByte = 0x99; /* must be ignored when AUX_FIRST_BYTE is clear */

    search(&nParsed, (const u8*)"", 0);
    search(&nTrusted, (const u8*)"", 0);
    search(&nFallback, (const u8*)"", 0);
    for(i = 0; i < 4; i++){
      u8 probe[9];
      int eP = 0, eT = 0, eF = 0, rP, rT, rF;
      probe[0] = aProbeFirst[i];
      prollyEncodeIntKey(40, probe + 1);
      search(&nParsed, probe, 9);
      search(&nTrusted, probe, 9);
      search(&nFallback, probe, 9);
      rP = prollyNodeFindRunEnd(&nParsed, 0, probe, 9, &eP);
      rT = prollyNodeFindRunEnd(&nTrusted, 0, probe, 9, &eT);
      rF = prollyNodeFindRunEnd(&nFallback, 0, probe, 9, &eF);
      check("fkb_run_end_match", rP==rT && rP==rF && eP==eT && eP==eF);
    }

    /* Transitioning between all-zero values and non-zero values via spliceReplace
    ** succeeds and reparsing the new buffer flips auxFlags cleanly. */
    if( bZeroVal ){
      u8 *pOut = 0;
      int nOut = 0;
      u64 dirty = 0;
      ProllyNode nSplicedP, nSplicedT;
      int rc = prollyNodeSpliceLeafReplace(&nParsed, PROLLY_NODE_BLOBKEY, 0,
                                           (const u8*)"abc", 3, &pOut, &nOut, &dirty);
      check("fkb_splice_zero_to_nonzero_ok", rc==SQLITE_OK && pOut!=0);
      if( rc==SQLITE_OK && pOut!=0 ){
        check("fkb_splice_reparse_ok", prollyNodeParse(&nSplicedP, pOut, nOut)==SQLITE_OK);
        prollyNodeInitFromTrusted(&nSplicedT, pOut, nOut);
        check("fkb_splice_nonzero_aux_parsed",
              (nSplicedP.auxFlags & PROLLY_NODE_AUX_ZERO_VALUES)==0
           && (nSplicedP.auxFlags & PROLLY_NODE_AUX_NONZERO_VALS)!=0);
        check("fkb_splice_nonzero_aux_trusted",
              (nSplicedT.auxFlags & PROLLY_NODE_AUX_ZERO_VALUES)==0
           && (nSplicedT.auxFlags & PROLLY_NODE_AUX_NONZERO_VALS)!=0);
      }
      sqlite3_free(pOut);
    }

    sqlite3_free(pData);
    prollyNodeBuilderFree(&b);
  }
}

static void checkNodesEqual(const char *zLabel, const ProllyNode *a, const ProllyNode *b){
  check(zLabel,
        a->pData==b->pData && a->nData==b->nData && a->nDataPhys==b->nDataPhys
     && a->nValuePrefix==b->nValuePrefix && a->level==b->level
     && a->flags==b->flags && a->nItems==b->nItems
     && a->fixedKeyLen==b->fixedKeyLen
     && a->commonPrefixLen==b->commonPrefixLen
     && a->minKeyLen==b->minKeyLen
     && a->firstKeyByte==b->firstKeyByte && a->auxFlags==b->auxFlags
     && a->pKeyOff==b->pKeyOff && a->pValOff==b->pValOff
     && a->pKeyData==b->pKeyData && a->pValData==b->pValData
     && a->pSubtreeCounts==b->pSubtreeCounts);
}

static void testParseBorrowedEquivalenceAndCorrupt(void){
  ProllyNodeBuilder b;
  ProllyNode nParse, nBorrow;
  u8 *pData = 0;
  int nData = 0, i, rc;
  u8 badShort[4] = { 'b', 'a', 'd', '!' };

  /* Empty leaf: INTKEY and BLOBKEY */
  for(i=0; i<2; i++){
    u8 fl = i==0 ? PROLLY_NODE_INTKEY : PROLLY_NODE_BLOBKEY;
    prollyNodeBuilderInit(&b, 0, fl);
    check("pb_empty_fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("pb_empty_parse", prollyNodeParse(&nParse, pData, nData)==SQLITE_OK);
    check("pb_empty_borrow", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_OK);
    checkNodesEqual("pb_empty_eq", &nParse, &nBorrow);
    sqlite3_free(pData); pData = 0;
    prollyNodeBuilderFree(&b);
  }

  /* INTKEY leaf + internal with subtree counts */
  for(i=0; i<2; i++){
    int j;
    u8 lvl = (u8)i;
    prollyNodeBuilderInit(&b, lvl, PROLLY_NODE_INTKEY);
    for(j=0; j<64; j++){
      u8 k[8], v[20];
      prollyEncodeIntKey(j * 3 + 1, k);
      memset(v, (u8)(j + 1), sizeof(v));
      if( lvl>0 ){
        check("pb_int_addc", prollyNodeBuilderAddWithCount(&b, k, 8, v, 20, (u64)(j+10))==SQLITE_OK);
      }else{
        check("pb_int_add", prollyNodeBuilderAdd(&b, k, 8, v, (j%3)==0 ? 0 : 12)==SQLITE_OK);
      }
    }
    check("pb_int_fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("pb_int_parse", prollyNodeParse(&nParse, pData, nData)==SQLITE_OK);
    check("pb_int_borrow", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_OK);
    checkNodesEqual("pb_int_eq", &nParse, &nBorrow);
    if( lvl==0 ){
      /* A value offset below the one before it */
      u16 saved = PROLLY_GET_U16(pData + 8 + 3 * 2);
      PROLLY_PUT_U16(pData + 8 + 3 * 2, 0);
      check("pb_int_corrupt_valoff", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_CORRUPT);
      PROLLY_PUT_U16(pData + 8 + 3 * 2, saved);
      check("pb_int_restored", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_OK);
    }
    /* An item count that disagrees with the size must be rejected */
    pData[5] ^= 0x01;
    check("pb_int_corrupt_count", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_CORRUPT);
    sqlite3_free(pData); pData = 0;
    prollyNodeBuilderFree(&b);
  }

  /* BLOBKEY variable-length keys (8..128B, zero-val and nonzero-val) */
  for(i=0; i<2; i++){
    int j;
    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
    for(j=0; j<48; j++){
      u8 k[128], v[16];
      int nk = 8 + (j % 5) * 24 + (j & 3);
      if( nk > 128 ) nk = 128;
      memset(k, 0x42, (size_t)nk);
      k[nk - 2] = (u8)(j >> 8);
      k[nk - 1] = (u8)(j & 0xff);
      memset(v, (u8)j, sizeof(v));
      check("pb_blob_add", prollyNodeBuilderAdd(&b, k, nk, v, i==0 ? 0 : 16)==SQLITE_OK);
    }
    check("pb_blob_fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("pb_blob_parse", prollyNodeParse(&nParse, pData, nData)==SQLITE_OK);
    check("pb_blob_borrow", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_OK);
    checkNodesEqual("pb_blob_eq", &nParse, &nBorrow);

    /* Reject truncated, bad magic, bad nData, nonzero first offset, non-monotonic keyOff */
    check("pb_corrupt_short", prollyNodeParseBorrowed(&nBorrow, badShort, 4)==SQLITE_CORRUPT);
    check("pb_corrupt_ndata", prollyNodeParseBorrowed(&nBorrow, pData, nData - 1)==SQLITE_CORRUPT);
    pData[0] ^= 0xff;
    check("pb_corrupt_magic", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_CORRUPT);
    pData[0] ^= 0xff;
    pData[8] = 1;
    check("pb_corrupt_koff0", prollyNodeParseBorrowed(&nBorrow, pData, nData)==SQLITE_CORRUPT);
    pData[8] = 0;
    /* Make keyOff[2] < keyOff[1] */
    PROLLY_PUT_U16(pData + 8 + 2 * 2, 0);
    rc = prollyNodeParseBorrowed(&nBorrow, pData, nData);
    check("pb_corrupt_nonmono_koff", rc==SQLITE_CORRUPT);
    sqlite3_free(pData); pData = 0;
    prollyNodeBuilderFree(&b);
  }
}

static void testXXH32Straddle16Exact(void){
#if PROLLY_HAS_SIMD_XXH32
  static const int aCases[][4] = {
    { 16, 31, 32, 33 },
    { 31, 32, 31, 32 },
    { 32, 31, 33, 31 },
    { 17, 32, 48, 65 },
    { 16, 47, 48, 128 },
    { 64, 16, 35, 99 },
  };
  u8 aBuf[4][128];
  int c, j, k;
  for(j=0; j<4; j++){
    for(k=0; k<128; k++){
      aBuf[j][k] = (u8)((j * 53 + k * 31 + 17) & 0xff);
    }
  }
  for(c=0; c<(int)(sizeof(aCases)/sizeof(aCases[0])); c++){
    u32 seed;
    for(seed=0; seed<3; seed++){
      u32 s = seed==0 ? 0U : (seed==1 ? 0x12345678U : 0xDEADBEEFU);
      u32 aOut[4], aRef[4];
      prollyXXH32x4Straddle16(
          aBuf[0], aCases[c][0], aBuf[1], aCases[c][1],
          aBuf[2], aCases[c][2], aBuf[3], aCases[c][3], s, aOut);
      for(j=0; j<4; j++){
        aRef[j] = prollyXXH32(aBuf[j], aCases[c][j], s);
      }
      check("xxh32_straddle16_exact",
            aOut[0]==aRef[0] && aOut[1]==aRef[1]
         && aOut[2]==aRef[2] && aOut[3]==aRef[3]);
    }
  }
#endif
}

static void testSearchFixedPtrAndIntEdges(void){
  static const int aCounts[] = { 1, 2, 3, 7, 8, 9, 15, 16, 63, 64, 65, 129 };
  int ci, i;

  /* 1. prollyNodeSearchInt across empty + small/large counts + INT64 extremes */
  {
    ProllyNode emptyNode;
    u8 aEmpty[8];
    int res = 0, idx;
    ProllyStats stats;
    memset(aEmpty, 0, sizeof(aEmpty));
    PROLLY_PUT_U32(aEmpty, PROLLY_NODE_MAGIC);
    aEmpty[7] = PROLLY_NODE_INTKEY | PROLLY_NODE_NOVALS;
    check("w6_int_empty_parse", prollyNodeParse(&emptyNode, aEmpty, 8)==SQLITE_OK);
    memset(&stats, 0, sizeof(stats));
    idx = prollyNodeSearchInt(&emptyNode, 0, &res, &stats);
    check("w6_int_empty_search", idx==0 && res==-1 && stats.nCompare==0);
  }
  for(ci = 0; ci < (int)(sizeof(aCounts)/sizeof(aCounts[0])); ci++){
    int cnt = aCounts[ci];
    ProllyNodeBuilder b;
    ProllyNode node;
    u8 *pData = 0;
    int nData = 0;
    u8 kbuf[8], vbuf[1] = { 'x' };
    i64 aKeys[130];

    prollyNodeBuilderInit(&b, 0, PROLLY_NODE_INTKEY);
    for(i = 0; i < cnt; i++){
      i64 k;
      if( i == 0 && cnt >= 3 ) k = LLONG_MIN;
      else if( i == cnt - 1 && cnt >= 3 ) k = LLONG_MAX;
      else k = ((i64)i - (i64)(cnt / 2)) * 10LL;
      aKeys[i] = k;
      prollyEncodeIntKey(k, kbuf);
      check("w6_int_add", prollyNodeBuilderAdd(&b, kbuf, 8, vbuf, 1)==SQLITE_OK);
    }
    check("w6_int_fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
    check("w6_int_parse", prollyNodeParse(&node, pData, nData)==SQLITE_OK);

    for(i = 0; i < cnt; i++){
      int res = 99, idx;
      ProllyStats stats;
      memset(&stats, 0, sizeof(stats));
      idx = prollyNodeSearchInt(&node, aKeys[i], &res, &stats);
      check("w6_int_hit", idx==i && res==0 && stats.nCompare>=1);

      if( aKeys[i] > LLONG_MIN ){
        i64 probe = aKeys[i] - 1;
        int expIdx = i, expRes = -1;
        if( i > 0 && aKeys[i - 1] == probe ){ expIdx = i - 1; expRes = 0; }
        idx = prollyNodeSearchInt(&node, probe, &res, 0);
        check("w6_int_before", idx==expIdx && res==expRes);
      }
      if( aKeys[i] < LLONG_MAX ){
        i64 probe = aKeys[i] + 1;
        int expIdx = (i + 1 < cnt) ? (i + 1) : (cnt - 1);
        int expRes = (i + 1 < cnt) ? ((aKeys[i + 1] == probe) ? 0 : -1) : 1;
        idx = prollyNodeSearchInt(&node, probe, &res, 0);
        check("w6_int_after", idx==expIdx && res==expRes);
      }
    }
    sqlite3_free(pData);
    prollyNodeBuilderFree(&b);
  }

  /* 2. searchBlobFixed across all 3 paths (short <8B, word 8..16B, long >8B tail)
  **    with exact, shorter, and longer probe lengths + 8B prefix ties. */
  {
    static const int aStrides[] = { 4, 8, 12, 24 };
    int si;
    for(si = 0; si < (int)(sizeof(aStrides)/sizeof(aStrides[0])); si++){
      int stride = aStrides[si];
      for(ci = 0; ci < (int)(sizeof(aCounts)/sizeof(aCounts[0])); ci++){
        int cnt = aCounts[ci];
        ProllyNodeBuilder b;
        ProllyNode node;
        u8 *pData = 0;
        int nData = 0;
        u8 kbuf[32], probe[32], vbuf[1] = { 'v' };
        if( cnt > 65 && stride < 12 ) continue;

        prollyNodeBuilderInit(&b, 0, PROLLY_NODE_BLOBKEY);
        for(i = 0; i < cnt; i++){
          memset(kbuf, 0x30, (size_t)stride);
          /* Share first 8B among pairs on stride==24 to exercise midWord0==keyWord0 ties */
          if( stride == 24 ){
            kbuf[6] = (u8)((i / 4) >> 8);
            kbuf[7] = (u8)((i / 4) & 0xff);
            kbuf[stride - 2] = (u8)((i * 2) >> 8);
            kbuf[stride - 1] = (u8)((i * 2) & 0xff);
          }else{
            kbuf[stride - 2] = (u8)((i * 2) >> 8);
            kbuf[stride - 1] = (u8)((i * 2) & 0xff);
          }
          check("w6_fix_add", prollyNodeBuilderAdd(&b, kbuf, stride, vbuf, 1)==SQLITE_OK);
        }
        check("w6_fix_fin", prollyNodeBuilderFinish(&b, &pData, &nData)==SQLITE_OK);
        check("w6_fix_parse", prollyNodeParse(&node, pData, nData)==SQLITE_OK);
        check("w6_fix_stride", node.fixedKeyLen==(u16)stride);

        /* Probe every stored key at exact, shorter, longer, and +/-1 byte values */
        for(i = 0; i < cnt; i++){
          const u8 *pStored;
          int nStored;
          int res = 99, idx;
          ProllyStats stats;
          prollyNodeKey(&node, i, &pStored, &nStored);
          memcpy(probe, pStored, (size_t)nStored);
          probe[nStored] = 0x00;

          memset(&stats, 0, sizeof(stats));
          idx = prollyNodeSearchBlob(&node, probe, nStored, &res, &stats);
          check("w6_fix_exact_hit", idx==i && res==0 && stats.nCompare>=1);

          search(&node, probe, nStored - 1);
          search(&node, probe, nStored + 1);
          if( probe[nStored - 1] > 0 ){
            probe[nStored - 1]--;
            search(&node, probe, nStored);
            probe[nStored - 1]++;
          }
          if( probe[nStored - 1] < 0xff ){
            probe[nStored - 1]++;
            search(&node, probe, nStored);
          }
        }
        /* Probe strictly below first key and strictly above last key */
        memset(probe, 0x00, (size_t)stride);
        search(&node, probe, stride);
        memset(probe, 0xff, (size_t)stride);
        search(&node, probe, stride);

        sqlite3_free(pData);
        prollyNodeBuilderFree(&b);
      }
    }
  }
}

int main(void){
  int i;
  sqlite3_initialize();
  testEncodingHelpers();
  testKeys(0, 0);
  testKeys(0, 1);
  for(i=0; i<=40; i++) testKeys(i, 64);
  for(i=63; i<=73; i++) testKeys(i, 64);
  testKeys(255, 64);
  testKeys(1024, 64);
  testFixedKeyBlobSearch();
  testSearchBlobVarWordHoist();
  testFirstKeyByteAndAuxFlags();
  testParseBorrowedEquivalenceAndCorrupt();
  testXXH32Straddle16Exact();
  testFindRunEndAndBuilderAddRun();
  testFindRunEndPrefixAndWordPaths();
  testFindRunEndFixedLongTies();
  testFindRunEndGallopEdges();
  testSpliceLeafReplaceExact();
  testFinishSparseOverflow();
  testCompareKeysNullZeroLen();
  testCursorPrevBofDoesNotWrap();
  testCursorAncestorReuse();
#ifdef DOLTLITE_PROLLY_CHECK
  testProllyCheckSparseAndNullErr();
  testProllyCheckCrossSubtreeAndCountsAndDepth();
#endif
  testSearchFixedPtrAndIntEdges();
  return dlTestSummary();
}
