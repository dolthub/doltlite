
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "chunk_store.h"
#include "chunk_refs.h"
#include "doltlite_commit.h"
#include "prolly_chunk_walk.h"
#include "prolly_overflow.h"
#include "prolly_addrmap.h"

#include <string.h>

/* Strict: every length prefix is bounds-checked and the record must end at
** nData. */
static int isCommitChunk(const u8 *data, int nData){
  const u8 *p = data;
  const u8 *pEnd = data + nData;
  int nPar;
  int i;

  if( nData < DOLTLITE_COMMIT_HDR_SIZE + 1
   || p[0]!=DOLTLITE_COMMIT_MAGIC0 || p[1]!=DOLTLITE_COMMIT_MAGIC1
   || p[2]!=DOLTLITE_COMMIT_MAGIC2 || p[3]!=DOLTLITE_COMMIT_V3 ){
    return 0;
  }
  p += DOLTLITE_COMMIT_HDR_SIZE;
  nPar = *p++;
  if( nPar > DOLTLITE_MAX_PARENTS ) return 0;
  if( pEnd - p < nPar*PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + 8 + 6 ){
    return 0;
  }
  p += nPar*PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + 8;
  for(i=0; i<3; i++){
    int n;
    if( pEnd - p < 2 ) return 0;
    n = p[0] | (p[1]<<8);
    p += 2;
    if( pEnd - p < n ) return 0;
    p += n;
  }
  while( p != pEnd ){
    u32 nExt;
    if( pEnd - p < 5 ) return 0;
    nExt = (u32)p[1] | ((u32)p[2]<<8) | ((u32)p[3]<<16) | ((u32)p[4]<<24);
    p += 5;
    if( nExt > (u32)(pEnd - p) ) return 0;
    p += nExt;
  }
  return 1;
}

/* Order is load-bearing: a colliding check must run first or reject the
** impostor. Misreads are not parse errors — the walker treats bytes as
** child hashes, reports held chunks missing, and the damage is permanent.
** Check new formats against every tag and size. */
DoltliteChunkType doltliteClassifyChunk(const u8 *data, int nData){
  u32 m;

  if( !data || nData < 4 ) return CHUNK_UNKNOWN;

  m = (u32)data[0] | ((u32)data[1]<<8) |
      ((u32)data[2]<<16) | ((u32)data[3]<<24);
  if( m == PROLLY_NODE_MAGIC && nData >= 8 ){
    return CHUNK_PROLLY_NODE;
  }

  if( isCommitChunk(data, nData) ){
    return CHUNK_COMMIT;
  }

  /* The bytes after an overflow chunk's tag are the user's, so nothing
  ** below may get a chance to read meaning into them. */
  if( prollyOverflowIsDataChunk(data, nData) ) return CHUNK_OVERFLOW_DATA;
  if( prollyOverflowIsIndexChunk(data, nData) ) return CHUNK_OVERFLOW_INDEX;
  if( chunkStoreValidateWorkingSetBlob(data, nData)==SQLITE_OK ){
    return CHUNK_WORKING_SET;
  }

  return CHUNK_UNKNOWN;
}

static int enumerateProllyNodeChildren(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  DoltliteChildCb xLeaf,
  void *ctx
){
  ProllyNode node;
  int rc;
  int i;

  rc = prollyNodeParse(&node, data, nData);
  if( rc!=SQLITE_OK ) return rc;
  if( node.level == 0 ){
    for(i=0; i<(int)node.nItems; i++){
      const u8 *pVal;
      int nVal;
      ProllyOverflowRef ref;
      prollyNodeValue(&node, i, &pVal, &nVal);
      if( node.flags & PROLLY_NODE_ADDRS ){
        const u8 *pAddr;
        int nAddr, j;
        rc = prollyAddrMapLeafAddrs(pVal, nVal, &pAddr, &nAddr);
        if( rc!=SQLITE_OK ) return rc;
        for(j=0; j<nAddr; j++){
          ProllyHash h;
          memcpy(h.data, pAddr + j*PROLLY_HASH_SIZE, PROLLY_HASH_SIZE);
          if( prollyHashIsEmpty(&h) ) continue;
          rc = xChild(ctx, &h);
          if( rc!=SQLITE_OK ) return rc;
        }
      }
      if( !prollyValueIsOverflow(pVal, nVal) ) continue;
      rc = prollyOverflowParse(pVal, nVal, &ref);
      if( rc!=SQLITE_OK ) return rc;
      if( ref.nTotal==ref.nLocal ) continue;
      rc = (ref.nTotal-ref.nLocal<=PROLLY_OVERFLOW_CHUNK ? xLeaf : xChild)(
          ctx, &ref.tail);
      if( rc!=SQLITE_OK ) return rc;
    }
    return SQLITE_OK;
  }

  for(i=0; i<(int)node.nItems; i++){
    ProllyHash childHash;
    prollyNodeChildHash(&node, i, &childHash);
    rc = xChild(ctx, &childHash);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int enumerateOverflowIndexChildren(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  DoltliteChildCb xLeaf,
  void *ctx
){
  int rc = SQLITE_OK;
  int i;
  if( data[PROLLY_OVERFLOW_HDR-1]==1 ) xChild = xLeaf;
  for(i=PROLLY_OVERFLOW_HDR; i<nData && rc==SQLITE_OK; i+=PROLLY_HASH_SIZE){
    ProllyHash child;
    memcpy(child.data, data+i, PROLLY_HASH_SIZE);
    rc = xChild(ctx, &child);
  }
  return rc;
}

static int enumerateCommitChildren(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  void *ctx
){
  DoltliteCommit commit;
  int drc, rc = SQLITE_OK;
  int pi;

  memset(&commit, 0, sizeof(commit));
  drc = doltliteCommitDeserialize(data, nData, &commit);
  if( drc!=SQLITE_OK ) return drc;

  for(pi=0; pi<commit.nParents && rc==SQLITE_OK; pi++){
    rc = xChild(ctx, &commit.aParents[pi]);
  }
  if( rc==SQLITE_OK ){
    rc = xChild(ctx, &commit.catalogHash);
  }
  if( rc==SQLITE_OK && commit.bClosure && !prollyHashIsEmpty(&commit.closure) ){
    rc = xChild(ctx, &commit.closure);
  }
  if( rc==SQLITE_OK ) rc = doltliteCommitExtraAddrs(&commit, xChild, ctx);
  doltliteCommitClear(&commit);
  return rc;
}

/* nTables<0 for a segment of entries, which runs to pEnd. */
static int enumerateWorkingSetChildren(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  void *ctx
){
  ProllyHash h;
  int rc;

  if( nData!=WS_TOTAL_SIZE ) return SQLITE_CORRUPT;

  memcpy(h.data, data + WS_WORKING_CAT_OFF, PROLLY_HASH_SIZE);
  rc = xChild(ctx, &h);
  if( rc!=SQLITE_OK ) return rc;

  memcpy(h.data, data + WS_WORKING_COMMIT_OFF, PROLLY_HASH_SIZE);
  rc = xChild(ctx, &h);
  if( rc!=SQLITE_OK ) return rc;

  memcpy(h.data, data + WS_STAGED_OFF, PROLLY_HASH_SIZE);
  rc = xChild(ctx, &h);
  if( rc!=SQLITE_OK ) return rc;

  memcpy(h.data, data + WS_CONFLICTS_OFF, PROLLY_HASH_SIZE);
  rc = xChild(ctx, &h);
  if( rc!=SQLITE_OK ) return rc;

  if( data[WS_MERGING_OFF] ){
    memcpy(h.data, data + WS_MERGE_COMMIT_OFF, PROLLY_HASH_SIZE);
    rc = xChild(ctx, &h);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( data[WS_REBASING_OFF] ){
    memcpy(h.data, data + WS_PRE_REBASE_CAT_OFF, PROLLY_HASH_SIZE);
    rc = xChild(ctx, &h);
    if( rc!=SQLITE_OK ) return rc;
    memcpy(h.data, data + WS_REBASE_ONTO_OFF, PROLLY_HASH_SIZE);
    rc = xChild(ctx, &h);
    if( rc!=SQLITE_OK ) return rc;
  }

  memcpy(h.data, data + WS_CONSTRAINT_VIOLATIONS_OFF, PROLLY_HASH_SIZE);
  return xChild(ctx, &h);
}

int doltliteEnumerateChunkChildren(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  void *ctx
){
  return doltliteEnumerateChunkChildrenEx(data, nData, xChild, xChild, ctx);
}

int doltliteEnumerateChunkChildrenEx(
  const u8 *data,
  int nData,
  DoltliteChildCb xChild,
  DoltliteChildCb xLeaf,
  void *ctx
){
  DoltliteChunkType type = doltliteClassifyChunk(data, nData);

  switch( type ){
    case CHUNK_PROLLY_NODE:
      return enumerateProllyNodeChildren(data, nData, xChild, xLeaf, ctx);
    case CHUNK_COMMIT:
      return enumerateCommitChildren(data, nData, xChild, ctx);
    case CHUNK_WORKING_SET:
      return enumerateWorkingSetChildren(data, nData, xChild, ctx);
    case CHUNK_OVERFLOW_INDEX:
      return enumerateOverflowIndexChildren(data, nData, xChild, xLeaf, ctx);
    case CHUNK_OVERFLOW_DATA:
      return SQLITE_OK;
    case CHUNK_UNKNOWN:
    default:
      return SQLITE_CORRUPT;
  }
}

#endif
