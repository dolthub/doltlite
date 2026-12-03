
#ifdef DOLTLITE_PROLLY
#ifdef DOLTLITE_PROLLY_CHECK

#include "sqliteInt.h"
#include "prolly_node.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_check.h"
#include "chunk_store.h"
#include <string.h>

static int checkSubtree(
  ChunkStore *pStore,
  const ProllyHash *pHash,
  u8 flags,
  int expectedLevel,
  u8 **ppFirstKey,
  int *pnFirstKey,
  i64 *piFirstKey,
  u8 **ppLastKey,
  int *pnLastKey,
  i64 *piLastKey,
  u64 *pSubtreeCount,
  char **pzErr
){
  u8 *pData = 0;
  int nData = 0;
  int nDataPhys = 0;
  ProllyNode node;
  int rc;
  int i;
  u8 *pFirstKey = 0;
  int nFirstKey = 0;
  i64 iFirstKey = 0;
  u8 *pPrevKey = 0;
  int nPrevKey = 0;
  i64 iPrevKey = 0;
  u64 totalCount = 0;
  u8 isInt = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;

  if( ppFirstKey ) *ppFirstKey = 0;
  if( pnFirstKey ) *pnFirstKey = 0;
  if( piFirstKey ) *piFirstKey = 0;
  if( ppLastKey ) *ppLastKey = 0;
  if( pnLastKey ) *pnLastKey = 0;
  if( piLastKey ) *piLastKey = 0;
  if( pSubtreeCount ) *pSubtreeCount = 0;

  rc = chunkStoreGetSparse(pStore, pHash, &pData, &nData, &nDataPhys);
  if( rc!=SQLITE_OK ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf(
        "chunkStoreGetSparse failed rc=%d hash=%02x%02x%02x%02x%02x%02x%02x%02x",
        rc, pHash->data[0], pHash->data[1], pHash->data[2], pHash->data[3],
        pHash->data[4], pHash->data[5], pHash->data[6], pHash->data[7]);
    }
    return rc;
  }

  /* Get verifies disk reads only. */
  {
    ProllyHash computed;
    if( nDataPhys<nData ){
      prollyHashComputeZeroTail(pData, nDataPhys,
                                (sqlite3_int64)nData - nDataPhys, &computed);
    }else{
      prollyHashCompute(pData, nData, &computed);
    }
    if( prollyHashCompare(&computed, pHash) != 0 ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf(
          "chunk content does not hash to its store key: "
          "expected=%02x%02x%02x%02x%02x%02x%02x%02x "
          "computed=%02x%02x%02x%02x%02x%02x%02x%02x nData=%d",
          pHash->data[0], pHash->data[1], pHash->data[2], pHash->data[3],
          pHash->data[4], pHash->data[5], pHash->data[6], pHash->data[7],
          computed.data[0], computed.data[1], computed.data[2], computed.data[3],
          computed.data[4], computed.data[5], computed.data[6], computed.data[7],
          nData);
      }
      sqlite3_free(pData);
      return SQLITE_CORRUPT;
    }
  }

  rc = prollyNodeParseSparse(&node, pData, nData, nDataPhys);
  if( rc!=SQLITE_OK ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf(
        "prollyNodeParseSparse failed rc=%d nData=%d nDataPhys=%d level=%d count=%u flags=0x%02x"
        " hash=%02x%02x%02x%02x%02x%02x%02x%02x",
        rc, nData, nDataPhys,
        nDataPhys>=5 ? (int)pData[4] : -1,
        nDataPhys>=7 ? (unsigned)(pData[5] | (pData[6]<<8)) : 0u,
        nDataPhys>=8 ? (unsigned)pData[7] : 0u,
        pHash->data[0], pHash->data[1], pHash->data[2], pHash->data[3],
        pHash->data[4], pHash->data[5], pHash->data[6], pHash->data[7]);
    }
    sqlite3_free(pData);
    return rc;
  }

  if( (node.flags & (PROLLY_NODE_INTKEY|PROLLY_NODE_BLOBKEY))
        != (flags & (PROLLY_NODE_INTKEY|PROLLY_NODE_BLOBKEY)) ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf("flags=0x%x expected=0x%x",
                               (unsigned)node.flags, (unsigned)flags);
    }
    sqlite3_free(pData);
    return SQLITE_CORRUPT;
  }

  if( expectedLevel<0 ){
    if( (int)node.level>=PROLLY_CURSOR_MAX_DEPTH ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf("root level=%d exceeds max depth %d",
                                 (int)node.level, PROLLY_CURSOR_MAX_DEPTH);
      }
      sqlite3_free(pData);
      return SQLITE_CORRUPT;
    }
  }else if( (int)node.level!=expectedLevel ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf("level=%d expected=%d",
                               (int)node.level, expectedLevel);
    }
    sqlite3_free(pData);
    return SQLITE_CORRUPT;
  }

  if( node.nItems==0 ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf("empty non-root node level=%d", (int)node.level);
    }
    sqlite3_free(pData);
    return SQLITE_CORRUPT;
  }

  for(i=0; i<(int)node.nItems; i++){
    const u8 *pKey;
    int nKey;
    i64 iKey = 0;

    prollyNodeKey(&node, i, &pKey, &nKey);
    if( isInt ){
      iKey = prollyNodeIntKey(&node, i);
    }

    if( i==0 && node.level==0 && ppFirstKey ){
      if( nKey>0 ){
        pFirstKey = sqlite3_malloc(nKey);
        if( !pFirstKey ){
          sqlite3_free(pData);
          if( pzErr ){
            *pzErr = sqlite3_mprintf("OOM copying first key");
          }
          return SQLITE_NOMEM;
        }
        memcpy(pFirstKey, pKey, nKey);
      }
      nFirstKey = nKey;
      iFirstKey = iKey;
    }

    if( i>0 ){
      int c = prollyCompareKeys(flags,
                                pPrevKey, nPrevKey, iPrevKey,
                                pKey, nKey, iKey);
      if( c>=0 ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf(
            "keys not strictly ascending at level=%d idx=%d cmp=%d",
            (int)node.level, i, c);
        }
        sqlite3_free(pFirstKey);
        sqlite3_free(pPrevKey);
        sqlite3_free(pData);
        return SQLITE_CORRUPT;
      }
    }

    sqlite3_free(pPrevKey);
    pPrevKey = 0;
    if( nKey>0 ){
      pPrevKey = sqlite3_malloc(nKey);
      if( !pPrevKey ){
        sqlite3_free(pFirstKey);
        sqlite3_free(pData);
        if( pzErr ){
          *pzErr = sqlite3_mprintf("OOM copying key");
        }
        return SQLITE_NOMEM;
      }
      memcpy(pPrevKey, pKey, nKey);
    }
    nPrevKey = nKey;
    iPrevKey = iKey;
  }

  if( node.level==0 ){
    totalCount = (u64)node.nItems;
  }else{
    for(i=0; i<(int)node.nItems; i++){
      ProllyHash childHash;
      u8 *pChildFirstKey = 0;
      int nChildFirstKey = 0;
      i64 iChildFirstKey = 0;
      u8 *pChildLastKey = 0;
      int nChildLastKey = 0;
      i64 iChildLastKey = 0;
      u64 childCount = 0;
      const u8 *pParentKey;
      int nParentKey;
      i64 iParentKey = 0;
      int c;

      prollyNodeChildHash(&node, i, &childHash);
      rc = checkSubtree(pStore, &childHash, flags,
                        (int)node.level - 1,
                        &pChildFirstKey, &nChildFirstKey, &iChildFirstKey,
                        &pChildLastKey, &nChildLastKey, &iChildLastKey,
                        &childCount,
                        pzErr);
      if( rc!=SQLITE_OK ){
        sqlite3_free(pChildFirstKey);
        sqlite3_free(pChildLastKey);
        sqlite3_free(pFirstKey);
        sqlite3_free(pPrevKey);
        sqlite3_free(pData);
        return rc;
      }

      if( i==0 ){
        if( ppFirstKey ){
          pFirstKey = pChildFirstKey;
          nFirstKey = nChildFirstKey;
          iFirstKey = iChildFirstKey;
          pChildFirstKey = 0;
        }
      }else{
        const u8 *pPrevParentKey;
        int nPrevParentKey;
        i64 iPrevParentKey = 0;
        prollyNodeKey(&node, i-1, &pPrevParentKey, &nPrevParentKey);
        if( isInt ){
          iPrevParentKey = prollyNodeIntKey(&node, i-1);
        }
        c = prollyCompareKeys(flags,
                              pPrevParentKey, nPrevParentKey, iPrevParentKey,
                              pChildFirstKey, nChildFirstKey, iChildFirstKey);
        if( c>=0 ){
          if( pzErr ){
            *pzErr = sqlite3_mprintf(
              "cross-subtree key order violation at level=%d idx=%d cmp=%d",
              (int)node.level, i, c);
          }
          sqlite3_free(pChildFirstKey);
          sqlite3_free(pChildLastKey);
          sqlite3_free(pFirstKey);
          sqlite3_free(pPrevKey);
          sqlite3_free(pData);
          return SQLITE_CORRUPT;
        }
      }
      sqlite3_free(pChildFirstKey);
      pChildFirstKey = 0;

      prollyNodeKey(&node, i, &pParentKey, &nParentKey);
      if( isInt ){
        iParentKey = prollyNodeIntKey(&node, i);
      }
      c = prollyCompareKeys(flags,
                            pParentKey, nParentKey, iParentKey,
                            pChildLastKey, nChildLastKey, iChildLastKey);
      sqlite3_free(pChildLastKey);
      pChildLastKey = 0;
      if( c!=0 ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf(
            "boundary mismatch at level=%d idx=%d cmp=%d",
            (int)node.level, i, c);
        }
        sqlite3_free(pFirstKey);
        sqlite3_free(pPrevKey);
        sqlite3_free(pData);
        return SQLITE_CORRUPT;
      }

      if( prollyNodeHasSubtreeCounts(&node) ){
        u64 storedCount = prollyNodeChildSubtreeCount(&node, i);
        if( storedCount!=childCount ){
          if( pzErr ){
            *pzErr = sqlite3_mprintf(
              "subtree count mismatch at level=%d idx=%d stored=%llu actual=%llu",
              (int)node.level, i,
              (unsigned long long)storedCount,
              (unsigned long long)childCount);
          }
          sqlite3_free(pFirstKey);
          sqlite3_free(pPrevKey);
          sqlite3_free(pData);
          return SQLITE_CORRUPT;
        }
      }

      if( totalCount > (~(u64)0) - childCount ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf(
            "subtree count overflow at level=%d idx=%d",
            (int)node.level, i);
        }
        sqlite3_free(pFirstKey);
        sqlite3_free(pPrevKey);
        sqlite3_free(pData);
        return SQLITE_CORRUPT;
      }
      totalCount += childCount;
    }
  }

  if( ppFirstKey ){
    *ppFirstKey = pFirstKey;
    if( pnFirstKey ) *pnFirstKey = nFirstKey;
    if( piFirstKey ) *piFirstKey = iFirstKey;
    pFirstKey = 0;
  }
  if( ppLastKey ){
    *ppLastKey = pPrevKey;
    if( pnLastKey ) *pnLastKey = nPrevKey;
    if( piLastKey ) *piLastKey = iPrevKey;
    pPrevKey = 0;
  }
  if( pSubtreeCount ){
    *pSubtreeCount = totalCount;
  }

  sqlite3_free(pFirstKey);
  sqlite3_free(pPrevKey);
  sqlite3_free(pData);
  return SQLITE_OK;
}

int prollyCheckTree(
  ChunkStore *pStore,
  const ProllyHash *pRoot,
  u8 flags,
  char **pzErr
){
  u8 *pLastKey = 0;
  int nLastKey = 0;
  i64 iLastKey = 0;
  u64 subtreeCount = 0;
  int rc;

  if( pzErr ) *pzErr = 0;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;

  rc = checkSubtree(pStore, pRoot, flags, -1,
                    0, 0, 0,
                    &pLastKey, &nLastKey, &iLastKey,
                    &subtreeCount, pzErr);
  sqlite3_free(pLastKey);
  return rc;
}

#endif
#endif
