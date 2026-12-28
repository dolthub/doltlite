
#ifdef DOLTLITE_PROLLY
#ifdef DOLTLITE_PROLLY_CHECK

#include "sqliteInt.h"
#include "prolly_node.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_check.h"
#include "prolly_overflow.h"
#include "chunk_store.h"
#include <string.h>

typedef struct ProllyKeyCopy ProllyKeyCopy;
struct ProllyKeyCopy {
  u8 *pKey;
  int nKey;
  i64 iKey;
};

static int checkSubtree(
  ChunkStore *pStore,
  const ProllyHash *pHash,
  u8 flags,
  int expectedLevel,
  ProllyKeyCopy *pFirstOut,
  ProllyKeyCopy *pLastOut,
  u64 *pSubtreeCount,
  char **pzErr
);

static int checkLoadAndParseNode(
  ChunkStore *pStore,
  const ProllyHash *pHash,
  u8 flags,
  int expectedLevel,
  u8 **ppData,
  ProllyNode *pNode,
  char **pzErr
){
  u8 *pData = 0;
  int nData = 0;
  int nDataPhys = 0;
  ProllyHash computed;
  int rc;

  *ppData = 0;
  rc = chunkStoreGetSparse(pStore, pHash, &pData, &nData, &nDataPhys);
  *ppData = pData;
  if( rc!=SQLITE_OK ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf(
        "chunkStoreGetSparse failed rc=%d hash=%02x%02x%02x%02x%02x%02x%02x%02x",
        rc, pHash->data[0], pHash->data[1], pHash->data[2], pHash->data[3],
        pHash->data[4], pHash->data[5], pHash->data[6], pHash->data[7]);
    }
    /* A chunk the store cannot supply is the store's damage, not a tree
    ** the caller built wrong; the caller tells the two apart by this. */
    return rc==SQLITE_CORRUPT ? SQLITE_IOERR_CORRUPTFS : rc;
  }

  /* Get verifies disk reads only. */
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
    return SQLITE_CORRUPT;
  }

  rc = prollyNodeParseSparse(pNode, pData, nData, nDataPhys);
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
    return rc;
  }

  if( (pNode->flags & (PROLLY_NODE_INTKEY|PROLLY_NODE_BLOBKEY))
        != (flags & (PROLLY_NODE_INTKEY|PROLLY_NODE_BLOBKEY)) ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf("flags=0x%x expected=0x%x",
                               (unsigned)pNode->flags, (unsigned)flags);
    }
    return SQLITE_CORRUPT;
  }

  if( expectedLevel<0 ){
    if( (int)pNode->level>=PROLLY_CURSOR_MAX_DEPTH ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf("root level=%d exceeds max depth %d",
                                 (int)pNode->level, PROLLY_CURSOR_MAX_DEPTH);
      }
      return SQLITE_CORRUPT;
    }
  }else if( (int)pNode->level!=expectedLevel ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf("level=%d expected=%d",
                               (int)pNode->level, expectedLevel);
    }
    return SQLITE_CORRUPT;
  }

  if( pNode->nItems==0 ){
    if( pzErr ){
      *pzErr = sqlite3_mprintf("empty non-root node level=%d", (int)pNode->level);
    }
    return SQLITE_CORRUPT;
  }

  return SQLITE_OK;
}

static int checkNodeKeysAscending(
  const ProllyNode *pNode,
  u8 flags,
  int wantFirstKey,
  ProllyKeyCopy *pFirst,
  ProllyKeyCopy *pLast,
  char **pzErr
){
  u8 isInt = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;
  int i;

  for(i=0; i<(int)pNode->nItems; i++){
    const u8 *pKey;
    int nKey;
    i64 iKey = 0;

    prollyNodeKey(pNode, i, &pKey, &nKey);
    if( isInt ){
      iKey = prollyNodeIntKey(pNode, i);
    }

    if( pNode->level==0 ){
      const u8 *pVal;
      int nVal;
      int nAvail;
      ProllyOverflowRef ref;
      prollyNodeValueSpan(pNode, i, &pVal, &nVal, &nAvail);
      if( nAvail>0 && pVal[0]==0
       ? (nAvail<nVal || prollyOverflowParse(pVal, nVal, &ref)!=SQLITE_OK)
       : nVal>PROLLY_OVERFLOW_THRESHOLD ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf(
            "leaf value at idx=%d is neither inline nor a reference: %d bytes",
            i, nVal);
        }
        return SQLITE_CORRUPT;
      }
    }

    if( i==0 && pNode->level==0 && wantFirstKey ){
      if( nKey>0 ){
        pFirst->pKey = sqlite3_malloc(nKey);
        if( !pFirst->pKey ){
          if( pzErr ){
            *pzErr = sqlite3_mprintf("OOM copying first key");
          }
          return SQLITE_NOMEM;
        }
        memcpy(pFirst->pKey, pKey, nKey);
      }
      pFirst->nKey = nKey;
      pFirst->iKey = iKey;
    }

    if( i>0 ){
      int c = prollyCompareKeys(flags,
                                pLast->pKey, pLast->nKey, pLast->iKey,
                                pKey, nKey, iKey);
      if( c>=0 ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf(
            "keys not strictly ascending at level=%d idx=%d cmp=%d",
            (int)pNode->level, i, c);
        }
        return SQLITE_CORRUPT;
      }
    }

    sqlite3_free(pLast->pKey);
    pLast->pKey = 0;
    if( nKey>0 ){
      pLast->pKey = sqlite3_malloc(nKey);
      if( !pLast->pKey ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf("OOM copying key");
        }
        return SQLITE_NOMEM;
      }
      memcpy(pLast->pKey, pKey, nKey);
    }
    pLast->nKey = nKey;
    pLast->iKey = iKey;
  }

  return SQLITE_OK;
}

static int checkInternalChildren(
  ChunkStore *pStore,
  const ProllyNode *pNode,
  u8 flags,
  int wantFirstKey,
  ProllyKeyCopy *pFirst,
  u64 *pTotalCount,
  char **pzErr
){
  u8 isInt = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;
  u64 totalCount = 0;
  ProllyKeyCopy childFirst;
  ProllyKeyCopy childLast;
  int i;
  int rc = SQLITE_OK;

  memset(&childFirst, 0, sizeof(childFirst));
  memset(&childLast, 0, sizeof(childLast));

  for(i=0; i<(int)pNode->nItems; i++){
    ProllyHash childHash;
    u64 childCount = 0;
    const u8 *pParentKey;
    int nParentKey;
    i64 iParentKey = 0;
    int c;

    prollyNodeChildHash(pNode, i, &childHash);
    rc = checkSubtree(pStore, &childHash, flags,
                      (int)pNode->level - 1,
                      &childFirst, &childLast,
                      &childCount, pzErr);
    if( rc!=SQLITE_OK ) goto done;

    if( i==0 ){
      if( wantFirstKey ){
        *pFirst = childFirst;
        childFirst.pKey = 0;
      }
    }else{
      const u8 *pPrevParentKey;
      int nPrevParentKey;
      i64 iPrevParentKey = 0;
      prollyNodeKey(pNode, i-1, &pPrevParentKey, &nPrevParentKey);
      if( isInt ){
        iPrevParentKey = prollyNodeIntKey(pNode, i-1);
      }
      c = prollyCompareKeys(flags,
                            pPrevParentKey, nPrevParentKey, iPrevParentKey,
                            childFirst.pKey, childFirst.nKey, childFirst.iKey);
      if( c>=0 ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf(
            "cross-subtree key order violation at level=%d idx=%d cmp=%d",
            (int)pNode->level, i, c);
        }
        rc = SQLITE_CORRUPT;
        goto done;
      }
    }
    sqlite3_free(childFirst.pKey);
    childFirst.pKey = 0;

    prollyNodeKey(pNode, i, &pParentKey, &nParentKey);
    if( isInt ){
      iParentKey = prollyNodeIntKey(pNode, i);
    }
    c = prollyCompareKeys(flags,
                          pParentKey, nParentKey, iParentKey,
                          childLast.pKey, childLast.nKey, childLast.iKey);
    sqlite3_free(childLast.pKey);
    childLast.pKey = 0;
    if( c!=0 ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf(
          "boundary mismatch at level=%d idx=%d cmp=%d",
          (int)pNode->level, i, c);
      }
      rc = SQLITE_CORRUPT;
      goto done;
    }

    if( prollyNodeHasSubtreeCounts(pNode) ){
      u64 storedCount = prollyNodeChildSubtreeCount(pNode, i);
      if( storedCount!=childCount ){
        if( pzErr ){
          *pzErr = sqlite3_mprintf(
            "subtree count mismatch at level=%d idx=%d stored=%llu actual=%llu",
            (int)pNode->level, i,
            (unsigned long long)storedCount,
            (unsigned long long)childCount);
        }
        rc = SQLITE_CORRUPT;
        goto done;
      }
    }

    if( totalCount > (~(u64)0) - childCount ){
      if( pzErr ){
        *pzErr = sqlite3_mprintf(
          "subtree count overflow at level=%d idx=%d",
          (int)pNode->level, i);
      }
      rc = SQLITE_CORRUPT;
      goto done;
    }
    totalCount += childCount;
  }

  *pTotalCount = totalCount;
  rc = SQLITE_OK;

done:
  sqlite3_free(childFirst.pKey);
  sqlite3_free(childLast.pKey);
  return rc;
}

static int checkSubtree(
  ChunkStore *pStore,
  const ProllyHash *pHash,
  u8 flags,
  int expectedLevel,
  ProllyKeyCopy *pFirstOut,
  ProllyKeyCopy *pLastOut,
  u64 *pSubtreeCount,
  char **pzErr
){
  u8 *pData = 0;
  ProllyNode node;
  ProllyKeyCopy firstKey;
  ProllyKeyCopy lastKey;
  u64 totalCount = 0;
  int rc;

  memset(&firstKey, 0, sizeof(firstKey));
  memset(&lastKey, 0, sizeof(lastKey));
  if( pFirstOut ) memset(pFirstOut, 0, sizeof(*pFirstOut));
  if( pLastOut ) memset(pLastOut, 0, sizeof(*pLastOut));
  if( pSubtreeCount ) *pSubtreeCount = 0;

  rc = checkLoadAndParseNode(pStore, pHash, flags, expectedLevel,
                             &pData, &node, pzErr);
  if( rc!=SQLITE_OK ) goto done;

  rc = checkNodeKeysAscending(&node, flags, pFirstOut!=0,
                              &firstKey, &lastKey, pzErr);
  if( rc!=SQLITE_OK ) goto done;

  if( node.level==0 ){
    totalCount = (u64)node.nItems;
  }else{
    rc = checkInternalChildren(pStore, &node, flags, pFirstOut!=0,
                               &firstKey, &totalCount, pzErr);
    if( rc!=SQLITE_OK ) goto done;
  }

  if( pFirstOut ){
    *pFirstOut = firstKey;
    firstKey.pKey = 0;
  }
  if( pLastOut ){
    *pLastOut = lastKey;
    lastKey.pKey = 0;
  }
  if( pSubtreeCount ){
    *pSubtreeCount = totalCount;
  }
  rc = SQLITE_OK;

done:
  sqlite3_free(firstKey.pKey);
  sqlite3_free(lastKey.pKey);
  sqlite3_free(pData);
  return rc;
}

int prollyCheckTree(
  ChunkStore *pStore,
  const ProllyHash *pRoot,
  u8 flags,
  char **pzErr
){
  ProllyKeyCopy lastKey;
  u64 subtreeCount = 0;
  int rc;

  memset(&lastKey, 0, sizeof(lastKey));
  if( pzErr ) *pzErr = 0;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;

  rc = checkSubtree(pStore, pRoot, flags, -1,
                    0, &lastKey, &subtreeCount, pzErr);
  sqlite3_free(lastKey.pKey);
  return rc;
}

#endif
#endif
