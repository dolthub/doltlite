
#ifdef DOLTLITE_PROLLY

#include "prolly_chunker.h"
#include "prolly_cursor.h"
#include "prolly_xxhash.h"

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>

static int initLevel(ProllyChunker *ch, int level);
static int flushLevel(ProllyChunker *ch, int level);
static int addToLevel(ProllyChunker *ch, int level,
                      const u8 *pKey, int nKey,
                      const u8 *pVal, int nVal, i64 nZeroTail,
                      u64 childSubtreeCount);
static int finishFlushLevel(ProllyChunker *ch, int level, int bDefer,
                            ProllyHash *pHash);
static int hasPendingAncestorLevels(const ProllyChunker *ch, int level);

static int initLevel(ProllyChunker *ch, int level){
  ProllyChunkerLevel *pLevel;

  assert( level >= 0 && level < PROLLY_CURSOR_MAX_DEPTH );

  pLevel = &ch->aLevel[level];
  memset(pLevel, 0, sizeof(ProllyChunkerLevel));

  prollyNodeBuilderInit(&pLevel->builder, (u8)level, ch->flags);

  pLevel->nItems = 0;
  pLevel->nBytes = 0;
  pLevel->subtreeCount = 0;

  return SQLITE_OK;
}

static void builderLastKey(ProllyNodeBuilder *b,
                           const u8 **ppKey, int *pnKey){
  int n = b->nItems;
  u32 off0, off1;
  assert( n > 0 );
  off0 = b->aKeyOff[n - 1];
  off1 = b->aKeyOff[n];
  *ppKey = b->pKeyBuf + off0;
  *pnKey = (int)(off1 - off0);
}

static void resetLevel(ProllyChunkerLevel *pLevel){
  prollyNodeBuilderReset(&pLevel->builder);
  pLevel->nItems = 0;
  pLevel->nBytes = 0;
  pLevel->subtreeCount = 0;
}

static int flushLevel(ProllyChunker *ch, int level){
  ProllyChunkerLevel *pLevel = &ch->aLevel[level];
  ProllyHash hash;
  const u8 *pLastKey;
  int nLastKey;
  u64 flushedCount;
  int rc;

  builderLastKey(&pLevel->builder, &pLastKey, &nLastKey);
  flushedCount = pLevel->subtreeCount;

  rc = finishFlushLevel(ch, level, 1, &hash);
  if( rc!=SQLITE_OK ) return rc;

  if( level + 1 >= PROLLY_CURSOR_MAX_DEPTH ){
    return SQLITE_FULL;
  }

  rc = addToLevel(ch, level + 1,
                  pLastKey, nLastKey,
                  hash.data, PROLLY_HASH_SIZE, 0,
                  flushedCount);
  if( rc!=SQLITE_OK ) return rc;

  resetLevel(pLevel);
  return SQLITE_OK;
}

static int deferLeaf(
  ProllyChunker *ch, u8 *pData, int nData, u8 bCache,
  ProllyCacheEntry *pOldEntry, u64 dirtyMask, int bKeepParsed
){
  ProllyChunkerLeaf *p;
  if( ch->nLeaf==ch->nLeafAlloc ){
    int nNew = ch->nLeafAlloc ? ch->nLeafAlloc*2 : 64;
    ProllyChunkerLeaf *aNew;
    sqlite3BeginBenignMalloc();
    aNew = sqlite3_realloc64(ch->aLeaf, (u64)nNew*sizeof(ProllyChunkerLeaf));
    sqlite3EndBenignMalloc();
    if( !aNew ) return SQLITE_NOMEM;
    ch->aLeaf = aNew;
    ch->nLeafAlloc = nNew;
  }
  p = &ch->aLeaf[ch->nLeaf++];
  p->pData = pData;
  p->nData = nData;
  p->iItem = ch->nLevels>1 ? ch->aLevel[1].builder.nItems : 0;
  p->bCache = bCache;
  p->bKeepParsed = 0;
  p->pOldEntry = 0;
  p->dirtyMask = 0;
  if( ch->pCache && pOldEntry ){
    int bUseDirty = (pOldEntry->aChunkCV && pOldEntry->nChunkCV>=2
                     && dirtyMask!=0 && nData>1024
                     && nData<=PROLLY_HASH_MAX_CVS*1024);
    int bUseParsed = (bCache && bKeepParsed && pOldEntry->node.pData!=0);
    if( bUseDirty || bUseParsed ){
      pOldEntry->nRef++;
      p->pOldEntry = pOldEntry;
      if( bUseDirty ) p->dirtyMask = dirtyMask;
      if( bUseParsed ) p->bKeepParsed = 1;
    }
  }
  return SQLITE_OK;
}

#define CHUNKER_WIRE_CAP 320
#define CHUNKER_LEAF_BATCH 64
#define CHUNKER_CV_POOL 256

static SQLITE_NOINLINE void hashLeafBatch(
  const ProllyChunker *ch,
  int iStart,
  int n,
  int bHasDirty,
  ProllyHash *aHash,
  u8 *const *apCV,
  int *anCV
){
  int j;
  if( bHasDirty ){
    ProllyDirtyHashItem aItems[CHUNKER_LEAF_BATCH];
    for(j=0; j<n; j++){
      const ProllyChunkerLeaf *p = &ch->aLeaf[iStart+j];
      aItems[j].pData = p->pData;
      aItems[j].nData = p->nData;
      if( p->pOldEntry && p->pOldEntry->aChunkCV && p->dirtyMask ){
        aItems[j].aOldCVs = p->pOldEntry->aChunkCV;
        aItems[j].nOldCVs = (int)p->pOldEntry->nChunkCV;
        aItems[j].dirtyMask = p->dirtyMask;
      }else{
        aItems[j].aOldCVs = 0;
        aItems[j].nOldCVs = 0;
        aItems[j].dirtyMask = 0;
      }
      aItems[j].pOutHash = &aHash[j];
      aItems[j].aOutCVs = apCV[j];
      aItems[j].maxOutCVs = apCV[j] ? PROLLY_HASH_MAX_CVS : 0;
      aItems[j].nOutCVs = 0;
    }
    prollyHashRehashDirtyMany(aItems, n);
    for(j=0; j<n; j++) anCV[j] = aItems[j].nOutCVs;
  }else{
    const u8 *apData[CHUNKER_LEAF_BATCH];
    int anData[CHUNKER_LEAF_BATCH];
    for(j=0; j<n; j++){
      apData[j] = ch->aLeaf[iStart+j].pData;
      anData[j] = ch->aLeaf[iStart+j].nData;
    }
    prollyHashComputeManyWithCVs(apData, anData, n, aHash,
                                 ch->pCache ? apCV : 0,
                                 PROLLY_HASH_MAX_CVS, anCV);
  }
}

static SQLITE_NOINLINE int resolveLeaves(
  ProllyChunker *ch,
  int *aWireSlot,
  ProllyCacheEntry **apWireChild,
  int nWireCap,
  int *pnWired,
  u64 *pStartGen
){
  ProllyNodeBuilder *b = &ch->aLevel[1].builder;
  u8 aCVPool[CHUNKER_CV_POOL * 32];
  ProllyHash aHash[CHUNKER_LEAF_BATCH];
  u8 *apCV[CHUNKER_LEAF_BATCH];
  int anCV[CHUNKER_LEAF_BATCH];
  int rc = SQLITE_OK;
  int nWired = 0;
  int bWire = (aWireSlot && apWireChild && ch->pCache
               && ch->pCache->nEvictCooldown==0
               && !prollyCacheUnderPressure(ch->pCache));
  u64 startGen = bWire ? ch->pCache->evictGen : 0;
  int i = 0, j;
  while( i<ch->nLeaf && rc==SQLITE_OK ){
    int n = 0;
    int poolUsed = 0;
    int bHasDirty = 0;
    while( i+n<ch->nLeaf && n<CHUNKER_LEAF_BATCH ){
      const ProllyChunkerLeaf *p = &ch->aLeaf[i+n];
      int nChunks = (p->nData + 1023) >> 10;
      if( p->bCache && ch->pCache && nChunks>=2
       && nChunks<=PROLLY_HASH_MAX_CVS ){
        if( poolUsed + nChunks > CHUNKER_CV_POOL && n>0 ) break;
        apCV[n] = &aCVPool[poolUsed * 32];
        poolUsed += nChunks;
      }else{
        apCV[n] = 0;
      }
      anCV[n] = 0;
      if( p->pOldEntry && p->dirtyMask ) bHasDirty = 1;
      n++;
    }
    hashLeafBatch(ch, i, n, bHasDirty, aHash, apCV, anCV);
    for(j=0; j<n && rc==SQLITE_OK; j++){
      ProllyChunkerLeaf *p = &ch->aLeaf[i+j];
      assert( p->iItem<b->nItems );
      rc = chunkStorePutHashed(ch->pStore, p->pData, p->nData, &aHash[j]);
      if( rc!=SQLITE_OK ){
        if( p->pOldEntry ){
          prollyCacheRelease(ch->pCache, p->pOldEntry);
          p->pOldEntry = 0;
        }
        break;
      }
      memcpy(b->pValBuf + b->aValOff[p->iItem], aHash[j].data,
             PROLLY_HASH_SIZE);
      if( p->bCache && ch->pCache ){
        ProllyCacheEntry *pEntry;
        pEntry = (p->bKeepParsed && p->pOldEntry)
          ? prollyCachePutParsedOwnedWithCVs(ch->pCache, &aHash[j], p->pData,
                                             p->nData, &p->pOldEntry->node,
                                             apCV[j], anCV[j], &rc)
          : prollyCachePutOwnedWithCVs(ch->pCache, &aHash[j], p->pData,
                                       p->nData, apCV[j], anCV[j], &rc);
        p->pData = 0;
        if( pEntry ){
          if( bWire && ch->pCache->evictGen==startGen
           && !pEntry->bTransient && nWired<nWireCap ){
            aWireSlot[nWired] = p->iItem;
            apWireChild[nWired] = pEntry;
            nWired++;
          }
          prollyCacheRelease(ch->pCache, pEntry);
        }
      }else{
        sqlite3_free(p->pData);
        p->pData = 0;
      }
      if( p->pOldEntry ){
        prollyCacheRelease(ch->pCache, p->pOldEntry);
        p->pOldEntry = 0;
      }
    }
    i += n;
  }
  if( rc!=SQLITE_OK ){
    for(i=0; i<ch->nLeaf; i++){
      if( ch->aLeaf[i].pOldEntry && ch->pCache ){
        prollyCacheRelease(ch->pCache, ch->aLeaf[i].pOldEntry);
        ch->aLeaf[i].pOldEntry = 0;
      }
      if( ch->aLeaf[i].pData ){
        sqlite3_free(ch->aLeaf[i].pData);
        ch->aLeaf[i].pData = 0;
      }
    }
  }
  ch->nLeaf = 0;
  if( pnWired ) *pnWired = (bWire && ch->pCache->evictGen==startGen) ? nWired : 0;
  if( pStartGen ) *pStartGen = startGen;
  return rc;
}

static int finishFlushLevel(ProllyChunker *ch, int level, int bDefer,
                            ProllyHash *pHash){
  ProllyChunkerLevel *pLevel = &ch->aLevel[level];
  u8 *pData = 0;
  int nData = 0;
  i64 nZeroTail = 0;
  int aWireSlot[CHUNKER_WIRE_CAP];
  ProllyCacheEntry *apWireChild[CHUNKER_WIRE_CAP];
  int nWired = 0;
  u64 startGen = 0;
  u8 aCVs[PROLLY_HASH_MAX_CVS * 32];
  int nCVs = 0;
  int rc;

  assert( pLevel->builder.nItems > 0 );

  if( level==1 && ch->nLeaf ){
    rc = resolveLeaves(ch, aWireSlot, apWireChild, CHUNKER_WIRE_CAP,
                       &nWired, &startGen);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = prollyNodeBuilderFinishSparse(&pLevel->builder, &pData, &nData,
                                     &nZeroTail);
  if( rc!=SQLITE_OK ) return rc;

  if( nZeroTail>0 ){
    /* Sparse leaves skip the cache; caching would materialize the tail. */
    rc = chunkStorePutSparse(ch->pStore, pData, nData - (int)nZeroTail,
                             nZeroTail, pHash);
    sqlite3_free(pData);
    return rc;
  }

  if( level==0 && bDefer
   && deferLeaf(ch, pData, nData, 1, 0, 0, 0)==SQLITE_OK ){
    memset(pHash, 0, sizeof(ProllyHash));
    return SQLITE_OK;
  }

  if( ch->pCache && nData>1024 && nData<=PROLLY_HASH_MAX_CVS*1024 ){
    nCVs = prollyHashComputeWithCVs(pData, nData, pHash, aCVs,
                                    PROLLY_HASH_MAX_CVS);
    rc = chunkStorePutHashed(ch->pStore, pData, nData, pHash);
  }else{
    rc = chunkStorePut(ch->pStore, pData, nData, pHash);
  }
  if( rc==SQLITE_OK && ch->pCache ){
    ProllyCacheEntry *pEntry;
    pEntry = prollyCachePutOwnedWithCVs(ch->pCache, pHash, pData, nData,
                                        nCVs>=2 ? aCVs : 0, nCVs, &rc);
    pData = 0;  /* consumed on every PutOwned path, including failure */
    if( pEntry ){
      if( nWired>0 && ch->pCache->evictGen==startGen
       && ch->pCache->nEvictCooldown==0 ){
        int k;
        for(k=0; k<nWired; k++){
          prollyCacheSetChild(ch->pCache, pEntry, aWireSlot[k], apWireChild[k]);
          if( pEntry->childGen!=ch->pCache->evictGen ) break;
        }
      }
      prollyCacheRelease(ch->pCache, pEntry);
    }
  }
  sqlite3_free(pData);
  if( rc!=SQLITE_OK ) return rc;

  return SQLITE_OK;
}

static int chunkerPeekNode(ProllyChunker *ch, const ProllyHash *pHash,
                           int *pLevel, int *pnItems, ProllyHash *pChild){
  ProllyCacheEntry *pEntry = ch->pCache ? prollyCacheGet(ch->pCache, pHash) : 0;
  ProllyNode node;
  u8 *pData = 0;
  int nData = 0;
  int nDataPhys = 0;
  int rc = SQLITE_OK;
  if( pEntry ){
    *pLevel = pEntry->node.level;
    *pnItems = pEntry->node.nItems;
    if( *pLevel>0 && *pnItems>0 ) prollyNodeChildHash(&pEntry->node, 0, pChild);
    prollyCacheRelease(ch->pCache, pEntry);
    return SQLITE_OK;
  }
  rc = chunkStoreGetSparse(ch->pStore, pHash, &pData, &nData, &nDataPhys);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyNodeParseSparse(&node, pData, nData, nDataPhys);
  if( rc==SQLITE_OK ){
    *pLevel = node.level;
    *pnItems = node.nItems;
    if( *pLevel>0 && *pnItems>0 ) prollyNodeChildHash(&node, 0, pChild);
  }
  sqlite3_free(pData);
  return rc;
}

static int canonicalRootFromSingleChild(ProllyChunker *ch,
                                        ProllyNodeBuilder *b,
                                        ProllyHash *pRoot){
  ProllyHash cur;
  int depth;
  assert( b->level>0 && b->nItems==1 );
  if( b->level==1 && ch->nLeaf ){
    int rc = resolveLeaves(ch, 0, 0, 0, 0, 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( (int)(b->aValOff[1] - b->aValOff[0])!=PROLLY_HASH_SIZE ){
    return SQLITE_CORRUPT;
  }
  memcpy(cur.data, b->pValBuf + b->aValOff[0], PROLLY_HASH_SIZE);
  for(depth = 0; depth < PROLLY_CURSOR_MAX_DEPTH; depth++){
    int level = 0, nItems = 0, rc;
    ProllyHash child;
    rc = chunkerPeekNode(ch, &cur, &level, &nItems, &child);
    if( rc!=SQLITE_OK ) return rc;
    if( level==0 || nItems>1 ){
      memcpy(pRoot, &cur, sizeof(ProllyHash));
      return SQLITE_OK;
    }
    if( nItems==0 ) return SQLITE_CORRUPT;
    memcpy(&cur, &child, sizeof(ProllyHash));
  }
  return SQLITE_CORRUPT;
}

static int hasPendingAncestorLevels(const ProllyChunker *ch, int level){
  int k;
  for( k = level + 1; k < ch->nLevels; k++ ){
    if( ch->aLevel[k].builder.nItems > 0 ){
      return 1;
    }
  }
  return 0;
}

static int addToLevel(ProllyChunker *ch, int level,
                      const u8 *pKey, int nKey,
                      const u8 *pVal, int nVal, i64 nZeroTail,
                      u64 childSubtreeCount){
  ProllyChunkerLevel *pLevel;
  int rc;
  i64 thisSize;
  i64 nValLogical = (i64)nVal;
  u64 incCount;

  assert( level >= 0 && level < PROLLY_CURSOR_MAX_DEPTH );
  assert( nZeroTail==0 || level==0 );

  if( level >= ch->nLevels ){
    while( ch->nLevels <= level ){
      rc = initLevel(ch, ch->nLevels);
      if( rc!=SQLITE_OK ) return rc;
      ch->nLevels++;
    }
  }

  pLevel = &ch->aLevel[level];

  if( level==0 ){
    incCount = 1;
    if( nZeroTail>0 ){
      rc = prollyNodeBuilderAddZeroTail(&pLevel->builder, pKey, nKey,
                                        pVal, nVal, nZeroTail);
      nValLogical += nZeroTail;  /* size accounting below is logical */
    }else{
      rc = prollyNodeBuilderAdd(&pLevel->builder, pKey, nKey, pVal, nVal);
    }
  }else{
    incCount = childSubtreeCount;
    rc = prollyNodeBuilderAddWithCount(&pLevel->builder, pKey, nKey,
                                       pVal, nVal, childSubtreeCount);
  }
  if( rc!=SQLITE_OK ) return rc;

  pLevel->nItems++;
  pLevel->subtreeCount += incCount;

  thisSize = PROLLY_NODE_ENTRY_BYTES(level, nKey, nValLogical);
  pLevel->nBytes += thisSize;

  /* One oversize entry cannot split; flushing it would propagate SQLITE_FULL. */
  if( pLevel->nItems>1 && pLevel->nBytes >= PROLLY_CHUNK_MIN ){
    int atBoundary;
    if( pLevel->nBytes >= PROLLY_CHUNK_MAX ){
      atBoundary = 1;
    } else {
      u32 h = prollyXXH32Inline(pKey, nKey, (u32)level);
      atBoundary = prollyWeibullCheck(pLevel->nBytes, thisSize, h);
    }
    if( atBoundary ){
      rc = flushLevel(ch, level);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  return SQLITE_OK;
}

int prollyChunkerInit(ProllyChunker *ch, ChunkStore *pStore, u8 flags){
  return prollyChunkerInitWithCache(ch, pStore, 0, flags);
}

int prollyChunkerInitWithCache(ProllyChunker *ch, ChunkStore *pStore,
                               ProllyCache *pCache, u8 flags){
  memset(ch, 0, sizeof(ProllyChunker));
  ch->pStore = pStore;
  ch->pCache = pCache;
  ch->flags = flags;
  ch->nLevels = 0;
  memset(&ch->root, 0, sizeof(ProllyHash));
  return SQLITE_OK;
}

int prollyChunkerAdd(ProllyChunker *ch,
                     const u8 *pKey, int nKey,
                     const u8 *pVal, int nVal){
  int rc;

  rc = addToLevel(ch, 0, pKey, nKey, pVal, nVal, 0, 0);
  if( rc!=SQLITE_OK ) return rc;

  return SQLITE_OK;
}

int prollyChunkerAddZeroTail(ProllyChunker *ch,
                             const u8 *pKey, int nKey,
                             const u8 *pVal, int nValPrefix,
                             i64 nZeroTail){
  return addToLevel(ch, 0, pKey, nKey, pVal, nValPrefix, nZeroTail, 0);
}

int prollyChunkerFinish(ProllyChunker *ch){
  int rc;
  int level;

  if( ch->nLevels == 0 ){
    memset(&ch->root, 0, sizeof(ProllyHash));
    return SQLITE_OK;
  }

  level = 0;
  while( level < ch->nLevels ){
    ProllyChunkerLevel *pLevel = &ch->aLevel[level];

    if( pLevel->builder.nItems == 0 ){

      level++;
      continue;
    }

    {
      if( hasPendingAncestorLevels(ch, level) ){
        rc = flushLevel(ch, level);
        if( rc!=SQLITE_OK ) return rc;
      } else {

        ProllyHash hash;

        if( level>0 && pLevel->builder.nItems==1 ){
          rc = canonicalRootFromSingleChild(ch, &pLevel->builder, &hash);
          if( rc!=SQLITE_OK ) return rc;
          memcpy(&ch->root, &hash, sizeof(ProllyHash));
          resetLevel(pLevel);
          return SQLITE_OK;
        }

        rc = finishFlushLevel(ch, level, 0, &hash);
        if( rc!=SQLITE_OK ) return rc;

        memcpy(&ch->root, &hash, sizeof(ProllyHash));

        resetLevel(pLevel);
        return SQLITE_OK;
      }
    }

    level++;
  }

#ifdef DOLTLITE_PROLLY_CHECK
  if( ch->nLevels > 0 ){
    fprintf(stderr,
            "doltlite: S5 invariant: prollyChunkerFinish has nLevels=%d "
            "but every level is empty; would have returned empty root\n",
            ch->nLevels);
    abort();
  }
#endif
  memset(&ch->root, 0, sizeof(ProllyHash));
  return SQLITE_OK;
}

void prollyChunkerGetRoot(ProllyChunker *ch, ProllyHash *pRoot){
  memcpy(pRoot, &ch->root, sizeof(ProllyHash));
}

int prollyChunkerAddAtLevelWithCount(ProllyChunker *ch, int level,
                                     const u8 *pKey, int nKey,
                                     const u8 *pVal, int nVal,
                                     u64 subtreeCount){
  return addToLevel(ch, level, pKey, nKey, pVal, nVal, 0, subtreeCount);
}

int prollyChunkerAddLeafNode(ProllyChunker *ch,
                             const u8 *pKey, int nKey,
                             u8 *pData, int nData, u64 nItems,
                             ProllyCacheEntry *pOldEntry,
                             u64 dirtyMask, int bKeepParsed){
  ProllyHash hash;
  memset(&hash, 0, sizeof(hash));
  if( deferLeaf(ch, pData, nData, ch->pCache ? 1 : 0, pOldEntry, dirtyMask,
                bKeepParsed)!=SQLITE_OK ){
    int rc = chunkStorePut(ch->pStore, pData, nData, &hash);
    sqlite3_free(pData);
    if( rc!=SQLITE_OK ) return rc;
  }
  return addToLevel(ch, 1, pKey, nKey, hash.data, PROLLY_HASH_SIZE, 0, nItems);
}

#if defined(__GNUC__) || defined(__clang__)
static SQLITE_INLINE void chunkerEnsureWeibull(void){
#if !defined(__wasm__)
  if( __builtin_expect(
        __atomic_load_n(&prollyWeibullInitState, __ATOMIC_RELAXED)!=2, 0) ){
    prollyWeibullEnsureInit();
  }
#else
  if( __builtin_expect(
        __atomic_load_n(&prollyWeibullInitState, __ATOMIC_ACQUIRE)!=2, 0) ){
    prollyWeibullEnsureInit();
  }
#endif
}

static SQLITE_INLINE int chunkerWeibullStep(
  double startW, double endW, u32 hash
){
  double d = 1.0 - startW;
  double diff, lhs;
  if( d <= 0.0 ) return 1;
  diff = endW - startW;
  lhs = (double)hash * d;
  if( __builtin_expect(lhs > diff * PROLLY_WEIBULL_HI, 1) ) return 0;
  if( __builtin_expect(lhs < diff * PROLLY_WEIBULL_LO, 0) ) return 1;
  return prollyWeibullCheckExact(diff, d, hash);
}
#endif

static int addLeafRunFixedZeroVal(
  ProllyChunker *pCh, const ProllyNode *pLeaf, int j, int runEnd
){
  const u8 *pKeyData = pLeaf->pKeyData;
  int nK = (int)pLeaf->fixedKeyLen;
  i64 thisSize = (i64)nK + 8;
  int rc;

#if defined(__GNUC__) || defined(__clang__)
  chunkerEnsureWeibull();
#endif

  while( j < runEnd ){
    ProllyChunkerLevel *pLevel = &pCh->aLevel[0];
    int nCurItems = pLevel->nItems;
    i64 nCurBytes = pLevel->nBytes;
    int k = j;
    int hitBoundary = 0;

    if( nCurItems == 0 ){
      nCurItems = 1;
      nCurBytes += thisSize;
      k++;
    }
    if( k < runEnd && nCurBytes + thisSize < PROLLY_CHUNK_MIN ){
      i64 needBytes = PROLLY_CHUNK_MIN - nCurBytes;
      i64 skip = (needBytes - 1) / thisSize;
      if( skip > (i64)(runEnd - k) ) skip = (i64)(runEnd - k);
      k += (int)skip;
      nCurItems += (int)skip;
      nCurBytes += skip * thisSize;
    }

    if( k < runEnd ){
      const u8 *pKey = pKeyData + (size_t)k * (size_t)nK;
#if defined(__GNUC__) || defined(__clang__)
      double prevW = (nCurBytes <= PROLLY_WEIBULL_MAX)
                   ? prollyWeibullTable[nCurBytes] : 1.0;
      for(; k < runEnd; k++, pKey += nK){
        nCurItems++;
        nCurBytes += thisSize;
        if( nCurBytes >= PROLLY_CHUNK_MAX ){
          hitBoundary = 1;
          break;
        }
        {
          double endW = prollyWeibullTable[nCurBytes];
          u32 h = prollyXXH32Inline(pKey, nK, 0);
          if( chunkerWeibullStep(prevW, endW, h) ){
            hitBoundary = 1;
            break;
          }
          prevW = endW;
        }
      }
#else
      for(; k < runEnd; k++, pKey += nK){
        nCurItems++;
        nCurBytes += thisSize;
        if( nCurBytes >= PROLLY_CHUNK_MAX
         || prollyWeibullCheck(nCurBytes, thisSize,
                               prollyXXH32Inline(pKey, nK, 0)) ){
          hitBoundary = 1;
          break;
        }
      }
#endif
    }

    if( k > j ){
      int nRun = k - j;
      rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, k);
      if( rc != SQLITE_OK ) return rc;
      pLevel->nItems += nRun;
      pLevel->nBytes += (i64)nRun * thisSize;
      pLevel->subtreeCount += (u64)nRun;
    }
    if( hitBoundary ){
      rc = prollyChunkerAdd(pCh, pKeyData + (size_t)k * (size_t)nK, nK, 0, 0);
      if( rc != SQLITE_OK ) return rc;
      j = k + 1;
    }else{
      j = k;
    }
  }
  return SQLITE_OK;
}

int prollyChunkerAddLeafRun(
  ProllyChunker *pCh, const ProllyNode *pLeaf, int j, int runEnd
){
  const u32 *aKeyOff = pLeaf->aKeyOff, *aValOff = pLeaf->aValOff;
  const u8 *pKeyData = pLeaf->pKeyData, *pValData = pLeaf->pValData;
  int bAligned = (j==0 && (pCh->nLevels==0 || pCh->aLevel[0].nItems==0));
  int rc;

  if( pCh->nLevels==0 ){
    u32 k0 = PROLLY_GET_U32((const u8*)&aKeyOff[j]);
    u32 k1 = PROLLY_GET_U32((const u8*)&aKeyOff[j + 1]);
    u32 v0 = PROLLY_GET_U32((const u8*)&aValOff[j]);
    u32 v1 = PROLLY_GET_U32((const u8*)&aValOff[j + 1]);
    rc = prollyChunkerAdd(pCh, pKeyData + k0, (int)(k1 - k0),
                          pValData + v0, (int)(v1 - v0));
    if( rc!=SQLITE_OK ) return rc;
    j++;
  }
  if( bAligned && j<runEnd ){
    int prefixEnd = runEnd<(int)pLeaf->nItems ? runEnd : (int)pLeaf->nItems - 1;
    if( prefixEnd>j ){
      i64 nPre = (i64)PROLLY_GET_U32((const u8*)&aKeyOff[prefixEnd])
               + (i64)PROLLY_GET_U32((const u8*)&aValOff[prefixEnd])
               + (i64)prefixEnd * 8;
      if( prefixEnd==1 || nPre<PROLLY_CHUNK_MAX ){
        ProllyChunkerLevel *pLevel = &pCh->aLevel[0];
        rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, prefixEnd);
        if( rc!=SQLITE_OK ) return rc;
        pLevel->nItems = prefixEnd;
        pLevel->nBytes = nPre;
        pLevel->subtreeCount = (u64)prefixEnd;
        j = prefixEnd;
      }
    }
  }
  if( j>=runEnd ) return SQLITE_OK;
  if( pLeaf->fixedKeyLen>0
   && PROLLY_GET_U32((const u8*)&aValOff[pLeaf->nItems])==0 ){
    return addLeafRunFixedZeroVal(pCh, pLeaf, j, runEnd);
  }
#if defined(__GNUC__) || defined(__clang__)
  chunkerEnsureWeibull();
#endif
  while( j<runEnd ){
    ProllyChunkerLevel *pLevel = &pCh->aLevel[0];
    int nCurItems = pLevel->nItems, k, hitBoundary = 0;
    i64 nCurBytes = pLevel->nBytes;
    u32 srcK0 = PROLLY_GET_U32((const u8*)&aKeyOff[j]), prevK = srcK0;
    u32 srcV0 = PROLLY_GET_U32((const u8*)&aValOff[j]), prevV = srcV0;
#if defined(__GNUC__) || defined(__clang__)
    int hasPrevW = 0;
    double prevW = 0.0;
#endif
    for(k=j; k<runEnd; k++){
      u32 nextK = PROLLY_GET_U32((const u8*)&aKeyOff[k + 1]);
      u32 nextV = PROLLY_GET_U32((const u8*)&aValOff[k + 1]);
      int nK = (int)(nextK - prevK), nV = (int)(nextV - prevV);
      i64 thisSize = (i64)nK + (i64)nV + 8;
      nCurItems++;
      nCurBytes += thisSize;
      if( nCurItems>1 && nCurBytes>=PROLLY_CHUNK_MIN ){
        if( nCurBytes>=PROLLY_CHUNK_MAX ){
          hitBoundary = 1;
          break;
        }
#if defined(__GNUC__) || defined(__clang__)
        {
          double startW = hasPrevW ? prevW : prollyWeibullTable[nCurBytes - thisSize];
          double endW = prollyWeibullTable[nCurBytes];
          u32 h = prollyXXH32Inline(pKeyData + prevK, nK, 0);
          if( chunkerWeibullStep(startW, endW, h) ){
            hitBoundary = 1;
            break;
          }
          prevW = endW;
          hasPrevW = 1;
        }
#else
        if( prollyWeibullCheck(nCurBytes, thisSize,
                               prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
          hitBoundary = 1;
          break;
        }
#endif
      }
      prevK = nextK;
      prevV = nextV;
    }
    if( k>j ){
      rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, k);
      if( rc!=SQLITE_OK ) return rc;
      pLevel->nItems += (k - j);
      pLevel->nBytes += (i64)(prevK - srcK0) + (i64)(prevV - srcV0) + (i64)(k - j) * 8;
      pLevel->subtreeCount += (u64)(k - j);
    }
    if( hitBoundary ){
      u32 nextK = PROLLY_GET_U32((const u8*)&aKeyOff[k + 1]);
      u32 nextV = PROLLY_GET_U32((const u8*)&aValOff[k + 1]);
      rc = prollyChunkerAdd(pCh, pKeyData + prevK, (int)(nextK - prevK),
                            pValData + prevV, (int)(nextV - prevV));
      if( rc!=SQLITE_OK ) return rc;
      j = k + 1;
    }else{
      j = k;
    }
  }
  return SQLITE_OK;
}

static int stageAndCacheNodeWithCVs(
  ChunkStore *pStore, ProllyCache *pCache,
  const ProllyHash *pHash, const ProllyNode *pParsed,
  const u8 *aCVs, int nCVs, u8 *pData, int nData
){
  int rc = chunkStorePutHashed(pStore, pData, nData, pHash);
  if( rc==SQLITE_OK && pCache ){
    ProllyCacheEntry *pEntry = pParsed
      ? prollyCachePutParsedOwnedWithCVs(pCache, pHash, pData, nData, pParsed,
                                         nCVs>=2 ? aCVs : 0, nCVs, &rc)
      : prollyCachePutOwnedWithCVs(pCache, pHash, pData, nData,
                                   nCVs>=2 ? aCVs : 0, nCVs, &rc);
    pData = 0;
    if( pEntry ) prollyCacheRelease(pCache, pEntry);
  }
  sqlite3_free(pData);
  return rc;
}

int prollyChunkerWriteNodeEx(
  ChunkStore *pStore, ProllyCache *pCache,
  ProllyCacheEntry *pOld, u64 dirtyMask, const ProllyNode *pParsed,
  u8 *pData, int nData, ProllyHash *pHash
){
  u8 aCVs[PROLLY_HASH_MAX_CVS * 32];
  int nCVs = 0, rc;
  if( (pCache || (pOld && pOld->aChunkCV && dirtyMask))
   && nData>1024 && nData<=PROLLY_HASH_MAX_CVS*1024 ){
    nCVs = prollyHashComputePatched(pData, nData,
        pOld ? pOld->aChunkCV : 0, pOld ? (int)pOld->nChunkCV : 0,
        dirtyMask, pHash, aCVs, PROLLY_HASH_MAX_CVS);
    return stageAndCacheNodeWithCVs(pStore, pCache, pHash, pParsed,
                                    aCVs, nCVs, pData, nData);
  }
  rc = chunkStorePut(pStore, pData, nData, pHash);
  if( rc==SQLITE_OK && pCache ){
    ProllyCacheEntry *pEntry = pParsed
      ? prollyCachePutParsedOwned(pCache, pHash, pData, nData, pParsed, &rc)
      : prollyCachePutOwned(pCache, pHash, pData, nData, &rc);
    pData = 0;
    if( pEntry ) prollyCacheRelease(pCache, pEntry);
  }
  sqlite3_free(pData);
  return rc;
}

SQLITE_NOINLINE int prollyChunkerWriteNodePair(
  ChunkStore *pStore, ProllyCache *pCache,
  ProllyCacheEntry *pOld0, u64 dirty0, const ProllyNode *pParsed0,
  u8 *pData0, int nData0, ProllyHash *pHash0,
  ProllyCacheEntry *pOld1, u64 dirty1, const ProllyNode *pParsed1,
  u8 *pData1, int nData1, ProllyHash *pHash1
){
  u8 aCVs[2][PROLLY_HASH_MAX_CVS * 32];
  ProllyDirtyHashItem aItems[2];
  int rc;
  aItems[0].pData = pData0;
  aItems[0].nData = nData0;
  aItems[0].aOldCVs = pOld0 ? pOld0->aChunkCV : 0;
  aItems[0].nOldCVs = pOld0 ? (int)pOld0->nChunkCV : 0;
  aItems[0].dirtyMask = dirty0;
  aItems[0].pOutHash = pHash0;
  aItems[0].aOutCVs = pCache ? aCVs[0] : 0;
  aItems[0].maxOutCVs = pCache ? PROLLY_HASH_MAX_CVS : 0;
  aItems[0].nOutCVs = 0;
  aItems[1].pData = pData1;
  aItems[1].nData = nData1;
  aItems[1].aOldCVs = pOld1 ? pOld1->aChunkCV : 0;
  aItems[1].nOldCVs = pOld1 ? (int)pOld1->nChunkCV : 0;
  aItems[1].dirtyMask = dirty1;
  aItems[1].pOutHash = pHash1;
  aItems[1].aOutCVs = pCache ? aCVs[1] : 0;
  aItems[1].maxOutCVs = pCache ? PROLLY_HASH_MAX_CVS : 0;
  aItems[1].nOutCVs = 0;
  prollyHashRehashDirtyMany(aItems, 2);
  rc = stageAndCacheNodeWithCVs(pStore, pCache, pHash0, pParsed0,
                                aCVs[0], aItems[0].nOutCVs, pData0, nData0);
  if( rc==SQLITE_OK ){
    rc = stageAndCacheNodeWithCVs(pStore, pCache, pHash1, pParsed1,
                                  aCVs[1], aItems[1].nOutCVs, pData1, nData1);
  }else{
    sqlite3_free(pData1);
  }
  return rc;
}

void prollyChunkerFree(ProllyChunker *ch){
  int i;
  for(i = 0; i < ch->nLeaf; i++){
    if( ch->aLeaf[i].pOldEntry && ch->pCache ){
      prollyCacheRelease(ch->pCache, ch->aLeaf[i].pOldEntry);
    }
    sqlite3_free(ch->aLeaf[i].pData);
  }
  sqlite3_free(ch->aLeaf);
  ch->aLeaf = 0;
  ch->nLeaf = ch->nLeafAlloc = 0;
  for(i = 0; i < ch->nLevels; i++){
    prollyNodeBuilderFree(&ch->aLevel[i].builder);
  }
  ch->nLevels = 0;
}

int prollyChunkerLevelsBelowEmpty(const ProllyChunker *ch, int level){
  int i;
  for(i = 0; i < level && i < ch->nLevels; i++){
    if( ch->aLevel[i].builder.nItems > 0 ) return 0;
  }
  return 1;
}

static SQLITE_INLINE int chunkBoundary(
  int nItems, i64 nBytes, i64 thisSize,
  const u8 *pKey, int nKey, u8 level
){
  if( nItems<=1 ) return 0;
  if( nBytes >= PROLLY_CHUNK_MAX ) return 1;
  if( nBytes >= PROLLY_CHUNK_MIN ){
    u32 h = prollyXXH32Inline(pKey, nKey, (u32)level);
    return prollyWeibullCheck(nBytes, thisSize, h);
  }
  return 0;
}

static i64 nodeTotalBytes(const ProllyNode *pNode){
  int n = (int)pNode->nItems;
  if( n==0 ) return 0;
  return (i64)PROLLY_GET_U32((const u8*)&pNode->aKeyOff[n])
       + (i64)PROLLY_GET_U32((const u8*)&pNode->aValOff[n])
       + (i64)n * (pNode->level>0 ? 16 : 8);
}

int prollyNodeAppendWouldSplit(const ProllyNode *pNode,
                               const u8 *pKey, int nKey, int nVal){
  i64 thisSize = PROLLY_NODE_ENTRY_BYTES(pNode->level, nKey, nVal);
  return chunkBoundary((int)pNode->nItems + 1, nodeTotalBytes(pNode) + thisSize,
                       thisSize, pKey, nKey, pNode->level);
}

int prollyNodeEndsAtBoundary(const ProllyNode *pNode){
  const u8 *pKey, *pVal;
  int nKey, nVal;
  if( pNode->nItems==0 ) return 0;
  prollyNodeKey(pNode, (int)pNode->nItems - 1, &pKey, &nKey);
  prollyNodeValue(pNode, (int)pNode->nItems - 1, &pVal, &nVal);
  return chunkBoundary((int)pNode->nItems, nodeTotalBytes(pNode),
                       PROLLY_NODE_ENTRY_BYTES(pNode->level, nKey, nVal),
                       pKey, nKey, pNode->level);
}

int prollyNodeHasSameChunkShape(const ProllyNode *pNode,
                                int requireFinalBoundary){
  const u8 *pKey, *pVal;
  int nKey, nVal;
  i64 nBytes = 0;
  int i;

  if( pNode->nItems==0 ) return 0;
  for(i=0; i<(int)pNode->nItems; i++){
    int isBoundary;
    i64 thisSize;

    prollyNodeKey(pNode, i, &pKey, &nKey);
    prollyNodeValue(pNode, i, &pVal, &nVal);
    (void)pVal;
    thisSize = PROLLY_NODE_ENTRY_BYTES(pNode->level, nKey, nVal);
    nBytes += thisSize;
    isBoundary = chunkBoundary(i + 1, nBytes, thisSize, pKey, nKey,
                               pNode->level);

    if( i<(int)pNode->nItems - 1 && isBoundary ){
      return 0;
    }
    if( i==(int)pNode->nItems - 1 && requireFinalBoundary && !isBoundary ){
      return 0;
    }
  }
  return 1;
}

static int checkLeafEditItem(
  int *pOutIdx, int totalOut, i64 *pBytes,
  const u8 *pKey, int nKey, int nVal, int requireFinalBoundary
){
  i64 thisSize = PROLLY_NODE_ENTRY_BYTES(0, nKey, nVal);
  int outIdx = (*pOutIdx)++, isBoundary;
  *pBytes += thisSize;
  isBoundary = chunkBoundary(outIdx + 1, *pBytes, thisSize, pKey, nKey, 0);
  if( outIdx<totalOut - 1 && isBoundary ) return 0;
  if( outIdx==totalOut - 1 && requireFinalBoundary && !isBoundary ) return 0;
  return 1;
}

static int leafEditKeepsChunkShapeScan(
  const ProllyNode *pLeaf, int delIdx, int insIdx, int insRes,
  const u8 *pInsKey, int nInsKey, int nInsVal, int requireFinalBoundary
){
  int totalOut = (int)pLeaf->nItems - (delIdx>=0 ? 1 : 0)
               + (insIdx>=0 && insRes!=0 ? 1 : 0);
  int firstEdit = 0, outIdx = 0, i;
  i64 nBytes = 0;

  if( totalOut<=0 ) return 0;
  if( pLeaf->nDataPhys==pLeaf->nData && pLeaf->nValuePrefix==0 ){
    if( delIdx>=0 && insIdx>=0 ) firstEdit = delIdx<insIdx ? delIdx : insIdx;
    else if( delIdx>=0 ) firstEdit = delIdx;
    else if( insIdx>=0 ) firstEdit = insIdx;
    if( firstEdit>0 ){
      outIdx = firstEdit;
      nBytes = (i64)PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[firstEdit])
             + (i64)PROLLY_GET_U32((const u8*)&pLeaf->aValOff[firstEdit])
             + (i64)firstEdit * 8;
    }
  }
  for(i=firstEdit; i<(int)pLeaf->nItems; i++){
    if( insIdx>=0 && insRes!=0 && i==insIdx
     && !checkLeafEditItem(&outIdx, totalOut, &nBytes, pInsKey,
                           nInsKey, nInsVal, requireFinalBoundary) ) return 0;
    if( i==delIdx ) continue;
    if( insIdx>=0 && insRes==0 && i==insIdx ){
      if( !checkLeafEditItem(&outIdx, totalOut, &nBytes, pInsKey,
                             nInsKey, nInsVal, requireFinalBoundary) ) return 0;
    }else{
      const u8 *pK, *pV;
      int nK, nV;
      prollyNodeKey(pLeaf, i, &pK, &nK);
      prollyNodeValue(pLeaf, i, &pV, &nV);
      (void)pV;
      if( !checkLeafEditItem(&outIdx, totalOut, &nBytes, pK, nK, nV,
                             requireFinalBoundary) ) return 0;
    }
  }
  assert( outIdx==totalOut );
  return 1;
}

/* Weibull hazard is strictly non-decreasing for s <= 8192, so a pure delete
** or size-shrinking replace cannot create a new interior boundary. */
int prollyLeafEditKeepsChunkShape(
  const ProllyNode *pLeaf, int delIdx, int insIdx, int insRes,
  const u8 *pInsKey, int nInsKey, int nInsVal, int requireFinalBoundary
){
  int nItems = (int)pLeaf->nItems;
  int totalOut = nItems - (delIdx>=0 ? 1 : 0)
               + (insIdx>=0 && insRes!=0 ? 1 : 0);
  if( totalOut<=0 ) return 0;
  if( pLeaf->nDataPhys==pLeaf->nData && pLeaf->nValuePrefix==0 ){
    i64 oldTotal = nodeTotalBytes(pLeaf);
    if( oldTotal <= 8192 ){
      int bShrink = 0, lastIdx = nItems - 1;
      i64 newTotal = oldTotal;
      if( delIdx>=0 && insIdx<0 ){
        const u8 *pK, *pV;
        int nK, nV;
        prollyNodeKey(pLeaf, delIdx, &pK, &nK);
        prollyNodeValue(pLeaf, delIdx, &pV, &nV);
        (void)pK; (void)pV;
        newTotal = oldTotal - PROLLY_NODE_ENTRY_BYTES(0, nK, nV);
        if( delIdx==lastIdx ) lastIdx = nItems - 2;
        bShrink = 1;
      }else if( delIdx<0 && insIdx>=0 && insRes==0 ){
        const u8 *pV;
        int nOldV;
        prollyNodeValue(pLeaf, insIdx, &pV, &nOldV);
        (void)pV;
        if( nInsVal < nOldV ){
          newTotal = oldTotal - (i64)(nOldV - nInsVal);
          bShrink = 1;
        }
      }
      if( bShrink ){
        int res = 1;
        if( requireFinalBoundary ){
          const u8 *pK, *pV;
          int nK, nV;
          if( delIdx<0 && insIdx==lastIdx ){
            pK = pInsKey; nK = nInsKey; nV = nInsVal;
          }else{
            prollyNodeKey(pLeaf, lastIdx, &pK, &nK);
            prollyNodeValue(pLeaf, lastIdx, &pV, &nV);
            (void)pV;
          }
          res = chunkBoundary(totalOut, newTotal,
                              PROLLY_NODE_ENTRY_BYTES(0, nK, nV),
                              pK, nK, 0) != 0;
        }
#ifdef SQLITE_DEBUG
        assert( !prollyNodeHasSameChunkShape(pLeaf, 0)
             || res == leafEditKeepsChunkShapeScan(pLeaf, delIdx, insIdx,
                                                   insRes, pInsKey, nInsKey,
                                                   nInsVal,
                                                   requireFinalBoundary) );
#endif
        return res;
      }
    }
  }
  return leafEditKeepsChunkShapeScan(pLeaf, delIdx, insIdx, insRes,
                                     pInsKey, nInsKey, nInsVal,
                                     requireFinalBoundary);
}

int prollyLeafMultiReplaceKeepsChunkShape(
  const ProllyNode *pLeaf, const int *aIdx, const int *aNewValLen,
  int nEdits, int requireFinalBoundary
){
  int nItems = (int)pLeaf->nItems;
  int firstDiff = -1, bAllShrinkOrSame = 1, k, i, e;
  i64 totalDelta = 0, oldTotal, nBytes;

  if( nItems<=0 || nEdits<=0 ) return 0;
  for(k=0; k<nEdits; k++){
    int idx = aIdx[k];
    int oldV = (int)(PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx + 1])
                   - PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx]));
    int d = aNewValLen[k] - oldV;
    if( d!=0 ){
      if( firstDiff<0 ) firstDiff = idx;
      if( d>0 ) bAllShrinkOrSame = 0;
      totalDelta += d;
    }
  }
  if( firstDiff<0 ) return 1;

  oldTotal = nodeTotalBytes(pLeaf);
  if( bAllShrinkOrSame && oldTotal<=8192 ){
    if( !requireFinalBoundary ) return 1;
    {
      int lastIdx = nItems - 1;
      const u8 *pK;
      int nK, nV;
      prollyNodeKey(pLeaf, lastIdx, &pK, &nK);
      if( aIdx[nEdits - 1]==lastIdx ){
        nV = aNewValLen[nEdits - 1];
      }else{
        nV = (int)(PROLLY_GET_U32((const u8*)&pLeaf->aValOff[lastIdx + 1])
                 - PROLLY_GET_U32((const u8*)&pLeaf->aValOff[lastIdx]));
      }
      return chunkBoundary(nItems, oldTotal + totalDelta,
                           PROLLY_NODE_ENTRY_BYTES(0, nK, nV),
                           pK, nK, 0) != 0;
    }
  }

  nBytes = (i64)PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[firstDiff])
         + (i64)PROLLY_GET_U32((const u8*)&pLeaf->aValOff[firstDiff])
         + (i64)firstDiff * 8;
  e = 0;
  while( e<nEdits && aIdx[e]<firstDiff ) e++;
  for(i=firstDiff; i<nItems; i++){
    u32 k0 = PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[i]);
    u32 k1 = PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[i + 1]);
    u32 v0 = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[i]);
    u32 v1 = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[i + 1]);
    int nK = (int)(k1 - k0);
    int oldV = (int)(v1 - v0);
    int nV = (e<nEdits && aIdx[e]==i) ? aNewValLen[e++] : oldV;
    i64 thisSize = (i64)nK + (i64)nV + 8;
    i64 oldCum = (i64)k1 + (i64)v1 + (i64)(i + 1) * 8;
    int isBoundary;
    nBytes += thisSize;
    if( i<nItems - 1 && nBytes<=oldCum && nV<=oldV && oldCum<=8192 ){
      continue;
    }
    isBoundary = chunkBoundary(i + 1, nBytes, thisSize,
                               pLeaf->pKeyData + k0, nK, 0);
    if( i<nItems - 1 && isBoundary ) return 0;
    if( i==nItems - 1 && requireFinalBoundary && !isBoundary ) return 0;
  }
  return 1;
}

int prollyLeafSpliceMultiReplace(
  const ProllyNode *pLeaf, u8 flags,
  const int *aIdx, const u8 *const *apVal, const int *anVal, int nEdits,
  u8 **ppData, int *pnData, u64 *pDirty
){
  int nItems = (int)pLeaf->nItems;
  u32 nKeyBytes = PROLLY_GET_U32((const u8*)&pLeaf->aKeyOff[nItems]);
  u32 nOldV = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[nItems]);
  i64 totalDelta = 0, nNewV, nOff, nTotal, cumDelta = 0;
  u8 *pBuf, *pCur;
  int k, i, e, valOffBase, valBase, firstOff;
  u32 oldPos = 0, newPos = 0;
  u64 dirty = 0;

  for(k=0; k<nEdits; k++){
    int idx = aIdx[k];
    u32 v0 = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx]);
    u32 v1 = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx + 1]);
    if( anVal[k]<0 ) return SQLITE_TOOBIG;
    totalDelta += (i64)anVal[k] - (i64)(v1 - v0);
  }
  nNewV = (i64)nOldV + totalDelta;
  nOff = (i64)(nItems + 1) * 4;
  nTotal = 8 + nOff * 2 + (i64)nKeyBytes + nNewV;
  if( nNewV<0 || nNewV>(i64)0xffffffffU
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  pBuf = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
  if( !pBuf ) return SQLITE_NOMEM;

  valOffBase = 8 + (int)nOff;
  firstOff = aIdx[0] + 1;
  memcpy(pBuf, pLeaf->pData, (size_t)(valOffBase + firstOff * 4));
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  if( pBuf[7] != pLeaf->pData[7] ) dirty |= 1;

  pCur = pBuf + valOffBase + firstOff * 4;
  e = 0;
  for(i=firstOff; i<=nItems; i++){
    u32 oldOff = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[i]);
    if( e<nEdits && aIdx[e]==i - 1 ){
      u32 prevOff = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[i - 1]);
      cumDelta += (i64)anVal[e] - (i64)(oldOff - prevOff);
      e++;
    }
    PROLLY_PUT_U32(pCur, oldOff + (u32)cumDelta);
    if( cumDelta!=0 ){
      dirty |= prollyHashDirtyRange(valOffBase + i * 4, 4);
    }
    pCur += 4;
  }
  if( nKeyBytes>0 ){
    memcpy(pCur, pLeaf->pKeyData, nKeyBytes);
    pCur += nKeyBytes;
  }
  valBase = (int)(pCur - pBuf);
  for(k=0; k<nEdits; k++){
    int idx = aIdx[k];
    u32 v0 = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx]);
    u32 v1 = PROLLY_GET_U32((const u8*)&pLeaf->aValOff[idx + 1]);
    u32 gap = v0 - oldPos;
    u32 nv = (u32)anVal[k];
    if( gap>0 ){
      memcpy(pCur, pLeaf->pValData + oldPos, gap);
      if( newPos!=oldPos ){
        dirty |= prollyHashDirtyRange(valBase + (int)newPos, (int)gap);
      }
      pCur += gap;
      newPos += gap;
      oldPos = v0;
    }
    if( nv>0 ){
      memcpy(pCur, apVal[k], nv);
      dirty |= prollyHashDirtyRange(valBase + (int)newPos, (int)nv);
      pCur += nv;
      newPos += nv;
    }
    oldPos = v1;
  }
  if( oldPos<nOldV ){
    u32 tail = nOldV - oldPos;
    memcpy(pCur, pLeaf->pValData + oldPos, tail);
    if( newPos!=oldPos ){
      dirty |= prollyHashDirtyRange(valBase + (int)newPos, (int)tail);
    }
    pCur += tail;
    newPos += tail;
  }
  assert( (int)(pCur - pBuf) == (int)nTotal );
  memset(pCur, 0, PROLLY_NODE_BUFFER_SLOP);
  if( (int)nTotal != pLeaf->nData && nTotal>0 ){
    dirty |= prollyHashDirtyRange((int)nTotal - 1, 1);
  }
  if( pDirty ) *pDirty = dirty;
  *ppData = pBuf;
  *pnData = (int)nTotal;
  return SQLITE_OK;
}

typedef struct LocalLeafStream LocalLeafStream;
struct LocalLeafStream {
  ProllyNodeBuilder b;
  int nItems;
  i64 nBytes;
  ProllyLocalRechunk *pOut;
};

void prollyLocalRechunkFree(ProllyLocalRechunk *pPlan){
  int i;
  if( !pPlan ) return;
  for(i = 0; i < pPlan->nOut; i++){
    sqlite3_free(pPlan->aOut[i].pData);
    pPlan->aOut[i].pData = 0;
  }
  pPlan->nOut = 0;
}

int prollyLocalRechunkCopyChangedLastKey(
  const ProllyNode *pParent, const ProllyLocalRechunk *pPlan,
  int bCopy, u8 **ppKeyCopy, int *pnKeyCopy
){
  const u8 *pOld, *pNew;
  int nOld, nNew, nP = (int)pParent->nItems;
  if( ppKeyCopy ) *ppKeyCopy = 0;
  if( pnKeyCopy ) *pnKeyCopy = 0;
  if( pPlan->s1 != nP - 1 ) return SQLITE_OK;
  prollyNodeKey(pParent, nP - 1, &pOld, &nOld);
  if( pPlan->nOut > 0 ){
    pNew = pPlan->aOut[pPlan->nOut - 1].pLastKey;
    nNew = pPlan->aOut[pPlan->nOut - 1].nLastKey;
  }else{
    prollyNodeKey(pParent, pPlan->s0 - 1, &pNew, &nNew);
  }
  if( nNew == nOld && memcmp(pNew, pOld, (size_t)nOld) == 0 ) return SQLITE_OK;
  if( !bCopy ) return SQLITE_NOTFOUND;
  *ppKeyCopy = (u8 *)sqlite3_malloc(nNew > 0 ? nNew : 1);
  if( !*ppKeyCopy ) return SQLITE_NOMEM;
  if( nNew > 0 ) memcpy(*ppKeyCopy, pNew, (size_t)nNew);
  *pnKeyCopy = nNew;
  return SQLITE_OK;
}

static int localStreamFlush(LocalLeafStream *pSt){
  u8 *pData = 0;
  int nData = 0;
  int nItems = pSt->nItems;
  int rc;
  ProllyLocalLeafOut *pSlot;
  const u32 *aKeyOff;
  const u8 *pKeyData;
  u32 k0, k1;

  if( nItems <= 0 ) return SQLITE_OK;
  if( pSt->pOut->nOut >= PROLLY_LOCAL_OUT_MAX ){
    return SQLITE_NOTFOUND;
  }
  rc = prollyNodeBuilderFinish(&pSt->b, &pData, &nData);
  if( rc != SQLITE_OK ) return rc;
  aKeyOff = (const u32 *)(pData + 8);
  pKeyData = pData + 8 + (nItems + 1) * 8;
  k0 = PROLLY_GET_U32((const u8 *)&aKeyOff[nItems - 1]);
  k1 = PROLLY_GET_U32((const u8 *)&aKeyOff[nItems]);
  pSlot = &pSt->pOut->aOut[pSt->pOut->nOut++];
  pSlot->pData = pData;
  pSlot->nData = nData;
  pSlot->nItems = (u64)nItems;
  pSlot->pLastKey = pKeyData + k0;
  pSlot->nLastKey = (int)(k1 - k0);
  memset(&pSlot->hash, 0, sizeof(ProllyHash));
  prollyNodeBuilderReset(&pSt->b);
  pSt->nItems = 0;
  pSt->nBytes = 0;
  return SQLITE_OK;
}

static int localStreamAddItem(
  LocalLeafStream *pSt,
  const u8 *pKey, int nKey,
  const u8 *pVal, int nVal
){
  i64 thisSize = PROLLY_NODE_ENTRY_BYTES(0, nKey, nVal);
  int rc = prollyNodeBuilderAdd(&pSt->b, pKey, nKey, pVal, nVal);
  if( rc != SQLITE_OK ) return rc;
  pSt->nItems++;
  pSt->nBytes += thisSize;
  if( chunkBoundary(pSt->nItems, pSt->nBytes, thisSize, pKey, nKey, 0) ){
    return localStreamFlush(pSt);
  }
  return SQLITE_OK;
}

static int localStreamAddLeaf(LocalLeafStream *pSt, const ProllyNode *pLeaf){
  const u32 *aKeyOff = pLeaf->aKeyOff;
  const u32 *aValOff = pLeaf->aValOff;
  const u8 *pKeyData = pLeaf->pKeyData;
  const u8 *pValData = pLeaf->pValData;
  int nItems = (int)pLeaf->nItems;
  int j = 0, rc;

#if defined(__GNUC__) || defined(__clang__)
  chunkerEnsureWeibull();
#endif
  while( j < nItems ){
    int nCurItems = pSt->nItems;
    i64 nCurBytes = pSt->nBytes;
    u32 srcK0 = PROLLY_GET_U32((const u8 *)&aKeyOff[j]), prevK = srcK0;
    u32 srcV0 = PROLLY_GET_U32((const u8 *)&aValOff[j]), prevV = srcV0;
    int k, hitBoundary = 0;
#if defined(__GNUC__) || defined(__clang__)
    int hasPrevW = 0;
    double prevW = 0.0;
#endif
    for(k = j; k < nItems; k++){
      u32 nextK = PROLLY_GET_U32((const u8 *)&aKeyOff[k + 1]);
      u32 nextV = PROLLY_GET_U32((const u8 *)&aValOff[k + 1]);
      int nK = (int)(nextK - prevK), nV = (int)(nextV - prevV);
      i64 thisSize = (i64)nK + (i64)nV + 8;
      nCurItems++;
      nCurBytes += thisSize;
      if( nCurItems > 1 && nCurBytes >= PROLLY_CHUNK_MIN ){
        if( nCurBytes >= PROLLY_CHUNK_MAX ){
          hitBoundary = 1;
          break;
        }
#if defined(__GNUC__) || defined(__clang__)
        {
          double startW = hasPrevW ? prevW : prollyWeibullTable[nCurBytes - thisSize];
          double endW = prollyWeibullTable[nCurBytes];
          u32 h = prollyXXH32Inline(pKeyData + prevK, nK, 0);
          if( chunkerWeibullStep(startW, endW, h) ){
            hitBoundary = 1;
            break;
          }
          prevW = endW;
          hasPrevW = 1;
        }
#else
        if( prollyWeibullCheck(nCurBytes, thisSize,
                               prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
          hitBoundary = 1;
          break;
        }
#endif
      }
      prevK = nextK;
      prevV = nextV;
    }
    if( k > j ){
      rc = prollyNodeBuilderAddRun(&pSt->b, pLeaf, j, k);
      if( rc != SQLITE_OK ) return rc;
      pSt->nItems += (k - j);
      pSt->nBytes += (i64)(prevK - srcK0) + (i64)(prevV - srcV0)
                   + (i64)(k - j) * 8;
    }
    if( hitBoundary ){
      u32 nextK = PROLLY_GET_U32((const u8 *)&aKeyOff[k + 1]);
      u32 nextV = PROLLY_GET_U32((const u8 *)&aValOff[k + 1]);
      rc = localStreamAddItem(pSt, pKeyData + prevK, (int)(nextK - prevK),
                              pValData + prevV, (int)(nextV - prevV));
      if( rc != SQLITE_OK ) return rc;
      j = k + 1;
    }else{
      j = k;
    }
  }
  return SQLITE_OK;
}

static int checkSplicedParentShape(
  const ProllyNode *pParent,
  const ProllyLocalRechunk *pPlan,
  int isRightmostParent
){
  int nP = (int)pParent->nItems;
  int nOld = pPlan->s1 - pPlan->s0 + 1;
  int nNewP = nP - nOld + pPlan->nOut;
  int outIdx = pPlan->s0;
  i64 nBytes;
  int k, i;

  if( nNewP < 2 || nNewP > PROLLY_NODE_MAX_ITEMS ) return 0;
  if( pPlan->s1 == nP - 1 && !isRightmostParent ){
    const u8 *pOldLast;
    int nOldLast;
    if( pPlan->nOut <= 0 ) return 0;
    prollyNodeKey(pParent, nP - 1, &pOldLast, &nOldLast);
    if( pPlan->aOut[pPlan->nOut - 1].nLastKey != nOldLast
     || memcmp(pPlan->aOut[pPlan->nOut - 1].pLastKey, pOldLast,
               (size_t)nOldLast) != 0 ){
      return 0;
    }
  }
  if( pPlan->nOut == 0 && pPlan->s1 == nP - 1 ){
    return isRightmostParent ? 1 : 0;
  }

  nBytes = (i64)PROLLY_GET_U32((const u8 *)&pParent->aKeyOff[pPlan->s0])
         + (i64)PROLLY_GET_U32((const u8 *)&pParent->aValOff[pPlan->s0])
         + (i64)pPlan->s0 * 16;

  for(k = 0; k < pPlan->nOut; k++){
    i64 thisSize = PROLLY_NODE_ENTRY_BYTES(1, pPlan->aOut[k].nLastKey,
                                           PROLLY_HASH_SIZE);
    int isBoundary;
    nBytes += thisSize;
    outIdx++;
    isBoundary = chunkBoundary(outIdx, nBytes, thisSize,
                               pPlan->aOut[k].pLastKey,
                               pPlan->aOut[k].nLastKey, 1);
    if( outIdx < nNewP && isBoundary ) return 0;
    if( outIdx == nNewP && !isRightmostParent && !isBoundary ) return 0;
  }
  for(i = pPlan->s1 + 1; i < nP; i++){
    const u8 *pK;
    int nK, isBoundary;
    i64 thisSize;
    prollyNodeKey(pParent, i, &pK, &nK);
    thisSize = PROLLY_NODE_ENTRY_BYTES(1, nK, PROLLY_HASH_SIZE);
    nBytes += thisSize;
    outIdx++;
    isBoundary = chunkBoundary(outIdx, nBytes, thisSize, pK, nK, 1);
    if( outIdx < nNewP && isBoundary ) return 0;
    if( outIdx == nNewP && !isRightmostParent && !isBoundary ) return 0;
  }
  assert( outIdx == nNewP );
  return 1;
}

int prollyChunkerPlanLocalLeafWindow(
  ChunkStore *pStore, ProllyCache *pCache, u8 flags,
  const ProllyNode *pParent, int slot, const ProllyNode *pLeaf0,
  const ProllyLocalLeafEdit *pEdit, int isRightmostParent,
  ProllyLocalRechunk *pOut
){
  LocalLeafStream st;
  int nP = (int)pParent->nItems;
  int nItems0 = (int)pLeaf0->nItems;
  int firstEdit = nItems0;
  int s, i, rc = SQLITE_OK;

  memset(pOut, 0, sizeof(*pOut));
  pOut->s0 = slot;
  pOut->s1 = slot;
  if( !pCache || pParent->level != 1 || nP < 2
   || !prollyNodeHasSubtreeCounts(pParent)
   || slot < 0 || slot >= nP
   || pLeaf0->level != 0 || pLeaf0->nDataPhys != pLeaf0->nData
   || pLeaf0->nValuePrefix != 0 ){
    return SQLITE_NOTFOUND;
  }

  memset(&st, 0, sizeof(st));
  prollyNodeBuilderInit(&st.b, 0, flags);
  st.pOut = pOut;

  if( pEdit->delIdx >= 0 && pEdit->delIdx < firstEdit ){
    firstEdit = pEdit->delIdx;
  }
  if( pEdit->insIdx >= 0 && pEdit->insIdx < firstEdit ){
    firstEdit = pEdit->insIdx;
  }
  if( firstEdit >= nItems0 && nItems0 > 0 ) firstEdit = nItems0 - 1;
  if( firstEdit > 0 ){
    i64 nPre = (i64)PROLLY_GET_U32((const u8 *)&pLeaf0->aKeyOff[firstEdit])
             + (i64)PROLLY_GET_U32((const u8 *)&pLeaf0->aValOff[firstEdit])
             + (i64)firstEdit * 8;
    if( firstEdit == 1 || nPre < PROLLY_CHUNK_MAX ){
      rc = prollyNodeBuilderAddRun(&st.b, pLeaf0, 0, firstEdit);
      if( rc != SQLITE_OK ) goto plan_fail;
      st.nItems = firstEdit;
      st.nBytes = nPre;
    }else{
      firstEdit = 0;
    }
  }

  for(i = firstEdit; i <= nItems0; i++){
    if( pEdit->insIdx >= 0 && pEdit->insRes != 0 && i == pEdit->insIdx ){
      rc = localStreamAddItem(&st, pEdit->pInsKey, pEdit->nInsKey,
                              pEdit->pInsVal, pEdit->nInsVal);
      if( rc != SQLITE_OK ) goto plan_fail;
    }
    if( i == nItems0 ) break;
    if( i == pEdit->delIdx ) continue;
    if( pEdit->insIdx >= 0 && pEdit->insRes == 0 && i == pEdit->insIdx ){
      rc = localStreamAddItem(&st, pEdit->pInsKey, pEdit->nInsKey,
                              pEdit->pInsVal, pEdit->nInsVal);
    }else{
      const u8 *pK, *pV;
      int nK, nV;
      prollyNodeKey(pLeaf0, i, &pK, &nK);
      prollyNodeValue(pLeaf0, i, &pV, &nV);
      rc = localStreamAddItem(&st, pK, nK, pV, nV);
    }
    if( rc != SQLITE_OK ) goto plan_fail;
  }

  s = slot;
  while( st.nItems > 0 ){
    if( s == nP - 1 ){
      if( !isRightmostParent ){
        rc = SQLITE_NOTFOUND;
        goto plan_fail;
      }
      rc = localStreamFlush(&st);
      if( rc != SQLITE_OK ) goto plan_fail;
      break;
    }
    if( s - slot + 1 >= PROLLY_LOCAL_WIN_MAX ){
      rc = SQLITE_NOTFOUND;
      goto plan_fail;
    }
    s++;
    {
      ProllyHash childHash;
      ProllyCacheEntry *pNextEntry = 0;
      prollyNodeChildHash(pParent, s, &childHash);
      rc = prollyLoadNode(pStore, pCache, &childHash, &pNextEntry);
      if( rc != SQLITE_OK ) goto plan_fail;
      if( pNextEntry->node.level != 0
       || pNextEntry->node.nDataPhys != pNextEntry->node.nData
       || pNextEntry->node.nValuePrefix != 0 ){
        prollyCacheRelease(pCache, pNextEntry);
        rc = SQLITE_NOTFOUND;
        goto plan_fail;
      }
      rc = localStreamAddLeaf(&st, &pNextEntry->node);
      prollyCacheRelease(pCache, pNextEntry);
      if( rc != SQLITE_OK ) goto plan_fail;
    }
  }

  pOut->s1 = s;
  prollyNodeBuilderFree(&st.b);
  if( !checkSplicedParentShape(pParent, pOut, isRightmostParent) ){
    prollyLocalRechunkFree(pOut);
    return SQLITE_NOTFOUND;
  }
  return SQLITE_OK;

plan_fail:
  prollyNodeBuilderFree(&st.b);
  prollyLocalRechunkFree(pOut);
  return rc;
}

#define CHUNKER_LOCAL_CV_POOL 64

int prollyChunkerCommitLocalRechunk(
  ChunkStore *pStore, ProllyCache *pCache, u8 flags,
  const ProllyNode *pParent, ProllyLocalRechunk *pPlan,
  int extraSlot, const ProllyHash *pExtraHash, int extraCountDelta,
  ProllyHash *pOutParentHash
){
  u8 aCVPool[CHUNKER_LOCAL_CV_POOL * 32];
  const u8 *apData[PROLLY_LOCAL_OUT_MAX];
  int anData[PROLLY_LOCAL_OUT_MAX];
  ProllyHash aHash[PROLLY_LOCAL_OUT_MAX];
  u8 *apCV[PROLLY_LOCAL_OUT_MAX];
  int anCV[PROLLY_LOCAL_OUT_MAX];
  ProllyNodeBuilder bParent;
  u8 *pParentData = 0;
  int nParentData = 0;
  int nOut = pPlan->nOut;
  int nP = (int)pParent->nItems;
  int poolUsed = 0;
  int i, k, rc = SQLITE_OK;

  if( nOut > 0 ){
    for(k = 0; k < nOut; k++){
      int nChunks = (pPlan->aOut[k].nData + 1023) >> 10;
      apData[k] = pPlan->aOut[k].pData;
      anData[k] = pPlan->aOut[k].nData;
      anCV[k] = 0;
      if( pCache && nChunks >= 2 && nChunks <= PROLLY_HASH_MAX_CVS
       && poolUsed + nChunks <= CHUNKER_LOCAL_CV_POOL ){
        apCV[k] = &aCVPool[poolUsed * 32];
        poolUsed += nChunks;
      }else{
        apCV[k] = 0;
      }
    }
    prollyHashComputeManyWithCVs(apData, anData, nOut, aHash,
                                 pCache ? apCV : 0, PROLLY_HASH_MAX_CVS, anCV);
    for(k = 0; k < nOut; k++){
      pPlan->aOut[k].hash = aHash[k];
    }
  }

  prollyNodeBuilderInit(&bParent, 1, flags);
  for(i = 0; rc == SQLITE_OK && i < nP; i++){
    if( i == pPlan->s0 ){
      for(k = 0; rc == SQLITE_OK && k < nOut; k++){
        rc = prollyNodeBuilderAddWithCount(&bParent,
                 pPlan->aOut[k].pLastKey, pPlan->aOut[k].nLastKey,
                 pPlan->aOut[k].hash.data, PROLLY_HASH_SIZE,
                 pPlan->aOut[k].nItems);
      }
      i = pPlan->s1;
    }else if( i == extraSlot ){
      const u8 *pK;
      int nK;
      u64 cnt = prollyNodeChildSubtreeCount(pParent, i);
      if( extraCountDelta < 0 && cnt < (u64)(-extraCountDelta) ){
        rc = SQLITE_CORRUPT;
      }else{
        u64 newCnt = extraCountDelta < 0
                   ? cnt - (u64)(-extraCountDelta)
                   : cnt + (u64)extraCountDelta;
        prollyNodeKey(pParent, i, &pK, &nK);
        rc = prollyNodeBuilderAddWithCount(&bParent, pK, nK,
                 pExtraHash->data, PROLLY_HASH_SIZE, newCnt);
      }
    }else{
      const u8 *pK, *pV;
      int nK, nV;
      u64 cnt = prollyNodeChildSubtreeCount(pParent, i);
      prollyNodeKey(pParent, i, &pK, &nK);
      prollyNodeValue(pParent, i, &pV, &nV);
      rc = prollyNodeBuilderAddWithCount(&bParent, pK, nK, pV, nV, cnt);
    }
  }
  if( rc == SQLITE_OK ){
    rc = prollyNodeBuilderFinish(&bParent, &pParentData, &nParentData);
  }
  prollyNodeBuilderFree(&bParent);
  if( rc != SQLITE_OK ){
    sqlite3_free(pParentData);
    prollyLocalRechunkFree(pPlan);
    return rc;
  }

  for(k = 0; k < nOut && rc == SQLITE_OK; k++){
    rc = stageAndCacheNodeWithCVs(pStore, pCache, &pPlan->aOut[k].hash, 0,
                                  apCV[k], anCV[k],
                                  pPlan->aOut[k].pData, pPlan->aOut[k].nData);
    pPlan->aOut[k].pData = 0;
  }
  prollyLocalRechunkFree(pPlan);
  if( rc != SQLITE_OK ){
    sqlite3_free(pParentData);
    return rc;
  }
  return prollyChunkerWriteNodeEx(pStore, pCache, 0, 0, 0,
                                  pParentData, nParentData, pOutParentHash);
}

#endif
