
#ifdef DOLTLITE_PROLLY

#include "prolly_chunker.h"
#include "prolly_cursor.h"
#include "prolly_mutmap.h"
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
                            ProllyHash *pHash,
                            ProllyCacheEntry **ppEntry, u32 *pEntryGen);
static int hasPendingAncestorLevels(const ProllyChunker *ch, int level);

static void chunkerRecordWire(
  ProllyChunker *ch, int parentLevel, int slot,
  ProllyCacheEntry *pChild, u32 gen
){
  ProllyChunkerLevel *pLevel;
  if( !ch->pCache || !pChild || pChild->bTransient || parentLevel<=0
   || parentLevel>=ch->nLevels || ch->pCache->nEvictCooldown!=0
   || prollyCacheUnderPressure(ch->pCache) ) return;
  pLevel = &ch->aLevel[parentLevel];
  if( pLevel->nWire>0 && pLevel->wireGen!=gen ) pLevel->nWire = 0;
  if( pLevel->nWire==0 ) pLevel->wireGen = gen;
  if( pLevel->nWire>=pLevel->nWireAlloc ){
    int nNew = pLevel->nWireAlloc ? pLevel->nWireAlloc*2 : 64;
    ProllyChunkerWire *aNew;
    sqlite3BeginBenignMalloc();
    aNew = (ProllyChunkerWire*)sqlite3_realloc64(pLevel->aWire, (u64)nNew * sizeof(*aNew));
    sqlite3EndBenignMalloc();
    if( !aNew ) return;
    pLevel->aWire = aNew; pLevel->nWireAlloc = nNew;
  }
  pLevel->aWire[pLevel->nWire].iSlot = slot;
  pLevel->aWire[pLevel->nWire++].pChild = pChild;
  pChild->bChildWired = 1;
  ch->pCache->bAnyChildWired = 1;
}

static int initLevel(ProllyChunker *ch, int level){
  ProllyChunkerLevel *pLevel = &ch->aLevel[level];
  assert( level >= 0 && level < PROLLY_CURSOR_MAX_DEPTH );
  memset(pLevel, 0, sizeof(ProllyChunkerLevel));
  prollyNodeBuilderInit(&pLevel->builder, (u8)level, ch->flags);
  return SQLITE_OK;
}

static void builderLastKey(ProllyNodeBuilder *b, const u8 **ppKey, int *pnKey){
  int n = b->nItems;
  u32 off0, off1;
  assert( n > 0 );
  off0 = b->aKeyOff[n - 1]; off1 = b->aKeyOff[n];
  *ppKey = b->pKeyBuf + off0;
  *pnKey = (int)(off1 - off0);
}

static void resetLevel(ProllyChunkerLevel *pLevel){
  prollyNodeBuilderReset(&pLevel->builder);
  pLevel->nItems = 0; pLevel->nBytes = 0; pLevel->subtreeCount = 0; pLevel->nWire = 0;
}

static int flushLevel(ProllyChunker *ch, int level){
  ProllyChunkerLevel *pLevel = &ch->aLevel[level];
  ProllyHash hash;
  const u8 *pLastKey;
  int nLastKey, rc;
  u64 flushedCount = pLevel->subtreeCount;
  ProllyCacheEntry *pFlushed = 0;
  u32 flushedGen = 0;

  builderLastKey(&pLevel->builder, &pLastKey, &nLastKey);
  rc = finishFlushLevel(ch, level, 1, &hash, &pFlushed, &flushedGen);
  if( rc!=SQLITE_OK ) return rc;
  if( level + 1 >= PROLLY_CURSOR_MAX_DEPTH ) return SQLITE_FULL;
  if( pFlushed && ch->pCache && ch->pCache->evictGen==flushedGen ){
    while( ch->nLevels <= level + 1 ){
      rc = initLevel(ch, ch->nLevels);
      if( rc!=SQLITE_OK ) return rc;
      ch->nLevels++;
    }
    chunkerRecordWire(ch, level + 1, ch->aLevel[level + 1].builder.nItems,
                      pFlushed, flushedGen);
  }
  rc = addToLevel(ch, level + 1, pLastKey, nLastKey,
                  hash.data, PROLLY_HASH_SIZE, 0, flushedCount);
  if( rc!=SQLITE_OK ) return rc;
  resetLevel(pLevel);
  return SQLITE_OK;
}

static int ensureLeafCap(ProllyChunker *ch){
  if( ch->nLeaf==ch->nLeafAlloc ){
    int nNew = ch->nLeafAlloc ? ch->nLeafAlloc*2 : 64;
    ProllyChunkerLeaf *aNew = sqlite3_realloc64(ch->aLeaf, (u64)nNew*sizeof(*aNew));
    if( !aNew ) return SQLITE_NOMEM;
    ch->aLeaf = aNew; ch->nLeafAlloc = nNew;
  }
  return SQLITE_OK;
}

static int ensureL1Cap(ProllyChunker *ch){
  if( ch->nL1==ch->nL1Alloc ){
    int nNew = ch->nL1Alloc ? ch->nL1Alloc*2 : 16;
    ProllyChunkerL1 *aNew = sqlite3_realloc64(ch->aL1, (u64)nNew*sizeof(*aNew));
    if( !aNew ) return SQLITE_NOMEM;
    ch->aL1 = aNew; ch->nL1Alloc = nNew;
  }
  return SQLITE_OK;
}

static int deferLeafSlot(
  ProllyChunker *ch, u8 *pData, int nData, const ChunkWriteSlot *pSlot,
  u8 bCache, ProllyCacheEntry *pOldEntry, u64 dirtyMask, int bKeepParsed
){
  ProllyChunkerLeaf *p;
  if( !pSlot && ensureLeafCap(ch)!=SQLITE_OK ) return SQLITE_NOMEM;
  assert( ch->nLeaf < ch->nLeafAlloc );
  p = &ch->aLeaf[ch->nLeaf++];
  p->pData = pSlot ? pSlot->pPayload : pData;
  p->pHashDst = 0;
  p->nData = pSlot ? pSlot->nData : nData;
  p->iItem = ch->nLevels>1 ? ch->aLevel[1].builder.nItems : 0;
  p->bCache = bCache; p->bKeepParsed = 0;
  p->bDirect = pSlot ? 1 : 0;
  if( pSlot ) p->slot = *pSlot;
  p->pOldEntry = 0; p->dirtyMask = 0;
  if( pSlot && bCache && ch->pCache ){
    int nChunks = (p->nData + 1023) >> 10;
    if( nChunks>=2 && nChunks<=PROLLY_HASH_MAX_CVS ) ch->nLeafCVs += nChunks;
  }
  if( ch->pCache && pOldEntry ){
    int bUseDirty = (pOldEntry->aChunkCV && pOldEntry->nChunkCV>=2
                     && dirtyMask!=0 && p->nData>1024
                     && p->nData<=PROLLY_HASH_MAX_CVS*1024);
    int bUseParsed = (bCache && bKeepParsed && pOldEntry->node.pData!=0);
    if( bUseDirty || bUseParsed ){
      pOldEntry->nRef++; p->pOldEntry = pOldEntry;
      if( bUseDirty ) p->dirtyMask = dirtyMask;
      if( bUseParsed ) p->bKeepParsed = 1;
    }
  }
  return SQLITE_OK;
}

#define CHUNKER_LEAF_BATCH 64
#define CHUNKER_L1_BATCH 64
#define CHUNKER_STACK_CV_POOL 64
#define CHUNKER_CV_POOL 1024

static u8 *getCVPool(ProllyChunker *ch, int need, u8 *aStack, int *pCap){
  if( ch->pCVPool ){ *pCap = CHUNKER_CV_POOL; return ch->pCVPool; }
  if( need<=0 ){ *pCap = 0; return 0; }
  if( need<=CHUNKER_STACK_CV_POOL ){ *pCap = CHUNKER_STACK_CV_POOL; return aStack; }
  sqlite3BeginBenignMalloc();
  ch->pCVPool = (u8*)sqlite3_malloc64((u64)CHUNKER_CV_POOL * 32);
  sqlite3EndBenignMalloc();
  *pCap = ch->pCVPool ? CHUNKER_CV_POOL : 0;
  return ch->pCVPool;
}

static SQLITE_NOINLINE void hashLeafBatch(
  const ProllyChunker *ch, int iStart, int n, int bHasDirty, int bWantCVs,
  ProllyHash *aHash, u8 *const *apCV, int *anCV
){
  int j;
  if( bHasDirty ){
    ProllyDirtyHashItem aItems[CHUNKER_LEAF_BATCH];
    for(j=0; j<n; j++){
      const ProllyChunkerLeaf *p = &ch->aLeaf[iStart+j];
      aItems[j].pData = p->pData; aItems[j].nData = p->nData;
      if( p->pOldEntry && p->pOldEntry->aChunkCV && p->dirtyMask ){
        aItems[j].aOldCVs = p->pOldEntry->aChunkCV;
        aItems[j].nOldCVs = (int)p->pOldEntry->nChunkCV;
        aItems[j].dirtyMask = p->dirtyMask;
      }else{
        aItems[j].aOldCVs = 0; aItems[j].nOldCVs = 0; aItems[j].dirtyMask = 0;
      }
      aItems[j].pOutHash = &aHash[j]; aItems[j].aOutCVs = apCV[j];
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
                                 bWantCVs ? apCV : 0,
                                 PROLLY_HASH_MAX_CVS, anCV);
  }
}

static void freePendingLeaves(ProllyChunker *ch){
  int i;
  for(i=0; i<ch->nLeaf; i++){
    if( ch->aLeaf[i].pOldEntry && ch->pCache ) prollyCacheRelease(ch->pCache, ch->aLeaf[i].pOldEntry);
    if( !ch->aLeaf[i].bDirect ) sqlite3_free(ch->aLeaf[i].pData);
  }
  ch->nLeaf = 0; ch->nLeafCVs = 0;
}

static void freePendingL1s(ProllyChunker *ch){
  int i;
  for(i=0; i<ch->nL1; i++){
    if( ch->aL1[i].pOldEntry && ch->pCache ) prollyCacheRelease(ch->pCache, ch->aL1[i].pOldEntry);
    sqlite3_free(ch->aL1[i].pData);
  }
  ch->nL1 = 0;
}

static SQLITE_NOINLINE int resolveLeaves(ProllyChunker *ch){
  ProllyNodeBuilder *b = ch->nLevels>1 ? &ch->aLevel[1].builder : 0;
  u8 aStackCV[CHUNKER_STACK_CV_POOL * 32];
  ProllyHash aHash[CHUNKER_LEAF_BATCH];
  ChunkWriteSlot aSlot[CHUNKER_LEAF_BATCH];
  u8 *apCV[CHUNKER_LEAF_BATCH];
  int anCV[CHUNKER_LEAF_BATCH];
  int rc = SQLITE_OK, i = 0, j, cvPoolCap = 0;
  u8 *pCVPool = 0;

  if( ch->pCache && !ch->bNoLeafCache ){
    int need = ch->pCVPool ? CHUNKER_CV_POOL : 0;
    for(j=0; j<ch->nLeaf && need<=CHUNKER_STACK_CV_POOL; j++){
      int nc = (ch->aLeaf[j].nData + 1023) >> 10;
      if( ch->aLeaf[j].bCache && nc>=2 && nc<=PROLLY_HASH_MAX_CVS ) need += nc;
    }
    pCVPool = getCVPool(ch, need, aStackCV, &cvPoolCap);
  }

  while( i<ch->nLeaf && rc==SQLITE_OK ){
    int n = 0, poolUsed = 0, bHasDirty = 0, bWantCVs = 0, bAnyCache = 0;
    int bLeafBatch = ch->leafBatch.bActive;
    void *pBorrowSeg = 0;
    assert( !bLeafBatch || (i==0 && ch->nLeaf<=CHUNKER_LEAF_BATCH
                        && ch->leafBatch.nSlot==ch->nLeaf) );
    while( i+n<ch->nLeaf && n<CHUNKER_LEAF_BATCH ){
      const ProllyChunkerLeaf *p = &ch->aLeaf[i+n];
      int nChunks = (p->nData + 1023) >> 10;
      if( bLeafBatch ){ assert( p->bDirect ); aSlot[n] = p->slot; }
      apCV[n] = 0; anCV[n] = 0;
      if( p->bCache && ch->pCache ){
        bAnyCache = 1;
        if( pCVPool && nChunks>=2 && nChunks<=PROLLY_HASH_MAX_CVS ){
          if( !bLeafBatch && poolUsed + nChunks > cvPoolCap && n>0 ) break;
          if( poolUsed + nChunks <= cvPoolCap ){
            apCV[n] = &pCVPool[poolUsed * 32]; poolUsed += nChunks; bWantCVs = 1;
          }
        }
      }
      if( p->pOldEntry && p->dirtyMask ) bHasDirty = 1;
      n++;
    }
    hashLeafBatch(ch, i, n, bHasDirty, bWantCVs, aHash, apCV, anCV);
    if( bLeafBatch ){
      rc = chunkStoreCommitReservedBatch(&ch->leafBatch, aSlot, aHash, n,
               (bAnyCache && ch->pStore->isMemory) ? &pBorrowSeg : 0);
    }
    for(j=0; j<n && rc==SQLITE_OK; j++){
      ProllyChunkerLeaf *p = &ch->aLeaf[i+j];
      if( !bLeafBatch ){
        rc = chunkStorePutHashed(ch->pStore, p->pData, p->nData, &aHash[j]);
        if( rc!=SQLITE_OK ){
          if( p->pOldEntry ){ prollyCacheRelease(ch->pCache, p->pOldEntry); p->pOldEntry = 0; }
          break;
        }
      }
      if( p->pHashDst ) memcpy(p->pHashDst, aHash[j].data, PROLLY_HASH_SIZE);
      else{
        assert( b!=0 && p->iItem<b->nItems );
        memcpy(b->pValBuf + b->aValOff[p->iItem], aHash[j].data, PROLLY_HASH_SIZE);
      }
      if( p->bCache && ch->pCache && (!bLeafBatch || pBorrowSeg) ){
        ProllyCacheEntry *pEntry = prollyCacheInsertDirectWithCVs(
            ch->pCache, &aHash[j], p->pData, p->nData, pBorrowSeg,
            (p->bKeepParsed && p->pOldEntry) ? &p->pOldEntry->node : 0,
            apCV[j], anCV[j], &rc);
        p->pData = 0;
        if( pEntry ){
          if( !p->pHashDst && !ch->bNoLeafCache && ch->nLevels>1 ){
            chunkerRecordWire(ch, 1, p->iItem, pEntry, ch->pCache->evictGen);
          }
          prollyCacheRelease(ch->pCache, pEntry);
        }
      }else{
        if( !bLeafBatch ) sqlite3_free(p->pData);
        p->pData = 0;
      }
      if( p->pOldEntry ){
        if( rc==SQLITE_OK ) prollyCacheDemoteIfChanged(ch->pCache, p->pOldEntry, &aHash[j]);
        prollyCacheRelease(ch->pCache, p->pOldEntry);
        p->pOldEntry = 0;
      }
    }
    if( pBorrowSeg ) chunkStoreBorrowRelease(pBorrowSeg);
    i += n;
  }
  if( rc!=SQLITE_OK ) freePendingLeaves(ch);
  else { ch->nLeaf = 0; ch->nLeafCVs = 0; }
  return rc;
}

static SQLITE_NOINLINE int resolvePatchedL1s(ProllyChunker *ch){
  u8 aStackCV[CHUNKER_STACK_CV_POOL * 32];
  ProllyDirtyHashItem aItems[CHUNKER_L1_BATCH];
  ProllyHash aHash[CHUNKER_L1_BATCH];
  int rc = SQLITE_OK, i = 0, j, cvPoolCap = 0;
  u8 *pCVPool = 0;
  if( ch->nLeaf ) rc = resolveLeaves(ch);
  if( rc==SQLITE_OK && ch->pCache ){
    int need = ch->pCVPool ? CHUNKER_CV_POOL : 0;
    for(j=0; j<ch->nL1 && need<=CHUNKER_STACK_CV_POOL; j++){
      int nc = (ch->aL1[j].nData + 1023) >> 10;
      if( nc>=2 && nc<=PROLLY_HASH_MAX_CVS ) need += nc;
    }
    pCVPool = getCVPool(ch, need, aStackCV, &cvPoolCap);
  }
  while( i<ch->nL1 && rc==SQLITE_OK ){
    ProllyNodeBuilder *b = &ch->aLevel[2].builder;
    int n = 0, poolUsed = 0;
    while( i+n<ch->nL1 && n<CHUNKER_L1_BATCH ){
      ProllyChunkerL1 *p = &ch->aL1[i+n];
      int nChunks = (p->nData + 1023) >> 10;
      memset(&aItems[n], 0, sizeof(aItems[n]));
      if( pCVPool && nChunks>=2 && nChunks<=PROLLY_HASH_MAX_CVS ){
        if( poolUsed + nChunks > cvPoolCap && n>0 ) break;
        if( poolUsed + nChunks <= cvPoolCap ){
          aItems[n].aOutCVs = &pCVPool[poolUsed * 32];
          aItems[n].maxOutCVs = PROLLY_HASH_MAX_CVS;
          poolUsed += nChunks;
        }
      }
      aItems[n].pData = p->pData; aItems[n].nData = p->nData;
      aItems[n].pOutHash = &aHash[n];
      if( p->pOldEntry && p->pOldEntry->aChunkCV && p->dirtyMask ){
        aItems[n].aOldCVs = p->pOldEntry->aChunkCV;
        aItems[n].nOldCVs = (int)p->pOldEntry->nChunkCV;
        aItems[n].dirtyMask = p->dirtyMask;
      }
      n++;
    }
    prollyHashRehashDirtyMany(aItems, n);
    for(j=0; j<n && rc==SQLITE_OK; j++){
      ProllyChunkerL1 *p = &ch->aL1[i+j];
      rc = prollyChunkerStageAndCacheNodeWithCVs(
          ch->pStore, ch->pCache, &aHash[j], p->pOldEntry ? &p->pOldEntry->node : 0,
          aItems[j].aOutCVs, aItems[j].nOutCVs, p->pData, p->nData);
      p->pData = 0;
      if( rc==SQLITE_OK ){
        assert( ch->nLevels>2 && p->iItem<b->nItems );
        memcpy(b->pValBuf + b->aValOff[p->iItem], aHash[j].data, PROLLY_HASH_SIZE);
        if( p->pOldEntry ) prollyCacheDemoteIfChanged(ch->pCache, p->pOldEntry, &aHash[j]);
      }
      if( p->pOldEntry ){ prollyCacheRelease(ch->pCache, p->pOldEntry); p->pOldEntry = 0; }
    }
    i += n;
  }
  freePendingL1s(ch);
  return rc;
}

int prollyChunkerReserveLeafSlot(
  ProllyChunker *ch, int nData, ChunkWriteSlot *pSlot
){
  int rc, nChunks = (nData + 1023) >> 10;
  rc = ensureLeafCap(ch);
  if( rc!=SQLITE_OK ) return rc;
  if( ch->nLeaf>0 && (!ch->leafBatch.bActive || ch->nLeaf>=CHUNKER_LEAF_BATCH
   || (ch->pCache && !ch->bNoLeafCache && nChunks>=2 && nChunks<=PROLLY_HASH_MAX_CVS
       && ch->nLeafCVs + nChunks > CHUNKER_CV_POOL)) ){
    rc = resolveLeaves(ch);
    if( rc!=SQLITE_OK ) return rc;
  }
  rc = chunkStoreReserveBatchSlot(&ch->leafBatch, nData, pSlot);
  if( rc==SQLITE_FULL && ch->nLeaf>0 ){
    rc = resolveLeaves(ch);
    if( rc==SQLITE_OK ) rc = chunkStoreReserveBatchSlot(&ch->leafBatch, nData, pSlot);
  }
  return rc;
}

static int finishFlushLevel(ProllyChunker *ch, int level, int bDefer,
                            ProllyHash *pHash,
                            ProllyCacheEntry **ppEntry, u32 *pEntryGen){
  ProllyChunkerLevel *pLevel = &ch->aLevel[level];
  u8 *pData = 0;
  int nData = 0, nCVs = 0, rc;
  i64 nZeroTail = 0;
  u8 aCVs[PROLLY_HASH_MAX_CVS * 32];

  if( ppEntry ) *ppEntry = 0;
  if( pEntryGen ) *pEntryGen = 0;
  assert( pLevel->builder.nItems > 0 );
  if( level==1 && ch->nLeaf && (rc = resolveLeaves(ch))!=SQLITE_OK ) return rc;
  if( level==2 && ch->nL1 && (rc = resolvePatchedL1s(ch))!=SQLITE_OK ) return rc;
  if( level==0 && bDefer && pLevel->builder.nValZeroTail==0
   && (ch->pStore->isMemory || !ch->pCache || ch->bNoLeafCache) ){
    int nPhys = 0, nTotal = 0;
    ChunkWriteSlot slot;
    if( (rc = prollyNodeBuilderSize(&pLevel->builder, &nPhys, &nTotal))!=SQLITE_OK ) return rc;
    if( (rc = prollyChunkerReserveLeafSlot(ch, nPhys, &slot))!=SQLITE_OK ) return rc;
    prollyNodeBuilderFinishInto(&pLevel->builder, slot.pPayload);
    (void)deferLeafSlot(ch, slot.pPayload, nPhys, &slot,
                        (u8)(ch->pCache && !ch->bNoLeafCache), 0, 0, 0);
    memset(pHash, 0, sizeof(ProllyHash));
    return SQLITE_OK;
  }
  if( ch->leafBatch.bActive && (rc = resolveLeaves(ch))!=SQLITE_OK ) return rc;
  if( (rc = prollyNodeBuilderFinishSparse(&pLevel->builder, &pData, &nData, &nZeroTail))!=SQLITE_OK ) return rc;
  if( nZeroTail>0 ){
    rc = chunkStorePutSparse(ch->pStore, pData, nData - (int)nZeroTail,
                             nZeroTail, pHash);
    sqlite3_free(pData);
    return rc;
  }
  if( level==0 && bDefer ){
    rc = deferLeafSlot(ch, pData, nData, 0,
                       (u8)(ch->pCache && !ch->bNoLeafCache), 0, 0, 0);
    if( rc!=SQLITE_OK ){ sqlite3_free(pData); return rc; }
    memset(pHash, 0, sizeof(ProllyHash));
    return SQLITE_OK;
  }
  if( ch->pCache && nData>1024 && nData<=PROLLY_HASH_MAX_CVS*1024 ){
    nCVs = prollyHashComputeWithCVs(pData, nData, pHash, aCVs, PROLLY_HASH_MAX_CVS);
    rc = chunkStorePutHashed(ch->pStore, pData, nData, pHash);
  }else{
    rc = chunkStorePut(ch->pStore, pData, nData, pHash);
  }
  if( rc==SQLITE_OK && ch->pCache ){
    ProllyCacheEntry *pEntry = prollyCacheInsertDirectWithCVs(
        ch->pCache, pHash, pData, nData, 0, 0, aCVs, nCVs, &rc);
    pData = 0;
    if( pEntry ){
      if( level>0 && pLevel->nWire>0
       && ch->pCache->evictGen==pLevel->wireGen
       && ch->pCache->nEvictCooldown==0 ){
        int k;
        for(k=0; k<pLevel->nWire; k++){
          prollyCacheSetChild(ch->pCache, pEntry, pLevel->aWire[k].iSlot, pLevel->aWire[k].pChild);
          if( pEntry->childGen!=ch->pCache->evictGen ) break;
        }
      }
      if( ppEntry && !pEntry->bTransient ){ *ppEntry = pEntry; if( pEntryGen ) *pEntryGen = ch->pCache->evictGen; }
      prollyCacheRelease(ch->pCache, pEntry);
    }
  }
  pLevel->nWire = 0;
  sqlite3_free(pData);
  return rc;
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
    int rc = resolveLeaves(ch);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( b->level==2 && ch->nL1 ){
    int rc = resolvePatchedL1s(ch);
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
  for(k = level + 1; k < ch->nLevels; k++){
    if( ch->aLevel[k].builder.nItems > 0 ) return 1;
  }
  return 0;
}

static int addToLevel(ProllyChunker *ch, int level,
                      const u8 *pKey, int nKey,
                      const u8 *pVal, int nVal, i64 nZeroTail,
                      u64 childSubtreeCount){
  ProllyChunkerLevel *pLevel;
  int rc;
  i64 thisSize, nValLogical = (i64)nVal;
  u64 incCount;
  assert( level >= 0 && level < PROLLY_CURSOR_MAX_DEPTH );
  assert( nZeroTail==0 || level==0 );
  while( ch->nLevels <= level ){
    rc = initLevel(ch, ch->nLevels);
    if( rc!=SQLITE_OK ) return rc;
    ch->nLevels++;
  }
  pLevel = &ch->aLevel[level];
  if( level==0 ){
    incCount = 1;
    if( nZeroTail>0 ){
      rc = prollyNodeBuilderAddZeroTail(&pLevel->builder, pKey, nKey,
                                        pVal, nVal, nZeroTail);
      nValLogical += nZeroTail;
    }else{
      rc = prollyNodeBuilderAdd(&pLevel->builder, pKey, nKey, pVal, nVal);
    }
  }else{
    incCount = childSubtreeCount;
    rc = prollyNodeBuilderAddWithCount(&pLevel->builder, pKey, nKey,
                                       pVal, nVal, childSubtreeCount);
  }
  if( rc!=SQLITE_OK ) return rc;
  pLevel->nItems++; pLevel->subtreeCount += incCount;
  thisSize = PROLLY_NODE_ENTRY_BYTES(level, nKey, nValLogical);
  pLevel->nBytes += thisSize;
  /* One oversize entry cannot split; flushing it would propagate SQLITE_FULL. */
  if( pLevel->nItems>1 && pLevel->nBytes >= PROLLY_CHUNK_MIN ){
    int atBoundary = (pLevel->nBytes >= PROLLY_CHUNK_MAX)
      ? 1 : prollyWeibullCheck(pLevel->nBytes, thisSize,
                               prollyXXH32Inline(pKey, nKey, (u32)level));
    if( atBoundary ) return flushLevel(ch, level);
  }
  return SQLITE_OK;
}

int prollyChunkerInit(ProllyChunker *ch, ChunkStore *pStore, u8 flags){
  return prollyChunkerInitWithCache(ch, pStore, 0, flags);
}

int prollyChunkerInitWithCache(ProllyChunker *ch, ChunkStore *pStore,
                               ProllyCache *pCache, u8 flags){
  memset(ch, 0, sizeof(ProllyChunker));
  ch->pStore = pStore; ch->pCache = pCache; ch->flags = flags;
  chunkStoreWriteBatchInit(pStore, &ch->leafBatch);
  return SQLITE_OK;
}

int prollyChunkerAdd(ProllyChunker *ch, const u8 *pKey, int nKey,
                     const u8 *pVal, int nVal){
  return addToLevel(ch, 0, pKey, nKey, pVal, nVal, 0, 0);
}

int prollyChunkerAddZeroTail(ProllyChunker *ch, const u8 *pKey, int nKey,
                             const u8 *pVal, int nValPrefix, i64 nZeroTail){
  return addToLevel(ch, 0, pKey, nKey, pVal, nValPrefix, nZeroTail, 0);
}

int prollyChunkerFinish(ProllyChunker *ch){
  int rc, level;
  if( ch->nLevels == 0 ){ memset(&ch->root, 0, sizeof(ProllyHash)); return SQLITE_OK; }
  for(level = 0; level < ch->nLevels; level++){
    ProllyChunkerLevel *pLevel = &ch->aLevel[level];
    if( pLevel->builder.nItems == 0 ) continue;
    if( hasPendingAncestorLevels(ch, level) ){
      rc = flushLevel(ch, level);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      ProllyHash hash;
      rc = (level>0 && pLevel->builder.nItems==1)
         ? canonicalRootFromSingleChild(ch, &pLevel->builder, &hash)
         : finishFlushLevel(ch, level, 0, &hash, 0, 0);
      if( rc!=SQLITE_OK ) return rc;
      assert( ch->nLeaf==0 && ch->nL1==0 );
      memcpy(&ch->root, &hash, sizeof(ProllyHash));
      resetLevel(pLevel);
      return SQLITE_OK;
    }
  }
#ifdef DOLTLITE_PROLLY_CHECK
  if( ch->nLevels > 0 ){
    fprintf(stderr, "doltlite: S5 invariant: prollyChunkerFinish has nLevels=%d "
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
  if( ch->leafBatch.bActive ){
    int rc = resolveLeaves(ch);
    if( rc!=SQLITE_OK ){ sqlite3_free(pData); return rc; }
  }
  {
    int rc = deferLeafSlot(ch, pData, nData, 0,
                           (u8)(ch->pCache && !ch->bNoLeafCache), pOldEntry,
                           dirtyMask, bKeepParsed);
    if( rc!=SQLITE_OK ){ sqlite3_free(pData); return rc; }
  }
  return addToLevel(ch, 1, pKey, nKey, hash.data, PROLLY_HASH_SIZE, 0, nItems);
}

int prollyChunkerAddDirectLeaf(ProllyChunker *ch,
                               const u8 *pKey, int nKey,
                               const ChunkWriteSlot *pSlot, u64 nItems,
                               ProllyCacheEntry *pOldEntry,
                               u64 dirtyMask, int bKeepParsed){
  ProllyHash hash;
  memset(&hash, 0, sizeof(hash));
  (void)deferLeafSlot(ch, pSlot->pPayload, pSlot->nData, pSlot,
                      (u8)(ch->pCache && !ch->bNoLeafCache), pOldEntry,
                      dirtyMask, bKeepParsed);
  return addToLevel(ch, 1, pKey, nKey, hash.data, PROLLY_HASH_SIZE, 0, nItems);
}

int prollyChunkerDeferPatchedLeaf(
  ProllyChunker *ch, u8 *pL1Data, int slotOff,
  u8 *pData, int nData, ProllyCacheEntry *pOldEntry,
  u64 dirtyMask, int bKeepParsed
){
  int rc;
  if( ch->leafBatch.bActive ){
    rc = resolveLeaves(ch);
    if( rc!=SQLITE_OK ){ sqlite3_free(pData); return rc; }
  }
  rc = deferLeafSlot(ch, pData, nData, 0,
                     (u8)(ch->pCache && !ch->bNoLeafCache), pOldEntry,
                     dirtyMask, bKeepParsed);
  if( rc!=SQLITE_OK ){ sqlite3_free(pData); return rc; }
  ch->aLeaf[ch->nLeaf - 1].pHashDst = pL1Data + slotOff;
  return SQLITE_OK;
}

int prollyChunkerDeferPatchedDirectLeaf(
  ProllyChunker *ch, u8 *pL1Data, int slotOff, const ChunkWriteSlot *pSlot,
  ProllyCacheEntry *pOldEntry, u64 dirtyMask, int bKeepParsed
){
  (void)deferLeafSlot(ch, pSlot->pPayload, pSlot->nData, pSlot,
                      (u8)(ch->pCache && !ch->bNoLeafCache), pOldEntry,
                      dirtyMask, bKeepParsed);
  ch->aLeaf[ch->nLeaf - 1].pHashDst = pL1Data + slotOff;
  return SQLITE_OK;
}

int prollyChunkerCommitPatchedL1(
  ProllyChunker *ch, ProllyCacheEntry *pL1Entry, u8 *pL1Data, u64 l1Dirty
){
  const ProllyNode *pL1 = &pL1Entry->node;
  const u8 *pLastKey, *pCnt = pL1Data
      ? (pL1Data + (pL1->pSubtreeCounts - pL1->pData)) : pL1->pSubtreeCounts;
  int nLastKey, k, rc = SQLITE_OK;
  u64 totalCount = 0;
  ProllyHash l1Hash = pL1Entry->hash;

  if( pL1Data ){
    ProllyChunkerL1 *p;
    if( ch->nL1 >= CHUNKER_L1_BATCH ){
      rc = resolvePatchedL1s(ch);
      if( rc!=SQLITE_OK ){ sqlite3_free(pL1Data); return rc; }
    }
    rc = ensureL1Cap(ch);
    if( rc!=SQLITE_OK ){ sqlite3_free(pL1Data); return rc; }
    p = &ch->aL1[ch->nL1++];
    p->pData = pL1Data; p->nData = pL1->nData;
    p->iItem = ch->nLevels>2 ? ch->aLevel[2].builder.nItems : 0;
    p->pOldEntry = 0; p->dirtyMask = 0;
    if( ch->pCache && pL1Entry ){
      pL1Entry->nRef++; p->pOldEntry = pL1Entry; p->dirtyMask = l1Dirty;
    }
    memset(&l1Hash, 0, sizeof(l1Hash));
  }
  for(k=0; k<(int)pL1->nItems; k++){
    totalCount += PROLLY_GET_U64(pCnt + (size_t)k * 8);
  }
  prollyNodeKey(pL1, (int)pL1->nItems - 1, &pLastKey, &nLastKey);
  return addToLevel(ch, 2, pLastKey, nLastKey, l1Hash.data, PROLLY_HASH_SIZE,
                    0, totalCount);
}

int prollyChunkerAbortPatchedL1(
  ProllyChunker *ch, const ProllyNode *pL1, u8 *pL1Data, int nDone
){
  const u8 *pCnt = pL1Data
      ? (pL1Data + (pL1->pSubtreeCounts - pL1->pData)) : pL1->pSubtreeCounts;
  int k, rc = SQLITE_OK;
  if( pL1Data && ch->nLeaf ){
    rc = resolveLeaves(ch);
  }
  for(k=0; rc==SQLITE_OK && k<nDone; k++){
    const u8 *pK, *pV;
    int nK, nV;
    prollyNodeKey(pL1, k, &pK, &nK);
    prollyNodeValue(pL1, k, &pV, &nV);
    if( pL1Data ) pV = pL1Data + (pV - pL1->pData);
    rc = addToLevel(ch, 1, pK, nK, pV, PROLLY_HASH_SIZE, 0,
                    PROLLY_GET_U64(pCnt + (size_t)k * 8));
  }
  sqlite3_free(pL1Data);
  return rc;
}

static int addLeafRunFixedZeroVal(
  ProllyChunker *pCh, const ProllyNode *pLeaf, int j, int runEnd
){
  const u8 *pKeyData = pLeaf->pKeyData;
  int nK = (int)pLeaf->fixedKeyLen;
  i64 thisSize = (i64)nK + 8;
  int rc;

#if defined(__GNUC__) || defined(__clang__)
  prollyChunkerEnsureWeibull();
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
      hitBoundary = prollyScanFixedZeroValBoundary(pKeyData, nK, k, runEnd,
                                                   nCurBytes, &k);
    }

    {
      int end = hitBoundary ? k + 1 : k;
      if( end > j ){
        int nRun = end - j;
        rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, end);
        if( rc != SQLITE_OK ) return rc;
        pLevel->nItems += nRun;
        pLevel->nBytes += (i64)nRun * thisSize;
        pLevel->subtreeCount += (u64)nRun;
      }
      j = end;
      if( hitBoundary ){
        rc = flushLevel(pCh, 0);
        if( rc == SQLITE_OK && j < runEnd ){
          rc = prollyChunkerSkipLeafShrinkRun(pLevel, pLeaf, &j, runEnd);
        }
        if( rc != SQLITE_OK ) return rc;
      }
    }
  }
  return SQLITE_OK;
}

static int addLeafRunVarZeroVal(
  ProllyChunker *pCh, const ProllyNode *pLeaf, int j, int runEnd
){
  const u8 *pKeyOff = pLeaf->pKeyOff;
  const u8 *pKeyData = pLeaf->pKeyData;
  int rc;

#if defined(__GNUC__) || defined(__clang__)
  prollyChunkerEnsureWeibull();
#endif

  while( j < runEnd ){
    ProllyChunkerLevel *pLevel = &pCh->aLevel[0];
    int nCurItems = pLevel->nItems;
    i64 nCurBytes = pLevel->nBytes;
    u32 srcK0 = prollyNodeOffset(pKeyOff, j), prevK = srcK0;
    int k = j, hitBoundary = 0;

    if( nCurItems == 0 ){
      u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
      nCurItems = 1;
      nCurBytes += (i64)(nextK - prevK) + 8;
      prevK = nextK;
      k++;
    }
    while( k < runEnd ){
      u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
      i64 thisSize = (i64)(nextK - prevK) + 8;
      if( nCurBytes + thisSize >= PROLLY_CHUNK_MIN ) break;
      nCurItems++;
      nCurBytes += thisSize;
      prevK = nextK;
      k++;
    }
    if( k < runEnd ){
      hitBoundary = prollyScanVarZeroValBoundary(pKeyOff, pKeyData, k, runEnd,
                                                 nCurBytes, &prevK, &k);
    }
    {
      int end = hitBoundary ? k + 1 : k;
      if( end > j ){
        int nRun = end - j;
        rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, end);
        if( rc != SQLITE_OK ) return rc;
        pLevel->nItems += nRun;
        pLevel->nBytes += (i64)(prevK - srcK0) + (i64)nRun * 8;
        pLevel->subtreeCount += (u64)nRun;
      }
      j = end;
      if( hitBoundary ){
        rc = flushLevel(pCh, 0);
        if( rc == SQLITE_OK && j < runEnd ){
          rc = prollyChunkerSkipLeafShrinkRun(pLevel, pLeaf, &j, runEnd);
        }
        if( rc != SQLITE_OK ) return rc;
      }
    }
  }
  return SQLITE_OK;
}

int prollyChunkerAddLeafRun(
  ProllyChunker *pCh, const ProllyNode *pLeaf, int j, int runEnd
){
  const u8 *pKeyOff = pLeaf->pKeyOff, *pValOff = pLeaf->pValOff;
  const u8 *pKeyData = pLeaf->pKeyData, *pValData = pLeaf->pValData;
  int rc;

  if( pCh->nLevels==0 ){
    u32 k0 = prollyNodeOffset(pKeyOff, j);
    u32 k1 = prollyNodeOffset(pKeyOff, j + 1);
    u32 v0 = prollyNodeOffset(pValOff, j);
    u32 v1 = prollyNodeOffset(pValOff, j + 1);
    rc = prollyChunkerAdd(pCh, pKeyData + k0, (int)(k1 - k0),
                          pValData + v0, (int)(v1 - v0));
    if( rc!=SQLITE_OK ) return rc;
    j++;
  }
  if( j<runEnd ){
    rc = prollyChunkerSkipLeafShrinkRun(&pCh->aLevel[0], pLeaf, &j, runEnd);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( j>=runEnd ) return SQLITE_OK;
  if( prollyNodeOffset(pValOff, pLeaf->nItems)==0 ){
    return pLeaf->fixedKeyLen>0
         ? addLeafRunFixedZeroVal(pCh, pLeaf, j, runEnd)
         : addLeafRunVarZeroVal(pCh, pLeaf, j, runEnd);
  }
#if defined(__GNUC__) || defined(__clang__)
  prollyChunkerEnsureWeibull();
#endif
  while( j<runEnd ){
    ProllyChunkerLevel *pLevel = &pCh->aLevel[0];
    int nCurItems = pLevel->nItems, k, hitBoundary = 0;
    i64 nCurBytes = pLevel->nBytes;
    u32 srcK0 = prollyNodeOffset(pKeyOff, j), prevK = srcK0;
    u32 srcV0 = prollyNodeOffset(pValOff, j), prevV = srcV0;
#if defined(__GNUC__) || defined(__clang__)
    int hasPrevW = 0;
    double prevW = 0.0;
#endif
    for(k=j; k<runEnd; k++){
      u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
      u32 nextV = prollyNodeOffset(pValOff, k + 1);
      int nK = (int)(nextK - prevK), nV = (int)(nextV - prevV);
      i64 thisSize = (i64)nK + (i64)nV + 8;
      nCurItems++;
      nCurBytes += thisSize;
      if( nCurItems>1 && nCurBytes>=PROLLY_CHUNK_MIN ){
        if( nCurBytes>=PROLLY_CHUNK_MAX ){
          prevK = nextK; prevV = nextV;
          hitBoundary = 1;
          break;
        }
#if defined(__GNUC__) || defined(__clang__)
        {
          double startW = hasPrevW ? prevW : prollyWeibullTable[nCurBytes - thisSize];
          double endW = prollyWeibullTable[nCurBytes];
          u32 h = prollyXXH32Inline(pKeyData + prevK, nK, 0);
          if( prollyChunkerWeibullStep(startW, endW, h) ){
            prevK = nextK; prevV = nextV;
            hitBoundary = 1;
            break;
          }
          prevW = endW;
          hasPrevW = 1;
        }
#else
        if( prollyWeibullCheck(nCurBytes, thisSize,
                               prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
          prevK = nextK; prevV = nextV;
          hitBoundary = 1;
          break;
        }
#endif
      }
      prevK = nextK;
      prevV = nextV;
    }
    {
      int end = hitBoundary ? k + 1 : k;
      if( end>j ){
        int nRun = end - j;
        rc = prollyNodeBuilderAddRun(&pLevel->builder, pLeaf, j, end);
        if( rc!=SQLITE_OK ) return rc;
        pLevel->nItems += nRun;
        pLevel->nBytes += (i64)(prevK - srcK0) + (i64)(prevV - srcV0)
                        + (i64)nRun * 8;
        pLevel->subtreeCount += (u64)nRun;
      }
      j = end;
      if( hitBoundary ){
        rc = flushLevel(pCh, 0);
        if( rc==SQLITE_OK && j<runEnd ){
          rc = prollyChunkerSkipLeafShrinkRun(pLevel, pLeaf, &j, runEnd);
        }
        if( rc!=SQLITE_OK ) return rc;
      }
    }
  }
  return SQLITE_OK;
}

void prollyChunkerFree(ProllyChunker *ch){
  int i;
  chunkStoreAbortReservedBatch(&ch->leafBatch);
  freePendingLeaves(ch);
  sqlite3_free(ch->aLeaf); ch->aLeaf = 0; ch->nLeafAlloc = 0;
  freePendingL1s(ch);
  sqlite3_free(ch->aL1); ch->aL1 = 0; ch->nL1Alloc = 0;
  sqlite3_free(ch->pCVPool); ch->pCVPool = 0;
  for(i = 0; i < ch->nLevels; i++){
    prollyNodeBuilderFree(&ch->aLevel[i].builder);
    sqlite3_free(ch->aLevel[i].aWire);
    ch->aLevel[i].aWire = 0; ch->aLevel[i].nWire = 0; ch->aLevel[i].nWireAlloc = 0;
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
  return (i64)prollyNodeOffset(pNode->pKeyOff, n)
       + (i64)prollyNodeOffset(pNode->pValOff, n)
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

static SQLITE_INLINE int checkLeafEditItem(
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
      nBytes = (i64)prollyNodeOffset(pLeaf->pKeyOff, firstEdit)
             + (i64)prollyNodeOffset(pLeaf->pValOff, firstEdit)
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
    if( delIdx<0 && insIdx>=0 && insIdx<nItems && insRes!=0 ){
      int res = prollyLeafInsertKeepsShapeFast(pLeaf, insIdx, pInsKey,
                                               nInsKey, nInsVal,
                                               requireFinalBoundary);
#ifdef SQLITE_DEBUG
      assert( res == leafEditKeepsChunkShapeScan(pLeaf, delIdx, insIdx,
                                                 insRes, pInsKey, nInsKey,
                                                 nInsVal,
                                                 requireFinalBoundary) );
#endif
      return res;
    }
    {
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
    int oldV = (int)(prollyNodeOffset(pLeaf->pValOff, idx + 1)
                   - prollyNodeOffset(pLeaf->pValOff, idx));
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
        nV = (int)(prollyNodeOffset(pLeaf->pValOff, lastIdx + 1)
                 - prollyNodeOffset(pLeaf->pValOff, lastIdx));
      }
      return chunkBoundary(nItems, oldTotal + totalDelta,
                           PROLLY_NODE_ENTRY_BYTES(0, nK, nV),
                           pK, nK, 0) != 0;
    }
  }

  {
    int fixedK = (int)pLeaf->fixedKeyLen;
    u32 prevK = fixedK ? (u32)firstDiff * (u32)fixedK
                       : prollyNodeOffset(pLeaf->pKeyOff, firstDiff);
    u32 prevV = prollyNodeOffset(pLeaf->pValOff, firstDiff);
#if defined(__GNUC__) || defined(__clang__)
    int hasPrevW = 0;
    double prevW = 0.0;
    prollyChunkerEnsureWeibull();
#endif
    nBytes = (i64)prevK + (i64)prevV + (i64)firstDiff * 8;
    e = 0;
    while( e<nEdits && aIdx[e]<firstDiff ) e++;
    for(i=firstDiff; i<nItems; i++){
      u32 nextK = fixedK ? (prevK + (u32)fixedK)
                         : prollyNodeOffset(pLeaf->pKeyOff, i + 1);
      u32 nextV = prollyNodeOffset(pLeaf->pValOff, i + 1);
      int nK = fixedK ? fixedK : (int)(nextK - prevK);
      int oldV = (int)(nextV - prevV);
      int nV = (e<nEdits && aIdx[e]==i) ? aNewValLen[e++] : oldV;
      i64 thisSize = (i64)nK + (i64)nV + 8;
      nBytes += thisSize;
      if( i<nItems - 1 ){
        i64 oldCum = (i64)nextK + (i64)nextV + (i64)(i + 1) * 8;
        if( i==0 || nBytes<PROLLY_CHUNK_MIN
         || (nBytes<=oldCum && nV<=oldV && oldCum<=8192) ){
#if defined(__GNUC__) || defined(__clang__)
          hasPrevW = 0;
#endif
        }else if( nBytes>=PROLLY_CHUNK_MAX ){
          return 0;
        }else{
#if defined(__GNUC__) || defined(__clang__)
          double startW = hasPrevW ? prevW : prollyWeibullTable[nBytes - thisSize];
          double endW = prollyWeibullTable[nBytes];
          if( prollyChunkerWeibullStep(startW, endW,
                prollyXXH32Inline(pLeaf->pKeyData + prevK, nK, 0)) ){
            return 0;
          }
          prevW = endW;
          hasPrevW = 1;
#else
          if( chunkBoundary(i + 1, nBytes, thisSize,
                            pLeaf->pKeyData + prevK, nK, 0) ){
            return 0;
          }
#endif
        }
      }else if( requireFinalBoundary ){
        if( nItems<=1 || nBytes<PROLLY_CHUNK_MIN ) return 0;
        if( nBytes<PROLLY_CHUNK_MAX ){
#if defined(__GNUC__) || defined(__clang__)
          double startW = hasPrevW ? prevW : prollyWeibullTable[nBytes - thisSize];
          double endW = prollyWeibullTable[nBytes];
          if( !prollyChunkerWeibullStep(startW, endW,
                 prollyXXH32Inline(pLeaf->pKeyData + prevK, nK, 0)) ){
            return 0;
          }
#else
          if( !chunkBoundary(nItems, nBytes, thisSize,
                             pLeaf->pKeyData + prevK, nK, 0) ){
            return 0;
          }
#endif
        }
      }
      prevK = nextK;
      prevV = nextV;
    }
  }
  return 1;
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
  int nData = 0, nItems = pSt->nItems, rc;
  ProllyLocalLeafOut *pSlot;
  const u8 *pKeyOff;
  const u8 *pKeyData;
  u32 k0, k1;
  if( nItems <= 0 ) return SQLITE_OK;
  if( pSt->pOut->nOut >= PROLLY_LOCAL_OUT_MAX ) return SQLITE_NOTFOUND;
  rc = prollyNodeBuilderFinish(&pSt->b, &pData, &nData);
  if( rc != SQLITE_OK ) return rc;
  pKeyOff = pData + 8;
  pKeyData = pData + 8 + (nItems + 1) * 8;
  k0 = prollyNodeOffset(pKeyOff, nItems - 1);
  k1 = prollyNodeOffset(pKeyOff, nItems);
  pSlot = &pSt->pOut->aOut[pSt->pOut->nOut++];
  pSlot->pData = pData; pSlot->nData = nData; pSlot->nItems = (u64)nItems;
  pSlot->pLastKey = pKeyData + k0; pSlot->nLastKey = (int)(k1 - k0);
  memset(&pSlot->hash, 0, sizeof(ProllyHash));
  prollyNodeBuilderReset(&pSt->b);
  pSt->nItems = 0; pSt->nBytes = 0;
  return SQLITE_OK;
}

static int localStreamAddItem(
  LocalLeafStream *pSt, const u8 *pKey, int nKey, const u8 *pVal, int nVal
){
  i64 thisSize = PROLLY_NODE_ENTRY_BYTES(0, nKey, nVal);
  int rc = prollyNodeBuilderAdd(&pSt->b, pKey, nKey, pVal, nVal);
  if( rc != SQLITE_OK ) return rc;
  pSt->nItems++; pSt->nBytes += thisSize;
  if( chunkBoundary(pSt->nItems, pSt->nBytes, thisSize, pKey, nKey, 0) ){
    return localStreamFlush(pSt);
  }
  return SQLITE_OK;
}

static int localStreamAddLeaf(LocalLeafStream *pSt, const ProllyNode *pLeaf){
  const u8 *pKeyOff = pLeaf->pKeyOff, *pValOff = pLeaf->pValOff;
  const u8 *pKeyData = pLeaf->pKeyData, *pValData = pLeaf->pValData;
  int nItems = (int)pLeaf->nItems, j = 0, rc;
#if defined(__GNUC__) || defined(__clang__)
  prollyChunkerEnsureWeibull();
#endif
  while( j < nItems ){
    int nCurItems = pSt->nItems, k, hitBoundary = 0;
    i64 nCurBytes = pSt->nBytes;
    u32 srcK0 = prollyNodeOffset(pKeyOff, j), prevK = srcK0;
    u32 srcV0 = prollyNodeOffset(pValOff, j), prevV = srcV0;
#if defined(__GNUC__) || defined(__clang__)
    int hasPrevW = 0; double prevW = 0.0;
#endif
    for(k = j; k < nItems; k++){
      u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
      u32 nextV = prollyNodeOffset(pValOff, k + 1);
      int nK = (int)(nextK - prevK), nV = (int)(nextV - prevV);
      i64 thisSize = (i64)nK + (i64)nV + 8;
      nCurItems++; nCurBytes += thisSize;
      if( nCurItems > 1 && nCurBytes >= PROLLY_CHUNK_MIN ){
        if( nCurBytes >= PROLLY_CHUNK_MAX ){ hitBoundary = 1; break; }
#if defined(__GNUC__) || defined(__clang__)
        {
          double startW = hasPrevW ? prevW : prollyWeibullTable[nCurBytes - thisSize];
          double endW = prollyWeibullTable[nCurBytes];
          if( prollyChunkerWeibullStep(startW, endW, prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
            hitBoundary = 1; break;
          }
          prevW = endW; hasPrevW = 1;
        }
#else
        if( prollyWeibullCheck(nCurBytes, thisSize, prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
          hitBoundary = 1; break;
        }
#endif
      }
      prevK = nextK; prevV = nextV;
    }
    if( k > j ){
      rc = prollyNodeBuilderAddRun(&pSt->b, pLeaf, j, k);
      if( rc != SQLITE_OK ) return rc;
      pSt->nItems += (k - j);
      pSt->nBytes += (i64)(prevK - srcK0) + (i64)(prevV - srcV0) + (i64)(k - j) * 8;
    }
    if( hitBoundary ){
      u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
      u32 nextV = prollyNodeOffset(pValOff, k + 1);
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

  nBytes = (i64)prollyNodeOffset(pParent->pKeyOff, pPlan->s0)
         + (i64)prollyNodeOffset(pParent->pValOff, pPlan->s0)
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
  int nP = (int)pParent->nItems, nItems0 = (int)pLeaf0->nItems;
  int firstEdit = nItems0, s, i, rc = SQLITE_OK;

  memset(pOut, 0, sizeof(*pOut));
  pOut->s0 = slot; pOut->s1 = slot;
  if( !pCache || pParent->level != 1 || nP < 2
   || !prollyNodeHasSubtreeCounts(pParent) || slot < 0 || slot >= nP
   || pLeaf0->level != 0 || pLeaf0->nDataPhys != pLeaf0->nData
   || pLeaf0->nValuePrefix != 0 ){
    return SQLITE_NOTFOUND;
  }
  memset(&st, 0, sizeof(st));
  prollyNodeBuilderInit(&st.b, 0, flags);
  st.pOut = pOut;
  if( pEdit->delIdx >= 0 && pEdit->delIdx < firstEdit ) firstEdit = pEdit->delIdx;
  if( pEdit->insIdx >= 0 && pEdit->insIdx < firstEdit ) firstEdit = pEdit->insIdx;
  if( firstEdit >= nItems0 && nItems0 > 0 ) firstEdit = nItems0 - 1;
  if( firstEdit > 0 ){
    i64 nPre = (i64)prollyNodeOffset(pLeaf0->pKeyOff, firstEdit)
             + (i64)prollyNodeOffset(pLeaf0->pValOff, firstEdit)
             + (i64)firstEdit * 8;
    if( firstEdit == 1 || nPre < PROLLY_CHUNK_MAX ){
      rc = prollyNodeBuilderAddRun(&st.b, pLeaf0, 0, firstEdit);
      if( rc != SQLITE_OK ) goto plan_fail;
      st.nItems = firstEdit; st.nBytes = nPre;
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
      if( !isRightmostParent ){ rc = SQLITE_NOTFOUND; goto plan_fail; }
      rc = localStreamFlush(&st);
      if( rc != SQLITE_OK ) goto plan_fail;
      break;
    }
    if( s - slot + 1 >= PROLLY_LOCAL_WIN_MAX ){ rc = SQLITE_NOTFOUND; goto plan_fail; }
    s++;
    {
      ProllyHash childHash;
      ProllyCacheEntry *pNextEntry = 0;
      prollyNodeChildHash(pParent, s, &childHash);
      rc = prollyLoadNode(pStore, pCache, &childHash, &pNextEntry);
      if( rc != SQLITE_OK ) goto plan_fail;
      if( pNextEntry->node.level != 0 || pNextEntry->node.nDataPhys != pNextEntry->node.nData
       || pNextEntry->node.nValuePrefix != 0 ){
        prollyCacheRelease(pCache, pNextEntry);
        rc = SQLITE_NOTFOUND; goto plan_fail;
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

#define CHUNKER_LOCAL_CV_POOL 96

int prollyChunkerCommitLocalRechunk(
  ChunkStore *pStore, ProllyCache *pCache, u8 flags,
  const ProllyNode *pParent, ProllyLocalRechunk *pPlan,
  int extraSlot, const ProllyHash *pExtraHash, int extraCountDelta,
  ProllyHash *pOutParentHash
){
  u8 aCVPool[CHUNKER_LOCAL_CV_POOL * 32];
  const u8 *apData[PROLLY_LOCAL_OUT_MAX];
  int anData[PROLLY_LOCAL_OUT_MAX], anCV[PROLLY_LOCAL_OUT_MAX];
  ProllyHash aHash[PROLLY_LOCAL_OUT_MAX];
  u8 *apCV[PROLLY_LOCAL_OUT_MAX];
  ProllyNodeBuilder bParent;
  u8 *pParentData = 0;
  int nParentData = 0, nOut = pPlan->nOut, nP = (int)pParent->nItems;
  int poolUsed = 0, i, k, rc = SQLITE_OK;

  if( nOut > 0 ){
    for(k = 0; k < nOut; k++){
      int nChunks = (pPlan->aOut[k].nData + 1023) >> 10;
      apData[k] = pPlan->aOut[k].pData; anData[k] = pPlan->aOut[k].nData; anCV[k] = 0;
      if( pCache && nChunks >= 2 && nChunks <= PROLLY_HASH_MAX_CVS
       && poolUsed + nChunks <= CHUNKER_LOCAL_CV_POOL ){
        apCV[k] = &aCVPool[poolUsed * 32]; poolUsed += nChunks;
      }else{
        apCV[k] = 0;
      }
    }
    prollyHashComputeManyWithCVs(apData, anData, nOut, aHash,
                                 pCache ? apCV : 0, PROLLY_HASH_MAX_CVS, anCV);
    for(k = 0; k < nOut; k++) pPlan->aOut[k].hash = aHash[k];
  }
  prollyNodeBuilderInit(&bParent, 1, flags);
  for(i = 0; rc == SQLITE_OK && i < nP; i++){
    if( i == pPlan->s0 ){
      for(k = 0; rc == SQLITE_OK && k < nOut; k++){
        rc = prollyNodeBuilderAddWithCount(&bParent,
                 pPlan->aOut[k].pLastKey, pPlan->aOut[k].nLastKey,
                 pPlan->aOut[k].hash.data, PROLLY_HASH_SIZE, pPlan->aOut[k].nItems);
      }
      i = pPlan->s1;
    }else if( i == extraSlot ){
      const u8 *pK;
      int nK;
      u64 cnt = prollyNodeChildSubtreeCount(pParent, i);
      if( extraCountDelta < 0 && cnt < (u64)(-extraCountDelta) ){
        rc = SQLITE_CORRUPT;
      }else{
        u64 newCnt = extraCountDelta < 0 ? cnt - (u64)(-extraCountDelta)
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
  if( rc == SQLITE_OK ) rc = prollyNodeBuilderFinish(&bParent, &pParentData, &nParentData);
  prollyNodeBuilderFree(&bParent);
  if( rc != SQLITE_OK ){ sqlite3_free(pParentData); prollyLocalRechunkFree(pPlan); return rc; }
  for(k = 0; k < nOut && rc == SQLITE_OK; k++){
    rc = prollyChunkerStageAndCacheNodeWithCVs(pStore, pCache, &pPlan->aOut[k].hash, 0,
                                  apCV[k], anCV[k], pPlan->aOut[k].pData, pPlan->aOut[k].nData);
    pPlan->aOut[k].pData = 0;
  }
  prollyLocalRechunkFree(pPlan);
  if( rc != SQLITE_OK ){ sqlite3_free(pParentData); return rc; }
  return prollyChunkerWriteNodeEx(pStore, pCache, 0, 0, 0,
                                  pParentData, nParentData, pOutParentHash);
}

static void serializeEntriesInto(
  const ProllyMutMapEntry *aE, int nItems, u8 leafFlags,
  int nKeyBytes, u8 *pBuf
){
  int nOff = (nItems + 1) * 4, k;
  u8 *pKOff = pBuf + 8, *pVOff = pKOff + nOff;
  u8 *pK = pVOff + nOff, *pV = pK + nKeyBytes;
  u32 kOff = 0, vOff = 0;
  PROLLY_PUT_U32(pBuf, PROLLY_NODE_MAGIC);
  pBuf[4] = 0; PROLLY_PUT_U16(pBuf + 5, (u16)nItems); pBuf[7] = leafFlags;
  PROLLY_PUT_U32(pKOff, 0); PROLLY_PUT_U32(pVOff, 0);
  if( leafFlags & PROLLY_NODE_INTKEY ){
    for(k=0; k<nItems; k++){
      int nV = aE[k].nVal;
      memcpy(pK, aE[k].pKey, 8); pK += 8; kOff += 8;
      PROLLY_PUT_U32(pKOff + (k + 1) * 4, kOff);
      if( nV>0 ){ memcpy(pV, aE[k].pVal, (size_t)nV); pV += nV; vOff += (u32)nV; }
      PROLLY_PUT_U32(pVOff + (k + 1) * 4, vOff);
    }
  }else{
    for(k=0; k<nItems; k++){
      int nK = aE[k].nKey, nV = aE[k].nVal;
      if( nK>0 ){ memcpy(pK, aE[k].pKey, (size_t)nK); pK += nK; kOff += (u32)nK; }
      PROLLY_PUT_U32(pKOff + (k + 1) * 4, kOff);
      if( nV>0 ){ memcpy(pV, aE[k].pVal, (size_t)nV); pV += nV; vOff += (u32)nV; }
      PROLLY_PUT_U32(pVOff + (k + 1) * 4, vOff);
    }
  }
}

int prollyChunkerBuildFromEditsDirect(
  ChunkStore *pStore, ProllyCache *pCache, u8 flags,
  ProllyMutMap *pEdits, ProllyHash *pOutRoot
){
  ProllyChunker ch;
  const ProllyMutMapEntry *aE = pEdits->aEntries;
  int nE = pEdits->nEntries, i0 = 0, rc = SQLITE_OK;
  int bDirect = (pStore->isMemory || !pCache);
  u8 leafFlags = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  prollyChunkerInitWithCache(&ch, pStore, pCache, flags);
#if defined(__GNUC__) || defined(__clang__)
  prollyChunkerEnsureWeibull();
#endif
  while( i0<nE && rc==SQLITE_OK ){
    int i = i0, nItems = 0, bFallback;
    i64 nKeyBytes = 0, nValBytes = 0, nTotal;
    bFallback = prollyScanEditsDirectChunk(pEdits, i0, &i, &nItems,
                                           &nKeyBytes, &nValBytes);
    nTotal = 8 + (i64)(nItems + 1) * 8 + nKeyBytes + nValBytes;
    if( bFallback || nItems<=0 || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
      for(; i0<nE && rc==SQLITE_OK; i0++){
        const ProllyMutMapEntry *e = &aE[i0];
        prollyStatAdd(pEdits->pStats, nPendingMerge, 1);
        if( e->op==PROLLY_EDIT_INSERT ){
          rc = prollyChunkerAddZeroTail(&ch, e->pKey, e->nKey,
                                        e->pVal, e->nVal, e->nZeroTail);
        }
      }
      break;
    }
    prollyStatAdd(pEdits->pStats, nPendingMerge, (u64)nItems);
    if( i0==0 && i==nE ){
      u8 *pBuf = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
      if( !pBuf ){ rc = SQLITE_NOMEM; break; }
      serializeEntriesInto(aE, nItems, leafFlags, (int)nKeyBytes, pBuf);
      memset(pBuf + nTotal, 0, PROLLY_NODE_BUFFER_SLOP);
      rc = prollyChunkerWriteNodeEx(pStore, pCache, 0, 0, 0, pBuf, (int)nTotal, pOutRoot);
      prollyChunkerFree(&ch);
      return rc;
    }
    if( bDirect ){
      ChunkWriteSlot slot;
      rc = prollyChunkerReserveLeafSlot(&ch, (int)nTotal, &slot);
      if( rc==SQLITE_OK ){
        serializeEntriesInto(&aE[i0], nItems, leafFlags, (int)nKeyBytes, slot.pPayload);
        rc = prollyChunkerAddDirectLeaf(&ch, aE[i - 1].pKey, aE[i - 1].nKey,
                                       &slot, (u64)nItems, 0, 0, 0);
      }
    }else{
      u8 *pBuf = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
      if( !pBuf ){ rc = SQLITE_NOMEM; break; }
      serializeEntriesInto(&aE[i0], nItems, leafFlags, (int)nKeyBytes, pBuf);
      memset(pBuf + nTotal, 0, PROLLY_NODE_BUFFER_SLOP);
      rc = prollyChunkerAddLeafNode(&ch, aE[i - 1].pKey, aE[i - 1].nKey,
                                    pBuf, (int)nTotal, (u64)nItems, 0, 0, 0);
    }
    i0 = i;
  }
  if( rc==SQLITE_OK ) rc = prollyChunkerFinish(&ch);
  if( rc==SQLITE_OK ) prollyChunkerGetRoot(&ch, pOutRoot);
  prollyChunkerFree(&ch);
  return rc;
}

#endif
