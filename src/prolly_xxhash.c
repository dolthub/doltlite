
#ifdef DOLTLITE_PROLLY

#include "prolly_xxhash.h"
#include "prolly_chunker.h"
#include "prolly_mutmap.h"
#include "prolly_mutate.h"

u32 prollyXXH32(const u8 *p, int n, u32 seed){
  u32 h32;

  if( n <= 0 ){
    h32 = seed + PROLLY_XXH_PRIME32_5;
    h32 += (u32)n;
  } else {
    const u8 *end = p + n;

    if( end - p >= 16 ){
      const u8 *limit = end - 16;
      u32 v1 = seed + PROLLY_XXH_PRIME32_1 + PROLLY_XXH_PRIME32_2;
      u32 v2 = seed + PROLLY_XXH_PRIME32_2;
      u32 v3 = seed + 0;
      u32 v4 = seed - PROLLY_XXH_PRIME32_1;

      do {
        v1 = prollyXxhRound(v1, PROLLY_GET_U32(p)); p += 4;
        v2 = prollyXxhRound(v2, PROLLY_GET_U32(p)); p += 4;
        v3 = prollyXxhRound(v3, PROLLY_GET_U32(p)); p += 4;
        v4 = prollyXxhRound(v4, PROLLY_GET_U32(p)); p += 4;
      } while( p <= limit );

      h32 = prollyXxhRotl32(v1, 1)  + prollyXxhRotl32(v2, 7)
          + prollyXxhRotl32(v3, 12) + prollyXxhRotl32(v4, 18);
    } else {
      h32 = seed + PROLLY_XXH_PRIME32_5;
    }

    h32 += (u32)n;

    while( end - p >= 4 ){
      h32 += PROLLY_GET_U32(p) * PROLLY_XXH_PRIME32_3;
      h32 = prollyXxhRotl32(h32, 17) * PROLLY_XXH_PRIME32_4;
      p += 4;
    }

    while( p < end ){
      h32 += (u32)(*p) * PROLLY_XXH_PRIME32_5;
      h32 = prollyXxhRotl32(h32, 11) * PROLLY_XXH_PRIME32_1;
      p++;
    }
  }

  return prollyXxhAvalanche(h32);
}

#if PROLLY_HAS_SIMD_XXH32
static void scanXXH32x4Straddle16(
  const u8 *p0, int n0, const u8 *p1, int n1,
  const u8 *p2, int n2, const u8 *p3, int n3,
  u32 aOut[4]
){
  prollyXXH32x4Straddle16(p0, n0, p1, n1, p2, n2, p3, n3, 0, aOut);
}
#endif

int prollyScanFixedZeroValBoundary(
  const u8 *pKeyData, int nK, int k, int runEnd, i64 nCurBytes,
  int *pOutK
){
  i64 thisSize = (i64)nK + 8;
  const u8 *pKey = pKeyData + (size_t)k * (size_t)nK;
#if defined(__GNUC__) || defined(__clang__)
  double prevW = (nCurBytes <= PROLLY_WEIBULL_MAX)
               ? prollyWeibullTable[nCurBytes] : 1.0;
#if PROLLY_HAS_SIMD_XXH32
  {
    i64 step4 = thisSize * 4;
    while( k + 4 <= runEnd && nCurBytes + step4 < PROLLY_CHUNK_MAX ){
      u32 aH[4];
      double endW;
      prollyXXH32x4SameLen(pKey, pKey + nK, pKey + nK * 2, pKey + nK * 3,
                           nK, 0, aH);
      endW = prollyWeibullTable[nCurBytes + step4];
      if( __builtin_expect(
            prollyChunkerWeibullSkip4(prevW, endW, prollyXXH32Min4(aH)), 1) ){
        k += 4; pKey += nK * 4; nCurBytes += step4;
        prevW = endW;
        continue;
      }
      {
        int m;
        for(m = 0; m < 4; m++, k++, pKey += nK){
          double wM;
          nCurBytes += thisSize;
          wM = prollyWeibullTable[nCurBytes];
          if( prollyChunkerWeibullStep(prevW, wM, aH[m]) ){
            *pOutK = k;
            return 1;
          }
          prevW = wM;
        }
      }
    }
  }
#endif
  for(; k < runEnd; k++, pKey += nK){
    double endW;
    nCurBytes += thisSize;
    if( nCurBytes >= PROLLY_CHUNK_MAX ){ *pOutK = k; return 1; }
    endW = prollyWeibullTable[nCurBytes];
    if( prollyChunkerWeibullStep(prevW, endW, prollyXXH32Inline(pKey, nK, 0)) ){
      *pOutK = k;
      return 1;
    }
    prevW = endW;
  }
#else
  for(; k < runEnd; k++, pKey += nK){
    nCurBytes += thisSize;
    if( nCurBytes >= PROLLY_CHUNK_MAX
     || prollyWeibullCheck(nCurBytes, thisSize,
                           prollyXXH32Inline(pKey, nK, 0)) ){
      *pOutK = k;
      return 1;
    }
  }
#endif
  *pOutK = k;
  return 0;
}

int prollyScanVarZeroValBoundary(
  const u8 *pKeyOff, const u8 *pKeyData, int k, int runEnd,
  i64 nCurBytes, u32 *pPrevK, int *pOutK
){
  u32 prevK = *pPrevK;
#if defined(__GNUC__) || defined(__clang__)
  double prevW = (nCurBytes <= PROLLY_WEIBULL_MAX)
               ? prollyWeibullTable[nCurBytes] : 1.0;
#if PROLLY_HAS_SIMD_XXH32
  while( k + 4 <= runEnd ){
    u32 o1 = prollyNodeOffset(pKeyOff, k + 1);
    u32 o2 = prollyNodeOffset(pKeyOff, k + 2);
    u32 o3 = prollyNodeOffset(pKeyOff, k + 3);
    u32 o4 = prollyNodeOffset(pKeyOff, k + 4);
    int n0 = (int)(o1 - prevK), n1 = (int)(o2 - o1);
    int n2 = (int)(o3 - o2), n3 = (int)(o4 - o3);
    i64 step4 = (i64)(o4 - prevK) + 32;
    u32 aH[4];
    double endW;
    if( nCurBytes + step4 >= PROLLY_CHUNK_MAX ) break;
    if( n0==n1 && n0==n2 && n0==n3 && n0>0 ){
      prollyXXH32x4SameLen(pKeyData + prevK, pKeyData + o1,
                           pKeyData + o2, pKeyData + o3, n0, 0, aH);
    }else if( n0>=16 && n1>=16 && n2>=16 && n3>=16 ){
      if( (n0>>4)==(n1>>4) && (n0>>4)==(n2>>4) && (n0>>4)==(n3>>4) ){
        prollyXXH32x4Mixed16(pKeyData + prevK, n0, pKeyData + o1, n1,
                             pKeyData + o2, n2, pKeyData + o3, n3, 0, aH);
      }else{
        scanXXH32x4Straddle16(pKeyData + prevK, n0, pKeyData + o1, n1,
                              pKeyData + o2, n2, pKeyData + o3, n3, aH);
      }
    }else{
      aH[0] = prollyXXH32Inline(pKeyData + prevK, n0, 0);
      aH[1] = prollyXXH32Inline(pKeyData + o1, n1, 0);
      aH[2] = prollyXXH32Inline(pKeyData + o2, n2, 0);
      aH[3] = prollyXXH32Inline(pKeyData + o3, n3, 0);
    }
    endW = prollyWeibullTable[nCurBytes + step4];
    if( __builtin_expect(
          prollyChunkerWeibullSkip4(prevW, endW, prollyXXH32Min4(aH)), 1) ){
      k += 4; nCurBytes += step4; prevK = o4; prevW = endW;
      continue;
    }
    {
      u32 aO[4];
      int m;
      aO[0] = o1; aO[1] = o2; aO[2] = o3; aO[3] = o4;
      for(m = 0; m < 4; m++, k++){
        double wM;
        nCurBytes += (i64)(aO[m] - prevK) + 8;
        prevK = aO[m];
        wM = prollyWeibullTable[nCurBytes];
        if( prollyChunkerWeibullStep(prevW, wM, aH[m]) ){
          *pPrevK = prevK; *pOutK = k;
          return 1;
        }
        prevW = wM;
      }
    }
  }
#endif
  for(; k < runEnd; k++){
    u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
    int nK = (int)(nextK - prevK);
    double endW;
    u32 h;
    nCurBytes += (i64)nK + 8;
    if( nCurBytes >= PROLLY_CHUNK_MAX ){
      *pPrevK = nextK; *pOutK = k;
      return 1;
    }
    endW = prollyWeibullTable[nCurBytes];
    h = prollyXXH32Inline(pKeyData + prevK, nK, 0);
    prevK = nextK;
    if( prollyChunkerWeibullStep(prevW, endW, h) ){
      *pPrevK = prevK; *pOutK = k;
      return 1;
    }
    prevW = endW;
  }
#else
  for(; k < runEnd; k++){
    u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
    int nK = (int)(nextK - prevK);
    i64 thisSize = (i64)nK + 8;
    nCurBytes += thisSize;
    if( nCurBytes >= PROLLY_CHUNK_MAX
     || prollyWeibullCheck(nCurBytes, thisSize,
                           prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
      *pPrevK = nextK; *pOutK = k;
      return 1;
    }
    prevK = nextK;
  }
#endif
  *pPrevK = prevK;
  *pOutK = k;
  return 0;
}

/* Scan one chunk of direct sorted inserts starting at i0.
** Returns 1 if a fallback entry (DELETE or nZeroTail) was hit, 0 otherwise. */
int prollyScanEditsDirectChunk(
  const ProllyMutMap *pEdits, int i0, int *pOutEnd,
  int *pOutItems, i64 *pOutKeyBytes, i64 *pOutValBytes
){
  const ProllyMutMapEntry *aE = pEdits->aEntries;
  int nE = pEdits->nEntries;
  int i = i0, nItems = 0;
  i64 nKeyBytes = 0, nValBytes = 0, nBytes = 0;
#if defined(__GNUC__) || defined(__clang__)
  double prevW = 0.0;
#endif

  while( i < nE ){
    const ProllyMutMapEntry *e = &aE[i];
    i64 thisSize;
    if( e->op!=PROLLY_EDIT_INSERT || e->nZeroTail ) return 1;
    thisSize = (i64)e->nKey + (i64)e->nVal + 8;
    if( nItems >= 1 && nBytes + thisSize >= PROLLY_CHUNK_MIN ) break;
    nItems++; nKeyBytes += e->nKey; nValBytes += e->nVal;
    nBytes += thisSize; i++;
  }
#if defined(__GNUC__) || defined(__clang__)
  if( i < nE ){
    prevW = (nBytes <= PROLLY_WEIBULL_MAX) ? prollyWeibullTable[nBytes] : 1.0;
#if PROLLY_HAS_SIMD_XXH32
    while( i + 4 <= nE ){
      const ProllyMutMapEntry *e0 = &aE[i], *e1 = &aE[i + 1];
      const ProllyMutMapEntry *e2 = &aE[i + 2], *e3 = &aE[i + 3];
      i64 s0, s1, s2, s3, step4;
      u32 aH[4];
      double endW;
      if( e0->op!=PROLLY_EDIT_INSERT || e0->nZeroTail
       || e1->op!=PROLLY_EDIT_INSERT || e1->nZeroTail
       || e2->op!=PROLLY_EDIT_INSERT || e2->nZeroTail
       || e3->op!=PROLLY_EDIT_INSERT || e3->nZeroTail ){
        break;
      }
      s0 = (i64)e0->nKey + (i64)e0->nVal + 8;
      s1 = (i64)e1->nKey + (i64)e1->nVal + 8;
      s2 = (i64)e2->nKey + (i64)e2->nVal + 8;
      s3 = (i64)e3->nKey + (i64)e3->nVal + 8;
      step4 = s0 + s1 + s2 + s3;
      if( nBytes + step4 >= PROLLY_CHUNK_MAX ) break;
      if( e0->nKey==e1->nKey && e0->nKey==e2->nKey && e0->nKey==e3->nKey
       && e0->nKey>0 ){
        prollyXXH32x4SameLen(e0->pKey, e1->pKey, e2->pKey, e3->pKey,
                             e0->nKey, 0, aH);
      }else if( e0->nKey>=16 && e1->nKey>=16 && e2->nKey>=16 && e3->nKey>=16 ){
        if( (e0->nKey>>4)==(e1->nKey>>4) && (e0->nKey>>4)==(e2->nKey>>4)
         && (e0->nKey>>4)==(e3->nKey>>4) ){
          prollyXXH32x4Mixed16(e0->pKey, e0->nKey, e1->pKey, e1->nKey,
                               e2->pKey, e2->nKey, e3->pKey, e3->nKey, 0, aH);
        }else{
          scanXXH32x4Straddle16(e0->pKey, e0->nKey, e1->pKey, e1->nKey,
                                e2->pKey, e2->nKey, e3->pKey, e3->nKey, aH);
        }
      }else{
        aH[0] = prollyXXH32Inline(e0->pKey, e0->nKey, 0);
        aH[1] = prollyXXH32Inline(e1->pKey, e1->nKey, 0);
        aH[2] = prollyXXH32Inline(e2->pKey, e2->nKey, 0);
        aH[3] = prollyXXH32Inline(e3->pKey, e3->nKey, 0);
      }
      endW = prollyWeibullTable[nBytes + step4];
      if( __builtin_expect(
            prollyChunkerWeibullSkip4(prevW, endW, prollyXXH32Min4(aH)), 1) ){
        nItems += 4;
        nKeyBytes += (i64)e0->nKey + e1->nKey + e2->nKey + e3->nKey;
        nValBytes += (i64)e0->nVal + e1->nVal + e2->nVal + e3->nVal;
        nBytes += step4; i += 4; prevW = endW;
        continue;
      }
      {
        int m;
        for(m = 0; m < 4; m++){
          const ProllyMutMapEntry *em = &aE[i];
          double wM;
          nItems++; nKeyBytes += em->nKey; nValBytes += em->nVal;
          nBytes += (i64)em->nKey + (i64)em->nVal + 8;
          i++;
          wM = prollyWeibullTable[nBytes];
          if( prollyChunkerWeibullStep(prevW, wM, aH[m]) ){
            *pOutEnd = i;
            *pOutItems = nItems;
            *pOutKeyBytes = nKeyBytes;
            *pOutValBytes = nValBytes;
            return 0;
          }
          prevW = wM;
        }
      }
    }
#endif
    while( i < nE ){
      const ProllyMutMapEntry *e = &aE[i];
      double endW;
      if( e->op!=PROLLY_EDIT_INSERT || e->nZeroTail ) return 1;
      nItems++; nKeyBytes += e->nKey; nValBytes += e->nVal;
      nBytes += (i64)e->nKey + (i64)e->nVal + 8;
      i++;
      if( nBytes >= PROLLY_CHUNK_MAX ) break;
      endW = prollyWeibullTable[nBytes];
      if( prollyChunkerWeibullStep(prevW, endW,
                                   prollyXXH32Inline(e->pKey, e->nKey, 0)) ){
        break;
      }
      prevW = endW;
    }
  }
#else
  while( i < nE ){
    const ProllyMutMapEntry *e = &aE[i];
    i64 thisSize;
    if( e->op!=PROLLY_EDIT_INSERT || e->nZeroTail ) return 1;
    nItems++; nKeyBytes += e->nKey; nValBytes += e->nVal;
    thisSize = (i64)e->nKey + (i64)e->nVal + 8;
    nBytes += thisSize; i++;
    if( nBytes >= PROLLY_CHUNK_MAX
     || prollyWeibullCheck(nBytes, thisSize,
                           prollyXXH32Inline(e->pKey, e->nKey, 0)) ){
      break;
    }
  }
#endif
  *pOutEnd = i;
  *pOutItems = nItems;
  *pOutKeyBytes = nKeyBytes;
  *pOutValBytes = nValBytes;
  return 0;
}

/* Fast path for single-item INSERT (delIdx<0, insRes!=0) into a flat leaf.
** Caller guarantees 0 <= insIdx < pLeaf->nItems, nDataPhys==nData,
** nValuePrefix==0. */
int prollyLeafInsertKeepsShapeFast(
  const ProllyNode *pLeaf, int insIdx,
  const u8 *pInsKey, int nInsKey, int nInsVal,
  int requireFinalBoundary
){
  const u8 *pKeyOff = pLeaf->pKeyOff;
  const u8 *pValOff = pLeaf->pValOff;
  const u8 *pKeyData = pLeaf->pKeyData;
  int nItems = (int)pLeaf->nItems;
  int lastEnd = nItems - 1;
  u32 totalK = prollyNodeOffset(pKeyOff, nItems);
  u32 totalV = prollyNodeOffset(pValOff, nItems);
  u32 lastK0 = prollyNodeOffset(pKeyOff, lastEnd);
  u32 lastV0 = prollyNodeOffset(pValOff, lastEnd);
  int lastK = (int)(totalK - lastK0);
  int lastV = (int)(totalV - lastV0);
  i64 lastSize = (i64)lastK + (i64)lastV + 8;
  i64 addSize = (i64)nInsKey + (i64)nInsVal + 8;
  i64 newTotal = (i64)totalK + (i64)totalV + (i64)nItems * 8 + addSize;
  int i = insIdx;
  u32 prevK = prollyNodeOffset(pKeyOff, insIdx);
  u32 prevV = prollyNodeOffset(pValOff, insIdx);
  i64 nBytes = (i64)prevK + (i64)prevV + (i64)insIdx * 8;
  int bZeroVal = (totalV == 0);

  if( nItems > 1 && newTotal - lastSize >= PROLLY_CHUNK_MAX ) return 0;
  if( requireFinalBoundary ){
    if( newTotal < PROLLY_CHUNK_MIN ) return 0;
#if defined(__GNUC__) || defined(__clang__)
    prollyChunkerEnsureWeibull();
    if( newTotal < PROLLY_CHUNK_MAX ){
      if( !prollyChunkerWeibullStep(
            prollyWeibullTable[newTotal - lastSize],
            prollyWeibullTable[newTotal],
            prollyXXH32Inline(pKeyData + lastK0, lastK, 0)) ){
        return 0;
      }
    }
#else
    if( newTotal < PROLLY_CHUNK_MAX
     && !prollyWeibullCheck(newTotal, lastSize,
                            prollyXXH32Inline(pKeyData + lastK0, lastK, 0)) ){
      return 0;
    }
#endif
  }else{
#if defined(__GNUC__) || defined(__clang__)
    prollyChunkerEnsureWeibull();
#endif
  }

  /* Check the inserted item itself (strictly interior since insIdx < nItems). */
  nBytes += addSize;
  if( insIdx >= 1 && nBytes >= PROLLY_CHUNK_MIN ){
#if defined(__GNUC__) || defined(__clang__)
    if( prollyChunkerWeibullStep(
          prollyWeibullTable[nBytes - addSize],
          prollyWeibullTable[nBytes],
          prollyXXH32Inline(pInsKey, nInsKey, 0)) ){
      return 0;
    }
#else
    if( prollyWeibullCheck(nBytes, addSize,
                           prollyXXH32Inline(pInsKey, nInsKey, 0)) ){
      return 0;
    }
#endif
  }

  /* All remaining items i in [insIdx .. nItems - 2] are strictly interior
  ** (outIdx >= 1, so nOutItems >= 2) and guaranteed nBytes < PROLLY_CHUNK_MAX. */
  if( bZeroVal ){
    int fixedK = (int)pLeaf->fixedKeyLen;
    if( fixedK > 0 ){
      i64 thisSize = (i64)fixedK + 8;
      if( i < lastEnd && nBytes + thisSize < PROLLY_CHUNK_MIN ){
        i64 skip = (PROLLY_CHUNK_MIN - nBytes - 1) / thisSize;
        if( skip > (i64)(lastEnd - i) ) skip = (i64)(lastEnd - i);
        i += (int)skip;
        nBytes += skip * thisSize;
      }
      if( i < lastEnd ){
        int outK = i;
        if( prollyScanFixedZeroValBoundary(pKeyData, fixedK, i, lastEnd,
                                           nBytes, &outK) ){
          return 0;
        }
      }
      return 1;
    }
    while( i < lastEnd ){
      u32 nextK = prollyNodeOffset(pKeyOff, i + 1);
      i64 thisSize = (i64)(nextK - prevK) + 8;
      if( nBytes + thisSize >= PROLLY_CHUNK_MIN ) break;
      nBytes += thisSize; prevK = nextK; i++;
    }
    if( i < lastEnd ){
      int outK = i;
      if( prollyScanVarZeroValBoundary(pKeyOff, pKeyData, i, lastEnd,
                                       nBytes, &prevK, &outK) ){
        return 0;
      }
    }
    return 1;
  }

  /* General flat leaf with non-zero values. */
  while( i < lastEnd ){
    u32 nextK = prollyNodeOffset(pKeyOff, i + 1);
    u32 nextV = prollyNodeOffset(pValOff, i + 1);
    i64 thisSize = (i64)(nextK - prevK) + (i64)(nextV - prevV) + 8;
    if( nBytes + thisSize >= PROLLY_CHUNK_MIN ) break;
    nBytes += thisSize; prevK = nextK; prevV = nextV; i++;
  }
#if defined(__GNUC__) || defined(__clang__)
  if( i < lastEnd ){
    double prevW = prollyWeibullTable[nBytes];
    for(; i < lastEnd; i++){
      u32 nextK = prollyNodeOffset(pKeyOff, i + 1);
      u32 nextV = prollyNodeOffset(pValOff, i + 1);
      int nK = (int)(nextK - prevK);
      double endW;
      nBytes += (i64)nK + (i64)(nextV - prevV) + 8;
      endW = prollyWeibullTable[nBytes];
      if( prollyChunkerWeibullStep(prevW, endW,
                                   prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
        return 0;
      }
      prevK = nextK; prevV = nextV; prevW = endW;
    }
  }
#else
  for(; i < lastEnd; i++){
    u32 nextK = prollyNodeOffset(pKeyOff, i + 1);
    u32 nextV = prollyNodeOffset(pValOff, i + 1);
    int nK = (int)(nextK - prevK);
    i64 thisSize = (i64)nK + (i64)(nextV - prevV) + 8;
    nBytes += thisSize;
    if( prollyWeibullCheck(nBytes, thisSize,
                           prollyXXH32Inline(pKeyData + prevK, nK, 0)) ){
      return 0;
    }
    prevK = nextK; prevV = nextV;
  }
#endif
  return 1;
}

int prollyChunkerStageAndCacheNodeWithCVs(
  ChunkStore *pStore, ProllyCache *pCache,
  const ProllyHash *pHash, const ProllyNode *pParsed,
  const u8 *aCVs, int nCVs, u8 *pData, int nData
){
  int rc = chunkStorePutHashed(pStore, pData, nData, pHash);
  if( rc==SQLITE_OK && pCache ){
    ProllyCacheEntry *pEntry = prollyCacheInsertDirectWithCVs(
        pCache, pHash, pData, nData, 0, pParsed, aCVs, nCVs, &rc);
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
    int nChunks = (nData + 1023) >> 10;
    u64 allMask = nChunks>=64 ? ~(u64)0 : (((u64)1 << nChunks) - 1);
    if( pOld && pOld->aChunkCV && dirtyMask
     && (dirtyMask & allMask)!=allMask ){
      nCVs = prollyHashComputePatched(pData, nData,
          pOld->aChunkCV, (int)pOld->nChunkCV,
          dirtyMask, pHash, aCVs, PROLLY_HASH_MAX_CVS);
    }else{
      nCVs = prollyHashComputeWithCVs(pData, nData, pHash, aCVs,
                                      PROLLY_HASH_MAX_CVS);
    }
    rc = prollyChunkerStageAndCacheNodeWithCVs(pStore, pCache, pHash, pParsed,
                                  aCVs, nCVs, pData, nData);
    if( rc==SQLITE_OK ) prollyCacheDemoteIfChanged(pCache, pOld, pHash);
    return rc;
  }
  rc = chunkStorePut(pStore, pData, nData, pHash);
  if( rc==SQLITE_OK && pCache ){
    ProllyCacheEntry *pEntry = prollyCacheInsertDirectWithCVs(
        pCache, pHash, pData, nData, 0, pParsed, 0, 0, &rc);
    pData = 0;
    if( pEntry ) prollyCacheRelease(pCache, pEntry);
    if( rc==SQLITE_OK ) prollyCacheDemoteIfChanged(pCache, pOld, pHash);
  }
  sqlite3_free(pData);
  return rc;
}

#define PROLLY_WRITE_BATCH_MAX 12
#define PROLLY_WRITE_BATCH_CV_POOL 256

static int writeSingleStolenNode(
  ChunkStore *pStore, ProllyCache *pCache, ProllyWriteNodeItem *p
){
  u8 aCVs[PROLLY_HASH_MAX_CVS * 32];
  const u8 *pCVs = 0;
  int nCVs = 0, rc;
  if( p->nData>1024 && p->nData<=PROLLY_HASH_MAX_CVS*1024 ){
    int nChunks = (p->nData + 1023) >> 10;
    u64 allMask = nChunks>=64 ? ~(u64)0 : (((u64)1 << nChunks) - 1);
    if( p->pOld->aChunkCV && (int)p->pOld->nChunkCV==nChunks ){
      if( p->dirtyMask && (p->dirtyMask & allMask)!=allMask ){
        prollyHashRehashDirty(p->pData, p->nData, p->pOld->aChunkCV,
                              p->dirtyMask, p->pOutHash);
        nCVs = nChunks;
      }else{
        nCVs = prollyHashComputeWithCVs(p->pData, p->nData, p->pOutHash,
                                        p->pOld->aChunkCV, nChunks);
      }
      pCVs = p->pOld->aChunkCV;
    }else{
      nCVs = prollyHashComputeWithCVs(p->pData, p->nData, p->pOutHash,
                                      aCVs, PROLLY_HASH_MAX_CVS);
      pCVs = aCVs;
    }
  }else{
    prollyHashCompute(p->pData, p->nData, p->pOutHash);
  }
  rc = chunkStorePutHashed(pStore, p->pData, p->nData, p->pOutHash);
  if( rc==SQLITE_OK ){
    if( p->bStolen==2 ){
      prollyCacheStealFinishResized(pCache, p->pOld, p->pOutHash,
                                    p->nData, p->pParsed, pCVs, nCVs);
    }else{
      prollyCacheStealFinish(pCache, p->pOld, p->pOutHash, pCVs, nCVs);
    }
  }
  p->pData = 0;
  return rc;
}

SQLITE_NOINLINE int prollyChunkerWriteNodeBatchDirect(
  ChunkStore *pStore, ProllyCache *pCache, ChunkWriteBatch *pWBatch,
  ProllyWriteNodeItem *aNodes, int nNodes
){
  u8 aCVPool[PROLLY_WRITE_BATCH_CV_POOL * 32];
  ProllyDirtyHashItem aDirty[PROLLY_WRITE_BATCH_MAX];
  int i = 0, rc = SQLITE_OK;
  if( nNodes==1 && !aNodes[0].bDirect ){
    if( aNodes[0].bStolen ){
      return writeSingleStolenNode(pStore, pCache, &aNodes[0]);
    }
    {
      u8 *pData = aNodes[0].pData;
      aNodes[0].pData = 0;
      return prollyChunkerWriteNodeEx(pStore, pCache, aNodes[0].pOld,
                 aNodes[0].dirtyMask, aNodes[0].pParsed, pData,
                 aNodes[0].nData, aNodes[0].pOutHash);
    }
  }
  assert( !pWBatch || !pWBatch->bActive || nNodes<=PROLLY_WRITE_BATCH_MAX );
  while( i<nNodes && rc==SQLITE_OK ){
    int n = nNodes - i, poolUsed = 0, nDir = 0, k;
    void *pBorrowSeg = 0;
    ChunkWriteSlot aSlot[PROLLY_WRITE_BATCH_MAX];
    ProllyHash aDirHash[PROLLY_WRITE_BATCH_MAX];
    if( n > PROLLY_WRITE_BATCH_MAX ) n = PROLLY_WRITE_BATCH_MAX;
    for(k=0; k<n; k++){
      ProllyWriteNodeItem *p = &aNodes[i + k];
      int nChunks = (p->nData + 1023) >> 10;
      aDirty[k].pData = p->pData;
      aDirty[k].nData = p->nData;
      aDirty[k].aOldCVs = p->pOld ? p->pOld->aChunkCV : 0;
      aDirty[k].nOldCVs = p->pOld ? (int)p->pOld->nChunkCV : 0;
      aDirty[k].dirtyMask = p->dirtyMask;
      aDirty[k].pOutHash = p->pOutHash;
      if( p->bStolen && p->pOld->aChunkCV && (int)p->pOld->nChunkCV==nChunks ){
        aDirty[k].aOutCVs = p->pOld->aChunkCV;
        aDirty[k].maxOutCVs = nChunks;
      }else if( pCache && nChunks>=2 && nChunks<=PROLLY_HASH_MAX_CVS
             && poolUsed + nChunks <= PROLLY_WRITE_BATCH_CV_POOL ){
        aDirty[k].aOutCVs = &aCVPool[poolUsed * 32];
        aDirty[k].maxOutCVs = nChunks;
        poolUsed += nChunks;
      }else{
        aDirty[k].aOutCVs = 0;
        aDirty[k].maxOutCVs = 0;
      }
      aDirty[k].nOutCVs = 0;
    }
    prollyHashRehashDirtyMany(aDirty, n);
    if( pWBatch && pWBatch->bActive ){
      for(k=0; k<n; k++){
        ProllyWriteNodeItem *p = &aNodes[i + k];
        if( p->bDirect ){
          aSlot[nDir].pPayload = p->pData;
          aSlot[nDir].iSlotOff = p->iSlotOff;
          aSlot[nDir].nData = p->nData;
          aDirHash[nDir] = *p->pOutHash;
          nDir++;
        }
      }
      rc = chunkStoreCommitReservedBatch(pWBatch, aSlot, aDirHash, nDir,
               (pCache && pStore->isMemory) ? &pBorrowSeg : 0);
    }
    for(k=0; k<n && rc==SQLITE_OK; k++){
      ProllyWriteNodeItem *p = &aNodes[i + k];
      if( p->bDirect ){
        int bRebound = 0;
        if( pCache && pBorrowSeg ){
          bRebound = prollyCacheRebindBorrowed(
              pCache, p->pOld, p->pOutHash, p->pData, p->nData, pBorrowSeg,
              p->pParsed, aDirty[k].aOutCVs, aDirty[k].nOutCVs);
          if( !bRebound ){
            ProllyCacheEntry *pEnt = prollyCacheInsertDirectWithCVs(
                pCache, p->pOutHash, p->pData, p->nData, pBorrowSeg,
                p->pParsed, aDirty[k].aOutCVs, aDirty[k].nOutCVs, &rc);
            if( pEnt ) prollyCacheRelease(pCache, pEnt);
          }
        }
        p->pData = 0;
        if( rc==SQLITE_OK && !bRebound ){
          prollyCacheDemoteIfChanged(pCache, p->pOld, p->pOutHash);
        }
      }else if( p->bStolen ){
        rc = chunkStorePutHashed(pStore, p->pData, p->nData, p->pOutHash);
        if( rc==SQLITE_OK ){
          if( p->bStolen==2 ){
            prollyCacheStealFinishResized(pCache, p->pOld, p->pOutHash,
                p->nData, p->pParsed, aDirty[k].aOutCVs, aDirty[k].nOutCVs);
          }else{
            prollyCacheStealFinish(pCache, p->pOld, p->pOutHash,
                                   aDirty[k].aOutCVs, aDirty[k].nOutCVs);
          }
        }
        p->pData = 0;
      }else{
        rc = prollyChunkerStageAndCacheNodeWithCVs(pStore, pCache, p->pOutHash,
                 p->pParsed, aDirty[k].aOutCVs, aDirty[k].nOutCVs,
                 p->pData, p->nData);
        p->pData = 0;
        if( rc==SQLITE_OK ) prollyCacheDemoteIfChanged(pCache, p->pOld, p->pOutHash);
      }
    }
    if( pBorrowSeg ) chunkStoreBorrowRelease(pBorrowSeg);
    i += n;
  }
  if( rc!=SQLITE_OK ){
    int k;
    chunkStoreAbortReservedBatch(pWBatch);
    for(k=0; k<nNodes; k++){
      if( !aNodes[k].bDirect && !aNodes[k].bStolen ) sqlite3_free(aNodes[k].pData);
      aNodes[k].pData = 0;
    }
  }
  return rc;
}

SQLITE_NOINLINE int prollyChunkerWriteNodePair(
  ChunkStore *pStore, ProllyCache *pCache,
  ProllyCacheEntry *pOld0, u64 dirty0, const ProllyNode *pParsed0,
  u8 *pData0, int nData0, ProllyHash *pHash0,
  ProllyCacheEntry *pOld1, u64 dirty1, const ProllyNode *pParsed1,
  u8 *pData1, int nData1, ProllyHash *pHash1
){
  ProllyWriteNodeItem aNodes[2];
  memset(aNodes, 0, sizeof(aNodes));
  aNodes[0].pOld = pOld0; aNodes[0].dirtyMask = dirty0; aNodes[0].pParsed = pParsed0;
  aNodes[0].pData = pData0; aNodes[0].nData = nData0; aNodes[0].pOutHash = pHash0;
  aNodes[1].pOld = pOld1; aNodes[1].dirtyMask = dirty1; aNodes[1].pParsed = pParsed1;
  aNodes[1].pData = pData1; aNodes[1].nData = nData1; aNodes[1].pOutHash = pHash1;
  return prollyChunkerWriteNodeBatchDirect(pStore, pCache, 0, aNodes, 2);
}

int prollyMutateBuildPatchedInternal(
  ProllyMutator *pMut, const ProllyNode *pNode, ProllyCacheEntry *pEntry,
  int idx1, const ProllyHash *pHash1, int delta1,
  int idx2, const ProllyHash *pHash2, int delta2,
  const u8 *pReplaceKey, int nReplaceKey,
  u8 **ppData, int *pnData, u64 *pDirty,
  ChunkWriteBatch *pWBatch, i64 *pSlotOff, u8 *pbStolen, u8 *pbDirect
){
  ProllyNodeBuilder b;
  int rc = SQLITE_OK, i;
  *ppData = 0; *pnData = 0; *pDirty = 0;
  if( pSlotOff ) *pSlotOff = 0;
  if( pbStolen ) *pbStolen = 0;
  if( pbDirect ) *pbDirect = 0;
  if( prollyNodeHasSubtreeCounts(pNode) ){
    const u8 *pOldKey = 0;
    int nOldKey = 0;
    if( pReplaceKey ) prollyNodeKey(pNode, idx1, &pOldKey, &nOldKey);
    if( !pReplaceKey || nReplaceKey==nOldKey ){
      u8 *pData = 0;
      u8 bStolen = 0, bDirect = 0;
      if( pbStolen && prollyCacheCanSteal(pMut->pCache, pEntry) ){
        prollyCacheStealBegin(pMut->pCache, pEntry);
        pData = pEntry->pData; bStolen = 1;
      }else if( pWBatch && pbDirect && pSlotOff ){
        ChunkWriteSlot slot;
        int rrc = chunkStoreReserveBatchSlot(pWBatch, pNode->nData, &slot);
        if( rrc==SQLITE_OK ){
          memcpy(slot.pPayload, pNode->pData, (size_t)pNode->nData);
          pData = slot.pPayload; *pSlotOff = slot.iSlotOff; bDirect = 1;
        }else if( rrc!=SQLITE_FULL ){
          return rrc;
        }
      }
      if( !pData ) pData = prollyNodeCopyData(pNode);
      if( pData ){
        u64 dirty = 0;
        if( pReplaceKey && nReplaceKey>0 ){
          int keyOff = (int)(pOldKey - pNode->pData);
          memcpy(pData + keyOff, pReplaceKey, (size_t)nReplaceKey);
          dirty |= prollyHashDirtyRange(keyOff, nReplaceKey);
          if( bStolen && !(pEntry->node.flags & PROLLY_NODE_INTKEY) ){
            ProllyNode tmp;
            prollyCacheInitPatchedInternalNode(&tmp, &pEntry->node, idx1, pReplaceKey);
            pEntry->node.commonPrefixLen = tmp.commonPrefixLen;
          }
        }
        rc = prollyNodePatchInternalSlot(pNode, pData, idx1, pHash1, delta1, &dirty);
        if( rc==SQLITE_OK && idx2>=0 ){
          rc = prollyNodePatchInternalSlot(pNode, pData, idx2, pHash2, delta2, &dirty);
        }
        if( rc!=SQLITE_OK ){
          if( !bStolen && !bDirect ) sqlite3_free(pData);
          return rc;
        }
        *ppData = pData; *pnData = pNode->nData; *pDirty = dirty;
        if( pbStolen ) *pbStolen = bStolen;
        if( pbDirect ) *pbDirect = bDirect;
        return SQLITE_OK;
      }
    }
  }
  prollyNodeBuilderInit(&b, (u8)pNode->level, pMut->flags);
  for(i=0; rc==SQLITE_OK && i<(int)pNode->nItems; i++){
    u64 cnt = 0;
    rc = prollyMutateParentChildCount(pMut->pStore, pMut->pCache, pNode, i, &cnt);
    if( rc!=SQLITE_OK ) break;
    if( i==idx1 || i==idx2 ){
      const ProllyHash *pH = (i==idx1) ? pHash1 : pHash2;
      int delta = (i==idx1) ? delta1 : delta2, nKey;
      const u8 *pKey;
      if( delta<0 && cnt<(u64)(-delta) ){ rc = SQLITE_CORRUPT; }
      else{
        u64 newCnt = delta<0 ? cnt - (u64)(-delta) : cnt + (u64)delta;
        if( i==idx1 && pReplaceKey ){ pKey = pReplaceKey; nKey = nReplaceKey; }
        else prollyNodeKey(pNode, i, &pKey, &nKey);
        rc = prollyNodeBuilderAddWithCount(&b, pKey, nKey, pH->data, PROLLY_HASH_SIZE, newCnt);
      }
    }else{
      rc = prollyMutateAppendNodeEntry(&b, pNode, i, cnt);
    }
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, ppData, pnData);
  prollyNodeBuilderFree(&b);
  return rc;
}

int prollyMutateSpliceLeafInPlace(
  ProllyCache *pCache, ProllyCacheEntry *pLeafEntry, u8 flags,
  int idx, int isIns, const u8 *pKey, int nKey, const u8 *pVal, int nVal,
  u8 **ppData, int *pnData, u8 *pbStolen
){
  const ProllyNode *pLeaf = &pLeafEntry->node;
  int nOld = (int)pLeaf->nItems;
  int nNew = isIns ? nOld + 1 : nOld - 1;
  u32 nOldOff = (u32)(nOld + 1) * 4;
  u32 nNewOff = (u32)(nNew + 1) * 4;
  u32 nOldK = prollyNodeOffset(pLeaf->pKeyOff, nOld);
  u32 nOldV = prollyNodeOffset(pLeaf->pValOff, nOld);
  u32 k0 = prollyNodeOffset(pLeaf->pKeyOff, idx);
  u32 v0 = prollyNodeOffset(pLeaf->pValOff, idx);
  u32 k1 = isIns ? k0 : prollyNodeOffset(pLeaf->pKeyOff, idx + 1);
  u32 v1 = isIns ? v0 : prollyNodeOffset(pLeaf->pValOff, idx + 1);
  u32 dk = isIns ? (u32)nKey : (k1 - k0);
  u32 dv = isIns ? (u32)nVal : (v1 - v0);
  i64 nNewK = isIns ? ((i64)nOldK + dk) : ((i64)nOldK - dk);
  i64 nNewV = isIns ? ((i64)nOldV + dv) : ((i64)nOldV - dv);
  i64 nTotal = 8 + (i64)nNewOff * 2 + nNewK + nNewV;
  u32 oldKeyBase = 8 + nOldOff * 2, newKeyBase = 8 + nNewOff * 2;
  u32 oldValBase = oldKeyBase + nOldK, newValBase = newKeyBase + (u32)nNewK;
  u64 nNeed, oldAlloc;
  u8 *pBuf;
  int i;

  assert( prollyCacheCanSteal(pCache, pLeafEntry) );
  assert( !pLeafEntry->pBorrow && pLeafEntry->pData!=0 );
  if( nNew<=0 || nNew>PROLLY_NODE_MAX_ITEMS
   || nNewK<0 || nNewK>(i64)0xffffffffU
   || nNewV<0 || nNewV>(i64)0xffffffffU
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_TOOBIG;
  }
  nNeed = (u64)nTotal + PROLLY_NODE_BUFFER_SLOP;
  oldAlloc = (u64)sqlite3_msize(pLeafEntry->pData);
  prollyCacheStealBegin(pCache, pLeafEntry);
  pBuf = pLeafEntry->pData;
  if( nNeed > oldAlloc ){
    u8 *pNew = (u8*)sqlite3_realloc64(pBuf, nNeed + 256);
    if( !pNew ) return SQLITE_NOMEM;
    pBuf = pNew;
    pLeafEntry->pData = pNew;
    pLeafEntry->nEntryBytes = pLeafEntry->nEntryBytes - (u32)oldAlloc
                            + (u32)sqlite3_msize(pNew);
  }
  if( !isIns ){
    u8 *pKOff = pBuf + 8;
    u8 *pOldVOff = pBuf + 8 + nOldOff;
    u8 *pNewVOff = pBuf + 8 + nNewOff;
    for(i=idx + 1; i<nOld; i++){
      PROLLY_PUT_U32(pKOff + i * 4, prollyNodeOffset(pKOff, i + 1) - dk);
    }
    if( nNewV==0 ){
      if( nOldV==0 ) PROLLY_PUT_U32(pNewVOff, 0);
      else memset(pNewVOff, 0, (size_t)nNewOff);
    }else{
      memmove(pNewVOff, pOldVOff, (size_t)(idx + 1) * 4);
      for(i=idx + 1; i<nOld; i++){
        PROLLY_PUT_U32(pNewVOff + i * 4, prollyNodeOffset(pOldVOff, i + 1) - dv);
      }
    }
    if( k0>0 ) memmove(pBuf + newKeyBase, pBuf + oldKeyBase, k0);
    if( nOldK>k1 ) memmove(pBuf + newKeyBase + k0, pBuf + oldKeyBase + k1, nOldK - k1);
    if( nNewV>0 ){
      if( v0>0 ) memmove(pBuf + newValBase, pBuf + oldValBase, v0);
      if( nOldV>v1 ) memmove(pBuf + newValBase + v0, pBuf + oldValBase + v1, nOldV - v1);
    }
  }else{
    u8 *pKOff = pBuf + 8;
    u8 *pOldVOff = pBuf + 8 + nOldOff;
    u8 *pNewVOff = pBuf + 8 + nNewOff;
    if( nNewV>0 ){
      if( nOldV>v0 ) memmove(pBuf + newValBase + v0 + dv, pBuf + oldValBase + v0, nOldV - v0);
      if( dv>0 ) memcpy(pBuf + newValBase + v0, pVal, dv);
      if( v0>0 ) memmove(pBuf + newValBase, pBuf + oldValBase, v0);
    }
    if( nOldK>k0 ) memmove(pBuf + newKeyBase + k0 + dk, pBuf + oldKeyBase + k0, nOldK - k0);
    if( dk>0 ) memcpy(pBuf + newKeyBase + k0, pKey, dk);
    if( k0>0 ) memmove(pBuf + newKeyBase, pBuf + oldKeyBase, k0);
    if( nNewV==0 ){
      if( nOldV==0 ) memset(pBuf + 8 + nOldOff * 2, 0, 8);
      else memset(pNewVOff, 0, (size_t)nNewOff);
    }else{
      for(i=nOld; i>=idx; i--){
        PROLLY_PUT_U32(pNewVOff + (i + 1) * 4, prollyNodeOffset(pOldVOff, i) + dv);
      }
      memmove(pNewVOff, pOldVOff, (size_t)(idx + 1) * 4);
    }
    for(i=nOld; i>=idx; i--){
      PROLLY_PUT_U32(pKOff + (i + 1) * 4, prollyNodeOffset(pKOff, i) + dk);
    }
  }
  PROLLY_PUT_U16(pBuf + 5, (u16)nNew);
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  memset(pBuf + nTotal, 0, PROLLY_NODE_BUFFER_SLOP);
#ifdef SQLITE_DEBUG
  {
    ProllyNode dbg;
    assert( prollyNodeParse(&dbg, pBuf, (int)nTotal)==SQLITE_OK );
    assert( dbg.nItems==(u16)nNew && dbg.level==0 );
  }
#endif
  *ppData = pBuf;
  *pnData = (int)nTotal;
  *pbStolen = 2;
  return SQLITE_OK;
}

int prollyMutateBuildEditedLeaf(
  ProllyCache *pCache, ProllyCacheEntry *pLeafEntry, u8 flags,
  int delIdx, int insIdx, int insRes, const ProllyMutMapEntry *pIns,
  u8 **ppData, int *pnData, u64 *pDirty,
  ProllyNode *pParsedOut, const ProllyNode **ppParsed,
  ChunkWriteBatch *pWBatch, i64 *pSlotOff, u8 *pbStolen, u8 *pbDirect
){
  const ProllyNode *pLeaf = &pLeafEntry->node;
  ProllyNodeBuilder b;
  int rc = SQLITE_OK, i;
  int bFlat = (pLeaf->level==0 && pLeaf->nDataPhys==pLeaf->nData
            && pLeaf->nValuePrefix==0
            && pLeaf->pKeyOff==pLeaf->pData + 8);
  *ppData = 0; *pnData = 0; *pDirty = 0;
  if( ppParsed ) *ppParsed = 0;
  if( pSlotOff ) *pSlotOff = 0;
  if( pbStolen ) *pbStolen = 0;
  if( pbDirect ) *pbDirect = 0;
  if( bFlat && ((delIdx>=0 && insIdx<0 && pLeaf->nItems>=2)
             || (delIdx<0 && insIdx>=0 && insRes!=0)) ){
    int isIns = (insIdx>=0), sIdx = isIns ? insIdx : delIdx;
    const u8 *pK = isIns ? pIns->pKey : 0, *pV = isIns ? pIns->pVal : 0;
    int nK = isIns ? pIns->nKey : 0, nV = isIns ? pIns->nVal : 0;
    if( pWBatch && pbDirect && pSlotOff ){
      ChunkWriteSlot slot;
      rc = prollyMutateSpliceLeafDirect(pWBatch, pLeaf, flags, sIdx, isIns,
                                        pK, nK, pV, nV, &slot);
      if( rc==SQLITE_OK ){
        *ppData = slot.pPayload; *pnData = slot.nData;
        *pSlotOff = slot.iSlotOff; *pbDirect = 1;
      }else if( rc!=SQLITE_FULL ){
        return rc;
      }
    }
    if( !*ppData && pbStolen && prollyCacheCanSteal(pCache, pLeafEntry) ){
      rc = prollyMutateSpliceLeafInPlace(pCache, pLeafEntry, flags, sIdx, isIns,
                                         pK, nK, pV, nV, ppData, pnData, pbStolen);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( !*ppData ){
      rc = prollyNodeSpliceLeaf(pLeaf, flags, sIdx, isIns, pK, nK, pV, nV,
                                ppData, pnData);
    }
    if( rc==SQLITE_OK && pParsedOut && ppParsed
     && prollyCacheInitSplicedLeafNode(pParsedOut, pLeaf, flags,
                                       *ppData, *pnData, sIdx, isIns, nK) ){
      *ppParsed = pParsedOut;
    }
    return rc;
  }
  if( delIdx<0 && insIdx>=0 && insRes==0 ){
    const u8 *pOldVal;
    int nOldVal;
    prollyNodeValue(pLeaf, insIdx, &pOldVal, &nOldVal);
    if( nOldVal==pIns->nVal ){
      u8 *pData = 0;
      u8 bStolen = 0, bDirect = 0;
      if( pbStolen && prollyCacheCanSteal(pCache, pLeafEntry) ){
        prollyCacheStealBegin(pCache, pLeafEntry);
        pData = pLeafEntry->pData; bStolen = 1;
      }else if( pWBatch && pbDirect && pSlotOff ){
        ChunkWriteSlot slot;
        int rrc = chunkStoreReserveBatchSlot(pWBatch, pLeaf->nData, &slot);
        if( rrc==SQLITE_OK ){
          memcpy(slot.pPayload, pLeaf->pData, (size_t)pLeaf->nData);
          pData = slot.pPayload; *pSlotOff = slot.iSlotOff; bDirect = 1;
        }else if( rrc!=SQLITE_FULL ){
          return rrc;
        }
      }
      if( !pData ) pData = prollyNodeCopyData(pLeaf);
      if( pData ){
        if( pIns->nVal>0 ){
          int valOff = (int)(pOldVal - pLeaf->pData);
          memcpy(pData + valOff, pIns->pVal, pIns->nVal);
          *pDirty = prollyHashDirtyRange(valOff, pIns->nVal);
        }
        *ppData = pData; *pnData = pLeaf->nData;
        if( pbStolen ) *pbStolen = bStolen;
        if( pbDirect ) *pbDirect = bDirect;
        if( ppParsed ) *ppParsed = pLeaf;
        return SQLITE_OK;
      }
    }else if( bFlat ){
      rc = prollyNodeSpliceLeafReplace(pLeaf, flags, insIdx, pIns->pVal,
                                       pIns->nVal, ppData, pnData, pDirty);
      if( rc==SQLITE_OK ){
        if( ppParsed && pLeaf->flags==(u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS) ){
          *ppParsed = pLeaf;
        }
        return SQLITE_OK;
      }
      if( rc!=SQLITE_TOOBIG ) return rc;
    }
  }
  prollyNodeBuilderInit(&b, 0, flags);
  for(i=0; rc==SQLITE_OK && i<(int)pLeaf->nItems; i++){
    if( insIdx>=0 && insRes!=0 && i==insIdx ){
      rc = prollyNodeBuilderAdd(&b, pIns->pKey, pIns->nKey, pIns->pVal, pIns->nVal);
    }
    if( rc!=SQLITE_OK || i==delIdx ) continue;
    if( insIdx>=0 && insRes==0 && i==insIdx ){
      rc = prollyNodeBuilderAdd(&b, pIns->pKey, pIns->nKey, pIns->pVal, pIns->nVal);
    }else{
      rc = prollyMutateAppendNodeEntry(&b, pLeaf, i, 0);
    }
  }
  if( rc==SQLITE_OK ) rc = prollyNodeBuilderFinish(&b, ppData, pnData);
  prollyNodeBuilderFree(&b);
  return rc;
}

#define ZV_SPLICE_MAX 64

typedef struct ZvLeafEdit ZvLeafEdit;
struct ZvLeafEdit {
  int idx;
  int nKey;
  const u8 *pKey;
  u8 bIns;
};

static int collectZeroValLeafEdits(
  const ProllyNode *pLeaf, ProllyMutMapIter *pIter, int isLast,
  ZvLeafEdit *aEd, int *pnOut, i64 *pKeyDelta
){
  ProllyMutMapIter iter = *pIter;
  int nOld = (int)pLeaf->nItems;
  int j = 0, nEd = 0, nOut = nOld;
  i64 keyDelta = 0;

  if( pLeaf->level!=0 || nOld<=0 || pLeaf->nDataPhys!=pLeaf->nData
   || pLeaf->nValuePrefix!=0 || pLeaf->pKeyOff!=pLeaf->pData + 8
   || prollyNodeOffset(pLeaf->pValOff, nOld)!=0 ){
    return -1;
  }
  while( prollyMutMapIterValid(&iter) ){
    ProllyMutMapEntry *pEd = prollyMutMapIterEntry(&iter);
    int exact = 0, pos;
    if( j>=nOld ){
      if( isLast ) return -1;
      break;
    }
    pos = prollyNodeFindRunEnd(pLeaf, j, pEd->pKey, pEd->nKey, &exact);
    if( pos>=nOld ){
      if( isLast ) return -1;
      break;
    }
    if( pEd->op==PROLLY_EDIT_INSERT ){
      if( pEd->nVal!=0 || pEd->nZeroTail!=0 ) return -1;
      if( exact ){
        j = pos + 1;
        prollyMutMapIterNext(&iter);
        continue;
      }
      if( nEd>=ZV_SPLICE_MAX ) return -1;
      aEd[nEd].idx = pos;
      aEd[nEd].nKey = pEd->nKey;
      aEd[nEd].pKey = pEd->pKey;
      aEd[nEd].bIns = 1;
      nEd++;
      nOut++;
      keyDelta += pEd->nKey;
      j = pos;
      prollyMutMapIterNext(&iter);
    }else if( pEd->op==PROLLY_EDIT_DELETE ){
      if( !exact ){
        j = pos;
        prollyMutMapIterNext(&iter);
        continue;
      }
      if( pos==nOld - 1 || nEd>=ZV_SPLICE_MAX ) return -1;
      aEd[nEd].idx = pos;
      aEd[nEd].nKey = 0;
      aEd[nEd].pKey = 0;
      aEd[nEd].bIns = 0;
      nEd++;
      nOut--;
      keyDelta -= (i64)(prollyNodeOffset(pLeaf->pKeyOff, pos + 1)
                      - prollyNodeOffset(pLeaf->pKeyOff, pos));
      j = pos + 1;
      prollyMutMapIterNext(&iter);
    }else{
      return -1;
    }
  }
  *pIter = iter;
  *pnOut = nOut;
  *pKeyDelta = keyDelta;
  return nEd;
}

static int zeroValSpliceKeepsChunkShape(
  const ProllyNode *pLeaf, const ZvLeafEdit *aEd, int nEd,
  int nOut, i64 keyDelta, int requireFinalBoundary
){
  const u8 *pKeyOff = pLeaf->pKeyOff, *pKeyData = pLeaf->pKeyData;
  int nOld = (int)pLeaf->nItems, lastIdx = nOld - 1;
  u32 oldTotalK = prollyNodeOffset(pKeyOff, nOld);
  u32 lastK0 = prollyNodeOffset(pKeyOff, lastIdx);
  int lastKLen = (int)(oldTotalK - lastK0);
  i64 lastSize = (i64)lastKLen + 8;
  i64 newTotal = (i64)oldTotalK + keyDelta + (i64)nOut * 8;
  int firstEdit = aEd[0].idx, i = firstEdit, outIdx = firstEdit, e;
  i64 nBytes = (i64)prollyNodeOffset(pKeyOff, firstEdit) + (i64)firstEdit * 8;

  if( nOut>2 && newTotal - lastSize>=PROLLY_CHUNK_MAX ) return 0;
  if( firstEdit>1 && nBytes>=PROLLY_CHUNK_MAX ) return 0;
#if defined(__GNUC__) || defined(__clang__)
  prollyChunkerEnsureWeibull();
#endif
  if( requireFinalBoundary ){
    if( nOut<=1 || newTotal<PROLLY_CHUNK_MIN ) return 0;
    if( newTotal<PROLLY_CHUNK_MAX
     && !prollyWeibullCheck(newTotal, lastSize,
                            prollyXXH32Inline(pKeyData + lastK0, lastKLen, 0)) ){
      return 0;
    }
  }
  for(e=0; e<=nEd; e++){
    int gapEnd = (e<nEd) ? aEd[e].idx : lastIdx;
    if( i<gapEnd ){
      u32 kStart = prollyNodeOffset(pKeyOff, i);
      u32 kEnd = prollyNodeOffset(pKeyOff, gapEnd);
      i64 origBefore = (i64)kStart + (i64)i * 8;
      i64 origEnd = (i64)kEnd + (i64)gapEnd * 8;
      i64 runBytes = origEnd - origBefore;
      int nRun = gapEnd - i;
      if( nBytes + runBytes>=PROLLY_CHUNK_MIN
       && !(nBytes==origBefore && (gapEnd==1 || origEnd<PROLLY_CHUNK_MAX))
       && !(nBytes<origBefore && origEnd<=8192) ){
        int k = i, curOut = outIdx;
        i64 curBytes = nBytes;
        u32 prevK = kStart;
        if( curOut==0 ){
          u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
          curBytes += (i64)(nextK - prevK) + 8;
          prevK = nextK; curOut = 1; k++;
        }
        if( pLeaf->fixedKeyLen>0 ){
          int nK = (int)pLeaf->fixedKeyLen;
          i64 thisSize = (i64)nK + 8;
          if( k<gapEnd && curBytes + thisSize<PROLLY_CHUNK_MIN ){
            i64 skip = (PROLLY_CHUNK_MIN - curBytes - 1) / thisSize;
            if( skip>(i64)(gapEnd - k) ) skip = (i64)(gapEnd - k);
            k += (int)skip; curBytes += skip * thisSize;
          }
          if( k<gapEnd ){
            int outK = k;
            if( prollyScanFixedZeroValBoundary(pKeyData, nK, k, gapEnd,
                                               curBytes, &outK) ){
              return 0;
            }
          }
        }else{
          while( k<gapEnd ){
            u32 nextK = prollyNodeOffset(pKeyOff, k + 1);
            i64 thisSize = (i64)(nextK - prevK) + 8;
            if( curBytes + thisSize>=PROLLY_CHUNK_MIN ) break;
            curBytes += thisSize; prevK = nextK; k++;
          }
          if( k<gapEnd ){
            int outK = k;
            if( prollyScanVarZeroValBoundary(pKeyOff, pKeyData, k, gapEnd,
                                             curBytes, &prevK, &outK) ){
              return 0;
            }
          }
        }
      }
      outIdx += nRun; nBytes += runBytes; i = gapEnd;
    }
    if( e<nEd ){
      if( aEd[e].bIns ){
        i64 thisSize = (i64)aEd[e].nKey + 8;
        outIdx++; nBytes += thisSize;
        if( outIdx>1 && nBytes>=PROLLY_CHUNK_MIN ){
          if( nBytes>=PROLLY_CHUNK_MAX ) return 0;
          if( prollyWeibullCheck(nBytes, thisSize,
                prollyXXH32Inline(aEd[e].pKey, aEd[e].nKey, 0)) ){
            return 0;
          }
        }
      }else{
        assert( i==aEd[e].idx && i<lastIdx );
        i++;
      }
    }
  }
  assert( i==lastIdx && outIdx==nOut - 1 && nBytes==newTotal - lastSize );
  return 1;
}

static void spliceZeroValLeafInto(
  const ProllyNode *pLeaf, u8 flags, const ZvLeafEdit *aEd, int nEd,
  int nOut, u8 *pBuf, int nTotal, u64 *pDirty
){
  const u8 *pOldKOff = pLeaf->pKeyOff, *pOldKData = pLeaf->pKeyData;
  int nOld = (int)pLeaf->nItems, firstEdit = aEd[0].idx;
  int nOffBytes = (nOut + 1) * 4, keyBase = 8 + nOffBytes * 2;
  int bTrack = (nOut==nOld), i = firstEdit, outIdx = firstEdit, e;
  u8 *pKOff = pBuf + 8, *pVOff = pKOff + nOffBytes, *pKData = pVOff + nOffBytes;
  u32 k0 = prollyNodeOffset(pOldKOff, firstEdit), newPos = k0;
  u64 dirty = 0;

  memcpy(pBuf, pLeaf->pData, 8);
  PROLLY_PUT_U16(pBuf + 5, (u16)nOut);
  pBuf[7] = (u8)(flags & (u8)~PROLLY_NODE_SUBTREE_COUNTS);
  if( bTrack && pBuf[7]!=pLeaf->pData[7] ) dirty |= 1;
  memcpy(pKOff, pOldKOff, (size_t)(firstEdit + 1) * 4);
  memset(pVOff, 0, (size_t)nOffBytes);
  if( k0>0 ) memcpy(pKData, pOldKData, k0);

  for(e=0; e<=nEd; e++){
    int gapEnd = (e<nEd) ? aEd[e].idx : nOld;
    if( i<gapEnd ){
      u32 g0 = prollyNodeOffset(pOldKOff, i);
      u32 g1 = prollyNodeOffset(pOldKOff, gapEnd);
      u32 gap = g1 - g0;
      i64 delta = (i64)newPos - (i64)g0;
      int nRun = gapEnd - i;
      if( gap>0 ){
        memcpy(pKData + newPos, pOldKData + g0, gap);
        if( bTrack && delta!=0 ){
          dirty |= prollyHashDirtyRange(keyBase + (int)newPos, (int)gap);
        }
        newPos += gap;
      }
      if( delta==0 ){
        memcpy(pKOff + (outIdx + 1) * 4, pOldKOff + (i + 1) * 4,
               (size_t)nRun * 4);
        if( bTrack && outIdx!=i ){
          dirty |= prollyHashDirtyRange(8 + (outIdx + 1) * 4, nRun * 4);
        }
      }else{
        int m;
        for(m=0; m<nRun; m++){
          u32 v = prollyNodeOffset(pOldKOff, i + 1 + m) + (u32)delta;
          PROLLY_PUT_U32(pKOff + (outIdx + 1 + m) * 4, v);
        }
        if( bTrack ){
          dirty |= prollyHashDirtyRange(8 + (outIdx + 1) * 4, nRun * 4);
        }
      }
      outIdx += nRun; i = gapEnd;
    }
    if( e<nEd ){
      if( aEd[e].bIns ){
        if( aEd[e].nKey>0 ){
          memcpy(pKData + newPos, aEd[e].pKey, (size_t)aEd[e].nKey);
          if( bTrack ){
            dirty |= prollyHashDirtyRange(keyBase + (int)newPos, aEd[e].nKey);
          }
          newPos += (u32)aEd[e].nKey;
        }
        outIdx++;
        PROLLY_PUT_U32(pKOff + outIdx * 4, newPos);
        if( bTrack && newPos!=prollyNodeOffset(pOldKOff, outIdx) ){
          dirty |= prollyHashDirtyRange(8 + outIdx * 4, 4);
        }
      }else{
        i++;
      }
    }
  }
  assert( i==nOld && outIdx==nOut && keyBase + (int)newPos==nTotal );
  if( bTrack && nTotal!=pLeaf->nData && nTotal>0 ){
    dirty |= prollyHashDirtyRange(nTotal - 1, 1);
  }
  if( pDirty ) *pDirty = bTrack ? dirty : 0;
}

int prollyMutateTrySpliceZeroValLeafDirect(
  ProllyMutator *pMut, const ProllyNode *pLeaf, ProllyMutMapIter *pIter,
  int isLast, int *pOutItems, u8 **ppData, int *pnData, u64 *pDirty,
  ProllyDirectReserveFn xReserve, void *pReserveCtx, ChunkWriteSlot *pOutSlot
){
  ZvLeafEdit aEd[ZV_SPLICE_MAX];
  ProllyMutMapIter iter = *pIter;
  int nEd, nOut = 0, rc;
  i64 keyDelta = 0, nNewK, nTotal;
  u8 *pData = 0, *pBuf = 0;
  u64 dirty = 0;
  ProllyStats *pStats = pMut->pCache ? pMut->pCache->pStats : 0;

  if( pOutSlot ) pOutSlot->pPayload = 0;
  if( !pStats && pMut->pEdits ) pStats = pMut->pEdits->pStats;
  nEd = collectZeroValLeafEdits(pLeaf, &iter, isLast, aEd, &nOut, &keyDelta);
  if( nEd<0 ) return SQLITE_NOTFOUND;
  if( nEd==0 ){
    *pIter = iter;
    *pOutItems = (int)pLeaf->nItems;
    *ppData = 0; *pnData = 0; *pDirty = 0;
    return SQLITE_OK;
  }
  nNewK = (i64)prollyNodeOffset(pLeaf->pKeyOff, pLeaf->nItems) + keyDelta;
  nTotal = 8 + (i64)(nOut + 1) * 8 + nNewK;
  if( nOut<=0 || nOut>PROLLY_NODE_MAX_ITEMS || nNewK<0
   || nNewK>(i64)0xffffffffU
   || nTotal>(i64)0x7fffffff - PROLLY_NODE_BUFFER_SLOP ){
    return SQLITE_NOTFOUND;
  }
  if( !zeroValSpliceKeepsChunkShape(pLeaf, aEd, nEd, nOut, keyDelta, !isLast) ){
    return SQLITE_NOTFOUND;
  }
  if( xReserve && pOutSlot ){
    rc = xReserve(pReserveCtx, (int)nTotal, pOutSlot);
    if( rc!=SQLITE_OK ) return rc;
    pBuf = pOutSlot->pPayload;
  }else{
    sqlite3BeginBenignMalloc();
    pData = (u8*)sqlite3_malloc((int)nTotal + PROLLY_NODE_BUFFER_SLOP);
    sqlite3EndBenignMalloc();
    if( !pData ) return SQLITE_NOTFOUND;
    pBuf = pData;
  }
  spliceZeroValLeafInto(pLeaf, pMut->flags, aEd, nEd, nOut, pBuf,
                        (int)nTotal, &dirty);
  if( pData ) memset(pData + nTotal, 0, PROLLY_NODE_BUFFER_SLOP);
#ifdef SQLITE_DEBUG
  {
    ProllyNode dbg;
    assert( prollyNodeParse(&dbg, pBuf, (int)nTotal)==SQLITE_OK );
    assert( !prollyNodeHasSameChunkShape(pLeaf, 0)
         || prollyNodeHasSameChunkShape(&dbg, !isLast) );
  }
#endif
  prollyStatAdd(pStats, nPendingMerge, (u64)nEd);
  *pIter = iter;
  *pOutItems = nOut;
  *ppData = pData;
  *pnData = (int)nTotal;
  *pDirty = dirty;
  return SQLITE_OK;
}

#endif
