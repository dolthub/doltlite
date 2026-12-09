#ifdef DOLTLITE_PROLLY

#include "prolly_addrmap.h"
#include "prolly_mutate.h"
#include "prolly_overflow.h"
#include <string.h>

int prollyAddrMapEncode(
  const ProllyHash *aAddr, int nAddr,
  const u8 *pPayload, int nPayload,
  u8 **ppOut, int *pnOut
){
  i64 n = 1 + (i64)nAddr*PROLLY_HASH_SIZE + nPayload;
  u8 *p;
  *ppOut = 0;
  *pnOut = 0;
  if( nAddr<0 || nAddr>PROLLY_ADDRMAP_MAX_ADDRS || nPayload<0 ){
    return SQLITE_MISUSE;
  }
  if( n>SQLITE_MAX_LENGTH ) return SQLITE_TOOBIG;
  p = sqlite3_malloc64((sqlite3_uint64)n);
  if( !p ) return SQLITE_NOMEM;
  p[0] = (u8)(1 + nAddr);
  if( nAddr>0 ) memcpy(p+1, aAddr, (size_t)nAddr*PROLLY_HASH_SIZE);
  if( nPayload>0 ){
    memcpy(p+1+nAddr*PROLLY_HASH_SIZE, pPayload, (size_t)nPayload);
  }
  *ppOut = p;
  *pnOut = (int)n;
  return SQLITE_OK;
}

int prollyAddrMapDecode(
  const u8 *pVal, int nVal,
  const u8 **ppAddr, int *pnAddr,
  const u8 **ppPayload, int *pnPayload
){
  int nAddr;
  if( nVal<1 || pVal[0]==0 ) return SQLITE_CORRUPT;
  nAddr = pVal[0] - 1;
  if( nAddr>PROLLY_ADDRMAP_MAX_ADDRS
   || nVal-1 < nAddr*PROLLY_HASH_SIZE ){
    return SQLITE_CORRUPT;
  }
  *ppAddr = pVal + 1;
  *pnAddr = nAddr;
  if( ppPayload ){
    *ppPayload = pVal + 1 + nAddr*PROLLY_HASH_SIZE;
    *pnPayload = nVal - 1 - nAddr*PROLLY_HASH_SIZE;
  }
  return SQLITE_OK;
}

int prollyAddrMapLeafAddrs(
  const u8 *pVal, int nVal,
  const u8 **ppAddr, int *pnAddr
){
  if( prollyValueIsOverflow(pVal, nVal) ){
    ProllyOverflowRef ref;
    int rc = prollyOverflowParse(pVal, nVal, &ref);
    if( rc!=SQLITE_OK ) return rc;
    pVal = ref.pLocal;
    nVal = ref.nLocal;
  }
  return prollyAddrMapDecode(pVal, nVal, ppAddr, pnAddr, 0, 0);
}

int prollyAddrMapApply(
  ChunkStore *cs, ProllyCache *pCache, const ProllyHash *pRoot,
  ProllyMutMap *pEdits, ProllyHash *pNewRoot
){
  ProllyMutator mut;
  int rc;
  memset(&mut, 0, sizeof(mut));
  mut.pStore = cs;
  mut.pCache = pCache;
  mut.oldRoot = *pRoot;
  mut.pEdits = pEdits;
  mut.flags = PROLLY_ADDRMAP_FLAGS;
  rc = prollyMutateFlush(&mut);
  if( rc==SQLITE_OK ) *pNewRoot = mut.newRoot;
  return rc;
}

#endif
