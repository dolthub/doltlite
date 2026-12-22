#ifdef DOLTLITE_PROLLY

#include "prolly_mutate.h"
#include "prolly_overflow.h"
#include <string.h>

typedef struct MutateOverflowSwap MutateOverflowSwap;
struct MutateOverflowSwap {
  int iEntry;
  u8 *pVal;
  int nVal;
  i64 nZeroTail;
  u8 *pRef;
};

/* An edit map holds values. The flush copies an edit into a leaf as it
** is, so each value that needs a reference is replaced by one for the length
** of the flush; cursors still read pending rows from the map afterwards. */
int prollyMutateFlush(ProllyMutator *pMut){
  ProllyMutMap *mm = pMut->pEdits;
  MutateOverflowSwap *aSwap = 0;
  int nSwap = 0;
  int nAlloc = 0;
  int rc = SQLITE_OK;
  int i;

  for(i=0; i<mm->nEntries && rc==SQLITE_OK; i++){
    ProllyMutMapEntry *e = &mm->aEntries[i];
    u8 *pRef = 0;
    int nRef = 0;
    if( e->op!=PROLLY_EDIT_INSERT
     || !prollyOverflowNeeded(e->pVal, e->nVal, e->nZeroTail) ){
      continue;
    }
    if( nSwap==nAlloc ){
      int nNew = nAlloc ? nAlloc*2 : 8;
      MutateOverflowSwap *aNew = sqlite3_realloc64(aSwap,
          (u64)nNew*sizeof(MutateOverflowSwap));
      if( !aNew ){
        rc = SQLITE_NOMEM;
        break;
      }
      aSwap = aNew;
      nAlloc = nNew;
    }
    rc = prollyOverflowEncode(pMut->pStore, e->pVal, e->nVal, e->nZeroTail,
                              (pMut->flags & PROLLY_NODE_ADDRS)==0,
                              &pRef, &nRef);
    if( rc!=SQLITE_OK ) break;
    aSwap[nSwap].iEntry = i;
    aSwap[nSwap].pVal = e->pVal;
    aSwap[nSwap].nVal = e->nVal;
    aSwap[nSwap].nZeroTail = e->nZeroTail;
    aSwap[nSwap].pRef = pRef;
    nSwap++;
    e->pVal = pRef;
    e->nVal = nRef;
    e->nZeroTail = 0;
  }
  if( rc==SQLITE_OK ) rc = prollyMutateFlushEdits(pMut);
  for(i=0; i<nSwap; i++){
    ProllyMutMapEntry *e = &mm->aEntries[aSwap[i].iEntry];
    e->pVal = aSwap[i].pVal;
    e->nVal = aSwap[i].nVal;
    e->nZeroTail = aSwap[i].nZeroTail;
    sqlite3_free(aSwap[i].pRef);
  }
  sqlite3_free(aSwap);
  return rc;
}

int prollyMutateInsert(
  ChunkStore *pStore,
  ProllyCache *pCache,
  const ProllyHash *pRoot,
  u8 flags,
  const u8 *pKey, int nKey, i64 intKey,
  const u8 *pVal, int nVal,
  ProllyHash *pNewRoot
){
  ProllyMutMap mm;
  ProllyMutator mut;
  int rc;
  u8 isIntKey = (flags & PROLLY_NODE_INTKEY) ? 1 : 0;

  rc = prollyMutMapInit(&mm, isIntKey);
  if( rc!=SQLITE_OK ) return rc;

  rc = prollyMutMapInsert(&mm, pKey, nKey, intKey, pVal, nVal);
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&mm);
    return rc;
  }

  memset(&mut, 0, sizeof(mut));
  mut.pStore = pStore;
  mut.pCache = pCache;
  memcpy(&mut.oldRoot, pRoot, sizeof(ProllyHash));
  mut.pEdits = &mm;
  mut.flags = flags;

  rc = prollyMutateFlush(&mut);
  if( rc==SQLITE_OK ){
    memcpy(pNewRoot, &mut.newRoot, sizeof(ProllyHash));
  }

  prollyMutMapFree(&mm);
  return rc;
}

#endif
