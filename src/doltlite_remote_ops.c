
#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "doltlite_remote_int.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_test_hooks.h"
#include "prolly_cursor.h"
#include "record_codec.h"
#include "prolly_chunk_walk.h"
#include <string.h>

static int remoteCollectRootsFromRefsBlob(
  const u8 *pData, int nData, ProllyHash **paRoots, int *pnRoots
){
  ChunkStore refsView;
  ProllyHash *aRoots = 0;
  int nRoots = 0;
  int nAlloc = 0;
  int rc;
  int i;

  *paRoots = 0;
  *pnRoots = 0;
  rc = remoteLoadRefsView(pData, nData, &refsView);
  if( rc!=SQLITE_OK ) return rc;

  {
    int nBr, nTg;
    i64 nAlloc64;
    const BranchRef *aBr;
    const TagRef *aTg;
    refsTableGetBranches(&refsView.refs, &nBr, &aBr);
    refsTableGetTags(&refsView.refs, &nTg, &aTg);
    nAlloc64 = (i64)nBr + (i64)nTg + 1;
    if( nAlloc64 > (i64)0x7fffffff/(i64)sizeof(ProllyHash) ){
      chunkStoreClose(&refsView);
      return SQLITE_CORRUPT;
    }
    nAlloc = (int)nAlloc64;
    if( nAlloc>0 ){
      aRoots = sqlite3_malloc64((sqlite3_uint64)nAlloc * sizeof(ProllyHash));
      if( !aRoots ){
        chunkStoreClose(&refsView);
        return SQLITE_NOMEM;
      }
    }
    for(i=0; i<nBr; i++){
      if( !prollyHashIsEmpty(&aBr[i].commitHash) ){
        aRoots[nRoots++] = aBr[i].commitHash;
      }
    }
    for(i=0; i<nTg; i++){
      if( !prollyHashIsEmpty(&aTg[i].commitHash) ){
        aRoots[nRoots++] = aTg[i].commitHash;
      }
    }
  }

  chunkStoreClose(&refsView);
  *paRoots = aRoots;
  *pnRoots = nRoots;
  return SQLITE_OK;
}

static int scopedSameText(const char *zA, const char *zB){
  return strcmp(zA ? zA : "", zB ? zB : "")==0;
}

/* Unset default and explicit "main" compare equal (same serialize fallback). */
static const char *scopedDefaultBranch(const RefsTable *rt){
  return rt->zDefaultBranch ? rt->zDefaultBranch : "main";
}

static int remoteRefsHaveBranch(const RefsTable *rt, const char *zName){
  int n = 0;
  const BranchRef *a = 0;
  refsTableGetBranches(rt, &n, &a);
  return csFindNamedRef(a, n, (int)sizeof(BranchRef), zName)>=0;
}

/* True when no existing branch name sorts before zDefault. */
static int remoteDefaultIsFirstName(const RefsTable *rt, const char *zDefault){
  int n = 0, i;
  const BranchRef *a = 0;
  refsTableGetBranches(rt, &n, &a);
  for(i=0; i<n; i++){
    if( strcmp(a[i].zName, zDefault)<0 ) return 0;
  }
  return 1;
}

/* The default a push leaves on the remote. An empty remote adopts the pushed
** branch. A newly created main, or master while there is no main, takes over.
** With neither, a new branch that sorts first takes over when the current
** default is already the first name and dolt_default_branch did not choose it. */
static const char *remotePushedDefault(
  const RefsTable *pCur,
  const char *zBranch,
  int bCreate
){
  const char *zDefault = scopedDefaultBranch(pCur);
  if( !bCreate ) return zDefault;
  if( refsTableBranchCount(pCur)==0 ) return zBranch;
  if( strcmp(zBranch, "main")==0 ) return zBranch;
  if( strcmp(zBranch, "master")==0 && strcmp(zDefault, "main")!=0
   && !remoteRefsHaveBranch(pCur, "main") ){
    return zBranch;
  }
  if( strcmp(zDefault, "main")!=0 && strcmp(zDefault, "master")!=0
   && !remoteRefsHaveBranch(pCur, "main")
   && !remoteRefsHaveBranch(pCur, "master")
   && !pCur->bDefaultExplicit
   && remoteDefaultIsFirstName(pCur, zDefault)
   && strcmp(zBranch, zDefault)<0 ){
    return zBranch;
  }
  return zDefault;
}

/* Refs lookups use the first matching slot, so a duplicate is a shadow
** entry still carried by reserialization. Every named section must be a set. */
static int scopedNamesAreUnique(const void *aBase, int n, int stride){
  const char *p = (const char*)aBase;
  int i, j;
  for(i=0; i<n; i++){
    const char *zI = *(const char *const*)(p + (size_t)i*stride);
    if( !zI ) return 0;
    for(j=0; j<i; j++){
      const char *zJ = *(const char *const*)(p + (size_t)j*stride);
      if( zJ && strcmp(zJ, zI)==0 ) return 0;
    }
  }
  return 1;
}

/* Tracking entries are keyed by remote/branch, not the leading name. */
static int scopedTrackingIsUnique(const TrackingBranch *a, int n){
  int i, j;
  for(i=0; i<n; i++){
    if( !a[i].zRemote || !a[i].zBranch ) return 0;
    for(j=0; j<i; j++){
      if( scopedSameText(a[j].zRemote, a[i].zRemote)
       && scopedSameText(a[j].zBranch, a[i].zBranch) ){
        return 0;
      }
    }
  }
  return 1;
}

static int scopedTagEq(const void *pA, const void *pB){
  const TagRef *a = (const TagRef*)pA;
  const TagRef *b = (const TagRef*)pB;
  return prollyHashCompare(&a->commitHash, &b->commitHash)==0
      && a->timestamp==b->timestamp
      && scopedSameText(a->zTagger, b->zTagger)
      && scopedSameText(a->zEmail, b->zEmail)
      && scopedSameText(a->zMessage, b->zMessage);
}

static int scopedOptTagEq(const TagRef *a, const TagRef *b){
  if( !a || !b ) return a==b;
  return scopedSameText(a->zName, b->zName) && scopedTagEq(a, b);
}

static int scopedBranchEq(const void *pA, const void *pB){
  const BranchRef *a = (const BranchRef*)pA;
  const BranchRef *b = (const BranchRef*)pB;
  return prollyHashCompare(&a->commitHash, &b->commitHash)==0
      && prollyHashCompare(&a->workingSetHash, &b->workingSetHash)==0;
}

static int scopedRemoteEq(const void *pA, const void *pB){
  const RemoteRef *a = (const RemoteRef*)pA;
  const RemoteRef *b = (const RemoteRef*)pB;
  return scopedSameText(a->zUrl, b->zUrl);
}

static int scopedSequenceEq(const void *pA, const void *pB){
  const SequenceRef *a = (const SequenceRef*)pA;
  const SequenceRef *b = (const SequenceRef*)pB;
  return a->iSeq==b->iSeq;
}

/* Compare two named ref arrays (leading const char* name field).
** When zExclude is non-NULL, entries with that name are ignored in both sets. */
static int scopedNamedSetsMatch(
  const void *aCur, int nCur,
  const void *aInc, int nInc,
  int stride,
  const char *zExclude,
  int (*xEq)(const void*, const void*)
){
  const char *pCur = (const char*)aCur;
  const char *pInc = (const char*)aInc;
  int i;
  if( !zExclude && nCur!=nInc ) return 0;
  for(i=0; i<nCur; i++){
    const void *eCur = pCur + (size_t)i * stride;
    const char *zName = *(const char *const*)eCur;
    int j;
    if( zExclude && zName && strcmp(zName, zExclude)==0 ) continue;
    j = zName ? csFindNamedRef(aInc, nInc, stride, zName) : -1;
    if( j<0 || !xEq(eCur, pInc + (size_t)j * stride) ) return 0;
  }
  if( zExclude ){
    for(i=0; i<nInc; i++){
      const char *zName = *(const char *const*)(pInc + (size_t)i * stride);
      if( zName && strcmp(zName, zExclude)==0 ) continue;
      if( !zName || csFindNamedRef(aCur, nCur, stride, zName)<0 ) return 0;
    }
  }
  return 1;
}

/* Upstreams are the receiver's own configuration; no push changes them. */
static int scopedUpstreamsMatch(const RefsTable *pCur, const RefsTable *pInc){
  int i, j;
  if( pCur->nUpstreams!=pInc->nUpstreams ) return 0;
  for(i=0; i<pCur->nUpstreams; i++){
    const UpstreamRef *a = &pCur->aUpstreams[i];
    for(j=0; j<pInc->nUpstreams; j++){
      if( scopedSameText(pInc->aUpstreams[j].zName, a->zName) ) break;
    }
    if( j>=pInc->nUpstreams
     || !scopedSameText(pInc->aUpstreams[j].zRemote, a->zRemote)
     || !scopedSameText(pInc->aUpstreams[j].zBranch, a->zBranch) ){
      return 0;
    }
  }
  return 1;
}

static int scopedTrackingMatch(const TrackingBranch *aCur, int nCur,
                               const TrackingBranch *aInc, int nInc){
  int i, j;
  if( nCur!=nInc ) return 0;
  for(i=0; i<nCur; i++){
    for(j=0; j<nInc; j++){
      if( scopedSameText(aInc[j].zRemote, aCur[i].zRemote)
       && scopedSameText(aInc[j].zBranch, aCur[i].zBranch) ){
        break;
      }
    }
    if( j>=nInc
     || prollyHashCompare(&aInc[j].commitHash, &aCur[i].commitHash)!=0 ){
      return 0;
    }
  }
  return 1;
}

/* Push may bump AUTOINCREMENT counters; regressing or dropping one would
** reuse row ids. */
static int scopedSequencesOnlyAdvance(const SequenceRef *aCur, int nCur,
                                      const SequenceRef *aInc, int nInc){
  int i;
  for(i=0; i<nCur; i++){
    int j = aCur[i].zTableName
          ? csFindNamedRef(aInc, nInc, (int)sizeof(SequenceRef),
                           aCur[i].zTableName)
          : -1;
    if( j<0 || aInc[j].iSeq < aCur[i].iSeq ) return 0;
  }
  return 1;
}

static int scopedCatalogIsEmpty(
  ChunkStore *pStore,
  const ProllyHash *pHash,
  int *pEmpty
){
  u8 *pData = 0;
  const u8 *pEntries = 0;
  int nData = 0;
  int nTables = 0;
  const u8 *pEnd;
  int rc;
  int i;

  *pEmpty = 1;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = chunkStoreGetCatalog(pStore, pHash, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;
  if( !catalogParseHeader(pData, nData, &nTables, &pEntries) ){
    sqlite3_free(pData);
    return SQLITE_CORRUPT;
  }
  pEnd = pData + nData;
  if( nTables==0 ){
    if( pEntries!=pEnd ){
      sqlite3_free(pData);
      return SQLITE_CORRUPT;
    }
    *pEmpty = 1;
  }else if( nTables==1 ){
    const u8 *q = pEntries;
    CatalogRawEntry e;
    ProllyHash root;
    if( !catalogReadEntry(&q, pEnd, &e) ){
      sqlite3_free(pData);
      return SQLITE_CORRUPT;
    }
    memcpy(root.data, e.pRoot, PROLLY_HASH_SIZE);
    *pEmpty = e.iTable==1 && prollyHashIsEmpty(&root) && q==pEnd;
  }else{
    *pEmpty = 0;
  }
  if( *pEmpty ){
    for(i=CAT_HEADER_SIZE_V3; i<CAT_HEADER_SIZE_V5; i++){
      if( pData[i]!=0 ){
        *pEmpty = 0;
        break;
      }
    }
  }
  sqlite3_free(pData);
  return SQLITE_OK;
}

static int scopedWorkingSetIsDirty(
  ChunkStore *pStore,
  const BranchRef *pBranch,
  int *pDirty
){
  ProllyHash workingCat, stagedCat, conflicts, violations;
  DoltliteCommit commit;
  u8 *pWs = 0;
  u8 *pCommit = 0;
  int nWs = 0;
  int nCommit = 0;
  int rc;

  *pDirty = 0;
  if( prollyHashIsEmpty(&pBranch->workingSetHash) ) return SQLITE_OK;
  rc = chunkStoreGet(pStore, &pBranch->workingSetHash, &pWs, &nWs);
  if( rc==SQLITE_OK ) rc = chunkStoreValidateWorkingSetBlob(pWs, nWs);
  if( rc!=SQLITE_OK ) goto done;

  memcpy(workingCat.data, pWs + WS_WORKING_CAT_OFF, PROLLY_HASH_SIZE);
  memcpy(stagedCat.data, pWs + WS_STAGED_OFF, PROLLY_HASH_SIZE);
  memcpy(conflicts.data, pWs + WS_CONFLICTS_OFF, PROLLY_HASH_SIZE);
  memcpy(violations.data, pWs + WS_CONSTRAINT_VIOLATIONS_OFF,
         PROLLY_HASH_SIZE);

  if( pWs[WS_MERGING_OFF]!=0
   || !prollyHashIsEmpty(&conflicts)
   || pWs[WS_REBASING_OFF]!=0
   || !prollyHashIsEmpty(&violations) ){
    *pDirty = 1;
    goto done;
  }
  if( prollyHashIsEmpty(&pBranch->commitHash) ){
    int workingEmpty = 0;
    int stagedEmpty = 0;
    rc = scopedCatalogIsEmpty(pStore, &workingCat, &workingEmpty);
    if( rc==SQLITE_OK ){
      rc = scopedCatalogIsEmpty(pStore, &stagedCat, &stagedEmpty);
    }
    if( rc==SQLITE_OK ) *pDirty = !workingEmpty || !stagedEmpty;
    goto done;
  }

  rc = chunkStoreGet(pStore, &pBranch->commitHash, &pCommit, &nCommit);
  if( rc!=SQLITE_OK ) goto done;
  rc = doltliteCommitDeserialize(pCommit, nCommit, &commit);
  if( rc==SQLITE_OK ){
    *pDirty = (!prollyHashIsEmpty(&workingCat)
            && prollyHashCompare(&workingCat, &commit.catalogHash)!=0)
           || (!prollyHashIsEmpty(&stagedCat)
            && prollyHashCompare(&stagedCat, &commit.catalogHash)!=0);
    if( *pDirty && prollyHashIsEmpty(&commit.catalogHash) ){
      int workingEmpty = 0;
      int stagedEmpty = 0;
      if( !prollyHashIsEmpty(&workingCat) ){
        rc = scopedCatalogIsEmpty(pStore, &workingCat, &workingEmpty);
      }
      if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedCat) ){
        rc = scopedCatalogIsEmpty(pStore, &stagedCat, &stagedEmpty);
      }
      if( rc==SQLITE_OK ){
        *pDirty = (!prollyHashIsEmpty(&workingCat)
                && prollyHashCompare(&workingCat, &commit.catalogHash)!=0
                && !workingEmpty)
               || (!prollyHashIsEmpty(&stagedCat)
                && prollyHashCompare(&stagedCat, &commit.catalogHash)!=0
                && !stagedEmpty);
      }
    }
    doltliteCommitClear(&commit);
  }

done:
  sqlite3_free(pWs);
  sqlite3_free(pCommit);
  return rc;
}

static int remoteValidateScopedRefsUpdate(
  ChunkStore *pStore,
  const RefsTable *pBasis,
  const u8 *pBlob,
  int nBlob,
  const char *zRef,
  int bForce,
  int *pbMissing
){
  ChunkStore inc;
  const BranchRef *aCur = 0, *aInc = 0;
  const TagRef *aCurTag = 0, *aIncTag = 0;
  const RemoteRef *aCurRem = 0, *aIncRem = 0;
  const TrackingBranch *aCurTrk = 0, *aIncTrk = 0;
  const SequenceRef *aCurSeq = 0, *aIncSeq = 0;
  const char *zTag;
  int nCur = 0, nInc = 0, nCurTag = 0, nIncTag = 0;
  int nCurRem = 0, nIncRem = 0, nCurTrk = 0, nIncTrk = 0;
  int nCurSeq = 0, nIncSeq = 0;
  const BranchRef *curB = 0, *incB = 0;
  int bDelete = zRef && zRef[0]==':';
  int rc;
  int iCur, iInc;

  if( bDelete ) zRef++;
  /* A ":tag:<name>" scope deletes the tag, as ":<branch>" deletes a branch. */
  zTag = remoteScopedTagName(zRef);
  if( bDelete && !zTag && scopedSameText(zRef, scopedDefaultBranch(pBasis)) ){
    return SQLITE_CONSTRAINT;
  }
  if( !zRef || !zRef[0] ) return SQLITE_MISUSE;
  if( !doltliteUserRefNameIsValid(zTag ? zTag : zRef) ) return SQLITE_CONSTRAINT;
  memset(&inc, 0, sizeof(inc));
  rc = csDeserializeRefsIntoTemp(&inc, pBlob, nBlob);
  if( rc!=SQLITE_OK ){
    csFreeRefsState(&inc);
    return rc;
  }

  refsTableGetBranches(pBasis, &nCur, &aCur);
  refsTableGetBranches(&inc.refs, &nInc, &aInc);
  refsTableGetTags(pBasis, &nCurTag, &aCurTag);
  refsTableGetTags(&inc.refs, &nIncTag, &aIncTag);
  refsTableGetRemotes(pBasis, &nCurRem, &aCurRem);
  refsTableGetRemotes(&inc.refs, &nIncRem, &aIncRem);
  refsTableGetTracking(pBasis, &nCurTrk, &aCurTrk);
  refsTableGetTracking(&inc.refs, &nIncTrk, &aIncTrk);
  refsTableGetSequences(pBasis, &nCurSeq, &aCurSeq);
  refsTableGetSequences(&inc.refs, &nIncSeq, &aIncSeq);

  if( !scopedNamesAreUnique(aInc, nInc, (int)sizeof(BranchRef))
   || !scopedNamesAreUnique(aIncTag, nIncTag, (int)sizeof(TagRef))
   || !scopedNamesAreUnique(aIncRem, nIncRem, (int)sizeof(RemoteRef))
   || !scopedNamesAreUnique(aIncSeq, nIncSeq, (int)sizeof(SequenceRef))
   || !scopedTrackingIsUnique(aIncTrk, nIncTrk)
   || !scopedUpstreamsMatch(pBasis, &inc.refs) ){
    rc = SQLITE_CONSTRAINT;
    goto done;
  }

  if( zTag ){
    int curHasTag;
    int incHasTag;
    if( !scopedNamedSetsMatch(aCur, nCur, aInc, nInc,
                              (int)sizeof(BranchRef), 0, scopedBranchEq)
     || !scopedNamedSetsMatch(aCurRem, nCurRem, aIncRem, nIncRem,
                              (int)sizeof(RemoteRef), 0, scopedRemoteEq)
     || !scopedTrackingMatch(aCurTrk, nCurTrk, aIncTrk, nIncTrk)
     || !scopedNamedSetsMatch(aCurSeq, nCurSeq, aIncSeq, nIncSeq,
                              (int)sizeof(SequenceRef), 0, scopedSequenceEq)
     || !scopedSameText(scopedDefaultBranch(pBasis),
                        scopedDefaultBranch(&inc.refs))
     || !scopedNamedSetsMatch(aCurTag, nCurTag, aIncTag, nIncTag,
                              (int)sizeof(TagRef), zTag, scopedTagEq) ){
      rc = SQLITE_CONSTRAINT;
      goto done;
    }
    curHasTag = csFindNamedRef(aCurTag, nCurTag, (int)sizeof(TagRef), zTag)>=0;
    incHasTag = csFindNamedRef(aIncTag, nIncTag, (int)sizeof(TagRef), zTag)>=0;
    if( bDelete ){
      rc = !incHasTag && curHasTag ? SQLITE_OK : SQLITE_CONSTRAINT;
    }else{
      rc = incHasTag ? SQLITE_OK : SQLITE_CONSTRAINT;
    }
    goto done;
  }

  if( !scopedNamedSetsMatch(aCur, nCur, aInc, nInc,
                            (int)sizeof(BranchRef), zRef, scopedBranchEq)
   || !scopedNamedSetsMatch(aCurTag, nCurTag, aIncTag, nIncTag,
                            (int)sizeof(TagRef), 0, scopedTagEq)
   || !scopedNamedSetsMatch(aCurRem, nCurRem, aIncRem, nIncRem,
                            (int)sizeof(RemoteRef), 0, scopedRemoteEq)
   || !scopedTrackingMatch(aCurTrk, nCurTrk, aIncTrk, nIncTrk)
   || !scopedSequencesOnlyAdvance(aCurSeq, nCurSeq, aIncSeq, nIncSeq) ){
    rc = SQLITE_CONSTRAINT;
    goto done;
  }

  /* Push may repoint the default branch (clone checkout / GET /root) only
  ** as remotePushedDefault allows. An explicit choice stays until that rule
  ** changes the name. */
  {
    const char *zAllowed = remotePushedDefault(pBasis, zRef,
        !bDelete && !remoteRefsHaveBranch(pBasis, zRef));
    int bExplicit = pBasis->bDefaultExplicit;
    if( !scopedSameText(zAllowed, scopedDefaultBranch(pBasis)) ){
      bExplicit = 0;
    }
    if( !scopedSameText(scopedDefaultBranch(&inc.refs), zAllowed)
     || inc.refs.bDefaultExplicit!=bExplicit ){
      rc = SQLITE_CONSTRAINT;
      goto done;
    }
  }

  /* Declared branch may be created; an existing one must fast-forward unless forced. */
  iCur = csFindNamedRef(aCur, nCur, (int)sizeof(BranchRef), zRef);
  iInc = csFindNamedRef(aInc, nInc, (int)sizeof(BranchRef), zRef);
  curB = iCur>=0 ? &aCur[iCur] : 0;
  incB = iInc>=0 ? &aInc[iInc] : 0;
  if( bDelete ? incB!=0 : incB==0 ){
    rc = SQLITE_CONSTRAINT;
    goto done;
  }
  if( curB ){
    int dirty = 0;
    rc = scopedWorkingSetIsDirty(pStore, curB, &dirty);
    if( rc!=SQLITE_OK ) goto done;
    if( dirty ){
      rc = SQLITE_LOCKED;
      goto done;
    }
  }
  if( !bForce && curB && incB
   && prollyHashCompare(&curB->commitHash, &incB->commitHash)!=0 ){
    int anc = 0;
    int bMissing = 0;
    rc = syncIsAncestor(
        pStore, &curB->commitHash, &incB->commitHash, &anc, &bMissing);
    if( rc!=SQLITE_OK ) goto done;
    /* An unreachable ancestry is a pushed graph we do not fully hold, not
    ** proof of a non-fast-forward. */
    if( anc==0 && bMissing && pbMissing ){
      *pbMissing = 1;
      rc = SQLITE_BUSY_SNAPSHOT;
      goto done;
    }
    if( anc==0 ){ rc = SQLITE_CONSTRAINT; goto done; }
  }

  /* The declared working set may stay as it is or become empty, which is
  ** what a push writes. Any other hash can name a stored commit chunk, and
  ** the branch then cannot be opened. Force does not widen this. */
  if( !bDelete && incB && !prollyHashIsEmpty(&incB->workingSetHash)
   && (curB==0 || prollyHashCompare(&incB->workingSetHash,
                                    &curB->workingSetHash)!=0) ){
    rc = SQLITE_CONSTRAINT;
    goto done;
  }

  rc = SQLITE_OK;

done:
  csFreeRefsState(&inc);
  return rc;
}


static int remoteCatalogSequences(
  ChunkStore *pStore,
  ChunkStore *pNext,
  ProllyCache *pCache,
  const ProllyHash *pCatalog
){
  struct TableEntry *aTables = 0;
  int nTables = 0;
  int i;
  int rc = doltliteLoadCatalogFromStore(pStore, pCatalog, &aTables, &nTables, 0);
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    struct TableEntry *pTable = &aTables[i];
    ProllyCursor cursor;
    int res;
    if( pTable->iTable==1 || !pTable->zName
     || !(pTable->flags & PROLLY_NODE_INTKEY) ) continue;
    prollyCursorInit(&cursor, pStore, pCache, &pTable->root, pTable->flags);
    if( strcmp(pTable->zName, "sqlite_sequence")==0 ){
      rc = prollyCursorFirst(&cursor, &res);
      while( rc==SQLITE_OK && prollyCursorIsValid(&cursor) ){
        DoltliteRecordInfo info = {0};
        DoltliteSerialValue name, seq;
        const u8 *pValue;
        int nValue;
        rc = prollyCursorValueFull(&cursor, &pValue, &nValue);
        if( rc==SQLITE_OK ){
          rc = doltliteParseRecordStrict(pValue, nValue, &info);
        }
        if( rc==SQLITE_OK && info.nField!=2 ) rc = SQLITE_CORRUPT;
        if( rc==SQLITE_OK ){
          rc = doltliteSerialValueFromPayload(pValue, nValue,
                    info.aType[0], info.aOffset[0], &name);
        }
        if( rc==SQLITE_OK ){
          rc = doltliteSerialValueFromPayload(pValue, nValue,
                    info.aType[1], info.aOffset[1], &seq);
        }
        if( rc==SQLITE_OK && name.eType==SQLITE_TEXT && name.n>0
         && !memchr(name.p, 0, name.n)
         && seq.eType==SQLITE_INTEGER && seq.i>0 ){
          char *zName = sqlite3_mprintf("%.*s", name.n, (const char*)name.p);
          struct TableEntry *pTarget;
          if( !zName ){
            rc = SQLITE_NOMEM;
          }else{
            pTarget = doltliteFindTableByName(aTables, nTables, zName);
            if( pTarget && pTarget->iTable!=1
             && (pTarget->flags & PROLLY_NODE_INTKEY) ){
              rc = chunkStoreBumpSequence(pNext, zName, seq.i);
            }
          }
          sqlite3_free(zName);
        }
        doltliteRecordInfoClear(&info);
        if( rc==SQLITE_OK ) rc = prollyCursorNext(&cursor);
      }
    }else{
      rc = prollyCursorLast(&cursor, &res);
      if( rc==SQLITE_OK && prollyCursorIsValid(&cursor)
       && prollyCursorIntKey(&cursor)>0 ){
        rc = chunkStoreBumpSequence(pNext, pTable->zName,
                                      prollyCursorIntKey(&cursor));
      }
    }
    prollyCursorClose(&cursor);
  }
  doltliteFreeCatalog(aTables, nTables);
  return rc;
}

int doltliteInstallPushedRefsBlob(
  ChunkStore *pStore,
  const u8 *pBlob,
  int nBlob,
  const char *zRef
){
  ChunkStore next;
  DoltliteCommitQueue queue;
  ProllyHashSet catalogs;
  ProllyCache cache;
  ProllyHash head;
  SequenceRef *aSequences = 0;
  int nSequences = 0;
  u8 *pNextBlob = 0;
  int nNextBlob = 0;
  int i;
  int rc;

  PROLLY_ASSERT_STORE_GRAPH_LOCKED(pStore);
  memset(&next, 0, sizeof(next));
  memset(&queue, 0, sizeof(queue));
  memset(&catalogs, 0, sizeof(catalogs));
  memset(&cache, 0, sizeof(cache));
  rc = chunkStoreLoadRefsFromBlob(&next, pBlob, nBlob);
  if( rc==SQLITE_OK ) rc = csCopySequences(pStore, &aSequences, &nSequences);
  if( rc==SQLITE_OK ){
    csInstallSequences(&next, aSequences, nSequences);
    aSequences = 0;
  }
  if( rc==SQLITE_OK && zRef[0]!=':' && !remoteScopedTagName(zRef) ){
    rc = chunkStoreFindBranch(&next, zRef, &head);
    if( rc==SQLITE_OK ) rc = doltliteCommitQueueInit(&queue, &head);
    if( rc==SQLITE_OK ) rc = prollyHashSetInit(&catalogs, 64);
    if( rc==SQLITE_OK ) rc = prollyCacheInit(&cache, 1024*1024);
    for(i=0; i<pStore->refs.nBranches && rc==SQLITE_OK; i++){
      rc = prollyHashSetAdd(&queue.visited, &pStore->refs.aBranches[i].commitHash);
    }
    while( rc==SQLITE_OK ){
      DoltliteCommit commit;
      int has;
      rc = doltliteCommitQueueNext(&queue, &head, &has);
      if( rc!=SQLITE_OK || !has ) break;
      memset(&commit, 0, sizeof(commit));
      {
        u8 *pData = 0;
        int nData = 0;
        rc = chunkStoreGet(pStore, &head, &pData, &nData);
        if( rc==SQLITE_OK ) rc = doltliteCommitDeserialize(pData, nData, &commit);
        sqlite3_free(pData);
      }
      if( rc==SQLITE_OK
       && !prollyHashSetContains(&catalogs, &commit.catalogHash) ){
        rc = prollyHashSetAdd(&catalogs, &commit.catalogHash);
        if( rc==SQLITE_OK ){
          rc = remoteCatalogSequences(pStore, &next, &cache, &commit.catalogHash);
        }
      }
      if( rc==SQLITE_OK ) rc = doltliteCommitQueueEnqueueParents(&queue, &commit);
      doltliteCommitClear(&commit);
    }
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreSerializeRefsToBlob(&next, &pNextBlob, &nNextBlob);
  }
  if( rc==SQLITE_OK ) rc = chunkStoreInstallRefsBlob(pStore, pNextBlob, nNextBlob);
  sqlite3_free(pNextBlob);
  csFreeSequenceArray(aSequences, nSequences);
  prollyCacheFree(&cache);
  prollyHashSetFree(&catalogs);
  doltliteCommitQueueClear(&queue);
  chunkStoreClose(&next);
  return rc;
}

int doltliteValidateScopedRefsUpdate(
  ChunkStore *pStore, const u8 *pBlob, int nBlob,
  const char *zRef, int bForce, int *pbMissing
){
  return remoteValidateScopedRefsUpdate(pStore, &pStore->refs, pBlob, nBlob,
                                       zRef, bForce, pbMissing);
}

static const TagRef *remoteFindTag(ChunkStore *pRefs, const char *zTag){
  int i = csFindNamedRef(pRefs->refs.aTags, pRefs->refs.nTags,
                         (int)sizeof(TagRef), zTag);
  return i>=0 ? &pRefs->refs.aTags[i] : 0;
}

static int remoteCopyRefsStore(ChunkStore *pSrc, ChunkStore *pDst){
  u8 *pBlob = 0;
  int nBlob = 0;
  int rc = chunkStoreSerializeRefsToBlob(pSrc, &pBlob, &nBlob);
  if( rc==SQLITE_OK ){
    rc = chunkStoreLoadRefsFromBlob(pDst, pBlob, nBlob);
  }
  sqlite3_free(pBlob);
  return rc;
}

int doltliteMergeScopedRefsUpdate(
  ChunkStore *pStore, const ProllyHash *pExpectedRefsHash,
  const u8 *pBlob, int nBlob, const char *zRef, int bForce,
  u8 **ppMerged, int *pnMerged, int *pbMissing
){
  ChunkStore base, incoming, merged;
  SavedRefsState local;
  u8 *pBaseBlob = 0;
  int nBaseBlob = 0;
  int rc;
  const char *zTag = remoteScopedTagName(zRef + (zRef[0]==':'));

  PROLLY_ASSERT_STORE_GRAPH_LOCKED(pStore);
  *ppMerged = 0;
  *pnMerged = 0;
  memset(&base, 0, sizeof(base));
  memset(&incoming, 0, sizeof(incoming));
  memset(&merged, 0, sizeof(merged));
  if( !prollyHashIsEmpty(pExpectedRefsHash) ){
    rc = chunkStoreGetRefsBlob(pStore, pExpectedRefsHash, &pBaseBlob,
                               &nBaseBlob);
    if( rc==SQLITE_NOTFOUND ){
      remoteClearStoreMissingErrors(pStore);
      rc = SQLITE_BUSY_SNAPSHOT;
    }
    if( rc!=SQLITE_OK ) goto done;
    rc = chunkStoreLoadRefsFromBlob(&base, pBaseBlob, nBaseBlob);
    if( rc!=SQLITE_OK ) goto done;
  }
  rc = remoteValidateScopedRefsUpdate(pStore, &base.refs, pBlob, nBlob,
                                     zRef, bForce, pbMissing);
  if( rc!=SQLITE_OK ) goto done;
  if( zTag ){
    const TagRef *pBaseTag = remoteFindTag(&base, zTag);
    const TagRef *pCurrentTag = remoteFindTag(pStore, zTag);
    if( !scopedOptTagEq(pBaseTag, pCurrentTag) ){
      rc = SQLITE_BUSY_SNAPSHOT;
      goto done;
    }
  }else{
    const char *zBranch = zRef + (zRef[0]==':');
    ProllyHash baseCommit = {{0}}, currentCommit = {{0}};
    ProllyHash baseWs = {{0}}, currentWs = {{0}};
    int baseExists = chunkStoreFindBranch(&base, zBranch, &baseCommit)==SQLITE_OK;
    int currentExists = chunkStoreFindBranch(pStore, zBranch, &currentCommit)==SQLITE_OK;
    chunkStoreGetBranchWorkingSet(&base, zBranch, &baseWs);
    chunkStoreGetBranchWorkingSet(pStore, zBranch, &currentWs);
    if( baseExists!=currentExists
     || prollyHashCompare(&baseCommit, &currentCommit)!=0
     || prollyHashCompare(&baseWs, &currentWs)!=0 ){
      rc = SQLITE_BUSY_SNAPSHOT;
      goto done;
    }
  }
  rc = chunkStoreLoadRefsFromBlob(&incoming, pBlob, nBlob);
  if( rc==SQLITE_OK ) rc = remoteCopyRefsStore(pStore, &merged);
  if( rc==SQLITE_OK ){
    csCaptureSavedRefsState(&incoming, &local);
    rc = csMergeSavedRefsOntoDisk(&merged, &local, &base.refs);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreSerializeRefsToBlob(&merged, ppMerged, pnMerged);
  }

done:
  sqlite3_free(pBaseBlob);
  chunkStoreClose(&base);
  chunkStoreClose(&incoming);
  chunkStoreClose(&merged);
  return rc;
}

static int remoteSequencesWouldAdvance(
  ChunkStore *pLocal,
  ChunkStore *pRemoteRefs,
  int *pWouldAdvance
){
  int iSeq;
  const SequenceRef *aRemSeq = 0;
  int nRemSeq = 0;

  *pWouldAdvance = 0;
  refsTableGetSequences(&pRemoteRefs->refs, &nRemSeq, &aRemSeq);
  for(iSeq=0; iSeq<nRemSeq; iSeq++){
    if( aRemSeq[iSeq].zTableName
     && aRemSeq[iSeq].iSeq >
        chunkStoreGetSequenceValue(pLocal, aRemSeq[iSeq].zTableName) ){
      *pWouldAdvance = 1;
      break;
    }
  }
  return SQLITE_OK;
}

static int remoteTagTargetAvailable(
  ChunkStore *pLocal,
  const ProllyHash *pCommit,
  int *pAvailable
){
  u8 *pData = 0;
  int nData = 0;
  int rc;

  *pAvailable = 0;
  if( !chunkStoreSourceEnabled(pLocal) ){
    int has = 0;
    rc = chunkStoreHas(pLocal, pCommit, &has);
    if( rc!=SQLITE_OK || !has ) return rc;
  }
  rc = chunkStoreGet(pLocal, pCommit, &pData, &nData);
  if( rc==SQLITE_NOTFOUND ){
    remoteClearStoreMissingErrors(pLocal);
    return SQLITE_OK;
  }
  if( rc==SQLITE_OK ){
    if( doltliteClassifyChunk(pData, nData)!=CHUNK_COMMIT ){
      rc = SQLITE_CORRUPT;
    }else{
      *pAvailable = 1;
    }
  }
  sqlite3_free(pData);
  return rc;
}

static int remoteTagsWouldInstall(
  ChunkStore *pLocal,
  ChunkStore *pRemoteRefs,
  int *pWouldInstall
){
  const TagRef *aRemoteTag = 0;
  int nRemoteTag = 0;
  int i;
  int rc;

  *pWouldInstall = 0;
  refsTableGetTags(&pRemoteRefs->refs, &nRemoteTag, &aRemoteTag);
  for(i=0; i<nRemoteTag; i++){
    const TagRef *pLocalTag = remoteFindTag(pLocal, aRemoteTag[i].zName);
    int available = 0;
    if( pLocalTag && scopedTagEq(pLocalTag, &aRemoteTag[i]) ) continue;
    rc = remoteTagTargetAvailable(
        pLocal, &aRemoteTag[i].commitHash, &available);
    if( rc!=SQLITE_OK ) return rc;
    if( available ){
      *pWouldInstall = 1;
      break;
    }
  }
  return SQLITE_OK;
}

/* Load remote refs into *pRefs (computing *pExpectedRefsHash if non-NULL,
** and optionally returning the raw blob via ppRefsData/pnRefsData).
** SQLITE_NOTFOUND leaves *pRefs empty and returns SQLITE_OK. */
static int remoteLoadRefsWithHash(
  DoltliteRemote *pRemote,
  ChunkStore *pRefs,
  ProllyHash *pExpectedRefsHash,
  u8 **ppRefsData,
  int *pnRefsData
){
  u8 *refsData = 0;
  int nRefsData = 0;
  int rc;

  memset(pRefs, 0, sizeof(*pRefs));
  if( pExpectedRefsHash ) memset(pExpectedRefsHash, 0, sizeof(*pExpectedRefsHash));
  if( ppRefsData ) *ppRefsData = 0;
  if( pnRefsData ) *pnRefsData = 0;
  rc = pRemote->xGetRefs(pRemote, &refsData, &nRefsData);
  if( rc==SQLITE_NOTFOUND ){
    rc = SQLITE_OK;
  }else if( rc==SQLITE_OK && refsData && nRefsData>0 ){
    if( pExpectedRefsHash ){
      rc = chunkStoreRefsAddress(refsData, nRefsData, pExpectedRefsHash);
    }
    if( rc==SQLITE_OK ){
      rc = chunkStoreLoadRefsFromBlob(pRefs, refsData, nRefsData);
    }
  }
  if( rc==SQLITE_OK && ppRefsData && pnRefsData ){
    *ppRefsData = refsData;
    *pnRefsData = nRefsData;
  }else{
    sqlite3_free(refsData);
  }
  return rc;
}

static void remotePushRetryDelay(int attempt){
  if( attempt ){
    u8 jitter;
    int delay = attempt<5 ? 5 << attempt : 100;
    sqlite3_randomness(1, &jitter);
    sqlite3_sleep(delay + jitter%delay);
  }
}

/* zRef names the remote branch (":name" deletes it). pSrcCommit, when set,
** is that commit. Otherwise zLocal, or zRef, is the local branch pushed. */
int doltlitePushAs(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  const char *zLocal,
  const char *zRef,
  int bForce,
  const ProllyHash *pSrcCommit,
  const ProllyHash *pExpectedTip
){
  const int bDelete = zRef[0]==':';
  const char *zBranch = zRef + bDelete;
  ProllyHash localCommit = {{0}};
  ProllyHash originalCommit = {{0}};
  int originalExists = 0;
  int attempt;
  int rc;

  if( !zBranch[0] ) return SQLITE_MISUSE;
  if( pExpectedTip ) bForce = 1;
  if( !bDelete ){
    if( pSrcCommit ){
      memcpy(&localCommit, pSrcCommit, sizeof(localCommit));
    }else{
      rc = chunkStoreFindBranch(pLocal, zLocal ? zLocal : zBranch, &localCommit);
      if( rc!=SQLITE_OK ) return SQLITE_ERROR;
    }
  }

  for(attempt=0; attempt<64; attempt++){
    ChunkStore refs;
    ProllyHash remoteCommit = {{0}};
    ProllyHash expectedRefsHash = {{0}};
    ProllyHashSet leaves;
    u8 *refsData = 0;
    int nRefsData = 0;
    int bHaveLeaves = 0;
    int exists;
    int noOp;
    memset(&leaves, 0, sizeof(leaves));
    remotePushRetryDelay(attempt);
    rc = remoteLoadRefsWithHash(pRemote, &refs, &expectedRefsHash,
                                &refsData, &nRefsData);
    if( rc!=SQLITE_OK ) goto push_done;
    exists = chunkStoreFindBranch(&refs, zBranch, &remoteCommit)==SQLITE_OK;
    noOp = !bDelete && exists
        && prollyHashCompare(&remoteCommit, &localCommit)==0;
    if( attempt==0 ){
      originalExists = exists;
      originalCommit = remoteCommit;
      if( pExpectedTip && !noOp
       && prollyHashCompare(&remoteCommit, pExpectedTip)!=0 ){
        rc = SQLITE_MISMATCH;
        goto push_done;
      }
      if( bDelete && !exists ){
        rc = SQLITE_NOTFOUND;
        goto push_done;
      }
      if( !bDelete && exists && !bForce && !noOp
       && !prollyHashIsEmpty(&remoteCommit) ){
        int isAnc = 0;
        rc = syncIsAncestor(pLocal, &remoteCommit, &localCommit, &isAnc, 0);
        if( rc==SQLITE_OK && !isAnc ) rc = SQLITE_CONSTRAINT;
        if( rc!=SQLITE_OK ) goto push_done;
      }
    }else if( exists!=originalExists
           || prollyHashCompare(&remoteCommit, &originalCommit)!=0 ){
      sqlite3_free(refsData);
      chunkStoreClose(&refs);
      return pExpectedTip ? SQLITE_MISMATCH : SQLITE_BUSY_SNAPSHOT;
    }
    if( noOp ){
      rc = pRemote->xCheckRefsIf(pRemote, &expectedRefsHash, zRef, bForce,
                                  refsData, nRefsData);
      goto push_done;
    }
    sqlite3_free(refsData);
    refsData = 0;
    if( bDelete ){
      if( strcmp(zBranch, scopedDefaultBranch(&refs.refs))==0 ){
        rc = SQLITE_CONSTRAINT;
        goto push_done;
      }
      rc = chunkStoreDeleteBranch(&refs, zBranch);
    }else{
      DoltliteRemote *pLocalSrc = doltliteLocalAsRemote(pLocal, pRemote);
      const SequenceRef *aSeq = 0;
      ProllyHash emptyWs = {{0}};
      int nSeq = 0;
      int i;
      if( !pLocalSrc ){
        rc = SQLITE_NOMEM;
        goto push_done;
      }
      rc = prollyHashSetInit(&leaves, 1024);
      if( rc==SQLITE_OK ){
        bHaveLeaves = 1;
        rc = syncChunks(pLocalSrc, pRemote, &localCommit, 1, &refs, &leaves);
      }
      pLocalSrc->xClose(pLocalSrc);
      if( rc!=SQLITE_OK ) goto push_done;
      {
        const char *zCur = scopedDefaultBranch(&refs.refs);
        const char *zNewDefault =
            remotePushedDefault(&refs.refs, zBranch, !exists);
        if( !scopedSameText(zNewDefault, zCur) ){
          rc = chunkStoreSetDefaultBranch(&refs, zNewDefault);
          if( rc==SQLITE_OK ) refs.refs.bDefaultExplicit = 0;
        }
      }
      if( rc==SQLITE_OK ){
        rc = exists ? chunkStoreUpdateBranch(&refs, zBranch, &localCommit)
                    : chunkStoreAddBranch(&refs, zBranch, &localCommit);
      }
      if( rc==SQLITE_OK ){
        rc = chunkStoreSetBranchWorkingSet(&refs, zBranch, &emptyWs);
      }
      refsTableGetSequences(&pLocal->refs, &nSeq, &aSeq);
      for(i=0; i<nSeq && rc==SQLITE_OK; i++){
        rc = chunkStoreBumpSequence(&refs, aSeq[i].zTableName, aSeq[i].iSeq);
      }
    }
    if( rc==SQLITE_OK ){
      rc = chunkStoreSerializeRefsToBlob(&refs, &refsData, &nRefsData);
    }
    if( rc==SQLITE_OK ){
      pRemote->pSyncedLeaves = bHaveLeaves ? &leaves : 0;
      rc = pRemote->xSetRefsIf(pRemote, &expectedRefsHash, zRef, bForce,
                                refsData, nRefsData);
      pRemote->pSyncedLeaves = 0;
    }
    if( rc==SQLITE_OK ){
      doltliteTestCrashFinalize("push");
      rc = pRemote->xCommit(pRemote);
    }

push_done:
    prollyHashSetFree(&leaves);
    sqlite3_free(refsData);
    chunkStoreClose(&refs);
    if( rc!=SQLITE_BUSY_SNAPSHOT ) return rc;
  }
  return SQLITE_BUSY_SNAPSHOT;
}

static int remoteTagPublishRefs(
  DoltliteRemote *pRemote,
  ChunkStore *pNextRefs,
  const ProllyHash *pExpectedRefsHash,
  const char *zTagName,
  int bDelete
){
  u8 *newRefs = 0;
  char *zScope = 0;
  int nNewRefs = 0;
  int rc;

  rc = chunkStoreSerializeRefsToBlob(pNextRefs, &newRefs, &nNewRefs);
  if( rc==SQLITE_OK ){
    zScope = sqlite3_mprintf("%s%s%s", bDelete ? ":" : "",
                             REMOTE_TAG_SCOPE_PREFIX, zTagName);
    if( !zScope ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ){
    if( pRemote->xSetRefsIf ){
      rc = pRemote->xSetRefsIf(
          pRemote, pExpectedRefsHash, zScope, 1, newRefs, nNewRefs);
    }else{
      rc = pRemote->xSetRefs(pRemote, zScope, 1, newRefs, nNewRefs);
    }
  }
  if( rc==SQLITE_OK ){
    doltliteTestCrashFinalize("push");
    rc = pRemote->xCommit(pRemote);
  }
  sqlite3_free(zScope);
  sqlite3_free(newRefs);
  return rc;
}

static int remoteUpdateTag(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  const char *zTag,
  int bDelete,
  int bLease
){
  const TagRef *pOriginalTag;
  const char *zTagName = zTag;
  TagRef localTag;
  ChunkStore originalRefs;
  int attempt;
  int rc;

  memset(&localTag, 0, sizeof(localTag));
  memset(&originalRefs, 0, sizeof(originalRefs));
  if( !bDelete ){
    const TagRef *pLocalTag = remoteFindTag(pLocal, zTag);
    if( !pLocalTag ) return SQLITE_NOTFOUND;
    localTag.zName = sqlite3_mprintf("%s", pLocalTag->zName ? pLocalTag->zName : zTag);
    localTag.zTagger = sqlite3_mprintf("%s", pLocalTag->zTagger ? pLocalTag->zTagger : "");
    localTag.zEmail = sqlite3_mprintf("%s", pLocalTag->zEmail ? pLocalTag->zEmail : "");
    localTag.zMessage = sqlite3_mprintf("%s", pLocalTag->zMessage ? pLocalTag->zMessage : "");
    if( !localTag.zName || !localTag.zTagger || !localTag.zEmail || !localTag.zMessage ){
      rc = SQLITE_NOMEM;
      goto tag_done;
    }
    memcpy(&localTag.commitHash, &pLocalTag->commitHash, sizeof(localTag.commitHash));
    localTag.timestamp = pLocalTag->timestamp;
    zTagName = localTag.zName;
  }

  rc = remoteLoadRefsWithHash(pRemote, &originalRefs, 0, 0, 0);
  if( rc!=SQLITE_OK ) goto tag_done;
  pOriginalTag = remoteFindTag(&originalRefs, zTagName);
  if( bDelete ){
    if( bLease ){
      rc = pOriginalTag ? SQLITE_MISMATCH : SQLITE_OK;
      goto tag_done;
    }
    if( !pOriginalTag ){
      rc = SQLITE_NOTFOUND;
      goto tag_done;
    }
  }else{
    if( pOriginalTag && scopedTagEq(&localTag, pOriginalTag) ){
      goto tag_done;
    }
    if( bLease && pOriginalTag ){
      rc = SQLITE_MISMATCH;
      goto tag_done;
    }
  }

  for(attempt=0; attempt<64; attempt++){
    ChunkStore nextRefs;
    const TagRef *pCurrentTag;
    ProllyHash expectedRefsHash;
    ProllyHashSet leaves;
    int bHaveLeaves = 0;
    int targetChanged = 0;

    remotePushRetryDelay(attempt);
    memset(&nextRefs, 0, sizeof(nextRefs));
    memset(&leaves, 0, sizeof(leaves));
    rc = SQLITE_OK;
    if( !bDelete ){
      DoltliteRemote *pLocalSrc = doltliteLocalAsRemote(pLocal, pRemote);
      if( !pLocalSrc ){
        rc = SQLITE_NOMEM;
        break;
      }
      rc = prollyHashSetInit(&leaves, 1024);
      if( rc==SQLITE_OK ){
        bHaveLeaves = 1;
        rc = syncChunks(pLocalSrc, pRemote, &localTag.commitHash, 1,
                        &originalRefs, &leaves);
      }
      pLocalSrc->xClose(pLocalSrc);
    }
    if( rc==SQLITE_OK ){
      rc = remoteLoadRefsWithHash(pRemote, &nextRefs, &expectedRefsHash, 0, 0);
    }
    if( rc==SQLITE_OK ){
      pCurrentTag = remoteFindTag(&nextRefs, zTagName);
      if( !scopedOptTagEq(pOriginalTag, pCurrentTag) ){
        targetChanged = 1;
        if( bDelete ){
          rc = pCurrentTag ? SQLITE_BUSY_SNAPSHOT : SQLITE_NOTFOUND;
        }else{
          rc = bLease ? SQLITE_MISMATCH : SQLITE_BUSY_SNAPSHOT;
        }
      }else{
        if( pCurrentTag ) rc = chunkStoreDeleteTag(&nextRefs, zTagName);
        if( !bDelete && rc==SQLITE_OK ){
          rc = chunkStoreAddTagFull(
              &nextRefs, localTag.zName, &localTag.commitHash,
              localTag.zTagger, localTag.zEmail,
              localTag.timestamp, localTag.zMessage);
        }
        if( rc==SQLITE_OK ){
          pRemote->pSyncedLeaves = bHaveLeaves ? &leaves : 0;
          rc = remoteTagPublishRefs(pRemote, &nextRefs, &expectedRefsHash,
                                    zTagName, bDelete);
          pRemote->pSyncedLeaves = 0;
        }
      }
    }
    prollyHashSetFree(&leaves);
    chunkStoreClose(&nextRefs);
    if( rc!=SQLITE_BUSY_SNAPSHOT || targetChanged ) break;
  }

tag_done:
  sqlite3_free(localTag.zName);
  sqlite3_free(localTag.zTagger);
  sqlite3_free(localTag.zEmail);
  sqlite3_free(localTag.zMessage);
  chunkStoreClose(&originalRefs);
  return rc;
}

int doltlitePushTag(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  const char *zTag,
  int bLease
){
  return remoteUpdateTag(pLocal, pRemote, zTag, 0, bLease);
}

/* Delete tag zTag from the remote. As in doltlitePushTag, the refs update is
** a compare-and-swap scoped to the tag: it is retried when other refs change
** and refused when the tag itself moves. SQLITE_NOTFOUND if the remote has no
** such tag. */
int doltliteDeleteRemoteTag(
  DoltliteRemote *pRemote,
  const char *zTag,
  int bLease
){
  return remoteUpdateTag(0, pRemote, zTag, 1, bLease);
}

static int installFetchedRefs(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  ChunkStore *pRemoteRefs,
  const char *zRemoteName,
  const char *zBranch,
  const ProllyHash *pRemoteCommit,
  int bSkipGraphValidation,
  ProllyHashSet *pLeaves,
  int bHasSeen,
  const ProllyHash *pSeenCommit,
  int *pSettled
){
  ChunkStore nextRefs;
  SavedRefsState savedRefs;
  RemoteWsMaskGuard wsMask;
  ProllyHash oldRefsHash;
  ProllyHash oldCommittedRefsHash;
  ProllyHash currentTracking;
  u8 *nextData = 0;
  int nNextData = 0;
  const SequenceRef *aRemSeq = 0;
  const TagRef *aRemTag = 0;
  int nRemSeq = 0;
  int nRemTag = 0;
  int refsDetached = 0;
  int locked = 0;
  int updateTracking;
  int commitRefs;
  int descends;
  int ahead;
  int findRc;
  int i;
  int rc;

  memset(&nextRefs, 0, sizeof(nextRefs));
  memset(&savedRefs, 0, sizeof(savedRefs));
  memset(&wsMask, 0, sizeof(wsMask));
  memset(&currentTracking, 0, sizeof(currentTracking));
  updateTracking = 0;
  commitRefs = 0;
  if( pSettled ) *pSettled = 0;

  rc = localLockWithBusy(pRemote, pLocal);
  if( rc==SQLITE_OK ){
    locked = 1;
    rc = chunkStoreForceRefresh(pLocal);
  }
  if( rc==SQLITE_OK && bSkipGraphValidation
   && !chunkStoreOriginSourceEnabled(pLocal) ){
    bSkipGraphValidation = 0;
  }
  if( rc==SQLITE_OK && !bSkipGraphValidation
   && !(pRemote->pValidatedStore==pLocal
        && pRemote->validatedReloadGen==pLocal->reloadGen
        && prollyHashCompare(&pRemote->validatedCommit, pRemoteCommit)==0) ){
    /* Nothing roots synced chunks until this tracking ref lands. A gc in that
    ** window collects the fetch; installing then wedges later connections. */
    rc = pLeaves
       ? doltliteValidateFetchedGraphWithLeaves(
             pLocal, pRemoteCommit, zRemoteName, zBranch, pLeaves)
       : remoteValidateFetchedGraph(
             pLocal, pRemoteCommit, zRemoteName, zBranch);
    if( rc==SQLITE_OK ){
      pRemote->pValidatedStore = pLocal;
      pRemote->validatedCommit = *pRemoteCommit;
      pRemote->validatedReloadGen = pLocal->reloadGen;
    }else if( rc==SQLITE_NOTFOUND || rc==SQLITE_CORRUPT ){
      /* The miss also recorded a missing-chunk error on the origin source,
      ** which would report a healthy store as corrupt. */
      remoteClearStoreMissingErrors(pLocal);
      rc = SQLITE_BUSY_SNAPSHOT;
    }
  }
  if( rc==SQLITE_OK ) rc = remoteMaskWorkingSets(pLocal, &wsMask);
  if( rc==SQLITE_OK ){
    rc = doltliteCheckLandingWorkingSetConflicts(pLocal);
  }
  if( rc==SQLITE_OK ) rc = remoteCopyRefsStore(pLocal, &nextRefs);
  if( rc==SQLITE_OK ){
    refsTableGetSequences(&pRemoteRefs->refs, &nRemSeq, &aRemSeq);
    for(i=0; i<nRemSeq && rc==SQLITE_OK; i++){
      if( aRemSeq[i].zTableName ){
        rc = chunkStoreBumpSequence(
            &nextRefs, aRemSeq[i].zTableName, aRemSeq[i].iSeq);
      }
    }
  }
  if( rc==SQLITE_OK ){
    refsTableGetTags(&pRemoteRefs->refs, &nRemTag, &aRemTag);
    for(i=0; i<nRemTag && rc==SQLITE_OK; i++){
      int available = 0;
      const TagRef *pLocalTag = remoteFindTag(&nextRefs, aRemTag[i].zName);
      if( pLocalTag && scopedTagEq(pLocalTag, &aRemTag[i]) ) continue;
      rc = remoteTagTargetAvailable(
          pLocal, &aRemTag[i].commitHash, &available);
      if( rc==SQLITE_OK && available && pLocalTag ){
        rc = chunkStoreDeleteTag(&nextRefs, aRemTag[i].zName);
      }
      if( rc==SQLITE_OK && available ){
        rc = chunkStoreAddTagFull(
            &nextRefs, aRemTag[i].zName, &aRemTag[i].commitHash,
            aRemTag[i].zTagger, aRemTag[i].zEmail,
            aRemTag[i].timestamp, aRemTag[i].zMessage);
      }
    }
  }
  if( rc==SQLITE_OK ){
    findRc = chunkStoreFindTracking(
        &nextRefs, zRemoteName, zBranch, &currentTracking);
    if( findRc==SQLITE_NOTFOUND ){
      updateTracking = 1;
      commitRefs = 1;
      if( pSettled ) *pSettled = 1;
    }else if( findRc!=SQLITE_OK ){
      rc = findRc;
    }else if( prollyHashCompare(&currentTracking, pRemoteCommit)==0
           || (bHasSeen && pSeenCommit
               && prollyHashCompare(&currentTracking, pSeenCommit)==0) ){
      /* Still the commit this fetch observed, or already at the fetched
      ** tip. A remote reset installs when nobody else moved the ref. */
      updateTracking = 1;
      commitRefs = 1;
      if( pSettled ) *pSettled = 1;
    }else{
      descends = 0;
      rc = syncIsAncestor(
          pLocal, &currentTracking, pRemoteCommit, &descends, 0);
      if( rc==SQLITE_NOTFOUND ){
        remoteClearStoreMissingErrors(pLocal);
        rc = SQLITE_OK;
      }
      if( rc==SQLITE_OK && descends ){
        updateTracking = 1;
        commitRefs = 1;
        if( pSettled ) *pSettled = 1;
      }else if( rc==SQLITE_OK ){
        ahead = 0;
        rc = syncIsAncestor(
            pLocal, pRemoteCommit, &currentTracking, &ahead, 0);
        if( rc==SQLITE_NOTFOUND ){
          remoteClearStoreMissingErrors(pLocal);
          rc = SQLITE_OK;
        }
        if( rc==SQLITE_OK && ahead ){
          /* The tracking ref moved past this fetch. Do not commit the
          ** older refs snapshot, or its tags and sequences would follow. */
          if( pSettled ) *pSettled = 1;
        }else if( rc==SQLITE_OK ){
          /* Diverged. The caller re-reads the remote and tries again. */
          if( pSettled ) *pSettled = 0;
        }
      }
    }
  }
  if( rc==SQLITE_OK && updateTracking ){
    rc = chunkStoreUpdateTracking(
        &nextRefs, zRemoteName, zBranch, pRemoteCommit);
  }
  if( rc==SQLITE_OK && commitRefs ){
    rc = chunkStoreSerializeRefsToBlob(&nextRefs, &nextData, &nNextData);
  }
  if( rc==SQLITE_OK && commitRefs ){
    memcpy(&oldRefsHash, refsTableGetHash(&pLocal->refs),
           sizeof(oldRefsHash));
    memcpy(&oldCommittedRefsHash, &pLocal->refs.committedRefsHash,
           sizeof(oldCommittedRefsHash));
    csDetachSavedRefsState(pLocal, &savedRefs);
    refsDetached = 1;
    rc = chunkStoreInstallRefsBlob(pLocal, nextData, nNextData);
  }
  if( rc==SQLITE_OK && commitRefs ){
    rc = doltliteRemoteInterrupted(pRemote) ? SQLITE_INTERRUPT
         : chunkStoreCommit(pLocal);
    if( rc==SQLITE_OK ) doltliteRemoteInstalled(pRemote);
  }

  if( refsDetached ){
    if( rc==SQLITE_OK ){
      csFreeSavedRefsState(&savedRefs);
    }else{
      chunkStoreRollback(pLocal);
      csFreeRefsState(pLocal);
      csRestoreSavedRefsState(pLocal, &savedRefs);
      memcpy(&pLocal->refs.refsHash, &oldRefsHash, sizeof(oldRefsHash));
      memcpy(&pLocal->refs.committedRefsHash, &oldCommittedRefsHash,
             sizeof(oldCommittedRefsHash));
    }
  }
  if( remoteFinishWorkingSetMask(pLocal, &wsMask, rc==SQLITE_OK && commitRefs) ){
    rc = chunkStoreSerializeRefs(pLocal);
  }
  if( locked ) chunkStoreUnlock(pLocal);
  chunkStoreClose(&nextRefs);
  sqlite3_free(nextData);
  return rc;
}

/* Fetch remote branch zBranch into the tracking ref zRemoteName/zTrack.
** A tracking ref that diverged during the download is re-read. A commit
** the ref has already moved past is left in place. */
int doltliteFetchInto(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  const char *zRemoteName,
  const char *zBranch,
  const char *zTrack,
  int *pbMissingBranch
){
  int attempt;
  int rc;

  pRemote->zMissingChunkError[0] = 0;
  if( pbMissingBranch ) *pbMissingBranch = 0;
  rc = SQLITE_OK;
  for(attempt=0; attempt<8; attempt++){
    u8 *refsData = 0;
    int nRefsData = 0;
    ProllyHash remoteCommit;
    ProllyHash trackingCommit;
    ProllyHashSet leaves;
    DoltliteRemote *pLocalDst = 0;
    ChunkStore remoteRefs;
    int bHaveLeaves = 0;
    int bLazyOrigin;
    int bHasSeen;
    int settled;

    memset(&remoteCommit, 0, sizeof(remoteCommit));
    memset(&trackingCommit, 0, sizeof(trackingCommit));
    memset(&leaves, 0, sizeof(leaves));
    memset(&remoteRefs, 0, sizeof(remoteRefs));
    bLazyOrigin = chunkStoreOriginSourceEnabled(pLocal)
               && strcmp(zRemoteName, "origin")==0;
    bHasSeen = 0;
    settled = 0;

    rc = pRemote->xGetRefs(pRemote, &refsData, &nRefsData);
    if( rc!=SQLITE_OK ) return rc;

    rc = chunkStoreLoadRefsFromBlob(&remoteRefs, refsData, nRefsData);
    sqlite3_free(refsData);
    if( rc==SQLITE_OK ){
      rc = chunkStoreFindBranch(&remoteRefs, zBranch, &remoteCommit);
      if( rc==SQLITE_NOTFOUND && pbMissingBranch ) *pbMissingBranch = 1;
    }
    if( rc!=SQLITE_OK ){
      chunkStoreClose(&remoteRefs);
      return rc==SQLITE_NOTFOUND ? SQLITE_NOTFOUND : rc;
    }

    if( prollyHashIsEmpty(&remoteCommit) ){
      if( pbMissingBranch ) *pbMissingBranch = 1;
      chunkStoreClose(&remoteRefs);
      return SQLITE_NOTFOUND;
    }

    rc = chunkStoreFindTracking(pLocal, zRemoteName, zTrack, &trackingCommit);
    if( rc==SQLITE_OK ){
      bHasSeen = 1;
      if( prollyHashCompare(&trackingCommit, &remoteCommit)==0 ){
        int seqWouldAdvance = 0;
        int tagWouldInstall = 0;
        rc = remoteSequencesWouldAdvance(pLocal, &remoteRefs, &seqWouldAdvance);
        if( rc!=SQLITE_OK ){
          chunkStoreClose(&remoteRefs);
          return rc;
        }
        rc = remoteTagsWouldInstall(pLocal, &remoteRefs, &tagWouldInstall);
        if( rc!=SQLITE_OK ){
          chunkStoreClose(&remoteRefs);
          return rc;
        }
        if( !seqWouldAdvance && !tagWouldInstall ){
          chunkStoreClose(&remoteRefs);
          return SQLITE_OK;
        }
      }
    }else if( rc!=SQLITE_NOTFOUND ){
      chunkStoreClose(&remoteRefs);
      return rc;
    }

    if( !bLazyOrigin ){
      pLocalDst = doltliteLocalAsRemote(pLocal, pRemote);
      if( !pLocalDst ){
        chunkStoreClose(&remoteRefs);
        return SQLITE_NOMEM;
      }

      rc = prollyHashSetInit(&leaves, 1024);
      if( rc==SQLITE_OK ){
        bHaveLeaves = 1;
        pLocalDst->pSyncedLeaves = &leaves;
        rc = doltliteSyncChunks(pRemote, pLocalDst, &remoteCommit, 1);
        pLocalDst->pSyncedLeaves = 0;
      }

      if( rc==SQLITE_OK ) rc = pLocalDst->xCommit(pLocalDst);
      pLocalDst->xClose(pLocalDst);
    }else{
      rc = SQLITE_OK;
    }
    if( rc==SQLITE_OK ){
      doltliteTestRunBeforeRefInstallHook();
      rc = installFetchedRefs(
          pLocal, pRemote, &remoteRefs, zRemoteName, zTrack,
          &remoteCommit, bLazyOrigin, bHaveLeaves ? &leaves : 0,
          bHasSeen, bHasSeen ? &trackingCommit : 0, &settled);
    }

    prollyHashSetFree(&leaves);
    chunkStoreClose(&remoteRefs);
    if( rc!=SQLITE_OK || settled ) return rc;
  }
  return SQLITE_BUSY_SNAPSHOT;
}

/* A single-branch clone keeps one local branch: zKeep when that name is a
** branch, otherwise the default. Every other clone keeps the default and
** zKeep. */
static int cloneBranchKept(
  const char *zName,
  const char *zDefault,
  const char *zKeep,
  int bKeepIsBranch,
  int bSingle
){
  if( bSingle ){
    if( bKeepIsBranch ) return strcmp(zName, zKeep)==0;
    return zDefault && strcmp(zName, zDefault)==0;
  }
  if( zDefault && strcmp(zName, zDefault)==0 ) return 1;
  if( bKeepIsBranch && strcmp(zName, zKeep)==0 ) return 1;
  return 0;
}

static int cloneKeepBaseLen(const char *zKeep){
  int nBase;
  if( !zKeep ) return 0;
  nBase = (int)strlen(zKeep);
  for(;;){
    int q = nBase;
    while( q>0 && zKeep[q-1]>='0' && zKeep[q-1]<='9' ) q--;
    if( q>0 && (zKeep[q-1]=='~' || zKeep[q-1]=='^') ){
      nBase = q - 1;
    }else{
      break;
    }
  }
  return nBase;
}

static int remotePrepareCloneRefs(
  ChunkStore *pStore,
  const char *zUrl,
  const char *zKeep,
  const char *zRemoteName,
  int bSingle
){
  const BranchRef *aBranch;
  char *zKeepOwned = 0;
  int nBranch;
  int rc;
  int i;
  int bKeepIsBranch;

  if( !zRemoteName || !zRemoteName[0] ) zRemoteName = "origin";
  if( zKeep && zKeep[0] ){
    int nKeep = (int)strlen(zKeep);
    int nBase = cloneKeepBaseLen(zKeep);
    if( nBase>0 && nBase<nKeep ){
      zKeepOwned = sqlite3_mprintf("%.*s", nBase, zKeep);
      if( !zKeepOwned ) return SQLITE_NOMEM;
      zKeep = zKeepOwned;
    }
  }
  csFreeRemotes(pStore);
  csFreeUpstreams(pStore);
  csFreeTracking(pStore);
  rc = chunkStoreAddRemote(pStore, zRemoteName, zUrl);
  bKeepIsBranch = zKeep && zKeep[0]
               && chunkStoreFindBranch(pStore, zKeep, 0)==SQLITE_OK;
  refsTableGetBranches(&pStore->refs, &nBranch, &aBranch);
  for(i=0; i<nBranch && rc==SQLITE_OK; i++){
    const char *zDefault = chunkStoreGetDefaultBranch(pStore);
    if( !cloneBranchKept(aBranch[i].zName, zDefault, zKeep,
                         bKeepIsBranch, bSingle) && bSingle ){
      continue;
    }
    rc = chunkStoreUpdateTracking(
        pStore, zRemoteName, aBranch[i].zName, &aBranch[i].commitHash);
  }
  /* Only the default branch and zKeep are local, as in Dolt; the rest stay
  ** remote-tracking so a later checkout starts from what was fetched.
  ** --single-branch keeps just the one branch that will be checked out. */
  i = 0;
  while( rc==SQLITE_OK && chunkStoreGetDefaultBranch(pStore) ){
    const char *zDefault = chunkStoreGetDefaultBranch(pStore);
    refsTableGetBranches(&pStore->refs, &nBranch, &aBranch);
    while( i<nBranch && cloneBranchKept(aBranch[i].zName, zDefault, zKeep,
                                         bKeepIsBranch, bSingle) ){
      i++;
    }
    if( i>=nBranch ) break;
    rc = chunkStoreDeleteBranch(pStore, aBranch[i].zName);
  }
  /* Deleting the old default under --single-branch leaves the name behind.
  ** Point it at the branch this clone will check out. */
  if( rc==SQLITE_OK ){
    const char *zDefault;
    const char *zCheckout;
    int missing;
    zDefault = chunkStoreGetDefaultBranch(pStore);
    zCheckout = 0;
    missing = !zDefault
           || chunkStoreFindBranch(pStore, zDefault, 0)!=SQLITE_OK;
    if( missing ){
      if( bKeepIsBranch && zKeep && zKeep[0] ) zCheckout = zKeep;
      if( !zCheckout ){
        refsTableGetBranches(&pStore->refs, &nBranch, &aBranch);
        if( nBranch>0 ) zCheckout = aBranch[0].zName;
      }
      if( zCheckout ) rc = chunkStoreSetDefaultBranch(pStore, zCheckout);
    }
  }
  refsTableGetBranches(&pStore->refs, &nBranch, &aBranch);
  for(i=0; i<nBranch && rc==SQLITE_OK; i++){
    rc = chunkStoreSetUpstream(pStore, aBranch[i].zName, zRemoteName,
                               aBranch[i].zName);
  }
  sqlite3_free(zKeepOwned);
  return rc;
}

/* 0: an empty store, or one clean root commit with no other refs.
** 1: anything else, including a commit that can no longer be read.
** 2: that root commit has uncommitted changes. A stored working set that
** still matches the root is the clean session, not a peer write. */
int doltliteCloneTargetOccupied(ChunkStore *pLocal){
  const BranchRef *aBr;
  DoltliteCommit commit;
  u8 *pData;
  int nData;
  int nBr;
  int dirty;
  int extraRefs;
  int one;
  int rc;

  extraRefs = pLocal->refs.nTags || pLocal->refs.nRemotes
           || pLocal->refs.nTracking || pLocal->refs.nSequences;
  if( chunkStoreIsEmpty(pLocal) ) return extraRefs;
  nBr = 0;
  aBr = 0;
  refsTableGetBranches(&pLocal->refs, &nBr, &aBr);
  if( nBr!=1 || !aBr ) return 1;
  pData = 0;
  nData = 0;
  memset(&commit, 0, sizeof(commit));
  rc = chunkStoreGet(pLocal, &aBr[0].commitHash, &pData, &nData);
  if( rc==SQLITE_OK ){
    rc = doltliteCommitDeserialize(pData, nData, &commit);
  }
  sqlite3_free(pData);
  if( rc!=SQLITE_OK || doltliteCommitParentCount(&commit)!=0 ){
    doltliteCommitClear(&commit);
    return 1;
  }
  if( !prollyHashIsEmpty(&commit.catalogHash) ){
    int catEmpty = 0;
    rc = scopedCatalogIsEmpty(pLocal, &commit.catalogHash, &catEmpty);
    if( rc!=SQLITE_OK || !catEmpty ){
      doltliteCommitClear(&commit);
      return 1;
    }
  }
  doltliteCommitClear(&commit);
  one = 0;
  rc = scopedWorkingSetIsDirty(pLocal, &aBr[0], &one);
  if( rc!=SQLITE_OK ) return 1;
  dirty = one;
  return dirty ? 2 : extraRefs;
}

/* The checkout branch has to be in the refs about to be committed. A miss
** is a failed clone and must not land on disk. */
static int cloneCheckoutBranchMissing(
  ChunkStore *pLocal,
  const char *zKeep
){
  const char *zNeed;
  ProllyHash commitHash;
  int nBr;
  const BranchRef *aBr;

  nBr = 0;
  aBr = 0;
  zNeed = zKeep ? zKeep : chunkStoreGetDefaultBranch(pLocal);
  if( !zNeed ){
    refsTableGetBranches(&pLocal->refs, &nBr, &aBr);
    if( nBr>0 ) zNeed = aBr[0].zName;
  }
  if( !zNeed ) return 1;
  memset(&commitHash, 0, sizeof(commitHash));
  if( chunkStoreFindBranch(pLocal, zNeed, &commitHash)!=SQLITE_OK ) return 1;
  if( prollyHashIsEmpty(&commitHash) ) return 1;
  return 0;
}

static int remoteCloneImpl(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  const char *zUrl,
  const char *zKeepBranch,
  const char *zRemoteName,
  int bSingleBranch,
  int bLazy,
  int *pbMissingBranch,
  int *pbOccupied
){
  ChunkStore refsView;
  ChunkStoreRefsSnapshot snapshot;
  const BranchRef *aBranch = 0;
  ProllyHash *aRoots = 0;
  ProllyHash emptyWs;
  ProllyHashSet leaves;
  u8 *pRemoteRefs = 0;
  u8 *pLocalRefs = 0;
  int nRemoteRefs = 0;
  int nLocalRefs = 0;
  int nBranch = 0;
  int nRoots = 0;
  int haveSnapshot = 0;
  int locked = 0;
  int rc;
  int i;

  memset(&refsView, 0, sizeof(refsView));
  memset(&snapshot, 0, sizeof(snapshot));
  memset(&emptyWs, 0, sizeof(emptyWs));
  memset(&leaves, 0, sizeof(leaves));
  pRemote->zMissingChunkError[0] = 0;
  if( pbMissingBranch ) *pbMissingBranch = 0;
  if( pbOccupied ) *pbOccupied = 0;
  if( !zUrl ) return SQLITE_MISUSE;

  doltliteTestRunBeforeCloneRefsHook();
  (void)remoteWaitForPauseFile("DOLTLITE_PAUSE_BEFORE_CLONE_REFS", 0, 0, 0);
  rc = pRemote->xGetRefs(pRemote, &pRemoteRefs, &nRemoteRefs);
  if( rc!=SQLITE_OK ) return rc;

  if( !bLazy ){
    rc = remoteCollectRootsFromRefsBlob(pRemoteRefs, nRemoteRefs,
                                        &aRoots, &nRoots);
    if( rc!=SQLITE_OK ) goto clone_done;
    if( nRoots>0 ){
      DoltliteRemote *pLocalDst = doltliteLocalAsRemote(pLocal, pRemote);
      if( !pLocalDst ){
        rc = SQLITE_NOMEM;
        goto clone_done;
      }
      /* The sync verified these chunks and found no children under them, so
      ** the walk under the lock only has to find them still present. */
      rc = prollyHashSetInit(&leaves, 1024);
      if( rc==SQLITE_OK ){
        rc = syncChunks(pRemote, pLocalDst, aRoots, nRoots, pLocal, &leaves);
      }
      if( rc==SQLITE_OK ) rc = pLocalDst->xCommit(pLocalDst);
      pLocalDst->xClose(pLocalDst);
      /* Synced chunks are unrooted until the refs blob lands. The hook lets a
      ** test drive a sweep in that window. */
      if( rc==SQLITE_OK ) doltliteTestRunBeforeRefInstallHook();
      if( rc!=SQLITE_OK ) goto clone_done;
    }
  }

  rc = chunkStoreLoadRefsFromBlob(&refsView, pRemoteRefs, nRemoteRefs);
  sqlite3_free(pRemoteRefs);
  pRemoteRefs = 0;
  if( rc!=SQLITE_OK ) goto clone_done;

  refsTableGetBranches(&refsView.refs, &nBranch, &aBranch);
  if( bLazy && nBranch>0 ){
    ProllyHash defaultCommit;
    memset(&defaultCommit, 0, sizeof(defaultCommit));
    rc = chunkStoreFindBranch(
        &refsView, chunkStoreGetDefaultBranch(&refsView), &defaultCommit);
    if( rc!=SQLITE_OK || prollyHashIsEmpty(&defaultCommit) ){
      rc = SQLITE_ERROR;
      goto clone_done;
    }
  }
  /* Cloned branches start clean; clear working-set hashes in installed refs
  ** (the commit-graph sync never fetches those chunks). */
  for(i=0; i<nBranch && rc==SQLITE_OK; i++){
    if( bLazy || !prollyHashIsEmpty(&aBranch[i].workingSetHash) ){
      rc = chunkStoreSetBranchWorkingSet(
          &refsView, aBranch[i].zName, &emptyWs);
    }
  }
  if( rc==SQLITE_OK ){
    rc = remotePrepareCloneRefs(&refsView, zUrl, zKeepBranch,
                                zRemoteName, bSingleBranch);
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreSerializeRefsToBlob(&refsView, &pLocalRefs, &nLocalRefs);
  }
  if( rc!=SQLITE_OK ) goto clone_done;

  /* Hold the store lock across validate+install+commit. Re-walk roots under
  ** the gc lock; BUSY_SNAPSHOT so a retry re-syncs. */
  rc = localLockWithBusy(pRemote, pLocal);
  if( rc==SQLITE_OK ){
    locked = 1;
    rc = chunkStoreForceRefresh(pLocal);
  }
  /* The caller's empty check ran before the remote read. A peer can commit
  ** or write in that gap. Refuse before the snapshot, so failure leaves the
  ** refreshed refs in place. */
  if( rc==SQLITE_OK ){
    int occupied = doltliteCloneTargetOccupied(pLocal);
    if( occupied ){
      if( pbOccupied ) *pbOccupied = occupied;
      rc = SQLITE_ERROR;
      goto clone_done;
    }
  }
  if( rc==SQLITE_OK && !bLazy && nRoots>0 ){
    rc = remoteValidateGraphEx(pLocal, aRoots, nRoots, 0, &leaves, 0);
    if( rc==SQLITE_NOTFOUND || rc==SQLITE_CORRUPT ){
      /* A miss on a store that already has origin records the lazy-clone
      ** corruption text. This refusal is retryable; that text is not. */
      remoteClearStoreMissingErrors(pLocal);
      rc = SQLITE_BUSY_SNAPSHOT;
    }
  }
  if( rc==SQLITE_OK && !bLazy
   && cloneCheckoutBranchMissing(&refsView, zKeepBranch) ){
    if( pbMissingBranch ) *pbMissingBranch = 1;
    rc = SQLITE_ERROR;
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreSnapshotRefs(pLocal, &snapshot);
    if( rc==SQLITE_OK ) haveSnapshot = 1;
  }
  if( rc==SQLITE_OK ){
    rc = chunkStoreInstallRefsBlob(pLocal, pLocalRefs, nLocalRefs);
    /* A clone replaces the empty target outright; the working sets it
    ** installs are the ones the session goes on to overwrite. */
    if( rc==SQLITE_OK && !bLazy ){
      chunkStoreClearWorkingSetReplacing(pLocal);
      chunkStoreReadoptWorkingSetBasis(pLocal);
    }
  }
  if( rc==SQLITE_OK ){
    rc = doltliteRemoteInterrupted(pRemote) ? SQLITE_INTERRUPT
         : chunkStoreCommit(pLocal);
    if( rc==SQLITE_OK ) doltliteRemoteInstalled(pRemote);
  }
  if( haveSnapshot ){
    if( rc==SQLITE_OK ){
      chunkStoreDiscardRefsSnapshot(&snapshot);
    }else{
      chunkStoreRollback(pLocal);
      chunkStoreRestoreRefsSnapshot(pLocal, &snapshot);
    }
  }

clone_done:
  if( locked ) chunkStoreUnlock(pLocal);
  prollyHashSetFree(&leaves);
  sqlite3_free(aRoots);
  sqlite3_free(pRemoteRefs);
  sqlite3_free(pLocalRefs);
  chunkStoreClose(&refsView);
  return rc;
}

int doltliteCloneLazy(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  const char *zUrl,
  const char *zKeepBranch,
  const char *zRemoteName,
  int bSingleBranch,
  int *pbOccupied
){
  return remoteCloneImpl(pLocal, pRemote, zUrl, zKeepBranch, zRemoteName,
                         bSingleBranch, 1, 0, pbOccupied);
}

int doltliteStoreGraphIncomplete(ChunkStore *pStore, int *pbMissing){
  const BranchRef *aBranch;
  const TagRef *aTag;
  const TrackingBranch *aTracking;
  ProllyHash *aRoots;
  int nBranch, nTag, nTracking, nRoots = 0, rc, i;

  *pbMissing = 0;
  refsTableGetBranches(&pStore->refs, &nBranch, &aBranch);
  refsTableGetTags(&pStore->refs, &nTag, &aTag);
  refsTableGetTracking(&pStore->refs, &nTracking, &aTracking);
  aRoots = sqlite3_malloc64(
      ((sqlite3_uint64)nBranch*2 + (sqlite3_uint64)nTag
       + (sqlite3_uint64)nTracking + 1)*sizeof(*aRoots));
  if( !aRoots ) return SQLITE_NOMEM;
  for(i=0; i<nBranch; i++){
    aRoots[nRoots++] = aBranch[i].commitHash;
    aRoots[nRoots++] = aBranch[i].workingSetHash;
  }
  for(i=0; i<nTag; i++) aRoots[nRoots++] = aTag[i].commitHash;
  for(i=0; i<nTracking; i++) aRoots[nRoots++] = aTracking[i].commitHash;
  rc = remoteValidateGraphEx(pStore, aRoots, nRoots, 0, 0, pbMissing);
  sqlite3_free(aRoots);
  remoteClearStoreMissingErrors(pStore);
  return *pbMissing ? SQLITE_OK : rc;
}

int doltliteClone(
  ChunkStore *pLocal,
  DoltliteRemote *pRemote,
  const char *zUrl,
  const char *zKeepBranch,
  const char *zRemoteName,
  int bSingleBranch,
  int *pbMissingBranch,
  int *pbOccupied
){
  return remoteCloneImpl(pLocal, pRemote, zUrl, zKeepBranch, zRemoteName,
                         bSingleBranch, 0, pbMissingBranch, pbOccupied);
}

#endif
