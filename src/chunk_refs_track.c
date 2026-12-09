#ifdef DOLTLITE_PROLLY

#include "chunk_refs.h"
#include "chunk_store_int.h"
#include <stddef.h>
#include <stdlib.h>
#include <string.h>

/* What changed in a store's refs since they were last known to equal a
** stored refs map (the anchor), and, while an undo scope is open, how to
** put each change back. Every write to a tracked store's refs goes through
** csRefsEdit(), csRefsSetStr(), csRefsAppend(), csRefsRemove(), the
** csFree<Group>() functions or csRefsCheckpoint(); a write that bypassed
** them would leave a stale entry in the map chunkStoreSerializeRefs()
** builds from the anchor. */
typedef struct RefsGroup RefsGroup;
struct RefsGroup {
  u16 iArr;
  u16 iN;
  u16 stride;
  u8 nStr;
  u16 aStr[4];
};

static const RefsGroup aRefsGroup[CS_REFS_NGROUP] = {
  { 0, 0, 0, 0, {0,0,0,0} },
  { offsetof(RefsTable,aBranches), offsetof(RefsTable,nBranches),
    sizeof(BranchRef), 1, {offsetof(BranchRef,zName),0,0,0} },
  { offsetof(RefsTable,aTags), offsetof(RefsTable,nTags),
    sizeof(TagRef), 4, {offsetof(TagRef,zName), offsetof(TagRef,zTagger),
                        offsetof(TagRef,zEmail), offsetof(TagRef,zMessage)} },
  { offsetof(RefsTable,aRemotes), offsetof(RefsTable,nRemotes),
    sizeof(RemoteRef), 2, {offsetof(RemoteRef,zName),
                           offsetof(RemoteRef,zUrl),0,0} },
  { offsetof(RefsTable,aTracking), offsetof(RefsTable,nTracking),
    sizeof(TrackingBranch), 2, {offsetof(TrackingBranch,zRemote),
                                offsetof(TrackingBranch,zBranch),0,0} },
  { offsetof(RefsTable,aSequences), offsetof(RefsTable,nSequences),
    sizeof(SequenceRef), 1, {offsetof(SequenceRef,zTableName),0,0,0} },
  { offsetof(RefsTable,aUpstreams), offsetof(RefsTable,nUpstreams),
    sizeof(UpstreamRef), 3, {offsetof(UpstreamRef,zName),
                             offsetof(UpstreamRef,zRemote),
                             offsetof(UpstreamRef,zBranch),0} },
};

#define REFS_ARR(rt,g)  (*(u8**)((u8*)(rt) + aRefsGroup[g].iArr))
#define REFS_N(rt,g)    (*(int*)((u8*)(rt) + aRefsGroup[g].iN))
#define REFS_ENT(rt,g,i) (REFS_ARR(rt,g) + (size_t)(i)*aRefsGroup[g].stride)
#define REFS_STR(pEnt,g,k) (*(char**)((u8*)(pEnt) + aRefsGroup[g].aStr[k]))

#define REFS_UNDO_EDIT    1
#define REFS_UNDO_STR     2
#define REFS_UNDO_APPEND  3
#define REFS_UNDO_REMOVE  4
#define REFS_UNDO_GROUP   5
#define REFS_UNDO_ARENA   6
#define REFS_UNDO_DEFAULT 7

typedef struct RefsUndo RefsUndo;
struct RefsUndo {
  u8 op;
  u8 group;
  u8 bKeepOrder;
  u8 bExplicit;
  int idx;
  int iField;
  char *z;
  char *zEnd;
  u8 *a;
  int n;
  union {
    BranchRef b; TagRef t; RemoteRef r; TrackingBranch k; SequenceRef s;
    UpstreamRef u;
  } old;
};

/* Where each name of a group is, as position+1 in an open-addressed table.
** Built once a few lookups have had to scan, and dropped by any change
** that is not an append or a removal. */
typedef struct RefsNameIdx RefsNameIdx;
struct RefsNameIdx {
  u32 *a;
  u32 nSlot;
  u32 nUsed;
  u8 bValid;
  u8 nScan;
};

typedef struct RefsTrack RefsTrack;
struct RefsTrack {
  ChunkStore *pOwner;
  RefsNameIdx aIdx[2];
  ProllyHash anchor;
  /* The refs changed in a way the keys below do not describe. */
  u8 bAll;
  u8 bBroken;
  CsRefsKey *aKey;
  int nKey;
  int nKeyAlloc;
  int nScope;
  RefsUndo *aUndo;
  int nUndo;
  int nUndoAlloc;
};

/* A ChunkStore copied by value, as the commit path does to merge indexes,
** shares the pointer but is not the store being tracked. */
static RefsTrack *refsTrack(ChunkStore *cs){
  RefsTrack *t = (RefsTrack*)cs->pRefsTrack;
  return (t && t->pOwner==cs) ? t : 0;
}

static void refsKeysClear(RefsTrack *t){
  int i;
  for(i=0; i<t->nKey; i++) sqlite3_free(t->aKey[i].z);
  t->nKey = 0;
}

static void refsIdxDrop(RefsTrack *t){
  t->aIdx[0].bValid = 0;
  t->aIdx[0].nScan = 0;
  t->aIdx[1].bValid = 0;
  t->aIdx[1].nScan = 0;
}

void csRefsNoteAll(ChunkStore *cs){
  RefsTrack *t = refsTrack(cs);
  if( t ){
    t->bAll = 1;
    refsIdxDrop(t);
  }
}

static RefsNameIdx *refsIdxOf(RefsTrack *t, int g){
  if( !t ) return 0;
  return g==CS_REFS_BRANCH ? &t->aIdx[0] : g==CS_REFS_TAG ? &t->aIdx[1] : 0;
}

static u32 refsNameHash(const char *z){
  u32 h = 2166136261u;
  while( *z ) h = (h ^ (u8)*z++) * 16777619u;
  return h;
}

static void refsIdxPut(RefsNameIdx *p, const char *zName, int idx){
  u32 s = refsNameHash(zName) & (p->nSlot-1);
  while( p->a[s] ) s = (s+1) & (p->nSlot-1);
  p->a[s] = (u32)idx+1;
  p->nUsed++;
}

/* The slot that holds position idx, which zName hashes towards. */
static int refsIdxSlot(RefsNameIdx *p, const char *zName, int idx, u32 *pSlot){
  u32 s = refsNameHash(zName) & (p->nSlot-1);
  while( p->a[s] ){
    if( p->a[s]==(u32)idx+1 ){
      *pSlot = s;
      return 1;
    }
    s = (s+1) & (p->nSlot-1);
  }
  return 0;
}

static void refsIdxBuild(ChunkStore *cs, RefsNameIdx *p, int g){
  int n = REFS_N(&cs->refs, g);
  u32 nSlot = 64;
  int i;
  while( nSlot<(u32)n*2+16 ) nSlot *= 2;
  if( nSlot!=p->nSlot ){
    u32 *aNew;
    sqlite3BeginBenignMalloc();
    aNew = sqlite3_realloc64(p->a, (sqlite3_uint64)nSlot*sizeof(u32));
    sqlite3EndBenignMalloc();
    if( !aNew ) return;
    p->a = aNew;
    p->nSlot = nSlot;
  }
  memset(p->a, 0, (size_t)nSlot*sizeof(u32));
  p->nUsed = 0;
  for(i=0; i<n; i++){
    const char *z = REFS_STR(REFS_ENT(&cs->refs, g, i), g, 0);
    if( !z ) return;
    refsIdxPut(p, z, i);
  }
  p->bValid = 1;
}

static void refsIdxAppended(ChunkStore *cs, int g, int idx){
  RefsNameIdx *p = refsIdxOf(refsTrack(cs), g);
  if( !p || !p->bValid ) return;
  if( (p->nUsed+1)*2>p->nSlot ){
    p->bValid = 0;
    p->nScan = 0;
    return;
  }
  refsIdxPut(p, REFS_STR(REFS_ENT(&cs->refs, g, idx), g, 0), idx);
}

/* Entry idx is about to go, and entry iMoved, if not negative, to take
** its place. */
static void refsIdxRemoving(ChunkStore *cs, int g, int idx, int iMoved){
  RefsNameIdx *p = refsIdxOf(refsTrack(cs), g);
  u32 s, sNext;
  if( !p || !p->bValid ) return;
  if( !refsIdxSlot(p, REFS_STR(REFS_ENT(&cs->refs, g, idx), g, 0), idx, &s) ){
    p->bValid = 0;
    p->nScan = 0;
    return;
  }
  /* Close the gap, so that no probe for a later entry stops at it. */
  p->a[s] = 0;
  p->nUsed--;
  sNext = (s+1) & (p->nSlot-1);
  while( p->a[sNext] ){
    u32 v = p->a[sNext];
    const char *z = REFS_STR(REFS_ENT(&cs->refs, g, (int)v-1), g, 0);
    p->a[sNext] = 0;
    p->nUsed--;
    refsIdxPut(p, z, (int)v-1);
    sNext = (sNext+1) & (p->nSlot-1);
  }
  if( iMoved>=0 ){
    if( refsIdxSlot(p, REFS_STR(REFS_ENT(&cs->refs, g, iMoved), g, 0),
                    iMoved, &s) ){
      p->a[s] = (u32)idx+1;
    }else{
      p->bValid = 0;
      p->nScan = 0;
    }
  }
}

/* The position of the entry of group g named zName, or -1. */
int csRefsFind(ChunkStore *cs, int g, const char *zName){
  RefsNameIdx *p = refsIdxOf(refsTrack(cs), g);
  int n = REFS_N(&cs->refs, g);
  int iFound = -1;
  if( !zName ) return -1;
  if( p && !p->bValid && n>=64 && ++p->nScan>=4 ){
    refsIdxBuild(cs, p, g);
  }
  if( !p || !p->bValid ){
    return csFindNamedRef(REFS_ARR(&cs->refs, g), n, aRefsGroup[g].stride,
                          zName);
  }else{
    u32 s = refsNameHash(zName) & (p->nSlot-1);
    while( p->a[s] ){
      int i = (int)p->a[s]-1;
      if( strcmp(REFS_STR(REFS_ENT(&cs->refs, g, i), g, 0), zName)==0 ){
        iFound = i;
        break;
      }
      s = (s+1) & (p->nSlot-1);
    }
  }
#ifdef DOLTLITE_PROLLY_CHECK
  if( iFound!=csFindNamedRef(REFS_ARR(&cs->refs, g), n, aRefsGroup[g].stride,
                             zName) ){
    abort();
  }
#endif
  return iFound;
}

static void refsNoteName(
  ChunkStore *cs, int g, const char *z1, const char *z2
){
  RefsTrack *t = refsTrack(cs);
  CsRefsKey *p;
  char *z;
  int n1, n2;
  if( !t || t->bAll ) return;
  /* Failing to record a key costs a full write of the refs, not an error. */
  if( t->nKey==t->nKeyAlloc ){
    int nNew = t->nKeyAlloc ? t->nKeyAlloc*2 : 16;
    CsRefsKey *aNew;
    sqlite3BeginBenignMalloc();
    aNew = sqlite3_realloc64(t->aKey, (sqlite3_uint64)nNew*sizeof(CsRefsKey));
    sqlite3EndBenignMalloc();
    if( !aNew ){
      t->bAll = 1;
      return;
    }
    t->aKey = aNew;
    t->nKeyAlloc = nNew;
  }
  n1 = z1 ? (int)strlen(z1) : 0;
  n2 = z2 ? (int)strlen(z2) : 0;
  sqlite3BeginBenignMalloc();
  z = sqlite3_malloc64((sqlite3_uint64)n1+n2+2);
  sqlite3EndBenignMalloc();
  if( !z ){
    t->bAll = 1;
    return;
  }
  if( n1 ) memcpy(z, z1, (size_t)n1);
  z[n1] = 0;
  if( n2 ) memcpy(z+n1+1, z2, (size_t)n2);
  z[n1+1+n2] = 0;
  p = &t->aKey[t->nKey++];
  p->group = (u8)g;
  p->z = z;
  p->z2 = z+n1+1;
}

static void refsNote(ChunkStore *cs, int g, int idx){
  RefsTrack *t = refsTrack(cs);
  const u8 *pEnt;
  if( !t || t->bAll ) return;
  pEnt = REFS_ENT(&cs->refs, g, idx);
  refsNoteName(cs, g, REFS_STR(pEnt, g, 0),
               g==CS_REFS_TRACKING ? REFS_STR(pEnt, g, 1) : 0);
}

/* The default branch's name and its explicit flag are part of the default
** entry and of the entry of the branch they name. */
static void refsNoteDefault(ChunkStore *cs){
  refsNoteName(cs, CS_REFS_DEFAULT, 0, 0);
  refsNoteName(cs, CS_REFS_BRANCH,
               cs->refs.zDefaultBranch ? cs->refs.zDefaultBranch : "main", 0);
}

/* True when the refs are the stored map *ppAnchor with the entries the
** keys name replaced by, or missing as, the ones in memory. */
int csRefsChanged(
  ChunkStore *cs, const ProllyHash **ppAnchor, const CsRefsKey **paKey,
  int *pnKey
){
  RefsTrack *t = refsTrack(cs);
  if( !t || t->bAll ) return 0;
  *ppAnchor = &t->anchor;
  *paKey = t->aKey;
  *pnKey = t->nKey;
  return 1;
}

/* The refs now equal the stored map pRoot. */
void csRefsSetAnchor(ChunkStore *cs, const ProllyHash *pRoot){
  RefsTrack *t = (RefsTrack*)cs->pRefsTrack;
  if( t && t->pOwner!=cs ) return;
  if( !t ){
    sqlite3BeginBenignMalloc();
    t = sqlite3_malloc64(sizeof(RefsTrack));
    sqlite3EndBenignMalloc();
    if( !t ) return;
    memset(t, 0, sizeof(*t));
    t->pOwner = cs;
    cs->pRefsTrack = t;
  }
  refsKeysClear(t);
  t->anchor = *pRoot;
  t->bAll = 0;
}

static int csRefsUnknown(ChunkStore *cs){
  RefsTrack *t = refsTrack(cs);
  return !t || t->bAll;
}

static void csRefsSetUnknown(ChunkStore *cs, int bUnknown){
  RefsTrack *t = refsTrack(cs);
  if( t ) t->bAll = (u8)(bUnknown!=0);
}

static int refsUndoActive(ChunkStore *cs){
  RefsTrack *t = refsTrack(cs);
  return t && t->nScope>0 && !t->bBroken;
}

static int refsUndoReserve(RefsTrack *t, int nMore){
  if( t->nUndo+nMore>t->nUndoAlloc ){
    int nNew = (t->nUndo+nMore)*2 + 16;
    RefsUndo *aNew = sqlite3_realloc64(t->aUndo,
        (sqlite3_uint64)nNew*sizeof(RefsUndo));
    if( !aNew ) return SQLITE_NOMEM;
    t->aUndo = aNew;
    t->nUndoAlloc = nNew;
  }
  return SQLITE_OK;
}

static RefsUndo *refsUndoPush(ChunkStore *cs, int op, int g){
  RefsTrack *t = refsTrack(cs);
  RefsUndo *p;
  if( refsUndoReserve(t, 1)!=SQLITE_OK ) return 0;
  p = &t->aUndo[t->nUndo++];
  memset(p, 0, sizeof(*p));
  p->op = (u8)op;
  p->group = (u8)g;
  return p;
}

/* A change that cannot fail found no room to record itself: the scope can
** no longer be rolled back change by change. */
static void refsUndoBreak(ChunkStore *cs){
  RefsTrack *t = refsTrack(cs);
  if( t ) t->bBroken = 1;
}

/* For a change that cannot report failure. */
static RefsUndo *refsUndoPushQuiet(ChunkStore *cs, int op, int g){
  RefsUndo *p;
  sqlite3BeginBenignMalloc();
  p = refsUndoPush(cs, op, g);
  sqlite3EndBenignMalloc();
  if( !p ) refsUndoBreak(cs);
  return p;
}

static void refsEntFree(const RefsTable *rt, u8 *pEnt, int g){
  int k;
  for(k=0; k<aRefsGroup[g].nStr; k++) csRefStrFree(rt, REFS_STR(pEnt, g, k));
}

int csRefsEdit(ChunkStore *cs, int g, int idx){
  if( refsUndoActive(cs) ){
    RefsUndo *p = refsUndoPush(cs, REFS_UNDO_EDIT, g);
    if( !p ) return SQLITE_NOMEM;
    p->idx = idx;
    memcpy(&p->old, REFS_ENT(&cs->refs, g, idx), aRefsGroup[g].stride);
  }
  refsNote(cs, g, idx);
  return SQLITE_OK;
}

void csRefsEditNoFail(ChunkStore *cs, int g, int idx){
  int rc;
  sqlite3BeginBenignMalloc();
  rc = csRefsEdit(cs, g, idx);
  sqlite3EndBenignMalloc();
  if( rc!=SQLITE_OK ){
    refsUndoBreak(cs);
    refsNote(cs, g, idx);
  }
}

/* Room for n more changes that then cannot fail to be recorded. */
int csRefsReserve(ChunkStore *cs, int n){
  return refsUndoActive(cs) ? refsUndoReserve(refsTrack(cs), n) : SQLITE_OK;
}

/* Takes ownership of zNew, also when it fails. */
int csRefsSetStr(ChunkStore *cs, int g, int idx, int iField, char *zNew){
  char **pz = (char**)(REFS_ENT(&cs->refs, g, idx) + iField);
  RefsNameIdx *pIdx = refsIdxOf(refsTrack(cs), g);
  if( pIdx ){
    pIdx->bValid = 0;
    pIdx->nScan = 0;
  }
  refsNote(cs, g, idx);
  if( refsUndoActive(cs) ){
    RefsUndo *p = refsUndoPush(cs, REFS_UNDO_STR, g);
    if( !p ){
      sqlite3_free(zNew);
      return SQLITE_NOMEM;
    }
    p->idx = idx;
    p->iField = iField;
    p->z = *pz;
  }else{
    csRefStrFree(&cs->refs, *pz);
  }
  *pz = zNew;
  refsNote(cs, g, idx);
  return SQLITE_OK;
}

/* Copies *pEntry, strings and all, to the end of its group. */
int csRefsAppend(ChunkStore *cs, int g, const void *pEntry){
  int n = REFS_N(&cs->refs, g);
  int rc;
  if( refsUndoActive(cs) && refsUndoReserve(refsTrack(cs), 1) ){
    return SQLITE_NOMEM;
  }
  rc = csRefArrayGrow((void**)&REFS_ARR(&cs->refs, g), n,
                      aRefsGroup[g].stride);
  if( rc!=SQLITE_OK ) return rc;
  memcpy(REFS_ENT(&cs->refs, g, n), pEntry, aRefsGroup[g].stride);
  REFS_N(&cs->refs, g) = n+1;
  if( refsUndoActive(cs) ) refsUndoPush(cs, REFS_UNDO_APPEND, g);
  refsIdxAppended(cs, g, n);
  refsNote(cs, g, n);
  return SQLITE_OK;
}

void csRefsRemove(ChunkStore *cs, int g, int idx, int bKeepOrder){
  int n = REFS_N(&cs->refs, g);
  int stride = aRefsGroup[g].stride;
  u8 *pEnt = REFS_ENT(&cs->refs, g, idx);
  RefsUndo *p = 0;
  refsNote(cs, g, idx);
  if( bKeepOrder ){
    if( idx<n-1 ) csRefsNoteAll(cs);
  }else if( idx<n-1 ){
    refsNote(cs, g, n-1);
  }
  if( refsUndoActive(cs) ) p = refsUndoPushQuiet(cs, REFS_UNDO_REMOVE, g);
  if( p ){
    p->idx = idx;
    p->bKeepOrder = (u8)bKeepOrder;
    memcpy(&p->old, pEnt, stride);
  }else{
    refsEntFree(&cs->refs, pEnt, g);
  }
  if( !bKeepOrder || idx==n-1 ){
    refsIdxRemoving(cs, g, idx, idx<n-1 ? n-1 : -1);
  }
  if( bKeepOrder ){
    memmove(pEnt, pEnt+stride, (size_t)(n-idx-1)*stride);
  }else if( idx<n-1 ){
    memcpy(pEnt, REFS_ENT(&cs->refs, g, n-1), stride);
  }
  REFS_N(&cs->refs, g) = n-1;
}

/* True when the open undo scope took the group, so the caller must not
** free it. */
int csRefsGroupDrop(ChunkStore *cs, int g){
  RefsUndo *p;
  csRefsNoteAll(cs);
  if( !refsUndoActive(cs) ) return 0;
  if( !REFS_ARR(&cs->refs, g) ) return 1;
  p = refsUndoPushQuiet(cs, REFS_UNDO_GROUP, g);
  if( !p ) return 0;
  p->a = REFS_ARR(&cs->refs, g);
  p->n = REFS_N(&cs->refs, g);
  REFS_ARR(&cs->refs, g) = 0;
  REFS_N(&cs->refs, g) = 0;
  return 1;
}

int csRefsArenaDrop(ChunkStore *cs){
  RefsUndo *p;
  if( !refsUndoActive(cs) ) return 0;
  if( !cs->refs.zArena ) return 1;
  p = refsUndoPushQuiet(cs, REFS_UNDO_ARENA, 0);
  if( !p ) return 0;
  p->z = cs->refs.zArena;
  p->zEnd = cs->refs.zArenaEnd;
  cs->refs.zArena = 0;
  cs->refs.zArenaEnd = 0;
  return 1;
}

/* Takes ownership of zNew, also when it fails. */
int csRefsSetDefault(ChunkStore *cs, char *zNew, int bExplicit){
  refsNoteDefault(cs);
  if( refsUndoActive(cs) ){
    RefsUndo *p = zNew ? refsUndoPush(cs, REFS_UNDO_DEFAULT, 0)
                       : refsUndoPushQuiet(cs, REFS_UNDO_DEFAULT, 0);
    if( p ){
      p->z = cs->refs.zDefaultBranch;
      p->bExplicit = (u8)cs->refs.bDefaultExplicit;
    }else if( zNew ){
      sqlite3_free(zNew);
      return SQLITE_NOMEM;
    }else{
      sqlite3_free(cs->refs.zDefaultBranch);
    }
  }else{
    sqlite3_free(cs->refs.zDefaultBranch);
  }
  cs->refs.zDefaultBranch = zNew;
  cs->refs.bDefaultExplicit = bExplicit;
  refsNoteDefault(cs);
  return SQLITE_OK;
}

static void refsFreeGroupArray(const RefsTable *rt, u8 *a, int n, int g){
  int i;
  for(i=0; i<n; i++) refsEntFree(rt, a + (size_t)i*aRefsGroup[g].stride, g);
  sqlite3_free(a);
}

static void refsFreeLiveGroup(ChunkStore *cs, int g){
  refsFreeGroupArray(&cs->refs, REFS_ARR(&cs->refs, g), REFS_N(&cs->refs, g),
                     g);
  REFS_ARR(&cs->refs, g) = 0;
  REFS_N(&cs->refs, g) = 0;
}

static void refsFreeLiveArena(ChunkStore *cs){
  sqlite3_free(cs->refs.zArena);
  cs->refs.zArena = 0;
  cs->refs.zArenaEnd = 0;
}

/* Copies the refs into the undo log, so that changes made from here on
** without the functions above still roll back. Linear in the refs. */
void csRefsCheckpoint(ChunkStore *cs){
  ChunkStore copy;
  u8 *pBlob = 0;
  int nBlob = 0;
  int g;
  char *zDef;
  int bExplicit;
  csRefsNoteAll(cs);
  if( !refsUndoActive(cs) ) return;
  memset(&copy, 0, sizeof(copy));
  sqlite3BeginBenignMalloc();
  g = chunkStoreSerializeRefsToBlob(cs, &pBlob, &nBlob)!=SQLITE_OK
   || csDeserializeRefsIntoTemp(&copy, pBlob, nBlob)!=SQLITE_OK
   || refsUndoReserve(refsTrack(cs), CS_REFS_NGROUP+2)!=SQLITE_OK;
  sqlite3EndBenignMalloc();
  if( g ){
    sqlite3_free(pBlob);
    csFreeRefsState(&copy);
    refsUndoBreak(cs);
    return;
  }
  sqlite3_free(pBlob);
  zDef = cs->refs.zDefaultBranch;
  bExplicit = cs->refs.bDefaultExplicit;
  for(g=1; g<CS_REFS_NGROUP; g++){
    u8 *a = REFS_ARR(&cs->refs, g);
    int n = REFS_N(&cs->refs, g);
    REFS_ARR(&cs->refs, g) = REFS_ARR(&copy.refs, g);
    REFS_N(&cs->refs, g) = REFS_N(&copy.refs, g);
    (void)csRefsGroupDrop(cs, g);
    REFS_ARR(&cs->refs, g) = a;
    REFS_N(&cs->refs, g) = n;
  }
  {
    char *z = cs->refs.zArena, *zEnd = cs->refs.zArenaEnd;
    cs->refs.zArena = copy.refs.zArena;
    cs->refs.zArenaEnd = copy.refs.zArenaEnd;
    (void)csRefsArenaDrop(cs);
    cs->refs.zArena = z;
    cs->refs.zArenaEnd = zEnd;
  }
  cs->refs.zDefaultBranch = copy.refs.zDefaultBranch;
  cs->refs.bDefaultExplicit = copy.refs.bDefaultExplicit;
  {
    RefsUndo *p = refsUndoPush(cs, REFS_UNDO_DEFAULT, 0);
    p->z = cs->refs.zDefaultBranch;
    p->bExplicit = (u8)cs->refs.bDefaultExplicit;
  }
  cs->refs.zDefaultBranch = zDef;
  cs->refs.bDefaultExplicit = bExplicit;
}

static int csRefsUndoBegin(ChunkStore *cs, int *piMark){
  RefsTrack *t = (RefsTrack*)cs->pRefsTrack;
  *piMark = -1;
  if( t && t->pOwner!=cs ) return SQLITE_MISUSE;
  if( !t ){
    t = sqlite3_malloc64(sizeof(RefsTrack));
    if( !t ) return SQLITE_NOMEM;
    memset(t, 0, sizeof(*t));
    t->pOwner = cs;
    t->bAll = 1;
    cs->pRefsTrack = t;
  }
  if( refsUndoReserve(t, 16)!=SQLITE_OK ) return SQLITE_NOMEM;
  t->nScope++;
  *piMark = t->nUndo;
  return SQLITE_OK;
}

static int refsInArena(const char *z, const char *zArena, const char *zEnd){
  return zArena && (uptr)z>=(uptr)zArena && (uptr)z<(uptr)zEnd;
}

/* Frees a string the log owns, unless it lies in the live arena or in one
** the log holds. */
static void refsUndoStrFree(ChunkStore *cs, RefsTrack *t, char *z){
  int i;
  if( !z ) return;
  if( refsInArena(z, cs->refs.zArena, cs->refs.zArenaEnd) ) return;
  for(i=0; i<t->nUndo; i++){
    if( t->aUndo[i].op==REFS_UNDO_ARENA
     && refsInArena(z, t->aUndo[i].z, t->aUndo[i].zEnd) ) return;
  }
  sqlite3_free(z);
}

static void refsUndoRelease(ChunkStore *cs, RefsTrack *t){
  int i, k, j;
  for(i=0; i<t->nUndo; i++){
    RefsUndo *p = &t->aUndo[i];
    int g = p->group;
    switch( p->op ){
      case REFS_UNDO_STR:
      case REFS_UNDO_DEFAULT:
        refsUndoStrFree(cs, t, p->z);
        break;
      case REFS_UNDO_REMOVE:
        for(k=0; k<aRefsGroup[g].nStr; k++){
          refsUndoStrFree(cs, t, REFS_STR(&p->old, g, k));
        }
        break;
      case REFS_UNDO_GROUP:
        for(j=0; j<p->n; j++){
          u8 *pEnt = p->a + (size_t)j*aRefsGroup[g].stride;
          for(k=0; k<aRefsGroup[g].nStr; k++){
            refsUndoStrFree(cs, t, REFS_STR(pEnt, g, k));
          }
        }
        sqlite3_free(p->a);
        break;
      default:
        break;
    }
  }
  for(i=0; i<t->nUndo; i++){
    if( t->aUndo[i].op==REFS_UNDO_ARENA ) sqlite3_free(t->aUndo[i].z);
  }
  t->nUndo = 0;
  t->bBroken = 0;
}

static void refsUndoOne(ChunkStore *cs, RefsUndo *p){
  int g = p->group;
  int stride = aRefsGroup[g].stride;
  int k;
  switch( p->op ){
    case REFS_UNDO_EDIT: {
      u8 *pEnt = REFS_ENT(&cs->refs, g, p->idx);
      char *az[4];
      /* The strings may since have been re-read into another block. */
      for(k=0; k<aRefsGroup[g].nStr; k++) az[k] = REFS_STR(pEnt, g, k);
      memcpy(pEnt, &p->old, stride);
      for(k=0; k<aRefsGroup[g].nStr; k++) REFS_STR(pEnt, g, k) = az[k];
      refsNote(cs, g, p->idx);
      break;
    }
    case REFS_UNDO_STR: {
      char **pz = (char**)(REFS_ENT(&cs->refs, g, p->idx) + p->iField);
      refsNote(cs, g, p->idx);
      csRefStrFree(&cs->refs, *pz);
      *pz = p->z;
      refsNote(cs, g, p->idx);
      break;
    }
    case REFS_UNDO_APPEND: {
      int n = REFS_N(&cs->refs, g);
      refsNote(cs, g, n-1);
      refsEntFree(&cs->refs, REFS_ENT(&cs->refs, g, n-1), g);
      REFS_N(&cs->refs, g) = n-1;
      break;
    }
    case REFS_UNDO_REMOVE: {
      int n = REFS_N(&cs->refs, g);
      u8 *pEnt;
      if( csRefArrayGrow((void**)&REFS_ARR(&cs->refs, g), n, stride) ){
        refsUndoBreak(cs);
        break;
      }
      pEnt = REFS_ENT(&cs->refs, g, p->idx);
      if( p->bKeepOrder ){
        memmove(pEnt+stride, pEnt, (size_t)(n-p->idx)*stride);
        csRefsNoteAll(cs);
      }else if( p->idx<n ){
        memcpy(REFS_ENT(&cs->refs, g, n), pEnt, stride);
      }
      memcpy(pEnt, &p->old, stride);
      REFS_N(&cs->refs, g) = n+1;
      refsNote(cs, g, p->idx);
      if( p->idx<n ) refsNote(cs, g, n);
      break;
    }
    case REFS_UNDO_GROUP:
      refsFreeLiveGroup(cs, g);
      REFS_ARR(&cs->refs, g) = p->a;
      REFS_N(&cs->refs, g) = p->n;
      csRefsNoteAll(cs);
      break;
    case REFS_UNDO_ARENA:
      /* Whatever replaced the dropped refs keeps its strings in the block
      ** this one is about to replace. */
      for(k=1; k<CS_REFS_NGROUP; k++) refsFreeLiveGroup(cs, k);
      refsFreeLiveArena(cs);
      cs->refs.zArena = p->z;
      cs->refs.zArenaEnd = p->zEnd;
      csRefsNoteAll(cs);
      break;
    case REFS_UNDO_DEFAULT:
      refsNoteDefault(cs);
      sqlite3_free(cs->refs.zDefaultBranch);
      cs->refs.zDefaultBranch = p->z;
      cs->refs.bDefaultExplicit = p->bExplicit;
      refsNoteDefault(cs);
      break;
  }
}

/* Closes the scope csRefsUndoBegin() opened. With bRollback the refs go
** back to what they were then; SQLITE_ERROR says they could not, and that
** the caller must reload them. */
static int csRefsUndoEnd(ChunkStore *cs, int iMark, int bRollback){
  RefsTrack *t = refsTrack(cs);
  int rc = SQLITE_OK;
  if( !t || iMark<0 ) return SQLITE_OK;
  if( bRollback ){
    /* Undoing is not itself undone. */
    int nScope = t->nScope;
    refsIdxDrop(t);
    t->nScope = 0;
    while( !t->bBroken && t->nUndo>iMark ){
      RefsUndo *p = &t->aUndo[t->nUndo-1];
      refsUndoOne(cs, p);
      if( !t->bBroken ) t->nUndo--;
    }
    t->nScope = nScope;
    if( t->bBroken ){
      t->bAll = 1;
      rc = SQLITE_ERROR;
    }
  }
  t->nScope--;
  if( t->nScope==0 ) refsUndoRelease(cs, t);
  return rc;
}

void csRefsTrackFree(ChunkStore *cs){
  RefsTrack *t = refsTrack(cs);
  cs->pRefsTrack = 0;
  if( !t ) return;
  refsUndoRelease(cs, t);
  refsKeysClear(t);
  sqlite3_free(t->aKey);
  sqlite3_free(t->aUndo);
  sqlite3_free(t->aIdx[0].a);
  sqlite3_free(t->aIdx[1].a);
  sqlite3_free(t);
}

int chunkStoreSnapshotRefs(ChunkStore *cs, ChunkStoreRefsSnapshot *pSnapshot){
  u8 *pRefs = 0;
  int nRefs = 0;
  int rc;

  int bUnknown = csRefsUnknown(cs);

  memset(pSnapshot, 0, sizeof(*pSnapshot));
  rc = chunkStoreSerializeRefsToBlob(cs, &pRefs, &nRefs);
  if( rc!=SQLITE_OK ) return rc;
  pSnapshot->refsHash = cs->refs.refsHash;
  pSnapshot->committedRefsHash = cs->refs.committedRefsHash;
  csDetachSavedRefsState(cs, &pSnapshot->state);
  rc = csReplaceRefsStateFromBlob(cs, pRefs, nRefs, 0);
  sqlite3_free(pRefs);
  if( rc!=SQLITE_OK ){
    chunkStoreRestoreRefsSnapshot(cs, pSnapshot);
    return rc;
  }
  cs->refs.refsHash = pSnapshot->refsHash;
  cs->refs.committedRefsHash = pSnapshot->committedRefsHash;
  cs->bRefsStale = 0;
  /* The copy holds the same entries in the same order. */
  csRefsSetUnknown(cs, bUnknown);
  return SQLITE_OK;
}

void chunkStoreRestoreRefsSnapshot(
  ChunkStore *cs,
  ChunkStoreRefsSnapshot *pSnapshot
){
  csFreeRefsState(cs);
  csRestoreSavedRefsState(cs, &pSnapshot->state);
  REFS_OWNED_CLEAR(pSnapshot->state);
  cs->refs.refsHash = pSnapshot->refsHash;
  cs->refs.committedRefsHash = pSnapshot->committedRefsHash;
  cs->bRefsStale = 0;
  memset(pSnapshot, 0, sizeof(*pSnapshot));
}

/* Put back what a transaction owns: each branch's working set and the id
** counters. Branch tips, tags, remotes and tracking refs written since the
** snapshot are durable and stay. */
void chunkStoreRestoreSnapshotWorkingSets(
  ChunkStore *cs,
  ChunkStoreRefsSnapshot *pSnapshot
){
  SavedRefsState *pSaved = &pSnapshot->state;
  SequenceRef *aSeq;
  int nSeq;
  int i;
  csRefsCheckpoint(cs);
  aSeq = cs->refs.aSequences;
  nSeq = cs->refs.nSequences;
  for(i=0; i<pSaved->nBranches; i++){
    int j = pSaved->aBranches[i].zName
          ? csRefsFind(cs, CS_REFS_BRANCH, pSaved->aBranches[i].zName) : -1;
    if( j>=0 ){
      cs->refs.aBranches[j].workingSetHash = pSaved->aBranches[i].workingSetHash;
    }
  }
  cs->refs.aSequences = pSaved->aSequences;
  cs->refs.nSequences = pSaved->nSequences;
  pSaved->aSequences = aSeq;
  pSaved->nSequences = nSeq;
  chunkStoreDiscardRefsSnapshot(pSnapshot);
}

int chunkStoreRefsUndoBegin(ChunkStore *cs, ChunkStoreRefsUndo *pUndo){
  pUndo->refsHash = cs->refs.refsHash;
  pUndo->committedRefsHash = cs->refs.committedRefsHash;
  return csRefsUndoBegin(cs, &pUndo->iMark);
}

void chunkStoreRefsUndoEnd(
  ChunkStore *cs, ChunkStoreRefsUndo *pUndo, int bRollback
){
  int rc = csRefsUndoEnd(cs, pUndo->iMark, bRollback);
  if( bRollback ){
    cs->refs.refsHash = pUndo->refsHash;
    cs->refs.committedRefsHash = pUndo->committedRefsHash;
    cs->bRefsStale = rc!=SQLITE_OK;
  }
  pUndo->iMark = -1;
}

void chunkStoreDiscardRefsSnapshot(ChunkStoreRefsSnapshot *pSnapshot){
  csFreeSavedRefsState(&pSnapshot->state);
  memset(pSnapshot, 0, sizeof(*pSnapshot));
}

#endif
