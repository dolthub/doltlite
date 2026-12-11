#ifdef DOLTLITE_PROLLY

#include "doltlite_branch_int.h"
#include "doltlite_register.h"
#include "doltlite_vtab_util.h"
#include "doltlite_commit.h"
#include "chunk_store.h"
#include "prolly_hash.h"
#include "doltlite_internal.h"
#include <string.h>


typedef struct BrCur BrCur;
struct BrCur {
  /* Cursor-owned snapshot at xFilter. Same-statement VC functions may
  ** reallocate cs->refs; commit metadata is immutable and loaded by hash. */
  DoltliteRowCursor row;
  BranchRef *aSnap;
  u8 hasCommit;
  int iCommitRow;
  DoltliteCommit commit;
};

static void brClearCommit(BrCur *c){
  doltliteCommitClear(&c->commit);
  c->hasCommit = 0;
}

static void brCurClearSnapshot(BrCur *c){
  int i;
  for(i=0; i<c->row.nRows; i++){
    sqlite3_free(c->aSnap[i].zName);
  }
  sqlite3_free(c->aSnap);
  c->aSnap = 0;
  c->row.nRows = 0;
  c->row.iRow = 0;
}

static int brCurSnapshot(BrCur *c, const BranchRef *aBr, int nBr){
  int i;
  brCurClearSnapshot(c);
  if( nBr<=0 ) return SQLITE_OK;
  c->aSnap = (BranchRef*)sqlite3_malloc64(
      (sqlite3_uint64)nBr*sizeof(BranchRef));
  if( !c->aSnap ) return SQLITE_NOMEM;
  memset(c->aSnap, 0, (size_t)nBr*sizeof(BranchRef));
  for(i=0; i<nBr; i++){
    c->row.nRows = i+1;
    c->aSnap[i] = aBr[i];
    c->aSnap[i].zName = sqlite3_mprintf("%s", aBr[i].zName ? aBr[i].zName : "");
    if( !c->aSnap[i].zName ){
      brCurClearSnapshot(c);
      return SQLITE_NOMEM;
    }
  }
  return SQLITE_OK;
}

static const DoltliteSimpleVtabSpec brSpec = {
  "CREATE TABLE x("
    "name TEXT, "
    "hash TEXT, "
    "latest_committer TEXT, "
    "latest_committer_email TEXT, "
    "latest_commit_date TEXT, "
    "latest_commit_message TEXT, "
    "remote TEXT, "
    "branch TEXT, "
    "dirty INTEGER"
  ")",
  sizeof(BrCur)
};

static int brClose(sqlite3_vtab_cursor *cur){
  BrCur *c = (BrCur*)cur;
  brClearCommit(c);
  brCurClearSnapshot(c);
  sqlite3_free(c);
  return SQLITE_OK;
}
static int brFilter(sqlite3_vtab_cursor *c, int n, const char *s, int a, sqlite3_value **v){
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)c->pVtab;
  BrCur *pCur = (BrCur*)c;
  ChunkStore *cs = doltliteGetChunkStore(pVtab->db);
  int nBr = 0;
  const BranchRef *aBr = 0;
  int rc;
  (void)s;
  (void)a;
  brClearCommit(pCur);
  brCurClearSnapshot(pCur);
  rc = doltliteVtabRejectStockSqlite(c->pVtab, pVtab->db);
  if( rc!=SQLITE_OK ) return rc;
  if( !cs ) return SQLITE_OK;
  refsTableGetBranches(&cs->refs, &nBr, &aBr);
  if( n==1 ){
    const char *zName;
    int i;
    if( sqlite3_value_type(v[0])==SQLITE_NULL ) return SQLITE_OK;
    zName = (const char*)sqlite3_value_text(v[0]);
    if( !zName ) return SQLITE_NOMEM;
    i = csFindNamedRef(cs->refs.aBranches, cs->refs.nBranches,
                       (int)sizeof(BranchRef), zName);
    if( i<0 ) return SQLITE_OK;
    aBr += i;
    nBr = 1;
  }
  return brCurSnapshot(pCur, aBr, nBr);
}
static int brNext(sqlite3_vtab_cursor *c){
  brClearCommit((BrCur*)c);
  ((BrCur*)c)->row.iRow++;
  return SQLITE_OK;
}

int doltliteBranchRefIsDirty(
  sqlite3 *db,
  ChunkStore *cs,
  const BranchRef *br,
  int *pDirty
){
  ProllyHash workingCat;
  ProllyHash stagedCat;
  ProllyHash commitCat;
  u8 *wsData = 0;
  int nWsData = 0;
  int rc;

  *pDirty = 0;

  if( !doltliteIsDetached(db)
   && strcmp(br->zName, doltliteGetSessionBranch(db))==0 ){
    return doltliteHasUncommittedChanges(db, pDirty);
  }
  if( prollyHashIsEmpty(&br->workingSetHash) ){
    return SQLITE_OK;
  }

  rc = chunkStoreGet(cs, &br->workingSetHash, &wsData, &nWsData);
  if( rc==SQLITE_OK ){
    rc = chunkStoreValidateWorkingSetBlob(wsData, nWsData);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_free(wsData);
    return rc;
  }
  memcpy(workingCat.data, wsData + WS_WORKING_CAT_OFF, PROLLY_HASH_SIZE);
  memcpy(stagedCat.data, wsData + WS_STAGED_OFF, PROLLY_HASH_SIZE);
  sqlite3_free(wsData);

  if( prollyHashIsEmpty(&br->commitHash) ){
    *pDirty = !prollyHashIsEmpty(&workingCat)
           || !prollyHashIsEmpty(&stagedCat);
    return SQLITE_OK;
  }
  rc = doltliteCommitCatalogHash(db, &br->commitHash, &commitCat);
  if( rc==SQLITE_OK ){
    *pDirty = (!prollyHashIsEmpty(&workingCat)
            && prollyHashCompare(&workingCat, &commitCat)!=0)
           || (!prollyHashIsEmpty(&stagedCat)
            && prollyHashCompare(&stagedCat, &commitCat)!=0);
  }
  return rc;
}

static int brLoadCommit(
  DoltliteSimpleVtab *v,
  BrCur *c,
  const BranchRef *br,
  DoltliteCommit **ppCommit
){
  int rc;
  if( c->hasCommit && c->iCommitRow==c->row.iRow ){
    *ppCommit = &c->commit;
    return SQLITE_OK;
  }
  brClearCommit(c);
  rc = doltliteLoadCommit(v->db, &br->commitHash, &c->commit);
  if( rc!=SQLITE_OK ){
    brClearCommit(c);
    return rc;
  }
  c->hasCommit = 1;
  c->iCommitRow = c->row.iRow;
  *ppCommit = &c->commit;
  return SQLITE_OK;
}

static int brColumn(sqlite3_vtab_cursor *c, sqlite3_context *ctx, int col){
  DoltliteSimpleVtab *v = (DoltliteSimpleVtab*)c->pVtab;
  BrCur *pCur = (BrCur*)c;
  ChunkStore *cs = doltliteGetChunkStore(v->db);
  const BranchRef *br;
  if(!cs) return SQLITE_OK;
  if( pCur->row.iRow >= pCur->row.nRows ) return SQLITE_OK;
  br = &pCur->aSnap[pCur->row.iRow];

  switch(col){
    case 0:
      sqlite3_result_text(ctx, br->zName, -1, SQLITE_TRANSIENT);
      return SQLITE_OK;
    case 1: {
      char h[PROLLY_HASH_SIZE*2+1];
      doltliteHashToHex(&br->commitHash, h);
      sqlite3_result_text(ctx, h, -1, SQLITE_TRANSIENT);
      return SQLITE_OK;
    }
    case 6: case 7: {
      const char *zRemote = 0;
      const char *zBranch = 0;
      if( chunkStoreFindUpstream(cs, br->zName, &zRemote, &zBranch)==SQLITE_OK ){
        sqlite3_result_text(ctx, col==6 ? zRemote : zBranch, -1,
                            SQLITE_TRANSIENT);
      }else{
        sqlite3_result_text(ctx, "", -1, SQLITE_STATIC);
      }
      return SQLITE_OK;
    }
    case 8: {
      int dirty = 0;
      int rc = doltliteBranchRefIsDirty(v->db, cs, br, &dirty);
      if( rc!=SQLITE_OK ){
        sqlite3_result_error_code(ctx, rc);
        return rc;
      }
      sqlite3_result_int(ctx, dirty);
      return SQLITE_OK;
    }
  }

  {
    DoltliteCommit *cm;
    int rc;
    /* Unborn branch has an all-zero head; there is no commit to describe. */
    if( prollyHashIsEmpty(&br->commitHash) ){
      sqlite3_result_null(ctx);
      return SQLITE_OK;
    }
    rc = brLoadCommit(v, pCur, br, &cm);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return rc;
    }
    switch(col){
      case 2:
        sqlite3_result_text(ctx, cm->zName ? cm->zName : "",
                            -1, SQLITE_TRANSIENT);
        break;
      case 3:
        sqlite3_result_text(ctx, cm->zEmail ? cm->zEmail : "",
                            -1, SQLITE_TRANSIENT);
        break;
      case 4: {
        doltliteResultTimestamp(ctx, cm->timestamp);
        break;
      }
      case 5:
        sqlite3_result_text(ctx, cm->zMessage ? cm->zMessage : "",
                            -1, SQLITE_TRANSIENT);
        break;
    }
  }
  return SQLITE_OK;
}
static int brRowid(sqlite3_vtab_cursor *c, sqlite3_int64 *r){
  BrCur *pCur = (BrCur*)c;
  *r = doltliteFnv1aRowid(doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET,
                                         pCur->aSnap[pCur->row.iRow].zName));
  return SQLITE_OK;
}
static int brBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost=10;
  p->estimatedRows=5;
  return doltliteBestIndexEq(p, 0);
}
static sqlite3_module doltliteBranchesModule = {
  0,0,doltliteVtabConnectSpec,brBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,brClose,brFilter,brNext,doltliteRowCursorEof,brColumn,brRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

static const DoltliteSimpleVtabSpec rbSpec = {
  "CREATE TABLE x("
    "name TEXT, "
    "hash TEXT, "
    "latest_committer TEXT, "
    "latest_committer_email TEXT, "
    "latest_commit_date TEXT, "
    "latest_commit_message TEXT"
  ")",
  sizeof(BrCur)
};

/* Snapshot name+hash so dolt_remote_branches can share dolt_branches machinery. */
static int rbFilter(sqlite3_vtab_cursor *c, int n, const char *s, int a, sqlite3_value **v){
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)c->pVtab;
  BrCur *pCur = (BrCur*)c;
  ChunkStore *cs = doltliteGetChunkStore(pVtab->db);
  int nTr = 0;
  const TrackingBranch *aTr = 0;
  const char *zName = 0;
  int i, rc;
  (void)s;
  (void)a;
  brClearCommit(pCur);
  brCurClearSnapshot(pCur);
  rc = doltliteVtabRejectStockSqlite(c->pVtab, pVtab->db);
  if( rc!=SQLITE_OK ) return rc;
  if( !cs ) return SQLITE_OK;
  refsTableGetTracking(&cs->refs, &nTr, &aTr);
  if( n==1 ){
    if( sqlite3_value_type(v[0])==SQLITE_NULL ) return SQLITE_OK;
    zName = (const char*)sqlite3_value_text(v[0]);
    if( !zName ) return SQLITE_NOMEM;
  }
  if( nTr<=0 ) return SQLITE_OK;
  pCur->aSnap = (BranchRef*)sqlite3_malloc64(
      (sqlite3_uint64)nTr*sizeof(BranchRef));
  if( !pCur->aSnap ) return SQLITE_NOMEM;
  memset(pCur->aSnap, 0, (size_t)nTr*sizeof(BranchRef));
  for(i=0; i<nTr; i++){
    char *z = sqlite3_mprintf("remotes/%s/%s", aTr[i].zRemote, aTr[i].zBranch);
    if( !z ){
      brCurClearSnapshot(pCur);
      return SQLITE_NOMEM;
    }
    if( zName && strcmp(z, zName)!=0 ){
      sqlite3_free(z);
      continue;
    }
    pCur->aSnap[pCur->row.nRows].zName = z;
    pCur->aSnap[pCur->row.nRows].commitHash = aTr[i].commitHash;
    pCur->row.nRows++;
  }
  return SQLITE_OK;
}

static sqlite3_module doltliteRemoteBranchesModule = {
  0,0,doltliteVtabConnectSpec,brBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,brClose,rbFilter,brNext,doltliteRowCursorEof,brColumn,brRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

int doltliteBranchesRegister(sqlite3 *db){
  int rc = SQLITE_OK;
  if( sqlite3HashFind(&db->aModule, "dolt_branches")==0 ){
    rc = doltliteCreateShieldedModule(db, "dolt_branches",
                                      &doltliteBranchesModule,
                                      (void*)&brSpec);
  }
  if( rc==SQLITE_OK
   && sqlite3HashFind(&db->aModule, "dolt_remote_branches")==0 ){
    rc = doltliteCreateShieldedModule(db, "dolt_remote_branches",
                                      &doltliteRemoteBranchesModule,
                                      (void*)&rbSpec);
  }
  return rc;
}

#endif
