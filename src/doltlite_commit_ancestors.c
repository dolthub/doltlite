
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "doltlite_commit.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "chunk_store.h"

#include "doltlite_internal.h"
#include <string.h>

#define CA_IDX_COMMIT_EQ 0x01

typedef struct CommitAncestorsCursor CommitAncestorsCursor;
struct CommitAncestorsCursor {
  sqlite3_vtab_cursor base;
  DoltliteCommitQueue queue;
  char zCurHex[PROLLY_HASH_SIZE*2+1];
  DoltliteCommit curCommit;
  int curParents;
  int curParentIdx;
  int hasRow;
  int singleCommit;
};


static const char *commitAncestorsSchema =
  "CREATE TABLE x("
  "  commit_hash TEXT,"
  "  parent_hash TEXT,"
  "  parent_index INTEGER"
  ")";

static int caOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCursor, sizeof(CommitAncestorsCursor));
}

static void caCursorReset(CommitAncestorsCursor *pCur){
  doltliteCommitClear(&pCur->curCommit);
  memset(&pCur->curCommit, 0, sizeof(pCur->curCommit));
  doltliteCommitQueueClear(&pCur->queue);
  pCur->hasRow = 0;
  pCur->curParents = 0;
  pCur->curParentIdx = 0;
  pCur->singleCommit = 0;
}

static int caClose(sqlite3_vtab_cursor *pCursor){
  CommitAncestorsCursor *pCur = (CommitAncestorsCursor*)pCursor;
  caCursorReset(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int caLoadNextCommit(CommitAncestorsCursor *pCur, sqlite3 *db){
  ProllyHash cur;
  int hasHash = 0;
  int rc;

  doltliteCommitClear(&pCur->curCommit);
  memset(&pCur->curCommit, 0, sizeof(pCur->curCommit));
  pCur->hasRow = 0;
  pCur->curParents = 0;
  pCur->curParentIdx = 0;

  rc = doltliteCommitQueueNext(&pCur->queue, &cur, &hasHash);
  if( rc!=SQLITE_OK || !hasHash ) return rc;

  rc = doltliteLoadCommit(db, &cur, &pCur->curCommit);
  if( rc!=SQLITE_OK ){
    if( pCur->singleCommit && rc==SQLITE_NOTFOUND ){
      rc = doltliteVtabMapChunkSourceError(pCur->base.pVtab, db, rc, SQLITE_OK);
      doltliteCommitClear(&pCur->curCommit);
      memset(&pCur->curCommit, 0, sizeof(pCur->curCommit));
      return rc;
    }
    return rc;
  }

  doltliteHashToHex(&cur, pCur->zCurHex);
  pCur->hasRow = 1;
  pCur->curParents = doltliteCommitParentCount(&pCur->curCommit);
  if( pCur->curParents == 0 ) pCur->curParents = 1;
  pCur->curParentIdx = 0;

  if( !pCur->singleCommit ){
    rc = doltliteCommitQueueEnqueueParents(&pCur->queue, &pCur->curCommit);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int caNext(sqlite3_vtab_cursor *pCursor){
  CommitAncestorsCursor *pCur = (CommitAncestorsCursor*)pCursor;
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)pCursor->pVtab;
  pCur->curParentIdx++;
  if( pCur->curParentIdx >= pCur->curParents ){
    return caLoadNextCommit(pCur, pVtab->db);
  }
  return SQLITE_OK;
}

static int caFilter(
  sqlite3_vtab_cursor *pCursor,
  int idxNum, const char *idxStr,
  int argc, sqlite3_value **argv
){
  CommitAncestorsCursor *pCur = (CommitAncestorsCursor*)pCursor;
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)pCursor->pVtab;
  ChunkStore *cs;
  ProllyHash head;
  int rc;
  int i;
  (void)idxStr;

  caCursorReset(pCur);
  memset(&head, 0, sizeof(head));

  if( idxNum & CA_IDX_COMMIT_EQ ){
    const char *z;
    if( argc<=0 ) return SQLITE_OK;
    rc = doltliteValueText(argv[0], &z);
    if( rc!=SQLITE_OK ) return rc;
    if( !z || doltliteValueHasNul(argv[0])
        || strlen(z)!=PROLLY_HASH_SIZE*2
        || doltliteHexToHash(z, &head)!=SQLITE_OK
        || prollyHashIsEmpty(&head) ){
      return SQLITE_OK;
    }
    pCur->singleCommit = 1;
  }

  cs = doltliteGetChunkStore(pVtab->db);
  if( !cs ) return SQLITE_OK;

  if( !pCur->singleCommit ){
    doltliteGetSessionHead(pVtab->db, &head);
  }

  rc = doltliteCommitQueueInit(&pCur->queue, &head);
  if( rc!=SQLITE_OK ) return rc;

  if( !pCur->singleCommit ){
    int nBr; const BranchRef *aBr;
    refsTableGetBranches(&cs->refs, &nBr, &aBr);
    for( i = 0; i < nBr; i++ ){
      rc = doltliteCommitQueueEnqueue(&pCur->queue, &aBr[i].commitHash);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  if( !pCur->singleCommit ){
    int nTg; const TagRef *aTg;
    refsTableGetTags(&cs->refs, &nTg, &aTg);
    for( i = 0; i < nTg; i++ ){
      rc = doltliteCommitQueueEnqueue(&pCur->queue, &aTg[i].commitHash);
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  if( pCur->queue.qTail == 0 ) return SQLITE_OK;
  return caLoadNextCommit(pCur, pVtab->db);
}

static int caEof(sqlite3_vtab_cursor *pCursor){
  return !((CommitAncestorsCursor*)pCursor)->hasRow;
}

static int caColumn(
  sqlite3_vtab_cursor *pCursor,
  sqlite3_context *ctx,
  int iCol
){
  CommitAncestorsCursor *pCur = (CommitAncestorsCursor*)pCursor;
  DoltliteCommit *c;
  int idx;

  if( !pCur->hasRow ) return SQLITE_OK;
  c = &pCur->curCommit;
  idx = pCur->curParentIdx;

  switch( iCol ){
    case 0:
      sqlite3_result_text(ctx, pCur->zCurHex, -1, SQLITE_TRANSIENT);
      break;
    case 1: {
      int realParents = doltliteCommitParentCount(c);
      if( realParents == 0 ){
        sqlite3_result_null(ctx);
      }else if( idx < realParents ){
        const ProllyHash *pParent = doltliteCommitParentHash(c, idx);
        if( !pParent || prollyHashIsEmpty(pParent) ){
          sqlite3_result_null(ctx);
        }else{
          char zHex[PROLLY_HASH_SIZE*2+1];
          doltliteHashToHex(pParent, zHex);
          sqlite3_result_text(ctx, zHex, -1, SQLITE_TRANSIENT);
        }
      }else{
        sqlite3_result_null(ctx);
      }
      break;
    }
    case 2:
      sqlite3_result_int(ctx, idx);
      break;
  }
  return SQLITE_OK;
}

static int caRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  CommitAncestorsCursor *pCur = (CommitAncestorsCursor*)pCursor;
  u64 h = doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET, pCur->zCurHex);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aI64(h, pCur->curParentIdx);
  *pRowid = doltliteFnv1aRowid(h);
  return SQLITE_OK;
}

static int caBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  pInfo->estimatedCost = 1000.0;
  pInfo->estimatedRows = 100;
  return doltliteBestIndexEq(pInfo, 0);
}

static sqlite3_module commitAncestorsModule = {
  0, 0,
  doltliteVtabConnectSchema, caBestIndex, doltliteVtabDisconnect, 0,
  caOpen, caClose, caFilter, caNext,
  caEof, caColumn, caRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

int doltliteCommitAncestorsRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_commit_ancestors",
                                      &commitAncestorsModule,
                                      (void*)commitAncestorsSchema);
}

#endif
