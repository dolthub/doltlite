
#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "doltlite_ancestor.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include <string.h>
#include <time.h>

static char *htBuildSchema(const DoltliteColInfo *ci){
  static const char *const azReserved[] = {
    "commit_hash", "committer", "commit_date", "start_ref"
  };
  sqlite3_str *pStr = sqlite3_str_new(0);
  char *z;
  if( !pStr ) return 0;
  sqlite3_str_appendall(pStr, "CREATE TABLE x(");
  if( doltliteAppendDisambiguatedColumnList(
          pStr,ci->azName,ci->nCol,"",", ",azReserved,
          ArraySize(azReserved),ci->iPkCol,ci->azDecl)!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return 0;
  }
  sqlite3_str_appendall(pStr, ", commit_hash TEXT, committer TEXT, commit_date TEXT"
                              ", start_ref TEXT HIDDEN)");
  z = sqlite3_str_finish(pStr);
  return z;
}

#define HIST_IDX_PK_EQ 0x01
#define HIST_IDX_PK_GE 0x02
#define HIST_IDX_PK_LE 0x04
#define HIST_IDX_PK_GT 0x08
#define HIST_IDX_PK_LT 0x10
#define HIST_IDX_COMMIT_EQ 0x20
#define HIST_IDX_START_REF 0x40
#define HIST_IDX_PK_ANY (HIST_IDX_PK_EQ|HIST_IDX_PK_GE|HIST_IDX_PK_LE|HIST_IDX_PK_GT|HIST_IDX_PK_LT)

typedef struct HistCursor HistCursor;
struct HistCursor {
  DoltliteVtabCursorCommon common;
  /* Invalid renders with the declared layout. */
  DoltliteSideCols side;
  DoltliteCommitQueue queue;
  char zCommitHex[PROLLY_HASH_SIZE*2+1];
  char *zCommitter;
  i64 commitDate;
  DoltlitePkScan pk;
  int singleCommit;
};



static void htCursorReset(HistCursor *c){
  doltliteVtabCommonReset(&c->common);
  doltliteSideColsClear(&c->side);
  sqlite3_free(c->zCommitter);
  c->zCommitter = 0;
  doltlitePkScanClear(&c->pk);
  doltliteCommitQueueClear(&c->queue);
}

static int htOpenTableAtCommit(HistCursor *c, sqlite3 *db,
    const char *zTableName, const ProllyHash *pCommitHash){
  DoltliteVtabCommon *v = (DoltliteVtabCommon*)c->common.base.pVtab;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  DoltliteCommit commit;
  ProllyHash tableRoot; u8 flags = 0;
  ProllyHash schemaHash;
  int rc;

  memset(&schemaHash, 0, sizeof(schemaHash));
  memset(&commit, 0, sizeof(commit));
  rc = doltliteLoadCommit(db, pCommitHash, &commit);
  if( rc!=SQLITE_OK ) return rc;

  doltliteHashToHex(pCommitHash, c->zCommitHex);
  sqlite3_free(c->zCommitter);
  c->zCommitter = sqlite3_mprintf("%s", commit.zName ? commit.zName : "");
  c->commitDate = commit.timestamp;
  if( !c->zCommitter ){
    doltliteCommitClear(&commit);
    return SQLITE_NOMEM;
  }

  if( !c->singleCommit ){
    rc = doltliteCommitQueueEnqueueParents(&c->queue, &commit);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&commit);
      return rc;
    }
  }

  rc = doltliteLoadTableRootByName(db, &commit.catalogHash, zTableName,
                                   &tableRoot, &flags, &schemaHash);
  if( rc==SQLITE_NOTFOUND ){
    doltliteCommitClear(&commit);
    return doltliteVtabMapChunkSourceError(c->common.base.pVtab, db, rc, SQLITE_OK);
  }
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&commit);
    return doltliteVtabMapChunkSourceError(c->common.base.pVtab, db, rc, rc);
  }
  rc = doltliteSideColsLoad(db, &commit.catalogHash, &schemaHash,
                            zTableName, &v->cols,
                            !prollyHashIsEmpty(&tableRoot), &c->side);
  doltliteCommitClear(&commit);
  if( rc!=SQLITE_OK ){
    return doltliteVtabMapChunkSourceError(c->common.base.pVtab, db, rc, rc);
  }

  return doltliteVtabOpenPkScan(&c->common, &c->pk, v, &c->side,
                                cs, pCache, &tableRoot, flags,
                                sqlite3FindTable(db, zTableName, "main"),
                                HIST_IDX_PK_EQ, HIST_IDX_PK_ANY);
}

static int htAdvance(HistCursor *c, sqlite3 *db, const char *zTableName){
  int rc;

  if( c->common.tblCurOpen ){
    rc = doltliteVtabStepPkScan(&c->common, &c->pk, HIST_IDX_PK_EQ);
    if( rc!=SQLITE_OK ) return rc;
    if( c->common.tblCurOpen ){
      return doltliteVtabCommonCaptureRowSide(&c->common, db, zTableName,
                                              &c->side);
    }
  }

  for(;;){
    ProllyHash cur;
    int hasHash;

    rc = doltliteCommitQueueNext(&c->queue, &cur, &hasHash);
    if( rc!=SQLITE_OK ) return rc;
    if( !hasHash ) break;

    rc = htOpenTableAtCommit(c, db, zTableName, &cur);
    if( rc!=SQLITE_OK ) return rc;

    if( c->common.tblCurOpen ){
      return doltliteVtabCommonCaptureRowSide(&c->common, db, zTableName,
                                              &c->side);
    }
  }

  c->common.hasRow = 0;
  return SQLITE_OK;
}

static int htConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  (void)pAux;
  return doltliteVtabConnectHistoricalTable(db, argc, argv,
                                            "dolt_history_",
                                            sizeof(DoltliteVtabCommon),
                                            htBuildSchema,
                                            ppVtab, pzErr);
}

static int htBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  DoltliteVtabCommon *vt = (DoltliteVtabCommon*)v;
  int i, iCommitEq = -1, iStartRef = -1, nArg = 0;
  int idxNum;
  int iPkCol = vt->cols.iPkCol;
  int iCommitCol = vt->cols.nCol;
  int iStartRefCol = vt->cols.nCol + 3;

  if( !doltliteVtabArgUsable(p, iStartRefCol) ) return SQLITE_CONSTRAINT;

  p->estimatedCost = 100000.0;
  p->estimatedRows = 100000;

  if( iPkCol>=0 ){
    (void)doltliteBestIndexIntPkRange(p, iPkCol,
        HIST_IDX_PK_EQ, HIST_IDX_PK_GE, HIST_IDX_PK_LE,
        HIST_IDX_PK_GT, HIST_IDX_PK_LT,
        100000.0, 100000, 100.0, 100, 1000.0, 1000, 0);
  }else{
    int nPkArg = 1;
    Table *pTab = sqlite3FindTable(vt->db, vt->zTableName, "main");
    Index *pPk = pTab ? sqlite3PrimaryKeyIndex(pTab) : 0;
    p->idxNum = 0;
    if( doltliteBestIndexClusteredPkEq(p, &vt->cols, pPk, HIST_IDX_PK_EQ,
                                       &nPkArg)!=SQLITE_OK ){
      return SQLITE_NOMEM;
    }
  }
  idxNum = p->idxNum;
  for(i=0; i<p->nConstraint; i++){
    if( p->aConstraintUsage[i].argvIndex>nArg ){
      nArg = p->aConstraintUsage[i].argvIndex;
    }
  }

  for(i=0; i<p->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &p->aConstraint[i];
    if( !pC->usable ) continue;
    if( pC->iColumn==iCommitCol
     && pC->op==SQLITE_INDEX_CONSTRAINT_EQ
     && doltliteVtabConstraintIsBinary(p, i)
     && !sqlite3DoltliteVtabConstraintIsCorrelated(p, i) ){
      iCommitEq = i;
    }else if( pC->iColumn==iStartRefCol
           && pC->op==SQLITE_INDEX_CONSTRAINT_EQ ){
      iStartRef = i;
    }
  }
  if( iCommitEq>=0 ){
    p->aConstraintUsage[iCommitEq].argvIndex = ++nArg;
    p->aConstraintUsage[iCommitEq].omit = 0;
    idxNum |= HIST_IDX_COMMIT_EQ;
    p->estimatedCost = (idxNum & HIST_IDX_PK_ANY) ? 10.0 : 50.0;
    p->estimatedRows = (idxNum & HIST_IDX_PK_ANY) ? 1 : 10;
  }
  if( iStartRef>=0 ){
    p->aConstraintUsage[iStartRef].argvIndex = ++nArg;
    p->aConstraintUsage[iStartRef].omit = 1;
    idxNum |= HIST_IDX_START_REF;
    if( iCommitEq<0 ){
      p->estimatedCost = 1000.0;
      p->estimatedRows = 1000;
    }
  }
  p->idxNum = idxNum;
  return SQLITE_OK;
}

static int htOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **pp){
  (void)pVtab;
  return doltliteVtabOpenCursor(pp, sizeof(HistCursor));
}

static int htClose(sqlite3_vtab_cursor *cur){
  HistCursor *c=(HistCursor*)cur;
  htCursorReset(c); sqlite3_free(c); return SQLITE_OK;
}

static int htFilter(sqlite3_vtab_cursor *cur,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  HistCursor *c=(HistCursor*)cur;
  DoltliteVtabCommon *v=(DoltliteVtabCommon*)cur->pVtab;
  ProllyHash head;
  ProllyHash startHash;
  ChunkStore *cs;
  int rc;
  int iArg = 0;
  int emptyPk = 0;
  int invalidCommit = 0;
  (void)idxStr;

  htCursorReset(c);
  memset(&startHash, 0, sizeof(startHash));
  c->singleCommit = 0;

  rc = doltliteVtabParsePkArgs(&c->pk, v, idxNum,
      HIST_IDX_PK_EQ, HIST_IDX_PK_GE, HIST_IDX_PK_LE,
      HIST_IDX_PK_GT, HIST_IDX_PK_LT,
      argc, argv, 0, &iArg, &emptyPk);
  if( rc!=SQLITE_OK ) return rc;
  if( idxNum & HIST_IDX_COMMIT_EQ ){
    const char *zHash = 0;
    if( iArg<argc ){
      rc = doltliteValueText(argv[iArg], &zHash);
      if( rc!=SQLITE_OK ) return rc;
    }
    if( !zHash || doltliteValueHasNul(argv[iArg])
     || doltliteHexToHash(zHash, &startHash)!=SQLITE_OK
     || prollyHashIsEmpty(&startHash) ){
      invalidCommit = 1;
    }else{
      c->singleCommit = 1;
    }
    iArg++;
  }

  cs = doltliteGetChunkStore(v->db);
  if( !cs ) return SQLITE_OK;

  if( idxNum & HIST_IDX_START_REF ){
    const char *zRef;
    if( iArg>=argc ) return SQLITE_OK;
    if( sqlite3_value_type(argv[iArg])==SQLITE_NULL ){
      sqlite3_free(cur->pVtab->zErrMsg);
      cur->pVtab->zErrMsg = sqlite3_mprintf(
          "dolt_history_%s: invalid argument: NULL", v->zTableName);
      return cur->pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
    }
    zRef = (const char*)sqlite3_value_text(argv[iArg]);
    if( !zRef ) return SQLITE_NOMEM;
    if( doltliteValueHasNul(argv[iArg]) ){
      sqlite3_free(cur->pVtab->zErrMsg);
      cur->pVtab->zErrMsg = sqlite3_mprintf(
          "dolt_history_%s: invalid argument: contains a NUL byte",
          v->zTableName);
      return cur->pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
    }
    rc = doltliteResolveRef(v->db, zRef, &head);
    if( rc==SQLITE_NOTFOUND ){
      int csRc;
      sqlite3_free(cur->pVtab->zErrMsg);
      cur->pVtab->zErrMsg = 0;
      csRc = doltliteVtabMapChunkSourceError(cur->pVtab, v->db, rc, SQLITE_OK);
      if( csRc!=SQLITE_OK ) return csRc;
      cur->pVtab->zErrMsg = sqlite3_mprintf("ref not found: %s", zRef);
      return cur->pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
    }
    if( rc!=SQLITE_OK ){
      return doltliteVtabMapChunkSourceError(cur->pVtab, v->db, rc, rc);
    }
  }else{
    doltliteGetSessionHead(v->db, &head);
    if( prollyHashIsEmpty(&head) ) return SQLITE_OK;
  }

  if( emptyPk || invalidCommit ) return SQLITE_OK;
  if( c->singleCommit ){
    int reachable = 0;
    rc = doltliteCommitIsReachable(v->db, &head, &startHash, &reachable);
    if( rc!=SQLITE_OK ) return rc;
    if( !reachable ) return SQLITE_OK;
    head = startHash;
  }

  if( (idxNum & HIST_IDX_PK_EQ) && v->cols.iPkCol<0 && v->cols.nPk>0 ){
    rc = doltliteSortKeyFromPkValues(v->db, v->zTableName,
                                     v->cols.nPk, argv,
                                     &c->pk.pPkBlob, &c->pk.nPkBlob);
    if( rc!=SQLITE_OK ) return rc;
  }

  rc = doltliteCommitQueueInit(&c->queue, &head);
  if( rc!=SQLITE_OK ) return rc;

  return htAdvance(c, v->db, v->zTableName);
}

static int htNext(sqlite3_vtab_cursor *cur){
  HistCursor *c=(HistCursor*)cur;
  DoltliteVtabCommon *v=(DoltliteVtabCommon*)cur->pVtab;
  return htAdvance(c, v->db, v->zTableName);
}

static int htRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *pRowid){
  HistCursor *c=(HistCursor*)cur;
  u64 h = doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET, c->zCommitHex);
  h = doltliteFnv1aSep(h);
  h ^= c->common.keyHash;
  *pRowid = doltliteFnv1aRowid(h);
  return SQLITE_OK;
}

static int htColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  HistCursor *c=(HistCursor*)cur;
  DoltliteVtabCommon *v=(DoltliteVtabCommon*)cur->pVtab;
  int nCols;
  if( !c->common.hasRow ) return SQLITE_OK;
  nCols=v->cols.nCol;

  if(nCols>0 && col<nCols){
    doltliteResultHistoricalCol(ctx, &c->side, &v->cols,
                          c->common.pVal, c->common.nVal,
                          c->common.intKey, c->common.rootIntKey, col,
                          doltliteHistoricalColAffinity(&c->side, &v->cols, col));
  }else{
    int fixedCol=col-nCols;
    switch(fixedCol){
      case 0:
        sqlite3_result_text(ctx,c->zCommitHex,-1,SQLITE_TRANSIENT);
        break;
      case 1:
        sqlite3_result_text(ctx,c->zCommitter,-1,SQLITE_TRANSIENT);
        break;
      case 2:
        doltliteResultTimestamp(ctx, c->commitDate);
        break;
    }
  }
  return SQLITE_OK;
}

static sqlite3_module historyModule = {
  0, htConnect, htConnect, htBestIndex,
  doltliteVtabCommonDisconnect, doltliteVtabCommonDisconnect,
  htOpen, htClose, htFilter, htNext,
  doltliteVtabCommonEof, htColumn, htRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

const sqlite3_module *doltliteHistoryTableModule(void){
  return &historyModule;
}

#endif
