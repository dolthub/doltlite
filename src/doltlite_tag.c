
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_branch_int.h"
#include <string.h>
#include <time.h>

typedef struct TagMutationCtx TagMutationCtx;
struct TagMutationCtx {
  const char *zName;
  const char *zCommitRef;
  ProllyHash commitHash;
  int resolveRc;
  const char *zTagger;
  const char *zEmail;
  i64 timestamp;
  const char *zMessage;
};

static void tagSealSavepointError(sqlite3_context *ctx){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  (void)doltliteVcSealSavepointError(db);
}

static int mutateTagRef(sqlite3 *db, ChunkStore *cs, void *pArg){
  TagMutationCtx *p = (TagMutationCtx*)pArg;
  if( !doltliteUserRefNameIsValid(p->zName) ) return SQLITE_CONSTRAINT;
  p->resolveRc = doltliteResolveRefForMutation(db, p->zCommitRef,
                                             &p->commitHash);
  if( p->resolveRc!=SQLITE_OK ) return p->resolveRc;
  return chunkStoreAddTagFull(cs, p->zName, &p->commitHash,
                              p->zTagger, p->zEmail,
                              p->timestamp, p->zMessage);
}

typedef struct TagDeleteCtx TagDeleteCtx;
struct TagDeleteCtx {
  int nName;
  const char **azName;
};

static int mutateTagDelete(sqlite3 *db, ChunkStore *cs, void *pArg){
  TagDeleteCtx *p = (TagDeleteCtx*)pArg;
  int i, j;
  int rc;
  (void)db;
  for(i=0; i<p->nName; i++){
    rc = chunkStoreFindTag(cs, p->azName[i], 0);
    if( rc!=SQLITE_OK ) return rc;
  }
  for(i=0; i<p->nName; i++){
    int isDup = 0;
    for(j=0; j<i; j++){
      if( strcmp(p->azName[j], p->azName[i])==0 ){
        isDup = 1;
        break;
      }
    }
    if( isDup ) continue;
    rc = chunkStoreDeleteTag(cs, p->azName[i]);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static void tagFinishRefMutation(
  sqlite3_context *ctx,
  sqlite3 *db,
  int hadExplicitTxn,
  int bHookApproved,
  int rc,
  const char *zNotFound,
  const char *zExists
){
  if( rc==SQLITE_CONSTRAINT && doltliteSessionHasUnresolvedConflicts(db) ){
    doltliteVcResultError(ctx, db,
      "cannot update refs: unresolved merge conflicts");
    return;
  }
  if( rc!=SQLITE_OK ){
    tagSealSavepointError(ctx);
    doltliteRefResultError(ctx, rc, zNotFound, zExists);
    return;
  }
  if( doltliteVcSealRefMutationTxn(ctx, hadExplicitTxn, bHookApproved)!=SQLITE_OK ){
    return;
  }
  sqlite3_result_int(ctx, 0);
}

static void doltTagParsedFunc(
  sqlite3_context *ctx,
  int isDelete,
  int nPositional,
  const char **azPositional,
  const char *zMessage,
  const char *zAuthor
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  TagMutationCtx m;
  const char *arg0 = nPositional>0 ? azPositional[0] : 0;
  const char *zCommitRef = nPositional>1 ? azPositional[1] : 0;
  char *zParsedTagger = 0;
  char *zParsedEmail = 0;
  int hadExplicitTxn = !db->autoCommit;
  int bHookApproved = 0;
  int bPrecheckFailed = 0;
  int rc;

  if( !cs ){
    doltliteVcResultError(ctx, db, doltliteIsStockSqliteDb(db)
        ? doltliteVcUnavailableMessage(db) : "no database");
    return;
  }
  if( nPositional<1 ){ doltliteVcResultError(ctx, db, "tag name required"); return; }

  memset(&m, 0, sizeof(m));

  if( isDelete ){
    TagDeleteCtx d;
    d.nName = nPositional;
    d.azName = azPositional;
    rc = doltliteRunRefPrecheck(
        ctx, hadExplicitTxn, &bHookApproved, &bPrecheckFailed,
        mutateTagDelete, &d, 0);
    if( bPrecheckFailed ) return;
    if( rc==SQLITE_OK ) rc = doltliteMutateRefs(db, mutateTagDelete, &d);
    tagFinishRefMutation(ctx, db, hadExplicitTxn, bHookApproved, rc,
                         "tag not found", 0);
    return;
  }

  if( !doltliteUserRefNameIsValid(arg0) ){
    doltliteVcResultError(ctx, db, "invalid tag name");
    return;
  }


  if( nPositional>2 ){
    doltliteVcResultError(ctx, db, "too many positional arguments to dolt_tag");
    return;
  }

  m.zCommitRef = zCommitRef;
  if( zAuthor ){
    rc = doltliteCmdParseAuthor(ctx, zAuthor,
                                &zParsedTagger, &zParsedEmail);
    if( rc!=SQLITE_OK ){
      tagSealSavepointError(ctx);
      return;
    }
    m.zTagger = zParsedTagger;
    m.zEmail  = zParsedEmail;
  }else{
    m.zTagger = doltliteGetAuthorName(db);
    m.zEmail  = doltliteGetAuthorEmail(db);
  }
  m.timestamp = (i64)time(0);
  m.zMessage = zMessage ? zMessage : "";
  m.zName = arg0;

  rc = doltliteRunRefPrecheck(
      ctx, hadExplicitTxn, &bHookApproved, &bPrecheckFailed,
      mutateTagRef, &m, 0);
  if( !bPrecheckFailed && rc==SQLITE_OK ){
    rc = doltliteMutateRefs(db, mutateTagRef, &m);
  }
  sqlite3_free(zParsedTagger);
  sqlite3_free(zParsedEmail);
  if( bPrecheckFailed ) return;
  if( m.resolveRc!=SQLITE_OK ){
    tagSealSavepointError(ctx);
    doltliteRefResultError(ctx, m.resolveRc,
                           "commit not found", "commit not found");
    return;
  }
  tagFinishRefMutation(ctx, db, hadExplicitTxn, bHookApproved, rc,
                       "tag not found", "tag already exists");
}

static void doltTagFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  DoltliteCmdArgs args;
  int isDelete = 0;
  const char *zMessage = 0;
  const char *zAuthor = 0;
  DoltliteCmdOption aOption[] = {
    { "delete", 'd', DOLTLITE_CMD_OPTION_FLAG, &isDelete, 0 },
    { "message", 'm', DOLTLITE_CMD_OPTION_VALUE, 0, &zMessage },
    { "author", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &zAuthor }
  };
  int rc;

  if( doltliteCmdRejectInWriteStatement(ctx, "tag") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( argc<1 ){
    doltliteVcResultError(ctx, sqlite3_context_db_handle(ctx),
                          "tag name required");
    return;
  }
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ){
    tagSealSavepointError(ctx);
    return;
  }
  if( isDelete && (zMessage || zAuthor) ){
    doltliteCmdArgsClear(&args);
    doltliteVcResultError(ctx, sqlite3_context_db_handle(ctx),
                          "too many positional arguments to dolt_tag");
    return;
  }
  doltTagParsedFunc(ctx, isDelete, args.nPositional, args.azPositional,
                    zMessage, zAuthor);
  doltliteCmdArgsClear(&args);
}

typedef struct TagCur TagCur;
struct TagCur {
  /* Cursor-owned copy at xFilter: dolt_tag() in the same statement may reallocate cs->refs. */
  DoltliteRowCursor row;
  TagRef *aSnap;
};

static const DoltliteSimpleVtabSpec tagSpec = {
  "CREATE TABLE x("
    "tag_name TEXT, "
    "tag_hash TEXT, "
    "tagger TEXT, "
    "email TEXT, "
    "date TEXT, "
    "message TEXT"
  ")",
  sizeof(TagCur)
};

static void tagCurClearSnapshot(TagCur *pCur){
  int i;
  for(i=0; i<pCur->row.nRows; i++){
    sqlite3_free(pCur->aSnap[i].zName);
    sqlite3_free(pCur->aSnap[i].zTagger);
    sqlite3_free(pCur->aSnap[i].zEmail);
    sqlite3_free(pCur->aSnap[i].zMessage);
  }
  sqlite3_free(pCur->aSnap);
  pCur->aSnap = 0;
  pCur->row.nRows = 0;
  pCur->row.iRow = 0;
}

static int tagCurSnapshot(TagCur *pCur, const TagRef *aTg, int nTg){
  int i;
  tagCurClearSnapshot(pCur);
  if( nTg<=0 ) return SQLITE_OK;
  pCur->aSnap = (TagRef*)sqlite3_malloc64((sqlite3_uint64)nTg*sizeof(TagRef));
  if( !pCur->aSnap ) return SQLITE_NOMEM;
  memset(pCur->aSnap, 0, (size_t)nTg*sizeof(TagRef));
  for(i=0; i<nTg; i++){
    TagRef *pDst = &pCur->aSnap[i];
    const TagRef *pSrc = &aTg[i];
    pCur->row.nRows = i+1;
    pDst->commitHash = pSrc->commitHash;
    pDst->timestamp = pSrc->timestamp;
    pDst->zName = sqlite3_mprintf("%s", pSrc->zName ? pSrc->zName : "");
    pDst->zTagger = pSrc->zTagger ? sqlite3_mprintf("%s", pSrc->zTagger) : 0;
    pDst->zEmail = pSrc->zEmail ? sqlite3_mprintf("%s", pSrc->zEmail) : 0;
    pDst->zMessage = pSrc->zMessage ? sqlite3_mprintf("%s", pSrc->zMessage) : 0;
    if( !pDst->zName
     || (pSrc->zTagger && !pDst->zTagger)
     || (pSrc->zEmail && !pDst->zEmail)
     || (pSrc->zMessage && !pDst->zMessage) ){
      tagCurClearSnapshot(pCur);
      return SQLITE_NOMEM;
    }
  }
  return SQLITE_OK;
}

static int tagClose(sqlite3_vtab_cursor *pCursor){
  TagCur *pCur = (TagCur*)pCursor;
  tagCurClearSnapshot(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int tagFilter(sqlite3_vtab_cursor *pCursor, int idxNum,
    const char *idxStr, int argc, sqlite3_value **argv){
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)pCursor->pVtab;
  TagCur *pCur = (TagCur*)pCursor;
  ChunkStore *cs = doltliteGetChunkStore(pVtab->db);
  int nTg = 0;
  const TagRef *aTg = 0;
  (void)idxStr;
  tagCurClearSnapshot(pCur);
  if( !cs ) return SQLITE_OK;
  refsTableGetTags(&cs->refs, &nTg, &aTg);
  if( idxNum==1 && argc==1 ){
    const char *zName;
    int i;
    if( sqlite3_value_type(argv[0])==SQLITE_NULL ) return SQLITE_OK;
    zName = (const char*)sqlite3_value_text(argv[0]);
    if( !zName ) return SQLITE_NOMEM;
    i = csFindNamedRef(cs->refs.aTags, cs->refs.nTags,
                       (int)sizeof(TagRef), zName);
    if( i<0 ) return SQLITE_OK;
    aTg += i;
    nTg = 1;
  }
  return tagCurSnapshot(pCur, aTg, nTg);
}
static int tagColumn(sqlite3_vtab_cursor *pCursor, sqlite3_context *ctx, int col){
  TagCur *pCur = (TagCur*)pCursor;
  const TagRef *t;
  if( pCur->row.iRow >= pCur->row.nRows ) return SQLITE_OK;
  t = &pCur->aSnap[pCur->row.iRow];
  switch(col){
    case 0:
      sqlite3_result_text(ctx, t->zName, -1, SQLITE_TRANSIENT);
      break;
    case 1: {
      char h[PROLLY_HASH_SIZE*2+1];
      doltliteHashToHex(&t->commitHash, h);
      sqlite3_result_text(ctx, h, -1, SQLITE_TRANSIENT);
      break;
    }
    case 2:
      sqlite3_result_text(ctx, t->zTagger ? t->zTagger : "",
                          -1, SQLITE_TRANSIENT);
      break;
    case 3:
      sqlite3_result_text(ctx, t->zEmail ? t->zEmail : "",
                          -1, SQLITE_TRANSIENT);
      break;
    case 4: {
      doltliteResultTimestamp(ctx, t->timestamp);
      break;
    }
    case 5:
      sqlite3_result_text(ctx, t->zMessage ? t->zMessage : "",
                          -1, SQLITE_TRANSIENT);
      break;
  }
  return SQLITE_OK;
}
static int tagRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  TagCur *c = (TagCur*)pCursor;
  *pRowid = doltliteFnv1aRowid(doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET,
                                              c->aSnap[c->row.iRow].zName));
  return SQLITE_OK;
}
static int tagBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  pInfo->estimatedCost = 10;
  pInfo->estimatedRows = 5;
  return doltliteBestIndexEq(pInfo, 0);
}

static sqlite3_module tagModule = {
  0,0,doltliteVtabConnectSpec,tagBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,tagClose,tagFilter,doltliteRowCursorNext,
  doltliteRowCursorEof,tagColumn,tagRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

/* dolt_migrate_tag(name, commit_hash, tagger, email, unix_seconds, message):
** create a tag with exact preserved metadata (including empty tagger, special
** characters in tagger, and original timestamp) during storage-format migration. */
static void doltMigrateTagFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  TagMutationCtx m;
  const char *zName = (const char*)sqlite3_value_text(argv[0]);
  const char *zCommitRef = (const char*)sqlite3_value_text(argv[1]);
  const char *zTagger = (const char*)sqlite3_value_text(argv[2]);
  const char *zEmail = (const char*)sqlite3_value_text(argv[3]);
  i64 ts = sqlite3_value_int64(argv[4]);
  const char *zMessage = (const char*)sqlite3_value_text(argv[5]);
  int hadExplicitTxn = !db->autoCommit;
  int bHookApproved = 0;
  int bPrecheckFailed = 0;
  int rc;
  (void)argc;

  if( doltliteCmdRejectInWriteStatement(ctx, "migrate_tag") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  if( !cs ){
    doltliteVcResultError(ctx, db, doltliteIsStockSqliteDb(db)
        ? doltliteVcUnavailableMessage(db) : "no database");
    return;
  }
  if( !zName || !doltliteUserRefNameIsValid(zName) ){
    doltliteVcResultError(ctx, db, "invalid tag name");
    return;
  }
  if( !zCommitRef || !zCommitRef[0] ){
    doltliteVcResultError(ctx, db, "commit not found");
    return;
  }
  memset(&m, 0, sizeof(m));
  m.zName = zName;
  m.zCommitRef = zCommitRef;
  m.zTagger = zTagger ? zTagger : "";
  m.zEmail = zEmail ? zEmail : "";
  m.timestamp = ts;
  m.zMessage = zMessage ? zMessage : "";

  rc = doltliteRunRefPrecheck(
      ctx, hadExplicitTxn, &bHookApproved, &bPrecheckFailed,
      mutateTagRef, &m, 0);
  if( !bPrecheckFailed && rc==SQLITE_OK ){
    rc = doltliteMutateRefs(db, mutateTagRef, &m);
  }
  if( bPrecheckFailed ) return;
  if( m.resolveRc!=SQLITE_OK ){
    tagSealSavepointError(ctx);
    doltliteRefResultError(ctx, m.resolveRc,
                           "commit not found", "commit not found");
    return;
  }
  tagFinishRefMutation(ctx, db, hadExplicitTxn, bHookApproved, rc,
                       "tag not found", "tag already exists");
}

void doltliteTagRegisterBuiltins(void){
  static FuncDef aDef[2];
  doltliteRegisterBuiltinCommandFunc(&aDef[0], "dolt_tag", -1, doltTagFunc);
  doltliteRegisterBuiltinCommandFunc(&aDef[1], "dolt_migrate_tag", 6,
                                     doltMigrateTagFunc);
}

int doltliteTagRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_tags", &tagModule,
                                      (void*)&tagSpec);
}

#endif
