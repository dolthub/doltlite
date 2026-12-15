
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_btree_int.h"
#include "prolly_hash.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include "doltlite_register.h"
#include "doltlite_cmd.h"

#include <string.h>

const char *doltliteGetSigningKey(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  return p && p->zSigningKey ? p->zSigningKey : "";
}

int doltliteSetSigningKey(sqlite3 *db, const char *zKey){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  char *zNew = 0;
  if( !p ) return SQLITE_MISUSE;
  if( zKey && zKey[0] ){
    zNew = sqlite3_mprintf("%s", zKey);
    if( !zNew ) return SQLITE_NOMEM;
  }
  sqlite3_free(p->zSigningKey);
  p->zSigningKey = zNew;
  return SQLITE_OK;
}

/* The next commit this connection creates is signed. Cleared by the caller
** once its command ends, whether or not a commit was created. */
void doltliteSetSignNext(sqlite3 *db, int bSign, const char *zKey){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  if( p ){
    p->bSignNext = bSign!=0;
    p->zSignKeyNext = bSign && zKey && zKey[0] ? zKey : 0;
  }
}

/* Ownership passes to the caller. */
char *doltliteTakeSignError(sqlite3 *db){
  Btree *p = db && db->nDb>0 ? db->aDb[0].pBt : 0;
  char *z = p ? p->zSignErr : 0;
  if( p ) p->zSignErr = 0;
  return z;
}

/* Process-wide default, set once at start-up before any connection opens. */
static int (*xDefaultCommitSign)(void*, const char*, const unsigned char*, int,
                                 unsigned char**, int*, char**) = 0;
static void *pDefaultCommitSignArg = 0;

int doltliteCommitSignIfAsked(sqlite3 *db, DoltliteCommit *c){
  int (*xSign)(void*, const char*, const unsigned char*, int,
               unsigned char**, int*, char**);
  void *pSignArg;
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  u8 *pPayload = 0;
  unsigned char *pSig = 0;
  char *zErr = 0;
  int nPayload = 0;
  int nSig = 0;
  int rc;
  if( !p || !p->bSignNext ) return SQLITE_OK;
  sqlite3_free(p->zSignErr);
  p->zSignErr = 0;
  sqlite3_free(c->aSignature);
  c->aSignature = 0;
  c->nSignature = 0;
  xSign = p->xCommitSign ? p->xCommitSign : xDefaultCommitSign;
  pSignArg = p->xCommitSign ? p->pCommitSignArg : pDefaultCommitSignArg;
  if( !xSign ){
    p->zSignErr = sqlite3_mprintf(
        "commit signing is not available: no signer is configured");
    return SQLITE_AUTH;
  }
  rc = doltliteCommitSignedPayload(c, &pPayload, &nPayload);
  if( rc!=SQLITE_OK ) return rc;
  rc = xSign(pSignArg,
             p->zSignKeyNext ? p->zSignKeyNext
               : p->zSigningKey ? p->zSigningKey : "", pPayload,
             nPayload, &pSig, &nSig, &zErr);
  sqlite3_free(pPayload);
  if( rc!=SQLITE_OK || !pSig || nSig<=0 ){
    sqlite3_free(pSig);
    p->zSignErr = zErr ? zErr : sqlite3_mprintf("commit signing failed");
    return SQLITE_AUTH;
  }
  sqlite3_free(zErr);
  c->aSignature = pSig;
  c->nSignature = nSig;
  return SQLITE_OK;
}

SQLITE_API int SQLITE_APICALL doltlite_commit_signer(
  sqlite3 *db,
  int (*xSign)(void*, const char*, const unsigned char*, int,
               unsigned char**, int*, char**),
  void *pArg
){
  Btree *p;
  if( !db ){
    xDefaultCommitSign = xSign;
    pDefaultCommitSignArg = pArg;
    return SQLITE_OK;
  }
#ifdef SQLITE_ENABLE_API_ARMOR
  if( !sqlite3SafetyCheckOk(db) ) return SQLITE_MISUSE_BKPT;
#endif
  sqlite3_mutex_enter(db->mutex);
  p = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( p ){
    p->xCommitSign = xSign;
    p->pCommitSignArg = pArg;
  }
  sqlite3_mutex_leave(db->mutex);
  return p ? SQLITE_OK : SQLITE_MISUSE;
}

static int (*xDefaultCommitVerify)(void*, const unsigned char*, int,
                                   const unsigned char*, int, char**) = 0;
static void *pDefaultCommitVerifyArg = 0;

SQLITE_API int SQLITE_APICALL doltlite_commit_verifier(
  sqlite3 *db,
  int (*xVerify)(void*, const unsigned char*, int,
                 const unsigned char*, int, char**),
  void *pArg
){
  Btree *p;
  if( !db ){
    xDefaultCommitVerify = xVerify;
    pDefaultCommitVerifyArg = pArg;
    return SQLITE_OK;
  }
#ifdef SQLITE_ENABLE_API_ARMOR
  if( !sqlite3SafetyCheckOk(db) ) return SQLITE_MISUSE_BKPT;
#endif
  sqlite3_mutex_enter(db->mutex);
  p = db->nDb>0 ? db->aDb[0].pBt : 0;
  if( p ){
    p->xCommitVerify = xVerify;
    p->pCommitVerifyArg = pArg;
  }
  sqlite3_mutex_leave(db->mutex);
  return p ? SQLITE_OK : SQLITE_MISUSE;
}

/* What dolt_log.signature shows: the verifier's account of the signature, or
** the stored signature when no verifier is registered. */
void doltliteResultCommitSignature(
  sqlite3_context *ctx,
  sqlite3 *db,
  const DoltliteCommit *c
){
  int (*xVerify)(void*, const unsigned char*, int,
                 const unsigned char*, int, char**);
  void *pArg;
  Btree *p = db->nDb>0 ? db->aDb[0].pBt : 0;
  u8 *pPayload = 0;
  int nPayload = 0;
  char *zResult = 0;
  int rc;
  if( !c->aSignature || c->nSignature<=0 ){
    sqlite3_result_text(ctx, "", 0, SQLITE_STATIC);
    return;
  }
  xVerify = p && p->xCommitVerify ? p->xCommitVerify : xDefaultCommitVerify;
  pArg = p && p->xCommitVerify ? p->pCommitVerifyArg : pDefaultCommitVerifyArg;
  if( !xVerify ){
    sqlite3_result_text(ctx, (const char*)c->aSignature, c->nSignature,
                        SQLITE_TRANSIENT);
    return;
  }
  rc = doltliteCommitSignedPayload(c, &pPayload, &nPayload);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  rc = xVerify(pArg, pPayload, nPayload, c->aSignature, c->nSignature,
               &zResult);
  sqlite3_free(pPayload);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error(ctx,
        zResult ? zResult : "commit signature verification failed", -1);
    sqlite3_free(zResult);
    return;
  }
  if( zResult ){
    sqlite3_result_text(ctx, zResult, -1, sqlite3_free);
  }else{
    sqlite3_result_text(ctx, "", 0, SQLITE_STATIC);
  }
}

/* dolt_signature(ref): the stored signature of a commit, or NULL. */
static void doltliteSignatureFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  const char *zRef = (const char*)sqlite3_value_text(argv[0]);
  ProllyHash hash;
  DoltliteCommit commit;
  int rc;
  (void)argc;
  if( !zRef ){
    sqlite3_result_null(context);
    return;
  }
  rc = doltliteResolveRef(db, zRef, &hash);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, &hash, &commit);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }
  if( commit.nSignature>0 ){
    sqlite3_result_text(context, (const char*)commit.aSignature,
                        commit.nSignature, SQLITE_TRANSIENT);
  }
  doltliteCommitClear(&commit);
}

void doltliteSignRegisterBuiltins(void){
  static FuncDef def;
  doltliteRegisterBuiltinScalarFunc(&def, "dolt_signature", 1, SQLITE_UTF8, 0,
                                    doltliteSignatureFunc);
}

#endif
