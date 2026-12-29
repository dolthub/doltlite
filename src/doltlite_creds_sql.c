#ifndef DOLTLITE_ENABLE_REMOTES
#define DOLTLITE_ENABLE_REMOTES 1
#endif

#if defined(DOLTLITE_PROLLY) && DOLTLITE_ENABLE_REMOTES

#include "sqliteInt.h"
#include "chunk_store.h"
#include "doltlite_internal.h"
#include "doltlite_cmd.h"
#include "doltlite_creds.h"
#include "doltlite_remote_sql_int.h"
#include <string.h>
#include <stdlib.h>

#ifdef DOLTLITE_HAVE_AUTH

#define DOLTLITE_DEFAULT_LOGIN_URL "https://dolthub.com/settings/credentials"

static char *credsSqlActiveKid(sqlite3 *db){
  const char *session = sqlite3_get_clientdata(db, DOLTLITE_CREDS_SESSION);
  DoltliteCreds *cred = 0;
  char *kid = 0;
  if( session ){
    char *error = 0;
    doltliteCredsResolve(0, session, 0, &cred, 0, &error);
    sqlite3_free(error);
  }else{
    doltliteCredsLoadDefault(0, &cred);
  }
  if( cred ) kid = doltliteCredsKid(cred);
  doltliteCredsFree(cred);
  return kid;
}

static void credsSqlResultOwnedText(
  sqlite3_context *ctx,
  sqlite3 *db,
  char *zText
){
  if( zText ){
    sqlite3_result_text(ctx, zText, -1, SQLITE_TRANSIENT);
    sqlite3_free(zText);
  }else{
    doltliteVcResultError(ctx, db, "out of memory");
  }
}

static int credsSqlSelectDefault(DoltliteCreds *cred){
  char *kid = doltliteCredsKid(cred);
  int rc = kid ? doltliteCredsConfigSet(0, "user.creds", kid, 1) : 1;
  sqlite3_free(kid);
  return rc;
}

static char *credsSqlResolveKidArg(sqlite3_context *ctx, const char *name){
  DoltliteCreds *cred = 0;
  char *kid;
  if( strcmp(name, "anonymous")==0 ){
    kid = sqlite3_mprintf("anonymous");
    if( !kid ) sqlite3_result_error_nomem(ctx);
    return kid;
  }
  if( doltliteCredsLoadNamed(0, name, &cred) ){
    sqlite3_result_error(ctx, "no such credential or invalid private key", -1);
    return 0;
  }
  kid = doltliteCredsKid(cred);
  doltliteCredsFree(cred);
  if( !kid ) sqlite3_result_error_nomem(ctx);
  return kid;
}

static int credsSqlRequireTextArg(
  sqlite3_context *ctx,
  sqlite3_value *pVal,
  const char *zUsage,
  int bStrictType,
  const char **pzOut
){
  if( bStrictType ){
    const char *z;
    if( sqlite3_value_type(pVal)!=SQLITE_TEXT ){
      sqlite3_result_error(ctx, zUsage, -1);
      return 0;
    }
    z = (const char*)sqlite3_value_text(pVal);
    if( !z ){
      sqlite3_result_error_nomem(ctx);
      return 0;
    }
    *pzOut = z;
    return 1;
  }
  {
    int rc = doltliteValueText(pVal, pzOut);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return 0;
    }
    if( !*pzOut ){
      doltliteVcResultError(ctx, sqlite3_context_db_handle(ctx), zUsage);
      return 0;
    }
    return 1;
  }
}

static void doltCredsUseFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  static const char zUsage[] = "usage: dolt_creds_use(key [, 'session'])";
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *name, *scope = 0;
  char *kid;
  int rc;
  if( argc<1 || argc>2 ){
    sqlite3_result_error(ctx, zUsage, -1);
    return;
  }
  if( !credsSqlRequireTextArg(ctx, argv[0], zUsage, 1, &name) ) return;
  if( argc==2 && !credsSqlRequireTextArg(ctx, argv[1], zUsage, 1, &scope) ) return;
  if( scope && strcmp(scope, "session") ){
    sqlite3_result_error(ctx, "credential scope must be 'session'", -1);
    return;
  }
  kid = credsSqlResolveKidArg(ctx, name);
  if( !kid ) return;
  if( scope ){
    rc = sqlite3_set_clientdata(db, DOLTLITE_CREDS_SESSION, kid, sqlite3_free);
    if( rc!=SQLITE_OK ) sqlite3_result_error_code(ctx, rc);
    else sqlite3_result_int(ctx, 0);
  }else{
    rc = doltliteCredsConfigSet(0, "user.creds", kid, 0);
    sqlite3_free(kid);
    if( rc ) sqlite3_result_error(ctx, "failed to save credential selection", -1);
    else sqlite3_result_int(ctx, 0);
  }
}

static void doltCredsImportFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  static const char zUsage[] =
      "usage: dolt_creds_import(['--no-profile',] jwk_filename)";
  const char *path;
  DoltliteCreds *cred = 0;
  if( argc==2 && sqlite3_value_type(argv[0])==SQLITE_TEXT ){
    const char *opt = (const char*)sqlite3_value_text(argv[0]);
    if( !opt ){ sqlite3_result_error_nomem(ctx); return; }
    if( sqlite3_stricmp(opt, "--no-profile")==0 ){
      argc--;
      argv++;
    }
  }
  if( argc!=1 ){
    sqlite3_result_error(ctx, zUsage, -1);
    return;
  }
  if( !credsSqlRequireTextArg(ctx, argv[0], zUsage, 1, &path) ) return;
  if( doltliteCredsImport(path, &cred) ){
    sqlite3_result_error(ctx, "could not read a valid private JWK credential", -1);
  }else if( doltliteCredsSave(cred, 0) || credsSqlSelectDefault(cred) ){
    sqlite3_result_error(ctx, "failed to save imported credential or selection", -1);
  }else{
    sqlite3_result_int(ctx, 0);
  }
  doltliteCredsFree(cred);
}

static void doltCredsRmFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  int i;
  if( argc<1 ){
    sqlite3_result_error(ctx, "usage: dolt_creds_rm(key [, key ...])", -1);
    return;
  }
  for(i=0; i<argc; i++){
    const char *name = 0;
    int rc = doltliteValueText(argv[i], &name);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    if( !name || doltliteCredsExists(0, name) ){
      sqlite3_result_error(ctx, "no such credential or failed to remove credential", -1);
      return;
    }
  }
  for(i=0; i<argc; i++){
    const char *name = (const char*)sqlite3_value_text(argv[i]);
    if( doltliteCredsRemove(0, name) && doltliteCredsExists(0, name)==0 ){
      sqlite3_result_error(ctx, "no such credential or failed to remove credential", -1);
      return;
    }
  }
  sqlite3_result_int(ctx, 0);
}

static const char *credsSqlRemoteUrl(sqlite3 *db, const char *name){
  const char *url = 0;
  ChunkStore *cs;
  if( !name ) return 0;
  if( sqlite3_strnicmp(name, "https://", 8)==0 ) return name;
  cs = doltliteGetChunkStore(db);
  if( cs && chunkStoreFindRemote(cs, name, &url)==SQLITE_OK
   && url && sqlite3_strnicmp(url, "https://", 8)==0 ) return url;
  return 0;
}

static void doltCredsBindFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  static const char zUsage[] =
      "usage: dolt_creds_bind(remote_or_https_url, key)";
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *url, *name, *keyArg;
  char *key, *kid = 0;
  int rc;
  if( argc!=2 ){
    sqlite3_result_error(ctx, zUsage, -1);
    return;
  }
  if( !credsSqlRequireTextArg(ctx, argv[0], zUsage, 1, &name) ) return;
  if( !credsSqlRequireTextArg(ctx, argv[1], zUsage, 1, &keyArg) ) return;
  url = credsSqlRemoteUrl(db, name);
  if( !url ){
    sqlite3_result_error(ctx, "unknown remote or HTTPS URL required", -1);
    return;
  }
  kid = credsSqlResolveKidArg(ctx, keyArg);
  if( !kid ) return;
  key = doltliteCredsRemoteKey(url);
  rc = key ? doltliteCredsConfigSet(0, key, kid, 0) : 1;
  sqlite3_free(key);
  sqlite3_free(kid);
  if( rc ) sqlite3_result_error(ctx, "failed to save remote credential binding", -1);
  else sqlite3_result_int(ctx, 0);
}

typedef struct CredsRow CredsRow;
struct CredsRow {
  char *kid;
  char *pub;
  int active;
};
typedef struct CredsCur CredsCur;
struct CredsCur {
  DoltliteRowCursor row;
  CredsRow *rows;
};

static const DoltliteSimpleVtabSpec credsSpec = {
  "CREATE TABLE x(kid TEXT, public_key TEXT, active BOOLEAN, error TEXT)",
  sizeof(CredsCur)
};

static void credsRowsClear(CredsCur *c){
  int i;
  for(i=0; i<c->row.nRows; i++){
    sqlite3_free(c->rows[i].kid);
    sqlite3_free(c->rows[i].pub);
  }
  sqlite3_free(c->rows);
  c->rows = 0;
  c->row.nRows = c->row.iRow = 0;
}
static int credsConnect(sqlite3 *db, void *aux, int n, const char *const*a,
                        sqlite3_vtab **out, char **err){
  int rc = doltliteVtabConnectSpec(db, aux, n, a, out, err);
  if( rc==SQLITE_OK ) sqlite3_vtab_config(db, SQLITE_VTAB_DIRECTONLY);
  return rc;
}
static int credsBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  p->estimatedRows = 10;
  return SQLITE_OK;
}
static int credsClose(sqlite3_vtab_cursor *cur){
  credsRowsClear((CredsCur*)cur);
  sqlite3_free(cur);
  return SQLITE_OK;
}
static int credsFilter(sqlite3_vtab_cursor *cur, int idx, const char *str,
                       int argc, sqlite3_value **argv){
  CredsCur *c = (CredsCur*)cur;
  sqlite3 *db = ((DoltliteSimpleVtab*)cur->pVtab)->db;
  char *activeKid = 0;
  char **kids = 0;
  int n = 0, i, rc = SQLITE_OK;
  (void)idx; (void)str; (void)argc; (void)argv;
  credsRowsClear(c);
  if( doltliteCredsList(0, &kids, &n) ) return SQLITE_IOERR;
  activeKid = credsSqlActiveKid(db);
  if( n ){
    c->rows = sqlite3_malloc64(n * sizeof(CredsRow));
    if( !c->rows ){ rc = SQLITE_NOMEM; goto done; }
    memset(c->rows, 0, n * sizeof(CredsRow));
    c->row.nRows = n;
  }
  for(i=0; i<n; i++){
    DoltliteCreds *cred = 0;
    c->rows[i].kid = kids[i];
    kids[i] = 0;
    if( !doltliteCredsLoad(0, c->rows[i].kid, &cred) ){
      c->rows[i].pub = doltliteCredsPubKeyB32(cred);
      doltliteCredsFree(cred);
      if( !c->rows[i].pub ){ rc = SQLITE_NOMEM; break; }
      c->rows[i].active = activeKid && strcmp(activeKid, c->rows[i].kid)==0;
    }
  }
done:
  sqlite3_free(activeKid);
  doltliteCredsFreeList(kids, n);
  return rc;
}
static int credsColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  CredsCur *c = (CredsCur*)cur;
  CredsRow *r = &c->rows[c->row.iRow];
  if( col==0 ) sqlite3_result_text(ctx, r->kid, -1, SQLITE_TRANSIENT);
  else if( col==1 ) sqlite3_result_text(ctx, r->pub, -1, SQLITE_TRANSIENT);
  else if( col==2 ) sqlite3_result_int(ctx, r->active);
  else if( !r->pub ) sqlite3_result_text(ctx, "unreadable or invalid credential", -1, SQLITE_STATIC);
  return SQLITE_OK;
}
static const sqlite3_module credsModule = {
  0,0,credsConnect,credsBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,credsClose,credsFilter,doltliteRowCursorNext,
  doltliteRowCursorEof,credsColumn,doltliteRowCursorRowid0,
  0,0,0,0,0,0,0,0,0,0,0,0
};

static void doltCredsNewFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  DoltliteCreds *cred = 0;
  char *kid = 0, *pub = 0, *msg = 0, *dir = 0;
  const char *loginUrl;
  (void)argv;
  if( argc!=0 ){
    sqlite3_result_error(ctx, "dolt_creds_new() takes no arguments", -1);
    return;
  }

  if( doltliteCredsGenerate(&cred)!=0 ){
    doltliteVcResultError(ctx, db, "failed to generate credential");
    return;
  }
  dir = doltliteCredsDir();
  if( !dir || doltliteCredsSave(cred, dir)!=0 ){
    doltliteCredsFree(cred);
    msg = sqlite3_mprintf("failed to save credential under %s",
        dir ? dir : "DOLTLITE_CREDS_DIR or HOME (not set)");
    if( msg ) doltliteVcResultError(ctx, db, msg);
    else sqlite3_result_error_nomem(ctx);
    sqlite3_free(msg);
    sqlite3_free(dir);
    return;
  }
  sqlite3_free(dir);

  if( credsSqlSelectDefault(cred) ){
    kid = doltliteCredsKid(cred);
    if( kid ) (void)doltliteCredsRemove(0, kid);
    sqlite3_free(kid);
    doltliteCredsFree(cred);
    sqlite3_result_error(ctx, "failed to save credential selection", -1);
    return;
  }
  kid = doltliteCredsKid(cred);
  pub = doltliteCredsPubKeyB32(cred);
  loginUrl = getenv("DOLTLITE_LOGIN_URL");
  if( !loginUrl || !*loginUrl ) loginUrl = DOLTLITE_DEFAULT_LOGIN_URL;

  if( kid && pub ){
    msg = sqlite3_mprintf(
        "Created credential %s\n"
        "Add this public key to your DoltHub account, then push:\n"
        "  %s#%s\n"
        "(public key: %s)",
        kid, loginUrl, pub, pub);
  }
  credsSqlResultOwnedText(ctx, db, msg);

  sqlite3_free(kid);
  sqlite3_free(pub);
  doltliteCredsFree(cred);
}

static void doltCredsExportFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  static const char zUsage[] =
      "usage: dolt_creds('export', <kid> [, <authorized-keys-dir>])";
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *kid = 0;
  const char *dir = 0;
  DoltliteCreds *cred = 0;
  if( argc<1 || argc>2 ){
    doltliteVcResultError(ctx, db, zUsage);
    return;
  }
  if( !credsSqlRequireTextArg(ctx, argv[0], zUsage, 0, &kid) ) return;
  if( argc==2 && !credsSqlRequireTextArg(ctx, argv[1], zUsage, 0, &dir) ){
    return;
  }
  if( doltliteCredsLoadNamed(0, kid, &cred)!=0 ){
    doltliteVcResultError(ctx, db, "no such credential");
    return;
  }
  if( argc==1 ){
    credsSqlResultOwnedText(ctx, db, doltliteCredsToPublicJwk(cred));
  }else{
    if( doltliteCredsSavePublic(cred, dir)!=0 ){
      doltliteVcResultError(ctx, db, "failed to export public credential");
    }else{
      credsSqlResultOwnedText(ctx, db, sqlite3_mprintf(
          "Exported public credential %s to %s", kid, dir));
    }
  }
  doltliteCredsFree(cred);
}

static void doltCredsFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *action = "list";

  if( argc>=1 && sqlite3_value_type(argv[0])!=SQLITE_NULL ){
    action = (const char*)sqlite3_value_text(argv[0]);
    if( !action ){ sqlite3_result_error_nomem(ctx); return; }
  }

  if( strcmp(action, "use")==0 ){
    doltCredsUseFunc(ctx, argc-1, argv+1);
    return;
  }else if( strcmp(action, "import")==0 ){
    doltCredsImportFunc(ctx, argc-1, argv+1);
    return;
  }else if( strcmp(action, "bind")==0 ){
    doltCredsBindFunc(ctx, argc-1, argv+1);
    return;
  }
  if( strcmp(action, "list")==0 || strcmp(action, "ls")==0 ){
    char **kids = 0;
    int n = 0, i;
    char *activeKid = 0;
    sqlite3_str *pStr;
    if( doltliteCredsList(0, &kids, &n)!=0 ){
      doltliteVcResultError(ctx, db, "failed to read ~/.doltlite/creds");
      return;
    }
    if( n==0 ){
      sqlite3_result_text(ctx, "no credentials; run SELECT dolt_creds_new()", -1,
                          SQLITE_STATIC);
      doltliteCredsFreeList(kids, n);
      return;
    }
    activeKid = credsSqlActiveKid(db);
    pStr = sqlite3_str_new(db);
    sqlite3_str_appendf(pStr, "%d credential(s):", n);
    for(i=0; i<n; i++){
      sqlite3_str_appendf(pStr, "\n%s %s",
          activeKid && strcmp(activeKid, kids[i])==0 ? "*" : " ", kids[i]);
    }
    credsSqlResultOwnedText(ctx, db, sqlite3_str_finish(pStr));
    sqlite3_free(activeKid);
    doltliteCredsFreeList(kids, n);
  }else if( strcmp(action, "rm")==0 || strcmp(action, "remove")==0 ){
    static const char zRmUsage[] = "usage: dolt_creds('rm', <kid>)";
    const char *kid = 0;
    if( argc<2 ){
      doltliteVcResultError(ctx, db, zRmUsage);
      return;
    }
    if( !credsSqlRequireTextArg(ctx, argv[1], zRmUsage, 0, &kid) ) return;
    if( doltliteCredsRemove(0, kid)!=0 ){
      doltliteVcResultError(ctx, db, "no such credential");
    }else{
      char *msg = sqlite3_mprintf("Removed credential %s", kid);
      if( msg ){
        sqlite3_result_text(ctx, msg, -1, SQLITE_TRANSIENT);
        sqlite3_free(msg);
      }else{
        sqlite3_result_int(ctx, 0);
      }
    }
  }else if( strcmp(action, "export")==0 ){
    doltCredsExportFunc(ctx, argc-1, argv+1);
  }else{
    doltliteVcResultError(ctx, db,
        "usage: dolt_creds(['list'] | 'rm', <kid> | 'export', <kid> "
        "[, <authorized-keys-dir>]); use SELECT dolt_creds_new() to create");
  }
}

void doltliteCredsSqlRegisterBuiltins(void){
  static const struct {
    const char *zName;
    void (*xFunc)(sqlite3_context*, int, sqlite3_value**);
  } aCmd[] = {
    { "dolt_creds_new",    doltCredsNewFunc },
    { "dolt_creds",        doltCredsFunc },
    { "dolt_creds_use",    doltCredsUseFunc },
    { "dolt_creds_import", doltCredsImportFunc },
    { "dolt_creds_rm",     doltCredsRmFunc },
    { "dolt_creds_export", doltCredsExportFunc },
    { "dolt_creds_bind",   doltCredsBindFunc },
  };
  static FuncDef aDef[7];
  int i;
  for(i=0; i<ArraySize(aCmd); i++){
    doltliteRegisterBuiltinCommandFunc(&aDef[i], aCmd[i].zName, -1,
                                       aCmd[i].xFunc);
  }
}

int doltliteCredsSqlRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_creds_ls",
                                      &credsModule, (void*)&credsSpec);
}

#endif

#endif
