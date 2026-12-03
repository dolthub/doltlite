#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "doltlite_internal.h"
#include "doltlite_vtab_util.h"
#include "prolly_cursor.h"
#include "doltlite_record.h"
#include <string.h>

#define NONLOCAL_SCHEMA_PREFIX "dolt_nonlocal:"

typedef struct NonlocalRule NonlocalRule;
struct NonlocalRule {
  char *zPattern;
  char *zRef;
  char *zRefTable;
  char *zOptions;
};

typedef struct NonlocalAttach NonlocalAttach;
struct NonlocalAttach {
  char *zRef;
  char *zSchema;
  char *zTarget;
};

struct DoltliteNonlocal {
  NonlocalRule *aRule;
  int nRule;
  char *zBranch;
  ProllyHash stamp;
  int bLoaded;
  int bStale;
  NonlocalAttach *aAttach;
  int nAttach;
  i64 nextAttachId;
  char **azMissing;
  int nMissing;
  ProllyHash refsSeen;
  u8 bSyncing;
};

static void nonlocalRulesClear(DoltliteNonlocal *p){
  int i;
  for(i=0; i<p->nRule; i++){
    sqlite3_free(p->aRule[i].zPattern);
    sqlite3_free(p->aRule[i].zRef);
    sqlite3_free(p->aRule[i].zRefTable);
    sqlite3_free(p->aRule[i].zOptions);
  }
  sqlite3_free(p->aRule);
  p->aRule = 0;
  p->nRule = 0;
  sqlite3_free(p->zBranch);
  p->zBranch = 0;
  p->bLoaded = 0;
}

static void nonlocalMissingClear(DoltliteNonlocal *p){
  int i;
  for(i=0; i<p->nMissing; i++) sqlite3_free(p->azMissing[i]);
  sqlite3_free(p->azMissing);
  p->azMissing = 0;
  p->nMissing = 0;
}

static int nonlocalIsMissing(DoltliteNonlocal *p, const char *zRef){
  int i;
  for(i=0; i<p->nMissing; i++){
    if( strcmp(p->azMissing[i], zRef)==0 ) return 1;
  }
  return 0;
}

void doltliteNonlocalFree(DoltliteNonlocal *p){
  int i;
  if( !p ) return;
  nonlocalRulesClear(p);
  nonlocalMissingClear(p);
  for(i=0; i<p->nAttach; i++){
    sqlite3_free(p->aAttach[i].zRef);
    sqlite3_free(p->aAttach[i].zSchema);
    sqlite3_free(p->aAttach[i].zTarget);
  }
  sqlite3_free(p->aAttach);
  sqlite3_free(p);
}

static DoltliteNonlocal *nonlocalState(sqlite3 *db, int bCreate){
  DoltliteNonlocal **pp = doltliteNonlocalSlot(db);
  if( !pp ) return 0;
  if( !*pp && bCreate ){
    *pp = sqlite3_malloc(sizeof(**pp));
    if( *pp ) memset(*pp, 0, sizeof(**pp));
  }
  return *pp;
}

static const char *nonlocalSessionBranch(sqlite3 *db){
  return doltliteIsDetached(db) ? "" : doltliteGetSessionBranch(db);
}

static const char *nonlocalRuleRef(DoltliteNonlocal *p, const NonlocalRule *r){
  return r->zRef && r->zRef[0] ? r->zRef : p->zBranch;
}

static void nonlocalToLower(char *z){
  for(; *z; z++) *z = sqlite3Tolower(*z);
}

static int nonlocalIsSystemName(const char *zName){
  return sqlite3_strnicmp(zName, "dolt_", 5)==0
      || sqlite3_strnicmp(zName, "sqlite_", 7)==0;
}

/* The first rule, in table_name order, whose pattern matches zName. */
static const NonlocalRule *nonlocalMatch(DoltliteNonlocal *p, const char *zName){
  char *zLower;
  int i;
  const NonlocalRule *pMatch = 0;
  if( !p || p->nRule==0 || !zName || nonlocalIsSystemName(zName) ) return 0;
  zLower = sqlite3_mprintf("%s", zName);
  if( !zLower ) return 0;
  nonlocalToLower(zLower);
  for(i=0; i<p->nRule && !pMatch; i++){
    char *zPat = sqlite3_mprintf("%s", p->aRule[i].zPattern);
    if( zPat ){
      nonlocalToLower(zPat);
      if( doltliteTablePatternMatch(zPat, zLower) ) pMatch = &p->aRule[i];
      sqlite3_free(zPat);
    }
  }
  sqlite3_free(zLower);
  return pMatch;
}

static int nonlocalLoadRules(sqlite3 *db, DoltliteNonlocal *p){
  DoltliteAuthShield shield;
  sqlite3_stmt *pStmt = 0;
  int rc;
  nonlocalRulesClear(p);
  p->zBranch = sqlite3_mprintf("%s", nonlocalSessionBranch(db));
  if( !p->zBranch ) return SQLITE_NOMEM;
  doltliteAuthShieldEnter(db, &shield);
  rc = sqlite3_prepare_v2(db,
      "SELECT table_name, target_ref, ref_table, options "
      "FROM main.dolt_nonlocal_tables ORDER BY table_name", -1, &pStmt, 0);
  while( rc==SQLITE_OK && sqlite3_step(pStmt)==SQLITE_ROW ){
    NonlocalRule *aNew;
    NonlocalRule *r;
    int i;
    const char *az[4];
    if( !sqlite3_column_text(pStmt, 0) ) continue;
    aNew = sqlite3_realloc64(p->aRule, sizeof(*aNew)*(p->nRule+1));
    if( !aNew ){ rc = SQLITE_NOMEM; break; }
    p->aRule = aNew;
    r = &aNew[p->nRule++];
    memset(r, 0, sizeof(*r));
    for(i=0; i<4; i++){
      const char *z = (const char*)sqlite3_column_text(pStmt, i);
      az[i] = z ? z : "";
    }
    r->zPattern = sqlite3_mprintf("%s", az[0]);
    r->zRef = sqlite3_mprintf("%s", az[1]);
    r->zRefTable = sqlite3_mprintf("%s", az[2]);
    r->zOptions = sqlite3_mprintf("%s", az[3]);
    if( !r->zPattern || !r->zRef || !r->zRefTable || !r->zOptions ){
      rc = SQLITE_NOMEM;
    }
  }
  if( pStmt ){
    int rc2 = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  doltliteAuthShieldLeave(&shield);
  if( rc==SQLITE_OK ){
    p->bLoaded = 1;
  }else{
    nonlocalRulesClear(p);
  }
  return rc;
}

/* Any ref but a branch names a commit: HEAD~n relative to this session,
** a tag, heads/main. Opened by name, HEAD would be the default branch's
** working set and the qualified spellings would not open at all. */
static int nonlocalIsCommitRef(sqlite3 *db, const char *zRef){
  ChunkStore *cs = doltliteGetChunkStore(db);
  return !cs || chunkStoreFindBranch(cs, zRef, 0)!=SQLITE_OK;
}

/* What to ATTACH for zRef: a branch by name, any other ref by the commit
** it resolves to now, which opens read-only. */
static char *nonlocalTarget(sqlite3 *db, const char *zRef){
  ProllyHash h;
  char hex[PROLLY_HASH_SIZE*2+1];
  if( !nonlocalIsCommitRef(db, zRef) ) return sqlite3_mprintf("%s", zRef);
  if( doltliteResolveRef(db, zRef, &h)!=SQLITE_OK ) return 0;
  doltliteHashToHex(&h, hex);
  return sqlite3_mprintf("%s", hex);
}

/* Schema of this connection that holds ref on the main store: an ATTACH
** the user made, or one made here. */
static const char *nonlocalSchemaFor(sqlite3 *db, DoltliteNonlocal *p,
                                     const char *zRef){
  int i;
  for(i=2; !nonlocalIsCommitRef(db, zRef) && i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( q && !doltliteNonlocalIsSchema(db->aDb[i].zDbSName)
     && doltliteBtreeSameStore(db->aDb[0].pBt, q)
     && strcmp(doltliteBtreeBranchName(q), zRef)==0 ){
      return db->aDb[i].zDbSName;
    }
  }
  for(i=0; p && i<p->nAttach; i++){
    if( strcmp(p->aAttach[i].zRef, zRef)==0
     && sqlite3FindDbName(db, p->aAttach[i].zSchema)>=0 ){
      return p->aAttach[i].zSchema;
    }
  }
  return 0;
}

static void nonlocalAppendUriPart(sqlite3_str *pStr, const char *z){
  for(; *z; z++){
    if( *z=='%' ){
      sqlite3_str_appendall(pStr, "%25");
    }else if( *z=='?' ){
      sqlite3_str_appendall(pStr, "%3F");
    }else if( *z=='#' ){
      sqlite3_str_appendall(pStr, "%23");
    }else{
      sqlite3_str_appendchar(pStr, 1, *z);
    }
  }
}

static char *nonlocalAttachSql(
  const char *zFile,
  const char *zTarget,
  const char *zSchema,
  int bNoLock
){
  if( !zSchema ) return 0;
  if( !bNoLock ){
    return sqlite3_mprintf("ATTACH '%q/%q' AS \"%w\"", zFile, zTarget, zSchema);
  }else{
    sqlite3_str *pUri = sqlite3_str_new(0);
    char *zUri;
    char *zSql;
    if( !pUri ) return 0;
    sqlite3_str_appendall(pUri, "file:");
    nonlocalAppendUriPart(pUri, zFile);
    sqlite3_str_appendchar(pUri, 1, '/');
    nonlocalAppendUriPart(pUri, zTarget);
    sqlite3_str_appendall(pUri, "?mode=ro&nolock=1");
    zUri = sqlite3_str_finish(pUri);
    if( !zUri ) return 0;
    zSql = sqlite3_mprintf("ATTACH '%q' AS \"%w\"", zUri, zSchema);
    sqlite3_free(zUri);
    return zSql;
  }
}

static char *nonlocalAllocSchema(sqlite3 *db, DoltliteNonlocal *p){
  char *zSchema = 0;
  do{
    sqlite3_free(zSchema);
    p->nextAttachId++;
    zSchema = sqlite3_mprintf(NONLOCAL_SCHEMA_PREFIX "%lld", p->nextAttachId);
    if( !zSchema ) return 0;
  }while( sqlite3FindDbName(db, zSchema)>=0 );
  return zSchema;
}

static int nonlocalAttach(sqlite3 *db, DoltliteNonlocal *p, const char *zRef){
  const char *zFile = sqlite3_db_filename(db, "main");
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteAuthShield shield;
  NonlocalAttach *aNew;
  char *zRefCopy;
  char *zSchema;
  char *zTarget;
  char *zSql;
  u32 savedOpenFlags;
  int bReadonly;
  int bNoLock;
  int rc;
  if( !zFile || !zFile[0] || strcmp(zFile, ":memory:")==0 ) return SQLITE_OK;
  bReadonly = sqlite3BtreeIsReadonly(db->aDb[0].pBt)
           || nonlocalIsCommitRef(db, zRef);
  bNoLock = bReadonly && cs && cs->noReadLock;
  zTarget = nonlocalTarget(db, zRef);
  if( !zTarget ) return SQLITE_NOMEM;
  zRefCopy = sqlite3_mprintf("%s", zRef);
  zSchema = nonlocalAllocSchema(db, p);
  zSql = nonlocalAttachSql(zFile, zTarget, zSchema, bNoLock);
  if( !zRefCopy || !zSchema || !zSql ){
    sqlite3_free(zTarget);
    sqlite3_free(zRefCopy);
    sqlite3_free(zSchema);
    sqlite3_free(zSql);
    return SQLITE_NOMEM;
  }
  aNew = sqlite3_realloc64(p->aAttach, sizeof(*aNew)*(p->nAttach+1));
  if( !aNew ){
    sqlite3_free(zTarget);
    sqlite3_free(zRefCopy);
    sqlite3_free(zSchema);
    sqlite3_free(zSql);
    return SQLITE_NOMEM;
  }
  p->aAttach = aNew;
  savedOpenFlags = db->openFlags;
  if( bReadonly ){
    db->openFlags &= ~(u32)(SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE);
    db->openFlags |= SQLITE_OPEN_READONLY;
    if( bNoLock ) db->openFlags |= SQLITE_OPEN_URI;
  }
  doltliteAuthShieldEnter(db, &shield);
  rc = sqlite3_exec(db, zSql, 0, 0, 0);
  doltliteAuthShieldLeave(&shield);
  db->openFlags = savedOpenFlags;
  sqlite3_free(zSql);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zTarget);
    sqlite3_free(zRefCopy);
    sqlite3_free(zSchema);
    return rc;
  }
  /* The attachment is this connection reaching another branch, not a
  ** database the application opened: it is no more writable than main. */
  rc = sqlite3FindDbName(db, zSchema);
  if( rc>=0 ) doltliteBtreeInheritReadonly(db->aDb[0].pBt, db->aDb[rc].pBt);
  p->aAttach[p->nAttach].zRef = zRefCopy;
  p->aAttach[p->nAttach].zSchema = zSchema;
  p->aAttach[p->nAttach].zTarget = zTarget;
  p->nAttach++;
  return SQLITE_OK;
}

static int nonlocalNeedsRef(DoltliteNonlocal *p, const char *zRef){
  int i;
  for(i=0; i<p->nRule; i++){
    if( strcmp(nonlocalRuleRef(p, &p->aRule[i]), zRef)==0 ) return 1;
  }
  return 0;
}

/* Attachments made here for refs no rule names any more, for the
** session's own branch, or for a commit a HEAD ref no longer resolves to:
** release them while nothing uses them. Returns how many were released. */
static int nonlocalDetachUnused(sqlite3 *db, DoltliteNonlocal *p){
  int i = 0;
  int nDetached = 0;
  while( i<p->nAttach ){
    NonlocalAttach *a = &p->aAttach[i];
    int iDb = sqlite3FindDbName(db, a->zSchema);
    int bKeep = nonlocalNeedsRef(p, a->zRef)
             && strcmp(a->zRef, p->zBranch)!=0
             && !nonlocalIsMissing(p, a->zRef);
    if( bKeep && nonlocalIsCommitRef(db, a->zRef) ){
      char *zNow = nonlocalTarget(db, a->zRef);
      bKeep = zNow && a->zTarget && strcmp(zNow, a->zTarget)==0;
      sqlite3_free(zNow);
    }
    if( iDb>=0 && !bKeep ){
      DoltliteAuthShield shield;
      char *zSql;
      int rc;
      if( db->nVdbeActive>0
       || sqlite3BtreeTxnState(db->aDb[iDb].pBt)!=SQLITE_TXN_NONE ){
        p->bStale = 1;
        i++;
        continue;
      }
      zSql = sqlite3_mprintf("DETACH \"%w\"", a->zSchema);
      if( !zSql ){
        p->bStale = 1;
        i++;
        continue;
      }
      doltliteAuthShieldEnter(db, &shield);
      rc = sqlite3_exec(db, zSql, 0, 0, 0);
      doltliteAuthShieldLeave(&shield);
      sqlite3_free(zSql);
      if( rc!=SQLITE_OK ){
        p->bStale = 1;
        i++;
        continue;
      }
      iDb = -1;
      nDetached++;
    }
    if( iDb<0 ){
      sqlite3_free(a->zRef);
      sqlite3_free(a->zSchema);
      sqlite3_free(a->zTarget);
      p->aAttach[i] = p->aAttach[--p->nAttach];
      continue;
    }
    i++;
  }
  return nDetached;
}

/* Dolt resolves a rule's ref to a branch without regard to case. A ref
** that resolves to nothing as written takes the spelling of the branch
** it matches that way; branch names are unique without regard to case. */
static int nonlocalBranchSpelling(sqlite3 *db, NonlocalRule *r){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zFound = 0;
  char *zNew;
  int i;
  if( !cs ) return SQLITE_OK;
  for(i=0; i<cs->refs.nBranches; i++){
    const char *z = cs->refs.aBranches[i].zName;
    if( z && sqlite3StrICmp(z, r->zRef)==0 ){
      zFound = z;
      break;
    }
  }
  if( !zFound ) return SQLITE_OK;
  zNew = sqlite3_mprintf("%s", zFound);
  if( !zNew ) return SQLITE_NOMEM;
  sqlite3_free(r->zRef);
  r->zRef = zNew;
  return SQLITE_OK;
}

static int nonlocalCheckRefs(sqlite3 *db, DoltliteNonlocal *p){
  int i;
  nonlocalMissingClear(p);
  for(i=0; i<p->nRule; i++){
    const char *zRef = nonlocalRuleRef(p, &p->aRule[i]);
    ProllyHash h;
    char **az;
    int rc;
    if( strcmp(zRef, p->zBranch)==0 || nonlocalIsMissing(p, zRef) ) continue;
    rc = doltliteResolveRef(db, zRef, &h);
    if( rc==SQLITE_NOMEM ) return rc;
    if( rc==SQLITE_OK ) continue;
    rc = nonlocalBranchSpelling(db, &p->aRule[i]);
    if( rc!=SQLITE_OK ) return rc;
    zRef = nonlocalRuleRef(p, &p->aRule[i]);
    if( strcmp(zRef, p->zBranch)==0 || nonlocalIsMissing(p, zRef)
     || doltliteResolveRef(db, zRef, &h)==SQLITE_OK ){
      continue;
    }
    az = sqlite3_realloc64(p->azMissing, sizeof(*az)*(p->nMissing+1));
    if( !az ) return SQLITE_NOMEM;
    p->azMissing = az;
    az[p->nMissing] = sqlite3_mprintf("%s", zRef);
    if( !az[p->nMissing] ) return SQLITE_NOMEM;
    p->nMissing++;
  }
  return SQLITE_OK;
}

/* A view caches its column list from the tables its names resolved to.
** Once the redirects or their targets change, that list may describe the
** shadowed local table. */
static void nonlocalResetViews(sqlite3 *db){
  int i;
  for(i=0; i<db->nDb; i++){
    Schema *pSchema = db->aDb[i].pSchema;
    HashElem *k;
    if( !pSchema ) continue;
    for(k=sqliteHashFirst(&pSchema->tblHash); k; k=sqliteHashNext(k)){
      Table *pTab = (Table*)sqliteHashData(k);
      if( IsView(pTab) && pTab->nCol>0 ) sqlite3DeleteColumnNames(db, pTab);
    }
  }
}

/* Around a top-level statement's compile: reload the rules when the
** rules table changed, check the refs they target when the refs moved,
** and attach each target that resolves. Returns nonzero when the
** redirects changed, so a statement compiled before should compile
** again. A failure here leaves names unredirected; the statement reports
** what it cannot resolve. */
static int nonlocalSync(sqlite3 *db){
  DoltliteNoRules *pNo;
  DoltliteNonlocal *p;
  Table *pTab;
  ChunkStore *cs;
  ProllyHash stamp;
  const ProllyHash *pRefs;
  int bPending = 0;
  int bRuleChanged;
  int bReload;
  int nAttach;
  int nMissing;
  int nDetached = 0;
  int i;

  /* A statement stepped while another compiles (a virtual table connecting)
  ** must not sync: the compile has already resolved names by the old rules
  ** and would not be redone. The sync after the compile sees the change. */
  if( db->init.busy || db->nVdbeExec>0 || db->pParse || db->nDb<1
   || !doltliteNonlocalSlot(db) ) return 0;
  /* A checkout unloads the schema. Compiling would load it again, but with
  ** names still redirected by the rules of the branch just left. */
  if( !DbHasProperty(db, 0, DB_SchemaLoaded) ){
    char *zErr = 0;
    int rc;
    p = nonlocalState(db, 0);
    if( !p || p->bSyncing || (p->nRule==0 && p->nAttach==0) ) return 0;
    rc = sqlite3Init(db, &zErr);
    sqlite3DbFree(db, zErr);
    if( rc!=SQLITE_OK || !DbHasProperty(db, 0, DB_SchemaLoaded) ) return 0;
  }
  pNo = doltliteNonlocalNoRules(db);
  if( pNo->pSchema==db->aDb[0].pSchema
   && pNo->iCookie==pNo->pSchema->schema_cookie
   && pNo->iGen==pNo->pSchema->iGeneration ){
    return 0;
  }
  p = nonlocalState(db, 0);
  if( p && p->bSyncing ) return 0;
  pTab = sqlite3FindTable(db, "dolt_nonlocal_tables", "main");
  if( !pTab || IsVirtual(pTab) ){
    if( p && (p->nRule>0 || p->nAttach>0) ){
      int bHadRules = p->nRule>0;
      p->bSyncing = 1;
      nonlocalRulesClear(p);
      nonlocalMissingClear(p);
      nDetached = nonlocalDetachUnused(db, p);
      if( bHadRules || nDetached>0 ) nonlocalResetViews(db);
      p->bSyncing = 0;
      return bHadRules || nDetached>0;
    }
    pNo->pSchema = db->aDb[0].pSchema;
    pNo->iCookie = pNo->pSchema->schema_cookie;
    pNo->iGen = pNo->pSchema->iGeneration;
    return 0;
  }
  pNo->pSchema = 0;
  /* Compiling against a loaded schema opens no transaction, so a peer's
  ** change to the rules would otherwise reach this connection only when the
  ** statement runs, after its names were redirected by the old rules. */
  if( doltliteRefreshAutocommitWorkingState(db)!=SQLITE_OK ) return 0;
  pTab = sqlite3FindTable(db, "dolt_nonlocal_tables", "main");
  if( !pTab || IsVirtual(pTab) ) return 0;
  if( doltliteBtreeTableStamp(db->aDb[0].pBt, pTab->tnum, &stamp, &bPending)
      !=SQLITE_OK ){
    return 0;
  }
  cs = doltliteGetChunkStore(db);
  if( !cs ) return 0;
  if( !p ) p = nonlocalState(db, 1);
  if( !p ) return 0;
  pRefs = refsTableGetHash(&cs->refs);
  bRuleChanged = !p->bLoaded || bPending
              || prollyHashCompare(&p->stamp, &stamp)!=0
              || !p->zBranch
              || strcmp(p->zBranch, nonlocalSessionBranch(db))!=0;
  bReload = bRuleChanged || p->bStale;
  if( !bReload
   && (p->nRule==0 || prollyHashCompare(&p->refsSeen, pRefs)==0) ){
    /* The refresh above reloads a target's schema without moving refs. */
    if( p->nRule>0 ) nonlocalResetViews(db);
    return 0;
  }
  p->bSyncing = 1;
  nAttach = db->nDb;
  nMissing = p->nMissing;
  if( !bReload || nonlocalLoadRules(db, p)==SQLITE_OK ){
    if( bReload ){
      p->stamp = stamp;
      p->bStale = bPending;
    }
    p->refsSeen = *pRefs;
    if( nonlocalCheckRefs(db, p)==SQLITE_OK ){
      nDetached = nonlocalDetachUnused(db, p);
      for(i=0; i<p->nRule; i++){
        const char *zRef = nonlocalRuleRef(p, &p->aRule[i]);
        if( strcmp(zRef, p->zBranch)==0 || nonlocalIsMissing(p, zRef)
         || nonlocalSchemaFor(db, p, zRef) ){
          continue;
        }
        if( nonlocalAttach(db, p, zRef)!=SQLITE_OK ) p->bStale = 1;
      }
    }else{
      p->bStale = 1;
      nDetached = nonlocalDetachUnused(db, p);
    }
  }
  nonlocalResetViews(db);
  p->bSyncing = 0;
  if( bReload ){
    return (bRuleChanged && !bPending) || db->nDb!=nAttach || nDetached>0
        || nMissing!=0 || p->nMissing!=0
        || !DbHasProperty(db, 0, DB_SchemaLoaded);
  }
  return db->nDb!=nAttach || nDetached>0 || nMissing!=0 || p->nMissing!=0
      || !DbHasProperty(db, 0, DB_SchemaLoaded);
}

/* Statements compiled against the old redirects recompile before they
** next start; one already running finishes as compiled. */
int doltliteNonlocalSync(sqlite3 *db){
  int bChanged = nonlocalSync(db);
  if( bChanged ) sqlite3ExpirePreparedStatements(db, 1);
  return bChanged;
}

/* A DETACH may have removed the schema a rule resolved through; the next
** sync reloads and attaches its own. */
void doltliteNonlocalDetached(sqlite3 *db){
  DoltliteNonlocal *p = nonlocalState(db, 0);
  if( p && !p->bSyncing && p->nRule>0 ) p->bStale = 1;
}

/* The user is attaching zFile. A branch the hidden schema already holds
** would open as a separate store that writes like a peer of the rule's
** own writes, so an idle hidden schema is released first: the user's
** attachment then shares the main store and the rule resolves through it. */
void doltliteNonlocalYield(sqlite3 *db, const char *zFile){
  DoltliteNonlocal *p = nonlocalState(db, 0);
  const char *zMain;
  unsigned int flags;
  sqlite3_vfs *pVfs = 0;
  char *zPath = 0;
  char *zErr = 0;
  int nFile;
  int i;
  if( !p || p->bSyncing || p->nAttach==0 || db->nDb<1 ) return;
  zMain = sqlite3_db_filename(db, "main");
  if( !zMain || !zMain[0] ) return;
  flags = db->openFlags;
  if( sqlite3ParseUri(db->pVfs->zName, zFile, &flags, &pVfs, &zPath, &zErr)
      !=SQLITE_OK ){
    sqlite3_free(zErr);
    return;
  }
  if( !pVfs ) pVfs = db->pVfs;
  nFile = zPath ? sqlite3Strlen30(zPath) : 0;
  for(i=0; i<p->nAttach; i++){
    NonlocalAttach *a = &p->aAttach[i];
    int nRef = sqlite3Strlen30(a->zRef);
    int nPath = pVfs->mxPathname + 1;
    char *zFull;
    char *zSql;
    char sep;
    int bSame;
    if( strcmp(a->zRef, a->zTarget)!=0 || nFile<nRef+2
     || strcmp(&zPath[nFile-nRef], a->zRef)!=0
     || sqlite3FindDbName(db, a->zSchema)<0 ){
      continue;
    }
    sep = zPath[nFile-nRef-1];
    if( sep!='/' && sep!='\\' && sep!='@' ) continue;
    if( (sep=='/' || sep=='\\')
     && (zPath[nFile-nRef-2]=='/' || zPath[nFile-nRef-2]=='\\') ){
      continue;
    }
    zFull = sqlite3_malloc64(nPath + (sqlite3_int64)nFile);
    if( !zFull ) break;
    memcpy(&zFull[nPath], zPath, nFile-nRef-1);
    zFull[nPath+nFile-nRef-1] = 0;
    bSame = sqlite3OsFullPathname(pVfs, &zFull[nPath], nPath, zFull)
              ==SQLITE_OK && strcmp(zFull, zMain)==0;
    sqlite3_free(zFull);
    if( !bSame ) continue;
    zSql = sqlite3_mprintf("DETACH \"%w\"", a->zSchema);
    if( zSql ){
      DoltliteAuthShield shield;
      doltliteAuthShieldEnter(db, &shield);
      (void)sqlite3_exec(db, zSql, 0, 0, 0);
      doltliteAuthShieldLeave(&shield);
    }
    sqlite3_free(zSql);
    break;
  }
  sqlite3_free_filename(zPath);
}

static void nonlocalListName(
  Parse *pParse,
  DoltliteNonlocal *p,
  const NonlocalRule *r,
  const char *zName,
  const char *zSchema,
  const char *zRight
){
  sqlite3 *db = pParse->db;
  Table *pTab;
  const char *zType;
  if( zRight && sqlite3StrICmp(zRight, zName)!=0 ) return;
  if( nonlocalMatch(p, zName)!=r || sqlite3FindTable(db, zName, "main") ){
    return;
  }
  pTab = sqlite3FindTable(db, r->zRefTable[0] ? r->zRefTable : zName, zSchema);
  if( !pTab ) return;
  if( IsView(pTab) ){
    zType = "view";
  }else if( IsVirtual(pTab) ){
    zType = "virtual";
  }else{
    zType = "table";
  }
  sqlite3VdbeMultiLoad(sqlite3GetVdbe(pParse), 1, "sssiii", "main", zName,
      zType, pTab->nCol, (pTab->tabFlags & TF_WithoutRowid)!=0,
      (pTab->tabFlags & TF_Strict)!=0);
}

/* Whether a dolt_nonlocal_tables rule stored in pCatalog claims zName. */
int doltliteNonlocalCatalogClaims(
  sqlite3 *db,
  const ProllyHash *pCatalog,
  const char *zName,
  int *pClaimed
){
  struct TableEntry *aTables = 0, *pTable;
  ProllyCursor cur;
  char *zLower;
  int nTables = 0, res = 0, rc;
  *pClaimed = 0;
  if( nonlocalIsSystemName(zName) ) return SQLITE_OK;
  rc = doltliteLoadCatalog(db, pCatalog, &aTables, &nTables, 0);
  if( rc!=SQLITE_OK ) return rc;
  pTable = doltliteFindTableByNameNoCase(aTables, nTables,
                                         "dolt_nonlocal_tables");
  if( !pTable ){
    doltliteFreeCatalog(aTables, nTables);
    return SQLITE_OK;
  }
  zLower = sqlite3_mprintf("%s", zName);
  if( !zLower ){
    doltliteFreeCatalog(aTables, nTables);
    return SQLITE_NOMEM;
  }
  nonlocalToLower(zLower);
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
      &pTable->root, pTable->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && !*pClaimed && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    DoltliteRecordInfo info = {0};
    char *zPattern = 0;
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = doltliteParseRecordStrict(pVal, nVal, &info);
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &info, 0, &zPattern);
    if( rc==SQLITE_OK && zPattern ){
      nonlocalToLower(zPattern);
      *pClaimed = doltliteTablePatternMatch(zPattern, zLower);
    }
    sqlite3_free(zPattern);
    doltliteRecordInfoClear(&info);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  sqlite3_free(zLower);
  doltliteFreeCatalog(aTables, nTables);
  return rc;
}

/* PRAGMA table_list rows for the names this branch's rules resolve, as
** Dolt lists them in SHOW TABLES: a plain name when its target table
** exists, and each target table a wildcard rule claims. */
void doltliteNonlocalTableList(Parse *pParse, const char *zRight){
  sqlite3 *db = pParse->db;
  DoltliteNonlocal *p = nonlocalState(db, 0);
  int i;
  if( !p || !p->bLoaded ) return;
  for(i=0; i<p->nRule; i++){
    const NonlocalRule *r = &p->aRule[i];
    const char *zRef = nonlocalRuleRef(p, r);
    const char *zSchema;
    int iDb;
    HashElem *k;
    if( strcmp(r->zOptions, "immediate")!=0 ) continue;
    zSchema = strcmp(zRef, p->zBranch)==0 ? "main"
            : nonlocalSchemaFor(db, p, zRef);
    if( !zSchema || (iDb = sqlite3FindDbName(db, zSchema))<0 ) continue;
    if( !strpbrk(r->zPattern, "*%?") ){
      nonlocalListName(pParse, p, r, r->zPattern, zSchema, zRight);
      continue;
    }
    if( r->zRefTable[0] ) continue;
    for(k=sqliteHashFirst(&db->aDb[iDb].pSchema->tblHash); k;
        k=sqliteHashNext(k)){
      Table *pTab = sqliteHashData(k);
      nonlocalListName(pParse, p, r, pTab->zName, zSchema, zRight);
    }
  }
}

/* Redirects a name a rule on the session branch claims: *pzDb and *pzName
** become the schema and table it resolves to. Returns 0 when no rule
** applies, 1 when redirected, -1 with an error left in pParse. */
int doltliteNonlocalResolve(
  Parse *pParse,
  const char **pzName,
  const char **pzDb,
  int bLocalOnly
){
  sqlite3 *db = pParse->db;
  DoltliteNonlocal *p;
  const NonlocalRule *r;
  const char *zRef;
  const char *zSchema;

  if( *pzDb && sqlite3StrICmp(*pzDb, "main")!=0 ) return 0;
  p = nonlocalState(db, 0);
  if( !p || !p->bLoaded ) return 0;
  r = nonlocalMatch(p, *pzName);
  if( !r ) return 0;
  zRef = nonlocalRuleRef(p, r);
  if( bLocalOnly && strcmp(zRef, p->zBranch)!=0 ) return 0;
  if( strcmp(r->zOptions, "immediate")!=0 ){
    sqlite3ErrorMsg(pParse, "Invalid nonlocal table options %s: only valid "
                    "value is 'immediate'.", r->zOptions);
    return -1;
  }
  if( nonlocalIsMissing(p, zRef) ){
    sqlite3ErrorMsg(pParse, "branch not found: %s", zRef);
    return -1;
  }
  if( strcmp(zRef, p->zBranch)==0 ){
    zSchema = "main";
  }else{
    zSchema = nonlocalSchemaFor(db, p, zRef);
    if( !zSchema ){
      sqlite3ErrorMsg(pParse, "cannot open nonlocal table %s on %s",
                      *pzName, zRef);
      return -1;
    }
  }
  if( r->zRefTable[0] ) *pzName = r->zRefTable;
  *pzDb = zSchema;
  return 1;
}

typedef struct DoltliteNonlocalUse DoltliteNonlocalUse;
struct DoltliteNonlocalUse {
  Table *pTab;
  DoltliteNonlocalUse *pNext;
  char zName[1];
};

/* Records that pTab, on another branch, was reached through the session
** name zName, so the statement fires the session's triggers on that name
** in place of the target's own. */
void doltliteNonlocalNoteUse(Parse *pParse, Table *pTab, const char *zName){
  Parse *pTop = sqlite3ParseToplevel(pParse);
  sqlite3 *db = pParse->db;
  DoltliteNonlocalUse *p;
  int n;
  if( pTab->pSchema==db->aDb[0].pSchema ) return;
  for(p=pTop->pNonlocalUse; p; p=p->pNext){
    if( p->pTab==pTab ) return;
  }
  n = sqlite3Strlen30(zName);
  p = sqlite3DbMallocRaw(db, sizeof(*p)+n);
  if( !p ) return;
  p->pTab = pTab;
  memcpy(p->zName, zName, n+1);
  if( sqlite3ParserAddCleanup(pTop, sqlite3DbFree, p) ){
    p->pNext = pTop->pNonlocalUse;
    pTop->pNonlocalUse = p;
  }
}

/* Whether this statement reached pTab through a session name. *ppLocal is
** the session's own table of that name, or 0 when it has none. */
int doltliteNonlocalLocalTable(Parse *pParse, Table *pTab, Table **ppLocal){
  DoltliteNonlocalUse *p = sqlite3ParseToplevel(pParse)->pNonlocalUse;
  for(; p; p=p->pNext){
    if( p->pTab==pTab ){
      if( ppLocal ) *ppLocal = sqlite3FindTable(pParse->db, p->zName, "main");
      return 1;
    }
  }
  return 0;
}

/* The session name this statement reached pTab through, or 0. */
const char *doltliteNonlocalLocalName(Parse *pParse, Table *pTab){
  DoltliteNonlocalUse *p = sqlite3ParseToplevel(pParse)->pNonlocalUse;
  for(; p; p=p->pNext){
    if( p->pTab==pTab ) return p->zName;
  }
  return 0;
}

static int nonlocalResolveName(
  sqlite3 *db,
  const char **pzName,
  const char **pzDb
){
  DoltliteNonlocal *p = nonlocalState(db, 0);
  const NonlocalRule *r;
  const char *zRef;
  const char *zSchema;
  if( *pzDb && sqlite3StrICmp(*pzDb, "main")!=0 ) return 0;
  if( !p || !p->bLoaded ) return 0;
  r = nonlocalMatch(p, *pzName);
  if( !r || strcmp(r->zOptions, "immediate")!=0 ) return 0;
  zRef = nonlocalRuleRef(p, r);
  if( strcmp(zRef, p->zBranch)==0 ){
    zSchema = "main";
  }else{
    zSchema = nonlocalSchemaFor(db, p, zRef);
    if( !zSchema ) return 0;
  }
  if( r->zRefTable[0] ) *pzName = r->zRefTable;
  *pzDb = zSchema;
  return 1;
}

Table *doltliteFkParentTable(sqlite3 *db, const char *zTo, const char *zDb){
  const char *zName = zTo;
  const char *zSchema = zDb;
  if( nonlocalResolveName(db, &zName, &zSchema)>0 ){
    Table *pTab = sqlite3FindTable(db, zName, zSchema);
    if( pTab ) return pTab;
  }
  return sqlite3FindTable(db, zTo, zDb);
}

/* An index on another branch whose table a rule of the session branch
** resolves to. */
Index *doltliteNonlocalFindIndex(sqlite3 *db, const char *zName){
  DoltliteNonlocal *p = nonlocalState(db, 0);
  int i, j;
  if( !p || !p->bLoaded ) return 0;
  for(j=2; j<db->nDb; j++){
    Index *pIdx;
    const char *zTab;
    if( !doltliteNonlocalIsSchema(db->aDb[j].zDbSName) ) continue;
    pIdx = sqlite3HashFind(&db->aDb[j].pSchema->idxHash, zName);
    if( !pIdx ) continue;
    zTab = pIdx->pTable->zName;
    for(i=0; i<p->nRule; i++){
      const NonlocalRule *r = &p->aRule[i];
      const char *zTo = strpbrk(r->zPattern, "*%?") ? zTab : r->zPattern;
      const char *zSchema = 0;
      if( nonlocalResolveName(db, &zTo, &zSchema)>0
       && sqlite3StrICmp(zSchema, db->aDb[j].zDbSName)==0
       && sqlite3StrICmp(zTo, zTab)==0 ){
        return pIdx;
      }
    }
  }
  return 0;
}

int doltliteNonlocalFkParent(
  sqlite3 *db,
  const char *zTo,
  const char **pzSchema,
  const char **pzTable
){
  *pzTable = zTo;
  *pzSchema = "main";
  return nonlocalResolveName(db, pzTable, pzSchema)>0
      && sqlite3StrICmp(*pzSchema, "main")!=0;
}

/* CREATE TABLE of a name a rule claims is refused, except creating the
** rule's own backing table on its target branch. */
int doltliteNonlocalBlocksCreate(sqlite3 *db, const char *zName){
  DoltliteNonlocal *p = nonlocalState(db, 0);
  const NonlocalRule *r;
  if( !p || !p->bLoaded ) return 0;
  r = nonlocalMatch(p, zName);
  if( !r ) return 0;
  if( strcmp(nonlocalRuleRef(p, r), p->zBranch)==0
   && (!r->zRefTable[0] || sqlite3StrICmp(r->zRefTable, zName)==0) ){
    return 0;
  }
  return 1;
}

int doltliteNonlocalActive(sqlite3 *db){
  DoltliteNonlocal *p = nonlocalState(db, 0);
  return p && p->bLoaded && p->nRule>0;
}

int doltliteNonlocalMatches(sqlite3 *db, const char *zName){
  return nonlocalMatch(nonlocalState(db, 0), zName)!=0;
}

int doltliteNonlocalIsSchema(const char *zSchema){
  return zSchema && sqlite3_strnicmp(zSchema, NONLOCAL_SCHEMA_PREFIX,
                                     sizeof(NONLOCAL_SCHEMA_PREFIX)-1)==0;
}

typedef struct NonlocalVtab NonlocalVtab;
struct NonlocalVtab {
  sqlite3_vtab base;
  sqlite3 *db;
};

static const char *zNonlocalVtabSchema =
  "CREATE TABLE x(table_name TEXT NOT NULL PRIMARY KEY, target_ref TEXT, "
  "ref_table TEXT, options TEXT)";

static const char *zNonlocalCreate =
  "CREATE TABLE main.dolt_nonlocal_tables("
  "table_name TEXT NOT NULL, target_ref TEXT, ref_table TEXT, options TEXT, "
  "PRIMARY KEY(table_name))";

static int nonlocalConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  int rc;
  (void)pAux; (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db, zNonlocalVtabSchema,
      sizeof(NonlocalVtab), ppVtab);
  if( rc!=SQLITE_OK ) return rc;
  ((NonlocalVtab*)*ppVtab)->db = db;
  return SQLITE_OK;
}

static int nonlocalOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCursor, sizeof(sqlite3_vtab_cursor));
}

static int nonlocalMaterialize(NonlocalVtab *p){
  return doltliteLazyCreateTable(&p->base, p->db, "dolt_nonlocal_tables",
                                 zNonlocalCreate);
}

static int nonlocalUpdate(sqlite3_vtab *pBase, int argc, sqlite3_value **argv,
                          sqlite3_int64 *pRowid){
  NonlocalVtab *p = (NonlocalVtab*)pBase;
  sqlite3_stmt *pStmt = 0;
  const char *zSql;
  int i;
  int rc = nonlocalMaterialize(p);
  if( rc!=SQLITE_OK ) return rc;
  if( argc==1 ) return SQLITE_OK;
  if( sqlite3_value_type(argv[0])!=SQLITE_NULL ) return SQLITE_OK;
  switch( sqlite3_vtab_on_conflict(p->db) ){
    case SQLITE_REPLACE:
      zSql = "INSERT OR REPLACE INTO main.dolt_nonlocal_tables VALUES(?,?,?,?)";
      break;
    case SQLITE_IGNORE:
      zSql = "INSERT OR IGNORE INTO main.dolt_nonlocal_tables VALUES(?,?,?,?)";
      break;
    default:
      zSql = "INSERT INTO main.dolt_nonlocal_tables VALUES(?,?,?,?)";
      break;
  }
  rc = sqlite3_prepare_v2(p->db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return doltliteVtabSetErrmsgFromDb(&p->base, p->db, rc);
  for(i=0; i<4; i++) sqlite3_bind_value(pStmt, i+1, argv[i+2]);
  sqlite3_step(pStmt);
  rc = sqlite3_finalize(pStmt);
  if( rc!=SQLITE_OK ) return doltliteVtabSetErrmsgFromDb(&p->base, p->db, rc);
  if( pRowid ) *pRowid = sqlite3_last_insert_rowid(p->db);
  return SQLITE_OK;
}

static sqlite3_module doltliteNonlocalModule = {
  0, 0, nonlocalConnect, doltliteVtabBestIndexEmpty, doltliteVtabDisconnect, 0,
  nonlocalOpen, doltliteVtabClose, doltliteVtabEmptyFilter,
  doltliteVtabEmptyNext, doltliteVtabEofAlways, doltliteVtabEmptyColumn,
  doltliteVtabZeroRowid, nonlocalUpdate, 0,
  0, 0, 0, 0, 0, 0, 0, 0, 0
};

int doltliteNonlocalRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_nonlocal_tables",
                                      &doltliteNonlocalModule, 0);
}

#endif
