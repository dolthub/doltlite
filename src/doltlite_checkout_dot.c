#ifdef DOLTLITE_PROLLY

#include "doltlite_internal.h"
#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include <string.h>

/* A lone "." names every table in the primary catalog and the other catalog.
** Primary is the staged catalog, or HEAD when nothing is staged. The other
** catalog is HEAD, so a table staged as deleted is still restored. Checking
** "." out of a commit uses that commit as primary and the staged catalog
** (HEAD, when nothing is staged) as the other. */
#define DOT_PRIMARY 1
#define DOT_OTHER   2

typedef struct KeptDependents KeptDependents;
struct KeptDependents {
  char **azTrigger;
  int nTrigger;
  int hasSeq;
  sqlite3_int64 seq;
};

typedef struct DotName DotName;
struct DotName {
  char *z;
  u8 bits;
};

static int dotAdd(DotName **pa, int *pn, const char *zName, int bit){
  int i;
  char *zOwn;
  DotName *aNew;
  for(i=0; i<*pn; i++){
    if( sqlite3_stricmp((*pa)[i].z, zName)==0 ){
      (*pa)[i].bits = (u8)((*pa)[i].bits | bit);
      return SQLITE_OK;
    }
  }
  aNew = sqlite3_realloc64(*pa, (sqlite3_uint64)(*pn + 1)*sizeof(DotName));
  if( !aNew ) return SQLITE_NOMEM;
  *pa = aNew;
  zOwn = sqlite3_mprintf("%s", zName);
  if( !zOwn ) return SQLITE_NOMEM;
  (*pa)[*pn].z = zOwn;
  (*pa)[*pn].bits = (u8)bit;
  (*pn)++;
  return SQLITE_OK;
}

static int dotCollectSchema(
  SchemaEntry *aEntry,
  int nEntry,
  int bit,
  DotName **pa,
  int *pn
){
  int i;
  int schemas = 0;
  int rc = SQLITE_OK;
  for(i=0; i<nEntry; i++){
    const char *zType = aEntry[i].zType;
    const char *zName = aEntry[i].zName;
    if( !zType ) continue;
    if( strcmp(zType, "view")==0 || strcmp(zType, "trigger")==0 ){
      schemas = 1;
      continue;
    }
    if( strcmp(zType, "table")!=0 || !zName ) continue;
    if( sqlite3_strnicmp(zName, "sqlite_", 7)==0
     && sqlite3_stricmp(zName, "sqlite_sequence")!=0
     && sqlite3_strnicmp(zName, "sqlite_stat", 11)!=0 ) continue;
    rc = dotAdd(pa, pn, zName, bit);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( schemas ) rc = dotAdd(pa, pn, "dolt_schemas", bit);
  return rc;
}

static int dotLoad(
  sqlite3 *db,
  const ProllyHash *pHash,
  int bit,
  DotName **pa,
  int *pn
){
  SchemaEntry *aEntry = 0;
  int nEntry = 0;
  int rc;
  if( prollyHashIsEmpty(pHash) ) return SQLITE_OK;
  rc = loadSchemaFromCatalog(db, doltliteGetChunkStore(db),
                             doltliteGetCache(db), pHash, &aEntry, &nEntry);
  if( rc==SQLITE_OK ) rc = dotCollectSchema(aEntry, nEntry, bit, pa, pn);
  freeSchemaEntries(aEntry, nEntry);
  return rc;
}

static int dotFill(
  DotName *aName,
  int nName,
  int wantBit,
  int excludeBit,
  char ***paz,
  int *pn
){
  int i;
  int n = 0;
  char **az;
  *paz = 0;
  *pn = 0;
  for(i=0; i<nName; i++){
    if( (aName[i].bits & wantBit)==0 ) continue;
    if( excludeBit && (aName[i].bits & excludeBit) ) continue;
    n++;
  }
  if( n==0 ) return SQLITE_OK;
  az = sqlite3_malloc64((sqlite3_uint64)n * sizeof(char*));
  if( !az ) return SQLITE_NOMEM;
  n = 0;
  for(i=0; i<nName; i++){
    if( (aName[i].bits & wantBit)==0 ) continue;
    if( excludeBit && (aName[i].bits & excludeBit) ) continue;
    az[n++] = aName[i].z;
  }
  *paz = az;
  *pn = n;
  return SQLITE_OK;
}

static void dotFreeValues(sqlite3_value **apVal, int nVal){
  int i;
  if( !apVal ) return;
  for(i=0; i<nVal; i++) sqlite3ValueFree(apVal[i]);
  sqlite3_free(apVal);
}

static int dotRun(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zSourceRef,
  char **azName,
  int nName,
  int bSourceHead,
  int bDropIfAbsent,
  char **pzMissing
){
  sqlite3_value **apVal;
  int i;
  int rc;
  if( nName<=0 ) return SQLITE_OK;
  apVal = sqlite3_malloc64((sqlite3_uint64)nName * sizeof(sqlite3_value*));
  if( !apVal ) return SQLITE_NOMEM;
  memset(apVal, 0, (size_t)nName * sizeof(sqlite3_value*));
  for(i=0; i<nName; i++){
    apVal[i] = sqlite3ValueNew(db);
    if( !apVal[i] ){
      dotFreeValues(apVal, nName);
      return SQLITE_NOMEM;
    }
    sqlite3ValueSetStr(apVal[i], -1, azName[i], SQLITE_UTF8,
                       SQLITE_STATIC);
  }
  rc = doltliteCheckoutTables(db, context, zSourceRef, apVal, 0, nName,
                              pzMissing, bSourceHead, bDropIfAbsent);
  dotFreeValues(apVal, nName);
  return rc;
}

static void dotFreeNames(DotName *aName, int nName){
  int i;
  for(i=0; i<nName; i++) sqlite3_free(aName[i].z);
  sqlite3_free(aName);
}

/* Whether zTable already has the index zIndex. Index names are global, so
** the name held by another table blocks restoring it; that is reported
** with the owning table rather than as "index already exists". A table or
** view holding the name is not in the source, which has the index, and
** gives the name back as it does on a hard reset. */
static int doltliteCheckoutIndexOwner(
  sqlite3 *db,
  const char *zTable,
  const char *zIndex,
  int *pExists
){
  sqlite3_stmt *pStmt = 0;
  char *zOwner = 0;
  int stepRc;
  int finRc;
  int rc = sqlite3_prepare_v2(db,
      "SELECT tbl_name FROM main.sqlite_master WHERE type='index'"
      " AND name=?1 COLLATE NOCASE", -1, &pStmt, 0);
  *pExists = 0;
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_bind_text(pStmt, 1, zIndex, -1, SQLITE_STATIC);
  stepRc = sqlite3_step(pStmt);
  if( stepRc==SQLITE_ROW ){
    zOwner = sqlite3_mprintf("%s", sqlite3_column_text(pStmt, 0));
    if( !zOwner ) rc = SQLITE_NOMEM;
  }else if( stepRc!=SQLITE_DONE ){
    rc = stepRc;
  }
  finRc = sqlite3_finalize(pStmt);
  if( rc==SQLITE_OK && finRc!=SQLITE_OK ) rc = finRc;
  if( rc==SQLITE_OK && zOwner && sqlite3_stricmp(zOwner, zTable)!=0 ){
    sqlite3ErrorWithMsg(db, SQLITE_ERROR,
        "cannot check out table %s: its index %s is now an index of "
        "table %s; drop that index and retry", zTable, zIndex, zOwner);
    rc = SQLITE_ERROR;
  }
  *pExists = zOwner!=0;
  sqlite3_free(zOwner);
  if( rc==SQLITE_OK && !*pExists ){
    Table *pHolder = sqlite3FindTable(db, zIndex, "main");
    if( pHolder ){
      char *zDrop = sqlite3_mprintf("DROP %s main.\"%w\"",
          IsView(pHolder) ? "VIEW" : "TABLE", zIndex);
      if( !zDrop ) return SQLITE_NOMEM;
      rc = sqlite3_exec(db, zDrop, 0, 0, 0);
      sqlite3_free(zDrop);
    }
  }
  return rc;
}

int doltliteCheckoutDot(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zSourceRef,
  char **pzMissing
){
  DotName *aName = 0;
  char **azPrimary = 0;
  ProllyHash staged;
  ProllyHash head;
  ProllyHash commit;
  ProllyHash commitCat;
  int nName = 0;
  int nPrimary = 0;
  int rc;

  memset(&staged, 0, sizeof(staged));
  memset(&head, 0, sizeof(head));
  memset(&commit, 0, sizeof(commit));
  memset(&commitCat, 0, sizeof(commitCat));
  doltliteGetSessionStaged(db, &staged);

  if( zSourceRef ){
    rc = doltliteResolveRef(db, zSourceRef, &commit);
    if( rc!=SQLITE_OK ) return SQLITE_NOTFOUND;
    rc = doltliteCommitCatalogHash(db, &commit, &commitCat);
    if( rc!=SQLITE_OK ) return rc;
    rc = dotLoad(db, &commitCat, DOT_PRIMARY, &aName, &nName);
    if( rc==SQLITE_OK ){
      if( prollyHashIsEmpty(&staged) ){
        rc = doltliteGetHeadCatalogHash(db, &head);
        if( rc==SQLITE_OK ) rc = dotLoad(db, &head, DOT_OTHER, &aName, &nName);
      }else{
        rc = dotLoad(db, &staged, DOT_OTHER, &aName, &nName);
      }
    }
  }else if( prollyHashIsEmpty(&staged) ){
    rc = doltliteGetHeadCatalogHash(db, &head);
    if( rc==SQLITE_OK ) rc = dotLoad(db, &head, DOT_PRIMARY, &aName, &nName);
  }else{
    rc = dotLoad(db, &staged, DOT_PRIMARY, &aName, &nName);
    if( rc==SQLITE_OK ){
      rc = doltliteGetHeadCatalogHash(db, &head);
      if( rc==SQLITE_OK ) rc = dotLoad(db, &head, DOT_OTHER, &aName, &nName);
    }
  }

  if( rc==SQLITE_OK ) rc = dotAdd(&aName, &nName, "dolt_database", DOT_PRIMARY);

  if( rc==SQLITE_OK && zSourceRef ){
    rc = dotFill(aName, nName, DOT_PRIMARY|DOT_OTHER, 0,
                 &azPrimary, &nPrimary);
    if( rc==SQLITE_OK ){
      rc = dotRun(db, context, zSourceRef, azPrimary, nPrimary, 0, 1,
                  pzMissing);
    }
  }else if( rc==SQLITE_OK ){
    int i;
    int headOnlySchemas = 0;
    for(i=0; i<nName; i++){
      if( sqlite3_stricmp(aName[i].z, "dolt_schemas")==0
       && (aName[i].bits & DOT_PRIMARY)==0
       && (aName[i].bits & DOT_OTHER)!=0 ){
        aName[i].bits = 0;
        headOnlySchemas = 1;
        break;
      }
    }
    rc = dotFill(aName, nName, DOT_PRIMARY|DOT_OTHER, 0,
                 &azPrimary, &nPrimary);
    if( rc==SQLITE_OK ){
      rc = dotRun(db, context, 0, azPrimary, nPrimary, 0, 0, pzMissing);
    }
    if( rc==SQLITE_OK && headOnlySchemas ){
      char *zSchemas = "dolt_schemas";
      rc = dotRun(db, context, 0, &zSchemas, 1, 1, 0, pzMissing);
    }
  }

  sqlite3_free(azPrimary);
  dotFreeNames(aName, nName);
  return rc;
}

static void keptClear(KeptDependents *p){
  int i;
  for(i=0; i<p->nTrigger; i++) sqlite3_free(p->azTrigger[i]);
  sqlite3_free(p->azTrigger);
  memset(p, 0, sizeof(*p));
}

static int keepTableDependents(
  sqlite3 *db,
  const char *zName,
  KeptDependents *p
){
  sqlite3_stmt *pStmt = 0;
  int rc;
  memset(p, 0, sizeof(*p));
  rc = sqlite3_prepare_v2(db,
      "SELECT sql FROM main.sqlite_schema"
      " WHERE type='trigger' AND tbl_name=?1 COLLATE NOCASE AND sql IS NOT NULL",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_bind_text(pStmt, 1, zName, -1, SQLITE_STATIC);
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    char **azNew;
    char *zSql = sqlite3_mprintf("%s", (const char*)sqlite3_column_text(pStmt, 0));
    if( !zSql ){ rc = SQLITE_NOMEM; break; }
    azNew = sqlite3_realloc64(p->azTrigger,
                              (sqlite3_uint64)(p->nTrigger+1)*sizeof(char*));
    if( !azNew ){ sqlite3_free(zSql); rc = SQLITE_NOMEM; break; }
    p->azTrigger = azNew;
    p->azTrigger[p->nTrigger++] = zSql;
  }
  sqlite3_finalize(pStmt);
  pStmt = 0;
  if( rc!=SQLITE_DONE ){
    keptClear(p);
    return rc;
  }
  if( sqlite3FindTable(db, "sqlite_sequence", "main")==0 ) return SQLITE_OK;
  rc = sqlite3_prepare_v2(db,
      "SELECT seq FROM main.sqlite_sequence WHERE name=?1 COLLATE NOCASE",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ){
    keptClear(p);
    return rc;
  }
  sqlite3_bind_text(pStmt, 1, zName, -1, SQLITE_STATIC);
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    p->hasSeq = 1;
    p->seq = sqlite3_column_int64(pStmt, 0);
    rc = SQLITE_DONE;
  }
  sqlite3_finalize(pStmt);
  if( rc!=SQLITE_DONE ){
    keptClear(p);
    return rc;
  }
  return SQLITE_OK;
}

/* Stored index, view, and trigger DDL omits the schema qualifier. Without
** main., a TEMP table with the same name causes SQLite to bind the object
** into temp instead of main. */
char *doltliteCheckoutQualifyCreateMain(const char *zSql, int wantTok){
  const char *p = zSql, *q;
  int tt = 0, n = doltliteAdvanceSqlToken(&p, 0, &tt);
  if( tt!=TK_CREATE ) return sqlite3_mprintf("%s", zSql);
  n = doltliteAdvanceSqlToken(&p, n, &tt);
  if( wantTok==TK_INDEX && tt==TK_UNIQUE ){
    n = doltliteAdvanceSqlToken(&p, n, &tt);
  }else if( (wantTok==TK_TRIGGER || wantTok==TK_VIEW) && tt==TK_TEMP ){
    return sqlite3_mprintf("%s", zSql);
  }
  if( tt!=wantTok ) return sqlite3_mprintf("%s", zSql);
  n = doltliteAdvanceSqlToken(&p, n, &tt);
  if( tt==TK_IF ){
    n = doltliteAdvanceSqlToken(&p, n, &tt);
    if( tt!=TK_NOT ) return sqlite3_mprintf("%s", zSql);
    n = doltliteAdvanceSqlToken(&p, n, &tt);
    if( tt!=TK_EXISTS ) return sqlite3_mprintf("%s", zSql);
    n = doltliteAdvanceSqlToken(&p, n, &tt);
  }
  if( n<=0 ) return sqlite3_mprintf("%s", zSql);
  q = p;
  if( doltliteAdvanceSqlToken(&q, n, &tt)>0 && tt==TK_DOT ){
    return sqlite3_mprintf("%s", zSql);
  }
  return sqlite3_mprintf("%.*smain.%s", (int)(p - zSql), zSql, p);
}

static int restoreTableDependents(
  sqlite3 *db,
  const char *zName,
  const KeptDependents *p
){
  Table *pTab;
  int i;
  int rc = SQLITE_OK;
  for(i=0; rc==SQLITE_OK && i<p->nTrigger; i++){
    char *zCreate = doltliteCheckoutQualifyCreateMain(
        p->azTrigger[i], TK_TRIGGER);
    if( !zCreate ) return SQLITE_NOMEM;
    rc = doltliteExecStoredSql(db, zCreate);
    sqlite3_free(zCreate);
  }
  if( rc!=SQLITE_OK || !p->hasSeq ) return rc;
  pTab = sqlite3FindTable(db, zName, "main");
  if( !pTab || (pTab->tabFlags & TF_Autoincrement)==0 ) return SQLITE_OK;
  {
    sqlite3_stmt *pStmt = 0;
    rc = sqlite3_prepare_v2(db,
        "INSERT INTO main.sqlite_sequence(name, seq) VALUES(?1, ?2)",
        -1, &pStmt, 0);
    if( rc!=SQLITE_OK ) return rc;
    sqlite3_bind_text(pStmt, 1, pTab->zName, -1, SQLITE_STATIC);
    sqlite3_bind_int64(pStmt, 2, p->seq);
    rc = sqlite3_step(pStmt);
    sqlite3_finalize(pStmt);
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  }
  return rc;
}

/* DROP TABLE runs its implicit DELETE through the foreign keys, cascading
** into tables a checkout does not name. */
int doltliteSuspendForeignKeys(sqlite3 *db, int *pWasOn){
  int ignored = 0;
  int rc = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_FKEY, -1, pWasOn);
  if( rc==SQLITE_OK && *pWasOn ){
    rc = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_FKEY, 0, &ignored);
  }
  return rc;
}

int doltliteResumeForeignKeys(sqlite3 *db, int wasOn, int rc){
  int ignored = 0;
  if( wasOn ){
    int rc2 = sqlite3_db_config(db, SQLITE_DBCONFIG_ENABLE_FKEY, 1, &ignored);
    if( rc==SQLITE_OK ) rc = rc2;
  }
  return rc;
}

int doltliteCheckoutSqlIsVtab(const char *zSql){
  return doltliteSchemaSqlIsVirtualTable(zSql);
}

static int refuseShadowInCatalog(
  sqlite3_context *context,
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zName
){
  SchemaEntry *aSchema = 0;
  int nSchema = 0;
  int i, rc;
  int refused = 0;
  if( prollyHashIsEmpty(pCatHash) ) return 0;
  rc = loadSchemaFromCatalog(db, doltliteGetChunkStore(db),
                             doltliteGetCache(db), pCatHash,
                             &aSchema, &nSchema);
  if( rc==SQLITE_NOMEM ){
    sqlite3_result_error_nomem(context);
    return 1;
  }
  if( rc!=SQLITE_OK ) return 0;
  for(i=0; i<nSchema; i++){
    if( doltliteVtabShadowNameMatch(db, &aSchema[i], zName) ){
      char *zErr = sqlite3_mprintf(
          "'%s' is a shadow table of virtual table '%s': name '%s' instead",
          zName, aSchema[i].zName, aSchema[i].zName);
      if( zErr ){
        sqlite3_result_error(context, zErr, -1);
        sqlite3_free(zErr);
      }else{
        sqlite3_result_error_nomem(context);
      }
      refused = 1;
      break;
    }
  }
  freeSchemaEntries(aSchema, nSchema);
  return refused;
}

/* A virtual table is consistent only with all its shadow tables from one
** snapshot, so a command may not move one of them on its own. */
static int refuseShadowTableArgImpl(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zSourceRef,
  const char *zName
){
  const char *zTail;
  char *zErr;
  ChunkStore *cs;
  ProllyHash stagedHash, headHash;
  if( !zName || !strchr(zName, '_') ) return 0;
  if( !DbHasProperty(db, 0, DB_SchemaLoaded) ){
    char *zInitErr = 0;
    sqlite3BtreeEnterAll(db);
    (void)sqlite3Init(db, &zInitErr);
    sqlite3BtreeLeaveAll(db);
    sqlite3DbFree(db, zInitErr);
  }
  if( sqlite3ShadowTableName(db, zName, "main") ){
    zTail = strrchr(zName, '_');
    zErr = sqlite3_mprintf(
        "'%s' is a shadow table of virtual table '%.*s': name '%.*s' instead",
        zName, (int)(zTail-zName), zName, (int)(zTail-zName), zName);
    if( zErr ){
      sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_nomem(context);
    }
    return 1;
  }
  if( db->nDb>0 && db->aDb[0].pSchema ){
    HashElem *k;
    for(k=sqliteHashFirst(&db->aDb[0].pSchema->tblHash); k; k=sqliteHashNext(k)){
      Table *pTab = sqliteHashData(k);
      if( pTab && IsVirtual(pTab) && sqlite3IsShadowTableOf(db, pTab, zName) ){
        zErr = sqlite3_mprintf(
            "'%s' is a shadow table of virtual table '%s': name '%s' instead",
            zName, pTab->zName, pTab->zName);
        if( zErr ){
          sqlite3_result_error(context, zErr, -1);
          sqlite3_free(zErr);
        }else{
          sqlite3_result_error_nomem(context);
        }
        return 1;
      }
    }
  }
  cs = doltliteGetChunkStore(db);
  if( !cs ) return 0;
  memset(&stagedHash, 0, sizeof(stagedHash));
  memset(&headHash, 0, sizeof(headHash));
  doltliteGetSessionStaged(db, &stagedHash);
  if( refuseShadowInCatalog(context, db, &stagedHash, zName) ) return 1;
  if( doltliteGetHeadCatalogHash(db, &headHash)==SQLITE_OK
   && !prollyHashIsEmpty(&headHash)
   && prollyHashCompare(&headHash, &stagedHash)!=0 ){
    if( refuseShadowInCatalog(context, db, &headHash, zName) ) return 1;
  }
  if( zSourceRef ){
    ProllyHash commitHash, refCatHash;
    memset(&commitHash, 0, sizeof(commitHash));
    memset(&refCatHash, 0, sizeof(refCatHash));
    if( doltliteResolveRef(db, zSourceRef, &commitHash)==SQLITE_OK
     && doltliteCommitCatalogHash(db, &commitHash, &refCatHash)==SQLITE_OK
     && !prollyHashIsEmpty(&refCatHash)
     && prollyHashCompare(&refCatHash, &stagedHash)!=0
     && prollyHashCompare(&refCatHash, &headHash)!=0 ){
      if( refuseShadowInCatalog(context, db, &refCatHash, zName) ) return 1;
    }
  }
  return 0;
}

int doltliteRefuseShadowTableArg(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zName
){
  return refuseShadowTableArgImpl(context, db, 0, zName);
}

int doltliteRefuseShadowTableArgsFromRef(
  sqlite3_context *context,
  sqlite3 *db,
  const char *zSourceRef,
  sqlite3_value **argv,
  int iFirstName,
  int nNames
){
  int i;
  for(i=0; i<nNames; i++){
    const char *zName = (const char*)sqlite3_value_text(argv[iFirstName+i]);
    if( refuseShadowTableArgImpl(context, db, zSourceRef, zName) ) return 1;
  }
  return 0;
}

int doltliteRefuseShadowTableArgs(
  sqlite3_context *context,
  sqlite3 *db,
  sqlite3_value **argv,
  int iFirstName,
  int nNames
){
  return doltliteRefuseShadowTableArgsFromRef(context, db, 0, argv,
                                              iFirstName, nNames);
}

/* Replace table zName with zSourceSql (or drop it when zSourceSql is 0),
** keeping the working triggers and sqlite_sequence row a recreated table
** would otherwise lose. */
int doltliteCheckoutRebuildTable(
  sqlite3 *db,
  const char *zName,
  int hasCurrent,
  const char *zSourceSql
){
  KeptDependents kept;
  Table *pCurrent;
  int bView;
  int rc = SQLITE_OK;
  memset(&kept, 0, sizeof(kept));
  /* A shadow table belongs to its virtual table, which was restored or
  ** dropped before it and took the shadow along. */
  if( sqlite3ShadowTableName(db, zName, "main") ) return SQLITE_OK;
  pCurrent = sqlite3FindTable(db, zName, "main");
  if( !pCurrent ) hasCurrent = 0;
  /* A view that took the table's name gives it back; its triggers are not
  ** the table's and go with it. */
  bView = pCurrent && IsView(pCurrent);
  if( bView ) hasCurrent = 1;
  if( hasCurrent ){
    char *zDrop;
    if( zSourceSql && !bView && !doltliteCheckoutSqlIsVtab(zSourceSql) ){
      rc = keepTableDependents(db, zName, &kept);
      if( rc!=SQLITE_OK ) return rc;
    }
    zDrop = sqlite3_mprintf("DROP %s main.\"%w\"", bView ? "VIEW" : "TABLE", zName);
    if( !zDrop ){
      keptClear(&kept);
      return SQLITE_NOMEM;
    }
    rc = sqlite3_exec(db, zDrop, 0, 0, 0);
    sqlite3_free(zDrop);
  }
  if( rc==SQLITE_OK && zSourceSql ){
    rc = doltliteExecStoredSql(db, zSourceSql);
    if( rc==SQLITE_OK ) rc = restoreTableDependents(db, zName, &kept);
  }
  keptClear(&kept);
  return rc;
}

int doltliteCheckoutDropSchemas(sqlite3 *db, sqlite3_context *context){
  int rc = doltliteDropViewsAndTriggers(db);
  if( rc!=SQLITE_OK ){
    const char *zMsg = sqlite3_errmsg(db);
    if( zMsg && zMsg[0] ) sqlite3_result_error(context, zMsg, -1);
  }
  return rc;
}

int doltliteCheckoutRestoreSchemas(
  sqlite3 *db,
  sqlite3_context *context,
  SchemaEntry *aSourceSchema,
  int nSourceSchema
){
  int rc = doltliteRestoreViewsAndTriggers(db, aSourceSchema, nSourceSchema);
  if( rc!=SQLITE_OK ){
    const char *zMsg = sqlite3_errmsg(db);
    if( zMsg && zMsg[0] ) sqlite3_result_error(context, zMsg, -1);
  }
  return rc;
}

/* Restored table indexes follow it: drop working-only named indexes,
** (re)create the source's, replace differing defs. Entry roots after flush. */
int doltliteCheckoutReconcileTableIndexes(
  sqlite3 *db,
  SchemaEntry *aSourceSchema,
  int nSourceSchema,
  const char *zTable
){
  sqlite3_stmt *pStmt = 0;
  char **azDrop = 0;
  int nDrop = 0;
  int i, j, rc;

  rc = sqlite3_prepare_v2(db,
      "SELECT name, sql FROM main.sqlite_master"
      " WHERE type='index' AND tbl_name=?1 COLLATE NOCASE AND sql IS NOT NULL",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  sqlite3_bind_text(pStmt, 1, zTable, -1, SQLITE_STATIC);
  while( sqlite3_step(pStmt)==SQLITE_ROW ){
    const char *zName = (const char*)sqlite3_column_text(pStmt, 0);
    const char *zSql = (const char*)sqlite3_column_text(pStmt, 1);
    int keep = 0;
    if( !zName ) continue;
    for(j=0; j<nSourceSchema; j++){
      if( aSourceSchema[j].zType && strcmp(aSourceSchema[j].zType, "index")==0
       && aSourceSchema[j].zTblName
       && sqlite3_stricmp(aSourceSchema[j].zTblName, zTable)==0
       && aSourceSchema[j].zName
       && sqlite3_stricmp(aSourceSchema[j].zName, zName)==0
       && aSourceSchema[j].zSql ){
        char *zLiveCanon = doltliteCanonicalizeSchemaSql(zSql ? zSql : "", zName);
        char *zSrcCanon = doltliteCanonicalizeSchemaSql(aSourceSchema[j].zSql, zName);
        keep = zLiveCanon && zSrcCanon && strcmp(zLiveCanon, zSrcCanon)==0;
        sqlite3_free(zLiveCanon);
        sqlite3_free(zSrcCanon);
        break;
      }
    }
    if( !keep ){
      char **azNew = sqlite3_realloc((void*)azDrop, (nDrop+1)*(int)sizeof(char*));
      char *zOwn = azNew ? sqlite3_mprintf("%s", zName) : 0;
      if( azNew ) azDrop = azNew;
      if( !azNew || !zOwn ){
        sqlite3_finalize(pStmt);
        doltliteFreeNameList(azDrop, nDrop);
        return SQLITE_NOMEM;
      }
      azDrop[nDrop++] = zOwn;
    }
  }
  rc = sqlite3_finalize(pStmt);
  if( rc!=SQLITE_OK ){
    doltliteFreeNameList(azDrop, nDrop);
    return rc;
  }

  for(i=0; i<nDrop && rc==SQLITE_OK; i++){
    char *zSql = sqlite3_mprintf("DROP INDEX main.\"%w\"", azDrop[i]);
    if( !zSql ){ rc = SQLITE_NOMEM; break; }
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
  }
  doltliteFreeNameList(azDrop, nDrop);
  if( rc!=SQLITE_OK ) return rc;

  for(j=0; j<nSourceSchema; j++){
    int exists;
    if( !aSourceSchema[j].zType || strcmp(aSourceSchema[j].zType, "index")!=0 ) continue;
    if( !aSourceSchema[j].zTblName
     || sqlite3_stricmp(aSourceSchema[j].zTblName, zTable)!=0 ) continue;
    if( !aSourceSchema[j].zName || !aSourceSchema[j].zSql ) continue;
    rc = doltliteCheckoutIndexOwner(db, zTable, aSourceSchema[j].zName,
                                    &exists);
    if( rc!=SQLITE_OK ) return rc;
    if( !exists ){
      char *zCreate = doltliteCheckoutQualifyCreateMain(
          aSourceSchema[j].zSql, TK_INDEX);
      if( !zCreate ) return SQLITE_NOMEM;
      rc = doltliteExecStoredSql(db, zCreate);
      sqlite3_free(zCreate);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

#endif
