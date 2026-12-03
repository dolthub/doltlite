
#ifdef DOLTLITE_PROLLY

#include "doltlite_vtab_util.h"
#include "doltlite_ancestor.h"
#include "doltlite_internal.h"
#include "doltlite_merge_int.h"
#include "doltlite_constraint_violations.h"
#include "vdbeInt.h"
#include <string.h>

typedef DoltliteConflictTable ConflictTableInfo;

static void freeConflictTable(ConflictTableInfo *pTable);
static void freeConflictTables(ConflictTableInfo *aTables, int nTables);
void doltliteConflictRowFree(DoltliteConflictRow *pRow){
  if( !pRow ) return;
  sqlite3_free(pRow->pKey);
  sqlite3_free(pRow->pBaseVal);
  sqlite3_free(pRow->pOurVal);
  sqlite3_free(pRow->pTheirVal);
}

static void freeConflictRow(DoltliteConflictRow *pRow){
  if( !pRow ) return;
  doltliteConflictRowFree(pRow);
  memset(pRow, 0, sizeof(*pRow));
}

static sqlite3_int64 cfrConflictRowid(const DoltliteConflictRow *cr){
  u64 h = DOLTLITE_FNV1A_OFFSET;
  h = doltliteFnv1aBytes(h, cr->pKey, cr->nKey);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aI64(h, cr->intKey);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aBytes(h, cr->pBaseVal, cr->nBaseVal);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aBytes(h, cr->pOurVal, cr->nOurVal);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aBytes(h, cr->pTheirVal, cr->nTheirVal);
  return (sqlite3_int64)(h & 0x7fffffffffffffffULL);
}

#define DOLTLITE_CONFLICTS_MAGIC0 'D'
#define DOLTLITE_CONFLICTS_MAGIC1 'L'
#define DOLTLITE_CONFLICTS_MAGIC2 'C'
#define DOLTLITE_CONFLICTS_VERSION 1

static int measureConflictRow(const void *pRow, sqlite3_int64 *pSz){
  const DoltliteConflictRow *cr = (const DoltliteConflictRow*)pRow;
  int rc;
  if( cr->nKey<0 || cr->nBaseVal<0 || cr->nOurVal<0 || cr->nTheirVal<0 ){
    return SQLITE_CORRUPT;
  }
  if( (cr->nKey>0 && !cr->pKey)
   || (cr->nBaseVal>0 && !cr->pBaseVal)
   || (cr->nOurVal>0 && !cr->pOurVal)
   || (cr->nTheirVal>0 && !cr->pTheirVal)
  ){
    return SQLITE_CORRUPT;
  }
  rc = dlAddSize(pSz, 24);
  if( rc==SQLITE_OK ) rc = dlAddSize(pSz, cr->nKey);
  if( rc==SQLITE_OK ) rc = dlAddSize(pSz, cr->nBaseVal);
  if( rc==SQLITE_OK ) rc = dlAddSize(pSz, cr->nOurVal);
  if( rc==SQLITE_OK ) rc = dlAddSize(pSz, cr->nTheirVal);
  return rc;
}

static void writeConflictRow(DlByteWriter *w, const void *pRow){
  const DoltliteConflictRow *cr = (const DoltliteConflictRow*)pRow;
  dlWriteU32Blob(w, cr->pKey, cr->nKey);
  dlWriteI64(w, cr->intKey);
  dlWriteU32Blob(w, cr->pBaseVal, cr->nBaseVal);
  dlWriteU32Blob(w, cr->pOurVal, cr->nOurVal);
  dlWriteU32Blob(w, cr->pTheirVal, cr->nTheirVal);
}

static i64 conflictRowidIO(const void *pRow){
  return cfrConflictRowid((const DoltliteConflictRow*)pRow);
}

static int readConflictRow(DlByteReader *r, DoltliteConflictRow *cr){
  int rc;
  rc = dlReadU32Blob(r, &cr->pKey, &cr->nKey);
  if( rc!=SQLITE_OK ) return rc;
  cr->intKey = dlReadI64(r);
  rc = dlReadU32Blob(r, &cr->pBaseVal, &cr->nBaseVal);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlReadU32Blob(r, &cr->pOurVal, &cr->nOurVal);
  if( rc!=SQLITE_OK ) return rc;
  return dlReadU32Blob(r, &cr->pTheirVal, &cr->nTheirVal);
}



static int skipConflictRow(DlByteReader *r){
  int rc;
  rc = dlSkipU32Blob(r);
  if( rc!=SQLITE_OK ) return rc;
  (void)dlReadI64(r);
  if( r->err ) return SQLITE_CORRUPT;
  rc = dlSkipU32Blob(r);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlSkipU32Blob(r);
  if( rc!=SQLITE_OK ) return rc;
  return dlSkipU32Blob(r);
}

static int readConflictRowIO(DlByteReader *r, void *pRow){
  return readConflictRow(r, (DoltliteConflictRow*)pRow);
}

static int skipConflictRowIO(DlByteReader *r, void *pRow){
  (void)pRow;
  return skipConflictRow(r);
}

static void freeConflictRowIO(void *pRow){
  freeConflictRow((DoltliteConflictRow*)pRow);
}

static void freeConflictTablesVoid(void *aTables, int nTables){
  freeConflictTables((ConflictTableInfo*)aTables, nTables);
}

static const DlFramedCodec *conflictCodec(void){
  static const DlFramedCodec codec = {
    DOLTLITE_CONFLICTS_MAGIC0, DOLTLITE_CONFLICTS_MAGIC1,
    DOLTLITE_CONFLICTS_MAGIC2, DOLTLITE_CONFLICTS_VERSION,
    sizeof(DoltliteConflictRow),
    0, 1, 950,
    readConflictRowIO, skipConflictRowIO, freeConflictRowIO,
    measureConflictRow, writeConflictRow, conflictRowidIO
  };
  return &codec;
}

int doltliteSerializeConflicts(
  ChunkStore *cs,
  DoltliteConflictTable *aTables, int nTables,
  ProllyHash *pHash
){
  return dlFramedSerialize(cs, pHash, conflictCodec(), nTables,
      DL_FRAMED_TABLE(DoltliteConflictTable, zName, nConflicts, aRows),
      aTables);
}

static int deserializeAllConflicts(
  const u8 *data,
  int nData,
  ConflictTableInfo **ppTables, int *pnTables
){
  return dlFramedDeserialize(data, nData, conflictCodec(),
      DL_FRAMED_TABLE(ConflictTableInfo, zName, nConflicts, aRows),
      (void**)ppTables, pnTables, freeConflictTablesVoid);
}

int doltliteDeserializeConflictsForTest(const u8 *data, int nData){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  int rc = deserializeAllConflicts(data, nData, &aTables, &nTables);
  freeConflictTables(aTables, nTables);
  return rc;
}

static int loadAllConflicts(
  sqlite3 *db,
  ChunkStore *cs,
  ConflictTableInfo **ppTables, int *pnTables
){
  ProllyHash hash;
  u8 *data = 0;
  int nData = 0;
  int rc;

  rc = doltliteGetSessionConflictsCatalog(db, &hash);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&hash) ){
    *ppTables = 0;
    *pnTables = 0;
    return SQLITE_OK;
  }
  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc==SQLITE_OK ){
    rc = deserializeAllConflicts(data, nData, ppTables, pnTables);
  }
  sqlite3_free(data);
  return rc;
}

int doltliteRenameConflictTables(
  sqlite3 *db,
  const SchemaMergeAction *aActions,
  int nActions
){
  ChunkStore *cs;
  ProllyHash hash, newHash;
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  int hasRename = 0, bChanged = 0;
  int i, k, rc;

  for(i=0; i<nActions; i++){
    if( aActions[i].zTableName && aActions[i].zRenameTable ){
      hasRename = 1;
      break;
    }
  }
  if( !hasRename ) return SQLITE_OK;

  rc = doltliteGetSessionConflictsCatalog(db, &hash);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&hash) ) return rc;

  cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_OK;
  rc = loadAllConflicts(db, cs, &aTables, &nTables);
  if( rc!=SQLITE_OK ) return rc;

  for(k=0; rc==SQLITE_OK && k<nTables; k++){
    const char *zCur = aTables[k].zName;
    if( aTables[k].nConflicts==0 || !zCur ) continue;
    for(i=0; i<nActions; i++){
      if( aActions[i].zTableName && aActions[i].zRenameTable
       && sqlite3_stricmp(zCur, aActions[i].zTableName)==0 ){
        zCur = aActions[i].zRenameTable;
      }
    }
    if( zCur!=aTables[k].zName ){
      char *zNew = sqlite3_mprintf("%s", zCur);
      if( !zNew ){
        rc = SQLITE_NOMEM;
      }else{
        sqlite3_free(aTables[k].zName);
        aTables[k].zName = zNew;
        bChanged = 1;
      }
    }
  }
  if( rc==SQLITE_OK && bChanged ){
    rc = doltliteSerializeConflicts(cs, aTables, nTables, &newHash);
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionConflictsCatalog(db, &newHash);
    }
  }
  freeConflictTables(aTables, nTables);
  return rc;
}

int doltliteForEachConflict(
  sqlite3 *db,
  int (*xConflict)(void*, const char*, int),
  void *pCtx
){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  int i;
  int rc = loadAllConflicts(db, doltliteGetChunkStore(db),
                            &aTables, &nTables);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    rc = xConflict(pCtx, aTables[i].zName, aTables[i].nConflicts);
  }
  freeConflictTables(aTables, nTables);
  return rc;
}

static int loadConflictTable(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  ConflictTableInfo *pTable,
  int *pFound
){
  ProllyHash hash;
  u8 *data = 0; int nData = 0;
  void *aRows = 0;
  int rc;

  memset(pTable, 0, sizeof(*pTable));
  *pFound = 0;

  rc = doltliteGetSessionConflictsCatalog(db, &hash);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&hash) ) return SQLITE_OK;

  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedLoadNamed(data, nData, conflictCodec(), zTableName,
                         &pTable->zName, &pTable->nConflicts, &aRows, pFound);
  sqlite3_free(data);
  pTable->aRows = (DoltliteConflictRow*)aRows;
  if( rc!=SQLITE_OK ){
    freeConflictTable(pTable);
    return rc;
  }
  return SQLITE_OK;
}

static void freeConflictTable(ConflictTableInfo *pTable){
  int j;
  if( !pTable ) return;
  /* The folded dolt_schemas entry counts objects and holds no rows. */
  for(j=0; pTable->aRows && j<pTable->nConflicts; j++){
    freeConflictRow(&pTable->aRows[j]);
  }
  for(j=0; j<pTable->nSchemaObjects; j++){
    sqlite3_free(pTable->azSchemaObjects[j]);
  }
  sqlite3_free(pTable->azSchemaObjects);
  sqlite3_free(pTable->aSchemaObjectMasks);
  sqlite3_free(pTable->aRows);
  sqlite3_free(pTable->zName);
  memset(pTable, 0, sizeof(*pTable));
}

static void freeConflictTables(ConflictTableInfo *aTables, int nTables){
  int i;
  for(i=0; i<nTables; i++){
    freeConflictTable(&aTables[i]);
  }
  sqlite3_free(aTables);
}

static int storeConflictBytes(
  sqlite3 *db,
  ChunkStore *cs,
  const u8 *pData,
  int nData,
  int nTables
){
  int rc;
  DoltliteVcTxnMode mode;

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;
  /* A top-level savepoint that holds conflicts cannot be ended from inside
  ** this statement; it stays an open transaction, as under BEGIN. */
  mode = doltliteSessionHasUnresolvedConflicts(db)
       ? DOLTLITE_VC_TXN_PLAIN : doltliteVcTxnMode(db);
  if( nTables==0 ){
    rc = doltliteSetSessionConflictsCatalog(db, &(ProllyHash){{0}});
  }else{
    ProllyHash newHash;
    rc = chunkStorePut(cs, pData, nData, &newHash);
    if( rc!=SQLITE_OK ) return rc;
    rc = doltliteSetSessionConflictsCatalog(db, &newHash);
  }
  if( rc!=SQLITE_OK ) return rc;
  rc = doltlitePersistOrSaveWorkingSetAs(db, mode);
  if( rc!=SQLITE_OK ) return rc;
  if( mode==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    return doltliteVcSealActiveSavepoints(db);
  }
  return SQLITE_OK;
}

static int deleteConflictRowsFromCatalog(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  const i64 *aRowid,
  int nRowid
){
  ProllyHash hash;
  u8 *data = 0;
  u8 *out = 0;
  int nData = 0, nOut = 0, nOutTables = 0;
  int deleted = 0;
  int rc;

  rc = doltliteGetSessionConflictsCatalog(db, &hash);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&hash) ) return SQLITE_OK;

  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedDeleteRows(data, nData, conflictCodec(), zTableName,
                          aRowid, nRowid, &out, &nOut, &nOutTables, &deleted);
  sqlite3_free(data);
  if( rc==SQLITE_OK && deleted ){
    rc = storeConflictBytes(db, cs, out, nOut, nOutTables);
  }
  sqlite3_free(out);
  return rc;
}

static int removeConflictTableFromCatalog(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  int *pFound
){
  ProllyHash hash;
  u8 *data = 0;
  u8 *out = 0;
  int nData = 0, nOut = 0, nOutTables = 0;
  int rc;

  *pFound = 0;
  rc = doltliteGetSessionConflictsCatalog(db, &hash);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&hash) ) return SQLITE_OK;

  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedDropTable(data, nData, conflictCodec(), zTableName,
                         &out, &nOut, &nOutTables, pFound);
  sqlite3_free(data);
  if( rc==SQLITE_OK && *pFound ){
    rc = storeConflictBytes(db, cs, out, nOut, nOutTables);
  }
  sqlite3_free(out);
  return rc;
}

static int conflictsFoldSchemaObjects(sqlite3*, ConflictTableInfo**, int*);

typedef struct ConflictsVtab ConflictsVtab;
struct ConflictsVtab { sqlite3_vtab base; sqlite3 *db; };
typedef struct ConflictsCur ConflictsCur;
struct ConflictsCur {
  sqlite3_vtab_cursor base;
  ConflictTableInfo *aTables; int nTables; int iRow;
};

static int cfConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  ConflictsVtab *v; int rc;
  (void)pAux;(void)argc;(void)argv;(void)pzErr;

  rc = doltliteVtabConnectSimple(db,
      "CREATE TABLE x(\"table\" TEXT, num_conflicts INTEGER)",
      sizeof(*v), ppVtab);
  if(rc!=SQLITE_OK) return rc;
  v = (ConflictsVtab*)*ppVtab;
  v->db = db;
  return SQLITE_OK;
}
static int cfOpen(sqlite3_vtab *v, sqlite3_vtab_cursor **pp){
  (void)v;
  return doltliteVtabOpenCursor(pp, sizeof(ConflictsCur));
}
static int cfClose(sqlite3_vtab_cursor *cur){
  ConflictsCur *c=(ConflictsCur*)cur;
  freeConflictTables(c->aTables, c->nTables);
  sqlite3_free(c); return SQLITE_OK;
}

static int cfMainSchemaObjectExists(sqlite3 *db, const char *zName){
  if( !zName ) return 0;
  if( sqlite3FindTable(db, zName, "main")!=0 ) return 1;
  if( db && db->nDb>0 && db->aDb[0].pSchema
   && sqlite3HashFind(&db->aDb[0].pSchema->trigHash, zName)!=0 ){
    return 1;
  }
  return 0;
}

/* Schema conflicts appear here only if the table still exists in the working root. */
static void cfPruneDeletedSchemaConflicts(sqlite3 *db, ConflictsCur *c){
  int i;
  int nOut = 0;
  for(i=0; i<c->nTables; i++){
    ConflictTableInfo *p = &c->aTables[i];
    if( p->nConflicts==0 && !cfMainSchemaObjectExists(db, p->zName) ){
      freeConflictTable(p);
      continue;
    }
    if( nOut!=i ){
      c->aTables[nOut] = c->aTables[i];
      memset(&c->aTables[i], 0, sizeof(c->aTables[i]));
    }
    nOut++;
  }
  c->nTables = nOut;
}

static int cfFilter(sqlite3_vtab_cursor *cur, int n, const char *s, int a, sqlite3_value **v){
  ConflictsCur *c=(ConflictsCur*)cur;
  ConflictsVtab *vt=(ConflictsVtab*)cur->pVtab;
  const char *zTable = 0;
  int i, nOut = 0;
  int rc;
  (void)s;
  c->iRow=0;
  freeConflictTables(c->aTables, c->nTables);
  c->aTables = 0;
  c->nTables = 0;
  if( n==1 && a>=1 ){
    rc = doltliteValueText(v[0], &zTable);
    if( rc!=SQLITE_OK ) return rc;
    if( !zTable ) return SQLITE_OK;
  }
  rc = loadAllConflicts(vt->db, doltliteGetChunkStore(vt->db),
                        &c->aTables, &c->nTables);
  if( rc==SQLITE_OK ){
    rc = conflictsFoldSchemaObjects(vt->db, &c->aTables, &c->nTables);
  }
  if( rc!=SQLITE_OK ) return rc;
  cfPruneDeletedSchemaConflicts(vt->db, c);
  if( !zTable ) return SQLITE_OK;
  for(i=0; i<c->nTables; i++){
    if( sqlite3_stricmp(c->aTables[i].zName, zTable)!=0 ){
      freeConflictTable(&c->aTables[i]);
      continue;
    }
    if( nOut!=i ){
      c->aTables[nOut] = c->aTables[i];
      memset(&c->aTables[i], 0, sizeof(c->aTables[i]));
    }
    nOut++;
  }
  c->nTables = nOut;
  return SQLITE_OK;
}
static int cfNext(sqlite3_vtab_cursor *cur){ ((ConflictsCur*)cur)->iRow++; return SQLITE_OK; }
static int cfEof(sqlite3_vtab_cursor *cur){ ConflictsCur *c=(ConflictsCur*)cur; return c->iRow>=c->nTables; }
static int cfColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  ConflictsCur *c=(ConflictsCur*)cur;
  switch(col){
    case 0: sqlite3_result_text(ctx, c->aTables[c->iRow].zName, -1, SQLITE_TRANSIENT); break;
    case 1: sqlite3_result_int(ctx, c->aTables[c->iRow].nConflicts); break;
  }
  return SQLITE_OK;
}
static int cfRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  ConflictsCur *c = (ConflictsCur*)cur;
  *r = doltliteFnv1aRowid(doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET,
                                         c->aTables[c->iRow].zName));
  return SQLITE_OK;
}
static int cfBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  return doltliteBestIndexEq(p, 0);
}

static sqlite3_module conflictsModule = {
  0,0,cfConnect,cfBestIndex,doltliteVtabDisconnect,0,cfOpen,cfClose,cfFilter,cfNext,cfEof,
  cfColumn,cfRowid,0,0,0,0,0,0,0,0,0,0,0,0
};

typedef struct SchemaConflictRow SchemaConflictRow;
struct SchemaConflictRow {
  char *zTable;
  char *zBase;
  char *zOurs;
  char *zTheirs;
  char *zDescription;
};

typedef struct SchemaConflictsVtab SchemaConflictsVtab;
struct SchemaConflictsVtab { sqlite3_vtab base; sqlite3 *db; };

typedef struct SchemaConflictsCur SchemaConflictsCur;
struct SchemaConflictsCur {
  sqlite3_vtab_cursor base;
  SchemaConflictRow *aRows;
  int nRows;
  int iRow;
};

static void schemaConflictsFreeRows(SchemaConflictsCur *pCur){
  int i;
  for(i=0; i<pCur->nRows; i++){
    sqlite3_free(pCur->aRows[i].zTable);
    sqlite3_free(pCur->aRows[i].zBase);
    sqlite3_free(pCur->aRows[i].zOurs);
    sqlite3_free(pCur->aRows[i].zTheirs);
    sqlite3_free(pCur->aRows[i].zDescription);
  }
  sqlite3_free(pCur->aRows);
  pCur->aRows = 0;
  pCur->nRows = 0;
  pCur->iRow = 0;
}



static SchemaEntry *schemaTableEntry(
  SchemaEntry *aSchema,
  int nSchema,
  const char *zTable
){
  SchemaEntry *p = findSchemaEntry(aSchema, nSchema, zTable);
  if( p && p->zType && strcmp(p->zType, "table")==0 ) return p;
  return 0;
}

static char *schemaConflictSql(
  SchemaEntry *aSchema,
  int nSchema,
  const char *zTable
){
  SchemaEntry *pTable = schemaTableEntry(aSchema, nSchema, zTable);
  sqlite3_str *pStr = sqlite3_str_new(0);
  int i;
  int nAdded = 0;
  char *z;

  if( !pStr ) return 0;
  if( pTable && pTable->zSql ){
    sqlite3_str_appendall(pStr, pTable->zSql);
    nAdded++;
  }
  for(i=0; i<nSchema; i++){
    SchemaEntry *p = &aSchema[i];
    if( !p->zSql || !p->zType || !p->zName ) continue;
    if( strcmp(p->zType, "index")==0 && p->zTblName
     && sqlite3_stricmp(p->zTblName, zTable)==0 ){
      if( nAdded ) sqlite3_str_appendall(pStr, ";\n");
      sqlite3_str_appendall(pStr, p->zSql);
      nAdded++;
    }
  }
  if( nAdded==0 ){
    SchemaEntry *p = findSchemaEntry(aSchema, nSchema, zTable);
    if( !p ) p = findSchemaEntryByType(aSchema, nSchema, "trigger", zTable);
    if( p && p->zSql ){
      sqlite3_str_appendall(pStr, p->zSql);
      nAdded++;
    }
  }
  if( nAdded==0 ) sqlite3_str_appendall(pStr, "<deleted>");
  z = sqlite3_str_finish(pStr);
  return z;
}

static char *schemaConflictIndexDescription(
  SchemaEntry *aBase, int nBase,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zTable
){
  int side, i;
  for(side=0; side<3; side++){
    SchemaEntry *a = side==0 ? aBase : (side==1 ? aOurs : aTheirs);
    int n = side==0 ? nBase : (side==1 ? nOurs : nTheirs);
    for(i=0; i<n; i++){
      SchemaEntry *pBase;
      SchemaEntry *pOurs;
      SchemaEntry *pTheirs;
      int oursChanged;
      int theirsChanged;
      if( !a[i].zType || strcmp(a[i].zType, "index")!=0
       || !a[i].zName || !a[i].zTblName
       || sqlite3_stricmp(a[i].zTblName, zTable)!=0 ){
        continue;
      }
      pBase = findSchemaEntry(aBase, nBase, a[i].zName);
      pOurs = findSchemaEntry(aOurs, nOurs, a[i].zName);
      pTheirs = findSchemaEntry(aTheirs, nTheirs, a[i].zName);
      oursChanged = !doltliteSchemaEntriesSame(pBase, pOurs);
      theirsChanged = !doltliteSchemaEntriesSame(pBase, pTheirs);
      if( !oursChanged || !theirsChanged || doltliteSchemaEntriesSame(pOurs, pTheirs) ){
        continue;
      }
      if( !pBase ){
        return sqlite3_mprintf(
            "both branches added index '%s' with different definitions",
            a[i].zName);
      }
      if( !pOurs || !pTheirs ){
        return sqlite3_mprintf(
            "index '%s' modified on one branch and deleted on the other",
            a[i].zName);
      }
      return sqlite3_mprintf(
          "both branches modified index '%s' differently", a[i].zName);
    }
  }
  return 0;
}

static char *schemaConflictDescription(
  SchemaEntry *aBase, int nBase,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zTable,
  const char *zBase,
  const char *zOurs,
  const char *zTheirs
){
  SchemaEntry *pBase = schemaTableEntry(aBase, nBase, zTable);
  SchemaEntry *pOurs = schemaTableEntry(aOurs, nOurs, zTable);
  SchemaEntry *pTheirs = schemaTableEntry(aTheirs, nTheirs, zTable);
  char *zDetail = 0;
  int rc;

  if( !pBase && pOurs && pTheirs ){
    return sqlite3_mprintf(
        "table '%s' added on both branches with different definitions", zTable);
  }
  if( pBase && (!pOurs || !pTheirs) ){
    const char *zSurvivor = pOurs ? zOurs : zTheirs;
    const char *zKind = strcmp(zBase, zSurvivor)==0
        ? "data modification" : "schema modification";
    return sqlite3_mprintf("cannot merge a table deletion with %s", zKind);
  }
  if( pBase && pOurs && pTheirs ){
    rc = doltliteTableSchemaConflictDetail(pBase->zSql, pOurs->zSql,
                                           pTheirs->zSql, &zDetail);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zDetail);
      return 0;
    }
    if( zDetail ) return zDetail;
  }
  zDetail = schemaConflictIndexDescription(
      aBase, nBase, aOurs, nOurs, aTheirs, nTheirs, zTable);
  if( zDetail ) return zDetail;
  return sqlite3_mprintf("incompatible schema changes for table '%s'", zTable);
}

/* The merge base, our head and their head's schemas, which is what a
** schema conflict compares. */
static int schemaConflictsLoadSides(
  sqlite3 *db,
  int *pbHasSides,
  SchemaEntry **paBase, int *pnBase,
  SchemaEntry **paOurs, int *pnOurs,
  SchemaEntry **paTheirs, int *pnTheirs
){
  ProllyHash ourHead, theirHead, ancestorHash;
  ProllyHash baseCatalog, theirCatalog, sourceCommit;
  DoltliteCommit ourCommit, theirCommit, ancestorCommit;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  u8 isMerging = 0;
  int rc = SQLITE_OK;

  *pbHasSides = 0;
  *paBase = 0; *pnBase = 0;
  *paOurs = 0; *pnOurs = 0;
  *paTheirs = 0; *pnTheirs = 0;
  memset(&ourCommit, 0, sizeof(ourCommit));
  memset(&theirCommit, 0, sizeof(theirCommit));
  memset(&ancestorCommit, 0, sizeof(ancestorCommit));

  doltliteGetSessionMergeState(db, &isMerging, &theirHead, 0);
  doltliteGetSessionConflictsBaseCatalog(db, &baseCatalog);
  doltliteGetSessionConflictsTheirCatalog(db, &theirCatalog);
  doltliteGetSessionConflictsSourceCommit(db, &sourceCommit);

  if( !(isMerging && !prollyHashIsEmpty(&theirHead))
   && prollyHashIsEmpty(&baseCatalog)
   && prollyHashIsEmpty(&theirCatalog) ){
    return SQLITE_OK;
  }

  doltliteGetSessionHead(db, &ourHead);
  if( prollyHashIsEmpty(&baseCatalog) && !prollyHashIsEmpty(&theirHead) ){
    rc = doltliteFindAncestor(db, &ourHead, &theirHead, &ancestorHash);
    if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, &ancestorHash, &ancestorCommit);
    if( rc==SQLITE_OK ) baseCatalog = ancestorCommit.catalogHash;
  }
  if( rc==SQLITE_OK && prollyHashIsEmpty(&theirCatalog) ){
    const ProllyHash *pTheir = !prollyHashIsEmpty(&theirHead) ? &theirHead
        : (!prollyHashIsEmpty(&sourceCommit) ? &sourceCommit : 0);
    if( pTheir ){
      rc = doltliteLoadCommit(db, pTheir, &theirCommit);
      if( rc==SQLITE_OK ) theirCatalog = theirCommit.catalogHash;
    }
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&ourHead) ){
    rc = doltliteLoadCommit(db, &ourHead, &ourCommit);
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&baseCatalog) ){
    rc = loadSchemaFromCatalog(db, cs, pCache, &baseCatalog,
                               paBase, pnBase);
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&ourCommit.catalogHash) ){
    rc = loadSchemaFromCatalog(db, cs, pCache, &ourCommit.catalogHash,
                               paOurs, pnOurs);
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&theirCatalog) ){
    rc = loadSchemaFromCatalog(db, cs, pCache, &theirCatalog,
                               paTheirs, pnTheirs);
  }
  doltliteCommitClear(&ourCommit);
  doltliteCommitClear(&theirCommit);
  doltliteCommitClear(&ancestorCommit);
  if( rc==SQLITE_OK ){
    *pbHasSides = 1;
  }else{
    freeSchemaEntries(*paBase, *pnBase);
    freeSchemaEntries(*paOurs, *pnOurs);
    freeSchemaEntries(*paTheirs, *pnTheirs);
    *paBase = 0; *pnBase = 0;
    *paOurs = 0; *pnOurs = 0;
    *paTheirs = 0; *pnTheirs = 0;
  }
  return rc;
}

#define CF_SCHEMA_OBJECT_VIEW    1
#define CF_SCHEMA_OBJECT_TRIGGER 2

static int schemaObjectHasThreeWayConflict(
  const SchemaEntry *pBase,
  const SchemaEntry *pOurs,
  const SchemaEntry *pTheirs
){
  return !doltliteSchemaEntriesSame(pOurs, pTheirs)
      && !doltliteSchemaEntriesSame(pBase, pOurs)
      && !doltliteSchemaEntriesSame(pBase, pTheirs);
}

/* A view or trigger on every side that has the name. Such a conflict holds
** no rows; Dolt reports it under dolt_schemas. */
static int schemaObjectConflictType(
  SchemaEntry *aBase, int nBase,
  SchemaEntry *aOurs, int nOurs,
  SchemaEntry *aTheirs, int nTheirs,
  const char *zName
){
  SchemaEntry *aSide[3];
  SchemaEntry *pTB, *pTO, *pTT;
  int k, eType = 0;
  int nonTrigConflict;
  aSide[0] = findSchemaEntry(aBase, nBase, zName);
  aSide[1] = findSchemaEntry(aOurs, nOurs, zName);
  aSide[2] = findSchemaEntry(aTheirs, nTheirs, zName);
  for(k=0; k<3; k++){
    if( !aSide[k] ) continue;
    if( aSide[k]->zType && strcmp(aSide[k]->zType, "view")==0 ){
      eType = CF_SCHEMA_OBJECT_VIEW;
    }else{
      eType = -1;
      break;
    }
  }
  nonTrigConflict = schemaObjectHasThreeWayConflict(
      aSide[0], aSide[1], aSide[2]);
  if( eType==CF_SCHEMA_OBJECT_VIEW && nonTrigConflict ){
    return CF_SCHEMA_OBJECT_VIEW;
  }
  pTB = findSchemaEntryByType(aBase, nBase, "trigger", zName);
  pTO = findSchemaEntryByType(aOurs, nOurs, "trigger", zName);
  pTT = findSchemaEntryByType(aTheirs, nTheirs, "trigger", zName);
  if( pTB || pTO || pTT ){
    if( eType==0 ) return CF_SCHEMA_OBJECT_TRIGGER;
    if( schemaObjectHasThreeWayConflict(pTB, pTO, pTT)
     && !nonTrigConflict ){
      return CF_SCHEMA_OBJECT_TRIGGER;
    }
  }
  if( eType==CF_SCHEMA_OBJECT_VIEW && !pTB && !pTO && !pTT ){
    return CF_SCHEMA_OBJECT_VIEW;
  }
  return 0;
}

int doltliteSessionHasSchemaConflicts(sqlite3 *db, int *pHas){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  SchemaEntry *aBase = 0, *aOurs = 0, *aTheirs = 0;
  int nBase = 0, nOurs = 0, nTheirs = 0;
  int hasSides = 0, hasZero = 0;
  int i, rc;

  *pHas = 0;
  rc = loadAllConflicts(db, doltliteGetChunkStore(db),
                        &aTables, &nTables);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nTables; i++){
    if( aTables[i].nConflicts==0 ){
      hasZero = 1;
      break;
    }
  }
  if( !hasZero ){
    freeConflictTables(aTables, nTables);
    return SQLITE_OK;
  }
  rc = schemaConflictsLoadSides(db, &hasSides, &aBase, &nBase,
                                &aOurs, &nOurs, &aTheirs, &nTheirs);
  if( rc==SQLITE_OK ){
    for(i=0; i<nTables; i++){
      if( aTables[i].nConflicts!=0 ) continue;
      if( hasSides && aTables[i].zName
       && schemaObjectConflictType(aBase, nBase, aOurs, nOurs,
                                   aTheirs, nTheirs, aTables[i].zName)!=0 ){
        continue;
      }
      *pHas = 1;
      break;
    }
  }
  freeSchemaEntries(aBase, nBase);
  freeSchemaEntries(aOurs, nOurs);
  freeSchemaEntries(aTheirs, nTheirs);
  freeConflictTables(aTables, nTables);
  return rc;
}

/* Replace the view and trigger conflicts in a[] with one dolt_schemas entry
** counting them, as Dolt presents them. */
static int conflictsFoldSchemaObjects(
  sqlite3 *db,
  ConflictTableInfo **paTables,
  int *pnTables
){
  ConflictTableInfo *a = *paTables;
  int n = *pnTables;
  SchemaEntry *aBase = 0, *aOurs = 0, *aTheirs = 0;
  int nBase = 0, nOurs = 0, nTheirs = 0;
  int hasSides = 0;
  int i, nOut = 0, nObjects = 0;
  int rc;

  for(i=0; i<n && a[i].nConflicts!=0; i++){}
  if( i>=n ) return SQLITE_OK;
  rc = schemaConflictsLoadSides(db, &hasSides, &aBase, &nBase,
                                &aOurs, &nOurs, &aTheirs, &nTheirs);
  if( rc!=SQLITE_OK || !hasSides ) return rc;
  for(i=0; rc==SQLITE_OK && i<n; i++){
    if( a[i].nConflicts==0 && a[i].zName
     && schemaObjectConflictType(aBase, nBase, aOurs, nOurs,
                                 aTheirs, nTheirs, a[i].zName) ){
      freeConflictTable(&a[i]);
      nObjects++;
      continue;
    }
    if( nOut!=i ){
      a[nOut] = a[i];
      memset(&a[i], 0, sizeof(a[i]));
    }
    nOut++;
  }
  freeSchemaEntries(aBase, nBase);
  freeSchemaEntries(aOurs, nOurs);
  freeSchemaEntries(aTheirs, nTheirs);
  if( rc!=SQLITE_OK ) return rc;
  if( nObjects>0 ){
    memset(&a[nOut], 0, sizeof(a[nOut]));
    a[nOut].zName = sqlite3_mprintf("dolt_schemas");
    if( !a[nOut].zName ) return SQLITE_NOMEM;
    a[nOut].nConflicts = nObjects;
    nOut++;
  }
  *pnTables = nOut;
  return SQLITE_OK;
}

int doltliteForEachConflictAsDolt(
  sqlite3 *db,
  int (*xConflict)(void*, const char*, int),
  void *pCtx
){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  int i;
  int rc = loadAllConflicts(db, doltliteGetChunkStore(db),
                            &aTables, &nTables);
  if( rc==SQLITE_OK ) rc = conflictsFoldSchemaObjects(db, &aTables, &nTables);
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    rc = xConflict(pCtx, aTables[i].zName, aTables[i].nConflicts);
  }
  freeConflictTables(aTables, nTables);
  return rc;
}

static int schemaConflictsLoadRows(SchemaConflictsCur *pCur, sqlite3 *db){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  SchemaEntry *aBase = 0, *aOurs = 0, *aTheirs = 0;
  int nBase = 0, nOurs = 0, nTheirs = 0;
  ChunkStore *cs = doltliteGetChunkStore(db);
  int hasSides = 0;
  int i, nSchemaRows = 0;
  int rc;

  rc = loadAllConflicts(db, cs, &aTables, &nTables);
  if( rc!=SQLITE_OK ) goto done;
  for(i=0; i<nTables; i++){
    if( aTables[i].nConflicts==0 ) nSchemaRows++;
  }
  if( nSchemaRows==0 ) goto done;

  rc = schemaConflictsLoadSides(db, &hasSides, &aBase, &nBase,
                                &aOurs, &nOurs, &aTheirs, &nTheirs);
  if( rc!=SQLITE_OK || !hasSides ) goto done;

  pCur->aRows = sqlite3_malloc(nSchemaRows*(int)sizeof(SchemaConflictRow));
  if( !pCur->aRows ){ rc = SQLITE_NOMEM; goto done; }
  memset(pCur->aRows, 0, nSchemaRows*(int)sizeof(SchemaConflictRow));
  for(i=0; i<nTables; i++){
    SchemaConflictRow *pRow;
    if( aTables[i].nConflicts!=0 ) continue;
    if( schemaObjectConflictType(aBase, nBase, aOurs, nOurs, aTheirs, nTheirs,
                                 aTables[i].zName) ){
      continue;
    }
    pRow = &pCur->aRows[pCur->nRows];
    pCur->nRows++;
    pRow->zTable = sqlite3_mprintf("%s", aTables[i].zName);
    pRow->zBase = schemaConflictSql(aBase, nBase, aTables[i].zName);
    pRow->zOurs = schemaConflictSql(aOurs, nOurs, aTables[i].zName);
    pRow->zTheirs = schemaConflictSql(aTheirs, nTheirs, aTables[i].zName);
    if( !pRow->zTable || !pRow->zBase || !pRow->zOurs || !pRow->zTheirs ){
      rc = SQLITE_NOMEM;
      goto done;
    }
    pRow->zDescription = schemaConflictDescription(
        aBase, nBase, aOurs, nOurs, aTheirs, nTheirs,
        aTables[i].zName, pRow->zBase, pRow->zOurs, pRow->zTheirs);
    if( !pRow->zDescription ){ rc = SQLITE_NOMEM; goto done; }
  }

done:
  freeConflictTables(aTables, nTables);
  freeSchemaEntries(aBase, nBase);
  freeSchemaEntries(aOurs, nOurs);
  freeSchemaEntries(aTheirs, nTheirs);
  if( rc!=SQLITE_OK ) schemaConflictsFreeRows(pCur);
  return rc;
}

static int scConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  SchemaConflictsVtab *p;
  int rc;
  (void)pAux; (void)argc; (void)argv; (void)pzErr;
  rc = doltliteVtabConnectSimple(db,
      "CREATE TABLE x(table_name TEXT PRIMARY KEY, base_schema TEXT, "
      "our_schema TEXT, their_schema TEXT, description TEXT)",
      sizeof(*p), ppVtab);
  if( rc==SQLITE_OK ){
    p = (SchemaConflictsVtab*)*ppVtab;
    p->db = db;
  }
  return rc;
}

static int scOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCursor, sizeof(SchemaConflictsCur));
}

static int scClose(sqlite3_vtab_cursor *pCursor){
  SchemaConflictsCur *pCur = (SchemaConflictsCur*)pCursor;
  schemaConflictsFreeRows(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int scFilter(sqlite3_vtab_cursor *pCursor, int idxNum,
    const char *idxStr, int argc, sqlite3_value **argv){
  SchemaConflictsCur *pCur = (SchemaConflictsCur*)pCursor;
  SchemaConflictsVtab *pVtab = (SchemaConflictsVtab*)pCursor->pVtab;
  (void)idxNum; (void)idxStr; (void)argc; (void)argv;
  schemaConflictsFreeRows(pCur);
  return schemaConflictsLoadRows(pCur, pVtab->db);
}

static int scNext(sqlite3_vtab_cursor *pCursor){
  ((SchemaConflictsCur*)pCursor)->iRow++;
  return SQLITE_OK;
}

static int scEof(sqlite3_vtab_cursor *pCursor){
  SchemaConflictsCur *pCur = (SchemaConflictsCur*)pCursor;
  return pCur->iRow>=pCur->nRows;
}

static int scColumn(sqlite3_vtab_cursor *pCursor, sqlite3_context *ctx, int iCol){
  SchemaConflictsCur *pCur = (SchemaConflictsCur*)pCursor;
  SchemaConflictRow *pRow;
  if( pCur->iRow>=pCur->nRows ) return SQLITE_OK;
  pRow = &pCur->aRows[pCur->iRow];
  switch( iCol ){
    case 0: sqlite3_result_text(ctx, pRow->zTable, -1, SQLITE_TRANSIENT); break;
    case 1: sqlite3_result_text(ctx, pRow->zBase, -1, SQLITE_TRANSIENT); break;
    case 2: sqlite3_result_text(ctx, pRow->zOurs, -1, SQLITE_TRANSIENT); break;
    case 3: sqlite3_result_text(ctx, pRow->zTheirs, -1, SQLITE_TRANSIENT); break;
    case 4: sqlite3_result_text(ctx, pRow->zDescription, -1, SQLITE_TRANSIENT); break;
  }
  return SQLITE_OK;
}

static int scRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  *pRowid = ((SchemaConflictsCur*)pCursor)->iRow + 1;
  return SQLITE_OK;
}

static int scBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  pInfo->estimatedCost = 10.0;
  pInfo->estimatedRows = 4;
  return SQLITE_OK;
}

static sqlite3_module schemaConflictsModule = {
  0,0,scConnect,scBestIndex,doltliteVtabDisconnect,0,
  scOpen,scClose,scFilter,scNext,scEof,scColumn,scRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

typedef struct CfRowVtab CfRowVtab;
struct CfRowVtab {
  sqlite3_vtab base;
  sqlite3 *db;
  char *zTableName;
  DoltliteColInfo cols;
};

typedef struct CfRowCur CfRowCur;
struct CfRowCur {
  sqlite3_vtab_cursor base;
  ConflictTableInfo table;
  int hasTable;
  int iRow;
};

static char *cfrBuildSchema(const DoltliteColInfo *ci){
  static const char *const azReserved[] = {
    "from_root_ish", "our_diff_type", "their_diff_type", "dolt_conflict_id"
  };
  sqlite3_str *pStr = sqlite3_str_new(0);
  char *z;
  if( !pStr ) return 0;
  sqlite3_str_appendall(pStr, "CREATE TABLE x(from_root_ish TEXT");

  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr,ci->azName,ci->nCol,"base_",", ",azReserved,
            ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }

    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr,ci->azName,ci->nCol,"our_",", ",azReserved,
            ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  sqlite3_str_appendall(pStr, ", our_diff_type TEXT");

  if( ci->nCol>0 ){
    sqlite3_str_appendall(pStr, ", ");
    if( doltliteAppendDisambiguatedColumnList(
            pStr,ci->azName,ci->nCol,"their_",", ",azReserved,
            ArraySize(azReserved),-1,ci->azDecl)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      return 0;
    }
  }
  sqlite3_str_appendall(pStr, ", their_diff_type TEXT");
  sqlite3_str_appendall(pStr, ", dolt_conflict_id TEXT");
  sqlite3_str_appendall(pStr, ")");
  z = sqlite3_str_finish(pStr);
  return z;
}

static int cfrConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  (void)pAux;
  return doltliteVtabConnectUserTable(db, argc, argv, "dolt_conflicts_",
                                      sizeof(CfRowVtab), cfrBuildSchema,
                                      ppVtab, pzErr);
}

static int cfrOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **pp){
  (void)pVtab;
  if( doltliteVtabOpenCursor(pp, sizeof(CfRowCur))!=SQLITE_OK ){
    return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

static int cfrClose(sqlite3_vtab_cursor *cur){
  CfRowCur *c = (CfRowCur*)cur;
  freeConflictTable(&c->table);
  sqlite3_free(c);
  return SQLITE_OK;
}

static int cfrFilter(sqlite3_vtab_cursor *cur, int n, const char *s, int a, sqlite3_value **v){
  CfRowCur *c = (CfRowCur*)cur;
  CfRowVtab *vt = (CfRowVtab*)cur->pVtab;
  int rc;
  (void)n;(void)s;(void)a;(void)v;

  freeConflictTable(&c->table);
  c->iRow = 0;
  c->hasTable = 0;
  rc = loadConflictTable(vt->db, doltliteGetChunkStore(vt->db),
                         vt->zTableName, &c->table, &c->hasTable);
  return rc;
}

static int cfrNext(sqlite3_vtab_cursor *cur){
  ((CfRowCur*)cur)->iRow++;
  return SQLITE_OK;
}

static int cfrEof(sqlite3_vtab_cursor *cur){
  CfRowCur *c = (CfRowCur*)cur;
  return !c->hasTable || c->iRow >= c->table.nConflicts;
}

static void cfrEmitRecordCol(
  sqlite3_context *ctx,
  const u8 *pRec, int nRec,
  int iUserCol,
  const DoltliteColInfo *pCols,
  i64 intKey
){
  doltliteResultSideCol(ctx, 0, pCols, pRec, nRec, intKey, 1, iUserCol,
      pCols->aAffinity ? pCols->aAffinity[iUserCol] : SQLITE_AFF_BLOB);
}

static const char *cfrDiffType(const u8 *pBase, int nBase,
                               const u8 *pSide, int nSide){
  int baseHas = (pBase && nBase>0);
  int sideHas = (pSide && nSide>0);
  return doltliteDiffTypeNameFromPresence(baseHas, sideHas);
}

static int cfrColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  CfRowCur *c = (CfRowCur*)cur;
  CfRowVtab *v = (CfRowVtab*)cur->pVtab;
  DoltliteConflictRow *cr;
  int nUserCols;
  int colBaseStart, colOurStart, colOurDiff;
  int colTheirStart, colTheirDiff, colConflictId;

  if( !c->hasTable ) return SQLITE_OK;
  if( c->iRow >= c->table.nConflicts ) return SQLITE_OK;
  cr = &c->table.aRows[c->iRow];

  nUserCols = v->cols.nCol;
  colBaseStart  = 1;
  colOurStart   = 1 + nUserCols;
  colOurDiff    = 1 + 2*nUserCols;
  colTheirStart = 2 + 2*nUserCols;
  colTheirDiff  = 2 + 3*nUserCols;
  colConflictId = 3 + 3*nUserCols;

  if( col==0 ){
    ProllyHash source;
    doltliteGetSessionConflictsSourceCommit(v->db, &source);
    if( !prollyHashIsEmpty(&source) ){
      char hex[PROLLY_HASH_SIZE*2+1];
      doltliteHashToHex(&source, hex);
      sqlite3_result_text(ctx, hex, -1, SQLITE_TRANSIENT);
    }else{
      sqlite3_result_null(ctx);
    }
  }else if( col>=colBaseStart && col<colOurStart ){
    cfrEmitRecordCol(ctx, cr->pBaseVal, cr->nBaseVal,
                     col - colBaseStart, &v->cols, cr->intKey);
  }else if( col>=colOurStart && col<colOurDiff ){
    cfrEmitRecordCol(ctx, cr->pOurVal, cr->nOurVal,
                     col - colOurStart, &v->cols, cr->intKey);
  }else if( col==colOurDiff ){
    sqlite3_result_text(ctx,
      cfrDiffType(cr->pBaseVal, cr->nBaseVal, cr->pOurVal, cr->nOurVal),
      -1, SQLITE_STATIC);
  }else if( col>=colTheirStart && col<colTheirDiff ){
    cfrEmitRecordCol(ctx, cr->pTheirVal, cr->nTheirVal,
                     col - colTheirStart, &v->cols, cr->intKey);
  }else if( col==colTheirDiff ){
    sqlite3_result_text(ctx,
      cfrDiffType(cr->pBaseVal, cr->nBaseVal, cr->pTheirVal, cr->nTheirVal),
      -1, SQLITE_STATIC);
  }else if( col==colConflictId ){

    char buf[64];
    sqlite3_snprintf(sizeof(buf), buf, "%016llx",
                     (sqlite3_uint64)cfrConflictRowid(cr));
    sqlite3_result_text(ctx, buf, -1, SQLITE_TRANSIENT);
  }else{
    sqlite3_result_null(ctx);
  }
  return SQLITE_OK;
}

static int cfrRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  CfRowCur *c = (CfRowCur*)cur;
  if( c->hasTable && c->iRow < c->table.nConflicts ){
    *r = cfrConflictRowid(&c->table.aRows[c->iRow]);
  }else{
    *r = 0;
  }
  return SQLITE_OK;
}

static int cfrBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  return SQLITE_OK;
}

/* Each delete rewrites the whole conflict catalog, so a statement's deletes
** are applied together when it halts, like dolt_workspace changes. */
void doltliteConflictsFinishStatement(Vdbe *pStmt){
  DlRowDeletes *pDel = (DlRowDeletes*)pStmt->pConflictDeletes;
  sqlite3 *db = pStmt->db;
  int i, rc = SQLITE_OK;
  if( pStmt->rc==SQLITE_OK ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    ProllyHash before;
    rc = doltliteGetSessionConflictsCatalog(db, &before);
    for(i=0; i<pDel->n && rc==SQLITE_OK; i++){
      rc = deleteConflictRowsFromCatalog(db, cs, pDel->a[i].zTableName,
                                         pDel->a[i].aRowid, pDel->a[i].nRowid);
    }
    if( rc!=SQLITE_OK ){
      doltliteSetSessionConflictsCatalog(db, &before);
      sqlite3VdbeError(pStmt, "%s", sqlite3ErrStr(rc));
      pStmt->rc = rc;
      pStmt->errorAction = OE_Abort;
    }
  }
  dlRowDeletesFree(pDel);
  pStmt->pConflictDeletes = 0;
}

static int cfrUpdate(
  sqlite3_vtab *pVtab,
  int nArg,
  sqlite3_value **apArg,
  sqlite3_int64 *pRowid
){
  CfRowVtab *v = (CfRowVtab*)pVtab;
  Vdbe *pStmt = v->db->pWorkspaceStatement;

  (void)pRowid;

  if( nArg != 1 ){
    pVtab->zErrMsg = sqlite3_mprintf("only DELETE is supported on conflict tables");
    return SQLITE_ERROR;
  }
  if( !pStmt ) return SQLITE_MISUSE_BKPT;
  return dlRowDeletesQueue(&pStmt->pConflictDeletes, v->zTableName,
                           sqlite3_value_int64(apArg[0]));
}

static sqlite3_module cfRowModule = {
  0,
  cfrConnect,
  cfrConnect,
  cfrBestIndex,
  doltliteVtabCommonDisconnect,
  doltliteVtabCommonDisconnect,
  cfrOpen,
  cfrClose,
  cfrFilter,
  cfrNext,
  cfrEof,
  cfrColumn,
  cfrRowid,
  cfrUpdate,
  0,0,0,0,0,0,0,0,0,0,0
};

int doltliteRegisterConflictTables(sqlite3 *db){
  ProllyHash hash;
  ChunkStore *cs;
  u8 *data = 0;
  int nData = 0;
  ConflictTableInfo *aTables = 0;
  int nTables = 0, i, rc;

  rc = doltliteForEachUserTable(db, "dolt_conflicts_", &cfRowModule);
  if( rc!=SQLITE_OK ) return rc;
  memset(&hash, 0, sizeof(hash));
  doltliteGetSessionMergeState(db, 0, 0, &hash);
  if( prollyHashIsEmpty(&hash) ) return SQLITE_OK;
  cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_OK;
  rc = chunkStoreGet(cs, &hash, &data, &nData);
  if( rc==SQLITE_OK ){
    rc = deserializeAllConflicts(data, nData, &aTables, &nTables);
  }
  sqlite3_free(data);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    if( aTables[i].nConflicts>0 && aTables[i].zName ){
      char *zMod = sqlite3_mprintf("dolt_conflicts_%s", aTables[i].zName);
      if( !zMod ){
        rc = SQLITE_NOMEM;
      }else{
        rc = doltliteCreateShieldedModule(db, zMod, &cfRowModule, 0);
        sqlite3_free(zMod);
      }
    }
  }
  freeConflictTables(aTables, nTables);
  return rc;
}

static int conflictsResolveTableExists(sqlite3 *db, const char *zTable, int *pExists){
  sqlite3_stmt *pStmt = 0;
  int rc;

  *pExists = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT 1 FROM main.sqlite_master "
      "WHERE type='table' AND name=?1 COLLATE NOCASE",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_bind_text(pStmt, 1, zTable, -1, SQLITE_TRANSIENT);
  if( rc==SQLITE_OK ){
    rc = sqlite3_step(pStmt);
    if( rc==SQLITE_ROW ){
      *pExists = 1;
      rc = SQLITE_OK;
    }else if( rc==SQLITE_DONE ){
      rc = SQLITE_OK;
    }
  }
  sqlite3_finalize(pStmt);
  return rc;
}

static int conflictsResolveSealSuccessfulTopSavepoint(sqlite3 *db){
  if( doltliteVcTxnMode(db)==DOLTLITE_VC_TXN_AUTOCOMMIT_LIKE ){
    return doltliteVcSealActiveSavepoints(db);
  }
  return SQLITE_OK;
}

/* Resolving a view or trigger conflict installs one side's definition.
** *pzSide is that side's CREATE statement, or 0 if the side dropped it.
** *peType is 0 when the name is not a view or trigger on every side. */
static int conflictsSchemaObjectConflict(
  sqlite3 *db,
  const char *zName,
  int useOurs,
  int *peType,
  char **pzSide
){
  SchemaEntry *aBase = 0, *aOurs = 0, *aTheirs = 0;
  int nBase = 0, nOurs = 0, nTheirs = 0;
  int hasSides = 0;
  int rc;

  *peType = 0;
  *pzSide = 0;
  rc = schemaConflictsLoadSides(db, &hasSides, &aBase, &nBase,
                                &aOurs, &nOurs, &aTheirs, &nTheirs);
  if( rc==SQLITE_OK && hasSides ){
    SchemaEntry *pSide;
    *peType = schemaObjectConflictType(aBase, nBase, aOurs, nOurs,
                                       aTheirs, nTheirs, zName);
    if( *peType==CF_SCHEMA_OBJECT_TRIGGER ){
      pSide = useOurs ? findSchemaEntryByType(aOurs, nOurs, "trigger", zName)
                      : findSchemaEntryByType(aTheirs, nTheirs, "trigger", zName);
    }else{
      pSide = useOurs ? findSchemaEntry(aOurs, nOurs, zName)
                      : findSchemaEntry(aTheirs, nTheirs, zName);
    }
    if( *peType && pSide && pSide->zSql ){
      *pzSide = sqlite3_mprintf("%s", pSide->zSql);
      if( !*pzSide ) rc = SQLITE_NOMEM;
    }
  }
  freeSchemaEntries(aBase, nBase);
  freeSchemaEntries(aOurs, nOurs);
  freeSchemaEntries(aTheirs, nTheirs);
  return rc;
}

/* Every table that currently has a conflict, including a view or trigger.
** "." means this list and nothing else. */
static int conflictsNamesInConflict(
  sqlite3 *db,
  int *pnOut,
  char ***pazOut
){
  ConflictTableInfo *aAll = 0;
  int nAll = 0;
  char **azOut = 0;
  int nOut = 0;
  int i, rc;

  *pnOut = 0;
  *pazOut = 0;
  rc = loadAllConflicts(db, doltliteGetChunkStore(db), &aAll, &nAll);
  if( rc!=SQLITE_OK ) return rc;
  if( nAll==0 ){
    freeConflictTables(aAll, nAll);
    return SQLITE_OK;
  }
  azOut = sqlite3_malloc64(sizeof(char*)*(sqlite3_uint64)nAll);
  if( !azOut ){
    freeConflictTables(aAll, nAll);
    return SQLITE_NOMEM;
  }
  for(i=0; rc==SQLITE_OK && i<nAll; i++){
    if( !aAll[i].zName ) continue;
    azOut[nOut] = sqlite3_mprintf("%s", aAll[i].zName);
    if( !azOut[nOut++] ) rc = SQLITE_NOMEM;
  }
  freeConflictTables(aAll, nAll);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azOut, nOut);
    return rc;
  }
  *pnOut = nOut;
  *pazOut = azOut;
  return SQLITE_OK;
}

static int conflictsAppendUniqueName(
  char ***paz,
  int *pn,
  const char *zName
){
  int i;
  char **aNew;
  char *zCopy;
  if( !zName ) return SQLITE_OK;
  for(i=0; i<*pn; i++){
    if( sqlite3_stricmp((*paz)[i], zName)==0 ) return SQLITE_OK;
  }
  zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  aNew = sqlite3_realloc64(*paz, sizeof(char*)*(sqlite3_uint64)(*pn + 1));
  if( !aNew ){
    sqlite3_free(zCopy);
    return SQLITE_NOMEM;
  }
  *paz = aNew;
  (*paz)[(*pn)++] = zCopy;
  return SQLITE_OK;
}

static int conflictsLoadWorkVtabs(
  sqlite3 *db,
  SchemaEntry **paOut,
  int *pnOut
){
  sqlite3_stmt *pStmt = 0;
  SchemaEntry *a = 0;
  int n = 0;
  int rc;

  *paOut = 0;
  *pnOut = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT type, name, tbl_name, sql FROM main.sqlite_master "
      "WHERE type='table' AND rootpage=0 AND sql IS NOT NULL",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    const char *zType = (const char*)sqlite3_column_text(pStmt, 0);
    const char *zName = (const char*)sqlite3_column_text(pStmt, 1);
    const char *zTbl = (const char*)sqlite3_column_text(pStmt, 2);
    const char *zSql = (const char*)sqlite3_column_text(pStmt, 3);
    SchemaEntry probe;
    SchemaEntry *aNew;
    memset(&probe, 0, sizeof(probe));
    probe.zType = (char*)zType;
    probe.zName = (char*)zName;
    probe.zTblName = (char*)zTbl;
    probe.zSql = (char*)zSql;
    probe.iRootpage = 0;
    if( !doltliteSchemaEntryIsVtab(&probe) ) continue;
    aNew = sqlite3_realloc64(a, sizeof(SchemaEntry)*(sqlite3_uint64)(n + 1));
    if( !aNew ){ rc = SQLITE_NOMEM; break; }
    a = aNew;
    memset(&a[n], 0, sizeof(a[n]));
    a[n].zType = sqlite3_mprintf("%s", zType);
    a[n].zName = sqlite3_mprintf("%s", zName);
    a[n].zTblName = sqlite3_mprintf("%s", zTbl ? zTbl : zName);
    a[n].zSql = sqlite3_mprintf("%s", zSql);
    a[n].iRootpage = 0;
    n++;
    if( !a[n-1].zType || !a[n-1].zName || !a[n-1].zTblName || !a[n-1].zSql ){
      rc = SQLITE_NOMEM;
      break;
    }
  }
  sqlite3_finalize(pStmt);
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  else if( rc==SQLITE_ROW ) rc = SQLITE_ERROR;
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(a, n);
    return rc;
  }
  *paOut = a;
  *pnOut = n;
  return SQLITE_OK;
}

static const SchemaEntry *conflictsFindVtabEntry(
  const SchemaEntry *aWork, int nWork,
  const SchemaEntry *aTheir, int nTheir,
  const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<nWork; i++){
    if( doltliteSchemaEntryIsVtab(&aWork[i])
     && sqlite3_stricmp(aWork[i].zName, zName)==0 ){
      return &aWork[i];
    }
  }
  for(i=0; i<nTheir; i++){
    if( doltliteSchemaEntryIsVtab(&aTheir[i])
     && sqlite3_stricmp(aTheir[i].zName, zName)==0 ){
      return &aTheir[i];
    }
  }
  return 0;
}

static const SchemaEntry *conflictsFindShadowOwnerEntry(
  sqlite3 *db,
  const SchemaEntry *aWork, int nWork,
  const SchemaEntry *aTheir, int nTheir,
  const char *zShadow
){
  int i;
  if( !zShadow || !strchr(zShadow, '_') ) return 0;
  for(i=0; i<nWork; i++){
    if( doltliteVtabShadowNameMatch(db, &aWork[i], zShadow) ){
      return &aWork[i];
    }
  }
  for(i=0; i<nTheir; i++){
    if( doltliteVtabShadowNameMatch(db, &aTheir[i], zShadow) ){
      return &aTheir[i];
    }
  }
  return 0;
}

/* Dolt reports view and trigger conflicts under dolt_schemas, so that name
** stands for every one of them in the merge. A lone "." is every conflict.
** Naming a virtual table (or any of its shadow tables) expands atomically to
** every conflicted shadow table owned by that virtual table so sibling shadow
** tables cannot be resolved half-ours / half-theirs. */
static int conflictsExpandSchemasName(
  sqlite3 *db,
  int nIn, const char **azIn,
  int *pnOut, char ***pazOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ConflictTableInfo *aAll = 0;
  int nAll = 0;
  SchemaEntry *aWorkVtabs = 0;
  int nWorkVtabs = 0;
  SchemaEntry *aTheirSchema = 0;
  int nTheirSchema = 0;
  char **azOut = 0;
  int nOut = 0;
  int bExpandedSchemas = 0;
  int i, j, rc = SQLITE_OK;

  *pnOut = 0;
  *pazOut = 0;
  if( nIn==1 && azIn[0] && strcmp(azIn[0], ".")==0 ){
    return conflictsNamesInConflict(db, pnOut, pazOut);
  }
  rc = loadAllConflicts(db, cs, &aAll, &nAll);
  if( rc!=SQLITE_OK ) return rc;
  if( nAll>0 ){
    ProllyHash theirCat;
    rc = conflictsLoadWorkVtabs(db, &aWorkVtabs, &nWorkVtabs);
    if( rc==SQLITE_OK ){
      doltliteGetSessionConflictsTheirCatalog(db, &theirCat);
      if( !prollyHashIsEmpty(&theirCat) ){
        rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &theirCat,
                                   &aTheirSchema, &nTheirSchema);
      }
    }
  }
  for(i=0; rc==SQLITE_OK && i<nIn; i++){
    int nViews = 0;
    const SchemaEntry *pVtab = 0;
    if( sqlite3_stricmp(azIn[i], "dolt_schemas")==0 ){
      if( bExpandedSchemas ) continue;
      for(j=0; rc==SQLITE_OK && j<nAll; j++){
        int eType = 0;
        char *zTheirs = 0;
        if( aAll[j].nConflicts!=0 || !aAll[j].zName ) continue;
        rc = conflictsSchemaObjectConflict(db, aAll[j].zName, 0, &eType,
                                           &zTheirs);
        sqlite3_free(zTheirs);
        if( rc==SQLITE_OK && eType ){
          rc = conflictsAppendUniqueName(&azOut, &nOut, aAll[j].zName);
          nViews++;
        }
      }
      if( rc!=SQLITE_OK ) break;
      if( nViews>0 ){
        bExpandedSchemas = 1;
        continue;
      }
    }
    if( nAll>0 ){
      pVtab = conflictsFindVtabEntry(aWorkVtabs, nWorkVtabs,
                                     aTheirSchema, nTheirSchema, azIn[i]);
      if( !pVtab ){
        pVtab = conflictsFindShadowOwnerEntry(db, aWorkVtabs, nWorkVtabs,
                                              aTheirSchema, nTheirSchema,
                                              azIn[i]);
      }
    }
    if( pVtab ){
      int nMatched = 0;
      for(j=0; rc==SQLITE_OK && j<nAll; j++){
        if( !aAll[j].zName ) continue;
        if( sqlite3_stricmp(aAll[j].zName, pVtab->zName)==0
         || doltliteVtabShadowNameMatch(db, pVtab, aAll[j].zName) ){
          rc = conflictsAppendUniqueName(&azOut, &nOut, aAll[j].zName);
          nMatched++;
        }
      }
      if( rc!=SQLITE_OK ) break;
      if( nMatched>0 ) continue;
    }
    rc = conflictsAppendUniqueName(&azOut, &nOut, azIn[i]);
  }
  freeSchemaEntries(aWorkVtabs, nWorkVtabs);
  freeSchemaEntries(aTheirSchema, nTheirSchema);
  freeConflictTables(aAll, nAll);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azOut, nOut);
    return rc;
  }
  *pnOut = nOut;
  *pazOut = azOut;
  return SQLITE_OK;
}

static int conflictsVec1IsRebuildable(
  sqlite3 *db,
  const char *zOwner,
  int *pbRebuildable
){
  char *zBase = 0;
  char *zModel = 0;
  char *zSql = 0;
  sqlite3_stmt *pStmt = 0;
  int hasModel = 0;
  int hasNonBlob = 0;
  int rc = SQLITE_OK;

  *pbRebuildable = 0;
  zBase = sqlite3_mprintf("%s_base", zOwner);
  zModel = sqlite3_mprintf("%s_model", zOwner);
  if( !zBase || !zModel ){
    rc = SQLITE_NOMEM;
    goto vec1_done;
  }
  if( !sqlite3FindTable(db, zBase, "main")
   || !sqlite3FindTable(db, zModel, "main") ){
    goto vec1_done;
  }
  zSql = sqlite3_mprintf(
      "SELECT 1 FROM main.\"%w_model\" "
      "WHERE id=1 AND typeof(val)='blob' AND length(val)>0 LIMIT 1",
      zOwner);
  if( !zSql ){ rc = SQLITE_NOMEM; goto vec1_done; }
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  sqlite3_free(zSql);
  zSql = 0;
  if( rc!=SQLITE_OK ) goto vec1_done;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    hasModel = 1;
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
  }
  sqlite3_finalize(pStmt);
  pStmt = 0;
  if( rc!=SQLITE_OK || !hasModel ) goto vec1_done;

  zSql = sqlite3_mprintf(
      "SELECT 1 FROM main.\"%w_base\" "
      "WHERE typeof(vector)!='blob' LIMIT 1",
      zOwner);
  if( !zSql ){ rc = SQLITE_NOMEM; goto vec1_done; }
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  sqlite3_free(zSql);
  zSql = 0;
  if( rc!=SQLITE_OK ) goto vec1_done;
  rc = sqlite3_step(pStmt);
  if( rc==SQLITE_ROW ){
    hasNonBlob = 1;
    rc = SQLITE_OK;
  }else if( rc==SQLITE_DONE ){
    rc = SQLITE_OK;
  }
  sqlite3_finalize(pStmt);
  pStmt = 0;
  if( rc==SQLITE_OK && !hasNonBlob ){
    *pbRebuildable = 1;
  }

vec1_done:
  sqlite3_free(zSql);
  sqlite3_free(zBase);
  sqlite3_free(zModel);
  return rc;
}

static int conflictsVtabIsRebuildable(
  sqlite3 *db,
  const char *zOwner,
  int *pbRebuildable
){
  Table *pTab = sqlite3FindTable(db, zOwner, "main");
  const char *zModule;
  *pbRebuildable = 0;
  if( !pTab || !IsVirtual(pTab) || pTab->u.vtab.nArg<=0 ){
    return SQLITE_OK;
  }
  zModule = pTab->u.vtab.azArg[0];
  if( sqlite3_stricmp(zModule, "fts5")==0
   || sqlite3_stricmp(zModule, "fts4")==0
   || sqlite3_stricmp(zModule, "fts3")==0 ){
    *pbRebuildable = !doltliteFtsIsContentless(pTab);
    return SQLITE_OK;
  }
  if( sqlite3_stricmp(zModule, "vec1")==0 ){
    return conflictsVec1IsRebuildable(db, zOwner, pbRebuildable);
  }
  return SQLITE_OK;
}

/* Collect rebuildable virtual tables that had at least one shadow conflict
** resolved in this call and now have zero remaining shadow conflicts. */
static int conflictsCollectRebuildVtabs(
  sqlite3 *db,
  ChunkStore *cs,
  char **azTables,
  const u8 *aResolved,
  int nTables,
  char ***pazRebuild,
  int *pnRebuild
){
  SchemaEntry *aWorkVtabs = 0;
  int nWorkVtabs = 0;
  ConflictTableInfo *aRem = 0;
  int nRem = 0;
  char **azRebuild = 0;
  int nRebuild = 0;
  int anyResolved = 0;
  int i, j, k, rc = SQLITE_OK;

  *pazRebuild = 0;
  *pnRebuild = 0;
  for(i=0; i<nTables; i++){
    if( aResolved && aResolved[i] ){ anyResolved = 1; break; }
  }
  if( !anyResolved ) return SQLITE_OK;

  rc = conflictsLoadWorkVtabs(db, &aWorkVtabs, &nWorkVtabs);
  if( rc!=SQLITE_OK || nWorkVtabs==0 ){
    freeSchemaEntries(aWorkVtabs, nWorkVtabs);
    return rc;
  }
  rc = loadAllConflicts(db, cs, &aRem, &nRem);
  if( rc!=SQLITE_OK ){
    freeSchemaEntries(aWorkVtabs, nWorkVtabs);
    return rc;
  }

  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    if( !aResolved[i] || !azTables[i] ) continue;
    for(k=0; rc==SQLITE_OK && k<nWorkVtabs; k++){
      int bHasRem = 0;
      int bRebuildable = 0;
      if( !doltliteVtabShadowNameMatch(db, &aWorkVtabs[k], azTables[i]) ){
        continue;
      }
      for(j=0; j<nRem; j++){
        if( aRem[j].zName
         && (sqlite3_stricmp(aRem[j].zName, aWorkVtabs[k].zName)==0
          || doltliteVtabShadowNameMatch(db, &aWorkVtabs[k], aRem[j].zName)) ){
          bHasRem = 1;
          break;
        }
      }
      if( bHasRem ) break;
      rc = conflictsVtabIsRebuildable(db, aWorkVtabs[k].zName, &bRebuildable);
      if( rc==SQLITE_OK && bRebuildable ){
        rc = conflictsAppendUniqueName(&azRebuild, &nRebuild,
                                       aWorkVtabs[k].zName);
      }
      break;
    }
  }

  freeConflictTables(aRem, nRem);
  freeSchemaEntries(aWorkVtabs, nWorkVtabs);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(azRebuild, nRebuild);
    return rc;
  }
  *pazRebuild = azRebuild;
  *pnRebuild = nRebuild;
  return SQLITE_OK;
}

static int conflictsFindRenamedTheirTableSql(
  sqlite3 *db,
  const char *zTable,
  char **pzSql
){
  SchemaEntry *aBase = 0, *aOurs = 0, *aTheirs = 0;
  int nBase = 0, nOurs = 0, nTheirs = 0;
  int hasSides = 0, i, nCand = 0, rc;
  SchemaEntry *pOurT, *pMatch = 0;

  *pzSql = 0;
  rc = schemaConflictsLoadSides(db, &hasSides, &aBase, &nBase,
                                &aOurs, &nOurs, &aTheirs, &nTheirs);
  if( rc!=SQLITE_OK || !hasSides ) goto done;
  pOurT = schemaTableEntry(aOurs, nOurs, zTable);
  if( !pOurT || !pOurT->zSql || schemaTableEntry(aBase, nBase, zTable) ){
    goto done;
  }
  for(i=0; i<nBase; i++){
    SchemaEntry *pBaseT = &aBase[i];
    SchemaEntry *pTheirT;
    char *azProbe[2];
    if( !pBaseT->zType || strcmp(pBaseT->zType, "table")!=0
     || !pBaseT->zName || !pBaseT->zSql ){
      continue;
    }
    if( schemaTableEntry(aOurs, nOurs, pBaseT->zName) ) continue;
    pTheirT = schemaTableEntry(aTheirs, nTheirs, pBaseT->zName);
    if( !pTheirT || !pTheirT->zSql ) continue;
    azProbe[0] = pBaseT->zName;
    azProbe[1] = pOurT->zName;
    if( !mergeTextsEqualModuloRenames(pBaseT->zSql, pOurT->zSql, azProbe, 2) ){
      continue;
    }
    pMatch = pTheirT;
    nCand++;
  }
  if( nCand==1 && pMatch && pMatch->zSql ){
    *pzSql = sqlite3_mprintf("%s", pMatch->zSql);
    if( !*pzSql ) rc = SQLITE_NOMEM;
  }
done:
  freeSchemaEntries(aBase, nBase);
  freeSchemaEntries(aOurs, nOurs);
  freeSchemaEntries(aTheirs, nTheirs);
  return rc;
}

static int conflictsTheirColumnsDiffer(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTable,
  int *pbDiffer
){
  ProllyHash theirCat;
  SchemaEntry entry;
  ParsedColumn *aCols = 0;
  char *zFallbackSql = 0;
  const char *zSql = 0;
  int nCols = 0, found = 0, i, rc;
  Table *pTab;

  *pbDiffer = 0;
  doltliteGetSessionConflictsTheirCatalog(db, &theirCat);
  if( prollyHashIsEmpty(&theirCat) ) return SQLITE_OK;
  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab ) return SQLITE_OK;
  memset(&entry, 0, sizeof(entry));
  rc = loadSchemaEntryFromCatalog(db, cs, doltliteGetCache(db), &theirCat,
                                  pTab->zName, &entry, &found);
  if( rc==SQLITE_OK && !found ){
    rc = conflictsFindRenamedTheirTableSql(db, pTab->zName, &zFallbackSql);
  }
  zSql = (found && entry.zSql) ? entry.zSql : zFallbackSql;
  if( rc==SQLITE_OK && zSql ){
    rc = parseColumns(zSql, &aCols, &nCols);
    if( rc==SQLITE_OK ){
      if( nCols!=pTab->nCol ){
        *pbDiffer = 1;
      }else{
        for(i=0; i<nCols; i++){
          if( sqlite3StrICmp(aCols[i].zName, pTab->aCol[i].zCnName)!=0 ){
            *pbDiffer = 1;
            break;
          }
        }
      }
    }
    freeColumns(aCols, nCols);
  }
  sqlite3_free(zFallbackSql);
  clearSchemaEntry(&entry);
  return rc;
}

typedef struct ConflictsFkCount ConflictsFkCount;
struct ConflictsFkCount {
  char *zKey;
  i64 n;
};

static void conflictsFreeFkCounts(ConflictsFkCount *a, int n){
  int i;
  for(i=0; i<n; i++) sqlite3_free(a[i].zKey);
  sqlite3_free(a);
}

static int conflictsAppendCheckTable(
  char ***paz, int *pn, const char *zName
){
  int i;
  char **aNew;
  char *zCopy;
  if( !zName ) return SQLITE_OK;
  for(i=0; i<*pn; i++){
    if( sqlite3_stricmp((*paz)[i], zName)==0 ) return SQLITE_OK;
  }
  zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  aNew = sqlite3_realloc64(*paz, sizeof(char*)*(u64)(*pn + 1));
  if( !aNew ){
    sqlite3_free(zCopy);
    return SQLITE_NOMEM;
  }
  *paz = aNew;
  (*paz)[(*pn)++] = zCopy;
  return SQLITE_OK;
}

static int conflictsAddFkCount(
  ConflictsFkCount **pa,
  int *pn,
  char *zKey,
  i64 delta
){
  ConflictsFkCount *aNew;
  int j;
  if( !zKey ) return SQLITE_NOMEM;
  for(j=0; j<*pn; j++){
    if( strcmp((*pa)[j].zKey, zKey)==0 ){
      (*pa)[j].n += delta;
      sqlite3_free(zKey);
      return SQLITE_OK;
    }
  }
  aNew = sqlite3_realloc64(*pa, sizeof(**pa)*(u64)(*pn + 1));
  if( !aNew ){
    sqlite3_free(zKey);
    return SQLITE_NOMEM;
  }
  *pa = aNew;
  (*pa)[*pn].zKey = zKey;
  (*pa)[*pn].n = delta;
  (*pn)++;
  return SQLITE_OK;
}

static Index *conflictsFindFkParentIndex(
  Table *pParent,
  const int *aiParCol,
  int nCol
){
  Index *pIdx;
  int j, k;
  for(pIdx = pParent->pIndex; pIdx; pIdx = pIdx->pNext){
    if( !IsUniqueIndex(pIdx) || pIdx->nKeyCol!=nCol ) continue;
    for(j=0; j<nCol; j++){
      for(k=0; k<nCol; k++){
        if( pIdx->aiColumn[k]==aiParCol[j] ) break;
      }
      if( k>=nCol ) break;
    }
    if( j>=nCol ) return pIdx;
  }
  return 0;
}

/* PRAGMA foreign_key_check reports NULL for rowid on WITHOUT ROWID tables, so
** enumerate offending primary-key tuples directly to distinguish rows. */
static int conflictsCollectWithoutRowidFkViolations(
  sqlite3 *db,
  Table *pChild,
  i64 fkid,
  ConflictsFkCount **pa,
  int *pn,
  int *pnFound
){
  FKey *pFk;
  Index *pPk;
  Table *pParent = 0;
  Index *pParIdx = 0;
  int *aiParCol = 0;
  sqlite3_str *pStr = 0;
  char *zSql = 0;
  sqlite3_stmt *pStmt = 0;
  i64 idx;
  int j, rc = SQLITE_OK;

  *pnFound = 0;
  for(idx=0, pFk=pChild->u.tab.pFKey; pFk && idx<fkid; idx++, pFk=pFk->pNextFrom){}
  if( !pFk || pFk->nCol<=0 ) return SQLITE_OK;
  pPk = sqlite3PrimaryKeyIndex(pChild);
  if( !pPk || pPk->nKeyCol<=0 ) return SQLITE_OK;

  pStr = sqlite3_str_new(0);
  if( !pStr ) return SQLITE_NOMEM;
  sqlite3_str_appendall(pStr, "SELECT ");
  for(j=0; j<pPk->nKeyCol; j++){
    int iCol = pPk->aiColumn[j];
    if( iCol<0 || iCol>=pChild->nCol ) goto wr_done;
    sqlite3_str_appendf(pStr, "%squote(c.\"%w\")",
                        j ? ", " : "", pChild->aCol[iCol].zCnName);
  }
  sqlite3_str_appendf(pStr, " FROM main.\"%w\" AS c WHERE ", pChild->zName);
  for(j=0; j<pFk->nCol; j++){
    int iFrom = pFk->aCol[j].iFrom;
    if( iFrom<0 || iFrom>=pChild->nCol ) goto wr_done;
    sqlite3_str_appendf(pStr, "%sc.\"%w\" IS NOT NULL",
                        j ? " AND " : "", pChild->aCol[iFrom].zCnName);
  }
  pParent = doltliteFkParentTable(db, pFk->zTo, "main");
  if( pParent && IsOrdinaryTable(pParent) ){
    int iParDb = sqlite3SchemaToIndex(db, pParent->pSchema);
    const char *zParDb = (iParDb>=0 && iParDb<db->nDb && db->aDb[iParDb].zDbSName)
                         ? db->aDb[iParDb].zDbSName : "main";
    Index *pParPk = sqlite3PrimaryKeyIndex(pParent);
    aiParCol = sqlite3_malloc64(sizeof(int)*(u64)pFk->nCol);
    if( !aiParCol ){ rc = SQLITE_NOMEM; goto wr_done; }
    for(j=0; j<pFk->nCol; j++){
      int iPar = -1;
      if( pFk->aCol[j].zCol ){
        int m;
        for(m=0; m<pParent->nCol; m++){
          if( sqlite3_stricmp(pParent->aCol[m].zCnName, pFk->aCol[j].zCol)==0 ){
            iPar = m;
            break;
          }
        }
      }else if( pParent->iPKey>=0 && pFk->nCol==1 ){
        iPar = pParent->iPKey;
      }else if( pParPk && j<pParPk->nKeyCol ){
        iPar = pParPk->aiColumn[j];
      }
      if( iPar<0 || iPar>=pParent->nCol ) goto wr_done;
      aiParCol[j] = iPar;
    }
    pParIdx = conflictsFindFkParentIndex(pParent, aiParCol, pFk->nCol);
    sqlite3_str_appendf(pStr,
        " AND NOT EXISTS (SELECT 1 FROM \"%w\".\"%w\" AS p WHERE ",
        zParDb, pParent->zName);
    for(j=0; j<pFk->nCol; j++){
      int iFrom = pFk->aCol[j].iFrom;
      const char *zColl = 0;
      if( pParIdx ){
        int k;
        for(k=0; k<pParIdx->nKeyCol; k++){
          if( pParIdx->aiColumn[k]==aiParCol[j] ){
            zColl = pParIdx->azColl[k];
            break;
          }
        }
      }
      if( zColl && sqlite3_stricmp(zColl, "BINARY")!=0 ){
        sqlite3_str_appendf(pStr, "%sp.\"%w\" COLLATE \"%w\" = c.\"%w\"",
                            j ? " AND " : "",
                            pParent->aCol[aiParCol[j]].zCnName,
                            zColl,
                            pChild->aCol[iFrom].zCnName);
      }else{
        sqlite3_str_appendf(pStr, "%sp.\"%w\" = c.\"%w\"",
                            j ? " AND " : "",
                            pParent->aCol[aiParCol[j]].zCnName,
                            pChild->aCol[iFrom].zCnName);
      }
    }
    sqlite3_str_appendall(pStr, ")");
  }
  rc = sqlite3_str_errcode(pStr);
  zSql = sqlite3_str_finish(pStr);
  pStr = 0;
  if( rc!=SQLITE_OK || !zSql ){
    if( rc==SQLITE_OK ) rc = SQLITE_NOMEM;
    goto wr_done;
  }
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) goto wr_done;
  while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
    sqlite3_str *pKey = sqlite3_str_new(0);
    char *zKey;
    if( !pKey ){ rc = SQLITE_NOMEM; break; }
    sqlite3_str_appendf(pKey, "%s\x1fk", pChild->zName);
    for(j=0; j<pPk->nKeyCol; j++){
      const char *zVal = (const char*)sqlite3_column_text(pStmt, j);
      int nVal = sqlite3_column_bytes(pStmt, j);
      sqlite3_str_appendf(pKey, "%d:%.*s,", nVal, nVal, zVal ? zVal : "");
    }
    sqlite3_str_appendf(pKey, "\x1f%s\x1f%lld",
                        pFk->zTo ? pFk->zTo : "", fkid);
    rc = sqlite3_str_errcode(pKey);
    zKey = sqlite3_str_finish(pKey);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zKey);
      break;
    }
    rc = conflictsAddFkCount(pa, pn, zKey, 1);
    if( rc!=SQLITE_OK ) break;
    (*pnFound)++;
  }
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  else if( rc==SQLITE_ROW ) rc = SQLITE_ERROR;
wr_done:
  sqlite3_finalize(pStmt);
  sqlite3_free(zSql);
  if( pStr ) sqlite3_free(sqlite3_str_finish(pStr));
  sqlite3_free(aiParCol);
  return rc;
}

typedef struct ConflictsNullFk ConflictsNullFk;
struct ConflictsNullFk {
  i64 fkid;
  char *zParent;
  i64 n;
};

static int conflictsCountFkViolations(
  sqlite3 *db,
  const char *zTable,
  ConflictsFkCount **paOut,
  int *pnOut
){
  ConflictsFkCount *a = 0;
  char **azTables = 0;
  Table *pTab;
  FKey *pFk;
  int n = 0, nTables = 0, i, rc = SQLITE_OK;

  *paOut = 0;
  *pnOut = 0;
  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab || !IsOrdinaryTable(pTab)
   || (!pTab->u.tab.pFKey && !sqlite3FkReferences(pTab)) ){
    return SQLITE_OK;
  }
  if( pTab->u.tab.pFKey ){
    rc = conflictsAppendCheckTable(&azTables, &nTables, pTab->zName);
  }
  for(pFk = sqlite3FkReferences(pTab); rc==SQLITE_OK && pFk; pFk = pFk->pNextTo){
    if( pFk->pFrom && IsOrdinaryTable(pFk->pFrom) ){
      rc = conflictsAppendCheckTable(&azTables, &nTables, pFk->pFrom->zName);
    }
  }
  for(i=0; rc==SQLITE_OK && i<nTables; i++){
    sqlite3_stmt *pStmt = 0;
    ConflictsNullFk *aNullFk = 0;
    int nNullFk = 0, m;
    char *zPragma = sqlite3_mprintf(
        "PRAGMA main.foreign_key_check(\"%w\")", azTables[i]);
    if( !zPragma ){ rc = SQLITE_NOMEM; break; }
    rc = sqlite3_prepare_v2(db, zPragma, -1, &pStmt, 0);
    sqlite3_free(zPragma);
    if( rc!=SQLITE_OK ) break;
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zT = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zP = (const char*)sqlite3_column_text(pStmt, 2);
      i64 fkid = sqlite3_column_int64(pStmt, 3);
      if( sqlite3_column_type(pStmt, 1)!=SQLITE_NULL ){
        i64 rowid = sqlite3_column_int64(pStmt, 1);
        char *zKey = sqlite3_mprintf("%s\x1fr%lld\x1f%s\x1f%lld",
                                     zT ? zT : "", rowid, zP ? zP : "", fkid);
        rc = conflictsAddFkCount(&a, &n, zKey, 1);
        if( rc!=SQLITE_OK ) break;
      }else{
        int found = 0;
        for(m=0; m<nNullFk; m++){
          if( aNullFk[m].fkid==fkid ){
            aNullFk[m].n++;
            found = 1;
            break;
          }
        }
        if( !found ){
          ConflictsNullFk *aNew = sqlite3_realloc64(
              aNullFk, sizeof(*aNew)*(u64)(nNullFk + 1));
          char *zPCopy = aNew ? sqlite3_mprintf("%s", zP ? zP : "") : 0;
          if( !aNew || !zPCopy ){
            sqlite3_free(zPCopy);
            if( aNew ) aNullFk = aNew;
            rc = SQLITE_NOMEM;
            break;
          }
          aNullFk = aNew;
          aNullFk[nNullFk].fkid = fkid;
          aNullFk[nNullFk].zParent = zPCopy;
          aNullFk[nNullFk].n = 1;
          nNullFk++;
        }
      }
    }
    sqlite3_finalize(pStmt);
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
    else if( rc==SQLITE_ROW ) rc = SQLITE_ERROR;
    if( rc==SQLITE_OK && nNullFk>0 ){
      Table *pChild = sqlite3FindTable(db, azTables[i], "main");
      for(m=0; rc==SQLITE_OK && m<nNullFk; m++){
        int nFound = 0;
        if( pChild && IsOrdinaryTable(pChild) ){
          rc = conflictsCollectWithoutRowidFkViolations(
              db, pChild, aNullFk[m].fkid, &a, &n, &nFound);
        }
        if( rc==SQLITE_OK && nFound==0 ){
          char *zKey = sqlite3_mprintf("%s\x1fn\x1f%s\x1f%lld",
                                       azTables[i], aNullFk[m].zParent,
                                       aNullFk[m].fkid);
          rc = conflictsAddFkCount(&a, &n, zKey, aNullFk[m].n);
        }
      }
    }
    for(m=0; m<nNullFk; m++) sqlite3_free(aNullFk[m].zParent);
    sqlite3_free(aNullFk);
  }
  for(i=0; i<nTables; i++) sqlite3_free(azTables[i]);
  sqlite3_free(azTables);
  if( rc!=SQLITE_OK ){
    conflictsFreeFkCounts(a, n);
    return rc;
  }
  *paOut = a;
  *pnOut = n;
  return SQLITE_OK;
}

static int conflictsFkViolationsAdded(
  ConflictsFkCount *aBefore, int nBefore,
  ConflictsFkCount *aAfter, int nAfter
){
  int i, j;
  for(i=0; i<nAfter; i++){
    i64 nPrior = 0;
    for(j=0; j<nBefore; j++){
      if( strcmp(aAfter[i].zKey, aBefore[j].zKey)==0 ){
        nPrior = aBefore[j].n;
        break;
      }
    }
    if( aAfter[i].n>nPrior ) return 1;
  }
  return 0;
}

static int conflictsNextTok(const char **pp, int *pType){
  int n;
  while( (n = (int)sqlite3GetToken((const u8*)*pp, pType))>0
      && (*pType==TK_SPACE || *pType==TK_COMMENT) ){
    *pp += n;
  }
  return n;
}

/* Stored trigger and view DDL omits the schema qualifier. Without main., a
** TEMP table with the same name as a trigger's target causes SQLite to bind
** the trigger into temp.sqlite_temp_master instead of main. */
static char *conflictsQualifySchemaObjectMain(const char *zSql, u8 eObject){
  const char *p = zSql, *q;
  int tt = 0, n = conflictsNextTok(&p, &tt);
  int wantTok = eObject==CF_SCHEMA_OBJECT_VIEW ? TK_VIEW : TK_TRIGGER;
  if( tt!=TK_CREATE ) return sqlite3_mprintf("%s", zSql);
  p += n; n = conflictsNextTok(&p, &tt);
  if( tt==TK_TEMP ){
    return sqlite3_mprintf("%s", zSql);
  }
  if( tt!=wantTok ) return sqlite3_mprintf("%s", zSql);
  p += n; n = conflictsNextTok(&p, &tt);
  if( tt==TK_IF ){
    p += n; n = conflictsNextTok(&p, &tt);
    if( tt!=TK_NOT ) return sqlite3_mprintf("%s", zSql);
    p += n; n = conflictsNextTok(&p, &tt);
    if( tt!=TK_EXISTS ) return sqlite3_mprintf("%s", zSql);
    p += n; n = conflictsNextTok(&p, &tt);
  }
  if( n<=0 ) return sqlite3_mprintf("%s", zSql);
  q = p + n;
  if( conflictsNextTok(&q, &tt)>0 && tt==TK_DOT ){
    return sqlite3_mprintf("%s", zSql);
  }
  return sqlite3_mprintf("%.*smain.%s", (int)(p - zSql), zSql, p);
}

static int conflictsSaveViewTriggers(
  sqlite3 *db,
  const char *zView,
  char **azTables,
  const u8 *aObject,
  int nTables,
  char ***pazTrigs,
  int *pnTrigs
){
  sqlite3_stmt *pStmt = 0;
  char **az = 0;
  int n = 0;
  int rc;

  *pazTrigs = 0;
  *pnTrigs = 0;
  rc = sqlite3_prepare_v2(db,
      "SELECT name, sql FROM main.sqlite_master "
      "WHERE type='trigger' AND tbl_name=?1 COLLATE NOCASE AND sql IS NOT NULL",
      -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = sqlite3_bind_text(pStmt, 1, zView, -1, SQLITE_STATIC);
  if( rc==SQLITE_OK ){
    int stepRc;
    while( (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zName = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zSql = (const char*)sqlite3_column_text(pStmt, 1);
      int k, skip = 0;
      if( !zName || !zSql ) continue;
      for(k=0; k<nTables; k++){
        if( aObject[k]==CF_SCHEMA_OBJECT_TRIGGER && azTables[k]
         && sqlite3_stricmp(azTables[k], zName)==0 ){
          skip = 1;
          break;
        }
      }
      if( skip ) continue;
      {
        char *zCopy = sqlite3_mprintf("%s", zSql);
        char **aNew;
        if( !zCopy ){ rc = SQLITE_NOMEM; break; }
        aNew = sqlite3_realloc64(az, sizeof(char*)*(sqlite3_uint64)(n + 1));
        if( !aNew ){
          sqlite3_free(zCopy);
          rc = SQLITE_NOMEM;
          break;
        }
        az = aNew;
        az[n++] = zCopy;
      }
    }
    if( rc==SQLITE_OK && stepRc!=SQLITE_DONE ) rc = stepRc;
  }
  {
    int finRc = sqlite3_finalize(pStmt);
    if( rc==SQLITE_OK ) rc = finRc;
  }
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(az, n);
    return rc;
  }
  *pazTrigs = az;
  *pnTrigs = n;
  return SQLITE_OK;
}

static int conflictsTableNeedsRowConstraintCheck(sqlite3 *db, const char *zTable){
  Table *pTab = sqlite3FindTable(db, zTable, "main");
  Index *pIdx;
  int i;
  if( !pTab || !IsOrdinaryTable(pTab) ) return 0;
  if( pTab->pCheck || (pTab->tabFlags & TF_Strict)!=0 ) return 1;
  for(i=0; i<pTab->nCol; i++){
    if( pTab->aCol[i].notNull ) return 1;
  }
  for(pIdx=pTab->pIndex; pIdx; pIdx=pIdx->pNext){
    if( IsUniqueIndex(pIdx) && (HasRowid(pTab) || !IsPrimaryKeyIndex(pIdx)) ){
      return 1;
    }
  }
  return 0;
}

static int conflictsDetectRowConstraintViolations(
  sqlite3 *db,
  const ProllyHash *pPreCat,
  const char **azApplied,
  int nApplied,
  char **pzErr
){
  int nUnique = 0, nCheck = 0, nNotNull = 0, nStrict = 0;
  int bOwnBatch = 0;
  int rc;

  if( nApplied<=0 ) return SQLITE_OK;
  bOwnBatch = !doltliteConstraintViolationBatchActive(db);
  rc = bOwnBatch ? doltliteConstraintViolationBatchBegin(db) : SQLITE_OK;
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeUniqueViolations(
        db, pPreCat, pzErr, &nUnique, azApplied, nApplied);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeCheckViolations(
        db, pPreCat, pzErr, &nCheck, azApplied, nApplied);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeNotNullViolations(
        db, pPreCat, pzErr, &nNotNull, azApplied, nApplied);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDetectMergeStrictViolations(
        db, pPreCat, pzErr, &nStrict, azApplied, nApplied);
  }
  if( bOwnBatch ){
    int erc = doltliteConstraintViolationBatchEnd(db, rc==SQLITE_OK);
    if( rc==SQLITE_OK ) rc = erc;
  }
  if( rc==SQLITE_OK && (nUnique + nCheck + nNotNull + nStrict)>0 ){
    rc = doltliteRefreshConstraintViolationTables(db);
  }
  return rc;
}

static void conflictsResolveParsedFunc(
  sqlite3_context *ctx,
  int useOurs,
  int nArg,
  const char **azArg
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  ChunkStore *cs = doltliteGetChunkStore(db);
  ConflictTableInfo table;
  int found = 0;
  int needsSeal = 0;
  int i, j, pass, rc;
  int nTables = 0;
  char **azTables = 0;
  u8 *aObject = 0;
  char **azSideView = 0;
  ConflictsFkCount **aaFkBefore = 0;
  int *anFkBefore = 0;
  u8 *aHasConflict = 0;
  u8 *aApplied = 0;
  u8 *aResolved = 0;
  char **azRebuild = 0;
  int nRebuild = 0;
  char *zOwnedError = 0;
  ProllyHash preResolveCat;
  int bNeedRowCvCheck = 0;

  int bBegan = 0;
  int bSp = 0;
  const char *zError = 0;

  memset(&preResolveCat, 0, sizeof(preResolveCat));
  if(!cs){ sqlite3_result_error(ctx,"no database",-1); return; }

  rc = conflictsExpandSchemasName(db, nArg, azArg, &nTables, &azTables);
  if( rc==SQLITE_OK && nTables>0 ){
    aObject = sqlite3_malloc(nTables);
    azSideView = sqlite3_malloc64(sizeof(char*)*(sqlite3_uint64)nTables);
    aResolved = sqlite3_malloc(nTables);
    if( aObject ) memset(aObject, 0, (size_t)nTables);
    if( azSideView ) memset(azSideView, 0, sizeof(char*)*(sqlite3_uint64)nTables);
    if( aResolved ) memset(aResolved, 0, (size_t)nTables);
    if( !aObject || !azSideView || !aResolved ) rc = SQLITE_NOMEM;
    if( rc==SQLITE_OK && !useOurs ){
      aaFkBefore = sqlite3_malloc64(sizeof(ConflictsFkCount*)*(sqlite3_uint64)nTables);
      anFkBefore = sqlite3_malloc64(sizeof(int)*(sqlite3_uint64)nTables);
      aHasConflict = sqlite3_malloc(nTables);
      aApplied = sqlite3_malloc(nTables);
      if( aaFkBefore ) memset(aaFkBefore, 0, sizeof(ConflictsFkCount*)*(sqlite3_uint64)nTables);
      if( anFkBefore ) memset(anFkBefore, 0, sizeof(int)*(sqlite3_uint64)nTables);
      if( aHasConflict ) memset(aHasConflict, 0, (size_t)nTables);
      if( aApplied ) memset(aApplied, 0, (size_t)nTables);
      if( !aaFkBefore || !anFkBefore || !aHasConflict || !aApplied ){
        rc = SQLITE_NOMEM;
      }
    }
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    goto resolve_free;
  }

  for(i=0; i<nTables; i++){
    int tableExists = 0;
    rc = loadConflictTable(db, cs, azTables[i], &table, &found);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      goto resolve_free;
    }
    if( found && table.nConflicts==0 ){
      int eType = 0;
      freeConflictTable(&table);
      rc = conflictsSchemaObjectConflict(db, azTables[i], useOurs, &eType,
                                         &azSideView[i]);
      if( rc!=SQLITE_OK ){
        sqlite3_result_error_code(ctx, rc);
        goto resolve_free;
      }
      if( eType ){
        aObject[i] = (u8)eType;
        continue;
      }
      sqlite3_result_error(ctx,
        "Unable to automatically resolve schema conflicts since data changes "
        "may not have been fully merged yet. Abort this merge, align the "
        "schemas on one side, then rerun the merge.", -1);
      goto resolve_free;
    }
    freeConflictTable(&table);
    rc = conflictsResolveTableExists(db, azTables[i], &tableExists);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      goto resolve_free;
    }
    if( !tableExists ){
      sqlite3_result_error(ctx, "table not found", -1);
      goto resolve_free;
    }
    if( found && !useOurs ){
      int bDiffer = 0;
      aHasConflict[i] = 1;
      rc = conflictsTheirColumnsDiffer(db, cs, azTables[i], &bDiffer);
      if( rc!=SQLITE_OK ){
        sqlite3_result_error_code(ctx, rc);
        goto resolve_free;
      }
      if( bDiffer ){
        sqlite3_result_error(ctx,
          "the conflict schema's columns are not equal to the current "
          "schema's columns, please resolve manually", -1);
        goto resolve_free;
      }
    }
  }

  db->nVcInterruptMask++;
  if( db->autoCommit ){
    rc = sqlite3_exec(db, "BEGIN", 0, 0, 0);
    bBegan = rc==SQLITE_OK;
  }else{
    rc = sqlite3_exec(db, "SAVEPOINT doltlite_conflicts_resolve", 0, 0, 0);
    bSp = rc==SQLITE_OK;
  }
  db->nVcInterruptMask--;
  if( rc!=SQLITE_OK ){
    sqlite3_result_error(ctx, sqlite3_errstr(rc), -1);
    sqlite3_result_error_code(ctx, rc);
    goto resolve_free;
  }

  if( !useOurs ){
    for(i=0; i<nTables; i++){
      if( !aHasConflict[i] ) continue;
      rc = conflictsCountFkViolations(db, azTables[i],
                                      &aaFkBefore[i], &anFkBefore[i]);
      if( rc!=SQLITE_OK ) goto resolve_error;
      if( !bNeedRowCvCheck
       && conflictsTableNeedsRowConstraintCheck(db, azTables[i]) ){
        bNeedRowCvCheck = 1;
      }
    }
    if( bNeedRowCvCheck ){
      rc = doltliteFlushCatalogToHash(db, &preResolveCat);
      if( rc!=SQLITE_OK ) goto resolve_error;
    }
  }

  for(pass=0; pass<2; pass++)
  for(i=0; i<nTables; i++){
    int isTrig = aObject[i]==CF_SCHEMA_OBJECT_TRIGGER;
    if( pass==0 && isTrig ) continue;
    if( pass==1 && !isTrig ) continue;
    if( aObject[i] ){
      char **azKeepTrigs = 0;
      int nKeepTrigs = 0;
      int k;
      if( aObject[i]==CF_SCHEMA_OBJECT_VIEW && azSideView[i] ){
        rc = conflictsSaveViewTriggers(db, azTables[i], azTables, aObject,
                                       nTables, &azKeepTrigs, &nKeepTrigs);
        if( rc!=SQLITE_OK ){
          zError = "failed to apply the chosen schema definition";
          goto resolve_error;
        }
      }
      {
        char *zDrop = sqlite3_mprintf("DROP %s IF EXISTS main.\"%w\"",
            aObject[i]==CF_SCHEMA_OBJECT_VIEW ? "VIEW" : "TRIGGER", azTables[i]);
        rc = zDrop ? sqlite3_exec(db, zDrop, 0, 0, 0) : SQLITE_NOMEM;
        sqlite3_free(zDrop);
      }
      if( rc==SQLITE_OK && azSideView[i] ){
        char *zCreate = conflictsQualifySchemaObjectMain(
            azSideView[i], aObject[i]);
        rc = zCreate ? doltliteExecStoredSql(db, zCreate) : SQLITE_NOMEM;
        sqlite3_free(zCreate);
      }
      for(k=0; rc==SQLITE_OK && k<nKeepTrigs; k++){
        char *zCreate = conflictsQualifySchemaObjectMain(
            azKeepTrigs[k], CF_SCHEMA_OBJECT_TRIGGER);
        rc = zCreate ? doltliteExecStoredSql(db, zCreate) : SQLITE_NOMEM;
        sqlite3_free(zCreate);
      }
      doltliteFreeStringArray(azKeepTrigs, nKeepTrigs);
      if( rc!=SQLITE_OK ){
        zError = "failed to apply the chosen schema definition";
        goto resolve_error;
      }
      rc = removeConflictTableFromCatalog(db, cs, azTables[i], &found);
      if( rc!=SQLITE_OK ) goto resolve_error;
      if( !found ) needsSeal = 1;
      continue;
    }
    if( useOurs ){
      rc = removeConflictTableFromCatalog(db, cs, azTables[i], &found);
      if( rc!=SQLITE_OK ) goto resolve_error;
      if( found ) aResolved[i] = 1;
    }else{
      rc = loadConflictTable(db, cs, azTables[i], &table, &found);
      if( rc!=SQLITE_OK ) goto resolve_error;
      if( found ){
        {
          static const u8 zEmptyVal = 0;
          Table *pTab = sqlite3FindTable(db, azTables[i], "main");
          int bIntKey = pTab ? (HasRowid(pTab)!=0) : 1;
          DoltliteRawRow *aRow = sqlite3_malloc64(
              sizeof(DoltliteRawRow)*(u64)(table.nConflicts+1));
          rc = aRow ? SQLITE_OK : SQLITE_NOMEM;
          for(j=0; rc==SQLITE_OK && j<table.nConflicts; j++){
            DoltliteConflictRow *cr = &table.aRows[j];
            aRow[j].pKey = cr->pKey;
            aRow[j].nKey = cr->nKey;
            aRow[j].intKey = cr->intKey;
            if( cr->pTheirVal && cr->nTheirVal>0 && pTab ){
              int nCanon = cr->nTheirVal;
              rc = doltliteCanonicalRowValue(
                  pTab, bIntKey, &cr->pTheirVal, &nCanon);
              cr->nTheirVal = nCanon;
              aRow[j].pVal = cr->pTheirVal ? cr->pTheirVal : &zEmptyVal;
              aRow[j].nVal = cr->nTheirVal;
            }else{
              aRow[j].pVal = cr->pTheirVal;
              aRow[j].nVal = cr->nTheirVal;
            }
          }
          if( rc==SQLITE_OK ){
            rc = doltliteApplyRawRowMutations(db, azTables[i],
                                              aRow, table.nConflicts, 0, 0);
          }
          sqlite3_free(aRow);
          if( rc!=SQLITE_OK ){
            freeConflictTable(&table);
            zError = "failed to apply theirs value";
            goto resolve_error;
          }
        }
        freeConflictTable(&table);
        aApplied[i] = 1;
        aResolved[i] = 1;
        rc = removeConflictTableFromCatalog(db, cs, azTables[i], &found);
        if( rc!=SQLITE_OK ) goto resolve_error;
      }else{
        freeConflictTable(&table);
      }
    }
    if( !found ) needsSeal = 1;
  }
  if( !useOurs ){
    for(i=0; i<nTables; i++){
      ConflictsFkCount *aFkAfter = 0;
      int nFkAfter = 0, bFkAdded;
      if( !aApplied[i] ) continue;
      rc = conflictsCountFkViolations(db, azTables[i], &aFkAfter, &nFkAfter);
      bFkAdded = rc==SQLITE_OK && conflictsFkViolationsAdded(
          aaFkBefore[i], anFkBefore[i], aFkAfter, nFkAfter);
      conflictsFreeFkCounts(aFkAfter, nFkAfter);
      if( rc!=SQLITE_OK ) goto resolve_error;
      if( bFkAdded ){
        zOwnedError = sqlite3_mprintf("resolving conflicts for table %s "
                                      "created foreign key violations",
                                      azTables[i]);
        rc = zOwnedError ? SQLITE_CONSTRAINT_FOREIGNKEY : SQLITE_NOMEM;
        zError = zOwnedError;
        goto resolve_error;
      }
    }
    if( bNeedRowCvCheck ){
      const char **azCheck = sqlite3_malloc64(
          sizeof(const char*)*(sqlite3_uint64)(nTables + 1));
      int nCheck = 0;
      if( !azCheck ){
        rc = SQLITE_NOMEM;
        goto resolve_error;
      }
      for(i=0; i<nTables; i++){
        if( aApplied[i]
         && conflictsTableNeedsRowConstraintCheck(db, azTables[i]) ){
          azCheck[nCheck++] = azTables[i];
        }
      }
      if( nCheck>0 ){
        rc = conflictsDetectRowConstraintViolations(
            db, &preResolveCat, azCheck, nCheck, &zOwnedError);
      }
      sqlite3_free((void*)azCheck);
      if( rc!=SQLITE_OK ){
        zError = zOwnedError;
        goto resolve_error;
      }
    }
  }
  rc = conflictsCollectRebuildVtabs(db, cs, azTables, aResolved, nTables,
                                    &azRebuild, &nRebuild);
  if( rc!=SQLITE_OK ) goto resolve_error;
  if( nRebuild>0 ){
    rc = doltliteRebuildVirtualTables(db, azRebuild, nRebuild);
    if( rc==SQLITE_OK ) rc = sqlite3VtabSync(db, ctx->pVdbe);
    if( rc!=SQLITE_OK ){
      zError = "failed to rebuild virtual table";
      goto resolve_error;
    }
  }
  if( AtomicLoad(&db->u1.isInterrupted)
   && !doltliteVcInterruptDeferred(db, 0) ){
    rc = SQLITE_INTERRUPT;
    goto resolve_error;
  }
  db->nVcInterruptMask++;
  if( bBegan ){
    rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }else if( bSp ){
    rc = sqlite3_exec(db, "RELEASE doltlite_conflicts_resolve", 0, 0, 0);
  }
  db->nVcInterruptMask--;
  if( rc!=SQLITE_OK ) goto resolve_error;
  if( needsSeal && !bBegan ){
    db->nVcInterruptMask++;
    rc = conflictsResolveSealSuccessfulTopSavepoint(db);
    db->nVcInterruptMask--;
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      goto resolve_free;
    }
  }
  sqlite3_result_int(ctx, 0);
  goto resolve_free;

resolve_error:
  db->nVcInterruptMask++;
  if( bBegan && !db->autoCommit ){
    int rc2 = sqlite3_exec(db, "ROLLBACK", 0, 0, 0);
    if( rc2!=SQLITE_OK ) rc = rc2;
  }else if( bSp ){
    int rc2 = sqlite3_exec(db, "ROLLBACK TO doltlite_conflicts_resolve", 0, 0, 0);
    int rc3 = sqlite3_exec(db, "RELEASE doltlite_conflicts_resolve", 0, 0, 0);
    if( rc2!=SQLITE_OK ) rc = rc2;
    else if( rc3!=SQLITE_OK ) rc = rc3;
  }
  db->nVcInterruptMask--;
  sqlite3_result_error(ctx, zError ? zError : sqlite3_errstr(rc), -1);
  sqlite3_result_error_code(ctx, rc);

resolve_free:
  if( aaFkBefore && anFkBefore ){
    for(i=0; i<nTables; i++){
      conflictsFreeFkCounts(aaFkBefore[i], anFkBefore[i]);
    }
  }
  sqlite3_free(aaFkBefore);
  sqlite3_free(anFkBefore);
  sqlite3_free(aHasConflict);
  sqlite3_free(aApplied);
  sqlite3_free(aResolved);
  doltliteFreeStringArray(azRebuild, nRebuild);
  sqlite3_free(zOwnedError);
  if( azSideView ) doltliteFreeStringArray(azSideView, nTables);
  sqlite3_free(aObject);
  doltliteFreeStringArray(azTables, nTables);
}

static void conflictsResolveFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  DoltliteCmdArgs args;
  int useOurs = 0, useTheirs = 0;
  DoltliteCmdOption aOption[] = {
    { "ours", 0, DOLTLITE_CMD_OPTION_FLAG, &useOurs, 0 },
    { "theirs", 0, DOLTLITE_CMD_OPTION_FLAG, &useTheirs, 0 }
  };
  int rc;

  if( doltliteCmdRejectInWriteStatement(ctx, "resolve conflicts") ) return;
  if( doltliteCmdRejectDetached(ctx) ) return;
  if( doltliteCmdRejectReadOnly(ctx) ) return;
  rc = doltliteCmdParseArgs(ctx, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) return;
  if( useOurs + useTheirs!=1 || args.nPositional<1 ){
    doltliteCmdArgsClear(&args);
    sqlite3_result_error(ctx,
      "usage: dolt_conflicts_resolve('--ours'|'--theirs','table',...)", -1);
    return;
  }
  conflictsResolveParsedFunc(ctx, useOurs, args.nPositional, args.azPositional);
  doltliteCmdArgsClear(&args);
}

int doltliteConflictsRegister(sqlite3 *db){
  int rc;
  rc = doltliteCreateShieldedModule(db, "dolt_conflicts", &conflictsModule, 0);
  if( rc==SQLITE_OK )
    rc = doltliteCreateShieldedModule(db, "dolt_schema_conflicts",
                               &schemaConflictsModule, 0);
  if( rc==SQLITE_OK )
    rc = doltliteCreateCommandFunc(db, "dolt_conflicts_resolve", -1,
                                 conflictsResolveFunc);

  if( rc==SQLITE_OK )
    rc = doltliteRegisterConflictTables(db);
  return rc;
}

#endif
