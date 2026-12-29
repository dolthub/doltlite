
#ifdef DOLTLITE_PROLLY

#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_ancestor.h"
#include "doltlite_conflicts_int.h"
#include <string.h>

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

sqlite3_int64 doltliteConflictRowid(const DoltliteConflictRow *cr){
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
  return doltliteConflictRowid((const DoltliteConflictRow*)pRow);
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

void doltliteConflictsFreeTablesVoid(void *aTables, int nTables){
  doltliteConflictsFreeTables((ConflictTableInfo*)aTables, nTables);
}

const DlFramedCodec *doltliteConflictCodec(void){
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
  return dlFramedSerialize(cs, pHash, doltliteConflictCodec(), nTables,
      DL_FRAMED_TABLE(DoltliteConflictTable, zName, nConflicts, aRows),
      aTables);
}

static int deserializeAllConflicts(
  const u8 *data,
  int nData,
  ConflictTableInfo **ppTables, int *pnTables
){
  return dlFramedDeserialize(data, nData, doltliteConflictCodec(),
      DL_FRAMED_TABLE(ConflictTableInfo, zName, nConflicts, aRows),
      (void**)ppTables, pnTables, doltliteConflictsFreeTablesVoid);
}

int doltliteDeserializeConflictsForTest(const u8 *data, int nData){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  int rc = deserializeAllConflicts(data, nData, &aTables, &nTables);
  doltliteConflictsFreeTables(aTables, nTables);
  return rc;
}

int doltliteConflictsLoadAll(
  sqlite3 *db,
  ChunkStore *cs,
  ConflictTableInfo **ppTables, int *pnTables
){
  ProllyHash hash;
  int rc = doltliteGetSessionConflictsCatalog(db, &hash);
  if( rc!=SQLITE_OK ) return rc;
  return dlFramedLoadAllHash(cs, &hash, doltliteConflictCodec(),
      DL_FRAMED_TABLE(ConflictTableInfo, zName, nConflicts, aRows),
      (void**)ppTables, pnTables, doltliteConflictsFreeTablesVoid);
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
  rc = doltliteConflictsLoadAll(db, cs, &aTables, &nTables);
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
  doltliteConflictsFreeTables(aTables, nTables);
  return rc;
}

int doltliteConflictsLoadTable(
  sqlite3 *db,
  ChunkStore *cs,
  const char *zTableName,
  ConflictTableInfo *pTable,
  int *pFound
){
  ProllyHash hash;
  void *aRows = 0;
  int rc;

  memset(pTable, 0, sizeof(*pTable));
  *pFound = 0;
  rc = doltliteGetSessionConflictsCatalog(db, &hash);
  if( rc!=SQLITE_OK ) return rc;
  rc = dlFramedLoadNamedHash(cs, &hash, doltliteConflictCodec(), zTableName,
                             &pTable->zName, &pTable->nConflicts, &aRows, pFound);
  pTable->aRows = (DoltliteConflictRow*)aRows;
  if( rc!=SQLITE_OK ){
    doltliteConflictsFreeTable(pTable);
    return rc;
  }
  return SQLITE_OK;
}

void doltliteConflictsFreeTable(ConflictTableInfo *pTable){
  int j;
  if( !pTable ) return;
  /* The folded dolt_schemas entry counts objects and holds no rows. */
  for(j=0; pTable->aRows && j<pTable->nConflicts; j++){
    freeConflictRow(&pTable->aRows[j]);
  }
  doltliteFreeStringArray(pTable->azSchemaObjects, pTable->nSchemaObjects);
  sqlite3_free(pTable->aSchemaObjectMasks);
  sqlite3_free(pTable->aRows);
  sqlite3_free(pTable->zName);
  memset(pTable, 0, sizeof(*pTable));
}

void doltliteConflictsFreeTables(ConflictTableInfo *aTables, int nTables){
  int i;
  for(i=0; i<nTables; i++){
    doltliteConflictsFreeTable(&aTables[i]);
  }
  sqlite3_free(aTables);
}

int doltliteConflictsStoreBytes(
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

int doltliteConflictsRemoveTable(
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
  rc = dlFramedDropTable(data, nData, doltliteConflictCodec(), zTableName,
                         &out, &nOut, &nOutTables, pFound);
  sqlite3_free(data);
  if( rc==SQLITE_OK && *pFound ){
    rc = doltliteConflictsStoreBytes(db, cs, out, nOut, nOutTables);
  }
  sqlite3_free(out);
  return rc;
}

static int conflictsFoldSchemaObjects(sqlite3*, ConflictTableInfo**, int*);

static int forEachConflictImpl(
  sqlite3 *db,
  int bFoldSchemaObjects,
  int (*xConflict)(void*, const char*, int),
  void *pCtx
){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  int i;
  int rc = doltliteConflictsLoadAll(db, doltliteGetChunkStore(db),
                                    &aTables, &nTables);
  if( rc==SQLITE_OK && bFoldSchemaObjects ){
    rc = conflictsFoldSchemaObjects(db, &aTables, &nTables);
  }
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    rc = xConflict(pCtx, aTables[i].zName, aTables[i].nConflicts);
  }
  doltliteConflictsFreeTables(aTables, nTables);
  return rc;
}

int doltliteForEachConflict(
  sqlite3 *db,
  int (*xConflict)(void*, const char*, int),
  void *pCtx
){
  return forEachConflictImpl(db, 0, xConflict, pCtx);
}

int doltliteForEachConflictAsDolt(
  sqlite3 *db,
  int (*xConflict)(void*, const char*, int),
  void *pCtx
){
  return forEachConflictImpl(db, 1, xConflict, pCtx);
}

typedef struct ConflictsCur ConflictsCur;
struct ConflictsCur {
  DoltliteRowCursor row;
  ConflictTableInfo *aTables;
};

static int cfClose(sqlite3_vtab_cursor *cur){
  ConflictsCur *c = (ConflictsCur*)cur;
  doltliteConflictsFreeTables(c->aTables, c->row.nRows);
  sqlite3_free(c);
  return SQLITE_OK;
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
  for(i=0; i<c->row.nRows; i++){
    ConflictTableInfo *p = &c->aTables[i];
    if( p->nConflicts==0 && !cfMainSchemaObjectExists(db, p->zName) ){
      doltliteConflictsFreeTable(p);
      continue;
    }
    if( nOut!=i ){
      c->aTables[nOut] = c->aTables[i];
      memset(&c->aTables[i], 0, sizeof(c->aTables[i]));
    }
    nOut++;
  }
  c->row.nRows = nOut;
}

static int cfFilter(sqlite3_vtab_cursor *cur, int n, const char *s, int a, sqlite3_value **v){
  ConflictsCur *c = (ConflictsCur*)cur;
  DoltliteSimpleVtab *vt = (DoltliteSimpleVtab*)cur->pVtab;
  const char *zTable = 0;
  int i, nOut = 0;
  int rc;
  (void)s;
  c->row.iRow = 0;
  doltliteConflictsFreeTables(c->aTables, c->row.nRows);
  c->aTables = 0;
  c->row.nRows = 0;
  if( n==1 && a>=1 ){
    rc = doltliteValueText(v[0], &zTable);
    if( rc!=SQLITE_OK ) return rc;
    if( !zTable ) return SQLITE_OK;
  }
  rc = doltliteConflictsLoadAll(vt->db, doltliteGetChunkStore(vt->db),
                                &c->aTables, &c->row.nRows);
  if( rc==SQLITE_OK ){
    rc = conflictsFoldSchemaObjects(vt->db, &c->aTables, &c->row.nRows);
  }
  if( rc!=SQLITE_OK ) return rc;
  cfPruneDeletedSchemaConflicts(vt->db, c);
  if( !zTable ) return SQLITE_OK;
  for(i=0; i<c->row.nRows; i++){
    if( sqlite3_stricmp(c->aTables[i].zName, zTable)!=0 ){
      doltliteConflictsFreeTable(&c->aTables[i]);
      continue;
    }
    if( nOut!=i ){
      c->aTables[nOut] = c->aTables[i];
      memset(&c->aTables[i], 0, sizeof(c->aTables[i]));
    }
    nOut++;
  }
  c->row.nRows = nOut;
  return SQLITE_OK;
}

static int cfColumn(sqlite3_vtab_cursor *cur, sqlite3_context *ctx, int col){
  ConflictsCur *c = (ConflictsCur*)cur;
  switch(col){
    case 0: sqlite3_result_text(ctx, c->aTables[c->row.iRow].zName, -1, SQLITE_TRANSIENT); break;
    case 1: sqlite3_result_int(ctx, c->aTables[c->row.iRow].nConflicts); break;
  }
  return SQLITE_OK;
}

static int cfRowid(sqlite3_vtab_cursor *cur, sqlite3_int64 *r){
  ConflictsCur *c = (ConflictsCur*)cur;
  *r = doltliteFnv1aRowid(doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET,
                                         c->aTables[c->row.iRow].zName));
  return SQLITE_OK;
}

static int cfBestIndex(sqlite3_vtab *v, sqlite3_index_info *p){
  (void)v;
  p->estimatedCost = 10;
  return doltliteBestIndexEq(p, 0);
}

static const DoltliteSimpleVtabSpec conflictsSpec = {
  "CREATE TABLE x(\"table\" TEXT, num_conflicts INTEGER)",
  sizeof(ConflictsCur)
};

static const sqlite3_module conflictsModule = {
  0,0,doltliteVtabConnectSpec,cfBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,cfClose,cfFilter,doltliteRowCursorNext,doltliteRowCursorEof,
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

typedef struct SchemaConflictsCur SchemaConflictsCur;
struct SchemaConflictsCur {
  DoltliteRowCursor row;
  SchemaConflictRow *aRows;
};

static void schemaConflictsFreeRows(SchemaConflictsCur *pCur){
  int i;
  for(i=0; i<pCur->row.nRows; i++){
    sqlite3_free(pCur->aRows[i].zTable);
    sqlite3_free(pCur->aRows[i].zBase);
    sqlite3_free(pCur->aRows[i].zOurs);
    sqlite3_free(pCur->aRows[i].zTheirs);
    sqlite3_free(pCur->aRows[i].zDescription);
  }
  sqlite3_free(pCur->aRows);
  pCur->aRows = 0;
  pCur->row.nRows = 0;
  pCur->row.iRow = 0;
}

SchemaEntry *doltliteConflictsSchemaTableEntry(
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
  SchemaEntry *pTable = doltliteConflictsSchemaTableEntry(aSchema, nSchema, zTable);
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
  const ConflictSchemaSides *pSides,
  const char *zTable
){
  int side, i;
  for(side=0; side<3; side++){
    SchemaEntry *a = side==0 ? pSides->aBase
                             : (side==1 ? pSides->aOurs : pSides->aTheirs);
    int n = side==0 ? pSides->nBase
                    : (side==1 ? pSides->nOurs : pSides->nTheirs);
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
      pBase = findSchemaEntry(pSides->aBase, pSides->nBase, a[i].zName);
      pOurs = findSchemaEntry(pSides->aOurs, pSides->nOurs, a[i].zName);
      pTheirs = findSchemaEntry(pSides->aTheirs, pSides->nTheirs, a[i].zName);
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
  const ConflictSchemaSides *pSides,
  const char *zTable,
  const char *zBase,
  const char *zOurs,
  const char *zTheirs
){
  SchemaEntry *pBase = doltliteConflictsSchemaTableEntry(
      pSides->aBase, pSides->nBase, zTable);
  SchemaEntry *pOurs = doltliteConflictsSchemaTableEntry(
      pSides->aOurs, pSides->nOurs, zTable);
  SchemaEntry *pTheirs = doltliteConflictsSchemaTableEntry(
      pSides->aTheirs, pSides->nTheirs, zTable);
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
  zDetail = schemaConflictIndexDescription(pSides, zTable);
  if( zDetail ) return zDetail;
  return sqlite3_mprintf("incompatible schema changes for table '%s'", zTable);
}

void doltliteConflictsFreeSchemaSides(ConflictSchemaSides *pSides){
  if( !pSides ) return;
  freeSchemaEntries(pSides->aBase, pSides->nBase);
  freeSchemaEntries(pSides->aOurs, pSides->nOurs);
  freeSchemaEntries(pSides->aTheirs, pSides->nTheirs);
  memset(pSides, 0, sizeof(*pSides));
}

/* The merge base, our head and their head's schemas, which is what a
** schema conflict compares. */
int doltliteConflictsLoadSchemaSides(
  sqlite3 *db,
  ConflictSchemaSides *pSides
){
  ProllyHash ourHead, theirHead, ancestorHash;
  ProllyHash baseCatalog, theirCatalog, sourceCommit;
  DoltliteCommit ourCommit, theirCommit, ancestorCommit;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  u8 isMerging = 0;
  int rc = SQLITE_OK;

  memset(pSides, 0, sizeof(*pSides));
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
                               &pSides->aBase, &pSides->nBase);
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&ourCommit.catalogHash) ){
    rc = loadSchemaFromCatalog(db, cs, pCache, &ourCommit.catalogHash,
                               &pSides->aOurs, &pSides->nOurs);
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&theirCatalog) ){
    rc = loadSchemaFromCatalog(db, cs, pCache, &theirCatalog,
                               &pSides->aTheirs, &pSides->nTheirs);
  }
  doltliteCommitClear(&ourCommit);
  doltliteCommitClear(&theirCommit);
  doltliteCommitClear(&ancestorCommit);
  if( rc==SQLITE_OK ){
    pSides->hasSides = 1;
  }else{
    doltliteConflictsFreeSchemaSides(pSides);
  }
  return rc;
}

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
int doltliteConflictsSchemaObjectType(
  const ConflictSchemaSides *pSides,
  const char *zName
){
  SchemaEntry *aSide[3];
  SchemaEntry *pTB, *pTO, *pTT;
  int k, eType = 0;
  int nonTrigConflict;
  aSide[0] = findSchemaEntry(pSides->aBase, pSides->nBase, zName);
  aSide[1] = findSchemaEntry(pSides->aOurs, pSides->nOurs, zName);
  aSide[2] = findSchemaEntry(pSides->aTheirs, pSides->nTheirs, zName);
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
  pTB = findSchemaEntryByType(pSides->aBase, pSides->nBase, "trigger", zName);
  pTO = findSchemaEntryByType(pSides->aOurs, pSides->nOurs, "trigger", zName);
  pTT = findSchemaEntryByType(pSides->aTheirs, pSides->nTheirs, "trigger", zName);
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
  ConflictSchemaSides sides;
  int hasZero = 0;
  int i, rc;

  *pHas = 0;
  memset(&sides, 0, sizeof(sides));
  rc = doltliteConflictsLoadAll(db, doltliteGetChunkStore(db),
                                &aTables, &nTables);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nTables; i++){
    if( aTables[i].nConflicts==0 ){
      hasZero = 1;
      break;
    }
  }
  if( !hasZero ){
    doltliteConflictsFreeTables(aTables, nTables);
    return SQLITE_OK;
  }
  rc = doltliteConflictsLoadSchemaSides(db, &sides);
  if( rc==SQLITE_OK ){
    for(i=0; i<nTables; i++){
      if( aTables[i].nConflicts!=0 ) continue;
      if( sides.hasSides && aTables[i].zName
       && doltliteConflictsSchemaObjectType(&sides, aTables[i].zName)!=0 ){
        continue;
      }
      *pHas = 1;
      break;
    }
  }
  doltliteConflictsFreeSchemaSides(&sides);
  doltliteConflictsFreeTables(aTables, nTables);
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
  ConflictSchemaSides sides;
  int i, nOut = 0, nObjects = 0;
  int rc;

  for(i=0; i<n && a[i].nConflicts!=0; i++){}
  if( i>=n ) return SQLITE_OK;
  rc = doltliteConflictsLoadSchemaSides(db, &sides);
  if( rc!=SQLITE_OK || !sides.hasSides ) return rc;
  for(i=0; rc==SQLITE_OK && i<n; i++){
    if( a[i].nConflicts==0 && a[i].zName
     && doltliteConflictsSchemaObjectType(&sides, a[i].zName) ){
      doltliteConflictsFreeTable(&a[i]);
      nObjects++;
      continue;
    }
    if( nOut!=i ){
      a[nOut] = a[i];
      memset(&a[i], 0, sizeof(a[i]));
    }
    nOut++;
  }
  doltliteConflictsFreeSchemaSides(&sides);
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

static int schemaConflictsLoadRows(SchemaConflictsCur *pCur, sqlite3 *db){
  ConflictTableInfo *aTables = 0;
  int nTables = 0;
  ConflictSchemaSides sides;
  ChunkStore *cs = doltliteGetChunkStore(db);
  int i, nSchemaRows = 0;
  int rc;

  memset(&sides, 0, sizeof(sides));
  rc = doltliteConflictsLoadAll(db, cs, &aTables, &nTables);
  if( rc!=SQLITE_OK ) goto done;
  for(i=0; i<nTables; i++){
    if( aTables[i].nConflicts==0 ) nSchemaRows++;
  }
  if( nSchemaRows==0 ) goto done;

  rc = doltliteConflictsLoadSchemaSides(db, &sides);
  if( rc!=SQLITE_OK || !sides.hasSides ) goto done;

  pCur->aRows = sqlite3_malloc(nSchemaRows*(int)sizeof(SchemaConflictRow));
  if( !pCur->aRows ){ rc = SQLITE_NOMEM; goto done; }
  memset(pCur->aRows, 0, nSchemaRows*(int)sizeof(SchemaConflictRow));
  for(i=0; i<nTables; i++){
    SchemaConflictRow *pRow;
    if( aTables[i].nConflicts!=0 ) continue;
    if( doltliteConflictsSchemaObjectType(&sides, aTables[i].zName) ){
      continue;
    }
    pRow = &pCur->aRows[pCur->row.nRows];
    pCur->row.nRows++;
    pRow->zTable = sqlite3_mprintf("%s", aTables[i].zName);
    pRow->zBase = schemaConflictSql(sides.aBase, sides.nBase, aTables[i].zName);
    pRow->zOurs = schemaConflictSql(sides.aOurs, sides.nOurs, aTables[i].zName);
    pRow->zTheirs = schemaConflictSql(sides.aTheirs, sides.nTheirs, aTables[i].zName);
    if( !pRow->zTable || !pRow->zBase || !pRow->zOurs || !pRow->zTheirs ){
      rc = SQLITE_NOMEM;
      goto done;
    }
    pRow->zDescription = schemaConflictDescription(
        &sides, aTables[i].zName, pRow->zBase, pRow->zOurs, pRow->zTheirs);
    if( !pRow->zDescription ){ rc = SQLITE_NOMEM; goto done; }
  }

done:
  doltliteConflictsFreeTables(aTables, nTables);
  doltliteConflictsFreeSchemaSides(&sides);
  if( rc!=SQLITE_OK ) schemaConflictsFreeRows(pCur);
  return rc;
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
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)pCursor->pVtab;
  (void)idxNum; (void)idxStr; (void)argc; (void)argv;
  schemaConflictsFreeRows(pCur);
  return schemaConflictsLoadRows(pCur, pVtab->db);
}

static int scColumn(sqlite3_vtab_cursor *pCursor, sqlite3_context *ctx, int iCol){
  SchemaConflictsCur *pCur = (SchemaConflictsCur*)pCursor;
  SchemaConflictRow *pRow;
  if( pCur->row.iRow>=pCur->row.nRows ) return SQLITE_OK;
  pRow = &pCur->aRows[pCur->row.iRow];
  switch( iCol ){
    case 0: sqlite3_result_text(ctx, pRow->zTable, -1, SQLITE_TRANSIENT); break;
    case 1: sqlite3_result_text(ctx, pRow->zBase, -1, SQLITE_TRANSIENT); break;
    case 2: sqlite3_result_text(ctx, pRow->zOurs, -1, SQLITE_TRANSIENT); break;
    case 3: sqlite3_result_text(ctx, pRow->zTheirs, -1, SQLITE_TRANSIENT); break;
    case 4: sqlite3_result_text(ctx, pRow->zDescription, -1, SQLITE_TRANSIENT); break;
  }
  return SQLITE_OK;
}

static int scBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  (void)pVtab;
  pInfo->estimatedCost = 10.0;
  pInfo->estimatedRows = 4;
  return SQLITE_OK;
}

static const DoltliteSimpleVtabSpec schemaConflictsSpec = {
  "CREATE TABLE x(table_name TEXT PRIMARY KEY, base_schema TEXT, "
  "our_schema TEXT, their_schema TEXT, description TEXT)",
  sizeof(SchemaConflictsCur)
};

static const sqlite3_module schemaConflictsModule = {
  0,0,doltliteVtabConnectSpec,scBestIndex,doltliteVtabDisconnect,0,
  doltliteVtabOpenSpec,scClose,scFilter,doltliteRowCursorNext,doltliteRowCursorEof,
  scColumn,doltliteRowCursorRowid1,
  0,0,0,0,0,0,0,0,0,0,0,0
};

void doltliteConflictsRegisterBuiltins(void){
  doltliteConflictsResolveRegisterBuiltins();
}

int doltliteConflictsRegister(sqlite3 *db){
  int rc = SQLITE_OK;
  if( sqlite3HashFind(&db->aModule, "dolt_conflicts")==0 ){
    rc = doltliteCreateShieldedModule(db, "dolt_conflicts", &conflictsModule,
                                      (void*)&conflictsSpec);
  }
  if( rc==SQLITE_OK
   && sqlite3HashFind(&db->aModule, "dolt_schema_conflicts")==0 ){
    rc = doltliteCreateShieldedModule(db, "dolt_schema_conflicts",
                                      &schemaConflictsModule,
                                      (void*)&schemaConflictsSpec);
  }
  return rc;
}

#endif
