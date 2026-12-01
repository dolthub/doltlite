#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "chunk_store.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "prolly_diff.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include <stddef.h>
#include "doltlite_ignore.h"

#include <string.h>
#include <ctype.h>
#include <time.h>

static void addFreeEntries(
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged,  int nStaged,
  struct TableEntry *aNew,     int nNew
){
  doltliteFreeCatalog(aWorking, nWorking);
  doltliteFreeCatalog(aStaged, nStaged);
  doltliteFreeCatalog(aNew, nNew);
}

static int addCheckIgnoreAt(
  sqlite3 *db,
  sqlite3_context *context,
  const char *zName,
  int *pIgnored,
  const ProllyHash *pCatalog,
  DoltliteIgnoreSet **ppSet
){
  return doltliteCheckIgnoreContextAt(db, context, zName, pIgnored,
                                      pCatalog, ppSet);
}

static int addCheckIgnore(
  sqlite3 *db, sqlite3_context *context, const char *zName, int *pIgnored
){
  return addCheckIgnoreAt(db, context, zName, pIgnored, 0, 0);
}

static int addAppendTableEntry(
  sqlite3_context *context,
  struct TableEntry **paEntries,
  int *pnEntries,
  const struct TableEntry *pEntry
){
  struct TableEntry *aNew;
  char *zDup = 0;
  if( pEntry->zName ){
    zDup = sqlite3_mprintf("%s", pEntry->zName);
    if( !zDup ){
      if( context ) sqlite3_result_error_nomem(context);
      return SQLITE_NOMEM;
    }
  }
  aNew = sqlite3_realloc(
      *paEntries, (*pnEntries + 1) * (int)sizeof(struct TableEntry));
  if( !aNew ){
    sqlite3_free(zDup);
    if( context ) sqlite3_result_error_nomem(context);
    return SQLITE_NOMEM;
  }
  *paEntries = aNew;
  (*paEntries)[*pnEntries] = *pEntry;
  (*paEntries)[*pnEntries].zName = zDup;
  (*pnEntries)++;
  return SQLITE_OK;
}

static struct TableEntry *addFindEntryByName(
  struct TableEntry *aEntries,
  int nEntries,
  const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<nEntries; i++){
    if( aEntries[i].zName && sqlite3_stricmp(aEntries[i].zName, zName)==0 ){
      return &aEntries[i];
    }
  }
  return 0;
}

/* Catalog name->entry index over DoltliteNameIndex; reads live array names
** so it survives dolt_commit -A rewriting names in place. */
int addNameIndexInit(
  AddNameIndex *pIdx,
  struct TableEntry *aEntry,
  int nEntry
){
  assert( pIdx!=0 );
  assert( nEntry>=0 );
  assert( nEntry==0 || aEntry!=0 );
  return doltliteNameIndexInit(pIdx, aEntry, nEntry,
                               (int)sizeof(struct TableEntry),
                               (int)offsetof(struct TableEntry, zName));
}

void addNameIndexFree(AddNameIndex *pIdx){
  doltliteNameIndexFree(pIdx);
}



void doltliteAlignStagedEntriesToWorking(
  struct TableEntry *aWorking,
  int nWorking,
  struct TableEntry *aStaged,
  int nStaged
){
  int i;
  AddNameIndex workingIdx;
  if( addNameIndexInit(&workingIdx, aWorking, nWorking)!=SQLITE_OK ){
    for(i=0; i<nStaged; i++){
      struct TableEntry *pWorking;
      if( !aStaged[i].zName ) continue;
      pWorking = addFindEntryByName(aWorking, nWorking, aStaged[i].zName);
      if( pWorking ){
        aStaged[i].iTable = pWorking->iTable;
      }
    }
    return;
  }
  for(i=0; i<nStaged; i++){
    struct TableEntry *pWorking;
    if( !aStaged[i].zName ) continue;
    pWorking = addNameIndexFind(&workingIdx, aStaged[i].zName);
    if( pWorking ){
      aStaged[i].iTable = pWorking->iTable;
    }
  }
  addNameIndexFree(&workingIdx);
}

/* Move staged entries whose tables are gone from working onto fresh numbers;
** their old numbers may have been reused. */
void doltliteRenumberStaleStagedEntries(
  struct TableEntry *aStaged, int nStaged,
  struct TableEntry *aWorking, int nWorking
){
  Pgno iNext = 2;
  int i;
  for(i=0; i<nWorking; i++){
    if( aWorking[i].iTable >= iNext ) iNext = aWorking[i].iTable + 1;
  }
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable >= iNext ) iNext = aStaged[i].iTable + 1;
  }
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable<=1 || !aStaged[i].zName ) continue;
    if( addFindEntryByName(aWorking, nWorking, aStaged[i].zName) ) continue;
    aStaged[i].iTable = iNext++;
  }
}

static int addLoadWorkingAndStagedCatalogs(
  sqlite3 *db,
  const ProllyHash *pWorkingHash,
  struct TableEntry **paWorking,
  int *pnWorking,
  struct TableEntry **paStaged,
  int *pnStaged
){
  ProllyHash stagedHash;
  int rc;

  *paWorking = 0;
  *pnWorking = 0;
  *paStaged = 0;
  *pnStaged = 0;

  rc = doltliteLoadCatalog(db, pWorkingHash, paWorking, pnWorking, 0);
  if( rc!=SQLITE_OK ) return rc;

  doltliteGetSessionStaged(db, &stagedHash);
  if( prollyHashIsEmpty(&stagedHash) ){
    ProllyHash headCat;
    rc = doltliteGetHeadCatalogHash(db, &headCat);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&headCat) ){
      rc = doltliteLoadCatalog(db, &headCat, paStaged, pnStaged, 0);
    }
  }else{
    rc = doltliteLoadCatalog(db, &stagedHash, paStaged, pnStaged, 0);
  }
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(*paWorking, *pnWorking);
    *paWorking = 0;
    *pnWorking = 0;
  }
  return rc;
}

static int addWriteStagedCatalog(
  sqlite3 *db,
  ChunkStore *cs,
  struct TableEntry *aEntries,
  int nEntries,
  ProllyHash *pStagedOut,
  const ProllyHash *pSource
){
  u8 *buf = 0;
  int nBuf = 0;
  ProllyHash newStagedHash;
  int rc = pSource
      ? doltliteSerializeCatalogEntriesFromCatalog(db, aEntries, nEntries,
          pSource, &buf, &nBuf)
      : doltliteSerializeCatalogEntries(db, aEntries, nEntries, &buf, &nBuf);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(cs, buf, nBuf, &newStagedHash);
  }
  sqlite3_free(buf);
  if( rc==SQLITE_OK ){
    if( pStagedOut ) *pStagedOut = newStagedHash;
    else rc = doltliteSetSessionStaged(db, &newStagedHash);
  }
  return rc;
}

static Module *addVtabModuleFromSql(sqlite3 *db, const char *zSql);

static const char *addSkipSqlSpace(const char *z, int *pType, int *pLen){
  while( *z ){
    *pLen = sqlite3GetToken((const u8*)z, pType);
    if( *pType!=TK_SPACE ) return z;
    z += *pLen;
  }
  *pType = 0;
  *pLen = 0;
  return z;
}

int doltliteSchemaSqlIsVirtualTable(const char *zSql){
  int type = 0, len = 0;
  const char *z = zSql;
  if( !z ) return 0;
  z = addSkipSqlSpace(z, &type, &len);
  if( type!=TK_CREATE ) return 0;
  z = addSkipSqlSpace(z + len, &type, &len);
  if( type!=TK_VIRTUAL ) return 0;
  z = addSkipSqlSpace(z + len, &type, &len);
  return type==TK_TABLE;
}

int doltliteSchemaEntryIsVtab(const SchemaEntry *p){
  return p && p->iRootpage==0 && p->zName
      && p->zType && strcmp(p->zType, "table")==0
      && doltliteSchemaSqlIsVirtualTable(p->zSql);
}

int doltliteVtabShadowNameMatch(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  const char *zShadow
){
  Module *pMod;
  int (*xShadowName)(const char*) = 0;
  size_t nPrefix;
  if( !doltliteSchemaEntryIsVtab(pVtab) || !zShadow ) return 0;
  nPrefix = strlen(pVtab->zName);
  if( sqlite3_strnicmp(zShadow, pVtab->zName, (int)nPrefix)!=0
   || zShadow[nPrefix]!='_' ){
    return 0;
  }
  pMod = addVtabModuleFromSql(db, pVtab->zSql);
  if( pMod && pMod->pModule && pMod->pModule->iVersion>=3 ){
    xShadowName = pMod->pModule->xShadowName;
  }
  return xShadowName ? xShadowName(zShadow + nPrefix + 1) : 1;
}

static int addComposeStageAllMaster(
  sqlite3 *db,
  struct TableEntry *aWorking,
  int nWorking,
  const u8 *aUseWorking,
  struct TableEntry *aStaged,
  int nStaged,
  const u8 *aKeepStaged,
  const SchemaEntry *aWorkSchema,
  int nWorkSchema,
  const u8 *aUseWorkVtab,
  const SchemaEntry *aStagedSchema,
  int nStagedSchema,
  const u8 *aKeepStagedVtab,
  int bStageSchemas,
  struct TableEntry *aNew,
  int nNew
){
  const char **azTouched = 0;
  struct TableEntry *pWorkingMaster;
  struct TableEntry *pStagedMaster;
  struct TableEntry *pNewMaster;
  ProllyHash composedRoot;
  int nTouched = 0;
  int nMaxTouched = nWorking + nStaged + nWorkSchema + nStagedSchema;
  int i;
  int rc = SQLITE_OK;

  if( nMaxTouched>0 ){
    azTouched = sqlite3_malloc64(
        (sqlite3_uint64)nMaxTouched * sizeof(*azTouched));
    if( !azTouched ) return SQLITE_NOMEM;
  }
  for(i=0; i<nWorking; i++){
    if( aWorking[i].iTable>1 && aWorking[i].zName && aUseWorking[i] ){
      azTouched[nTouched++] = aWorking[i].zName;
    }
  }
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable>1 && aStaged[i].zName && !aKeepStaged[i] ){
      azTouched[nTouched++] = aStaged[i].zName;
    }
  }
  for(i=0; i<nWorkSchema; i++){
    if( doltliteSchemaEntryIsVtab(&aWorkSchema[i])
     && (!aUseWorkVtab || aUseWorkVtab[i]) ){
      azTouched[nTouched++] = aWorkSchema[i].zName;
    }
  }
  for(i=0; i<nStagedSchema; i++){
    if( doltliteSchemaEntryIsVtab(&aStagedSchema[i])
     && (!aKeepStagedVtab || !aKeepStagedVtab[i]) ){
      azTouched[nTouched++] = aStagedSchema[i].zName;
    }
  }
  pWorkingMaster = doltliteFindTableByNumber(aWorking, nWorking, 1);
  pStagedMaster = doltliteFindTableByNumber(aStaged, nStaged, 1);
  pNewMaster = doltliteFindTableByNumber(aNew, nNew, 1);
  if( rc==SQLITE_OK && (!pWorkingMaster || !pNewMaster) ) rc = SQLITE_CORRUPT;
  if( rc==SQLITE_OK && pWorkingMaster && pNewMaster ){
    rc = doltliteBuildNamedStageMasterRoot(db,
            &pWorkingMaster->root, pWorkingMaster->flags,
            pStagedMaster ? &pStagedMaster->root : 0,
            pStagedMaster ? pStagedMaster->flags : 0,
            azTouched, nTouched, aNew, nNew, bStageSchemas, &composedRoot, 0);
    if( rc==SQLITE_OK ){
      pNewMaster->root = composedRoot;
      pNewMaster->schemaHash = pWorkingMaster->schemaHash;
      pNewMaster->flags = pWorkingMaster->flags;
    }
  }
  sqlite3_free(azTouched);
  return rc;
}

/* True when the catalogs' index schema rows for zTable differ. Index
** changes have no named catalog entry, so status/diff use this. */
int doltliteIndexSchemaRowsDifferForTable(
  SchemaEntry *aA, int nA,
  SchemaEntry *aB, int nB,
  const char *zTable
){
  int i, j, nMatchA = 0, nBForTable = 0;
  for(i=0; i<nA; i++){
    int found = 0;
    if( !aA[i].zType || strcmp(aA[i].zType, "index")!=0
     || !aA[i].zTblName || sqlite3_stricmp(aA[i].zTblName, zTable)!=0 ){
      continue;
    }
    for(j=0; j<nB; j++){
      if( aB[j].zType && strcmp(aB[j].zType, "index")==0
       && aB[j].zTblName && sqlite3_stricmp(aB[j].zTblName, zTable)==0
       && aB[j].zName && aA[i].zName
       && sqlite3_stricmp(aB[j].zName, aA[i].zName)==0
       && ((aB[j].zSql==0)==(aA[i].zSql==0))
       && (aB[j].zSql==0 || strcmp(aB[j].zSql, aA[i].zSql)==0) ){
        found = 1;
        break;
      }
    }
    if( !found ) return 1;
    nMatchA++;
  }
  for(j=0; j<nB; j++){
    if( aB[j].zType && strcmp(aB[j].zType, "index")==0
     && aB[j].zTblName && sqlite3_stricmp(aB[j].zTblName, zTable)==0 ){
      nBForTable++;
    }
  }
  return nMatchA!=nBForTable;
}

static int addRowIsRebasePlan(const SchemaEntry *p){
  if( p->zName && sqlite3_stricmp(p->zName, "dolt_rebase")==0 ) return 1;
  if( p->zTblName && sqlite3_stricmp(p->zTblName, "dolt_rebase")==0 ) return 1;
  return 0;
}

static int addSchemaRowMatch(const SchemaEntry *pA, const SchemaEntry *pB){
  if( (pA->zType==0)!=(pB->zType==0) ) return 0;
  if( pA->zType && strcmp(pA->zType, pB->zType)!=0 ) return 0;
  if( (pA->zName==0)!=(pB->zName==0) ) return 0;
  if( pA->zName && strcmp(pA->zName, pB->zName)!=0 ) return 0;
  if( (pA->zTblName==0)!=(pB->zTblName==0) ) return 0;
  if( pA->zTblName && strcmp(pA->zTblName, pB->zTblName)!=0 ) return 0;
  if( (pA->zSql==0)!=(pB->zSql==0) ) return 0;
  if( pA->zSql && strcmp(pA->zSql, pB->zSql)!=0 ) return 0;
  return 1;
}

static int addSchemaRowsMatchExceptPlan(
  SchemaEntry *aA, int nA,
  SchemaEntry *aB, int nB
){
  int i, j, nUseA = 0, nUseB = 0;
  for(i=0; i<nA; i++) if( !addRowIsRebasePlan(&aA[i]) ) nUseA++;
  for(i=0; i<nB; i++) if( !addRowIsRebasePlan(&aB[i]) ) nUseB++;
  if( nUseA!=nUseB ) return 0;
  for(i=0; i<nA; i++){
    int found = 0;
    if( addRowIsRebasePlan(&aA[i]) ) continue;
    for(j=0; j<nB; j++){
      if( addRowIsRebasePlan(&aB[j]) ) continue;
      if( addSchemaRowMatch(&aA[i], &aB[j]) ){
        found = 1;
        break;
      }
    }
    if( !found ) return 0;
  }
  return 1;
}

static int addSchemasMatchExceptPlan(
  sqlite3 *db,
  const ProllyHash *pA,
  const ProllyHash *pB,
  int *pMatch
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry *aA = 0;
  SchemaEntry *aB = 0;
  int nA = 0;
  int nB = 0;
  int rc;

  *pMatch = 0;
  if( !cs || !pCache || !pA || !pB ) return SQLITE_OK;
  rc = loadSchemaFromCatalog(db, cs, pCache, pA, &aA, &nA);
  if( rc!=SQLITE_OK ) return rc;
  rc = loadSchemaFromCatalog(db, cs, pCache, pB, &aB, &nB);
  if( rc==SQLITE_OK ){
    *pMatch = addSchemaRowsMatchExceptPlan(aA, nA, aB, nB);
  }
  freeSchemaEntries(aA, nA);
  freeSchemaEntries(aB, nB);
  return rc;
}

static int addNonMasterEqual(
  const struct TableEntry *aA, int nA,
  const struct TableEntry *aB, int nB
){
  int i, j, nUseA = 0, nUseB = 0;
  for(i=0; i<nA; i++) if( aA[i].iTable>1 ) nUseA++;
  for(i=0; i<nB; i++) if( aB[i].iTable>1 ) nUseB++;
  if( nUseA!=nUseB ) return 0;
  for(i=0; i<nA; i++){
    int found = 0;
    if( aA[i].iTable<=1 ) continue;
    for(j=0; j<nB; j++){
      if( aB[j].iTable!=aA[i].iTable ) continue;
      if( prollyHashCompare(&aA[i].root, &aB[j].root)!=0 ) return 0;
      if( prollyHashCompare(&aA[i].schemaHash, &aB[j].schemaHash)!=0 ) return 0;
      if( aA[i].flags!=aB[j].flags ) return 0;
      if( (aA[i].zName==0)!=(aB[j].zName==0) ) return 0;
      if( aA[i].zName && strcmp(aA[i].zName, aB[j].zName)!=0 ) return 0;
      found = 1;
      break;
    }
    if( !found ) return 0;
  }
  return 1;
}

/* True when the staged list has a table entry named zTbl. Index entries
** follow their parent through -a staging. */
int amTableStagedByName(struct TableEntry *aStaged, int nStaged,
                               const char *zTbl){
  int i;
  if( !zTbl ) return 0;
  for(i=0; i<nStaged; i++){
    if( aStaged[i].zName && sqlite3_stricmp(aStaged[i].zName, zTbl)==0 ) return 1;
  }
  return 0;
}

static int addAppendSelectedTables(
  sqlite3_context *context,
  struct TableEntry **paNew,
  int *pnNew,
  struct TableEntry *aEntries,
  int nEntries,
  const u8 *aSelected,
  SchemaEntry *aSchema,
  int nSchema
){
  int i, rc;
  for(i=0; i<nEntries; i++){
    if( !aSelected[i] ) continue;
    rc = addAppendTableEntry(context, paNew, pnNew, &aEntries[i]);
    if( rc!=SQLITE_OK ) return rc;
    if( aEntries[i].iTable>1 && aEntries[i].zName ){
      rc = addAppendIndexEntriesOfTable(context, paNew, pnNew,
          aEntries, nEntries, aSchema, nSchema, aEntries[i].zName);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int addStageAllTables(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const ProllyHash *pWorkingHash,
  int bForce,
  const ProllyHash *pHead,
  const ProllyHash *pStaged,
  int bOnPlan,
  ProllyHash *pStagedOut
){
  struct TableEntry *aWorking = 0;
  struct TableEntry *aStaged = 0;
  struct TableEntry *aHead = 0;
  struct TableEntry *aNew = 0;
  SchemaEntry *aWorkSchema = 0;
  SchemaEntry *aStagedSchema = 0;
  u8 *aUseWorking = 0;
  u8 *aKeepStaged = 0;
  u8 *aUseWorkVtab = 0;
  u8 *aKeepStagedVtab = 0;
  int nWorking = 0;
  int nStaged = 0;
  int nHead = 0;
  int nNew = 0;
  int nWorkSchema = 0;
  int nStagedSchema = 0;
  int k;
  int useWorkingHash = 1, bStageSchemas = 1;
  int rc;
  AddNameIndex workingIdx;
  DoltliteIgnoreSet *pIgnore = 0;
  int workingIdxInit = 0;
  int onPlan = pStagedOut ? bOnPlan : doltliteSessionOnRebasePlan(db);
  int skippedPlan = 0;
  ProllyHash stagedHash;
  ProllyHash headHash;

  if( pStagedOut ){
    headHash = *pHead;
    stagedHash = prollyHashIsEmpty(pStaged) ? *pHead : *pStaged;
    rc = doltliteLoadCatalog(db, pWorkingHash, &aWorking, &nWorking, 0);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedHash) ){
      rc = doltliteLoadCatalog(db, &stagedHash, &aStaged, &nStaged, 0);
    }
  }else{
    rc = addLoadWorkingAndStagedCatalogs(db, pWorkingHash,
        &aWorking, &nWorking, &aStaged, &nStaged);
    if( rc==SQLITE_OK ) rc = doltliteGetHeadCatalogHash(db, &headHash);
    doltliteGetSessionStaged(db, &stagedHash);
    if( prollyHashIsEmpty(&stagedHash) ) stagedHash = headHash;
  }
  if( rc!=SQLITE_OK ) goto stage_all_done;
  if( !bForce && !prollyHashIsEmpty(&headHash) ){
    rc = doltliteLoadCatalog(db, &headHash, &aHead, &nHead, 0);
    if( rc!=SQLITE_OK ) goto stage_all_done;
  }
  if( !bForce || onPlan ){
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pWorkingHash,
                               &aWorkSchema, &nWorkSchema);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedHash) ){
      rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &stagedHash,
                                 &aStagedSchema, &nStagedSchema);
    }
    if( rc!=SQLITE_OK ) goto stage_all_done;
  }
  aUseWorking = sqlite3_malloc64((sqlite3_uint64)nWorking+1);
  aKeepStaged = sqlite3_malloc64((sqlite3_uint64)nStaged+1);
  aUseWorkVtab = sqlite3_malloc64((sqlite3_uint64)nWorkSchema+1);
  aKeepStagedVtab = sqlite3_malloc64((sqlite3_uint64)nStagedSchema+1);
  if( !aUseWorking || !aKeepStaged || !aUseWorkVtab || !aKeepStagedVtab ){
    rc = SQLITE_NOMEM;
    goto stage_all_done;
  }
  memset(aUseWorking, 0, nWorking);
  memset(aKeepStaged, 0, nStaged);
  memset(aUseWorkVtab, 0, nWorkSchema);
  memset(aKeepStagedVtab, 0, nStagedSchema);
  rc = addNameIndexInit(&workingIdx, aWorking, nWorking);
  if( rc!=SQLITE_OK ) goto stage_all_done;
  workingIdxInit = 1;

  if( !bForce && doltliteSchemaHasViewOrTrigger(aWorkSchema, nWorkSchema)
   && !doltliteSchemaHasViewOrTrigger(aStagedSchema, nStagedSchema) ){
    int ignored = 0;
    rc = addCheckIgnoreAt(db, context, "dolt_schemas", &ignored,
        pStagedOut ? pWorkingHash : 0, &pIgnore);
    if( rc!=SQLITE_OK ) goto stage_all_done;
    if( ignored ){ bStageSchemas = 0; useWorkingHash = 0; }
  }

  for(k=0; k<nWorkSchema; k++){
    int ignored = 0;
    if( !doltliteSchemaEntryIsVtab(&aWorkSchema[k]) ) continue;
    if( !bForce ){
      rc = addCheckIgnoreAt(db, context, aWorkSchema[k].zName, &ignored,
          pStagedOut ? pWorkingHash : 0, &pIgnore);
      if( rc!=SQLITE_OK ) goto stage_all_done;
    }
    aUseWorkVtab[k] = !ignored;
    if( ignored ) useWorkingHash = 0;
  }

  for(k=0; k<nWorking; k++){
    const char *zName = aWorking[k].zName;
    int ignored = 0;
    if( aWorking[k].iTable>1 && !zName ) continue;
    if( onPlan && zName && sqlite3_stricmp(zName, "dolt_rebase")==0 ){
      useWorkingHash = 0;
      skippedPlan = 1;
      continue;
    }
    if( aWorking[k].iTable>1 && zName && !bForce ){
      int j, vtabIdx = -1;
      for(j=0; j<nWorkSchema; j++){
        if( doltliteVtabShadowNameMatch(db, &aWorkSchema[j], zName) ){
          vtabIdx = j;
          break;
        }
      }
      if( vtabIdx>=0 ){
        /* Shadow tables follow their parent virtual table's ignore status. */
        ignored = !aUseWorkVtab[vtabIdx];
      }else{
        rc = addCheckIgnoreAt(db, context, zName, &ignored,
            pStagedOut ? pWorkingHash : 0, &pIgnore);
        if( rc!=SQLITE_OK ) goto stage_all_done;
      }
    }
    aUseWorking[k] = !ignored;
    if( ignored ) useWorkingHash = 0;
  }

  for(k=0; k<nStagedSchema && !bForce; k++){
    int ignored = 0;
    int w, foundWork = 0;
    if( !doltliteSchemaEntryIsVtab(&aStagedSchema[k]) ) continue;
    for(w=0; w<nWorkSchema; w++){
      if( doltliteSchemaEntryIsVtab(&aWorkSchema[w])
       && sqlite3_stricmp(aWorkSchema[w].zName, aStagedSchema[k].zName)==0 ){
        ignored = !aUseWorkVtab[w];
        foundWork = 1;
        break;
      }
    }
    if( !foundWork ){
      rc = addCheckIgnoreAt(db, context, aStagedSchema[k].zName, &ignored,
          pStagedOut ? pWorkingHash : 0, &pIgnore);
      if( rc!=SQLITE_OK ) goto stage_all_done;
    }
    aKeepStagedVtab[k] = ignored;
    if( ignored ) useWorkingHash = 0;
  }

  for(k=0; k<nStaged && !bForce; k++){
    const char *zName = aStaged[k].zName;
    struct TableEntry *pWorking;
    int ignored = 0;
    int j, vtabIdx = -1;
    if( aStaged[k].iTable<=1 || !zName ) continue;
    if( onPlan && sqlite3_stricmp(zName, "dolt_rebase")==0 ) continue;
    for(j=0; j<nStagedSchema; j++){
      if( doltliteVtabShadowNameMatch(db, &aStagedSchema[j], zName) ){
        vtabIdx = j;
        break;
      }
    }
    if( vtabIdx>=0 ){
      /* Shadow tables follow their parent virtual table's ignore status. */
      ignored = aKeepStagedVtab[vtabIdx];
    }else{
      pWorking = addNameIndexFind(&workingIdx, zName);
      if( !pWorking ){
        rc = addCheckIgnoreAt(db, context, zName, &ignored,
            pStagedOut ? pWorkingHash : 0, &pIgnore);
        if( rc!=SQLITE_OK ) goto stage_all_done;
        rc = doltliteCatalogRenameMate(db, aHead, nHead,
            aStaged, nStaged, aWorking, nWorking, &aStaged[k], 1, &pWorking);
        if( rc!=SQLITE_OK ) goto stage_all_done;
      }
      if( pWorking ){
        ignored = !aUseWorking[pWorking-aWorking];
      }
    }
    aKeepStaged[k] = ignored;
    if( ignored ) useWorkingHash = 0;
  }

  if( useWorkingHash ){
    if( pStagedOut ) *pStagedOut = *pWorkingHash;
    else rc = doltliteSetSessionStaged(db, pWorkingHash);
    goto stage_all_done;
  }

  /* Plan-only edits must retain the staged hash, including its master. */
  if( skippedPlan ){
    int schemaMatch = 0;
    rc = addAppendSelectedTables(context, &aNew, &nNew,
        aWorking, nWorking, aUseWorking, aWorkSchema, nWorkSchema);
    if( rc==SQLITE_OK ){
      rc = addAppendSelectedTables(context, &aNew, &nNew,
          aStaged, nStaged, aKeepStaged, aStagedSchema, nStagedSchema);
    }
    if( rc!=SQLITE_OK ) goto stage_all_done;
    if( addNonMasterEqual(aNew, nNew, aStaged, nStaged) ){
      rc = addSchemasMatchExceptPlan(db, pWorkingHash, &stagedHash, &schemaMatch);
      if( rc!=SQLITE_OK ) goto stage_all_done;
      if( schemaMatch ){
        if( pStagedOut ) *pStagedOut = stagedHash;
        else rc = doltliteSetSessionStaged(db, &stagedHash);
        goto stage_all_done;
      }
    }
    doltliteFreeCatalog(aNew, nNew);
    aNew = 0;
    nNew = 0;
  }

  {
    Pgno offset;
    rc = doltliteDisjoinCatalogEntries(db, aWorking, nWorking,
                                       aStaged, nStaged, &offset);
    if( rc!=SQLITE_OK ) goto stage_all_done;
    for(k=0; k<nStagedSchema; k++){
      if( aStagedSchema[k].iRootpage>1 ) aStagedSchema[k].iRootpage += offset;
    }
  }
  rc = addAppendSelectedTables(context, &aNew, &nNew,
      aWorking, nWorking, aUseWorking, aWorkSchema, nWorkSchema);
  if( rc==SQLITE_OK ){
    rc = addAppendSelectedTables(context, &aNew, &nNew,
        aStaged, nStaged, aKeepStaged, aStagedSchema, nStagedSchema);
  }
  if( rc!=SQLITE_OK ) goto stage_all_done;
  doltliteAlignStagedEntriesToWorking(aWorking, nWorking, aNew, nNew);
  rc = addComposeStageAllMaster(db,
      aWorking, nWorking, aUseWorking, aStaged, nStaged, aKeepStaged,
      aWorkSchema, nWorkSchema, aUseWorkVtab,
      aStagedSchema, nStagedSchema, aKeepStagedVtab, bStageSchemas,
      aNew, nNew);
  if( rc==SQLITE_OK ) rc = addWriteStagedCatalog(db, cs, aNew, nNew, pStagedOut,
      pStagedOut ? pWorkingHash : 0);

stage_all_done:
  doltliteIgnoreSetFree(pIgnore);
  if( workingIdxInit ) addNameIndexFree(&workingIdx);
  sqlite3_free(aUseWorking);
  sqlite3_free(aKeepStaged);
  sqlite3_free(aUseWorkVtab);
  sqlite3_free(aKeepStagedVtab);
  freeSchemaEntries(aWorkSchema, nWorkSchema);
  freeSchemaEntries(aStagedSchema, nStagedSchema);
  doltliteFreeCatalog(aHead, nHead);
  addFreeEntries(aWorking, nWorking, aStaged, nStaged, aNew, nNew);
  if( rc!=SQLITE_OK ) sqlite3_result_error_code(context, rc);
  return rc;
}

/* Remove unnamed (index) staged entries of zTable, resolving parents
** through the staged schema; entry numbers do not carry across catalogs. */
void addRemoveIndexEntriesOfTable(
  struct TableEntry *aStaged,
  int *pnStaged,
  SchemaEntry *aStagedSchema,
  int nStagedSchema,
  const char *zTable
){
  int j, i;
  for(j=0; j<*pnStaged; ){
    const char *zParent = 0;
    if( aStaged[j].iTable<=1 || aStaged[j].zName ){ j++; continue; }
    for(i=0; i<nStagedSchema; i++){
      if( aStagedSchema[i].zType
       && strcmp(aStagedSchema[i].zType, "index")==0
       && aStagedSchema[i].iRootpage==aStaged[j].iTable ){
        zParent = aStagedSchema[i].zTblName;
        break;
      }
    }
    if( !zParent || sqlite3_stricmp(zParent, zTable)!=0 ){ j++; continue; }
    sqlite3_free(aStaged[j].zName);
    if( j+1<*pnStaged ){
      memmove(&aStaged[j], &aStaged[j+1],
              (*pnStaged-j-1)*(int)sizeof(struct TableEntry));
    }
    (*pnStaged)--;
  }
}

/* Stage zTable's index entries from working; an index travels with its table. */
int addAppendIndexEntriesOfTable(
  sqlite3_context *context,
  struct TableEntry **paStaged,
  int *pnStaged,
  struct TableEntry *aWorking,
  int nWorking,
  SchemaEntry *aWorkSchema,
  int nWorkSchema,
  const char *zTable
){
  int i, j, rc;
  for(i=0; i<nWorkSchema; i++){
    if( !aWorkSchema[i].zType
     || strcmp(aWorkSchema[i].zType, "index")!=0
     || aWorkSchema[i].iRootpage<=1
     || !aWorkSchema[i].zTblName
     || sqlite3_stricmp(aWorkSchema[i].zTblName, zTable)!=0 ){
      continue;
    }
    for(j=0; j<nWorking; j++){
      if( aWorking[j].iTable==aWorkSchema[i].iRootpage
       && aWorking[j].zName==0 ){
        rc = addAppendTableEntry(context, paStaged, pnStaged, &aWorking[j]);
        if( rc!=SQLITE_OK ) return rc;
        break;
      }
    }
  }
  return SQLITE_OK;
}

/* Staging a vtab by name must carry its shadow tables (and their indexes). */
static int addStageShadowTablesOf(
  sqlite3 *db,
  sqlite3_context *context,
  struct TableEntry **paStaged,
  int *pnStaged,
  struct TableEntry *aWorking,
  int nWorking,
  SchemaEntry *aWorkSchema,
  int nWorkSchema,
  SchemaEntry *aStagedSchema,
  int nStagedSchema,
  const char *zTable
){
  Table *pTab;
  int i, k, rc;

  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab || !IsVirtual(pTab) ) return SQLITE_OK;

  for(i=0; i<nWorkSchema; i++){
    struct TableEntry *pWork;
    int updated = 0;
    if( !aWorkSchema[i].zType
     || strcmp(aWorkSchema[i].zType, "table")!=0
     || !aWorkSchema[i].zName
     || sqlite3_stricmp(aWorkSchema[i].zName, zTable)==0
     || !sqlite3IsShadowTableOf(db, pTab, aWorkSchema[i].zName) ){
      continue;
    }
    pWork = doltliteFindTableByName(aWorking, nWorking, aWorkSchema[i].zName);
    if( !pWork ) continue;
    for(k=0; k<*pnStaged; k++){
      if( (*paStaged)[k].zName
       && sqlite3_stricmp((*paStaged)[k].zName, pWork->zName)==0 ){
        char *zDup = sqlite3_mprintf("%s", pWork->zName);
        if( !zDup ) return SQLITE_NOMEM;
        sqlite3_free((*paStaged)[k].zName);
        (*paStaged)[k] = *pWork;
        (*paStaged)[k].zName = zDup;
        updated = 1;
        break;
      }
    }
    if( !updated ){
      rc = addAppendTableEntry(context, paStaged, pnStaged, pWork);
      if( rc!=SQLITE_OK ) return rc;
    }
    addRemoveIndexEntriesOfTable(*paStaged, pnStaged,
                                 aStagedSchema, nStagedSchema,
                                 pWork->zName);
    rc = addAppendIndexEntriesOfTable(context, paStaged, pnStaged,
                                      aWorking, nWorking,
                                      aWorkSchema, nWorkSchema,
                                      pWork->zName);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static Module *addVtabModuleFromSql(sqlite3 *db, const char *zSql){
  const char *z = zSql;
  int type = 0, n = 0;
  char *zMod;
  Module *pMod;
  if( !z ) return 0;
  while( *z ){
    n = sqlite3GetToken((const u8*)z, &type);
    if( n==0 ) return 0;
    z += n;
    if( type==TK_USING ) break;
  }
  if( type!=TK_USING ) return 0;
  while( *z ){
    n = sqlite3GetToken((const u8*)z, &type);
    if( n==0 ) return 0;
    if( type!=TK_SPACE ) break;
    z += n;
  }
  if( n==0 ) return 0;
  zMod = sqlite3_mprintf("%.*s", n, z);
  if( !zMod ) return 0;
  sqlite3Dequote(zMod);
  pMod = (Module*)sqlite3HashFind(&db->aModule, zMod);
  sqlite3_free(zMod);
  return pMod;
}

/* Drop staged shadow entries of a dropped vtab via staged "<zTable>_"
** tables whose parent is CREATE VIRTUAL TABLE and missing from working. */
static int addRemoveShadowEntriesOfDroppedVtab(
  sqlite3 *db,
  struct TableEntry *aStaged,
  int *pnStaged,
  SchemaEntry *aStagedSchema,
  int nStagedSchema,
  struct TableEntry *aWorking,
  int nWorking,
  const char *zTable,
  char ***pazTouched,
  int *pnTouched
){
  SchemaEntry *pParent;
  Module *pMod;
  int (*xShadowName)(const char*) = 0;
  size_t nPrefix;
  int i, k;

  pParent = findSchemaEntry(aStagedSchema, nStagedSchema, zTable);
  if( !pParent || !pParent->zSql
   || sqlite3_strnicmp(pParent->zSql, "CREATE VIRTUAL", 14)!=0 ){
    return SQLITE_OK;
  }
  pMod = addVtabModuleFromSql(db, pParent->zSql);
  if( pMod && pMod->pModule && pMod->pModule->iVersion>=3 ){
    xShadowName = pMod->pModule->xShadowName;
  }
  nPrefix = strlen(zTable);
  for(i=0; i<nStagedSchema; i++){
    const char *zShadow = aStagedSchema[i].zName;
    char **azNew;
    char *zOwn;
    if( !aStagedSchema[i].zType
     || strcmp(aStagedSchema[i].zType, "table")!=0
     || !zShadow
     || sqlite3_strnicmp(zShadow, zTable, (int)nPrefix)!=0
     || zShadow[nPrefix]!='_'
     || (xShadowName && !xShadowName(zShadow + nPrefix + 1))
     || doltliteFindTableByName(aWorking, nWorking, zShadow) ){
      continue;
    }
    for(k=0; k<*pnStaged; ){
      if( aStaged[k].zName
       && sqlite3_stricmp(aStaged[k].zName, zShadow)==0 ){
        sqlite3_free(aStaged[k].zName);
        if( k+1<*pnStaged ){
          memmove(&aStaged[k], &aStaged[k+1],
                  (*pnStaged-k-1)*(int)sizeof(struct TableEntry));
        }
        (*pnStaged)--;
        continue;
      }
      k++;
    }
    addRemoveIndexEntriesOfTable(aStaged, pnStaged,
                                 aStagedSchema, nStagedSchema, zShadow);
    azNew = sqlite3_realloc((void*)*pazTouched,
                            (*pnTouched+1)*(int)sizeof(char*));
    zOwn = azNew ? sqlite3_mprintf("%s", zShadow) : 0;
    if( azNew ) *pazTouched = azNew;
    if( !azNew || !zOwn ){
      sqlite3_free(zOwn);
      return SQLITE_NOMEM;
    }
    (*pazTouched)[(*pnTouched)++] = zOwn;
  }
  return SQLITE_OK;
}

static int addStageNamedTables(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const ProllyHash *pWorkingHash,
  int argc,
  sqlite3_value **argv,
  int bForce,
  int bStageDrop
){
  struct TableEntry *aWorking = 0;
  struct TableEntry *aStaged = 0;
  struct TableEntry *aHead = 0;
  int nWorking = 0;
  int nStaged = 0;
  int nHead = 0;
  int i;
  int updateMaster = 0;
  /* Views and triggers are master rows with no catalog entry, which
  ** dolt_status reports under one name. Naming it stages that whole set. */
  int stageSchemas = 0;
  int stageDatabase = 0;
  ProllyHash metaSource;
  int rc;

  SchemaEntry *aWorkSchema = 0;
  SchemaEntry *aStagedSchema = 0;
  int nWorkSchema = 0;
  int nStagedSchema = 0;
  /* Master rows that follow WORKING: named tables plus a staged vtab's shadows.
  ** Names are borrowed from argv/schema arrays. */
  char **azTouched = 0;
  int nTouched = 0;

  #define ADDNAMED_FREE_ALL() do { \
    int ft_; \
    for(ft_=0; ft_<nTouched; ft_++) sqlite3_free(azTouched[ft_]); \
    sqlite3_free((void*)azTouched); \
    freeSchemaEntries(aWorkSchema, nWorkSchema); \
    freeSchemaEntries(aStagedSchema, nStagedSchema); \
    doltliteFreeCatalog(aWorking, nWorking); \
    doltliteFreeCatalog(aStaged, nStaged); \
    doltliteFreeCatalog(aHead, nHead); \
  } while(0)

  #define ADDNAMED_TOUCH(zN) do { \
    char **azNew = sqlite3_realloc((void*)azTouched, \
        (nTouched+1)*(int)sizeof(char*)); \
    char *zOwn_ = azNew ? sqlite3_mprintf("%s", (zN)) : 0; \
    if( azNew ) azTouched = azNew; \
    if( !azNew || !zOwn_ ){ \
      ADDNAMED_FREE_ALL(); \
      sqlite3_result_error_nomem(context); \
      return SQLITE_NOMEM; \
    } \
    azTouched[nTouched++] = zOwn_; \
  } while(0)

  rc = addLoadWorkingAndStagedCatalogs(db, pWorkingHash,
                                       &aWorking, &nWorking,
                                       &aStaged, &nStaged);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to load staged catalog", rc);
    return rc;
  }

  {
    ProllyHash headCat;
    rc = doltliteGetHeadCatalogHash(db, &headCat);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&headCat) ){
      rc = doltliteLoadCatalog(db, &headCat, &aHead, &nHead, 0);
    }
    if( rc!=SQLITE_OK ){
      ADDNAMED_FREE_ALL();
      sqlite3_result_error(context, "failed to load head catalog", -1);
      return rc;
    }
  }

  {
    doltliteGetSessionStaged(db, &metaSource);
    if( prollyHashIsEmpty(&metaSource) ){
      rc = doltliteGetHeadCatalogHash(db, &metaSource);
      if( rc!=SQLITE_OK ){
        ADDNAMED_FREE_ALL();
        sqlite3_result_error_code(context, rc);
        return rc;
      }
    }
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pWorkingHash,
                               &aWorkSchema, &nWorkSchema);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&metaSource) ){
      rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &metaSource,
                                 &aStagedSchema, &nStagedSchema);
    }
    if( rc==SQLITE_OK ){
      Pgno offset;
      rc = doltliteDisjoinCatalogEntries(db, aWorking, nWorking,
                                         aStaged, nStaged, &offset);
      if( rc==SQLITE_OK ){
        for(i=0; i<nStagedSchema; i++){
          if( aStagedSchema[i].iRootpage>1 ){
            aStagedSchema[i].iRootpage += offset;
          }
        }
      }
    }
    if( rc!=SQLITE_OK ){
      ADDNAMED_FREE_ALL();
      doltliteVcResultErrorCode(context, db, "failed to load schema for staging", rc);
      return rc;
    }
  }

  for(i=0; i<argc; i++){
    const char *zTable = (const char*)sqlite3_value_text(argv[i]);
    Table *pLive;
    Pgno iTable = 0;
    int j;
    if( !zTable || strcmp(zTable, ".")==0 ) continue;
    for(j=0; j<i; j++){
      const char *zPrior = (const char*)sqlite3_value_text(argv[j]);
      if( zPrior && sqlite3_stricmp(zPrior, zTable)==0 ) break;
    }
    if( j<i ) continue;

    if( sqlite3_stricmp(zTable, "dolt_database")==0 ){
      metaSource = *pWorkingHash;
      stageDatabase = 1;
      continue;
    }
    if( sqlite3_stricmp(zTable, "dolt_schemas")==0
     && !sqlite3FindTable(db, zTable, "main") ){
      if( !bForce && !doltliteSchemaHasViewOrTrigger(aStagedSchema, nStagedSchema) ){
        int ignored = 0;
        rc = addCheckIgnore(db, context, "dolt_schemas", &ignored);
        if( rc!=SQLITE_OK ){ ADDNAMED_FREE_ALL(); return rc; }
        if( ignored ) continue;
      }
      stageSchemas = 1;
      updateMaster = 1;
      continue;
    }

    pLive = sqlite3FindTable(db, zTable, "main");
    if( pLive ) zTable = pLive->zName;

    if( !bForce ){
      int ignored = 0;
      rc = addCheckIgnore(db, context, zTable, &ignored);
      if( rc!=SQLITE_OK ){
        ADDNAMED_FREE_ALL();
        return rc;
      }
      if( ignored ) continue;
    }

    /* Vtabs have no catalog entry; commit content is the shadow tables. Stage
    ** those and adopt the working master so the vtab schema row travels too. */
    {
      if( pLive && IsVirtual(pLive) ){
        int w;
        /* If zTable was previously a regular table in STAGED, remove its
        ** TableEntry and index entries before staging the new vtab shadows. */
        for(j=0; j<nStaged; ){
          if( aStaged[j].zName
           && sqlite3_stricmp(aStaged[j].zName, zTable)==0 ){
            sqlite3_free(aStaged[j].zName);
            if( j+1<nStaged ){
              memmove(&aStaged[j], &aStaged[j+1],
                      (nStaged-j-1)*(int)sizeof(struct TableEntry));
            }
            nStaged--;
            continue;
          }
          j++;
        }
        addRemoveIndexEntriesOfTable(aStaged, &nStaged,
                                     aStagedSchema, nStagedSchema, zTable);
        /* If zTable was previously a vtab in STAGED with a different module
        ** or larger shadow set, remove any obsolete staged shadow tables. */
        rc = addRemoveShadowEntriesOfDroppedVtab(db, aStaged, &nStaged,
                                                 aStagedSchema, nStagedSchema,
                                                 aWorking, nWorking, zTable,
                                                 &azTouched, &nTouched);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          sqlite3_result_error_code(context, rc);
          return rc;
        }
        rc = addStageShadowTablesOf(db, context, &aStaged, &nStaged,
                                    aWorking, nWorking,
                                    aWorkSchema, nWorkSchema,
                                    aStagedSchema, nStagedSchema, zTable);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          return rc;
        }
        ADDNAMED_TOUCH(zTable);
        for(w=0; w<nWorkSchema; w++){
          if( aWorkSchema[w].zType
           && strcmp(aWorkSchema[w].zType, "table")==0
           && aWorkSchema[w].zName
           && sqlite3_stricmp(aWorkSchema[w].zName, zTable)!=0
           && sqlite3IsShadowTableOf(db, pLive, aWorkSchema[w].zName) ){
            ADDNAMED_TOUCH(aWorkSchema[w].zName);
          }
        }
        updateMaster = 1;
        continue;
      }
    }

    rc = (pLive && IsView(pLive))
       ? SQLITE_ERROR
       : doltliteResolveTableName(db, zTable, &iTable);
    if( rc!=SQLITE_OK ){
      int found = 0;
      Pgno iDroppedTable = 0;
      for(j=0; j<nStaged; j++){
        if( aStaged[j].zName && sqlite3_stricmp(aStaged[j].zName, zTable)==0 ){
          iDroppedTable = aStaged[j].iTable;
          found = 1;
          break;
        }
      }
      if( found ){
        struct TableEntry *pRenameMate = 0;
        rc = doltliteCatalogRenameMate(db, aHead, nHead, aStaged, nStaged,
                                       aWorking, nWorking,
                                       &aStaged[j], 1, &pRenameMate);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          sqlite3_result_error_code(context, rc);
          return rc;
        }
        /* Checkout of "." from a ref deletes the name. An untracked
        ** table with the same shape is not that delete. */
        if( pRenameMate && !bStageDrop ) continue;
      }
      if( !found
       && doltliteSchemaEntryIsVtab(
            findSchemaEntry(aStagedSchema, nStagedSchema, zTable)) ){
        /* Dropped vtab: staged schema row but no entry; master adoption stages removal. */
        found = 1;
      }
      if( !found ){
        for(j=0; j<nTouched; j++){
          if( sqlite3_stricmp(azTouched[j], zTable)==0 ){
            found = 1;
            break;
          }
        }
        if( found ) continue;
      }
      if( found ){
        for(j=0; j<nStaged; ){
          int removeEntry = 0;
          if( iDroppedTable!=0 && aStaged[j].iTable==iDroppedTable ){
            removeEntry = 1;
          }else if( aStaged[j].zName && sqlite3_stricmp(aStaged[j].zName, zTable)==0 ){
            removeEntry = 1;
          }
          if( removeEntry ){
            sqlite3_free(aStaged[j].zName);
            if( j+1 < nStaged ){
              memmove(&aStaged[j], &aStaged[j+1],
                      (nStaged-j-1) * (int)sizeof(struct TableEntry));
            }
            nStaged--;
            continue;
          }
          j++;
        }
        addRemoveIndexEntriesOfTable(aStaged, &nStaged,
                                     aStagedSchema, nStagedSchema, zTable);
        rc = addRemoveShadowEntriesOfDroppedVtab(db, aStaged, &nStaged,
                                                 aStagedSchema, nStagedSchema,
                                                 aWorking, nWorking, zTable,
                                                 &azTouched, &nTouched);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          sqlite3_result_error_code(context, rc);
          return rc;
        }
        ADDNAMED_TOUCH(zTable);
        updateMaster = 1;
      }
      if( !found ){
        char *zErr = sqlite3_mprintf("table not found: %s", zTable);
        ADDNAMED_FREE_ALL();
        if( zErr ){
          sqlite3_result_error(context, zErr, -1);
          sqlite3_free(zErr);
        }else{
          sqlite3_result_error_nomem(context);
        }
        return SQLITE_ERROR;
      }
      continue;
    }

    /* Working numbers can disagree with the live schema: a rebase pause
    ** re-adopts a baseline whose catalog includes dolt_rebase, and table
    ** numbers follow sorted names. The live number is then a neighbour.
    ** Pair the flushed working entry by name. */
    for(j=0; j<nWorking; j++){
      if( aWorking[j].zName && strcmp(aWorking[j].zName, zTable)==0 ){
        int k;
        int updated = 0;
        int iRetired = -1;
        struct TableEntry *pRenameMate = 0;
        iTable = aWorking[j].iTable;
        updateMaster = 1;
        /* Rename pairs by content identity, not number: numbers are
        ** canonical-by-sorted-name (drop+create reuses; sort-shift rename changes). */
        rc = doltliteCatalogRenameMate(db, aHead, nHead, aStaged, nStaged,
                                       aWorking, nWorking,
                                       &aWorking[j], 0, &pRenameMate);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          sqlite3_result_error_code(context, rc);
          return rc;
        }
        for(k=0; k<nStaged; k++){
          int nameMatch = aStaged[k].zName && aWorking[j].zName
            && strcmp(aStaged[k].zName, aWorking[j].zName)==0;
          int rootMatch = aStaged[k].iTable==iTable;
          /* An unnamed staged entry on a number match may be an index; pair only
          ** when the staged schema says this number is this table. */
          int unnamedRootMatch = 0;
          int renameRootMatch = (pRenameMate==&aStaged[k]);
          if( rootMatch && !aStaged[k].zName && aWorking[j].zName ){
            int r;
            for(r=0; r<nStagedSchema; r++){
              if( aStagedSchema[r].iRootpage==aStaged[k].iTable
               && aStagedSchema[r].zType
               && strcmp(aStagedSchema[r].zType, "table")==0
               && aStagedSchema[r].zName
               && strcmp(aStagedSchema[r].zName, aWorking[j].zName)==0 ){
                unnamedRootMatch = 1;
                break;
              }
            }
          }
          if( nameMatch || unnamedRootMatch || renameRootMatch ){
            int nameChanged =
              (!aStaged[k].zName) != (!aWorking[j].zName)
              || (aStaged[k].zName && aWorking[j].zName
                  && strcmp(aStaged[k].zName, aWorking[j].zName)!=0);
            char *zDup;
            /* A rename retires the old name; its rows (and old-tbl_name indexes)
            ** must follow WORKING too. */
            if( nameChanged && aStaged[k].zName ){
              ADDNAMED_TOUCH(aStaged[k].zName);
              iRetired = nTouched-1;
            }
            zDup = aWorking[j].zName
                           ? sqlite3_mprintf("%s", aWorking[j].zName) : 0;
            if( aWorking[j].zName && !zDup ){
              ADDNAMED_FREE_ALL();
              sqlite3_result_error_nomem(context);
              return SQLITE_NOMEM;
            }
            sqlite3_free(aStaged[k].zName);
            aStaged[k] = aWorking[j];
            aStaged[k].zName = zDup;
            updated = 1;
            break;
          }
        }
        if( !updated ){
          rc = addAppendTableEntry(context, &aStaged, &nStaged, &aWorking[j]);
          if( rc!=SQLITE_OK ){
            ADDNAMED_FREE_ALL();
            return rc;
          }
        }
        /* Indexes travel with the table. A staged rename's index entries resolve
        ** through the OLD name, so drop the retired name's entries too. */
        addRemoveIndexEntriesOfTable(aStaged, &nStaged,
                                     aStagedSchema, nStagedSchema, zTable);
        if( iRetired>=0 ){
          addRemoveIndexEntriesOfTable(aStaged, &nStaged,
                                       aStagedSchema, nStagedSchema,
                                       azTouched[iRetired]);
        }
        rc = addAppendIndexEntriesOfTable(context, &aStaged, &nStaged,
                                          aWorking, nWorking,
                                          aWorkSchema, nWorkSchema, zTable);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          return rc;
        }
        rc = addStageShadowTablesOf(db, context, &aStaged, &nStaged,
                                    aWorking, nWorking,
                                    aWorkSchema, nWorkSchema,
                                    aStagedSchema, nStagedSchema, zTable);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          return rc;
        }
        /* If zTable was previously a virtual table in STAGED, remove all of
        ** its obsolete shadow tables from STAGED and staged sqlite_master. */
        rc = addRemoveShadowEntriesOfDroppedVtab(db, aStaged, &nStaged,
                                                 aStagedSchema, nStagedSchema,
                                                 aWorking, nWorking, zTable,
                                                 &azTouched, &nTouched);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          sqlite3_result_error_code(context, rc);
          return rc;
        }
        ADDNAMED_TOUCH(zTable);
        break;
      }
    }
  }

  if( !updateMaster && !stageDatabase ){
    ADDNAMED_FREE_ALL();
    return SQLITE_OK;
  }

  /* Settle numbering before composing the master. Alignment uses working
  ** numbers; stale entries move off numbers working may have reused. */
  doltliteAlignStagedEntriesToWorking(aWorking, nWorking, aStaged, nStaged);
  doltliteRenumberStaleStagedEntries(aStaged, nStaged, aWorking, nWorking);

  if( updateMaster ){
    struct TableEntry *pWorkingMaster = doltliteFindTableByNumber(aWorking, nWorking, 1);
    struct TableEntry *pStagedMaster = doltliteFindTableByNumber(aStaged, nStaged, 1);
    if( pWorkingMaster ){
      /* Compose staged master: table/index from working, view/trigger from prior
      ** staged. Wholesale adoption would commit unstaged view/trigger changes. */
      ProllyHash composedRoot;
      char *zErr = 0;
      rc = doltliteBuildNamedStageMasterRoot(db,
              &pWorkingMaster->root, pWorkingMaster->flags,
              pStagedMaster ? &pStagedMaster->root : 0,
              pStagedMaster ? pStagedMaster->flags : 0,
              (const char**)azTouched, nTouched,
              aStaged, nStaged, stageSchemas,
              &composedRoot, &zErr);
      if( rc!=SQLITE_OK ){
        if( zErr ) sqlite3_result_error(context, zErr, -1);
        sqlite3_free(zErr);
        ADDNAMED_FREE_ALL();
        sqlite3_result_error_code(context, rc);
        return rc;
      }
      if( pStagedMaster ){
        pStagedMaster->root = composedRoot;
        pStagedMaster->schemaHash = pWorkingMaster->schemaHash;
        pStagedMaster->flags = pWorkingMaster->flags;
      }else{
        struct TableEntry composed = *pWorkingMaster;
        composed.zName = 0;
        composed.root = composedRoot;
        rc = addAppendTableEntry(context, &aStaged, &nStaged, &composed);
        if( rc!=SQLITE_OK ){
          ADDNAMED_FREE_ALL();
          return rc;
        }
      }
    }
  }

  rc = addWriteStagedCatalog(db, cs, aStaged, nStaged, 0, &metaSource);
  ADDNAMED_FREE_ALL();
  #undef ADDNAMED_TOUCH
  #undef ADDNAMED_FREE_ALL
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
  }
  return rc;
}

/* An AUTOINCREMENT table cannot be opened for insert without
** sqlite_sequence. Staging the first such table by name takes
** sqlite_sequence with it, or the commit holds a schema stock SQLite can
** never produce. */
int doltliteStageNamedTables(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const ProllyHash *pWorkingHash,
  int argc,
  sqlite3_value **argv,
  int bForce,
  int bStageDrop
){
  struct TableEntry *aWorking = 0, *aStaged = 0;
  int nWorking = 0, nStaged = 0;
  sqlite3_value **aArg;
  sqlite3_value *pSeq;
  int bAutoinc = 0;
  int i, rc;

  if( !DbHasProperty(db, 0, DB_SchemaLoaded) ){
    rc = doltlitePrimeSchemaCache(db);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(context, db, "failed to load schema", rc);
      return rc;
    }
  }

  for(i=0; i<argc && !bAutoinc; i++){
    const char *zTable = (const char*)sqlite3_value_text(argv[i]);
    Table *pTab = zTable ? sqlite3FindTable(db, zTable, "main") : 0;
    if( pTab && (pTab->tabFlags & TF_Autoincrement)!=0 ) bAutoinc = 1;
  }
  if( bAutoinc ){
    rc = addLoadWorkingAndStagedCatalogs(db, pWorkingHash, &aWorking,
                                         &nWorking, &aStaged, &nStaged);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(context, db, "failed to load staged catalog",
                                rc);
      return rc;
    }
    bAutoinc = doltliteFindTableByName(aWorking, nWorking, "sqlite_sequence")
            && !doltliteFindTableByName(aStaged, nStaged, "sqlite_sequence");
    doltliteFreeCatalog(aWorking, nWorking);
    doltliteFreeCatalog(aStaged, nStaged);
  }
  if( !bAutoinc ){
    return addStageNamedTables(db, context, cs, pWorkingHash, argc, argv,
                               bForce, bStageDrop);
  }
  aArg = sqlite3_malloc64((argc+1)*sizeof(sqlite3_value*));
  pSeq = sqlite3ValueNew(db);
  if( !aArg || !pSeq ){
    sqlite3_free(aArg);
    sqlite3ValueFree(pSeq);
    sqlite3_result_error_nomem(context);
    return SQLITE_NOMEM;
  }
  sqlite3ValueSetStr(pSeq, -1, "sqlite_sequence", SQLITE_UTF8, SQLITE_STATIC);
  memcpy(aArg, argv, argc*sizeof(sqlite3_value*));
  aArg[argc] = pSeq;
  rc = addStageNamedTables(db, context, cs, pWorkingHash, argc+1, aArg,
                           bForce, bStageDrop);
  sqlite3_free(aArg);
  sqlite3ValueFree(pSeq);
  return rc;
}

static int doltliteStageArgsAndPersist(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  int argc,
  sqlite3_value **argv,
  int stageAll,
  int bForce
){
  ProllyHash workingHash;
  ProllyHash savedStaged;
  int rc;
  int bBegan = 0;

  if( db->autoCommit && db->nVdbeWrite==0 ){
    rc = sqlite3_exec(db, "BEGIN IMMEDIATE", 0, 0, 0);
    bBegan = !db->autoCommit;
    if( rc!=SQLITE_OK ) goto stage_done;
  }
  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ){
    doltliteCmdResultWriteTxnError(context, db, rc);
    goto stage_done;
  }

  doltliteGetSessionStaged(db, &savedStaged);

  rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to sync virtual tables", rc);
    goto stage_done;
  }

  rc = doltliteFlushCatalogToHash(db, &workingHash);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, sqlite3_context_db_handle(context),
        "failed to flush", rc);
    goto stage_done;
  }

  if( stageAll ){
    rc = addStageAllTables(db, context, cs, &workingHash, bForce, 0, 0, 0, 0);
  }else{
    rc = doltliteStageNamedTables(db, context, cs, &workingHash, argc, argv,
                                  bForce, 0);
  }
  if( rc!=SQLITE_OK ) goto stage_done;

  rc = doltlitePersistOrSaveWorkingSet(db);
  if( rc!=SQLITE_OK ){
    int restoreRc = doltliteSetSessionStaged(db, &savedStaged);
    sqlite3_result_error_code(context, rc);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
  }

stage_done:
  if( bBegan && rc==SQLITE_OK ){
    doltliteTestPause("DOLTLITE_PAUSE_BEFORE_PERSIST");
    rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
  }
  if( bBegan && rc!=SQLITE_OK && !db->autoCommit ){
    int rc2;
    db->nVcInterruptMask++;
    rc2 = sqlite3_exec(db, "ROLLBACK", 0, 0, 0);
    if( rc2!=SQLITE_OK ){
      sqlite3RollbackAll(db, SQLITE_OK);
      sqlite3CloseSavepoints(db);
      db->autoCommit = 1;
      rc = rc2;
    }
    db->nVcInterruptMask--;
  }
  return rc;
}

static void doltliteAddFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  int sealTopLevel = doltliteSavepointIsTopLevelTxn(db)
                  && !doltliteSessionHasUnresolvedConflicts(db);
  int stageAll = 0;
  int force = 0;
  DoltliteCmdArgs args;
  DoltliteCmdOption aOption[] = {
    { "all", 'A', DOLTLITE_CMD_OPTION_FLAG, &stageAll, 0 },
    { "force", 'f', DOLTLITE_CMD_OPTION_FLAG, &force, 0 }
  };
  int rc;
  int i;
  int nTables = 0;
  int parsed = 0;
  int opRc = SQLITE_OK;

  memset(&args, 0, sizeof(args));

  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  if( !cs ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    goto add_cleanup;
  }
  if( argc==0 ){
    sqlite3_result_error(context, "dolt_add requires table name or '-A'", -1);
    goto add_cleanup;
  }
  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) goto add_cleanup;
  /* '.' means every table only when it is the sole table argument. Mixed
  ** with names, each '.' is a table that does not exist. -A still stages
  ** everything and ignores table arguments. */
  if( !stageAll ){
    int nDot = 0;
    for(i=0; i<args.nPositional; i++){
      if( strcmp(args.azPositional[i], ".")==0 ) nDot++;
    }
    if( nDot==1 && args.nPositional==1 ){
      stageAll = 1;
    }else if( nDot>0 ){
      sqlite3_str *pList = sqlite3_str_new(db);
      char *zList;
      char *zErr;
      int first = 1;
      for(i=0; i<args.nPositional; i++){
        if( strcmp(args.azPositional[i], ".")!=0 ) continue;
        if( !first ) sqlite3_str_appendall(pList, ", ");
        sqlite3_str_appendall(pList, ".");
        first = 0;
      }
      zList = sqlite3_str_finish(pList);
      if( !zList ){
        sqlite3_result_error_nomem(context);
        goto add_cleanup;
      }
      zErr = sqlite3_mprintf("error: the table(s) %s do not exist", zList);
      sqlite3_free(zList);
      if( zErr ){
        sqlite3_result_error(context, zErr, -1);
        sqlite3_free(zErr);
      }else{
        sqlite3_result_error_nomem(context);
      }
      goto add_cleanup;
    }else{
      nTables = args.nPositional;
    }
  }
  if( !stageAll && nTables==0 ){
    sqlite3_result_error(context, "dolt_add requires table name or '-A'", -1);
    goto add_cleanup;
  }

  for(i=0; !stageAll && i<nTables; i++){
    if( doltliteRefuseShadowTableArg(context, db, args.azPositional[i]) ){
      goto add_cleanup;
    }
  }

  parsed = 1;
  opRc = doltliteStageArgsAndPersist(
      db, context, cs, nTables, args.apPositional, stageAll, force);
  if( opRc!=SQLITE_OK ) goto add_cleanup;

  sqlite3_result_int(context, 0);

add_cleanup:
  if( sealTopLevel ){
    rc = doltliteVcSealTopLevelSavepointTxn(db);
    if( rc==SQLITE_OK && parsed && opRc==SQLITE_OK ){
      rc = doltliteStageArgsAndPersist(
          db, context, cs, nTables, args.apPositional, stageAll, force);
      if( rc!=SQLITE_OK ){
        opRc = rc;
      }
    }
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
    }else if( opRc!=SQLITE_OK ){
      sqlite3_result_error_code(context, opRc);
    }
  }else if( opRc!=SQLITE_OK ){
    sqlite3_result_error_code(context, opRc);
  }
  doltliteCmdArgsClear(&args);
}



int doltliteAddStageAll(sqlite3 *db, sqlite3_context *context, int bForce){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash workingHash;
  int rc;

  if( !cs ){
    sqlite3_result_error(context, "failed to flush", -1);
    return SQLITE_ERROR;
  }
  rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to sync virtual tables", rc);
    return rc;
  }
  rc = doltliteFlushCatalogToHash(db, &workingHash);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, sqlite3_context_db_handle(context),
        "failed to flush", rc);
    return rc;
  }
  return addStageAllTables(db, context, cs, &workingHash, bForce, 0, 0, 0, 0);
}

int doltliteComposeStageAll(
  sqlite3 *db,
  sqlite3_context *context,
  const ProllyHash *pWorking,
  const ProllyHash *pHead,
  const ProllyHash *pStaged,
  int bOnPlan,
  ProllyHash *pOut
){
  return addStageAllTables(db, context, doltliteGetChunkStore(db),
      pWorking, 0, pHead, pStaged, bOnPlan, pOut);
}

int doltliteAddRegister(sqlite3 *db){
  return doltliteCreateCommandFunc(db, "dolt_add", -1,
                                 doltliteAddFunc);
}

#endif
