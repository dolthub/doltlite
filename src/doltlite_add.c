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
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_add_int.h"
#include <stddef.h>
#include "doltlite_ignore.h"

#include <string.h>
#include <ctype.h>
#include <time.h>

static int addCheckIgnore(
  sqlite3 *db, sqlite3_context *context, const char *zName, int *pIgnored
){
  return doltliteCheckIgnoreContextAt(db, context, zName, pIgnored, 0, 0);
}

static int addAppendTableEntry(
  sqlite3_context *context,
  struct TableEntry **paEntries,
  int *pnEntries,
  const struct TableEntry *pEntry
){
  int rc = doltliteCatalogAppendEntry(paEntries, pnEntries, pEntry);
  if( rc==SQLITE_NOMEM && context ) sqlite3_result_error_nomem(context);
  return rc;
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



static void doltliteAlignStagedEntriesToWorking(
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
      pWorking = doltliteFindTableByNameNoCase(aWorking, nWorking,
                                               aStaged[i].zName);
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
static void doltliteRenumberStaleStagedEntries(
  struct TableEntry *aStaged, int nStaged,
  struct TableEntry *aWorking, int nWorking
){
  Pgno iNext = doltliteNextTableNumber(aWorking, nWorking);
  Pgno iNextStaged = doltliteNextTableNumber(aStaged, nStaged);
  int i;
  if( iNextStaged > iNext ) iNext = iNextStaged;
  for(i=0; i<nStaged; i++){
    if( aStaged[i].iTable<=1 || !aStaged[i].zName ) continue;
    if( doltliteFindTableByNameNoCase(aWorking, nWorking,
                                      aStaged[i].zName) ) continue;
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

  rc = doltliteLoadEffectiveStagedHash(db, &stagedHash);
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedHash) ){
    rc = doltliteLoadCatalog(db, &stagedHash, paStaged, pnStaged, 0);
  }
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(*paWorking, *pnWorking);
    *paWorking = 0;
    *pnWorking = 0;
  }
  return rc;
}

int doltliteDisjoinCatalogWithSchema(
  sqlite3 *db,
  struct TableEntry *aWorking, int nWorking,
  struct TableEntry *aStaged, int nStaged,
  SchemaEntry *aStagedSchema, int nStagedSchema
){
  Pgno offset = 0;
  int i;
  int rc = doltliteDisjoinCatalogEntries(db, aWorking, nWorking,
                                         aStaged, nStaged, &offset);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nStagedSchema; i++){
    if( aStagedSchema[i].iRootpage>1 ){
      aStagedSchema[i].iRootpage += offset;
    }
  }
  return SQLITE_OK;
}

int doltliteComposeAndInstallMaster(
  sqlite3 *db,
  struct TableEntry *aSrc, int nSrc,
  struct TableEntry **paDst, int *pnDst,
  const char **azTouched, int nTouched,
  int bSchemas, int bAlignToSrc, int bAllowEmptySrcMaster,
  char **pzErr
){
  struct TableEntry *pSrcMaster;
  struct TableEntry *pDstMaster;
  ProllyHash emptyMaster;
  ProllyHash composedRoot;
  const ProllyHash *pSrcRoot;
  u8 srcFlags;
  int rc;

  if( bAlignToSrc ){
    doltliteAlignStagedEntriesToWorking(aSrc, nSrc, *paDst, *pnDst);
    doltliteRenumberStaleStagedEntries(*paDst, *pnDst, aSrc, nSrc);
  }
  pSrcMaster = doltliteFindTableByNumber(aSrc, nSrc, 1);
  pDstMaster = doltliteFindTableByNumber(*paDst, *pnDst, 1);
  if( !pSrcMaster ){
    if( !bAllowEmptySrcMaster || !pDstMaster ) return SQLITE_OK;
    memset(&emptyMaster, 0, sizeof(emptyMaster));
    pSrcRoot = &emptyMaster;
    srcFlags = pDstMaster->flags;
  }else{
    if( bAllowEmptySrcMaster && !pDstMaster ) return SQLITE_OK;
    pSrcRoot = &pSrcMaster->root;
    srcFlags = pSrcMaster->flags;
  }

  rc = doltliteBuildNamedStageMasterRoot(db,
          pSrcRoot, srcFlags,
          pDstMaster ? &pDstMaster->root : 0,
          pDstMaster ? pDstMaster->flags : 0,
          azTouched, nTouched,
          *paDst, *pnDst, bSchemas,
          &composedRoot, pzErr);
  if( rc!=SQLITE_OK ) return rc;

  if( pDstMaster ){
    pDstMaster->root = composedRoot;
    if( pSrcMaster && !bAllowEmptySrcMaster ){
      pDstMaster->schemaHash = pSrcMaster->schemaHash;
      pDstMaster->flags = pSrcMaster->flags;
    }
  }else{
    struct TableEntry composed = *pSrcMaster;
    composed.zName = 0;
    composed.root = composedRoot;
    rc = doltliteCatalogAppendEntry(paDst, pnDst, &composed);
  }
  return rc;
}

int doltliteWriteCatalogEntries(
  sqlite3 *db,
  ChunkStore *cs,
  struct TableEntry *aEntries,
  int nEntries,
  const ProllyHash *pMetaSource,
  ProllyHash *pHashOut
){
  u8 *buf = 0;
  int nBuf = 0;
  ProllyHash newHash;
  int rc = pMetaSource
      ? doltliteSerializeCatalogEntriesFromCatalog(db, aEntries, nEntries,
          pMetaSource, &buf, &nBuf)
      : doltliteSerializeCatalogEntries(db, aEntries, nEntries, &buf, &nBuf);
  if( rc==SQLITE_OK ){
    rc = chunkStorePutCatalog(cs, buf, nBuf, &newHash);
  }
  sqlite3_free(buf);
  if( rc==SQLITE_OK ){
    if( pHashOut ) *pHashOut = newHash;
    else rc = doltliteSetSessionStaged(db, &newHash);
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

/* True when the catalogs' index schema rows for zTable differ. Index
** changes have no named catalog entry, so status/diff use this. */
int doltliteIndexSchemaRowsDifferForTable(
  SchemaEntry *aA, int nA,
  SchemaEntry *aB, int nB,
  const char *zTable
){
  int i, j, nMatchA = 0, nBForTable = 0;
  if( aA==aB && nA==nB ) return 0;
  for(i=0; i<nA; i++){
    int found = 0;
    if( !aA[i].zType || aA[i].zType[0]!='i' || strcmp(aA[i].zType, "index")!=0
     || !aA[i].zTblName || sqlite3_stricmp(aA[i].zTblName, zTable)!=0 ){
      continue;
    }
    for(j=0; j<nB; j++){
      if( aB[j].zType && aB[j].zType[0]=='i' && strcmp(aB[j].zType, "index")==0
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
    if( aB[j].zType && aB[j].zType[0]=='i' && strcmp(aB[j].zType, "index")==0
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

static int addFindShadowVtabIdx(
  sqlite3 *db,
  const SchemaEntry *aSchema,
  int nSchema,
  const char *zName
){
  int j;
  for(j=0; j<nSchema; j++){
    if( doltliteVtabShadowNameMatch(db, &aSchema[j], zName) ) return j;
  }
  return -1;
}

typedef struct AddStageAllCtx AddStageAllCtx;
struct AddStageAllCtx {
  struct TableEntry *aWorking, *aStaged, *aHead;
  SchemaEntry *aWorkSchema, *aStagedSchema;
  u8 *aUseWorking, *aKeepStaged, *aUseWorkVtab, *aKeepStagedVtab;
  int nWorking, nStaged, nHead, nWorkSchema, nStagedSchema;
  int bForce, onPlan, useWorkingHash, bStageSchemas, skippedPlan;
  const ProllyHash *pIgnoreCat;
  AddNameIndex workingIdx;
  DoltliteIgnoreSet *pIgnore;
};

static int addComposeStageAllMaster(
  sqlite3 *db, const AddStageAllCtx *s, struct TableEntry *aNew, int nNew
){
  const char **azTouched = 0;
  struct TableEntry *pWorkingMaster, *pStagedMaster, *pNewMaster;
  ProllyHash composedRoot;
  int nTouched = 0;
  int nMaxTouched = s->nWorking + s->nStaged + s->nWorkSchema + s->nStagedSchema;
  int i, rc = SQLITE_OK;

  if( nMaxTouched>0 ){
    azTouched = sqlite3_malloc64((sqlite3_uint64)nMaxTouched * sizeof(*azTouched));
    if( !azTouched ) return SQLITE_NOMEM;
  }
  for(i=0; i<s->nWorking; i++){
    if( s->aWorking[i].iTable>1 && s->aWorking[i].zName && s->aUseWorking[i] ){
      azTouched[nTouched++] = s->aWorking[i].zName;
    }
  }
  for(i=0; i<s->nStaged; i++){
    if( s->aStaged[i].iTable>1 && s->aStaged[i].zName && !s->aKeepStaged[i] ){
      azTouched[nTouched++] = s->aStaged[i].zName;
    }
  }
  for(i=0; i<s->nWorkSchema; i++){
    if( doltliteSchemaEntryIsVtab(&s->aWorkSchema[i])
     && (!s->aUseWorkVtab || s->aUseWorkVtab[i]) ){
      azTouched[nTouched++] = s->aWorkSchema[i].zName;
    }
  }
  for(i=0; i<s->nStagedSchema; i++){
    if( doltliteSchemaEntryIsVtab(&s->aStagedSchema[i])
     && (!s->aKeepStagedVtab || !s->aKeepStagedVtab[i]) ){
      azTouched[nTouched++] = s->aStagedSchema[i].zName;
    }
  }
  pWorkingMaster = doltliteFindTableByNumber(s->aWorking, s->nWorking, 1);
  pStagedMaster = doltliteFindTableByNumber(s->aStaged, s->nStaged, 1);
  pNewMaster = doltliteFindTableByNumber(aNew, nNew, 1);
  if( !pWorkingMaster || !pNewMaster ){
    rc = SQLITE_CORRUPT;
  }else{
    rc = doltliteBuildNamedStageMasterRoot(db,
            &pWorkingMaster->root, pWorkingMaster->flags,
            pStagedMaster ? &pStagedMaster->root : 0,
            pStagedMaster ? pStagedMaster->flags : 0,
            azTouched, nTouched, aNew, nNew, s->bStageSchemas, &composedRoot, 0);
    if( rc==SQLITE_OK ){
      pNewMaster->root = composedRoot;
      pNewMaster->schemaHash = pWorkingMaster->schemaHash;
      pNewMaster->flags = pWorkingMaster->flags;
    }
  }
  sqlite3_free(azTouched);
  return rc;
}

static int addWorkingTableUnchanged(
  const AddStageAllCtx *p, const struct TableEntry *pWorking
){
  const char *zName = pWorking->zName;
  const struct TableEntry *pStaged =
      doltliteFindTableByName(p->aStaged, p->nStaged, zName);
  return pStaged
      && pStaged->flags==pWorking->flags
      && prollyHashCompare(&pStaged->root, &pWorking->root)==0
      && prollyHashCompare(&pStaged->schemaHash, &pWorking->schemaHash)==0
      && !doltliteIndexSchemaRowsDifferForTable(p->aStagedSchema, p->nStagedSchema,
                                               p->aWorkSchema, p->nWorkSchema,
                                               zName);
}

static int addCheckWorkingIgnore(
  sqlite3 *db, sqlite3_context *context, AddStageAllCtx *p, int i,
  int *pIgnored
){
  char *zErr = 0;
  int rc = doltliteCheckIgnoreAt(db, p->aWorking[i].zName, pIgnored,
                                p->pIgnoreCat, &p->pIgnore, &zErr);
  if( rc==SQLITE_CONSTRAINT ){
    if( addWorkingTableUnchanged(p, &p->aWorking[i]) ){
      rc = SQLITE_OK;
    }else{
      sqlite3_result_error(context, zErr ? zErr : "dolt_ignore conflict", -1);
    }
  }else if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
  }
  sqlite3_free(zErr);
  return rc;
}

static int addClassifyStageAllMasks(
  sqlite3 *db, sqlite3_context *context, AddStageAllCtx *p
){
  int k, rc;
  int nWorkVtab = 0, nStagedVtab = 0;

  if( !p->bForce
   && doltliteSchemaHasViewOrTrigger(p->aWorkSchema, p->nWorkSchema)
   && !doltliteSchemaHasViewOrTrigger(p->aStagedSchema, p->nStagedSchema) ){
    int ignored = 0;
    rc = doltliteCheckIgnoreContextAt(db, context, "dolt_schemas", &ignored,
                                      p->pIgnoreCat, &p->pIgnore);
    if( rc!=SQLITE_OK ) return rc;
    if( ignored ){ p->bStageSchemas = 0; p->useWorkingHash = 0; }
  }

  for(k=0; k<p->nWorkSchema; k++){
    int ignored = 0;
    if( !doltliteSchemaEntryIsVtab(&p->aWorkSchema[k]) ) continue;
    nWorkVtab++;
    if( !p->bForce ){
      rc = doltliteCheckIgnoreContextAt(db, context, p->aWorkSchema[k].zName,
                                        &ignored, p->pIgnoreCat, &p->pIgnore);
      if( rc!=SQLITE_OK ) return rc;
    }
    p->aUseWorkVtab[k] = !ignored;
    if( ignored ) p->useWorkingHash = 0;
  }

  for(k=0; k<p->nWorking; k++){
    const char *zName = p->aWorking[k].zName;
    int ignored = 0;
    if( p->aWorking[k].iTable>1 && !zName ) continue;
    if( p->onPlan && zName && sqlite3_stricmp(zName, "dolt_rebase")==0 ){
      p->useWorkingHash = 0;
      p->skippedPlan = 1;
      continue;
    }
    if( p->aWorking[k].iTable>1 && zName && !p->bForce ){
      int vtabIdx = nWorkVtab>0
          ? addFindShadowVtabIdx(db, p->aWorkSchema, p->nWorkSchema, zName)
          : -1;
      if( vtabIdx>=0 ){
        /* Shadow tables follow their parent virtual table's ignore status. */
        ignored = !p->aUseWorkVtab[vtabIdx];
      }else{
        rc = addCheckWorkingIgnore(db, context, p, k, &ignored);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    p->aUseWorking[k] = !ignored;
    if( ignored ) p->useWorkingHash = 0;
  }

  for(k=0; k<p->nStagedSchema && !p->bForce; k++){
    int ignored = 0;
    int w, foundWork = 0;
    if( !doltliteSchemaEntryIsVtab(&p->aStagedSchema[k]) ) continue;
    nStagedVtab++;
    for(w=0; w<p->nWorkSchema; w++){
      if( doltliteSchemaEntryIsVtab(&p->aWorkSchema[w])
       && sqlite3_stricmp(p->aWorkSchema[w].zName,
                          p->aStagedSchema[k].zName)==0 ){
        ignored = !p->aUseWorkVtab[w];
        foundWork = 1;
        break;
      }
    }
    if( !foundWork ){
      rc = doltliteCheckIgnoreContextAt(db, context, p->aStagedSchema[k].zName,
                                        &ignored, p->pIgnoreCat, &p->pIgnore);
      if( rc!=SQLITE_OK ) return rc;
    }
    p->aKeepStagedVtab[k] = ignored;
    if( ignored ) p->useWorkingHash = 0;
  }

  for(k=0; k<p->nStaged && !p->bForce; k++){
    const char *zName = p->aStaged[k].zName;
    int ignored = 0;
    int vtabIdx;
    if( p->aStaged[k].iTable<=1 || !zName ) continue;
    if( p->onPlan && sqlite3_stricmp(zName, "dolt_rebase")==0 ) continue;
    vtabIdx = nStagedVtab>0
        ? addFindShadowVtabIdx(db, p->aStagedSchema, p->nStagedSchema, zName)
        : -1;
    if( vtabIdx>=0 ){
      /* Shadow tables follow their parent virtual table's ignore status. */
      ignored = p->aKeepStagedVtab[vtabIdx];
    }else{
      struct TableEntry *pWorking = addNameIndexFind(&p->workingIdx, zName);
      if( !pWorking ){
        rc = doltliteCatalogRenameMate(db, p->aHead, p->nHead,
            p->aStaged, p->nStaged, p->aWorking, p->nWorking,
            &p->aStaged[k], 1, &pWorking);
        if( rc!=SQLITE_OK ) return rc;
        if( !pWorking ){
          rc = doltliteCheckIgnoreContextAt(db, context, zName, &ignored,
                                            p->pIgnoreCat, &p->pIgnore);
          if( rc!=SQLITE_OK ) return rc;
        }
      }
      if( pWorking ){
        ignored = !p->aUseWorking[pWorking - p->aWorking];
      }
    }
    p->aKeepStaged[k] = ignored;
    if( ignored ) p->useWorkingHash = 0;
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
  AddStageAllCtx s;
  struct TableEntry *aNew = 0;
  int nNew = 0;
  int workingIdxInit = 0;
  int bSharedHead = 0;
  int bSharedSchema = 0;
  int rc;
  ProllyHash stagedHash;
  ProllyHash headHash;

  memset(&s, 0, sizeof(s));
  s.bForce = bForce;
  s.onPlan = pStagedOut ? bOnPlan : doltliteSessionOnRebasePlan(db);
  s.useWorkingHash = 1;
  s.bStageSchemas = 1;
  s.pIgnoreCat = pStagedOut ? pWorkingHash : 0;

  if( pStagedOut ){
    headHash = *pHead;
    stagedHash = prollyHashIsEmpty(pStaged) ? *pHead : *pStaged;
    rc = doltliteLoadCatalog(db, pWorkingHash, &s.aWorking, &s.nWorking, 0);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedHash) ){
      rc = doltliteLoadCatalog(db, &stagedHash, &s.aStaged, &s.nStaged, 0);
    }
  }else{
    rc = addLoadWorkingAndStagedCatalogs(db, pWorkingHash,
        &s.aWorking, &s.nWorking, &s.aStaged, &s.nStaged);
    if( rc==SQLITE_OK ) rc = doltliteGetHeadCatalogHash(db, &headHash);
    if( rc==SQLITE_OK ){
      doltliteGetSessionStaged(db, &stagedHash);
      if( prollyHashIsEmpty(&stagedHash) ) stagedHash = headHash;
    }
  }
  if( rc!=SQLITE_OK ) goto stage_all_done;
  if( !bForce && !prollyHashIsEmpty(&headHash) ){
    if( s.aStaged && prollyHashCompare(&headHash, &stagedHash)==0 ){
      /* s.aHead is read-only and only used before s.aStaged is mutated. */
      s.aHead = s.aStaged;
      s.nHead = s.nStaged;
      bSharedHead = 1;
    }else{
      rc = doltliteLoadCatalog(db, &headHash, &s.aHead, &s.nHead, 0);
      if( rc!=SQLITE_OK ) goto stage_all_done;
    }
  }
  if( !bForce || s.onPlan ){
    struct TableEntry *pWM = doltliteFindTableByNumber(s.aWorking, s.nWorking, 1);
    struct TableEntry *pSM = doltliteFindTableByNumber(s.aStaged, s.nStaged, 1);
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pWorkingHash,
                               &s.aWorkSchema, &s.nWorkSchema);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedHash) ){
      if( pWM && pSM && prollyHashCompare(&pWM->root, &pSM->root)==0 ){
        s.aStagedSchema = s.aWorkSchema;
        s.nStagedSchema = s.nWorkSchema;
        bSharedSchema = 1;
      }else{
        rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &stagedHash,
                                   &s.aStagedSchema, &s.nStagedSchema);
      }
    }
    if( rc!=SQLITE_OK ) goto stage_all_done;
  }
  s.aUseWorking = sqlite3_malloc64((sqlite3_uint64)s.nWorking+1);
  s.aKeepStaged = sqlite3_malloc64((sqlite3_uint64)s.nStaged+1);
  s.aUseWorkVtab = sqlite3_malloc64((sqlite3_uint64)s.nWorkSchema+1);
  s.aKeepStagedVtab = sqlite3_malloc64((sqlite3_uint64)s.nStagedSchema+1);
  if( !s.aUseWorking || !s.aKeepStaged || !s.aUseWorkVtab || !s.aKeepStagedVtab ){
    rc = SQLITE_NOMEM;
    goto stage_all_done;
  }
  memset(s.aUseWorking, 0, s.nWorking);
  memset(s.aKeepStaged, 0, s.nStaged);
  memset(s.aUseWorkVtab, 0, s.nWorkSchema);
  memset(s.aKeepStagedVtab, 0, s.nStagedSchema);
  rc = addNameIndexInit(&s.workingIdx, s.aWorking, s.nWorking);
  if( rc!=SQLITE_OK ) goto stage_all_done;
  workingIdxInit = 1;

  rc = addClassifyStageAllMasks(db, context, &s);
  if( rc!=SQLITE_OK ) goto stage_all_done;

  if( s.useWorkingHash ){
    if( pStagedOut ) *pStagedOut = *pWorkingHash;
    else rc = doltliteSetSessionStaged(db, pWorkingHash);
    goto stage_all_done;
  }

  /* Plan-only edits must retain the staged hash, including its master. */
  if( s.skippedPlan ){
    rc = addAppendSelectedTables(context, &aNew, &nNew,
        s.aWorking, s.nWorking, s.aUseWorking, s.aWorkSchema, s.nWorkSchema);
    if( rc==SQLITE_OK ){
      rc = addAppendSelectedTables(context, &aNew, &nNew,
          s.aStaged, s.nStaged, s.aKeepStaged, s.aStagedSchema, s.nStagedSchema);
    }
    if( rc!=SQLITE_OK ) goto stage_all_done;
    if( addNonMasterEqual(aNew, nNew, s.aStaged, s.nStaged)
     && addSchemaRowsMatchExceptPlan(s.aWorkSchema, s.nWorkSchema,
                                     s.aStagedSchema, s.nStagedSchema) ){
      if( pStagedOut ) *pStagedOut = stagedHash;
      else rc = doltliteSetSessionStaged(db, &stagedHash);
      goto stage_all_done;
    }
    doltliteFreeCatalog(aNew, nNew);
    aNew = 0;
    nNew = 0;
  }

  if( bSharedSchema ){
    /* Disjoin mutates staged rootpages, so materialize an unshared copy. */
    s.aStagedSchema = 0;
    s.nStagedSchema = 0;
    bSharedSchema = 0;
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &stagedHash,
                               &s.aStagedSchema, &s.nStagedSchema);
    if( rc!=SQLITE_OK ) goto stage_all_done;
  }
  rc = doltliteDisjoinCatalogWithSchema(db, s.aWorking, s.nWorking,
                                        s.aStaged, s.nStaged,
                                        s.aStagedSchema, s.nStagedSchema);
  if( rc!=SQLITE_OK ) goto stage_all_done;
  rc = addAppendSelectedTables(context, &aNew, &nNew,
      s.aWorking, s.nWorking, s.aUseWorking, s.aWorkSchema, s.nWorkSchema);
  if( rc==SQLITE_OK ){
    rc = addAppendSelectedTables(context, &aNew, &nNew,
        s.aStaged, s.nStaged, s.aKeepStaged, s.aStagedSchema, s.nStagedSchema);
  }
  if( rc!=SQLITE_OK ) goto stage_all_done;
  doltliteAlignStagedEntriesToWorking(s.aWorking, s.nWorking, aNew, nNew);
  rc = addComposeStageAllMaster(db, &s, aNew, nNew);
  if( rc==SQLITE_OK ){
    rc = doltliteWriteCatalogEntries(db, cs, aNew, nNew,
        pStagedOut ? pWorkingHash : 0, pStagedOut);
  }

stage_all_done:
  doltliteIgnoreSetFree(s.pIgnore);
  if( workingIdxInit ) addNameIndexFree(&s.workingIdx);
  sqlite3_free(s.aUseWorking);
  sqlite3_free(s.aKeepStaged);
  sqlite3_free(s.aUseWorkVtab);
  sqlite3_free(s.aKeepStagedVtab);
  freeSchemaEntries(s.aWorkSchema, s.nWorkSchema);
  if( !bSharedSchema ) freeSchemaEntries(s.aStagedSchema, s.nStagedSchema);
  if( !bSharedHead ) doltliteFreeCatalog(s.aHead, s.nHead);
  doltliteFreeCatalog(s.aWorking, s.nWorking);
  doltliteFreeCatalog(s.aStaged, s.nStaged);
  doltliteFreeCatalog(aNew, nNew);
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
    doltliteCatalogRemoveAt(aStaged, pnStaged, j);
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
  int i, rc;

  pTab = sqlite3FindTable(db, zTable, "main");
  if( !pTab || !IsVirtual(pTab) ) return SQLITE_OK;

  for(i=0; i<nWorkSchema; i++){
    struct TableEntry *pWork, *pStaged;
    if( !aWorkSchema[i].zType
     || strcmp(aWorkSchema[i].zType, "table")!=0
     || !aWorkSchema[i].zName
     || sqlite3_stricmp(aWorkSchema[i].zName, zTable)==0
     || !sqlite3IsShadowTableOf(db, pTab, aWorkSchema[i].zName) ){
      continue;
    }
    pWork = doltliteFindTableByName(aWorking, nWorking, aWorkSchema[i].zName);
    if( !pWork ) continue;
    pStaged = doltliteFindTableByNameNoCase(*paStaged, *pnStaged, pWork->zName);
    if( pStaged ){
      rc = doltliteCatalogReplaceEntry(pStaged, pWork);
    }else{
      rc = addAppendTableEntry(context, paStaged, pnStaged, pWork);
    }
    if( rc!=SQLITE_OK ) return rc;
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
  int i, rc;

  pParent = findSchemaEntry(aStagedSchema, nStagedSchema, zTable);
  if( !doltliteSchemaEntryIsVtab(pParent) ){
    return SQLITE_OK;
  }
  for(i=0; i<nStagedSchema; i++){
    const char *zShadow = aStagedSchema[i].zName;
    if( !aStagedSchema[i].zType
     || strcmp(aStagedSchema[i].zType, "table")!=0
     || !zShadow
     || !doltliteVtabShadowNameMatch(db, pParent, zShadow)
     || doltliteFindTableByName(aWorking, nWorking, zShadow) ){
      continue;
    }
    doltliteCatalogRemoveByNameNoCase(aStaged, pnStaged, zShadow);
    addRemoveIndexEntriesOfTable(aStaged, pnStaged,
                                 aStagedSchema, nStagedSchema, zShadow);
    rc = doltliteAppendUniqueName(pazTouched, pnTouched, 0, zShadow);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

typedef struct AddNamedCtx AddNamedCtx;
struct AddNamedCtx {
  struct TableEntry *aWorking, *aStaged, *aHead;
  SchemaEntry *aWorkSchema, *aStagedSchema;
  char **azTouched;
  int nWorking, nStaged, nHead, nWorkSchema, nStagedSchema, nTouched;
  int updateMaster, stageSchemas, stageDatabase;
  ProllyHash metaSource;
};

static int addTouchName(
  sqlite3_context *context,
  AddNamedCtx *p,
  const char *zName
){
  int rc = doltliteAppendUniqueName(&p->azTouched, &p->nTouched, 0, zName);
  if( rc!=SQLITE_OK ) sqlite3_result_error_nomem(context);
  return rc;
}

/* Vtabs have no catalog entry; commit content is the shadow tables. Stage
** those and adopt the working master so the vtab schema row travels too. */
static int addStageOneVtab(
  sqlite3 *db,
  sqlite3_context *context,
  AddNamedCtx *p,
  Table *pLive,
  const char *zTable
){
  int w, rc;
  /* If zTable was previously a regular table in STAGED, remove its
  ** TableEntry and index entries before staging the new vtab shadows. */
  doltliteCatalogRemoveByNameNoCase(p->aStaged, &p->nStaged, zTable);
  addRemoveIndexEntriesOfTable(p->aStaged, &p->nStaged,
                               p->aStagedSchema, p->nStagedSchema, zTable);
  /* If zTable was previously a vtab in STAGED with a different module
  ** or larger shadow set, remove any obsolete staged shadow tables. */
  rc = addRemoveShadowEntriesOfDroppedVtab(db, p->aStaged, &p->nStaged,
                                           p->aStagedSchema, p->nStagedSchema,
                                           p->aWorking, p->nWorking, zTable,
                                           &p->azTouched, &p->nTouched);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  rc = addStageShadowTablesOf(db, context, &p->aStaged, &p->nStaged,
                              p->aWorking, p->nWorking,
                              p->aWorkSchema, p->nWorkSchema,
                              p->aStagedSchema, p->nStagedSchema, zTable);
  if( rc!=SQLITE_OK ) return rc;
  rc = addTouchName(context, p, zTable);
  if( rc!=SQLITE_OK ) return rc;
  for(w=0; w<p->nWorkSchema; w++){
    if( p->aWorkSchema[w].zType
     && strcmp(p->aWorkSchema[w].zType, "table")==0
     && p->aWorkSchema[w].zName
     && sqlite3_stricmp(p->aWorkSchema[w].zName, zTable)!=0
     && sqlite3IsShadowTableOf(db, pLive, p->aWorkSchema[w].zName) ){
      rc = addTouchName(context, p, p->aWorkSchema[w].zName);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  p->updateMaster = 1;
  return SQLITE_OK;
}

static int addStageDroppedTable(
  sqlite3 *db,
  sqlite3_context *context,
  AddNamedCtx *p,
  const char *zTable,
  int bStageDrop
){
  struct TableEntry *pStaged =
      doltliteFindTableByNameNoCase(p->aStaged, p->nStaged, zTable);
  int found = pStaged!=0;
  Pgno iDroppedTable = pStaged ? pStaged->iTable : 0;
  int rc;

  if( found ){
    struct TableEntry *pRenameMate = 0;
    rc = doltliteCatalogRenameMate(db, p->aHead, p->nHead,
                                   p->aStaged, p->nStaged,
                                   p->aWorking, p->nWorking,
                                   pStaged, 1, &pRenameMate);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    /* Checkout of "." from a ref deletes the name. An untracked
    ** table with the same shape is not that delete. */
    if( pRenameMate && !bStageDrop ) return SQLITE_OK;
  }
  if( !found
   && doltliteSchemaEntryIsVtab(
        findSchemaEntry(p->aStagedSchema, p->nStagedSchema, zTable)) ){
    /* Dropped vtab: staged schema row but no entry; master adoption stages removal. */
    found = 1;
  }
  if( !found ){
    char *zErr;
    if( doltliteNameInListNoCase(p->azTouched, p->nTouched, zTable) ){
      return SQLITE_OK;
    }
    zErr = sqlite3_mprintf("table not found: %s", zTable);
    if( zErr ){
      sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_nomem(context);
    }
    return SQLITE_ERROR;
  }

  doltliteCatalogRemoveByNameNoCase(p->aStaged, &p->nStaged, zTable);
  if( iDroppedTable!=0 ){
    struct TableEntry *pByNum;
    while( (pByNum = doltliteFindTableByNumber(p->aStaged, p->nStaged,
                                               iDroppedTable))!=0 ){
      doltliteCatalogRemoveAt(p->aStaged, &p->nStaged,
                              (int)(pByNum - p->aStaged));
    }
  }
  addRemoveIndexEntriesOfTable(p->aStaged, &p->nStaged,
                               p->aStagedSchema, p->nStagedSchema, zTable);
  rc = addRemoveShadowEntriesOfDroppedVtab(db, p->aStaged, &p->nStaged,
                                           p->aStagedSchema, p->nStagedSchema,
                                           p->aWorking, p->nWorking, zTable,
                                           &p->azTouched, &p->nTouched);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  rc = addTouchName(context, p, zTable);
  if( rc!=SQLITE_OK ) return rc;
  p->updateMaster = 1;
  return SQLITE_OK;
}

static int addStageWorkingTable(
  sqlite3 *db,
  sqlite3_context *context,
  AddNamedCtx *p,
  const char *zTable
){
  struct TableEntry *pWork =
      doltliteFindTableByName(p->aWorking, p->nWorking, zTable);
  struct TableEntry *pRenameMate = 0;
  char *zRetired = 0;
  int updated = 0;
  int k, rc;

  if( !pWork ) return SQLITE_OK;
  p->updateMaster = 1;
  /* Rename pairs by content identity, not number: numbers are
  ** canonical-by-sorted-name (drop+create reuses; sort-shift rename changes). */
  rc = doltliteCatalogRenameMate(db, p->aHead, p->nHead,
                                 p->aStaged, p->nStaged,
                                 p->aWorking, p->nWorking,
                                 pWork, 0, &pRenameMate);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  for(k=0; k<p->nStaged; k++){
    int nameMatch = p->aStaged[k].zName && pWork->zName
      && strcmp(p->aStaged[k].zName, pWork->zName)==0;
    int rootMatch = p->aStaged[k].iTable==pWork->iTable;
    /* An unnamed staged entry on a number match may be an index; pair only
    ** when the staged schema says this number is this table. */
    int unnamedRootMatch = 0;
    int renameRootMatch = (pRenameMate==&p->aStaged[k]);
    if( rootMatch && !p->aStaged[k].zName && pWork->zName ){
      int r;
      for(r=0; r<p->nStagedSchema; r++){
        if( p->aStagedSchema[r].iRootpage==p->aStaged[k].iTable
         && p->aStagedSchema[r].zType
         && strcmp(p->aStagedSchema[r].zType, "table")==0
         && p->aStagedSchema[r].zName
         && strcmp(p->aStagedSchema[r].zName, pWork->zName)==0 ){
          unnamedRootMatch = 1;
          break;
        }
      }
    }
    if( nameMatch || unnamedRootMatch || renameRootMatch ){
      int nameChanged =
        (!p->aStaged[k].zName) != (!pWork->zName)
        || (p->aStaged[k].zName && pWork->zName
            && strcmp(p->aStaged[k].zName, pWork->zName)!=0);
      if( nameChanged && p->aStaged[k].zName ){
        zRetired = sqlite3_mprintf("%s", p->aStaged[k].zName);
        if( !zRetired ){
          sqlite3_result_error_nomem(context);
          return SQLITE_NOMEM;
        }
        rc = addTouchName(context, p, zRetired);
        if( rc!=SQLITE_OK ){
          sqlite3_free(zRetired);
          return rc;
        }
      }
      rc = doltliteCatalogReplaceEntry(&p->aStaged[k], pWork);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zRetired);
        sqlite3_result_error_nomem(context);
        return rc;
      }
      updated = 1;
      break;
    }
  }
  if( !updated ){
    rc = addAppendTableEntry(context, &p->aStaged, &p->nStaged, pWork);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zRetired);
      return rc;
    }
  }
  /* Indexes travel with the table. A staged rename's index entries resolve
  ** through the OLD name, so drop the retired name's entries too. */
  addRemoveIndexEntriesOfTable(p->aStaged, &p->nStaged,
                               p->aStagedSchema, p->nStagedSchema, zTable);
  if( zRetired ){
    addRemoveIndexEntriesOfTable(p->aStaged, &p->nStaged,
                                 p->aStagedSchema, p->nStagedSchema, zRetired);
    sqlite3_free(zRetired);
  }
  rc = addAppendIndexEntriesOfTable(context, &p->aStaged, &p->nStaged,
                                    p->aWorking, p->nWorking,
                                    p->aWorkSchema, p->nWorkSchema, zTable);
  if( rc!=SQLITE_OK ) return rc;
  rc = addStageShadowTablesOf(db, context, &p->aStaged, &p->nStaged,
                              p->aWorking, p->nWorking,
                              p->aWorkSchema, p->nWorkSchema,
                              p->aStagedSchema, p->nStagedSchema, zTable);
  if( rc!=SQLITE_OK ) return rc;
  /* If zTable was previously a virtual table in STAGED, remove all of
  ** its obsolete shadow tables from STAGED and staged sqlite_master. */
  rc = addRemoveShadowEntriesOfDroppedVtab(db, p->aStaged, &p->nStaged,
                                           p->aStagedSchema, p->nStagedSchema,
                                           p->aWorking, p->nWorking, zTable,
                                           &p->azTouched, &p->nTouched);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  return addTouchName(context, p, zTable);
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
  AddNamedCtx s;
  ProllyHash headCat;
  int i, rc;

  memset(&s, 0, sizeof(s));

  rc = addLoadWorkingAndStagedCatalogs(db, pWorkingHash,
                                       &s.aWorking, &s.nWorking,
                                       &s.aStaged, &s.nStaged);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to load staged catalog", rc);
    return rc;
  }

  rc = doltliteGetHeadCatalogHash(db, &headCat);
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&headCat) ){
    rc = doltliteLoadCatalog(db, &headCat, &s.aHead, &s.nHead, 0);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error(context, "failed to load head catalog", -1);
    goto done;
  }

  rc = doltliteLoadEffectiveStagedHash(db, &s.metaSource);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto done;
  }
  rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pWorkingHash,
                             &s.aWorkSchema, &s.nWorkSchema);
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&s.metaSource) ){
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &s.metaSource,
                               &s.aStagedSchema, &s.nStagedSchema);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteDisjoinCatalogWithSchema(db, s.aWorking, s.nWorking,
                                          s.aStaged, s.nStaged,
                                          s.aStagedSchema, s.nStagedSchema);
  }
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to load schema for staging", rc);
    goto done;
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
      s.metaSource = *pWorkingHash;
      s.stageDatabase = 1;
      continue;
    }
    /* Views and triggers are master rows with no catalog entry, which
    ** dolt_status reports under one name. Naming it stages that whole set. */
    if( sqlite3_stricmp(zTable, "dolt_schemas")==0
     && !sqlite3FindTable(db, zTable, "main") ){
      if( !bForce && !doltliteSchemaHasViewOrTrigger(s.aStagedSchema,
                                                     s.nStagedSchema) ){
        int ignored = 0;
        rc = addCheckIgnore(db, context, "dolt_schemas", &ignored);
        if( rc!=SQLITE_OK ) goto done;
        if( ignored ) continue;
      }
      s.stageSchemas = 1;
      s.updateMaster = 1;
      continue;
    }

    if( !bForce ){
      const SchemaEntry *pEntry = findSchemaEntry(s.aWorkSchema, s.nWorkSchema,
                                                  zTable);
      int ignored = 0;
      /* The ignore query can reload SQLite's schema. */
      rc = addCheckIgnore(db, context, pEntry ? pEntry->zName : zTable,
                          &ignored);
      if( rc!=SQLITE_OK ) goto done;
      if( ignored ) continue;
    }

    pLive = sqlite3FindTable(db, zTable, "main");
    if( pLive ) zTable = pLive->zName;
    if( pLive && IsVirtual(pLive) ){
      rc = addStageOneVtab(db, context, &s, pLive, zTable);
      if( rc!=SQLITE_OK ) goto done;
      continue;
    }

    rc = (pLive && IsView(pLive))
       ? SQLITE_ERROR
       : doltliteResolveTableName(db, zTable, &iTable);
    if( rc!=SQLITE_OK ){
      rc = addStageDroppedTable(db, context, &s, zTable, bStageDrop);
    }else{
      rc = addStageWorkingTable(db, context, &s, zTable);
    }
    if( rc!=SQLITE_OK ) goto done;
  }

  if( !s.updateMaster && !s.stageDatabase ){
    rc = SQLITE_OK;
    goto done;
  }

  /* Settle numbering before composing the master. Alignment uses working
  ** numbers; stale entries move off numbers working may have reused. */
  if( s.updateMaster ){
    /* Compose staged master: table/index from working, view/trigger from prior
    ** staged. Wholesale adoption would commit unstaged view/trigger changes. */
    char *zErr = 0;
    rc = doltliteComposeAndInstallMaster(db, s.aWorking, s.nWorking,
                                         &s.aStaged, &s.nStaged,
                                         (const char**)s.azTouched, s.nTouched,
                                         s.stageSchemas, 1, 0, &zErr);
    if( rc!=SQLITE_OK ){
      if( zErr ) sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
      sqlite3_result_error_code(context, rc);
      goto done;
    }
  }else{
    doltliteAlignStagedEntriesToWorking(s.aWorking, s.nWorking,
                                        s.aStaged, s.nStaged);
    doltliteRenumberStaleStagedEntries(s.aStaged, s.nStaged,
                                       s.aWorking, s.nWorking);
  }

  rc = doltliteWriteCatalogEntries(db, cs, s.aStaged, s.nStaged,
                                   &s.metaSource, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
  }

done:
  doltliteFreeStringArray(s.azTouched, s.nTouched);
  freeSchemaEntries(s.aWorkSchema, s.nWorkSchema);
  freeSchemaEntries(s.aStagedSchema, s.nStagedSchema);
  doltliteFreeCatalog(s.aWorking, s.nWorking);
  doltliteFreeCatalog(s.aStaged, s.nStaged);
  doltliteFreeCatalog(s.aHead, s.nHead);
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

void doltliteAddRegisterBuiltins(void){
  static FuncDef def;
  doltliteRegisterBuiltinCommandFunc(&def, "dolt_add", -1, doltliteAddFunc);
}

#endif
