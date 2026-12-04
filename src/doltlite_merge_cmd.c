#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "vdbeInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "chunk_store.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "prolly_diff.h"
#include "prolly_mutmap.h"
#include "prolly_mutate.h"
#include "prolly_record.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "doltlite_merge_int.h"
#include "doltlite_ancestor.h"
#include "record_codec.h"
#include <stddef.h>
#include "doltlite_ignore.h"
#include "doltlite_constraint_violations.h"

#include <string.h>
#include <ctype.h>
#include <time.h>

static void (*xTestMergeInstall)(void*) = 0;
static void *pTestMergeInstallArg = 0;

void doltliteTestSetMergeInstallHook(void (*xHook)(void*), void *pArg){
  xTestMergeInstall = xHook;
  pTestMergeInstallArg = pArg;
}

static int nTestFailInstallStepAt = 0;

void doltliteTestFailMergeInstallStepAt(int n){
  nTestFailInstallStepAt = n;
}

int doltliteMergeInstallStepFails(void){
  return nTestFailInstallStepAt>0 && --nTestFailInstallStepAt==0;
}

static int mergeLoadCatSchema(
  sqlite3 *db, const ProllyHash *pHash,
  struct TableEntry **paCat, int *pnCat,
  SchemaEntry **paSchema, int *pnSchema
){
  int rc = doltliteLoadCatalog(db, pHash, paCat, pnCat, 0);
  if( rc==SQLITE_OK ){
    rc = loadSchemaFromCatalogUnfiltered(db, doltliteGetChunkStore(db),
        doltliteGetCache(db), pHash, paSchema, pnSchema);
  }
  return rc;
}

static int mergeStoreCatalog(
  sqlite3 *db, struct TableEntry *aCatalog, int nCatalog,
  SchemaEntry *aSchema, int nSchema, ProllyHash *pHash
){
  u8 *pData = 0;
  int nData = 0;
  int rc = doltliteSerializeCatalogEntriesForeignDomain(
      db, aCatalog, nCatalog, aSchema, nSchema, &pData, &nData);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(doltliteGetChunkStore(db), pData, nData, pHash);
  }
  sqlite3_free(pData);
  return rc;
}

static int mergeSchemaIsVirtual(const SchemaEntry *p){
  const char *z;
  if( !p || !p->zType || !p->zName || !p->zSql || p->iRootpage!=0 ) return 0;
  if( strcmp(p->zType, "table")!=0 ) return 0;
  z = p->zSql;
  while( sqlite3Isspace(*z) ) z++;
  return sqlite3_strnicmp(z, "CREATE VIRTUAL TABLE ", 21)==0;
}

static const char *mergeVirtualOwner(
  sqlite3 *db, SchemaEntry *aSchema, int nSchema, const char *zName
){
  int i;
  if( !zName ) return 0;
  for(i=0; i<nSchema; i++){
    if( !mergeSchemaIsVirtual(&aSchema[i]) || !aSchema[i].zName ) continue;
    if( strcmp(aSchema[i].zName, zName)==0 ) return zName;
    if( doltliteVtabShadowNameMatch(db, &aSchema[i], zName) ){
      return aSchema[i].zName;
    }
  }
  return zName;
}

static int mergeOwnerListed(
  struct TableEntry *aBase, int nBase,
  SchemaEntry *aBaseSchema, int nBaseSchema, const char *zOwner
){
  int i;
  if( !zOwner ) return 0;
  if( doltliteFindTableByNameNoCase(aBase, nBase, zOwner) ) return 1;
  for(i=0; i<nBaseSchema; i++){
    if( aBaseSchema[i].zType && aBaseSchema[i].zName
     && strcmp(aBaseSchema[i].zType, "table")==0
     && strcmp(aBaseSchema[i].zName, zOwner)==0 ){
      return 1;
    }
  }
  return 0;
}

static int mergeOwnerIgnored(
  sqlite3 *db, struct TableEntry *aBase, int nBase,
  SchemaEntry *aBaseSchema, int nBaseSchema, int bIgnoreListed,
  const char *zOwner, int *pIgnored, char **pzErr
){
  int listed;
  *pIgnored = 0;
  if( !zOwner ) return SQLITE_OK;
  listed = mergeOwnerListed(aBase, nBase, aBaseSchema, nBaseSchema, zOwner);
  if( bIgnoreListed ){
    *pIgnored = listed;
    return SQLITE_OK;
  }
  if( listed ) return SQLITE_OK;
  return doltliteCheckIgnore(db, zOwner, pIgnored, pzErr);
}

static int mergeAppendSchemaEntry(
  sqlite3 *db, ProllyHash *pRoot, u8 flags,
  i64 iRowid, const SchemaEntry *pSchema
){
  DoltliteSerialValue aMem[5];
  const char *azTxt[5];
  u8 *pRec;
  int i, nRec = 0, rc;

  if( !pSchema->zType || !pSchema->zName ) return SQLITE_OK;
  azTxt[0] = pSchema->zType;
  azTxt[1] = pSchema->zName;
  azTxt[2] = pSchema->zTblName ? pSchema->zTblName : pSchema->zName;
  azTxt[3] = 0;
  azTxt[4] = pSchema->zSql;
  memset(aMem, 0, sizeof(aMem));
  for(i=0; i<5; i++){
    if( i==3 ){
      aMem[3].eType = SQLITE_INTEGER;
      aMem[3].i = pSchema->iRootpage;
    }else if( azTxt[i] ){
      aMem[i].eType = SQLITE_TEXT;
      aMem[i].p = azTxt[i];
      aMem[i].n = (int)strlen(azTxt[i]);
    }else{
      aMem[i].eType = SQLITE_NULL;
    }
  }
  pRec = doltliteBuildRecord(aMem, 5, &nRec);
  if( !pRec ) return SQLITE_NOMEM;
  rc = prollyMutateInsert(doltliteGetChunkStore(db), doltliteGetCache(db),
                          pRoot, flags, 0, 0, iRowid, pRec, nRec, pRoot);
  sqlite3_free(pRec);
  return rc;
}

static int mergeFlushSequenceMap(
  sqlite3 *db, ProllyMutMap *pMap, u8 flags, ProllyHash *pRoot
){
  ProllyMutator mut;
  int rc;
  if( pMap->nEntries==0 ){
    memset(pRoot, 0, sizeof(*pRoot));
    return SQLITE_OK;
  }
  memset(&mut, 0, sizeof(mut));
  mut.pStore = doltliteGetChunkStore(db);
  mut.pCache = doltliteGetCache(db);
  mut.pEdits = pMap;
  mut.flags = flags;
  rc = prollyMutateFlush(&mut);
  if( rc!=SQLITE_OK ) return rc;
  *pRoot = mut.newRoot;
  return SQLITE_OK;
}

static int mergeSplitSequenceRoot(
  sqlite3 *db, const struct TableEntry *pSequence,
  struct TableEntry *aBase, int nBase,
  SchemaEntry *aBaseSchema, int nBaseSchema, int bIgnoreListed,
  ProllyHash *pTrackedRoot, int *pnTracked,
  ProllyHash *pIgnoredRoot, int *pnIgnored, char **pzErr
){
  ProllyCursor cur;
  ProllyMutMap tracked;
  ProllyMutMap ignored;
  int res = 0;
  int rc;

  *pnTracked = 0;
  *pnIgnored = 0;
  memset(pTrackedRoot, 0, sizeof(*pTrackedRoot));
  memset(pIgnoredRoot, 0, sizeof(*pIgnoredRoot));
  rc = prollyMutMapInit(&tracked, 1);
  if( rc!=SQLITE_OK ) return rc;
  rc = prollyMutMapInit(&ignored, 1);
  if( rc!=SQLITE_OK ){
    prollyMutMapFree(&tracked);
    return rc;
  }
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
                   &pSequence->root, pSequence->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    i64 intKey = prollyCursorIntKey(&cur);
    DoltliteRecordInfo info = {0};
    char *zOwner = 0;
    int isIgnored = 0;
    ProllyMutMap *pMap;

    prollyCursorValue(&cur, &pVal, &nVal);
    rc = doltliteParseRecordStrict(pVal, nVal, &info);
    if( rc==SQLITE_OK && info.nField<1 ) rc = SQLITE_CORRUPT;
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &info, 0, &zOwner);
    if( rc==SQLITE_OK ){
      rc = mergeOwnerIgnored(db, aBase, nBase, aBaseSchema, nBaseSchema,
                             bIgnoreListed, zOwner, &isIgnored, pzErr);
    }
    pMap = isIgnored ? &ignored : &tracked;
    if( rc==SQLITE_OK ) rc = prollyMutMapInsert(pMap, 0, 0, intKey, pVal, nVal);
    if( rc==SQLITE_OK ){
      if( isIgnored ) (*pnIgnored)++;
      else (*pnTracked)++;
      rc = prollyCursorNext(&cur);
    }
    sqlite3_free(zOwner);
    doltliteRecordInfoClear(&info);
  }
  prollyCursorClose(&cur);
  if( rc==SQLITE_OK ){
    rc = mergeFlushSequenceMap(db, &tracked, pSequence->flags, pTrackedRoot);
  }
  if( rc==SQLITE_OK ){
    rc = mergeFlushSequenceMap(db, &ignored, pSequence->flags, pIgnoredRoot);
  }
  prollyMutMapFree(&tracked);
  prollyMutMapFree(&ignored);
  return rc;
}

static int mergeAppendSequenceRows(
  sqlite3 *db, const struct TableEntry *pSequence,
  ProllyMutMap *pMap, i64 *piNext
){
  ProllyCursor cur;
  int res = 0, rc;
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
                   &pSequence->root, pSequence->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = prollyMutMapInsert(pMap, 0, 0, (*piNext)++, pVal, nVal);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  return rc;
}

static int mergeSequenceRoots(
  sqlite3 *db, const struct TableEntry *pTarget,
  const struct TableEntry *pIgnored, ProllyHash *pRoot
){
  ProllyMutMap rows;
  i64 iNext = 1;
  int rc = prollyMutMapInit(&rows, 1);
  if( rc!=SQLITE_OK ) return rc;
  rc = mergeAppendSequenceRows(db, pTarget, &rows, &iNext);
  if( rc==SQLITE_OK ) rc = mergeAppendSequenceRows(db, pIgnored, &rows, &iNext);
  if( rc==SQLITE_OK ) rc = mergeFlushSequenceMap(db, &rows, pTarget->flags, pRoot);
  prollyMutMapFree(&rows);
  return rc;
}

static int mergeSplitWorkingCatalog(
  sqlite3 *db, const ProllyHash *pBase, const ProllyHash *pTrackedBase,
  int bIgnoreListed, ProllyHash *pTracked, ProllyHash *pIgnored, char **pzErr
){
  struct TableEntry *aBase = 0, *aTrackedBase = 0, *aWorking = 0;
  struct TableEntry *aTracked = 0, *aIgnored = 0;
  SchemaEntry *aBaseSchema = 0, *aSchema = 0;
  ProllyHash workingHash, trackedSequenceRoot, ignoredSequenceRoot;
  ProllyHash trackedSchemaRoot, ignoredSchemaRoot;
  int nBase = 0, nTrackedBase = 0, nWorking = 0, nBaseSchema = 0, nSchema = 0;
  int nTracked = 0, nIgnored = 0, nTrackedSequence = 0, nIgnoredSequence = 0;
  int hasTrackedSequence = 0, hasIgnoredSequence = 0, i, j, rc;
  const struct TableEntry *pWorkingSequence = 0;
  u8 masterFlags = 0;

  memset(pIgnored, 0, sizeof(*pIgnored));
  rc = doltliteFlushCatalogToHash(db, &workingHash);
  if( rc!=SQLITE_OK ) return rc;
  *pTracked = workingHash;
  rc = mergeLoadCatSchema(db, pBase, &aBase, &nBase, &aBaseSchema, &nBaseSchema);
  if( rc==SQLITE_OK ){
    rc = doltliteLoadCatalog(db, pTrackedBase, &aTrackedBase, &nTrackedBase, 0);
  }
  if( rc==SQLITE_OK ){
    rc = mergeLoadCatSchema(db, &workingHash, &aWorking, &nWorking,
                            &aSchema, &nSchema);
  }
  if( rc!=SQLITE_OK || nWorking==0 ) goto split_done;
  aTracked = sqlite3_malloc64((sqlite3_uint64)nWorking * sizeof(*aTracked));
  aIgnored = sqlite3_malloc64((sqlite3_uint64)nWorking * sizeof(*aIgnored));
  if( !aTracked || !aIgnored ){
    rc = SQLITE_NOMEM;
    goto split_done;
  }
  pWorkingSequence = doltliteFindTableByNameNoCase(aWorking, nWorking,
                                              "sqlite_sequence");
  if( pWorkingSequence ){
    rc = mergeSplitSequenceRoot(db, pWorkingSequence,
                                aBase, nBase, aBaseSchema, nBaseSchema,
                                bIgnoreListed,
                                &trackedSequenceRoot, &nTrackedSequence,
                                &ignoredSequenceRoot, &nIgnoredSequence,
                                pzErr);
    if( rc!=SQLITE_OK ) goto split_done;
    hasTrackedSequence = nTrackedSequence>0
      || doltliteFindTableByNameNoCase(aTrackedBase, nTrackedBase,
                                 "sqlite_sequence")!=0;
    hasIgnoredSequence = nIgnoredSequence>0;
    if( !hasIgnoredSequence ){
      for(i=0; i<nSchema; i++){
        const char *zOwner;
        Table *pTab;
        int ignored = 0;
        if( !aSchema[i].zType || !aSchema[i].zName
         || strcmp(aSchema[i].zType, "table")!=0
         || strcmp(aSchema[i].zName, "sqlite_sequence")==0 ){
          continue;
        }
        pTab = sqlite3FindTable(db, aSchema[i].zName, "main");
        if( !pTab || (pTab->tabFlags & TF_Autoincrement)==0 ) continue;
        zOwner = mergeVirtualOwner(db, aSchema, nSchema, aSchema[i].zName);
        rc = mergeOwnerIgnored(db, aBase, nBase, aBaseSchema, nBaseSchema,
                               bIgnoreListed, zOwner, &ignored, pzErr);
        if( rc!=SQLITE_OK ) goto split_done;
        if( ignored ){
          hasIgnoredSequence = 1;
          break;
        }
      }
    }
  }
  for(i=0; i<nWorking; i++){
    const char *zOwner = aWorking[i].zName;
    int ignored = 0;
    if( aWorking[i].iTable==1 ){
      aTracked[nTracked++] = aWorking[i];
      aIgnored[nIgnored++] = aWorking[i];
      masterFlags = aWorking[i].flags;
      continue;
    }
    if( zOwner && strcmp(zOwner, "sqlite_sequence")==0 ){
      if( hasTrackedSequence ){
        aTracked[nTracked] = aWorking[i];
        aTracked[nTracked++].root = trackedSequenceRoot;
      }
      if( hasIgnoredSequence ){
        aIgnored[nIgnored] = aWorking[i];
        aIgnored[nIgnored++].root = ignoredSequenceRoot;
      }
      continue;
    }
    if( !zOwner ){
      for(j=0; j<nSchema; j++){
        if( aSchema[j].iRootpage==aWorking[i].iTable
         && aSchema[j].zType && strcmp(aSchema[j].zType, "index")==0 ){
          zOwner = aSchema[j].zTblName;
          break;
        }
      }
    }
    zOwner = mergeVirtualOwner(db, aSchema, nSchema, zOwner);
    rc = mergeOwnerIgnored(db, aBase, nBase, aBaseSchema, nBaseSchema,
                           bIgnoreListed, zOwner, &ignored, pzErr);
    if( rc!=SQLITE_OK ) goto split_done;
    if( ignored ) aIgnored[nIgnored++] = aWorking[i];
    else aTracked[nTracked++] = aWorking[i];
  }
  if( nIgnored>1 ){
    i64 trackedRowid = 1;
    i64 ignoredRowid = 1;
    memset(&trackedSchemaRoot, 0, sizeof(trackedSchemaRoot));
    memset(&ignoredSchemaRoot, 0, sizeof(ignoredSchemaRoot));
    for(i=0; i<nSchema; i++){
      const char *zOwner = 0;
      int ignored = 0;
      int keepTracked = 1;
      int keepIgnored = 0;
      if( !aSchema[i].zType || !aSchema[i].zName ) continue;
      if( strcmp(aSchema[i].zName, "sqlite_sequence")==0 ){
        keepTracked = hasTrackedSequence;
        keepIgnored = hasIgnoredSequence;
      }else if( strcmp(aSchema[i].zType, "table")==0 ){
        zOwner = aSchema[i].zName;
      }else if( strcmp(aSchema[i].zType, "index")==0 ){
        zOwner = aSchema[i].zTblName;
      }else if( strcmp(aSchema[i].zType, "trigger")==0
             && aSchema[i].zTblName ){
        zOwner = aSchema[i].zTblName;
      }
      if( zOwner ){
        zOwner = mergeVirtualOwner(db, aSchema, nSchema, zOwner);
        rc = mergeOwnerIgnored(db, aBase, nBase, aBaseSchema, nBaseSchema,
                               bIgnoreListed, zOwner, &ignored, pzErr);
        if( rc!=SQLITE_OK ) goto split_done;
        keepTracked = !ignored;
        keepIgnored = ignored;
      }
      if( keepTracked ){
        rc = mergeAppendSchemaEntry(db, &trackedSchemaRoot, masterFlags,
                                    trackedRowid++, &aSchema[i]);
      }
      if( rc==SQLITE_OK && keepIgnored ){
        rc = mergeAppendSchemaEntry(db, &ignoredSchemaRoot, masterFlags,
                                    ignoredRowid++, &aSchema[i]);
      }
      if( rc!=SQLITE_OK ) goto split_done;
    }
    for(i=0; i<nTracked; i++){
      if( aTracked[i].iTable==1 ) aTracked[i].root = trackedSchemaRoot;
    }
    for(i=0; i<nIgnored; i++){
      if( aIgnored[i].iTable==1 ) aIgnored[i].root = ignoredSchemaRoot;
    }
    rc = mergeStoreCatalog(db, aTracked, nTracked, 0, 0, pTracked);
    if( rc==SQLITE_OK ){
      rc = mergeStoreCatalog(db, aIgnored, nIgnored, 0, 0, pIgnored);
    }
  }

split_done:
  sqlite3_free(aTracked);
  sqlite3_free(aIgnored);
  doltliteFreeCatalog(aBase, nBase);
  doltliteFreeCatalog(aTrackedBase, nTrackedBase);
  doltliteFreeCatalog(aWorking, nWorking);
  freeSchemaEntries(aBaseSchema, nBaseSchema);
  freeSchemaEntries(aSchema, nSchema);
  return rc;
}

static int mergeWorkingCatalog(
  sqlite3 *db, const ProllyHash *pIgnored, const ProllyHash *pTarget,
  ProllyHash *pWorking, char **pzErr
){
  struct TableEntry *aIgnored = 0, *aTarget = 0;
  SchemaEntry *aSchema = 0, *aTargetSchema = 0;
  ProllyHash schemaRoot;
  int nIgnored = 0, nTarget = 0, nSchema = 0, nTargetSchema = 0;
  int i, j, nKeep = 0, rc;
  i64 iSchemaRowid = 1;
  u8 masterFlags = 0;
  Pgno iNext = 2;

  *pWorking = *pTarget;
  if( prollyHashIsEmpty(pIgnored) ) return SQLITE_OK;
  rc = mergeLoadCatSchema(db, pIgnored, &aIgnored, &nIgnored, &aSchema, &nSchema);
  if( rc==SQLITE_OK ){
    rc = mergeLoadCatSchema(db, pTarget, &aTarget, &nTarget,
                            &aTargetSchema, &nTargetSchema);
  }
  if( rc!=SQLITE_OK ) goto working_done;
  for(i=0; i<nSchema; i++){
    if( !aSchema[i].zType || !aSchema[i].zName ){
      clearSchemaEntry(&aSchema[i]);
      continue;
    }
    for(j=0; j<nTargetSchema; j++){
      if( aSchema[i].zName && aTargetSchema[j].zName
       && sqlite3_stricmp(aSchema[i].zName, aTargetSchema[j].zName)==0 ){
        if( sqlite3_stricmp(aSchema[i].zName, "sqlite_sequence")==0 ){
          clearSchemaEntry(&aSchema[i]);
          break;
        }
        *pzErr = sqlite3_mprintf("merge would overwrite ignored object: %s",
                                 aSchema[i].zName);
        rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
        goto working_done;
      }
    }
    if( !aSchema[i].zName ) continue;
    if( i!=nKeep ){
      aSchema[nKeep] = aSchema[i];
      memset(&aSchema[i], 0, sizeof(aSchema[i]));
    }
    nKeep++;
  }
  nSchema = nKeep;
  for(i=0; i<nTarget; i++){
    if( aTarget[i].iTable>=iNext ) iNext = aTarget[i].iTable+1;
  }
  for(i=0; i<nIgnored; i++){
    if( aIgnored[i].iTable>=iNext ) iNext = aIgnored[i].iTable+1;
  }
  for(i=0; i<nIgnored; i++){
    struct TableEntry *aNew;
    struct TableEntry *pTargetSequence;
    Pgno iOld;
    char *zName;
    if( aIgnored[i].iTable<=1 ) continue;
    if( aIgnored[i].zName
     && strcmp(aIgnored[i].zName, "sqlite_sequence")==0
     && (pTargetSequence = doltliteFindTableByNameNoCase(
                              aTarget, nTarget, "sqlite_sequence"))!=0 ){
      rc = mergeSequenceRoots(db, pTargetSequence, &aIgnored[i],
                              &pTargetSequence->root);
      if( rc!=SQLITE_OK ) goto working_done;
      continue;
    }
    zName = aIgnored[i].zName ? sqlite3_mprintf("%s", aIgnored[i].zName) : 0;
    if( aIgnored[i].zName && !zName ){
      rc = SQLITE_NOMEM;
      goto working_done;
    }
    aNew = sqlite3_realloc64(aTarget,
        ((sqlite3_uint64)nTarget+1) * sizeof(*aTarget));
    if( !aNew ){
      sqlite3_free(zName);
      rc = SQLITE_NOMEM;
      goto working_done;
    }
    aTarget = aNew;
    aTarget[nTarget] = aIgnored[i];
    aTarget[nTarget].zName = zName;
    aTarget[nTarget++].iTable = iNext;
    iOld = aIgnored[i].iTable;
    /* Table and clustered primary-key rows share a number. */
    for(j=0; j<nSchema; j++){
      if( aSchema[j].iRootpage==iOld ) aSchema[j].iRootpage = iNext;
    }
    iNext++;
  }
  memset(&schemaRoot, 0, sizeof(schemaRoot));
  for(i=0; i<nTarget; i++){
    if( aTarget[i].iTable==1 ) masterFlags = aTarget[i].flags;
  }
  for(i=0; i<nTargetSchema && rc==SQLITE_OK; i++){
    rc = mergeAppendSchemaEntry(db, &schemaRoot, masterFlags,
                                iSchemaRowid++, &aTargetSchema[i]);
  }
  for(i=0; i<nSchema && rc==SQLITE_OK; i++){
    rc = mergeAppendSchemaEntry(db, &schemaRoot, masterFlags,
                                iSchemaRowid++, &aSchema[i]);
  }
  for(i=0; i<nTarget; i++){
    if( aTarget[i].iTable==1 ) aTarget[i].root = schemaRoot;
  }
  if( rc==SQLITE_OK ){
    rc = mergeStoreCatalog(db, aTarget, nTarget, 0, 0, pWorking);
  }

working_done:
  doltliteFreeCatalog(aIgnored, nIgnored);
  doltliteFreeCatalog(aTarget, nTarget);
  freeSchemaEntries(aSchema, nSchema);
  freeSchemaEntries(aTargetSchema, nTargetSchema);
  return rc;
}

static const char *mergeSchemaOwner(const SchemaEntry *p){
  if( !p->zType ) return 0;
  return strcmp(p->zType,"index")==0 || strcmp(p->zType,"trigger")==0
      ? p->zTblName : p->zName;
}

static int mergeOwnerSame(
  struct TableEntry *aA, int nA, SchemaEntry *aAs, int nAs,
  struct TableEntry *aB, int nB, SchemaEntry *aBs, int nBs,
  const char *zOwner
){
  int side, i;
  for(side=0; side<2; side++){
    SchemaEntry *aFrom = side ? aBs : aAs;
    SchemaEntry *aTo = side ? aAs : aBs;
    int nFrom = side ? nBs : nAs;
    int nTo = side ? nAs : nBs;
    for(i=0; i<nFrom; i++){
      const char *z = mergeSchemaOwner(&aFrom[i]);
      SchemaEntry *pOther;
      struct TableEntry *pA, *pB;
      if( !z || sqlite3_stricmp(z,zOwner)!=0 ) continue;
      if( schemaEntryChangedByType(aFrom,nFrom,aTo,nTo,
                                   aFrom[i].zType,aFrom[i].zName) ){
        return 0;
      }
      pOther = findSchemaEntryInNamespace(aTo,nTo,aFrom[i].zType,aFrom[i].zName);
      if( aFrom[i].iRootpage<=1 || !pOther ) continue;
      pA = doltliteFindTableByNumber(side ? aB : aA,
          side ? nB : nA,aFrom[i].iRootpage);
      pB = doltliteFindTableByNumber(side ? aA : aB,
          side ? nA : nB,pOther->iRootpage);
      if( (pA==0)!=(pB==0) ) return 0;
      if( pA && (pA->flags!=pB->flags
       || prollyHashCompare(&pA->root,&pB->root)!=0
       || prollyHashCompare(&pA->schemaHash,&pB->schemaHash)!=0) ) return 0;
    }
  }
  return 1;
}

static int mergeLocalOwnerCollides(
  SchemaEntry *aWorking, int nWorking,
  SchemaEntry *aOther, int nOther,
  struct TableEntry *aLocal, int nLocal,
  const char *zOwner
){
  int i;
  for(i=0; i<nWorking; i++){
    const char *z = mergeSchemaOwner(&aWorking[i]);
    SchemaEntry *pOther;
    const char *zOther;
    if( !z || sqlite3_stricmp(z, zOwner)!=0 ) continue;
    pOther = findSchemaEntryInNamespace(
        aOther, nOther, aWorking[i].zType, aWorking[i].zName);
    if( !pOther ) continue;
    zOther = mergeSchemaOwner(pOther);
    if( !zOther || !doltliteFindTableByNameNoCase(aLocal, nLocal, zOther) ){
      return 1;
    }
  }
  return 0;
}

static int mergeStagedDiffersFromWorking(
  sqlite3 *db, const ProllyHash *pStaged, const ProllyHash *pWorking,
  struct TableEntry *aTables, int nTables, const char **pzDiff
){
  const ProllyHash *apHash[2] = {pStaged, pWorking};
  struct TableEntry *aCat[2] = {0, 0};
  SchemaEntry *aSchema[2] = {0, 0};
  int anCat[2] = {0, 0}, anSchema[2] = {0, 0};
  int i, rc = SQLITE_OK;
  *pzDiff = 0;
  for(i=0; i<2 && rc==SQLITE_OK; i++){
    rc = mergeLoadCatSchema(db, apHash[i], &aCat[i], &anCat[i],
                            &aSchema[i], &anSchema[i]);
  }
  for(i=0; i<nTables && rc==SQLITE_OK; i++){
    if( !mergeOwnerSame(aCat[0], anCat[0], aSchema[0], anSchema[0],
                        aCat[1], anCat[1], aSchema[1], anSchema[1],
                        aTables[i].zName) ){
      *pzDiff = aTables[i].zName;
      break;
    }
  }
  for(i=0; i<2; i++){
    doltliteFreeCatalog(aCat[i], anCat[i]);
    freeSchemaEntries(aSchema[i], anSchema[i]);
  }
  return rc;
}

static int mergeFindLocalTables(
  sqlite3 *db, const ProllyHash *pHead, const ProllyHash *pWorking,
  const ProllyHash *pTheirHead, struct TableEntry **paLocal, int *pnLocal,
  int bRefuse, char **pzErr
){
  const ProllyHash *apHash[3] = {pHead,pWorking,pTheirHead};
  struct TableEntry *aCat[3] = {0,0,0};
  SchemaEntry *aSchema[3] = {0,0,0};
  int anCat[3] = {0,0,0}, anSchema[3] = {0,0,0};
  int side, i, rc = SQLITE_OK;
  for(i=0; i<3 && rc==SQLITE_OK; i++){
    rc = mergeLoadCatSchema(db, apHash[i], &aCat[i], &anCat[i],
                            &aSchema[i], &anSchema[i]);
  }
  for(side=0; side<2 && rc==SQLITE_OK; side++){
    for(i=0; i<anSchema[side] && rc==SQLITE_OK; i++){
      const char *z = mergeSchemaOwner(&aSchema[side][i]);
      struct TableEntry *aNew;
      int ignored;
      if( !z || strcmp(z,"sqlite_sequence")==0
       || doltliteFindTableByNameNoCase(*paLocal,*pnLocal,z) ) continue;
      if( mergeOwnerSame(aCat[0],anCat[0],aSchema[0],anSchema[0],
                         aCat[1],anCat[1],aSchema[1],anSchema[1],z) ) continue;
      rc = mergeOwnerIgnored(db,aCat[0],anCat[0],aSchema[0],anSchema[0],
          0,mergeVirtualOwner(db,aSchema[side],anSchema[side],z),
          &ignored,pzErr);
      if( rc!=SQLITE_OK || ignored ) continue;
      if( !mergeOwnerSame(aCat[0],anCat[0],aSchema[0],anSchema[0],
                          aCat[2],anCat[2],aSchema[2],anSchema[2],z) ){
        if( !bRefuse ) continue;
        *pzErr = sqlite3_mprintf(
            "uncommitted changes would be stomped by merge: %s",z);
        rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
        break;
      }
      aNew = sqlite3_realloc64(*paLocal,
          ((sqlite3_uint64)*pnLocal+1)*sizeof(*aNew));
      if( !aNew ){ rc = SQLITE_NOMEM; break; }
      *paLocal = aNew;
      memset(&aNew[*pnLocal],0,sizeof(*aNew));
      aNew[*pnLocal].zName = sqlite3_mprintf("%s",z);
      if( !aNew[*pnLocal].zName ){ rc = SQLITE_NOMEM; break; }
      (*pnLocal)++;
    }
  }
  while( rc==SQLITE_OK ){
    int removed = 0;
    for(i=0; i<*pnLocal; i++){
      const char *z = (*paLocal)[i].zName;
      if( mergeLocalOwnerCollides(aSchema[1],anSchema[1],
                                  aSchema[2],anSchema[2],
                                  *paLocal,*pnLocal,z)
       || mergeLocalOwnerCollides(aSchema[1],anSchema[1],
                                  aSchema[0],anSchema[0],
                                  *paLocal,*pnLocal,z) ){
        if( bRefuse ){
          *pzErr = sqlite3_mprintf(
              "uncommitted changes would be stomped by merge: %s",z);
          rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
          break;
        }
        sqlite3_free((*paLocal)[i].zName);
        (*paLocal)[i] = (*paLocal)[--(*pnLocal)];
        i--;
        removed = 1;
      }
    }
    if( !removed ) break;
  }
  for(i=0; i<3; i++){
    doltliteFreeCatalog(aCat[i],anCat[i]);
    freeSchemaEntries(aSchema[i],anSchema[i]);
  }
  return rc;
}

static int mergeCopyLocalTables(
  sqlite3 *db, const ProllyHash *pSource, const ProllyHash *pTarget,
  struct TableEntry *aLocal, int nLocal, ProllyHash *pOut, char **pzErr
){
  const ProllyHash *apHash[2] = {pTarget,pSource};
  struct TableEntry *aCat[2] = {0,0}, *aFinal = 0;
  SchemaEntry *aSchema[2] = {0,0};
  int anCat[2] = {0,0}, anSchema[2] = {0,0};
  struct TableEntry sequence, *pMaster, *pSequence[2] = {0,0};
  SchemaEntry *pSequenceSchema[2] = {0,0};
  ProllyHash root;
  Pgno offset;
  i64 rowid = 1;
  int side, i, j, nFinal = 0, rc = SQLITE_OK;
  *pOut = *pTarget;
  if( nLocal==0 ) return SQLITE_OK;
  for(i=0; i<2 && rc==SQLITE_OK; i++){
    rc = mergeLoadCatSchema(db, apHash[i], &aCat[i], &anCat[i],
                            &aSchema[i], &anSchema[i]);
  }
  if( rc!=SQLITE_OK ) goto copy_done;
  rc = doltliteDisjoinCatalogEntries(db,aCat[1],anCat[1],
                                     aCat[0],anCat[0],&offset);
  if( rc!=SQLITE_OK ) goto copy_done;
  for(i=0; i<anSchema[0]; i++){
    if( aSchema[0][i].iRootpage>1 ) aSchema[0][i].iRootpage += offset;
  }
  aFinal = sqlite3_malloc64(((sqlite3_uint64)anCat[0]+anCat[1]+1)
                            * sizeof(*aFinal));
  if( !aFinal ){ rc = SQLITE_NOMEM; goto copy_done; }
  pMaster = doltliteFindTableByNumber(aCat[0],anCat[0],1);
  if( !pMaster ){ rc = SQLITE_CORRUPT; goto copy_done; }
  aFinal[nFinal++] = *pMaster;
  memset(&root,0,sizeof(root));
  for(side=0; side<2; side++){
    for(i=0; i<anCat[side]; i++){
      struct TableEntry *p = &aCat[side][i];
      const char *z = p->zName;
      if( p->iTable<=1 ) continue;
      if( z && strcmp(z,"sqlite_sequence")==0 ){
        pSequence[side] = p;
        pSequenceSchema[side] = findSchemaEntry(aSchema[side],anSchema[side],z);
        continue;
      }
      if( !z ){
        for(j=0; j<anSchema[side]; j++){
          if( aSchema[side][j].iRootpage==p->iTable ){
            z = mergeSchemaOwner(&aSchema[side][j]);
            break;
          }
        }
      }
      if( (doltliteFindTableByNameNoCase(aLocal,nLocal,z)!=0)==side ){
        aFinal[nFinal++] = *p;
      }
    }
    for(i=0; i<anSchema[side] && rc==SQLITE_OK; i++){
      SchemaEntry *p = &aSchema[side][i];
      const char *z = mergeSchemaOwner(p);
      if( z && strcmp(z,"sqlite_sequence")==0 ) continue;
      if( (doltliteFindTableByNameNoCase(aLocal,nLocal,z)!=0)==side ){
        if( side==1 ){
          SchemaEntry *pDup = findSchemaEntryInNamespace(
              aSchema[0],anSchema[0],p->zType,p->zName);
          if( pDup ){
            const char *zDupOwner = mergeSchemaOwner(pDup);
            if( !zDupOwner
             || !doltliteFindTableByNameNoCase(aLocal,nLocal,zDupOwner) ){
              if( pzErr && !*pzErr ){
                *pzErr = sqlite3_mprintf(
                    "uncommitted changes would be stomped by merge: %s",
                    z ? z : p->zName);
              }
              rc = (pzErr && !*pzErr) ? SQLITE_NOMEM : SQLITE_ERROR;
              break;
            }
          }
        }
        rc = mergeAppendSchemaEntry(db,&root,pMaster->flags,rowid++,p);
      }
    }
  }
  if( rc==SQLITE_OK && (pSequence[0] || pSequence[1]) ){
    struct TableEntry parts[2];
    int nDiscard, nKeep;
    ProllyHash discard;
    memset(parts,0,sizeof(parts));
    for(side=0; side<2 && rc==SQLITE_OK; side++){
      if( !pSequence[side] ) continue;
      parts[side] = *pSequence[side];
      rc = mergeSplitSequenceRoot(db,pSequence[side],aLocal,nLocal,0,0,1,
          side ? &discard : &parts[side].root,&nDiscard,
          side ? &parts[side].root : &discard,&nKeep,pzErr);
    }
    side = pSequence[0] ? 0 : 1;
    sequence = *pSequence[side];
    parts[0].flags = parts[1].flags = sequence.flags;
    if( rc==SQLITE_OK ){
      rc = mergeSequenceRoots(db,&parts[0],&parts[1],&sequence.root);
    }
    if( rc==SQLITE_OK ){
      aFinal[nFinal++] = sequence;
      rc = mergeAppendSchemaEntry(db,&root,pMaster->flags,rowid++,
                                  pSequenceSchema[side]);
    }
  }
  aFinal[0].root = root;
  if( rc==SQLITE_OK ) rc = mergeStoreCatalog(db,aFinal,nFinal,0,0,pOut);
copy_done:
  sqlite3_free(aFinal);
  for(i=0; i<2; i++){
    doltliteFreeCatalog(aCat[i],anCat[i]);
    freeSchemaEntries(aSchema[i],anSchema[i]);
  }
  return rc;
}

int doltliteSeparateIgnoredChanges(
  sqlite3 *db,
  int *pDirty,
  ProllyHash *pIgnored,
  char **pzErr
){
  ProllyHash headCatHash, stagedHash, trackedHash;
  char *zErr = 0;
  int rc;

  if( pzErr ) *pzErr = 0;
  *pDirty = 0;
  memset(pIgnored, 0, sizeof(*pIgnored));
  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashIsEmpty(&headCatHash) ){
    return doltliteHasUncommittedChanges(db, pDirty);
  }
  /* A staged edit is a real change. An ignored table is not staged. */
  doltliteGetSessionStaged(db, &stagedHash);
  if( !prollyHashIsEmpty(&stagedHash)
   && prollyHashCompare(&headCatHash, &stagedHash)!=0 ){
    *pDirty = 1;
    return SQLITE_OK;
  }
  /* Peel untracked ignored tables into *pIgnored. A tracked edit, including
  ** one whose name matches dolt_ignore, stays in the tracked catalog.
  ** Copying that catalog back from head would hide the edit. */
  rc = mergeSplitWorkingCatalog(db, &headCatHash, &headCatHash, 0,
                                &trackedHash, pIgnored, &zErr);
  if( rc==SQLITE_OK && prollyHashCompare(&trackedHash, &headCatHash)!=0 ){
    *pDirty = 1;
  }
  if( pzErr ) *pzErr = zErr;
  else sqlite3_free(zErr);
  return rc;
}

int doltliteAttachIgnoredCatalog(
  sqlite3 *db, const ProllyHash *pTarget, const ProllyHash *pIgnored,
  ProllyHash *pWorking, char **pzErr
){
  char *zErr = 0;
  int rc;

  if( pzErr ) *pzErr = 0;
  rc = mergeWorkingCatalog(db, pIgnored, pTarget, pWorking, &zErr);
  if( pzErr ) *pzErr = zErr;
  else sqlite3_free(zErr);
  return rc;
}

static int mergeOverlayWorking(
  sqlite3 *db, const ProllyHash *pBase, const ProllyHash *pIgnored,
  const ProllyHash *pLocalCatalog, struct TableEntry *aLocal, int nLocal,
  int bSwitch, ProllyHash *pWorking, char **pzErr
){
  int rc = bSwitch ? doltliteSwitchCatalog(db, pBase) : SQLITE_OK;
  *pWorking = *pBase;
  if( rc==SQLITE_OK && !prollyHashIsEmpty(pIgnored) ){
    rc = mergeWorkingCatalog(db, pIgnored, pBase, pWorking, pzErr);
    if( rc==SQLITE_OK && bSwitch ) rc = doltliteSwitchCatalog(db, pWorking);
  }
  if( rc==SQLITE_OK && nLocal>0 ){
    rc = mergeCopyLocalTables(db, pLocalCatalog, pWorking,
                              aLocal, nLocal, pWorking, pzErr);
    if( rc==SQLITE_OK && bSwitch ) rc = doltliteSwitchCatalog(db, pWorking);
  }
  return rc;
}

static int mergeAbortInPlace(sqlite3 *db){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash ourHead, cleanWorkingSet;
  ProllyHash headCatHash, stagedHash, trackedHash, ignoredHash, workingHash;
  ProllyHash localHash, mergeHead, emptyHash;
  DoltliteCommit theirCommit;
  struct TableEntry *aLocal = 0;
  DoltliteTxnState saved;
  char *zErr = 0;
  int nLocal = 0, graphLocked = 0, rc;

  memset(&emptyHash, 0, sizeof(emptyHash));
  memset(&theirCommit, 0, sizeof(theirCommit));
  memset(&saved, 0, sizeof(saved));
  if( !cs ) return SQLITE_ERROR;

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return rc;

  doltliteGetSessionHead(db, &ourHead);
  doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);
  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &stagedHash);
  if( prollyHashIsEmpty(&stagedHash) ) stagedHash = headCatHash;
  doltliteGetSessionMergeState(db, 0, &mergeHead, 0);
  rc = doltliteFlushCatalogToHash(db, &localHash);
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&mergeHead) ){
    rc = doltliteLoadCommit(db, &mergeHead, &theirCommit);
    if( rc==SQLITE_OK ){
      rc = mergeFindLocalTables(db, &headCatHash, &localHash,
          &theirCommit.catalogHash, &aLocal, &nLocal, 0, &zErr);
    }
  }
  doltliteCommitClear(&theirCommit);
  if( rc==SQLITE_OK ){
    rc = mergeSplitWorkingCatalog(db, &stagedHash, &stagedHash, 0, &trackedHash,
                                 &ignoredHash, &zErr);
  }
  if( rc==SQLITE_OK ){
    rc = mergeOverlayWorking(db, &headCatHash, &ignoredHash, &localHash,
                             aLocal, nLocal, 0, &workingHash, &zErr);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteRefreshAndConfirmHead(db, cs, &ourHead);
    if( rc==SQLITE_OK ){
      graphLocked = 1;
      rc = doltliteConfirmWorkingSet(db, cs, &cleanWorkingSet);
    }
  }
  if( rc==SQLITE_OK ) rc = doltliteApplyHardReset(db, &workingHash);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionStaged(db, &headCatHash);
  if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK && doltliteSessionHasConstraintViolations(db) ){
    rc = doltliteSetSessionConstraintViolationsCatalog(db, &emptyHash);
  }
  if( rc==SQLITE_OK ) rc = doltlitePersistOrSaveWorkingSet(db);
  if( graphLocked ){
    chunkStoreUnlock(cs);
    graphLocked = 0;
  }
  if( rc==SQLITE_OK ) rc = doltliteVcSealActiveSavepoints(db);
  sqlite3_free(zErr);
  doltliteFreeCatalog(aLocal, nLocal);
  if( rc!=SQLITE_OK ) return doltliteRestoreTxnStateOnFailure(db, &saved, rc);
  doltliteTxnStateClear(&saved);
  return SQLITE_OK;
}

#define DOLTLITE_MERGE_FAST_FORWARD_SUBTYPE 'F'

static int mergeFastForward(
  sqlite3 *db, sqlite3_context *context, ChunkStore *cs,
  const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pIgnored, const ProllyHash *pLocalCatalog,
  struct TableEntry *aLocal, int nLocal, int squash
){
  DoltliteCommit theirCommit;
  DoltliteTxnState savedState;
  ProllyHash workingCatHash, cleanWorkingSet;
  char *zErr = 0;
  int rc;
  char hx[PROLLY_HASH_SIZE*2+1];

  assert( db!=0 && cs!=0 && pOurHead!=0 && pTheirHead!=0 );
  memset(&theirCommit, 0, sizeof(theirCommit));
  memset(&savedState, 0, sizeof(savedState));
  doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);

  rc = doltliteLoadCommit(db, pTheirHead, &theirCommit);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, sqlite3_context_db_handle(context),
        "failed to load commit", rc);
    return rc;
  }
  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&theirCommit);
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  rc = mergeOverlayWorking(db, &theirCommit.catalogHash, pIgnored,
                           pLocalCatalog, aLocal, nLocal, 1,
                           &workingCatHash, &zErr);
  /* Past this point the branch ref moves and the result is durable. Honour a
  ** pending interrupt here, while stopping still leaves the branch alone. */
  if( rc==SQLITE_OK && AtomicLoad(&db->u1.isInterrupted)
   && !doltliteVcInterruptDeferred(db, 0) ){
    rc = SQLITE_INTERRUPT;
  }
  if( squash ){
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionStaged(db, &theirCommit.catalogHash);
    }
    if( rc==SQLITE_OK ){
      rc = doltliteRefreshAndConfirmHead(db, cs, pOurHead);
      if( rc==SQLITE_OK ){
        rc = doltliteConfirmWorkingSet(db, cs, &cleanWorkingSet);
        if( rc==SQLITE_OK ){
          rc = db->autoCommit
              ? doltlitePersistWorkingSetWithHash(db, &workingCatHash)
              : doltliteSaveWorkingSet(db);
        }
        chunkStoreUnlock(cs);
      }
    }
  }else{
    if( rc==SQLITE_OK ){
      rc = doltliteUpdateBranchWorkingState(db, doltliteGetSessionBranch(db),
                                            &workingCatHash, NULL);
    }
    if( rc==SQLITE_OK ){
      rc = doltliteCompareAndAdvanceBranch(
          db, pOurHead, &cleanWorkingSet, pTheirHead, &theirCommit.catalogHash,
          &workingCatHash);
    }
  }
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&theirCommit);
    if( rc==SQLITE_BUSY ){
      doltliteCmdResultBranchBusyOrGone(context, db, "merge");
    }
    sqlite3_result_error_code(context,
        doltliteRestoreTxnStateOnFailure(db, &savedState, rc));
    if( zErr ) sqlite3_result_error(context, zErr, -1);
    sqlite3_free(zErr);
    return rc;
  }
  if( !squash || db->autoCommit ) rc = doltliteVcSealEnclosingTxn(db);
  doltliteTxnStateClear(&savedState);
  if( rc!=SQLITE_OK ){
    doltliteCommitClear(&theirCommit);
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( xTestMergeInstall ) xTestMergeInstall(pTestMergeInstallArg);
  doltliteCommitClear(&theirCommit);
  /* The advance completed and is durable. An interrupt that arrived while it
  ** ran cannot be honoured any more, and letting it stand would report a
  ** merge that did happen as one that did not. */
  AtomicStore(&db->u1.isInterrupted, 0);
  doltliteHashToHex(pTheirHead, hx);
  sqlite3_result_text(context, hx, -1, SQLITE_TRANSIENT);
  if( !squash && (context->pFunc->funcFlags & SQLITE_RESULT_SUBTYPE) ){
    sqlite3_result_subtype(context, DOLTLITE_MERGE_FAST_FORWARD_SUBTYPE);
  }
  return SQLITE_OK;
}

/* Quote only names that cannot be written bare: SQLite stores the
** quoting, and quoted vs bare later conflict as different definitions. */
static char *mergeQuotedIfNeeded(const char *zName){
  int i;
  int bPlain = zName[0]!=0
            && (sqlite3Isalpha(zName[0]) || zName[0]=='_');
  for(i=0; bPlain && zName[i]; i++){
    if( !sqlite3Isalnum(zName[i]) && zName[i]!='_' && zName[i]!='$' ){
      bPlain = 0;
    }
  }
  if( bPlain
   && sqlite3KeywordCode((const u8*)zName, (int)strlen(zName))!=TK_ID ){
    bPlain = 0;
  }
  return bPlain ? sqlite3_mprintf("%s", zName)
                : sqlite3_mprintf("\"%w\"", zName);
}

int doltliteMergeRenameKeepText(
  SchemaMergeAction *pAct,
  SchemaEntry *aSide, int nSide,
  SchemaEntry *aOther, int nOther
){
  int i;
  for(i=0; i<nOther; i++){
    SchemaEntry *p = &aOther[i];
    char **az;
    if( !p->zType || !p->zName || !p->zSql ) continue;
    if( strcmp(p->zType, "view")!=0
     && (strcmp(p->zType, "trigger")!=0 || !p->zTblName
         || sqlite3_stricmp(p->zTblName, pAct->zTableName)==0) ){
      continue;
    }
    if( findSchemaEntryInNamespace(aSide, nSide, p->zType, p->zName) ) continue;
    az = sqlite3_realloc(pAct->azKeepText,
                         (pAct->nKeepText+3)*(int)sizeof(char*));
    if( !az ) return SQLITE_NOMEM;
    pAct->azKeepText = az;
    az[pAct->nKeepText] = sqlite3_mprintf("%s", p->zType);
    az[pAct->nKeepText+1] = sqlite3_mprintf("%s", p->zName);
    az[pAct->nKeepText+2] = sqlite3_mprintf("%s", p->zSql);
    pAct->nKeepText += 3;
    if( !az[pAct->nKeepText-3] || !az[pAct->nKeepText-2]
     || !az[pAct->nKeepText-1] ) return SQLITE_NOMEM;
  }
  return SQLITE_OK;
}

static int mergeRestoreKeptText(sqlite3 *db, SchemaMergeAction *pAct){
  u64 savedFlags = db->flags;
  sqlite3_stmt *pUp = 0;
  int i, rc, nChange = 0;
  if( pAct->nKeepText==0 ) return SQLITE_OK;
  db->flags = (savedFlags & ~(u64)SQLITE_Defensive) | SQLITE_WriteSchema;
  rc = sqlite3_prepare_v2(db,
      "UPDATE main.sqlite_master SET sql=?1 WHERE type=?2 COLLATE NOCASE"
      " AND name=?3 COLLATE NOCASE AND sql IS NOT ?1", -1, &pUp, 0);
  for(i=0; rc==SQLITE_OK && i<pAct->nKeepText; i+=3){
    sqlite3_bind_text(pUp, 1, pAct->azKeepText[i+2], -1, SQLITE_STATIC);
    sqlite3_bind_text(pUp, 2, pAct->azKeepText[i], -1, SQLITE_STATIC);
    sqlite3_bind_text(pUp, 3, pAct->azKeepText[i+1], -1, SQLITE_STATIC);
    sqlite3_step(pUp);
    rc = sqlite3_reset(pUp);
    nChange += sqlite3_changes(db);
  }
  sqlite3_finalize(pUp);
  db->flags = savedFlags;
  if( rc==SQLITE_OK && nChange ) sqlite3ResetAllSchemasOfConnection(db);
  return rc;
}

static int mergeApplySchemaActionsInTxn(
  sqlite3 *db, const ProllyHash *pAncCatHash, const ProllyHash *pTheirCatHash,
  SchemaMergeAction *aSchemaActions, int nSchemaActions,
  ProllyHash *pMergedCatHash, char **pzErr
){
  int rc = SQLITE_OK;
  int si;
  char *zErr = 0;

  /* Table renames first: SQLite's rewriter carries every dependent along,
  ** so column actions and reindexes see the final table names. */
  for(si=0; si<nSchemaActions && rc==SQLITE_OK; si++){
    char *zAlter;
    char *zNew;
    if( !aSchemaActions[si].zRenameTable ) continue;
    zNew = mergeQuotedIfNeeded(aSchemaActions[si].zRenameTable);
    zAlter = zNew ? sqlite3_mprintf("ALTER TABLE main.\"%w\" RENAME TO %s",
                                    aSchemaActions[si].zTableName, zNew) : 0;
    sqlite3_free(zNew);
    if( !zAlter ) return SQLITE_NOMEM;
    rc = sqlite3_exec(db, zAlter, 0, 0, &zErr);
    sqlite3_free(zAlter);
    if( rc==SQLITE_OK ) rc = mergeRestoreKeptText(db, &aSchemaActions[si]);
  }

  for(si=0; si<nSchemaActions && rc==SQLITE_OK; si++){
    const char *zTableName = aSchemaActions[si].zTableName;
    int sj;
    for(sj=0; sj<nSchemaActions; sj++){
      if( aSchemaActions[sj].zRenameTable
       && sqlite3_stricmp(zTableName, aSchemaActions[sj].zTableName)==0 ){
        zTableName = aSchemaActions[sj].zRenameTable;
      }
    }
    /* Run RENAME COLUMN before ADD COLUMN so added GENERATED/CHECK clauses
    ** can reference the renamed column and reuses of the old name succeed. */
    for(sj=0; rc==SQLITE_OK && sj+1<aSchemaActions[si].nRenameColumns; sj+=2){
      char *zNew = mergeQuotedIfNeeded(aSchemaActions[si].azRenameColumns[sj+1]);
      char *zAlter = zNew ? sqlite3_mprintf(
          "ALTER TABLE main.\"%w\" RENAME COLUMN \"%w\" TO %s",
          zTableName,
          aSchemaActions[si].azRenameColumns[sj], zNew) : 0;
      sqlite3_free(zNew);
      if( !zAlter ) return SQLITE_NOMEM;
      rc = sqlite3_exec(db, zAlter, 0, 0, &zErr);
      sqlite3_free(zAlter);
    }
    for(sj=0; rc==SQLITE_OK && sj<aSchemaActions[si].nAddColumns; sj++){
      int bWasSet = (db->mDbFlags & DBFLAG_MergeSchemaAdd)!=0;
      char *zAlter = sqlite3_mprintf("ALTER TABLE main.\"%w\" ADD COLUMN %s",
                                      zTableName,
                                      aSchemaActions[si].azAddColumns[sj]);
      if( !zAlter ) return SQLITE_NOMEM;
      db->mDbFlags |= DBFLAG_MergeSchemaAdd;
      if( doltliteMergeInstallStepFails() ){
        rc = SQLITE_BUSY;
        zErr = sqlite3_mprintf("%s", sqlite3ErrStr(rc));
      }else{
        rc = doltliteExecStoredSqlErr(db, zAlter, &zErr);
      }
      if( !bWasSet ) db->mDbFlags &= ~DBFLAG_MergeSchemaAdd;
      sqlite3_free(zAlter);
      if( rc!=SQLITE_OK ) break;
    }
    for(sj=0; rc==SQLITE_OK && sj<aSchemaActions[si].nDropColumns; sj++){
      char *zAlter = sqlite3_mprintf("ALTER TABLE main.\"%w\" DROP COLUMN \"%w\"",
                                      zTableName,
                                      aSchemaActions[si].azDropColumns[sj]);
      if( !zAlter ) return SQLITE_NOMEM;
      rc = sqlite3_exec(db, zAlter, 0, 0, &zErr);
      sqlite3_free(zAlter);
    }
    if( rc==SQLITE_OK && aSchemaActions[si].nClauses>0 ){
      rc = schemaInstallDeferredClauses(
          db, zTableName, aSchemaActions[si].azClauses,
          aSchemaActions[si].nClauses);
      if( rc!=SQLITE_OK && !zErr ){
        zErr = sqlite3_mprintf("%s", sqlite3_errmsg(db));
      }
    }
  }

  for(si=0; si<nSchemaActions && rc==SQLITE_OK; si++){
    int sj;
    for(sj=0; rc==SQLITE_OK && sj<aSchemaActions[si].nCreateIndexes; sj++){
      int bWasSet = (db->mDbFlags & DBFLAG_MergeIndexNoUnique)!=0;
      char *zCreate = doltliteQualifyCreateObjectMain(
          aSchemaActions[si].azCreateIndexes[sj], TK_INDEX);
      if( !zCreate ) return SQLITE_NOMEM;
      db->mDbFlags |= DBFLAG_MergeIndexNoUnique;
      rc = doltliteExecStoredSqlErr(db, zCreate, &zErr);
      if( !bWasSet ) db->mDbFlags &= ~DBFLAG_MergeIndexNoUnique;
      sqlite3_free(zCreate);
    }
  }

  if( rc==SQLITE_OK ){
    rc = doltliteFlushCatalogToHash(db, pMergedCatHash);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteRenameConflictTables(db, aSchemaActions, nSchemaActions);
  }
  if( zErr ){
    *pzErr = sqlite3_mprintf(
        "cannot merge: schema change could not be applied: %s", zErr);
    sqlite3_free(zErr);
    if( !*pzErr ) rc = SQLITE_NOMEM;
  }
  return rc;
}

/* In autocommit each nested statement commits and publishes on its own, so
** a peer would read a half-installed merge, and a later statement that fails
** leaves it on disk. One transaction publishes all of it or none. */
int doltliteMergeAutocommitTxnBegin(sqlite3 *db, int *pbBegan){
  int rc = SQLITE_OK;
  *pbBegan = 0;
  if( db->autoCommit && db->nVdbeWrite==0 ){
    rc = sqlite3_exec(db, "BEGIN IMMEDIATE", 0, 0, 0);
    *pbBegan = !db->autoCommit;
  }
  return rc;
}

int doltliteMergeAutocommitTxnEnd(sqlite3 *db, int bBegan, int rc){
  if( bBegan && rc==SQLITE_OK ){
    rc = doltliteCommitInternalTxn(db);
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

int doltliteApplyMergeSchemaActions(
  sqlite3 *db, const ProllyHash *pAncCatHash, const ProllyHash *pTheirCatHash,
  SchemaMergeAction *aSchemaActions, int nSchemaActions,
  ProllyHash *pMergedCatHash, char **pzErr
){
  int bBegan;
  int rc = doltliteMergeAutocommitTxnBegin(db, &bBegan);
  if( rc==SQLITE_OK ){
    rc = mergeApplySchemaActionsInTxn(db, pAncCatHash, pTheirCatHash,
                                      aSchemaActions, nSchemaActions,
                                      pMergedCatHash, pzErr);
  }else if( !*pzErr ){
    *pzErr = sqlite3_mprintf(
        "cannot merge: schema change could not be applied: %s",
        sqlite3_errmsg(db));
  }
  return doltliteMergeAutocommitTxnEnd(db, bBegan, rc);
}

static int mergeRefLoadCatalogs(
  sqlite3 *db, const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pAncestorHash, DoltliteCommit *pOurCommit,
  DoltliteCommit *pTheirCommit, ProllyHash *pOurCat, ProllyHash *pTheirCat,
  ProllyHash *pAncCat, const char **pzFail
){
  DoltliteCommit ancCommit;
  int rc;

  memset(&ancCommit, 0, sizeof(ancCommit));
  *pzFail = 0;
  rc = doltliteLoadCommit(db, pOurHead, pOurCommit);
  if( rc!=SQLITE_OK ){ *pzFail = "failed to load our commit"; return rc; }
  *pOurCat = pOurCommit->catalogHash;

  rc = doltliteLoadCommit(db, pTheirHead, pTheirCommit);
  if( rc!=SQLITE_OK ){ *pzFail = "failed to load their commit"; return rc; }
  *pTheirCat = pTheirCommit->catalogHash;

  rc = doltliteLoadCommit(db, pAncestorHash, &ancCommit);
  if( rc!=SQLITE_OK ){ *pzFail = "failed to load ancestor"; return rc; }
  *pAncCat = ancCommit.catalogHash;
  doltliteCommitClear(&ancCommit);
  return SQLITE_OK;
}

int doltliteRebuildVirtualTables(sqlite3 *db, char **azRebuild, int nRebuild){
  int i;
  int rc = SQLITE_OK;
  (void)sqlite3_exec(db, "SELECT 1 FROM main.sqlite_master LIMIT 1", 0, 0, 0);
  for(i=0; i<nRebuild && rc==SQLITE_OK; i++){
    const char *zOwner = azRebuild[i];
    Table *pTab = sqlite3FindTable(db, zOwner, "main");
    char *zSql;
    if( pTab && IsVirtual(pTab) && pTab->u.vtab.nArg>0
     && sqlite3_stricmp(pTab->u.vtab.azArg[0], "vec1")!=0 ){
      zSql = sqlite3_mprintf(
          "INSERT INTO main.\"%w\"(\"%w\") VALUES('rebuild')", zOwner, zOwner);
    }else{
      zSql = sqlite3_mprintf(
          "INSERT INTO main.\"%w\"(cmd, arg) VALUES('rebuild',"
          " (SELECT val FROM main.\"%w_model\" WHERE id=1))", zOwner, zOwner);
    }
    if( !zSql ) return SQLITE_NOMEM;
    rc = sqlite3_exec(db, zSql, 0, 0, 0);
    sqlite3_free(zSql);
  }
  return rc;
}

/* A constraint's autoindex is named after its table, so a table rename
** applied with the schema actions renames it too. */
static int mergeReindexFollowTableRenames(
  SchemaMergeAction *aActions, int nActions, char **azReindex, int nReindex
){
  int i, j;
  for(j=0; j<nReindex; j++){
    if( !azReindex[j]
     || sqlite3_strnicmp(azReindex[j], "sqlite_autoindex_", 17)!=0 ){
      continue;
    }
    for(i=0; i<nActions; i++){
      const char *zTab = aActions[i].zTableName;
      const char *zSuffix;
      char *zNew;
      int nTab, nOff, allDigits;
      if( !aActions[i].zRenameTable || !zTab ) continue;
      nTab = sqlite3Strlen30(zTab);
      if( sqlite3_strnicmp(azReindex[j]+17, zTab, nTab)!=0
       || azReindex[j][17+nTab]!='_' ){
        continue;
      }
      nOff = 17 + nTab + 1;
      zSuffix = azReindex[j] + nOff;
      allDigits = zSuffix[0]!=0;
      while( *zSuffix && allDigits ){
        if( !sqlite3Isdigit(*zSuffix) ) allDigits = 0;
        zSuffix++;
      }
      if( !allDigits ) continue;
      zNew = sqlite3_mprintf("sqlite_autoindex_%s_%s",
                             aActions[i].zRenameTable, azReindex[j]+nOff);
      if( !zNew ) return SQLITE_NOMEM;
      sqlite3_free(azReindex[j]);
      azReindex[j] = zNew;
      break;
    }
  }
  return SQLITE_OK;
}

static int mergeRefInstallMergedCatalog(
  sqlite3 *db, const ProllyHash *pAncCat, const ProllyHash *pTheirCat,
  ProllyHash *pMergedCat, const ProllyHash *pIgnored, ProllyHash *pWorkingCat,
  struct TableEntry *aLocal, int nLocal, int nMergeConflicts,
  SchemaMergeAction **paSchemaActions, int *pnSchemaActions,
  char ***pazReindex, int *pnReindex,
  char ***pazRebuildVtabs, int *pnRebuildVtabs, char **pzErr
){
  ProllyHash trackedBaseHash = *pMergedCat;
  int bBegan = 0, rc = SQLITE_OK;

  if( xTestMergeInstall ) xTestMergeInstall(pTestMergeInstallArg);

  if( *pnSchemaActions>0 || *pnReindex>0
   || (*pnRebuildVtabs>0 && nMergeConflicts==0) ){
    rc = doltliteMergeAutocommitTxnBegin(db, &bBegan);
  }
  if( rc==SQLITE_OK && *pnSchemaActions > 0 ){
    rc = doltliteApplyMergeSchemaActions(db, pAncCat, pTheirCat,
                                         *paSchemaActions, *pnSchemaActions,
                                         pWorkingCat, pzErr);
  }
  if( rc==SQLITE_OK ){
    rc = mergeReindexFollowTableRenames(*paSchemaActions, *pnSchemaActions,
                                        *pazReindex, *pnReindex);
  }
  freeSchemaMergeActions(*paSchemaActions, *pnSchemaActions);
  *paSchemaActions = 0; *pnSchemaActions = 0;
  if( rc!=SQLITE_OK ) goto install_sql_done;

  /* Adopted indexes cover only their branch's rows; rebuild over merged
  ** tables before the flush, conflicted rows included, since those hold our
  ** value. On a conflicted merge a name may belong to an excluded
  ** dual-rename parent that the merged schema no longer has. */
  if( *pnReindex>0 ){
    rc = doltliteReindexNamedIndexes(db, *pazReindex, *pnReindex,
                                     nMergeConflicts>0);
  }
  doltliteFreeStringArray(*pazReindex, *pnReindex);
  *pazReindex = 0; *pnReindex = 0;
  if( rc!=SQLITE_OK ) goto install_sql_done;

  /* Rebuild derived vtab shadows from merged content while the catalog
  ** is live, including rebuildable vtabs alongside unrelated conflicts. */
  if( *pnRebuildVtabs>0 ){
    rc = doltliteRebuildVirtualTables(db, *pazRebuildVtabs, *pnRebuildVtabs);
  }
  doltliteFreeStringArray(*pazRebuildVtabs, *pnRebuildVtabs);
  *pazRebuildVtabs = 0; *pnRebuildVtabs = 0;
  if( rc!=SQLITE_OK ) goto install_sql_done;

  /* sqlite_stat* is derived; ANALYZE after a clean merge. */
  if( nMergeConflicts==0 ){
    sqlite3_stmt *pProbe = 0;
    int hasStat1 = 0;
    if( sqlite3_prepare_v2(db,
        "SELECT 1 FROM main.sqlite_master "
        "WHERE type='table' AND name='sqlite_stat1' LIMIT 1",
        -1, &pProbe, 0)==SQLITE_OK ){
      if( sqlite3_step(pProbe)==SQLITE_ROW ) hasStat1 = 1;
      sqlite3_finalize(pProbe);
    }
    if( hasStat1 ) (void)sqlite3_exec(db, "ANALYZE main", 0, 0, 0);
  }

install_sql_done:
  rc = doltliteMergeAutocommitTxnEnd(db, bBegan, rc);
  if( rc!=SQLITE_OK ){
    doltliteFreeStringArray(*pazReindex, *pnReindex);
    *pazReindex = 0; *pnReindex = 0;
    doltliteFreeStringArray(*pazRebuildVtabs, *pnRebuildVtabs);
    *pazRebuildVtabs = 0; *pnRebuildVtabs = 0;
    return rc;
  }

  rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteFlushCatalogToHash(db, pWorkingCat);
  if( rc==SQLITE_OK ){
    *pMergedCat = *pWorkingCat;
    if( !prollyHashIsEmpty(pIgnored) ){
      ProllyHash ignoredHash;
      char *zErr = 0;
      rc = mergeSplitWorkingCatalog(db, pIgnored, &trackedBaseHash, 1,
                                    pMergedCat, &ignoredHash, &zErr);
      sqlite3_free(zErr);
    }
  }
  if( rc==SQLITE_OK && nLocal>0 ){
    rc = mergeCopyLocalTables(db, &trackedBaseHash, pMergedCat,
                              aLocal, nLocal, pMergedCat, pzErr);
  }
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, pWorkingCat);
  if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
  if( rc==SQLITE_OK ){
    rc = doltliteUpdateBranchWorkingState(db,
        doltliteGetSessionBranch(db), pWorkingCat, NULL);
  }
  return rc;
}

static int mergeFailRestore(
  sqlite3 *db, sqlite3_context *context, DoltliteTxnState *pSaved, int rc
){
  sqlite3_result_error_code(context,
      doltliteRestoreTxnStateOnFailure(db, pSaved, rc));
  return SQLITE_ERROR;
}

static int mergeRefCreateMergeCommit(
  sqlite3 *db, sqlite3_context *context, DoltliteTxnState *pSaved,
  const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pMergedCat, const ProllyHash *pWorkingCat,
  const ProllyHash *pCleanWorkingSet, const char *zBranch,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail,
  int nExtraParents
){
  ProllyHash commitHash;
  char hexBuf[PROLLY_HASH_SIZE*2+1];
  const char *zCommitMsg;
  char *zDefaultMsg = 0;
  int rc, restoreRc;

  rc = doltliteSetSessionStaged(db, pMergedCat);
  if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);

  if( zMessage && zMessage[0] ){
    zCommitMsg = zMessage;
  }else{
    zDefaultMsg = sqlite3_mprintf("Merge branch '%s' into %s",
                                  zBranch, doltliteGetSessionBranch(db));
    if( !zDefaultMsg ) return mergeFailRestore(db, context, pSaved, SQLITE_NOMEM);
    zCommitMsg = zDefaultMsg;
  }
  rc = doltliteCreateAndStoreCommit(db, pOurHead, pMergedCat,
      zCommitMsg, zAuthorName, zAuthorEmail, nExtraParents ? pTheirHead : NULL,
      nExtraParents, &commitHash);
  sqlite3_free(zDefaultMsg);
  if( rc!=SQLITE_OK ){
    /* Catalog is already live; leaving it lets dolt_commit drop theirHead
    ** from ancestry. Restore first, and surface a restore failure. */
    restoreRc = doltliteRestoreTxnState(db, pSaved);
    doltliteTxnStateClear(pSaved);
    if( restoreRc!=SQLITE_OK ){
      sqlite3_result_error_code(context, restoreRc);
    }else{
      doltliteVcResultErrorCode(context, db,
          "failed to create merge commit", rc);
    }
    return SQLITE_ERROR;
  }

  doltliteTestCrashFinalize("merge");
  rc = doltliteCompareAndAdvanceBranch(
      db, pOurHead, pCleanWorkingSet, &commitHash, pMergedCat, pWorkingCat);
  if( rc==SQLITE_BUSY ){
    restoreRc = doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
    if( restoreRc!=rc ) sqlite3_result_error_code(context, restoreRc);
    else doltliteCmdResultPeerBranchBusy(context, "merge");
    return SQLITE_ERROR;
  }
  if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);
  rc = doltliteVcSealEnclosingTxn(db);
  doltliteTxnStateClear(pSaved);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
    return SQLITE_ERROR;
  }
  doltliteHashToHex(&commitHash, hexBuf);
  sqlite3_result_text(context, hexBuf, -1, SQLITE_TRANSIENT);
  return SQLITE_OK;
}

static int mergeRefLeaveUncommitted(
  sqlite3 *db, sqlite3_context *context, DoltliteTxnState *pSaved,
  const ProllyHash *pOurHead, const ProllyHash *pTheirHead,
  const ProllyHash *pWorkingCat, const ProllyHash *pCleanWorkingSet,
  const char *zBranch, int bSetMergeState
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash empty;
  int rc;

  memset(&empty, 0, sizeof(empty));
  if( bSetMergeState ){
    rc = doltliteSetSessionMergeState(db, 1, pTheirHead, &empty);
    if( rc==SQLITE_OK ){
      (void)doltliteSetSessionMergeSourceSpec(db, zBranch, pTheirHead);
    }
    if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);
  }

  rc = doltliteRefreshAndConfirmHead(db, cs, pOurHead);
  if( rc==SQLITE_OK ){
    rc = doltliteConfirmWorkingSet(db, cs, pCleanWorkingSet);
    if( rc!=SQLITE_OK ) chunkStoreUnlock(cs);
  }
  if( rc==SQLITE_BUSY ){
    int restoreRc;
    doltliteCmdResultBranchBusyOrGone(context, db, "merge");
    restoreRc = doltliteRestoreTxnStateOnFailure(db, pSaved, rc);
    if( restoreRc!=rc ) sqlite3_result_error_code(context, restoreRc);
    return SQLITE_ERROR;
  }
  if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);
  rc = db->autoCommit ? doltlitePersistWorkingSetWithHash(db, pWorkingCat)
                      : doltliteSaveWorkingSet(db);
  chunkStoreUnlock(cs);
  if( rc!=SQLITE_OK ) return mergeFailRestore(db, context, pSaved, rc);
  if( db->autoCommit ) rc = doltliteVcSealEnclosingTxn(db);
  doltliteTxnStateClear(pSaved);
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
    return SQLITE_ERROR;
  }
  sqlite3_result_int(context, 0);
  return SQLITE_OK;
}

static int mergeRefAbortAfterWriteTxn(
  sqlite3 *db, sqlite3_context *context, const char *zMsg, int rc
){
  doltliteFinishAutocommitWrite(db);
  if( zMsg ) doltliteVcResultErrorCode(context, db, zMsg, rc);
  else doltliteCmdResultWriteTxnError(context, db, rc);
  return SQLITE_ERROR;
}

typedef struct VirtualBaseCandidate VirtualBaseCandidate;
struct VirtualBaseCandidate {
  ProllyHash hash;
  i64 timestamp;
};

static int mergeRefVirtualBase(
  sqlite3 *db, const ProllyHash *pLeft, const ProllyHash *pRight,
  int depth, ProllyHash *pBase, VirtualBaseCells **ppCells, char **pzErr
);

static int mergeRefFoldVirtualBase(
  sqlite3 *db, const ProllyHash *pLeft, const ProllyHash *pRight,
  int depth, ProllyHash *pOut, VirtualBaseCells **ppCells, char **pzErr
){
  DoltliteCommit left, right, base;
  DoltliteTxnState saved;
  ProllyHash ancestor, merged;
  SchemaMergeAction *aActions = 0;
  char **azReindex = 0, **azRebuild = 0;
  int nActions = 0, nReindex = 0, nRebuild = 0;
  int nConflicts = 0, bSaved = 0, bBegan = 0;
  int rc, restoreRc;
  VirtualBaseMerge vb;
  void *pPrevVb;

  memset(&left, 0, sizeof(left));
  memset(&right, 0, sizeof(right));
  memset(&base, 0, sizeof(base));
  memset(&vb, 0, sizeof(vb));
  *ppCells = 0;
  vb.pCollect = doltliteVirtualBaseCellsNew();
  if( !vb.pCollect ) return SQLITE_NOMEM;
  rc = mergeRefVirtualBase(db, pLeft, pRight, depth+1, &ancestor,
                           &vb.pCheck, pzErr);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, pLeft, &left);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, pRight, &right);
  if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, &ancestor, &base);
  /* fts5 buffers writes until xSync, outside any catalog: flush the
  ** caller's into its own tree before switching away, and the fold's into
  ** the virtual base before it is hashed. */
  if( rc==SQLITE_OK ) rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc==SQLITE_OK ) rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ) goto done;
  bSaved = 1;
  rc = doltliteMergeAutocommitTxnBegin(db, &bBegan);
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &left.catalogHash);
  if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
  if( rc==SQLITE_OK ){
    pPrevVb = doltliteSetVirtualBaseMerge(db, &vb);
    rc = doltliteMergeCatalogs(db, &base.catalogHash,
        &left.catalogHash, &right.catalogHash, &merged, &nConflicts, pzErr,
        &aActions, &nActions, 0, 1, &azReindex, &nReindex,
        &azRebuild, &nRebuild);
    doltliteSetVirtualBaseMerge(db, pPrevVb);
  }
  if( (rc==SQLITE_OK && nConflicts>0) || vb.bRefuse ){
    sqlite3_free(*pzErr);
    *pzErr = sqlite3_mprintf(
        "cannot merge: common ancestors conflict while building virtual merge base");
    rc = *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ) rc = doltliteSwitchCatalog(db, &merged);
  if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
  if( rc==SQLITE_OK && nActions>0 ){
    rc = doltliteApplyMergeSchemaActions(db, &base.catalogHash,
        &right.catalogHash, aActions, nActions, &merged, pzErr);
  }
  if( rc==SQLITE_OK && nReindex>0 ){
    rc = mergeReindexFollowTableRenames(aActions, nActions,
        azReindex, nReindex);
    if( rc==SQLITE_OK ){
      rc = doltliteReindexNamedIndexes(db, azReindex, nReindex, 0);
    }
  }
  if( rc==SQLITE_OK && nRebuild>0 ){
    rc = doltliteRebuildVirtualTables(db, azRebuild, nRebuild);
  }
  if( rc==SQLITE_OK ) rc = sqlite3VtabSync(db, db->pVcCommand);
  if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, &merged);
  if( rc==SQLITE_OK ){
    i64 timestamp = left.timestamp>right.timestamp
        ? left.timestamp : right.timestamp;
    rc = doltliteCreateAndStoreCommitWithTime(db, pLeft, &merged,
        "virtual merge base", "DoltLite", "virtual-merge-base@dolthub.com",
        pRight, 1, 1, timestamp, pOut);
  }
done:
  doltliteVirtualBaseCellsFree(vb.pCheck);
  freeSchemaMergeActions(aActions, nActions);
  doltliteFreeStringArray(azReindex, nReindex);
  doltliteFreeStringArray(azRebuild, nRebuild);
  if( bSaved ){
    restoreRc = doltliteRestoreTxnState(db, &saved);
    doltliteTxnStateClear(&saved);
    if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    /* Restore clears the parsed schema. The caller's merge binds secondary
    ** indexes from it, so reload it before returning. */
    else if( rc==SQLITE_OK ) rc = doltlitePrimeSchemaCache(db);
    rc = doltliteMergeAutocommitTxnEnd(db, bBegan, rc);
  }
  if( rc==SQLITE_OK ){
    *ppCells = vb.pCollect;
    vb.pCollect = 0;
  }
  doltliteVirtualBaseCellsFree(vb.pCollect);
  doltliteCommitClear(&left);
  doltliteCommitClear(&right);
  doltliteCommitClear(&base);
  return rc;
}

static int mergeRefVirtualBase(
  sqlite3 *db, const ProllyHash *pLeft, const ProllyHash *pRight,
  int depth, ProllyHash *pBase, VirtualBaseCells **ppCells, char **pzErr
){
  ProllyHash *aBase = 0;
  VirtualBaseCandidate *aCandidate = 0;
  int nBase = 0, i, rc;

  *ppCells = 0;
  if( depth>128 ){
    *pzErr = sqlite3_mprintf("cannot merge: virtual merge base recursion limit");
    return *pzErr ? SQLITE_ERROR : SQLITE_NOMEM;
  }
  rc = doltliteFindAncestors(db, pLeft, pRight, &aBase, &nBase);
  if( rc!=SQLITE_OK ) goto done;
  if( nBase==1 ){
    *pBase = aBase[0];
    goto done;
  }
  aCandidate = sqlite3_malloc64((sqlite3_uint64)nBase*sizeof(*aCandidate));
  if( !aCandidate ){ rc = SQLITE_NOMEM; goto done; }
  for(i=0; i<nBase; i++){
    DoltliteCommit commit;
    VirtualBaseCandidate candidate;
    int j;
    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &aBase[i], &commit);
    if( rc!=SQLITE_OK ) goto done;
    candidate.hash = aBase[i];
    candidate.timestamp = commit.timestamp;
    doltliteCommitClear(&commit);
    for(j=i; j>0; j--){
      if( aCandidate[j-1].timestamp<candidate.timestamp
       || (aCandidate[j-1].timestamp==candidate.timestamp
           && prollyHashCompare(&aCandidate[j-1].hash, &candidate.hash)<0) ){
        break;
      }
      aCandidate[j] = aCandidate[j-1];
    }
    aCandidate[j] = candidate;
  }
  *pBase = aCandidate[0].hash;
  for(i=1; i<nBase && rc==SQLITE_OK; i++){
    ProllyHash merged;
    VirtualBaseCells *pFold = 0;
    rc = mergeRefFoldVirtualBase(db, pBase, &aCandidate[i].hash,
                                depth, &merged, &pFold, pzErr);
    if( rc==SQLITE_OK ) rc = doltliteVirtualBaseCellsAdd(ppCells, pFold);
    if( rc==SQLITE_OK ) *pBase = merged;
  }
done:
  if( rc!=SQLITE_OK ){
    doltliteVirtualBaseCellsFree(*ppCells);
    *ppCells = 0;
  }
  sqlite3_free(aBase);
  sqlite3_free(aCandidate);
  return rc;
}

int doltliteMergeRejectActiveOpState(
  sqlite3_context *ctx,
  const char *zVerb,
  int bRebaseStyleMessages
){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  u8 isMerging = 0;
  u8 isRebasing = 0;
  const char *zFmt = 0;

  doltliteGetSessionMergeState(db, &isMerging, 0, 0);
  doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
  if( bRebaseStyleMessages ){
    const char *zMsg = 0;
    if( isRebasing ){
      zMsg = "rebase already in progress; use --continue or --abort";
    }else if( isMerging || doltliteSessionHasUnresolvedConflicts(db) ){
      zMsg = "unable to start rebase while a merge is in progress; "
             "abort the current merge before proceeding";
    }else if( doltliteSessionHasConstraintViolations(db) ){
      zMsg = "cannot rebase with unresolved constraint violations";
    }else if( doltliteSessionHasPendingReplayCommit(db) ){
      u8 replayKind = 0;
      doltliteGetSessionReplayState(db, &replayKind, 0, 0, 0, 0);
      zMsg = replayKind==DOLTLITE_REPLAY_REVERT
          ? "unable to start rebase while a revert is in progress; "
            "continue or abort the current revert before proceeding"
          : "unable to start rebase while a cherry-pick is in progress; "
            "continue or abort the current cherry-pick before proceeding";
    }
    if( zMsg ){
      sqlite3_result_error(ctx, zMsg, -1);
      return 1;
    }
    return 0;
  }

  if( doltliteSessionHasConstraintViolations(db) ){
    zFmt = "cannot %s with unresolved constraint violations";
  }else if( doltliteSessionHasPendingReplayCommit(db) ){
    sqlite3_result_error(ctx, "a replay is already in progress", -1);
    return 1;
  }else if( doltliteSessionHasUnresolvedConflicts(db) ){
    zFmt = "cannot %s with unresolved conflicts";
  }else if( isMerging ){
    zFmt = "cannot %s while a merge is in progress";
  }else if( isRebasing ){
    zFmt = "cannot %s while a rebase is in progress";
  }
  if( zFmt ){
    char *zErr = sqlite3_mprintf(zFmt, zVerb);
    if( zErr ){ sqlite3_result_error(ctx, zErr, -1); sqlite3_free(zErr); }
    else sqlite3_result_error_nomem(ctx);
    return 1;
  }
  return 0;
}

int doltliteMergeRejectLifecycleArgs(
  sqlite3_context *ctx,
  int isAbort,
  int isContinue,
  int hasOtherArgs,
  const char *zOtherErr
){
  if( isAbort && isContinue ){
    sqlite3_result_error(ctx,
        "--continue and --abort are mutually exclusive", -1);
    return 1;
  }
  if( (isAbort || isContinue) && hasOtherArgs ){
    sqlite3_result_error(ctx, zOtherErr ? zOtherErr : (isAbort
        ? "--abort does not take other arguments"
        : "--continue does not take other arguments"), -1);
    return 1;
  }
  return 0;
}

int doltliteMergeRef(
  sqlite3 *db, sqlite3_context *context, const char *zBranch,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail,
  int noFastForward, int fastForwardOnly, int noCommit, int squash
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash ourHead, theirHead, ancestorHash, cleanWorkingSet;
  ProllyHash ourCatHash, theirCatHash, ancCatHash, mergedCatHash;
  ProllyHash ignoredCatHash, workingCatHash, localCatHash;
  struct TableEntry *aLocal = 0;
  DoltliteTxnState savedState;
  ProllyHash *aBases = 0;
  DoltliteCommit ourCommit, theirCommit;
  SchemaMergeAction *aSchemaActions = 0;
  char **azReindex = 0, **azRebuildVtabs = 0;
  const char *zFail = 0;
  char *zOwnedErr = 0;
  int nLocal = 0, nMergeConflicts = 0, nBases = 0, dirty = 0, rc;
  int bHaveSaved = 0, bPeerBusy = 0, bRestoreOnFail = 0, isMerging = !squash;
  int nSchemaActions = 0, nReindex = 0, nRebuildVtabs = 0, nViolations = 0;
  VirtualBaseMerge vb;
  void *pPrevVb;

  memset(&vb, 0, sizeof(vb));
  memset(&ourCommit, 0, sizeof(ourCommit));
  memset(&theirCommit, 0, sizeof(theirCommit));
  memset(&savedState, 0, sizeof(savedState));
  memset(&mergedCatHash, 0, sizeof(mergedCatHash));
  memset(&ignoredCatHash, 0, sizeof(ignoredCatHash));

  if( !cs ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return SQLITE_ERROR;
  }
  if( !zBranch ){
    sqlite3_result_error(context, "branch name required", -1);
    return SQLITE_ERROR;
  }

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) return mergeRefAbortAfterWriteTxn(db, context, 0, rc);

  doltliteGetSessionHead(db, &ourHead);
  if( prollyHashIsEmpty(&ourHead) ){
    return mergeRefAbortAfterWriteTxn(db, context,
        "no commits on current branch", rc);
  }
  if( doltliteMergeRejectActiveOpState(context, "merge", 0) ){
    doltliteFinishAutocommitWrite(db);
    return SQLITE_ERROR;
  }

  rc = doltliteResolveRef(db, zBranch, &theirHead);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&theirHead) ){
    return mergeRefAbortAfterWriteTxn(db, context,
        doltliteLookupRcIsStoreError(rc) ? sqlite3_errstr(rc)
                                         : "merge source not found", rc);
  }

  if( prollyHashCompare(&ourHead, &theirHead)==0 ){
    doltliteFinishAutocommitWrite(db);
    sqlite3_result_text(context, "Already up to date", -1, SQLITE_STATIC);
    return SQLITE_OK;
  }

  doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);
  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ) return mergeRefAbortAfterWriteTxn(db, context, 0, rc);
  if( dirty ){
    ProllyHash headCatHash, trackedHash, stagedHash;
    DoltliteCommit source;
    memset(&source, 0, sizeof(source));
    rc = doltliteGetHeadCatalogHash(db, &headCatHash);
    if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, &localCatHash);
    if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, &theirHead, &source);
    if( rc==SQLITE_OK ){
      rc = mergeFindLocalTables(db, &headCatHash, &localCatHash,
          &source.catalogHash, &aLocal, &nLocal, 1, &zOwnedErr);
    }
    if( rc==SQLITE_OK ){
      rc = mergeSplitWorkingCatalog(db, &headCatHash, &headCatHash, 0,
                                     &trackedHash, &ignoredCatHash, &zOwnedErr);
    }
    if( rc==SQLITE_OK ){
      rc = mergeCopyLocalTables(db, &headCatHash, &trackedHash,
                                aLocal, nLocal, &trackedHash, &zOwnedErr);
    }
    if( rc==SQLITE_OK && prollyHashCompare(&trackedHash,&headCatHash)!=0 ){
      zOwnedErr = sqlite3_mprintf(
          "uncommitted changes \xe2\x80\x94 commit or reset before merging");
      rc = zOwnedErr ? SQLITE_ERROR : SQLITE_NOMEM;
    }
    if( rc==SQLITE_OK ){
      doltliteGetSessionStaged(db, &stagedHash);
      if( !prollyHashIsEmpty(&stagedHash)
       && prollyHashCompare(&stagedHash, &headCatHash)!=0
       && prollyHashCompare(&stagedHash, &localCatHash)!=0 ){
        struct TableEntry *aStagedLocal = 0;
        int nStagedLocal = 0;
        ProllyHash stagedCheckHash;
        const char *zStagedDiff = 0;
        rc = mergeFindLocalTables(db, &headCatHash, &stagedHash,
            &source.catalogHash, &aStagedLocal, &nStagedLocal, 1, &zOwnedErr);
        if( rc==SQLITE_OK ){
          rc = mergeCopyLocalTables(db, &headCatHash, &stagedHash,
              aStagedLocal, nStagedLocal, &stagedCheckHash, &zOwnedErr);
        }
        if( rc==SQLITE_OK
         && prollyHashCompare(&stagedCheckHash, &headCatHash)!=0 ){
          zOwnedErr = sqlite3_mprintf(
              "uncommitted changes \xe2\x80\x94 commit or reset before merging");
          rc = zOwnedErr ? SQLITE_ERROR : SQLITE_NOMEM;
        }
        if( rc==SQLITE_OK && nStagedLocal>0 ){
          rc = mergeStagedDiffersFromWorking(db, &stagedHash, &localCatHash,
              aStagedLocal, nStagedLocal, &zStagedDiff);
          if( rc==SQLITE_OK && zStagedDiff ){
            zOwnedErr = sqlite3_mprintf(
                "uncommitted changes would be stomped by merge: %s",
                zStagedDiff);
            rc = zOwnedErr ? SQLITE_ERROR : SQLITE_NOMEM;
          }
        }
        doltliteFreeCatalog(aStagedLocal, nStagedLocal);
      }
    }
    doltliteCommitClear(&source);
    if( rc!=SQLITE_OK ){
      rc = mergeRefAbortAfterWriteTxn(db, context, zOwnedErr, rc);
      doltliteFreeCatalog(aLocal, nLocal);
      sqlite3_free(zOwnedErr);
      return rc;
    }
  }

  rc = doltliteFindAncestors(db, &ourHead, &theirHead, &aBases, &nBases);
  if( rc==SQLITE_OK ) ancestorHash = aBases[0];
  else memset(&ancestorHash, 0, sizeof(ancestorHash));
  sqlite3_free(aBases);
  if( rc!=SQLITE_OK || prollyHashIsEmpty(&ancestorHash) ){
    doltliteFreeCatalog(aLocal, nLocal);
    return mergeRefAbortAfterWriteTxn(db, context,
        "no common ancestor found", rc);
  }

  if( prollyHashCompare(&ancestorHash, &theirHead)==0 ){
    doltliteFreeCatalog(aLocal, nLocal);
    doltliteFinishAutocommitWrite(db);
    sqlite3_result_text(context, "Already up to date", -1, SQLITE_STATIC);
    return SQLITE_OK;
  }

  if( fastForwardOnly && prollyHashCompare(&ancestorHash, &ourHead)!=0 ){
    doltliteFreeCatalog(aLocal, nLocal);
    return mergeRefAbortAfterWriteTxn(db, context,
        "fatal: Not possible to fast-forward, aborting", SQLITE_ERROR);
  }

  if( prollyHashCompare(&ancestorHash, &ourHead)==0 && !noFastForward ){
    rc = mergeFastForward(db, context, cs, &ourHead, &theirHead,
        &ignoredCatHash, &localCatHash, aLocal, nLocal, squash);
    doltliteFreeCatalog(aLocal, nLocal);
    return rc;
  }

  rc = mergeRefLoadCatalogs(db, &ourHead, &theirHead, &ancestorHash,
                            &ourCommit, &theirCommit,
                            &ourCatHash, &theirCatHash, &ancCatHash, &zFail);
  if( rc!=SQLITE_OK ) goto merge_fail;

  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ) goto merge_fail;
  bHaveSaved = 1;

  if( nBases>1 ){
    DoltliteCommit virtualBase;
    memset(&virtualBase, 0, sizeof(virtualBase));
    bRestoreOnFail = 1;
    rc = mergeRefVirtualBase(db, &ourHead, &theirHead, 0,
                            &ancestorHash, &vb.pCheck, &zOwnedErr);
    if( rc==SQLITE_OK ) rc = doltliteLoadCommit(db, &ancestorHash, &virtualBase);
    if( rc==SQLITE_OK ) ancCatHash = virtualBase.catalogHash;
    doltliteCommitClear(&virtualBase);
    if( rc!=SQLITE_OK ) goto merge_fail;
    bRestoreOnFail = 0;
  }

  /* A squash commit stores only the merged catalog. That catalog is HEAD
  ** when the two branches already have the same tree, and when their tree
  ** is still the merge base. Refuse before sealing the caller's BEGIN. */
  if( squash && !noCommit
   && (prollyHashCompare(&ourCatHash, &theirCatHash)==0
    || prollyHashCompare(&theirCatHash, &ancCatHash)==0) ){
    zFail = "nothing to commit";
    rc = SQLITE_ERROR;
    goto merge_fail;
  }

  pPrevVb = doltliteSetVirtualBaseMerge(db, &vb);
  rc = doltliteMergeCatalogs(db, &ancCatHash, &ourCatHash, &theirCatHash,
                              &mergedCatHash, &nMergeConflicts, &zOwnedErr,
                              &aSchemaActions, &nSchemaActions, 0, 1,
                              &azReindex, &nReindex,
                              &azRebuildVtabs, &nRebuildVtabs);
  doltliteSetVirtualBaseMerge(db, pPrevVb);
  doltliteVirtualBaseCellsFree(vb.pCheck);
  vb.pCheck = 0;
  if( rc!=SQLITE_OK && vb.bRefuse ){
    sqlite3_free(zOwnedErr);
    zOwnedErr = sqlite3_mprintf(
        "cannot merge: common ancestors conflict while building virtual merge base");
    if( !zOwnedErr ) rc = SQLITE_NOMEM;
  }
  if( rc!=SQLITE_OK ){
    if( !zOwnedErr ) zFail = "merge failed";
    goto merge_fail;
  }
  sqlite3_free(zOwnedErr);
  zOwnedErr = 0;

  if( nMergeConflicts>0 ){
    ProllyHash conflictsHash;
    bRestoreOnFail = 1;
    if( squash ){
      rc = doltliteSessionHasSchemaConflicts(db, &isMerging);
      if( rc!=SQLITE_OK ) goto merge_fail;
    }
    rc = doltliteGetSessionConflictsCatalog(db, &conflictsHash);
    if( rc!=SQLITE_OK ) goto merge_fail;
    rc = doltliteSetSessionMergeState(db, isMerging, &theirHead, &conflictsHash);
    if( rc==SQLITE_OK ) rc = doltliteSetSessionConflictsSourceCommit(db, &theirHead);
    /* Spec cache only sharpens dolt_merge_status.source; ignore failure. */
    (void)doltliteSetSessionMergeSourceSpec(db, zBranch, &theirHead);
    if( rc!=SQLITE_OK ) goto merge_fail;
  }

  rc = doltliteRefreshAndConfirmHead(db, cs, &ourHead);
  if( rc==SQLITE_BUSY ){
    bPeerBusy = 1;
    goto merge_fail;
  }
  if( rc!=SQLITE_OK ) goto merge_fail;
  chunkStoreUnlock(cs);

  doltliteCommitClear(&ourCommit);
  doltliteCommitClear(&theirCommit);
  rc = mergeOverlayWorking(db, &mergedCatHash, &ignoredCatHash, &localCatHash,
                           aLocal, nLocal, 1, &workingCatHash, &zOwnedErr);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }

  rc = mergeRefInstallMergedCatalog(db, &ancCatHash, &theirCatHash,
                                    &mergedCatHash, &ignoredCatHash,
                                    &workingCatHash, aLocal, nLocal, nMergeConflicts,
                                    &aSchemaActions, &nSchemaActions,
                                    &azReindex, &nReindex,
                                    &azRebuildVtabs, &nRebuildVtabs, &zOwnedErr);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }

  rc = doltliteDetectConstraintViolationsInTxn(
      db, &ancCatHash, &nViolations, &zOwnedErr);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }
  if( nViolations > 0 ){
    ProllyHash cvConflictsHash;
    rc = doltliteGetSessionConflictsCatalog(db, &cvConflictsHash);
    if( rc!=SQLITE_OK ){
      bRestoreOnFail = 1;
      goto merge_fail;
    }
    if( doltliteSetSessionMergeState(db, isMerging, &theirHead,
                                    &cvConflictsHash)==SQLITE_OK ){
      (void)doltliteSetSessionMergeSourceSpec(db, zBranch, &theirHead);
    }
    if( nMergeConflicts>0 ){
      (void)doltliteCmdFinishWithConflictsAndConstraintViolations(
          db, context, &savedState, nMergeConflicts, "Merge", 0, 0);
    }else{
      (void)doltliteCmdFinishWithConstraintViolations(
          db, context, &savedState, "Merge", 0,
          "Merge aborted: would have introduced constraint violations. "
          "The merge and the would-be violations have been rolled back "
          "with the enclosing savepoint, so dolt_constraint_violations "
          "is empty. To inspect the violations, re-run the merge inside "
          "a plain BEGIN/COMMIT transaction (no SAVEPOINT) so the "
          "violations are preserved instead of rolled back.");
    }
    bHaveSaved = 0;
    doltliteFreeCatalog(aLocal, nLocal);
    return SQLITE_ERROR;
  }

  if( nMergeConflicts > 0 ){
    (void)doltliteCmdFinishWithConflicts(
        db, context, &savedState, nMergeConflicts, "Merge", 0);
    bHaveSaved = 0;
    doltliteFreeCatalog(aLocal, nLocal);
    return SQLITE_ERROR;
  }

  rc = doltliteSetSessionStaged(db, &mergedCatHash);
  if( rc!=SQLITE_OK ){
    bRestoreOnFail = 1;
    goto merge_fail;
  }
  doltliteFreeCatalog(aLocal, nLocal);
  aLocal = 0;
  nLocal = 0;
  if( noCommit ){
    return mergeRefLeaveUncommitted(
        db, context, &savedState, &ourHead, &theirHead, &workingCatHash,
        &cleanWorkingSet, zBranch, !squash);
  }
  return mergeRefCreateMergeCommit(
      db, context, &savedState, &ourHead, &theirHead, &mergedCatHash,
      &workingCatHash, &cleanWorkingSet,
      zBranch, zMessage, zAuthorName, zAuthorEmail, squash ? 0 : 1);

merge_fail:
  doltliteVirtualBaseCellsFree(vb.pCheck);
  doltliteFreeCatalog(aLocal, nLocal);
  freeSchemaMergeActions(aSchemaActions, nSchemaActions);
  doltliteFreeStringArray(azReindex, nReindex);
  doltliteFreeStringArray(azRebuildVtabs, nRebuildVtabs);
  doltliteCommitClear(&ourCommit);
  doltliteCommitClear(&theirCommit);
  if( bHaveSaved ){
    if( bRestoreOnFail ){
      int restoreRc = doltliteRestoreTxnState(db, &savedState);
      doltliteTxnStateClear(&savedState);
      if( restoreRc!=SQLITE_OK ) rc = restoreRc;
    }else{
      doltliteTxnStateClear(&savedState);
    }
  }
  if( bPeerBusy ){
    doltliteCmdResultBranchBusyOrGone(context, db, "merge");
  }else if( zOwnedErr ){
    doltliteVcResultErrorCode(context, db, zOwnedErr, rc);
  }else if( zFail ){
    doltliteVcResultErrorCode(context, db, zFail, rc);
  }else{
    sqlite3_result_error_code(context, rc);
  }
  sqlite3_free(zOwnedErr);
  return SQLITE_ERROR;
}

static void doltliteMergeFunc(
  sqlite3_context *context, int argc, sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  const char *zBranch = 0, *zMessage = 0, *zAuthor = 0, *zErr = 0;
  char *zAuthorName = 0, *zAuthorEmail = 0;
  DoltliteCmdArgs args;
  int isAbort = 0, noFastForward = 0, fastForwardOnly = 0, noCommit = 0;
  int commit = 0, noEdit = 0, skipVerification = 0, squash = 0, rc;
  DoltliteCmdOption aOption[] = {
    { "abort", 0, DOLTLITE_CMD_OPTION_FLAG, &isAbort, 0 },
    { "no-ff", 0, DOLTLITE_CMD_OPTION_FLAG, &noFastForward, 0 },
    { "ff-only", 0, DOLTLITE_CMD_OPTION_FLAG, &fastForwardOnly, 0 },
    { "no-commit", 0, DOLTLITE_CMD_OPTION_FLAG, &noCommit, 0 },
    { "commit", 0, DOLTLITE_CMD_OPTION_FLAG, &commit, 0 },
    { "no-edit", 0, DOLTLITE_CMD_OPTION_FLAG, &noEdit, 0 },
    { "squash", 0, DOLTLITE_CMD_OPTION_FLAG, &squash, 0 },
    { "skip-verification", 0, DOLTLITE_CMD_OPTION_FLAG, &skipVerification, 0 },
    { "message", 'm', DOLTLITE_CMD_OPTION_VALUE, 0, &zMessage },
    { "author", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &zAuthor }
  };
  u8 isMerging = 0;

  if( doltliteCmdRejectInWriteStatement(context, "merge") ) return;
  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  if( !doltliteGetChunkStore(db) ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return;
  }
  if( argc<1 ){
    sqlite3_result_error(context, "usage: dolt_merge('branch')", -1);
    return;
  }

  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) return;
  if( args.nPositional>1 ){
    zErr = "too many positional arguments to dolt_merge";
    goto merge_func_done;
  }
  if( args.nPositional==1 ) zBranch = args.azPositional[0];

  if( isAbort ){
    ProllyHash mergeHead;
    if( zBranch || zMessage || zAuthor || noFastForward || fastForwardOnly
     || noCommit || commit || noEdit || squash || skipVerification ){
      zErr = "--abort does not take other arguments";
      goto merge_func_done;
    }
    doltliteGetSessionMergeState(db, &isMerging, &mergeHead, 0);
    if( !isMerging && (prollyHashIsEmpty(&mergeHead)
     || (!doltliteSessionHasUnresolvedConflicts(db)
      && !doltliteSessionHasConstraintViolations(db))) ){
      zErr = "no merge in progress";
      goto merge_func_done;
    }
    rc = mergeAbortInPlace(db);
    if( rc==SQLITE_BUSY ){
      doltliteCmdResultBranchBusyOrGone(context, db, "merge");
    }else if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
    }else{
      sqlite3_result_int(context, 0);
    }
    goto merge_func_done;
  }

  if( commit && noCommit ){
    zErr = "cannot define both 'commit' and 'no-commit' flags at the same time";
  }else if( squash && noFastForward ){
    zErr = "flags '--squash' and '--no-ff' cannot be used together";
  }else if( fastForwardOnly && (noFastForward || squash) ){
    zErr = "--ff-only and --no-ff or --squash cannot be used together";
  }
  if( zErr ) goto merge_func_done;

  if( zAuthor
   && doltliteCmdParseAuthor(context, zAuthor, &zAuthorName, &zAuthorEmail)
      !=SQLITE_OK ){
    goto merge_func_done;
  }
  (void)doltliteMergeRef(db, context, zBranch, zMessage, zAuthorName,
                         zAuthorEmail, noFastForward, fastForwardOnly,
                         noCommit, squash);
  sqlite3_free(zAuthorName);
  sqlite3_free(zAuthorEmail);

merge_func_done:
  if( zErr ) sqlite3_result_error(context, zErr, -1);
  doltliteCmdArgsClear(&args);
}


int doltliteMergeCmdRegister(sqlite3 *db){
  return doltliteCreateCommandFunc(db, "dolt_merge", -1,
                                 doltliteMergeFunc);
}

#endif
