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
#include "doltlite_constraint_violations.h"

#include <string.h>
#include <ctype.h>
#include <time.h>

static int resetPathMatchesName(const struct TableEntry *pEntry, const char *zName){
  return pEntry->zName && sqlite3_stricmp(pEntry->zName, zName)==0;
}

static int resetFindTableIndex(struct TableEntry *aTables, int nTables,
                               const char *zTable){
  int i;
  for(i=0; i<nTables; i++){
    if( resetPathMatchesName(&aTables[i], zTable) ) return i;
  }
  return -1;
}

static int resetSchemaIsVtab(const SchemaEntry *p){
  return p && p->zType && strcmp(p->zType, "table")==0
      && doltliteCheckoutSqlIsVtab(p->zSql);
}

static SchemaEntry *resetFindVtabSchema(
  SchemaEntry *aSchema,
  int nSchema,
  const char *zName
){
  SchemaEntry *p = findSchemaEntry(aSchema, nSchema, zName);
  return resetSchemaIsVtab(p) ? p : 0;
}

static int resetCatalogHasVtab(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pHash,
  const char *zName,
  int *pFound
){
  SchemaEntry *aSchema = 0;
  int nSchema = 0;
  int rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pHash,
                                 &aSchema, &nSchema);
  if( rc==SQLITE_OK ){
    *pFound = resetFindVtabSchema(aSchema, nSchema, zName)!=0;
    freeSchemaEntries(aSchema, nSchema);
  }
  return rc;
}

/* True when zName is a table in live schema, staged, or HEAD. A table
** beats a same-named ref: dolt_reset('x') must not rewind HEAD. */
static int resetNameIsTablePath(
  sqlite3_context *context,
  sqlite3 *db,
  ChunkStore *cs,
  const char *zName,
  int *pFound
){
  struct TableEntry *aCat = 0;
  Table *pLive;
  ProllyHash hash;
  Pgno iLive = 0;
  int nCat = 0;
  int rc;

  *pFound = 0;
  if( !DbHasProperty(db, 0, DB_SchemaLoaded) ){
    rc = doltlitePrimeSchemaCache(db);
    if( rc!=SQLITE_OK ){
      if( doltliteCmdSourceResultError(context, cs, &rc) ) return rc;
      sqlite3_result_error_code(context, rc);
      return rc;
    }
  }
  pLive = sqlite3FindTable(db, zName, "main");
  if( sqlite3_stricmp(zName, "dolt_database")==0
   || (pLive && IsVirtual(pLive))
   || doltliteResolveTableName(db, zName, &iLive)==SQLITE_OK ){
    *pFound = 1;
    return SQLITE_OK;
  }
  doltliteGetSessionStaged(db, &hash);
  if( !prollyHashIsEmpty(&hash) ){
    rc = doltliteLoadCatalog(db, &hash, &aCat, &nCat, 0);
    if( rc!=SQLITE_OK ){
      if( doltliteCmdSourceResultError(context, cs, &rc) ) return rc;
    }else{
      *pFound = resetFindTableIndex(aCat, nCat, zName)>=0;
      doltliteFreeCatalog(aCat, nCat);
      if( *pFound ) return SQLITE_OK;
      aCat = 0;
      nCat = 0;
      rc = resetCatalogHasVtab(db, cs, &hash, zName, pFound);
      if( rc!=SQLITE_OK ){
        if( doltliteCmdSourceResultError(context, cs, &rc) ) return rc;
      }else if( *pFound ){
        return SQLITE_OK;
      }
    }
  }
  rc = doltliteGetHeadCatalogHash(db, &hash);
  if( rc!=SQLITE_OK ){
    if( doltliteCmdSourceResultError(context, cs, &rc) ) return rc;
    return SQLITE_OK;
  }
  if( !prollyHashIsEmpty(&hash) ){
    rc = doltliteLoadCatalog(db, &hash, &aCat, &nCat, 0);
    if( rc!=SQLITE_OK ){
      if( doltliteCmdSourceResultError(context, cs, &rc) ) return rc;
    }else{
      *pFound = resetFindTableIndex(aCat, nCat, zName)>=0;
      doltliteFreeCatalog(aCat, nCat);
      if( !*pFound ){
        rc = resetCatalogHasVtab(db, cs, &hash, zName, pFound);
        if( rc!=SQLITE_OK ){
          if( doltliteCmdSourceResultError(context, cs, &rc) ) return rc;
        }
      }
    }
  }
  return SQLITE_OK;
}

static int resetSchemaInPath(const SchemaEntry *p, const char *zName){
  if( !p->zType ) return 0;
  if( !zName ){
    return strcmp(p->zType, "view")==0 || strcmp(p->zType, "trigger")==0;
  }
  return (strcmp(p->zType, "table")==0 || strcmp(p->zType, "index")==0)
      && p->zTblName && strcmp(p->zTblName, zName)==0;
}

static int resetPathUnchanged(
  struct TableEntry *aHead, int nHead,
  SchemaEntry *aHeadSchema, int nHeadSchema, const char *zHead,
  struct TableEntry *aStaged, int nStaged,
  SchemaEntry *aStagedSchema, int nStagedSchema, const char *zStaged
){
  int i, j, nH = 0, nS = 0;
  for(i=0; i<nStagedSchema; i++){
    if( resetSchemaInPath(&aStagedSchema[i], zStaged) ) nS++;
  }
  for(i=0; i<nHeadSchema; i++){
    SchemaEntry *h = &aHeadSchema[i];
    if( !resetSchemaInPath(h, zHead) ) continue;
    nH++;
    for(j=0; j<nStagedSchema; j++){
      SchemaEntry *s = &aStagedSchema[j];
      struct TableEntry *hEntry, *sEntry;
      if( !resetSchemaInPath(s, zStaged) || !h->zName || !s->zName
       || strcmp(h->zName, s->zName)!=0 || strcmp(h->zType, s->zType)!=0 ){
        continue;
      }
      if( (h->zSql==0)!=(s->zSql==0)
       || (h->zSql && strcmp(h->zSql, s->zSql)!=0) ) return 0;
      hEntry = h->iRootpage>1
             ? doltliteFindTableByNumber(aHead, nHead, h->iRootpage) : 0;
      sEntry = s->iRootpage>1
             ? doltliteFindTableByNumber(aStaged, nStaged, s->iRootpage) : 0;
      if( (hEntry==0)!=(sEntry==0) ) return 0;
      if( hEntry && (hEntry->flags!=sEntry->flags
                 || prollyHashCompare(&hEntry->root, &sEntry->root)!=0) ){
        return 0;
      }
      break;
    }
    if( j==nStagedSchema ) return 0;
  }
  return nH==nS;
}

static int resetAppendNameUnique(
  char ***paz,
  int *pn,
  const char *zName,
  int bCaseSensitive
){
  char **azNew;
  char *zDup;
  int i;
  if( !zName ) return SQLITE_OK;
  for(i=0; i<*pn; i++){
    int match = bCaseSensitive ? strcmp((*paz)[i], zName)==0
                               : sqlite3_stricmp((*paz)[i], zName)==0;
    if( match ) return SQLITE_OK;
  }
  azNew = sqlite3_realloc64(*paz, (sqlite3_uint64)(*pn + 1) * sizeof(char*));
  if( !azNew ) return SQLITE_NOMEM;
  *paz = azNew;
  zDup = sqlite3_mprintf("%s", zName);
  if( !zDup ) return SQLITE_NOMEM;
  (*paz)[(*pn)++] = zDup;
  return SQLITE_OK;
}

static int resetCollectVtabShadows(
  sqlite3 *db,
  Table *pLiveVtab,
  int bUseLiveMatch,
  const SchemaEntry *pVtab,
  SchemaEntry *aSchema,
  int nSchema,
  struct TableEntry *aCatalog,
  int nCatalog,
  char ***pazShadows,
  int *pnShadows
){
  int i;
  if( !pVtab || !pVtab->zName || !aSchema ) return SQLITE_OK;
  for(i=0; i<nSchema; i++){
    const char *zName = aSchema[i].zName;
    int isShadow;
    if( !aSchema[i].zType || strcmp(aSchema[i].zType, "table")!=0
     || aSchema[i].iRootpage<=1 || !zName ){
      continue;
    }
    if( resetFindTableIndex(aCatalog, nCatalog, zName)<0 ) continue;
    if( bUseLiveMatch && pLiveVtab ){
      isShadow = sqlite3IsShadowTableOf(db, pLiveVtab, zName);
    }else{
      isShadow = doltliteVtabShadowNameMatch(db, pVtab, zName);
    }
    if( isShadow ){
      int rc = resetAppendNameUnique(pazShadows, pnShadows, zName, 0);
      if( rc!=SQLITE_OK ) return rc;
    }
  }
  return SQLITE_OK;
}

static int resetOneTableEntry(
  sqlite3 *db,
  struct TableEntry *aHead, int nHead,
  SchemaEntry *aHeadSchema, int nHeadSchema,
  struct TableEntry **paStaged, int *pnStaged,
  SchemaEntry *aStagedSchema, int nStagedSchema,
  Pgno *piNextFree,
  char ***pazReset, int *pnReset,
  const char *zTable,
  int *pbChanged
){
  int iH = resetFindTableIndex(aHead, nHead, zTable);
  int iS = resetFindTableIndex(*paStaged, *pnStaged, zTable);
  const char *zHeadTable = iH>=0 ? aHead[iH].zName : 0;
  const char *zStagedTable = iS>=0 ? (*paStaged)[iS].zName : 0;
  char *zDup;
  int rc;

  if( iH<0 && iS<0 ) return SQLITE_NOTFOUND;
  if( iH>=0 && iS>=0
   && resetPathUnchanged(aHead, nHead, aHeadSchema, nHeadSchema, zHeadTable,
                         *paStaged, *pnStaged, aStagedSchema, nStagedSchema,
                         zStagedTable) ){
    return SQLITE_OK;
  }
  if( iH<0 ){
    /* Staged-only: new table, or new name of a staged rename. Dolt keeps
    ** a staged rename fully staged when its new name is reset; a new table
    ** leaves with its index entries. */
    struct TableEntry *pMate = 0;
    rc = doltliteCatalogRenameMate(db, aHead, nHead, aHead, nHead,
                                   *paStaged, *pnStaged,
                                   &(*paStaged)[iS], 0, &pMate);
    if( rc!=SQLITE_OK ) return rc;
    if( pMate ) return SQLITE_OK;
    rc = resetAppendNameUnique(pazReset, pnReset, zStagedTable, 1);
    if( rc!=SQLITE_OK ) return rc;
    addRemoveIndexEntriesOfTable(*paStaged, pnStaged,
                                 aStagedSchema, nStagedSchema, zStagedTable);
    iS = resetFindTableIndex(*paStaged, *pnStaged, zStagedTable);
    sqlite3_free((*paStaged)[iS].zName);
    if( iS+1<*pnStaged ){
      memmove(&(*paStaged)[iS], &(*paStaged)[iS+1],
              (*pnStaged-iS-1)*(int)sizeof(struct TableEntry));
    }
    (*pnStaged)--;
  }else if( iS<0 ){
    /* HEAD-only: staged drop, or old name of a staged rename. Reset a
    ** rename as one object: retire the staged new-name entry and indexes. */
    struct TableEntry *pMate = 0;
    struct TableEntry *aNew;
    rc = resetAppendNameUnique(pazReset, pnReset, zHeadTable, 1);
    if( rc!=SQLITE_OK ) return rc;
    rc = doltliteCatalogRenameMate(db, aHead, nHead, aHead, nHead,
                                   *paStaged, *pnStaged,
                                   &aHead[iH], 1, &pMate);
    if( rc!=SQLITE_OK ) return rc;
    if( pMate ){
      char *zMateName = sqlite3_mprintf("%s", pMate->zName);
      int iM;
      if( !zMateName ) return SQLITE_NOMEM;
      rc = resetAppendNameUnique(pazReset, pnReset, zMateName, 1);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zMateName);
        return rc;
      }
      addRemoveIndexEntriesOfTable(*paStaged, pnStaged,
                                   aStagedSchema, nStagedSchema, zMateName);
      iM = resetFindTableIndex(*paStaged, *pnStaged, zMateName);
      sqlite3_free(zMateName);
      if( iM>=0 ){
        sqlite3_free((*paStaged)[iM].zName);
        if( iM+1<*pnStaged ){
          memmove(&(*paStaged)[iM], &(*paStaged)[iM+1],
                  (*pnStaged-iM-1)*(int)sizeof(struct TableEntry));
        }
        (*pnStaged)--;
      }
    }
    /* Restoring a staged-dropped table: HEAD numbering/schema do not
    ** match staged, so give it a fresh number and take the HEAD row. */
    aNew = sqlite3_realloc(*paStaged,
        (*pnStaged+1)*(int)sizeof(struct TableEntry));
    if( !aNew ) return SQLITE_NOMEM;
    *paStaged = aNew;
    addRemoveIndexEntriesOfTable(*paStaged, pnStaged,
                                 aStagedSchema, nStagedSchema, zHeadTable);
    zDup = aHead[iH].zName ? sqlite3_mprintf("%s", aHead[iH].zName) : 0;
    if( aHead[iH].zName && !zDup ) return SQLITE_NOMEM;
    (*paStaged)[*pnStaged] = aHead[iH];
    (*paStaged)[*pnStaged].zName = zDup;
    (*paStaged)[*pnStaged].iTable = (*piNextFree)++;
    (*pnStaged)++;
    rc = addAppendIndexEntriesOfTable(0, paStaged, pnStaged,
                                      aHead, nHead,
                                      aHeadSchema, nHeadSchema,
                                      zHeadTable);
    if( rc!=SQLITE_OK ) return rc;
  }else{
    /* Take HEAD content under the STAGED number so it still pairs with
    ** the staged schema row. Replace staged index entries with HEAD's. */
    Pgno iKeep;
    rc = resetAppendNameUnique(pazReset, pnReset, zHeadTable, 1);
    if( rc==SQLITE_OK && strcmp(zHeadTable, zStagedTable)!=0 ){
      rc = resetAppendNameUnique(pazReset, pnReset, zStagedTable, 1);
    }
    if( rc!=SQLITE_OK ) return rc;
    addRemoveIndexEntriesOfTable(*paStaged, pnStaged,
                                 aStagedSchema, nStagedSchema,
                                 zStagedTable);
    iS = resetFindTableIndex(*paStaged, *pnStaged, zStagedTable);
    iKeep = (*paStaged)[iS].iTable;
    zDup = aHead[iH].zName ? sqlite3_mprintf("%s", aHead[iH].zName) : 0;
    if( aHead[iH].zName && !zDup ) return SQLITE_NOMEM;
    sqlite3_free((*paStaged)[iS].zName);
    (*paStaged)[iS] = aHead[iH];
    (*paStaged)[iS].zName = zDup;
    (*paStaged)[iS].iTable = iKeep;
    rc = addAppendIndexEntriesOfTable(0, paStaged, pnStaged,
                                      aHead, nHead,
                                      aHeadSchema, nHeadSchema,
                                      zHeadTable);
    if( rc!=SQLITE_OK ) return rc;
  }
  *pbChanged = 1;
  return SQLITE_OK;
}

static int resetStageNamedPaths(
  sqlite3 *db,
  ChunkStore *cs,
  const char **azPaths,
  int nPaths,
  int *pbChanged,
  char **pzErr
){
  struct TableEntry *aHead = 0, *aStaged = 0;
  SchemaEntry *aHeadSchema = 0;
  SchemaEntry *aStagedSchema = 0;
  int nHead = 0, nStaged = 0, nHeadSchema = 0, nStagedSchema = 0;
  ProllyHash headCatHash, stagedHash;
  Pgno iNextFree = 2;
  char **azReset = 0;
  int nReset = 0;
  /* Views and triggers are master rows with no catalog entry; naming the one
  ** name dolt_status reports them under unstages that whole set. */
  int resetSchemas = 0;
  int resetDatabase = 0;
  int p, k;
  int rc;

  *pbChanged = 0;

  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc!=SQLITE_OK ) return rc;
  if( !prollyHashIsEmpty(&headCatHash) ){
    rc = doltliteLoadCatalog(db, &headCatHash, &aHead, &nHead, 0);
    if( rc!=SQLITE_OK ) return rc;
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &headCatHash,
                               &aHeadSchema, &nHeadSchema);
    if( rc!=SQLITE_OK ){
      doltliteFreeCatalog(aHead, nHead);
      return rc;
    }
  }

  doltliteGetSessionStaged(db, &stagedHash);
  /* An empty staged hash means the index is HEAD, not a catalog with no
  ** tables. A branch that has never been written stores that empty hash;
  ** reading it as empty treats every committed table as a staged drop. */
  if( prollyHashIsEmpty(&stagedHash) ) stagedHash = headCatHash;
  if( !prollyHashIsEmpty(&stagedHash) ){
    rc = doltliteLoadCatalog(db, &stagedHash, &aStaged, &nStaged, 0);
    if( rc!=SQLITE_OK ) goto done;
    /* Staged index entries are unnamed; resolve parents through staged schema. */
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &stagedHash,
                               &aStagedSchema, &nStagedSchema);
    if( rc!=SQLITE_OK ) goto done;
  }

  for(k=0; k<nStaged; k++){
    if( aStaged[k].iTable >= iNextFree ) iNextFree = aStaged[k].iTable + 1;
  }

  for(p=0; p<nPaths; p++){
    const char *zPath = azPaths[p];
    int bSchemas = sqlite3_stricmp(zPath, "dolt_schemas")==0
                && !sqlite3FindTable(db, zPath, "main");
    SchemaEntry *pHeadVtab;
    SchemaEntry *pStagedVtab;
    if( sqlite3_stricmp(zPath, "dolt_database")==0 ){
      u32 headVersion, headId, stagedVersion, stagedId;
      rc = doltliteCatalogReadMeta(db, &headCatHash, &headVersion, &headId);
      if( rc==SQLITE_OK ){
        rc = doltliteCatalogReadMeta(db, &stagedHash, &stagedVersion, &stagedId);
      }
      if( rc!=SQLITE_OK ) goto done;
      resetDatabase = 1;
      if( headVersion!=stagedVersion || headId!=stagedId ) *pbChanged = 1;
      continue;
    }
    if( bSchemas ){
      if( resetPathUnchanged(aHead, nHead, aHeadSchema, nHeadSchema, 0,
                            aStaged, nStaged, aStagedSchema, nStagedSchema, 0) ){
        continue;
      }
      resetSchemas = 1;
      *pbChanged = 1;
      continue;
    }
    pHeadVtab = resetFindVtabSchema(aHeadSchema, nHeadSchema, zPath);
    pStagedVtab = resetFindVtabSchema(aStagedSchema, nStagedSchema, zPath);
    if( pHeadVtab || pStagedVtab ){
      Table *pLiveTab = sqlite3FindTable(db, zPath, "main");
      Table *pLiveVtab = (pLiveTab && IsVirtual(pLiveTab)) ? pLiveTab : 0;
      int vtabSqlDiffers = (pHeadVtab==0)!=(pStagedVtab==0)
          || (pHeadVtab && pStagedVtab
              && ((pHeadVtab->zSql==0)!=(pStagedVtab->zSql==0)
               || (pHeadVtab->zSql
                   && strcmp(pHeadVtab->zSql, pStagedVtab->zSql)!=0)
               || strcmp(pHeadVtab->zName, pStagedVtab->zName)!=0));
      int bUseLiveMatch = pLiveVtab!=0 && !vtabSqlDiffers;
      char **azShadows = 0;
      int nShadows = 0;
      int s;
      if( pHeadVtab ){
        rc = resetCollectVtabShadows(db, pLiveVtab, bUseLiveMatch,
                                     pHeadVtab,
                                     aHeadSchema, nHeadSchema, aHead, nHead,
                                     &azShadows, &nShadows);
      }
      if( rc==SQLITE_OK && pStagedVtab ){
        rc = resetCollectVtabShadows(db, pLiveVtab, bUseLiveMatch,
                                     pStagedVtab,
                                     aStagedSchema, nStagedSchema,
                                     aStaged, nStaged,
                                     &azShadows, &nShadows);
      }
      for(s=0; rc==SQLITE_OK && s<nShadows; s++){
        rc = resetOneTableEntry(db, aHead, nHead, aHeadSchema, nHeadSchema,
                                &aStaged, &nStaged,
                                aStagedSchema, nStagedSchema,
                                &iNextFree, &azReset, &nReset,
                                azShadows[s], pbChanged);
      }
      doltliteFreeNameList(azShadows, nShadows);
      if( rc!=SQLITE_OK ) goto done;
      if( resetFindTableIndex(aHead, nHead, zPath)>=0
       || resetFindTableIndex(aStaged, nStaged, zPath)>=0 ){
        rc = resetOneTableEntry(db, aHead, nHead, aHeadSchema, nHeadSchema,
                                &aStaged, &nStaged,
                                aStagedSchema, nStagedSchema,
                                &iNextFree, &azReset, &nReset,
                                zPath, pbChanged);
        if( rc!=SQLITE_OK ) goto done;
      }
      if( vtabSqlDiffers ){
        if( pHeadVtab ){
          rc = resetAppendNameUnique(&azReset, &nReset, pHeadVtab->zName, 1);
          if( rc!=SQLITE_OK ) goto done;
        }
        if( pStagedVtab ){
          rc = resetAppendNameUnique(&azReset, &nReset, pStagedVtab->zName, 1);
          if( rc!=SQLITE_OK ) goto done;
        }
        *pbChanged = 1;
      }
      continue;
    }
    rc = resetOneTableEntry(db, aHead, nHead, aHeadSchema, nHeadSchema,
                            &aStaged, &nStaged,
                            aStagedSchema, nStagedSchema,
                            &iNextFree, &azReset, &nReset,
                            zPath, pbChanged);
    if( rc!=SQLITE_OK ) goto done;
  }

  if( !*pbChanged ) goto done;

  /* The entries above now carry HEAD content, but the staged master still
  ** spells the staged definition of each reset table: its CREATE TABLE text
  ** and its index rows. Compose the master the way a named add does, with
  ** the reset tables' rows from HEAD and every other row, views and triggers
  ** included, left as staged. */
  if( rc==SQLITE_OK && (nReset>0 || resetSchemas) ){
    struct TableEntry *pHeadMaster = doltliteFindTableByNumber(aHead, nHead, 1);
    struct TableEntry *pStagedMaster =
        doltliteFindTableByNumber(aStaged, nStaged, 1);
    if( pStagedMaster ){
      ProllyHash emptyMaster;
      ProllyHash composedRoot;
      memset(&emptyMaster, 0, sizeof(emptyMaster));
      rc = doltliteBuildNamedStageMasterRoot(db,
              pHeadMaster ? &pHeadMaster->root : &emptyMaster,
              pHeadMaster ? pHeadMaster->flags : pStagedMaster->flags,
              &pStagedMaster->root, pStagedMaster->flags,
              (const char**)azReset, nReset, aStaged, nStaged, resetSchemas,
              &composedRoot, pzErr);
      if( rc!=SQLITE_OK ) goto done;
      pStagedMaster->root = composedRoot;
    }
  }

  {
    u8 *buf = 0;
    int nBuf = 0;
    ProllyHash newStagedHash;
    rc = doltliteSerializeCatalogEntriesFromCatalog(
        db, aStaged, nStaged,
        resetDatabase ? &headCatHash : &stagedHash, &buf, &nBuf);
    if( rc==SQLITE_OK ){
      rc = chunkStorePut(cs, buf, nBuf, &newStagedHash);
    }
    sqlite3_free(buf);
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionStaged(db, &newStagedHash);
    }
  }

done:
  doltliteFreeNameList(azReset, nReset);
  doltliteFreeCatalog(aHead, nHead);
  doltliteFreeCatalog(aStaged, nStaged);
  if( aHeadSchema ){
    for(k=0; k<nHeadSchema; k++) clearSchemaEntry(&aHeadSchema[k]);
    sqlite3_free(aHeadSchema);
  }
  if( aStagedSchema ){
    for(k=0; k<nStagedSchema; k++) clearSchemaEntry(&aStagedSchema[k]);
    sqlite3_free(aStagedSchema);
  }
  return rc;
}

static Table *resetFindLiveShadowParent(sqlite3 *db, const char *zName){
  HashElem *k;
  if( !db || db->nDb<=0 || !db->aDb[0].pSchema || !zName ) return 0;
  for(k=sqliteHashFirst(&db->aDb[0].pSchema->tblHash); k; k=sqliteHashNext(k)){
    Table *pTab = sqliteHashData(k);
    if( pTab && IsVirtual(pTab) && sqlite3IsShadowTableOf(db, pTab, zName) ){
      return pTab;
    }
  }
  return 0;
}

static int resetIsRenamedTarget(
  char **azRenamed,
  int nRenamed,
  const char *zName
){
  int k;
  int nName = sqlite3Strlen30(zName);
  for(k=0; k<nRenamed; k++){
    int nPair = sqlite3Strlen30(azRenamed[k]);
    if( nPair>=nName+4 && strcmp(&azRenamed[k][nPair-nName], zName)==0
     && memcmp(&azRenamed[k][nPair-nName-4], " -> ", 4)==0 ){
      return 1;
    }
  }
  return 0;
}

static int resetNameInList(char **az, int n, const char *zName){
  int i;
  for(i=0; i<n; i++){
    if( az[i] && sqlite3_stricmp(az[i], zName)==0 ) return 1;
  }
  return 0;
}

static int resetTriggerIsInsteadOf(const char *zSql){
  const char *p = zSql;
  int tt = 0;
  int n;
  if( !zSql ) return 0;
  n = doltliteAdvanceSqlToken(&p, 0, &tt);
  if( tt!=TK_CREATE ) return 0;
  n = doltliteAdvanceSqlToken(&p, n, &tt);
  if( tt==TK_TEMP ) n = doltliteAdvanceSqlToken(&p, n, &tt);
  if( tt!=TK_TRIGGER ) return 0;
  n = doltliteAdvanceSqlToken(&p, n, &tt);
  if( tt==TK_IF ){
    n = doltliteAdvanceSqlToken(&p, n, &tt);
    if( tt!=TK_NOT ) return 0;
    n = doltliteAdvanceSqlToken(&p, n, &tt);
    if( tt!=TK_EXISTS ) return 0;
    n = doltliteAdvanceSqlToken(&p, n, &tt);
  }
  if( n<=0 ) return 0;
  n = doltliteAdvanceSqlToken(&p, n, &tt);
  if( tt==TK_DOT ){
    n = doltliteAdvanceSqlToken(&p, n, &tt);
    if( n<=0 ) return 0;
    n = doltliteAdvanceSqlToken(&p, n, &tt);
  }
  return n>0 && tt==TK_INSTEAD;
}

static const SchemaEntry *resetFindTableOrView(
  const SchemaEntry *a,
  int n,
  const char *zName
){
  int i;
  for(i=0; zName && i<n; i++){
    if( a[i].zName && a[i].zType
     && (strcmp(a[i].zType, "table")==0 || strcmp(a[i].zType, "view")==0)
     && sqlite3_stricmp(a[i].zName, zName)==0 ){
      return &a[i];
    }
  }
  return 0;
}

static int resetTriggerTargetValid(
  sqlite3 *db,
  const SchemaEntry *pTrig,
  const SchemaEntry *aTargetSchema,
  int nTargetSchema,
  const SchemaEntry *aWorkSchema,
  int nWorkSchema,
  char **azUntracked,
  int nUntracked
){
  const SchemaEntry *pTarget;
  const SchemaEntry *pOwner;
  int isInsteadOf;
  if( !pTrig->zTblName || !pTrig->zSql ) return 0;
  if( sqlite3_strnicmp(pTrig->zTblName, "sqlite_", 7)==0 ) return 0;
  isInsteadOf = resetTriggerIsInsteadOf(pTrig->zSql);
  pTarget = resetFindTableOrView(aTargetSchema, nTargetSchema, pTrig->zTblName);
  if( pTarget ){
    if( strcmp(pTarget->zType, "view")==0 ) return isInsteadOf;
    if( doltliteSchemaEntryIsVtab(pTarget) ) return 0;
    if( doltliteFindShadowOwner(db, aTargetSchema, nTargetSchema,
                                pTrig->zTblName) ){
      return 0;
    }
    return !isInsteadOf;
  }
  pTarget = resetFindTableOrView(aWorkSchema, nWorkSchema, pTrig->zTblName);
  if( !pTarget ) return 0;
  if( strcmp(pTarget->zType, "view")==0 ) return isInsteadOf;
  if( !resetNameInList(azUntracked, nUntracked, pTarget->zName) ) return 0;
  if( doltliteSchemaEntryIsVtab(pTarget) ) return 0;
  pOwner = doltliteFindShadowOwner(db, aWorkSchema, nWorkSchema,
                                   pTrig->zTblName);
  if( pOwner && resetNameInList(azUntracked, nUntracked, pOwner->zName) ){
    return 0;
  }
  return !isInsteadOf;
}

static int doltlitePreserveUntrackedOnHardReset(
  sqlite3 *db,
  ChunkStore *cs,
  const ProllyHash *pPreResetStagedCatHash,
  ProllyHash *pTargetCatHash
){
  struct TableEntry *aStaged = 0;
  SchemaEntry *aStagedSchema = 0;
  SchemaEntry *aTargetSchema = 0;
  int nStaged = 0;
  int nStagedSchema = 0;
  int nTargetSchema = 0;
  int nUntracked = 0;
  int nRenamed = 0;
  int stagedSchemas = 0;
  int preserveSchemas = 0;
  char **azUntracked = 0;
  char **azRenamed = 0;
  sqlite3_stmt *pStmt = 0;
  int j, k;
  int rc;

  rc = doltliteLoadCatalog(
      db, pPreResetStagedCatHash, &aStaged, &nStaged, 0);
  if( rc==SQLITE_OK ){
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db),
        pPreResetStagedCatHash, &aStagedSchema, &nStagedSchema);
  }
  for(k=0; k<nStagedSchema; k++){
    const char *zType = aStagedSchema[k].zType;
    if( zType && (strcmp(zType, "view")==0 || strcmp(zType, "trigger")==0) ){
      stagedSchemas = 1;
      break;
    }
  }
  /* Read once: each dolt_status scan serializes the whole catalog. */
  if( rc==SQLITE_OK ){
    rc = sqlite3_prepare_v2(db,
        "SELECT table_name FROM main.dolt_status WHERE status='renamed'",
        -1, &pStmt, 0);
  }
  if( rc==SQLITE_OK ){
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zPair = (const char*)sqlite3_column_text(pStmt, 0);
      char **aNew = sqlite3_realloc(azRenamed,
          (nRenamed+1)*(int)sizeof(char*));
      if( !aNew ){ rc = SQLITE_NOMEM; break; }
      azRenamed = aNew;
      azRenamed[nRenamed] = sqlite3_mprintf("%s", zPair ? zPair : "");
      if( !azRenamed[nRenamed++] ){ rc = SQLITE_NOMEM; break; }
    }
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
    sqlite3_finalize(pStmt);
    pStmt = 0;
  }
  if( rc==SQLITE_OK ){
    rc = sqlite3_prepare_v2(db,
        "SELECT m.name, m.type FROM main.sqlite_master AS m "
        "WHERE m.type IN ('table','view','trigger') "
        "AND (substr(lower(m.name),1,7)!='sqlite_' OR m.name='sqlite_sequence')",
        -1, &pStmt, 0);
  }
  if( rc==SQLITE_OK ){
    while( (rc = sqlite3_step(pStmt))==SQLITE_ROW ){
      const char *zName = (const char*)sqlite3_column_text(pStmt, 0);
      const char *zType = (const char*)sqlite3_column_text(pStmt, 1);
      Table *pLive;
      int inStaged = 0;
      if( !zName ) continue;
      if( zType && strcmp(zType, "table")!=0 ){
        /* Views and triggers are tracked together as dolt_schemas. */
        if( !stagedSchemas ) preserveSchemas = 1;
        continue;
      }
      if( resetIsRenamedTarget(azRenamed, nRenamed, zName) ) continue;
      pLive = sqlite3FindTable(db, zName, "main");
      if( pLive && IsVirtual(pLive) ){
        if( findSchemaEntry(aStagedSchema, nStagedSchema, zName)!=0 ){
          continue;
        }
      }else{
        Table *pParent = resetFindLiveShadowParent(db, zName);
        if( pParent && (resetIsRenamedTarget(azRenamed, nRenamed, pParent->zName)
         || findSchemaEntry(aStagedSchema, nStagedSchema, pParent->zName)!=0) ){
          continue;
        }
        for(k=0; k<nStaged; k++){
          if( aStaged[k].zName && strcmp(aStaged[k].zName, zName)==0 ){
            inStaged = 1;
            break;
          }
        }
      }
      if( !inStaged ){
        char **aNew = sqlite3_realloc(azUntracked,
            (nUntracked+1)*(int)sizeof(char*));
        if( !aNew ){ rc = SQLITE_NOMEM; break; }
        azUntracked = aNew;
        azUntracked[nUntracked++] = sqlite3_mprintf("%s", zName);
        if( !azUntracked[nUntracked-1] ){ rc = SQLITE_NOMEM; break; }
      }
    }
    if( rc==SQLITE_DONE ) rc = SQLITE_OK;
    sqlite3_finalize(pStmt);
    pStmt = 0;
  }

  if( rc==SQLITE_OK && (nUntracked>0 || preserveSchemas) ){
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pTargetCatHash,
                               &aTargetSchema, &nTargetSchema);
  }
  for(k=0; k<nTargetSchema && preserveSchemas; k++){
    const char *zType = aTargetSchema[k].zType;
    if( zType && (strcmp(zType, "view")==0 || strcmp(zType, "trigger")==0) ){
      preserveSchemas = 0;
    }
  }
  if( rc==SQLITE_OK && nUntracked>0 ){
    u8 *aDrop = sqlite3_malloc64((sqlite3_uint64)nUntracked);
    int nKeep = 0;
    if( !aDrop ){
      rc = SQLITE_NOMEM;
    }else{
      memset(aDrop, 0, (size_t)nUntracked);
      rc = sqlite3_prepare_v2(db,
          "SELECT name FROM main.sqlite_master"
          " WHERE type='index' AND tbl_name=? COLLATE NOCASE",
          -1, &pStmt, 0);
      if( rc==SQLITE_OK ){
        for(j=0; j<nUntracked; j++){
          int keep = rc==SQLITE_OK
                  && findSchemaEntry(aTargetSchema, nTargetSchema,
                                     azUntracked[j])==0;
          if( keep ){
            int stepRc = SQLITE_DONE;
            int resetRc;
            sqlite3_bind_text(pStmt, 1, azUntracked[j], -1, SQLITE_STATIC);
            while( keep && (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
              const char *zIdx = (const char*)sqlite3_column_text(pStmt, 0);
              if( zIdx && findSchemaEntry(aTargetSchema, nTargetSchema, zIdx) ){
                keep = 0;
              }
            }
            resetRc = sqlite3_reset(pStmt);
            if( stepRc!=SQLITE_ROW && stepRc!=SQLITE_DONE ){
              rc = stepRc;
            }else if( resetRc!=SQLITE_OK ){
              rc = resetRc;
            }
          }
          if( !keep ) aDrop[j] = 1;
        }
        {
          int finRc = sqlite3_finalize(pStmt);
          if( rc==SQLITE_OK && finRc!=SQLITE_OK ) rc = finRc;
        }
        pStmt = 0;
      }
      /* An untracked virtual table and its shadow tables are an atomic unit:
      ** if the parent vtab or any of its shadow tables collides with the
      ** target (or is missing a shadow table), drop the entire group. */
      if( rc==SQLITE_OK && db->nDb>0 && db->aDb[0].pSchema ){
        for(j=0; j<nUntracked; j++){
          Table *pLive;
          HashElem *h;
          if( aDrop[j] ) continue;
          pLive = sqlite3FindTable(db, azUntracked[j], "main");
          if( !pLive || !IsVirtual(pLive) ) continue;
          for(h=sqliteHashFirst(&db->aDb[0].pSchema->tblHash);
              h; h=sqliteHashNext(h)){
            Table *pOther = sqliteHashData(h);
            if( pOther && IsOrdinaryTable(pOther)
             && sqlite3IsShadowTableOf(db, pLive, pOther->zName)
             && !resetNameInList(azUntracked, nUntracked, pOther->zName) ){
              aDrop[j] = 1;
              break;
            }
          }
        }
        for(j=0; j<nUntracked; j++){
          Table *pLive;
          Table *pGroup;
          int m;
          if( !aDrop[j] ) continue;
          pLive = sqlite3FindTable(db, azUntracked[j], "main");
          pGroup = (pLive && IsVirtual(pLive))
                 ? pLive : resetFindLiveShadowParent(db, azUntracked[j]);
          if( !pGroup ) continue;
          for(m=0; m<nUntracked; m++){
            if( sqlite3_stricmp(azUntracked[m], pGroup->zName)==0
             || sqlite3IsShadowTableOf(db, pGroup, azUntracked[m]) ){
              aDrop[m] = 1;
            }
          }
        }
      }
      for(j=0; j<nUntracked; j++){
        if( !aDrop[j] && rc==SQLITE_OK ){
          azUntracked[nKeep++] = azUntracked[j];
        }else{
          sqlite3_free(azUntracked[j]);
        }
      }
      nUntracked = nKeep;
      sqlite3_free(aDrop);
    }
  }

  /* An untracked table's indexes carry their own catalog entries. */
  if( rc==SQLITE_OK && nUntracked>0 ){
    rc = sqlite3_prepare_v2(db,
        "SELECT name FROM main.sqlite_master"
        " WHERE type='index' AND tbl_name=? COLLATE NOCASE",
        -1, &pStmt, 0);
    for(j=0; rc==SQLITE_OK && j<nUntracked; j++){
      int stepRc;
      sqlite3_bind_text(pStmt, 1, azUntracked[j], -1, SQLITE_STATIC);
      while( (stepRc = sqlite3_step(pStmt))==SQLITE_ROW ){
        const char *zIdx = (const char*)sqlite3_column_text(pStmt, 0);
        char **aNew;
        if( !zIdx ) continue;
        aNew = sqlite3_realloc(azUntracked,
            (nUntracked+1)*(int)sizeof(char*));
        if( !aNew ){ rc = SQLITE_NOMEM; break; }
        azUntracked = aNew;
        azUntracked[nUntracked] = sqlite3_mprintf("%s", zIdx);
        if( !azUntracked[nUntracked] ){ rc = SQLITE_NOMEM; break; }
        nUntracked++;
      }
      if( rc==SQLITE_OK && stepRc!=SQLITE_DONE ) rc = stepRc;
      sqlite3_reset(pStmt);
    }
    sqlite3_finalize(pStmt);
    pStmt = 0;
  }

  if( rc==SQLITE_OK && (nUntracked>0 || preserveSchemas) ){
    ProllyHash workingHash;
    struct TableEntry *aWorking = 0, *aTarget = 0;
    SchemaEntry *aWorkSchema = 0;
    int nWorking = 0, nTarget = 0, nWorkSchema = 0;
    Pgno iNextFree = 2;
    Pgno iNextFreeBase = 2;

    rc = doltliteFlushCatalogToHash(db, &workingHash);
    if( rc==SQLITE_OK ){
      rc = doltliteLoadCatalog(db, &workingHash, &aWorking, &nWorking, 0);
    }
    if( rc==SQLITE_OK ){
      rc = doltliteLoadCatalog(db, pTargetCatHash, &aTarget, &nTarget, 0);
    }
    if( rc==SQLITE_OK ){
      rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &workingHash,
                                 &aWorkSchema, &nWorkSchema);
    }
    for(k=0; k<nWorkSchema && !preserveSchemas; k++){
      const char *zType = aWorkSchema[k].zType;
      if( zType && (strcmp(zType, "view")==0 || strcmp(zType, "trigger")==0) ){
        clearSchemaEntry(&aWorkSchema[k]);
      }
    }
    /* A restored object takes its name back from an untracked view or
    ** trigger, and a trigger on such a view goes with it. */
    for(k=0; rc==SQLITE_OK && k<nWorkSchema && preserveSchemas; k++){
      SchemaEntry *p = &aWorkSchema[k];
      if( !p->zType || !p->zName ) continue;
      if( strcmp(p->zType, "view")!=0 && strcmp(p->zType, "trigger")!=0 ){
        continue;
      }
      if( !findSchemaEntryInNamespace(aTargetSchema, nTargetSchema,
                                      p->zType, p->zName) ){
        continue;
      }
      if( strcmp(p->zType, "view")==0 ){
        for(j=0; j<nWorkSchema; j++){
          SchemaEntry *q = &aWorkSchema[j];
          if( q!=p && q->zType && strcmp(q->zType, "trigger")==0
           && q->zTblName && sqlite3_stricmp(q->zTblName, p->zName)==0 ){
            clearSchemaEntry(q);
          }
        }
      }
      clearSchemaEntry(p);
    }
    for(k=0; rc==SQLITE_OK && k<nWorkSchema && preserveSchemas; k++){
      SchemaEntry *p = &aWorkSchema[k];
      if( !p->zType || !p->zName || strcmp(p->zType, "trigger")!=0 ) continue;
      if( !resetTriggerTargetValid(db, p, aTargetSchema, nTargetSchema,
                                   aWorkSchema, nWorkSchema,
                                   azUntracked, nUntracked) ){
        clearSchemaEntry(p);
      }
    }
    /* Build FROM the target so dropped tracked tables are restored, then
    ** append untracked entries past the target range (working numbers can
    ** collide). Locate untracked objects through working schema rows. */
    if( rc==SQLITE_OK ){
      for(k=0; k<nTarget; k++){
        if( aTarget[k].iTable >= iNextFree ) iNextFree = aTarget[k].iTable + 1;
      }
      for(k=0; k<nWorking; k++){
        if( aWorking[k].iTable >= iNextFree ) iNextFree = aWorking[k].iTable + 1;
      }
      iNextFreeBase = iNextFree;
      /* Every appended entry takes a fresh number, so the schema rows that
      ** carried its working number must follow it: the serializer pairs an
      ** index row to its entry by number alone, and only a table row can fall
      ** back to its name. A clustered primary key's autoindex row shares its
      ** table's number and needs no entry of its own. */
      for(j=0; j<nUntracked && rc==SQLITE_OK; j++){
        SchemaEntry *pSe = findSchemaEntry(aWorkSchema, nWorkSchema,
                                           azUntracked[j]);
        struct TableEntry *pWork = 0;
        struct TableEntry *aNew;
        char *zDup = 0;
        Pgno iOldPg;
        Pgno iNewPg;
        int isIndex;
        int m;
        if( !pSe || pSe->iRootpage<=1 ) continue;
        iOldPg = pSe->iRootpage;
        if( iOldPg >= iNextFreeBase ) continue;
        for(k=0; k<nWorking; k++){
          if( aWorking[k].iTable==iOldPg ){
            pWork = &aWorking[k];
            break;
          }
        }
        if( !pWork ) continue;
        isIndex = pSe->zType && strcmp(pSe->zType, "index")==0;
        if( !isIndex ){
          zDup = sqlite3_mprintf("%s", azUntracked[j]);
          if( !zDup ){ rc = SQLITE_NOMEM; break; }
        }
        aNew = sqlite3_realloc(aTarget,
                               (nTarget+1)*(int)sizeof(struct TableEntry));
        if( !aNew ){
          sqlite3_free(zDup);
          rc = SQLITE_NOMEM;
          break;
        }
        aTarget = aNew;
        aTarget[nTarget] = *pWork;
        aTarget[nTarget].zName = zDup;
        iNewPg = iNextFree++;
        aTarget[nTarget].iTable = iNewPg;
        nTarget++;
        for(m=0; m<nWorkSchema; m++){
          if( aWorkSchema[m].iRootpage==iOldPg ) aWorkSchema[m].iRootpage = iNewPg;
        }
      }
    }
    if( rc==SQLITE_OK ){
      u8 *buf = 0;
      int nBuf = 0;
      ProllyHash mergedHash;
      /* Only untracked virtual tables that survived collision filtering remain
      ** in aWorkSchema; tracked or colliding virtual tables are cleared so
      ** the target catalog wins cleanly. */
      for(k=0; k<nWorkSchema; k++){
        SchemaEntry *p = &aWorkSchema[k];
        if( p->zName && p->zType && strcmp(p->zType, "table")==0
         && p->iRootpage==0
         && !resetNameInList(azUntracked, nUntracked, p->zName) ){
          clearSchemaEntry(p);
        }
      }
      rc = doltliteSerializeCatalogEntriesKeepVirtual(
          db, aTarget, nTarget, aWorkSchema, nWorkSchema, &buf, &nBuf);
      if( rc==SQLITE_OK ){
        rc = chunkStorePut(cs, buf, nBuf, &mergedHash);
      }
      sqlite3_free(buf);
      if( rc==SQLITE_OK ){
        memcpy(pTargetCatHash, &mergedHash, sizeof(ProllyHash));
      }
    }
    doltliteFreeCatalog(aWorking, nWorking);
    doltliteFreeCatalog(aTarget, nTarget);
    if( aWorkSchema ){
      for(j=0; j<nWorkSchema; j++) clearSchemaEntry(&aWorkSchema[j]);
      sqlite3_free(aWorkSchema);
    }
  }

  if( pStmt ) sqlite3_finalize(pStmt);
  for(j=0; j<nUntracked; j++) sqlite3_free(azUntracked[j]);
  sqlite3_free(azUntracked);
  doltliteFreeNameList(azRenamed, nRenamed);
  doltliteFreeCatalog(aStaged, nStaged);
  freeSchemaEntries(aStagedSchema, nStagedSchema);
  freeSchemaEntries(aTargetSchema, nTargetSchema);
  return rc;
}

static void doltliteResetFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash targetCatHash;
  ProllyHash targetWorkingCatHash;
  ProllyHash targetCommit;
  ProllyHash preResetHeadCatHash;
  ProllyHash preResetStagedCatHash;
  ProllyHash sessionHeadBeforeLock;
  ProllyHash wsBasis;
  int havePreResetHead = 0;
  int isHard = 0;
  int isSoft = 0;
  DoltliteCmdArgs args;
  DoltliteCmdOption aOption[] = {
    { "hard", 0, DOLTLITE_CMD_OPTION_FLAG, &isHard, 0 },
    { "soft", 0, DOLTLITE_CMD_OPTION_FLAG, &isSoft, 0 }
  };
  const char *zRef = 0;
  const char **azPaths = 0;
  int nPaths = 0;
  int rc;
  int i;
  int nNullArgs = 0;
  int bResetAllTables = 0;
  int graphLocked = 0;
  int bSucceeded = 0;
  int haveSaved = 0;
  int reloadWorking = 0;
  DoltliteTxnState saved;

  if( doltliteCmdRejectInWriteStatement(context, "reset") ) return;
  memset(&args, 0, sizeof(args));
  memset(&saved, 0, sizeof(saved));

  assert( context!=0 );
  assert( argc>=0 );
  if( doltliteCmdRejectDetached(context) ) return;
  if( !cs ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    goto reset_cleanup;
  }

  rc = doltliteRefreshAutocommitWorkingState(db);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto reset_cleanup;
  }
  doltliteGetSessionWorkingSetBasis(db, &wsBasis);
  if( cs->refs.nBranches>0
   && chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)==SQLITE_NOTFOUND ){
    doltliteCmdResultWriteTxnError(context, db, SQLITE_BUSY);
    goto reset_cleanup;
  }

  for(i=0; i<argc; i++){
    if( sqlite3_value_type(argv[i])==SQLITE_NULL ) nNullArgs++;
  }
  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            DOLTLITE_CMD_PARSE_IGNORE_NULLS, &args);
  if( rc!=SQLITE_OK ) goto reset_cleanup;
  if( argc==1 && nNullArgs==1 ){
    sqlite3_result_error(context, "commit not found", -1);
    goto reset_cleanup;
  }
  if( (isHard || isSoft) && args.nPositional+nNullArgs>1 ){
    sqlite3_result_error(context,
      isHard ? "--hard supports at most one additional param"
             : "--soft supports at most one additional param", -1);
    goto reset_cleanup;
  }
  azPaths = (const char**)sqlite3_malloc(
      sizeof(char*) * (args.nPositional>0 ? args.nPositional : 1));
  if( !azPaths ){ sqlite3_result_error_nomem(context); goto reset_cleanup; }
  bResetAllTables = !isHard && !isSoft && nNullArgs>0
                 && args.nPositional+nNullArgs!=1;
  for(i=0; !bResetAllTables && i<args.nPositional; i++){
    const char *arg = args.azPositional[i];
    int isTable = 0;
    if( !zRef ){

      if( isHard && arg[0]==0 ){
        continue;
      }else if( isHard || isSoft ){
        zRef = arg;
      }else if( args.nPositional>1 ){
        azPaths[nPaths++] = arg;
      }else{
        ProllyHash probe;
        rc = resetNameIsTablePath(context, db, cs, arg, &isTable);
        if( rc!=SQLITE_OK ){
          goto reset_cleanup;
        }
        if( !isTable ){
          rc = doltliteResolveRef(db, arg, &probe);
          if( rc==SQLITE_OK ){
            zRef = arg;
          }else if( doltliteCmdSourceResultError(context, cs, &rc) ){
            goto reset_cleanup;
          }else{
            azPaths[nPaths++] = arg;
          }
        }else{
          azPaths[nPaths++] = arg;
        }
      }
    }
    else{

      azPaths[nPaths++] = arg;
    }
  }

  if( isHard && isSoft ){
    sqlite3_result_error(context,
      "--hard and --soft are mutually exclusive options.", -1);
    sqlite3_free(azPaths);
    azPaths = 0;
    goto reset_cleanup;
  }

  if( doltliteSessionHasUnresolvedConflicts(db) && !isHard ){
    sqlite3_free(azPaths);
    azPaths = 0;
    sqlite3_result_error(context,
      "cannot merge: conflicts detected; the transaction is still open. "
      "Resolve conflicts via dolt_conflicts and dolt_schema_conflicts with "
      "dolt_conflicts_resolve(), then commit with dolt_commit(), or discard "
      "them with dolt_reset('--hard') or ROLLBACK. Conflicts are never "
      "committed as conflicts", -1);
    goto reset_cleanup;
  }

  /* More than one table argument unstages every table. A lone "." is that
  ** same request, not a table named ".". --hard and --soft still treat a
  ** following word as a ref. */
  if( !isHard && !isSoft && !zRef && nPaths>0
   && (nPaths>1 || strcmp(azPaths[0], ".")==0) ){
    nPaths = 0;
  }

  /* After catalog/ref disambiguation so a sourced catalog miss still
  ** surfaces on a read-only connection; refuse before session mutation. */
  if( doltliteCmdRejectReadOnly(context) ) goto reset_cleanup;

  if( !db->autoCommit && (!isSoft || zRef || nPaths>0) ){
    rc = doltliteEnsureWriteTxnAndSavepoints(db);
    if( rc!=SQLITE_OK ){
      if( rc==SQLITE_BUSY_SNAPSHOT ) doltliteInvalidateSessionWorkingState(db);
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
  }

  rc = doltliteGetHeadCatalogHash(db, &preResetHeadCatHash);
  if( rc!=SQLITE_OK && doltliteCmdSourceResultError(context, cs, &rc) ){
    goto reset_cleanup;
  }else if( rc==SQLITE_NOMEM || rc==SQLITE_IOERR_NOMEM ){
    sqlite3_result_error_code(context, rc);
    goto reset_cleanup;
  }else if( rc==SQLITE_OK ){
    havePreResetHead = 1;
    doltliteGetSessionStaged(db, &preResetStagedCatHash);
    if( prollyHashIsEmpty(&preResetStagedCatHash) ){
      memcpy(&preResetStagedCatHash, &preResetHeadCatHash,
             sizeof(ProllyHash));
    }
  }

  /* Terms still in a vtab hash are part of this working tree. Flush
  ** them before the snapshot so a preserved untracked table keeps its
  ** index, and a failed reset restores the row and the index together.
  ** The successful --hard path drops that vtab transaction later: the
  ** replacement catalog does not contain the uncommitted rows. */
  if( isHard ){
    rc = sqlite3VtabSync(db, db->pVcCommand);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
  }

  rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto reset_cleanup;
  }
  haveSaved = 1;

  if( nPaths>0 ){
    int changed = 0;
    char *zStageErr = 0;
    if( isHard || isSoft || zRef ){
      sqlite3_result_error(context,
        "table paths cannot be combined with --hard / --soft or a target ref", -1);
      sqlite3_free(azPaths);
      azPaths = 0;
      goto reset_cleanup;
    }
    if( !db->autoCommit || (cs->refs.nBranches>0
     && chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)==SQLITE_NOTFOUND) ){
      rc = doltliteEnsureWriteTxnAndSavepoints(db);
      if( rc!=SQLITE_OK ){
        sqlite3_free(azPaths);
        azPaths = 0;
        doltliteCmdResultWriteTxnError(context, db, rc);
        goto reset_cleanup;
      }
    }
    for(i=0; i<nPaths; i++){
      if( doltliteRefuseShadowTableArg(context, db, azPaths[i]) ){
        sqlite3_free(azPaths);
        azPaths = 0;
        goto reset_cleanup;
      }
    }
    reloadWorking = db->autoCommit;
    rc = resetStageNamedPaths(db, cs, azPaths, nPaths, &changed, &zStageErr);
    sqlite3_free(azPaths);
    azPaths = 0;
    if( rc==SQLITE_NOTFOUND ){
      sqlite3_result_error(context, "table not found", -1);
      goto reset_cleanup;
    }
    if( rc!=SQLITE_OK ){
      if( zStageErr ) sqlite3_result_error(context, zStageErr, -1);
      sqlite3_result_error_code(context, rc);
      sqlite3_free(zStageErr);
      goto reset_cleanup;
    }
    rc = changed ? doltlitePersistWorkingSet(db) : SQLITE_OK;
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
    sqlite3_result_int(context, 0);
    bSucceeded = 1;
    goto reset_cleanup;
  }
  sqlite3_free(azPaths);
  azPaths = 0;

  if( isSoft && !zRef ){
    sqlite3_result_int(context, 0);
    bSucceeded = 1;
    goto reset_cleanup;
  }

  doltliteGetSessionHead(db, &sessionHeadBeforeLock);
  if( zRef ){
    DoltliteCommit commit;

    rc = doltliteResolveRef(db,zRef, &targetCommit);
    if( rc!=SQLITE_OK ){
      doltliteLookupResultError(context, rc, "commit not found");
      goto reset_cleanup;
    }

    rc = doltliteLoadCommit(db, &targetCommit, &commit);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(context, db, "failed to load commit", rc);
      goto reset_cleanup;
    }
    memcpy(&targetCatHash, &commit.catalogHash, sizeof(ProllyHash));
    doltliteCommitClear(&commit);
  }else{
    rc = doltliteGetHeadCatalogHash(db, &targetCatHash);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(context, db, "failed to read HEAD", rc);
      goto reset_cleanup;
    }
  }

  targetWorkingCatHash = targetCatHash;
  if( isHard ){
    rc = doltliteMaterializeEmptyCatalog(db, &targetWorkingCatHash);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
  }

  /* Before the lock: its SQL ends a read transaction, which releases the
  ** graph lock, and refreshes the session head the lock confirms. */
  if( isHard && havePreResetHead ){
    rc = doltlitePreserveUntrackedOnHardReset(
      db, cs, &preResetStagedCatHash, &targetWorkingCatHash
    );
    if( rc==SQLITE_NOTFOUND && !doltliteChunkSourceActive(db) ){
      int confirmRc = doltliteRefreshAndConfirmHead(db, cs,
                                                   &sessionHeadBeforeLock);
      if( confirmRc==SQLITE_OK ){
        graphLocked = 1;
        confirmRc = doltliteConfirmWorkingSet(db, cs, &wsBasis);
      }
      if( confirmRc!=SQLITE_OK ) rc = confirmRc;
    }
    if( rc!=SQLITE_OK ){
      if( (rc&0xff)==SQLITE_BUSY ){
        doltliteCmdResultWriteTxnError(context, db, rc);
      }else{
        sqlite3_result_error_code(context, rc);
      }
      goto reset_cleanup;
    }
  }

  /* A peer commit since the target was read would otherwise be reset away
  ** under its own tip. */
  rc = doltliteRefreshAndConfirmHead(db, cs, &sessionHeadBeforeLock);
  if( rc==SQLITE_OK ){
    graphLocked = 1;
    /* The lock makes the persist below skip its refresh, so a peer's
    ** working-set write since entry would be overwritten. --hard discards
    ** it by design. */
    if( !isHard ) rc = doltliteConfirmWorkingSet(db, cs, &wsBasis);
  }
  if( rc==SQLITE_BUSY ){
    int branchGone = 0;
    if( doltliteBtreeMissingWriteBranch(db->aDb[0].pBt) ) branchGone = 1;
    if( !branchGone && !doltliteIsDetached(db) && cs && cs->refs.nBranches>0
     && chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)
        ==SQLITE_NOTFOUND ){
      branchGone = 1;
    }
    if( branchGone ){
      doltliteCmdResultWriteTxnError(context, db, SQLITE_BUSY);
    }else if( zRef ){
      sqlite3_result_error(context,
        "reset conflict: another connection moved this branch. "
        "Please retry your transaction.", -1);
      sqlite3_result_error_code(context, SQLITE_BUSY);
    }else{
      doltliteCmdResultPeerBranchBusy(context, "reset");
    }
    goto reset_cleanup;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    goto reset_cleanup;
  }

  if( zRef ){
    /* Move the ref before the session head. The other order leaves the
    ** session reading a commit the branch never reached if the update fails. */
    rc = chunkStoreUpdateBranch(cs, doltliteGetSessionBranch(db), &targetCommit);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
    doltliteSetSessionHead(db, &targetCommit);

    rc = doltliteClearSessionMergeState(db);
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionPendingReplayCommit(db, 0);
    }
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }

    /* An empty staged hash means the index is the pre-move HEAD tree.
    ** Persist that catalog, or the index follows the new commit and a
    ** later commit -m drops those rows. */
    if( isSoft && havePreResetHead
     && prollyHashCompare(&sessionHeadBeforeLock, &targetCommit)!=0 ){
      ProllyHash stagedLive;
      doltliteGetSessionStaged(db, &stagedLive);
      if( prollyHashIsEmpty(&stagedLive) ){
        rc = doltliteSetSessionStaged(db, &preResetStagedCatHash);
        if( rc!=SQLITE_OK ){
          sqlite3_result_error_code(context, rc);
          goto reset_cleanup;
        }
      }
    }
  }

  if( !isSoft ){
    rc = doltliteSetSessionStaged(db, &targetCatHash);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
  }

  if( isHard ){

    ProllyHash origStagedAfterReset;
    memcpy(&origStagedAfterReset, &targetCatHash, sizeof(ProllyHash));

    rc = doltliteSaveWorkingSet(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
    rc = doltliteApplyHardReset(db, &targetWorkingCatHash);
    if( rc!=SQLITE_OK ){
      /* A specific code carries its own message; only a generic failure
      ** needs one supplied. */
      if( rc==SQLITE_ERROR ){
        sqlite3_result_error(context, "hard reset failed", -1);
      }
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }

    rc = doltliteClearSessionMergeState(db);
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionPendingReplayCommit(db, 0);
    }

    if( rc==SQLITE_OK ){
      if( doltliteSessionHasConstraintViolations(db) ){
        rc = doltliteClearAllConstraintViolations(db);
      }
    }

    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionStaged(db, &origStagedAfterReset);
    }
    if( rc==SQLITE_OK ){
      rc = doltlitePersistWorkingSet(db);
    }
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
    if( db->autoCommit ){
      ProllyHash persistedCat;
      if( doltliteGetPersistedWorkingCatalogHash(db, &persistedCat)==SQLITE_OK ){
        doltliteAdoptRollbackBaseline(db, &persistedCat);
      }else{
        doltliteInvalidateSessionWorkingState(db);
      }
    }
  }else{
    rc = doltlitePersistWorkingSet(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      goto reset_cleanup;
    }
  }

  sqlite3_result_int(context, 0);
  bSucceeded = 1;
reset_cleanup:
  sqlite3_free(azPaths);
  doltliteCmdArgsClear(&args);
  if( haveSaved ){
    if( !bSucceeded ){
      (void)doltliteRestoreTxnStateOnFailure(db, &saved, SQLITE_ERROR);
    }else{
      doltliteTxnStateClear(&saved);
    }
  }
  if( graphLocked ){
    chunkStoreUnlock(cs);
  }
  doltliteFinishAutocommitWrite(db);
  if( reloadWorking ) doltliteInvalidateSessionWorkingState(db);
  if( bSucceeded && isHard ){
    /* Invalidate the open vtab against the replacement catalog. Its
    ** pending terms must not flush at the commit below. Merge abort
    ** uses the same catalog swap and must not do this: it copies local
    ** tables back, and those terms still have to land. */
    sqlite3VtabRollback(db);
  }
  if( bSucceeded ){
    /* Dolt ends the SQL txn on dolt_reset; COMMIT then BEGIN so a
    ** following ROLLBACK does not undo the reset or prior row writes. */
    rc = doltliteVcSealBranchStyleTxn(db);
  }else{
    rc = doltliteVcSealTopLevelSavepointTxn(db);
  }
  if( rc!=SQLITE_OK ){
    doltliteVcResultSealError(context, db, rc);
  }
}


int doltliteResetRegister(sqlite3 *db){
  return doltliteCreateCommandFunc(db, "dolt_reset", -1,
                                 doltliteResetFunc);
}

#endif
