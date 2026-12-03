
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_cursor.h"
#include "prolly_diff.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"
#include <stddef.h>
#include "doltlite_ignore.h"
#include "doltlite_record.h"
#include "prolly_record.h"
#include "prolly_cursor.h"

#define STATUS_IDX_STAGED_EQ 0x01
#define STATUS_IDX_TABLE_EQ  0x02

typedef struct StatusRow StatusRow;
struct StatusRow {
  char *zName;
  int staged;
  const char *zStatus;
};

typedef struct StatusNumberSlot StatusNumberSlot;
struct StatusNumberSlot {
  Pgno iTable;
  int iEntry;
};

typedef struct StatusCatalogIndex StatusCatalogIndex;
struct StatusCatalogIndex {
  struct TableEntry *aEntry;
  int nEntry;
  DoltliteNameIndex nameIdx;
  StatusNumberSlot *aNumberSlot;
  int nSlot;
};

static int statusCheckIgnoreObject(
  sqlite3 *db,
  const char *zName,
  int *pIgnored,
  char **pzErr
){
  const char *zTail;
  char *zOwner = 0;
  int rc;
  if( !zName ){
    *pIgnored = 0;
    return SQLITE_OK;
  }
  zTail = strrchr(zName, '_');
  if( zTail && sqlite3ShadowTableName(db, zName, "main") ){
    zOwner = sqlite3_mprintf("%.*s", (int)(zTail-zName), zName);
    if( !zOwner ) return SQLITE_NOMEM;
  }
  rc = doltliteCheckIgnore(db, zOwner ? zOwner : zName, pIgnored, pzErr);
  sqlite3_free(zOwner);
  return rc;
}

static int statusSequenceRowIgnored(
  sqlite3 *db,
  struct TableEntry *aBase,
  int nBase,
  const char *zOwner,
  int *pIgnored,
  char **pzErr
){
  *pIgnored = 0;
  if( !zOwner || doltliteFindTableByName(aBase, nBase, zOwner) ){
    return SQLITE_OK;
  }
  return doltliteCheckIgnore(db, zOwner, pIgnored, pzErr);
}

static int statusSequenceContains(
  sqlite3 *db,
  const struct TableEntry *pEntry,
  const char *zOwner,
  const u8 *pRecord,
  int nRecord,
  int *pFound
){
  ProllyCursor cur;
  int res = 0;
  int rc;
  *pFound = 0;
  if( !pEntry || prollyHashIsEmpty(&pEntry->root) ) return SQLITE_OK;
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
                   &pEntry->root, pEntry->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    DoltliteRecordInfo info = {0};
    char *zName = 0;
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = doltliteParseRecordStrict(pVal, nVal, &info);
    if( rc==SQLITE_OK && info.nField<1 ) rc = SQLITE_CORRUPT;
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &info, 0, &zName);
    if( rc==SQLITE_OK && zName && strcmp(zName, zOwner)==0 ){
      *pFound = nVal==nRecord
             && (nVal==0 || memcmp(pVal, pRecord, nVal)==0);
      sqlite3_free(zName);
      doltliteRecordInfoClear(&info);
      break;
    }
    sqlite3_free(zName);
    doltliteRecordInfoClear(&info);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  return rc;
}

static int statusSequenceTrackedEqualOneWay(
  sqlite3 *db,
  const struct TableEntry *pFrom,
  const struct TableEntry *pTo,
  struct TableEntry *aBase,
  int nBase,
  int *pEqual,
  char **pzErr
){
  ProllyCursor cur;
  int res = 0;
  int rc;
  if( !pFrom || prollyHashIsEmpty(&pFrom->root) ) return SQLITE_OK;
  prollyCursorInit(&cur, doltliteGetChunkStore(db), doltliteGetCache(db),
                   &pFrom->root, pFrom->flags);
  rc = prollyCursorFirst(&cur, &res);
  while( rc==SQLITE_OK && !res && *pEqual && prollyCursorIsValid(&cur) ){
    const u8 *pVal = 0;
    int nVal = 0;
    DoltliteRecordInfo info = {0};
    char *zOwner = 0;
    int ignored = 0;
    int found = 0;
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = doltliteParseRecordStrict(pVal, nVal, &info);
    if( rc==SQLITE_OK && info.nField<1 ) rc = SQLITE_CORRUPT;
    if( rc==SQLITE_OK ) rc = dlRecordTextField(pVal, nVal, &info, 0, &zOwner);
    if( rc==SQLITE_OK ){
      rc = statusSequenceRowIgnored(db, aBase, nBase, zOwner,
                                    &ignored, pzErr);
    }
    if( rc==SQLITE_OK && !ignored ){
      if( !zOwner ){
        *pEqual = 0;
      }else{
        rc = statusSequenceContains(db, pTo, zOwner, pVal, nVal, &found);
        if( rc==SQLITE_OK && !found ) *pEqual = 0;
      }
    }
    sqlite3_free(zOwner);
    doltliteRecordInfoClear(&info);
    if( rc==SQLITE_OK ) rc = prollyCursorNext(&cur);
  }
  prollyCursorClose(&cur);
  return rc;
}

static int statusSequenceTrackedEqual(
  sqlite3 *db,
  const struct TableEntry *pFrom,
  const struct TableEntry *pTo,
  struct TableEntry *aBase,
  int nBase,
  int *pEqual,
  char **pzErr
){
  int rc;
  *pEqual = 1;
  rc = statusSequenceTrackedEqualOneWay(db, pFrom, pTo, aBase, nBase,
                                        pEqual, pzErr);
  if( rc==SQLITE_OK && *pEqual ){
    rc = statusSequenceTrackedEqualOneWay(db, pTo, pFrom, aBase, nBase,
                                          pEqual, pzErr);
  }
  return rc;
}

typedef struct DoltliteStatusVtab DoltliteStatusVtab;
struct DoltliteStatusVtab { sqlite3_vtab base; sqlite3 *db; };

typedef struct DoltliteStatusCursor DoltliteStatusCursor;
struct DoltliteStatusCursor {
  sqlite3_vtab_cursor base;
  StatusRow *aRows; int nRows; int nRowsAlloc; int iRow;
  /* HEAD while comparing; rename contests are judged against it. */
  struct TableEntry *aCommitBase; int nCommitBase;
};

#define STATUS_BASE(pCur, aFrom, nFrom) \
  ((pCur)->aCommitBase ? (pCur)->aCommitBase : (aFrom)), \
  ((pCur)->aCommitBase ? (pCur)->nCommitBase : (nFrom))

static void statusFreeRows(DoltliteStatusCursor *pCur){
  int i;
  for( i = 0; i < pCur->nRows; i++ ){
    sqlite3_free(pCur->aRows[i].zName);
  }
  sqlite3_free(pCur->aRows);
  pCur->aRows = 0;
  pCur->nRows = 0;
  pCur->nRowsAlloc = 0;
}

static const char *statusSchema =
  "CREATE TABLE x(table_name TEXT, staged INTEGER, status TEXT)";

static u32 statusNumberHash(Pgno iTable){
  return ((u32)iTable * 2654435761u);
}

static Pgno statusRenameNumber(const struct TableEntry *pEntry){
  return pEntry->iRenameTable ? pEntry->iRenameTable : pEntry->iTable;
}

static int statusCatalogIndexInit(
  StatusCatalogIndex *pIdx,
  struct TableEntry *aEntry,
  int nEntry
){
  int i;
  int nSlot = 16;
  int rc;

  memset(pIdx, 0, sizeof(*pIdx));
  pIdx->aEntry = aEntry;
  pIdx->nEntry = nEntry;
  rc = doltliteNameIndexInit(&pIdx->nameIdx, aEntry, nEntry,
                             (int)sizeof(struct TableEntry),
                             (int)offsetof(struct TableEntry, zName));
  if( rc!=SQLITE_OK ) return rc;
  if( nEntry<=0 ) return SQLITE_OK;

  while( nSlot < nEntry*2 ) nSlot *= 2;
  pIdx->aNumberSlot = sqlite3_malloc(nSlot * (int)sizeof(StatusNumberSlot));
  if( !pIdx->aNumberSlot ){
    doltliteNameIndexFree(&pIdx->nameIdx);
    memset(pIdx, 0, sizeof(*pIdx));
    return SQLITE_NOMEM;
  }
  memset(pIdx->aNumberSlot, 0, nSlot * (int)sizeof(StatusNumberSlot));
  pIdx->nSlot = nSlot;

  for(i=0; i<nEntry; i++){
    Pgno iTable = statusRenameNumber(&aEntry[i]);
    u32 slot = statusNumberHash(iTable) & (u32)(nSlot - 1);
    while( pIdx->aNumberSlot[slot].iEntry ){
      if( pIdx->aNumberSlot[slot].iTable==iTable ){
        break;
      }
      slot = (slot + 1) & (u32)(nSlot - 1);
    }
    if( !pIdx->aNumberSlot[slot].iEntry ){
      pIdx->aNumberSlot[slot].iTable = iTable;
      pIdx->aNumberSlot[slot].iEntry = i + 1;
    }
  }
  return SQLITE_OK;
}

static void statusCatalogIndexFree(StatusCatalogIndex *pIdx){
  doltliteNameIndexFree(&pIdx->nameIdx);
  sqlite3_free(pIdx->aNumberSlot);
  memset(pIdx, 0, sizeof(*pIdx));
}

static struct TableEntry *statusCatalogFindName(
  const StatusCatalogIndex *pIdx,
  const char *zName
){
  int r = doltliteNameIndexFind(&pIdx->nameIdx, zName);
  return r<0 ? 0 : &pIdx->aEntry[r];
}

static struct TableEntry *statusCatalogFindNumber(
  const StatusCatalogIndex *pIdx,
  Pgno iTable
){
  u32 slot;
  int i;
  if( pIdx->nSlot==0 ) return 0;
  slot = statusNumberHash(iTable) & (u32)(pIdx->nSlot - 1);
  for(i=0; i<pIdx->nSlot; i++){
    StatusNumberSlot *pSlot = &pIdx->aNumberSlot[slot];
    if( !pSlot->iEntry ) return 0;
    if( pSlot->iTable==iTable ){
      return &pIdx->aEntry[pSlot->iEntry - 1];
    }
    slot = (slot + 1) & (u32)(pIdx->nSlot - 1);
  }
  return 0;
}

static struct TableEntry *statusCatalogFindEntry(
  const StatusCatalogIndex *pIdx,
  const struct TableEntry *pNeedle
){
  if( pNeedle->zName ){
    return statusCatalogFindName(pIdx, pNeedle->zName);
  }
  return statusCatalogFindNumber(pIdx, statusRenameNumber(pNeedle));
}

static int statusTableName(sqlite3 *db, const struct TableEntry *pEntry, char **pzName){
  *pzName = 0;
  if( pEntry->zName ){
    *pzName = sqlite3_mprintf("%s", pEntry->zName);
    return *pzName ? SQLITE_OK : SQLITE_NOMEM;
  }

  if( pEntry->flags & BTREE_BLOBKEY ){
    return SQLITE_NOTFOUND;
  }
  *pzName = doltliteResolveTableNumber(db, pEntry->iTable);
  return *pzName ? SQLITE_OK : SQLITE_NOTFOUND;
}

static int addRow(DoltliteStatusCursor *pCur, const char *zName,
                  int staged, const char *zStatus){
  StatusRow *pRow;
  int rc = DOLTLITE_GROW_ARRAY(&pCur->aRows, &pCur->nRowsAlloc, pCur->nRows+1, 16);
  if( rc!=SQLITE_OK ) return rc;
  pRow = &pCur->aRows[pCur->nRows];
  pRow->zName = sqlite3_mprintf("%s", zName);
  if( !pRow->zName ) return SQLITE_NOMEM;
  pRow->staged = staged;
  pRow->zStatus = zStatus;
  pCur->nRows++;
  return SQLITE_OK;
}

static int statusCatalogMetadata(
  sqlite3 *db,
  const ProllyHash *pCatalog,
  u8 *aMeta
){
  u8 *pData = 0;
  const u8 *pEntries = 0;
  int nData = 0, nTables = 0, version = 0;
  int rc;
  memset(aMeta, 0, CAT_HEADER_META_SIZE_V5);
  if( prollyHashIsEmpty(pCatalog) ) return SQLITE_OK;
  rc = chunkStoreGet(doltliteGetChunkStore(db), pCatalog, &pData, &nData);
  if( rc==SQLITE_OK ){
    if( !catalogParseHeaderEx(pData, nData, &version, &nTables, &pEntries) ){
      rc = SQLITE_CORRUPT;
    }else if( version==CATALOG_FORMAT_V5 ){
      memcpy(aMeta, pData+CAT_HEADER_SIZE_V3, CAT_HEADER_META_SIZE_V5);
    }
  }
  sqlite3_free(pData);
  return rc;
}

static int statusCompareDatabaseMetadata(
  DoltliteStatusCursor *pCur,
  sqlite3 *db,
  const ProllyHash *pFrom,
  const ProllyHash *pTo,
  int staged,
  const char *zFilter
){
  u8 aFrom[CAT_HEADER_META_SIZE_V5], aTo[CAT_HEADER_META_SIZE_V5];
  int rc;
  if( zFilter && strcmp(zFilter, "dolt_database")!=0 ) return SQLITE_OK;
  rc = statusCatalogMetadata(db, pFrom, aFrom);
  if( rc==SQLITE_OK ) rc = statusCatalogMetadata(db, pTo, aTo);
  if( rc==SQLITE_OK && memcmp(aFrom, aTo, sizeof(aFrom))!=0 ){
    rc = addRow(pCur, "dolt_database", staged, "modified");
  }
  return rc;
}

static int statusSchemaHasViewOrTrigger(sqlite3 *db,
                                        const ProllyHash *pRoot,
                                        u8 flags,
                                        int *pFound){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyCursor cur;
  int rc, res;
  *pFound = 0;
  if( !cs || !pCache ) return SQLITE_ERROR;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  prollyCursorInit(&cur, cs, pCache, pRoot, flags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){
    prollyCursorClose(&cur);
    return rc;
  }
  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal;
    int nVal;
    prollyCursorValue(&cur, &pVal, &nVal);
    if( doltliteSchemaRecordIsViewOrTrigger(pVal, nVal) ){
      *pFound = 1;
      break;
    }
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }
  prollyCursorClose(&cur);
  return rc;
}



static int statusCompareDoltSchemas(
  DoltliteStatusCursor *pCur,
  sqlite3 *db,
  struct TableEntry *aFrom,
  int nFrom,
  struct TableEntry *aTo,
  int nTo,
  int staged,
  const char *zFilter
){
  ProllyHash emptyRoot;
  const ProllyHash *pOldRoot;
  const ProllyHash *pNewRoot;
  struct TableEntry *pOldMaster;
  struct TableEntry *pNewMaster;
  u8 flags;
  int changed;
  int oldHas;
  int newHas;
  int rc;

  if( zFilter && strcmp(zFilter, "dolt_schemas")!=0 ) return SQLITE_OK;

  memset(&emptyRoot, 0, sizeof(emptyRoot));
  pOldMaster = doltliteFindTableByNumber(aFrom, nFrom, 1);
  pNewMaster = doltliteFindTableByNumber(aTo, nTo, 1);
  if( !pOldMaster && !pNewMaster ) return SQLITE_OK;

  pOldRoot = pOldMaster ? &pOldMaster->root : &emptyRoot;
  pNewRoot = pNewMaster ? &pNewMaster->root : &emptyRoot;
  flags = pNewMaster ? pNewMaster->flags : pOldMaster->flags;

  rc = doltliteMasterViewTriggerRowsDiffer(
      db, pOldRoot, pNewRoot, flags, &changed);
  if( rc!=SQLITE_OK || !changed ) return rc;

  rc = statusSchemaHasViewOrTrigger(db, pOldRoot, flags, &oldHas);
  if( rc!=SQLITE_OK ) return rc;
  rc = statusSchemaHasViewOrTrigger(db, pNewRoot, flags, &newHas);
  if( rc!=SQLITE_OK ) return rc;
  if( !oldHas && newHas ){
    if( staged==0 ){
      int ignored = 0;
      char *zIgnErr = 0;
      int irc = statusCheckIgnoreObject(db, "dolt_schemas", &ignored, &zIgnErr);
      if( irc==SQLITE_CONSTRAINT ){
        sqlite3_free(pCur->base.pVtab->zErrMsg);
        pCur->base.pVtab->zErrMsg = zIgnErr;
        return SQLITE_ERROR;
      }
      sqlite3_free(zIgnErr);
      if( irc!=SQLITE_OK ) return irc;
      if( ignored ) return SQLITE_OK;
    }
    return addRow(pCur, "dolt_schemas", staged, "new table");
  }
  if( oldHas && !newHas ){
    return addRow(pCur, "dolt_schemas", staged, "deleted");
  }
  return addRow(pCur, "dolt_schemas", staged, "modified");
}

static int statusRowExists(
  DoltliteStatusCursor *pCur,
  const char *zName,
  int staged
){
  int i;
  for(i=0; i<pCur->nRows; i++){
    if( pCur->aRows[i].staged==staged
     && pCur->aRows[i].zName
     && strcmp(pCur->aRows[i].zName, zName)==0 ){
      return 1;
    }
  }
  return 0;
}

typedef struct StatusConflictCtx StatusConflictCtx;
struct StatusConflictCtx {
  DoltliteStatusCursor *pCur;
  const char *zFilter;
};

static int statusReplaceTableRows(
  DoltliteStatusCursor *pCur,
  const char *zTable,
  const char *zStatus
){
  int i, j;
  for(i=j=0; i<pCur->nRows; i++){
    if( pCur->aRows[i].zName
     && sqlite3_stricmp(pCur->aRows[i].zName, zTable)==0 ){
      sqlite3_free(pCur->aRows[i].zName);
      continue;
    }
    pCur->aRows[j++] = pCur->aRows[i];
  }
  pCur->nRows = j;
  return addRow(pCur, zTable, 0, zStatus);
}

static int statusAddConflict(void *pArg, const char *zTable, int nConflicts){
  StatusConflictCtx *p = (StatusConflictCtx*)pArg;
  if( p->zFilter && sqlite3_stricmp(p->zFilter, zTable)!=0 ) return SQLITE_OK;
  if( nConflicts>0 ) return addRow(p->pCur, zTable, 0, "conflict");
  return statusReplaceTableRows(p->pCur, zTable, "schema conflict");
}

/* A table holding constraint violations is reported once, unstaged, as a
** constraint violation, in place of its staged and unstaged changes. */
static int statusAddConstraintViolation(void *pArg, const char *zTable,
                                        int nRows){
  StatusConflictCtx *p = (StatusConflictCtx*)pArg;
  (void)nRows;
  if( p->zFilter && sqlite3_stricmp(p->zFilter, zTable)!=0 ) return SQLITE_OK;
  return statusReplaceTableRows(p->pCur, zTable, "constraint violation");
}

static int statusMaybeAddParentSchemaChange(
  DoltliteStatusCursor *pCur,
  const char *zParent,
  int staged,
  const char *zFilter
){
  if( !zParent ) return SQLITE_OK;
  if( zFilter && strcmp(zFilter, zParent)!=0 ) return SQLITE_OK;
  if( statusRowExists(pCur, zParent, staged) ) return SQLITE_OK;
  return addRow(pCur, zParent, staged, "modified");
}

static int statusIndexNamesMatchAcrossRename(
  const char *zNameA, const char *zTblA,
  const char *zNameB, const char *zTblB
){
  static const char zPre[] = "sqlite_autoindex_";
  const int nPre = 17;
  size_t nTblA, nTblB;
  if( !zNameA || !zNameB ) return 0;
  if( strcmp(zNameA, zNameB)==0 ) return 1;
  if( !zTblA || !zTblB ) return 0;
  if( strncmp(zNameA, zPre, nPre)!=0 || strncmp(zNameB, zPre, nPre)!=0 ){
    return 0;
  }
  nTblA = strlen(zTblA);
  nTblB = strlen(zTblB);
  if( strncmp(zNameA+nPre, zTblA, nTblA)!=0 || zNameA[nPre+nTblA]!='_' ){
    return 0;
  }
  if( strncmp(zNameB+nPre, zTblB, nTblB)!=0 || zNameB[nPre+nTblB]!='_' ){
    return 0;
  }
  return strcmp(zNameA+nPre+nTblA, zNameB+nPre+nTblB)==0;
}

/* Index identity across a rename is the name set; exact-SQL sees a rename
** as two changes because tbl_name/SQL are rewritten. Clustered PK
** sqlite_autoindex_<table>_N follows the table name, so match on N. */
static int statusIndexNameSetsMatch(
  SchemaEntry *aA, int nA, const char *zTblA,
  SchemaEntry *aB, int nB, const char *zTblB
){
  int i, j, nACount = 0, nBCount = 0;
  for(i=0; i<nA; i++){
    if( !aA[i].zType || strcmp(aA[i].zType, "index")!=0
     || !aA[i].zTblName || strcmp(aA[i].zTblName, zTblA)!=0 ){
      continue;
    }
    nACount++;
    for(j=0; j<nB; j++){
      if( aB[j].zType && strcmp(aB[j].zType, "index")==0
       && aB[j].zTblName && strcmp(aB[j].zTblName, zTblB)==0
       && statusIndexNamesMatchAcrossRename(aA[i].zName, zTblA,
                                            aB[j].zName, zTblB) ){
        break;
      }
    }
    if( j==nB ) return 0;
  }
  for(j=0; j<nB; j++){
    if( aB[j].zType && strcmp(aB[j].zType, "index")==0
     && aB[j].zTblName && strcmp(aB[j].zTblName, zTblB)==0 ){
      nBCount++;
    }
  }
  return nACount==nBCount;
}

/* An index root is part of its table's content, so a rebuilt or diverging
** index reads as the parent table being modified. Index catalog entries carry
** no name; the schema row's root page pairs a name with its entry. */
static int statusIndexRootFor(
  SchemaEntry *aSchema, int nSchema,
  struct TableEntry *aEnt, int nEnt,
  const char *zTable, const char *zIndex,
  ProllyHash *pOut,
  int *pFound
){
  int i, j;
  *pFound = 0;
  memset(pOut, 0, sizeof(*pOut));
  for(i=0; i<nSchema; i++){
    if( !aSchema[i].zType || strcmp(aSchema[i].zType, "index")!=0 ) continue;
    if( !aSchema[i].zTblName || strcmp(aSchema[i].zTblName, zTable)!=0 ) continue;
    if( !aSchema[i].zName || strcmp(aSchema[i].zName, zIndex)!=0 ) continue;
    for(j=0; j<nEnt; j++){
      if( aEnt[j].iTable==aSchema[i].iRootpage ){
        memcpy(pOut, &aEnt[j].root, sizeof(ProllyHash));
        *pFound = 1;
        return 1;
      }
    }
    return 1;
  }
  return 0;
}

static int statusIndexRootsDifferForTable(
  SchemaEntry *aFrom, int nFrom,
  struct TableEntry *aFromEnt, int nFromEnt,
  const char *zTblFrom,
  SchemaEntry *aTo, int nTo,
  struct TableEntry *aToEnt, int nToEnt,
  const char *zTblTo
){
  int i;
  for(i=0; i<nFrom; i++){
    ProllyHash fromRoot, toRoot;
    int haveFrom = 0, haveTo = 0;
    if( !aFrom[i].zType || strcmp(aFrom[i].zType, "index")!=0 ) continue;
    if( !aFrom[i].zTblName || strcmp(aFrom[i].zTblName, zTblFrom)!=0 ) continue;
    if( !aFrom[i].zName ) continue;
    if( !statusIndexRootFor(aFrom, nFrom, aFromEnt, nFromEnt,
                            zTblFrom, aFrom[i].zName, &fromRoot, &haveFrom) ){
      continue;
    }
    if( !statusIndexRootFor(aTo, nTo, aToEnt, nToEnt,
                            zTblTo, aFrom[i].zName, &toRoot, &haveTo) ){
      /* The index itself came or went; the name-set check owns that. */
      continue;
    }
    if( !haveFrom || !haveTo ) continue;
    if( prollyHashCompare(&fromRoot, &toRoot)!=0 ) return 1;
  }
  return 0;
}

static int statusHideRebasePlan(sqlite3 *db, const char *zName);

/* The index schema rows of one catalog, grouped by table name (ASCII
** case-insensitive) and in schema order within a table, so the per-table
** comparisons read one table's rows instead of the whole schema. */
typedef struct StatusIndexRows StatusIndexRows;
struct StatusIndexRows {
  SchemaEntry *a;
  int *aPos;
  int n;
};

typedef struct StatusIndexKey StatusIndexKey;
struct StatusIndexKey {
  const char *zTbl;
  int iPos;
};

static int statusIndexKeyCmp(const void *pA, const void *pB){
  const StatusIndexKey *a = (const StatusIndexKey*)pA;
  const StatusIndexKey *b = (const StatusIndexKey*)pB;
  int c = sqlite3_stricmp(a->zTbl, b->zTbl);
  return c ? c : a->iPos - b->iPos;
}

static void statusIndexRowsFree(StatusIndexRows *p){
  sqlite3_free(p->a);
  sqlite3_free(p->aPos);
  memset(p, 0, sizeof(*p));
}

static int statusIndexRowsInit(
  StatusIndexRows *p,
  const SchemaEntry *aSchema, int nSchema
){
  StatusIndexKey *aKey;
  int i, n = 0;
  memset(p, 0, sizeof(*p));
  for(i=0; i<nSchema; i++){
    if( aSchema[i].zType && strcmp(aSchema[i].zType, "index")==0
     && aSchema[i].zTblName ){
      n++;
    }
  }
  if( n==0 ) return SQLITE_OK;
  aKey = sqlite3_malloc64((sqlite3_uint64)n * sizeof(StatusIndexKey));
  p->a = sqlite3_malloc64((sqlite3_uint64)n * sizeof(SchemaEntry));
  p->aPos = sqlite3_malloc64((sqlite3_uint64)n * sizeof(int));
  if( !aKey || !p->a || !p->aPos ){
    sqlite3_free(aKey);
    statusIndexRowsFree(p);
    return SQLITE_NOMEM;
  }
  n = 0;
  for(i=0; i<nSchema; i++){
    if( aSchema[i].zType && strcmp(aSchema[i].zType, "index")==0
     && aSchema[i].zTblName ){
      aKey[n].zTbl = aSchema[i].zTblName;
      aKey[n].iPos = i;
      n++;
    }
  }
  qsort(aKey, (size_t)n, sizeof(StatusIndexKey), statusIndexKeyCmp);
  for(i=0; i<n; i++){
    p->a[i] = aSchema[aKey[i].iPos];
    p->aPos[i] = aKey[i].iPos;
  }
  p->n = n;
  sqlite3_free(aKey);
  return SQLITE_OK;
}

static int statusIndexRowsFor(
  const StatusIndexRows *p,
  const char *zTbl,
  SchemaEntry **pa,
  int **paPos
){
  int lo = 0, hi = p->n, n = 0;
  while( lo<hi ){
    int mid = lo + (hi - lo)/2;
    if( sqlite3_stricmp(p->a[mid].zTblName, zTbl)<0 ){
      lo = mid + 1;
    }else{
      hi = mid;
    }
  }
  while( lo+n<p->n && sqlite3_stricmp(p->a[lo+n].zTblName, zTbl)==0 ) n++;
  *pa = p->a ? &p->a[lo] : 0;
  if( paPos ) *paPos = p->aPos ? &p->aPos[lo] : 0;
  return n;
}

static int statusIndexTableSeenBefore(
  const SchemaEntry *a, const int *aPos, int n,
  const char *zTbl, int iBefore
){
  int i;
  for(i=0; i<n && aPos[i]<iBefore; i++){
    /* Autoindex rows are never compared, so they cannot stand in for the
    ** table's first compared row. */
    if( a[i].zName && strncmp(a[i].zName, "sqlite_autoindex_", 17)==0 ){
      continue;
    }
    if( strcmp(a[i].zTblName, zTbl)==0 ) return 1;
  }
  return 0;
}

static int statusCompareIndexSchemaObjects(
  DoltliteStatusCursor *pCur,
  sqlite3 *db,
  SchemaEntry *aFrom, int nFrom,
  SchemaEntry *aTo, int nTo,
  const SchemaEntry *aFromVtab, int nFromVtab,
  const SchemaEntry *aToVtab, int nToVtab,
  struct TableEntry *aFromEnt, int nFromEnt,
  struct TableEntry *aToEnt, int nToEnt,
  int staged,
  const char *zFilter
){
  int i;
  int rc;
  StatusIndexRows fromRows, toRows;

  memset(&toRows, 0, sizeof(toRows));
  rc = statusIndexRowsInit(&fromRows, aFrom, nFrom);
  if( rc!=SQLITE_OK ) return rc;
  rc = statusIndexRowsInit(&toRows, aTo, nTo);
  if( rc!=SQLITE_OK ) goto index_schema_done;

  /* One comparison per parent table; rename pairs attribute changes to the new name. */
  for(i=0; i<nFrom+nTo; i++){
    const SchemaEntry *pRow = i<nFrom ? &aFrom[i] : &aTo[i-nFrom];
    SchemaEntry *aF, *aT, *aMate;
    int *aFPos, *aTPos;
    int nF, nT, nMate;
    struct TableEntry *pFromEnt;
    struct TableEntry *pToEnt;
    struct TableEntry *pMate = 0;
    if( !pRow->zType || strcmp(pRow->zType, "index")!=0
     || !pRow->zTblName ){
      continue;
    }
    if( pRow->zName && strncmp(pRow->zName, "sqlite_autoindex_", 17)==0 ){
      continue;
    }
    if( doltliteFindShadowOwner(db, aToVtab, nToVtab, pRow->zTblName)
     || doltliteFindShadowOwner(db, aFromVtab, nFromVtab, pRow->zTblName) ){
      continue;
    }
    nF = statusIndexRowsFor(&fromRows, pRow->zTblName, &aF, &aFPos);
    nT = statusIndexRowsFor(&toRows, pRow->zTblName, &aT, &aTPos);
    if( statusIndexTableSeenBefore(aF, aFPos, nF, pRow->zTblName,
                                   i<nFrom ? i : nFrom)
     || (i>=nFrom && statusIndexTableSeenBefore(aT, aTPos, nT,
                                                pRow->zTblName, i-nFrom)) ){
      continue;
    }
    if( statusHideRebasePlan(db, pRow->zTblName) ) continue;
    pFromEnt = doltliteFindTableByName(aFromEnt, nFromEnt, pRow->zTblName);
    pToEnt = doltliteFindTableByName(aToEnt, nToEnt, pRow->zTblName);
    if( pFromEnt && !pToEnt ){
      rc = doltliteCatalogRenameMate(db,
                                     STATUS_BASE(pCur, aFromEnt, nFromEnt),
                                     aFromEnt, nFromEnt, aToEnt, nToEnt,
                                     pFromEnt, 1, &pMate);
      if( rc!=SQLITE_OK ) goto index_schema_done;
      if( pMate ){
        nMate = statusIndexRowsFor(&toRows, pMate->zName, &aMate, 0);
        if( !statusIndexNameSetsMatch(aF, nF, pRow->zTblName,
                                      aMate, nMate, pMate->zName) ){
          rc = statusMaybeAddParentSchemaChange(pCur, pMate->zName,
                                                staged, zFilter);
          if( rc!=SQLITE_OK ) goto index_schema_done;
        }
        continue;
      }
    }else if( pToEnt && !pFromEnt ){
      rc = doltliteCatalogRenameMate(db,
                                     STATUS_BASE(pCur, aFromEnt, nFromEnt),
                                     aFromEnt, nFromEnt, aToEnt, nToEnt,
                                     pToEnt, 0, &pMate);
      if( rc!=SQLITE_OK ) goto index_schema_done;
      if( pMate ){
        nMate = statusIndexRowsFor(&fromRows, pMate->zName, &aMate, 0);
        if( !statusIndexNameSetsMatch(aMate, nMate, pMate->zName,
                                      aT, nT, pRow->zTblName) ){
          rc = statusMaybeAddParentSchemaChange(pCur, pRow->zTblName,
                                                staged, zFilter);
          if( rc!=SQLITE_OK ) goto index_schema_done;
        }
        continue;
      }
    }
    if( !staged && !pFromEnt && pToEnt ){
      int ignored = 0;
      char *zIgnErr = 0;
      rc = statusCheckIgnoreObject(db, pRow->zTblName,
                                   &ignored, &zIgnErr);
      if( rc==SQLITE_CONSTRAINT ){
        sqlite3_free(pCur->base.pVtab->zErrMsg);
        pCur->base.pVtab->zErrMsg = zIgnErr;
        rc = SQLITE_ERROR;
        goto index_schema_done;
      }
      sqlite3_free(zIgnErr);
      if( rc!=SQLITE_OK ) goto index_schema_done;
      if( ignored ) continue;
    }
    if( doltliteIndexSchemaRowsDifferForTable(aF, nF, aT, nT, pRow->zTblName)
     || statusIndexRootsDifferForTable(aF, nF, aFromEnt, nFromEnt,
                                       pRow->zTblName,
                                       aT, nT, aToEnt, nToEnt,
                                       pRow->zTblName) ){
      rc = statusMaybeAddParentSchemaChange(pCur, pRow->zTblName,
                                            staged, zFilter);
      if( rc!=SQLITE_OK ) goto index_schema_done;
    }
  }

index_schema_done:
  statusIndexRowsFree(&fromRows);
  statusIndexRowsFree(&toRows);
  return rc;
}

static int statusCompareVtabs(
  DoltliteStatusCursor *pCur,
  sqlite3 *db,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const SchemaEntry *aFromSchema, int nFromSchema,
  const SchemaEntry *aToSchema, int nToSchema,
  int staged,
  const char *zFilter
){
  int i;
  int rc = SQLITE_OK;

  for(i=0; i<nToSchema; i++){
    const SchemaEntry *pFromVtab;
    if( !doltliteSchemaEntryIsVtab(&aToSchema[i]) ) continue;
    if( zFilter && strcmp(aToSchema[i].zName, zFilter)!=0 ) continue;
    pFromVtab = doltliteFindVtabSchemaByName(aFromSchema, nFromSchema,
                                             aToSchema[i].zName);
    if( !pFromVtab ){
      if( staged==0 ){
        int ignored = 0;
        char *zIgnErr = 0;
        int irc = statusCheckIgnoreObject(db, aToSchema[i].zName,
                                          &ignored, &zIgnErr);
        if( irc==SQLITE_CONSTRAINT ){
          sqlite3_free(pCur->base.pVtab->zErrMsg);
          pCur->base.pVtab->zErrMsg = zIgnErr;
          return SQLITE_ERROR;
        }
        sqlite3_free(zIgnErr);
        if( irc!=SQLITE_OK ) return irc;
        if( ignored ) continue;
      }
      rc = addRow(pCur, aToSchema[i].zName, staged, "new table");
      if( rc!=SQLITE_OK ) return rc;
    }else{
      int dataChanged = 0;
      int schemaChanged = 0;
      doltliteVtabCompareShadows(db, pFromVtab, aFrom, nFrom,
                                 &aToSchema[i], aTo, nTo,
                                 &dataChanged, &schemaChanged);
      if( dataChanged || schemaChanged ){
        rc = addRow(pCur, aToSchema[i].zName, staged, "modified");
        if( rc!=SQLITE_OK ) return rc;
      }
    }
  }

  for(i=0; i<nFromSchema; i++){
    if( !doltliteSchemaEntryIsVtab(&aFromSchema[i]) ) continue;
    if( zFilter && strcmp(aFromSchema[i].zName, zFilter)!=0 ) continue;
    if( !doltliteFindVtabSchemaByName(aToSchema, nToSchema,
                                      aFromSchema[i].zName) ){
      rc = addRow(pCur, aFromSchema[i].zName, staged, "deleted");
      if( rc!=SQLITE_OK ) return rc;
    }
  }

  return SQLITE_OK;
}

static int statusLoadLiveTableSql(
  sqlite3 *db,
  const char *zName,
  int *pFound,
  char **pzSql
){
  sqlite3_stmt *pStmt = 0;
  char *zQuery;
  int rc;

  *pFound = 0;
  *pzSql = 0;
  zQuery = sqlite3_mprintf(
    "SELECT sql FROM main.sqlite_master WHERE type='table' AND tbl_name='%q' COLLATE NOCASE",
    zName
  );
  if( !zQuery ) return SQLITE_NOMEM;
  rc = sqlite3_prepare_v2(db, zQuery, -1, &pStmt, 0);
  sqlite3_free(zQuery);
  if( rc!=SQLITE_OK ) return rc;
  if( sqlite3_step(pStmt)==SQLITE_ROW ){
    const unsigned char *zSql = sqlite3_column_text(pStmt, 0);
    *pFound = 1;
    if( zSql ){
      *pzSql = sqlite3_mprintf("%s", zSql);
      if( !*pzSql ){
        sqlite3_finalize(pStmt);
        return SQLITE_NOMEM;
      }
    }
  }
  sqlite3_finalize(pStmt);
  return SQLITE_OK;
}

static int statusSchemaHashMatchesRename(
  const ProllyHash *pOldSchemaHash,
  const char *zCurrentSql,
  const char *zOldName,
  int *pMatch
){
  static const char *azFmt[] = {
    "CREATE TABLE %w%s",
    "CREATE TABLE \"%w\"%s",
    "CREATE TABLE `%w`%s",
    "CREATE TABLE [%w]%s"
  };
  char *zCanon;
  char *zNorm;
  const char *zParen;
  int i;

  *pMatch = 0;
  if( !pOldSchemaHash || !zCurrentSql || !zOldName ) return SQLITE_OK;

  zCanon = doltliteCanonicalizeSchemaSql(zCurrentSql, zOldName);
  if( !zCanon ) return SQLITE_NOMEM;
  {
    ProllyHash h;
    prollyHashCompute(zCanon, (int)strlen(zCanon), &h);
    sqlite3_free(zCanon);
    if( prollyHashCompare(&h, pOldSchemaHash)==0 ){
      *pMatch = 1;
      return SQLITE_OK;
    }
  }

  /* Also handle DDL with comments or extra whitespace between CREATE and TABLE
  ** by normalizing first so doltliteCanonicalizeSchemaSql rewrites the name. */
  zNorm = doltliteCanonicalizeSchemaSql(zCurrentSql, 0);
  if( !zNorm ) return SQLITE_NOMEM;
  zCanon = doltliteCanonicalizeSchemaSql(zNorm, zOldName);
  sqlite3_free(zNorm);
  if( !zCanon ) return SQLITE_NOMEM;
  {
    ProllyHash h;
    prollyHashCompute(zCanon, (int)strlen(zCanon), &h);
    sqlite3_free(zCanon);
    if( prollyHashCompare(&h, pOldSchemaHash)==0 ){
      *pMatch = 1;
      return SQLITE_OK;
    }
  }

  zParen = strchr(zCurrentSql, '(');
  if( !zParen ) return SQLITE_OK;

  for(i=0; i<(int)(sizeof(azFmt)/sizeof(azFmt[0])); i++){
    char *zCandidate = sqlite3_mprintf(azFmt[i], zOldName, zParen);
    if( !zCandidate ) return SQLITE_NOMEM;
    {
      ProllyHash h;
      prollyHashCompute(zCandidate, (int)strlen(zCandidate), &h);
      sqlite3_free(zCandidate);
      if( prollyHashCompare(&h, pOldSchemaHash)==0 ){
        *pMatch = 1;
        return SQLITE_OK;
      }
    }
  }
  return SQLITE_OK;
}

static int statusRootsMatchRename(
  sqlite3 *db,
  const struct TableEntry *pOld,
  const struct TableEntry *pNew,
  int *pShared
){
  ChunkStore *cs;
  ProllyCache *cache;
  ProllyCursor curOld, curNew;
  int rc, res, keysEqual = 1;

  *pShared = 0;
  if( !pOld || !pNew ) return SQLITE_OK;
  if( prollyHashIsEmpty(&pOld->root) || prollyHashIsEmpty(&pNew->root) ){
    return SQLITE_OK;
  }

  cs = doltliteGetChunkStore(db);
  cache = doltliteGetCache(db);
  if( !cs || !cache ) return SQLITE_ERROR;

  prollyCursorInit(&curOld, cs, cache, &pOld->root, pOld->flags);
  prollyCursorInit(&curNew, cs, cache, &pNew->root, pNew->flags);
  rc = prollyCursorFirst(&curOld, &res);
  if( rc==SQLITE_OK ) rc = prollyCursorFirst(&curNew, &res);
  while( rc==SQLITE_OK && prollyCursorIsValid(&curOld)
                      && prollyCursorIsValid(&curNew) ){
    const u8 *pOldKey, *pNewKey;
    int nOldKey, nNewKey, cmp;
    prollyCursorKey(&curOld, &pOldKey, &nOldKey);
    prollyCursorKey(&curNew, &pNewKey, &nNewKey);
    cmp = prollyKeyCmp(pOldKey, nOldKey, pNewKey, nNewKey);
    if( cmp!=0 ) keysEqual = 0;
    if( cmp==0 ){
      const u8 *pOldVal, *pNewVal;
      int nOldVal, nNewVal;
      prollyCursorValue(&curOld, &pOldVal, &nOldVal);
      prollyCursorValue(&curNew, &pNewVal, &nNewVal);
      rc = prollyValuesEqual(pOldVal, nOldVal, pNewVal, nNewVal, pShared);
      if( rc!=SQLITE_OK || *pShared ) break;
    }
    if( cmp<=0 ) rc = prollyCursorNext(&curOld);
    if( rc==SQLITE_OK && cmp>=0 ) rc = prollyCursorNext(&curNew);
  }
  if( rc==SQLITE_OK && keysEqual && !prollyCursorIsValid(&curOld)
                                && !prollyCursorIsValid(&curNew) ){
    *pShared = 1;
  }
  prollyCursorClose(&curOld);
  prollyCursorClose(&curNew);
  return rc;
}

/* The to-side table's CREATE text as that catalog stores it, so a pair
** between two commits does not depend on the live schema. */
static int statusCatalogTableSql(
  sqlite3 *db,
  const StatusCatalogIndex *pIdx,
  const char *zName,
  int *pFound,
  char **pzSql
){
  struct TableEntry *pMaster = statusCatalogFindNumber(pIdx, 1);
  SchemaEntry e;
  int found = 0;
  int rc;
  *pFound = 0;
  *pzSql = 0;
  if( !pMaster || prollyHashIsEmpty(&pMaster->root) ) return SQLITE_OK;
  rc = loadSchemaEntryFromMaster(doltliteGetChunkStore(db), doltliteGetCache(db),
      &pMaster->root, pMaster->flags, zName, &e, &found);
  if( rc!=SQLITE_OK ) return rc;
  if( found && e.zType && strcmp(e.zType, "table")==0 && e.zSql ){
    *pFound = 1;
    *pzSql = e.zSql;
    e.zSql = 0;
  }
  clearSchemaEntry(&e);
  return SQLITE_OK;
}

/* Like isRenamePair but without the same-number gate. EMPTY roots compare
** equal without being the same object, so emptiness uses schema comparison. */
static int isRenamePairContent(
  sqlite3 *db,
  const StatusCatalogIndex *pFromIdx,
  const StatusCatalogIndex *pToIdx,
  const struct TableEntry *pA,
  const struct TableEntry *pB,
  int *pMatch
){
  int rc;
  int foundSql = 0;
  int shared = 0;
  char *zSql = 0;

  int rootsEqual;
  int schemaAgrees = 0;

  *pMatch = 0;
  if( !pA->zName || !pB->zName ) return SQLITE_OK;
  if( strcmp(pA->zName, pB->zName)==0 ) return SQLITE_OK;
  if( statusCatalogFindName(pFromIdx, pB->zName)!=0 ) return SQLITE_OK;
  if( statusCatalogFindName(pToIdx, pA->zName)!=0 ) return SQLITE_OK;

  rootsEqual = !prollyHashIsEmpty(&pA->root)
            && prollyHashCompare(&pA->root, &pB->root)==0;

  rc = statusCatalogTableSql(db, pToIdx, pB->zName, &foundSql, &zSql);
  if( rc!=SQLITE_OK ) goto content_done;
  if( foundSql && zSql ){
    rc = statusSchemaHashMatchesRename(&pA->schemaHash, zSql, pA->zName,
                                       &schemaAgrees);
    if( rc!=SQLITE_OK ) goto content_done;
    goto content_check;
  }
  sqlite3_free(zSql);
  zSql = 0;

  /* Only one of the two names is live, and which one depends on the
  ** direction of the range, so try the new name and then the old. */
  rc = statusLoadLiveTableSql(db, pB->zName, &foundSql, &zSql);
  if( rc!=SQLITE_OK ) goto content_done;
  if( foundSql && zSql ){
    rc = statusSchemaHashMatchesRename(&pA->schemaHash, zSql, pA->zName,
                                       &schemaAgrees);
    if( rc!=SQLITE_OK ) goto content_done;
  }else{
    sqlite3_free(zSql);
    zSql = 0;
    rc = statusLoadLiveTableSql(db, pA->zName, &foundSql, &zSql);
    if( rc!=SQLITE_OK ) goto content_done;
    if( foundSql && zSql ){
      rc = statusSchemaHashMatchesRename(&pB->schemaHash, zSql, pB->zName,
                                         &schemaAgrees);
      if( rc!=SQLITE_OK ) goto content_done;
    }
  }
content_check:
  if( foundSql && zSql ){
    /* Equal roots cannot tell a rename from an unrelated table that happens
    ** to hold the same rows; the schema is what separates them. */
    if( !schemaAgrees ) goto content_done;
    if( rootsEqual
     || (prollyHashIsEmpty(&pA->root) && prollyHashIsEmpty(&pB->root)) ){
      shared = 1;
    }else{
      rc = statusRootsMatchRename(db, pA, pB, &shared);
    }
    if( rc==SQLITE_OK && shared ) *pMatch = 1;
  }else if( rootsEqual ){
    /* Neither name is live, so the rows are the only evidence left. */
    *pMatch = 1;
  }

content_done:
  sqlite3_free(zSql);
  return rc;
}

static int isRenamePair(
  sqlite3 *db,
  const StatusCatalogIndex *pFromIdx,
  const StatusCatalogIndex *pToIdx,
  const struct TableEntry *pA,
  const struct TableEntry *pB,
  int *pMatch
){
  *pMatch = 0;
  if( statusRenameNumber(pA)!=statusRenameNumber(pB) ) return SQLITE_OK;
  return isRenamePairContent(db, pFromIdx, pToIdx, pA, pB, pMatch);
}

/* True if another new to-side table has the same non-empty content: the
** rename pairing cannot choose. A table the base commit already holds,
** unchanged under that name, is not new, so it cannot be a rename's other
** half; the base is not the from side when that is the staged catalog, where
** a staged new table is still new. From-side duplicates and empty tables do
** not contest.
** A same-number rename's new half is spoken for. Staging is ignored so staging
** one of two identical new tables cannot steal the dropped identity. */
static int renameMateIsContested(
  const struct TableEntry *aBase, int nBase,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const struct TableEntry *pFrom,
  const struct TableEntry *pTo
){
  int i, j;
  if( prollyHashIsEmpty(&pFrom->root) ) return 0;
  for(i=0; i<nTo; i++){
    int spokenFor = 0;
    if( &aTo[i]==pTo || aTo[i].iTable<=1 || !aTo[i].zName ) continue;
    if( pFrom->zName && strcmp(aTo[i].zName, pFrom->zName)==0 ) continue;
    if( prollyHashCompare(&aTo[i].root, &pFrom->root)!=0 ) continue;
    for(j=0; j<nBase; j++){
      if( aBase[j].zName && strcmp(aBase[j].zName, aTo[i].zName)==0
       && prollyHashCompare(&aBase[j].root, &aTo[i].root)==0 ){
        break;
      }
    }
    if( j<nBase ) continue;
    if( doltliteFindTableByName(aFrom, nFrom, aTo[i].zName) ) return 1;
    for(j=0; j<nFrom; j++){
      if( statusRenameNumber(&aFrom[j])==statusRenameNumber(&aTo[i])
       && aFrom[j].zName
       && strcmp(aFrom[j].zName, aTo[i].zName)!=0
       && !doltliteFindTableByName(aTo, nTo, aFrom[j].zName)
       && prollyHashCompare(&aFrom[j].root, &aTo[i].root)==0 ){
        spokenFor = 1;
        break;
      }
    }
    if( !spokenFor ) return 1;
  }
  return 0;
}

/* Rename mate using the same pairing dolt_status renders. */
int doltliteCatalogRenameMate(
  sqlite3 *db,
  const struct TableEntry *aBase, int nBase,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const struct TableEntry *pKnown,
  int bKnownIsFrom,
  struct TableEntry **ppMate
){
  StatusCatalogIndex fromIdx, toIdx;
  struct TableEntry *pMate;
  int rc;

  *ppMate = 0;
  if( !pKnown->zName || pKnown->iTable<=1 ) return SQLITE_OK;
  rc = statusCatalogIndexInit(&fromIdx, aFrom, nFrom);
  if( rc!=SQLITE_OK ) return rc;
  rc = statusCatalogIndexInit(&toIdx, aTo, nTo);
  if( rc!=SQLITE_OK ){
    statusCatalogIndexFree(&fromIdx);
    return rc;
  }
  pMate = statusCatalogFindNumber(bKnownIsFrom ? &toIdx : &fromIdx,
                                  statusRenameNumber(pKnown));
  if( pMate ){
    const struct TableEntry *pA = bKnownIsFrom ? pKnown : pMate;
    const struct TableEntry *pB = bKnownIsFrom ? pMate : pKnown;
    int isPair = 0;
    rc = isRenamePair(db, &fromIdx, &toIdx, pA, pB, &isPair);
    if( rc!=SQLITE_OK ) goto rename_done;
    if( !isPair ) pMate = 0;
  }
  if( !pMate ){
    /* Number lookup misses order-shifting renames; scan by content, require uniqueness. */
    struct TableEntry *aOther = bKnownIsFrom ? aTo : aFrom;
    int nOther = bKnownIsFrom ? nTo : nFrom;
    int i;
    for(i=0; i<nOther; i++){
      const struct TableEntry *pA = bKnownIsFrom ? pKnown : &aOther[i];
      const struct TableEntry *pB = bKnownIsFrom ? &aOther[i] : pKnown;
      int isPair = 0;
      if( aOther[i].iTable<=1 || !aOther[i].zName ) continue;
      rc = isRenamePairContent(
          db, &fromIdx, &toIdx, pA, pB, &isPair);
      if( rc!=SQLITE_OK ) goto rename_done;
      if( !isPair ) continue;
      {
        struct TableEntry *pNumberMate = statusCatalogFindNumber(
            bKnownIsFrom ? &fromIdx : &toIdx, statusRenameNumber(&aOther[i]));
        if( pNumberMate && pNumberMate!=pKnown ){
          const struct TableEntry *pF = bKnownIsFrom ? pNumberMate : pA;
          const struct TableEntry *pT = bKnownIsFrom ? pB : pNumberMate;
          int isNumberPair = 0;
          rc = isRenamePair(db, &fromIdx, &toIdx, pF, pT, &isNumberPair);
          if( rc!=SQLITE_OK ) goto rename_done;
          if( isNumberPair ) continue;
        }
      }
      if( pMate ){
        pMate = 0;
        break;
      }
      pMate = &aOther[i];
    }
  }
  if( pMate ){
    const struct TableEntry *pF = bKnownIsFrom ? pKnown : pMate;
    const struct TableEntry *pT = bKnownIsFrom ? pMate : pKnown;
    if( renameMateIsContested(aBase, nBase, aFrom, nFrom, aTo, nTo, pF, pT) ){
      pMate = 0;
    }
  }
rename_done:
  statusCatalogIndexFree(&fromIdx);
  statusCatalogIndexFree(&toIdx);
  if( rc==SQLITE_OK ) *ppMate = pMate;
  return rc;
}

/* The plan table is not a user change. A user table of the same name on
** another branch still shows up. */
static int statusHideRebasePlan(sqlite3 *db, const char *zName){
  if( !zName || sqlite3_stricmp(zName, "dolt_rebase")!=0 ) return 0;
  return doltliteSessionOnRebasePlan(db);
}

static int compareCatalogs(
  DoltliteStatusCursor *pCur, sqlite3 *db,
  const ProllyHash *pFromCat, const ProllyHash *pToCat,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  int staged
){
  int i, j, rc;
  StatusCatalogIndex fromIdx;
  StatusCatalogIndex toIdx;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry *aFromSchema = 0;
  SchemaEntry *aToSchema = 0;
  int nFromSchema = 0;
  int nToSchema = 0;
  SchemaEntry *aFromVtab = 0;
  SchemaEntry *aToVtab = 0;
  int nFromVtab = 0;
  int nToVtab = 0;

  #define DOLT_STATUS_RENAME_CAP 4096
  unsigned char fromHandled[DOLT_STATUS_RENAME_CAP] = {0};
  unsigned char toHandled[DOLT_STATUS_RENAME_CAP] = {0};
  int useRename = (nFrom <= DOLT_STATUS_RENAME_CAP && nTo <= DOLT_STATUS_RENAME_CAP);

  memset(&fromIdx, 0, sizeof(fromIdx));
  memset(&toIdx, 0, sizeof(toIdx));
  if( cs && pCache ){
    rc = loadSchemaFromCatalog(db, cs, pCache, pFromCat,
                               &aFromSchema, &nFromSchema);
    if( rc!=SQLITE_OK ) goto compare_done;
    rc = loadSchemaFromCatalog(db, cs, pCache, pToCat,
                               &aToSchema, &nToSchema);
    if( rc!=SQLITE_OK ) goto compare_done;
  }
  rc = doltliteSchemaVtabView(aFromSchema, nFromSchema, &aFromVtab, &nFromVtab);
  if( rc!=SQLITE_OK ) goto compare_done;
  rc = doltliteSchemaVtabView(aToSchema, nToSchema, &aToVtab, &nToVtab);
  if( rc!=SQLITE_OK ) goto compare_done;

  rc = statusCatalogIndexInit(&fromIdx, aFrom, nFrom);
  if( rc!=SQLITE_OK ) goto compare_done;
  rc = statusCatalogIndexInit(&toIdx, aTo, nTo);
  if( rc!=SQLITE_OK ) goto compare_done;

  if( useRename ){
    for(i=0; i<nFrom; i++){
      struct TableEntry *pTo;
      int isPair = 0;
      if( aFrom[i].iTable<=1 || fromHandled[i] ) continue;
      if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, aFrom[i].zName) ){
        continue;
      }
      pTo = statusCatalogFindNumber(&toIdx, statusRenameNumber(&aFrom[i]));
      if( !pTo ) continue;
      j = (int)(pTo - aTo);
      if( j<0 || j>=nTo || toHandled[j] || pTo->iTable<=1 ) continue;
      if( doltliteFindShadowOwner(db, aToVtab, nToVtab, pTo->zName) ){
        continue;
      }
      rc = isRenamePair(
          db, &fromIdx, &toIdx, &aFrom[i], pTo, &isPair);
      if( rc!=SQLITE_OK ) goto compare_done;
      if( isPair
       && !renameMateIsContested(STATUS_BASE(pCur, aFrom, nFrom),
                                 aFrom, nFrom, aTo, nTo, &aFrom[i], pTo) ){
        char *zCompound = sqlite3_mprintf("%s -> %s", aFrom[i].zName, pTo->zName);
        if( !zCompound ){ rc = SQLITE_NOMEM; goto compare_done; }
        rc = addRow(pCur, zCompound, staged, "renamed");
        sqlite3_free(zCompound);
        if( rc!=SQLITE_OK ) goto compare_done;
        fromHandled[i] = 1;
        toHandled[j] = 1;
      }
    }
    /* Second pass: order-shifted renames pair by content, unambiguous mate only. */
    for(i=0; i<nFrom; i++){
      int jMate = -1;
      if( aFrom[i].iTable<=1 || fromHandled[i] || !aFrom[i].zName ) continue;
      if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, aFrom[i].zName) ){
        continue;
      }
      if( statusCatalogFindName(&toIdx, aFrom[i].zName) ) continue;
      for(j=0; j<nTo; j++){
        int isPair = 0;
        if( toHandled[j] || aTo[j].iTable<=1 || !aTo[j].zName ) continue;
        if( doltliteFindShadowOwner(db, aToVtab, nToVtab, aTo[j].zName) ){
          continue;
        }
        rc = isRenamePairContent(
            db, &fromIdx, &toIdx, &aFrom[i], &aTo[j], &isPair);
        if( rc!=SQLITE_OK ) goto compare_done;
        if( !isPair ) continue;
        if( jMate>=0 ){
          jMate = -1;
          break;
        }
        jMate = j;
      }
      if( jMate>=0
       && renameMateIsContested(STATUS_BASE(pCur, aFrom, nFrom),
                                aFrom, nFrom, aTo, nTo,
                                &aFrom[i], &aTo[jMate]) ){
        jMate = -1;
      }
      if( jMate>=0 ){
        int k;
        for(k=0; k<nFrom; k++){
          int isPair = 0;
          if( k==i || fromHandled[k] || aFrom[k].iTable<=1 || !aFrom[k].zName ){
            continue;
          }
          if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, aFrom[k].zName) ){
            continue;
          }
          if( statusCatalogFindName(&toIdx, aFrom[k].zName) ) continue;
          rc = isRenamePairContent(
              db, &fromIdx, &toIdx, &aFrom[k], &aTo[jMate], &isPair);
          if( rc!=SQLITE_OK ) goto compare_done;
          if( isPair ){
            jMate = -1;
            break;
          }
        }
      }
      if( jMate>=0 ){
        char *zCompound = sqlite3_mprintf("%s -> %s",
                                          aFrom[i].zName, aTo[jMate].zName);
        if( !zCompound ){ rc = SQLITE_NOMEM; goto compare_done; }
        rc = addRow(pCur, zCompound, staged, "renamed");
        sqlite3_free(zCompound);
        if( rc!=SQLITE_OK ) goto compare_done;
        fromHandled[i] = 1;
        toHandled[jMate] = 1;
      }
    }
  }

  rc = statusCompareDoltSchemas(pCur, db, aFrom, nFrom, aTo, nTo,
                                staged, 0);
  if( rc!=SQLITE_OK ) goto compare_done;

  for(i=0; i<nTo; i++){
    struct TableEntry *pFrom;
    char *zName;
    if(aTo[i].iTable<=1) continue;
    if( useRename && toHandled[i] ) continue;
    pFrom = statusCatalogFindEntry(&fromIdx, &aTo[i]);
    rc = statusTableName(db, &aTo[i], &zName);
    if( rc==SQLITE_NOTFOUND ) continue;
    if( rc!=SQLITE_OK ) goto compare_done;
    if( doltliteFindShadowOwner(db, aToVtab, nToVtab, zName) ){
      sqlite3_free(zName);
      continue;
    }
    if( pFrom && doltliteFindShadowOwner(db, aFromVtab, nFromVtab,
                                         pFrom->zName ? pFrom->zName : zName) ){
      pFrom = 0;
    }
    if( statusHideRebasePlan(db, zName) ){
      sqlite3_free(zName);
      continue;
    }
    if( !staged && strcmp(zName, "sqlite_sequence")==0 ){
      int equal = 0;
      char *zIgnErr = 0;
      rc = statusSequenceTrackedEqual(db, pFrom, &aTo[i],
                                      aFrom, nFrom, &equal, &zIgnErr);
      if( rc==SQLITE_CONSTRAINT ){
        sqlite3_free(pCur->base.pVtab->zErrMsg);
        pCur->base.pVtab->zErrMsg = zIgnErr;
        sqlite3_free(zName);
        rc = SQLITE_ERROR;
        goto compare_done;
      }
      sqlite3_free(zIgnErr);
      if( rc!=SQLITE_OK ){
        sqlite3_free(zName);
        goto compare_done;
      }
      if( equal ){
        sqlite3_free(zName);
        continue;
      }
    }
    if(!pFrom){
      if( staged==0 ){
        int ignored = 0;
        char *zIgnErr = 0;
        int irc = statusCheckIgnoreObject(db, zName, &ignored, &zIgnErr);
        if( irc==SQLITE_CONSTRAINT ){
          if( pCur->base.pVtab->zErrMsg ){
            sqlite3_free(pCur->base.pVtab->zErrMsg);
          }
          pCur->base.pVtab->zErrMsg = zIgnErr;
          sqlite3_free(zName);
          rc = SQLITE_ERROR;
          goto compare_done;
        }
        if( irc!=SQLITE_OK ){
          sqlite3_free(zIgnErr);
          sqlite3_free(zName);
          rc = irc;
          goto compare_done;
        }
        if( ignored ){
          sqlite3_free(zName);
          continue;
        }
      }
      rc = addRow(pCur, zName, staged, "new table");
    }else{
      int bRootChanged =
        prollyHashCompare(&pFrom->root, &aTo[i].root)!=0;
      int bSchemaChanged =
        !prollyHashIsEmpty(&pFrom->schemaHash)
        && !prollyHashIsEmpty(&aTo[i].schemaHash)
        && prollyHashCompare(&pFrom->schemaHash, &aTo[i].schemaHash)!=0;
      rc = SQLITE_OK;
      if( bRootChanged || bSchemaChanged ){
        rc = addRow(pCur, zName, staged, "modified");
      }
    }
    sqlite3_free(zName);
    if( rc!=SQLITE_OK ) goto compare_done;
  }
  for(i=0; i<nFrom; i++){
    struct TableEntry *pTo;
    char *zName;
    if(aFrom[i].iTable<=1) continue;
    if( useRename && fromHandled[i] ) continue;
    pTo = statusCatalogFindEntry(&toIdx, &aFrom[i]);
    if( pTo && doltliteFindShadowOwner(db, aToVtab, nToVtab, pTo->zName) ){
      pTo = 0;
    }
    if( !pTo ){
      rc = statusTableName(db, &aFrom[i], &zName);
      if( rc==SQLITE_NOTFOUND ) continue;
      if( rc!=SQLITE_OK ) goto compare_done;
      if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, zName) ){
        sqlite3_free(zName);
        continue;
      }
      if( statusHideRebasePlan(db, zName) ){
        sqlite3_free(zName);
        continue;
      }
      rc = addRow(pCur, zName, staged, "deleted");
      sqlite3_free(zName);
      if( rc!=SQLITE_OK ) goto compare_done;
    }
  }
  rc = statusCompareVtabs(pCur, db, aFrom, nFrom, aTo, nTo,
                          aFromVtab, nFromVtab, aToVtab, nToVtab,
                          staged, 0);
  if( rc!=SQLITE_OK ) goto compare_done;
  rc = statusCompareIndexSchemaObjects(pCur, db, aFromSchema, nFromSchema,
                                       aToSchema, nToSchema,
                                       aFromVtab, nFromVtab, aToVtab, nToVtab,
                                       aFrom, nFrom, aTo, nTo,
                                       staged, 0);

compare_done:
  sqlite3_free(aFromVtab);
  sqlite3_free(aToVtab);
  freeSchemaEntries(aFromSchema, nFromSchema);
  freeSchemaEntries(aToSchema, nToSchema);
  statusCatalogIndexFree(&fromIdx);
  statusCatalogIndexFree(&toIdx);
  return rc;
  #undef DOLT_STATUS_RENAME_CAP
}

static int statusHasUnnamedUserTable(struct TableEntry *aEntry, int nEntry){
  int i;
  for(i=0; i<nEntry; i++){
    if( aEntry[i].iTable>1 && !aEntry[i].zName ) return 1;
  }
  return 0;
}

static int statusRenamePartner(
  DoltliteStatusCursor *pCur,
  sqlite3 *db,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  const struct TableEntry *pRef,
  int bRefIsFrom,
  struct TableEntry **ppMate
){
  struct TableEntry *pMate = 0;
  struct TableEntry *pBack = 0;
  int rc;
  *ppMate = 0;
  if( !pRef ) return SQLITE_OK;
  rc = doltliteCatalogRenameMate(db, STATUS_BASE(pCur, aFrom, nFrom),
                                 aFrom, nFrom, aTo, nTo,
                                 pRef, bRefIsFrom, &pMate);
  if( rc!=SQLITE_OK || !pMate ) return rc;
  rc = doltliteCatalogRenameMate(db, STATUS_BASE(pCur, aFrom, nFrom),
                                 aFrom, nFrom, aTo, nTo,
                                 pMate, !bRefIsFrom, &pBack);
  if( rc!=SQLITE_OK ) return rc;
  if( pBack==pRef ) *ppMate = pMate;
  return SQLITE_OK;
}

static int compareCatalogsFiltered(
  DoltliteStatusCursor *pCur, sqlite3 *db,
  const ProllyHash *pFromCat, const ProllyHash *pToCat,
  struct TableEntry *aFrom, int nFrom,
  struct TableEntry *aTo, int nTo,
  int staged,
  const char *zFilter
){
  struct TableEntry *pFrom;
  struct TableEntry *pTo;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  SchemaEntry *aFromSchema = 0;
  SchemaEntry *aToSchema = 0;
  int nFromSchema = 0;
  int nToSchema = 0;
  SchemaEntry *aFromVtab = 0;
  SchemaEntry *aToVtab = 0;
  int nFromVtab = 0;
  int nToVtab = 0;
  int rc;
  int useRename;

  #define DOLT_STATUS_RENAME_CAP 4096
  useRename = (nFrom <= DOLT_STATUS_RENAME_CAP && nTo <= DOLT_STATUS_RENAME_CAP);

  if( statusHideRebasePlan(db, zFilter) ) return SQLITE_OK;

  rc = statusCompareDatabaseMetadata(pCur, db, pFromCat, pToCat,
                                     staged, zFilter);
  if( rc!=SQLITE_OK || (zFilter && strcmp(zFilter, "dolt_database")==0) ){
    return rc;
  }

  if( !zFilter ){
    return compareCatalogs(pCur, db, pFromCat, pToCat,
                           aFrom, nFrom, aTo, nTo, staged);
  }

  if( strcmp(zFilter, "dolt_schemas")==0 ){
    return statusCompareDoltSchemas(pCur, db, aFrom, nFrom, aTo, nTo,
                                    staged, zFilter);
  }

  if( statusHasUnnamedUserTable(aFrom, nFrom)
   || statusHasUnnamedUserTable(aTo, nTo) ){
    int nStart = pCur->nRows;
    rc = compareCatalogs(pCur, db, pFromCat, pToCat,
                         aFrom, nFrom, aTo, nTo, staged);
    if( rc==SQLITE_OK ){
      int i, j = nStart;
      for(i=nStart; i<pCur->nRows; i++){
        if( pCur->aRows[i].zName
         && strcmp(pCur->aRows[i].zName, zFilter)==0 ){
          if( j!=i ) pCur->aRows[j] = pCur->aRows[i];
          j++;
        }else{
          sqlite3_free(pCur->aRows[i].zName);
        }
      }
      pCur->nRows = j;
    }
    return rc;
  }

  if( cs && pCache ){
    rc = loadSchemaFromCatalog(db, cs, pCache, pFromCat,
                               &aFromSchema, &nFromSchema);
    if( rc!=SQLITE_OK ) goto filtered_done;
    rc = loadSchemaFromCatalog(db, cs, pCache, pToCat,
                               &aToSchema, &nToSchema);
    if( rc!=SQLITE_OK ) goto filtered_done;
  }
  rc = doltliteSchemaVtabView(aFromSchema, nFromSchema, &aFromVtab, &nFromVtab);
  if( rc!=SQLITE_OK ) goto filtered_done;
  rc = doltliteSchemaVtabView(aToSchema, nToSchema, &aToVtab, &nToVtab);
  if( rc!=SQLITE_OK ) goto filtered_done;

  if( useRename && strstr(zFilter, " -> ")!=0 ){
    int i;
    for(i=0; i<nFrom; i++){
      size_t nOld;
      if( aFrom[i].iTable<=1 || !aFrom[i].zName ) continue;
      if( doltliteFindShadowOwner(db, aFromVtab, nFromVtab, aFrom[i].zName) ){
        continue;
      }
      nOld = strlen(aFrom[i].zName);
      if( strncmp(zFilter, aFrom[i].zName, nOld)==0
       && strncmp(zFilter + nOld, " -> ", 4)==0 ){
        pTo = doltliteFindTableByName(aTo, nTo, zFilter + nOld + 4);
        if( pTo && pTo->iTable>1
         && !doltliteFindShadowOwner(db, aToVtab, nToVtab, pTo->zName) ){
          struct TableEntry *pMate = 0;
          rc = statusRenamePartner(pCur, db, aFrom, nFrom, aTo, nTo,
                                   &aFrom[i], 1, &pMate);
          if( rc!=SQLITE_OK ) goto filtered_done;
          if( pMate==pTo ){
            rc = addRow(pCur, zFilter, staged, "renamed");
            if( rc!=SQLITE_OK ) goto filtered_done;
          }
        }
      }
    }
  }

  pTo = doltliteFindTableByName(aTo, nTo, zFilter);
  if( pTo && pTo->iTable>1
   && doltliteFindShadowOwner(db, aToVtab, nToVtab, zFilter) ){
    pTo = 0;
  }
  if( pTo && pTo->iTable>1 ){
    int isRename = 0;
    pFrom = pTo->zName ? doltliteFindTableByName(aFrom, nFrom, pTo->zName)
                       : doltliteFindTableByNumber(aFrom, nFrom, pTo->iTable);
    if( pFrom && doltliteFindShadowOwner(db, aFromVtab, nFromVtab,
                                         pFrom->zName ? pFrom->zName : zFilter) ){
      pFrom = 0;
    }
    if( useRename && !pFrom && pTo->zName ){
      struct TableEntry *pMate = 0;
      rc = statusRenamePartner(pCur, db, aFrom, nFrom, aTo, nTo,
                               pTo, 0, &pMate);
      if( rc!=SQLITE_OK ) goto filtered_done;
      if( pMate ) isRename = 1;
    }
    if( !isRename ){
      if( !staged && strcmp(zFilter, "sqlite_sequence")==0 ){
        int equal = 0;
        char *zIgnErr = 0;
        rc = statusSequenceTrackedEqual(db, pFrom, pTo,
                                        aFrom, nFrom, &equal, &zIgnErr);
        if( rc==SQLITE_CONSTRAINT ){
          sqlite3_free(pCur->base.pVtab->zErrMsg);
          pCur->base.pVtab->zErrMsg = zIgnErr;
          rc = SQLITE_ERROR;
          goto filtered_done;
        }
        sqlite3_free(zIgnErr);
        if( rc!=SQLITE_OK ) goto filtered_done;
        if( equal ) goto check_deleted;
      }
      if( !pFrom ){
        if( staged==0 ){
          int ignored = 0;
          char *zIgnErr = 0;
          int irc = statusCheckIgnoreObject(db, zFilter, &ignored, &zIgnErr);
          if( irc==SQLITE_CONSTRAINT ){
            if( pCur->base.pVtab->zErrMsg ){
              sqlite3_free(pCur->base.pVtab->zErrMsg);
            }
            pCur->base.pVtab->zErrMsg = zIgnErr;
            rc = SQLITE_ERROR;
            goto filtered_done;
          }
          sqlite3_free(zIgnErr);
          if( irc!=SQLITE_OK ){
            rc = irc;
            goto filtered_done;
          }
          if( ignored ) goto check_deleted;
        }
        rc = addRow(pCur, zFilter, staged, "new table");
        if( rc!=SQLITE_OK ) goto filtered_done;
      }else{
        int bRootChanged =
          prollyHashCompare(&pFrom->root, &pTo->root)!=0;
        int bSchemaChanged =
          !prollyHashIsEmpty(&pFrom->schemaHash)
          && !prollyHashIsEmpty(&pTo->schemaHash)
          && prollyHashCompare(&pFrom->schemaHash, &pTo->schemaHash)!=0;
        if( bRootChanged || bSchemaChanged ){
          rc = addRow(pCur, zFilter, staged, "modified");
          if( rc!=SQLITE_OK ) goto filtered_done;
        }
      }
    }
  }

check_deleted:
  pFrom = doltliteFindTableByName(aFrom, nFrom, zFilter);
  if( pFrom && pFrom->iTable>1
   && doltliteFindShadowOwner(db, aFromVtab, nFromVtab, zFilter) ){
    pFrom = 0;
  }
  if( pFrom && pFrom->iTable>1 ){
    int isRename = 0;
    pTo = pFrom->zName ? doltliteFindTableByName(aTo, nTo, pFrom->zName)
                       : doltliteFindTableByNumber(aTo, nTo, pFrom->iTable);
    if( pTo && doltliteFindShadowOwner(db, aToVtab, nToVtab,
                                       pTo->zName ? pTo->zName : zFilter) ){
      pTo = 0;
    }
    if( !pTo ){
      if( useRename && pFrom->zName ){
        struct TableEntry *pMate = 0;
        rc = statusRenamePartner(pCur, db, aFrom, nFrom, aTo, nTo,
                                 pFrom, 1, &pMate);
        if( rc!=SQLITE_OK ) goto filtered_done;
        if( pMate ) isRename = 1;
      }
      if( !isRename ){
        rc = addRow(pCur, zFilter, staged, "deleted");
        if( rc!=SQLITE_OK ) goto filtered_done;
      }
    }
  }
  rc = statusCompareVtabs(pCur, db, aFrom, nFrom, aTo, nTo,
                          aFromVtab, nFromVtab, aToVtab, nToVtab,
                          staged, zFilter);
  if( rc!=SQLITE_OK ) goto filtered_done;
  rc = statusCompareIndexSchemaObjects(pCur, db, aFromSchema, nFromSchema,
                                       aToSchema, nToSchema,
                                       aFromVtab, nFromVtab, aToVtab, nToVtab,
                                       aFrom, nFrom, aTo, nTo,
                                       staged, zFilter);

filtered_done:
  sqlite3_free(aFromVtab);
  sqlite3_free(aToVtab);
  freeSchemaEntries(aFromSchema, nFromSchema);
  freeSchemaEntries(aToSchema, nToSchema);
  return rc;
  #undef DOLT_STATUS_RENAME_CAP
}

static int statusConnect(sqlite3 *db, void *pAux, int argc,
    const char *const*argv, sqlite3_vtab **ppVtab, char **pzErr){
  DoltliteStatusVtab *pVtab;
  int rc;
  (void)pAux;
  (void)argc;
  (void)argv;
  (void)pzErr;
  rc = doltliteVtabConnectSimple(db, statusSchema, sizeof(*pVtab), ppVtab);
  if( rc != SQLITE_OK ) return rc;
  pVtab = (DoltliteStatusVtab*)*ppVtab;
  pVtab->db = db;
  return SQLITE_OK;
}
static int statusOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCursor, sizeof(DoltliteStatusCursor));
}
static int statusClose(sqlite3_vtab_cursor *pCursor){
  DoltliteStatusCursor *pCur = (DoltliteStatusCursor*)pCursor;
  statusFreeRows(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int statusFilter(sqlite3_vtab_cursor *pCursor,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  DoltliteStatusCursor *pCur = (DoltliteStatusCursor*)pCursor;
  DoltliteStatusVtab *pVtab = (DoltliteStatusVtab*)pCursor->pVtab;
  sqlite3 *db = pVtab->db;
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyHash headCatHash, stagedCatHash, workingCatHash;
  ProllyHash baseCatHash;
  struct TableEntry *aHead = 0, *aStaged = 0, *aWorking = 0;
  struct TableEntry *aBase = 0;
  int nHead = 0, nStaged = 0, nWorking = 0, rc = SQLITE_OK;
  int nBase = 0;
  int iStagedOnly = -1;
  const char *zTableFilter = 0;
  int iArg = 0;
  int haveStaged = 0;
  int compareStaged = 0;
  int compareWorking = 0;
  int headLoaded = 0;
  int stagedLoaded = 0;
  int workingLoaded = 0;
  int eStagedArg;
  i64 stagedArg;
  (void)idxStr;

  statusFreeRows(pCur);
  pCur->iRow = 0;
  memset(&headCatHash, 0, sizeof(headCatHash));
  memset(&stagedCatHash, 0, sizeof(stagedCatHash));
  memset(&workingCatHash, 0, sizeof(workingCatHash));
  memset(&baseCatHash, 0, sizeof(baseCatHash));
  if( idxNum & STATUS_IDX_STAGED_EQ ){
    if( iArg>=argc ) return SQLITE_OK;
    eStagedArg = doltliteExactInt64Arg(argv[iArg++], &stagedArg);
    if( eStagedArg<0 ) return SQLITE_OK;
    if( eStagedArg>0 ){
      if( stagedArg!=0 && stagedArg!=1 ) return SQLITE_OK;
      iStagedOnly = (int)stagedArg;
    }
  }
  if( idxNum & STATUS_IDX_TABLE_EQ ){
    if( iArg>=argc ) return SQLITE_OK;
    rc = doltliteValueText(argv[iArg++], &zTableFilter);
    if( rc!=SQLITE_OK ) return rc;
    if( !zTableFilter ) return SQLITE_OK;
  }

  if( !cs ){
    if( doltliteIsStockSqliteDb(db) ){
      sqlite3_free(pCursor->pVtab->zErrMsg);
      pCursor->pVtab->zErrMsg = sqlite3_mprintf("%s",
          doltliteVcUnavailableMessage(db));
      return pCursor->pVtab->zErrMsg ? SQLITE_ERROR : SQLITE_NOMEM;
    }
    return SQLITE_OK;
  }

  rc = doltliteBeginReadSnapshot(db);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &stagedCatHash);
  if( iStagedOnly==1 && prollyHashIsEmpty(&stagedCatHash) ){
    goto status_done;
  }
  haveStaged = !prollyHashIsEmpty(&stagedCatHash);

  rc = doltliteGetHeadCatalogHash(db, &headCatHash);
  if( rc != SQLITE_OK ) goto status_done;
  baseCatHash = haveStaged ? stagedCatHash : headCatHash;
  compareStaged = haveStaged
      && iStagedOnly!=0
      && prollyHashCompare(&headCatHash, &stagedCatHash)!=0;

  if( compareStaged ){
    rc = doltliteLoadCatalog(db, &headCatHash, &aHead, &nHead, 0);
    if( rc != SQLITE_OK ) goto status_done;
    headLoaded = 1;

    rc = doltliteLoadCatalog(db, &stagedCatHash, &aStaged, &nStaged, 0);
    if( rc != SQLITE_OK ) goto status_done;
    stagedLoaded = 1;
    pCur->aCommitBase = aHead;
    pCur->nCommitBase = nHead;
    rc = compareCatalogsFiltered(pCur, db, &headCatHash, &stagedCatHash,
                                 aHead, nHead, aStaged, nStaged,
                                 1, zTableFilter);
    if( rc != SQLITE_OK ) goto status_done;
  }

  if( iStagedOnly!=1 ){
    rc = doltliteFlushCatalogToHash(db, &workingCatHash);
    if( rc != SQLITE_OK ) goto status_done;
    compareWorking = prollyHashCompare(&baseCatHash, &workingCatHash)!=0;
    if( compareWorking ){
      if( haveStaged ){
        if( !stagedLoaded ){
          rc = doltliteLoadCatalog(db, &stagedCatHash, &aStaged, &nStaged, 0);
          if( rc != SQLITE_OK ) goto status_done;
          stagedLoaded = 1;
        }
        aBase = aStaged;
        nBase = nStaged;
      }else{
        if( !headLoaded ){
          rc = doltliteLoadCatalog(db, &headCatHash, &aHead, &nHead, 0);
          if( rc != SQLITE_OK ) goto status_done;
          headLoaded = 1;
        }
        aBase = aHead;
        nBase = nHead;
      }

      rc = doltliteLoadCatalog(db, &workingCatHash, &aWorking, &nWorking, 0);
      if( rc != SQLITE_OK ) goto status_done;
      workingLoaded = 1;
      if( !headLoaded ){
        rc = doltliteLoadCatalog(db, &headCatHash, &aHead, &nHead, 0);
        if( rc != SQLITE_OK ) goto status_done;
        headLoaded = 1;
      }
      pCur->aCommitBase = aHead;
      pCur->nCommitBase = nHead;
      rc = compareCatalogsFiltered(pCur, db, &baseCatHash, &workingCatHash,
                                   aBase, nBase, aWorking, nWorking,
                                   0, zTableFilter);
      if( rc != SQLITE_OK ) goto status_done;
    }
  }

status_done:
  pCur->aCommitBase = 0;
  pCur->nCommitBase = 0;
  if( rc==SQLITE_OK && (iStagedOnly!=1 || pCur->nRows>0) ){
    StatusConflictCtx ctx;
    ctx.pCur = pCur;
    ctx.zFilter = zTableFilter;
    rc = doltliteForEachConstraintViolationTable(
        db, statusAddConstraintViolation, &ctx);
    if( rc==SQLITE_OK ){
      rc = doltliteForEachConflictAsDolt(db, statusAddConflict, &ctx);
    }
    if( rc==SQLITE_OK && iStagedOnly==1 ){
      int i, j = 0;
      for(i=0; i<pCur->nRows; i++){
        if( pCur->aRows[i].staged==1 ){
          if( j!=i ) pCur->aRows[j] = pCur->aRows[i];
          j++;
        }else{
          sqlite3_free(pCur->aRows[i].zName);
        }
      }
      pCur->nRows = j;
    }
  }
  if( headLoaded ) doltliteFreeCatalog(aHead, nHead);
  if( stagedLoaded ) doltliteFreeCatalog(aStaged, nStaged);
  if( workingLoaded ) doltliteFreeCatalog(aWorking, nWorking);
  doltliteEndReadSnapshot(db);
  return rc;
}

static int statusNext(sqlite3_vtab_cursor *pCursor){
  ((DoltliteStatusCursor*)pCursor)->iRow++;
  return SQLITE_OK;
}
static int statusEof(sqlite3_vtab_cursor *pCursor){
  DoltliteStatusCursor *pCur = (DoltliteStatusCursor*)pCursor;
  return pCur->iRow >= pCur->nRows;
}
static int statusColumn(sqlite3_vtab_cursor *pCursor, sqlite3_context *ctx, int iCol){
  DoltliteStatusCursor *pCur = (DoltliteStatusCursor*)pCursor;
  StatusRow *pRow;
  if( pCur->iRow >= pCur->nRows ) return SQLITE_OK;
  pRow = &pCur->aRows[pCur->iRow];
  switch( iCol ){
    case 0:
      sqlite3_result_text(ctx, pRow->zName, -1, SQLITE_TRANSIENT);
      break;
    case 1:
      sqlite3_result_int(ctx, pRow->staged);
      break;
    case 2:
      sqlite3_result_text(ctx, pRow->zStatus, -1, SQLITE_STATIC);
      break;
  }
  return SQLITE_OK;
}
static int statusRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  DoltliteStatusCursor *pCur = (DoltliteStatusCursor*)pCursor;
  StatusRow *r = &pCur->aRows[pCur->iRow];
  u64 h = doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET, r->zName);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aI64(h, r->staged);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aStr(h, r->zStatus);
  *pRowid = doltliteFnv1aRowid(h);
  return SQLITE_OK;
}
static int statusBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  int i;
  int iStagedEq = -1;
  int iTableEq = -1;
  int argvIdx = 1;
  int idxNum = 0;
  (void)pVtab;

  for(i=0; i<pInfo->nConstraint; i++){
    const struct sqlite3_index_constraint *pC = &pInfo->aConstraint[i];
    if( !pC->usable ) continue;
    if( pC->op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( pC->iColumn==1 ){
      iStagedEq = i;
    }else if( pC->iColumn==0
           && doltliteVtabConstraintIsBinary(pInfo, i) ){
      iTableEq = i;
    }
  }

  if( iStagedEq>=0 ){
    pInfo->aConstraintUsage[iStagedEq].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iStagedEq].omit = 0;
    idxNum |= STATUS_IDX_STAGED_EQ;
  }
  if( iTableEq>=0 ){
    pInfo->aConstraintUsage[iTableEq].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iTableEq].omit = 0;
    idxNum |= STATUS_IDX_TABLE_EQ;
  }

  pInfo->idxNum = idxNum;
  if( idxNum & STATUS_IDX_TABLE_EQ ){
    pInfo->estimatedCost = (idxNum & STATUS_IDX_STAGED_EQ) ? 5.0 : 10.0;
    pInfo->estimatedRows = (idxNum & STATUS_IDX_STAGED_EQ) ? 1 : 2;
  }else if( idxNum & STATUS_IDX_STAGED_EQ ){
    pInfo->estimatedCost = 50.0;
    pInfo->estimatedRows = 10;
  }else{
    pInfo->estimatedCost = 100.0;
  }
  return SQLITE_OK;
}

static sqlite3_module doltliteStatusModule = {
  0,0,statusConnect,statusBestIndex,doltliteVtabDisconnect,0,
  statusOpen,statusClose,statusFilter,statusNext,statusEof,
  statusColumn,statusRowid,
  0,0,0,0,0,0,0,0,0,0,0,0
};

int doltliteStatusRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db,"dolt_status",&doltliteStatusModule,0);
}

#endif
