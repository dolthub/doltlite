
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_diff.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "doltlite_ancestor.h"
#include "doltlite_commit.h"

#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "doltlite_vtab_util.h"
#include "doltlite_ignore.h"
#include "prolly_record.h"
#include <stddef.h>
#include <string.h>
#include <time.h>



/* View and trigger rows are compared by content. The master keys its rows by
** rowid, and a rowid is a position in the canonical row order, so adding or
** dropping a table or index moves every view and trigger behind it; a rowid
** diff would report them changed when nothing about them changed. */
static int masterRowCanonical(const u8 *pRec, int nRec, char **pzOut){
  DoltliteRecordInfo ri = {0};
  char *zType = 0, *zName = 0, *zTbl = 0, *zSql = 0;
  int rc;
  *pzOut = 0;
  if( !pRec || nRec<=0 ) return SQLITE_OK;
  doltliteParseRecord(pRec, nRec, &ri);
  if( ri.nField<5 ) return SQLITE_OK;
  rc = dlRecordTextField(pRec, nRec, &ri, 0, &zType);
  if( rc==SQLITE_OK ) rc = dlRecordTextField(pRec, nRec, &ri, 1, &zName);
  if( rc==SQLITE_OK ) rc = dlRecordTextField(pRec, nRec, &ri, 2, &zTbl);
  if( rc==SQLITE_OK ) rc = dlRecordTextField(pRec, nRec, &ri, 4, &zSql);
  if( rc==SQLITE_OK && zType
   && (strcmp(zType, "view")==0 || strcmp(zType, "trigger")==0) ){
    *pzOut = sqlite3_mprintf("%s\x01%s\x01%s\x01%s", zType,
                             zName ? zName : "", zTbl ? zTbl : "",
                             zSql ? zSql : "");
    if( !*pzOut ) rc = SQLITE_NOMEM;
  }
  sqlite3_free(zType); sqlite3_free(zName); sqlite3_free(zTbl); sqlite3_free(zSql);
  doltliteRecordInfoClear(&ri);
  return rc;
}

static int masterCollectViewTriggerRows(
  sqlite3 *db,
  const ProllyHash *pRoot,
  u8 flags,
  char ***pazRows,
  int *pnRows
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  ProllyCursor cur;
  char **az = 0;
  int n = 0, nAlloc = 0;
  int rc, res;
  *pazRows = 0;
  *pnRows = 0;
  if( !cs || !pCache ) return SQLITE_ERROR;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  prollyCursorInit(&cur, cs, pCache, pRoot, flags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){
    prollyCursorClose(&cur);
    return rc;
  }
  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal; int nVal; char *z = 0;
    prollyCursorValue(&cur, &pVal, &nVal);
    rc = masterRowCanonical(pVal, nVal, &z);
    if( rc!=SQLITE_OK ) break;
    if( z ){
      if( n>=nAlloc ){
        int nNew = nAlloc ? nAlloc*2 : 8;
        char **aNew = sqlite3_realloc(az, nNew*(int)sizeof(char*));
        if( !aNew ){ sqlite3_free(z); rc = SQLITE_NOMEM; break; }
        az = aNew; nAlloc = nNew;
      }
      az[n++] = z;
    }
    rc = prollyCursorNext(&cur);
    if( rc!=SQLITE_OK ) break;
  }
  prollyCursorClose(&cur);
  if( rc!=SQLITE_OK ){
    int i;
    for(i=0; i<n; i++) sqlite3_free(az[i]);
    sqlite3_free(az);
    return rc;
  }
  *pazRows = az;
  *pnRows = n;
  return SQLITE_OK;
}

static int masterRowStrCmp(const void *a, const void *b){
  return strcmp(*(char*const*)a, *(char*const*)b);
}

int doltliteMasterViewTriggerRowsDiffer(
  sqlite3 *db,
  const ProllyHash *pOldRoot,
  const ProllyHash *pNewRoot,
  u8 flags,
  int *pDiffer
){
  char **azOld = 0, **azNew = 0;
  int nOld = 0, nNew = 0, i, rc;
  *pDiffer = 0;
  if( prollyHashCompare(pOldRoot, pNewRoot)==0 ) return SQLITE_OK;
  rc = sqlite3FaultSim(957) ? SQLITE_IOERR
     : masterCollectViewTriggerRows(db, pOldRoot, flags, &azOld, &nOld);
  if( rc==SQLITE_OK ){
    rc = masterCollectViewTriggerRows(db, pNewRoot, flags, &azNew, &nNew);
  }
  if( rc==SQLITE_OK ){
    if( nOld!=nNew ){
      *pDiffer = 1;
    }else if( nOld>0 ){
      qsort(azOld, nOld, sizeof(char*), masterRowStrCmp);
      qsort(azNew, nNew, sizeof(char*), masterRowStrCmp);
      for(i=0; i<nOld; i++){
        if( strcmp(azOld[i], azNew[i])!=0 ){ *pDiffer = 1; break; }
      }
    }
  }
  for(i=0; i<nOld; i++) sqlite3_free(azOld[i]);
  for(i=0; i<nNew; i++) sqlite3_free(azNew[i]);
  sqlite3_free(azOld);
  sqlite3_free(azNew);
  return rc;
}

static int schemasRowKeyLen(const char *z){
  const char *p;
  if( !z ) return 0;
  p = strchr(z, 1);
  if( !p ) return (int)strlen(z);
  p = strchr(p+1, 1);
  return p ? (int)(p-z) : (int)strlen(z);
}

static int schemasRowKeyCmp(const char *a, const char *b){
  int na = schemasRowKeyLen(a);
  int nb = schemasRowKeyLen(b);
  int n = na<nb ? na : nb;
  int c = memcmp(a, b, n);
  if( c ) return c;
  return na - nb;
}

int doltliteSchemasRowDiff(
  sqlite3 *db,
  const ProllyHash *pOldRoot, u8 oldFlags,
  const ProllyHash *pNewRoot, u8 newFlags,
  int *pOldCount, int *pNewCount,
  int *pAdded, int *pDeleted, int *pModified
){
  char **azOld = 0, **azNew = 0;
  int nOld = 0, nNew = 0, i = 0, j = 0, rc;
  int nAdd = 0, nDel = 0, nMod = 0;

  if( pOldCount ) *pOldCount = 0;
  if( pNewCount ) *pNewCount = 0;
  if( pAdded ) *pAdded = 0;
  if( pDeleted ) *pDeleted = 0;
  if( pModified ) *pModified = 0;

  rc = masterCollectViewTriggerRows(db, pOldRoot, oldFlags, &azOld, &nOld);
  if( rc==SQLITE_OK ){
    rc = masterCollectViewTriggerRows(db, pNewRoot, newFlags, &azNew, &nNew);
  }
  if( rc==SQLITE_OK ){
    if( nOld>0 ) qsort(azOld, nOld, sizeof(char*), masterRowStrCmp);
    if( nNew>0 ) qsort(azNew, nNew, sizeof(char*), masterRowStrCmp);
    while( i<nOld || j<nNew ){
      int c;
      if( i==nOld ){ nAdd++; j++; continue; }
      if( j==nNew ){ nDel++; i++; continue; }
      c = schemasRowKeyCmp(azOld[i], azNew[j]);
      if( c<0 ){ nDel++; i++; }
      else if( c>0 ){ nAdd++; j++; }
      else{
        if( strcmp(azOld[i], azNew[j])!=0 ) nMod++;
        i++;
        j++;
      }
    }
    if( pOldCount ) *pOldCount = nOld;
    if( pNewCount ) *pNewCount = nNew;
    if( pAdded ) *pAdded = nAdd;
    if( pDeleted ) *pDeleted = nDel;
    if( pModified ) *pModified = nMod;
  }
  for(i=0; i<nOld; i++) sqlite3_free(azOld[i]);
  for(j=0; j<nNew; j++) sqlite3_free(azNew[j]);
  sqlite3_free(azOld);
  sqlite3_free(azNew);
  return rc;
}

int doltliteMasterHasViewOrTrigger(sqlite3 *db,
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
  rc = sqlite3FaultSim(958) ? SQLITE_IOERR : prollyCursorFirst(&cur, &res);
  if( rc!=SQLITE_OK || res ){
    prollyCursorClose(&cur);
    return rc;
  }
  while( prollyCursorIsValid(&cur) ){
    const u8 *pVal; int nVal;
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

typedef struct DiffSummaryRow DiffSummaryRow;
struct DiffSummaryRow {
  char zCommitHex[PROLLY_HASH_SIZE*2+1];
  char *zTableName;
  char *zCommitter;
  char *zEmail;
  i64  timestamp;
  char *zMessage;
  u8   dataChange;
  u8   schemaChange;
};

#define DIFF_IDX_TABLE_NAME  0x01
#define DIFF_IDX_COMMIT_HASH 0x02

typedef struct DoltliteDiffCursor DoltliteDiffCursor;
struct DoltliteDiffCursor {
  sqlite3_vtab_cursor base;
  DoltliteCommitQueue queue;
  DiffSummaryRow *aBatch;
  int nBatch;
  int nBatchAlloc;
  int iBatch;
  char *zFilterTable;
  int phase;
  int hasRow;
  int singleCommit;
  int pseudoFilter;   /* 0=STAGED+WORKING, 1=WORKING, 2=STAGED */
  int ignoreUntracked;
};



static const char *diffSchema =
  "CREATE TABLE x("
  "  commit_hash   TEXT,"
  "  committer     TEXT,"
  "  email         TEXT,"
  "  date          TEXT,"
  "  message       TEXT,"
  "  data_change   INTEGER,"
  "  schema_change INTEGER,"
  "  table_name    TEXT"
  ")";

#define DIFF_COL_COMMIT_HASH   0
#define DIFF_COL_COMMITTER     1
#define DIFF_COL_EMAIL         2
#define DIFF_COL_DATE          3
#define DIFF_COL_MESSAGE       4
#define DIFF_COL_DATA_CHANGE   5
#define DIFF_COL_SCHEMA_CHANGE 6
#define DIFF_COL_TABLE_NAME    7

static void freeBatch(DoltliteDiffCursor *pCur){
  int i;
  for(i=0; i<pCur->nBatch; i++){
    sqlite3_free(pCur->aBatch[i].zTableName);
    sqlite3_free(pCur->aBatch[i].zCommitter);
    sqlite3_free(pCur->aBatch[i].zEmail);
    sqlite3_free(pCur->aBatch[i].zMessage);
  }
  sqlite3_free(pCur->aBatch);
  pCur->aBatch = 0;
  pCur->nBatch = 0;
  pCur->nBatchAlloc = 0;
  pCur->iBatch = 0;
}

static int batchAppend(DoltliteDiffCursor *pCur,
                       const char *zCommitHex,
                       const char *zTableName,
                       const DoltliteCommit *pCommit,
                       u8 dataChange, u8 schemaChange){
  DiffSummaryRow *r;
  int rc;
  if( pCur->zFilterTable && strcmp(pCur->zFilterTable, zTableName)!=0 ){
    return SQLITE_OK;
  }
  rc = DOLTLITE_GROW_ARRAY(&pCur->aBatch, &pCur->nBatchAlloc, pCur->nBatch+1, 16);
  if( rc!=SQLITE_OK ) return rc;
  r = &pCur->aBatch[pCur->nBatch];
  memset(r, 0, sizeof(*r));
  memcpy(r->zCommitHex, zCommitHex, PROLLY_HASH_SIZE*2+1);
  r->zTableName = sqlite3_mprintf("%s", zTableName ? zTableName : "");
  if( !r->zTableName ) return SQLITE_NOMEM;
  if( pCommit ){
    r->zCommitter = sqlite3_mprintf("%s", pCommit->zName  ? pCommit->zName  : "");
    r->zEmail     = sqlite3_mprintf("%s", pCommit->zEmail ? pCommit->zEmail : "");
    r->zMessage   = sqlite3_mprintf("%s", pCommit->zMessage ? pCommit->zMessage : "");
    if( !r->zCommitter || !r->zEmail || !r->zMessage ){
      sqlite3_free(r->zTableName);
      sqlite3_free(r->zCommitter);
      sqlite3_free(r->zEmail);
      sqlite3_free(r->zMessage);
      return SQLITE_NOMEM;
    }
    r->timestamp = pCommit->timestamp;
  }
  r->dataChange   = dataChange;
  r->schemaChange = schemaChange;
  pCur->nBatch++;
  return SQLITE_OK;
}

static int loadIndexSchemaRows(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  SchemaEntry **ppRows,
  int *pnRows
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  *ppRows = 0;
  *pnRows = 0;
  if( !cs || !pCatHash || prollyHashIsEmpty(pCatHash) ) return SQLITE_OK;
  return loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pCatHash,
                               ppRows, pnRows);
}

static int diffRootHasRows(sqlite3 *db, const ProllyHash *pRoot, u8 *pHasRows){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *pCache = doltliteGetCache(db);
  u64 n = 0;
  int rc;
  *pHasRows = 0;
  if( !cs || !pCache ) return SQLITE_ERROR;
  if( prollyHashIsEmpty(pRoot) ) return SQLITE_OK;
  rc = prollySubtreeCount(cs, pCache, pRoot, &n);
  if( rc==SQLITE_OK ) *pHasRows = n>0;
  return rc;
}

int doltliteVtabShadowsHaveRows(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  struct TableEntry *aCat,
  int nCat,
  int *pHasRows
){
  int i;
  *pHasRows = 0;
  if( !pVtab ) return SQLITE_OK;
  for(i=0; i<nCat; i++){
    u8 has = 0;
    int rc;
    if( aCat[i].iTable<=1 || !aCat[i].zName ) continue;
    if( !doltliteVtabShadowNameMatch(db, pVtab, aCat[i].zName) ) continue;
    rc = diffRootHasRows(db, &aCat[i].root, &has);
    if( rc!=SQLITE_OK ) return rc;
    if( has ){
      *pHasRows = 1;
      return SQLITE_OK;
    }
  }
  return SQLITE_OK;
}

static int diffCompareVtabs(
  DoltliteDiffCursor *pCur,
  sqlite3 *db,
  struct TableEntry *aChild, int nChild,
  struct TableEntry *aParent, int nParent,
  const SchemaEntry *aChildRows, int nChildRows,
  const SchemaEntry *aParentRows, int nParentRows,
  const char *zHex,
  const DoltliteCommit *pCommit,
  const char *zFilter
){
  int i, rc;
  for(i=0; i<nChildRows; i++){
    const SchemaEntry *pParentVtab;
    if( !doltliteSchemaEntryIsVtab(&aChildRows[i]) ) continue;
    if( zFilter && strcmp(aChildRows[i].zName, zFilter)!=0 ) continue;
    pParentVtab = doltliteFindVtabSchemaByName(aParentRows, nParentRows,
                                               aChildRows[i].zName);
    if( !pParentVtab ){
      int dataChange = 0;
      if( pCur->ignoreUntracked ){
        int skip = 0;
        rc = doltliteVtabSkipIgnored(db, pCur->base.pVtab,
                                     aChildRows[i].zName, &skip);
        if( rc!=SQLITE_OK ) return rc;
        if( skip ) continue;
      }
      rc = doltliteVtabShadowsHaveRows(db, &aChildRows[i], aChild, nChild,
                                       &dataChange);
      if( rc!=SQLITE_OK ) return rc;
      rc = batchAppend(pCur, zHex, aChildRows[i].zName, pCommit,
                       (u8)dataChange, 1);
      if( rc!=SQLITE_OK ) return rc;
    }else{
      int dataChanged = 0;
      int schemaChanged = 0;
      doltliteVtabCompareShadows(db, pParentVtab, aParent, nParent,
                                 &aChildRows[i], aChild, nChild,
                                 &dataChanged, &schemaChanged);
      if( dataChanged || schemaChanged ){
        rc = batchAppend(pCur, zHex, aChildRows[i].zName, pCommit,
                         (u8)dataChanged, (u8)schemaChanged);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
  }
  for(i=0; i<nParentRows; i++){
    int dataChange = 0;
    if( !doltliteSchemaEntryIsVtab(&aParentRows[i]) ) continue;
    if( zFilter && strcmp(aParentRows[i].zName, zFilter)!=0 ) continue;
    if( doltliteFindVtabSchemaByName(aChildRows, nChildRows,
                                     aParentRows[i].zName) ){
      continue;
    }
    rc = doltliteVtabShadowsHaveRows(db, &aParentRows[i], aParent, nParent,
                                     &dataChange);
    if( rc!=SQLITE_OK ) return rc;
    rc = batchAppend(pCur, zHex, aParentRows[i].zName, pCommit,
                     (u8)dataChange, 1);
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static const SchemaEntry *diffFindVtabExact(
  const SchemaEntry *aVtab,
  int nVtab,
  const char *zName
){
  int i;
  if( !aVtab || !zName ) return 0;
  for(i=0; i<nVtab; i++){
    if( doltliteSchemaEntryIsVtab(&aVtab[i])
     && aVtab[i].zName
     && strcmp(aVtab[i].zName, zName)==0 ){
      return &aVtab[i];
    }
  }
  return 0;
}

static int diffFilteredTableRoots(
  DoltliteDiffCursor *pCur,
  sqlite3 *db,
  const ProllyHash *pChildCat,
  const ProllyHash *pParentCat,
  const char *zHex,
  const DoltliteCommit *pCommit
){
  ProllyHash childRoot;
  ProllyHash parentRoot;
  ProllyHash childSchema;
  ProllyHash parentSchema;
  SchemaEntry *aChildRows = 0, *aParentRows = 0;
  int nChildRows = 0, nParentRows = 0;
  SchemaEntry *aChildVtab = 0, *aParentVtab = 0;
  int nChildVtab = 0, nParentVtab = 0;
  int childFound;
  int parentFound;
  int rc;

  if( !pCur->zFilterTable ) return SQLITE_OK;
  if( strcmp(pCur->zFilterTable, "dolt_schemas")==0 ) return SQLITE_NOTFOUND;

  rc = loadIndexSchemaRows(db, pChildCat, &aChildRows, &nChildRows);
  if( rc!=SQLITE_OK ) goto filtered_done;
  rc = loadIndexSchemaRows(db, pParentCat, &aParentRows, &nParentRows);
  if( rc!=SQLITE_OK ) goto filtered_done;
  rc = doltliteSchemaVtabView(aChildRows, nChildRows, &aChildVtab, &nChildVtab);
  if( rc!=SQLITE_OK ) goto filtered_done;
  rc = doltliteSchemaVtabView(aParentRows, nParentRows,
                              &aParentVtab, &nParentVtab);
  if( rc!=SQLITE_OK ) goto filtered_done;

  if( diffFindVtabExact(aChildVtab, nChildVtab, pCur->zFilterTable)
   || diffFindVtabExact(aParentVtab, nParentVtab, pCur->zFilterTable) ){
    struct TableEntry *aChild = 0, *aParent = 0;
    int nChild = 0, nParent = 0;
    rc = doltliteLoadCatalog(db, pChildCat, &aChild, &nChild, 0);
    if( rc==SQLITE_OK ){
      rc = doltliteLoadCatalog(db, pParentCat, &aParent, &nParent, 0);
    }
    if( rc==SQLITE_OK ){
      rc = diffCompareVtabs(pCur, db, aChild, nChild, aParent, nParent,
                            aChildVtab, nChildVtab, aParentVtab, nParentVtab,
                            zHex, pCommit, pCur->zFilterTable);
    }
    doltliteFreeCatalog(aChild, nChild);
    doltliteFreeCatalog(aParent, nParent);
    goto filtered_done;
  }

  rc = doltliteLoadTableRootByNameExact(db, pChildCat, pCur->zFilterTable,
                                       &childRoot, 0, &childSchema);
  if( rc==SQLITE_NOTFOUND ){
    rc = doltliteVtabMapChunkSourceError(pCur->base.pVtab, db, rc, SQLITE_OK);
    if( rc!=SQLITE_OK ) goto filtered_done;
    childFound = 0;
  }else{
    if( rc!=SQLITE_OK ) goto filtered_done;
    childFound = 1;
  }
  if( childFound
   && doltliteFindShadowOwner(db, aChildVtab, nChildVtab, pCur->zFilterTable) ){
    childFound = 0;
  }
  if( !childFound ){
    memset(&childRoot, 0, sizeof(childRoot));
    memset(&childSchema, 0, sizeof(childSchema));
  }

  rc = doltliteLoadTableRootByNameExact(db, pParentCat, pCur->zFilterTable,
                                       &parentRoot, 0, &parentSchema);
  if( rc==SQLITE_NOTFOUND ){
    rc = doltliteVtabMapChunkSourceError(pCur->base.pVtab, db, rc, SQLITE_OK);
    if( rc!=SQLITE_OK ) goto filtered_done;
    parentFound = 0;
  }else{
    if( rc!=SQLITE_OK ) goto filtered_done;
    parentFound = 1;
  }
  if( parentFound
   && doltliteFindShadowOwner(db, aParentVtab, nParentVtab, pCur->zFilterTable) ){
    parentFound = 0;
  }
  if( !parentFound ){
    memset(&parentRoot, 0, sizeof(parentRoot));
    memset(&parentSchema, 0, sizeof(parentSchema));
  }

  if( !childFound && !parentFound ) goto filtered_done;

  if( !childFound || !parentFound ){
    struct TableEntry *aChild = 0, *aParent = 0;
    struct TableEntry *e, *p, *pRen;
    int nChild = 0, nParent = 0;
    u8 dataChange;

    rc = doltliteLoadCatalog(db, pChildCat, &aChild, &nChild, 0);
    if( rc!=SQLITE_OK ) goto filtered_done;
    rc = doltliteLoadCatalog(db, pParentCat, &aParent, &nParent, 0);
    if( rc!=SQLITE_OK ){
      doltliteFreeCatalog(aChild, nChild);
      goto filtered_done;
    }
    e = childFound ? doltliteFindTableByName(aChild,nChild,pCur->zFilterTable) : 0;
    p = parentFound ? doltliteFindTableByName(aParent,nParent,pCur->zFilterTable) : 0;
    if( e && !p ){
      rc = doltliteCatalogRenamePartner(db, 0, 0, aParent, nParent,
                                        aChild, nChild, e, 0, &pRen);
      if( rc!=SQLITE_OK ){
        doltliteFreeCatalog(aChild, nChild);
        doltliteFreeCatalog(aParent, nParent);
        goto filtered_done;
      }
      if( pRen && !doltliteFindShadowOwner(db, aParentVtab, nParentVtab, pRen->zName) ){
        dataChange = prollyHashCompare(&e->root,&pRen->root)!=0;
        rc = batchAppend(pCur,zHex,e->zName,pCommit,dataChange,1);
        doltliteFreeCatalog(aChild, nChild);
        doltliteFreeCatalog(aParent, nParent);
        goto filtered_done;
      }
      if( pCur->ignoreUntracked ){
        int skip = 0;
        rc = doltliteVtabSkipIgnored(db, pCur->base.pVtab, e->zName, &skip);
        if( rc!=SQLITE_OK || skip ){
          doltliteFreeCatalog(aChild, nChild);
          doltliteFreeCatalog(aParent, nParent);
          goto filtered_done;
        }
      }
    }else if( p && !e ){
      struct TableEntry *pMate = 0;
      rc = doltliteCatalogRenamePartner(db, 0, 0, aParent, nParent,
                                        aChild, nChild, p, 1, &pMate);
      if( rc!=SQLITE_OK
       || (pMate && !doltliteFindShadowOwner(db, aChildVtab, nChildVtab, pMate->zName)) ){
        doltliteFreeCatalog(aChild, nChild);
        doltliteFreeCatalog(aParent, nParent);
        goto filtered_done;
      }
    }
    doltliteFreeCatalog(aChild, nChild);
    doltliteFreeCatalog(aParent, nParent);
    rc = diffRootHasRows(db, childFound ? &childRoot : &parentRoot,
                         &dataChange);
    if( rc!=SQLITE_OK ) goto filtered_done;
    rc = batchAppend(pCur, zHex, pCur->zFilterTable, pCommit,
                     dataChange, 1);
    goto filtered_done;
  }
  {
    u8 dataChange = prollyHashCompare(&childRoot, &parentRoot)!=0;
    u8 schemaChange = prollyHashCompare(&childSchema, &parentSchema)!=0;
    if( !schemaChange
     && doltliteIndexSchemaRowsDifferForTable(aChildRows, nChildRows,
                                aParentRows, nParentRows,
                                pCur->zFilterTable) ){
      schemaChange = 1;
    }
    if( !dataChange && !schemaChange ) goto filtered_done;
    rc = batchAppend(pCur, zHex, pCur->zFilterTable, pCommit,
                     dataChange, schemaChange);
  }

filtered_done:
  sqlite3_free(aChildVtab);
  sqlite3_free(aParentVtab);
  freeSchemaEntries(aChildRows, nChildRows);
  freeSchemaEntries(aParentRows, nParentRows);
  return rc;
}

static int diffCatalogPairOne(
  DoltliteDiffCursor *pCur, sqlite3 *db,
  struct TableEntry *aChild, int nChild,
  struct TableEntry *aParent, int nParent,
  const char *zHex, const DoltliteCommit *pCommit
){
  struct TableEntry *e;
  struct TableEntry *p;
  u8 dataChange;
  u8 schemaChange;
  int rc;

  if( !pCur->zFilterTable ) return SQLITE_OK;

  if( strcmp(pCur->zFilterTable, "dolt_schemas")==0 ){
    ProllyHash emptyRoot;
    const ProllyHash *pOldRoot;
    struct TableEntry *pNewMaster;
    struct TableEntry *pOldMaster;
    int hasDiff;
    int oldHas;

    memset(&emptyRoot, 0, sizeof(emptyRoot));
    pNewMaster = doltliteFindTableByNumber(aChild, nChild, 1);
    pOldMaster = doltliteFindTableByNumber(aParent, nParent, 1);
    if( !pNewMaster ) return SQLITE_OK;

    pOldRoot = pOldMaster ? &pOldMaster->root : &emptyRoot;
    rc = doltliteMasterViewTriggerRowsDiffer(db, pOldRoot, &pNewMaster->root,
                                    pNewMaster->flags, &hasDiff);
    if( rc!=SQLITE_OK ) return rc;
    if( hasDiff ){
      rc = doltliteMasterHasViewOrTrigger(db, pOldRoot, pNewMaster->flags, &oldHas);
      if( rc!=SQLITE_OK ) return rc;
      return batchAppend(pCur, zHex, "dolt_schemas", pCommit,
                         1, oldHas ? 0 : 1);
    }
    return SQLITE_OK;
  }

  e = doltliteFindTableByName(aChild, nChild, pCur->zFilterTable);
  p = doltliteFindTableByName(aParent, nParent, pCur->zFilterTable);
  if( !e && !p ) return SQLITE_OK;

  if( !p || !e ){
    if( e && !p && pCur->ignoreUntracked ){
      int skip = 0;
      rc = doltliteVtabSkipIgnored(db, pCur->base.pVtab, pCur->zFilterTable, &skip);
      if( rc!=SQLITE_OK ) return rc;
      if( skip ) return SQLITE_OK;
    }
    rc = diffRootHasRows(db, e ? &e->root : &p->root, &dataChange);
    if( rc!=SQLITE_OK ) return rc;
    schemaChange = 1;
  }else{
    dataChange   = (prollyHashCompare(&e->root, &p->root) != 0) ? 1 : 0;
    schemaChange =
      (prollyHashCompare(&e->schemaHash, &p->schemaHash) != 0) ? 1 : 0;
    if( !dataChange && !schemaChange ) return SQLITE_OK;
  }
  return batchAppend(pCur, zHex, pCur->zFilterTable, pCommit,
                     dataChange, schemaChange);
}

static int diffCatalogPair(
  DoltliteDiffCursor *pCur, sqlite3 *db,
  struct TableEntry *aChild, int nChild,
  struct TableEntry *aParent, int nParent,
  SchemaEntry *aChildRows, int nChildRows,
  SchemaEntry *aParentRows, int nParentRows,
  const char *zHex, const DoltliteCommit *pCommit
){
  int rc = SQLITE_OK, i;
  AddNameIndex childIdx;
  AddNameIndex parentIdx;
  SchemaEntry *aChildVtab = 0, *aParentVtab = 0;
  int nChildVtab = 0, nParentVtab = 0;
  memset(&childIdx, 0, sizeof(childIdx));
  memset(&parentIdx, 0, sizeof(parentIdx));

  if( pCur->zFilterTable ){
    return diffCatalogPairOne(pCur, db, aChild, nChild, aParent, nParent,
                              zHex, pCommit);
  }

  rc = doltliteSchemaVtabView(aChildRows, nChildRows, &aChildVtab, &nChildVtab);
  if( rc!=SQLITE_OK ) goto diff_done;
  rc = doltliteSchemaVtabView(aParentRows, nParentRows,
                              &aParentVtab, &nParentVtab);
  if( rc!=SQLITE_OK ) goto diff_done;
  rc = addNameIndexInit(&childIdx, aChild, nChild);
  if( rc!=SQLITE_OK ) goto diff_done;
  rc = addNameIndexInit(&parentIdx, aParent, nParent);
  if( rc!=SQLITE_OK ) goto diff_done;

  for(i=0; i<nChild; i++){
    struct TableEntry *e = &aChild[i];
    struct TableEntry *p;
    u8 dataChange, schemaChange;
    if( !e->zName ){
      ProllyHash emptyRoot;
      const ProllyHash *pOldRoot;
      struct TableEntry *pOldMaster;
      int hasDiff;
      int oldHas;
      /* Only the master entry carries schema rows; indexes attribute via row comparison. */
      if( e->iTable!=1 ) continue;
      memset(&emptyRoot, 0, sizeof(emptyRoot));
      pOldMaster = doltliteFindTableByNumber(aParent, nParent, 1);
      pOldRoot = pOldMaster ? &pOldMaster->root : &emptyRoot;
      rc = doltliteMasterViewTriggerRowsDiffer(db, pOldRoot, &e->root, e->flags,
                                      &hasDiff);
      if( rc!=SQLITE_OK ) goto diff_done;
      if( hasDiff ){
        rc = doltliteMasterHasViewOrTrigger(db, pOldRoot, e->flags, &oldHas);
        if( rc!=SQLITE_OK ) goto diff_done;
        rc = batchAppend(pCur, zHex, "dolt_schemas", pCommit,
                         1, oldHas ? 0 : 1);
        if( rc!=SQLITE_OK ) goto diff_done;
      }
      continue;
    }
    if( doltliteFindShadowOwner(db, aChildVtab, nChildVtab, e->zName) ){
      continue;
    }
    p = addNameIndexFind(&parentIdx, e->zName);
    if( p && doltliteFindShadowOwner(db, aParentVtab, nParentVtab, p->zName) ){
      p = 0;
    }
    if( !p ){
      rc = doltliteCatalogRenamePartner(db, 0, 0, aParent, nParent,
                                        aChild, nChild, e, 0, &p);
      if( rc!=SQLITE_OK ) goto diff_done;
      if( p && doltliteFindShadowOwner(db, aParentVtab, nParentVtab, p->zName) ){
        p = 0;
      }
      if( p ){
        dataChange = prollyHashCompare(&e->root,&p->root)!=0;
        schemaChange = 1;
      }else{
        if( pCur->ignoreUntracked ){
          int skip = 0;
          rc = doltliteVtabSkipIgnored(db, pCur->base.pVtab, e->zName, &skip);
          if( rc!=SQLITE_OK ) goto diff_done;
          if( skip ) continue;
        }
        rc = diffRootHasRows(db, &e->root, &dataChange);
        if( rc!=SQLITE_OK ) goto diff_done;
        schemaChange = 1;
      }
    }else{
      dataChange   = (prollyHashCompare(&e->root, &p->root) != 0) ? 1 : 0;
      schemaChange = (prollyHashCompare(&e->schemaHash, &p->schemaHash) != 0) ? 1 : 0;
      if( !schemaChange
       && doltliteIndexSchemaRowsDifferForTable(aChildRows, nChildRows,
                                  aParentRows, nParentRows, e->zName) ){
        schemaChange = 1;
      }
      if( !dataChange && !schemaChange ) continue;
    }
    rc = batchAppend(pCur, zHex, e->zName, pCommit, dataChange, schemaChange);
    if( rc!=SQLITE_OK ) goto diff_done;
  }
  for(i=0; i<nParent; i++){
    struct TableEntry *p = &aParent[i];
    struct TableEntry *eChild;
    struct TableEntry *pRen;
    u8 dataChange;
    if( !p->zName ) continue;
    if( doltliteFindShadowOwner(db, aParentVtab, nParentVtab, p->zName) ){
      continue;
    }
    eChild = addNameIndexFind(&childIdx, p->zName);
    if( eChild && !doltliteFindShadowOwner(db, aChildVtab, nChildVtab, eChild->zName) ){
      continue;
    }
    rc = doltliteCatalogRenamePartner(db, 0, 0, aParent, nParent,
                                      aChild, nChild, p, 1, &pRen);
    if( rc!=SQLITE_OK ) goto diff_done;
    if( pRen && !doltliteFindShadowOwner(db, aChildVtab, nChildVtab, pRen->zName) ){
      continue;
    }
    rc = diffRootHasRows(db, &p->root, &dataChange);
    if( rc!=SQLITE_OK ) goto diff_done;
    rc = batchAppend(pCur, zHex, p->zName, pCommit, dataChange, 1);
    if( rc!=SQLITE_OK ) goto diff_done;
  }
  rc = diffCompareVtabs(pCur, db, aChild, nChild, aParent, nParent,
                        aChildVtab, nChildVtab, aParentVtab, nParentVtab,
                        zHex, pCommit, 0);
diff_done:
  sqlite3_free(aChildVtab);
  sqlite3_free(aParentVtab);
  addNameIndexFree(&childIdx);
  addNameIndexFree(&parentIdx);
  return rc;
}

static int computeCatalogPairBatch(
  DoltliteDiffCursor *pCur, sqlite3 *db,
  const ProllyHash *pChildCat, const ProllyHash *pParentCat,
  const char *zLabel
){
  struct TableEntry *aChild = 0, *aParent = 0;
  int nChild = 0, nParent = 0;
  int rc;
  char zHexBuf[PROLLY_HASH_SIZE*2+1];

  if( prollyHashCompare(pChildCat, pParentCat)==0 ) return SQLITE_OK;

  memset(zHexBuf, 0, sizeof(zHexBuf));
  sqlite3_snprintf(sizeof(zHexBuf), zHexBuf, "%s", zLabel);

  if( pCur->zFilterTable && strcmp(pCur->zFilterTable, "dolt_schemas")!=0 ){
    return diffFilteredTableRoots(pCur, db, pChildCat, pParentCat, zHexBuf, 0);
  }

  rc = doltliteLoadCatalog(db, pParentCat, &aParent, &nParent, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = doltliteLoadCatalog(db, pChildCat, &aChild, &nChild, 0);
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(aParent, nParent);
    return rc;
  }

  {
    SchemaEntry *aChildRows = 0, *aParentRows = 0;
    int nChildRows = 0, nParentRows = 0;
    rc = loadIndexSchemaRows(db, pChildCat, &aChildRows, &nChildRows);
    if( rc==SQLITE_OK ){
      rc = loadIndexSchemaRows(db, pParentCat, &aParentRows, &nParentRows);
    }
    if( rc==SQLITE_OK ){
      rc = diffCatalogPair(pCur, db, aChild, nChild, aParent, nParent,
                           aChildRows, nChildRows, aParentRows, nParentRows,
                           zHexBuf, 0);
    }
    freeSchemaEntries(aChildRows, nChildRows);
    freeSchemaEntries(aParentRows, nParentRows);
  }

  doltliteFreeCatalog(aParent, nParent);
  doltliteFreeCatalog(aChild, nChild);
  return rc;
}

/* Uncommitted diff: STAGED vs HEAD, WORKING vs staged. pseudoFilter may keep one label. */
static int computeWorkingBatch(DoltliteDiffCursor *pCur, sqlite3 *db){
  ProllyHash headCat, stagedCat, workCat;
  int rc;

  memset(&headCat, 0, sizeof(headCat));
  memset(&stagedCat, 0, sizeof(stagedCat));
  memset(&workCat, 0, sizeof(workCat));

  rc = doltliteGetHeadCatalogHash(db, &headCat);
  if( rc!=SQLITE_OK ) return rc;
  doltliteGetSessionStaged(db, &stagedCat);
  if( prollyHashIsEmpty(&stagedCat) ) stagedCat = headCat;
  rc = doltliteFlushCatalogToHash(db, &workCat);
  if( rc!=SQLITE_OK ) return rc;

  if( pCur->pseudoFilter!=1 ){
    rc = computeCatalogPairBatch(pCur, db, &stagedCat, &headCat, "STAGED");
    if( rc!=SQLITE_OK ) return rc;
  }
  if( pCur->pseudoFilter!=2 ){
    pCur->ignoreUntracked = 1;
    rc = computeCatalogPairBatch(pCur, db, &workCat, &stagedCat, "WORKING");
    pCur->ignoreUntracked = 0;
    if( rc!=SQLITE_OK ) return rc;
  }
  return SQLITE_OK;
}

static int computeCommitBatch(DoltliteDiffCursor *pCur, sqlite3 *db,
                              const DoltliteCommit *pCommit,
                              const char *zCommitHex){
  struct TableEntry *aChild = 0, *aParent = 0;
  int nChild = 0, nParent = 0;
  int rc;
  const ProllyHash *pParentHash = doltliteCommitParentHash(pCommit, 0);
  int hasParent = (pParentHash && !prollyHashIsEmpty(pParentHash));

  if( pCur->zFilterTable && strcmp(pCur->zFilterTable, "dolt_schemas")!=0 ){
    ProllyHash parentCat;
    memset(&parentCat, 0, sizeof(parentCat));
    if( hasParent ){
      rc = doltliteCommitCatalogHash(db, pParentHash, &parentCat);
      if( rc!=SQLITE_OK ) return rc;
    }
    return diffFilteredTableRoots(pCur, db, &pCommit->catalogHash, &parentCat,
                                  zCommitHex, pCommit);
  }

  rc = doltliteLoadCatalog(db, &pCommit->catalogHash, &aChild, &nChild, 0);
  if( rc!=SQLITE_OK ) return rc;

  if( hasParent ){
    ProllyHash parentCat;
    rc = doltliteCommitCatalogHash(db, pParentHash, &parentCat);
    if( rc==SQLITE_OK ){
      rc = doltliteLoadCatalog(db, &parentCat, &aParent, &nParent, 0);
    }
    if( rc!=SQLITE_OK ){
      doltliteFreeCatalog(aChild, nChild);
      return rc;
    }
  }

  {
    SchemaEntry *aChildRows = 0, *aParentRows = 0;
    int nChildRows = 0, nParentRows = 0;
    ProllyHash parentCat;
    memset(&parentCat, 0, sizeof(parentCat));
    if( hasParent ){
      rc = doltliteCommitCatalogHash(db, pParentHash, &parentCat);
      if( rc!=SQLITE_OK ){
        doltliteFreeCatalog(aChild, nChild);
        doltliteFreeCatalog(aParent, nParent);
        return rc;
      }
    }
    rc = loadIndexSchemaRows(db, &pCommit->catalogHash,
                             &aChildRows, &nChildRows);
    if( rc==SQLITE_OK && hasParent ){
      rc = loadIndexSchemaRows(db, &parentCat, &aParentRows, &nParentRows);
    }
    if( rc==SQLITE_OK ){
      rc = diffCatalogPair(pCur, db, aChild, nChild, aParent, nParent,
                           aChildRows, nChildRows, aParentRows, nParentRows,
                           zCommitHex, pCommit);
    }
    freeSchemaEntries(aChildRows, nChildRows);
    freeSchemaEntries(aParentRows, nParentRows);
  }

  doltliteFreeCatalog(aChild, nChild);
  doltliteFreeCatalog(aParent, nParent);
  return rc;
}

static int diffAdvance(DoltliteDiffCursor *pCur, sqlite3 *db){
  int rc;

  if( pCur->iBatch < pCur->nBatch ){
    pCur->hasRow = 1;
    return SQLITE_OK;
  }

  freeBatch(pCur);

  if( pCur->phase==0 ){
    pCur->phase = 1;
    rc = computeWorkingBatch(pCur, db);
    if( rc!=SQLITE_OK ) return rc;
    if( pCur->nBatch>0 ){
      pCur->hasRow = 1;
      return SQLITE_OK;
    }
  }

  for(;;){
    ProllyHash cur;
    DoltliteCommit commit;
    char zHex[PROLLY_HASH_SIZE*2+1];
    int hasHash;

    rc = doltliteCommitQueueNext(&pCur->queue, &cur, &hasHash);
    if( rc!=SQLITE_OK ) return rc;
    if( !hasHash ) break;

    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, &cur, &commit);
    if( rc!=SQLITE_OK ) return rc;

    doltliteHashToHex(&cur, zHex);
    rc = computeCommitBatch(pCur, db, &commit, zHex);
    if( rc!=SQLITE_OK ){
      doltliteCommitClear(&commit);
      return rc;
    }

    if( !pCur->singleCommit ){
      rc = doltliteCommitQueueEnqueueParents(&pCur->queue, &commit);
      if( rc!=SQLITE_OK ){
        doltliteCommitClear(&commit);
        return rc;
      }
    }
    doltliteCommitClear(&commit);

    if( pCur->nBatch>0 ){
      pCur->hasRow = 1;
      return SQLITE_OK;
    }
  }

  pCur->hasRow = 0;
  return SQLITE_OK;
}

static void diffCursorReset(DoltliteDiffCursor *pCur){
  freeBatch(pCur);
  doltliteCommitQueueClear(&pCur->queue);
  sqlite3_free(pCur->zFilterTable);
  pCur->zFilterTable = 0;
  pCur->phase = 0;
  pCur->hasRow = 0;
  pCur->pseudoFilter = 0;
  pCur->ignoreUntracked = 0;
}

static int diffBestIndex(sqlite3_vtab *pVtab, sqlite3_index_info *pInfo){
  int iTableName = -1;
  int iCommitHash = -1;
  int i;
  int argvIdx = 1;
  int idxNum = 0;
  (void)pVtab;

  for(i=0; i<pInfo->nConstraint; i++){
    if( !pInfo->aConstraint[i].usable ) continue;
    if( pInfo->aConstraint[i].op!=SQLITE_INDEX_CONSTRAINT_EQ ) continue;
    if( !doltliteVtabConstraintIsBinary(pInfo, i) ) continue;
    switch( pInfo->aConstraint[i].iColumn ){
      case DIFF_COL_TABLE_NAME:
        if( iTableName<0 ) iTableName = i;
        break;
      case DIFF_COL_COMMIT_HASH:
        if( iCommitHash<0 ) iCommitHash = i;
        break;
    }
  }

  if( iCommitHash>=0 ){
    pInfo->aConstraintUsage[iCommitHash].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iCommitHash].omit = 0;
    idxNum |= DIFF_IDX_COMMIT_HASH;
  }
  if( iTableName>=0 ){
    pInfo->aConstraintUsage[iTableName].argvIndex = argvIdx++;
    pInfo->aConstraintUsage[iTableName].omit = 0;
    idxNum |= DIFF_IDX_TABLE_NAME;
  }

  pInfo->idxNum = idxNum;
  if( idxNum & DIFF_IDX_COMMIT_HASH ){
    pInfo->estimatedCost = 10.0;
    pInfo->estimatedRows = 1;
  }else if( idxNum & DIFF_IDX_TABLE_NAME ){
    pInfo->estimatedCost = 1000.0;
    pInfo->estimatedRows = 100;
  }else{
    pInfo->estimatedCost = 100000.0;
    pInfo->estimatedRows = 100;
  }
  return SQLITE_OK;
}

static int diffOpen(sqlite3_vtab *pVtab, sqlite3_vtab_cursor **ppCursor){
  (void)pVtab;
  return doltliteVtabOpenCursor(ppCursor, sizeof(DoltliteDiffCursor));
}

static int diffClose(sqlite3_vtab_cursor *pCursor){
  DoltliteDiffCursor *pCur = (DoltliteDiffCursor*)pCursor;
  diffCursorReset(pCur);
  sqlite3_free(pCur);
  return SQLITE_OK;
}

static int diffFilter(sqlite3_vtab_cursor *pCursor,
    int idxNum, const char *idxStr, int argc, sqlite3_value **argv){
  DoltliteDiffCursor *pCur = (DoltliteDiffCursor*)pCursor;
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)pCursor->pVtab;
  sqlite3 *db = pVtab->db;
  ChunkStore *cs;
  ProllyHash head;
  ProllyHash startHash;
  int argIdx = 0;
  int rc;
  int useStart = 0;
  int workingOnly = 0;
  const char *zHashArg = 0;
  (void)idxStr;

  diffCursorReset(pCur);
  memset(&startHash, 0, sizeof(startHash));

  if( (idxNum & DIFF_IDX_COMMIT_HASH) && argIdx<argc ){
    rc = doltliteValueText(argv[argIdx], &zHashArg);
    if( rc!=SQLITE_OK ) return rc;
    if( !zHashArg || doltliteValueHasNul(argv[argIdx]) ) return SQLITE_OK;
    argIdx++;
    if( strcmp(zHashArg, "WORKING")==0 ){
      workingOnly = 1;
      pCur->pseudoFilter = 1;
    }else if( strcmp(zHashArg, "STAGED")==0 ){
      workingOnly = 1;
      pCur->pseudoFilter = 2;
    }else if( doltliteHexToHash(zHashArg, &startHash)==SQLITE_OK
              && !prollyHashIsEmpty(&startHash) ){
      useStart = 1;
    }else{
      return SQLITE_OK;
    }
  }

  if( (idxNum & DIFF_IDX_TABLE_NAME) && argIdx<argc ){
    const char *z;
    /* NULL name matches no table. Unset filter would mean "no filter"; xBestIndex omits it. */
    rc = doltliteValueText(argv[argIdx], &z);
    if( rc!=SQLITE_OK ) return rc;
    if( !z || doltliteValueHasNul(argv[argIdx]) ) return SQLITE_OK;
    argIdx++;
    pCur->zFilterTable = sqlite3_mprintf("%s", z);
    if( !pCur->zFilterTable ) return SQLITE_NOMEM;
  }

  cs = doltliteGetChunkStore(db);
  if( !cs ) return SQLITE_OK;

  if( useStart ){
    int reachable = 0;
    doltliteGetSessionHead(db, &head);
    if( prollyHashIsEmpty(&head) ) return SQLITE_OK;
    rc = doltliteCommitIsReachable(db, &head, &startHash, &reachable);
    if( rc!=SQLITE_OK ) return rc;
    if( !reachable ) return SQLITE_OK;
    head = startHash;
    pCur->singleCommit = 1;
  }else if( workingOnly ){
    pCur->phase = 0;
    rc = computeWorkingBatch(pCur, db);
    if( rc!=SQLITE_OK ) return rc;
    pCur->phase = 2;
    if( pCur->nBatch>0 ){
      pCur->hasRow = 1;
    }
    return SQLITE_OK;
  }else{
    doltliteGetSessionHead(db, &head);
    pCur->singleCommit = 0;
  }

  if( !prollyHashIsEmpty(&head) ){
    rc = doltliteCommitQueueInit(&pCur->queue, &head);
    if( rc!=SQLITE_OK ) return rc;
  }

  if( useStart ){
    pCur->phase = 1;
  }else{
    pCur->phase = 0;
  }
  return diffAdvance(pCur, db);
}

static int diffNext(sqlite3_vtab_cursor *pCursor){
  DoltliteDiffCursor *pCur = (DoltliteDiffCursor*)pCursor;
  DoltliteSimpleVtab *pVtab = (DoltliteSimpleVtab*)pCursor->pVtab;
  pCur->iBatch++;
  return diffAdvance(pCur, pVtab->db);
}

static int diffEof(sqlite3_vtab_cursor *pCursor){
  return !((DoltliteDiffCursor*)pCursor)->hasRow;
}

static int diffColumn(sqlite3_vtab_cursor *pCursor,
    sqlite3_context *ctx, int iCol){
  DoltliteDiffCursor *pCur = (DoltliteDiffCursor*)pCursor;
  DiffSummaryRow *r;
  if( !pCur->hasRow || pCur->iBatch >= pCur->nBatch ) return SQLITE_OK;
  r = &pCur->aBatch[pCur->iBatch];
  switch( iCol ){
    case DIFF_COL_COMMIT_HASH:
      sqlite3_result_text(ctx, r->zCommitHex, -1, SQLITE_TRANSIENT);
      break;
    case DIFF_COL_COMMITTER:
      if( r->zCommitter ){
        sqlite3_result_text(ctx, r->zCommitter, -1, SQLITE_TRANSIENT);
      }else{
        sqlite3_result_null(ctx);
      }
      break;
    case DIFF_COL_EMAIL:
      if( r->zEmail ){
        sqlite3_result_text(ctx, r->zEmail, -1, SQLITE_TRANSIENT);
      }else{
        sqlite3_result_null(ctx);
      }
      break;
    case DIFF_COL_DATE: {
      if( r->timestamp==0 && r->zCommitter==0 ){
        sqlite3_result_null(ctx);
      }else{
        doltliteResultTimestamp(ctx, r->timestamp);
      }
      break;
    }
    case DIFF_COL_MESSAGE:
      if( r->zMessage ){
        sqlite3_result_text(ctx, r->zMessage, -1, SQLITE_TRANSIENT);
      }else{
        sqlite3_result_null(ctx);
      }
      break;
    case DIFF_COL_DATA_CHANGE:
      sqlite3_result_int(ctx, r->dataChange ? 1 : 0);
      break;
    case DIFF_COL_SCHEMA_CHANGE:
      sqlite3_result_int(ctx, r->schemaChange ? 1 : 0);
      break;
    case DIFF_COL_TABLE_NAME:
      sqlite3_result_text(ctx, r->zTableName, -1, SQLITE_TRANSIENT);
      break;
    default:
      sqlite3_result_null(ctx);
      break;
  }
  return SQLITE_OK;
}

static int diffRowid(sqlite3_vtab_cursor *pCursor, sqlite3_int64 *pRowid){
  DoltliteDiffCursor *pCur = (DoltliteDiffCursor*)pCursor;
  DiffSummaryRow *r = &pCur->aBatch[pCur->iBatch];
  u64 h = doltliteFnv1aStr(DOLTLITE_FNV1A_OFFSET, r->zCommitHex);
  h = doltliteFnv1aSep(h);
  h = doltliteFnv1aStr(h, r->zTableName);
  *pRowid = doltliteFnv1aRowid(h);
  return SQLITE_OK;
}

static sqlite3_module doltliteDiffModule = {
  0, 0, doltliteVtabConnectSchema, diffBestIndex, doltliteVtabDisconnect, 0,
  diffOpen, diffClose, diffFilter, diffNext, diffEof,
  diffColumn, diffRowid,
  0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0
};

int doltliteDiffRegister(sqlite3 *db){
  return doltliteCreateShieldedModule(db, "dolt_diff", &doltliteDiffModule,
                                      (void*)diffSchema);
}

static int rangeSetErr(sqlite3_vtab *pVtab, char *zMsg, int errRc){
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = zMsg;
  return zMsg ? errRc : SQLITE_NOMEM;
}

static int rangeMapCsErr(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  const DoltliteRefRangeOpts *pOpts,
  int rc
){
  if( !(pOpts->flags & DOLTLITE_RANGE_F_MAP_CS_ERR) ) return SQLITE_OK;
  sqlite3_free(pVtab->zErrMsg);
  pVtab->zErrMsg = 0;
  return doltliteVtabMapChunkSourceError(pVtab, db, rc, SQLITE_OK);
}

static int rangeRefError(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  const DoltliteRefRangeOpts *pOpts,
  const char *zWhich,
  const char *zRef,
  const char *zRangeSpec,
  int rc
){
  const char *zPrefix = pOpts->zVtabPrefix ? pOpts->zVtabPrefix : "";
  const char *zSuffix = pOpts->zVtabSuffix ? pOpts->zVtabSuffix : "";
  int csRc = rangeMapCsErr(db, pVtab, pOpts, rc);
  if( csRc!=SQLITE_OK ) return csRc;
  if( rc!=SQLITE_NOTFOUND && rc!=SQLITE_ERROR ) return rc;
  switch( pOpts->eErrStyle ){
    case DOLTLITE_RANGE_ERR_SCHEMA_DIFF:
      return rangeSetErr(pVtab, sqlite3_mprintf(
          "%s: %s '%s' could not be resolved",
          zPrefix, zWhich, zRef ? zRef : ""), SQLITE_ERROR);
    case DOLTLITE_RANGE_ERR_PATCH:
      return rangeSetErr(pVtab, sqlite3_mprintf(
          "%s: ref '%s' could not be resolved",
          zPrefix, zRef ? zRef : ""), SQLITE_ERROR);
    case DOLTLITE_RANGE_ERR_DIFF_TABLE:
      if( zRangeSpec ){
        return rangeSetErr(pVtab, sqlite3_mprintf(
            "%s%s: invalid revision range '%s'",
            zPrefix, zSuffix, zRangeSpec), SQLITE_ERROR);
      }
      /* fall through */
    default:
      return rangeSetErr(pVtab, sqlite3_mprintf(
          "%s%s: %s: %s", zPrefix, zSuffix,
          rc==SQLITE_NOTFOUND ? "ref not found" : "invalid ref",
          zRef ? zRef : ""), SQLITE_ERROR);
  }
}

static int rangeLoadCommitEnd(
  sqlite3 *db,
  const ProllyHash *pCommit,
  int flags,
  DoltliteRefEnd *pEnd
){
  int rc;
  memset(pEnd, 0, sizeof(*pEnd));
  pEnd->commitHash = *pCommit;
  if( flags & DOLTLITE_RANGE_F_TIMESTAMPS ){
    DoltliteCommit commit;
    memset(&commit, 0, sizeof(commit));
    rc = doltliteLoadCommit(db, pCommit, &commit);
    if( rc!=SQLITE_OK ) return rc;
    pEnd->catHash = commit.catalogHash;
    pEnd->date = commit.timestamp;
    pEnd->hasDate = 1;
    doltliteCommitClear(&commit);
  }else{
    rc = doltliteCommitCatalogHash(db, pCommit, &pEnd->catHash);
    if( rc!=SQLITE_OK ) return rc;
  }
  if( flags & DOLTLITE_RANGE_F_LABELS ){
    doltliteHashToHex(pCommit, pEnd->zLabel);
  }
  return SQLITE_OK;
}

static int rangeResolveEnd(
  sqlite3 *db,
  const char *zRef,
  int flags,
  int bNeedCommit,
  i64 *pNowCache,
  DoltliteRefEnd *pEnd
){
  int rc;
  memset(pEnd, 0, sizeof(*pEnd));
  pEnd->isWorking = (u8)doltliteRefIsWorking(zRef);
  pEnd->isStaged = (u8)doltliteRefIsStaged(zRef);
  if( pEnd->isWorking || pEnd->isStaged ){
    rc = doltliteResolveCatalogHashForRef(db, zRef, &pEnd->catHash);
    if( rc!=SQLITE_OK ) return rc;
    if( flags & DOLTLITE_RANGE_F_LABELS ){
      memcpy(pEnd->zLabel, pEnd->isWorking ? "WORKING" : "STAGED",
             pEnd->isWorking ? 8 : 7);
    }
    if( flags & DOLTLITE_RANGE_F_TIMESTAMPS ){
      if( !*pNowCache ){
        rc = sqlite3OsCurrentTimeInt64(db->pVfs, pNowCache);
        if( rc!=SQLITE_OK ) return rc;
      }
      pEnd->date = *pNowCache/1000 - 10000*(i64)21086676;
      pEnd->hasDate = 1;
    }
    return SQLITE_OK;
  }
  if( bNeedCommit ){
    ProllyHash commitHash;
    rc = doltliteResolveRef(db, zRef, &commitHash);
    if( rc!=SQLITE_OK ) return rc;
    return rangeLoadCommitEnd(db, &commitHash, flags, pEnd);
  }
  return doltliteResolveCatalogHashForRef(db, zRef, &pEnd->catHash);
}

static int rangeArgText(
  sqlite3_vtab *pVtab,
  sqlite3_value *pVal,
  const char *zPrefix,
  const char *zSuffix,
  const char **pzOut
){
  if( zSuffix && zSuffix[0] ){
    return doltliteVtabArgText2(pVtab, pVal, zPrefix, zSuffix, pzOut);
  }
  return doltliteVtabArgText(pVtab, pVal, zPrefix, pzOut);
}

static int rangeBadSpecError(
  sqlite3_vtab *pVtab,
  const DoltliteRefRangeOpts *pOpts,
  const char *zArg1,
  int bNotRange
){
  const char *zPrefix = pOpts->zVtabPrefix ? pOpts->zVtabPrefix : "";
  const char *zSuffix = pOpts->zVtabSuffix ? pOpts->zVtabSuffix : "";
  switch( pOpts->eErrStyle ){
    case DOLTLITE_RANGE_ERR_DIFF_STAT:
      return rangeSetErr(pVtab, bNotRange
          ? sqlite3_mprintf("%s requires from_ref and to_ref", zPrefix)
          : sqlite3_mprintf("%s: invalid range: %s", zPrefix, zArg1),
          SQLITE_ERROR);
    case DOLTLITE_RANGE_ERR_SCHEMA_DIFF:
      return rangeSetErr(pVtab, sqlite3_mprintf(
          "Invalid argument to %s: %s", zPrefix, zArg1), SQLITE_ERROR);
    case DOLTLITE_RANGE_ERR_PATCH:
      return rangeSetErr(pVtab, sqlite3_mprintf(
          "%s: invalid arguments near '%s'", zPrefix, zArg1), SQLITE_ERROR);
    case DOLTLITE_RANGE_ERR_DIFF_TABLE:
      return bNotRange
          ? rangeSetErr(pVtab, sqlite3_mprintf(
                "%s%s requires a '..' or '...' revision range",
                zPrefix, zSuffix), SQLITE_MISMATCH)
          : rangeSetErr(pVtab, sqlite3_mprintf(
                "%s%s: invalid revision range '%s'",
                zPrefix, zSuffix, zArg1), SQLITE_ERROR);
    default:
      return rangeSetErr(pVtab, bNotRange
          ? sqlite3_mprintf(
                "%s requires both a from and a to revision", zPrefix)
          : sqlite3_mprintf(
                "%s: invalid revision range '%s'", zPrefix, zArg1),
          SQLITE_ERROR);
  }
}

int doltliteResolveRefRange(
  sqlite3 *db,
  sqlite3_vtab *pVtab,
  int idxMask,
  int argc,
  sqlite3_value **argv,
  const DoltliteRefRangeOpts *pOpts,
  DoltliteRefRange *pOut
){
  const char *zPrefix = pOpts->zVtabPrefix ? pOpts->zVtabPrefix : "";
  const char *zSuffix = pOpts->zVtabSuffix ? pOpts->zVtabSuffix : "";
  const char *azArg[3] = {0, 0, 0};
  const char *zFrom = 0, *zTo = 0, *zRangeSpec = 0;
  char *zLeft = 0, *zRight = 0;
  int rangeType = DOLTLITE_RANGE_NONE;
  int i, iArg = 0, bNeedCommit;
  i64 nowCache = 0;
  int rc = SQLITE_OK;

  memset(pOut, 0, sizeof(*pOut));

  if( pOpts->eErrStyle==DOLTLITE_RANGE_ERR_DIFF_STAT && (idxMask & 1)==0 ){
    return rangeSetErr(pVtab, sqlite3_mprintf(
        "%s requires from_ref and to_ref", zPrefix), SQLITE_ERROR);
  }

  if( pOpts->eErrStyle==DOLTLITE_RANGE_ERR_PATCH ){
    for(i=0; i<3; i++){
      if( (idxMask & (1<<i)) && iArg<argc ){
        rc = doltliteValueText(argv[iArg++], &azArg[i]);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    if( !azArg[0] || ((idxMask & 2) && !azArg[1])
     || ((idxMask & 4) && !azArg[2]) ){
      return rangeSetErr(pVtab, sqlite3_mprintf(
          "%s: invalid arguments", zPrefix), SQLITE_ERROR);
    }
    for(i=0; i<iArg; i++){
      const char *zTmp = 0;
      rc = doltliteVtabArgText(pVtab, argv[i], zPrefix, &zTmp);
      if( rc!=SQLITE_OK ) return rc;
    }
  }else if( pOpts->eErrStyle==DOLTLITE_RANGE_ERR_DIFF_TABLE
         && (idxMask & 2)==0 && (idxMask & 1)!=0 && argc>=1 ){
    rc = doltliteValueText(argv[0], &azArg[0]);
    if( rc!=SQLITE_OK ) return rc;
    if( !azArg[0] ){
      return rangeBadSpecError(pVtab, pOpts, "", 1);
    }
    if( doltliteValueHasNul(argv[0]) ){
      return doltliteVtabArgText2(pVtab, argv[0], zPrefix, zSuffix, &azArg[0]);
    }
  }else{
    for(i=0; i<3; i++){
      if( (idxMask & (1<<i)) && iArg<argc ){
        rc = rangeArgText(pVtab, argv[iArg++], zPrefix, zSuffix, &azArg[i]);
        if( rc!=SQLITE_OK ) return rc;
      }
    }
    if( !azArg[0] ){
      return rangeSetErr(pVtab, sqlite3_mprintf(
          "%s requires from_ref and to_ref", zPrefix), SQLITE_ERROR);
    }
  }

  if( (pOpts->flags & DOLTLITE_RANGE_F_TABLE_ARG) || !azArg[1] ){
    rc = doltliteSplitRevisionRange(azArg[0], &zLeft, &zRight, &rangeType);
    if( rc==SQLITE_OK ){
      if( azArg[2] ){
        rc = rangeSetErr(pVtab,
            pOpts->eErrStyle==DOLTLITE_RANGE_ERR_SCHEMA_DIFF
              ? sqlite3_mprintf("Invalid argument to %s: %s", zPrefix, azArg[0])
              : sqlite3_mprintf("%s: invalid arguments near '%s'",
                                zPrefix, azArg[0]),
            SQLITE_ERROR);
        goto done;
      }
      zFrom = zLeft;
      zTo = zRight;
      pOut->zTableFilter = azArg[1];
      pOut->rangeType = rangeType;
      zRangeSpec = azArg[0];
    }else if( rc==SQLITE_NOTFOUND && azArg[1] ){
      zFrom = azArg[0];
      zTo = azArg[1];
      pOut->zTableFilter = azArg[2];
      rangeType = DOLTLITE_RANGE_NONE;
      rc = SQLITE_OK;
    }else if( rc!=SQLITE_NOMEM ){
      rc = rangeBadSpecError(pVtab, pOpts, azArg[0], rc==SQLITE_NOTFOUND);
      goto done;
    }else{
      goto done;
    }
  }else{
    zFrom = azArg[0];
    zTo = azArg[1];
  }

  bNeedCommit = (rangeType==DOLTLITE_RANGE_THREE_DOT)
             || (pOpts->flags
                 & (DOLTLITE_RANGE_F_LABELS | DOLTLITE_RANGE_F_TIMESTAMPS))!=0;

  rc = rangeResolveEnd(db, zFrom, pOpts->flags, bNeedCommit, &nowCache,
                       &pOut->from);
  if( rc!=SQLITE_OK ){
    rc = rangeRefError(db, pVtab, pOpts, "from_ref", zFrom, zRangeSpec, rc);
    goto done;
  }
  rc = rangeResolveEnd(db, zTo, pOpts->flags, bNeedCommit, &nowCache,
                       &pOut->to);
  if( rc!=SQLITE_OK ){
    rc = rangeRefError(db, pVtab, pOpts, "to_ref", zTo, zRangeSpec, rc);
    goto done;
  }

  if( rangeType==DOLTLITE_RANGE_THREE_DOT ){
    ProllyHash ancestor;
    if( prollyHashIsEmpty(&pOut->from.commitHash)
     || prollyHashIsEmpty(&pOut->to.commitHash) ){
      int bFromEmpty = prollyHashIsEmpty(&pOut->from.commitHash);
      const char *zBad = bFromEmpty ? zFrom : zTo;
      int bWorkspace = bFromEmpty
          ? (pOut->from.isWorking || pOut->from.isStaged)
          : (pOut->to.isWorking || pOut->to.isStaged);
      if( pOpts->eErrStyle==DOLTLITE_RANGE_ERR_PATCH ){
        rc = rangeSetErr(pVtab, sqlite3_mprintf(
            "%s: three-dot range requires commit refs, not '%s'",
            zPrefix, zBad), SQLITE_ERROR);
      }else if( pOpts->eErrStyle==DOLTLITE_RANGE_ERR_DIFF_TABLE
             || pOpts->eErrStyle==DOLTLITE_RANGE_ERR_SCHEMAS ){
        rc = rangeBadSpecError(pVtab, pOpts, azArg[0], 0);
      }else if( bWorkspace ){
        rc = rangeRefError(db, pVtab, pOpts,
                           bFromEmpty ? "from_ref" : "to_ref",
                           zBad, 0, SQLITE_NOTFOUND);
      }else{
        rc = rangeSetErr(pVtab, sqlite3_mprintf(
            "%s: three-dot range requires commit refs", zPrefix), SQLITE_ERROR);
      }
      goto done;
    }
    rc = doltliteFindAncestor(db, &pOut->from.commitHash,
                              &pOut->to.commitHash, &ancestor);
    if( rc!=SQLITE_OK ){
      int csRc = rangeMapCsErr(db, pVtab, pOpts, rc);
      if( csRc!=SQLITE_OK ){ rc = csRc; goto done; }
      if( pOpts->eErrStyle==DOLTLITE_RANGE_ERR_SCHEMA_DIFF
       && rc==SQLITE_NOTFOUND ){
        rc = rangeSetErr(pVtab, sqlite3_mprintf(
            "%s: no common ancestor for '%s...%s'", zPrefix, zFrom, zTo),
            SQLITE_ERROR);
      }else if( (pOpts->eErrStyle==DOLTLITE_RANGE_ERR_DIFF_TABLE
              || pOpts->eErrStyle==DOLTLITE_RANGE_ERR_SCHEMAS)
             && (rc==SQLITE_NOTFOUND || rc==SQLITE_ERROR) ){
        rc = rangeBadSpecError(pVtab, pOpts, azArg[0], 0);
      }
      goto done;
    }
    rc = rangeLoadCommitEnd(db, &ancestor, pOpts->flags, &pOut->from);
    if( rc!=SQLITE_OK ){
      char zAncHex[PROLLY_HASH_SIZE*2+1];
      doltliteHashToHex(&ancestor, zAncHex);
      rc = rangeRefError(db, pVtab, pOpts, "from_ref", zAncHex, zRangeSpec, rc);
      goto done;
    }
  }

done:
  sqlite3_free(zLeft);
  sqlite3_free(zRight);
  return rc;
}

#endif
