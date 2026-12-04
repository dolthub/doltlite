#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "vdbeInt.h"
#include "prolly_hash.h"
#include "prolly_hashset.h"
#include "chunk_store.h"
#include "prolly_cursor.h"
#include "prolly_cache.h"
#include "prolly_diff.h"
#include "doltlite_commit.h"
#include "doltlite_record.h"
#include "doltlite_internal.h"
#include "doltlite_merge_int.h"
#include <stddef.h>
#include "doltlite_ignore.h"

#include <string.h>
#include <ctype.h>
#include <time.h>

int doltliteLoadFirstParentCommit(
  sqlite3 *db,
  const DoltliteCommit *pCommit,
  DoltliteCommit *pParentCommit
){
  const ProllyHash *pParent = doltliteCommitParentHash(pCommit, 0);
  if( !pParent || prollyHashIsEmpty(pParent) ){
    return SQLITE_EMPTY;
  }
  return doltliteLoadCommit(db, pParent, pParentCommit);
}

int doltliteLoadHeadAndParentedCommit(
  sqlite3 *db,
  const ProllyHash *pTargetHash,
  ProllyHash *pOurHead,
  DoltliteCommit *pTargetCommit,
  DoltliteCommit *pParentCommit,
  DoltliteCommit *pOurCommit
){
  int rc = doltliteLoadCommit(db, pTargetHash, pTargetCommit);
  if( rc!=SQLITE_OK ) return rc;

  if( doltliteCommitParentCount(pTargetCommit)==0 ){
    return SQLITE_EMPTY;
  }

  rc = doltliteLoadFirstParentCommit(db, pTargetCommit, pParentCommit);
  if( rc!=SQLITE_OK ) return rc;

  doltliteGetSessionHead(db, pOurHead);
  if( prollyHashIsEmpty(pOurHead) ){
    return SQLITE_DONE;
  }

  rc = doltliteLoadCommit(db, pOurHead, pOurCommit);
  return rc;
}

typedef struct ApplyAbortRefsCtx ApplyAbortRefsCtx;
struct ApplyAbortRefsCtx {
  const char *zBranch;
  const ProllyHash *pExpectedHead;
  const ProllyHash *pCatalog;
  const ProllyHash *pWsBasis;
  int bPeerWrote;
};

static int applyAbortRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  ApplyAbortRefsCtx *p = (ApplyAbortRefsCtx*)pArg;
  ProllyHash head;
  int rc;
  rc = chunkStoreFindBranch(cs, p->zBranch, &head);
  if( rc!=SQLITE_OK ) return rc;
  if( prollyHashCompare(&head, p->pExpectedHead)!=0 ) return SQLITE_OK;
  /* A peer published the working set since this op began; it is on disk and
  ** restoring ours over it would erase it. */
  rc = doltliteBranchWorkingSetUnmoved(cs, p->zBranch, p->pWsBasis);
  if( rc==SQLITE_BUSY ){
    p->bPeerWrote = 1;
    return SQLITE_OK;
  }
  if( rc!=SQLITE_OK ) return rc;
  return doltliteUpdateBranchWorkingState(
      db, p->zBranch, p->pCatalog, p->pExpectedHead);
}

static int applyRestoreOriginalBranch(
  sqlite3 *db,
  const char *zBranch,
  const ProllyHash *pHead,
  const ProllyHash *pCatalog,
  const ProllyHash *pWsBasis,
  int opRc
){
  ApplyAbortRefsCtx ctx;
  int rc;
  memset(&ctx, 0, sizeof(ctx));
  ctx.zBranch = zBranch;
  ctx.pExpectedHead = pHead;
  ctx.pCatalog = pCatalog;
  ctx.pWsBasis = pWsBasis;
  rc = doltliteMutateRefs(db, applyAbortRefs, &ctx);
  if( ctx.bPeerWrote ){
    doltliteInvalidateSessionWorkingState(db);
  }else if( db->autoCommit ){
    doltliteAdoptRollbackBaseline(db, pCatalog);
  }
  return rc==SQLITE_OK ? opRc : rc;
}

static int cherryPickRestoreAndPersist(
  sqlite3 *db,
  DoltliteTxnState *pSaved,
  const ProllyHash *pNewHead,
  int opRc
){
  ProllyHash savedHead = pSaved->sessionHead;
  ProllyHash diskHead;
  ProllyHash sessionHead;
  ChunkStore *cs = doltliteGetChunkStore(db);
  int found = 0;

  /* CompareAndAdvanceBranch can return an error after the new tip is already
  ** on disk with a matching working set. Restoring the pre-op working set
  ** then binds working-commit to the old tip; reopen discards that blob
  ** (working-commit != HEAD) and leaves staged empty. */
  memset(&diskHead, 0, sizeof(diskHead));
  doltliteGetSessionHead(db, &sessionHead);
  if( cs
   && chunkStoreReadDiskBranchTip(
        cs, doltliteGetSessionBranch(db), &diskHead, &found)==SQLITE_OK
   && found
   && prollyHashCompare(&diskHead, &savedHead)!=0
   && prollyHashCompare(&diskHead, pNewHead)==0
   && prollyHashCompare(&diskHead, &sessionHead)==0 ){
    doltliteTxnStateClear(pSaved);
    return opRc;
  }

  return doltliteRestoreTxnStateOnFailure(db, pSaved, opRc);
}

typedef struct ApplyTableNames ApplyTableNames;
struct ApplyTableNames {
  char **az;
  int n;
  int nAlloc;
};

static int applyCollectTableName(
  void *pCtx,
  const char *zName,
  int nRows
){
  ApplyTableNames *p = (ApplyTableNames*)pCtx;
  char *zCopy;
  int rc;
  (void)nRows;
  if( !zName || !zName[0] ) return SQLITE_OK;
  rc = DOLTLITE_GROW_ARRAY(&p->az, &p->nAlloc, p->n + 1, 8);
  if( rc!=SQLITE_OK ) return rc;
  zCopy = sqlite3_mprintf("%s", zName);
  if( !zCopy ) return SQLITE_NOMEM;
  p->az[p->n++] = zCopy;
  return SQLITE_OK;
}

static int applyNameInList(char **az, int n, const char *zName){
  int i;
  if( !zName ) return 0;
  for(i=0; i<n; i++){
    if( az[i] && strcmp(az[i], zName)==0 ) return 1;
  }
  return 0;
}

static int applyVtabConflicted(
  sqlite3 *db,
  const SchemaEntry *pVtab,
  char **azNames,
  int nNames
){
  int i;
  if( applyNameInList(azNames, nNames, pVtab->zName) ) return 1;
  for(i=0; i<nNames; i++){
    if( azNames[i] && doltliteVtabShadowNameMatch(db, pVtab, azNames[i]) ){
      return 1;
    }
  }
  return 0;
}

/* Tables with merge artifacts keep their pre-merge staged data and schema,
** while working keeps the merged catalog. */
static int applyStageCleanTables(
  sqlite3 *db,
  const ProllyHash *pBaseCat,
  const ProllyHash *pMergedCat,
  int includeViolations
){
  ChunkStore *cs;
  struct TableEntry *aBase = 0;
  struct TableEntry *aMerged = 0;
  struct TableEntry *pWorkMaster;
  struct TableEntry *pBaseMaster;
  struct TableEntry *pBaseEntry;
  ApplyTableNames names;
  SchemaEntry *aMergedSchema = 0;
  SchemaEntry *aBaseSchema = 0;
  int nMergedSchema = 0;
  int nBaseSchema = 0;
  Pgno offset = 0;
  const char **azTouched = 0;
  ProllyHash composedRoot;
  ProllyHash stagedHash;
  u8 *buf = 0;
  int nBuf = 0;
  int nBase = 0;
  int nMerged = 0;
  int nTouched = 0;
  int i;
  int rc;

  memset(&names, 0, sizeof(names));
  memset(&composedRoot, 0, sizeof(composedRoot));
  memset(&stagedHash, 0, sizeof(stagedHash));
  cs = doltliteGetChunkStore(db);
  if( !cs || !pBaseCat || !pMergedCat ) return SQLITE_ERROR;

  rc = doltliteForEachConflict(db, applyCollectTableName, &names);
  if( rc==SQLITE_OK && includeViolations ){
    rc = doltliteForEachConstraintViolationTable(db, applyCollectTableName, &names);
  }
  if( rc!=SQLITE_OK ) goto stage_done;
  rc = doltliteLoadCatalog(db, pMergedCat, &aMerged, &nMerged, 0);
  if( rc!=SQLITE_OK ) goto stage_done;
  rc = doltliteLoadCatalog(db, pBaseCat, &aBase, &nBase, 0);
  if( rc!=SQLITE_OK ) goto stage_done;
  rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pMergedCat,
                             &aMergedSchema, &nMergedSchema);
  if( rc!=SQLITE_OK ) goto stage_done;
  rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), pBaseCat,
                             &aBaseSchema, &nBaseSchema);
  if( rc!=SQLITE_OK ) goto stage_done;
  rc = doltliteDisjoinCatalogEntries(db, aMerged, nMerged, aBase, nBase,
                                     &offset);
  if( rc!=SQLITE_OK ) goto stage_done;
  for(i=0; i<nBaseSchema; i++){
    if( aBaseSchema[i].iRootpage>1 ) aBaseSchema[i].iRootpage += offset;
  }

  /* If any shadow table (or the vtab itself) is conflicted, expand the
  ** revert list to every sibling shadow table so STAGED never splits one
  ** virtual table across base and merged. */
  {
    int nOrig = names.n;
    int s, k;
    for(s=0; s<2; s++){
      SchemaEntry *aSch = s==0 ? aMergedSchema : aBaseSchema;
      int nSch = s==0 ? nMergedSchema : nBaseSchema;
      for(i=0; i<nSch; i++){
        if( !doltliteSchemaEntryIsVtab(&aSch[i]) ) continue;
        if( !applyVtabConflicted(db, &aSch[i], names.az, nOrig) ) continue;
        for(k=0; k<nMerged; k++){
          if( aMerged[k].iTable<=1 || !aMerged[k].zName ) continue;
          if( !doltliteVtabShadowNameMatch(db, &aSch[i], aMerged[k].zName) ){
            continue;
          }
          if( applyNameInList(names.az, names.n, aMerged[k].zName) ) continue;
          rc = applyCollectTableName(&names, aMerged[k].zName, 0);
          if( rc!=SQLITE_OK ) goto stage_done;
        }
        for(k=0; k<nBase; k++){
          if( aBase[k].iTable<=1 || !aBase[k].zName ) continue;
          if( !doltliteVtabShadowNameMatch(db, &aSch[i], aBase[k].zName) ){
            continue;
          }
          if( applyNameInList(names.az, names.n, aBase[k].zName) ) continue;
          rc = applyCollectTableName(&names, aBase[k].zName, 0);
          if( rc!=SQLITE_OK ) goto stage_done;
        }
      }
    }
  }

  for(i=0; i<names.n; i++){
    struct TableEntry *pMergedEntry;
    const char *zName = names.az[i];
    if( applyNameInList(names.az, i, zName) ) continue;
    pMergedEntry = doltliteFindTableByName(aMerged, nMerged, zName);
    pBaseEntry = doltliteFindTableByName(aBase, nBase, zName);
    if( !pMergedEntry || pMergedEntry->iTable<=1 ) continue;
    if( !pBaseEntry ){
      int j;
      addRemoveIndexEntriesOfTable(aMerged, &nMerged,
                                   aMergedSchema, nMergedSchema, zName);
      pMergedEntry = doltliteFindTableByName(aMerged, nMerged, zName);
      j = (int)(pMergedEntry-aMerged);
      sqlite3_free(pMergedEntry->zName);
      nMerged--;
      memmove(&aMerged[j], &aMerged[j+1],
              (nMerged-j)*(int)sizeof(*aMerged));
      continue;
    }
    pMergedEntry->root = pBaseEntry->root;
    pMergedEntry->schemaHash = pBaseEntry->schemaHash;
    pMergedEntry->flags = pBaseEntry->flags;
    /* The table's index rows come from the base master, so its index
    ** entries must too. */
    addRemoveIndexEntriesOfTable(aMerged, &nMerged,
                                 aMergedSchema, nMergedSchema, zName);
    rc = addAppendIndexEntriesOfTable(0, &aMerged, &nMerged, aBase, nBase,
                                      aBaseSchema, nBaseSchema, zName);
    if( rc!=SQLITE_OK ) goto stage_done;
  }

  if( nMerged + nMergedSchema + nBaseSchema > 0 ){
    azTouched = sqlite3_malloc64(
        ((sqlite3_uint64)nMerged + nMergedSchema + nBaseSchema)
        * sizeof(*azTouched));
    if( !azTouched ){
      rc = SQLITE_NOMEM;
      goto stage_done;
    }
  }
  for(i=0; i<nMerged; i++){
    if( aMerged[i].iTable<=1 || !aMerged[i].zName ) continue;
    if( applyNameInList(names.az, names.n, aMerged[i].zName) ) continue;
    if( sqlite3_stricmp(aMerged[i].zName, "dolt_rebase")==0 ) continue;
    azTouched[nTouched++] = aMerged[i].zName;
  }
  for(i=0; i<nMergedSchema; i++){
    if( !doltliteSchemaEntryIsVtab(&aMergedSchema[i]) ) continue;
    if( applyVtabConflicted(db, &aMergedSchema[i], names.az, names.n) ) continue;
    azTouched[nTouched++] = aMergedSchema[i].zName;
  }
  for(i=0; i<nBaseSchema; i++){
    if( !doltliteSchemaEntryIsVtab(&aBaseSchema[i]) ) continue;
    if( applyVtabConflicted(db, &aBaseSchema[i], names.az, names.n) ) continue;
    azTouched[nTouched++] = aBaseSchema[i].zName;
  }

  pWorkMaster = doltliteFindTableByNumber(aMerged, nMerged, 1);
  pBaseMaster = doltliteFindTableByNumber(aBase, nBase, 1);
  if( !pWorkMaster ){
    rc = SQLITE_CORRUPT;
    goto stage_done;
  }
  rc = doltliteBuildNamedStageMasterRoot(db,
      &pWorkMaster->root, pWorkMaster->flags,
      pBaseMaster ? &pBaseMaster->root : 0,
      pBaseMaster ? pBaseMaster->flags : 0,
      azTouched, nTouched, aMerged, nMerged, 1, &composedRoot, 0);
  if( rc!=SQLITE_OK ) goto stage_done;
  pWorkMaster->root = composedRoot;

  rc = doltliteSerializeCatalogEntries(db, aMerged, nMerged, &buf, &nBuf);
  if( rc==SQLITE_OK ){
    rc = chunkStorePut(cs, buf, nBuf, &stagedHash);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionStaged(db, &stagedHash);
  }

stage_done:
  sqlite3_free(buf);
  sqlite3_free(azTouched);
  doltliteFreeCatalog(aMerged, nMerged);
  doltliteFreeCatalog(aBase, nBase);
  freeSchemaEntries(aMergedSchema, nMergedSchema);
  freeSchemaEntries(aBaseSchema, nBaseSchema);
  doltliteFreeStringArray(names.az, names.n);
  return rc;
}

static int applySaveReplayMetadata(
  sqlite3 *db, const DoltliteTxnState *pSaved, int isRevert,
  const char *zMessage, const char *zName, const char *zEmail
){
  ProllyHash snapshot;
  u8 isRebasing = 0;
  int rc;
  doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
  if( isRebasing ) return SQLITE_OK;
  rc = doltliteCreateAndStoreCommit(db, &pSaved->sessionHead,
      &pSaved->sessionCatalogHash, zMessage, zName, zEmail, 0, 0, &snapshot);
  if( rc==SQLITE_OK ){
    rc = doltliteSetSessionReplayState(db,
        isRevert ? DOLTLITE_REPLAY_REVERT : DOLTLITE_REPLAY_CHERRY_PICK,
        &snapshot, &pSaved->sessionStaged,
        &pSaved->sessionConstraintViolationsCatalog, &pSaved->wsBasis);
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

int doltliteApplyPostMergeCatalogActions(
  sqlite3 *db, const ProllyHash *pAncCat, const ProllyHash *pTheirCat,
  ProllyHash *pCatalogHash,
  SchemaMergeAction *aSchemaActions, int nSchemaActions,
  char **azReindex, int nReindex,
  char **azRebuildVtabs, int nRebuildVtabs,
  int flags, char **pzErr
){
  int bBegan = 0;
  int rc = SQLITE_OK;
  int bIgnoreMissing = (flags & DOLTLITE_POST_MERGE_IGNORE_MISSING_INDEX)!=0;
  int bReindexFirst = (flags & DOLTLITE_POST_MERGE_REINDEX_BEFORE_SCHEMA)!=0;

  if( (flags & DOLTLITE_POST_MERGE_WRAP_TXN)!=0
   && (nSchemaActions>0 || nReindex>0
    || (nRebuildVtabs>0 && !bIgnoreMissing)) ){
    rc = doltliteMergeAutocommitTxnBegin(db, &bBegan);
  }
  if( rc==SQLITE_OK && bReindexFirst && nReindex>0 ){
    rc = doltliteReindexNamedIndexes(db, azReindex, nReindex, bIgnoreMissing);
  }
  if( rc==SQLITE_OK && nSchemaActions>0 ){
    char *zActionErr = 0;
    rc = doltliteApplyMergeSchemaActions(db, pAncCat, pTheirCat,
                                         aSchemaActions, nSchemaActions,
                                         pCatalogHash, &zActionErr);
    if( zActionErr ){
      if( pzErr && *pzErr==0 ){
        *pzErr = zActionErr;
        zActionErr = 0;
      }
      sqlite3_free(zActionErr);
    }
  }
  /* Adopted indexes cover only their branch's rows; rebuild over merged
  ** tables before the flush, conflicted rows included, since those hold our
  ** value. On a conflicted merge a name may belong to an excluded
  ** dual-rename parent that the merged schema no longer has. */
  if( rc==SQLITE_OK && !bReindexFirst && nReindex>0 ){
    rc = mergeReindexFollowTableRenames(aSchemaActions, nSchemaActions,
                                        azReindex, nReindex);
    if( rc==SQLITE_OK ){
      rc = doltliteReindexNamedIndexes(db, azReindex, nReindex, bIgnoreMissing);
    }
  }
  /* Rebuild derived vtab shadows from merged content while the catalog
  ** is live, including rebuildable vtabs alongside unrelated conflicts. */
  if( rc==SQLITE_OK && nRebuildVtabs>0 ){
    rc = doltliteRebuildVirtualTables(db, azRebuildVtabs, nRebuildVtabs);
  }
  /* sqlite_stat* is derived; ANALYZE after a clean merge. */
  if( rc==SQLITE_OK && (flags & DOLTLITE_POST_MERGE_ANALYZE)!=0 ){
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
  if( flags & DOLTLITE_POST_MERGE_WRAP_TXN ){
    rc = doltliteMergeAutocommitTxnEnd(db, bBegan, rc);
  }
  return rc;
}

static int applyMergedCatalogAndCommitInTxn(
  sqlite3 *db, sqlite3_context *context,
  const ProllyHash *ancCatHash, const ProllyHash *ourCatHash,
  const ProllyHash *theirCatHash, const ProllyHash *ourHead,
  const ProllyHash *pCommitOurCatHash,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail,
  int bPreferOurMaster, int bRejectUnchanged,
  const ProllyHash *pTheirCommit, int bSealTxn,
  int *pnConflicts, int *pnViolations, char **pzApplyErr, char *hexBuf
){
  ChunkStore *cs;
  DoltliteTxnState savedState;
  ProllyHash mergedCatHash;
  ProllyHash liveMergedCatHash;
  ProllyHash commitCatHash;
  int commitSplit = 0;
  ProllyHash commitHash;
  ProllyHash cleanWorkingSet;
  const ProllyHash *pCleanWorkingSet = 0;
  ProllyHash wsBasis;
  char *zMergeErr = 0;
  int graphLocked = 0;
  const char *zOpLabel;
  const char *zBranch;
  int rc;

  assert( db!=0 && context!=0 );
  assert( ancCatHash!=0 && ourCatHash!=0 && theirCatHash!=0 );
  assert( ourHead!=0 && zMessage!=0 && pnConflicts!=0 );
  if( pzApplyErr ) *pzApplyErr = 0;
  cs = doltliteGetChunkStore(db);
  memset(&savedState, 0, sizeof(savedState));
  memset(&commitHash, 0, sizeof(commitHash));
  if( hexBuf ) hexBuf[0] = '\0';
  zOpLabel = bPreferOurMaster ? "Revert" : "Cherry-pick";
  zBranch = doltliteGetSessionBranch(db);
  if( !doltliteGetSessionRebaseFlags(db) ){
    doltliteGetSessionWorkingSetBasis(db, &cleanWorkingSet);
    pCleanWorkingSet = &cleanWorkingSet;
  }
  memset(&wsBasis, 0, sizeof(wsBasis));
  if( cs ) chunkStorePeekWorkingSetBasis(cs, zBranch, &wsBasis);

  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ){
    return applyRestoreOriginalBranch(
        db, zBranch, ourHead, ourCatHash, &wsBasis, rc);
  }

  rc = doltliteSaveTxnState(db, &savedState);
  if( rc!=SQLITE_OK ){
    return applyRestoreOriginalBranch(
        db, zBranch, ourHead, ourCatHash, &wsBasis, rc);
  }

  {
    char **azReindex = 0;
    char **azRebuild = 0;
    SchemaMergeAction *aSchemaActions = 0;
    int nReindex = 0;
    int nRebuild = 0;
    int nSchemaActions = 0;
    rc = doltliteMergeCatalogs(db, ancCatHash, ourCatHash, theirCatHash,
                                &mergedCatHash, pnConflicts, &zMergeErr,
                                &aSchemaActions, &nSchemaActions,
                                bPreferOurMaster, 0,
                                &azReindex, &nReindex,
                                &azRebuild, &nRebuild);
    if( rc!=SQLITE_OK ){
      if( pzApplyErr && zMergeErr ){
        *pzApplyErr = zMergeErr;
        zMergeErr = 0;
      }
      sqlite3_free(zMergeErr);
      doltliteTxnStateClear(&savedState);
      doltliteFreeStringArray(azReindex, nReindex);
      doltliteFreeStringArray(azRebuild, nRebuild);
      freeSchemaMergeActions(aSchemaActions, nSchemaActions);
      return rc;
    }
    sqlite3_free(zMergeErr);

    rc = doltliteRefreshAndConfirmHead(db, cs, ourHead);
    if( rc==SQLITE_OK ){
      rc = doltliteConfirmWorkingSet(db, cs, pCleanWorkingSet);
      if( rc!=SQLITE_OK ) chunkStoreUnlock(cs);
    }
    if( rc!=SQLITE_OK ){
      doltliteFreeStringArray(azReindex, nReindex);
      doltliteFreeStringArray(azRebuild, nRebuild);
      freeSchemaMergeActions(aSchemaActions, nSchemaActions);
      return doltliteRestoreTxnStateOnFailure(db, &savedState, rc);
    }
    graphLocked = 1;

    rc = doltliteSwitchCatalog(db, &mergedCatHash);
    if( rc==SQLITE_OK && *pnConflicts>0 && pTheirCommit ){
      rc = doltliteSetSessionConflictsSourceCommit(db, pTheirCommit);
    }
    if( rc==SQLITE_OK ){
      rc = doltlitePrimeSchemaCache(db);
    }
    if( rc==SQLITE_OK ){
      rc = doltliteApplyPostMergeCatalogActions(db, ancCatHash, theirCatHash,
          &mergedCatHash, aSchemaActions, nSchemaActions,
          azReindex, nReindex, azRebuild, nRebuild,
          DOLTLITE_POST_MERGE_WRAP_TXN
              | DOLTLITE_POST_MERGE_REINDEX_BEFORE_SCHEMA,
          pzApplyErr);
    }
    doltliteFreeStringArray(azReindex, nReindex);
    doltliteFreeStringArray(azRebuild, nRebuild);
    freeSchemaMergeActions(aSchemaActions, nSchemaActions);
    if( rc!=SQLITE_OK ) goto apply_rollback;
  }

  rc = sqlite3VtabSync(db, context->pVdbe);
  if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, &liveMergedCatHash);
  if( rc==SQLITE_OK ){
    rc = doltliteSwitchCatalog(db, &liveMergedCatHash);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteUpdateBranchWorkingState(db,
        doltliteGetSessionBranch(db), &liveMergedCatHash, NULL);
  }
  if( rc!=SQLITE_OK ) goto apply_rollback;

  if( graphLocked ){
    chunkStoreUnlock(cs);
    graphLocked = 0;
  }

  /* Un-apply the uncommitted delta from liveMergedCatHash when the commit/stage
  ** must be based on pCommitOurCatHash. Three-way with the pre-op working
  ** catalog as base. Overlap gate keeps the table sets disjoint. */
  commitCatHash = liveMergedCatHash;
  if( pCommitOurCatHash
   && prollyHashCompare(pCommitOurCatHash, ourCatHash)!=0 ){
    char **azReindexC = 0;
    int nReindexC = 0;
    int nCommitConflicts = 0;
    char *zCErr = 0;
    rc = doltliteMergeCatalogs(db, ourCatHash, &liveMergedCatHash,
                               pCommitOurCatHash, &commitCatHash,
                               &nCommitConflicts, &zCErr, 0, 0, 0, 0,
                               &azReindexC, &nReindexC, 0, 0);
    sqlite3_free(zCErr);
    doltliteFreeStringArray(azReindexC, nReindexC);
    if( rc==SQLITE_OK && (nCommitConflicts>0 || nReindexC>0) ){
      rc = SQLITE_CONSTRAINT;
    }
    if( rc!=SQLITE_OK ) goto apply_rollback;
    commitSplit = 1;
  }

  {
    const ProllyHash *pStageBase =
        pCommitOurCatHash ? pCommitOurCatHash : ourCatHash;
    if( !prollyHashIsEmpty(&savedState.sessionStaged) ){
      pStageBase = &savedState.sessionStaged;
    }
    if( *pnConflicts>0 ){
      rc = applyStageCleanTables(db, pStageBase, &commitCatHash, 0);
    }else{
      rc = doltliteSetSessionStaged(db, &commitCatHash);
    }
    if( rc!=SQLITE_OK ) goto apply_rollback;
  }

  {
    int nViolations = 0;
    char *zDetectErrMsg = 0;

    rc = doltliteDetectConstraintViolationsInTxn(
        db, ancCatHash, &nViolations, &zDetectErrMsg);
    if( rc!=SQLITE_OK ){
      if( zDetectErrMsg ){
        sqlite3_result_error(context, zDetectErrMsg, -1);
        if( pzApplyErr && *pzApplyErr==0 ){
          *pzApplyErr = zDetectErrMsg;
        }else{
          sqlite3_free(zDetectErrMsg);
        }
      }
      goto apply_rollback;
    }
    sqlite3_free(zDetectErrMsg);

    if( nViolations > 0 ){
      {
        const ProllyHash *pStageBase =
            pCommitOurCatHash ? pCommitOurCatHash : ourCatHash;
        if( !prollyHashIsEmpty(&savedState.sessionStaged) ){
          pStageBase = &savedState.sessionStaged;
        }
        rc = applyStageCleanTables(db, pStageBase, &commitCatHash, 1);
        if( rc!=SQLITE_OK ) goto apply_rollback;
      }
      rc = applySaveReplayMetadata(db, &savedState, bPreferOurMaster,
                                   zMessage, zAuthorName, zAuthorEmail);
      if( rc!=SQLITE_OK ) goto apply_rollback;
      if( pnViolations ){
        *pnViolations = nViolations;
      }
      if( *pnConflicts > 0 ){
        return doltliteCmdFinishWithConflictsAndConstraintViolations(
            db, context, &savedState, *pnConflicts, zOpLabel, 1, 0);
      }
      return doltliteCmdFinishWithConstraintViolations(
          db, context, &savedState, zOpLabel, 1,
          "Merge aborted: would have introduced constraint violations. "
          "The merge and the would-be violations have been rolled back "
          "with the enclosing savepoint, so dolt_constraint_violations "
          "is empty. Re-run the merge in autocommit mode (outside a "
          "transaction) to inspect the violations in "
          "dolt_constraint_violations.");
    }
  }

  if( *pnConflicts > 0 ){
    rc = applySaveReplayMetadata(db, &savedState, bPreferOurMaster,
                                 zMessage, zAuthorName, zAuthorEmail);
    if( rc!=SQLITE_OK ) goto apply_rollback;
    if( graphLocked ){
      chunkStoreUnlock(cs);
      graphLocked = 0;
    }
    return doltliteCmdFinishWithConflicts(
        db, context, &savedState, *pnConflicts, zOpLabel, 1);
  }

  /* Inverse already in HEAD: do not write an empty Revert commit. Restore
  ** the pre-op working set and tell the caller. */
  if( bRejectUnchanged && *pnConflicts==0 ){
    const ProllyHash *pHeadCat = pCommitOurCatHash
        ? pCommitOurCatHash : ourCatHash;
    if( prollyHashCompare(&commitCatHash, pHeadCat)==0 ){
      if( graphLocked ){
        chunkStoreUnlock(cs);
        graphLocked = 0;
      }
      return cherryPickRestoreAndPersist(db, &savedState, &commitHash, SQLITE_DONE);
    }
  }

  rc = doltliteCreateAndStoreCommit(db, ourHead, &commitCatHash,
      zMessage, zAuthorName, zAuthorEmail, NULL, 0, &commitHash);
  if( rc!=SQLITE_OK ) goto apply_rollback;

  rc = doltliteCompareAndAdvanceBranch(
      db, ourHead, pCleanWorkingSet, &commitHash, &commitCatHash,
      commitSplit ? &liveMergedCatHash : 0);
  if( rc!=SQLITE_OK ) goto apply_rollback;
  if( bSealTxn ){
    doltliteAdoptRollbackBaseline(db, &liveMergedCatHash);
  }

  if( graphLocked ){
    chunkStoreUnlock(cs);
    graphLocked = 0;
  }
  if( bSealTxn ){
    rc = doltliteVcSealEnclosingTxn(db);
    if( rc!=SQLITE_OK ){
      doltliteTxnStateClear(&savedState);
      return rc;
    }
  }
  doltliteTxnStateClear(&savedState);
  doltliteHashToHex(&commitHash, hexBuf);
  return SQLITE_OK;

apply_rollback:
  if( graphLocked ){
    chunkStoreUnlock(cs);
  }
  return cherryPickRestoreAndPersist(db, &savedState, &commitHash, rc);
}

static int applyMergedCatalogAndCommitImpl(
  sqlite3 *db, sqlite3_context *context,
  const ProllyHash *ancCatHash, const ProllyHash *ourCatHash,
  const ProllyHash *theirCatHash, const ProllyHash *ourHead,
  const ProllyHash *pCommitOurCatHash,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail,
  int bPreferOurMaster, int bRejectUnchanged,
  const ProllyHash *pTheirCommit, int bSealCallerTxn,
  int *pnConflicts, int *pnViolations, char **pzApplyErr, char *hexBuf
){
  int bOwnTxn = db->autoCommit;
  int rc = SQLITE_OK;
  if( bOwnTxn ){
    ChunkStore *cs = doltliteGetChunkStore(db);
    rc = doltliteRefreshAndConfirmHead(db, cs, ourHead);
    if( rc!=SQLITE_OK ) return rc;
    chunkStoreUnlock(cs);
    /* Keep nested SQL private while retaining autocommit conflict handling. */
    rc = sqlite3_exec(db, "SAVEPOINT doltlite_apply", 0, 0, 0);
  }
  if( rc==SQLITE_OK ){
    rc = applyMergedCatalogAndCommitInTxn(db, context, ancCatHash,
        ourCatHash, theirCatHash, ourHead, pCommitOurCatHash, zMessage,
        zAuthorName, zAuthorEmail, bPreferOurMaster, bRejectUnchanged,
        pTheirCommit, bSealCallerTxn || bOwnTxn,
        pnConflicts, pnViolations, pzApplyErr, hexBuf);
  }
  if( bOwnTxn ){
    doltliteAbortInternalTxn(db, &rc);
  }
  return rc;
}

int applyMergedCatalogAndCommit(
  sqlite3 *db, sqlite3_context *context,
  const ProllyHash *ancCatHash, const ProllyHash *ourCatHash,
  const ProllyHash *theirCatHash, const ProllyHash *ourHead,
  const ProllyHash *pCommitOurCatHash,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail,
  int bPreferOurMaster, int bRejectUnchanged, const ProllyHash *pTheirCommit,
  int *pnConflicts, int *pnViolations, char **pzApplyErr, char *hexBuf
){
  return applyMergedCatalogAndCommitImpl(db, context, ancCatHash,
      ourCatHash, theirCatHash, ourHead, pCommitOurCatHash, zMessage,
      zAuthorName, zAuthorEmail, bPreferOurMaster, bRejectUnchanged,
      pTheirCommit, 1, pnConflicts, pnViolations, pzApplyErr, hexBuf);
}

int applyMergedCatalogAndCommitNoSeal(
  sqlite3 *db, sqlite3_context *context,
  const ProllyHash *ancCatHash, const ProllyHash *ourCatHash,
  const ProllyHash *theirCatHash, const ProllyHash *ourHead,
  const ProllyHash *pCommitOurCatHash,
  const char *zMessage, const char *zAuthorName, const char *zAuthorEmail,
  int bPreferOurMaster, int bRejectUnchanged, const ProllyHash *pTheirCommit,
  int *pnConflicts, int *pnViolations, char **pzApplyErr, char *hexBuf
){
  return applyMergedCatalogAndCommitImpl(db, context, ancCatHash,
      ourCatHash, theirCatHash, ourHead, pCommitOurCatHash, zMessage,
      zAuthorName, zAuthorEmail, bPreferOurMaster, bRejectUnchanged,
      pTheirCommit, 0, pnConflicts, pnViolations, pzApplyErr, hexBuf);
}

void doltliteReplayFinish(
  sqlite3_context *context, int kind, int isAbort,
  const char *zAuthorName, const char *zAuthorEmail
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommit snapshot, original;
  DoltliteReplaySeries series;
  DoltliteTxnState saved;
  ProllyHash snapshotHash, originalStaged, originalViolations;
  ProllyHash working, staged, headCatalog, newHead;
  ProllyHash cleanWorkingSet;
  const ProllyHash *pHead;
  const char *zError = 0;
  sqlite3_stmt *pStmt = 0;
  u8 pendingKind = 0;
  int graphLocked = 0;
  int haveSaved = 0;
  int hasSchemaConflicts = 0;
  int rc;
  char hex[PROLLY_HASH_SIZE*2+1];

  memset(&snapshot, 0, sizeof(snapshot));
  memset(&original, 0, sizeof(original));
  doltliteGetSessionReplaySeries(db, &series);
  memset(&saved, 0, sizeof(saved));
  memset(&newHead, 0, sizeof(newHead));
  doltliteGetSessionReplayState(db, &pendingKind, &snapshotHash,
                                &originalStaged, &originalViolations, &cleanWorkingSet);
  if( pendingKind!=kind ){
    sqlite3_result_error(context, kind==DOLTLITE_REPLAY_REVERT
        ? "no revert in progress" : "no cherry-pick in progress", -1);
    return;
  }
  rc = doltliteLoadCommit(db, &snapshotHash, &snapshot);
  if( rc!=SQLITE_OK ) goto replay_done;
  pHead = doltliteCommitParentHash(&snapshot, 0);
  if( !pHead ){
    rc = SQLITE_CORRUPT;
    goto replay_done;
  }
  rc = doltliteEnsureWriteTxnAndSavepoints(db);
  if( rc!=SQLITE_OK ) goto replay_done;

  if( isAbort ){
    ProllyHash originalHeadCatalog;
    const ProllyHash *pRestoreCatalog = &snapshot.catalogHash;
    const ProllyHash *pOriginalHead = 0;
    int isSeries = kind==DOLTLITE_REPLAY_REVERT
                && !prollyHashIsEmpty(&series.snapshot);
    if( isSeries ){
      rc = doltliteLoadCommit(db, &series.snapshot, &original);
      if( rc!=SQLITE_OK ) goto replay_done;
      pOriginalHead = doltliteCommitParentHash(&original, 0);
      if( !pOriginalHead ){ rc = SQLITE_CORRUPT; goto replay_done; }
      rc = doltliteCommitCatalogHash(db, pOriginalHead, &originalHeadCatalog);
      if( rc!=SQLITE_OK ) goto replay_done;
      pRestoreCatalog = &original.catalogHash;
      originalStaged = series.staged;
      originalViolations = series.violations;
    }
    rc = doltliteSaveTxnState(db, &saved);
    if( rc!=SQLITE_OK ) goto replay_done;
    haveSaved = 1;
    rc = doltliteRefreshAndConfirmHead(db, cs, pHead);
    if( rc!=SQLITE_OK ) goto replay_done;
    graphLocked = 1;
    rc = doltliteConfirmWorkingSet(db, cs, &cleanWorkingSet);
    if( rc==SQLITE_OK ) rc = doltliteApplyHardReset(db, pRestoreCatalog);
    if( rc==SQLITE_OK ) rc = doltliteClearSessionMergeState(db);
    if( rc==SQLITE_OK ) rc = doltliteSetSessionStaged(db, &originalStaged);
    if( rc==SQLITE_OK ){
      rc = doltliteSetSessionConstraintViolationsCatalog(db, &originalViolations);
    }
    if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
    if( rc==SQLITE_OK && isSeries ){
      newHead = *pOriginalHead;
      rc = doltliteCompareAndAdvanceBranch(db, pHead, &cleanWorkingSet,
          pOriginalHead, &originalHeadCatalog, pRestoreCatalog);
      if( rc==SQLITE_OK ) rc = doltliteSetSessionStaged(db, &originalStaged);
    }
    if( rc==SQLITE_OK ){
      rc = isSeries ? doltlitePersistWorkingSet(db)
                    : doltlitePersistOrSaveWorkingSet(db);
    }
    chunkStoreUnlock(cs);
    graphLocked = 0;
    if( rc==SQLITE_OK ){
      rc = isSeries ? doltliteVcSealEnclosingTxn(db)
                    : doltliteVcSealActiveSavepoints(db);
    }
    if( rc==SQLITE_OK ) sqlite3_result_int(context, 0);
    goto replay_done;
  }

  rc = doltliteSessionHasSchemaConflicts(db, &hasSchemaConflicts);
  if( rc!=SQLITE_OK ) goto replay_done;
  rc = doltliteGetSessionConflictsCatalog(db, &working);
  if( rc!=SQLITE_OK ) goto replay_done;
  if( hasSchemaConflicts || !prollyHashIsEmpty(&working) ){
    zError = "cannot continue: unresolved conflicts";
    rc = SQLITE_ERROR;
    goto replay_done;
  }
  if( doltliteSessionHasConstraintViolations(db) ){
    zError = "cannot continue: unresolved constraint violations";
    rc = SQLITE_ERROR;
    goto replay_done;
  }
  rc = sqlite3VtabSync(db, context->pVdbe);
  if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, &working);
  if( rc!=SQLITE_OK ) goto replay_done;
  doltliteGetSessionStaged(db, &staged);
  rc = doltliteGetHeadCatalogHash(db, &headCatalog);
  if( rc!=SQLITE_OK ) goto replay_done;
  if( prollyHashIsEmpty(&staged) ) staged = headCatalog;
  if( kind==DOLTLITE_REPLAY_CHERRY_PICK ){
    if( prollyHashCompare(&working, &staged)!=0 ){
      zError = "cannot continue cherry-pick with unstaged changes";
      rc = SQLITE_ERROR;
      goto replay_done;
    }
  }else{
    rc = sqlite3_prepare_v2(db,
        "SELECT 1 FROM main.dolt_status WHERE staged=0 LIMIT 1", -1, &pStmt, 0);
    if( rc==SQLITE_OK ){
      rc = sqlite3_step(pStmt);
      if( rc==SQLITE_ROW ){
        zError = "cannot continue revert with unstaged changes";
        rc = SQLITE_ERROR;
      }else if( rc==SQLITE_DONE ){
        rc = SQLITE_OK;
      }
    }
    sqlite3_finalize(pStmt);
    pStmt = 0;
    if( rc!=SQLITE_OK ) goto replay_done;
  }
  rc = doltliteCommitValidateForeignKeyParents(db, context, &staged);
  if( rc!=SQLITE_OK ) goto replay_done;
  rc = doltliteSaveTxnState(db, &saved);
  if( rc!=SQLITE_OK ) goto replay_done;
  haveSaved = 1;
  rc = doltliteCreateAndStoreCommit(db, pHead, &staged,
      snapshot.zMessage, zAuthorName ? zAuthorName : snapshot.zName,
      zAuthorEmail ? zAuthorEmail : snapshot.zEmail, 0, 0, &newHead);
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  if( rc==SQLITE_OK ){
    rc = doltliteCompareAndAdvanceBranch(db, pHead, &cleanWorkingSet,
        &newHead, &staged, &working);
  }
  if( rc==SQLITE_OK ){
    doltliteAdoptRollbackBaseline(db, &working);
    rc = doltliteVcSealEnclosingTxn(db);
    if( rc==SQLITE_OK ){
      doltliteHashToHex(&newHead, hex);
      sqlite3_result_text(context, hex, -1, SQLITE_TRANSIENT);
    }
  }

replay_done:
  if( graphLocked ) chunkStoreUnlock(cs);
  if( haveSaved ){
    if( rc!=SQLITE_OK ){
      rc = cherryPickRestoreAndPersist(db, &saved, &newHead, rc);
    }else{
      doltliteTxnStateClear(&saved);
    }
  }
  sqlite3_finalize(pStmt);
  doltliteCommitClear(&snapshot);
  doltliteCommitClear(&original);
  if( rc!=SQLITE_OK ){
    if( zError ){
      sqlite3_result_error(context, zError, -1);
    }else if( context->isError==SQLITE_OK ){
      doltliteCmdSourceResultErrorOrCode(context, cs, rc);
    }
  }
}

static void doltliteCherryPickFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  const char *zRef;
  ProllyHash pickHash, ourHead;
  DoltliteCommit pickCommit, parentCommit, ourCommit;
  DoltliteCmdArgs args;
  int isAbort = 0;
  int allowEmpty = 0;
  int isContinue = 0;
  int recordOrigin = 0;
  DoltliteCmdOption aOption[] = {
    { "continue", 0, DOLTLITE_CMD_OPTION_FLAG, &isContinue, 0 },
    { "abort", 0, DOLTLITE_CMD_OPTION_FLAG, &isAbort, 0 },
    { "allow-empty", 0, DOLTLITE_CMD_OPTION_FLAG, &allowEmpty, 0 },
    { 0, 'x', DOLTLITE_CMD_OPTION_FLAG, &recordOrigin, 0 }
  };
  int nConflicts = 0;
  int dirty = 0;
  int rc;
  char *zApplyErr = 0;
  char hexBuf[PROLLY_HASH_SIZE*2+1];

  if( doltliteCmdRejectInWriteStatement(context, "cherry-pick") ) return;
  memset(&pickCommit, 0, sizeof(pickCommit));
  memset(&parentCommit, 0, sizeof(parentCommit));
  memset(&ourCommit, 0, sizeof(ourCommit));

  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  if( !cs ){ sqlite3_result_error(context, "no database", -1); return; }
  if( argc<1 ){
    sqlite3_result_error(context, "usage: dolt_cherry_pick('commit_hash')", -1);
    return;
  }

  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            0, &args);
  if( rc!=SQLITE_OK ) return;
  if( doltliteMergeRejectLifecycleArgs(context, isAbort, isContinue,
      args.nPositional>0 || allowEmpty || recordOrigin, 0) ){
    doltliteCmdArgsClear(&args);
    return;
  }
  if( isAbort || isContinue ){
    doltliteCmdArgsClear(&args);
    doltliteReplayFinish(context, DOLTLITE_REPLAY_CHERRY_PICK, isAbort, 0, 0);
    return;
  }
  if( args.nPositional>1 ){
    doltliteCmdArgsClear(&args);
    sqlite3_result_error(context,
      "cherry-picking multiple commits is not supported yet.", -1);
    return;
  }

  zRef = args.nPositional==1 ? args.azPositional[0] : 0;
  if( !zRef ){
    doltliteCmdArgsClear(&args);
    sqlite3_result_error(context, "commit hash required", -1);
    return;
  }
  doltliteCmdArgsClear(&args);

  if( doltliteMergeRejectActiveOpState(context, "cherry-pick", 0) ) return;

  rc = doltliteHasUncommittedChanges(db, &dirty);
  if( rc!=SQLITE_OK ){
    doltliteCmdSourceResultErrorOrCode(context, cs, rc);
    return;
  }
  if( dirty ){
    sqlite3_result_error(context,
      "cannot cherry-pick with uncommitted changes", -1);
    return;
  }

  rc = doltliteResolveRef(db,zRef, &pickHash);
  if( rc!=SQLITE_OK ){
    doltliteCmdReportInvalidCommitHash(context, cs, rc);
    return;
  }
  rc = doltliteLoadHeadAndParentedCommit(
    db, &pickHash,
    &ourHead, &pickCommit, &parentCommit, &ourCommit
  );
  if( doltliteCmdReportLoadParentedCommitError(
        context, cs, rc, &pickCommit, &parentCommit, &ourCommit,
        "cannot cherry-pick the initial commit") ){
    return;
  }
  if( doltliteCommitParentCount(&pickCommit)>1 ){
    doltliteCommitClear(&pickCommit);
    doltliteCommitClear(&parentCommit);
    doltliteCommitClear(&ourCommit);
    sqlite3_result_error(context,
      "cherry-picking a merge commit is not supported", -1);
    return;
  }

  {
    int keepEmpty = allowEmpty && prollyHashCompare(
        &pickCommit.catalogHash, &parentCommit.catalogHash)==0;
    const char *zMsg = pickCommit.zMessage;
    char fallback[256];
    char *zOrigin = 0;
    if( !zMsg || !*zMsg ){
      sqlite3_snprintf(sizeof(fallback), fallback, "cherry-pick of %s", zRef);
      zMsg = fallback;
    }
    if( recordOrigin ){
      char zPickHex[PROLLY_HASH_SIZE*2+1];
      doltliteHashToHex(&pickHash, zPickHex);
      zOrigin = sqlite3_mprintf("%s\n\n(cherry picked from commit %s)",
                                zMsg, zPickHex);
      if( !zOrigin ){
        doltliteCommitClear(&pickCommit);
        doltliteCommitClear(&parentCommit);
        doltliteCommitClear(&ourCommit);
        sqlite3_result_error_nomem(context);
        return;
      }
      zMsg = zOrigin;
    }

    rc = applyMergedCatalogAndCommit(db, context,
        &parentCommit.catalogHash, &ourCommit.catalogHash,
        &pickCommit.catalogHash, &ourHead, 0, zMsg, 0, 0, 0, !keepEmpty,
        &pickHash,
        &nConflicts, 0,
        &zApplyErr, hexBuf);
    sqlite3_free(zOrigin);
  }

  doltliteCommitClear(&pickCommit);
  doltliteCommitClear(&parentCommit);
  doltliteCommitClear(&ourCommit);

  doltliteCmdFinishApplyMerged(
      context, cs, rc, nConflicts, zApplyErr, "cherry-pick", zRef,
      "no changes were made, nothing to commit",
      "cherry-pick of %s failed", "cherry-pick failed", hexBuf);
}

int doltliteCherryPickRegister(sqlite3 *db){
  return doltliteCreateCommandFunc(db, "dolt_cherry_pick", -1,
                                 doltliteCherryPickFunc);
}

#endif
