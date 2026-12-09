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
#include "doltlite_register.h"
#include "doltlite_cmd.h"
#include "doltlite_merge_api.h"
#include "doltlite_add_int.h"
#include "doltlite_test_hooks.h"
#include <stddef.h>
#include "doltlite_ignore.h"
#include "doltlite_constraint_violations.h"

#include <string.h>
#include <ctype.h>
static int parseFixedInt(const char **pz, int nDigits, int *pOut){
  const char *z = *pz;
  int i, v = 0;
  for(i=0; i<nDigits; i++){
    if( z[i]<'0' || z[i]>'9' ) return 0;
    v = v*10 + (z[i]-'0');
  }
  *pz = z + nDigits;
  *pOut = v;
  return 1;
}

/* YYYY-MM-DD, or YYYY-MM-DDTHH:MM:SS with optional frac and Z/±HH:MM.
** Fractional seconds are accepted and dropped; commit timestamps are
** whole seconds. */
static int doltliteParseCommitDate(const char *zDate, i64 *pUnix){
  const char *p = zDate;
  int y, mo, d, h = 0, mi = 0, s = 0;
  int offSign = 0, offH = 0, offM = 0;
  static const u8 aMonthDays[] = {31,28,31,30,31,30,31,31,30,31,30,31};
  i64 era, yoe, doy, days;
  int bLeap;

  if( !zDate || !pUnix ) return SQLITE_ERROR;
  if( !parseFixedInt(&p, 4, &y) || *p++!='-'
   || !parseFixedInt(&p, 2, &mo) || *p++!='-'
   || !parseFixedInt(&p, 2, &d) ){
    return SQLITE_ERROR;
  }
  if( *p=='T' ){
    p++;
    if( !parseFixedInt(&p, 2, &h) || *p++!=':'
     || !parseFixedInt(&p, 2, &mi) || *p++!=':'
     || !parseFixedInt(&p, 2, &s) ){
      return SQLITE_ERROR;
    }
    if( *p=='.' || *p==',' ){
      p++;
      if( *p<'0' || *p>'9' ) return SQLITE_ERROR;
      while( *p>='0' && *p<='9' ) p++;
    }
    if( *p=='Z' ){
      p++;
    }else if( *p=='+' || *p=='-' ){
      offSign = (*p=='+') ? 1 : -1;
      p++;
      if( !parseFixedInt(&p, 2, &offH) || *p++!=':'
       || !parseFixedInt(&p, 2, &offM) ){
        return SQLITE_ERROR;
      }
    }
  }
  if( *p!=0 ) return SQLITE_ERROR;
  if( y<1 || y>9999 || mo<1 || mo>12 || d<1 || d>31 ) return SQLITE_ERROR;
  if( h>23 || mi>59 || s>59 || offH>23 || offM>59 ) return SQLITE_ERROR;

  bLeap = (y%4==0 && y%100!=0) || y%400==0;
  if( d>aMonthDays[mo-1] + (mo==2 && bLeap) ) return SQLITE_ERROR;

  /* Days since 1970-01-01 in the proleptic Gregorian calendar, computed
  ** here because the C library refuses years before 1900 on some
  ** platforms. */
  if( mo<=2 ) y--;
  era = (y>=0 ? y : y-399)/400;
  yoe = y - era*400;
  doy = (153*(mo + (mo>2 ? -3 : 9)) + 2)/5 + d - 1;
  days = era*146097 + yoe*365 + yoe/4 - yoe/100 + doy - 719468;
  *pUnix = days*86400 + h*3600 + mi*60 + s
         - (i64)offSign*((i64)offH*3600 + (i64)offM*60);
  return SQLITE_OK;
}

/* Parse dolt_commit argv into opts. Malformed options set the context error.
** explicitTimestamp stays 0 for the caller to fill from --date. */
typedef struct DoltliteCommitOptions {
  const char *zMessage;
  const char *zAuthor;
  const char *zDate;
  const char *zBranch;
  int addAll;
  int addModifiedOnly;
  int amend;
  int allowEmpty;
  int skipEmpty;
  int skipVerification;
  int force;
  int sign;
  const char *zSignKey;
  i64 explicitTimestamp;
} DoltliteCommitOptions;

static int doltliteCommitParseOptions(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv,
  DoltliteCommitOptions *opts
){
  DoltliteCmdArgs args;
  DoltliteCmdOption aOption[] = {
    { "ALL", 'A', DOLTLITE_CMD_OPTION_FLAG, &opts->addAll, 0 },
    { "all", 'a', DOLTLITE_CMD_OPTION_FLAG, &opts->addModifiedOnly, 0 },
    { "force", 'f', DOLTLITE_CMD_OPTION_FLAG, &opts->force, 0 },
    { "message", 'm', DOLTLITE_CMD_OPTION_VALUE, 0, &opts->zMessage },
    { "author", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &opts->zAuthor },
    { "date", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &opts->zDate },
    { "branch", 0, DOLTLITE_CMD_OPTION_VALUE, 0, &opts->zBranch },
    { "amend", 0, DOLTLITE_CMD_OPTION_FLAG, &opts->amend, 0 },
    { "allow-empty", 0, DOLTLITE_CMD_OPTION_FLAG, &opts->allowEmpty, 0 },
    { "skip-empty", 0, DOLTLITE_CMD_OPTION_FLAG, &opts->skipEmpty, 0 },
    { "skip-verification", 0, DOLTLITE_CMD_OPTION_FLAG, &opts->skipVerification, 0 },
    { "gpg-sign", 'S', DOLTLITE_CMD_OPTION_OPTIONAL_VALUE, &opts->sign,
      &opts->zSignKey }
  };
  int rc;
  memset(opts, 0, sizeof(*opts));
  rc = doltliteCmdParseArgs(context, argc, argv, aOption, ArraySize(aOption),
                            DOLTLITE_CMD_PARSE_SHORT_GROUPS, &args);
  if( rc!=SQLITE_OK ) return rc;
  if( args.nPositional>0 ){
    const char *arg = args.azPositional[0];
    char *zErr = sqlite3_mprintf(
        "commit does not take positional arguments, but found 1: %s", arg);
    if( zErr ){
      sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_nomem(context);
    }
    doltliteCmdArgsClear(&args);
    return SQLITE_ERROR;
  }
  doltliteCmdArgsClear(&args);
  if( opts->allowEmpty && opts->skipEmpty ){
    sqlite3_result_error(context,
      "cannot use both --allow-empty and --skip-empty", -1);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

static int doltliteCommitValidateAuthor(
  sqlite3_context *context,
  const char *zAuthor
){
  char *zName = 0;
  char *zEmail = 0;
  int rc = doltliteCmdParseAuthor(context, zAuthor, &zName, &zEmail);
  if( rc==SQLITE_OK && zEmail[0]==0 ){
    sqlite3_result_error(context,
      "Aborting commit due to empty author email. Is your config set?", -1);
    rc = SQLITE_ERROR;
  }
  sqlite3_free(zName);
  sqlite3_free(zEmail);
  return rc;
}

static int commitStageAnalyzedStats(
  sqlite3 *db,
  sqlite3_context *context,
  const ProllyHash *pWorking
){
  static const char *azStats[] = {"sqlite_stat1", "sqlite_stat4"};
  sqlite3_value *apValue[2] = {0, 0};
  struct TableEntry *aStaged = 0;
  ProllyHash staged;
  int nStaged = 0;
  int nValue = 0;
  int i, rc;

  doltliteGetSessionStaged(db, &staged);
  if( prollyHashIsEmpty(&staged) ) return SQLITE_OK;
  rc = doltliteLoadCatalog(db, &staged, &aStaged, &nStaged, 0);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<ArraySize(azStats); i++){
    if( !doltliteFindTableByName(aStaged, nStaged, azStats[i])
     || !sqlite3FindTable(db, azStats[i], "main") ){
      continue;
    }
    apValue[nValue] = sqlite3ValueNew(db);
    if( !apValue[nValue] ){
      rc = SQLITE_NOMEM;
      break;
    }
    sqlite3ValueSetStr(apValue[nValue++], -1, azStats[i], SQLITE_UTF8,
                        SQLITE_STATIC);
  }
  if( rc==SQLITE_OK && nValue>0 ){
    rc = doltliteStageNamedTables(db, context, doltliteGetChunkStore(db),
                                  pWorking, nValue, apValue, 1, 0);
  }
  for(i=0; i<nValue; i++) sqlite3ValueFree(apValue[i]);
  doltliteFreeCatalog(aStaged, nStaged);
  return rc;
}

/* Rebuild the staged catalog for dolt_commit -a: overlay working-tree
** changes for tables that already exist in HEAD. */
static int amIsShadowOfTrackedVtab(
  sqlite3 *db,
  const SchemaEntry *aWorkSchema, int nWorkSchema,
  const SchemaEntry *aOldSchema, int nOldSchema,
  const SchemaEntry *aHeadSchema, int nHeadSchema,
  const AddNameIndex *pHeadIdx, const AddNameIndex *pStagedIdx,
  const char *zShadow
){
  int i;
  for(i=0; zShadow && i<nWorkSchema; i++){
    const char *zVtab;
    if( !doltliteVtabShadowNameMatch(db, &aWorkSchema[i], zShadow) ) continue;
    zVtab = aWorkSchema[i].zName;
    if( doltliteFindVtabSchemaByName(aOldSchema, nOldSchema, zVtab)
     || doltliteFindVtabSchemaByName(aHeadSchema, nHeadSchema, zVtab)
     || addNameIndexFind(pHeadIdx, zVtab)
     || addNameIndexFind(pStagedIdx, zVtab) ){
      return 1;
    }
  }
  return 0;
}

typedef struct CommitStageModCtx CommitStageModCtx;
struct CommitStageModCtx {
  struct TableEntry *aWorking, *aHead, *aStaged;
  int nWorking, nHead, nStaged;
  SchemaEntry *aWorkSchema, *aOldSchema, *aHeadSchema;
  int nWorkSchema, nOldSchema, nHeadSchema;
  AddNameIndex workingIdx, headIdx, stagedIdx;
  u8 *aRemoveStaged;
  const char **azTouched;
  int nTouched, nFromWorking;
  int bSchemas;
};

static int amLoadCatalogsAndSchemas(
  sqlite3 *db,
  sqlite3_context *context,
  ChunkStore *cs,
  const DoltliteBranchCommitState *pBranch,
  CommitStageModCtx *s
){
  ProllyHash workingHash, headCatHash, stagedHash;
  int nStagedAlloc;
  int rc;

  if( pBranch ){
    workingHash = pBranch->working;
    rc = SQLITE_OK;
  }else{
    rc = sqlite3VtabSync(db, db->pVcCommand);
    if( rc==SQLITE_OK ) rc = doltliteFlushCatalogToHash(db, &workingHash);
  }
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, sqlite3_context_db_handle(context),
        "failed to flush", rc);
    return rc;
  }
  rc = doltliteLoadCatalog(db, &workingHash, &s->aWorking, &s->nWorking, 0);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to load working catalog", rc);
    return rc;
  }
  if( pBranch ){
    headCatHash = pBranch->headCatalog;
  }else{
    rc = doltliteGetHeadCatalogHash(db, &headCatHash);
    if( rc!=SQLITE_OK ){
      /* The staged load below overwrites rc. Losing this error makes -a
      ** stage nothing, and --amend then reports success. */
      sqlite3_result_error_code(context, rc);
      return rc;
    }
  }
  if( !prollyHashIsEmpty(&headCatHash) ){
    rc = doltliteLoadCatalog(db, &headCatHash, &s->aHead, &s->nHead, 0);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(context, db, "failed to load HEAD catalog", rc);
      return rc;
    }
  }

  if( pBranch ){
    stagedHash = prollyHashIsEmpty(&pBranch->staged)
               ? headCatHash : pBranch->staged;
  }else{
    rc = doltliteLoadEffectiveStagedHash(db, &stagedHash);
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedHash) ){
    rc = doltliteLoadCatalog(db, &stagedHash, &s->aStaged, &s->nStaged, 0);
  }
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to load staged catalog", rc);
    return rc;
  }

  rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &workingHash,
                             &s->aWorkSchema, &s->nWorkSchema);
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&stagedHash) ){
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &stagedHash,
                               &s->aOldSchema, &s->nOldSchema);
  }
  if( rc==SQLITE_OK && !prollyHashIsEmpty(&headCatHash)
   && prollyHashCompare(&headCatHash, &stagedHash)!=0 ){
    rc = loadSchemaFromCatalog(db, cs, doltliteGetCache(db), &headCatHash,
                               &s->aHeadSchema, &s->nHeadSchema);
  }
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(context, db, "failed to load schema for staging", rc);
    return rc;
  }

  rc = doltliteDisjoinCatalogWithSchema(db, s->aWorking, s->nWorking,
                                        s->aStaged, s->nStaged,
                                        s->aOldSchema, s->nOldSchema);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }

  nStagedAlloc = s->nStaged;
  rc = DOLTLITE_GROW_ARRAY(&s->aStaged, &nStagedAlloc,
                           s->nStaged + s->nWorking + 1, 8);
  if( rc==SQLITE_OK ){
    s->aRemoveStaged = sqlite3_malloc(nStagedAlloc);
    if( !s->aRemoveStaged ) rc = SQLITE_NOMEM;
  }
  if( rc==SQLITE_OK ){
    memset(s->aRemoveStaged, 0, nStagedAlloc);
    rc = addNameIndexInit(&s->workingIdx, s->aWorking, s->nWorking);
  }
  if( rc==SQLITE_OK ) rc = addNameIndexInit(&s->headIdx, s->aHead, s->nHead);
  if( rc==SQLITE_OK ) rc = addNameIndexInit(&s->stagedIdx, s->aStaged, s->nStaged);
  if( rc==SQLITE_OK ){
    /* Master rows that follow WORKING: tables overlaid from working and
    ** staged deletions. Rename-kept and staged-only keep prior rows. */
    s->azTouched = sqlite3_malloc(
        (s->nWorking + s->nHead + s->nStaged
         + s->nWorkSchema + s->nOldSchema + s->nHeadSchema + 1)
        * (int)sizeof(char*));
    if( !s->azTouched ) rc = SQLITE_NOMEM;
  }
  if( rc!=SQLITE_OK ) sqlite3_result_error_nomem(context);
  return rc;
}

static int amOverlayAndMarkRemovals(
  sqlite3 *db,
  sqlite3_context *context,
  CommitStageModCtx *s
){
  int j, k, rc;

  for(j=0; j<s->nWorking; j++){
    const char *zName = s->aWorking[j].zName;
    struct TableEntry *pStaged;
    if( s->aWorking[j].iTable==1 ) continue;
    /* As in Dolt, -a covers every tracked table: one in HEAD, one already
    ** staged as new, or any working shadow table of a tracked virtual table
    ** (including module swaps or expanded shadow sets). */
    if( !addNameIndexFind(&s->headIdx, zName)
     && !addNameIndexFind(&s->stagedIdx, zName)
     && !doltliteFindVtabSchemaByName(s->aOldSchema, s->nOldSchema, zName)
     && !doltliteFindVtabSchemaByName(s->aHeadSchema, s->nHeadSchema, zName)
     && !amIsShadowOfTrackedVtab(db, s->aWorkSchema, s->nWorkSchema,
                                 s->aOldSchema, s->nOldSchema,
                                 s->aHeadSchema, s->nHeadSchema,
                                 &s->headIdx, &s->stagedIdx, zName) ){
      continue;
    }
    s->azTouched[s->nTouched++] = zName;
    pStaged = addNameIndexFind(&s->stagedIdx, zName);
    if( pStaged ){
      rc = doltliteCatalogReplaceEntry(pStaged, &s->aWorking[j]);
    }else{
      s->aStaged[s->nStaged].zName = 0;
      rc = doltliteCatalogReplaceEntry(&s->aStaged[s->nStaged], &s->aWorking[j]);
      if( rc==SQLITE_OK ) s->nStaged++;
    }
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_nomem(context);
      return rc;
    }
  }
  s->nFromWorking = s->nTouched;

  for(k=0; k<s->nHead; k++){
    const char *zName = s->aHead[k].zName;
    struct TableEntry *pStaged;
    struct TableEntry *pMate = 0;
    if( addNameIndexFind(&s->workingIdx, zName) ) continue;
    /* A HEAD table missing from working is a deletion unless it is the old
    ** name of a working-tree rename. -a must not stage that half (bare DROP
    ** would drop the table's history). */
    rc = doltliteCatalogRenameMate(db, s->aHead, s->nHead, s->aHead, s->nHead,
                                   s->aWorking, s->nWorking,
                                   &s->aHead[k], 1, &pMate);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    if( pMate ) continue;
    s->azTouched[s->nTouched++] = zName;
    pStaged = addNameIndexFind(&s->stagedIdx, zName);
    if( pStaged ){
      int j2 = (int)(pStaged - s->aStaged);
      if( j2>=0 && j2<s->nStaged ) s->aRemoveStaged[j2] = 1;
    }
  }
  s->bSchemas = doltliteSchemaHasViewOrTrigger(s->aOldSchema, s->nOldSchema)
             || doltliteSchemaHasViewOrTrigger(s->aHeadSchema, s->nHeadSchema);
  /* Also remove staged-only entries that were superseded in WORKING by a
  ** vtab kind change, a vtab module/shadow-set change, or a view when
  ** dolt_schemas is tracked. */
  for(k=0; k<s->nStaged; k++){
    const char *zName = s->aStaged[k].zName;
    int i2;
    if( s->aRemoveStaged[k] || s->aStaged[k].iTable<=1 || !zName ) continue;
    if( addNameIndexFind(&s->workingIdx, zName) ) continue;
    for(i2=0; i2<s->nWorkSchema; i2++){
      int isVtab = doltliteSchemaEntryIsVtab(&s->aWorkSchema[i2]);
      int isView = s->bSchemas && s->aWorkSchema[i2].zType
                && strcmp(s->aWorkSchema[i2].zType, "view")==0;
      if( (isVtab || isView) && s->aWorkSchema[i2].zName
       && sqlite3_stricmp(s->aWorkSchema[i2].zName, zName)==0 ){
        SchemaEntry *pOldRow = findSchemaEntry(s->aOldSchema, s->nOldSchema, zName);
        s->aRemoveStaged[k] = 1;
        if( pOldRow && pOldRow->zName ){
          s->azTouched[s->nTouched++] = pOldRow->zName;
          if( isVtab && strcmp(pOldRow->zName, s->aWorkSchema[i2].zName)!=0 ){
            s->azTouched[s->nTouched++] = s->aWorkSchema[i2].zName;
          }
        }else{
          s->azTouched[s->nTouched++] = s->aWorkSchema[i2].zName;
        }
        break;
      }
    }
    if( s->aRemoveStaged[k] ) continue;
    for(i2=0; i2<s->nOldSchema; i2++){
      if( doltliteVtabShadowNameMatch(db, &s->aOldSchema[i2], zName)
       && findSchemaEntry(s->aWorkSchema, s->nWorkSchema, s->aOldSchema[i2].zName) ){
        SchemaEntry *pOldRow = findSchemaEntry(s->aOldSchema, s->nOldSchema, zName);
        s->aRemoveStaged[k] = 1;
        if( pOldRow && pOldRow->zName ){
          s->azTouched[s->nTouched++] = pOldRow->zName;
        }
        break;
      }
    }
  }
  for(k=s->nStaged-1; k>=0; k--){
    if( s->aRemoveStaged[k] ){
      doltliteCatalogRemoveAt(s->aStaged, &s->nStaged, k);
    }
  }
  return SQLITE_OK;
}

static int amRefreshIndexesAndVtabs(
  sqlite3 *db,
  sqlite3_context *context,
  CommitStageModCtx *s
){
  int i2, k2, rc;

  /* Index entries are unnamed, so by-name overlays never refresh them.
  ** Rebuild: working-sourced tables take working indexes, staged-only keep
  ** theirs, deleted tables drop them. */
  for(i2=0; i2<s->nTouched; i2++){
    addRemoveIndexEntriesOfTable(s->aStaged, &s->nStaged,
                                 s->aOldSchema, s->nOldSchema,
                                 s->azTouched[i2]);
  }
  for(i2=0; i2<s->nFromWorking; i2++){
    if( !doltliteFindTableByNameNoCase(s->aStaged, s->nStaged,
                                       s->azTouched[i2]) ){
      continue;
    }
    rc = addAppendIndexEntriesOfTable(context, &s->aStaged, &s->nStaged,
                                      s->aWorking, s->nWorking,
                                      s->aWorkSchema, s->nWorkSchema,
                                      s->azTouched[i2]);
    if( rc!=SQLITE_OK ) return rc;
  }

  for(i2=0; i2<s->nOldSchema+s->nHeadSchema; i2++){
    const SchemaEntry *pRow = i2<s->nOldSchema
        ? &s->aOldSchema[i2] : &s->aHeadSchema[i2-s->nOldSchema];
    int inWorking = 0;
    int shadowKept = 0;
    if( !doltliteSchemaEntryIsVtab(pRow) ) continue;
    inWorking = doltliteFindVtabSchemaByName(s->aWorkSchema, s->nWorkSchema,
                                             pRow->zName)!=0;
    if( !inWorking ){
      for(k2=0; k2<s->nStaged; k2++){
        if( s->aStaged[k2].iTable>1 && s->aStaged[k2].zName
         && doltliteVtabShadowNameMatch(db, pRow, s->aStaged[k2].zName) ){
          shadowKept = 1;
          break;
        }
      }
    }
    if( inWorking || !shadowKept ){
      s->azTouched[s->nTouched++] = pRow->zName;
    }
  }
  return SQLITE_OK;
}

static int doltliteCommitStageModifiedOnly(
  sqlite3 *db,
  sqlite3_context *context,
  int amend,
  const DoltliteBranchCommitState *pBranch,
  ProllyHash *pStagedOut
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  CommitStageModCtx s;
  char *zErr = 0;
  int rc;

  memset(&s, 0, sizeof(s));
  rc = amLoadCatalogsAndSchemas(db, context, cs, pBranch, &s);
  if( rc!=SQLITE_OK ) goto done;
  rc = amOverlayAndMarkRemovals(db, context, &s);
  if( rc!=SQLITE_OK ) goto done;
  rc = amRefreshIndexesAndVtabs(db, context, &s);
  if( rc!=SQLITE_OK ) goto done;

  if( s.nStaged==0 ){
    /* --amend of the initial commit still rewrites that commit when -a
    ** finds no tracked table. */
    if( amend ){
      rc = SQLITE_OK;
    }else{
      sqlite3_result_error(context,
        "nothing to commit, working tree clean (use dolt_add to stage changes)", -1);
      rc = SQLITE_ERROR;
    }
    goto done;
  }

  /* Settle numbering, then compose the staged master: touched tables from
  ** working, everything else keeps prior rows. Wholesale working-master
  ** adoption dropped rename-kept tables from the commit. */
  rc = doltliteComposeAndInstallMaster(db, s.aWorking, s.nWorking,
                                       &s.aStaged, &s.nStaged,
                                       s.azTouched, s.nTouched,
                                       s.bSchemas, 1, 0, &zErr);
  if( rc!=SQLITE_OK ){
    if( zErr ){
      sqlite3_result_error(context, zErr, -1);
      sqlite3_free(zErr);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    goto done;
  }
  sqlite3_free(zErr);

  rc = doltliteWriteCatalogEntries(db, cs, s.aStaged, s.nStaged,
                                   pBranch ? &pBranch->working : 0,
                                   pStagedOut);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
  }

done:
  sqlite3_free((void*)s.azTouched);
  sqlite3_free(s.aRemoveStaged);
  freeSchemaEntries(s.aWorkSchema, s.nWorkSchema);
  freeSchemaEntries(s.aOldSchema, s.nOldSchema);
  freeSchemaEntries(s.aHeadSchema, s.nHeadSchema);
  addNameIndexFree(&s.workingIdx);
  addNameIndexFree(&s.headIdx);
  addNameIndexFree(&s.stagedIdx);
  doltliteFreeCatalog(s.aWorking, s.nWorking);
  doltliteFreeCatalog(s.aHead, s.nHead);
  doltliteFreeCatalog(s.aStaged, s.nStaged);
  return rc;
}

/* Resolve parent, author, and message (--amend/--author) and store the
** commit; hash in pCommitHashOut. */
static int doltliteCommitCreateObject(
  sqlite3 *db,
  sqlite3_context *context,
  const DoltliteCommitOptions *opts,
  const ProllyHash *pCatalogHash,
  ProllyHash *pCommitHashOut,
  const DoltliteBranchCommitState *pBranch
){
  ProllyHash parentHash;
  ProllyHash aExtraParents[DOLTLITE_MAX_PARENTS];
  int nExtraParents = 0;
  char *zParsedName = 0, *zParsedEmail = 0;
  char *zAmendMessage = 0;
  const char *zMessage;
  const char *zAuthor;
  int rc;

  assert( db!=0 && context!=0 && opts!=0 );
  assert( pCatalogHash!=0 && pCommitHashOut!=0 );
  zMessage = opts->zMessage;
  zAuthor = opts->zAuthor;
  if( pBranch ) parentHash = pBranch->head;
  else doltliteGetSessionHead(db, &parentHash);

  if( opts->amend ){
    DoltliteCommit headCommit;
    memset(&headCommit, 0, sizeof(headCommit));
    if( prollyHashIsEmpty(&parentHash) ){
      sqlite3_result_error(context,
        "cannot --amend: branch has no commits", -1);
      return SQLITE_ERROR;
    }
    rc = doltliteLoadCommit(db, &parentHash, &headCommit);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(context, db,
        "cannot --amend: failed to load HEAD commit", rc);
      return rc;
    }
    if( doltliteCommitParentCount(&headCommit)==0 ){
      /* Rewrite the initial commit in place. It stays parentless. */
      memset(&parentHash, 0, sizeof(parentHash));
    }else{
      const ProllyHash *pParent = doltliteCommitParentHash(&headCommit, 0);
      if( !pParent || prollyHashIsEmpty(pParent) ){
        doltliteCommitClear(&headCommit);
        sqlite3_result_error(context,
          "cannot --amend: HEAD has no parent (initial commit)", -1);
        return SQLITE_ERROR;
      }
      memcpy(&parentHash, pParent, sizeof(ProllyHash));
    }
    /* Carry remaining parents. Amending a merge with only its first parent
    ** drops the merged branch out of ancestry. */
    {
      int nParent = doltliteCommitParentCount(&headCommit);
      int i;
      for(i=1; i<nParent && nExtraParents<DOLTLITE_MAX_PARENTS-1; i++){
        const ProllyHash *pExtra = doltliteCommitParentHash(&headCommit, i);
        if( pExtra && !prollyHashIsEmpty(pExtra) ){
          memcpy(&aExtraParents[nExtraParents++], pExtra, sizeof(ProllyHash));
        }
      }
    }
    if( !zMessage || !*zMessage ){
      zAmendMessage = sqlite3_mprintf("%s",
          headCommit.zMessage ? headCommit.zMessage : "");
      if( !zAmendMessage ){
        doltliteCommitClear(&headCommit);
        sqlite3_result_error_code(context, SQLITE_NOMEM);
        return SQLITE_NOMEM;
      }
      zMessage = zAmendMessage;
    }
    doltliteCommitClear(&headCommit);
  }

  /* A merge commit needs a second parent. Cherry-pick, revert, and rebase
  ** replay leave the source empty (single-parent result). */
  {
    u8 isMerging = 0;
    ProllyHash mergeCommit;
    if( pBranch ){
      isMerging = pBranch->merging;
      mergeCommit = pBranch->merge;
    }else{
      doltliteGetSessionMergeState(db, &isMerging, &mergeCommit, 0);
    }
    if( isMerging && !prollyHashIsEmpty(&mergeCommit)
     && prollyHashCompare(&mergeCommit, &parentHash)!=0
     && nExtraParents < DOLTLITE_MAX_PARENTS-1 ){
      int i;
      for(i=0; i<nExtraParents; i++){
        if( prollyHashCompare(&aExtraParents[i], &mergeCommit)==0 ) break;
      }
      if( i>=nExtraParents ){
        memcpy(&aExtraParents[nExtraParents++], &mergeCommit,
               sizeof(ProllyHash));
      }
    }
  }

  if( zAuthor ){
    rc = doltliteCmdParseAuthor(context, zAuthor,
                                &zParsedName, &zParsedEmail);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zAmendMessage);
      return rc;
    }
  }

  {
    const char *p = zMessage;
    while( p && (*p==' ' || *p=='\t' || *p=='\n' || *p=='\r') ) p++;
    if( !p || *p==0 ){
      sqlite3_free(zAmendMessage);
      sqlite3_free(zParsedName);
      sqlite3_free(zParsedEmail);
      sqlite3_result_error(context,
        "dolt_commit requires a non-empty message", -1);
      return SQLITE_ERROR;
    }
  }

  doltliteSetSignNext(db, opts->sign, opts->zSignKey);
  rc = doltliteCreateAndStoreCommitWithTime(db, &parentHash, pCatalogHash,
      zMessage, zParsedName, zParsedEmail, aExtraParents, nExtraParents,
      opts->zDate!=0, opts->explicitTimestamp, pCommitHashOut);
  doltliteSetSignNext(db, 0, 0);
  sqlite3_free(zAmendMessage);
  sqlite3_free(zParsedName);
  sqlite3_free(zParsedEmail);
  if( rc!=SQLITE_OK ){
    char *zSignErr = doltliteTakeSignError(db);
    if( zSignErr ){
      sqlite3_result_error(context, zSignErr, -1);
      sqlite3_free(zSignErr);
    }else{
      sqlite3_result_error_code(context, rc);
    }
    return rc;
  }
  return SQLITE_OK;
}

static int doltliteCommitNextForeignKeyParent(
  const char **pzSql,
  char **pzParent
){
  const char *z = *pzSql;
  int type;
  int n;

  *pzParent = 0;
  while( *z ){
    n = sqlite3GetToken((const u8*)z, &type);
    if( n<=0 || type==TK_ILLEGAL ) return SQLITE_CORRUPT;
    if( type!=TK_STRING && type!=TK_BLOB && type!=TK_COMMENT
     && type!=TK_SPACE && n==10 && sqlite3_strnicmp(z, "REFERENCES", 10)==0 ){
      z += n;
      do{
        if( !*z ) return SQLITE_CORRUPT;
        n = sqlite3GetToken((const u8*)z, &type);
        if( n<=0 || type==TK_ILLEGAL ) return SQLITE_CORRUPT;
        if( type!=TK_SPACE && type!=TK_COMMENT ) break;
        z += n;
      }while( 1 );
      *pzParent = sqlite3_mprintf("%.*s", n, z);
      if( !*pzParent ) return SQLITE_NOMEM;
      sqlite3Dequote(*pzParent);
      *pzSql = z + n;
      return SQLITE_ROW;
    }
    z += n;
  }
  *pzSql = z;
  return SQLITE_DONE;
}

static int doltliteCommitFindMissingForeignKeyParent(
  sqlite3 *db,
  const ProllyHash *pCatalogHash,
  SchemaEntry *aSchema,
  int nSchema,
  char **pzChild,
  char **pzParent
){
  int i;
  *pzChild = 0;
  *pzParent = 0;
  for(i=0; i<nSchema; i++){
    const char *z;
    char *zParent = 0;
    int rc;
    if( !aSchema[i].zType || sqlite3_stricmp(aSchema[i].zType, "table")!=0
     || !aSchema[i].zSql || !aSchema[i].zName
     || doltliteSchemaSqlIsVirtualTable(aSchema[i].zSql) ){
      continue;
    }
    z = aSchema[i].zSql;
    while( (rc = doltliteCommitNextForeignKeyParent(&z, &zParent))==SQLITE_ROW ){
      int j;
      int found = 0;
      for(j=0; j<nSchema; j++){
        if( aSchema[j].zType
         && sqlite3_stricmp(aSchema[j].zType, "table")==0
         && aSchema[j].zName
         && sqlite3_stricmp(aSchema[j].zName, zParent)==0 ){
          found = 1;
          break;
        }
      }
      if( !found ){
        rc = doltliteNonlocalCatalogClaims(db, pCatalogHash, zParent, &found);
        if( rc!=SQLITE_OK ){
          sqlite3_free(zParent);
          return rc;
        }
      }
      if( !found ){
        *pzChild = sqlite3_mprintf("%s", aSchema[i].zName);
        if( !*pzChild ){
          sqlite3_free(zParent);
          return SQLITE_NOMEM;
        }
        *pzParent = zParent;
        return SQLITE_OK;
      }
      sqlite3_free(zParent);
      zParent = 0;
    }
    if( rc!=SQLITE_DONE ) return rc;
  }
  return SQLITE_OK;
}

int doltliteCommitValidateForeignKeyParents(
  sqlite3 *db,
  sqlite3_context *context,
  const ProllyHash *pCatalogHash
){
  SchemaEntry *aSchema = 0;
  int nSchema = 0;
  char *zChild = 0;
  char *zParent = 0;
  char *zErr;
  int rc;

  rc = loadSchemaFromCatalog(db, doltliteGetChunkStore(db),
      doltliteGetCache(db), pCatalogHash, &aSchema, &nSchema);
  if( rc==SQLITE_OK ){
    rc = doltliteCommitFindMissingForeignKeyParent(
        db, pCatalogHash, aSchema, nSchema, &zChild, &zParent);
  }
  freeSchemaEntries(aSchema, nSchema);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zChild);
    sqlite3_free(zParent);
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( !zParent ) return SQLITE_OK;

  zErr = sqlite3_mprintf(
      "foreign key on table `%q` requires the referenced table `%q`",
      zChild, zParent);
  sqlite3_free(zChild);
  sqlite3_free(zParent);
  if( !zErr ){
    sqlite3_result_error_code(context, SQLITE_NOMEM);
    return SQLITE_NOMEM;
  }
  sqlite3_result_error(context, zErr, -1);
  sqlite3_free(zErr);
  return SQLITE_ERROR;
}

/* The seed commit records the empty catalog hash. A catalog holding only
** an empty schema table with no user_version or application_id is that
** same empty database. */
static int commitCatalogIsPristine(
  sqlite3 *db,
  const ProllyHash *pCat,
  int *pPristine
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  struct TableEntry *aTables = 0;
  const u8 *pEntries = 0;
  u8 *pData = 0;
  int nData = 0, nTables = 0;
  int rc;

  *pPristine = prollyHashIsEmpty(pCat);
  if( *pPristine || !cs ) return SQLITE_OK;
  rc = chunkStoreGetCatalog(cs, pCat, &pData, &nData);
  if( rc!=SQLITE_OK ) return rc;
  if( catalogParseHeader(pData, nData, &nTables, &pEntries)
   && nTables==1
   && memcmp(pData + CAT_HEADER_SIZE_V3, "\0\0\0\0\0\0\0\0", 8)==0 ){
    rc = doltliteLoadCatalog(db, pCat, &aTables, &nTables, 0);
    if( rc==SQLITE_OK ){
      *pPristine = nTables==1 && aTables[0].iTable==1
                && prollyHashIsEmpty(&aTables[0].root);
      doltliteFreeCatalog(aTables, nTables);
    }
  }
  sqlite3_free(pData);
  return rc;
}

typedef struct DoltliteNamedCommit DoltliteNamedCommit;
struct DoltliteNamedCommit {
  const char *zBranch;
  DoltliteBranchCommitState state;
  ProllyHash commit;
};

static int doltliteCommitNamedRef(sqlite3 *db, ChunkStore *cs, void *pArg){
  DoltliteNamedCommit *p = pArg;
  ProllyHash workingSet;
  int rc = chunkStoreGetBranchWorkingSet(cs, p->zBranch, &workingSet);
  if( rc==SQLITE_NOTFOUND ){
    memset(&workingSet, 0, sizeof(workingSet));
    rc = SQLITE_OK;
  }
  if( rc==SQLITE_OK
   && prollyHashCompare(&workingSet, &p->state.workingSet)!=0 ) rc = SQLITE_BUSY;
  if( rc==SQLITE_OK ) rc = chunkStoreUpdateBranch(cs, p->zBranch, &p->commit);
  if( rc==SQLITE_OK ){
    rc = doltliteWriteBranchCommitState(db, p->zBranch, &p->state, &p->commit);
  }
  return rc;
}

static int commitCheckEntryPreconditions(
  sqlite3_context *context,
  sqlite3 *db,
  ChunkStore *cs
){
  if( db->nVdbeWrite>0 ){
    sqlite3_result_error(context,
        "cannot commit while a write statement is active", -1);
    return SQLITE_ERROR;
  }
  if( doltliteCmdRejectDetached(context) ) return SQLITE_ERROR;
  if( doltliteCmdRejectReadOnly(context) ) return SQLITE_ERROR;
  if( !cs ){
    sqlite3_result_error(context, doltliteVcUnavailableMessage(db), -1);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

static int commitValidateDateAndMessage(
  sqlite3_context *context,
  DoltliteCommitOptions *opts
){
  if( opts->zDate
   && doltliteParseCommitDate(opts->zDate, &opts->explicitTimestamp)!=SQLITE_OK ){
    char *zErr = sqlite3_mprintf(
        "could not parse --date `%s` (expected YYYY-MM-DD or "
        "YYYY-MM-DDTHH:MM:SS[Z|±HH:MM])", opts->zDate);
    sqlite3_result_error(context, zErr ? zErr : "bad --date", -1);
    sqlite3_free(zErr);
    return SQLITE_ERROR;
  }
  if( (!opts->zMessage || opts->zMessage[0]==0) && !opts->amend ){
    sqlite3_result_error(context,
      "dolt_commit requires a message: SELECT dolt_commit('-m', 'msg')", -1);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

static int commitComposeBranchCatalog(
  sqlite3_context *context,
  DoltliteCommitOptions *opts,
  DoltliteBranchCommitState *st,
  ProllyHash *pCatalog
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  int rc = SQLITE_OK;
  *pCatalog = st->staged;
  if( opts->addAll ){
    rc = doltliteComposeStageAll(db, context, &st->working, &st->headCatalog,
        &st->staged, st->onRebasePlan, pCatalog);
  }else if( opts->addModifiedOnly ){
    rc = doltliteCommitStageModifiedOnly(db, context, opts->amend, st, pCatalog);
  }
  if( rc==SQLITE_OK && prollyHashIsEmpty(pCatalog) ) *pCatalog = st->headCatalog;
  return rc;
}

static int commitBuildBranchCommit(
  sqlite3_context *context,
  DoltliteCommitOptions *opts,
  DoltliteBranchCommitState *st,
  const char *zEmptyBranchName,
  int bCheckSessionConflicts,
  int bAllowRebaseEdit,
  ProllyHash *pCommitOut,
  int *pbSkipped
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ProllyHash catalog;
  int rc;

  *pbSkipped = 0;
  if( !prollyHashIsEmpty(&st->conflicts)
   || (bCheckSessionConflicts && doltliteSessionHasUnresolvedConflicts(db)) ){
    sqlite3_result_error(context, "cannot commit: unresolved merge conflicts", -1);
    return SQLITE_ERROR;
  }
  if( !opts->force && !prollyHashIsEmpty(&st->violations) ){
    sqlite3_result_error(context,
        "cannot commit: unresolved constraint violations", -1);
    return SQLITE_ERROR;
  }
  if( opts->amend && (st->merging || (st->rebaseFlags
   && (!bAllowRebaseEdit || (st->rebaseFlags & WS_REBASE_FLAG_EDIT)==0))) ){
    sqlite3_result_error(context, "cannot amend during a merge or rebase", -1);
    return SQLITE_ERROR;
  }
  rc = commitComposeBranchCatalog(context, opts, st, &catalog);
  if( rc!=SQLITE_OK ) return rc;
  if( !st->merging && (!opts->amend || opts->skipEmpty)
   && prollyHashCompare(&catalog, &st->headCatalog)==0 ){
    if( opts->skipEmpty ){
      *pbSkipped = 1;
      return SQLITE_OK;
    }
    if( !opts->allowEmpty ){
      if( zEmptyBranchName ){
        char *zErr = sqlite3_mprintf("nothing to commit on %s", zEmptyBranchName);
        sqlite3_result_error(context, zErr ? zErr : "nothing to commit", -1);
        sqlite3_free(zErr);
      }else{
        sqlite3_result_error(context, "nothing to commit, working tree clean", -1);
      }
      return SQLITE_ERROR;
    }
  }
  if( !opts->force
   && doltliteCommitValidateForeignKeyParents(db, context, &catalog)!=SQLITE_OK ){
    return SQLITE_ERROR;
  }
  return doltliteCommitCreateObject(db, context, opts, &catalog, pCommitOut, st);
}

static void doltliteCommitNamedBranch(
  sqlite3_context *context,
  DoltliteCommitOptions *opts
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  DoltliteNamedCommit m;
  DoltliteBranchExpectation expected;
  Btree *pAttached = 0;
  char hex[PROLLY_HASH_SIZE*2+1];
  int bSkipped = 0;
  int rc;
  memset(&m, 0, sizeof(m));
  m.zBranch = opts->zBranch;
  if( chunkStoreFindBranch(doltliteGetChunkStore(db),
      doltliteGetSessionBranch(db), 0)==SQLITE_NOTFOUND ){
    doltliteCmdResultWriteTxnError(context, db, SQLITE_BUSY);
    return;
  }
  if( opts->zAuthor
   && doltliteCommitValidateAuthor(context, opts->zAuthor)!=SQLITE_OK ) return;
  if( opts->zDate
   && doltliteParseCommitDate(opts->zDate, &opts->explicitTimestamp)!=SQLITE_OK ){
    sqlite3_result_error(context, "could not parse --date", -1);
    return;
  }
  if( (!opts->zMessage || !opts->zMessage[0]) && !opts->amend ){
    sqlite3_result_error(context, "dolt_commit requires a message", -1);
    return;
  }
  /* The target attached here and the transaction's only dirty branch: its
  ** writes are what this commits. */
  if( doltliteStoreDirtyBranches(db, &pAttached)!=1 || pAttached==0
   || pAttached==db->aDb[0].pBt
   || strcmp(doltliteBtreeBranchName(pAttached), m.zBranch)!=0 ){
    pAttached = 0;
  }else if( !doltliteInAtomicCommand(db) ){
    rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return;
    }
    pAttached = 0;
  }
  rc = doltliteReadBranchCommitState(db, m.zBranch, &m.state);
  if( rc==SQLITE_NOTFOUND ){
    sqlite3_result_error(context, "commit target branch not found", -1);
    return;
  }
  if( rc==SQLITE_OK && pAttached ){
    ProllyHash head;
    rc = doltliteBtreeBranchSnapshot(pAttached, &head, &m.state.staged,
                                     &m.state.working);
    if( rc==SQLITE_OK && prollyHashCompare(&head, &m.state.head)!=0 ){
      doltliteCmdResultWriteTxnError(context, db, SQLITE_BUSY);
      return;
    }
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }
  rc = commitBuildBranchCommit(context, opts, &m.state, 0, 1, 1,
                               &m.commit, &bSkipped);
  if( rc!=SQLITE_OK ) return;
  if( bSkipped ){
    sqlite3_result_int(context, 0);
    return;
  }
  if( !db->autoCommit || db->pSavepoint ){
    rc = doltlitePrepareJoinedCommit(db);
    if( rc==SQLITE_DONE ) rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return;
    }
  }
  expected.zBranch = m.zBranch;
  expected.pTip = &m.state.head;
  doltliteTestRunBeforeRefInstallHook();
  rc = doltliteMutateRefsExpected(db, &expected, 1, doltliteCommitNamedRef, &m);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return;
  }
  doltliteStoreBranchMoved(db, m.zBranch);
  if( pAttached ) doltliteBtreeBranchCommitted(pAttached, &m.commit);
  doltliteHashToHex(&m.commit, hex);
  doltliteHistoricalModulesReset(db);
  sqlite3_result_text(context, hex, -1, SQLITE_TRANSIENT);
}

static int commitAllSessionEmpty(sqlite3_context*, DoltliteCommitOptions*,
                                 int*);

static int commitValidatePreconditions(
  sqlite3_context *context,
  sqlite3 *db,
  ChunkStore *cs,
  DoltliteCommitOptions *opts
){
  int hasSchemaConflicts = 0;
  ProllyHash cfHash;
  int rc;

  if( opts->zAuthor
   && doltliteCommitValidateAuthor(context, opts->zAuthor)!=SQLITE_OK ){
    return SQLITE_ERROR;
  }
  if( cs->refs.nBranches>0
   && chunkStoreFindBranch(cs, doltliteGetSessionBranch(db), 0)==SQLITE_NOTFOUND ){
    doltliteCmdResultWriteTxnError(context, db, SQLITE_BUSY);
    return SQLITE_BUSY;
  }
  if( opts->amend ){
    u8 isMerging = 0;
    u8 isRebasing = 0;
    doltliteGetSessionMergeState(db, &isMerging, 0, 0);
    if( isMerging ){
      sqlite3_result_error(context,
        "you are in the middle of a merge -- cannot amend", -1);
      return SQLITE_ERROR;
    }
    doltliteGetSessionRebaseState(db, &isRebasing, 0, 0, 0, 0);
    if( isRebasing
     && (doltliteGetSessionRebaseFlags(db) & WS_REBASE_FLAG_EDIT)==0 ){
      sqlite3_result_error(context,
        "you are in the middle of a rebase -- cannot amend", -1);
      return SQLITE_ERROR;
    }
    if( doltliteSessionHasPendingReplayCommit(db) ){
      sqlite3_result_error(context,
        "you are in the middle of a cherry-pick -- cannot amend", -1);
      return SQLITE_ERROR;
    }
  }
  if( !opts->force && doltliteSessionHasConstraintViolations(db) ){
    sqlite3_result_error(context,
      "cannot commit: unresolved entries in dolt_constraint_violations. "
      "Resolve them (DELETE from the per-table vtable) then retry, or "
      "pass --force to commit anyway.", -1);
    return SQLITE_ERROR;
  }
  if( commitValidateDateAndMessage(context, opts)!=SQLITE_OK ){
    return SQLITE_ERROR;
  }
  rc = doltliteSessionHasSchemaConflicts(db, &hasSchemaConflicts);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( hasSchemaConflicts ){
    sqlite3_result_error(context,
      "cannot commit: unresolved schema conflicts. Abort the merge, align "
      "the schemas on one side, then rerun the merge.", -1);
    return SQLITE_ERROR;
  }
  rc = doltliteGetSessionConflictsCatalog(db, &cfHash);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( !prollyHashIsEmpty(&cfHash) ){
    sqlite3_result_error(context,
      "cannot commit: unresolved merge conflicts. Use dolt_conflicts_resolve() first.", -1);
    return SQLITE_ERROR;
  }
  return SQLITE_OK;
}

/* Final merge commits refresh derived sqlite_stat rows. */
static int commitRefreshMergeStats(
  sqlite3 *db,
  sqlite3_context *context
){
  u8 isMergingCommit = 0;
  sqlite3_stmt *pProbe = 0;
  int hasStat1 = 0;
  ProllyHash refreshedCat;

  doltliteGetSessionMergeState(db, &isMergingCommit, 0, 0);
  if( !isMergingCommit ) return SQLITE_OK;
  if( sqlite3_prepare_v2(db,
      "SELECT 1 FROM main.sqlite_master "
      "WHERE type='table' AND name='sqlite_stat1' LIMIT 1",
      -1, &pProbe, 0)==SQLITE_OK ){
    if( sqlite3_step(pProbe)==SQLITE_ROW ) hasStat1 = 1;
    sqlite3_finalize(pProbe);
  }
  if( !hasStat1 ) return SQLITE_OK;
  (void)sqlite3_exec(db, "ANALYZE main", 0, 0, 0);
  if( doltliteFlushCatalogToHash(db, &refreshedCat)==SQLITE_OK ){
    int rc = commitStageAnalyzedStats(db, context, &refreshedCat);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
  }
  return SQLITE_OK;
}

static int commitResolveStagedCatalog(
  sqlite3 *db,
  sqlite3_context *context,
  const DoltliteCommitOptions *pOpts,
  ProllyHash *pCatalogHash
){
  int rc;
  u8 isMerging = 0;

  doltliteGetSessionStaged(db, pCatalogHash);
  if( prollyHashIsEmpty(pCatalogHash) ){
    if( pOpts->skipEmpty ){
      sqlite3_result_int(context, 0);
      return SQLITE_DONE;
    }
    /* Nothing staged: --amend reuses HEAD's tree, as --allow-empty does. */
    if( (pOpts->allowEmpty || pOpts->amend)
     && doltliteGetHeadCatalogHash(db, pCatalogHash)==SQLITE_OK ){
      /* catalogHash populated from HEAD */
    }else{
      sqlite3_result_error(context,
        "nothing to commit (use dolt_add first, or dolt_commit('-A', '-m', 'msg'))", -1);
      return SQLITE_ERROR;
    }
  }

  doltliteGetSessionMergeState(db, &isMerging, 0, 0);
  if( !isMerging && (!pOpts->amend || pOpts->skipEmpty)
   && !doltliteSessionHasPendingReplayCommit(db) ){
    ProllyHash headCatHash;
    int bSame = 0;
    rc = doltliteGetHeadCatalogHash(db, &headCatHash);
    if( rc==SQLITE_OK && !prollyHashIsEmpty(&headCatHash) ){
      bSame = prollyHashCompare(pCatalogHash, &headCatHash)==0;
    }else if( rc==SQLITE_OK ){
      rc = commitCatalogIsPristine(db, pCatalogHash, &bSame);
    }
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
      return rc;
    }
    if( bSame && !pOpts->allowEmpty ){
      if( pOpts->skipEmpty ){
        sqlite3_result_int(context, 0);
      }else{
        sqlite3_result_error(context,
          "nothing to commit, working tree clean (use dolt_add to stage changes)", -1);
      }
      return SQLITE_DONE;
    }
  }
  return SQLITE_OK;
}

static int commitRegisterAndAdvanceBranch(
  sqlite3 *db,
  sqlite3_context *context,
  int pinnedRead,
  const ProllyHash *pPinnedHead,
  const ProllyHash *pCatalogHash,
  const ProllyHash *pCommitHash
){
  DoltliteTxnState mutationState;
  ProllyHash sessionHeadBeforeLock;
  ProllyHash workingCatHash;
  ProllyHash mergeCommit;
  u8 wasMerging = 0;
  int rc;

  memset(&mutationState, 0, sizeof(mutationState));

  rc = doltliteForEachUserTableInCatalog(db, "dolt_workspace_",
      doltliteWorkspaceTableModule(), pCatalogHash);
  if( rc==SQLITE_OK ){
    rc = doltliteForEachUserTableInCatalog(db, "dolt_blame_",
        doltliteBlameTableModule(), pCatalogHash);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteForEachUserTableInCatalog(db, "dolt_constraint_violations_",
        doltliteConstraintViolationTableModule(), pCatalogHash);
  }
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }

  if( pinnedRead ){
    sessionHeadBeforeLock = *pPinnedHead;
  }else{
    doltliteGetSessionHead(db, &sessionHeadBeforeLock);
  }
  rc = doltliteSaveTxnState(db, &mutationState);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }

  doltliteGetSessionMergeState(db, &wasMerging, &mergeCommit, 0);
  if( wasMerging || !prollyHashIsEmpty(&mergeCommit) ){
    rc = doltliteClearSessionMergeState(db);
  }
  if( rc==SQLITE_OK ) rc = doltliteSetSessionPendingReplayCommit(db, 0);
  /* --force is the only way to reach here with CVs present. Leave them on
  ** the working set so they follow the branch, matching Dolt. */
  if( rc==SQLITE_OK ){
    rc = doltliteFlushCatalogToHash(db, &workingCatHash);
    /* Test hook: stop after the catalog hash exists and before it is stored,
    ** so a peer insert can land in that gap. */
    if( rc==SQLITE_OK ) doltliteTestPause("DOLTLITE_PAUSE_BEFORE_BRANCH_ADVANCE");
    if( rc==SQLITE_OK ){
      rc = doltliteCompareAndAdvanceBranchCurrentCatalog(
          db, &sessionHeadBeforeLock, pCommitHash, pCatalogHash,
          &workingCatHash);
    }
  }
  if( rc!=SQLITE_OK ){
    int origRc = rc;
    rc = doltliteRestoreTxnStateOnFailure(db, &mutationState, rc);
    if( origRc==SQLITE_BUSY && rc==SQLITE_BUSY ){
      sqlite3_result_error(context,
          "cannot commit: database is busy or branch HEAD changed. "
          "Please retry your transaction.", -1);
    }
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  doltliteTxnStateClear(&mutationState);
  return SQLITE_OK;
}

static void doltliteCommitFuncImpl(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv,
  ProllyHash *pSavedStaged,
  int *pDidStage
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommitOptions opts;
  ProllyHash commitHash;
  ProllyHash catalogHash;
  ProllyHash sessionHeadBeforeLock;
  char hexBuf[PROLLY_HASH_SIZE*2+1];
  int sealTopLevel = doltliteSavepointIsTopLevelTxn(db)
                  && !doltliteInAtomicCommand(db);
  int pinnedRead = !db->autoCommit
                && sqlite3_txn_state(db, "main")==SQLITE_TXN_READ;
  int rc;
  int parseRc;

  if( commitCheckEntryPreconditions(context, db, cs)!=SQLITE_OK ) return;

  parseRc = doltliteCommitParseOptions(context, argc, argv, &opts);
  if( parseRc==SQLITE_OK && opts.zBranch
   && strcmp(opts.zBranch, doltliteGetSessionBranch(db))!=0 ){
    doltliteCommitNamedBranch(context, &opts);
    return;
  }

  if( pinnedRead ){
    doltliteGetSessionHead(db, &sessionHeadBeforeLock);
    rc = doltliteRefreshAndConfirmHead(db, cs, &sessionHeadBeforeLock);
    if( rc!=SQLITE_OK ){
      if( rc==SQLITE_BUSY ){
        doltliteCmdResultBranchBusyOrGone(context, db, "commit");
      }
      sqlite3_result_error_code(context, rc);
      return;
    }
    chunkStoreUnlock(cs);
    doltliteInvalidateSessionWorkingState(db);
  }

  /* A commit made here would end the transaction and publish the rows it
  ** wrote on a branch it has since left. With nothing to commit the
  ** statement fails below instead, and those rows stay as written. */
  if( parseRc==SQLITE_OK && doltliteTxnCheckoutLeftOtherDirty(db) ){
    int bEmpty = 0;
    if( commitAllSessionEmpty(context, &opts, &bEmpty)!=SQLITE_OK ) return;
    if( !bEmpty ){
      sqlite3_result_error(context,
          "Cannot commit changes on more than one branch / database", -1);
      return;
    }
  }

  /* Seal top-level SAVEPOINT before option validation: Dolt keeps that
  ** SQL txn durable even when dolt_commit later errors. */
  if( sealTopLevel ){
    rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error(context, sqlite3_errmsg(db), -1);
      sqlite3_result_error_code(context, rc);
      return;
    }
  }else if( doltliteSavepointIsTopLevelTxn(db) && !db->bVcNestedCommand ){
    (void)doltliteDeferJoinedCommandSealOnError(db);
  }

  if( parseRc!=SQLITE_OK ) return;
  if( commitValidatePreconditions(context, db, cs, &opts)!=SQLITE_OK ) return;

  if( !sealTopLevel && (!db->autoCommit || db->pSavepoint) ){
    /* Plain BEGIN and nested SAVEPOINT stay rollbackable until validation. */
    rc = doltlitePrepareJoinedCommit(db);
    if( rc==SQLITE_DONE ) rc = sqlite3_exec(db, "COMMIT", 0, 0, 0);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error(context, sqlite3_errmsg(db), -1);
      sqlite3_result_error_code(context, rc);
      return;
    }
  }

  if( opts.addAll || opts.addModifiedOnly ){
    doltliteGetSessionStaged(db, pSavedStaged);
    *pDidStage = 1;
  }

  if( opts.addAll ){
    rc = doltliteAddStageAll(db, context, 0);
    if( rc!=SQLITE_OK ) return;
  }else if( opts.addModifiedOnly ){
    rc = doltliteCommitStageModifiedOnly(db, context, opts.amend, 0, 0);
    if( rc!=SQLITE_OK ) return;
  }

  if( commitRefreshMergeStats(db, context)!=SQLITE_OK ) return;
  if( commitResolveStagedCatalog(db, context, &opts, &catalogHash)!=SQLITE_OK ){
    return;
  }

  if( !opts.force
   && doltliteCommitValidateForeignKeyParents(db, context, &catalogHash)!=SQLITE_OK ){
    return;
  }

  rc = doltliteCommitCreateObject(db, context, &opts, &catalogHash, &commitHash, 0);
  if( rc!=SQLITE_OK ) return;

  rc = commitRegisterAndAdvanceBranch(
      db, context, pinnedRead, &sessionHeadBeforeLock, &catalogHash, &commitHash);
  if( rc!=SQLITE_OK ) return;

  doltliteHashToHex(&commitHash, hexBuf);
  doltliteHistoricalModulesReset(db);
  sqlite3_result_text(context, hexBuf, -1, SQLITE_TRANSIENT);
}


static void commitRestoreStagedOnError(
  sqlite3_context *context,
  const ProllyHash *pSavedStaged,
  int didStage
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  int isInterrupted;
  if( !didStage ) return;
  isInterrupted = !doltliteVcInterruptDeferred(db, 0)
               && (context->isError==SQLITE_INTERRUPT
                   || AtomicLoad(&db->u1.isInterrupted));
  if( !context->isError && !isInterrupted ) return;
  {
    int rc = doltliteSetSessionStaged(db, pSavedStaged);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(context, rc);
    }else if( isInterrupted ){
      sqlite3_result_error_code(context, SQLITE_INTERRUPT);
    }
  }
}

static void doltliteCommitFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  ProllyHash savedStaged;
  int didStage = 0;
  doltliteCommitFuncImpl(context, argc, argv, &savedStaged, &didStage);
  commitRestoreStagedOnError(context, &savedStaged, didStage);
}

typedef struct CommitAllBranch CommitAllBranch;
struct CommitAllBranch {
  const char *zBranch;
  Btree *pBt;
  DoltliteBranchCommitState state;
  ProllyHash commit;
  int bCommitted;
};

typedef struct CommitAll CommitAll;
struct CommitAll {
  CommitAllBranch *a;
  int n;
};

static int commitAllRefs(sqlite3 *db, ChunkStore *cs, void *pArg){
  CommitAll *p = pArg;
  int i, rc = SQLITE_OK;
  (void)db;
  for(i=0; rc==SQLITE_OK && i<p->n; i++){
    if( p->a[i].bCommitted ){
      rc = chunkStoreUpdateBranch(cs, p->a[i].zBranch, &p->a[i].commit);
    }
  }
  return rc;
}

static int commitAllCompare(const void *a, const void *b){
  return strcmp(((const CommitAllBranch*)a)->zBranch,
                ((const CommitAllBranch*)b)->zBranch);
}

/* dolt_commit seals the transaction before it finds nothing to commit;
** dolt_commit_all must refuse an empty session branch with the
** transaction still open. */
static int commitAllSessionEmpty(
  sqlite3_context *context,
  DoltliteCommitOptions *opts,
  int *pbEmpty
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  DoltliteBranchCommitState st;
  ProllyHash head, catalog;
  u8 merging = 0;
  int rc;
  *pbEmpty = 0;
  if( opts->amend || opts->allowEmpty || opts->skipEmpty ) return SQLITE_OK;
  doltliteGetSessionMergeState(db, &merging, 0, 0);
  if( merging ) return SQLITE_OK;
  rc = doltliteReadBranchCommitState(db, doltliteGetSessionBranch(db), &st);
  if( rc==SQLITE_OK ){
    rc = doltliteBtreeBranchSnapshot(db->aDb[0].pBt, &head, &st.staged,
                                     &st.working);
  }
  if( rc==SQLITE_OK && prollyHashCompare(&head, &st.head)!=0 ) return SQLITE_OK;
  if( rc==SQLITE_OK ) rc = commitComposeBranchCatalog(context, opts, &st, &catalog);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  *pbEmpty = prollyHashCompare(&catalog, &st.headCatalog)==0;
  return SQLITE_OK;
}

/* Another branch of this store written in the transaction: build its
** commit from the transaction's working and staged catalogs. Nothing is
** installed here. */
static int commitAllPrepareBranch(
  sqlite3_context *context,
  DoltliteCommitOptions *opts,
  CommitAllBranch *b
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  DoltliteBranchCommitState *st = &b->state;
  ProllyHash head, staged, working;
  int bSkipped = 0;
  int rc;
  rc = doltliteReadBranchCommitState(db, b->zBranch, st);
  if( rc==SQLITE_OK ) rc = doltliteBtreeBranchSnapshot(b->pBt, &head, &staged, &working);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    return rc;
  }
  if( prollyHashCompare(&head, &st->head)!=0 ){
    sqlite3_result_error(context, "cannot commit: database is busy or branch "
        "HEAD changed. Please retry your transaction.", -1);
    sqlite3_result_error_code(context, SQLITE_BUSY);
    return SQLITE_BUSY;
  }
  st->working = working;
  st->staged = staged;
  rc = commitBuildBranchCommit(context, opts, st, b->zBranch, 0, 0,
                               &b->commit, &bSkipped);
  if( rc==SQLITE_OK && !bSkipped ) b->bCommitted = 1;
  return rc;
}

static void commitAllAppendJson(sqlite3_str *pStr, const char *zBranch,
                                const char *zHash){
  const char *z;
  if( sqlite3_str_length(pStr)>1 ) sqlite3_str_appendchar(pStr, 1, ',');
  sqlite3_str_appendchar(pStr, 1, '"');
  for(z=zBranch; *z; z++){
    if( *z=='"' || *z=='\\' ) sqlite3_str_appendchar(pStr, 1, '\\');
    sqlite3_str_appendchar(pStr, 1, *z);
  }
  sqlite3_str_appendf(pStr, "\":\"%s\"", zHash);
}

/* Commits every branch of this database the transaction wrote, or the
** session's branch when it wrote none, and publishes them together. The
** result maps each branch committed to its new commit hash. */
static void doltliteCommitAllFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  ChunkStore *cs = doltliteGetChunkStore(db);
  DoltliteCommitOptions opts;
  CommitAll all;
  DoltliteBranchExpectation *aExpected = 0;
  sqlite3_str *pStr = 0;
  const char *zSession = doltliteGetSessionBranch(db);
  char *zSessionHash = 0;
  int bSessionDirty;
  int nExpected = 0;
  int i, rc;

  memset(&all, 0, sizeof(all));
  if( commitCheckEntryPreconditions(context, db, cs)!=SQLITE_OK ) return;
  if( doltliteCommitParseOptions(context, argc, argv, &opts)!=SQLITE_OK ) return;
  if( opts.zBranch ){
    sqlite3_result_error(context,
        "--branch is not supported by dolt_commit_all", -1);
    return;
  }
  if( opts.zAuthor
   && doltliteCommitValidateAuthor(context, opts.zAuthor)!=SQLITE_OK ){
    return;
  }
  if( commitValidateDateAndMessage(context, &opts)!=SQLITE_OK ) return;

  all.a = sqlite3_malloc64(sizeof(CommitAllBranch)*(sqlite3_uint64)db->nDb);
  if( !all.a ){
    sqlite3_result_error_nomem(context);
    return;
  }
  for(i=2; i<db->nDb; i++){
    Btree *q = db->aDb[i].pBt;
    if( !doltliteBtreeSameStore(db->aDb[0].pBt, q)
     || !doltliteBtreeTxnWrote(q) ) continue;
    memset(&all.a[all.n], 0, sizeof(all.a[0]));
    all.a[all.n].zBranch = doltliteBtreeBranchName(q);
    all.a[all.n].pBt = q;
    all.n++;
  }
  qsort(all.a, all.n, sizeof(all.a[0]), commitAllCompare);

  bSessionDirty = !db->autoCommit && doltliteBtreeTxnWrote(db->aDb[0].pBt);
  for(i=0; i<all.n; i++){
    rc = commitAllPrepareBranch(context, &opts, &all.a[i]);
    if( rc!=SQLITE_OK ) goto commit_all_done;
  }
  if( bSessionDirty ){
    int bEmpty;
    if( commitAllSessionEmpty(context, &opts, &bEmpty)!=SQLITE_OK ){
      goto commit_all_done;
    }
    if( bEmpty ){
      char *zMsg = sqlite3_mprintf("nothing to commit on %s", zSession);
      sqlite3_result_error(context, zMsg ? zMsg : "nothing to commit", -1);
      sqlite3_free(zMsg);
      goto commit_all_done;
    }
  }

  if( bSessionDirty || all.n==0 ){
    ProllyHash savedStaged;
    int didStage = 0;
    doltliteCommitFuncImpl(context, argc, argv, &savedStaged, &didStage);
    commitRestoreStagedOnError(context, &savedStaged, didStage);
    if( context->isError ){
      const char *zErr = (const char*)sqlite3_value_text(context->pOut);
      if( zErr && strncmp(zErr, "nothing to commit", 17)==0 ){
        char *zMsg = sqlite3_mprintf("nothing to commit on %s", zSession);
        sqlite3_result_error(context, zMsg ? zMsg : zErr, -1);
        sqlite3_free(zMsg);
      }
      goto commit_all_done;
    }
    if( sqlite3_value_type(context->pOut)==SQLITE_TEXT ){
      zSessionHash = sqlite3_mprintf("%s",
          (const char*)sqlite3_value_text(context->pOut));
      if( !zSessionHash ){
        sqlite3_result_error_nomem(context);
        goto commit_all_done;
      }
    }
  }else if( !db->autoCommit || db->pSavepoint ){
    rc = doltlitePrepareJoinedCommit(db);
    if( rc!=SQLITE_OK && rc!=SQLITE_DONE ){
      sqlite3_result_error_code(context, rc);
      goto commit_all_done;
    }
  }

  aExpected = sqlite3_malloc64(sizeof(*aExpected)*(sqlite3_uint64)(all.n+1));
  if( !aExpected ){
    sqlite3_result_error_nomem(context);
    goto commit_all_done;
  }
  for(i=0; i<all.n; i++){
    if( !all.a[i].bCommitted ) continue;
    aExpected[nExpected].zBranch = all.a[i].zBranch;
    aExpected[nExpected].pTip = &all.a[i].state.head;
    nExpected++;
  }
  if( nExpected>0 ){
    rc = doltliteMutateRefsExpected(db, aExpected, nExpected,
                                    commitAllRefs, &all);
    if( rc!=SQLITE_OK ){
      if( rc==SQLITE_BUSY ){
        sqlite3_result_error(context, "cannot commit: database is busy or "
            "branch HEAD changed. Please retry your transaction.", -1);
      }
      sqlite3_result_error_code(context, rc);
      goto commit_all_done;
    }
    for(i=0; i<all.n; i++){
      if( all.a[i].bCommitted ){
        doltliteBtreeBranchCommitted(all.a[i].pBt, &all.a[i].commit);
      }
    }
  }

  pStr = sqlite3_str_new(db);
  sqlite3_str_appendchar(pStr, 1, '{');
  for(i=0; i<=all.n; i++){
    const char *zNext = i<all.n ? all.a[i].zBranch : 0;
    if( zSessionHash && (!zNext || strcmp(zSession, zNext)<0) ){
      commitAllAppendJson(pStr, zSession, zSessionHash);
      sqlite3_free(zSessionHash);
      zSessionHash = 0;
    }
    if( zNext && all.a[i].bCommitted ){
      char hex[PROLLY_HASH_SIZE*2+1];
      doltliteHashToHex(&all.a[i].commit, hex);
      commitAllAppendJson(pStr, zNext, hex);
    }
  }
  sqlite3_str_appendchar(pStr, 1, '}');
  rc = sqlite3_str_errcode(pStr);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(context, rc);
    sqlite3_str_reset(pStr);
  }else{
    sqlite3_result_text(context, sqlite3_str_value(pStr), -1, SQLITE_TRANSIENT);
  }
  doltliteHistoricalModulesReset(db);

commit_all_done:
  if( pStr ) sqlite3_free(sqlite3_str_finish(pStr));
  sqlite3_free(aExpected);
  sqlite3_free(zSessionHash);
  sqlite3_free(all.a);
}

/* dolt_migrate_commit(parents, name, email, unix_seconds, message): store a
** commit of the working catalog with exactly those parents, a comma-separated
** list that may be empty. No ref moves; the caller resets a branch to the
** returned hash. This is how a migration rebuilds history commit by commit. */
static void doltliteMigrateCommitFunc(
  sqlite3_context *context,
  int argc,
  sqlite3_value **argv
){
  sqlite3 *db = sqlite3_context_db_handle(context);
  const char *zParents = (const char*)sqlite3_value_text(argv[0]);
  const char *zName = (const char*)sqlite3_value_text(argv[1]);
  const char *zEmail = (const char*)sqlite3_value_text(argv[2]);
  i64 ts = sqlite3_value_int64(argv[3]);
  const char *zMessage = (const char*)sqlite3_value_text(argv[4]);
  ProllyHash aParent[DOLTLITE_MAX_PARENTS];
  ProllyHash catalog;
  ProllyHash commit;
  char zHex[PROLLY_HASH_SIZE*2+1];
  int nParent = 0;
  int rc = SQLITE_OK;
  (void)argc;
  if( doltliteCmdRejectInWriteStatement(context, "migrate_commit") ) return;
  if( doltliteCmdRejectDetached(context) ) return;
  if( doltliteCmdRejectReadOnly(context) ) return;
  memset(aParent, 0, sizeof(aParent));
  while( zParents && zParents[0] ){
    if( nParent>=DOLTLITE_MAX_PARENTS || strlen(zParents)<PROLLY_HASH_SIZE*2 ){
      doltliteVcResultError(context, db, "invalid parent list");
      return;
    }
    memcpy(zHex, zParents, PROLLY_HASH_SIZE*2);
    zHex[PROLLY_HASH_SIZE*2] = 0;
    if( doltliteHexToHash(zHex, &aParent[nParent])!=SQLITE_OK ){
      doltliteVcResultError(context, db, "invalid parent list");
      return;
    }
    nParent++;
    zParents += PROLLY_HASH_SIZE*2;
    if( zParents[0]==',' ) zParents++;
    else if( zParents[0] ){
      doltliteVcResultError(context, db, "invalid parent list");
      return;
    }
  }
  rc = doltliteFlushCatalogToHash(db, &catalog);
  if( rc==SQLITE_OK ){
    rc = doltliteCreateAndStoreCommitWithTime(db, &aParent[0], &catalog,
        zMessage ? zMessage : "", zName ? zName : "", zEmail ? zEmail : "",
        nParent>1 ? &aParent[1] : 0, nParent>1 ? nParent-1 : 0, 1, ts,
        &commit);
  }
  if( rc==SQLITE_OK ) rc = doltliteVcSealAutocommitSavepoint(db);
  if( rc!=SQLITE_OK ){
    (void)doltliteVcSealSavepointError(db);
    sqlite3_result_error_code(context, rc);
    return;
  }
  doltliteHashToHex(&commit, zHex);
  sqlite3_result_text(context, zHex, -1, SQLITE_TRANSIENT);
}

int doltliteCommitCmdRegister(sqlite3 *db){
  int rc = doltliteCreateCommandFunc(db, "dolt_commit", -1,
                                     doltliteCommitFunc);
  if( rc==SQLITE_OK ) rc = doltliteSignRegister(db);
  if( rc==SQLITE_OK ){
    rc = doltliteCreateCommandFunc(db, "dolt_migrate_commit", 5,
                                   doltliteMigrateCommitFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateCommandFunc(db, "dolt_commit_all", -1,
                                   doltliteCommitAllFunc);
  }
  return rc;
}

#endif
