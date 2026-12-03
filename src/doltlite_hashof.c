
#ifdef DOLTLITE_PROLLY

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"
#include "doltlite_commit.h"
#include "doltlite_internal.h"

#include <string.h>
#include <ctype.h>

char *doltliteCanonicalizeSchemaSql(const char *zSql, const char *zName);

static int hashofUnavailable(sqlite3_context *ctx){
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  if( doltliteGetChunkStore(db) ) return 0;
  sqlite3_result_error(ctx, doltliteVcUnavailableMessage(db), -1);
  return 1;
}

static int hashofResolveRef(
  sqlite3 *db,
  const char *zRef,
  ProllyHash *pCommit
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  const BranchRef *aBranch;
  const TagRef *aTag;
  const TrackingBranch *aTracking;
  const char *zName = 0;
  const char *zPrefix = 0;
  const char *zRemote = 0;
  char *zCanonical;
  int nBase = (int)strcspn(zRef, "~^");
  int nRef, i, rc;

  if( !cs ) return SQLITE_ERROR;
  if( nBase==4 && (strncmp(zRef, "HEAD", 4)==0 || strncmp(zRef, "head", 4)==0) ){
    zName = "HEAD";
  }else{
    int nCi = 0;
    rc = chunkStoreEnsureRefsFresh(cs);
    if( rc!=SQLITE_OK ) return rc;
    refsTableGetBranches(&cs->refs, &nRef, &aBranch);
    for(i=0; i<nRef; i++){
      const char *zHave = aBranch[i].zName;
      if( (int)strlen(zHave)!=nBase ) continue;
      if( strncmp(zHave, zRef, nBase)==0 ){
        zName = zHave;
        zPrefix = "refs/heads/";
        nCi = 1;
        break;
      }
      if( sqlite3_strnicmp(zHave, zRef, nBase)==0 ){
        if( nCi==0 ){
          zName = zHave;
          zPrefix = "refs/heads/";
        }
        nCi++;
      }
    }
    if( nCi>1 ) return SQLITE_NOTFOUND;
    if( !zName ){
      const char *zExactName = 0;
      const char *zExactPrefix = 0;
      const char *zExactRemote = 0;
      int nExact = 0;
      refsTableGetTracking(&cs->refs, &nRef, &aTracking);
      for(i=0; i<nRef; i++){
        int nRemote = (int)strlen(aTracking[i].zRemote);
        int nBranch = (int)strlen(aTracking[i].zBranch);
        if( nRemote+1+nBranch!=nBase || zRef[nRemote]!='/' ) continue;
        if( strncmp(aTracking[i].zRemote, zRef, nRemote)==0
         && strncmp(aTracking[i].zBranch, zRef+nRemote+1, nBranch)==0 ){
          if( nExact==0 ){
            zExactName = aTracking[i].zBranch;
            zExactRemote = aTracking[i].zRemote;
            zExactPrefix = "refs/remotes/";
          }
          nExact++;
        }else if( sqlite3_strnicmp(aTracking[i].zRemote, zRef, nRemote)==0
               && sqlite3_strnicmp(aTracking[i].zBranch, zRef+nRemote+1, nBranch)==0 ){
          if( nCi==0 ){
            zName = aTracking[i].zBranch;
            zRemote = aTracking[i].zRemote;
            zPrefix = "refs/remotes/";
          }
          nCi++;
        }
      }
      refsTableGetTags(&cs->refs, &nRef, &aTag);
      for(i=0; i<nRef; i++){
        const char *zHave = aTag[i].zName;
        if( (int)strlen(zHave)!=nBase ) continue;
        if( strncmp(zHave, zRef, nBase)==0 ){
          if( nExact==0 ){
            zExactName = zHave;
            zExactRemote = 0;
            zExactPrefix = "refs/tags/";
          }
          nExact++;
        }else if( sqlite3_strnicmp(zHave, zRef, nBase)==0 ){
          if( nCi==0 ){
            zName = zHave;
            zRemote = 0;
            zPrefix = "refs/tags/";
          }
          nCi++;
        }
      }
      if( nExact>1 ) return SQLITE_NOTFOUND;
      if( nExact==1 ){
        zName = zExactName;
        zRemote = zExactRemote;
        zPrefix = zExactPrefix;
      }else if( nCi>1 ){
        return SQLITE_NOTFOUND;
      }
    }
  }
  if( !zName || !zPrefix ){
    return doltliteResolveRef(db, zRef, pCommit);
  }
  zCanonical = sqlite3_mprintf("%s%s%s%s%s", zPrefix,
      zRemote ? zRemote : "", zRemote ? "/" : "", zName, zRef+nBase);
  if( !zCanonical ) return SQLITE_NOMEM;
  rc = doltliteResolveRef(db, zCanonical, pCommit);
  sqlite3_free(zCanonical);
  return rc;
}

/* Dolt ignores whitespace around a ref that has no ancestor suffix. */
static int hashofResolveTrimmed(
  sqlite3 *db,
  const char *zRef,
  ProllyHash *pCommit
){
  int n = (int)strlen(zRef);
  char *zTrim;
  int rc;
  if( (int)strcspn(zRef, "~^")!=n ) return hashofResolveRef(db, zRef, pCommit);
  while( n>0 && sqlite3Isspace(zRef[0]) ){ zRef++; n--; }
  while( n>0 && sqlite3Isspace(zRef[n-1]) ) n--;
  if( zRef[n]==0 ) return hashofResolveRef(db, zRef, pCommit);
  zTrim = sqlite3_mprintf("%.*s", n, zRef);
  if( !zTrim ) return SQLITE_NOMEM;
  rc = hashofResolveRef(db, zTrim, pCommit);
  sqlite3_free(zTrim);
  return rc;
}

static void doltliteHashofFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db;
  const char *zRef;
  ProllyHash commitHash;
  char hex[PROLLY_HASH_SIZE*2+1];
  int rc;

  if( argc!=1 ){
    sqlite3_result_error(ctx, "dolt_hashof() takes exactly one argument", -1);
    return;
  }
  /* NULL does not read the catalog, including when main is stock SQLite. */
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_result_null(ctx);
    return;
  }
  if( hashofUnavailable(ctx) ) return;
  rc = doltliteValueText(argv[0], &zRef);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  if( !zRef ){
    sqlite3_result_null(ctx);
    return;
  }
  if( doltliteValueHasNul(argv[0]) ){
    sqlite3_result_error(ctx, "dolt_hashof: invalid ref spec", -1);
    return;
  }
  db = sqlite3_context_db_handle(ctx);
  rc = doltliteRefreshAutocommitWorkingState(db);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  rc = hashofResolveTrimmed(db, zRef, &commitHash);
  if( rc==SQLITE_NOTFOUND ){
    sqlite3_result_error(ctx, "dolt_hashof: invalid ref spec", -1);
    return;
  }
  if( rc!=SQLITE_OK ){
    doltliteLookupResultError(ctx, rc, "dolt_hashof: invalid ancestor spec");
    return;
  }
  doltliteHashToHex(&commitHash, hex);
  sqlite3_result_text(ctx, hex, PROLLY_HASH_SIZE*2, SQLITE_TRANSIENT);
}

/* An index is part of the table it indexes: its root belongs in that table's
** hash, and the index gets a hash of its own so a rebuild can be compared
** without a constraint to walk it. Index catalog entries carry no name, so a
** name resolves through the schema row's root page. */
static int hashofIndexRootByName(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zIndex,
  ProllyHash *pRoot,
  ProllyHash *pSchemaHash,
  char **pzTable
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *cache = doltliteGetCache(db);
  SchemaEntry *aSchema = 0;
  struct TableEntry *aTables = 0;
  int nSchema = 0, nTables = 0;
  int rc, i;
  int found = 0;
  Pgno iRoot = 0;
  char *zSql = 0;
  char *zCanonicalIndex = 0;
  char *zTable = 0;

  if( pzTable ) *pzTable = 0;
  if( !cs || !cache ) return SQLITE_ERROR;
  rc = loadSchemaFromCatalog(db, cs, cache, pCatHash, &aSchema, &nSchema);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nSchema; i++){
    if( !aSchema[i].zName || !aSchema[i].zType ) continue;
    if( sqlite3_stricmp(aSchema[i].zType, "index")!=0 ) continue;
    if( sqlite3_stricmp(aSchema[i].zName, zIndex)!=0 ) continue;
    iRoot = aSchema[i].iRootpage;
    zSql = aSchema[i].zSql ? sqlite3_mprintf("%s", aSchema[i].zSql) : 0;
    zCanonicalIndex = sqlite3_mprintf("%s", aSchema[i].zName);
    zTable = aSchema[i].zTblName ? sqlite3_mprintf("%s", aSchema[i].zTblName) : 0;
    if( !zCanonicalIndex
     || (aSchema[i].zSql && !zSql)
     || (aSchema[i].zTblName && !zTable) ){
      sqlite3_free(zSql);
      sqlite3_free(zCanonicalIndex);
      sqlite3_free(zTable);
      freeSchemaEntries(aSchema, nSchema);
      return SQLITE_NOMEM;
    }
    found = 1;
    break;
  }
  freeSchemaEntries(aSchema, nSchema);
  if( !found ) return SQLITE_NOTFOUND;

  rc = doltliteLoadCatalog(db, pCatHash, &aTables, &nTables, 0);
  if( rc!=SQLITE_OK ){
    sqlite3_free(zSql);
    sqlite3_free(zCanonicalIndex);
    sqlite3_free(zTable);
    return rc;
  }
  memset(pRoot, 0, sizeof(*pRoot));
  memset(pSchemaHash, 0, sizeof(*pSchemaHash));
  found = 0;
  for(i=0; i<nTables; i++){
    if( aTables[i].iTable==iRoot ){
      memcpy(pRoot, &aTables[i].root, sizeof(ProllyHash));
      found = 1;
      break;
    }
  }
  doltliteFreeCatalog(aTables, nTables);
  if( !found ){
    sqlite3_free(zSql);
    sqlite3_free(zCanonicalIndex);
    sqlite3_free(zTable);
    return SQLITE_NOTFOUND;
  }
  if( zSql ){
    char *zCanon = doltliteCanonicalizeSchemaSql(zSql, zCanonicalIndex);
    sqlite3_free(zSql);
    if( !zCanon ){
      sqlite3_free(zCanonicalIndex);
      sqlite3_free(zTable);
      return SQLITE_NOMEM;
    }
    prollyHashCompute(zCanon, (int)strlen(zCanon), pSchemaHash);
    sqlite3_free(zCanon);
  }
  sqlite3_free(zCanonicalIndex);
  if( pzTable ){
    *pzTable = zTable;
  }else{
    sqlite3_free(zTable);
  }
  return SQLITE_OK;
}

static int hashofIndexInCatalog(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zIndex,
  char *pHex
){
  ProllyHash root, schemaHash, h;
  u8 aBuf[PROLLY_HASH_SIZE*2];
  int rc = hashofIndexRootByName(db, pCatHash, zIndex, &root, &schemaHash, 0);
  if( rc!=SQLITE_OK ) return rc;
  memcpy(aBuf, root.data, PROLLY_HASH_SIZE);
  memcpy(aBuf + PROLLY_HASH_SIZE, schemaHash.data, PROLLY_HASH_SIZE);
  prollyHashCompute(aBuf, sizeof(aBuf), &h);
  doltliteHashToHex(&h, pHex);
  return SQLITE_OK;
}

/* Fold every index of one table into a running hash, ordered by index name so
** the result does not depend on catalog order. */
static int hashofFoldTableIndexes(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTable,
  sqlite3_str *pStr
){
  ChunkStore *cs = doltliteGetChunkStore(db);
  ProllyCache *cache = doltliteGetCache(db);
  SchemaEntry *aSchema = 0;
  int nSchema = 0;
  char **azIndex = 0;
  int nIndex = 0;
  int rc, i, j;

  if( !cs || !cache ) return SQLITE_ERROR;
  rc = loadSchemaFromCatalog(db, cs, cache, pCatHash, &aSchema, &nSchema);
  if( rc!=SQLITE_OK ) return rc;
  for(i=0; i<nSchema; i++){
    char **azNew;
    if( !aSchema[i].zName || !aSchema[i].zType || !aSchema[i].zTblName ) continue;
    if( sqlite3_stricmp(aSchema[i].zType, "index")!=0 ) continue;
    if( sqlite3_stricmp(aSchema[i].zTblName, zTable)!=0 ) continue;
    azNew = sqlite3_realloc64(azIndex, (sqlite3_uint64)(nIndex+1) * sizeof(char*));
    if( !azNew ){
      freeSchemaEntries(aSchema, nSchema);
      for(j=0; j<nIndex; j++) sqlite3_free(azIndex[j]);
      sqlite3_free(azIndex);
      return SQLITE_NOMEM;
    }
    azIndex = azNew;
    azIndex[nIndex] = sqlite3_mprintf("%s", aSchema[i].zName);
    if( !azIndex[nIndex] ){
      freeSchemaEntries(aSchema, nSchema);
      for(j=0; j<nIndex; j++) sqlite3_free(azIndex[j]);
      sqlite3_free(azIndex);
      return SQLITE_NOMEM;
    }
    nIndex++;
  }
  freeSchemaEntries(aSchema, nSchema);

  for(i=1; i<nIndex; i++){
    char *zTmp = azIndex[i];
    for(j=i; j>0 && strcmp(azIndex[j-1], zTmp)>0; j--) azIndex[j] = azIndex[j-1];
    azIndex[j] = zTmp;
  }

  for(i=0; i<nIndex && rc==SQLITE_OK; i++){
    char zIdxHex[PROLLY_HASH_SIZE*2+1];
    rc = hashofIndexInCatalog(db, pCatHash, azIndex[i], zIdxHex);
    if( rc==SQLITE_NOTFOUND ){
      /* A schema row whose entry is gone contributes nothing. */
      rc = SQLITE_OK;
      continue;
    }
    if( rc!=SQLITE_OK ) break;
    sqlite3_str_appendf(pStr, "|%s=%s", azIndex[i], zIdxHex);
    if( sqlite3_str_errcode(pStr)!=SQLITE_OK ){
      rc = sqlite3_str_errcode(pStr);
      break;
    }
  }
  for(i=0; i<nIndex; i++) sqlite3_free(azIndex[i]);
  sqlite3_free(azIndex);
  return rc;
}

static int hashofTableInCatalog(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  const char *zTable,
  char *pHex
){
  ChunkStore *cs;
  ProllyCache *cache;
  SchemaEntry schemaEntry;
  int foundSchema = 0;
  ProllyHash tableRoot;
  ProllyHash schemaHash;
  ProllyHash tableHash;
  u8 aBuf[PROLLY_HASH_SIZE*2];
  int rc;

  rc = doltliteLoadTableRootByName(db, pCatHash, zTable, &tableRoot, 0,
                                   &schemaHash);
  if( rc!=SQLITE_OK ) return rc;

  cs = doltliteGetChunkStore(db);
  cache = doltliteGetCache(db);
  if( !cs || !cache ){
    return SQLITE_ERROR;
  }

  rc = loadSchemaEntryFromCatalog(db, cs, cache, pCatHash, zTable,
                                  &schemaEntry, &foundSchema);
  if( rc!=SQLITE_OK ) return rc;
  if( foundSchema ){
    char *zCanon = doltliteCanonicalizeSchemaSql(schemaEntry.zSql,
                                                 schemaEntry.zName);
    if( !zCanon ){
      clearSchemaEntry(&schemaEntry);
      return SQLITE_NOMEM;
    }
    prollyHashCompute(zCanon, (int)strlen(zCanon), &schemaHash);
    sqlite3_free(zCanon);
  }

  clearSchemaEntry(&schemaEntry);

  /* An index is part of the table's content, so its root belongs here. A table
  ** without indexes keeps the original root-and-schema hash, so recorded
  ** hashes stay valid where there is nothing new to fold in. Indexes fold in
  ** by name, as hex: a hash byte may be zero and would truncate a raw
  ** preimage. */
  {
    sqlite3_str *pStr = sqlite3_str_new(0);
    char *zFold;
    if( !pStr ) return SQLITE_NOMEM;
    rc = hashofFoldTableIndexes(db, pCatHash, zTable, pStr);
    zFold = sqlite3_str_finish(pStr);
    if( rc!=SQLITE_OK ){
      sqlite3_free(zFold);
      return rc;
    }
    memcpy(aBuf, tableRoot.data, PROLLY_HASH_SIZE);
    memcpy(aBuf + PROLLY_HASH_SIZE, schemaHash.data, PROLLY_HASH_SIZE);
    if( !zFold || !zFold[0] ){
      prollyHashCompute(aBuf, sizeof(aBuf), &tableHash);
    }else{
      char zRootHex[PROLLY_HASH_SIZE*2+1];
      char zSchemaHex[PROLLY_HASH_SIZE*2+1];
      char *zAll;
      doltliteHashToHex(&tableRoot, zRootHex);
      doltliteHashToHex(&schemaHash, zSchemaHex);
      zAll = sqlite3_mprintf("%s|%s%s", zRootHex, zSchemaHex, zFold);
      if( !zAll ){
        sqlite3_free(zFold);
        return SQLITE_NOMEM;
      }
      prollyHashCompute(zAll, (int)strlen(zAll), &tableHash);
      sqlite3_free(zAll);
    }
    sqlite3_free(zFold);
  }
  doltliteHashToHex(&tableHash, pHex);
  return SQLITE_OK;
}

static int ciStartsWith(const char *z, const char *zPrefix){
  while( *zPrefix ){
    if( sqlite3Tolower((unsigned char)*z) != sqlite3Tolower((unsigned char)*zPrefix) ){
      return 0;
    }
    z++;
    zPrefix++;
  }
  return 1;
}

static void appendQuotedIdent(sqlite3_str *pStr, const char *zName){
  const char *z = zName ? zName : "";
  sqlite3_str_appendchar(pStr, 1, '"');
  while( *z ){
    if( *z=='"' ){
      sqlite3_str_appendall(pStr, "\"\"");
    }else{
      sqlite3_str_appendchar(pStr, 1, *z);
    }
    z++;
  }
  sqlite3_str_appendchar(pStr, 1, '"');
}

static int isSimpleSqlIdent(const char *zName){
  int i;
  unsigned char c;
  if( !zName || !zName[0] ) return 0;
  c = (unsigned char)zName[0];
  if( !(sqlite3Isalpha(c) || c=='_') ) return 0;
  for(i=1; zName[i]; i++){
    c = (unsigned char)zName[i];
    if( !(sqlite3Isalnum(c) || c=='_') ) return 0;
  }
  /* Bare reserved word (table "ON") would not re-parse. */
  if( sqlite3KeywordCode((const unsigned char*)zName, i)!=TK_ID ) return 0;
  return 1;
}

static void appendCanonicalIdent(sqlite3_str *pStr, const char *zName){
  if( isSimpleSqlIdent(zName) ){
    sqlite3_str_appendall(pStr, zName);
  }else{
    appendQuotedIdent(pStr, zName);
  }
}

static const char *skipSchemaIdent(const char *z){
  if( !z ) return z;
  if( *z=='"' || *z=='`' || *z=='\'' ){
    char q = *z++;
    while( *z ){
      if( *z==q ){
        if( z[1]==q ){
          z += 2;
          continue;
        }
        z++;
        break;
      }
      z++;
    }
    return z;
  }
  if( *z=='[' ){
    z++;
    while( *z ){
      if( *z==']' ){
        z++;
        break;
      }
      z++;
    }
    return z;
  }
  while( *z && !isspace((unsigned char)*z) && *z!='(' ) z++;
  return z;
}

char *doltliteCanonicalizeSchemaSql(const char *zSql, const char *zName){
  sqlite3_str *pStr;
  const char *z = zSql;
  int inSingle = 0;
  int inDouble = 0;
  int inBacktick = 0;
  int inBracket = 0;
  int pendingSpace = 0;
  int rc;

  if( !zSql ) return sqlite3_mprintf("");
  pStr = sqlite3_str_new(0);
  if( !pStr ) return 0;

  if( zName && ciStartsWith(z, "CREATE TABLE") ){
    sqlite3_str_appendall(pStr, "CREATE TABLE ");
    appendCanonicalIdent(pStr, zName);
    z += 12;
    while( *z && isspace((unsigned char)*z) ) z++;
    z = skipSchemaIdent(z);
  }else if( zName && ciStartsWith(z, "CREATE UNIQUE INDEX") ){
    sqlite3_str_appendall(pStr, "CREATE UNIQUE INDEX ");
    appendCanonicalIdent(pStr, zName);
    z += 19;
    while( *z && isspace((unsigned char)*z) ) z++;
    z = skipSchemaIdent(z);
  }else if( zName && ciStartsWith(z, "CREATE INDEX") ){
    sqlite3_str_appendall(pStr, "CREATE INDEX ");
    appendCanonicalIdent(pStr, zName);
    z += 12;
    while( *z && isspace((unsigned char)*z) ) z++;
    z = skipSchemaIdent(z);
  }

  for(; *z; z++){
    unsigned char c = (unsigned char)*z;
    if( inSingle ){
      sqlite3_str_appendchar(pStr, 1, (char)c);
      if( c=='\'' ){
        if( z[1]=='\'' ){
          sqlite3_str_appendchar(pStr, 1, '\'');
          z++;
        }else{
          inSingle = 0;
        }
      }
      continue;
    }
    if( inDouble ){
      sqlite3_str_appendchar(pStr, 1, (char)c);
      if( c=='"' ){
        if( z[1]=='"' ){
          sqlite3_str_appendchar(pStr, 1, '"');
          z++;
        }else{
          inDouble = 0;
        }
      }
      continue;
    }
    if( inBacktick ){
      sqlite3_str_appendchar(pStr, 1, (char)c);
      if( c=='`' ){
        if( z[1]=='`' ){
          sqlite3_str_appendchar(pStr, 1, '`');
          z++;
        }else{
          inBacktick = 0;
        }
      }
      continue;
    }
    if( inBracket ){
      sqlite3_str_appendchar(pStr, 1, (char)c);
      if( c==']' ) inBracket = 0;
      continue;
    }
    if( c=='\'' ){
      if( pendingSpace && sqlite3_str_length(pStr)>0 ){
        sqlite3_str_appendchar(pStr, 1, ' ');
      }
      pendingSpace = 0;
      inSingle = 1;
      sqlite3_str_appendchar(pStr, 1, '\'');
      continue;
    }
    if( c=='"' ){
      if( pendingSpace && sqlite3_str_length(pStr)>0 ){
        sqlite3_str_appendchar(pStr, 1, ' ');
      }
      pendingSpace = 0;
      inDouble = 1;
      sqlite3_str_appendchar(pStr, 1, '"');
      continue;
    }
    if( c=='`' ){
      if( pendingSpace && sqlite3_str_length(pStr)>0 ){
        sqlite3_str_appendchar(pStr, 1, ' ');
      }
      pendingSpace = 0;
      inBacktick = 1;
      sqlite3_str_appendchar(pStr, 1, '`');
      continue;
    }
    if( c=='[' ){
      if( pendingSpace && sqlite3_str_length(pStr)>0 ){
        sqlite3_str_appendchar(pStr, 1, ' ');
      }
      pendingSpace = 0;
      inBracket = 1;
      sqlite3_str_appendchar(pStr, 1, '[');
      continue;
    }
    if( isspace(c) ){
      pendingSpace = 1;
      continue;
    }
    /* Drop comments; folding a "--" newline into a space swallows the rest
    ** on re-parse. */
    if( c=='-' && z[1]=='-' ){
      z += 2;
      while( *z && *z!='\n' ) z++;
      if( !*z ) break;
      pendingSpace = 1;
      continue;
    }
    if( c=='/' && z[1]=='*' ){
      z += 2;
      while( *z && !(*z=='*' && z[1]=='/') ) z++;
      if( !*z ) break;
      z++;
      pendingSpace = 1;
      continue;
    }
    if( c=='(' || c==')' || c==',' ){
      pendingSpace = 0;
      sqlite3_str_appendchar(pStr, 1, (char)c);
      continue;
    }
    if( pendingSpace && sqlite3_str_length(pStr)>0 ){
      sqlite3_str_appendchar(pStr, 1, ' ');
    }
    pendingSpace = 0;
    sqlite3_str_appendchar(pStr, 1, (char)c);
  }

  rc = sqlite3_str_errcode(pStr);
  if( rc!=SQLITE_OK ){
    sqlite3_free(sqlite3_str_finish(pStr));
    return 0;
  }
  return sqlite3_str_finish(pStr);
}

static int schemaEntryCmp(const void *a, const void *b){
  const SchemaEntry *ea = (const SchemaEntry*)a;
  const SchemaEntry *eb = (const SchemaEntry*)b;
  int c;
  const char *za = ea->zType ? ea->zType : "";
  const char *zb = eb->zType ? eb->zType : "";
  c = strcmp(za, zb);
  if( c ) return c;
  za = ea->zName ? ea->zName : "";
  zb = eb->zName ? eb->zName : "";
  c = strcmp(za, zb);
  if( c ) return c;
  za = ea->zTblName ? ea->zTblName : "";
  zb = eb->zTblName ? eb->zTblName : "";
  return strcmp(za, zb);
}

static int tableEntryLogicalCmp(const void *a, const void *b){
  const struct TableEntry *ea = (const struct TableEntry *)a;
  const struct TableEntry *eb = (const struct TableEntry *)b;
  const char *za = ea->zName ? ea->zName : "";
  const char *zb = eb->zName ? eb->zName : "";
  int c;
  if( ea->iTable==1 && eb->iTable!=1 ) return -1;
  if( ea->iTable!=1 && eb->iTable==1 ) return 1;
  c = (int)ea->flags - (int)eb->flags;
  if( c ) return c;
  c = strcmp(za, zb);
  if( c ) return c;
  c = memcmp(ea->root.data, eb->root.data, PROLLY_HASH_SIZE);
  if( c ) return c;
  c = memcmp(ea->schemaHash.data, eb->schemaHash.data, PROLLY_HASH_SIZE);
  if( c ) return c;
  if( ea->iTable < eb->iTable ) return -1;
  if( ea->iTable > eb->iTable ) return 1;
  return 0;
}

static int canonicalizeCatalogForDbHash(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  struct TableEntry *aTables,
  int nTables
){
  ChunkStore *cs;
  ProllyCache *cache;
  SchemaEntry *aSchema = 0;
  SchemaEntry *aSorted = 0;
  int nSchema = 0;
  int i;
  sqlite3_str *pStr = 0;
  char *zCanon = 0;
  int rc;

  cs = doltliteGetChunkStore(db);
  cache = doltliteGetCache(db);
  if( !cs || !cache ) return SQLITE_ERROR;

  rc = loadSchemaFromCatalog(db, cs, cache, pCatHash, &aSchema, &nSchema);
  if( rc!=SQLITE_OK ) return rc;

  for(i=0; i<nSchema; i++){
    if( aSchema[i].zType && strcmp(aSchema[i].zType, "table")==0 && aSchema[i].zName ){
      struct TableEntry *pTE = doltliteFindTableByName(aTables, nTables, aSchema[i].zName);
      if( pTE ){
        ProllyHash h;
        zCanon = doltliteCanonicalizeSchemaSql(aSchema[i].zSql, aSchema[i].zName);
        if( !zCanon ){
          freeSchemaEntries(aSchema, nSchema);
          return SQLITE_NOMEM;
        }
        prollyHashCompute(zCanon, (int)strlen(zCanon), &h);
        sqlite3_free(zCanon);
        zCanon = 0;
        memcpy(&pTE->schemaHash, &h, sizeof(h));
      }
    }
  }

  if( nSchema>0 ){
    aSorted = sqlite3_malloc64((sqlite3_uint64)nSchema * sizeof(SchemaEntry));
    if( !aSorted ){
      freeSchemaEntries(aSchema, nSchema);
      return SQLITE_NOMEM;
    }
    memcpy(aSorted, aSchema, (sqlite3_uint64)nSchema * sizeof(SchemaEntry));
    qsort(aSorted, nSchema, sizeof(SchemaEntry), schemaEntryCmp);
  }

  pStr = sqlite3_str_new(0);
  if( !pStr ){
    sqlite3_free(aSorted);
    freeSchemaEntries(aSchema, nSchema);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nSchema; i++){
    const char *zType = aSorted[i].zType ? aSorted[i].zType : "";
    const char *zName = aSorted[i].zName ? aSorted[i].zName : "";
    const char *zTbl = aSorted[i].zTblName ? aSorted[i].zTblName : "";
    zCanon = doltliteCanonicalizeSchemaSql(aSorted[i].zSql, aSorted[i].zName);
    if( !zCanon ){
      sqlite3_free(sqlite3_str_finish(pStr));
      sqlite3_free(aSorted);
      freeSchemaEntries(aSchema, nSchema);
      return SQLITE_NOMEM;
    }
    sqlite3_str_appendf(pStr, "%s|%s|%s|%s\n", zType, zName, zTbl, zCanon);
    sqlite3_free(zCanon);
    zCanon = 0;
    if( sqlite3_str_errcode(pStr)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      sqlite3_free(aSorted);
      freeSchemaEntries(aSchema, nSchema);
      return SQLITE_NOMEM;
    }
  }
  zCanon = sqlite3_str_finish(pStr);
  pStr = 0;
  if( !zCanon && nSchema>0 ){
    sqlite3_free(aSorted);
    freeSchemaEntries(aSchema, nSchema);
    return SQLITE_NOMEM;
  }

  for(i=0; i<nTables; i++){
    if( aTables[i].iTable==1 ){
      ProllyHash h;
      prollyHashCompute(zCanon ? zCanon : "", zCanon ? (int)strlen(zCanon) : 0, &h);
      memcpy(&aTables[i].root, &h, sizeof(h));
      memcpy(&aTables[i].schemaHash, &h, sizeof(h));
      break;
    }
  }

  sqlite3_free(zCanon);
  sqlite3_free(aSorted);
  freeSchemaEntries(aSchema, nSchema);
  return SQLITE_OK;
}

static int canonicalizeTableNumbersForDbHash(
  struct TableEntry *aTables,
  int nTables
){
  struct TableEntry *aSorted = 0;
  Pgno *aOldIds = 0;
  int i;
  Pgno iNext = 2;

  if( nTables<=0 ) return SQLITE_OK;
  aSorted = sqlite3_malloc64((sqlite3_uint64)nTables * sizeof(struct TableEntry));
  aOldIds = sqlite3_malloc64((sqlite3_uint64)nTables * sizeof(Pgno));
  if( !aSorted || !aOldIds ){
    sqlite3_free(aSorted);
    sqlite3_free(aOldIds);
    return SQLITE_NOMEM;
  }
  memcpy(aSorted, aTables, (sqlite3_uint64)nTables * sizeof(struct TableEntry));
  qsort(aSorted, nTables, sizeof(struct TableEntry), tableEntryLogicalCmp);

  for(i=0; i<nTables; i++){
    aOldIds[i] = aSorted[i].iTable;
    if( aSorted[i].iTable==1 ) continue;
    aSorted[i].iTable = iNext++;
  }
  for(i=0; i<nTables; i++){
    int j;
    for(j=0; j<nTables; j++){
      if( aTables[i].iTable==aOldIds[j] ){
        aTables[i].iTable = aSorted[j].iTable;
        break;
      }
    }
  }
  sqlite3_free(aOldIds);
  sqlite3_free(aSorted);
  return SQLITE_OK;
}

static int hashofDbInCatalog(
  sqlite3 *db,
  const ProllyHash *pCatHash,
  char *pHex
){
  struct TableEntry *aTables = 0;
  int nTables = 0;
  struct TableEntry *aSorted = 0;
  sqlite3_str *pStr = 0;
  ProllyHash h;
  int rc;
  int i;

  rc = doltliteLoadCatalog(db, pCatHash, &aTables, &nTables, 0);
  if( rc!=SQLITE_OK ) return rc;
  rc = canonicalizeCatalogForDbHash(db, pCatHash, aTables, nTables);
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(aTables, nTables);
    return rc;
  }
  rc = canonicalizeTableNumbersForDbHash(aTables, nTables);
  if( rc!=SQLITE_OK ){
    doltliteFreeCatalog(aTables, nTables);
    return rc;
  }
  if( nTables>0 ){
    aSorted = sqlite3_malloc64((sqlite3_uint64)nTables * sizeof(struct TableEntry));
    if( !aSorted ){
      doltliteFreeCatalog(aTables, nTables);
      return SQLITE_NOMEM;
    }
    memcpy(aSorted, aTables, (sqlite3_uint64)nTables * sizeof(struct TableEntry));
    qsort(aSorted, nTables, sizeof(struct TableEntry), tableEntryLogicalCmp);
  }
  pStr = sqlite3_str_new(0);
  if( !pStr ){
    sqlite3_free(aSorted);
    doltliteFreeCatalog(aTables, nTables);
    return SQLITE_NOMEM;
  }
  for(i=0; i<nTables; i++){
    char zRoot[PROLLY_HASH_SIZE*2+1];
    char zSchema[PROLLY_HASH_SIZE*2+1];
    doltliteHashToHex(&aSorted[i].root, zRoot);
    doltliteHashToHex(&aSorted[i].schemaHash, zSchema);
    sqlite3_str_appendf(pStr, "%u|%u|%s|%s|%s\n",
        (unsigned)aSorted[i].iTable,
        (unsigned)aSorted[i].flags,
        zRoot,
        zSchema,
        aSorted[i].zName ? aSorted[i].zName : "");
    if( sqlite3_str_errcode(pStr)!=SQLITE_OK ){
      sqlite3_free(sqlite3_str_finish(pStr));
      sqlite3_free(aSorted);
      doltliteFreeCatalog(aTables, nTables);
      return SQLITE_NOMEM;
    }
  }
  {
    char *zCanon = sqlite3_str_finish(pStr);
    if( !zCanon && nTables>0 ){
      sqlite3_free(aSorted);
      doltliteFreeCatalog(aTables, nTables);
      return SQLITE_NOMEM;
    }
    prollyHashCompute(zCanon ? zCanon : "", zCanon ? (int)strlen(zCanon) : 0, &h);
    sqlite3_free(zCanon);
  }
  sqlite3_free(aSorted);
  doltliteFreeCatalog(aTables, nTables);
  doltliteHashToHex(&h, pHex);
  return SQLITE_OK;
}

/* Resolve ref-spec to catalog hash. NULL/failure sets the SQL result and
** returns 1. */
static int hashofResolveRefCatalog(
  sqlite3_context *ctx,
  sqlite3 *db,
  sqlite3_value *pRefArg,
  const char *zFn,
  ProllyHash *pCatHash
){
  const char *zRef;
  ProllyHash commitHash;
  char zErr[64];
  int rc;

  rc = doltliteValueText(pRefArg, &zRef);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return 1;
  }
  if( !zRef ){
    sqlite3_result_null(ctx);
    return 1;
  }
  if( doltliteValueHasNul(pRefArg) ){
    sqlite3_result_error(ctx,
        "dolt_hashof_db: invalid argument: contains a NUL byte", -1);
    return 1;
  }
  if( hashofUnavailable(ctx) ) return 1;
  rc = doltliteRefreshAutocommitWorkingState(db);
  if( rc!=SQLITE_OK ){
    sqlite3_result_error_code(ctx, rc);
    return 1;
  }
  if( zRef[0]==0 || doltliteRefIsWorking(zRef) || doltliteRefIsStaged(zRef) ){
    rc = doltliteResolveCatalogHashForRef(db, zRef[0] ? zRef : "WORKING",
                                          pCatHash);
    if( rc!=SQLITE_OK ){
      sqlite3_snprintf(sizeof(zErr), zErr, "%s: invalid ref spec", zFn);
      doltliteLookupResultError(ctx, rc, zErr);
      return 1;
    }
    return 0;
  }
  rc = doltliteResolveRef(db, zRef, &commitHash);
  if( rc==SQLITE_NOTFOUND ){
    sqlite3_snprintf(sizeof(zErr), zErr, "%s: invalid ref spec", zFn);
    sqlite3_result_error(ctx, zErr, -1);
    return 1;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_snprintf(sizeof(zErr), zErr, "%s: invalid ancestor spec", zFn);
    doltliteLookupResultError(ctx, rc, zErr);
    return 1;
  }
  rc = doltliteCommitCatalogHash(db, &commitHash, pCatHash);
  if( rc!=SQLITE_OK ){
    sqlite3_snprintf(sizeof(zErr), zErr, "%s: commit load failed", zFn);
    doltliteVcResultErrorCode(ctx, db, zErr, rc);
    return 1;
  }
  return 0;
}

typedef int (*HashofInCatalogFn)(
  sqlite3 *db, const ProllyHash *pCatHash, const char *zName, char *pHex
);

static void hashofNamedObjectFunc(
  sqlite3_context *ctx,
  int argc,
  sqlite3_value **argv,
  const char *zFn,
  const char *zKind,
  HashofInCatalogFn xLookup
){
  sqlite3 *db;
  const char *zName;
  ProllyHash catHash;
  char hex[PROLLY_HASH_SIZE*2+1];
  char zErr[80];
  int rc;

  if( argc!=1 && argc!=2 ){
    sqlite3_snprintf(sizeof(zErr), zErr, "%s() takes 1 or 2 arguments", zFn);
    sqlite3_result_error(ctx, zErr, -1);
    return;
  }
  if( sqlite3_value_type(argv[0])==SQLITE_NULL ){
    sqlite3_result_null(ctx);
    return;
  }
  zName = (const char*)sqlite3_value_text(argv[0]);
  if( !zName ){
    sqlite3_result_error_nomem(ctx);
    return;
  }
  if( !*zName || doltliteValueHasNul(argv[0]) ){
    sqlite3_snprintf(sizeof(zErr), zErr, "%s: %s not found", zFn, zKind);
    sqlite3_result_error(ctx, zErr, -1);
    return;
  }
  db = sqlite3_context_db_handle(ctx);

  if( argc==1 ){
    if( hashofUnavailable(ctx) ) return;
    rc = doltliteRefreshAutocommitWorkingState(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    rc = doltliteFlushCatalogToHash(db, &catHash);
    if( rc!=SQLITE_OK ){
      sqlite3_snprintf(sizeof(zErr), zErr, "%s: catalog flush failed", zFn);
      doltliteLookupResultError(ctx, rc, zErr);
      return;
    }
  }else{
    if( hashofResolveRefCatalog(ctx, db, argv[1], zFn, &catHash) ) return;
  }

  rc = xLookup(db, &catHash, zName, hex);
  if( rc==SQLITE_NOTFOUND ){
    sqlite3_snprintf(sizeof(zErr), zErr, "%s: %s not found", zFn, zKind);
    sqlite3_result_error(ctx, zErr, -1);
    return;
  }
  if( rc!=SQLITE_OK ){
    sqlite3_snprintf(sizeof(zErr), zErr, "%s: %s not found in catalog", zFn, zKind);
    doltliteLookupResultError(ctx, rc, zErr);
    return;
  }
  sqlite3_result_text(ctx, hex, PROLLY_HASH_SIZE*2, SQLITE_TRANSIENT);
}

static void doltliteHashofTableFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  hashofNamedObjectFunc(ctx, argc, argv, "dolt_hashof_table", "table",
                        hashofTableInCatalog);
}

static void doltliteHashofDbFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db;
  ProllyHash catHash;
  char hex[PROLLY_HASH_SIZE*2+1];
  int rc;

  if( argc!=0 && argc!=1 ){
    sqlite3_result_error(ctx, "dolt_hashof_db() takes 0 or 1 argument", -1);
    return;
  }
  db = sqlite3_context_db_handle(ctx);

  if( argc==0 ){
    if( hashofUnavailable(ctx) ) return;
    rc = doltliteRefreshAutocommitWorkingState(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    rc = doltliteFlushCatalogToHash(db, &catHash);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(ctx, sqlite3_context_db_handle(ctx),
          "dolt_hashof_db: catalog flush failed", rc);
      return;
    }
  }else{
    if( hashofResolveRefCatalog(ctx, db, argv[0], "dolt_hashof_db", &catHash) ) return;
  }

  rc = hashofDbInCatalog(db, &catHash, hex);
  if( rc!=SQLITE_OK ){
    doltliteVcResultErrorCode(ctx, sqlite3_context_db_handle(ctx),
        "dolt_hashof_db: catalog hash failed", rc);
    return;
  }
  sqlite3_result_text(ctx, hex, PROLLY_HASH_SIZE*2, SQLITE_TRANSIENT);
}

static void doltliteHashofIndexFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  hashofNamedObjectFunc(ctx, argc, argv, "dolt_hashof_index", "index",
                        hashofIndexInCatalog);
}

static void doltliteHashofCatalogFunc(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  sqlite3 *db;
  ProllyHash catHash;
  char hex[PROLLY_HASH_SIZE*2+1];
  int rc;

  if( argc!=0 && argc!=1 ){
    sqlite3_result_error(ctx, "dolt_hashof_catalog() takes 0 or 1 argument", -1);
    return;
  }
  db = sqlite3_context_db_handle(ctx);

  if( argc==0 ){
    if( hashofUnavailable(ctx) ) return;
    rc = doltliteRefreshAutocommitWorkingState(db);
    if( rc!=SQLITE_OK ){
      sqlite3_result_error_code(ctx, rc);
      return;
    }
    rc = doltliteResolveCatalogHashForRef(db, "WORKING", &catHash);
    if( rc!=SQLITE_OK ){
      doltliteVcResultErrorCode(ctx, sqlite3_context_db_handle(ctx),
          "dolt_hashof_catalog: working catalog read failed", rc);
      return;
    }
  }else{
    if( hashofResolveRefCatalog(ctx, db, argv[0], "dolt_hashof_catalog", &catHash) ) return;
  }

  doltliteHashToHex(&catHash, hex);
  sqlite3_result_text(ctx, hex, PROLLY_HASH_SIZE*2, SQLITE_TRANSIENT);
}

int doltliteHashofRegister(sqlite3 *db){
  int rc;
  rc = doltliteCreateShieldedFunc(db, "dolt_hashof", 1, SQLITE_UTF8,
                                  doltliteHashofFunc);
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_table", 1, SQLITE_UTF8,
                                 doltliteHashofTableFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_table", 2, SQLITE_UTF8,
                                 doltliteHashofTableFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_db", 0, SQLITE_UTF8,
                                 doltliteHashofDbFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_db", 1, SQLITE_UTF8,
                                 doltliteHashofDbFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_catalog", 0, SQLITE_UTF8,
                                 doltliteHashofCatalogFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_catalog", 1, SQLITE_UTF8,
                                 doltliteHashofCatalogFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_index", 1, SQLITE_UTF8,
                                 doltliteHashofIndexFunc);
  }
  if( rc==SQLITE_OK ){
    rc = doltliteCreateShieldedFunc(db, "dolt_hashof_index", 2, SQLITE_UTF8,
                                 doltliteHashofIndexFunc);
  }
  return rc;
}

#endif
