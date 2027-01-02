/*
** 2003 April 6
**
** The author disclaims copyright to this source code.  In place of
** a legal notice, here is a blessing:
**
**    May you do good and not evil.
**    May you find forgiveness for yourself and forgive others.
**    May you share freely, never taking more than you give.
**
*************************************************************************
** This file contains code used to implement the VACUUM command.
**
** Most of the code in this file may be omitted by defining the
** SQLITE_OMIT_VACUUM macro.
*/
#include "sqliteInt.h"
#include "vdbeInt.h"

#if !defined(SQLITE_OMIT_VACUUM) && !defined(SQLITE_OMIT_ATTACH)

/*
** Execute zSql on database db.
**
** If zSql returns rows, then each row will have exactly one
** column.  (This will only happen if zSql begins with "SELECT".)
** Take each row of result and call execSql() again recursively.
**
** The execSqlF() routine does the same thing, except it accepts
** a format string as its third argument
*/
static int execSql(sqlite3 *db, char **pzErrMsg, const char *zSql){
  sqlite3_stmt *pStmt;
  int rc;
  int bSelect;            /* True if zSql is a SELECT statement */

  /* printf("SQL: [%s]\n", zSql); fflush(stdout); */
  rc = sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0);
  if( rc!=SQLITE_OK ) return rc;
  bSelect = sqlite3_strnicmp(zSql,"SELECT",6)==0;
  while( SQLITE_ROW==(rc = sqlite3_step(pStmt)) ){
    const char *zSubSql = (const char*)sqlite3_column_text(pStmt,0);
    /* The secondary SQL must be one of CREATE TABLE, CREATE INDEX,
    ** or INSERT.  Historically there have been attacks that first
    ** corrupt the sqlite_schema.sql field with other kinds of statements
    ** then run VACUUM to get those statements to execute at inappropriate
    ** times.  Only rows from a SELECT are run, so that rows returned by
    ** a corrupt INSERT...RETURNING cannot cause unbounded recursion.
    ** SQLite always writes the schema text of tables and indexes with
    ** exactly these prefixes, so anything else, such as a CREATE TRIGGER
    ** or a CREATE VIRTUAL TABLE, comes from a corrupt schema. */
    if( bSelect
     && zSubSql
     && (strncmp(zSubSql,"CREATE TABLE ",13)==0
         || strncmp(zSubSql,"CREATE INDEX ",13)==0
         || strncmp(zSubSql,"CREATE UNIQUE INDEX ",20)==0
         || strncmp(zSubSql,"INSERT INTO ",12)==0
         || sqlite3FaultSim(601))
    ){
      rc = execSql(db, pzErrMsg, zSubSql);
      if( rc!=SQLITE_OK ) break;
    }
  }
  assert( rc!=SQLITE_ROW );
  if( rc==SQLITE_DONE ) rc = SQLITE_OK;
  if( rc ){
    sqlite3SetString(pzErrMsg, db, sqlite3_errmsg(db));
  }
  (void)sqlite3_finalize(pStmt);
  return rc;
}
static int execSqlF(sqlite3 *db, char **pzErrMsg, const char *zSql, ...){
  char *z;
  va_list ap;
  int rc;
  va_start(ap, zSql);
  z = sqlite3VMPrintf(db, zSql, ap);
  va_end(ap);
  if( z==0 ) return SQLITE_NOMEM;
  rc = execSql(db, pzErrMsg, z);
  sqlite3DbFree(db, z);
  return rc;
}

#ifdef DOLTLITE_PROLLY
/* Stock VACUUM re-executes every table and index CREATE while rebuilding,
** so catalog text damaged under writable_schema fails the statement. GC
** copies chunks and never parses; replay the same rows into a scratch
** in-memory attach so the damage raises stock's error instead of
** surviving. Views, triggers, and virtual tables are copied verbatim by
** stock too, so they are not replayed here either. */
static int doltliteVacuumReplaySchema(sqlite3 *db, int iDb, char **pzErrMsg){
  int rc;
  u64 saved_flags = db->flags;
  u32 saved_mDbFlags = db->mDbFlags;
  u32 saved_openFlags = db->openFlags;
  u8 saved_mTrace = db->mTrace;  /* replayed statements stay out of traces */
  int nDb = db->nDb;
  const char *zDbMain = db->aDb[iDb].zDbSName;
  u64 iRandom;
  char zScratch[42];

  sqlite3_randomness(sizeof(iRandom), &iRandom);
  sqlite3_snprintf(sizeof(zScratch), zScratch, "vacuum_%016llx", iRandom);

  db->flags |= SQLITE_WriteSchema | SQLITE_IgnoreChecks | SQLITE_Comments
             | SQLITE_AttachCreate | SQLITE_AttachWrite;
  db->flags &= ~(u64)(SQLITE_ForeignKeys | SQLITE_Defensive
                      | SQLITE_CountRows);
  db->mDbFlags |= DBFLAG_PreferBuiltin | DBFLAG_Vacuum;
  db->mTrace = 0;

  /* A read-only connection may VACUUM INTO; the scratch attach must not
  ** inherit its read-only open flags. */
  db->openFlags &= ~(u32)SQLITE_OPEN_READONLY;
  db->openFlags |= SQLITE_OPEN_CREATE|SQLITE_OPEN_READWRITE;
  rc = execSqlF(db, pzErrMsg, "ATTACH ':memory:' AS %s", zScratch);
  db->openFlags = saved_openFlags;
  if( rc==SQLITE_OK ){
    assert( db->nDb-1==nDb );
    db->init.iDb = nDb; /* force replayed CREATE statements into the scratch */
    rc = execSqlF(db, pzErrMsg,
        "SELECT sql FROM \"%w\".sqlite_schema"
        " WHERE type='table'AND name<>'sqlite_sequence'"
        " AND coalesce(rootpage,1)>0",
        zDbMain);
    if( rc==SQLITE_OK ){
      rc = execSqlF(db, pzErrMsg,
          "SELECT sql FROM \"%w\".sqlite_schema WHERE type='index'",
          zDbMain);
    }
    db->init.iDb = 0;
    /* The scratch btree holds a write transaction that cannot autocommit
    ** while the VACUUM vdbe is active, so DETACH would refuse it. Close it
    ** the way stock's end_of_vacuum drops its temp attach. */
    {
      Db *pScratch = &db->aDb[nDb];
      sqlite3BtreeClose(pScratch->pBt);
      pScratch->pBt = 0;
      pScratch->pSchema = 0;
      sqlite3ResetAllSchemasOfConnection(db);
    }
  }
  db->flags = saved_flags;
  db->mDbFlags = saved_mDbFlags;
  db->mTrace = saved_mTrace;
  return rc;
}
#endif

/*
** The VACUUM command is used to clean up the database,
** collapse free space, etc.  It is modelled after the VACUUM command
** in PostgreSQL.  The VACUUM command works as follows:
**
**   (1)  Create a new transient database file
**   (2)  Copy all content from the database being vacuumed into
**        the new transient database file
**   (3)  Copy content from the transient database back into the
**        original database.
**
** The transient database requires temporary disk space approximately
** equal to the size of the original database.  The copy operation of
** step (3) requires additional temporary disk space approximately equal
** to the size of the original database for the rollback journal.
** Hence, temporary disk space that is approximately 2x the size of the
** original database is required.  Every page of the database is written
** approximately 3 times:  Once for step (2) and twice for step (3).
** Two writes per page are required in step (3) because the original
** database content must be written into the rollback journal prior to
** overwriting the database with the vacuumed content.
**
** Only 1x temporary space and only 1x writes would be required if
** the copy of step (3) were replaced by deleting the original database
** and renaming the transient database as the original.  But that will
** not work if other processes are attached to the original database.
** And a power loss in between deleting the original and renaming the
** transient would cause the database file to appear to be deleted
** following reboot.
*/
void sqlite3Vacuum(Parse *pParse, Token *pNm, Expr *pInto){
  Vdbe *v = sqlite3GetVdbe(pParse);
  int iDb = 0;
  if( v==0 ) goto build_vacuum_end;
  if( pParse->nErr ) goto build_vacuum_end;
  if( pNm ){
#ifndef SQLITE_BUG_COMPATIBLE_20160819
    /* Default behavior:  Report an error if the argument to VACUUM is
    ** not recognized */
    iDb = sqlite3TwoPartName(pParse, pNm, pNm, &pNm);
    if( iDb<0 ) goto build_vacuum_end;
#else
    /* When SQLITE_BUG_COMPATIBLE_20160819 is defined, unrecognized arguments
    ** to VACUUM are silently ignored.  This is a back-out of a bug fix that
    ** occurred on 2016-08-19 (https://sqlite.org/src/info/083f9e6270).
    ** The buggy behavior is required for binary compatibility with some
    ** legacy applications. */
    iDb = sqlite3FindDb(pParse->db, pNm);
    if( iDb<0 ) iDb = 0;
#endif
  }
  if( iDb!=1 || pInto!=0 ){
    int iIntoReg = 0;
    if( iDb==1 && sqlite3OpenTempDatabase(pParse) ) goto build_vacuum_end;
    if( pInto && sqlite3ResolveSelfReference(pParse,0,0,pInto,0)==0 ){
      iIntoReg = ++pParse->nMem;
      sqlite3ExprCode(pParse, pInto, iIntoReg);
    }
    sqlite3VdbeAddOp2(v, OP_Vacuum, iDb, iIntoReg);
    sqlite3VdbeUsesBtree(v, iDb);
  }
build_vacuum_end:
  sqlite3ExprDelete(pParse->db, pInto);
  return;
}

/*
** This routine implements the OP_Vacuum opcode of the VDBE.
*/
SQLITE_NOINLINE int sqlite3RunVacuum(
  char **pzErrMsg,        /* Write error message here */
  sqlite3 *db,            /* Database connection */
  int iDb,                /* Which attached DB to vacuum */
  sqlite3_value *pOut     /* Write results here, if not NULL. VACUUM INTO */
){
  int rc = SQLITE_OK;     /* Return code from service routines */
  Btree *pMain;           /* The database being vacuumed */
  Btree *pTemp;           /* The temporary database we vacuum into */
  u32 saved_mDbFlags;     /* Saved value of db->mDbFlags */
  u64 saved_flags;        /* Saved value of db->flags */
  i64 saved_nChange;      /* Saved value of db->nChange */
  i64 saved_nTotalChange; /* Saved value of db->nTotalChange */
  u32 saved_openFlags;    /* Saved value of db->openFlags */
  u8 saved_mTrace;        /* Saved trace settings */
  Db *pDb = 0;            /* Database to detach at end of vacuum */
  int isMemDb;            /* True if vacuuming a :memory: database */
  int nRes;               /* Bytes of reserved space at the end of each page */
  int nDb;                /* Number of attached databases */
  const char *zDbMain;    /* Schema name of database to vacuum */
  const char *zOut;       /* Name of output file */
  u32 pgflags = PAGER_SYNCHRONOUS_OFF; /* sync flags for output db */
  u64 iRandom;            /* Random value used for zDbVacuum[] */
  char zDbVacuum[42];     /* Name of the ATTACH-ed database used for vacuum */


#ifdef DOLTLITE_PROLLY
  /* Only the database named by iDb picks the engine: a legacy stock-format file
  ** falls through to the page-vacuum path below even in a doltlite build. */
  if( sqlite3BtreeIsDoltliteFormat(db->aDb[iDb].pBt) ){
    extern int doltliteGcCompactDbWithPhase(sqlite3*, int, const char**);
    extern int doltliteGcVacuumInto(sqlite3*, int, const char*, const char**);
    /* The VACUUM statement rejects an open transaction like stock. Only this
    ** statement path does: checkpoint-driven compaction and dolt_gc() call
    ** doltliteGcCompactDbWithPhase directly, where !autoCommit stays a
    ** successful no-op by contract. */
    if( !db->autoCommit ){
      sqlite3SetString(pzErrMsg, db, "cannot VACUUM from within a transaction");
      return SQLITE_ERROR;
    }
    if( db->nVdbeActive>1 ){
      sqlite3SetString(pzErrMsg, db,
                       "cannot VACUUM - SQL statements in progress");
      return SQLITE_ERROR;
    }
    if( pOut && sqlite3_value_type(pOut)!=SQLITE_TEXT ){
      sqlite3SetString(pzErrMsg, db, "non-text filename");
      return SQLITE_ERROR;
    }
    if( (db->flags & SQLITE_QueryOnly)!=0 ){
      sqlite3SetString(pzErrMsg, db, "attempt to write a readonly database");
      return SQLITE_READONLY;
    }
    if( (db->flags & SQLITE_ResetDatabase)!=0 && pOut==0 ){
      /* Empty the current branch working catalog, then GC. Other branches
      ** and HEAD history stay. VACUUM INTO copies the store and does not
      ** reset the source. */
      extern int doltliteVacuumResetCurrentBranch(sqlite3*, int, char**);
      int rcReset = doltliteVacuumResetCurrentBranch(db, iDb, pzErrMsg);
      if( rcReset!=SQLITE_OK ) return rcReset;
    }else{
      int rcReplay = doltliteVacuumReplaySchema(db, iDb, pzErrMsg);
      if( rcReplay!=SQLITE_OK ) return rcReplay;
    }
    if( pOut ){
      const char *zPhase = 0;
      const char *zInto;
      int rcInto;
      zInto = (const char*)sqlite3_value_text(pOut);
      rcInto = doltliteGcVacuumInto(db, iDb, zInto, &zPhase);
      if( rcInto!=SQLITE_OK ){
        if( rcInto==SQLITE_NOMEM || rcInto==SQLITE_IOERR_NOMEM ){
          sqlite3SetString(pzErrMsg, db, "out of memory");
        }else if( (rcInto & 0xff)==SQLITE_IOERR || rcInto==SQLITE_FULL ){
          sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rcInto));
        }else{
          sqlite3SetString(pzErrMsg, db,
                           zPhase ? zPhase : sqlite3ErrStr(rcInto));
        }
        return rcInto;
      }
      return SQLITE_OK;
    }
    /* Prolly VACUUM is a GC bridge, not stock page rewrite. */
    {
      const char *zPhase = 0;
      int rcGc = doltliteGcCompactDbWithPhase(db, iDb, &zPhase);
      if( rcGc!=SQLITE_OK ){
        if( rcGc==SQLITE_NOMEM || rcGc==SQLITE_IOERR_NOMEM ){
          sqlite3SetString(pzErrMsg, db, "out of memory");
        }else if( rcGc==SQLITE_FULL ){
          sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rcGc));
        }else if( (rcGc & 0xff)==SQLITE_IOERR ){
          /* Stock VACUUM surfaces "disk I/O error" (etc.), not a GC phase
          ** label. faultsim harnesses accept {1 {disk I/O error}} as a
          ** valid injected-IO outcome (pagerfault3-1). Keep phase text for
          ** non-IO failures and for the dolt_gc() SQL function. */
          sqlite3SetString(pzErrMsg, db, sqlite3ErrStr(rcGc));
        }else{
          sqlite3SetString(pzErrMsg, db, zPhase ? zPhase : sqlite3ErrStr(rcGc));
        }
        return rcGc;
      }
      return SQLITE_OK;
    }
  }
#endif

  if( !db->autoCommit ){
    sqlite3SetString(pzErrMsg, db, "cannot VACUUM from within a transaction");
    return SQLITE_ERROR; /* IMP: R-12218-18073 */
  }
  if( db->nVdbeActive>1 ){
    sqlite3SetString(pzErrMsg, db,"cannot VACUUM - SQL statements in progress");
    return SQLITE_ERROR; /* IMP: R-15610-35227 */
  }
  saved_openFlags = db->openFlags;
  if( pOut ){
    if( sqlite3_value_type(pOut)!=SQLITE_TEXT ){
      sqlite3SetString(pzErrMsg, db, "non-text filename");
      return SQLITE_ERROR;
    }
    zOut = (const char*)sqlite3_value_text(pOut);
    db->openFlags &= ~SQLITE_OPEN_READONLY;
    db->openFlags |= SQLITE_OPEN_CREATE|SQLITE_OPEN_READWRITE;
  }else{
    zOut = "";
  }

  /* Save the current value of the database flags so that it can be 
  ** restored before returning. Then set the writable-schema flag, and
  ** disable CHECK and foreign key constraints.  */
  saved_flags = db->flags;
  saved_mDbFlags = db->mDbFlags;
  saved_nChange = db->nChange;
  saved_nTotalChange = db->nTotalChange;
  saved_mTrace = db->mTrace;
  db->flags |= SQLITE_WriteSchema | SQLITE_IgnoreChecks | SQLITE_Comments
               | SQLITE_AttachCreate | SQLITE_AttachWrite;
  db->mDbFlags |= DBFLAG_PreferBuiltin | DBFLAG_Vacuum;
  db->flags &= ~(u64)(SQLITE_ForeignKeys | SQLITE_ReverseOrder
                   | SQLITE_Defensive | SQLITE_CountRows);
  db->mTrace = 0;

  zDbMain = db->aDb[iDb].zDbSName;
  pMain = db->aDb[iDb].pBt;
  assert( pMain!=0 );
  isMemDb = sqlite3PagerIsMemdb(sqlite3BtreePager(pMain));

  /* Attach the temporary database as 'vacuum_XXXXXX'. The synchronous pragma
  ** can be set to 'off' for this file, as it is not recovered if a crash
  ** occurs anyway. The integrity of the database is maintained by a
  ** (possibly synchronous) transaction opened on the main database before
  ** sqlite3BtreeCopyFile() is called.
  **
  ** An optimization would be to use a non-journaled pager.
  ** (Later:) I tried setting "PRAGMA vacuum_XXXXXX.journal_mode=OFF" but
  ** that actually made the VACUUM run slower.  Very little journalling
  ** actually occurs when doing a vacuum since the vacuum_db is initially
  ** empty.  Only the journal header is written.  Apparently it takes more
  ** time to parse and run the PRAGMA to turn journalling off than it does
  ** to write the journal header file.
  */
  sqlite3_randomness(sizeof(iRandom),&iRandom);
  sqlite3_snprintf(sizeof(zDbVacuum), zDbVacuum, "vacuum_%016llx", iRandom);
  nDb = db->nDb;
#ifdef DOLTLITE_PROLLY
  /* pMain is orig-format here (the prolly branch returned above), so the vacuum
  ** target must be opened by the same engine to receive its pages. */
  db->mDbFlags |= DBFLAG_VacuumOrig;
  /* Stock attaches a non-empty SQLite target and then refuses it from the
  ** size check below. Take that decision before the open; any other target
  ** is left for the ATTACH to reject. */
  if( pOut ){
    int exists = 0;
    if( sqlite3OsAccess(db->pVfs, zOut, SQLITE_ACCESS_EXISTS, &exists)==SQLITE_OK
     && exists
    ){
      sqlite3_file *pProbe = 0;
      int probeFlags = 0;
      char aMagic[16];
      if( sqlite3OsOpenMalloc(db->pVfs, zOut, &pProbe,
                              SQLITE_OPEN_READONLY | SQLITE_OPEN_MAIN_DB,
                              &probeFlags)==SQLITE_OK ){
        int probeRc = sqlite3OsRead(pProbe, aMagic, sizeof(aMagic), 0);
        sqlite3OsCloseFree(pProbe);
        if( probeRc==SQLITE_OK
         && memcmp(aMagic, "SQLite format 3", sizeof(aMagic))==0 ){
          db->mDbFlags &= ~(u32)DBFLAG_VacuumOrig;
          sqlite3SetString(pzErrMsg, db, "output file already exists");
          rc = SQLITE_ERROR;
          goto end_of_vacuum;
        }
      }
    }
  }
#endif
  rc = execSqlF(db, pzErrMsg, "ATTACH %Q AS %s", zOut, zDbVacuum);
#ifdef DOLTLITE_PROLLY
  db->mDbFlags &= ~(u32)DBFLAG_VacuumOrig;
#endif
  db->openFlags = saved_openFlags;
  if( rc!=SQLITE_OK ) goto end_of_vacuum;
  if( db->nDb!=nDb+1 ){
    /* The authorizer returned SQLITE_IGNORE for the ATTACH.  Fail as
    ** for SQLITE_DENY. */
    rc = SQLITE_AUTH;
    goto end_of_vacuum;
  }
  pDb = &db->aDb[nDb];
  assert( strcmp(pDb->zDbSName,zDbVacuum)==0 );
  pTemp = pDb->pBt;
  nRes = sqlite3BtreeGetRequestedReserve(pMain);
  if( pOut ){
    sqlite3_file *id = sqlite3PagerFile(sqlite3BtreePager(pTemp));
    i64 sz = 0;
    const char *zFilename;
    if( id->pMethods!=0 && (sqlite3OsFileSize(id, &sz)!=SQLITE_OK || sz>0) ){
      rc = SQLITE_ERROR;
      sqlite3SetString(pzErrMsg, db, "output file already exists");
      goto end_of_vacuum;
    }
    db->mDbFlags |= DBFLAG_VacuumInto;

    /* For a VACUUM INTO, the pager-flags are set to the same values as
    ** they are for the database being vacuumed, except that PAGER_CACHESPILL
    ** is always set. */
    pgflags = db->aDb[iDb].safety_level | (db->flags & PAGER_FLAGS_MASK);

    /* If the VACUUM INTO target file is a URI filename and if the
    ** "reserve=N" query parameter is present, reset the reserve to the
    ** amount specified, if the amount is within range */
    zFilename = sqlite3BtreeGetFilename(pTemp);
    if( ALWAYS(zFilename) ){
      i64 nNew = sqlite3_uri_int64(zFilename, "reserve", nRes);
      if( nNew>=0 && nNew<=255 ) nRes = nNew;
    }
  }

  sqlite3BtreeSetCacheSize(pTemp, db->aDb[iDb].pSchema->cache_size);
  sqlite3BtreeSetSpillSize(pTemp, sqlite3BtreeSetSpillSize(pMain,0));
  sqlite3BtreeSetPagerFlags(pTemp, pgflags|PAGER_CACHESPILL);

  /* Begin a transaction and take an exclusive lock on the main database
  ** file. This is done before the sqlite3BtreeGetPageSize(pMain) call below,
  ** to ensure that we do not try to change the page-size on a WAL database.
  */
  rc = execSql(db, pzErrMsg, "BEGIN");
  if( rc!=SQLITE_OK ) goto end_of_vacuum;
  rc = sqlite3BtreeBeginTrans(pMain, pOut==0 ? 2 : 0, 0);
  if( rc!=SQLITE_OK ) goto end_of_vacuum;

  /* Do not attempt to change the page size for a WAL database */
  if( sqlite3PagerGetJournalMode(sqlite3BtreePager(pMain))
                                               ==PAGER_JOURNALMODE_WAL
   && pOut==0
  ){
    db->nextPagesize = 0;
  }

  if( sqlite3BtreeSetPageSize(pTemp, sqlite3BtreeGetPageSize(pMain), nRes, 0)
   || (!isMemDb && sqlite3BtreeSetPageSize(pTemp, db->nextPagesize, nRes, 0))
   || NEVER(db->mallocFailed)
  ){
    rc = SQLITE_NOMEM_BKPT;
    goto end_of_vacuum;
  }

#ifndef SQLITE_OMIT_AUTOVACUUM
  sqlite3BtreeSetAutoVacuum(pTemp, db->nextAutovac>=0 ? db->nextAutovac :
                                           sqlite3BtreeGetAutoVacuum(pMain));
#endif

  /* Query the schema of the main database. Create a mirror schema
  ** in the temporary database.
  */
  db->init.iDb = nDb; /* force new CREATE statements into vacuum_db */
  rc = execSqlF(db, pzErrMsg,
      "SELECT sql FROM \"%w\".sqlite_schema"
      " WHERE type='table'AND name<>'sqlite_sequence'"
      " AND coalesce(rootpage,1)>0",
      zDbMain
  );
  if( rc!=SQLITE_OK ) goto end_of_vacuum;
  rc = execSqlF(db, pzErrMsg,
      "SELECT sql FROM \"%w\".sqlite_schema"
      " WHERE type='index'",
      zDbMain
  );
  if( rc!=SQLITE_OK ) goto end_of_vacuum;
  db->init.iDb = 0;

  /* Loop through the tables in the main database. For each, do
  ** an "INSERT INTO vacuum_db.xxx SELECT * FROM main.xxx;" to copy
  ** the contents to the temporary database.
  */
  rc = execSqlF(db, pzErrMsg,
      "SELECT'INSERT INTO %s.'||quote(name)"
      "||' SELECT*FROM\"%w\".'||quote(name)"
      "FROM %s.sqlite_schema "
      "WHERE type='table'AND coalesce(rootpage,1)>0",
      zDbVacuum, zDbMain, zDbVacuum
  );
  assert( (db->mDbFlags & DBFLAG_Vacuum)!=0 );
  db->mDbFlags &= ~DBFLAG_Vacuum;
  if( rc!=SQLITE_OK ) goto end_of_vacuum;

  /* Copy the triggers, views, and virtual tables from the main database
  ** over to the temporary database.  None of these objects has any
  ** associated storage, so all we have to do is copy their entries
  ** from the schema table.
  */
  rc = execSqlF(db, pzErrMsg,
      "INSERT INTO %s.sqlite_schema"
      " SELECT*FROM \"%w\".sqlite_schema"
      " WHERE type IN('view','trigger')"
      " OR(type='table'AND rootpage=0)",
      zDbVacuum, zDbMain
  );
  if( rc ) goto end_of_vacuum;

  /* At this point, there is a write transaction open on both the 
  ** vacuum database and the main database. Assuming no error occurs,
  ** both transactions are closed by this block - the main database
  ** transaction by sqlite3BtreeCopyFile() and the other by an explicit
  ** call to sqlite3BtreeCommit().
  */
  {
    u32 meta;
    int i;

    /* This array determines which meta meta values are preserved in the
    ** vacuum.  Even entries are the meta value number and odd entries
    ** are an increment to apply to the meta value after the vacuum.
    ** The increment is used to increase the schema cookie so that other
    ** connections to the same database will know to reread the schema.
    */
    static const unsigned char aCopy[] = {
       BTREE_SCHEMA_VERSION,     1,  /* Add one to the old schema cookie */
       BTREE_DEFAULT_CACHE_SIZE, 0,  /* Preserve the default page cache size */
       BTREE_TEXT_ENCODING,      0,  /* Preserve the text encoding */
       BTREE_USER_VERSION,       0,  /* Preserve the user version */
       BTREE_APPLICATION_ID,     0,  /* Preserve the application id */
    };

    assert( SQLITE_TXN_WRITE==sqlite3BtreeTxnState(pTemp) );
    assert( pOut!=0 || SQLITE_TXN_WRITE==sqlite3BtreeTxnState(pMain) );

    /* Copy Btree meta values */
    for(i=0; i<ArraySize(aCopy); i+=2){
      /* GetMeta() and UpdateMeta() cannot fail in this context because
      ** we already have page 1 loaded into cache and marked dirty. */
      sqlite3BtreeGetMeta(pMain, aCopy[i], &meta);
      rc = sqlite3BtreeUpdateMeta(pTemp, aCopy[i], meta+aCopy[i+1]);
      if( NEVER(rc!=SQLITE_OK) ) goto end_of_vacuum;
    }

    if( pOut==0 ){
      rc = sqlite3BtreeCopyFile(pMain, pTemp);
    }
    if( rc!=SQLITE_OK ) goto end_of_vacuum;
    rc = sqlite3BtreeCommit(pTemp);
    if( rc!=SQLITE_OK ) goto end_of_vacuum;
#ifndef SQLITE_OMIT_AUTOVACUUM
    if( pOut==0 ){
      sqlite3BtreeSetAutoVacuum(pMain, sqlite3BtreeGetAutoVacuum(pTemp));
    }
#endif
  }

  assert( rc==SQLITE_OK );
  if( pOut==0 ){
    nRes = sqlite3BtreeGetRequestedReserve(pTemp);
    rc = sqlite3BtreeSetPageSize(pMain, sqlite3BtreeGetPageSize(pTemp), nRes,1);
  }

end_of_vacuum:
  /* Restore the original value of db->flags */
  db->init.iDb = 0;
  db->mDbFlags = saved_mDbFlags;
  db->flags = saved_flags;
  db->nChange = saved_nChange;
  db->nTotalChange = saved_nTotalChange;
  db->mTrace = saved_mTrace;
  sqlite3BtreeSetPageSize(pMain, -1, 0, 1);

  /* Currently there is an SQL level transaction open on the vacuum
  ** database. No locks are held on any other files (since the main file
  ** was committed at the btree level). So it safe to end the transaction
  ** by manually setting the autoCommit flag to true and detaching the
  ** vacuum database. The vacuum_db journal file is deleted when the pager
  ** is closed by the DETACH.
  */
  db->autoCommit = 1;

  if( pDb ){
    sqlite3VtabRollback(db);
    sqlite3BtreeClose(pDb->pBt);
    pDb->pBt = 0;
    pDb->pSchema = 0;
  }

  /* This both clears the schemas and reduces the size of the db->aDb[]
  ** array. */ 
  sqlite3ResetAllSchemasOfConnection(db);

  return rc;
}

#endif  /* SQLITE_OMIT_VACUUM && SQLITE_OMIT_ATTACH */
