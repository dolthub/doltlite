/* sqlite3_serialize must capture uncommitted writes the way stock captures
** dirty pager pages, and SQLITE_SERIALIZE_NOCOPY must report the image size
** even though a file-backed database has no in-memory image to hand out.
** The serialized image points its working set at the live catalog; the
** source connection's open transaction must survive untouched. */

#ifdef DOLTLITE_PROLLY

#include "sqlite3.h"
#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include "lib/temp_db_dir.h"
#include "lib/c_test_sql.h"

static char *oneText(sqlite3 *db, const char *zSql){
  char zBuf[4096];
  if( dlQueryText(db, zSql, zBuf, (int)sizeof(zBuf))!=SQLITE_OK ) return 0;
  return strdup(zBuf);
}

static sqlite3 *deserializeInto(unsigned char *p, sqlite3_int64 n){
  sqlite3 *db2 = 0;
  if( sqlite3_open(":memory:", &db2)!=SQLITE_OK ) return 0;
  if( sqlite3_deserialize(db2, "main", p, n, n,
                          SQLITE_DESERIALIZE_FREEONCLOSE)!=SQLITE_OK ){
    sqlite3_close(db2);
    return 0;
  }
  return db2;
}

static void dirtyTxnCase(const char *zPath){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;

  dlTestRemoveDb(zPath);
  check("open source", sqlite3_open(zPath, &db)==SQLITE_OK);
  check("populate + dirty txn",
        sqlite3_exec(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO t VALUES(1,'committed');"
      "BEGIN;"
      "INSERT INTO t VALUES(2,'dirty');"
      "CREATE TABLE u(x INT);", 0, 0, 0)==SQLITE_OK);

  p = sqlite3_serialize(db, "main", &n, 0);
  check("serialize returns image", p!=0 && n>0);

  db2 = deserializeInto(p, n);
  check("deserialize image", db2!=0);
  p = 0;  /* owned by db2 */
  if( db2 ){
    z = oneText(db2,
        "SELECT group_concat(name) FROM sqlite_master"
        " WHERE type='table' ORDER BY name");
    check("image has both tables", z && strstr(z,"t") && strstr(z,"u"));
    free(z);
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check("image has committed and dirty rows",
          z && strstr(z,"committed") && strstr(z,"dirty"));
    free(z);
    sqlite3_close(db2);
  }

  /* Serialize must not disturb the source's open transaction. */
  check("source still in transaction", sqlite3_get_autocommit(db)==0);
  check("rollback works", sqlite3_exec(db, "ROLLBACK", 0, 0, 0)==SQLITE_OK);
  z = oneText(db, "SELECT group_concat(b) FROM t");
  check("rollback discards dirty row", z && strcmp(z,"committed")==0);
  free(z);
  z = oneText(db,
      "SELECT count(*) FROM sqlite_master WHERE name='u'");
  check("rollback discards dirty table", z && strcmp(z,"0")==0);
  free(z);
  sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

static void createOnlyCase(const char *zPath){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;

  dlTestRemoveDb(zPath);
  check("open fresh source", sqlite3_open(zPath, &db)==SQLITE_OK);
  check("create-only dirty txn",
        sqlite3_exec(db,
      "BEGIN; CREATE TABLE only_dirty(x INT);"
      "INSERT INTO only_dirty VALUES(7);", 0, 0, 0)==SQLITE_OK);
  p = sqlite3_serialize(db, "main", &n, 0);
  check("fresh-db serialize returns image", p!=0 && n>0);
  db2 = deserializeInto(p, n);
  check("fresh-db image deserializes", db2!=0);
  if( db2 ){
    z = oneText(db2, "SELECT x FROM only_dirty");
    check("image has create-only table and row", z && strcmp(z,"7")==0);
    free(z);
    sqlite3_close(db2);
  }
  sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

static void attachedDirtyTxnCase(const char *zMain, const char *zAux){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;
  char zSql[700];

  dlTestRemoveDb(zMain);
  dlTestRemoveDb(zAux);
  check("open attached source", sqlite3_open(zMain, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql), "ATTACH '%s' AS aux;", zAux);
  check("attach aux", sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK);
  check("populate attached + dirty txn",
        sqlite3_exec(db,
      "CREATE TABLE aux.t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO aux.t VALUES(1,'committed');"
      "BEGIN;"
      "INSERT INTO aux.t VALUES(2,'dirty');"
      "CREATE TABLE aux.u(x INT);"
      "INSERT INTO aux.u VALUES(9);", 0, 0, 0)==SQLITE_OK);

  p = sqlite3_serialize(db, "aux", &n, 0);
  check("serialize attached returns image", p!=0 && n>0);

  db2 = deserializeInto(p, n);
  check("deserialize attached image", db2!=0);
  p = 0;
  if( db2 ){
    z = oneText(db2,
        "SELECT group_concat(name) FROM sqlite_master"
        " WHERE type='table' ORDER BY name");
    check("attached image has both tables", z && strstr(z,"t") && strstr(z,"u"));
    free(z);
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check("attached image has committed and dirty rows",
          z && strstr(z,"committed") && strstr(z,"dirty"));
    free(z);
    z = oneText(db2, "SELECT x FROM u");
    check("attached image has dirty-only table", z && strcmp(z,"9")==0);
    free(z);
    sqlite3_close(db2);
  }

  check("attached source still in transaction", sqlite3_get_autocommit(db)==0);
  check("attached source commit after serialize",
        sqlite3_exec(db, "COMMIT", 0, 0, 0)==SQLITE_OK);
  z = oneText(db, "SELECT group_concat(b) FROM aux.t");
  check("attached commit keeps dirty row",
        z && strstr(z,"committed") && strstr(z,"dirty"));
  free(z);
  sqlite3_close(db);
  dlTestRemoveDb(zMain);
  dlTestRemoveDb(zAux);
}

static void attachedCreateOnlyCase(const char *zMain, const char *zAux){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;
  char zSql[700];

  dlTestRemoveDb(zMain);
  dlTestRemoveDb(zAux);
  check("open attached fresh source", sqlite3_open(zMain, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql), "ATTACH '%s' AS aux;", zAux);
  check("attach fresh aux", sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK);
  check("attached create-only dirty txn",
        sqlite3_exec(db,
      "BEGIN; CREATE TABLE aux.only_dirty(x INT);"
      "INSERT INTO aux.only_dirty VALUES(7);", 0, 0, 0)==SQLITE_OK);
  p = sqlite3_serialize(db, "aux", &n, 0);
  check("attached fresh-db serialize returns image", p!=0 && n>0);
  db2 = deserializeInto(p, n);
  check("attached fresh-db image deserializes", db2!=0);
  if( db2 ){
    z = oneText(db2, "SELECT x FROM only_dirty");
    check("attached image has create-only table and row", z && strcmp(z,"7")==0);
    free(z);
    sqlite3_close(db2);
  }
  sqlite3_close(db);
  dlTestRemoveDb(zMain);
  dlTestRemoveDb(zAux);
}

static void attachedDoesNotLeakIntoMain(const char *zMain, const char *zAux){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;
  char zSql[700];

  dlTestRemoveDb(zMain);
  dlTestRemoveDb(zAux);
  check("open crosstalk source", sqlite3_open(zMain, &db)==SQLITE_OK);
  snprintf(zSql, sizeof(zSql), "ATTACH '%s' AS aux;", zAux);
  check("attach crosstalk aux", sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK);
  check("populate main and aux dirty txns",
        sqlite3_exec(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO t VALUES(1,'main-committed');"
      "CREATE TABLE aux.t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO aux.t VALUES(1,'aux-committed');"
      "BEGIN;"
      "INSERT INTO t VALUES(2,'main-dirty');"
      "INSERT INTO aux.t VALUES(2,'aux-dirty');", 0, 0, 0)==SQLITE_OK);

  p = sqlite3_serialize(db, "main", &n, 0);
  check("serialize main with aux attached", p!=0 && n>0);
  db2 = deserializeInto(p, n);
  check("deserialize main image", db2!=0);
  p = 0;
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check("main image has main dirty rows only",
          z && strstr(z,"main-committed") && strstr(z,"main-dirty")
          && strstr(z,"aux-dirty")==0);
    free(z);
    sqlite3_close(db2);
  }

  p = sqlite3_serialize(db, "aux", &n, 0);
  check("serialize aux with main dirty", p!=0 && n>0);
  db2 = deserializeInto(p, n);
  check("deserialize aux image", db2!=0);
  p = 0;
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check("aux image has aux dirty rows only",
          z && strstr(z,"aux-committed") && strstr(z,"aux-dirty")
          && strstr(z,"main-dirty")==0);
    free(z);
    sqlite3_close(db2);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zMain);
  dlTestRemoveDb(zAux);
}

static void nocopyCase(const char *zPath){
  sqlite3 *db = 0;
  unsigned char *p = 0;
  sqlite3_int64 nNoCopy = -2;
  sqlite3_int64 nFull = -2;

  dlTestRemoveDb(zPath);
  check("open nocopy source", sqlite3_open(zPath, &db)==SQLITE_OK);
  check("populate nocopy",
        sqlite3_exec(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO t VALUES(1,'x');", 0, 0, 0)==SQLITE_OK);

  p = sqlite3_serialize(db, "main", &nNoCopy, SQLITE_SERIALIZE_NOCOPY);
  check("NOCOPY returns NULL for file-backed db", p==0);
  check("NOCOPY reports a positive size", nNoCopy>0);

  p = sqlite3_serialize(db, "main", &nFull, 0);
  check("copying serialize works", p!=0 && nFull>0);
  check("NOCOPY size matches the copying size", nNoCopy==nFull);
  sqlite3_free(p);
  sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

static void corruptMemoryImageCase(void){
  static const char marker[] = "untrusted-deserialized-chunk-payload";
  sqlite3 *db = 0;
  sqlite3 *copy = 0;
  unsigned char *p;
  unsigned char *pValid;
  char *z;
  sqlite3_int64 n = 0;
  sqlite3_int64 i;
  int found = 0;
  int rc;

  check("open memory source", sqlite3_open(":memory:", &db)==SQLITE_OK);
  check("populate memory source",
        sqlite3_exec(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'untrusted-deserialized-chunk-payload');",
      0, 0, 0)==SQLITE_OK);
  p = sqlite3_serialize(db, "main", &n, 0);
  check("serialize memory source", p!=0);
  sqlite3_close(db);
  if( !p ) return;
  pValid = sqlite3_malloc64(n);
  check("copy valid memory image", pValid!=0);
  if( !pValid ){
    sqlite3_free(p);
    return;
  }
  memcpy(pValid, p, n);
  copy = deserializeInto(pValid, n);
  check("deserialize valid memory image", copy!=0);
  if( copy ){
    z = oneText(copy, "SELECT v FROM t");
    check("valid serialized payload is readable", z && strcmp(z, marker)==0);
    free(z);
    sqlite3_close(copy);
    copy = 0;
  }
  for(i=0; i+(sqlite3_int64)sizeof(marker)-1<=n; i++){
    if( memcmp(p+i, marker, sizeof(marker)-1)==0 ){
      p[i] ^= 1;
      found++;
    }
  }
  check("corrupt serialized payload", found>0);
  check("open image destination", sqlite3_open(":memory:", &copy)==SQLITE_OK);
  rc = sqlite3_deserialize(copy, "main", p, n, n,
                           SQLITE_DESERIALIZE_FREEONCLOSE);
  if( rc==SQLITE_OK ) rc = sqlite3_exec(copy, "SELECT * FROM t", 0, 0, 0);
  check("corrupted serialized payload is not readable", rc!=SQLITE_OK);
  sqlite3_close(copy);
}

static void deserializedDirtyTxnCase(void){
  sqlite3 *seed = 0;
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *pBase = 0;
  unsigned char *pDirty = 0;
  unsigned char *pNoCopy = 0;
  sqlite3_int64 nBase = 0;
  sqlite3_int64 nDirty = 0;
  sqlite3_int64 nNoCopy = -2;
  char *z;

  check("deser dirty: open seed", sqlite3_open(":memory:", &seed)==SQLITE_OK);
  check("deser dirty: populate seed",
        sqlite3_exec(seed,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'base');", 0, 0, 0)==SQLITE_OK);
  pBase = sqlite3_serialize(seed, "main", &nBase, 0);
  check("deser dirty: serialize seed", pBase!=0 && nBase>0);
  sqlite3_close(seed);
  if( !pBase ) return;

  check("deser dirty: open db", sqlite3_open(":memory:", &db)==SQLITE_OK);
  check("deser dirty: deserialize resizable",
        sqlite3_deserialize(db, "main", pBase, nBase, nBase,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE)
      ==SQLITE_OK);
  pBase = 0;

  check("deser dirty: open dirty txn",
        sqlite3_exec(db,
      "BEGIN;"
      "INSERT INTO t VALUES(2,'dirty');"
      "CREATE TABLE u(x INT);"
      "INSERT INTO u VALUES(42);", 0, 0, 0)==SQLITE_OK);

  pDirty = sqlite3_serialize(db, "main", &nDirty, 0);
  check("deser dirty: serialize captures dirty txn", pDirty!=0 && nDirty>0);

  pNoCopy = sqlite3_serialize(db, "main", &nNoCopy, SQLITE_SERIALIZE_NOCOPY);
  check("deser dirty: NOCOPY reports dirty image size without stale buffer",
        pNoCopy==0 && nNoCopy==nDirty);

  db2 = deserializeInto(pDirty, nDirty);
  pDirty = 0;
  check("deser dirty: deserialize dirty image", db2!=0);
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(v) FROM t");
    check("deser dirty: image has committed and uncommitted rows",
          z && strcmp(z, "base,dirty")==0);
    free(z);
    z = oneText(db2, "SELECT x FROM u");
    check("deser dirty: image has uncommitted table and row",
          z && strcmp(z, "42")==0);
    free(z);
    sqlite3_close(db2);
  }

  check("deser dirty: txn still active", sqlite3_get_autocommit(db)==0);
  check("deser dirty: rollback works",
        sqlite3_exec(db, "ROLLBACK;", 0, 0, 0)==SQLITE_OK);
  z = oneText(db, "SELECT group_concat(v) FROM t");
  check("deser dirty: rollback discards dirty row", z && strcmp(z, "base")==0);
  free(z);
  pNoCopy = sqlite3_serialize(db, "main", &nNoCopy, SQLITE_SERIALIZE_NOCOPY);
  check("deser dirty: post-rollback NOCOPY returns direct buffer",
        pNoCopy!=0 && nNoCopy>0);
  sqlite3_close(db);
}

static void detachedHeadSerializeCase(const char *zPath){
  sqlite3 *db = 0;
  sqlite3 *det = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *zOpen = 0;
  char *z = 0;

  dlTestRemoveDb(zPath);
  check("detached ser: open", sqlite3_open(zPath, &db)==SQLITE_OK);
  check("detached ser: create two commits and tag v1",
        sqlite3_exec(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'c1');"
      "SELECT dolt_commit('-Am', 'first');"
      "SELECT dolt_tag('v1');"
      "INSERT INTO t VALUES(2,'c2');"
      "SELECT dolt_commit('-Am', 'second');", 0, 0, 0)==SQLITE_OK);
  sqlite3_close(db);
  db = 0;

  zOpen = sqlite3_mprintf("%s/v1", zPath);
  check("detached ser: open detached tag v1",
        zOpen && sqlite3_open(zOpen, &det)==SQLITE_OK);
  sqlite3_free(zOpen);
  if( !det ){
    dlTestRemoveDb(zPath);
    return;
  }
  check("detached ser: detached session is readonly",
        sqlite3_db_readonly(det, "main")==1);
  z = oneText(det, "SELECT count(*) FROM t");
  check("detached ser: detached session sees 1 row", z && strcmp(z, "1")==0);
  free(z);

  p = sqlite3_serialize(det, "main", &n, 0);
  check("detached ser: serialize succeeds", p!=0 && n>0);
  db2 = deserializeInto(p, n);
  p = 0;
  check("detached ser: deserialize succeeds", db2!=0);
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(v) FROM t");
    check("detached ser: main branch working set not clobbered",
          z && strcmp(z, "c1,c2")==0);
    free(z);
    z = oneText(db2, "PRAGMA integrity_check");
    check("detached ser: integrity ok", z && strcmp(z, "ok")==0);
    free(z);
    sqlite3_close(db2);
  }
  sqlite3_close(det);
  dlTestRemoveDb(zPath);
}

static void serializeNoStagingLeakOrPeerRevertCase(const char *zPath){
  sqlite3 *db1 = 0;
  sqlite3 *db2 = 0;
  sqlite3 *chk = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z = 0;

  dlTestRemoveDb(zPath);
  check("peer ser: open db1", sqlite3_open(zPath, &db1)==SQLITE_OK);
  check("peer ser: db1 base commit",
        sqlite3_exec(db1,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'v1');"
      "SELECT dolt_commit('-Am', 'base');", 0, 0, 0)==SQLITE_OK);

  check("peer ser: open db2", sqlite3_open(zPath, &db2)==SQLITE_OK);
  check("peer ser: db2 peer commit",
        sqlite3_exec(db2,
      "INSERT INTO t VALUES(2,'v2');"
      "SELECT dolt_commit('-Am', 'peer');", 0, 0, 0)==SQLITE_OK);

  /* Serialize from db1 before db1 has refreshed; must include db2's commit
  ** and must not leak staged chunks into db1's live ChunkStore. */
  p = sqlite3_serialize(db1, "main", &n, 0);
  check("peer ser: db1 serialize succeeds", p!=0 && n>0);
  chk = deserializeInto(p, n);
  p = 0;
  check("peer ser: deserialize succeeds", chk!=0);
  if( chk ){
    z = oneText(chk, "SELECT group_concat(v) FROM t");
    check("peer ser: serialized image preserves concurrent peer commit",
          z && strcmp(z, "v1,v2")==0);
    free(z);
    sqlite3_close(chk);
  }

  /* Verify db1 sees peer commit and can write cleanly with no leaked staging. */
  z = oneText(db1, "SELECT group_concat(v) FROM t");
  check("peer ser: db1 sees peer commit", z && strcmp(z, "v1,v2")==0);
  free(z);
  check("peer ser: db1 writes cleanly after serialize",
        sqlite3_exec(db1, "INSERT INTO t VALUES(3,'v3');", 0, 0, 0)==SQLITE_OK);
  z = oneText(db2, "SELECT group_concat(v) FROM t");
  check("peer ser: db2 sees db1 write", z && strcmp(z, "v1,v2,v3")==0);
  free(z);

  sqlite3_close(db2);
  sqlite3_close(db1);
  dlTestRemoveDb(zPath);
}

static void deserializeCleanupCase(void){
  sqlite3 *src1 = 0;
  sqlite3 *src2 = 0;
  sqlite3 *db = 0;
  sqlite3_stmt *pStmt = 0;
  unsigned char *pImg1 = 0;
  unsigned char *pImg2 = 0;
  sqlite3_int64 nImg1 = 0;
  sqlite3_int64 nImg2 = 0;
  char *z = 0;
  int rc;

  check("deser cleanup: open src1", sqlite3_open(":memory:", &src1)==SQLITE_OK);
  check("deser cleanup: populate src1",
        sqlite3_exec(src1,
      "CREATE TABLE t(a INTEGER PRIMARY KEY);"
      "INSERT INTO t VALUES(10);", 0, 0, 0)==SQLITE_OK);
  pImg1 = sqlite3_serialize(src1, "main", &nImg1, 0);
  check("deser cleanup: serialize src1", pImg1!=0 && nImg1>0);
  sqlite3_close(src1);

  check("deser cleanup: open src2", sqlite3_open(":memory:", &src2)==SQLITE_OK);
  check("deser cleanup: populate src2",
        sqlite3_exec(src2,
      "CREATE TABLE decoy(z TEXT);"
      "INSERT INTO decoy VALUES('wrong-table');"
      "CREATE TABLE t(a INTEGER PRIMARY KEY);"
      "INSERT INTO t VALUES(99);", 0, 0, 0)==SQLITE_OK);
  pImg2 = sqlite3_serialize(src2, "main", &nImg2, 0);
  check("deser cleanup: serialize src2", pImg2!=0 && nImg2>0);
  sqlite3_close(src2);

  if( !pImg1 || !pImg2 ){
    sqlite3_free(pImg1);
    sqlite3_free(pImg2);
    return;
  }

  check("deser cleanup: open db", sqlite3_open(":memory:", &db)==SQLITE_OK);
  check("deser cleanup: load img1",
        sqlite3_deserialize(db, "main", pImg1, nImg1, nImg1,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE)
      ==SQLITE_OK);
  pImg1 = 0;

  /* Create TEMP trigger targeting main.t, prepare statement against main.t,
  ** and query dolt_log eponymous vtab before deserializing img2. */
  check("deser cleanup: temp trigger fires before deserialize",
        sqlite3_exec(db,
      "CREATE TEMP TABLE tlog(x INT);"
      "CREATE TEMP TRIGGER tr AFTER INSERT ON main.t BEGIN"
      "  INSERT INTO tlog VALUES(new.a);"
      "END;"
      "INSERT INTO t VALUES(11);", 0, 0, 0)==SQLITE_OK);
  z = oneText(db, "SELECT group_concat(x) FROM tlog");
  check("deser cleanup: tlog has 11", z && strcmp(z, "11")==0);
  free(z);

  check("deser cleanup: prepare statement on img1",
        sqlite3_prepare_v2(db, "SELECT a FROM t ORDER BY a", -1, &pStmt, 0)
        ==SQLITE_OK);
  check("deser cleanup: stmt reads img1 row 1",
        sqlite3_step(pStmt)==SQLITE_ROW && sqlite3_column_int(pStmt, 0)==10);
  check("deser cleanup: reset stmt", sqlite3_reset(pStmt)==SQLITE_OK);

  z = oneText(db, "SELECT count(*) FROM dolt_log");
  check("deser cleanup: query dolt_log before deserialize", z && atoi(z)>=1);
  free(z);

  check("deser cleanup: load img2",
        sqlite3_deserialize(db, "main", pImg2, nImg2, nImg2,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE)
      ==SQLITE_OK);
  pImg2 = 0;

  /* Prepared statement must have been expired and reprepared against img2's t. */
  rc = sqlite3_step(pStmt);
  check("deser cleanup: stmt reprepares and reads img2 row 99",
        rc==SQLITE_ROW && sqlite3_column_int(pStmt, 0)==99);
  sqlite3_finalize(pStmt);

  /* TEMP trigger must be detached (no UAF on freed schema). */
  check("deser cleanup: insert into img2.t",
        sqlite3_exec(db, "INSERT INTO t VALUES(100);", 0, 0, 0)==SQLITE_OK);
  z = oneText(db, "SELECT group_concat(x) FROM tlog");
  check("deser cleanup: detached temp trigger did not fire",
        z && strcmp(z, "11")==0);
  free(z);

  /* Eponymous dolt_log vtab must work cleanly against new schema. */
  z = oneText(db, "SELECT count(*) FROM dolt_log");
  check("deser cleanup: query dolt_log after deserialize", z && atoi(z)>=1);
  free(z);

  sqlite3_close(db);
}

static void pagerContractCase(const char *zPath){
  sqlite3 *db = 0;
  int cur = 0, hi = 0;
  int curAfterReset = 0;
  int rc;

  dlTestRemoveDb(zPath);
  check("pager contract: open", sqlite3_open(zPath, &db)==SQLITE_OK);
  check("pager contract: populate",
        sqlite3_exec(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1, zeroblob(8000)), (2, zeroblob(8000));"
      "SELECT count(*) FROM t;", 0, 0, 0)==SQLITE_OK);

  rc = sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_USED, &cur, &hi, 0);
  check("pager contract: DBSTATUS_CACHE_USED reports positive cache bytes",
        rc==SQLITE_OK && cur>0);

  rc = sqlite3_file_control(db, "main", SQLITE_FCNTL_RESET_CACHE, 0);
  check("pager contract: SQLITE_FCNTL_RESET_CACHE succeeds", rc==SQLITE_OK);

  rc = sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_USED, &curAfterReset, &hi, 0);
  check("pager contract: RESET_CACHE shrinks DBSTATUS_CACHE_USED",
        rc==SQLITE_OK && curAfterReset<cur);

  /* Verify SQLITE_CHECKPOINT_NOOP succeeds without error. */
  {
    int nLog = -1, nCkpt = -1;
    rc = sqlite3_wal_checkpoint_v2(db, "main", SQLITE_CHECKPOINT_NOOP,
                                   &nLog, &nCkpt);
    check("pager contract: SQLITE_CHECKPOINT_NOOP returns OK (0,0)",
          rc==SQLITE_OK && nLog==0 && nCkpt==0);
  }

  sqlite3_close(db);
  dlTestRemoveDb(zPath);
}

int main(void){
  TestTempDir temp;
  if( !testTempDirSetup(&temp) ){
    perror("temporary test directory");
    return 1;
  }
  dirtyTxnCase("serialize_pending_test.db");
  createOnlyCase("serialize_pending_fresh_test.db");
  attachedDirtyTxnCase("serialize_pending_attach_main.db",
                       "serialize_pending_attach_aux.db");
  attachedCreateOnlyCase("serialize_pending_attach_fresh_main.db",
                         "serialize_pending_attach_fresh_aux.db");
  attachedDoesNotLeakIntoMain("serialize_pending_crosstalk_main.db",
                              "serialize_pending_crosstalk_aux.db");
  nocopyCase("serialize_pending_nocopy_test.db");
  corruptMemoryImageCase();
  deserializedDirtyTxnCase();
  detachedHeadSerializeCase("serialize_detached_test.db");
  serializeNoStagingLeakOrPeerRevertCase("serialize_peer_test.db");
  deserializeCleanupCase();
  pagerContractCase("serialize_pager_contract.db");
  check("temporary directory cleanup", testTempDirCleanup(&temp));
  return dlTestSummary();
}

#else
int main(void){ return 0; }
#endif
