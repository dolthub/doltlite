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

static int failures = 0;

static void check(int cond, const char *label){
  if( cond ){
    printf("ok %s\n", label);
  }else{
    fprintf(stderr, "FAIL %s\n", label);
    failures++;
  }
}

static char *oneText(sqlite3 *db, const char *zSql){
  sqlite3_stmt *pStmt = 0;
  char *zOut = 0;
  if( sqlite3_prepare_v2(db, zSql, -1, &pStmt, 0)==SQLITE_OK
   && sqlite3_step(pStmt)==SQLITE_ROW ){
    const unsigned char *z = sqlite3_column_text(pStmt, 0);
    if( z ) zOut = strdup((const char*)z);
  }
  sqlite3_finalize(pStmt);
  return zOut;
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

  unlink(zPath);
  check(sqlite3_open(zPath, &db)==SQLITE_OK, "open source");
  check(sqlite3_exec(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO t VALUES(1,'committed');"
      "BEGIN;"
      "INSERT INTO t VALUES(2,'dirty');"
      "CREATE TABLE u(x INT);", 0, 0, 0)==SQLITE_OK, "populate + dirty txn");

  p = sqlite3_serialize(db, "main", &n, 0);
  check(p!=0 && n>0, "serialize returns image");

  db2 = deserializeInto(p, n);
  check(db2!=0, "deserialize image");
  p = 0;  /* owned by db2 */
  if( db2 ){
    z = oneText(db2,
        "SELECT group_concat(name) FROM sqlite_master"
        " WHERE type='table' ORDER BY name");
    check(z && strstr(z,"t") && strstr(z,"u"), "image has both tables");
    free(z);
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check(z && strstr(z,"committed") && strstr(z,"dirty"),
          "image has committed and dirty rows");
    free(z);
    sqlite3_close(db2);
  }

  /* Serialize must not disturb the source's open transaction. */
  check(sqlite3_get_autocommit(db)==0, "source still in transaction");
  check(sqlite3_exec(db, "ROLLBACK", 0, 0, 0)==SQLITE_OK, "rollback works");
  z = oneText(db, "SELECT group_concat(b) FROM t");
  check(z && strcmp(z,"committed")==0 , "rollback discards dirty row");
  free(z);
  z = oneText(db,
      "SELECT count(*) FROM sqlite_master WHERE name='u'");
  check(z && strcmp(z,"0")==0, "rollback discards dirty table");
  free(z);
  sqlite3_close(db);
  unlink(zPath);
}

static void createOnlyCase(const char *zPath){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;

  unlink(zPath);
  check(sqlite3_open(zPath, &db)==SQLITE_OK, "open fresh source");
  check(sqlite3_exec(db,
      "BEGIN; CREATE TABLE only_dirty(x INT);"
      "INSERT INTO only_dirty VALUES(7);", 0, 0, 0)==SQLITE_OK,
      "create-only dirty txn");
  p = sqlite3_serialize(db, "main", &n, 0);
  check(p!=0 && n>0, "fresh-db serialize returns image");
  db2 = deserializeInto(p, n);
  check(db2!=0, "fresh-db image deserializes");
  if( db2 ){
    z = oneText(db2, "SELECT x FROM only_dirty");
    check(z && strcmp(z,"7")==0, "image has create-only table and row");
    free(z);
    sqlite3_close(db2);
  }
  sqlite3_close(db);
  unlink(zPath);
}

static void unlinkDb(const char *zPath){
  char zLock[512];
  unlink(zPath);
  snprintf(zLock, sizeof(zLock), "%s-lock", zPath);
  unlink(zLock);
}

static void attachedDirtyTxnCase(const char *zMain, const char *zAux){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;
  char zSql[700];

  unlinkDb(zMain);
  unlinkDb(zAux);
  check(sqlite3_open(zMain, &db)==SQLITE_OK, "open attached source");
  snprintf(zSql, sizeof(zSql), "ATTACH '%s' AS aux;", zAux);
  check(sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK, "attach aux");
  check(sqlite3_exec(db,
      "CREATE TABLE aux.t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO aux.t VALUES(1,'committed');"
      "BEGIN;"
      "INSERT INTO aux.t VALUES(2,'dirty');"
      "CREATE TABLE aux.u(x INT);"
      "INSERT INTO aux.u VALUES(9);", 0, 0, 0)==SQLITE_OK,
      "populate attached + dirty txn");

  p = sqlite3_serialize(db, "aux", &n, 0);
  check(p!=0 && n>0, "serialize attached returns image");

  db2 = deserializeInto(p, n);
  check(db2!=0, "deserialize attached image");
  p = 0;
  if( db2 ){
    z = oneText(db2,
        "SELECT group_concat(name) FROM sqlite_master"
        " WHERE type='table' ORDER BY name");
    check(z && strstr(z,"t") && strstr(z,"u"),
          "attached image has both tables");
    free(z);
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check(z && strstr(z,"committed") && strstr(z,"dirty"),
          "attached image has committed and dirty rows");
    free(z);
    z = oneText(db2, "SELECT x FROM u");
    check(z && strcmp(z,"9")==0, "attached image has dirty-only table");
    free(z);
    sqlite3_close(db2);
  }

  check(sqlite3_get_autocommit(db)==0, "attached source still in transaction");
  check(sqlite3_exec(db, "COMMIT", 0, 0, 0)==SQLITE_OK,
        "attached source commit after serialize");
  z = oneText(db, "SELECT group_concat(b) FROM aux.t");
  check(z && strstr(z,"committed") && strstr(z,"dirty"),
        "attached commit keeps dirty row");
  free(z);
  sqlite3_close(db);
  unlinkDb(zMain);
  unlinkDb(zAux);
}

static void attachedCreateOnlyCase(const char *zMain, const char *zAux){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;
  char zSql[700];

  unlinkDb(zMain);
  unlinkDb(zAux);
  check(sqlite3_open(zMain, &db)==SQLITE_OK, "open attached fresh source");
  snprintf(zSql, sizeof(zSql), "ATTACH '%s' AS aux;", zAux);
  check(sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK, "attach fresh aux");
  check(sqlite3_exec(db,
      "BEGIN; CREATE TABLE aux.only_dirty(x INT);"
      "INSERT INTO aux.only_dirty VALUES(7);", 0, 0, 0)==SQLITE_OK,
      "attached create-only dirty txn");
  p = sqlite3_serialize(db, "aux", &n, 0);
  check(p!=0 && n>0, "attached fresh-db serialize returns image");
  db2 = deserializeInto(p, n);
  check(db2!=0, "attached fresh-db image deserializes");
  if( db2 ){
    z = oneText(db2, "SELECT x FROM only_dirty");
    check(z && strcmp(z,"7")==0,
          "attached image has create-only table and row");
    free(z);
    sqlite3_close(db2);
  }
  sqlite3_close(db);
  unlinkDb(zMain);
  unlinkDb(zAux);
}

static void attachedDoesNotLeakIntoMain(const char *zMain, const char *zAux){
  sqlite3 *db = 0;
  sqlite3 *db2 = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z;
  char zSql[700];

  unlinkDb(zMain);
  unlinkDb(zAux);
  check(sqlite3_open(zMain, &db)==SQLITE_OK, "open crosstalk source");
  snprintf(zSql, sizeof(zSql), "ATTACH '%s' AS aux;", zAux);
  check(sqlite3_exec(db, zSql, 0, 0, 0)==SQLITE_OK, "attach crosstalk aux");
  check(sqlite3_exec(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO t VALUES(1,'main-committed');"
      "CREATE TABLE aux.t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO aux.t VALUES(1,'aux-committed');"
      "BEGIN;"
      "INSERT INTO t VALUES(2,'main-dirty');"
      "INSERT INTO aux.t VALUES(2,'aux-dirty');", 0, 0, 0)==SQLITE_OK,
      "populate main and aux dirty txns");

  p = sqlite3_serialize(db, "main", &n, 0);
  check(p!=0 && n>0, "serialize main with aux attached");
  db2 = deserializeInto(p, n);
  check(db2!=0, "deserialize main image");
  p = 0;
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check(z && strstr(z,"main-committed") && strstr(z,"main-dirty")
          && strstr(z,"aux-dirty")==0,
          "main image has main dirty rows only");
    free(z);
    sqlite3_close(db2);
  }

  p = sqlite3_serialize(db, "aux", &n, 0);
  check(p!=0 && n>0, "serialize aux with main dirty");
  db2 = deserializeInto(p, n);
  check(db2!=0, "deserialize aux image");
  p = 0;
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(b) FROM t");
    check(z && strstr(z,"aux-committed") && strstr(z,"aux-dirty")
          && strstr(z,"main-dirty")==0,
          "aux image has aux dirty rows only");
    free(z);
    sqlite3_close(db2);
  }

  sqlite3_close(db);
  unlinkDb(zMain);
  unlinkDb(zAux);
}

static void nocopyCase(const char *zPath){
  sqlite3 *db = 0;
  unsigned char *p = 0;
  sqlite3_int64 nNoCopy = -2;
  sqlite3_int64 nFull = -2;

  unlink(zPath);
  check(sqlite3_open(zPath, &db)==SQLITE_OK, "open nocopy source");
  check(sqlite3_exec(db,
      "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);"
      "INSERT INTO t VALUES(1,'x');", 0, 0, 0)==SQLITE_OK, "populate nocopy");

  p = sqlite3_serialize(db, "main", &nNoCopy, SQLITE_SERIALIZE_NOCOPY);
  check(p==0, "NOCOPY returns NULL for file-backed db");
  check(nNoCopy>0, "NOCOPY reports a positive size");

  p = sqlite3_serialize(db, "main", &nFull, 0);
  check(p!=0 && nFull>0, "copying serialize works");
  check(nNoCopy==nFull, "NOCOPY size matches the copying size");
  sqlite3_free(p);
  sqlite3_close(db);
  unlink(zPath);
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

  check(sqlite3_open(":memory:", &db)==SQLITE_OK, "open memory source");
  check(sqlite3_exec(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'untrusted-deserialized-chunk-payload');",
      0, 0, 0)==SQLITE_OK, "populate memory source");
  p = sqlite3_serialize(db, "main", &n, 0);
  check(p!=0, "serialize memory source");
  sqlite3_close(db);
  if( !p ) return;
  pValid = sqlite3_malloc64(n);
  check(pValid!=0, "copy valid memory image");
  if( !pValid ){
    sqlite3_free(p);
    return;
  }
  memcpy(pValid, p, n);
  copy = deserializeInto(pValid, n);
  check(copy!=0, "deserialize valid memory image");
  if( copy ){
    z = oneText(copy, "SELECT v FROM t");
    check(z && strcmp(z, marker)==0, "valid serialized payload is readable");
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
  check(found>0, "corrupt serialized payload");
  check(sqlite3_open(":memory:", &copy)==SQLITE_OK, "open image destination");
  rc = sqlite3_deserialize(copy, "main", p, n, n,
                           SQLITE_DESERIALIZE_FREEONCLOSE);
  if( rc==SQLITE_OK ) rc = sqlite3_exec(copy, "SELECT * FROM t", 0, 0, 0);
  check(rc!=SQLITE_OK, "corrupted serialized payload is not readable");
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

  check(sqlite3_open(":memory:", &seed)==SQLITE_OK, "deser dirty: open seed");
  check(sqlite3_exec(seed,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'base');", 0, 0, 0)==SQLITE_OK,
      "deser dirty: populate seed");
  pBase = sqlite3_serialize(seed, "main", &nBase, 0);
  check(pBase!=0 && nBase>0, "deser dirty: serialize seed");
  sqlite3_close(seed);
  if( !pBase ) return;

  check(sqlite3_open(":memory:", &db)==SQLITE_OK, "deser dirty: open db");
  check(sqlite3_deserialize(db, "main", pBase, nBase, nBase,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE)
      ==SQLITE_OK, "deser dirty: deserialize resizable");
  pBase = 0;

  check(sqlite3_exec(db,
      "BEGIN;"
      "INSERT INTO t VALUES(2,'dirty');"
      "CREATE TABLE u(x INT);"
      "INSERT INTO u VALUES(42);", 0, 0, 0)==SQLITE_OK,
      "deser dirty: open dirty txn");

  pDirty = sqlite3_serialize(db, "main", &nDirty, 0);
  check(pDirty!=0 && nDirty>0, "deser dirty: serialize captures dirty txn");

  pNoCopy = sqlite3_serialize(db, "main", &nNoCopy, SQLITE_SERIALIZE_NOCOPY);
  check(pNoCopy==0 && nNoCopy==nDirty,
        "deser dirty: NOCOPY reports dirty image size without stale buffer");

  db2 = deserializeInto(pDirty, nDirty);
  pDirty = 0;
  check(db2!=0, "deser dirty: deserialize dirty image");
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(v) FROM t");
    check(z && strcmp(z, "base,dirty")==0,
          "deser dirty: image has committed and uncommitted rows");
    free(z);
    z = oneText(db2, "SELECT x FROM u");
    check(z && strcmp(z, "42")==0,
          "deser dirty: image has uncommitted table and row");
    free(z);
    sqlite3_close(db2);
  }

  check(sqlite3_get_autocommit(db)==0, "deser dirty: txn still active");
  check(sqlite3_exec(db, "ROLLBACK;", 0, 0, 0)==SQLITE_OK,
        "deser dirty: rollback works");
  z = oneText(db, "SELECT group_concat(v) FROM t");
  check(z && strcmp(z, "base")==0, "deser dirty: rollback discards dirty row");
  free(z);
  pNoCopy = sqlite3_serialize(db, "main", &nNoCopy, SQLITE_SERIALIZE_NOCOPY);
  check(pNoCopy!=0 && nNoCopy>0,
        "deser dirty: post-rollback NOCOPY returns direct buffer");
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

  unlinkDb(zPath);
  check(sqlite3_open(zPath, &db)==SQLITE_OK, "detached ser: open");
  check(sqlite3_exec(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'c1');"
      "SELECT dolt_commit('-Am', 'first');"
      "SELECT dolt_tag('v1');"
      "INSERT INTO t VALUES(2,'c2');"
      "SELECT dolt_commit('-Am', 'second');", 0, 0, 0)==SQLITE_OK,
      "detached ser: create two commits and tag v1");
  sqlite3_close(db);
  db = 0;

  zOpen = sqlite3_mprintf("%s/v1", zPath);
  check(zOpen && sqlite3_open(zOpen, &det)==SQLITE_OK,
        "detached ser: open detached tag v1");
  sqlite3_free(zOpen);
  if( !det ){
    unlinkDb(zPath);
    return;
  }
  check(sqlite3_db_readonly(det, "main")==1,
        "detached ser: detached session is readonly");
  z = oneText(det, "SELECT count(*) FROM t");
  check(z && strcmp(z, "1")==0, "detached ser: detached session sees 1 row");
  free(z);

  p = sqlite3_serialize(det, "main", &n, 0);
  check(p!=0 && n>0, "detached ser: serialize succeeds");
  db2 = deserializeInto(p, n);
  p = 0;
  check(db2!=0, "detached ser: deserialize succeeds");
  if( db2 ){
    z = oneText(db2, "SELECT group_concat(v) FROM t");
    check(z && strcmp(z, "c1,c2")==0,
          "detached ser: main branch working set not clobbered");
    free(z);
    z = oneText(db2, "PRAGMA integrity_check");
    check(z && strcmp(z, "ok")==0, "detached ser: integrity ok");
    free(z);
    sqlite3_close(db2);
  }
  sqlite3_close(det);
  unlinkDb(zPath);
}

static void serializeNoStagingLeakOrPeerRevertCase(const char *zPath){
  sqlite3 *db1 = 0;
  sqlite3 *db2 = 0;
  sqlite3 *chk = 0;
  unsigned char *p = 0;
  sqlite3_int64 n = 0;
  char *z = 0;

  unlinkDb(zPath);
  check(sqlite3_open(zPath, &db1)==SQLITE_OK, "peer ser: open db1");
  check(sqlite3_exec(db1,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1,'v1');"
      "SELECT dolt_commit('-Am', 'base');", 0, 0, 0)==SQLITE_OK,
      "peer ser: db1 base commit");

  check(sqlite3_open(zPath, &db2)==SQLITE_OK, "peer ser: open db2");
  check(sqlite3_exec(db2,
      "INSERT INTO t VALUES(2,'v2');"
      "SELECT dolt_commit('-Am', 'peer');", 0, 0, 0)==SQLITE_OK,
      "peer ser: db2 peer commit");

  /* Serialize from db1 before db1 has refreshed; must include db2's commit
  ** and must not leak staged chunks into db1's live ChunkStore. */
  p = sqlite3_serialize(db1, "main", &n, 0);
  check(p!=0 && n>0, "peer ser: db1 serialize succeeds");
  chk = deserializeInto(p, n);
  p = 0;
  check(chk!=0, "peer ser: deserialize succeeds");
  if( chk ){
    z = oneText(chk, "SELECT group_concat(v) FROM t");
    check(z && strcmp(z, "v1,v2")==0,
          "peer ser: serialized image preserves concurrent peer commit");
    free(z);
    sqlite3_close(chk);
  }

  /* Verify db1 sees peer commit and can write cleanly with no leaked staging. */
  z = oneText(db1, "SELECT group_concat(v) FROM t");
  check(z && strcmp(z, "v1,v2")==0, "peer ser: db1 sees peer commit");
  free(z);
  check(sqlite3_exec(db1, "INSERT INTO t VALUES(3,'v3');", 0, 0, 0)==SQLITE_OK,
        "peer ser: db1 writes cleanly after serialize");
  z = oneText(db2, "SELECT group_concat(v) FROM t");
  check(z && strcmp(z, "v1,v2,v3")==0, "peer ser: db2 sees db1 write");
  free(z);

  sqlite3_close(db2);
  sqlite3_close(db1);
  unlinkDb(zPath);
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

  check(sqlite3_open(":memory:", &src1)==SQLITE_OK, "deser cleanup: open src1");
  check(sqlite3_exec(src1,
      "CREATE TABLE t(a INTEGER PRIMARY KEY);"
      "INSERT INTO t VALUES(10);", 0, 0, 0)==SQLITE_OK,
      "deser cleanup: populate src1");
  pImg1 = sqlite3_serialize(src1, "main", &nImg1, 0);
  check(pImg1!=0 && nImg1>0, "deser cleanup: serialize src1");
  sqlite3_close(src1);

  check(sqlite3_open(":memory:", &src2)==SQLITE_OK, "deser cleanup: open src2");
  check(sqlite3_exec(src2,
      "CREATE TABLE decoy(z TEXT);"
      "INSERT INTO decoy VALUES('wrong-table');"
      "CREATE TABLE t(a INTEGER PRIMARY KEY);"
      "INSERT INTO t VALUES(99);", 0, 0, 0)==SQLITE_OK,
      "deser cleanup: populate src2");
  pImg2 = sqlite3_serialize(src2, "main", &nImg2, 0);
  check(pImg2!=0 && nImg2>0, "deser cleanup: serialize src2");
  sqlite3_close(src2);

  if( !pImg1 || !pImg2 ){
    sqlite3_free(pImg1);
    sqlite3_free(pImg2);
    return;
  }

  check(sqlite3_open(":memory:", &db)==SQLITE_OK, "deser cleanup: open db");
  check(sqlite3_deserialize(db, "main", pImg1, nImg1, nImg1,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE)
      ==SQLITE_OK, "deser cleanup: load img1");
  pImg1 = 0;

  /* Create TEMP trigger targeting main.t, prepare statement against main.t,
  ** and query dolt_log eponymous vtab before deserializing img2. */
  check(sqlite3_exec(db,
      "CREATE TEMP TABLE tlog(x INT);"
      "CREATE TEMP TRIGGER tr AFTER INSERT ON main.t BEGIN"
      "  INSERT INTO tlog VALUES(new.a);"
      "END;"
      "INSERT INTO t VALUES(11);", 0, 0, 0)==SQLITE_OK,
      "deser cleanup: temp trigger fires before deserialize");
  z = oneText(db, "SELECT group_concat(x) FROM tlog");
  check(z && strcmp(z, "11")==0, "deser cleanup: tlog has 11");
  free(z);

  check(sqlite3_prepare_v2(db, "SELECT a FROM t ORDER BY a", -1, &pStmt, 0)
        ==SQLITE_OK, "deser cleanup: prepare statement on img1");
  check(sqlite3_step(pStmt)==SQLITE_ROW && sqlite3_column_int(pStmt, 0)==10,
        "deser cleanup: stmt reads img1 row 1");
  check(sqlite3_reset(pStmt)==SQLITE_OK, "deser cleanup: reset stmt");

  z = oneText(db, "SELECT count(*) FROM dolt_log");
  check(z && atoi(z)>=1, "deser cleanup: query dolt_log before deserialize");
  free(z);

  check(sqlite3_deserialize(db, "main", pImg2, nImg2, nImg2,
      SQLITE_DESERIALIZE_FREEONCLOSE | SQLITE_DESERIALIZE_RESIZEABLE)
      ==SQLITE_OK, "deser cleanup: load img2");
  pImg2 = 0;

  /* Prepared statement must have been expired and reprepared against img2's t. */
  rc = sqlite3_step(pStmt);
  check(rc==SQLITE_ROW && sqlite3_column_int(pStmt, 0)==99,
        "deser cleanup: stmt reprepares and reads img2 row 99");
  sqlite3_finalize(pStmt);

  /* TEMP trigger must be detached (no UAF on freed schema). */
  check(sqlite3_exec(db, "INSERT INTO t VALUES(100);", 0, 0, 0)==SQLITE_OK,
        "deser cleanup: insert into img2.t");
  z = oneText(db, "SELECT group_concat(x) FROM tlog");
  check(z && strcmp(z, "11")==0,
        "deser cleanup: detached temp trigger did not fire");
  free(z);

  /* Eponymous dolt_log vtab must work cleanly against new schema. */
  z = oneText(db, "SELECT count(*) FROM dolt_log");
  check(z && atoi(z)>=1, "deser cleanup: query dolt_log after deserialize");
  free(z);

  sqlite3_close(db);
}

static void pagerContractCase(const char *zPath){
  sqlite3 *db = 0;
  int cur = 0, hi = 0;
  int curAfterReset = 0;
  int rc;

  unlinkDb(zPath);
  check(sqlite3_open(zPath, &db)==SQLITE_OK, "pager contract: open");
  check(sqlite3_exec(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
      "INSERT INTO t VALUES(1, zeroblob(8000)), (2, zeroblob(8000));"
      "SELECT count(*) FROM t;", 0, 0, 0)==SQLITE_OK,
      "pager contract: populate");

  rc = sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_USED, &cur, &hi, 0);
  check(rc==SQLITE_OK && cur>0,
        "pager contract: DBSTATUS_CACHE_USED reports positive cache bytes");

  rc = sqlite3_file_control(db, "main", SQLITE_FCNTL_RESET_CACHE, 0);
  check(rc==SQLITE_OK, "pager contract: SQLITE_FCNTL_RESET_CACHE succeeds");

  rc = sqlite3_db_status(db, SQLITE_DBSTATUS_CACHE_USED, &curAfterReset, &hi, 0);
  check(rc==SQLITE_OK && curAfterReset<cur,
        "pager contract: RESET_CACHE shrinks DBSTATUS_CACHE_USED");

  /* Verify SQLITE_CHECKPOINT_NOOP succeeds without error. */
  {
    int nLog = -1, nCkpt = -1;
    rc = sqlite3_wal_checkpoint_v2(db, "main", SQLITE_CHECKPOINT_NOOP,
                                   &nLog, &nCkpt);
    check(rc==SQLITE_OK && nLog==0 && nCkpt==0,
          "pager contract: SQLITE_CHECKPOINT_NOOP returns OK (0,0)");
  }

  sqlite3_close(db);
  unlinkDb(zPath);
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
  check(testTempDirCleanup(&temp), "temporary directory cleanup");
  if( failures ){
    fprintf(stderr, "%d failure(s)\n", failures);
    return 1;
  }
  printf("serialize_pending_test: all cases passed\n");
  return 0;
}

#else
int main(void){ return 0; }
#endif
