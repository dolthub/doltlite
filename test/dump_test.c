#include "prolly_btree_int.h"
#include "doltlite_internal.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include "lib/c_test_sql.h"
static sqlite3 *openStock(void){
  sqlite3 *out = 0;
  check("open SQLite",sqlite3_open_v2("file::memory:?doltlite_engine=sqlite",
      &out,SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE|SQLITE_OPEN_URI,0)==SQLITE_OK);
  return out;
}
static void compare(sqlite3 *source, sqlite3 *out){
  sqlite3_stmt *a = 0, *b = 0;
  int ra, rb, i;
  check("source query",sqlite3_prepare_v2(source,"SELECT id,v FROM t ORDER BY id",-1,&a,0)==SQLITE_OK);
  check("output query",sqlite3_prepare_v2(out,"SELECT id,v FROM t ORDER BY id",-1,&b,0)==SQLITE_OK);
  if( !a || !b ) goto done;
  for(;;){
    ra = sqlite3_step(a); rb = sqlite3_step(b);
    check("row result",ra==rb);
    if( ra!=SQLITE_ROW || rb!=SQLITE_ROW ) break;
    for(i=0; i<2; i++){
      int ta = sqlite3_column_type(a,i), tb = sqlite3_column_type(b,i);
      check("value type",ta==tb);
      if( ta==SQLITE_INTEGER ) check("integer",sqlite3_column_int64(a,i)==sqlite3_column_int64(b,i));
      else if( ta==SQLITE_FLOAT ){
        double da = sqlite3_column_double(a,i), db = sqlite3_column_double(b,i);
        if( memcmp(&da,&db,sizeof(da)) ) fprintf(stderr,"real mismatch id=%lld source=%a dest=%a\n",sqlite3_column_int64(a,0),da,db);
        check("real bits",memcmp(&da,&db,sizeof(da))==0);
      }else if( ta==SQLITE_TEXT || ta==SQLITE_BLOB ){
        const void *pa = sqlite3_column_blob(a,i), *pb = sqlite3_column_blob(b,i);
        int na = sqlite3_column_bytes(a,i), nb = sqlite3_column_bytes(b,i);
        check("bytes",na==nb && (na==0 || (pa && pb && !memcmp(pa,pb,na))));
      }
    }
  }
done:
  sqlite3_finalize(a); sqlite3_finalize(b);
}

typedef struct Sink Sink;
struct Sink {
  char *data;
  int n, cap, calls, max;
  int fail;
  sqlite3 *peer;
  int advanced;
  const char *action;
  int limit, errorCode;
};
static int writer(void *ctx, const void *data, int n){
  Sink *s = ctx;
  s->calls++;
  if( n>s->max ) s->max=n;
  if( s->fail && s->calls>=s->fail ) return SQLITE_FULL;
  if( s->limit && s->n+n>s->limit ) return s->errorCode;
  if( s->peer && !s->advanced ){
    s->advanced=1;
    check("peer advances during snapshot",dlExecSql(s->peer,s->action ? s->action :
        "UPDATE t SET v='peer'; INSERT INTO other VALUES(2);"
        "SELECT dolt_commit('-am','peer');")==SQLITE_OK);
  }
  if( s->n+n+1>s->cap ){
    int cap = (s->n+n+1)*2;
    char *next = realloc(s->data,cap);
    if( !next ) return SQLITE_NOMEM;
    s->data=next; s->cap=cap;
  }
  memcpy(s->data+s->n,data,n); s->n+=n; s->data[s->n]=0;
  return SQLITE_OK;
}

static void values(void){
  const char *ddl[] = {
    "CREATE TABLE t(id INTEGER PRIMARY KEY,v BLOB)",
    "CREATE TABLE t(id INT PRIMARY KEY,v BLOB)",
    "CREATE TABLE t(id INT PRIMARY KEY,v BLOB) WITHOUT ROWID"
  };
  int layout, txn, format;
  for(layout=0; layout<3; layout++) for(txn=0; txn<2; txn++){
    sqlite3 *source = 0;
    check("open source",sqlite3_open(":memory:",&source)==SQLITE_OK);
    check("create",dlExecSql(source,ddl[layout])==SQLITE_OK);
    check("values",dlExecSql(source,
        "INSERT INTO t VALUES(1,NULL),(2,X''),(3,X'0027FF'),"
        "(4,CAST(X'610062' AS TEXT)),(5,'a''b'),(6,char(13,10)),"
        "(7,CAST(X'80FF' AS TEXT)),(8,1.2345678901234567),"
        "(9,9e999),(10,-9e999),(11,5e-324),(12,-0.0),"
        "(13,-9223372036854775808),(14,9223372036854775807),"
        "(15,zeroblob(1048576)); SELECT dolt_commit('-Am','seed');")==SQLITE_OK);
    if( txn ) check("begin SQL write",dlExecSql(source,"BEGIN; INSERT INTO t VALUES(16,'pending')")==SQLITE_OK);
    for(format=0; format<2; format++){
      sqlite3 *out = openStock();
      char *err = 0;
      int rc;
      if( format ){
        Sink s = {0};
        rc = doltlite_dump_sql(source,0,writer,&s,&err);
        check("stream success",rc==SQLITE_OK && err==0);
        check("bounded output chunks",s.calls>100 && s.max<=16384);
        if( rc==SQLITE_OK ) check("replay stream",dlExecSql(out,s.data)==SQLITE_OK);
        free(s.data);
      }else{
        rc = doltlite_export_sqlite(source,0,out,&err);
        if( rc ) fprintf(stderr,"export error: %s\n",err ? err : "");
        check("direct export",rc==SQLITE_OK && err==0);
      }
      check("source SQL boundary",sqlite3_get_autocommit(source)==!txn);
      compare(source,out);
      check("stock integrity",dlQueryInt64(out,"SELECT integrity_check='ok' FROM pragma_integrity_check", -1)==1);
      sqlite3_free(err); sqlite3_close(out);
    }
    if( txn ) dlExecSql(source,"ROLLBACK");
    sqlite3_close(source);
  }
}

static void statistics(void){
  sqlite3 *db = 0;
  const char *refs[] = {"WORKING","STAGED","HEAD","analyzed"};
  const char *stats[] = {"1000000 2","1000000 1000000","1000000 1","1000000 1"};
  int ref, format;
  check("statistics source opens",sqlite3_open(":memory:",&db)==SQLITE_OK);
  check("statistics setup",dlExecSql(db,
      "CREATE TABLE t(a,b); CREATE INDEX ti ON t(a);"
      "INSERT INTO t VALUES(1,'one'),(2,'two'),(3,'three'); ANALYZE;"
      "UPDATE sqlite_stat1 SET stat='1000000 1' WHERE idx='ti';"
      "SELECT dolt_commit('-Am','statistics'); SELECT dolt_tag('analyzed');"
      "UPDATE sqlite_stat1 SET stat='1000000 1000000' WHERE idx='ti';"
      "SELECT dolt_add('sqlite_stat1');"
      "UPDATE sqlite_stat1 SET stat='1000000 2' WHERE idx='ti'")==SQLITE_OK);
  for(ref=0; ref<4; ref++) for(format=0; format<2; format++){
    sqlite3 *out = openStock();
    sqlite3_stmt *plan = 0;
    char *error = 0, *query;
    int rc;
    if( format ){
      Sink sink = {0};
      rc = doltlite_dump_sql(db,refs[ref],writer,&sink,&error);
      check("statistics SQL export",rc==SQLITE_OK && !error);
      if( rc==SQLITE_OK ) check("statistics SQL replay",dlExecSql(out,sink.data)==SQLITE_OK);
      free(sink.data);
    }else{
      rc = doltlite_export_sqlite(db,refs[ref],out,&error);
      check("statistics SQLite export",rc==SQLITE_OK && !error);
    }
    query = sqlite3_mprintf("SELECT count(*) FROM main.sqlite_stat1 WHERE tbl='t' AND idx='ti' AND stat=%Q",stats[ref]);
    check("snapshot statistics preserved",dlQueryInt64(out,query, -1)==1);
    sqlite3_free(query);
    sqlite3_test_control(SQLITE_TESTCTRL_OPTIMIZATIONS,out,
        (sqlite3_uint64)1 << (SQLITE_Stat4-1));
    rc = sqlite3_prepare_v2(out,"EXPLAIN QUERY PLAN SELECT * FROM t WHERE a=1",-1,&plan,0);
    check("statistics plan prepares",rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("statistics plan uses snapshot",sqlite3_step(plan)==SQLITE_ROW
          && !strcmp((const char*)sqlite3_column_text(plan,3),
                     ref==1 ? "SCAN t" : "SEARCH t USING INDEX ti (a=?)"));
    }
    sqlite3_finalize(plan);
    check("statistics source preserved",dlQueryInt64(db,
        "SELECT count(*) FROM sqlite_stat1 WHERE stat='1000000 2'", -1)==1);
    sqlite3_free(error); sqlite3_close(out);
  }
  sqlite3_close(db);
}

static void danglingSchema(void){
  const char *refs[] = {"WORKING","STAGED","HEAD","dangling"};
  sqlite3 *db = 0;
  int ref, format;
  check("dangling source opens",sqlite3_open(":memory:",&db)==SQLITE_OK);
  check("dangling schema setup",dlExecSql(db,
      "CREATE TABLE x(a); CREATE TABLE y(a); INSERT INTO y VALUES(1);"
      "CREATE VIEW v AS SELECT * FROM x;"
      "CREATE TRIGGER tr AFTER INSERT ON y BEGIN INSERT INTO x VALUES(new.a); END;"
      "CREATE TRIGGER vu INSTEAD OF UPDATE ON v BEGIN"
      " UPDATE x SET a=new.a WHERE a=old.a; END;"
      "DROP TABLE x; SELECT dolt_commit('-Am','dangling'); SELECT dolt_tag('dangling')")==SQLITE_OK);
  for(ref=0; ref<4; ref++) for(format=0; format<2; format++){
    sqlite3 *out = openStock();
    char *error = 0;
    int rc;
    if( format ){
      Sink sink = {0};
      rc = doltlite_dump_sql(db,refs[ref],writer,&sink,&error);
      check("dangling SQL export",rc==SQLITE_OK && !error);
      if( rc==SQLITE_OK ) check("dangling SQL replay",dlExecSql(out,sink.data)==SQLITE_OK);
      free(sink.data);
    }else{
      rc = doltlite_export_sqlite(db,refs[ref],out,&error);
      check("dangling SQLite export",rc==SQLITE_OK && !error);
    }
    check("dangling definitions retained",dlQueryInt64(out,
        "SELECT count(*) FROM main.sqlite_schema WHERE name IN ('v','tr','vu') AND instr(sql,'x')>0", -1)==3);
    check("dangling table data retained",dlQueryInt64(out,"SELECT a FROM y", -1)==1);
    if( rc==SQLITE_OK ){
      check("dangling dependencies restored",dlExecSql(out,"CREATE TABLE x(a); INSERT INTO y VALUES(2)")==SQLITE_OK);
      check("restored view and trigger work",dlQueryInt64(out,"SELECT a FROM v", -1)==2);
      check("restored view update works",dlExecSql(out,"UPDATE v SET a=3")==SQLITE_OK
          && dlQueryInt64(out,"SELECT a FROM v", -1)==3);
    }
    check("dangling source remains unchanged",dlQueryInt64(db,"SELECT count(*) FROM y", -1)==1
        && dlQueryInt64(db,"SELECT count(*) FROM dolt_status", -1)==0);
    sqlite3_free(error); sqlite3_close(out);
  }
  sqlite3_close(db);
}

static void appIdentity(sqlite3_context *ctx, int argc, sqlite3_value **argv){
  (void)argc;
  sqlite3_result_value(ctx,argv[0]);
}
static int appCompare(void *ctx, int na, const void *a, int nb, const void *b){
  int result = memcmp(a,b,na<nb ? na : nb);
  (void)ctx;
  return result ? result : na-nb;
}
static void appCollation(void *ctx, sqlite3 *db, int enc, const char *name){
  (*(int*)ctx)++;
  sqlite3_create_collation(db,name,enc,0,appCompare);
}
static void danglingApplications(void){
  sqlite3 *db = 0, *out = openStock();
  char *error = 0;
  int rc, needed = 0;
  sqlite3_open(":memory:",&db);
  check("application schema setup",dlExecSql(db,
      "CREATE VIEW v AS SELECT app_identity(a) FROM gone")==SQLITE_OK);
  rc = doltlite_export_sqlite(db,0,out,&error);
  check("missing application function rejected",rc==SQLITE_ERROR
      && error && strstr(error,"app_identity"));
  check("missing function rolls back destination",dlQueryInt64(out,"SELECT count(*) FROM sqlite_schema", -1)==0);
  sqlite3_free(error); error = 0;
  check("application collation schema setup",dlExecSql(db,
      "DROP VIEW v; CREATE VIEW v AS SELECT app_identity(a) COLLATE app_collation FROM gone")==SQLITE_OK);
  check("application function registered",sqlite3_create_function(out,"app_identity",1,
      SQLITE_UTF8,0,appIdentity,0,0)==SQLITE_OK);
  rc = doltlite_export_sqlite(db,0,out,&error);
  check("missing application collation rejected",rc==SQLITE_ERROR
      && error && strstr(error,"app_collation"));
  check("missing collation rolls back destination",dlQueryInt64(out,"SELECT count(*) FROM sqlite_schema", -1)==0);
  sqlite3_free(error); error = 0;
  check("collation factory registered",sqlite3_collation_needed(out,&needed,appCollation)==SQLITE_OK);
  rc = doltlite_export_sqlite(db,0,out,&error);
  check("application dependencies accepted",rc==SQLITE_OK && !error && needed>0);
  check("application schema restored",dlExecSql(out,"CREATE TABLE gone(a); INSERT INTO gone VALUES(7)")==SQLITE_OK
      && dlQueryInt64(out,"SELECT * FROM v", -1)==7);
  sqlite3_free(error); sqlite3_close(out); sqlite3_close(db);
}

static int memoryAccessCalls;
static int memoryAccess(sqlite3_vfs *vfs, const char *path, int flags, int *exists){
  (void)vfs; (void)path; (void)flags; (void)exists;
  memoryAccessCalls++;
  return SQLITE_IOERR_ACCESS;
}
static void memoryDestinations(void){
  sqlite3_vfs vfs = *sqlite3_vfs_find(0);
  const char *uris[] = {"file::memory:?doltlite_engine=sqlite",
                       "file:dump-memory?mode=memory&doltlite_engine=sqlite",
                       "file:dump-memory?doltlite_engine=sqlite"};
  int i;
  vfs.zName = "dump-memory";
  vfs.xAccess = memoryAccess;
  check("memory VFS registered",sqlite3_vfs_register(&vfs,0)==SQLITE_OK);
  for(i=0; i<3; i++){
    sqlite3 *db=0;
    int flags=SQLITE_OPEN_READWRITE|SQLITE_OPEN_CREATE|SQLITE_OPEN_URI;
    int rc;
    if( i==2 ) flags |= SQLITE_OPEN_MEMORY;
    memoryAccessCalls=0;
    rc=sqlite3_open_v2(uris[i],&db,flags,vfs.zName);
    check("SQLite memory destination opens",rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("SQLite memory destination engine",dlQueryInt64(db,"SELECT doltlite_engine()='orig'", -1)==1);
      check("SQLite memory destination writes",dlExecSql(db,"CREATE TABLE t(id INT); INSERT INTO t VALUES(1)")==SQLITE_OK);
    }
    check("memory destination avoids filesystem",memoryAccessCalls==0);
    sqlite3_close(db);
  }
  check("memory VFS unregistered",sqlite3_vfs_unregister(&vfs)==SQLITE_OK);
}

static void virtualTables(void){
  const char *ddl[] = {
    "CREATE VIRTUAL TABLE v USING fts3(body)",
    "CREATE VIRTUAL TABLE v USING fts4(body)",
    "CREATE VIRTUAL TABLE v USING fts5(body)",
    ("CREATE TABLE content(id INTEGER PRIMARY KEY,body TEXT);"
     "CREATE VIRTUAL TABLE v USING fts5(body,content='content',content_rowid='id')"),
    "CREATE VIRTUAL TABLE v USING fts5(body,content='')",
    "CREATE VIRTUAL TABLE v USING rtree(id,x1,x2,y1,y2)",
    "CREATE VIRTUAL TABLE v USING rtree_i32(id,x1,x2,y1,y2)"
  };
  const char *options[] = {"ENABLE_FTS3","ENABLE_FTS4","ENABLE_FTS5",
                          "ENABLE_FTS5","ENABLE_FTS5","ENABLE_RTREE","ENABLE_RTREE"};
  int module, historical, format;
  for(module=0; module<(int)(sizeof(ddl)/sizeof(ddl[0])); module++){
    sqlite3 *db=0;
    sqlite3_open(":memory:",&db);
    if( !sqlite3_compileoption_used(options[module]) ){
      sqlite3_close(db);
      continue;
    }
    check("virtual schema",dlExecSql(db,ddl[module])==SQLITE_OK);
    if( module<5 ) check("FTS auxiliary schema",dlExecSql(db,module<2
        ? "CREATE VIRTUAL TABLE vocab USING fts4aux(v)"
        : "CREATE VIRTUAL TABLE vocab USING fts5vocab(v,'row')")==SQLITE_OK);
    if( module>=5 ){
      check("multi-level R-tree seed",dlExecSql(db,
          "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<1500)"
          "INSERT INTO v SELECT i,i-1,i,0,1 FROM n")==SQLITE_OK);
    }else{
      if( module==3 ) check("external content seed",dlExecSql(db,
          "INSERT INTO content VALUES(1,'hello export')")==SQLITE_OK);
      check("virtual seed",dlExecSql(db,"INSERT INTO v(rowid,body) VALUES(1,'hello export')")==SQLITE_OK);
    }
    check("virtual commit",dlExecSql(db,"SELECT dolt_commit('-Am','virtual')")==SQLITE_OK);
    if( module>=5 ){
      check("working R-tree seed",dlExecSql(db,"INSERT INTO v VALUES(2000,0,1,0,1)")==SQLITE_OK);
    }else{
      if( module==3 ) check("working external content seed",dlExecSql(db,
          "INSERT INTO content VALUES(2,'hello working')")==SQLITE_OK);
      check("working virtual seed",dlExecSql(db,"INSERT INTO v(rowid,body) VALUES(2,'hello working')")==SQLITE_OK);
    }
    for(historical=0; historical<2; historical++) for(format=0; format<2; format++){
      sqlite3 *out=openStock();
      char *error=0;
      const char *ref=historical ? "HEAD" : "WORKING";
      int rc;
      if( format ){
        Sink sink={0};
        rc=doltlite_dump_sql(db,ref,writer,&sink,&error);
        check("virtual stream",rc==SQLITE_OK);
        if( rc==SQLITE_OK ) check("virtual replay",dlExecSql(out,sink.data)==SQLITE_OK);
        free(sink.data);
      }else{
        rc=doltlite_export_sqlite(db,ref,out,&error);
        check("virtual direct",rc==SQLITE_OK);
      }
      if( rc ) fprintf(stderr,"virtual export module %d ref %s: %s\n",module,ref,error ? error : "");
      check("virtual immediate query",dlQueryInt64(out,module>=5
          ? "SELECT count(*) FROM main.v WHERE x1<=0.5 AND x2>=0.5"
          : "SELECT count(*) FROM main.v WHERE v MATCH 'hello'", -1)==2-historical);
      if( module<5 ) check("FTS auxiliary immediate query",dlQueryInt64(out,module<2
          ? "SELECT documents FROM main.vocab WHERE term='hello' AND col='*'"
          : "SELECT doc FROM main.vocab WHERE term='hello'", -1)==2-historical);
      if( module>=5 ) check("R-tree integrity",dlQueryInt64(out,"SELECT rtreecheck('v')='ok'", -1)==1);
      else if( module>=2 ) check("FTS5 integrity",dlExecSql(out,"INSERT INTO main.v(v) VALUES('integrity-check')")==SQLITE_OK);
      sqlite3_free(error);sqlite3_close(out);
    }
    sqlite3_close(db);
  }
}

static void destinationScope(void){
  sqlite3 *source=0;
  int format;
  sqlite3_open(":memory:",&source);
  dlExecSql(source,"CREATE TABLE audit(id INTEGER PRIMARY KEY);"
      "CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT,v TEXT);"
      "CREATE INDEX ix ON t(v); CREATE VIEW vv AS SELECT * FROM t;"
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO audit VALUES(new.id); END;"
      "INSERT INTO t VALUES(1,'one'),(100,'deleted'); DELETE FROM t WHERE id=100;"
      "CREATE TABLE pragma_table_xinfo(v TEXT); INSERT INTO pragma_table_xinfo VALUES('ordinary');"
      "CREATE TABLE \"quote \"\" name\"(\"strange \"\" column\" TEXT);"
      "INSERT INTO \"quote \"\" name\" VALUES('quoted');");
  for(format=0; format<2; format++){
    sqlite3 *out=openStock();
    char *error=0;
    int rc;
    dlExecSql(out,"CREATE TEMP TABLE audit(id INTEGER PRIMARY KEY); INSERT INTO temp.audit VALUES(999);"
        "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT,v TEXT);"
        "INSERT INTO temp.t VALUES(999,'sentinel');"
        "CREATE INDEX temp.ix ON t(v); CREATE TEMP VIEW vv AS SELECT 'sentinel' AS v;"
        "CREATE TEMP TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO audit VALUES(new.id); END;");
    if( format ){
      Sink sink={0};
      rc=doltlite_dump_sql(source,0,writer,&sink,&error);
      check("scoped SQL export",rc==SQLITE_OK && !error);
      if( rc==SQLITE_OK ){
        rc=sqlite3_exec(out,sink.data,0,0,&error);
        check("scoped SQL replay",rc==SQLITE_OK && !error);
      }
      free(sink.data);
    }else{
      rc=doltlite_export_sqlite(source,0,out,&error);
      check("scoped SQLite export",rc==SQLITE_OK && !error);
    }
    if( rc ) fprintf(stderr,"scoped export: %s\n",error ? error : "");
    check("main rows exported",dlQueryInt64(out,"SELECT count(*) FROM main.t WHERE id=1 AND v='one'", -1)==1);
    check("main audit preserved",dlQueryInt64(out,"SELECT count(*) FROM main.audit", -1)==2);
    check("main index present",dlQueryInt64(out,"SELECT count(*) FROM main.sqlite_schema WHERE name='ix'", -1)==1);
    check("main view resolves main",dlQueryInt64(out,"SELECT count(*) FROM main.vv WHERE id=1", -1)==1);
    check("main sequence preserved",dlQueryInt64(out,"SELECT seq FROM main.sqlite_sequence WHERE name='t'", -1)==100);
    check("TEMP rows unchanged",dlQueryInt64(out,"SELECT count(*) FROM temp.t", -1)==1
        && dlQueryInt64(out,"SELECT count(*) FROM temp.t WHERE id=999 AND v='sentinel'", -1)==1);
    check("TEMP sequence unchanged",dlQueryInt64(out,"SELECT seq FROM temp.sqlite_sequence WHERE name='t'", -1)==999);
    check("TEMP audit unchanged",dlQueryInt64(out,"SELECT count(*) FROM temp.audit", -1)==1);
    check("TEMP index unchanged",dlQueryInt64(out,"SELECT count(*) FROM temp.sqlite_schema WHERE name='ix'", -1)==1);
    check("pragma-named table exported",dlQueryInt64(out,"SELECT count(*) FROM main.pragma_table_xinfo WHERE v='ordinary'", -1)==1);
    check("quoted names exported",dlQueryInt64(out,"SELECT count(*) FROM main.\"quote \"\" name\" WHERE \"strange \"\" column\"='quoted'", -1)==1);
    if( rc==SQLITE_OK ){
      check("main trigger installed",dlExecSql(out,"INSERT INTO main.t(v) VALUES('next')")==SQLITE_OK
          && dlQueryInt64(out,"SELECT max(id) FROM main.audit", -1)==101);
      check("TEMP trigger preserved",dlExecSql(out,"INSERT INTO temp.t(v) VALUES('temp-next')")==SQLITE_OK
          && dlQueryInt64(out,"SELECT max(id) FROM temp.audit", -1)==1000);
    }
    sqlite3_free(error);sqlite3_close(out);
  }
  sqlite3_close(source);
}

static void constraintStreams(void){
  sqlite3 *source=0,*out;
  Sink sink={0};
  char *error=0;
  int rc;
  sqlite3_open(":memory:",&source);
  dlExecSql(source,"CREATE TABLE bad(id INT PRIMARY KEY CHECK(id>0));"
      "PRAGMA ignore_check_constraints=ON; INSERT INTO bad VALUES(-1);");
  rc=doltlite_dump_sql(source,0,writer,&sink,&error);
  check("invalid CHECK SQL export rejected",(rc&255)==SQLITE_CONSTRAINT
      && error && strstr(error,"bad"));
  check("invalid CHECK source unchanged",dlQueryInt64(source,"SELECT count(*) FROM bad WHERE id=-1", -1)==1);
  free(sink.data);sqlite3_free(error);sqlite3_close(source);
  sqlite3_open(":memory:",&source);
  dlExecSql(source,"CREATE TABLE t(id INT PRIMARY KEY,v TEXT UNIQUE);"
      "SELECT dolt_commit('-Am','base'); SELECT dolt_branch('peer');"
      "INSERT INTO t VALUES(1,'duplicate'); SELECT dolt_commit('-am','main');"
      "SELECT dolt_checkout('peer'); INSERT INTO t VALUES(2,'duplicate');"
      "SELECT dolt_commit('-am','peer'); BEGIN;");
  check("unique merge reports violations",sqlite3_exec(source,"SELECT dolt_merge('main')",0,0,0)==SQLITE_ERROR);
  check("unique violation fixture retains both rows",dlQueryInt64(source,"SELECT count(*) FROM t", -1)==2);
  memset(&sink,0,sizeof(sink));error=0;
  rc=doltlite_dump_sql(source,0,writer,&sink,&error);
  check("invalid UNIQUE SQL export rejected",(rc&255)==SQLITE_CONSTRAINT && error);
  check("invalid UNIQUE source unchanged",dlQueryInt64(source,"SELECT count(*) FROM t", -1)==2);
  free(sink.data);sqlite3_free(error);error=0;
  out=openStock();
  rc=doltlite_export_sqlite(source,0,out,&error);
  check("invalid UNIQUE SQLite export rejected",(rc&255)==SQLITE_CONSTRAINT && error);
  check("invalid UNIQUE destination rolled back",dlQueryInt64(out,"SELECT count(*) FROM main.sqlite_schema", -1)==0);
  sqlite3_free(error);sqlite3_close(out);sqlite3_close(source);
}

static void lateCancellation(void){
  int code;
  for(code=0; code<2; code++){
    sqlite3 *source=0,*out=openStock();
    Sink sink={0};
    char *error=0;
    int rc;
    sqlite3_open(":memory:",&source);
    dlExecSql(source,"CREATE TABLE t(id INTEGER PRIMARY KEY,v BLOB);"
        "INSERT INTO t VALUES(1,zeroblob(1048576)); SELECT dolt_commit('-Am','seed');"
        "BEGIN; INSERT INTO t VALUES(2,'pending')");
    sink.limit=65536;
    sink.errorCode=code ? SQLITE_INTERRUPT : SQLITE_FULL;
    rc=doltlite_dump_sql(source,0,writer,&sink,&error);
    check("late callback failure propagated",rc==sink.errorCode && error && sink.n>32768);
    check("late cancellation keeps source transaction",!sqlite3_get_autocommit(source)
        && dlQueryInt64(source,"SELECT count(*) FROM t", -1)==2);
    free(sink.data);sqlite3_free(error);error=0;
    check("cancelled source can export again",doltlite_export_sqlite(source,0,out,&error)==SQLITE_OK);
    check("retry includes pending source rows",dlQueryInt64(out,"SELECT count(*) FROM main.t", -1)==2);
    sqlite3_free(error);sqlite3_close(out);dlExecSql(source,"ROLLBACK");sqlite3_close(source);
  }
}

static void failures(void){
  sqlite3 *source=0, *out=openStock();
  char *err=0;
  Sink s={0};
  int rc;
  sqlite3_open(":memory:",&source);
  dlExecSql(source,"CREATE TABLE t(id INTEGER PRIMARY KEY,v TEXT); INSERT INTO t VALUES(1,'before'); BEGIN; INSERT INTO t VALUES(2,'pending')");
  s.fail=5;
  rc=doltlite_dump_sql(source,0,writer,&s,&err);
  check("callback failure propagated",rc==SQLITE_FULL && err && strstr(err,"callback"));
  check("error on source handle",sqlite3_errcode(source)==SQLITE_FULL);
  sqlite3_free(err); err=0; free(s.data);
  check("failed stream keeps source transaction",!sqlite3_get_autocommit(source) && dlQueryInt64(source,"SELECT count(*) FROM t", -1)==2);
  dlExecSql(out,"PRAGMA foreign_keys=ON; CREATE TABLE sentinel(id INT); INSERT INTO sentinel VALUES(9)");
  rc=doltlite_export_sqlite(source,0,out,&err);
  check("nonempty refused",rc!=SQLITE_OK && err && strstr(err,"empty"));
  check("nonempty data kept",dlQueryInt64(out,"SELECT id FROM sentinel", -1)==9);
  check("nonempty flags kept",dlQueryInt64(out,"PRAGMA foreign_keys", -1)==1);
  sqlite3_free(err); err=0;
  dlExecSql(out,"DROP TABLE sentinel; BEGIN");
  check("destination transaction refused",doltlite_export_sqlite(source,0,out,&err)==SQLITE_MISUSE);
  check("destination transaction kept",!sqlite3_get_autocommit(out));
  sqlite3_free(err); err=0; dlExecSql(out,"ROLLBACK");
  check("missing ref refused",doltlite_export_sqlite(source,"missing",out,&err)!=SQLITE_OK && err);
  check("missing ref destination empty",dlQueryInt64(out,"SELECT count(*) FROM sqlite_schema", -1)==0);
  sqlite3_free(err); err=0;
  check("native destination refused",doltlite_export_sqlite(source,0,source,&err)==SQLITE_MISUSE);
  dlExecSql(source,"ROLLBACK; PRAGMA ignore_check_constraints=ON; CREATE TABLE bad(id INT PRIMARY KEY CHECK(id>0)); INSERT INTO bad VALUES(-1)");
  rc=doltlite_export_sqlite(source,0,out,&err);
  check("constraint failure reported",(rc&255)==SQLITE_CONSTRAINT && err && strstr(err,"bad"));
  check("failed destination rolled back",dlQueryInt64(out,"SELECT count(*) FROM sqlite_schema", -1)==0);
  check("failed destination flags restored",dlQueryInt64(out,"PRAGMA foreign_keys", -1)==1);
  sqlite3_free(err); err=0;
  dlExecSql(source,"DROP TABLE bad");
  check("destination reusable",doltlite_export_sqlite(source,0,out,&err)==SQLITE_OK && !err);
  compare(source,out);
  sqlite3_close(out); sqlite3_close(source);
}

static void snapshot(void){
  sqlite3 *source=0,*peer=0,*out=openStock();
  char *err=0;
  char path[1024];
  Sink s={0};
  sqlite3_snprintf(sizeof(path),path,"%s/dump-snapshot.db",DOLTLITE_TEST_TMPDIR);
  dlTestRemoveDb(path);
  check("file source",sqlite3_open(path,&source)==SQLITE_OK);
  dlExecSql(source,"CREATE TABLE t(id INT PRIMARY KEY,v TEXT); INSERT INTO t VALUES(1,'before'); CREATE TABLE other(id INT PRIMARY KEY); INSERT INTO other VALUES(1); SELECT dolt_commit('-Am','base')");
  check("peer open",sqlite3_open(path,&peer)==SQLITE_OK);
  s.peer=peer;
  check("snapshot dump",doltlite_dump_sql(source,0,writer,&s,&err)==SQLITE_OK);
  if( err ) fprintf(stderr,"snapshot: %s\n",err);
  check("snapshot replay",dlExecSql(out,s.data)==SQLITE_OK);
  check("earlier rows pinned",dlQueryInt64(out,"SELECT v='before' FROM t", -1)==1);
  check("later table pinned",dlQueryInt64(out,"SELECT count(*) FROM other", -1)==1);
  free(s.data); sqlite3_free(err); err=0;
  sqlite3_close(out); sqlite3_close(peer); sqlite3_close(source);
  check("readonly source",sqlite3_open_v2(path,&source,SQLITE_OPEN_READONLY,0)==SQLITE_OK);
  out=openStock();
  check("readonly export",doltlite_export_sqlite(source,0,out,&err)==SQLITE_OK);
  if( err ) fprintf(stderr,"readonly: %s\n",err);
  check("readonly current rows",dlQueryInt64(out,"SELECT v='peer' FROM t", -1)==1);
  sqlite3_free(err); sqlite3_close(out); sqlite3_close(source); dlTestRemoveDb(path);
}

#ifndef SQLITE_OMIT_AUTHORIZATION
static int snapshotAuthorizer(void *ctx, int op, const char *a, const char *b,
                              const char *db, const char *trigger){
  Sink *sink=ctx;
  (void)b; (void)db; (void)trigger;
  if( op==SQLITE_INSERT && a && !strcmp(a,"t") && !sink->advanced ){
    sink->advanced=1;
    check("peer GC during SQLite export",dlExecSql(sink->peer,sink->action)==SQLITE_OK);
  }
  return SQLITE_OK;
}
#endif
static void movingSnapshots(void){
  const char *refs[]={"WORKING","STAGED","HEAD","pinned","pinned_branch"};
  const char *values[]={"working","staged","base","base","base"};
  int ref, format, discard;
  for(discard=0; discard<2; discard++) for(ref=0; ref<5; ref++) for(format=0; format<2; format++){
    sqlite3 *source=0,*peer=0,*out=openStock();
    Sink sink={0};
    char path[1024], query[128], *error=0;
    int rc;
    sqlite3_snprintf(sizeof(path),path,"%s/dump-moving-%d-%d.db",DOLTLITE_TEST_TMPDIR,ref,format);
    dlTestRemoveDb(path);
    check("moving source opens",sqlite3_open(path,&source)==SQLITE_OK);
    dlExecSql(source,"CREATE TABLE t(id INT PRIMARY KEY,v TEXT); INSERT INTO t VALUES(1,'base');"
        "CREATE TABLE other(id INT PRIMARY KEY); INSERT INTO other VALUES(1);"
        "SELECT dolt_commit('-Am','base'); SELECT dolt_tag('pinned'); SELECT dolt_branch('pinned_branch');"
        "UPDATE t SET v='staged'; SELECT dolt_add('.'); UPDATE t SET v='working';");
    check("moving peer opens",sqlite3_open(path,&peer)==SQLITE_OK);
    sink.peer=peer;
    sink.action=discard
        ? "SELECT dolt_reset('--hard','HEAD~1');"
          "SELECT dolt_tag('-d','pinned'); SELECT dolt_tag('pinned','HEAD');"
          "SELECT dolt_branch('-f','pinned_branch','HEAD'); SELECT dolt_gc();"
        : "UPDATE t SET v='peer'; INSERT INTO other VALUES(2); SELECT dolt_commit('-am','peer');"
          "SELECT dolt_tag('-d','pinned'); SELECT dolt_tag('pinned','HEAD');"
          "SELECT dolt_branch('-f','pinned_branch','HEAD'); SELECT dolt_gc();";
    if( format ){
#ifndef SQLITE_OMIT_AUTHORIZATION
      sqlite3_set_authorizer(out,snapshotAuthorizer,&sink);
#endif
      rc=doltlite_export_sqlite(source,refs[ref],out,&error);
      sqlite3_set_authorizer(out,0,0);
    }else{
      rc=doltlite_dump_sql(source,refs[ref],writer,&sink,&error);
      if( rc==SQLITE_OK ) check("moving SQL replay",dlExecSql(out,sink.data)==SQLITE_OK);
    }
    if( rc ) fprintf(stderr,"moving snapshot %s/%d: %s\n",refs[ref],format,error ? error : "");
    check("moving export succeeds",rc==SQLITE_OK && !error);
    check("peer changed refs and ran GC",sink.advanced);
    sqlite3_snprintf(sizeof(query),query,"SELECT v='%s' FROM main.t",values[ref]);
    check("selected rows pinned",dlQueryInt64(out,query, -1)==1);
    check("second table pinned",dlQueryInt64(out,"SELECT count(*) FROM main.other", -1)==1);
    if( discard ) check("peer removed old tables",dlQueryInt64(peer,
        "SELECT count(*) FROM main.sqlite_schema WHERE name IN ('t','other')", -1)==0);
    else check("peer commit intact",dlQueryInt64(peer,"SELECT count(*) FROM other", -1)==2);
    sqlite3_free(error);free(sink.data);
    sqlite3_close(out);sqlite3_close(peer);sqlite3_close(source);dlTestRemoveDb(path);
  }
}

#ifndef SQLITE_OMIT_AUTHORIZATION
static int exportAuthorizer(void *ctx, int op, const char *a, const char *b,
                             const char *db, const char *trigger){
  (void)b; (void)db; (void)trigger;
  if( op==SQLITE_CREATE_INDEX ) return SQLITE_DENY;
  if( op==SQLITE_SAVEPOINT && a && !strcmp(a,"ROLLBACK") ) return SQLITE_DENY;
  if( op==SQLITE_SELECT && *(int*)ctx ) return SQLITE_DENY;
  return SQLITE_OK;
}
static void authorization(void){
  sqlite3 *db=0, *out=openStock();
  char *error=0;
  int deny=0, rc;
  sqlite3_open(":memory:",&db);
  dlExecSql(db,"CREATE TABLE t(id INT PRIMARY KEY,v TEXT); INSERT INTO t VALUES(1,'one'); CREATE INDEX tv ON t(v)");
  sqlite3_set_authorizer(out,exportAuthorizer,&deny);
  rc=doltlite_export_sqlite(db,0,out,&error);
  check("authorizer forwarded",rc==SQLITE_AUTH);
  check("authorizer failure rolled back",sqlite3_get_autocommit(out)
      && dlQueryInt64(out,"SELECT count(*) FROM sqlite_schema", -1)==0);
  deny=1;
  check("authorizer restored",dlQueryInt64(out,"SELECT 1", -1)==-1);
  sqlite3_free(error); sqlite3_close(out); sqlite3_close(db);
}

struct TableAuth {
  int deny;
  int inserts;
};
static int materializedAuthorizer(void *ctx, int op, const char *a,
    const char *b, const char *db, const char *trigger){
  struct TableAuth *auth = ctx;
  (void)b; (void)db; (void)trigger;
  if( op==SQLITE_CREATE_TABLE && a && !sqlite3_stricmp(a,"dolt_docs")
   && auth->deny==2 ) return SQLITE_DENY;
  if( op==SQLITE_INSERT && a && !sqlite3_stricmp(a,"dolt_docs") ){
    auth->inserts++;
    if( auth->deny==1 ) return SQLITE_DENY;
  }
  return SQLITE_OK;
}
static void materializedAuthorization(void){
  sqlite3 *db = 0, *out = openStock();
  struct TableAuth auth = {2,0};
  char *error = 0;
  int rc;
  check("materialized source opens",sqlite3_open(":memory:",&db)==SQLITE_OK);
  check("materialized source setup",dlExecSql(db,
      "INSERT INTO dolt_docs VALUES('README.md','original')")==SQLITE_OK);
  sqlite3_set_authorizer(out,materializedAuthorizer,&auth);
  rc = doltlite_export_sqlite(db,0,out,&error);
  check("materialized creation authorizer forwarded",rc==SQLITE_AUTH);
  check("materialized creation refusal rolls back",sqlite3_get_autocommit(out)
      && dlQueryInt64(out,"SELECT count(*) FROM sqlite_schema", -1)==0);
  check("materialized creation refusal restores guard",sqlite3_exec(out,
      "CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL,"
      " PRIMARY KEY(pattern))",0,0,0)==SQLITE_ERROR);
  sqlite3_free(error); error = 0;
  auth.deny = 1;
  rc = doltlite_export_sqlite(db,0,out,&error);
  check("materialized authorizer forwarded",rc==SQLITE_AUTH && auth.inserts>0);
  check("materialized refusal rolls back",sqlite3_get_autocommit(out)
      && dlQueryInt64(out,"SELECT count(*) FROM sqlite_schema", -1)==0);
  check("materialized failure restores creation guard",sqlite3_exec(out,
      "CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL,"
      " PRIMARY KEY(pattern))",0,0,0)==SQLITE_ERROR);
  sqlite3_free(error); error = 0;
  auth.deny = 0;
  rc = doltlite_export_sqlite(db,0,out,&error);
  check("materialized export retries",rc==SQLITE_OK && !error);
  check("materialized export data",dlQueryInt64(out,
      "SELECT count(*) FROM dolt_docs WHERE doc_name='README.md'"
      " AND doc_text='original'", -1)==1);
  check("materialized success restores creation guard",sqlite3_exec(out,
      "CREATE TABLE dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL,"
      " PRIMARY KEY(pattern))",0,0,0)==SQLITE_ERROR);
  auth.deny = 1;
  check("materialized authorizer restored",sqlite3_exec(out,
      "INSERT INTO dolt_docs VALUES('forbidden','x')",0,0,0)==SQLITE_AUTH);
  check("materialized source retained",dlQueryInt64(db,
      "SELECT count(*) FROM dolt_docs WHERE doc_name='README.md'"
      " AND doc_text='original'", -1)==1);
  sqlite3_free(error); sqlite3_close(out); sqlite3_close(db);
}
#endif

static void legacyMeta(void){
  sqlite3 *db=0;
  int version;
  sqlite3_open(":memory:",&db);
  for(version=CATALOG_FORMAT_V3; version<=CATALOG_FORMAT_V5; version++){
    unsigned char bytes[13]={0};
    unsigned char *out=0;
    ProllyHash hash;
    u32 user=99,app=99;
    int n, rc;
    bytes[0]=version;
    if( version==CATALOG_FORMAT_V5 ){bytes[5]=17; bytes[9]=42;}
    check("legacy catalog stored",chunkStorePut(doltliteGetChunkStore(db),bytes,
        version==CATALOG_FORMAT_V5 ? 13 : 5,&hash)==SQLITE_OK);
    check("legacy meta reader",doltliteCatalogReadMeta(db,&hash,&user,&app)==SQLITE_OK);
    check("legacy absent metadata",user==(version==CATALOG_FORMAT_V5 ? 17 : 0)
        && app==(version==CATALOG_FORMAT_V5 ? 42 : 0));
    rc=doltliteSerializeCatalogEntriesFromCatalog(db,0,0,&hash,&out,&n);
    check("legacy branch catalog serializes",rc==SQLITE_OK && n>=13);
    if( rc==SQLITE_OK && n>=13 ){
      check("legacy metadata preserved",prollyBtreeGetU32LE(out+5)==user
          && prollyBtreeGetU32LE(out+9)==app);
    }
    sqlite3_free(out);
  }
  {
    unsigned char *current=0, *legacy=0, *out=0;
    ProllyHash hash;
    int n=0, nOut=0, rc;
    check("nonempty legacy setup",dlExecSql(db,"CREATE TABLE legacy(id INT PRIMARY KEY);"
        "INSERT INTO legacy VALUES(1)")==SQLITE_OK);
    rc=doltliteFlushAndSerializeCatalog(db,&current,&n);
    check("current catalog serialized",rc==SQLITE_OK && n>13);
    if( rc==SQLITE_OK && n>13 ){
      legacy=sqlite3_malloc(n-8);
      check("legacy allocation",legacy!=0);
      if( legacy ){
        memcpy(legacy,current,5); legacy[0]=CATALOG_FORMAT_V4;
        memcpy(legacy+5,current+13,n-13);
        rc=chunkStorePut(doltliteGetChunkStore(db),legacy,n-8,&hash);
        check("nonempty legacy stored",rc==SQLITE_OK);
        if( rc==SQLITE_OK ){
          rc=doltliteSerializeCatalogEntriesFromCatalog(db,0,0,&hash,&out,&nOut);
          check("nonempty legacy reserialized",rc==SQLITE_OK && nOut>=13);
          if( rc==SQLITE_OK && nOut>=13 ){
            check("nonempty legacy has no user metadata",
                prollyBtreeGetU32LE(out+5)==0 && prollyBtreeGetU32LE(out+9)==0);
          }
        }
      }
    }
    sqlite3_free(current); sqlite3_free(legacy); sqlite3_free(out);
  }
  sqlite3_close(db);
}

static void existingFiles(void){
  sqlite3 *db = 0;
  const char *formats[] = {"sql", "sqlite"};
  int format, nonempty;
  check("existing destination source opens",sqlite3_open(":memory:",&db)==SQLITE_OK);
  check("existing destination source setup",dlExecSql(db,
      "CREATE TABLE t(a); INSERT INTO t VALUES(1)")==SQLITE_OK);
  for(format=0; format<2; format++) for(nonempty=0; nonempty<2; nonempty++){
    char path[1024], data[8] = {0};
    char *query, *err = 0;
    FILE *file;
    int rc;
    sqlite3_snprintf(sizeof(path),path,"%s/dump-existing-%d-%d",DOLTLITE_TEST_TMPDIR,format,nonempty);
    remove(path);
    file = fopen(path,"wb");
    check("existing destination created",file!=0);
    if( !file ) continue;
    if( nonempty ) check("existing destination seeded",fwrite("sentinel",1,8,file)==8);
    fclose(file);
    query = sqlite3_mprintf("SELECT dolt_dump('--file-name',%Q,'-r',%Q)",path,formats[format]);
    rc = sqlite3_exec(db,query,0,0,&err);
    check("existing destination refusal",rc==SQLITE_CANTOPEN);
    check("existing destination diagnostic",err && strstr(err,"destination already exists"));
    sqlite3_free(query); sqlite3_free(err);
    file = fopen(path,"rb");
    check("existing destination retained",file!=0);
    if( file ){
      size_t n = fread(data,1,sizeof(data),file);
      check("existing destination contents",(nonempty ? n==8 && !memcmp(data,"sentinel",8) : n==0) && fgetc(file)==EOF);
      fclose(file);
    }
    remove(path);
  }
  check("existing destination source preserved",dlQueryInt64(db,"SELECT count(*) FROM t", -1)==1);
  sqlite3_close(db);
}

/* Issue #5954: doltlite_export_sqlite must execute stored DDL containing SQL
** comments even when the destination disabled SQLITE_DBCONFIG_ENABLE_COMMENTS. */
static void commentsDisabled(void){
  sqlite3 *db = 0, *out = openStock();
  char *error = 0;
  int enabled = 1, rc;
  check("comments-disabled source opens",sqlite3_open(":memory:",&db)==SQLITE_OK);
  check("comments-disabled setup",dlExecSql(db,
      "CREATE TABLE t(/* pk */ id INTEGER PRIMARY KEY, -- val\n v TEXT);"
      "CREATE INDEX ti /* idx */ ON t(v);"
      "CREATE VIEW v AS SELECT /* col */ id, v FROM t; -- view\n"
      "CREATE TABLE log(x);"
      "CREATE TRIGGER tr AFTER INSERT ON t BEGIN /* trig */ INSERT INTO log VALUES(new.id); END;"
      "INSERT INTO t VALUES(1,'alpha'),(2,'beta');"
      "SELECT dolt_commit('-Am','with comments');")==SQLITE_OK);
  check("disable destination comments",
      sqlite3_db_config(out,SQLITE_DBCONFIG_ENABLE_COMMENTS,0,&enabled)==SQLITE_OK
      && enabled==0);
  rc = doltlite_export_sqlite(db,"HEAD",out,&error);
  check("export succeeds with destination comments disabled",rc==SQLITE_OK && !error);
  check("export copied rows",dlQueryInt64(out,"SELECT count(*) FROM t", -1)==2);
  check("export copied view",dlQueryInt64(out,"SELECT count(*) FROM v", -1)==2);
  check("export copied index",dlQueryInt64(out,
      "SELECT count(*) FROM sqlite_schema WHERE type='index' AND name='ti'", -1)==1);
  check("export copied trigger",dlQueryInt64(out,
      "SELECT count(*) FROM sqlite_schema WHERE type='trigger' AND name='tr'", -1)==1);
  check("destination comments config preserved",
      sqlite3_db_config(out,SQLITE_DBCONFIG_ENABLE_COMMENTS,-1,&enabled)==SQLITE_OK
      && enabled==0);
  sqlite3_free(error);
  sqlite3_close(out);
  sqlite3_close(db);
}

int main(void){
  statistics(); danglingSchema(); danglingApplications(); existingFiles(); memoryDestinations(); values(); virtualTables(); destinationScope(); constraintStreams(); lateCancellation(); failures(); snapshot(); movingSnapshots(); legacyMeta(); commentsDisabled();
#ifndef SQLITE_OMIT_AUTHORIZATION
  authorization();
  materializedAuthorization();
#endif
  return dlTestSummary();
}
