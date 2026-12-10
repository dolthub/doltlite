#include "sqlite3.h"
#include "lib/c_test_sql.h"

static void testConfig(void){
  sqlite3_mem_methods allocator;
  sqlite3_pcache_methods2 cache;
  int headers = 0;

  if( sqlite3_threadsafe() ){
    check("single-thread mode", sqlite3_config(SQLITE_CONFIG_SINGLETHREAD)==SQLITE_OK);
    check("multi-thread mode", sqlite3_config(SQLITE_CONFIG_MULTITHREAD)==SQLITE_OK);
    check("serialized mode", sqlite3_config(SQLITE_CONFIG_SERIALIZED)==SQLITE_OK);
  }
  if( check("get default allocator", sqlite3_config(SQLITE_CONFIG_GETMALLOC, &allocator)==SQLITE_OK) ){
    check("default allocator has callbacks", allocator.xMalloc && allocator.xFree);
    check("reuse default allocator", sqlite3_config(SQLITE_CONFIG_MALLOC, &allocator)==SQLITE_OK);
  }
  if( check("get default page cache", sqlite3_config(SQLITE_CONFIG_GETPCACHE2, &cache)==SQLITE_OK) ){
    check("default page cache has callbacks", cache.xCreate && cache.xFetch);
    check("reuse default page cache", sqlite3_config(SQLITE_CONFIG_PCACHE2, &cache)==SQLITE_OK);
  }
  check("enable URI filenames", sqlite3_config(SQLITE_CONFIG_URI, 1)==SQLITE_OK);
  check("disable lookaside", sqlite3_config(SQLITE_CONFIG_LOOKASIDE, 0, 0)==SQLITE_OK);
  check("set page cache memory", sqlite3_config(SQLITE_CONFIG_PAGECACHE, (void *)0, 0, 0)==SQLITE_OK);
  check("mmap defaults", sqlite3_config(SQLITE_CONFIG_MMAP_SIZE, (sqlite3_int64)-1,
                                       (sqlite3_int64)-1)==SQLITE_OK);
  check("disable mmap", sqlite3_config(SQLITE_CONFIG_MMAP_SIZE, (sqlite3_int64)1,
                                      (sqlite3_int64)0)==SQLITE_OK);
  check("page cache header size", sqlite3_config(SQLITE_CONFIG_PCACHE_HDRSZ, &headers)==SQLITE_OK
                                 && headers>0);
}

static void testFilename(void){
  const char *params[] = {"immutable", "yes", "limit", "0x100", "other", "text"};
  sqlite3_filename filename = sqlite3_create_filename(
    "database.db", "database.db-journal", "database.db-wal", 3, params
  );
  const char *journal;
  const char *wal;
  const char *key;

  if( !check("create a VFS filename", filename!=0) ) return;
  journal = sqlite3_filename_journal(filename);
  wal = sqlite3_filename_wal(filename);
  check("database filename", strcmp(filename, "database.db")==0);
  check("journal filename", journal && strcmp(journal, "database.db-journal")==0);
  check("WAL filename", wal && strcmp(wal, "database.db-wal")==0);
  check("journal maps to database", sqlite3_filename_database(journal)==filename);
  check("WAL maps to database", sqlite3_filename_database(wal)==filename);
  check("boolean option from journal filename", sqlite3_uri_boolean(journal, "immutable", 0)==1);
  check("integer option from WAL filename", sqlite3_uri_int64(wal, "limit", 0)==256);
  check("non-integer option uses the default", sqlite3_uri_int64(filename, "other", 42)==42);
  check("missing boolean option uses the default", sqlite3_uri_boolean(filename, "missing", 1)==1);
  key = sqlite3_uri_key(filename, 2);
  check("last option can be enumerated", key && strcmp(key, "other")==0);
  check("no options past the end", sqlite3_uri_key(filename, 3)==0);
  sqlite3_free_filename(filename);
}

static void testExplain(sqlite3 *db){
  sqlite3_stmt *stmt = 0;
  int rc = sqlite3_prepare_v2(db, "SELECT ?1", -1, &stmt, 0);
  if( !check("prepare the statement", rc==SQLITE_OK) ) return;
  check("bind before changing the mode", sqlite3_bind_int(stmt, 1, 27)==SQLITE_OK);
  check("switch to bytecode", sqlite3_stmt_explain(stmt, 1)==SQLITE_OK);
  check("bytecode mode", sqlite3_stmt_isexplain(stmt)==1 && sqlite3_column_count(stmt)==8);
  check("step bytecode", sqlite3_step(stmt)==SQLITE_ROW);
  check("statement memory", sqlite3_stmt_status(stmt, SQLITE_STMTSTATUS_MEMUSED, 0)>0);
  check("reset bytecode", sqlite3_reset(stmt)==SQLITE_OK);
  check("switch to query plan", sqlite3_stmt_explain(stmt, 2)==SQLITE_OK);
  check("query plan mode", sqlite3_stmt_isexplain(stmt)==2 && sqlite3_column_count(stmt)==4);
  check("restore query execution", sqlite3_stmt_explain(stmt, 0)==SQLITE_OK);
  check("ordinary query mode", sqlite3_stmt_isexplain(stmt)==0 && sqlite3_column_count(stmt)==1);
  check("original binding survived", sqlite3_step(stmt)==SQLITE_ROW && sqlite3_column_int(stmt, 0)==27);
  check("finalize the statement", sqlite3_finalize(stmt)==SQLITE_OK);
}

static void testStatus(sqlite3 *db){
  static const int resettable[] = {
    SQLITE_DBSTATUS_CACHE_HIT, SQLITE_DBSTATUS_CACHE_MISS, SQLITE_DBSTATUS_CACHE_WRITE,
    SQLITE_DBSTATUS_CACHE_SPILL, SQLITE_DBSTATUS_TEMPBUF_SPILL
  };
  size_t i;
  sqlite3_int64 used = 0, highwater = 0, current = 0;

  check("create a schema and temp table", dlExecSql(db,
    "CREATE TABLE t(i INTEGER PRIMARY KEY);"
    "INSERT INTO t VALUES(1);"
    "CREATE TEMP TABLE buf AS SELECT i FROM t;")==SQLITE_OK);
  check("schema memory", sqlite3_db_status64(db, SQLITE_DBSTATUS_SCHEMA_USED, &used, &highwater, 0)==SQLITE_OK
                         && used>0 && highwater==0);
  check("cache memory", sqlite3_db_status64(db, SQLITE_DBSTATUS_CACHE_USED, &used, &highwater, 0)==SQLITE_OK
                        && used>=0 && highwater==0);
  check("shared cache accounting",
        sqlite3_db_status64(db, SQLITE_DBSTATUS_CACHE_USED_SHARED, &current, &highwater, 0)==SQLITE_OK
        && current<=used && highwater==0);
  for(i=0; i<sizeof(resettable)/sizeof(resettable[0]); i++){
    char label[80];
    sqlite3_snprintf(sizeof(label), label, "reset database status %d", resettable[i]);
    check(label, sqlite3_db_status64(db, resettable[i], &current, &highwater, 1)==SQLITE_OK
                 && current>=0 && highwater==0);
    sqlite3_snprintf(sizeof(label), label, "database status %d after reset", resettable[i]);
    check(label, sqlite3_db_status64(db, resettable[i], &current, &highwater, 0)==SQLITE_OK
                 && current==0 && highwater==0);
  }
}

int main(void){
  sqlite3 *db = 0;
  testConfig();
  testFilename();
  if( check("open SQLite in-memory URI",
            sqlite3_open("file:embed-api?mode=memory&doltlite_engine=sqlite", &db)==SQLITE_OK) ){
    check("cannot change URI configuration after opening",
          sqlite3_config(SQLITE_CONFIG_URI, 0)==SQLITE_MISUSE);
    testExplain(db);
    testStatus(db);
  }
  check("close database", sqlite3_close(db)==SQLITE_OK);
  db = 0;
  if( check("open DoltLite in memory", sqlite3_open(":memory:", &db)==SQLITE_OK) ){
    testStatus(db);
  }
  check("close DoltLite database", sqlite3_close(db)==SQLITE_OK);
  return dlTestSummary();
}
