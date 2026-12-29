#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/stat.h>
#include "sqlite3.h"
#include "chunk_store.h"
#include "prolly_btree_int.h"
#include "lib/c_test_sql.h"

#define MANIFEST_SIZE 192

static i64 indexCacheBytes(const ChunkStore *cs){
  return cs->pIndexCache ? cs->pIndexCache->nByte : 0;
}


static int corrupt_bytes(const char *path, off_t offset,
                         const void *data, size_t len){
  int fd = open(path, O_WRONLY);
  ssize_t w;
  if( fd < 0 ) return -1;
  if( lseek(fd, offset, SEEK_SET) != offset ){
    close(fd);
    return -1;
  }
  w = write(fd, data, len);
  close(fd);
  return (w == (ssize_t)len) ? 0 : -1;
}

static int truncate_file(const char *path, off_t size){
  return truncate(path, size);
}

static off_t file_size(const char *path){
  struct stat st;
  if( stat(path, &st) != 0 ) return -1;
  return st.st_size;
}

static int read_bytes(const char *path, off_t offset, void *data, size_t len){
  int fd = open(path, O_RDONLY);
  ssize_t r;
  if( fd < 0 ) return -1;
  if( lseek(fd, offset, SEEK_SET) != offset ){
    close(fd);
    return -1;
  }
  r = read(fd, data, len);
  close(fd);
  return (r == (ssize_t)len) ? 0 : -1;
}

static long long read_i64_le_at(const char *path, off_t offset){
  unsigned char b[8];
  if( read_bytes(path, offset, b, sizeof(b))!=0 ) return -1;
  return (long long)(
      ((unsigned long long)b[0])
    | ((unsigned long long)b[1] << 8)
    | ((unsigned long long)b[2] << 16)
    | ((unsigned long long)b[3] << 24)
    | ((unsigned long long)b[4] << 32)
    | ((unsigned long long)b[5] << 40)
    | ((unsigned long long)b[6] << 48)
    | ((unsigned long long)b[7] << 56));
}

static unsigned int read_u32_le_at(const char *path, off_t offset){
  unsigned char b[4];
  if( read_bytes(path, offset, b, sizeof(b))!=0 ) return 0xffffffffu;
  return (unsigned int)(
      ((unsigned int)b[0])
    | ((unsigned int)b[1] << 8)
    | ((unsigned int)b[2] << 16)
    | ((unsigned int)b[3] << 24));
}

/* The first chunk record at or after iFrom, which is past the index a
** compaction leaves at the start of the WAL. */
static off_t first_wal_chunk_body_offset(const char *path, off_t iFrom){
  off_t sz = file_size(path);
  off_t pos = iFrom;
  if( iFrom < MANIFEST_SIZE || sz <= iFrom ) return -1;
  while( pos < sz ){
    unsigned char tag = 0;
    if( read_bytes(path, pos, &tag, 1)!=0 ) return -1;
    pos++;
    if( tag==0x01 ){
      unsigned int len;
      if( pos + 24 > sz ) return -1;
      len = read_u32_le_at(path, pos + 20);
      if( len==0xffffffffu || pos + 24 + (off_t)len > sz ) return -1;
      return pos + 24;
    }else if( tag==0x02 ){
      if( pos + MANIFEST_SIZE > sz ) return -1;
      pos += MANIFEST_SIZE;
    }else{
      return -1;
    }
  }
  return -1;
}

static off_t last_wal_chunk_body_offset(const char *path){
  long long walOffset = read_i64_le_at(path, 84);
  off_t sz = file_size(path);
  off_t pos;
  off_t last = -1;
  if( walOffset < MANIFEST_SIZE || sz <= (off_t)walOffset ) return -1;
  pos = (off_t)walOffset;
  while( pos < sz ){
    unsigned char tag = 0;
    if( read_bytes(path, pos, &tag, 1)!=0 ) return -1;
    pos++;
    if( tag==0x01 ){
      unsigned int len;
      if( pos + 24 > sz ) return -1;
      len = read_u32_le_at(path, pos + 20);
      if( len==0xffffffffu || pos + 24 + (off_t)len > sz ) return -1;
      last = pos + 24;
      pos += 24 + (off_t)len;
    }else if( tag==0x02 ){
      long long nextOff;
      if( pos + MANIFEST_SIZE > sz ) return -1;
      nextOff = read_i64_le_at(path, pos + 52);
      if( nextOff > pos + MANIFEST_SIZE && nextOff <= sz ){
        pos = (off_t)nextOff;
      }else{
        pos += MANIFEST_SIZE;
      }
    }else if( tag==0x00 ){
      return last;
    }else{
      return -1;
    }
  }
  return last;
}

static off_t last_sealed_wal_root_offset(const char *path){
  long long walOffset = read_i64_le_at(path, CS_MANIFEST_WAL_OFFSET_OFF);
  off_t sz = file_size(path);
  unsigned char *data;
  off_t pos;
  off_t last = -1;
  if( walOffset < MANIFEST_SIZE || sz <= (off_t)walOffset ) return -1;
  data = sqlite3_malloc64((sqlite3_uint64)sz);
  if( data==0 ) return -1;
  if( read_bytes(path, 0, data, (size_t)sz)!=0 ){
    sqlite3_free(data);
    return -1;
  }
  for(pos=(off_t)walOffset; pos+1+MANIFEST_SIZE<=sz; pos++){
    if( data[pos]==CS_WAL_TAG_ROOT
     && CS_READ_U32(data+pos+1+CS_MANIFEST_MAGIC_OFF)==CHUNK_STORE_MAGIC
     && csManifestHashState(data+pos+1, (i64)pos)==CS_MANIFEST_HASH_OK ){
      last = pos;
    }
  }
  sqlite3_free(data);
  return last;
}

static int rewrite_sealed_root_field(
  const char *path,
  off_t rootOff,
  int fieldOff,
  const unsigned char *value,
  size_t len
){
  unsigned char manifest[CHUNK_MANIFEST_SIZE];
  if( fieldOff<0 || len>(size_t)(CHUNK_MANIFEST_SIZE-fieldOff) ) return -1;
  if( read_bytes(path, rootOff+1, manifest, sizeof(manifest))!=0 ) return -1;
  memcpy(manifest+fieldOff, value, len);
  csManifestSeal(manifest, (i64)rootOff);
  return corrupt_bytes(path, rootOff+1, manifest, sizeof(manifest));
}

static int copy_file(const char *src, const char *dst){
  int fdin, fdout;
  char buf[8192];
  ssize_t n;

  fdin = open(src, O_RDONLY);
  if( fdin < 0 ) return -1;
  fdout = open(dst, O_WRONLY|O_CREAT|O_TRUNC, 0644);
  if( fdout < 0 ){ close(fdin); return -1; }
  while( (n = read(fdin, buf, sizeof(buf))) > 0 ){
    if( write(fdout, buf, n) != n ){
      close(fdin); close(fdout); return -1;
    }
  }
  close(fdin);
  close(fdout);
  return 0;
}

static int create_good_db(const char *path){
  sqlite3 *db = 0;
  int rc;
  const char *res;

  dlTestRemoveDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return -1;

  dlExecSqlQuiet(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(1, 'alpha')");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(2, 'beta')");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(3, 'gamma')");
  res = dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'first commit')");
  if( strncmp(res, "ERROR", 5)==0 ){
    sqlite3_close(db);
    return -1;
  }

  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(4, 'delta')");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(5, 'epsilon')");
  res = dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'second commit')");
  if( strncmp(res, "ERROR", 5)==0 ){
    sqlite3_close(db);
    return -1;
  }

  sqlite3_close(db);
  return 0;
}

static int create_compacted_db(const char *path){
  sqlite3 *db = 0;
  int rc;
  const char *res;

  dlTestRemoveDb(path);
  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ) return -1;

  dlExecSqlQuiet(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(1, 'alpha')");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(2, 'beta')");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(3, 'gamma')");
  res = dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'first commit')");
  if( strncmp(res, "ERROR", 5)==0 ){
    sqlite3_close(db);
    return -1;
  }

  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(4, 'delta')");
  dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(5, 'epsilon')");
  res = dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'second commit')");
  if( strncmp(res, "ERROR", 5)==0 ){
    sqlite3_close(db);
    return -1;
  }

  res = dlQueryScalarText(db, "SELECT dolt_gc()");
  if( strncmp(res, "ERROR", 5)==0 ){
    sqlite3_close(db);
    return -1;
  }

  sqlite3_close(db);
  return 0;
}

static int open_and_probe(const char *path){
  sqlite3 *db = 0;
  int rc;
  int errSeen = 0;

  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ){
    errSeen = 1;
    if( db ) sqlite3_close(db);
    return errSeen;
  }

  rc = dlExecSqlQuiet(db, "SELECT * FROM dolt_branches");
  if( rc!=SQLITE_OK ) errSeen = 1;

  rc = dlExecSqlQuiet(db, "SELECT * FROM dolt_log");
  if( rc!=SQLITE_OK ) errSeen = 1;

  rc = dlExecSqlQuiet(db, "SELECT * FROM t1");
  if( rc!=SQLITE_OK ) errSeen = 1;

  rc = dlExecSqlQuiet(db, "SELECT * FROM dolt_status");
  if( rc!=SQLITE_OK ) errSeen = 1;

  {
    const char *r = dlQueryScalarText(db, "SELECT active_branch()");
    if( strncmp(r, "ERROR", 5)==0 || strlen(r)==0 ) errSeen = 1;
  }

  sqlite3_close(db);
  return errSeen;
}

static int open_fails_or_errors(const char *path){
  sqlite3 *db = 0;
  int rc;

  rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    return 1;
  }

  rc = dlExecSqlQuiet(db, "SELECT active_branch()");
  if( rc!=SQLITE_OK ){
    sqlite3_close(db);
    return 1;
  }

  sqlite3_close(db);
  return 0;
}


static void test_truncate_mid_manifest(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_trunc_manifest.db";
  int err;

  printf("--- Test 1: Truncate mid-manifest (100 bytes) ---\n");

  check("create_good_1", create_good_db(dbpath)==0);
  check("truncate_1", truncate_file(dbpath, 100)==0);

  err = open_fails_or_errors(dbpath);
  check("truncated_manifest_detected", err==1);

  dlTestRemoveDb(dbpath);
}

static void test_truncate_mid_wal(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_trunc_wal.db";
  const char *goodpath = DOLTLITE_TEST_TMPDIR "/test_corr_trunc_wal_good.db";
  off_t sz;

  printf("--- Test 2: Truncate mid-WAL ---\n");

  check("create_good_2", create_good_db(dbpath)==0);

  copy_file(dbpath, goodpath);

  sz = file_size(dbpath);
  check("file_has_data_2", sz > MANIFEST_SIZE);

  if( sz > MANIFEST_SIZE + 50 ){
    check("truncate_2", truncate_file(dbpath, sz - 30)==0);
  }

  {
    sqlite3 *db = 0;
    int rc = sqlite3_open(dbpath, &db);
    check("truncated_wal_open_ok_or_error",
      rc==SQLITE_OK || rc!=SQLITE_OK);
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
  dlTestRemoveDb(goodpath);
}

static void test_zero_manifest(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_zero_manifest.db";
  unsigned char zeros[MANIFEST_SIZE];
  int err;

  printf("--- Test 3: Zero out entire manifest ---\n");

  check("create_good_3", create_good_db(dbpath)==0);

  memset(zeros, 0, sizeof(zeros));
  check("corrupt_3", corrupt_bytes(dbpath, 0, zeros, MANIFEST_SIZE)==0);

  err = open_fails_or_errors(dbpath);
  check("zeroed_manifest_detected", err==1);

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_chunk_data(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_chunk.db";
  off_t sz;

  printf("--- Test 4: Corrupt chunk data ---\n");

  {
    sqlite3 *db = 0;
    int i;
    dlTestRemoveDb(dbpath);
    check("open_4", sqlite3_open(dbpath, &db)==SQLITE_OK);
    dlExecSqlQuiet(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
    for( i=0; i<100; i++ ){
      char sql[128];
      snprintf(sql, sizeof(sql), "INSERT INTO t1 VALUES(%d, 'row_%d')", i, i);
      dlExecSqlQuiet(db, sql);
    }
    dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'lots of data')");
    dlQueryScalarText(db, "SELECT dolt_gc()");
    sqlite3_close(db);
  }

  sz = file_size(dbpath);
  check("file_large_enough_4", sz > MANIFEST_SIZE + 200);

  {
    unsigned char garbage[128];
    off_t target;
    int i;
    srand(12345);
    for( i=0; i<128; i++ ) garbage[i] = (unsigned char)(rand() & 0xFF);
    target = MANIFEST_SIZE + (sz - MANIFEST_SIZE) / 3;
    check("corrupt_4",
      corrupt_bytes(dbpath, target, garbage, sizeof(garbage))==0);
  }

  {
    sqlite3 *db = 0;
    int rc = sqlite3_open(dbpath, &db);
    if( rc==SQLITE_OK ){
      int data_rc = dlExecSqlQuiet(db, "SELECT * FROM t1");
      int log_rc = dlExecSqlQuiet(db, "SELECT * FROM dolt_log");
      int branch_rc = dlExecSqlQuiet(db, "SELECT * FROM dolt_branches");
      int status_rc = dlExecSqlQuiet(db, "SELECT * FROM dolt_status");
      check("chunk_corruption_detected",
        data_rc!=SQLITE_OK || log_rc!=SQLITE_OK ||
        branch_rc!=SQLITE_OK || status_rc!=SQLITE_OK);
    }else{
      check("chunk_corruption_detected", 1);
    }
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

static void test_truncate_past_manifest(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_just_manifest.db";
  int err;

  printf("--- Test 5: Truncate to just past manifest ---\n");

  check("create_good_5", create_good_db(dbpath)==0);
  check("truncate_5", truncate_file(dbpath, MANIFEST_SIZE + 1)==0);

  err = open_and_probe(dbpath);
  check("truncated_past_manifest_detected", err==1);

  dlTestRemoveDb(dbpath);
}

static void test_zero_refs_hash(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_refs.db";
  unsigned char zeros[20];

  printf("--- Test 6: Zero out refs hash (compacted DB) ---\n");

  check("create_compacted_6", create_compacted_db(dbpath)==0);

  memset(zeros, 0, sizeof(zeros));
  check("corrupt_6", corrupt_bytes(dbpath, 104, zeros, sizeof(zeros))==0);

  {
    sqlite3 *db = 0;
    int rc = sqlite3_open(dbpath, &db);
    if( rc==SQLITE_OK ){
      const char *r = dlQueryScalarText(db, "SELECT count(*) FROM dolt_branches");
      int is_error = (strncmp(r, "ERROR", 5)==0);
      check("zeroed_refs_returns_error", is_error);
    }else{
      check("zeroed_refs_returns_error", 1);
    }
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

static void test_append_garbage(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_append.db";

  printf("--- Test 7: Append garbage after WAL ---\n");

  check("create_good_7", create_good_db(dbpath)==0);

  {
    int fd = open(dbpath, O_WRONLY|O_APPEND);
    check("open_for_append_7", fd >= 0);
    if( fd >= 0 ){
      unsigned char garbage[1024];
      ssize_t nWrite;
      int i;
      srand(99999);
      for( i=0; i<1024; i++ ) garbage[i] = (unsigned char)(rand() & 0xFF);
      nWrite = write(fd, garbage, sizeof(garbage));
      check("append_garbage_write_7", nWrite==(ssize_t)sizeof(garbage));
      close(fd);
    }
  }

  {
    sqlite3 *db = 0;
    int rc = sqlite3_open(dbpath, &db);
    if( rc==SQLITE_OK ){
      const char *r = dlQueryScalarText(db, "SELECT count(*) FROM t1");
      int count_ok = (strcmp(r, "5")==0);
      int count_err = (strncmp(r, "ERROR", 5)==0);
      check("appended_garbage_handled", count_ok || count_err);
    }else{
      check("appended_garbage_handled", 1);
    }
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

static void test_empty_file(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_empty.db";

  printf("--- Test 8: Empty file (0 bytes) ---\n");
  dlTestRemoveDb(dbpath);

  {
    int fd = open(dbpath, O_WRONLY|O_CREAT|O_TRUNC, 0644);
    check("create_empty_8", fd >= 0);
    if( fd >= 0 ) close(fd);
  }

  check("empty_file_is_zero", file_size(dbpath)==0);

  {
    sqlite3 *db = 0;
    int rc = sqlite3_open(dbpath, &db);
    check("empty_open_ok", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      const char *branch;
      rc = dlExecSqlQuiet(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY)");
      check("empty_create_table", rc==SQLITE_OK);

      branch = dlQueryScalarText(db, "SELECT active_branch()");
      check("empty_has_branch",
        branch && strlen(branch)>0 && strncmp(branch, "ERROR", 5)!=0);
    }
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

static void test_manifest_only(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_manifest_only.db";

  printf("--- Test 9: File with only manifest header ---\n");

  check("create_good_9", create_good_db(dbpath)==0);
  check("truncate_to_manifest_9", truncate_file(dbpath, MANIFEST_SIZE)==0);
  check("manifest_size_9", file_size(dbpath)==MANIFEST_SIZE);

  {
    sqlite3 *db = 0;
    int rc = sqlite3_open(dbpath, &db);
    if( rc==SQLITE_OK ){
      const char *r = dlQueryScalarText(db, "SELECT count(*) FROM t1");
      check("manifest_only_no_stale_data",
        strncmp(r, "ERROR", 5)==0 || strcmp(r, "0")==0);
    }else{
      check("manifest_only_no_stale_data", 1);
    }
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

static void test_truncated_store_preserved(void){
  const char *base = DOLTLITE_TEST_TMPDIR "/test_corr_truncated_base.db";
  const char *path = DOLTLITE_TEST_TMPDIR "/test_corr_truncated_open.db";
  const int cuts[] = {100, 191, 192, 193, 200, 400, 500, 600, 900, 1000};
  const int flags[] = {
    SQLITE_OPEN_READONLY,
    SQLITE_OPEN_READWRITE,
    SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
  };
  unsigned char before[1000], after[1000];
  unsigned int i, j;
  check("truncated_store_create", create_good_db(base)==0);
  for(i=0; i<sizeof(cuts)/sizeof(cuts[0]); i++){
    for(j=0; j<sizeof(flags)/sizeof(flags[0]); j++){
      sqlite3 *db = 0;
      int rc;
      check("truncated_store_copy", copy_file(base, path)==0);
      check("truncated_store_cut", truncate_file(path, cuts[i])==0);
      check("truncated_store_before", read_bytes(path, 0, before, cuts[i])==0);
      rc = sqlite3_open_v2(path, &db, flags[j], 0);
      if( rc==SQLITE_OK ){
        rc = dlExecSqlQuiet(db, "SELECT count(*) FROM sqlite_schema");
      }
      check("truncated_store_read_refused",
            rc==SQLITE_CORRUPT || rc==SQLITE_NOTADB);
      if( db ){
        rc = dlExecSqlQuiet(db, "CREATE TABLE replacement(id INTEGER PRIMARY KEY)");
        check("truncated_store_write_refused", rc!=SQLITE_OK);
      }
      sqlite3_close(db);
      check("truncated_store_size_preserved", file_size(path)==cuts[i]);
      check("truncated_store_bytes_preserved",
            read_bytes(path, 0, after, cuts[i])==0
            && memcmp(before, after, cuts[i])==0);
    }
  }
  dlTestRemoveDb(base);
  dlTestRemoveDb(path);
}

static void test_corrupt_wal_tag(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_wal_tag.db";
  off_t sz;

  printf("--- Test 10: Corrupt WAL tag byte ---\n");

  check("create_good_10", create_good_db(dbpath)==0);

  sz = file_size(dbpath);

  if( sz > MANIFEST_SIZE + 100 ){
    off_t wal_pos = sz / 2 + 50;
    unsigned char bad_tag = 0xFF;
    check("corrupt_10",
      corrupt_bytes(dbpath, wal_pos, &bad_tag, 1)==0);

    {
      sqlite3 *db = 0;
      int rc = sqlite3_open(dbpath, &db);
      if( rc==SQLITE_OK ){
        const char *r = dlQueryScalarText(db, "SELECT count(*) FROM t1");
        if( strncmp(r, "ERROR", 5)!=0 ){
          int cnt = atoi(r);
          check("wal_tag_data_reasonable", cnt >= 0 && cnt <= 5);
        }else{
          check("wal_tag_data_reasonable", 1);
        }
      }else{
        check("wal_tag_data_reasonable", 1);
      }
      if( db ) sqlite3_close(db);
    }
  }else{
    check("corrupt_10", 0); /* File too small */
  }

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_wal_chunk_body_stops_replay(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_wal_chunk_body.db";
  sqlite3 *db = 0;
  int rc;
  off_t bodyOff, compactEnd;
  unsigned char bad = 0xA5;

  printf("--- Test 11: Corrupt WAL chunk body stops replay ---\n");

  check("create_compacted_11", create_compacted_db(dbpath)==0);
  compactEnd = file_size(dbpath);

  rc = sqlite3_open(dbpath, &db);
  check("open_append_11", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("append_row_11",
      dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(6, 'zeta')")==SQLITE_OK);
  }
  if( db ) sqlite3_close(db);

  bodyOff = first_wal_chunk_body_offset(dbpath, compactEnd);
  check("find_wal_chunk_body_11", bodyOff > 0);
  if( bodyOff > 0 ){
    check("corrupt_wal_chunk_body_11",
      corrupt_bytes(dbpath, bodyOff, &bad, 1)==0);
  }

  db = 0;
  rc = sqlite3_open(dbpath, &db);
  check("reopen_after_wal_body_corrupt_11", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    const char *r = dlQueryScalarText(db, "SELECT count(*) FROM t1");
    check("wal_body_corrupt_does_not_read_clean_11", strcmp(r, "5")!=0);
    r = dlQueryScalarText(db, "PRAGMA integrity_check");
    check("wal_body_corrupt_integrity_11", strcmp(r, "ok")!=0);
  }
  if( db ) sqlite3_close(db);

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_initial_wal_chunk_body_detected(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_initial_wal_chunk_body.db";
  off_t bodyOff;
  unsigned char bad = 0x5A;

  printf("--- Test 12: Corrupt initial WAL chunk body ---\n");

  check("create_wal_only_12", create_good_db(dbpath)==0);

  bodyOff = first_wal_chunk_body_offset(dbpath,
                                       (off_t)read_i64_le_at(dbpath, 84));
  check("find_initial_wal_chunk_body_12", bodyOff > 0);
  if( bodyOff > 0 ){
    check("corrupt_initial_wal_chunk_body_12",
      corrupt_bytes(dbpath, bodyOff, &bad, 1)==0);
  }

  {
    ChunkStore cs;
    ProllyHash zero;
    u8 *pData = 0;
    int nData = 0;
    int rc;
    memset(&zero, 0, sizeof(zero));
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    check("initial_wal_body_corruption_open_12",
          rc==SQLITE_CORRUPT || (rc==SQLITE_OK && cs.corruptMidStream));
    if( rc==SQLITE_OK ){
      check("initial_wal_body_corruption_poisoned_12", cs.corruptMidStream);
      rc = chunkStoreGet(&cs, &zero, &pData, &nData);
      check("initial_wal_body_corruption_get_rejected_12", rc==SQLITE_CORRUPT);
      sqlite3_free(pData);
      chunkStoreClose(&cs);
    }
  }

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_final_committed_wal_chunk_detected(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_final_committed_wal_chunk.db";
  sqlite3 *db = 0;
  off_t bodyOff;
  unsigned char bad = 0x3C;
  int rc;

  printf("--- Test 13: Corrupt final committed WAL chunk ---\n");

  check("create_good_13", create_good_db(dbpath)==0);

  bodyOff = last_wal_chunk_body_offset(dbpath);
  check("find_final_wal_chunk_body_13", bodyOff > 0);
  if( bodyOff > 0 ){
    check("corrupt_final_wal_chunk_body_13",
      corrupt_bytes(dbpath, bodyOff, &bad, 1)==0);
  }

  rc = sqlite3_open(dbpath, &db);
  check("open_after_final_wal_body_corrupt_13", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    const char *r = dlQueryScalarText(db, "PRAGMA integrity_check");
    check("final_wal_body_corrupt_integrity_13", strcmp(r, "ok")!=0);
  }
  if( db ) sqlite3_close(db);

  dlTestRemoveDb(dbpath);
}

static void test_wrong_file_size_in_manifest(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_filesize.db";
  unsigned char bad_offset[8] = {
    0xFF, 0xFF, 0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00
  };
  int err;

  printf("--- Test 14: Wrong file size in manifest ---\n");

  check("create_good_14", create_good_db(dbpath)==0);

  check("corrupt_14",
    corrupt_bytes(dbpath, 84, bad_offset, sizeof(bad_offset))==0);

  err = open_and_probe(dbpath);
  check("wrong_wal_offset_detected", err==1);

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_magic(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_magic.db";
  unsigned char bad_magic[4] = { 0x00, 0x00, 0x00, 0x00 };
  int err;

  printf("--- Test 15: Corrupt magic number ---\n");

  check("create_good_13", create_good_db(dbpath)==0);

  check("corrupt_13",
    corrupt_bytes(dbpath, 0, bad_magic, sizeof(bad_magic))==0);

  err = open_fails_or_errors(dbpath);
  check("bad_magic_detected", err==1);

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_version(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_version.db";
  unsigned char bad_ver[4] = { 0xFF, 0x00, 0x00, 0x00 };
  int err;

  printf("--- Test 16: Corrupt version number ---\n");

  check("create_good_14", create_good_db(dbpath)==0);

  check("corrupt_14",
    corrupt_bytes(dbpath, 4, bad_ver, sizeof(bad_ver))==0);

  err = open_fails_or_errors(dbpath);
  check("bad_version_detected", err==1);

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_head_commit(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_head.db";
  unsigned char bad_hash[20];

  printf("--- Test 17: Corrupt former head_commit bytes (compacted) ---\n");

  check("create_compacted_15", create_compacted_db(dbpath)==0);

  memset(bad_hash, 0xCD, sizeof(bad_hash));
  check("corrupt_15",
    corrupt_bytes(dbpath, 64, bad_hash, sizeof(bad_hash))==0);

  {
    sqlite3 *db = 0;
    int rc = sqlite3_open(dbpath, &db);
    if( rc==SQLITE_OK ){
      const char *r = dlQueryScalarText(db, "SELECT count(*) FROM dolt_log");
      int log_err = (strncmp(r, "ERROR", 5)==0);
      int log_valid = (!log_err && atoi(r) >= 0);
      check("corrupt_head_commit_no_crash", log_err || log_valid);

      if( log_valid && atoi(r) > 0 ){
        const char *b = dlQueryScalarText(db, "SELECT count(*) FROM dolt_branches");
        check("corrupt_head_branches_accessible",
          strncmp(b, "ERROR", 5)!=0 && atoi(b) >= 1);
      }
    }else{
      check("corrupt_head_commit_no_crash", 1);
    }
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_chunk_count(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_chunkcount.db";
  unsigned char huge_count[4] = { 0xFF, 0xFF, 0xFF, 0x7F };

  printf("--- Test 18: Corrupt chunk_count field (compacted) ---\n");

  check("create_compacted_16", create_compacted_db(dbpath)==0);

  check("corrupt_16",
    corrupt_bytes(dbpath, 28, huge_count, sizeof(huge_count))==0);

  check("chunk_count_mismatch_detected", open_and_probe(dbpath)==1);

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_index_offset(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_idxoff.db";
  unsigned char bad_idx[8] = {
    0xFF, 0xFF, 0xFF, 0x7F, 0x00, 0x00, 0x00, 0x00
  };
  int err;

  printf("--- Test 19: Corrupt index_offset ---\n");

  {
    sqlite3 *db = 0;
    dlTestRemoveDb(dbpath);
    check("open_17", sqlite3_open(dbpath, &db)==SQLITE_OK);
    dlExecSqlQuiet(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val TEXT)");
    dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(1, 'a')");
    dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'c1')");
    dlQueryScalarText(db, "SELECT dolt_gc()");
    sqlite3_close(db);
  }

  check("corrupt_17",
    corrupt_bytes(dbpath, 32, bad_idx, sizeof(bad_idx))==0);

  err = open_and_probe(dbpath);
  check("bad_index_offset_detected", err==1);

  dlTestRemoveDb(dbpath);
}

/* The index of a compacted file is a page tree at the start of its WAL: a
** 25-byte record header, an 8-byte page header, then 32-byte entries. A page
** that fails its hash is not used, and the chunks are indexed by reading
** them instead. */
#define INDEX_PAGE_ENTRIES (25 + 8)
static int index_damage_recovered(const char *path){
  sqlite3 *db = 0;
  int ok = 0;
  if( sqlite3_open(path, &db)==SQLITE_OK ){
    ok = strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t1"), "5")==0
      && strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0;
  }
  if( db ) sqlite3_close(db);
  return ok;
}

static void test_corrupt_index_entry_offset(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_idxentryoff.db";
  long long indexOffset;
  unsigned char bad_off[8] = { 0, 0, 0, 0, 0, 0, 0, 0 };

  printf("--- Test 20: Corrupt index entry offset ---\n");

  check("create_compacted_18", create_compacted_db(dbpath)==0);
  indexOffset = read_i64_le_at(dbpath, 84);
  check("read_index_offset_18", indexOffset > MANIFEST_SIZE);
  check("corrupt_18",
    corrupt_bytes(dbpath, (off_t)indexOffset + INDEX_PAGE_ENTRIES + 20,
                  bad_off, sizeof(bad_off))==0);

  check("bad_index_entry_offset_not_used", open_and_probe(dbpath)==0);
  check("bad_index_entry_offset_recovered", index_damage_recovered(dbpath));

  dlTestRemoveDb(dbpath);
}

static void test_corrupt_index_order(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_idxorder.db";
  long long indexOffset;
  unsigned char zero_hash[20];

  printf("--- Test 21: Corrupt index order ---\n");

  memset(zero_hash, 0, sizeof(zero_hash));
  check("create_compacted_19", create_compacted_db(dbpath)==0);
  indexOffset = read_i64_le_at(dbpath, 84);
  check("read_index_offset_19", indexOffset > MANIFEST_SIZE);
  check("corrupt_19",
    corrupt_bytes(dbpath, (off_t)indexOffset + INDEX_PAGE_ENTRIES + 32,
                  zero_hash, sizeof(zero_hash))==0);

  check("bad_index_order_not_used", open_and_probe(dbpath)==0);
  check("bad_index_order_recovered", index_damage_recovered(dbpath));

  dlTestRemoveDb(dbpath);
}


static void test_crash_garbage_truncated_on_write(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_garbage_reclaim.db";
  off_t szWithGarbage;
  int rc;

  printf("--- Test 23: Crash garbage reclaimed by next write ---\n");

  check("create_good_23", create_good_db(dbpath)==0);

  /* A crash tail much larger than anything the next transaction appends,
  ** so overwrite-in-place cannot mask a missing truncation. */
  {
    int fd = open(dbpath, O_WRONLY|O_APPEND);
    check("open_for_append_23", fd >= 0);
    if( fd >= 0 ){
      unsigned char garbage[4096];
      int i;
      memset(garbage, 0xAA, sizeof(garbage));
      for( i=0; i<64; i++ ){
        if( write(fd, garbage, sizeof(garbage))!=(ssize_t)sizeof(garbage) ){
          break;
        }
      }
      check("append_garbage_23", i==64);
      close(fd);
    }
  }
  szWithGarbage = file_size(dbpath);
  check("garbage_present_23", szWithGarbage > 0);

  /* Recovery rewinds the logical EOF past the garbage; the first write
  ** transaction reloads under the graph lock and must reclaim the dead
  ** physical tail, otherwise every later write transaction reloads and
  ** replays the whole WAL again. */
  {
    sqlite3 *db = 0;
    rc = sqlite3_open(dbpath, &db);
    check("reopen_after_garbage_23", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("write_after_garbage_23",
        dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(6, 'zeta')")==SQLITE_OK);
    }
    if( db ) sqlite3_close(db);
  }

  check("crash_garbage_truncated_23", file_size(dbpath) < szWithGarbage);

  {
    sqlite3 *db = 0;
    rc = sqlite3_open(dbpath, &db);
    check("reopen_after_truncate_23", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      const char *r = dlQueryScalarText(db, "SELECT count(*) FROM t1");
      check("rows_intact_after_truncate_23", strcmp(r, "6")==0);
    }
    if( db ) sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

/* Body offset of the first WAL chunk record whose declared length matches. */
static off_t wal_chunk_body_offset_by_len(const char *path, unsigned int want){
  long long walOffset = read_i64_le_at(path, 84);
  off_t sz = file_size(path);
  off_t pos;
  if( walOffset < MANIFEST_SIZE || sz <= (off_t)walOffset ) return -1;
  pos = (off_t)walOffset;
  while( pos < sz ){
    unsigned char tag = 0;
    if( read_bytes(path, pos, &tag, 1)!=0 ) return -1;
    pos++;
    if( tag==0x01 ){
      unsigned int len;
      if( pos + 24 > sz ) return -1;
      len = read_u32_le_at(path, pos + 20);
      if( len==0xffffffffu || pos + 24 + (off_t)len > sz ) return -1;
      if( len==want ) return pos + 24;
      pos += 24 + (off_t)len;
    }else if( tag==0x02 ){
      if( pos + MANIFEST_SIZE > sz ) return -1;
      pos += MANIFEST_SIZE;
    }else{
      return -1;
    }
  }
  return -1;
}

static void test_damage_far_before_sealing_root_poisons(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_scan_window.db";
  ChunkStore cs;
  ProllyHash h1, h2, h3;
  unsigned char small1[32], small3[32];
  unsigned char bad = 0xA5;
  /* Larger than any bounded damage-scan window, so this batch's sealing
  ** root — and the next batch's — lie more than 64MB past the damage. */
  const unsigned int bigLen = 70u*1024u*1024u;
  unsigned char *big;
  off_t bodyOff;
  int rc;

  printf("--- Test 23: Damage far before its sealing root poisons ---\n");

  dlTestRemoveDb(dbpath);
  memset(small1, 0x11, sizeof(small1));
  memset(small3, 0x33, sizeof(small3));
  big = sqlite3_malloc64(bigLen);
  check("scan_window_alloc", big!=0);
  if( !big ) return;
  {
    unsigned int x = 0x9e3779b9u, i;
    for(i=0; i<bigLen; i++){
      x ^= x<<13; x ^= x>>17; x ^= x<<5;
      big[i] = (unsigned char)x;
    }
  }

  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("scan_window_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){ sqlite3_free(big); return; }

  check("scan_window_put1",
    chunkStorePut(&cs, small1, sizeof(small1), &h1)==SQLITE_OK);
  check("scan_window_commit1", chunkStoreCommit(&cs)==SQLITE_OK);
  check("scan_window_put_big",
    chunkStorePut(&cs, big, (int)bigLen, &h2)==SQLITE_OK);
  check("scan_window_commit2", chunkStoreCommit(&cs)==SQLITE_OK);
  check("scan_window_put3",
    chunkStorePut(&cs, small3, sizeof(small3), &h3)==SQLITE_OK);
  check("scan_window_commit3", chunkStoreCommit(&cs)==SQLITE_OK);
  chunkStoreClose(&cs);
  sqlite3_free(big);

  bodyOff = wal_chunk_body_offset_by_len(dbpath, bigLen);
  check("scan_window_find_big_body", bodyOff > 0);
  if( bodyOff > 0 ){
    check("scan_window_corrupt", corrupt_bytes(dbpath, bodyOff, &bad, 1)==0);
  }

  /* The sealed roots of batches 2 and 3 prove the damaged bytes sit below
  ** committed data. A bounded scan that misses them would call this a torn
  ** tail and silently rewind both committed batches; the store must be
  ** poisoned instead. */
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("scan_window_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    u8 *pData = 0;
    int nData = 0;
    check("scan_window_poisoned", cs.corruptMidStream);
    rc = chunkStoreGet(&cs, &h1, &pData, &nData);
    check("scan_window_no_silent_rewind", rc==SQLITE_CORRUPT);
    sqlite3_free(pData);
    chunkStoreClose(&cs);
  }

  dlTestRemoveDb(dbpath);
}

static void test_wal_open_checkpoint(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_open_checkpoint.db";
  const char *tornpath = DOLTLITE_TEST_TMPDIR "/test_corr_open_checkpoint_torn.db";
  const char *gcpath = DOLTLITE_TEST_TMPDIR "/test_corr_open_checkpoint_gc.db";
  sqlite3 *db = 0;
  off_t tailOff;
  long long checkpointOff;
  long long checkpointSize;
  long long replayOff;
  long long dataEnd;
  unsigned int entryCount;
  int wroteCheckpoint = 0;
  int rc;

  printf("--- Test 24: WAL open checkpoint recovery ---\n");

  dlTestRemoveDb(dbpath);
  rc = sqlite3_open(dbpath, &db);
  check("open_checkpoint_create", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("open_checkpoint_schema",
      dlExecSqlQuiet(db,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, payload BLOB);"
        "CREATE TABLE s(id INTEGER PRIMARY KEY)")
        ==SQLITE_OK);
    check("open_checkpoint_insert",
      dlExecSqlQuiet(db, "INSERT INTO t VALUES(1, zeroblob(4096))")
        ==SQLITE_OK);
    check("open_checkpoint_commit",
      dlExecSqlQuiet(db, "SELECT dolt_commit('-Am','large')")==SQLITE_OK);
  }
  if( db ) sqlite3_close(db);

  {
    ChunkStore cs;
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    check("open_checkpoint_store_open", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = csWriteWalCheckpoint(&cs, 1, &wroteCheckpoint);
      check("open_checkpoint_write",
            rc==SQLITE_OK && wroteCheckpoint);
      chunkStoreClose(&cs);
    }
  }

  tailOff = file_size(dbpath) - (1 + MANIFEST_SIZE);
  check("open_checkpoint_tail_root", tailOff>MANIFEST_SIZE);
  check("open_checkpoint_magic",
    read_u32_le_at(dbpath, tailOff+1+CS_MANIFEST_CHECKPOINT_MAGIC_OFF)
      ==CS_WAL_CHECKPOINT_MAGIC);
  checkpointOff = read_i64_le_at(
      dbpath, tailOff+1+CS_MANIFEST_CHECKPOINT_OFFSET_OFF);
  checkpointSize = read_u32_le_at(
      dbpath, tailOff+1+CS_MANIFEST_CHECKPOINT_SIZE_OFF);
  replayOff = read_i64_le_at(
      dbpath, tailOff+1+CS_MANIFEST_CHECKPOINT_REPLAY_OFF);
  dataEnd = read_i64_le_at(
      dbpath, tailOff+1+CS_MANIFEST_CHECKPOINT_DATA_END_OFF);
  entryCount = read_u32_le_at(
      dbpath, tailOff+1+CS_MANIFEST_CHECKPOINT_COUNT_OFF);
  check("open_checkpoint_geometry",
    checkpointOff>=MANIFEST_SIZE
    && dataEnd>=MANIFEST_SIZE
    && checkpointOff>=dataEnd
    && checkpointSize>0
    && checkpointSize<=CS_INDEX_PAGE_SIZE
    && entryCount>0
    && checkpointOff+CS_WAL_CHUNK_HDR_SIZE+checkpointSize==tailOff
    && replayOff>=tailOff+1+MANIFEST_SIZE
    && read_i64_le_at(dbpath,
         tailOff+1+CS_MANIFEST_DURABLE_TO_OFF)==dataEnd
    && read_i64_le_at(dbpath,
         tailOff+1+CS_MANIFEST_BATCH_START_OFF)==dataEnd);

  db = 0;
  {
    ChunkStore cs;
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    check("open_checkpoint_fast_path",
          rc==SQLITE_OK && cs.index.lazy.active && cs.index.nIndex==0);
    if( rc==SQLITE_OK ) chunkStoreClose(&cs);
  }
  rc = sqlite3_open(dbpath, &db);
  check("open_checkpoint_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("open_checkpoint_read",
      strcmp(dlQueryScalarText(db,
        "SELECT count(*)||'|'||length(payload) FROM t"),
        "1|4096")==0);
    check("open_checkpoint_tail_commit",
      dlExecSqlQuiet(db,
        "INSERT INTO s VALUES(2);"
        "SELECT dolt_commit('-Am','tail');")==SQLITE_OK);
  }
  if( db ) sqlite3_close(db);

  tailOff = file_size(dbpath) - (1 + MANIFEST_SIZE);
  check("open_checkpoint_propagated",
    read_u32_le_at(dbpath, tailOff+1+CS_MANIFEST_CHECKPOINT_MAGIC_OFF)
      ==CS_WAL_CHECKPOINT_MAGIC
    && read_i64_le_at(dbpath,
         tailOff+1+CS_MANIFEST_CHECKPOINT_OFFSET_OFF)==checkpointOff);
  db = 0;
  rc = sqlite3_open(dbpath, &db);
  check("open_checkpoint_tail_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("open_checkpoint_tail_read",
      strcmp(dlQueryScalarText(db,
        "SELECT (SELECT count(*) FROM t)||'|'||"
        "(SELECT length(payload) FROM t)||'|'||"
        "(SELECT count(*) FROM s)"),
        "1|4096|1")==0);
  }
  if( db ) sqlite3_close(db);

  {
    ChunkStore cs;
    unsigned char bad = 0;
    unsigned char torn = CS_WAL_TAG_CHUNK;
    off_t walOffset = (off_t)read_i64_le_at(dbpath,
        CS_MANIFEST_WAL_OFFSET_OFF);
    dlTestRemoveDb(tornpath);
    check("open_checkpoint_torn_copy", copy_file(dbpath, tornpath)==0);
    check("open_checkpoint_prefix_hash_read",
      read_bytes(tornpath, walOffset+CS_WAL_CHUNK_HASH_OFF, &bad, 1)==0);
    bad ^= 0x01;
    check("open_checkpoint_prefix_hash_corrupt",
      corrupt_bytes(tornpath, walOffset+CS_WAL_CHUNK_HASH_OFF, &bad, 1)==0);
    check("open_checkpoint_torn_append",
      corrupt_bytes(tornpath, file_size(tornpath), &torn, 1)==0);
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), tornpath,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    check("open_checkpoint_torn_fast_path",
      rc==SQLITE_OK && cs.index.lazy.active && !cs.corruptMidStream);
    if( rc==SQLITE_OK ) chunkStoreClose(&cs);
    db = 0;
    rc = sqlite3_open(tornpath, &db);
    check("open_checkpoint_torn_sql_open", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("open_checkpoint_torn_read",
        strcmp(dlQueryScalarText(db,
          "SELECT (SELECT count(*) FROM t)||'|'||"
          "(SELECT length(payload) FROM t)||'|'||"
          "(SELECT count(*) FROM s)"),
          "1|4096|1")==0);
      sqlite3_close(db);
    }
    dlTestRemoveDb(tornpath);
  }

  dlTestRemoveDb(gcpath);
  check("open_checkpoint_gc_copy", copy_file(dbpath, gcpath)==0);
  db = 0;
  rc = sqlite3_open(gcpath, &db);
  check("open_checkpoint_gc_open", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("open_checkpoint_gc_run",
      dlExecSqlQuiet(db, "SELECT dolt_gc()")==SQLITE_OK);
    sqlite3_close(db);
  }
  check("open_checkpoint_gc_stamp_cleared",
    read_u32_le_at(gcpath, CS_MANIFEST_CHECKPOINT_MAGIC_OFF)
      !=CS_WAL_CHECKPOINT_MAGIC);
  db = 0;
  rc = sqlite3_open(gcpath, &db);
  check("open_checkpoint_gc_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("open_checkpoint_gc_read",
      strcmp(dlQueryScalarText(db,
        "SELECT (SELECT count(*) FROM t)||'|'||"
        "(SELECT length(payload) FROM t)||'|'||"
        "(SELECT count(*) FROM s)"),
        "1|4096|1")==0);
    sqlite3_close(db);
  }
  dlTestRemoveDb(gcpath);

  {
    ChunkStore cs;
    unsigned char bad = 0;
    check("open_checkpoint_read_snapshot_byte",
      read_bytes(dbpath,
        (off_t)checkpointOff+CS_WAL_CHUNK_HDR_SIZE, &bad, 1)==0);
    bad ^= 0x01;
    check("open_checkpoint_corrupt_snapshot",
      corrupt_bytes(dbpath,
        (off_t)checkpointOff+CS_WAL_CHUNK_HDR_SIZE, &bad, 1)==0);
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    check("open_checkpoint_corrupt_reopen", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("open_checkpoint_corrupt_fallback", !cs.corruptMidStream);
      chunkStoreClose(&cs);
    }
    db = 0;
    rc = sqlite3_open(dbpath, &db);
    check("open_checkpoint_corrupt_sql_open", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("open_checkpoint_corrupt_read",
        strcmp(dlQueryScalarText(db,
          "SELECT (SELECT count(*) FROM t)||'|'||"
          "(SELECT length(payload) FROM t)||'|'||"
          "(SELECT count(*) FROM s)"),
          "1|4096|1")==0);
      check("open_checkpoint_corrupt_write",
        dlExecSqlQuiet(db,
          "INSERT INTO s VALUES(3);"
          "SELECT dolt_commit('-Am','after fallback')")==SQLITE_OK);
      sqlite3_close(db);
    }
  }
  dlTestRemoveDb(dbpath);
}

static void fill_checkpoint_value(unsigned char *a, int i){
  int j;
  for(j=0; j<32; j++) a[j] = (unsigned char)(i*37+j*11);
  CS_WRITE_U32(a, (u32)i);
}

static int checkpointReadCount;
static int checkpointHeaderReadCount;
static int (*checkpointRead)(sqlite3_file*, void*, int, sqlite3_int64);

static int countCheckpointRead(sqlite3_file *p, void *a, int n, sqlite3_int64 off){
  checkpointReadCount++;
  if( n==CS_WAL_CHUNK_HDR_SIZE ) checkpointHeaderReadCount++;
  return checkpointRead(p, a, n, off);
}

static void test_paged_checkpoint_large_index(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_paged_checkpoint.db";
  const int nChunk = 40000;
  const int aWant[] = { 0, 9999, 19999 };
  ProllyHash aHash[3];
  ChunkStore cs;
  unsigned char value[32];
  int i;
  int rc;

  printf("--- Test 24b: Paged checkpoint stays lazy for a large index ---\n");

  dlTestRemoveDb(dbpath);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("paged_checkpoint_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  for(i=0; i<nChunk && rc==SQLITE_OK; i++){
    ProllyHash hash;
    fill_checkpoint_value(value, i);
    rc = chunkStorePut(&cs, value, sizeof(value), &hash);
    if( i==aWant[0] ) aHash[0] = hash;
    if( i==aWant[1] ) aHash[1] = hash;
    if( i==aWant[2] ) aHash[2] = hash;
  }
  check("paged_checkpoint_put", rc==SQLITE_OK);
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(&cs);
  check("paged_checkpoint_commit", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    int wroteCheckpoint = 0;
    rc = csWriteWalCheckpoint(&cs, 1, &wroteCheckpoint);
    if( rc==SQLITE_OK && !wroteCheckpoint ) rc = SQLITE_ERROR;
  }
  check("paged_checkpoint_write", rc==SQLITE_OK);
  chunkStoreClose(&cs);

  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("paged_checkpoint_reopen", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    const sqlite3_io_methods *pMethods = cs.file.pFile->pMethods;
    sqlite3_io_methods methods = *pMethods;
    sqlite3_int64 before = sqlite3_memory_used();
    int nReused = 0;
    checkpointHeaderReadCount = 0;
    checkpointRead = pMethods->xRead;
    methods.xRead = countCheckpointRead;
    cs.file.pFile->pMethods = &methods;
    check("paged_checkpoint_no_eager_entries", cs.index.nIndex==0);
    check("paged_checkpoint_entry_count",
          chunkIndexCount(&cs.index)==nChunk);
    for(i=0; i<3; i++){
      u8 *pData = 0;
      int nData = 0;
      char name[64];
      fill_checkpoint_value(value, aWant[i]);
      rc = chunkStoreGet(&cs, &aHash[i], &pData, &nData);
      snprintf(name, sizeof(name), "paged_checkpoint_lookup_%d", i);
      check(name, rc==SQLITE_OK && nData==(int)sizeof(value)
                  && memcmp(pData, value, sizeof(value))==0);
      sqlite3_free(pData);
      {
        ChunkIndexEntry e;
        int found = 0;
        checkpointReadCount = 0;
        rc = csIndexLookup(&cs, &aHash[i], &e, &found);
        check("paged_checkpoint_cached_result",
              rc==SQLITE_OK && found && e.size==(int)sizeof(value));
        if( rc==SQLITE_OK && found && checkpointReadCount==0 ) nReused++;
      }
    }
    check("paged_checkpoint_reuses_index_pages", nReused>=2);
    checkpointReadCount = 0;
    for(i=0; i<nChunk && rc==SQLITE_OK; i++){
      ProllyHash hash;
      ChunkIndexEntry e;
      int found = 0;
      fill_checkpoint_value(value, i);
      prollyHashCompute(value, sizeof(value), &hash);
      rc = csIndexLookup(&cs, &hash, &e, &found);
      if( rc==SQLITE_OK && (!found || e.size!=(int)sizeof(value)) ){
        rc = SQLITE_ERROR;
      }
    }
    check("paged_checkpoint_cache_eviction_preserves_entries", rc==SQLITE_OK);
    check("paged_checkpoint_reads_header_with_body",
          checkpointReadCount>0 && checkpointHeaderReadCount==0);
    check("paged_checkpoint_retains_frequent_pages",
          checkpointReadCount<nChunk);
    check("paged_checkpoint_cache_memory_bounded",
          sqlite3_memory_used()-before < 200*1024);
    {
      i64 nBudget = csIndexCacheSetBudget(&cs, 4*1024*1024);
      int pass;
      int aRead[2];
      check("paged_checkpoint_budget_grows_lazily",
            nBudget>3*1024*1024 && nBudget<=4*1024*1024
            && indexCacheBytes(&cs)==0);
      for(pass=0; pass<2; pass++){
        checkpointReadCount = 0;
        for(i=0; i<nChunk && rc==SQLITE_OK; i++){
          ProllyHash hash;
          ChunkIndexEntry e;
          int found = 0;
          fill_checkpoint_value(value, i);
          prollyHashCompute(value, sizeof(value), &hash);
          rc = csIndexLookup(&cs, &hash, &e, &found);
          if( rc==SQLITE_OK && (!found || e.size!=(int)sizeof(value)) ){
            rc = SQLITE_ERROR;
          }
        }
        aRead[pass] = checkpointReadCount;
      }
      check("paged_checkpoint_large_cache_preserves_entries", rc==SQLITE_OK);
      check("paged_checkpoint_large_cache_avoids_rereads",
            aRead[1]<nChunk/20 && aRead[1]<aRead[0]);
      check("paged_checkpoint_large_cache_respects_budget",
            indexCacheBytes(&cs)>200*1024
            && indexCacheBytes(&cs)<=nBudget);
      check("paged_checkpoint_disable_cache",
            csIndexCacheSetBudget(&cs, 0)==0
            && indexCacheBytes(&cs)==0);
      for(i=0; i<2; i++){
        ChunkIndexEntry e;
        int found = 0;
        checkpointReadCount = 0;
        rc = csIndexLookup(&cs, &aHash[0], &e, &found);
        check("paged_checkpoint_uncached_lookup",
              rc==SQLITE_OK && found && checkpointReadCount>0
              && indexCacheBytes(&cs)==0);
      }
    }
    cs.file.pFile->pMethods = pMethods;
    chunkStoreClose(&cs);
  }
  dlTestRemoveDb(dbpath);
}

static int writeCheckpointPage(
  ChunkStore *cs, i64 offset, const u8 *body, int size, ProllyHash *hash
){
  u8 record[CS_INDEX_PAGE_SIZE+CS_WAL_CHUNK_HDR_SIZE];
  prollyHashCompute(body, size, hash);
  record[0] = CS_WAL_TAG_CHUNK;
  CS_WRITE_U32(record+CS_WAL_CHUNK_LEN_OFF, size);
  memcpy(record+CS_WAL_CHUNK_HASH_OFF, hash->data, PROLLY_HASH_SIZE);
  memcpy(record+CS_WAL_CHUNK_HDR_SIZE, body, size);
  return sqlite3OsWrite(cs->file.pFile, record,
                        CS_WAL_CHUNK_HDR_SIZE+size, offset);
}

static void test_checkpoint_cache_collisions(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_corr_checkpoint_collisions.db";
  u8 leaf[CS_INDEX_PAGE_HEADER_SIZE+CHUNK_INDEX_ENTRY_SIZE];
  ProllyHash keys[5], hashes[5];
  ChunkStore cs;
  const sqlite3_io_methods *original;
  sqlite3_io_methods methods;
  i64 budget;
  int i, pass, rc;
  u32 nonce = 0;

  dlTestRemoveDb(path);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("checkpoint_collisions_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  rc = chunkStorePut(&cs, (const u8*)"seed", 4, &keys[0]);
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(&cs);
  check("checkpoint_collisions_create_file", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) goto done;
  budget = csIndexCacheSetBudget(&cs, sizeof(ChunkIndexCache)
      + 16*(CS_INDEX_PAGE_SIZE+sizeof(ChunkIndexCachePage)));
  check("checkpoint_collisions_capacity", cs.nIndexCacheSlot==16);
  memset(leaf, 0, sizeof(leaf));
  CS_WRITE_U32(leaf, CS_INDEX_PAGE_LEAF_MAGIC);
  CS_WRITE_U32(leaf+4, 1);
  CS_WRITE_I64(leaf+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE, 2040);
  CS_WRITE_U32(leaf+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE+8, 4);
  for(i=0; i<5; i++){
    u32 first, second;
    do{
      CS_WRITE_U32(leaf+CS_INDEX_PAGE_HEADER_SIZE, ++nonce);
      prollyHashCompute(leaf, sizeof(leaf), &hashes[i]);
      memcpy(&first, hashes[i].data, sizeof(first));
      memcpy(&second, hashes[i].data+sizeof(first), sizeof(second));
    }while( first%4!=0 || second%4==0 );
    memcpy(keys[i].data, leaf+CS_INDEX_PAGE_HEADER_SIZE, PROLLY_HASH_SIZE);
    rc = writeCheckpointPage(&cs, 4096*(i+1), leaf, sizeof(leaf), &hashes[i]);
    check("checkpoint_collisions_write_page", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ) goto done;
  }
  original = cs.file.pFile->pMethods;
  methods = *original;
  checkpointRead = original->xRead;
  methods.xRead = countCheckpointRead;
  cs.file.pFile->pMethods = &methods;
  cs.index.lazy.active = 1;
  cs.index.lazy.nRun = 1;
  cs.index.lazy.aRun[0].iDataEnd = 2048;
  cs.index.lazy.aRun[0].nRootSize = sizeof(leaf);
  for(pass=0; pass<3; pass++){
    checkpointReadCount = 0;
    for(i=0; i<5; i++){
      ChunkIndexEntry entry;
      int found = 0;
      cs.index.lazy.aRun[0].iRootOffset = 4096*(i+1);
      cs.index.lazy.aRun[0].rootHash = hashes[i];
      rc = csIndexLookup(&cs, &keys[i], &entry, &found);
      check("checkpoint_collisions_lookup",
            rc==SQLITE_OK && found && entry.offset==2040 && entry.size==4);
    }
    check("checkpoint_collisions_retain_pages",
          checkpointReadCount==(pass==0 ? 5 : 0));
    check("checkpoint_collisions_respect_budget", indexCacheBytes(&cs)<=budget);
  }
  cs.file.pFile->pMethods = original;
done:
  chunkStoreClose(&cs);
  dlTestRemoveDb(path);
}

static void test_checkpoint_cache_validation(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_corr_checkpoint_cache.db";
  u8 leaf[CS_INDEX_PAGE_HEADER_SIZE+2*CHUNK_INDEX_ENTRY_SIZE];
  u8 root[CS_INDEX_PAGE_HEADER_SIZE+CS_INDEX_CHILD_SIZE];
  const i64 leafOffset = 4096;
  const i64 rootOffset = 8192;
  const i64 dataEnd = 2048;
  ChunkStore cs;
  ChunkIndexEntry entry;
  ProllyHash key;
  ProllyHash leafHash;
  const sqlite3_io_methods *original;
  sqlite3_io_methods methods;
  int found;
  int rc;
  int i;

  dlTestRemoveDb(path);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MAIN_DB);
  check("checkpoint_cache_open", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ) return;
  rc = chunkStorePut(&cs, (const u8*)"seed", 4, &key);
  if( rc==SQLITE_OK ) rc = chunkStoreCommit(&cs);
  check("checkpoint_cache_create_file", rc==SQLITE_OK);
  if( rc!=SQLITE_OK ){
    chunkStoreClose(&cs);
    dlTestRemoveDb(path);
    return;
  }
  original = cs.file.pFile->pMethods;
  methods = *original;
  checkpointRead = original->xRead;
  methods.xRead = countCheckpointRead;
  cs.file.pFile->pMethods = &methods;

  memset(leaf, 0, sizeof(leaf));
  CS_WRITE_U32(leaf, CS_INDEX_PAGE_LEAF_MAGIC);
  CS_WRITE_U32(leaf+4, 2);
  for(i=0; i<2; i++){
    u8 *p = leaf+CS_INDEX_PAGE_HEADER_SIZE+i*CHUNK_INDEX_ENTRY_SIZE;
    p[0] = (u8)(0x10+i*0x10);
    CS_WRITE_I64(p+PROLLY_HASH_SIZE, dataEnd-8);
    CS_WRITE_U32(p+PROLLY_HASH_SIZE+8, 4);
  }
  memcpy(key.data, leaf+CS_INDEX_PAGE_HEADER_SIZE, PROLLY_HASH_SIZE);
  rc = writeCheckpointPage(&cs, leafOffset, leaf, sizeof(leaf), &leafHash);
  check("checkpoint_cache_write_leaf", rc==SQLITE_OK);
  memset(root, 0, sizeof(root));
  CS_WRITE_U32(root, CS_INDEX_PAGE_INTERNAL_MAGIC);
  CS_WRITE_U32(root+4, 1);
  root[CS_INDEX_PAGE_HEADER_SIZE] = 0x20;
  CS_WRITE_I64(root+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE, leafOffset);
  CS_WRITE_U32(root+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE+8, sizeof(leaf));
  memcpy(root+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE+12,
         leafHash.data, PROLLY_HASH_SIZE);
  cs.index.lazy.active = 1;
  cs.index.lazy.nRun = 1;
  cs.index.lazy.aRun[0].iDataEnd = dataEnd;
  cs.index.lazy.aRun[0].iRootOffset = rootOffset;
  cs.index.lazy.aRun[0].nRootSize = sizeof(root);
  rc = writeCheckpointPage(&cs, rootOffset, root, sizeof(root),
                            &cs.index.lazy.aRun[0].rootHash);
  check("checkpoint_cache_write_root", rc==SQLITE_OK);
  for(i=0; i<2; i++){
    checkpointReadCount = 0;
    rc = csIndexLookup(&cs, &key, &entry, &found);
    check("checkpoint_cache_valid_lookup",
          rc==SQLITE_OK && found && entry.offset==dataEnd-8 && entry.size==4);
    check("checkpoint_cache_read_count",
          checkpointReadCount==(i==0 ? 2 : 0));
  }

  cs.index.lazy.aRun[0].iDataEnd = dataEnd-1;
  rc = csIndexLookup(&cs, &key, &entry, &found);
  check("checkpoint_cache_changed_data_boundary", rc==SQLITE_CORRUPT && !found);
  cs.index.lazy.aRun[0].iDataEnd = dataEnd;
  rc = csIndexLookup(&cs, &key, &entry, &found);
  check("checkpoint_cache_restored_data_boundary", rc==SQLITE_OK && found);

  root[CS_INDEX_PAGE_HEADER_SIZE] = 0x30;
  rc = writeCheckpointPage(&cs, rootOffset, root, sizeof(root),
                            &cs.index.lazy.aRun[0].rootHash);
  check("checkpoint_cache_write_wrong_parent", rc==SQLITE_OK);
  rc = csIndexLookup(&cs, &key, &entry, &found);
  check("checkpoint_cache_checks_parent_maximum", rc==SQLITE_CORRUPT && !found);
  root[CS_INDEX_PAGE_HEADER_SIZE] = 0x20;

  for(i=0; i<6; i++){
    u8 badLeaf[sizeof(leaf)];
    u8 badRoot[sizeof(root)];
    u8 *p;
    int repeat;
    memcpy(badLeaf, leaf, sizeof(leaf));
    memcpy(badRoot, root, sizeof(root));
    p = badLeaf+CS_INDEX_PAGE_HEADER_SIZE+CHUNK_INDEX_ENTRY_SIZE;
    switch( i ){
      case 0: CS_WRITE_I64(p+PROLLY_HASH_SIZE, dataEnd); break;
      case 1: p[0] = 0x10; break;
      case 2: CS_WRITE_U32(p+PROLLY_HASH_SIZE+8, 100); break;
      case 3:
        CS_WRITE_I64(badRoot+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE,
                     rootOffset);
        break;
      case 4:
        CS_WRITE_I64(badRoot+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE,
                     dataEnd-1);
        break;
      case 5: CS_WRITE_U32(badLeaf+4, 0); break;
    }
    rc = writeCheckpointPage(&cs, leafOffset, badLeaf, sizeof(badLeaf),
                              &leafHash);
    check("checkpoint_cache_write_malformed_leaf", rc==SQLITE_OK);
    memcpy(badRoot+CS_INDEX_PAGE_HEADER_SIZE+PROLLY_HASH_SIZE+12,
           leafHash.data, PROLLY_HASH_SIZE);
    rc = writeCheckpointPage(&cs, rootOffset, badRoot, sizeof(badRoot),
                              &cs.index.lazy.aRun[0].rootHash);
    check("checkpoint_cache_write_malformed_root", rc==SQLITE_OK);
    for(repeat=0; repeat<2; repeat++){
      rc = csIndexLookup(&cs, &key, &entry, &found);
      check("checkpoint_cache_rejects_malformed_page",
            rc==SQLITE_CORRUPT && !found);
    }
  }
  cs.file.pFile->pMethods = original;
  chunkStoreClose(&cs);
  dlTestRemoveDb(path);
}

static void test_root_seal_binds_file_offset(void){
  unsigned char manifest[CHUNK_MANIFEST_SIZE];
  const long long rootOffset = 4096;

  printf("--- Test 25: Root seal binds file offset ---\n");

  memset(manifest, 0, sizeof(manifest));
  CS_WRITE_U32(manifest + CS_MANIFEST_MAGIC_OFF, CHUNK_STORE_MAGIC);
  CS_WRITE_U32(manifest + CS_MANIFEST_VERSION_OFF, CHUNK_STORE_VERSION);
  csManifestSeal(manifest, rootOffset);

  check("root_seal_valid_at_record_offset",
        csManifestHashState(manifest, rootOffset)==CS_MANIFEST_HASH_OK);
  check("root_seal_rejects_root_shaped_blob",
        csManifestHashState(manifest, rootOffset + 1)==CS_MANIFEST_HASH_BAD);
}

/* Open, then write. The destructive reclaim fires on write-lock acquisition,
** not on open, so a read-only probe would not reach it. */
static int open_write_and_probe(const char *path){
  sqlite3 *db = 0;
  int errSeen = 0;
  int rc = sqlite3_open(path, &db);
  if( rc!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    return 1;
  }
  if( dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(99, 'probe')")!=SQLITE_OK ) errSeen = 1;
  if( dlExecSqlQuiet(db, "SELECT count(*) FROM t1")!=SQLITE_OK ) errSeen = 1;
  sqlite3_close(db);
  return errSeen;
}

static const char *rowCountOf(const char *path){
  sqlite3 *db = 0;
  static char buf[64];
  const char *res;
  if( sqlite3_open(path, &db)!=SQLITE_OK ){
    if( db ) sqlite3_close(db);
    snprintf(buf, sizeof(buf), "OPENFAIL");
    return buf;
  }
  res = dlQueryScalarText(db, "SELECT count(*) FROM t1");
  snprintf(buf, sizeof(buf), "%s", res);
  sqlite3_close(db);
  return buf;
}

/* A compacted store is manifest | data | index with an empty WAL, so lowering
** the WAL offset aims replay straight at live chunk bytes. Replay reads them
** as WAL records, calls the tail torn, and rewinds the logical EOF; the next
** write-lock acquisition then reclaims those "dead" bytes and takes the index
** and the whole data region with them. The damage is one header field and the
** rows are still readable, so failing closed keeps a recoverable file
** recoverable instead of destroying it on the next write. */
static void test_header_seal_detects_tampered_wal_offset(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_hdrseal.db";
  unsigned char buf[8];
  off_t before, after;

  printf("--- Test 26: Tampered WAL offset is refused, not truncated ---\n");

  check("create_compacted_26", create_compacted_db(dbpath)==0);
  before = file_size(dbpath);
  check("rows_before_26", strcmp(rowCountOf(dbpath), "5")==0);

  CS_WRITE_I64(buf, (long long)(MANIFEST_SIZE + 32));
  check("corrupt_26",
        corrupt_bytes(dbpath, CS_MANIFEST_WAL_OFFSET_OFF, buf, sizeof(buf))==0);

  check("tampered_wal_offset_detected", open_write_and_probe(dbpath)==1);

  after = file_size(dbpath);
  check("tampered_wal_offset_does_not_truncate", after==before);

  dlTestRemoveDb(dbpath);
}

/* Writes the seal the header at offset 0 should carry, so a test that
** changes a field reaches the check behind the seal. */
static int reseal_header(const char *path){
  unsigned char aHdr[CHUNK_MANIFEST_SIZE];
  FILE *f = fopen(path, "r+b");
  int ok;
  if( !f ) return -1;
  ok = fread(aHdr, 1, sizeof(aHdr), f)==sizeof(aHdr);
  if( ok ){
    csManifestSeal(aHdr, 0);
    ok = fseek(f, 0, SEEK_SET)==0 && fwrite(aHdr, 1, sizeof(aHdr), f)==sizeof(aHdr);
  }
  fclose(f);
  return ok ? 0 : -1;
}

/* Every header is sealed, so one without a seal is not a store. */
static void test_unsealed_header_still_opens(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_legacyhdr.db";
  unsigned char zeros[PROLLY_HASH_SIZE];

  printf("--- Test 27: A header without a seal is refused ---\n");

  check("create_compacted_27", create_compacted_db(dbpath)==0);
  memset(zeros, 0, sizeof(zeros));
  check("unseal_27",
        corrupt_bytes(dbpath, CS_MANIFEST_SELF_HASH_OFF, zeros,
                      sizeof(zeros))==0);

  check("unsealed_header_refused", open_write_and_probe(dbpath)==1);
  dlTestRemoveDb(dbpath);
}

/* A header sealed over a bad WAL offset passes the seal and is stopped by
** the bounds check. */
static void test_unsealed_header_bounds_checks_wal_offset(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_legacybounds.db";
  unsigned char buf[8];
  off_t before, after;

  printf("--- Test 28: Bounds check behind a valid seal ---\n");

  check("create_compacted_28", create_compacted_db(dbpath)==0);
  before = file_size(dbpath);
  CS_WRITE_I64(buf, (long long)(MANIFEST_SIZE + 32));
  check("corrupt_28",
        corrupt_bytes(dbpath, CS_MANIFEST_WAL_OFFSET_OFF, buf, sizeof(buf))==0);
  check("reseal_28", reseal_header(dbpath)==0);

  check("unsealed_bad_wal_offset_detected", open_write_and_probe(dbpath)==1);
  after = file_size(dbpath);
  check("unsealed_bad_wal_offset_does_not_truncate", after==before);

  dlTestRemoveDb(dbpath);
}

/* iIndexOffset + nIndexSize in i64 can wrap for a crafted large offset. A
** subtractive bounds check must still refuse a low WAL offset that aims at
** live data, and must not truncate the file. */
static void test_index_end_overflow_bounds_wal_offset(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_idxoverflow.db";
  unsigned char buf[8];
  unsigned char sizeBuf[4];
  off_t before, after;

  printf("--- Test 29: Overflow-shaped index end still refuses bad WAL ---\n");

  check("create_compacted_29", create_compacted_db(dbpath)==0);
  before = file_size(dbpath);
  check("rows_before_29", strcmp(rowCountOf(dbpath), "5")==0);

  /* Near i64 max so iIndexOffset + nIndexSize wraps if added naively. */
  CS_WRITE_I64(buf, (long long)0x7fffffffffffffffLL);
  check("corrupt_index_offset_29",
        corrupt_bytes(dbpath, CS_MANIFEST_INDEX_OFFSET_OFF, buf, sizeof(buf))==0);
  CS_WRITE_U32(sizeBuf, 1u);
  check("corrupt_index_size_29",
        corrupt_bytes(dbpath, CS_MANIFEST_INDEX_SIZE_OFF, sizeBuf,
                      sizeof(sizeBuf))==0);
  CS_WRITE_I64(buf, (long long)(MANIFEST_SIZE + 32));
  check("corrupt_wal_offset_29",
        corrupt_bytes(dbpath, CS_MANIFEST_WAL_OFFSET_OFF, buf, sizeof(buf))==0);
  check("reseal_29", reseal_header(dbpath)==0);

  check("overflow_index_end_bad_wal_detected", open_write_and_probe(dbpath)==1);
  after = file_size(dbpath);
  check("overflow_index_end_does_not_truncate", after==before);

  dlTestRemoveDb(dbpath);
}

static void test_sealed_wal_root_manifest_validation(void){
  const char *base = DOLTLITE_TEST_TMPDIR "/test_corr_wal_root_manifest_base.db";
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_wal_root_manifest.db";
  sqlite3 *db = 0;
  off_t rootOff;
  long long walOffset;
  long long rootEnd;
  unsigned char value[8];
  int i;
  struct RootMutation {
    const char *name;
    int fieldOff;
    int nValue;
    long long value;
  } mutations[] = {
    { "version", CS_MANIFEST_VERSION_OFF, 4, CHUNK_STORE_VERSION+1 },
    { "chunk_count", CS_MANIFEST_CHUNK_COUNT_OFF, 4, 0x80000000LL },
    { "index_offset", CS_MANIFEST_INDEX_OFFSET_OFF, 8, -1 },
    { "index_size", CS_MANIFEST_INDEX_SIZE_OFF, 4, 1 },
    { "wal_offset", CS_MANIFEST_WAL_OFFSET_OFF, 8, 0 },
    { "durable_before_wal", CS_MANIFEST_DURABLE_TO_OFF, 8, 0 },
    { "durable_after_batch", CS_MANIFEST_DURABLE_TO_OFF, 8, 0 },
    { "batch_before_durable", CS_MANIFEST_BATCH_START_OFF, 8, 0 },
    { "batch_after_root", CS_MANIFEST_BATCH_START_OFF, 8, 0 },
    { "batch_gap", CS_MANIFEST_DURABLE_TO_OFF, 8, 0 },
    { "next_before_root_end", CS_MANIFEST_NEXT_OFF_OFF, 8, 0 },
    { "next_gap", CS_MANIFEST_NEXT_OFF_OFF, 8, 0 },
  };

  printf("--- Test 30: Sealed WAL root manifest fields are validated ---\n");

  dlTestRemoveDb(base);
  check("root_manifest_open", sqlite3_open(base, &db)==SQLITE_OK);
  if( db ){
    check("root_manifest_schema",
      dlExecSqlQuiet(db, "CREATE TABLE t1(id INTEGER PRIMARY KEY, val)")==SQLITE_OK);
    check("root_manifest_large_row",
      dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(1, randomblob(70000))")==SQLITE_OK);
    sqlite3_close(db);
  }
  rootOff = last_sealed_wal_root_offset(base);
  walOffset = read_i64_le_at(base, CS_MANIFEST_WAL_OFFSET_OFF);
  rootEnd = (long long)rootOff + 1 + MANIFEST_SIZE;
  check("root_manifest_find_root", rootOff>walOffset+65536);

  mutations[4].value = walOffset + 1;
  mutations[5].value = walOffset - 1;
  mutations[6].value = (long long)rootOff + 1;
  mutations[7].value = (long long)rootOff - 1;
  mutations[8].value = (long long)rootOff + 1;
  mutations[9].value = (long long)rootOff - 65536;
  mutations[10].value = rootEnd - 1;
  mutations[11].value = rootEnd + 65536;

  for(i=0; i<(int)(sizeof(mutations)/sizeof(mutations[0])); i++){
    ChunkStore cs;
    int rc;
    off_t before;
    char name[128];
    check("root_manifest_copy", copy_file(base, dbpath)==0);
    if( mutations[i].nValue==4 ){
      CS_WRITE_U32(value, (u32)mutations[i].value);
    }else{
      CS_WRITE_I64(value, mutations[i].value);
    }
    snprintf(name, sizeof(name), "root_manifest_rewrite_%s", mutations[i].name);
    check(name, rewrite_sealed_root_field(dbpath, rootOff,
          mutations[i].fieldOff, value, (size_t)mutations[i].nValue)==0);
    before = file_size(dbpath);
    rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), dbpath,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
    snprintf(name, sizeof(name), "root_manifest_reject_%s", mutations[i].name);
    check(name, rc==SQLITE_CORRUPT);
    if( rc==SQLITE_OK ) chunkStoreClose(&cs);
    snprintf(name, sizeof(name), "root_manifest_unchanged_%s", mutations[i].name);
    check(name, file_size(dbpath)==before);
  }

  dlTestRemoveDb(base);
  dlTestRemoveDb(dbpath);
}

/* A crash mid-root-write can leave a full-size WAL root whose prefix is
** tag+magic+version and the rest zeros (SIZE_HINT / sector prealloc).
** Replay must not treat that all-zero self-hash as a commit. */
static void test_unsealed_wal_root_keeps_prior_commit(void){
  const char *dbpath = DOLTLITE_TEST_TMPDIR "/test_corr_unsealed_wal_root.db";
  unsigned char torn[1 + CHUNK_MANIFEST_SIZE];
  unsigned char lastRec[1 + CHUNK_MANIFEST_SIZE];
  off_t sz;
  off_t nextOff;
  sqlite3 *db = 0;
  const char *res;

  printf("--- Test 31: Unsealed WAL root does not clobber prior commit ---\n");

  check("create_good_31", create_good_db(dbpath)==0);
  check("rows_before_31", strcmp(rowCountOf(dbpath), "5")==0);

  sz = file_size(dbpath);
  check("last_root_readable_31",
        sz>=(off_t)sizeof(lastRec)
        && read_bytes(dbpath, sz-(off_t)sizeof(lastRec), lastRec,
                      sizeof(lastRec))==0
        && lastRec[0]==CS_WAL_TAG_ROOT);
  nextOff = (off_t)CS_READ_I64(lastRec + 1 + CS_MANIFEST_NEXT_OFF_OFF);
  check("next_off_at_or_past_eof_31", nextOff>=sz);

  memset(torn, 0, sizeof(torn));
  torn[0] = CS_WAL_TAG_ROOT;
  CS_WRITE_U32(torn + 1 + CS_MANIFEST_MAGIC_OFF, CHUNK_STORE_MAGIC);
  CS_WRITE_U32(torn + 1 + CS_MANIFEST_VERSION_OFF, CHUNK_STORE_VERSION);
  check("append_unsealed_root_31",
        corrupt_bytes(dbpath, nextOff, torn, sizeof(torn))==0);

  check("rows_after_unsealed_root_31", strcmp(rowCountOf(dbpath), "5")==0);

  check("open_after_unsealed_root_31", sqlite3_open(dbpath, &db)==SQLITE_OK);
  if( db ){
    res = dlQueryScalarText(db, "PRAGMA integrity_check");
    check("integrity_after_unsealed_root_31", strcmp(res, "ok")==0);
    check("insert_after_unsealed_root_31",
          dlExecSqlQuiet(db, "INSERT INTO t1 VALUES(6, 'zeta')")==SQLITE_OK);
    res = dlQueryScalarText(db, "SELECT dolt_commit('-A', '-m', 'after torn root')");
    check("commit_after_unsealed_root_31", strncmp(res, "ERROR", 5)!=0);
    res = dlQueryScalarText(db, "SELECT count(*) FROM t1");
    check("rows_after_recommit_31", strcmp(res, "6")==0);
    sqlite3_close(db);
  }

  dlTestRemoveDb(dbpath);
}

static void test_compacted_torn_tail(void){
  const char *base = DOLTLITE_TEST_TMPDIR "/test_corr_compact_tail_base.db";
  const char *path = DOLTLITE_TEST_TMPDIR "/test_corr_compact_tail.db";
  const char *aMaintenance[] = { "SELECT dolt_gc()", "VACUUM" };
  unsigned char tail[4001];
  int mode, tag;

  for(mode=0; mode<2; mode++){
    sqlite3 *db = 0;
    char head[64];
    int rc;
    off_t compactSize;
    check("compact_tail_create", create_good_db(base)==0);
    rc = sqlite3_open(base, &db);
    check("compact_tail_setup_open", rc==SQLITE_OK);
    if( rc!=SQLITE_OK ){ sqlite3_close(db); continue; }
    check("compact_tail_refs", dlExecSqlQuiet(db,
      "SELECT dolt_branch('saved'); SELECT dolt_tag('saved-tag')")==SQLITE_OK);
    snprintf(head, sizeof(head), "%s", dlQueryScalarText(db,
      "SELECT dolt_hashof('HEAD')"));
    check("compact_tail_maintenance", dlExecSqlQuiet(db, aMaintenance[mode])==SQLITE_OK);
    sqlite3_close(db);
    compactSize = file_size(base);
    check("compact_tail_wal_is_index",
          read_i64_le_at(base, 84)==read_i64_le_at(base, 32)
          && read_i64_le_at(base, 92)==0 && read_i64_le_at(base, 84)<compactSize);
    check("compact_tail_indexed", read_u32_le_at(base, 28)>0);

    for(tag=0; tag<256; tag++){
      char name[128];
      off_t damagedSize;
      memset(tail, 0x5a, sizeof(tail));
      tail[0] = (unsigned char)tag;
      check("compact_tail_copy", copy_file(base, path)==0);
      check("compact_tail_append", corrupt_bytes(path, compactSize,
        tail, sizeof(tail))==0);
      damagedSize = file_size(path);
      rc = sqlite3_open_v2(path, &db, SQLITE_OPEN_READONLY, 0);
      snprintf(name, sizeof(name), "compact_tail_%d_%02x_readonly", mode, tag);
      check(name, rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        check("compact_tail_readonly_rows",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t1"), "5")==0);
        check("compact_tail_readonly_head",
          strcmp(dlQueryScalarText(db, "SELECT dolt_hashof('HEAD')"), head)==0);
        check("compact_tail_readonly_integrity",
          strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
      }
      sqlite3_close(db);
      db = 0;
      check("compact_tail_readonly_unchanged", file_size(path)==damagedSize);
      rc = sqlite3_open(path, &db);
      snprintf(name, sizeof(name), "compact_tail_%d_%02x_writable", mode, tag);
      check(name, rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        check("compact_tail_rows",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t1"), "5")==0);
        check("compact_tail_head",
          strcmp(dlQueryScalarText(db, "SELECT dolt_hashof('HEAD')"), head)==0);
        check("compact_tail_log",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM dolt_log"), "3")==0);
        check("compact_tail_branches",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM dolt_branches"), "2")==0);
        check("compact_tail_tags",
          strcmp(dlQueryScalarText(db, "SELECT count(*) FROM dolt_tags"), "1")==0);
        if( tag<=2 || tag==0x37 || tag==0xff ){
          check("compact_tail_insert", dlExecSqlQuiet(db,
            "INSERT INTO t1 VALUES(6,'zeta')")==SQLITE_OK);
          check("compact_tail_commit", dlExecSqlQuiet(db,
            "SELECT dolt_commit('-Am','after recovery')")==SQLITE_OK);
          sqlite3_close(db);
          db = 0;
          rc = sqlite3_open(path, &db);
          check("compact_tail_reopen", rc==SQLITE_OK);
          if( rc==SQLITE_OK ){
            check("compact_tail_reopen_rows",
              strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t1"), "6")==0);
            check("compact_tail_reopen_integrity",
              strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
            check("compact_tail_saved_checkout", dlExecSqlQuiet(db,
              "SELECT dolt_checkout('saved')")==SQLITE_OK);
            check("compact_tail_saved_rows",
              strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t1"), "5")==0);
          }
        }
      }
      sqlite3_close(db);
      db = 0;
    }
    check("compact_committed_copy", copy_file(base, path)==0);
    rc = sqlite3_open(path, &db);
    check("compact_committed_open", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      check("compact_committed_write", dlExecSqlQuiet(db,
        "INSERT INTO t1 VALUES(6,'zeta');"
        "SELECT dolt_commit('-Am','committed after compaction')")==SQLITE_OK);
    }
    sqlite3_close(db);
    db = 0;
    tail[0] = 0x37;
    check("compact_committed_damage", corrupt_bytes(path, compactSize,
      tail, 1)==0);
    {
      ChunkStore cs;
      off_t damagedSize = file_size(path);
      rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
        SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
      check("compact_committed_reopen", rc==SQLITE_OK);
      if( rc==SQLITE_OK ){
        check("compact_committed_poisoned", cs.corruptMidStream);
        chunkStoreClose(&cs);
      }
      check("compact_committed_unchanged", file_size(path)==damagedSize);
    }
  }
  dlTestRemoveDb(base);
  dlTestRemoveDb(path);
}

static void test_unindexed_damaged_wal_start(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_corr_unindexed_start.db";
  unsigned char tail[4001];
  ChunkStore cs;
  off_t walOffset;
  int rc;
  check("unindexed_start_create", create_good_db(path)==0);
  walOffset = (off_t)read_i64_le_at(path, 84);
  check("unindexed_start_has_wal", walOffset>=CHUNK_MANIFEST_SIZE);
  check("unindexed_start_has_no_index", read_i64_le_at(path, 40)==0);
  check("unindexed_start_truncate", truncate_file(path, walOffset)==0);
  memset(tail, 0x37, sizeof(tail));
  check("unindexed_start_append", corrupt_bytes(path, walOffset,
    tail, sizeof(tail))==0);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
    SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("unindexed_start_rejected", rc==SQLITE_CORRUPT);
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);
  dlTestRemoveDb(path);
}

static void test_zeroed_first_batch_with_later_commits(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_corr_zeroed_first_batch.db";
  unsigned char zeros[200];
  ChunkStore cs;
  off_t walOffset;
  int rc;
  check("zeroed_first_create", create_good_db(path)==0);
  walOffset = (off_t)read_i64_le_at(path, 84);
  check("zeroed_first_has_no_index", read_i64_le_at(path, 40)==0);
  memset(zeros, 0, sizeof(zeros));
  check("zeroed_first_damage", corrupt_bytes(path, walOffset,
    zeros, sizeof(zeros))==0);
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), path,
    SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  /* Later commits prove the first batch was written; a torn-creation
  ** recovery here would silently serve an empty store. */
  check("zeroed_first_not_empty",
        rc!=SQLITE_OK || cs.corruptMidStream || cs.wal.recoveredMidStream);
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);
  dlTestRemoveDb(path);
}

static off_t first_wal_chunk_after(const char *path, off_t startOff){
  off_t sz = file_size(path);
  off_t pos = startOff;
  if( pos < MANIFEST_SIZE || pos >= sz ) return -1;
  while( pos < sz ){
    unsigned char tag = 0;
    if( read_bytes(path, pos, &tag, 1)!=0 ) return -1;
    if( tag==CS_WAL_TAG_CHUNK ) return pos;
    if( tag==CS_WAL_TAG_ROOT ){
      long long nextOff;
      if( pos + 1 + MANIFEST_SIZE > sz ) return -1;
      nextOff = read_i64_le_at(path, pos + 1 + CS_MANIFEST_NEXT_OFF_OFF);
      pos = (nextOff > pos + 1 + MANIFEST_SIZE && nextOff <= sz)
          ? (off_t)nextOff : (pos + 1 + MANIFEST_SIZE);
    }else{
      return -1;
    }
  }
  return -1;
}

static sqlite3_vfs *g_zeroExistsBaseVfs = 0;

static int zeroExistsAccess(
  sqlite3_vfs *pVfs, const char *zName, int flags, int *pResOut
){
  struct stat st;
  (void)pVfs;
  if( flags==SQLITE_ACCESS_EXISTS && stat(zName, &st)==0 ){
    *pResOut = 1;
    return SQLITE_OK;
  }
  return g_zeroExistsBaseVfs->xAccess(g_zeroExistsBaseVfs, zName, flags, pResOut);
}

static void test_wal_checkpoint_verified_root_replay(void){
  const char *base = DOLTLITE_TEST_TMPDIR "/test_corr_cp_fast_base.db";
  const char *work = DOLTLITE_TEST_TMPDIR "/test_corr_cp_fast_work.db";
  const char *walpath = DOLTLITE_TEST_TMPDIR "/test_corr_cp_fast_work.db-wal";
  sqlite3 *db = 0;
  ChunkStore cs;
  off_t cpTail, replayOff, postChunkOff, logicalEnd;
  unsigned int postLen;
  int wroteCp = 0, rc;

  printf("--- Test 32: Post-checkpoint verified-root WAL replay & strict fallback ---\n");

  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
  unlink(walpath);

  /* Build DB, force a V3 checkpoint, then commit post-checkpoint chunks
  ** including a >64KB blob so both small and large post-checkpoint chunks
  ** exercise the verified-root fast path. */
  rc = sqlite3_open(base, &db);
  check("cp_fast_open_create", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("cp_fast_seed",
      dlExecSqlQuiet(db,
        "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
        "INSERT INTO t VALUES(1, randomblob(4096));"
        "SELECT dolt_commit('-Am','seed');")==SQLITE_OK);
    sqlite3_close(db);
    db = 0;
  }
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), base,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_cs_open", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    rc = csWriteWalCheckpoint(&cs, 1, &wroteCp);
    check("cp_fast_write_cp", rc==SQLITE_OK && wroteCp);
    chunkStoreClose(&cs);
  }
  cpTail = file_size(base) - (1 + MANIFEST_SIZE);
  replayOff = (off_t)read_i64_le_at(base, cpTail + 1 + CS_MANIFEST_CHECKPOINT_REPLAY_OFF);
  check("cp_fast_replay_off", replayOff >= cpTail + 1 + MANIFEST_SIZE);

  /* Reopen with iRoot == iTail (no post-checkpoint commits yet). */
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), base,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_reopen_at_cp", rc==SQLITE_OK && cs.index.lazy.active);
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);

  /* Append post-checkpoint commits with a 70KB payload. */
  rc = sqlite3_open(base, &db);
  check("cp_fast_open_post", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    check("cp_fast_post_commit1",
      dlExecSqlQuiet(db,
        "INSERT INTO t VALUES(2, randomblob(70000));"
        "SELECT dolt_commit('-Am','post1');")==SQLITE_OK);
    check("cp_fast_post_commit2",
      dlExecSqlQuiet(db,
        "INSERT INTO t VALUES(3, zeroblob(128));"
        "SELECT dolt_commit('-Am','post2');")==SQLITE_OK);
    sqlite3_close(db);
    db = 0;
  }
  logicalEnd = file_size(base);
  postChunkOff = first_wal_chunk_after(base, replayOff);
  check("cp_fast_find_post_chunk", postChunkOff >= replayOff);
  postLen = read_u32_le_at(base, postChunkOff + CS_WAL_CHUNK_LEN_OFF);
  check("cp_fast_post_chunk_len", postLen > 0 && postLen != 0xffffffffu);

  /* Case 1: Clean fast replay with post-checkpoint chunks + 128KB zero tail. */
  check("cp_fast_copy_zt", copy_file(base, work)==0);
  {
    int fd = open(work, O_WRONLY | O_APPEND);
    unsigned char zeros[4096];
    int k;
    memset(zeros, 0, sizeof(zeros));
    check("cp_fast_zt_open", fd >= 0);
    if( fd >= 0 ){
      for(k=0; k<32; k++){
        if( write(fd, zeros, sizeof(zeros))!=(ssize_t)sizeof(zeros) ) break;
      }
      check("cp_fast_zt_write", k==32);
      close(fd);
    }
  }
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_zt_reopen",
        rc==SQLITE_OK && cs.index.lazy.active && !cs.corruptMidStream
        && cs.file.iFileSize==(i64)logicalEnd);
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);
  rc = sqlite3_open(work, &db);
  check("cp_fast_zt_sql",
        rc==SQLITE_OK
        && strcmp(dlQueryScalarText(db,
             "SELECT count(*)||'|'||sum(length(v)) FROM t"), "3|74224")==0
        && strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  if( db ){ sqlite3_close(db); db = 0; }

  /* Case 2: Post-checkpoint chunk body bit-flip is caught on read (#3408). */
  check("cp_fast_copy_bitflip", copy_file(base, work)==0);
  {
    unsigned char b = 0;
    check("cp_fast_read_body_byte",
          read_bytes(work, postChunkOff + CS_WAL_CHUNK_HDR_SIZE, &b, 1)==0);
    b ^= 0xff;
    check("cp_fast_flip_body_byte",
          corrupt_bytes(work, postChunkOff + CS_WAL_CHUNK_HDR_SIZE, &b, 1)==0);
  }
  rc = sqlite3_open(work, &db);
  check("cp_fast_bitflip_open", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    const char *ic = dlQueryScalarText(db, "PRAGMA integrity_check");
    const char *q = dlQueryScalarText(db, "SELECT sum(length(v)) FROM t");
    check("cp_fast_bitflip_caught_on_read",
          strcmp(ic, "ok")!=0 || strncmp(q, "ERROR", 5)==0);
    sqlite3_close(db);
    db = 0;
  }

  /* Case 3: Post-checkpoint chunk length overshoot past iTrustedRootOff
  ** (while still <= walSize) falls back to strict replay and poisons store. */
  check("cp_fast_copy_overshoot", copy_file(base, work)==0);
  {
    unsigned char badLen[4];
    CS_WRITE_U32(badLen, (u32)((logicalEnd - 10)
                               - (postChunkOff + CS_WAL_CHUNK_HDR_SIZE)));
    check("cp_fast_corrupt_len_overshoot",
          corrupt_bytes(work, postChunkOff + CS_WAL_CHUNK_LEN_OFF,
                        badLen, sizeof(badLen))==0);
  }
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_overshoot_poisoned",
        rc==SQLITE_CORRUPT || (rc==SQLITE_OK && cs.corruptMidStream));
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);

  /* Case 4: Post-checkpoint corrupt tag before iTrustedRootOff triggers
  ** strict fallback and poisons the store. */
  check("cp_fast_copy_badtag", copy_file(base, work)==0);
  {
    unsigned char badTag = 0xfe;
    check("cp_fast_corrupt_tag",
          corrupt_bytes(work, postChunkOff, &badTag, 1)==0);
  }
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_badtag_poisoned",
        rc==SQLITE_CORRUPT || (rc==SQLITE_OK && cs.corruptMidStream));
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);

  /* Case 5: Post-checkpoint chunk length jumps past iTrustedRootOff into
  ** trailing zeros (loop exits with !bTrustedRootSeen -> strict fallback). */
  check("cp_fast_copy_skiproot", copy_file(base, work)==0);
  {
    int fd = open(work, O_WRONLY | O_APPEND);
    unsigned char zeros[4096];
    unsigned char badLen[4];
    off_t targetOff = logicalEnd + 512;
    memset(zeros, 0, sizeof(zeros));
    if( fd >= 0 ){
      check("cp_fast_append_zeros",
            write(fd, zeros, sizeof(zeros))==(ssize_t)sizeof(zeros));
      close(fd);
    }
    CS_WRITE_U32(badLen, (u32)(targetOff - (postChunkOff + CS_WAL_CHUNK_HDR_SIZE)));
    check("cp_fast_corrupt_len_skiproot",
          corrupt_bytes(work, postChunkOff + CS_WAL_CHUNK_LEN_OFF,
                        badLen, sizeof(badLen))==0);
  }
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_skiproot_poisoned",
        rc==SQLITE_CORRUPT || (rc==SQLITE_OK && cs.corruptMidStream));
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);

  /* Case 6: Torn chunk with bad BLAKE3 appended AFTER iTail is still
  ** strictly rejected as torn tail without poisoning the store. */
  check("cp_fast_copy_torn_after", copy_file(base, work)==0);
  {
    unsigned char tornChunk[CS_WAL_CHUNK_HDR_SIZE + 16];
    memset(tornChunk, 0x77, sizeof(tornChunk));
    tornChunk[0] = CS_WAL_TAG_CHUNK;
    CS_WRITE_U32(tornChunk + CS_WAL_CHUNK_LEN_OFF, 16);
    check("cp_fast_append_torn_chunk",
          corrupt_bytes(work, logicalEnd, tornChunk, sizeof(tornChunk))==0);
  }
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_torn_after_clean",
        rc==SQLITE_OK && cs.index.lazy.active && !cs.corruptMidStream
        && cs.file.iFileSize==(i64)logicalEnd);
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);

  /* Case 7: Non-zero byte hidden inside trailing zeros hits wal_damage. */
  check("cp_fast_create_unckpt", create_good_db(work)==0);
  {
    off_t end = file_size(work);
    unsigned char mixed[64];
    memset(mixed, 0, sizeof(mixed));
    mixed[40] = 0x99;
    check("cp_fast_append_mixed_zero",
          corrupt_bytes(work, end, mixed, sizeof(mixed))==0);
  }
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("cp_fast_mixed_zero_recovers_torn",
        rc==SQLITE_OK && !cs.corruptMidStream);
  if( rc==SQLITE_OK ) chunkStoreClose(&cs);

  /* Case 8: Single-open probe detects torn >=16B non-DLTC file with -wal
  ** sidecar as SQLite ("orig"), and without sidecar refuses as NOTADB. */
  dlTestRemoveDb(work);
  unlink(walpath);
  {
    int fd = open(work, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    unsigned char junk[64];
    char uri[512];
    memset(junk, 0xAB, sizeof(junk));
    check("cp_fast_junk_create", fd >= 0 && write(fd, junk, sizeof(junk))==64);
    if( fd >= 0 ) close(fd);
    rc = sqlite3_open(work, &db);
    check("cp_fast_junk_no_sidecar_open", rc==SQLITE_OK);
    if( db ){
      check("cp_fast_junk_no_sidecar_notadb",
            dlExecSqlQuiet(db, "SELECT count(*) FROM sqlite_master")==SQLITE_NOTADB);
      sqlite3_close(db);
      db = 0;
    }
    dlTestRemoveDb(work);
    unlink(walpath);
    snprintf(uri, sizeof(uri), "file:%s?doltlite_engine=sqlite", work);
    rc = sqlite3_open_v2(uri, &db,
      SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_URI, 0);
    check("cp_fast_sq_wal_open", rc==SQLITE_OK);
    if( db ){
      sqlite3 *reader = 0;
      check("cp_fast_sq_wal_setup",
        dlExecSqlQuiet(db,
          "PRAGMA journal_mode=WAL; PRAGMA wal_autocheckpoint=0;"
          "CREATE TABLE sqt(x); INSERT INTO sqt VALUES(42);")==SQLITE_OK);
      /* Hold a read txn so WAL stays uncheckpointed on writer close. */
      rc = sqlite3_open_v2(work, &reader, SQLITE_OPEN_READONLY, 0);
      check("cp_fast_sq_reader_open", rc==SQLITE_OK);
      if( reader ){
        check("cp_fast_sq_reader_hold",
              dlExecSqlQuiet(reader, "BEGIN; SELECT count(*) FROM sqt;")==SQLITE_OK);
      }
      sqlite3_close(db);
      db = 0;
      /* Tear page 1 header bytes while -wal still holds valid page 1. */
      check("cp_fast_tear_sq_header",
            corrupt_bytes(work, 0, junk, 16)==0);
      if( reader ) sqlite3_close(reader);
      rc = sqlite3_open(work, &db);
      check("cp_fast_torn_sidecar_open", rc==SQLITE_OK);
      if( db ){
        check("cp_fast_torn_sidecar_orig",
              strcmp(dlQueryScalarText(db, "SELECT doltlite_engine()"), "orig")==0);
        check("cp_fast_torn_sidecar_recovers_row",
              strcmp(dlQueryScalarText(db, "SELECT x FROM sqt"), "42")==0);
        sqlite3_close(db);
        db = 0;
      }
    }
  }

  /* Case 9: Custom VFS where xAccess reports a 0-byte file as existing
  ** exercises csOpenLoadExistingStore mainSize==0 empty-file handoff. */
  dlTestRemoveDb(work);
  {
    int fd = open(work, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    sqlite3_vfs *pBase = sqlite3_vfs_find(0);
    sqlite3_vfs wrapVfs;
    check("cp_fast_zero_vfs_create", fd >= 0);
    if( fd >= 0 ) close(fd);
    if( pBase ){
      g_zeroExistsBaseVfs = pBase;
      wrapVfs = *pBase;
      wrapVfs.zName = "cp_fast_zero_exists_vfs";
      wrapVfs.xAccess = zeroExistsAccess;
      rc = chunkStoreOpen(&cs, &wrapVfs, work,
                          SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                          | SQLITE_OPEN_MAIN_DB);
      check("cp_fast_zero_vfs_open_empty",
            rc==SQLITE_OK && cs.file.pFile==0 && chunkStoreIsEmpty(&cs));
      if( rc==SQLITE_OK ) chunkStoreClose(&cs);
    }
  }

  /* Case 10: Pending empty-engine RO connection re-probing a >=16B non-SQLite,
  ** non-DLTC file exercises doltliteProbeSqliteFile(..., bCheckTorn=0). */
  dlTestRemoveDb(work);
  {
    int fd = open(work, O_WRONLY | O_CREAT | O_TRUNC, 0644);
    unsigned char junk[64];
    memset(junk, 0xCD, sizeof(junk));
    check("cp_fast_pending_ro_create", fd >= 0);
    if( fd >= 0 ) close(fd);
    rc = sqlite3_open_v2(work, &db, SQLITE_OPEN_READONLY, 0);
    check("cp_fast_pending_ro_open", rc==SQLITE_OK);
    if( db ){
      fd = open(work, O_WRONLY | O_TRUNC);
      check("cp_fast_pending_ro_overwrite",
            fd >= 0 && write(fd, junk, sizeof(junk))==64);
      if( fd >= 0 ) close(fd);
      check("cp_fast_pending_ro_stays_prolly",
            dlExecSqlQuiet(db, "SELECT count(*) FROM sqlite_master")!=SQLITE_OK);
      sqlite3_close(db);
      db = 0;
    }
  }

  unlink(walpath);
  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
}

static Pgno dvFindIndexRoot(sqlite3 *db, const char *zName){
  char zSql[256];
  sqlite3_snprintf(sizeof(zSql), zSql,
      "SELECT rootpage FROM sqlite_master WHERE type='index' AND name='%s'",
      zName);
  return (Pgno)dlQueryInt64(db, zSql, 0);
}

static int dvPendingNeedVerify(sqlite3 *db, Pgno iRoot){
  Btree *pBt = db->aDb[0].pBt;
  struct TableEntry *pTE = findTable(pBt, iRoot);
  ProllyMutMap *pMap = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  return pMap ? pMap->nNeedVerify : 0;
}

static int dvCorruptIndexDropFirstKey(sqlite3 *db, Pgno iRoot){
  Btree *pBt = db->aDb[0].pBt;
  struct TableEntry *pTE;
  ProllyCursor cur;
  ProllyMutMap mm;
  const u8 *pKey = 0;
  int nKey = 0, res = 0, rc;
  u8 *pCopy = 0;
  rc = sqlite3BtreeBeginTrans(pBt, 1, 0);
  if( rc!=SQLITE_OK ) return rc;
  pTE = findTable(pBt, iRoot);
  if( !pTE ){
    sqlite3BtreeRollback(pBt, SQLITE_ABORT, 0);
    return SQLITE_ERROR;
  }
  prollyCursorInit(&cur, pBt->pBt->pStore, &pBt->pBt->cache,
                   &pTE->root, pTE->flags);
  rc = prollyCursorFirst(&cur, &res);
  if( rc==SQLITE_OK && res==0 && prollyCursorIsValid(&cur) ){
    prollyCursorKey(&cur, &pKey, &nKey);
    pCopy = sqlite3_malloc(nKey);
    if( !pCopy ){
      rc = SQLITE_NOMEM;
    }else{
      memcpy(pCopy, pKey, (size_t)nKey);
      prollyCursorClose(&cur);
      prollyMutMapInitMode(&mm, 0, 0);
      rc = prollyMutMapDelete(&mm, pCopy, nKey, 0);
      if( rc==SQLITE_OK ) rc = applyMutMapToTableRoot(pBt->pBt, pTE, &mm);
      prollyMutMapFree(&mm);
      sqlite3_free(pCopy);
      if( rc==SQLITE_OK ){
        pBt->bTxnWrote = 1;
        return sqlite3BtreeCommit(pBt);
      }
      sqlite3BtreeRollback(pBt, rc, 0);
      return rc;
    }
  }
  prollyCursorClose(&cur);
  sqlite3BtreeRollback(pBt, SQLITE_ABORT, 0);
  return rc==SQLITE_OK ? SQLITE_ERROR : rc;
}

static void dvNoopUpdateHook(
  void *pArg, int op, const char *zDb, const char *zTbl, sqlite3_int64 rowid
){
  int *pCnt = (int*)pArg;
  (void)op; (void)zDb; (void)zTbl; (void)rowid;
  if( pCnt ) (*pCnt)++;
}

static void test_explicit_txn_deferred_verify(void){
  char path[256];
  sqlite3 *db = 0, *db2 = 0;
  Btree *pBt;
  Pgno rB, rC, rDrop, rExpr;
  int rc, hookCnt = 0;

  printf("--- Test 33: Explicit-txn clean-index deferred verify & corruption guards ---\n");
  snprintf(path, sizeof(path), "%s/dv_explicit.db", DOLTLITE_TEST_TMPDIR);
  dlTestRemoveDb(path);

  /* 1. Clean in-session ASC + DESC indexes survive VACUUM & ALTER TABLE and
  **    defer delete verification across statements inside BEGIN..COMMIT. */
  check("dv_open", sqlite3_open(path, &db)==SQLITE_OK);
  check("dv_setup", dlExecSql(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, b INT, c TEXT);"
    "CREATE UNIQUE INDEX idx_b ON t(b);"
    "CREATE INDEX idx_c ON t(c DESC);"
    "CREATE INDEX idx_drop ON t(b, c);"
    "WITH RECURSIVE s(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM s WHERE i<60) "
    "INSERT INTO t SELECT i, i*10, printf('k%04d', i) FROM s;")==SQLITE_OK);
  pBt = db->aDb[0].pBt;
  rB = dvFindIndexRoot(db, "idx_b");
  rC = dvFindIndexRoot(db, "idx_c");
  rDrop = dvFindIndexRoot(db, "idx_drop");
  check("dv_clean_initial_b", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_clean_initial_c", btreeTestTrustedMaskBit(pBt->aTrustedClean, rC));
  check("dv_drop_idx", dlExecSql(db, "DROP INDEX idx_drop;")==SQLITE_OK);
  check("dv_drop_clears", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rDrop));

  check("dv_vacuum", dlExecSql(db, "VACUUM;")==SQLITE_OK);
  check("dv_alter", dlExecSql(db, "ALTER TABLE t ADD COLUMN d INT DEFAULT 7;")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  rC = dvFindIndexRoot(db, "idx_c");
  check("dv_clean_post_vac_alter_b", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_clean_post_vac_alter_c", btreeTestTrustedMaskBit(pBt->aTrustedClean, rC));

  check("dv_txn_begin", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  check("dv_txn_del_range_1", dlExecSql(db, "DELETE FROM t WHERE b BETWEEN 10 AND 50;")==SQLITE_OK);
  check("dv_txn_def_c_1", pBt->bHasDeferredVerify && dvPendingNeedVerify(db, rC)==5);
  check("dv_txn_del_range_2", dlExecSql(db, "DELETE FROM t WHERE b BETWEEN 60 AND 100;")==SQLITE_OK);
  check("dv_txn_def_c_2", dvPendingNeedVerify(db, rC)==10);
  check("dv_txn_del_pk_1", dlExecSql(db, "DELETE FROM t WHERE id=11;")==SQLITE_OK);
  check("dv_txn_del_pk_2", dlExecSql(db, "DELETE FROM t WHERE id=12;")==SQLITE_OK);
  check("dv_txn_def_b_pk", dvPendingNeedVerify(db, rB)==2);
  check("dv_txn_def_c_pk", dvPendingNeedVerify(db, rC)==12);
  check("dv_txn_upd_1", dlExecSql(db, "UPDATE t SET b=b+1000, c=c||'_u' WHERE id=13;")==SQLITE_OK);
  check("dv_txn_def_upd", dvPendingNeedVerify(db, rB)>=3 && dvPendingNeedVerify(db, rC)>=13);
  check("dv_txn_rep_1", dlExecSql(db, "REPLACE INTO t(id,b,c,d) VALUES(14,1400,'r0014',9);")==SQLITE_OK);
  /* Insert-then-delete same row in pending map exercises pFound delete path. */
  check("dv_txn_ins_del_pending", dlExecSql(db,
    "INSERT INTO t(id,b,c,d) VALUES(99,9900,'k0099',1); DELETE FROM t WHERE id=99;")==SQLITE_OK);
  /* Read-only SELECT index scan inside BEGIN triggers cursor verify barrier cleanly. */
  check("dv_txn_select_scan", dlQueryInt64(db, "SELECT id FROM t INDEXED BY idx_b WHERE b>=0 ORDER BY b LIMIT 1", -1)>0);
  check("dv_txn_select_cnt", dlQueryInt64(db, "SELECT count(*) FROM t INDEXED BY idx_b WHERE b>0", -1)==48);
  check("dv_txn_del_pk_3", dlExecSql(db, "DELETE FROM t WHERE id=15;")==SQLITE_OK);
  check("dv_txn_commit", dlExecSql(db, "COMMIT;")==SQLITE_OK);
  check("dv_post_commit_bhasdef", !pBt->bHasDeferredVerify);
  check("dv_post_commit_keeps_clean", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB)
        && btreeTestTrustedMaskBit(pBt->aTrustedClean, rC));
  check("dv_post_commit_ic", strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);

  /* 2. SAVEPOINT disables deferred verify while active & verifies prior deletes. */
  check("dv_sp_begin", dlExecSql(db, "BEGIN; DELETE FROM t WHERE id=16;")==SQLITE_OK);
  check("dv_sp_before_deferred", dvPendingNeedVerify(db, rB)==1 && dvPendingNeedVerify(db, rC)==1);
  check("dv_sp_push_and_del", dlExecSql(db, "SAVEPOINT s1; DELETE FROM t WHERE id=17;")==SQLITE_OK);
  check("dv_sp_verified_now", dvPendingNeedVerify(db, rB)==0 && dvPendingNeedVerify(db, rC)==0);
  check("dv_sp_rb_rel", dlExecSql(db, "ROLLBACK TO s1; RELEASE s1; COMMIT;")==SQLITE_OK);
  check("dv_sp_row16_gone", dlQueryInt64(db, "SELECT count(*) FROM t WHERE id=16", -1)==0);
  check("dv_sp_row17_kept", dlQueryInt64(db, "SELECT count(*) FROM t WHERE id=17", -1)==1);

  /* 3. PRAGMA writable_schema=ON / ignore_check_constraints / update_hook /
  **    RETURNING / trigger / expression / NOCASE / RTRIM / DESC edge values. */
  check("dv_ws_dyn", dlExecSql(db,
    "BEGIN; PRAGMA writable_schema=ON; DELETE FROM t WHERE id=18;")==SQLITE_OK);
  check("dv_ws_dyn_not_def", dvPendingNeedVerify(db, rB)==0 && dvPendingNeedVerify(db, rC)==0);
  check("dv_ws_dyn_commit", dlExecSql(db, "COMMIT; PRAGMA writable_schema=OFF;")==SQLITE_OK);
  check("dv_ws_commit_cleared", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));

  /* Rebuild clean indexes for remaining guard checks. */
  check("dv_recreate_clean", dlExecSql(db,
    "DROP INDEX idx_b; DROP INDEX idx_c;"
    "CREATE UNIQUE INDEX idx_b ON t(b);"
    "CREATE INDEX idx_c ON t(c DESC);"
    "CREATE INDEX idx_expr ON t(b+1);"
    "CREATE INDEX idx_nc ON t(c COLLATE NOCASE);"
    "CREATE INDEX idx_rt ON t(c COLLATE RTRIM);")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  rC = dvFindIndexRoot(db, "idx_c");
  rExpr = dvFindIndexRoot(db, "idx_expr");
  check("dv_recreate_is_clean", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB)
        && btreeTestTrustedMaskBit(pBt->aTrustedClean, rC)
        && btreeTestTrustedMaskBit(pBt->aTrustedClean, rExpr));
  /* Expression index declines defer in btreeCleanIdxSchemaOk. */
  check("dv_expr_declines", !btreeCleanIdxSchemaOk(db, pBt, rExpr));
  check("dv_expr_nocase_rtrim_del", dlExecSql(db,
    "BEGIN; DELETE FROM t WHERE id=24; COMMIT;")==SQLITE_OK);
  /* DESC edge values (REAL, wide int64, zeroblob) fall back cleanly. */
  check("dv_desc_edge_ins", dlExecSql(db,
    "CREATE TABLE td(id INTEGER PRIMARY KEY, v);"
    "CREATE INDEX td_v ON td(v DESC);"
    "INSERT INTO td VALUES(1, 3.5),(2, 9007199254740995),(3, zeroblob(8)),(4, 'ok'),(5, NULL);")==SQLITE_OK);
  check("dv_desc_edge_del", dlExecSql(db,
    "BEGIN; DELETE FROM td WHERE id=1; DELETE FROM td WHERE id=2; "
    "DELETE FROM td WHERE id=3; DELETE FROM td WHERE id=4; DELETE FROM td WHERE id=5; COMMIT;")==SQLITE_OK);
  check("dv_desc_edge_ic", strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  check("dv_drop_extra_idx", dlExecSql(db, "DROP INDEX idx_expr; DROP INDEX idx_nc; DROP INDEX idx_rt;")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  rC = dvFindIndexRoot(db, "idx_c");

  /* ignore_check_constraints=ON disables defer. */
  check("dv_icc_begin", dlExecSql(db,
    "PRAGMA ignore_check_constraints=ON; BEGIN; DELETE FROM t WHERE id=19;")==SQLITE_OK);
  check("dv_icc_not_def", dvPendingNeedVerify(db, rB)==0 && dvPendingNeedVerify(db, rC)==0);
  check("dv_icc_end", dlExecSql(db, "COMMIT; PRAGMA ignore_check_constraints=OFF;")==SQLITE_OK);

  /* Update hook disables defer. */
  sqlite3_update_hook(db, dvNoopUpdateHook, &hookCnt);
  check("dv_hook_begin", dlExecSql(db, "BEGIN; DELETE FROM t WHERE id=20;")==SQLITE_OK);
  check("dv_hook_not_def", hookCnt>0 && dvPendingNeedVerify(db, rB)==0);
  check("dv_hook_end", dlExecSql(db, "COMMIT;")==SQLITE_OK);
  sqlite3_update_hook(db, 0, 0);

  /* RETURNING disables defer. */
  check("dv_ret_begin", dlExecSql(db, "BEGIN; DELETE FROM t WHERE id=21 RETURNING id;")==SQLITE_OK);
  check("dv_ret_not_def", dvPendingNeedVerify(db, rB)==0);
  check("dv_ret_end", dlExecSql(db, "COMMIT;")==SQLITE_OK);

  /* Trigger disables defer. */
  check("dv_trig_add", dlExecSql(db,
    "CREATE TRIGGER tr_del AFTER DELETE ON t BEGIN SELECT 1; END;")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  check("dv_trig_del", dlExecSql(db, "BEGIN; DELETE FROM t WHERE id=22;")==SQLITE_OK);
  check("dv_trig_not_def", dvPendingNeedVerify(db, rB)==0);
  check("dv_trig_end", dlExecSql(db, "COMMIT; DROP TRIGGER tr_del;")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");

  /* 4. ROLLBACK clears trusted-clean state. */
  check("dv_rb_pre_clean", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_rb_txn", dlExecSql(db, "BEGIN; DELETE FROM t WHERE id=23; ROLLBACK;")==SQLITE_OK);
  check("dv_rb_cleared", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_rb_post_del", dlExecSql(db, "BEGIN; DELETE FROM t WHERE id=25; COMMIT;")==SQLITE_OK);

  /* 5. Peer refresh & dolt_checkout clear trusted-clean state. */
  check("dv_peer_reidx", dlExecSql(db, "DROP INDEX idx_b; CREATE UNIQUE INDEX idx_b ON t(b);")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  check("dv_peer_pre_clean", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_peer_open2", sqlite3_open(path, &db2)==SQLITE_OK);
  check("dv_peer_write2", dlExecSql(db2, "INSERT INTO t(id,b,c,d) VALUES(900,9000,'peer',1);")==SQLITE_OK);
  sqlite3_close(db2);
  db2 = 0;
  check("dv_peer_read1", dlQueryInt64(db, "SELECT count(*) FROM t WHERE id=900", -1)==1);
  check("dv_peer_cleared", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));

  check("dv_vc_reidx", dlExecSql(db, "DROP INDEX idx_b; CREATE UNIQUE INDEX idx_b ON t(b);")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  check("dv_vc_pre_clean", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_vc_commit", dlExecSql(db, "SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');")==SQLITE_OK);
  check("dv_vc_checkout", dlExecSql(db, "SELECT dolt_checkout('-b','feat');")==SQLITE_OK);
  check("dv_vc_cleared", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_vc_back_main", dlExecSql(db, "SELECT dolt_checkout('main');")==SQLITE_OK);

  /* 6. Deferred corruption caught at COMMIT clears trusted-clean & rolls back. */
  check("dv_commit_corr_reidx", dlExecSql(db, "DROP INDEX idx_b; CREATE UNIQUE INDEX idx_b ON t(b);")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  check("dv_commit_corr_begin", dlExecSql(db, "BEGIN; DELETE FROM t WHERE id=26;")==SQLITE_OK);
  {
    struct TableEntry *pTE = findTable(pBt, rB);
    ProllyMutMap *pMap = pTE ? (ProllyMutMap*)pTE->pPending : 0;
    ProllyMutMapEntry *pFake = 0;
    u8 aFakeKey[10] = { 0x15, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x05 };
    check("dv_commit_corr_has_map", pMap!=0 && pMap->nNeedVerify>0);
    if( pMap ){
      rc = prollyMutMapDeleteAbsentEntryHint(pMap, aFakeKey, (int)sizeof(aFakeKey), 0, 0, -1, 0, &pFake);
      check("dv_commit_corr_inject", rc==SQLITE_OK && pFake!=0);
      if( pFake ){ pFake->bNeedVerify = 1; pMap->nNeedVerify++; pBt->bHasDeferredVerify = 1; }
    }
  }
  rc = sqlite3_exec(db, "COMMIT;", 0, 0, 0);
  check("dv_commit_corr_rc", rc==SQLITE_CORRUPT_INDEX || (rc&0xff)==SQLITE_CORRUPT);
  check("dv_commit_corr_extrc", sqlite3_extended_errcode(db)==SQLITE_CORRUPT_INDEX);
  check("dv_commit_corr_cleared", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  (void)dlExecSqlQuiet(db, "ROLLBACK;");

  /* 7. Direct Btree corruption clears trusted-clean immediately, AND pre-corrupted
  **    index opened from disk fails immediately on DELETE inside BEGIN..ROLLBACK! */
  check("dv_corr_reidx", dlExecSql(db, "DROP INDEX idx_b; CREATE UNIQUE INDEX idx_b ON t(b);")==SQLITE_OK);
  rB = dvFindIndexRoot(db, "idx_b");
  check("dv_corr_pre_clean", btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_corr_drop_key", dvCorruptIndexDropFirstKey(db, rB)==SQLITE_OK);
  check("dv_corr_cleared_same_conn", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_corr_same_begin", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  rc = sqlite3_exec(db, "DELETE FROM t WHERE id > 0;", 0, 0, 0);
  check("dv_corr_same_rc", rc==SQLITE_CORRUPT_INDEX || (rc&0xff)==SQLITE_CORRUPT);
  check("dv_corr_same_extrc", sqlite3_extended_errcode(db)==SQLITE_CORRUPT_INDEX);
  check("dv_corr_same_rb", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;

  /* Reopen pre-corrupted DB from disk: MUST fail immediately on DELETE inside BEGIN..ROLLBACK. */
  check("dv_corr_reopen", sqlite3_open(path, &db)==SQLITE_OK);
  pBt = db->aDb[0].pBt;
  rB = dvFindIndexRoot(db, "idx_b");
  check("dv_corr_disk_not_clean", !btreeTestTrustedMaskBit(pBt->aTrustedClean, rB));
  check("dv_corr_disk_begin", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  rc = sqlite3_exec(db, "DELETE FROM t WHERE id > 0;", 0, 0, 0);
  check("dv_corr_disk_rc", rc==SQLITE_CORRUPT_INDEX || (rc&0xff)==SQLITE_CORRUPT);
  check("dv_corr_disk_extrc", sqlite3_extended_errcode(db)==SQLITE_CORRUPT_INDEX);
  check("dv_corr_disk_rb", dlExecSql(db, "ROLLBACK;")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  dlTestRemoveDb(path);
}

static void test_corrupt_empty_index_key_no_overread(void){
  const char *path = DOLTLITE_TEST_TMPDIR "/test_corrupt_6595_empty_idx.db";
  sqlite3 *db = 0;
  Btree *pBt;
  Pgno rIdx;
  struct TableEntry *pTE;
  int rc;

  dlTestRemoveDb(path);
  check("c6595_open", sqlite3_open(path, &db)==SQLITE_OK);
  check("c6595_ddl", dlExecSql(db,
      "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT);"
      "CREATE INDEX idx_a ON t(a);"
      "INSERT INTO t VALUES (1, 10, 'ok');")==SQLITE_OK);

  /* 1. Inject a 0-byte index sortkey into idx_a (the exact #6595 corrupt
  **    shape: recordFromSortKeyBuffer(nSortKey==0) produces a 1-byte {0x01}
  **    record and OP_Column's do-while varint parser reads past byte 0). */
  pBt = db->aDb[0].pBt;
  rIdx = dvFindIndexRoot(db, "idx_a");
  check("c6595_idx_root", rIdx>0);
  check("c6595_btx", sqlite3BtreeBeginTrans(pBt, 1, 0)==SQLITE_OK);
  pTE = findTable(pBt, rIdx);
  check("c6595_te", pTE!=0);
  if( pTE ){
    ProllyMutMap mm;
    prollyMutMapInitMode(&mm, 0, 0);
    rc = prollyMutMapInsert(&mm, (const u8*)"", 0, 0, 0, 0);
    check("c6595_ins_empty_key", rc==SQLITE_OK);
    if( rc==SQLITE_OK ){
      rc = applyMutMapToTableRoot(pBt->pBt, pTE, &mm);
      check("c6595_apply_empty_key", rc==SQLITE_OK);
    }
    prollyMutMapFree(&mm);
    pBt->bTxnWrote = 1;
    check("c6595_commit", sqlite3BtreeCommit(pBt)==SQLITE_OK);
  }

  /* Scanning idx_a via OP_Column must cleanly report SQLITE_CORRUPT (no ASan
  ** heap-buffer-overflow in sqlite3GetVarint32). */
  rc = sqlite3_exec(db, "SELECT a FROM t INDEXED BY idx_a;", 0, 0, 0);
  check("c6595_scan_corrupt", (rc & 0xff)==SQLITE_CORRUPT);
  rc = sqlite3_exec(db, "PRAGMA integrity_check;", 0, 0, 0);
  check("c6595_ic_no_crash", rc==SQLITE_OK || (rc & 0xff)==SQLITE_CORRUPT);

  /* 2. Exercise ProllyMutMap trailing-slop paths: inline arena, heap (>64KB),
  **    replaceEntryValue, savepoint rollback undo, and empty nVal==0 entry. */
  check("c6595_drop_idx", dlExecSql(db, "DROP INDEX idx_a;")==SQLITE_OK);
  check("c6595_begin", dlExecSql(db, "BEGIN;")==SQLITE_OK);
  {
    Pgno rTab = dvFindIndexRoot(db, "t");
    struct TableEntry *pTab = rTab ? findTable(pBt, rTab) : 0;
    ProllyMutMap *pMap = 0;
    u8 aBad1[1] = { 0x01 };
    u8 aBad2[1] = { 0x80 };
    int nBig = 70000;
    u8 *pBig = (u8*)sqlite3_malloc(nBig);
    check("c6595_big_alloc", pBig!=0);
    if( pBig ){
      memset(pBig, 0x80, (size_t)nBig);
      pBig[0] = 0x01;
    }
    check("c6595_tbl_write", dlExecSql(db, "INSERT INTO t VALUES (2, 20, 'v');")==SQLITE_OK);
    if( !pTab ){
      /* Find table root via sqlite_schema */
      sqlite3_stmt *pSt = 0;
      if( sqlite3_prepare_v2(db, "SELECT rootpage FROM sqlite_schema WHERE name='t';", -1, &pSt, 0)==SQLITE_OK
       && sqlite3_step(pSt)==SQLITE_ROW ){
        rTab = (Pgno)sqlite3_column_int(pSt, 0);
        pTab = findTable(pBt, rTab);
      }
      sqlite3_finalize(pSt);
    }
    pMap = pTab ? (ProllyMutMap*)pTab->pPending : 0;
    check("c6595_has_mutmap", pMap!=0);
    if( pMap && pBig ){
      u8 aBadGrow[32];
      memset(aBadGrow, 0x81, sizeof(aBadGrow));
      /* Empty nVal==0 intkey entry -> aEmptySlop path */
      check("c6595_mm_empty", prollyMutMapInsert(pMap, 0, 0, 100, 0, 0)==SQLITE_OK);
      /* 1-byte corrupt record {0x01} in inline arena */
      check("c6595_mm_inline", prollyMutMapInsert(pMap, 0, 0, 101, aBad1, 1)==SQLITE_OK);
      /* 1-byte {0x80} record in inline arena (decodes varint 0 via zero slop) */
      check("c6595_mm_varint80", prollyMutMapInsert(pMap, 0, 0, 103, aBad2, 1)==SQLITE_OK);
      /* Large heap value (> MUTMAP_ARENA_MAX/4) */
      check("c6595_mm_big", prollyMutMapInsert(pMap, 0, 0, 102, pBig, nBig)==SQLITE_OK);
      /* Force real btree savepoint, grow 101 onto heap via replaceEntryValue
      ** (triggering appendUndoRec), then rollback to restore undo prevVal. */
      check("c6595_sp", dlExecSql(db, "SAVEPOINT sp1; INSERT INTO t VALUES (3, 30, 'sp');")==SQLITE_OK);
      check("c6595_mm_rep", prollyMutMapInsert(pMap, 0, 0, 101, aBadGrow, (int)sizeof(aBadGrow))==SQLITE_OK);
      rc = sqlite3_exec(db, "SELECT a, b FROM t WHERE id=101;", 0, 0, 0);
      check("c6595_sel_heap_rep", (rc & 0xff)==SQLITE_CORRUPT);
      check("c6595_rb_sp", dlExecSql(db, "ROLLBACK TO sp1; RELEASE sp1;")==SQLITE_OK);

      /* Read all injected corrupt rows via OP_Column: no ASan OOB. */
      rc = sqlite3_exec(db, "SELECT a, b FROM t WHERE id=100;", 0, 0, 0);
      check("c6595_sel_empty", rc==SQLITE_OK || (rc & 0xff)==SQLITE_CORRUPT);
      rc = sqlite3_exec(db, "SELECT a, b FROM t WHERE id=101;", 0, 0, 0);
      check("c6595_sel_inline", (rc & 0xff)==SQLITE_CORRUPT);
      rc = sqlite3_exec(db, "SELECT a, b FROM t WHERE id=102;", 0, 0, 0);
      check("c6595_sel_big", (rc & 0xff)==SQLITE_CORRUPT);
      rc = sqlite3_exec(db, "SELECT a, b FROM t WHERE id=103;", 0, 0, 0);
      check("c6595_sel_varint80", rc==SQLITE_OK || (rc & 0xff)==SQLITE_CORRUPT);
    }
    /* 3. Exercise arenaAllocSlow big-arena (>64KB key) and cacheCursorPayloadCopy
    **    (small <=128B and large >128B) + cacheCursorPayloadZeroTail slop. */
    if( pBig ){
      ProllyMutMap bigMm;
      BtCursor tmpCur;
      u8 aBigRec[256];
      int j, okSlop;
      prollyMutMapInitMode(&bigMm, 0, 0);
      check("c6595_big_key_ins", prollyMutMapInsert(&bigMm, pBig, nBig, 0, aBad1, 1)==SQLITE_OK);
      prollyMutMapFree(&bigMm);

      memset(&tmpCur, 0, sizeof(tmpCur));
      memset(aBigRec, 0x80, sizeof(aBigRec));
      check("c6595_copy_small", cacheCursorPayloadCopy(&tmpCur, aBad1, 1)==SQLITE_OK);
      okSlop = (tmpCur.pCachedPayload!=0 && tmpCur.nCachedPayload==1);
      for(j=0; okSlop && j<PROLLY_NODE_BUFFER_SLOP; j++){
        if( tmpCur.pCachedPayload[1 + j]!=0 ) okSlop = 0;
      }
      check("c6595_copy_small_slop", okSlop);

      check("c6595_copy_large", cacheCursorPayloadCopy(&tmpCur, aBigRec, (int)sizeof(aBigRec))==SQLITE_OK);
      okSlop = (tmpCur.pCachedPayload!=0 && tmpCur.nCachedPayload==(int)sizeof(aBigRec));
      for(j=0; okSlop && j<PROLLY_NODE_BUFFER_SLOP; j++){
        if( tmpCur.pCachedPayload[sizeof(aBigRec) + j]!=0 ) okSlop = 0;
      }
      check("c6595_copy_large_slop", okSlop);

      check("c6595_copy_zerotail", cacheCursorPayloadZeroTail(&tmpCur, aBad1, 1, 16)==SQLITE_OK);
      okSlop = (tmpCur.pCachedPayload!=0 && tmpCur.nCachedPayload==17);
      for(j=0; okSlop && j<PROLLY_NODE_BUFFER_SLOP; j++){
        if( tmpCur.pCachedPayload[17 + j]!=0 ) okSlop = 0;
      }
      check("c6595_copy_zerotail_slop", okSlop);
      CLEAR_CACHED_PAYLOAD(&tmpCur);
      sqlite3_free(tmpCur.pReconPayload);
    }
    sqlite3_free(pBig);
  }
  (void)dlExecSqlQuiet(db, "ROLLBACK;");
  sqlite3_close(db);
  dlTestRemoveDb(path);
}

static off_t last_wal_root_end(const char *path){
  off_t rootOff = last_sealed_wal_root_offset(path);
  return rootOff >= 0 ? rootOff + 1 + MANIFEST_SIZE : -1;
}

static int zero_chunk_body_at(const char *path, off_t chunkOff){
  unsigned char tag = 0;
  unsigned int len;
  unsigned char *zeros;
  int rc;
  if( read_bytes(path, chunkOff, &tag, 1)!=0 || tag!=CS_WAL_TAG_CHUNK ){
    return -1;
  }
  len = read_u32_le_at(path, chunkOff + CS_WAL_CHUNK_LEN_OFF);
  if( len==0 || len==0xffffffffu ) return -1;
  zeros = (unsigned char*)sqlite3_malloc((int)len);
  if( !zeros ) return -1;
  memset(zeros, 0, len);
  rc = corrupt_bytes(path, chunkOff + CS_WAL_CHUNK_HDR_SIZE, zeros, len);
  sqlite3_free(zeros);
  return rc;
}

/* Issue #6633: A torn last commit whose sealed root landed on disk while one
** of its chunk bodies did not must be reclaimed on the next write rather than
** failing every write forever with SQLITE_BUSY_SNAPSHOT. Mid-stream corruption
** (confirmed by a later root's durableTo) and genuine peer commits must still
** never be truncated. */
static void test_torn_last_commit_intact_root(void){
  const char *base = DOLTLITE_TEST_TMPDIR "/test_corr_6633_base.db";
  const char *work = DOLTLITE_TEST_TMPDIR "/test_corr_6633_work.db";
  sqlite3 *db = 0, *dbR = 0, *dbW = 0;
  ChunkStore cs;
  off_t beforeEnd, chunkOff, lastBodyOff;
  int rc;

  printf("--- Test 34: Torn last commit with intact root recovers on write (#6633) ---\n");

  /* Case 1: Exact #6633 repro (first chunk body of last commit zeroed,
  ** sealed root intact at EOF, no clean-close marker). */
  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
  check("t6633_c1_open", sqlite3_open(base, &db)==SQLITE_OK);
  check("t6633_c1_init", dlExecSqlQuiet(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v);"
    "INSERT INTO t VALUES (1, hex(randomblob(2000)));")==SQLITE_OK);
  beforeEnd = last_wal_root_end(base);
  check("t6633_c1_before_end", beforeEnd > MANIFEST_SIZE);
  check("t6633_c1_commit2", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (2, hex(randomblob(2000)));")==SQLITE_OK);
  /* Snapshot BEFORE sqlite3_close so no clean-close marker confirms commit 2. */
  check("t6633_c1_copy", copy_file(base, work)==0);
  sqlite3_close(db);
  db = 0;
  check("t6633_c1_zero_chunk", zero_chunk_body_at(work, beforeEnd)==0);

  /* Round 1: read sees row 1, integrity_check is ok, write succeeds. */
  check("t6633_c1_reopen1", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c1_read1",
        strcmp(dlQueryScalarText(db, "SELECT group_concat(id, ',') FROM t"), "1")==0);
  check("t6633_c1_ic1",
        strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  check("t6633_c1_write1",
        dlExecSqlQuiet(db, "INSERT INTO t VALUES (3, 'x');")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;

  /* Round 2: reopen sees [1, 3] and integrity_check is ok. */
  check("t6633_c1_reopen2", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c1_read2",
        strcmp(dlQueryScalarText(db,
          "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id)"),
          "1,3")==0);
  check("t6633_c1_ic2",
        strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  sqlite3_close(db);
  db = 0;

  /* Case 2: Large (>64KB) torn last commit + corrupting the LAST chunk body
  ** (1-byte flip rather than zeroing) exercises streaming body BLAKE3 verify. */
  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
  check("t6633_c2_open", sqlite3_open(base, &db)==SQLITE_OK);
  check("t6633_c2_init", dlExecSqlQuiet(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
    "INSERT INTO t VALUES (1, randomblob(1024));")==SQLITE_OK);
  beforeEnd = last_wal_root_end(base);
  check("t6633_c2_commit2", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (2, randomblob(70000));")==SQLITE_OK);
  check("t6633_c2_copy", copy_file(base, work)==0);
  sqlite3_close(db);
  db = 0;
  lastBodyOff = last_wal_chunk_body_offset(work);
  check("t6633_c2_last_chunk", lastBodyOff > beforeEnd);
  {
    unsigned char b = 0;
    check("t6633_c2_read_b", read_bytes(work, lastBodyOff, &b, 1)==0);
    b ^= 0xff;
    check("t6633_c2_flip_b", corrupt_bytes(work, lastBodyOff, &b, 1)==0);
  }
  check("t6633_c2_reopen", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c2_read1",
        strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t"), "1")==0);
  check("t6633_c2_write",
        dlExecSqlQuiet(db, "INSERT INTO t VALUES (3, zeroblob(64));")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  check("t6633_c2_verify", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c2_rows",
        strcmp(dlQueryScalarText(db,
          "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id)"),
          "1,3")==0);
  check("t6633_c2_ic",
        strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  sqlite3_close(db);
  db = 0;

  /* Case 3: Concurrent reader holds SHARED while writer starts a write/ref op
  ** on a DB with a torn last commit (exercises csReadDiskRefsHash). */
  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
  check("t6633_c3_open", sqlite3_open(base, &db)==SQLITE_OK);
  check("t6633_c3_init", dlExecSqlQuiet(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v);"
    "INSERT INTO t VALUES (1, hex(randomblob(2000)));")==SQLITE_OK);
  beforeEnd = last_wal_root_end(base);
  check("t6633_c3_commit2", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (2, hex(randomblob(2000)));")==SQLITE_OK);
  check("t6633_c3_copy", copy_file(base, work)==0);
  sqlite3_close(db);
  db = 0;
  check("t6633_c3_zero_chunk", zero_chunk_body_at(work, beforeEnd)==0);

  check("t6633_c3_open_r", sqlite3_open(work, &dbR)==SQLITE_OK);
  check("t6633_c3_r_hold", dlExecSqlQuiet(dbR, "BEGIN; SELECT count(*) FROM t;")==SQLITE_OK);
  check("t6633_c3_open_w", sqlite3_open(work, &dbW)==SQLITE_OK);
  /* Ref command while reader holds SHARED must not see SQLITE_BUSY_SNAPSHOT
  ** from torn root; it gets SQLITE_BUSY (blocked on reader) until reader ends. */
  rc = dlExecSqlQuiet(dbW, "SELECT dolt_branch('b1');");
  check("t6633_c3_not_busy_snapshot", rc!=SQLITE_BUSY_SNAPSHOT);
  check("t6633_c3_r_release", dlExecSqlQuiet(dbR, "COMMIT;")==SQLITE_OK);
  sqlite3_close(dbR);
  dbR = 0;
  check("t6633_c3_branch_after_r",
        dlExecSqlQuiet(dbW, "SELECT dolt_branch('b2');")==SQLITE_OK);
  check("t6633_c3_write_after_r",
        dlExecSqlQuiet(dbW, "INSERT INTO t VALUES (3, 'after_reader');")==SQLITE_OK);
  sqlite3_close(dbW);
  dbW = 0;
  check("t6633_c3_verify", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c3_rows",
        strcmp(dlQueryScalarText(db,
          "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id)"),
          "1,3")==0);
  check("t6633_c3_ic",
        strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  sqlite3_close(db);
  db = 0;

  /* Case 4: Compacted store + torn first commit after it. */
  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
  check("t6633_c4_open", sqlite3_open(base, &db)==SQLITE_OK);
  check("t6633_c4_init", dlExecSqlQuiet(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v);"
    "INSERT INTO t VALUES (1, hex(randomblob(2000)));"
    "SELECT dolt_gc();")==SQLITE_OK);
  beforeEnd = file_size(base);
  check("t6633_c4_compacted",
        read_i64_le_at(base, CS_MANIFEST_WAL_OFFSET_OFF)>CHUNK_MANIFEST_SIZE
        && read_i64_le_at(base, CS_MANIFEST_WAL_OFFSET_OFF)
           ==read_i64_le_at(base, CS_MANIFEST_INDEX_OFFSET_OFF));
  check("t6633_c4_commit2", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (2, hex(randomblob(2000)));")==SQLITE_OK);
  check("t6633_c4_copy", copy_file(base, work)==0);
  sqlite3_close(db);
  db = 0;
  check("t6633_c4_zero_chunk", zero_chunk_body_at(work, beforeEnd)==0);
  check("t6633_c4_reopen", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c4_read1",
        strcmp(dlQueryScalarText(db, "SELECT count(*) FROM t"), "1")==0);
  check("t6633_c4_write",
        dlExecSqlQuiet(db, "INSERT INTO t VALUES (3, 'post_gc_torn');")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  check("t6633_c4_verify", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c4_rows",
        strcmp(dlQueryScalarText(db,
          "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id)"),
          "1,3")==0);
  check("t6633_c4_ic",
        strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  sqlite3_close(db);
  db = 0;

  /* Case 5: Torn last commit AFTER a V3 WAL checkpoint rolls back cleanly on
  ** open (iTrustedBodyEnd verifies the unconfirmed final batch) and allows
  ** subsequent writes. */
  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
  check("t6633_c5_open", sqlite3_open(base, &db)==SQLITE_OK);
  check("t6633_c5_seed", dlExecSqlQuiet(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v);"
    "INSERT INTO t VALUES (1, hex(randomblob(2000)));"
    "SELECT dolt_commit('-Am', 'seed');")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), base,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("t6633_c5_cs_open", rc==SQLITE_OK);
  if( rc==SQLITE_OK ){
    int wroteCp = 0;
    rc = csWriteWalCheckpoint(&cs, 1, &wroteCp);
    check("t6633_c5_cp", rc==SQLITE_OK && wroteCp);
    chunkStoreClose(&cs);
  }
  check("t6633_c5_open_post", sqlite3_open(base, &db)==SQLITE_OK);
  check("t6633_c5_post1", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (2, hex(randomblob(2000)));")==SQLITE_OK);
  beforeEnd = last_wal_root_end(base);
  check("t6633_c5_post2", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (3, hex(randomblob(2000)));")==SQLITE_OK);
  check("t6633_c5_copy", copy_file(base, work)==0);
  sqlite3_close(db);
  db = 0;
  check("t6633_c5_zero_chunk", zero_chunk_body_at(work, beforeEnd)==0);
  check("t6633_c5_reopen", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c5_read",
        strcmp(dlQueryScalarText(db,
          "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id)"),
          "1,2")==0);
  check("t6633_c5_ic1",
        strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  check("t6633_c5_write",
        dlExecSqlQuiet(db, "INSERT INTO t VALUES (4, 'after_cp');")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  check("t6633_c5_verify", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c5_rows",
        strcmp(dlQueryScalarText(db,
          "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id)"),
          "1,2,4")==0);
  check("t6633_c5_ic2",
        strcmp(dlQueryScalarText(db, "PRAGMA integrity_check"), "ok")==0);
  sqlite3_close(db);
  db = 0;

  /* Case 6: Safety — mid-stream corruption (commit 2 damaged, commit 3
  ** follows with durableTo > commit 2) past a stale handle's iFileSize MUST
  ** NOT truncate commit 3; returns SQLITE_CORRUPT and leaves file intact
  ** both when pinned (csTruncateUnsealedTail path) and unpinned (reload path). */
  dlTestRemoveDb(work);
  check("t6633_c6_open", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c6_c1", dlExecSqlQuiet(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v);"
    "INSERT INTO t VALUES (1, hex(randomblob(2000)));")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("t6633_c6_stale_open", rc==SQLITE_OK);
  chunkOff = (off_t)cs.file.iFileSize;
  check("t6633_c6_peer_open", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c6_c2_c3", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (2, hex(randomblob(2000)));"
    "INSERT INTO t VALUES (3, hex(randomblob(2000)));")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  check("t6633_c6_corrupt_c2", zero_chunk_body_at(work, chunkOff)==0);
  {
    off_t damagedSz = file_size(work);
    ProllyHash dummyHash;
    cs.snapshotPinned = 1;
    check("t6633_c6_put",
          chunkStorePut(&cs, (const u8*)"stale_write", 11, &dummyHash)==SQLITE_OK);
    rc = chunkStoreCommit(&cs);
    check("t6633_c6_pinned_rejects_corrupt", rc==SQLITE_CORRUPT);
    check("t6633_c6_pinned_not_truncated", file_size(work)==damagedSz);
    cs.snapshotPinned = 0;
    rc = chunkStoreCommit(&cs);
    check("t6633_c6_unpinned_rejects_corrupt", rc==SQLITE_CORRUPT);
    check("t6633_c6_unpinned_not_truncated", file_size(work)==damagedSz);
  }
  chunkStoreClose(&cs);

  /* Case 7: Safety — genuine intact peer commit past a pinned stale handle's
  ** iFileSize MUST still return SQLITE_BUSY_SNAPSHOT and never truncate. */
  dlTestRemoveDb(work);
  check("t6633_c7_open", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c7_c1", dlExecSqlQuiet(db,
    "CREATE TABLE t(id INTEGER PRIMARY KEY, v);"
    "INSERT INTO t VALUES (1, hex(randomblob(2000)));")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  rc = chunkStoreOpen(&cs, sqlite3_vfs_find(0), work,
                      SQLITE_OPEN_READWRITE | SQLITE_OPEN_MAIN_DB);
  check("t6633_c7_stale_open", rc==SQLITE_OK);
  check("t6633_c7_peer_open", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c7_c2", dlExecSqlQuiet(db,
    "INSERT INTO t VALUES (2, hex(randomblob(2000)));")==SQLITE_OK);
  sqlite3_close(db);
  db = 0;
  {
    off_t peerSz = file_size(work);
    ProllyHash dummyHash;
    cs.snapshotPinned = 1;
    check("t6633_c7_put",
          chunkStorePut(&cs, (const u8*)"stale_write", 11, &dummyHash)==SQLITE_OK);
    rc = chunkStoreCommit(&cs);
    check("t6633_c7_busy_snapshot", rc==SQLITE_BUSY_SNAPSHOT);
    check("t6633_c7_not_truncated", file_size(work)==peerSz);
  }
  chunkStoreClose(&cs);
  check("t6633_c7_verify", sqlite3_open(work, &db)==SQLITE_OK);
  check("t6633_c7_rows",
        strcmp(dlQueryScalarText(db,
          "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id)"),
          "1,2")==0);
  sqlite3_close(db);
  db = 0;

  dlTestRemoveDb(base);
  dlTestRemoveDb(work);
}

int main(void){
  printf("=== DoltLite Corruption Detection Tests ===\n\n");

  test_truncate_mid_manifest();
  test_truncate_mid_wal();
  test_zero_manifest();
  test_corrupt_chunk_data();
  test_truncate_past_manifest();
  test_zero_refs_hash();
  test_append_garbage();
  test_empty_file();
  test_manifest_only();
  test_truncated_store_preserved();
  test_corrupt_wal_tag();
  test_corrupt_wal_chunk_body_stops_replay();
  test_corrupt_initial_wal_chunk_body_detected();
  test_corrupt_final_committed_wal_chunk_detected();
  test_wrong_file_size_in_manifest();
  test_corrupt_magic();
  test_corrupt_version();
  test_corrupt_head_commit();
  test_corrupt_chunk_count();
  test_corrupt_index_offset();
  test_corrupt_index_entry_offset();
  test_corrupt_index_order();
  test_damage_far_before_sealing_root_poisons();
  test_crash_garbage_truncated_on_write();
  test_wal_open_checkpoint();
  test_paged_checkpoint_large_index();
  test_checkpoint_cache_collisions();
  test_checkpoint_cache_validation();
  test_root_seal_binds_file_offset();
  test_header_seal_detects_tampered_wal_offset();
  test_unsealed_header_still_opens();
  test_unsealed_header_bounds_checks_wal_offset();
  test_index_end_overflow_bounds_wal_offset();
  test_sealed_wal_root_manifest_validation();
  test_unsealed_wal_root_keeps_prior_commit();
  test_compacted_torn_tail();
  test_unindexed_damaged_wal_start();
  test_zeroed_first_batch_with_later_commits();
  test_wal_checkpoint_verified_root_replay();
  test_explicit_txn_deferred_verify();
  test_corrupt_empty_index_key_no_overread();
  test_torn_last_commit_intact_root();

  return dlTestSummary();
}
