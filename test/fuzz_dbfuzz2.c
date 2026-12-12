/*
** DoltLite corrupt-database libFuzzer harness modeled on SQLite's
** test/dbfuzz2.c.
**
** Feeds fuzzed database images into sqlite3_deserialize() (which routes
** "CTLD" chunk-store images through doltliteBtreeDeserialize() over a
** private in-memory VFS and "SQLite format 3" images through stock SQLite's
** memdb reopen), then runs the dbfuzz2 SQL workload plus DoltLite VC probe
** and commit queries against the opened database.
**
** Half of all mutations also run a bottom-up chunk-store hash-repair and
** manifest-reseal pass so mutated Prolly nodes, catalogs, commits, working
** sets, and refs pass BLAKE3 integrity verification and reach deeper B-tree,
** VDBE, and version-control code paths; the other half keep raw mutations to
** exercise tamper detection and corrupt header/WAL/SQLite-page handling.
*/
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "sqliteInt.h"
#include "chunk_store_int.h"
#include "prolly_hash.h"

#define DBFUZZ2_MAX_INPUT_BYTES (4 * 1024 * 1024)
#define DBFUZZ2_MAX_DB_BYTES    (32 * 1024 * 1024)
#define DBFUZZ2_MAX_PROGRESS_CB 100000
#define DBFUZZ2_MAX_HASH_REMAPS 64

size_t LLVMFuzzerMutate(uint8_t *Data, size_t Size, size_t MaxSize);

typedef struct HashRemap {
  uint8_t oldH[PROLLY_HASH_SIZE];
  uint8_t newH[PROLLY_HASH_SIZE];
} HashRemap;

static void applyHashRemaps(
  uint8_t *buf,
  size_t len,
  const HashRemap *aMap,
  int nMap,
  const uint8_t aFirstByte[256]
) {
  size_t off;
  int k;
  if (nMap <= 0 || len < PROLLY_HASH_SIZE || len > 65536) return;
  for (off = 0; off + PROLLY_HASH_SIZE <= len; ) {
    if (!aFirstByte[buf[off]]) {
      off++;
      continue;
    }
    for (k = 0; k < nMap; k++) {
      if (memcmp(buf + off, aMap[k].oldH, PROLLY_HASH_SIZE) == 0) {
        memcpy(buf + off, aMap[k].newH, PROLLY_HASH_SIZE);
        off += PROLLY_HASH_SIZE;
        goto next_off;
      }
    }
    off++;
  next_off:
    ;
  }
}

/*
** Bottom-up WAL chunk rehash + hash-reference propagation + manifest reseal.
** Keeps mutated chunk bodies reachable through BLAKE3 verification.
*/
static void repairChunkStoreHashes(uint8_t *data, size_t size) {
  HashRemap aMap[DBFUZZ2_MAX_HASH_REMAPS];
  uint8_t aFirstByte[256];
  int nMap = 0;
  i64 iWalOff;
  size_t pos;

  if (size < CHUNK_MANIFEST_SIZE) return;
  if (CS_READ_U32(data + CS_MANIFEST_MAGIC_OFF) != CHUNK_STORE_MAGIC) return;

  memset(aFirstByte, 0, sizeof(aFirstByte));
  iWalOff = CS_READ_I64(data + CS_MANIFEST_WAL_OFFSET_OFF);

  if (iWalOff >= CHUNK_MANIFEST_SIZE && (uint64_t)iWalOff < (uint64_t)size) {
    pos = (size_t)iWalOff;
    while (pos < size) {
      uint8_t tag = data[pos];
      if (tag == CS_WAL_TAG_CHUNK) {
        uint32_t len;
        uint8_t *body;
        uint8_t *stored;
        ProllyHash actual;
        if (size - pos < CS_WAL_CHUNK_HDR_SIZE) break;
        len = CS_READ_U32(data + pos + CS_WAL_CHUNK_LEN_OFF);
        if ((size_t)len > size - pos - CS_WAL_CHUNK_HDR_SIZE) break;
        if (len > 0x7fffffffu) break;
        body = data + pos + CS_WAL_CHUNK_HDR_SIZE;
        stored = data + pos + CS_WAL_CHUNK_HASH_OFF;
        applyHashRemaps(body, (size_t)len, aMap, nMap, aFirstByte);
        prollyHashCompute(body, (int)len, &actual);
        if (memcmp(stored, actual.data, PROLLY_HASH_SIZE) != 0) {
          if (nMap < DBFUZZ2_MAX_HASH_REMAPS) {
            memcpy(aMap[nMap].oldH, stored, PROLLY_HASH_SIZE);
            memcpy(aMap[nMap].newH, actual.data, PROLLY_HASH_SIZE);
            aFirstByte[stored[0]] = 1;
            nMap++;
          }
          memcpy(stored, actual.data, PROLLY_HASH_SIZE);
        }
        pos += CS_WAL_CHUNK_HDR_SIZE + (size_t)len;
      } else if (tag == CS_WAL_TAG_ROOT) {
        if (size - pos < 1 + CHUNK_MANIFEST_SIZE) break;
        applyHashRemaps(data + pos + 1, CHUNK_MANIFEST_SIZE, aMap, nMap, aFirstByte);
        csManifestSeal(data + pos + 1, (i64)pos);
        pos += 1 + CHUNK_MANIFEST_SIZE;
      } else {
        break;
      }
    }
  }

  applyHashRemaps(data, CHUNK_MANIFEST_SIZE, aMap, nMap, aFirstByte);
  csManifestSeal(data, 0);
}

size_t LLVMFuzzerCustomMutator(
  uint8_t *Data,
  size_t Size,
  size_t MaxSize,
  unsigned int Seed
) {
  Size = LLVMFuzzerMutate(Data, Size, MaxSize);
  if ((Seed & 1u) != 0) {
    repairChunkStoreHashes(Data, Size);
  }
  return Size;
}

static const char *const azSql[] = {
  "PRAGMA integrity_check;",
  "SELECT * FROM sqlite_schema;",
  "SELECT sum(length(name)) FROM dbstat;",
  "SELECT count(*) FROM dolt_branches;",
  "SELECT count(*) FROM dolt_log;",
  "SELECT count(*) FROM dolt_status;",
  "SELECT count(*) FROM dolt_tags;",
  "SELECT * FROM dolt_diff_summary('HEAD~1', 'WORKING');",
  "SELECT * FROM dolt_diff_t1;",
  "UPDATE t1 SET b=a, a=b WHERE a<b;",
  "ALTER TABLE t1 RENAME TO alkjalkjdfiiiwuer987lkjwer82mx97sf98788s9789s;",
  "INSERT INTO t3 SELECT * FROM t2;",
  "DELETE FROM t3 WHERE x IN (SELECT x FROM t4);",
  "REINDEX;",
  "SELECT dolt_commit('-A', '-m', 'fuzz');",
  "DROP TABLE t3;",
  "VACUUM;",
};

static int progress_handler(void *pClientData) {
  int *pCb = (int *)pClientData;
  (*pCb)++;
  return *pCb >= DBFUZZ2_MAX_PROGRESS_CB;
}

static int fuzz_authorizer(
  void *pNotUsed,
  int eCode,
  const char *zArg1,
  const char *zArg2,
  const char *zArg3,
  const char *zArg4
) {
  (void)pNotUsed;
  (void)zArg3;
  (void)zArg4;

  if (eCode == SQLITE_PRAGMA && zArg1 != 0) {
    if (sqlite3_strnicmp("vdbe_", zArg1, 5) == 0
     || sqlite3_stricmp("parser_trace", zArg1) == 0
     || sqlite3_stricmp("temp_store_directory", zArg1) == 0
     || sqlite3_stricmp("data_store_directory", zArg1) == 0) {
      return SQLITE_DENY;
    }
  } else if (eCode == SQLITE_ATTACH) {
    if (zArg1 != 0 && zArg1[0] != '\0'
     && sqlite3_stricmp(zArg1, ":memory:") != 0) {
      return SQLITE_DENY;
    }
  } else if (eCode == SQLITE_FUNCTION && zArg2 != 0) {
    if (sqlite3_stricmp(zArg2, "dolt_dump") == 0
     || sqlite3_stricmp(zArg2, "dolt_remote") == 0
     || sqlite3_stricmp(zArg2, "dolt_push") == 0
     || sqlite3_stricmp(zArg2, "dolt_fetch") == 0
     || sqlite3_stricmp(zArg2, "dolt_pull") == 0
     || sqlite3_stricmp(zArg2, "dolt_clone") == 0
     || sqlite3_strnicmp(zArg2, "dolt_creds", 10) == 0
     || sqlite3_stricmp(zArg2, "load_extension") == 0) {
      return SQLITE_DENY;
    }
  }
  return SQLITE_OK;
}

int LLVMFuzzerTestOneInput(const uint8_t *aData, size_t nByte) {
  unsigned char *a;
  sqlite3 *db = 0;
  int rc;
  int i;
  int nCb = 0;
  sqlite3_int64 szMax = DBFUZZ2_MAX_DB_BYTES;

  if (nByte > DBFUZZ2_MAX_INPUT_BYTES) return 0;
  if (sqlite3_initialize()) return 0;

  rc = sqlite3_open(0, &db);
  if (rc != SQLITE_OK || db == 0) {
    if (db) sqlite3_close(db);
    return 0;
  }

  a = (unsigned char *)sqlite3_malloc64(nByte + 1);
  if (a == 0) {
    sqlite3_close(db);
    return 0;
  }
  if (nByte > 0) {
    memcpy(a, aData, nByte);
  }
  a[nByte] = 0;

  rc = sqlite3_deserialize(db, "main", a,
                           (sqlite3_int64)nByte, (sqlite3_int64)nByte,
                           SQLITE_DESERIALIZE_RESIZEABLE |
                           SQLITE_DESERIALIZE_FREEONCLOSE);
  if (rc == SQLITE_OK) {
#ifdef SQLITE_FCNTL_SIZE_LIMIT
    sqlite3_file_control(db, "main", SQLITE_FCNTL_SIZE_LIMIT, &szMax);
#endif
    sqlite3_limit(db, SQLITE_LIMIT_VDBE_OP, 25000);
    sqlite3_limit(db, SQLITE_LIMIT_LENGTH, 1000000);
    sqlite3_hard_heap_limit64(64 * 1024 * 1024);
    sqlite3_set_authorizer(db, fuzz_authorizer, 0);
#ifndef SQLITE_OMIT_PROGRESS_CALLBACK
    sqlite3_progress_handler(db, 10, progress_handler, &nCb);
#endif
#ifdef SQLITE_TESTCTRL_PRNG_SEED
    sqlite3_test_control(SQLITE_TESTCTRL_PRNG_SEED, 1, db);
#endif
    for (i = 0; i < (int)(sizeof(azSql) / sizeof(azSql[0])); i++) {
      char *zErr = 0;
      nCb = 0;
      (void)sqlite3_exec(db, azSql[i], 0, 0, &zErr);
      sqlite3_free(zErr);
    }
  }

  sqlite3_hard_heap_limit64(0);
  (void)sqlite3_close(db);
  return 0;
}
