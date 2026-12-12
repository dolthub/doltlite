/*
** DoltLite libFuzzer SQL + VDBE harness modeled on SQLite's test/ossfuzz.c.
**
** Executes fuzzed SQL statements against an in-memory DoltLite Prolly
** database (DOLTLITE_PROLLY=1), exercising both SQLite's parser/planner/VDBE
** and DoltLite's Prolly B-tree, version-control functions, JSON diff, and
** system virtual tables.
**
** Input format matches upstream test/ossfuzz.c:
**   - If size >= 3 and data[1] == '\n', data[0] is a selector byte
**     (bit 0 enables foreign keys; remaining bits bound output row count),
**     and data[2..] is the SQL text.
**   - Otherwise a default selector (0xfd) is used and data[0..] is SQL text.
*/
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include "sqlite3.h"

#define FUZZ_MAX_INPUT_BYTES (64 * 1024)
#define FUZZ_TIMEOUT_MS      5000

typedef struct FuzzCtx {
  sqlite3 *db;
  sqlite3_int64 iCutoffTime;
  unsigned execCnt;
} FuzzCtx;

static sqlite3_int64 timeOfDay(void) {
  static sqlite3_vfs *clockVfs = 0;
  sqlite3_int64 t = 0;
  if (clockVfs == 0) {
    clockVfs = sqlite3_vfs_find(0);
    if (clockVfs == 0) return 0;
  }
  if (clockVfs->iVersion >= 2 && clockVfs->xCurrentTimeInt64 != 0) {
    clockVfs->xCurrentTimeInt64(clockVfs, &t);
  } else if (clockVfs->xCurrentTime != 0) {
    double r = 0.0;
    clockVfs->xCurrentTime(clockVfs, &r);
    t = (sqlite3_int64)(r * 86400000.0);
  }
  return t;
}

static int progress_handler(void *pClientData) {
  FuzzCtx *p = (FuzzCtx *)pClientData;
  return timeOfDay() >= p->iCutoffTime;
}

/*
** Keep fuzzing hermetic and bounded:
** - Block verbose debug pragmas (same as upstream ossfuzz.c) and global
**   directory pragmas.
** - Allow ATTACH only for in-memory/temp databases (blocks disk ATTACH and
**   VACUUM INTO file writes while allowing in-memory VACUUM).
** - Block DoltLite commands that write external files or contact remotes.
*/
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

static int exec_handler(void *pClientData, int argc, char **argv, char **namev) {
  FuzzCtx *p = (FuzzCtx *)pClientData;
  int i;
  (void)namev;
  if (argv) {
    for (i = 0; i < argc; i++) {
      sqlite3_free(sqlite3_mprintf("%s", argv[i] ? argv[i] : ""));
    }
  }
  if (p->execCnt == 0) return 1;
  p->execCnt--;
  return p->execCnt == 0 || progress_handler(pClientData);
}

int LLVMFuzzerTestOneInput(const uint8_t *data, size_t size) {
  char *zErrMsg = 0;
  uint8_t uSelector;
  int rc;
  char *zSql;
  FuzzCtx cx;

  memset(&cx, 0, sizeof(cx));
  if (size < 3 || size > FUZZ_MAX_INPUT_BYTES) return 0;

  if (data[1] == '\n') {
    uSelector = data[0];
    data += 2;
    size -= 2;
  } else {
    uSelector = 0xfd;
  }

  if (sqlite3_initialize()) return 0;
  rc = sqlite3_open_v2("fuzz.db", &cx.db,
           SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_MEMORY, 0);
  if (rc != SQLITE_OK || cx.db == 0) {
    if (cx.db) sqlite3_close(cx.db);
    return 0;
  }

  cx.iCutoffTime = timeOfDay() + FUZZ_TIMEOUT_MS;
#ifndef SQLITE_OMIT_PROGRESS_CALLBACK
  sqlite3_progress_handler(cx.db, 10, progress_handler, (void *)&cx);
#endif

  sqlite3_limit(cx.db, SQLITE_LIMIT_VDBE_OP, 25000);
  sqlite3_limit(cx.db, SQLITE_LIMIT_LIKE_PATTERN_LENGTH, 250);
  sqlite3_limit(cx.db, SQLITE_LIMIT_LENGTH, 50000);
  sqlite3_hard_heap_limit64(20000000);

  sqlite3_db_config(cx.db, SQLITE_DBCONFIG_ENABLE_FKEY, uSelector & 1, &rc);
  uSelector >>= 1;
  cx.execCnt = (unsigned)uSelector + 1U;

  sqlite3_set_authorizer(cx.db, fuzz_authorizer, 0);

  zSql = sqlite3_mprintf("%.*s", (int)size, (const char *)data);
  if (zSql != 0) {
#ifndef SQLITE_OMIT_COMPLETE
    sqlite3_complete(zSql);
#endif
    sqlite3_exec(cx.db, zSql, exec_handler, (void *)&cx, &zErrMsg);
  }

  sqlite3_free(zErrMsg);
  sqlite3_free(zSql);
  sqlite3_hard_heap_limit64(0);
  sqlite3_close(cx.db);
  return 0;
}
