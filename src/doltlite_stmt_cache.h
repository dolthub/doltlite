/*
** Per-connection auto-parameterized statement template cache.
**
** Reuses compiled VDBE programs across repeated SQL statements that differ
** only in literal constants (SELECT / INSERT / REPLACE / UPDATE / DELETE),
** while preserving exact SQLite API semantics (sqlite3_sql, sqlite3_expanded_sql,
** sqlite3_bind_parameter_count, sqlite3_next_stmt, sqlite3_close, error codes,
** and invalidation on schema/PRAGMA/DoltLite ref changes).
*/
#ifndef DOLTLITE_STMT_CACHE_H
#define DOLTLITE_STMT_CACHE_H

#ifdef DOLTLITE_PROLLY

typedef struct DoltliteStmtCache DoltliteStmtCache;

typedef struct DoltliteStmtCanon DoltliteStmtCanon;
struct DoltliteStmtCanon {
  const char *zTemplate;  /* Canonical template in cache->zTmpTemplate */
  int nTemplate;          /* Byte length of zTemplate */
  const char *zOrigSql;   /* Start of original SQL slice */
  int nOrigSql;           /* Byte length of original SQL slice */
  const char *zOrigTail;  /* Tail pointer into caller's zSql */
  u64 hash;               /* 64-bit hash of zTemplate */
  u32 schemaHash;         /* Fingerprint of schema cookies & generations */
  u32 gen;                /* db->iStmtCacheGen at canonicalization time */
  u8 prepFlags;           /* Caller's prepFlags */
  u8 hookMask;            /* Update / preupdate hook presence mask */
  u16 nParams;            /* Number of extracted parameters */
  int nValBytes;          /* Total bytes used in cache->pTmpValBuf */
};

/*
** Canonicalize zSql and attempt to check out an idle cached VDBE.
** Returns:
**   1  : Cache HIT. *ppStmt is ready to run, *pzTail is set, db error cleared.
**   0  : Cache MISS, cacheable. *pOut is populated for template compilation.
**  -1  : Bypass cache (not eligible or unsupported syntax).
*/
int doltliteStmtCacheCheckout(
  sqlite3 *db,
  const char *zSql,
  int nBytes,
  u32 prepFlags,
  sqlite3_stmt **ppStmt,
  const char **pzTail,
  DoltliteStmtCanon *pOut
);

/*
** Validate a freshly compiled template VDBE and store it in the cache.
** On success (return 1), binds extracted params, installs exact original
** zSql, marks the slot inUse=1, and returns 1.
** On rejection (return 0), leaves pVdbe untouched for caller to finalize
** and fall back to compiling the original SQL normally.
*/
int doltliteStmtCacheStore(
  sqlite3 *db,
  Vdbe *pVdbe,
  const DoltliteStmtCanon *pCanon
);

/*
** Attempt to return a checked-out cached VDBE back to the cache after
** sqlite3VdbeReset(p) returned rc.
** Returns 1 if retained in cache (caller must NOT call sqlite3VdbeDelete).
** Returns 0 if not retainable (slot detached; caller must delete p).
*/
int doltliteStmtCacheRelease(Vdbe *p, int rc);

/*
** Detach a VDBE from its cache slot without deleting the VDBE.
** Clears p->pStmtCacheSlot and clears p->zSql if it aliases slot->zOrigSql.
*/
void doltliteStmtCacheDetach(Vdbe *p);

/*
** Return non-zero if p is an auto-parameterized cached statement.
*/
int doltliteStmtIsAutoParam(Vdbe *p);

/*
** Move the freshly allocated zSql from pOld (now holding the old auto-param
** state after sqlite3VdbeSwap) onto pActive (the newly reprepared VDBE).
*/
void doltliteStmtCacheFinishReprepare(Vdbe *pOld, Vdbe *pActive);

/*
** Free all idle cached VDBEs on db (keeping the cache container intact).
*/
void doltliteStmtCacheFlushIdle(sqlite3 *db);

/*
** Free all cached VDBEs and destroy db->pStmtCache on connection close.
*/
void doltliteStmtCacheDestroy(sqlite3 *db);

/*
** Fast prepare_v2 entry point when db->mutex is already held (sqlite3_exec).
*/
int sqlite3PrepareV2Locked(
  sqlite3 *db,
  const char *zSql,
  int nBytes,
  sqlite3_stmt **ppStmt,
  const char **pzTail
);

#endif /* DOLTLITE_PROLLY */
#endif /* DOLTLITE_STMT_CACHE_H */
