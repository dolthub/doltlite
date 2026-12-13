

#ifndef SQLITE_CHUNK_STORE_H
#define SQLITE_CHUNK_STORE_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_wal.h"
#include "chunk_refs.h"
#include "chunk_index.h"
#include "chunk_staging.h"
#include "chunk_file.h"
#include "prolly_stats.h"

#define CHUNK_STORE_MAGIC 0x444C5443
#define CHUNK_STORE_VERSION 13
#define CS_REFS_FORMAT 8
#define CHUNK_MANIFEST_SIZE 192
#define CHUNK_INDEX_ENTRY_SIZE 32

#define CS_READ_U32(p) (             \
  (u32)(((const u8*)(p))[0])       | \
  (u32)(((const u8*)(p))[1]) << 8  | \
  (u32)(((const u8*)(p))[2]) << 16 | \
  (u32)(((const u8*)(p))[3]) << 24   \
)

#define CS_WRITE_U32(p, v) do {      \
  ((u8*)(p))[0] = (u8)((v));        \
  ((u8*)(p))[1] = (u8)((v) >> 8);   \
  ((u8*)(p))[2] = (u8)((v) >> 16);  \
  ((u8*)(p))[3] = (u8)((v) >> 24);  \
} while(0)

#define CS_READ_I64(p) (                  \
  (i64)((u64)(((const u8*)(p))[0])      ) | \
  (i64)((u64)(((const u8*)(p))[1]) << 8 ) | \
  (i64)((u64)(((const u8*)(p))[2]) << 16) | \
  (i64)((u64)(((const u8*)(p))[3]) << 24) | \
  (i64)((u64)(((const u8*)(p))[4]) << 32) | \
  (i64)((u64)(((const u8*)(p))[5]) << 40) | \
  (i64)((u64)(((const u8*)(p))[6]) << 48) | \
  (i64)((u64)(((const u8*)(p))[7]) << 56)   \
)

#define CS_WRITE_I64(p, v) do {            \
  ((u8*)(p))[0] = (u8)((u64)(v));         \
  ((u8*)(p))[1] = (u8)((u64)(v) >> 8);    \
  ((u8*)(p))[2] = (u8)((u64)(v) >> 16);   \
  ((u8*)(p))[3] = (u8)((u64)(v) >> 24);   \
  ((u8*)(p))[4] = (u8)((u64)(v) >> 32);   \
  ((u8*)(p))[5] = (u8)((u64)(v) >> 40);   \
  ((u8*)(p))[6] = (u8)((u64)(v) >> 48);   \
  ((u8*)(p))[7] = (u8)((u64)(v) >> 56);   \
} while(0)

#define CS_MANIFEST_MAGIC_OFF        0
#define CS_MANIFEST_VERSION_OFF      4
/* Checkpoint is ordinary WAL chunks; unknown stamps replay them. */
#define CS_MANIFEST_CHECKPOINT_MAGIC_OFF 8
#define CS_MANIFEST_CHECKPOINT_OFFSET_OFF 12
#define CS_MANIFEST_CHECKPOINT_SIZE_OFF 20
#define CS_MANIFEST_CHUNK_COUNT_OFF  28
#define CS_MANIFEST_INDEX_OFFSET_OFF 32
/* Root commit metadata (zero in legacy / offset-0 header):
**   DURABLE_TO: valid prefix at batch start. Damage below is mid-stream
**     corruption; at/above every sealed DURABLE_TO is a torn tail.
**   BATCH_START: first byte of the batch. Without powersafe-overwrite this
**     is a fresh sector, so it can sit past DURABLE_TO (unwritten gap).
**   NEXT_OFF: sector-aligned start of the next batch; replay skips the gap.
**   SELF_HASH: hash of the manifest with this field zeroed plus the root's
**     file offset. A WAL root with a missing or wrong hash is a torn tail,
**     not a commit. An all-zero hash on the offset-0 header is a pre-seal
**     file and still opens. */
#define CS_MANIFEST_DURABLE_TO_OFF   44
#define CS_MANIFEST_NEXT_OFF_OFF     52
#define CS_MANIFEST_BATCH_START_OFF  60
#define CS_MANIFEST_CHECKPOINT_REPLAY_OFF 68
#define CS_MANIFEST_CHECKPOINT_DATA_END_OFF 76
#define CS_MANIFEST_WAL_OFFSET_OFF   84
/* Eight bytes, though this build reads no index past INT_MAX bytes. */
#define CS_MANIFEST_INDEX_SIZE_OFF   92
/* Zero. A bit set here is a format this build does not read. */
#define CS_MANIFEST_FLAGS_OFF        100
#define CS_MANIFEST_REFS_HASH_OFF    104
#define CS_MANIFEST_SELF_HASH_OFF    124
#define CS_MANIFEST_CHECKPOINT_HASH_OFF 144
#define CS_MANIFEST_CHECKPOINT_COUNT_OFF 164
/* Minted when the file is created and carried by every later manifest,
** including the one gc writes. Tells this file from another at its path. */
#define CS_MANIFEST_STORE_ID_OFF 168
#define CS_STORE_ID_SIZE 16

#define CS_MANIFEST_HASH_LEGACY 0
#define CS_MANIFEST_HASH_OK     1
#define CS_MANIFEST_HASH_BAD    2

#define CS_WAL_TAG_CHUNK  0x01
#define CS_WAL_TAG_ROOT   0x02
#define CS_WAL_CHECKPOINT_MAGIC_V1 0x31504b43
#define CS_WAL_CHECKPOINT_MAGIC_V2 0x32504b43
/* V3 names a directory of up to CS_INDEX_MAX_RUNS page trees instead of one
** tree, so a checkpoint rewrites only its newest runs. Readers that predate
** it find no checkpoint and replay the whole WAL. */
#define CS_WAL_CHECKPOINT_MAGIC_V3 0x33504b43
#define CS_CHECKPOINT_IS_TREE(m) \
  ((m)==CS_WAL_CHECKPOINT_MAGIC_V2 || (m)==CS_WAL_CHECKPOINT_MAGIC_V3)
#define CS_INDEX_DIR_MAGIC 0x52444943
#define CS_INDEX_DIR_RUN_SIZE (8+4+PROLLY_HASH_SIZE+4+8)
/* A checkpoint folds in its newest remaining run while that run holds at
** most this many times the entries gathered so far. */
#define CS_WAL_CHECKPOINT_RUN_RATIO 4
#define CS_WAL_CHUNK_HASH_OFF  1
#define CS_WAL_CHUNK_LEN_OFF   (1 + PROLLY_HASH_SIZE)
#define CS_WAL_CHUNK_HDR_SIZE  (1 + PROLLY_HASH_SIZE + 4)

/* When a checkpoint becomes due, whichever limit is reached first. Both are
** overridable at runtime: DOLTLITE_WAL_CHECKPOINT_THRESHOLD in bytes and
** DOLTLITE_WAL_CHECKPOINT_CHUNKS in records. */
#ifndef CS_WAL_CHECKPOINT_BYTES
# define CS_WAL_CHECKPOINT_BYTES  (8*1024*1024)
#endif
#ifndef CS_WAL_CHECKPOINT_CHUNKS
# define CS_WAL_CHECKPOINT_CHUNKS 2048
#endif

/* A run of small commits zero-fills CS_ZERO_TAIL_BYTES past the logical end,
** so the commits that follow overwrite written blocks instead of growing the
** file: syncing a file that grew costs a filesystem journal commit as well.
** Both small (<= 128 KiB) and medium (128 KiB..192 KiB, e.g. consecutive
** CREATE INDEX commits) bursts refill 1 MiB past the commit end so every
** refill lands in a single pwrite without stalling mid-burst or spilling an
** oversized unused tail into subsequent read workloads. Larger commits (> 192
** KiB) gain nothing and append as before. Open and recovery still recognize
** up to CS_ZERO_TAIL_MAX_BYTES (4 MiB) of zeros.
** The inherited suites that testfixture runs measure the file and count
** its writes, so that build appends as stock expects. */
#ifdef SQLITE_TEST
# define CS_ZERO_TAIL_ENABLED   0
#else
# define CS_ZERO_TAIL_ENABLED   1
#endif
#define CS_ZERO_TAIL_BYTES        (1024*1024)
#define CS_ZERO_TAIL_MEDIUM_BYTES (1024*1024)
#define CS_ZERO_TAIL_MAX_BYTES    (4*1024*1024)
#define CS_ZERO_TAIL_SMALL_COMMIT (128*1024)
#define CS_ZERO_TAIL_MAX_COMMIT   (192*1024)
/* Minimum zero-tail probe; larger sectors scale up to CS_MAX_SECTOR_SIZE. */
#define CS_ZERO_TAIL_PROBE      4096
#define CS_MIN_SECTOR_SIZE      512
#define CS_MAX_SECTOR_SIZE      65536

/* Scan/replay read window. Heap-allocated by its users: a buffer this size
** exceeds the whole stack in small-stack builds (wasm defaults to 64K). */
#define CS_SCAN_WINDOW 65536
/* Backward root scan reads a window plus the 4-byte overlap it re-examines. */
#define CS_ROOT_SCAN_WINDOW (CS_SCAN_WINDOW + 4)

#define CS_INDEX_PAGE_LEAF_MAGIC 0x314c5049
#define CS_INDEX_PAGE_INTERNAL_MAGIC 0x31495049
#define CS_INDEX_PAGE_SIZE 4096
#define CS_INDEX_PAGE_HEADER_SIZE 8
#define CS_INDEX_CHILD_SIZE (PROLLY_HASH_SIZE + 8 + 4 + PROLLY_HASH_SIZE)

/* A working set opens with "DWS" and its version. */
#define WS_FORMAT_VERSION    6
#define WS_VERSION_SIZE     4
static inline void chunkStoreWorkingSetHeader(u8 *p){
  p[0] = 'D'; p[1] = 'W'; p[2] = 'S'; p[3] = WS_FORMAT_VERSION;
}
#define WS_WORKING_CAT_OFF  WS_VERSION_SIZE
#define WS_WORKING_COMMIT_OFF (WS_WORKING_CAT_OFF + PROLLY_HASH_SIZE)
#define WS_STAGED_OFF       (WS_WORKING_COMMIT_OFF + PROLLY_HASH_SIZE)
#define WS_MERGING_OFF      (WS_STAGED_OFF + PROLLY_HASH_SIZE)
#define WS_MERGE_COMMIT_OFF (WS_MERGING_OFF + 1)
#define WS_CONFLICTS_OFF    (WS_MERGE_COMMIT_OFF + PROLLY_HASH_SIZE)
#define WS_REBASING_OFF     (WS_CONFLICTS_OFF + PROLLY_HASH_SIZE)
/* Bit 0: rebase in progress. Bit 1: return-branch is a metadata overlay
** (must not replace a dirty catalog). Bit 2: the current plan step is
** already in the working set (a data conflict inside BEGIN). Bit 3:
** --empty=keep, so a replay that does not change the catalog is still
** committed. Bit 4: an edit step was applied and the remaining plan is
** saved; dolt_commit --amend may rewrite that commit. Bit 4 is not the
** conflict-pause bit. */
#define WS_REBASE_FLAG_ACTIVE      0x01
#define WS_REBASE_FLAG_META_MIRROR 0x02
#define WS_REBASE_FLAG_PAUSED      0x04
#define WS_REBASE_FLAG_EMPTY_KEEP  0x08
#define WS_REBASE_FLAG_EDIT        0x10
#define WS_PRE_REBASE_CAT_OFF (WS_REBASING_OFF + 1)
#define WS_REBASE_ONTO_OFF  (WS_PRE_REBASE_CAT_OFF + PROLLY_HASH_SIZE)
#define WS_REBASE_BRANCH_OFF (WS_REBASE_ONTO_OFF + PROLLY_HASH_SIZE)
#define WS_REBASE_BRANCH_LEN 64
#define WS_REBASE_RETURN_BRANCH_OFF (WS_REBASE_BRANCH_OFF + WS_REBASE_BRANCH_LEN)
#define WS_CONSTRAINT_VIOLATIONS_OFF (WS_REBASE_RETURN_BRANCH_OFF + WS_REBASE_BRANCH_LEN)
#define WS_TOTAL_SIZE       (WS_CONSTRAINT_VIOLATIONS_OFF + PROLLY_HASH_SIZE)

int chunkStoreValidateWorkingSetBlob(const u8 *data, int nData);

/* Each entry carries, after the schema hash, the table's identity: a number
** given when the table is created and kept when it is renamed. */
#define CATALOG_FORMAT_V6       0x47
#define CAT_ENTRY_IDENT_SIZE    8
#define CAT_HEADER_SIZE_V3      5
#define CAT_HEADER_META_SIZE_V5 8
#define CAT_HEADER_SIZE_V5      (CAT_HEADER_SIZE_V3 + CAT_HEADER_META_SIZE_V5)
#define CAT_ENTRY_ITABLE_SIZE   4
#define CAT_ENTRY_FLAGS_SIZE    1
#define CAT_ENTRY_FIXED_SIZE    (CAT_ENTRY_ITABLE_SIZE + CAT_ENTRY_FLAGS_SIZE + PROLLY_HASH_SIZE + PROLLY_HASH_SIZE + CAT_ENTRY_IDENT_SIZE + 6)

static SQLITE_INLINE int catalogParseHeader(
  const u8 *data, int nData, int *pnTables, const u8 **ppEntries
){
  const u8 *q;
  u32 nTablesU;
  if( nData < CAT_HEADER_SIZE_V5 || data[0]!=CATALOG_FORMAT_V6 ) return 0;
  q = data + CAT_HEADER_SIZE_V3 - 4;
  nTablesU = (u32)q[0] | ((u32)q[1]<<8) | ((u32)q[2]<<16) | ((u32)q[3]<<24);
  if( nTablesU > (u32)0x7fffffff ) return 0;
  *pnTables = (int)nTablesU;
  *ppEntries = data + CAT_HEADER_SIZE_V5;
  return 1;
}

typedef struct CatalogRawEntry CatalogRawEntry;
struct CatalogRawEntry {
  u32 iTable;
  u8 flags;
  u64 iIdent;
  const u8 *pRoot;
  const u8 *pSchemaHash;
  const u8 *pType;
  int nType;
  const u8 *pName;
  int nName;
  const u8 *pTbl;
  int nTbl;
  const u8 *pStrSection;
  int nStrSection;
};

static SQLITE_INLINE int catalogReadEntry(
  const u8 **pp,
  const u8 *pEnd,
  CatalogRawEntry *pOut
){
  const u8 *q = *pp;
  int nType, nName, nTbl, i;
  if( pEnd - q < CAT_ENTRY_FIXED_SIZE ) return 0;
  pOut->iTable = CS_READ_U32(q);
  q += CAT_ENTRY_ITABLE_SIZE;
  pOut->flags = *q++;
  pOut->pRoot = q;
  q += PROLLY_HASH_SIZE;
  pOut->pSchemaHash = q;
  q += PROLLY_HASH_SIZE;
  pOut->iIdent = 0;
  for(i=CAT_ENTRY_IDENT_SIZE-1; i>=0; i--){
    pOut->iIdent = (pOut->iIdent<<8) | q[i];
  }
  q += CAT_ENTRY_IDENT_SIZE;
  pOut->pStrSection = q;
  nType = (int)q[0] | ((int)q[1]<<8);
  nName = (int)q[2] | ((int)q[3]<<8);
  nTbl  = (int)q[4] | ((int)q[5]<<8);
  q += 6;
  if( pEnd - q < nType + nName + nTbl ) return 0;
  pOut->pType = q;
  pOut->nType = nType;
  q += nType;
  pOut->pName = q;
  pOut->nName = nName;
  q += nName;
  pOut->pTbl = q;
  pOut->nTbl = nTbl;
  q += nTbl;
  pOut->nStrSection = 6 + nType + nName + nTbl;
  *pp = q;
  return 1;
}

typedef struct ChunkStore ChunkStore;
typedef struct DoltliteChunkSourceState DoltliteChunkSourceState;

#ifndef DOLTLITE_ENABLE_CHUNK_SOURCE
# define DOLTLITE_ENABLE_CHUNK_SOURCE 1
#endif

#if defined(__BYTE_ORDER__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
#  define CHUNK_STORE_LE_PACKING 1
#else
#  define CHUNK_STORE_LE_PACKING 0
#endif

/* Names up to 63 bytes stay inline so tracking a branch never allocates;
** longer ones spill to the heap. */
typedef struct CsWsBranch CsWsBranch;
struct CsWsBranch {
  char a[64];
  char *zLong;
  u8 bOom;
};

/* Working-set tracking for one branch a connection works on. The commit
** check covers every session linked to the store. */
typedef struct CsWsSession CsWsSession;
struct CsWsSession {
  CsWsSession *pNext;
  /* Working-set ref this session last adopted or wrote for its branch.
  ** Refreshes leave it alone, so it differs from refs once a peer writes. */
  u8 bWsBasis;
  CsWsBranch wsBasisBranch;
  ProllyHash wsBasis;
  /* The working set this session last wrote, and the same once a commit
  ** made it durable, so a command can tell its own write from a peer's.
  ** Adopting a peer's working set never sets these. */
  u8 bWsSelfWritten;
  u8 bWsSelfPublished;
  CsWsBranch wsSelfBranch;
  CsWsBranch wsSelfPublishedBranch;
  ProllyHash wsSelfWritten;
  ProllyHash wsSelfPublished;
  /* The branch's working set as it stood, and the basis it was computed
  ** from, when this batch first replaced it. Publishing over a working set
  ** the session never read would erase a peer's write. */
  u8 bWsReplacing;
  ProllyHash wsReplaced;
  ProllyHash wsReplacedBasis;
};

struct ChunkStore {
  ChunkFile file;
  RefsTable refs;
  /* Recently read overflow data chunks; owned by prolly_overflow.c. */
  void *pOverflowCache;
  /* The last refs record stored in segments: see chunk_refs.c. */
  void *pRefsMapCache;
  void *pRefsTrack;
  void *pCatalogMapCache;
  u8 aStoreId[CS_STORE_ID_SIZE];
  /* Counters as of the first mutation since the last commit. ROLLBACK TO
  ** the savepoint that opened a transaction reaches no btree savepoint, so
  ** this is the only copy of what that rollback has to put back. */
  SequenceRef *aTxnSequences;
  int nTxnSequences;
  u8 bTxnSequences;
  u8 bRefsStale;          /* Reload refsHash before use */
  /* A refs merge failed and reinstated refs that never reached disk; the
  ** next refresh must reload so the session does not write over the peer. */
  u8 bReloadAfterRefsConflict;
  u8 openPending;
  u8 noReadLock;
  /* wsMain heads the session list; pWs, when set, is the active one. */
  CsWsSession wsMain;
  CsWsSession *pWs;
  /* A VC command's write transaction holds the lock. Its publishes stage
  ** until the command ends and writes them as one root; until then the
  ** staged refs are what a read of the published refs must see. */
  u8 bDeferPublish;
  u8 bPublishDeferred;
  ProllyHash deferredRefsHash;
  /* A command probing whether it changes anything: wanting the graph lock
  ** means it does. */
  u8 bLockProbe;
  u8 bLockProbeHit;
  /* A command joined to an explicit transaction holds the lock around
  ** its steps; the outermost step still reloads as it would alone. */
  u8 nOuterLockHold;
  u8 bLockHoldOnly;
  u8 bLockWaitOnBusy;
  ChunkIndex index;
  ChunkIndexCache *pIndexCache;
  int nIndexCacheSlot;
  WalState wal;
  ProllyStats *pStats;
  ChunkStaging staging;

  u8 readOnly;

  /* Path renamed/unlinked with no replacement: writes refused, reads stay
  ** on the open handle. Re-evaluated on refresh. */
  u8 movedReadOnly;

  /* Owner-supplied veto consulted before any durable write; the connection
  ** uses it for state the store cannot see, such as PRAGMA query_only. */
  int (*xWriteGate)(void*);
  void *pWriteGateArg;
  /* Busy handler of the connection that owns this store; a publish with no
  ** handler of its own waits through it instead of a fixed spin. */
  int (*xDefaultBusy)(void*);
  void *pDefaultBusyArg;

  /* One-shot: adopt the path on next refresh. Only the installer may set
  ** this (backup dest is replaced on purpose). */
  u8 adoptReplacement;
  u8 isMemory;
  u8 isBuffer;
  u8 isSharedMemory;      /* named memory file shared between connections */
  u8 fullFsync;           /* PRAGMA fullfsync -> SQLITE_SYNC_FULL */
  u8 noSync;              /* PRAGMA synchronous=OFF: skip syncs */
  u8 snapshotPinned;
  /* Bumped on every full reload-from-disk. Session-level state caches
  ** (catalog, working roots) are only valid while this is unchanged. */
  u32 reloadGen;
  u64 refreshGen;
  /* Puts satisfied by an already-stored chunk since the last publish. They
  ** wrote nothing, so a peer's gc may have swept them if unreferenced. */
  ProllyHash *aStoredHit;
  int nStoredHit;
  int nStoredHitAlloc;
  u32 storedHitReloadGen;
  u8 storedHitLost;
  /* Commits a VC command resolved by name, kept until the command ends. Its
  ** result may reference them without a put, so a sweep is caught only here. */
  ProllyHash aSourceHit[4];
  int nSourceHit;
  u32 sourceHitReloadGen;
  u8 sourceHitLost;
  const SavedRefsState *pDetachedRefs;
  u8 corruptMidStream;    /* Mid-stream WAL damage: reads/commits CORRUPT;
                          ** open still succeeds (stock surfaces on first use) */
  /* Hash of the leading bytes when open recovered damage or rejected the
  ** header. A same-size rewrite (a restored byte) is not an append, so the
  ** size check would keep serving this recovery. */
  u8 bDamageFinger;
  int nDamageFingerBytes;
  u8 aDamageFinger[16];
  i64 iFailedRootOff;     /* Root of a failed commit the rollback could not
                          ** truncate; zeroed before the tail is read again */
  i64 iFailedTailEnd;     /* Physical end of that failed append: growth to
                          ** exactly here is ours, not a peer's */
  u8 bTailTrusted;        /* Under the publish lock this handle saw nothing
                          ** past the logical end but zeros. Live writers
                          ** keep that true; a reload forgets it. */
  u8 bTailVerifiedUnderLock; /* Under current graph lock, no record found in
                             ** [iFileSize, iTailVerifiedSize). */
  u8 nTailStreak;         /* Consecutive small commits / refills */
  u8 bTailFull;           /* Zero-fill hit a size limit: stop trying */
  i64 iTailVerifiedSize;  /* Physical size verified under current graph lock */
  u8 corruptHeader;       /* Header failed its seal or bounds: nothing was
                          ** served, so a reload must not adopt it as empty */
  u8 notADatabase;        /* Wrong/missing magic. Open succeeds; first use
                          ** is SQLITE_NOTADB and does not overwrite (misc5-4.1). */
  struct CsFileLockState *pGraphLockFile;
  char *pGraphLockName;        /* owned name for pGraphLockFile (xOpen) */
  sqlite3_mutex *pLockMutex;
  int lockDepth;
  u8 bCoalesceUnlock;          /* Defer publish unlock to coalesce with guard */
  sqlite3_file *pDeferredPubUnlock;

  /* Block checkpoint reentry via VFS write hooks. */
  int checkpointActive;
  sqlite3_vfs *pOwnedVfs;
  DoltliteChunkSourceState *pChunkSource;
  /* Last chunk a read found absent with no source to fetch it from. Probes
  ** expect the miss, so it only explains an otherwise generic failure. */
  u8 bMissingChunk;
  ProllyHash missingChunk;

};

void csManifestSeal(u8 *aBuf, i64 iOffset);
int csManifestHashState(const u8 *aBuf, i64 iOffset);

typedef struct ChunkStoreProbedOpen ChunkStoreProbedOpen;
struct ChunkStoreProbedOpen {
  char *zCanonical;
  sqlite3_file *pFile;
  int bKnownExists;
  int exists;
  int bReadOnly;
  int bHaveManifest;
  u8 aManifest[CHUNK_MANIFEST_SIZE];
};

static SQLITE_INLINE void chunkStoreProbedOpenClear(ChunkStoreProbedOpen *p){
  if( !p ) return;
  if( p->pFile ){ sqlite3OsCloseFree(p->pFile); p->pFile = 0; }
  sqlite3_free(p->zCanonical);
  p->zCanonical = 0;
  p->bKnownExists = 0;
  p->exists = 0;
  p->bReadOnly = 0;
  p->bHaveManifest = 0;
}

typedef struct DoltliteFileIdent DoltliteFileIdent;
struct DoltliteFileIdent {
  u64 dev;
  u64 ino;
  i64 fileSize;
  i64 mtimeSec;
  i64 mtimeNsec;
  i64 ctimeSec;
  i64 ctimeNsec;
  int pid;
  int bHasLivePeer;
};

#if SQLITE_OS_UNIX && !defined(SQLITE_WASI) && !defined(__EMSCRIPTEN__)
int doltliteOsFileIdent(sqlite3_file *id, DoltliteFileIdent *pOut);
int doltliteOsHasLivePeer(sqlite3_file *id);
#if defined(__APPLE__)
int doltliteOsCanonicalizeOpenFile(sqlite3_file *id, char **pzOut);
#endif
int doltliteOsPresenceTryJoin(sqlite3_vfs *pVfs, const char *zPath,
                              const char *zBranch, sqlite3_int64 *piOffset);
int doltliteOsPresenceRegister(sqlite3_vfs *pVfs, const char *zPath,
                               const char *zBranch, sqlite3_file *pHolderFile,
                               sqlite3_int64 iOffset);
void doltliteOsPresenceRelease(sqlite3_vfs *pVfs, const char *zPath,
                               const char *zBranch, sqlite3_file *pHolderFile,
                               const char *zLockPath, int *pbReleaseOs);
int doltliteOsPresenceCheckLocal(sqlite3_vfs *pVfs, const char *zPath,
                                 const char *zBranch, int bSelfHolds,
                                 int *pbHandled, int *pbInUse);
#endif
void doltliteTailCacheEvictInode(u64 dev, u64 ino);

int chunkStoreOpen(ChunkStore *cs, sqlite3_vfs *pVfs,
                   const char *zFilename, int flags);

int chunkStoreOpenDeferred(ChunkStore *cs, sqlite3_vfs *pVfs,
                           const char *zFilename, int flags,
                           ChunkStoreProbedOpen *pProbe);

int chunkStoreClose(ChunkStore *cs);

int csReadSliced(ChunkStore *cs, void *pBuf, i64 nByte, i64 iOff);

int chunkStoreLockAndRefresh(ChunkStore *cs);
int chunkStoreLockAndRefreshChanged(ChunkStore *cs, int *pChanged);
void chunkStoreUnlock(ChunkStore *cs);
int chunkStoreOwnFileHandles(const ChunkStore *cs);
#if SQLITE_OS_UNIX
int sqlite3OsDoltliteUnlockWithGuard(sqlite3_file *pPub, sqlite3_file *pGuard);
#endif

/* Memory/buffer stores have no peer; lock calls are no-ops (lockDepth 0). */
#define PROLLY_ASSERT_STORE_GRAPH_LOCKED(cs) do{ \
  assert( (cs)!=0 ); \
  assert( (cs)->isMemory || (cs)->isBuffer \
       || ((cs)->pGraphLockFile!=0 && (cs)->lockDepth>0) ); \
}while(0)
int chunkStoreHasExternalChanges(ChunkStore *cs, int *pChanged);
int chunkStoreReplaceLockedFile(ChunkStore *cs, const char *zTmp, int *pRetainTmp, int *pReplaced);
int chunkStorePublishPathReplacementProof(
  ChunkStore *cs,
  const ProllyHash *pFrom,
  const ProllyHash *pTo
);

int chunkStoreReloadRefs(ChunkStore *cs);

const char *chunkStoreGetDefaultBranch(ChunkStore *cs);
int chunkStoreSetDefaultBranch(ChunkStore *cs, const char *zName);
int chunkStoreAddBranch(ChunkStore *cs, const char *zName, const ProllyHash *pCommit);
int chunkStoreDeleteBranch(ChunkStore *cs, const char *zName);
int chunkStoreFindBranch(ChunkStore *cs, const char *zName, ProllyHash *pCommit);
int chunkStoreReadDiskBranchTip(ChunkStore *cs, const char *zName,
                                ProllyHash *pTip, int *pFound);
int chunkStoreReadDiskBranchWorkingSet(ChunkStore *cs, const char *zName,
                                       ProllyHash *pWorkingSet, int *pFound);
int chunkStoreUpdateBranch(ChunkStore *cs, const char *zName, const ProllyHash *pCommit);
int chunkStoreSerializeRefs(ChunkStore *cs);

int chunkStoreGetBranchWorkingSet(ChunkStore *cs, const char *zBranch, ProllyHash *pHash);
typedef struct CsWorkingSetMask CsWorkingSetMask;
struct CsWorkingSetMask {
  char *zBranch;
  ProllyHash hash;
  u8 bMasked;
};
int chunkStoreCaptureWorkingSets(ChunkStore *cs, CsWorkingSetMask **pa, int *pn);
int chunkStoreWorkingSetsToLand(ChunkStore *cs, u8 **paLands);
int chunkStoreMaskDeferredWorkingSets(ChunkStore *cs, CsWorkingSetMask *a,
                                      int n, int *pnMasked);
void chunkStoreUnmaskWorkingSets(ChunkStore *cs, CsWorkingSetMask *a, int n);
void chunkStoreFreeWorkingSetMask(CsWorkingSetMask *a, int n);
int chunkStoreSetBranchWorkingSet(ChunkStore *cs, const char *zBranch, const ProllyHash *pHash);
void chunkStoreSetWorkingSetBasis(ChunkStore *cs, const char *zBranch,
                                  const ProllyHash *pHash);
void chunkStoreAdoptWorkingSetBasis(ChunkStore *cs, const char *zBranch);
void chunkStoreFollowWorkingSetBasis(ChunkStore *cs, const char *zBranch);
void chunkStoreFreeWsBranches(ChunkStore *cs);
void chunkStoreReadoptWorkingSetBasis(ChunkStore *cs);
int chunkStoreWorkingSetMovedFromBasis(ChunkStore *cs, const char *zBranch);
int chunkStoreWorkingSetReplacedByBatch(ChunkStore *cs, const char *zBranch,
                                        const ProllyHash *pHash);
int csCheckWorkingSetReplace(ChunkStore *cs);
void chunkStorePeekWorkingSetBasis(ChunkStore *cs, const char *zBranch,
                                   ProllyHash *pHash);
void chunkStoreNoteSelfPublishedWorkingSet(ChunkStore *cs);
void chunkStoreClearWorkingSetReplacing(ChunkStore *cs);
void chunkStoreAttachWsSession(ChunkStore *cs, CsWsSession *pSession);
void chunkStoreDetachWsSession(ChunkStore *cs, CsWsSession *pSession);
CsWsSession *chunkStoreUseWsSession(ChunkStore *cs, CsWsSession *pSession);
int chunkStoreHasPeers(ChunkStore *cs);
int chunkStoreWorkingSetSelfPublished(
  ChunkStore *cs,
  const char *zBranch,
  const ProllyHash *pHash
);
int chunkStoreReadPublishedBranchWorkingSet(
  ChunkStore *cs,
  const char *zName,
  ProllyHash *pWorkingSet,
  int *pFound
);

int chunkStoreAddTagFull(ChunkStore *cs, const char *zName, const ProllyHash *pCommit,
                         const char *zTagger, const char *zEmail,
                         i64 timestamp, const char *zMessage);
static inline int chunkStoreAddTag(ChunkStore *cs, const char *zName, const ProllyHash *pCommit){
  return chunkStoreAddTagFull(cs, zName, pCommit, 0, 0, 0, 0);
}
int chunkStoreDeleteTag(ChunkStore *cs, const char *zName);
int chunkStoreFindTag(ChunkStore *cs, const char *zName, ProllyHash *pCommit);

int chunkStoreAddRemote(ChunkStore *cs, const char *zName, const char *zUrl);
int chunkStoreDeleteRemote(ChunkStore *cs, const char *zName);
int chunkStoreFindUpstream(ChunkStore *cs, const char *zName,
                           const char **pzRemote, const char **pzBranch);
int chunkStoreSetUpstream(ChunkStore *cs, const char *zName,
                          const char *zRemote, const char *zBranch);
int chunkStoreDeleteUpstream(ChunkStore *cs, const char *zName);
int chunkStoreFindRemote(ChunkStore *cs, const char *zName, const char **pzUrl);

int chunkStoreDeleteTracking(ChunkStore *cs, const char *zRemote,
                              const char *zBranch);
int chunkStoreUpdateTracking(ChunkStore *cs, const char *zRemote,
                             const char *zBranch, const ProllyHash *pCommit);
int chunkStoreFindTracking(ChunkStore *cs, const char *zRemote,
                           const char *zBranch, ProllyHash *pCommit);

int chunkStoreLoadRefsFromBlob(ChunkStore *cs, const u8 *data, int nData);

int chunkStoreInstallRefsBlob(ChunkStore *cs, const u8 *data, int nData);
int chunkStorePutRefsBlob(ChunkStore *cs, const u8 *pBlob, int nBlob,
                          ProllyHash *pOut);
int chunkStoreGetRefsBlob(ChunkStore *cs, const ProllyHash *pHash,
                          u8 **ppBlob, int *pnBlob);
int chunkStoreRefsAddress(const u8 *pBlob, int nBlob, ProllyHash *pOut);
int chunkStoreEditRefsMap(ChunkStore *cs, const ProllyHash *pBase,
                          const u8 *const *apItem, const int *anItem,
                          const u8 *aGroup, const u32 *aIdx,
                          const u8 *aDelete, int nItem, ProllyHash *pOut);
int chunkStoreRefsMapBranchWorkingSet(ChunkStore *cs, const ProllyHash *pRoot,
                                      const char *zName,
                                      ProllyHash *pWorkingSet, int *pFound);
void chunkStoreRefsMapCacheFree(ChunkStore *cs);
void chunkStoreCatalogMapCacheFree(ChunkStore *cs);
int chunkStorePutCatalog(ChunkStore *cs, const u8 *pBlob, int nBlob,
                         ProllyHash *pOut);
int chunkStoreGetCatalog(ChunkStore *cs, const ProllyHash *pHash,
                         u8 **ppBlob, int *pnBlob);
/* True, with the address, when the catalog was read or written lately. */
int chunkStoreCatalogCachedAddress(ChunkStore *cs, const u8 *pBlob, int nBlob,
                                   ProllyHash *pOut);

int chunkStoreSerializeRefsToBlob(ChunkStore *cs, u8 **ppOut, int *pnOut);

typedef struct ChunkStoreRefsSnapshot ChunkStoreRefsSnapshot;
struct ChunkStoreRefsSnapshot {
  SavedRefsState state;
  ProllyHash refsHash;
  ProllyHash committedRefsHash;
};
int chunkStoreSnapshotRefs(ChunkStore *cs, ChunkStoreRefsSnapshot *pSnapshot);

/* A point the refs can be put back to. Unlike a snapshot it costs nothing
** until the refs change, and then only what changed. */
typedef struct ChunkStoreRefsUndo ChunkStoreRefsUndo;
struct ChunkStoreRefsUndo {
  int iMark;
  ProllyHash refsHash;
  ProllyHash committedRefsHash;
};
int chunkStoreRefsUndoBegin(ChunkStore *cs, ChunkStoreRefsUndo *pUndo);
void chunkStoreRefsUndoEnd(ChunkStore *cs, ChunkStoreRefsUndo *pUndo,
                           int bRollback);
void chunkStoreRestoreRefsSnapshot(
  ChunkStore *cs,
  ChunkStoreRefsSnapshot *pSnapshot
);
void chunkStoreRestoreSnapshotWorkingSets(
  ChunkStore *cs,
  ChunkStoreRefsSnapshot *pSnapshot
);
void chunkStoreDiscardRefsSnapshot(ChunkStoreRefsSnapshot *pSnapshot);

int chunkStoreHasMany(ChunkStore *cs, const ProllyHash *aHash, int nHash, u8 *aResult);

int chunkStoreHas(ChunkStore *cs, const ProllyHash *hash, int *pHas);

int chunkStoreGet(ChunkStore *cs, const ProllyHash *hash,
                  u8 **ppData, int *pnData);
/* Accepts at most CHUNK_READ_BATCH_MAX hashes and returns a bounded prefix.
** Missing chunks are NULL; callers free all non-NULL outputs. On error,
** all outputs and *pnRead are cleared. */
int chunkStoreReadBatch(ChunkStore *cs, const ProllyHash *aHash, int nHash,
                        u8 **apData, int *anData, int *pnRead);
/* A committed chunk of an in-memory store, without a copy. *ppData stays
** valid, followed by CHUNK_STORE_BORROW_PAD zero bytes, until *ppSeg is
** passed to chunkStoreBorrowRelease(). SQLITE_NOTFOUND when the chunk is not
** one the store can lend. */
#define CHUNK_STORE_BORROW_PAD 8
int chunkStoreBorrow(ChunkStore *cs, const ProllyHash *hash,
                     const u8 **ppData, int *pnData, void **ppSeg);
void chunkStoreBorrowRelease(void *pSeg);
#define CHUNK_READ_BATCH_MAX 256
#define CHUNK_READ_BATCH_BYTES (64*1024)
#define CHUNK_READ_BATCH_LARGE_BYTES (256*1024)
#define CHUNK_READ_BATCH_MAX_GAP (8*1024)
#define CHUNK_READ_AHEAD_MAX 16
int chunkStoreReadAhead(ChunkStore *cs, const ProllyHash *aHash, int nHash,
    int (*xCached)(void*, const ProllyHash*),
    int (*xRead)(void*, const ProllyHash*, const u8*, int), void *pCtx);
int chunkStoreVerifyChunk(const ProllyHash *hash, u8 **ppData, int *pnData,
                          ProllyStats *pStats);
int chunkStoreGetSparse(ChunkStore *cs, const ProllyHash *hash,
                        u8 **ppData, int *pnData, int *pnDataPhys);
int chunkStoreSourceHas(ChunkStore *cs, const ProllyHash *pHash, int *pHas);
int chunkStoreSourceGet(ChunkStore *cs, const ProllyHash *pHash,
                        u8 **ppData, int *pnData);
int chunkStoreSourcePrefetchMany(ChunkStore *cs, const ProllyHash *aHash,
                                 int nHash);
int chunkStoreSourceHydrateKeyTree(ChunkStore *cs, const ProllyHash *pRoot);
int chunkStoreSourceSet(ChunkStore *cs, sqlite3 *db,
                        doltlite_chunk_source *pSource, int *pChanged);
void chunkStoreSourceCloseWriter(ChunkStore *cs);
void chunkStoreSourceClose(ChunkStore *cs);
char *chunkStoreSourceTakeError(ChunkStore *cs, int *pRc);
char *chunkStoreTakeMissingChunkError(ChunkStore *cs);
int chunkStoreOriginSourceEnabled(ChunkStore *cs);
int chunkStoreSourceEnabled(ChunkStore *cs);

int chunkStorePut(ChunkStore *cs, const u8 *pData, int nData,
                  ProllyHash *pHash);
int chunkStorePutHashed(ChunkStore *cs, const u8 *pData, int nData,
                        const ProllyHash *pHash);
int chunkStorePutChecked(ChunkStore *cs, const ProllyHash *pExpected,
                         const u8 *pData, int nData);
/* True when the staged write buffer has reached the drain threshold. */
int chunkStoreStagingExceedsDrain(ChunkStore *cs);
int chunkStorePutSparse(ChunkStore *cs, const u8 *pPrefix, int nPrefix,
                        i64 nZeroTail, ProllyHash *pHash);

/* Direct-to-writeBuf batch reservation: callers write payloads directly into
** the staging buffer, hash them in-place, and commit all slots atomically. */
typedef struct ChunkWriteBatch ChunkWriteBatch;
struct ChunkWriteBatch {
  ChunkStore *pStore;
  i64 iStartWriteBuf;
  i64 iBase;
  u8 *pBase;
  ChunkMemSeg *pMemSeg;
  int nSlot;
  u8 bActive;
};

typedef struct ChunkWriteSlot ChunkWriteSlot;
struct ChunkWriteSlot {
  u8 *pPayload;
  i64 iSlotOff;
  int nData;
};

static SQLITE_INLINE void chunkStoreBorrowRef(void *pSeg){
  if( pSeg ) ((ChunkMemSeg*)pSeg)->nRef++;
}
static SQLITE_INLINE void chunkStoreWriteBatchInit(
  ChunkStore *cs, ChunkWriteBatch *pBatch
){
  memset(pBatch, 0, sizeof(*pBatch));
  pBatch->pStore = cs;
}
static SQLITE_INLINE void chunkStoreAbortReservedBatch(ChunkWriteBatch *pBatch){
  if( pBatch && pBatch->bActive ){
    ChunkStore *cs = pBatch->pStore;
    assert( cs->staging.pWriteBuf==pBatch->pBase
         && cs->staging.iMemBase==pBatch->iBase );
    cs->staging.nWriteBuf = pBatch->iStartWriteBuf;
    pBatch->bActive = 0;
    pBatch->nSlot = 0;
  }
}
int chunkStoreReserveBatchSlot(ChunkWriteBatch *pBatch, int nData,
                               ChunkWriteSlot *pSlot);
int chunkStoreCommitReservedBatch(ChunkWriteBatch *pBatch,
                                  const ChunkWriteSlot *aSlot,
                                  const ProllyHash *aHash, int nSlot,
                                  void **ppBorrowSeg);

int chunkStoreCommit(ChunkStore *cs);
int chunkStoreCommitWithBusyHandler(ChunkStore *cs, int (*xBusy)(void*),
                                    void *pBusyArg);
int chunkStoreCommitRetryable(ChunkStore *cs, int (*xBusy)(void*),
                              void *pBusyArg);
int chunkStoreWriteRefused(ChunkStore *cs);
void chunkStoreClearStoredHits(ChunkStore *cs);
void chunkStoreNoteSourceCommit(ChunkStore *cs, const ProllyHash *h);
void chunkStoreClearSourceCommits(ChunkStore *cs);
int chunkStoreStoredHitSwept(ChunkStore *cs, int *pSwept);

int chunkStoreCopyIntoEmpty(ChunkStore *pSrc, ChunkStore *pDest);
int chunkStoreCopyIntoEmptyNoCommit(ChunkStore *pSrc, ChunkStore *pDest);
/* Copies into pDest whatever pRoot, which pDest holds, reaches and pDest
** lacks. */
int chunkStoreMaterializeIntoDest(ChunkStore *pSrc, ChunkStore *pDest,
                                  const ProllyHash *pRoot);

void chunkStoreRollback(ChunkStore *cs);
int chunkStoreEnsureRefsFresh(ChunkStore *cs);

int chunkStoreIsEmpty(ChunkStore *cs);

void chunkStoreClearRefs(ChunkStore *cs);

const char *chunkStoreFilename(ChunkStore *cs);

int chunkStoreRefreshIfChanged(ChunkStore *cs, int *pChanged);
int chunkStoreRefreshIfChangedOrBusy(ChunkStore *cs, int *pChanged);
int chunkStoreSnapshotUnchangedFast(ChunkStore *cs);

/* Reload refs for a VC write, bypassing the size/HAS_MOVED heuristic
** (WAL reuse can hide a peer commit). Outermost lock only. */
int chunkStoreForceRefresh(ChunkStore *cs);

/* Reload the on-disk store over this handle, including under a pinned
** snapshot, and keep staged chunks. Uncommitted ref edits are dropped.
** Outermost lock only. */
int chunkStoreAdoptDiskState(ChunkStore *cs);

/* Duplicate z with two trailing nuls (SQLITE_OPEN_MAIN_DB xOpen URI term). */
int chunkStoreDupFilenameDoubleNul(const char *z, char **pzOut);
int chunkStoreCanonicalFilename(sqlite3_vfs *pVfs, const char *zFilename,
                                char **pzOut, int flags);
int chunkStorePathsAreSameFile(sqlite3_vfs *pLocalVfs, const char *zLocalPath,
                               sqlite3_vfs *pRemoteVfs, const char *zRemotePath,
                               int *pbSame);
int chunkStoreHostFileIsZero(const char *zPath);
int chunkStoreHostFileIsShort(const char *zPath, i64 nMin);
int chunkStoreEmptyFileHasSqliteReservedLock(
  sqlite3_vfs *pVfs, const char *zFilename, int *pRes
);
int chunkStorePathIsDirectory(sqlite3_vfs *pVfs, const char *zPath, int *pIsDir);
int chunkStoreGetLockFile(ChunkStore *cs, sqlite3_file **ppFile);

/* *pRead is true only when all nBuf header bytes were read. */
int chunkStoreReadFileHeader(sqlite3_vfs *pVfs, const char *zFilename,
                             u8 *aBuf, int nBuf, int *pRead);
int chunkStoreProbeFile(sqlite3_vfs *pVfs, const char *zFilename, int vfsFlags,
                        int bKnownExists, u8 *aBuf, int nBuf, int *pRead,
                        ChunkStoreProbedOpen *pKeep);

/* File-backed segmented write-buffer helpers (chunk_staging.c). */
int csGrowWriteBufSeg(ChunkStore *cs, i64 nNeeded);
int csGrowPendingN(ChunkStore *cs, int nAdd);
int csDrainPendingToWal(ChunkStore *cs);
void csNoteStoredHit(ChunkStore *cs, const ProllyHash *h);
void csFileSegReset(ChunkStaging *st, i64 nRetainMax);

static SQLITE_INLINE const u8 *csFileStagingPtr(const ChunkStaging *st, i64 iOff){
  int lo = 0, hi = st->nMemSeg - 1;
  if( iOff >= st->iMemBase ) return st->pWriteBuf + (iOff - st->iMemBase);
  while( lo<=hi ){
    int mid = lo + (hi - lo)/2;
    ChunkMemSeg *p = st->aMemSeg[mid];
    if( iOff < p->iBase ) hi = mid - 1;
    else if( iOff >= p->iBase + p->n ) lo = mid + 1;
    else return p->a + (iOff - p->iBase);
  }
  return 0;
}

#endif
