#ifndef PROLLY_BTREE_INT_H
#define PROLLY_BTREE_INT_H

#include "sqliteInt.h"
#include "btree.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "prolly_encoding.h"
#include "prolly_cache.h"
#include "chunk_store.h"
#include "prolly_cursor.h"
#include "prolly_hashset.h"
#include "prolly_mutmap.h"
#include "prolly_mutate.h"
#include "prolly_overflow.h"
#include "prolly_chunk_walk.h"
#include "pager_shim.h"
#include "doltlite_commit.h"
#include "doltlite_catalog_types.h"
#include "prolly_btree_bridge.h"
#include "record_codec.h"
#include "sortkey.h"
#include "btree_orig_api.h"
#include "vdbeInt.h"

#include <string.h>
#include <assert.h>

int doltliteUpdateSchemaHashesForBtree(Btree *pBtree);
#define OPEN_REVISION_MISSING_NONE  0
#define OPEN_REVISION_MISSING_HASH  1   /* bare commit hash absent locally */
#define OPEN_REVISION_MISSING_CHUNK 2   /* a ref reaches an absent commit */
int doltliteResolveOpenRevision(
  ChunkStore*, const char*, ProllyHash*, ProllyHash*, char**, int*
);
int doltliteStoreLacksRefCommit(ChunkStore*);

#ifndef TRANS_NONE
#define TRANS_NONE  0
#define TRANS_READ  1
#define TRANS_WRITE 2
#endif

#ifndef SAVEPOINT_BEGIN
#define SAVEPOINT_BEGIN    0
#define SAVEPOINT_RELEASE  1
#define SAVEPOINT_ROLLBACK 2
#endif

static SQLITE_INLINE u32 prollyBtreeGetU32LE(const u8 *p){
  return ((u32)p[0]) | ((u32)p[1]<<8) | ((u32)p[2]<<16) | ((u32)p[3]<<24);
}

static SQLITE_INLINE void putU32LE(u8 *p, u32 v){
  p[0] = (u8)v;
  p[1] = (u8)(v>>8);
  p[2] = (u8)(v>>16);
  p[3] = (u8)(v>>24);
}

#define CURSOR_VALID       0
#define CURSOR_INVALID     1
#define CURSOR_SKIPNEXT    2
#define CURSOR_REQUIRESEEK 3
#define CURSOR_FAULT       4

#define BTCF_WriteFlag  0x01
#define BTCF_ValidNKey  0x02
#define BTCF_AtLast     0x08
#define BTCF_Incrblob   0x10
#define BTCF_Pinned     0x40
#define BTCF_DeleteKey  0x80

#define BTS_READ_ONLY       0x0001

#define BTCACHE_HEAP 1
#define BTCACHE_BUFFER 2

#define CLEAR_CACHED_PAYLOAD(pCsr) do{ \
  if( (pCsr)->cachedPayloadOwned==BTCACHE_HEAP && (pCsr)->pCachedPayload ){ \
    sqlite3_free((pCsr)->pCachedPayload); \
  } \
  if( (pCsr)->pCachedFrom ){ \
    prollyCacheRelease((pCsr)->pCur.pCache, (pCsr)->pCachedFrom); \
    (pCsr)->pCachedFrom = 0; \
  } \
  (pCsr)->pCachedPayload = 0; \
  (pCsr)->nCachedPayload = 0; \
  (pCsr)->cachedPayloadOwned = 0; \
  (pCsr)->eqSeekMatch = 0; \
  (pCsr)->pSkCacheKey = 0; \
}while(0)

#define PROLLY_ASSERT_WRITE_TXN(p) \
  assert( (p)!=0 && (p)->inTrans==TRANS_WRITE )

#define PROLLY_ASSERT_GRAPH_LOCKED(pBt) do{ \
  assert( (pBt)!=0 ); \
  PROLLY_ASSERT_STORE_GRAPH_LOCKED((pBt)->pStore); \
}while(0)

#define PROLLY_ASSERT_CURSOR_OWNED(pCur) do{ \
  assert( (pCur)!=0 && (pCur)->pBtree!=0 && (pCur)->pBt!=0 ); \
  assert( (pCur)->pBtree->pBt==(pCur)->pBt ); \
}while(0)

#define CLEAR_CACHED_SEEK_KEY_KEEP_EQ(pCur) do{ \
  (pCur)->nSeekSortKey = 0; \
  (pCur)->nSeekKeyField = 0; \
  (pCur)->eqSeekMatch = 0; \
}while(0)

#define CLEAR_CACHED_SEEK_KEY(pCur) do{ \
  (pCur)->nSeekSortKey = 0; \
  (pCur)->nSeekKeyField = 0; \
  (pCur)->nEqProbeSortKey = 0; \
  (pCur)->nEqProbeKeyField = 0; \
  (pCur)->eqSeekMatch = 0; \
}while(0)

#define CLEAR_CACHED_COMPARE_KEY(pCur) do{ \
  (pCur)->nCompareSortKey = 0; \
  (pCur)->nCompareKeyField = 0; \
  (pCur)->compareKeyInBuf = 0; \
  (pCur)->nEqProbeSortKey = 0; \
  (pCur)->nEqProbeKeyField = 0; \
  (pCur)->eqSeekMatch = 0; \
}while(0)

#define CUR_KI_ALL_BINARY_ASC       0x01
#define CUR_KI_HAS_UNSUPPORTED_COLL 0x02
#define CUR_KI_HAS_NOCASE           0x04
#define CUR_KI_HAS_DESC             0x08

#define PROLLY_DEFAULT_CACHE_BYTES (DOLTLITE_DEFAULT_CACHE_SIZE<0 \
  ? -(i64)DOLTLITE_DEFAULT_CACHE_SIZE*1024 \
  : (i64)DOLTLITE_DEFAULT_CACHE_SIZE*PROLLY_DEFAULT_PAGE_SIZE)

#ifdef SQLITE_DEFAULT_PAGE_SIZE
# define PROLLY_DEFAULT_PAGE_SIZE SQLITE_DEFAULT_PAGE_SIZE
#else
# define PROLLY_DEFAULT_PAGE_SIZE 4096
#endif

#define PROLLY_MAX_RECORD_SIZE ((sqlite3_int64)(1024*1024*1024))

typedef struct Catalog Catalog;
struct Catalog {
  struct TableEntry *a;
  int n;
  int nAlloc;
  Pgno iNextTable;
};

typedef struct SavepointTableEntry SavepointTableEntry;
struct SavepointTableEntry {
  Pgno iTable;
  u8 pendingFlushSeekEdits;
  ProllyMutMap *pPending;
};

typedef struct SavepointCatalogEntry SavepointCatalogEntry;
struct SavepointCatalogEntry {
  Pgno iTable;
  ProllyHash root;
  ProllyHash schemaHash;
  u8 flags;
  u8 pendingFlushSeekEdits;
  u8 tableRootKnown;
  u8 isTableRoot;
  char *zName;
};

typedef struct SavepointPendingSnapshot SavepointPendingSnapshot;
struct SavepointPendingSnapshot {
  Pgno iTable;
  ProllyMutMap *pPending;
};

struct BtShared {
  ChunkStore store;
  /* &store, or the store of pStoreOwner: a branch of the same file this
  ** connection already opened. Such a sibling tracks its branch's working
  ** set in wsSession and holds a reference on its owner. */
  ChunkStore *pStore;
  BtShared *pStoreOwner;
  CsWsSession wsSession;
  ProllyCache cache;
  PagerShim *pPagerShim;
  sqlite3 *db;
  BtCursor *pCursor;
  u16 btsFlags;
  u32 pageSize;
  int cacheSize;
  /* Paged-index shape the index cache reservation was last sized for. */
  u8 indexBudgetActive;
  int nIndexBudgetEntries;
  u32 iWorkingStateVersion;
  int nRef;
  int nIncrblobCur;
  u8 inCatalogSerialize;
  /* The write transaction holds one level of the graph lock. Only it may
  ** release that level: a nested statement that never locked must not. */
  u8 bOwnsGraphLock;
  ProllyStats stats;
};

struct BtreeOps {
  int (*xClose)(Btree*);
  int (*xNewDb)(Btree*);
  int (*xSetCacheSize)(Btree*, int);
  int (*xSetSpillSize)(Btree*, int);
  int (*xSetMmapLimit)(Btree*, sqlite3_int64);
  int (*xSetPagerFlags)(Btree*, unsigned);
  int (*xSetPageSize)(Btree*, int, int, int);
  int (*xGetPageSize)(Btree*);
  Pgno (*xMaxPageCount)(Btree*, Pgno);
  Pgno (*xLastPage)(Btree*);
  int (*xSecureDelete)(Btree*, int);
  int (*xGetRequestedReserve)(Btree*);
  int (*xGetReserveNoMutex)(Btree*);
  int (*xSetAutoVacuum)(Btree*, int);
  int (*xGetAutoVacuum)(Btree*);
  int (*xIncrVacuum)(Btree*);
  const char *(*xGetFilename)(Btree*);
  const char *(*xGetJournalname)(Btree*);
  int (*xIsReadonly)(Btree*);
  int (*xBeginTrans)(Btree*, int, int*);
  int (*xCommitPhaseOne)(Btree*, const char*);
  int (*xCommitPhaseTwo)(Btree*, int);
  int (*xCommit)(Btree*);
  int (*xRollback)(Btree*, int, int);
  int (*xBeginStmt)(Btree*, int);
  int (*xSavepoint)(Btree*, int, int);
  int (*xTxnState)(Btree*);
  int (*xCreateTable)(Btree*, Pgno*, int);
  int (*xDropTable)(Btree*, int, int*);
  int (*xClearTable)(Btree*, int, i64*);
  void (*xGetMeta)(Btree*, int, u32*);
  int (*xUpdateMeta)(Btree*, int, u32);
  void *(*xSchema)(Btree*, int, void(*)(void*));
  int (*xSchemaLocked)(Btree*);
  int (*xLockTable)(Btree*, int, u8);
  int (*xCursor)(Btree*, Pgno, int, struct KeyInfo*, BtCursor*);
  void (*xEnter)(Btree*);
  void (*xLeave)(Btree*);
  struct Pager *(*xPager)(Btree*);
#ifdef SQLITE_DEBUG
  int (*xClosesWithCursor)(Btree*, BtCursor*);
#endif
};

struct BtCursorOps {
  int (*xClearTableOfCursor)(BtCursor*);
  int (*xCloseCursor)(BtCursor*);
  int (*xCursorHasMoved)(BtCursor*);
  int (*xCursorRestore)(BtCursor*, int*);
  int (*xFirst)(BtCursor*, int*);
  int (*xLast)(BtCursor*, int*);
  int (*xNext)(BtCursor*, int);
  int (*xPrevious)(BtCursor*, int);
  int (*xEof)(BtCursor*);
  int (*xIsEmpty)(BtCursor*, int*);
  int (*xTableMoveto)(BtCursor*, i64, int, int*);
  int (*xIndexMoveto)(BtCursor*, UnpackedRecord*, int*);
  i64 (*xIntegerKey)(BtCursor*);
  u32 (*xPayloadSize)(BtCursor*);
  int (*xPayload)(BtCursor*, u32, u32, void*);
  const void *(*xPayloadFetch)(BtCursor*, u32*);
  sqlite3_int64 (*xMaxRecordSize)(BtCursor*);
  i64 (*xOffset)(BtCursor*);
  int (*xInsert)(BtCursor*, const BtreePayload*, int, int);
  int (*xDelete)(BtCursor*, u8);
  int (*xTransferRow)(BtCursor*, BtCursor*, i64);
  void (*xClearCursor)(BtCursor*);
  int (*xCount)(sqlite3*, BtCursor*, i64*);
  int (*xCountRange)(sqlite3*, BtCursor*, i64, i64, i64*);
  int (*xCountIndexRange)(sqlite3*, BtCursor*, UnpackedRecord*,
                          UnpackedRecord*, i64*);
  i64 (*xRowCountEst)(BtCursor*);
  void (*xCursorPin)(BtCursor*);
  void (*xCursorUnpin)(BtCursor*);
  void (*xCursorHintFlags)(BtCursor*, unsigned);
  int (*xCursorHasHint)(BtCursor*, unsigned int);
#ifndef SQLITE_OMIT_INCRBLOB
  int (*xPayloadChecked)(BtCursor*, u32, u32, void*);
  int (*xPutData)(BtCursor*, u32, u32, void*);
  void (*xIncrblobCursor)(BtCursor*);
#endif
#ifndef NDEBUG
  int (*xCursorIsValid)(BtCursor*);
#endif
  int (*xCursorIsValidNN)(BtCursor*);
};

/* Live/commit/savepoint copies of session VC state. In-memory only. */
typedef struct DoltVcState {
  ProllyHash stagedCatalog;
  u8 isMerging;
  u8 pendingReplayCommit;
  u8 replayKind;
  ProllyHash replaySnapshot;
  ProllyHash replayStaged;
  ProllyHash replayViolations;
  ProllyHash replayWorkingSetBasis;
  DoltliteReplaySeries replaySeries;
  ProllyHash mergeCommitHash;
  ProllyHash conflictsCatalogHash;
  /* Their side's catalog for the recorded conflicts; meaningful only while
  ** conflictsCatalogHash is set. */
  ProllyHash conflictsTheirCatalog;
  ProllyHash conflictsBaseCatalog;
  ProllyHash conflictsSourceCommit;
  ProllyHash constraintViolationsHash;
} DoltVcState;

typedef struct ProllyRowidCache ProllyRowidCache;

struct Btree {
  sqlite3 *db;
  BtShared *pBt;
  u8 inTrans;
  u32 iBDataVersion;
  u32 iLoadedWorkingStateVersion;
  u64 iLoadedRefreshGen;
  Btree *pNext;
  u64 nSeek;
  int nBackup;
  int nReadSnapshot;
  ProllyRowidCache *pSqlRowidCache;
  u64 nSqlRowidScan;

  Catalog cat;

/* Table numbers come from names and are spread over the whole range, so
** the per-table caches below are indexed by a hash of the number. The
** catalog cache checks the entry it lands on. A cursor count may include
** another root's cursors, which only costs the slower check. A trusted set
** holds the number itself, and a table that lands on a taken slot is simply
** not trusted. */
#define BTREE_NUM_SLOT(iTable,nBits) \
    ((int)(((u32)(iTable) * 0x9E3779B1u) >> (32-(nBits))))
#define BTREE_FAST_CAT_BITS 8
#define BTREE_FAST_CAT_SLOTS (1<<BTREE_FAST_CAT_BITS)
  i16 aFastCatIdx[BTREE_FAST_CAT_SLOTS];

#define BTREE_OPEN_CUR_BITS 8
#define BTREE_OPEN_CUR_SLOTS (1<<BTREE_OPEN_CUR_BITS)
#define BTREE_OPEN_CUR_SLOT(iRoot) BTREE_NUM_SLOT(iRoot, BTREE_OPEN_CUR_BITS)
  u32 aOpenCur[BTREE_OPEN_CUR_SLOTS];

#define BTREE_TRUSTED_CLEAN_BITS 8
#define BTREE_TRUSTED_CLEAN_MAX  (1<<BTREE_TRUSTED_CLEAN_BITS)
  Pgno aTrustedClean[BTREE_TRUSTED_CLEAN_MAX];
  Pgno aTrustedIdxOk[BTREE_TRUSTED_CLEAN_MAX];
  int iTrustedSchemaCookie;
  int iTrustedSchemaGen;

  u32 aMeta[16];

  void *pSchema;
  void (*xFreeSchema)(void*);

  u8 inTransaction;
  u8 bSchemaChangedTxn;
  u8 bMasterRootChangedTxn;
  u8 bTxnWrote;
  u8 bHasDeferredVerify;
  u8 bTxnCheckout;
  /* Branches an in-transaction checkout left with uncommitted writes, and
  ** the catalog the session arrived on. Each entry is the name, a tab, the
  ** hex catalog the branch had before this transaction wrote to it, and a
  ** newline. */
  char *zTxnLeftDirty;
  char *zTxnLeaving;
  u8 bTxnLeavingWrote;
  ProllyHash txnLeavingBase;
  ProllyHash txnArrivalCatalog;
  ProllyHash txnArrivalStaged;
  u8 bFilterSchemaPlaceholders;
  u8 bCatalogDropped;     /* OOM drop: empty committedCatalogHash is not a new db */
  u8 bForceCatalogReload; /* Invalidated: live catalog may lag committedCatalogHash */
  u8 bDeferredOpen;
  u8 bDeferredDefaultBranch;
  u8 bDeferredRevision;
  u8 bDeferredRegister;
  u8 bBeginTransBranchMissing;
  /* Commits with siblings on the same store as one publish: each stages
  ** its catalog, and the last to commit publishes and finishes them all. */
  struct DoltliteNonlocal *pNonlocal;
  void *pVirtualBaseMerge;
  DoltliteNoRules nonlocalNoRules;
  u8 bJoinedPublish;
  u8 bJoinedStaged;
  u8 bPresenceSynced;
  char *zPresenceBranch;
  sqlite3_file *pPresenceFile;  /* Borrowed graph-lock sidecar. */
  sqlite3_int64 iPresenceOffset;
  u8 bCommitAllSaved;
  u8 commitAllMerging;
  ProllyHash commitAllHead;
  ProllyHash commitAllStaged;
  ProllyHash commitAllMerge;
  u8 *pJoinedCat;
  int nJoinedCat;
  ProllyHash joinedCatHash;
  u8 bReadBranchMissing;
  u8 bVcScanRefused;
  /* A VC command opened this write transaction and ends it; nested
  ** statements inside the command must not commit or unlock it. */
  u8 bCommandTxn;
  u8 bCommandWritesRows;
  /* The command fails, but what it did is the outcome to publish. */
  u8 bCommandKeep;
  /* A command inside the caller's SQL transaction holds the graph lock. */
  u8 bCommandJoined;
  void *pAtomicCommand;
  u8 bAtomicCommandSeal;
  u32 nBranchInstall;
  u32 nCommandBranchInstall;
  /* The branch a command started on, kept when it first switches so a
  ** failed command can return to it. */
  u8 bCommandBranchSaved;
  char *zCommandBranch;
  /* A name a rollback replaced while the command's code may still hold it. */
  char *zCommandParkedBranch;
  u8 bPreserveDeferFks;
  ProllyHash preserveDeferFkCatalog;
  Pgno mxPageCount;

  int nSavepoint;
  int nSavepointAlloc;

  struct SavepointTableState {
    SavepointTableEntry *aTables;
    SavepointCatalogEntry *aCatalogSnapshot;
    u8 bCatalogSnapshot;
    u8 bStatement;
    u8 bTablesCaptured;
    u8 bSchemaChangedTxn;
    u8 bMasterRootChangedTxn;
    u8 bTxnWrote;

    SequenceRef *aSequences;
    int nSequences;
    u8 bSequences;

    SavepointPendingSnapshot *aPendingSnapshot;
    int nPendingSnapshot;
    int nPendingSnapshotAlloc;
    int nTables;
    Pgno iNextTable;
    Pgno iLargestRootPage;
    DoltVcState vc;
    u8 isRebasing;
    ProllyHash preRebaseWorkingCat;
    ProllyHash rebaseOntoCommit;
    ProllyHash rebaseEditCommit;
    char *zRebaseOrigBranch;
    char *zRebaseReturnBranch;
    u32 aMeta[16];
    /* The branch this state belongs to, and every other branch's refs as
    ** they stood when a checkout first left it. */
    char *zBranch;
    ChunkStoreRefsSnapshot refs;
    u8 bRefs;
  } *aSavepointTables;

  ProllyHash committedCatalogHash;
  ProllyHash loadedWorkingSet;
  ProllyHash committedCatalogShape;
  DoltVcState committedVc;
  u32 committedAMeta[16];
  ProllyHash catalogCacheHash;
  u8 *pCatalogCache;
  int nCatalogCache;
  u8 *pCatalogScratch;
  int nCatalogScratchCap;
#define BTREE_CATALOG_PATCH_MAX 16
  /* The last committed catalog known to be numbered from names, and how
  ** the record being committed was built: 0 roots patched into the committed
  ** one, 1 numbered from names, 2 numbers preserved. */
  ProllyHash canonCatalogHash;
  u8 eCatalogSerialize;
  struct CatalogAdded *aCatalogAdded;
  int *aCatalogHint;
  /* The cookie sum of the record at catalogCookieSumHash, and of the record
  ** being committed when the writer could derive it. */
  u64 catalogCookieSum;
  ProllyHash catalogCookieSumHash;
  u64 catalogAddedCookieSum;
  u8 bCatalogAddedCookieSum;
  int nCatalogHint;
  int nCatalogAdded;
  ProllyHash catalogAddedMaster;
  ProllyHash catalogAddedMasterSchema;
  u8 *pCatalogPatchPrev;
  u8 *pCatalogPatchNext;
  int nCatalogPatchBuf;
  int nCatalogPatch;
  struct BtreeCatalogPatchEntry {
    Pgno iTable;
    u32 rootOff;
    u32 schemaHashOff;
    u8 flags;
  } aCatalogPatch[BTREE_CATALOG_PATCH_MAX];
  ProllyHash loadedCatalogHash;
  int loadedCatalogN;
  u32 loadedUserVersion;
  u32 loadedAppId;
  u8 bLoadedCatalogV5;

  char *zBranch;
  char *zAuthorName;
  char *zAuthorEmail;
  int (*xCommitSign)(void*, const char*, const unsigned char*, int,
                     unsigned char**, int*, char**);
  void *pCommitSignArg;
  int (*xCommitVerify)(void*, const unsigned char*, int,
                       const unsigned char*, int, char**);
  void *pCommitVerifyArg;
  char *zSigningKey;
  char *zSignErr;
  const char *zSignKeyNext;
  u8 bSignNext;
  u8 isDetached;
  ProllyHash headCommit;
  DoltVcState vc;

  u8 isRebasing;
  ProllyHash preRebaseWorkingCat;
  ProllyHash rebaseOntoCommit;
  char *zRebaseOrigBranch;
  char *zRebaseReturnBranch;
  /* Edit-pause step commit. Continue reuses its message for staged changes. */
  ProllyHash rebaseEditCommit;

  void *pCvBatch;  /* merge-pass CV batch; owned by doltlite_constraint_violations.c */

  /* Merge source spec, valid only while mergeSourceSpecCommit matches. */
  char *zMergeSourceSpec;
  ProllyHash mergeSourceSpecCommit;

  const struct BtreeOps *pOps;
  void *pOrigBtree;
  char *zPendingEngineFilename;
  int pendingEngineFlags;
  int pendingEngineVfsFlags;
};

struct BtCursor {
  /* Zeroed by sqlite3BtreeCursorZero(): [0 .. pCur) and [pMutMap .. cachedCatIdx).
  ** Keep hot cursor/payload fields co-located in cache line 0 and right around
  ** pCur, and place uninitialized scratch arrays and guarded cache fields after
  ** cachedCatIdx. */
  u8 eState;
  u8 curFlags;
  u8 curPagerFlags;
  u8 hints;
  int skipNext;
  Btree *pBtree;
  const struct BtCursorOps *pCurOps;
  void *pOrigCursor;
  BtShared *pBt;
  BtCursor *pNext;
  Pgno pgnoRoot;
  u8 curIntKey;
  struct KeyInfo *pKeyInfo;

  ProllyCursor pCur;
  ProllyMutMap *pMutMap;

  u8 *pCachedPayload;
  int nCachedPayload;
  u8 cachedPayloadOwned;
  ProllyCacheEntry *pCachedFrom;
  u8 *pReconPayload;
  /* The column defaults this cursor encoded, by column, kept while the
  ** table's schema cookie stands. eState is 0 until the column is read. */
  struct ProllyAbsentCache {
    Table *pTab;
    struct ProllyAbsentCol { u8 *pEnc; int nEnc; int eState; } *a;
    int nCol;
    int cookie;
  } absent;
  u8 *pSeekRecord;
  int nSeekRecordAlloc;
  int nReconPayloadAlloc;
  u8 *pSeekSortKey;
  int nSeekSortKeyAlloc;
  int nSeekSortKey;
  int nSeekKeyField;
  int nEqProbeSortKey;
  int nEqProbeKeyField;
  i8 eqSeekMatch;  /* BTREE_SEEK_EQ landing: 1=prefix eq, -1=strictly gt, 0=none */
  u8 *pCompareSortKey;
  int nCompareSortKeyAlloc;
  int nCompareSortKey;
  int nCompareKeyField;
  u8 compareKeyInBuf;
  u8 keyInfoFlags;
  struct KeyInfo *pCachedKeyInfo;
  u8 *pMovetoRec;
  int nMovetoRecAlloc;
  i64 cachedIntKey;

  u8 isTableRoot;
  u8 isPinned;
  u8 flushSeekEdits;
  u8 mmActive;
  u8 mmPhysActive;
  /* Tripped because the catalog under the cursor was replaced or rolled
  ** back. A seek must not revive it: its table number may name another
  ** table now. A cursor faulted because its row changed can re-seek. */
  u8 bCatalogGone;
  u8 mmExactMiss;
  u8 deferredTreeSeek;
  u8 deferredMergedSeek;
#define MERGE_SRC_TREE  0
#define MERGE_SRC_MUT   1
#define MERGE_SRC_BOTH  2
  u8 mergeSrc;
  i8 mergeStepDir;  /* last merge step: +1/-1, or 0 after a seek */
  u8 syncParentChecked;
  u8 bNextInsertLockstep;
  u8 cachedTabValid;

  int mmIdx;
  int mmPhysIdx;
  u32 mmMissKeyHash;
  int mmMissHashSlot;
  u32 mmMissHashGen;
  Pgno countedOpenCurRoot;
  Pgno syncParentRoot;
  int syncParentCatIdx;
  i64 nKey;
  void *pKey;
  u64 nSeek;
  const u8 *pSkCacheKey;

  /* === First field NOT zeroed by sqlite3BtreeCursorZero() ===
  ** cachedCatIdx is initialized explicitly right after memset.
  ** All following fields are initialized on cursor open or guarded by flags
  ** above (e.g. pSeekSortKey, nCompareSortKey, mmExactMiss, cachedTabValid). */
  int cachedCatIdx;
  int nSkCacheKey;
  int iSkCacheNextCol;
  int iSkCacheNextOff;
  const struct KeyInfo *pSkCacheKeyInfo;
  u8 aSeekSortKey[64];
  u8 aCompareSortKey[40];
  i64 mmMissIntKey;
  int nMmMissKey;
  u32 mmMissGeneration;
  u32 nWriteStep;
  u32 nWriteFullLoad;
  Table *pCachedTab;
  Schema *pCachedSchema;
  int cachedSchemaCookie;
  int cachedSchemaGen;
  u8 syncParentIsInt;
  u8 syncParentPkCol;
  u8 aSyncPkColIdx[4];
};
void prollyAbsentCacheClear(struct ProllyAbsentCache*);

struct TableEntry *catFind(Catalog *cat, Pgno iTable);
struct TableEntry *catAdd(Catalog *cat, Pgno iTable, u8 flags);
void catRemove(Catalog *cat, Pgno iTable);
void catFree(Catalog *cat);
struct TableEntry *btreeFindTableSlow(Btree *p, Pgno iTable);

static inline struct TableEntry *findTable(Btree *p, Pgno iTable){
  int idx = (int)p->aFastCatIdx[BTREE_NUM_SLOT(iTable, BTREE_FAST_CAT_BITS)];
  if( (unsigned)idx < (unsigned)p->cat.n
   && p->cat.a[idx].iTable == iTable ){
    return &p->cat.a[idx];
  }
  return btreeFindTableSlow(p, iTable);
}
static SQLITE_INLINE struct TableEntry *cursorTableEntry(BtCursor *pCur){
  Catalog *cat = &pCur->pBtree->cat;
  int idx = pCur->cachedCatIdx;
  if( idx>=0 && idx<cat->n && cat->a[idx].iTable==pCur->pgnoRoot ){
    return &cat->a[idx];
  }
  {
    struct TableEntry *pTE = catFind(cat, pCur->pgnoRoot);
    pCur->cachedCatIdx = pTE ? (int)(pTE - cat->a) : -1;
    return pTE;
  }
}
static SQLITE_INLINE void btreeClearTrustedClean(Btree *p){
  memset(p->aTrustedClean, 0, sizeof(p->aTrustedClean));
  memset(p->aTrustedIdxOk, 0, sizeof(p->aTrustedIdxOk));
}
static SQLITE_INLINE void btreeSetTrustedMaskBit(Pgno *aSet, Pgno iTable){
  if( iTable>=2 ){
    Pgno *p = &aSet[BTREE_NUM_SLOT(iTable, BTREE_TRUSTED_CLEAN_BITS)];
    if( *p==0 ) *p = iTable;
  }
}
static SQLITE_INLINE int btreeTestTrustedMaskBit(const Pgno *aSet, Pgno iTable){
  return iTable>=2
      && aSet[BTREE_NUM_SLOT(iTable, BTREE_TRUSTED_CLEAN_BITS)]==iTable;
}
static SQLITE_INLINE void btreeClearTableTrustedClean(Btree *p, Pgno iTable){
  int i = BTREE_NUM_SLOT(iTable, BTREE_TRUSTED_CLEAN_BITS);
  if( p->aTrustedClean[i]==iTable ) p->aTrustedClean[i] = 0;
  if( p->aTrustedIdxOk[i]==iTable ) p->aTrustedIdxOk[i] = 0;
}
static inline struct TableEntry *addTable(Btree *p, Pgno iTable, u8 flags){
  int bWasEmpty = (p->cat.n==0);
  struct TableEntry *pTE = catAdd(&p->cat, iTable, flags);
  if( pTE ){
    if( bWasEmpty ) btreeClearTrustedClean(p);
    if( iTable>=2 && (flags & BTREE_BLOBKEY)!=0
     && p->db && p->inTrans==TRANS_WRITE
     && !p->bTxnCheckout && !p->bCommandTxn
     && p->pBt && p->pBt->pStore && !p->pBt->pStore->notADatabase
     && (((p->db->flags & SQLITE_WriteSchema)==0 && iTable < p->cat.iNextTable)
         || (p->db->mDbFlags & DBFLAG_PreferBuiltin)!=0) ){
      btreeSetTrustedMaskBit(p->aTrustedClean, iTable);
    }
  }
  return pTE;
}
static inline void removeTable(Btree *p, Pgno iTable){
  btreeClearTableTrustedClean(p, iTable);
  catRemove(&p->cat, iTable);
}
static SQLITE_INLINE void clearMergeCursorState(BtCursor *pCur){
  pCur->mmIdx = -1; pCur->mmPhysIdx = -1;
  pCur->mmActive = 0; pCur->mmPhysActive = 0;
  pCur->mmExactMiss = 0; pCur->mmMissHashSlot = -1;
  pCur->deferredTreeSeek = 0; pCur->deferredMergedSeek = 0;
  pCur->mergeSrc = MERGE_SRC_TREE; pCur->mergeStepDir = 0;
  pCur->curFlags &= ~BTCF_AtLast;
}

static SQLITE_INLINE void tableEntryBumpFlushEpoch(struct TableEntry *pTE){
  if( pTE ){
    pTE->flushEpoch++;
    if( pTE->flushEpoch==0 ) pTE->flushEpoch = 1;
  }
}

static SQLITE_INLINE void tableEntryFreePending(struct TableEntry *pTE){
  if( pTE && pTE->pPending ){
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    prollyMutMapFree(pMap);
    sqlite3_free(pMap);
    pTE->pPending = 0;
    tableEntryBumpFlushEpoch(pTE);
  }
}

static inline void resetCursorTransientState(BtCursor *pC){
  pC->pMutMap = 0;
  pC->cachedCatIdx = -1;
  pC->syncParentRoot = 0;
  pC->syncParentCatIdx = -1;
  pC->syncParentChecked = 0;
  pC->bNextInsertLockstep = 0;
  pC->cachedTabValid = 0;
  pC->pCachedTab = 0;
  pC->pCachedSchema = 0;
  CLEAR_CACHED_PAYLOAD(pC);
  clearMergeCursorState(pC);
}

/* Cursors alias the pending map of a TableEntry; a statement left open
** across a catalog swap would otherwise reach the freed entry. */
static inline void btreeDetachCatalogCursors(Btree *p){
  BtCursor *pC;
  sqlite3BtreeClearSqlRowidCache(p, 0);
  memset(p->aOpenCur, 0, sizeof(p->aOpenCur));
  for(pC = p->pBt ? p->pBt->pCursor : 0; pC; pC = pC->pNext){
    if( pC->pBtree!=p ) continue;
    resetCursorTransientState(pC);
    if( pC->pgnoRoot > 0 ){
      p->aOpenCur[BTREE_OPEN_CUR_SLOT(pC->pgnoRoot)]++;
      pC->countedOpenCurRoot = pC->pgnoRoot;
    }else{
      pC->countedOpenCurRoot = 0;
    }
  }
}

static inline void btreeFreeCatalogTables(Btree *p){
  btreeClearTrustedClean(p);
  btreeDetachCatalogCursors(p);
  catFree(&p->cat);
}

void invalidateCursors(BtShared *pBt, Pgno iTable, int errCode);
void invalidateSchema(Btree *pBtree);
void refreshCursorMutMapAliases(Btree *pBtree, BtShared *pBt,
                                        Pgno iTable, ProllyMutMap *pNewMap);
int getCursorPayload(BtCursor *pCur, const u8 **ppData, int *pnData);
int prollyBaseBytesOverPendingDelete(BtCursor *pCur,
                                     const u8 *pKey, int nKey, i64 intKey,
                                     const u8 *pNew, int nNew,
                                     int nSchemaField, int bTrimmed,
                                     int bOverwrite,
                                     int (*xAbsentIsNull)(void*, int),
                                     void *pAbsentCtx,
                                     u8 **ppKeep, int *pnKeep);
int prollyBtCursorCurrentSortKey(BtCursor *pCur, const u8 **ppKey, int *pnKey);
int flushIfNeeded(BtCursor *pCur);
int flushScanDeletes(BtCursor *pCur);
int flushPendingForTable(Btree *pBtree, BtShared *pBt,
                                struct TableEntry *pTE, int clearInPlace);
int flushPendingToScratchRoot(BtShared *pBt, const struct TableEntry *pTE,
                              ProllyHash *pNewRoot);
int cacheCursorPayloadCopy(BtCursor *pCur, const u8 *pData, int nData);
int serializeUnpackedRecordBuffer(
  UnpackedRecord *pRec, u8 **ppBuf, int *pnAlloc, int *pnOut
);
int mutMapShouldDrain(BtCursor *pCur);
int prollyBtreeCursorTreeOverflow(BtCursor *pCur, ProllyOverflowRef *pRef,
                                  int *pRc);
int cacheCursorPayloadZeroTail(BtCursor *pCur, const u8 *pData,
                               int nData, i64 nZeroTail);
int currentMutMapEntry(BtCursor *pCur, ProllyMutMapEntry **ppEntry);
void setCursorToMutMapEntryPhys(BtCursor *pCur, int physIdx);
const char *findTableNumberName(sqlite3 *db, Pgno iTable);
int cachedSeekKeyMatchesCurrent(BtCursor *pCur);
void cacheCurrentTreePayloadIfIntKey(BtCursor *pCur);
void cacheCurrentTreeStoredPayloadNonIntKey(BtCursor *pCur);
int copyZeroTailPayload(ProllyMutMapEntry *e, u32 offset, u32 amt, void *pBuf);
void btreeMarkWorkingStateChanged(Btree *p, int bLocal);
int btreeWorkingSetMoved(Btree*);
int rollbackNeedsSchemaReset(Btree *pBtree);
void prollyBtreeCursorCurrentTreeValueSpan(
  BtCursor *pCur,
  const u8 **ppData,
  int *pnData,
  int *pnAvail
);
int prollyBtreeCursorCurrentTreeValueCopy(
  BtCursor *pCur,
  u32 offset,
  u32 amt,
  void *pBuf
);

int cacheCursorPayloadReconstructed(
  BtCursor *pCur, const u8 *pSortKey, int nSortKey
);
int prollyBtreeClose(Btree*);
void btreeCloseStore(BtShared *pBt);
void prollyBtreeRefreshIndexBudget(Btree*);
int prollyBtreeBeginTrans(Btree*, int, int*);
int prollyBtreeCommitPhaseOne(Btree*, const char*);
int prollyBtreeCommitPhaseTwo(Btree*, int);
int prollyBtreeCommit(Btree*);
int prollyBtreeRollback(Btree*, int, int);
int prollyBtreeBeginStmt(Btree*, int);
int prollyBtreeSavepoint(Btree*, int, int);

int prollyBtCursorFirst(BtCursor*, int*);
int prollyBtCursorLast(BtCursor*, int*);
int prollyBtCursorNext(BtCursor*, int);
int prollyBtCursorPrevious(BtCursor*, int);
int prollyBtCursorEof(BtCursor*);
int prollyBtCursorIsEmpty(BtCursor*, int*);
int prollyBtCursorTableMoveto(BtCursor*, i64, int, int*);
int prollyBtCursorIndexMoveto(BtCursor*, UnpackedRecord*, int*);
i64 prollyBtCursorIntegerKey(BtCursor*);
u32 prollyBtCursorPayloadSize(BtCursor*);
int prollyBtCursorPayload(BtCursor*, u32, u32, void*);
const void *prollyBtCursorPayloadFetch(BtCursor*, u32*);
sqlite3_int64 prollyBtCursorMaxRecordSize(BtCursor*);
i64 prollyBtCursorOffset(BtCursor*);
int prollyBtCursorInsert(BtCursor*, const BtreePayload*, int, int);
int prollyBtCursorDelete(BtCursor*, u8);
int prollyBtCursorTransferRow(BtCursor*, BtCursor*, i64);
void prollyBtCursorClearCursor(BtCursor*);
int prollyBtCursorCount(sqlite3*, BtCursor*, i64*);
int prollyBtCursorCountRange(sqlite3*, BtCursor*, i64, i64, i64*);
int prollyBtCursorCountIndexRange(sqlite3*, BtCursor*, UnpackedRecord*,
                                         UnpackedRecord*, i64*);
int sortKeyFromUnpackedForCount(BtCursor*, UnpackedRecord*, u8**, int*, int*);
int prollyMemIsExact9ByteSortKeyNum(const Mem *pMem);
int prollyBlobFieldSuccessor(const u8 *pKey, int nKey, int bLastExactNum,
                             u8 **ppOut, int *pnOut);
int doltliteBtreeSumRange(sqlite3*, BtCursor*, int, i64, i64,
                          UnpackedRecord*, UnpackedRecord*,
                          int, int, int, i64*, i64*);
int doltliteBtreeCountLike(sqlite3*, BtCursor*, int, const u8*, int, int,
                           i64*, i64*);
i64 prollyBtCursorRowCountEst(BtCursor*);
void prollyBtCursorCursorPin(BtCursor*);
void prollyBtCursorCursorUnpin(BtCursor*);
void prollyBtCursorCursorHintFlags(BtCursor*, unsigned);
int prollyBtCursorCursorHasHint(BtCursor*, unsigned int);
#ifndef SQLITE_OMIT_INCRBLOB
int prollyBtCursorPayloadChecked(BtCursor*, u32, u32, void*);
int prollyBtCursorPutData(BtCursor*, u32, u32, void*);
void prollyBtCursorIncrblobCursor(BtCursor*);
#endif
#ifndef NDEBUG
int prollyBtCursorCursorIsValid(BtCursor*);
#endif
int prollyBtCursorCursorIsValidNN(BtCursor*);

extern const struct BtreeOps prollyBtreeOps;
extern const struct BtreeOps origBtreeVtOps;
extern const struct BtCursorOps prollyCursorOps;
extern const struct BtCursorOps origCursorVtOps;
const void *origBtreePayloadFetchWithSize(void *pCur, u32 *pAmt, u32 *pSize);
SQLITE_OPT_INLINE const void *sqlite3BtreePayloadFetchWithSize(BtCursor *pCur, u32 *pAmt, u32 *pSize);
SQLITE_OPT_INLINE int sqlite3BtreeNextFast(BtCursor *pCur, int flags);
SQLITE_OPT_INLINE int sqlite3BtreePreviousFast(BtCursor *pCur, int flags);
int sqlite3BtreeProllySortKeyFieldCached(
  BtCursor *pCur, int iField, SortKeyField *pField, u32 *aSerial, int bSameRow
);

static inline int btreeIsProlly(Btree *p){
  return p && p->pOps==&prollyBtreeOps && p->pBt;
}

typedef struct BtreeBranchState BtreeBranchState;
struct BtreeBranchState {
  ProllyHash catalog;
  ProllyHash headCommit;
  ProllyHash stagedCatalog;
  ProllyHash mergeCommit;
  ProllyHash conflictsCatalog;
  ProllyHash preRebaseCatalog;
  ProllyHash rebaseOnto;
  ProllyHash constraintViolations;
  char *zRebaseOrigBranch;
  char *zRebaseReturnBranch;
  u8 isMerging;
  u8 isRebasing;
};
int btreeParseWorkingSetState(const u8 *data, int nData, int bAllocStrings,
                              BtreeBranchState *pState);
int btreeLoadWorkingSetState(ChunkStore *cs, const char *zBranch,
                             int bAllocStrings, BtreeBranchState *pState);
int btreeLoadBranchState(ChunkStore*, const char*, int, BtreeBranchState*);
void btreeClearBranchState(BtreeBranchState*);
int btreeFillWorkingSetState(u8 *buf, const BtreeBranchState *pState);
int btreeStoreWorkingSetState(ChunkStore *cs, const char *zBranch,
                              const BtreeBranchState *pState);
void btreeSessionWorkingSetState(const Btree *p, const ProllyHash *pCat,
                                 const ProllyHash *pCommit,
                                 BtreeBranchState *pOut);
void btreeApplyBranchStateToSession(Btree *p, BtreeBranchState *pState,
                                    int bPreserveReplay);
int btreeReadWorkingCatalog(ChunkStore*, const char*, ProllyHash*, ProllyHash*);
int btreeWriteWorkingState(ChunkStore*, const char*, const ProllyHash*,
                           const ProllyHash*);
void btreeBumpLocalDataVersion(Btree*);
void btreeBumpExternalDataVersion(Btree*);
int btreeRefreshFromDisk(Btree*);
int btreeStoreSiblingInTxn(BtShared*);
int btreeRefreshSharedWorkingState(Btree*);
void btreeMaybeResetPeerSchema(Btree*, const ProllyHash*, const ProllyHash*,
                               int);
int btreeIsMainSchemaVtabCursor(sqlite3*, struct VdbeCursor*);
int btreeReadResult(Btree*, int);
int btreeReloadBranchWorkingStateInto(Btree*, int, ProllyHash*);
int doltliteBtreeHydrateDeferred(Btree*);
int doltliteOriginSourceEnable(ChunkStore*, sqlite3*, int*);
void doltliteOriginSourceDisable(ChunkStore*);
int doltliteOriginSourceIsEnabled(ChunkStore*);
int doltliteBtreeRunDeferredWork(sqlite3*);
int doltliteBtreeCheckEmptyEngine(Btree*);
void doltliteBtreeRegistrationDone(sqlite3*);
void btreeStoreCommittedFromCurrent(Btree*, const ProllyHash*);
void btreeCaptureCommittedCatalogShape(Btree *p);
int btreeTxnStateChanged(Btree *p);
int syncBtreeSavepoints(Btree*);
int ensureStatementSavepointsCaptured(Btree*);
int pushSavepoint(Btree*, int);
void freeSavepointTables(struct SavepointTableState*);
void btreeDiscardAllSavepoints(Btree*);
int snapshotPendingForFlush(Btree*, Pgno, ProllyMutMap**, ProllyMutMap**, int*);
void undoSnapshotPendingForFlush(Btree*, Pgno, ProllyMutMap**, ProllyMutMap*);
void btreeClearCatalogCache(Btree*);
void btreeTakeCatalogCache(Btree*, u8**, int, const ProllyHash*);
int btreeBranchDeletedByPeer(Btree*, BtShared*);
void btreeUnpinSnapshot(BtShared*);
void btreeReleaseTxnGraphLock(BtShared*);
void commitPhaseTwoReleaseGraph(Btree*, BtShared*);
void faultBtreeCursor(BtCursor*, int, int, int);
void detachBtreeCursors(Btree*, BtShared*, int, int, int);
void dropCatalogAfterRestoreOom(Btree*, BtShared*, int);
int commitPhaseTwoStageCatalog(Btree*, BtShared*, u8**, int*, ProllyHash*);
int commitPhaseTwoPrepSchemaReload(Btree*, BtShared*, const u8*, int, Btree*);
void commitPhaseTwoAdoptReloadedCatalog(Btree*, Btree*, int*);
void commitPhaseTwoEndWriteTxn(Btree*);
int commitPhaseTwoFailRestore(Btree*, BtShared*, int, u8**, Btree*, int*);
int commitChunkStore(BtShared*, int);
int restoreFromCommitted(Btree*);
void rollbackResetSchema(Btree*, int);
int persistRolledBackSessionState(Btree*, BtShared*, int);
int btreeCommitJoinedWrite(Btree*, BtShared*);
int btreeCommandRollback(Btree*, BtShared*, int);
typedef struct SchemaCatalogRow SchemaCatalogRow;
struct SchemaCatalogRow {
  i64 iRowid;
  Pgno oldPg;
  Pgno newPg;
  Pgno iSlot;
  i64 iCanonRowid;
  u8 bNoNumber;           /* Shares its table's number, or has none */
  char *zType;
  char *zName;
  char *zTblName;
  char *zSql;
};

void freeSchemaCatalogRows(SchemaCatalogRow *aRows, int nRows);
int schemaTypeRank(const char *zType);
int schemaCatalogAssignSlots(SchemaCatalogRow *aRows, int nRows);
int commitPhaseTwoRemapSchemaInPlace(Btree *p, Btree *pReload);
void btreeClearCatalogAdded(Btree*);
int catalogAddedRemapSchema(Btree*, u32 cookie);
void catalogAddedRenumber(Btree*);
#ifdef DOLTLITE_PROLLY_CHECK
void catalogAddedAdoptCheck(Btree*, const u8*, int, int);
#endif
u32 catalogRecordCookie(const u8*, int, const ProllyHash*, u64*);
u64 catalogEntryCookie(const u8*, const CatalogRawEntry*);
u32 catalogCookieOfSum(const u8*, u64);
u64 catalogMintIdent(const struct TableEntry *aTables, int nTables,
                     const char *zName);
int serializeCatalogAddedObjects(Btree *pBtree, u8 **ppOut, int *pnOut);
int serializeCatalog(Btree *pBtree, u8 **ppOut, int *pnOut);
int schemaNameIsInternalAutoindex(const char *zName);
u8 *buildSchemaCatalogRecord(
  const char *zType,
  const char *zName,
  const char *zTblName,
  i64 iRootpage,
  const char *zSql,
  int *pnOut
);
int loadSchemaCatalogRows(
  Btree *pBtree,
  struct TableEntry *aTables,
  int nTables,
  SchemaCatalogRow **ppRows,
  int *pnRows,
  ProllyHash *pMasterRoot,
  u8 *pMasterFlags
);
int serializeCatalog(Btree*, u8**, int*);
int serializeCatalogPatchRoots(Btree*, u8**, int*);
int btreeCleanCommittedCatalogHash(Btree*, ProllyHash*);
int doltliteFlushAndSerializeBtreeCatalog(Btree*, u8**, int*);
int doltliteVcScanSwapCheck(sqlite3*, const ProllyHash*);
int serializeCatalogForCommit(Btree*, u8**, int*);
int deserializeCatalog(Btree*, const u8*, int);
void initDefaultMeta(Btree*);
void resetConnectionSchema(Btree*);
void prollyInvalidateIncrblobCursors(BtShared*, Pgno, i64, int);
void prollyInvalidateIncrblobCursorsByKey(BtShared*, Pgno, const u8*, int);
void refreshCursorRoot(BtCursor*);
int applyMutMapToTableRoot(BtShared*, struct TableEntry*, ProllyMutMap*);
void doltliteBtreeCarryNocaseNulMemo(struct TableEntry*, ProllyMutMap*,
                                     const ProllyHash*);
int doltliteBtreeNocaseNulInsert(BtCursor*, const u8*, int);
void doltliteBtreeDropOrderMemos(Btree*);
int flushAllPending(Btree*, BtShared*, Pgno);
int prollyPrepareCursorWrite(BtCursor *pCur);
int prollyFlushAndRebindAfterDelete(BtCursor *pCur);
int prollyVerifyMutMapDeletes(BtShared *pBt, const ProllyHash *pRoot,
                              u8 flags, ProllyMutMap *pMap);
int btreeCanDeferVerifyToCommit(sqlite3 *db, Btree *p);

int btreeBlobRowMayTrim(BtCursor*, const u8*, int);

static SQLITE_INLINE int recordMayEndInNull(const u8 *pIn, int nIn){
  if( pIn && nIn>=2 && pIn[0]<0x80 && pIn[0]>=2 && pIn[0]<=nIn
   && pIn[pIn[0]-1]!=0 ){
    return 0;
  }
  return 1;
}

static SQLITE_INLINE int recordHasMoreFields(const u8 *pRec, int nRec, int nKeyField){
  if( pRec && nRec>=2 && pRec[0]>=2 && pRec[0]<0x80 && pRec[0]<=nRec ){
    int i, nHdr = pRec[0], nFld = 0;
    for(i=1; i<nHdr; i++){
      if( (pRec[i] & 0x80)==0 && ++nFld>nKeyField ) return 1;
    }
  }
  return 0;
}

static SQLITE_INLINE int btreeCleanIdxSchemaOk(sqlite3 *db, Btree *p, Pgno iTable){
  Schema *pSchema;
  HashElem *pElem;
  if( !btreeTestTrustedMaskBit(p->aTrustedClean, iTable) ) return 0;
  pSchema = (db && db->nDb>0 && db->aDb[0].pBt==p) ? db->aDb[0].pSchema : 0;
  if( !pSchema ) return 0;
  if( p->iTrustedSchemaCookie!=pSchema->schema_cookie
   || p->iTrustedSchemaGen!=pSchema->iGeneration ){
    memset(p->aTrustedIdxOk, 0, sizeof(p->aTrustedIdxOk));
    p->iTrustedSchemaCookie = pSchema->schema_cookie;
    p->iTrustedSchemaGen = pSchema->iGeneration;
  }
  if( btreeTestTrustedMaskBit(p->aTrustedIdxOk, iTable) ) return 1;
  for(pElem=sqliteHashFirst(&pSchema->idxHash); pElem; pElem=sqliteHashNext(pElem)){
    Index *pIdx = (Index*)sqliteHashData(pElem);
    if( pIdx && pIdx->tnum==iTable ){
      if( !pIdx->bHasExpr && pIdx->pTable
       && (pIdx->pTable->tabFlags & TF_HasVirtual)==0 ){
        btreeSetTrustedMaskBit(p->aTrustedIdxOk, iTable);
        return 1;
      }
      return 0;
    }
  }
  return 0;
}

static SQLITE_INLINE int btreeCanDeferCleanTxn(sqlite3 *db, Btree *p){
  Vdbe *pV, *pRun = 0;
  int i;
  if( !db || !p || !p->pBt || !p->pBt->pStore
   || db->nDb<=0 || db->aDb[0].pBt!=p
   || db->autoCommit || db->pSavepoint || db->nSavepoint>0
   || db->mallocFailed || db->nVdbeActive!=1 || db->nVdbeWrite!=1
   || db->xUpdateCallback
#ifdef SQLITE_ENABLE_PREUPDATE_HOOK
   || db->xPreUpdateCallback
#endif
   || (db->flags & (SQLITE_WriteSchema|SQLITE_CorruptRdOnly|SQLITE_IgnoreChecks))!=0
   || p->inTrans!=TRANS_WRITE || p->bCommandTxn || p->bJoinedPublish
   || p->bTxnCheckout || p->bSchemaChangedTxn || p->bMasterRootChangedTxn
   || !prollyHashIsEmpty(&p->vc.conflictsCatalogHash)
   || p->pBt->pStore->bRefsStale || p->pBt->inCatalogSerialize
   || p->pBt->pStore->notADatabase
   || p->nSavepoint > db->nStatement ){
    return 0;
  }
  for(i=0; i<p->nSavepoint; i++){
    if( !p->aSavepointTables || !p->aSavepointTables[i].bStatement ) return 0;
  }
  for(pV=db->pVdbe; pV; pV=pV->pVNext){
    if( pV->eVdbeState==VDBE_RUN_STATE ){ if( pRun ) return 0; pRun = pV; }
  }
  return pRun && !pRun->readOnly && pRun->bIsReader && pRun->rc==SQLITE_OK
      && pRun->expired!=1 && pRun->nResColumn==0
      && !pRun->nFkConstraint && !pRun->pProgram && !pRun->nFrame
      && !pRun->hasVUpdate;
}

static SQLITE_INLINE int btreeCanDeferCleanIdxOp(
  sqlite3 *db, Btree *p, Pgno iTable
){
  return p && btreeTestTrustedMaskBit(p->aTrustedClean, iTable)
      && btreeCanDeferCleanTxn(db, p)
      && btreeCleanIdxSchemaOk(db, p, iTable);
}

static SQLITE_INLINE int btreeCanDeferVerifyExplicit(sqlite3 *db, Btree *p){
  int i, nNeed = 0;
  if( !p || !p->pBt || p->pBt->pCursor || !btreeCanDeferCleanTxn(db, p) ) return 0;
  for(i=0; i<p->cat.n; i++){
    struct TableEntry *pTE = &p->cat.a[i];
    ProllyMutMap *pMap = (ProllyMutMap*)pTE->pPending;
    if( pMap && pMap->nNeedVerify>0 ){
      if( !btreeCleanIdxSchemaOk(db, p, pTE->iTable) ) return 0;
      nNeed++;
    }
  }
  return nNeed>0;
}

static SQLITE_INLINE int btreeCommitKeepsTrustedClean(const Btree *p){
  return p->db && p->db->nVdbeActive>0
      && (p->db->flags & SQLITE_WriteSchema)==0
      && !p->bTxnCheckout && !p->bCommandTxn && !p->bJoinedPublish;
}

static SQLITE_INLINE void btreeRemapTrustedCleanForReload(
  Btree *p, Btree *pReload, Pgno *aNewTrusted
){
  int i;
  memset(aNewTrusted, 0, BTREE_TRUSTED_CLEAN_MAX * sizeof(Pgno));
  if( !btreeCommitKeepsTrustedClean(p) ) return;
  for(i=0; i<p->cat.n; i++){
    struct TableEntry *pOld = &p->cat.a[i];
    if( btreeTestTrustedMaskBit(p->aTrustedClean, pOld->iTable)
     && pOld->iCommitTable>=2
     && (!pReload || findTable(pReload, pOld->iCommitTable)!=0) ){
      btreeSetTrustedMaskBit(aNewTrusted, pOld->iCommitTable);
    }
  }
}

static SQLITE_INLINE int prollyEncodeIdxDeleteDescKey(
  BtCursor *pCur, Mem *aKeyMem, int nField,
  const u8 **ppKeyBuf, int *pnKey
){
  int i, rc;
  for(i=0; i<nField; i++){
    const CollSeq *pColl = pCur->pKeyInfo->aColl[i];
    u16 f = aKeyMem[i].flags;
    if( (pColl && !sqlite3IsBinary(pColl))
     || (f & (MEM_Real|MEM_IntReal|MEM_Zero))!=0
     || ((f & MEM_Int)!=0 && !sortKeyInt64FitsExact(aKeyMem[i].u.i))
     || ((f & MEM_Str)!=0 && aKeyMem[i].enc!=pCur->pKeyInfo->enc) ){
      return SQLITE_NOTFOUND;
    }
  }
  pCur->nSeekSortKey = 0; pCur->nSeekKeyField = 0;
  rc = sortKeyFromMemPrefixCollBuffer(aKeyMem, nField, nField, pCur->pKeyInfo,
      &pCur->pSeekSortKey, &pCur->nSeekSortKeyAlloc, pnKey);
  if( rc==SQLITE_NOMEM ) return btreeReadResult(pCur->pBtree, rc);
  if( rc!=SQLITE_OK ) return SQLITE_NOTFOUND;
  *ppKeyBuf = pCur->pSeekSortKey;
  return SQLITE_OK;
}
void doltliteBtreeReleasePresence(Btree *p);
int flushDeferredEdits(Btree*, BtShared*);
int flushDeferredEditsBatch(Btree*, BtShared*);
int saveAllCursors(Btree*, BtShared*, Pgno, BtCursor*);
int saveCursorPosition(BtCursor*);
int restoreCursorPosition(BtCursor*, int*);
int prollyBtCursorSeekMergedAtOrAfter(BtCursor*, const u8*, int, int*);
int prollyIndexMovetoExactSortKey(BtCursor*, const u8*, int, int*);
int currentMergedKey(BtCursor*, const u8**, int*);
int countTreeEntries(Btree*, Pgno, i64*);
int countTreeEntriesLive(Btree*, Pgno, i64*);
int keyInfoHasUnsupportedCollation(const KeyInfo*, int);
int unpackedRecordHasNocaseNul(const KeyInfo*, const UnpackedRecord*);
int sortKeyFromUnpackedRecordBuffer(BtCursor*, UnpackedRecord*, int,
                                    u8**, int*, int*, u8**, int*);
int cursorEnsureMaterialized(BtCursor *pCur, int bFaultOnErr);
int tableEntryIsTableRoot(Btree*, struct TableEntry*, int*);
int mergeLast(BtCursor *pCur, int *pRes);
int mergeScan(BtCursor *pCur, int dir, int *pRes);
static SQLITE_INLINE int prollyCursorCheckInterrupt(BtCursor *pCur){
  sqlite3 *db = pCur && pCur->pBtree ? pCur->pBtree->db : 0;
  if( db && AtomicLoad(&db->u1.isInterrupted)
   && !doltliteVcInterruptDeferred(db, 0) ){
    return SQLITE_INTERRUPT;
  }
  return SQLITE_OK;
}
int advanceTreeCursor(BtCursor*, int);
int prollyCursorSkipDeleteOnlyTree(BtCursor*, int);
int orderedMutMapEntryAt(ProllyMutMap*, int, ProllyMutMapEntry**);
int unpackedRecordCanUseIntSortKey(BtCursor*, UnpackedRecord*, int);
int sortKeyFromIntRecordLocal(BtCursor*, const u8*, int, int, u8*, int, int*);
int sortKeyFromUnpackedIntRecordBuffer(UnpackedRecord*, int, u8**, int*, int*);
int btreeCanonicalizeIntKeyInsert(
  BtCursor *pCur,
  i64 iKey,
  int *pnZero,
  int flags,
  int sameKey,
  const u8 **ppData,
  int *pnData,
  u8 **ppKeep,
  u8 **ppCanon
);
int btreeCanonicalizeBlobKeyInsert(
  BtCursor *pCur,
  const u8 *pSortKey,
  int nSortKey,
  int sameKey,
  int isIndex,
  int nKeyField,
  int flags,
  int seekResult,
  int *pStorePayload,
  int *pbKeyOnly,
  const u8 **ppStoredPayload,
  int *pnStoredPayload,
  u8 **ppKeep,
  u8 **ppCanon
);
static SQLITE_INLINE int collationNameIsLossy(const char *zName){
  return zName!=0
      && (sqlite3StrICmp(zName, "NOCASE")==0
       || sqlite3StrICmp(zName, "RTRIM")==0);
}
static SQLITE_INLINE int cursorCanonicalRowWrite(BtCursor *pCur){
  u32 mask = DBFLAG_InternalDml | DBFLAG_CanonicalInternalDml;
  if( pCur->curFlags & BTCF_Incrblob ) return 0;
  return (pCur->pBtree->db->mDbFlags & mask) != DBFLAG_InternalDml;
}
static SQLITE_INLINE int prollyMutateTableRoot(
  BtShared *pBt,
  const ProllyHash *pOldRoot,
  u8 flags,
  ProllyMutMap *pEdits,
  ProllyHash *pNewRoot
){
  ProllyMutator mut;
  int rc;
  if( pEdits && pEdits->nNeedVerify>0 ){
    rc = prollyVerifyMutMapDeletes(pBt, pOldRoot, flags, pEdits);
    if( rc!=SQLITE_OK ) return rc;
  }
  memset(&mut, 0, sizeof(mut));
  mut.pStore = pBt->pStore;
  mut.pCache = &pBt->cache;
  mut.oldRoot = *pOldRoot;
  mut.pEdits = pEdits;
  mut.flags = flags;
  rc = prollyMutateFlush(&mut);
  if( rc==SQLITE_OK ) *pNewRoot = mut.newRoot;
  return rc;
}
int prollyInvokeBusyHandler(void*);
int doltliteRegister(sqlite3*);


static SQLITE_INLINE void cursorCurrentTreeValue(
  BtCursor *pCur,
  const u8 **ppData,
  int *pnData
){
  ProllyCursor *pProllyCur = &pCur->pCur;
  ProllyCacheEntry *pLeaf;
  ProllyNode *pNode;
  int i;
  u32 off0, off1;
  assert( pCur!=0 );
  assert( pProllyCur->eState==PROLLY_CURSOR_VALID );
  assert( pProllyCur->iLevel>=0 && pProllyCur->iLevel<PROLLY_CURSOR_MAX_DEPTH );
  pLeaf = pProllyCur->aLevel[pProllyCur->iLevel].pEntry;
  assert( pLeaf!=0 );
  pNode = &pLeaf->node;
  i = pProllyCur->aLevel[pProllyCur->iLevel].idx;
  assert( i>=0 && i<(int)pNode->nItems );
  off0 = prollyNodeOffset(pNode->pValOff, i, PROLLY_OFFW(pNode->flags));
  off1 = prollyNodeOffset(pNode->pValOff, i+1, PROLLY_OFFW(pNode->flags));
  *ppData = pNode->pValData + (pNode->nValuePrefix
      ? i*prollyNodePrefixStride(pNode) : off0);
  *pnData = (int)(off1 - off0);
}

static SQLITE_INLINE u64 cursorCurrentTreeKeyPrefixInt(BtCursor *pCur){
  ProllyCursor *pProllyCur = &pCur->pCur;
  ProllyCacheEntry *pLeaf;
  ProllyNode *pNode;
  int i;
  const u8 *p;
  assert( pCur!=0 );
  assert( pProllyCur->eState==PROLLY_CURSOR_VALID );
  pLeaf = pProllyCur->aLevel[pProllyCur->iLevel].pEntry;
  assert( pLeaf!=0 );
  pNode = &pLeaf->node;
  i = pProllyCur->aLevel[pProllyCur->iLevel].idx;
  assert( i>=0 && i<(int)pNode->nItems );
  p = pNode->pKeyData + i*8;
  assert( (pNode->flags & PROLLY_NODE_INTKEY)!=0 );
  return ((u64)p[0]<<56) | ((u64)p[1]<<48) | ((u64)p[2]<<40)
       | ((u64)p[3]<<32) | ((u64)p[4]<<24) | ((u64)p[5]<<16)
       | ((u64)p[6]<<8) | (u64)p[7];
}

static SQLITE_INLINE i64 cursorCurrentTreeIntKey(BtCursor *pCur){
  u64 u = cursorCurrentTreeKeyPrefixInt(pCur);
  return (i64)(u ^ ((u64)1 << 63));
}

u8 prollyComputeKeyInfoFlags(const KeyInfo *pKeyInfo);

static SQLITE_INLINE u8 cursorKeyInfoFlags(BtCursor *pCur){
  struct KeyInfo *pKeyInfo = pCur->pKeyInfo;
  u8 f;
  if( pKeyInfo==0 ) return 0;
  if( pCur->pCachedKeyInfo==pKeyInfo ) return pCur->keyInfoFlags;
  f = pKeyInfo->dlKeyInfoFlags;
  if( f & 0x80 ){
    f &= 0x7f;
  }else{
    f = prollyComputeKeyInfoFlags(pKeyInfo);
    pKeyInfo->dlKeyInfoFlags = (u8)(f | 0x80);
  }
  pCur->keyInfoFlags = f;
  pCur->pCachedKeyInfo = pKeyInfo;
  return f;
}

static SQLITE_INLINE int cursorUnpackedRecordCanUseIntSortKey(
  BtCursor *pCur,
  UnpackedRecord *pRec,
  int nField
){
  KeyInfo *pKeyInfo = pCur->pKeyInfo;
  int i;
  if( !pKeyInfo || !pRec || nField<=0 || pRec->nField<nField ) return 0;
  if( nField > pKeyInfo->nAllField ) return 0;
  if( (cursorKeyInfoFlags(pCur) & CUR_KI_ALL_BINARY_ASC)!=0 ){
    for(i=0; i<nField; i++){
      if( !(pRec->aMem[i].flags & MEM_Int) ) return 0;
    }
    return 1;
  }
  return unpackedRecordCanUseIntSortKey(pCur, pRec, nField);
}

static SQLITE_INLINE int prollyNodeHasZeroValues(const ProllyNode *pNode){
  u8 aux = pNode->auxFlags;
  if( aux & PROLLY_NODE_AUX_ZERO_VALUES ) return 1;
  if( aux & PROLLY_NODE_AUX_NONZERO_VALS ) return 0;
  return pNode->pValOff!=0
      && prollyNodeOffset(pNode->pValOff, pNode->nItems, PROLLY_OFFW(pNode->flags))==0;
}

static SQLITE_INLINE int prollyBytesEqFast(const u8 *pA, const u8 *pB, int n){
  if( n>=8 && n<=16 ){
    u64 a0, b0, a1, b1;
    memcpy(&a0, pA, 8);
    memcpy(&b0, pB, 8);
    memcpy(&a1, pA + n - 8, 8);
    memcpy(&b1, pB + n - 8, 8);
    return ((a0 ^ b0) | (a1 ^ b1)) == 0;
  }
  return n==0 || memcmp(pA, pB, (size_t)n)==0;
}

static SQLITE_INLINE void prollyBtreeNodeKeyInline(
  const ProllyNode *pNode,
  int i,
  const u8 **ppKey,
  int *pnKey
){
  assert( i>=0 && i<(int)pNode->nItems );
  if( pNode->fixedKeyLen ){
    *ppKey = pNode->pKeyData + (size_t)i * (size_t)pNode->fixedKeyLen;
    *pnKey = pNode->fixedKeyLen;
    return;
  }
  {
    u32 off0 = prollyNodeOffset(pNode->pKeyOff, i, PROLLY_OFFW(pNode->flags));
    u32 off1 = prollyNodeOffset(pNode->pKeyOff, i+1, PROLLY_OFFW(pNode->flags));
    *ppKey = pNode->pKeyData + off0;
    *pnKey = (int)(off1 - off0);
  }
}

static SQLITE_INLINE u64 prollyLoadBE64(const u8 *p){
  u64 v;
  memcpy(&v, p, 8);
#if defined(__GNUC__) || defined(__clang__)
# if defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_LITTLE_ENDIAN__
  return __builtin_bswap64(v);
# elif defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_BIG_ENDIAN__
  return v;
# else
  return ((u64)p[0]<<56) | ((u64)p[1]<<48) | ((u64)p[2]<<40) | ((u64)p[3]<<32)
       | ((u64)p[4]<<24) | ((u64)p[5]<<16) | ((u64)p[6]<<8)  | (u64)p[7];
# endif
#else
  return ((u64)p[0]<<56) | ((u64)p[1]<<48) | ((u64)p[2]<<40) | ((u64)p[3]<<32)
       | ((u64)p[4]<<24) | ((u64)p[5]<<16) | ((u64)p[6]<<8)  | (u64)p[7];
#endif
}

static SQLITE_INLINE u32 prollyLoadBE32(const u8 *p){
  u32 v;
  memcpy(&v, p, 4);
#if defined(__GNUC__) || defined(__clang__)
# if defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_LITTLE_ENDIAN__
  return __builtin_bswap32(v);
# elif defined(__BYTE_ORDER__) && __BYTE_ORDER__==__ORDER_BIG_ENDIAN__
  return v;
# else
  return ((u32)p[0]<<24) | ((u32)p[1]<<16) | ((u32)p[2]<<8) | (u32)p[3];
# endif
#else
  return ((u32)p[0]<<24) | ((u32)p[1]<<16) | ((u32)p[2]<<8) | (u32)p[3];
#endif
}

static SQLITE_INLINE void prollyRecordTableSeekMissBlob(
  BtCursor *pCur, struct TableEntry *pTE, const u8 *pKey, int nKey
){
  ProllyMutMap *pMap;
  if( !pCur->isTableRoot || !pTE || nKey<=0 || nKey>64 ) return;
  pMap = (ProllyMutMap*)pTE->pPending;
  if( !pMap || (pCur->mmExactMiss && pCur->mmMissGeneration!=pMap->generation) ) return;
  if( !pCur->mmExactMiss && pMap->nEntries>0 ) return;
  pMap->seekMissKind = 1;
  pMap->nSeekMissKey = (u8)nKey;
  pMap->seekMissGen = pMap->generation;
  pMap->seekMissToken = ++pMap->seekTokenSeq;
  memcpy(pMap->aSeekMissKey, pKey, (size_t)nKey);
}

static SQLITE_INLINE void prollyRecordTableProbeMissBlob(
  BtCursor *pCur, struct TableEntry *pTE, const u8 *pKey, int nKey
){
  ProllyMutMap *pMap;
  if( !pCur->isTableRoot || !pTE || nKey<=0 || nKey>64 ) return;
  pMap = (ProllyMutMap*)pTE->pPending;
  if( !pMap || (pCur->mmExactMiss && pCur->mmMissGeneration!=pMap->generation) ) return;
  if( !pCur->mmExactMiss && pMap->nEntries>0 ) return;
  pMap->probeMissKind = 1;
  pMap->nProbeMissKey = (u8)nKey;
  pMap->probeMissGen = pMap->generation;
  pMap->probeMissToken = ++pMap->seekTokenSeq;
  pMap->probeMissKeyHash = pCur->mmExactMiss ? pCur->mmMissKeyHash : 0;
  pMap->probeMissHashSlot = pCur->mmExactMiss ? pCur->mmMissHashSlot : -1;
  pMap->probeMissHashGen = pCur->mmExactMiss ? pCur->mmMissHashGen : 0;
  memcpy(pMap->aProbeMissKey, pKey, (size_t)nKey);
  if( nKey>=8 ){
    pMap->probeMissPrefix = prollyLoadBE64(pKey);
  }else{
    u64 r = 0;
    int i;
    for(i=0; i<nKey; i++) r |= (u64)pKey[i] << (56 - i*8);
    pMap->probeMissPrefix = r;
  }
}

static SQLITE_INLINE void prollyRecordTableSeekMissInt(
  struct TableEntry *pTE, i64 intKey
){
  ProllyMutMap *pMap = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( !pMap ) return;
  pMap->seekMissKind = 2;
  pMap->seekMissGen = pMap->generation;
  pMap->seekMissToken = ++pMap->seekTokenSeq;
  pMap->seekMissIntKey = intKey;
}

static SQLITE_INLINE void prollyRecordTableProbeMissInt(
  struct TableEntry *pTE, i64 intKey, u32 keyHash, int hashSlot, u32 hashGen
){
  ProllyMutMap *pMap = pTE ? (ProllyMutMap*)pTE->pPending : 0;
  if( !pMap ) return;
  pMap->probeMissKind = 2;
  pMap->probeMissGen = pMap->generation;
  pMap->probeMissToken = ++pMap->seekTokenSeq;
  pMap->probeMissIntKey = intKey;
  pMap->probeMissPrefix = ((u64)intKey) ^ ((u64)1 << 63);
  pMap->probeMissKeyHash = keyHash;
  pMap->probeMissHashSlot = hashSlot;
  pMap->probeMissHashGen = hashGen;
}

static SQLITE_INLINE struct TableEntry *syncParentTableEntry(BtCursor *pCur){
  Catalog *cat = &pCur->pBtree->cat;
  int idx = pCur->syncParentCatIdx;
  if( idx>=0 && idx<cat->n && cat->a[idx].iTable==pCur->syncParentRoot ){
    return &cat->a[idx];
  }
  {
    struct TableEntry *pTE = catFind(cat, pCur->syncParentRoot);
    pCur->syncParentCatIdx = pTE ? (int)(pTE - cat->a) : -1;
    return pTE;
  }
}

static SQLITE_INLINE int syncPkMatchesKey(
  const BtCursor *pCur, const Mem *aMem, int nField,
  const u8 *aKey, const u16 *aOff,
  const u8 *pMissKey, int nMissKey, i64 missIntKey
){
  if( pCur->syncParentIsInt ){
    int m = (int)pCur->aSyncPkColIdx[0];
    return aMem && m<nField && (aMem[m].flags & MEM_Int)!=0
        && aMem[m].u.i==missIntKey;
  }
  if( !aOff || nMissKey<=0 ) return 0;
  {
    int j, pos = 0, nPk = (int)pCur->syncParentPkCol;
    for(j=0; j<nPk; j++){
      int m = (int)pCur->aSyncPkColIdx[j];
      int len;
      if( m>=nField ) return 0;
      len = (int)(aOff[m+1] - aOff[m]);
      if( pos+len>nMissKey || memcmp(pMissKey+pos, aKey+aOff[m], (size_t)len)!=0 ){
        return 0;
      }
      pos += len;
    }
    return pos==nMissKey;
  }
}

static SQLITE_INLINE int prollyTryProbeMissInsertBlob(
  BtCursor *pCur, const u8 *pSortKey, int nSortKey,
  const u8 *pVal, int nVal, int flags,
  ProllyMutMapEntry **ppEntry, int *pbDone
){
  ProllyMutMap *pMap = pCur->pMutMap;
  *pbDone = 0;
  if( !pMap || pMap->probeMissKind!=1 || pMap->probeMissGen!=pMap->generation
   || (int)pMap->nProbeMissKey!=nSortKey
   || memcmp(pMap->aProbeMissKey, pSortKey, (size_t)nSortKey)!=0 ){
    return SQLITE_OK;
  }
  if( flags & BTREE_SAVEPOSITION ) pMap->preferSorted = 0;
  *pbDone = 1;
  return prollyMutMapInsertAbsentGetEntryHint(
      pMap, pSortKey, nSortKey, 0, pVal, nVal,
      pMap->probeMissKeyHash, pMap->probeMissHashSlot, pMap->probeMissHashGen,
      ppEntry);
}

static SQLITE_INLINE int prollyTryProbeMissInsertInt(
  BtCursor *pCur, i64 intKey, const u8 *pVal, int nVal,
  ProllyMutMapEntry **ppEntry, int *pbDone
){
  ProllyMutMap *pMap = pCur->pMutMap;
  *pbDone = 0;
  if( !pMap || pMap->probeMissKind!=2 || pMap->probeMissGen!=pMap->generation
   || pMap->probeMissIntKey!=intKey ){
    return SQLITE_OK;
  }
  *pbDone = 1;
  return prollyMutMapInsertAbsentGetEntryHint(
      pMap, NULL, 0, intKey, pVal, nVal,
      pMap->probeMissKeyHash, pMap->probeMissHashSlot, pMap->probeMissHashGen,
      ppEntry);
}

static SQLITE_INLINE void prollyBindSyncedIndexMap(BtCursor *pCur, ProllyMutMap *pMap){
  struct TableEntry *pTabTE;
  ProllyMutMap *pTabMap;
  if( !pMap || !pCur->syncParentRoot ) return;
  pTabTE = syncParentTableEntry(pCur);
  if( !pTabTE ) return;
  if( pTabTE->flushEpoch==0 ) pTabTE->flushEpoch = 1;
  pTabMap = (ProllyMutMap*)pTabTE->pPending;
  pMap->syncTableRoot = pTabTE->iTable;
  pMap->syncTableEpoch = pTabTE->flushEpoch;
  pMap->syncTabClearEpoch = pTabMap ? pTabMap->clearEpoch : 0;
}

int prollyTrySyncedIndexDelete(
  BtCursor *pCur, struct TableEntry *pTE,
  const Mem *aKeyMem, int nField,
  const u8 *aKey, int nKey, const u16 *aOff,
  int bCanDefer, int *pbDone, int *pRes
);
int prollyTrySyncedIndexInsert(
  BtCursor *pCur, const BtreePayload *pPayload,
  const u8 *pSortKey, int nSortKey, const u16 *aOff, int nOffField,
  const u8 *pVal, int nVal,
  ProllyMutMapEntry **ppEntry, int *pbDone
);

static SQLITE_INLINE int sortKeyFromMemBinaryAscOffs(
  const Mem *aMem, int nField, u8 enc,
  u8 *pOut, int nCap, int *pnOut, u16 *aOff
){
  u8 *d = pOut;
  u8 *pOutEnd = pOut + nCap;
  int i;
  for(i = 0; i < nField; i++){
    const Mem *pM = &aMem[i];
    u16 flags = pM->flags;
    if( aOff ) aOff[i] = (u16)(d - pOut);
    if( flags & MEM_Null ){
      if( pOutEnd - d < 1 ) return SQLITE_NOTFOUND;
      *d++ = SORTKEY_NULL;
      continue;
    }
    if( (flags & (MEM_Real|MEM_IntReal|MEM_Zero))!=0 ){
      return SQLITE_NOTFOUND;
    }
    if( flags & MEM_Int ){
      if( !sortKeyInt64FitsExact(pM->u.i) || pOutEnd - d < 9 ){
        return SQLITE_NOTFOUND;
      }
      sortKeyWriteExactInt64(pM->u.i, d);
      d += 9;
    }else if( flags & (MEM_Str|MEM_Blob) ){
      static const u8 aZeroEsc16[16] = {
        0,1,0,1,0,1,0,1,0,1,0,1,0,1,0,1
      };
      const u8 *s, *sEnd;
      int n = pM->n;
      if( (flags & MEM_Str)!=0 && pM->enc!=enc ) return SQLITE_NOTFOUND;
      if( n < 0 || (n > 0 && pM->z == 0) || pOutEnd - d < n + 3 ){
        return SQLITE_NOTFOUND;
      }
      *d++ = (flags & MEM_Str) ? SORTKEY_TEXT : SORTKEY_BLOB;
      s = (const u8*)pM->z;
      sEnd = s + n;
      if( ((pOutEnd - d - 2) >> 1) >= n ){
        while( s + 8 <= sEnd ){
          u64 w;
          memcpy(&w, s, 8);
          if( w == 0 ){
            memcpy(d, aZeroEsc16, 16);
            s += 8; d += 16;
            continue;
          }
          if( (w - 0x0101010101010101ULL) & ~w & 0x8080808080808080ULL ) break;
          memcpy(d, &w, 8);
          s += 8; d += 8;
        }
        if( s + 4 <= sEnd ){
          u32 w4;
          memcpy(&w4, s, 4);
          if( w4 == 0 ){
            memcpy(d, aZeroEsc16, 8);
            s += 4; d += 8;
          }
        }
        while( s < sEnd ){
          u8 b = *s++;
          *d++ = b;
          if( b == 0x00 ) *d++ = 0x01;
        }
      }else{
        while( s + 8 <= sEnd ){
          u64 w;
          memcpy(&w, s, 8);
          if( w == 0 ){
            if( pOutEnd - d < 18 ) return SQLITE_NOTFOUND;
            memcpy(d, aZeroEsc16, 16);
            s += 8; d += 16;
            continue;
          }
          if( (w - 0x0101010101010101ULL) & ~w & 0x8080808080808080ULL ) break;
          if( pOutEnd - d < 10 ) return SQLITE_NOTFOUND;
          memcpy(d, &w, 8);
          s += 8; d += 8;
        }
        if( s + 4 <= sEnd ){
          u32 w4;
          memcpy(&w4, s, 4);
          if( w4 == 0 ){
            if( pOutEnd - d < 10 ) return SQLITE_NOTFOUND;
            memcpy(d, aZeroEsc16, 8);
            s += 4; d += 8;
          }
        }
        while( s < sEnd ){
          u8 b = *s++;
          if( b == 0x00 ){
            if( pOutEnd - d < 4 ) return SQLITE_NOTFOUND;
            d[0] = 0x00; d[1] = 0x01; d += 2;
          }else{
            if( pOutEnd - d < 3 ) return SQLITE_NOTFOUND;
            *d++ = b;
          }
        }
      }
      d[0] = 0x00; d[1] = 0x00; d += 2;
    }else{
      return SQLITE_NOTFOUND;
    }
  }
  if( aOff ) aOff[nField] = (u16)(d - pOut);
  *pnOut = (int)(d - pOut);
  return SQLITE_OK;
}

static SQLITE_INLINE int sortKeyFromMemBinaryAscLocal(
  const Mem *aMem, int nField, u8 enc,
  u8 *pOut, int nCap, int *pnOut
){
  return sortKeyFromMemBinaryAscOffs(aMem, nField, enc, pOut, nCap, pnOut, 0);
}

static SQLITE_INLINE int prollyBytesCmpFast(const u8 *pA, const u8 *pB, int n){
  while( n>=8 ){
    u64 a = prollyLoadBE64(pA);
    u64 b = prollyLoadBE64(pB);
    if( a!=b ) return a<b ? -1 : 1;
    pA += 8;
    pB += 8;
    n -= 8;
  }
  while( n>0 ){
    if( *pA!=*pB ) return *pA<*pB ? -1 : 1;
    pA++;
    pB++;
    n--;
  }
  return 0;
}

static SQLITE_INLINE int prollyKeyCmpFast(
  const u8 *pA, int nA, const u8 *pB, int nB
){
  int n = nA<nB ? nA : nB;
  int c = prollyBytesCmpFast(pA, pB, n);
  if( c!=0 ) return c;
  return nA<nB ? -1 : (nA>nB ? 1 : 0);
}

static SQLITE_INLINE int prollyCursorSortKeyFieldCachedImpl(
  BtCursor *pCur, int iField, SortKeyField *pField, u32 *aSerial, int bSameRow
){
  const u8 *pKey;
  int nKey;
  const KeyInfo *pKi;
  ProllyStats *pStats;
  int startField = 0, startPos = 0, nextPos = 0, rc;

  if( pCur->pCurOps!=&prollyCursorOps || pCur->curIntKey
   || pCur->eState!=CURSOR_VALID || pCur->deferredMergedSeek
   || (pCur->pCachedPayload && pCur->nCachedPayload>0) ){
    return SQLITE_NOTFOUND;
  }
  if( pCur->mmActive
   && (pCur->mergeSrc==MERGE_SRC_MUT || pCur->mergeSrc==MERGE_SRC_BOTH) ){
    ProllyMutMapEntry *e;
    rc = currentMutMapEntry(pCur, &e);
    if( rc!=SQLITE_OK ) return rc;
    if( e==0 || (e->nVal>0 && e->pVal) ) return SQLITE_NOTFOUND;
    pKey = e->pKey; nKey = e->nKey;
  }else{
    ProllyCursorLevel *pLevel;
    ProllyNode *pNode;
    if( pCur->pCur.eState!=PROLLY_CURSOR_VALID ) return SQLITE_NOTFOUND;
    pLevel = &pCur->pCur.aLevel[pCur->pCur.iLevel];
    pNode = &pLevel->pEntry->node;
    if( !prollyNodeHasZeroValues(pNode) ){
      const u8 *pVal; int nVal;
      cursorCurrentTreeValue(pCur, &pVal, &nVal);
      if( nVal>0 ) return SQLITE_NOTFOUND;
    }
    prollyBtreeNodeKeyInline(pNode, pLevel->idx, &pKey, &nKey);
  }

  pKi = pCur->pKeyInfo;
  pStats = pCur->pBt ? &pCur->pBt->stats : 0;
  if( bSameRow && pCur->pSkCacheKey==pKey && pCur->nSkCacheKey==nKey
   && pCur->pSkCacheKeyInfo==pKi && iField>=pCur->iSkCacheNextCol ){
    startField = pCur->iSkCacheNextCol;
    startPos = pCur->iSkCacheNextOff;
  }
  if( iField==startField && startPos>=0 && startPos<nKey ){
    int desc = (pKi && pKi->aSortFlags && iField<(int)pKi->nAllField)
             ? ((pKi->aSortFlags[iField] & KEYINFO_ORDER_DESC)!=0) : 0;
    nextPos = sortKeyDecodeFastField(pKey, nKey, startPos, desc, pField);
    if( nextPos>0 ){
      if( aSerial ) aSerial[iField] = sortKeyFieldSerialClass(pField);
      pCur->pSkCacheKey = pKey; pCur->nSkCacheKey = nKey;
      pCur->pSkCacheKeyInfo = pKi;
      pCur->iSkCacheNextCol = iField + 1; pCur->iSkCacheNextOff = nextPos;
      return SQLITE_OK;
    }
  }
  rc = sortKeyFieldAtFrom(pKey, nKey, pKi, startField, startPos,
                          iField, pField, aSerial, &nextPos, pStats);
  if( rc==SQLITE_OK && iField>=0 ){
    pCur->pSkCacheKey = pKey; pCur->nSkCacheKey = nKey;
    pCur->pSkCacheKeyInfo = pKi;
    pCur->iSkCacheNextCol = iField + 1; pCur->iSkCacheNextOff = nextPos;
  }
  return rc;
}

#endif /* PROLLY_BTREE_INT_H */
