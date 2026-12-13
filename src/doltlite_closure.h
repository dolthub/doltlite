#ifndef DOLTLITE_CLOSURE_H
#define DOLTLITE_CLOSURE_H

#include "doltlite_commit.h"
#include "chunk_store.h"
#include "prolly_cache.h"

/* A commit's closure is a prolly tree with a key for every ancestor:
**
**   height (8 bytes, big-endian) | commit hash
**
** where a commit's height is one more than its tallest parent's, so a
** descendant always sorts after its ancestors. "Is X an ancestor" is one
** lookup, and a merge base is found by walking two closures from their tall
** ends, which touches the commits since the histories split and not the
** history they share. */

/* Fills in c's height and closure from its parents. A parent that has no
** closure leaves c without one. */
int doltliteClosureBuild(ChunkStore *cs, ProllyCache *pCache,
                         DoltliteCommit *c);

/* SQLITE_CORRUPT unless the commit's height and closure are what its parents
** give it. Nothing is written, so this serves for a commit that came from
** elsewhere. */
int doltliteClosureVerifyChunk(ChunkStore *cs, const u8 *pData, int nData);

#define DOLTLITE_CLOSURE_UNKNOWN 0
#define DOLTLITE_CLOSURE_NO      1
#define DOLTLITE_CLOSURE_YES     2

/* *peAnswer is UNKNOWN when either commit has no closure. */
int doltliteClosureReachable(sqlite3 *db, const ProllyHash *pHead,
                             const ProllyHash *pTarget, int *peAnswer);

/* YES gives the one best common ancestor, NO says there is none, and
** UNKNOWN that a closure is missing or the histories cross, so there is
** more than one. */
int doltliteClosureAncestor(sqlite3 *db, const ProllyHash *pLeft,
                            const ProllyHash *pRight, ProllyHash *pAncestor,
                            int *peAnswer);

#endif
