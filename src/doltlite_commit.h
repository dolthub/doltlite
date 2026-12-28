
#ifndef DOLTLITE_COMMIT_H
#define DOLTLITE_COMMIT_H

#include "sqliteInt.h"
#include "prolly_hash.h"

#define DOLTLITE_COMMIT_V3 3

/* Every commit record starts with these four bytes, so a chunk is classified
** by its header and never by how its lengths happen to add up. */
#define DOLTLITE_COMMIT_MAGIC0 'D'
#define DOLTLITE_COMMIT_MAGIC1 'C'
#define DOLTLITE_COMMIT_MAGIC2 'M'
#define DOLTLITE_COMMIT_HDR_SIZE 4

/* A commit record ends with extension fields: (tag, u32 length, bytes),
** tags strictly ascending so the encoding is canonical. A reader skips an
** unknown tag only when it has DOLTLITE_COMMIT_EXT_IGNORABLE set. */
#define DOLTLITE_COMMIT_EXT_IGNORABLE 0x80
/* An extension with this bit starts with a count byte and that many chunk
** addresses. A reader that does not know the extension still walks them, so
** nothing it points at is collected or left behind by a push. Neither
** extension below has it: every reader knows where their addresses are. */
#define DOLTLITE_COMMIT_EXT_HAS_ADDRS 0x40
/* Height (8 bytes, little-endian) and the root of the commit's closure. */
#define DOLTLITE_COMMIT_EXT_CLOSURE 0x80
#define DOLTLITE_COMMIT_CLOSURE_SIZE (8 + PROLLY_HASH_SIZE)
/* Detached signature over the record with this field left out. */
#define DOLTLITE_COMMIT_EXT_SIGNATURE 0x81

#define DOLTLITE_MAX_PARENTS 8

typedef struct DoltliteCommit DoltliteCommit;
struct DoltliteCommit {
  /* parentHash is single-parent compat; merges use aParents. */
  ProllyHash parentHash;
  ProllyHash catalogHash;
  i64 timestamp;
  int iMillis;
  char *zName;
  char *zEmail;
  char *zMessage;

  ProllyHash aParents[DOLTLITE_MAX_PARENTS];
  int nParents;
  u8 *aSignature;
  int nSignature;
  /* Extensions this reader does not know, as stored. They sort after the
  ** ones it does, and a signature covers them. */
  u8 *aExtra;
  int nExtra;
  /* See doltlite_closure.h. An empty closure is a commit with no parents. */
  i64 height;
  ProllyHash closure;
  u8 bClosure;
};

int doltliteCommitSerialize(const DoltliteCommit *c, u8 **ppOut, int *pnOut);
/* The bytes a signature covers: the record without its signature field. */
int doltliteCommitSignedPayload(const DoltliteCommit *c, u8 **ppOut, int *pnOut);

int doltliteCommitDeserialize(const u8 *data, int nData, DoltliteCommit *c);

/* Calls x for each address in an extension this reader does not know. */
int doltliteCommitExtraAddrs(const DoltliteCommit *c,
                             int (*x)(void*, const ProllyHash*), void *pArg);

void doltliteCommitClear(DoltliteCommit *c);

static SQLITE_INLINE int doltliteCommitParentCount(const DoltliteCommit *pCommit){
  if( pCommit->nParents>0 ) return pCommit->nParents;
  return prollyHashIsEmpty(&pCommit->parentHash) ? 0 : 1;
}

static SQLITE_INLINE const ProllyHash *doltliteCommitParentHash(
  const DoltliteCommit *pCommit,
  int iParent
){
  if( iParent<0 ) return 0;
  if( pCommit->nParents>0 ){
    return iParent<pCommit->nParents ? &pCommit->aParents[iParent] : 0;
  }
  if( iParent==0 && !prollyHashIsEmpty(&pCommit->parentHash) ){
    return &pCommit->parentHash;
  }
  return 0;
}

void doltliteHashToHex(const ProllyHash *h, char *buf);

int doltliteHexToHash(const char *hex, ProllyHash *h);

#endif
