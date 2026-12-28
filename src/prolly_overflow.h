#ifndef SQLITE_PROLLY_OVERFLOW_H
#define SQLITE_PROLLY_OVERFLOW_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "chunk_store.h"

/* A leaf value longer than the threshold is stored as a reference:
**
**   0x00 | kind | varint total | varint local | local bytes
**        | 20-byte tail address
**
** (the address is all zeros when local equals total and there is no tail)
**
** The kind says how the rest is laid out. This is the one kind there is; a
** reader refuses any other, which leaves room for other ways to store a
** long value.
**
** The first `local` bytes of the value stay in the leaf and the rest is a
** tree of fixed-size chunks. A record's first byte is its header size, so
** 0x00 does not start one; the b-tree interface still accepts such a value,
** and it is stored as a reference whatever its length. A stored value that
** starts with 0x00 is therefore always a reference, and the reference is a
** pure function of the value it replaces. */
#ifndef PROLLY_OVERFLOW_THRESHOLD
# define PROLLY_OVERFLOW_THRESHOLD 2048
#endif
#ifndef PROLLY_OVERFLOW_LOCAL
# define PROLLY_OVERFLOW_LOCAL 512
#endif
/* A reference must itself be under the threshold, so no stored value needs
** a second pass. */
#if PROLLY_OVERFLOW_LOCAL+49 > PROLLY_OVERFLOW_THRESHOLD
# error "PROLLY_OVERFLOW_LOCAL is too large for PROLLY_OVERFLOW_THRESHOLD"
#endif
#define PROLLY_OVERFLOW_KIND_TAIL 0x01
#define PROLLY_OVERFLOW_CHUNK   16384
#define PROLLY_OVERFLOW_FANOUT  512
#define PROLLY_OVERFLOW_HDR     4
#define PROLLY_OVERFLOW_MAX_HEIGHT 3
#define PROLLY_OVERFLOW_PAD     8
#define PROLLY_OVERFLOW_CACHE_SLOTS 512

typedef struct ProllyOverflowRef ProllyOverflowRef;
struct ProllyOverflowRef {
  i64 nTotal;
  int nLocal;
  const u8 *pLocal;
  ProllyHash tail;
};

static SQLITE_INLINE int prollyValueIsOverflow(const u8 *pVal, int nVal){
  return nVal>0 && pVal[0]==0;
}

int prollyOverflowParse(const u8 *pVal, int nVal, ProllyOverflowRef *pRef);

static SQLITE_INLINE int prollyOverflowNeeded(
  const u8 *pVal, int nVal, i64 nZeroTail
){
  return (i64)nVal+nZeroTail>PROLLY_OVERFLOW_THRESHOLD
      || (nVal>0 ? pVal[0]==0 : nZeroTail>0);
}

/* *ppOut stays NULL when the value is stored as it is. bRecord says the
** value is a record, whose local part ends on a field boundary; any other
** value keeps a fixed number of bytes in the leaf. */
int prollyOverflowEncode(ChunkStore *cs, const u8 *pVal, int nVal,
                         i64 nZeroTail, int bRecord, u8 **ppOut, int *pnOut);

int prollyOverflowRead(ChunkStore *cs, const ProllyOverflowRef *pRef,
                       i64 offset, i64 amt, u8 *pBuf);

/* The value a leaf entry stands for. *ppFree is NULL when *ppOut is pVal
** itself; otherwise it is the allocation holding *ppOut, which is followed
** by PROLLY_OVERFLOW_PAD zero bytes. */
int prollyOverflowResolve(ChunkStore *cs, const u8 *pVal, int nVal,
                          const u8 **ppOut, int *pnOut, u8 **ppFree);

void prollyOverflowCacheFree(ChunkStore *cs);
i64 prollyOverflowCacheBytes(ChunkStore *cs);

int prollyOverflowIsDataChunk(const u8 *pData, int nData);
int prollyOverflowIsIndexChunk(const u8 *pData, int nData);

#endif
