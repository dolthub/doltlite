#ifndef SQLITE_PROLLY_ADDRMAP_H
#define SQLITE_PROLLY_ADDRMAP_H

#include "sqliteInt.h"
#include "prolly_hash.h"
#include "prolly_node.h"
#include "prolly_cursor.h"
#include "prolly_mutmap.h"
#include "chunk_store.h"
#include "prolly_cache.h"

/* A map from byte-string keys to values that name the chunks they refer to.
** Version-control metadata is stored in these: a reader that knows nothing
** about what a map holds can still follow every chunk it keeps alive.
**
** A value is
**
**   1 + nAddr | nAddr 20-byte addresses | payload
**
** The count byte is never zero, so the value is never mistaken for an
** out-of-band reference, and the addresses fit in the part of a long value
** that stays in the leaf. */
#define PROLLY_ADDRMAP_FLAGS (PROLLY_NODE_BLOBKEY | PROLLY_NODE_ADDRS)
#define PROLLY_ADDRMAP_MAX_ADDRS 16

int prollyAddrMapEncode(
  const ProllyHash *aAddr, int nAddr,
  const u8 *pPayload, int nPayload,
  u8 **ppOut, int *pnOut
);

/* pVal is a whole value, or the leaf-resident part of a long one. The
** payload returned is what follows the addresses within pVal. */
int prollyAddrMapDecode(
  const u8 *pVal, int nVal,
  const u8 **ppAddr, int *pnAddr,
  const u8 **ppPayload, int *pnPayload
);

/* pEdits holds blob-keyed inserts and deletes of encoded values. */
int prollyAddrMapApply(
  ChunkStore *cs, ProllyCache *pCache, const ProllyHash *pRoot,
  ProllyMutMap *pEdits, ProllyHash *pNewRoot
);

/* The addresses a leaf entry of an address map holds, long values included. */
int prollyAddrMapLeafAddrs(
  const u8 *pVal, int nVal,
  const u8 **ppAddr, int *pnAddr
);

#endif
