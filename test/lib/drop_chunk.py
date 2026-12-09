#!/usr/bin/env python3
"""Make one chunk of a DoltLite database unreachable, for corruption tests.

    drop_chunk.py DB working-set     the current branch's working set
    drop_chunk.py DB staged-catalog  the catalog that working set stages

The chunk's bytes stay in the file; the hash that names it, in its WAL record
or index entry, is changed by one bit, so a lookup of the original hash finds
nothing. The references to it are left alone.
"""

import struct
import sys

HASH = 20
MANIFEST = 192
REFS_HASH_OFF = 104
WS_STAGED_OFF = 1 + HASH + HASH


def occurrences(data, needle):
    at = data.find(needle)
    while at >= 0:
        yield at
        at = data.find(needle, at + 1)


def chunk(data, digest):
    """(positions that name the chunk, its bytes)."""
    names, body = [], None
    for at in occurrences(data, digest):
        if at > 0 and data[at - 1] == 0x01:
            size = struct.unpack_from("<I", data, at + HASH)[0]
            if at + HASH + 4 + size <= len(data):
                names.append(at)
                body = data[at + HASH + 4:at + HASH + 4 + size]
                continue
        offset, size = struct.unpack_from("<QI", data, at + HASH)
        if 0 < offset and offset + 4 + size <= len(data) \
                and struct.unpack_from("<I", data, offset)[0] == size:
            names.append(at)
            body = data[offset + 4:offset + 4 + size]
    if body is None:
        raise SystemExit(f"chunk {digest.hex()} not found")
    return names, body


def first_working_set(data, refs):
    """The working set of the first branch in the refs map's root leaf.

    A branch's value is 3 (two addresses follow), its commit, its working
    set, its position and a pad flag. The first such value whose working set
    is a chunk in the file is the one.
    """
    at = refs.find(b"\x03")
    while at >= 0:
        tail = refs[at + 1 + 2 * HASH:at + 1 + 2 * HASH + 5]
        if tail[:4] == b"\x00\x00\x00\x00" and tail[4:5] in (b"\x00", b"\x01"):
            digest = bytes(refs[at + 1 + HASH:at + 1 + 2 * HASH])
            try:
                chunk(data, digest)
                return digest
            except SystemExit:
                pass
        at = refs.find(b"\x03", at + 1)
    raise SystemExit("no branch working set in the refs map")


def main():
    path, which = sys.argv[1], sys.argv[2]
    data = bytearray(open(path, "rb").read())
    root = data.rfind(b"\x02" + data[:8])
    manifest = data[root + 1:root + 1 + MANIFEST] if root >= 0 else data[:MANIFEST]
    _, refs = chunk(data, bytes(manifest[REFS_HASH_OFF:REFS_HASH_OFF + HASH]))
    working_set = first_working_set(data, refs)
    names, body = chunk(data, working_set)
    if which == "staged-catalog":
        names, _ = chunk(data, bytes(body[WS_STAGED_OFF:WS_STAGED_OFF + HASH]))
    elif which != "working-set":
        raise SystemExit(__doc__)
    # The last byte, so a sorted index keeps its order.
    for at in names:
        data[at + HASH - 1] ^= 0x01
    open(path, "wb").write(data)


if __name__ == "__main__":
    main()
