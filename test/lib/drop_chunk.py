#!/usr/bin/env python3
"""Make one chunk of a DoltLite database unreachable, for corruption tests.

    drop_chunk.py DB working-set     the current branch's working set
    drop_chunk.py DB staged-catalog  the catalog that working set stages

A chunk in the WAL is named by its record: that hash is changed by one bit.
A chunk in a compacted file is named by a hashed index page, which cannot be
edited, so one bit of the chunk itself is changed and the directory of the
index is damaged: the store then indexes its chunks by reading them, and files
this one under the hash of what it now holds. Either way a lookup of the
original hash finds nothing, and the references to it are left alone.
"""

import struct
import sys

HASH = 20
MANIFEST = 192
REFS_HASH_OFF = 104
WS_STAGED_OFF = 4 + HASH + HASH


def occurrences(data, needle):
    at = data.find(needle)
    while at >= 0:
        yield at
        at = data.find(needle, at + 1)


def chunk(data, digest):
    """(WAL records that name the chunk, where an index places it, its bytes)."""
    names, indexed, body = [], None, None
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
            indexed = offset + 4
            body = data[offset + 4:offset + 4 + size]
    if body is None:
        raise SystemExit(f"chunk {digest.hex()} not found")
    return names, indexed, body


def first_working_set(data, refs):
    """The working set of the first branch in the refs map's root leaf.

    A branch's value is 3 (two addresses follow), its commit and its working
    set. The first such value whose working set is a chunk in the file is
    the one.
    """
    at = refs.find(b"\x03")
    while at >= 0:
        digest = bytes(refs[at + 1 + HASH:at + 1 + 2 * HASH])
        if len(digest) == HASH and any(digest):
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
    _, _, refs = chunk(data, bytes(manifest[REFS_HASH_OFF:REFS_HASH_OFF + HASH]))
    working_set = first_working_set(data, refs)
    names, indexed, body = chunk(data, working_set)
    if which == "staged-catalog":
        names, indexed, _ = chunk(
            data, bytes(body[WS_STAGED_OFF:WS_STAGED_OFF + HASH]))
    elif which != "working-set":
        raise SystemExit(__doc__)
    for at in names:
        data[at + HASH - 1] ^= 0x01
    if indexed is not None and not names:
        if root < 0:
            raise SystemExit("indexed chunk but no root record")
        data[indexed] ^= 0x01
        data[root - 10] ^= 0xFF
    open(path, "wb").write(data)


if __name__ == "__main__":
    main()
