#!/usr/bin/env python3
"""Seal a DoltLite manifest: write the hash a reader checks into the header.

    manifest_seal.py FILE [OFFSET]

The seal is the first 20 bytes of BLAKE3 over the 192-byte manifest, with
its seal field zeroed, followed by the manifest's file offset as 8
little-endian bytes. OFFSET is where the manifest sits; the default is 0,
the header. This is BLAKE3 for a single chunk, which is all 200 bytes need.
"""

import struct
import sys

MANIFEST = 192
SEAL_OFF = 124
SEAL_SIZE = 20
IV = (0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A,
      0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19)
PERM = (2, 6, 3, 10, 7, 0, 4, 13, 1, 11, 12, 5, 9, 14, 15, 8)
MASK = 0xFFFFFFFF


def rotr(x, n):
    return ((x >> n) | (x << (32 - n))) & MASK


def g(v, a, b, c, d, mx, my):
    v[a] = (v[a] + v[b] + mx) & MASK
    v[d] = rotr(v[d] ^ v[a], 16)
    v[c] = (v[c] + v[d]) & MASK
    v[b] = rotr(v[b] ^ v[c], 12)
    v[a] = (v[a] + v[b] + my) & MASK
    v[d] = rotr(v[d] ^ v[a], 8)
    v[c] = (v[c] + v[d]) & MASK
    v[b] = rotr(v[b] ^ v[c], 7)


def compress(cv, block, block_len, flags):
    m = list(struct.unpack("<16I", block))
    v = list(cv) + list(IV[:4]) + [0, 0, block_len, flags]
    for r in range(7):
        g(v, 0, 4, 8, 12, m[0], m[1])
        g(v, 1, 5, 9, 13, m[2], m[3])
        g(v, 2, 6, 10, 14, m[4], m[5])
        g(v, 3, 7, 11, 15, m[6], m[7])
        g(v, 0, 5, 10, 15, m[8], m[9])
        g(v, 1, 6, 11, 12, m[10], m[11])
        g(v, 2, 7, 8, 13, m[12], m[13])
        g(v, 3, 4, 9, 14, m[14], m[15])
        m = [m[i] for i in PERM]
    return [v[i] ^ v[i + 8] for i in range(8)]


def blake3_one_chunk(data):
    assert 0 < len(data) <= 1024
    cv = IV
    blocks = [data[i:i + 64] for i in range(0, len(data), 64)]
    for i, block in enumerate(blocks):
        flags = (1 if i == 0 else 0) | (2 | 8 if i == len(blocks) - 1 else 0)
        cv = compress(cv, block.ljust(64, b"\0"), len(block), flags)
    return struct.pack("<8I", *cv)


def main():
    path = sys.argv[1]
    offset = int(sys.argv[2]) if len(sys.argv) > 2 else 0
    with open(path, "r+b") as f:
        f.seek(offset)
        manifest = bytearray(f.read(MANIFEST))
        manifest[SEAL_OFF:SEAL_OFF + SEAL_SIZE] = bytes(SEAL_SIZE)
        seal = blake3_one_chunk(bytes(manifest) + struct.pack("<q", offset))
        f.seek(offset + SEAL_OFF)
        f.write(seal[:SEAL_SIZE])


if __name__ == "__main__":
    main()
