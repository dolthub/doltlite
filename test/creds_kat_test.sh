#!/bin/bash
set -u
set -o pipefail

HERE=$(cd "$(dirname "$0")/.." && pwd)
CC="${CC:-cc}"
read -r -a cflags <<< "${CFLAGS:--O2}"
DOLTLITE_EXTRA_LIBS=""
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) DOLTLITE_EXTRA_LIBS="-lws2_32 -lbcrypt -lcrypt32";; esac
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

BIN="${DOLTLITE_CREDS_KAT_BIN:-$TMP/creds_kat}"

echo "=== doltlite creds KAT ==="
if [ -z "${DOLTLITE_CREDS_KAT_BIN:-}" ]; then
  "$CC" "${cflags[@]}" -Wall \
    -I "$HERE/src" -I "$HERE/ext/ed25519" \
    "$HERE/test/doltlite_creds_kat.c" \
    "$HERE/test/sqlite3_alloc_stub.c" \
    "$HERE/src/doltlite_creds.c" \
    "$HERE/ext/ed25519/fe.c" \
    "$HERE/ext/ed25519/ge.c" \
    "$HERE/ext/ed25519/sc.c" \
    "$HERE/ext/ed25519/sha512.c" \
    "$HERE/ext/ed25519/keypair.c" \
    "$HERE/ext/ed25519/sign.c" \
    "$HERE/ext/ed25519/verify.c" \
    "$HERE/ext/ed25519/add_scalar.c" \
    $DOLTLITE_EXTRA_LIBS \
    -o "$BIN" 2>"$TMP/build.err" || {
    echo "  build failed:"
    cat "$TMP/build.err"
    exit 1
  }
fi
if [ ! -x "$BIN" ]; then
  echo "credential KAT binary not found at $BIN"
  exit 1
fi

DOLTLITE_CREDS_DIR="$TMP/creds" "$BIN" "$TMP/creds"
