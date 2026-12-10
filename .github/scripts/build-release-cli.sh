#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
mkdir -p "$root/build/release-cli"
cd "$root/build/release-cli"

platform=$(uname -s)
binary=doltlite
cflags='-Os -ffunction-sections -fdata-sections'
cli_flags='-Wl,--gc-sections'
case "$platform-$(uname -m)" in
  Linux-x86_64|Linux-aarch64|Linux-arm64)
    cflags='-Oz -flto=auto'
    ;;
  Darwin-*)
    cflags=-Os
    cli_flags='-Wl,-dead_strip'
    ;;
  MINGW*|MSYS*|CYGWIN*)
    binary=doltlite.exe
    cflags='-Oz -flto=auto'
    cli_flags='-static -Wl,--gc-sections'
    ;;
esac

"$root/configure"
make -j"$(nproc 2>/dev/null || sysctl -n hw.ncpu)" DOLTLITE_SINGLE_FILE=1 \
  OPTS=-DSQLITE_ENABLE_COLUMN_METADATA CFLAGS="$cflags" \
  DOLTLITE_CLI_FLAGS="$cli_flags" "$binary"

strip "$binary"
if [ "$platform" = Darwin ]; then
  codesign -s - --force "$binary"
fi
bash "$root/.github/scripts/check-release-cli-size.sh" "$binary"

engine=$(./"$binary" :memory: 'SELECT doltlite_engine();' | tr -d '\r')
if [ "$engine" != prolly ]; then
  printf 'Expected the release CLI to use the prolly engine, got %s\n' "$engine" >&2
  exit 1
fi
