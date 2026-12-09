#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
mkdir -p "$root/build/release-cli"
cd "$root/build/release-cli"

platform=$(uname -s)
binary=doltlite
single_file=1
cflags='-Os -ffunction-sections -fdata-sections'
cli_flags='-Wl,--gc-sections'
case "$platform" in
  Darwin)
    cflags=-Os
    cli_flags='-Wl,-dead_strip'
    ;;
  MINGW*|MSYS*|CYGWIN*)
    binary=doltlite.exe
    single_file=0
    cli_flags='-static -Wl,--gc-sections'
    ;;
esac

"$root/configure"
make -j"$(nproc 2>/dev/null || sysctl -n hw.ncpu)" DOLTLITE_SINGLE_FILE="$single_file" \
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
