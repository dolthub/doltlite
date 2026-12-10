#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd -P)"
BUILD_DIR="${1:-build-coverage}"
PROFILE_DIR="${2:-coverage-profiles}"
REPORT_DIR="${3:-coverage-report}"

case "$BUILD_DIR" in
  /*) ;;
  *) BUILD_DIR="$REPO_ROOT/$BUILD_DIR" ;;
esac
case "$PROFILE_DIR" in
  /*) ;;
  *) PROFILE_DIR="$REPO_ROOT/$PROFILE_DIR" ;;
esac
case "$REPORT_DIR" in
  /*) ;;
  *) REPORT_DIR="$REPO_ROOT/$REPORT_DIR" ;;
esac

if [ ! -d "$BUILD_DIR" ]; then
  echo "ERROR: coverage build directory not found: $BUILD_DIR"
  exit 1
fi
if [ ! -d "$PROFILE_DIR" ]; then
  echo "ERROR: profile directory not found: $PROFILE_DIR"
  exit 1
fi
for tool in llvm-cov llvm-profdata python3 genhtml; do
  if ! command -v "$tool" >/dev/null 2>&1; then
    echo "ERROR: $tool is required"
    exit 1
  fi
done

BUILD_DIR="$(cd "$BUILD_DIR" && pwd -P)"
LINE_MAP="$BUILD_DIR/sqlite3.c.lines"
if [ ! -s "$LINE_MAP" ]; then
  echo "ERROR: testfixture source line map not found: $LINE_MAP"
  exit 1
fi

mkdir -p "$REPORT_DIR"
scratch="$(mktemp -d)"
trap 'rm -rf "$scratch"' EXIT
PROFILE_LIST="$REPORT_DIR/profiles.txt"
PROFILE_DATA="$REPORT_DIR/coverage.profdata"

find "$PROFILE_DIR" -type f \( -name '*.profraw' -o -name '*.profdata' \) \
  | LC_ALL=C sort > "$PROFILE_LIST"
if [ ! -s "$PROFILE_LIST" ]; then
  echo "ERROR: no LLVM profraw/profdata files found under $PROFILE_DIR"
  exit 1
fi

llvm-profdata merge -sparse -f "$PROFILE_LIST" -o "$PROFILE_DATA"
llvm-cov export "$BUILD_DIR/doltlite" -object "$BUILD_DIR/doltlite-remotesrv" \
  -instr-profile="$PROFILE_DATA" -format=lcov > "$scratch/native.lcov"
llvm-cov export "$BUILD_DIR/testfixture" \
  -instr-profile="$PROFILE_DATA" -format=lcov > "$scratch/fixture.lcov"
llvm-cov export "$BUILD_DIR/doltlite" -object "$BUILD_DIR/doltlite-remotesrv" \
  -instr-profile="$PROFILE_DATA" -skip-expansions > "$scratch/native.json"
llvm-cov export "$BUILD_DIR/testfixture" \
  -instr-profile="$PROFILE_DATA" -skip-expansions > "$scratch/fixture.json"

status=0
python3 "$SCRIPT_DIR/source_coverage.py" report "$REPO_ROOT" "$REPORT_DIR" \
  "$scratch/native.lcov" "$scratch/fixture.lcov" "$BUILD_DIR/sqlite3.c" "$LINE_MAP" \
  "$scratch/native.json" "$scratch/fixture.json" \
  "$(wc -l < "$PROFILE_LIST" | tr -d ' ')" || status=$?
if [ "$status" -gt 1 ]; then
  exit "$status"
fi

cat "$REPORT_DIR/summary.md"
rm -rf "$REPORT_DIR/html"
genhtml --quiet --branch-coverage --prefix "$REPO_ROOT" \
  --output-directory "$REPORT_DIR/html" "$REPORT_DIR/coverage.lcov"
exit "$status"
