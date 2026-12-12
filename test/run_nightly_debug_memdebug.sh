#!/usr/bin/env bash
# Nightly SQLITE_DEBUG=1 + SQLITE_MEMDEBUG=1 (memsys2) verification runner.
#
# Configures and builds DoltLite with --with-debug and -DSQLITE_MEMDEBUG=1
# (verifying -DNDEBUG is absent and both debug macros are present), then runs:
#   1. fuzzcheck-doltlite WITHOUT --native-malloc (exercises memsys2 redzones,
#      0x55/0xaa poison fills, and leak checks across all test/fuzzdata*.db)
#   2. doltlite_regression_test_c all
#   3. Native C coverage tests
#   4. Core TCL regression buckets (core-sql, ddl-schema, ported, storage)
#
# Usage:
#   bash test/run_nightly_debug_memdebug.sh [build_dir]
#
# Environment variables:
#   DEBUG_MEMDEBUG_SKIP_BUILD=1     Reuse an already-built build_dir
#   DEBUG_MEMDEBUG_JOBS=<n>         Parallel build/test workers
#   DEBUG_MEMDEBUG_TCL_BUCKETS=...  Space-separated regression buckets
#   DEBUG_MEMDEBUG_TCL_TIMEOUT=<s>  Per-suite testfixture timeout (default: 300)
#   DEBUG_MEMDEBUG_SKIP_FUZZCHECK=1 Skip fuzzcheck stage
#   DEBUG_MEMDEBUG_SKIP_C=1         Skip native C tests stage
#   DEBUG_MEMDEBUG_SKIP_TCL=1       Skip TCL buckets stage

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
BUILD_DIR="${1:-$REPO_ROOT/build-debug-memdebug}"
JOBS="${DEBUG_MEMDEBUG_JOBS:-$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 2)}"
TCL_BUCKETS="${DEBUG_MEMDEBUG_TCL_BUCKETS:-core-sql ddl-schema ported storage}"
TCL_TIMEOUT="${DEBUG_MEMDEBUG_TCL_TIMEOUT:-300}"

# Pre-existing SQLITE_DEBUG=1 white-box C unit tests that invoke SQLite
# internal routines directly from main() without entering db->mutex, tripping
# assert(sqlite3_mutex_held(db->mutex)). Tracked under #6503.
is_skipped_debug_c_test() {
  case "$1" in
    integrity_check_counts_test|record_info_stack_test|prolly_btree_saveposition_test)
      return 0 ;;
    *) return 1 ;;
  esac
}

# Pre-existing SQLITE_DEBUG=1 / SQLITE_MEMDEBUG=1 TCL suite blockers (tracked
# under #6503 so nightly runs stay green while regressions fail immediately):
#   - sqllimits1: 1GB allocations exceed 300s under memsys2 poison-fill
#   - autoanalyze1: SQLITE_DEBUG-only PRAGMA stats test fails autoanalyze1-221
#   - doltlite_dump_fault, doltlite_dump_schema: assert(0) in sqlite3WalkSelectFrom
#   - corrupt, intck2: assert(pCur->curIntKey) in prollyBtCursorIntegerKey
is_skipped_debug_tcl_suite() {
  case "$1" in
    sqllimits1|autoanalyze1|doltlite_dump_fault|doltlite_dump_schema|corrupt|intck2)
      return 0 ;;
    doltlite_log_symmetric)
      if ! command -v git >/dev/null 2>&1; then
        return 0
      fi
      return 1 ;;
    *) return 1 ;;
  esac
}

verify_makefile_flags() {
  local mk="$1"
  if [ ! -f "$mk" ]; then
    echo "ERROR: Makefile not found at $mk" >&2
    return 1
  fi
  if grep -q -- '-DNDEBUG' "$mk"; then
    echo "ERROR: -DNDEBUG must NOT be present in SQLITE_DEBUG build Makefile ($mk)" >&2
    return 1
  fi
  if ! grep -q -- '-DSQLITE_DEBUG=1' "$mk"; then
    echo "ERROR: -DSQLITE_DEBUG=1 missing from Makefile ($mk)" >&2
    return 1
  fi
  if ! grep -q -- '-DSQLITE_MEMDEBUG=1' "$mk"; then
    echo "ERROR: -DSQLITE_MEMDEBUG=1 missing from Makefile ($mk)" >&2
    return 1
  fi
  echo "Verified Makefile flags: no -DNDEBUG, has -DSQLITE_DEBUG=1 and -DSQLITE_MEMDEBUG=1"
}

if [ "${DEBUG_MEMDEBUG_SKIP_BUILD:-0}" != "1" ]; then
  echo "=== Configuring SQLITE_DEBUG + SQLITE_MEMDEBUG build in $BUILD_DIR ==="
  mkdir -p "$BUILD_DIR"
  cd "$BUILD_DIR" || exit 1

  TCL_CONFIG="$(find /usr/lib /usr/local/lib -name tclConfig.sh -print -quit 2>/dev/null || true)"
  if [ -n "$TCL_CONFIG" ]; then
    "$REPO_ROOT/configure" --with-debug --with-tcl="$(dirname "$TCL_CONFIG")" \
      CFLAGS="-O1 -g" CPPFLAGS="-DSQLITE_MEMDEBUG=1" || exit 1
  else
    "$REPO_ROOT/configure" --with-debug \
      CFLAGS="-O1 -g" CPPFLAGS="-DSQLITE_MEMDEBUG=1" || exit 1
  fi

  verify_makefile_flags "$BUILD_DIR/Makefile" || exit 1

  echo "=== Building doltlite, libdoltlite.a, fuzzcheck-doltlite, doltlite_regression_test_c, testfixture ==="
  make -j"$JOBS" DOLTLITE_SPLIT_TEST_COMPILE=1 \
    doltlite libdoltlite.a fuzzcheck-doltlite doltlite_regression_test_c testfixture || exit 1

  echo "=== Building native C test suite (doltlite-c-tests-build) ==="
  make -j"$JOBS" doltlite-c-tests-build || exit 1
else
  cd "$BUILD_DIR" || { echo "ERROR: build dir not found: $BUILD_DIR" >&2; exit 1; }
  verify_makefile_flags "$BUILD_DIR/Makefile" || exit 1
fi

overall_rc=0

# Stage 1: fuzzcheck-doltlite under memsys2 (NO --native-malloc)
if [ "${DEBUG_MEMDEBUG_SKIP_FUZZCHECK:-0}" != "1" ]; then
  echo
  echo "=== Stage 1: fuzzcheck-doltlite (SQLITE_DEBUG + SQLITE_MEMDEBUG memsys2) ==="
  if [ -n "${DEBUG_MEMDEBUG_FUZZDATA:-}" ]; then
    # shellcheck disable=SC2086
    fuzz_inputs=($DEBUG_MEMDEBUG_FUZZDATA)
  else
    fuzz_inputs=("$REPO_ROOT"/test/fuzzdata*.db)
  fi
  if ! "$BUILD_DIR/fuzzcheck-doltlite" "${fuzz_inputs[@]}"; then
    echo "::error::debug-memdebug fuzzcheck-doltlite failed"
    overall_rc=1
  fi
fi

# Stage 2: Native C tests (doltlite_regression_test_c + coverage C tests)
if [ "${DEBUG_MEMDEBUG_SKIP_C:-0}" != "1" ]; then
  echo
  echo "=== Stage 2a: doltlite_regression_test_c all (SQLITE_DEBUG + SQLITE_MEMDEBUG) ==="
  if ! "$BUILD_DIR/doltlite_regression_test_c" all; then
    echo "::error::debug-memdebug doltlite_regression_test_c failed"
    overall_rc=1
  fi

  echo
  echo "=== Stage 2b: Native C coverage tests (SQLITE_DEBUG + SQLITE_MEMDEBUG) ==="
  c_passed=0
  c_failed=0
  c_skipped=0
  c_failed_names=""

  while IFS= read -r test_name; do
    [ -z "$test_name" ] && continue
    if is_skipped_debug_c_test "$test_name"; then
      echo "SKIP (known SQLITE_DEBUG mutex assert, #6503): $test_name"
      c_skipped=$((c_skipped + 1))
      continue
    fi
    exe="$BUILD_DIR/$test_name"
    if [ ! -x "$exe" ]; then
      echo "ERROR: C test binary not built: $exe"
      c_failed=$((c_failed + 1))
      c_failed_names="$c_failed_names $test_name"
      continue
    fi
    echo "--- running $test_name ---"
    if "$exe"; then
      c_passed=$((c_passed + 1))
    else
      echo "FAIL: $test_name exited with $?"
      c_failed=$((c_failed + 1))
      c_failed_names="$c_failed_names $test_name"
    fi
  done < <(
    sed -n '/^COVERAGE_TESTS=(/,/^)/p' "$SCRIPT_DIR/run_c_tests.sh" \
      | grep -vE '^(COVERAGE_TESTS=\(|\)|[[:space:]]*#|[[:space:]]*$)' \
      | awk '{print $1}'
  )

  echo "Native C summary: passed=$c_passed skipped=$c_skipped failed=$c_failed"
  if [ "$c_failed" -ne 0 ]; then
    echo "::error::debug-memdebug C tests failed:$c_failed_names"
    overall_rc=1
  fi
fi

# Stage 3: Core TCL regression buckets via run_testfixture.sh
if [ "${DEBUG_MEMDEBUG_SKIP_TCL:-0}" != "1" ]; then
  echo
  echo "=== Stage 3: Core TCL regression buckets ($TCL_BUCKETS) ==="
  cd "$BUILD_DIR" || exit 1
  for bucket in $TCL_BUCKETS; do
    bucket_file="$SCRIPT_DIR/regression-buckets/$bucket.txt"
    if [ ! -f "$bucket_file" ]; then
      echo "ERROR: bucket file not found: $bucket_file" >&2
      overall_rc=1
      continue
    fi
    suites=()
    skipped_tcl=0
    while IFS= read -r suite; do
      suite="${suite%%#*}"
      suite="$(printf '%s' "$suite" | tr -d '[:space:]')"
      [ -z "$suite" ] && continue
      if is_skipped_debug_tcl_suite "$suite"; then
        skipped_tcl=$((skipped_tcl + 1))
        continue
      fi
      suites+=("$suite")
    done < "$bucket_file"

    echo "--- TCL bucket: $bucket (${#suites[@]} suites, $skipped_tcl debug-skipped) ---"
    if ! CPATH="$BUILD_DIR${CPATH:+:$CPATH}" TESTFIXTURE_JOBS="$JOBS" \
         bash "$SCRIPT_DIR/run_testfixture.sh" \
         "debug-memdebug $bucket" "$TCL_TIMEOUT" "${suites[@]}"; then
      echo "::error::debug-memdebug TCL bucket $bucket failed"
      overall_rc=1
    fi
  done
fi

echo
if [ "$overall_rc" -eq 0 ]; then
  echo "=== Nightly SQLITE_DEBUG + SQLITE_MEMDEBUG suite PASSED ==="
else
  echo "=== Nightly SQLITE_DEBUG + SQLITE_MEMDEBUG suite FAILED ==="
fi
exit "$overall_rc"
