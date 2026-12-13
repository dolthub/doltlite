#!/usr/bin/env bash
# Nightly Valgrind Memcheck verification suite for DoltLite (issue #6503).
#
# Catches uninitialized memory reads (UMRs), overlapping memcpy UB, invalid
# reads/writes, and definite/indirect memory leaks that ASan/UBSan cannot
# detect (per sqlite.org/testing.html §8.2). Runs with ZERO suppressions for
# DoltLite and SQLite code.
#
# Stages:
#   0. Build (unless --skip-build):
#      Out-of-tree configure with:
#        CFLAGS="-O1 -g -fno-omit-frame-pointer"
#        CPPFLAGS="-DSQLITE_DEFAULT_LOOKASIDE=0,0"
#      (disabling lookaside routes all small SQLite/DoltLite allocations
#      through malloc/free for full Memcheck visibility).
#   1. fuzzcheck-doltlite --native-malloc:
#      Bounded slice (--slice M N, default 0 8) across all test/fuzzdata*.db.
#   2. Core native C unit tests & doltlite_regression_test_c suites:
#      Curated Prolly tree, B-tree, sortkey, chunk store, diff/merge,
#      serialization, VC/branch/transaction, statement cache, remote/HTTP,
#      and regression suites (including json_diff_and_merge).
#   3. testfixture (permutations.test valgrind):
#      Curated core SQL, FTS5, JSON, and DoltLite JSON/merge/diff/GC/VACUUM
#      TCL suites, checking assertions against known_testfixture_divergences.txt
#      while failing hard on ANY Valgrind error.
#
# Usage:
#   bash test/run_valgrind_memcheck.sh [options] [build_dir]
#
# Options:
#   -h, --help                 Show this help message and exit
#   --build-dir <dir>          Out-of-tree build directory (default: ./build-valgrind)
#   --skip-build               Reuse existing binaries in build_dir
#   --jobs <N>                 Parallel workers (default: min(nproc, 4))
#   --slice <M> <N>            fuzzcheck-doltlite --slice M N (default: 0 8)
#   --timeout <secs>           Per-target wall-clock timeout (default: 360)
#   --log-dir <dir>            Preserve Valgrind/test logs in <dir>
#   --suppressions <file>      Optional Valgrind suppressions file (default: none)
#   --skip-fuzzcheck           Skip Stage 1 (fuzzcheck-doltlite)
#   --skip-c                   Skip Stage 2a (native C unit tests)
#   --skip-regression          Skip Stage 2b (doltlite_regression_test_c cases)
#   --skip-tcl                 Skip Stage 3 (testfixture valgrind suites)
#   --c-tests "<list>"         Override Stage 2a space-separated C test list
#   --regression-cases "<list>" Override Stage 2b space-separated case list
#   --tcl-suites "<list>"      Override Stage 3 space-separated TCL suite list
#
# Environment variables (overridden by CLI options):
#   VALGRIND_SKIP_BUILD=1
#   VALGRIND_JOBS=<N>
#   VALGRIND_FUZZ_SLICE_INDEX=<M>
#   VALGRIND_FUZZ_SLICE_COUNT=<N>
#   VALGRIND_TIMEOUT=<secs>
#   VALGRIND_LOG_DIR=<dir>
#   VALGRIND_SUPPRESSIONS=<file>
#   VALGRIND_SKIP_FUZZCHECK=1
#   VALGRIND_SKIP_C=1
#   VALGRIND_SKIP_REGRESSION=1
#   VALGRIND_SKIP_TCL=1
#   VALGRIND_C_TESTS="..."
#   VALGRIND_REGRESSION_CASES="..."
#   VALGRIND_TCL_SUITES="..."

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

detect_default_jobs() {
  local n
  n="$(nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 2)"
  if [ "$n" -gt 4 ]; then
    n=4
  fi
  echo "$n"
}

usage() {
  sed -n '2,65p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

BUILD_DIR=""
SKIP_BUILD="${VALGRIND_SKIP_BUILD:-0}"
JOBS="${VALGRIND_JOBS:-$(detect_default_jobs)}"
SLICE_INDEX="${VALGRIND_FUZZ_SLICE_INDEX:-0}"
SLICE_COUNT="${VALGRIND_FUZZ_SLICE_COUNT:-8}"
PER_TARGET_TIMEOUT="${VALGRIND_TIMEOUT:-360}"
LOG_DIR="${VALGRIND_LOG_DIR:-}"
SUPPRESSIONS="${VALGRIND_SUPPRESSIONS:-}"
SKIP_FUZZCHECK="${VALGRIND_SKIP_FUZZCHECK:-0}"
SKIP_C="${VALGRIND_SKIP_C:-0}"
SKIP_REGRESSION="${VALGRIND_SKIP_REGRESSION:-0}"
SKIP_TCL="${VALGRIND_SKIP_TCL:-0}"
C_TESTS_OVERRIDE="${VALGRIND_C_TESTS:-}"
REG_CASES_OVERRIDE="${VALGRIND_REGRESSION_CASES:-}"
TCL_SUITES_OVERRIDE="${VALGRIND_TCL_SUITES:-}"

DIVERGENCE_FILE="${DIVERGENCE_FILE:-$SCRIPT_DIR/known_testfixture_divergences.txt}"
TEST_VARIANT="${TESTFIXTURE_VARIANT:-default}"
HOST_OS="$(uname -s 2>/dev/null | tr '[:upper:]' '[:lower:]')"
case "$HOST_OS" in
  linux*) HOST_OS=linux ;;
  darwin*) HOST_OS=darwin ;;
  msys*|mingw*|cygwin*) HOST_OS=windows ;;
esac

while [ $# -gt 0 ]; do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --build-dir)
      [ $# -ge 2 ] || { echo "ERROR: --build-dir requires a value" >&2; exit 2; }
      BUILD_DIR="$2"; shift 2
      ;;
    --build-dir=*)
      BUILD_DIR="${1#*=}"; shift
      ;;
    --skip-build)
      SKIP_BUILD=1; shift
      ;;
    --jobs)
      [ $# -ge 2 ] || { echo "ERROR: --jobs requires a value" >&2; exit 2; }
      JOBS="$2"; shift 2
      ;;
    --jobs=*)
      JOBS="${1#*=}"; shift
      ;;
    --slice)
      [ $# -ge 3 ] || { echo "ERROR: --slice requires two integers <M> <N>" >&2; exit 2; }
      SLICE_INDEX="$2"; SLICE_COUNT="$3"; shift 3
      ;;
    --timeout)
      [ $# -ge 2 ] || { echo "ERROR: --timeout requires a value" >&2; exit 2; }
      PER_TARGET_TIMEOUT="$2"; shift 2
      ;;
    --timeout=*)
      PER_TARGET_TIMEOUT="${1#*=}"; shift
      ;;
    --log-dir)
      [ $# -ge 2 ] || { echo "ERROR: --log-dir requires a value" >&2; exit 2; }
      LOG_DIR="$2"; shift 2
      ;;
    --log-dir=*)
      LOG_DIR="${1#*=}"; shift
      ;;
    --suppressions)
      [ $# -ge 2 ] || { echo "ERROR: --suppressions requires a file path" >&2; exit 2; }
      SUPPRESSIONS="$2"; shift 2
      ;;
    --suppressions=*)
      SUPPRESSIONS="${1#*=}"; shift
      ;;
    --skip-fuzzcheck)
      SKIP_FUZZCHECK=1; shift
      ;;
    --skip-c)
      SKIP_C=1; shift
      ;;
    --skip-regression)
      SKIP_REGRESSION=1; shift
      ;;
    --skip-tcl)
      SKIP_TCL=1; shift
      ;;
    --c-tests)
      [ $# -ge 2 ] || { echo "ERROR: --c-tests requires a value" >&2; exit 2; }
      C_TESTS_OVERRIDE="$2"; shift 2
      ;;
    --c-tests=*)
      C_TESTS_OVERRIDE="${1#*=}"; shift
      ;;
    --regression-cases)
      [ $# -ge 2 ] || { echo "ERROR: --regression-cases requires a value" >&2; exit 2; }
      REG_CASES_OVERRIDE="$2"; shift 2
      ;;
    --regression-cases=*)
      REG_CASES_OVERRIDE="${1#*=}"; shift
      ;;
    --tcl-suites)
      [ $# -ge 2 ] || { echo "ERROR: --tcl-suites requires a value" >&2; exit 2; }
      TCL_SUITES_OVERRIDE="$2"; shift 2
      ;;
    --tcl-suites=*)
      TCL_SUITES_OVERRIDE="${1#*=}"; shift
      ;;
    -*)
      echo "ERROR: unknown option: $1" >&2
      echo "Run '$0 --help' for usage." >&2
      exit 2
      ;;
    *)
      if [ -z "$BUILD_DIR" ]; then
        BUILD_DIR="$1"; shift
      else
        echo "ERROR: unexpected positional argument: $1" >&2
        exit 2
      fi
      ;;
  esac
done

[ -n "$BUILD_DIR" ] || BUILD_DIR="$REPO_ROOT/build-valgrind"

# Validate numeric parameters
case "$JOBS" in
  ''|0|*[!0-9]*) echo "ERROR: invalid --jobs value: $JOBS" >&2; exit 2 ;;
esac
case "$SLICE_INDEX" in
  ''|*[!0-9]*) echo "ERROR: invalid slice index: $SLICE_INDEX" >&2; exit 2 ;;
esac
case "$SLICE_COUNT" in
  ''|0|*[!0-9]*) echo "ERROR: invalid slice count: $SLICE_COUNT" >&2; exit 2 ;;
esac
if [ "$SLICE_INDEX" -ge "$SLICE_COUNT" ]; then
  echo "ERROR: slice index ($SLICE_INDEX) must be < slice count ($SLICE_COUNT)" >&2
  exit 2
fi
case "$PER_TARGET_TIMEOUT" in
  ''|0|*[!0-9]*) echo "ERROR: invalid --timeout value: $PER_TARGET_TIMEOUT" >&2; exit 2 ;;
esac

if ! command -v valgrind >/dev/null 2>&1; then
  echo "ERROR: valgrind not found in PATH" >&2
  exit 1
fi
if [ -n "$SUPPRESSIONS" ] && [ ! -f "$SUPPRESSIONS" ]; then
  echo "ERROR: suppressions file not found: $SUPPRESSIONS" >&2
  exit 2
fi

TIMEOUT_BIN=""
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_BIN="timeout"
elif command -v gtimeout >/dev/null 2>&1; then
  TIMEOUT_BIN="gtimeout"
fi

run_with_timeout() {
  local secs="$1"; shift
  if [ -n "$TIMEOUT_BIN" ]; then
    "$TIMEOUT_BIN" "$secs" "$@"
  else
    "$@"
  fi
}

# Default curated Stage 2a native C unit tests.
# Covers Prolly tree, B-tree, sortkey, chunk store, 3-way diff/merge,
# serialization, branch/transaction/embed API, statement cache, corruption,
# dump, and HTTP/remote transport. Heavy multi-minute stress loops
# (prolly_cache_budget_test, gc_tip_survival_test) are omitted from the
# default nightly budget; pass --c-tests to target them explicitly.
DEFAULT_C_TESTS=(
  prolly_node_search_test
  prolly_btree_saveposition_test
  prolly_btree_scan_test
  prolly_hashset_test
  prolly_mutmap_order_test
  sortkey_test
  record_info_stack_test
  chunk_store_put_bounds_test
  chunk_store_read_batch_test
  ancestor_test
  three_way_diff_test
  three_way_merge_fast_test
  catalog_serialize_determinism_test
  commit_deserialize_test
  serialize_pending_test
  cross_branch_test
  detached_head_test
  sql_transaction_test
  sqlite_embed_api_test
  invariant_test
  corruption_test
  dump_test
  doltlite_stmt_cache_test
  prepared_stmt_reuse_test
  vc_result_code_test
  vc_commit_hook_test
  authorizer_internal_sql_test
  clone_error_code_test
  remotesrv_init_failure_test
  http_transfer_test
  sequence_reload_test
  concurrent_refs_merge_test
)

# Default curated Stage 2b doltlite_regression_test_c cases.
DEFAULT_REG_CASES=(
  json_diff_and_merge
  storage_format_v12
  backup_safety
  vacuum_into_uri
  serialize_deserialize
  savepoint_catalog_restore
  status_many_table_renames
  refs_commit_merges_concurrent_peer_refs
  conflicts_cv_truncated_deserialize_leak
  catalog_wide_master_oom_no_leak
  sortkey_corrupt_record_bounds
  sortkey_large_record_header
  wal_checkpoint_fallback_restores_manifest
  w6_read_micro_swar_zero_and_radix
  vdbesort_arena_radix
  fast_open_lazy_register
  wal_open_presence_tail_cache
  update_pk_noconflict_skip_and_stack_unpacked
  merged_scan_cursor_insert_and_cached_hashslot
  fused_idxdelete_deferred_verify
  synced_index_unhashed_append_and_mutmap_reserve
  fts5_nested_read_keeps_snapshot
  log_cycle_detection
  blame_cycle_detection
  pull_atomic_begin_commit_checks
  clone_push_fetch_txn_sealing
)

# Default curated Stage 3 testfixture (permutations.test valgrind) suites.
DEFAULT_TCL_SUITES=(
  select1
  insert
  update
  delete
  join
  where
  trigger1
  index
  alter
  fts5simple
  json101
  doltlite_json_diff
  doltlite_json_merge
  doltlite_merge_transactions
  doltlite_merge_unique_constraint
  doltlite_merge_state_guards
  doltlite_diff_merge_history
  doltlite_gc_stop_world
  doltlite_gc_active_statements
  doltlite_vacuum_into_race
)

if [ -n "$C_TESTS_OVERRIDE" ]; then
  read -r -a C_TESTS <<< "$C_TESTS_OVERRIDE"
else
  C_TESTS=("${DEFAULT_C_TESTS[@]}")
fi

if [ -n "$REG_CASES_OVERRIDE" ]; then
  read -r -a REG_CASES <<< "$REG_CASES_OVERRIDE"
else
  REG_CASES=("${DEFAULT_REG_CASES[@]}")
fi

if [ -n "$TCL_SUITES_OVERRIDE" ]; then
  read -r -a TCL_SUITES <<< "$TCL_SUITES_OVERRIDE"
else
  TCL_SUITES=("${DEFAULT_TCL_SUITES[@]}")
fi

VALGRIND_BASE_ARGS=(
  "--error-exitcode=99"
  "--leak-check=full"
  "--show-leak-kinds=definite,indirect"
  "--errors-for-leak-kinds=definite,indirect"
  "--track-origins=yes"
  "--num-callers=24"
)
if [ -n "$SUPPRESSIONS" ]; then
  VALGRIND_BASE_ARGS+=(--suppressions="$SUPPRESSIONS")
fi

# Workspace for logs and per-target scratch dirs
OWN_LOG_DIR=0
if [ -z "$LOG_DIR" ]; then
  LOG_DIR="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-valgrind-logs.XXXXXX")"
  OWN_LOG_DIR=1
else
  mkdir -p "$LOG_DIR"
fi
LOG_DIR="$(cd "$LOG_DIR" && pwd)"

cleanup() {
  if [ "$OWN_LOG_DIR" -eq 1 ]; then
    rm -rf "$LOG_DIR"
  fi
}
trap cleanup EXIT

# ---------------------------------------------------------------------------
# Stage 0: Build
# ---------------------------------------------------------------------------
START_ALL="$(date +%s)"
echo "=== DoltLite Valgrind Memcheck Suite ==="
echo "valgrind   : $(valgrind --version)"
echo "build_dir  : $BUILD_DIR"
echo "jobs       : $JOBS"
echo "fuzz slice : $SLICE_INDEX / $SLICE_COUNT"
echo "timeout    : ${PER_TARGET_TIMEOUT}s"
echo "suppressions: ${SUPPRESSIONS:-none (zero suppressions)}"
echo

if [ "$SKIP_BUILD" != "1" ]; then
  echo "=== Stage 0: Configuring & building Valgrind-ready binaries ==="
  mkdir -p "$BUILD_DIR"
  BUILD_DIR="$(cd "$BUILD_DIR" && pwd)"
  (
    cd "$BUILD_DIR"
    TCL_CONFIG="$(find /usr/lib /usr/local/lib -name tclConfig.sh -print -quit 2>/dev/null || true)"
    if [ -n "$TCL_CONFIG" ]; then
      "$REPO_ROOT/configure" --with-tcl="$(dirname "$TCL_CONFIG")" \
        CFLAGS="-O1 -g -fno-omit-frame-pointer" \
        CPPFLAGS="-DSQLITE_DEFAULT_LOOKASIDE=0,0"
    else
      "$REPO_ROOT/configure" \
        CFLAGS="-O1 -g -fno-omit-frame-pointer" \
        CPPFLAGS="-DSQLITE_DEFAULT_LOOKASIDE=0,0"
    fi

    BUILD_TARGETS=(libdoltlite.a)
    [ "$SKIP_FUZZCHECK" != "1" ] && BUILD_TARGETS+=(fuzzcheck-doltlite)
    [ "$SKIP_REGRESSION" != "1" ] && BUILD_TARGETS+=(doltlite_regression_test_c)
    [ "$SKIP_TCL" != "1" ] && BUILD_TARGETS+=(testfixture)
    if [ "$SKIP_C" != "1" ]; then
      BUILD_TARGETS+=("${C_TESTS[@]}")
    fi

    make -j"$JOBS" DOLTLITE_SPLIT_TEST_COMPILE=1 "${BUILD_TARGETS[@]}"
  ) || {
    echo "ERROR: Valgrind build failed" >&2
    exit 1
  }
  echo
else
  if [ ! -d "$BUILD_DIR" ]; then
    echo "ERROR: build_dir does not exist: $BUILD_DIR" >&2
    exit 1
  fi
  BUILD_DIR="$(cd "$BUILD_DIR" && pwd)"
fi

# ---------------------------------------------------------------------------
# Helpers: Valgrind log audit & known_testfixture_divergences.txt matching
# ---------------------------------------------------------------------------

# Return 0 iff a vg-*.log file is only the Valgrind startup banner (which occurs
# when a traced process calls fork()+exec() under --trace-children=no and
# Valgrind detaches from the child immediately upon execve).
vg_log_is_banner_only() {
  local f="$1"
  ! grep -Ev '^==[0-9]+== *(Memcheck, a memory error detector|Copyright|Using Valgrind|Command:|Parent PID:|$)' "$f" >/dev/null
}

# Inspect all vg-*.log files in $1.
# Returns 0 iff at least one log has an ERROR SUMMARY, EVERY log with an
# ERROR SUMMARY reports "ERROR SUMMARY: 0 errors from 0 contexts", and any
# log without an ERROR SUMMARY is strictly a detached fork()+exec() banner.
audit_vg_logs() {
  local dir="$1"
  local f summary_count=0 err_count=0
  local found_any=0
  for f in "$dir"/vg-*.log; do
    [ -f "$f" ] || continue
    found_any=1
    if ! grep -q "ERROR SUMMARY:" "$f"; then
      if ! vg_log_is_banner_only "$f"; then
        err_count=$((err_count + 1))
      fi
      continue
    fi
    summary_count=$((summary_count + 1))
    if grep "ERROR SUMMARY:" "$f" | grep -qv "ERROR SUMMARY: 0 errors from 0 contexts"; then
      err_count=$((err_count + 1))
    fi
  done
  if [ "$found_any" -eq 0 ] || [ "$summary_count" -eq 0 ] || [ "$err_count" -gt 0 ]; then
    return 1
  fi
  return 0
}

dump_vg_errors() {
  local dir="$1"
  local f printed=0
  for f in "$dir"/vg-*.log; do
    [ -f "$f" ] || continue
    if grep -q "ERROR SUMMARY: 0 errors from 0 contexts" "$f"; then
      continue
    fi
    if ! grep -q "ERROR SUMMARY:" "$f" && vg_log_is_banner_only "$f"; then
      continue
    fi
    echo "--- Valgrind log: $f ---" >&2
    head -n 160 "$f" >&2
    if [ "$(wc -l < "$f")" -gt 160 ]; then
      echo "... (truncated; full log at $f) ..." >&2
      grep -E "LEAK SUMMARY:|definitely lost:|indirectly lost:|ERROR SUMMARY:" "$f" | tail -n 10 >&2
    fi
    printed=1
  done
  if [ "$printed" -eq 0 ]; then
    echo "(no Valgrind ERROR SUMMARY found in $dir/vg-*.log)" >&2
  fi
}

expected_for() {
  local file="$1"
  [ -f "$DIVERGENCE_FILE" ] || return 0
  awk -v f="$file" -v host_os="$HOST_OS" -v test_variant="$TEST_VARIANT" '
    {
      sub(/#.*/, "")
      gsub(/^[ \t]+|[ \t]+$/, "")
      if ($0 == "") next
      for (i = 3; i <= NF; i++) {
        if ($i !~ /^@/) continue
        qualifier = substr($i, 2)
        if (qualifier == "coverage") {
          if (test_variant != "coverage") next
        } else if (qualifier == "no-coverage") {
          if (test_variant == "coverage") next
        } else if (qualifier != host_os) {
          next
        }
      }
      if ($1 == f) print $2
    }
  ' "$DIVERGENCE_FILE"
}

matches_known_divergence() {
  local stripped="$1"
  local expected_specs="$2"
  local spec prefix
  [ -n "$expected_specs" ] || return 1
  while IFS= read -r spec; do
    [ -z "$spec" ] && continue
    if [[ "$spec" =~ ^(.+)\.\*\{([1-9][0-9]*)\}$ ]]; then
      prefix="${BASH_REMATCH[1]}."
      if [[ "$stripped" == "$prefix"* ]]; then
        return 0
      fi
    elif [ "$stripped" = "$spec" ]; then
      return 0
    fi
  done <<< "$expected_specs"
  return 1
}

suite_exists() {
  local base="$1"
  local candidate
  if [ -f "$SCRIPT_DIR/$base.test" ]; then
    return 0
  fi
  for candidate in "$SCRIPT_DIR"/../ext/*/test/"$base.test" "$SCRIPT_DIR"/../ext/*/"$base.test"; do
    if [ -f "$candidate" ]; then
      return 0
    fi
  done
  return 1
}

# Run a parallel batch of items by calling a worker function `$1 <item>`.
run_parallel() {
  local worker_fn="$1"; shift
  local items=("$@")
  local fifo="$LOG_DIR/slots.$$.$RANDOM"
  local item i
  mkfifo "$fifo"
  exec 9<>"$fifo"
  rm -f "$fifo"
  for ((i = 0; i < JOBS; i++)); do echo >&9; done
  for item in "${items[@]}"; do
    read -r -u 9
    (
      "$worker_fn" "$item" 9<&-
      echo >&9
    ) &
  done
  wait
  exec 9>&-
}

# Totals across stages
STAGE1_TOTAL=0; STAGE1_PASS=0; STAGE1_FAIL=0; STAGE1_VG_ERR=0
STAGE2A_TOTAL=0; STAGE2A_PASS=0; STAGE2A_FAIL=0; STAGE2A_VG_ERR=0
STAGE2B_TOTAL=0; STAGE2B_PASS=0; STAGE2B_FAIL=0; STAGE2B_VG_ERR=0
STAGE3_TOTAL=0; STAGE3_PASS=0; STAGE3_FAIL=0; STAGE3_VG_ERR=0; STAGE3_TCL_ASSERTS=0
FAILURES=()

# ---------------------------------------------------------------------------
# Stage 1: fuzzcheck-doltlite --native-malloc
# ---------------------------------------------------------------------------
run_fuzz_one() {
  local db="$1"
  local base wdir start_s end_s dur_s rc vg_ok=1
  base="$(basename "$db" .db)"
  wdir="$LOG_DIR/stage1-fuzz/$base"
  mkdir -p "$wdir"
  start_s="$(date +%s)"
  (
    cd "$wdir" || exit 1
    run_with_timeout "$PER_TARGET_TIMEOUT" \
      valgrind "${VALGRIND_BASE_ARGS[@]}" \
      --log-file="$wdir/vg-%p.log" \
      "$BUILD_DIR/fuzzcheck-doltlite" --native-malloc \
      --slice "$SLICE_INDEX" "$SLICE_COUNT" "$db"
  ) >"$wdir/out.log" 2>&1
  rc=$?
  end_s="$(date +%s)"
  dur_s=$((end_s - start_s))
  if ! audit_vg_logs "$wdir"; then
    vg_ok=0
  fi
  printf '%d %d %d\n' "$rc" "$vg_ok" "$dur_s" >"$wdir/result"
}

if [ "$SKIP_FUZZCHECK" != "1" ]; then
  echo "=== Stage 1: fuzzcheck-doltlite --native-malloc (--slice $SLICE_INDEX $SLICE_COUNT) ==="
  if [ ! -x "$BUILD_DIR/fuzzcheck-doltlite" ]; then
    echo "ERROR: fuzzcheck-doltlite not found in $BUILD_DIR" >&2
    exit 1
  fi
  FUZZ_DBS=()
  for db in "$REPO_ROOT"/test/fuzzdata*.db; do
    [ -f "$db" ] && FUZZ_DBS+=("$db")
  done
  STAGE1_TOTAL="${#FUZZ_DBS[@]}"
  run_parallel run_fuzz_one "${FUZZ_DBS[@]}"

  for db in "${FUZZ_DBS[@]}"; do
    base="$(basename "$db" .db)"
    wdir="$LOG_DIR/stage1-fuzz/$base"
    read -r rc vg_ok dur_s <"$wdir/result"
    summary="$(tail -n 1 "$wdir/out.log" 2>/dev/null || true)"
    if [ "$rc" -eq 0 ] && [ "$vg_ok" -eq 1 ]; then
      STAGE1_PASS=$((STAGE1_PASS + 1))
      echo "  PASS [fuzz] $base (${dur_s}s): $summary"
    else
      STAGE1_FAIL=$((STAGE1_FAIL + 1))
      [ "$vg_ok" -eq 0 ] && STAGE1_VG_ERR=$((STAGE1_VG_ERR + 1))
      FAILURES+=("fuzz:$base(rc=$rc,vg_ok=$vg_ok)")
      echo "  FAIL [fuzz] $base (rc=$rc, vg_ok=$vg_ok, ${dur_s}s): $summary"
      if [ "$vg_ok" -eq 0 ]; then
        dump_vg_errors "$wdir"
      else
        tail -n 40 "$wdir/out.log" >&2
      fi
    fi
  done
  echo
fi

# ---------------------------------------------------------------------------
# Stage 2a: Core native C unit tests
# ---------------------------------------------------------------------------
run_c_one() {
  local name="$1"
  local wdir="$LOG_DIR/stage2a-c/$name"
  local start_s end_s dur_s rc vg_ok=1
  mkdir -p "$wdir"
  start_s="$(date +%s)"
  (
    cd "$wdir" || exit 1
    run_with_timeout "$PER_TARGET_TIMEOUT" \
      valgrind "${VALGRIND_BASE_ARGS[@]}" \
      --log-file="$wdir/vg-%p.log" \
      "$BUILD_DIR/$name"
  ) >"$wdir/out.log" 2>&1
  rc=$?
  end_s="$(date +%s)"
  dur_s=$((end_s - start_s))
  if ! audit_vg_logs "$wdir"; then
    vg_ok=0
  fi
  printf '%d %d %d\n' "$rc" "$vg_ok" "$dur_s" >"$wdir/result"
}

if [ "$SKIP_C" != "1" ]; then
  echo "=== Stage 2a: Core native C unit tests (${#C_TESTS[@]} binaries) ==="
  for name in "${C_TESTS[@]}"; do
    if [ ! -x "$BUILD_DIR/$name" ]; then
      echo "ERROR: C test binary not found in $BUILD_DIR: $name" >&2
      exit 1
    fi
  done
  STAGE2A_TOTAL="${#C_TESTS[@]}"
  run_parallel run_c_one "${C_TESTS[@]}"

  for name in "${C_TESTS[@]}"; do
    wdir="$LOG_DIR/stage2a-c/$name"
    read -r rc vg_ok dur_s <"$wdir/result"
    if [ "$rc" -eq 0 ] && [ "$vg_ok" -eq 1 ]; then
      STAGE2A_PASS=$((STAGE2A_PASS + 1))
      echo "  PASS [c] $name (${dur_s}s)"
    else
      STAGE2A_FAIL=$((STAGE2A_FAIL + 1))
      [ "$vg_ok" -eq 0 ] && STAGE2A_VG_ERR=$((STAGE2A_VG_ERR + 1))
      FAILURES+=("c:$name(rc=$rc,vg_ok=$vg_ok)")
      echo "  FAIL [c] $name (rc=$rc, vg_ok=$vg_ok, ${dur_s}s)"
      if [ "$vg_ok" -eq 0 ]; then
        dump_vg_errors "$wdir"
      fi
      if [ "$rc" -ne 0 ] && [ "$rc" -ne 99 ]; then
        echo "--- Output for $name ---" >&2
        tail -n 30 "$wdir/out.log" >&2
      fi
    fi
  done
  echo
fi

# ---------------------------------------------------------------------------
# Stage 2b: doltlite_regression_test_c curated cases
# ---------------------------------------------------------------------------
run_reg_one() {
  local name="$1"
  local wdir="$LOG_DIR/stage2b-reg/$name"
  local start_s end_s dur_s rc vg_ok=1
  mkdir -p "$wdir"
  start_s="$(date +%s)"
  (
    cd "$wdir" || exit 1
    run_with_timeout "$PER_TARGET_TIMEOUT" \
      valgrind "${VALGRIND_BASE_ARGS[@]}" \
      --log-file="$wdir/vg-%p.log" \
      "$BUILD_DIR/doltlite_regression_test_c" "$name"
  ) >"$wdir/out.log" 2>&1
  rc=$?
  end_s="$(date +%s)"
  dur_s=$((end_s - start_s))
  if ! audit_vg_logs "$wdir"; then
    vg_ok=0
  fi
  printf '%d %d %d\n' "$rc" "$vg_ok" "$dur_s" >"$wdir/result"
}

if [ "$SKIP_REGRESSION" != "1" ]; then
  echo "=== Stage 2b: doltlite_regression_test_c (${#REG_CASES[@]} cases) ==="
  if [ ! -x "$BUILD_DIR/doltlite_regression_test_c" ]; then
    echo "ERROR: doltlite_regression_test_c not found in $BUILD_DIR" >&2
    exit 1
  fi
  STAGE2B_TOTAL="${#REG_CASES[@]}"
  run_parallel run_reg_one "${REG_CASES[@]}"

  for name in "${REG_CASES[@]}"; do
    wdir="$LOG_DIR/stage2b-reg/$name"
    read -r rc vg_ok dur_s <"$wdir/result"
    if [ "$rc" -eq 0 ] && [ "$vg_ok" -eq 1 ]; then
      STAGE2B_PASS=$((STAGE2B_PASS + 1))
      echo "  PASS [reg] $name (${dur_s}s)"
    else
      STAGE2B_FAIL=$((STAGE2B_FAIL + 1))
      [ "$vg_ok" -eq 0 ] && STAGE2B_VG_ERR=$((STAGE2B_VG_ERR + 1))
      FAILURES+=("reg:$name(rc=$rc,vg_ok=$vg_ok)")
      echo "  FAIL [reg] $name (rc=$rc, vg_ok=$vg_ok, ${dur_s}s)"
      if [ "$vg_ok" -eq 0 ]; then
        dump_vg_errors "$wdir"
      fi
      if [ "$rc" -ne 0 ] && [ "$rc" -ne 99 ]; then
        echo "--- Output for $name ---" >&2
        tail -n 30 "$wdir/out.log" >&2
      fi
    fi
  done
  echo
fi

# ---------------------------------------------------------------------------
# Stage 3: testfixture (permutations.test valgrind) curated suites
# ---------------------------------------------------------------------------
run_tcl_one() {
  local name="$1"
  local wdir="$LOG_DIR/stage3-tcl/$name"
  local run_dir="$wdir/work"
  local entry start_s end_s dur_s rc vg_ok=1
  mkdir -p "$run_dir"
  for entry in "$BUILD_DIR"/*; do
    if [ -f "$entry" ] && [ -x "$entry" ]; then
      ln -sf "$entry" "$run_dir/$(basename "$entry")"
    fi
  done
  start_s="$(date +%s)"
  (
    cd "$run_dir" || exit 1
    OMIT_MISUSE=1 run_with_timeout "$PER_TARGET_TIMEOUT" \
      valgrind "${VALGRIND_BASE_ARGS[@]}" \
      --log-file="$wdir/vg-%p.log" \
      ./testfixture "$SCRIPT_DIR/permutations.test" valgrind "${name}.test"
  ) >"$wdir/out.log" 2>&1
  rc=$?
  end_s="$(date +%s)"
  dur_s=$((end_s - start_s))
  rm -rf "$run_dir"
  if ! audit_vg_logs "$wdir"; then
    vg_ok=0
  fi
  printf '%d %d %d\n' "$rc" "$vg_ok" "$dur_s" >"$wdir/result"
}

if [ "$SKIP_TCL" != "1" ]; then
  echo "=== Stage 3: testfixture permutations.test valgrind (${#TCL_SUITES[@]} suites) ==="
  if [ ! -x "$BUILD_DIR/testfixture" ]; then
    echo "ERROR: testfixture not found in $BUILD_DIR" >&2
    exit 1
  fi
  for name in "${TCL_SUITES[@]}"; do
    if ! suite_exists "$name"; then
      echo "ERROR: TCL test suite not found: $name" >&2
      exit 1
    fi
  done
  STAGE3_TOTAL="${#TCL_SUITES[@]}"
  run_parallel run_tcl_one "${TCL_SUITES[@]}"

  for name in "${TCL_SUITES[@]}"; do
    wdir="$LOG_DIR/stage3-tcl/$name"
    read -r rc vg_ok dur_s <"$wdir/result"
    summary_line="$(grep -E '[0-9]+ errors out of [0-9]+ tests' "$wdir/out.log" | tail -n 1 || true)"
    suite_ok=1
    tcl_note=""

    if [ "$vg_ok" -eq 0 ]; then
      suite_ok=0
    fi
    if [ "$rc" -eq 124 ]; then
      suite_ok=0
      tcl_note="TIMEOUT(${PER_TARGET_TIMEOUT}s)"
    elif [ -z "$summary_line" ]; then
      suite_ok=0
      tcl_note="NO_SUMMARY(rc=$rc)"
    else
      n_errs="$(printf '%s\n' "$summary_line" | awk '{print $1}')"
      n_tests="$(printf '%s\n' "$summary_line" | awk '{print $5}')"
      STAGE3_TCL_ASSERTS=$((STAGE3_TCL_ASSERTS + n_tests))
      if [ "$n_errs" -gt 0 ]; then
        expected_specs="$(expected_for "$name")"
        unexp_list=""
        unexp_count=0
        known_count=0
        while IFS= read -r fail_id; do
          [ -z "$fail_id" ] && continue
          if matches_known_divergence "$fail_id" "$expected_specs"; then
            known_count=$((known_count + 1))
          else
            unexp_count=$((unexp_count + 1))
            unexp_list="${unexp_list} ${fail_id}"
          fi
        done < <(
          awk '/^!Failures on these tests:/ {
                 sub(/^!Failures on these tests:[[:space:]]*/, "")
                 for (i = 1; i <= NF; i++) print $i
               }' "$wdir/out.log"
        )
        if [ "$unexp_count" -gt 0 ] || [ $((known_count + unexp_count)) -eq 0 ]; then
          suite_ok=0
          tcl_note="unexpected TCL failures:${unexp_list:- (unparsed)}"
        else
          tcl_note="${n_tests} tests, ${known_count} known divergence(s)"
        fi
      else
        tcl_note="${n_tests} tests, 0 failures"
      fi
    fi

    if [ "$suite_ok" -eq 1 ]; then
      STAGE3_PASS=$((STAGE3_PASS + 1))
      echo "  PASS [tcl] $name (${dur_s}s): $tcl_note"
    else
      STAGE3_FAIL=$((STAGE3_FAIL + 1))
      [ "$vg_ok" -eq 0 ] && STAGE3_VG_ERR=$((STAGE3_VG_ERR + 1))
      FAILURES+=("tcl:$name(rc=$rc,vg_ok=$vg_ok)")
      echo "  FAIL [tcl] $name (rc=$rc, vg_ok=$vg_ok, ${dur_s}s): $tcl_note"
      if [ "$vg_ok" -eq 0 ]; then
        dump_vg_errors "$wdir"
      fi
      if [ -n "$tcl_note" ]; then
        echo "--- Tail of $name TCL output ---" >&2
        tail -n 30 "$wdir/out.log" >&2
      fi
    fi
  done
  echo
fi

# ---------------------------------------------------------------------------
# Summary
# ---------------------------------------------------------------------------
TOTAL_S=$(($(date +%s) - START_ALL))
TOTAL_FAIL=$((STAGE1_FAIL + STAGE2A_FAIL + STAGE2B_FAIL + STAGE3_FAIL))
TOTAL_VG_ERR=$((STAGE1_VG_ERR + STAGE2A_VG_ERR + STAGE2B_VG_ERR + STAGE3_VG_ERR))

echo "============================================================"
echo "Valgrind Memcheck Summary (${TOTAL_S}s)"
echo "============================================================"
[ "$SKIP_FUZZCHECK" != "1" ]  && echo "  Stage 1  (fuzzcheck)  : ${STAGE1_PASS}/${STAGE1_TOTAL} passed (valgrind errors: ${STAGE1_VG_ERR})"
[ "$SKIP_C" != "1" ]          && echo "  Stage 2a (C unit)     : ${STAGE2A_PASS}/${STAGE2A_TOTAL} passed (valgrind errors: ${STAGE2A_VG_ERR})"
[ "$SKIP_REGRESSION" != "1" ] && echo "  Stage 2b (regression) : ${STAGE2B_PASS}/${STAGE2B_TOTAL} passed (valgrind errors: ${STAGE2B_VG_ERR})"
[ "$SKIP_TCL" != "1" ]        && echo "  Stage 3  (testfixture): ${STAGE3_PASS}/${STAGE3_TOTAL} passed (${STAGE3_TCL_ASSERTS} TCL tests, valgrind errors: ${STAGE3_VG_ERR})"
echo "  Total failed targets  : ${TOTAL_FAIL} (with Valgrind errors: ${TOTAL_VG_ERR})"

if [ "$TOTAL_FAIL" -eq 0 ]; then
  echo "=== Valgrind Memcheck Suite PASSED ==="
  exit 0
else
  echo "  Failing targets       : ${FAILURES[*]}"
  echo "=== Valgrind Memcheck Suite FAILED ==="
  exit 1
fi
