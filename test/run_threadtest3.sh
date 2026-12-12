#!/usr/bin/env bash
# Curated DoltLite runner for SQLite's multi-threaded threadtest3 harness.
#
# Usage:
#   bash test/run_threadtest3.sh <threadtest3-binary> [scenario ...]
#
# Environment variables:
#   THREADTEST3_JOBS     Parallel scenario workers (default: 3)
#   THREADTEST3_TIMEOUT  Per-scenario wall-clock timeout in seconds (default: 60)
#
# Scenario inventory (15 total in test/threadtest3.c):
#
#   RUN (8 passing, non-vacuous DoltLite multi-thread scenarios):
#     walthread3          6 threads taking turns reading/summing/inserting with
#                         two secondary indexes and PRAGMA integrity_check
#     walthread4          concurrent PRAGMA integrity_check reader + REPLACE
#                         writer on a UNIQUE-indexed table
#     dynamic_triggers    4 threads concurrently creating/dropping cascading
#                         triggers while inserting/deleting across 9 tables
#     create_drop_index_1 5 threads concurrently creating/dropping 4 indexes
#                         and running ORDER BY queries under shared cache
#     lookaside1          5 readers + 1 writer (BEGIN/UPDATE/ROLLBACK) on
#                         WITHOUT ROWID tables under shared cache
#     stress1             10 threads hammering CREATE/DROP TABLE, rapid
#                         open/close, SELECT ORDER BY, bulk INSERT, and DELETE
#     shared1             5 threads rapidly opening/selecting/closing under
#                         shared cache
#     cgt_pager_1         10k-row blob populate, update, and lookup sanity check
#
#   SKIPPED (7 SQLite-pager-specific or DoltLite-incompatible scenarios):
#     walthread1              Assumes SELECT max(rowid) is the last-inserted row
#                             on CREATE TABLE t1(x PRIMARY KEY); DoltLite uses
#                             hash-based synthetic rowids for non-IPK tables.
#     walthread2              Asserts filesystem existence of SQLite pager
#                             sidecars (test.db-journal / test.db-wal); DoltLite
#                             uses chunk-store storage without pager sidecars.
#     walthread5              Copies test.db-wal directly via filecopy() to test
#                             SQLite WAL recovery; DoltLite has no -wal sidecar.
#     checkpoint_starvation_1 Asserts sqlite3_wal_hook nMaxFrame >= 500 under
#                             SQLITE_CHECKPOINT_PASSIVE; DoltLite does not emit
#                             SQLite pager WAL frames (nMaxFrame == 0).
#     checkpoint_starvation_2 Asserts sqlite3_wal_hook nMaxFrame <= 60 under
#                             SQLITE_CHECKPOINT_RESTART; passes only vacuously
#                             in DoltLite because nMaxFrame == 0.
#     vacuum1                 Runs VACUUM concurrently with 3 writers and only
#                             clears SQLITE_LOCKED; DoltLite chunk-store GC
#                             returns SQLITE_BUSY ("database changed during gc;
#                             retry") on concurrent writes.
#     stress2                 Includes concurrent VACUUM (stress2_workload11)
#                             and only clears SQLITE_LOCKED, hitting the same
#                             DoltLite GC SQLITE_BUSY retry error as vacuum1.

set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: $0 <threadtest3-binary> [scenario ...]" >&2
  exit 2
fi

BIN_ARG="$1"
shift

if [ ! -x "$BIN_ARG" ]; then
  echo "ERROR: threadtest3 binary not executable: $BIN_ARG" >&2
  exit 2
fi

BIN="$(cd "$(dirname "$BIN_ARG")" && pwd)/$(basename "$BIN_ARG")"
JOBS="${THREADTEST3_JOBS:-3}"
PER_SCENARIO_TIMEOUT="${THREADTEST3_TIMEOUT:-60}"

DEFAULT_SCENARIOS=(
  walthread3
  walthread4
  dynamic_triggers
  create_drop_index_1
  lookaside1
  stress1
  shared1
  cgt_pager_1
)

if [ $# -gt 0 ]; then
  SCENARIOS=("$@")
else
  SCENARIOS=("${DEFAULT_SCENARIOS[@]}")
fi

TMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-threadtest3.XXXXXX")"
cleanup() {
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

TIMEOUT_CMD=()
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_CMD=(timeout "$PER_SCENARIO_TIMEOUT")
fi

run_one() {
  local scenario="$1"
  local workdir="$TMP_ROOT/$scenario"
  local logfile="$workdir/output.log"
  local rcfile="$workdir/rc"
  local start_s end_s dur_s rc

  mkdir -p "$workdir"
  start_s=$(date +%s)
  set +e
  (
    cd "$workdir"
    "${TIMEOUT_CMD[@]}" "$BIN" "$scenario"
  ) >"$logfile" 2>&1
  rc=$?
  set -e
  end_s=$(date +%s)
  dur_s=$((end_s - start_s))

  if [ "$rc" -eq 0 ] && ! grep -q "0 errors out of 1 tests" "$logfile"; then
    echo "ERROR: unexpected threadtest3 summary for $scenario" >>"$logfile"
    rc=1
  fi

  printf '%d %d\n' "$rc" "$dur_s" >"$rcfile"
  if [ "$rc" -eq 0 ]; then
    echo "PASS: threadtest3 $scenario (${dur_s}s)"
  else
    echo "FAIL: threadtest3 $scenario (rc=$rc, ${dur_s}s)"
  fi
}

echo "=== Running ${#SCENARIOS[@]} curated threadtest3 scenarios (jobs=$JOBS, timeout=${PER_SCENARIO_TIMEOUT}s) ==="
start_all=$(date +%s)

active_pids=()
for scenario in "${SCENARIOS[@]}"; do
  while [ "${#active_pids[@]}" -ge "$JOBS" ]; do
    next_pids=()
    for pid in "${active_pids[@]}"; do
      if kill -0 "$pid" 2>/dev/null; then
        next_pids+=("$pid")
      else
        wait "$pid" || true
      fi
    done
    active_pids=("${next_pids[@]}")
    if [ "${#active_pids[@]}" -ge "$JOBS" ]; then
      sleep 0.2
    fi
  done
  run_one "$scenario" &
  active_pids+=("$!")
done

for pid in "${active_pids[@]}"; do
  wait "$pid" || true
done

failed=0
for scenario in "${SCENARIOS[@]}"; do
  rcfile="$TMP_ROOT/$scenario/rc"
  logfile="$TMP_ROOT/$scenario/output.log"
  if [ ! -f "$rcfile" ]; then
    echo "FAIL: threadtest3 $scenario (missing rc file)" >&2
    failed=1
    continue
  fi
  read -r rc _dur <"$rcfile"
  if [ "$rc" -ne 0 ]; then
    failed=1
    echo "--- Output for failed scenario: $scenario (rc=$rc) ---" >&2
    cat "$logfile" >&2
    echo "------------------------------------------------------" >&2
  fi
done

total_s=$(($(date +%s) - start_all))
if [ "$failed" -ne 0 ]; then
  echo "ERROR: threadtest3 smoke FAILED (${total_s}s)" >&2
  exit 1
fi

echo "OK: all ${#SCENARIOS[@]} curated threadtest3 scenarios passed (${total_s}s)."
