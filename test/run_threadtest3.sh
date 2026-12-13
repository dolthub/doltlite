#!/usr/bin/env bash
# Curated DoltLite runner for SQLite's multi-threaded threadtest3 harness.
#
# Usage:
#   bash test/run_threadtest3.sh [options] <threadtest3-binary> [scenario ...]
#
# Options:
#   --soak-seconds <N>, --seconds <N>
#                        Loop scenarios continuously for N wall-clock seconds
#                        (0 = single-pass smoke mode, default: 0)
#   --jobs <N>           Parallel scenario workers (default: 3)
#   --timeout <N>        Per-scenario wall-clock timeout in seconds (default: 60)
#
# Environment variables:
#   THREADTEST3_JOBS          Parallel scenario workers (default: 3)
#   THREADTEST3_TIMEOUT       Per-scenario wall-clock timeout in seconds (default: 60)
#   THREADTEST3_SOAK_SECONDS  Soak duration in seconds (default: 0)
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

usage() {
  echo "Usage: $0 [--soak-seconds N] [--jobs N] [--timeout N] <threadtest3-binary> [scenario ...]" >&2
}

BIN_ARG=""
SOAK_SECONDS="${THREADTEST3_SOAK_SECONDS:-0}"
JOBS="${THREADTEST3_JOBS:-3}"
PER_SCENARIO_TIMEOUT="${THREADTEST3_TIMEOUT:-60}"
SCENARIOS=()

while [ $# -gt 0 ]; do
  case "$1" in
    --soak-seconds|--seconds)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      SOAK_SECONDS="$2"
      shift 2
      ;;
    --soak-seconds=*|--seconds=*)
      SOAK_SECONDS="${1#*=}"
      shift
      ;;
    --jobs)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      JOBS="$2"
      shift 2
      ;;
    --jobs=*)
      JOBS="${1#*=}"
      shift
      ;;
    --timeout)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      PER_SCENARIO_TIMEOUT="$2"
      shift 2
      ;;
    --timeout=*)
      PER_SCENARIO_TIMEOUT="${1#*=}"
      shift
      ;;
    --)
      shift
      while [ $# -gt 0 ]; do
        if [ -z "$BIN_ARG" ]; then
          BIN_ARG="$1"
        else
          SCENARIOS+=("$1")
        fi
        shift
      done
      ;;
    -*)
      echo "ERROR: unknown option: $1" >&2
      usage
      exit 2
      ;;
    *)
      if [ -z "$BIN_ARG" ]; then
        BIN_ARG="$1"
      else
        SCENARIOS+=("$1")
      fi
      shift
      ;;
  esac
done

if [ -z "$BIN_ARG" ]; then
  usage
  exit 2
fi

if [ ! -x "$BIN_ARG" ]; then
  echo "ERROR: threadtest3 binary not executable: $BIN_ARG" >&2
  exit 2
fi

case "$SOAK_SECONDS" in
  ''|*[!0-9]*)
    echo "ERROR: invalid soak seconds: $SOAK_SECONDS" >&2
    exit 2
    ;;
esac
case "$JOBS" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid jobs count: $JOBS" >&2
    exit 2
    ;;
esac
case "$PER_SCENARIO_TIMEOUT" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid timeout seconds: $PER_SCENARIO_TIMEOUT" >&2
    exit 2
    ;;
esac

BIN="$(cd "$(dirname "$BIN_ARG")" && pwd)/$(basename "$BIN_ARG")"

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

if [ "${#SCENARIOS[@]}" -eq 0 ]; then
  SCENARIOS=("${DEFAULT_SCENARIOS[@]}")
fi

TMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-threadtest3.XXXXXX")"
active_pids=()
cleanup() {
  local pid
  for pid in "${active_pids[@]+"${active_pids[@]}"}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

TIMEOUT_CMD=()
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_CMD=(timeout "$PER_SCENARIO_TIMEOUT")
fi

run_one() {
  local scenario="$1"
  local workdir="$2"
  local prefix="$3"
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
    echo "PASS: ${prefix}threadtest3 $scenario (${dur_s}s)"
  else
    echo "FAIL: ${prefix}threadtest3 $scenario (rc=$rc, ${dur_s}s)"
  fi
}

run_round() {
  local round_dir="$1"
  local prefix="$2"
  local check_deadline="$3"
  local deadline="$4"
  local scenario pid rcfile logfile rc _dur
  local launched_scenarios=()
  local next_pids=()
  local failed=0

  ROUND_PASSED=0
  active_pids=()
  mkdir -p "$round_dir"

  for scenario in "${SCENARIOS[@]}"; do
    if [ "$check_deadline" -eq 1 ] && [ "$(date +%s)" -ge "$deadline" ]; then
      break
    fi
    while [ "${#active_pids[@]}" -ge "$JOBS" ]; do
      next_pids=()
      for pid in "${active_pids[@]+"${active_pids[@]}"}"; do
        if kill -0 "$pid" 2>/dev/null; then
          next_pids+=("$pid")
        else
          wait "$pid" || true
        fi
      done
      active_pids=("${next_pids[@]+"${next_pids[@]}"}")
      if [ "${#active_pids[@]}" -ge "$JOBS" ]; then
        sleep 0.2
      fi
    done
    if [ "$check_deadline" -eq 1 ] && [ "$(date +%s)" -ge "$deadline" ]; then
      break
    fi
    launched_scenarios+=("$scenario")
    run_one "$scenario" "$round_dir/$scenario" "$prefix" &
    active_pids+=("$!")
  done

  for pid in "${active_pids[@]+"${active_pids[@]}"}"; do
    wait "$pid" || true
  done
  active_pids=()

  for scenario in "${launched_scenarios[@]+"${launched_scenarios[@]}"}"; do
    rcfile="$round_dir/$scenario/rc"
    logfile="$round_dir/$scenario/output.log"
    if [ ! -f "$rcfile" ]; then
      echo "FAIL: ${prefix}threadtest3 $scenario (missing rc file)" >&2
      failed=1
      continue
    fi
    read -r rc _dur <"$rcfile"
    if [ "$rc" -ne 0 ]; then
      failed=1
      echo "--- Output for failed scenario: ${prefix}$scenario (rc=$rc) ---" >&2
      cat "$logfile" >&2
      echo "------------------------------------------------------" >&2
    else
      ROUND_PASSED=$((ROUND_PASSED + 1))
    fi
  done

  rm -rf "$round_dir"
  return "$failed"
}

start_all=$(date +%s)

if [ "$SOAK_SECONDS" -eq 0 ]; then
  echo "=== Running ${#SCENARIOS[@]} curated threadtest3 scenarios (jobs=$JOBS, timeout=${PER_SCENARIO_TIMEOUT}s) ==="
  if ! run_round "$TMP_ROOT/smoke" "" 0 0; then
    total_s=$(($(date +%s) - start_all))
    echo "ERROR: threadtest3 smoke FAILED (${total_s}s)" >&2
    exit 1
  fi
  total_s=$(($(date +%s) - start_all))
  echo "OK: all ${#SCENARIOS[@]} curated threadtest3 scenarios passed (${total_s}s)."
  exit 0
fi

echo "=== Running threadtest3 soak: ${#SCENARIOS[@]} scenarios (soak=${SOAK_SECONDS}s, jobs=$JOBS, timeout=${PER_SCENARIO_TIMEOUT}s) ==="
deadline=$((start_all + SOAK_SECONDS))
round=0
total_passed=0

while :; do
  if [ "$round" -ge 1 ] && [ "$(date +%s)" -ge "$deadline" ]; then
    break
  fi
  round=$((round + 1))
  check_dl=0
  if [ "$round" -gt 1 ]; then
    check_dl=1
  fi
  if ! run_round "$TMP_ROOT/round-$round" "[r${round}] " "$check_dl" "$deadline"; then
    total_s=$(($(date +%s) - start_all))
    echo "ERROR: threadtest3 soak FAILED on round ${round} after ${total_passed} passed scenario runs (${total_s}s)" >&2
    exit 1
  fi
  if [ "$ROUND_PASSED" -eq 0 ]; then
    round=$((round - 1))
    break
  fi
  total_passed=$((total_passed + ROUND_PASSED))
  elapsed=$(($(date +%s) - start_all))
  echo "=== Round ${round} complete: ${ROUND_PASSED} scenarios (${elapsed}s/${SOAK_SECONDS}s elapsed, ${total_passed} total passed) ==="
done

total_s=$(($(date +%s) - start_all))
echo "OK: threadtest3 soak passed (${total_passed} scenario runs across ${round} rounds in ${total_s}s)."
