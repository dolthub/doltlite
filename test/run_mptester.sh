#!/usr/bin/env bash
# Curated DoltLite smoke runner for SQLite's multi-process mptester harness.
#
# Usage:
#   bash test/run_mptester.sh [options] <mptester-binary> [mptest-dir]
#
# Options:
#   --soak-seconds <N>, --seconds <N>
#                        Loop workloads continuously for N wall-clock seconds
#                        (0 = single-pass smoke mode, default: 0)
#   --repeat <N>         Repeat count for both crash01 and doltlite_mp_vc
#   --crash-repeat <N>   Repeat count for mptest/crash01.test (default: 5)
#   --vc-repeat <N>      Repeat count for doltlite_mp_vc.test (default: 3)
#   --timeout-ms <N>     SQLite busy timeout in ms (default: 30000)
#   --wall-timeout <N>   Per-invocation wall-clock timeout in seconds (default: 120)
#
# Environment variables:
#   MPTEST_SOAK_SECONDS  Soak duration in seconds (default: 0)
#   MPTEST_CRASH_REPEAT  Repeat count for mptest/crash01.test (default: 5)
#   MPTEST_VC_REPEAT     Repeat count for inline DoltLite multi-process write +
#                        commit smoke script (default: 3)
#   MPTEST_TIMEOUT_MS    SQLite busy timeout passed to mptester (default: 30000)
#   MPTEST_WALL_TIMEOUT  Per-invocation wall-clock timeout seconds (default: 120)
#
# Upstream mptest/*.test inventory:
#   RUN:
#     mptest/crash01.test      5 concurrent client processes creating/updating/
#                              indexing tables, followed by 9 rounds of client 1
#                              hard-exiting mid-transaction while 4 peer
#                              processes query and run PRAGMA integrity_check.
#   INLINE SMOKE:
#     doltlite_mp_vc.test      4 concurrent client processes writing/indexing/
#                              updating separate tables interleaved with
#                              dolt_add('-A'), dolt_commit(), dolt_log checks,
#                              and PRAGMA integrity_check.
#   SKIPPED:
#     mptest/multiwrite01.test Runs VACUUM while 5 peer processes hold the db
#                              open; DoltLite's atomic chunk-store replacement
#                              emits SQLITE_WARNING ("file unlinked while
#                              open"), which mptest.c counts as an error.
#     mptest/config01.test     Sources multiwrite01.test and asserts pager
#     mptest/config02.test     PRAGMA page_size changes (512..16384); DoltLite
#                              reports a fixed 4096-byte page size.

set -euo pipefail

usage() {
  echo "Usage: $0 [--soak-seconds N] [--repeat N] [--crash-repeat N] [--vc-repeat N] [--timeout-ms N] [--wall-timeout N] <mptester-binary> [mptest-dir]" >&2
}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

SOAK_SECONDS="${MPTEST_SOAK_SECONDS:-0}"
CRASH_REPEAT="${MPTEST_CRASH_REPEAT:-5}"
VC_REPEAT="${MPTEST_VC_REPEAT:-3}"
BUSY_TIMEOUT_MS="${MPTEST_TIMEOUT_MS:-30000}"
WALL_TIMEOUT="${MPTEST_WALL_TIMEOUT:-120}"
POSITIONAL=()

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
    --repeat)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      CRASH_REPEAT="$2"
      VC_REPEAT="$2"
      shift 2
      ;;
    --repeat=*)
      CRASH_REPEAT="${1#*=}"
      VC_REPEAT="${1#*=}"
      shift
      ;;
    --crash-repeat)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      CRASH_REPEAT="$2"
      shift 2
      ;;
    --crash-repeat=*)
      CRASH_REPEAT="${1#*=}"
      shift
      ;;
    --vc-repeat)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      VC_REPEAT="$2"
      shift 2
      ;;
    --vc-repeat=*)
      VC_REPEAT="${1#*=}"
      shift
      ;;
    --timeout-ms)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      BUSY_TIMEOUT_MS="$2"
      shift 2
      ;;
    --timeout-ms=*)
      BUSY_TIMEOUT_MS="${1#*=}"
      shift
      ;;
    --wall-timeout)
      if [ $# -lt 2 ]; then
        echo "ERROR: $1 requires a value" >&2
        usage
        exit 2
      fi
      WALL_TIMEOUT="$2"
      shift 2
      ;;
    --wall-timeout=*)
      WALL_TIMEOUT="${1#*=}"
      shift
      ;;
    --)
      shift
      while [ $# -gt 0 ]; do
        POSITIONAL+=("$1")
        shift
      done
      ;;
    -*)
      echo "ERROR: unknown option: $1" >&2
      usage
      exit 2
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done

if [ "${#POSITIONAL[@]}" -lt 1 ] || [ "${#POSITIONAL[@]}" -gt 2 ]; then
  usage
  exit 2
fi

BIN_ARG="${POSITIONAL[0]}"
MPTEST_DIR_ARG="${POSITIONAL[1]:-$REPO_ROOT/mptest}"

if [ ! -x "$BIN_ARG" ]; then
  echo "ERROR: mptester binary not executable: $BIN_ARG" >&2
  exit 2
fi
if [ ! -f "$MPTEST_DIR_ARG/crash01.test" ]; then
  echo "ERROR: missing $MPTEST_DIR_ARG/crash01.test" >&2
  exit 2
fi

case "$SOAK_SECONDS" in
  ''|*[!0-9]*)
    echo "ERROR: invalid soak seconds: $SOAK_SECONDS" >&2
    exit 2
    ;;
esac
case "$CRASH_REPEAT" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid crash repeat: $CRASH_REPEAT" >&2
    exit 2
    ;;
esac
case "$VC_REPEAT" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid vc repeat: $VC_REPEAT" >&2
    exit 2
    ;;
esac
case "$BUSY_TIMEOUT_MS" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid busy timeout ms: $BUSY_TIMEOUT_MS" >&2
    exit 2
    ;;
esac
case "$WALL_TIMEOUT" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid wall timeout seconds: $WALL_TIMEOUT" >&2
    exit 2
    ;;
esac

BIN="$(cd "$(dirname "$BIN_ARG")" && pwd)/$(basename "$BIN_ARG")"
MPTEST_DIR="$(cd "$MPTEST_DIR_ARG" && pwd)"

TMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-mptester.XXXXXX")"
cleanup() {
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

TIMEOUT_CMD=()
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_CMD=(timeout "$WALL_TIMEOUT")
fi

LAST_TEST_COUNT=0

run_mptest() {
  local label="$1"
  local script_path="$2"
  local repeat="$3"
  local workdir="$4"
  local prefix="$5"
  local logfile="$workdir/output.log"
  local start_s end_s dur_s rc summary

  LAST_TEST_COUNT=0
  mkdir -p "$workdir"
  start_s=$(date +%s)
  set +e
  (
    cd "$workdir"
    "${TIMEOUT_CMD[@]}" "$BIN" mptest.db "$script_path" \
      --repeat "$repeat" --timeout "$BUSY_TIMEOUT_MS" --quiet
  ) >"$logfile" 2>&1
  rc=$?
  set -e
  end_s=$(date +%s)
  dur_s=$((end_s - start_s))

  summary="$(grep -E '^Summary:' "$logfile" | tail -n 1 || true)"
  if [ "$rc" -ne 0 ] || ! echo "$summary" | grep -qE '^Summary: 0 errors out of [1-9][0-9]* tests'; then
    echo "FAIL: ${prefix}mptester $label (rc=$rc, ${dur_s}s)" >&2
    cat "$logfile" >&2
    return 1
  fi
  LAST_TEST_COUNT="$(echo "$summary" | sed -E 's/^Summary: 0 errors out of ([0-9]+) tests.*/\1/')"
  rm -rf "$workdir"
  echo "PASS: ${prefix}mptester $label (${dur_s}s) - $summary"
}

VC_SCRIPT="$TMP_ROOT/doltlite_mp_vc.test"
cat >"$VC_SCRIPT" <<'EOF'
/* Multi-process concurrent read/write + DoltLite commit smoke script. */
--task 1
  DROP TABLE IF EXISTS t1;
  CREATE TABLE t1(a INTEGER PRIMARY KEY, b TEXT);
  INSERT INTO t1 VALUES(1, 'a1'), (2, 'a2'), (3, 'a3');
  INSERT INTO t1 SELECT a+3, 'b'||a FROM t1;
  INSERT INTO t1 SELECT a+6, 'c'||a FROM t1;
  CREATE INDEX t1b ON t1(b);
  SELECT count(*) FROM t1;
  --match 12
--end
--task 2
  DROP TABLE IF EXISTS t2;
  CREATE TABLE t2(a INTEGER PRIMARY KEY, b TEXT);
  INSERT INTO t2 VALUES(1, 'x1'), (2, 'x2'), (3, 'x3');
  INSERT INTO t2 SELECT a+3, 'y'||a FROM t2;
  INSERT INTO t2 SELECT a+6, 'z'||a FROM t2;
  CREATE INDEX t2b ON t2(b);
  SELECT count(*) FROM t2;
  --match 12
--end
--task 3
  DROP TABLE IF EXISTS t3;
  CREATE TABLE t3(a INTEGER PRIMARY KEY, b TEXT);
  INSERT INTO t3 VALUES(1, 'm1'), (2, 'm2'), (3, 'm3');
  INSERT INTO t3 SELECT a+3, 'n'||a FROM t3;
  INSERT INTO t3 SELECT a+6, 'o'||a FROM t3;
  CREATE INDEX t3b ON t3(b);
  SELECT count(*) FROM t3;
  --match 12
--end
--task 4
  DROP TABLE IF EXISTS t4;
  CREATE TABLE t4(a INTEGER PRIMARY KEY, b TEXT);
  INSERT INTO t4 VALUES(1, 'p1'), (2, 'p2'), (3, 'p3');
  INSERT INTO t4 SELECT a+3, 'q'||a FROM t4;
  INSERT INTO t4 SELECT a+6, 'r'||a FROM t4;
  CREATE INDEX t4b ON t4(b);
  SELECT count(*) FROM t4;
  --match 12
--end
--wait all
SELECT (SELECT count(*) FROM t1) + (SELECT count(*) FROM t2)
     + (SELECT count(*) FROM t3) + (SELECT count(*) FROM t4);
--match 48
SELECT dolt_add('-A');
SELECT length(dolt_commit('-m', 'mp initial')) > 0;
--match 0 1
--task 1
  UPDATE t1 SET b = 'u1_'||a;
  SELECT count(*) FROM t1 WHERE b GLOB 'u1_*';
  --match 12
  PRAGMA integrity_check;
  --match ok
--end
--task 2
  UPDATE t2 SET b = 'u2_'||a;
  SELECT count(*) FROM t2 WHERE b GLOB 'u2_*';
  --match 12
  PRAGMA integrity_check;
  --match ok
--end
--task 3
  UPDATE t3 SET b = 'u3_'||a;
  SELECT count(*) FROM t3 WHERE b GLOB 'u3_*';
  --match 12
  PRAGMA integrity_check;
  --match ok
--end
--task 4
  UPDATE t4 SET b = 'u4_'||a;
  SELECT count(*) FROM t4 WHERE b GLOB 'u4_*';
  --match 12
  PRAGMA integrity_check;
  --match ok
--end
--wait all
SELECT dolt_add('-A');
SELECT length(dolt_commit('-m', 'mp updated')) > 0;
--match 0 1
SELECT count(*) >= 2 FROM dolt_log;
--match 1
PRAGMA integrity_check;
--match ok
EOF

start_all=$(date +%s)

if [ "$SOAK_SECONDS" -eq 0 ]; then
  echo "=== Running mptester multi-process smoke (timeout=${BUSY_TIMEOUT_MS}ms, wall=${WALL_TIMEOUT}s) ==="
  run_mptest "crash01" "$MPTEST_DIR/crash01.test" "$CRASH_REPEAT" "$TMP_ROOT/crash01" ""
  run_mptest "doltlite_mp_vc" "$VC_SCRIPT" "$VC_REPEAT" "$TMP_ROOT/doltlite_mp_vc" ""
  total_s=$(($(date +%s) - start_all))
  echo "OK: mptester smoke passed (${total_s}s)."
  exit 0
fi

echo "=== Running mptester multi-process soak (soak=${SOAK_SECONDS}s, crash_repeat=${CRASH_REPEAT}, vc_repeat=${VC_REPEAT}, timeout=${BUSY_TIMEOUT_MS}ms, wall=${WALL_TIMEOUT}s) ==="
deadline=$((start_all + SOAK_SECONDS))
round=0
crash_runs=0
vc_runs=0
total_checks=0

while :; do
  if [ "$round" -ge 1 ] && [ "$(date +%s)" -ge "$deadline" ]; then
    break
  fi
  round=$((round + 1))

  if ! run_mptest "crash01" "$MPTEST_DIR/crash01.test" "$CRASH_REPEAT" \
       "$TMP_ROOT/round-${round}-crash01" "[r${round}] "; then
    total_s=$(($(date +%s) - start_all))
    echo "ERROR: mptester soak FAILED in crash01 on round ${round} after ${total_checks} checks (${total_s}s)" >&2
    exit 1
  fi
  crash_runs=$((crash_runs + 1))
  total_checks=$((total_checks + LAST_TEST_COUNT))

  if [ "$round" -gt 1 ] && [ "$(date +%s)" -ge "$deadline" ]; then
    elapsed=$(($(date +%s) - start_all))
    echo "=== Round ${round} complete (${elapsed}s/${SOAK_SECONDS}s elapsed, crash01=${crash_runs}, vc=${vc_runs}, checks=${total_checks}) ==="
    break
  fi

  if ! run_mptest "doltlite_mp_vc" "$VC_SCRIPT" "$VC_REPEAT" \
       "$TMP_ROOT/round-${round}-doltlite_mp_vc" "[r${round}] "; then
    total_s=$(($(date +%s) - start_all))
    echo "ERROR: mptester soak FAILED in doltlite_mp_vc on round ${round} after ${total_checks} checks (${total_s}s)" >&2
    exit 1
  fi
  vc_runs=$((vc_runs + 1))
  total_checks=$((total_checks + LAST_TEST_COUNT))

  elapsed=$(($(date +%s) - start_all))
  echo "=== Round ${round} complete (${elapsed}s/${SOAK_SECONDS}s elapsed, crash01=${crash_runs}, vc=${vc_runs}, checks=${total_checks}) ==="
done

total_s=$(($(date +%s) - start_all))
echo "OK: mptester soak passed (${crash_runs} crash01 + ${vc_runs} doltlite_mp_vc runs, ${total_checks} checks across ${round} rounds in ${total_s}s)."
