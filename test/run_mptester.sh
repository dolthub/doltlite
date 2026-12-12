#!/usr/bin/env bash
# Curated DoltLite smoke runner for SQLite's multi-process mptester harness.
#
# Usage:
#   bash test/run_mptester.sh <mptester-binary> [mptest-dir]
#
# Environment variables:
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

if [ $# -lt 1 ]; then
  echo "Usage: $0 <mptester-binary> [mptest-dir]" >&2
  exit 2
fi

BIN_ARG="$1"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
MPTEST_DIR_ARG="${2:-$REPO_ROOT/mptest}"

if [ ! -x "$BIN_ARG" ]; then
  echo "ERROR: mptester binary not executable: $BIN_ARG" >&2
  exit 2
fi
if [ ! -f "$MPTEST_DIR_ARG/crash01.test" ]; then
  echo "ERROR: missing $MPTEST_DIR_ARG/crash01.test" >&2
  exit 2
fi

BIN="$(cd "$(dirname "$BIN_ARG")" && pwd)/$(basename "$BIN_ARG")"
MPTEST_DIR="$(cd "$MPTEST_DIR_ARG" && pwd)"
CRASH_REPEAT="${MPTEST_CRASH_REPEAT:-5}"
VC_REPEAT="${MPTEST_VC_REPEAT:-3}"
BUSY_TIMEOUT_MS="${MPTEST_TIMEOUT_MS:-30000}"
WALL_TIMEOUT="${MPTEST_WALL_TIMEOUT:-120}"

TMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-mptester.XXXXXX")"
cleanup() {
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

TIMEOUT_CMD=()
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_CMD=(timeout "$WALL_TIMEOUT")
fi

run_mptest() {
  local label="$1"
  local script_path="$2"
  local repeat="$3"
  local workdir="$TMP_ROOT/$label"
  local logfile="$workdir/output.log"
  local start_s end_s dur_s rc summary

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
    echo "FAIL: mptester $label (rc=$rc, ${dur_s}s)" >&2
    cat "$logfile" >&2
    return 1
  fi
  echo "PASS: mptester $label (${dur_s}s) - $summary"
}

echo "=== Running mptester multi-process smoke (timeout=${BUSY_TIMEOUT_MS}ms, wall=${WALL_TIMEOUT}s) ==="
start_all=$(date +%s)

run_mptest "crash01" "$MPTEST_DIR/crash01.test" "$CRASH_REPEAT"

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

run_mptest "doltlite_mp_vc" "$VC_SCRIPT" "$VC_REPEAT"

total_s=$(($(date +%s) - start_all))
echo "OK: mptester smoke passed (${total_s}s)."
