#!/usr/bin/env bash
# Nightly runner for unbucketed multi-threading, VFS crash-injection, and
# bounded OOM fault-sweep TCL testfixture suites (#6503 Wave 3C).
#
# These suites are intentionally excluded from PR regression buckets because
# they are multi-threaded, slow, or exercise VFS/OOM fault injection, so they
# run nightly here with strict crash/timeout/vacuous/unexpected-failure checks.
#
# Usage:
#   bash test/run_nightly_tcl_extended.sh <testfixture_bin> [test_files...]
#
# Environment variables:
#   TCL_EXTENDED_TIMEOUT  Per-suite timeout in seconds (default: 300)
#   TCL_EXTENDED_JOBS     Parallel worker count (default: 1)
#   DIVERGENCE_FILE       Override path to known_testfixture_divergences.txt
#
# ----------------------------------------------------------------------------
# Audited unbucketed suites NOT included in DEFAULT_SUITES (classified so no
# real engine bug is silently hidden):
#
# A. Architectural / chunk-store incompatibilities (6 suites):
#   - thread005: Requires SQLite shared-cache mode (sqlite3_enable_shared_cache 1)
#     table-level SQLITE_LOCKED semantics; DoltLite uses chunk-store MVCC
#     snapshots rather than shared-cache pager locks.
#   - crash, crash2, crash8, crash9: Target rollback journal files
#     (test.db-journal), PRAGMA journal_mode=PERSIST, exact SQLite B-tree file
#     sizes, or multi-DB atomic commits (ATTACH + cross-DB COMMIT, intentionally
#     unsupported in DoltLite). crash9 additionally spins infinitely because
#     every child exits on unsupported multi-DB atomic commit.
#   - savepoint4: Torn crash during main-file sync may durably recover the
#     committed state because DoltLite's chunk-store commit point is main-file
#     sync (161/165 pass including all integrity checks; 4 layout-dependent
#     rollback assertions differ; covered by doltlite_recover_crash_commit).
#
# B. Real DoltLite OOM / VFS I/O-fault engine bugs (tracked under #6503 Wave 5):
#   - backup_ioerr: sqlite3_backup_step()/finish() swallow injected VFS
#     SQLITE_IOERR errors (::sqlite_io_error_hardhit fires, yet backup_step
#     and backup_finish return SQLITE_OK and sqlite3_errmsg is "not an error").
#   - pagerfault: pagerfault-14a and pagerfault-14c return SQLITE_IOERR
#     ("disk I/O error") instead of SQLITE_NOMEM under persistent OOM during
#     backup; pagerfault-12b returns "database is locked" under persistent OOM
#     during nested SELECT+UPDATE. (pagerfault-3/5 also fail setup on
#     unsupported multi-DB atomic commit.)
#   - malloc3: malloc3-rollback_hook_count fails (12 cases) because
#     sqlite3_rollback_hook is not invoked on OOM-triggered auto-rollback of an
#     explicit transaction; also aborts at line 688 on unsupported multi-DB
#     atomic commit.
#   - malloc: Mostly rollback-journal mismatch (959 errors copying missing
#     test2.db-journal) + multi-DB atomic commit in malloc-9, plus OOM error
#     handling issues (malloc-9.persistent returns "SQL logic error";
#     malloc-13 reports "file is not a database" after crashed 2-file ATTACH).
# ----------------------------------------------------------------------------

set -uo pipefail

TESTFIXTURE_ARG="${1:?Usage: run_nightly_tcl_extended.sh <testfixture_bin> [test_files...]}"
shift 1

ulimit -Sn 1024 2>/dev/null || true

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DIVERGENCE_FILE="${DIVERGENCE_FILE:-$SCRIPT_DIR/known_testfixture_divergences.txt}"
EXT_TIMEOUT="${TCL_EXTENDED_TIMEOUT:-300}"
EXT_JOBS="${TCL_EXTENDED_JOBS:-1}"
TEST_VARIANT="${TESTFIXTURE_VARIANT:-default}"

case "$EXT_JOBS" in
  ''|*[!0-9]*|0)
    echo "ERROR: TCL_EXTENDED_JOBS must be a positive integer: $EXT_JOBS" >&2
    exit 1
    ;;
esac

if [ ! -x "$TESTFIXTURE_ARG" ]; then
  echo "ERROR: testfixture binary not found or not executable: $TESTFIXTURE_ARG" >&2
  exit 1
fi
TESTFIXTURE_DIR="$(cd "$(dirname "$TESTFIXTURE_ARG")" && pwd)"
TESTFIXTURE_BIN="$TESTFIXTURE_DIR/$(basename "$TESTFIXTURE_ARG")"

HOST_OS="$(uname -s 2>/dev/null | tr '[:upper:]' '[:lower:]')"
case "$HOST_OS" in
  linux*) HOST_OS=linux ;;
  darwin*) HOST_OS=darwin ;;
  msys*|mingw*|cygwin*) HOST_OS=windows ;;
esac

if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_CMD="timeout"
elif command -v gtimeout >/dev/null 2>&1; then
  TIMEOUT_CMD="gtimeout"
elif command -v perl >/dev/null 2>&1; then
  TIMEOUT_CMD="perl"
else
  echo "ERROR: timeout, gtimeout, or perl is required" >&2
  exit 1
fi

run_with_timeout() {
  if [ "$TIMEOUT_CMD" != "perl" ]; then
    "$TIMEOUT_CMD" "$1" "${@:2}"
  else
    perl -e '
      use POSIX qw(setpgid);
      my $seconds = shift @ARGV;
      my $pid = fork();
      die "fork failed: $!" unless defined $pid;
      if ($pid == 0) {
        setpgid(0, 0);
        exec @ARGV;
        exit 127;
      }
      $SIG{ALRM} = sub {
        kill "TERM", -$pid;
        select undef, undef, undef, 0.2;
        kill "KILL", -$pid;
        waitpid($pid, 0);
        exit 124;
      };
      alarm $seconds;
      waitpid($pid, 0);
      alarm 0;
      my $status = $?;
      exit(($status & 127) ? 128 + ($status & 127) : $status >> 8);
    ' "$@"
  fi
}

# Reclaimed unbucketed TCL suites verified on Linux GCC 13 with zero crashes,
# zero leaks, and deterministic outcomes:
#   - Multi-threading (7): thread001 thread002 thread003 thread004
#                          thread1 thread2 thread3
#   - VFS xWrite crash injection (1): writecrash
#   - Bounded OOM fault sweep (1): pagerfault2 (568 OOM-transient cases)
DEFAULT_SUITES=(
  thread001
  thread002
  thread003
  thread004
  thread1
  thread2
  thread3
  writecrash
  pagerfault2
)

# Strictly enumerated chunk-store architectural divergences in these unbucketed
# suites (unbucketed suites are not listed in known_testfixture_divergences.txt).
# Never add real engine bugs or crashes here.
is_extended_architectural_divergence() {
  local suite="$1"
  local test_name="$2"
  case "${suite}:${test_name}" in
    # DoltLite chunk store always reports PRAGMA journal_mode = wal rather than
    # rollback-journal DELETE mode; the 250 concurrent thread iterations pass.
    thread3:thread3-1.0) return 0 ;;
    # Asserts raw stock-SQLite B-tree page-file size (1024 * 8268 = 8466432);
    # DoltLite chunk-store file size differs. All 568 OOM fault cases pass.
    pagerfault2:pagerfault2-1-pre1) return 0 ;;
    # thread1-2.* asserts rollback-journal locking where active readers block a
    # concurrent writer with SQLITE_BUSY; DoltLite MVCC snapshots intentionally
    # allow concurrent readers alongside a writer. All thread1-1.* pass.
    thread1:thread1-2.3|thread1:thread1-2.4|thread1:thread1-2.6|thread1:thread1-2.7|thread1:thread1-2.11)
      return 0 ;;
    *) return 1 ;;
  esac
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
  local suite="$1"
  local test_name="$2"
  local expected_specs="$3"
  local spec prefix

  if is_extended_architectural_divergence "$suite" "$test_name"; then
    return 0
  fi

  [ -n "$expected_specs" ] || return 1
  while IFS= read -r spec; do
    [ -z "$spec" ] && continue
    if [[ "$spec" =~ ^(.+)\.\*\{([1-9][0-9]*)\}$ ]]; then
      prefix="${BASH_REMATCH[1]}."
      if [[ "$test_name" == "$prefix"* ]]; then
        return 0
      fi
    elif [ "$test_name" = "$spec" ]; then
      return 0
    fi
  done <<< "$expected_specs"
  return 1
}

has_sanitizer_finding() {
  grep -Eq 'ERROR: (AddressSanitizer|LeakSanitizer|ThreadSanitizer|MemorySanitizer)|SUMMARY: (AddressSanitizer|UndefinedBehaviorSanitizer|ThreadSanitizer|MemorySanitizer)|runtime error:'
}

suite_file_for() {
  local base="$1"
  local candidate
  if [ -f "$SCRIPT_DIR/$base.test" ]; then
    printf '%s\n' "$SCRIPT_DIR/$base.test"
    return 0
  fi
  for candidate in "$SCRIPT_DIR"/../ext/*/test/"$base.test" "$SCRIPT_DIR"/../ext/*/"$base.test"; do
    if [ -f "$candidate" ]; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  return 1
}

TESTS=()
if [ "$#" -gt 0 ]; then
  for arg in "$@"; do
    base="$(basename "$arg" .test)"
    if ! suite_file_for "$base" >/dev/null; then
      echo "ERROR: test suite not found: $arg" >&2
      exit 1
    fi
    TESTS+=("$base")
  done
else
  for base in "${DEFAULT_SUITES[@]}"; do
    if ! suite_file_for "$base" >/dev/null; then
      echo "ERROR: default extended test suite not found: $base" >&2
      exit 1
    fi
    TESTS+=("$base")
  done
fi

if [ "${#TESTS[@]}" -eq 0 ]; then
  echo "ERROR: no test suites selected for tcl-extended" >&2
  exit 1
fi

RESULT_DIR="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-tcl-ext-results.XXXXXX")"
trap 'rm -rf "$RESULT_DIR"' EXIT

run_one_isolated() {
  local idx="$1"
  local test_base="$2"
  local suite_file dir entry status t0 t1
  suite_file="$(suite_file_for "$test_base")"
  dir="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-tcl-ext-work.XXXXXX")"
  for entry in "$TESTFIXTURE_DIR"/*; do
    if [ -f "$entry" ] && [ -x "$entry" ]; then
      ln -s "$entry" "$dir/$(basename "$entry")"
    fi
  done
  t0="$(date +%s)"
  (
    cd "$dir" &&
      run_with_timeout "$EXT_TIMEOUT" ./testfixture "$suite_file"
  ) > "$RESULT_DIR/$idx.out" 2>&1 9<&-
  status=$?
  t1="$(date +%s)"
  rm -rf "$dir"
  echo "$((t1 - t0))" > "$RESULT_DIR/$idx.elapsed"
  echo "$status" > "$RESULT_DIR/$idx.tmp"
  mv "$RESULT_DIR/$idx.tmp" "$RESULT_DIR/$idx.status"
}

if [ "$EXT_JOBS" -gt 1 ]; then
  (
    mkfifo "$RESULT_DIR/slots"
    exec 9<>"$RESULT_DIR/slots"
    for ((i = 0; i < EXT_JOBS; i++)); do echo >&9; done
    idx=0
    for test_base in "${TESTS[@]}"; do
      read -r -u 9
      ( run_one_isolated "$idx" "$test_base"; echo >&9 ) &
      idx=$((idx + 1))
    done
    wait
  ) &
fi

total_suites=0
total_pass=0
total_fail_known=0
total_fail_unexpected=0
total_crashes=0
unexpected_lines=""

idx=0
for test_base in "${TESTS[@]}"; do
  total_suites=$((total_suites + 1))
  if [ "$EXT_JOBS" -gt 1 ]; then
    while [ ! -f "$RESULT_DIR/$idx.status" ]; do sleep 0.2; done
    out="$(cat "$RESULT_DIR/$idx.out")"
    process_status="$(cat "$RESULT_DIR/$idx.status")"
    elapsed="$(cat "$RESULT_DIR/$idx.elapsed" 2>/dev/null || echo "?")"
    rm -f "$RESULT_DIR/$idx.out" "$RESULT_DIR/$idx.status" "$RESULT_DIR/$idx.elapsed"
  else
    run_one_isolated "$idx" "$test_base"
    out="$(cat "$RESULT_DIR/$idx.out")"
    process_status="$(cat "$RESULT_DIR/$idx.status")"
    elapsed="$(cat "$RESULT_DIR/$idx.elapsed" 2>/dev/null || echo "?")"
    rm -f "$RESULT_DIR/$idx.out" "$RESULT_DIR/$idx.status" "$RESULT_DIR/$idx.elapsed"
  fi
  idx=$((idx + 1))

  if printf '%s\n' "$out" | has_sanitizer_finding; then
    echo "SANITIZER (unexpected): [tcl-extended] $test_base (${elapsed}s)"
    echo "$out" | tail -n 40 | sed 's/^/  | /'
    total_crashes=$((total_crashes + 1))
    unexpected_lines="$unexpected_lines"$'\n'"  $test_base: sanitizer finding"
    continue
  fi

  done_line="$(printf '%s\n' "$out" | grep "errors out of" | tail -1 || true)"
  fail_line="$(printf '%s\n' "$out" | grep "^!Failures on these tests:" | tail -1 || true)"

  if [ -z "$done_line" ]; then
    if [ "$process_status" -eq 124 ]; then
      reason="timeout after ${EXT_TIMEOUT}s"
    elif [ "$process_status" -gt 128 ]; then
      reason="signal-$((process_status - 128))"
    else
      reason="exit-$process_status (no summary)"
    fi
    echo "CRASH/TERMINATION (unexpected): [tcl-extended] $test_base ($reason, ${elapsed}s)"
    echo "$out" | tail -n 40 | sed 's/^/  | /'
    total_crashes=$((total_crashes + 1))
    unexpected_lines="$unexpected_lines"$'\n'"  $test_base: $reason"
    continue
  fi

  if [ "$process_status" -ne 0 ] && [ "$process_status" -ne 1 ]; then
    if [ "$process_status" -eq 124 ]; then
      reason="timeout after summary"
    elif [ "$process_status" -gt 128 ]; then
      reason="signal-$((process_status - 128)) after summary"
    else
      reason="exit-$process_status after summary"
    fi
    echo "CRASH/TERMINATION (unexpected): [tcl-extended] $test_base ($reason, ${elapsed}s)"
    echo "$out" | tail -n 40 | sed 's/^/  | /'
    total_crashes=$((total_crashes + 1))
    unexpected_lines="$unexpected_lines"$'\n'"  $test_base: $reason"
    continue
  fi

  total_run="$(printf '%s\n' "$done_line" | awk '{print $5}')"
  total_run="${total_run:-0}"

  # tester.tcl counts its own leak check as 1 test, so <=1 means the suite
  # skipped itself (e.g., run_thread_tests==0).
  if [ "$total_run" -le 1 ]; then
    echo "VACUOUS (unexpected): [tcl-extended] $test_base ran $total_run test(s) (${elapsed}s)"
    total_crashes=$((total_crashes + 1))
    unexpected_lines="$unexpected_lines"$'\n'"  $test_base: ran $total_run test(s)"
    continue
  fi

  expected_specs="$(expected_for "$test_base")"
  n_known=0
  n_unexpected=0
  suite_unexpected=""

  if [ -n "$fail_line" ]; then
    actual_list="$(printf '%s\n' "$fail_line" | sed 's/^!Failures on these tests://' | tr ' ' '\n' | grep -v '^$' || true)"
    while IFS= read -r raw_name; do
      [ -z "$raw_name" ] && continue
      if matches_known_divergence "$test_base" "$raw_name" "$expected_specs"; then
        n_known=$((n_known + 1))
      else
        n_unexpected=$((n_unexpected + 1))
        suite_unexpected="$suite_unexpected"$'\n'"$raw_name"
        unexpected_lines="$unexpected_lines"$'\n'"  $test_base $raw_name"
      fi
    done <<< "$actual_list"
  fi

  n_actual=$((n_known + n_unexpected))
  total_pass=$((total_pass + total_run - n_actual))
  total_fail_known=$((total_fail_known + n_known))
  total_fail_unexpected=$((total_fail_unexpected + n_unexpected))

  if [ "$n_unexpected" -eq 0 ]; then
    if [ "$n_known" -gt 0 ]; then
      echo "OK: [tcl-extended] $test_base ($total_run tests, $n_known architectural divergences, ${elapsed}s)"
    else
      echo "OK: [tcl-extended] $test_base ($total_run tests, ${elapsed}s)"
    fi
  else
    echo "FAIL: [tcl-extended] $test_base — $n_unexpected unexpected failure(s) (${elapsed}s):"
    printf '%s\n' "$suite_unexpected" | grep -v '^$' | sed 's/^/    /'
    echo "  --- last testfixture output ---"
    printf '%s\n' "$out" | tail -n 40 | sed 's/^/  | /'
    echo "  --- end testfixture output ---"
  fi
done

echo
echo "=== Nightly TCL Extended Suites ==="
echo "  suites run:                        $total_suites"
echo "  passing tests:                     $total_pass"
echo "  known/architectural divergences:   $total_fail_known"
echo "  unexpected failures:               $total_fail_unexpected"
echo "  unexpected crashes/timeouts:       $total_crashes"

if [ "$total_fail_unexpected" -gt 0 ] || [ "$total_crashes" -gt 0 ]; then
  echo "  unexpected failure list:$unexpected_lines"
  echo "::error::tcl-extended: $((total_fail_unexpected + total_crashes)) unexpected failure(s)"
  exit 1
fi

exit 0
