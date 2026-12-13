#!/usr/bin/env bash
# Run SQLite's test/permutations.test under a named permutation against a
# curated set of DoltLite-supported .test files, matching failures against
# test/known_testfixture_divergences.txt after stripping the permutation prefix.
#
# Usage:
#   bash test/run_testfixture_permutation.sh <perm_name> <testfixture_bin> [test_files...]
#
# Environment variables:
#   PERM_TIMEOUT    Per-file timeout in seconds (default: 180)
#   PERM_JOBS       Parallel worker count (default: 1)
#   DIVERGENCE_FILE Override path to known_testfixture_divergences.txt
#   TERMINATION_FILE Override path to known_testfixture_terminations.txt

set -uo pipefail

PERM="${1:?Usage: run_testfixture_permutation.sh <perm_name> <testfixture_bin> [test_files...]}"
TESTFIXTURE_ARG="${2:?Usage: run_testfixture_permutation.sh <perm_name> <testfixture_bin> [test_files...]}"
shift 2

ulimit -Sn 1024 2>/dev/null || true

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DIVERGENCE_FILE="${DIVERGENCE_FILE:-$SCRIPT_DIR/known_testfixture_divergences.txt}"
TERMINATION_FILE="${TERMINATION_FILE:-$SCRIPT_DIR/known_testfixture_terminations.txt}"
PERM_TIMEOUT="${PERM_TIMEOUT:-180}"
PERM_JOBS="${PERM_JOBS:-1}"
TEST_VARIANT="${TESTFIXTURE_VARIANT:-default}"

case "$PERM_JOBS" in
  ''|*[!0-9]*|0)
    echo "ERROR: PERM_JOBS must be a positive integer: $PERM_JOBS" >&2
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

# Curated default test sets per permutation when no explicit [test_files...] are
# supplied. All entries are DoltLite-bucketed suites; unbucketed ext/session,
# crash*, and ioerr* files are never pulled in implicitly.
default_tests_for_perm() {
  case "$1" in
    no_optimization)
      # Mirrors test/permutations.test's own no_optimization suite (which avoids
      # tests asserting specific EXPLAIN QUERY PLAN optimizer plans) plus
      # DoltLite JSON/SQL suites.
      printf '%s\n' \
        select1 select2 select3 select4 select5 select7 select8 selectA selectC \
        where where2 where3 where4 where5 where6 where7 where8 where9 \
        whereA whereB wherelimit \
        window1 window2 window3 window4 window5 window6 window7 window8 \
        window9 windowA windowB windowC windowD windowE windowerr \
        doltlite_json_diff doltlite_json_merge
      ;;
    utf16)
      # Broad UTF-16-safe SQL, DDL, index, trigger, collation, JSON, and
      # DoltLite suites (mirrors permutations.test's utf16 set plus DoltLite).
      printf '%s\n' \
        alter alter3 analyze analyze3 analyze4 analyze5 \
        bind blob collate1 collate2 collate3 collate4 collate5 collate6 \
        conflict date delete expr fkey1 func \
        index insert insert2 in intpkey join join2 \
        lastinsert laststmtchanges limit main memdb minmax \
        misc1 misc2 misc3 notnull null quote rowid \
        select1 select2 select3 select4 select5 select6 sort \
        subquery subselect table temptable \
        trigger1 trigger2 trigger3 trigger4 types types2 unique update \
        view where with1 with2 json101 json102 \
        doltlite_json_diff doltlite_json_merge
      ;;
    memsys5)
      # Fixed 25MB power-of-2 heap (sqlite3_config_heap 25000000 64); omit
      # with1 and table whose large-DDL / 200-term-FROM cases exhaust the 25MB
      # arena alongside DoltLite's in-heap chunk cache (same rationale as
      # upstream permutations.test excluding bigrow/limit/zeroblob).
      printf '%s\n' \
        select1 select2 select3 select4 select5 select6 select7 select8 \
        join join2 join3 join4 where where2 where3 where4 where5 \
        index index2 index3 insert insert2 insert3 delete delete2 update \
        trigger1 trigger2 trigger3 subquery subquery2 subselect \
        with2 with3 window1 window2 window3 \
        alter alter2 alter3 view \
        trans rollback savepoint conflict distinct distinctagg \
        orderby1 orderby2 orderby3 groupby \
        collate1 collate2 collate3 fkey1 fkey2 \
        without_rowid1 without_rowid2 without_rowid3 \
        json101 json102 json103 \
        doltlite_json_diff doltlite_json_merge
      ;;
    *)
      # Broad cross-section of core SQL, DDL, DML, joins, subqueries, CTEs,
      # window functions, triggers, transactions, WITHOUT ROWID, JSON, and
      # DoltLite suites for prepare, nolookaside, memsys5, fullmutex,
      # sorterref, singlethread, multithread, nomutex, mmap, etc.
      printf '%s\n' \
        select1 select2 select3 select4 select5 select6 select7 select8 \
        join join2 join3 join4 where where2 where3 where4 where5 \
        index index2 index3 insert insert2 insert3 delete delete2 update \
        trigger1 trigger2 trigger3 subquery subquery2 subselect \
        with1 with2 with3 window1 window2 window3 \
        alter alter2 alter3 table view \
        trans rollback savepoint conflict distinct distinctagg \
        orderby1 orderby2 orderby3 groupby \
        collate1 collate2 collate3 fkey1 fkey2 \
        without_rowid1 without_rowid2 without_rowid3 \
        json101 json102 json103 \
        doltlite_json_diff doltlite_json_merge
      ;;
  esac
}

# Legitimate permutation-specific test divergences that do not occur in default
# mode and therefore are not in known_testfixture_divergences.txt.
is_perm_specific_expected() {
  local perm="$1"
  local suite="$2"
  local stripped="$3"
  case "${perm}:${suite}:${stripped}" in
    # PRAGMA writable_schema=1 rootpage-swap corruption test; with optimizations
    # disabled the query performs a full table scan instead of probing the
    # corrupted index rootpage, and DoltLite canonicalizes schema rootpages.
    no_optimization:where:where-25.1) return 0 ;;
    # Upstream where7.test explicitly branches for [permutation]=="no_optimization"
    # and asserts SQLite's double-counted change count (3) when OR-union dedup is
    # disabled; DoltLite's prolly delete reports the exact deleted row count (2).
    no_optimization:where7:where7-1.1.1-noopt) return 0 ;;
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

strip_perm_prefix() {
  local name="$1"
  local p
  # Try permutation-specific prefixes first (permutations.test defaults to
  # "${perm}." and also defines short prefixes like "mm-" for mmap).
  for p in \
    "${PERM}." \
    "${PERM}-" \
    "no_optimization." \
    "noopt-" \
    "mm-" \
    "utf16." \
    "utf16-" \
    "memsys5." \
    "memsys5-" \
    "nolookaside." \
    "nolookaside-" \
    "prepare." \
    "prepare-" \
    "no_mutex_try." \
    "nomutextry-" \
    "fullmutex." \
    "fullmutex-" \
    "singlethread." \
    "multithread." \
    "nomutex." \
    "memsubsys1." \
    "memsubsys2."; do
    if [[ "$name" == "$p"* ]]; then
      printf '%s\n' "${name#"$p"}"
      return 0
    fi
  done
  printf '%s\n' "$name"
}

matches_known_divergence() {
  local suite="$1"
  local stripped="$2"
  local expected_specs="$3"
  local spec prefix

  if is_perm_specific_expected "$PERM" "$suite" "$stripped"; then
    return 0
  fi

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

has_sanitizer_finding() {
  grep -Eq 'ERROR: (AddressSanitizer|LeakSanitizer|ThreadSanitizer|MemorySanitizer)|SUMMARY: (AddressSanitizer|UndefinedBehaviorSanitizer|ThreadSanitizer|MemorySanitizer)|runtime error:'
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

# Resolve test list (strip optional .test suffix). Explicit CLI arguments must
# resolve to real .test files so typos cannot silently run 0 tests.
TESTS=()
if [ "$#" -gt 0 ]; then
  for arg in "$@"; do
    base="$(basename "$arg" .test)"
    if ! suite_exists "$base"; then
      echo "ERROR: test suite not found: $arg" >&2
      exit 1
    fi
    TESTS+=("$base")
  done
else
  while IFS= read -r base; do
    [ -z "$base" ] && continue
    if suite_exists "$base"; then
      TESTS+=("$base")
    fi
  done < <(default_tests_for_perm "$PERM")
fi

if [ "${#TESTS[@]}" -eq 0 ]; then
  echo "ERROR: no test files selected for permutation '$PERM'" >&2
  exit 1
fi

RESULT_DIR="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-perm-results.XXXXXX")"
trap 'rm -rf "$RESULT_DIR"' EXIT

run_one_isolated() {
  local idx="$1"
  local test_base="$2"
  local dir entry status
  dir="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-perm-work.XXXXXX")"
  for entry in "$TESTFIXTURE_DIR"/*; do
    if [ -f "$entry" ] && [ -x "$entry" ]; then
      ln -s "$entry" "$dir/$(basename "$entry")"
    fi
  done
  (
    cd "$dir" &&
      run_with_timeout "$PERM_TIMEOUT" ./testfixture "$SCRIPT_DIR/permutations.test" "$PERM" "${test_base}.test"
  ) > "$RESULT_DIR/$idx.out" 2>&1 9<&-
  status=$?
  rm -rf "$dir"
  echo "$status" > "$RESULT_DIR/$idx.tmp"
  mv "$RESULT_DIR/$idx.tmp" "$RESULT_DIR/$idx.status"
}

if [ "$PERM_JOBS" -gt 1 ]; then
  (
    mkfifo "$RESULT_DIR/slots"
    exec 9<>"$RESULT_DIR/slots"
    for ((i = 0; i < PERM_JOBS; i++)); do echo >&9; done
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
  if [ "$PERM_JOBS" -gt 1 ]; then
    while [ ! -f "$RESULT_DIR/$idx.status" ]; do sleep 0.2; done
    out="$(cat "$RESULT_DIR/$idx.out")"
    process_status="$(cat "$RESULT_DIR/$idx.status")"
    rm -f "$RESULT_DIR/$idx.out" "$RESULT_DIR/$idx.status"
  else
    run_one_isolated "$idx" "$test_base"
    out="$(cat "$RESULT_DIR/$idx.out")"
    process_status="$(cat "$RESULT_DIR/$idx.status")"
    rm -f "$RESULT_DIR/$idx.out" "$RESULT_DIR/$idx.status"
  fi
  idx=$((idx + 1))

  if printf '%s\n' "$out" | has_sanitizer_finding; then
    echo "SANITIZER (unexpected): [$PERM] $test_base"
    echo "$out" | tail -n 40 | sed 's/^/  | /'
    total_crashes=$((total_crashes + 1))
    unexpected_lines="$unexpected_lines"$'\n'"  $test_base: sanitizer finding"
    continue
  fi

  done_line="$(printf '%s\n' "$out" | grep "errors out of" | tail -1 || true)"
  fail_line="$(printf '%s\n' "$out" | grep "^!Failures on these tests:" | tail -1 || true)"

  if [ -z "$done_line" ]; then
    if [ "$process_status" -eq 124 ]; then
      reason="timeout after ${PERM_TIMEOUT}s"
    elif [ "$process_status" -gt 128 ]; then
      reason="signal-$((process_status - 128))"
    else
      reason="exit-$process_status (no summary)"
    fi
    echo "CRASH/TERMINATION (unexpected): [$PERM] $test_base ($reason)"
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
    echo "CRASH/TERMINATION (unexpected): [$PERM] $test_base ($reason)"
    echo "$out" | tail -n 40 | sed 's/^/  | /'
    total_crashes=$((total_crashes + 1))
    unexpected_lines="$unexpected_lines"$'\n'"  $test_base: $reason"
    continue
  fi

  total_run="$(printf '%s\n' "$done_line" | awk '{print $5}')"
  total_run="${total_run:-0}"

  if [ "$total_run" -eq 0 ]; then
    echo "VACUOUS (unexpected): [$PERM] $test_base ran 0 tests"
    total_crashes=$((total_crashes + 1))
    unexpected_lines="$unexpected_lines"$'\n'"  $test_base: ran 0 tests"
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
      stripped="$(strip_perm_prefix "$raw_name")"
      if matches_known_divergence "$test_base" "$stripped" "$expected_specs"; then
        n_known=$((n_known + 1))
      else
        n_unexpected=$((n_unexpected + 1))
        suite_unexpected="$suite_unexpected"$'\n'"$raw_name (stripped: $stripped)"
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
      echo "OK: [$PERM] $test_base ($total_run tests, $n_known known divergences)"
    else
      echo "OK: [$PERM] $test_base ($total_run tests)"
    fi
  else
    echo "FAIL: [$PERM] $test_base — $n_unexpected unexpected failure(s):"
    printf '%s\n' "$suite_unexpected" | grep -v '^$' | sed 's/^/    /'
    echo "  --- last testfixture output ---"
    printf '%s\n' "$out" | tail -n 40 | sed 's/^/  | /'
    echo "  --- end testfixture output ---"
  fi
done

echo
echo "=== Permutation: $PERM ==="
echo "  suites run:                        $total_suites"
echo "  passing tests:                     $total_pass"
echo "  known divergences (matched):       $total_fail_known"
echo "  unexpected failures:               $total_fail_unexpected"
echo "  unexpected crashes/timeouts:       $total_crashes"

if [ "$total_fail_unexpected" -gt 0 ] || [ "$total_crashes" -gt 0 ]; then
  echo "  unexpected failure list:$unexpected_lines"
  echo "::error::permutation $PERM: $((total_fail_unexpected + total_crashes)) unexpected failure(s)"
  exit 1
fi

exit 0
