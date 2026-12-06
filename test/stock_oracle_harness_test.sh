#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
SUITE_DIR="${1:-$SCRIPT_DIR}"
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
source "$SCRIPT_DIR/lib/stock_oracle_common.sh"
checks=0

check_comparison() {
  local name="$1" want_fail="$2"
  shift 2
  local pass=0 fail=0 nonempty=0 FAILED_NAMES=""
  stock_oracle_assert "$name" "$@" > "$WORK/comparison.log"
  if [ "$fail" -ne "$want_fail" ] || [ "$pass" -ne "$((1-want_fail))" ]; then
    cat "$WORK/comparison.log"
    echo "FAIL: $name (pass=$pass fail=$fail)"
    exit 1
  fi
  checks=$((checks+1))
}

check_comparison matching_rows 0 42 42 0 0
check_comparison different_rows 1 41 42 0 0
check_comparison empty_rows 1 '' '' 0 0
check_comparison expected_empty 0 '' '' 0 0 '' 1
check_comparison unexpected_rows 1 42 42 0 0 '' 1
check_comparison silent_failures 1 '' '' 1 1
check_comparison failed_empty 1 '' '' 1 1 '' 1
check_comparison matching_errors 1 'SQL error' 'SQL error' 1 1
check_comparison expected_error 0 'SQL error' 'SQL error' 1 1 'SQL error'
check_comparison wrong_error 1 'SQL error' 'SQL error' 1 1 'other error'
check_comparison missing_error 1 'SQL error' 'SQL error' 0 0 'SQL error'
check_comparison candidate_failure 1 42 42 1 0
check_comparison reference_failure 1 42 42 0 1
check_comparison matching_crashes 1 'SQL error' 'SQL error' 134 134 'SQL error'
check_comparison launch_failures 1 'SQL error' 'SQL error' 127 127 'SQL error'

check_floor() {
  local name="$1" pass="$2" fail="$3" nonempty="$4" expected="$5"
  local FAILED_NAMES="" rc=0
  stock_oracle_finish > "$WORK/floor.log" || rc=$?
  if [ "$rc" -ne "$expected" ]; then
    cat "$WORK/floor.log"
    echo "FAIL: $name"
    exit 1
  fi
  checks=$((checks+1))
}
check_floor no_cases 0 0 0 1
check_floor only_empty_cases 5 0 0 1
check_floor failed_case 5 1 5 1
check_floor passing_suite 5 0 5 0

for suite in attach dot_commands foreign_keys fts5 generated_columns large_blobs \
             savepoints temp_tables triggers upsert without_rowid; do
  for engine in /usr/bin/true /usr/bin/false "$WORK/missing"; do
    if bash "$SUITE_DIR/oracle_${suite}_test.sh" "$engine" "$engine" \
        > "$WORK/startup.log" 2>&1; then
      echo "FAIL: $suite accepted $engine"
      tail -5 "$WORK/startup.log"
      exit 1
    fi
    checks=$((checks+1))
  done
done

cat > "$WORK/engine" <<'ENGINE'
#!/usr/bin/env bash
if [ "$#" -eq 2 ]; then
  case "$2" in
    "SELECT 'sql-oracle-ready',6*7;") echo 'sql-oracle-ready|42'; exit 0 ;;
    'SELECT sqlite_version();') echo '3.54.0'; exit 0 ;;
    'SELECT doltlite_engine();')
      printf '%s\n' "${oracle_test_engine:-prolly}"
      exit "${oracle_test_engine_rc:-0}" ;;
    'CREATE TABLE x(y); INSERT INTO x VALUES(1);')
      printf 'SQLite format 3\000' > "$1"; exit 0 ;;
  esac
fi
cat >/dev/null
printf '%s' "$oracle_test_output"
exit "$oracle_test_rc"
ENGINE
chmod +x "$WORK/engine"
cp "$WORK/engine" "$WORK/candidate"
cp "$WORK/engine" "$WORK/reference"
ln -s "$WORK/candidate" "$WORK/symlink"
ln "$WORK/candidate" "$WORK/hardlink"

check_binaries() {
  local name="$1" DOLTLITE="$2" SQLITE3="$3" expected="${4-}" rc=0
  sql_oracle_check_binaries "$SCRIPT_DIR" > "$WORK/binaries.log" 2>&1 || rc=$?
  if { [ -z "$expected" ] && [ "$rc" -ne 0 ]; } \
     || { [ -n "$expected" ] && { [ "$rc" -eq 0 ] \
         || ! grep -Fq "$expected" "$WORK/binaries.log"; }; }; then
    cat "$WORK/binaries.log"
    echo "FAIL: $name (rc=$rc)"
    exit 1
  fi
  checks=$((checks+1))
}
check_binaries distinct_engines "$WORK/candidate" "$WORK/reference"
check_binaries same_file "$WORK/candidate" "$WORK/candidate" 'same executable'
check_binaries relative_alias "$WORK/candidate" "$WORK/./candidate" 'same executable'
check_binaries symlink_alias "$WORK/candidate" "$WORK/symlink" 'same executable'
check_binaries hardlink_alias "$WORK/candidate" "$WORK/hardlink" 'same executable'
export oracle_test_engine=sqlite
check_binaries copied_stock "$WORK/candidate" "$WORK/reference" 'not a DoltLite'
export oracle_test_engine='no such function: doltlite_engine' oracle_test_engine_rc=1
check_binaries missing_engine_function "$WORK/candidate" "$WORK/reference" 'not a DoltLite'
export oracle_test_engine=prolly
check_binaries failed_engine_probe "$WORK/candidate" "$WORK/reference" 'not a DoltLite'
unset oracle_test_engine oracle_test_engine_rc
for suite in upsert dot_commands fts5 triggers; do
  for scenario in empty failure crash; do
    export oracle_test_output='' oracle_test_rc=0
    if [ "$scenario" = failure ]; then
      export oracle_test_output='unexpected engine error' oracle_test_rc=1
    elif [ "$scenario" = crash ]; then
      export oracle_test_output='unexpected engine error' oracle_test_rc=134
    fi
    if bash "$SUITE_DIR/oracle_${suite}_test.sh" "$WORK/candidate" "$WORK/reference" \
        > "$WORK/runtime.log" 2>&1; then
      echo "FAIL: $suite accepted runtime $scenario"
      tail -5 "$WORK/runtime.log"
      exit 1
    fi
    if ! grep -q 'FAIL:' "$WORK/runtime.log"; then
      cat "$WORK/runtime.log"
      echo "FAIL: $suite did not reach comparisons"
      exit 1
    fi
    checks=$((checks+1))
  done
done
unset oracle_test_output oracle_test_rc

check_normalize() {
  local name="$1" input="$2" expected="$3" got
  got=$(printf '%b' "$input" | normalize)
  if [ "$got" != "$expected" ]; then
    echo "FAIL: normalize $name: got [$got], want [$expected]"
    exit 1
  fi
  checks=$((checks+1))
}
check_normalize cr_and_spaces '  a\t  b  \r\n' 'a b'
check_normalize runtime_error 'Runtime error near line 1: boom (19)\r\n' 'Error near line 1: boom'
check_normalize prepare_error 'Error: in prepare, no such table: t (1)\n' ' no such table: t'
check_normalize non_numeric_parens 'value (keep)\n' 'value (keep)'

# stock_oracle_setup initializes globals and cleans up TMPROOT on exit.
setup_tmpfile="$WORK/setup_tmproot"
(
  stock_oracle_setup "$WORK/candidate" "$WORK/reference" > "$WORK/setup.log" 2>&1
  [ "$DOLTLITE" = "$WORK/candidate" ]
  [ "$SQLITE3" = "$WORK/reference" ]
  [ -d "$TMPROOT" ]
  [ "$pass" -eq 0 ] && [ "$fail" -eq 0 ] && [ "$nonempty" -eq 0 ] && [ -z "$FAILED_NAMES" ]
  printf '%s' "$TMPROOT" > "$setup_tmpfile"
)
created_tmproot=$(cat "$setup_tmpfile")
if [ -e "$created_tmproot" ]; then
  echo "FAIL: stock_oracle_setup did not remove TMPROOT on exit: $created_tmproot"
  exit 1
fi
checks=$((checks+1))

# stock_oracle_setup falls back to env vars and lets positional args override them.
(
  export DOLTLITE="$WORK/candidate" SQLITE3="$WORK/reference"
  stock_oracle_setup > "$WORK/setup_env.log" 2>&1
  [ "$DOLTLITE" = "$WORK/candidate" ] && [ "$SQLITE3" = "$WORK/reference" ]
)
checks=$((checks+1))
if (
  export DOLTLITE="$WORK/candidate" SQLITE3="$WORK/reference"
  stock_oracle_setup "$WORK/missing" "$WORK/reference" > "$WORK/setup_bad.log" 2>&1
); then
  echo "FAIL: stock_oracle_setup accepted missing positional binary over valid env"
  exit 1
fi
checks=$((checks+1))

# Mock engine that emits distinct outputs/rcs for candidate (/dl/db) vs reference (/sq/db).
cat > "$WORK/split_engine" <<'SPLIT'
#!/usr/bin/env bash
if [ "$#" -eq 2 ]; then
  case "$2" in
    "SELECT 'sql-oracle-ready',6*7;") echo 'sql-oracle-ready|42'; exit 0 ;;
    'SELECT sqlite_version();') echo '3.54.0'; exit 0 ;;
    'SELECT doltlite_engine();') echo 'prolly'; exit 0 ;;
    'CREATE TABLE x(y); INSERT INTO x VALUES(1);')
      printf 'SQLite format 3\000' > "$1"; exit 0 ;;
  esac
fi
cat >/dev/null
case "$1" in
  */dl/db) printf '%b' "$split_dl_out"; exit "${split_dl_rc:-0}" ;;
  */sq/db) printf '%b' "$split_sq_out"; exit "${split_sq_rc:-0}" ;;
esac
exit 2
SPLIT
chmod +x "$WORK/split_engine"
cp "$WORK/split_engine" "$WORK/split_cand"
cp "$WORK/split_engine" "$WORK/split_ref"

# Default oracle(), oracle_error(), oracle_empty() using default normalize().
(
  stock_oracle_setup "$WORK/split_cand" "$WORK/split_ref" > "$WORK/oracle_def.log" 2>&1
  split_dl_out='  hello   world \r\n' split_sq_out='hello world\n' \
    oracle default_match "SELECT 1;"
  split_dl_out='Runtime error near line 1: boom (19)\r\n' split_dl_rc=1 \
    split_sq_out='Error near line 1: boom\n' split_sq_rc=1 \
    oracle_error default_err 'boom' "SELECT 1;"
  split_dl_out='' split_sq_out='' \
    oracle_empty default_empty "SELECT 1;"
  [ "$pass" -eq 3 ] && [ "$fail" -eq 0 ] && [ "$nonempty" -eq 2 ]
  split_dl_out='left\n' split_sq_out='right\n' \
    oracle default_mismatch "SELECT 1;" > "$WORK/oracle_mismatch.log"
  [ "$pass" -eq 3 ] && [ "$fail" -eq 1 ] && [[ "$FAILED_NAMES" == *"default_mismatch"* ]]
)
checks=$((checks+1))

# Overriding normalize() after sourcing stock_oracle_common.sh changes default oracle().
(
  stock_oracle_setup "$WORK/split_cand" "$WORK/split_ref" > "$WORK/override_norm.log" 2>&1
  normalize() { tr -d '\r'; }
  split_dl_out='Runtime error near line 1: boom (19)\r\n' split_dl_rc=1 \
    split_sq_out='Error near line 1: boom\n' split_sq_rc=1 \
    oracle_error overridden_norm_rejects 'boom' "SELECT 1;" > "$WORK/override_norm_fail.log"
  [ "$pass" -eq 0 ] && [ "$fail" -eq 1 ]
  split_dl_out='  exact\r\n' split_sq_out='  exact\n' \
    oracle overridden_norm_matches "SELECT 1;"
  [ "$pass" -eq 1 ] && [ "$fail" -eq 1 ]
)
checks=$((checks+1))

# Overriding oracle() after sourcing stock_oracle_common.sh is honored by callers and oracle_empty.
(
  stock_oracle_setup "$WORK/split_cand" "$WORK/split_ref" > "$WORK/override_oracle.log" 2>&1
  override_seen=""
  oracle() {
    override_seen="$override_seen|$1:$2:${3-}:${4:-0}"
    pass=$((pass+1))
    nonempty=$((nonempty+1))
  }
  oracle custom_case "SQL"
  oracle_empty custom_empty "SQL2"
  [ "$pass" -eq 2 ] && [ "$fail" -eq 0 ]
  [ "$override_seen" = "|custom_case:SQL::0|custom_empty:SQL2::1" ]
)
checks=$((checks+1))

echo "Stock oracle harness: $checks checks passed"
