#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
source "$SCRIPT_DIR/lib/vc_oracle_common.sh"
VC_PINNED_VERSION=$(tr -d '[:space:]' < "$SCRIPT_DIR/../.dolt-oracle-version")
export VC_PINNED_VERSION
VC_HARNESS_DIR=$(mktemp -d)
trap 'rm -rf "$VC_HARNESS_DIR"' EXIT
vc_oracle_init_execution "$VC_HARNESS_DIR"
export VC_HARNESS_DIR
mkdir -p "$VC_HARNESS_DIR/bin dir" "$VC_HARNESS_DIR/repo"

cat > "$VC_HARNESS_DIR/bin dir/reference" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  version) echo "dolt version ${VC_DOLT_VERSION:-${VC_PINNED_VERSION#v}}"; exit "${VC_VERSION_RC:-0}" ;;
  init) stage=init; rc=23 ;;
  sql)
    if [ "${2:-}" = -r ]; then
      stage=query; rc=25
    else
      stage=setup; rc=24
      cat >/dev/null
    fi
    ;;
  *) exit 99 ;;
esac
printf '%s\n' "$stage" >> "$VC_HARNESS_DIR/trace"
if [ "${VC_FAIL_STAGE:-}" = "$stage" ]; then
  echo "$stage failure detail" >&2
  printf 'result\nrow\n'
  exit "$rc"
fi
if [ "$stage" = query ]; then printf 'result\nrow\n'; fi
STUB
cat > "$VC_HARNESS_DIR/candidate" <<'STUB'
#!/usr/bin/env bash
cat >/dev/null
if [ "${VC_FAIL_STAGE:-}" = candidate ]; then
  echo 'candidate failure detail' >&2
  exit 26
fi
STUB
chmod +x "$VC_HARNESS_DIR/bin dir/reference" "$VC_HARNESS_DIR/candidate"
checks=0

check() {
  if ! "$@"; then
    echo "FAIL: $*" >&2
    exit 1
  fi
  checks=$((checks+1))
}

absolute="$VC_HARNESS_DIR/bin dir/reference"
check vc_oracle_check_dolt_version "$absolute"
for version in 0.0.0 invalid; do
  if VC_DOLT_VERSION="$version" vc_oracle_check_dolt_version "$absolute" 2>"$VC_HARNESS_DIR/version.err"; then
    echo "FAIL: mismatched oracle version accepted" >&2
    exit 1
  fi
  check grep -q "expected $VC_PINNED_VERSION" "$VC_HARNESS_DIR/version.err"
done
if VC_VERSION_RC=23 vc_oracle_check_dolt_version "$absolute" 2>"$VC_HARNESS_DIR/version.err"; then
  echo "FAIL: failed version command accepted" >&2
  exit 1
fi
check grep -q 'cannot read Dolt oracle version' "$VC_HARNESS_DIR/version.err"

resolved=$(vc_oracle_resolve_binary "$absolute")
check test "$resolved" = "$absolute"
resolved=$(cd "$VC_HARNESS_DIR" && vc_oracle_resolve_binary './bin dir/reference')
check test "$resolved" = "$VC_HARNESS_DIR/./bin dir/reference"
DOLT="$resolved"
resolved=$(PATH="$VC_HARNESS_DIR/bin dir:$PATH" vc_oracle_resolve_binary reference)
check test "$resolved" = "$absolute"
resolved=$(cd "$VC_HARNESS_DIR" && PATH="bin dir:$PATH" vc_oracle_resolve_binary reference)
check test "$resolved" = "$absolute"
if vc_oracle_resolve_binary "$VC_HARNESS_DIR/missing" > "$VC_HARNESS_DIR/out" 2> "$VC_HARNESS_DIR/err"; then
  echo 'FAIL: missing binary accepted' >&2
  exit 1
fi
check grep -q 'ERROR: not executable:' "$VC_HARNESS_DIR/err"

vc_oracle_run_dolt_setup_query "$VC_HARNESS_DIR/repo" "$VC_HARNESS_DIR/out" \
  "$VC_HARNESS_DIR/err" 'CREATE TABLE t(id INT PRIMARY KEY);' 'SELECT * FROM t;'
check test "$(cat "$VC_HARNESS_DIR/trace")" = $'init\nsetup\nquery'
check test "$(cat "$VC_HARNESS_DIR/out")" = $'result\nrow'
check test ! -s "$VC_HARNESS_DIR/err"

for stage in init setup query; do
  export VC_FAIL_STAGE="$stage"
  : > "$VC_HARNESS_DIR/trace"
  rc=0
  vc_oracle_run_dolt_setup_query "$VC_HARNESS_DIR/repo" "$VC_HARNESS_DIR/out" \
    "$VC_HARNESS_DIR/err" 'CREATE TABLE t(id INT PRIMARY KEY);' 'SELECT * FROM t;' || rc=$?
  case "$stage" in
    init) expected_rc=23; expected_trace=init ;;
    setup) expected_rc=24; expected_trace=$'init\nsetup' ;;
    query) expected_rc=25; expected_trace=$'init\nsetup\nquery' ;;
  esac
  check test "$rc" = "$expected_rc"
  check test "$(cat "$VC_HARNESS_DIR/trace")" = "$expected_trace"
  check grep -qx "$stage failure detail" "$VC_HARNESS_DIR/err"
  if [ "$stage" != query ]; then check test ! -s "$VC_HARNESS_DIR/out"; fi

  if bash "$SCRIPT_DIR/vc_oracle_status_test.sh" "$VC_HARNESS_DIR/candidate" \
      "$absolute" > "$VC_HARNESS_DIR/suite.log" 2>&1; then
    echo "FAIL: status suite accepted $stage failure" >&2
    exit 1
  fi
  check grep -q "FAIL: empty_fresh_db (execution failed: doltlite rc=0, dolt rc=$expected_rc)" "$VC_HARNESS_DIR/suite.log"
  check grep -q "$stage failure detail" "$VC_HARNESS_DIR/suite.log"
  check grep -qx '__SUITE_COMPLETE__' "$VC_HARNESS_DIR/suite.log"
done

export VC_FAIL_STAGE=candidate
if bash "$SCRIPT_DIR/vc_oracle_status_test.sh" "$VC_HARNESS_DIR/candidate" \
    "$absolute" > "$VC_HARNESS_DIR/suite.log" 2>&1; then
  echo 'FAIL: status suite accepted candidate failure' >&2
  exit 1
fi
check grep -q 'FAIL: empty_fresh_db (execution failed: doltlite rc=26, dolt rc=0)' "$VC_HARNESS_DIR/suite.log"
check grep -q 'candidate failure detail' "$VC_HARNESS_DIR/suite.log"

# Pass floor and separator-empty comparisons.
pass=0; fail=0; nonempty=0; compared=0; FAILED_NAMES=""
if vc_oracle_finish > "$VC_HARNESS_DIR/floor.log" 2>&1; then
  echo 'FAIL: empty suite accepted by vc_oracle_finish' >&2
  exit 1
fi
check grep -q 'suite needs passing' "$VC_HARNESS_DIR/floor.log"

pass=0; fail=0; nonempty=0; compared=0; FAILED_NAMES=""
vc_oracle_assert_match 'pipe_empty' '|' '|' > "$VC_HARNESS_DIR/pipe.log" || true
check test "$fail" = 1
check test "$pass" = 0
check grep -q 'both sides empty' "$VC_HARNESS_DIR/pipe.log"

pass=0; fail=0; nonempty=0; compared=0; FAILED_NAMES=""
vc_oracle_assert_match 'real_row' '1' '1' > "$VC_HARNESS_DIR/row.log"
check test "$pass" = 1
check test "$nonempty" = 1
if ! vc_oracle_finish > "$VC_HARNESS_DIR/okfloor.log" 2>&1; then
  echo 'FAIL: nonempty suite rejected by vc_oracle_finish' >&2
  exit 1
fi

cat > "$VC_HARNESS_DIR/false-reference" <<'STUB'
#!/usr/bin/env bash
if [ "$1" = version ]; then echo "dolt version ${VC_PINNED_VERSION#v}"; exit 0; fi
exit 1
STUB
chmod +x "$VC_HARNESS_DIR/false-reference"

# Sabotaged engines must not report success. /usr/bin/false used to make
# vc_oracle_clean_test.sh print 11 passed / 0 failed.
if bash "$SCRIPT_DIR/vc_oracle_clean_test.sh" /usr/bin/false "$VC_HARNESS_DIR/false-reference" \
    > "$VC_HARNESS_DIR/clean_false.log" 2>&1; then
  echo 'FAIL: clean oracle accepted /usr/bin/false' >&2
  tail -10 "$VC_HARNESS_DIR/clean_false.log" >&2
  exit 1
fi
check grep -q 'FAIL:' "$VC_HARNESS_DIR/clean_false.log"

# Representative sweep: the full matrix is too large for lint. The floor
# plus these suites cover empty/separator matches and startup probes.
for base in vc_oracle_clean_test.sh vc_oracle_status_test.sh \
            vc_oracle_commit_test.sh vc_oracle_branch_test.sh \
            vc_oracle_add_test.sh vc_oracle_docs_test.sh; do
  if bash "$SCRIPT_DIR/$base" /usr/bin/false "$VC_HARNESS_DIR/false-reference" \
      > "$VC_HARNESS_DIR/sabotage.log" 2>&1; then
    echo "FAIL: $base accepted /usr/bin/false" >&2
    tail -8 "$VC_HARNESS_DIR/sabotage.log" >&2
    exit 1
  fi
  checks=$((checks+1))
done

cat > "$VC_HARNESS_DIR/branch-candidate" <<'STUB'
#!/usr/bin/env bash
cat >/dev/null
if [ "${VC_MERGED_STREAMS:-}" = 1 ]; then
  echo 'stdout first'
  echo 'stderr second' >&2
  echo 'stdout third'
  exit 0
fi
case "$1" in
  */checkout_feature/*) branch=feature ;;
  */checkout_create_branch/*) branch=new_branch ;;
  *) branch=main ;;
esac
printf '%s\n' "$branch"
echo 'candidate session diagnostic' >&2
exit "${VC_SESSION_RC:-0}"
STUB
cat > "$VC_HARNESS_DIR/branch-reference" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  version) echo "dolt version ${VC_PINNED_VERSION#v}"; exit 0 ;;
  init) exit 0 ;;
esac
cat >/dev/null
case "$PWD" in
  */checkout_feature/*) branch=feature ;;
  */checkout_create_branch/*) branch=new_branch ;;
  *) branch=main ;;
esac
printf 'active_branch()\n%s\n' "$branch"
STUB
chmod +x "$VC_HARNESS_DIR/branch-candidate" "$VC_HARNESS_DIR/branch-reference"

bash "$SCRIPT_DIR/vc_oracle_active_branch_test.sh" "$VC_HARNESS_DIR/branch-candidate" \
  "$VC_HARNESS_DIR/branch-reference" > "$VC_HARNESS_DIR/branch.log" 2>&1
check grep -q 'Results: 4 passed, 0 failed' "$VC_HARNESS_DIR/branch.log"
for rc in 1 139; do
  if VC_SESSION_RC="$rc" bash "$SCRIPT_DIR/vc_oracle_active_branch_test.sh" \
      "$VC_HARNESS_DIR/branch-candidate" "$VC_HARNESS_DIR/branch-reference" \
      > "$VC_HARNESS_DIR/branch.log" 2>&1; then
    echo "FAIL: active-branch suite accepted valid output with exit $rc" >&2
    exit 1
  fi
  check grep -q "doltlite rc=$rc, expected success" "$VC_HARNESS_DIR/branch.log"
  check grep -q 'candidate session diagnostic' "$VC_HARNESS_DIR/branch.log"
  check grep -qx '__SUITE_COMPLETE__' "$VC_HARNESS_DIR/branch.log"
done

DOLTLITE="$VC_HARNESS_DIR/branch-candidate"
for expectation in --success --expect-error --allow-error; do
  for rc in 0 1 127 128 139 143; do
    pass=1; fail=0; compared=0; nonempty=0; FAILED_NAMES=""
    export VC_SESSION_RC="$rc"
    output=$(printf 'SELECT 1;\n' | vc_oracle_run_doltlite "$expectation" "$VC_HARNESS_DIR/db" \
      2>/dev/null | tail -1) || true
    check test "$output" = main
    expected_fail=0
    if [ "$rc" -ge 128 ] \
       || { [ "$expectation" = --success ] && [ "$rc" -ne 0 ]; } \
       || { [ "$expectation" = --expect-error ] && [ "$rc" -eq 0 ]; }; then
      expected_fail=1
    fi
    finish_rc=0
    vc_oracle_finish > "$VC_HARNESS_DIR/execution.log" || finish_rc=$?
    check test "$finish_rc" = "$expected_fail"
    if [ "$expected_fail" -eq 1 ]; then
      check grep -q "doltlite rc=$rc" "$VC_HARNESS_DIR/execution.log"
      check grep -q 'candidate session diagnostic' "$VC_HARNESS_DIR/execution.log"
    fi
  done
done
unset VC_SESSION_RC

pass=1; fail=0; FAILED_NAMES=""
rc=0
VC_SESSION_RC=1 VC_ORACLE_EXPECTATION=error vc_oracle_run_doltlite_script \
  "$VC_HARNESS_DIR/checkout_feature/db" "$VC_HARNESS_DIR/scoped.out" \
  "$VC_HARNESS_DIR/scoped.err" 'SELECT active_branch();' || rc=$?
check test "$rc" = 1
check test "$(cat "$VC_HARNESS_DIR/scoped.out")" = feature
vc_oracle_finish > "$VC_HARNESS_DIR/scoped.log"
check test "$fail" = 0

pass=1; fail=0; FAILED_NAMES=""
VC_SESSION_RC=1 VC_ORACLE_EXPECTATION=allow-error vc_oracle_run_doltlite --success \
  "$VC_HARNESS_DIR/setup-db" </dev/null >/dev/null 2>/dev/null || true
if vc_oracle_finish > "$VC_HARNESS_DIR/strict.log"; then
  echo 'FAIL: explicit success mode inherited an error expectation' >&2
  exit 1
fi
check grep -q 'expected success' "$VC_HARNESS_DIR/strict.log"

for attempt in 1 2 3; do
  VC_MERGED_STREAMS=1 vc_oracle_run_doltlite "$VC_HARNESS_DIR/order-db" \
    </dev/null > "$VC_HARNESS_DIR/merged.out" 2>&1
  check test "$(cat "$VC_HARNESS_DIR/merged.out")" = $'stdout first\nstderr second\nstdout third'
done

pass=1; fail=0; FAILED_NAMES=""
VC_SESSION_RC=139 vc_oracle_run_doltlite "$VC_HARNESS_DIR/setup-db" \
  </dev/null >/dev/null 2>/dev/null || true
if vc_oracle_finish > "$VC_HARNESS_DIR/setup.log"; then
  echo 'FAIL: discarded setup status accepted' >&2
  exit 1
fi
check grep -q 'setup-db' "$VC_HARNESS_DIR/setup.log"

for runner in vc_oracle_run_dolt_script vc_oracle_run_dolt_script_for_error; do
  export VC_FAIL_STAGE=init
  : > "$VC_HARNESS_DIR/trace"
  printf 'stale output\n' > "$VC_HARNESS_DIR/out"
  rc=0
  "$runner" "$VC_HARNESS_DIR/repo" "$VC_HARNESS_DIR/out" \
    "$VC_HARNESS_DIR/err" 'SELECT 1;' || rc=$?
  check test "$rc" = 23
  check test "$(cat "$VC_HARNESS_DIR/trace")" = init
  check grep -qx 'init failure detail' "$VC_HARNESS_DIR/err"
  check test ! -s "$VC_HARNESS_DIR/out"
done
unset VC_FAIL_STAGE

for scenario in setup_both setup_candidate setup_reference setup_and_target \
                target_both target_missing unlocated crash conflicted conflict_missing \
                wrong_target_class; do
  if ! (
    vc_oracle_run_doltlite_script() {
      printf '%s\n' "$dl_output" > "$2"
      printf '%s\n' "$dl_error" > "$3"
      return "$candidate_rc"
    }
    vc_oracle_run_dolt_script_for_error() {
      printf '%s\n' "$dt_output" > "$2"
      printf '%s\n' "$dt_error" > "$3"
      return "$reference_rc"
    }
    TMPROOT="$VC_HARNESS_DIR/target-errors"
    pass=0; fail=0; FAILED_NAMES=""
    sql=$'SELECT 1;\nSELECT 2;'
    candidate_rc=1; reference_rc=1
    dl_output=""; dt_output=""
    dl_error='Error near line 2: target failure'
    dt_error='error on line 2 for query SELECT 2: target failure'
    mode=""; pattern=""
    expected=0
    case "$scenario" in
      setup_both) dl_error='Error near line 1: setup failure'; dt_error='error on line 1 for query SELECT 1: setup failure' ;;
      setup_candidate) dl_error='Error near line 1: setup failure' ;;
      setup_reference) dt_error='error on line 1 for query SELECT 1: setup failure' ;;
      setup_and_target) dl_error=$'Error near line 1: setup failure\nError near line 2: target failure' ;;
      target_both) expected=1 ;;
      target_missing) candidate_rc=0; dl_error="" ;;
      unlocated) dl_error='startup failure' ;;
      crash) candidate_rc=139 ;;
      conflicted|conflict_missing|wrong_target_class)
        sql=$'BEGIN;\nSELECT dolt_merge(\'feature\');\nSELECT \'VC_ORACLE_CONFLICTS\', COUNT(*) FROM dolt_conflicts;\nSELECT dolt_commit(\'-m\',\'conflict\');'
        dl_error=$'Error near line 2: Merge has 1 conflict(s). Resolve and then commit with dolt_commit.\nError near line 4: cannot commit: unresolved merge conflicts'
        dt_error="error on line 4 for query CALL dolt_commit('-m','conflict'): the table(s) t are in conflict"
        dl_output='VC_ORACLE_CONFLICTS|1'; dt_output='VC_ORACLE_CONFLICTS,1'
        mode=--conflicted-setup
        pattern='unresolved merge conflicts|are in conflict'
        case "$scenario" in
          conflicted) expected=1 ;;
          conflict_missing) dl_output='VC_ORACLE_CONFLICTS|0' ;;
          wrong_target_class) dt_error='error on line 4 for query CALL dolt_commit: nothing to commit' ;;
        esac
        ;;
    esac
    vc_oracle_error "$scenario" "$sql" "$mode" "$pattern" \
      > "$VC_HARNESS_DIR/target-errors.log" || true
    [ "$pass" -eq "$expected" ] && [ "$fail" -eq $((1-expected)) ]
  ); then
    echo "FAIL: vc_oracle_error accepted or rejected the wrong statement: $scenario" >&2
    cat "$VC_HARNESS_DIR/target-errors.log" >&2
    exit 1
  fi
  checks=$((checks+1))
done

cat > "$VC_HARNESS_DIR/join-candidate" <<'STUB'
#!/usr/bin/env bash
cat >/dev/null
printf 'R|match\n'
STUB
cat > "$VC_HARNESS_DIR/join-reference" <<'STUB'
#!/usr/bin/env bash
case "$1" in
  version) printf 'dolt version %s\n' "${VC_PINNED_VERSION#v}" ;;
  init) exit 0 ;;
  sql) cat >/dev/null; printf 'R|match\n'; echo 'reference failed after printing a row' >&2; exit 25 ;;
esac
STUB
chmod +x "$VC_HARNESS_DIR/join-candidate" "$VC_HARNESS_DIR/join-reference"
if bash "$SCRIPT_DIR/vc_oracle_read_table_joins_test.sh" \
    "$VC_HARNESS_DIR/join-candidate" "$VC_HARNESS_DIR/join-reference" \
    > "$VC_HARNESS_DIR/joins.log" 2>&1; then
  echo 'FAIL: matching join rows hid the reference engine failure' >&2
  exit 1
fi
check grep -q 'dolt rc=25' "$VC_HARNESS_DIR/joins.log"
check grep -q 'reference failed after printing a row' "$VC_HARNESS_DIR/joins.log"
check grep -qx '__SUITE_COMPLETE__' "$VC_HARNESS_DIR/joins.log"

# vc_oracle_setup unit tests: positional args, env vars, $TMPDIR placement +
# trailing slash normalization, normal & early-exit cleanup (including read-only
# files), vc_oracle_on_exit, --no-dolt, --optional-dolt, --resolve-bins,
# --keep-tmproot, and vc_oracle_normalize_status.
setup_tmp="$VC_HARNESS_DIR/setup-tmpdir"
mkdir -p "$setup_tmp"

# Positional args override env vars; TMPROOT placed under $TMPDIR and cleaned on normal exit.
marker="$VC_HARNESS_DIR/on-exit.marker"
setup_out=$(TMPDIR="$setup_tmp///" DOLTLITE="/env/ignored-dl" DOLT="/env/ignored-dt" \
  bash -c '
    set -euo pipefail
    source "$1"
    vc_oracle_setup "$2" "$3"
    vc_oracle_on_exit "echo ran > \"$4\""
    mkdir -p "$TMPROOT/ro"
    touch "$TMPROOT/ro/file"
    chmod 444 "$TMPROOT/ro/file"
    chmod 555 "$TMPROOT/ro"
    printf "%s\n%s\n%s\n%s|%s|%s\n" "$DOLTLITE" "$DOLT" "$TMPROOT" "$pass" "$fail" "$FAILED_NAMES"
  ' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh" "$VC_HARNESS_DIR/candidate" "$absolute" "$marker")
setup_dl=$(printf '%s\n' "$setup_out" | sed -n '1p')
setup_dt=$(printf '%s\n' "$setup_out" | sed -n '2p')
setup_root=$(printf '%s\n' "$setup_out" | sed -n '3p')
setup_counts=$(printf '%s\n' "$setup_out" | sed -n '4p')
check test "$setup_dl" = "$VC_HARNESS_DIR/candidate"
check test "$setup_dt" = "$absolute"
case "$setup_root" in
  "$setup_tmp/vc_oracle."*) checks=$((checks+1)) ;;
  *) echo "FAIL: TMPROOT not under TMPDIR: $setup_root" >&2; exit 1 ;;
esac
check test "$setup_counts" = "0|0|"
check test ! -e "$setup_root"
check test "$(cat "$marker")" = "ran"
check test -z "$(ls -A "$setup_tmp")"

# Early exit still removes TMPROOT and preserves exit status.
early_rc=0
early_root=$(TMPDIR="$setup_tmp" bash -c '
  set -u
  source "$1"
  vc_oracle_setup "$2" "$3"
  printf "%s\n" "$TMPROOT"
  exit 17
' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh" "$VC_HARNESS_DIR/candidate" "$absolute") || early_rc=$?
check test "$early_rc" = "17"
check test -n "$early_root"
check test ! -e "$early_root"
check test -z "$(ls -A "$setup_tmp")"

# Env vars used when positional args are omitted.
env_out=$(TMPDIR="$setup_tmp" DOLTLITE="$VC_HARNESS_DIR/candidate" DOLT="$absolute" \
  bash -c '
    set -euo pipefail
    source "$1"
    vc_oracle_setup
    printf "%s\n%s\n" "$DOLTLITE" "$DOLT"
  ' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh")
check test "$(printf '%s\n' "$env_out" | sed -n '1p')" = "$VC_HARNESS_DIR/candidate"
check test "$(printf '%s\n' "$env_out" | sed -n '2p')" = "$absolute"
check test -z "$(ls -A "$setup_tmp")"

# --no-dolt ignores $2 (e.g. sqlite3-stock) and bogus DOLT env var.
nodolt_out=$(TMPDIR="$setup_tmp" DOLT="/nonexistent/bogus-dolt" \
  bash -c '
    set -euo pipefail
    source "$1"
    vc_oracle_setup --no-dolt "$2" /usr/bin/false
    printf "%s\n%s\n" "$DOLTLITE" "$TMPROOT"
  ' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh" "$VC_HARNESS_DIR/candidate")
check test "$(printf '%s\n' "$nodolt_out" | sed -n '1p')" = "$VC_HARNESS_DIR/candidate"
check test ! -e "$(printf '%s\n' "$nodolt_out" | sed -n '2p')"
check test -z "$(ls -A "$setup_tmp")"

# --optional-dolt skips check when $2/DOLT empty, validates when $2 supplied.
opt_out=$(TMPDIR="$setup_tmp" DOLT="" bash -c '
  set -euo pipefail
  source "$1"
  vc_oracle_setup --optional-dolt "$2"
  printf "%s|%s\n" "$DOLTLITE" "$DOLT"
' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh" "$VC_HARNESS_DIR/candidate")
check test "$opt_out" = "$VC_HARNESS_DIR/candidate|"
check test -z "$(ls -A "$setup_tmp")"

# --resolve-bins resolves relative paths and leaks no TMPROOT on missing binary.
res_out=$(cd "$VC_HARNESS_DIR" && TMPDIR="$setup_tmp" bash -c '
  set -euo pipefail
  source "$1"
  vc_oracle_setup --resolve-bins ./candidate "./bin dir/reference"
  printf "%s\n%s\n" "$DOLTLITE" "$DOLT"
' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh")
check test "$(printf '%s\n' "$res_out" | sed -n '1p')" = "$VC_HARNESS_DIR/./candidate"
check test "$(printf '%s\n' "$res_out" | sed -n '2p')" = "$VC_HARNESS_DIR/./bin dir/reference"
if TMPDIR="$setup_tmp" bash -c '
  source "$1"
  vc_oracle_setup --resolve-bins "$2/missing" "$3"
' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh" "$VC_HARNESS_DIR" "$absolute" 2>/dev/null; then
  echo 'FAIL: --resolve-bins accepted missing binary' >&2
  exit 1
fi
check test -z "$(ls -A "$setup_tmp")"

# --keep-tmproot preserves TMPROOT on exit.
kept_root=$(TMPDIR="$setup_tmp" bash -c '
  set -euo pipefail
  source "$1"
  vc_oracle_setup --no-dolt --keep-tmproot "$2"
  printf "%s\n" "$TMPROOT"
' _ "$SCRIPT_DIR/lib/vc_oracle_common.sh" "$VC_HARNESS_DIR/candidate")
check test -d "$kept_root"
rm -rf "$kept_root"
check test -z "$(ls -A "$setup_tmp")"

# vc_oracle_normalize_status strips CR, filters S rows with >=4 cols, sorts cols 2..4.
norm_in=$'noise\r\nS\tb\t1\tmodified\r\nS\ta\t1\tnew table\r\nS\ta\t0\tmodified\r\nS\tshort\t1\r\n'
norm_got=$(printf '%s' "$norm_in" | vc_oracle_normalize_status)
norm_want=$'S\ta\t0\tmodified\nS\ta\t1\tnew table\nS\tb\t1\tmodified'
check test "$norm_got" = "$norm_want"

python3 "$SCRIPT_DIR/lib/vc_oracle_refusals.py" selftest

printf 'VC oracle harness: %s checks passed\n' "$checks"
