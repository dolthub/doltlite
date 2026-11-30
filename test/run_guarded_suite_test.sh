#!/usr/bin/env bash
#
# The guard exists because a suite that dies mid-run leaves bash's exit status
# at 0. Prove it catches that, and that it does not invent failures.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
guard="$root/test/run_guarded_suite.sh"
pass=0; fail=0

expect_rc() {
  local name="$1" want="$2" suite="$3"
  local out rc
  out=$(bash "$guard" "$suite" 2>&1); rc=$?
  if [ "$rc" = "$want" ]; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    echo "  FAIL: $name (want rc=$want, got rc=$rc)"
    echo "$out" | sed 's/^/      /'
  fi
}

cat > "$tmp/complete_pass.sh" <<'SH'
set -u
echo "Results: 3 passed, 0 failed"
echo "__SUITE_COMPLETE__"
SH

cat > "$tmp/complete_fail.sh" <<'SH'
set -u
echo "Results: 2 passed, 1 failed"
echo "__SUITE_COMPLETE__"
exit 1
SH

# Catalog-numbers shape: sentinel then the fail test as the last command.
cat > "$tmp/complete_then_status.sh" <<'SH'
set -u
fail=1
echo "Results: 13 passed, 1 failed"
echo "__SUITE_COMPLETE__"
[ "$fail" -eq 0 ]
SH

# A tally is not proof of completion: suites print sub-tallies as they go, so a
# run that stops after one looks finished unless completion is stated outright.
cat > "$tmp/early_tally_then_dies.sh" <<'SH'
set -u
echo "Results: 1 passed, 0 failed"
echo "phase 2"
X="NOT A NUMBER"
[ "1" = "$((X*2))" ] && echo ok || echo bad
echo "Results: 9 passed, 0 failed"
echo "__SUITE_COMPLETE__"
SH

cat > "$tmp/tally_then_truncation.sh" <<'SH'
set -u
echo "Results: 5 passed, 0 failed"
echo "truncated here"
exit 0
SH

# With set -u and no set -e, arithmetic on nonnumeric engine output can abort a suite with status zero.
cat > "$tmp/dies_midway.sh" <<'SH'
set -u
fail=0
X="BROKEN ENGINE OUTPUT"
[ "1" = "$((X*2))" ] && echo ok || { fail=1; echo "FAIL: recorded"; }
echo "Results: 0 passed, 1 failed"
echo "__SUITE_COMPLETE__"
if [ $fail -gt 0 ]; then exit 1; fi
SH

cat > "$tmp/silent_exit.sh" <<'SH'
set -u
echo "starting"
exit 0
SH

cat > "$tmp/ends_on_skip.sh" <<'SH'
set -u
echo "SKIP: no libdoltlite.a in build"
exit 0
SH

# An intermediate skip is not completion: the suite still died afterwards.
cat > "$tmp/skips_then_dies.sh" <<'SH'
set -u
echo "SKIP: one case is unavailable here"
echo "carrying on"
exit 0
SH

cat > "$tmp/complete_then_output.sh" <<'SH'
echo "__SUITE_COMPLETE__"
echo "diagnostic-after-completion"
SH

cat > "$tmp/complete_then_blanks.sh" <<'SH'
echo "__SUITE_COMPLETE__"
printf '\n \t\n'
SH

expect_rc "completed_pass_stays_zero" 0 "$tmp/complete_pass.sh"
expect_rc "output_after_completion_fails" 1 "$tmp/complete_then_output.sh"
expect_rc "blank_lines_after_completion_pass" 0 "$tmp/complete_then_blanks.sh"
expect_rc "ending_on_skip_is_separate" 77 "$tmp/ends_on_skip.sh"
expect_rc "intermediate_skip_does_not_count" 1 "$tmp/skips_then_dies.sh"
expect_rc "completed_failure_stays_nonzero" 1 "$tmp/complete_fail.sh"
expect_rc "sentinel_then_fail_status_is_nonzero" 1 "$tmp/complete_then_status.sh"
expect_rc "death_before_tally_is_a_failure" 1 "$tmp/dies_midway.sh"
expect_rc "silent_exit_is_a_failure" 1 "$tmp/silent_exit.sh"
expect_rc "early_tally_does_not_prove_completion" 1 "$tmp/early_tally_then_dies.sh"
expect_rc "tally_then_truncation_is_a_failure" 1 "$tmp/tally_then_truncation.sh"

# A suite that dies never reaches its tally, so its recorded failures and every
# test after the abort are lost. bash 3.2 (macOS) also leaves the status at 0,
# where bash 4.4+ exits non-zero; the missing tally is what holds on both.
if bash "$tmp/dies_midway.sh" 2>/dev/null | grep -qx '__SUITE_COMPLETE__'; then
  fail=$((fail+1))
  echo "  FAIL: unguarded_death_skips_completion (fixture no longer reproduces the bug)"
else
  pass=$((pass+1))
fi

echo ""
echo "Results: $pass passed, $fail failed"
echo "__SUITE_COMPLETE__"
if [ "$fail" -gt 0 ]; then exit 1; fi
