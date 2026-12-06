#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/remotesrv-harness-test.XXXXXX")"
trap 'rm -rf "$WORK"' EXIT

# shellcheck source=lib/remotesrv_test_common.sh
. "$SCRIPT_DIR/lib/remotesrv_test_common.sh"

checks=0

expect_tally() {
  local name="$1" want_pass="$2" want_fail="$3"
  shift 3
  pass=0
  fail=0
  "$@" >"$WORK/check.log" 2>&1
  if [ "$pass" -ne "$want_pass" ] || [ "$fail" -ne "$want_fail" ]; then
    echo "FAIL: $name (pass=$pass fail=$fail, want $want_pass/$want_fail)" >&2
    cat "$WORK/check.log" >&2
    exit 1
  fi
  checks=$((checks + 1))
}

# 1. Assertion helpers and CR stripping
expect_tally check_eq_pass 1 0 remotesrv_check "eq" "ok" "ok"
expect_tally check_eq_cr 1 0 remotesrv_check "eq-cr" "ok" $'ok\r'
expect_tally check_eq_fail 0 1 remotesrv_check "eq-fail" "ok" "nope"
expect_tally check_match_pass 1 0 remotesrv_check_match "match" "^foo[0-9]+$" $'foo42\r'
expect_tally check_match_dash 1 0 remotesrv_check_match "match-dash" "-bail" "flag -bail set"
expect_tally check_match_empty 0 1 remotesrv_check_match "match-empty" "" "anything"
expect_tally check_match_fail 0 1 remotesrv_check_match "match-fail" "^bar$" "foo"
expect_tally check_absent_pass 1 0 remotesrv_check_absent "absent-pass" "forbidden" "clean"
expect_tally check_absent_fail 0 1 remotesrv_check_absent "absent-fail" "forbidden" "very forbidden"
expect_tally check_absent_empty 0 1 remotesrv_check_absent "absent-empty" "" "clean"
expect_tally check_ne_pass 1 0 remotesrv_check_ne "ne-pass" "0" "err"
expect_tally check_ne_fail 0 1 remotesrv_check_ne "ne-fail" "0" $'0\r'
expect_tally check_le_pass 1 0 remotesrv_check_le "le-pass" 4 $'4\r'
expect_tally check_le_fail 0 1 remotesrv_check_le "le-fail" 4 5
expect_tally check_ge_pass 1 0 remotesrv_check_ge "ge-pass" 2 3
expect_tally check_ge_fail 0 1 remotesrv_check_ge "ge-fail" 2 1

# 2. remotesrv_finish floor, exit status, and __SUITE_COMPLETE__ marker
check_finish() {
  local name="$1" p="$2" f="$3" want_rc="$4" label="${5:-}" rc=0
  pass="$p"
  fail="$f"
  if [ -n "$label" ]; then
    remotesrv_finish "$label" >"$WORK/finish.log" || rc=$?
  else
    remotesrv_finish >"$WORK/finish.log" || rc=$?
  fi
  if [ "$rc" -ne "$want_rc" ]; then
    echo "FAIL: $name (rc=$rc want=$want_rc)" >&2
    cat "$WORK/finish.log" >&2
    exit 1
  fi
  if [ "$(tail -1 "$WORK/finish.log")" != "__SUITE_COMPLETE__" ]; then
    echo "FAIL: $name did not end with __SUITE_COMPLETE__" >&2
    cat "$WORK/finish.log" >&2
    exit 1
  fi
  checks=$((checks + 1))
}

check_finish empty_suite_fails 0 0 1
grep -q "0 passed checks" "$WORK/finish.log"
check_finish fail_suite_fails 3 1 1
grep -q "Results: 3 passed, 1 failed" "$WORK/finish.log"
check_finish pass_suite_succeeds 4 0 0
grep -q "Results: 4 passed, 0 failed" "$WORK/finish.log"
check_finish labeled_finish 2 0 0 "custom-suite"
grep -q "custom-suite: Results: 2 passed, 0 failed" "$WORK/finish.log"
checks=$((checks + 4))

# 3. remotesrv_start / remotesrv_stop / remotesrv_stop_all with stub servers
cat >"$WORK/stub-srv" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" > "$STUB_ARGS_FILE"
if [ "${STUB_FAIL:-0}" = "1" ]; then
  echo "stub startup error: bad config" >&2
  exit 2
fi
printf 'doltlite-remotesrv serving /tmp on %s\r\n' "${STUB_URL:-http://127.0.0.1:43210}"
exec sleep 30
STUB
chmod +x "$WORK/stub-srv"

REMOTESRV="$WORK/stub-srv"
REMOTESRV_PIDS=""
export STUB_ARGS_FILE="$WORK/args1.txt"

SRV_PID=""
SRV_PORT=""
remotesrv_start "$WORK/srv1.log" SRV_PID SRV_PORT -- "$WORK/dir"
[ "$SRV_PORT" = "43210" ]
[ -n "$SRV_PID" ]
kill -0 "$SRV_PID"
grep -q -- "-p 0 --bind 127.0.0.1" "$WORK/args1.txt"
case " $REMOTESRV_PIDS " in *" $SRV_PID "*) ;; *) echo "FAIL: PID not tracked" >&2; exit 1 ;; esac
remotesrv_stop "$SRV_PID"
! kill -0 "$SRV_PID" 2>/dev/null
[ -z "$REMOTESRV_PIDS" ]
# Empty PID stop must be a safe no-op under set -euo pipefail.
remotesrv_stop ""
checks=$((checks + 5))

# Explicit -p and --bind must not be duplicated; HTTPS/CRLF URL must parse.
export STUB_ARGS_FILE="$WORK/args2.txt"
STUB_URL="https://localhost:54321" remotesrv_start "$WORK/srv2.log" SRV_PID SRV_PORT -- -p 54321 --bind 0.0.0.0 "$WORK/dir"
[ "$SRV_PORT" = "54321" ]
[ "$(grep -o -- '-p' "$WORK/args2.txt" | wc -l | tr -d ' ')" = "1" ]
[ "$(grep -o -- '--bind' "$WORK/args2.txt" | wc -l | tr -d ' ')" = "1" ]
# Start a second server and verify remotesrv_stop_all cleans up both.
SRV2_PID=""
SRV2_PORT=""
STUB_URL="http://127.0.0.1:54322" remotesrv_start "$WORK/srv3.log" SRV2_PID SRV2_PORT -- "$WORK/dir"
[ "$SRV2_PORT" = "54322" ]
remotesrv_stop_all
! kill -0 "$SRV_PID" 2>/dev/null
! kill -0 "$SRV2_PID" 2>/dev/null
[ -z "$REMOTESRV_PIDS" ]
checks=$((checks + 4))

# Startup failure exits non-zero and prints the server log.
fail_rc=0
(
  STUB_FAIL=1 remotesrv_start "$WORK/srv-fail.log" SRV_PID SRV_PORT -- "$WORK/dir"
) >"$WORK/start-fail.out" 2>&1 || fail_rc=$?
[ "$fail_rc" -ne 0 ]
grep -q "stub startup error: bad config" "$WORK/start-fail.out"
checks=$((checks + 2))

# 4. remotesrv_start_proxy with stub proxy
cat >"$WORK/stub-proxy" <<'STUB'
#!/usr/bin/env bash
if [ "${PROXY_FAIL:-0}" = "1" ]; then
  echo "proxy bind failed" >&2
  exit 1
fi
printf '55555\r\n'
exec sleep 30
STUB
chmod +x "$WORK/stub-proxy"

PROXY_PID=""
PROXY_PORT=""
remotesrv_start_proxy "$WORK/proxy.log" "$WORK/proxy.err" PROXY_PID PROXY_PORT -- "$WORK/stub-proxy"
[ "$PROXY_PORT" = "55555" ]
kill -0 "$PROXY_PID"
remotesrv_stop "$PROXY_PID"
! kill -0 "$PROXY_PID" 2>/dev/null

proxy_rc=0
(
  PROXY_FAIL=1 remotesrv_start_proxy "$WORK/proxy-f.log" "$WORK/proxy-f.err" PROXY_PID PROXY_PORT -- "$WORK/stub-proxy"
) >"$WORK/proxy-fail.out" 2>&1 || proxy_rc=$?
[ "$proxy_rc" -ne 0 ]
grep -q "proxy bind failed" "$WORK/proxy-fail.out"
checks=$((checks + 3))

printf 'Remotesrv test harness: %s checks passed\n' "$checks"
