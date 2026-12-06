# Shared harness for doltlite-remotesrv and HTTP/HTTPS remote test suites.
# Source this file from test/*.sh; it loads stop_process.sh and provides
# Windows/MSYS2-safe binary resolution, server startup/teardown, assertions,
# and a completion-guarded finish routine.

_REMOTESRV_COMMON_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck source=stop_process.sh
. "$_REMOTESRV_COMMON_DIR/stop_process.sh"

pass="${pass:-0}"
fail="${fail:-0}"
REMOTESRV_PIDS="${REMOTESRV_PIDS:-}"
REMOTESRV_TMPROOT="${REMOTESRV_TMPROOT:-}"

# remotesrv_resolve_bins <script_path> [doltlite_arg] [remotesrv_arg]
remotesrv_resolve_bins() {
  local _rs_script_dir
  _rs_script_dir="$(cd "$(dirname "$1")" && pwd)"
  DOLTLITE="${2:-${DOLTLITE:-$_rs_script_dir/../build/doltlite}}"
  REMOTESRV="${3:-${REMOTESRV:-$_rs_script_dir/../build/doltlite-remotesrv}}"
}

# remotesrv_require_bins: skip (exit 0) if binaries are missing/non-executable.
remotesrv_require_bins() {
  if [ ! -x "${DOLTLITE:-}" ] || [ ! -x "${REMOTESRV:-}" ]; then
    echo "SKIP: doltlite/doltlite-remotesrv binaries not found (${DOLTLITE:-}, ${REMOTESRV:-})"
    exit 0
  fi
}

# remotesrv_require_python3: skip (exit 0) if python3 is unavailable.
remotesrv_require_python3() {
  if ! command -v python3 >/dev/null 2>&1; then
    echo "SKIP: python3 not available"
    exit 0
  fi
}

# remotesrv_register_pid <pid>: track a background process for EXIT cleanup.
remotesrv_register_pid() {
  local _rs_pid="${1:-}"
  [ -n "$_rs_pid" ] || return 0
  case " ${REMOTESRV_PIDS:-} " in
    *" $_rs_pid "*) ;;
    *) REMOTESRV_PIDS="${REMOTESRV_PIDS:+$REMOTESRV_PIDS }$_rs_pid" ;;
  esac
}

# remotesrv_unregister_pid <pid>: remove a PID from EXIT cleanup tracking.
remotesrv_unregister_pid() {
  local _rs_target="${1:-}" _rs_kept="" _rs_p
  [ -n "$_rs_target" ] || return 0
  for _rs_p in ${REMOTESRV_PIDS:-}; do
    if [ "$_rs_p" != "$_rs_target" ]; then
      _rs_kept="${_rs_kept:+$_rs_kept }$_rs_p"
    fi
  done
  REMOTESRV_PIDS="$_rs_kept"
}

# remotesrv_stop <pid>: stop a background process safely (no-op on empty PID).
remotesrv_stop() {
  local _rs_pid="${1:-}"
  [ -n "$_rs_pid" ] || return 0
  stop_process "$_rs_pid" 2>/dev/null || true
  wait "$_rs_pid" 2>/dev/null || true
  remotesrv_unregister_pid "$_rs_pid"
}

# remotesrv_stop_all: stop all tracked PIDs in reverse registration order.
remotesrv_stop_all() {
  local _rs_pids="${REMOTESRV_PIDS:-}" _rs_rev="" _rs_p
  for _rs_p in $_rs_pids; do
    _rs_rev="$_rs_p${_rs_rev:+ $_rs_rev}"
  done
  for _rs_p in $_rs_rev; do
    stop_process "$_rs_p" 2>/dev/null || true
    wait "$_rs_p" 2>/dev/null || true
  done
  REMOTESRV_PIDS=""
}

# remotesrv_cleanup: default EXIT trap handler.
remotesrv_cleanup() {
  remotesrv_stop_all
  if [ -n "${REMOTESRV_TMPROOT:-}" ]; then
    rm -rf "$REMOTESRV_TMPROOT"
  fi
}

# remotesrv_init <tmp_prefix> [doltlite_arg] [remotesrv_arg]
# Resolves DOLTLITE/REMOTESRV, verifies both are executable (SKIP + exit 0
# otherwise), creates TMP, resets pass/fail, and installs EXIT cleanup.
remotesrv_init() {
  local _rs_prefix="$1"
  local _rs_caller="${BASH_SOURCE[1]:-$0}"
  remotesrv_resolve_bins "$_rs_caller" "${2:-}" "${3:-}"
  remotesrv_require_bins
  TMP="$(mktemp -d "${TMPDIR:-/tmp}/${_rs_prefix}.XXXXXX")"
  REMOTESRV_TMPROOT="$TMP"
  REMOTESRV_PIDS=""
  pass=0
  fail=0
  trap remotesrv_cleanup EXIT
}

# remotesrv_wait_port <log_file> <out_port_var> [pid] [max_polls]
# Polls <log_file> up to max_polls * 0.1s (default 50 = 5s) for "://<host>:<port>".
remotesrv_wait_port() {
  local _rswp_log="$1" _rswp_out_var="$2" _rswp_pid="${3:-}" _rswp_max_polls="${4:-50}"
  local _rswp_port="" _rswp_i
  for _rswp_i in $(seq 1 "$_rswp_max_polls"); do
    _rswp_port="$(sed -n 's#.*://[a-zA-Z0-9._-]*:\([0-9][0-9]*\).*#\1#p' "$_rswp_log" 2>/dev/null | head -1 | tr -d '\r' || true)"
    if [ -n "$_rswp_port" ]; then
      printf -v "$_rswp_out_var" '%s' "$_rswp_port"
      return 0
    fi
    if [ -n "$_rswp_pid" ] && ! kill -0 "$_rswp_pid" 2>/dev/null; then
      _rswp_port="$(sed -n 's#.*://[a-zA-Z0-9._-]*:\([0-9][0-9]*\).*#\1#p' "$_rswp_log" 2>/dev/null | head -1 | tr -d '\r' || true)"
      if [ -n "$_rswp_port" ]; then
        printf -v "$_rswp_out_var" '%s' "$_rswp_port"
        return 0
      fi
      break
    fi
    sleep 0.1
  done
  printf -v "$_rswp_out_var" '%s' ""
  return 1
}

# remotesrv_start <log_file> <out_pid_var> <out_port_var> -- [remotesrv args...]
# Launches $REMOTESRV (defaulting to -p 0 --bind 127.0.0.1 unless -p or --bind
# is already supplied), registers the PID for cleanup, waits for the bound port,
# and exits non-zero (dumping <log_file>) on startup failure.
remotesrv_start() {
  local _rsst_log="$1" _rsst_pid_var="$2" _rsst_port_var="$3"
  shift 3
  if [ "${1:-}" = "--" ]; then
    shift
  fi
  local _rsst_has_port=0 _rsst_has_bind=0 _rsst_arg
  for _rsst_arg in "$@"; do
    case "$_rsst_arg" in
      -p) _rsst_has_port=1 ;;
      --bind) _rsst_has_bind=1 ;;
    esac
  done
  local _rsst_prefix=()
  if [ "$_rsst_has_port" -eq 0 ]; then
    _rsst_prefix+=(-p 0)
  fi
  if [ "$_rsst_has_bind" -eq 0 ]; then
    _rsst_prefix+=(--bind 127.0.0.1)
  fi

  local _rsst_pid
  "${REMOTESRV:?REMOTESRV is not set}" ${_rsst_prefix[@]+"${_rsst_prefix[@]}"} "$@" >"$_rsst_log" 2>&1 &
  _rsst_pid=$!
  remotesrv_register_pid "$_rsst_pid"
  printf -v "$_rsst_pid_var" '%s' "$_rsst_pid"
  if ! remotesrv_wait_port "$_rsst_log" "$_rsst_port_var" "$_rsst_pid"; then
    echo "FAIL: server did not start"
    cat "$_rsst_log" 2>/dev/null || true
    remotesrv_stop "$_rsst_pid"
    printf -v "$_rsst_pid_var" '%s' ""
    printf -v "$_rsst_port_var" '%s' ""
    exit 1
  fi
}

# remotesrv_start_proxy <log_file> <err_file> <out_pid_var> <out_port_var> -- <cmd...>
# Starts a helper process (such as a Python proxy) that prints its listening
# port on stdout line 1, registers its PID for cleanup, waits up to 5s for the
# port, and exits non-zero (dumping <err_file>) on failure.
remotesrv_start_proxy() {
  local _rs_log="$1" _rs_err="$2" _rs_pid_var="$3" _rs_port_var="$4"
  shift 4
  if [ "${1:-}" = "--" ]; then
    shift
  fi
  local _rs_pid _rs_port="" _rs_i
  "$@" >"$_rs_log" 2>"$_rs_err" &
  _rs_pid=$!
  remotesrv_register_pid "$_rs_pid"
  printf -v "$_rs_pid_var" '%s' "$_rs_pid"
  for _rs_i in $(seq 1 50); do
    _rs_port="$(head -1 "$_rs_log" 2>/dev/null | tr -d '\r' || true)"
    if [ -n "$_rs_port" ]; then
      printf -v "$_rs_port_var" '%s' "$_rs_port"
      return 0
    fi
    if ! kill -0 "$_rs_pid" 2>/dev/null; then
      _rs_port="$(head -1 "$_rs_log" 2>/dev/null | tr -d '\r' || true)"
      if [ -n "$_rs_port" ]; then
        printf -v "$_rs_port_var" '%s' "$_rs_port"
        return 0
      fi
      break
    fi
    sleep 0.1
  done
  echo "FAIL: proxy did not start"
  cat "$_rs_err" 2>/dev/null || true
  remotesrv_stop "$_rs_pid"
  printf -v "$_rs_pid_var" '%s' ""
  printf -v "$_rs_port_var" '%s' ""
  exit 1
}

remotesrv_pass() {
  echo "  PASS: $1"
  pass=$((pass + 1))
}

remotesrv_fail() {
  echo "  FAIL: $1"
  if [ -n "${2:-}" ]; then
    printf '%s\n' "$2"
  fi
  fail=$((fail + 1))
}

# remotesrv_check <desc> <expected> <actual>
remotesrv_check() {
  local _rs_desc="$1" _rs_expected="${2//$'\r'/}" _rs_actual="${3//$'\r'/}"
  if [ "$_rs_expected" = "$_rs_actual" ]; then
    echo "  PASS: $_rs_desc"
    pass=$((pass + 1))
  else
    echo "  FAIL: $_rs_desc"
    echo "    expected: |$(printf '%s\n' "$_rs_expected" | head -5 || true)|"
    echo "    actual:   |$(printf '%s\n' "$_rs_actual" | head -5 || true)|"
    fail=$((fail + 1))
  fi
}

# remotesrv_check_match <desc> <regex> <actual>
remotesrv_check_match() {
  local _rs_desc="$1" _rs_pattern="$2" _rs_actual="${3//$'\r'/}"
  if [ -n "$_rs_pattern" ] && printf '%s\n' "$_rs_actual" | grep -E -- "$_rs_pattern" >/dev/null; then
    echo "  PASS: $_rs_desc"
    pass=$((pass + 1))
  else
    echo "  FAIL: $_rs_desc"
    echo "    pattern: |$_rs_pattern|"
    echo "    actual:  |$(printf '%s\n' "$_rs_actual" | head -5 || true)|"
    fail=$((fail + 1))
  fi
}

# remotesrv_check_absent <desc> <regex> <actual>
remotesrv_check_absent() {
  local _rs_desc="$1" _rs_pattern="$2" _rs_actual="${3//$'\r'/}"
  if [ -z "$_rs_pattern" ]; then
    echo "  FAIL: $_rs_desc (empty absent pattern)"
    fail=$((fail + 1))
  elif printf '%s\n' "$_rs_actual" | grep -E -- "$_rs_pattern" >/dev/null; then
    echo "  FAIL: $_rs_desc"
    echo "    absent pattern: |$_rs_pattern|"
    echo "    actual:  |$(printf '%s\n' "$_rs_actual" | head -5 || true)|"
    fail=$((fail + 1))
  else
    echo "  PASS: $_rs_desc"
    pass=$((pass + 1))
  fi
}

# remotesrv_check_ne <desc> <unexpected> <actual>
remotesrv_check_ne() {
  local _rs_desc="$1" _rs_unexpected="${2//$'\r'/}" _rs_actual="${3//$'\r'/}"
  if [ "$_rs_unexpected" != "$_rs_actual" ]; then
    echo "  PASS: $_rs_desc"
    pass=$((pass + 1))
  else
    echo "  FAIL: $_rs_desc (got the not-allowed value |$(printf '%s\n' "$_rs_actual" | head -5 || true)|)"
    fail=$((fail + 1))
  fi
}

# remotesrv_check_le <desc> <limit> <actual>
remotesrv_check_le() {
  local _rs_desc="$1" _rs_limit="$2" _rs_actual="${3//$'\r'/}"
  if [ -n "$_rs_actual" ] && [ "$_rs_actual" -le "$_rs_limit" ] 2>/dev/null; then
    echo "  PASS: $_rs_desc ($_rs_actual <= $_rs_limit)"
    pass=$((pass + 1))
  else
    echo "  FAIL: $_rs_desc ($_rs_actual > $_rs_limit)"
    fail=$((fail + 1))
  fi
}

# remotesrv_check_ge <desc> <limit> <actual>
remotesrv_check_ge() {
  local _rs_desc="$1" _rs_limit="$2" _rs_actual="${3//$'\r'/}"
  if [ -n "$_rs_actual" ] && [ "$_rs_actual" -ge "$_rs_limit" ] 2>/dev/null; then
    echo "  PASS: $_rs_desc ($_rs_actual >= $_rs_limit)"
    pass=$((pass + 1))
  else
    echo "  FAIL: $_rs_desc ($_rs_actual < $_rs_limit)"
    fail=$((fail + 1))
  fi
}

check()        { remotesrv_check "$@"; }
check_match()  { remotesrv_check_match "$@"; }
check_absent() { remotesrv_check_absent "$@"; }
check_ne()     { remotesrv_check_ne "$@"; }
check_le()     { remotesrv_check_le "$@"; }
check_ge()     { remotesrv_check_ge "$@"; }

# remotesrv_finish [label]
# Prints the pass/fail summary, enforces a pass > 0 floor so a silently empty
# suite cannot pass, emits __SUITE_COMPLETE__, and returns 0 only when
# fail == 0 and pass > 0.
remotesrv_finish() {
  local _rs_label="${1:-}"
  if [ "$pass" -eq 0 ] && [ "$fail" -eq 0 ]; then
    echo "  FAIL: suite recorded 0 passed checks (empty run)"
    fail=1
  fi
  echo ""
  echo "======================================="
  if [ -n "$_rs_label" ]; then
    echo "$_rs_label: Results: $pass passed, $fail failed"
  else
    echo "Results: $pass passed, $fail failed"
  fi
  echo "======================================="
  echo "__SUITE_COMPLETE__"
  if [ "$fail" -ne 0 ] || [ "$pass" -eq 0 ]; then
    return 1
  fi
  return 0
}
