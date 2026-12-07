#!/usr/bin/env bash
set -euo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)
if [ "${1:-}" = --selftest ]; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  mkdir -p "$tmp/test"
  for definition in 'run_test() { :; }' 'function run_test_match { :; }' 'run_test_error_match () { :; }'; do
    printf '%s\n' '. "lib/doltlite_test_common.sh"' "$definition" > "$tmp/test/doltlite_probe.sh"
    if ROOT="$tmp" bash "$0" > "$tmp/log" 2>&1; then
      echo "FAIL: private helper accepted: $definition" >&2
      exit 1
    fi
    grep -q 'private run_test' "$tmp/log"
  done
  printf '%s\n' 'run_test_match probe "SELECT 1;" "^1$" :memory:' > "$tmp/test/doltlite_probe.sh"
  if ROOT="$tmp" bash "$0" > "$tmp/log" 2>&1; then
    echo 'FAIL: shared helper used without sourcing the harness' >&2
    exit 1
  fi
  printf '%s\n' 'run_test() { :; }' > "$tmp/test/review_probe.sh"
  if ROOT="$tmp" bash "$0" > "$tmp/log" 2>&1; then
    echo 'FAIL: private helper in non-doltlite script accepted' >&2
    exit 1
  fi
  grep -q 'private run_test' "$tmp/log"
  rm -f "$tmp/test/review_probe.sh"
  printf '%s\n' '. "lib/doltlite_test_common.sh"' 'run_test_match probe "SELECT 1;" "^1$" :memory:' > "$tmp/test/doltlite_probe.sh"
  ROOT="$tmp" "${BASH:-bash}" "$0"

  printf '%s\n' \
    '. "lib/doltlite_test_common.sh"' \
    '# Legacy note mentioning /tmp/old_path.db and trap '\''rm -rf "$X"'\'' EXIT' \
    'DB="$DLTEST_TMPDIR/probe.db"' \
    'dltest_on_exit '\''rm -rf "$EXTRA"'\''' \
    'run_test_match probe "SELECT dolt_remote('\''add'\'','\''origin'\'','\''file:///tmp/origin'\'');" "^0$" "$DB"' \
    > "$tmp/test/doltlite_probe.sh"
  ROOT="$tmp" "${BASH:-bash}" "$0"

  for bad_tmp in \
    'DB=/tmp/foo_$$.db' \
    'WORK=$(mktemp -d "${TMPDIR:-/tmp}/foo.XXXXXX")' \
    'OUT=/tmp/out.txt'; do
    printf '%s\n' '. "lib/doltlite_test_common.sh"' "$bad_tmp" > "$tmp/test/doltlite_probe.sh"
    if ROOT="$tmp" "${BASH:-bash}" "$0" > "$tmp/log" 2>&1; then
      echo "FAIL: hardcoded /tmp path accepted: $bad_tmp" >&2
      exit 1
    fi
    grep -q 'DLTEST_TMPDIR' "$tmp/log"
  done

  for bad_trap in \
    'trap '\''rm -rf "$X"'\'' EXIT' \
    '  trap "rm -f $DB" EXIT' \
    'trap '\''rm -f "$DB"'\'' 0'; do
    printf '%s\n' '. "lib/doltlite_test_common.sh"' "$bad_trap" > "$tmp/test/doltlite_probe.sh"
    if ROOT="$tmp" "${BASH:-bash}" "$0" > "$tmp/log" 2>&1; then
      echo "FAIL: bare EXIT trap accepted: $bad_trap" >&2
      exit 1
    fi
    grep -q 'dltest_on_exit' "$tmp/log"
  done

  echo 'lint_native_test_helpers: selftest passed'
  exit 0
fi
python3 - "${ROOT:-$REPO_ROOT}" <<'PY'
import pathlib, re, sys
root = pathlib.Path(sys.argv[1])
bad = []
url_re = re.compile(r'\b[a-zA-Z][a-zA-Z0-9+.-]*://[^\s\'"]*')
tmp_re = re.compile(r'/tmp(?:/|\})')
trap_exit_re = re.compile(r'(?:^|[;&|({])\s*trap\s+[^\n]*(?:\bEXIT\b|\s0(?:\s|$|[;&|)]))')
for path in sorted((root / 'test').glob('*.sh')):
    text = path.read_text()
    definitions = re.findall(r'^\s*(?:function\s+)?(run_test\w*)\s*(?:\(\s*\))?\s*\{', text, re.M)
    if definitions:
        bad.append('%s: private %s helpers must use doltlite_test_common.sh' % (path.name, ', '.join(definitions)))
    uses = re.search(r'^\s*run_test\w*\b', text, re.M)
    shared = re.search(r'^\s*(?:source|\.)\s+[^\n]*doltlite_test_common\.sh', text, re.M)
    if uses and not shared:
        bad.append('%s: source doltlite_test_common.sh before using shared helpers' % path.name)
    top_shared = re.search(r'^(?:source|\.)\s+[^\n]*doltlite_test_common\.sh', text, re.M)
    if top_shared:
        tmp_lines = []
        trap_lines = []
        for lineno, line in enumerate(text.splitlines(), 1):
            if line.lstrip().startswith('#'):
                continue
            cleaned = url_re.sub('', line)
            if tmp_re.search(cleaned):
                tmp_lines.append(str(lineno))
            if path.name != 'doltlite_test_harness_test.sh' and trap_exit_re.search(line):
                trap_lines.append(str(lineno))
        if tmp_lines:
            bad.append('%s: hardcoded /tmp path on line(s) %s; use "$DLTEST_TMPDIR/..."' % (path.name, ', '.join(tmp_lines)))
        if trap_lines:
            bad.append('%s: bare EXIT trap on line(s) %s clobbers harness cleanup; use DLTEST_TMPDIR or dltest_on_exit' % (path.name, ', '.join(trap_lines)))
if bad:
    print('\n'.join(bad))
    sys.exit(1)
print('lint_native_test_helpers: ok')
PY
