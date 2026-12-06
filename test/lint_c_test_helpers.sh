#!/usr/bin/env bash
# Enforce shared C test helpers (test/lib/c_test_*.h, test/lib/test_tmpdir.h)
# across gated DoltLite C tests (DOLTLITE_C_TESTS in main.mk plus
# test/doltlite_regression_test_c.c) so private helper copies and hardcoded
# /tmp/ paths do not drift back in.
set -euo pipefail
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)
REPO_ROOT=$(cd "$SCRIPT_DIR/.." && pwd)

if [ "${1:-}" = "--selftest" ]; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  mkdir -p "$tmp/test"

  cat > "$tmp/main.mk" <<'MK'
DOLTLITE_C_TESTS = \
	clean_test$(T.exe) \
	probe_test$(T.exe)

doltlite_regression_test_c$(T.exe): $(TOP)/test/doltlite_regression_test_c.c
MK

  # Clean gated test: uses shared headers, comments mentioning /tmp/ and
  # static check, bespoke wrappers, macro aliases, and SQL dummy file URLs.
  cat > "$tmp/test/clean_test.c" <<'EOF'
#include "lib/c_test_sql.h"
/* Comment mentioning "/tmp/ignored.db" and static void check(const char *n, int ok){} */
// Line comment with "/tmp/also_ignored.db"
#define execSql(db, sql) dlExecSql((db), (sql))

static void checkInt(const char *zName, int got, int want){
  check(zName, got==want);
}

static int execWithErr(sqlite3 *db, const char *zSql){
  return dlExecSql(db, zSql);
}

int main(void){
  char zPath[256];
  snprintf(zPath, sizeof(zPath), "%s/clean_test.db", DOLTLITE_TEST_TMPDIR);
  dlTestRemoveDb(zPath);
  /* SQL string literal containing a dummy file:///tmp/ URL is allowed. */
  (void)"SELECT dolt_remote('add','r2','file:///tmp/x');";
  checkInt("ok", 1, 1);
  return dlTestSummary();
}
EOF

  # Allowlisted exception in doltlite_regression_test_c.c passes.
  cat > "$tmp/test/doltlite_regression_test_c.c" <<'EOF'
#include "lib/c_test_sql.h"
static int execErr(sqlite3 *db, const char *sql, char *zErr, size_t nErr){
  char *err = 0;
  int rc = dlExecSqlErr(db, sql, &err);
  if( zErr && nErr>0 ) snprintf(zErr, nErr, "%s", err ? err : "");
  sqlite3_free(err);
  return rc;
}
EOF

  # Standalone un-gated file with every forbidden pattern must be ignored.
  cat > "$tmp/test/standalone_probe.c" <<'EOF'
static void check(const char *n, int ok){ (void)n; (void)ok; }
static int execSql(sqlite3 *db, const char *s){ (void)db; (void)s; return 0; }
static void rmDb(const char *p){ (void)p; }
static const char *queryScalarText(sqlite3 *db, const char *s){ (void)db; (void)s; return ""; }
static const char *zDb = "/tmp/standalone_probe.db";
EOF

  cp "$tmp/test/clean_test.c" "$tmp/test/probe_test.c"
  ROOT="$tmp" bash "$0" > "$tmp/log" 2>&1

  # Allowlisted queryScalarText and prolly_cache_budget_test execSql pass.
  cat > "$tmp/test/multi_process_test.c" <<'EOF'
static const char *queryScalarText(sqlite3 *db, const char *sql){
  (void)db; (void)sql; return "PREP_ERR(1)";
}
EOF
  cat > "$tmp/test/multi_process_gc_test.c" <<'EOF'
static const char *queryScalarText(sqlite3 *db, const char *sql){
  (void)db; (void)sql; return "STEP_ERR(1)";
}
EOF
  cat > "$tmp/test/prolly_cache_budget_test.c" <<'EOF'
static void execSql(sqlite3 *db, const char *zSql){
  check(zSql, dlExecSql(db, zSql)==SQLITE_OK);
}
EOF
  bash "$0" \
    "$tmp/test/clean_test.c" \
    "$tmp/test/doltlite_regression_test_c.c" \
    "$tmp/test/multi_process_test.c" \
    "$tmp/test/multi_process_gc_test.c" \
    "$tmp/test/prolly_cache_budget_test.c" > "$tmp/log" 2>&1

  reject_case() {
    local expect="$1"
    cat > "$tmp/test/probe_test.c"
    if ROOT="$tmp" bash "$0" > "$tmp/log" 2>&1; then
      echo "FAIL: forbidden pattern accepted (expected '$expect')" >&2
      cat "$tmp/test/probe_test.c" >&2
      exit 1
    fi
    if ! grep -qF "$expect" "$tmp/log"; then
      echo "FAIL: missing expected diagnostic '$expect'" >&2
      cat "$tmp/log" >&2
      exit 1
    fi
  }

  reject_case 'private check()' <<'EOF'
static void check(const char *zName, int ok){ (void)zName; (void)ok; }
EOF

  reject_case 'private check()' <<'EOF'
static
int
check(const char *zName, int ok)
{
  (void)zName;
  return ok;
}
EOF

  reject_case 'private execSql()' <<'EOF'
static int execSql(sqlite3 *db, const char *zSql){ (void)db; (void)zSql; return 0; }
EOF

  reject_case 'private execSqlQuiet()' <<'EOF'
static int execSqlQuiet(sqlite3 *db, const char *zSql){ (void)db; (void)zSql; return 0; }
EOF

  reject_case 'private execSqlSilent()' <<'EOF'
static void execSqlSilent(sqlite3 *db, const char *zSql){ (void)db; (void)zSql; }
EOF

  reject_case 'private execErr()' <<'EOF'
static int execErr(sqlite3 *db, const char *zSql, char *zErr, size_t nErr){
  (void)db; (void)zSql; (void)zErr; (void)nErr; return 0;
}
EOF

  reject_case 'private rmDb()' <<'EOF'
static void rmDb(const char *zPath){ (void)zPath; }
EOF

  reject_case 'private removeDb()' <<'EOF'
static void removeDb(const char *zPath){ (void)zPath; }
EOF

  reject_case 'private removeDbFiles()' <<'EOF'
static void removeDbFiles(const char *zPath){ (void)zPath; }
EOF

  reject_case 'private cleanupDb()' <<'EOF'
static void cleanupDb(const char *zPath){ (void)zPath; }
EOF

  reject_case 'private cleanup_db()' <<'EOF'
static void cleanup_db(const char *zPath){ (void)zPath; }
EOF

  reject_case 'hardcoded "/tmp/"' <<'EOF'
static const char *zDb = "/tmp/probe_test.db";
EOF

  reject_case 'hardcoded "/tmp/"' <<'EOF'
static const char *zUri = "file:///tmp/probe_test.db";
EOF

  reject_case 'private queryScalarText()' <<'EOF'
static const char *queryScalarText(sqlite3 *db, const char *zSql){
  (void)db; (void)zSql; return "";
}
EOF

  # Direct file-override mode also rejects violations.
  if bash "$0" "$tmp/test/probe_test.c" > "$tmp/log" 2>&1; then
    echo "FAIL: direct file mode accepted violation" >&2
    exit 1
  fi
  grep -qF 'private queryScalarText()' "$tmp/log"

  echo 'lint_c_test_helpers: selftest passed'
  exit 0
fi

python3 - "${ROOT:-$REPO_ROOT}" ${1+"$@"} <<'PY'
import pathlib, re, sys

root = pathlib.Path(sys.argv[1])
overrides = [pathlib.Path(p) for p in sys.argv[2:]]

FORBIDDEN_FUNCS = {
    'check': 'private check() helper must use check() from test/lib/c_test_common.h',
    'execSql': 'private execSql() helper must use dlExecSql() from test/lib/c_test_sql.h',
    'execSqlQuiet': 'private execSqlQuiet() helper must use dlExecSqlQuiet() from test/lib/c_test_sql.h',
    'execSqlSilent': 'private execSqlSilent() helper must use dlExecSqlQuiet() from test/lib/c_test_sql.h',
    'execErr': 'private execErr() helper must use dlExecSqlErr() from test/lib/c_test_sql.h',
    'rmDb': 'private rmDb() helper must use dlTestRemoveDb() from test/lib/c_test_common.h',
    'removeDb': 'private removeDb() helper must use dlTestRemoveDb() from test/lib/c_test_common.h',
    'removeDbFiles': 'private removeDbFiles() helper must use dlTestRemoveDb() from test/lib/c_test_common.h',
    'cleanupDb': 'private cleanupDb() helper must use dlTestRemoveDb() from test/lib/c_test_common.h',
    'cleanup_db': 'private cleanup_db() helper must use dlTestRemoveDb() from test/lib/c_test_common.h',
    'queryScalarText': 'private queryScalarText() helper must use dlQueryScalarText() from test/lib/c_test_sql.h',
}

# Intentional bespoke wrappers that cannot be replaced 1:1 with the shared
# helpers without changing caller semantics or asserted output formats.
ALLOWLIST = {
    ('multi_process_test.c', 'queryScalarText'):
        'uses PREP_ERR(%d)/STEP_ERR(%d) error format asserted by multi-process tests',
    ('multi_process_gc_test.c', 'queryScalarText'):
        'uses PREP_ERR(%d)/STEP_ERR(%d) error format asserted by multi-process GC tests',
    ('prolly_cache_budget_test.c', 'execSql'):
        'void assertion wrapper delegating to check(zSql, dlExecSql(db, zSql)==SQLITE_OK)',
    ('doltlite_regression_test_c.c', 'execErr'):
        'fixed-buffer error-copying wrapper delegating to dlExecSqlErr()',
}

STATIC_FN_HEAD = re.compile(
    r'(?:^|\n)[ \t]*static\b(?P<qual>[^;={}()]*?(?:\(\([^;={}]*?\)\)[^;={}()]*?)*?)'
    r'(?<![A-Za-z0-9_])(?P<name>' + '|'.join(FORBIDDEN_FUNCS) + r')[ \t\n]*\(',
    re.S,
)


def parse_gated_c_tests(repo_root):
    mk_path = repo_root / 'main.mk'
    if not mk_path.is_file():
        sys.stderr.write('lint_c_test_helpers: missing %s\n' % mk_path)
        sys.exit(1)
    mk = mk_path.read_text(encoding='utf-8', errors='replace')
    m = re.search(r'^DOLTLITE_C_TESTS\s*=\s*((?:[^\n]*\\\n)*[^\n]*)', mk, re.M)
    if not m:
        sys.stderr.write('lint_c_test_helpers: DOLTLITE_C_TESTS not found in %s\n' % mk_path)
        sys.exit(1)
    entries = m.group(1).replace('\\\n', ' ').split()
    names = []
    for entry in entries:
        stem = re.sub(r'\$\(T\.exe\)$', '', entry.strip())
        if stem:
            names.append(stem + '.c')
    if 'doltlite_regression_test_c$(T.exe)' in mk:
        names.append('doltlite_regression_test_c.c')
    if not names:
        sys.stderr.write('lint_c_test_helpers: no C tests parsed from %s\n' % mk_path)
        sys.exit(1)
    paths = []
    missing = []
    for name in names:
        p = repo_root / 'test' / name
        if not p.is_file():
            missing.append(str(p))
        else:
            paths.append(p)
    if missing:
        sys.stderr.write('lint_c_test_helpers: missing gated C test source(s): %s\n' % ', '.join(missing))
        sys.exit(1)
    return paths


def resolve_targets(repo_root, explicit_paths):
    if not explicit_paths:
        return parse_gated_c_tests(repo_root)
    targets = []
    for p in explicit_paths:
        if p.is_dir():
            targets.extend(sorted(p.glob('*.c')))
        else:
            targets.append(p)
    return targets


def lex_c(src):
    """Strip C comments and string/char bodies while keeping line numbers intact.

    Returns (code_no_strings, string_literals) where string_literals is a list
    of (line_no, literal_inner_text) for every string literal outside comments.
    """
    out = []
    strings = []
    i = 0
    n = len(src)
    line = 1
    while i < n:
        c = src[i]
        if c == '"':
            start_line = line
            buf = []
            out.append('"')
            i += 1
            while i < n:
                ch = src[i]
                i += 1
                if ch == '\n':
                    line += 1
                    out.append('\n')
                    buf.append(ch)
                elif ch == '\\' and i < n:
                    nxt = src[i]
                    i += 1
                    if nxt == '\n':
                        line += 1
                        out.append('\n')
                    else:
                        buf.append('\\')
                        buf.append(nxt)
                elif ch == '"':
                    break
                else:
                    buf.append(ch)
            out.append('"')
            strings.append((start_line, ''.join(buf)))
        elif c == "'":
            out.append("'")
            i += 1
            while i < n:
                ch = src[i]
                i += 1
                if ch == '\n':
                    line += 1
                    out.append('\n')
                elif ch == '\\' and i < n:
                    nxt = src[i]
                    i += 1
                    if nxt == '\n':
                        line += 1
                        out.append('\n')
                elif ch == "'":
                    break
            out.append("'")
        elif c == '/' and i + 1 < n and src[i + 1] == '/':
            i += 2
            while i < n and src[i] != '\n':
                i += 1
        elif c == '/' and i + 1 < n and src[i + 1] == '*':
            i += 2
            while i + 1 < n and not (src[i] == '*' and src[i + 1] == '/'):
                if src[i] == '\n':
                    line += 1
                    out.append('\n')
                i += 1
            i += 2
        else:
            if c == '\n':
                line += 1
            out.append(c)
            i += 1
    return ''.join(out), strings


def has_function_body(code, open_paren_idx):
    depth = 0
    i = open_paren_idx
    n = len(code)
    while i < n:
        c = code[i]
        if c == '(':
            depth += 1
        elif c == ')':
            depth -= 1
            if depth == 0:
                j = i + 1
                while j < n and code[j] in ' \t\r\n':
                    j += 1
                return j < n and code[j] == '{'
        i += 1
    return False


def is_hardcoded_tmp_literal(lit):
    return (
        lit == '/tmp'
        or lit.startswith('/tmp/')
        or lit.startswith('file:/tmp/')
        or lit.startswith('file:///tmp/')
    )


targets = resolve_targets(root, overrides)
bad = []

for path in targets:
    text = path.read_text(encoding='utf-8', errors='replace')
    code, strings = lex_c(text)
    fname = path.name

    for m in STATIC_FN_HEAD.finditer(code):
        if not has_function_body(code, m.end() - 1):
            continue
        name = m.group('name')
        if (fname, name) in ALLOWLIST:
            continue
        line_no = code.count('\n', 0, m.start('name')) + 1
        bad.append('%s:%d: %s' % (fname, line_no, FORBIDDEN_FUNCS[name]))

    for line_no, lit in strings:
        if is_hardcoded_tmp_literal(lit):
            bad.append(
                '%s:%d: hardcoded "/tmp/" literal ("%s") must use DOLTLITE_TEST_TMPDIR from test/lib/test_tmpdir.h'
                % (fname, line_no, lit)
            )

if bad:
    print('\n'.join(bad))
    sys.exit(1)

print('lint_c_test_helpers: ok (%d files)' % len(targets))
PY
