#!/usr/bin/env bash
# Internal SQL in src/doltlite_*.c must not use pragma_* table-valued
# functions, must schema-qualify dolt_* and sqlite_master/schema/sequence
# references (main. or "%w".), and must match sqlite_master/schema/sequence
# name/tbl_name lookups with COLLATE NOCASE.
set -u
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

if [ "${1:-}" = "--selftest" ]; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  mkdir -p "$tmp/src"
  cat > "$tmp/src/doltlite_ok.c" <<'C'
void ok(sqlite3 *db){
  /* SELECT * FROM sqlite_master WHERE name=? in a comment is ignored. */
  // SELECT * FROM dolt_branches in a line comment is ignored.
  const char *a = "SELECT sql FROM main.sqlite_master "
                  "WHERE type='table' AND name=?1 COLLATE NOCASE";
  const char *b = "SELECT sql FROM \"%w\".sqlite_master "
                  "WHERE type=%Q AND name=%Q COLLATE NOCASE AND tbl_name=%Q COLLATE NOCASE";
  const char *c = "SELECT 1 FROM main.dolt_status";
  const char *d = "INSERT INTO main.sqlite_sequence(name, seq) VALUES(?1, ?2)";
  const char *e = "expected: CREATE TABLE dolt_foo(a INT)";
  const char *f = "CREATE TABLE dolt_foo is not supported";
  const char *g = "SELECT type, name, sql FROM main.sqlite_schema "
                  "WHERE type IN ('view','trigger')";
  (void)a; (void)b; (void)c; (void)d; (void)e; (void)f; (void)g;
}
C
  cat > "$tmp/src/doltlite_docs.c" <<'C'
const char *doc = "SELECT * FROM dolt_log; SELECT * FROM pragma_table_info('t');";
C
  fail=0
  if ! bash "$0" "$tmp/src"; then
    echo "selftest: clean tree was rejected"
    fail=1
  fi

  cat > "$tmp/src/doltlite_bad_pragma.c" <<'C'
const char *z = "SELECT name FROM pragma_table_info('t')";
C
  out=$(bash "$0" "$tmp/src" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'pragma_table_info'; then
    echo "selftest: pragma_* query was accepted"
    fail=1
  fi
  rm -f "$tmp/src/doltlite_bad_pragma.c"

  cat > "$tmp/src/doltlite_bad_dolt.c" <<'C'
const char *z = "SELECT * FROM dolt_branches";
C
  out=$(bash "$0" "$tmp/src" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'unqualified dolt_'; then
    echo "selftest: unqualified dolt_* query was accepted"
    fail=1
  fi
  rm -f "$tmp/src/doltlite_bad_dolt.c"

  cat > "$tmp/src/doltlite_bad_master.c" <<'C'
const char *z = "SELECT name FROM sqlite_master WHERE type='table'";
C
  out=$(bash "$0" "$tmp/src" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'unqualified sqlite_master'; then
    echo "selftest: unqualified sqlite_master query was accepted"
    fail=1
  fi
  rm -f "$tmp/src/doltlite_bad_master.c"

  cat > "$tmp/src/doltlite_bad_nocase.c" <<'C'
const char *z = "SELECT sql FROM main.sqlite_schema "
                "WHERE type='table' AND name=?1";
C
  out=$(bash "$0" "$tmp/src" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'COLLATE NOCASE'; then
    echo "selftest: sqlite_schema name lookup without COLLATE NOCASE was accepted"
    fail=1
  fi
  rm -f "$tmp/src/doltlite_bad_nocase.c"

  if [ "$fail" -ne 0 ]; then
    exit 1
  fi
  echo "lint_sql_qualification: selftest passed"
  exit 0
fi

src_dir="${1:-$REPO_ROOT/src}"
python3 - "$src_dir" <<'PY'
import glob
import os
import re
import sys

TOKEN_RE = re.compile(
    r'/\*.*?\*/'
    r'|//[^\n]*'
    r'|"(?:\\.|[^"\\\n])*"'
    r"|'(?:\\.|[^'\\\n])*'",
    re.S,
)

PRAGMA_RE = re.compile(r'\b(pragma_[a-z0-9_]+)\b', re.I)

UNQUAL_DOLT_RE = re.compile(
    r'\b(FROM|INTO|UPDATE|JOIN|TABLE)\s+(?:IF\s+(?:NOT\s+)?EXISTS\s+)?["`\[]?(dolt_[a-z0-9_]*)',
    re.I,
)

ERROR_MSG_RE = re.compile(
    r'(?:expected:\s*CREATE\s+TABLE\s+dolt_|is\s+not\s+supported)',
    re.I,
)

UNQUAL_SQLITE_RE = re.compile(
    r'\b(FROM|INTO|UPDATE)\s+(sqlite_(?:master|schema|sequence))\b',
    re.I,
)

SQLITE_CAT_RE = re.compile(r'\bsqlite_(?:master|schema|sequence)\b', re.I)
NAME_EQ_RE = re.compile(
    r"\b(name|tbl_name)\s*=\s*(?:\?[0-9]*(?![0-9])|'%q'|%Q)(?!\s+COLLATE\s+NOCASE\b)",
    re.I,
)

def unescape_c_string(raw):
    inner = raw[1:-1]
    return re.sub(r'\\(.)', r'\1', inner)

def extract_string_literals(text):
    """Yield (start_line, concatenated_value) for each C string literal."""
    pos = 0
    line = 1
    cur_line = None
    parts = []
    for m in TOKEN_RE.finditer(text):
        gap = text[pos:m.start()]
        tok = m.group(0)
        if tok.startswith('"'):
            if parts and gap.strip() == "":
                parts.append(unescape_c_string(tok))
            else:
                if parts:
                    yield cur_line, "".join(parts)
                cur_line = line + gap.count("\n")
                parts = [unescape_c_string(tok)]
        elif tok.startswith("/*") or tok.startswith("//"):
            if parts and gap.strip() != "":
                yield cur_line, "".join(parts)
                parts = []
                cur_line = None
        else:
            if parts:
                yield cur_line, "".join(parts)
                parts = []
                cur_line = None
        line += gap.count("\n") + tok.count("\n")
        pos = m.end()
    if parts:
        yield cur_line, "".join(parts)

def scan(src_dir):
    hits = []
    paths = sorted(glob.glob(os.path.join(src_dir, "doltlite_*.c")))
    for path in paths:
        base = os.path.basename(path)
        if base == "doltlite_docs.c":
            continue
        text = open(path, errors="replace").read()
        for ln, s in extract_string_literals(text):
            m = PRAGMA_RE.search(s)
            if m:
                hits.append(f"{base}:{ln}: forbidden {m.group(1)} in SQL literal")
            if not ERROR_MSG_RE.search(s):
                m = UNQUAL_DOLT_RE.search(s)
                if m:
                    hits.append(
                        f"{base}:{ln}: unqualified {m.group(2)} after {m.group(1)} "
                        f"(qualify with main. or \"%w\".)"
                    )
            m = UNQUAL_SQLITE_RE.search(s)
            if m:
                hits.append(
                    f"{base}:{ln}: unqualified {m.group(2)} after {m.group(1)} "
                    f"(qualify with main. or \"%w\".)"
                )
            if SQLITE_CAT_RE.search(s):
                m = NAME_EQ_RE.search(s)
                if m:
                    hits.append(
                        f"{base}:{ln}: sqlite_master/schema/sequence {m.group(1)}= "
                        f"lookup missing COLLATE NOCASE"
                    )
    return hits

src_dir = sys.argv[1]
hits = scan(src_dir)
if hits:
    print("lint_sql_qualification: SQL qualification / COLLATE NOCASE violations:")
    for hit in hits:
        print("  " + hit)
    sys.exit(1)
print("lint_sql_qualification: ok")
PY
