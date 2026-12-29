#!/usr/bin/env bash
# Prevent #6638-class busy_timeout bypasses: direct calls to
# csOsLockExclusive(), csFileLock(), or sqlite3OsLock() in DoltLite-owned
# code must either go through csAcquirePublishLock() / csFileLockWithBusy()
# (which honor busy_timeout) or be explicitly allowlisted as a low-level
# lock primitive or best-effort non-blocking path.
set -u
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

if [ "${1:-}" = "--selftest" ]; then
  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  mkdir -p "$tmp/src"
  cat > "$tmp/src/chunk_ok.c" <<'C'
int csFileLockWithBusy(void *p){
  /* csOsLockExclusive(p, 0) in a comment is not a call. */
  const char *z = "sqlite3OsLock(p, 1)";
  return csFileLock(p);
}
int csCaller(void *p){
  return csAcquirePublishLock(p, 0, 0);
}
C
  printf 'src/chunk_ok.c:csFileLockWithBusy\n' > "$tmp/allow.txt"
  fail=0
  if ! bash "$0" "$tmp" "$tmp/allow.txt"; then
    echo "selftest: clean tree was rejected"
    fail=1
  fi

  cat > "$tmp/src/doltlite_bad_excl.c" <<'C'
int badExcl(void *p){
  return csOsLockExclusive(p, 100);
}
C
  out=$(bash "$0" "$tmp" "$tmp/allow.txt" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'badExcl'; then
    echo "selftest: unallowlisted csOsLockExclusive was accepted"
    fail=1
  fi
  rm -f "$tmp/src/doltlite_bad_excl.c"

  cat > "$tmp/src/doltlite_bad_filelock.c" <<'C'
int badFileLock(void *p){
  return csFileLock(p);
}
C
  out=$(bash "$0" "$tmp" "$tmp/allow.txt" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'badFileLock'; then
    echo "selftest: unallowlisted csFileLock was accepted"
    fail=1
  fi
  rm -f "$tmp/src/doltlite_bad_filelock.c"

  cat > "$tmp/src/prolly_bad_oslock.c" <<'C'
int badOsLock(void *p){
  return sqlite3OsLock(p, 1);
}
C
  out=$(bash "$0" "$tmp" "$tmp/allow.txt" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'badOsLock'; then
    echo "selftest: unallowlisted sqlite3OsLock was accepted"
    fail=1
  fi
  rm -f "$tmp/src/prolly_bad_oslock.c"

  printf 'src/chunk_ok.c:csFileLockWithBusy\nsrc/chunk_ok.c:staleFunc\n' > "$tmp/allow.txt"
  out=$(bash "$0" "$tmp" "$tmp/allow.txt" 2>&1)
  if [ $? -eq 0 ] || ! printf '%s\n' "$out" | grep -q 'staleFunc'; then
    echo "selftest: stale allowlist entry was accepted"
    fail=1
  fi

  if [ "$fail" -ne 0 ]; then
    exit 1
  fi
  echo "lint_lock_busy: selftest passed"
  exit 0
fi

root="${1:-$REPO_ROOT}"
allow="${2:-$REPO_ROOT/test/lint_lock_busy_allow.txt}"
python3 - "$root" "$allow" <<'PY'
import glob, os, re, sys

PRIMS = ("csOsLockExclusive", "csFileLock", "sqlite3OsLock")
TOKEN_RE = re.compile(r'/\*.*?\*/|//[^\n]*|"(?:\\.|[^"\\\n])*"'
                      r"|'(?:\\.|[^'\\\n])*'", re.S)
DEF_RE = re.compile(r"^(?:static\s+)?[A-Za-z_][^;=()]*?\b([A-Za-z_]\w*)\s*\(")
PRIM_RE = re.compile(r"\b(%s)\s*\(" % "|".join(PRIMS))

def blank(text):
    return TOKEN_RE.sub(lambda m: re.sub(r"[^\n]", " ", m.group(0)), text)

def parse(path):
    text = blank(open(path, errors="replace").read())
    funcs = []
    depth = 0
    pending = None
    cur = None
    for ln, line in enumerate(text.split("\n"), 1):
        if depth == 0:
            m = DEF_RE.match(line)
            if m and m.group(1) not in ("if", "for", "while", "switch", "return"):
                pending = (m.group(1), ln)
        open_idx = -1
        for i, ch in enumerate(line):
            if ch == "{":
                if depth == 0 and pending:
                    cur = {"name": pending[0], "line": pending[1], "body": []}
                    funcs.append(cur)
                    open_idx = i
                depth += 1
            elif ch == "}":
                depth -= 1
                if depth == 0:
                    cur = None
                    pending = None
        if cur is not None and depth > 0:
            body_part = line[open_idx + 1:] if open_idx >= 0 else line
            cur["body"].append((ln, body_part))
    return funcs

def scan(root, allowed):
    patterns = (
        os.path.join(root, "src", "chunk_*.c"),
        os.path.join(root, "src", "doltlite_*.c"),
        os.path.join(root, "src", "prolly_*.c"),
        os.path.join(root, "src", "doltlite.c"),
        os.path.join(root, "src", "pager_shim.c"),
    )
    files = sorted({p for pat in patterns for p in glob.glob(pat)})
    hits = []
    used = set()
    for path in files:
        rel = os.path.relpath(path, root)
        for f in parse(path):
            key = "%s:%s" % (rel, f["name"])
            for ln, line in f["body"]:
                for m in PRIM_RE.finditer(line):
                    if key in allowed:
                        used.add(key)
                    else:
                        hits.append("%s:%d: %s() calls %s()" % (
                            rel, ln, f["name"], m.group(1)))
    stale = sorted(a for a in allowed if a not in used)
    return hits, stale

root, allow_path = sys.argv[1], sys.argv[2]
allowed = set()
for line in open(allow_path):
    line = line.strip()
    if line and not line.startswith("#"):
        allowed.add(line)

hits, stale = scan(root, allowed)
if hits or stale:
    print("lint_lock_busy: direct lock calls bypassing busy_timeout found")
    for hit in hits:
        print("  " + hit)
    for entry in stale:
        print("  stale allowlist entry: " + entry)
    print("  use csAcquirePublishLock() or csFileLockWithBusy() so "
          "PRAGMA busy_timeout is honored, or document a low-level / "
          "best-effort site in test/lint_lock_busy_allow.txt")
    sys.exit(1)
print("lint_lock_busy: ok")
PY
