#!/usr/bin/env bash
# Static analysis runner for DoltLite-owned C sources using GCC -fanalyzer
# (SQLite testing methodology §11).
#
# Runs GCC -fanalyzer across every DoltLite-authored C source file in src/
# using the real configured Makefile flags (T.cc.sqlite + per-file -I paths),
# produces a structured summary of all -Wanalyzer-* warnings by category and
# (file, function, warning-kind), and enforces a regression ratchet against
# test/static_analysis_baseline.txt.
#
# Usage:
#   bash test/run_static_analysis.sh [options] [src/file.c ...]
#
# Options:
#   --build-dir <DIR>    Use an existing configured out-of-tree build directory
#                        (default: configure in a temporary directory)
#   --cc <COMPILER>      GCC compiler supporting -fanalyzer (default: $CC or gcc)
#   --jobs <N>           Parallel worker count (default: $STATIC_ANALYSIS_JOBS or nproc)
#   --timeout <N>        Per-file timeout in seconds (default: $STATIC_ANALYSIS_TIMEOUT or 120)
#   --baseline <FILE>    Baseline ratchet file (default: test/static_analysis_baseline.txt)
#   --no-baseline        Enforce zero -Wanalyzer-* warnings (ignore baseline)
#   --update-baseline    Rewrite --baseline from the current full-tree run
#   --log-out <FILE>     Write full raw GCC -fanalyzer diagnostics to FILE
#   -h, --help           Show this help text
#
# Environment variables:
#   CC                       GCC compiler path (default: gcc)
#   STATIC_ANALYSIS_JOBS     Parallel workers (default: nproc or 4)
#   STATIC_ANALYSIS_TIMEOUT  Per-file wall-clock timeout in seconds (default: 120)

set -euo pipefail

# Force ASCII diagnostics from GCC so function names never depend on host locale
# (e.g. C.UTF-8 emits Unicode curly quotes ‘foo’ instead of 'foo').
export LC_ALL=C

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"

usage() {
  sed -n '2,29p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//' >&2
}

default_jobs() {
  local n=""
  if command -v nproc >/dev/null 2>&1; then
    n="$(nproc 2>/dev/null || true)"
  elif command -v getconf >/dev/null 2>&1; then
    n="$(getconf _NPROCESSORS_ONLN 2>/dev/null || true)"
  fi
  case "$n" in
    ''|0|*[!0-9]*) echo 4 ;;
    *) echo "$n" ;;
  esac
}

BUILD_DIR=""
COMPILER="${CC:-gcc}"
JOBS="${STATIC_ANALYSIS_JOBS:-$(default_jobs)}"
PER_FILE_TIMEOUT="${STATIC_ANALYSIS_TIMEOUT:-120}"
BASELINE_FILE="$SCRIPT_DIR/static_analysis_baseline.txt"
USE_BASELINE=1
UPDATE_BASELINE=0
LOG_OUT=""
TARGET_FILES=()

while [ $# -gt 0 ]; do
  case "$1" in
    --build-dir)
      [ $# -ge 2 ] || { echo "ERROR: $1 requires a value" >&2; usage; exit 2; }
      BUILD_DIR="$2"
      shift 2
      ;;
    --build-dir=*)
      BUILD_DIR="${1#*=}"
      shift
      ;;
    --cc)
      [ $# -ge 2 ] || { echo "ERROR: $1 requires a value" >&2; usage; exit 2; }
      COMPILER="$2"
      shift 2
      ;;
    --cc=*)
      COMPILER="${1#*=}"
      shift
      ;;
    --jobs)
      [ $# -ge 2 ] || { echo "ERROR: $1 requires a value" >&2; usage; exit 2; }
      JOBS="$2"
      shift 2
      ;;
    --jobs=*)
      JOBS="${1#*=}"
      shift
      ;;
    --timeout)
      [ $# -ge 2 ] || { echo "ERROR: $1 requires a value" >&2; usage; exit 2; }
      PER_FILE_TIMEOUT="$2"
      shift 2
      ;;
    --timeout=*)
      PER_FILE_TIMEOUT="${1#*=}"
      shift
      ;;
    --baseline)
      [ $# -ge 2 ] || { echo "ERROR: $1 requires a value" >&2; usage; exit 2; }
      BASELINE_FILE="$2"
      USE_BASELINE=1
      shift 2
      ;;
    --baseline=*)
      BASELINE_FILE="${1#*=}"
      USE_BASELINE=1
      shift
      ;;
    --no-baseline)
      USE_BASELINE=0
      shift
      ;;
    --update-baseline)
      UPDATE_BASELINE=1
      shift
      ;;
    --log-out)
      [ $# -ge 2 ] || { echo "ERROR: $1 requires a value" >&2; usage; exit 2; }
      LOG_OUT="$2"
      shift 2
      ;;
    --log-out=*)
      LOG_OUT="${1#*=}"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      while [ $# -gt 0 ]; do
        TARGET_FILES+=("$1")
        shift
      done
      ;;
    -*)
      echo "ERROR: unknown option: $1" >&2
      usage
      exit 2
      ;;
    *)
      TARGET_FILES+=("$1")
      shift
      ;;
  esac
done

case "$JOBS" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid --jobs count: $JOBS" >&2
    exit 2
    ;;
esac
case "$PER_FILE_TIMEOUT" in
  ''|0|*[!0-9]*)
    echo "ERROR: invalid --timeout seconds: $PER_FILE_TIMEOUT" >&2
    exit 2
    ;;
esac

if [ "$UPDATE_BASELINE" -eq 1 ] && [ "${#TARGET_FILES[@]}" -gt 0 ]; then
  echo "ERROR: --update-baseline cannot be combined with explicit file arguments" >&2
  exit 2
fi

if ! command -v "$COMPILER" >/dev/null 2>&1; then
  echo "ERROR: compiler not found: $COMPILER" >&2
  exit 2
fi

if ! command -v python3 >/dev/null 2>&1; then
  echo "ERROR: python3 is required to parse -fanalyzer diagnostics" >&2
  exit 2
fi

# Verify compiler supports GCC -fanalyzer before spending time configuring.
if ! printf 'int doltlite_sa_probe(void){ return 0; }\n' \
     | "$COMPILER" -x c -fanalyzer -c - -o /dev/null >/dev/null 2>&1; then
  echo "ERROR: compiler '$COMPILER' does not support -fanalyzer (GCC >= 10 required)." >&2
  "$COMPILER" --version >&2 || true
  exit 2
fi

TMP_ROOT="$(mktemp -d "${TMPDIR:-/tmp}/doltlite-static-analysis.XXXXXX")"
cleanup() {
  rm -rf "$TMP_ROOT"
}
trap cleanup EXIT

LOGS_DIR="$TMP_ROOT/logs"
mkdir -p "$LOGS_DIR"

OWNED_BUILD=0
if [ -z "$BUILD_DIR" ]; then
  BUILD_DIR="$TMP_ROOT/build"
  OWNED_BUILD=1
  mkdir -p "$BUILD_DIR"
  echo "=== Configuring temporary out-of-tree build in $BUILD_DIR ==="
  (
    cd "$BUILD_DIR"
    CC="$COMPILER" "$REPO_ROOT/configure" >/dev/null
  )
else
  if [ ! -d "$BUILD_DIR" ] || [ ! -f "$BUILD_DIR/Makefile" ]; then
    echo "ERROR: --build-dir must point to a configured build directory with a Makefile: $BUILD_DIR" >&2
    exit 2
  fi
  BUILD_DIR="$(cd "$BUILD_DIR" && pwd)"
fi

echo "=== Ensuring generated SQLite headers exist ==="
make -C "$BUILD_DIR" -j"$JOBS" sqlite3.h opcodes.h parse.h keywordhash.h >/dev/null

# Extract exact T.cc.sqlite from the configured Makefile using GNU Make's
# $(info ...) so embedded shell quotes (e.g. -DDOLTLITE_VERSION='"dev"')
# remain intact.
TCC_RAW="$(make -C "$BUILD_DIR" -s --eval='doltlite_sa_print_tcc:; $(info $(T.cc.sqlite))' doltlite_sa_print_tcc | head -n 1)"
if [ -z "$TCC_RAW" ]; then
  echo "ERROR: failed to extract T.cc.sqlite from $BUILD_DIR/Makefile" >&2
  exit 2
fi

# Replace the leading compiler token with our validated GCC compiler so
# `CC=gcc-13` or `--cc gcc-13` always drives the analyzer.
TCC_ARGS="${TCC_RAW#* }"
TCC_CMD="$(printf '%q' "$COMPILER") $TCC_ARGS"

# Authoritative list of DoltLite-owned C source files in src/
# (matches test/lib/check_func_len.py + doltlite.mk + main.mk).
collect_owned_files() {
  local f
  local found=()
  shopt -s nullglob
  for f in \
    "$REPO_ROOT"/src/doltlite*.c \
    "$REPO_ROOT"/src/prolly_*.c \
    "$REPO_ROOT"/src/chunk_*.c \
    "$REPO_ROOT"/src/pager_shim.c \
    "$REPO_ROOT"/src/sortkey.c \
    "$REPO_ROOT"/src/btree_orig_api.c \
    "$REPO_ROOT"/src/remotesrv_main.c \
    "$REPO_ROOT"/src/shell_wrapper.c
  do
    [ -f "$f" ] && found+=("src/$(basename "$f")")
  done
  shopt -u nullglob
  printf '%s\n' "${found[@]}" | LC_ALL=C sort -u
}

FILES=()
if [ "${#TARGET_FILES[@]}" -eq 0 ]; then
  while IFS= read -r rel; do
    [ -n "$rel" ] && FILES+=("$rel")
  done < <(collect_owned_files)
else
  for arg in "${TARGET_FILES[@]}"; do
    if [ -f "$arg" ]; then
      abs="$(cd "$(dirname "$arg")" && pwd)/$(basename "$arg")"
    elif [ -f "$REPO_ROOT/$arg" ]; then
      abs="$REPO_ROOT/$arg"
    else
      echo "ERROR: source file not found: $arg" >&2
      exit 2
    fi
    case "$abs" in
      "$REPO_ROOT"/*) rel="${abs#"$REPO_ROOT"/}" ;;
      *) rel="$abs" ;;
    esac
    FILES+=("$rel")
  done
fi

if [ "${#FILES[@]}" -eq 0 ]; then
  echo "ERROR: no source files selected for static analysis" >&2
  exit 2
fi

GCC_VER="$("$COMPILER" --version | head -n 1)"
echo "=== GCC -fanalyzer static analysis ==="
echo "Compiler: $GCC_VER"
echo "Files:    ${#FILES[@]} DoltLite C sources (jobs=$JOBS, timeout=${PER_FILE_TIMEOUT}s/file)"

TIMEOUT_PREFIX=""
if command -v timeout >/dev/null 2>&1; then
  TIMEOUT_PREFIX="timeout $PER_FILE_TIMEOUT"
fi

# Worker script executed in parallel via xargs -P.
WORKER_SCRIPT="$TMP_ROOT/analyze_one.sh"
cat > "$WORKER_SCRIPT" << 'EOF'
#!/usr/bin/env bash
set -u
rel="$1"
base="$(basename "$rel")"
case "$rel" in
  /*) src="$rel" ;;
  *) src="$SA_REPO_ROOT/$rel" ;;
esac

extra=""
case "$base" in
  prolly_hash.c)    extra="-I$SA_REPO_ROOT/ext/blake3" ;;
  doltlite_creds.c) extra="-I$SA_REPO_ROOT/ext/ed25519" ;;
  doltlite_tls.c)   extra="-I$SA_REPO_ROOT/ext/mbedtls/include" ;;
esac

safe_id="$(printf '%s' "$rel" | tr '/.' '__')"
log="$SA_LOGS_DIR/${safe_id}.log"
meta="$SA_LOGS_DIR/${safe_id}.meta"

t0="$(date +%s)"
rc=0
(
  cd "$SA_BUILD_DIR"
  if [ -n "$SA_TIMEOUT_PREFIX" ]; then
    $SA_TIMEOUT_PREFIX bash -c "$SA_TCC_CMD $extra -fanalyzer -fdiagnostics-color=never -c \"\$1\" -o /dev/null" _ "$src"
  else
    bash -c "$SA_TCC_CMD $extra -fanalyzer -fdiagnostics-color=never -c \"\$1\" -o /dev/null" _ "$src"
  fi
) >"$log" 2>&1 || rc=$?
t1="$(date +%s)"
dur=$((t1 - t0))

printf '%d\t%d\t%s\t%s\n' "$rc" "$dur" "$rel" "$log" > "$meta"
EOF
chmod +x "$WORKER_SCRIPT"

start_all="$(date +%s)"
printf '%s\n' "${FILES[@]}" | \
  SA_REPO_ROOT="$REPO_ROOT" \
  SA_BUILD_DIR="$BUILD_DIR" \
  SA_LOGS_DIR="$LOGS_DIR" \
  SA_TCC_CMD="$TCC_CMD" \
  SA_TIMEOUT_PREFIX="$TIMEOUT_PREFIX" \
  xargs -P "$JOBS" -n 1 "$WORKER_SCRIPT"
end_all="$(date +%s)"
total_dur=$((end_all - start_all))

COMBINED_LOG="$TMP_ROOT/fanalyzer_all.log"
: > "$COMBINED_LOG"

META_ALL="$TMP_ROOT/meta_all.tsv"
cat "$LOGS_DIR"/*.meta | LC_ALL=C sort -t $'\t' -k3,3 > "$META_ALL"

while IFS=$'\t' read -r rc dur rel log; do
  if [ -s "$log" ]; then
    {
      echo "=== FILE: $rel ==="
      cat "$log"
    } >> "$COMBINED_LOG"
  fi
done < "$META_ALL"

if [ -n "$LOG_OUT" ]; then
  mkdir -p "$(dirname "$LOG_OUT")"
  cp "$COMBINED_LOG" "$LOG_OUT"
  echo "Raw diagnostics written to: $LOG_OUT"
fi

# Parse diagnostics, print structured summary, and evaluate baseline ratchet.
python3 - "$META_ALL" "$COMBINED_LOG" "$BASELINE_FILE" "$USE_BASELINE" "$UPDATE_BASELINE" "$total_dur" "${#TARGET_FILES[@]}" << 'PY'
import os
import re
import sys
from collections import Counter, defaultdict

meta_path = sys.argv[1]
log_path = sys.argv[2]
baseline_path = sys.argv[3]
use_baseline = int(sys.argv[4]) == 1
update_baseline = int(sys.argv[5]) == 1
total_dur = int(sys.argv[6])
is_subset = int(sys.argv[7]) > 0

files_meta = []
compile_failures = []
with open(meta_path, encoding="utf-8", errors="replace") as fh:
    for line in fh:
        line = line.rstrip("\n")
        if not line:
            continue
        rc_s, dur_s, rel, logfile = line.split("\t", 3)
        rc = int(rc_s)
        dur = int(dur_s)
        files_meta.append((rc, dur, rel, logfile))
        if rc != 0:
            compile_failures.append((rc, dur, rel, logfile))

analyzed_files = {rel for _, _, rel, _ in files_meta}

# Parse GCC -fanalyzer warnings per analyzed file.
cur_file = None
cur_func = "<top>"
by_kind = Counter()
by_file = Counter()
by_key = Counter()  # (file, func, kind) -> count
file_raw_blocks = defaultdict(list)

file_hdr_re = re.compile(r"^=== FILE: (\S+) ===$")
func_re = re.compile(r"In function ['\u2018]([^'\u2019]+)['\u2019]")
warn_re = re.compile(r": warning: .* \[(-Wanalyzer-[a-z0-9-]+)\]")

with open(log_path, encoding="utf-8", errors="replace") as fh:
    for line in fh:
        m = file_hdr_re.match(line)
        if m:
            cur_file = m.group(1)
            cur_func = "<top>"
            continue
        if cur_file is not None:
            file_raw_blocks[cur_file].append(line)
        mf = func_re.search(line)
        if mf:
            # Strip GCC IPA clone suffixes (.part.0, .isra.0, .constprop.0)
            cur_func = mf.group(1).split(".")[0]
            continue
        mw = warn_re.search(line)
        if mw and cur_file is not None:
            kind = mw.group(1)
            by_kind[kind] += 1
            by_file[cur_file] += 1
            by_key[(cur_file, cur_func, kind)] += 1

total_files = len(files_meta)
files_with_warnings = len(by_file)
clean_files = total_files - files_with_warnings
total_warnings = sum(by_kind.values())

print("")
print(f"=== Static Analysis Summary ({total_files} files in {total_dur}s) ===")
print(f"  Clean files:         {clean_files}/{total_files}")
print(f"  Files with warnings: {files_with_warnings}/{total_files}")
print(f"  Total -Wanalyzer-*:  {total_warnings}")
print(f"  Compile failures:    {len(compile_failures)}")

if by_kind:
    print("")
    print("Warnings by class:")
    for kind, cnt in sorted(by_kind.items(), key=lambda x: (-x[1], x[0])):
        print(f"  {cnt:4d}  {kind}")

slowest = sorted(files_meta, key=lambda x: (-x[1], x[2]))[:5]
if slowest:
    print("")
    print("Slowest 5 files:")
    for rc, dur, rel, _ in slowest:
        print(f"  {dur:3d}s  {rel} (rc={rc})")

if compile_failures:
    print("")
    print("ERROR: one or more files failed compilation or timed out:", file=sys.stderr)
    for rc, dur, rel, logfile in compile_failures:
        reason = "TIMEOUT" if rc == 124 else f"rc={rc}"
        print(f"  FAIL: {rel} ({reason}, {dur}s)", file=sys.stderr)
        if os.path.isfile(logfile):
            with open(logfile, encoding="utf-8", errors="replace") as lf:
                content = lf.read().strip()
            if content:
                print(f"--- {rel} ---", file=sys.stderr)
                print(content, file=sys.stderr)
    sys.exit(1)

if update_baseline:
    header = []
    if os.path.isfile(baseline_path):
        with open(baseline_path, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if line.startswith("#") or not line.strip():
                    header.append(line)
                else:
                    break
    if not header:
        header = [
            "# GCC -fanalyzer baseline ratchet for DoltLite-owned C sources.\n",
            "# Format: <file> <function> <warning-kind> <max-count>\n",
            "\n",
        ]
    with open(baseline_path, "w", encoding="utf-8") as fh:
        for hline in header:
            fh.write(hline)
        if header and header[-1].strip() != "":
            fh.write("\n")
        for (rel, func, kind), cnt in sorted(by_key.items()):
            fh.write(f"{rel} {func} {kind} {cnt}\n")
    print(f"\nUpdated baseline: {baseline_path} ({len(by_key)} entries, {total_warnings} warnings)")
    sys.exit(0)

baseline = {}
if use_baseline:
    if not os.path.isfile(baseline_path):
        print(f"ERROR: baseline file not found: {baseline_path}", file=sys.stderr)
        sys.exit(2)
    with open(baseline_path, encoding="utf-8", errors="replace") as fh:
        for lineno, raw in enumerate(fh, 1):
            stripped = raw.split("#", 1)[0].strip()
            if not stripped:
                continue
            parts = stripped.split()
            if len(parts) != 4:
                print(
                    f"ERROR: malformed baseline line {baseline_path}:{lineno}: {raw.rstrip()}",
                    file=sys.stderr,
                )
                sys.exit(2)
            rel, func, kind, cnt_s = parts
            try:
                cnt = int(cnt_s)
            except ValueError:
                print(
                    f"ERROR: invalid count at {baseline_path}:{lineno}: {cnt_s}",
                    file=sys.stderr,
                )
                sys.exit(2)
            key = (rel, func, kind)
            if key in baseline:
                print(
                    f"ERROR: duplicate baseline entry at {baseline_path}:{lineno}: {key}",
                    file=sys.stderr,
                )
                sys.exit(2)
            baseline[key] = cnt

regressions = []
tightenings = []
for key, cnt in sorted(by_key.items()):
    allowed = baseline.get(key, 0) if use_baseline else 0
    if cnt > allowed:
        regressions.append((key, cnt, allowed))

if use_baseline:
    for key, allowed in sorted(baseline.items()):
        rel = key[0]
        if is_subset and rel not in analyzed_files:
            continue
        cnt = by_key.get(key, 0)
        if cnt < allowed:
            tightenings.append((key, cnt, allowed))

if by_key:
    print("")
    print("Warnings by (file, function, class):")
    for (rel, func, kind), cnt in sorted(by_key.items()):
        if use_baseline:
            allowed = baseline.get((rel, func, kind), 0)
            tag = "NEW/REGRESSED" if cnt > allowed else "baseline"
            print(f"  {cnt:2d}/{allowed:<2d} [{tag}] {rel} {func} {kind}")
        else:
            print(f"  {cnt:2d}  {rel} {func} {kind}")

if tightenings:
    print("")
    print(f"NOTE: {len(tightenings)} baseline entry(ies) can be tightened (run --update-baseline):")
    for (rel, func, kind), cnt, allowed in tightenings:
        print(f"  {cnt:2d}/{allowed:<2d}  {rel} {func} {kind}")

if regressions:
    print("")
    print(f"ERROR: {len(regressions)} NEW or REGRESSED -Wanalyzer-* finding(s):", file=sys.stderr)
    bad_files = []
    for (rel, func, kind), cnt, allowed in regressions:
        print(f"  REGRESSION: {rel} {func} {kind}: got {cnt}, allowed {allowed}", file=sys.stderr)
        if rel not in bad_files:
            bad_files.append(rel)
    print("", file=sys.stderr)
    print("=== Raw diagnostics for regressed file(s) ===", file=sys.stderr)
    for rel in bad_files:
        print(f"--- {rel} ---", file=sys.stderr)
        sys.stderr.write("".join(file_raw_blocks.get(rel, [])))
    sys.exit(1)

if use_baseline:
    print(
        f"\nOK: static analysis passed ({total_files} files, {total_warnings} baseline warnings, 0 regressions)."
    )
else:
    print(f"\nOK: static analysis passed with 0 warnings across {total_files} files.")
sys.exit(0)
PY
