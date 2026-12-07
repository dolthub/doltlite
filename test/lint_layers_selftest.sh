#!/usr/bin/env bash

# Guards after the verdict never run. Structural check plus behavioural rejects.

set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$HERE/.." && pwd)"
LINT="$HERE/lint_layers.sh"
SRC="$REPO_ROOT/src"

PASS=0
FAIL=0
ERRORS=""
ok() { PASS=$((PASS+1)); }
bad() { FAIL=$((FAIL+1)); ERRORS="$ERRORS\nFAIL: $1\n  $2"; }

echo "=== lint_layers self-test ==="


verdict_line=$(grep -n '^NFAIL=' "$LINT" | head -1 | cut -d: -f1)
if [ -z "$verdict_line" ]; then
  bad "verdict_line_found" "no NFAIL= line in lint_layers.sh; update this self-test"
else
  ok
  stranded=$(awk -v v="$verdict_line" 'NR>v && /lint "/ {print NR": "$0}' "$LINT")
  if [ -n "$stranded" ]; then
    bad "no_guard_after_verdict" \
        "these guards sit below the verdict at line $verdict_line and can never run:
$stranded"
  else
    ok
  fi
fi


WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

# Abort if the fixture is incomplete rather than reporting false coverage.
setup_failed() {
  echo "SETUP FAILED: $1" >&2
  echo "  The behavioural checks below would pass against an incomplete fixture" >&2
  echo "  and prove nothing, so this is an error rather than a test failure." >&2
  exit 2
}

cp_err="$WORK/.cp.err"
if ! cp "$SRC"/*.c "$SRC"/*.h "$WORK"/ 2>"$cp_err"; then
  setup_failed "could not copy src/ into $WORK:
$(sed 's/^/    /' "$cp_err")"
fi
rm -f "$cp_err"

# cp can succeed after a partial copy; compare counts.
want=$(ls "$SRC"/*.c "$SRC"/*.h 2>/dev/null | wc -l | tr -d ' ')
got=$(ls "$WORK"/*.c "$WORK"/*.h 2>/dev/null | wc -l | tr -d ' ')
if [ "$want" -eq 0 ]; then
  setup_failed "no .c/.h files found in $SRC"
fi
if [ "$got" -ne "$want" ]; then
  setup_failed "fixture is incomplete: copied $got of $want files from $SRC"
fi

expect_clean() {
  local name="$1" out
  out=$(bash "$LINT" "$WORK" 2>&1)
  if [ $? -eq 0 ]; then ok; else bad "$name" "expected a clean pass, got:
$out"; fi
}

# The message must name the offending file.
expect_violation() {
  local name="$1" needle="$2" out rc
  out=$(bash "$LINT" "$WORK" 2>&1)
  rc=$?
  if [ "$rc" -eq 0 ]; then
    bad "$name" "expected a violation, but lint passed"
  elif ! grep -q -- "$needle" <<<"$out"; then
    bad "$name" "exited $rc but never mentioned '$needle':
$out"
  else
    ok
  fi
}

expect_clean "baseline_unperturbed_src_passes"

pad_to_exceed() {
  local path="$1" cap="$2"
  python3 - "$path" "$cap" <<'PY'
import sys
path, cap = sys.argv[1], int(sys.argv[2])
have = open(path).read().count("\n")
with open(path, "a") as fh:
    fh.write("\n".join(["/* pad */"] * (cap + 6 - have)) + "\n")
PY
}

# GUARDED is "<file>:<cap>" for required split files (must exist AND stay <= cap).
GUARDED="
chunk_store_io.c:1300
chunk_store_copy.c:500
chunk_store_lock.c:1500
chunk_store_refs_api.c:1350
prolly_btree_open.c:1250
prolly_btree_check.c:900
prolly_btree_catalog_serialize.c:1750
prolly_btree_catalog_stage.c:600
prolly_btree_cursor_count.c:900
prolly_btree_cursor_payload.c:1200
prolly_btree_savepoint.c:1200
prolly_btree_txn_coord.c:1050
prolly_btree_row.c:1300
prolly_btree_session.c:1150
doltlite_branches.c:600
doltlite_merge_pass1.c:1800
doltlite_merge_working.c:1000
doltlite_merge_constraints_unique.c:1150
doltlite_merge_constraints_check.c:400
doltlite_merge_constraints_fk.c:950
doltlite_merge_ddl_parse.c:900
doltlite_merge_ddl_compose.c:1350
doltlite_patch_schema.c:1150
doltlite_remotesrv_http.c:1750
doltlite_rebase_plan.c:1050
doltlite_rebase_replay.c:1350
doltlite_conflicts_resolve.c:1500
doltlite_remote_ops.c:2000
doltlite_remote_sync_sql.c:1750
doltlite_creds_sql.c:600
doltlite_http_wire.c:750
doltlite_vtab_util.c:1500
doltlite_backup.c:900
doltlite_vacuum_into.c:600
"

for entry in $GUARDED; do
  file="${entry%%:*}"
  cap="${entry##*:}"
  [ -f "$WORK/$file" ] || { bad "guarded_file_present:$file" "not in src/"; continue; }

  mv "$WORK/$file" "$WORK/.hidden"
  expect_violation "missing_is_rejected:$file" "$file"
  mv "$WORK/.hidden" "$WORK/$file"

  cp "$WORK/$file" "$WORK/.orig"
  pad_to_exceed "$WORK/$file" "$cap"
  expect_violation "oversized_is_rejected:$file" "$file"
  mv "$WORK/.orig" "$WORK/$file"
done

# CAPPED is "<file>:<cap>" for per-file mid-size, header, shim, and default ceilings.
CAPPED="
prolly_btree.c:1750
prolly_btree_mutation.c:1650
prolly_btree_state.c:1400
prolly_btree_cursor.c:1250
prolly_btree_txn.c:1250
prolly_mutate.c:1800
chunk_store.c:1600
chunk_wal.c:1650
chunk_staging.c:550
doltlite_merge_cmd.c:1400
doltlite_cmd.c:1850
doltlite_http_remote.c:1300
doltlite_diff_stat.c:1750
doltlite_rebase.c:1850
doltlite_conflicts.c:1400
doltlite_gc.c:1650
doltlite_patch.c:1700
doltlite_core.c:2000
doltlite_status.c:2100
doltlite_internal.h:750
doltlite_vtab_util.h:250
pager_shim.c:1050
sortkey.c:1750
"

for entry in $CAPPED; do
  file="${entry%%:*}"
  cap="${entry##*:}"
  [ -f "$WORK/$file" ] || { bad "capped_file_present:$file" "not in src/"; continue; }

  cp "$WORK/$file" "$WORK/.orig"
  pad_to_exceed "$WORK/$file" "$cap"
  expect_violation "oversized_is_rejected:$file" "$file"
  mv "$WORK/.orig" "$WORK/$file"
done

# Synthetic new files must be caught by the default catch-all ceilings.
SYNTHETIC="
doltlite_synthetic_cap_test.c:2100
prolly_btree_synthetic_cap_test.c:1800
prolly_synthetic_cap_test.c:1800
chunk_synthetic_cap_test.c:1800
"

for entry in $SYNTHETIC; do
  file="${entry%%:*}"
  cap="${entry##*:}"
  : > "$WORK/$file"
  pad_to_exceed "$WORK/$file" "$cap"
  expect_violation "synthetic_oversized_is_rejected:$file" "$file"
  rm -f "$WORK/$file"
done

# Per-function 200-line ceiling checks (#ifdef-aware, comment/string-aware,
# non-function struct initializers excluded).
FUNC_TEST="$WORK/doltlite_func_len_test.c"

python3 - "$FUNC_TEST" <<'PY'
import sys
with open(sys.argv[1], "w") as fh:
    fh.write("static int exactTwoHundred(\n  int x\n){\n")
    for _ in range(196):
        fh.write("  x++;\n")
    fh.write("}\n")
PY
expect_clean "func_len_200_lines_passes"

python3 - "$FUNC_TEST" <<'PY'
import sys
with open(sys.argv[1], "w") as fh:
    fh.write("static int tooLongFunc(\n  int x\n){\n")
    for _ in range(197):
        fh.write("  x++;\n")
    fh.write("}\n")
PY
expect_violation "func_len_201_lines_rejected" \
  "doltlite_func_len_test.c:1-201: function tooLongFunc is 201 lines — must stay at or below 200 lines"

python3 - "$FUNC_TEST" <<'PY'
import sys
with open(sys.argv[1], "w") as fh:
    fh.write(
        "static int ifdefAltBraces(int x){\n"
        "#ifdef USE_ALT_BRANCH\n"
        "  if( x>0 ){\n"
        "#else\n"
        "  if( x>=0 ){\n"
        "#endif\n"
        "    return 1;\n"
        "  }\n"
        "  return 0;\n"
        "}\n"
        "\n"
        "static int afterIfdefOk(int x){\n"
    )
    for _ in range(193):
        fh.write("  x++;\n")
    fh.write("}\n")
PY
expect_clean "func_len_ifdef_alt_braces_passes"

python3 - "$FUNC_TEST" <<'PY'
import sys
with open(sys.argv[1], "w") as fh:
    fh.write(
        "static int ifdefAltBraces(int x){\n"
        "#ifdef USE_ALT_BRANCH\n"
        "  if( x>0 ){\n"
        "#else\n"
        "  if( x>=0 ){\n"
        "#endif\n"
        "    return 1;\n"
        "  }\n"
        "  return 0;\n"
        "}\n"
        "\n"
        "static int afterIfdefTooLong(int x){\n"
    )
    for _ in range(199):
        fh.write("  x++;\n")
    fh.write("}\n")
PY
expect_violation "func_len_after_ifdef_201_rejected" \
  "doltlite_func_len_test.c:12-212: function afterIfdefTooLong is 201 lines — must stay at or below 200 lines"

python3 - "$FUNC_TEST" <<'PY'
import sys
with open(sys.argv[1], "w") as fh:
    fh.write(
        "#ifdef PLATFORM_A\n"
        "static int platformFn(int x){\n"
        "  return x;\n"
        "}\n"
        "#else\n"
        "static int platformFn(int x){\n"
    )
    for _ in range(199):
        fh.write("  x++;\n")
    fh.write("}\n#endif\n")
PY
expect_violation "func_len_ifdef_else_branch_201_rejected" \
  "doltlite_func_len_test.c:6-206: function platformFn is 201 lines — must stay at or below 200 lines"

python3 - "$FUNC_TEST" <<'PY'
import sys
with open(sys.argv[1], "w") as fh:
    fh.write(
        'static int bracesInLiterals(const char *z){\n'
        '  const char *a = "{ { {";\n'
        '  const char *b = "} } }";\n'
        "  if( z[0]=='{' || z[0]=='}' ) return 1;\n"
        '  /* } } } unbalanced comment braces { */\n'
        '  // { { unbalanced line-comment braces\n'
        '  return a[0] + b[0];\n'
        '}\n'
        '\n'
        'static int afterLiteralsOk(int x){\n'
    )
    for _ in range(193):
        fh.write("  x++;\n")
    fh.write("}\n")
PY
expect_clean "func_len_strings_comments_braces_passes"

python3 - "$FUNC_TEST" <<'PY'
import sys
with open(sys.argv[1], "w") as fh:
    fh.write(
        "static const struct {\n"
        "  const char *zName;\n"
        "  int (*xFn)(int);\n"
        "} aBigTable[] = {\n"
    )
    for i in range(240):
        fh.write(f'  {{ "entry_{i}", 0 }},\n')
    fh.write("};\n")
PY
expect_clean "func_len_large_struct_init_passes"

rm -f "$FUNC_TEST"

expect_clean "restored_src_passes_again"

echo
echo "Results: $PASS passed, $FAIL failed out of $((PASS+FAIL)) tests"
if [ "$FAIL" -gt 0 ]; then
  echo -e "$ERRORS"
  exit 1
fi
