#!/bin/bash

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SRCDIR="${1:-src}"
TMPFILE=$(mktemp)
trap "rm -f $TMPFILE" EXIT

lint() {
  echo "LINT: $1" >> "$TMPFILE"
  echo "LINT: $1"
}

require_file() {
  local path="$SRCDIR/$1"
  local reason="$2"
  if [ ! -f "$path" ]; then
    lint "$path: missing — $reason"
  fi
}

check_line_cap() {
  local f="$1"
  local cap="$2"
  local label="$3"
  local nline
  nline=$(wc -l < "$f" | tr -d ' ')
  if [ "$nline" -gt "$cap" ]; then
    lint "$f:$nline lines — $label must stay at or below $cap lines"
  fi
}

# Required split modules (must not be re-merged into monoliths).
require_file "prolly_btree_open.c"              "prolly btree open/registration must stay split"
require_file "prolly_btree_check.c"             "prolly btree check/order memos must stay split"
require_file "prolly_btree_catalog_serialize.c" "prolly catalog serialization must stay split"
require_file "prolly_btree_catalog_stage.c"     "prolly catalog staging must stay split"
require_file "prolly_btree_cursor_count.c"      "prolly cursor count must stay split"
require_file "prolly_btree_cursor_payload.c" "prolly cursor payload must stay split"
require_file "prolly_btree_cursor_seek.c"    "prolly cursor seek must stay split"
require_file "prolly_btree_savepoint.c"      "prolly savepoint/statement txn must stay split"
require_file "prolly_btree_txn_coord.c"      "prolly txn coordination/presence/command txn must stay split"
require_file "prolly_btree_row.c"            "prolly btree row encoding/canonicalization must stay split"
require_file "prolly_btree_session.c"        "prolly btree session state must stay split"
require_file "doltlite_branches.c"           "dolt_branches vtab must stay split"
require_file "doltlite_checkout.c"           "doltlite checkout must stay split"
require_file "chunk_store_io.c"              "chunk_store io must stay split"
require_file "chunk_store_copy.c"            "chunk_store copy must stay split"
require_file "chunk_store_lock.c"            "chunk_store lock must stay split"
require_file "chunk_store_refs_api.c"        "chunk_store refs api must stay split"
require_file "chunk_store_commit.c"          "chunk_store commit must stay split"
for base in \
  doltlite_merge.c \
  doltlite_merge_pass1.c \
  doltlite_merge_pass2.c \
  doltlite_merge_predetect.c \
  doltlite_merge_rebuild.c \
  doltlite_merge_rows.c \
  doltlite_merge_vbase.c \
  doltlite_merge_index_key.c \
  doltlite_merge_generated.c \
  doltlite_merge_schema.c
do
  require_file "$base" "doltlite merge must stay split (catalog/pass1/pass2/rows/schema)"
done
require_file "doltlite_merge_cmd.c" "expected doltlite merge command module"
require_file "doltlite_merge_working.c" "doltlite merge working-tree overlay must stay split"
for base in \
  doltlite_merge_constraints.c \
  doltlite_merge_constraints_unique.c \
  doltlite_merge_constraints_check.c \
  doltlite_merge_constraints_fk.c
do
  require_file "$base" "doltlite merge constraints must stay split (shared/unique/check/fk)"
done
require_file "doltlite_merge_constraints_int.h" "merge constraints private header"
require_file "doltlite_merge_ddl_parse.c"       "DDL schema-clause parser/rewriter must stay split"
require_file "doltlite_merge_ddl_compose.c"     "DDL schema-clause composer must stay split"
require_file "doltlite_merge_ddl_int.h"         "DDL schema-clause private header"
require_file "prolly_btree_bridge.h"            "prolly/doltlite bridge header must stay split"
require_file "doltlite_vtab_util.c"             "shared vtab helpers must stay out-of-line"
require_file "doltlite_framed.h"                "framed delete helpers header must stay split"
require_file "doltlite_checkout_int.h"          "checkout internal header must stay split"
require_file "doltlite_export_int.h"            "dump/patch export internal header must stay split"
require_file "doltlite_test_hooks.h"            "test-only hooks header must stay split"
require_file "doltlite_register.h"              "doltlite module registration header must stay split"
require_file "doltlite_cmd.h"                   "doltlite command/VC-seal header must stay split"
require_file "doltlite_merge_api.h"             "doltlite merge/constraints public API header must stay split"
require_file "doltlite_add_int.h"               "doltlite staging/add internal header must stay split"
require_file "doltlite_diff_vtab.h"             "doltlite diff/catalog-view vtab header must stay split"
require_file "doltlite_patch_schema.c"          "dolt_patch schema/DDL must stay split"
require_file "doltlite_patch_int.h"             "dolt_patch private header"
require_file "doltlite_remotesrv_http.c"        "remotesrv HTTP/route/refs layer must stay split"
require_file "doltlite_remotesrv_int.h"         "remotesrv private header"
require_file "doltlite_rebase_plan.c"           "doltlite rebase plan must stay split"
require_file "doltlite_rebase_replay.c"         "doltlite rebase replay must stay split"
require_file "doltlite_rebase_int.h"            "doltlite rebase private header"
require_file "doltlite_remote_ops.c"            "doltlite remote ops must stay split"
require_file "doltlite_remote_int.h"            "doltlite remote private header"
require_file "doltlite_conflicts_resolve.c"     "dolt_conflicts_resolve must stay split"
require_file "doltlite_conflicts_int.h"         "dolt_conflicts private header"
require_file "doltlite_remote_sync_sql.c"       "doltlite remote sync SQL (push/fetch/pull) must stay split"
require_file "doltlite_creds_sql.c"             "doltlite creds SQL must stay split"
require_file "doltlite_remote_sql_int.h"        "doltlite remote SQL private header"
require_file "doltlite_http_wire.c"             "HTTP/1.1 wire codec must stay split from doltlite_http_remote.c"
require_file "doltlite_http_wire.h"             "HTTP/1.1 wire codec private header"
require_file "doltlite_backup.c"                "online backup API must stay split from pager_shim.c"
require_file "doltlite_vacuum_into.c"           "VACUUM INTO must stay split from doltlite_gc.c"
require_file "doltlite_gc_int.h"                "doltlite GC private header"

# Line-count ceilings for Prolly modules (private headers excluded).
# All Prolly modules must stay at or below 1800 lines (tighter per-file
# caps below).
for f in "$SRCDIR"/prolly_*.c; do
  [ -f "$f" ] || continue
  base=$(basename "$f")
  case "$base" in
    prolly_btree.c)                   check_line_cap "$f" 1750 "$base" ;;
    prolly_btree_catalog_serialize.c) check_line_cap "$f" 1750 "$base" ;;
    prolly_btree_cursor_seek.c)       check_line_cap "$f" 1700 "$base" ;;
    prolly_btree_mutation.c)          check_line_cap "$f" 1650 "$base" ;;
    prolly_btree_state.c)             check_line_cap "$f" 1400 "$base" ;;
    prolly_btree_row.c)               check_line_cap "$f" 1300 "$base" ;;
    prolly_btree_catalog.c)           check_line_cap "$f" 1250 "$base" ;;
    prolly_btree_open.c)              check_line_cap "$f" 1250 "$base" ;;
    prolly_btree_cursor.c)            check_line_cap "$f" 1250 "$base" ;;
    prolly_btree_txn.c)               check_line_cap "$f" 1250 "$base" ;;
    prolly_btree_cursor_payload.c)    check_line_cap "$f" 1200 "$base" ;;
    prolly_btree_savepoint.c)         check_line_cap "$f" 1200 "$base" ;;
    prolly_btree_session.c)           check_line_cap "$f" 1150 "$base" ;;
    prolly_btree_txn_coord.c)         check_line_cap "$f" 1050 "$base" ;;
    prolly_btree_check.c)             check_line_cap "$f" 900  "$base" ;;
    prolly_btree_cursor_count.c)      check_line_cap "$f" 900  "$base" ;;
    prolly_btree_catalog_stage.c)     check_line_cap "$f" 600  "$base" ;;
    prolly_btree*.c)                  check_line_cap "$f" 1800 "Prolly B-tree modules" ;;
    *)                                check_line_cap "$f" 1800 "Prolly modules" ;;
  esac
done

# Line-count ceilings for ChunkStore modules.
for f in "$SRCDIR"/chunk_*.c; do
  [ -f "$f" ] || continue
  base=$(basename "$f")
  case "$base" in
    chunk_wal.c)            check_line_cap "$f" 1650 "$base" ;;
    chunk_store.c)          check_line_cap "$f" 1600 "$base" ;;
    chunk_store_io.c)       check_line_cap "$f" 1300 "$base" ;;
    chunk_store_copy.c)     check_line_cap "$f" 500  "$base" ;;
    chunk_store_lock.c)     check_line_cap "$f" 1500 "$base" ;;
    chunk_store_refs_api.c) check_line_cap "$f" 1350 "$base" ;;
    chunk_store_commit.c)   check_line_cap "$f" 1250 "$base" ;;
    chunk_staging.c)        check_line_cap "$f" 550  "$base" ;;
    *)                      check_line_cap "$f" 1800 "chunk_* modules" ;;
  esac
done

# Line-count ceilings for DoltLite modules.
# All doltlite*.c modules must stay at or below 2100 lines; split merge,
# constraint, checkout, branch, remote, rebase, conflicts, patch, backup,
# and mid-size modules have tighter per-file caps.
for f in "$SRCDIR"/doltlite*.c; do
  [ -f "$f" ] || continue
  base=$(basename "$f")
  case "$base" in
    # Mid-size modules locked near post-dedup size
    doltlite_core.c)                      check_line_cap "$f" 2000 "$base" ;;
    doltlite_commit_cmd.c)                check_line_cap "$f" 1900 "$base" ;;
    doltlite_cmd.c)                       check_line_cap "$f" 1850 "$base" ;;
    doltlite_add.c)                       check_line_cap "$f" 1800 "$base" ;;
    doltlite_diff_stat.c)                 check_line_cap "$f" 1750 "$base" ;;
    doltlite_diff.c)                      check_line_cap "$f" 1600 "$base" ;;
    doltlite_reset.c)                     check_line_cap "$f" 1550 "$base" ;;

    # Split merge core & constraint modules
    doltlite_merge.c|\
    doltlite_merge_pass1.c|\
    doltlite_merge_pass2.c|\
    doltlite_merge_predetect.c|\
    doltlite_merge_rebuild.c|\
    doltlite_merge_rows.c|\
    doltlite_merge_schema.c)              check_line_cap "$f" 1800 "doltlite merge core modules" ;;
    doltlite_merge_index_key.c)           check_line_cap "$f" 1150 "$base" ;;
    doltlite_merge_generated.c)           check_line_cap "$f" 1100 "$base" ;;
    doltlite_merge_cmd.c)                 check_line_cap "$f" 1400 "$base" ;;
    doltlite_merge_working.c)             check_line_cap "$f" 1000 "$base" ;;
    doltlite_merge_vbase.c)               check_line_cap "$f" 750  "$base" ;;
    doltlite_merge_ddl_compose.c)         check_line_cap "$f" 1350 "$base" ;;
    doltlite_merge_ddl_parse.c)           check_line_cap "$f" 900  "$base" ;;
    doltlite_merge_constraints_fk.c)      check_line_cap "$f" 950  "$base" ;;
    doltlite_merge_constraints_check.c)   check_line_cap "$f" 400  "$base" ;;
    doltlite_merge_constraints.c)         check_line_cap "$f" 1600 "$base" ;;
    doltlite_merge_constraints_unique.c)  check_line_cap "$f" 1150 "$base" ;;

    # Other required split modules
    doltlite_rebase.c)                    check_line_cap "$f" 1850 "$base" ;;
    doltlite_remotesrv_http.c)            check_line_cap "$f" 1750 "$base" ;;
    doltlite_remotesrv.c)                 check_line_cap "$f" 1250 "$base" ;;
    doltlite_rebase_replay.c)             check_line_cap "$f" 1350 "$base" ;;
    doltlite_rebase_plan.c)               check_line_cap "$f" 1050 "$base" ;;
    doltlite_conflicts_resolve.c)         check_line_cap "$f" 1500 "$base" ;;
    doltlite_conflicts.c)                 check_line_cap "$f" 1400 "$base" ;;
    doltlite_remote_sync_sql.c)           check_line_cap "$f" 1750 "$base" ;;
    doltlite_checkout.c)                  check_line_cap "$f" 1750 "$base" ;;
    doltlite_patch.c)                     check_line_cap "$f" 1700 "$base" ;;
    doltlite_vtab_util.c)                 check_line_cap "$f" 1500 "$base" ;;
    doltlite_remote_sql.c)                check_line_cap "$f" 1350 "$base" ;;
    doltlite_patch_schema.c)              check_line_cap "$f" 1150 "$base" ;;
    doltlite_creds_sql.c)                 check_line_cap "$f" 600  "$base" ;;
    doltlite_http_remote.c)               check_line_cap "$f" 1300 "$base" ;;
    doltlite_http_wire.c)                 check_line_cap "$f" 750  "$base" ;;
    doltlite_branches.c)                  check_line_cap "$f" 600  "$base" ;;
    doltlite_backup.c)                    check_line_cap "$f" 900  "$base" ;;
    doltlite_gc.c)                        check_line_cap "$f" 1650 "$base" ;;
    doltlite_vacuum_into.c)               check_line_cap "$f" 600  "$base" ;;
    doltlite_remote.c)                    check_line_cap "$f" 1550 "$base" ;;
    doltlite_remote_ops.c)                check_line_cap "$f" 2000 "$base" ;;

    # Global ceiling for all other doltlite*.c modules
    *)                                    check_line_cap "$f" 2100 "doltlite modules" ;;
  esac
done

# Line-count ceilings for slimmed shared headers and storage shims.
[ -f "$SRCDIR/doltlite_internal.h" ] && check_line_cap "$SRCDIR/doltlite_internal.h" 750 "doltlite_internal.h"
[ -f "$SRCDIR/doltlite_vtab_util.h" ] && check_line_cap "$SRCDIR/doltlite_vtab_util.h" 250 "doltlite_vtab_util.h"
[ -f "$SRCDIR/pager_shim.c" ] && check_line_cap "$SRCDIR/pager_shim.c" 1050 "pager_shim.c"
[ -f "$SRCDIR/sortkey.c" ] && check_line_cap "$SRCDIR/sortkey.c" 1750 "sortkey.c"

for f in "$SRCDIR"/prolly_*.c; do
  while IFS= read -r line; do
    lint "$f:$line — prolly layer must not include doltlite headers"
  done < <(grep -n '#include.*"doltlite_' "$f" | grep -v 'doltlite_commit\.h')
done

for f in "$SRCDIR"/prolly_*.c; do
  while IFS= read -r line; do
    lint "$f:$line — prolly layer must not use high-level SQL APIs"
  done < <(grep -n 'sqlite3_prepare_v2\|sqlite3_step\|sqlite3_exec' "$f" | grep -v ':[[:space:]]*/\*\|:[[:space:]]*\*\*\|:[[:space:]]*\*[[:space:]]')
done

for f in "$SRCDIR"/chunk_*.c "$SRCDIR"/chunk_*.h; do
  [ -f "$f" ] || continue
  while IFS= read -r line; do
    lint "$f:$line — chunk_* layer must not depend on prolly_btree or doltlite"
  done < <(grep -n '#include.*"prolly_btree\|#include.*"doltlite_' "$f")
done

for f in "$SRCDIR"/doltlite_*.c; do
  while IFS= read -r line; do
    lint "$f:$line — use doltliteGetCache() instead of pointer arithmetic"
  done < <(grep -n 'sizeof(ChunkStore)' "$f")
done

for f in "$SRCDIR"/doltlite_*.c; do
  while IFS= read -r line; do
    lint "$f:$line — use #include \"doltlite_internal.h\" instead of inline externs"
  done < <(grep -n '^extern.*doltliteGet\|^extern.*doltliteLoad\|^extern.*doltliteFlush\|^extern.*doltliteResolve\|^extern.*doltliteHardReset' "$f")
done

for f in "$SRCDIR"/doltlite_*.c; do
  if grep -q 'struct TableEntry {' "$f"; then
    lint "$f — defines struct TableEntry locally (should come from doltlite_internal.h)"
  fi
done

for f in "$SRCDIR"/doltlite_*.c; do
  case "$f" in
    "$SRCDIR/doltlite_core.c"|"$SRCDIR/doltlite_config.c") continue ;;
  esac
  while IFS= read -r line; do
    lint "$f:$line — branch advances must use doltliteCompareAndAdvanceBranch()"
  done < <(grep -n 'doltliteAdvanceBranch[[:space:]]*(' "$f")
done

# Per-function line-count ceiling across all owned .c files (zero exceptions).
func_len_out=$(python3 "$SCRIPT_DIR/lib/check_func_len.py" --max-lines 200 "$SRCDIR")
func_len_rc=$?
if [ "$func_len_rc" -eq 1 ]; then
  while IFS= read -r line; do
    [ -n "$line" ] && lint "$line"
  done <<< "$func_len_out"
elif [ "$func_len_rc" -ne 0 ]; then
  lint "check_func_len.py failed with exit code $func_len_rc"
fi

NFAIL=$(wc -l < "$TMPFILE" | tr -d ' ')
if [ "$NFAIL" -eq 0 ]; then
  echo "lint_layers: all checks passed"
  exit 0
else
  echo ""
  echo "lint_layers: $NFAIL violation(s) found"
  exit 1
fi
