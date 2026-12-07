#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"
dltest_init_queries

DOLTLITE="${1:-./doltlite}"
SQLITE3=$(command -v sqlite3 2>/dev/null || echo /usr/bin/sqlite3)
PASS=0; FAIL=0; ERRORS=""


db_rm() { rm -f "$1" "${1}-wal"; }

echo "=== PRAGMA wal_checkpoint (doltlite-format) ==="
echo ""

DB="$DLTEST_TMPDIR/test_wc_dl.db"; db_rm "$DB"
dltest_query "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY);" > /dev/null 2>&1

dltest_assert_equal "wc_dl_default" \
  "$(dltest_query "$DB" "PRAGMA wal_checkpoint;" 2>&1)" "0|0|0"

dltest_assert_equal "wc_dl_passive_explicit" \
  "$(dltest_query "$DB" "PRAGMA wal_checkpoint(PASSIVE);" 2>&1)" "0|0|0"

for mode in FULL RESTART TRUNCATE; do
  dltest_assert_equal "wc_dl_${mode}_accepted" \
    "$(dltest_query "$DB" "PRAGMA wal_checkpoint($mode);" 2>&1)" "0|0|0"
done

db_rm "$DB"

echo ""
echo "--- checkpoint compacts the named database only ---"

# Checkpoint is GC; the named store must shrink, the other must not.
MAIN="$DLTEST_TMPDIR/test_wc_main.db"; db_rm "$MAIN"
AUX="$DLTEST_TMPDIR/test_wc_aux.db";  db_rm "$AUX"
for D in "$MAIN" "$AUX"; do
  dltest_query "$D" "CREATE TABLE big(a INTEGER PRIMARY KEY, b TEXT);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<4000)
  INSERT INTO big SELECT i, 'padding-data-'||i FROM c;
DELETE FROM big WHERE a%2=0;" > /dev/null 2>&1
done

main_before=$(wc -c < "$MAIN"); aux_before=$(wc -c < "$AUX")
dltest_query "$MAIN" "ATTACH '$AUX' AS aux; PRAGMA aux.wal_checkpoint(RESTART);" > /dev/null 2>&1
main_after=$(wc -c < "$MAIN"); aux_after=$(wc -c < "$AUX")

dltest_assert_equal "wc_aux_leaves_main_untouched" "$main_after" "$main_before"
if [ "$aux_after" -lt "$aux_before" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: wc_aux_compacts_aux\n  aux size $aux_before -> $aux_after (expected shrink)"
fi
dltest_assert_equal "wc_aux_rows_intact" \
  "$(dltest_query "$AUX" "SELECT count(*) FROM big;" 2>&1)" "2000"

db_rm "$MAIN"; db_rm "$AUX"

# Named-main form still compacts main.
DB="$DLTEST_TMPDIR/test_wc_selfmain.db"; db_rm "$DB"
dltest_query "$DB" "CREATE TABLE big(a INTEGER PRIMARY KEY, b TEXT);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<4000)
  INSERT INTO big SELECT i, 'padding-data-'||i FROM c;
DELETE FROM big WHERE a%2=0;" > /dev/null 2>&1
before=$(wc -c < "$DB")
dltest_query "$DB" "PRAGMA main.wal_checkpoint(TRUNCATE);" > /dev/null 2>&1
after=$(wc -c < "$DB")
if [ "$after" -lt "$before" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: wc_main_still_compacts\n  main size $before -> $after (expected shrink)"
fi
db_rm "$DB"

if [ -x "$SQLITE3" ]; then
  # shellcheck source=lib/require_stock_sqlite3.sh
  source "$(dirname "$0")/lib/require_stock_sqlite3.sh"
  if ! require_stock_sqlite3 "$SQLITE3"; then
    exit 1
  fi
  echo ""
  echo "--- stock-SQLite file via orig route ---"

  DB="$DLTEST_TMPDIR/test_wc_stock.db"; db_rm "$DB"
  $SQLITE3 "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY);" > /dev/null 2>&1

  out=$(dltest_query "$DB" "PRAGMA wal_checkpoint(FULL);" 2>&1)
  if echo "$out" | grep -qi "doltlite-format"; then
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: wc_stock_no_doltlite_msg_leaked\n  got: $out"
  else
    PASS=$((PASS+1))
  fi

  db_rm "$DB"
fi

dltest_finish
