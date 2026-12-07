#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

DOLTLITE="${1:-./doltlite}"
PASS=0; FAIL=0; ERRORS=""



db_rm() { rm -f "$1" "${1}-wal"; }

echo "=== ARM-correctness (S11 + S12) ==="
echo ""

DB="$DLTEST_TMPDIR/test_arm_gc.db"; db_rm "$DB"

{
  echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
  for i in $(seq 1 50); do
    echo "INSERT INTO t VALUES($i, 'row_$i');"
    echo "SELECT dolt_commit('-A','-m','c$i');"
  done
} | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "s11_gc_after_reopen_no_crash" \
  "SELECT dolt_gc();" \
  "chunks removed" "$DB"

run_test "s11_data_intact_after_gc" \
  "SELECT count(*) FROM t;" \
  "50" "$DB"

run_test "s11_history_intact_after_gc" \
  "SELECT count(*) FROM dolt_log;" \
  "51" "$DB"

run_test_match "s11_gc_again_after_reopen" \
  "SELECT dolt_gc();" \
  "chunks removed" "$DB"

run_test "s11_data_still_intact" \
  "SELECT v FROM t WHERE id=25;" \
  "row_25" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_arm_churn.db"; db_rm "$DB"

{
  echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
  printf "INSERT INTO t VALUES "
  for i in $(seq 1 5000); do
    if [ $i -gt 1 ]; then printf ", "; fi
    printf "(%d, 'row_%d_with_some_payload_to_make_leaves_bigger')" "$i" "$i"
  done
  echo ";"
  echo "SELECT dolt_commit('-A','-m','seed');"
} | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "s12_read_under_churn" \
  "SELECT count(*) FROM t WHERE id BETWEEN 1 AND 5000;" \
  "5000" "$DB"

run_test "s12_read_specific_values_no_corruption" \
  "SELECT v FROM t WHERE id=1
UNION ALL SELECT v FROM t WHERE id=2500
UNION ALL SELECT v FROM t WHERE id=5000;" \
  "row_1_with_some_payload_to_make_leaves_bigger
row_2500_with_some_payload_to_make_leaves_bigger
row_5000_with_some_payload_to_make_leaves_bigger" "$DB"

run_test "s12_aggregate_consistent" \
  "SELECT sum(id), count(*) FROM t;" \
  "12502500|5000" "$DB"

dltest_finish
