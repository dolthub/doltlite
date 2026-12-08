#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"
# dsCountRows sums INTERNAL subtree counts; tables >800 rows so the tree is multi-level.

DOLTLITE="${1:-./doltlite}"
PASS=0; FAIL=0; ERRORS=""


DB="$DLTEST_TMPDIR/test_diff_stat_scale.db"
rm -f "$DB" "${DB}-wal"

printf '%s\n' "
CREATE TABLE other(x INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c0');
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t(id, v)
  WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<2000)
  SELECT i, 'v'||i FROM c;
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t(id, v)
  WITH RECURSIVE c(i) AS (SELECT 2001 UNION ALL SELECT i+1 FROM c WHERE i<2500)
  SELECT i, 'v'||i FROM c;
SELECT dolt_commit('-A','-m','c2');
" | "$DOLTLITE" "$DB" > /dev/null 2>&1

run_test "scale_row_count_live" \
  "SELECT count(*) FROM t;" "2500" "$DB"

run_test "scale_whole_table_add_rows_added" \
  "SELECT rows_added FROM dolt_diff_stat('HEAD~2','HEAD^','t');" "2000" "$DB"
run_test "scale_whole_table_add_new_row_count" \
  "SELECT new_row_count FROM dolt_diff_stat('HEAD~2','HEAD^','t');" "2000" "$DB"
run_test "scale_whole_table_add_old_row_count" \
  "SELECT old_row_count FROM dolt_diff_stat('HEAD~2','HEAD^','t');" "0" "$DB"

# Both-sided: old/new_row_count and rows_unmodified from dsCountRows; rows_added from the diff iterator.
run_test "scale_incremental_old_row_count" \
  "SELECT old_row_count FROM dolt_diff_stat('HEAD^','HEAD','t');" "2000" "$DB"
run_test "scale_incremental_new_row_count" \
  "SELECT new_row_count FROM dolt_diff_stat('HEAD^','HEAD','t');" "2500" "$DB"
run_test "scale_incremental_rows_added" \
  "SELECT rows_added FROM dolt_diff_stat('HEAD^','HEAD','t');" "500" "$DB"
run_test "scale_incremental_rows_unmodified" \
  "SELECT rows_unmodified FROM dolt_diff_stat('HEAD^','HEAD','t');" "2000" "$DB"

# Multi-table (>32 tables so DsSchemaIndex binary search + scratch DB reuse
# + shared-master schema fast paths are all exercised).
DB2="$DLTEST_TMPDIR/test_diff_stat_many_tables.db"
rm -f "$DB2" "${DB2}-wal"
{
  i=1
  while [ "$i" -le 48 ]; do
    echo "CREATE TABLE tbl_${i}(id INTEGER PRIMARY KEY, v TEXT, k INT);"
    echo "CREATE INDEX idx_tbl_${i}_k ON tbl_${i}(k);"
    echo "INSERT INTO tbl_${i} VALUES (1, 'a', 10), (2, 'b', 20);"
    i=$((i+1))
  done
  echo 'CREATE TABLE "Mixed ""Case"" Tbl"(id INTEGER PRIMARY KEY, val TEXT);'
  echo 'INSERT INTO "Mixed ""Case"" Tbl" VALUES (1, '\''init'\'');'
  echo "SELECT dolt_commit('-A','-m','base50');"
  # Commit 2: data-only changes (same sqlite_master root -> shared schema path)
  echo "INSERT INTO tbl_5 VALUES (3, 'c', 30);"
  echo "UPDATE tbl_20 SET v='b2' WHERE id=2;"
  echo "DELETE FROM tbl_40 WHERE id=1;"
  echo 'INSERT INTO "Mixed ""Case"" Tbl" VALUES (2, '\''two'\'');'
  echo "SELECT dolt_commit('-A','-m','data_only');"
  # Commit 3: schema + index + data changes (different sqlite_master root)
  echo "ALTER TABLE tbl_10 ADD COLUMN extra INT DEFAULT 0;"
  echo "CREATE INDEX idx_tbl_15_v ON tbl_15(v);"
  echo "DROP INDEX idx_tbl_30_k;"
  echo "UPDATE tbl_5 SET v='c2' WHERE id=3;"
  echo "SELECT dolt_commit('-A','-m','schema_and_data');"
} | "$DOLTLITE" "$DB2" > /dev/null 2>&1

run_test "many_tables_data_only_diff_stat" \
  "SELECT table_name, rows_unmodified, rows_added, rows_deleted, rows_modified, old_row_count, new_row_count
   FROM dolt_diff_stat('HEAD~2','HEAD^') ORDER BY table_name;" \
  "Mixed \"Case\" Tbl|1|1|0|0|1|2
tbl_20|1|0|0|1|2|2
tbl_40|1|0|1|0|2|1
tbl_5|2|1|0|0|2|3" "$DB2"

run_test "many_tables_data_only_diff_summary" \
  "SELECT from_table_name, to_table_name, diff_type, data_change, schema_change
   FROM dolt_diff_summary('HEAD~2','HEAD^') ORDER BY to_table_name;" \
  "Mixed \"Case\" Tbl|Mixed \"Case\" Tbl|modified|1|0
tbl_20|tbl_20|modified|1|0
tbl_40|tbl_40|modified|1|0
tbl_5|tbl_5|modified|1|0" "$DB2"

run_test "many_tables_schema_and_index_diff_stat" \
  "SELECT table_name, rows_unmodified, rows_added, rows_modified, cells_added
   FROM dolt_diff_stat('HEAD^','HEAD') ORDER BY table_name;" \
  "tbl_10|0|0|2|2
tbl_5|2|0|1|0" "$DB2"

run_test "many_tables_schema_and_index_diff_summary" \
  "SELECT from_table_name, to_table_name, diff_type, data_change, schema_change
   FROM dolt_diff_summary('HEAD^','HEAD') ORDER BY to_table_name;" \
  "tbl_10|tbl_10|modified|1|1
tbl_15|tbl_15|modified|0|1
tbl_30|tbl_30|modified|0|1
tbl_5|tbl_5|modified|1|0" "$DB2"

run_test "many_tables_schema_and_index_dolt_diff" \
  "SELECT table_name, data_change, schema_change
   FROM dolt_diff WHERE commit_hash = dolt_hashof('HEAD') ORDER BY table_name;" \
  "tbl_10|1|1
tbl_15|0|1
tbl_30|0|1
tbl_5|1|0" "$DB2"

rm -f "$DB2" "${DB2}-wal"
dltest_finish
