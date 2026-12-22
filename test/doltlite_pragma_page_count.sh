#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"
dltest_init_queries

DOLTLITE="${1:-./doltlite}"
PASS=0; FAIL=0; ERRORS=""




db_rm() { rm -f "$1" "${1}-wal"; }

echo "=== PRAGMA page_count (chunk count) ==="
echo ""

DB="$DLTEST_TMPDIR/test_pc_empty.db"; db_rm "$DB"
dltest_query "$DB" "SELECT 1;" > /dev/null 2>&1
empty_pc=$(dltest_query "$DB" "PRAGMA page_count;" 2>&1 | tr -d '\n')
dltest_assert_int_in "pc_empty_db_small_positive" "$empty_pc" 1 100
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_pc_small.db"; db_rm "$DB"
dltest_query "$DB" "SELECT 1;" > /dev/null 2>&1
pre=$(dltest_query "$DB" "PRAGMA page_count;" 2>&1 | tr -d '\n')
dltest_query "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c');
SELECT dolt_commit('-A','-m','c1');" > /dev/null 2>&1
post=$(dltest_query "$DB" "PRAGMA page_count;" 2>&1 | tr -d '\n')
dltest_assert_grows "pc_grows_with_data" "$pre" "$post"
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_pc_large.db"; db_rm "$DB"
dltest_query "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','seed');" > /dev/null 2>&1
small=$(dltest_query "$DB" "PRAGMA page_count;" 2>&1 | tr -d '\n')

{
  echo "BEGIN;"
  for i in $(seq 2 1000); do
    echo "INSERT INTO t VALUES($i,'row_$i');"
  done
  echo "COMMIT;"
  echo "SELECT dolt_commit('-A','-m','bulk');"
} | dltest_query "$DB" > /dev/null 2>&1

big=$(dltest_query "$DB" "PRAGMA page_count;" 2>&1 | tr -d '\n')
dltest_assert_grows "pc_grows_with_bulk_insert" "$small" "$big"

dltest_assert_int_in "pc_not_fabricated_value" "$big" 1 200
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_pc_gc_rootpages.db"; db_rm "$DB"
dltest_query "$DB" "PRAGMA foreign_keys=ON;
CREATE TABLE a(
  id TEXT PRIMARY KEY,
  x TEXT NOT NULL
);
CREATE TABLE b(
  id TEXT PRIMARY KEY,
  a_id TEXT NOT NULL REFERENCES a(id),
  y TEXT NOT NULL
);
CREATE TABLE c(
  a_id TEXT NOT NULL REFERENCES a(id),
  b_id TEXT NOT NULL REFERENCES b(id),
  y TEXT NOT NULL,
  z INTEGER NOT NULL CHECK(z >= 0),
  PRIMARY KEY(a_id,b_id)
) WITHOUT ROWID;
CREATE INDEX idx_b_a ON b(a_id);
CREATE INDEX idx_c_y ON c(y);
SELECT dolt_gc();" > /dev/null 2>&1

# A table's number comes from its name and is no bound on the page count,
# nor the page count on it: the schema loads whatever the count is.
out=$(dltest_query "$DB" "SELECT ((SELECT max(rootpage) FROM sqlite_master) > (SELECT * FROM pragma_page_count)) || '|' || (SELECT count(*) FROM sqlite_master WHERE rootpage>0) || '|' || (SELECT * FROM pragma_integrity_check);" 2>&1 | tr -d '\r\n')
dltest_assert_equal "pc_gc_schema_loads_past_page_count" "$out" "1|$(dltest_query "$DB" "SELECT count(*) FROM sqlite_master WHERE rootpage>0;" 2>&1 | tr -d '\r\n')|ok"
db_rm "$DB"

dltest_finish
