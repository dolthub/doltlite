#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

DOLTLITE="${1:-./doltlite}"
PASS=0; FAIL=0; ERRORS=""



db_rm() { rm -f "$1" "${1}-wal"; }

echo "=== Record-format hardening (P10/P11/P12) ==="
echo ""

DB="$DLTEST_TMPDIR/test_recfmt_v55.db"; db_rm "$DB"
run_test "p10_2pow55_roundtrip" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER);
INSERT INTO t VALUES(1, 36028797018963968);
SELECT n FROM t WHERE id=1;" \
  "36028797018963968" "$DB"
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_recfmt_v63.db"; db_rm "$DB"
run_test "p10_near_max_int_roundtrip" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER);
INSERT INTO t VALUES(1, 9223372036854775000);
SELECT n FROM t WHERE id=1;" \
  "9223372036854775000" "$DB"
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_recfmt_vneg.db"; db_rm "$DB"
run_test "p10_negative_roundtrip" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, n INTEGER);
INSERT INTO t VALUES(1, -9223372036854775000);
SELECT n FROM t WHERE id=1;" \
  "-9223372036854775000" "$DB"
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_recfmt_wide.db"; db_rm "$DB"
{
  printf "CREATE TABLE wide(id INTEGER PRIMARY KEY"
  for i in $(seq 1 500); do printf ", c%d INTEGER" "$i"; done
  printf ");\n"

  printf "INSERT INTO wide(id"
  for i in $(seq 1 500); do printf ", c%d" "$i"; done
  printf ") VALUES(1"
  for i in $(seq 1 500); do printf ", %d" "$i"; done
  printf ");\n"

  printf "SELECT c1, c250, c500 FROM wide WHERE id=1;\n"
} > "$DLTEST_TMPDIR/test_recfmt_wide.sql"

out=$($DOLTLITE "$DB" < "$DLTEST_TMPDIR/test_recfmt_wide.sql" 2>&1)
rm -f "$DLTEST_TMPDIR/test_recfmt_wide.sql"
if [ "$out" = "1|250|500" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: p12_500_columns_roundtrip\n  got: $out"
fi
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_recfmt_wide1500.db"; db_rm "$DB"
{
  printf "CREATE TABLE wide(id INTEGER PRIMARY KEY"
  for i in $(seq 1 1500); do printf ", c%d INTEGER" "$i"; done
  printf ");\n"

  printf "INSERT INTO wide(id, c1500) VALUES(1, 42);\n"
  printf "SELECT c1500 FROM wide WHERE id=1;\n"
} > "$DLTEST_TMPDIR/test_recfmt_wide1500.sql"

out=$($DOLTLITE "$DB" < "$DLTEST_TMPDIR/test_recfmt_wide1500.sql" 2>&1)
rm -f "$DLTEST_TMPDIR/test_recfmt_wide1500.sql"
if [ "$out" = "42" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: p12_1500_columns_roundtrip\n  got: $out"
fi
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_recfmt_smoke.db"; db_rm "$DB"
run_test "p11_normal_record_decode" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, b BLOB, c REAL, d INTEGER);
INSERT INTO t VALUES(1, 'hello', x'01020304', 3.14, 42);
SELECT a, hex(b), c, d FROM t;" \
  "hello|01020304|3.14|42" "$DB"
db_rm "$DB"

dltest_finish
