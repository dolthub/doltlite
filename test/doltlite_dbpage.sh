#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

DOLTLITE="${1:-${DOLTLITE:-./doltlite}}"
PASS=0; FAIL=0; ERRORS=""
if ! bash "$(dirname "$0")/lib/assert_doltlite_engine.sh" "$DOLTLITE"; then
  exit 1
fi



db_rm() { rm -f "$1" "${1}-wal"; }

echo "=== sqlite_dbpage divergence contract ==="
echo ""

DB=/tmp/test_dbpage_$$.db; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "page1_size" "SELECT length(data) FROM sqlite_dbpage WHERE pgno=1;" "4096" "$DB"

run_test "page1_magic" "SELECT substr(cast(data AS TEXT), 1, 15) FROM sqlite_dbpage WHERE pgno=1;" "SQLite format 3" "$DB"

run_test_error_match "page2_rejected" "SELECT length(data) FROM sqlite_dbpage WHERE pgno=2;" \
  "doltlite: sqlite_dbpage only supports pgno=1" "$DB"

run_test_error_match "page99_rejected" "SELECT length(data) FROM sqlite_dbpage WHERE pgno=99;" \
  "doltlite: sqlite_dbpage only supports pgno=1" "$DB"

run_test "full_scan_count" "SELECT count(*) FROM sqlite_dbpage;" "1" "$DB"

run_test "default_schema" \
  "SELECT quote(schema) FROM sqlite_dbpage WHERE pgno=1;" "'main'" "$DB"

run_test "main_schema" \
  "SELECT count(*) FROM sqlite_dbpage WHERE pgno=1 AND schema='main';" "1" "$DB"

run_test "main_schema_argument" \
  "SELECT count(*) FROM sqlite_dbpage('main') WHERE pgno=1;" "1" "$DB"

run_test "main_schema_case_insensitive" \
  "SELECT count(*) FROM sqlite_dbpage('MAIN') WHERE pgno=1;" "1" "$DB"

run_test "unknown_schema" \
  "SELECT count(*) FROM sqlite_dbpage WHERE pgno=1 AND schema='nosuch';" "0" "$DB"

run_test "unknown_schema_argument" \
  "SELECT count(*) FROM sqlite_dbpage('nosuch') WHERE pgno=1;" "0" "$DB"

run_test "null_schema" \
  "SELECT count(*) FROM sqlite_dbpage(NULL) WHERE pgno=1;" "0" "$DB"

run_test "attached_memory_schema_supported" \
  "ATTACH ':memory:' AS aux;
CREATE TABLE aux.x(a);
SELECT count(*), quote(schema) FROM sqlite_dbpage('aux') WHERE pgno=1;" "1|'aux'" "$DB"

run_test "unknown_schema_precedes_page_check" \
  "SELECT count(*) FROM sqlite_dbpage('nosuch') WHERE pgno=99;" "0" "$DB"

# Issue #6107: user_version (bytes 60-63) and application_id (bytes 68-71) in
# synthesized page 1 on main and attached DoltLite databases, plus exact pgno.
AUX=/tmp/test_dbpage_aux_$$.db; db_rm "$AUX"
echo "PRAGMA user_version=305419896;
PRAGMA application_id=19088743;" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "CREATE TABLE a1(id INTEGER PRIMARY KEY);
PRAGMA user_version=1985229328;
PRAGMA application_id=1145324612;
SELECT dolt_commit('-Am','aux init');" | $DOLTLITE "$AUX" > /dev/null 2>&1

run_test "main_user_version_and_app_id" \
  "SELECT hex(substr(data, 61, 4)), hex(substr(data, 69, 4)) FROM sqlite_dbpage WHERE pgno=1;" \
  "12345678|01234567" "$DB"

run_test "attached_doltlite_page1" \
  "ATTACH '$AUX' AS aux;
SELECT pgno, length(data), quote(schema), hex(substr(data, 61, 4)), hex(substr(data, 69, 4)) FROM sqlite_dbpage('aux') WHERE pgno=1;" \
  "1|4096|'aux'|76543210|44444444" "$DB"

run_test "attached_doltlite_where_schema" \
  "ATTACH '$AUX' AS aux;
SELECT count(*), quote(schema) FROM sqlite_dbpage WHERE schema='aux' AND pgno=1;" \
  "1|'aux'" "$DB"

run_test_error_match "attached_doltlite_page2_rejected" \
  "ATTACH '$AUX' AS aux;
SELECT length(data) FROM sqlite_dbpage('aux') WHERE pgno=2;" \
  "doltlite: sqlite_dbpage only supports pgno=1" "$DB"

run_test "pgno_non_integer_float_empty" \
  "SELECT count(*) FROM sqlite_dbpage WHERE pgno=1.5;" "0" "$DB"

run_test "pgno_non_integer_float_whole_empty" \
  "SELECT count(*) FROM sqlite_dbpage WHERE pgno=1.0;" "0" "$DB"

run_test "pgno_non_integer_text_empty" \
  "SELECT count(*) FROM sqlite_dbpage WHERE pgno='1abc';" "0" "$DB"

run_test "pgno_null_empty" \
  "SELECT count(*) FROM sqlite_dbpage WHERE pgno IS NULL;" "0" "$DB"

run_test "pgno_numeric_string_matches" \
  "SELECT count(*) FROM sqlite_dbpage WHERE pgno='1';" "1" "$DB"

# Issue #6342: empty/uncommitted DBs still synthesize page 1 cleanly.
EMPTY_DB=/tmp/test_dbpage_empty_$$.db; db_rm "$EMPTY_DB"
run_test "empty_db_page1_succeeds" \
  "SELECT length(data), substr(cast(data AS TEXT), 1, 15) FROM sqlite_dbpage WHERE pgno=1;" \
  "4096|SQLite format 3" "$EMPTY_DB"
db_rm "$EMPTY_DB"

db_rm "$AUX"
db_rm "$DB"

dltest_finish
