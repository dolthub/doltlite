#!/bin/bash

DOLTLITE="${1:-${DOLTLITE:-$(dirname "$0")/../build/doltlite}}"
DLTEST_STRIP_CR=1
DLTEST_TIMEOUT="${DLTEST_TIMEOUT:-30}"
source "$(dirname "$0")/lib/doltlite_test_common.sh"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/doltlite_index.XXXXXX") || exit 1
trap 'rm -rf "$WORK"' EXIT
set -o pipefail

echo "--- 1. INTKEY + index: scan DELETE ---"
for N in 100 500 1000 5000; do
  rm -f "$WORK/t.db"
  run_test "INTKEY+idx delete N=$N" \
    "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT); CREATE INDEX idx ON t(val); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N) INSERT INTO t SELECT x,x FROM c; DELETE FROM t WHERE id%10=0; SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 2. BLOBKEY (id PRIMARY KEY): scan DELETE ---"
for N in 100 500 1000 5000; do
  rm -f "$WORK/t.db"
  run_test "BLOBKEY delete N=$N" \
    "CREATE TABLE t(id PRIMARY KEY, val INT); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N) INSERT INTO t SELECT x,x FROM c; DELETE FROM t WHERE id%10=0; SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 3. TEXT PK: scan DELETE ---"
for N in 100 500 1000; do
  rm -f "$WORK/t.db"
  run_test "TEXT PK delete N=$N" \
    "CREATE TABLE t(id TEXT PRIMARY KEY, val INT); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N) INSERT INTO t SELECT 'k'||x,x FROM c; DELETE FROM t WHERE val%10=0; SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 4. INTKEY + index: scan UPDATE ---"
for N in 100 500 1000 5000; do
  rm -f "$WORK/t.db"
  run_test "INTKEY+idx update N=$N" \
    "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT); CREATE INDEX idx ON t(val); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N) INSERT INTO t SELECT x,x FROM c; UPDATE t SET val=val+1 WHERE id%2=0; SELECT count(*) FROM t WHERE val%2=1;" \
    "$N" "$WORK/t.db"
done

echo ""
echo "--- 5. Multiple indexes: scan DELETE ---"
for N in 100 500 1000; do
  rm -f "$WORK/t.db"
  run_test "multi-idx delete N=$N" \
    "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); CREATE INDEX idx_a ON t(a); CREATE INDEX idx_b ON t(b); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N) INSERT INTO t SELECT x,x,'v'||x FROM c; DELETE FROM t WHERE id%10=0; SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 6. Committed index: scan DELETE ---"
rm -f "$WORK/t.db"
dltest_require "committed idx setup" "$WORK/t.db" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT); CREATE INDEX idx ON t(val); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<1000) INSERT INTO t SELECT x,x FROM c; SELECT dolt_add('-A'); SELECT dolt_commit('-m','data');"
run_test "committed idx delete" "DELETE FROM t WHERE id%10=0; SELECT count(*) FROM t;" "900" "$WORK/t.db"

echo ""
echo "--- 7. Index integrity after DELETE ---"
rm -f "$WORK/t.db"
dltest_require "idx integrity setup" "$WORK/t.db" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT); CREATE INDEX idx ON t(val); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<1000) INSERT INTO t SELECT x,x FROM c; DELETE FROM t WHERE id%10=0;"
run_test "idx lookup after delete" "SELECT count(*) FROM t WHERE val=501;" "1" "$WORK/t.db"
run_test "deleted val not in idx" "SELECT count(*) FROM t WHERE val=10;" "0" "$WORK/t.db"

echo ""
echo "--- 8. CREATE INDEX after data ---"
rm -f "$WORK/t.db"
dltest_require "create idx after data init" "$WORK/t.db" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<1000) INSERT INTO t SELECT x,x FROM c; SELECT dolt_add('-A'); SELECT dolt_commit('-m','data');"
dltest_require "create idx after data update" "$WORK/t.db" \
  "UPDATE t SET val=val+1 WHERE id%2=0; SELECT dolt_add('-A'); SELECT dolt_commit('-m','update');"
dltest_require "create idx after data index" "$WORK/t.db" "CREATE INDEX idx ON t(val);"
run_test "count after idx on updated table" "SELECT count(*) FROM t;" "1000" "$WORK/t.db"

echo ""
echo "--- 9. Delete percentages (INTKEY+idx, N=2000) ---"
for pct in 1 10 25 50 90; do
  rm -f "$WORK/t.db"
  mod=$((100/pct))
  expected=$((2000 - 2000/mod))
  run_test "delete ${pct}%" \
    "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT); CREATE INDEX idx ON t(val); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<2000) INSERT INTO t SELECT x,x FROM c; DELETE FROM t WHERE id%$mod=0; SELECT count(*) FROM t;" \
    "$expected" "$WORK/t.db"
done

echo ""
echo "--- 10. No index baseline ---"
for N in 100 1000 5000; do
  rm -f "$WORK/t.db"
  run_test "no-idx delete N=$N" \
    "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N) INSERT INTO t SELECT x,x FROM c; DELETE FROM t WHERE id%10=0; SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

[ "$PASS" -gt 0 ] || dltest_fail "suite_floor" "no tests passed"
dltest_finish
