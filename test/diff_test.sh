#!/bin/bash

DOLTLITE="${1:-${DOLTLITE:-$(dirname "$0")/../build/doltlite}}"
DLTEST_STRIP_CR=1
DLTEST_TIMEOUT="${DLTEST_TIMEOUT:-30}"
source "$(dirname "$0")/lib/doltlite_test_common.sh"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/doltlite_diff.XXXXXX") || exit 1
trap 'rm -rf "$WORK"' EXIT
set -o pipefail

check_time() {
  local desc="$1" elapsed="$2" max="$3"
  if [ "$elapsed" -le "$max" ]; then
    echo "  PASS: $desc (${elapsed}s <= ${max}s)"
    dltest_pass
  else
    dltest_fail "$desc" "  ${elapsed}s > ${max}s TIMEOUT"
  fi
}

setup_table() {
  local db="$1" cols="$2" n="$3" insert_expr="$4"
  dltest_require "setup table N=$n" "$db" \
    "CREATE TABLE t($cols); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$n) INSERT INTO t SELECT $insert_expr FROM c; SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');"
}

echo "=== Diff Test Suite ==="
echo ""

echo "--- 1. Modify (3-col) at scale boundaries ---"
for N in 100 500 1000 5000 10000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "$N" "x, x, 0"
  dltest_require "modify 3-col setup N=$N" "$WORK/t.db" \
    "UPDATE t SET b=1 WHERE id%2=0; SELECT dolt_add('-A'); SELECT dolt_commit('-m','mod');"
  run_test "modify 3-col N=$N" \
    "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
    "$((N/2))" "$WORK/t.db"
done

echo ""
echo "--- 2. Modify (2-col INTKEY) at scale boundaries ---"
for N in 100 500 1000 5000 10000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id PRIMARY KEY, val INT" "$N" "x, x"
  dltest_require "modify 2-col setup N=$N" "$WORK/t.db" \
    "UPDATE t SET val=val+1 WHERE id%2=0; SELECT dolt_add('-A'); SELECT dolt_commit('-m','mod');"
  run_test "modify 2-col N=$N" \
    "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
    "$((N/2))" "$WORK/t.db"
done

echo ""
echo "--- 3. Delete (3-col) ---"
for N in 100 500 1000 5000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "$N" "x, x, 0"
  dltest_require "delete 3-col setup N=$N" "$WORK/t.db" \
    "DELETE FROM t WHERE id%10=0; SELECT dolt_add('-A'); SELECT dolt_commit('-m','del');"
  run_test "delete 3-col N=$N" \
    "SELECT count(*) FROM dolt_diff_t WHERE diff_type='removed';" \
    "$((N/10))" "$WORK/t.db"
done

echo ""
echo "--- 4. Delete (2-col INTKEY) ---"
for N in 100 1000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id PRIMARY KEY, val INT" "$N" "x, x"
  dltest_require "delete 2-col setup N=$N" "$WORK/t.db" "DELETE FROM t WHERE id%10=0;"
  run_test "delete 2-col N=$N count" "SELECT count(*) FROM t;" "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 5. Insert (add rows) ---"
for N in 100 1000 5000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "$N" "x, x, 0"
  dltest_require "insert 3-col setup N=$N" "$WORK/t.db" \
    "INSERT INTO t VALUES($((N+1)), 999, 999), ($((N+2)), 998, 998); SELECT dolt_add('-A'); SELECT dolt_commit('-m','add');"
  run_test "insert 3-col N=$N total adds" \
    "SELECT count(*) FROM dolt_diff_t WHERE diff_type='added';" \
    "$((N+2))" "$WORK/t.db"
done

echo ""
echo "--- 6. Mixed: modify + insert + delete ---"
for N in 100 1000 5000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "$N" "x, x, 0"
  dltest_require "mixed setup N=$N" "$WORK/t.db" \
    "UPDATE t SET b=1 WHERE id<=10; INSERT INTO t VALUES($((N+1)),999,999); DELETE FROM t WHERE id=$N; SELECT dolt_add('-A'); SELECT dolt_commit('-m','mixed');"
  run_test "mixed mod N=$N" \
    "SELECT count(*) >= 10 FROM dolt_diff_t WHERE diff_type='modified';" \
    "1" "$WORK/t.db"
done

echo ""
echo "--- 7. Single row change ---"
for N in 100 1000 5000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "$N" "x, x, 0"
  dltest_require "1-row modify setup N=$N" "$WORK/t.db" \
    "UPDATE t SET b=1 WHERE id=$((N/2)); SELECT dolt_add('-A'); SELECT dolt_commit('-m','one');"
  run_test "1-row modify N=$N" \
    "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
    "1" "$WORK/t.db"
done

echo ""
echo "--- 8. Change percentages (3-col, N=5000) ---"
for pct in 1 10 50 100; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "5000" "x, x, 0"
  mod=$((100/pct))
  dltest_require "modify ${pct}% setup" "$WORK/t.db" \
    "UPDATE t SET b=1 WHERE id%$mod=0; SELECT dolt_add('-A'); SELECT dolt_commit('-m','pct');"
  expected=$((5000/mod))
  run_test "modify ${pct}% of 5000" \
    "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
    "$expected" "$WORK/t.db"
done

echo ""
echo "--- 9. Many columns (10 cols) ---"
rm -f "$WORK/t.db"
dltest_require "10-col init" "$WORK/t.db" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, c1 INT, c2 INT, c3 INT, c4 INT, c5 INT, c6 INT, c7 INT, c8 INT, c9 INT); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<1000) INSERT INTO t SELECT x,x,x,x,x,x,x,x,x,x FROM c; SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');"
dltest_require "10-col mod" "$WORK/t.db" \
  "UPDATE t SET c5=999 WHERE id%2=0; SELECT dolt_add('-A'); SELECT dolt_commit('-m','mod');"
run_test "10-col modify 50%" \
  "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
  "500" "$WORK/t.db"

echo ""
echo "--- 10. TEXT columns ---"
rm -f "$WORK/t.db"
dltest_require "text col init" "$WORK/t.db" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, status TEXT); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<1000) INSERT INTO t SELECT x,'name_'||x,'active' FROM c; SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');"
dltest_require "text col mod" "$WORK/t.db" \
  "UPDATE t SET status='inactive' WHERE id%5=0; SELECT dolt_add('-A'); SELECT dolt_commit('-m','mod');"
run_test "text col modify 20%" \
  "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
  "200" "$WORK/t.db"

echo ""
echo "--- 11. Working diff (uncommitted changes) ---"
for N in 100 1000 5000; do
  rm -f "$WORK/t.db"
  setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "$N" "x, x, 0"
  dltest_require "working diff setup N=$N" "$WORK/t.db" "UPDATE t SET b=1 WHERE id%2=0;"
  run_test "working diff N=$N" \
    "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING' AND diff_type='modified';" \
    "$((N/2))" "$WORK/t.db"
done

echo ""
echo "--- 12. No changes ---"
rm -f "$WORK/t.db"
setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "1000" "x, x, 0"
run_test "no-change diff" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "0" "$WORK/t.db"

echo ""
echo "--- 13. Performance: 10 changes on large table ---"
rm -f "$WORK/t.db"
dltest_require "100K create" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);"
i=1; while [ "$i" -le 100000 ]; do
  end=$((i+99999)); if [ "$end" -gt 100000 ]; then end=100000; fi
  dltest_require_slow "100K insert $i..$end" "$WORK/t.db" \
    "WITH RECURSIVE c(x) AS (VALUES($i) UNION ALL SELECT x+1 FROM c WHERE x<$end) INSERT INTO t SELECT x,x,0 FROM c;"
  i=$((end+1))
done
dltest_require_slow "100K commit" "$WORK/t.db" "SELECT dolt_add('-A'); SELECT dolt_commit('-m','100K');"
dltest_require_slow "100K update 10" "$WORK/t.db" "UPDATE t SET b=1 WHERE id<=10;"
timer="$WORK/diff_100k.ms"
t0=$(perl -MTime::HiRes=time -e 'print int(time()*1000)')
DLTEST_ENGINE_FINISHED_MS="$timer" run_test "10 changes on 100K" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING' AND diff_type='modified';" \
  "10" "$WORK/t.db"
t1=$(cat "$timer" 2>/dev/null || perl -MTime::HiRes=time -e 'print int(time()*1000)')
elapsed=$(( (t1 - t0) / 1000 ))
check_time "diff perf 100K" "$elapsed" "5"

echo ""
echo "--- 14. Diff after merge ---"
rm -f "$WORK/t.db"
setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT, b INT" "1000" "x, x, 0"
dltest_require "diff after merge setup" "$WORK/t.db" "
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET b=1 WHERE id<=100;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','feat');
SELECT dolt_checkout('main');
UPDATE t SET a=999 WHERE id=1;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main');
SELECT dolt_merge('feat');
"
run_test "post-merge count" "SELECT count(*) FROM t;" "1000" "$WORK/t.db"
run_test "post-merge feat change" "SELECT b FROM t WHERE id=50;" "1" "$WORK/t.db"
run_test "post-merge main change" "SELECT a FROM t WHERE id=1;" "999" "$WORK/t.db"

echo ""
echo "--- 15. Schema change diff ---"
rm -f "$WORK/t.db"
setup_table "$WORK/t.db" "id INTEGER PRIMARY KEY, a INT" "100" "x, x"
dltest_require "schema change setup" "$WORK/t.db" \
  "ALTER TABLE t ADD COLUMN b INT; UPDATE t SET b=99 WHERE id<=10; SELECT dolt_add('-A'); SELECT dolt_commit('-m','schema');"
run_test "schema change diff" \
  "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
  "10" "$WORK/t.db"

[ "$PASS" -gt 0 ] || dltest_fail "suite_floor" "no tests passed"
dltest_finish
