#!/bin/bash

DOLTLITE="${1:-${DOLTLITE:-$(dirname "$0")/../build/doltlite}}"
DLTEST_STRIP_CR=1
DLTEST_TIMEOUT="${DLTEST_TIMEOUT:-30}"
source "$(dirname "$0")/lib/doltlite_test_common.sh"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/doltlite_correctness.XXXXXX") || exit 1
trap 'rm -rf "$WORK"' EXIT
set -o pipefail

file_uri() {
  local path="$1"
  case "$(uname -s)" in
    MINGW*|MSYS*|CYGWIN*)
      printf "file://%s" "$(cygpath -m "$path")"
      ;;
    *)
      printf "file://%s" "$path"
      ;;
  esac
}

echo "=== Correctness Regression Tests ==="
echo ""

echo "--- 1. INSERT + SELECT round-trip ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  run_test "INTKEY round-trip N=$N" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    SELECT count(*), min(id), max(id), sum(val) FROM t;" \
    "$N|1|$N|$((N*(N+1)/2))" "$WORK/t.db"
done

for N in 100 2000; do
  rm -f "$WORK/t.db"
  run_test "3-col round-trip N=$N" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x,'v'||x FROM c;
    SELECT count(*), min(id), max(id) FROM t;" \
    "$N|1|$N" "$WORK/t.db"
done

echo ""
echo "--- 2. UPDATE correctness ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  dltest_require "UPDATE setup N=$N" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    UPDATE t SET val=val+1 WHERE id%2=0;"
  run_test "UPDATE count N=$N" "SELECT count(*) FROM t;" "$N" "$WORK/t.db"
  run_test "UPDATE changed N=$N" "SELECT count(*) FROM t WHERE val!=id;" "$((N/2))" "$WORK/t.db"
done

echo ""
echo "--- 3. Scan DELETE (no index) ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  run_test "scan DELETE no-idx N=$N" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    DELETE FROM t WHERE id%10=0;
    SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 4. Scan DELETE with index ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  run_test "scan DELETE with-idx N=$N" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    CREATE INDEX idx ON t(val);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    DELETE FROM t WHERE id%10=0;
    SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 5. BLOBKEY scan DELETE ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  run_test "BLOBKEY DELETE N=$N" "CREATE TABLE t(id PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    DELETE FROM t WHERE id%10=0;
    SELECT count(*) FROM t;" \
    "$((N - N/10))" "$WORK/t.db"
done

echo ""
echo "--- 6. Scan UPDATE with index ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  dltest_require "UPDATE+idx setup N=$N" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    CREATE INDEX idx ON t(val);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    UPDATE t SET val=-1 WHERE id%10=0;"
  run_test "UPDATE+idx count N=$N" "SELECT count(*) FROM t;" "$N" "$WORK/t.db"
  run_test "UPDATE+idx changed N=$N" "SELECT count(*) FROM t WHERE val=-1;" "$((N/10))" "$WORK/t.db"
done

echo ""
echo "--- 7. CREATE INDEX preserves data ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  dltest_require "CREATE INDEX setup N=$N" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT, status TEXT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x,CASE x%3 WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE 'c' END FROM c;
    UPDATE t SET status='x' WHERE id%2=0;
    CREATE INDEX idx ON t(status);"
  run_test "CREATE INDEX count N=$N" "SELECT count(*) FROM t;" "$N" "$WORK/t.db"
done

echo ""
echo "--- 8. Diff accuracy (incl. negative values: reads route through the
#       signed-int decoder, which must not shift a negative value) ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  dltest_require "diff setup N=$N" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x,0 FROM c;
    SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');
    UPDATE t SET b=-1 WHERE id%2=0;
    SELECT dolt_add('-A'); SELECT dolt_commit('-m','update');"
  run_test "diff accuracy N=$N" \
    "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
    "$((N/2))" "$WORK/t.db"
  # Explicit-ref diff decodes stored values via the signed-int reader; a
  # negative here would shift a negative value (UB) before the fix.
  run_test "diff negative readback N=$N" \
    "SELECT DISTINCT to_b FROM dolt_diff_t('HEAD^','HEAD') WHERE diff_type='modified';" \
    "-1" "$WORK/t.db"
done

echo ""
echo "--- 9. CTE correctness ---"
rm -f "$WORK/t.db"
run_test "CTE recursion" "CREATE TABLE tree(id INT, name TEXT, parent INT);
  INSERT INTO tree VALUES(1,'root',0),(2,'a',1),(3,'b',1),(4,'c',2);
  WITH RECURSIVE hier(id,name,parent) AS (
    SELECT id,name,parent FROM tree WHERE parent=0
    UNION ALL
    SELECT t.id,t.name,t.parent FROM tree t JOIN hier h ON t.parent=h.id
  ) SELECT count(*) FROM hier;" "4" "$WORK/t.db"

echo ""
echo "--- 10. EXISTS subquery ---"
rm -f "$WORK/t.db"
run_test "EXISTS subquery" "CREATE TABLE users(name TEXT); CREATE TABLE orders(user_name TEXT);
  INSERT INTO users VALUES('alice'),('bob');
  INSERT INTO orders VALUES('alice');
  SELECT name FROM users WHERE EXISTS (SELECT 1 FROM orders WHERE orders.user_name=users.name);" \
  "alice" :memory:

echo ""
echo "--- 11. LEFT JOIN ---"
rm -f "$WORK/t.db"
expected="x|p
x|q
y|r
z|"
run_test "LEFT JOIN" "CREATE TABLE a(x TEXT); CREATE TABLE b(x TEXT, y TEXT);
  INSERT INTO a VALUES('x'),('y'),('z');
  INSERT INTO b VALUES('x','p'),('x','q'),('y','r');
  SELECT a.x, b.y FROM a LEFT JOIN b ON a.x=b.x ORDER BY a.x, b.y;" \
  "$expected" :memory:

echo ""
echo "--- 12. Merge correctness ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  dltest_require "merge setup N=$N" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');
    SELECT dolt_branch('feat');
    SELECT dolt_checkout('feat');
    INSERT INTO t VALUES($((N+1)),999);
    SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat');
    SELECT dolt_checkout('main');
    UPDATE t SET val=0 WHERE id=1;
    SELECT dolt_add('-A'); SELECT dolt_commit('-m','main');
    SELECT dolt_merge('feat');"
  run_test "merge count N=$N" "SELECT count(*) FROM t;" "$((N+1))" "$WORK/t.db"
  run_test "merge feat row N=$N" "SELECT val FROM t WHERE id=$((N+1));" "999" "$WORK/t.db"
  run_test "merge main row N=$N" "SELECT val FROM t WHERE id=1;" "0" "$WORK/t.db"
done

echo ""
echo "--- 13. Clone correctness ---"
for N in 100 2000; do
  rm -f "$WORK/src.db" "$WORK/remote.db" "$WORK/clone.db"
  remote_uri=$(file_uri "$WORK/remote.db")
  dltest_require "clone push setup N=$N" "$WORK/src.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    SELECT dolt_add('-A'); SELECT dolt_commit('-m','data');
    SELECT dolt_remote('add','origin','$remote_uri');
    SELECT dolt_push('origin','main');"
  dltest_require "clone setup N=$N" "$WORK/clone.db" "SELECT dolt_clone('$remote_uri');"
  run_test "clone count N=$N" "SELECT count(*) FROM t;" "$N" "$WORK/clone.db"
  run_test "clone sum N=$N" "SELECT sum(val) FROM t;" "$((N*(N+1)/2))" "$WORK/clone.db"
done

echo ""
echo "--- 14. Persistence ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  dltest_require "persist setup N=$N" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    SELECT dolt_add('-A'); SELECT dolt_commit('-m','data');"
  run_test "persist count N=$N" "SELECT count(*) FROM t;" "$N" "$WORK/t.db"
  run_test "persist sum N=$N" "SELECT sum(val) FROM t;" "$((N*(N+1)/2))" "$WORK/t.db"
done

echo ""
echo "--- 15. Mixed ops ---"
for N in 100 2000; do
  rm -f "$WORK/t.db"
  dltest_require "mixed ops setup N=$N" "$WORK/t.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
    WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<$N)
    INSERT INTO t SELECT x,x FROM c;
    UPDATE t SET val=0 WHERE id%3=0;
    DELETE FROM t WHERE id%5=0;
    INSERT INTO t VALUES($((N+1)),999);
    SELECT count(*) FROM t;"
  run_test "mixed ops count N=$N" "SELECT count(*) FROM t;" "$((N - N/5 + 1))" "$WORK/t.db"
done

echo ""
echo "--- 16. Temp INSERT...SELECT * from main table (xfer-opt cross-backend) ---"
# Regression: INSERT INTO <temp> SELECT * FROM <main table> must not use the
# raw btree-cell xfer copy across the temp/prolly backend boundary, which
# inserted extra all-NULL rows. The row-by-row path must run instead.
run_test "temp INSERT SELECT * from main" "CREATE TABLE m(a,b);
  INSERT INTO m VALUES(1,2),(3,4);
  CREATE TEMP TABLE z(a,b);
  INSERT INTO z SELECT * FROM m;
  SELECT count(*)||':'||group_concat(a||'|'||b) FROM (SELECT a,b FROM z ORDER BY a);" \
  "2:1|2,3|4" :memory:

[ "$PASS" -gt 0 ] || dltest_fail "suite_floor" "no tests passed"
dltest_finish
