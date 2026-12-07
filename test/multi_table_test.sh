#!/bin/bash

QUICK=0
if [ "${2:-}" = "--quick" ]; then QUICK=1; fi

DOLTLITE="${1:-${DOLTLITE:-$(dirname "$0")/../build/doltlite}}"
DLTEST_STRIP_CR=1
DLTEST_TIMEOUT="${DLTEST_TIMEOUT:-60}"
source "$(dirname "$0")/lib/doltlite_test_common.sh"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/doltlite_multi_table.XXXXXX") || exit 1
trap 'rm -rf "$WORK"' EXIT

ts() { date +%s; }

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

if [ "$QUICK" = "1" ]; then
  NU=1000; NO=5000; NE=10000
  echo "=== QUICK: ${NU} users, ${NO} orders, ${NE} events ==="
else
  NU=10000; NO=50000; NE=100000
  echo "=== FULL: ${NU} users, ${NO} orders, ${NE} events ==="
fi

echo ""
echo "--- 1. Create 3 tables and load data ---"
t0=$(ts)
dltest_require_slow "initial load" "$WORK/db" "
CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT, email TEXT, age INTEGER, status TEXT DEFAULT 'active');
CREATE TABLE orders(id INTEGER PRIMARY KEY, user_id INTEGER, product TEXT, quantity INTEGER, price REAL, status TEXT);
CREATE TABLE events(id INTEGER PRIMARY KEY, user_id INTEGER, event_type TEXT, detail TEXT, ts INTEGER);

WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<${NU})
INSERT INTO users SELECT x, 'user_'||x, 'user_'||x||'@test.com', 18+(x%60), 'active' FROM c;

WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<${NO})
INSERT INTO orders SELECT x, 1+(x%${NU}),
  CASE x%5 WHEN 0 THEN 'Widget' WHEN 1 THEN 'Gadget' WHEN 2 THEN 'Doohickey' WHEN 3 THEN 'Thingamajig' ELSE 'Gizmo' END,
  1+(x%10), round(9.99+(x%100)*0.5,2),
  CASE x%3 WHEN 0 THEN 'pending' WHEN 1 THEN 'shipped' ELSE 'delivered' END
FROM c;

WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<${NE})
INSERT INTO events SELECT x, 1+(x%${NU}),
  CASE x%4 WHEN 0 THEN 'click' WHEN 1 THEN 'purchase' WHEN 2 THEN 'login' ELSE 'view' END,
  'event_'||x, 1700000000+x
FROM c;

SELECT dolt_add('-A');
SELECT dolt_commit('-m','initial load');
"
echo "  ($(( $(ts) - t0 ))s)"

run_test "users count" "SELECT count(*) FROM users;" "$NU" "$WORK/db"
run_test "orders count" "SELECT count(*) FROM orders;" "$NO" "$WORK/db"
run_test "events count" "SELECT count(*) FROM events;" "$NE" "$WORK/db"

echo ""
echo "--- 2. Cross-table queries ---"
t0=$(ts)
run_test "5 products" "SELECT count(DISTINCT product) FROM orders;" "5" "$WORK/db"
run_test "4 event types" "SELECT count(DISTINCT event_type) FROM events;" "4" "$WORK/db"
run_test "orders for user 42" "SELECT count(*) > 0 FROM orders WHERE user_id=42;" "1" "$WORK/db"
run_test "join: orders for older users" "SELECT count(*) > 0 FROM orders o JOIN users u ON o.user_id=u.id WHERE u.age>50;" "1" "$WORK/db"
run_test "avg price positive" "SELECT avg(price) > 0 FROM orders;" "1" "$WORK/db"
echo "  ($(( $(ts) - t0 ))s)"

echo ""
echo "--- 3. Bulk update + commit ---"
t0=$(ts)
dltest_require_slow "bulk update" "$WORK/db" "
UPDATE orders SET status='shipped' WHERE id % 2 = 0;
UPDATE users SET status='inactive' WHERE id % 100 = 0;
DELETE FROM events WHERE id % 10 = 0;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','bulk update');
"
echo "  ($(( $(ts) - t0 ))s)"

run_test "1% users inactive" "SELECT count(*) FROM users WHERE status='inactive';" "$((NU/100))" "$WORK/db"
run_test "90% events remain" "SELECT count(*) FROM events;" "$((NE - NE/10))" "$WORK/db"

echo ""
echo "--- 4. Diff ---"
t0=$(ts)
run_test "diff: orders modified" "SELECT count(*) > 0 FROM dolt_diff_orders WHERE diff_type='modified';" "1" "$WORK/db"
run_test "diff: events removed" "SELECT count(*) FROM dolt_diff_events WHERE diff_type='removed';" "$((NE/10))" "$WORK/db"
run_test "diff: users modified" "SELECT count(*) FROM dolt_diff_users WHERE diff_type='modified';" "$((NU/100))" "$WORK/db"
echo "  ($(( $(ts) - t0 ))s)"

echo ""
echo "--- 7. Branch + merge ---"
t0=$(ts)
dltest_require_slow "branch + merge" "$WORK/db" "
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
INSERT INTO users VALUES($((NU+1)), 'feature_user', 'feat@test.com', 30, 'active');
INSERT INTO orders VALUES($((NO+1)), $((NU+1)), 'NewProduct', 1, 49.99, 'pending');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','feature: new user + order');
SELECT dolt_checkout('main');
UPDATE users SET age=99 WHERE id=1;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main: update user 1');
SELECT dolt_merge('feature');
"
echo "  ($(( $(ts) - t0 ))s)"

run_test "merged: users count" "SELECT count(*) FROM users;" "$((NU+1))" "$WORK/db"
run_test "merged: orders count" "SELECT count(*) FROM orders;" "$((NO+1))" "$WORK/db"
run_test "merged: main change kept" "SELECT age FROM users WHERE id=1;" "99" "$WORK/db"
run_test "merged: feature order present" "SELECT product FROM orders WHERE id=$((NO+1));" "NewProduct" "$WORK/db"

echo ""
echo "--- 8. Clone ---"
t0=$(ts)
remote_uri=$(file_uri "$WORK/remote")
dltest_require_slow "clone push" "$WORK/db" "SELECT dolt_remote('add','origin','$remote_uri'); SELECT dolt_push('origin','main');"
run_test "clone ok" "SELECT dolt_clone('$remote_uri');" "0" "$WORK/clone"
echo "  ($(( $(ts) - t0 ))s)"

run_test "clone: users" "SELECT count(*) FROM users;" "$((NU+1))" "$WORK/clone"
run_test "clone: orders" "SELECT count(*) FROM orders;" "$((NO+1))" "$WORK/clone"
run_test "clone: events" "SELECT count(*) FROM events;" "$((NE - NE/10))" "$WORK/clone"

echo ""
echo "--- 9. Schema change ---"
t0=$(ts)
dltest_require_slow "schema change" "$WORK/db" "
ALTER TABLE users ADD COLUMN phone TEXT;
UPDATE users SET phone='555-'||id WHERE id<=100;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','add phone column');
"
echo "  ($(( $(ts) - t0 ))s)"

run_test "phone column populated" "SELECT phone FROM users WHERE id=42;" "555-42" "$WORK/db"
run_test "phone null for unset rows" "SELECT phone IS NULL FROM users WHERE id=500;" "1" "$WORK/db"

echo ""
echo "--- 10. Push schema change + pull ---"
t0=$(ts)
dltest_require_slow "push schema change" "$WORK/db" "SELECT dolt_push('origin','main');"
dltest_require_slow "pull schema change" "$WORK/clone" "SELECT dolt_pull('origin','main');"
echo "  ($(( $(ts) - t0 ))s)"

run_test "clone pulled schema change" "SELECT phone FROM users WHERE id=42;" "555-42" "$WORK/clone"

echo ""
echo "--- 11. Index creation ---"
t0=$(ts)
dltest_require_slow "index creation" "$WORK/db" "
CREATE INDEX idx_orders_user ON orders(user_id);
CREATE INDEX idx_events_user ON events(user_id);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','add indexes');
"
echo "  ($(( $(ts) - t0 ))s)"

run_test "2 indexes created" "SELECT count(*) FROM sqlite_master WHERE type='index' AND name LIKE 'idx_%';" "2" "$WORK/db"
run_test "users intact after index" "SELECT count(*) FROM users;" "$((NU+1))" "$WORK/db"
run_test "orders intact after index" "SELECT count(*) FROM orders;" "$((NO+1))" "$WORK/db"

echo ""
echo "--- 11. 20 dimension tables ---"
t0=$(ts)
for i in $(seq 1 20); do
  dltest_require_slow "dim table $i" "$WORK/db" \
    "CREATE TABLE dim_${i}(id INTEGER PRIMARY KEY, val TEXT, cat INTEGER); WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<500) INSERT INTO dim_${i} SELECT x,'dim${i}_'||x,x%10 FROM c;"
done
dltest_require_slow "commit 20 dim tables" "$WORK/db" "SELECT dolt_add('-A'); SELECT dolt_commit('-m','20 dim tables');"
echo "  ($(( $(ts) - t0 ))s)"

run_test "20 dim tables" "SELECT count(*) FROM sqlite_master WHERE type='table' AND name LIKE 'dim_%';" "20" "$WORK/db"
run_test "dim tables have 500 rows" "SELECT count(*) FROM dim_15;" "500" "$WORK/db"

echo ""
db_size=$(stat -f%z "$WORK/db" 2>/dev/null || stat -c%s "$WORK/db" 2>/dev/null)
db_mb=$((db_size / 1048576))
echo "  Database: ${db_mb}MB"
total=$((NU + NO + NE))
echo "  Rows: ~${total} across 23+ tables"

[ "$PASS" -gt 0 ] || dltest_fail "suite_floor" "no tests passed"
dltest_finish
