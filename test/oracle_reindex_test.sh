#!/bin/bash

set -u
DOLTLITE="${1:?usage: $0 <doltlite>}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0; fail=0; FAILED_NAMES=""
source "$(dirname "$0")/lib/vc_oracle_common.sh"

echo "=== REINDEX Tests ==="

echo ""
echo "--- 1: Basic REINDEX after commit ---"
DB="$TMPROOT/1.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10),(2,20),(3,30); SELECT dolt_commit('-Am','init'); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "1_count" || vc_oracle_fail "1_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=20;")" = "1" ] && vc_oracle_pass "1_idx" || vc_oracle_fail "1_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "1_integrity" || vc_oracle_fail "1_integrity"

echo ""
echo "--- 2: REINDEX with dirty working set ---"
DB="$TMPROOT/2.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10); SELECT dolt_commit('-Am','init'); INSERT INTO t VALUES(2,20); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "2_count" || vc_oracle_fail "2_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=20;")" = "1" ] && vc_oracle_pass "2_idx" || vc_oracle_fail "2_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "2_integrity" || vc_oracle_fail "2_integrity"

echo ""
echo "--- 3: Multiple indexes ---"
DB="$TMPROOT/3.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT); CREATE INDEX idx_a ON t(a); CREATE INDEX idx_b ON t(b); CREATE INDEX idx_ab ON t(a,b); INSERT INTO t VALUES(1,10,'x'),(2,20,'y'),(3,10,'x'); SELECT dolt_commit('-Am','init'); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "3_count" || vc_oracle_fail "3_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE a=10;")" = "2" ] && vc_oracle_pass "3_idx_a" || vc_oracle_fail "3_idx_a"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE b='x';")" = "2" ] && vc_oracle_pass "3_idx_b" || vc_oracle_fail "3_idx_b"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE a=10 AND b='x';")" = "2" ] && vc_oracle_pass "3_idx_ab" || vc_oracle_fail "3_idx_ab"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "3_integrity" || vc_oracle_fail "3_integrity"

echo ""
echo "--- 4: NULLs in indexed columns ---"
DB="$TMPROOT/4.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,NULL),(2,NULL),(3,10); SELECT dolt_commit('-Am','init'); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "4_count" || vc_oracle_fail "4_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k IS NULL;")" = "2" ] && vc_oracle_pass "4_null" || vc_oracle_fail "4_null"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "4_integrity" || vc_oracle_fail "4_integrity"

echo ""
echo "--- 5: WITHOUT ROWID table ---"
DB="$TMPROOT/5.db"
vc_oracle_dl "$DB" "CREATE TABLE t(a TEXT PRIMARY KEY, b INT); CREATE INDEX idx ON t(b); INSERT INTO t VALUES('x',10),('y',20),('z',10); SELECT dolt_commit('-Am','init'); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "5_count" || vc_oracle_fail "5_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE b=10;")" = "2" ] && vc_oracle_pass "5_idx" || vc_oracle_fail "5_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "5_integrity" || vc_oracle_fail "5_integrity"

echo ""
echo "--- 6: Compound PK ---"
DB="$TMPROOT/6.db"
vc_oracle_dl "$DB" "CREATE TABLE t(a INT, b INT, c TEXT, PRIMARY KEY(a,b)); CREATE INDEX idx ON t(c); INSERT INTO t VALUES(1,1,'alpha'),(1,2,'beta'),(2,1,'alpha'); SELECT dolt_commit('-Am','init'); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "6_count" || vc_oracle_fail "6_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE c='alpha';")" = "2" ] && vc_oracle_pass "6_idx" || vc_oracle_fail "6_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "6_integrity" || vc_oracle_fail "6_integrity"

echo ""
echo "--- 7: REINDEX after merge ---"
DB="$TMPROOT/7.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,20); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,30); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
vc_oracle_dl "$DB" "REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "7_count" || vc_oracle_fail "7_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=20;")" = "1" ] && vc_oracle_pass "7_idx" || vc_oracle_fail "7_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "7_integrity" || vc_oracle_fail "7_integrity"

echo ""
echo "--- 8: REINDEX after checkout ---"
DB="$TMPROOT/8.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10),(2,20); SELECT dolt_commit('-Am','init'); SELECT dolt_branch('other'); SELECT dolt_checkout('other'); INSERT INTO t VALUES(3,30); SELECT dolt_commit('-Am','other'); SELECT dolt_checkout('main'); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "8_count" || vc_oracle_fail "8_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "8_integrity" || vc_oracle_fail "8_integrity"

echo ""
echo "--- 9: REINDEX after reopen ---"
DB="$TMPROOT/9.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10),(2,20),(3,30); SELECT dolt_commit('-Am','init');" >/dev/null
vc_oracle_dl "$DB" "REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "9_count" || vc_oracle_fail "9_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=20;")" = "1" ] && vc_oracle_pass "9_idx" || vc_oracle_fail "9_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "9_integrity" || vc_oracle_fail "9_integrity"

echo ""
echo "--- 10: REINDEX after DELETE ---"
DB="$TMPROOT/10.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10),(2,20),(3,30),(4,40),(5,50); SELECT dolt_commit('-Am','init'); DELETE FROM t WHERE id IN (2,4); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "10_count" || vc_oracle_fail "10_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k>0;")" = "3" ] && vc_oracle_pass "10_idx" || vc_oracle_fail "10_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "10_integrity" || vc_oracle_fail "10_integrity"

echo ""
echo "--- 11: REINDEX after UPDATE ---"
DB="$TMPROOT/11.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10),(2,20),(3,30); SELECT dolt_commit('-Am','init'); UPDATE t SET k=99 WHERE id=2; REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=99;")" = "1" ] && vc_oracle_pass "11_updated" || vc_oracle_fail "11_updated"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=20;")" = "0" ] && vc_oracle_pass "11_old_gone" || vc_oracle_fail "11_old_gone"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "11_integrity" || vc_oracle_fail "11_integrity"

echo ""
echo "--- 12: UNIQUE index ---"
DB="$TMPROOT/12.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT UNIQUE); INSERT INTO t VALUES(1,10),(2,20),(3,30); SELECT dolt_commit('-Am','init'); REINDEX;" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "12_count" || vc_oracle_fail "12_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "12_integrity" || vc_oracle_fail "12_integrity"

echo ""
echo "--- 13: REINDEX + commit + reopen ---"
DB="$TMPROOT/13.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10),(2,20); SELECT dolt_commit('-Am','init'); INSERT INTO t VALUES(3,30); REINDEX; SELECT dolt_commit('-Am','after_reindex');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "13_count" || vc_oracle_fail "13_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=30;")" = "1" ] && vc_oracle_pass "13_idx" || vc_oracle_fail "13_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "13_integrity" || vc_oracle_fail "13_integrity"

echo ""
echo "--- 14: Large table (1000 rows) ---"
DB="$TMPROOT/14.db"
{
  echo "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT);"
  echo "CREATE INDEX idx ON t(k);"
  echo "BEGIN;"
  for i in $(seq 1 1000); do echo "INSERT INTO t VALUES($i,$i,'row_$i');"; done
  echo "COMMIT;"
  echo "SELECT dolt_commit('-Am','init');"
  echo "REINDEX;"
} | vc_oracle_run_doltlite "$DB" >/dev/null 2>&1
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "1000" ] && vc_oracle_pass "14_count" || vc_oracle_fail "14_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=500;")" = "1" ] && vc_oracle_pass "14_idx" || vc_oracle_fail "14_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "14_integrity" || vc_oracle_fail "14_integrity"

echo ""
echo "======================================="
vc_oracle_check_execution
echo "Results: $pass passed, $fail failed"
echo "======================================="
echo "__SUITE_COMPLETE__"
if [ $fail -gt 0 ]; then
  echo "Failed:$FAILED_NAMES"
  exit 1
fi
