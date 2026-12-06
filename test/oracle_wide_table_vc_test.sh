#!/bin/bash

set -u
DOLTLITE="${1:?usage: $0 <doltlite>}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0; fail=0; FAILED_NAMES=""
source "$(dirname "$0")/lib/vc_oracle_common.sh"

gen_cols() { local n=$1; for i in $(seq 1 $n); do echo -n "c$i INT"; [ $i -lt $n ] && echo -n ", "; done; }
gen_vals() { local n=$1; for i in $(seq 1 $n); do echo -n "$i"; [ $i -lt $n ] && echo -n ","; done; }

echo "=== Wide Table + Version Control Tests ==="

echo ""
echo "--- 1: 100-column commit + reopen ---"
DB="$TMPROOT/1.db"
COLS=$(gen_cols 100); VALS=$(gen_vals 100)
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS); INSERT INTO t VALUES(1, $VALS); SELECT dolt_commit('-Am','init');" >/dev/null
R1=$(vc_oracle_dl "$DB" "SELECT c1 FROM t WHERE id=1;")
R65=$(vc_oracle_dl "$DB" "SELECT c65 FROM t WHERE id=1;")
R100=$(vc_oracle_dl "$DB" "SELECT c100 FROM t WHERE id=1;")
[ "$R1" = "1" ] && vc_oracle_pass "1_c1" || vc_oracle_fail "1_c1; got $R1"
[ "$R65" = "65" ] && vc_oracle_pass "1_c65" || vc_oracle_fail "1_c65; got $R65"
[ "$R100" = "100" ] && vc_oracle_pass "1_c100" || vc_oracle_fail "1_c100; got $R100"

echo ""
echo "--- 2: 100-column non-overlapping merge ---"
DB="$TMPROOT/2.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS); INSERT INTO t VALUES(1, $VALS); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET c25=999 WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); UPDATE t SET c75=888 WHERE id=1; SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT c25 FROM t WHERE id=1;")" = "999" ] && vc_oracle_pass "2_feat_col" || vc_oracle_fail "2_feat_col"
[ "$(vc_oracle_dl "$DB" "SELECT c75 FROM t WHERE id=1;")" = "888" ] && vc_oracle_pass "2_main_col" || vc_oracle_fail "2_main_col"
[ "$(vc_oracle_dl "$DB" "SELECT c50 FROM t WHERE id=1;")" = "50" ] && vc_oracle_pass "2_unchanged" || vc_oracle_fail "2_unchanged"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")" = "0" ] && vc_oracle_pass "2_no_conflicts" || vc_oracle_fail "2_no_conflicts"

echo ""
echo "--- 3: 100-column conflict (same column both sides) ---"
DB="$TMPROOT/3.db"
CONF=$(
  vc_oracle_run_doltlite --expect-error "$DB" 2>/dev/null <<SQL | awk -F'|' '$1=="CONF"{print $2}'
CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS);
INSERT INTO t VALUES(1, $VALS);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET c50=1000 WHERE id=1;
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET c50=2000 WHERE id=1;
SELECT dolt_commit('-Am','main');
BEGIN;
SELECT dolt_merge('feat');
SELECT 'CONF', count(*) FROM dolt_conflicts;
SQL
)
[ "$CONF" = "1" ] && vc_oracle_pass "3_conflict" || vc_oracle_fail "3_conflict"
[ "$(vc_oracle_dl "$DB" "SELECT c50 FROM t WHERE id=1;")" = "2000" ] && vc_oracle_pass "3_ours_wins" || vc_oracle_fail "3_ours_wins"

echo ""
echo "--- 4: 200-column non-overlapping merge ---"
DB="$TMPROOT/4.db"
COLS200=$(gen_cols 200); VALS200=$(gen_vals 200)
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS200); INSERT INTO t VALUES(1, $VALS200); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET c1=111, c100=222, c200=333 WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); UPDATE t SET c50=444, c150=555 WHERE id=1; SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT c1 FROM t WHERE id=1;")" = "111" ] && vc_oracle_pass "4_c1" || vc_oracle_fail "4_c1"
[ "$(vc_oracle_dl "$DB" "SELECT c50 FROM t WHERE id=1;")" = "444" ] && vc_oracle_pass "4_c50" || vc_oracle_fail "4_c50"
[ "$(vc_oracle_dl "$DB" "SELECT c100 FROM t WHERE id=1;")" = "222" ] && vc_oracle_pass "4_c100" || vc_oracle_fail "4_c100"
[ "$(vc_oracle_dl "$DB" "SELECT c150 FROM t WHERE id=1;")" = "555" ] && vc_oracle_pass "4_c150" || vc_oracle_fail "4_c150"
[ "$(vc_oracle_dl "$DB" "SELECT c200 FROM t WHERE id=1;")" = "333" ] && vc_oracle_pass "4_c200" || vc_oracle_fail "4_c200"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "4_integrity" || vc_oracle_fail "4_integrity"

echo ""
echo "--- 5: 80-column cherry-pick ---"
DB="$TMPROOT/5.db"
COLS80=$(gen_cols 80); VALS80=$(gen_vals 80)
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS80); INSERT INTO t VALUES(1, $VALS80); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET c1=111, c40=222, c80=333 WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT c1 FROM t WHERE id=1;")" = "111" ] && vc_oracle_pass "5_c1" || vc_oracle_fail "5_c1"
[ "$(vc_oracle_dl "$DB" "SELECT c40 FROM t WHERE id=1;")" = "222" ] && vc_oracle_pass "5_c40" || vc_oracle_fail "5_c40"
[ "$(vc_oracle_dl "$DB" "SELECT c80 FROM t WHERE id=1;")" = "333" ] && vc_oracle_pass "5_c80" || vc_oracle_fail "5_c80"

echo ""
echo "--- 6: 80-column revert ---"
DB="$TMPROOT/6.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS80); INSERT INTO t VALUES(1, $VALS80); SELECT dolt_commit('-Am','base'); UPDATE t SET c1=999, c80=888 WHERE id=1; INSERT INTO t(id, c1) VALUES(2, 42); SELECT dolt_commit('-Am','changes'); SELECT dolt_revert('HEAD');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "1" ] && vc_oracle_pass "6_count" || vc_oracle_fail "6_count"
[ "$(vc_oracle_dl "$DB" "SELECT c1 FROM t WHERE id=1;")" = "1" ] && vc_oracle_pass "6_c1_reverted" || vc_oracle_fail "6_c1_reverted"
[ "$(vc_oracle_dl "$DB" "SELECT c80 FROM t WHERE id=1;")" = "80" ] && vc_oracle_pass "6_c80_reverted" || vc_oracle_fail "6_c80_reverted"

echo ""
echo "--- 7: 80-column table with index ---"
DB="$TMPROOT/7.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS80); CREATE INDEX idx ON t(c40); INSERT INTO t VALUES(1, $VALS80); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET c40=999 WHERE id=1; INSERT INTO t(id, c1, c40) VALUES(2, 10, 500); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t(id, c1, c40) VALUES(3, 20, 600); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "7_count" || vc_oracle_fail "7_count"
[ "$(vc_oracle_dl "$DB" "SELECT c40 FROM t WHERE id=1;")" = "999" ] && vc_oracle_pass "7_updated" || vc_oracle_fail "7_updated"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "7_integrity" || vc_oracle_fail "7_integrity"

echo ""
echo "--- 8: 100-column, multiple rows, both sides add ---"
DB="$TMPROOT/8.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS); INSERT INTO t VALUES(1, $VALS); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t(id, c1, c50, c100) VALUES(2, 10, 20, 30); INSERT INTO t(id, c1, c50, c100) VALUES(3, 40, 50, 60); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t(id, c1, c50, c100) VALUES(4, 70, 80, 90); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "4" ] && vc_oracle_pass "8_count" || vc_oracle_fail "8_count"
[ "$(vc_oracle_dl "$DB" "SELECT c50 FROM t WHERE id=2;")" = "20" ] && vc_oracle_pass "8_feat_row" || vc_oracle_fail "8_feat_row"
[ "$(vc_oracle_dl "$DB" "SELECT c50 FROM t WHERE id=4;")" = "80" ] && vc_oracle_pass "8_main_row" || vc_oracle_fail "8_main_row"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")" = "0" ] && vc_oracle_pass "8_no_conflicts" || vc_oracle_fail "8_no_conflicts"

echo ""
echo "--- 9: 100-column convergent merge ---"
DB="$TMPROOT/9.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS); INSERT INTO t VALUES(1, $VALS); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET c99=777 WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); UPDATE t SET c99=777 WHERE id=1; SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")" = "0" ] && vc_oracle_pass "9_no_conflict" || vc_oracle_fail "9_no_conflict"
[ "$(vc_oracle_dl "$DB" "SELECT c99 FROM t WHERE id=1;")" = "777" ] && vc_oracle_pass "9_converged" || vc_oracle_fail "9_converged"

echo ""
echo "--- 10: Reopen after 100-column merge ---"
DB="$TMPROOT/10.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, $COLS); INSERT INTO t VALUES(1, $VALS); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET c1=111 WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); UPDATE t SET c100=999 WHERE id=1; SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat'); SELECT dolt_commit('--allow-empty','-Am','merged');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT c1 FROM t WHERE id=1;")" = "111" ] && vc_oracle_pass "10_c1" || vc_oracle_fail "10_c1"
[ "$(vc_oracle_dl "$DB" "SELECT c100 FROM t WHERE id=1;")" = "999" ] && vc_oracle_pass "10_c100" || vc_oracle_fail "10_c100"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "10_integrity" || vc_oracle_fail "10_integrity"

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
