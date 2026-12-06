#!/bin/bash

set -u
DOLTLITE="${1:?usage: $0 <doltlite>}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0; fail=0; FAILED_NAMES=""
source "$(dirname "$0")/lib/vc_oracle_common.sh"

echo "=== Generated Columns + Version Control Tests ==="

echo ""
echo "--- A: STORED generated column commit + reopen ---"

DB="$TMPROOT/a.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*2) STORED);
INSERT INTO t(id,x) VALUES(1,10),(2,20),(3,30);
SELECT dolt_commit('-Am','init');
SQL
)" >/dev/null

R1=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=1;")
R2=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=2;")
R3=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=3;")
[ "$R1" = "20" ] && vc_oracle_pass "a_stored_reopen_r1" || vc_oracle_fail "a_stored_reopen_r1; got $R1"
[ "$R2" = "40" ] && vc_oracle_pass "a_stored_reopen_r2" || vc_oracle_fail "a_stored_reopen_r2; got $R2"
[ "$R3" = "60" ] && vc_oracle_pass "a_stored_reopen_r3" || vc_oracle_fail "a_stored_reopen_r3; got $R3"

echo ""
echo "--- B: VIRTUAL generated column commit + reopen ---"

DB="$TMPROOT/b.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x+100) VIRTUAL);
INSERT INTO t(id,x) VALUES(1,5),(2,15);
SELECT dolt_commit('-Am','init');
SQL
)" >/dev/null

R1=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=1;")
R2=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=2;")
[ "$R1" = "105" ] && vc_oracle_pass "b_virtual_reopen_r1" || vc_oracle_fail "b_virtual_reopen_r1; got $R1"
[ "$R2" = "115" ] && vc_oracle_pass "b_virtual_reopen_r2" || vc_oracle_fail "b_virtual_reopen_r2; got $R2"

echo ""
echo "--- C: Non-overlapping merge with STORED generated column ---"

DB="$TMPROOT/c.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*2) STORED);
INSERT INTO t(id,x) VALUES(1,10),(2,20);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET x=15 WHERE id=1;
SELECT dolt_commit('-Am','feat: x=15');
SELECT dolt_checkout('main');
UPDATE t SET x=25 WHERE id=2;
SELECT dolt_commit('-Am','main: x=25');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

R1=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=1;")
R2=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=2;")
[ "$R1" = "30" ] && vc_oracle_pass "c_merge_stored_r1" || vc_oracle_fail "c_merge_stored_r1; got $R1"
[ "$R2" = "50" ] && vc_oracle_pass "c_merge_stored_r2" || vc_oracle_fail "c_merge_stored_r2; got $R2"

echo ""
echo "--- D: Non-overlapping merge with VIRTUAL generated column ---"

DB="$TMPROOT/d.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*3) VIRTUAL);
INSERT INTO t(id,x) VALUES(1,10),(2,20);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t(id,x) VALUES(3,30);
SELECT dolt_commit('-Am','feat: add row');
SELECT dolt_checkout('main');
UPDATE t SET x=25 WHERE id=2;
SELECT dolt_commit('-Am','main: update');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

R2=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=2;")
R3=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=3;")
CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
[ "$R2" = "75" ] && vc_oracle_pass "d_merge_virtual_r2" || vc_oracle_fail "d_merge_virtual_r2; got $R2"
[ "$R3" = "90" ] && vc_oracle_pass "d_merge_virtual_r3" || vc_oracle_fail "d_merge_virtual_r3; got $R3"
[ "$CNT" = "3" ] && vc_oracle_pass "d_merge_virtual_count" || vc_oracle_fail "d_merge_virtual_count; got $CNT"

echo ""
echo "--- E: Conflict on base column of generated col ---"

DB="$TMPROOT/e.db"
VC_ORACLE_EXPECTATION=error vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*2) STORED);
INSERT INTO t(id,x) VALUES(1,10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET x=100 WHERE id=1;
SELECT dolt_commit('-Am','feat: x=100');
SELECT dolt_checkout('main');
UPDATE t SET x=200 WHERE id=1;
SELECT dolt_commit('-Am','main: x=200');
BEGIN;
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CONFLICTS=$(VC_ORACLE_EXPECTATION=error vc_oracle_dlq "$DB" "BEGIN;
SELECT dolt_merge('feat');
SELECT count(*) FROM dolt_conflicts;
ROLLBACK;")
XVAL=$(VC_ORACLE_EXPECTATION=error vc_oracle_dlq "$DB" "BEGIN;
SELECT dolt_merge('feat');
SELECT x FROM t WHERE id=1;
ROLLBACK;")
YVAL=$(VC_ORACLE_EXPECTATION=error vc_oracle_dlq "$DB" "BEGIN;
SELECT dolt_merge('feat');
SELECT y FROM t WHERE id=1;
ROLLBACK;")
[ "$CONFLICTS" = "1" ] && vc_oracle_pass "e_conflict_detected" || vc_oracle_fail "e_conflict_detected; got $CONFLICTS"
# Engine output is untrusted: arithmetic on a non-number aborts the suite.
if [ -n "$XVAL" ] && [ -z "${XVAL//[0-9-]/}" ] && [ "$YVAL" = "$((XVAL*2))" ]; then
  vc_oracle_pass "e_generated_consistent"
else
  vc_oracle_fail "e_generated_consistent; x=$XVAL y=$YVAL"
fi

echo ""
echo "--- F: Cherry-pick with generated column ---"

DB="$TMPROOT/f.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*2) STORED);
INSERT INTO t(id,x) VALUES(1,10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t(id,x) VALUES(2,20);
UPDATE t SET x=15 WHERE id=1;
SELECT dolt_commit('-Am','feat changes');
SELECT dolt_checkout('main');
SELECT dolt_cherry_pick(dolt_hashof('feat'));
SQL
)" >/dev/null

R1=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=1;")
R2=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=2;")
[ "$R1" = "30" ] && vc_oracle_pass "f_cherry_pick_r1" || vc_oracle_fail "f_cherry_pick_r1; got $R1"
[ "$R2" = "40" ] && vc_oracle_pass "f_cherry_pick_r2" || vc_oracle_fail "f_cherry_pick_r2; got $R2"

echo ""
echo "--- G: Revert with generated column ---"

DB="$TMPROOT/g.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*2) STORED);
INSERT INTO t(id,x) VALUES(1,10);
SELECT dolt_commit('-Am','base');
UPDATE t SET x=99 WHERE id=1;
INSERT INTO t(id,x) VALUES(2,50);
SELECT dolt_commit('-Am','changes');
SELECT dolt_revert('HEAD');
SQL
)" >/dev/null

CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
R1=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=1;")
[ "$CNT" = "1" ] && vc_oracle_pass "g_revert_count" || vc_oracle_fail "g_revert_count; got $CNT"
[ "$R1" = "20" ] && vc_oracle_pass "g_revert_r1_restored" || vc_oracle_fail "g_revert_r1_restored; got $R1"

echo ""
echo "--- H: Expression preserved across checkout ---"

DB="$TMPROOT/h.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*3) STORED);
INSERT INTO t(id,x) VALUES(1,10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
SELECT dolt_checkout('other');
INSERT INTO t(id,x) VALUES(2,20);
SELECT dolt_commit('-Am','other');
SELECT dolt_checkout('main');
INSERT INTO t(id,x) VALUES(3,30);
SELECT dolt_commit('-Am','main');
SQL
)" >/dev/null

R3=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=3;")
[ "$R3" = "90" ] && vc_oracle_pass "h_main_expression" || vc_oracle_fail "h_main_expression; got $R3"

R2=$(vc_oracle_dl "$DB/other" "SELECT y FROM t WHERE id=2;")
[ "$R2" = "60" ] && vc_oracle_pass "h_other_expression" || vc_oracle_fail "h_other_expression; got $R2"

echo ""
echo "--- I: Convergent merge with generated column ---"

DB="$TMPROOT/i.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT, y INT GENERATED ALWAYS AS (x*2) STORED);
INSERT INTO t(id,x) VALUES(1,10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET x=50 WHERE id=1;
SELECT dolt_commit('-Am','feat: x=50');
SELECT dolt_checkout('main');
UPDATE t SET x=50 WHERE id=1;
SELECT dolt_commit('-Am','main: x=50');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CONFLICTS=$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")
YVAL=$(vc_oracle_dl "$DB" "SELECT y FROM t WHERE id=1;")
[ "$CONFLICTS" = "0" ] && vc_oracle_pass "i_convergent_no_conflict" || vc_oracle_fail "i_convergent_no_conflict; got $CONFLICTS"
[ "$YVAL" = "100" ] && vc_oracle_pass "i_convergent_value" || vc_oracle_fail "i_convergent_value; got $YVAL"

echo ""
echo "--- J: Multiple generated columns through merge ---"

DB="$TMPROOT/j.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  a INT,
  b INT,
  sum_ab INT GENERATED ALWAYS AS (a+b) STORED,
  prod_ab INT GENERATED ALWAYS AS (a*b) STORED
);
INSERT INTO t(id,a,b) VALUES(1,3,4),(2,5,6);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET a=10 WHERE id=1;
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET b=20 WHERE id=2;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

SUM1=$(vc_oracle_dl "$DB" "SELECT sum_ab FROM t WHERE id=1;")
PROD1=$(vc_oracle_dl "$DB" "SELECT prod_ab FROM t WHERE id=1;")
SUM2=$(vc_oracle_dl "$DB" "SELECT sum_ab FROM t WHERE id=2;")
PROD2=$(vc_oracle_dl "$DB" "SELECT prod_ab FROM t WHERE id=2;")
[ "$SUM1" = "14" ] && vc_oracle_pass "j_multi_sum1" || vc_oracle_fail "j_multi_sum1; got $SUM1"
[ "$PROD1" = "40" ] && vc_oracle_pass "j_multi_prod1" || vc_oracle_fail "j_multi_prod1; got $PROD1"
[ "$SUM2" = "25" ] && vc_oracle_pass "j_multi_sum2" || vc_oracle_fail "j_multi_sum2; got $SUM2"
[ "$PROD2" = "100" ] && vc_oracle_pass "j_multi_prod2" || vc_oracle_fail "j_multi_prod2; got $PROD2"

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
