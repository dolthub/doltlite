#!/bin/bash

set -u
DOLTLITE="${1:?usage: $0 <doltlite>}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0; fail=0; FAILED_NAMES=""
source "$(dirname "$0")/lib/vc_oracle_common.sh"

echo "=== BLOB Composite PK + Version Control Tests ==="

echo ""
echo "--- A: BLOB composite PK commit + reopen ---"

DB="$TMPROOT/a.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'DEADBEEF', 1, 'r1');
INSERT INTO t VALUES(X'CAFEBABE', 2, 'r2');
INSERT INTO t VALUES(X'DEADBEEF', 3, 'r3');
SELECT dolt_commit('-Am','init');
SQL
)" >/dev/null

CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
R1=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'DEADBEEF' AND b=1;")
R2=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'CAFEBABE' AND b=2;")
R3=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'DEADBEEF' AND b=3;")
[ "$CNT" = "3" ] && vc_oracle_pass "a_count" || vc_oracle_fail "a_count; got $CNT"
[ "$R1" = "r1" ] && vc_oracle_pass "a_r1" || vc_oracle_fail "a_r1; got $R1"
[ "$R2" = "r2" ] && vc_oracle_pass "a_r2" || vc_oracle_fail "a_r2; got $R2"
[ "$R3" = "r3" ] && vc_oracle_pass "a_r3" || vc_oracle_fail "a_r3; got $R3"

echo ""
echo "--- B: Non-overlapping merge ---"

DB="$TMPROOT/b.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'AA', 1, 'base1');
INSERT INTO t VALUES(X'BB', 1, 'base2');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(X'AA', 2, 'feat_aa2');
INSERT INTO t VALUES(X'CC', 1, 'feat_cc1');
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(X'BB', 2, 'main_bb2');
INSERT INTO t VALUES(X'DD', 1, 'main_dd1');
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
FAA2=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'AA' AND b=2;")
MBB2=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'BB' AND b=2;")
FCC1=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'CC' AND b=1;")
MDD1=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'DD' AND b=1;")
CONF=$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")
[ "$CNT" = "6" ] && vc_oracle_pass "b_count" || vc_oracle_fail "b_count; got $CNT"
[ "$FAA2" = "feat_aa2" ] && vc_oracle_pass "b_feat_row" || vc_oracle_fail "b_feat_row; got $FAA2"
[ "$MBB2" = "main_bb2" ] && vc_oracle_pass "b_main_row" || vc_oracle_fail "b_main_row; got $MBB2"
[ "$FCC1" = "feat_cc1" ] && vc_oracle_pass "b_feat_new" || vc_oracle_fail "b_feat_new; got $FCC1"
[ "$MDD1" = "main_dd1" ] && vc_oracle_pass "b_main_new" || vc_oracle_fail "b_main_new; got $MDD1"
[ "$CONF" = "0" ] && vc_oracle_pass "b_no_conflicts" || vc_oracle_fail "b_no_conflicts; got $CONF"

echo ""
echo "--- C: Modify-modify conflict ---"

DB="$TMPROOT/c.db"
VC_ORACLE_EXPECTATION=error vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'DEADBEEF', 1, 'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET v='feat_val' WHERE a=X'DEADBEEF';
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET v='main_val' WHERE a=X'DEADBEEF';
SELECT dolt_commit('-Am','main');
BEGIN;
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CONF=$(VC_ORACLE_EXPECTATION=error vc_oracle_dlq "$DB" "BEGIN;
SELECT dolt_merge('feat');
SELECT count(*) FROM dolt_conflicts;
ROLLBACK;")
VAL=$(VC_ORACLE_EXPECTATION=error vc_oracle_dlq "$DB" "BEGIN;
SELECT dolt_merge('feat');
SELECT v FROM t WHERE a=X'DEADBEEF';
ROLLBACK;")
[ "$CONF" = "1" ] && vc_oracle_pass "c_conflict" || vc_oracle_fail "c_conflict; got $CONF"
[ "$VAL" = "main_val" ] && vc_oracle_pass "c_ours_wins" || vc_oracle_fail "c_ours_wins; got $VAL"

echo ""
echo "--- D: Delete vs modify conflict ---"

DB="$TMPROOT/d.db"
VC_ORACLE_EXPECTATION=error vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'AABB', 1, 'target');
INSERT INTO t VALUES(X'CCDD', 1, 'bystander');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DELETE FROM t WHERE a=X'AABB';
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET v='modified' WHERE a=X'AABB';
SELECT dolt_commit('-Am','main');
BEGIN;
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CONF=$(VC_ORACLE_EXPECTATION=error vc_oracle_dlq "$DB" "BEGIN;
SELECT dolt_merge('feat');
SELECT count(*) FROM dolt_conflicts;
ROLLBACK;")
KEEP=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'CCDD';")
[ "$CONF" = "1" ] && vc_oracle_pass "d_dm_conflict" || vc_oracle_fail "d_dm_conflict; got $CONF"
[ "$KEEP" = "bystander" ] && vc_oracle_pass "d_bystander_ok" || vc_oracle_fail "d_bystander_ok; got $KEEP"

echo ""
echo "--- E: Convergent merge ---"

DB="$TMPROOT/e.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'FF00', 1, 'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET v='same' WHERE a=X'FF00';
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET v='same' WHERE a=X'FF00';
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CONF=$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")
VAL=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'FF00';")
[ "$CONF" = "0" ] && vc_oracle_pass "e_convergent_clean" || vc_oracle_fail "e_convergent_clean; got $CONF"
[ "$VAL" = "same" ] && vc_oracle_pass "e_convergent_val" || vc_oracle_fail "e_convergent_val; got $VAL"

echo ""
echo "--- F: Cherry-pick ---"

DB="$TMPROOT/f.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'AA', 1, 'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(X'BB', 2, 'feat');
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
SELECT dolt_cherry_pick(dolt_hashof('feat'));
SQL
)" >/dev/null

CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
VAL=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'BB' AND b=2;")
[ "$CNT" = "2" ] && vc_oracle_pass "f_cp_count" || vc_oracle_fail "f_cp_count; got $CNT"
[ "$VAL" = "feat" ] && vc_oracle_pass "f_cp_val" || vc_oracle_fail "f_cp_val; got $VAL"

echo ""
echo "--- G: Revert ---"

DB="$TMPROOT/g.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'AA', 1, 'original');
SELECT dolt_commit('-Am','base');
UPDATE t SET v='changed' WHERE a=X'AA';
INSERT INTO t VALUES(X'BB', 1, 'added');
SELECT dolt_commit('-Am','changes');
SELECT dolt_revert('HEAD');
SQL
)" >/dev/null

CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
VAL=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'AA';")
[ "$CNT" = "1" ] && vc_oracle_pass "g_revert_count" || vc_oracle_fail "g_revert_count; got $CNT"
[ "$VAL" = "original" ] && vc_oracle_pass "g_revert_val" || vc_oracle_fail "g_revert_val; got $VAL"

echo ""
echo "--- H: Byte-order edge cases through merge ---"

DB="$TMPROOT/h.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(a BLOB, b INT, v TEXT, PRIMARY KEY(a,b));
INSERT INTO t VALUES(X'00', 1, 'zero');
INSERT INTO t VALUES(X'FF', 1, 'ff');
INSERT INTO t VALUES(X'0000', 1, 'dbl_zero');
INSERT INTO t VALUES(X'00FF', 1, 'zero_ff');
INSERT INTO t VALUES(X'FF00', 1, 'ff_zero');
INSERT INTO t VALUES(X'', 1, 'empty');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(X'0001', 1, 'feat_01');
INSERT INTO t VALUES(X'7F', 1, 'feat_7f');
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(X'FFFE', 1, 'main_fffe');
INSERT INTO t VALUES(X'80', 1, 'main_80');
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
F01=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'0001';")
F7F=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'7F';")
MFE=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'FFFE';")
M80=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE a=X'80';")
CONF=$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")
[ "$CNT" = "10" ] && vc_oracle_pass "h_edge_count" || vc_oracle_fail "h_edge_count; got $CNT"
[ "$F01" = "feat_01" ] && vc_oracle_pass "h_feat_01" || vc_oracle_fail "h_feat_01; got $F01"
[ "$F7F" = "feat_7f" ] && vc_oracle_pass "h_feat_7f" || vc_oracle_fail "h_feat_7f; got $F7F"
[ "$MFE" = "main_fffe" ] && vc_oracle_pass "h_main_fffe" || vc_oracle_fail "h_main_fffe; got $MFE"
[ "$M80" = "main_80" ] && vc_oracle_pass "h_main_80" || vc_oracle_fail "h_main_80; got $M80"
[ "$CONF" = "0" ] && vc_oracle_pass "h_no_conflicts" || vc_oracle_fail "h_no_conflicts; got $CONF"

echo ""
echo "--- I: INT-first composite PK with BLOB ---"

DB="$TMPROOT/i.db"
vc_oracle_dl "$DB" "$(cat <<'SQL'
CREATE TABLE t(seq INT, data BLOB, v TEXT, PRIMARY KEY(seq, data));
INSERT INTO t VALUES(1, X'AA', 'base1');
INSERT INTO t VALUES(1, X'BB', 'base2');
INSERT INTO t VALUES(2, X'AA', 'base3');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(1, X'CC', 'feat');
INSERT INTO t VALUES(3, X'AA', 'feat3');
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2, X'BB', 'main');
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feat');
SQL
)" >/dev/null

CNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")
FCC=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE seq=1 AND data=X'CC';")
F3A=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE seq=3 AND data=X'AA';")
MBB=$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE seq=2 AND data=X'BB';")
CONF=$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")
[ "$CNT" = "6" ] && vc_oracle_pass "i_count" || vc_oracle_fail "i_count; got $CNT"
[ "$FCC" = "feat" ] && vc_oracle_pass "i_feat_row" || vc_oracle_fail "i_feat_row; got $FCC"
[ "$F3A" = "feat3" ] && vc_oracle_pass "i_feat3" || vc_oracle_fail "i_feat3; got $F3A"
[ "$MBB" = "main" ] && vc_oracle_pass "i_main_row" || vc_oracle_fail "i_main_row; got $MBB"
[ "$CONF" = "0" ] && vc_oracle_pass "i_no_conflicts" || vc_oracle_fail "i_no_conflicts; got $CONF"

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
