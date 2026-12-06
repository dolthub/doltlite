#!/bin/bash

set -u
DOLTLITE="${1:?usage: $0 <doltlite>}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0; fail=0; FAILED_NAMES=""
source "$(dirname "$0")/lib/vc_oracle_common.sh"

echo "=== Schema-Changing Cherry-Pick / Revert Tests ==="

echo ""
echo "--- 1: Cherry-pick ADD COLUMN ---"
DB="$TMPROOT/1.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); ALTER TABLE t ADD COLUMN extra INT DEFAULT 0; INSERT INTO t VALUES(2,'b',42); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "1_count" || vc_oracle_fail "1_count"
[ "$(vc_oracle_dl "$DB" "SELECT extra FROM t WHERE id=2;")" = "42" ] && vc_oracle_pass "1_new_col" || vc_oracle_fail "1_new_col"
[ "$(vc_oracle_dl "$DB" "SELECT extra FROM t WHERE id=1;")" = "0" ] && vc_oracle_pass "1_default" || vc_oracle_fail "1_default"

echo ""
echo "--- 2: Revert ADD COLUMN ---"
DB="$TMPROOT/2.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-Am','base'); ALTER TABLE t ADD COLUMN extra INT DEFAULT 0; INSERT INTO t VALUES(2,'b',42); SELECT dolt_commit('-Am','add col'); SELECT dolt_revert('HEAD');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "1" ] && vc_oracle_pass "2_count" || vc_oracle_fail "2_count"
[ "$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE id=1;")" = "a" ] && vc_oracle_pass "2_val" || vc_oracle_fail "2_val"

echo ""
echo "--- 3: Cherry-pick DROP COLUMN ---"
DB="$TMPROOT/3.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT); INSERT INTO t VALUES(1,10,100); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); ALTER TABLE t DROP COLUMN b; INSERT INTO t VALUES(2,20); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "3_count" || vc_oracle_fail "3_count"
[ "$(vc_oracle_dl "$DB" "SELECT a FROM t WHERE id=2;")" = "20" ] && vc_oracle_pass "3_new_row" || vc_oracle_fail "3_new_row"

echo ""
echo "--- 4: Cherry-pick RENAME COLUMN ---"
DB="$TMPROOT/4.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, old_name TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); ALTER TABLE t RENAME COLUMN old_name TO new_name; UPDATE t SET new_name='updated'; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT new_name FROM t WHERE id=1;")" = "updated" ] && vc_oracle_pass "4_renamed" || vc_oracle_fail "4_renamed"

echo ""
echo "--- 5: Cherry-pick CREATE TABLE ---"
DB="$TMPROOT/5.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); CREATE TABLE t2(id INTEGER PRIMARY KEY, x INT); INSERT INTO t2 VALUES(1,99); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t2;")" = "1" ] && vc_oracle_pass "5_new_table" || vc_oracle_fail "5_new_table"
[ "$(vc_oracle_dl "$DB" "SELECT x FROM t2 WHERE id=1;")" = "99" ] && vc_oracle_pass "5_data" || vc_oracle_fail "5_data"

echo ""
echo "--- 6: Revert CREATE TABLE ---"
DB="$TMPROOT/6.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); SELECT dolt_commit('-Am','base'); CREATE TABLE t2(id INTEGER PRIMARY KEY, x INT); INSERT INTO t2 VALUES(1,99); SELECT dolt_commit('-Am','add t2'); SELECT dolt_revert('HEAD');" >/dev/null
TBL_COUNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='t2';")
[ "$TBL_COUNT" = "0" ] && vc_oracle_pass "6_table_gone" || vc_oracle_fail "6_table_gone"

echo ""
echo "--- 7: Revert mixed schema + data ---"
DB="$TMPROOT/7.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'); SELECT dolt_commit('-Am','base'); ALTER TABLE t ADD COLUMN score INT DEFAULT 0; UPDATE t SET score=100 WHERE id=1; INSERT INTO t VALUES(3,'c',50); DELETE FROM t WHERE id=2; SELECT dolt_commit('-Am','mixed'); SELECT dolt_revert('HEAD');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "7_count" || vc_oracle_fail "7_count"
[ "$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE id=2;")" = "b" ] && vc_oracle_pass "7_deleted_back" || vc_oracle_fail "7_deleted_back"

echo ""
echo "--- 8: Cherry-pick CREATE INDEX ---"
DB="$TMPROOT/8.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); INSERT INTO t VALUES(1,10),(2,20); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); CREATE INDEX idx_k ON t(k); INSERT INTO t VALUES(3,30); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "8_count" || vc_oracle_fail "8_count"
INTEG=$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")
[ "$INTEG" = "ok" ] && vc_oracle_pass "8_integrity" || vc_oracle_fail "8_integrity"

echo ""
echo "--- 9: Revert CREATE INDEX ---"
DB="$TMPROOT/9.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); INSERT INTO t VALUES(1,10),(2,20); SELECT dolt_commit('-Am','base'); CREATE INDEX idx_k ON t(k); SELECT dolt_commit('-Am','add index'); SELECT dolt_revert('HEAD');" >/dev/null
IDX_COUNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM sqlite_master WHERE name='idx_k';")
[ "$IDX_COUNT" = "0" ] && vc_oracle_pass "9_index_gone" || vc_oracle_fail "9_index_gone"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "9_integrity" || vc_oracle_fail "9_integrity"

echo ""
echo "--- 10: Cherry-pick DROP INDEX ---"
DB="$TMPROOT/10.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx_k ON t(k); INSERT INTO t VALUES(1,10),(2,20); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); DROP INDEX idx_k; INSERT INTO t VALUES(3,30); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "10_count" || vc_oracle_fail "10_count"
IDX_COUNT=$(vc_oracle_dl "$DB" "SELECT count(*) FROM sqlite_master WHERE name='idx_k';")
[ "$IDX_COUNT" = "0" ] && vc_oracle_pass "10_index_gone" || vc_oracle_fail "10_index_gone"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "10_integrity" || vc_oracle_fail "10_integrity"

echo ""
echo "--- 11: Cherry-pick doesn't lose existing rows ---"
DB="$TMPROOT/11.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-Am','base'); INSERT INTO t VALUES(2,'main_only'); SELECT dolt_commit('-Am','main'); SELECT dolt_branch('feat', 'HEAD~1'); SELECT dolt_checkout('feat'); ALTER TABLE t ADD COLUMN x INT DEFAULT 0; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "11_count" || vc_oracle_fail "11_count"
[ "$(vc_oracle_dl "$DB" "SELECT v FROM t WHERE id=2;")" = "main_only" ] && vc_oracle_pass "11_existing" || vc_oracle_fail "11_existing"

echo ""
echo "--- 12: Revert doesn't affect later data ---"
DB="$TMPROOT/12.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-Am','c1'); ALTER TABLE t ADD COLUMN x INT DEFAULT 0; SELECT dolt_commit('-Am','c2 add col'); INSERT INTO t VALUES(2,'b',10); SELECT dolt_commit('-Am','c3 add row'); SELECT dolt_revert('HEAD~1');" >/dev/null
R=$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;" 2>&1)
[ -n "$R" ] && vc_oracle_pass "12_no_crash" || vc_oracle_fail "12_no_crash"

echo ""
echo ""
echo "--- 13: Cherry-pick and rebase with a schema change on BOTH sides ---"
# The replayed rows are relaid out for the merged schema, so the column actions
# the three-way produced have to reach the live catalog. Without them the
# leftover divergence surfaces as a schema conflict that has no rows to resolve.
for src in ADDCOL DROPCOL RENCOL; do
  case "$src" in
    ADDCOL) src_sql="ALTER TABLE t ADD COLUMN c INT DEFAULT 5;" ;;
    DROPCOL) src_sql="ALTER TABLE t DROP COLUMN b;" ;;
    RENCOL) src_sql="ALTER TABLE t RENAME COLUMN b TO bb;" ;;
  esac
  for tgt in ADDCOL DROPCOL RENCOL; do
    case "$tgt" in
      ADDCOL) tgt_sql="ALTER TABLE t ADD COLUMN d INT DEFAULT 1;" ;;
      DROPCOL) tgt_sql="ALTER TABLE t DROP COLUMN e;" ;;
      RENCOL) tgt_sql="ALTER TABLE t RENAME COLUMN e TO ee;" ;;
    esac

    DB="$TMPROOT/13_cp_${src}_${tgt}.db"
    vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, e INT);
      INSERT INTO t VALUES(1,1,1,1),(2,2,2,2);
      SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat');
      SELECT dolt_checkout('feat'); $src_sql SELECT dolt_commit('-Am','fc');
      SELECT dolt_checkout('main'); $tgt_sql SELECT dolt_commit('-Am','mc');" >/dev/null
    # A rolled-back cherry-pick also leaves 0 conflicts and 2 rows, so assert
    # the commit it returns rather than the state it failed to change.
    cp_out=$(vc_oracle_dl "$DB" "SELECT dolt_cherry_pick(dolt_hashof('feat'));")
    case "$cp_out" in
      [0-9a-f][0-9a-f][0-9a-f][0-9a-f]*)
        [ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] \
          && vc_oracle_pass "13_cherry_pick_${src}_over_${tgt}" \
          || vc_oracle_fail "13_cherry_pick_${src}_over_${tgt}" ;;
      *) vc_oracle_fail "13_cherry_pick_${src}_over_${tgt}" ;;
    esac

    DB="$TMPROOT/13_rb_${src}_${tgt}.db"
    vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, e INT);
      INSERT INTO t VALUES(1,1,1,1),(2,2,2,2);
      SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat');
      SELECT dolt_checkout('feat'); $src_sql SELECT dolt_commit('-Am','fc');
      SELECT dolt_checkout('main'); $tgt_sql SELECT dolt_commit('-Am','mc');" >/dev/null
    case "$(vc_oracle_dl "$DB/feat" "SELECT dolt_rebase('main');")" in
      *Successfully*) vc_oracle_pass "13_rebase_${src}_over_${tgt}" ;;
      *) vc_oracle_fail "13_rebase_${src}_over_${tgt}" ;;
    esac
  done
done

echo ""
echo "--- 14: Cherry-picked column keeps its values over a target ADD COLUMN ---"
DB="$TMPROOT/14.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
  INSERT INTO t VALUES(1,1),(2,2);
  SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat');
  SELECT dolt_checkout('feat');
  ALTER TABLE t ADD COLUMN c INT DEFAULT 5; UPDATE t SET c=42 WHERE id=1;
  SELECT dolt_commit('-Am','fc');
  SELECT dolt_checkout('main');
  ALTER TABLE t ADD COLUMN d INT DEFAULT 1; SELECT dolt_commit('-Am','mc');
  SELECT dolt_cherry_pick(dolt_hashof('feat'));" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT group_concat(name) FROM pragma_table_info('t');")" = "id,a,d,c" ] \
  && vc_oracle_pass "14_merged_column_order" || vc_oracle_fail "14_merged_column_order"
[ "$(vc_oracle_dl "$DB" "SELECT group_concat(id||','||a||','||d||','||c,' ') FROM t;")" = "1,1,1,42 2,2,1,5" ] \
  && vc_oracle_pass "14_merged_values" || vc_oracle_fail "14_merged_values"

echo "======================================="
vc_oracle_check_execution
echo "Results: $pass passed, $fail failed"
echo "======================================="
echo "__SUITE_COMPLETE__"
if [ $fail -gt 0 ]; then
  echo "Failed:$FAILED_NAMES"
  exit 1
fi
