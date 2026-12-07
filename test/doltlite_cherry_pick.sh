#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Cherry-Pick & Revert Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_cp_basic.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat_row');
SELECT dolt_commit('-A','-m','add feat_row');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_basic_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_basic_count" "SELECT count(*) FROM t;" "2" "$DB"
run_test "cp_basic_val" "SELECT v FROM t WHERE id=2;" "feat_row" "$DB"
run_test_match "cp_basic_msg" "SELECT message FROM dolt_log LIMIT 1;" "^add feat_row$" "$DB"
run_test "cp_basic_branch" "SELECT active_branch();" "main" "$DB"
run_test "cp_basic_log" "SELECT count(*) FROM dolt_log;" "3" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_middle.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(10,'feat1');
SELECT dolt_commit('-A','-m','feat commit 1');
INSERT INTO t VALUES(11,'feat2');
SELECT dolt_commit('-A','-m','feat commit 2');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
CP_HASH=$(echo "SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1;" | $DOLTLITE "$DB/feat" 2>&1)
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_middle_pick" \
  "SELECT dolt_cherry_pick('$CP_HASH');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "cp_middle_count" "SELECT count(*) FROM t;" "2" "$DB"
run_test "cp_middle_has10" "SELECT v FROM t WHERE id=10;" "feat1" "$DB"
run_test "cp_middle_no11" "SELECT count(*) FROM t WHERE id=11;" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_conflict.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'orig');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET v='feat_val' WHERE id=1;
SELECT dolt_commit('-A','-m','feat modifies row 1');
SELECT dolt_checkout('main');
UPDATE t SET v='main_val' WHERE id=1;
SELECT dolt_commit('-A','-m','main modifies row 1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "cp_conflict_msg" \
  "SELECT dolt_cherry_pick('feat');" \
  "conflict|rolled back" "$DB"
run_test "cp_conflict_resolved" "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
run_test "cp_conflict_ours" "SELECT v FROM t WHERE id=1;" "main_val" "$DB"

DB="$DLTEST_TMPDIR/test_cp_conflict_same_session.db"; rm -f "$DB"
TX_OUT=$({
cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'orig');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET v='feat_val' WHERE id=1;
SELECT dolt_commit('-A','-m','feat modifies row 1');
SELECT dolt_checkout('main');
UPDATE t SET v='main_val' WHERE id=1;
SELECT dolt_commit('-A','-m','main modifies row 1');
SELECT dolt_cherry_pick('feat');
SELECT 'TX|' || (SELECT count(*) FROM dolt_conflicts) || '|' ||
       (SELECT v FROM t WHERE id=1);
SQL
} | $DOLTLITE "$DB" 2>&1 | grep '^TX|')
if [ "$TX_OUT" = "TX|0|main_val" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: cp_conflict_same_session_summary_cleared\n  expected: TX|0|main_val\n  got:      $TX_OUT"
fi

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_noconflict.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(3,'c');
SELECT dolt_commit('-A','-m','feat adds row 3');
SELECT dolt_checkout('main');
UPDATE t SET v='A' WHERE id=1;
SELECT dolt_commit('-A','-m','main updates row 1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_noc_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "cp_noc_count" "SELECT count(*) FROM t;" "3" "$DB"
run_test "cp_noc_row1" "SELECT v FROM t WHERE id=1;" "A" "$DB"
run_test "cp_noc_row3" "SELECT v FROM t WHERE id=3;" "c" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_errors.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "cp_err_noarg" "SELECT dolt_cherry_pick();" "usage" "$DB"

run_test_error_match "cp_err_badhash" "SELECT dolt_cherry_pick('not_a_hash');" "invalid" "$DB"

run_test_error_match "cp_err_initial" \
  "SELECT dolt_cherry_pick((SELECT commit_hash FROM dolt_log WHERE message LIKE 'Initialize data repository%'));" \
  "initial commit" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','b');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,2);
SELECT dolt_commit('-A','-m','f');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,3);
SELECT dolt_commit('-A','-m','m');
SELECT dolt_merge('feat','--no-ff','-m','mf');
SELECT dolt_branch('other');
SELECT dolt_checkout('other');
SELECT dolt_reset('--hard','HEAD~1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "cp_err_merge_commit" \
  "SELECT dolt_checkout('other');
SELECT dolt_cherry_pick('main');" \
  "cherry-picking a merge commit is not supported" "$DB"

run_test_error_lastline "cp_err_merge_commit_rows_unchanged" \
  "SELECT dolt_checkout('other');
SELECT dolt_cherry_pick('main');
SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY id);" \
  "1,3" "$DB" 'cherry\-picking\ a\ merge\ commit\ is\ not\ supported'

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','b');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,2);
SELECT dolt_commit('-A','-m','f');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,3);
SELECT dolt_commit('-A','-m','m');
SELECT dolt_merge('feat','--no-ff','-m','mf');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "rv_merge_commit_hash" \
  "SELECT dolt_revert('HEAD');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "rv_merge_commit_first_parent_rows" \
  "SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY id);" \
  "1,3" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_empty.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,2);
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "cp_err_already_applied" \
  "SELECT dolt_cherry_pick(dolt_hashof('HEAD~1'));" \
  "no changes were made, nothing to commit" "$DB"

run_test "cp_err_already_applied_log_unchanged" \
  "SELECT count(*) FROM dolt_log;" \
  "3" "$DB"

run_test "cp_err_already_applied_rows_unchanged" \
  "SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY id);" \
  "1,2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_persist.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat_data');
SELECT dolt_commit('-A','-m','feat add');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cp_persist_count" "SELECT count(*) FROM t;" "2" "$DB"
run_test "cp_persist_val" "SELECT v FROM t WHERE id=2;" "feat_data" "$DB"
run_test_match "cp_persist_log" "SELECT message FROM dolt_log LIMIT 1;" "^feat add$" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_basic.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'added');
SELECT dolt_commit('-A','-m','add row 2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rv_before_count" "SELECT count(*) FROM t;" "2" "$DB"

run_test_match "rv_basic_hash" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "^[0-9a-f]{40}$" "$DB"

run_test "rv_basic_count" "SELECT count(*) FROM t;" "1" "$DB"
run_test "rv_basic_val" "SELECT v FROM t WHERE id=1;" "init" "$DB"
run_test "rv_basic_no2" "SELECT count(*) FROM t WHERE id=2;" "0" "$DB"
run_test_match "rv_basic_msg" "SELECT message FROM dolt_log LIMIT 1;" "^Revert \"add row 2\"$" "$DB"
run_test "rv_basic_log" "SELECT count(*) FROM dolt_log;" "4" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_update.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'original');
INSERT INTO t VALUES(2,'keep');
SELECT dolt_commit('-A','-m','c1');
UPDATE t SET v='changed' WHERE id=1;
SELECT dolt_commit('-A','-m','update row 1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rv_upd_before" "SELECT v FROM t WHERE id=1;" "changed" "$DB"

run_test_match "rv_upd_hash" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "^[0-9a-f]{40}$" "$DB"

run_test "rv_upd_reverted" "SELECT v FROM t WHERE id=1;" "original" "$DB"
run_test "rv_upd_other" "SELECT v FROM t WHERE id=2;" "keep" "$DB"
run_test "rv_upd_count" "SELECT count(*) FROM t;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_middle.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'second');
SELECT dolt_commit('-A','-m','c2');
INSERT INTO t VALUES(3,'third');
SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "rv_mid_hash" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "^[0-9a-f]{40}$" "$DB"

run_test "rv_mid_no2" "SELECT count(*) FROM t WHERE id=2;" "0" "$DB"
run_test "rv_mid_has3" "SELECT v FROM t WHERE id=3;" "third" "$DB"
run_test "rv_mid_count" "SELECT count(*) FROM t;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_conflict.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'orig');
SELECT dolt_commit('-A','-m','c1');
UPDATE t SET v='v2' WHERE id=1;
SELECT dolt_commit('-A','-m','update to v2');
UPDATE t SET v='v3' WHERE id=1;
SELECT dolt_commit('-A','-m','update to v3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "rv_conf_msg" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "conflict|rolled back" "$DB"
run_test "rv_conf_count" "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
run_test "rv_conf_ours" "SELECT v FROM t WHERE id=1;" "v3" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_errors.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "rv_err_noarg" "SELECT dolt_revert();" "nothing specified to revert" "$DB"
run_test "rv_err_noarg_row_kept" "SELECT id FROM t;" "1" "$DB"
run_test "rv_err_noarg_head_kept" "SELECT message FROM dolt_log LIMIT 1;" "c1" "$DB"
run_test_error_match "rv_err_badhash" "SELECT dolt_revert('bad');" "invalid" "$DB"
run_test_error_match "rv_err_initial" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log WHERE message LIKE 'Initialize data repository%'));" \
  "initial commit" "$DB"
run_test_error_match "rv_author_bad" \
  "SELECT dolt_revert('HEAD','--author','not-an-author');" \
  "Author not formatted correctly" "$DB"
run_test_error_match "rv_author_empty_email" \
  "SELECT dolt_revert('HEAD','--author','Ann <>');" \
  "empty author email" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_author.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-am','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "rv_author_hash" \
  "SELECT dolt_revert('HEAD','--author','Ann <ann@x.com>');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rv_author_committer" "SELECT committer FROM dolt_log LIMIT 1;" "Ann" "$DB"
run_test "rv_author_email" "SELECT email FROM dolt_log LIMIT 1;" "ann@x.com" "$DB"
run_test "rv_author_message" "SELECT message = 'Revert \"c2\"' || char(10,10) || 'This reverts commit ' || (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1) || '.' FROM dolt_log LIMIT 1;" "1" "$DB"
run_test "rv_author_count" "SELECT count(*) FROM t;" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_author_first.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-am','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "rv_author_first_hash" \
  "SELECT dolt_revert('--author','Ann <ann@x.com>','HEAD');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rv_author_first_committer" "SELECT committer FROM dolt_log LIMIT 1;" "Ann" "$DB"
run_test "rv_author_first_count" "SELECT count(*) FROM t;" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_persist.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'to_revert');
SELECT dolt_commit('-A','-m','add row 2');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rv_persist_count" "SELECT count(*) FROM t;" "1" "$DB"
run_test_match "rv_persist_log" "SELECT message FROM dolt_log LIMIT 1;" "Revert" "$DB"
run_test "rv_persist_log_count" "SELECT count(*) FROM dolt_log;" "4" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_rv_combo.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat_val');
SELECT dolt_commit('-A','-m','feat add');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "combo_after_cp" "SELECT count(*) FROM t;" "2" "$DB"

run_test_match "combo_revert" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "^[0-9a-f]{40}$" "$DB"
run_test "combo_after_rv" "SELECT count(*) FROM t;" "1" "$DB"
run_test "combo_log" "SELECT count(*) FROM dolt_log;" "4" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_multi.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(10,'cp1');
SELECT dolt_commit('-A','-m','feat1');
INSERT INTO t VALUES(11,'cp2');
SELECT dolt_commit('-A','-m','feat2');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
HASH1=$(echo "SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1;" | $DOLTLITE "$DB/feat" 2>&1)
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_cherry_pick('$HASH1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cp_multi_first" "SELECT count(*) FROM t;" "2" "$DB"
run_test "cp_multi_has10" "SELECT v FROM t WHERE id=10;" "cp1" "$DB"

echo "SELECT dolt_checkout('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
HASH2=$(echo "SELECT commit_hash FROM dolt_log LIMIT 1;" | $DOLTLITE "$DB/feat" 2>&1)
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_cherry_pick('$HASH2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cp_multi_both" "SELECT count(*) FROM t;" "3" "$DB"
run_test "cp_multi_has11" "SELECT v FROM t WHERE id=11;" "cp2" "$DB"
run_test "cp_multi_log" "SELECT count(*) FROM dolt_log;" "4" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_double.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'added');
SELECT dolt_commit('-A','-m','add row 2');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "rv_double_after1" "SELECT count(*) FROM t;" "1" "$DB"

run_test_match "rv_double_revert2" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rv_double_after2" "SELECT count(*) FROM t;" "2" "$DB"
run_test "rv_double_val" "SELECT v FROM t WHERE id=2;" "added" "$DB"
run_test "rv_double_log" "SELECT count(*) FROM dolt_log;" "5" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_diverged.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(10,'feat_row');
SELECT dolt_commit('-A','-m','feat commit');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(20,'main_row');
SELECT dolt_commit('-A','-m','main commit');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
HASH=$(echo "SELECT commit_hash FROM dolt_log LIMIT 1;" | $DOLTLITE "$DB/feat" 2>&1)
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_div_hash" "SELECT dolt_cherry_pick('$HASH');" "^[0-9a-f]{40}$" "$DB"
run_test "cp_div_count" "SELECT count(*) FROM t;" "3" "$DB"
run_test "cp_div_has10" "SELECT v FROM t WHERE id=10;" "feat_row" "$DB"
run_test "cp_div_has20" "SELECT v FROM t WHERE id=20;" "main_row" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_multirow.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'a');
INSERT INTO t VALUES(3,'b');
INSERT INTO t VALUES(4,'c');
SELECT dolt_commit('-A','-m','add 3 rows');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rv_multi_before" "SELECT count(*) FROM t;" "4" "$DB"

run_test_match "rv_multi_hash" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "^[0-9a-f]{40}$" "$DB"

run_test "rv_multi_after" "SELECT count(*) FROM t;" "1" "$DB"
run_test "rv_multi_only_init" "SELECT v FROM t WHERE id=1;" "init" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_newtable.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE TABLE t2(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t2 VALUES(1,'new_table');
SELECT dolt_commit('-A','-m','feat: add t2');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_newtbl_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "cp_newtbl_t" "SELECT count(*) FROM t;" "1" "$DB"
run_test "cp_newtbl_t2" "SELECT count(*) FROM t2;" "1" "$DB"
run_test "cp_newtbl_val" "SELECT w FROM t2 WHERE id=1;" "new_table" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_violation.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, v TEXT);
INSERT INTO t VALUES(1,1,'base1'),(2,2,'base2');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET u=9, v='feat2' WHERE id=2;
SELECT dolt_commit('-A','-m','feat_unique');
SELECT dolt_checkout('main');
UPDATE t SET u=9, v='main1' WHERE id=1;
SELECT dolt_commit('-A','-m','main_unique');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "cp_violation_err" \
  "SELECT dolt_cherry_pick('feat');" \
  "constraint violations|rolled back" "$DB"
run_test "cp_violation_none" "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB"
run_test "cp_violation_state" \
  "SELECT group_concat(id || ':' || u || ':' || v, ',') FROM (SELECT id,u,v FROM t ORDER BY id);" \
  "1:9:main1,2:2:base2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_fk_tables.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE);
CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, FOREIGN KEY(u) REFERENCES p(u));
INSERT INTO p VALUES(1,100);
INSERT INTO c VALUES(1,100);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','feat_add_fk_tables');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK(v > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main_check');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_fk_tables_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_fk_tables_parent" "SELECT count(*) FROM p;" "1" "$DB"
run_test "cp_fk_tables_child" "SELECT count(*) FROM c;" "1" "$DB"
run_test "cp_fk_tables_fk" "SELECT count(*) FROM pragma_foreign_key_list('c');" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_recreate_fk_family.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10);
CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE);
CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, FOREIGN KEY(u) REFERENCES p(u));
INSERT INTO p VALUES(1,100);
INSERT INTO c VALUES(1,100);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE c;
DROP TABLE p;
CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE, label TEXT);
CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, FOREIGN KEY(u) REFERENCES p(u));
INSERT INTO p VALUES(2,200,'x');
INSERT INTO c VALUES(2,200);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','feat_recreate_fk_family');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK(v > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main_check');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_recreate_fk_family_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_recreate_fk_family_parent" "SELECT count(*) FROM p;" "1" "$DB"
run_test "cp_recreate_fk_family_child" "SELECT count(*) FROM c;" "1" "$DB"
run_test "cp_recreate_fk_family_fk" "SELECT count(*) FROM pragma_foreign_key_list('c');" "1" "$DB"
run_test "cp_recreate_fk_family_schema" "SELECT instr(sql,'label TEXT')>0 FROM sqlite_master WHERE type='table' AND name='p';" "1" "$DB"
run_test "cp_recreate_fk_family_parent_unique_index_live" "SELECT count(*) FROM p INDEXED BY sqlite_autoindex_p_1 WHERE u=200;" "1" "$DB"
run_test "cp_recreate_fk_family_fk_check_clean" "SELECT count(*) FROM pragma_foreign_key_check;" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_self_ref_fk.db"; rm -f "$DB"
echo "PRAGMA foreign_keys=ON;
CREATE TABLE t(id INTEGER PRIMARY KEY, parent_id INT, FOREIGN KEY(parent_id) REFERENCES t(id) ON DELETE CASCADE);
INSERT INTO t VALUES(1,NULL),(2,1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(3,2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','feat_add_descendant');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(10,NULL);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main_add_root');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_self_ref_fk_hash" \
  "PRAGMA foreign_keys=ON; SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_self_ref_fk_delete_cascades" \
  "PRAGMA foreign_keys=ON; DELETE FROM t WHERE id=1; SELECT group_concat(id || ':' || ifnull(parent_id,-1), ',') FROM (SELECT id,parent_id FROM t ORDER BY id);" \
  "10:-1" "$DB"
run_test "cp_self_ref_fk_reopen_state" \
  "PRAGMA foreign_keys=ON; SELECT group_concat(id || ':' || ifnull(parent_id,-1), ',') FROM (SELECT id,parent_id FROM t ORDER BY id);" \
  "10:-1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_fk_chain.db"; rm -f "$DB"
echo "PRAGMA foreign_keys=ON;
CREATE TABLE gp(id INTEGER PRIMARY KEY);
CREATE TABLE p(id INTEGER PRIMARY KEY, gp_id INT, FOREIGN KEY(gp_id) REFERENCES gp(id) ON DELETE CASCADE);
CREATE TABLE c(id INTEGER PRIMARY KEY, p_id INT, FOREIGN KEY(p_id) REFERENCES p(id) ON DELETE CASCADE);
INSERT INTO gp VALUES(1);
INSERT INTO p VALUES(1,1);
INSERT INTO c VALUES(1,1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO c VALUES(2,1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','feat_add_child');
SELECT dolt_checkout('main');
INSERT INTO gp VALUES(2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main_add_root');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_fk_chain_hash" \
  "PRAGMA foreign_keys=ON; SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_fk_chain_delete_cascades" \
  "PRAGMA foreign_keys=ON; DELETE FROM gp WHERE id=1; SELECT (SELECT count(*) FROM gp) || '|' || (SELECT count(*) FROM p) || '|' || (SELECT count(*) FROM c);" \
  "1|0|0" "$DB"
run_test "cp_fk_chain_reopen_state" \
  "PRAGMA foreign_keys=ON; SELECT (SELECT count(*) FROM gp) || '|' || (SELECT count(*) FROM p) || '|' || (SELECT count(*) FROM c);" \
  "1|0|0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_violation.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, v TEXT);
INSERT INTO t VALUES(1,1,'base1'),(2,2,'base2');
SELECT dolt_commit('-A','-m','init');
UPDATE t SET u=9, v='c1' WHERE id=1;
SELECT dolt_commit('-A','-m','c1_set_9');
UPDATE t SET u=1, v='c2_take_1' WHERE id=2;
SELECT dolt_commit('-A','-m','c2_take_1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "rv_violation_err" \
  "SELECT dolt_revert('HEAD~1');" \
  "constraint violations|rolled back" "$DB"
run_test "rv_violation_none" "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB"
run_test "rv_violation_state" \
  "SELECT group_concat(id || ':' || u || ':' || v, ',') FROM (SELECT id,u,v FROM t ORDER BY id);" \
  "1:9:c1,2:1:c2_take_1" "$DB"

rm -f "$DB"

# Cherry-pick/rebase must not treat a message starting with "Revert" as dolt_revert.
DB="$DLTEST_TMPDIR/test_cp_revert_msg.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX t_v ON t(v);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP INDEX t_v;
SELECT dolt_commit('-A','-m','Revert leftover');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','main row');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_match "cp_revert_msg_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_revert_msg_drops_index" \
  "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='t_v';" \
  "0" "$DB"
run_test "cp_revert_msg_keeps_rows" \
  "SELECT count(*) FROM t;" "2" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_drop_index.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX t_v ON t(v);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
DROP INDEX t_v;
SELECT dolt_commit('-A','-m','drop idx');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_match "rv_drop_index_hash" \
  "SELECT dolt_revert('HEAD');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rv_drop_index_restored" \
  "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='t_v';" \
  "1" "$DB"
rm -f "$DB"

# Conflicted cherry-pick is not a merge; checkout refuses because conflicts cannot persist.
DB="$DLTEST_TMPDIR/test_cp_conflict_not_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v='F';
SELECT dolt_commit('-A','-m','f');
SELECT dolt_checkout('main');
UPDATE t SET v='M';
SELECT dolt_commit('-A','-m','m');
SELECT dolt_branch('other');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "cp_conflict_not_a_merge" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT is_merging FROM dolt_merge_status;
   SELECT count(*) FROM dolt_conflicts;
   SELECT dolt_checkout('other');
   SELECT dolt_merge('--abort');" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
1
Error near line 5: unresolved conflicts — resolve them or roll back first
Error near line 6: no merge in progress" \
  "$DB"
run_test_error_match "cp_amend_during_conflict_refused" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT dolt_commit('--amend','-m','oops');
   ROLLBACK;" \
  "you are in the middle of a cherry-pick -- cannot amend" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_abort.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v='F';
SELECT dolt_commit('-A','-m','f');
SELECT dolt_checkout('main');
UPDATE t SET v='M';
SELECT dolt_commit('-A','-m','m');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "cp_abort_conflict" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT dolt_cherry_pick('--abort');
   SELECT count(*) FROM dolt_conflicts;
   SELECT count(*) FROM dolt_status;
   SELECT v FROM t;
   COMMIT;" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
0
M" \
  "$DB"
run_test_error_match "cp_abort_without_active" \
  "SELECT dolt_cherry_pick('--abort');" \
  "no cherry-pick in progress" "$DB"
run_test_error_match "cp_abort_extra_args" \
  "SELECT dolt_cherry_pick('--abort', 'extra');" \
  "--abort does not take other arguments" "$DB"
run_test "cp_abort_extra_preserves_conflict" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT dolt_cherry_pick('--abort', 'HEAD');
   SELECT count(*) FROM dolt_conflicts;
   SELECT v FROM t;
   SELECT dolt_cherry_pick('--abort');
   SELECT count(*) FROM dolt_conflicts;
   COMMIT;" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
Error near line 3: --abort does not take other arguments
1
M
0
0" \
  "$DB"
run_test "cp_abort_after_resolve" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT dolt_conflicts_resolve('--ours','t');
   SELECT dolt_cherry_pick('--abort');
   SELECT count(*) FROM dolt_conflicts;
   SELECT v FROM t;
   COMMIT;" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
0
M" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_abort_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v='F';
SELECT dolt_commit('-A','-m','f');
SELECT dolt_checkout('main');
UPDATE t SET v='M';
SELECT dolt_commit('-A','-m','m');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "cp_abort_preserves_merge" \
  "BEGIN;
   SELECT dolt_merge('feat');
   SELECT dolt_cherry_pick('--abort');
   SELECT count(*) FROM dolt_conflicts;
   SELECT is_merging FROM dolt_merge_status;
   SELECT v FROM t;
   SELECT dolt_merge('--abort');
   SELECT count(*) FROM dolt_conflicts;
   SELECT is_merging FROM dolt_merge_status;
   SELECT v FROM t;
   COMMIT;" \
  "Error near line 2: Merge has 1 conflict(s). Resolve and then commit with dolt_commit.
Error near line 3: no cherry-pick in progress
1
1
M
0
0
0
M" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_theirs_ours_added_col.db"; rm -f "$DB"
echo "CREATE TABLE t(id INT PRIMARY KEY, a INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET a=20;
SELECT dolt_commit('-A','-m','f');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN d INT DEFAULT 5;
UPDATE t SET a=10, d=50;
SELECT dolt_commit('-A','-m','m');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "cp_theirs_refused_when_ours_added_column" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT dolt_conflicts_resolve('--theirs','t');
   SELECT count(*) FROM dolt_conflicts;
   SELECT a, d FROM t;
   ROLLBACK;" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
Error near line 3: the conflict schema's columns are not equal to the current schema's columns, please resolve manually
1
10|50" \
  "$DB"
rm -f "$DB"

# --ours can leave the tree identical to HEAD; still create a single-parent commit.
DB="$DLTEST_TMPDIR/test_cp_conflict_ours_commit.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v='F';
SELECT dolt_commit('-A','-m','f');
SELECT dolt_checkout('main');
UPDATE t SET v='M';
SELECT dolt_commit('-A','-m','m');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "cp_conflict_ours_commits_single_parent" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT dolt_conflicts_resolve('--ours', 't');
   SELECT length(dolt_commit('-A','-m','picked'))>=40;
   SELECT count(*) FROM dolt_commit_ancestors WHERE commit_hash = dolt_hashof('HEAD');
   SELECT is_merging FROM dolt_merge_status;
   SELECT message FROM dolt_log LIMIT 1;" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
1
1
0
picked" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_conflict_not_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
UPDATE t SET v='b';
SELECT dolt_commit('-A','-m','b');
UPDATE t SET v='c';
SELECT dolt_commit('-A','-m','c');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "rv_conflict_not_a_merge" \
  "BEGIN;
   SELECT dolt_revert('HEAD~1');
   SELECT is_merging FROM dolt_merge_status;
   SELECT count(*) FROM dolt_conflicts;
   SELECT dolt_merge('--abort');" \
  "Error near line 2: Revert has 1 conflict(s). Resolve and then commit with dolt_commit.
0
1
Error near line 5: no merge in progress" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_drop_edited_column.db"; rm -f "$DB"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT);
INSERT INTO t VALUES(1,'a1'),(2,'a2');
SELECT dolt_commit('-Am','base');
ALTER TABLE t ADD COLUMN d TEXT;
SELECT dolt_commit('-Am','add d');
UPDATE t SET d='x' WHERE k=1;
SELECT dolt_commit('-Am','set d');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_error_match "rv_drop_edited_column_refuses" \
  "SELECT dolt_revert('HEAD~1');" \
  "column 'd' of table 't' would be dropped, discarding a changed value" "$DB"
run_test "rv_drop_edited_column_schema_kept" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='d';" "1" "$DB"
run_test "rv_drop_edited_column_value_kept" \
  "SELECT d FROM t WHERE k=1;" "x" "$DB"
run_test "rv_drop_edited_column_no_commit" \
  "SELECT message FROM dolt_log LIMIT 1;" "set d" "$DB"
run_test "rv_drop_edited_column_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_drop_vs_edit_with_drop.db"; rm -f "$DB"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT, b VARCHAR(20), c INT);
INSERT INTO t VALUES(1,1,'x',10),(2,2,'y',20);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','drop a');
SELECT dolt_checkout('f');
UPDATE t SET a=99 WHERE pk=1;
ALTER TABLE t DROP COLUMN c;
SELECT dolt_commit('-Am','edit a, drop c');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_error_match "cp_drop_vs_edit_with_drop_refuses" \
  "SELECT dolt_cherry_pick('f');" \
  "column 'a' of table 't' would be dropped, discarding a changed value" "$DB"
run_test "cp_drop_vs_edit_with_drop_no_commit" \
  "SELECT message FROM dolt_log LIMIT 1;" "drop a" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_drop_vs_edit_with_drop.db"; rm -f "$DB"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT, b TEXT, c INT);
INSERT INTO t VALUES(1,1,'x',10),(2,2,'y',20);
SELECT dolt_commit('-Am','base');
UPDATE t SET a=99 WHERE pk=1;
ALTER TABLE t DROP COLUMN c;
SELECT dolt_commit('-Am','edit a, drop c');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','drop a');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_error_match "rv_drop_vs_edit_with_drop_refuses" \
  "SELECT dolt_revert('HEAD~1');" \
  "column 'a' of table 't' would be dropped, discarding a changed value" "$DB"
run_test "rv_drop_vs_edit_with_drop_no_commit" \
  "SELECT message FROM dolt_log LIMIT 1;" "drop a" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_drop_edited_column.db"; rm -f "$DB"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, d TEXT);
INSERT INTO t VALUES(1,'a1',NULL),(2,'a2',NULL);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','dropper');
ALTER TABLE t DROP COLUMN d;
SELECT dolt_commit('-Am','drop d');
SELECT dolt_checkout('main');
UPDATE t SET d='x' WHERE k=1;
SELECT dolt_commit('-Am','set d');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_error_match "cp_drop_edited_column_refuses" \
  "SELECT dolt_cherry_pick('dropper');" \
  "column 'd' of table 't' would be dropped, discarding a changed value" "$DB"
run_test "cp_drop_edited_column_schema_kept" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='d';" "1" "$DB"
run_test "cp_drop_edited_column_value_kept" \
  "SELECT d FROM t WHERE k=1;" "x" "$DB"
run_test "cp_drop_edited_column_no_commit" \
  "SELECT message FROM dolt_log LIMIT 1;" "set d" "$DB"
run_test "cp_drop_edited_column_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_drop_unedited_column.db"; rm -f "$DB"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT);
INSERT INTO t VALUES(1,'a1');
SELECT dolt_commit('-Am','base');
ALTER TABLE t ADD COLUMN d TEXT;
SELECT dolt_commit('-Am','add d');
UPDATE t SET a='a1x' WHERE k=1;
SELECT dolt_commit('-Am','edit a');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_match "rv_drop_unedited_column_hash" \
  "SELECT dolt_revert('HEAD~1');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rv_drop_unedited_column_result" \
  "SELECT (SELECT count(*) FROM pragma_table_info('t') WHERE name='d') || '|' || a FROM t WHERE k=1;" \
  "0|a1x" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_drop_null_column.db"; rm -f "$DB"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT);
INSERT INTO t VALUES(1,'a1');
SELECT dolt_commit('-Am','base');
ALTER TABLE t ADD COLUMN d TEXT DEFAULT 'z';
SELECT dolt_commit('-Am','add d');
UPDATE t SET d=NULL WHERE k=1;
SELECT dolt_commit('-Am','clear d');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_match "rv_drop_null_column_hash" \
  "SELECT dolt_revert('HEAD~1');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rv_drop_null_column_result" \
  "SELECT (SELECT count(*) FROM pragma_table_info('t') WHERE name='d') || '|' || a FROM t WHERE k=1;" \
  "0|a1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_edit_of_already_dropped_column.db"; rm -f "$DB"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, d TEXT);
INSERT INTO t VALUES(1,'a1','before');
SELECT dolt_commit('-Am','base');
UPDATE t SET d='after' WHERE k=1;
SELECT dolt_commit('-Am','edit d');
ALTER TABLE t DROP COLUMN d;
SELECT dolt_commit('-Am','drop d');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_error_match "rv_edit_of_already_dropped_column_refuses" \
  "SELECT dolt_revert('HEAD~1');" \
  "cannot apply: column 'd'.*discarding a changed value" "$DB"
run_test "rv_edit_of_already_dropped_column_schema" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='d';" "0" "$DB"
run_test "rv_edit_of_already_dropped_column_row" \
  "SELECT k || '|' || a FROM t;" "1|a1" "$DB"
run_test "rv_edit_of_already_dropped_column_no_commit" \
  "SELECT message FROM dolt_log LIMIT 1;" "drop d" "$DB"
run_test "rv_edit_of_already_dropped_column_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Clean cherry-pick/revert seals the enclosing BEGIN when it advances the ref.
DB="$DLTEST_TMPDIR/test_cp_txn_seal.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','add feat_row');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_cherry_pick('feat');
ROLLBACK;
SELECT 'TX|' || (SELECT message FROM dolt_log LIMIT 1) || '|' || (SELECT count(*) FROM t) || '|' || (SELECT count(*) FROM dolt_status);" | $DOLTLITE "$DB" 2>&1)
TX_LINE=$(echo "$TX_OUT" | grep '^TX|')
if [ "$TX_LINE" = "TX|add feat_row|2|0" ]; then
  dltest_pass
else
  dltest_fail "cp_in_txn_seals" "  expected: TX|add feat_row|2|0\n  got:      $TX_LINE"
fi
if ! echo "$TX_OUT" | grep -q "cannot rollback - no transaction is active"; then
  dltest_pass
else
  dltest_fail "cp_in_txn_rollback_continues" "  expected the post-cherry-pick ROLLBACK to find the transaction the cherry-pick left open, as in Dolt"
fi
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_txn_seal.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'added');
SELECT dolt_commit('-A','-m','add row 2');" | $DOLTLITE "$DB" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));
ROLLBACK;
SELECT 'TX|' || (SELECT substr(message, 1, instr(message || char(10), char(10)) - 1) FROM dolt_log LIMIT 1) || '|' || (SELECT count(*) FROM t) || '|' || (SELECT count(*) FROM dolt_status);" | $DOLTLITE "$DB" 2>&1)
TX_LINE=$(echo "$TX_OUT" | grep '^TX|')
if [ "$TX_LINE" = "TX|Revert \"add row 2\"|1|0" ]; then
  dltest_pass
else
  dltest_fail "rv_in_txn_seals" "  expected: TX|Revert \"add row 2\"|1|0\n  got:      $TX_LINE"
fi
if ! echo "$TX_OUT" | grep -q "cannot rollback - no transaction is active"; then
  dltest_pass
else
  dltest_fail "rv_in_txn_rollback_continues" "  expected the post-revert ROLLBACK to find the transaction the revert left open, as in Dolt"
fi
rm -f "$DB"

# A branch with no tables has no sqlite_master entry; the three-way apply
# must adopt the source's, not fail as corrupt.
DB="$DLTEST_TMPDIR/test_cp_empty_base.db"
for op in "SELECT dolt_cherry_pick('b1')" "SELECT dolt_merge('--no-ff','b1')" \
          "SELECT dolt_commit('--allow-empty','-m','x'); SELECT dolt_merge('b1')"; do
  rm -f "$DB"
  $DOLTLITE "$DB" "SELECT dolt_branch('b1'); SELECT dolt_checkout('b1');
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-Am','add t'); SELECT dolt_checkout('main');" > /dev/null 2>&1
  if $DOLTLITE "$DB" "$op;" > /dev/null 2>&1; then
    dltest_pass
  else
    dltest_fail "empty_base_applies: $op" "  $($DOLTLITE "$DB" "$op;" 2>&1)"
  fi
  run_test "empty_base_result: $op" \
    "SELECT (SELECT count(*) FROM t) || '|' || (SELECT * FROM pragma_integrity_check) || '|' || (SELECT count(*) FROM dolt_status);" \
    "1|ok|0" "$DB"
done
rm -f "$DB"

# A conflicted table is staged at its base, and its index entries must be too.
DB="$DLTEST_TMPDIR/test_cp_conflict_index.db"; rm -f "$DB"
$DOLTLITE "$DB" "CREATE TABLE w(id INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX j ON w(v); INSERT INTO w VALUES(1,'a');
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('b1');
UPDATE w SET v='m'; SELECT dolt_commit('-Am','m');" > /dev/null 2>&1
$DOLTLITE "$DB" "SELECT dolt_checkout('b1'); UPDATE w SET v='b';
INSERT INTO w VALUES(2,'z'); DROP INDEX j; CREATE INDEX k ON w(v);
SELECT dolt_commit('-Am','reindex');" > /dev/null 2>&1
echo "BEGIN;
SELECT dolt_cherry_pick('b1');
SELECT dolt_conflicts_resolve('--ours','w');
SELECT dolt_commit('-m','staged only');
SELECT dolt_branch('chk','HEAD');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "cp_conflict_index_staged_at_base" \
  "PRAGMA integrity_check; SELECT group_concat(name) FROM (SELECT name FROM sqlite_master ORDER BY name); SELECT group_concat(id||v) FROM w;" \
  "ok
j,w
1m" "$DB/chk"
run_test "cp_conflict_index_working_kept" \
  "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master ORDER BY name); SELECT group_concat(id||v) FROM (SELECT * FROM w ORDER BY id); PRAGMA integrity_check;" \
  "k,w
1m,2z
ok" "$DB"
rm -f "$DB"

for op in pick revert rebase interactive; do
  DB="$DLTEST_TMPDIR/test_cp_fts_${op}.db"; rm -f "$DB"
  case "$op" in
    pick) APPLY="SELECT dolt_cherry_pick('side');"; ROWS=1,2,3 ;;
    revert) APPLY="SELECT dolt_cherry_pick('side'); SELECT dolt_revert('HEAD');"; ROWS=1,3 ;;
    rebase) APPLY="SELECT dolt_rebase('side');"; ROWS=1,2,3 ;;
    interactive)
      APPLY="SELECT dolt_rebase('-i','side');
UPDATE dolt_rebase SET action='pick'; SELECT dolt_rebase('--continue');"
      ROWS=1,2,3 ;;
  esac
  if "$DOLTLITE" "$DB" "CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid,body) VALUES(1,'base doc');
SELECT dolt_commit('-Am','base'); SELECT dolt_checkout('-b','side');
INSERT INTO docs(rowid,body) VALUES(2,'side doc');
SELECT dolt_commit('-Am','side'); SELECT dolt_checkout('main');
INSERT INTO docs(rowid,body) VALUES(3,'main doc');
SELECT dolt_commit('-Am','main'); $APPLY
SELECT dolt_branch('snapshot','HEAD');" >/dev/null 2>&1; then
    dltest_pass
  else
    dltest_fail "${op}_fts_applies" "apply failed"
  fi
  for branch in main snapshot; do
    run_test "${op}_fts_${branch}" \
      "PRAGMA integrity_check;
SELECT group_concat(rowid) FROM (SELECT rowid FROM docs WHERE docs MATCH 'doc' ORDER BY rowid);
SELECT count(*) FROM dolt_status;" \
      "ok
$ROWS
0" "$DB/$branch"
  done
  rm -f "$DB"
done

echo "--- source commit trailers ---"
DB="$DLTEST_TMPDIR/test_src_trailer.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'two');
SELECT dolt_commit('-A','-m','same');
INSERT INTO t VALUES(3,'three');
SELECT dolt_commit('-A','-m','same');
SELECT dolt_tag('two', 'HEAD~1');
SELECT dolt_tag('three', 'HEAD');
SELECT dolt_revert('three');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "trailer_revert" \
  "SELECT message = 'Revert \"same\"' || char(10,10) || 'This reverts commit ' || dolt_hashof('three') || '.' FROM dolt_log LIMIT 1;" \
  "1" "$DB"
echo "SELECT dolt_revert('two');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "trailer_revert_identical_messages" \
  "SELECT (SELECT substr(message, -41, 40) FROM dolt_log LIMIT 1) = dolt_hashof('two')
      AND (SELECT substr(message, -41, 40) FROM dolt_log LIMIT 1 OFFSET 1) = dolt_hashof('three');" \
  "1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_src_trailer_series.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','a');
SELECT dolt_tag('a', 'HEAD');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','b');
SELECT dolt_tag('b', 'HEAD');
SELECT dolt_revert('b', 'a');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "trailer_revert_series" \
  "SELECT group_concat(message = 'Revert \"' || m || '\"' || char(10,10) || 'This reverts commit ' || dolt_hashof(m) || '.', ',') FROM (SELECT message, CASE WHEN message LIKE 'Revert \"a\"%' THEN 'a' ELSE 'b' END AS m FROM dolt_log LIMIT 2);" \
  "1,1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_src_trailer_cp.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,'two');
SELECT dolt_commit('-A','-m','add two');
INSERT INTO t VALUES(3,'three');
SELECT dolt_commit('-A','-m','add three');
SELECT dolt_checkout('main');
SELECT dolt_cherry_pick('-x', 'feat~1');
SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "trailer_cp_x" \
  "SELECT message = 'add two' || char(10,10) || '(cherry picked from commit ' || dolt_hashof('feat~1') || ')' FROM dolt_log LIMIT 1 OFFSET 1;" \
  "1" "$DB"
run_test "trailer_cp_default_unchanged" "SELECT message FROM dolt_log LIMIT 1;" "add three" "$DB"
run_test_error_match "trailer_cp_x_with_abort" "SELECT dolt_cherry_pick('-x', '--abort');" \
  "does not take other arguments" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_src_trailer_cp_conflict.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v='feat' WHERE id=1;
SELECT dolt_commit('-A','-m','feat edit');
SELECT dolt_checkout('main');
UPDATE t SET v='main' WHERE id=1;
SELECT dolt_commit('-A','-m','main edit');
BEGIN;
SELECT dolt_cherry_pick('-x', 'feat');
SELECT dolt_conflicts_resolve('--theirs', 't');
SELECT dolt_add('t');
SELECT dolt_cherry_pick('--continue');
COMMIT;" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "trailer_cp_x_continue" \
  "SELECT (SELECT v FROM t WHERE id=1), message = 'feat edit' || char(10,10) || '(cherry picked from commit ' || dolt_hashof('feat') || ')' FROM dolt_log LIMIT 1;" \
  "feat|1" "$DB"
rm -f "$DB"

echo "--- autocommit constraint-violation rollback clears replay state ---"
DB="$DLTEST_TMPDIR/test_cp_cv_autocommit.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE);
INSERT INTO t VALUES (1,1), (2,2);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'target');
UPDATE t SET k = 9 WHERE id = 2;
SELECT dolt_commit('-am', 'target');
SELECT dolt_checkout('main');
UPDATE t SET k = 9 WHERE id = 1;
SELECT dolt_commit('-am', 'main');" | $DOLTLITE "$DB" > /dev/null 2>&1

SAME_SESSION_OUT=$({
cat <<'SQL'
SELECT dolt_cherry_pick('target');
SELECT 'AFTER1';
SELECT dolt_cherry_pick('target');
SELECT 'AFTER2';
SELECT dolt_cherry_pick('--continue');
SQL
} | $DOLTLITE "$DB" 2>&1)
if echo "$SAME_SESSION_OUT" | grep -q "a replay is already in progress"; then
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: cp_cv_autocommit_same_session_no_leaked_replay\n  unexpected replay-in-progress error:\n$SAME_SESSION_OUT"
elif echo "$SAME_SESSION_OUT" | grep -q "no cherry-pick in progress"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: cp_cv_autocommit_same_session_no_leaked_replay\n  expected 'no cherry-pick in progress', got:\n$SAME_SESSION_OUT"
fi

run_test_error_match "cp_cv_autocommit_reopen_retry" \
  "SELECT dolt_cherry_pick('target');" \
  "constraint violations, transaction rolled back" "$DB"
run_test_error_match "cp_cv_autocommit_reopen_no_continue" \
  "SELECT dolt_cherry_pick('--continue');" \
  "no cherry-pick in progress" "$DB"
run_test "cp_cv_autocommit_data_intact" \
  "SELECT id || ':' || k FROM t ORDER BY id;" \
  "1:9
2:2" "$DB"
run_test "cp_cv_autocommit_log_unchanged" \
  "SELECT count(*) FROM dolt_log;" \
  "3" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_revert_cv_autocommit.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER UNIQUE);
INSERT INTO t VALUES (1,1), (2,2);
SELECT dolt_commit('-Am', 'base');
UPDATE t SET k = 3 WHERE id = 2;
SELECT dolt_commit('-am', 'move_2');
SELECT dolt_tag('move_2', 'HEAD');
UPDATE t SET k = 2 WHERE id = 1;
SELECT dolt_commit('-am', 'take_2');" | $DOLTLITE "$DB" > /dev/null 2>&1

REV_SAME_SESSION_OUT=$({
cat <<'SQL'
SELECT dolt_revert('move_2');
SELECT 'AFTER1';
SELECT dolt_revert('move_2');
SELECT 'AFTER2';
SELECT dolt_revert('--continue');
SQL
} | $DOLTLITE "$DB" 2>&1)
if echo "$REV_SAME_SESSION_OUT" | grep -q "a replay is already in progress"; then
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: revert_cv_autocommit_same_session_no_leaked_replay\n  unexpected replay-in-progress error:\n$REV_SAME_SESSION_OUT"
elif echo "$REV_SAME_SESSION_OUT" | grep -q "no revert in progress"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: revert_cv_autocommit_same_session_no_leaked_replay\n  expected 'no revert in progress', got:\n$REV_SAME_SESSION_OUT"
fi

run_test_error_match "revert_cv_autocommit_reopen_retry" \
  "SELECT dolt_revert('move_2');" \
  "constraint violations, transaction rolled back" "$DB"
run_test_error_match "revert_cv_autocommit_reopen_no_continue" \
  "SELECT dolt_revert('--continue');" \
  "no revert in progress" "$DB"
run_test "revert_cv_autocommit_data_intact" \
  "SELECT id || ':' || k FROM t ORDER BY id;" \
  "1:2
2:3" "$DB"
run_test "revert_cv_autocommit_log_unchanged" \
  "SELECT count(*) FROM dolt_log;" \
  "4" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_replay_checkout_guard.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_commit('-Am', 'base');
UPDATE t SET v = 'one' WHERE id = 1;
SELECT dolt_commit('-am', 'c1');
SELECT dolt_tag('c1');
INSERT INTO t VALUES (2, 'two');
SELECT dolt_commit('-am', 'c2');
SELECT dolt_tag('c2');
INSERT INTO t VALUES (3, 'three');
SELECT dolt_commit('-am', 'c3');
SELECT dolt_tag('c3');
UPDATE t SET v = 'latest' WHERE id = 1;
SELECT dolt_commit('-am', 'latest');
SELECT dolt_branch('other');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "revert_series_resolved_blocks_checkout_and_continues" \
  "BEGIN;
   SELECT dolt_revert('c3', 'c1', 'c2');
   SELECT dolt_conflicts_resolve('--theirs', 't');
   SELECT dolt_add('t');
   SELECT dolt_checkout('other');
   SELECT active_branch();
   SELECT length(dolt_revert('--continue'));
   COMMIT;
   SELECT id || ':' || v FROM t ORDER BY id;
   SELECT count(*) FROM dolt_log WHERE message LIKE 'Revert%';" \
  "Error near line 2: Revert has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
Error near line 5: revert in progress — commit, continue, or abort first
main
40
1:base
3" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_replay_checkout_guard_abort.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_commit('-Am', 'base');
UPDATE t SET v = 'one' WHERE id = 1;
SELECT dolt_commit('-am', 'c1');
SELECT dolt_tag('c1');
INSERT INTO t VALUES (2, 'two');
SELECT dolt_commit('-am', 'c2');
SELECT dolt_tag('c2');
INSERT INTO t VALUES (3, 'three');
SELECT dolt_commit('-am', 'c3');
SELECT dolt_tag('c3');
UPDATE t SET v = 'latest' WHERE id = 1;
SELECT dolt_commit('-am', 'latest');
SELECT dolt_branch('other');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "revert_series_resolved_blocks_checkout_and_aborts" \
  "BEGIN;
   SELECT dolt_revert('c3', 'c1', 'c2');
   SELECT dolt_conflicts_resolve('--theirs', 't');
   SELECT dolt_add('t');
   SELECT dolt_checkout('other');
   SELECT active_branch();
   SELECT dolt_revert('--abort');
   COMMIT;
   SELECT id || ':' || v FROM t ORDER BY id;
   SELECT count(*) FROM dolt_log WHERE message LIKE 'Revert%';" \
  "Error near line 2: Revert has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
Error near line 5: revert in progress — commit, continue, or abort first
main
0
1:latest
2:two
3:three
0" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_resolved_checkout_guard.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
UPDATE t SET v = 'feat' WHERE id = 1;
SELECT dolt_commit('-am', 'feat');
SELECT dolt_checkout('main');
UPDATE t SET v = 'main' WHERE id = 1;
SELECT dolt_commit('-am', 'main');
SELECT dolt_branch('other');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cp_resolved_blocks_checkout_and_continues" \
  "BEGIN;
   SELECT dolt_cherry_pick('feat');
   SELECT dolt_conflicts_resolve('--theirs', 't');
   SELECT dolt_add('t');
   SELECT dolt_checkout('other');
   SELECT active_branch();
   SELECT length(dolt_cherry_pick('--continue'));
   COMMIT;
   SELECT v FROM t WHERE id = 1;
   SELECT count(*) FROM dolt_log;" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
Error near line 5: cherry-pick in progress — commit, continue, or abort first
main
40
feat
4" \
  "$DB"
rm -f "$DB"

echo "--- cherry-pick and revert guards during active merge ---"
DB="$DLTEST_TMPDIR/test_cp_revert_merge_guard.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'pickable');
INSERT INTO t VALUES (3, 'pick');
SELECT dolt_commit('-am', 'pickable');
SELECT dolt_checkout('-b', 'other', 'main');
UPDATE t SET v = 'other' WHERE id = 1;
SELECT dolt_commit('-am', 'other');
SELECT dolt_checkout('main');
UPDATE t SET v = 'main' WHERE id = 1;
SELECT dolt_commit('-am', 'main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cp_revert_blocked_during_active_merge" \
  "BEGIN;
   SELECT dolt_merge('other');
   SELECT is_merging FROM dolt_merge_status;
   SELECT dolt_cherry_pick('pickable');
   SELECT dolt_revert('HEAD');
   SELECT dolt_cherry_pick('--abort');
   SELECT dolt_cherry_pick('--continue');
   SELECT dolt_revert('--abort');
   SELECT dolt_revert('--continue');
   SELECT dolt_conflicts_resolve('--ours', 't');
   SELECT is_merging FROM dolt_merge_status;
   SELECT dolt_cherry_pick('pickable');
   SELECT dolt_revert('HEAD');
   SELECT is_merging FROM dolt_merge_status;
   SELECT length(dolt_commit('-am', 'finish merge'));
   COMMIT;
   SELECT is_merging FROM dolt_merge_status;
   SELECT id || ':' || v FROM t ORDER BY id;" \
  "Error near line 2: Merge has 1 conflict(s). Resolve and then commit with dolt_commit.
1
Error near line 4: cannot cherry-pick with unresolved conflicts
Error near line 5: cannot revert with unresolved conflicts
Error near line 6: no cherry-pick in progress
Error near line 7: no cherry-pick in progress
Error near line 8: no revert in progress
Error near line 9: no revert in progress
0
1
Error near line 12: cannot cherry-pick while a merge is in progress
Error near line 13: cannot revert while a merge is in progress
1
40
0
1:main" \
  "$DB"
rm -f "$DB"

echo "--- cherry-pick and revert guards during active rebase ---"
DB="$DLTEST_TMPDIR/test_cp_revert_rebase_guard.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'pickable');
INSERT INTO t VALUES (3, 'pick');
SELECT dolt_commit('-am', 'pickable');
SELECT dolt_checkout('-b', 'feat', 'main');
UPDATE t SET v = 'feat' WHERE id = 1;
SELECT dolt_commit('-am', 'feat');
SELECT dolt_checkout('main');
UPDATE t SET v = 'main' WHERE id = 1;
SELECT dolt_commit('-am', 'main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cp_revert_blocked_during_interactive_rebase_plan" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i', 'main');
   SELECT active_branch();
   SELECT dolt_cherry_pick('pickable');
   SELECT dolt_revert('HEAD');
   SELECT dolt_cherry_pick('--abort');
   SELECT dolt_cherry_pick('--continue');
   SELECT dolt_revert('--abort');
   SELECT dolt_revert('--continue');
   SELECT active_branch();
   SELECT dolt_rebase('--abort');
   SELECT active_branch();
   SELECT id || ':' || v FROM t ORDER BY id;" \
  "0
interactive rebase started on branch dolt_rebase_feat; adjust the rebase plan in the dolt_rebase table, then continue rebasing by calling dolt_rebase('--continue')
dolt_rebase_feat
Error near line 4: cannot cherry-pick while a rebase is in progress
Error near line 5: cannot revert while a rebase is in progress
Error near line 6: no cherry-pick in progress
Error near line 7: no cherry-pick in progress
Error near line 8: no revert in progress
Error near line 9: no revert in progress
dolt_rebase_feat
Interactive rebase aborted
feat
1:feat" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_revert_rebase_edit_guard.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'pickable');
INSERT INTO t VALUES (3, 'pick');
SELECT dolt_commit('-am', 'pickable');
SELECT dolt_checkout('-b', 'feat', 'main');
INSERT INTO t VALUES (2, 'feat');
SELECT dolt_commit('-am', 'feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (4, 'main');
SELECT dolt_commit('-am', 'main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cp_revert_blocked_during_rebase_edit_pause" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i', 'main');
   UPDATE dolt_rebase SET action = 'edit' WHERE commit_message = 'feat';
   SELECT dolt_rebase('--continue') LIKE '%edit action paused%';
   SELECT dolt_cherry_pick('pickable');
   SELECT dolt_revert('HEAD');
   SELECT dolt_rebase('--continue');
   SELECT active_branch();
   SELECT id || ':' || v FROM t ORDER BY id;" \
  "0
interactive rebase started on branch dolt_rebase_feat; adjust the rebase plan in the dolt_rebase table, then continue rebasing by calling dolt_rebase('--continue')
1
Error near line 5: cannot cherry-pick while a rebase is in progress
Error near line 6: cannot revert while a rebase is in progress
Successfully rebased and updated refs/heads/feat
feat
1:base
2:feat
4:main" \
  "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rv_continue_shadow_status.db"
AUX="$DLTEST_TMPDIR/test_rv_continue_shadow_aux.db"
rm -f "$DB" "$AUX"
python3 -c "import sqlite3
c = sqlite3.connect('$AUX')
c.execute('CREATE TABLE dolt_status(staged INT)')
c.execute('INSERT INTO dolt_status VALUES(0)')
c.commit()
c.close()"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
UPDATE t SET v='b';
SELECT dolt_commit('-A','-m','b');
UPDATE t SET v='c';
SELECT dolt_commit('-A','-m','c');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "revert_continue_ignores_attached_dolt_status" \
  "ATTACH '$AUX' AS aux;
   BEGIN;
   SELECT dolt_revert('HEAD~1');
   SELECT dolt_conflicts_resolve('--ours', 't');
   SELECT dolt_add('t');
   SELECT length(dolt_revert('--continue')) >= 40;
   COMMIT;" \
  "Error near line 3: Revert has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
1" \
  "$DB"

dltest_finish
