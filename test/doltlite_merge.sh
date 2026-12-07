#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Merge Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_merge.db"; rm -f "$DB"
echo "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT); CREATE TABLE orders(id INTEGER PRIMARY KEY, item TEXT); INSERT INTO users VALUES(1,'Alice'); INSERT INTO orders VALUES(1,'hat'); SELECT dolt_commit('-A','-m','initial');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "UPDATE users SET name='ALICE' WHERE id=1; SELECT dolt_commit('-A','-m','main updates');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "INSERT INTO orders VALUES(2,'coat'); SELECT dolt_commit('-A','-m','feature adds');" | $DOLTLITE "$DB/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "merge_hash" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_users" "SELECT name FROM users;" "ALICE" "$DB"
run_test "merge_orders" "SELECT count(*) FROM orders;" "2" "$DB"
run_test "merge_log" "SELECT message FROM dolt_log LIMIT 1;" "Merge branch 'feature' into main" "$DB"
run_test "merge_log_count" "SELECT count(*) FROM dolt_log;" "5" "$DB"

DB2="$DLTEST_TMPDIR/test_merge2.db"; rm -f "$DB2"
echo "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2); SELECT dolt_commit('-A','-m','feature');" | $DOLTLITE "$DB2/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB2" > /dev/null 2>&1
run_test "ff_before" "SELECT count(*) FROM t;" "1" "$DB2"
run_test_match "ff_merge" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB2"
run_test "ff_after" "SELECT count(*) FROM t;" "2" "$DB2"
run_test "ff_no_merge_commit" "SELECT message FROM dolt_log LIMIT 1;" "feature" "$DB2"
run_test "ff_log_count" "SELECT count(*) FROM dolt_log;" "3" "$DB2"

run_test "up_to_date" "SELECT dolt_merge('feature');" "Already up to date" "$DB2"

DB3="$DLTEST_TMPDIR/test_merge3.db"; rm -f "$DB3"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "UPDATE t SET v='main'; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "UPDATE t SET v='feat'; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB3/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB3" > /dev/null 2>&1
run_test_error_match "conflict" "SELECT dolt_merge('feature');" "conflict" "$DB3"
run_test "conflict_ours_preserved" "SELECT v FROM t;" "main" "$DB3"

run_test_error_match "no_branch" "SELECT dolt_merge('nope');" "not found" "$DB3"

DB4="$DLTEST_TMPDIR/test_merge4.db"; rm -f "$DB4"
echo "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "CREATE TABLE new_t(y); INSERT INTO new_t VALUES(42); SELECT dolt_commit('-A','-m','add table');" | $DOLTLITE "$DB4/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB4" > /dev/null 2>&1
run_test_match "new_table_merge" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB4"
run_test "new_table_visible" "SELECT y FROM new_t;" "42" "$DB4"
run_test "original_intact" "SELECT x FROM t;" "1" "$DB4"

DB5="$DLTEST_TMPDIR/test_merge5.db"; rm -f "$DB5"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "DELETE FROM t WHERE id=2; SELECT dolt_commit('-A','-m','del');" | $DOLTLITE "$DB5/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB5" > /dev/null 2>&1
run_test "pre_merge_rows" "SELECT count(*) FROM t;" "2" "$DB5"
run_test_match "merge_del" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB5"
run_test "post_merge_rows" "SELECT count(*) FROM t;" "1" "$DB5"

run_test "diff_3way_users" \
  "SELECT rows_modified FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 3), (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 0), 'users');" \
  "1" "$DB"
run_test "diff_3way_orders" \
  "SELECT rows_added FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 3), (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 0), 'orders');" \
  "1" "$DB"

run_test "diff_ff_added" \
  "SELECT rows_added FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 0), 't');" \
  "1" "$DB2"

run_test "diff_conflict_shows_change" \
  "SELECT rows_modified FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 0), 't');" \
  "1" "$DB3"

DB6="$DLTEST_TMPDIR/test_merge6.db"; rm -f "$DB6"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "UPDATE t SET v='MAIN' WHERE id=1; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "UPDATE t SET v='FEAT' WHERE id=3; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB6/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB6" > /dev/null 2>&1
run_test_match "row_merge_succeeds" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB6"
run_test "row_merge_row1" "SELECT v FROM t WHERE id=1;" "MAIN" "$DB6"
run_test "row_merge_row2" "SELECT v FROM t WHERE id=2;" "b" "$DB6"
run_test "row_merge_row3" "SELECT v FROM t WHERE id=3;" "FEAT" "$DB6"

DB7="$DLTEST_TMPDIR/test_merge7.db"; rm -f "$DB7"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'orig'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "UPDATE t SET v='main-val' WHERE id=1; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "UPDATE t SET v='feat-val' WHERE id=1; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB7/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB7" > /dev/null 2>&1
run_test_error_match "row_conflict_detected" "SELECT dolt_merge('feature');" "conflict" "$DB7"
run_test "row_conflict_ours_kept" "SELECT v FROM t WHERE id=1;" "main-val" "$DB7"

DB8="$DLTEST_TMPDIR/test_merge8.db"; rm -f "$DB8"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "UPDATE t SET v='main1' WHERE id=1; INSERT INTO t VALUES(3,'main3'); SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "UPDATE t SET v='feat1' WHERE id=1; INSERT INTO t VALUES(4,'feat4'); SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB8/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB8" > /dev/null 2>&1
run_test_error_match "mixed_merge" "SELECT dolt_merge('feature');" "conflict|rolled back" "$DB8"
run_test "mixed_no_conflicts" "SELECT count(*) FROM dolt_conflicts;" "0" "$DB8"
run_test "mixed_row1_main" "SELECT v FROM t WHERE id=1;" "main1" "$DB8"
run_test "mixed_row2_unchanged" "SELECT v FROM t WHERE id=2;" "b" "$DB8"
run_test "mixed_row3_from_main" "SELECT v FROM t WHERE id=3;" "main3" "$DB8"
run_test "mixed_row4_absent" "SELECT count(*) FROM t WHERE id=4;" "0" "$DB8"

DB8B="$DLTEST_TMPDIR/test_merge8b.db"; rm -f "$DB8B"
TX_OUT=$({
cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET v='feat1' WHERE id=1;
INSERT INTO t VALUES(4,'feat4');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
UPDATE t SET v='main1' WHERE id=1;
INSERT INTO t VALUES(3,'main3');
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feature');
SELECT 'TX|' || (SELECT count(*) FROM dolt_conflicts) || '|' ||
       (SELECT v FROM t WHERE id=1) || '|' ||
       (SELECT count(*) FROM t WHERE id=4);
SQL
} | $DOLTLITE "$DB8B" 2>&1 | grep '^TX|')
if [ "$TX_OUT" = "TX|0|main1|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: mixed_merge_same_session_summary_cleared\n  expected: TX|0|main1|0\n  got:      $TX_OUT"
fi

DB9="$DLTEST_TMPDIR/test_merge9.db"; rm -f "$DB9"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB9" > /dev/null 2>&1
echo "SELECT dolt_branch('other'); SELECT dolt_checkout('other'); UPDATE t SET v='OTHER'; SELECT dolt_commit('-A','-m','other');" | $DOLTLITE "$DB9" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET v='MAIN'; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB9" > /dev/null 2>&1

echo "BEGIN; SELECT dolt_merge('other'); SELECT dolt_merge('--abort'); COMMIT;" | $DOLTLITE "$DB9" > /dev/null 2>&1
run_test "abort_no_conflicts" "SELECT count(*) FROM dolt_conflicts;" "0" "$DB9"
run_test "abort_data_restored" "SELECT v FROM t WHERE id=1;" "MAIN" "$DB9"

run_test_error_match "abort_no_merge" "SELECT dolt_merge('--abort');" "no merge in progress" "$DB9"

DB10="$DLTEST_TMPDIR/test_merge10.db"; rm -f "$DB10"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB10" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,'b'); SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB10" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB10" > /dev/null 2>&1

run_test_match "clean_ff_merge" "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB10"
run_test "clean_ff_log" "SELECT message FROM dolt_log LIMIT 1;" "feat" "$DB10"
run_test "clean_ff_data" "SELECT count(*) FROM t;" "2" "$DB10"

DB11="$DLTEST_TMPDIR/test_merge11.db"; rm -f "$DB11"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, v TEXT); INSERT INTO t VALUES(1,1,'base1'),(2,2,'base2'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB11" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET u=9, v='feat2' WHERE id=2; SELECT dolt_commit('-A','-m','feat_unique');" | $DOLTLITE "$DB11" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET u=9, v='main1' WHERE id=1; SELECT dolt_commit('-A','-m','main_unique');" | $DOLTLITE "$DB11" > /dev/null 2>&1
run_test_error_match "constraint_violation_merge_errors" "SELECT dolt_merge('feat');" "constraint violations|rolled back" "$DB11"
run_test "constraint_violation_no_conflicts" "SELECT count(*) FROM dolt_conflicts;" "0" "$DB11"
run_test "constraint_violation_no_violations" "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB11"
run_test "constraint_violation_state_restored" "SELECT group_concat(id || ':' || u || ':' || v, ',') FROM (SELECT id, u, v FROM t ORDER BY id);" "1:9:main1,2:2:base2" "$DB11"

# Same-cell conflict plus unique CV: finish used to report only CVs and skip conflicts.
DB11B="$DLTEST_TMPDIR/test_merge11b.db"; rm -f "$DB11B"
cat <<'EOF' | $DOLTLITE "$DB11B" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, v TEXT);
INSERT INTO t VALUES(1,1,'base'),(2,2,'base');
SELECT dolt_commit('-Am','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v='feat' WHERE id=1;
UPDATE t SET u=9 WHERE id=2;
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET v='main', u=9 WHERE id=1;
SELECT dolt_commit('-Am','main');
EOF
run_test_error_match "conflict_and_cv_autocommit_msg" \
  "SELECT dolt_merge('feat');" \
  "conflict.*constraint violations|constraint violations.*conflict|rolled back" \
  "$DB11B"
run_test "conflict_and_cv_autocommit_clean_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB11B"
run_test "conflict_and_cv_autocommit_clean_cvs" \
  "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB11B"

DB11C="$DLTEST_TMPDIR/test_merge11c.db"; rm -f "$DB11C"
cat <<'EOF' | $DOLTLITE "$DB11C" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, v TEXT);
INSERT INTO t VALUES(1,1,'base'),(2,2,'base');
SELECT dolt_commit('-Am','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v='feat' WHERE id=1;
UPDATE t SET u=9 WHERE id=2;
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET v='main', u=9 WHERE id=1;
SELECT dolt_commit('-Am','main');
EOF
TX_BOTH=$(echo "BEGIN;
SELECT dolt_merge('feat');
SELECT 'TX|' || (SELECT count(*) FROM dolt_conflicts) || '|' ||
  (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
  (SELECT is_merging FROM dolt_merge_status);
ROLLBACK;" | $DOLTLITE "$DB11C" 2>&1)
echo "$TX_BOTH" | grep -E 'conflict\(s\) and constraint violations' >/dev/null
if [ $? -eq 0 ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: conflict_and_cv_tx_message\n  expected message containing 'conflict(s) and constraint violations'\n  got:\n$TX_BOTH"
fi
TX_BOTH_COUNTS=$(echo "$TX_BOTH" | grep '^TX|')
if [ "$TX_BOTH_COUNTS" = "TX|1|1|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: conflict_and_cv_tx_persists_both\n  expected: TX|1|1|1\n  got:      $TX_BOTH_COUNTS"
fi

DB12="$DLTEST_TMPDIR/test_merge12.db"; rm -f "$DB12"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, u INT UNIQUE, v TEXT); INSERT INTO t VALUES(1,1,'base1'),(2,2,'base2'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB12" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET u=9, v='feat2' WHERE id=2; SELECT dolt_commit('-A','-m','feat_unique');" | $DOLTLITE "$DB12" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET u=9, v='main1' WHERE id=1; SELECT dolt_commit('-A','-m','main_unique');" | $DOLTLITE "$DB12" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
SELECT 'TX|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' || (SELECT group_concat(id || ':' || u || ':' || v, ',') FROM (SELECT id,u,v FROM t ORDER BY id));
ROLLBACK;" | $DOLTLITE "$DB12" 2>&1 | grep '^TX|')
if [ "$TX_OUT" = "TX|0|1|1:9:main1,2:9:feat2" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: constraint_violation_merge_tx_persists\n  expected: TX|0|1|1:9:main1,2:9:feat2\n  got:      $TX_OUT"
fi

DB11D="$DLTEST_TMPDIR/test_merge11d.db"; rm -f "$DB11D"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT COLLATE NOCASE UNIQUE);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat'); SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'a'); SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(1,'A'); SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB11D" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='t'),0) || '|' ||
       COALESCE((SELECT group_concat(id, ',') FROM (SELECT id FROM dolt_constraint_violations_t ORDER BY id)),'');
ROLLBACK;" | $DOLTLITE "$DB11D" 2>&1 | grep '^TX|')
if [ "$TX_OUT" = "TX|1|2|1,2" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: constraint_violation_nocase_unique\n  expected: TX|1|2|1,2\n  got:      $TX_OUT"
fi

DB11E="$DLTEST_TMPDIR/test_merge11e.db"; rm -f "$DB11E"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, u BLOB UNIQUE);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat'); SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,x'410042'); SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(1,x'4100'); SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB11E" > /dev/null 2>&1
run_test_match "constraint_violation_blob_prefix_merge" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB11E"
run_test "constraint_violation_blob_prefix_rows" \
  "SELECT group_concat(hex(u), ',') FROM (SELECT u FROM t ORDER BY id);" \
  "4100,410042" "$DB11E"

DB11F="$DLTEST_TMPDIR/test_merge11f.db"; rm -f "$DB11F"
echo "CREATE TABLE t(pk TEXT PRIMARY KEY, u TEXT COLLATE NOCASE UNIQUE) WITHOUT ROWID;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat'); SELECT dolt_checkout('feat');
INSERT INTO t VALUES('two','a'); SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES('one','A'); SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB11F" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='t'),0) || '|' ||
       COALESCE((SELECT group_concat(pk, ',') FROM (SELECT pk FROM dolt_constraint_violations_t ORDER BY pk)),'');
ROLLBACK;" | $DOLTLITE "$DB11F" 2>&1 | grep '^TX|')
if [ "$TX_OUT" = "TX|1|2|one,two" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: constraint_violation_nocase_unique_without_rowid\n  expected: TX|1|2|one,two\n  got:      $TX_OUT"
fi

DB13="$DLTEST_TMPDIR/test_merge13.db"; rm -f "$DB13"
echo "CREATE TABLE anchor(id INTEGER PRIMARY KEY); INSERT INTO anchor VALUES(1); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB13" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); CREATE TABLE feat_tbl(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO feat_tbl VALUES(1,'f'); SELECT dolt_commit('-A','-m','feat_add_table');" | $DOLTLITE "$DB13" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); CREATE TABLE main_tbl(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO main_tbl VALUES(1,'m'); SELECT dolt_commit('-A','-m','main_add_table');" | $DOLTLITE "$DB13" > /dev/null 2>&1
run_test_match "disjoint_new_tables_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB13"
run_test "disjoint_new_tables_main_present" "SELECT v FROM main_tbl;" "m" "$DB13"
run_test "disjoint_new_tables_feat_present" "SELECT v FROM feat_tbl;" "f" "$DB13"
run_test "disjoint_new_tables_reopen_main" "SELECT v FROM main_tbl;" "m" "$DB13"
run_test "disjoint_new_tables_reopen_feat" "SELECT v FROM feat_tbl;" "f" "$DB13"

DB14="$DLTEST_TMPDIR/test_merge14.db"; rm -f "$DB14"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, v INT); CREATE TABLE b(id INTEGER PRIMARY KEY, v INT); INSERT INTO a VALUES(1,10); INSERT INTO b VALUES(1,20); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB14" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); CREATE INDEX idx_a_v ON a(v); SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_idx');" | $DOLTLITE "$DB14" > /dev/null 2>&1
echo "SELECT dolt_checkout('feat'); CREATE INDEX idx_b_v ON b(v); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_idx');" | $DOLTLITE "$DB14" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB14" > /dev/null 2>&1
run_test_match "disjoint_indexes_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB14"
run_test "disjoint_indexes_visible" "SELECT count(*) FROM sqlite_master WHERE type='index' AND name IN ('idx_a_v','idx_b_v');" "2" "$DB14"
run_test "disjoint_indexes_reopen_data_a" "SELECT count(*) FROM a;" "1" "$DB14"
run_test "disjoint_indexes_reopen_data_b" "SELECT count(*) FROM b;" "1" "$DB14"

DB15="$DLTEST_TMPDIR/test_merge15.db"; rm -f "$DB15"
echo "CREATE TABLE p1(id INTEGER PRIMARY KEY); CREATE TABLE c1(id INTEGER PRIMARY KEY, p1_id INT); CREATE TABLE p2(id INTEGER PRIMARY KEY); CREATE TABLE c2(id INTEGER PRIMARY KEY, p2_id INT); INSERT INTO p1 VALUES(1); INSERT INTO p2 VALUES(1); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB15" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); ALTER TABLE c1 RENAME TO c1_old; CREATE TABLE c1(id INTEGER PRIMARY KEY, p1_id INT, CONSTRAINT fk_c1 FOREIGN KEY (p1_id) REFERENCES p1(id)); INSERT INTO c1 SELECT id,p1_id FROM c1_old; DROP TABLE c1_old; SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_fk');" | $DOLTLITE "$DB15" > /dev/null 2>&1
echo "SELECT dolt_checkout('feat'); ALTER TABLE c2 RENAME TO c2_old; CREATE TABLE c2(id INTEGER PRIMARY KEY, p2_id INT, CONSTRAINT fk_c2 FOREIGN KEY (p2_id) REFERENCES p2(id)); INSERT INTO c2 SELECT id,p2_id FROM c2_old; DROP TABLE c2_old; SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_fk');" | $DOLTLITE "$DB15" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB15" > /dev/null 2>&1
run_test_match "disjoint_fks_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB15"
run_test "disjoint_fks_c1" "SELECT count(*) FROM pragma_foreign_key_list('c1');" "1" "$DB15"
run_test "disjoint_fks_c2" "SELECT count(*) FROM pragma_foreign_key_list('c2');" "1" "$DB15"

DB16="$DLTEST_TMPDIR/test_merge16.db"; rm -f "$DB16"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t VALUES(1,10); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB16" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); CREATE INDEX idx_t_v ON t(v); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_idx');" | $DOLTLITE "$DB16" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); CREATE TABLE main_only(id INTEGER PRIMARY KEY, v INT); INSERT INTO main_only VALUES(1,11); SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_add_table');" | $DOLTLITE "$DB16" > /dev/null 2>&1
run_test_match "table_plus_index_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB16"
run_test "table_plus_index_table_visible" "SELECT count(*) FROM main_only;" "1" "$DB16"
run_test "table_plus_index_index_visible" "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='idx_t_v';" "1" "$DB16"

DB17="$DLTEST_TMPDIR/test_merge17.db"; rm -f "$DB17"
echo "CREATE TABLE base(id INTEGER PRIMARY KEY, v INT); INSERT INTO base VALUES(1,1); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB17" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); CREATE TABLE feat_tbl(id INTEGER PRIMARY KEY, v INT); INSERT INTO feat_tbl VALUES(1,2); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_add_table');" | $DOLTLITE "$DB17" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); ALTER TABLE base RENAME TO base_old; CREATE TABLE base(id INTEGER PRIMARY KEY, v INT, CONSTRAINT chk_base CHECK (v > 0)); INSERT INTO base SELECT * FROM base_old; DROP TABLE base_old; SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_add_check');" | $DOLTLITE "$DB17" > /dev/null 2>&1
run_test_match "table_plus_check_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB17"
run_test "table_plus_check_table_visible" "SELECT count(*) FROM feat_tbl;" "1" "$DB17"
run_test "table_plus_check_constraint_visible" "SELECT instr(sql,'CHECK')>0 FROM sqlite_master WHERE type='table' AND name='base';" "1" "$DB17"

DB18="$DLTEST_TMPDIR/test_merge18.db"; rm -f "$DB18"
echo "CREATE TABLE base(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO base VALUES(1,'x'); CREATE TABLE keep_main(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO keep_main VALUES(1,'m'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB18" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); ALTER TABLE keep_main RENAME TO renamed_main; SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_rename');" | $DOLTLITE "$DB18" > /dev/null 2>&1
echo "SELECT dolt_checkout('feat'); CREATE TABLE feat_tbl(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO feat_tbl VALUES(1,'f'); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_add_table');" | $DOLTLITE "$DB18" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test_match "table_plus_rename_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB18"
run_test "table_plus_rename_feat_visible" "SELECT count(*) FROM feat_tbl;" "1" "$DB18"
run_test "table_plus_rename_new_name_visible" "SELECT count(*) FROM renamed_main;" "1" "$DB18"

DB19="$DLTEST_TMPDIR/test_merge19.db"; rm -f "$DB19"
echo "CREATE TABLE base(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO base VALUES(1,'x'); CREATE TABLE churn(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO churn VALUES(1,'m'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB19" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); DROP TABLE churn; CREATE TABLE churn(k INTEGER PRIMARY KEY, n INT); INSERT INTO churn VALUES(7,70); SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_recreate');" | $DOLTLITE "$DB19" > /dev/null 2>&1
echo "SELECT dolt_checkout('feat'); CREATE TABLE feat_tbl(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO feat_tbl VALUES(1,'f'); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_add_table');" | $DOLTLITE "$DB19" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB19" > /dev/null 2>&1
run_test_match "table_plus_recreate_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB19"
run_test "table_plus_recreate_feat_visible" "SELECT count(*) FROM feat_tbl;" "1" "$DB19"
run_test "table_plus_recreate_schema_visible" "SELECT instr(sql,'k INTEGER PRIMARY KEY')>0 FROM sqlite_master WHERE type='table' AND name='churn';" "1" "$DB19"

DB20="$DLTEST_TMPDIR/test_merge20.db"; rm -f "$DB20"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t VALUES(1,10); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB20" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE); CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, FOREIGN KEY(u) REFERENCES p(u)); INSERT INTO p VALUES(1,100); INSERT INTO c VALUES(1,100); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_add_fk_tables');" | $DOLTLITE "$DB20" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK(v > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_check');" | $DOLTLITE "$DB20" > /dev/null 2>&1
run_test_match "fk_tables_plus_check_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB20"
run_test "fk_tables_plus_check_parent_visible" "SELECT count(*) FROM p;" "1" "$DB20"
run_test "fk_tables_plus_check_child_visible" "SELECT count(*) FROM c;" "1" "$DB20"
run_test "fk_tables_plus_check_fk_visible" "SELECT count(*) FROM pragma_foreign_key_list('c');" "1" "$DB20"

DB20B="$DLTEST_TMPDIR/test_merge20b.db"; rm -f "$DB20B"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT); INSERT INTO t VALUES(1,10); CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE); CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, FOREIGN KEY(u) REFERENCES p(u)); INSERT INTO p VALUES(1,100); INSERT INTO c VALUES(1,100); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB20B" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); DROP TABLE c; DROP TABLE p; CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE, label TEXT); CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, FOREIGN KEY(u) REFERENCES p(u)); INSERT INTO p VALUES(2,200,'x'); INSERT INTO c VALUES(2,200); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_recreate_fk_family');" | $DOLTLITE "$DB20B" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK(v > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_check');" | $DOLTLITE "$DB20B" > /dev/null 2>&1
run_test_match "recreate_fk_family_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB20B"
run_test "recreate_fk_family_parent_visible" "SELECT count(*) FROM p;" "1" "$DB20B"
run_test "recreate_fk_family_child_visible" "SELECT count(*) FROM c;" "1" "$DB20B"
run_test "recreate_fk_family_fk_visible" "SELECT count(*) FROM pragma_foreign_key_list('c');" "1" "$DB20B"
run_test "recreate_fk_family_parent_schema_visible" "SELECT instr(sql,'label TEXT')>0 FROM sqlite_master WHERE type='table' AND name='p';" "1" "$DB20B"
run_test "recreate_fk_family_parent_unique_index_live" "SELECT count(*) FROM p INDEXED BY sqlite_autoindex_p_1 WHERE u=200;" "1" "$DB20B"
run_test "recreate_fk_family_fk_check_clean" "SELECT count(*) FROM pragma_foreign_key_check;" "0" "$DB20B"

DB21="$DLTEST_TMPDIR/test_merge21.db"; rm -f "$DB21"
echo "PRAGMA foreign_keys=ON; CREATE TABLE t(id INTEGER PRIMARY KEY, parent_id INT, FOREIGN KEY(parent_id) REFERENCES t(id) ON DELETE CASCADE); INSERT INTO t VALUES(1,NULL),(2,1); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB21" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(3,2); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_add_descendant');" | $DOLTLITE "$DB21" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); INSERT INTO t VALUES(10,NULL); SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_add_root');" | $DOLTLITE "$DB21" > /dev/null 2>&1
run_test_match "self_ref_fk_merge_hash" "PRAGMA foreign_keys=ON; SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB21"
run_test "self_ref_fk_delete_cascades_same_session" "PRAGMA foreign_keys=ON; DELETE FROM t WHERE id=1; SELECT group_concat(id || ':' || ifnull(parent_id,-1), ',') FROM (SELECT id,parent_id FROM t ORDER BY id);" "10:-1" "$DB21"
run_test "self_ref_fk_reopen_state" "PRAGMA foreign_keys=ON; SELECT group_concat(id || ':' || ifnull(parent_id,-1), ',') FROM (SELECT id,parent_id FROM t ORDER BY id);" "10:-1" "$DB21"
run_test "self_ref_fk_reopen_delete_last_root" "PRAGMA foreign_keys=ON; DELETE FROM t WHERE id=10; SELECT count(*) FROM t;" "0" "$DB21"

DB22="$DLTEST_TMPDIR/test_merge22.db"; rm -f "$DB22"
echo "PRAGMA foreign_keys=ON; CREATE TABLE gp(id INTEGER PRIMARY KEY); CREATE TABLE p(id INTEGER PRIMARY KEY, gp_id INT, FOREIGN KEY(gp_id) REFERENCES gp(id) ON DELETE CASCADE); CREATE TABLE c(id INTEGER PRIMARY KEY, p_id INT, FOREIGN KEY(p_id) REFERENCES p(id) ON DELETE CASCADE); INSERT INTO gp VALUES(1); INSERT INTO p VALUES(1,1); INSERT INTO c VALUES(1,1); SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');" | $DOLTLITE "$DB22" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO c VALUES(2,1); SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat_add_child');" | $DOLTLITE "$DB22" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); INSERT INTO gp VALUES(2); SELECT dolt_add('-A'); SELECT dolt_commit('-m','main_add_root');" | $DOLTLITE "$DB22" > /dev/null 2>&1
run_test_match "fk_chain_merge_hash" "PRAGMA foreign_keys=ON; SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB22"
run_test "fk_chain_delete_cascades_same_session" "PRAGMA foreign_keys=ON; DELETE FROM gp WHERE id=1; SELECT (SELECT count(*) FROM gp) || '|' || (SELECT count(*) FROM p) || '|' || (SELECT count(*) FROM c);" "1|0|0" "$DB22"
run_test "fk_chain_reopen_state" "PRAGMA foreign_keys=ON; SELECT (SELECT count(*) FROM gp) || '|' || (SELECT count(*) FROM p) || '|' || (SELECT count(*) FROM c);" "1|0|0" "$DB22"
run_test "fk_chain_reopen_delete_last_root" "PRAGMA foreign_keys=ON; DELETE FROM gp WHERE id=2; SELECT (SELECT count(*) FROM gp) || '|' || (SELECT count(*) FROM p) || '|' || (SELECT count(*) FROM c);" "0|0|0" "$DB22"

# 300 orphans in one detection pass; the count must include every one.
DB23="$DLTEST_TMPDIR/test_merge23.db"; rm -f "$DB23"
echo "CREATE TABLE parent(id INTEGER PRIMARY KEY);
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INT, FOREIGN KEY(pid) REFERENCES parent(id));
INSERT INTO parent VALUES(1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat'); SELECT dolt_checkout('feat');
INSERT INTO child(id,pid) WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<300) SELECT i, 1 FROM c;
SELECT dolt_commit('-A','-m','add 300 children');
SELECT dolt_checkout('main'); DELETE FROM parent WHERE id=1; SELECT dolt_commit('-A','-m','drop parent');" | $DOLTLITE "$DB23" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       (SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='child');
ROLLBACK;" | $DOLTLITE "$DB23" 2>&1 | grep '^TX|')
if [ "$TX_OUT" = "TX|1|300" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: many_fk_violations_all_recorded\n  expected: TX|1|300\n  got:      $TX_OUT"
fi
# Autocommit with the same CVs rolls the whole merge back.
echo "SELECT dolt_merge('feat');" | $DOLTLITE "$DB23" > /dev/null 2>&1
run_test "many_fk_violations_autocommit_rolled_back" \
  "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB23"
run_test "many_fk_violations_parent_restored" \
  "SELECT count(*) FROM parent;" "0" "$DB23"

# Clean merge seals the enclosing BEGIN; otherwise ROLLBACK split HEAD from data.
DB24="$DLTEST_TMPDIR/test_merge24.db"; rm -f "$DB24"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_checkout('-b','feat'); INSERT INTO t VALUES(2,'b'); SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,'c'); SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB24" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
ROLLBACK;
SELECT 'TX|' || (SELECT message FROM dolt_log LIMIT 1) || '|' || (SELECT count(*) FROM t) || '|' || (SELECT count(*) FROM dolt_status);" | $DOLTLITE "$DB24" 2>&1)
TX_LINE=$(echo "$TX_OUT" | grep '^TX|')
if [ "$TX_LINE" = "TX|Merge branch 'feat' into main|3|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: clean_merge_in_txn_seals\n  expected: TX|Merge branch 'feat' into main|3|0\n  got:      $TX_LINE"
fi
echo "$TX_OUT" | grep -q "cannot rollback - no transaction is active"
if [ $? -ne 0 ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: clean_merge_in_txn_rollback_continues\n  expected the post-merge ROLLBACK to find the transaction the merge left open, as in Dolt"
fi

DB25="$DLTEST_TMPDIR/test_merge25.db"; rm -f "$DB25" "$DB26" "$DB27" "$DB28" "$DB29" "$DB30" "$DB31" "$DB32" "$DB33" "$DB34" "$DB35" "$DB36" "$DB37" "$DB38" "$DB39"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_checkout('-b','feat'); INSERT INTO t VALUES(2,'b'); SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB25" > /dev/null 2>&1
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
ROLLBACK;
SELECT 'TX|' || (SELECT message FROM dolt_log LIMIT 1) || '|' || (SELECT count(*) FROM t) || '|' || (SELECT count(*) FROM dolt_status);" | $DOLTLITE "$DB25" 2>&1)
TX_LINE=$(echo "$TX_OUT" | grep '^TX|')
if [ "$TX_LINE" = "TX|feat|2|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: ff_merge_in_txn_seals\n  expected: TX|feat|2|0\n  got:      $TX_LINE"
fi
echo "$TX_OUT" | grep -q "cannot rollback - no transaction is active"
if [ $? -ne 0 ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: ff_merge_in_txn_rollback_continues\n  expected the post-merge ROLLBACK to find the transaction the merge left open, as in Dolt"
fi


DB26="$DLTEST_TMPDIR/test_merge26.db"; rm -f "$DB26"
echo "CREATE TABLE t(pk TEXT PRIMARY KEY, v INT); INSERT INTO t VALUES('AAAAA',1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB26" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB26" > /dev/null 2>&1
echo "DROP TABLE t; CREATE TABLE t(pk INTEGER PRIMARY KEY, v INT); INSERT INTO t VALUES(5,50); SELECT dolt_commit('-A','-m','feat recreate');" | $DOLTLITE "$DB26/feature" > /dev/null 2>&1
echo "INSERT INTO t VALUES('BBBBB',2); SELECT dolt_commit('-A','-m','main rows');" | $DOLTLITE "$DB26" > /dev/null 2>&1
run_test_error_match "pk_change_refused" "SELECT dolt_merge('feature');" "different primary keys" "$DB26"
run_test "pk_change_local_intact" "SELECT count(*) FROM t;" "2" "$DB26"

DB27="$DLTEST_TMPDIR/test_merge27.db"; rm -f "$DB27"
echo "CREATE TABLE t(pk TEXT PRIMARY KEY, v INT); INSERT INTO t VALUES('AAAAA',1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB27" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB27" > /dev/null 2>&1
echo "DROP TABLE t; CREATE TABLE t(pk INTEGER PRIMARY KEY, v INT); INSERT INTO t VALUES(5,50); SELECT dolt_commit('-A','-m','feat recreate');" | $DOLTLITE "$DB27/feature" > /dev/null 2>&1
echo "DROP TABLE t; CREATE TABLE t(pk INTEGER PRIMARY KEY, v INT); CREATE INDEX tv ON t(v); INSERT INTO t VALUES(7,70); SELECT dolt_commit('-A','-m','main recreate');" | $DOLTLITE "$DB27" > /dev/null 2>&1
run_test_error_match "pk_change_ancestor_refused" "SELECT dolt_merge('feature');" "different primary keys in its common ancestor" "$DB27"

DB28="$DLTEST_TMPDIR/test_merge28.db"; rm -f "$DB28"
echo "CREATE TABLE t(pk TEXT PRIMARY KEY, v INT); INSERT INTO t VALUES('AAAAA',1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB28" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB28" > /dev/null 2>&1
echo "DROP TABLE t; CREATE TABLE t(pk TEXT PRIMARY KEY, v INT); INSERT INTO t VALUES('feat',50); SELECT dolt_commit('-A','-m','feat recreate');" | $DOLTLITE "$DB28/feature" > /dev/null 2>&1
echo "DROP TABLE t; CREATE TABLE t(pk TEXT PRIMARY KEY, v INT); INSERT INTO t VALUES('main',7); SELECT dolt_commit('-A','-m','main recreate');" | $DOLTLITE "$DB28" > /dev/null 2>&1
run_test_match "identical_recreate_merge_ok" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB28"
run_test "identical_recreate_rows" "SELECT group_concat(pk || ':' || v, ',') FROM (SELECT pk,v FROM t ORDER BY pk);" "feat:50,main:7" "$DB28"
run_test "identical_recreate_integrity" "PRAGMA integrity_check;" "ok" "$DB28"


# PK collation/sort-order change makes keyspaces incomparable; used to commit out of order.
DB29="$DLTEST_TMPDIR/test_merge29.db"; rm -f "$DB29"
echo "CREATE TABLE t(pk TEXT PRIMARY KEY, v INT); INSERT INTO t VALUES('a',1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB29" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB29" > /dev/null 2>&1
echo "DROP TABLE t; CREATE TABLE t(pk TEXT COLLATE NOCASE PRIMARY KEY, v INT); INSERT INTO t VALUES('a',1); SELECT dolt_commit('-A','-m','feat collate');" | $DOLTLITE "$DB29/feature" > /dev/null 2>&1
echo "INSERT INTO t VALUES('A',3); SELECT dolt_commit('-A','-m','main row');" | $DOLTLITE "$DB29" > /dev/null 2>&1
run_test_error_match "pk_collation_change_refused" "SELECT dolt_merge('feature');" "different primary keys" "$DB29"
run_test "pk_collation_change_integrity" "PRAGMA integrity_check;" "ok" "$DB29"

DB30="$DLTEST_TMPDIR/test_merge30.db"; rm -f "$DB30"
echo "CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a,b)) WITHOUT ROWID; INSERT INTO t VALUES(1,1,'x'),(2,1,'y'); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB30" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB30" > /dev/null 2>&1
echo "DROP TABLE t; CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a DESC, b)) WITHOUT ROWID; INSERT INTO t VALUES(1,1,'x'),(2,1,'y'),(9,1,'f'); SELECT dolt_commit('-A','-m','feat desc');" | $DOLTLITE "$DB30/feature" > /dev/null 2>&1
echo "INSERT INTO t VALUES(5,1,'m'); SELECT dolt_commit('-A','-m','main row');" | $DOLTLITE "$DB30" > /dev/null 2>&1
run_test_error_match "pk_sort_order_change_refused" "SELECT dolt_merge('feature');" "different primary keys" "$DB30"
run_test "pk_sort_order_change_integrity" "PRAGMA integrity_check;" "ok" "$DB30"

# Matching collations must still merge (signature names collation).
DB31="$DLTEST_TMPDIR/test_merge31.db"; rm -f "$DB31"
echo "CREATE TABLE t(pk TEXT COLLATE NOCASE PRIMARY KEY, v INT); INSERT INTO t VALUES('a',1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB31" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB31" > /dev/null 2>&1
echo "INSERT INTO t VALUES('b',2); SELECT dolt_commit('-A','-m','feat row');" | $DOLTLITE "$DB31/feature" > /dev/null 2>&1
echo "INSERT INTO t VALUES('c',3); SELECT dolt_commit('-A','-m','main row');" | $DOLTLITE "$DB31" > /dev/null 2>&1
run_test_match "pk_same_collation_merges" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB31"
run_test "pk_same_collation_rows" "SELECT count(*) FROM t;" "3" "$DB31"

# DESC PK on both sides is unchanged, so it merges.
DB32="$DLTEST_TMPDIR/test_merge32.db"; rm -f "$DB32"
echo "CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a DESC, b)) WITHOUT ROWID; INSERT INTO t VALUES(1,1,'x'); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB32" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB32" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2,1,'y'); SELECT dolt_commit('-A','-m','feat row');" | $DOLTLITE "$DB32/feature" > /dev/null 2>&1
echo "INSERT INTO t VALUES(3,1,'z'); SELECT dolt_commit('-A','-m','main row');" | $DOLTLITE "$DB32" > /dev/null 2>&1
run_test_match "pk_same_desc_merges" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB32"
run_test "pk_same_desc_integrity" "PRAGMA integrity_check;" "ok" "$DB32"
# PK-only rows live in the sort key; a value-only lookup skipped them (CVs missed).
DB33="$DLTEST_TMPDIR/test_merge33.db"; rm -f "$DB33"
echo "CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(pid INT REFERENCES parent(id), tag TEXT, PRIMARY KEY(pid,tag)); INSERT INTO parent VALUES(1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB33" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB33" > /dev/null 2>&1
echo "INSERT INTO child VALUES(1,'t1'); SELECT dolt_commit('-A','-m','child row');" | $DOLTLITE "$DB33/feature" > /dev/null 2>&1
echo "DELETE FROM parent WHERE id=1; SELECT dolt_commit('-A','-m','drop parent');" | $DOLTLITE "$DB33" > /dev/null 2>&1
run_test_error_match "pk_only_fk_violation_detected" "SELECT dolt_merge('feature');" "constraint violations" "$DB33"
TX33=$(echo "BEGIN;
SELECT dolt_merge('feature');
SELECT 'CV|' || (SELECT count(*) FROM dolt_constraint_violations);
ROLLBACK;" | $DOLTLITE "$DB33" 2>&1 | grep '^CV|')
if [ "$TX33" = "CV|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: pk_only_fk_violation_recorded\n  expected: CV|1\n  got:      $TX33"
fi

DB34="$DLTEST_TMPDIR/test_merge34.db"; rm -f "$DB34"
echo "CREATE TABLE t(a INT, b INT, PRIMARY KEY(a,b), UNIQUE(b)); INSERT INTO t VALUES(1,1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB34" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB34" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2,5); SELECT dolt_commit('-A','-m','feat dup');" | $DOLTLITE "$DB34/feature" > /dev/null 2>&1
echo "INSERT INTO t VALUES(3,5); SELECT dolt_commit('-A','-m','main dup');" | $DOLTLITE "$DB34" > /dev/null 2>&1
run_test_error_match "pk_only_unique_violation_detected" "SELECT dolt_merge('feature');" "constraint violations" "$DB34"

# A non-key column still stores a value record; ordinary path must keep working.
DB35="$DLTEST_TMPDIR/test_merge35.db"; rm -f "$DB35"
echo "CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(pid INT REFERENCES parent(id), tag TEXT, note TEXT, PRIMARY KEY(pid,tag)); INSERT INTO parent VALUES(1); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB35" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB35" > /dev/null 2>&1
echo "INSERT INTO child VALUES(1,'t1','n'); SELECT dolt_commit('-A','-m','child row');" | $DOLTLITE "$DB35/feature" > /dev/null 2>&1
echo "DELETE FROM parent WHERE id=1; SELECT dolt_commit('-A','-m','drop parent');" | $DOLTLITE "$DB35" > /dev/null 2>&1
run_test_error_match "valued_row_fk_violation_detected" "SELECT dolt_merge('feature');" "constraint violations" "$DB35"

# Clean merge on a PK-only table must stay clean.
DB36="$DLTEST_TMPDIR/test_merge36.db"; rm -f "$DB36"
echo "CREATE TABLE parent(id INTEGER PRIMARY KEY); CREATE TABLE child(pid INT REFERENCES parent(id), tag TEXT, PRIMARY KEY(pid,tag)); INSERT INTO parent VALUES(1),(2); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB36" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB36" > /dev/null 2>&1
echo "INSERT INTO child VALUES(1,'t1'); SELECT dolt_commit('-A','-m','child one');" | $DOLTLITE "$DB36/feature" > /dev/null 2>&1
echo "INSERT INTO child VALUES(2,'t2'); SELECT dolt_commit('-A','-m','child two');" | $DOLTLITE "$DB36" > /dev/null 2>&1
run_test_match "pk_only_clean_merge_hash" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB36"
run_test "pk_only_clean_merge_rows" "SELECT count(*) FROM child;" "2" "$DB36"


# Dual add-column: rewrite must fill our column with its declared default, not NULL.
DB37="$DLTEST_TMPDIR/test_merge37.db"; rm -f "$DB37"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB37" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB37" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN m INT DEFAULT 5; INSERT INTO t VALUES(2,'from-feat',7); INSERT INTO t(id,v,m) VALUES(3,'null-feat',NULL); SELECT dolt_commit('-A','-m','feat col');" | $DOLTLITE "$DB37/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN n INT DEFAULT 9; SELECT dolt_commit('-A','-m','main col');" | $DOLTLITE "$DB37" > /dev/null 2>&1
run_test_match "dual_add_column_merge_hash" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB37"
run_test "dual_add_column_defaults" "SELECT group_concat(id || ':' || quote(n) || ':' || quote(m), ',') FROM (SELECT id,n,m FROM t ORDER BY id);" "1:9:5,2:9:7,3:9:NULL" "$DB37"

# NOT NULL default must not become a CV invented by the rewrite.
DB38="$DLTEST_TMPDIR/test_merge38.db"; rm -f "$DB38"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB38" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB38" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN m TEXT DEFAULT 'em'; INSERT INTO t VALUES(2,'from-feat','x'); SELECT dolt_commit('-A','-m','feat col');" | $DOLTLITE "$DB38/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN n TEXT NOT NULL DEFAULT 'en'; SELECT dolt_commit('-A','-m','main col');" | $DOLTLITE "$DB38" > /dev/null 2>&1
run_test_match "dual_add_text_default_merge_hash" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB38"
run_test "dual_add_text_defaults" "SELECT group_concat(id || ':' || n || ':' || m, ',') FROM (SELECT id,n,m FROM t ORDER BY id);" "1:en:em,2:en:x" "$DB38"
run_test "dual_add_not_null_no_violation" "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB38"

# No default still reads NULL; pre-existing rows stay NULL.
DB39="$DLTEST_TMPDIR/test_merge39.db"; rm -f "$DB39"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$DB39" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB39" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN m INT; INSERT INTO t VALUES(2,'from-feat',7); SELECT dolt_commit('-A','-m','feat col');" | $DOLTLITE "$DB39/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN n INT; SELECT dolt_commit('-A','-m','main col');" | $DOLTLITE "$DB39" > /dev/null 2>&1
run_test_match "dual_add_no_default_merge_hash" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB39"
run_test "dual_add_no_default_nulls" "SELECT group_concat(id || ':' || coalesce(n,'-') || ':' || coalesce(m,'-'), ',') FROM (SELECT id,n,m FROM t ORDER BY id);" "1:-:-,2:-:7" "$DB39"

DB40="$DLTEST_TMPDIR/test_merge40.db"; rm -f "$DB40"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); SELECT dolt_commit('-A','-m','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB40" > /dev/null 2>&1
echo "INSERT INTO t VALUES(1,'not-json'); SELECT dolt_commit('-A','-m','invalid json');" | $DOLTLITE "$DB40/feature" > /dev/null 2>&1
echo "CREATE TABLE t2(id INTEGER PRIMARY KEY, v TEXT CHECK(json_extract(v,'$.ok'))); DROP TABLE t; ALTER TABLE t2 RENAME TO t; SELECT dolt_commit('-A','-m','add json check');" | $DOLTLITE "$DB40" > /dev/null 2>&1
run_test_error_match "constraint_detector_sql_error_merge_errors" "SELECT dolt_merge('feature');" "malformed JSON" "$DB40"
run_test "constraint_detector_sql_error_restores_rows" "SELECT count(*) FROM t;" "0" "$DB40"
run_test "constraint_detector_sql_error_preserves_head" "SELECT message FROM dolt_log LIMIT 1;" "add json check" "$DB40"

DB41="$DLTEST_TMPDIR/test_merge41.db"; rm -f "$DB41"
run_test_match "same_added_table_with_peer_drop_merge" "
CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO p VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feature');
CREATE TABLE q(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','main');
SELECT dolt_checkout('feature');
CREATE TABLE q(id INTEGER PRIMARY KEY, v TEXT);
DROP TABLE p;
SELECT dolt_commit('-A','-m','feature');
SELECT dolt_checkout('main');
SELECT dolt_merge('feature');
SELECT 'RESULT|' || group_concat(name, ',') FROM (
  SELECT name FROM sqlite_master
  WHERE type='table' AND name NOT LIKE 'dolt_%' ORDER BY name
);" "^RESULT\|q$" "$DB41"
run_test "same_added_table_with_peer_drop_schema" "SELECT group_concat(name, ',') FROM (SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'dolt_%' ORDER BY name);" "q" "$DB41"
run_test "same_added_table_with_peer_drop_integrity" "PRAGMA integrity_check;" "ok" "$DB41"

DB42="$DLTEST_TMPDIR/test_merge42.db"; rm -f "$DB42"
run_test_match "same_added_table_with_our_drop_merge" "
CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO p VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feature');
CREATE TABLE q(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO q VALUES(1,'main');
DROP TABLE p;
SELECT dolt_commit('-A','-m','main');
SELECT dolt_checkout('feature');
CREATE TABLE q(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO q VALUES(2,'feature');
SELECT dolt_commit('-A','-m','feature');
SELECT dolt_checkout('main');
SELECT dolt_merge('feature');
SELECT 'RESULT|' || group_concat(id || ':' || v, ',') FROM (
  SELECT id,v FROM q ORDER BY id
);" "^RESULT\|1:main,2:feature$" "$DB42"
run_test "same_added_table_with_our_drop_schema" "SELECT group_concat(name, ',') FROM (SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'dolt_%' ORDER BY name);" "q" "$DB42"
run_test "same_added_table_with_our_drop_integrity" "PRAGMA integrity_check;" "ok" "$DB42"

DB43="$DLTEST_TMPDIR/test_merge43.db"; rm -f "$DB43"
run_test_match "same_empty_added_table_with_peer_drop_merge" "
CREATE TABLE p(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feature');
CREATE TABLE q(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','main');
SELECT dolt_checkout('feature');
CREATE TABLE q(id INTEGER PRIMARY KEY, v TEXT);
DROP TABLE p;
SELECT dolt_commit('-A','-m','feature');
SELECT dolt_checkout('main');
SELECT dolt_merge('feature');
SELECT 'RESULT|' || group_concat(name, ',') FROM (
  SELECT name FROM sqlite_master
  WHERE type='table' AND name NOT LIKE 'dolt_%' ORDER BY name
);" "^RESULT\|q$" "$DB43"
run_test "same_empty_added_table_with_peer_drop_integrity" "PRAGMA integrity_check;" "ok" "$DB43"

DB44="$DLTEST_TMPDIR/test_merge44.db"; rm -f "$DB44"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'one'),(2,'two'),(3,'three'); SELECT dolt_commit('-A','-m','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB44" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN added TEXT DEFAULT 'dd'; SELECT dolt_commit('-A','-m','add col');" | $DOLTLITE "$DB44/feature" > /dev/null 2>&1
echo "DELETE FROM t WHERE id=2; SELECT dolt_commit('-A','-m','delete row');" | $DOLTLITE "$DB44" > /dev/null 2>&1
run_test_match "delete_vs_add_column_default_merges" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB44"
run_test "delete_vs_add_column_default_rows" "SELECT group_concat(id || ':' || added, ',') FROM (SELECT id,added FROM t ORDER BY id);" "1:dd,3:dd" "$DB44"

DB45="$DLTEST_TMPDIR/test_merge45.db"; rm -f "$DB45"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); CREATE INDEX tv ON t(v); INSERT INTO t VALUES(1,'one'),(2,'two'),(3,'three'); SELECT dolt_commit('-A','-m','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB45" > /dev/null 2>&1
echo "DELETE FROM t WHERE id=2; SELECT dolt_commit('-A','-m','delete row');" | $DOLTLITE "$DB45/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN added TEXT NOT NULL DEFAULT 7; SELECT dolt_commit('-A','-m','add col');" | $DOLTLITE "$DB45" > /dev/null 2>&1
run_test_match "add_column_default_vs_delete_merges" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB45"
run_test "add_column_default_vs_delete_rows" "SELECT group_concat(id || ':' || quote(added), ',') FROM (SELECT id,added FROM t INDEXED BY tv ORDER BY v);" "1:'7',3:'7'" "$DB45"
run_test "add_column_default_vs_delete_integrity" "PRAGMA integrity_check;" "ok" "$DB45"

DB46="$DLTEST_TMPDIR/test_merge46.db"; rm -f "$DB46"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'one'),(2,'two'); SELECT dolt_commit('-A','-m','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB46" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN added TEXT DEFAULT 'dd'; UPDATE t SET v='edited' WHERE id=2; SELECT dolt_commit('-A','-m','add col and edit');" | $DOLTLITE "$DB46/feature" > /dev/null 2>&1
echo "DELETE FROM t WHERE id=2; SELECT dolt_commit('-A','-m','delete row');" | $DOLTLITE "$DB46" > /dev/null 2>&1
run_test_error_match "delete_vs_real_edit_with_add_column_conflicts" "SELECT dolt_merge('feature');" "conflict" "$DB46"

DB47="$DLTEST_TMPDIR/test_merge47.db"; rm -f "$DB47"
cat <<'EOF' | $DOLTLITE "$DB47" > /dev/null 2>&1
CREATE TABLE t(i INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','b');
SELECT dolt_branch('f');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(2,'f');
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
run_test_match "ff_nocommit_still_ff" "SELECT dolt_merge('--no-commit','f');" "^[0-9a-f]{40}$" "$DB47"
run_test "ff_nocommit_count" "SELECT count(*) FROM t;" "2" "$DB47"
run_test "ff_nocommit_log" "SELECT message FROM dolt_log LIMIT 1;" "f" "$DB47"
run_test "ff_nocommit_status" "SELECT count(*) FROM dolt_status;" "0" "$DB47"
run_test "ff_nocommit_merging" "SELECT is_merging FROM dolt_merge_status;" "0" "$DB47"

DB48="$DLTEST_TMPDIR/test_merge48.db"; rm -f "$DB48"
cat <<'EOF' | $DOLTLITE "$DB48" > /dev/null 2>&1
CREATE TABLE t(i INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','b');
SELECT dolt_branch('f');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(2,'f');
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
run_test_match "ff_squash_hash" "SELECT dolt_merge('--squash','f');" "^[0-9a-f]{40}$" "$DB48"
run_test "ff_squash_count" "SELECT count(*) FROM t;" "2" "$DB48"
run_test "ff_squash_log" "SELECT message FROM dolt_log LIMIT 1;" "b" "$DB48"
run_test "ff_squash_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "t|1|modified" "$DB48"
run_test "ff_squash_merging" "SELECT is_merging FROM dolt_merge_status;" "0" "$DB48"
run_test_error_match "ff_squash_abort_none" "SELECT dolt_merge('--abort');" "no merge in progress" "$DB48"

DB49="$DLTEST_TMPDIR/test_merge49.db"; rm -f "$DB49"
cat <<'EOF' | $DOLTLITE "$DB49" > /dev/null 2>&1
CREATE TABLE t(i INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','b');
SELECT dolt_branch('f');
INSERT INTO t VALUES(3,'m');
SELECT dolt_commit('-Am','m');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(2,'f');
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
run_test "threeway_nocommit_ret" "SELECT dolt_merge('--no-commit','f');" "0" "$DB49"
run_test "threeway_nocommit_count" "SELECT count(*) FROM t;" "3" "$DB49"
run_test "threeway_nocommit_log" "SELECT message FROM dolt_log LIMIT 1;" "m" "$DB49"
run_test "threeway_nocommit_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "t|1|modified" "$DB49"
run_test "threeway_nocommit_merging" "SELECT is_merging FROM dolt_merge_status;" "1" "$DB49"
run_test_error_match "threeway_nocommit_blocks_second" \
  "SELECT dolt_merge('f');" "cannot merge while a merge is in progress" "$DB49"
run_test_match "threeway_nocommit_finish" \
  "SELECT dolt_commit('-m','finished merge');" "^[0-9a-f]{40}$" "$DB49"
run_test "threeway_nocommit_after_log" \
  "SELECT message FROM dolt_log LIMIT 1;" "finished merge" "$DB49"
run_test "threeway_nocommit_feat_ancestor" \
  "SELECT count(*) FROM dolt_log WHERE message='f';" "1" "$DB49"
run_test "threeway_nocommit_after_merging" \
  "SELECT is_merging FROM dolt_merge_status;" "0" "$DB49"
run_test "threeway_nocommit_after_status" "SELECT count(*) FROM dolt_status;" "0" "$DB49"

DB50="$DLTEST_TMPDIR/test_merge50.db"; rm -f "$DB50"
cat <<'EOF' | $DOLTLITE "$DB50" > /dev/null 2>&1
CREATE TABLE t(i INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','b');
SELECT dolt_branch('f');
INSERT INTO t VALUES(3,'m');
SELECT dolt_commit('-Am','m');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(2,'f');
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
run_test "threeway_squash_stages" \
  "SELECT dolt_merge('--squash','f');" "0" "$DB50"
run_test "threeway_squash_count" "SELECT count(*) FROM t;" "3" "$DB50"
run_test "threeway_squash_log" \
  "SELECT message FROM dolt_log LIMIT 1;" "m" "$DB50"
run_test "threeway_squash_feat_absent" \
  "SELECT count(*) FROM dolt_log WHERE message='f';" "0" "$DB50"
run_test "threeway_squash_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "t|1|modified" "$DB50"
run_test "threeway_squash_merging" "SELECT is_merging FROM dolt_merge_status;" "0" "$DB50"
run_test_match "threeway_squash_commit" \
  "SELECT dolt_commit('-m','squashed');" "^[0-9a-f]{40}$" "$DB50"
run_test "threeway_squash_single_parent" \
  "SELECT l.message FROM dolt_commit_ancestors a
   JOIN dolt_log l ON l.commit_hash=a.parent_hash
   WHERE a.commit_hash=dolt_hashof('HEAD');" "m" "$DB50"

DB51="$DLTEST_TMPDIR/test_merge51.db"; rm -f "$DB51"
cat <<'EOF' | $DOLTLITE "$DB51" > /dev/null 2>&1
CREATE TABLE t(i INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','b');
SELECT dolt_branch('f');
INSERT INTO t VALUES(3,'m');
SELECT dolt_commit('-Am','m');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(2,'f');
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
run_test "threeway_squash_nocommit_ret" \
  "SELECT dolt_merge('--squash','--no-commit','f');" "0" "$DB51"
run_test "threeway_squash_nocommit_count" "SELECT count(*) FROM t;" "3" "$DB51"
run_test "threeway_squash_nocommit_log" \
  "SELECT message FROM dolt_log LIMIT 1;" "m" "$DB51"
run_test "threeway_squash_nocommit_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "t|1|modified" "$DB51"
run_test "threeway_squash_nocommit_merging" \
  "SELECT is_merging FROM dolt_merge_status;" "0" "$DB51"
run_test_match "threeway_squash_nocommit_commit" \
  "SELECT dolt_commit('-m','squashed');" "^[0-9a-f]{40}$" "$DB51"
run_test "threeway_squash_nocommit_after_log" \
  "SELECT message FROM dolt_log LIMIT 1;" "squashed" "$DB51"
run_test "threeway_squash_nocommit_feat_absent" \
  "SELECT count(*) FROM dolt_log WHERE message='f';" "0" "$DB51"

DB52="$DLTEST_TMPDIR/test_merge52.db"; rm -f "$DB52"
cat <<'EOF' | $DOLTLITE "$DB52" > /dev/null 2>&1
CREATE TABLE t(i INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','b');
SELECT dolt_branch('f');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(2,'f');
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
run_test_error_match "squash_noff_rejected" \
  "SELECT dolt_merge('--squash','--no-ff','f');" \
  "cannot be used together" "$DB52"
run_test_error_match "squash_commit_rejected" \
  "SELECT dolt_merge('--squash','--commit','f');" \
  "flags '--squash' and '--commit' cannot be used together" "$DB52"
run_test "squash_rejected_unchanged" "SELECT count(*) FROM t;" "1" "$DB52"

DB53="$DLTEST_TMPDIR/test_merge53.db"; rm -f "$DB53"
cat <<'EOF' | $DOLTLITE "$DB53" > /dev/null 2>&1
CREATE TABLE t(i INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','b');
SELECT dolt_branch('f');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(2,'f');
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
run_test "ff_nocommit_noff_ret" \
  "SELECT dolt_merge('--no-commit','--no-ff','f');" "0" "$DB53"
run_test "ff_nocommit_noff_count" "SELECT count(*) FROM t;" "2" "$DB53"
run_test "ff_nocommit_noff_log" "SELECT message FROM dolt_log LIMIT 1;" "b" "$DB53"
run_test "ff_nocommit_noff_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "t|1|modified" "$DB53"
run_test "ff_nocommit_noff_merging" \
  "SELECT is_merging FROM dolt_merge_status;" "1" "$DB53"
run_test "ff_nocommit_noff_abort" "SELECT dolt_merge('--abort');" "0" "$DB53"
run_test "ff_nocommit_noff_abort_count" "SELECT count(*) FROM t;" "1" "$DB53"
run_test "ff_nocommit_noff_abort_merging" \
  "SELECT is_merging FROM dolt_merge_status;" "0" "$DB53"

# Persisted --no-commit merge: a refused second merge must not wedge the
# next dolt_commit in that session.
DB54="$DLTEST_TMPDIR/test_merge54.db"; rm -f "$DB54"
echo "CREATE TABLE t(a INT PRIMARY KEY, b INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_add('.'); SELECT dolt_commit('-m','base'); SELECT dolt_branch('feat');" | $DOLTLITE "$DB54" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2,2); SELECT dolt_commit('-am','feat1');" | $DOLTLITE "$DB54/feat" > /dev/null 2>&1
echo "INSERT INTO t VALUES(3,3); SELECT dolt_commit('-am','main1');" | $DOLTLITE "$DB54" > /dev/null 2>&1
echo "SELECT dolt_merge('--no-commit','feat');" | $DOLTLITE "$DB54" > /dev/null 2>&1
REFUSE_OUT=$(cat <<'EOF' | $DOLTLITE "$DB54" 2>&1
SELECT dolt_merge('feat');
SELECT dolt_commit('-m','after-fail');
EOF
)
if echo "$REFUSE_OUT" | grep -q "cannot merge while a merge is in progress"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: nocommit_second_merge_refused\n  got: $REFUSE_OUT"
fi
if echo "$REFUSE_OUT" | grep -q "cannot commit - no transaction is active"; then
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: nocommit_refuse_does_not_wedge_commit\n  got: $REFUSE_OUT"
else
  PASS=$((PASS+1))
fi
if echo "$REFUSE_OUT" | grep -Eq '[0-9a-f]{40}'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: nocommit_refuse_then_commit_hash\n  got: $REFUSE_OUT"
fi

# A refused merge must not roll back earlier autocommit merges in the
# same connection (error-recovery oracle: fan-in with bogus names).
DB55="$DLTEST_TMPDIR/test_merge55.db"; rm -f "$DB55"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(0);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','base');
SELECT dolt_checkout('-b','b1');
INSERT INTO t VALUES(1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','b1');
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b','b2');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','b2');
SELECT dolt_checkout('main');
SELECT dolt_merge('b1');
SELECT dolt_merge('bogus');
SELECT dolt_merge('b2');" | $DOLTLITE "$DB55" > /dev/null 2>&1
run_test "refuse_does_not_undo_prior_merge" "SELECT count(*) FROM t;" "3" "$DB55"

DB56="$DLTEST_TMPDIR/test_merge56.db"; rm -f "$DB56"
echo "CREATE TABLE t(a INT PRIMARY KEY, b INT); CREATE INDEX tb ON t(b); INSERT INTO t VALUES(1,1),(2,2),(3,3),(4,4); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB56" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN d TEXT DEFAULT 'x'; DELETE FROM t WHERE a=2; UPDATE t SET b=30 WHERE a=3; SELECT dolt_commit('-Am','feature');" | $DOLTLITE "$DB56/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN c INT DEFAULT 7; UPDATE t SET c=8 WHERE a=2; DELETE FROM t WHERE a=4; SELECT dolt_commit('-Am','main');" | $DOLTLITE "$DB56" > /dev/null 2>&1
run_test_match "dual_defaults_and_opposite_deletes_merge" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB56"
run_test "dual_defaults_and_opposite_deletes_rows" \
  "SELECT group_concat(a || ':' || b || ':' || c || ':' || d, ',') FROM (SELECT a,b,c,d FROM t ORDER BY a);" \
  "1:1:7:x,3:30:7:x" "$DB56"
run_test "dual_defaults_and_opposite_deletes_index" \
  "SELECT group_concat(a || ':' || b, ',') FROM (SELECT a,b FROM t INDEXED BY tb ORDER BY b);" \
  "1:1,3:30" "$DB56"
run_test "dual_defaults_and_opposite_deletes_clean" \
  "SELECT (SELECT count(*) FROM dolt_conflicts) || ':' || (SELECT count(*) FROM dolt_constraint_violations) || ':' || (SELECT integrity_check FROM pragma_integrity_check);" \
  "0:0:ok" "$DB56"
run_test "dual_defaults_and_opposite_deletes_reopen" \
  "SELECT group_concat(a || ':' || b || ':' || c || ':' || d, ',') FROM (SELECT a,b,c,d FROM t ORDER BY a);" \
  "1:1:7:x,3:30:7:x" "$DB56"

DB57="$DLTEST_TMPDIR/test_merge57.db"; rm -f "$DB57"
echo "CREATE TABLE t(a INT, b INT, v INT, PRIMARY KEY(a,b)); CREATE INDEX tv ON t(v); INSERT INTO t VALUES(1,1,10),(2,2,20),(3,3,30),(4,4,40); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB57" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN d TEXT NOT NULL DEFAULT 9; ALTER TABLE t ADD COLUMN e INT DEFAULT 11; DELETE FROM t WHERE a=2; UPDATE t SET v=31 WHERE a=3; SELECT dolt_commit('-Am','feature');" | $DOLTLITE "$DB57/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN c TEXT NOT NULL DEFAULT 7; ALTER TABLE t ADD COLUMN f TEXT DEFAULT 'y'; DELETE FROM t WHERE a=4; SELECT dolt_commit('-Am','main');" | $DOLTLITE "$DB57" > /dev/null 2>&1
run_test_match "dual_multi_defaults_composite_pk_merge" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB57"
run_test "dual_multi_defaults_composite_pk_rows" \
  "SELECT group_concat(a || ':' || b || ':' || v || ':' || quote(c) || ':' || f || ':' || quote(d) || ':' || e, ',') FROM (SELECT a,b,v,c,f,d,e FROM t ORDER BY a,b);" \
  "1:1:10:'7':y:'9':11,3:3:31:'7':y:'9':11" "$DB57"
run_test "dual_multi_defaults_composite_pk_index" \
  "SELECT group_concat(a || ':' || b || ':' || v, ',') FROM (SELECT a,b,v FROM t INDEXED BY tv ORDER BY v);" \
  "1:1:10,3:3:31" "$DB57"
run_test "dual_multi_defaults_composite_pk_clean" \
  "SELECT (SELECT count(*) FROM dolt_conflicts) || ':' || (SELECT count(*) FROM dolt_constraint_violations) || ':' || (SELECT integrity_check FROM pragma_integrity_check);" \
  "0:0:ok" "$DB57"

DB58="$DLTEST_TMPDIR/test_merge58.db"; rm -f "$DB58"
echo "CREATE TABLE t(a INT PRIMARY KEY, b INT); INSERT INTO t VALUES(1,1),(2,2); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB58" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN d TEXT DEFAULT 'x'; DELETE FROM t WHERE a=2; SELECT dolt_commit('-Am','feature');" | $DOLTLITE "$DB58/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN c INT DEFAULT 7; UPDATE t SET b=20 WHERE a=2; SELECT dolt_commit('-Am','main');" | $DOLTLITE "$DB58" > /dev/null 2>&1
run_test_error_match "dual_defaults_delete_vs_base_edit_conflicts" \
  "SELECT dolt_merge('feature');" "conflict" "$DB58"
run_test "dual_defaults_delete_vs_base_edit_rolls_back" \
  "SELECT a || ':' || b || ':' || c FROM t WHERE a=2;" "2:20:7" "$DB58"
run_test "dual_defaults_delete_vs_base_edit_not_persisted" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB58"

DB59="$DLTEST_TMPDIR/test_merge59.db"; rm -f "$DB59"
echo "CREATE TABLE t(a INT PRIMARY KEY, b INT); INSERT INTO t VALUES(1,1),(2,2),(3,3); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB59" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN c INT DEFAULT 7; UPDATE t SET c=8 WHERE a=2; SELECT dolt_commit('-Am','feature');" | $DOLTLITE "$DB59/feature" > /dev/null 2>&1
echo "DELETE FROM t WHERE a=2; SELECT dolt_commit('-Am','main');" | $DOLTLITE "$DB59" > /dev/null 2>&1
run_test_match "one_sided_default_edit_vs_delete_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB59"
run_test "one_sided_default_edit_vs_delete_rows" \
  "SELECT group_concat(a || ':' || b || ':' || c, ',') FROM (SELECT a,b,c FROM t ORDER BY a);" \
  "1:1:7,3:3:7" "$DB59"
run_test "one_sided_default_edit_vs_delete_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB59"

DB60="$DLTEST_TMPDIR/test_merge60.db"; rm -f "$DB60"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, b INT, gs INT GENERATED ALWAYS AS (b+10) STORED, gv INT GENERATED ALWAYS AS (b*2) VIRTUAL); INSERT INTO t(a,b) VALUES(1,1),(2,2),(3,3); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feature');" | $DOLTLITE "$DB60" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN d INT DEFAULT 9; DELETE FROM t WHERE a=2; SELECT dolt_commit('-Am','feature');" | $DOLTLITE "$DB60/feature" > /dev/null 2>&1
echo "ALTER TABLE t ADD COLUMN c INT DEFAULT 7; UPDATE t SET c=8 WHERE a=2; SELECT dolt_commit('-Am','main');" | $DOLTLITE "$DB60" > /dev/null 2>&1
run_test_match "dual_defaults_after_generated_columns_merge" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB60"
run_test "dual_defaults_after_generated_columns_rows" \
  "SELECT group_concat(a || ':' || b || ':' || gs || ':' || gv || ':' || c || ':' || d, ',') FROM (SELECT a,b,gs,gv,c,d FROM t ORDER BY a);" \
  "1:1:11:2:7:9,3:3:13:6:7:9" "$DB60"
run_test "dual_defaults_after_generated_columns_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB60"

DB61="$DLTEST_TMPDIR/test_merge61.db"; rm -f "$DB61"
$DOLTLITE "$DB61" > /dev/null 2>&1 <<'SQL'
CREATE TABLE groups (id BLOB PRIMARY KEY NOT NULL) STRICT;
CREATE TABLE items (
    id BLOB PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    group_id BLOB NOT NULL,
    parent_item_id BLOB,
    FOREIGN KEY (group_id) REFERENCES groups (id),
    FOREIGN KEY (parent_item_id) REFERENCES items (id)
) STRICT;
CREATE UNIQUE INDEX items_with_parent ON items(group_id, parent_item_id, name)
  WHERE parent_item_id IS NOT NULL;
CREATE UNIQUE INDEX items_without_parent ON items(group_id, name)
  WHERE parent_item_id IS NULL;
SELECT dolt_commit('-A','-m','schema');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
INSERT INTO groups VALUES (x'11'), (x'12');
INSERT INTO items VALUES (x'01','feature',x'11',NULL), (x'02','feature',x'12',NULL);
SELECT dolt_commit('-A','-m','feature row');
SELECT dolt_checkout('main');
INSERT INTO groups VALUES (x'13');
INSERT INTO items VALUES (x'03','main',x'13',NULL);
SELECT dolt_commit('-A','-m','main row');
SELECT dolt_merge('feature');
SQL
run_test "merge_partial_index_null_rows_no_false_violation" \
  "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB61"
run_test "merge_partial_index_null_rows_merged" \
  "SELECT group_concat(hex(id),'|') FROM (SELECT id FROM items ORDER BY id);" \
  "01|02|03" "$DB61"
run_test "merge_partial_index_null_rows_verify_constraints" \
  "SELECT dolt_verify_constraints();" "0" "$DB61"
run_test "merge_partial_index_null_rows_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB61"

DB64="$DLTEST_TMPDIR/test_merge64.db"; rm -f "$DB64"
$DOLTLITE "$DB64" > /dev/null 2>&1 <<'SQL'
CREATE TABLE groups (id BLOB PRIMARY KEY NOT NULL) STRICT;
CREATE TABLE items (
    id BLOB PRIMARY KEY NOT NULL,
    name TEXT NOT NULL,
    group_id BLOB NOT NULL,
    parent_item_id BLOB,
    FOREIGN KEY (group_id) REFERENCES groups (id),
    FOREIGN KEY (parent_item_id) REFERENCES items (id)
) STRICT;
CREATE UNIQUE INDEX items_with_parent ON items(group_id, parent_item_id, name)
  WHERE parent_item_id IS NOT NULL;
SELECT dolt_commit('-A','-m','schema');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
INSERT INTO groups VALUES (x'11');
INSERT INTO items VALUES (x'01','feature',x'11',NULL);
SELECT dolt_commit('-A','-m','feature row');
SELECT dolt_checkout('main');
INSERT INTO groups VALUES (x'13');
INSERT INTO items VALUES (x'03','main',x'13',NULL);
SELECT dolt_commit('-A','-m','main row');
SQL
run_test_match "merge_partial_index_no_violations_in_txn" \
  "BEGIN; SELECT dolt_merge('feature'); SELECT 'CV=' || count(*) FROM dolt_constraint_violations;" \
  "CV=0" "$DB64"

DB62="$DLTEST_TMPDIR/test_merge62.db"; rm -f "$DB62"
$DOLTLITE "$DB62" > /dev/null 2>&1 <<'SQL'
CREATE TABLE items(id INTEGER PRIMARY KEY, grp INT NOT NULL, name TEXT NOT NULL, parent INT);
CREATE UNIQUE INDEX with_parent ON items(grp, parent, name) WHERE parent IS NOT NULL;
CREATE UNIQUE INDEX without_parent ON items(grp, name) WHERE parent IS NULL;
INSERT INTO items VALUES(1,1,'a',NULL),(2,1,'b',1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
INSERT INTO items VALUES(10,2,'x',NULL),(11,2,'y',10);
UPDATE items SET parent=1 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
INSERT INTO items VALUES(20,3,'z',NULL);
UPDATE items SET parent=NULL WHERE id=2;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_partial_index_rows_move_in_and_out" \
  "SELECT group_concat(id || ':' || coalesce(parent,'N'),'|') FROM (SELECT id, parent FROM items ORDER BY id);" \
  "1:1|2:N|10:N|11:10|20:N" "$DB62"
run_test "merge_partial_index_index_matches_scan" \
  "SELECT (SELECT coalesce(group_concat(id),'none') FROM (SELECT id FROM items WHERE parent IS NOT NULL ORDER BY id)) || ' / ' || (SELECT coalesce(group_concat(id),'none') FROM (SELECT id FROM items NOT INDEXED WHERE parent IS NOT NULL ORDER BY id));" \
  "1,11 / 1,11" "$DB62"
run_test_error_match "merge_partial_index_unique_still_enforced_null_arm" \
  "INSERT INTO items VALUES(30,2,'x',NULL);" "UNIQUE constraint failed" "$DB62"
run_test_error_match "merge_partial_index_unique_still_enforced_nonnull_arm" \
  "INSERT INTO items VALUES(31,2,'y',10);" "UNIQUE constraint failed" "$DB62"

DB63="$DLTEST_TMPDIR/test_merge63.db"; rm -f "$DB63"
$DOLTLITE "$DB63" > /dev/null 2>&1 <<'SQL'
CREATE TABLE items(id INTEGER PRIMARY KEY, grp INT NOT NULL, name TEXT NOT NULL, parent INT);
CREATE UNIQUE INDEX with_parent ON items(grp, parent, name) WHERE parent IS NOT NULL;
INSERT INTO items VALUES(1,1,'a',NULL);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','feature');
INSERT INTO items VALUES(10,2,'x',NULL),(11,2,'y',10);
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
INSERT INTO items VALUES(20,3,'z',NULL);
SELECT dolt_commit('-Am','main');
SELECT dolt_cherry_pick('feature');
SQL
run_test "cherry_pick_partial_index_null_rows" \
  "SELECT group_concat(id,'|') FROM (SELECT id FROM items ORDER BY id);" \
  "1|10|11|20" "$DB63"
run_test "cherry_pick_partial_index_verify_constraints" \
  "SELECT dolt_verify_constraints();" "0" "$DB63"

# A verify that errors partway must leave earlier findings in place: the
# clear used to persist before the detectors ran and nothing put it back.
DB66="$DLTEST_TMPDIR/test_merge66.db"; rm -f "$DB66"
$DOLTLITE "$DB66" > /dev/null 2>&1 <<'SQL'
PRAGMA foreign_keys=OFF;
CREATE TABLE parent(id INTEGER PRIMARY KEY);
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INT REFERENCES parent(id));
INSERT INTO child VALUES(1, 99);
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT CHECK(json_extract(v,'$.ok')));
INSERT INTO t VALUES(1,'{"ok":1}');
SELECT dolt_commit('-Am','base');
SELECT dolt_verify_constraints('--all');
PRAGMA ignore_check_constraints=ON;
INSERT INTO t VALUES(2,'not-json');
PRAGMA ignore_check_constraints=OFF;
SQL
run_test "verify_recorded_orphan_before_failed_check" \
  "SELECT count(*) FROM dolt_constraint_violations_child;" "1" "$DB66"
run_test_error_output_match "verify_failed_check_keeps_recorded_orphan" \
  "SELECT dolt_verify_constraints('--all');
   SELECT count(*) FROM dolt_constraint_violations_child;" "^1\$" "$DB66" 'malformed\ JSON'
run_test_error_output_match "verify_failed_default_scope_keeps_recorded_orphan" \
  "SELECT dolt_verify_constraints();
   SELECT count(*) FROM dolt_constraint_violations_child;" "^1\$" "$DB66" 'malformed\ JSON'
run_test "verify_recorded_orphan_survives_failed_checks" \
  "SELECT count(*) FROM dolt_constraint_violations_child;" "1" "$DB66"

# A row that makes CHECK evaluation itself fail: the detector's message
# must reach the caller, not a bare error code.
DB65="$DLTEST_TMPDIR/test_merge65.db"; rm -f "$DB65"
$DOLTLITE "$DB65" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT CHECK(json_extract(v,'$.ok')));
PRAGMA ignore_check_constraints=ON;
INSERT INTO t VALUES(1,'not-json');
PRAGMA ignore_check_constraints=OFF;
SQL
run_test_error_match "verify_constraints_all_reports_detector_error" \
  "SELECT dolt_verify_constraints('--all');" "malformed JSON" "$DB65"
run_test_error_match "verify_constraints_default_reports_detector_error" \
  "SELECT dolt_verify_constraints();" "malformed JSON" "$DB65"

# --force must keep merge-recorded CVs, matching Dolt (not drop them on commit).
DB67="$DLTEST_TMPDIR/test_merge67.db"; rm -f "$DB67"
$DOLTLITE "$DB67" > /dev/null 2>&1 <<'SQL'
CREATE TABLE p(id INTEGER PRIMARY KEY);
CREATE TABLE c(id INTEGER PRIMARY KEY, pid INTEGER, FOREIGN KEY(pid) REFERENCES p(id));
INSERT INTO p VALUES(1);
INSERT INTO c VALUES(10,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO c VALUES(11,1);
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
DELETE FROM c;
DELETE FROM p;
SELECT dolt_commit('-Am','drop p');
SQL
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
SELECT dolt_commit('--force','-m','forced');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='c'),0) || '|' ||
       (SELECT message FROM dolt_log LIMIT 1);" | $DOLTLITE "$DB67" 2>/dev/null | grep '^TX|')
if [ "$TX_OUT" = "TX|1|1|forced" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: force_commit_keeps_fk_cv_same_session\n  expected: TX|1|1|forced\n  got:      $TX_OUT"
fi
run_test "force_commit_keeps_fk_cv_reopen" \
  "SELECT \"table\" || '|' || num_violations FROM dolt_constraint_violations;" \
  "c|1" "$DB67"
run_test "force_commit_keeps_fk_orphan_row" \
  "SELECT id || '|' || pid FROM c;" \
  "11|1" "$DB67"
run_test "force_commit_fk_log_forced" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "forced" "$DB67"
run_test "force_commit_fk_cvs_survive_checkout_roundtrip" \
  "SELECT dolt_checkout('feat'); SELECT dolt_checkout('main');
   SELECT \"table\" || '|' || num_violations FROM dolt_constraint_violations;" \
  "0
0
c|1" "$DB67"

DB68="$DLTEST_TMPDIR/test_merge68.db"; rm -f "$DB68"
dltest_expect_integrity "$DB68" '^non-unique entry in index sqlite_autoindex_t_1$'
$DOLTLITE "$DB68" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'b');
SELECT dolt_commit('-Am','main');
SQL
TX_OUT=$(echo "BEGIN;
SELECT dolt_merge('feat');
SELECT dolt_commit('--force','-m','forced');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='t'),0);" | $DOLTLITE "$DB68" 2>/dev/null | grep '^TX|')
if [ "$TX_OUT" = "TX|1|2" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: force_commit_keeps_unique_cv_same_session\n  expected: TX|1|2\n  got:      $TX_OUT"
fi
run_test "force_commit_keeps_unique_cv_reopen" \
  "SELECT \"table\" || '|' || num_violations FROM dolt_constraint_violations;" \
  "t|2" "$DB68"

# Cell merge that nulls every non-key column must stay readable, including
# through an index and when those columns have defaults.
DB69="$DLTEST_TMPDIR/test_merge69.db"; rm -f "$DB69"
$DOLTLITE "$DB69" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
INSERT INTO t VALUES(1,1,1),(2,4,5);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_all_null_cell_values" \
  "SELECT group_concat(id || ':' || coalesce(a,'N') || ':' || coalesce(b,'N'), ',') FROM (SELECT id, a, b FROM t ORDER BY id);" \
  "1:N:N,2:4:5" "$DB69"
run_test "merge_all_null_cell_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB69"
run_test "merge_all_null_cell_log" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "Merge branch 'feature' into main" "$DB69"

DB70="$DLTEST_TMPDIR/test_merge70.db"; rm -f "$DB70"
$DOLTLITE "$DB70" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
CREATE INDEX ia ON t(a);
INSERT INTO t VALUES(1,1,1),(2,4,5);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_all_null_cell_index" \
  "SELECT id FROM t INDEXED BY ia WHERE a IS NULL;" \
  "1" "$DB70"
run_test "merge_all_null_cell_index_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB70"

DB71="$DLTEST_TMPDIR/test_merge71.db"; rm -f "$DB71"
$DOLTLITE "$DB71" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT DEFAULT 7, b INT DEFAULT 9);
INSERT INTO t VALUES(1,1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_all_null_cell_keeps_explicit_null_over_default" \
  "SELECT coalesce(a,'N') || ':' || coalesce(b,'N') FROM t;" \
  "N:N" "$DB71"
run_test "merge_all_null_cell_default_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB71"

DB72="$DLTEST_TMPDIR/test_merge72.db"; rm -f "$DB72"
$DOLTLITE "$DB72" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(a INT, b INT);
CREATE INDEX ia ON t(a);
INSERT INTO t VALUES(1,1),(4,5);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=NULL WHERE a=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE a=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_all_null_cell_rowid_values" \
  "SELECT group_concat(coalesce(a,'N') || ':' || coalesce(b,'N'), ',') FROM (SELECT a, b FROM t ORDER BY rowid);" \
  "N:N,4:5" "$DB72"
run_test "merge_all_null_cell_rowid_index" \
  "SELECT count(*) FROM t INDEXED BY ia WHERE a IS NULL;" \
  "1" "$DB72"
run_test "merge_all_null_cell_rowid_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB72"

DB73="$DLTEST_TMPDIR/test_merge73.db"; rm -f "$DB73"
$DOLTLITE "$DB73" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
INSERT INTO t VALUES(1,1,1),(2,4,5);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=8 WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_one_null_cell_keeps_other_value" \
  "SELECT group_concat(id || ':' || coalesce(a,'N') || ':' || coalesce(b,'N'), ',') FROM (SELECT id, a, b FROM t ORDER BY id);" \
  "1:N:8,2:4:5" "$DB73"

# Expression UNIQUE keys are part of the merge check.
DB74="$DLTEST_TMPDIR/test_merge74.db"; rm -f "$DB74"
$DOLTLITE "$DB74" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
CREATE UNIQUE INDEX ux ON t(a + 1);
INSERT INTO t VALUES(1,0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
INSERT INTO t VALUES(2,5);
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
INSERT INTO t VALUES(3,5);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_expr_unique_detected" \
  "SELECT dolt_merge('feature');" "constraint violations" "$DB74"
run_test "merge_expr_unique_no_duplicate" \
  "SELECT group_concat(id || ':' || a, ',') FROM (SELECT id, a FROM t ORDER BY id);" \
  "1:0,2:5" "$DB74"
run_test "merge_expr_unique_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB74"
TX74=$(echo "BEGIN;
SELECT dolt_merge('feature');
SELECT 'CV|' || count(*) || '|' ||
       coalesce((SELECT num_violations FROM dolt_constraint_violations),0);
ROLLBACK;" | $DOLTLITE "$DB74" 2>&1 | grep '^CV|')
if [ "$TX74" = "CV|1|2" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: merge_expr_unique_records_both_rows\n  expected: CV|1|2\n  got:      $TX74"
fi

DB75="$DLTEST_TMPDIR/test_merge75.db"; rm -f "$DB75"
$DOLTLITE "$DB75" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT);
CREATE UNIQUE INDEX ux ON t(lower(name));
INSERT INTO t VALUES(1,'A');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
INSERT INTO t VALUES(2,'B');
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
INSERT INTO t VALUES(3,'b');
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_expr_unique_function_detected" \
  "SELECT dolt_merge('feature');" "constraint violations" "$DB75"
run_test "merge_expr_unique_function_no_duplicate" \
  "SELECT group_concat(id || ':' || name, ',') FROM (SELECT id, name FROM t ORDER BY id);" \
  "1:A,2:B" "$DB75"

DB76="$DLTEST_TMPDIR/test_merge76.db"; rm -f "$DB76"
$DOLTLITE "$DB76" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
CREATE UNIQUE INDEX ux ON t(a + 1);
INSERT INTO t VALUES(1,0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
INSERT INTO t VALUES(2,4);
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
INSERT INTO t VALUES(3,NULL);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SELECT dolt_merge('feature');
SQL
run_test_match "merge_expr_unique_distinct_merges" \
  "SELECT count(*) FROM dolt_log WHERE message LIKE 'Merge%';" "^1$" "$DB76"
run_test "merge_expr_unique_distinct_rows" \
  "SELECT group_concat(id || ':' || coalesce(a,'N'), ',') FROM (SELECT id, a FROM t ORDER BY id);" \
  "1:0,2:4,3:N" "$DB76"
run_test "merge_expr_unique_distinct_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB76"

DB77="$DLTEST_TMPDIR/test_merge77.db"; rm -f "$DB77"
$DOLTLITE "$DB77" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INT, a INT, PRIMARY KEY(id)) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(a + 1);
INSERT INTO t VALUES(1,0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
INSERT INTO t VALUES(2,5);
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
INSERT INTO t VALUES(3,5);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_expr_unique_without_rowid_detected" \
  "SELECT dolt_merge('feature');" "constraint violations" "$DB77"
run_test "merge_expr_unique_without_rowid_no_duplicate" \
  "SELECT group_concat(id || ':' || a, ',') FROM (SELECT id, a FROM t ORDER BY id);" \
  "1:0,2:5" "$DB77"
run_test "merge_expr_unique_without_rowid_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB77"

# An untyped column can store 1 and 1.0. SQLite compares them equal, so
# both sides setting those values is not a row conflict. The byte-wise
# change check still keeps a one-sided storage change.
DB78="$DLTEST_TMPDIR/test_merge78.db"; rm -f "$DB78"
$DOLTLITE "$DB78" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1.0 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_untyped_one_and_one_real_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB78"
run_test "merge_untyped_one_and_one_real_value" \
  "SELECT (v=1) || '|' || typeof(v) FROM t;" "1|real" "$DB78"
run_test "merge_untyped_one_and_one_real_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB78"

DB79="$DLTEST_TMPDIR/test_merge79.db"; rm -f "$DB79"
$DOLTLITE "$DB79" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=1.0 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_untyped_one_real_and_one_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB79"
run_test "merge_untyped_one_real_and_one_value" \
  "SELECT (v=1) || '|' || typeof(v) FROM t;" "1|integer" "$DB79"

DB80="$DLTEST_TMPDIR/test_merge80.db"; rm -f "$DB80"
$DOLTLITE "$DB80" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=2 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_untyped_one_and_two_conflicts" \
  "SELECT dolt_merge('feature');" "conflict" "$DB80"
run_test "merge_untyped_one_and_two_kept" \
  "SELECT v FROM t;" "1" "$DB80"

DB81="$DLTEST_TMPDIR/test_merge81.db"; rm -f "$DB81"
$DOLTLITE "$DB81" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v='1' WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_untyped_one_and_text_conflicts" \
  "SELECT dolt_merge('feature');" "conflict" "$DB81"
run_test "merge_untyped_one_and_text_kept" \
  "SELECT typeof(v) FROM t;" "integer" "$DB81"

DB82="$DLTEST_TMPDIR/test_merge82.db"; rm -f "$DB82"
$DOLTLITE "$DB82" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET v=1.0 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_untyped_one_real_onesided_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB82"
run_test "merge_untyped_one_real_onesided_value" \
  "SELECT (v=1) || '|' || typeof(v) FROM t;" "1|real" "$DB82"

DB83="$DLTEST_TMPDIR/test_merge83.db"; rm -f "$DB83"
$DOLTLITE "$DB83" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=9007199254740992 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=9007199254740992.0 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_untyped_exact_real_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB83"
run_test "merge_untyped_exact_real_value" \
  "SELECT v=9007199254740992 FROM t;" "1" "$DB83"

DB84="$DLTEST_TMPDIR/test_merge84.db"; rm -f "$DB84"
$DOLTLITE "$DB84" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=9007199254740993 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=9007199254740993.0 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_untyped_inexact_real_conflicts" \
  "SELECT dolt_merge('feature');" "conflict" "$DB84"
run_test "merge_untyped_inexact_real_kept" \
  "SELECT typeof(v) FROM t;" "integer" "$DB84"

# A UNIQUE index sorts 1 and 1.0 as one key. The index value still
# stores the original record, so the key is added on both sides.
DB85="$DLTEST_TMPDIR/test_merge85.db"; rm -f "$DB85"
$DOLTLITE "$DB85" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v UNIQUE);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1.0 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_unique_one_and_one_real_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB85"
run_test "merge_unique_one_and_one_real_value" \
  "SELECT (v=1) || '|' || typeof(v) FROM t;" "1|real" "$DB85"
run_test "merge_unique_one_and_one_real_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB85"
run_test "merge_unique_one_and_one_real_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB85"
run_test_error_match "merge_unique_one_and_one_real_duplicate" \
  "INSERT INTO t VALUES(2, 1.0);" "UNIQUE constraint failed" "$DB85"

DB86="$DLTEST_TMPDIR/test_merge86.db"; rm -f "$DB86"
$DOLTLITE "$DB86" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v UNIQUE);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=1.0 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_unique_one_real_and_one_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB86"
run_test "merge_unique_one_real_and_one_value" \
  "SELECT (v=1) || '|' || typeof(v) FROM t;" "1|integer" "$DB86"
run_test "merge_unique_one_real_and_one_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB86"

DB87="$DLTEST_TMPDIR/test_merge87.db"; rm -f "$DB87"
$DOLTLITE "$DB87" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v UNIQUE);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=2 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_unique_one_and_two_conflicts" \
  "SELECT dolt_merge('feature');" "conflict" "$DB87"
run_test "merge_unique_one_and_two_kept" \
  "SELECT v FROM t;" "1" "$DB87"

DB88="$DLTEST_TMPDIR/test_merge88.db"; rm -f "$DB88"
$DOLTLITE "$DB88" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v UNIQUE);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v='1' WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_unique_one_and_text_conflicts" \
  "SELECT dolt_merge('feature');" "conflict" "$DB88"
run_test "merge_unique_one_and_text_kept" \
  "SELECT typeof(v) FROM t;" "integer" "$DB88"

DB89="$DLTEST_TMPDIR/test_merge89.db"; rm -f "$DB89"
$DOLTLITE "$DB89" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v UNIQUE);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=9007199254740993 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=9007199254740993.0 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_unique_inexact_real_conflicts" \
  "SELECT dolt_merge('feature');" "conflict" "$DB89"
run_test "merge_unique_inexact_real_kept" \
  "SELECT typeof(v) FROM t;" "integer" "$DB89"

DB90="$DLTEST_TMPDIR/test_merge90.db"; rm -f "$DB90"
$DOLTLITE "$DB90" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
CREATE INDEX t_v ON t(v);
INSERT INTO t VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
UPDATE t SET v=1.0 WHERE id=1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET v=1 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_index_one_and_one_real_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB90"
run_test "merge_index_one_and_one_real_value" \
  "SELECT (v=1) || '|' || typeof(v) FROM t;" "1|real" "$DB90"
run_test "merge_index_one_and_one_real_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB90"
run_test "merge_index_one_and_one_real_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB90"

DB91="$DLTEST_TMPDIR/test_merge91.db"; rm -f "$DB91"
$DOLTLITE "$DB91" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v UNIQUE);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
INSERT INTO t VALUES(1, 1.0);
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
INSERT INTO t VALUES(1, 1);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_unique_insert_one_and_one_real_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB91"
run_test "merge_unique_insert_one_and_one_real_value" \
  "SELECT (v=1) || '|' || typeof(v) FROM t;" "1|real" "$DB91"
run_test "merge_unique_insert_one_and_one_real_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB91"
run_test "merge_unique_insert_one_and_one_real_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB91"

# Partial index predicate must see VIRTUAL columns and the stored columns
# declared after them. A mis-bind used to commit the row outside the index.
DB92="$DLTEST_TMPDIR/test_merge92.db"; rm -f "$DB92"
$DOLTLITE "$DB92" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id TEXT PRIMARY KEY,
  x INT,
  v INT GENERATED ALWAYS AS (x) VIRTUAL
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(x) WHERE v > 0;
INSERT INTO t(id, x) VALUES('a', 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, x) VALUES('b', 5);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, x) VALUES('c', 5);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "partial_virtual_where_autocommit" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB92"
run_test "partial_virtual_where_rows" \
  "SELECT group_concat(id || ':' || x, ',') FROM (SELECT id, x FROM t ORDER BY id);" \
  "a:1,b:5" "$DB92"
run_test "partial_virtual_where_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB92"
$DOLTLITE "$DB92" > "$DLTEST_TMPDIR/test_merge92_txn.out" 2>"$DLTEST_TMPDIR/test_merge92_txn.err" <<'SQL'
.headers off
.mode list
BEGIN;
SELECT dolt_merge('right');
SELECT count(*) FROM dolt_constraint_violations;
SELECT CASE WHEN integrity_check LIKE '%missing%' THEN 'missing' ELSE 'present' END
  FROM pragma_integrity_check;
ROLLBACK;
SQL
TX92=$(grep -E '^[0-9]+$' "$DLTEST_TMPDIR/test_merge92_txn.out" | head -1)
PR92=$(grep -E '^(missing|present)$' "$DLTEST_TMPDIR/test_merge92_txn.out" | head -1)
if [ "$TX92" != "0" ] && [ -n "$TX92" ] && [ "$PR92" = "present" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: partial_virtual_where_txn_index\n  violations=$TX92 integrity=$PR92\n$(cat "$DLTEST_TMPDIR/test_merge92_txn.out" "$DLTEST_TMPDIR/test_merge92_txn.err")"
fi
rm -f "$DLTEST_TMPDIR/test_merge92_txn.out" "$DLTEST_TMPDIR/test_merge92_txn.err"

DB93="$DLTEST_TMPDIR/test_merge93.db"; rm -f "$DB93"
$DOLTLITE "$DB93" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  a INT PRIMARY KEY,
  g INT GENERATED ALWAYS AS (a) VIRTUAL,
  b INT
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(b) WHERE b > 0;
INSERT INTO t(a, b) VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(a, b) VALUES(2, 5);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(a, b) VALUES(3, 5);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "partial_after_virtual_autocommit" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB93"
run_test "partial_after_virtual_rows" \
  "SELECT group_concat(a || ':' || b, ',') FROM (SELECT a, b FROM t ORDER BY a);" \
  "1:0,2:5" "$DB93"
run_test "partial_after_virtual_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB93"

DB94="$DLTEST_TMPDIR/test_merge94.db"; rm -f "$DB94"
$DOLTLITE "$DB94" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  g INT GENERATED ALWAYS AS (id) VIRTUAL,
  b INT
);
CREATE INDEX ix ON t(b) WHERE b > 0;
INSERT INTO t(id, b) VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, b) VALUES(2, 5);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, b) VALUES(3, 7);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_match "partial_rowid_after_virtual_merges" \
  "SELECT dolt_merge('right');" "^[0-9a-f]{40}$" "$DB94"
run_test "partial_rowid_after_virtual_index" \
  "SELECT group_concat(id || ':' || b, ',') FROM (SELECT id, b FROM t INDEXED BY ix WHERE b>0 ORDER BY id);" \
  "2:5,3:7" "$DB94"
run_test "partial_rowid_after_virtual_scan" \
  "SELECT group_concat(id || ':' || b, ',') FROM (SELECT id, b FROM t NOT INDEXED WHERE b>0 ORDER BY id);" \
  "2:5,3:7" "$DB94"
run_test "partial_rowid_after_virtual_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB94"

DB95="$DLTEST_TMPDIR/test_merge95.db"; rm -f "$DB95"
$DOLTLITE "$DB95" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  s INT GENERATED ALWAYS AS (id) STORED,
  b INT
);
CREATE UNIQUE INDEX ux ON t(b) WHERE b > 0;
INSERT INTO t(id, b) VALUES(1, 0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, b) VALUES(2, 5);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, b) VALUES(3, 5);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "partial_after_stored_autocommit" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB95"
run_test "partial_after_stored_rows" \
  "SELECT group_concat(id || ':' || b, ',') FROM (SELECT id, b FROM t ORDER BY id);" \
  "1:0,2:5" "$DB95"
run_test "partial_after_stored_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB95"

# WITHOUT ROWID UNIQUE on a VIRTUAL column must merge distinct keys and
# report a constraint violation for a collision, not a corrupt database.
DB96="$DLTEST_TMPDIR/test_merge96.db"; rm -f "$DB96"
$DOLTLITE "$DB96" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INT PRIMARY KEY,
  n INT,
  g INT GENERATED ALWAYS AS (n) VIRTUAL,
  UNIQUE(g)
) WITHOUT ROWID;
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 11);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_match "worowid_virtual_unique_distinct_merges" \
  "SELECT dolt_merge('right');" "^[0-9a-f]{40}$" "$DB96"
run_test "worowid_virtual_unique_distinct_rows" \
  "SELECT group_concat(id || ':' || n || ':' || g, ',') FROM (SELECT id, n, g FROM t ORDER BY id);" \
  "1:1:1,2:10:10,3:11:11" "$DB96"
run_test "worowid_virtual_unique_distinct_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB96"

DB97="$DLTEST_TMPDIR/test_merge97.db"; rm -f "$DB97"
$DOLTLITE "$DB97" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INT PRIMARY KEY,
  n INT,
  g INT GENERATED ALWAYS AS (n) VIRTUAL
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(g);
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 10);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "worowid_virtual_unique_collision_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB97"
run_test "worowid_virtual_unique_collision_rows" \
  "SELECT group_concat(id || ':' || n || ':' || g, ',') FROM (SELECT id, n, g FROM t ORDER BY id);" \
  "1:1:1,2:10:10" "$DB97"
run_test "worowid_virtual_unique_collision_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB97"
$DOLTLITE "$DB97" > "$DLTEST_TMPDIR/test_merge97_txn.out" 2>"$DLTEST_TMPDIR/test_merge97_txn.err" <<'SQL'
.headers off
.mode list
BEGIN;
SELECT dolt_merge('right');
SELECT count(*) FROM dolt_constraint_violations;
SELECT CASE WHEN integrity_check LIKE '%missing%' OR integrity_check LIKE '%malformed%'
            THEN 'bad' ELSE 'present' END
  FROM pragma_integrity_check;
ROLLBACK;
SQL
TX97=$(grep -E '^[0-9]+$' "$DLTEST_TMPDIR/test_merge97_txn.out" | head -1)
PR97=$(grep -E '^(bad|present)$' "$DLTEST_TMPDIR/test_merge97_txn.out" | head -1)
if [ -n "$TX97" ] && [ "$TX97" != "0" ] && [ "$PR97" = "present" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: worowid_virtual_unique_collision_txn\n  violations=$TX97 integrity=$PR97\n$(cat "$DLTEST_TMPDIR/test_merge97_txn.out" "$DLTEST_TMPDIR/test_merge97_txn.err")"
fi
rm -f "$DLTEST_TMPDIR/test_merge97_txn.out" "$DLTEST_TMPDIR/test_merge97_txn.err"

DB98="$DLTEST_TMPDIR/test_merge98.db"; rm -f "$DB98"
$DOLTLITE "$DB98" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  n INT,
  g INT GENERATED ALWAYS AS (n) VIRTUAL,
  UNIQUE(g)
);
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 10);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "rowid_virtual_unique_collision_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB98"
run_test "rowid_virtual_unique_collision_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB98"

DB99="$DLTEST_TMPDIR/test_merge99.db"; rm -f "$DB99"
$DOLTLITE "$DB99" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INT PRIMARY KEY,
  n INT,
  g INT GENERATED ALWAYS AS (n) STORED,
  UNIQUE(g)
) WITHOUT ROWID;
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 10);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "worowid_stored_unique_collision_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB99"
run_test "worowid_stored_unique_collision_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB99"

# A VIRTUAL unique key that reads an earlier VIRTUAL column must be
# written into the index. Binding that column as NULL left the merged
# row out of the index while the table still showed the right value.
DB100="$DLTEST_TMPDIR/test_merge100.db"; rm -f "$DB100"
$DOLTLITE "$DB100" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INT PRIMARY KEY,
  n INT,
  doubled INT GENERATED ALWAYS AS (n * 2) VIRTUAL,
  key_value INT GENERATED ALWAYS AS (doubled + 1) VIRTUAL,
  UNIQUE(key_value)
) WITHOUT ROWID;
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','main');
SELECT dolt_checkout('feature');
INSERT INTO t(id, n) VALUES(3, 11);
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
SQL
run_test_match "chained_virtual_unique_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB100"
run_test "chained_virtual_unique_rows" \
  "SELECT group_concat(id || ':' || n || ':' || doubled || ':' || key_value, ',') FROM (SELECT id, n, doubled, key_value FROM t ORDER BY id);" \
  "1:1:2:3,2:10:20:21,3:11:22:23" "$DB100"
run_test "chained_virtual_unique_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB100"
run_test "chained_virtual_unique_index" \
  "SELECT group_concat(id, ',') FROM (SELECT id FROM t INDEXED BY sqlite_autoindex_t_2 WHERE key_value IN (3,21,23) ORDER BY id);" \
  "1,2,3" "$DB100"

# An expression unique index that reads a VIRTUAL column has to reject
# two rows with the same expression value. The primary key is first here,
# so record order matches table order.
DB102="$DLTEST_TMPDIR/test_merge102.db"; rm -f "$DB102"
$DOLTLITE "$DB102" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  id INT PRIMARY KEY,
  n INT,
  g INT GENERATED ALWAYS AS (n) VIRTUAL
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(g + 0);
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 10);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "worowid_virtual_expr_unique_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB102"
run_test "worowid_virtual_expr_unique_rows" \
  "SELECT group_concat(id || ':' || n || ':' || (g+0), ',') FROM (SELECT id, n, g FROM t ORDER BY id);" \
  "1:1:1,2:10:10" "$DB102"
run_test "worowid_virtual_expr_unique_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB102"
run_test "worowid_virtual_expr_unique_seek" \
  "SELECT group_concat(id, ',') FROM (SELECT id FROM t INDEXED BY ux WHERE g+0=10 ORDER BY id);" \
  "2" "$DB102"

# The same expression index when the primary key is not the first column.
# The WITHOUT ROWID record stores the key column first. Binding by storage
# order read id as n, stored the wrong index key, and committed both rows.
DB103="$DLTEST_TMPDIR/test_merge103.db"; rm -f "$DB103"
$DOLTLITE "$DB103" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  n INT,
  id INT PRIMARY KEY,
  g INT GENERATED ALWAYS AS (n) VIRTUAL
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(g + 0);
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 10);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "worowid_virtual_expr_pk_later_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB103"
run_test "worowid_virtual_expr_pk_later_rows" \
  "SELECT group_concat(id || ':' || n, ',') FROM (SELECT id, n FROM t ORDER BY id);" \
  "1:1,2:10" "$DB103"
run_test "worowid_virtual_expr_pk_later_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB103"

DB104="$DLTEST_TMPDIR/test_merge104.db"; rm -f "$DB104"
$DOLTLITE "$DB104" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  n INT,
  id INT PRIMARY KEY,
  g INT GENERATED ALWAYS AS (n) VIRTUAL
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(g + 0);
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 11);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_match "worowid_virtual_expr_pk_later_distinct_merges" \
  "SELECT dolt_merge('right');" "^[0-9a-f]{40}$" "$DB104"
run_test "worowid_virtual_expr_pk_later_distinct_rows" \
  "SELECT group_concat(id || ':' || (g+0), ',') FROM (SELECT id, g FROM t ORDER BY id);" \
  "1:1,2:10,3:11" "$DB104"
run_test "worowid_virtual_expr_pk_later_distinct_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB104"
run_test "worowid_virtual_expr_pk_later_distinct_seek" \
  "SELECT group_concat(id, ',') FROM (SELECT id FROM t INDEXED BY ux WHERE g+0 IN (10,11) ORDER BY id);" \
  "2,3" "$DB104"

# A stored-column expression has the same record layout. n+0 must collide
# when the primary key is not the leading column.
DB105="$DLTEST_TMPDIR/test_merge105.db"; rm -f "$DB105"
$DOLTLITE "$DB105" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(
  n INT,
  id INT PRIMARY KEY
) WITHOUT ROWID;
CREATE UNIQUE INDEX ux ON t(n + 0);
INSERT INTO t(id, n) VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('right');
INSERT INTO t(id, n) VALUES(2, 10);
SELECT dolt_commit('-Am','left');
SELECT dolt_checkout('right');
INSERT INTO t(id, n) VALUES(3, 10);
SELECT dolt_commit('-Am','right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "worowid_stored_expr_pk_later_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB105"
run_test "worowid_stored_expr_pk_later_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB105"

$DOLTLITE "$DB103" > "$DLTEST_TMPDIR/test_merge103_txn.out" 2>"$DLTEST_TMPDIR/test_merge103_txn.err" <<'SQL'
.headers off
.mode list
BEGIN;
SELECT dolt_merge('right');
SELECT 'TX|' ||
       (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE "table"='t'),0) || '|' ||
       COALESCE((SELECT group_concat(id, ',') FROM (SELECT id FROM dolt_constraint_violations_t ORDER BY id)),'') || '|' ||
       COALESCE((SELECT group_concat(id, ',') FROM (SELECT id FROM t INDEXED BY ux WHERE g+0=10 ORDER BY id)),'') || '|' ||
       CASE WHEN (SELECT group_concat(integrity_check, ' ') FROM pragma_integrity_check)
                 LIKE '%missing%'
             OR (SELECT group_concat(integrity_check, ' ') FROM pragma_integrity_check)
                 LIKE '%malformed%'
            THEN 'bad' ELSE 'indexed' END;
ROLLBACK;
SQL
TX103=$(grep -E '^TX\|' "$DLTEST_TMPDIR/test_merge103_txn.out" | head -1)
if [ "$TX103" = "TX|1|2|2,3|2,3|indexed" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: worowid_virtual_expr_pk_later_txn\n  got=$TX103\n$(cat "$DLTEST_TMPDIR/test_merge103_txn.out" "$DLTEST_TMPDIR/test_merge103_txn.err")"
fi
rm -f "$DLTEST_TMPDIR/test_merge103_txn.out" "$DLTEST_TMPDIR/test_merge103_txn.err"

# One side changes a column to TEXT. The other side's integer must be
# stored as text, or integrity_check reports a numeric value.
DB101="$DLTEST_TMPDIR/test_merge101.db"; rm -f "$DB101"
$DOLTLITE "$DB101" > /dev/null 2>&1 <<'SQL'
PRAGMA foreign_keys=ON;
CREATE TABLE p(id INTEGER PRIMARY KEY);
CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id));
INSERT INTO p VALUES (1);
INSERT INTO c VALUES (1, 1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('right');
CREATE TABLE p2(id TEXT PRIMARY KEY);
INSERT INTO p2 SELECT CAST(id AS TEXT) FROM p;
DROP TABLE c;
DROP TABLE p;
ALTER TABLE p2 RENAME TO p;
CREATE TABLE c(id INTEGER PRIMARY KEY, pid TEXT REFERENCES p(id));
INSERT INTO c VALUES (1, '1');
SELECT dolt_commit('-Am', 'left-text');
SELECT dolt_checkout('right');
INSERT INTO c VALUES (2, 1);
SELECT dolt_commit('-Am', 'right-child');
SELECT dolt_checkout('main');
SELECT dolt_merge('right');
SQL
run_test "text_affinity_merge_types" \
  "SELECT id || '|' || pid || '|' || typeof(pid) FROM c ORDER BY id;" \
  "1|1|text
2|1|text" "$DB101"
run_test "text_affinity_merge_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB101"
run_test "text_affinity_merge_no_violations" \
  "SELECT count(*) FROM dolt_constraint_violations;" "0" "$DB101"

# A generated column before the parent key must not lend that key its
# collation. BINARY 'a' does not match the remaining parent 'A'.
DB102="$DLTEST_TMPDIR/test_merge102.db"; rm -f "$DB102"
$DOLTLITE "$DB102" > /dev/null 2>&1 <<'SQL'
PRAGMA foreign_keys=ON;
CREATE TABLE p(
  g TEXT COLLATE NOCASE GENERATED ALWAYS AS (code) VIRTUAL,
  code TEXT UNIQUE,
  id INTEGER PRIMARY KEY
);
CREATE TABLE c(
  id INTEGER PRIMARY KEY,
  code TEXT REFERENCES p(code)
);
INSERT INTO p(id, code) VALUES (1, 'A'), (2, 'a');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('right');
DELETE FROM p WHERE code = 'a';
SELECT dolt_commit('-Am', 'left');
SELECT dolt_checkout('right');
INSERT INTO c(id, code) VALUES (1, 'a');
SELECT dolt_commit('-Am', 'right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "fk_virtual_nocase_before_key_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB102"
run_test "fk_virtual_nocase_before_key_parent" \
  "SELECT group_concat(id || ':' || code, ',') FROM (SELECT id, code FROM p ORDER BY id);" \
  "1:A" "$DB102"
run_test "fk_virtual_nocase_before_key_child" \
  "SELECT count(*) FROM c;" "0" "$DB102"
run_test "fk_virtual_nocase_before_key_check" \
  "SELECT count(*) FROM pragma_foreign_key_check;" "0" "$DB102"

DB103="$DLTEST_TMPDIR/test_merge103.db"; rm -f "$DB103"
$DOLTLITE "$DB103" > /dev/null 2>&1 <<'SQL'
PRAGMA foreign_keys=ON;
CREATE TABLE p(
  g TEXT COLLATE NOCASE GENERATED ALWAYS AS (code) STORED,
  code TEXT UNIQUE,
  id INTEGER PRIMARY KEY
);
CREATE TABLE c(
  id INTEGER PRIMARY KEY,
  code TEXT REFERENCES p(code)
);
INSERT INTO p(id, code) VALUES (1, 'A'), (2, 'a');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('right');
DELETE FROM p WHERE code = 'a';
SELECT dolt_commit('-Am', 'left');
SELECT dolt_checkout('right');
INSERT INTO c(id, code) VALUES (1, 'a');
SELECT dolt_commit('-Am', 'right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "fk_stored_nocase_before_key_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB103"
run_test "fk_stored_nocase_before_key_parent" \
  "SELECT group_concat(id || ':' || code, ',') FROM (SELECT id, code FROM p ORDER BY id);" \
  "1:A" "$DB103"
run_test "fk_stored_nocase_before_key_check" \
  "SELECT count(*) FROM pragma_foreign_key_check;" "0" "$DB103"

# The same generated column after the key still reports the violation.
DB104="$DLTEST_TMPDIR/test_merge104.db"; rm -f "$DB104"
$DOLTLITE "$DB104" > /dev/null 2>&1 <<'SQL'
PRAGMA foreign_keys=ON;
CREATE TABLE p(
  code TEXT UNIQUE,
  g TEXT COLLATE NOCASE GENERATED ALWAYS AS (code) VIRTUAL,
  id INTEGER PRIMARY KEY
);
CREATE TABLE c(
  id INTEGER PRIMARY KEY,
  code TEXT REFERENCES p(code)
);
INSERT INTO p(id, code) VALUES (1, 'A'), (2, 'a');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('right');
DELETE FROM p WHERE code = 'a';
SELECT dolt_commit('-Am', 'left');
SELECT dolt_checkout('right');
INSERT INTO c(id, code) VALUES (1, 'a');
SELECT dolt_commit('-Am', 'right');
SELECT dolt_checkout('main');
SQL
run_test_error_match "fk_virtual_nocase_after_key_rolls_back" \
  "SELECT dolt_merge('right');" "constraint violations|rolled back" "$DB104"
run_test "fk_virtual_nocase_after_key_check" \
  "SELECT count(*) FROM pragma_foreign_key_check;" "0" "$DB104"

# A leading generated column with no collation must not hide the parent
# key's own NOCASE. Child 'a' matches parent 'A'.
DB105="$DLTEST_TMPDIR/test_merge105.db"; rm -f "$DB105"
$DOLTLITE "$DB105" > /dev/null 2>&1 <<'SQL'
PRAGMA foreign_keys=ON;
CREATE TABLE p(
  g TEXT GENERATED ALWAYS AS (code) VIRTUAL,
  code TEXT COLLATE NOCASE UNIQUE,
  id INTEGER PRIMARY KEY
);
CREATE TABLE c(
  id INTEGER PRIMARY KEY,
  code TEXT REFERENCES p(code)
);
INSERT INTO p(id, code) VALUES (1, 'A');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('right');
INSERT INTO p(id, code) VALUES (2, 'B');
SELECT dolt_commit('-Am', 'left');
SELECT dolt_checkout('right');
INSERT INTO c(id, code) VALUES (1, 'a');
SELECT dolt_commit('-Am', 'right');
SELECT dolt_checkout('main');
SQL
run_test_match "fk_parent_nocase_with_leading_generated_merges" \
  "SELECT dolt_merge('right');" "^[0-9a-f]{40}$" "$DB105"
run_test "fk_parent_nocase_with_leading_generated_rows" \
  "SELECT (SELECT group_concat(id || ':' || code, ',') FROM (SELECT id, code FROM p ORDER BY id)) || '|' || (SELECT group_concat(id || ':' || code, ',') FROM (SELECT id, code FROM c ORDER BY id));" \
  "1:A,2:B|1:a" "$DB105"
run_test "fk_parent_nocase_with_leading_generated_check" \
  "SELECT count(*) FROM pragma_foreign_key_check;" "0" "$DB105"

$DOLTLITE "$DB102" > "$DLTEST_TMPDIR/test_merge102_txn.out" 2>"$DLTEST_TMPDIR/test_merge102_txn.err" <<'SQL'
.headers off
.mode list
BEGIN;
SELECT dolt_merge('right');
SELECT 'TX|' ||
       (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE "table"='c'),0) || '|' ||
       COALESCE((SELECT id || ':' || code || ':' || violation_type FROM dolt_constraint_violations_c),'') || '|' ||
       (SELECT count(*) FROM pragma_foreign_key_check);
ROLLBACK;
SQL
TX102=$(grep -E '^TX\|' "$DLTEST_TMPDIR/test_merge102_txn.out" | head -1)
if [ "$TX102" = "TX|1|1|1:a:foreign key|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: fk_virtual_nocase_before_key_txn\n  got=$TX102\n$(cat "$DLTEST_TMPDIR/test_merge102_txn.out" "$DLTEST_TMPDIR/test_merge102_txn.err")"
fi
rm -f "$DLTEST_TMPDIR/test_merge102_txn.out" "$DLTEST_TMPDIR/test_merge102_txn.err"

# ADD COLUMN on one side and a REAL insert on the other. The secondary
# index payload must keep the primary key; a covering read used to return NULL.
DB106="$DLTEST_TMPDIR/test_merge106.db"; rm -f "$DB106"
$DOLTLITE "$DB106" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id TEXT PRIMARY KEY, c1);
CREATE INDEX i2 ON t(c1);
INSERT INTO t VALUES('k0', 5);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t ADD COLUMN n INT DEFAULT 0;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('f');
INSERT INTO t VALUES('k6', 1.0);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_real_index_pk_merges" \
  "SELECT dolt_merge('f');" "^[0-9a-f]{40}$" "$DB106"
run_test "merge_real_index_pk_lookup" \
  "SELECT quote(id) || ':' || quote(c1) FROM t WHERE c1=1.0;" \
  "'k6':1.0" "$DB106"
run_test "merge_real_index_pk_indexed" \
  "SELECT group_concat(quote(id), ',') FROM (SELECT id FROM t INDEXED BY i2 WHERE c1 IS NOT NULL ORDER BY c1);" \
  "'k6','k0'" "$DB106"
run_test "merge_real_index_pk_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB106"

DB107="$DLTEST_TMPDIR/test_merge107.db"; rm -f "$DB107"
$DOLTLITE "$DB107" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INT PRIMARY KEY, c1);
CREATE INDEX i2 ON t(c1);
INSERT INTO t VALUES(1, 5);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t ADD COLUMN n INT DEFAULT 0;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(6, 1.0);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_int_pk_real_index_merges" \
  "SELECT dolt_merge('f');" "^[0-9a-f]{40}$" "$DB107"
run_test "merge_int_pk_real_index_row" \
  "SELECT id || ':' || c1 FROM t WHERE c1=1.0;" \
  "6:1.0" "$DB107"
run_test "merge_int_pk_real_index_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB107"

DB108="$DLTEST_TMPDIR/test_merge108.db"; rm -f "$DB108"
$DOLTLITE "$DB108" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id TEXT PRIMARY KEY, c1 TEXT COLLATE NOCASE) WITHOUT ROWID;
CREATE INDEX i2 ON t(c1);
INSERT INTO t VALUES('k0', 'aa');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t ADD COLUMN n INT DEFAULT 0;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('f');
INSERT INTO t VALUES('k6', 'Ab');
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_nocase_index_pk_merges" \
  "SELECT dolt_merge('f');" "^[0-9a-f]{40}$" "$DB108"
run_test "merge_nocase_index_pk_lookup" \
  "SELECT id FROM t WHERE c1='ab';" \
  "k6" "$DB108"
run_test "merge_nocase_index_pk_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB108"

# An encoded trailing NULL stays NULL when another column merges. A column
# that was never stored still reads its declared default.
DB109="$DLTEST_TMPDIR/test_merge109.db"; rm -f "$DB109"
$DOLTLITE "$DB109" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT DEFAULT 7);
CREATE INDEX ib ON t(b);
INSERT INTO t VALUES (1,1,7),(2,3,7);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=2 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_trailing_null_keeps_null_over_default" \
  "SELECT group_concat(id || ':' || coalesce(a,'N') || ':' || coalesce(b,'N'), ',') FROM (SELECT id, a, b FROM t ORDER BY id);" \
  "1:2:N,2:3:7" "$DB109"
run_test "merge_trailing_null_index" \
  "SELECT id FROM t INDEXED BY ib WHERE b IS NULL;" \
  "1" "$DB109"
run_test "merge_trailing_null_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB109"
run_test "merge_trailing_null_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB109"

DB110="$DLTEST_TMPDIR/test_merge110.db"; rm -f "$DB110"
$DOLTLITE "$DB110" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b TEXT DEFAULT 'zz');
INSERT INTO t VALUES (1,1,'zz');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=2 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_trailing_null_text_default" \
  "SELECT a || ':' || coalesce(b,'N') FROM t;" \
  "2:N" "$DB110"
run_test "merge_trailing_null_text_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB110"

DB111="$DLTEST_TMPDIR/test_merge111.db"; rm -f "$DB111"
$DOLTLITE "$DB111" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT DEFAULT 7) WITHOUT ROWID;
INSERT INTO t VALUES (1,1,7);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=2 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_trailing_null_without_rowid" \
  "SELECT id || ':' || a || ':' || coalesce(b,'N') FROM t;" \
  "1:2:N" "$DB111"
run_test "merge_trailing_null_without_rowid_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB111"

DB112="$DLTEST_TMPDIR/test_merge112.db"; rm -f "$DB112"
$DOLTLITE "$DB112" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=2 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_add_column_explicit_null" \
  "SELECT id || ':' || a || ':' || coalesce(b,'N') FROM t;" \
  "1:2:N" "$DB112"
run_test "merge_add_column_explicit_null_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB112"
run_test "merge_add_column_explicit_null_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB112"

DB113="$DLTEST_TMPDIR/test_merge113.db"; rm -f "$DB113"
$DOLTLITE "$DB113" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET a=2 WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_add_column_explicit_null_from_other" \
  "SELECT id || ':' || a || ':' || coalesce(b,'N') FROM t;" \
  "1:2:N" "$DB113"

DB114="$DLTEST_TMPDIR/test_merge114.db"; rm -f "$DB114"
$DOLTLITE "$DB114" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT DEFAULT 7, c INT);
INSERT INTO t(id,a,b,c) VALUES (1,1,7,4);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=2 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_nontrailing_null_stays_null" \
  "SELECT id || ':' || a || ':' || coalesce(b,'N') || ':' || c FROM t;" \
  "1:2:N:4" "$DB114"

DB115="$DLTEST_TMPDIR/test_merge115.db"; rm -f "$DB115"
$DOLTLITE "$DB115" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
UPDATE t SET a=2 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_add_column_unstored_keeps_default" \
  "SELECT id || ':' || a || ':' || coalesce(b,'N') FROM t;" \
  "1:2:7" "$DB115"
run_test "merge_add_column_unstored_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB115"

# A column added on both sides starts at its default for existing rows.
DB116="$DLTEST_TMPDIR/test_merge116.db"; rm -f "$DB116"
$DOLTLITE "$DB116" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=9 WHERE id=1;
SELECT dolt_commit('-Am','main');
SQL
run_test_error_match "merge_dual_add_null_vs_value" \
  "SELECT dolt_merge('feature');" "conflict" "$DB116"
run_test "merge_dual_add_null_vs_value_kept" \
  "SELECT id || ':' || a || ':' || coalesce(b,'N') FROM t;" "1:1:9" "$DB116"
run_test "merge_dual_add_null_vs_value_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB116"
run_test "merge_dual_add_null_vs_value_schema" \
  "SELECT count(*) FROM dolt_schema_conflicts;" "0" "$DB116"
$DOLTLITE "$DB116" > "$DLTEST_TMPDIR/test_merge116_txn.out" 2>"$DLTEST_TMPDIR/test_merge116_txn.err" <<'SQL'
.headers off
.mode list
BEGIN;
SELECT dolt_merge('feature');
SELECT 'N|' || count(*) FROM dolt_conflicts_t;
SELECT 'SC|' || count(*) FROM dolt_schema_conflicts;
ROLLBACK;
SQL
N116=$(grep -E '^N\|' "$DLTEST_TMPDIR/test_merge116_txn.out" | head -1)
SC116=$(grep -E '^SC\|' "$DLTEST_TMPDIR/test_merge116_txn.out" | head -1)
if [ "$N116" = "N|1" ] && [ "$SC116" = "SC|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: merge_dual_add_null_vs_value_txn\n  rows=$N116 schema=$SC116\n$(cat "$DLTEST_TMPDIR/test_merge116_txn.out" "$DLTEST_TMPDIR/test_merge116_txn.err")"
fi
rm -f "$DLTEST_TMPDIR/test_merge116_txn.out" "$DLTEST_TMPDIR/test_merge116_txn.err"

DB117="$DLTEST_TMPDIR/test_merge117.db"; rm -f "$DB117"
$DOLTLITE "$DB117" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
SELECT dolt_commit('-Am','main');
SQL
run_test_match "merge_dual_add_null_vs_default" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB117"
run_test "merge_dual_add_null_vs_default_kept" \
  "SELECT coalesce(b,'N') FROM t;" "N" "$DB117"
run_test "merge_dual_add_null_vs_default_schema" \
  "SELECT count(*) FROM dolt_schema_conflicts;" "0" "$DB117"

DB118="$DLTEST_TMPDIR/test_merge118.db"; rm -f "$DB118"
$DOLTLITE "$DB118" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=9 WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=9 WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_dual_add_same_value" \
  "SELECT coalesce(b,'N') FROM t;" "9" "$DB118"
run_test "merge_dual_add_same_value_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB118"
run_test "merge_dual_add_same_value_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB118"

DB119="$DLTEST_TMPDIR/test_merge119.db"; rm -f "$DB119"
$DOLTLITE "$DB119" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_dual_add_both_null" \
  "SELECT coalesce(b,'N') FROM t;" "N" "$DB119"
run_test "merge_dual_add_both_null_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB119"

DB120="$DLTEST_TMPDIR/test_merge120.db"; rm -f "$DB120"
$DOLTLITE "$DB120" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT;
UPDATE t SET b=5 WHERE id=1;
SELECT dolt_commit('-Am','main');
SQL
run_test_match "merge_dual_add_value_vs_omit" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB120"
run_test "merge_dual_add_value_vs_omit_kept" \
  "SELECT coalesce(b,'N') FROM t;" "5" "$DB120"

DB121="$DLTEST_TMPDIR/test_merge121.db"; rm -f "$DB121"
$DOLTLITE "$DB121" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('feature');
SQL
run_test "merge_dual_add_null_vs_omit" \
  "SELECT coalesce(b,'N') FROM t;" "N" "$DB121"
run_test "merge_dual_add_null_vs_omit_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB121"

DB122="$DLTEST_TMPDIR/test_merge122.db"; rm -f "$DB122"
$DOLTLITE "$DB122" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INT PRIMARY KEY, a INT) WITHOUT ROWID;
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=NULL WHERE id=1;
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b INT DEFAULT 7;
UPDATE t SET b=9 WHERE id=1;
SELECT dolt_commit('-Am','main');
SQL
run_test_error_match "merge_dual_add_null_vs_value_without_rowid" \
  "SELECT dolt_merge('feature');" "conflict" "$DB122"
run_test "merge_dual_add_null_vs_value_without_rowid_kept" \
  "SELECT coalesce(b,'N') FROM t;" "9" "$DB122"

DB_VOLATILE_DEFAULT="$DLTEST_TMPDIR/test_merge_volatile_default.db"
rm -f "$DB_VOLATILE_DEFAULT"
$DOLTLITE "$DB_VOLATILE_DEFAULT" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
DELETE FROM t;
ALTER TABLE t ADD COLUMN b INT DEFAULT (random() IS NOT NULL);
INSERT INTO t VALUES (1,1,1);
SELECT dolt_commit('-Am','main');
SELECT dolt_checkout('feature');
DELETE FROM t;
ALTER TABLE t ADD COLUMN b INT DEFAULT (random() IS NOT NULL);
INSERT INTO t VALUES (1,1,2);
SELECT dolt_commit('-Am','feature');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_dual_add_volatile_default_conflict" \
  "SELECT dolt_merge('feature');" "conflict" "$DB_VOLATILE_DEFAULT"
run_test "merge_dual_add_volatile_default_kept" \
  "SELECT b FROM t;" "1" "$DB_VOLATILE_DEFAULT"
rm -f "$DB_VOLATILE_DEFAULT"

# An idle "Already up to date" merge must drop the graph lock before it
# returns. A peer write is the proof: the merging session stays open and
# does not run another statement.
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) ;;
  *)
    UPTODATE_DIR=$(mktemp -d "$DLTEST_TMPDIR/merge-uptodate-lock.XXXXXX")
    DBU="$UPTODATE_DIR/db.db"
    UPTODATE_PID=""
    uptodate_stop() {
      if [ -n "$UPTODATE_PID" ]; then
        printf '%s\n' '.quit' >&3 2>/dev/null || true
        exec 3>&- 2>/dev/null || true
        wait "$UPTODATE_PID" 2>/dev/null || true
        UPTODATE_PID=""
      fi
    }
    uptodate_wait() {
      local marker="$1"
      local i
      for i in $(seq 1 50); do
        if grep -q "$marker" "$UPTODATE_DIR/a.out" 2>/dev/null; then
          return 0
        fi
        sleep 0.1
      done
      dltest_fail "uptodate_wait_$marker" "  output:\n$(cat "$UPTODATE_DIR/a.out" 2>/dev/null)"
      return 1
    }
    uptodate_start() {
      rm -f "$UPTODATE_DIR/a.fifo" "$UPTODATE_DIR/a.out"
      mkfifo "$UPTODATE_DIR/a.fifo"
      "$DOLTLITE" "$DBU" <"$UPTODATE_DIR/a.fifo" >"$UPTODATE_DIR/a.out" 2>&1 &
      UPTODATE_PID=$!
      exec 3>"$UPTODATE_DIR/a.fifo"
    }
    uptodate_peer() {
      local name="$1"
      local id="$2"
      local out
      out=$("$DOLTLITE" "$DBU" ".timeout 2000" \
        "INSERT INTO t VALUES($id); SELECT 'peer $id ok';" 2>&1 || true)
      if printf '%s\n' "$out" | grep -q "peer $id ok" \
         && ! printf '%s\n' "$out" | grep -q "locked"; then
        dltest_pass
      else
        dltest_fail "$name" "  got: $out"
      fi
    }

    "$DOLTLITE" "$DBU" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(0);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('b');
SQL
    uptodate_start
    printf '%s\n' "SELECT dolt_merge('b');" ".shell echo merge_b_done" >&3
    if uptodate_wait merge_b_done; then
      dltest_assert_match "uptodate_same_commit_result" \
        "$(cat "$UPTODATE_DIR/a.out")" "Already up to date"
      uptodate_peer "uptodate_same_commit_peer" 1
    fi
    printf '%s\n' "SELECT dolt_merge('HEAD');" ".shell echo merge_head_done" >&3
    if uptodate_wait merge_head_done; then
      uptodate_peer "uptodate_head_peer" 2
    fi
    uptodate_stop

    "$DOLTLITE" "$DBU" "SELECT dolt_commit('-Am','peers');" >/dev/null 2>&1
    uptodate_start
    printf '%s\n' "SELECT dolt_merge('b');" ".shell echo merge_ancestor_done" >&3
    if uptodate_wait merge_ancestor_done; then
      dltest_assert_match "uptodate_ancestor_result" \
        "$(cat "$UPTODATE_DIR/a.out")" "Already up to date"
      uptodate_peer "uptodate_ancestor_peer" 3
    fi
    uptodate_stop

    uptodate_start
    printf '%s\n' "BEGIN;" "SELECT dolt_merge('HEAD');" ".shell echo begin_merge_done" >&3
    if uptodate_wait begin_merge_done; then
      held=$("$DOLTLITE" "$DBU" ".timeout 2000" \
        "INSERT INTO t VALUES(4); SELECT 'peer 4 ok';" 2>&1 || true)
      dltest_assert_match "uptodate_open_txn_keeps_lock" "$held" "locked"
    fi
    printf '%s\n' "ROLLBACK;" ".shell echo rollback_done" >&3
    if uptodate_wait rollback_done; then
      uptodate_peer "uptodate_after_rollback_peer" 5
    fi
    uptodate_stop
    rm -rf "$UPTODATE_DIR"
    ;;
esac

DB_DFLT1="$DLTEST_TMPDIR/test_merge_dflt1.db"; rm -f "$DB_DFLT1"
$DOLTLITE "$DB_DFLT1" >/dev/null 2>&1 <<'SQL'
.dbconfig defensive off
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, d INT);
INSERT INTO t VALUES (1, 10, 100), (2, 20, 200), (3, 30, 300), (4, 40, 400), (5, 50, 500);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, d INT, c INT DEFAULT 42)' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');

SELECT dolt_branch('feat');
UPDATE t SET a = 11 WHERE id = 1;
UPDATE t SET a = 21 WHERE id = 2;
UPDATE t SET c = NULL, d = 301 WHERE id = 3;
UPDATE t SET a = 41 WHERE id = 4;
UPDATE t SET c = 77 WHERE id = 5;
SELECT dolt_commit('-Am', 'main');

SELECT dolt_checkout('feat');
UPDATE t SET c = NULL, d = 101 WHERE id = 1;
UPDATE t SET c = 99 WHERE id = 2;
UPDATE t SET a = 31 WHERE id = 3;
UPDATE t SET d = 401 WHERE id = 4;
SELECT dolt_commit('-Am', 'feat');

SELECT dolt_checkout('main');
SQL
run_test_match "cell_merge_omitted_default_clean" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB_DFLT1"
run_test "cell_merge_omitted_default_set_null" "SELECT a || '|' || d || '|' || quote(c) FROM t WHERE id=1;" "11|101|NULL" "$DB_DFLT1"
run_test "cell_merge_omitted_default_set_val" "SELECT a || '|' || d || '|' || quote(c) FROM t WHERE id=2;" "21|200|99" "$DB_DFLT1"
run_test "cell_merge_omitted_default_ours_null" "SELECT a || '|' || d || '|' || quote(c) FROM t WHERE id=3;" "31|301|NULL" "$DB_DFLT1"
run_test "cell_merge_omitted_default_both_keep" "SELECT a || '|' || d || '|' || quote(c) FROM t WHERE id=4;" "41|401|42" "$DB_DFLT1"
run_test "cell_merge_omitted_default_one_edits" "SELECT a || '|' || d || '|' || quote(c) FROM t WHERE id=5;" "50|500|77" "$DB_DFLT1"

DB_DFLT2="$DLTEST_TMPDIR/test_merge_dflt2.db"; rm -f "$DB_DFLT2"
$DOLTLITE "$DB_DFLT2" >/dev/null 2>&1 <<'SQL'
.dbconfig defensive off
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1, 10);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, c INT DEFAULT 42)' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
UPDATE t SET c = 77 WHERE id = 1;
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('feat');
UPDATE t SET c = 99 WHERE id = 1;
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
SQL
run_test_error_match "cell_merge_omitted_default_real_conflict" "SELECT dolt_merge('feat');" "conflict" "$DB_DFLT2"

DB_DFLT3="$DLTEST_TMPDIR/test_merge_dflt3.db"; rm -f "$DB_DFLT3"
$DOLTLITE "$DB_DFLT3" >/dev/null 2>&1 <<'SQL'
.dbconfig defensive off
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, d INT);
INSERT INTO t VALUES (1, 10, 100), (2, 20, 200);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, d INT, s TEXT DEFAULT ''hello'', r REAL DEFAULT 42.0, f REAL DEFAULT 3.5, b BLOB DEFAULT X''dead'', n INT DEFAULT -7, e TEXT DEFAULT '''', z INT DEFAULT 0)' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
UPDATE t SET a = 11 WHERE id = 1;
UPDATE t SET a = 21 WHERE id = 2;
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('feat');
UPDATE t SET d = 101, s = NULL, r = NULL, f = NULL, b = NULL, n = NULL, e = NULL, z = NULL WHERE id = 1;
UPDATE t SET s = 'world', r = 9.0, f = 1.25, b = X'beef', n = 5, e = 'x', z = 1 WHERE id = 2;
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
SQL
run_test_match "cell_merge_omitted_default_types_merge" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB_DFLT3"
run_test "cell_merge_omitted_default_types_nulls" "SELECT a || '|' || d || '|' || quote(s) || '|' || quote(r) || '|' || quote(f) || '|' || quote(b) || '|' || quote(n) || '|' || quote(e) || '|' || quote(z) FROM t WHERE id=1;" "11|101|NULL|NULL|NULL|NULL|NULL|NULL|NULL" "$DB_DFLT3"
run_test "cell_merge_omitted_default_types_vals" "SELECT a || '|' || quote(s) || '|' || r || '|' || f || '|' || hex(b) || '|' || n || '|' || quote(e) || '|' || z FROM t WHERE id=2;" "21|'world'|9.0|1.25|BEEF|5|'x'|1" "$DB_DFLT3"

DB_DFLT4="$DLTEST_TMPDIR/test_merge_dflt4.db"; rm -f "$DB_DFLT4"
$DOLTLITE "$DB_DFLT4" >/dev/null 2>&1 <<'SQL'
.dbconfig defensive off
CREATE TABLE t(a INT, id TEXT PRIMARY KEY, d INT) WITHOUT ROWID;
INSERT INTO t VALUES (10, 'k1', 100), (20, 'k2', 200);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(a INT, id TEXT PRIMARY KEY, d INT, c INT DEFAULT 42) WITHOUT ROWID' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
UPDATE t SET a = 11 WHERE id = 'k1';
UPDATE t SET a = 21 WHERE id = 'k2';
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('feat');
UPDATE t SET c = NULL, d = 101 WHERE id = 'k1';
UPDATE t SET c = 99 WHERE id = 'k2';
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
SQL
run_test_match "cell_merge_omitted_default_without_rowid_merge" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB_DFLT4"
run_test "cell_merge_omitted_default_without_rowid_null" "SELECT a || '|' || d || '|' || quote(c) FROM t WHERE id='k1';" "11|101|NULL" "$DB_DFLT4"
run_test "cell_merge_omitted_default_without_rowid_val" "SELECT a || '|' || d || '|' || quote(c) FROM t WHERE id='k2';" "21|200|99" "$DB_DFLT4"

DB_DFLT5="$DLTEST_TMPDIR/test_merge_dflt5.db"; rm -f "$DB_DFLT5"
$DOLTLITE "$DB_DFLT5" >/dev/null 2>&1 <<'SQL'
.dbconfig defensive off
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, v INT GENERATED ALWAYS AS (a*2) VIRTUAL, d INT);
INSERT INTO t(id, a, d) VALUES (1, 10, 100), (2, 20, 200);
PRAGMA writable_schema=ON;
UPDATE sqlite_master SET sql='CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, v INT GENERATED ALWAYS AS (a*2) VIRTUAL, d INT, c INT DEFAULT 42)' WHERE name='t';
PRAGMA writable_schema=RESET;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
UPDATE t SET a = 11 WHERE id = 1;
UPDATE t SET a = 21 WHERE id = 2;
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('feat');
UPDATE t SET c = NULL, d = 101 WHERE id = 1;
UPDATE t SET c = 99 WHERE id = 2;
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
SQL
run_test_match "cell_merge_omitted_default_virtual_col_merge" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB_DFLT5"
run_test "cell_merge_omitted_default_virtual_col_null" "SELECT a || '|' || v || '|' || d || '|' || quote(c) FROM t WHERE id=1;" "11|22|101|NULL" "$DB_DFLT5"
run_test "cell_merge_omitted_default_virtual_col_val" "SELECT a || '|' || v || '|' || d || '|' || quote(c) FROM t WHERE id=2;" "21|42|200|99" "$DB_DFLT5"

rm -f "$DB_DFLT1" "$DB_DFLT2" "$DB_DFLT3" "$DB_DFLT4" "$DB_DFLT5"

DB_VTR1="$DLTEST_TMPDIR/test_merge_vtr1.db"; rm -f "$DB_VTR1"
$DOLTLITE "$DB_VTR1" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
CREATE VIEW MyView AS SELECT * FROM t;
CREATE TRIGGER tr INSTEAD OF INSERT ON myview BEGIN INSERT INTO t VALUES (NEW.id, NEW.x); END;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (2, 20);
SELECT dolt_commit('-am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_preserves_view_instead_of_trigger" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_VTR1"
run_test "merge_view_trigger_present" "SELECT name FROM sqlite_master WHERE type='trigger';" "tr" "$DB_VTR1"
run_test "merge_view_trigger_fires" "INSERT INTO MyView VALUES (3, 30); SELECT id || ':' || x FROM t ORDER BY id;" "1:10
2:20
3:30" "$DB_VTR1"

DB_VTR2="$DLTEST_TMPDIR/test_merge_vtr2.db"; rm -f "$DB_VTR2"
$DOLTLITE "$DB_VTR2" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (2, 20);
CREATE VIEW v AS SELECT * FROM t;
CREATE TRIGGER tr INSTEAD OF INSERT ON v BEGIN INSERT INTO t VALUES (NEW.id, NEW.x); END;
SELECT dolt_commit('-Am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_adopts_theirs_view_instead_of_trigger" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_VTR2"
run_test "merge_theirs_view_trigger_present" "SELECT name FROM sqlite_master WHERE type='trigger';" "tr" "$DB_VTR2"
run_test "merge_theirs_view_trigger_fires" "INSERT INTO v VALUES (3, 30); SELECT id || ':' || x FROM t ORDER BY id;" "1:10
2:20
3:30" "$DB_VTR2"

DB_VTR3="$DLTEST_TMPDIR/test_merge_vtr3.db"; rm -f "$DB_VTR3"
$DOLTLITE "$DB_VTR3" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
CREATE VIEW v AS SELECT * FROM t;
CREATE TRIGGER tr INSTEAD OF INSERT ON v BEGIN INSERT INTO t VALUES (NEW.id, NEW.x); END;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t VALUES (1, 10);
CREATE TRIGGER tr_ours INSTEAD OF DELETE ON v BEGIN DELETE FROM t WHERE id = OLD.id; END;
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (2, 20);
DROP VIEW v;
SELECT dolt_commit('-Am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_dropped_view_theirs_drops_triggers" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_VTR3"
run_test "merge_dropped_view_theirs_no_view" "SELECT count(*) FROM sqlite_master WHERE type='view';" "0" "$DB_VTR3"
run_test "merge_dropped_view_theirs_no_triggers" "SELECT count(*) FROM sqlite_master WHERE type='trigger';" "0" "$DB_VTR3"

DB_VTR4="$DLTEST_TMPDIR/test_merge_vtr4.db"; rm -f "$DB_VTR4"
$DOLTLITE "$DB_VTR4" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
CREATE VIEW v AS SELECT * FROM t;
CREATE TRIGGER tr INSTEAD OF INSERT ON v BEGIN INSERT INTO t VALUES (NEW.id, NEW.x); END;
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t VALUES (1, 10);
DROP VIEW v;
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (2, 20);
CREATE TRIGGER tr_theirs INSTEAD OF DELETE ON v BEGIN DELETE FROM t WHERE id = OLD.id; END;
SELECT dolt_commit('-Am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_dropped_view_ours_drops_triggers" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_VTR4"
run_test "merge_dropped_view_ours_no_view" "SELECT count(*) FROM sqlite_master WHERE type='view';" "0" "$DB_VTR4"
run_test "merge_dropped_view_ours_no_triggers" "SELECT count(*) FROM sqlite_master WHERE type='trigger';" "0" "$DB_VTR4"

rm -f "$DB_VTR1" "$DB_VTR2" "$DB_VTR3" "$DB_VTR4"

DB_AFF1="$DLTEST_TMPDIR/test_merge_aff1.db"; rm -f "$DB_AFF1"
$DOLTLITE "$DB_AFF1" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, code TEXT);
INSERT INTO t VALUES (1, '001');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, code TEXT CONSTRAINT ck CHECK(code != ''));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-Am', 'main constraint');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (2, '007');
SELECT dolt_commit('-Am', 'b row');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_text_constraint_affinity_ok" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_AFF1"
run_test "merge_text_constraint_preserves_text" "SELECT id || ':' || code || ':' || typeof(code) FROM t ORDER BY id;" "1:001:text
2:007:text" "$DB_AFF1"

DB_AFF2="$DLTEST_TMPDIR/test_merge_aff2.db"; rm -f "$DB_AFF2"
$DOLTLITE "$DB_AFF2" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO t VALUES (1, '001');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, val);
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-Am', 'main untyped');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (2, '007');
SELECT dolt_commit('-Am', 'b row');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_untyped_col_affinity_ok" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_AFF2"
run_test "merge_untyped_col_preserves_text" "SELECT id || ':' || val || ':' || typeof(val) FROM t ORDER BY id;" "1:001:text
2:007:text" "$DB_AFF2"

DB_AFF3="$DLTEST_TMPDIR/test_merge_aff3.db"; rm -f "$DB_AFF3"
$DOLTLITE "$DB_AFF3" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
ALTER TABLE t ADD COLUMN u DEFAULT '007';
SELECT dolt_commit('-Am', 'main add untyped');
SELECT dolt_checkout('b');
ALTER TABLE t ADD COLUMN v TEXT DEFAULT 'hi';
INSERT INTO t(id, x) VALUES (2, 20);
SELECT dolt_commit('-Am', 'b add v');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_untyped_default_affinity_ok" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_AFF3"
run_test "merge_untyped_default_preserves_text" "SELECT id || ':' || u || ':' || typeof(u) FROM t ORDER BY id;" "1:007:text
2:007:text" "$DB_AFF3"

DB_AFF4="$DLTEST_TMPDIR/test_merge_aff4.db"; rm -f "$DB_AFF4"
$DOLTLITE "$DB_AFF4" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO t VALUES (1, '1');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, val INTEGER);
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-Am', 'main integer');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (2, '007');
SELECT dolt_commit('-Am', 'b row');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_genuine_text_to_int_ok" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_AFF4"
run_test "merge_genuine_text_to_int_coerces" "SELECT id || ':' || val || ':' || typeof(val) FROM t ORDER BY id;" "1:1:integer
2:7:integer" "$DB_AFF4"

rm -f "$DB_AFF1" "$DB_AFF2" "$DB_AFF3" "$DB_AFF4"

DB_PIDX1="$DLTEST_TMPDIR/test_merge_pidx1.db"; rm -f "$DB_PIDX1"
$DOLTLITE "$DB_PIDX1" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX idx_v ON t(v) WHERE id > 0;
INSERT INTO t VALUES (-1, 5), (1, 10), (4, 40);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t VALUES (2, 20);
SELECT dolt_commit('-am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (-2, 6), (3, 30);
UPDATE t SET v = 45 WHERE id = 4;
DELETE FROM t WHERE id = 1;
SELECT dolt_commit('-am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_partial_idx_ipk_ok" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_PIDX1"
run_test "merge_partial_idx_ipk_scan" \
  "SELECT group_concat(v, ',') FROM (SELECT v FROM t INDEXED BY idx_v WHERE id > 0 ORDER BY v);" \
  "20,30,45" "$DB_PIDX1"
run_test "merge_partial_idx_ipk_integrity" "PRAGMA integrity_check;" "ok" "$DB_PIDX1"

DB_PIDX2="$DLTEST_TMPDIR/test_merge_pidx2.db"; rm -f "$DB_PIDX2"
$DOLTLITE "$DB_PIDX2" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(a INT, v INT);
CREATE INDEX idx_v ON t(v) WHERE rowid > 0;
INSERT INTO t(rowid, a, v) VALUES (-1, -1, 5), (1, 1, 10), (4, 4, 40);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t(rowid, a, v) VALUES (2, 2, 20);
SELECT dolt_commit('-am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t(rowid, a, v) VALUES (-2, -2, 6), (3, 3, 30);
UPDATE t SET v = 45 WHERE rowid = 4;
DELETE FROM t WHERE rowid = 1;
SELECT dolt_commit('-am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_partial_idx_rowid_ok" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_PIDX2"
run_test "merge_partial_idx_rowid_scan" \
  "SELECT group_concat(v, ',') FROM (SELECT v FROM t INDEXED BY idx_v WHERE rowid > 0 ORDER BY v);" \
  "20,30,45" "$DB_PIDX2"
run_test "merge_partial_idx_rowid_integrity" "PRAGMA integrity_check;" "ok" "$DB_PIDX2"

DB_PIDX3="$DLTEST_TMPDIR/test_merge_pidx3.db"; rm -f "$DB_PIDX3"
$DOLTLITE "$DB_PIDX3" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE UNIQUE INDEX idx_uv ON t(v) WHERE id > 0;
INSERT INTO t VALUES (-1, 99), (1, 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t VALUES (2, 20);
SELECT dolt_commit('-am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (-2, 99), (3, 20);
SELECT dolt_commit('-am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_partial_unique_ipk_dup_errors" "SELECT dolt_merge('b');" "constraint violations|rolled back" "$DB_PIDX3"
TX_PIDX3=$(echo "BEGIN;
SELECT dolt_merge('b');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='t'), 0) || '|' ||
       COALESCE((SELECT group_concat(id, ',') FROM (SELECT id FROM dolt_constraint_violations_t ORDER BY id)), '');
ROLLBACK;" | $DOLTLITE "$DB_PIDX3" 2>&1 | grep '^TX|')
if [ "$TX_PIDX3" = "TX|1|2|2,3" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: merge_partial_unique_ipk_dup_cv\n  expected: TX|1|2|2,3\n  got:      $TX_PIDX3"
fi

DB_PIDX4="$DLTEST_TMPDIR/test_merge_pidx4.db"; rm -f "$DB_PIDX4"
$DOLTLITE "$DB_PIDX4" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE UNIQUE INDEX idx_uv ON t(v) WHERE id > 0;
INSERT INTO t VALUES (-1, 99), (1, 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO t VALUES (2, 20);
SELECT dolt_commit('-am', 'main');
SELECT dolt_checkout('b');
INSERT INTO t VALUES (-2, 99), (3, 30);
DELETE FROM t WHERE id = 1;
SELECT dolt_commit('-am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_partial_unique_ipk_excluded_dup_ok" "SELECT dolt_merge('b');" "^[0-9a-f]{40}$" "$DB_PIDX4"
run_test "merge_partial_unique_ipk_scan" \
  "SELECT group_concat(v, ',') FROM (SELECT v FROM t INDEXED BY idx_uv WHERE id > 0 ORDER BY v);" \
  "20,30" "$DB_PIDX4"
run_test "merge_partial_unique_ipk_integrity" "PRAGMA integrity_check;" "ok" "$DB_PIDX4"

rm -f "$DB_PIDX1" "$DB_PIDX2" "$DB_PIDX3" "$DB_PIDX4"

DB_FKG1="$DLTEST_TMPDIR/test_merge_fkg1.db"; rm -f "$DB_FKG1"
$DOLTLITE "$DB_FKG1" >/dev/null 2>&1 <<'SQL'
CREATE TABLE p(id INTEGER PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a*2) STORED UNIQUE);
CREATE TABLE c(id INTEGER PRIMARY KEY, pg INT REFERENCES p(g));
INSERT INTO p(id, a) VALUES (1, 5), (2, 6);
INSERT INTO c VALUES (1, 10);
SELECT dolt_commit('-Am', 'base');
PRAGMA foreign_keys = OFF;
DELETE FROM p WHERE id = 1;
SQL
run_test "verify_fk_stored_generated_parent_vc" \
  "SELECT dolt_verify_constraints('--all');" "1" "$DB_FKG1"
run_test "verify_fk_stored_generated_parent_cv" \
  "SELECT \"table\" || '|' || num_violations FROM dolt_constraint_violations;" "c|1" "$DB_FKG1"

DB_FKG2="$DLTEST_TMPDIR/test_merge_fkg2.db"; rm -f "$DB_FKG2"
$DOLTLITE "$DB_FKG2" >/dev/null 2>&1 <<'SQL'
CREATE TABLE p(id INTEGER PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a*2) STORED UNIQUE);
CREATE TABLE c(id INTEGER PRIMARY KEY, pg INT REFERENCES p(g));
INSERT INTO p(id, a) VALUES (1, 5), (2, 6);
INSERT INTO c VALUES (1, 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO p(id, a) VALUES (3, 7);
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('b');
PRAGMA foreign_keys = OFF;
DELETE FROM p WHERE id = 1;
SELECT dolt_commit('-Am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_fk_stored_generated_parent_errors" \
  "SELECT dolt_merge('b');" "constraint violations|rolled back" "$DB_FKG2"
TX_FKG2=$(echo "BEGIN;
SELECT dolt_merge('b');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='c'), 0);
ROLLBACK;" | $DOLTLITE "$DB_FKG2" 2>&1 | grep '^TX|')
if [ "$TX_FKG2" = "TX|1|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: merge_fk_stored_generated_parent_cv\n  expected: TX|1|1\n  got:      $TX_FKG2"
fi

DB_FKG3="$DLTEST_TMPDIR/test_merge_fkg3.db"; rm -f "$DB_FKG3"
$DOLTLITE "$DB_FKG3" >/dev/null 2>&1 <<'SQL'
CREATE TABLE p(id INTEGER PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a*2) VIRTUAL UNIQUE);
CREATE TABLE c(id INTEGER PRIMARY KEY, pg INT REFERENCES p(g));
INSERT INTO p(id, a) VALUES (1, 5), (2, 6);
INSERT INTO c VALUES (1, 10);
SELECT dolt_commit('-Am', 'base');
PRAGMA foreign_keys = OFF;
DELETE FROM p WHERE id = 1;
SQL
run_test "verify_fk_virtual_generated_parent_vc" \
  "SELECT dolt_verify_constraints('--all');" "1" "$DB_FKG3"
run_test "verify_fk_virtual_generated_parent_cv" \
  "SELECT \"table\" || '|' || num_violations FROM dolt_constraint_violations;" "c|1" "$DB_FKG3"

DB_FKG4="$DLTEST_TMPDIR/test_merge_fkg4.db"; rm -f "$DB_FKG4"
$DOLTLITE "$DB_FKG4" >/dev/null 2>&1 <<'SQL'
CREATE TABLE p(id INTEGER PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a*2) VIRTUAL UNIQUE);
CREATE TABLE c(id INTEGER PRIMARY KEY, pg INT REFERENCES p(g));
INSERT INTO p(id, a) VALUES (1, 5), (2, 6);
INSERT INTO c VALUES (1, 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO p(id, a) VALUES (3, 7);
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('b');
PRAGMA foreign_keys = OFF;
DELETE FROM p WHERE id = 1;
SELECT dolt_commit('-Am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_fk_virtual_generated_parent_errors" \
  "SELECT dolt_merge('b');" "constraint violations|rolled back" "$DB_FKG4"
TX_FKG4=$(echo "BEGIN;
SELECT dolt_merge('b');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='c'), 0);
ROLLBACK;" | $DOLTLITE "$DB_FKG4" 2>&1 | grep '^TX|')
if [ "$TX_FKG4" = "TX|1|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: merge_fk_virtual_generated_parent_cv\n  expected: TX|1|1\n  got:      $TX_FKG4"
fi

DB_FKG5="$DLTEST_TMPDIR/test_merge_fkg5.db"; rm -f "$DB_FKG5"
$DOLTLITE "$DB_FKG5" >/dev/null 2>&1 <<'SQL'
CREATE TABLE p(id INT PRIMARY KEY, g INT GENERATED ALWAYS AS (id*2) VIRTUAL UNIQUE) WITHOUT ROWID;
CREATE TABLE c(id INTEGER PRIMARY KEY, pg INT REFERENCES p(g));
INSERT INTO p(id) VALUES (5), (6);
INSERT INTO c VALUES (1, 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO p(id) VALUES (7);
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('b');
PRAGMA foreign_keys = OFF;
DELETE FROM p WHERE id = 5;
SELECT dolt_commit('-Am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_fk_without_rowid_virtual_parent_errors" \
  "SELECT dolt_merge('b');" "constraint violations|rolled back" "$DB_FKG5"
TX_FKG5=$(echo "BEGIN;
SELECT dolt_merge('b');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='c'), 0);
ROLLBACK;" | $DOLTLITE "$DB_FKG5" 2>&1 | grep '^TX|')
if [ "$TX_FKG5" = "TX|1|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: merge_fk_without_rowid_virtual_parent_cv\n  expected: TX|1|1\n  got:      $TX_FKG5"
fi

DB_FKG6="$DLTEST_TMPDIR/test_merge_fkg6.db"; rm -f "$DB_FKG6"
$DOLTLITE "$DB_FKG6" >/dev/null 2>&1 <<'SQL'
CREATE TABLE p(id INTEGER PRIMARY KEY, v INT);
INSERT INTO p VALUES (1, 10);
ALTER TABLE p ADD COLUMN code TEXT DEFAULT 'abc';
CREATE UNIQUE INDEX idx_p_code ON p(code);
CREATE TABLE c(id INTEGER PRIMARY KEY, pcode TEXT REFERENCES p(code));
INSERT INTO c VALUES (1, 'abc');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('b');
INSERT INTO p(id, v, code) VALUES (2, 20, 'xyz');
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('b');
PRAGMA foreign_keys = OFF;
DELETE FROM p WHERE id = 1;
SELECT dolt_commit('-Am', 'b');
SELECT dolt_checkout('main');
SQL
run_test_error_match "merge_fk_added_default_parent_errors" \
  "SELECT dolt_merge('b');" "constraint violations|rolled back" "$DB_FKG6"
TX_FKG6=$(echo "BEGIN;
SELECT dolt_merge('b');
SELECT 'TX|' || (SELECT count(*) FROM dolt_constraint_violations) || '|' ||
       COALESCE((SELECT num_violations FROM dolt_constraint_violations WHERE \"table\"='c'), 0);
ROLLBACK;" | $DOLTLITE "$DB_FKG6" 2>&1 | grep '^TX|')
if [ "$TX_FKG6" = "TX|1|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: merge_fk_added_default_parent_cv\n  expected: TX|1|1\n  got:      $TX_FKG6"
fi

rm -f "$DB_FKG1" "$DB_FKG2" "$DB_FKG3" "$DB_FKG4" "$DB_FKG5" "$DB_FKG6"

DB_LONGMSG="$DLTEST_TMPDIR/test_merge_longmsg.db"; rm -f "$DB_LONGMSG"
LONG_MERGE_MSG="$(printf 'merge-msg-%.0s' $(seq 1 35))END"
$DOLTLITE "$DB_LONGMSG" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 'main');
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (3, 'feat');
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_long_message_exec" \
  "SELECT dolt_merge('-m', '$LONG_MERGE_MSG', 'feat');" "^[0-9a-f]{40}$" "$DB_LONGMSG"
run_test "merge_long_message_len" \
  "SELECT length(message) FROM dolt_log LIMIT 1;" "${#LONG_MERGE_MSG}" "$DB_LONGMSG"
run_test "merge_long_message_exact" \
  "SELECT message FROM dolt_log LIMIT 1;" "$LONG_MERGE_MSG" "$DB_LONGMSG"
rm -f "$DB_LONGMSG"

DB_IDX_MOD1="$DLTEST_TMPDIR/test_merge_idx_mod1.db"; rm -f "$DB_IDX_MOD1"
$DOLTLITE "$DB_IDX_MOD1" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
CREATE INDEX idx ON t(a);
INSERT INTO t VALUES (1, 10, 100);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('theirs');
DROP INDEX idx;
CREATE INDEX idx ON t(b);
SELECT dolt_commit('-Am', 'ours redefine idx');
SELECT dolt_checkout('theirs');
DROP INDEX idx;
INSERT INTO t VALUES (2, 20, 200);
SELECT dolt_commit('-Am', 'theirs drop idx + insert');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_ours_redef_idx_theirs_drop_with_rows_exec" \
  "SELECT dolt_merge('theirs');" "^[0-9a-f]{40}$" "$DB_IDX_MOD1"
run_test "merge_ours_redef_idx_theirs_drop_with_rows_schema" \
  "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx';" \
  "CREATE INDEX idx ON t(b)" "$DB_IDX_MOD1"
run_test "merge_ours_redef_idx_theirs_drop_with_rows_ic" \
  "PRAGMA integrity_check;" "ok" "$DB_IDX_MOD1"
run_test "merge_ours_redef_idx_theirs_drop_with_rows_query" \
  "SELECT id || ',' || a || ',' || b FROM t INDEXED BY idx WHERE b = 200;" \
  "2,20,200" "$DB_IDX_MOD1"
rm -f "$DB_IDX_MOD1"

DB_IDX_MOD2="$DLTEST_TMPDIR/test_merge_idx_mod2.db"; rm -f "$DB_IDX_MOD2"
$DOLTLITE "$DB_IDX_MOD2" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
CREATE INDEX idx ON t(a);
INSERT INTO t VALUES (1, 10, 100);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('theirs');
DROP INDEX idx;
CREATE INDEX idx ON t(b);
SELECT dolt_commit('-Am', 'ours redefine idx');
SELECT dolt_checkout('theirs');
DROP INDEX idx;
SELECT dolt_commit('-Am', 'theirs drop idx');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_ours_redef_idx_theirs_drop_no_rows_exec" \
  "SELECT dolt_merge('theirs');" "^[0-9a-f]{40}$" "$DB_IDX_MOD2"
run_test "merge_ours_redef_idx_theirs_drop_no_rows_schema" \
  "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx';" \
  "CREATE INDEX idx ON t(b)" "$DB_IDX_MOD2"
run_test "merge_ours_redef_idx_theirs_drop_no_rows_ic" \
  "PRAGMA integrity_check;" "ok" "$DB_IDX_MOD2"
rm -f "$DB_IDX_MOD2"

DB_IDX_MOD3="$DLTEST_TMPDIR/test_merge_idx_mod3.db"; rm -f "$DB_IDX_MOD3"
$DOLTLITE "$DB_IDX_MOD3" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
CREATE INDEX idx ON t(a);
INSERT INTO t VALUES (1, 10, 100);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('theirs');
ALTER TABLE t RENAME COLUMN b TO b2;
DROP INDEX idx;
CREATE INDEX idx ON t(b2);
SELECT dolt_commit('-Am', 'ours rename + redefine idx');
SELECT dolt_checkout('theirs');
DROP INDEX idx;
INSERT INTO t VALUES (2, 20, 200);
SELECT dolt_commit('-Am', 'theirs drop idx + insert');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_ours_rename_redef_idx_theirs_drop_with_rows_exec" \
  "SELECT dolt_merge('theirs');" "^[0-9a-f]{40}$" "$DB_IDX_MOD3"
run_test "merge_ours_rename_redef_idx_theirs_drop_with_rows_schema" \
  "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx';" \
  "CREATE INDEX idx ON t(\"b2\")" "$DB_IDX_MOD3"
run_test "merge_ours_rename_redef_idx_theirs_drop_with_rows_ic" \
  "PRAGMA integrity_check;" "ok" "$DB_IDX_MOD3"
run_test "merge_ours_rename_redef_idx_theirs_drop_with_rows_query" \
  "SELECT id || ',' || a || ',' || b2 FROM t INDEXED BY idx WHERE b2 = 200;" \
  "2,20,200" "$DB_IDX_MOD3"
rm -f "$DB_IDX_MOD3"

DB_IDX_MOD4="$DLTEST_TMPDIR/test_merge_idx_mod4.db"; rm -f "$DB_IDX_MOD4"
$DOLTLITE "$DB_IDX_MOD4" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
CREATE INDEX idx ON t(a);
INSERT INTO t VALUES (1, 10, 100);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('theirs');
ALTER TABLE t RENAME COLUMN b TO b2;
DROP INDEX idx;
CREATE INDEX idx ON t(b2);
SELECT dolt_commit('-Am', 'ours rename + redefine idx');
SELECT dolt_checkout('theirs');
DROP INDEX idx;
SELECT dolt_commit('-Am', 'theirs drop idx');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_ours_rename_redef_idx_theirs_drop_no_rows_exec" \
  "SELECT dolt_merge('theirs');" "^[0-9a-f]{40}$" "$DB_IDX_MOD4"
run_test "merge_ours_rename_redef_idx_theirs_drop_no_rows_schema" \
  "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx';" \
  "CREATE INDEX idx ON t(\"b2\")" "$DB_IDX_MOD4"
run_test "merge_ours_rename_redef_idx_theirs_drop_no_rows_ic" \
  "PRAGMA integrity_check;" "ok" "$DB_IDX_MOD4"
rm -f "$DB_IDX_MOD4"

DB_IDX_MOD5="$DLTEST_TMPDIR/test_merge_idx_mod5.db"; rm -f "$DB_IDX_MOD5"
$DOLTLITE "$DB_IDX_MOD5" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
CREATE INDEX idx ON t(a);
INSERT INTO t VALUES (1, 10, 100);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('theirs');
DROP INDEX idx;
SELECT dolt_commit('-Am', 'ours drop idx');
SELECT dolt_checkout('theirs');
DROP INDEX idx;
CREATE INDEX idx ON t(b);
INSERT INTO t VALUES (2, 20, 200);
SELECT dolt_commit('-Am', 'theirs redefine idx + insert');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_ours_drop_idx_theirs_redef_with_rows_exec" \
  "SELECT dolt_merge('theirs');" "^[0-9a-f]{40}$" "$DB_IDX_MOD5"
run_test "merge_ours_drop_idx_theirs_redef_with_rows_schema" \
  "SELECT sql FROM sqlite_master WHERE type='index' AND name='idx';" \
  "CREATE INDEX idx ON t(b)" "$DB_IDX_MOD5"
run_test "merge_ours_drop_idx_theirs_redef_with_rows_ic" \
  "PRAGMA integrity_check;" "ok" "$DB_IDX_MOD5"
run_test "merge_ours_drop_idx_theirs_redef_with_rows_query" \
  "SELECT id || ',' || a || ',' || b FROM t INDEXED BY idx WHERE b = 200;" \
  "2,20,200" "$DB_IDX_MOD5"
rm -f "$DB_IDX_MOD5"

DB_IDX_MOD6="$DLTEST_TMPDIR/test_merge_idx_mod6.db"; rm -f "$DB_IDX_MOD6"
$DOLTLITE "$DB_IDX_MOD6" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
CREATE INDEX idx ON t(a);
INSERT INTO t VALUES (1, 10, 100);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('theirs');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-Am', 'ours rename col only');
SELECT dolt_checkout('theirs');
DROP INDEX idx;
SELECT dolt_commit('-Am', 'theirs drop idx');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_ours_rename_only_idx_theirs_drop_exec" \
  "SELECT dolt_merge('theirs');" "^[0-9a-f]{40}$" "$DB_IDX_MOD6"
run_test "merge_ours_rename_only_idx_theirs_drop_gone" \
  "SELECT count(*) FROM sqlite_master WHERE type='index' AND name='idx';" \
  "0" "$DB_IDX_MOD6"
run_test "merge_ours_rename_only_idx_theirs_drop_ic" \
  "PRAGMA integrity_check;" "ok" "$DB_IDX_MOD6"
rm -f "$DB_IDX_MOD6"

DB_TEMP_SHADOW="$DLTEST_TMPDIR/test_merge_temp_shadow.db"; rm -f "$DB_TEMP_SHADOW"
$DOLTLITE "$DB_TEMP_SHADOW" >/dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
CREATE INDEX idx_t_x ON t(x);
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('other');
INSERT INTO t VALUES (3, 30);
SELECT dolt_commit('-Am', 'main insert');
SELECT dolt_checkout('other');
INSERT INTO t VALUES (2, 20);
SELECT dolt_commit('-Am', 'other insert');
SELECT dolt_checkout('main');
SQL
run_test_match "merge_temp_table_shadow_exec" \
  "CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, x INT); SELECT dolt_merge('other');" \
  "^[0-9a-f]{40}$" "$DB_TEMP_SHADOW"
run_test "merge_temp_table_shadow_ic" \
  "PRAGMA integrity_check;" "ok" "$DB_TEMP_SHADOW"
run_test "merge_temp_table_shadow_idx_lookup" \
  "SELECT group_concat(id || ':' || x, ',') FROM (SELECT id, x FROM t INDEXED BY idx_t_x WHERE x >= 0 ORDER BY x);" \
  "1:10,2:20,3:30" "$DB_TEMP_SHADOW"
rm -f "$DB_TEMP_SHADOW"

rm -f "$DB" "$DB2" "$DB3" "$DB4" "$DB5" "$DB6" "$DB7" "$DB8" "$DB8B" "$DB9" "$DB10" "$DB11" "$DB11D" "$DB11E" "$DB11F" "$DB12" "$DB13" "$DB14" "$DB15" "$DB16" "$DB17" "$DB18" "$DB19" "$DB20" "$DB20B" "$DB21" "$DB22" "$DB23" "$DB24" "$DB25" "$DB40" "$DB41" "$DB42" "$DB43" "$DB44" "$DB45" "$DB46" "$DB47" "$DB48" "$DB49" "$DB50" "$DB51" "$DB52" "$DB53" "$DB54" "$DB55" "$DB56" "$DB57" "$DB58" "$DB59" "$DB60" "$DB61" "$DB62" "$DB63" "$DB64" "$DB66" "$DB65" "$DB67" "$DB68" "$DB69" "$DB70" "$DB71" "$DB72" "$DB73" "$DB74" "$DB75" "$DB76" "$DB77" "$DB78" "$DB79" "$DB80" "$DB81" "$DB82" "$DB83" "$DB84" "$DB85" "$DB86" "$DB87" "$DB88" "$DB89" "$DB90" "$DB91" "$DB92" "$DB93" "$DB94" "$DB95" "$DB96" "$DB97" "$DB98" "$DB99" "$DB100" "$DB101" "$DB102" "$DB103" "$DB104" "$DB105" "$DB106" "$DB107" "$DB108" "$DB109" "$DB110" "$DB111" "$DB112" "$DB113" "$DB114" "$DB115" "$DB116" "$DB117" "$DB118" "$DB119" "$DB120" "$DB121" "$DB122"
dltest_finish
