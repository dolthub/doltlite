#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Schema Diff Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_sd_add.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
CREATE TABLE t2(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t2 VALUES(1,'b');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "add_count" "SELECT count(*) FROM dolt_schema_diff('v1','v2');" "1" "$DB"
run_test "add_to_name" "SELECT to_table_name FROM dolt_schema_diff('v1','v2');" "t2" "$DB"
run_test "add_from_name_empty" "SELECT length(from_table_name) FROM dolt_schema_diff('v1','v2');" "0" "$DB"
run_test_match "add_to_sql" \
  "SELECT to_create_statement FROM dolt_schema_diff('v1','v2');" "CREATE TABLE t2" "$DB"
run_test "add_from_sql_empty" \
  "SELECT length(from_create_statement) FROM dolt_schema_diff('v1','v2');" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_multi.db"; rm -f "$DB"
echo "SELECT dolt_commit('-A','-m','empty');
CREATE TABLE a(id INTEGER PRIMARY KEY);
CREATE TABLE b(id INTEGER PRIMARY KEY);
CREATE TABLE c(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','add 3 tables');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "multi_count" \
  "SELECT count(*) FROM dolt_schema_diff((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1),(SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "3" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_none.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "none_count" "SELECT count(*) FROM dolt_schema_diff('v1','v2');" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_badref.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "bad_to_ref_errors" \
  "SELECT count(*) FROM dolt_schema_diff((SELECT commit_hash FROM dolt_log LIMIT 1),'definitely_not_a_ref');" \
  "Error" "$DB"
run_test_error_match "bad_single_arg_errors" \
  "SELECT count(*) FROM dolt_schema_diff('definitely_not_a_ref');" \
  "Error" "$DB"
run_test_error_match "range_missing_left_errors" \
  "SELECT count(*) FROM dolt_schema_diff('..HEAD');" \
  "Invalid argument" "$DB"
run_test_error_match "range_missing_right_errors" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD..');" \
  "Invalid argument" "$DB"
# Malformed range endpoint must name the unresolvable ref, matching the two-arg form.
run_test_error_match "bad_range_from_names_endpoint" \
  "SELECT count(*) FROM dolt_schema_diff('does-not-exist..HEAD');" \
  "from_ref 'does-not-exist' could not be resolved" "$DB"
run_test_error_match "bad_range_to_names_endpoint" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD..does-not-exist');" \
  "to_ref 'does-not-exist' could not be resolved" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_branch.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE TABLE feat_tbl(id INTEGER PRIMARY KEY, x TEXT);
SELECT dolt_commit('-A','-m','feat add table');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "branch_count" "SELECT count(*) FROM dolt_schema_diff('main','feat');" "1" "$DB"
run_test "branch_to_name" "SELECT to_table_name FROM dolt_schema_diff('main','feat');" "feat_tbl" "$DB"
run_test "branch_from_name_empty" "SELECT length(from_table_name) FROM dolt_schema_diff('main','feat');" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_reverse.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
CREATE TABLE extra(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "reverse_fwd_to_name" "SELECT to_table_name FROM dolt_schema_diff('v1','v2');" "extra" "$DB"
run_test "reverse_fwd_from_empty" "SELECT length(from_table_name) FROM dolt_schema_diff('v1','v2');" "0" "$DB"

run_test "reverse_rev_from_name" "SELECT from_table_name FROM dolt_schema_diff('v2','v1');" "extra" "$DB"
run_test "reverse_rev_to_empty" "SELECT length(to_table_name) FROM dolt_schema_diff('v2','v1');" "0" "$DB"

run_test_match "reverse_from" \
  "SELECT from_create_statement FROM dolt_schema_diff('v2','v1');" "CREATE TABLE" "$DB"
run_test "reverse_to_empty_sql" \
  "SELECT length(to_create_statement) FROM dolt_schema_diff('v2','v1');" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_same.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_tag('v1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "same_empty" "SELECT count(*) FROM dolt_schema_diff('v1','v1');" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_range.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c1');
CREATE TABLE u(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "range_count" "SELECT count(*) FROM dolt_schema_diff('HEAD~1..HEAD');" "1" "$DB"
run_test "range_to_name" "SELECT to_table_name FROM dolt_schema_diff('HEAD~1..HEAD');" "u" "$DB"
run_test "range_three_dot_linear" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1...HEAD');" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_dot_range.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('f');
SELECT dolt_checkout('f');
ALTER TABLE t ADD COLUMN x INT;
INSERT INTO t VALUES(2,'b',1),(3,'c',1),(4,'d',1);
SELECT dolt_commit('-am','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(5,'e');
SELECT dolt_commit('-am','main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "summary_two_arg" \
  "SELECT count(*) FROM dolt_diff_summary('main','f');" "1" "$DB"
run_test "summary_two_dot" \
  "SELECT count(*) FROM dolt_diff_summary('main..f');" "1" "$DB"
run_test "summary_three_dot" \
  "SELECT count(*) FROM dolt_diff_summary('main...f');" "1" "$DB"
run_test "stat_two_dot" \
  "SELECT count(*) FROM dolt_diff_stat('main..f');" "1" "$DB"
run_test "stat_three_dot" \
  "SELECT count(*) FROM dolt_diff_stat('main...f');" "1" "$DB"
run_test "schema_two_dot_diverge" \
  "SELECT count(*) FROM dolt_schema_diff('main..f');" "1" "$DB"
run_test "schema_three_dot_diverge" \
  "SELECT count(*) FROM dolt_schema_diff('main...f');" "1" "$DB"
run_test "summary_two_dot_matches_two_arg" \
  "SELECT (SELECT count(*) FROM dolt_diff_summary('main','f')) =
          (SELECT count(*) FROM dolt_diff_summary('main..f'));" "1" "$DB"
run_test "stat_three_dot_skips_other_side" \
  "SELECT (SELECT rows_deleted FROM dolt_diff_stat('main..f')) >
          (SELECT rows_deleted FROM dolt_diff_stat('main...f'));" "1" "$DB"
run_test "stat_range_table" \
  "SELECT table_name FROM dolt_diff_stat('main..f','t');" "t" "$DB"
run_test "summary_range_table" \
  "SELECT to_table_name FROM dolt_diff_summary('main...f','t');" "t" "$DB"
run_test "schema_range_table" \
  "SELECT to_table_name FROM dolt_schema_diff('main...f','t');" "t" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_tag('before');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE TABLE feat_tbl(id INTEGER PRIMARY KEY, x TEXT);
INSERT INTO feat_tbl VALUES(1,'a');
SELECT dolt_commit('-A','-m','feat table');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-A','-m','main work');
SELECT dolt_merge('feat');
SELECT dolt_tag('after');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "merge_added" \
  "SELECT to_table_name FROM dolt_schema_diff('before','after') WHERE from_table_name='';" \
  "feat_tbl" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_index.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
CREATE INDEX idx_name ON t(name);
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "index_count" "SELECT count(*) FROM dolt_schema_diff('v1','v2');" "^[1-9]" "$DB"
run_test_match "index_name" \
  "SELECT to_table_name FROM dolt_schema_diff('v1','v2') LIMIT 1;" "idx_name" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_view.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
CREATE VIEW v AS SELECT * FROM t;
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "view_count" "SELECT count(*) FROM dolt_schema_diff('v1','v2');" "^[1-9]" "$DB"
run_test_match "view_name" \
  "SELECT to_table_name FROM dolt_schema_diff('v1','v2') WHERE to_table_name='v';" "v" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_rename_filter.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c1');
ALTER TABLE t RENAME TO t2;
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rename_filter_new_name" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD','t2');" "1" "$DB"
run_test "rename_filter_old_name" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD','t');" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_persist.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
CREATE TABLE t2(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "persist_count" "SELECT count(*) FROM dolt_schema_diff('v1','v2');" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_stmt.db"; rm -f "$DB"
echo "SELECT dolt_commit('-A','-m','empty');
SELECT dolt_tag('v1');
CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT NOT NULL, email TEXT);
SELECT dolt_commit('-A','-m','add users');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "stmt_content" \
  "SELECT to_create_statement FROM dolt_schema_diff('v1','v2');" \
  "CREATE TABLE users" "$DB"
run_test_match "stmt_cols" \
  "SELECT to_create_statement FROM dolt_schema_diff('v1','v2');" \
  "name TEXT" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_branch_from_tag.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
SELECT dolt_branch('tagfeat','v1');
SELECT dolt_checkout('tagfeat');
ALTER TABLE t ADD COLUMN extra TEXT;
SELECT dolt_commit('-A','-m','tagfeat add col');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "branch_from_tag_count" \
  "SELECT count(*) FROM dolt_schema_diff('v1','tagfeat');" "1" "$DB"
run_test "branch_from_tag_name" \
  "SELECT to_table_name FROM dolt_schema_diff('v1','tagfeat');" "t" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_parents.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
CREATE TABLE u(id INTEGER PRIMARY KEY, x TEXT);
SELECT dolt_commit('-A','-m','feat add u');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2,'main');
SELECT dolt_commit('-A','-m','main data');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "first_parent_to_merge_count" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD^1','HEAD');" "1" "$DB"
run_test "first_parent_to_merge_name" \
  "SELECT to_table_name FROM dolt_schema_diff('HEAD^1','HEAD');" "u" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_second_parent.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-A','-m','feat data');
SELECT dolt_checkout('main');
CREATE TABLE m(id INTEGER PRIMARY KEY, y TEXT);
SELECT dolt_commit('-A','-m','main add m');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "second_parent_to_merge_count" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD^2','HEAD');" "1" "$DB"
run_test "second_parent_to_merge_name" \
  "SELECT to_table_name FROM dolt_schema_diff('HEAD^2','HEAD');" "m" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_drop_recreate.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','c1');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, vv TEXT, extra INT);
INSERT INTO t VALUES(1,'recreated',7);
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "drop_recreate_same_name_count" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD');" "1" "$DB"
run_test_match "drop_recreate_from_stmt" \
  "SELECT from_create_statement FROM dolt_schema_diff('HEAD~1','HEAD');" \
  "CREATE TABLE t.*v TEXT" "$DB"
run_test_match "drop_recreate_to_stmt" \
  "SELECT to_create_statement FROM dolt_schema_diff('HEAD~1','HEAD');" \
  "CREATE TABLE t.*vv TEXT.*extra INT" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_merge_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
CREATE TABLE u(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO u VALUES(1,'x');
SELECT dolt_commit('-A','-m','feat add u');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK (v > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main check');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "merge_replay_u_count" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD^1','HEAD','u');" "1" "$DB"
run_test_match "merge_replay_u_to_stmt" \
  "SELECT to_create_statement FROM dolt_schema_diff('HEAD^1','HEAD','u');" \
  "CREATE TABLE u.*w TEXT" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_cherrypick_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
CREATE TABLE u(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO u VALUES(1,'x');
SELECT dolt_commit('-A','-m','feat add u');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK (v > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main check');
SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "cherrypick_replay_u_count" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD','u');" "1" "$DB"
run_test_match "cherrypick_replay_u_to_stmt" \
  "SELECT to_create_statement FROM dolt_schema_diff('HEAD~1','HEAD','u');" \
  "CREATE TABLE u.*w TEXT" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_revert_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-A','-m','c1');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK (v > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main check');
CREATE TABLE u(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO u VALUES(1,'x');
SELECT dolt_commit('-A','-m','add u');
SELECT dolt_revert((SELECT commit_hash FROM dolt_log WHERE message='main check' LIMIT 1));" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "revert_replay_t_count" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD','t');" "1" "$DB"
run_test_match "revert_replay_from_stmt" \
  "SELECT from_create_statement FROM dolt_schema_diff('HEAD~1','HEAD','t');" \
  "CHECK ?\\(v > 0\\)" "$DB"
run_test_match "revert_replay_to_stmt" \
  "SELECT to_create_statement FROM dolt_schema_diff('HEAD~1','HEAD','t');" \
  "CREATE TABLE t.*v INT\\)" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_rebase_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
CREATE TABLE u(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO u VALUES(1,'x');
SELECT dolt_commit('-A','-m','feat add u');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v INT CHECK (v > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main check');
SELECT dolt_checkout('feat');
SELECT dolt_rebase('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rebase_replay_u_count" \
  "SELECT count(*) FROM dolt_schema_diff('main','feat','u');" "1" "$DB"
run_test_match "rebase_replay_u_to_stmt" \
  "SELECT to_create_statement FROM dolt_schema_diff('main','feat','u');" \
  "CREATE TABLE u.*w TEXT" "$DB"

rm -f "$DB"

# WORKING/STAGED must resolve like other dolt_* surfaces, not only commit refs.
DB="$DLTEST_TMPDIR/test_sd_working.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "CREATE TABLE w(id INTEGER PRIMARY KEY, x TEXT);" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "working_count" "SELECT count(*) FROM dolt_schema_diff('HEAD','WORKING');" "1" "$DB"
run_test "working_to_name" "SELECT to_table_name FROM dolt_schema_diff('HEAD','WORKING');" "w" "$DB"
run_test "working_from_empty" "SELECT length(from_table_name) FROM dolt_schema_diff('HEAD','WORKING');" "0" "$DB"
run_test "working_range_count" "SELECT count(*) FROM dolt_schema_diff('HEAD..WORKING');" "1" "$DB"
run_test "working_self_empty" "SELECT count(*) FROM dolt_schema_diff('WORKING','WORKING');" "0" "$DB"

echo "SELECT dolt_add('-A');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "staged_count" "SELECT count(*) FROM dolt_schema_diff('HEAD','STAGED');" "1" "$DB"
run_test "staged_to_name" "SELECT to_table_name FROM dolt_schema_diff('HEAD','STAGED');" "w" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_order_rename.db"; rm -f "$DB"
echo "CREATE TABLE a(id INT PRIMARY KEY);
CREATE TABLE b(id INT PRIMARY KEY);
INSERT INTO a VALUES (1);
SELECT dolt_commit('-Am','c1');
ALTER TABLE a RENAME TO z;
SELECT dolt_commit('-Am','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "order_rename_unfiltered" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD');" "a|z" "$DB"
run_test "order_rename_filter_to" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','z');" "a|z" "$DB"
run_test "order_rename_filter_from" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','a');" "a|z" "$DB"
run_test "order_rename_range_filter_to" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1..HEAD','z');" "a|z" "$DB"
run_test "order_rename_range_filter_from" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1..HEAD','a');" "a|z" "$DB"
run_test "order_rename_where_to" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD') WHERE to_table_name='z';" "a|z" "$DB"
run_test "order_rename_where_from" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD') WHERE from_table_name='a';" "a|z" "$DB"
run_test_match "order_rename_filter_to_from_stmt" \
  "SELECT from_create_statement FROM dolt_schema_diff('HEAD~1','HEAD','z');" "CREATE TABLE a" "$DB"
run_test_match "order_rename_filter_from_to_stmt" \
  "SELECT to_create_statement FROM dolt_schema_diff('HEAD~1','HEAD','a');" "CREATE TABLE .*z" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_order_rename_data.db"; rm -f "$DB"
echo "CREATE TABLE a(id INT PRIMARY KEY, v TEXT);
CREATE TABLE b(id INT PRIMARY KEY);
INSERT INTO a VALUES (1,'x');
SELECT dolt_commit('-Am','c1');
ALTER TABLE a RENAME TO z;
INSERT INTO z VALUES (2,'y');
SELECT dolt_commit('-Am','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "order_rename_data_unfiltered" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD');" "a|z" "$DB"
run_test "order_rename_data_filter_to" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','z');" "a|z" "$DB"
run_test "order_rename_data_filter_from" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','a');" "a|z" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_sd_order_rename_rev.db"; rm -f "$DB"
echo "CREATE TABLE b(id INT PRIMARY KEY);
CREATE TABLE z(id INT PRIMARY KEY);
INSERT INTO z VALUES (1);
SELECT dolt_commit('-Am','c1');
ALTER TABLE z RENAME TO a;
SELECT dolt_commit('-Am','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "order_rename_rev_unfiltered" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD');" "z|a" "$DB"
run_test "order_rename_rev_filter_to" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','a');" "z|a" "$DB"
run_test "order_rename_rev_filter_from" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','z');" "z|a" "$DB"

rm -f "$DB"

# Issue #6249: different-case table filter must detect table renames (both
# with and without '_' in table names, covering both schema load paths).
DB="$DLTEST_TMPDIR/test_sd_rename_nocase.db"; rm -f "$DB"
echo "CREATE TABLE old_t(id INT PRIMARY KEY, v TEXT);
INSERT INTO old_t VALUES (1, 'a');
CREATE TABLE oldtbl(id INT PRIMARY KEY, v TEXT);
INSERT INTO oldtbl VALUES (1, 'b');
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE old_t RENAME TO new_t;
ALTER TABLE oldtbl RENAME TO newtbl;
SELECT dolt_commit('-Am', 'c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rename_nocase_underscore_new" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','NEW_T');" "old_t|new_t" "$DB"
run_test "rename_nocase_underscore_old" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','OLD_T');" "old_t|new_t" "$DB"
run_test "rename_nocase_underscore_range_new" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1..HEAD','NEW_T');" "old_t|new_t" "$DB"
run_test "rename_nocase_underscore_range_old" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1..HEAD','OLD_T');" "old_t|new_t" "$DB"
run_test "rename_nocase_plain_new" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','NEWTBL');" "oldtbl|newtbl" "$DB"
run_test "rename_nocase_plain_old" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','OLDTBL');" "oldtbl|newtbl" "$DB"
run_test "rename_nocase_plain_range_new" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1..HEAD','NEWTBL');" "oldtbl|newtbl" "$DB"
run_test "rename_nocase_plain_range_old" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1..HEAD','OLDTBL');" "oldtbl|newtbl" "$DB"

rm -f "$DB"

# Issue #6249: shadow tables must never be paired as rename partners in filtered dolt_schema_diff.
DB="$DLTEST_TMPDIR/test_sd_rename_shadow_guard.db"; rm -f "$DB"
dltest_require "rename_shadow_guard_setup" "$DB" "
CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES (1, 'hello world');
SELECT dolt_commit('-Am', 'c1');
CREATE TABLE plain(id INTEGER PRIMARY KEY, sz BLOB);
INSERT INTO plain SELECT id, sz FROM docs_docsize;
DROP TABLE docs;
SELECT dolt_commit('-Am', 'c2');
"

run_test "rename_shadow_guard_unfiltered" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD') WHERE to_table_name='plain';" "|plain" "$DB"
run_test "rename_shadow_guard_filtered" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','plain');" "|plain" "$DB"
run_test "rename_shadow_guard_filtered_nocase" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','PLAIN');" "|plain" "$DB"

rm -f "$DB"

# Issue #6269: case-only table and trigger renames must preserve from_table_name casing.
DB="$DLTEST_TMPDIR/test_sd_case_rename.db"; rm -f "$DB"
dltest_require "case_rename_setup" "$DB" "
CREATE TABLE foo(id INT PRIMARY KEY, v TEXT);
INSERT INTO foo VALUES (1, 'a');
CREATE TRIGGER tr AFTER INSERT ON foo BEGIN SELECT 1; END;
SELECT dolt_commit('-Am', 'c1');
DROP TRIGGER tr;
ALTER TABLE foo RENAME TO foo_tmp;
ALTER TABLE foo_tmp RENAME TO Foo;
CREATE TRIGGER Tr AFTER INSERT ON Foo BEGIN SELECT 2; END;
SELECT dolt_commit('-Am', 'c2');
"

run_test "case_rename_unfiltered_table" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD') WHERE to_table_name='Foo';" "foo|Foo" "$DB"
run_test "case_rename_filtered_exact_to" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','Foo');" "foo|Foo" "$DB"
run_test "case_rename_filtered_exact_from" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','foo');" "foo|Foo" "$DB"
run_test "case_rename_filtered_upper" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','FOO');" "foo|Foo" "$DB"
run_test "case_rename_unfiltered_trigger" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD') WHERE to_table_name='Tr';" "tr|Tr" "$DB"
run_test "case_rename_filtered_trigger" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~1','HEAD','TR');" "tr|Tr" "$DB"

rm -f "$DB"

# Issue #6270: filtered dolt_schema_diff must suppress internal sqlite_autoindex_* rows.
DB="$DLTEST_TMPDIR/test_sd_autoindex.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, u TEXT UNIQUE);
SELECT dolt_commit('-Am', 'c1');
CREATE TABLE t2(id INTEGER PRIMARY KEY, u TEXT UNIQUE);
SELECT dolt_commit('-Am', 'c2');
DROP TABLE t2;
SELECT dolt_commit('-Am', 'c3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "autoindex_unfiltered_add_count" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~2','HEAD~1');" "1" "$DB"
run_test "autoindex_filtered_add_exact" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~2','HEAD~1','sqlite_autoindex_t2_1');" "0" "$DB"
run_test "autoindex_filtered_add_nocase" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~2','HEAD~1','SQLITE_AUTOINDEX_T2_1');" "0" "$DB"
run_test "autoindex_filtered_drop_exact" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD','sqlite_autoindex_t2_1');" "0" "$DB"
run_test "autoindex_filtered_drop_nocase" \
  "SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD','SQLITE_AUTOINDEX_T2_1');" "0" "$DB"
run_test "autoindex_filtered_table_still_shown" \
  "SELECT from_table_name || '|' || to_table_name FROM dolt_schema_diff('HEAD~2','HEAD~1','t2');" "|t2" "$DB"

rm -f "$DB"

dltest_finish
