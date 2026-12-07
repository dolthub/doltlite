#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Diff Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_diff.db"; rm -f "$DB"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "empty_working_diff" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "0" "$DB"

echo "INSERT INTO t VALUES(4,'d');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "working_add" \
  "SELECT diff_type || '|' || coalesce(to_id, from_id) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "added|4" "$DB"

echo "DELETE FROM t WHERE id=2;" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_match "working_add_and_delete" \
  "SELECT group_concat(diff_type, ',') FROM (SELECT diff_type FROM dolt_diff_t WHERE to_commit='WORKING' ORDER BY coalesce(to_id, from_id));" \
  "removed" "$DB"

echo "UPDATE t SET val='A' WHERE id=1;" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "working_modify" \
  "SELECT diff_type FROM dolt_diff_t WHERE to_commit='WORKING' AND coalesce(to_id, from_id)=1;" \
  "modified" "$DB"

run_test "working_change_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "3" "$DB"

echo "SELECT dolt_commit('-A','-m','changes');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "working_empty_after_commit" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "0" "$DB"

run_test "diff_stat_between_commits" \
  "SELECT coalesce(sum(rows_added + rows_deleted + rows_modified), 0) FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1), 't');" \
  "3" "$DB"

run_test "diff_summary_between_commits" \
  "SELECT data_change || '|' || schema_change FROM dolt_diff_summary((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1), 't');" \
  "1|0" "$DB"

run_test "diff_summary_no_such_table" \
  "SELECT count(*) FROM dolt_diff_summary('main','main','nonexistent');" \
  "0" "$DB"

run_test "diff_no_such_table" \
  "SELECT count(*) FROM dolt_diff WHERE table_name='nonexistent';" \
  "0" "$DB"

# Match Dolt: dolt_diff_stat errors when the filter names a table on neither side.
run_test_error_match "diff_stat_no_such_table" \
  "SELECT count(*) FROM dolt_diff_stat('main','main','nonexistent');" \
  "table not found: nonexistent" "$DB"

run_test_error_match "diff_bad_ref_errors" \
  "SELECT count(*) FROM dolt_diff_stat('definitely_not_a_ref', (SELECT commit_hash FROM dolt_log LIMIT 1), 't');" \
  "dolt_diff_stat: ref not found: definitely_not_a_ref" "$DB"

DB2="$DLTEST_TMPDIR/test_diff2.db"; rm -f "$DB2"
echo "CREATE TABLE t(x); SELECT dolt_commit('-A','-m','empty');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "INSERT INTO t VALUES(1),(2),(3);" | $DOLTLITE "$DB2" > /dev/null 2>&1
run_test "diff_all_adds" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "3" "$DB2"

run_test "diff_all_adds_type" \
  "SELECT DISTINCT diff_type FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "added" "$DB2"

echo "SELECT dolt_commit('-A','-m','added');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "DELETE FROM t;" | $DOLTLITE "$DB2" > /dev/null 2>&1
run_test "diff_all_deletes" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "3" "$DB2"

run_test "diff_all_deletes_type" \
  "SELECT DISTINCT diff_type FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "removed" "$DB2"

DB3="$DLTEST_TMPDIR/test_diff3.db"; rm -f "$DB3"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "INSERT INTO t VALUES(3,'c'); UPDATE t SET val='A' WHERE id=1; SELECT dolt_commit('-A','-m','feat changes');" | $DOLTLITE "$DB3/feat" > /dev/null 2>&1

run_test "diff_branch_names" \
  "SELECT rows_added || '|' || rows_modified FROM dolt_diff_stat('main', 'feat', 't');" \
  "1|1" "$DB3"

run_test "diff_branch_matches_hash" \
  "SELECT (SELECT rows_added || '|' || rows_modified FROM dolt_diff_stat('main', 'feat', 't')) = (SELECT rows_added || '|' || rows_modified FROM dolt_diff_stat((SELECT hash FROM dolt_branches WHERE name='main'), (SELECT hash FROM dolt_branches WHERE name='feat'), 't'));" \
  "1" "$DB3"

run_test "diff_mixed_ref_types" \
  "SELECT rows_added || '|' || rows_modified FROM dolt_diff_stat('main', (SELECT hash FROM dolt_branches WHERE name='feat'), 't');" \
  "1|1" "$DB3"

echo "SELECT dolt_checkout('feat');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "INSERT INTO t VALUES(4,'d');" | $DOLTLITE "$DB3/feat" > /dev/null 2>&1
run_test "diff_branch_to_working" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "1" "$DB3/feat"

DB4="$DLTEST_TMPDIR/test_diff4.db"; rm -f "$DB4"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','v1');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "SELECT dolt_tag('v1');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2,'b'); SELECT dolt_commit('-A','-m','v2');" | $DOLTLITE "$DB4" > /dev/null 2>&1

run_test "diff_tag_ref" \
  "SELECT rows_added FROM dolt_diff_stat('v1', 'main', 't');" \
  "1" "$DB4"

run_test "diff_tag_type" \
  "SELECT diff_type FROM dolt_diff_summary('v1', 'main', 't');" \
  "modified" "$DB4"

DB5="$DLTEST_TMPDIR/test_diff5.db"; rm -f "$DB5"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','init'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,'feat'); SELECT dolt_commit('-A','-m','feat changes'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,'main'); SELECT dolt_commit('-A','-m','main changes'); SELECT dolt_merge('feat');" | $DOLTLITE "$DB5" > /dev/null 2>&1

run_test "diff_first_parent_ref" \
  "SELECT rows_added || '|' || rows_modified FROM dolt_diff_stat('HEAD^1', 'HEAD', 't');" \
  "1|0" "$DB5"

run_test "diff_second_parent_ref" \
  "SELECT rows_added || '|' || rows_modified FROM dolt_diff_stat('HEAD^2', 'HEAD', 't');" \
  "1|0" "$DB5"

DB6="$DLTEST_TMPDIR/test_diff6.db"; rm -f "$DB6"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','c1'); INSERT INTO t VALUES(2,'b'); SELECT dolt_commit('-A','-m','c2'); SELECT dolt_tag('v1','HEAD~1'); SELECT dolt_branch('from_tag','v1');" | $DOLTLITE "$DB6" > /dev/null 2>&1

run_test "diff_branch_created_from_tag" \
  "SELECT rows_added || '|' || rows_modified FROM dolt_diff_stat('from_tag', 'main', 't');" \
  "1|0" "$DB6"

DB7="$DLTEST_TMPDIR/test_diff7.db"; rm -f "$DB7"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','c1'); ALTER TABLE t RENAME TO u; CREATE TABLE t(id INTEGER PRIMARY KEY, val TEXT); INSERT INTO t VALUES(7,'z'); SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB7" > /dev/null 2>&1

run_test "diff_rename_recreate_family_count" \
  "SELECT count(*) FROM dolt_diff_stat('HEAD~1', 'HEAD');" \
  "2" "$DB7"

DB8="$DLTEST_TMPDIR/test_diff8.db"; rm -f "$DB8"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); SELECT dolt_checkout('-b','feat'); CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES(1,'feat'); SELECT dolt_commit('-A','-m','feat_add_u'); SELECT dolt_checkout('main'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_commit('-A','-m','main_check'); SELECT dolt_merge('feat');" | $DOLTLITE "$DB8" > /dev/null 2>&1

run_test "diff_merge_replay_stat" \
  "SELECT rows_added || '|' || rows_modified || '|' || rows_deleted FROM dolt_diff_stat('HEAD^1', 'HEAD', 'u');" \
  "1|0|0" "$DB8"
run_test "diff_merge_replay_summary" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type || '|' || data_change || '|' || schema_change FROM dolt_diff_summary('HEAD^1', 'HEAD', 'u');" \
  "|u|added|1|1" "$DB8"

DB9="$DLTEST_TMPDIR/test_diff9.db"; rm -f "$DB9"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); SELECT dolt_checkout('-b','feat'); CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES(1,'feat'); SELECT dolt_commit('-A','-m','feat_add_u'); SELECT dolt_checkout('main'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_commit('-A','-m','main_check'); SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB9" > /dev/null 2>&1

run_test "diff_cherrypick_replay_stat" \
  "SELECT rows_added || '|' || rows_modified || '|' || rows_deleted FROM dolt_diff_stat('HEAD~1', 'HEAD', 'u');" \
  "1|0|0" "$DB9"
run_test "diff_cherrypick_replay_summary" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type || '|' || data_change || '|' || schema_change FROM dolt_diff_summary('HEAD~1', 'HEAD', 'u');" \
  "|u|added|1|1" "$DB9"

DB10="$DLTEST_TMPDIR/test_diff10.db"; rm -f "$DB10"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); SELECT dolt_checkout('-b','feat'); CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES(1,'feat'); SELECT dolt_commit('-A','-m','feat_add_u'); SELECT dolt_checkout('main'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_commit('-A','-m','main_check'); SELECT dolt_checkout('feat'); SELECT dolt_rebase('main');" | $DOLTLITE "$DB10" > /dev/null 2>&1

run_test "diff_rebase_replay_stat" \
  "SELECT rows_added || '|' || rows_modified || '|' || rows_deleted FROM dolt_diff_stat('main', 'feat', 'u');" \
  "1|0|0" "$DB10/feat"
run_test "diff_rebase_replay_summary" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type || '|' || data_change || '|' || schema_change FROM dolt_diff_summary('main', 'feat', 'u');" \
  "|u|added|1|1" "$DB10/feat"

DB11="$DLTEST_TMPDIR/test_diff11.db"; rm -f "$DB11"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_commit('-A','-m','main_check'); CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES(1,'later'); SELECT dolt_commit('-A','-m','add_u'); SELECT dolt_revert((SELECT commit_hash FROM dolt_log WHERE message='main_check' LIMIT 1));" | $DOLTLITE "$DB11" > /dev/null 2>&1

run_test "diff_revert_schema_only_replay_stat_count" \
  "SELECT count(*) FROM dolt_diff_stat('HEAD~1', 'HEAD');" \
  "0" "$DB11"
run_test "diff_revert_schema_only_replay_summary" \
  "SELECT from_table_name || '|' || to_table_name || '|' || diff_type || '|' || data_change || '|' || schema_change FROM dolt_diff_summary('HEAD~1', 'HEAD');" \
  "t|t|modified|0|1" "$DB11"

DB12="$DLTEST_TMPDIR/test_diff12.db"; rm -f "$DB12"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); SELECT dolt_checkout('-b','feat'); CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES(1,'feat'); SELECT dolt_commit('-A','-m','feat_add_u'); SELECT dolt_checkout('main'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_commit('-A','-m','main_check'); SELECT dolt_merge('feat');" | $DOLTLITE "$DB12" > /dev/null 2>&1

run_test "diff_summary_merge_replay_count" \
  "SELECT count(*) FROM dolt_diff;" \
  "4" "$DB12"
run_test "diff_summary_merge_replay_merge_row" \
  "SELECT table_name || '|' || data_change || '|' || schema_change FROM dolt_diff WHERE message=\"Merge branch 'feat' into main\";" \
  "u|1|1" "$DB12"

DB13="$DLTEST_TMPDIR/test_diff13.db"; rm -f "$DB13"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0)); INSERT INTO t_new SELECT * FROM t; DROP TABLE t; ALTER TABLE t_new RENAME TO t; SELECT dolt_commit('-A','-m','main_check'); CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES(1,'later'); SELECT dolt_commit('-A','-m','add_u'); SELECT dolt_revert((SELECT commit_hash FROM dolt_log WHERE message='main_check' LIMIT 1));" | $DOLTLITE "$DB13" > /dev/null 2>&1

run_test "diff_summary_revert_replay_count" \
  "SELECT count(*) FROM dolt_diff;" \
  "4" "$DB13"
run_test "diff_summary_revert_schema_only_row" \
  "SELECT table_name || '|' || data_change || '|' || schema_change FROM dolt_diff WHERE message='main_check';" \
  "t|0|1" "$DB13"

DB14="$DLTEST_TMPDIR/test_diff14.db"; rm -f "$DB14"
echo "CREATE TABLE r(id INTEGER PRIMARY KEY, v REAL);
INSERT INTO r VALUES(1, 3.14);
SELECT dolt_commit('-A','-m','c1');
UPDATE r SET v = 3.14 WHERE id=1;" | $DOLTLITE "$DB14" > /dev/null 2>&1

run_test "diff_real_same_value_no_diff" \
  "SELECT count(*) FROM dolt_diff_r WHERE to_commit='WORKING';" \
  "0" "$DB14"

DB15="$DLTEST_TMPDIR/test_diff15.db"; rm -f "$DB15"
echo "CREATE TABLE r(id INTEGER PRIMARY KEY, v REAL);
INSERT INTO r VALUES(1, 0.0);
SELECT dolt_commit('-A','-m','c1');
UPDATE r SET v = -0.0 WHERE id=1;" | $DOLTLITE "$DB15" > /dev/null 2>&1

run_test "diff_real_pos_neg_zero_modified" \
  "SELECT count(*) FROM dolt_diff_r WHERE to_commit='WORKING';" \
  "1" "$DB15"

DB16="$DLTEST_TMPDIR/test_diff16.db"; rm -f "$DB16"
echo "CREATE TABLE r(id INTEGER PRIMARY KEY, v REAL);
INSERT INTO r VALUES(1, 1.5);
SELECT dolt_commit('-A','-m','c1');
UPDATE r SET v = 2.5 WHERE id=1;" | $DOLTLITE "$DB16" > /dev/null 2>&1

run_test "diff_real_distinct_values_modified" \
  "SELECT count(*) FROM dolt_diff_r WHERE to_commit='WORKING' AND diff_type='modified';" \
  "1" "$DB16"

DB17="$DLTEST_TMPDIR/test_diff17.db"; rm -f "$DB17"
echo "CREATE TABLE r(id INTEGER PRIMARY KEY, v REAL);
INSERT INTO r VALUES(1, 0.0);
SELECT dolt_commit('-A','-m','c1');
UPDATE r SET v = -0.0 WHERE id=1;
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB17" > /dev/null 2>&1

run_test "diff_stat_real_pos_neg_zero_modified" \
  "SELECT rows_modified FROM dolt_diff_stat('HEAD~1', 'HEAD', 'r');" \
  "1" "$DB17"

DB18="$DLTEST_TMPDIR/test_diff18.db"; rm -f "$DB18"
echo "CREATE TABLE baseline(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','baseline');
CREATE TABLE empty_t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A','-m','create_empty');
DROP TABLE empty_t;
SELECT dolt_commit('-A','-m','drop_empty');" | $DOLTLITE "$DB18" > /dev/null 2>&1

run_test "diff_empty_table_history" \
  "SELECT group_concat(message || '|' || data_change || '|' || schema_change, ',') FROM (SELECT message, data_change, schema_change FROM dolt_diff WHERE table_name || '' = 'empty_t' ORDER BY message);" \
  "create_empty|0|1,drop_empty|0|1" "$DB18"

run_test "diff_empty_table_history_filtered" \
  "SELECT group_concat(message || '|' || data_change || '|' || schema_change, ',') FROM (SELECT message, data_change, schema_change FROM dolt_diff WHERE table_name = 'empty_t' ORDER BY message);" \
  "create_empty|0|1,drop_empty|0|1" "$DB18"

echo "CREATE TABLE empty_working(id INTEGER PRIMARY KEY);" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "diff_empty_table_working" \
  "SELECT data_change || '|' || schema_change FROM dolt_diff WHERE commit_hash='WORKING' AND table_name='empty_working';" \
  "0|1" "$DB18"

DB19="$DLTEST_TMPDIR/test_diff19.db"; rm -f "$DB19"
$DOLTLITE "$DB19" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
INSERT INTO t VALUES(1,1);
CREATE VIEW v1 AS SELECT id FROM t;
SELECT dolt_commit('-Am','c1');
CREATE TABLE newt(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c2 table only');
CREATE INDEX tx ON t(x);
SELECT dolt_commit('-Am','c3 index only');
CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;
SELECT dolt_commit('-Am','c4 trigger');
DROP VIEW v1;
CREATE VIEW v1 AS SELECT id, x FROM t;
SELECT dolt_commit('-Am','c5 view changed');
SQL
run_test "diff_table_added_does_not_list_untouched_view" \
  "SELECT group_concat(DISTINCT table_name) FROM dolt_diff WHERE commit_hash=dolt_hashof('HEAD~3');" \
  "newt" "$DB19"
run_test "diff_index_added_does_not_list_untouched_view" \
  "SELECT group_concat(DISTINCT table_name) FROM dolt_diff WHERE commit_hash=dolt_hashof('HEAD~2');" \
  "t" "$DB19"
run_test "diff_trigger_added_lists_dolt_schemas" \
  "SELECT group_concat(DISTINCT table_name) FROM dolt_diff WHERE commit_hash=dolt_hashof('HEAD~1');" \
  "dolt_schemas" "$DB19"
run_test "diff_view_changed_lists_dolt_schemas" \
  "SELECT group_concat(DISTINCT table_name) FROM dolt_diff WHERE commit_hash=dolt_hashof('HEAD');" \
  "dolt_schemas" "$DB19"
echo "CREATE TABLE later(id INTEGER PRIMARY KEY);" | $DOLTLITE "$DB19" > /dev/null 2>&1
run_test "status_table_added_does_not_list_untouched_view" \
  "SELECT group_concat(table_name||'|'||staged||'|'||status) FROM dolt_status;" \
  "later|0|new table" "$DB19"

# table_name is an ordinary TEXT column, so a filter on it compares like any
# other BINARY comparison and a case variant must not match. Table-name
# *arguments* stay case-insensitive, matching Dolt, but report the catalog's
# spelling rather than echoing what the caller typed.
DB20="$DLTEST_TMPDIR/test_diff_case.db"; rm -f "$DB20"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','init');
INSERT INTO t VALUES(2,'b');" | $DOLTLITE "$DB20" > /dev/null 2>&1

run_test "diff_filter_exact_case_matches" \
  "SELECT count(*) FROM dolt_diff WHERE table_name='t';" \
  "2" "$DB20"
run_test "diff_filter_wrong_case_matches_nothing" \
  "SELECT count(*) FROM dolt_diff WHERE table_name='T';" \
  "0" "$DB20"
run_test "diff_filter_in_list_does_not_double" \
  "SELECT count(*) FROM dolt_diff WHERE table_name IN ('T','t');" \
  "2" "$DB20"
run_test "diff_filter_never_invents_a_table" \
  "SELECT count(*) FROM dolt_diff WHERE table_name NOT IN (SELECT name FROM sqlite_master WHERE type='table');" \
  "0" "$DB20"
# Dolt is inconsistent across these three and DoltLite matches it surface by
# surface: dolt_diff_stat echoes the caller's spelling, while dolt_patch and
# dolt_diff_summary report the catalog's. Verified against Dolt 2.3.3.
run_test "diff_stat_arg_case_insensitive_echoes_caller" \
  "SELECT table_name FROM dolt_diff_stat('HEAD','WORKING','T');" \
  "T" "$DB20"
run_test "diff_summary_arg_is_canonical" \
  "SELECT to_table_name FROM dolt_diff_summary('HEAD','WORKING','T');" \
  "t" "$DB20"
run_test "patch_arg_is_canonical" \
  "SELECT DISTINCT table_name FROM dolt_patch('HEAD','WORKING','T');" \
  "t" "$DB20"

SCH_DB="$DLTEST_TMPDIR/test_diff_schemas.db"; rm -f "$SCH_DB"
cat <<'EOF' | $DOLTLITE "$SCH_DB" >/dev/null 2>&1
CREATE TABLE t(a INT PRIMARY KEY, b TEXT);
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-A','-m','c1');
CREATE VIEW v AS SELECT a FROM t;
EOF
run_test "diff_status_reports_dolt_schemas" \
  "SELECT table_name||'|'||status FROM dolt_status;" \
  "dolt_schemas|new table" "$SCH_DB"
run_test "diff_working_reports_dolt_schemas" \
  "SELECT table_name||'|'||data_change||'|'||schema_change FROM dolt_diff WHERE commit_hash='WORKING';" \
  "dolt_schemas|1|1" "$SCH_DB"
run_test "diff_summary_working_view_added" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('HEAD','WORKING');" \
  "|dolt_schemas|added|1|1" "$SCH_DB"
run_test "diff_stat_working_view_added" \
  "SELECT table_name||'|'||rows_added||'|'||rows_deleted||'|'||rows_modified||'|'||cells_added||'|'||old_row_count||'|'||new_row_count FROM dolt_diff_stat('HEAD','WORKING');" \
  "dolt_schemas|1|0|0|5|0|1" "$SCH_DB"
dltest_run_sql "SELECT dolt_commit('-A','-m','c2');" "$SCH_DB" >/dev/null
run_test "diff_summary_commit_view_added" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type FROM dolt_diff_summary('HEAD~1','HEAD');" \
  "|dolt_schemas|added" "$SCH_DB"

cat <<'EOF' | $DOLTLITE "$SCH_DB" >/dev/null 2>&1
CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT 1; END;
EOF
run_test "diff_summary_working_trigger_added" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('HEAD','WORKING');" \
  "dolt_schemas|dolt_schemas|modified|1|0" "$SCH_DB"
run_test "diff_stat_working_trigger_added" \
  "SELECT table_name||'|'||rows_added||'|'||rows_deleted||'|'||rows_modified FROM dolt_diff_stat('HEAD','WORKING');" \
  "dolt_schemas|1|0|0" "$SCH_DB"
dltest_run_sql "SELECT dolt_commit('-A','-m','c3');" "$SCH_DB" >/dev/null

cat <<'EOF' | $DOLTLITE "$SCH_DB" >/dev/null 2>&1
DROP VIEW v;
CREATE VIEW v AS SELECT a, b FROM t;
EOF
run_test "diff_summary_working_view_replaced" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('HEAD','WORKING');" \
  "dolt_schemas|dolt_schemas|modified|1|0" "$SCH_DB"
run_test "diff_stat_working_view_replaced" \
  "SELECT table_name||'|'||rows_added||'|'||rows_deleted||'|'||rows_modified FROM dolt_diff_stat('HEAD','WORKING');" \
  "dolt_schemas|0|0|1" "$SCH_DB"
dltest_run_sql "SELECT dolt_reset('--hard');" "$SCH_DB" >/dev/null

cat <<'EOF' | $DOLTLITE "$SCH_DB" >/dev/null 2>&1
DROP VIEW v;
DROP TRIGGER tr;
EOF
run_test "diff_summary_working_schemas_dropped" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('HEAD','WORKING');" \
  "dolt_schemas||dropped|1|1" "$SCH_DB"
run_test "diff_stat_working_schemas_dropped" \
  "SELECT table_name||'|'||rows_added||'|'||rows_deleted||'|'||rows_modified||'|'||old_row_count||'|'||new_row_count FROM dolt_diff_stat('HEAD','WORKING');" \
  "dolt_schemas|0|2|0|2|0" "$SCH_DB"
rm -f "$SCH_DB"

IDX_DB="$DLTEST_TMPDIR/test_diff_index_summary.db"; rm -f "$IDX_DB"
cat <<'EOF' | $DOLTLITE "$IDX_DB" >/dev/null 2>&1
CREATE TABLE t(a INT PRIMARY KEY, b TEXT);
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-A','-m','c1');
CREATE INDEX i1 ON t(b);
EOF
run_test "diff_status_index_only_modified" \
  "SELECT table_name||'|'||status FROM dolt_status;" \
  "t|modified" "$IDX_DB"
run_test "diff_working_index_only_schema" \
  "SELECT table_name||'|'||data_change||'|'||schema_change FROM dolt_diff WHERE commit_hash='WORKING';" \
  "t|0|1" "$IDX_DB"
run_test "diff_summary_working_index_only" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('HEAD','WORKING');" \
  "t|t|modified|0|1" "$IDX_DB"
dltest_run_sql "SELECT dolt_commit('-A','-m','c2');" "$IDX_DB" >/dev/null
run_test "diff_summary_commit_index_only" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('HEAD~1','HEAD');" \
  "t|t|modified|0|1" "$IDX_DB"
dltest_run_sql "DROP INDEX i1;" "$IDX_DB" >/dev/null
run_test "diff_summary_working_drop_index" \
  "SELECT from_table_name||'|'||to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('HEAD','WORKING');" \
  "t|t|modified|0|1" "$IDX_DB"
rm -f "$IDX_DB"

# A rename between two commits is a property of those commits, not of the
# live schema or the checked-out branch.
RN_DB="$DLTEST_TMPDIR/test_diff_rename_fixed.db"
rm -f "$RN_DB"
dltest_run_sql "CREATE TABLE t(a INT PRIMARY KEY, b INT); INSERT INTO t VALUES (1,1),(2,2);
SELECT dolt_commit('-Am','c1'); SELECT dolt_tag('tc1');
ALTER TABLE t RENAME TO u; INSERT INTO u VALUES (3,3);
SELECT dolt_commit('-Am','c2'); SELECT dolt_tag('tc2');
ALTER TABLE u ADD COLUMN c INT; SELECT dolt_commit('-am','c3');" "$RN_DB" >/dev/null
RN_Q="SELECT from_table_name||'|'||to_table_name||'|'||diff_type FROM dolt_diff_summary('tc1','tc2');
SELECT from_table_name||'|'||to_table_name||'|'||diff_type FROM dolt_diff_summary('tc2','tc1');
SELECT table_name||'|'||rows_added||'|'||rows_deleted||'|'||rows_unmodified FROM dolt_diff_stat('tc1','tc2');
SELECT from_table_name||'|'||to_table_name FROM dolt_schema_diff('tc1','tc2');"
RN_WANT="t|u|renamed
u|t|renamed
u|1|0|2
t|u"
run_test "rename_fixed_commits_after_later_alter" "$RN_Q" "$RN_WANT" "$RN_DB"
dltest_run_sql "SELECT dolt_checkout('-b','old','tc1');" "$RN_DB" >/dev/null
run_test "rename_fixed_commits_other_branch" \
  "SELECT dolt_checkout('old'); $RN_Q" "0
$RN_WANT" "$RN_DB"
rm -f "$RN_DB"

# -0.0 and 0.0 are different stored bytes. A numeric compare hides that
# from dolt_diff_stat and dolt_patch, and %g prints the negative zero as 0.0.
NEG="$DLTEST_TMPDIR/test_diff_negzero.db"; rm -f "$NEG"
dltest_require "negzero_setup" "$NEG" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB, w INT);
INSERT INTO t VALUES(1,0.0,1);
SELECT dolt_commit('-Am','c1');
UPDATE t SET v=-0.0;
SELECT dolt_commit('-am','c2');
"
run_test "negzero_diff_row" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~1','HEAD');" \
  "1" "$NEG"
run_test "negzero_stat_modified" \
  "SELECT rows_modified||'|'||cells_modified FROM dolt_diff_stat('HEAD~1','HEAD');" \
  "1|1" "$NEG"
run_test "negzero_patch_count" \
  "SELECT count(*) FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type='data';" \
  "1" "$NEG"
run_test_match "negzero_patch_keeps_sign" \
  "SELECT statement FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type='data';" \
  "\"v\"=-0\\.0" "$NEG"
run_test_match "negzero_insert_patch_is_positive" \
  "SELECT statement FROM dolt_patch('HEAD~2','HEAD~1') WHERE diff_type='data';" \
  "1,0\\.0,1" "$NEG"

PLAY="$DLTEST_TMPDIR/test_diff_negzero_play.db"; rm -f "$PLAY"
dltest_require "negzero_play_setup" "$PLAY" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB, w INT);
INSERT INTO t VALUES(1,0.0,1);
"
negzero_stmt=$(dltest_run_sql \
  "SELECT statement FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type='data';" \
  "$NEG" bail)
printf '%s\n' "$negzero_stmt" | "$DOLTLITE" -bail "$PLAY" >/dev/null
run_test "negzero_replay_keeps_sign" \
  "SELECT CASE WHEN atan2(v,-1)<0 THEN 1 ELSE 0 END FROM t;" \
  "1" "$PLAY"

INS="$DLTEST_TMPDIR/test_diff_negzero_ins.db"; rm -f "$INS"
dltest_require "negzero_insert_setup" "$INS" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO t VALUES(1,-0.0);
SELECT dolt_commit('-Am','c1');
"
run_test_match "negzero_insert_patch_keeps_sign" \
  "SELECT statement FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type='data';" \
  "1,-0\\.0" "$INS"
REPLAY="$DLTEST_TMPDIR/test_diff_negzero_replay.db"; rm -f "$REPLAY"
dltest_require "negzero_replay_setup" "$REPLAY" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);"
ins_stmt=$(dltest_run_sql \
  "SELECT statement FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type='data';" \
  "$INS" bail)
printf '%s\n' "$ins_stmt" | "$DOLTLITE" -bail "$REPLAY" >/dev/null
run_test "negzero_insert_replay_keeps_sign" \
  "SELECT CASE WHEN atan2(v,-1)<0 THEN 1 ELSE 0 END FROM t;" \
  "1" "$REPLAY"

rm -f "$NEG" "$PLAY" "$INS" "$REPLAY"
rm -f "$DB" "$DB2" "$DB3" "$DB4" "$DB5" "$DB6" "$DB7" "$DB8" "$DB9" "$DB10" "$DB11" "$DB12" "$DB13" "$DB14" "$DB15" "$DB16" "$DB17" "$DB18" "$DB19" "$DB20"

RDB="$DLTEST_TMPDIR/test_diff_reachability.db"; rm -f "$RDB"
dltest_require "diff_reachability_setup" "$RDB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'c');
SELECT dolt_commit('-A','-m','c3');
INSERT INTO t VALUES(4,'staged');
SELECT dolt_add('t');
INSERT INTO t VALUES(5,'working');
"
RC1=$(dltest_run_sql "SELECT dolt_hashof('HEAD~1');" "$RDB" bail)
RC2=$(dltest_run_sql "SELECT hash FROM dolt_branches WHERE name='feat';" "$RDB" bail)
RC3=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$RDB" bail)

run_test "diff_commit_eq_unreachable" \
  "SELECT count(*) FROM dolt_diff WHERE commit_hash='$RC2';" "0" "$RDB"
run_test "diff_commit_eq_head" \
  "SELECT table_name FROM dolt_diff WHERE commit_hash='$RC3';" "t" "$RDB"
run_test "diff_commit_eq_ancestor" \
  "SELECT table_name FROM dolt_diff WHERE commit_hash='$RC1';" "t" "$RDB"
run_test "diff_commit_eq_working" \
  "SELECT table_name FROM dolt_diff WHERE commit_hash='WORKING';" "t" "$RDB"
run_test "diff_commit_eq_staged" \
  "SELECT table_name FROM dolt_diff WHERE commit_hash='STAGED';" "t" "$RDB"

dltest_require "diff_reachability_merge" "$RDB" "
SELECT dolt_reset('--hard');
SELECT dolt_merge('feat');
"
run_test "diff_commit_eq_merge_second_parent" \
  "SELECT table_name FROM dolt_diff WHERE commit_hash='$RC2';" "t" "$RDB"
rm -f "$RDB"

PCM="$DLTEST_TMPDIR/test_patch_comment.db"
PCMR="$DLTEST_TMPDIR/test_patch_comment_replay.db"
rm -f "$PCM" "$PCMR"
dltest_require "patch_line_comment_setup" "$PCM" "
SELECT dolt_commit('--allow-empty','-m','init');
CREATE TABLE t(id INTEGER PRIMARY KEY);
CREATE VIEW v1 AS SELECT id FROM t -- trailing comment
;
CREATE VIEW v2 AS SELECT id + 1 FROM t;
CREATE VIEW v3 AS SELECT id + 2 FROM t -- trailing;
;
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','add views with comments');
"
run_test "patch_line_comment_ordinary_no_newline" \
  "SELECT instr(statement, char(10)) FROM dolt_patch('HEAD~1','HEAD') WHERE table_name='t' AND diff_type='schema';" \
  "0" "$PCM"
run_test "patch_line_comment_v1_newline_before_semi" \
  "SELECT substr(statement, -2) = char(10) || ';' FROM dolt_patch('HEAD~1','HEAD') WHERE table_name='v1';" \
  "1" "$PCM"
run_test "patch_line_comment_v2_no_newline" \
  "SELECT instr(statement, char(10)) FROM dolt_patch('HEAD~1','HEAD') WHERE table_name='v2';" \
  "0" "$PCM"
run_test "patch_line_comment_v3_newline_before_semi" \
  "SELECT substr(statement, -2) = char(10) || ';' FROM dolt_patch('HEAD~1','HEAD') WHERE table_name='v3';" \
  "1" "$PCM"
patch_sql=$(dltest_run_sql \
  "SELECT group_concat(statement, char(10)) FROM (SELECT statement FROM dolt_patch('HEAD~1','HEAD') ORDER BY statement_order);" \
  "$PCM" bail)
printf '%s\n' "$patch_sql" | "$DOLTLITE" -bail "$PCMR" >/dev/null
run_test "patch_line_comment_replay_v1" "SELECT id FROM v1;" "1" "$PCMR"
run_test "patch_line_comment_replay_v2" "SELECT * FROM v2;" "2" "$PCMR"
run_test "patch_line_comment_replay_v3" "SELECT * FROM v3;" "3" "$PCMR"
rm -f "$PCM" "$PCMR"

PPD="$DLTEST_TMPDIR/test_patch_pushdown.db"
rm -f "$PPD"
dltest_require "patch_diff_type_pushdown_setup" "$PPD" "
SELECT dolt_commit('--allow-empty','-m','init');
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','add t');
"
run_test "patch_diff_type_nul_empty" \
  "SELECT count(*) FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type = char(0);" \
  "0" "$PPD"
run_test "patch_diff_type_data_nul_empty" \
  "SELECT count(*) FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type = 'data' || char(0);" \
  "0" "$PPD"
run_test "patch_diff_type_null_empty" \
  "SELECT count(*) FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type = NULL;" \
  "0" "$PPD"
run_test "patch_diff_type_pushed_statement_order" \
  "SELECT statement_order || '|' || diff_type FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type = 'data';" \
  "1|data" "$PPD"
run_test "patch_diff_type_unpushed_statement_order" \
  "SELECT statement_order || '|' || diff_type FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type || '' = 'data';" \
  "2|data" "$PPD"
run_test_error_match "patch_tvf_arg_nul_still_errors" \
  "SELECT count(*) FROM dolt_patch('HEAD~1','HEAD','t' || char(0)) WHERE diff_type = 'data';" \
  "contains a NUL byte" "$PPD"
rm -f "$PPD"

UBD="$DLTEST_TMPDIR/test_diff_unborn.db"
rm -f "$UBD"
run_test "diff_unborn_empty_unfiltered" \
  "SELECT count(*) FROM dolt_diff;" "0" "$UBD"
run_test "diff_unborn_empty_working" \
  "SELECT count(*) FROM dolt_diff WHERE commit_hash='WORKING';" "0" "$UBD"
run_test "diff_unborn_empty_staged" \
  "SELECT count(*) FROM dolt_diff WHERE commit_hash='STAGED';" "0" "$UBD"

dltest_require "diff_unborn_create_table" "$UBD" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
"
run_test "diff_unborn_working_unfiltered" \
  "SELECT commit_hash||'|'||table_name||'|'||data_change||'|'||schema_change FROM dolt_diff;" \
  "WORKING|t|0|1" "$UBD"
run_test "diff_unborn_working_filtered_commit" \
  "SELECT commit_hash||'|'||table_name||'|'||data_change||'|'||schema_change FROM dolt_diff WHERE commit_hash='WORKING';" \
  "WORKING|t|0|1" "$UBD"
run_test "diff_unborn_working_filtered_table" \
  "SELECT commit_hash||'|'||table_name||'|'||data_change||'|'||schema_change FROM dolt_diff WHERE table_name='t';" \
  "WORKING|t|0|1" "$UBD"

dltest_require "diff_unborn_stage_and_working" "$UBD" "
INSERT INTO t VALUES(1);
SELECT dolt_add('t');
CREATE TABLE u(id INTEGER PRIMARY KEY);
"
run_test "diff_unborn_staged_and_working_unfiltered" \
  "SELECT commit_hash||'|'||table_name||'|'||data_change||'|'||schema_change FROM dolt_diff ORDER BY commit_hash, table_name;" \
  "STAGED|t|1|1
WORKING|u|0|1" "$UBD"
run_test "diff_unborn_staged_filtered" \
  "SELECT commit_hash||'|'||table_name||'|'||data_change||'|'||schema_change FROM dolt_diff WHERE commit_hash='STAGED';" \
  "STAGED|t|1|1" "$UBD"
run_test "diff_unborn_working_after_stage_filtered" \
  "SELECT commit_hash||'|'||table_name||'|'||data_change||'|'||schema_change FROM dolt_diff WHERE commit_hash='WORKING';" \
  "WORKING|u|0|1" "$UBD"
rm -f "$UBD"

# Issue #6271: dolt_diff WHERE table_name = ... pushdown must not let a
# different-case virtual table hijack a regular table of the same name.
VTD="$DLTEST_TMPDIR/test_diff_vtab_case.db"
rm -f "$VTD"
dltest_require "diff_vtab_case_setup" "$VTD" "
CREATE VIRTUAL TABLE MyVtab USING fts5(content);
SELECT dolt_commit('-Am', 'c1');
DROP TABLE MyVtab;
CREATE TABLE myvtab(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'c2');
"
run_test "diff_vtab_case_unpushed_regular" \
  "SELECT table_name FROM dolt_diff WHERE table_name || '' = 'myvtab';" \
  "myvtab" "$VTD"
run_test "diff_vtab_case_pushed_regular" \
  "SELECT table_name FROM dolt_diff WHERE table_name = 'myvtab';" \
  "myvtab" "$VTD"
run_test "diff_vtab_case_unpushed_vtab" \
  "SELECT count(*) FROM dolt_diff WHERE table_name || '' = 'MyVtab';" \
  "2" "$VTD"
run_test "diff_vtab_case_pushed_vtab" \
  "SELECT count(*) FROM dolt_diff WHERE table_name = 'MyVtab';" \
  "2" "$VTD"

dltest_require "diff_vtab_case_reverse" "$VTD" "
DROP TABLE myvtab;
CREATE VIRTUAL TABLE MyVtab USING fts5(content);
SELECT dolt_commit('-Am', 'c3');
"
run_test "diff_vtab_case_reverse_pushed_regular" \
  "SELECT count(*) FROM dolt_diff WHERE table_name = 'myvtab';" \
  "2" "$VTD"
run_test "diff_vtab_case_reverse_unpushed_regular" \
  "SELECT count(*) FROM dolt_diff WHERE table_name || '' = 'myvtab';" \
  "2" "$VTD"
run_test "diff_vtab_case_reverse_pushed_vtab" \
  "SELECT count(*) FROM dolt_diff WHERE table_name = 'MyVtab';" \
  "3" "$VTD"
run_test "diff_vtab_case_reverse_unpushed_vtab" \
  "SELECT count(*) FROM dolt_diff WHERE table_name || '' = 'MyVtab';" \
  "3" "$VTD"

dltest_finish
