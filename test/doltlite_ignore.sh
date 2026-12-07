#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite dolt_ignore Tests ==="

DB="$DLTEST_TMPDIR/test_ignore.db"
rm -f "$DB"

run_test "fresh_select_empty" \
  "SELECT count(*) FROM dolt_ignore;" \
  "0" "$DB"

run_test "fresh_not_materialized" \
  "SELECT count(*) FROM sqlite_master WHERE name='dolt_ignore';
   SELECT count(*) FROM dolt_status;" \
  "0
0" "$DB"

rm -f "$DB"
DB="$DLTEST_TMPDIR/test_ignore_fail_begin.db"
rm -f "$DB"

run_test "failed_insert_inside_begin_leaves_nothing" \
  "BEGIN;
   INSERT INTO dolt_ignore VALUES(NULL, 1);
   COMMIT;
   SELECT count(*) FROM sqlite_master WHERE name='dolt_ignore';
   SELECT count(*) FROM dolt_status;
   SELECT count(*) FROM dolt_ignore;" \
  "Error near line 2: NOT NULL constraint failed: dolt_ignore.pattern
0
0
0" "$DB"

run_test "failed_insert_inside_begin_reopen" \
  "SELECT count(*) FROM sqlite_master WHERE name='dolt_ignore';
   SELECT count(*) FROM dolt_status;" \
  "0
0" "$DB"

rm -f "$DB"
DB="$DLTEST_TMPDIR/test_ignore.db"
rm -f "$DB"

run_test "fresh_schema" \
  "SELECT name, type, \"notnull\", pk FROM pragma_table_info('dolt_ignore');" \
  "pattern|TEXT|1|1
ignored|TINYINT|1|0" "$DB"

run_test "insert_materializes" \
  "INSERT INTO dolt_ignore VALUES('tmp_*', 1);
   SELECT * FROM dolt_ignore;" \
  "tmp_*|1" "$DB"

run_test "status_new_table" \
  "SELECT table_name, staged, status FROM dolt_status;" \
  "dolt_ignore|0|new table" "$DB"

run_test "visible_in_sqlite_master" \
  "SELECT count(*) FROM sqlite_master WHERE name='dolt_ignore' AND type='table';" \
  "1" "$DB"

run_test_error_match "dup_pk_rejected" \
  "INSERT INTO dolt_ignore VALUES('tmp_*', 0);" \
  "UNIQUE constraint failed: dolt_ignore.pattern" "$DB"

run_test_error_match "null_pattern_rejected" \
  "INSERT INTO dolt_ignore VALUES(NULL, 1);" \
  "NOT NULL constraint failed: dolt_ignore.pattern" "$DB"

run_test "insert_or_ignore_dup" \
  "INSERT OR IGNORE INTO dolt_ignore VALUES('tmp_*', 0);
   SELECT ignored FROM dolt_ignore WHERE pattern='tmp_*';" \
  "1" "$DB"

run_test "update_replace_delete" \
  "INSERT INTO dolt_ignore VALUES('keep_me', 0);
   UPDATE dolt_ignore SET ignored=1 WHERE pattern='keep_me';
   REPLACE INTO dolt_ignore VALUES('tmp_*', 0);
   DELETE FROM dolt_ignore WHERE pattern='keep_me';
   SELECT * FROM dolt_ignore;" \
  "tmp_*|0" "$DB"

run_test "add_respects_ignore" \
  "UPDATE dolt_ignore SET ignored=1 WHERE pattern='tmp_*';
   CREATE TABLE tmp_secret(id INTEGER PRIMARY KEY);
   CREATE TABLE keep(id INTEGER PRIMARY KEY);
   INSERT INTO keep VALUES(1);
   SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
dolt_ignore|1|new table
keep|1|new table" "$DB"

run_test "commit_ignore" \
  "SELECT dolt_commit('-m','ignore tmp') IS NOT NULL;
   SELECT count(*) FROM dolt_status;" \
  "1
0" "$DB"

run_test "drop_falls_back_to_module" \
  "DROP TABLE dolt_ignore;
   SELECT count(*) FROM dolt_ignore;
   SELECT count(*) FROM sqlite_master WHERE name='dolt_ignore';" \
  "0
0" "$DB"

DB2="$DLTEST_TMPDIR/test_ignore_case.db"
rm -f "$DB2"

run_test "patterns_are_case_sensitive" \
  "INSERT INTO dolt_ignore VALUES('TMP_*', 1);
   CREATE TABLE tmp_a(id INTEGER PRIMARY KEY);
   SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
dolt_ignore|1|new table
tmp_a|1|new table" "$DB2"

DB4="$DLTEST_TMPDIR/test_ignore_utf8.db"
rm -f "$DB4"

run_test "question_mark_matches_utf8_character" \
  "INSERT INTO dolt_ignore VALUES('tmp_?', 1);
   CREATE TABLE \"tmp_é\"(id INTEGER PRIMARY KEY);
   CREATE TABLE tmp_xy(id INTEGER PRIMARY KEY);
   SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
dolt_ignore|1|new table
tmp_xy|1|new table" "$DB4"

DB3="$DLTEST_TMPDIR/test_ignore_specificity.db"
rm -f "$DB3"

run_test_error_match "incomparable_patterns_conflict" \
  "INSERT INTO dolt_ignore VALUES('a*bc', 1),('ab*', 0);
   CREATE TABLE abxbc(id INTEGER PRIMARY KEY);
   SELECT dolt_add('-A');" \
  "matches conflicting patterns" "$DB3"

DB5="$DLTEST_TMPDIR/test_ignore_force.db"
rm -f "$DB5"

run_test "force_add_named_ignored" \
  "INSERT INTO dolt_ignore VALUES('tmp_*', 1);
   CREATE TABLE tmp_secret(id INTEGER PRIMARY KEY);
   CREATE TABLE keep(id INTEGER PRIMARY KEY);
   SELECT dolt_add('-f', 'tmp_secret');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
dolt_ignore|0|new table
keep|0|new table
tmp_secret|1|new table" "$DB5"

run_test "force_added_table_commits" \
  "SELECT dolt_add('dolt_ignore', 'keep');
   SELECT dolt_commit('-m','forced') IS NOT NULL;
   SELECT count(*) FROM dolt_status;
   INSERT INTO tmp_secret VALUES(1);
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
1
0
tmp_secret|0|modified" "$DB5"

DB6="$DLTEST_TMPDIR/test_ignore_force_all.db"
rm -f "$DB6"

run_test "force_add_all_stages_ignored" \
  "INSERT INTO dolt_ignore VALUES('tmp_*', 1);
   CREATE TABLE tmp_secret(id INTEGER PRIMARY KEY);
   CREATE TABLE keep(id INTEGER PRIMARY KEY);
   SELECT dolt_add('-A', '-f');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
dolt_ignore|1|new table
keep|1|new table
tmp_secret|1|new table" "$DB6"

DB7="$DLTEST_TMPDIR/test_ignore_force_dot.db"
rm -f "$DB7"

run_test "force_add_dot_stages_ignored" \
  "INSERT INTO dolt_ignore VALUES('tmp_*', 1);
   CREATE TABLE tmp_secret(id INTEGER PRIMARY KEY);
   SELECT dolt_add('--force', '.');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
dolt_ignore|1|new table
tmp_secret|1|new table" "$DB7"

run_test_error_match "force_requires_name" \
  "SELECT dolt_add('-f');" \
  "requires table name" "$DB7"

DB8="$DLTEST_TMPDIR/test_ignore_dropped.db"
rm -f "$DB8"

run_test "add_all_preserves_dropped_ignored_table" \
  "CREATE TABLE tracked(id INT PRIMARY KEY);
   INSERT INTO tracked VALUES(1);
   SELECT dolt_add('-A');
   SELECT dolt_commit('-m','base') IS NOT NULL;
   INSERT INTO dolt_ignore VALUES('ig_*',1);
   CREATE TABLE ig_one(id INT);
   SELECT dolt_add('-f','ig_one');
   SELECT dolt_add('dolt_ignore');
   SELECT dolt_commit('-m','forced') IS NOT NULL;
   DROP TABLE ig_one;
   SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged;" \
  "0
1
0
0
1
0
ig_one|0|deleted" "$DB8"

run_test "dropped_ignored_state_survives_reopen" \
  "SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged;" \
  "ig_one|0|deleted" "$DB8"

run_test "commit_after_preserved_ignored_drop" \
  "UPDATE tracked SET id=2;
   SELECT dolt_add('-A');
   SELECT dolt_commit('-m','tracked update') IS NOT NULL;
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged;" \
  "0
1
ig_one|0|deleted" "$DB8"

run_test "force_add_all_stages_dropped_ignored_table" \
  "SELECT dolt_add('-A','-f');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged;" \
  "0
ig_one|1|deleted" "$DB8"

rm -f "$DB" "$DB2" "$DB3" "$DB4" "$DB5" "$DB6" "$DB7" "$DB8"

DIFF_DB="$DLTEST_TMPDIR/test_ignore_working_diff.db"
rm -f "$DIFF_DB"
echo "CREATE TABLE keep(id INTEGER PRIMARY KEY);
INSERT INTO keep VALUES(1);
SELECT dolt_commit('-Am','seed');
INSERT INTO dolt_ignore VALUES('tmp_*', 1);
CREATE TABLE tmp_secret(id INTEGER PRIMARY KEY);
INSERT INTO tmp_secret VALUES(1);" | $DOLTLITE "$DIFF_DB" >/dev/null

run_test "working_diff_hides_ignored_untracked" \
  "SELECT table_name FROM dolt_diff WHERE commit_hash='WORKING' ORDER BY table_name;" \
  "dolt_ignore" "$DIFF_DB"

run_test "diff_summary_hides_ignored_untracked" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type
     FROM dolt_diff_summary('HEAD','WORKING') ORDER BY to_table_name;" \
  "|dolt_ignore|added" "$DIFF_DB"

run_test "diff_stat_still_lists_ignored_untracked" \
  "SELECT table_name FROM dolt_diff_stat('HEAD','WORKING') ORDER BY table_name;" \
  $'dolt_ignore\ntmp_secret' "$DIFF_DB"

run_test "diff_summary_named_ignored_table_empty" \
  "SELECT count(*) FROM dolt_diff_summary('HEAD','WORKING','tmp_secret');" \
  "0" "$DIFF_DB"

HIST_DB="$DLTEST_TMPDIR/test_ignore_commit_diff.db"
rm -f "$HIST_DB"
echo "CREATE TABLE keep(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c1');
INSERT INTO dolt_ignore VALUES('tmp_*', 1);
CREATE TABLE tmp_secret(id INTEGER PRIMARY KEY);
INSERT INTO tmp_secret VALUES(1);
SELECT dolt_add('-f','tmp_secret');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','c2');" | $DOLTLITE "$HIST_DB" >/dev/null

run_test "commit_diff_summary_keeps_ignored_table" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type
     FROM dolt_diff_summary('HEAD~1','HEAD') ORDER BY to_table_name;" \
  $'|dolt_ignore|added\n|tmp_secret|added' "$HIST_DB"

# Issue #6247: dolt_diff_summary must not hide dropped tracked tables or
# force-staged tables matching dolt_ignore; only untracked WORKING-only tables
# are ignored.
DROP_IG_DB="$DLTEST_TMPDIR/test_ignore_drop_summary.db"
rm -f "$DROP_IG_DB"
echo "CREATE TABLE ig_one(id INTEGER PRIMARY KEY);
INSERT INTO ig_one VALUES(1);
INSERT INTO dolt_ignore VALUES('ig_*', 1);
SELECT dolt_add('-f', 'ig_one');
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'c1');
DROP TABLE ig_one;" | $DOLTLITE "$DROP_IG_DB" >/dev/null

run_test "diff_summary_shows_dropped_tracked_ignored_table" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type || '|' || data_change || '|' || schema_change
     FROM dolt_diff_summary('HEAD','WORKING');" \
  "ig_one||dropped|1|1" "$DROP_IG_DB"

run_test "diff_summary_reverse_shows_dropped_tracked_ignored_table" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type || '|' || data_change || '|' || schema_change
     FROM dolt_diff_summary('WORKING','HEAD');" \
  "|ig_one|added|1|1" "$DROP_IG_DB"

STAGE_IG_DB="$DLTEST_TMPDIR/test_ignore_staged_summary.db"
rm -f "$STAGE_IG_DB"
echo "CREATE TABLE keep(id INTEGER PRIMARY KEY);
INSERT INTO dolt_ignore VALUES('ig_*', 1);
SELECT dolt_commit('-Am', 'c1');
CREATE TABLE ig_staged(id INTEGER PRIMARY KEY);
CREATE TABLE ig_untracked(id INTEGER PRIMARY KEY);
SELECT dolt_add('-f', 'ig_staged');" | $DOLTLITE "$STAGE_IG_DB" >/dev/null

run_test "diff_summary_shows_force_staged_ignored_in_staged" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type
     FROM dolt_diff_summary('HEAD','STAGED') ORDER BY to_table_name;" \
  "|ig_staged|added" "$STAGE_IG_DB"

run_test "diff_summary_shows_force_staged_hides_untracked_in_working" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type
     FROM dolt_diff_summary('HEAD','WORKING') ORDER BY to_table_name;" \
  "|ig_staged|added" "$STAGE_IG_DB"

run_test "diff_summary_working_to_head_shows_force_staged_hides_untracked" \
  "SELECT coalesce(from_table_name,'') || '|' || coalesce(to_table_name,'') || '|' || diff_type
     FROM dolt_diff_summary('WORKING','HEAD') ORDER BY from_table_name;" \
  "ig_staged||dropped" "$STAGE_IG_DB"

run_test "diff_summary_staged_to_working_hides_untracked" \
  "SELECT count(*) FROM dolt_diff_summary('STAGED','WORKING');" \
  "0" "$STAGE_IG_DB"

dltest_finish
