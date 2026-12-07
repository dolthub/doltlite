#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Diff Across ALTER TABLE Tests ==="
echo ""

DB1="$DLTEST_TMPDIR/test_diff_alter1.db"; rm -f "$DB1"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t VALUES(1,'alice'),(2,'bob'),(3,'carol');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB1" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN age INTEGER;" | $DOLTLITE "$DB1" > /dev/null 2>&1

run_test "alter_add_col_no_data_change" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "0" "$DB1"

echo "UPDATE t SET age=30 WHERE id=1;" | $DOLTLITE "$DB1" > /dev/null 2>&1

run_test "alter_only_updated_row_in_diff" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "1" "$DB1"

run_test "alter_updated_row_is_modify" \
  "SELECT diff_type || '|' || coalesce(to_id, from_id) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "modified|1" "$DB1"

echo "SELECT dolt_commit('-A','-m','add age column and update alice');" | $DOLTLITE "$DB1" > /dev/null 2>&1

run_test "alter_cross_commit_count" \
  "SELECT coalesce(sum(rows_added + rows_deleted + rows_modified), 0) FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1), 't');" \
  "1" "$DB1"

run_test "alter_cross_commit_type" \
  "SELECT rows_modified FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1), 't');" \
  "1" "$DB1"

DB2="$DLTEST_TMPDIR/test_diff_alter2.db"; rm -f "$DB2"

echo "CREATE TABLE items(id INTEGER PRIMARY KEY, label TEXT);
INSERT INTO items VALUES(1,'hat'),(2,'coat');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB2" > /dev/null 2>&1

echo "ALTER TABLE items ADD COLUMN price REAL;
ALTER TABLE items ADD COLUMN qty INTEGER;" | $DOLTLITE "$DB2" > /dev/null 2>&1

run_test "multi_add_col_no_change" \
  "SELECT count(*) FROM dolt_diff_items WHERE to_commit='WORKING';" \
  "0" "$DB2"

echo "UPDATE items SET price=9.99, qty=5 WHERE id=2;" | $DOLTLITE "$DB2" > /dev/null 2>&1

run_test "multi_add_col_one_update" \
  "SELECT count(*) FROM dolt_diff_items WHERE to_commit='WORKING';" \
  "1" "$DB2"

run_test "multi_add_col_correct_row" \
  "SELECT coalesce(to_id, from_id) FROM dolt_diff_items WHERE to_commit='WORKING';" \
  "2" "$DB2"

echo "SELECT dolt_commit('-A','-m','update coat price');" | $DOLTLITE "$DB2" > /dev/null 2>&1

run_test "diff_table_across_alter_count" \
  "SELECT count(*) FROM dolt_diff_items WHERE diff_type='modified';" \
  "1" "$DB2"

DB3="$DLTEST_TMPDIR/test_diff_alter3.db"; rm -f "$DB3"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB3" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN w TEXT;
INSERT INTO t VALUES(2,'y','z');" | $DOLTLITE "$DB3" > /dev/null 2>&1

run_test "insert_after_alter_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "1" "$DB3"

run_test "insert_after_alter_type" \
  "SELECT diff_type || '|' || coalesce(to_id, from_id) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "added|2" "$DB3"

DB4="$DLTEST_TMPDIR/test_diff_alter4.db"; rm -f "$DB4"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB4" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN extra TEXT;
DELETE FROM t WHERE id=1;" | $DOLTLITE "$DB4" > /dev/null 2>&1

run_test "delete_after_alter_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "1" "$DB4"

run_test "delete_after_alter_type" \
  "SELECT diff_type || '|' || coalesce(to_id, from_id) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "removed|1" "$DB4"

DB5="$DLTEST_TMPDIR/test_diff_alter5.db"; rm -f "$DB5"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO t VALUES(1,'alice'),(2,'bob');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feature');" | $DOLTLITE "$DB5" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN age INTEGER;
UPDATE t SET age=30 WHERE id=1;
SELECT dolt_commit('-A','-m','add age on main');" | $DOLTLITE "$DB5" > /dev/null 2>&1

echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "UPDATE t SET name='BOB' WHERE id=2;
SELECT dolt_commit('-A','-m','update bob on feature');" | $DOLTLITE "$DB5/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB5" > /dev/null 2>&1

run_test_match "merge_after_alter_no_crash" \
  "SELECT dolt_merge('feature');" \
  "^[0-9a-f]{40}$" "$DB5"

run_test "merge_after_alter_preserves_both_branches" \
  "SELECT (SELECT age FROM t WHERE id=1) || '|' || (SELECT name FROM t WHERE id=2);" \
  "30|BOB" "$DB5"

run_test_match "diff_after_merge_works" \
  "SELECT coalesce(sum(rows_added + rows_deleted + rows_modified), 0) FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1), 't');" \
  "^[0-9]+$" "$DB5"

DB12="$DLTEST_TMPDIR/test_diff_alter12.db"; rm -f "$DB12"

# The first read caches the diff table. A later ALTER on that connection
# must still expose the new column and the edited value.
run_test_lastline "diff_columns_follow_add_column" "
CREATE TABLE t(id INT PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','base');
SELECT to_id, to_v, diff_type FROM dolt_diff_t;
SELECT rows_modified FROM dolt_diff_stat('HEAD','WORKING','t');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='q' WHERE id=1;
SELECT rows_modified FROM dolt_diff_stat('HEAD','WORKING','t');
SELECT to_id || '|' || to_v || '|' || to_extra || '|' || diff_type
  FROM dolt_diff_t WHERE to_commit='WORKING';
" "1|a|q|modified" "$DB12"

DB13="$DLTEST_TMPDIR/test_diff_alter13.db"; rm -f "$DB13"

run_test_lastline "diff_columns_follow_drop_column" "
CREATE TABLE t(id INT PRIMARY KEY, v TEXT, extra TEXT);
INSERT INTO t VALUES(1,'a','q');
SELECT dolt_commit('-Am','base');
SELECT to_extra FROM dolt_diff_t;
ALTER TABLE t DROP COLUMN extra;
UPDATE t SET v='b' WHERE id=1;
SELECT group_concat(name, ',') FROM pragma_table_info('dolt_diff_t');
" "to_id,to_v,to_commit,to_commit_date,from_id,from_v,from_commit,from_commit_date,diff_type" "$DB13"

DB6="$DLTEST_TMPDIR/test_diff_alter6.db"; rm -f "$DB6"

echo "CREATE TABLE t(a TEXT, b INT, PRIMARY KEY(a,b));
INSERT INTO t VALUES('x',1),('y',2);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES('m',9);
SELECT dolt_commit('-A','-m','main2');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN c TEXT;
UPDATE t SET c='z' WHERE a='x';
SELECT dolt_commit('-A','-m','feat2');" | $DOLTLITE "$DB6" > /dev/null 2>&1

run_test "pk_covering_add_col_diff_row" \
  "SELECT dolt_checkout('feat'); SELECT from_a || '|' || from_b || '|' || coalesce(from_c,'NULL') || ' -> ' || to_a || '|' || to_b || '|' || to_c || ' ' || diff_type FROM dolt_diff_t('HEAD~1','HEAD');" \
  "0
x|1|NULL -> x|1|z modified" "$DB6"

run_test "pk_covering_add_col_diff_stat" \
  "SELECT dolt_checkout('feat'); SELECT rows_modified FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "0
1" "$DB6"

run_test "pk_covering_add_col_diff_summary" \
  "SELECT dolt_checkout('feat'); SELECT diff_type || '|' || data_change FROM dolt_diff_summary('HEAD~1','HEAD');" \
  "0
modified|1" "$DB6"

run_test_match "pk_covering_add_col_patch_emits_update" \
  "SELECT dolt_checkout('feat'); SELECT statement FROM dolt_patch('HEAD~1','HEAD');" \
  "^UPDATE \"t\" SET \"c\"='z' WHERE \"a\"='x' AND \"b\"=1;$" "$DB6"

run_test "pk_covering_add_col_merge" \
  "SELECT length(dolt_merge('feat')); SELECT a || '|' || b || '|' || coalesce(c,'NULL') FROM t ORDER BY a;" \
  "40
m|9|NULL
x|1|z
y|2|NULL" "$DB6"

DB7="$DLTEST_TMPDIR/test_diff_alter7.db"; rm -f "$DB7"

echo "CREATE TABLE t(a TEXT PRIMARY KEY) WITHOUT ROWID;
INSERT INTO t VALUES('x'),('y');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES('m');
SELECT dolt_commit('-A','-m','main2');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN c INT DEFAULT 7;
SELECT dolt_commit('-A','-m','feat2');" | $DOLTLITE "$DB7" > /dev/null 2>&1

run_test "pk_covering_add_col_default_cherry_pick" \
  "SELECT length(dolt_cherry_pick('feat')); SELECT a || '|' || c FROM t ORDER BY a;" \
  "40
m|7
x|7
y|7" "$DB7"

DB8="$DLTEST_TMPDIR/test_diff_alter8.db"; rm -f "$DB8"

echo "CREATE TABLE rowid_t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE text_pk_t(id TEXT PRIMARY KEY, v TEXT);
CREATE TABLE clustered_t(a TEXT, b INT, v TEXT, PRIMARY KEY(a,b)) WITHOUT ROWID;
INSERT INTO rowid_t VALUES(1,'a'),(2,'b');
INSERT INTO text_pk_t VALUES('a','a'),('b','b');
INSERT INTO clustered_t VALUES('a',1,'a'),('b',2,'b');
SELECT dolt_commit('-A','-m','base');
ALTER TABLE rowid_t ADD COLUMN added INT;
ALTER TABLE text_pk_t ADD COLUMN added INT;
ALTER TABLE clustered_t ADD COLUMN added INT;
SELECT dolt_commit('-A','-m','add columns');" | $DOLTLITE "$DB8" > /dev/null 2>&1

run_test "added_null_rowid_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('rowid_t') AS v;
   UPDATE rowid_t SET added=NULL WHERE id=2;
   SELECT v=dolt_hashof_table('rowid_t') FROM h;" \
  "1" "$DB8"

run_test "added_null_text_pk_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('text_pk_t') AS v;
   UPDATE text_pk_t SET added=NULL WHERE id='b';
   SELECT v=dolt_hashof_table('text_pk_t') FROM h;" \
  "1" "$DB8"

run_test "added_null_clustered_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('clustered_t') AS v;
   UPDATE clustered_t SET added=NULL WHERE a='b' AND b=2;
   SELECT v=dolt_hashof_table('clustered_t') FROM h;" \
  "1" "$DB8"

run_test "added_null_status_clean" \
  "SELECT count(*) FROM dolt_status;" \
  "0" "$DB8"

run_test "added_null_diff_empty" \
  "SELECT (SELECT count(*) FROM dolt_diff_rowid_t('HEAD','WORKING'))
        + (SELECT count(*) FROM dolt_diff_text_pk_t('HEAD','WORKING'))
        + (SELECT count(*) FROM dolt_diff_clustered_t('HEAD','WORKING'));" \
  "0" "$DB8"

run_test "added_null_diff_stat_empty" \
  "SELECT coalesce(sum(rows_added + rows_deleted + rows_modified), 0)
     FROM dolt_diff_stat('HEAD','WORKING');" \
  "0" "$DB8"

run_test "added_null_patch_empty" \
  "SELECT count(*) FROM dolt_patch('HEAD','WORKING');" \
  "0" "$DB8"

run_test "added_null_blame_unchanged" \
  "SELECT group_concat(message, ',') FROM (
     SELECT message FROM dolt_blame_rowid_t ORDER BY id
   );" \
  "base,base" "$DB8"

run_test_error_match "added_null_cannot_commit" \
  "SELECT dolt_commit('-A','-m','content-free');" \
  "nothing to commit" "$DB8"

DB9="$DLTEST_TMPDIR/test_diff_alter9.db"; rm -f "$DB9"

# DROP COLUMN shortens the stored record. Keeping the longer legacy bytes for a
# "semantically unchanged" row leaves the dropped value in storage, and the next
# ADD COLUMN reads it back in place of the new column's default.
echo "CREATE TABLE t(k TEXT PRIMARY KEY, a INT, x TEXT);
INSERT INTO t(k,a) VALUES('n1',1),('n2',2);
UPDATE t SET x='v' WHERE k='n2';
SELECT dolt_commit('-A','-m','base');
ALTER TABLE t DROP COLUMN x;
ALTER TABLE t ADD COLUMN y INT DEFAULT 7;" | $DOLTLITE "$DB9" > /dev/null 2>&1

run_test "dropcol_then_addcol_default_applies" \
  "SELECT group_concat(k || '=' || coalesce(y,'NULL'), ' ') FROM t;" \
  "n1=7 n2=7" "$DB9"

echo "SELECT dolt_commit('-A','-m','drop then add');" | $DOLTLITE "$DB9" > /dev/null 2>&1

run_test "dropcol_then_addcol_default_survives_commit" \
  "SELECT group_concat(k || '=' || coalesce(y,'NULL'), ' ') FROM t;" \
  "n1=7 n2=7" "$DB9"

DB10="$DLTEST_TMPDIR/test_diff_alter10.db"; rm -f "$DB10"

echo "CREATE TABLE t(k TEXT PRIMARY KEY, a INT, x TEXT);
INSERT INTO t(k,a) VALUES('n1',1);
SELECT dolt_commit('-A','-m','base');
ALTER TABLE t DROP COLUMN x;" | $DOLTLITE "$DB10" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN y INT NOT NULL DEFAULT 0;" | $DOLTLITE "$DB10" > /dev/null 2>&1

run_test "dropcol_then_addcol_not_null_default_accepted" \
  "SELECT y FROM t;" \
  "0" "$DB10"

DB11="$DLTEST_TMPDIR/test_diff_alter11.db"; rm -f "$DB11"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, x TEXT);
INSERT INTO t(id,a) VALUES(1,1);
SELECT dolt_commit('-A','-m','base');
ALTER TABLE t DROP COLUMN x;
ALTER TABLE t ADD COLUMN y TEXT DEFAULT 'dflt';" | $DOLTLITE "$DB11" > /dev/null 2>&1

run_test "dropcol_then_addcol_default_rowid_table" \
  "SELECT quote(y) FROM t;" \
  "'dflt'" "$DB11"

DB14="$DLTEST_TMPDIR/test_diff_alter14.db"; rm -f "$DB14"

echo "CREATE TABLE t(id INT NOT NULL, v INT NOT NULL, PRIMARY KEY(id));
INSERT INTO t VALUES (1, 1);
SELECT dolt_commit('-A','-m','c1');
CREATE TABLE t_new(id INT NOT NULL, v INT NOT NULL, PRIMARY KEY(id, v));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','widen_pk');" | $DOLTLITE "$DB14" > /dev/null 2>&1

run_test "pk_widen_diff_stat_empty_row" \
  "SELECT rows_unmodified||','||rows_added||','||rows_deleted||','||rows_modified||','||cells_added||','||cells_deleted||','||cells_modified||','||old_row_count||','||new_row_count||','||old_cell_count||','||new_cell_count FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "0,0,0,0,0,0,0,0,0,0,0" "$DB14"

run_test "pk_widen_diff_summary_omits_table" \
  "SELECT count(*) FROM dolt_diff_summary('HEAD~1','HEAD');" \
  "0" "$DB14"

run_test_error_match "pk_widen_diff_summary_names_table" \
  "SELECT * FROM dolt_diff_summary('HEAD~1','HEAD','t');" \
  "failed to compute diff summary for table t: primary key set changed" "$DB14"

# Rewriting an unchanged row after ADD COLUMN by REPLACE, or by DELETE and
# INSERT in one transaction, must keep the stored short record the same way an
# UPDATE does.
DB15="$DLTEST_TMPDIR/test_diff_alter15.db"; rm -f "$DB15"
echo "CREATE TABLE rowid_t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE text_pk_t(id TEXT PRIMARY KEY, v TEXT);
CREATE TABLE clustered_t(a TEXT, b INT, v TEXT, PRIMARY KEY(a,b)) WITHOUT ROWID;
INSERT INTO rowid_t VALUES(1,'a'),(2,'b');
INSERT INTO text_pk_t VALUES('a','a'),('b','b');
INSERT INTO clustered_t VALUES('a',1,'a'),('b',2,'b');
SELECT dolt_commit('-A','-m','base');
ALTER TABLE rowid_t ADD COLUMN added INT;
ALTER TABLE text_pk_t ADD COLUMN added INT;
ALTER TABLE clustered_t ADD COLUMN added INT;
SELECT dolt_commit('-A','-m','add columns');" | $DOLTLITE "$DB15" > /dev/null 2>&1

run_test "replace_unchanged_rowid_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('rowid_t') AS v;
   REPLACE INTO rowid_t VALUES(2,'b',NULL);
   SELECT v=dolt_hashof_table('rowid_t') FROM h;" \
  "1" "$DB15"

run_test "delete_insert_unchanged_rowid_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('rowid_t') AS v;
   BEGIN;
   DELETE FROM rowid_t WHERE id=1;
   INSERT INTO rowid_t VALUES(1,'a',NULL);
   COMMIT;
   SELECT v=dolt_hashof_table('rowid_t') FROM h;" \
  "1" "$DB15"

run_test "replace_unchanged_text_pk_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('text_pk_t') AS v;
   REPLACE INTO text_pk_t VALUES('b','b',NULL);
   SELECT v=dolt_hashof_table('text_pk_t') FROM h;" \
  "1" "$DB15"

run_test "delete_insert_unchanged_clustered_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('clustered_t') AS v;
   BEGIN;
   DELETE FROM clustered_t WHERE a='b' AND b=2;
   INSERT INTO clustered_t VALUES('b',2,'b',NULL);
   COMMIT;
   SELECT v=dolt_hashof_table('clustered_t') FROM h;" \
  "1" "$DB15"

run_test "replace_unchanged_status_clean" \
  "SELECT count(*) FROM dolt_status;" \
  "0" "$DB15"

run_test_error_match "replace_unchanged_nothing_to_commit" \
  "SELECT dolt_commit('-am','phantom');" \
  "nothing to commit" "$DB15"

# Across statements the stored short record is gone. Writing the added column
# back as NULL must still hash as the pre-write row: an absent field reads
# as NULL, so the value is stored by leaving it out.
DB16="$DLTEST_TMPDIR/test_diff_alter16.db"; rm -f "$DB16"
echo "CREATE TABLE rowid_t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE text_pk_t(id TEXT PRIMARY KEY, v TEXT);
CREATE TABLE clustered_t(a TEXT, b INT, v TEXT, PRIMARY KEY(a,b)) WITHOUT ROWID;
INSERT INTO rowid_t VALUES(1,'a'),(2,'b');
INSERT INTO text_pk_t VALUES('a','a'),('b','b');
INSERT INTO clustered_t VALUES('a',1,'a'),('b',2,'b');
SELECT dolt_commit('-A','-m','base');
ALTER TABLE rowid_t ADD COLUMN added INT;
ALTER TABLE text_pk_t ADD COLUMN added INT;
ALTER TABLE clustered_t ADD COLUMN added INT;
SELECT dolt_commit('-A','-m','add columns');" | $DOLTLITE "$DB16" > /dev/null 2>&1

run_test "delete_insert_across_stmt_rowid_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('rowid_t') AS v;
   DELETE FROM rowid_t WHERE id=2;
   INSERT INTO rowid_t VALUES(2,'b',NULL);
   SELECT v=dolt_hashof_table('rowid_t') FROM h;" \
  "1" "$DB16"

run_test "delete_insert_across_stmt_rowid_reads_null" \
  "SELECT added IS NULL FROM rowid_t WHERE id=2;" \
  "1" "$DB16"

run_test "update_away_and_back_rowid_hash_stable" \
  "CREATE TEMP TABLE h2 AS SELECT dolt_hashof_table('rowid_t') AS v;
   UPDATE rowid_t SET v='x' WHERE id=2;
   UPDATE rowid_t SET v='b' WHERE id=2;
   SELECT v=dolt_hashof_table('rowid_t') FROM h2;" \
  "1" "$DB16"

run_test "delete_insert_across_stmt_text_pk_hash_stable" \
  "CREATE TEMP TABLE h3 AS SELECT dolt_hashof_table('text_pk_t') AS v;
   DELETE FROM text_pk_t WHERE id='b';
   INSERT INTO text_pk_t VALUES('b','b',NULL);
   SELECT v=dolt_hashof_table('text_pk_t') FROM h3;" \
  "1" "$DB16"

run_test "delete_insert_across_stmt_clustered_hash_stable" \
  "CREATE TEMP TABLE h4 AS SELECT dolt_hashof_table('clustered_t') AS v;
   DELETE FROM clustered_t WHERE a='b' AND b=2;
   INSERT INTO clustered_t VALUES('b',2,'b',NULL);
   SELECT v=dolt_hashof_table('clustered_t') FROM h4;" \
  "1" "$DB16"

run_test "rewrite_added_null_status_clean" \
  "SELECT count(*) FROM dolt_status;" \
  "0" "$DB16"

run_test_error_match "rewrite_added_null_nothing_to_commit" \
  "SELECT dolt_commit('-am','phantom');" \
  "nothing to commit" "$DB16"

run_test "added_column_real_value_is_modified" \
  "UPDATE rowid_t SET added=7 WHERE id=2;
   SELECT added FROM rowid_t WHERE id=2;
   SELECT count(*) FROM dolt_status;" \
  "7
1" "$DB16"

DB17="$DLTEST_TMPDIR/test_diff_alter17.db"; rm -f "$DB17"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-A','-m','base');
ALTER TABLE t ADD COLUMN w INT DEFAULT 5;
SELECT dolt_commit('-A','-m','add default');" | $DOLTLITE "$DB17" > /dev/null 2>&1

run_test "materialized_default_survives_roundtrip" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('t') AS v;
   UPDATE t SET v='x' WHERE id=2;
   UPDATE t SET v='b' WHERE id=2;
   SELECT w FROM t WHERE id=2;
   SELECT v=dolt_hashof_table('t') FROM h;" \
  "5
1" "$DB17"

# DEFAULT NULL is stored as a span around TK_NULL. Setting that column and
# clearing it must hash as the short row from after the alter.
DB18="$DLTEST_TMPDIR/test_diff_alter18.db"; rm -f "$DB18"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-A','-m','base');
ALTER TABLE t ADD COLUMN w INT DEFAULT NULL;
SELECT dolt_commit('-A','-m','add null default');" | $DOLTLITE "$DB18" > /dev/null 2>&1

run_test "null_default_set_and_clear_hash_stable" \
  "CREATE TEMP TABLE h AS SELECT dolt_hashof_table('t') AS v;
   UPDATE t SET w=7 WHERE id=2;
   UPDATE t SET w=NULL WHERE id=2;
   SELECT w IS NULL FROM t WHERE id=2;
   SELECT v=dolt_hashof_table('t') FROM h;
   SELECT count(*) FROM dolt_status;" \
  "1
1
0" "$DB18"

# Dropping a trailing NULL column leaving an all-PK WITHOUT ROWID table is
# schema-only for rows whose dropped cell was NULL, while rows with a non-NULL
# dropped value still report modified.
DB19="$DLTEST_TMPDIR/test_diff_alter19.db"; rm -f "$DB19"
echo "CREATE TABLE t(a INT, b INT, c INT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES (1, 2, NULL), (3, 4, 99);
SELECT dolt_commit('-Am', 'init');
ALTER TABLE t DROP COLUMN c;
SELECT dolt_commit('-Am', 'drop c');" | $DOLTLITE "$DB19" > /dev/null 2>&1

run_test "all_pk_drop_null_col_diff_slice" \
  "SELECT from_a || '|' || from_b || '|' || to_a || '|' || to_b || '|' || diff_type FROM dolt_diff_t('HEAD~1','HEAD');" \
  "3|4|3|4|modified" "$DB19"

run_test "all_pk_drop_null_col_diff_history_modified_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
  "1" "$DB19"

run_test "all_pk_drop_null_col_diff_stat_matches" \
  "SELECT rows_unmodified || '|' || rows_modified FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "1|1" "$DB19"

DB20="$DLTEST_TMPDIR/test_diff_alter20.db"; rm -f "$DB20"
echo "CREATE TABLE t(a INT, b INT, c INT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES (1, 2, NULL);
SELECT dolt_commit('-Am', 'init');
ALTER TABLE t DROP COLUMN c;
SELECT dolt_commit('-Am', 'drop c');" | $DOLTLITE "$DB20" > /dev/null 2>&1

run_test "all_pk_drop_only_null_col_diff_empty" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~1','HEAD');" \
  "0" "$DB20"

run_test "all_pk_drop_only_null_col_diff_history_no_modified" \
  "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
  "0" "$DB20"

# Adding a nullable column to an all-PK WITHOUT ROWID table is schema-only for
# rows left NULL (even when rewritten with NULL) and reports modified only for
# rows given a non-NULL value.
DB21="$DLTEST_TMPDIR/test_diff_alter21.db"; rm -f "$DB21"
echo "CREATE TABLE t(a INT, b INT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES (1, 2), (3, 4);
SELECT dolt_commit('-Am', 'init');
ALTER TABLE t ADD COLUMN c INT;
UPDATE t SET c=NULL WHERE a=1 AND b=2;
SELECT dolt_commit('-Am', 'add c null only');" | $DOLTLITE "$DB21" > /dev/null 2>&1

run_test "all_pk_add_null_col_diff_empty" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~1','HEAD');" \
  "0" "$DB21"

run_test "all_pk_add_null_col_diff_history_no_modified" \
  "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
  "0" "$DB21"

echo "UPDATE t SET c=7 WHERE a=3 AND b=4;
SELECT dolt_commit('-Am', 'set c on 3,4');" | $DOLTLITE "$DB21" > /dev/null 2>&1

run_test "all_pk_add_null_col_genuine_change" \
  "SELECT from_a || '|' || from_b || '|' || coalesce(from_c,'NULL') || '|' || to_a || '|' || to_b || '|' || to_c || '|' || diff_type FROM dolt_diff_t('HEAD~2','HEAD');" \
  "3|4|NULL|3|4|7|modified" "$DB21"

# Issue #6248: case-only column rename alongside a row rewrite must not be
# treated as a new column by changeIsSchemaOnly or dsBuildColMap.
DB22="$DLTEST_TMPDIR/test_diff_alter22.db"; rm -f "$DB22"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
INSERT INTO t VALUES (1, 10, NULL);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t RENAME COLUMN a TO A;
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am', 'c2');" | $DOLTLITE "$DB22" > /dev/null 2>&1

run_test "case_only_col_rename_drop_null_diff_empty" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~1','HEAD');" \
  "0" "$DB22"

run_test "case_only_col_rename_drop_null_stat_zero" \
  "SELECT coalesce(sum(rows_modified),0) || '|' || coalesce(sum(cells_modified),0) FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "0|0" "$DB22"

run_test "case_only_col_rename_drop_null_summary_no_data_change" \
  "SELECT diff_type || '|' || data_change || '|' || schema_change FROM dolt_diff_summary('HEAD~1','HEAD','t');" \
  "modified|0|1" "$DB22"

# Part of #6269: filtered dolt_diff_summary must agree with unfiltered on
# case-only table renames.
DB23="$DLTEST_TMPDIR/test_diff_alter23.db"; rm -f "$DB23"
echo "CREATE TABLE foo(id INT PRIMARY KEY, v TEXT);
INSERT INTO foo VALUES (1, 'a');
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE foo RENAME TO foo_tmp;
ALTER TABLE foo_tmp RENAME TO Foo;
SELECT dolt_commit('-Am', 'c2');" | $DOLTLITE "$DB23" > /dev/null 2>&1

run_test "case_only_table_rename_summary_unfiltered" \
  "SELECT from_table_name || '|' || to_table_name || '|' || diff_type || '|' || data_change || '|' || schema_change FROM dolt_diff_summary('HEAD~1','HEAD');" \
  "foo|Foo|renamed|0|1" "$DB23"

run_test "case_only_table_rename_summary_filtered" \
  "SELECT from_table_name || '|' || to_table_name || '|' || diff_type || '|' || data_change || '|' || schema_change FROM dolt_diff_summary('HEAD~1','HEAD','Foo');" \
  "foo|Foo|renamed|0|1" "$DB23"

dltest_finish
