#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite ALTER TABLE Merge Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_alter_merge1.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='new' WHERE id=1;
INSERT INTO t VALUES(2,'b','hello');
SELECT dolt_commit('-A','-m','add extra column');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "alter_merge_pre_cols" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='extra';" \
  "0" "$DB"

run_test_match "alter_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"

run_test "alter_merge_post_cols" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='extra';" \
  "1" "$DB"
run_test "alter_merge_row1" "SELECT extra FROM t WHERE id=1;" "new" "$DB"
run_test "alter_merge_row2" "SELECT extra FROM t WHERE id=2;" "hello" "$DB"
run_test "alter_merge_count" "SELECT count(*) FROM t;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_merge1b.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN "odd""name" TEXT;
UPDATE t SET "odd""name"='quoted' WHERE id=1;
SELECT dolt_commit('-A','-m','add quoted column');
SELECT dolt_checkout('main');
EOF

run_test_match "alter_merge_quoted_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "alter_merge_quoted_val" 'SELECT "odd""name" FROM t WHERE id=1;' "quoted" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_merge1c.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
ALTER TABLE t ADD COLUMN "main""col" TEXT;
UPDATE t SET "main""col"='left' WHERE id=1;
SELECT dolt_commit('-A','-m','main quoted add');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN "feat""col" TEXT;
UPDATE t SET "feat""col"='right' WHERE id=1;
SELECT dolt_commit('-A','-m','feat quoted add');
SELECT dolt_checkout('main');
EOF

run_test_match "alter_merge_escaped_quoted_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "alter_merge_escaped_main_val" 'SELECT "main""col" FROM t WHERE id=1;' "left" "$DB"
run_test "alter_merge_escaped_feat_val" 'SELECT "feat""col" FROM t WHERE id=1;' "right" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_merge2.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='main_val';
SELECT dolt_commit('-A','-m','main adds extra');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='feat_val';
SELECT dolt_commit('-A','-m','feat adds extra');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "alter_same_col_merge" "SELECT dolt_merge('feat');" "conflict|merge failed|Error" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_merge3.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN col_main TEXT;
UPDATE t SET col_main='m';
SELECT dolt_commit('-A','-m','main adds col_main');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN col_feat TEXT;
UPDATE t SET col_feat='f';
SELECT dolt_commit('-A','-m','feat adds col_feat');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_diff_cols_merge" "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB"

run_test_match "schema_diff_cols_has_col_main" \
  "SELECT col_main FROM t WHERE id=1;" \
  "^m$" "$DB"

run_test_match "schema_diff_cols_has_col_feat" \
  "SELECT typeof(col_feat) FROM t WHERE id=1;" \
  "null|text" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_merge4.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE keep(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t VALUES(1,'a');
INSERT INTO keep VALUES(1,'x');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "DROP TABLE t;
SELECT dolt_commit('-A','-m','drop t');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','insert into t');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "drop_vs_modify_merge" "SELECT dolt_merge('feat');" "conflict|merge failed|Error" "$DB"

run_test "drop_vs_modify_keep" "SELECT w FROM keep WHERE id=1;" "x" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_merge4b.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE u(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t VALUES(1,'a');
INSERT INTO u VALUES(1,'x');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
DROP TABLE t;
SELECT dolt_commit('-A','-m','drop t');
SELECT dolt_checkout('feat');
UPDATE t SET v='b' WHERE id=1;
SELECT dolt_commit('-A','-m','modify t');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "drop_vs_modify_later_table_merge" \
  "SELECT dolt_merge('feat');" "conflict" "$DB"
run_test "drop_vs_modify_later_table_head" \
  "SELECT message FROM dolt_log LIMIT 1;" "drop t" "$DB"
run_test_error_match "drop_vs_modify_later_table_cherry_pick" \
  "SELECT dolt_cherry_pick('feat');" "conflict" "$DB"
run_test "drop_vs_modify_later_table_u" "SELECT w FROM u WHERE id=1;" "x" "$DB"

rm -f "$DB"

# Ours dropped t; theirs dropped it and created it again with other rows.
# That is a deletion against a modification, recorded as a schema conflict.
DB="$DLTEST_TMPDIR/test_drop_recreate_alias.db"; rm -f "$DB"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE keeper(a INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t VALUES(1,'base');
INSERT INTO keeper VALUES(1,'k');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
DROP TABLE t;
CREATE TABLE s(a INTEGER PRIMARY KEY, z TEXT);
CREATE TABLE s2(a INTEGER PRIMARY KEY, z TEXT);
INSERT INTO s VALUES(1,'ours');
SELECT dolt_commit('-Am','ours adds s2');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE pad(a INTEGER PRIMARY KEY, p TEXT);
CREATE TABLE t(a INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(9,'theirs');
SELECT dolt_commit('-Am','theirs recreates t');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "drop_recreate_alias_merge" \
  "SELECT dolt_merge('feat');" "conflicts detected" "$DB"
out=$(printf "BEGIN;\nSELECT dolt_merge('feat');\nSELECT table_name || '|' || description FROM dolt_schema_conflicts;\n" | $DOLTLITE "$DB" 2>/dev/null | tail -1)
dltest_assert_equal "drop_recreate_alias_names_deletion" "$out" \
  "t|cannot merge a table deletion with data modification"
run_test "drop_recreate_alias_head" \
  "SELECT message FROM dolt_log LIMIT 1;" "ours adds s2" "$DB"
run_test "drop_recreate_alias_tables" \
  "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='table' ORDER BY name);" \
  "keeper,s,s2" "$DB"
run_test "drop_recreate_alias_keeper" "SELECT w FROM keeper WHERE a=1;" "k" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_cp.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='cp' WHERE id=1;
SELECT dolt_commit('-A','-m','alter add extra');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_alter_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "cp_alter_col_exists" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='extra';" \
  "1" "$DB"
run_test "cp_alter_val" "SELECT extra FROM t WHERE id=1;" "cp" "$DB"
run_test_match "cp_alter_msg" "SELECT message FROM dolt_log LIMIT 1;" "^alter add extra$" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_revert.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='rev' WHERE id=1;
SELECT dolt_commit('-A','-m','alter add extra');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "revert_alter_pre" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='extra';" \
  "1" "$DB"

run_test_match "revert_alter_hash" \
  "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "^[0-9a-f]{40}$" "$DB"

run_test "revert_alter_col_gone" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='extra';" \
  "0" "$DB"
run_test "revert_alter_data" "SELECT v FROM t WHERE id=1;" "a" "$DB"
run_test_match "revert_alter_msg" "SELECT message FROM dolt_log LIMIT 1;" "Revert" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_cp_disjoint_table.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE base(id INTEGER PRIMARY KEY, v INT);
INSERT INTO base VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE TABLE feat_tbl(k INTEGER PRIMARY KEY, w TEXT);
INSERT INTO feat_tbl VALUES(1,'x');
SELECT dolt_commit('-A','-m','feat adds table');
SELECT dolt_checkout('main');
CREATE TABLE base_new(id INTEGER PRIMARY KEY, v INT CHECK (v > 0));
INSERT INTO base_new SELECT * FROM base;
DROP TABLE base;
ALTER TABLE base_new RENAME TO base;
SELECT dolt_commit('-A','-m','main adds check');
EOF

run_test_match "cp_disjoint_table_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_disjoint_table_exists" \
  "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='feat_tbl';" \
  "1" "$DB"
run_test "cp_disjoint_table_rows" "SELECT count(*) FROM feat_tbl;" "1" "$DB"
run_test "cp_disjoint_table_reopen" "SELECT count(*) FROM feat_tbl;" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_cp_disjoint_idx.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE a(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE b(id INTEGER PRIMARY KEY, v INT);
INSERT INTO a VALUES(1,10);
INSERT INTO b VALUES(1,20);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE INDEX idx_b_v ON b(v);
SELECT dolt_commit('-A','-m','feat idx');
SELECT dolt_checkout('main');
CREATE INDEX idx_a_v ON a(v);
SELECT dolt_commit('-A','-m','main idx');
EOF

run_test_match "cp_disjoint_idx_hash" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "cp_disjoint_idx_a" \
  "SELECT count(*) FROM pragma_index_list('a') WHERE name='idx_a_v';" \
  "1" "$DB"
run_test "cp_disjoint_idx_b" \
  "SELECT count(*) FROM pragma_index_list('b') WHERE name='idx_b_v';" \
  "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_revert_disjoint_table.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE base(id INTEGER PRIMARY KEY, v INT);
INSERT INTO base VALUES(1,1);
SELECT dolt_commit('-A','-m','init');
CREATE TABLE feat_tbl(k INTEGER PRIMARY KEY, w TEXT);
INSERT INTO feat_tbl VALUES(1,'x');
SELECT dolt_commit('-A','-m','add table');
CREATE TABLE base_new(id INTEGER PRIMARY KEY, v INT CHECK (v > 0));
INSERT INTO base_new SELECT * FROM base;
DROP TABLE base;
ALTER TABLE base_new RENAME TO base;
SELECT dolt_commit('-A','-m','add check');
EOF

run_test_match "revert_disjoint_table_hash" \
  "SELECT dolt_revert('HEAD~1');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "revert_disjoint_table_gone" \
  "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='feat_tbl';" \
  "0" "$DB"
run_test "revert_disjoint_table_base" "SELECT count(*) FROM base;" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_revert_disjoint_idx.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE a(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE b(id INTEGER PRIMARY KEY, v INT);
INSERT INTO a VALUES(1,10);
INSERT INTO b VALUES(1,20);
SELECT dolt_commit('-A','-m','init');
CREATE INDEX idx_b_v ON b(v);
SELECT dolt_commit('-A','-m','add idx b');
CREATE INDEX idx_a_v ON a(v);
SELECT dolt_commit('-A','-m','add idx a');
EOF

run_test_match "revert_disjoint_idx_hash" \
  "SELECT dolt_revert('HEAD~1');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "revert_disjoint_idx_a" \
  "SELECT count(*) FROM pragma_index_list('a') WHERE name='idx_a_v';" \
  "1" "$DB"
run_test "revert_disjoint_idx_b" \
  "SELECT count(*) FROM pragma_index_list('b') WHERE name='idx_b_v';" \
  "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_diff.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('before');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='x' WHERE id=1;
INSERT INTO t VALUES(2,'b','y');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('after');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "diff_across_alter" \
  "SELECT diff_type FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1) LIMIT 1;" \
  "modified|added" "$DB"

run_test_match "diff_across_alter_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1);" \
  "^[1-9]" "$DB"

run_test_match "history_across_alter" \
  "SELECT count(*) FROM dolt_history_t;" \
  "^[2-9]" "$DB"

run_test "history_commits" \
  "SELECT count(DISTINCT commit_hash) FROM dolt_history_t;" \
  "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_at.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'old');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='new' WHERE id=1;
INSERT INTO t VALUES(2,'two','ext');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "at_before_alter_count" \
  "SELECT count(*) FROM dolt_at_t('v1');" \
  "1" "$DB"

run_test "at_after_alter_count" \
  "SELECT count(*) FROM dolt_at_t('v2');" \
  "2" "$DB"

run_test_match "at_after_alter_extra" \
  "SELECT extra FROM dolt_at_t('v2') WHERE id=1;" \
  "new" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_alter_sd.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_tag('v1');
ALTER TABLE t ADD COLUMN extra TEXT;
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_diff_alter_count" \
  "SELECT count(*) FROM dolt_schema_diff('v1','v2');" \
  "^[1-9]" "$DB"

run_test_match "schema_diff_alter_table" \
  "SELECT to_table_name FROM dolt_schema_diff('v1','v2') WHERE to_table_name='t';" \
  "^t$" "$DB"

run_test_match "schema_diff_alter_to_stmt" \
  "SELECT to_create_statement FROM dolt_schema_diff('v1','v2') WHERE to_table_name='t';" \
  "extra" "$DB"

run_test_match "schema_diff_alter_from_stmt" \
  "SELECT from_create_statement FROM dolt_schema_diff('v1','v2') WHERE to_table_name='t';" \
  "v TEXT" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_merge10.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN x INTEGER;
UPDATE t SET x=10 WHERE id=1;
UPDATE t SET x=20 WHERE id=2;
SELECT dolt_commit('-A','-m','main adds x');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN y TEXT;
UPDATE t SET y='hello' WHERE id=1;
UPDATE t SET y='world' WHERE id=2;
SELECT dolt_commit('-A','-m','feat adds y');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_merge_diff_cols_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB"
run_test "schema_merge_diff_cols_x1" "SELECT x FROM t WHERE id=1;" "10" "$DB"
run_test "schema_merge_diff_cols_x2" "SELECT x FROM t WHERE id=2;" "20" "$DB"
run_test "schema_merge_diff_cols_y1" "SELECT typeof(y) FROM t WHERE id=1;" "text" "$DB"
run_test "schema_merge_diff_cols_count" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='x' OR name='y';" \
  "2" "$DB"
rm -f "$DB"

# Mixed-case shared columns: normalizeTheirsToMergedLayout matches names case-insensitively.
DB="$DLTEST_TMPDIR/test_schema_merge_dual_add_case.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, Name TEXT, Score INT);
INSERT INTO t VALUES(1, 'alice', 10), (2, 'bob', 20);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_checkout('-b', 'feat');
ALTER TABLE t ADD COLUMN FeatNote TEXT;
UPDATE t SET Name = 'ALICE', Score = 11, FeatNote = 'f1' WHERE id = 1;
DELETE FROM t WHERE id = 2;
SELECT dolt_commit('-Am', 'feat dual-add side');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN MainNote TEXT;
UPDATE t SET MainNote = 'm1' WHERE id = 1;
SELECT dolt_commit('-Am', 'main dual-add side');
EOF

run_test_match "schema_merge_dual_add_case_hash" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB"
run_test "schema_merge_dual_add_case_name" \
  "SELECT Name FROM t WHERE id=1;" "ALICE" "$DB"
run_test "schema_merge_dual_add_case_score" \
  "SELECT Score FROM t WHERE id=1;" "11" "$DB"
run_test "schema_merge_dual_add_case_featnote" \
  "SELECT FeatNote FROM t WHERE id=1;" "f1" "$DB"
run_test "schema_merge_dual_add_case_mainnote" \
  "SELECT MainNote FROM t WHERE id=1;" "m1" "$DB"
run_test "schema_merge_dual_add_case_deleted" \
  "SELECT count(*) FROM t WHERE id=2;" "0" "$DB"
run_test "schema_merge_dual_add_case_cols" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name IN ('FeatNote','MainNote');" \
  "2" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_merge11.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN extra TEXT;
SELECT dolt_commit('-A','-m','main adds extra');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN extra TEXT;
SELECT dolt_commit('-A','-m','feat adds extra');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_merge_same_col_converge" "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB"
run_test "schema_merge_same_col_exists" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='extra';" \
  "1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_merge12.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "ALTER TABLE t ADD COLUMN extra INTEGER;
SELECT dolt_commit('-A','-m','main adds extra INTEGER');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN extra TEXT;
SELECT dolt_commit('-A','-m','feat adds extra TEXT');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "schema_merge_same_col_diff_type" "SELECT dolt_merge('feat');" "schema conflict|conflict|Error" "$DB"
run_test "schema_merge_autocommit_schema_conflicts_empty" \
  "SELECT count(*) FROM dolt_schema_conflicts;" "0" "$DB"
run_test "schema_merge_autocommit_conflicts_empty" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_conflicts.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN extra TEXT;
SELECT dolt_commit('-Am','feat schema');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN extra INTEGER;
SELECT dolt_commit('-Am','main schema');
BEGIN;
SELECT dolt_merge('feat');
COMMIT;
EOF

# Conflicts are never committed; sc() re-runs the merge in one session.
sc() { printf "BEGIN;\nSELECT dolt_merge('feat');\n%s\nROLLBACK;\n" "$1"; }

run_test "schema_conflicts_columns" \
  "SELECT group_concat(name, '|') FROM (SELECT name FROM pragma_table_info('dolt_schema_conflicts') ORDER BY cid);" \
  "table_name|base_schema|our_schema|their_schema|description" "$DB"
run_test_error_lastline "schema_conflicts_summary" \
  "$(sc "SELECT \"table\" || '|' || num_conflicts FROM dolt_conflicts;")" \
  "t|0" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_lastline "schema_conflicts_status" \
  "$(sc "SELECT table_name || '|' || staged || '|' || status FROM dolt_status WHERE status='schema conflict';")" \
  "t|0|schema conflict" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_lastline "schema_conflicts_row" \
  "$(sc "SELECT table_name || '|' || (base_schema LIKE 'CREATE TABLE t%') || '|' || (our_schema LIKE '%extra INTEGER%') || '|' || (their_schema LIKE '%extra TEXT%') || '|' || description FROM dolt_schema_conflicts;")" \
  "t|1|1|1|both branches add column 'extra' with different definitions" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_match "schema_conflicts_resolve_refused" \
  "$(sc "SELECT dolt_conflicts_resolve('--ours','t');")" \
  "Unable to automatically resolve schema conflicts|Error" "$DB"
run_test_error_match "schema_conflicts_commit_refused" \
  "$(sc "SELECT dolt_commit('-Am','must fail');")" \
  "unresolved schema conflicts|Error" "$DB"

# Setup COMMIT was refused, so nothing conflicted reached disk.
run_test "schema_conflicts_not_persisted" \
  "SELECT (SELECT count(*) FROM dolt_schema_conflicts) || '|' || (SELECT count(*) FROM dolt_conflicts);" \
  "0|0" "$DB"
run_test_error_output_match "schema_conflicts_abort" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_merge('--abort');" "^[0-9]+$" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test "schema_conflicts_abort_clears" \
  "SELECT (SELECT count(*) FROM dolt_schema_conflicts) || '|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM dolt_status WHERE status='schema conflict');" \
  "0|0|0" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_merge13.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "INSERT INTO t VALUES(3,'c');
UPDATE t SET v='a2' WHERE id=1;
SELECT dolt_commit('-A','-m','main changes data');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='e1' WHERE id=1;
UPDATE t SET extra='e2' WHERE id=2;
SELECT dolt_commit('-A','-m','feat adds extra col');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_merge_onesided_col_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB"
run_test "schema_merge_onesided_col_exists" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='extra';" \
  "1" "$DB"
run_test "schema_merge_onesided_row_count" "SELECT count(*) FROM t;" "3" "$DB"
run_test "schema_merge_onesided_data_main" "SELECT v FROM t WHERE id=1;" "a2" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_merge14.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, extra TEXT);
INSERT INTO t VALUES(1,'a','e1');
INSERT INTO t VALUES(2,'b','e2');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
INSERT INTO t VALUES(3,'c','e3');
SELECT dolt_commit('-A','-m','feat adds data');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_merge_ff_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]|Fast-forward" "$DB"
run_test "schema_merge_ff_count" "SELECT count(*) FROM t;" "3" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_merge15.db"; rm -f "$DB"
echo "CREATE TABLE t1(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE t2(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t1 VALUES(1,'a');
INSERT INTO t2 VALUES(1,'x');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "ALTER TABLE t1 ADD COLUMN col_main TEXT;
UPDATE t1 SET col_main='m1' WHERE id=1;
SELECT dolt_commit('-A','-m','main adds col to t1');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
ALTER TABLE t2 ADD COLUMN col_feat TEXT;
UPDATE t2 SET col_feat='f1' WHERE id=1;
SELECT dolt_commit('-A','-m','feat adds col to t2');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_merge_multi_table_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB"
run_test "schema_merge_multi_t1_col" \
  "SELECT count(*) FROM pragma_table_info('t1') WHERE name='col_main';" \
  "1" "$DB"
run_test "schema_merge_multi_t2_col" \
  "SELECT count(*) FROM pragma_table_info('t2') WHERE name='col_feat';" \
  "1" "$DB"
run_test "schema_merge_multi_t1_data" "SELECT col_main FROM t1 WHERE id=1;" "m1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_merge16.db"; rm -f "$DB"

INSERTS=""
for i in $(seq 1 50); do
  INSERTS="${INSERTS}INSERT INTO t VALUES($i,'row$i');"
done

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
${INSERTS}
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

UPDATES=""
for i in $(seq 1 50); do
  UPDATES="${UPDATES}UPDATE t SET score=$((i*10)) WHERE id=$i;"
done

echo "ALTER TABLE t ADD COLUMN score INTEGER;
${UPDATES}
INSERT INTO t VALUES(51,'row51',510);
SELECT dolt_commit('-A','-m','main adds score + row51');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_checkout('feat');
INSERT INTO t VALUES(52,'row52');
SELECT dolt_commit('-A','-m','feat adds row52');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "schema_merge_many_rows_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]" "$DB"
run_test "schema_merge_many_rows_count" "SELECT count(*) FROM t;" "52" "$DB"
run_test "schema_merge_many_rows_score1" "SELECT score FROM t WHERE id=1;" "10" "$DB"
run_test "schema_merge_many_rows_score25" "SELECT score FROM t WHERE id=25;" "250" "$DB"
run_test "schema_merge_many_rows_score50" "SELECT score FROM t WHERE id=50;" "500" "$DB"
run_test "schema_merge_many_rows_row51" "SELECT v||':'||score FROM t WHERE id=51;" "row51:510" "$DB"
run_test "schema_merge_many_rows_row52_exists" "SELECT v FROM t WHERE id=52;" "row52" "$DB"
run_test "schema_merge_many_rows_score_col" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='score';" \
  "1" "$DB"
rm -f "$DB"

# Dual ADD COLUMN: theirs' shared-column edit and deletion must survive, not only the added columns.
DB="$DLTEST_TMPDIR/test_dual_addcol_rows.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT);
INSERT INTO t VALUES(1,'one'),(5,'five'),(9,'nine');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','feat');
UPDATE t SET a='five-theirs' WHERE id=5;
DELETE FROM t WHERE id=9;
ALTER TABLE t ADD COLUMN c TEXT;
UPDATE t SET c='cval' WHERE id=1;
SELECT dolt_commit('-Am','feat_change');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN b TEXT;
SELECT dolt_commit('-Am','main_addcol');
EOF
run_test_match "dual_addcol_rows_merge_hash" "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "dual_addcol_rows_theirs_edit_kept" "SELECT a FROM t WHERE id=5;" "five-theirs" "$DB"
run_test "dual_addcol_rows_theirs_delete_kept" "SELECT count(*) FROM t WHERE id=9;" "0" "$DB"
run_test "dual_addcol_rows_count" "SELECT count(*) FROM t;" "2" "$DB"
run_test "dual_addcol_rows_both_cols" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name IN ('b','c');" "2" "$DB"
run_test "dual_addcol_rows_theirs_newcol_val" "SELECT c FROM t WHERE id=1;" "cval" "$DB"
run_test "dual_addcol_rows_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_schema_tokenizer.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t_default(id INTEGER PRIMARY KEY, v TEXT DEFAULT ')');
CREATE TABLE t_check(id INTEGER PRIMARY KEY, v TEXT CHECK(v <> ')' AND v <> ','));
CREATE TABLE t_generated(id INTEGER PRIMARY KEY, v TEXT, g TEXT AS (v || '),(') VIRTUAL);
CREATE TABLE t_identifier(id INTEGER PRIMARY KEY, "odd,)name" TEXT);
CREATE TABLE t_comment(
  id INTEGER PRIMARY KEY,
  /* ), punctuation */ v TEXT
);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t_default ADD COLUMN feat_col TEXT;
ALTER TABLE t_check ADD COLUMN feat_col TEXT;
ALTER TABLE t_generated ADD COLUMN feat_col TEXT;
ALTER TABLE t_identifier ADD COLUMN feat_col TEXT;
ALTER TABLE t_comment ADD COLUMN feat_col TEXT;
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
ALTER TABLE t_default ADD COLUMN main_col TEXT;
ALTER TABLE t_check ADD COLUMN main_col TEXT;
ALTER TABLE t_generated ADD COLUMN main_col TEXT;
ALTER TABLE t_identifier ADD COLUMN main_col TEXT;
ALTER TABLE t_comment ADD COLUMN main_col TEXT;
SELECT dolt_commit('-Am','main');
EOF
run_test_match "schema_tokenizer_merge_hash" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "schema_tokenizer_default" \
  "SELECT count(*) FROM pragma_table_xinfo('t_default') WHERE name IN ('main_col','feat_col');" \
  "2" "$DB"
run_test "schema_tokenizer_default_value" \
  "INSERT INTO t_default(id) VALUES(1); SELECT v FROM t_default;" \
  ")" "$DB"
run_test "schema_tokenizer_check" \
  "SELECT count(*) FROM pragma_table_xinfo('t_check') WHERE name IN ('main_col','feat_col');" \
  "2" "$DB"
run_test_error_match "schema_tokenizer_check_value" \
  "INSERT INTO t_check(id,v) VALUES(1,')');" \
  "CHECK constraint failed" "$DB"
run_test "schema_tokenizer_generated" \
  "SELECT count(*) FROM pragma_table_xinfo('t_generated') WHERE name IN ('main_col','feat_col');" \
  "2" "$DB"
run_test "schema_tokenizer_generated_value" \
  "INSERT INTO t_generated(id,v) VALUES(1,'x'); SELECT g FROM t_generated;" \
  "x),(" "$DB"
run_test "schema_tokenizer_identifier" \
  "SELECT count(*) FROM pragma_table_xinfo('t_identifier') WHERE name IN ('main_col','feat_col');" \
  "2" "$DB"
run_test "schema_tokenizer_identifier_name" \
  "SELECT count(*) FROM pragma_table_xinfo('t_identifier') WHERE name='odd,)name';" \
  "1" "$DB"
run_test "schema_tokenizer_comment" \
  "SELECT count(*) FROM pragma_table_xinfo('t_comment') WHERE name IN ('main_col','feat_col');" \
  "2" "$DB"
rm -f "$DB"

# One-sided DROP: values right of the dropped column must not shift; untouched cells are not conflicts.
DB="$DLTEST_TMPDIR/test_drop_col_merge.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'a1','b1','c1'),(2,'a2','b2','c2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(3,'a3','b3','c3');
SELECT dolt_commit('-A','-m','insert on feat');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on main');
EOF
run_test_match "drop_col_merge_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_col_merge_incoming_row" "SELECT a||'|'||c FROM t WHERE k=3;" \
  "a3|c3" "$DB"
run_test "drop_col_merge_existing_row" "SELECT a||'|'||c FROM t WHERE k=1;" \
  "a1|c1" "$DB"
run_test "drop_col_merge_cols" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='b';" "0" "$DB"
run_test "drop_col_merge_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_drop_col_merge_rev.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'a1','b1','c1'),(2,'a2','b2','c2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'a3','b3','c3');
SELECT dolt_commit('-A','-m','insert on main');
EOF
run_test_match "drop_col_merge_rev_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_col_merge_rev_our_row" "SELECT a||'|'||c FROM t WHERE k=3;" \
  "a3|c3" "$DB"
run_test "drop_col_merge_rev_cols" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='b';" "0" "$DB"
run_test "drop_col_merge_rev_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Shared-row edit: ancestor must be read at merged positions or an untouched cell looks like a conflict.
DB="$DLTEST_TMPDIR/test_drop_col_merge_mod.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'a1','b1','c1'),(2,'a2','b2','c2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET c='c2new' WHERE k=2;
SELECT dolt_commit('-A','-m','modify shared row');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on main');
EOF
run_test_match "drop_col_merge_mod_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_col_merge_mod_row" "SELECT a||'|'||c FROM t WHERE k=2;" \
  "a2|c2new" "$DB"
run_test "drop_col_merge_mod_untouched" "SELECT a||'|'||c FROM t WHERE k=1;" \
  "a1|c1" "$DB"
run_test "drop_col_merge_mod_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_drop_col_merge_dual.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'a1','b1','c1'),(2,'a2','b2','c2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN d TEXT;
UPDATE t SET c='c2new' WHERE k=2;
SELECT dolt_commit('-A','-m','add d and modify on feat');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on main');
EOF
run_test_match "drop_col_merge_dual_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_col_merge_dual_modified" "SELECT a||'|'||c FROM t WHERE k=2;" \
  "a2|c2new" "$DB"
run_test "drop_col_merge_dual_untouched" "SELECT a||'|'||c FROM t WHERE k=1;" \
  "a1|c1" "$DB"
run_test "drop_col_merge_dual_added_col" \
  "SELECT count(*) FROM t WHERE d IS NOT NULL;" "0" "$DB"
run_test "drop_col_merge_dual_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
rm -f "$DB"

# Sides swapped: ours' rename was unseen and the merge used to stop as incompatible.
DB="$DLTEST_TMPDIR/test_rename_ours_drop_theirs.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT, d INT);
INSERT INTO t VALUES(1,'a1','b1','c1',101),(2,'a2','b2','c2',202);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
INSERT INTO t(k,a,c,d) VALUES(3,'a3','c3',303);
SELECT dolt_commit('-A','-m','drop b and insert on feat');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME COLUMN c TO renamed_c;
SELECT dolt_commit('-A','-m','rename c on main');
EOF
run_test_match "rename_ours_drop_theirs_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rename_ours_drop_theirs_cols" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" \
  "k,a,renamed_c,d" "$DB"
run_test "rename_ours_drop_theirs_base_row" \
  "SELECT a||'|'||renamed_c||'|'||d FROM t WHERE k=1;" "a1|c1|101" "$DB"
run_test "rename_ours_drop_theirs_incoming_row" \
  "SELECT a||'|'||renamed_c||'|'||d FROM t WHERE k=3;" "a3|c3|303" "$DB"
run_test "rename_ours_drop_theirs_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
run_test "rename_ours_drop_theirs_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Dropping the trailing column: incoming value has nowhere to go.
DB="$DLTEST_TMPDIR/test_drop_last_col_merge.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'a1','b1','c1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'a2','b2','c2');
SELECT dolt_commit('-A','-m','insert on feat');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN c;
SELECT dolt_commit('-A','-m','drop trailing column');
EOF
run_test_match "drop_last_col_merge_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_last_col_merge_incoming_row" "SELECT a||'|'||b FROM t WHERE k=2;" \
  "a2|b2" "$DB"
run_test "drop_last_col_merge_cols" \
  "SELECT count(*) FROM pragma_table_info('t') WHERE name='c';" "0" "$DB"
run_test "drop_last_col_merge_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Rename adopts the other schema whole; must not resurrect the column this side dropped.
DB="$DLTEST_TMPDIR/test_drop_vs_rename.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT, d INT);
INSERT INTO t VALUES(1,'a1','b1','c1',101);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN c TO renamed_c;
INSERT INTO t VALUES(2,'a2','b2','c2',202);
SELECT dolt_commit('-A','-m','rename c on feat');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on main');
EOF
run_test_match "drop_vs_rename_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_vs_rename_cols" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" \
  "k,a,renamed_c,d" "$DB"
run_test "drop_vs_rename_base_row" \
  "SELECT a||'|'||renamed_c||'|'||d FROM t WHERE k=1;" "a1|c1|101" "$DB"
run_test "drop_vs_rename_incoming_row" \
  "SELECT a||'|'||renamed_c||'|'||d FROM t WHERE k=2;" "a2|c2|202" "$DB"
run_test "drop_vs_rename_conflicts" "SELECT count(*) FROM dolt_conflicts;" \
  "0" "$DB"
run_test "drop_vs_rename_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_drop_vs_rename_edit.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT, d INT);
INSERT INTO t VALUES(1,'a1','b1','c1',101),(2,'a2','b2','c2',202);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN c TO renamed_c;
UPDATE t SET d=999 WHERE k=2;
SELECT dolt_commit('-A','-m','rename and edit on feat');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on main');
EOF
run_test_match "drop_vs_rename_edit_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_vs_rename_edit_row" \
  "SELECT a||'|'||renamed_c||'|'||d FROM t WHERE k=2;" "a2|c2|999" "$DB"
run_test "drop_vs_rename_edit_untouched" \
  "SELECT a||'|'||renamed_c||'|'||d FROM t WHERE k=1;" "a1|c1|101" "$DB"
run_test "drop_vs_rename_edit_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
rm -f "$DB"

# Rename rewrites no rows, so an identical root still needs a layout move.
DB="$DLTEST_TMPDIR/test_drop_vs_rename_norows.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT, d INT);
INSERT INTO t VALUES(1,'a1','b1','c1',505);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN c TO renamed_c;
SELECT dolt_commit('-A','-m','rename only, no rows written');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on main');
EOF
run_test_match "drop_vs_rename_norows_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "drop_vs_rename_norows_cols" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" \
  "k,a,renamed_c,d" "$DB"
run_test "drop_vs_rename_norows_row" \
  "SELECT a||'|'||renamed_c||'|'||d FROM t WHERE k=1;" "a1|c1|505" "$DB"
run_test "drop_vs_rename_norows_types" \
  "SELECT typeof(renamed_c)||'|'||typeof(d) FROM t WHERE k=1;" \
  "text|integer" "$DB"
run_test "drop_vs_rename_norows_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_rename_no_drop.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT, d INT);
INSERT INTO t VALUES(1,'a1','b1','c1',101);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN c TO renamed_c;
INSERT INTO t VALUES(2,'a2','b2','c2',202);
SELECT dolt_commit('-A','-m','rename c on feat');
SELECT dolt_checkout('main');
UPDATE t SET a='a1x' WHERE k=1;
SELECT dolt_commit('-A','-m','edit on main');
EOF
run_test_match "rename_no_drop_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "rename_no_drop_cols" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" \
  "k,a,b,renamed_c,d" "$DB"
run_test "rename_no_drop_rows" \
  "SELECT group_concat(k||':'||a||':'||renamed_c) FROM t;" \
  "1:a1x:c1,2:a2:c2" "$DB"
rm -f "$DB"

# Their schema must not resurrect a view/trigger this side deleted.
DB="$DLTEST_TMPDIR/test_merge_dropped_objects.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
CREATE VIEW v AS SELECT a,b FROM t;
CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET b='TRIG'; END;
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'y');
SELECT dolt_commit('-A','-m','insert on feat');
SELECT dolt_checkout('main');
DROP VIEW v;
DROP TRIGGER tg;
SELECT dolt_commit('-A','-m','drop view and trigger');
EOF
run_test_match "merge_keeps_drop_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_keeps_view_dropped" \
  "SELECT count(*) FROM sqlite_master WHERE name='v';" "0" "$DB"
run_test "merge_keeps_trigger_dropped" \
  "SELECT count(*) FROM sqlite_master WHERE name='tg';" "0" "$DB"
run_test "merge_dropped_trigger_stays_silent" \
  "INSERT INTO t VALUES(3,'kept'); SELECT b FROM t WHERE a=3;" "kept" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_keeps_objects.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
CREATE VIEW v AS SELECT a,b FROM t;
CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET b='TRIG'; END;
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'y');
SELECT dolt_commit('-A','-m','insert on feat');
SELECT dolt_checkout('main');
UPDATE t SET b='z' WHERE a=1;
SELECT dolt_commit('-A','-m','edit on main');
EOF
run_test_match "merge_undeleted_objects_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_keeps_undeleted_objects" \
  "SELECT group_concat(type||':'||name) FROM sqlite_master
   WHERE name IN ('v','tg') ORDER BY name;" "view:v,trigger:tg" "$DB"
rm -f "$DB"

# Index over a dropped column cannot load; drop the index with the column (Dolt does too).
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_idx_dropcol_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    OURS="ALTER TABLE t DROP COLUMN b;"; THEIRS="CREATE INDEX ix ON t(b);"
  else
    OURS="CREATE INDEX ix ON t(b);"; THEIRS="ALTER TABLE t DROP COLUMN b;"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1'),(2,'a2','b2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
$OURS
SELECT dolt_commit('-A','-m','main side');
SELECT dolt_checkout('feat');
$THEIRS
SELECT dolt_commit('-A','-m','feat side');
SELECT dolt_checkout('main');
EOF
  run_test_match "merge_index_over_dropped_column_${dir}_hash" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_index_over_dropped_column_${dir}_objects" \
    "SELECT group_concat(type||':'||name) FROM sqlite_master ORDER BY name;" \
    "table:t" "$DB"
  run_test "merge_index_over_dropped_column_${dir}_rows" \
    "SELECT group_concat(k||':'||a) FROM t ORDER BY k;" "1:a1,2:a2" "$DB"
  run_test "merge_index_over_dropped_column_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

# Composite and unique indexes also cannot outlive a dropped column.
DB="$DLTEST_TMPDIR/test_merge_idx_dropcol_composite.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
CREATE INDEX ix ON t(a,b);
CREATE UNIQUE INDEX ux ON t(b);
SELECT dolt_commit('-A','-m','indexes on main');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b on feat');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_composite_index_over_dropped_column_hash" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_composite_index_over_dropped_column_objects" \
  "SELECT group_concat(type||':'||name) FROM sqlite_master ORDER BY name;" \
  "table:t" "$DB"
rm -f "$DB"

# Expression indexes name columns inside function calls; drop those with the column too.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_idx_dropcol_expr_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    OURS="ALTER TABLE t DROP COLUMN b;"; THEIRS="CREATE INDEX ix ON t(abs(length(b)));"
  else
    OURS="CREATE INDEX ix ON t(abs(length(b)));"; THEIRS="ALTER TABLE t DROP COLUMN b;"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1'),(2,'a2','b2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
$OURS
SELECT dolt_commit('-A','-m','main side');
SELECT dolt_checkout('feat');
$THEIRS
SELECT dolt_commit('-A','-m','feat side');
SELECT dolt_checkout('main');
EOF
  run_test_match "merge_expr_index_over_dropped_column_${dir}_hash" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_expr_index_over_dropped_column_${dir}_objects" \
    "SELECT group_concat(type||':'||name) FROM sqlite_master ORDER BY name;" \
    "table:t" "$DB"
  run_test "merge_expr_index_over_dropped_column_${dir}_rows" \
    "SELECT group_concat(k||':'||a) FROM t ORDER BY k;" "1:a1,2:a2" "$DB"
  run_test "merge_expr_index_over_dropped_column_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_idx_expr_survives.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
CREATE INDEX ix ON t(abs(length(a)));
SELECT dolt_commit('-A','-m','index on a');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_expr_index_surviving_column_hash" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_expr_index_surviving_column_kept" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix" "$DB"
rm -f "$DB"

# COLLATE names a collation, not a column; dropping nocase must not drop (a COLLATE nocase).
DB="$DLTEST_TMPDIR/test_merge_idx_collate_survives.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, nocase TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','n1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
CREATE INDEX ix ON t(a COLLATE nocase);
SELECT dolt_commit('-A','-m','index on a');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN nocase;
SELECT dolt_commit('-A','-m','drop nocase');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_collate_index_survives_dropped_collation_name_hash" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_collate_index_survives_dropped_collation_name_kept" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix" "$DB"
run_test "merge_collate_index_survives_dropped_collation_name_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Quoted identifier with an embedded quote still tracks the real column.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_idx_dropcol_quoted_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    OURS='ALTER TABLE t DROP COLUMN "odd""name";'
    THEIRS='CREATE INDEX ix ON t("odd""name");'
  else
    OURS='CREATE INDEX ix ON t("odd""name");'
    THEIRS='ALTER TABLE t DROP COLUMN "odd""name";'
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, "odd""name" TEXT, b TEXT);
INSERT INTO t VALUES(1,'o1','b1'),(2,'o2','b2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
$OURS
SELECT dolt_commit('-A','-m','main side');
SELECT dolt_checkout('feat');
$THEIRS
SELECT dolt_commit('-A','-m','feat side');
SELECT dolt_checkout('main');
EOF
  run_test_match "merge_quoted_index_over_dropped_column_${dir}_hash" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_quoted_index_over_dropped_column_${dir}_objects" \
    "SELECT group_concat(type||':'||name) FROM sqlite_master ORDER BY name;" \
    "table:t" "$DB"
  run_test "merge_quoted_index_over_dropped_column_${dir}_rows" \
    "SELECT group_concat(k||':'||b) FROM t ORDER BY k;" "1:b1,2:b2" "$DB"
  run_test "merge_quoted_index_over_dropped_column_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_idx_quoted_survives.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, "odd""name" TEXT, b TEXT);
INSERT INTO t VALUES(1,'o1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
CREATE INDEX ix ON t("odd""name");
SELECT dolt_commit('-A','-m','index on quoted');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_quoted_index_surviving_column_hash" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_quoted_index_surviving_column_kept" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix" "$DB"
rm -f "$DB"

# Partial-index WHERE names columns too; drop the index if that column is dropped.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_idx_dropcol_where_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    OURS="ALTER TABLE t DROP COLUMN b;"
    THEIRS="CREATE INDEX ix ON t(a) WHERE b = 'keep';"
  else
    OURS="CREATE INDEX ix ON t(a) WHERE b = 'keep';"
    THEIRS="ALTER TABLE t DROP COLUMN b;"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','keep'),(2,'a2','drop');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
$OURS
SELECT dolt_commit('-A','-m','main side');
SELECT dolt_checkout('feat');
$THEIRS
SELECT dolt_commit('-A','-m','feat side');
SELECT dolt_checkout('main');
EOF
  run_test_match "merge_partial_index_over_dropped_column_${dir}_hash" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_partial_index_over_dropped_column_${dir}_objects" \
    "SELECT group_concat(type||':'||name) FROM sqlite_master ORDER BY name;" \
    "table:t" "$DB"
  run_test "merge_partial_index_over_dropped_column_${dir}_rows" \
    "SELECT group_concat(k||':'||a) FROM t ORDER BY k;" "1:a1,2:a2" "$DB"
  run_test "merge_partial_index_over_dropped_column_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

# WHERE literals are not columns; keep a partial index whose predicate only names survivors.
DB="$DLTEST_TMPDIR/test_merge_idx_where_survives.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'keep','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
CREATE INDEX ix ON t(a) WHERE a = 'keep';
SELECT dolt_commit('-A','-m','partial on a');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','drop b');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_partial_index_surviving_predicate_hash" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_partial_index_surviving_predicate_kept" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_idx_survives.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
CREATE INDEX ix2 ON t(a);
SELECT dolt_commit('-A','-m','index on main');
SELECT dolt_checkout('feat');
CREATE INDEX ix ON t(b);
SELECT dolt_commit('-A','-m','index on feat');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_both_indexes_survive_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_both_indexes_survive" \
  "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='index' ORDER BY name);" \
  "ix,ix2" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_idx_added_col.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT);
INSERT INTO t VALUES(1,'a1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES(2,'a2');
SELECT dolt_commit('-A','-m','row on main');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN d TEXT;
CREATE INDEX ix ON t(d);
SELECT dolt_commit('-A','-m','add and index d on feat');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_index_over_added_column_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_index_over_added_column_kept" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix" "$DB"
rm -f "$DB"

# Dual DROP: sqlite_master used to conflict with no deletion action; assert types as well as values.
DB="$DLTEST_TMPDIR/test_merge_dual_drop.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-A','-m','main drops a');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-A','-m','feat drops b');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_dual_drop_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_dual_drop_columns" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" "k,n" "$DB"
run_test "merge_dual_drop_values" \
  "SELECT group_concat(k||':'||n) FROM (SELECT k,n FROM t ORDER BY k);" \
  "1:11,2:22" "$DB"
run_test "merge_dual_drop_types" \
  "SELECT DISTINCT typeof(n) FROM t;" "integer" "$DB"
run_test "merge_dual_drop_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_add_vs_drop.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
ALTER TABLE t ADD COLUMN d TEXT DEFAULT 'dd';
SELECT dolt_commit('-A','-m','main adds d');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-A','-m','feat drops a');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_add_vs_drop_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_add_vs_drop_columns" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" "k,n,d" "$DB"
run_test "merge_add_vs_drop_values" \
  "SELECT k||':'||n||':'||coalesce(d,'<null>') FROM t;" "1:11:dd" "$DB"
run_test "merge_add_vs_drop_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Dual rename: replay as rename, not add, or the new name is empty/NULL.
DB="$DLTEST_TMPDIR/test_merge_dual_rename.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-A','-m','main renames a');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-A','-m','feat renames b');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_dual_rename_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_dual_rename_columns" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" "k,a2,b2,n" "$DB"
run_test "merge_dual_rename_values" \
  "SELECT group_concat(k||':'||a2||':'||b2||':'||n) FROM (SELECT * FROM t ORDER BY k);" \
  "1:a1:b1:11,2:a2:b2:22" "$DB"
run_test "merge_dual_rename_types" \
  "SELECT DISTINCT typeof(a2)||','||typeof(n) FROM t;" "text,integer" "$DB"
run_test "merge_dual_rename_integrity" "PRAGMA integrity_check;" "ok" "$DB"
# SQLite keeps the rename's quoting; "a2" vs a2 would later conflict as different schemas.
run_test "merge_dual_rename_quoting_matches_plain_rename" \
  "SELECT sql FROM sqlite_master WHERE name='t';" \
  "CREATE TABLE t(k INTEGER PRIMARY KEY, a2 TEXT, b2 TEXT, n INTEGER)" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_ix_vs_drop.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, c INT);
CREATE INDEX ix ON t(b);
INSERT INTO t VALUES(1,1,1,1),(2,2,2,2);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('b');
SELECT dolt_checkout('b');
ALTER TABLE t RENAME COLUMN b TO b_r;
SELECT dolt_commit('-am','rename b');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-am','drop a');
EOF
run_test_match "merge_rename_indexed_vs_drop_hash" "SELECT dolt_merge('b');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_rename_indexed_vs_drop_columns" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" "id,b_r,c" "$DB"
run_test "merge_rename_indexed_vs_drop_rows" \
  "SELECT group_concat(id||','||b_r||','||c) FROM (SELECT id,b_r,c FROM t ORDER BY id);" \
  "1,1,1,2,2,2" "$DB"
run_test "merge_rename_indexed_vs_drop_index" \
  "SELECT sql FROM sqlite_master WHERE name='ix';" \
  "CREATE INDEX ix ON t(b_r)" "$DB"
run_test "merge_rename_indexed_vs_drop_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Dual rename plus an index on one renamed column: Dolt retargets the index.
DB="$DLTEST_TMPDIR/test_merge_dual_rename_ix.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, c INT);
CREATE INDEX ix ON t(b);
INSERT INTO t VALUES(1,1,1,1);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b_r;
SELECT dolt_commit('-am','rename b');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME COLUMN a TO a_r;
SELECT dolt_commit('-am','rename a');
EOF
run_test_match "merge_dual_rename_index_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_dual_rename_index_sql" \
  "SELECT sql FROM sqlite_master WHERE name='ix';" \
  "CREATE INDEX ix ON t(b_r)" "$DB"
run_test "merge_dual_rename_index_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Merged rename must still merge against a hand-made same rename.
DB="$DLTEST_TMPDIR/test_merge_rename_then_merge.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_branch('other');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-A','-m','main renames a');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-A','-m','feat renames b');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
SELECT dolt_checkout('other');
ALTER TABLE t RENAME COLUMN a TO a2;
INSERT INTO t VALUES(2,'a2v','b2v');
SELECT dolt_commit('-A','-m','other renames a by hand');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_after_merged_rename_hash" "SELECT dolt_merge('other');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_after_merged_rename_rows" \
  "SELECT group_concat(k||':'||a2) FROM (SELECT k,a2 FROM t ORDER BY k);" \
  "1:a1,2:a2v" "$DB"
rm -f "$DB"

# Renamed-to names that cannot be written bare still have to be quoted.
DB="$DLTEST_TMPDIR/test_merge_dual_rename_quoted.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO "select";
SELECT dolt_commit('-A','-m','main renames a to a keyword');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO "my col";
SELECT dolt_commit('-A','-m','feat renames b with a space');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_dual_rename_quoted_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_dual_rename_quoted_values" \
  "SELECT \"select\" || '/' || \"my col\" FROM t;" "a1/b1" "$DB"
run_test "merge_dual_rename_quoted_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Index added over a column the other side renamed: the dependent follows
# its table, so the index is retargeted to the new name, as Dolt does.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_ix_over_rename_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    MAIN="CREATE INDEX ix ON t(b);"; FEAT="ALTER TABLE t RENAME COLUMN b TO b2;"
  else
    MAIN="ALTER TABLE t RENAME COLUMN b TO b2;"; FEAT="CREATE INDEX ix ON t(b);"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1'),(2,'a2','b2');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-A','-m','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-A','-m','main side');
EOF
  run_test_match "merge_index_over_renamed_column_${dir}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_index_over_renamed_column_${dir}_retargeted" \
    "SELECT sql FROM sqlite_master WHERE type='index';" \
    "CREATE INDEX ix ON t(b2)" "$DB"
  run_test "merge_index_over_renamed_column_${dir}_schema" \
    "SELECT group_concat(name) FROM pragma_table_info('t');" "k,a,b2" "$DB"
  run_test "merge_index_over_renamed_column_${dir}_lookup" \
    "SELECT count(*) FROM t WHERE b2='b1';" "1" "$DB"
  run_test "merge_index_over_renamed_column_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_ux_over_rename.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-A','-m','feat renames');
SELECT dolt_checkout('main');
CREATE UNIQUE INDEX ux ON t(b);
SELECT dolt_commit('-A','-m','main indexes');
EOF
run_test_match "merge_unique_index_over_renamed_column_merges" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_unique_index_over_renamed_column_retargeted" \
  "SELECT sql FROM sqlite_master WHERE type='index';" \
  "CREATE UNIQUE INDEX ux ON t(b2)" "$DB"
run_test_error_match "merge_unique_index_over_renamed_column_enforces" \
  "INSERT INTO t VALUES(2,'x','b1');" "UNIQUE constraint failed" "$DB"
rm -f "$DB"

# Index over an un-renamed column still merges; one over a dropped column drops with it.
DB="$DLTEST_TMPDIR/test_merge_ix_unaffected.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-A','-m','feat renames b');
SELECT dolt_checkout('main');
CREATE INDEX ix ON t(a);
SELECT dolt_commit('-A','-m','main indexes a');
EOF
run_test_match "merge_index_over_other_column_still_merges" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_index_over_other_column_result" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" "k,a,b2" "$DB"
rm -f "$DB"

# Theirs' index over a dropped column must not displace ours' sqlite_master row.
for extra in "CREATE INDEX ix0 ON t(a);" "CREATE INDEX ix0 ON t(n);"; do
  DB="$DLTEST_TMPDIR/test_merge_idx_row.db"; rm -f "$DB"
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
$extra
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE INDEX ix ON t(b);
SELECT dolt_commit('-Am','feat indexes b');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','main drops b');
EOF
  run_test_match "merge_index_row_over_dropped_column_hash" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_index_row_over_dropped_column_keeps_our_index" \
    "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix0" "$DB"
  run_test "merge_index_row_over_dropped_column_columns" \
    "SELECT group_concat(name) FROM pragma_table_info('t');" "k,a,n" "$DB"
  run_test "merge_index_row_over_dropped_column_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_idx_row_survives.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE INDEX ix ON t(n);
SELECT dolt_commit('-Am','feat indexes n');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','main drops b');
EOF
run_test_match "merge_index_row_unaffected_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_index_row_unaffected_keeps_both" \
  "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='index' ORDER BY name);" \
  "ix,ix0" "$DB"
rm -f "$DB"

# An added trigger follows its table through a concurrent rename.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_trig_ren_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    MAIN="CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET n=n; END;"
    FEAT="ALTER TABLE t RENAME TO t2;"
  else
    MAIN="ALTER TABLE t RENAME TO t2;"
    FEAT="CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET n=n; END;"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_match "merge_trigger_over_renamed_table_${dir}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_trigger_over_renamed_table_${dir}_follows" \
    "SELECT type||':'||name||':'||tbl_name FROM sqlite_master WHERE type='trigger';" \
    "trigger:tg:t2" "$DB"
  run_test "merge_trigger_over_renamed_table_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

# A table rename composes with the other side's row change: the rows land
# in the renamed table and the ancestor trigger rides along.
DB="$DLTEST_TMPDIR/test_merge_trig_ancestor.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET n=n; END;
INSERT INTO t VALUES(1,'a1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(7,'a7',77);
SELECT dolt_commit('-Am','feat row');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME TO t2;
SELECT dolt_commit('-Am','main renames');
EOF
run_test_match "merge_ancestor_trigger_rename_composes" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_ancestor_trigger_rename_rows" \
  "SELECT group_concat(k) FROM (SELECT k FROM t2 ORDER BY k);" "1,7" "$DB"
run_test "merge_ancestor_trigger_rename_trigger" \
  "SELECT tbl_name FROM sqlite_master WHERE type='trigger';" "t2" "$DB"
rm -f "$DB"

# View over a renamed table stays as text; catalog still loads.
DB="$DLTEST_TMPDIR/test_merge_view_ren_tbl.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME TO t2;
SELECT dolt_commit('-Am','feat renames');
SELECT dolt_checkout('main');
CREATE VIEW v AS SELECT n FROM t;
SELECT dolt_commit('-Am','main adds view');
EOF
run_test_match "merge_view_over_renamed_table_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_view_over_renamed_table_objects" \
  "SELECT group_concat(type||':'||name) FROM sqlite_master;" "table:t2,view:v" "$DB"
rm -f "$DB"

# Drop + unrelated CREATE looks like a rename by name; columns tell them
# apart, so the trigger is dropped with its table rather than followed.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_trig_drop_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    MAIN="CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET n=n; END;"
    FEAT="DROP TABLE t; CREATE TABLE u(x INTEGER PRIMARY KEY, y TEXT);"
  else
    MAIN="DROP TABLE t; CREATE TABLE u(x INTEGER PRIMARY KEY, y TEXT);"
    FEAT="CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET n=n; END;"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_match "merge_trigger_over_dropped_table_${dir}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_trigger_over_dropped_table_${dir}_dropped" \
    "SELECT group_concat(type||':'||name) FROM sqlite_master;" "table:u" "$DB"
  run_test "merge_trigger_over_dropped_table_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_trig_drop_only.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
SELECT dolt_commit('-Am','feat drops t');
SELECT dolt_checkout('main');
CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET n=n; END;
SELECT dolt_commit('-Am','main adds trigger');
EOF
run_test_match "merge_trigger_over_dropped_table_no_replacement_merges" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_trigger_over_dropped_table_no_replacement_gone" \
  "SELECT count(*) FROM sqlite_master;" "0" "$DB"
run_test "merge_trigger_over_dropped_table_no_replacement_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"
# Drop vs edit of that same column: refuse (Dolt does too); other-column edits, inserts, deletes still merge.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_drop_vs_edit_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    MAIN="ALTER TABLE t DROP COLUMN b;"; FEAT="UPDATE t SET b='edit' WHERE k=1;"
  else
    MAIN="UPDATE t SET b='edit' WHERE k=1;"; FEAT="ALTER TABLE t DROP COLUMN b;"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_error_match "merge_drop_vs_edit_of_that_column_${dir}_refused" \
    "SELECT dolt_merge('feat');" \
    "column 'b' of table 't' was dropped on one branch and its value changed" "$DB"
  run_test "merge_drop_vs_edit_of_that_column_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_drop_vs_edit_added_column.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT);
INSERT INTO t VALUES(1,'a1');
SELECT dolt_commit('-Am','base');
ALTER TABLE t ADD COLUMN b TEXT;
SELECT dolt_commit('-Am','add b');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','feat drops b');
SELECT dolt_checkout('main');
UPDATE t SET b='edit' WHERE k=1;
SELECT dolt_commit('-Am','main edits b');
EOF
run_test_error_match "merge_drop_vs_edit_added_column_refused" \
  "SELECT dolt_merge('feat');" \
  "column 'b' of table 't' was dropped on one branch and its value changed" "$DB"
run_test "merge_drop_vs_edit_added_column_kept" \
  "SELECT b FROM t WHERE k=1;" "edit" "$DB"
rm -f "$DB"

# An added column on either side must not hide the drop-vs-edit refusal.
for shape in drop_side_adds edit_side_adds; do
  for dir in ours theirs; do
    COL=b; DROP="ALTER TABLE t DROP COLUMN b;"; EDIT="UPDATE t SET b='edit' WHERE k=1;"
    if [ "$shape" = drop_side_adds ]; then
      COL=n; EDIT="UPDATE t SET n=99 WHERE k=1;"
      DROP="ALTER TABLE t DROP COLUMN n; ALTER TABLE t ADD COLUMN y INTEGER DEFAULT 7;"
    else
      EDIT="$EDIT ALTER TABLE t ADD COLUMN x TEXT DEFAULT 'x';"
    fi
    if [ "$dir" = ours ]; then MAIN="$DROP"; FEAT="$EDIT"; else MAIN="$EDIT"; FEAT="$DROP"; fi
    WANT="column '$COL' of table 't' was dropped on one branch and its value changed"
    # Our edit of a column theirs dropped surfaces as row conflicts, as in Dolt.
    [ "$shape$dir" = edit_side_addstheirs ] && WANT="conflicts detected"
    DB="$DLTEST_TMPDIR/test_merge_drop_vs_edit_${shape}_${dir}.db"; rm -f "$DB"
    cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
    run_test_error_match "merge_drop_vs_edit_${shape}_${dir}_stopped" \
      "SELECT dolt_merge('feat');" \
      "$WANT" "$DB"
    run_test "merge_drop_vs_edit_${shape}_${dir}_head" \
      "SELECT message FROM dolt_log LIMIT 1;" "main side" "$DB"
    rm -f "$DB"
  done
done

# Their side edits the column we dropped and drops another column, so their
# rows no longer line up with the ancestor's by position.
for other in n a; do
  DB="$DLTEST_TMPDIR/test_merge_drop_vs_edit_edit_side_drops_${other}.db"; rm -f "$DB"
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET b='edit' WHERE k=1;
ALTER TABLE t DROP COLUMN $other;
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','main side');
EOF
  run_test_error_match "merge_drop_vs_edit_edit_side_drops_${other}_stopped" \
    "SELECT dolt_merge('feat');" \
    "column 'b' of table 't' was dropped on one branch and its value changed" "$DB"
  run_test "merge_drop_vs_edit_edit_side_drops_${other}_head" \
    "SELECT message FROM dolt_log LIMIT 1;" "main side" "$DB"
  rm -f "$DB"
done

# Dropping a column and editing one the other side kept is no conflict.
DB="$DLTEST_TMPDIR/test_merge_edit_side_drops_unrelated.db"; rm -f "$DB"
cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET n=99 WHERE k=1;
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','main side');
EOF
run_test "merge_edit_side_drops_unrelated_merges" \
  "SELECT dolt_merge('feat') IS NOT NULL; SELECT k, n FROM t ORDER BY k;" \
  "1
1|99
2|22" "$DB"
rm -f "$DB"

for theirs in "UPDATE t SET n=99 WHERE k=1;" "UPDATE t SET a='edit' WHERE k=1;" \
              "INSERT INTO t VALUES(9,'a9','b9',99);" "DELETE FROM t WHERE k=1;"; do
  DB="$DLTEST_TMPDIR/test_merge_drop_vs_other.db"; rm -f "$DB"
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1','b1',11),(2,'a2','b2',22);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$theirs
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','main drops b');
EOF
  run_test_match "merge_drop_vs_unrelated_change_merges" "SELECT dolt_merge('feat');" \
    "^[0-9a-f]{40}$" "$DB"
  rm -f "$DB"
done

# Duplicate-column-set indexes: refuse, as Dolt does.
DB="$DLTEST_TMPDIR/test_merge_dup_index.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','feat drops b');
SELECT dolt_checkout('main');
CREATE INDEX ia ON t(a);
SELECT dolt_commit('-Am','main duplicates the index');
EOF
run_test_error_match "merge_duplicate_index_columns_refused" "SELECT dolt_merge('feat');" \
  "indexes 'ia' and 'ix0' cover the same columns of table 't'" "$DB"
rm -f "$DB"

# Same refusal through dolt_pull; merge half must roll back.
DB="$DLTEST_TMPDIR/test_pull_dup_index.db"
REMOTE="$DLTEST_TMPDIR/test_pull_dup_index_remote.db"
rm -f "$DB" "$REMOTE"
cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
CREATE INDEX ia ON t(a);
SELECT dolt_commit('-Am','feat duplicates the index');
SELECT dolt_remote('add','origin','file://$REMOTE');
SELECT dolt_push('origin','feat');
SELECT dolt_reset('--hard','HEAD~1');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','feat drops b after reset');
EOF
run_test_error_match "pull_duplicate_index_columns_refused" \
  "SELECT dolt_pull('origin','feat');" \
  "indexes 'ia' and 'ix0' cover the same columns of table 't'" "$DB/feat"
run_test "pull_duplicate_index_columns_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB/feat"
run_test "pull_duplicate_index_columns_rolled_back" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix0" "$DB/feat"
rm -f "$DB" "$REMOTE"
# Dual rename + index/trigger naming one renamed column: the dependent
# follows its table through both renames, as Dolt does.
for dep in idx trig; do
  DB="$DLTEST_TMPDIR/test_merge_dual_rename_${dep}.db"; rm -f "$DB"
  if [ "$dep" = idx ]; then
    DEP="CREATE INDEX ix0 ON t(a);"
    WANTQ="SELECT sql FROM sqlite_master WHERE type='index';"
    WANT="CREATE INDEX ix0 ON t(a2)"
  else
    DEP="CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET a=a; END;"
    WANTQ="SELECT sql FROM sqlite_master WHERE type='trigger';"
    WANT="CREATE TRIGGER tg AFTER INSERT ON t BEGIN UPDATE t SET a2=a2; END"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
$DEP
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-Am','ours renames the covered column');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-Am','theirs renames another column');
SELECT dolt_checkout('main');
EOF
  run_test_match "merge_dual_rename_over_${dep}_merges" "SELECT dolt_merge('feat');" \
    "^[0-9a-f]{40}$" "$DB"
  run_test "merge_dual_rename_over_${dep}_follows" "$WANTQ" "$WANT" "$DB"
  run_test "merge_dual_rename_over_${dep}_cols" \
    "SELECT group_concat(name) FROM pragma_table_info('t');" "k,a2,b2" "$DB"
  run_test "merge_dual_rename_over_${dep}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

# The retarget still lands when SQLite quoted the indexed column.
for q in dquote backtick bracket; do
  DB="$DLTEST_TMPDIR/test_merge_dual_rename_q_${q}.db"; rm -f "$DB"
  case "$q" in
    dquote)   DEP='CREATE INDEX ix0 ON t("a");';;
    backtick) DEP='CREATE INDEX ix0 ON t(`a`);';;
    bracket)  DEP='CREATE INDEX ix0 ON t([a]);';;
  esac
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
$DEP
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-Am','ours renames the covered column');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-Am','theirs renames another column');
SELECT dolt_checkout('main');
EOF
  run_test_match "merge_dual_rename_over_quoted_${q}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test_match "merge_dual_rename_over_quoted_${q}_retargeted" \
    "SELECT sql FROM sqlite_master WHERE type='index';" \
    "CREATE INDEX ix0 ON t\(.?a2.?\)" "$DB"
  run_test "merge_dual_rename_over_quoted_${q}_lookup" \
    "SELECT count(*) FROM t WHERE a2='a1';" "1" "$DB"
  rm -f "$DB"
done

# Mirror: object names the other branch's renamed column, so the rename retargets both.
DB="$DLTEST_TMPDIR/test_merge_dual_rename_other_side.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-Am','ours renames another column');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-Am','theirs renames the covered column');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_dual_rename_over_index_other_side_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_dual_rename_over_index_other_side_cols" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" "k,a2,b2" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_single_rename_index.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-Am','ours renames the covered column');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'a2','b2');
SELECT dolt_commit('-Am','theirs adds a row');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_single_rename_over_index_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_single_rename_over_index_idx" \
  "SELECT sql FROM sqlite_master WHERE type='index';" \
  "CREATE INDEX ix0 ON t(a2)" "$DB"
rm -f "$DB"

# Duplicate-index and dropped-column refusals are merge judgements; revert must not fire them.
DB="$DLTEST_TMPDIR/test_revert_restores_dup_index.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, c TEXT);
CREATE INDEX iA ON t(c);
CREATE INDEX iB ON t(c);
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-Am','base holds two indexes over c');
DROP INDEX iA;
SELECT dolt_commit('-Am','drop iA');
EOF
run_test_match "revert_restoring_same_key_index_hash" "SELECT dolt_revert('HEAD');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "revert_restoring_same_key_index_objects" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "iA,iB" "$DB"
rm -f "$DB"

# Same side drops the old index and adds one over the same column: keep the new index, do not refuse.
DB="$DLTEST_TMPDIR/test_merge_replace_index.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP INDEX ix0;
CREATE INDEX ix_new ON t(a);
SELECT dolt_commit('-Am','feat replaces the index');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2,'a2','b2');
SELECT dolt_commit('-Am','main adds a row');
EOF
run_test_match "merge_index_replaced_not_duplicated_hash" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_index_replaced_not_duplicated_objects" \
  "SELECT group_concat(name) FROM sqlite_master WHERE type='index';" "ix_new" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_new_index_ok.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT, n INTEGER);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1',11);
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','feat drops b');
SELECT dolt_checkout('main');
CREATE INDEX ic ON t(n);
SELECT dolt_commit('-Am','main indexes n');
EOF
run_test_match "merge_new_index_other_column_merges" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_new_index_other_column_keeps_both" \
  "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='index' ORDER BY name);" \
  "ic,ix0" "$DB"
rm -f "$DB"

# Both add the same column and one side drops another: not a rename of the
# dropped column onto the shared new name (that was SQL logic error).
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_both_add_and_drop_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    MAIN="ALTER TABLE t ADD COLUMN c1699 TEXT;"
    FEAT="ALTER TABLE t DROP COLUMN c1899; ALTER TABLE t ADD COLUMN c1699 TEXT;"
  else
    MAIN="ALTER TABLE t DROP COLUMN c1899; ALTER TABLE t ADD COLUMN c1699 TEXT;"
    FEAT="ALTER TABLE t ADD COLUMN c1699 TEXT;"
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT, c1113 TEXT, c1899 TEXT);
INSERT INTO t VALUES(1,'p','x','y');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_error_match "merge_both_add_same_col_and_drop_other_${dir}_refused" \
    "SELECT dolt_merge('feat');" \
    "cannot merge: conflicts detected" "$DB"
  sc_both_add() { printf "BEGIN;\nSELECT dolt_merge('feat');\n%s\nROLLBACK;\n" "$1"; }
  run_test_error_lastline "merge_both_add_same_col_and_drop_other_${dir}_description" \
    "$(sc_both_add "SELECT description FROM dolt_schema_conflicts;")" \
    "column 'c1899' dropped on one branch while both branches add column 'c1699'" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
  run_test "merge_both_add_same_col_and_drop_other_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_both_add_same_col_no_drop.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT, c1113 TEXT, c1899 TEXT);
INSERT INTO t VALUES(1,'p','x','y');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN c1699 TEXT;
SELECT dolt_commit('-Am','feat adds');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN c1699 TEXT;
SELECT dolt_commit('-Am','main adds');
EOF
run_test_match "merge_both_add_same_col_no_drop_merges" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_one_side_drop_and_add.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT, c1113 TEXT, c1899 TEXT);
INSERT INTO t VALUES(1,'p','x','y');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t DROP COLUMN c1899;
ALTER TABLE t ADD COLUMN c1699 TEXT;
SELECT dolt_commit('-Am','feat drop and add');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_one_side_drop_and_add_merges" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
rm -f "$DB"

# Dolt decides this pair on how many columns each side dropped, not on which
# ones or where the added column landed: same count merges, differing count is
# a schema conflict. Each expectation below was read off Dolt 2.2.2.
both_add_drop_case() {
  DB="$DLTEST_TMPDIR/test_merge_bothadd_$1.db"; rm -f "$DB"
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, payload TEXT, c1113 TEXT, c1899 TEXT, c2000 TEXT);
INSERT INTO t VALUES(1,'p','x','y','z');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$3
ALTER TABLE t ADD COLUMN c1699 TEXT;
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$2
ALTER TABLE t ADD COLUMN c1699 TEXT;
SELECT dolt_commit('-Am','main side');
EOF
  if [ "$4" = refuse ]; then
    run_test_error_match "merge_bothadd_$1_refused" "SELECT dolt_merge('feat');" \
      "cannot merge: conflicts detected" "$DB"
  else
    run_test_match "merge_bothadd_$1_merges" "SELECT dolt_merge('feat');" \
      "^[0-9a-f]{40}$" "$DB"
    if [ -n "${5:-}" ]; then
      run_test "merge_bothadd_$1_schema" \
        "SELECT group_concat(name, ',') FROM pragma_table_info('t');" \
        "$5" "$DB"
      run_test "merge_bothadd_$1_row" \
        "SELECT id || ':' || payload || ':' || c1899 || ':' || COALESCE(c1699, 'NULL') FROM t;" \
        "1:p:y:NULL" "$DB"
    fi
  fi
  run_test "merge_bothadd_$1_integrity" "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
}

# Unequal drop counts: a conflict wherever the dropped column sat.
both_add_drop_case "theirs_drops_middle" \
  "" "ALTER TABLE t DROP COLUMN c1113;" refuse
both_add_drop_case "ours_drops_middle" \
  "ALTER TABLE t DROP COLUMN c1113;" "" refuse
both_add_drop_case "ours_drops_last" \
  "ALTER TABLE t DROP COLUMN c2000;" "" refuse
both_add_drop_case "theirs_drops_two" \
  "" "ALTER TABLE t DROP COLUMN c1113; ALTER TABLE t DROP COLUMN c1899;" refuse
both_add_drop_case "one_versus_two_overlapping" \
  "ALTER TABLE t DROP COLUMN c1113;" \
  "ALTER TABLE t DROP COLUMN c1113; ALTER TABLE t DROP COLUMN c1899;" refuse
both_add_drop_case "one_versus_two_disjoint" \
  "ALTER TABLE t DROP COLUMN c1113;" \
  "ALTER TABLE t DROP COLUMN c1899; ALTER TABLE t DROP COLUMN c2000;" refuse

# Equal drop counts merge, even when the sides dropped different columns.
both_add_drop_case "one_each_disjoint" \
  "ALTER TABLE t DROP COLUMN c1899;" "ALTER TABLE t DROP COLUMN c1113;" merge
both_add_drop_case "one_each_disjoint_last_theirs" \
  "ALTER TABLE t DROP COLUMN c1113;" "ALTER TABLE t DROP COLUMN c2000;" \
  merge "id,payload,c1899,c1699"
both_add_drop_case "one_each_disjoint_last_ours" \
  "ALTER TABLE t DROP COLUMN c2000;" "ALTER TABLE t DROP COLUMN c1113;" \
  merge "id,payload,c1899,c1699"
both_add_drop_case "one_each_same_column" \
  "ALTER TABLE t DROP COLUMN c1113;" "ALTER TABLE t DROP COLUMN c1113;" merge
both_add_drop_case "two_each_overlapping" \
  "ALTER TABLE t DROP COLUMN c1113; ALTER TABLE t DROP COLUMN c1899;" \
  "ALTER TABLE t DROP COLUMN c2000; ALTER TABLE t DROP COLUMN c1113;" merge

# A view over the renamed column follows its table through a dual rename.
# The rename mechanically rewrote the view on its own branch; the merge
# regenerates that rewrite instead of pairing it with the other side's table.
DB="$DLTEST_TMPDIR/test_merge_view_dual_rename.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
CREATE VIEW v0 AS SELECT a FROM t;
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-Am','ours renames the viewed column');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-Am','theirs renames another column');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_view_over_dual_rename_merges" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_view_over_dual_rename_follows" \
  "SELECT sql FROM sqlite_master WHERE type='view';" \
  "CREATE VIEW v0 AS SELECT a2 FROM t" "$DB"
run_test "merge_view_over_dual_rename_readable" "SELECT * FROM v0;" "a1" "$DB"
rm -f "$DB"

# Rename plus an index on the new name, against a rename of another column:
# the new index pins the merge baseline to its own side.
DB="$DLTEST_TMPDIR/test_merge_rename_newname_index.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
CREATE INDEX ixn ON t(a2);
SELECT dolt_commit('-Am','ours renames and indexes the new name');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-Am','theirs renames another column');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_rename_newname_index_merges" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_rename_newname_index_kept" \
  "SELECT sql FROM sqlite_master WHERE type='index';" \
  "CREATE INDEX ixn ON t(a2)" "$DB"
run_test "merge_rename_newname_index_cols" \
  "SELECT group_concat(name) FROM pragma_table_info('t');" "k,a2,b2" "$DB"
rm -f "$DB"

# The merged database must stay readable in a fresh connection, and the
# retargeted index must serve lookups there.
DB="$DLTEST_TMPDIR/test_merge_retarget_reopen.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, b TEXT);
CREATE INDEX ix0 ON t(a);
INSERT INTO t VALUES(1,'a1','b1');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME COLUMN a TO a2;
SELECT dolt_commit('-Am','ours renames');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN b TO b2;
SELECT dolt_commit('-Am','theirs renames');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
EOF
run_test "merge_retarget_reopen_lookup" \
  "SELECT k||'/'||a2 FROM t WHERE a2='a1';" "1/a1" "$DB"
run_test "merge_retarget_reopen_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Dolt keeps an orphaned trigger that can rebind to a future table.
# DoltLite binds trigger lifetime to its table.

for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_trig_follows_rename_${dir}.db"; rm -f "$DB"
  TRIG="CREATE TRIGGER tg0 AFTER INSERT ON t BEGIN INSERT INTO audit VALUES(NEW.k,'saw it'); END;"
  if [ "$dir" = ours ]; then MAIN="$TRIG"; FEAT="ALTER TABLE t RENAME TO t9;"
  else MAIN="ALTER TABLE t RENAME TO t9;"; FEAT="$TRIG"; fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, n INTEGER);
CREATE TABLE audit(k INTEGER PRIMARY KEY, note TEXT);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_match "merge_trigger_follows_rename_${dir}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_trigger_follows_rename_${dir}_target" \
    "SELECT tbl_name FROM sqlite_master WHERE type='trigger';" "t9" "$DB"
  run_test "merge_trigger_follows_rename_${dir}_fires" \
    "INSERT INTO t9 VALUES(7,70); SELECT note FROM audit WHERE k=7;" \
    "saw it" "$DB"
  run_test "merge_trigger_follows_rename_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_trig_rename_rows.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, n INTEGER);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
CREATE TRIGGER tg0 AFTER INSERT ON t BEGIN UPDATE t SET n=n WHERE k=NEW.k; END;
UPDATE t SET n=11 WHERE k=1;
INSERT INTO t VALUES(2,20);
SELECT dolt_commit('-Am','main trigger and rows');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME TO t9;
INSERT INTO t9 VALUES(3,30);
SELECT dolt_commit('-Am','feat renames and inserts');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_trig_rename_rows_merges" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_trig_rename_rows_data" \
  "SELECT group_concat(k||':'||n) FROM (SELECT k,n FROM t9 ORDER BY k);" \
  "1:11,2:20,3:30" "$DB"
rm -f "$DB"

# One side adds a trigger, the other drops the table: both go, and a new
# table with the old name inherits nothing.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_trig_drop_${dir}.db"; rm -f "$DB"
  TRIG="CREATE TRIGGER tg0 BEFORE INSERT ON t BEGIN SELECT 1; END;"
  if [ "$dir" = ours ]; then MAIN="$TRIG"; FEAT="DROP TABLE t;"
  else MAIN="DROP TABLE t;"; FEAT="$TRIG"; fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, n INTEGER);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_match "merge_trigger_dropped_with_table_${dir}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_trigger_dropped_with_table_${dir}_gone" \
    "SELECT count(*) FROM sqlite_master;" "0" "$DB"
  run_test "merge_trigger_dropped_with_table_${dir}_no_zombie" \
    "CREATE TABLE t(k INTEGER PRIMARY KEY, n INTEGER);
     SELECT count(*) FROM sqlite_master WHERE type='trigger';" "0" "$DB"
  rm -f "$DB"
done

# A pure table rename is a rename, not a drop plus a create: the other
# side's row and schema changes land in the renamed table. Dolt conflicts
# here (it sees a drop), a deliberate divergence.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_ren_tbl_rows_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then MAIN="ALTER TABLE t RENAME TO t9;"; FEAT="UPDATE t SET n=11 WHERE k=1; INSERT INTO t VALUES(2,'b',20);"
  else MAIN="UPDATE t SET n=11 WHERE k=1; INSERT INTO t VALUES(2,'b',20);"; FEAT="ALTER TABLE t RENAME TO t9;"; fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_match "merge_table_rename_composes_rows_${dir}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_table_rename_composes_rows_${dir}_data" \
    "SELECT group_concat(k||':'||n) FROM (SELECT k,n FROM t9 ORDER BY k);" \
    "1:11,2:20" "$DB"
  run_test "merge_table_rename_composes_rows_${dir}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

# The renamed table's AUTOINCREMENT counter is one row, the higher of the two
# sides', whichever side renamed.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_ren_tbl_seq_${dir}.db"; rm -f "$DB"
  ROWS="INSERT INTO t(a) VALUES('two'),('three'),('four'); DELETE FROM t WHERE k>=3;"
  if [ "$dir" = ours ]; then MAIN="ALTER TABLE t RENAME TO t9;"; FEAT="$ROWS"
  else MAIN="$ROWS"; FEAT="ALTER TABLE t RENAME TO t9;"; fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY AUTOINCREMENT, a TEXT);
INSERT INTO t(a) VALUES('one');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
$FEAT
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','main side');
EOF
  run_test_match "merge_table_rename_sequence_${dir}_merges" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_table_rename_sequence_${dir}_one_row" \
    "SELECT group_concat(name||'='||seq) FROM sqlite_sequence;" "t9=4" "$DB"
  run_test "merge_table_rename_sequence_${dir}_next_id" \
    "INSERT INTO t9(a) VALUES('after'); SELECT max(k) FROM t9;
     SELECT group_concat(name||'='||seq) FROM sqlite_sequence;" "5
t9=5" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_ren_tbl_bothedit.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(3,'c',30);
SELECT dolt_commit('-Am','feat inserts');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME TO t9;
UPDATE t9 SET a='x1' WHERE k=1;
SELECT dolt_commit('-Am','main renames and edits');
EOF
run_test_match "merge_table_rename_and_edit_composes" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_table_rename_and_edit_data" \
  "SELECT group_concat(k||':'||a) FROM (SELECT k,a FROM t9 ORDER BY k);" \
  "1:x1,3:c" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_ren_tbl_addcol.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN x TEXT;
SELECT dolt_commit('-Am','feat adds column');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME TO t9;
SELECT dolt_commit('-Am','main renames');
EOF
run_test_match "merge_table_rename_addcol_composes" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_table_rename_addcol_schema" \
  "SELECT group_concat(name) FROM pragma_table_info('t9');" "k,a,n,x" "$DB"
rm -f "$DB"

# Renames to two different names stay a drop plus two creates, as before.
DB="$DLTEST_TMPDIR/test_merge_dual_tbl_rename.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k INTEGER PRIMARY KEY, a TEXT, n INTEGER);
INSERT INTO t VALUES(1,'a1',10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME TO t8;
SELECT dolt_commit('-Am','feat renames to t8');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME TO t9;
SELECT dolt_commit('-Am','main renames to t9');
EOF
run_test_match "merge_dual_table_rename_merges" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_dual_table_rename_objects" \
  "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='table' ORDER BY name);" \
  "t8,t9" "$DB"
rm -f "$DB"

# Rootpage numbers are per-branch once histories renumber. Theirs recreates
# an index we also hold while our side's numbering has shifted; the merged
# row must carry our entry's number, not theirs' (which is another object
# here). Used to assemble two rows on one rootpage: disk image is malformed.
DB="$DLTEST_TMPDIR/test_merge_renumbered_index.db"; rm -f "$DB"
cat <<'EOF2' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE ma(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE zz(id INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX iz ON zz(v);
INSERT INTO zz VALUES(1,'x');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
CREATE TABLE aa(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-Am','ours adds aa, renumbering everything after it');
SELECT dolt_checkout('feat');
DROP INDEX iz;
CREATE INDEX iz ON zz(id);
SELECT dolt_commit('-Am','theirs recreates iz under its own numbering');
SELECT dolt_checkout('main');
EOF2
run_test_match "merge_renumbered_index_merges" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_renumbered_index_takes_theirs" \
  "SELECT sql FROM sqlite_master WHERE name='iz';" \
  "CREATE INDEX iz ON zz(id)" "$DB"
run_test "merge_renumbered_index_distinct_pages" \
  "SELECT count(DISTINCT rootpage) = count(*) FROM sqlite_master WHERE rootpage > 0;" \
  "1" "$DB"
run_test "merge_renumbered_index_reopen" \
  "SELECT v FROM zz WHERE id=1; PRAGMA integrity_check;" \
  "x
ok" "$DB"
rm -f "$DB"

# Reverting a table rename makes theirs' index share a name with ours' index
# on a DIFFERENT table; pass 2 installs theirs' entry at its own number, so
# the merged row must not be redirected to ours' number (which shifted with
# the extra table and matches no merged entry). Used to fail the revert.
DB="$DLTEST_TMPDIR/test_revert_renamed_index.db"; rm -f "$DB"
cat <<'EOF2' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(a INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX ix ON t(v);
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-Am','base');
ALTER TABLE t RENAME TO t2;
CREATE TABLE a0(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','rename plus new table');
EOF2
run_test_match "revert_renamed_index_succeeds" "SELECT dolt_revert('HEAD');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "revert_renamed_index_follows_back" \
  "SELECT name, tbl_name FROM sqlite_master WHERE type='index';" \
  "ix|t" "$DB"
run_test "revert_renamed_index_intact" \
  "SELECT v FROM t WHERE v='x'; PRAGMA integrity_check;" \
  "x
ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_revert_renumbered_indexes.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE a(id INTEGER PRIMARY KEY, payload TEXT);
CREATE TABLE b(id INTEGER PRIMARY KEY);
INSERT INTO a VALUES(1,'one'),(2,'two');
CREATE INDEX i1 ON a(payload);
CREATE INDEX i2 ON a(payload);
CREATE INDEX i3 ON a(payload);
SELECT dolt_commit('-Am','base');
ALTER TABLE a RENAME TO c;
CREATE TABLE d(id INTEGER PRIMARY KEY);
INSERT INTO c VALUES(3,'three');
SELECT dolt_commit('-Am','rename and add');
EOF
run_test_match "revert_renumbered_indexes_hash" "SELECT dolt_revert('HEAD');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "revert_renumbered_indexes_tables" \
  "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='table' ORDER BY name);" \
  "a,b" "$DB"
run_test "revert_renumbered_indexes_owners" \
  "SELECT group_concat(name || ':' || tbl_name) FROM (SELECT name,tbl_name FROM sqlite_master WHERE type='index' ORDER BY name);" \
  "i1:a,i2:a,i3:a" "$DB"
run_test "revert_renumbered_indexes_rows" \
  "SELECT id FROM a INDEXED BY i1 WHERE payload='two';
   SELECT id FROM a INDEXED BY i2 WHERE payload='two';
   SELECT id FROM a INDEXED BY i3 WHERE payload='two';" \
  "2
2
2" "$DB"
run_test "revert_renumbered_indexes_distinct_pages" \
  "SELECT count(DISTINCT rootpage) = count(*) FROM sqlite_master WHERE rootpage > 0;" \
  "1" "$DB"
run_test "revert_renumbered_indexes_reopen" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# A row rewritten while a since-reverted column existed keeps that column's
# field in its record. The revert adopts the narrower layout, so the field has
# to go with it: the next added column reads its own default rather than the
# stale slot, and a NOT NULL default does not trip its own backfill. One
# database per probe, because the first added column consumes the stale slot.
revert_layout_fixture() {  # revert_layout_fixture <db> <create-table>
  echo "$2
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
ALTER TABLE t ADD COLUMN xcol TEXT;
SELECT dolt_commit('-A','-m','add xcol');
UPDATE t SET v='b';
SELECT dolt_commit('-A','-m','rewrite row');" | $DOLTLITE "$1" > /dev/null 2>&1
}
for shape in rowid without_rowid; do
  if [ "$shape" = rowid ]; then
    schema="CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);"
  else
    schema="CREATE TABLE t(id INTEGER NOT NULL, v TEXT, PRIMARY KEY(id DESC)) WITHOUT ROWID;"
  fi
  for probe in default notnull; do
    DB="$DLTEST_TMPDIR/test_alter_revert_${shape}_${probe}.db"; rm -f "$DB"
    revert_layout_fixture "$DB" "$schema"
    run_test_match "revert_add_column_${shape}_${probe}_hash" \
      "SELECT dolt_revert('HEAD~1');" "^[0-9a-f]{40}$" "$DB"
    run_test "revert_add_column_${shape}_${probe}_cols" \
      "SELECT count(*) FROM pragma_table_info('t') WHERE name='xcol';" "0" "$DB"
    if [ "$probe" = default ]; then
      run_test "revert_add_column_${shape}_default" \
        "ALTER TABLE t ADD COLUMN p INTEGER DEFAULT 7; SELECT p FROM t;" "7" "$DB"
    else
      run_test "revert_add_column_${shape}_notnull" \
        "ALTER TABLE t ADD COLUMN q INTEGER NOT NULL DEFAULT 0; SELECT q FROM t;" \
        "0" "$DB"
    fi
    run_test "revert_add_column_${shape}_${probe}_integrity" \
      "PRAGMA integrity_check;" "ok" "$DB"
    rm -f "$DB"
  done
done

# VIRTUAL columns are not record fields. Using the CREATE TABLE ordinal
# misses an edit of a later dropped column, and treats an edit of the
# next stored column as that drop.
for dir in ours theirs; do
  DB="$DLTEST_TMPDIR/test_merge_virt_drop_edit_${dir}.db"; rm -f "$DB"
  if [ "$dir" = ours ]; then
    MAIN="ALTER TABLE t DROP COLUMN a;"
    FEAT="UPDATE t SET a=20 WHERE id=1;"
    EDIT_BRANCH=feature
  else
    MAIN="UPDATE t SET a=20 WHERE id=1;"
    FEAT="ALTER TABLE t DROP COLUMN a;"
    EDIT_BRANCH=main
  fi
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  v INT GENERATED ALWAYS AS (1) VIRTUAL,
  a INT
);
INSERT INTO t(id, a) VALUES(1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
$FEAT
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
$MAIN
SELECT dolt_commit('-Am','ours');
EOF
  run_test_error_match "merge_virtual_hides_drop_vs_edit_${dir}_refused" \
    "SELECT dolt_merge('feature');" \
    "column 'a' of table 't' was dropped on one branch and its value changed" "$DB"
  run_test "merge_virtual_hides_drop_vs_edit_${dir}_unmerged" \
    "SELECT message FROM dolt_log LIMIT 1;" "ours" "$DB"
  run_test "merge_virtual_hides_drop_vs_edit_${dir}_value" \
    "SELECT dolt_checkout('$EDIT_BRANCH');
     SELECT a FROM t WHERE id=1;" \
    "0
20" "$DB"
  rm -f "$DB"
done

DB="$DLTEST_TMPDIR/test_merge_virt_drop_other.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  v INT GENERATED ALWAYS AS (1) VIRTUAL,
  a INT,
  b INT
);
INSERT INTO t(id, a, b) VALUES(1, 10, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET b=2 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_virtual_drop_vs_later_column_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_virtual_drop_vs_later_column_rows" \
  "SELECT b FROM t WHERE id=1;
   SELECT count(*) FROM pragma_table_info('t') WHERE name='a';
   SELECT v FROM t WHERE id=1;" \
  "2
0
1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_drop_virt.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  v INT GENERATED ALWAYS AS (1) VIRTUAL,
  a INT
);
INSERT INTO t(id, a) VALUES(1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
ALTER TABLE t DROP COLUMN v;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET a=20 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_drop_virtual_vs_stored_edit_merges" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_drop_virtual_vs_stored_edit_rows" \
  "SELECT a FROM t WHERE id=1;
   SELECT sql FROM sqlite_master WHERE name='t';" \
  "20
CREATE TABLE t( id INTEGER PRIMARY KEY, a INT)" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_virt_worowid.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  v INT GENERATED ALWAYS AS (1) VIRTUAL,
  a INT
) WITHOUT ROWID;
INSERT INTO t(id, a) VALUES(1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET a=20 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_virtual_drop_vs_edit_without_rowid_refused" \
  "SELECT dolt_merge('feature');" \
  "column 'a' of table 't' was dropped on one branch and its value changed" "$DB"
run_test "merge_virtual_drop_vs_edit_without_rowid_unmerged" \
  "SELECT message FROM dolt_log LIMIT 1;" "ours" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_two_virt.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  v1 INT GENERATED ALWAYS AS (1) VIRTUAL,
  v2 INT GENERATED ALWAYS AS (2) VIRTUAL,
  a INT
);
INSERT INTO t(id, a) VALUES(1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET a=20 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_two_virtual_drop_vs_edit_refused" \
  "SELECT dolt_merge('feature');" \
  "column 'a' of table 't' was dropped on one branch and its value changed" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_stored_before.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  s INT GENERATED ALWAYS AS (id+1) STORED,
  a INT
);
INSERT INTO t(id, a) VALUES(1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feature');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feature');
UPDATE t SET a=20 WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_stored_before_drop_vs_edit_refused" \
  "SELECT dolt_merge('feature');" \
  "column 'a' of table 't' was dropped on one branch and its value changed" "$DB"
rm -f "$DB"

rename_reuse_base() {
  cat <<'EOF' | $DOLTLITE "$1" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT);
INSERT INTO t VALUES(1,1,1),(2,2,2),(3,3,3);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
EOF
}

DB="$DLTEST_TMPDIR/test_merge_rename_swap.db"; rm -f "$DB"
rename_reuse_base "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
ALTER TABLE t RENAME COLUMN a TO tmp;
ALTER TABLE t RENAME COLUMN b TO a;
ALTER TABLE t RENAME COLUMN tmp TO b;
SELECT dolt_commit('-Am','swap');
SELECT dolt_checkout('f');
UPDATE t SET a=10 WHERE id=1;
SELECT dolt_commit('-Am','edit a');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_rename_swap_refused" "SELECT dolt_merge('f');" \
  "table 't' renames a column to 'b', a name another of its columns had" "$DB"
run_test "merge_rename_swap_rows_untouched" \
  "SELECT group_concat(id||':'||b||':'||a) FROM t;" "1:1:1,2:2:2,3:3:3" "$DB"
run_test "merge_rename_swap_head_untouched" \
  "SELECT message FROM dolt_log LIMIT 1;" "swap" "$DB"
run_test_error_match "cherry_pick_rename_swap_refused" \
  "SELECT dolt_cherry_pick('f');" \
  "cannot apply: table 't' renames a column to 'b'" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_swap_theirs.db"; rm -f "$DB"
rename_reuse_base "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
UPDATE t SET a=10 WHERE id=1;
SELECT dolt_commit('-Am','edit a');
SELECT dolt_checkout('f');
ALTER TABLE t RENAME COLUMN a TO tmp;
ALTER TABLE t RENAME COLUMN b TO a;
ALTER TABLE t RENAME COLUMN tmp TO b;
SELECT dolt_commit('-Am','swap');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_rename_swap_theirs_refused" "SELECT dolt_merge('f');" \
  "renames a column to 'b', a name another of its columns had" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_chain.db"; rm -f "$DB"
rename_reuse_base "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
ALTER TABLE t RENAME COLUMN b TO c;
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','chain');
SELECT dolt_checkout('f');
UPDATE t SET a=10 WHERE id=1;
SELECT dolt_commit('-Am','edit a');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_rename_chain_refused" "SELECT dolt_merge('f');" \
  "renames a column to 'b', a name another of its columns had" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_onto_dropped_key_cell.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES(1,1,10,100),(2,2,20,200);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','drop b');
SELECT dolt_checkout('f');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t RENAME COLUMN c TO b;
SELECT dolt_commit('-Am','drop b, rename c to b');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_rename_onto_dropped_key_cell_refused" \
  "SELECT dolt_merge('f');" \
  "renames a column to 'b', a name another of its columns had" "$DB"
run_test "merge_rename_onto_dropped_key_cell_rows" \
  "SELECT group_concat(id||':'||a||':'||c, ' ') FROM t;" "1:1:100 2:2:200" "$DB"
rm -f "$DB"

# Dropping a column and adding another moves a later column by one slot. An
# edited row fits neither reading; an untouched row still shows the column
# kept its own values, so this is a drop and an add, not a rename.
for tag in varchar int; do
  ctype="VARCHAR(20)"; [ "$tag" = int ] && ctype=INT
  DB="$DLTEST_TMPDIR/test_merge_drop_add_not_rename_${tag}.db"; rm -f "$DB"
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, a INT, b $ctype, c INT);
INSERT INTO t VALUES(1,1,100,10),(2,2,200,20);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t ADD COLUMN d INT;
UPDATE t SET c=21 WHERE pk=2;
SELECT dolt_commit('-Am','main');
SELECT dolt_checkout('f');
INSERT INTO t VALUES(3,3,300,30);
SELECT dolt_commit('-Am','f');
SELECT dolt_checkout('main');
EOF
  run_test "merge_drop_add_not_rename_${tag}" \
    "SELECT dolt_merge('f') IS NOT NULL;
     SELECT group_concat(pk||':'||a||':'||c||':'||coalesce(d,'~'), ' ') FROM t;" \
    "1
1:1:10:~ 2:2:21:~ 3:3:30:~" "$DB"
  rm -f "$DB"
done

# Reverting a mid-table DROP COLUMN restores the column; the later edit of
# another column is no evidence of a rename.
DB="$DLTEST_TMPDIR/test_revert_mid_drop_column.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, a INT, b VARCHAR(20), c INT);
INSERT INTO t VALUES(1,1,'x',10),(2,2,'y',20);
SELECT dolt_commit('-Am','base');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','drop a');
SELECT dolt_branch('x');
UPDATE t SET b='q' WHERE pk=2;
SELECT dolt_commit('-Am','edit b');
EOF
run_test "revert_mid_drop_column_restores" \
  "SELECT dolt_revert('x') IS NOT NULL;
   SELECT group_concat(pk||':'||a||':'||b||':'||c, ' ') FROM t;" \
  "1
1:1:x:10 2:2:q:20" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_swap_edited.db"; rm -f "$DB"
rename_reuse_base "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
ALTER TABLE t RENAME COLUMN a TO tmp;
ALTER TABLE t RENAME COLUMN b TO a;
ALTER TABLE t RENAME COLUMN tmp TO b;
UPDATE t SET a=20 WHERE id=2;
SELECT dolt_commit('-Am','swap and edit');
SELECT dolt_checkout('f');
UPDATE t SET a=10 WHERE id=1;
SELECT dolt_commit('-Am','edit a');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_rename_swap_with_edits_refused" "SELECT dolt_merge('f');" \
  "renames a column to 'b', a name another of its columns had" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_same_both.db"; rm -f "$DB"
rename_reuse_base "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
ALTER TABLE t RENAME COLUMN a TO tmp;
ALTER TABLE t RENAME COLUMN b TO a;
ALTER TABLE t RENAME COLUMN tmp TO b;
SELECT dolt_commit('-Am','swap');
SELECT dolt_checkout('f');
ALTER TABLE t RENAME COLUMN a TO tmp;
ALTER TABLE t RENAME COLUMN b TO a;
ALTER TABLE t RENAME COLUMN tmp TO b;
UPDATE t SET b=10 WHERE id=1;
SELECT dolt_commit('-Am','swap and edit');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_rename_same_on_both_merges" "SELECT dolt_merge('f');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_rename_same_on_both_row" \
  "SELECT id||':'||b||':'||a FROM t WHERE id=1;" "1:10:1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_drop_shift.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES(1,1,1,1),(2,2,2,2);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','drop a');
SELECT dolt_checkout('f');
UPDATE t SET c=30 WHERE id=1;
SELECT dolt_commit('-Am','edit c');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_drop_shift_not_refused" "SELECT dolt_merge('f');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_drop_shift_row" \
  "SELECT id||':'||b||':'||c FROM t WHERE id=1;" "1:1:30" "$DB"
rm -f "$DB"

# Drop b and rename a to b. The kept cells are still a's. The other side's
# b must not land in the renamed column. Dolt accepts this direction and
# refuses the reverse.
DB="$DLTEST_TMPDIR/test_merge_rename_onto_drop.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','ours: drop b, rename a to b');
SELECT dolt_checkout('other');
INSERT INTO t VALUES (4,40,41,42);
SELECT dolt_commit('-Am','theirs: insert');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_rename_onto_drop_hash" "SELECT dolt_merge('other');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_rename_onto_drop_old" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=1;" "1|10|12" "$DB"
run_test "merge_rename_onto_drop_old2" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=2;" "2|20|22" "$DB"
run_test "merge_rename_onto_drop_new" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=4;" "4|40|42" "$DB"
run_test "merge_rename_onto_drop_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB"
run_test "merge_rename_onto_drop_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_cp_rename_onto_drop.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','ours: drop b, rename a to b');
SELECT dolt_checkout('other');
INSERT INTO t VALUES (4,40,41,42);
SELECT dolt_commit('-Am','theirs: insert');
SELECT dolt_checkout('main');
EOF
run_test_match "cherry_pick_rename_onto_drop_hash" \
  "SELECT dolt_cherry_pick('other');" "^[0-9a-f]{40}$" "$DB"
run_test "cherry_pick_rename_onto_drop_new" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=4;" "4|40|42" "$DB"
run_test "cherry_pick_rename_onto_drop_old" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=1;" "1|10|12" "$DB"
run_test "cherry_pick_rename_onto_drop_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_onto_drop_rev.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
INSERT INTO t VALUES (4,40,41,42);
SELECT dolt_commit('-Am','insert');
SELECT dolt_checkout('other');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','rename');
SELECT dolt_checkout('main');
EOF
run_test_error_match "merge_rename_onto_drop_rev_refused" "SELECT dolt_merge('other');" \
  "renames a column to 'b', a name another of its columns had" "$DB"
run_test "merge_rename_onto_drop_rev_row" \
  "SELECT id||'|'||a||'|'||b||'|'||c FROM t WHERE id=4;" "4|40|41|42" "$DB"
run_test "merge_rename_onto_drop_rev_head" \
  "SELECT message FROM dolt_log LIMIT 1;" "insert" "$DB"
run_test_error_match "cherry_pick_rename_onto_drop_rev_refused" \
  "SELECT dolt_cherry_pick('other');" \
  "cannot apply: table 't' renames a column to 'b'" "$DB"
run_test "cherry_pick_rename_onto_drop_rev_row" \
  "SELECT id||'|'||a||'|'||b||'|'||c FROM t WHERE id=4;" "4|40|41|42" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_onto_drop_ff.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
SELECT dolt_checkout('other');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','rename');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_rename_onto_drop_ff_hash" "SELECT dolt_merge('other');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_rename_onto_drop_ff_cols" \
  "SELECT group_concat(name, ',') FROM pragma_table_info('t');" "id,b,c" "$DB"
run_test "merge_rename_onto_drop_ff_row" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=1;" "1|10|12" "$DB"
run_test "merge_rename_onto_drop_ff_row2" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=2;" "2|20|22" "$DB"
rm -f "$DB"

# A real drop of a shifts b onto a's old slot. Name pairing still holds:
# the surviving b keeps b's cells, including a row inserted on the other side.
DB="$DLTEST_TMPDIR/test_merge_drop_a_distinct.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','drop a');
SELECT dolt_checkout('other');
INSERT INTO t VALUES (4,40,41,42);
SELECT dolt_commit('-Am','insert');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_drop_a_distinct_hash" "SELECT dolt_merge('other');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_drop_a_distinct_old" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=1;" "1|11|12" "$DB"
run_test "merge_drop_a_distinct_new" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=4;" "4|41|42" "$DB"
run_test "merge_drop_a_distinct_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_drop_a_distinct_rev.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
INSERT INTO t VALUES (4,40,41,42);
SELECT dolt_commit('-Am','insert');
SELECT dolt_checkout('other');
ALTER TABLE t DROP COLUMN a;
SELECT dolt_commit('-Am','drop a');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_drop_a_distinct_rev_hash" "SELECT dolt_merge('other');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_drop_a_distinct_rev_new" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=4;" "4|41|42" "$DB"
run_test "merge_drop_a_distinct_rev_old" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=1;" "1|11|12" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_onto_drop_edit.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','rename');
SELECT dolt_checkout('other');
UPDATE t SET a=99, b=98 WHERE id=1;
SELECT dolt_commit('-Am','edit a and b');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_rename_onto_drop_edit_hash" \
  "SELECT dolt_merge('other');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_rename_onto_drop_edit_row" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=1;" "1|99|12" "$DB"
run_test "merge_rename_onto_drop_edit_row2" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=2;" "2|20|22" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_rename_onto_drop_editb.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1,10,11,12),(2,20,21,22);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t RENAME COLUMN a TO b;
SELECT dolt_commit('-Am','rename');
SELECT dolt_checkout('other');
UPDATE t SET b=98 WHERE id=1;
SELECT dolt_commit('-Am','edit dropped b');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_rename_onto_drop_editb_hash" \
  "SELECT dolt_merge('other');" "^[0-9a-f]{40}$" "$DB"
run_test "merge_rename_onto_drop_editb_row" \
  "SELECT id||'|'||b||'|'||c FROM t WHERE id=1;" "1|10|12" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_plain_rename.db"; rm -f "$DB"
rename_reuse_base "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
ALTER TABLE t RENAME COLUMN a TO x;
SELECT dolt_commit('-Am','rename a');
SELECT dolt_checkout('f');
UPDATE t SET a=10 WHERE id=1;
SELECT dolt_commit('-Am','edit a');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_plain_rename_merges" "SELECT dolt_merge('f');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_plain_rename_row" \
  "SELECT id||':'||x||':'||b FROM t WHERE id=1;" "1:10:1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_drop_readd_default.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k TEXT PRIMARY KEY, v TEXT);
INSERT INTO t VALUES('a','1'),('b','2');
ALTER TABLE t ADD COLUMN x1 INTEGER NOT NULL DEFAULT 0;
ALTER TABLE t ADD COLUMN x2 INTEGER NOT NULL DEFAULT 0;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t DROP COLUMN x1;
ALTER TABLE t ADD COLUMN x1 INTEGER NOT NULL DEFAULT 0;
SELECT dolt_commit('-Am','drop and re-add x1');
SELECT dolt_checkout('f');
UPDATE t SET v='z' WHERE k='a';
SELECT dolt_commit('-Am','edit v');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_drop_readd_default_merges" "SELECT dolt_merge('f');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_drop_readd_default_rows" \
  "SELECT group_concat(k||':'||v||':'||x2||':'||x1) FROM t;" "a:z:0:0,b:2:0:0" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_drop_readd_null.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(k TEXT PRIMARY KEY, v TEXT);
INSERT INTO t VALUES('a','1'),('b','2');
ALTER TABLE t ADD COLUMN x1 INTEGER;
ALTER TABLE t ADD COLUMN x2 INTEGER;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('f');
ALTER TABLE t DROP COLUMN x1;
ALTER TABLE t ADD COLUMN x1 INTEGER;
SELECT dolt_commit('-Am','drop and re-add x1');
SELECT dolt_checkout('f');
UPDATE t SET v='z' WHERE k='a';
SELECT dolt_commit('-Am','edit v');
SELECT dolt_checkout('main');
EOF
run_test_match "merge_drop_readd_null_merges" "SELECT dolt_merge('f');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "merge_drop_readd_null_rows" \
  "SELECT group_concat(k||':'||v||':'||quote(x2)||':'||quote(x1)) FROM t;" \
  "a:z:NULL:NULL,b:2:NULL:NULL" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_disjoint_checks.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, UNIQUE(v));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, UNIQUE(v),
               CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, UNIQUE(v),
               CONSTRAINT ck_v CHECK(v > 0));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "disjoint_checks_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "disjoint_checks_both_present" \
  "SELECT (CASE WHEN sql LIKE '%ck_v%' THEN 1 ELSE 0 END)
        + (CASE WHEN sql LIKE '%ck_w%' THEN 1 ELSE 0 END)
        + (CASE WHEN sql LIKE '%UNIQUE%' THEN 1 ELSE 0 END)
     FROM sqlite_master WHERE name='t';" "3" "$DB"
run_test "disjoint_checks_row" "SELECT v||':'||w FROM t WHERE id=1;" "10:20" "$DB"
run_test "disjoint_checks_ok_row" "INSERT INTO t VALUES(2,11,21);" "" "$DB"
run_test_error_match "disjoint_checks_reject_v" \
  "INSERT INTO t VALUES(3,-1,21);" "CHECK constraint failed: ck_v" "$DB"
run_test_error_match "disjoint_checks_reject_w" \
  "INSERT INTO t VALUES(4,11,-1);" "CHECK constraint failed: ck_w" "$DB"
run_test "disjoint_checks_integrity" "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_disjoint_col_checks.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT CHECK(w > 0));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT CHECK(v > 0), w INT);
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "disjoint_col_checks_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test_error_match "disjoint_col_checks_reject_w" \
  "INSERT INTO t VALUES(2,11,-1);" "CHECK constraint failed" "$DB"
run_test "disjoint_col_checks_kept" \
  "SELECT (CASE WHEN sql LIKE '%CHECK(v > 0)%' THEN 1 ELSE 0 END)
        + (CASE WHEN sql LIKE '%CHECK(w > 0)%' THEN 1 ELSE 0 END)
     FROM sqlite_master WHERE name='t';" "2" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_keep_anc_checks.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, x INT,
               CONSTRAINT ck_v CHECK(v > 0));
INSERT INTO t VALUES(1,10,20,30);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, x INT,
               CONSTRAINT ck_v CHECK(v > 0), CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t VALUES(1,10,20,30);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, x INT,
               CONSTRAINT ck_v CHECK(v > 0), CONSTRAINT ck_x CHECK(x > 0));
INSERT INTO t VALUES(1,10,20,30);
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "ancestor_check_plus_disjoint_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "ancestor_check_plus_disjoint_all" \
  "SELECT (CASE WHEN sql LIKE '%ck_v%' THEN 1 ELSE 0 END)
        + (CASE WHEN sql LIKE '%ck_w%' THEN 1 ELSE 0 END)
        + (CASE WHEN sql LIKE '%ck_x%' THEN 1 ELSE 0 END)
     FROM sqlite_master WHERE name='t';" "3" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_same_col_checks.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT CHECK(v > 0));
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT CHECK(v > 5));
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT CHECK(v >= 0));
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-Am','ours');
EOF
run_test_error_match "same_column_checks_conflict" \
  "SELECT dolt_merge('feat');" "conflict|Merge has" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_check_name_clash.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, CONSTRAINT ck CHECK(w > 0));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, CONSTRAINT ck CHECK(v > 0));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','ours');
EOF
run_test_error_match "check_name_clash_conflict" \
  "SELECT dolt_merge('feat');" "conflict|Merge has" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_check_overlap.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, CONSTRAINT ck_v CHECK(v > 0));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT,
               CONSTRAINT ck_sum CHECK(v + w > 0));
INSERT INTO t VALUES(1,10,20);
SELECT dolt_commit('-Am','ours');
EOF
run_test_error_match "overlapping_check_columns_conflict" \
  "SELECT dolt_merge('feat');" "conflict|Merge has" "$DB"
rm -f "$DB"

# The other side's CHECK, DEFAULT, and added column survive together.
DB="$DLTEST_TMPDIR/test_merge_check_default_add.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1, w INT DEFAULT 1);
INSERT INTO t(id) VALUES (1);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1, w INT DEFAULT 9,
               extra INT DEFAULT 3, CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t(id, v, w) VALUES (1, 1, 1);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 4, w INT DEFAULT 1);
INSERT INTO t(id, v, w) VALUES (1, 1, 1);
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "check_default_add_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "check_default_add_row" \
  "SELECT id || '|' || v || '|' || w || '|' || extra FROM t WHERE id=1;" \
  "1|1|1|3" "$DB"
run_test "check_default_add_defaults" \
  "SELECT (SELECT dflt_value FROM pragma_table_info('t') WHERE name='v') || '|' ||
          (SELECT dflt_value FROM pragma_table_info('t') WHERE name='w') || '|' ||
          (SELECT dflt_value FROM pragma_table_info('t') WHERE name='extra');" \
  "4|9|3" "$DB"
run_test "check_default_add_check" \
  "SELECT count(*) FROM sqlite_master WHERE name='t' AND sql LIKE '%ck_w%';" \
  "1" "$DB"
run_test "check_default_add_insert_defaults" \
  "INSERT INTO t(id) VALUES(2);
   SELECT v || '|' || w || '|' || extra FROM t WHERE id=2;" \
  "4|9|3" "$DB"
run_test_error_match "check_default_add_rejects" \
  "INSERT INTO t(id, v, w) VALUES(3, 1, -5);" "CHECK constraint failed" "$DB"
rm -f "$DB"

# A default change and a new check, with no column add, both survive.
DB="$DLTEST_TMPDIR/test_merge_default_check_only.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1, w INT DEFAULT 1);
INSERT INTO t(id) VALUES (1);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1, w INT DEFAULT 1,
               CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t(id) VALUES (1);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 4, w INT DEFAULT 1);
INSERT INTO t(id) VALUES (1);
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "default_check_only_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "default_check_only_kept" \
  "SELECT (SELECT dflt_value FROM pragma_table_info('t') WHERE name='v') || '|' ||
          (SELECT count(*) FROM sqlite_master WHERE name='t' AND sql LIKE '%ck_w%');" \
  "4|1" "$DB"
run_test_error_match "default_check_only_rejects" \
  "INSERT INTO t(id, w) VALUES(2, -5);" "CHECK constraint failed" "$DB"
rm -f "$DB"

# Their foreign key stays when we add a different column.
DB="$DLTEST_TMPDIR/test_merge_fk_plus_column.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE);
INSERT INTO p VALUES (1, 10);
CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, x INT);
INSERT INTO c VALUES (1, 10, 1);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE c;
CREATE TABLE c(id INTEGER PRIMARY KEY, u INT, x INT, b INT DEFAULT 2,
               CONSTRAINT fk_u FOREIGN KEY(u) REFERENCES p(u));
INSERT INTO c(id, u, x) VALUES (1, 10, 1);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE c ADD COLUMN a INT DEFAULT 1;
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "fk_plus_column_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "fk_plus_column_shape" \
  "SELECT (SELECT count(*) FROM pragma_table_info('c') WHERE name='a') || '|' ||
          (SELECT count(*) FROM pragma_table_info('c') WHERE name='b') || '|' ||
          (SELECT dflt_value FROM pragma_table_info('c') WHERE name='a') || '|' ||
          (SELECT dflt_value FROM pragma_table_info('c') WHERE name='b') || '|' ||
          (SELECT count(*) FROM pragma_foreign_key_list('c'));" \
  "1|1|1|2|1" "$DB"
run_test "fk_plus_column_violation" \
  "INSERT INTO c(id, u, x) VALUES(2, 99, 1);
   SELECT count(*) FROM pragma_foreign_key_check;" \
  "1" "$DB"
rm -f "$DB"

# Their foreign key names a column they added in the same merge.
DB="$DLTEST_TMPDIR/test_merge_fk_on_added_col.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE p(id INTEGER PRIMARY KEY, u INT UNIQUE);
INSERT INTO p VALUES (1, 10);
CREATE TABLE c(id INTEGER PRIMARY KEY, x INT);
INSERT INTO c VALUES (1, 1);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE c;
CREATE TABLE c(id INTEGER PRIMARY KEY, x INT, u INT,
               CONSTRAINT fk_u FOREIGN KEY(u) REFERENCES p(u));
INSERT INTO c(id, x, u) VALUES (1, 1, 10);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE c ADD COLUMN a INT DEFAULT 1;
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "fk_on_added_col_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "fk_on_added_col_shape" \
  "SELECT (SELECT count(*) FROM pragma_table_info('c') WHERE name='a') || '|' ||
          (SELECT count(*) FROM pragma_table_info('c') WHERE name='u') || '|' ||
          (SELECT count(*) FROM pragma_foreign_key_list('c'));" \
  "1|1|1" "$DB"
run_test "fk_on_added_col_violation" \
  "INSERT INTO c(id, x, u) VALUES(2, 1, 99);
   SELECT count(*) FROM pragma_foreign_key_check;" \
  "1" "$DB"
rm -f "$DB"

# Their check names a column our rename removes.
DB="$DLTEST_TMPDIR/test_merge_check_renamed_away.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, CONSTRAINT ck_v CHECK(v > 0));
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME COLUMN v TO val;
SELECT dolt_commit('-Am','ours');
EOF
run_test_error_lastline "check_renamed_away_description" \
  "$(sc "SELECT description FROM dolt_schema_conflicts;")" \
  "check 'ck_v' references a column that will be deleted after merge" \
  "$DB" 'conflict|Merge has'
run_test "check_renamed_away_not_committed" \
  "SELECT sql FROM sqlite_master WHERE name='t';" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, val INT)" "$DB"
rm -f "$DB"

# Dropping the checked column is the same conflict.
DB="$DLTEST_TMPDIR/test_merge_check_dropped_col.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE t DROP COLUMN w;
SELECT dolt_commit('-Am','ours');
EOF
run_test_error_lastline "check_dropped_col_description" \
  "$(sc "SELECT description FROM dolt_schema_conflicts;")" \
  "check 'ck_w' references a column that will be deleted after merge" \
  "$DB" 'conflict|Merge has'
rm -f "$DB"

# A check on a column the rename keeps is composed with the rename.
DB="$DLTEST_TMPDIR/test_merge_check_rename_other.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE t RENAME COLUMN v TO val;
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "check_rename_other_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "check_rename_other_kept" \
  "SELECT (SELECT count(*) FROM pragma_table_info('t') WHERE name='val') || '|' ||
          (SELECT count(*) FROM pragma_table_info('t') WHERE name='w') || '|' ||
          (SELECT count(*) FROM sqlite_master WHERE name='t' AND sql LIKE '%ck_w%');" \
  "1|1|1" "$DB"
run_test_error_match "check_rename_other_rejects" \
  "INSERT INTO t(id, val, w) VALUES(2, 1, -1);" "CHECK constraint failed" "$DB"
rm -f "$DB"

# Their rename, our check on a column that still exists.
DB="$DLTEST_TMPDIR/test_merge_their_rename_our_check.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME COLUMN v TO val;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "their_rename_our_check_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "their_rename_our_check_kept" \
  "SELECT (SELECT count(*) FROM pragma_table_info('t') WHERE name='val') || '|' ||
          (SELECT count(*) FROM sqlite_master WHERE name='t' AND sql LIKE '%ck_w%');" \
  "1|1" "$DB"
rm -f "$DB"

# Disjoint checks plus their added column.
DB="$DLTEST_TMPDIR/test_merge_disjoint_checks_add.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT);
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, extra INT DEFAULT 3,
               CONSTRAINT ck_w CHECK(w > 0));
INSERT INTO t(id, v, w) VALUES (1, 10, 20);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, w INT, CONSTRAINT ck_v CHECK(v > 0));
INSERT INTO t VALUES (1, 10, 20);
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "disjoint_checks_add_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "disjoint_checks_add_kept" \
  "SELECT (SELECT count(*) FROM pragma_table_info('t') WHERE name='extra') || '|' ||
          (SELECT extra FROM t WHERE id=1) || '|' ||
          (CASE WHEN sql LIKE '%ck_v%' THEN 1 ELSE 0 END) || '|' ||
          (CASE WHEN sql LIKE '%ck_w%' THEN 1 ELSE 0 END)
     FROM sqlite_master WHERE name='t';" \
  "1|3|1|1" "$DB"
rm -f "$DB"

# One side tightens a check; the other adds a column.
DB="$DLTEST_TMPDIR/test_merge_modify_check_add.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, CONSTRAINT ck_v CHECK(v > 0));
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, CONSTRAINT ck_v CHECK(v > 5));
INSERT INTO t VALUES (1, 10);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN extra INT DEFAULT 3;
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "modify_check_add_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "modify_check_add_kept" \
  "SELECT (SELECT extra FROM t WHERE id=1) || '|' ||
          (SELECT count(*) FROM sqlite_master WHERE name='t' AND sql LIKE '%v > 5%');" \
  "3|1" "$DB"
run_test_error_match "modify_check_add_rejects" \
  "INSERT INTO t(id, v) VALUES(2, 1);" "CHECK constraint failed" "$DB"
rm -f "$DB"

# The old clause's text also appears inside a string default; only the
# real clause may be replaced.
DB="$DLTEST_TMPDIR/test_merge_check_in_literal.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1,
  note TEXT DEFAULT 'keep CONSTRAINT ck CHECK(v > 0) please',
  CONSTRAINT ck CHECK(v > 0));
INSERT INTO t(id, v) VALUES (1, 2);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1,
  note TEXT DEFAULT 'keep CONSTRAINT ck CHECK(v > 0) please',
  CONSTRAINT ck CHECK(v > 1));
INSERT INTO t(id, v) VALUES (1, 2);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN extra INT DEFAULT 4;
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "check_in_literal_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "check_in_literal_default_kept" \
  "INSERT INTO t(id, v) VALUES (2, 3); SELECT note || '|' || extra FROM t WHERE id=2;" \
  "keep CONSTRAINT ck CHECK(v > 0) please|4" "$DB"
run_test "check_in_literal_one_clause" \
  "SELECT (length(x) - length(replace(x, 'CONSTRAINT ck CHECK', ''))) / 19 FROM (SELECT replace(sql, '''keep CONSTRAINT ck CHECK(v > 0) please''', '') AS x FROM sqlite_master WHERE name='t');" \
  "1" "$DB"
run_test_error_match "check_in_literal_new_check_enforced" \
  "INSERT INTO t(id) VALUES (5);" "CHECK constraint failed" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_merge_fk_in_literal.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE p(id INTEGER PRIMARY KEY);
INSERT INTO p VALUES (1);
CREATE TABLE c(id INTEGER PRIMARY KEY, a INT,
  note TEXT DEFAULT 'see CONSTRAINT fk FOREIGN KEY(a) REFERENCES p(id)',
  CONSTRAINT fk FOREIGN KEY(a) REFERENCES p(id));
INSERT INTO c(id, a) VALUES (1, 1);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE c;
CREATE TABLE c(id INTEGER PRIMARY KEY, a INT,
  note TEXT DEFAULT 'see CONSTRAINT fk FOREIGN KEY(a) REFERENCES p(id)',
  CONSTRAINT fk FOREIGN KEY(a) REFERENCES p(id) ON DELETE CASCADE);
INSERT INTO c(id, a) VALUES (1, 1);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE c ADD COLUMN extra INT DEFAULT 9;
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "fk_in_literal_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test "fk_in_literal_default_kept" \
  "INSERT INTO c(id, a) VALUES (2, 1); SELECT note || '|' || extra FROM c WHERE id=2;" \
  "see CONSTRAINT fk FOREIGN KEY(a) REFERENCES p(id)|9" "$DB"
run_test "fk_in_literal_one_fk" "SELECT count(*) FROM pragma_foreign_key_list('c');" \
  "1" "$DB"
rm -f "$DB"

# A check the other side adds is not already present just because its text
# sits inside a string default.
DB="$DLTEST_TMPDIR/test_merge_added_check_in_literal.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT,
  note TEXT DEFAULT 'CONSTRAINT ck CHECK(v > 1)');
INSERT INTO t VALUES (1, 2, 'x');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT,
  note TEXT DEFAULT 'CONSTRAINT ck CHECK(v > 1)',
  CONSTRAINT ck CHECK(v > 1));
INSERT INTO t VALUES (1, 2, 'x');
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN extra INT DEFAULT 4;
SELECT dolt_commit('-Am','ours');
EOF
run_test_match "added_check_in_literal_merge" "SELECT dolt_merge('feat');" \
  "^[0-9a-f]{40}$" "$DB"
run_test_error_match "added_check_in_literal_enforced" \
  "INSERT INTO t(id, v) VALUES (2, 0);" "CHECK constraint failed" "$DB"
rm -f "$DB"

for shape in rowid without_rowid; do
  opts=""
  [ "$shape" = without_rowid ] && opts=" WITHOUT ROWID"
  for op in merge cherry_pick; do
    DB="$DLTEST_TMPDIR/test_drop_add_default_${shape}_${op}.db"; rm -f "$DB"
    cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, c INT)$opts;
INSERT INTO t VALUES (1,1,1,1),(2,2,2,2);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t ADD COLUMN y INT DEFAULT 1;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN w INT DEFAULT 6;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
    run_test_match "drop_add_default_${shape}_${op}" \
      "SELECT dolt_${op}('feat');" "^[0-9a-f]{40}$" "$DB"
    run_test "drop_add_default_${shape}_${op}_rows" \
      "SELECT group_concat(id||':'||a||':'||c||':'||quote(y)||':'||w, ' ') FROM (SELECT * FROM t ORDER BY id);" \
      "1:1:1:1:6 2:2:2:1:6" "$DB"
    rm -f "$DB"
  done
done

# Both branches add the same column with a different DEFAULT and no row
# edits: a schema conflict, as in Dolt, not a silent pick of ours.
for pk in "INTEGER PRIMARY KEY" "INT PRIMARY KEY"; do
  DB="$DLTEST_TMPDIR/test_dual_add_default.db"; rm -f "$DB"
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id $pk, a INT);
INSERT INTO t VALUES (1,1),(2,2);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t ADD COLUMN w INT DEFAULT 8;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN w INT DEFAULT 1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
EOF
  run_test_error_lastline "dual_add_default_only_schema_conflict_${pk%% *}" \
    "$(sc "SELECT table_name || '|' || description FROM dolt_schema_conflicts;")" \
    "t|both branches add column 'w' with different definitions" "$DB" \
    'Merge has [1-9][0-9]* conflict\(s\)'
  run_test_error_match "dual_add_default_only_autocommit_refused_${pk%% *}" \
    "SELECT dolt_merge('feat');" "conflicts detected" "$DB"
  run_test "dual_add_default_only_head_unchanged_${pk%% *}" \
    "SELECT message FROM dolt_log LIMIT 1;" "ours" "$DB"
  rm -f "$DB"
done

# One side adds a unique index on a column the other side drops, while both
# add the same new table and theirs adds tables sorting after it, which
# shift catalog numbers: the index goes with the column
# (as in Dolt) instead of leaving a schema row the merged table cannot load.
for dir in ours theirs; do
  IDX="CREATE UNIQUE INDEX ix ON t(x);"; DROP="ALTER TABLE t DROP COLUMN x;"
  if [ "$dir" = ours ]; then MAIN="$IDX"; FEAT="$DROP"; else MAIN="$DROP"; FEAT="$IDX"; fi
  DB="$DLTEST_TMPDIR/test_merge_idx_on_dropped_col_${dir}.db"; rm -f "$DB"
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER NOT NULL, a TEXT, x INTEGER NOT NULL DEFAULT 0, y INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(id DESC)) WITHOUT ROWID;
CREATE TABLE p(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
$MAIN
CREATE TABLE both_new(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id));
SELECT dolt_commit('-Am','main side');
SELECT dolt_checkout('feat');
$FEAT
CREATE TABLE both_new(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES p(id));
CREATE TABLE u_a(id INTEGER PRIMARY KEY);
CREATE TABLE u_b(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','feat side');
SELECT dolt_checkout('main');
EOF
  run_test_match "merge_index_on_dropped_column_${dir}" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "merge_index_on_dropped_column_${dir}_schema" \
    "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE tbl_name='t' ORDER BY name); PRAGMA integrity_check;" \
    "t
ok" "$DB"
  rm -f "$DB"
done

# Theirs-only schema change with no theirs row writes must propagate schemaHash
# and flags into the merged catalog entry.
for kind in add_default add_virtual rename_col; do
  DB="$DLTEST_TMPDIR/test_theirs_schema_only_${kind}.db"; rm -f "$DB"
  case "$kind" in
    add_default) ALTER_SQL="ALTER TABLE t ADD COLUMN b INT DEFAULT 99;" ;;
    add_virtual) ALTER_SQL="ALTER TABLE t ADD COLUMN b INT AS (a+1) VIRTUAL;" ;;
    rename_col)  ALTER_SQL="ALTER TABLE t RENAME COLUMN a TO a2;" ;;
  esac
  cat <<EOF | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
CREATE TABLE u(id INTEGER PRIMARY KEY, x INT);
INSERT INTO t VALUES(1, 10);
INSERT INTO u VALUES(1, 1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
INSERT INTO u VALUES(2, 2);
SELECT dolt_commit('-am','ours u');
SELECT dolt_checkout('feat');
$ALTER_SQL
SELECT dolt_commit('-am','theirs schema only');
SELECT dolt_checkout('main');
EOF
  run_test_match "theirs_schema_only_${kind}_merge" \
    "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
  run_test "theirs_schema_only_${kind}_diff_feat_head" \
    "SELECT to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('feat', 'HEAD');" \
    "u|modified|1|0" "$DB"
  run_test "theirs_schema_only_${kind}_diff_parent_head" \
    "SELECT to_table_name||'|'||diff_type||'|'||schema_change FROM dolt_diff_summary('HEAD~1', 'HEAD');" \
    "t|modified|1" "$DB"
  run_test "theirs_schema_only_${kind}_integrity" \
    "PRAGMA integrity_check;" "ok" "$DB"
  rm -f "$DB"
done

# Theirs-only schema change with ours row modification on the same table.
DB="$DLTEST_TMPDIR/test_theirs_schema_only_ours_row.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES(1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES(2, 20);
SELECT dolt_commit('-am','ours row');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN b INT DEFAULT 99;
SELECT dolt_commit('-am','theirs add col');
SELECT dolt_checkout('main');
EOF
run_test_match "theirs_schema_only_ours_row_merge" \
  "SELECT dolt_merge('feat');" "^[0-9a-f]{40}$" "$DB"
run_test "theirs_schema_only_ours_row_diff_feat_head" \
  "SELECT to_table_name||'|'||diff_type||'|'||data_change||'|'||schema_change FROM dolt_diff_summary('feat', 'HEAD');" \
  "t|modified|1|0" "$DB"
run_test "theirs_schema_only_ours_row_diff_parent_head" \
  "SELECT to_table_name||'|'||diff_type||'|'||schema_change FROM dolt_diff_summary('HEAD~1', 'HEAD');" \
  "t|modified|1" "$DB"
run_test "theirs_schema_only_ours_row_values" \
  "SELECT group_concat(id||':'||a||':'||b, ' ') FROM (SELECT * FROM t ORDER BY id);" \
  "1:10:99 2:20:99" "$DB"
run_test "theirs_schema_only_ours_row_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

# Theirs-only CHECK constraint added with no theirs row writes must catch a
# violating row inserted on ours.
DB="$DLTEST_TMPDIR/test_theirs_schema_only_check.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES(1, 10);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES(2, -5);
SELECT dolt_commit('-am','ours bad row');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN b INT CHECK(a > 0);
SELECT dolt_commit('-am','theirs add check');
SELECT dolt_checkout('main');
EOF
run_test_error_match "theirs_schema_only_check_autocommit" \
  "SELECT dolt_merge('feat');" "constraint violations" "$DB"
run_test_error_lastline "theirs_schema_only_check_tx_violations" \
  "$(sc "SELECT \"table\"||'|'||num_violations FROM dolt_constraint_violations;")" \
  "t|1" "$DB" \
  "Merge resulted in constraint violations"
rm -f "$DB"

# Issue #6290: Disjoint drops of the last remaining tables must zero
# sqlite_master root when all schema rows are filtered out (nRows == 0).
DB="$DLTEST_TMPDIR/test_disjoint_drop_empty_master.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE t1(a INT PRIMARY KEY);
CREATE TABLE t2(a INT PRIMARY KEY);
SELECT dolt_commit('-Am', 'c1');
SELECT dolt_branch('feature');
DROP TABLE t1;
SELECT dolt_commit('-Am', 'main drops t1');
SELECT dolt_checkout('feature');
DROP TABLE t2;
SELECT dolt_commit('-Am', 'feature drops t2');
SELECT dolt_checkout('main');
EOF
run_test_match "disjoint_drop_empty_master_merge" \
  "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB"
run_test "disjoint_drop_empty_master_live" \
  "SELECT count(*) FROM sqlite_master;" "0" "$DB"
run_test "disjoint_drop_empty_master_reopen" \
  "SELECT count(*) FROM sqlite_master;" "0" "$DB"
run_test "disjoint_drop_empty_master_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB"
rm -f "$DB"

dltest_finish
