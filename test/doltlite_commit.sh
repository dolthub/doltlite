#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"
DOLTLITE="${1:-./doltlite}"
PASS=0
FAIL=0
ERRORS=""

run_sql() {
  dltest_run_sql "$1" "$2"
}



echo "=== Doltlite Commit & Log Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_dolt_commit.db"
rm -f "$DB"

run_test_match "commit_returns_hash" \
  "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT dolt_commit('-A', '-m', 'init');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "commit_requires_message" \
  "SELECT dolt_commit();" \
  "Error near line 1: dolt_commit requires a message: SELECT dolt_commit('-m', 'msg')" "$DB"

DB_DUP="$DLTEST_TMPDIR/test_dolt_commit_dup.db"
rm -f "$DB_DUP"
run_test "commit_repeated_message" \
  "SELECT dolt_commit('-m', 'a', '-m', 'b');" \
  "Error near line 1: error: multiple values provided for \`message'" "$DB_DUP"
run_test "commit_repeated_uppercase_a" \
  "SELECT dolt_commit('-A', '-A', '-m', 'x');" \
  "Error near line 1: error: multiple values provided for \`ALL'" "$DB_DUP"
run_test "commit_repeated_message_not_recorded" \
  "SELECT count(*) FROM dolt_log;" \
  "1" "$DB_DUP"

run_test_match "log_shows_commit" \
  "SELECT message FROM dolt_log;" \
  "init" "$DB"

run_test_match "log_has_committer" \
  "SELECT committer FROM dolt_log;" \
  "doltlite" "$DB"

run_test_match "log_has_hash" \
  "SELECT commit_hash FROM dolt_log;" \
  "^[0-9a-f]{40}$" "$DB"

run_test_match "second_commit" \
  "INSERT INTO t VALUES(2); SELECT dolt_commit('-A', '-m', 'add row 2');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "log_count_two" \
  "SELECT count(*) FROM dolt_log;" \
  "3" "$DB"

run_test_match "log_order" \
  "SELECT message FROM dolt_log;" \
  "add row 2" "$DB"

run_test_match "commit_with_author" \
  "INSERT INTO t VALUES(3); SELECT dolt_commit('-A', '-m', 'add 3', '--author', 'Alice <alice@test.com>');" \
  "^[0-9a-f]{40}$" "$DB"

run_test "author_name" \
  "SELECT committer FROM dolt_log LIMIT 1;" \
  "Alice" "$DB"

run_test "author_email" \
  "SELECT email FROM dolt_log LIMIT 1;" \
  "alice@test.com" "$DB"

run_test "log_count_three" \
  "SELECT count(*) FROM dolt_log;" \
  "4" "$DB"

DB2="$DLTEST_TMPDIR/test_dolt_persist.db"
rm -f "$DB2"

echo "CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO items VALUES(1,'hat'),(2,'coat'); SELECT dolt_commit('-A', '-m', 'create items');" | $DOLTLITE "$DB2" > /dev/null 2>&1

run_test "persist_data" \
  "SELECT name FROM items ORDER BY id;" \
  "hat
coat" "$DB2"

run_test "persist_log" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "create items" "$DB2"

run_test_match "commit_after_alter" \
  "ALTER TABLE items ADD COLUMN price REAL DEFAULT 0; SELECT dolt_commit('-A', '-m', 'add price column');" \
  "^[0-9a-f]{40}$" "$DB2"

run_test "log_after_alter" \
  "SELECT count(*) FROM dolt_log;" \
  "3" "$DB2"

DB7="$DLTEST_TMPDIR/test_dolt_commit_rename_reopen.db"
rm -f "$DB7"

echo "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT);
INSERT INTO a VALUES(1,'base');
SELECT dolt_commit('-A','-m','init');
ALTER TABLE a RENAME TO b;
INSERT INTO b VALUES(2,'x');
SELECT dolt_add('b');
SELECT dolt_commit('-m','rename and edit');" | $DOLTLITE "$DB7" > /dev/null 2>&1

run_test "reopen_rename_commit_status_clean" \
  "SELECT count(*) FROM dolt_status;" \
  "0" "$DB7"

run_test "reopen_rename_commit_schema" \
  "SELECT group_concat(name || ':' || lower(type), '|') FROM pragma_table_info('b');" \
  "id:integer|s:text" "$DB7"

run_test "reopen_rename_commit_rows" \
  "SELECT s FROM b ORDER BY id;" \
  "base
x" "$DB7"

DB8="$DLTEST_TMPDIR/test_dolt_commit_recreate_reopen.db"
rm -f "$DB8"

echo "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT);
INSERT INTO a VALUES(1,'base');
SELECT dolt_commit('-A','-m','init');
DROP TABLE a;
CREATE TABLE a(k INTEGER PRIMARY KEY, n INTEGER);
INSERT INTO a VALUES(7,70);
SELECT dolt_add('a');
SELECT dolt_commit('-m','recreate a');" | $DOLTLITE "$DB8" > /dev/null 2>&1

run_test "reopen_recreate_commit_status_clean" \
  "SELECT count(*) FROM dolt_status;" \
  "0" "$DB8"

run_test "reopen_recreate_commit_schema" \
  "SELECT group_concat(name || ':' || lower(type), '|') FROM pragma_table_info('a');" \
  "k:integer|n:integer" "$DB8"

run_test "reopen_recreate_commit_rows" \
  "SELECT k || '|' || n FROM a;" \
  "7|70" "$DB8"

DB9="$DLTEST_TMPDIR/test_dolt_commit_schema_only.db"
rm -f "$DB9"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','init');
ALTER TABLE t ADD COLUMN n INTEGER;
SELECT dolt_add('t');
INSERT INTO t VALUES(2,'x',2);
SELECT dolt_commit('-m','schema only staged');" | $DOLTLITE "$DB9" > /dev/null 2>&1

run_test "reopen_schema_only_commit_status_preserves_unstaged" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status ORDER BY table_name, staged, status;" \
  "t|0|modified" "$DB9"

run_test "reopen_schema_only_commit_schema" \
  "SELECT group_concat(name || ':' || lower(type), '|') FROM pragma_table_info('t');" \
  "id:integer|s:text|n:integer" "$DB9"

run_test "reopen_schema_only_commit_rows" \
  "SELECT id || '|' || s || '|' || coalesce(n,'NULL') FROM t ORDER BY id;" \
  "1|base|NULL
2|x|2" "$DB9"

run_test "empty_log" \
  "SELECT count(*) FROM dolt_log;" \
  "1" ":memory:"

DB3="$DLTEST_TMPDIR/test_dolt_nochange.db"
rm -f "$DB3"

echo "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT dolt_commit('-A', '-m', 'first');" | $DOLTLITE "$DB3" > /dev/null 2>&1

run_test "commit_no_changes" \
  "SELECT dolt_commit('-m', 'no changes');" \
  "Error near line 1: nothing to commit, working tree clean (use dolt_add to stage changes)" "$DB3"

run_test "one_commit_after_no_change" \
  "SELECT count(*) FROM dolt_log;" \
  "2" "$DB3"

DB_BOTH="$DLTEST_TMPDIR/test_dolt_allow_skip_empty.db"
rm -f "$DB_BOTH"
echo "CREATE TABLE t(a INT PRIMARY KEY); SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB_BOTH" >/dev/null 2>&1
run_test "commit_allow_and_skip_empty_refused" \
  "SELECT dolt_commit('--allow-empty','--skip-empty','-m','both');" \
  "Error near line 1: cannot use both --allow-empty and --skip-empty" "$DB_BOTH"
run_test "commit_allow_and_skip_empty_no_commit" \
  "SELECT count(*) FROM dolt_log;" \
  "2" "$DB_BOTH"

DB4="$DLTEST_TMPDIR/test_dolt_multi.db"
rm -f "$DB4"

run_test_match "multi_table_commit" \
  "CREATE TABLE a(x); CREATE TABLE b(y); INSERT INTO a VALUES(1); INSERT INTO b VALUES(2); SELECT dolt_commit('-A', '-m', 'two tables');" \
  "^[0-9a-f]{40}$" "$DB4"

run_test "multi_table_data_a" \
  "SELECT * FROM a;" \
  "1" "$DB4"

run_test "multi_table_data_b" \
  "SELECT * FROM b;" \
  "2" "$DB4"

run_test "log_column_count" \
  "SELECT count(*) FROM pragma_table_info('dolt_log');" \
  "6" ":memory:"

run_test_match "log_select_columns" \
  "SELECT commit_hash, committer, email, date, message FROM dolt_log LIMIT 1;" \
  "." "$DB"

DB5="$DLTEST_TMPDIR/test_dolt_compound.db"; rm -f "$DB5"

echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','seed');" | $DOLTLITE "$DB5" > /dev/null 2>&1

run_test_match "compound_am" \
  "INSERT INTO t VALUES(2,'a');
SELECT dolt_commit('-am','compound flag commit');" \
  "^[0-9a-f]{40}$" "$DB5"

run_test "compound_am_message" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "compound flag commit" "$DB5"

run_test "compound_am_data" \
  "SELECT v FROM t WHERE id=2;" \
  "a" "$DB5"

DB6="$DLTEST_TMPDIR/test_dolt_compound2.db"; rm -f "$DB6"

run_test_match "compound_Am" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'b');
SELECT dolt_commit('-Am','uppercase A compound');" \
  "^[0-9a-f]{40}$" "$DB6"

run_test "compound_Am_message" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "uppercase A compound" "$DB6"

DB7="$DLTEST_TMPDIR/test_dolt_compound3.db"; rm -f "$DB7"

run_test_match "compound_ma_with_add" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_commit('-ma');" \
  "^[0-9a-f]{40}$" "$DB7"

run_test "compound_ma_message_is_a" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "a" "$DB7"

DB8="$DLTEST_TMPDIR/test_dolt_compound4.db"; rm -f "$DB8"

run_test_match "compound_am_multi_1" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO t VALUES(1,10);
SELECT dolt_commit('-Am','first');" \
  "^[0-9a-f]{40}$" "$DB8"

run_test_match "compound_am_multi_2" \
  "INSERT INTO t VALUES(2,20);
SELECT dolt_commit('-am','second');" \
  "^[0-9a-f]{40}$" "$DB8"

run_test "compound_am_multi_count" \
  "SELECT count(*) FROM dolt_log;" \
  "3" "$DB8"

run_test "compound_am_multi_data" \
  "SELECT count(*) FROM t;" \
  "2" "$DB8"

# Named dolt_add stages the table's indexes; -am must keep index roots paired across catalog domains.
DB9="$DLTEST_TMPDIR/test_dolt_stageidx.db"; rm -f "$DB9"

run_test_match "staged_index_named_add_setup"   "CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO a VALUES(1,10);
CREATE INDEX av ON a(v);
SELECT dolt_commit('-Am','c1');"   "^[0-9a-f]{40}$" "$DB9"

run_test_match "staged_index_named_add_commit"   "CREATE TABLE b(id INTEGER PRIMARY KEY, w INTEGER);
INSERT INTO b VALUES(1,5);
CREATE INDEX bw ON b(w);
SELECT dolt_add('b');
UPDATE a SET v=11;
SELECT dolt_commit('-am','mix');"   "^[0-9a-f]{40}$" "$DB9"

run_test "staged_index_survives_reset"   "SELECT dolt_reset('--hard');
SELECT group_concat(v) FROM a INDEXED BY av;
SELECT group_concat(w) FROM b INDEXED BY bw;"   "0
11
5" "$DB9"

run_test "staged_index_integrity"   "PRAGMA integrity_check;"   "ok" "$DB9"

DB10="$DLTEST_TMPDIR/test_dolt_stagedrop.db"; rm -f "$DB10"

run_test_match "staged_drop_index_setup"   "CREATE TABLE a(id INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO a VALUES(1,10);
CREATE INDEX av ON a(v);
SELECT dolt_commit('-Am','c1');"   "^[0-9a-f]{40}$" "$DB10"

run_test_match "staged_drop_index_commit"   "DROP TABLE a;
SELECT dolt_add('a');
SELECT dolt_commit('-m','dropped');"   "^[0-9a-f]{40}$" "$DB10"

run_test "staged_drop_no_orphan_entries"   "SELECT dolt_reset('--hard');
SELECT count(*) FROM sqlite_master;
PRAGMA integrity_check;"   "0
0
ok" "$DB10"

# Named add must not adopt unstaged views/triggers, and neither does -am
# until dolt_schemas is tracked; -A does.
DB11="$DLTEST_TMPDIR/test_dolt_viewstage.db"; rm -f "$DB11"

run_test_match "view_stage_setup"   "CREATE TABLE t(a INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','base');"   "^[0-9a-f]{40}$" "$DB11"

run_test_match "view_stage_named_commit"   "ALTER TABLE t ADD COLUMN c INTEGER;
CREATE VIEW vv AS SELECT a FROM t;
CREATE TRIGGER trg AFTER INSERT ON t BEGIN SELECT 1; END;
SELECT dolt_add('t');
SELECT dolt_commit('-m','only t');"   "^[0-9a-f]{40}$" "$DB11"

run_test "view_stays_out_of_named_commit"   "SELECT dolt_checkout('-b','named_head');
SELECT count(*) FROM sqlite_master WHERE type IN ('view','trigger');
SELECT count(*) FROM pragma_table_info('t');
SELECT dolt_checkout('main');
SELECT count(*) FROM sqlite_master WHERE type IN ('view','trigger');"   "0
0
2
0
2" "$DB11"

run_test "untracked_views_survive_hard_reset"   "SELECT count(*) FROM sqlite_master WHERE type IN ('view','trigger');
SELECT dolt_reset('--hard');
SELECT count(*) FROM sqlite_master WHERE type IN ('view','trigger');
SELECT count(*) FROM pragma_table_info('t');"   "2
0
2
2" "$DB11"

run_test_match "untracked_view_stays_out_of_am"   "CREATE VIEW v2 AS SELECT a FROM t; INSERT INTO t(a) VALUES(1);
SELECT dolt_commit('-am','am');"   "^[0-9a-f]{40}$" "$DB11"

run_test "view_not_in_am_commit"   "SELECT dolt_checkout('-b','am_head');
SELECT count(*) FROM sqlite_master WHERE type IN ('view','trigger');
SELECT dolt_checkout('main');
SELECT count(*) FROM sqlite_master WHERE type IN ('view','trigger');"   "0
0
0
3" "$DB11"

run_test_match "tracked_view_rides_with_am"   "SELECT dolt_add('dolt_schemas');
SELECT dolt_commit('-m','track schemas');
CREATE VIEW v3 AS SELECT a FROM t; INSERT INTO t(a) VALUES(2);
SELECT dolt_commit('-am','am tracked');"   "^[0-9a-f]{40}$" "$DB11"

run_test "view_in_am_commit"   "SELECT dolt_checkout('-b','am_tracked_head');
SELECT name FROM sqlite_master WHERE type='view' ORDER BY name;
SELECT count(*) FROM sqlite_master WHERE type='trigger';"   "0
v2
v3
vv
1" "$DB11"

# Named add must not adopt other tables' unstaged schema; staged index roots must survive.
DB12="$DLTEST_TMPDIR/test_dolt_namedscope.db"; rm -f "$DB12"

run_test_match "named_scope_setup"   "CREATE TABLE p(id INTEGER PRIMARY KEY, v INT);
INSERT INTO p VALUES(1,1);
SELECT dolt_commit('-Am','base');"   "^[0-9a-f]{40}$" "$DB12"

run_test_match "named_scope_commit"   "ALTER TABLE p ADD COLUMN c INT;
CREATE TABLE q(id INTEGER PRIMARY KEY);
SELECT dolt_add('q');
SELECT dolt_commit('-m','only q');"   "^[0-9a-f]{40}$" "$DB12"

run_test "unstaged_alter_stays_out"   "SELECT dolt_reset('--hard');
SELECT count(*) FROM pragma_table_info('p');
SELECT count(*) FROM q;
PRAGMA integrity_check;"   "0
2
0
ok" "$DB12"

DB13="$DLTEST_TMPDIR/test_dolt_stagedidx.db"; rm -f "$DB13"

run_test_match "staged_index_collision_setup"   "CREATE TABLE p(id INTEGER PRIMARY KEY, v INT);
INSERT INTO p VALUES(1,1);
CREATE INDEX ip ON p(v);
SELECT dolt_commit('-Am','base');"   "^[0-9a-f]{40}$" "$DB13"

run_test_match "staged_index_collision_commit"   "UPDATE p SET v=2;
SELECT dolt_add('-A');
DROP INDEX ip;
CREATE TABLE q(id INTEGER PRIMARY KEY);
SELECT dolt_add('q');
SELECT dolt_commit('-m','mix');"   "^[0-9a-f]{40}$" "$DB13"

run_test "staged_index_survives_unstaged_drop"   "SELECT dolt_reset('--hard');
SELECT v FROM p INDEXED BY ip;
SELECT count(*) FROM q;
PRAGMA integrity_check;"   "0
2
0
ok" "$DB13"

DB14="$DLTEST_TMPDIR/test_dolt_staged_untracked.db"; rm -f "$DB14"

run_test_match "staged_untracked_setup"   "CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO kv VALUES(1,'base');
SELECT dolt_commit('-Am','base');"   "^[0-9a-f]{40}$" "$DB14"

run_test_match "staged_untracked_commit"   "CREATE TABLE aux(id INTEGER PRIMARY KEY);
INSERT INTO kv VALUES(2,'next');
SELECT dolt_add('kv');
SELECT dolt_commit('-m','staged');"   "[0-9a-f]{40}$" "$DB14"

run_test "staged_untracked_head_reopens"   "SELECT dolt_reset('--hard');
SELECT group_concat(id) FROM kv;
SELECT group_concat(name,'|') FROM (
  SELECT name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY name
);
PRAGMA integrity_check;"   "0
1,2
aux|kv
ok" "$DB14"

DB15="$DLTEST_TMPDIR/test_dolt_author.db"; rm -f "$DB15"

run_test_error_match "author_validation_setup"   "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','base');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-Am','bad','--author','not-an-author');" \
  "Author not formatted correctly" "$DB15"

run_test "malformed_author_does_not_commit" \
  "SELECT count(*) FROM dolt_log WHERE message='bad';" "0" "$DB15"

run_test_error_match "empty_author_rejected" \
  "SELECT dolt_commit('-m','bad','--author','');" \
  "Option 'author' requires a value" "$DB15"

run_test_error_match "empty_author_email_rejected" \
  "SELECT dolt_commit('-Am','empty email','--author','Edge Case <>');" \
  "Aborting commit due to empty author email" "$DB15"

run_test "empty_author_email_does_not_commit" \
  "SELECT count(*) FROM dolt_log WHERE message='empty email';" "0" "$DB15"

run_test_match "author_without_closing_bracket" \
  "SELECT dolt_commit('-Am','missing close','--author','John Doe <john@example.com');" \
  "^[0-9a-f]{40}$" "$DB15"

run_test "author_without_closing_bracket_fields" \
  "SELECT committer || '|' || email FROM dolt_log WHERE message='missing close';" \
  "John Doe|john@example.com" "$DB15"

run_test_match "author_removes_closing_brackets" \
  "INSERT INTO t VALUES(3);
SELECT dolt_commit('-Am','brackets','--author','Angle <a>b>');" \
  "^[0-9a-f]{40}$" "$DB15"

run_test "author_removes_closing_brackets_fields" \
  "SELECT committer || '|' || email FROM dolt_log WHERE message='brackets';" \
  "Angle|ab" "$DB15"

DB16="$DLTEST_TMPDIR/test_dolt_nul_args.db"; rm -f "$DB16"

run_test_match "nul_argument_setup" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','base');
INSERT INTO t VALUES(2);" \
  "^[0-9a-f]{40}$" "$DB16"

run_test_error_match "nul_positional_rejected" \
  "SELECT dolt_branch('visible' || char(0) || 'hidden');" \
  "command arguments may not contain NUL bytes" "$DB16"

run_test "nul_positional_does_not_create_prefix_branch" \
  "SELECT count(*) FROM dolt_branches WHERE name='visible';" \
  "0" "$DB16"

run_test_error_match "nul_table_argument_rejected" \
  "SELECT dolt_add('t' || char(0) || 'hidden');" \
  "command arguments may not contain NUL bytes" "$DB16"

run_test "nul_table_argument_does_not_stage_prefix" \
  "SELECT staged FROM dolt_status WHERE table_name='t';" \
  "0" "$DB16"

run_test_error_match "nul_detached_option_value_rejected" \
  "SELECT dolt_commit('-A','-m','visible' || char(0) || 'hidden');" \
  "command arguments may not contain NUL bytes" "$DB16"

run_test_error_match "nul_attached_option_value_rejected" \
  "SELECT dolt_commit('-A','-mvisible' || char(0) || 'hidden');" \
  "command arguments may not contain NUL bytes" "$DB16"

run_test "nul_option_values_do_not_commit_or_stage" \
  "SELECT count(*) FROM dolt_log WHERE message='visible';
SELECT staged FROM dolt_status WHERE table_name='t';" \
  "0
0" "$DB16"

NUL_REF="'main' || char(0) || 'zzz'"
for q in "SELECT count(*) FROM dolt_log($NUL_REF)" \
         "SELECT dolt_hashof($NUL_REF)" \
         "SELECT dolt_hashof_db($NUL_REF)" \
         "SELECT dolt_merge_base($NUL_REF, 'main')" \
         "SELECT count(*) FROM dolt_at_t($NUL_REF)" \
         "SELECT count(*) FROM dolt_history_t($NUL_REF)" \
         "SELECT count(*) FROM dolt_diff_t($NUL_REF, 'main')" \
         "SELECT count(*) FROM dolt_diff_t('main..' || $NUL_REF)" \
         "SELECT count(*) FROM dolt_diff_summary($NUL_REF, 'main')" \
         "SELECT count(*) FROM dolt_diff_stat('main', 'WORKING', 't' || char(0))" \
         "SELECT count(*) FROM dolt_patch('main', 'WORKING', 't' || char(0))" \
         "SELECT count(*) FROM dolt_schema_diff($NUL_REF, 'main')" \
         "SELECT dolt_hashof_table('t' || char(0))"; do
  run_test_error_match "nul_read_argument_rejected: $q" "$q" \
    "contains a NUL byte|invalid ref spec|table not found" "$DB16"
done

run_test "nul_filter_values_match_nothing" \
  "SELECT count(*) FROM dolt_log WHERE commit_hash=dolt_hashof('main') || char(0);
SELECT count(*) FROM dolt_commit_ancestors WHERE commit_hash=dolt_hashof('main') || char(0);
SELECT count(*) FROM dolt_history_t WHERE commit_hash=dolt_hashof('main') || char(0);
SELECT count(*) FROM dolt_diff WHERE table_name='t' || char(0);" \
  "0
0
0
0" "$DB16"

DB17="$DLTEST_TMPDIR/test_dolt_commit_missing_fk.db"; rm -f "$DB17"

run_test "missing_fk_empty_setup" \
  "CREATE TABLE parents(id INTEGER PRIMARY KEY);
CREATE TABLE children(id INTEGER PRIMARY KEY, parent_id INTEGER,
  FOREIGN KEY(parent_id) REFERENCES parents(id));
SELECT dolt_add('children');" \
  "0" "$DB17"

HEAD17=$(run_sql "SELECT dolt_hashof('HEAD');" "$DB17")
STAGED17=$(run_sql "SELECT dolt_hashof('STAGED');" "$DB17")

run_test_error_match "missing_fk_empty_rejected" \
  "SELECT dolt_commit('-m','child only');" \
  "foreign key.*children.*parents" "$DB17"

run_test "missing_fk_failure_keeps_head" \
  "SELECT dolt_hashof('HEAD');" "$HEAD17" "$DB17"

run_test "missing_fk_failure_keeps_staged" \
  "SELECT dolt_hashof('STAGED');" "$STAGED17" "$DB17"

run_test "missing_fk_failure_survives_reopen" \
  "SELECT table_name || '|' || staged || '|' || status
   FROM dolt_status ORDER BY table_name, staged;" \
  "children|1|new table
parents|0|new table" "$DB17"

run_test_match "missing_fk_child_then_parent_commits" \
  "SELECT dolt_add('parents');
SELECT dolt_commit('-m','both');" \
  "[0-9a-f]{40}$" "$DB17"

DB18="$DLTEST_TMPDIR/test_dolt_commit_missing_fk_force.db"; rm -f "$DB18"

run_test "missing_fk_populated_setup" \
  "CREATE TABLE parents(id INTEGER PRIMARY KEY);
CREATE TABLE children(id INTEGER PRIMARY KEY, parent_id INTEGER,
  FOREIGN KEY(parent_id) REFERENCES parents(id));
INSERT INTO parents VALUES(1);
INSERT INTO children VALUES(1,1);
SELECT dolt_add('children');" \
  "0" "$DB18"

run_test_error_match "missing_fk_populated_rejected" \
  "SELECT dolt_commit('-m','child only');" \
  "foreign key.*children.*parents" "$DB18"

run_test_match "missing_fk_force_commits" \
  "SELECT dolt_commit('--force','-m','child only');" \
  "^[0-9a-f]{40}$" "$DB18"

run_test "missing_fk_force_advances_head" \
  "SELECT count(*) FROM dolt_log WHERE message='child only';" \
  "1" "$DB18"

DB19="$DLTEST_TMPDIR/test_dolt_commit_fk_parent_first.db"; rm -f "$DB19"

run_test_match "missing_fk_parent_then_child_commits" \
  "CREATE TABLE parents(id INTEGER PRIMARY KEY);
CREATE TABLE children(id INTEGER PRIMARY KEY, parent_id INTEGER,
  FOREIGN KEY(parent_id) REFERENCES PaReNtS(id));
SELECT dolt_add('parents');
SELECT dolt_add('children');
SELECT dolt_commit('-m','both');" \
  "[0-9a-f]{40}$" "$DB19"

DB20="$DLTEST_TMPDIR/test_dolt_commit_fk_self.db"; rm -f "$DB20"

run_test_match "missing_fk_quoted_self_reference_commits" \
  "CREATE TABLE \"Node Table\"(id INTEGER PRIMARY KEY, parent_id INTEGER,
  FOREIGN KEY(parent_id) REFERENCES \"Node Table\"(id));
SELECT dolt_add('Node Table');
SELECT dolt_commit('-m','self');" \
  "[0-9a-f]{40}$" "$DB20"

DB21="$DLTEST_TMPDIR/test_dolt_commit_fk_drop.db"; rm -f "$DB21"

run_test_match "missing_fk_drop_setup" \
  "CREATE TABLE parents(id INTEGER PRIMARY KEY);
CREATE TABLE children(id INTEGER PRIMARY KEY, parent_id INTEGER,
  FOREIGN KEY(parent_id) REFERENCES parents(id));
SELECT dolt_commit('-Am','base');" \
  "^[0-9a-f]{40}$" "$DB21"

run_test_error_match "missing_fk_dropped_parent_rejected" \
  "PRAGMA foreign_keys=OFF;
DROP TABLE parents;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','drop parent');" \
  "foreign key.*children.*parents" "$DB21"

run_test "missing_fk_dropped_parent_does_not_commit" \
  "SELECT count(*) FROM dolt_log WHERE message='drop parent';" \
  "0" "$DB21"

DB22="$DLTEST_TMPDIR/test_dolt_commit_fk_rename.db"; rm -f "$DB22"

run_test_match "missing_fk_rename_setup" \
  "CREATE TABLE parents(id INTEGER PRIMARY KEY);
CREATE TABLE children(id INTEGER PRIMARY KEY, parent_id INTEGER,
  FOREIGN KEY(parent_id) REFERENCES parents(id));
SELECT dolt_commit('-Am','base');" \
  "^[0-9a-f]{40}$" "$DB22"

run_test "missing_fk_rename_stage" \
  "ALTER TABLE parents RENAME TO parents_new;
SELECT dolt_add('parents_new');" \
  "0" "$DB22"

HEAD22=$(run_sql "SELECT dolt_hashof('HEAD');" "$DB22")
STATUS22=$(run_sql "SELECT table_name || '|' || staged || '|' || status
  FROM dolt_status ORDER BY table_name, staged;" "$DB22")

run_test_error_match "missing_fk_renamed_parent_rejected" \
  "SELECT dolt_commit('-m','rename parent only');" \
  "foreign key.*children.*parents" "$DB22"

run_test "missing_fk_rename_failure_keeps_state" \
  "SELECT dolt_hashof('HEAD');
SELECT table_name || '|' || staged || '|' || status
  FROM dolt_status ORDER BY table_name, staged;" \
  "$HEAD22
$STATUS22" "$DB22"

DB23="$DLTEST_TMPDIR/test_dolt_commit_fk_multiple.db"; rm -f "$DB23"

run_test "missing_fk_multiple_setup" \
  "CREATE TABLE present(id INTEGER PRIMARY KEY);
CREATE TABLE children(id INTEGER PRIMARY KEY,
  first_parent INTEGER REFERENCES present(id),
  second_parent INTEGER,
  CONSTRAINT second_fk FOREIGN KEY(second_parent) REFERENCES absent(id));
SELECT dolt_add('present');
SELECT dolt_add('children');" \
  "0
0" "$DB23"

run_test_error_match "missing_fk_multiple_checks_every_reference" \
  "SELECT dolt_commit('-m','two parents');" \
  "foreign key.*children.*absent" "$DB23"

DB24="$DLTEST_TMPDIR/test_dolt_commit_fk_token_context.db"; rm -f "$DB24"

run_test_match "missing_fk_ignores_comments_and_literals" \
  "CREATE TABLE tokens(id INTEGER PRIMARY KEY,
  note TEXT DEFAULT 'REFERENCES absent',
  value INTEGER /* REFERENCES absent */);
SELECT dolt_add('tokens');
SELECT dolt_commit('-m','tokens');" \
  "[0-9a-f]{40}$" "$DB24"

DB25="$DLTEST_TMPDIR/test_dolt_commit_amend_nomsg.db"; rm -f "$DB25"

run_test_match "amend_setup" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','c1');" \
  "^[0-9a-f]{40}$" "$DB25"

run_test_match "amend_without_message" \
  "INSERT INTO t VALUES(2,'b');
SELECT dolt_add('t');
SELECT dolt_commit('--amend');" \
  "^[0-9a-f]{40}$" "$DB25"

run_test "amend_without_message_keeps_head" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "c1" "$DB25"

run_test "amend_without_message_has_row" \
  "SELECT count(*) FROM dolt_at_t('HEAD');" \
  "2" "$DB25"

run_test "amend_without_message_log_count" \
  "SELECT count(*) FROM dolt_log;" \
  "2" "$DB25"

run_test_match "amend_author_without_message" \
  "INSERT INTO t VALUES(3,'c');
SELECT dolt_add('t');
SELECT dolt_commit('--amend', '--author', 'Pat <pat@example.com>');" \
  "^[0-9a-f]{40}$" "$DB25"

run_test "amend_author_without_message_keeps_head" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "c1" "$DB25"

run_test "amend_author_without_message_sets_author" \
  "SELECT committer FROM dolt_log LIMIT 1;" \
  "Pat" "$DB25"

run_test "amend_author_without_message_sets_email" \
  "SELECT email FROM dolt_log LIMIT 1;" \
  "pat@example.com" "$DB25"

run_test_match "amend_date_without_message" \
  "INSERT INTO t VALUES(4,'d');
SELECT dolt_add('t');
SELECT dolt_commit('--amend', '--date', '2020-06-15T12:00:00Z');" \
  "^[0-9a-f]{40}$" "$DB25"

run_test "amend_date_without_message_keeps_head" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "c1" "$DB25"

run_test "amend_date_without_message_sets_date" \
  "SELECT substr(date,1,10) FROM dolt_log LIMIT 1;" \
  "2020-06-15" "$DB25"

rm -f "$DB25"

DB26="$DLTEST_TMPDIR/test_dolt_commit_amend_merge.db"; rm -f "$DB26"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('side');
INSERT INTO t VALUES(2,'main');
SELECT dolt_commit('-am','main');
SELECT dolt_checkout('side');
INSERT INTO t VALUES(3,'side');
SELECT dolt_commit('-am','side');
SELECT dolt_checkout('main');
SELECT dolt_merge('--no-commit','--no-ff','side');" | $DOLTLITE "$DB26" > /dev/null 2>&1

run_test_error_match "amend_during_merge_refused" \
  "SELECT dolt_commit('--amend','-m','oops');" \
  "you are in the middle of a merge -- cannot amend" "$DB26"

run_test "amend_during_merge_keeps_tip" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "main" "$DB26"

run_test "amend_during_merge_still_merging" \
  "SELECT is_merging FROM dolt_merge_status;" \
  "1" "$DB26"

run_test_match "amend_during_merge_then_finish" \
  "SELECT dolt_commit('-m','merged');" \
  "^[0-9a-f]{40}$" "$DB26"

run_test "amend_during_merge_then_finish_msg" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "merged" "$DB26"

DB27="$DLTEST_TMPDIR/test_dolt_commit_begin_error_staged.db"; rm -f "$DB27"
run_test "begin_failed_commit_A_fk_does_not_leak_staged" \
  "BEGIN;
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES nonexistent(id));
SELECT dolt_commit('-A', '-m', 'bad');
SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "Error near line 3: foreign key on table \`child\` requires the referenced table \`nonexistent\`
child|0|new table" "$DB27"

run_test "begin_failed_commit_A_fk_reopen_unstaged" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "child|0|new table" "$DB27"

DB28="$DLTEST_TMPDIR/test_dolt_commit_begin_ws_staged.db"; rm -f "$DB28"
run_test "begin_failed_commit_A_whitespace_msg_does_not_leak_staged" \
  "BEGIN;
CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A', '-m', '   ');
SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "Error near line 3: dolt_commit requires a non-empty message
t|0|new table" "$DB28"

run_test "begin_failed_commit_A_whitespace_msg_reopen_unstaged" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "t|0|new table" "$DB28"

DB29="$DLTEST_TMPDIR/test_dolt_commit_begin_a_preserve_staged.db"; rm -f "$DB29"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY);
CREATE TABLE b(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-A', '-m', 'init');
INSERT INTO a VALUES(1);
SELECT dolt_add('a');" | $DOLTLITE "$DB29" > /dev/null 2>&1

run_test "begin_failed_commit_a_restores_prior_staged" \
  "BEGIN;
INSERT INTO b VALUES(2);
SELECT dolt_commit('-a', '-m', '   ');
SELECT table_name || '|' || staged || '|' || status
  FROM dolt_status ORDER BY table_name, staged;" \
  "Error near line 3: dolt_commit requires a non-empty message
a|1|modified
b|0|modified" "$DB29"

run_test "begin_failed_commit_a_reopen_preserves_prior_staged" \
  "SELECT table_name || '|' || staged || '|' || status
  FROM dolt_status ORDER BY table_name, staged;" \
  "a|1|modified
b|0|modified" "$DB29"

DB30="$DLTEST_TMPDIR/test_dolt_commit_savepoint_error_staged.db"; rm -f "$DB30"
run_test "savepoint_failed_commit_A_fk_does_not_leak_staged" \
  "SAVEPOINT sp;
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES nonexistent(id));
SELECT dolt_commit('-A', '-m', 'bad');
SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "Error near line 3: foreign key on table \`child\` requires the referenced table \`nonexistent\`
child|0|new table" "$DB30"

run_test "savepoint_failed_commit_A_fk_reopen_unstaged" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "child|0|new table" "$DB30"

DB31="$DLTEST_TMPDIR/test_dolt_commit_all_begin_error_staged.db"; rm -f "$DB31"
run_test "begin_failed_commit_all_A_does_not_leak_staged" \
  "BEGIN;
CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit_all('-A', '-m', '   ');
SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "Error near line 3: dolt_commit requires a non-empty message
t|0|new table" "$DB31"

run_test "begin_failed_commit_all_A_reopen_unstaged" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "t|0|new table" "$DB31"

DB32="$DLTEST_TMPDIR/test_dolt_commit_all_sibling_opts.db"; rm -f "$DB32"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A', '-m', 'init');
SELECT dolt_branch('feat');" | $DOLTLITE "$DB32" > /dev/null 2>&1

run_test_match "commit_all_sibling_explicit_date" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(2);
SELECT dolt_commit_all('-A', '-m', 'sib-date', '--date', '2024-06-15');" \
  '^\{.*"feat":"[0-9a-f]{40}".*\}$' "$DB32"

run_test "commit_all_sibling_explicit_date_logged" \
  "SELECT date || '|' || message FROM dolt_log('feat') LIMIT 1;" \
  "2024-06-15 00:00:00|sib-date" "$DB32"

run_test_match "commit_all_both_explicit_date" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO t VALUES(10);
INSERT INTO feat.t VALUES(11);
SELECT dolt_commit_all('-A', '-m', 'both-date', '--date', '2024-07-20T08:09:10Z');" \
  '^\{.*"feat":"[0-9a-f]{40}".*"main":"[0-9a-f]{40}".*\}$' "$DB32"

run_test "commit_all_both_explicit_date_logged" \
  "SELECT date || '|' || message FROM dolt_log('main') LIMIT 1;
SELECT date || '|' || message FROM dolt_log('feat') LIMIT 1;" \
  "2024-07-20 08:09:10|both-date
2024-07-20 08:09:10|both-date" "$DB32"

run_test_error_match "commit_all_sibling_invalid_date" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(3);
SELECT dolt_commit_all('-A', '-m', 'bad-date', '--date', 'not-a-date');" \
  "could not parse --date" "$DB32"

run_test_error_match "commit_all_sibling_missing_message" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(3);
SELECT dolt_commit_all('-A');" \
  "dolt_commit requires a message" "$DB32"

run_test_error_match "commit_all_sibling_empty_message" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(3);
SELECT dolt_commit_all('-A', '-m', '');" \
  "dolt_commit requires a message" "$DB32"

run_test_error_match "commit_all_sibling_whitespace_message" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(3);
SELECT dolt_commit_all('-A', '-m', '   ');" \
  "dolt_commit requires a non-empty message" "$DB32"

run_test_error_match "commit_all_sibling_empty_author_email" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(3);
SELECT dolt_commit_all('-A', '-m', 'bad-email', '--author', 'Alice <>');" \
  "Aborting commit due to empty author email" "$DB32"

run_test_error_match "commit_all_sibling_malformed_author" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(3);
SELECT dolt_commit_all('-A', '-m', 'bad-author', '--author', 'badauthor');" \
  "Author not formatted correctly" "$DB32"

run_test_match "commit_all_sibling_amend_without_message" \
  "ATTACH '$DB32/feat' AS feat;
BEGIN;
INSERT INTO feat.t VALUES(12);
SELECT dolt_commit_all('-A', '--amend', '--date', '2025-01-02T03:04:05Z', '--author', 'Alice <alice@example.com>');" \
  '^\{.*"feat":"[0-9a-f]{40}".*\}$' "$DB32"

run_test "commit_all_sibling_amend_without_message_logged" \
  "SELECT committer || '|' || email || '|' || date || '|' || message FROM dolt_log('feat') LIMIT 1;" \
  "Alice|alice@example.com|2025-01-02 03:04:05|both-date" "$DB32"

run_test_error_match "commit_empty_long_message_does_not_steal_flag" \
  "SELECT dolt_commit('--message=','--allow-empty');" \
  "dolt_commit requires a message" "$DB3"

run_test_error_match "commit_empty_long_message_staged_does_not_steal_flag" \
  "INSERT INTO t VALUES(2); SELECT dolt_commit('-A','--message=','--allow-empty');" \
  "dolt_commit requires a message" "$DB3"

run_test "commit_empty_long_message_did_not_commit_flag" \
  "SELECT count(*) FROM dolt_log WHERE message='--allow-empty';" \
  "0" "$DB3"

run_test_error_match "commit_empty_long_author_does_not_steal_flag" \
  "SELECT dolt_commit('-A','--author=','-m','msg');" \
  "Option 'author' requires a value" "$DB3"

run_test_match "commit_long_message_equals_value" \
  "SELECT dolt_commit('-A','--message=equals msg');" \
  "^[0-9a-f]{40}$" "$DB3"

run_test "commit_long_message_equals_value_logged" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "equals msg" "$DB3"

run_test_match "commit_short_group_attached_value" \
  "INSERT INTO t VALUES(3); SELECT dolt_commit('-amattached msg');" \
  "^[0-9a-f]{40}$" "$DB3"

run_test "commit_short_group_attached_value_logged" \
  "SELECT message FROM dolt_log LIMIT 1;" \
  "attached msg" "$DB3"

DB33="$DLTEST_TMPDIR/test_dolt_commit_vtab_references_col.db"; rm -f "$DB33"
run_test_match "commit_vtab_references_col_trailing" \
  "CREATE VIRTUAL TABLE papers USING fts5(title, references); SELECT dolt_commit('-A', '-m', 'add papers');" \
  "^[0-9a-f]{40}$" "$DB33"

run_test_match "commit_vtab_references_col_leading" \
  "CREATE VIRTUAL TABLE papers2 USING fts5(references, title); SELECT dolt_commit('-A', '-m', 'add papers2');" \
  "^[0-9a-f]{40}$" "$DB33"

run_test_match "commit_normal_table_quoted_references_col" \
  "CREATE TABLE notes(id INTEGER PRIMARY KEY, \"references\" TEXT); SELECT dolt_commit('-A', '-m', 'add notes');" \
  "^[0-9a-f]{40}$" "$DB33"

run_test_error_match "commit_normal_table_missing_fk_still_rejected" \
  "CREATE TABLE bad_child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES missing_parent(id)); SELECT dolt_commit('-A', '-m', 'bad fk');" \
  "foreign key on table \`bad_child\` requires the referenced table \`missing_parent\`" "$DB33"

DB34="$DLTEST_TMPDIR/test_dolt_commit_replay_clear_cp.db"; rm -f "$DB34"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1, 'base');
SELECT dolt_commit('-A', '-m', 'init');
SELECT dolt_checkout('-b', 'feat');
UPDATE t SET v='feat' WHERE id=1;
SELECT dolt_commit('-A', '-m', 'feat conflict');
INSERT INTO t VALUES(2, 'two');
SELECT dolt_commit('-A', '-m', 'feat clean');
SELECT dolt_checkout('main');
UPDATE t SET v='main' WHERE id=1;
SELECT dolt_commit('-A', '-m', 'main change');
BEGIN;
SELECT dolt_cherry_pick('feat~1');
DELETE FROM dolt_conflicts_t;
UPDATE t SET v='resolved' WHERE id=1;
SELECT dolt_add('t');
COMMIT;
SELECT dolt_commit('-m', 'resolved cherry-pick');" | $DOLTLITE "$DB34" > /dev/null 2>&1

run_test_match "commit_clears_cherry_pick_replay_state_amend_reopen" \
  "SELECT dolt_commit('--amend', '-m', 'reword cherry-pick');" \
  "^[0-9a-f]{40}$" "$DB34"

run_test_match "commit_clears_cherry_pick_replay_state_next_pick_reopen" \
  "SELECT dolt_cherry_pick('feat');" \
  "^[0-9a-f]{40}$" "$DB34"

run_test "commit_clears_cherry_pick_replay_state_rows" \
  "SELECT id || ':' || v FROM t ORDER BY id;" \
  "1:resolved
2:two" "$DB34"

DB35="$DLTEST_TMPDIR/test_dolt_commit_replay_clear_rev.db"; rm -f "$DB35"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1, 'base');
SELECT dolt_commit('-A', '-m', 'init');
SELECT dolt_checkout('-b', 'other');
INSERT INTO t VALUES(2, 'other');
SELECT dolt_commit('-A', '-m', 'other clean');
SELECT dolt_checkout('main');
UPDATE t SET v='v1' WHERE id=1;
SELECT dolt_commit('-A', '-m', 'c1');
UPDATE t SET v='v2' WHERE id=1;
SELECT dolt_commit('-A', '-m', 'c2');
BEGIN;
SELECT dolt_revert('HEAD~1');
DELETE FROM dolt_conflicts_t;
UPDATE t SET v='reverted' WHERE id=1;
SELECT dolt_add('t');
COMMIT;
SELECT dolt_commit('-m', 'resolved revert');" | $DOLTLITE "$DB35" > /dev/null 2>&1

run_test_match "commit_clears_revert_replay_state_amend_reopen" \
  "SELECT dolt_commit('--amend', '-m', 'reword revert');" \
  "^[0-9a-f]{40}$" "$DB35"

run_test_match "commit_clears_revert_replay_state_next_pick_reopen" \
  "SELECT dolt_cherry_pick('other');" \
  "^[0-9a-f]{40}$" "$DB35"

run_test "commit_clears_revert_replay_state_rows" \
  "SELECT id || ':' || v FROM t ORDER BY id;" \
  "1:reverted
2:other" "$DB35"

DB_MIG="$DLTEST_TMPDIR/test_dolt_migrate_commit.db"
run_test "migrate_commit_takes_a_parent_list" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY); SELECT length(dolt_commit('-Am','c1')); INSERT INTO t VALUES(1); SELECT length(dolt_migrate_commit(dolt_hashof('HEAD'),'n','e@x',100,'one')); SELECT length(dolt_migrate_commit(dolt_hashof('HEAD')||','||dolt_hashof('HEAD'),'n','e@x',100,'two')); SELECT length(dolt_migrate_commit('','n','e@x',100,'root'));" \
  "40
40
40
40" "$DB_MIG"

run_test_error_match "migrate_commit_rejects_short_parent" \
  "SELECT dolt_migrate_commit('abc','n','e',1,'m');" \
  "invalid parent list" "$DB_MIG"

run_test_error_match "migrate_commit_rejects_non_hex_parent" \
  "SELECT dolt_migrate_commit(replace(printf('%40s',''),' ','z'),'n','e',1,'m');" \
  "invalid parent list" "$DB_MIG"

run_test_error_match "migrate_commit_rejects_bad_separator" \
  "SELECT dolt_migrate_commit(dolt_hashof('HEAD')||'x','n','e',1,'m');" \
  "invalid parent list" "$DB_MIG"

dltest_finish
