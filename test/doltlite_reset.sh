#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Reset Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_reset.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "INSERT INTO t VALUES(2,'b'); SELECT dolt_add('-A');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "staged_before_soft_reset" \
  "SELECT count(*) FROM dolt_status WHERE staged=1;" \
  "1" "$DB"

echo "SELECT dolt_reset('--soft');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "still_staged_after_soft_noop" \
  "SELECT count(*) FROM dolt_status WHERE staged=1;" \
  "1" "$DB"

run_test "no_unstaged_after_soft_noop" \
  "SELECT count(*) FROM dolt_status WHERE staged=0;" \
  "0" "$DB"

run_test "data_preserved_soft_noop" \
  "SELECT count(*) FROM t;" \
  "2" "$DB"

echo "SELECT dolt_reset();" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "unstaged_after_no_args_reset" \
  "SELECT count(*) FROM dolt_status WHERE staged=0;" \
  "1" "$DB"

run_test "no_staged_after_no_args_reset" \
  "SELECT count(*) FROM dolt_status WHERE staged=1;" \
  "0" "$DB"

echo "SELECT dolt_reset('--hard');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "clean_after_hard_reset" \
  "SELECT count(*) FROM dolt_status;" \
  "0" "$DB"

run_test "data_reverted_hard_reset" \
  "SELECT count(*) FROM t;" \
  "1" "$DB"

run_test "correct_data_after_hard" \
  "SELECT v FROM t;" \
  "a" "$DB"

DB2="$DLTEST_TMPDIR/test_reset2.db"; rm -f "$DB2"
echo "CREATE TABLE a(x); CREATE TABLE b(y); INSERT INTO a VALUES(1); INSERT INTO b VALUES(2); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "INSERT INTO a VALUES(10); INSERT INTO b VALUES(20); CREATE TABLE c(z);" | $DOLTLITE "$DB2" > /dev/null 2>&1

run_test "changes_before_hard" \
  "SELECT count(*) FROM dolt_status;" \
  "3" "$DB2"

echo "SELECT dolt_reset('--hard');" | $DOLTLITE "$DB2" > /dev/null 2>&1

run_test "untracked_preserved_after_multi_hard" \
  "SELECT count(*) FROM dolt_status;" \
  "1" "$DB2"

run_test "untracked_table_still_present_after_hard" \
  "SELECT table_name FROM dolt_status;" \
  "c" "$DB2"

run_test "a_reverted" \
  "SELECT * FROM a;" \
  "1" "$DB2"

run_test "b_reverted" \
  "SELECT * FROM b;" \
  "2" "$DB2"

DB3="$DLTEST_TMPDIR/test_reset3.db"; rm -f "$DB3"
echo "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2); SELECT dolt_add('t');" | $DOLTLITE "$DB3" > /dev/null 2>&1

run_test "staged_before_reset" \
  "SELECT staged FROM dolt_status;" \
  "1" "$DB3"

echo "SELECT dolt_reset();" | $DOLTLITE "$DB3" > /dev/null 2>&1

run_test "default_is_soft" \
  "SELECT staged FROM dolt_status;" \
  "0" "$DB3"

DB3B="$DLTEST_TMPDIR/test_reset3b.db"; rm -f "$DB3B"
echo "CREATE TABLE a(x); CREATE TABLE b(y); INSERT INTO a VALUES(1); INSERT INTO b VALUES(1); SELECT dolt_commit('-A','-m','init'); INSERT INTO a VALUES(2); INSERT INTO b VALUES(2); SELECT dolt_add('-A'); SELECT dolt_reset('a','nope');" | $DOLTLITE "$DB3B" > /dev/null 2>&1
run_test "multipath_reset_with_missing_unstages_all" \
  "SELECT count(*) FROM dolt_status WHERE staged=1;" \
  "0" "$DB3B"
run_test "multipath_reset_with_missing_leaves_both_unstaged" \
  "SELECT count(*) FROM dolt_status WHERE staged=0;" \
  "2" "$DB3B"

DB3C="$DLTEST_TMPDIR/test_reset3c.db"; rm -f "$DB3C"
echo "CREATE TABLE a(x); INSERT INTO a VALUES(1); SELECT dolt_commit('-A','-m','init'); INSERT INTO a VALUES(2); SELECT dolt_add('-A'); SELECT dolt_reset('nope','nope2');" | $DOLTLITE "$DB3C" > /dev/null 2>&1
run_test "multipath_reset_all_missing_unstages_all" \
  "SELECT count(*) FROM dolt_status WHERE staged=1;" \
  "0" "$DB3C"

DB3D="$DLTEST_TMPDIR/test_reset3d.db"; rm -f "$DB3D"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY); CREATE TABLE u(id INTEGER PRIMARY KEY); SELECT dolt_commit('-Am','c1'); INSERT INTO t VALUES(1); SELECT dolt_commit('-am','c2'); INSERT INTO t VALUES(2); INSERT INTO u VALUES(2); SELECT dolt_add('.'); SELECT dolt_reset('HEAD~1','t');" | $DOLTLITE "$DB3D" > /dev/null 2>&1
run_test "ref_and_table_reset_unstages_all" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status ORDER BY 1; SELECT count(*) FROM dolt_log; SELECT count(*) FROM t;" \
  "t|0|modified
u|0|modified
3
2" "$DB3D"
rm -f "$DB3D"

DB3DOT="$DLTEST_TMPDIR/test_reset3dot.db"; rm -f "$DB3DOT"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY); CREATE TABLE u(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); INSERT INTO u VALUES(2); SELECT dolt_commit('-Am','init'); INSERT INTO t VALUES(3); INSERT INTO u VALUES(4); SELECT dolt_add('.'); SELECT dolt_reset('.');" | $DOLTLITE "$DB3DOT" > /dev/null 2>&1
run_test "dot_reset_clears_every_stage" \
  "SELECT count(*) FROM dolt_status WHERE staged=1;" \
  "0" "$DB3DOT"
run_test "dot_reset_leaves_both_unstaged" \
  "SELECT count(*) FROM dolt_status WHERE staged=0;" \
  "2" "$DB3DOT"
run_test "dot_reset_keeps_working_rows" \
  "SELECT (SELECT count(*) FROM t) || '|' || (SELECT count(*) FROM u);" \
  "2|2" "$DB3DOT"
run_test "dot_reset_reports_unstaged" \
  "SELECT staged||'|'||status FROM dolt_status WHERE table_name='t';" \
  "0|modified" "$DB3DOT"

DB3D="$DLTEST_TMPDIR/test_reset3d.db"; rm -f "$DB3D"
echo "CREATE TABLE Camel(id INTEGER PRIMARY KEY, v INT); CREATE INDEX Camel_v ON Camel(v); INSERT INTO Camel VALUES(1,10); SELECT dolt_commit('-Am','base'); UPDATE Camel SET v=20; SELECT dolt_add('Camel'); SELECT dolt_reset('cAmEl');" | $DOLTLITE "$DB3D" > /dev/null 2>&1
run_test "path_reset_is_case_insensitive" \
  "SELECT staged, status FROM dolt_status WHERE table_name='Camel';" \
  "0|modified" "$DB3D"
run_test "case_insensitive_reset_keeps_working_change" \
  "SELECT v FROM Camel WHERE id=1;" \
  "20" "$DB3D"
run_test_error_match "case_insensitive_reset_clears_staged_indexes" \
  "SELECT dolt_commit('-m','unexpected');" \
  "nothing to commit" "$DB3D"

DB4="$DLTEST_TMPDIR/test_reset4.db"; rm -f "$DB4"
echo "CREATE TABLE t(x); INSERT INTO t VALUES(1); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2);" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "SELECT dolt_reset('--hard');" | $DOLTLITE "$DB4" > /dev/null 2>&1

run_test "hard_reset_persists" \
  "SELECT * FROM t;" \
  "1" "$DB4"

DB5="$DLTEST_TMPDIR/test_reset5.db"; rm -f "$DB5"
echo "CREATE TABLE t(x INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'v1'); SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB5" > /dev/null 2>&1
C1=$(echo "SELECT commit_hash FROM dolt_log LIMIT 1;" | $DOLTLITE "$DB5" 2>/dev/null)
echo "UPDATE t SET v='v2' WHERE x=1; SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2,'new'); SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DB5" > /dev/null 2>&1

run_test "pre_reset_count" "SELECT count(*) FROM t;" "2" "$DB5"
run_test "pre_reset_commits" "SELECT count(*) FROM dolt_log;" "4" "$DB5"

echo "SELECT dolt_reset('--hard','$C1');" | $DOLTLITE "$DB5" > /dev/null 2>&1

run_test "reset_to_hash_data" "SELECT v FROM t;" "v1" "$DB5"
run_test "reset_to_hash_count" "SELECT count(*) FROM t;" "1" "$DB5"
run_test "reset_to_hash_log" "SELECT count(*) FROM dolt_log;" "2" "$DB5"
run_test "reset_to_hash_head" "SELECT commit_hash FROM dolt_log LIMIT 1;" "$C1" "$DB5"
run_test "reset_to_hash_clean" "SELECT count(*) FROM dolt_status;" "0" "$DB5"

run_test "reset_to_hash_reopen_clean" "SELECT count(*) FROM dolt_status;" "0" "$DB5"
run_test "reset_to_hash_reopen_rows" "SELECT v FROM t;" "v1" "$DB5"

DB5B="$DLTEST_TMPDIR/test_reset5b.db"; rm -f "$DB5B"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT); INSERT INTO a VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); ALTER TABLE a ADD COLUMN extra INTEGER; UPDATE a SET extra=99 WHERE id=1; SELECT dolt_commit('-A','-m','c2'); SELECT dolt_reset('--hard','HEAD^1');" | $DOLTLITE "$DB5B" > /dev/null 2>&1
run_test "reset_head_parent_schema" \
  "SELECT group_concat(name || ':' || lower(type), '|') FROM pragma_table_info('a');" \
  "id:integer|s:text" "$DB5B"
run_test "reset_head_parent_rows" \
  "SELECT s FROM a;" \
  "base" "$DB5B"

DB5C="$DLTEST_TMPDIR/test_reset5c.db"; rm -f "$DB5C"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT); INSERT INTO a VALUES(1,'base'); SELECT dolt_commit('-A','-m','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO a VALUES(2,'feat'); SELECT dolt_commit('-A','-m','feat'); SELECT dolt_checkout('main'); INSERT INTO a VALUES(3,'main'); SELECT dolt_commit('-A','-m','main'); SELECT dolt_merge('feat');" | $DOLTLITE "$DB5C" > /dev/null 2>&1
run_test "reset_head_second_parent" \
  "SELECT dolt_reset('--hard','HEAD^2'); SELECT group_concat(s, '|') FROM (SELECT s FROM a ORDER BY id);" \
  "0
base|feat" "$DB5C"

echo "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT); INSERT INTO a VALUES(1,'base'); SELECT dolt_commit('-A','-m','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO a VALUES(2,'feat'); SELECT dolt_commit('-A','-m','feat'); SELECT dolt_checkout('main'); INSERT INTO a VALUES(3,'main'); SELECT dolt_commit('-A','-m','main'); SELECT dolt_merge('feat');" | $DOLTLITE "$DB5C.hash" > /dev/null 2>&1
H2=$(echo "SELECT dolt_hashof('HEAD^2');" | $DOLTLITE "$DB5C.hash" 2>/dev/null)
run_test "reset_raw_second_parent_hash" \
  "SELECT dolt_reset('--hard','$H2'); SELECT group_concat(s, '|') FROM (SELECT s FROM a ORDER BY id);" \
  "0
base|feat" "$DB5C.hash"

DB6="$DLTEST_TMPDIR/test_reset6.db"; rm -f "$DB6"
echo "CREATE TABLE t(x INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB6" > /dev/null 2>&1
C_INIT=$(echo "SELECT commit_hash FROM dolt_log LIMIT 1;" | $DOLTLITE "$DB6" 2>/dev/null)
echo "SELECT dolt_branch('other'); SELECT dolt_checkout('other'); UPDATE t SET v='OTHER'; SELECT dolt_commit('-A','-m','other');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET v='MAIN'; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB6" > /dev/null 2>&1
run_test "save_conflicting_head_for_reset" "SELECT dolt_branch('before-reset');" "0" "$DB6"
run_test_error_output_match "merge_has_conflicts" \
  "BEGIN; SELECT dolt_merge('other');
SELECT 'MC|' || count(*) FROM dolt_conflicts; ROLLBACK;" \
  "^MC\\|1$" "$DB6" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_output_match "reset_clears_conflicts" \
  "BEGIN; SELECT dolt_merge('other');
SELECT dolt_reset('--hard','$C_INIT'); SELECT 'RC|' || count(*) FROM dolt_conflicts; SELECT 'RV|' || v FROM t; ROLLBACK;" \
  "^RC\\|0$" "$DB6" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test "restore_conflicting_head_for_reset" "SELECT dolt_reset('--hard','before-reset');" "0" "$DB6"
run_test_error_output_match "reset_restores_init" \
  "BEGIN; SELECT dolt_merge('other');
SELECT dolt_reset('--hard','$C_INIT'); SELECT 'RV|' || v FROM t;" \
  "^RV\\|a$" "$DB6" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_match "reset_bad_ref" \
  "SELECT dolt_reset('--hard','not_a_real_ref');" \
  "not found" "$DB6"

DB7="$DLTEST_TMPDIR/test_reset7.db"; rm -f "$DB7"
echo "CREATE TABLE t(x INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET v='feat'; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET v='main'; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB7" > /dev/null 2>&1
run_test_error_output_match "merge_conflicts_present_before_hard_reset" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT 'HC|' || count(*) FROM dolt_conflicts_t; ROLLBACK;" \
  "^HC\\|1$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_output_match "hard_reset_clears_conflicts_without_ref" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset('--hard'); SELECT 'HR|' || count(*) FROM dolt_conflicts_t; SELECT 'HV|' || v FROM t; ROLLBACK;" \
  "^HR\\|0$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_output_match "hard_reset_restores_head_row_after_conflict" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset('--hard'); SELECT 'HV|' || v FROM t; ROLLBACK;" \
  "^HV\\|main$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

DB8="$DLTEST_TMPDIR/test_reset8.db"; rm -f "$DB8"
echo "CREATE TABLE t(x INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET v='feat'; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET v='main'; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB8" > /dev/null 2>&1
run_test_error_output_match "merge_conflicts_present_before_reset_guard" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT 'GC|' || count(*) FROM dolt_conflicts_t; ROLLBACK;" \
  "^GC\\|1$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_match "no_arg_reset_rejected_during_merge_conflict" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset();
SELECT 'GC2|' || count(*) FROM dolt_conflicts_t; ROLLBACK;" \
  "cannot merge: conflicts detected" "$DB8"

run_test_error_match "soft_reset_rejected_during_merge_conflict" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset('--soft');
SELECT 'GS|' || count(*) FROM dolt_conflicts_t; ROLLBACK;" \
  "cannot merge: conflicts detected" "$DB8"

run_test_error_output_match "reset_guard_preserves_conflicts" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset('--soft');
SELECT 'GP|' || count(*) FROM dolt_conflicts_t; ROLLBACK;" \
  "^GP\\|1$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations|cannot merge: conflicts detected'

run_test_error_output_match "reset_guard_preserves_working_row" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset('--soft');
SELECT 'GV|' || v FROM t; ROLLBACK;" \
  "^GV\\|main$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations|cannot merge: conflicts detected'

run_test_error_match "table_reset_guard_keeps_transaction_open" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset('t'); ROLLBACK;" \
  "conflicts detected; the transaction is still open" "$DB8"

run_test_error_output_match "table_reset_guard_preserves_conflicts" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_reset('t');
SELECT 'GT|' || count(*) FROM dolt_conflicts_t; ROLLBACK;" \
  "^GT\\|1$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|cannot merge: conflicts detected'

DB9="$DLTEST_TMPDIR/test_reset9.db"; rm -f "$DB9"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT); INSERT INTO a VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); DROP TABLE a; SELECT dolt_reset('a');" | $DOLTLITE "$DB9" > /dev/null 2>&1
run_test "path_reset_dropped_table_stays_dropped" \
  "SELECT count(*) FROM dolt_status WHERE table_name='a' AND staged=0 AND status='deleted';" \
  "1" "$DB9"
run_test "path_reset_dropped_table_not_restored_on_reopen" \
  "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='a';" \
  "0" "$DB9"

DB10="$DLTEST_TMPDIR/test_reset10.db"; rm -f "$DB10"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, s TEXT); INSERT INTO a VALUES(1,'base'); SELECT dolt_commit('-A','-m','c1'); DROP TABLE a; CREATE TABLE a(k INTEGER PRIMARY KEY, n INTEGER); INSERT INTO a VALUES(7,70); SELECT dolt_reset('a');" | $DOLTLITE "$DB10" > /dev/null 2>&1
run_test "path_reset_recreated_table_keeps_live_schema" \
  "SELECT group_concat(name || ':' || type, '|') FROM pragma_table_info('a');" \
  "k:INTEGER|n:INTEGER" "$DB10"
run_test "path_reset_recreated_table_keeps_live_row" \
  "SELECT k || '|' || n FROM a;" \
  "7|70" "$DB10"

# Hard reset with untracked tables: restore tracked (incl. dropped), keep untracked indexes across numbering domains.
DB11="$DLTEST_TMPDIR/test_reset11.db"; rm -f "$DB11"
$DOLTLITE "$DB11" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t1(a INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE t2(a INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE t3(a INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX i_t2 ON t2(v);
INSERT INTO t1 VALUES(1,'one'); INSERT INTO t2 VALUES(2,'two'); INSERT INTO t3 VALUES(3,'three');
SELECT dolt_commit('-A','-m','seed');
DROP TABLE t1;
UPDATE t2 SET v='MODIFIED';
CREATE TABLE u1(x INTEGER PRIMARY KEY, w TEXT);
CREATE INDEX i_u1 ON u1(w);
INSERT INTO u1 VALUES(9,'kept');
SELECT dolt_reset('--hard');
SQL
run_test "hard_reset_untracked_restores_dropped_table" \
  "SELECT v FROM t1;" "one" "$DB11"
run_test "hard_reset_untracked_reverts_modification" \
  "SELECT v FROM t2;" "two" "$DB11"
run_test "hard_reset_untracked_table_survives" \
  "SELECT w FROM u1 INDEXED BY i_u1 WHERE w='kept';" "kept" "$DB11"
run_test "hard_reset_untracked_status" \
  "SELECT group_concat(table_name || ':' || status) FROM dolt_status;" \
  "u1:new table" "$DB11"
run_test "hard_reset_untracked_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB11"

DB12="$DLTEST_TMPDIR/test_reset12.db"; rm -f "$DB12"
$DOLTLITE "$DB12" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX idx ON t(v);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','base');
DELETE FROM t;
INSERT INTO t VALUES(2,'replacement');
ALTER TABLE t RENAME TO u;
SELECT dolt_reset('--hard');
SQL
run_test "hard_reset_drops_tracked_rename" \
  "SELECT group_concat(name || ':' || tbl_name, '|') FROM sqlite_schema WHERE name IN ('idx','t','u') ORDER BY name;" \
  "t:t|idx:t" "$DB12"
run_test "hard_reset_tracked_rename_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB12"

DB13="$DLTEST_TMPDIR/test_reset13.db"; rm -f "$DB13"
$DOLTLITE "$DB13" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','base');
CREATE TABLE s(id INTEGER PRIMARY KEY);
INSERT INTO s VALUES(2);
SELECT dolt_add('s');
CREATE TABLE u(id INTEGER PRIMARY KEY);
INSERT INTO u VALUES(3);
SELECT dolt_reset('--hard');
SQL
run_test "hard_reset_drops_staged_new_table" \
  "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='s';" \
  "0" "$DB13"
run_test "hard_reset_preserves_only_untracked_new_table" \
  "SELECT table_name || ':' || staged || ':' || status FROM dolt_status;" \
  "u:0:new table" "$DB13"
run_test "hard_reset_mixed_new_tables_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB13"

DB14="$DLTEST_TMPDIR/test_reset14.db"; rm -f "$DB14"
$DOLTLITE "$DB14" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','base');
INSERT INTO dolt_ignore VALUES('scratch_%',1);
INSERT INTO dolt_docs VALUES('README.md','hello');
INSERT INTO dolt_tests VALUES('t1','g','SELECT 1','expected_single_value','==','1');
CREATE TABLE newt(id INTEGER PRIMARY KEY);
CREATE TABLE custom(a INTEGER PRIMARY KEY);
INSERT INTO custom VALUES(7);
SELECT dolt_reset('--hard');
SQL
run_test "hard_reset_keeps_untracked_lazy_system_tables" \
  "SELECT group_concat(table_name,'|') FROM (SELECT table_name FROM dolt_status ORDER BY table_name);" \
  "custom|dolt_docs|dolt_ignore|dolt_tests|newt" "$DB14"
run_test "hard_reset_keeps_untracked_lazy_system_table_rows" \
  "SELECT (SELECT count(*) FROM dolt_ignore) || '|' || (SELECT count(*) FROM dolt_docs WHERE doc_name='README.md') || '|' || (SELECT count(*) FROM dolt_tests) || '|' || (SELECT count(*) FROM custom);" \
  "1|1|1|1" "$DB14"

DB15="$DLTEST_TMPDIR/test_reset15.db"; rm -f "$DB15"
$DOLTLITE "$DB15" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO dolt_ignore VALUES('keep_%',1);
INSERT INTO dolt_docs VALUES('README.md','committed');
SELECT dolt_commit('-A','-m','base');
INSERT INTO dolt_ignore VALUES('extra_%',0);
UPDATE dolt_docs SET doc_text='edited' WHERE doc_name='README.md';
SELECT dolt_reset('--hard');
SQL
run_test "hard_reset_reverts_tracked_lazy_system_tables" \
  "SELECT (SELECT count(*) FROM dolt_ignore) || '|' || (SELECT doc_text FROM dolt_docs WHERE doc_name='README.md') || '|' || (SELECT count(*) FROM dolt_status);" \
  "1|committed|0" "$DB15"

DB16="$DLTEST_TMPDIR/test_reset16.db"; rm -f "$DB16"
$DOLTLITE "$DB16" > /dev/null 2>&1 <<'SQL'
CREATE TABLE tracked(id INTEGER PRIMARY KEY);
INSERT INTO tracked VALUES(1);
SELECT dolt_commit('-Am','base');
CREATE TABLE untracked(id INTEGER PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO untracked VALUES(2,'label');
SELECT dolt_reset('--hard');
SQL
run_test "hard_reset_untracked_unique_autoindex_tracked_intact" \
  "SELECT * FROM tracked;" "1" "$DB16"
run_test "hard_reset_untracked_unique_autoindex_indexed_read" \
  "SELECT id FROM untracked WHERE label='label';" "2" "$DB16"
run_test "hard_reset_untracked_unique_autoindex_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB16"
run_test "hard_reset_untracked_unique_autoindex_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "untracked|0|new table" "$DB16"
run_test_error_match "hard_reset_untracked_unique_still_enforced" \
  "INSERT INTO untracked VALUES(3,'label');" "UNIQUE constraint failed" "$DB16"

DB17="$DLTEST_TMPDIR/test_reset17.db"; rm -f "$DB17"
$DOLTLITE "$DB17" > /dev/null 2>&1 <<'SQL'
CREATE TABLE tracked(id INTEGER PRIMARY KEY);
INSERT INTO tracked VALUES(1);
SELECT dolt_commit('-Am','base');
CREATE TABLE u(k TEXT PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO u VALUES('a','x');
CREATE TABLE w(k TEXT PRIMARY KEY, n INTEGER);
CREATE INDEX w_n ON w(n);
INSERT INTO w VALUES('b',7);
CREATE TABLE p(id INTEGER PRIMARY KEY, a INTEGER, b INTEGER);
CREATE UNIQUE INDEX p_ab ON p(a,b) WHERE b IS NOT NULL;
INSERT INTO p VALUES(2,1,1),(3,1,NULL);
SELECT dolt_reset('--hard');
SQL
run_test "hard_reset_untracked_text_pk_secondary_unique_read" \
  "SELECT k FROM u WHERE label='x';" "a" "$DB17"
run_test "hard_reset_untracked_explicit_index_read" \
  "SELECT k FROM w WHERE n=7;" "b" "$DB17"
run_test "hard_reset_untracked_partial_index_read" \
  "SELECT count(*) FROM p WHERE a=1 AND b IS NOT NULL;" "1" "$DB17"
run_test "hard_reset_multiple_untracked_indexed_integrity" \
  "PRAGMA integrity_check;" "ok" "$DB17"
run_test "hard_reset_multiple_untracked_indexed_status" \
  "SELECT group_concat(table_name || '|' || staged || '|' || status, ' ') FROM (SELECT * FROM dolt_status ORDER BY table_name);" \
  "p|0|new table u|0|new table w|0|new table" "$DB17"
run_test "hard_reset_multiple_untracked_indexed_tracked_intact" \
  "SELECT * FROM tracked;" "1" "$DB17"

DB18="$DLTEST_TMPDIR/test_reset18.db"; rm -f "$DB18"
reset18_seed() {
  rm -f "$DB18"
  $DOLTLITE "$DB18" > /dev/null 2>&1 <<'SQL'
CREATE TABLE child(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, body TEXT);
CREATE INDEX cg ON child(grp);
CREATE TABLE other(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO child VALUES(1,1,'a');
INSERT INTO other VALUES(1,'o');
SELECT dolt_commit('-Am','base');
SQL
}
reset18_status() { echo "SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM (SELECT * FROM dolt_status ORDER BY table_name, staged);"; }

reset18_seed
echo "ALTER TABLE child ADD COLUMN x INT; SELECT dolt_add('child'); SELECT dolt_reset('child');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_unstages_add_column" "$(reset18_status)" "child|0|modified" "$DB18"
run_test "table_reset_add_column_stays_in_working" \
  "SELECT count(*) FROM pragma_table_info('child') WHERE name='x';" "1" "$DB18"

reset18_seed
echo "ALTER TABLE child RENAME COLUMN body TO body2; SELECT dolt_add('child'); SELECT dolt_reset('child');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_unstages_rename_column" "$(reset18_status)" "child|0|modified" "$DB18"

reset18_seed
echo "CREATE INDEX cb ON child(body); SELECT dolt_add('child'); SELECT dolt_reset('child');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_unstages_second_index" "$(reset18_status)" "child|0|modified" "$DB18"
run_test "table_reset_second_index_absent_from_staged" \
  "SELECT count(*) FROM dolt_diff_child('HEAD','STAGED');" "0" "$DB18"

reset18_seed
echo "CREATE INDEX cb ON child(body) WHERE body IS NOT NULL; SELECT dolt_add('child'); SELECT dolt_reset('child');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_unstages_partial_index" "$(reset18_status)" "child|0|modified" "$DB18"

reset18_seed
echo "DROP INDEX cg; SELECT dolt_add('child'); SELECT dolt_reset('child');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_unstages_drop_index" "$(reset18_status)" "child|0|modified" "$DB18"

reset18_seed
echo "CREATE INDEX cb ON child(body); INSERT INTO other VALUES(2,'p'); SELECT dolt_add('child','other'); SELECT dolt_reset('child','other');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_two_tables_one_call" "$(reset18_status)" "child|0|modified other|0|modified" "$DB18"

reset18_seed
echo "CREATE INDEX cb ON child(body); INSERT INTO child VALUES(2,2,'b'); SELECT dolt_add('child'); SELECT dolt_reset('child'); SELECT dolt_commit('-am','all');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_then_commit_am_takes_working_schema" \
  "SELECT (SELECT count(*) FROM sqlite_master WHERE name='cb') || (SELECT count(*) FROM child) || length(dolt_hashof_index('cb','HEAD'));" \
  "1240" "$DB18"

reset18_seed
echo "CREATE TABLE fresh(id TEXT PRIMARY KEY, label TEXT UNIQUE); INSERT INTO fresh VALUES('a','l'); CREATE INDEX cb ON child(body); SELECT dolt_add('-A'); SELECT dolt_reset('child'); SELECT dolt_commit('-m','fresh only'); SELECT dolt_branch('probe18');" | $DOLTLITE "$DB18" > /dev/null 2>&1
run_test "table_reset_beside_staged_new_indexed_table_commit" \
  "SELECT id FROM fresh WHERE label='l'; SELECT count(*) FROM sqlite_master WHERE name='cb'; PRAGMA integrity_check;" \
  "a
0
ok" "$DB18/probe18"
run_test "table_reset_beside_staged_new_indexed_table_status" "$(reset18_status)" "child|0|modified" "$DB18"

# Resetting one staged table must not publish another table's rows under its
# name, including when the reset table has a secondary index.
DBWIRE="$DLTEST_TMPDIR/test_reset_wire.db"; rm -f "$DBWIRE"
echo "CREATE TABLE t(id INT PRIMARY KEY, v INT); CREATE TABLE u(id INT PRIMARY KEY, w TEXT); INSERT INTO t VALUES(1,1),(2,2); INSERT INTO u VALUES(10,'x'); SELECT dolt_add('.'); SELECT dolt_commit('-m','base'); CREATE TABLE a(id INT PRIMARY KEY); INSERT INTO a VALUES(100); INSERT INTO u VALUES(11,'y'); SELECT dolt_add('.'); SELECT dolt_reset('u'); SELECT dolt_commit('-m','c2'); SELECT dolt_branch('wire');" | $DOLTLITE "$DBWIRE" > /dev/null 2>&1
run_test "table_reset_beside_new_table_commits_head_rows" \
  "SELECT id||w FROM u; SELECT id FROM a; PRAGMA integrity_check;" \
  "10x
100
ok" "$DBWIRE/wire"
run_test "table_reset_beside_new_table_keeps_unstaged_row" \
  "SELECT id||w FROM u ORDER BY id; SELECT staged||'|'||status FROM dolt_status WHERE table_name='u';" \
  "10x
11y
0|modified" "$DBWIRE"

DBIDX="$DLTEST_TMPDIR/test_reset_idx.db"; rm -f "$DBIDX"
echo "CREATE TABLE t(id INT PRIMARY KEY, v INT); CREATE INDEX t_v ON t(v); CREATE TABLE u(id INT PRIMARY KEY, w TEXT); CREATE INDEX u_w ON u(w); INSERT INTO t VALUES(1,1); INSERT INTO u VALUES(10,'x'); SELECT dolt_add('.'); SELECT dolt_commit('-m','base'); CREATE TABLE a(id INT PRIMARY KEY); INSERT INTO a VALUES(100); INSERT INTO u VALUES(11,'y'); INSERT INTO t VALUES(2,2); SELECT dolt_add('.'); SELECT dolt_reset('u'); SELECT dolt_commit('-m','c2'); SELECT dolt_branch('wire');" | $DOLTLITE "$DBIDX" > /dev/null 2>&1
run_test "table_reset_indexed_beside_new_table_commits_head_index" \
  "SELECT id||w FROM u; SELECT count(*) FROM u INDEXED BY u_w; SELECT id||v FROM t ORDER BY id; SELECT count(*) FROM t INDEXED BY t_v; SELECT id FROM a; PRAGMA integrity_check;" \
  "10x
1
11
22
2
100
ok" "$DBIDX/wire"

DBDROP="$DLTEST_TMPDIR/test_reset_drop.db"; rm -f "$DBDROP"
echo "CREATE TABLE t(id INT PRIMARY KEY, v INT); CREATE INDEX t_v ON t(v); CREATE TABLE u(id INT PRIMARY KEY, w TEXT); INSERT INTO t VALUES(1,1),(2,2); INSERT INTO u VALUES(10,'x'); SELECT dolt_commit('-Am','base'); INSERT INTO u VALUES(11,'y'); DROP TABLE t; SELECT dolt_add('t'); SELECT dolt_reset('t');" | $DOLTLITE "$DBDROP" > /dev/null 2>&1
run_test "table_reset_staged_drop_unstages" \
  "SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM (SELECT * FROM dolt_status ORDER BY table_name, staged); SELECT id FROM dolt_at_t('HEAD') ORDER BY id; SELECT id||w FROM u ORDER BY id; PRAGMA integrity_check;" \
  "t|0|deleted u|0|modified
1
2
10x
11y
ok" "$DBDROP"
run_test_error_match "table_reset_staged_drop_commit_is_empty" \
  "SELECT dolt_commit('-m','x');" \
  "nothing to commit" "$DBDROP"
rm -f "$DBWIRE" "$DBIDX" "$DBDROP"

TXN_DB="$DLTEST_TMPDIR/test_reset_txn_seal.db"; rm -f "$TXN_DB"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT); INSERT INTO t VALUES(1,'x'),(2,'y'),(3,'z'); SELECT dolt_commit('-Am','c1');" | $DOLTLITE "$TXN_DB" >/dev/null 2>&1
run_test "soft_reset_in_txn_survives_rollback" \
  "BEGIN; INSERT INTO t VALUES(8,'q'); SELECT dolt_reset('--soft'); ROLLBACK; SELECT count(*) FROM t;" \
  "0
4" "$TXN_DB"
run_test "bare_reset_in_txn_survives_rollback" \
  "BEGIN; INSERT INTO t VALUES(9,'r'); SELECT dolt_reset(); ROLLBACK; SELECT count(*) FROM t;" \
  "0
5" "$TXN_DB"
run_test "hard_reset_in_txn_keeps_head" \
  "BEGIN; INSERT INTO t VALUES(10,'s'); SELECT dolt_reset('--hard'); ROLLBACK; SELECT count(*) FROM t;" \
  "0
3" "$TXN_DB"
rm -f "$TXN_DB"

# A branch created at HEAD has no working-set blob, so the staged hash is
# empty and means "the index is HEAD". Moving HEAD must keep that tree.
echo "--- soft reset with an empty staged hash ---"
EMPTY_DB="$DLTEST_TMPDIR/test_reset_empty_staged.db"; rm -f "$EMPTY_DB"
echo "CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO kv VALUES(1,'a'); SELECT dolt_commit('-Am','c1'); INSERT INTO kv VALUES(2,'b'); SELECT dolt_commit('-Am','c2'); SELECT dolt_branch('side','HEAD');" | $DOLTLITE "$EMPTY_DB" > /dev/null 2>&1
echo "SELECT dolt_reset('--soft','HEAD');" | $DOLTLITE "$EMPTY_DB/side" > /dev/null 2>&1
run_test "soft_reset_same_commit_stays_clean_when_staged_empty" \
  "SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM dolt_status; SELECT id||v FROM kv ORDER BY id;" \
  "clean
1a
2b" "$EMPTY_DB/side"
echo "SELECT dolt_reset('--soft','HEAD~1');" | $DOLTLITE "$EMPTY_DB/side" > /dev/null 2>&1
run_test "soft_reset_keeps_index_when_staged_hash_empty" \
  "SELECT id||v FROM dolt_at_kv('HEAD') ORDER BY id; SELECT id||v FROM dolt_at_kv('STAGED') ORDER BY id; SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM (SELECT * FROM dolt_status ORDER BY table_name, staged);" \
  "1a
1a
2b
kv|1|modified" "$EMPTY_DB/side"
echo "SELECT dolt_commit('-m','keep index');" | $DOLTLITE "$EMPTY_DB/side" > /dev/null 2>&1
run_test "commit_after_soft_reset_publishes_empty_staged_index" \
  "SELECT id||v FROM dolt_at_kv('HEAD') ORDER BY id; SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM dolt_status;" \
  "1a
2b
clean" "$EMPTY_DB/side"

DIRTY_DB="$DLTEST_TMPDIR/test_reset_empty_staged_dirty.db"; rm -f "$DIRTY_DB"
echo "CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO kv VALUES(1,'a'); SELECT dolt_commit('-Am','c1'); INSERT INTO kv VALUES(2,'b'); SELECT dolt_commit('-Am','c2'); SELECT dolt_branch('side','HEAD');" | $DOLTLITE "$DIRTY_DB" > /dev/null 2>&1
echo "INSERT INTO kv VALUES(3,'c');" | $DOLTLITE "$DIRTY_DB/side" > /dev/null 2>&1
echo "SELECT dolt_reset('--soft','HEAD~1');" | $DOLTLITE "$DIRTY_DB/side" > /dev/null 2>&1
run_test "soft_reset_empty_staged_keeps_unstaged_working" \
  "SELECT id||v FROM dolt_at_kv('HEAD') ORDER BY id; SELECT id||v FROM dolt_at_kv('STAGED') ORDER BY id; SELECT id||v FROM kv ORDER BY id; SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM (SELECT * FROM dolt_status ORDER BY staged);" \
  "1a
1a
2b
1a
2b
3c
kv|0|modified kv|1|modified" "$DIRTY_DB/side"

HARD_DB="$DLTEST_TMPDIR/test_reset_empty_staged_hard.db"; rm -f "$HARD_DB"
echo "CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO kv VALUES(1,'a'); SELECT dolt_commit('-Am','c1'); INSERT INTO kv VALUES(2,'b'); SELECT dolt_commit('-Am','c2'); SELECT dolt_branch('side','HEAD');" | $DOLTLITE "$HARD_DB" > /dev/null 2>&1
echo "SELECT dolt_reset('--hard','HEAD~1');" | $DOLTLITE "$HARD_DB/side" > /dev/null 2>&1
run_test "hard_reset_still_drops_index_when_staged_hash_empty" \
  "SELECT id||v FROM kv ORDER BY id; SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM dolt_status;" \
  "1a
clean" "$HARD_DB/side"
rm -f "$EMPTY_DB" "$DIRTY_DB" "$HARD_DB"

# A branch that has never been written stores an empty staged hash, which
# means the index is HEAD. Naming a committed table unstages nothing.
echo "--- named reset on a never-written branch ---"
NW_DB="$DLTEST_TMPDIR/test_reset_never_written.db"; rm -f "$NW_DB"
echo "CREATE TABLE u(x INTEGER PRIMARY KEY, v TEXT); CREATE INDEX u_v ON u(v); INSERT INTO u VALUES(1,'a'); SELECT dolt_commit('-Am','i'); SELECT dolt_branch('g');" | $DOLTLITE "$NW_DB" > /dev/null 2>&1
run_test "named_reset_on_unwritten_branch" \
  "SELECT dolt_reset('u');" \
  "0" "$NW_DB/g"
run_test "named_reset_on_unwritten_branch_is_noop" \
  "SELECT x||v FROM u; SELECT count(*) FROM sqlite_master WHERE name='u_v'; SELECT coalesce(group_concat(table_name||'|'||staged||'|'||status,' '),'clean') FROM dolt_status; PRAGMA integrity_check;" \
  "1a
1
clean
ok" "$NW_DB/g"
run_test "named_reset_on_unwritten_branch_retry" \
  "SELECT dolt_reset('u');" \
  "0" "$NW_DB/g"
run_test_error_match "named_reset_missing_on_unwritten_branch" \
  "SELECT dolt_reset('nope');" \
  "table not found" "$NW_DB/g"

NW_WORK="$DLTEST_TMPDIR/test_reset_never_written_work.db"; rm -f "$NW_WORK"
echo "CREATE TABLE u(x INTEGER PRIMARY KEY); INSERT INTO u VALUES(1); SELECT dolt_commit('-Am','i'); SELECT dolt_branch('g');" | $DOLTLITE "$NW_WORK" > /dev/null 2>&1
echo "INSERT INTO u VALUES(2);" | $DOLTLITE "$NW_WORK/g" > /dev/null 2>&1
run_test "named_reset_keeps_unstaged_on_unwritten_branch" \
  "SELECT dolt_reset('u'); SELECT x FROM u ORDER BY x; SELECT staged||'|'||status FROM dolt_status WHERE table_name='u';" \
  "0
1
2
0|modified" "$NW_WORK/g"

NW_STAGE="$DLTEST_TMPDIR/test_reset_never_written_stage.db"; rm -f "$NW_STAGE"
echo "CREATE TABLE u(x INTEGER PRIMARY KEY); INSERT INTO u VALUES(1); SELECT dolt_commit('-Am','i'); SELECT dolt_branch('g');" | $DOLTLITE "$NW_STAGE" > /dev/null 2>&1
echo "INSERT INTO u VALUES(2); SELECT dolt_add('u');" | $DOLTLITE "$NW_STAGE/g" > /dev/null 2>&1
run_test "named_reset_unstages_real_change_on_unwritten_branch" \
  "SELECT dolt_reset('u'); SELECT x FROM u ORDER BY x; SELECT staged||'|'||status FROM dolt_status WHERE table_name='u';" \
  "0
1
2
0|modified" "$NW_STAGE/g"
run_test_error_match "commit_after_named_reset_sees_nothing_staged" \
  "SELECT dolt_commit('-m','should not');" \
  "nothing to commit" "$NW_STAGE/g"
rm -f "$NW_DB" "$NW_WORK" "$NW_STAGE"

RB_DB="$DLTEST_TMPDIR/test_reset_hard_rollback.db"; rm -f "$RB_DB"
echo "CREATE TABLE u(x INTEGER PRIMARY KEY); INSERT INTO u VALUES(1); SELECT dolt_commit('-Am','i');" | $DOLTLITE "$RB_DB" > /dev/null 2>&1
run_test "rollback_after_hard_reset_keeps_reset" \
  "INSERT INTO u VALUES(2); SELECT dolt_reset('--hard'); BEGIN IMMEDIATE; ROLLBACK; SELECT group_concat(x) FROM u;" \
  "0
1" "$RB_DB"
run_test "rollback_after_hard_reset_is_durable" \
  "SELECT group_concat(x) FROM u;" \
  "1" "$RB_DB"
rm -f "$RB_DB"

# A working table that is untracked before the reset but tracked in the
# target is reset to the target's table, whatever its schema.
UT_DB="$DLTEST_TMPDIR/test_reset_hard_untracked_in_target.db"
for ddl in "CREATE TABLE d(id INTEGER PRIMARY KEY, x TEXT); INSERT INTO d VALUES(9,'new');" \
           "CREATE TABLE d(k INTEGER PRIMARY KEY, y INT, z TEXT); INSERT INTO d VALUES(9,9,'new');"; do
  rm -f "$UT_DB"
  echo "CREATE TABLE d(id INTEGER PRIMARY KEY, x TEXT); INSERT INTO d VALUES(1,'old');
SELECT dolt_commit('-Am','add d'); SELECT dolt_revert('HEAD'); $ddl
SELECT dolt_reset('--hard','HEAD~1');" | $DOLTLITE "$UT_DB" > /dev/null 2>&1
  run_test "hard_reset_target_wins_over_untracked: $ddl" \
    "SELECT sql FROM sqlite_master WHERE name='d'; SELECT id||'|'||x FROM d; SELECT count(*) FROM dolt_status; PRAGMA integrity_check;" \
    "CREATE TABLE d(id INTEGER PRIMARY KEY, x TEXT)
1|old
0
ok" "$UT_DB"
done
rm -f "$UT_DB"

rm -f "$DB" "$DB2" "$DB3" "$DB3B" "$DB3C" "$DB4" "$DB5" "$DB5B" "$DB5C" "$DB5C.hash" "$DB6" "$DB7" "$DB8" "$DB9" "$DB10" "$DB11" "$DB12" "$DB13" "$DB14" "$DB15" "$DB16" "$DB17" "$DB18"

# --- ignored AUTOINCREMENT sequence state across a hard reset -----------------
# A hard reset preserves untracked tables. sqlite_sequence holds the
# AUTOINCREMENT high-water marks of exactly those tables, so dropping it left a
# preserved table unusable and rewound allocation over deleted IDs.

DB19="$DLTEST_TMPDIR/test_reset19.db"; rm -f "$DB19"

reset19_seed() {
  rm -f "$DB19"
  echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL, PRIMARY KEY(pattern));
INSERT INTO dolt_ignore VALUES('runtime_%',1),('sqlite_sequence',1);
SELECT dolt_commit('-A','-m','init');
CREATE TABLE runtime_jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT);
CREATE INDEX runtime_jobs_kind ON runtime_jobs(kind);
INSERT INTO runtime_jobs(kind) VALUES('a'),('b');
DELETE FROM runtime_jobs WHERE id=2;
SELECT dolt_reset('--hard');" | $DOLTLITE "$DB19" > /dev/null 2>&1
}

reset19_seed
run_test "hard_reset_keeps_ignored_sequence_high_water_mark" \
  "SELECT name || '=' || seq FROM sqlite_sequence;" \
  "runtime_jobs=2" "$DB19"

reset19_seed
run_test "hard_reset_keeps_ignored_rows_and_index" \
  "SELECT count(*) FROM runtime_jobs; SELECT count(*) FROM sqlite_master WHERE name='runtime_jobs_kind';" \
  "1
1" "$DB19"

reset19_seed
echo "INSERT INTO runtime_jobs(kind) VALUES('c');" | $DOLTLITE "$DB19" > /dev/null 2>&1
run_test "hard_reset_allocation_exceeds_deleted_id" \
  "SELECT max(id) FROM runtime_jobs; PRAGMA integrity_check;" \
  "3
ok" "$DB19"

# A tracked sqlite_sequence still belongs to the target catalog: the reset
# rewinds it with the rest of the tracked state, exactly as before.
DB20="$DLTEST_TMPDIR/test_reset20.db"; rm -f "$DB20"
echo "CREATE TABLE tracked_jobs(id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT);
INSERT INTO tracked_jobs(kind) VALUES('committed');
SELECT dolt_commit('-A','-m','init');
INSERT INTO tracked_jobs(kind) VALUES('uncommitted');
SELECT dolt_reset('--hard');" | $DOLTLITE "$DB20" > /dev/null 2>&1
run_test "hard_reset_rewinds_tracked_sequence" \
  "SELECT name || '=' || seq FROM sqlite_sequence; SELECT count(*) FROM tracked_jobs;" \
  "tracked_jobs=1
1" "$DB20"

# No AUTOINCREMENT anywhere: the reset must not invent sqlite_sequence.
DB21="$DLTEST_TMPDIR/test_reset21.db"; rm -f "$DB21"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE IF NOT EXISTS dolt_ignore(pattern TEXT NOT NULL, ignored TINYINT NOT NULL, PRIMARY KEY(pattern));
INSERT INTO dolt_ignore VALUES('runtime_%',1),('sqlite_sequence',1);
SELECT dolt_commit('-A','-m','init');
CREATE TABLE runtime_plain(id INTEGER PRIMARY KEY, kind TEXT);
INSERT INTO runtime_plain VALUES(1,'a');
SELECT dolt_reset('--hard');" | $DOLTLITE "$DB21" > /dev/null 2>&1
run_test "hard_reset_invents_no_sequence_table" \
  "SELECT count(*) FROM sqlite_master WHERE name='sqlite_sequence'; SELECT count(*) FROM runtime_plain;" \
  "0
1" "$DB21"

DB22="$DLTEST_TMPDIR/test_reset22.db"; rm -f "$DB22"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','init');
INSERT INTO t VALUES(1,'staged');
SELECT dolt_add('t');
INSERT INTO t VALUES(2,'working');" | $DOLTLITE "$DB22" > /dev/null 2>&1
run_test "hard_reset_empty_ref_is_head" \
  "SELECT dolt_reset('--hard',''); SELECT count(*) FROM t; SELECT count(*) FROM dolt_status;" \
  "0
0
0" "$DB22"

rm -f "$DB19" "$DB20" "$DB21" "$DB22"

DB23="$DLTEST_TMPDIR/test_reset23.db"; rm -f "$DB23"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('target');
UPDATE t SET v='main_v' WHERE id=1;
SELECT dolt_commit('-Am','main_edit');
SELECT dolt_checkout('target');
UPDATE t SET v='target_v' WHERE id=1;
SELECT dolt_commit('-Am','target_edit');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB23" > /dev/null 2>&1
run_test "hard_reset_clears_cherry_pick_replay" \
  "BEGIN;
SELECT dolt_cherry_pick('target');
SELECT dolt_reset('--hard');
COMMIT;
BEGIN;
SELECT dolt_cherry_pick('target');
ROLLBACK;
SELECT dolt_cherry_pick('--continue');" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
Error near line 6: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
Error near line 8: no cherry-pick in progress" "$DB23"

DB24="$DLTEST_TMPDIR/test_reset24.db"; rm -f "$DB24"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('target');
UPDATE t SET v='main_v' WHERE id=1;
SELECT dolt_commit('-Am','main_edit');
SELECT dolt_checkout('target');
UPDATE t SET v='target_v' WHERE id=1;
SELECT dolt_commit('-Am','target_edit');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB24" > /dev/null 2>&1
run_test "soft_ref_reset_clears_cherry_pick_replay" \
  "BEGIN;
SELECT dolt_cherry_pick('target');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_reset('--soft','HEAD~1');
COMMIT;
BEGIN;
SELECT dolt_cherry_pick('target');
ROLLBACK;
SELECT dolt_cherry_pick('--continue');" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
Error near line 7: cannot cherry-pick with uncommitted changes
Error near line 9: no cherry-pick in progress" "$DB24"

DB25="$DLTEST_TMPDIR/test_reset25.db"; rm -f "$DB25"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('target');
UPDATE t SET v='main_v' WHERE id=1;
SELECT dolt_commit('-Am','main_edit');
SELECT dolt_checkout('target');
UPDATE t SET v='target_v' WHERE id=1;
SELECT dolt_commit('-Am','target_edit');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB25" > /dev/null 2>&1
run_test "mixed_ref_reset_clears_cherry_pick_replay" \
  "BEGIN;
SELECT dolt_cherry_pick('target');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_reset('HEAD~1');
COMMIT;
BEGIN;
SELECT dolt_cherry_pick('target');
ROLLBACK;
SELECT dolt_cherry_pick('--continue');" \
  "Error near line 2: Cherry-pick has 1 conflict(s). Resolve and then commit with dolt_commit.
0
0
Error near line 7: cannot cherry-pick with uncommitted changes
Error near line 9: no cherry-pick in progress" "$DB25"

DB26="$DLTEST_TMPDIR/test_reset26.db"; rm -f "$DB26"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v1');
SELECT dolt_commit('-Am','c1');
UPDATE t SET v='v2' WHERE id=1;
SELECT dolt_commit('-Am','c2');
UPDATE t SET v='v3' WHERE id=1;
SELECT dolt_commit('-Am','c3');" | $DOLTLITE "$DB26" > /dev/null 2>&1
run_test "hard_reset_clears_revert_replay" \
  "BEGIN;
SELECT dolt_revert('HEAD~1');
SELECT dolt_reset('--hard');
COMMIT;
BEGIN;
SELECT dolt_revert('HEAD~1');
ROLLBACK;
SELECT dolt_revert('--continue');" \
  "Error near line 2: Revert has 1 conflict(s). Resolve and then commit with dolt_commit.
0
Error near line 6: Revert has 1 conflict(s). Resolve and then commit with dolt_commit.
Error near line 8: no revert in progress" "$DB26"

rm -f "$DB23" "$DB24" "$DB25" "$DB26"

DB27="$DLTEST_TMPDIR/test_reset_shadow_status.db"
AUX27="$DLTEST_TMPDIR/test_reset_shadow_aux.db"
rm -f "$DB27" "$AUX27"
python3 -c "import sqlite3
c = sqlite3.connect('$AUX27')
c.execute('CREATE TABLE dolt_status(table_name TEXT, status TEXT)')
c.commit()
c.close()"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','init');
ALTER TABLE t RENAME TO t2;" | $DOLTLITE "$DB27" > /dev/null 2>&1
run_test "hard_reset_rename_ignores_attached_dolt_status" \
  "ATTACH '$AUX27' AS aux;
   SELECT dolt_reset('--hard');
   SELECT count(*) FROM sqlite_master WHERE type='table' AND name='t';
   SELECT count(*) FROM sqlite_master WHERE type='table' AND name='t2';
   SELECT v FROM t WHERE id=1;" \
  "0
1
0
a" "$DB27"
rm -f "$DB27" "$AUX27"


dltest_finish
