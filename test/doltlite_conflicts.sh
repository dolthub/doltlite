#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Conflicts Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_cf.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'orig'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "UPDATE t SET v='main'; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "UPDATE t SET v='feat'; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_error_output_match "conflicts_table" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT 'CT|' || \"table\" FROM dolt_conflicts; ROLLBACK;" \
  "^CT\\|t$" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "conflicts_count" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT 'CC|' || num_conflicts FROM dolt_conflicts; ROLLBACK;" \
  "^CC\\|1$" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_match "commit_blocked" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT dolt_commit('-A','-m','fail');" \
  "cannot commit: unresolved merge conflicts|Use dolt_conflicts_resolve" "$DB"

run_test_error_output_match "resolved_no_conflicts" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT dolt_conflicts_resolve('--ours','t'); SELECT 'RC|' || count(*) FROM dolt_conflicts; SELECT 'RV|' || v FROM t; ROLLBACK;" \
  "^RC\\|0$" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "ours_value_kept" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT dolt_conflicts_resolve('--ours','t'); SELECT 'RV|' || v FROM t; ROLLBACK;" \
  "^RV\\|main$" "$DB" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

DB2="$DLTEST_TMPDIR/test_cf2.db"; rm -f "$DB2"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'orig'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "UPDATE t SET v='main2'; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB2" > /dev/null 2>&1
echo "UPDATE t SET v='feat2'; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB2/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB2" > /dev/null 2>&1
run_test_error_output_match "theirs_has_conflict" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT 'TC|' || num_conflicts FROM dolt_conflicts; ROLLBACK;" \
  "^TC\\|1$" "$DB2" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "theirs_resolved" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT dolt_conflicts_resolve('--theirs','t'); SELECT 'TR|' || count(*) FROM dolt_conflicts; ROLLBACK;" \
  "^TR\\|0$" "$DB2" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

DB3="$DLTEST_TMPDIR/test_cf3.db"; rm -f "$DB3"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "UPDATE t SET v='MAIN' WHERE id=1; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB3" > /dev/null 2>&1
echo "UPDATE t SET v='FEAT' WHERE id=2; SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB3/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB3" > /dev/null 2>&1
run_test_match "no_conflict_merge" "SELECT dolt_merge('feature');" "^[0-9a-f]{40}$" "$DB3"
run_test "no_conflicts_table" "SELECT count(*) FROM dolt_conflicts;" "0" "$DB3"
run_test "auto_merge_row1" "SELECT v FROM t WHERE id=1;" "MAIN" "$DB3"
run_test "auto_merge_row2" "SELECT v FROM t WHERE id=2;" "FEAT" "$DB3"

DB4="$DLTEST_TMPDIR/test_cf4.db"; rm -f "$DB4"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "SELECT dolt_branch('feature');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "UPDATE t SET v='main1' WHERE id=1; UPDATE t SET v='main3' WHERE id=3; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "SELECT dolt_checkout('feature');" | $DOLTLITE "$DB4" > /dev/null 2>&1
echo "UPDATE t SET v='feat1' WHERE id=1; INSERT INTO t VALUES(4,'feat4'); SELECT dolt_commit('-A','-m','feat');" | $DOLTLITE "$DB4/feature" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB4" > /dev/null 2>&1
run_test_error_match "mixed_conflict" "SELECT dolt_merge('feature');" "conflict" "$DB4"
run_test_error_output_match "mixed_conflict_count" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT 'MC|' || num_conflicts FROM dolt_conflicts; ROLLBACK;" \
  "^MC\\|1$" "$DB4" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "mixed_auto_row3" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT 'MR3|' || v FROM t WHERE id=3; ROLLBACK;" \
  "^MR3\\|main3$" "$DB4" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "mixed_auto_row4" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT 'MR4|' || count(*) FROM t WHERE id=4; ROLLBACK;" \
  "^MR4\\|1$" "$DB4" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

DB5="$DLTEST_TMPDIR/test_conflicts5.db"; rm -f "$DB5"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, val INTEGER); INSERT INTO t VALUES(1,'alice',100); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "SELECT dolt_branch('a'); SELECT dolt_checkout('a'); UPDATE t SET name='ALICE' WHERE id=1; SELECT dolt_commit('-A','-m','a');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); SELECT dolt_branch('b'); SELECT dolt_checkout('b'); UPDATE t SET val=999 WHERE id=1; SELECT dolt_commit('-A','-m','b');" | $DOLTLITE "$DB5" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); SELECT dolt_merge('a');" | $DOLTLITE "$DB5" > /dev/null 2>&1

run_test_match "cell_merge_no_conflict" "SELECT dolt_merge('b');" "^[0-9a-f]" "$DB5"
run_test "cell_merge_name" "SELECT name FROM t WHERE id=1;" "ALICE" "$DB5"
run_test "cell_merge_val" "SELECT val FROM t WHERE id=1;" "999" "$DB5"
run_test "cell_merge_no_conflicts" "SELECT count(*) FROM dolt_conflicts;" "0" "$DB5"

DB6="$DLTEST_TMPDIR/test_conflicts6.db"; rm -f "$DB6"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO t VALUES(1,'alice'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "SELECT dolt_branch('schema_br'); SELECT dolt_checkout('schema_br'); ALTER TABLE t ADD COLUMN extra TEXT; UPDATE t SET extra='x'; SELECT dolt_commit('-A','-m','schema');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); SELECT dolt_branch('data_br'); SELECT dolt_checkout('data_br'); UPDATE t SET name='ALICE' WHERE id=1; SELECT dolt_commit('-A','-m','data');" | $DOLTLITE "$DB6" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); SELECT dolt_merge('schema_br');" | $DOLTLITE "$DB6" > /dev/null 2>&1

run_test_match "schema_data_merge" "SELECT dolt_merge('data_br');" "^[0-9a-f]" "$DB6"
run_test "schema_data_name" "SELECT name FROM t WHERE id=1;" "ALICE" "$DB6"
run_test "schema_data_extra" "SELECT extra FROM t WHERE id=1;" "x" "$DB6"

DB7="$DLTEST_TMPDIR/test_conflicts7.db"; rm -f "$DB7"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, val INTEGER); INSERT INTO t VALUES(1,'alice',100); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "SELECT dolt_branch('c'); SELECT dolt_checkout('c'); UPDATE t SET name='BOB' WHERE id=1; SELECT dolt_commit('-A','-m','c');" | $DOLTLITE "$DB7" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET name='CHARLIE' WHERE id=1; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB7" > /dev/null 2>&1

run_test_error_match "real_conflict" "SELECT dolt_merge('c');" "conflict" "$DB7"
run_test_error_output_match "real_conflict_count" \
  "BEGIN; SELECT dolt_merge('c');
SELECT 'RC|' || num_conflicts FROM dolt_conflicts; ROLLBACK;" \
  "^RC\\|1$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_output_match "conflict_base_decoded" \
  "BEGIN; SELECT dolt_merge('c');
SELECT 'BASE|' || base_name FROM dolt_conflicts_t; ROLLBACK;" \
  "^BASE\\|alice$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "conflict_our_decoded" \
  "BEGIN; SELECT dolt_merge('c');
SELECT 'OUR|' || our_name FROM dolt_conflicts_t; ROLLBACK;" \
  "^OUR\\|CHARLIE$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "conflict_their_decoded" \
  "BEGIN; SELECT dolt_merge('c');
SELECT 'THEIR|' || their_name FROM dolt_conflicts_t; ROLLBACK;" \
  "^THEIR\\|BOB$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

run_test_error_output_match "conflict_temp_shadow_base_ignored" \
  "BEGIN; SELECT dolt_merge('c');
CREATE TEMP TABLE t(fake TEXT PRIMARY KEY); SELECT 'TSB|' || base_name FROM dolt_conflicts_t; ROLLBACK;" \
  "^TSB\\|alice$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "conflict_temp_shadow_our_ignored" \
  "BEGIN; SELECT dolt_merge('c');
CREATE TEMP TABLE t(fake TEXT PRIMARY KEY); SELECT 'TSO|' || our_name FROM dolt_conflicts_t; ROLLBACK;" \
  "^TSO\\|CHARLIE$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "conflict_temp_shadow_their_ignored" \
  "BEGIN; SELECT dolt_merge('c');
CREATE TEMP TABLE t(fake TEXT PRIMARY KEY); SELECT 'TST|' || their_name FROM dolt_conflicts_t; ROLLBACK;" \
  "^TST\\|BOB$" "$DB7" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

DB8="$DLTEST_TMPDIR/test_conflicts8.db"; rm -f "$DB8"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT); INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c'); SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "SELECT dolt_branch('other'); SELECT dolt_checkout('other'); UPDATE t SET name='A' WHERE id=1; UPDATE t SET name='B' WHERE id=2; UPDATE t SET name='C' WHERE id=3; SELECT dolt_commit('-A','-m','other');" | $DOLTLITE "$DB8" > /dev/null 2>&1
echo "SELECT dolt_checkout('main'); UPDATE t SET name='a2' WHERE id=1; UPDATE t SET name='b2' WHERE id=2; UPDATE t SET name='c2' WHERE id=3; SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB8" > /dev/null 2>&1

run_test_error_match "multi_row_conflict" "SELECT dolt_merge('other');" "cannot merge: conflicts detected" "$DB8"
run_test_error_output_match "multi_row_conflict_count" \
  "BEGIN; SELECT dolt_merge('other');
SELECT 'MRC|' || num_conflicts FROM dolt_conflicts; ROLLBACK;" \
  "^MRC\\|3$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "multi_row_all_rows" \
  "BEGIN; SELECT dolt_merge('other');
SELECT 'MRA|' || count(*) FROM dolt_conflicts_t; ROLLBACK;" \
  "^MRA\\|3$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "multi_row_has_row1" \
  "BEGIN; SELECT dolt_merge('other');
SELECT 'MR1|' || their_name FROM dolt_conflicts_t WHERE base_id=1; ROLLBACK;" \
  "^MR1\\|A$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "multi_row_has_row2" \
  "BEGIN; SELECT dolt_merge('other');
SELECT 'MR2|' || their_name FROM dolt_conflicts_t WHERE base_id=2; ROLLBACK;" \
  "^MR2\\|B$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "multi_row_has_row3" \
  "BEGIN; SELECT dolt_merge('other');
SELECT 'MR3|' || their_name FROM dolt_conflicts_t WHERE base_id=3; ROLLBACK;" \
  "^MR3\\|C$" "$DB8" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'

DB9="$DLTEST_TMPDIR/test_conflicts9.db"; rm -f "$DB9"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE trig_log(note TEXT);
INSERT INTO t VALUES(1,'orig');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
DELETE FROM t WHERE id=1;
SELECT dolt_commit('-A','-m','feat delete');
SELECT dolt_checkout('main');
UPDATE t SET v='main' WHERE id=1;
SELECT dolt_commit('-A','-m','main update');" | $DOLTLITE "$DB9" > /dev/null 2>&1
run_test_error_output_match "theirs_delete_conflict_present" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT 'TDC|' || count(*) FROM dolt_conflicts; ROLLBACK;" \
  "^TDC\\|1$" "$DB9" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "theirs_delete_clears_conflict" \
  "BEGIN; SELECT dolt_merge('feature');
SELECT dolt_conflicts_resolve('--theirs','t'); SELECT 'TDR|' || count(*) FROM dolt_conflicts; ROLLBACK;" \
  "^TDR\\|0$" "$DB9" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "theirs_delete_removes_row" \
  "BEGIN; SELECT dolt_merge('feature');
DROP TRIGGER IF EXISTS audit_delete; CREATE TRIGGER audit_delete BEFORE DELETE ON t BEGIN INSERT INTO trig_log VALUES('fired'); END; SELECT dolt_conflicts_resolve('--theirs','t'); SELECT 'TDD|' || count(*) FROM t WHERE id=1; ROLLBACK;" \
  "^TDD\\|0$" "$DB9" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'
run_test_error_output_match "theirs_delete_trigger_skipped" \
  "BEGIN; SELECT dolt_merge('feature');
DROP TRIGGER IF EXISTS audit_delete; CREATE TRIGGER audit_delete BEFORE DELETE ON t BEGIN INSERT INTO trig_log VALUES('fired'); END; SELECT dolt_conflicts_resolve('--theirs','t'); SELECT 'TDT|' || count(*) FROM trig_log; ROLLBACK;" \
  "^TDT\\|0$" "$DB9" 'Merge has [1-9][0-9]* conflict\(s\)|Merge resulted in constraint violations'


# Refused conflict commit must leave the caller's transaction intact, not persist the working set.
DB10="$DLTEST_TMPDIR/test_conf10.db"; rm -f "$DB10"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base'); INSERT INTO u VALUES(1,'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('br');" | $DOLTLITE "$DB10" > /dev/null 2>&1
echo "UPDATE t SET v='theirs'; UPDATE u SET v='theirs'; SELECT dolt_commit('-Am','br');" | $DOLTLITE "$DB10/br" > /dev/null 2>&1
echo "UPDATE t SET v='ours'; UPDATE u SET v='ours'; SELECT dolt_commit('-Am','ours');" | $DOLTLITE "$DB10" > /dev/null 2>&1

echo "BEGIN;
SELECT dolt_merge('br');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_commit('-A','-m','partial');
SELECT dolt_conflicts_resolve('--ours','u');" | $DOLTLITE "$DB10" > /dev/null 2>&1
run_test "refused_commit_leaves_nothing_merging" \
  "SELECT count(*) FROM dolt_merge_status WHERE is_merging=1;" "0" "$DB10"
run_test "refused_commit_leaves_no_conflicts" \
  "SELECT count(*) FROM dolt_conflicts_u;" "0" "$DB10"
run_test "refused_commit_keeps_our_rows" \
  "SELECT v FROM t;" "ours" "$DB10"

DB11="$DLTEST_TMPDIR/test_conf11.db"; rm -f "$DB11"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('br');" | $DOLTLITE "$DB11" > /dev/null 2>&1
echo "UPDATE t SET v='theirs'; SELECT dolt_commit('-Am','br');" | $DOLTLITE "$DB11/br" > /dev/null 2>&1
echo "UPDATE t SET v='ours'; SELECT dolt_commit('-Am','ours');" | $DOLTLITE "$DB11" > /dev/null 2>&1
echo "BEGIN;
SELECT dolt_merge('br');
SELECT dolt_commit('-A','-m','nope');" | $DOLTLITE "$DB11" > /dev/null 2>&1
run_test "refused_commit_no_prior_resolve_clean" \
  "SELECT count(*) FROM dolt_merge_status WHERE is_merging=1;" "0" "$DB11"
run_test "refused_commit_conflicts_readable" \
  "SELECT count(*) FROM dolt_conflicts_t;" "0" "$DB11"

DB12="$DLTEST_TMPDIR/test_conf12.db"; rm -f "$DB12"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base'); INSERT INTO u VALUES(1,'base');
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('br');" | $DOLTLITE "$DB12" > /dev/null 2>&1
echo "UPDATE t SET v='theirs'; UPDATE u SET v='theirs'; SELECT dolt_commit('-Am','br');" | $DOLTLITE "$DB12/br" > /dev/null 2>&1
echo "UPDATE t SET v='ours'; UPDATE u SET v='ours'; SELECT dolt_commit('-Am','ours');" | $DOLTLITE "$DB12" > /dev/null 2>&1
echo "BEGIN;
SELECT dolt_merge('br');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_conflicts_resolve('--ours','u');
SELECT dolt_commit('-A','-m','resolved');" | $DOLTLITE "$DB12" > /dev/null 2>&1
run_test "resolve_both_then_commit_lands" \
  "SELECT (SELECT v FROM t) || '/' || (SELECT v FROM u);" "theirs/ours" "$DB12"
run_test "resolve_both_then_commit_not_merging" \
  "SELECT count(*) FROM dolt_merge_status WHERE is_merging=1;" "0" "$DB12"

# dolt_branch/dolt_tag serialize refs; they must not commit an in-memory conflicted working set.
DB13="$DLTEST_TMPDIR/test_conf13.db"; rm -f "$DB13"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('br');" | $DOLTLITE "$DB13" > /dev/null 2>&1
echo "UPDATE t SET v='theirs'; SELECT dolt_commit('-Am','br');" | $DOLTLITE "$DB13/br" > /dev/null 2>&1
echo "UPDATE t SET v='ours'; SELECT dolt_commit('-Am','ours');" | $DOLTLITE "$DB13" > /dev/null 2>&1
run_test_error_match "branch_during_conflicts_refused" \
  "BEGIN; SELECT dolt_merge('br');
SELECT dolt_branch('backup');" \
  "unresolved merge conflicts" "$DB13"
run_test "branch_during_conflicts_no_backup" \
  "SELECT count(*) FROM dolt_branches WHERE name='backup';" "0" "$DB13"
run_test "branch_during_conflicts_not_persisted" \
  "SELECT count(*) FROM dolt_merge_status WHERE is_merging=1;" "0" "$DB13"
run_test "branch_during_conflicts_no_conflicts" \
  "SELECT count(*) FROM dolt_conflicts;" "0" "$DB13"

DB14="$DLTEST_TMPDIR/test_conf14.db"; rm -f "$DB14"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('br');" | $DOLTLITE "$DB14" > /dev/null 2>&1
echo "UPDATE t SET v='theirs'; SELECT dolt_commit('-Am','br');" | $DOLTLITE "$DB14/br" > /dev/null 2>&1
echo "UPDATE t SET v='ours'; SELECT dolt_commit('-Am','ours');" | $DOLTLITE "$DB14" > /dev/null 2>&1
run_test_error_match "tag_during_conflicts_refused" \
  "BEGIN; SELECT dolt_merge('br');
SELECT dolt_tag('v1');" \
  "unresolved merge conflicts" "$DB14"
run_test "tag_during_conflicts_no_tag" \
  "SELECT count(*) FROM dolt_tags WHERE tag_name='v1';" "0" "$DB14"
run_test "tag_during_conflicts_not_persisted" \
  "SELECT count(*) FROM dolt_merge_status WHERE is_merging=1;" "0" "$DB14"

# A view conflict holds no rows; resolving it installs one side's definition.
view_conflict_db() {  # view_conflict_db <db> <base ddl> <ours ddl> <theirs ddl>
  rm -f "$1"
  echo "CREATE TABLE t(id INT PRIMARY KEY, v INT); INSERT INTO t VALUES(1,10);
$2
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('b');
$3 SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('b'); $4 SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$1" > /dev/null 2>&1
}
VIEW_Q="SELECT coalesce((SELECT sql FROM sqlite_master WHERE name='vv'),'none');
SELECT count(*) FROM dolt_conflicts;"
DBV="$DLTEST_TMPDIR/test_conf_view.db"
for kind in moddrop dropmod modmod; do
  case $kind in
    moddrop) base="CREATE VIEW vv AS SELECT id FROM t;"; ours="DROP VIEW vv;"
             theirs="DROP VIEW vv; CREATE VIEW vv AS SELECT v FROM t;"
             want_ours="none"; want_theirs="CREATE VIEW vv AS SELECT v FROM t" ;;
    dropmod) base="CREATE VIEW vv AS SELECT id FROM t;"
             ours="DROP VIEW vv; CREATE VIEW vv AS SELECT v FROM t;"; theirs="DROP VIEW vv;"
             want_ours="CREATE VIEW vv AS SELECT v FROM t"; want_theirs="none" ;;
    modmod)  base="CREATE VIEW vv AS SELECT id FROM t;"
             ours="DROP VIEW vv; CREATE VIEW vv AS SELECT 1 AS o FROM t;"
             theirs="DROP VIEW vv; CREATE VIEW vv AS SELECT 2 AS th FROM t;"
             want_ours="CREATE VIEW vv AS SELECT 1 AS o FROM t"
             want_theirs="CREATE VIEW vv AS SELECT 2 AS th FROM t" ;;
  esac
  for side in ours theirs; do
    if [ $side = ours ]; then want=$want_ours; else want=$want_theirs; fi
    view_conflict_db "$DBV" "$base" "$ours" "$theirs"
    out=$(printf "BEGIN;\nSELECT dolt_merge('b');\nSELECT dolt_conflicts_resolve('--%s','vv');\n%s\nCOMMIT;\nSELECT length(dolt_commit('-Am','merged'));\n" \
          "$side" "$VIEW_Q" | $DOLTLITE "$DBV" 2>/dev/null | tail -4)
    dltest_assert_equal "view_${kind}_resolve_${side}" "$out" "0
$want
0
40"
  done
done

# A trigger conflict is a dolt_schemas conflict, as in Dolt, not a schema
# conflict on the trigger's table.
TRIG_O="CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES(1); END;"
TRIG_T="CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES(2); END;"
for side in ours theirs; do
  view_conflict_db "$DBV" "CREATE TABLE log(x);" "$TRIG_O" "$TRIG_T"
  if [ $side = ours ]; then want=1; else want=2; fi
  out=$(printf "BEGIN;\nSELECT dolt_merge('b');\nSELECT 'cf|' || \"table\" || '|' || num_conflicts FROM dolt_conflicts;\nSELECT 'sc|' || count(*) FROM dolt_schema_conflicts;\nSELECT 'st|' || table_name || '|' || status FROM dolt_status;\nSELECT dolt_conflicts_resolve('--%s','tr');\nCOMMIT;\nINSERT INTO t VALUES(2,20);\nSELECT 'log|' || group_concat(x) FROM log;\n" "$side" \
        | $DOLTLITE "$DBV" 2>/dev/null | grep '|')
  dltest_assert_equal "trigger_conflict_resolve_${side}" "$out" "cf|dolt_schemas|1
sc|0
st|dolt_schemas|conflict
log|$want"
done

view_conflict_db "$DBV" "" "ALTER TABLE t ADD COLUMN c INT;" "ALTER TABLE t ADD COLUMN c TEXT;"
run_test_error_match "table_schema_conflict_still_refused" \
  "BEGIN; SELECT dolt_merge('b');
SELECT dolt_conflicts_resolve('--theirs','t');" \
  "Unable to automatically resolve schema conflicts" "$DBV"

# Repeated 'dolt_schemas' arguments must expand at most once.
MULTI_BASE="CREATE TABLE log(x);
CREATE VIEW v1 AS SELECT id FROM t;
CREATE VIEW v2 AS SELECT v FROM t;
CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES(0); END;"
MULTI_OURS="DROP VIEW v1; CREATE VIEW v1 AS SELECT 1 AS o FROM t;
DROP VIEW v2; CREATE VIEW v2 AS SELECT 10 AS o FROM t;
DROP TRIGGER tr; CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES(1); END;"
MULTI_THEIRS="DROP VIEW v1; CREATE VIEW v1 AS SELECT 2 AS th FROM t;
DROP VIEW v2; CREATE VIEW v2 AS SELECT 20 AS th FROM t;
DROP TRIGGER tr; CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO log VALUES(2); END;"
for side in ours theirs; do
  view_conflict_db "$DBV" "$MULTI_BASE" "$MULTI_OURS" "$MULTI_THEIRS"
  if [ $side = ours ]; then
    want="1|10|1|0"
  else
    want="2|20|2|0"
  fi
  out=$(printf "BEGIN;\nSELECT dolt_merge('b');\nSELECT dolt_conflicts_resolve('--%s','dolt_schemas','dolt_schemas','DOLT_SCHEMAS','dolt_schemas');\nCOMMIT;\nINSERT INTO t VALUES(2,20);\nSELECT 'MS|' || (SELECT * FROM v1 LIMIT 1) || '|' || (SELECT * FROM v2 LIMIT 1) || '|' || (SELECT group_concat(x) FROM log) || '|' || (SELECT count(*) FROM dolt_conflicts);\n" "$side" \
        | $DOLTLITE "$DBV" 2>/dev/null | grep '^MS|')
  dltest_assert_equal "repeated_dolt_schemas_resolve_${side}" "$out" "MS|$want"
done
rm -f "$DBV"

# Multi-table FK-linked conflicts resolved with --theirs must validate FK
# constraints across the whole batch rather than per table.
DBFK1="$DLTEST_TMPDIR/test_conf_fk1.db"; rm -f "$DBFK1"
echo "PRAGMA foreign_keys = ON;
CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id), note TEXT);
CREATE TABLE other(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO parent VALUES(1,'p1'),(2,'p2');
INSERT INTO child VALUES(10,1,'base');
INSERT INTO other VALUES(1,'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('theirs');
DELETE FROM parent WHERE id=2;
UPDATE child SET note='main' WHERE id=10;
UPDATE other SET v='main' WHERE id=1;
SELECT dolt_commit('-Am','main');
SELECT dolt_checkout('theirs');
UPDATE parent SET name='p2_theirs' WHERE id=2;
UPDATE child SET pid=2, note='theirs' WHERE id=10;
UPDATE other SET v='theirs' WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DBFK1" > /dev/null 2>&1

run_test_error_output_match "fk_batch_reparent_child_before_parent" \
  "BEGIN; SELECT dolt_merge('theirs');
SELECT dolt_conflicts_resolve('--theirs','child','parent');
SELECT 'FK1|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT pid || ',' || note FROM child WHERE id=10) || '|' || (SELECT name FROM parent WHERE id=2);
ROLLBACK;" \
  "^FK1\\|1\\|2,theirs\\|p2_theirs$" "$DBFK1" 'Merge has [1-9][0-9]* conflict\(s\)'

run_test_error_output_match "fk_batch_reparent_dot" \
  "BEGIN; SELECT dolt_merge('theirs');
SELECT dolt_conflicts_resolve('--theirs','.');
SELECT 'FK2|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT pid || ',' || note FROM child WHERE id=10) || '|' || (SELECT name FROM parent WHERE id=2) || '|' || (SELECT v FROM other WHERE id=1);
ROLLBACK;" \
  "^FK2\\|0\\|2,theirs\\|p2_theirs\\|theirs$" "$DBFK1" 'Merge has [1-9][0-9]* conflict\(s\)'

run_test_error_match "fk_single_child_still_rejected" \
  "BEGIN; SELECT dolt_merge('theirs');
SELECT dolt_conflicts_resolve('--theirs','child');
ROLLBACK;" \
  "resolving conflicts for table child created foreign key violations" "$DBFK1"

run_test_error_output_match "fk_partial_batch_rolls_back_all" \
  "BEGIN; SELECT dolt_merge('theirs');
SELECT dolt_conflicts_resolve('--theirs','other','child');
SELECT 'FK3|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT v FROM other WHERE id=1) || '|' || (SELECT pid || ',' || note FROM child WHERE id=10);
ROLLBACK;" \
  "^FK3\\|3\\|main\\|1,main$" "$DBFK1" 'Merge has [1-9][0-9]* conflict\(s\)|resolving conflicts for table child created foreign key violations'

DBFK2="$DLTEST_TMPDIR/test_conf_fk2.db"; rm -f "$DBFK2"
echo "PRAGMA foreign_keys = ON;
CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id), note TEXT);
INSERT INTO parent VALUES(1,'p1');
INSERT INTO child VALUES(10,1,'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('theirs');
UPDATE parent SET name='p1_main' WHERE id=1;
UPDATE child SET note='main' WHERE id=10;
SELECT dolt_commit('-Am','main');
SELECT dolt_checkout('theirs');
DELETE FROM child WHERE id=10;
DELETE FROM parent WHERE id=1;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DBFK2" > /dev/null 2>&1

run_test_error_output_match "fk_batch_paired_delete_parent_before_child" \
  "BEGIN; SELECT dolt_merge('theirs');
SELECT dolt_conflicts_resolve('--theirs','parent','child');
SELECT 'FK4|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM parent) || '|' || (SELECT count(*) FROM child);
ROLLBACK;" \
  "^FK4\\|0\\|0\\|0$" "$DBFK2" 'Merge has [1-9][0-9]* conflict\(s\)'

run_test_error_match "fk_single_parent_delete_still_rejected" \
  "BEGIN; SELECT dolt_merge('theirs');
SELECT dolt_conflicts_resolve('--theirs','parent');
ROLLBACK;" \
  "resolving conflicts for table parent created foreign key violations" "$DBFK2"

# Resolving a trigger conflict while a TEMP TABLE shadows
# the target table must recreate the trigger in main, not temp.
DBTR="$DLTEST_TMPDIR/test_conf_trig_shadow.db"; rm -f "$DBTR"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE lg(x INT);
CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO lg VALUES(NEW.v); END;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('theirs');
DROP TRIGGER tr;
CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO lg VALUES(NEW.v + 10); END;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('theirs');
DROP TRIGGER tr;
CREATE TRIGGER tr /* comment */ AFTER INSERT ON t BEGIN INSERT INTO lg VALUES(NEW.v + 20); END;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DBTR" > /dev/null 2>&1

run_test_error_output_match "trigger_conflict_resolve_theirs_with_temp_shadow" \
  "BEGIN; SELECT dolt_merge('theirs');
CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INT);
SELECT dolt_conflicts_resolve('--theirs','tr');
INSERT INTO main.t VALUES(1, 5);
SELECT 'TR_THEIRS|' || (SELECT count(*) FROM main.sqlite_master WHERE type='trigger' AND name='tr') || '|' || (SELECT count(*) FROM sqlite_temp_master WHERE type='trigger' AND name='tr') || '|' || (SELECT x FROM main.lg) || '|' || (SELECT count(*) FROM dolt_conflicts);
ROLLBACK;" \
  "^TR_THEIRS\\|1\\|0\\|25\\|0$" "$DBTR" 'Merge has [1-9][0-9]* conflict\(s\)'

run_test_error_output_match "trigger_conflict_resolve_ours_with_temp_shadow" \
  "BEGIN; SELECT dolt_merge('theirs');
CREATE TEMP TABLE t(id INTEGER PRIMARY KEY, v INT);
SELECT dolt_conflicts_resolve('--ours','tr');
INSERT INTO main.t VALUES(1, 5);
SELECT 'TR_OURS|' || (SELECT count(*) FROM main.sqlite_master WHERE type='trigger' AND name='tr') || '|' || (SELECT count(*) FROM sqlite_temp_master WHERE type='trigger' AND name='tr') || '|' || (SELECT x FROM main.lg) || '|' || (SELECT count(*) FROM dolt_conflicts);
ROLLBACK;" \
  "^TR_OURS\\|1\\|0\\|15\\|0$" "$DBTR" 'Merge has [1-9][0-9]* conflict\(s\)'

# #6205: Renamed table with row conflicts must be inspectable and resolvable
# under its post-rename name, and conflictsTheirColumnsDiffer must still catch
# column mismatches when the table is absent under its new name in theirCat.
DB6205="$DLTEST_TMPDIR/test_conf_6205.db"
for dir in ours theirs; do
  for side in ours theirs; do
    rm -f "$DB6205"
    if [ "$dir" = ours ]; then
      echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base'),(2,'keep');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME TO t9;
UPDATE t9 SET v='ours' WHERE id=1;
SELECT dolt_commit('-Am','ours_rename');
SELECT dolt_checkout('feat');
UPDATE t SET v='theirs' WHERE id=1;
SELECT dolt_commit('-Am','theirs_edit');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6205" > /dev/null 2>&1
    else
      echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base'),(2,'keep');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
UPDATE t SET v='ours' WHERE id=1;
SELECT dolt_commit('-Am','ours_edit');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME TO t9;
UPDATE t9 SET v='theirs' WHERE id=1;
SELECT dolt_commit('-Am','theirs_rename');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6205" > /dev/null 2>&1
    fi
    if [ "$side" = ours ]; then want_v="ours"; else want_v="theirs"; fi
    out=$(printf "BEGIN;\nSELECT dolt_merge('feat');\nSELECT 'CF|' || \"table\" || '|' || num_conflicts FROM dolt_conflicts;\nSELECT 'ROW|' || base_v || '|' || our_v || '|' || their_v FROM dolt_conflicts_t9;\nSELECT dolt_conflicts_resolve('--%s','t9');\nCOMMIT;\nSELECT 'FINAL|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT v FROM t9 WHERE id=1) || '|' || (SELECT v FROM t9 WHERE id=2) || '|' || length(dolt_commit('-Am','merged'));\n" "$side" \
          | $DOLTLITE "$DB6205" 2>/dev/null | grep -E '^(CF|ROW|FINAL)\|')
    dltest_assert_equal "rename_row_conflict_${dir}_renames_resolve_${side}" "$out" "CF|t9|1
ROW|base|ours|theirs
FINAL|0|$want_v|keep|40"
  done
done

rm -f "$DB6205"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base'),(2,'keep');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE t RENAME TO t9;
UPDATE t9 SET v='ours' WHERE id=1;
SELECT dolt_commit('-Am','ours_rename');
SELECT dolt_checkout('feat');
UPDATE t SET v='theirs' WHERE id=1;
SELECT dolt_commit('-Am','theirs_edit');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6205" > /dev/null 2>&1

run_test_error_match "rename_row_conflict_theirs_column_mismatch_rejected" \
  "BEGIN; SELECT dolt_merge('feat');
ALTER TABLE t9 ADD COLUMN extra TEXT;
SELECT dolt_conflicts_resolve('--theirs','t9');
ROLLBACK;" \
  "the conflict schema's columns are not equal to the current schema's columns" "$DB6205"

# Also verify manual inspection and DELETE FROM dolt_conflicts_t9 when
# theirs renamed t -> t9.
rm -f "$DB6205"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base'),(2,'keep');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
UPDATE t SET v='ours' WHERE id=1;
SELECT dolt_commit('-Am','ours_edit');
SELECT dolt_checkout('feat');
ALTER TABLE t RENAME TO t9;
UPDATE t9 SET v='theirs' WHERE id=1;
SELECT dolt_commit('-Am','theirs_rename');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6205" > /dev/null 2>&1

out=$(printf "BEGIN;\nSELECT dolt_merge('feat');\nSELECT 'MAN|' || base_v || '|' || our_v || '|' || their_v FROM dolt_conflicts_t9;\nUPDATE t9 SET v='manual' WHERE id=1;\nDELETE FROM dolt_conflicts_t9;\nCOMMIT;\nSELECT 'AFTER|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT v FROM t9 WHERE id=1) || '|' || length(dolt_commit('-Am','merged_manual'));\n" \
      | $DOLTLITE "$DB6205" 2>/dev/null | grep -E '^(MAN|AFTER)\|')
dltest_assert_equal "rename_row_conflict_theirs_manual_delete_resolve" "$out" "MAN|base|ours|theirs
AFTER|0|manual|40"

# #6209: dolt_merge('--squash', ...) with a view/trigger conflict must keep
# is_merging=0 and produce a 1-parent squash commit after resolution.
DB6209="$DLTEST_TMPDIR/test_conf_6209.db"
rm -f "$DB6209"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10);
CREATE VIEW vv AS SELECT id FROM t;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
DROP VIEW vv; CREATE VIEW vv AS SELECT 1 AS o FROM t;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
DROP VIEW vv; CREATE VIEW vv AS SELECT 2 AS th FROM t;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6209" > /dev/null 2>&1

out=$(printf "BEGIN;\nSELECT dolt_merge('--squash','feat');\nSELECT 'MS|' || is_merging FROM dolt_merge_status;\nSELECT 'CF|' || \"table\" || '|' || num_conflicts FROM dolt_conflicts;\nSELECT 'SC|' || count(*) FROM dolt_schema_conflicts;\nSELECT dolt_conflicts_resolve('--theirs','dolt_schemas');\nCOMMIT;\nSELECT 'CM|' || length(dolt_commit('-Am','squash_view'));\nSELECT 'PAR|' || count(*) FROM dolt_commit_ancestors WHERE commit_hash = (SELECT commit_hash FROM dolt_log LIMIT 1);\nSELECT 'VV|' || (SELECT * FROM vv LIMIT 1);\n" \
      | $DOLTLITE "$DB6209" 2>/dev/null | grep -E '^(MS|CF|SC|CM|PAR|VV)\|')
dltest_assert_equal "squash_merge_view_conflict_single_parent" "$out" "MS|0
CF|dolt_schemas|1
SC|0
CM|40
PAR|1
VV|2"

rm -f "$DB6209"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE lg(x INT);
CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO lg VALUES(0); END;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
DROP TRIGGER tr; CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO lg VALUES(1); END;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
DROP TRIGGER tr; CREATE TRIGGER tr AFTER INSERT ON t BEGIN INSERT INTO lg VALUES(2); END;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6209" > /dev/null 2>&1

out=$(printf "BEGIN;\nSELECT dolt_merge('--squash','feat');\nSELECT 'MS|' || is_merging FROM dolt_merge_status;\nSELECT dolt_conflicts_resolve('--ours','dolt_schemas');\nCOMMIT;\nSELECT 'CM|' || length(dolt_commit('-Am','squash_trig'));\nSELECT 'PAR|' || count(*) FROM dolt_commit_ancestors WHERE commit_hash = (SELECT commit_hash FROM dolt_log LIMIT 1);\nINSERT INTO t VALUES(1,10);\nSELECT 'LG|' || group_concat(x) FROM lg;\n" \
      | $DOLTLITE "$DB6209" 2>/dev/null | grep -E '^(MS|CM|PAR|LG)\|')
dltest_assert_equal "squash_merge_trigger_conflict_single_parent" "$out" "MS|0
CM|40
PAR|1
LG|1"

# #6210: Trigger conflict sharing a name with an unchanged view or a table
# with a clean one-sided schema change must resolve as a trigger conflict.
DB6210="$DLTEST_TMPDIR/test_conf_6210.db"
rm -f "$DB6210"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, x INT);
CREATE TABLE lg(v TEXT);
CREATE VIEW v AS SELECT id FROM t;
CREATE TRIGGER v AFTER INSERT ON t BEGIN INSERT INTO lg VALUES('base'); END;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
DROP TRIGGER v; CREATE TRIGGER v AFTER INSERT ON t BEGIN INSERT INTO lg VALUES('ours'); END;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
DROP TRIGGER v; CREATE TRIGGER v AFTER INSERT ON t BEGIN INSERT INTO lg VALUES('theirs'); END;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6210" > /dev/null 2>&1

out=$(printf "BEGIN;\nSELECT dolt_merge('feat');\nSELECT 'CF|' || \"table\" || '|' || num_conflicts FROM dolt_conflicts;\nSELECT 'SC|' || count(*) FROM dolt_schema_conflicts;\nSELECT dolt_conflicts_resolve('--theirs','dolt_schemas');\nCOMMIT;\nINSERT INTO t VALUES(1,10);\nSELECT 'RES|' || (SELECT v FROM lg) || '|' || (SELECT id FROM v) || '|' || (SELECT count(*) FROM dolt_conflicts);\n" \
      | $DOLTLITE "$DB6210" 2>/dev/null | grep -E '^(CF|SC|RES)\|')
dltest_assert_equal "trigger_conflict_same_name_as_view_resolve_theirs" "$out" "CF|dolt_schemas|1
SC|0
RES|theirs|1|0"

rm -f "$DB6210"
echo "CREATE TABLE foo(id INTEGER PRIMARY KEY, x INT);
CREATE TABLE lg(v TEXT);
CREATE TRIGGER foo AFTER INSERT ON foo BEGIN INSERT INTO lg VALUES('base'); END;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
ALTER TABLE foo ADD COLUMN extra TEXT;
DROP TRIGGER foo; CREATE TRIGGER foo AFTER INSERT ON foo BEGIN INSERT INTO lg VALUES('ours'); END;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
DROP TRIGGER foo; CREATE TRIGGER foo AFTER INSERT ON foo BEGIN INSERT INTO lg VALUES('theirs'); END;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6210" > /dev/null 2>&1

out=$(printf "BEGIN;\nSELECT dolt_merge('feat');\nSELECT 'CF|' || \"table\" || '|' || num_conflicts FROM dolt_conflicts;\nSELECT 'SC|' || count(*) FROM dolt_schema_conflicts;\nSELECT dolt_conflicts_resolve('--theirs','dolt_schemas');\nCOMMIT;\nINSERT INTO foo(id,x,extra) VALUES(1,10,'ok');\nSELECT 'RES|' || (SELECT v FROM lg) || '|' || (SELECT extra FROM foo WHERE id=1) || '|' || (SELECT count(*) FROM dolt_conflicts);\n" \
      | $DOLTLITE "$DB6210" 2>/dev/null | grep -E '^(CF|SC|RES)\|')
dltest_assert_equal "trigger_conflict_same_name_as_table_one_sided_schema_change" "$out" "CF|dolt_schemas|1
SC|0
RES|theirs|ok|0"

# #6212: --theirs must reject newly introduced FK violations even when another
# row's pre-existing FK violation is simultaneously removed (net count 1 -> 1),
# for both rowid and WITHOUT ROWID tables.
DB6212="$DLTEST_TMPDIR/test_conf_6212.db"
rm -f "$DB6212"
echo "PRAGMA foreign_keys = OFF;
CREATE TABLE parent(id INTEGER PRIMARY KEY);
INSERT INTO parent VALUES(1),(2);
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id), note TEXT);
INSERT INTO child VALUES(1, 999, 'bad_base'), (2, 1, 'ok_base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
UPDATE child SET note='bad_ours' WHERE id=1;
UPDATE child SET note='ok_ours' WHERE id=2;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
DELETE FROM child WHERE id=1;
UPDATE child SET pid=888, note='bad_theirs' WHERE id=2;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6212" > /dev/null 2>&1

run_test_error_output_match "fk_theirs_swap_violation_rowid_rejected" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--theirs','child');
SELECT 'C|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT pid || ',' || note FROM child WHERE id=1) || '|' || (SELECT pid || ',' || note FROM child WHERE id=2);
ROLLBACK;" \
  "^C\\|1\\|999,bad_ours\\|1,ok_ours$" "$DB6212" 'Merge has [1-9][0-9]* conflict\(s\)|resolving conflicts for table child created foreign key violations'

rm -f "$DB6212"
echo "PRAGMA foreign_keys = OFF;
CREATE TABLE parent(id INTEGER PRIMARY KEY);
INSERT INTO parent VALUES(1),(2);
CREATE TABLE child_wr(k TEXT PRIMARY KEY, pid INTEGER REFERENCES parent(id), note TEXT) WITHOUT ROWID;
INSERT INTO child_wr VALUES('a', 999, 'bad_base'), ('b', 1, 'ok_base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
UPDATE child_wr SET note='bad_ours' WHERE k='a';
UPDATE child_wr SET note='ok_ours' WHERE k='b';
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
DELETE FROM child_wr WHERE k='a';
UPDATE child_wr SET pid=888, note='bad_theirs' WHERE k='b';
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6212" > /dev/null 2>&1

run_test_error_output_match "fk_theirs_swap_violation_without_rowid_rejected" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--theirs','child_wr');
SELECT 'W|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT pid || ',' || note FROM child_wr WHERE k='a') || '|' || (SELECT pid || ',' || note FROM child_wr WHERE k='b');
ROLLBACK;" \
  "^W\\|1\\|999,bad_ours\\|1,ok_ours$" "$DB6212" 'Merge has [1-9][0-9]* conflict\(s\)|resolving conflicts for table child_wr created foreign key violations'

rm -f "$DB6212"
echo "PRAGMA foreign_keys = OFF;
CREATE TABLE parent(id INTEGER PRIMARY KEY);
INSERT INTO parent VALUES(1),(2);
CREATE TABLE child_wr(k TEXT PRIMARY KEY, pid INTEGER REFERENCES parent(id), note TEXT) WITHOUT ROWID;
INSERT INTO child_wr VALUES('a', 999, 'bad_base'), ('b', 1, 'ok_base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
UPDATE child_wr SET note='ok_ours' WHERE k='b';
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
UPDATE child_wr SET pid=2, note='ok_theirs' WHERE k='b';
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6212" > /dev/null 2>&1

run_test_error_output_match "fk_theirs_preexisting_without_rowid_valid_row_allowed" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--theirs','child_wr');
SELECT 'WOK|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT pid || ',' || note FROM child_wr WHERE k='b');
ROLLBACK;" \
  "^WOK\\|0\\|2,ok_theirs$" "$DB6212" 'Merge has [1-9][0-9]* conflict\(s\)'

rm -f "$DB6212"
echo "PRAGMA foreign_keys = OFF;
CREATE TABLE parent(id INTEGER PRIMARY KEY, name TEXT);
INSERT INTO parent VALUES(1,'p1'),(2,'p2');
CREATE TABLE child_wr(k TEXT PRIMARY KEY, pid INTEGER REFERENCES parent(id)) WITHOUT ROWID;
INSERT INTO child_wr VALUES('a', 1), ('b', 2);
DELETE FROM parent WHERE id=1;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
INSERT INTO parent VALUES(1,'p1_ours_tmp');
DELETE FROM parent WHERE id=1;
UPDATE parent SET name='p2_ours' WHERE id=2;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
INSERT INTO parent VALUES(1,'p1_theirs');
DELETE FROM parent WHERE id=2;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB6212" > /dev/null 2>&1

run_test_error_output_match "fk_theirs_parent_swap_violation_without_rowid_rejected" \
  "BEGIN; SELECT dolt_merge('feat');
SELECT dolt_conflicts_resolve('--theirs','parent');
SELECT 'WP|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM parent WHERE id=2);
ROLLBACK;" \
  "^WP\\|1\\|1$" "$DB6212" 'Merge has [1-9][0-9]* conflict\(s\)|resolving conflicts for table parent created foreign key violations'

dltest_finish
