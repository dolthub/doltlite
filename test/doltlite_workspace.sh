#!/bin/bash

set -euo pipefail

source "$(dirname "$0")/lib/doltlite_test_common.sh"

DB="$DLTEST_TMPDIR/doltlite_workspace.db"
rm -rf "$DB"

dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, confidence INT);
INSERT INTO t VALUES(1,10,0),(2,20,0),(3,30,0);
SELECT dolt_commit('-A','-m','seed');
UPDATE t SET v=v+100, confidence=CASE id WHEN 1 THEN 1 WHEN 2 THEN -1 ELSE 2 END;
UPDATE dolt_workspace_t SET staged=TRUE WHERE to_confidence > from_confidence;
SELECT dolt_commit('-m','partial');
" "$DB" >/dev/null

run_test "workspace_partial_commit_keeps_unstaged_diff" \
  "SELECT to_id || '|' || to_v || '|' || from_v || '|' || diff_type
     FROM dolt_diff_t('HEAD', 'WORKING')
    ORDER BY to_id;" \
  "2|120|20|modified" "$DB"

run_test "workspace_partial_commit_visible_rows" \
  "SELECT id || '|' || v || '|' || confidence FROM t ORDER BY id;" \
  $'1|110|1\n2|120|-1\n3|130|2' "$DB"

ws_missing=$(dltest_run_sql "SELECT * FROM dolt_workspace_nope;" "$DB" || true)
if echo "$ws_missing" | grep -q "no such table: dolt_workspace_nope"; then
  dltest_pass
else
  dltest_fail "workspace_missing_table_no_such_table" "  got: $ws_missing"
fi
diff_missing=$(dltest_run_sql "SELECT * FROM dolt_diff_nope;" "$DB" || true)
if echo "$diff_missing" | grep -q "no such table: dolt_diff_nope"; then
  dltest_pass
else
  dltest_fail "diff_missing_table_no_such_table" "  got: $diff_missing"
fi

IDX_DB="$DLTEST_TMPDIR/doltlite_workspace_index.db"
rm -rf "$IDX_DB"

dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX idx_t_v ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','seed');
UPDATE t SET v=2;
" "$IDX_DB" >/dev/null

if "$DOLTLITE" "$IDX_DB" "UPDATE dolt_workspace_t SET staged=TRUE WHERE to_id=1;" \
     >"$DLTEST_TMPDIR/doltlite_ws_idx.out" 2>"$DLTEST_TMPDIR/doltlite_ws_idx.err"; then
  dltest_pass
else
  dltest_fail "workspace_indexed_table_staged" "$(cat "$DLTEST_TMPDIR/doltlite_ws_idx.err")"
fi

"$DOLTLITE" "$IDX_DB" "SELECT dolt_commit('-m','stage indexed row');" >/dev/null 2>&1
idx_integ=$("$DOLTLITE" "$IDX_DB" "PRAGMA integrity_check;" 2>&1)
if [ "$idx_integ" = "ok" ]; then
  dltest_pass
else
  dltest_fail "workspace_indexed_integrity_check" "$idx_integ"
fi

idx_new=$("$DOLTLITE" "$IDX_DB" "SELECT id FROM t WHERE v=2;" 2>&1)
scan_new=$("$DOLTLITE" "$IDX_DB" "SELECT id FROM t WHERE +v=2;" 2>&1)
idx_old=$("$DOLTLITE" "$IDX_DB" "SELECT id FROM t WHERE v=1;" 2>&1)
scan_old=$("$DOLTLITE" "$IDX_DB" "SELECT id FROM t WHERE +v=1;" 2>&1)
if [ "$idx_new" = "1" ] && [ "$idx_new" = "$scan_new" ] \
   && [ -z "$idx_old" ] && [ -z "$scan_old" ]; then
  dltest_pass
else
  dltest_fail "workspace_indexed_query" \
    "idx_new=[$idx_new] scan_new=[$scan_new] idx_old=[$idx_old] scan_old=[$scan_old]"
fi

NC_DB="$DLTEST_TMPDIR/doltlite_workspace_nocase.db"
rm -rf "$NC_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT COLLATE NOCASE);
CREATE INDEX idx_t_v ON t(v);
INSERT INTO t VALUES(1,'Abc'),(2,'Def');
SELECT dolt_commit('-A','-m','seed');
INSERT INTO t VALUES(3,'GHI');
UPDATE dolt_workspace_t SET staged=TRUE WHERE to_id=3;
SELECT dolt_commit('-m','stage nocase row');
" "$NC_DB" >/dev/null
nc_integ=$("$DOLTLITE" "$NC_DB" "PRAGMA integrity_check;" 2>&1)
if [ "$nc_integ" = "ok" ]; then
  dltest_pass
else
  dltest_fail "workspace_indexed_nocase_integrity" "$nc_integ"
fi
nc_ci=$("$DOLTLITE" "$NC_DB" "SELECT id FROM t WHERE v='ghi';" 2>&1)
if [ "$nc_ci" = "3" ]; then
  dltest_pass
else
  dltest_fail "workspace_indexed_nocase_query" "ci=[$nc_ci]"
fi

DEL_DB="$DLTEST_TMPDIR/doltlite_workspace_delete.db"
rm -rf "$DEL_DB"

dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
SELECT dolt_commit('-A','-m','seed empty');
INSERT INTO t VALUES(42,42),(43,43);
DELETE FROM dolt_workspace_t WHERE to_id=42;
" "$DEL_DB" >/dev/null
run_test "workspace_delete_discards_insert_data" \
  "SELECT id || '|' || val FROM t ORDER BY id;" "43|43" "$DEL_DB"
run_test "workspace_delete_discards_insert_ws" \
  "SELECT count(*) || '|' || group_concat(to_id) FROM dolt_workspace_t;" \
  "1|43" "$DEL_DB"

rm -rf "$DEL_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
INSERT INTO t VALUES(42,42),(43,43);
SELECT dolt_commit('-A','-m','seed');
DELETE FROM t;
DELETE FROM dolt_workspace_t WHERE from_id=42;
" "$DEL_DB" >/dev/null
run_test "workspace_delete_restores_removed_row" \
  "SELECT id || '|' || val FROM t ORDER BY id;" "42|42" "$DEL_DB"
run_test "workspace_delete_restores_ws_remaining" \
  "SELECT count(*) || '|' || group_concat(from_id) FROM dolt_workspace_t;" \
  "1|43" "$DEL_DB"

rm -rf "$DEL_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
INSERT INTO t VALUES(42,42),(43,43);
SELECT dolt_commit('-A','-m','seed');
UPDATE t SET val=val*2;
DELETE FROM dolt_workspace_t WHERE to_id=42;
" "$DEL_DB" >/dev/null
run_test "workspace_delete_reverts_modify" \
  "SELECT id || '|' || val FROM t ORDER BY id;" $'42|42\n43|86' "$DEL_DB"

rm -rf "$DEL_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
SELECT dolt_commit('-A','-m','seed');
INSERT INTO t VALUES(42,42);
SELECT dolt_add('t');
" "$DEL_DB" >/dev/null
if "$DOLTLITE" "$DEL_DB" "DELETE FROM dolt_workspace_t WHERE id=1;" \
     >"$DLTEST_TMPDIR/doltlite_ws_del.out" 2>"$DLTEST_TMPDIR/doltlite_ws_del.err"; then
  dltest_fail "workspace_delete_staged_rejected" "expected error, got success"
else
  if grep -qi 'cannot delete staged' "$DLTEST_TMPDIR/doltlite_ws_del.err"; then
    dltest_pass
  else
    dltest_fail "workspace_delete_staged_rejected" "$(cat "$DLTEST_TMPDIR/doltlite_ws_del.err")"
  fi
fi

rm -rf "$DEL_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, val INT);
SELECT dolt_commit('-A','-m','seed');
INSERT INTO t VALUES(42,42),(43,43);
SELECT dolt_add('t');
UPDATE dolt_workspace_t SET staged=FALSE WHERE to_id=42;
DELETE FROM dolt_workspace_t WHERE to_id=42;
" "$DEL_DB" >/dev/null
run_test "workspace_delete_after_unstage" \
  "SELECT id || '|' || val FROM t ORDER BY id;" "43|43" "$DEL_DB"
run_test "workspace_delete_after_unstage_staged_remains" \
  "SELECT staged || '|' || to_id FROM dolt_workspace_t;" "1|43" "$DEL_DB"

rm -rf "$DEL_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX idx_t_v ON t(v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-A','-m','seed');
UPDATE t SET v=2;
DELETE FROM dolt_workspace_t WHERE to_id=1;
" "$DEL_DB" >/dev/null
run_test "workspace_delete_index_integrity" \
  "PRAGMA integrity_check;" "ok" "$DEL_DB"
run_test "workspace_delete_index_query_old" \
  "SELECT id FROM t WHERE v=1;" "1" "$DEL_DB"
run_test "workspace_delete_index_query_new" \
  "SELECT id FROM t WHERE v=2;" "" "$DEL_DB"

# Two open cursors: second xFilter used to free the array the first was still indexing.
MC_DB="$DLTEST_TMPDIR/doltlite_workspace_multicursor.db"
rm -rf "$MC_DB"
dltest_run_sql "
CREATE TABLE t(pk INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c');
SELECT dolt_commit('-A','-m','seed');
UPDATE t SET v='x' WHERE pk=1;
UPDATE t SET v='y' WHERE pk=2;
UPDATE t SET v='z' WHERE pk=3;
" "$MC_DB" >/dev/null

run_test "workspace_single_cursor_rows" \
  "SELECT count(*) FROM dolt_workspace_t;" "3" "$MC_DB"
run_test "workspace_self_join_row_count" \
  "SELECT count(*) FROM dolt_workspace_t a, dolt_workspace_t b;" "9" "$MC_DB"
run_test "workspace_self_join_values_intact" \
  "SELECT group_concat(a.id || ':' || coalesce(a.to_v,'~'), ' ')
     FROM dolt_workspace_t a, dolt_workspace_t b;" \
  "1:x 1:x 1:x 2:y 2:y 2:y 3:z 3:z 3:z" "$MC_DB"
run_test "workspace_subquery_same_table" \
  "SELECT count(*) FROM dolt_workspace_t
     WHERE id IN (SELECT id FROM dolt_workspace_t);" "3" "$MC_DB"
run_test "workspace_correlated_subquery" \
  "SELECT count(*) FROM dolt_workspace_t a
     WHERE EXISTS (SELECT 1 FROM dolt_workspace_t b WHERE b.id=a.id);" "3" "$MC_DB"

# xUpdate has no cursor; it must replay the staged filter the rowid came from.
run_test "workspace_stage_one_row" \
  "UPDATE dolt_workspace_t SET staged=1 WHERE id=1;
   SELECT group_concat(id || ':' || staged, ' ') FROM dolt_workspace_t;" \
  "1:1 2:0 3:0" "$MC_DB"
run_test "workspace_filtered_ids_stable" \
  "SELECT group_concat(to_pk || ':' || id, ' ')
     FROM (SELECT id, to_pk FROM dolt_workspace_t WHERE staged=0 ORDER BY to_pk);" \
  "2:2 3:3" "$MC_DB"
run_test "workspace_staged_numeric_text_zero" \
  "SELECT group_concat(to_pk || ':' || staged, ' ')
     FROM (SELECT to_pk, staged FROM dolt_workspace_t WHERE staged='0' ORDER BY to_pk);" \
  "2:0 3:0" "$MC_DB"
run_test "workspace_staged_numeric_text_one" \
  "SELECT group_concat(to_pk || ':' || staged, ' ')
     FROM (SELECT to_pk, staged FROM dolt_workspace_t WHERE staged='1' ORDER BY to_pk);" \
  "1:1" "$MC_DB"
run_test "workspace_staged_integral_real_zero" \
  "SELECT group_concat(to_pk || ':' || staged, ' ')
     FROM (SELECT to_pk, staged FROM dolt_workspace_t WHERE staged=0.0 ORDER BY to_pk);" \
  "2:0 3:0" "$MC_DB"
run_test "workspace_staged_integral_real_one" \
  "SELECT group_concat(to_pk || ':' || staged, ' ')
     FROM (SELECT to_pk, staged FROM dolt_workspace_t WHERE staged=1.0 ORDER BY to_pk);" \
  "1:1" "$MC_DB"
run_test "workspace_staged_nonnumeric_text_empty" \
  "SELECT count(*) FROM dolt_workspace_t WHERE staged='abc';" "0" "$MC_DB"
run_test "workspace_staged_fractional_zero_side_empty" \
  "SELECT count(*) FROM dolt_workspace_t WHERE staged=0.5;" "0" "$MC_DB"
run_test "workspace_staged_fractional_one_side_empty" \
  "SELECT count(*) FROM dolt_workspace_t WHERE staged=1.5;" "0" "$MC_DB"
run_test "workspace_staged_blob_empty" \
  "SELECT count(*) FROM dolt_workspace_t WHERE staged=x'00';" "0" "$MC_DB"
run_test "workspace_staged_null_empty" \
  "SELECT count(*) FROM dolt_workspace_t WHERE staged=NULL;" "0" "$MC_DB"
run_test "workspace_delete_via_filtered_rowid" \
  "DELETE FROM dolt_workspace_t
     WHERE id=(SELECT id FROM dolt_workspace_t WHERE staged=0 LIMIT 1);
   SELECT group_concat(id || ':' || staged, ' ') FROM dolt_workspace_t;" \
  "1:1 2:0" "$MC_DB"
run_test "workspace_unstage_via_opposite_self_subquery" \
  "UPDATE dolt_workspace_t SET staged=0
     WHERE to_pk=1
       AND EXISTS (SELECT 1 FROM dolt_workspace_t WHERE staged=0);
   SELECT group_concat(to_pk || ':' || staged, ' ')
     FROM (SELECT to_pk, staged FROM dolt_workspace_t ORDER BY to_pk);" \
  "1:0 3:0" "$MC_DB"
run_test "workspace_stage_via_filtered_self_subquery" \
  "UPDATE dolt_workspace_t SET staged=1 WHERE to_pk=1;
   UPDATE dolt_workspace_t SET staged=1
     WHERE to_pk IN (SELECT to_pk FROM dolt_workspace_t WHERE staged=0);
   SELECT group_concat(to_pk || ':' || staged, ' ')
     FROM (SELECT to_pk, staged FROM dolt_workspace_t ORDER BY to_pk);" \
  "1:1 3:1" "$MC_DB"

rm -rf "$MC_DB"

# Uncommitted key-shape recreate: from_pk used to decode the text sort key as a sign-flipped integer.
WS_DB="$DLTEST_TMPDIR/test_ws_shape.db"; rm -f "$WS_DB"
echo "CREATE TABLE t(pk TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID;
INSERT INTO t VALUES('alpha', 1);
SELECT dolt_commit('-Am','c1');
DROP TABLE t;
CREATE TABLE t(pk INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO t VALUES(42, 2);" | $DOLTLITE "$WS_DB" > /dev/null 2>&1

run_test "ws_shape_removed_side" \
  "SELECT from_pk || '=' || from_v FROM dolt_workspace_t WHERE diff_type='removed';" \
  "alpha=1" "$WS_DB"
run_test "ws_shape_added_side" \
  "SELECT to_pk || '=' || to_v FROM dolt_workspace_t WHERE diff_type='added';" \
  "42=2" "$WS_DB"
rm -f "$WS_DB"


# From renders by name against head's schema; to against working.
DBW="$DLTEST_TMPDIR/test_ws_namemap.db"; rm -f "$DBW"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'BEE','CEE');
SELECT dolt_commit('-Am','base');
ALTER TABLE t DROP COLUMN b;
UPDATE t SET c='NEW';" | $DOLTLITE "$DBW" > /dev/null 2>&1

run_test "ws_namemap_from" \
  "SELECT from_a || '=' || from_c FROM dolt_workspace_t WHERE diff_type='modified';" \
  "1=CEE" "$DBW"
run_test "ws_namemap_to" \
  "SELECT to_a || '=' || to_c FROM dolt_workspace_t WHERE diff_type='modified';" \
  "1=NEW" "$DBW"

rm -f "$DBW"

NEW_DB="$DLTEST_TMPDIR/doltlite_workspace_new.db"
rm -f "$NEW_DB"
dltest_run_sql "
SELECT dolt_config('user.name','t');
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1, 10);
SELECT dolt_commit('-Am', 'seed');
CREATE TABLE n(id INTEGER PRIMARY KEY, v INT);
INSERT INTO n VALUES(1, 1), (2, 2);
" "$NEW_DB" >/dev/null

run_test "workspace_new_table_rows" \
  "SELECT to_id || '|' || to_v || '|' || staged || '|' || diff_type
     FROM dolt_workspace_n ORDER BY to_id;" \
  $'1|1|0|added\n2|2|0|added' "$NEW_DB"

run_test "workspace_new_table_partial_stage" \
  "UPDATE dolt_workspace_n SET staged=1 WHERE to_id=1;
   SELECT staged || '|' || to_id FROM dolt_workspace_n ORDER BY to_id;" \
  $'1|1\n0|2' "$NEW_DB"

run_test "workspace_new_table_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status ORDER BY staged, table_name;" \
  $'n|0|modified\nn|1|new table' "$NEW_DB"

dltest_run_sql "SELECT dolt_commit('-m','partial n');" "$NEW_DB" >/dev/null

run_test "workspace_new_table_partial_commit" \
  "SELECT id || '|' || v FROM n ORDER BY id;" \
  $'1|1\n2|2' "$NEW_DB"

run_test "workspace_new_table_after_commit_status" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;" \
  "n|0|modified" "$NEW_DB"

run_test "workspace_new_table_committed_row" \
  "SELECT id || '|' || v FROM dolt_at_n('HEAD') ORDER BY id;" \
  "1|1" "$NEW_DB"
rm -f "$NEW_DB"

SCH_DB="$DLTEST_TMPDIR/doltlite_workspace_schema.db"
rm -f "$SCH_DB"
dltest_run_sql "
SELECT dolt_config('user.name','t');
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1, 10), (2, 20);
SELECT dolt_commit('-Am', 'seed');
ALTER TABLE t ADD COLUMN extra INT DEFAULT 0;
UPDATE t SET extra = 9 WHERE id = 1;
" "$SCH_DB" >/dev/null

ws_schema_stage=$(dltest_run_sql "UPDATE dolt_workspace_t SET staged=1 WHERE to_id=1;" "$SCH_DB" || true)
if echo "$ws_schema_stage" | grep -q "not modifiable due to schema change"; then
  dltest_pass
else
  dltest_fail "workspace_schema_change_refuses_stage" "$ws_schema_stage"
fi

ws_schema_del=$(dltest_run_sql "DELETE FROM dolt_workspace_t WHERE to_id=1;" "$SCH_DB" || true)
if echo "$ws_schema_del" | grep -q "not modifiable due to schema change"; then
  dltest_pass
else
  dltest_fail "workspace_schema_change_refuses_delete" "$ws_schema_del"
fi

dltest_run_sql "SELECT dolt_add('t');" "$SCH_DB" >/dev/null
run_test "workspace_schema_change_add_still_works" \
  "SELECT sql FROM sqlite_master WHERE name='t';" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, extra INT DEFAULT 0)" "$SCH_DB"
rm -f "$SCH_DB"

HID_DB="$DLTEST_TMPDIR/doltlite_workspace_hidden.db"
rm -f "$HID_DB"
dltest_run_sql "
SELECT dolt_config('user.name','t');
CREATE TABLE u(a INT PRIMARY KEY);
SELECT dolt_commit('-A','-m','c0');
CREATE TABLE t(a INT PRIMARY KEY, b TEXT);
INSERT INTO t VALUES(1,'x');
SELECT dolt_add('t');
ALTER TABLE t ADD COLUMN c INT;
INSERT INTO t VALUES(2,'y',2);
UPDATE dolt_workspace_t SET staged=1 WHERE to_a=2;
" "$HID_DB" >/dev/null

run_test "workspace_staged_narrower_schema_residual" \
  "SELECT staged || '|' || diff_type || '|' || to_a
     FROM dolt_workspace_t ORDER BY staged DESC, to_a, diff_type;" \
  $'1|added|1\n1|added|2\n0|modified|2' "$HID_DB"

dltest_run_sql "
SELECT dolt_commit('-m','c1');
SELECT dolt_reset('--hard');
" "$HID_DB" >/dev/null

run_test "workspace_staged_narrower_schema_create" \
  "SELECT sql FROM sqlite_master WHERE name='t';" \
  "CREATE TABLE t(a INT PRIMARY KEY, b TEXT)" "$HID_DB"

dltest_run_sql "ALTER TABLE t ADD COLUMN c INT DEFAULT 9;" "$HID_DB" >/dev/null

run_test "workspace_staged_narrower_schema_default" \
  "SELECT a || '|' || b || '|' || c FROM t ORDER BY a;" \
  $'1|x|9\n2|y|9' "$HID_DB"
rm -f "$HID_DB"

# All-primary-key tables store an empty value. Staging must not report that
# row again as a modified row whose from and to sides are the same key.
PK_DB="$DLTEST_TMPDIR/doltlite_workspace_pkonly.db"
rm -f "$PK_DB"
dltest_run_sql "
CREATE TABLE pkonly(pk INT PRIMARY KEY);
CREATE TABLE withcol(pk INT PRIMARY KEY, v INT);
CREATE TABLE textpk(pk TEXT PRIMARY KEY);
CREATE TABLE comp(a INT, b INT, PRIMARY KEY(a, b));
INSERT INTO pkonly VALUES (0);
INSERT INTO withcol VALUES (0, 0);
INSERT INTO textpk VALUES ('a');
INSERT INTO comp VALUES (0, 0);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'seed');
INSERT INTO pkonly VALUES (1),(2);
INSERT INTO withcol VALUES (1, 1),(2, 2);
INSERT INTO textpk VALUES ('b'),('c');
INSERT INTO comp VALUES (1, 1),(2, 2);
UPDATE dolt_workspace_pkonly SET staged=1 WHERE to_pk=1;
UPDATE dolt_workspace_withcol SET staged=1 WHERE to_pk=1;
UPDATE dolt_workspace_textpk SET staged=1 WHERE to_pk='b';
UPDATE dolt_workspace_comp SET staged=1 WHERE to_a=1 AND to_b=1;
" "$PK_DB" >/dev/null
run_test "workspace_pkonly_no_phantom" \
  "SELECT staged || '|' || diff_type || '|' || coalesce(to_pk,'') || '|' || coalesce(from_pk,'')
     FROM dolt_workspace_pkonly ORDER BY staged DESC, to_pk;" \
  $'1|added|1|\n0|added|2|' "$PK_DB"
run_test "workspace_pkonly_with_value_column" \
  "SELECT staged || '|' || diff_type || '|' || coalesce(to_pk,'') || '|' || coalesce(from_pk,'')
     FROM dolt_workspace_withcol ORDER BY staged DESC, to_pk;" \
  $'1|added|1|\n0|added|2|' "$PK_DB"
run_test "workspace_textpk_no_phantom" \
  "SELECT staged || '|' || diff_type || '|' || coalesce(to_pk,'') || '|' || coalesce(from_pk,'')
     FROM dolt_workspace_textpk ORDER BY staged DESC, to_pk;" \
  $'1|added|b|\n0|added|c|' "$PK_DB"
run_test "workspace_composite_pk_no_phantom" \
  "SELECT staged || '|' || diff_type || '|' || coalesce(to_a,'') || ',' || coalesce(to_b,'')
     FROM dolt_workspace_comp ORDER BY staged DESC, to_a, to_b;" \
  $'1|added|1,1\n0|added|2,2' "$PK_DB"
run_test "workspace_pkonly_diff_stat" \
  "SELECT rows_added || '|' || rows_modified
     FROM dolt_diff_stat('STAGED','WORKING') WHERE table_name='pkonly';" \
  "1|0" "$PK_DB"
run_test "workspace_pkonly_unstage" \
  "UPDATE dolt_workspace_pkonly SET staged=0 WHERE to_pk=1;
   SELECT staged || '|' || diff_type || '|' || coalesce(to_pk,'') || '|' || coalesce(from_pk,'')
     FROM dolt_workspace_pkonly ORDER BY to_pk;" \
  $'0|added|1|\n0|added|2|' "$PK_DB"
dltest_run_sql "
UPDATE dolt_workspace_pkonly SET staged=1 WHERE to_pk=1;
SELECT dolt_commit('-m','stage pk');
" "$PK_DB" >/dev/null
run_test "workspace_pkonly_stage_commits_working" \
  "SELECT pk FROM pkonly ORDER BY pk;" \
  $'0\n1\n2' "$PK_DB"
run_test "workspace_pkonly_stage_commits_head" \
  "SELECT pk FROM dolt_at_pkonly('HEAD') ORDER BY pk;" \
  $'0\n1' "$PK_DB"
rm -f "$PK_DB"

# A secondary index has to gain the staged key. The table value stays empty.
IX_DB="$DLTEST_TMPDIR/doltlite_workspace_pkidx.db"
rm -f "$IX_DB"
dltest_run_sql "
CREATE TABLE pkonly(pk INT PRIMARY KEY);
CREATE INDEX ix ON pkonly(pk);
INSERT INTO pkonly VALUES (0);
SELECT dolt_commit('-Am','seed');
INSERT INTO pkonly VALUES (1),(2);
UPDATE dolt_workspace_pkonly SET staged=1 WHERE to_pk=1;
SELECT dolt_commit('-m','stage');
SELECT dolt_branch('check','HEAD');
" "$IX_DB" >/dev/null
run_test "workspace_pkonly_index_branch_rows" \
  "SELECT pk FROM pkonly NOT INDEXED ORDER BY pk;" \
  $'0\n1' "$IX_DB/check"
run_test "workspace_pkonly_index_branch_index" \
  "SELECT pk FROM pkonly INDEXED BY ix ORDER BY pk;" \
  $'0\n1' "$IX_DB/check"
run_test "workspace_pkonly_index_branch_integrity" \
  "PRAGMA integrity_check;" "ok" "$IX_DB/check"
dltest_run_sql "
DELETE FROM pkonly WHERE pk=1;
DELETE FROM dolt_workspace_pkonly WHERE from_pk=1;
" "$IX_DB" >/dev/null
run_test "workspace_pkonly_index_undo_delete" \
  "SELECT pk FROM pkonly NOT INDEXED ORDER BY pk;" \
  $'0\n1\n2' "$IX_DB"
run_test "workspace_pkonly_index_undo_integrity" \
  "PRAGMA integrity_check;" "ok" "$IX_DB"
rm -f "$IX_DB"

STALE_DB="$DLTEST_TMPDIR/test_workspace_stale_cols.db"; rm -f "$STALE_DB"
echo "CREATE TABLE t(id INT PRIMARY KEY, v INT); INSERT INTO t VALUES(1,1); SELECT dolt_commit('-Am','c');" | $DOLTLITE "$STALE_DB" > /dev/null 2>&1
run_test "workspace_columns_follow_add_column" \
  "SELECT count(*) FROM dolt_workspace_t; ALTER TABLE t ADD COLUMN w INT DEFAULT 5; UPDATE t SET w=9; SELECT to_w FROM dolt_workspace_t;" \
  "0
9" "$STALE_DB"
rm -f "$STALE_DB"
echo "CREATE TABLE t(id INT PRIMARY KEY, v INT); INSERT INTO t VALUES(1,1); SELECT dolt_commit('-Am','c'); UPDATE t SET v=7;" | $DOLTLITE "$STALE_DB" > /dev/null 2>&1
run_test "workspace_columns_follow_rolled_back_drop" \
  "BEGIN; ALTER TABLE t DROP COLUMN v; SELECT count(*) FROM dolt_workspace_t; ROLLBACK; SELECT to_v FROM dolt_workspace_t;" \
  "1
7" "$STALE_DB"
rm -f "$STALE_DB"

# Recreating an index shifts its rootpage (including colliding with another
# table's rootpage in stagedCat); workspace staging must still update the
# staged index by name rather than by live working rootpage.
RP_DB="$DLTEST_TMPDIR/doltlite_workspace_rootpage.db"
rm -f "$RP_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX idx_v ON t(v);
INSERT INTO t VALUES(1,10),(2,20);
SELECT dolt_commit('-Am','base');
DROP INDEX idx_v;
CREATE TABLE filler(id INTEGER PRIMARY KEY, x TEXT);
INSERT INTO filler VALUES(1,'keep');
CREATE INDEX idx_v ON t(v);
UPDATE t SET v=100 WHERE id=1;
UPDATE dolt_workspace_t SET staged=1 WHERE to_id=1;
SELECT dolt_commit('-m','stage row');
SELECT dolt_reset('--hard');
" "$RP_DB" >/dev/null
run_test "workspace_recreated_index_rootpage_shift_integrity" \
  "PRAGMA integrity_check;" "ok" "$RP_DB"
run_test "workspace_recreated_index_rootpage_shift_lookup" \
  "SELECT id || '|' || v FROM t INDEXED BY idx_v ORDER BY id;" \
  $'1|100\n2|20' "$RP_DB"
rm -f "$RP_DB"

COL_DB="$DLTEST_TMPDIR/doltlite_workspace_rootpage_collide.db"
rm -f "$COL_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX idx_v ON t(v);
CREATE TABLE other(id INTEGER PRIMARY KEY, x TEXT);
INSERT INTO t VALUES(1,10),(2,20);
INSERT INTO other VALUES(1,'keep'),(2,'safe');
SELECT dolt_commit('-Am','base');
DROP TABLE other;
DROP INDEX idx_v;
CREATE TABLE f1(id INTEGER PRIMARY KEY);
CREATE TABLE f2(id INTEGER PRIMARY KEY);
CREATE INDEX idx_v ON t(v);
UPDATE t SET v=100 WHERE id=1;
UPDATE dolt_workspace_t SET staged=1 WHERE to_id=1;
SELECT dolt_commit('-m','stage row');
SELECT dolt_reset('--hard');
" "$COL_DB" >/dev/null
run_test "workspace_recreated_index_rootpage_collision_integrity" \
  "PRAGMA integrity_check;" "ok" "$COL_DB"
run_test "workspace_recreated_index_rootpage_collision_lookup" \
  "SELECT id || '|' || v FROM t INDEXED BY idx_v ORDER BY id;" \
  $'1|100\n2|20' "$COL_DB"
run_test "workspace_recreated_index_rootpage_collision_other_table" \
  "SELECT id || '|' || x FROM other ORDER BY id;" \
  $'1|keep\n2|safe' "$COL_DB"
rm -f "$COL_DB"

# Dropping an index in working must refuse row-level workspace staging as a
# schema change rather than leaving the staged index stale.
DROP_IDX_DB="$DLTEST_TMPDIR/doltlite_workspace_drop_idx.db"
rm -f "$DROP_IDX_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE INDEX idx_v ON t(v);
INSERT INTO t VALUES(1,10),(2,20);
SELECT dolt_commit('-Am','base');
DROP INDEX idx_v;
UPDATE t SET v=100 WHERE id=1;
" "$DROP_IDX_DB" >/dev/null
drop_idx_err=$("$DOLTLITE" "$DROP_IDX_DB" "UPDATE dolt_workspace_t SET staged=1 WHERE to_id=1;" 2>&1 || true)
if echo "$drop_idx_err" | grep -q "not modifiable due to schema change"; then
  dltest_pass
else
  dltest_fail "workspace_drop_index_refused" "  got: $drop_idx_err"
fi
run_test "workspace_drop_index_staged_unchanged" \
  "SELECT count(*) FROM dolt_workspace_t WHERE staged=1;" "0" "$DROP_IDX_DB"
dltest_run_sql "SELECT dolt_reset('--hard');" "$DROP_IDX_DB" >/dev/null
run_test "workspace_drop_index_head_integrity" \
  "PRAGMA integrity_check;" "ok" "$DROP_IDX_DB"
rm -f "$DROP_IDX_DB"

# Dropping an index that was added in STAGED (not HEAD) must also refuse
# row-level staging.
STAGED_IDX_DB="$DLTEST_TMPDIR/doltlite_workspace_staged_idx.db"
rm -f "$STAGED_IDX_DB"
dltest_run_sql "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,10),(2,20);
SELECT dolt_commit('-Am','base');
CREATE INDEX idx_v ON t(v);
SELECT dolt_add('t');
DROP INDEX idx_v;
UPDATE t SET v=100 WHERE id=1;
" "$STAGED_IDX_DB" >/dev/null
staged_idx_err=$("$DOLTLITE" "$STAGED_IDX_DB" "UPDATE dolt_workspace_t SET staged=1 WHERE to_id=1;" 2>&1 || true)
if echo "$staged_idx_err" | grep -q "not modifiable due to schema change"; then
  dltest_pass
else
  dltest_fail "workspace_drop_staged_index_refused" "  got: $staged_idx_err"
fi
rm -f "$STAGED_IDX_DB"

# VIRTUAL generated columns must be evaluated in dolt_workspace_<table> for both
# from_* and to_* across added/modified/deleted rows and UPDATE validation.
VIRT_DB="$DLTEST_TMPDIR/doltlite_workspace_virtual.db"
rm -f "$VIRT_DB"
dltest_run_sql "
CREATE TABLE t(
  id INTEGER PRIMARY KEY,
  x INT,
  dbl INT GENERATED ALWAYS AS (x * 2) VIRTUAL,
  tag TEXT GENERATED ALWAYS AS ('v:' || x) VIRTUAL
);
CREATE TABLE wt(
  k TEXT PRIMARY KEY,
  x INT,
  dbl INT GENERATED ALWAYS AS (x * 3) VIRTUAL
) WITHOUT ROWID;
INSERT INTO t(id, x) VALUES (1, 10), (2, 20);
INSERT INTO wt(k, x) VALUES ('a', 4);
SELECT dolt_commit('-Am', 'init');
UPDATE t SET x = 25 WHERE id = 1;
DELETE FROM t WHERE id = 2;
INSERT INTO t(id, x) VALUES (3, 7);
UPDATE wt SET x = 9 WHERE k = 'a';
" "$VIRT_DB" >/dev/null
run_test "workspace_virtual_cols_unstaged" \
  "SELECT diff_type, ifnull(from_x,'~'), ifnull(to_x,'~'), ifnull(from_dbl,'~'), ifnull(to_dbl,'~'), ifnull(from_tag,'~'), ifnull(to_tag,'~') FROM dolt_workspace_t ORDER BY coalesce(to_id, from_id);" \
  $'modified|10|25|20|50|v:10|v:25\nremoved|20|~|40|~|v:20|~\nadded|~|7|~|14|~|v:7' "$VIRT_DB"
run_test "workspace_virtual_cols_without_rowid" \
  "SELECT diff_type, from_x, to_x, from_dbl, to_dbl FROM dolt_workspace_wt;" \
  "modified|4|9|12|27" "$VIRT_DB"
run_test "workspace_virtual_cols_update_validate" \
  "UPDATE dolt_workspace_t SET staged = 1, to_tag = 'v:25', from_tag = 'v:10' WHERE to_id = 1;
   SELECT staged, diff_type, from_dbl, to_dbl, from_tag, to_tag FROM dolt_workspace_t WHERE staged = 1;" \
  "1|modified|20|50|v:10|v:25" "$VIRT_DB"
virt_upd_err=$("$DOLTLITE" "$VIRT_DB" "UPDATE dolt_workspace_t SET staged = 1, to_tag = 'wrong' WHERE to_id = 3;" 2>&1 || true)
if echo "$virt_upd_err" | grep -q "only update of column 'staged' is allowed"; then
  dltest_pass
else
  dltest_fail "workspace_virtual_cols_update_reject" "  got: $virt_upd_err"
fi
rm -f "$VIRT_DB"

# WHERE staged = 1 must skip phase 1 (staged vs uninitialized workingRoot)
# instead of scanning every row of stagedRoot, and WHERE staged = 0 must match
# unfiltered id numbering.
STAGED1_DB="$DLTEST_TMPDIR/doltlite_workspace_staged1_scan.db"
rm -f "$STAGED1_DB"
dltest_run_sql "
CREATE TABLE big(id INTEGER PRIMARY KEY, b BLOB);
WITH RECURSIVE cnt(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM cnt WHERE x<400)
INSERT INTO big SELECT x, randomblob(1000) FROM cnt;
SELECT dolt_commit('-Am', 'base');
UPDATE big SET b = randomblob(1001) WHERE id = 1;
SELECT dolt_add('big');
UPDATE big SET b = randomblob(1002) WHERE id = 2;
" "$STAGED1_DB" >/dev/null
run_test "workspace_staged_filter_rows_and_ids" \
  "SELECT id, staged, diff_type, to_id FROM dolt_workspace_big ORDER BY id;
   SELECT '---';
   SELECT id, staged, diff_type, to_id FROM dolt_workspace_big WHERE staged = 1;
   SELECT '---';
   SELECT id, staged, diff_type, to_id FROM dolt_workspace_big WHERE staged = 0;" \
  $'1|1|modified|1\n2|0|modified|2\n---\n1|1|modified|1\n---\n2|0|modified|2' "$STAGED1_DB"
full_misses=$("$DOLTLITE" "$STAGED1_DB" "SELECT sum(value) FROM dolt_engine_stats WHERE reset=1;
SELECT sum(length(b)) FROM big;
SELECT value FROM dolt_engine_stats WHERE name='cache_miss';" 2>&1 | tail -1)
ws_staged1_misses=$("$DOLTLITE" "$STAGED1_DB" "SELECT sum(value) FROM dolt_engine_stats WHERE reset=1;
SELECT id, staged, diff_type, to_id FROM dolt_workspace_big WHERE staged = 1;
SELECT value FROM dolt_engine_stats WHERE name='cache_miss';" 2>&1 | tail -1)
case "$full_misses$ws_staged1_misses" in
  *[!0-9]*|"")
    dltest_fail "workspace_staged1_no_full_scan" "  full=$full_misses ws=$ws_staged1_misses" ;;
  *)
    if [ "$full_misses" -gt 40 ] && [ "$ws_staged1_misses" -lt $((full_misses / 4)) ]; then
      dltest_pass
    else
      dltest_fail "workspace_staged1_no_full_scan" "  expected ws_misses ($ws_staged1_misses) < full_misses/4 ($full_misses)"
    fi ;;
esac
rm -f "$STAGED1_DB"

dltest_finish
