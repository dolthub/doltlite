#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite dolt_history_<table> Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_hist_basic.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'Alice');
INSERT INTO t VALUES(2,'Bob');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "basic_count" "SELECT count(*) FROM dolt_history_t;" "2" "$DB"
run_test_match "basic_hash" "SELECT commit_hash FROM dolt_history_t LIMIT 1;" "^[0-9a-f]{40}$" "$DB"
run_test_match "basic_date" "SELECT commit_date FROM dolt_history_t LIMIT 1;" "^[0-9]{4}-" "$DB"
run_test "basic_committer" "SELECT committer FROM dolt_history_t LIMIT 1;" "doltlite" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_multi.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
INSERT INTO t VALUES(3,'c');
SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "multi_count" "SELECT count(*) FROM dolt_history_t;" "6" "$DB"

run_test "multi_row1" "SELECT count(*) FROM dolt_history_t WHERE id=1;" "3" "$DB"

run_test "multi_row2" "SELECT count(*) FROM dolt_history_t WHERE id=2;" "2" "$DB"

run_test "multi_row3" "SELECT count(*) FROM dolt_history_t WHERE id=3;" "1" "$DB"

run_test "multi_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_t;" "3" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_update.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v1');
SELECT dolt_commit('-A','-m','c1');
UPDATE t SET v='v2' WHERE id=1;
SELECT dolt_commit('-A','-m','c2');
UPDATE t SET v='v3' WHERE id=1;
SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "update_count" "SELECT count(*) FROM dolt_history_t WHERE id=1;" "3" "$DB"

run_test "update_distinct" "SELECT count(DISTINCT commit_hash) FROM dolt_history_t;" "3" "$DB"

run_test_match "update_type" "SELECT typeof(v) FROM dolt_history_t LIMIT 1;" "text" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_persist.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "persist_count" "SELECT count(*) FROM dolt_history_t;" "3" "$DB"
run_test "persist_row1" "SELECT count(*) FROM dolt_history_t WHERE id=1;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_tables.db"; rm -f "$DB"
echo "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE orders(id INTEGER PRIMARY KEY, item TEXT);
INSERT INTO users VALUES(1,'Alice');
INSERT INTO orders VALUES(1,'Widget');
INSERT INTO orders VALUES(2,'Gadget');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "tables_users" "SELECT count(*) FROM dolt_history_users;" "1" "$DB"
run_test "tables_orders" "SELECT count(*) FROM dolt_history_orders;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_author.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init','--author','TestUser <test@test.com>');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "author_name" "SELECT committer FROM dolt_history_t LIMIT 1;" "TestUser" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main');
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "merge_count" "SELECT count(*) FROM dolt_history_t;" "^[6-9]" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_ref_branches.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'c2');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v1','HEAD~1');
SELECT dolt_branch('from_tag','v1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "history_from_tag_branch_reopen_distinct_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_t;" "1" "$DB/from_tag"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_parent_branches.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-A','-m','feat1');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main');
SELECT dolt_commit('-A','-m','main2');
SELECT dolt_merge('feat');
SELECT dolt_branch('from_p1','HEAD^1');
SELECT dolt_branch('from_p2','HEAD^2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "history_from_first_parent_branch_reopen_distinct_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_t;" "2" "$DB/from_p1"
run_test "history_from_second_parent_branch_reopen_distinct_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_t;" "2" "$DB/from_p2"

HASH=$(echo "SELECT dolt_hashof('HEAD^2');" | $DOLTLITE "$DB" 2>&1)
run_test "history_filter_second_parent_hash" "SELECT count(DISTINCT commit_hash) FROM dolt_history_t WHERE commit_hash='$HASH';" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_noncurrent.db"; rm -f "$DB"
echo "SELECT dolt_checkout('-b','feature');
CREATE TABLE feature_only(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO feature_only VALUES(1,'one');
SELECT dolt_commit('-A','-m','feature one');
INSERT INTO feature_only VALUES(2,'two');
SELECT dolt_commit('-A','-m','feature two');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "noncurrent_default_starts_at_head" "SELECT count(*) FROM dolt_history_feature_only;" "0" "$DB"
run_test "noncurrent_start_ref" "SELECT count(*) FROM dolt_history_feature_only('feature');" "3" "$DB"
run_test "noncurrent_exact_commit" "SELECT count(*) FROM dolt_history_feature_only WHERE commit_hash=dolt_hashof('feature');" "0" "$DB"
run_test "noncurrent_start_ref_exact_commit" "SELECT count(*) FROM dolt_history_feature_only('feature') WHERE commit_hash=dolt_hashof('feature');" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_join_order.db"; rm -f "$DB"
echo "CREATE TABLE items(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO items VALUES(1,'main');
SELECT dolt_commit('-A','-m','main');
SELECT dolt_checkout('-b','feature');
INSERT INTO items VALUES(2,'feature-transient');
SELECT dolt_commit('-A','-m','feature first');
DELETE FROM items WHERE id=2;
INSERT INTO items VALUES(3,'feature-head');
SELECT dolt_commit('-A','-m','feature head');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

ANCESTRY="WITH RECURSIVE ancestry(commit_hash) AS (
  SELECT dolt_hashof('feature')
  UNION ALL
  SELECT parents.parent_hash
  FROM ancestry
  JOIN dolt_commit_ancestors parents
    ON parents.commit_hash=ancestry.commit_hash
   AND parents.parent_index=0
  WHERE parents.parent_hash IS NOT NULL
)"

run_test "history_join_noncurrent_uses_session_head" \
  "$ANCESTRY SELECT count(*) FROM ancestry JOIN dolt_history_items history ON history.commit_hash=ancestry.commit_hash;" \
  "1" "$DB"
run_test "history_cross_join_noncurrent_uses_session_head" \
  "$ANCESTRY SELECT count(*) FROM ancestry CROSS JOIN dolt_history_items history WHERE history.commit_hash=ancestry.commit_hash;" \
  "1" "$DB"
run_test "history_join_explicit_ref" \
  "$ANCESTRY SELECT count(*) FROM ancestry JOIN dolt_history_items('feature') history ON history.commit_hash=ancestry.commit_hash;" \
  "5" "$DB"
run_test "history_cross_join_explicit_ref" \
  "$ANCESTRY SELECT count(*) FROM ancestry CROSS JOIN dolt_history_items('feature') history WHERE history.commit_hash=ancestry.commit_hash;" \
  "5" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_merge_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO u VALUES(1,'feat');
SELECT dolt_commit('-A','-m','feat_add_u');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main_check');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "history_merge_replay_u_rows" "SELECT count(*) FROM dolt_history_u;" "2" "$DB"
run_test "history_merge_replay_u_distinct_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_u;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_cherrypick_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO u VALUES(1,'feat');
SELECT dolt_commit('-A','-m','feat_add_u');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main_check');
SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "history_cherrypick_replay_u_rows" "SELECT count(*) FROM dolt_history_u;" "1" "$DB"
run_test "history_cherrypick_replay_u_distinct_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_u;" "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_revert_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','c1');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main_check');
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO u VALUES(1,'later');
SELECT dolt_commit('-A','-m','add_u');
SELECT dolt_revert((SELECT commit_hash FROM dolt_log WHERE message='main_check' LIMIT 1));" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "history_revert_replay_u_rows" "SELECT count(*) FROM dolt_history_u;" "2" "$DB"
run_test "history_revert_replay_u_distinct_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_u;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_rebase_replay.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO u VALUES(1,'feat');
SELECT dolt_commit('-A','-m','feat_add_u');
SELECT dolt_checkout('main');
CREATE TABLE t_new(id INTEGER PRIMARY KEY, v TEXT CHECK (length(v) > 0));
INSERT INTO t_new SELECT * FROM t;
DROP TABLE t;
ALTER TABLE t_new RENAME TO t;
SELECT dolt_commit('-A','-m','main_check');
SELECT dolt_checkout('feat');
SELECT dolt_rebase('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "history_rebase_replay_u_rows" "SELECT count(*) FROM dolt_history_u;" "1" "$DB/feat"
run_test "history_rebase_replay_u_distinct_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_u;" "1" "$DB/feat"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_empty.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','empty');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "empty_count" "SELECT count(*) FROM dolt_history_t;" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_long.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v0');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

for i in $(seq 1 5); do
  echo "UPDATE t SET v='v$i' WHERE id=1;
SELECT dolt_commit('-A','-m','update $i');" | $DOLTLITE "$DB" > /dev/null 2>&1
done

run_test "long_count" "SELECT count(*) FROM dolt_history_t;" "6" "$DB"
run_test "long_commits" "SELECT count(DISTINCT commit_hash) FROM dolt_history_t;" "6" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_late.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
CREATE TABLE t2(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t2 VALUES(1,'x');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "late_t2" "SELECT count(*) FROM dolt_history_t2;" "1" "$DB"

run_test "late_t" "SELECT count(*) FROM dolt_history_t;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_quoted.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE "odd""name"(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO "odd""name" VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
EOF

run_test "quoted_count" 'SELECT count(*) FROM "dolt_history_odd""name";' "1" "$DB"
run_test "quoted_value" 'SELECT v FROM "dolt_history_odd""name";' "a" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_filter.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(3,'c');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "filter_row1" "SELECT count(*) FROM dolt_history_t WHERE id=1;" "2" "$DB"
run_test "filter_row3" "SELECT count(*) FROM dolt_history_t WHERE id=3;" "1" "$DB"

run_test_match "filter_commit" \
  "SELECT count(*) FROM dolt_history_t WHERE commit_hash=(SELECT commit_hash FROM dolt_log LIMIT 1);" \
  "^3$" "$DB"

rm -f "$DB"

# Historical root with a different key shape used to return raw sort-key bytes and drop PK filters.
DB="$DLTEST_TMPDIR/test_hist_keyshape.db"; rm -f "$DB"
echo "CREATE TABLE s(a TEXT PRIMARY KEY, b TEXT) WITHOUT ROWID;
INSERT INTO s VALUES('x','one'),('y','two');
SELECT dolt_commit('-Am','v1');
DROP TABLE s;
CREATE TABLE s(a INTEGER PRIMARY KEY, b TEXT);
INSERT INTO s VALUES(1,'one'),(2,'two'),(7,'seven');
SELECT dolt_commit('-Am','v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "keyshape_history_eq_filters" \
  "SELECT a, b FROM dolt_history_s WHERE a=7;" \
  "7|seven" "$DB"
run_test "keyshape_history_upper_bound" \
  "SELECT count(*) FROM dolt_history_s WHERE a<'z';" \
  "5" "$DB"
run_test "keyshape_history_values_render" \
  "SELECT a FROM dolt_history_s ORDER BY a;" \
  "1
2
7
x
y" "$DB"

rm -f "$DB"


DBH="$DLTEST_TMPDIR/test_hist_namemap.db"; rm -f "$DBH"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'BEE','CEE');
SELECT dolt_commit('-Am','base');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','drop_b');" | $DOLTLITE "$DBH" > /dev/null 2>&1

run_test "hist_namemap_old_commit" \
  "SELECT group_concat(a || '=' || c, ',') FROM (SELECT a, c FROM dolt_history_t ORDER BY commit_date);" \
  "1=CEE,1=CEE" "$DBH"

rm -f "$DBH"

# Filter results must match a forced scan (LIMIT -1) so a seek skip on a
# historical key layout cannot silently change rows.
pk_map_check() {
  local name="$1" from_sql="$2" joiner="$3" pred="$4"
  local scan filt
  scan=$(printf '%s\n' \
    "SELECT oldkey,id FROM (SELECT oldkey,id FROM $from_sql LIMIT -1) WHERE $pred ORDER BY oldkey,id;" \
    | $DOLTLITE "$DB" 2>/dev/null | tr -d '\r')
  filt=$(printf '%s\n' \
    "SELECT oldkey,id FROM $from_sql $joiner $pred ORDER BY oldkey,id;" \
    | $DOLTLITE "$DB" 2>/dev/null | tr -d '\r')
  if [ "$scan" = "$filt" ]; then
    dltest_pass
  else
    dltest_fail "$name" "  scan: $scan\n  filt: $filt"
  fi
}

while IFS='|' read -r layout schema rows; do
  [ -z "$layout" ] && continue
  DB="$DLTEST_TMPDIR/test_hist_pk_mapping_${layout}.db"; rm -f "$DB"
  echo "CREATE TABLE t($schema);
INSERT INTO t(oldkey,id) VALUES $rows;
SELECT dolt_commit('-Am','old');
SELECT dolt_tag('old');
DROP TABLE t;
CREATE TABLE t(oldkey INT, id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(10,42),(11,99),(12,7);
SELECT dolt_commit('-Am','new');" | $DOLTLITE "$DB" > /dev/null 2>&1

  for surface_spec in \
    "snapshot_old|dolt_at_t('old')|WHERE" \
    "snapshot_current|dolt_at_t('HEAD')|WHERE" \
    "history|dolt_history_t|WHERE" \
    "history_old|dolt_history_t('old')|WHERE" \
    "history_commit|dolt_history_t WHERE commit_hash=dolt_hashof('old')|AND"
  do
    IFS='|' read -r surface from_sql joiner <<<"$surface_spec"
    for pred_spec in \
      "eq|id=42" \
      "eq_first|id=7" \
      "ge|id>=42" \
      "gt|id>7" \
      "le|id<=42" \
      "lt|id<99" \
      "bounded|id>7 AND id<=42" \
      "in|id IN (7,42)"
    do
      IFS='|' read -r predname pred <<<"$pred_spec"
      pk_map_check "pkmap_${layout}_${surface}_${predname}" \
        "$from_sql" "$joiner" "$pred"
    done
  done
  rm -f "$DB"
done <<'LAYOUTS'
changed|oldkey INTEGER PRIMARY KEY, id INT|(-100,42),(1,99),(2,42),(100,7)
changed_reordered|id INT, oldkey INTEGER PRIMARY KEY|(-100,42),(1,99),(2,42),(100,7)
same_reordered|id INTEGER PRIMARY KEY, oldkey INT|(-100,42),(1,99),(100,7)
clustered|oldkey INT, id INT, PRIMARY KEY(oldkey,id)|(-100,42),(1,99),(2,42),(100,7)
keyless|oldkey INT, id INT|(-100,42),(1,99),(2,42),(100,7)
LAYOUTS

DB="$DLTEST_TMPDIR/test_hist_pk_missing.db"; rm -f "$DB"
echo "CREATE TABLE t(oldkey INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1),(2);
SELECT dolt_commit('-Am','old');
DROP TABLE t;
CREATE TABLE t(oldkey INT, id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1,42);
SELECT dolt_commit('-Am','new');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "pkmap_missing_at_null_id" \
  "SELECT oldkey,id FROM dolt_at_t('HEAD~1') WHERE id IS NULL ORDER BY oldkey;" \
  "1|
2|" "$DB"
run_test "pkmap_missing_at_eq" \
  "SELECT count(*) FROM dolt_at_t('HEAD~1') WHERE id=42;" "0" "$DB"
run_test "pkmap_missing_history_eq" \
  "SELECT oldkey,id FROM dolt_history_t WHERE id=42;" "1|42" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_schema_pin.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
INSERT INTO t VALUES (1, 10, 20), (2, 30, 40);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t RENAME COLUMN b TO c;
UPDATE t SET c = 21 WHERE id = 1;
SELECT dolt_commit('-Am', 'c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "schema_head_then_old" \
  "SELECT count(*) FROM dolt_history_t('HEAD');
SELECT id || '|' || a || '|' || b || '|' || coalesce(c,'NULL') FROM dolt_history_t('HEAD~1') WHERE id=1;" \
  "4
1|10|20|NULL" "$DB"
run_test_error_match "schema_old_then_head_hides_b" \
  "SELECT b FROM dolt_history_t('HEAD~1') WHERE id=1;
SELECT b FROM dolt_history_t('HEAD') WHERE id=1;" \
  "no such column: b" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_history_rolled_back_table.db"
for mod in dolt_diff_z dolt_history_z dolt_workspace_z dolt_at_z; do
  rm -f "$DB"
  run_test_error_match "${mod}_gone_after_rollback_of_create" \
    "BEGIN; CREATE TABLE z(id INT PRIMARY KEY); SELECT count(*) FROM $mod; ROLLBACK;
SELECT count(*) FROM $mod;" \
    "no such table: $mod" "$DB"
done
rm -f "$DB"
run_test "dropped_table_history_survives" \
  "CREATE TABLE z(id INT PRIMARY KEY); INSERT INTO z VALUES(1); SELECT dolt_commit('-Am','z') IS NOT NULL;
SELECT count(*) FROM dolt_history_z; DROP TABLE z; SELECT dolt_commit('-Am','drop') IS NOT NULL;
SELECT count(*) FROM dolt_history_z; SELECT count(*) FROM dolt_diff_z;" \
  "1
1
1
1
2" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_reachability.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

C1=$(echo "SELECT hash FROM dolt_branches WHERE name='main';" | $DOLTLITE "$DB" 2>&1)
C2=$(echo "SELECT hash FROM dolt_branches WHERE name='feat';" | $DOLTLITE "$DB" 2>&1)

run_test "history_commit_eq_unreachable_from_head" \
  "SELECT count(*) FROM dolt_history_t WHERE commit_hash='$C2';" "0" "$DB"
run_test "history_commit_eq_unreachable_from_start_ref" \
  "SELECT count(*) FROM dolt_history_t('main') WHERE commit_hash='$C2';" "0" "$DB"
run_test "history_commit_eq_reachable_start_ref_head" \
  "SELECT count(*) FROM dolt_history_t('feat') WHERE commit_hash='$C2';" "2" "$DB"
run_test "history_commit_eq_reachable_start_ref_ancestor" \
  "SELECT count(*) FROM dolt_history_t('feat') WHERE commit_hash='$C1';" "1" "$DB"
run_test_error_match "history_commit_eq_bad_start_ref" \
  "SELECT count(*) FROM dolt_history_t('nonexistent_ref') WHERE commit_hash='$C2';" \
  "ref not found: nonexistent_ref" "$DB"
run_test_error_match "history_invalid_commit_eq_bad_start_ref" \
  "SELECT count(*) FROM dolt_history_t('nonexistent_ref') WHERE commit_hash='notahash';" \
  "ref not found: nonexistent_ref" "$DB"
run_test_error_match "history_commit_eq_null_start_ref" \
  "SELECT count(*) FROM dolt_history_t(NULL) WHERE commit_hash='$C2';" \
  "invalid argument: NULL" "$DB"
run_test_error_match "history_commit_eq_nul_start_ref" \
  "SELECT count(*) FROM dolt_history_t('main' || char(0) || 'x') WHERE commit_hash='$C2';" \
  "contains a NUL byte" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_lateral_start_ref.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_checkout('main');
CREATE TABLE refs(r TEXT);
INSERT INTO refs VALUES('main'),('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

C2=$(echo "SELECT hash FROM dolt_branches WHERE name='feat';" | $DOLTLITE "$DB" 2>&1)

run_test "history_lateral_join" \
  "SELECT r.r, h.id FROM refs r JOIN dolt_history_t(r.r) h ORDER BY r.r, h.id;" \
  "feat|1
feat|1
feat|2
main|1" "$DB"
run_test "history_lateral_reordered_join" \
  "SELECT r.r, h.id FROM dolt_history_t(r.r) h JOIN refs r ORDER BY r.r, h.id;" \
  "feat|1
feat|1
feat|2
main|1" "$DB"
run_test "history_lateral_pk_eq" \
  "SELECT r.r, h.id FROM refs r JOIN dolt_history_t(r.r) h WHERE h.id=1 ORDER BY r.r;" \
  "feat|1
feat|1
main|1" "$DB"
run_test "history_lateral_reordered_pk_eq" \
  "SELECT r.r, h.id FROM dolt_history_t(r.r) h JOIN refs r WHERE h.id=1 ORDER BY r.r;" \
  "feat|1
feat|1
main|1" "$DB"
run_test "history_lateral_commit_eq" \
  "SELECT r.r, h.id FROM dolt_history_t(r.r) h JOIN refs r WHERE h.commit_hash='$C2' ORDER BY r.r, h.id;" \
  "feat|1
feat|2" "$DB"
run_test "history_lateral_correlated_subquery" \
  "SELECT r.r, (SELECT count(*) FROM dolt_history_t(r.r)) FROM refs r ORDER BY r.r;" \
  "feat|3
main|1" "$DB"
rm -f "$DB"

DB="$DLTEST_TMPDIR/test_hist_pk_pushdown_ref_err.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'a'), (2, 'b');
CREATE TABLE w(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO w VALUES (1, 'a'), (2, 'b');
CREATE TABLE wc(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO wc VALUES (1, 2, 'a');
SELECT dolt_commit('-Am', 'c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "history_rowid_bad_ref_empty_pk_range" \
  "SELECT * FROM dolt_history_t('no_such_ref') WHERE id > 10 AND id < 5;" \
  "ref not found: no_such_ref" "$DB"
run_test_error_match "history_rowid_null_ref_empty_pk_range" \
  "SELECT * FROM dolt_history_t(NULL) WHERE id > 10 AND id < 5;" \
  "invalid argument: NULL" "$DB"
run_test_error_match "history_rowid_bad_ref_null_pk_eq" \
  "SELECT * FROM dolt_history_t('no_such_ref') WHERE id = NULL;" \
  "ref not found: no_such_ref" "$DB"
run_test_error_match "history_rowid_null_ref_null_pk_eq" \
  "SELECT * FROM dolt_history_t(NULL) WHERE id = NULL;" \
  "invalid argument: NULL" "$DB"
run_test_error_match "history_rowid_bad_ref_null_pk_gt" \
  "SELECT * FROM dolt_history_t('no_such_ref') WHERE id > NULL;" \
  "ref not found: no_such_ref" "$DB"
run_test_error_match "history_rowid_bad_ref_type_mismatch_pk" \
  "SELECT * FROM dolt_history_t('no_such_ref') WHERE id = 'bad';" \
  "ref not found: no_such_ref" "$DB"
run_test_error_match "history_rowid_bad_ref_null_pk_and_bad_commit" \
  "SELECT * FROM dolt_history_t('no_such_ref') WHERE id = NULL AND commit_hash = 'notahash';" \
  "ref not found: no_such_ref" "$DB"

run_test_error_match "history_wor_bad_ref_null_pk" \
  "SELECT * FROM dolt_history_w('no_such_ref') WHERE k = NULL;" \
  "ref not found: no_such_ref" "$DB"
run_test_error_match "history_wor_null_ref_null_pk" \
  "SELECT * FROM dolt_history_w(NULL) WHERE k = NULL;" \
  "invalid argument: NULL" "$DB"
run_test_error_match "history_wor_bad_ref_empty_range" \
  "SELECT * FROM dolt_history_w('no_such_ref') WHERE k > 10 AND k < 5;" \
  "ref not found: no_such_ref" "$DB"
run_test_error_match "history_wor_null_ref_empty_range" \
  "SELECT * FROM dolt_history_w(NULL) WHERE k > 10 AND k < 5;" \
  "invalid argument: NULL" "$DB"
run_test_error_match "history_wor_composite_bad_ref_null_pk" \
  "SELECT * FROM dolt_history_wc('no_such_ref') WHERE a = 1 AND b = NULL;" \
  "ref not found: no_such_ref" "$DB"
run_test_error_match "history_wor_composite_null_ref_null_pk" \
  "SELECT * FROM dolt_history_wc(NULL) WHERE a = 1 AND b = NULL;" \
  "invalid argument: NULL" "$DB"
run_test_error_match "history_wor_bad_ref_null_pk_and_bad_commit" \
  "SELECT * FROM dolt_history_w('no_such_ref') WHERE k = NULL AND commit_hash = 'notahash';" \
  "ref not found: no_such_ref" "$DB"

dltest_finish
