#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite dolt_at() Point-in-Time Query Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_at_basic.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
INSERT INTO t VALUES(3,'c');
SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "basic_c1" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 2));" \
  "1" "$DB"

run_test "basic_c2" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "2" "$DB"

run_test "basic_c3" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "3" "$DB"

run_test "basic_commit_ref_hash" \
  "SELECT commit_ref FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1)) LIMIT 1;" \
  "$(echo "SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1;" | $DOLTLITE "$DB" 2>/dev/null)" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_quoted.db"; rm -f "$DB"
echo "CREATE TABLE \"odd\"\"name\"(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO \"odd\"\"name\" VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "quoted_name_count" \
  "SELECT count(*) FROM \"dolt_at_odd\"\"name\"( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "1" "$DB"

run_test "quoted_name_value" \
  "SELECT v FROM \"dolt_at_odd\"\"name\"( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "a" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_rowid.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(10,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(20,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "rowid_c1_10" \
  "SELECT id FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "10" "$DB"

run_test "rowid_c2_count" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_branch.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat_row');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main_row');
SELECT dolt_commit('-A','-m','main');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "branch_feat" "SELECT count(*) FROM dolt_at_t( 'feat');" "2" "$DB"

run_test "branch_main" "SELECT count(*) FROM dolt_at_t( 'main');" "2" "$DB"

run_test "branch_commit_ref_name" \
  "SELECT commit_ref FROM dolt_at_t( 'feat') LIMIT 1;" "feat" "$DB"

run_test "branch_feat_has2" \
  "SELECT count(*) FROM dolt_at_t( 'feat') WHERE id=2;" "1" "$DB"
run_test "branch_feat_no3" \
  "SELECT count(*) FROM dolt_at_t( 'feat') WHERE id=3;" "0" "$DB"
run_test "branch_main_has3" \
  "SELECT count(*) FROM dolt_at_t( 'main') WHERE id=3;" "1" "$DB"
run_test "branch_main_no2" \
  "SELECT count(*) FROM dolt_at_t( 'main') WHERE id=2;" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_tag.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v1');
SELECT dolt_commit('-A','-m','release 1');
SELECT dolt_tag('v1.0');
INSERT INTO t VALUES(2,'v2');
SELECT dolt_commit('-A','-m','release 2');
SELECT dolt_tag('v2.0');
INSERT INTO t VALUES(3,'v3');
SELECT dolt_commit('-A','-m','release 3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "tag_v1" "SELECT count(*) FROM dolt_at_t( 'v1.0');" "1" "$DB"
run_test "tag_v2" "SELECT count(*) FROM dolt_at_t( 'v2.0');" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_parents.db"; rm -f "$DB"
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

run_test "parent_first_ref" "SELECT count(*) FROM dolt_at_t( 'HEAD^1');" "2" "$DB"
run_test "parent_second_ref" "SELECT count(*) FROM dolt_at_t( 'HEAD^2');" "2" "$DB"
run_test "parent_first_has_main_row" "SELECT count(*) FROM dolt_at_t( 'HEAD^1') WHERE id=3;" "1" "$DB"
run_test "parent_second_has_feat_row" "SELECT count(*) FROM dolt_at_t( 'HEAD^2') WHERE id=2;" "1" "$DB"

HASH=$(echo "SELECT dolt_hashof('HEAD^2');" | $DOLTLITE "$DB" 2>&1)
run_test "parent_second_hash" "SELECT count(*) FROM dolt_at_t( '$HASH');" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_branch_from_tag.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v1');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'v2');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_tag('v1.0','HEAD~1');
SELECT dolt_branch('from_tag','v1.0');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "branch_from_tag_reopen_at_head" "SELECT count(*) FROM dolt_at_t( 'HEAD');" "1" "$DB/from_tag"
run_test "branch_from_tag_reopen_at_main" "SELECT count(*) FROM dolt_at_t( 'main');" "2" "$DB/from_tag"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_update.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'original');
SELECT dolt_commit('-A','-m','c1');
UPDATE t SET v='changed' WHERE id=1;
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "update_c1_count" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "1" "$DB"
run_test "update_c2_count" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "1" "$DB"

run_test_match "update_diff_vals" \
  "SELECT CASE WHEN a.v != b.v THEN 'different' ELSE 'same' END FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1)) a, dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1)) b WHERE a.id=b.id;" \
  "different" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_delete.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c1');
DELETE FROM t WHERE id=2;
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "delete_c1" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "2" "$DB"
run_test "delete_c2" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_notable.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "notable" \
  "SELECT count(*) FROM dolt_at_nonexistent( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "no such table" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_noref.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "noref" \
  "SELECT count(*) FROM dolt_at_t( 'nonexistent_branch');" \
  "ref not found" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_multi.db"; rm -f "$DB"
echo "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE orders(id INTEGER PRIMARY KEY, item TEXT);
INSERT INTO users VALUES(1,'Alice');
INSERT INTO orders VALUES(1,'Widget');
INSERT INTO orders VALUES(2,'Gadget');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

HASH=$(echo "SELECT commit_hash FROM dolt_log LIMIT 1;" | $DOLTLITE "$DB" 2>&1)

run_test "multi_users" "SELECT count(*) FROM dolt_at_users( '$HASH');" "1" "$DB"
run_test "multi_orders" "SELECT count(*) FROM dolt_at_orders( '$HASH');" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_persist.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "persist_c1" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "1" "$DB"
run_test "persist_c2" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_late.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','c1');
CREATE TABLE t2(id INTEGER PRIMARY KEY);
INSERT INTO t2 VALUES(1);
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_error_match "late_no_t2" \
  "SELECT count(*) FROM dolt_at_t2( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "table not found: t2 at" "$DB"

run_test "late_has_t2" \
  "SELECT count(*) FROM dolt_at_t2( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "1" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_tag('before_merge');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main');
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "merge_before" "SELECT count(*) FROM dolt_at_t( 'before_merge');" "1" "$DB"

run_test "merge_feat" "SELECT count(*) FROM dolt_at_t( 'feat');" "2" "$DB"

run_test "merge_head" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "3" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_gc.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "gc_c1" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "1" "$DB"
run_test "gc_c2" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_compare.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'old');
INSERT INTO t VALUES(2,'old');
SELECT dolt_commit('-A','-m','c1');
UPDATE t SET v='new' WHERE id=1;
INSERT INTO t VALUES(3,'added');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "compare_current" "SELECT count(*) FROM t;" "3" "$DB"

run_test "compare_old" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_at_empty.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','empty');
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','with data');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "empty_at_c1" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1));" \
  "0" "$DB"
run_test "empty_at_c2" \
  "SELECT count(*) FROM dolt_at_t( (SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "1" "$DB"

rm -f "$DB"

# Historical root with a different key shape must render values and still apply pushed-down PK filters.
DB="$DLTEST_TMPDIR/test_at_keyshape.db"; rm -f "$DB"
echo "CREATE TABLE s(a TEXT PRIMARY KEY, b TEXT) WITHOUT ROWID;
INSERT INTO s VALUES('x','one'),('y','two');
SELECT dolt_commit('-Am','v1');
SELECT dolt_tag('oldtag');
DROP TABLE s;
CREATE TABLE s(a INTEGER PRIMARY KEY, b TEXT);
INSERT INTO s VALUES(1,'one'),(2,'two'),(7,'seven');
SELECT dolt_commit('-Am','v2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "keyshape_values_render" \
  "SELECT a, b FROM dolt_at_s WHERE commit_ref='oldtag' ORDER BY a;" \
  "x|one
y|two" "$DB"
run_test "keyshape_eq_filters" \
  "SELECT count(*) FROM dolt_at_s WHERE commit_ref='oldtag' AND a=7;" \
  "0" "$DB"
run_test "keyshape_eq_matches_text" \
  "SELECT b FROM dolt_at_s WHERE commit_ref='oldtag' AND a='y';" \
  "two" "$DB"
run_test "keyshape_current_seek_intact" \
  "SELECT b FROM dolt_at_s WHERE commit_ref='HEAD' AND a=7;" \
  "seven" "$DB"
run_test "keyshape_upper_bound_scans_all" \
  "SELECT count(*) FROM dolt_at_s WHERE commit_ref='oldtag' AND a<'z';" \
  "2" "$DB"

rm -f "$DB"


DBA="$DLTEST_TMPDIR/test_at_namemap.db"; rm -f "$DBA"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'BEE','CEE');
SELECT dolt_commit('-Am','base');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','drop_b');" | $DOLTLITE "$DBA" > /dev/null 2>&1

run_test "at_namemap_old_commit" \
  "SELECT a || '=' || c FROM dolt_at_t WHERE commit_ref='HEAD~1';" \
  "1=CEE" "$DBA"

rm -f "$DBA"

DBWS="$DLTEST_TMPDIR/test_at_working_staged.db"; rm -f "$DBWS"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'h1'),(2,'h2'),(3,'h3');
SELECT dolt_commit('-Am','base');
UPDATE t SET v='s' || id;
SELECT dolt_add('t');
UPDATE t SET v='w' || id;" | $DOLTLITE "$DBWS" > /dev/null 2>&1

run_test "at_working_staged_head_rows" \
  "SELECT group_concat(id || ':' || v, ',') FROM (
    SELECT id, v FROM dolt_at_t('HEAD') ORDER BY id);" \
  "1:h1,2:h2,3:h3" "$DBWS"

run_test "at_working_staged_staged_rows" \
  "SELECT group_concat(id || ':' || v, ',') FROM (
    SELECT id, v FROM dolt_at_t('STAGED') ORDER BY id);" \
  "1:s1,2:s2,3:s3" "$DBWS"

run_test "at_working_staged_working_rows" \
  "SELECT group_concat(id || ':' || v, ',') FROM (
    SELECT id, v FROM dolt_at_t('WORKING') ORDER BY id);" \
  "1:w1,2:w2,3:w3" "$DBWS"

run_test "at_working_staged_case_insensitive" \
  "SELECT v FROM dolt_at_t('staged') WHERE id=1;
SELECT v FROM dolt_at_t('working') WHERE id=1;" \
  "s1
w1" "$DBWS"

run_test "at_working_staged_pk_pushdown" \
  "SELECT group_concat(id || ':' || v, ',') FROM (
    SELECT id, v FROM dolt_at_t('STAGED') WHERE id>=2 ORDER BY id);
SELECT group_concat(id || ':' || v, ',') FROM (
    SELECT id, v FROM dolt_at_t('WORKING') WHERE id<3 ORDER BY id);" \
  "2:s2,3:s3
1:w1,2:w2" "$DBWS"

run_test "at_working_staged_ref_labels" \
  "SELECT DISTINCT commit_ref FROM dolt_at_t('STAGED');
SELECT DISTINCT commit_ref FROM dolt_at_t('WORKING');" \
  "STAGED
WORKING" "$DBWS"

run_test "at_working_sees_transaction_and_preserves_rollback" \
  "BEGIN;
UPDATE t SET v='txn' WHERE id=1;
SELECT v FROM dolt_at_t('WORKING') WHERE id=1;
ROLLBACK;
SELECT v FROM t WHERE id=1;" \
  "txn
w1" "$DBWS"

rm -f "$DBWS"

DBWSS="$DLTEST_TMPDIR/test_at_working_staged_schema.db"; rm -f "$DBWSS"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, keep TEXT, dropped TEXT);
INSERT INTO t VALUES(1,'base','old');
SELECT dolt_commit('-Am','base');
ALTER TABLE t ADD COLUMN staged_col TEXT;
UPDATE t SET staged_col='staged';
SELECT dolt_add('t');
ALTER TABLE t DROP COLUMN dropped;
ALTER TABLE t ADD COLUMN working_col TEXT;
UPDATE t SET working_col='working';" | $DOLTLITE "$DBWSS" > /dev/null 2>&1

run_test "at_staged_with_working_schema_change" \
  "SELECT id || '|' || keep || '|' || coalesce(staged_col,'NULL') || '|' ||
          coalesce(working_col,'NULL') FROM dolt_at_t('STAGED');" \
  "1|base|staged|NULL" "$DBWSS"

run_test "at_working_with_working_schema_change" \
  "SELECT id || '|' || keep || '|' || coalesce(staged_col,'NULL') || '|' ||
          coalesce(working_col,'NULL') FROM dolt_at_t('WORKING');" \
  "1|base|staged|working" "$DBWSS"

rm -f "$DBWSS"

# Integers stored while the column was INT stay integers after it becomes REAL.
DBRA="$DLTEST_TMPDIR/test_at_real_affinity.db"; rm -f "$DBRA"
$DOLTLITE "$DBRA" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, n INT);
INSERT INTO t VALUES(1, 9007199254740993),(2, -9007199254740993),(3, 2);
SELECT dolt_commit('-Am','c1');
CREATE TABLE t2(id INTEGER PRIMARY KEY, n REAL);
INSERT INTO t2 SELECT id, n FROM t;
DROP TABLE t;
ALTER TABLE t2 RENAME TO t;
SELECT dolt_commit('-Am','c2');
SQL
run_test "at_old_int_keeps_exact_integer" \
  "SELECT id || ':' || typeof(n) || ':' || CAST(n AS TEXT) FROM dolt_at_t('HEAD~1') ORDER BY id;" \
  "1:integer:9007199254740993
2:integer:-9007199254740993
3:integer:2" "$DBRA"
run_test "at_new_real_row_is_real" \
  "SELECT id || ':' || typeof(n) || ':' || CAST(n AS TEXT) FROM dolt_at_t('HEAD') ORDER BY id;" \
  "1:real:9007199254740992.0
2:real:-9007199254740992.0
3:real:2.0" "$DBRA"
run_test "history_old_int_keeps_exact_integer" \
  "SELECT id || ':' || typeof(n) || ':' || CAST(n AS TEXT) FROM dolt_history_t WHERE commit_hash=(SELECT commit_hash FROM dolt_log WHERE message='c1') ORDER BY id;" \
  "1:integer:9007199254740993
2:integer:-9007199254740993
3:integer:2" "$DBRA"
run_test "history_new_real_row_is_real" \
  "SELECT id || ':' || typeof(n) || ':' || CAST(n AS TEXT) FROM dolt_history_t WHERE commit_hash=(SELECT commit_hash FROM dolt_log WHERE message='c2') ORDER BY id;" \
  "1:real:9007199254740992.0
2:real:-9007199254740992.0
3:real:2.0" "$DBRA"
run_test "diff_from_keeps_exact_integer" \
  "SELECT typeof(from_n) || ':' || CAST(from_n AS TEXT) || ':' || typeof(to_n) || ':' || CAST(to_n AS TEXT) FROM dolt_diff_t('HEAD~1','HEAD') WHERE from_id=1;" \
  "integer:9007199254740993:real:9007199254740992.0" "$DBRA"
rm -f "$DBRA"

# A column that was always REAL still comes back as a real.
DBRR="$DLTEST_TMPDIR/test_at_real_always.db"; rm -f "$DBRR"
$DOLTLITE "$DBRR" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, n REAL);
INSERT INTO t VALUES(1, 2),(2, 1.5),(3, 9007199254740993);
SELECT dolt_commit('-Am','c1');
SQL
run_test "at_always_real_stays_real" \
  "SELECT id || ':' || typeof(n) || ':' || CAST(n AS TEXT) FROM dolt_at_t('HEAD') ORDER BY id;" \
  "1:real:2.0
2:real:1.5
3:real:9007199254740992.0" "$DBRR"
run_test "history_always_real_stays_real" \
  "SELECT id || ':' || typeof(n) || ':' || CAST(n AS TEXT) FROM dolt_history_t ORDER BY id;" \
  "1:real:2.0
2:real:1.5
3:real:9007199254740992.0" "$DBRR"
rm -f "$DBRR"

# A branch name is the tip. Dirty rows stay on WORKING.
DBBR="$DLTEST_TMPDIR/test_at_branch_tip.db"; rm -f "$DBBR"
$DOLTLITE "$DBBR" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
INSERT INTO t VALUES(2,2);
SELECT dolt_checkout('main');
UPDATE t SET v=9 WHERE id=1;
SQL
run_test "at_feature_is_tip" \
  "SELECT id || '|' || v FROM dolt_at_t('feature') ORDER BY id;" \
  "1|1" "$DBBR"
run_test "at_main_is_tip_while_dirty" \
  "SELECT id || '|' || v FROM dolt_at_t('main') ORDER BY id;" \
  "1|1" "$DBBR"
run_test "at_head_matches_branch_tip" \
  "SELECT id || '|' || v FROM dolt_at_t('HEAD') ORDER BY id;" \
  "1|1" "$DBBR"
run_test "at_working_sees_dirty_main" \
  "SELECT id || '|' || v FROM dolt_at_t('WORKING') ORDER BY id;" \
  "1|9" "$DBBR"
run_test "at_feature_connection_table_is_dirty" \
  "SELECT id || '|' || v FROM t ORDER BY id;" \
  "1|1
2|2" "$DBBR/feature"
run_test "at_feature_connection_branch_is_tip" \
  "SELECT id || '|' || v FROM dolt_at_t('feature') ORDER BY id;" \
  "1|1" "$DBBR/feature"
run_test "at_feature_connection_working_is_dirty" \
  "SELECT id || '|' || v FROM dolt_at_t('WORKING') ORDER BY id;" \
  "1|1
2|2" "$DBBR/feature"
rm -f "$DBBR"

# The tip's columns, not the current branch's uncommitted schema.
DBSC="$DLTEST_TMPDIR/test_at_branch_schema.db"; rm -f "$DBSC"
$DOLTLITE "$DBSC" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
ALTER TABLE t ADD COLUMN extra TEXT;
UPDATE t SET extra='feat' WHERE id=1;
SELECT dolt_commit('-Am','feature schema');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN working_extra TEXT;
SQL
run_test "at_feature_tip_has_committed_column" \
  "SELECT id || '|' || v || '|' || extra FROM dolt_at_t('feature');" \
  "1|base|feat" "$DBSC"
run_test_error_match "at_feature_tip_hides_working_column" \
  "SELECT working_extra FROM dolt_at_t('feature');" \
  "no such column: working_extra" "$DBSC"
run_test "at_working_has_uncommitted_column" \
  "SELECT id || '|' || v || '|' || coalesce(working_extra,'NULL') FROM dolt_at_t('WORKING');" \
  "1|base|NULL" "$DBSC"
run_test_error_match "at_working_hides_other_branch_column" \
  "SELECT extra FROM dolt_at_t('WORKING');" \
  "no such column: extra" "$DBSC"
run_test_error_match "at_head_hides_other_branch_column" \
  "SELECT extra FROM dolt_at_t('HEAD');" \
  "no such column: extra" "$DBSC"
rm -f "$DBSC"

# One connection, two refs whose column sets differ. The first reference
# must not pin the eponymous schema for the second.
DBPIN="$DLTEST_TMPDIR/test_at_schema_pin.db"; rm -f "$DBPIN"
$DOLTLITE "$DBPIN" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1, 10, 20, 30);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t DROP COLUMN a;
UPDATE t SET b=21 WHERE id=1;
SELECT dolt_commit('-Am', 'c2');
SQL
run_test "at_drop_head_then_old" \
  "SELECT id || '|' || b || '|' || c FROM dolt_at_t('HEAD');
SELECT id || '|' || a || '|' || b || '|' || c FROM dolt_at_t('HEAD~1');" \
  "1|21|30
1|10|20|30" "$DBPIN"
run_test "at_drop_old_then_head" \
  "SELECT id || '|' || a || '|' || b || '|' || c FROM dolt_at_t('HEAD~1');
SELECT id || '|' || b || '|' || c FROM dolt_at_t('HEAD');" \
  "1|10|20|30
1|21|30" "$DBPIN"
run_test_error_match "at_drop_old_then_head_hides_a" \
  "SELECT b FROM dolt_at_t('HEAD~1');
SELECT a FROM dolt_at_t('HEAD');" \
  "no such column: a" "$DBPIN"
rm -f "$DBPIN"

DBREN="$DLTEST_TMPDIR/test_at_schema_rename.db"; rm -f "$DBREN"
$DOLTLITE "$DBREN" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
INSERT INTO t VALUES (1, 10, 20), (2, 30, 40);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t RENAME COLUMN b TO c;
UPDATE t SET c = 21 WHERE id = 1;
SELECT dolt_commit('-Am', 'c2');
SQL
run_test "at_rename_head_then_old" \
  "SELECT id || '|' || a || '|' || c FROM dolt_at_t('HEAD') ORDER BY id;
SELECT id || '|' || a || '|' || b || '|' || coalesce(c,'NULL') FROM dolt_at_t('HEAD~1') ORDER BY id;" \
  "1|10|21
2|30|40
1|10|20|NULL
2|30|40|NULL" "$DBREN"
run_test "at_rename_old_then_head" \
  "SELECT id || '|' || a || '|' || b || '|' || coalesce(c,'NULL') FROM dolt_at_t('HEAD~1') ORDER BY id;
SELECT id || '|' || a || '|' || c FROM dolt_at_t('HEAD') ORDER BY id;" \
  "1|10|20|NULL
2|30|40|NULL
1|10|21
2|30|40" "$DBREN"
run_test_error_match "at_rename_old_then_head_hides_b" \
  "SELECT b FROM dolt_at_t('HEAD~1');
SELECT b FROM dolt_at_t('HEAD');" \
  "no such column: b" "$DBREN"
run_test "at_working_column_after_head" \
  "SELECT id || '|' || a || '|' || c FROM dolt_at_t('HEAD') ORDER BY id;
ALTER TABLE t ADD COLUMN z INT;
SELECT id || '|' || coalesce(z,'NULL') FROM dolt_at_t('WORKING') ORDER BY id;" \
  "1|10|21
2|30|40
1|NULL
2|NULL" "$DBREN"
rm -f "$DBREN"

DBMISS="$DLTEST_TMPDIR/test_at_schema_absent.db"; rm -f "$DBMISS"
$DOLTLITE "$DBMISS" > /dev/null 2>&1 <<'SQL'
CREATE TABLE u(a INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c0');
CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
INSERT INTO t VALUES(1,'x');
SELECT dolt_commit('-Am','c1');
ALTER TABLE t RENAME TO t2;
SELECT dolt_commit('-Am','c2');
SQL
run_test_error_match "at_absent_after_present_ref" \
  "SELECT a FROM dolt_at_t('HEAD~1');
SELECT a FROM dolt_at_t('HEAD~2');" \
  "table not found: t at HEAD~2" "$DBMISS"
rm -f "$DBMISS"

DBPK="$DLTEST_TMPDIR/test_at_schema_pk_change.db"; rm -f "$DBPK"
$DOLTLITE "$DBPK" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(id INT, v TEXT);
INSERT INTO t VALUES (1, 'a'), (1, 'b'), (NULL, 'c');
SELECT dolt_commit('-Am', 'c1');
DROP TABLE t;
CREATE TABLE t(id INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES (1, 'x'), (2, 'y');
SELECT dolt_commit('-Am', 'c2');
CREATE TABLE u(k INT, v TEXT);
INSERT INTO u VALUES (1, 'a');
SQL
run_test "at_pk_head_then_old_null_filter" \
  "SELECT count(*) FROM dolt_at_t('HEAD');
SELECT coalesce(id, 'NULL') || '|' || v FROM dolt_at_t('HEAD~1') WHERE id IS NULL;" \
  "2
NULL|c" "$DBPK"
run_test "at_pk_head_then_old_right_join_dups" \
  "SELECT count(*) FROM dolt_at_t('HEAD');
SELECT coalesce(u.k, 'NULL') || '|' || coalesce(o.id, 'NULL') || '|' || o.v
FROM u RIGHT JOIN dolt_at_t('HEAD~1') o ON u.k = o.id AND u.v = o.v
ORDER BY o.id, o.v;" \
  "2
NULL|NULL|c
1|1|a
NULL|1|b" "$DBPK"
run_test "at_pk_old_then_head_right_join" \
  "SELECT count(*) FROM dolt_at_t('HEAD~1');
SELECT coalesce(u.k, 'NULL') || '|' || h.id || '|' || h.v
FROM u RIGHT JOIN dolt_at_t('HEAD') h ON u.k = h.id
ORDER BY h.id;" \
  "3
1|1|x
NULL|2|y" "$DBPK"
rm -f "$DBPK"

DBCPK="$DLTEST_TMPDIR/test_at_schema_pk_col_change.db"; rm -f "$DBCPK"
$DOLTLITE "$DBCPK" > /dev/null 2>&1 <<'SQL'
CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a)) WITHOUT ROWID;
INSERT INTO t VALUES (1, 10, 'old1'), (2, 10, 'old2'), (3, NULL, 'old3');
SELECT dolt_commit('-Am', 'c1');
DROP TABLE t;
CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(b)) WITHOUT ROWID;
INSERT INTO t VALUES (10, 1, 'new1'), (10, 2, 'new2');
SELECT dolt_commit('-Am', 'c2');
CREATE TABLE u(k INT, v TEXT);
INSERT INTO u VALUES (10, 'old1');
SQL
run_test "at_without_rowid_pk_col_change_same_session" \
  "SELECT count(*) FROM dolt_at_t('HEAD');
SELECT a || '|' || coalesce(b, 'NULL') || '|' || v FROM dolt_at_t('HEAD~1') WHERE b IS NULL;
SELECT coalesce(u.k, 'NULL') || '|' || o.a || '|' || coalesce(o.b, 'NULL') || '|' || o.v
FROM u RIGHT JOIN dolt_at_t('HEAD~1') o ON u.k = o.b AND u.v = o.v
ORDER BY o.a;" \
  "2
3|NULL|old3
10|1|10|old1
NULL|2|10|old2
NULL|3|NULL|old3" "$DBCPK"
rm -f "$DBCPK"

DBPKE="$DLTEST_TMPDIR/test_at_pk_pushdown_ref_err.db"; rm -f "$DBPKE"
$DOLTLITE "$DBPKE" > /dev/null 2>&1 <<'SQL'
CREATE TABLE u(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'c0');
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'a'), (2, 'b');
CREATE TABLE w(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO w VALUES (1, 'a'), (2, 'b');
CREATE TABLE wc(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO wc VALUES (1, 2, 'a');
SELECT dolt_commit('-Am', 'c1');
SQL

run_test_error_match "at_rowid_bad_ref_empty_pk_range" \
  "SELECT * FROM dolt_at_t('no_such_ref') WHERE id > 10 AND id < 5;" \
  "ref not found: no_such_ref" "$DBPKE"
run_test_error_match "at_rowid_null_ref_empty_pk_range" \
  "SELECT * FROM dolt_at_t(NULL) WHERE id > 10 AND id < 5;" \
  "invalid argument: NULL" "$DBPKE"
run_test_error_match "at_rowid_bad_ref_null_pk_eq" \
  "SELECT * FROM dolt_at_t('no_such_ref') WHERE id = NULL;" \
  "ref not found: no_such_ref" "$DBPKE"
run_test_error_match "at_rowid_null_ref_null_pk_eq" \
  "SELECT * FROM dolt_at_t(NULL) WHERE id = NULL;" \
  "invalid argument: NULL" "$DBPKE"
run_test_error_match "at_rowid_bad_ref_null_pk_gt" \
  "SELECT * FROM dolt_at_t('no_such_ref') WHERE id > NULL;" \
  "ref not found: no_such_ref" "$DBPKE"
run_test_error_match "at_rowid_bad_ref_type_mismatch_pk" \
  "SELECT * FROM dolt_at_t('no_such_ref') WHERE id = 'bad';" \
  "ref not found: no_such_ref" "$DBPKE"
run_test_error_match "at_rowid_missing_table_null_pk" \
  "SELECT * FROM dolt_at_t('HEAD~1') WHERE id = NULL;" \
  "table not found: t at HEAD~1" "$DBPKE"
run_test_error_match "at_rowid_missing_table_empty_range" \
  "SELECT * FROM dolt_at_t('HEAD~1') WHERE id > 10 AND id < 5;" \
  "table not found: t at HEAD~1" "$DBPKE"

run_test_error_match "at_wor_bad_ref_null_pk" \
  "SELECT * FROM dolt_at_w('no_such_ref') WHERE k = NULL;" \
  "ref not found: no_such_ref" "$DBPKE"
run_test_error_match "at_wor_null_ref_null_pk" \
  "SELECT * FROM dolt_at_w(NULL) WHERE k = NULL;" \
  "invalid argument: NULL" "$DBPKE"
run_test_error_match "at_wor_bad_ref_empty_range" \
  "SELECT * FROM dolt_at_w('no_such_ref') WHERE k > 10 AND k < 5;" \
  "ref not found: no_such_ref" "$DBPKE"
run_test_error_match "at_wor_null_ref_empty_range" \
  "SELECT * FROM dolt_at_w(NULL) WHERE k > 10 AND k < 5;" \
  "invalid argument: NULL" "$DBPKE"
run_test_error_match "at_wor_composite_bad_ref_null_pk" \
  "SELECT * FROM dolt_at_wc('no_such_ref') WHERE a = 1 AND b = NULL;" \
  "ref not found: no_such_ref" "$DBPKE"
run_test_error_match "at_wor_composite_null_ref_null_pk" \
  "SELECT * FROM dolt_at_wc(NULL) WHERE a = 1 AND b = NULL;" \
  "invalid argument: NULL" "$DBPKE"
run_test_error_match "at_wor_missing_table_null_pk" \
  "SELECT * FROM dolt_at_w('HEAD~1') WHERE k = NULL;" \
  "table not found: w at HEAD~1" "$DBPKE"
rm -f "$DBPKE"

DBJOIN="$DLTEST_TMPDIR/test_at_join_order.db"; rm -f "$DBJOIN"
$DOLTLITE "$DBJOIN" <<'SQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'one');
SELECT dolt_commit('-Am', 'c1');
SELECT dolt_tag('c1');
INSERT INTO t VALUES (2, 'two');
SELECT dolt_commit('-Am', 'c2');
SELECT dolt_tag('c2');
CREATE TABLE refs(r TEXT);
INSERT INTO refs VALUES ('c1'), ('c2');
CREATE TABLE pad(x INT);
INSERT INTO pad VALUES (1);
SQL

run_test "at_join_valid_outer_refs" \
  "SELECT refs.r, a.id, a.v FROM refs JOIN dolt_at_t(refs.r) a ORDER BY refs.r, a.id;" \
  "c1|1|one
c2|1|one
c2|2|two" "$DBJOIN"

run_test "at_join_reordered_inner_refs" \
  "SELECT refs.r, a.id, a.v FROM dolt_at_t(refs.r) a JOIN refs ORDER BY refs.r, a.id;" \
  "c1|1|one
c2|1|one
c2|2|two" "$DBJOIN"

run_test "at_join_reordered_pk_eq" \
  "SELECT refs.r, a.id, a.v FROM dolt_at_t(refs.r) a JOIN refs WHERE a.id = 2 ORDER BY refs.r, a.id;" \
  "c2|2|two" "$DBJOIN"

run_test "at_join_reordered_multi_table" \
  "SELECT r1.r, a.id, a.v FROM dolt_at_t(r1.r) a, refs r1, pad p1, pad p2, pad p3 ORDER BY r1.r, a.id;" \
  "c1|1|one
c2|1|one
c2|2|two" "$DBJOIN"

run_test "at_join_correlated_subquery" \
  "SELECT refs.r, (SELECT count(*) FROM dolt_at_t(refs.r)) FROM refs ORDER BY refs.r;" \
  "c1|1
c2|2" "$DBJOIN"

run_test "at_cross_join_usable_and_unusable_ref" \
  "SELECT refs.r, a.id, a.v FROM dolt_at_t('c1') a CROSS JOIN refs WHERE a.commit_ref = refs.r ORDER BY a.id;" \
  "c1|1|one" "$DBJOIN"

rm -f "$DBJOIN"

DBADDFLT="$DLTEST_TMPDIR/test_at_add_col_default.db"; rm -f "$DBADDFLT"
$DOLTLITE "$DBADDFLT" <<'SQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, v INT GENERATED ALWAYS AS (a * 2) VIRTUAL);
INSERT INTO t(id, a) VALUES (1, 5);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t ADD COLUMN b INT NOT NULL DEFAULT 10;
SELECT dolt_commit('-Am', 'c2');
INSERT INTO t(id, a, b) VALUES (2, 7, 20);
UPDATE t SET a = 6 WHERE id = 1;
SELECT dolt_commit('-Am', 'c3');
SQL

run_test "at_virtual_add_not_null_default_c2" \
  "SELECT id, a, v, b FROM dolt_at_t('HEAD~1') ORDER BY id;" \
  "1|5|10|10" "$DBADDFLT"

run_test "at_virtual_add_not_null_default_head" \
  "SELECT id, a, v, b FROM dolt_at_t('HEAD') ORDER BY id;" \
  "1|6|12|10
2|7|14|20" "$DBADDFLT"

run_test "history_virtual_add_not_null_default" \
  "SELECT h.id, h.a, h.v, coalesce(h.b, 'NULL'), l.message
     FROM dolt_history_t h JOIN dolt_log l ON l.commit_hash = h.commit_hash
    ORDER BY l.message, h.id;" \
  "1|5|10|NULL|c1
1|5|10|10|c2
1|6|12|10|c3
2|7|14|20|c3" "$DBADDFLT"

run_test "diff_add_not_null_default_from_side" \
  "SELECT from_id, from_a, from_b, to_id, to_a, to_b, diff_type
     FROM dolt_diff_t('HEAD~1', 'HEAD')
    ORDER BY coalesce(to_id, from_id);" \
  "1|5|10|1|6|10|modified
|||2|7|20|added" "$DBADDFLT"

DBADDFLT2="$DLTEST_TMPDIR/test_at_add_col_default_types.db"; rm -f "$DBADDFLT2"
$DOLTLITE "$DBADDFLT2" <<'SQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t(id, a) VALUES (1, 5);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t ADD COLUMN b INT NOT NULL DEFAULT 10;
ALTER TABLE t ADD COLUMN s TEXT NOT NULL DEFAULT 'hi';
ALTER TABLE t ADD COLUMN r REAL NOT NULL DEFAULT 3;
ALTER TABLE t ADD COLUMN bl BLOB NOT NULL DEFAULT x'beef';
ALTER TABLE t ADD COLUMN v INT GENERATED ALWAYS AS (a + b) VIRTUAL;
SELECT dolt_commit('-Am', 'c2');
UPDATE t SET a = 8 WHERE id = 1;
SELECT dolt_commit('-Am', 'c3');
SQL

run_test "at_virtual_refs_added_default_types" \
  "SELECT id, a, b, s, r, typeof(r), hex(bl), v FROM dolt_at_t('HEAD~1');" \
  "1|5|10|hi|3.0|real|BEEF|15" "$DBADDFLT2"

run_test "history_virtual_refs_added_default_types" \
  "SELECT h.id, h.a, coalesce(h.b, 'NULL'), coalesce(h.s, 'NULL'), coalesce(h.v, 'NULL'), l.message
     FROM dolt_history_t h JOIN dolt_log l ON l.commit_hash = h.commit_hash
    ORDER BY l.message;" \
  "1|5|NULL|NULL|NULL|c1
1|5|10|hi|15|c2
1|8|10|hi|18|c3" "$DBADDFLT2"

run_test "diff_added_default_types_from_side" \
  "SELECT from_a, from_b, from_s, from_r, typeof(from_r), hex(from_bl), to_a, to_b, to_s
     FROM dolt_diff_t('HEAD~1', 'HEAD');" \
  "5|10|hi|3.0|real|BEEF|8|10|hi" "$DBADDFLT2"

DBADDFLT3="$DLTEST_TMPDIR/test_at_add_col_default_wor.db"; rm -f "$DBADDFLT3"
$DOLTLITE "$DBADDFLT3" <<'SQL' >/dev/null
CREATE TABLE w(k TEXT PRIMARY KEY, a INT, v INT GENERATED ALWAYS AS (a * 3) VIRTUAL) WITHOUT ROWID;
INSERT INTO w(k, a) VALUES ('x', 4);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE w ADD COLUMN b INT NOT NULL DEFAULT 9;
SELECT dolt_commit('-Am', 'c2');
SQL

run_test "at_wor_virtual_add_not_null_default" \
  "SELECT k, a, v, b FROM dolt_at_w('HEAD');" \
  "x|4|12|9" "$DBADDFLT3"

dltest_finish
