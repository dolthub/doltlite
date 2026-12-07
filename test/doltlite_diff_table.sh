#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite dolt_diff_<table> Audit Log Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_dt_basic.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'Alice');
INSERT INTO t VALUES(2,'Bob');
SELECT dolt_commit('-A','-m','initial');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "basic_count" "SELECT count(*) FROM dolt_diff_t;" "2" "$DB"
run_test_match "basic_type" "SELECT diff_type FROM dolt_diff_t LIMIT 1;" "added" "$DB"
run_test_match "basic_rowid" "SELECT to_id FROM dolt_diff_t WHERE to_v IS NOT NULL;" "^1$" "$DB"
run_test_match "basic_to_commit" "SELECT length(to_commit) FROM dolt_diff_t LIMIT 1;" "40" "$DB"
run_test_match "basic_to_date" "SELECT to_commit_date FROM dolt_diff_t LIMIT 1;" "^[0-9]" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_multi.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
UPDATE t SET v='A' WHERE id=1;
SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "multi_count" "SELECT count(*) FROM dolt_diff_t;" "3" "$DB"

run_test_match "multi_has_added" "SELECT count(*) FROM dolt_diff_t WHERE diff_type='added';" "^2$" "$DB"
run_test_match "multi_has_modified" "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" "^1$" "$DB"

run_test "multi_commits" "SELECT count(DISTINCT to_commit) FROM dolt_diff_t;" "3" "$DB"
run_test "multi_to_commit_count" "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2');" "1" "$DB"
run_test "multi_to_commit_row" "SELECT diff_type || ':' || coalesce(to_id, from_id) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2');" "added:2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_context.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "ctx_to_hash" "SELECT to_commit FROM dolt_diff_t LIMIT 1;" "^[0-9a-f]{40}$" "$DB"
run_test_match "ctx_from_hash" "SELECT from_commit FROM dolt_diff_t WHERE diff_type='added' ;" "^[0-9a-f]{40}$" "$DB"

run_test_match "ctx_to_date" "SELECT to_commit_date FROM dolt_diff_t LIMIT 1;" "^[0-9]{4}-" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_persist.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "persist_count" "SELECT count(*) FROM dolt_diff_t;" "2" "$DB"
run_test_match "persist_type" "SELECT diff_type FROM dolt_diff_t WHERE to_v IS NOT NULL;" "added" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_tables.db"; rm -f "$DB"
echo "CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT);
CREATE TABLE orders(id INTEGER PRIMARY KEY, item TEXT);
INSERT INTO users VALUES(1,'Alice');
INSERT INTO orders VALUES(1,'Widget');
INSERT INTO orders VALUES(2,'Gadget');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "tables_users" "SELECT count(*) FROM dolt_diff_users;" "1" "$DB"
run_test "tables_orders" "SELECT count(*) FROM dolt_diff_orders;" "2" "$DB"

echo "INSERT INTO users VALUES(2,'Bob');
SELECT dolt_commit('-A','-m','add bob');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "tables_users_after" "SELECT count(*) FROM dolt_diff_users;" "2" "$DB"
run_test "tables_orders_after" "SELECT count(*) FROM dolt_diff_orders;" "2" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_merge.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-A','-m','feat add');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main');
SELECT dolt_commit('-A','-m','main add');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "merge_count" "SELECT count(*) FROM dolt_diff_t;" "^[3-9]" "$DB"
run_test_match "merge_has_merge_commit" "SELECT count(DISTINCT to_commit) FROM dolt_diff_t;" "^[3-9]" "$DB"
run_test "merge_to_commit_eq_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1);" \
  "2" "$DB"
run_test "merge_to_commit_eq_matches_plus" \
  "SELECT (SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1)) = (SELECT count(*) FROM dolt_diff_t WHERE +to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "1" "$DB"
run_test "merge_to_commit_head_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1);" \
  "2" "$DB"
run_test "merge_to_commit_distinct_parents" \
  "SELECT count(DISTINCT from_commit) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1);" \
  "2" "$DB"
run_test "merge_to_commit_head_ids" \
  "SELECT group_concat(coalesce(to_id, from_id), ',') FROM (SELECT to_id, from_id FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1) ORDER BY coalesce(to_id, from_id));" \
  "2,3" "$DB"

rm -f "$DB"

# Two-parent merge whose parents each change a different row: the to_commit
# EQ pushdown must emit both parent pairs, matching the unconstrained scan.
DBMTC="$DLTEST_TMPDIR/test_dt_merge_to_commit.db"; rm -f "$DBMTC"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(100,'a'),(200,'b');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('side');
UPDATE t SET v='main' WHERE k=100;
SELECT dolt_commit('-Am','mainc');
SELECT dolt_checkout('side');
UPDATE t SET v='side' WHERE k=200;
SELECT dolt_commit('-Am','sidec');
SELECT dolt_checkout('main');
SELECT dolt_merge('side');" | $DOLTLITE "$DBMTC" > /dev/null 2>&1

run_test "merge_to_commit_both_rows" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1);" \
  "2" "$DBMTC"
run_test "merge_to_commit_both_keys" \
  "SELECT group_concat(coalesce(to_k, from_k), ',') FROM (SELECT to_k, from_k FROM dolt_diff_t WHERE to_commit=dolt_hashof('HEAD') ORDER BY coalesce(to_k, from_k));" \
  "100,200" "$DBMTC"
run_test "merge_to_commit_plus_agrees" \
  "SELECT (SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1)) = (SELECT count(*) FROM dolt_diff_t WHERE +to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1));" \
  "1" "$DBMTC"

rm -f "$DBMTC"

DB="$DLTEST_TMPDIR/test_dt_cp.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat_val');
SELECT dolt_commit('-A','-m','feat add');
SELECT dolt_checkout('main');
SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "cp_count" "SELECT count(*) FROM dolt_diff_t;" "^[2-9]" "$DB"
run_test_match "cp_has_row2" "SELECT count(*) FROM dolt_diff_t WHERE to_v IS NOT NULL;" "^[1-9]" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_revert.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
INSERT INTO t VALUES(2,'to_revert');
SELECT dolt_commit('-A','-m','add row 2');
SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "revert_count" "SELECT count(*) FROM dolt_diff_t;" "^[3-9]" "$DB"
run_test_match "revert_has_removed" "SELECT count(*) FROM dolt_diff_t WHERE diff_type='removed';" "^[1-9]" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_empty.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','empty table');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "empty_count" "SELECT count(*) FROM dolt_diff_t;" "0" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_history.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v0');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

for i in $(seq 1 9); do
  echo "UPDATE t SET v='v$i' WHERE id=1;
SELECT dolt_commit('-A','-m','update $i');" | $DOLTLITE "$DB" > /dev/null 2>&1
done

run_test "history_count" "SELECT count(*) FROM dolt_diff_t;" "10" "$DB"
run_test "history_added" "SELECT count(*) FROM dolt_diff_t WHERE diff_type='added';" "1" "$DB"
run_test "history_modified" "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" "9" "$DB"
run_test "history_commits" "SELECT count(DISTINCT to_commit) FROM dolt_diff_t;" "10" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_unchanged.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'keep');
INSERT INTO u VALUES(1,'u0');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

for i in $(seq 1 25); do
  echo "UPDATE u SET v='u$i' WHERE id=1;
SELECT dolt_commit('-A','-m','u$i');" | $DOLTLITE "$DB" > /dev/null 2>&1
done

run_test "unchanged_table_diff_count" "SELECT count(*) FROM dolt_diff_t;" "1" "$DB"
run_test "unchanged_table_diff_type" "SELECT diff_type FROM dolt_diff_t;" "added" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_quoted.db"; rm -f "$DB"
cat <<'EOF' | $DOLTLITE "$DB" > /dev/null 2>&1
CREATE TABLE "odd""name"(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO "odd""name" VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');
EOF

run_test "quoted_diff_count" 'SELECT count(*) FROM "dolt_diff_odd""name";' "1" "$DB"
run_test_match "quoted_diff_type" 'SELECT diff_type FROM "dolt_diff_odd""name";' "added" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_newt.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init t');
CREATE TABLE t2(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO t2 VALUES(1,'x');
SELECT dolt_commit('-A','-m','add t2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "newt_t2_count" "SELECT count(*) FROM dolt_diff_t2;" "1" "$DB"
run_test "newt_t2_type" "SELECT diff_type FROM dolt_diff_t2;" "added" "$DB"

rm -f "$DB"

DB="$DLTEST_TMPDIR/test_dt_vals.db"; rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'hello');
SELECT dolt_commit('-A','-m','c1');
UPDATE t SET v='world' WHERE id=1;
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "vals_add_from" "SELECT typeof(from_v) FROM dolt_diff_t WHERE diff_type='added';" "null" "$DB"
run_test_match "vals_add_to" "SELECT typeof(to_v) FROM dolt_diff_t WHERE diff_type='added';" "text" "$DB"

run_test_match "vals_mod_from" "SELECT typeof(from_v) FROM dolt_diff_t WHERE diff_type='modified';" "text" "$DB"
run_test_match "vals_mod_to" "SELECT typeof(to_v) FROM dolt_diff_t WHERE diff_type='modified';" "text" "$DB"

rm -f "$DB"

# Recreate across key shapes pairs nothing; a raw-key collision is remove+add.
DBS="$DLTEST_TMPDIR/test_dt_shape.db"; rm -f "$DBS"
echo "CREATE TABLE t(pk TEXT PRIMARY KEY, v INTEGER) WITHOUT ROWID;
INSERT INTO t VALUES('AAAAA', 1);
SELECT dolt_commit('-Am','c1');
DROP TABLE t;
CREATE TABLE t(pk INTEGER PRIMARY KEY, v INTEGER);
INSERT INTO t VALUES(-5385951930834944000, 2);
SELECT dolt_commit('-Am','c2');" | $DOLTLITE "$DBS" > /dev/null 2>&1

run_test "shape_from_pk_text" \
  "SELECT from_pk || '=' || from_v FROM dolt_diff_t WHERE diff_type='removed' AND to_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2');" \
  "AAAAA=1" "$DBS"
run_test "shape_to_pk_int" \
  "SELECT to_pk || '=' || to_v FROM dolt_diff_t WHERE diff_type='added' AND to_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2');" \
  "-5385951930834944000=2" "$DBS"
run_test "shape_no_modified_pairing" \
  "SELECT count(*) FROM dolt_diff_t WHERE diff_type='modified';" \
  "0" "$DBS"
rm -f "$DBS"


# Historical sides render by column name at that commit, not current positions.
DBN="$DLTEST_TMPDIR/test_dt_namemap.db"; rm -f "$DBN"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'BEE','CEE');
SELECT dolt_commit('-Am','base');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am','drop_b');" | $DOLTLITE "$DBN" > /dev/null 2>&1

run_test "namemap_from_after_drop" \
  "SELECT from_a || '=' || from_c FROM dolt_diff_t WHERE diff_type='modified';" \
  "1=CEE" "$DBN"
run_test "namemap_to_at_old_commit" \
  "SELECT to_a || '=' || to_c FROM dolt_diff_t WHERE diff_type='added';" \
  "1=CEE" "$DBN"

# A NULL dropped from the middle of a record was stored. Every such row is
# modified, not only the rows whose dropped cell held a value.
DBNULL="$DLTEST_TMPDIR/test_dt_dropnull.db"; rm -f "$DBNULL"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, c INT);
INSERT INTO t VALUES (1, 10, NULL, 7), (2, 10, 5, 7), (3, 10, NULL, 8);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am', 'dropb');" | $DOLTLITE "$DBNULL" > /dev/null 2>&1

run_test "drop_mixed_null_rows" \
  "SELECT group_concat(from_id || ':' || from_a || ':' || from_c || ':' || to_c || ':' || diff_type, ',') FROM (SELECT from_id, from_a, from_c, to_c, diff_type FROM dolt_diff_t('HEAD~1','HEAD') ORDER BY from_id);" \
  "1:10:7:7:modified,2:10:7:7:modified,3:10:8:8:modified" "$DBNULL"
run_test "drop_mixed_null_stat" \
  "SELECT rows_unmodified || '|' || rows_modified || '|' || cells_deleted FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "0|3|3" "$DBNULL"

# A trailing NULL was never stored. Dropping that column leaves the row
# unmodified, while a stored value in the same column does not.
DBTAIL="$DLTEST_TMPDIR/test_dt_droptail.db"; rm -f "$DBTAIL"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT);
INSERT INTO t VALUES (1, 10, NULL), (2, 10, 5), (3, 10, NULL);
SELECT dolt_commit('-Am', 'c1');
ALTER TABLE t DROP COLUMN b;
SELECT dolt_commit('-Am', 'dropb');" | $DOLTLITE "$DBTAIL" > /dev/null 2>&1

run_test "drop_trailing_null_rows" \
  "SELECT group_concat(from_id || ':' || diff_type, ',') FROM (SELECT from_id, diff_type FROM dolt_diff_t('HEAD~1','HEAD') ORDER BY from_id);" \
  "2:modified" "$DBTAIL"
run_test "drop_trailing_null_stat" \
  "SELECT rows_unmodified || '|' || rows_modified || '|' || cells_deleted FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "2|1|3" "$DBTAIL"

# Re-adding a dropped column moves it to the declared end.
DBR="$DLTEST_TMPDIR/test_dt_readd.db"; rm -f "$DBR"
echo "CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT, c TEXT);
INSERT INTO t VALUES(1,'BEE','CEE');
SELECT dolt_commit('-Am','base');
ALTER TABLE t DROP COLUMN b;
ALTER TABLE t ADD COLUMN b TEXT;
UPDATE t SET b='NEWBEE';
SELECT dolt_commit('-Am','moved_b');" | $DOLTLITE "$DBR" > /dev/null 2>&1

run_test "namemap_moved_col_from" \
  "SELECT from_b || '/' || from_c FROM dolt_diff_t WHERE diff_type='modified';" \
  "BEE/CEE" "$DBR"
run_test "namemap_moved_col_to" \
  "SELECT to_b || '/' || to_c FROM dolt_diff_t WHERE diff_type='modified';" \
  "NEWBEE/CEE" "$DBR"

# Decode each side's key with that side's PK definition.
DBK="$DLTEST_TMPDIR/test_dt_pkswap.db"; rm -f "$DBK"
echo "CREATE TABLE t(a TEXT, b TEXT, PRIMARY KEY(a,b)) WITHOUT ROWID;
INSERT INTO t VALUES('k1','k2');
SELECT dolt_commit('-Am','base');
DROP TABLE t;
CREATE TABLE t(b TEXT, a TEXT, PRIMARY KEY(b,a)) WITHOUT ROWID;
INSERT INTO t VALUES('k2','k1');
SELECT dolt_commit('-Am','swap');" | $DOLTLITE "$DBK" > /dev/null 2>&1

run_test "namemap_pkswap_from" \
  "SELECT from_a || '/' || from_b FROM dolt_diff_t WHERE diff_type='removed';" \
  "k1/k2" "$DBK"

rm -f "$DBN" "$DBR" "$DBK" "$DBNULL" "$DBTAIL"
# Unreachable to_commit is empty; +to_commit must agree with the unfiltered scan.
DBG="$DLTEST_TMPDIR/test_dt_ancgate.db"; rm -f "$DBG"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');" | $DOLTLITE "$DBG" > /dev/null 2>&1
echo "INSERT INTO t VALUES(2,'feat-only');
SELECT dolt_commit('-Am','feat_commit');" | $DOLTLITE "$DBG/feat" > /dev/null 2>&1

run_test "ancestry_gate_foreign_commit" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log('feat') LIMIT 1);" \
  "0" "$DBG"
run_test "ancestry_gate_subset_of_full_scan" \
  "SELECT (SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log('feat') LIMIT 1)) = (SELECT count(*) FROM dolt_diff_t WHERE +to_commit=(SELECT commit_hash FROM dolt_log('feat') LIMIT 1));" \
  "1" "$DBG"
run_test "ancestry_gate_reachable_commit" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log LIMIT 1);" \
  "1" "$DBG"

rm -f "$DBG"


# STORED generated columns occupy a record slot; VIRTUAL ones do not.
DBG1="$DLTEST_TMPDIR/test_dt_gencol.db"; rm -f "$DBG1"
echo "CREATE TABLE g(a INTEGER PRIMARY KEY, b TEXT, gs TEXT GENERATED ALWAYS AS (b||'S') STORED, gv TEXT AS (b||'V') VIRTUAL, c TEXT);
INSERT INTO g(a,b,c) VALUES(1,'x','c1');
SELECT dolt_commit('-Am','base','--date','2020-01-01T00:00:00');
UPDATE g SET c='c2';
SELECT dolt_commit('-am','upd','--date','2020-01-02T00:00:00');" | $DOLTLITE "$DBG1" > /dev/null 2>&1

run_test "gencol_diff_sides" \
  "SELECT to_gs || '/' || from_gs || '/' || ifnull(to_gv,'~') || '/' || ifnull(from_gv,'~') || '/' || to_c || '/' || from_c FROM dolt_diff_g WHERE diff_type='modified';" \
  "xS/xS/xV/xV/c2/c1" "$DBG1"
run_test "gencol_live_matches_diff" "SELECT c FROM g;" "c2" "$DBG1"
run_test "gencol_history" \
  "SELECT group_concat(gs || ':' || gv, ',') FROM (SELECT gs, gv FROM dolt_history_g ORDER BY commit_date);" \
  "xS:xV,xS:xV" "$DBG1"
run_test "gencol_at" \
  "SELECT gs || ':' || gv FROM dolt_at_g WHERE commit_ref='HEAD~1';" \
  "xS:xV" "$DBG1"

# Clustered layout puts keys first, generated included.
DBG2="$DLTEST_TMPDIR/test_dt_gencol_wr.db"; rm -f "$DBG2"
echo "CREATE TABLE w(k TEXT, b TEXT, gs TEXT GENERATED ALWAYS AS (b||'S') STORED, c TEXT, PRIMARY KEY(k)) WITHOUT ROWID;
INSERT INTO w(k,b,c) VALUES('k1','x','c1');
SELECT dolt_commit('-Am','base','--date','2020-01-01T00:00:00');
UPDATE w SET c='c2';
SELECT dolt_commit('-am','upd','--date','2020-01-02T00:00:00');" | $DOLTLITE "$DBG2" > /dev/null 2>&1

run_test "gencol_clustered_diff_sides" \
  "SELECT to_gs || '/' || from_gs || '/' || to_c || '/' || from_c FROM dolt_diff_w WHERE diff_type='modified';" \
  "xS/xS/c2/c1" "$DBG2"
run_test "gencol_clustered_history" \
  "SELECT group_concat(gs, ',') FROM (SELECT gs FROM dolt_history_w ORDER BY commit_date);" \
  "xS,xS" "$DBG2"

DBG3="$DLTEST_TMPDIR/test_dt_gencol_nlpk.db"; rm -f "$DBG3"
echo "CREATE TABLE z(a TEXT, k TEXT PRIMARY KEY, gs TEXT GENERATED ALWAYS AS (a||'S') STORED, c TEXT) WITHOUT ROWID;
INSERT INTO z(a,k,c) VALUES('av','k1','c1');
SELECT dolt_commit('-Am','base');
UPDATE z SET c='c2';
SELECT dolt_commit('-am','upd');" | $DOLTLITE "$DBG3" > /dev/null 2>&1

run_test "gencol_nonleading_pk_diff" \
  "SELECT to_gs || '/' || from_gs || '/' || to_a || '/' || to_c FROM dolt_diff_z WHERE diff_type='modified';" \
  "avS/avS/av/c2" "$DBG3"

rm -f "$DBG1" "$DBG2" "$DBG3"

# Readers name STORED generated columns and return the stored value.
# Patch DML stays executable, so it does not assign s.
DBGS="$DLTEST_TMPDIR/test_dt_gencol_stored.db"; rm -f "$DBGS"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT,
               s INT GENERATED ALWAYS AS (a+2) STORED, b INT);
INSERT INTO t(pk,a,b) VALUES (1,10,7);
SELECT dolt_commit('-Am','base','--date','2020-01-01T00:00:00');
UPDATE t SET a=11 WHERE pk=1;
SELECT dolt_commit('-am','upd','--date','2020-01-02T00:00:00');" | $DOLTLITE "$DBGS" > /dev/null 2>&1

run_test "gencol_stored_diff" \
  "SELECT to_pk||','||to_a||','||to_s||','||to_b||','||from_a||','||from_s||','||from_b FROM dolt_diff_t WHERE diff_type='modified';" \
  "1,11,13,7,10,12,7" "$DBGS"
run_test "gencol_stored_stat" \
  "SELECT rows_modified||','||cells_modified||','||old_cell_count||','||new_cell_count FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "1,2,4,4" "$DBGS"
run_test "gencol_stored_history" \
  "SELECT group_concat(pk||','||a||','||s||','||b,'|') FROM (SELECT pk,a,s,b FROM dolt_history_t ORDER BY commit_date, pk);" \
  "1,10,12,7|1,11,13,7" "$DBGS"
run_test "gencol_stored_history_type" \
  "SELECT typeof(s) FROM dolt_history_t WHERE a=10;" \
  "integer" "$DBGS"
run_test "gencol_stored_at" \
  "SELECT pk||','||a||','||s||','||b FROM dolt_at_t WHERE commit_ref='HEAD~1';" \
  "1,10,12,7" "$DBGS"
run_test "gencol_stored_patch" \
  "SELECT statement FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type='data';" \
  "UPDATE \"t\" SET \"a\"=11 WHERE \"pk\"=1;" "$DBGS"
run_test "gencol_stored_violations_column" \
  "SELECT count(*) FROM dolt_constraint_violations_t WHERE s IS NOT NULL;" \
  "0" "$DBGS"
run_test_lastline "gencol_stored_patch_applies" \
  "SELECT dolt_reset('--hard','HEAD~1');
UPDATE \"t\" SET \"a\"=11 WHERE \"pk\"=1;
SELECT pk||','||a||','||s||','||b FROM t;" \
  "1,11,13,7" "$DBGS"

DBGW="$DLTEST_TMPDIR/test_dt_gencol_ws_stored.db"; rm -f "$DBGW"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT,
               s INT GENERATED ALWAYS AS (a+2) STORED, b INT);
INSERT INTO t(pk,a,b) VALUES (1,10,7);
SELECT dolt_commit('-Am','base');
UPDATE t SET a=11 WHERE pk=1;" | $DOLTLITE "$DBGW" > /dev/null 2>&1

run_test "gencol_stored_workspace" \
  "SELECT to_a||','||to_s||','||to_b||','||from_a||','||from_s||','||from_b FROM dolt_workspace_t WHERE diff_type='modified';" \
  "11,13,7,10,12,7" "$DBGW"

# VIRTUAL columns are named. Workspace leaves the cells null.
# Diff, history, and AS OF compute the expression from that commit's schema.
DBGV="$DLTEST_TMPDIR/test_dt_gencol_virt.db"; rm -f "$DBGV"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT,
               s INT GENERATED ALWAYS AS (a+2) VIRTUAL, b INT);
INSERT INTO t(pk,a,b) VALUES (1,10,7);
SELECT dolt_commit('-Am','base','--date','2020-01-01T00:00:00');
UPDATE t SET a=11 WHERE pk=1;
SELECT dolt_commit('-am','upd','--date','2020-01-02T00:00:00');" | $DOLTLITE "$DBGV" > /dev/null 2>&1

run_test "gencol_virtual_diff" \
  "SELECT to_a||','||ifnull(to_s,'~')||','||from_a||','||ifnull(from_s,'~') FROM dolt_diff_t WHERE diff_type='modified';" \
  "11,13,10,12" "$DBGV"
run_test "gencol_virtual_stat" \
  "SELECT rows_modified||','||cells_modified||','||old_cell_count||','||new_cell_count FROM dolt_diff_stat('HEAD~1','HEAD','t');" \
  "1,1,4,4" "$DBGV"
run_test "gencol_virtual_history" \
  "SELECT group_concat(pk||','||a||','||s||','||b,'|') FROM (SELECT pk,a,s,b FROM dolt_history_t ORDER BY commit_date, pk);" \
  "1,10,12,7|1,11,13,7" "$DBGV"
run_test "gencol_virtual_at" \
  "SELECT a||','||s FROM dolt_at_t WHERE commit_ref='HEAD~1';" \
  "10,12" "$DBGV"

DBGWV="$DLTEST_TMPDIR/test_dt_gencol_ws_virt.db"; rm -f "$DBGWV"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT,
               s INT GENERATED ALWAYS AS (a+2) VIRTUAL, b INT);
INSERT INTO t(pk,a,b) VALUES (1,10,7);
SELECT dolt_commit('-Am','base');
UPDATE t SET a=11 WHERE pk=1;" | $DOLTLITE "$DBGWV" > /dev/null 2>&1

run_test "gencol_virtual_workspace" \
  "SELECT to_a||','||ifnull(to_s,'~')||','||from_a||','||ifnull(from_s,'~') FROM dolt_workspace_t WHERE diff_type='modified';" \
  "11,13,10,12" "$DBGWV"

# Rebuilding a STORED expression changes the stored value, so the diff is data.
DBGE="$DLTEST_TMPDIR/test_dt_gencol_expr.db"; rm -f "$DBGE"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT, b INT,
               s INT GENERATED ALWAYS AS (a+b) STORED);
INSERT INTO t(pk,a,b) VALUES (1,2,3),(2,4,5);
SELECT dolt_commit('-Am','base','--date','2020-01-01T00:00:00');
CREATE TABLE t2(pk INT PRIMARY KEY, a INT, b INT,
                s INT GENERATED ALWAYS AS (a*b) STORED);
INSERT INTO t2(pk,a,b) SELECT pk,a,b FROM t;
DROP TABLE t;
ALTER TABLE t2 RENAME TO t;
SELECT dolt_commit('-Am','expr','--date','2020-01-02T00:00:00');" | $DOLTLITE "$DBGE" > /dev/null 2>&1

run_test "gencol_expr_summary" \
  "SELECT diff_type||','||data_change||','||schema_change FROM dolt_diff_summary('HEAD~1','HEAD') WHERE to_table_name='t';" \
  "modified,1,1" "$DBGE"
run_test "gencol_expr_history" \
  "SELECT group_concat(s,',') FROM (SELECT s FROM dolt_history_t ORDER BY commit_date, pk);" \
  "5,9,6,20" "$DBGE"
run_test "gencol_expr_diff" \
  "SELECT group_concat(to_s||'/'||from_s,'|') FROM (SELECT to_pk, to_s, from_s FROM dolt_diff_t WHERE diff_type='modified' ORDER BY to_pk);" \
  "6/5|20/9" "$DBGE"
run_test "gencol_expr_patch_omits_generated" \
  "SELECT count(*) FROM dolt_patch('HEAD~1','HEAD') WHERE diff_type='data' AND statement LIKE '%\"s\"%';" \
  "0" "$DBGE"

# A VIRTUAL expression rewrite is schema-only. History still shows each commit's value.
DBGVE="$DLTEST_TMPDIR/test_dt_gencol_vexpr.db"; rm -f "$DBGVE"
echo "CREATE TABLE t(pk INT PRIMARY KEY, a INT,
               s INT GENERATED ALWAYS AS (a+1) VIRTUAL);
INSERT INTO t(pk,a) VALUES (1,4);
SELECT dolt_commit('-Am','base','--date','2020-01-01T00:00:00');
CREATE TABLE t2(pk INT PRIMARY KEY, a INT,
                s INT GENERATED ALWAYS AS (a*10) VIRTUAL);
INSERT INTO t2(pk,a) SELECT pk,a FROM t;
DROP TABLE t;
ALTER TABLE t2 RENAME TO t;
SELECT dolt_commit('-Am','expr','--date','2020-01-02T00:00:00');" | $DOLTLITE "$DBGVE" > /dev/null 2>&1

run_test "gencol_vexpr_summary" \
  "SELECT data_change||','||schema_change FROM dolt_diff_summary('HEAD~1','HEAD') WHERE to_table_name='t';" \
  "0,1" "$DBGVE"
run_test "gencol_vexpr_history" \
  "SELECT group_concat(s,',') FROM (SELECT s FROM dolt_history_t ORDER BY commit_date);" \
  "5,40" "$DBGVE"
run_test "gencol_vexpr_at" \
  "SELECT s FROM dolt_at_t WHERE commit_ref='HEAD~1';" \
  "5" "$DBGVE"
run_test "gencol_vexpr_diff" \
  "SELECT ifnull(from_s,'~')||','||ifnull(to_s,'~') FROM dolt_diff_t WHERE diff_type='added';" \
  "~,5" "$DBGVE"

# A later virtual column may read an earlier stored or virtual column.
DBGC="$DLTEST_TMPDIR/test_dt_gencol_chain.db"; rm -f "$DBGC"
echo "CREATE TABLE t(pk INTEGER PRIMARY KEY, a INT,
               gs INT GENERATED ALWAYS AS (a+2) STORED,
               v INT GENERATED ALWAYS AS (gs+1) VIRTUAL,
               w INT GENERATED ALWAYS AS (v+1) VIRTUAL);
INSERT INTO t(pk,a) VALUES (1,10);
SELECT dolt_commit('-Am','base','--date','2020-01-01T00:00:00');
UPDATE t SET a=11 WHERE pk=1;
SELECT dolt_commit('-am','upd','--date','2020-01-02T00:00:00');" | $DOLTLITE "$DBGC" > /dev/null 2>&1

run_test "gencol_chain_history" \
  "SELECT group_concat(a||','||gs||','||v||','||w,'|') FROM (SELECT a,gs,v,w FROM dolt_history_t ORDER BY commit_date);" \
  "10,12,13,14|11,13,14,15" "$DBGC"
run_test "gencol_chain_diff" \
  "SELECT to_gs||'/'||from_gs||'/'||ifnull(to_v,'~')||'/'||ifnull(from_v,'~')||'/'||ifnull(to_w,'~')||'/'||ifnull(from_w,'~') FROM dolt_diff_t WHERE diff_type='modified';" \
  "13/12/14/13/15/14" "$DBGC"
run_test "gencol_chain_at" \
  "SELECT gs||','||v||','||w FROM dolt_at_t WHERE commit_ref='HEAD~1';" \
  "12,13,14" "$DBGC"

rm -f "$DBGS" "$DBGW" "$DBGV" "$DBGWV" "$DBGE" "$DBGVE" "$DBGC"

DBRS="$DLTEST_TMPDIR/test_dt_revspec.db"; rm -f "$DBRS"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-A','-m','c1');
UPDATE t SET v='A' WHERE id=1;
SELECT dolt_commit('-A','-m','c2');
UPDATE t SET v='B' WHERE id=2;
SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DBRS" > /dev/null 2>&1

run_test "revspec_from_to_adjacent" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit='HEAD~1' AND to_commit='HEAD';" \
  "0" "$DBRS"
run_test "revspec_from_to_nonadjacent_slice" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit='HEAD~2' AND to_commit='HEAD';" \
  "0" "$DBRS"
run_test "revspec_to_only" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='HEAD';" \
  "0" "$DBRS"
run_test "revspec_from_only" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit='HEAD~1';" \
  "0" "$DBRS"
run_test "revspec_from_only_row" \
  "SELECT diff_type || ':' || to_v FROM dolt_diff_t WHERE from_commit='HEAD~1';" \
  "" "$DBRS"
run_test "revspec_hash_pair_still_works" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2') AND to_commit=(SELECT commit_hash FROM dolt_log WHERE message='c3');" \
  "1" "$DBRS"
run_test "revspec_tvf_nonadjacent_slice" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~2','HEAD');" \
  "2" "$DBRS"
run_test "revspec_from_hash_only_row" \
  "SELECT diff_type || ':' || to_v FROM dolt_diff_t WHERE from_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2');" \
  "modified:B" "$DBRS"
run_test "revspec_garbage_from_literal_empty" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit='nosuchref' AND to_commit='HEAD';" \
  "0" "$DBRS"
run_test "revspec_garbage_to_literal_empty" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='garbage';" \
  "0" "$DBRS"
run_test "revspec_garbage_from_only_literal_empty" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit='nosuchref';" \
  "0" "$DBRS"
run_test "revspec_invalid_ancestor_from_only_literal_empty" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit='HEAD~99';" \
  "0" "$DBRS"
run_test "revspec_invalid_ancestor_to_only_literal_empty" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='HEAD~99';" \
  "0" "$DBRS"
run_test_error_match "revspec_tvf_garbage_from_rejected" \
  "SELECT count(*) FROM dolt_diff_t('nosuchref','HEAD');" \
  "dolt_diff_t: ref not found: nosuchref" "$DBRS"
run_test_error_match "revspec_tvf_garbage_to_rejected" \
  "SELECT count(*) FROM dolt_diff_t('HEAD','nosuchref');" \
  "dolt_diff_t: ref not found: nosuchref" "$DBRS"
run_test_error_match "revspec_tvf_hash_prefix_rejected" \
  "SELECT count(*) FROM dolt_diff_t('abc123','HEAD');" \
  "dolt_diff_t: ref not found: abc123" "$DBRS"
run_test_error_match "revspec_tvf_invalid_ancestor_rejected" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~99','HEAD');" \
  "dolt_diff_t: invalid ref: HEAD~99" "$DBRS"
run_test_error_match "diff_stat_garbage_ref_descriptive" \
  "SELECT count(*) FROM dolt_diff_stat('nosuchref','HEAD','t');" \
  "dolt_diff_stat: ref not found: nosuchref" "$DBRS"
run_test_error_match "diff_stat_invalid_ancestor_descriptive" \
  "SELECT count(*) FROM dolt_diff_stat('HEAD~99','HEAD','t');" \
  "dolt_diff_stat: invalid ref: HEAD~99" "$DBRS"
run_test "revspec_to_working" \
  "INSERT INTO t VALUES(3,'dirty');
   SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" \
  "1" "$DBRS"
run_test "revspec_from_head_to_working" \
  "SELECT count(*) FROM dolt_diff_t WHERE from_commit='HEAD' AND to_commit='WORKING';" \
  "0" "$DBRS"
run_test "revspec_to_staged" \
  "SELECT dolt_add('t');
   SELECT count(*) FROM dolt_diff_t WHERE to_commit='STAGED';" \
  "0
0" "$DBRS"
run_test "revspec_unconstrained_unchanged" \
  "SELECT count(*) FROM dolt_diff_t;" \
  "5" "$DBRS"
run_test "commit_filters_staged_eq_matches_unary" \
  "SELECT (SELECT count(*) FROM dolt_diff_t WHERE to_commit='STAGED') = (SELECT count(*) FROM dolt_diff_t WHERE +to_commit='STAGED');" \
  "1" "$DBRS"

rm -f "$DBRS"

# Deep multi-level trees: the diff iterator skips shared subtrees, so pin
# sparse edits, contiguous range deletes, and height-mismatched pairs.
DBDEEP="$DLTEST_TMPDIR/test_dt_deep.db"; rm -f "$DBDEEP"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT);
WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<2500)
INSERT INTO t SELECT x, printf('v%05d', x) FROM c;
SELECT dolt_commit('-Am','big');
UPDATE t SET v='edit' WHERE k IN (3, 1250, 2498);
SELECT dolt_commit('-Am','sparse');
DELETE FROM t WHERE k BETWEEN 800 AND 899;
SELECT dolt_commit('-Am','range-del');" | $DOLTLITE "$DBDEEP" > /dev/null 2>&1

run_test "deep_sparse_edit_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='sparse');" \
  "3" "$DBDEEP"
run_test "deep_sparse_edit_rows" \
  "SELECT group_concat(to_k, ',') FROM (SELECT to_k FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='sparse') ORDER BY to_k);" \
  "3,1250,2498" "$DBDEEP"
run_test "deep_range_delete_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='range-del') AND diff_type='removed';" \
  "100" "$DBDEEP"
run_test "deep_range_delete_edges" \
  "SELECT min(from_k) || '-' || max(from_k) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='range-del');" \
  "800-899" "$DBDEEP"
run_test "deep_slice_spans_heights" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~2','HEAD');" \
  "103" "$DBDEEP"

rm -f "$DBDEEP"

DBMIX="$DLTEST_TMPDIR/test_dt_mixheight.db"; rm -f "$DBMIX"
echo "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c');
SELECT dolt_commit('-Am','tiny');
WITH RECURSIVE c(x) AS (VALUES(4) UNION ALL SELECT x+1 FROM c WHERE x<3000)
INSERT INTO t SELECT x, printf('g%05d', x) FROM c;
SELECT dolt_commit('-Am','grown');" | $DOLTLITE "$DBMIX" > /dev/null 2>&1

run_test "mixheight_added_count" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='grown');" \
  "2997" "$DBMIX"
run_test "mixheight_originals_untouched" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='grown') AND to_k <= 3;" \
  "0" "$DBMIX"

rm -f "$DBMIX"

DBLAZY="$DLTEST_TMPDIR/test_dt_lazy.db"; rm -f "$DBLAZY"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(0,'c0');
SELECT dolt_commit('-Am','c0');" | $DOLTLITE "$DBLAZY" > /dev/null 2>&1
i=1
while [ "$i" -le 20 ]; do
  echo "INSERT INTO t VALUES($i,'c$i'); SELECT dolt_commit('-Am','c$i');" \
    | $DOLTLITE "$DBLAZY" > /dev/null 2>&1
  i=$((i+1))
done

run_test "lazy_full_count" \
  "SELECT count(*) FROM dolt_diff_t;" \
  "21" "$DBLAZY"
run_test "lazy_limit_one_count" \
  "SELECT count(*) FROM (SELECT * FROM dolt_diff_t LIMIT 1);" \
  "1" "$DBLAZY"
run_test "lazy_from_commit_c0" \
  "SELECT count(*) FROM dolt_diff_t
     WHERE from_commit=(SELECT commit_hash FROM dolt_log WHERE message='c0');" \
  "1" "$DBLAZY"
run_test "lazy_from_commit_limit" \
  "SELECT count(*) FROM dolt_diff_t
     WHERE from_commit=(SELECT commit_hash FROM dolt_log WHERE message='c0')
     LIMIT 1;" \
  "1" "$DBLAZY"

rm -f "$DBLAZY"

# Value columns carry the source column's affinity and collation.
DBDECL="$DLTEST_TMPDIR/test_diff_table_decl.db"
rm -f "$DBDECL"
dltest_run_sql "CREATE TABLE t(k TEXT COLLATE NOCASE PRIMARY KEY, r REAL);
INSERT INTO t VALUES('a',1),('1',1);
SELECT dolt_commit('-Am','init');
UPDATE t SET r=3;" "$DBDECL" >/dev/null
run_test "decl_real_affinity" \
  "SELECT to_k||'|'||quote(to_r)||'|'||(to_r/2)||'|'||quote(from_r) FROM dolt_diff_t
     WHERE to_commit='WORKING' ORDER BY to_k;" \
  "1|3.0|1.5|1.0
a|3.0|1.5|1.0" "$DBDECL"
run_test "decl_nocase_and_text_affinity" \
  "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING' AND (to_k='A' OR to_k=1);" \
  "2" "$DBDECL"
rm -f "$DBDECL"

DBABS="$DLTEST_TMPDIR/test_diff_table_absent.db"; rm -f "$DBABS"
echo "CREATE TABLE base(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c0');
CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c1');
DROP TABLE t;
SELECT dolt_commit('-Am','c2');
CREATE TABLE t(id INTEGER PRIMARY KEY);" | $DOLTLITE "$DBABS" > /dev/null 2>&1
run_test_error_match "slice_absent_on_both_sides_same_ref" \
  "SELECT count(*) FROM dolt_diff_t('HEAD','HEAD');" \
  "table not found: t" "$DBABS"
run_test_error_match "slice_absent_on_both_sides" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~2','HEAD');" \
  "table not found: t" "$DBABS"
run_test_error_match "range_absent_on_both_sides" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~2..HEAD');" \
  "table not found: t" "$DBABS"
run_test "slice_dropped_table_still_diffs" \
  "SELECT count(*) FROM dolt_diff_t('HEAD~1','HEAD'); SELECT count(*) FROM dolt_diff_t('HEAD','WORKING'); SELECT count(*) FROM dolt_diff_t;" \
  "0
0
0" "$DBABS"
rm -f "$DBABS"

DBROWID="$DLTEST_TMPDIR/test_diff_table_rowid.db"; rm -f "$DBROWID"
dltest_run_sql "CREATE TABLE ti(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO ti VALUES(1,'a'),(2,'b'),(3,'c'),(4,'d');
CREATE TABLE tc(k1 TEXT, k2 INT, v TEXT, PRIMARY KEY(k1, k2)) WITHOUT ROWID;
INSERT INTO tc VALUES('a',1,'x'),('a',2,'y'),('b',1,'z'),('b',2,'w');
SELECT dolt_commit('-Am','c1');
UPDATE ti SET v='B' WHERE id=2;
DELETE FROM ti WHERE id=3;
INSERT INTO ti VALUES(5,'e'),(6,'f');
UPDATE tc SET v='Y' WHERE k1='a' AND k2=2;
DELETE FROM tc WHERE k1='b' AND k2=1;
INSERT INTO tc VALUES('c',1,'u'),('c',2,'v');
SELECT dolt_commit('-Am','c2');" "$DBROWID" >/dev/null
run_test "rowid_distinct_intkey_all" \
  "SELECT count(DISTINCT _rowid_), count(*) FROM dolt_diff_ti;" \
  "8|8" "$DBROWID"
run_test "rowid_distinct_intkey_commit_pair" \
  "SELECT count(DISTINCT _rowid_), count(*) FROM dolt_diff_ti WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2');" \
  "4|4" "$DBROWID"
run_test "rowid_distinct_without_rowid_all" \
  "SELECT count(DISTINCT _rowid_), count(*) FROM dolt_diff_tc;" \
  "8|8" "$DBROWID"
run_test "rowid_distinct_without_rowid_commit_pair" \
  "SELECT count(DISTINCT _rowid_), count(*) FROM dolt_diff_tc WHERE to_commit=(SELECT commit_hash FROM dolt_log WHERE message='c2');" \
  "4|4" "$DBROWID"

dltest_finish
