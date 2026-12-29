#!/bin/bash
# Vtabs have no catalog entry (shadows + storage-free schema row), so by-entry
# catalog rebuilds are blind to them. Check MATCH/bbox, module self-checks,
# and fresh-session agreement after schema replay.
DLTEST_TIMEOUT=20
. "$(dirname "$0")/lib/doltlite_test_common.sh"

FIXTURE="CREATE TABLE docs(id INTEGER PRIMARY KEY, body TEXT);
INSERT INTO docs VALUES(1,'alpha bravo'),(2,'bravo charlie'),(3,'charlie delta');
CREATE VIRTUAL TABLE f5 USING fts5(body);
INSERT INTO f5(rowid, body) SELECT id, body FROM docs;
CREATE VIRTUAL TABLE f5x USING fts5(body, content='docs', content_rowid='id');
INSERT INTO f5x(rowid, body) SELECT id, body FROM docs;
CREATE VIRTUAL TABLE f4 USING fts4(body);
INSERT INTO f4(rowid, body) SELECT id, body FROM docs;
CREATE VIRTUAL TABLE f3 USING fts3(body);
INSERT INTO f3(rowid, body) SELECT id, body FROM docs;
CREATE VIRTUAL TABLE rt USING rtree(id, x1, x2, y1, y2);
INSERT INTO rt VALUES(1, 0,1, 0,1),(2, 2,3, 2,3),(3, 4,5, 4,5);
CREATE TABLE plain(k INTEGER PRIMARY KEY, v TEXT);
INSERT INTO plain VALUES(1,'p');"

MUTATE="INSERT INTO docs VALUES(4,'delta echo');
INSERT INTO f5(rowid, body) VALUES(4,'delta echo');
INSERT INTO f5x(rowid, body) VALUES(4,'delta echo');
INSERT INTO f4(rowid, body) VALUES(4,'delta echo');
INSERT INTO f3(rowid, body) VALUES(4,'delta echo');
UPDATE f5 SET body='alpha zulu' WHERE rowid=1;
UPDATE f4 SET body='alpha zulu' WHERE rowid=1;
UPDATE f3 SET body='alpha zulu' WHERE rowid=1;
DELETE FROM f5 WHERE rowid=2;
DELETE FROM f4 WHERE rowid=2;
DELETE FROM f3 WHERE rowid=2;
INSERT INTO f5(f5) VALUES('optimize');
INSERT INTO rt VALUES(4, 6,7, 6,7);
UPDATE rt SET x1=10, x2=11 WHERE id=1;
DELETE FROM rt WHERE id=2;
UPDATE plain SET v='q' WHERE k=1;"

VERIFY_SQL="SELECT 'ic|'||(SELECT count(*) FROM pragma_integrity_check WHERE integrity_check='ok')||'/'||(SELECT count(*) FROM pragma_integrity_check);
SELECT 'rtck|'||rtreecheck('main','rt');
INSERT INTO f5(f5) VALUES('integrity-check');
INSERT INTO f4(f4) VALUES('integrity-check');
SELECT 'f5|'||coalesce((SELECT group_concat(rowid) FROM (SELECT rowid FROM f5 WHERE f5 MATCH 'delta' ORDER BY rowid)),'-');
SELECT 'f5x|'||coalesce((SELECT group_concat(rowid) FROM (SELECT rowid FROM f5x WHERE f5x MATCH 'delta' ORDER BY rowid)),'-');
SELECT 'f4|'||coalesce((SELECT group_concat(rowid) FROM (SELECT rowid FROM f4 WHERE f4 MATCH 'delta' ORDER BY rowid)),'-');
SELECT 'f3|'||coalesce((SELECT group_concat(rowid) FROM (SELECT rowid FROM f3 WHERE f3 MATCH 'delta' ORDER BY rowid)),'-');
SELECT 'rt|'||coalesce((SELECT group_concat(id) FROM (SELECT id FROM rt WHERE x1>=0 AND x2<=20 ORDER BY id)),'-');"

BASE_STATE="ic|1/1
rtck|ok
f5|3
f5x|3
f4|3
f3|3
rt|1,2,3"

MUT_STATE="ic|1/1
rtck|ok
f5|3,4
f5x|3,4
f4|3,4
f3|3,4
rt|1,3,4"

verify() {
  local label="$1" db="$2" expected="$3"
  local out
  out=$(dltest_run_sql "$VERIFY_SQL" "$db")
  dltest_assert_equal "$label" "$out" "$expected"
}

# Materialize HEAD on a copy so committed catalogs are independent of live state.
verify_commit() {
  local label="$1" db="$2" expected="$3"
  cp "$db" "$db.headcopy"
  dltest_run_sql "SELECT dolt_reset('--hard');" "$db.headcopy" > /dev/null
  verify "$label" "$db.headcopy" "$expected"
  rm -f "$db.headcopy"
}

TDIR="$DLTEST_TMPDIR"
N=0
newdb() { N=$((N+1)); DB="$TDIR/v$N.db"; }

scenario() { echo "--- $1 ---"; }

scenario "add -A + commit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_add('-A'); SELECT dolt_commit('-m','base');" "$DB" > /dev/null
verify "addA_base_live" "$DB" "$BASE_STATE"
dltest_run_sql "$MUTATE SELECT dolt_add('-A'); SELECT dolt_commit('-m','mut');" "$DB" > /dev/null
verify "addA_mut_live" "$DB" "$MUT_STATE"
verify_commit "addA_mut_commit" "$DB" "$MUT_STATE"

scenario "named add carries each vtab's shadows"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_add('docs'); SELECT dolt_add('f5'); SELECT dolt_add('f5x');
SELECT dolt_add('f4'); SELECT dolt_add('f3'); SELECT dolt_add('rt');
SELECT dolt_commit('-m','vtabs only');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_reset('--hard'); SELECT v FROM plain WHERE k=1;" "$DB" | tail -1)
dltest_assert_equal "namedadd_plain_left_behind" "$result" "p"
result=$(dltest_run_sql "SELECT group_concat(rowid) FROM (SELECT rowid FROM f5 WHERE f5 MATCH 'delta' ORDER BY rowid);" "$DB")
dltest_assert_equal "namedadd_vtab_committed" "$result" "3,4"

scenario "commit -am"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
verify_commit "am_commit" "$DB" "$MUT_STATE"

scenario "reset --hard discards vtab mutations"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_reset('--hard');" "$DB" > /dev/null
verify "reset_hard" "$DB" "$BASE_STATE"

scenario "reset --soft one back, recommit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_reset('--soft','HEAD~1'); SELECT dolt_commit('-am','recommit');" "$DB" > /dev/null
verify_commit "reset_soft_recommit" "$DB" "$MUT_STATE"

scenario "branch isolation and roundtrip"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); $MUTATE SELECT dolt_commit('-am','side mut');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('main');" "$DB" > /dev/null
verify "branch_main_unchanged" "$DB" "$BASE_STATE"
verify "branch_side_mutated" "$DB/side" "$MUT_STATE"

scenario "table-level checkout of a vtab from another branch"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side');
INSERT INTO f5(rowid, body) VALUES(9,'delta niner');
SELECT dolt_commit('-am','side f5');
SELECT dolt_checkout('main');
SELECT dolt_checkout('side','f5');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT group_concat(rowid) FROM (SELECT rowid FROM f5 WHERE f5 MATCH 'delta' ORDER BY rowid);
INSERT INTO f5(f5) VALUES('integrity-check');
SELECT count(*) FROM f4 WHERE f4 MATCH 'delta';" "$DB")
dltest_assert_equal "table_checkout_vtab" "$result" "3,9
1"

scenario "table-level checkout discards working vtab changes"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "INSERT INTO f5(rowid, body) VALUES(9,'delta niner'); SELECT dolt_checkout('f5');" "$DB" > /dev/null
verify "table_checkout_discard" "$DB" "$BASE_STATE"

# An in-transaction insert leaves FTS terms in the module hash until commit.
# reset and checkout replace the catalog first; the hash must not flush later.
scenario "in-transaction reset and checkout keep fts indexes consistent"
for mod in fts5 fts4 fts3; do
  newdb
  dltest_run_sql "CREATE VIRTUAL TABLE f USING $mod(body);
INSERT INTO f(rowid,body) VALUES(1,'alpha seven');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');" "$DB" > /dev/null
  dltest_run_sql "BEGIN;
INSERT INTO f(rowid,body) VALUES(6,'six seven');
SELECT dolt_reset('--hard');
COMMIT;" "$DB" > /dev/null
  result=$(dltest_run_sql "SELECT coalesce(group_concat(rowid),'-') FROM (SELECT rowid FROM f WHERE f MATCH 'seven' ORDER BY rowid);
SELECT count(*) FROM f;
PRAGMA integrity_check;" "$DB")
  dltest_assert_equal "${mod}_txn_reset_hard" "$result" "1
1
ok"

  newdb
  dltest_run_sql "CREATE VIRTUAL TABLE f USING $mod(body);
INSERT INTO f(rowid,body) VALUES(1,'alpha seven');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');" "$DB" > /dev/null
  dltest_run_sql "BEGIN;
INSERT INTO f(rowid,body) VALUES(6,'six seven');
SELECT dolt_checkout('feat');
COMMIT;" "$DB" > /dev/null
  result=$(dltest_run_sql "SELECT coalesce(group_concat(rowid),'-') FROM (SELECT rowid FROM f WHERE f MATCH 'seven' ORDER BY rowid);
SELECT count(*) FROM f;
PRAGMA integrity_check;" "$DB/feat")
  dltest_assert_equal "${mod}_txn_checkout_dest" "$result" "1
1
ok"
  result=$(dltest_run_sql "SELECT coalesce(group_concat(rowid),'-') FROM (SELECT rowid FROM f WHERE f MATCH 'seven' ORDER BY rowid);
SELECT count(*) FROM f;
PRAGMA integrity_check;" "$DB/main")
  dltest_assert_equal "${mod}_txn_checkout_src" "$result" "1,6
2
ok"

  newdb
  dltest_run_sql "CREATE VIRTUAL TABLE f USING $mod(body);
INSERT INTO f(rowid,body) VALUES(1,'alpha seven');
SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
  dltest_run_sql "BEGIN;
INSERT INTO f(rowid,body) VALUES(6,'six seven');
SELECT dolt_checkout('f');
COMMIT;" "$DB" > /dev/null
  result=$(dltest_run_sql "SELECT coalesce(group_concat(rowid),'-') FROM (SELECT rowid FROM f WHERE f MATCH 'seven' ORDER BY rowid);
SELECT count(*) FROM f;
PRAGMA integrity_check;" "$DB")
  dltest_assert_equal "${mod}_txn_table_checkout" "$result" "1
1
ok"

  newdb
  dltest_run_sql "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE VIRTUAL TABLE f USING $mod(body);
INSERT INTO t VALUES(1,'base');
INSERT INTO f(rowid,body) VALUES(1,'alpha seven');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
SELECT dolt_checkout('other');
UPDATE t SET v='other' WHERE id=1;
SELECT dolt_commit('-Am','other');
SELECT dolt_checkout('main');
UPDATE t SET v='main' WHERE id=1;
SELECT dolt_commit('-Am','main');
BEGIN;
INSERT INTO f(rowid,body) VALUES(6,'six seven');
SELECT dolt_merge('other');
SELECT dolt_merge('--abort');
COMMIT;" "$DB" > /dev/null
  result=$(dltest_run_sql "SELECT coalesce(group_concat(rowid),'-') FROM (SELECT rowid FROM f WHERE f MATCH 'seven' ORDER BY rowid);
SELECT count(*) FROM f;
PRAGMA integrity_check;
SELECT v FROM t;" "$DB")
  dltest_assert_equal "${mod}_txn_merge_abort" "$result" "1,6
2
ok
main"
done

scenario "tag and hash checkout"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base'); SELECT dolt_tag('v1');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_branch('at_tag','v1'); SELECT dolt_branch('at_hash', dolt_hashof('HEAD~1'));" "$DB" > /dev/null
verify "tag_branch_checkout" "$DB/at_tag" "$BASE_STATE"
verify "hash_branch_checkout" "$DB/at_hash" "$BASE_STATE"

scenario "drop vtab, commit, restore from history"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "DROP TABLE f5; DROP TABLE rt; SELECT dolt_commit('-Am','drop two');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name='f5' OR name='rt'
  OR name LIKE 'f5\_%' ESCAPE '\' OR name LIKE 'rt\_%' ESCAPE '\'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "drop_commit_gone" "$result" "0
ok"
dltest_run_sql "SELECT dolt_checkout('HEAD~1','f5','rt');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT group_concat(rowid) FROM (SELECT rowid FROM f5 WHERE f5 MATCH 'delta' ORDER BY rowid);
SELECT rtreecheck('main','rt');
INSERT INTO f5(f5) VALUES('integrity-check');
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "drop_restore_from_history" "$result" "3
ok
ok"

scenario "rename vtab, commit, checkout across the rename"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "ALTER TABLE f5 RENAME TO f5r; SELECT dolt_commit('-Am','rename');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT group_concat(rowid) FROM (SELECT rowid FROM f5r WHERE f5r MATCH 'delta' ORDER BY rowid);
INSERT INTO f5r(f5r) VALUES('integrity-check');
SELECT count(*) FROM sqlite_master WHERE name='f5';
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "rename_committed" "$result" "3
0
ok"
dltest_run_sql "SELECT dolt_branch('pre_rename','HEAD~1');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM f5 WHERE f5 MATCH 'delta'; SELECT count(*) FROM sqlite_master WHERE name='f5r'; PRAGMA integrity_check;" "$DB/pre_rename")
dltest_assert_equal "rename_old_branch_has_old_name" "$result" "1
0
ok"

scenario "clean merge with untouched vtabs"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); INSERT INTO plain VALUES(2,'s'); SELECT dolt_commit('-am','side');
SELECT dolt_checkout('main'); INSERT INTO plain VALUES(3,'m'); SELECT dolt_commit('-am','main');" "$DB" > /dev/null
merge=$(dltest_run_sql "SELECT dolt_merge('side');" "$DB")
dltest_assert_match "merge_clean_hash" "$merge" '^[0-9a-f]{40}$'
verify "merge_clean_vtabs_survive" "$DB" "$BASE_STATE"
verify_commit "merge_clean_commit" "$DB" "$BASE_STATE"
result=$(dltest_run_sql "SELECT group_concat(k || ':' || v, ',') FROM (SELECT k, v FROM plain ORDER BY k);" "$DB")
dltest_assert_equal "merge_clean_plain_rows" "$result" "1:p,2:s,3:m"
result=$(dltest_run_sql "SELECT count(*) FROM dolt_log;" "$DB")
dltest_assert_equal "merge_clean_log" "$result" "5"

scenario "merge adopts one-sided vtab content"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); $MUTATE SELECT dolt_commit('-am','side mut');
SELECT dolt_checkout('main'); INSERT INTO plain VALUES(3,'m'); SELECT dolt_commit('-am','main');
SELECT dolt_merge('side');" "$DB" > /dev/null
verify "merge_one_sided_vtab_content" "$DB" "$MUT_STATE"

scenario "fast-forward merge with vtab content"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); $MUTATE SELECT dolt_commit('-am','side mut');
SELECT dolt_checkout('main'); SELECT dolt_merge('side');" "$DB" > /dev/null
verify "merge_ff_vtab_content" "$DB" "$MUT_STATE"

# Colliding fts5 segment shadows: neither side is right; merge rebuilds from content.
scenario "colliding vtab writes: the merge rebuilds the index itself"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side');
INSERT INTO f5(rowid, body) VALUES(10,'delta side');
SELECT dolt_commit('-am','side doc');
SELECT dolt_checkout('main');
INSERT INTO f5(rowid, body) VALUES(20,'delta main');
SELECT dolt_commit('-am','main doc');" "$DB" > /dev/null
result=$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
SELECT 'TX|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM sqlite_master WHERE name='f5');
ROLLBACK;" "$DB" | grep '^TX|')
dltest_assert_equal "merge_colliding_vtab_no_conflicts" "$result" "TX|0|1"
dltest_assert_equal "merge_colliding_vtab_keeps_both_rows" "$(dltest_run_sql "SELECT count(*) FROM f5_content;" "$DB")" "5"
dltest_assert_equal "merge_colliding_vtab_finds_ours" "$(dltest_run_sql "SELECT group_concat(rowid) FROM f5 WHERE f5 MATCH 'main';" "$DB")" "20"
dltest_assert_equal "merge_colliding_vtab_finds_theirs" "$(dltest_run_sql "SELECT group_concat(rowid) FROM f5 WHERE f5 MATCH 'side';" "$DB")" "10"
result=$(dltest_run_sql "INSERT INTO f5(f5) VALUES('integrity-check'); SELECT 'ok'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "merge_conflict_rebuilt_index_valid" "$result" "ok
ok"

# A merge inside BEGIN used to store the pre-rebuild FTS shadows. The
# session still searched, and a later reset reopened the bad commit.
scenario "in-transaction fts5 merge commits the rebuilt index"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(body) VALUES('base doc');
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
INSERT INTO docs(body) VALUES('main doc');
SELECT dolt_commit('-Am','main');
SELECT dolt_checkout('feat');
INSERT INTO docs(body) VALUES('feat doc');
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge('feat');
COMMIT;" "$DB" > /dev/null
tip=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "merge_in_txn_commit_rows" "$(dltest_run_sql "SELECT group_concat(body, ',') FROM (SELECT body FROM docs ORDER BY body);" "$DB/$tip")" "base doc,feat doc,main doc"
dltest_assert_equal "merge_in_txn_commit_integrity" "$(dltest_run_sql "PRAGMA integrity_check;" "$DB/$tip")" "ok"

scenario "clean fts5 shadow merge rebuilds from content"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid,body) VALUES(270203,'row b27 00868 doc');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side');
INSERT INTO docs(rowid,body) VALUES(610229,'row b61 01070 doc');
INSERT INTO docs(docs) VALUES('rebuild');
SELECT dolt_commit('-Am','side');
SELECT dolt_checkout('main');
INSERT INTO docs(rowid,body) VALUES(900212,'row b90 01626 doc');
SELECT dolt_commit('-Am','main');
SELECT dolt_merge('side');" "$DB" > /dev/null
dltest_assert_equal "merge_clean_shadow_content" "$(dltest_run_sql "SELECT count(*) FROM docs_content;" "$DB")" "3"
dltest_assert_equal "merge_clean_shadow_search" "$(dltest_run_sql "SELECT group_concat(rowid) FROM (SELECT rowid FROM docs WHERE docs MATCH 'b61 OR b90' ORDER BY rowid);" "$DB")" "610229,900212"
dltest_assert_equal "merge_clean_shadow_integrity" "$(dltest_run_sql "INSERT INTO docs(docs) VALUES('integrity-check');" "$DB")" ""

scenario "cherry-pick rebuilds converged fts5 metadata"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid,body) VALUES(1,'base doc');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','source');
INSERT INTO docs(rowid,body) VALUES(10,'source one doc');
INSERT INTO docs(rowid,body) VALUES(11,'source two doc');
SELECT dolt_commit('-Am','source');
SELECT dolt_checkout('main');
DELETE FROM docs WHERE rowid=1;
INSERT INTO docs(rowid,body) VALUES(20,'target one doc');
INSERT INTO docs(rowid,body) VALUES(21,'target two doc');
INSERT INTO docs(rowid,body) VALUES(22,'target three doc');
INSERT INTO docs(docs) VALUES('rebuild');
SELECT dolt_commit('-Am','target');
SELECT dolt_cherry_pick('source');" "$DB" > /dev/null
dltest_assert_equal "cherry_pick_fts5_content" "$(dltest_run_sql "SELECT count(*) FROM docs;" "$DB")" "5"
dltest_assert_equal "cherry_pick_fts5_search" "$(dltest_run_sql "SELECT count(*) FROM docs WHERE docs MATCH 'doc';" "$DB")" "5"
dltest_assert_equal "cherry_pick_fts5_integrity" "$(dltest_run_sql "INSERT INTO docs(docs) VALUES('integrity-check');" "$DB")" ""

scenario "merge adopts a branch-added vtab of every flavor"
newdb
dltest_run_sql "CREATE TABLE plain(k INTEGER PRIMARY KEY, v TEXT); INSERT INTO plain VALUES(1,'p');
SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); ${FIXTURE%%CREATE TABLE plain*} SELECT dolt_commit('-Am','side adds vtabs');
SELECT dolt_checkout('main'); INSERT INTO plain VALUES(2,'m'); SELECT dolt_commit('-am','main');
SELECT dolt_merge('side');" "$DB" > /dev/null 2>&1
verify "merge_adopt_all_flavors" "$DB" "$BASE_STATE"

scenario "vtab dropped on a branch stays dropped after merge"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); DROP TABLE f4; SELECT dolt_commit('-Am','side drops f4');
SELECT dolt_checkout('main'); INSERT INTO plain VALUES(2,'m'); SELECT dolt_commit('-am','main');
SELECT dolt_merge('side');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name LIKE 'f4%';
SELECT count(*) FROM f5 WHERE f5 MATCH 'delta'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "merge_drop_wins" "$result" "0
1
ok"

scenario "cherry-pick a vtab-content commit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); $MUTATE SELECT dolt_commit('-am','side mut');
SELECT dolt_checkout('main');
SELECT dolt_cherry_pick(dolt_hashof('side'));" "$DB" > /dev/null
verify "cherry_pick_vtab_content" "$DB" "$MUT_STATE"
verify_commit "cherry_pick_commit" "$DB" "$MUT_STATE"

scenario "revert a vtab-content commit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_revert('HEAD');" "$DB" > /dev/null
verify "revert_vtab_content" "$DB" "$BASE_STATE"
verify_commit "revert_commit" "$DB" "$BASE_STATE"

scenario "rebase vtab commits onto an advanced main"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side'); $MUTATE SELECT dolt_commit('-am','side mut');
SELECT dolt_checkout('main'); INSERT INTO plain VALUES(2,'m'); SELECT dolt_commit('-am','main move');
SELECT dolt_checkout('side'); SELECT dolt_rebase('main');" "$DB" > /dev/null
verify "rebase_vtab_content" "$DB/side" "$MUT_STATE"
result=$(dltest_run_sql "SELECT v FROM plain WHERE k=2;" "$DB")
dltest_assert_equal "rebase_picked_up_main" "$result" "m"

scenario "clone with all vtab flavors"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
REMOTE="file://$TDIR/rem$N.db"
dltest_run_sql "SELECT dolt_remote('add','origin','$REMOTE'); SELECT dolt_push('origin','main');" "$DB" > /dev/null
CLONE="$TDIR/clone$N.db"
dltest_run_sql "SELECT dolt_clone('$REMOTE');" "$CLONE" > /dev/null
verify "clone_all_flavors" "$CLONE" "$BASE_STATE"

scenario "pull vtab changes into a clone"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
REMOTE="file://$TDIR/rem$N.db"
dltest_run_sql "SELECT dolt_remote('add','origin','$REMOTE'); SELECT dolt_push('origin','main');" "$DB" > /dev/null
CLONE="$TDIR/clone$N.db"
dltest_run_sql "SELECT dolt_clone('$REMOTE');" "$CLONE" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut'); SELECT dolt_push('origin','main');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_pull('origin','main');" "$CLONE" > /dev/null
verify "pull_vtab_changes" "$CLONE" "$MUT_STATE"

scenario "gc after vtab churn"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');
INSERT INTO f5(f5) VALUES('rebuild'); SELECT dolt_commit('-am','rebuild');
DROP TABLE f3; SELECT dolt_commit('-Am','drop f3');
SELECT dolt_gc();" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT group_concat(rowid) FROM (SELECT rowid FROM f5 WHERE f5 MATCH 'delta' ORDER BY rowid);
INSERT INTO f5(f5) VALUES('integrity-check');
SELECT rtreecheck('main','rt');
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "gc_after_churn" "$result" "3,4
ok
ok"
dltest_run_sql "SELECT dolt_branch('old','HEAD~3');" "$DB" > /dev/null
verify "gc_history_reachable" "$DB/old" "$BASE_STATE"

# Concurrent vtab writes rewrite shadows wholesale; merge rebuilds or refuses.
DBM="$DLTEST_TMPDIR/test_vtab_merge_shadow.db"; rm -f "$DBM"
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft(rowid,body) VALUES(1,'alpha common'),(2,'beta common');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('b1');
SELECT dolt_branch('b2');" "$DBM" > /dev/null
dltest_run_sql "INSERT INTO ft(rowid,body) VALUES(101,'zebra one');
SELECT dolt_commit('-A','-m','b1');" "$DBM/b1" > /dev/null
dltest_run_sql "INSERT INTO ft(rowid,body) VALUES(201,'banana two');
SELECT dolt_commit('-A','-m','b2');" "$DBM/b2" > /dev/null
dltest_run_sql "SELECT dolt_merge('b1');" "$DBM" > /dev/null
result=$(dltest_run_sql "SELECT dolt_merge('b2');" "$DBM")
dltest_assert_match "fts5_merge_rebuilds" "$result" '^[0-9a-f]'
dltest_assert_equal "fts5_merge_finds_ours" "$(dltest_run_sql "SELECT group_concat(rowid) FROM ft WHERE ft MATCH 'zebra';" "$DBM")" "101"
dltest_assert_equal "fts5_merge_finds_theirs" "$(dltest_run_sql "SELECT group_concat(rowid) FROM ft WHERE ft MATCH 'banana';" "$DBM")" "201"
dltest_assert_equal "fts5_merge_content_complete" "$(dltest_run_sql "SELECT count(*) FROM ft_content;" "$DBM")" "4"
dltest_assert_equal "fts5_merge_integrity" "$(dltest_run_sql "INSERT INTO ft(ft) VALUES('integrity-check');" "$DBM")" ""
rm -f "$DBM"

# Contentless fts5 has no copy of the text; fts5 refuses 'rebuild'.
DBC="$DLTEST_TMPDIR/test_vtab_merge_contentless.db"; rm -f "$DBC"
dltest_run_sql "CREATE VIRTUAL TABLE ftc USING fts5(body, content='');
INSERT INTO ftc(rowid,body) VALUES(1,'seed');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('b1');
SELECT dolt_branch('b2');" "$DBC" > /dev/null
dltest_run_sql "INSERT INTO ftc(rowid,body) VALUES(101,'apple pie');
SELECT dolt_commit('-A','-m','b1');" "$DBC/b1" > /dev/null
dltest_run_sql "INSERT INTO ftc(rowid,body) VALUES(201,'banana split');
SELECT dolt_commit('-A','-m','b2');" "$DBC/b2" > /dev/null
dltest_run_sql "SELECT dolt_merge('b1');" "$DBC" > /dev/null
result=$(dltest_run_sql "SELECT dolt_merge('b2');" "$DBC")
dltest_assert_match "contentless_fts5_merge_refused" "$result" "cannot be rebuilt"
rm -f "$DBC"

# r-tree coords live in node blobs with no rebuild; colliding nodes cannot be regenerated.
DBR="$DLTEST_TMPDIR/test_vtab_merge_rtree.db"; rm -f "$DBR"
dltest_run_sql "CREATE VIRTUAL TABLE rt2 USING rtree(id,x0,x1,y0,y1);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<300)
  INSERT INTO rt2 SELECT i, i%50, i%50+1, i/50, i/50+1 FROM c;
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('b1');
SELECT dolt_branch('b2');" "$DBR" > /dev/null
dltest_run_sql "INSERT INTO rt2 VALUES(1001,10.0,10.1,1.0,1.1);
SELECT dolt_commit('-A','-m','b1');" "$DBR/b1" > /dev/null
dltest_run_sql "INSERT INTO rt2 VALUES(2001,10.2,10.3,1.2,1.3);
SELECT dolt_commit('-A','-m','b2');" "$DBR/b2" > /dev/null
dltest_run_sql "SELECT dolt_merge('b1');" "$DBR" > /dev/null
result=$(dltest_run_sql "SELECT dolt_merge('b2');" "$DBR")
dltest_assert_match "rtree_merge_refused" "$result" "cannot be rebuilt"
dltest_assert_equal "rtree_refusal_leaves_tree_intact" "$(dltest_run_sql "SELECT rtreecheck('rt2');" "$DBR")" "ok"
# Refusal must not undo the merge that already landed.
dltest_assert_equal "rtree_refusal_keeps_first_merge" "$(dltest_run_sql "SELECT group_concat(id) FROM rt2 WHERE id>1000;" "$DBR")" "1001"
rm -f "$DBR"

# A checkout restoring dropped vtabs via "." (which expands shadows internally)
# or by naming the virtual tables directly; explicit shadow args are refused.
DBC="$DLTEST_TMPDIR/test_vtab_checkout_dropped.db"
CO_BASE="CREATE TABLE base(id INTEGER PRIMARY KEY);
INSERT INTO base VALUES(1);
CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft VALUES('hello world');
CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1);
INSERT INTO rt VALUES(1, 0, 1);
SELECT dolt_commit('-Am','c0');"
CO_CHECK="SELECT count(*) FROM ft WHERE ft MATCH 'hello';
SELECT count(*) FROM rt;
SELECT count(*) FROM base;
SELECT count(*) FROM dolt_status;
INSERT INTO ft(ft) VALUES('integrity-check');
SELECT rtreecheck('rt');
PRAGMA integrity_check;"
i=0
for args in "'.'" "'HEAD','--','.'" "'ft','rt','base'"; do
  i=$((i+1))
  rm -f "$DBC"
  dltest_run_sql "$CO_BASE
DROP TABLE ft; DROP TABLE rt; DELETE FROM base;" "$DBC" > /dev/null
  dltest_assert_equal "checkout_dropped_vtab_$i" "$(dltest_run_sql "SELECT dolt_checkout($args);
$CO_CHECK" "$DBC")" "0
1
1
1
0
ok
ok"
done
for args in "'ft','ft_data','rt','base'" "'ft_data','rt_node','ft','rt','base'"; do
  i=$((i+1))
  rm -f "$DBC"
  dltest_run_sql "$CO_BASE
DROP TABLE ft; DROP TABLE rt; DELETE FROM base;" "$DBC" > /dev/null
  out=$(dltest_run_sql "SELECT dolt_checkout($args);" "$DBC")
  dltest_assert_match "checkout_dropped_vtab_shadow_refused_$i" "$out" "'ft_data' is a shadow table of virtual table 'ft': name 'ft' instead"
done
rm -f "$DBC"
dltest_run_sql "$CO_BASE
DROP TABLE ft;
CREATE VIRTUAL TABLE ft USING fts5(title, body);
INSERT INTO ft VALUES('t','other');" "$DBC" > /dev/null
dltest_assert_equal "checkout_redefined_vtab" "$(dltest_run_sql "SELECT dolt_checkout('.');
SELECT sql FROM sqlite_master WHERE name='ft';
$CO_CHECK" "$DBC")" "0
CREATE VIRTUAL TABLE ft USING fts5(body)
1
1
1
0
ok
ok"
rm -f "$DBC"
dltest_run_sql "CREATE TABLE base(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c0');
CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft VALUES('hello world');
SELECT dolt_commit('-Am','c1');" "$DBC" > /dev/null
dltest_assert_equal "checkout_older_commit_drops_vtab" "$(dltest_run_sql "SELECT dolt_checkout('HEAD~1','--','.');
SELECT group_concat(name) FROM sqlite_master;
PRAGMA integrity_check;" "$DBC")" "0
base
ok"
rm -f "$DBC"

scenario "dolt_reset of newly staged vtab removes vtab from staged catalog"
newdb
dltest_run_sql "CREATE TABLE base(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c0');
CREATE TABLE other(id INTEGER PRIMARY KEY);
CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v VALUES('hello');
SELECT dolt_add('v');
SELECT dolt_reset('v');" "$DB" > /dev/null
dltest_assert_equal "reset_new_vtab_staged_zero" "$(dltest_run_sql "SELECT count(*) FROM dolt_status WHERE staged=1;" "$DB")" "0"
result=$(dltest_run_sql "SELECT dolt_commit('-m','empty');" "$DB")
dltest_assert_match "reset_new_vtab_nothing_to_commit" "$result" "nothing to commit"
dltest_run_sql "SELECT dolt_add('other'); SELECT dolt_commit('-m','other only');" "$DB" > /dev/null
tip=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "reset_new_vtab_absent_in_commit" "$(dltest_run_sql "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master ORDER BY name);
PRAGMA integrity_check;" "$DB/$tip")" "base,other
ok"

newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v VALUES('hello');
SELECT dolt_add('v');
SELECT dolt_reset('v');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_commit('-m','empty');" "$DB")
dltest_assert_match "reset_new_vtab_initial_commit" "$result" "nothing to commit"

scenario "dolt_reset of dropped and staged vtab restores it to index"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v(rowid, body) VALUES(1,'hello world');
SELECT dolt_commit('-Am','c0');
SELECT dolt_branch('v');
DROP TABLE v;
SELECT dolt_add('v');" "$DB" > /dev/null
head_before=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "reset_dropped_vtab_ok" "$(dltest_run_sql "SELECT dolt_reset('v');" "$DB")" "0"
head_after=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "reset_dropped_vtab_keeps_head" "$head_after" "$head_before"
dltest_assert_equal "reset_dropped_vtab_staged_zero" "$(dltest_run_sql "SELECT count(*) FROM dolt_status WHERE staged=1;" "$DB")" "0"
result=$(dltest_run_sql "SELECT dolt_commit('-m','empty');" "$DB")
dltest_assert_match "reset_dropped_vtab_nothing_to_commit" "$result" "nothing to commit"
dltest_assert_equal "reset_dropped_vtab_hard_restores" "$(dltest_run_sql "SELECT dolt_reset('--hard');
SELECT count(*) FROM v WHERE v MATCH 'hello';
INSERT INTO v(v) VALUES('integrity-check');
PRAGMA integrity_check;" "$DB")" "0
1
ok"

scenario "dolt_reset of redefined and staged vtab reverts schema and shadows"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v(rowid, body) VALUES(1,'hello');
SELECT dolt_commit('-Am','c0');
DROP TABLE v;
CREATE VIRTUAL TABLE v USING fts5(title, body);
INSERT INTO v(rowid, title, body) VALUES(2,'t','world');
SELECT dolt_add('v');
SELECT dolt_reset('v');" "$DB" > /dev/null
dltest_assert_equal "reset_redefined_vtab_staged_zero" "$(dltest_run_sql "SELECT count(*) FROM dolt_status WHERE staged=1;" "$DB")" "0"
result=$(dltest_run_sql "SELECT dolt_commit('-m','empty');" "$DB")
dltest_assert_match "reset_redefined_vtab_nothing_to_commit" "$result" "nothing to commit"
dltest_assert_equal "reset_redefined_vtab_hard_restores" "$(dltest_run_sql "SELECT dolt_reset('--hard');
SELECT sql FROM sqlite_master WHERE name='v';
SELECT count(*) FROM v WHERE v MATCH 'hello';
INSERT INTO v(v) VALUES('integrity-check');
PRAGMA integrity_check;" "$DB")" "0
CREATE VIRTUAL TABLE v USING fts5(body)
1
ok"

newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v(rowid, body) VALUES(1,'hello');
SELECT dolt_commit('-Am','c0');
DROP TABLE v;
CREATE VIRTUAL TABLE v USING rtree(id, x0, x1);
INSERT INTO v VALUES(1, 0, 1);
SELECT dolt_add('v');
SELECT dolt_reset('v');" "$DB" > /dev/null
dltest_assert_equal "reset_changed_module_vtab_staged_zero" "$(dltest_run_sql "SELECT count(*) FROM dolt_status WHERE staged=1;" "$DB")" "0"
result=$(dltest_run_sql "SELECT dolt_commit('-m','empty');" "$DB")
dltest_assert_match "reset_changed_module_vtab_nothing_to_commit" "$result" "nothing to commit"

scenario "named dolt_add of dropped vtab removes shadow rows from staged master"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v VALUES ('hello');
SELECT dolt_commit('-Am', 'add vtab');
DROP TABLE v;
SELECT dolt_add('v');
SELECT dolt_commit('-m', 'drop vtab');" "$DB" > /dev/null
dltest_assert_equal "add_dropped_vtab_clean_reopen" "$(dltest_run_sql "SELECT dolt_reset('--hard');
SELECT count(*) FROM sqlite_master WHERE name LIKE 'v%';
PRAGMA integrity_check;
SELECT count(*) FROM dolt_status;" "$DB" | tail -n 3)" "0
ok
0"

newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v VALUES ('hello');
CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1);
INSERT INTO rt VALUES (1, 0, 1);
CREATE TABLE other(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO other VALUES (1, 'orig');
CREATE TABLE v_notes(id INTEGER PRIMARY KEY, note TEXT);
INSERT INTO v_notes VALUES (1, 'keep');
SELECT dolt_commit('-Am', 'init');
DROP TABLE v;
DROP TABLE rt;
DROP TABLE v_notes;
UPDATE other SET val='dirty' WHERE id=1;
SELECT dolt_add('v', 'rt');
SELECT dolt_commit('-m', 'drop vtabs');" "$DB" > /dev/null
dltest_assert_equal "add_dropped_vtab_leaves_other_and_prefix_table_unstaged" "$(dltest_run_sql "SELECT table_name||'|'||staged||'|'||status FROM dolt_status ORDER BY table_name;" "$DB")" "other|0|modified
v_notes|0|deleted"
cp "$DB" "$DB.headcopy"
dltest_assert_equal "add_dropped_vtab_head_clean_and_preserves_siblings" "$(dltest_run_sql "SELECT dolt_reset('--hard');
SELECT count(*) FROM sqlite_master WHERE name='v' OR (name LIKE 'v\_%' ESCAPE '\' AND name!='v_notes');
SELECT count(*) FROM sqlite_master WHERE name='rt' OR name LIKE 'rt\_%' ESCAPE '\';
SELECT val FROM other WHERE id=1;
SELECT note FROM v_notes WHERE id=1;
PRAGMA integrity_check;
SELECT count(*) FROM dolt_status;" "$DB.headcopy" | tail -n 6)" "0
0
orig
keep
ok
0"
rm -f "$DB.headcopy"

scenario "commit -Am with dolt_ignore stages vtab schema row and respects ignored vtabs"
newdb
dltest_run_sql "CREATE TABLE keep(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO keep VALUES(1, 'ok');
INSERT INTO dolt_ignore VALUES('tmp_*', 1), ('ign_vtab', 1);
SELECT dolt_commit('-Am', 'init');
CREATE TABLE tmp_scratch(id INTEGER PRIMARY KEY);
INSERT INTO tmp_scratch VALUES(1);
CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES(1, 'hello world');
CREATE VIRTUAL TABLE ign_vtab USING fts5(body);
INSERT INTO ign_vtab(rowid, body) VALUES(1, 'secret');
SELECT dolt_commit('-Am', 'add docs with ignore');" "$DB" > /dev/null
tip=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "addA_with_ignore_stages_vtab_and_skips_ignored_vtab" "$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='docs';
SELECT rowid||'|'||body FROM docs WHERE docs MATCH 'hello';
SELECT count(*) FROM sqlite_master WHERE name='tmp_scratch';
SELECT count(*) FROM sqlite_master WHERE name='ign_vtab' OR name LIKE 'ign_vtab\_%' ESCAPE '\';
PRAGMA integrity_check;" "$DB/$tip")" "1
1|hello world
0
0
ok"

dltest_run_sql "DROP TABLE ign_vtab;
DROP TABLE docs;
SELECT dolt_commit('-Am', 'drop docs with ignore');" "$DB" > /dev/null
tip=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "addA_with_ignore_drops_vtab_schema_row" "$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name='docs' OR name LIKE 'docs\_%' ESCAPE '\';
PRAGMA integrity_check;" "$DB/$tip")" "0
ok"

scenario "commit -a after dropping tracked vtab removes vtab schema row"
newdb
dltest_run_sql "CREATE TABLE keep(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO keep VALUES(1, 'a');
CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES(1, 'alpha');
SELECT dolt_commit('-Am', 'init');
DROP TABLE docs;
SELECT dolt_commit('-a', '-m', 'drop docs');" "$DB" > /dev/null
tip=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "commit_a_drop_vtab_removes_schema_row" "$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name='docs' OR name LIKE 'docs\_%' ESCAPE '\';
PRAGMA integrity_check;" "$DB/$tip")" "0
ok"

scenario "conflicted cherry-pick adding a vtab stages vtab schema row with shadows"
newdb
dltest_run_sql "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
UPDATE t SET v='main' WHERE id=1;
SELECT dolt_commit('-Am', 'main edit');
SELECT dolt_checkout('feat');
UPDATE t SET v='feat' WHERE id=1;
CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES(1, 'picked text');
SELECT dolt_commit('-Am', 'feat edit and vtab');
SELECT dolt_checkout('main');" "$DB" > /dev/null
feat_tip=$(dltest_run_sql "SELECT dolt_hashof('feat');" "$DB" | tr -d '[:space:]')
dltest_run_sql "BEGIN;
SELECT dolt_cherry_pick('$feat_tip');
SELECT dolt_conflicts_resolve('--ours', 't');
SELECT dolt_commit('-m', 'resolved cherry-pick');
COMMIT;" "$DB" > /dev/null
tip=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "cherry_pick_conflict_commits_vtab_schema_row" "$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='docs';
SELECT rowid||'|'||body FROM docs WHERE docs MATCH 'picked';
SELECT v FROM t WHERE id=1;
PRAGMA integrity_check;" "$DB/$tip")" "1
1|picked text
main
ok"

scenario "fresh-connection merge/cherry-pick/rebase/revert primes schema cache for vtab protections"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft(rowid, body) VALUES(1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
INSERT INTO ft(rowid, body) VALUES(10, 'side doc');
SELECT dolt_commit('-Am', 'side');
SELECT dolt_checkout('main');
INSERT INTO ft(rowid, body) VALUES(20, 'main doc');
SELECT dolt_commit('-Am', 'main');" "$DB" > /dev/null
# Fresh connection runs dolt_merge without touching any table first.
result=$(dltest_run_sql "SELECT length(dolt_merge('side'))=40;" "$DB")
dltest_assert_equal "fresh_conn_fts5_merge_rebuilds" "$result" "1"
dltest_assert_equal "fresh_conn_fts5_merge_integrity" \
  "$(dltest_run_sql "INSERT INTO ft(ft) VALUES('integrity-check');
SELECT (SELECT group_concat(rowid) FROM ft WHERE ft MATCH 'main')
    ||'|'||(SELECT group_concat(rowid) FROM ft WHERE ft MATCH 'side')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB")" \
  "20|10|ok"

# Fresh connection refuses RTree 3-way merge.
newdb
dltest_run_sql "CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1, y0, y1);
INSERT INTO rt VALUES(1, 0,1, 0,1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
INSERT INTO rt VALUES(10, 2,3, 2,3);
SELECT dolt_commit('-Am', 'side');
SELECT dolt_checkout('main');
INSERT INTO rt VALUES(20, 4,5, 4,5);
SELECT dolt_commit('-Am', 'main');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_merge('side');" "$DB")
dltest_assert_match "fresh_conn_rtree_merge_refused" "$result" "cannot be rebuilt"

# Fresh connection cherry-pick and rebase onto colliding fts5 rebuilds cleanly.
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft(rowid, body) VALUES(1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
INSERT INTO ft(rowid, body) VALUES(10, 'side one');
SELECT dolt_commit('-Am', 'side1');
INSERT INTO ft(rowid, body) VALUES(11, 'side two');
SELECT dolt_commit('-Am', 'side2');
SELECT dolt_checkout('main');
INSERT INTO ft(rowid, body) VALUES(20, 'main one');
SELECT dolt_commit('-Am', 'main1');" "$DB" > /dev/null
side1=$(dltest_run_sql "SELECT dolt_hashof('side~1');" "$DB" | tr -d '[:space:]')
result=$(dltest_run_sql "SELECT length(dolt_cherry_pick('$side1'))=40;" "$DB")
dltest_assert_equal "fresh_conn_fts5_cherry_pick_rebuilds" "$result" "1"
dltest_assert_equal "fresh_conn_fts5_cherry_pick_integrity" \
  "$(dltest_run_sql "INSERT INTO ft(ft) VALUES('integrity-check');
SELECT (SELECT group_concat(rowid) FROM ft WHERE ft MATCH 'side')
    ||'|'||(SELECT group_concat(rowid) FROM ft WHERE ft MATCH 'main')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB")" \
  "10|20|ok"

# Rebase colliding fts5 commits on a fresh connection.
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft(rowid, body) VALUES(1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
INSERT INTO ft(rowid, body) VALUES(10, 'side one');
SELECT dolt_commit('-Am', 'side1');
INSERT INTO ft(rowid, body) VALUES(11, 'side two');
SELECT dolt_commit('-Am', 'side2');
SELECT dolt_checkout('main');
INSERT INTO ft(rowid, body) VALUES(20, 'main one');
SELECT dolt_commit('-Am', 'main1');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_rebase('main');" "$DB/side")
dltest_assert_match "fresh_conn_fts5_rebase_ok" "$result" "Successfully rebased"
dltest_assert_equal "fresh_conn_fts5_rebase_integrity" \
  "$(dltest_run_sql "INSERT INTO ft(ft) VALUES('integrity-check');
SELECT (SELECT group_concat(rowid) FROM (SELECT rowid FROM ft WHERE ft MATCH 'side' ORDER BY rowid))
    ||'|'||(SELECT group_concat(rowid) FROM ft WHERE ft MATCH 'main')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB/side")" \
  "10,11|20|ok"

scenario "mixed regular-table conflict still refuses unrebuildable vtabs and rebuilds fts5"
# Regular table conflict + RTree conflict -> refused.
newdb
dltest_run_sql "CREATE TABLE a_reg(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO a_reg VALUES(1, 'base');
CREATE VIRTUAL TABLE z_rt USING rtree(id, x0, x1, y0, y1);
INSERT INTO z_rt VALUES(1, 0,1, 0,1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
UPDATE a_reg SET v='side' WHERE id=1;
INSERT INTO z_rt VALUES(10, 2,3, 2,3);
SELECT dolt_commit('-Am', 'side');
SELECT dolt_checkout('main');
UPDATE a_reg SET v='main' WHERE id=1;
INSERT INTO z_rt VALUES(20, 4,5, 4,5);
SELECT dolt_commit('-Am', 'main');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_merge('side');" "$DB")
dltest_assert_match "mixed_conflict_refuses_rtree" "$result" "cannot be rebuilt"

# Regular table conflict + contentless FTS5 conflict -> refused.
newdb
dltest_run_sql "CREATE TABLE a_reg(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO a_reg VALUES(1, 'base');
CREATE VIRTUAL TABLE z_ftc USING fts5(body, content='');
INSERT INTO z_ftc(rowid, body) VALUES(1, 'seed');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
UPDATE a_reg SET v='side' WHERE id=1;
INSERT INTO z_ftc(rowid, body) VALUES(10, 'apple');
SELECT dolt_commit('-Am', 'side');
SELECT dolt_checkout('main');
UPDATE a_reg SET v='main' WHERE id=1;
INSERT INTO z_ftc(rowid, body) VALUES(20, 'banana');
SELECT dolt_commit('-Am', 'main');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_merge('side');" "$DB")
dltest_assert_match "mixed_conflict_refuses_contentless_fts5" "$result" "cannot be rebuilt"

# Regular table conflict + rebuildable FTS5 -> a_reg stays conflicted, f5 is rebuilt cleanly.
newdb
dltest_run_sql "CREATE TABLE a_reg(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO a_reg VALUES(1, 'base');
CREATE VIRTUAL TABLE z_f5 USING fts5(body);
INSERT INTO z_f5(rowid, body) VALUES(1, 'seed');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
UPDATE a_reg SET v='side' WHERE id=1;
INSERT INTO z_f5(rowid, body) VALUES(10, 'side doc');
SELECT dolt_commit('-Am', 'side');
SELECT dolt_checkout('main');
UPDATE a_reg SET v='main' WHERE id=1;
INSERT INTO z_f5(rowid, body) VALUES(20, 'main doc');
SELECT dolt_commit('-Am', 'main');" "$DB" > /dev/null
dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
SELECT dolt_conflicts_resolve('--ours', 'a_reg');
SELECT dolt_commit('-Am', 'resolved a_reg');
COMMIT;" "$DB" > /dev/null
tip=$(dltest_run_sql "SELECT dolt_hashof('HEAD');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "mixed_conflict_rebuilds_fts5_cleanly" \
  "$(dltest_run_sql "SELECT (SELECT count(*) FROM dolt_conflicts)
    ||'|'||(SELECT v FROM a_reg WHERE id=1)
    ||'|'||(SELECT group_concat(rowid) FROM z_f5 WHERE z_f5 MATCH 'side')
    ||'|'||(SELECT group_concat(rowid) FROM z_f5 WHERE z_f5 MATCH 'main')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB/$tip")" \
  "0|main|10|20|ok"
dltest_assert_equal "mixed_conflict_fts5_integrity" "$(dltest_run_sql "INSERT INTO z_f5(z_f5) VALUES('integrity-check');" "$DB")" ""

scenario "in-transaction merge --no-commit and --squash sync rebuilt fts5 before staging"
for flag in "'--no-commit'" "'--squash'"; do
  newdb
  dltest_run_sql "CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES(1, 'base doc');
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('feat');
INSERT INTO docs(rowid, body) VALUES(2, 'main doc');
SELECT dolt_commit('-Am', 'main');
SELECT dolt_checkout('feat');
INSERT INTO docs(rowid, body) VALUES(3, 'feat doc');
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
BEGIN;
SELECT dolt_merge($flag, 'feat');
COMMIT;" "$DB" > /dev/null
  # Commit staged catalog in a fresh session to verify STAGED had synced fts5 writes.
  dltest_run_sql "SELECT dolt_commit('-m', 'commit staged merge');" "$DB" > /dev/null
  cp "$DB" "$DB.headcopy"
  dltest_run_sql "SELECT dolt_reset('--hard');" "$DB.headcopy" > /dev/null
  tag=$(echo "$flag" | tr -cd 'a-z')
  dltest_assert_equal "in_txn_merge_${tag}_stages_synced_fts5" \
    "$(dltest_run_sql "INSERT INTO docs(docs) VALUES('integrity-check');
SELECT (SELECT group_concat(body, ',') FROM (SELECT body FROM docs WHERE docs MATCH 'doc' ORDER BY body))
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB.headcopy")" \
    "base doc,feat doc,main doc|ok"
  rm -f "$DB.headcopy"
done

scenario "dolt_merge with dolt_ignore maps vtab shadows without primed schema cache"
newdb
dltest_run_sql "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1, 'base');
INSERT INTO dolt_ignore VALUES('ign_*', 1);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_checkout('-b', 'side');
INSERT INTO t VALUES(2, 'side');
SELECT dolt_commit('-Am', 'side');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3, 'main');
SELECT dolt_commit('-Am', 'main');
CREATE VIRTUAL TABLE ign_ft USING fts5(body);
INSERT INTO ign_ft(rowid, body) VALUES(1, 'ignored text');" "$DB" > /dev/null
# Fresh connection (unprimed schema cache) merges side while ign_ft is untracked & ignored.
result=$(dltest_run_sql "SELECT length(dolt_merge('side'))=40;" "$DB")
dltest_assert_equal "unprimed_merge_respects_ignored_vtab" "$result" "1"
dltest_assert_equal "unprimed_merge_preserves_ignored_vtab" \
  "$(dltest_run_sql "INSERT INTO ign_ft(ign_ft) VALUES('integrity-check');
SELECT (SELECT group_concat(id) FROM (SELECT id FROM t ORDER BY id))
    ||'|'||(SELECT count(*) FROM ign_ft WHERE ign_ft MATCH 'ignored')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB")" \
  "1,2,3|1|ok"

scenario "regular table vs virtual table with same name records schema conflict (#5990)"
# Direction 1: ours = virtual table v, theirs = regular table v.
newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
INSERT INTO seed VALUES(1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
CREATE TABLE v(id INTEGER PRIMARY KEY, body TEXT);
INSERT INTO v VALUES(1, 'from regular');
SELECT dolt_commit('-Am', 'theirs regular');
SELECT dolt_checkout('main');
CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v(rowid, body) VALUES(1, 'from virtual');
SELECT dolt_commit('-Am', 'ours virtual');" "$DB" > /dev/null
dltest_assert_equal "vtab_vs_regular_ours_vtab" \
  "$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
INSERT INTO v(v) VALUES('integrity-check');
SELECT (SELECT group_concat(table_name) FROM dolt_schema_conflicts)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='v')
    ||'|'||(SELECT rootpage FROM sqlite_master WHERE name='v')
    ||'|'||(SELECT count(*) FROM v WHERE v MATCH 'virtual')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);
ROLLBACK;" "$DB" | tail -n 1)" \
  "v|1|0|1|ok"

# Direction 2: ours = regular table v, theirs = virtual table v.
newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
INSERT INTO seed VALUES(1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
CREATE VIRTUAL TABLE v USING fts5(body);
INSERT INTO v(rowid, body) VALUES(1, 'from virtual');
SELECT dolt_commit('-Am', 'theirs virtual');
SELECT dolt_checkout('main');
CREATE TABLE v(id INTEGER PRIMARY KEY, body TEXT);
INSERT INTO v VALUES(1, 'from regular');
SELECT dolt_commit('-Am', 'ours regular');" "$DB" > /dev/null
dltest_assert_equal "vtab_vs_regular_ours_regular" \
  "$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
SELECT (SELECT group_concat(table_name) FROM dolt_schema_conflicts)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='v' AND rootpage>0)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name LIKE 'v\_%' ESCAPE '\')
    ||'|'||(SELECT body FROM v WHERE id=1)
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);
ROLLBACK;" "$DB" | tail -n 1)" \
  "v|1|0|from regular|ok"

scenario "dual-add of virtual table with incompatible options records schema conflict (#5991)"
newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
INSERT INTO seed VALUES(1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
CREATE VIRTUAL TABLE f USING fts5(body, tokenize='porter');
INSERT INTO f(rowid, body) VALUES(1, 'running');
SELECT dolt_commit('-Am', 'side porter');
SELECT dolt_checkout('main');
CREATE VIRTUAL TABLE f USING fts5(body, tokenize='ascii');
INSERT INTO f(rowid, body) VALUES(1, 'walking');
SELECT dolt_commit('-Am', 'main ascii');" "$DB" > /dev/null
dltest_assert_equal "vtab_dual_add_incompatible_options" \
  "$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
INSERT INTO f(f) VALUES('integrity-check');
SELECT (SELECT group_concat(table_name) FROM dolt_schema_conflicts)
    ||'|'||(SELECT sql LIKE '%ascii%' FROM sqlite_master WHERE name='f')
    ||'|'||(SELECT body FROM f WHERE rowid=1)
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);
ROLLBACK;" "$DB" | tail -n 1)" \
  "f|1|walking|ok"

scenario "delete/modify merge conflict on virtual table preserves all shadows and vtab DDL (#5992)"
# Direction 1: ours modifies fts5 and rtree, theirs drops both.
newdb
dltest_run_sql "CREATE VIRTUAL TABLE f USING fts5(body);
INSERT INTO f(rowid, body) VALUES(1, 'alpha');
CREATE VIRTUAL TABLE r USING rtree(id, x0, x1, y0, y1);
INSERT INTO r VALUES(1, 0,1, 0,1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
DROP TABLE f;
DROP TABLE r;
SELECT dolt_commit('-Am', 'drop vtabs');
SELECT dolt_checkout('main');
INSERT INTO f(rowid, body) VALUES(2, 'bravo');
INSERT INTO r VALUES(2, 2,3, 2,3);
SELECT dolt_commit('-Am', 'modify vtabs');" "$DB" > /dev/null
dltest_assert_equal "vtab_delete_modify_ours_modifies" \
  "$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
INSERT INTO f(f) VALUES('integrity-check');
SELECT (SELECT group_concat(table_name) FROM (SELECT table_name FROM dolt_schema_conflicts ORDER BY table_name))
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='f' AND rootpage=0)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='f_config')
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='r' AND rootpage=0)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='r_parent')
    ||'|'||(SELECT count(*) FROM f)
    ||'|'||(SELECT count(*) FROM r)
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);
ROLLBACK;" "$DB" | tail -n 1)" \
  "f,r|1|1|1|1|2|2|ok"

# Direction 2: ours drops fts5, theirs modifies fts5.
newdb
dltest_run_sql "CREATE VIRTUAL TABLE f USING fts5(body);
INSERT INTO f(rowid, body) VALUES(1, 'alpha');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
INSERT INTO f(rowid, body) VALUES(2, 'bravo');
SELECT dolt_commit('-Am', 'modify f');
SELECT dolt_checkout('main');
DROP TABLE f;
SELECT dolt_commit('-Am', 'drop f');" "$DB" > /dev/null
dltest_assert_equal "vtab_delete_modify_ours_deletes" \
  "$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
SELECT (SELECT group_concat(table_name) FROM dolt_schema_conflicts)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='f')
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name LIKE 'f\_%' ESCAPE '\')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);
ROLLBACK;" "$DB" | tail -n 1)" \
  "f|0|0|ok"

scenario "conflicted cherry-pick reverts all sibling vtab shadows in STAGED (#6002)"
newdb
dltest_run_sql "CREATE TABLE clean(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO clean VALUES(1, 'base');
CREATE VIRTUAL TABLE f USING fts5(body);
INSERT INTO f(rowid, body) VALUES(1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'side');
UPDATE clean SET v='side' WHERE id=1;
UPDATE f SET body='side one two' WHERE rowid=1;
INSERT INTO f(rowid, body) VALUES(2, 'side extra');
SELECT dolt_commit('-Am', 'side');
SELECT dolt_checkout('main');
UPDATE f SET body='main one' WHERE rowid=1;
SELECT dolt_commit('-Am', 'main');" "$DB" > /dev/null
side_hash=$(dltest_run_sql "SELECT dolt_hashof('side');" "$DB" | tr -d '[:space:]')
dltest_assert_equal "cherry_pick_conflicted_vtab_no_split_staged" \
  "$(dltest_run_sql "BEGIN;
SELECT dolt_cherry_pick('$side_hash');
SELECT (SELECT count(*) FROM dolt_status WHERE staged=1 AND table_name='clean')
    ||'|'||(SELECT count(*) FROM dolt_status WHERE staged=1 AND table_name='f')
    ||'|'||(SELECT count(*) FROM dolt_status WHERE staged=1 AND table_name LIKE 'f\_%' ESCAPE '\')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);
ROLLBACK;" "$DB" | tail -n 1)" \
  "1|0|0|ok"

scenario "add/add fts5 rebuilds and add/add rtree refuses when both sides diverge (#6615)"
newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('side');
CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES(1, 'alpha main');
SELECT dolt_commit('-Am', 'main fts5');
SELECT dolt_checkout('side');
CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES(2, 'bravo side');
SELECT dolt_commit('-Am', 'side fts5');" "$DB" > /dev/null
dltest_assert_equal "add_add_fts5_rebuilds" \
  "$(dltest_run_sql "SELECT dolt_checkout('main');
SELECT length(dolt_merge('side'))=40;
INSERT INTO docs(docs) VALUES('integrity-check');
SELECT (SELECT group_concat(rowid) FROM docs WHERE docs MATCH 'alpha')
    ||'|'||(SELECT group_concat(rowid) FROM docs WHERE docs MATCH 'bravo')
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB" | tail -n 2)" \
  "1
1|2|ok"

newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('side');
CREATE VIRTUAL TABLE boxes USING rtree(id, x0, x1, y0, y1);
INSERT INTO boxes VALUES(1, 0, 1, 0, 1);
SELECT dolt_commit('-Am', 'main rtree');
SELECT dolt_checkout('side');
CREATE VIRTUAL TABLE boxes USING rtree(id, x0, x1, y0, y1);
INSERT INTO boxes VALUES(2, 5, 6, 5, 6);
SELECT dolt_commit('-Am', 'side rtree');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('main'); SELECT dolt_merge('side');" "$DB")
dltest_assert_match "add_add_rtree_refused" "$result" "cannot be rebuilt"
dltest_assert_equal "add_add_rtree_integrity" \
  "$(dltest_run_sql "PRAGMA integrity_check;" "$DB")" "ok"

dltest_finish
