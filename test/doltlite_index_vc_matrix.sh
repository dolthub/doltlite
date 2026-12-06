#!/bin/bash
# Index × VC: integrity_check plus index-planned vs table-scan. Index entries
# are unnamed in catalogs; by-name overlays are blind to them.
DLTEST_TIMEOUT=20
. "$(dirname "$0")/lib/doltlite_test_common.sh"

FIXTURE="CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER, s TEXT, e INTEGER);
CREATE INDEX iv ON t(v);
CREATE UNIQUE INDEX us ON t(s);
CREATE INDEX pv ON t(v) WHERE v > 100;
CREATE INDEX ev ON t(abs(e));
CREATE TABLE u(a TEXT PRIMARY KEY, b INTEGER UNIQUE);
CREATE TABLE w(k TEXT PRIMARY KEY, x INTEGER) WITHOUT ROWID;
CREATE TABLE nc(z TEXT COLLATE NOCASE, y INTEGER);
CREATE INDEX ncz ON nc(z);
INSERT INTO t VALUES(1,50,'a',-1),(2,150,'b',2),(3,250,'c',-3),(4,60,'d',4);
INSERT INTO u VALUES('k1',10),('k2',20);
INSERT INTO w VALUES('w1',7),('w2',8);
INSERT INTO nc VALUES('Ab',1),('aB',2),('cd',3);"

MUTATE="UPDATE t SET v=v+100 WHERE id IN (1,2);
UPDATE t SET s=s||'x' WHERE id IN (2,3);
UPDATE t SET e=-e WHERE id IN (1,4);
DELETE FROM t WHERE id=4;
INSERT INTO t VALUES(5,75,'e',5);
UPDATE u SET b=b+1 WHERE a='k1';
INSERT INTO u VALUES('k3',30);
UPDATE w SET x=x*10 WHERE k='w1';
DELETE FROM nc WHERE z='cd';
INSERT INTO nc VALUES('CD',4);"

VERIFY_SQL="SELECT 'ic|'||(SELECT count(*) FROM pragma_integrity_check WHERE integrity_check='ok')||'|'||(SELECT count(*) FROM pragma_integrity_check);
SELECT 'iv|'||(SELECT count(*)||','||coalesce(sum(v),0) FROM t INDEXED BY iv)||'|'||(SELECT count(*)||','||coalesce(sum(v),0) FROM t NOT INDEXED);
SELECT 'us|'||(SELECT count(*)||','||coalesce(min(s),'-')||','||coalesce(max(s),'-') FROM t INDEXED BY us)||'|'||(SELECT count(*)||','||coalesce(min(s),'-')||','||coalesce(max(s),'-') FROM t NOT INDEXED);
SELECT 'pv|'||(SELECT count(*)||','||coalesce(sum(v),0) FROM t INDEXED BY pv WHERE v>100)||'|'||(SELECT count(*)||','||coalesce(sum(v),0) FROM t NOT INDEXED WHERE v>100);
SELECT 'ev|'||(SELECT count(*) FROM t INDEXED BY ev WHERE abs(e)>=1)||'|'||(SELECT count(*) FROM t NOT INDEXED WHERE abs(e)>=1);
SELECT 'ua|'||(SELECT count(*)||','||coalesce(min(a),'-') FROM u INDEXED BY sqlite_autoindex_u_1)||'|'||(SELECT count(*)||','||coalesce(min(a),'-') FROM u NOT INDEXED);
SELECT 'ub|'||(SELECT count(*)||','||coalesce(sum(b),0) FROM u INDEXED BY sqlite_autoindex_u_2)||'|'||(SELECT count(*)||','||coalesce(sum(b),0) FROM u NOT INDEXED);
SELECT 'w|'||(SELECT count(*)||','||coalesce(sum(x),0) FROM w)||'|'||(SELECT coalesce(count(k),0)||','||coalesce(sum(x),0) FROM w NOT INDEXED);
SELECT 'ncz|'||(SELECT count(*) FROM nc INDEXED BY ncz WHERE z='ab')||'|'||(SELECT count(*) FROM nc NOT INDEXED WHERE z='ab');"

verify() {
  local label="$1" db="$2" line lhs rhs name bad=""
  local out
  out=$(dltest_run_sql "$VERIFY_SQL" "$db")
  while IFS='|' read -r name lhs rhs; do
    [ -z "$name" ] && continue
    if [ "$lhs" != "$rhs" ]; then bad="$bad [$name: $lhs != $rhs]"; fi
  done <<EOF
$out
EOF
  if echo "$out" | grep -qE "Parse error|Runtime error|no such"; then
    bad="$bad [error: $(echo "$out" | grep -aE 'error|no such' | head -1)]"
  fi
  if [ -z "$bad" ]; then
    dltest_pass
  else
    dltest_fail "$label" "  $bad"
  fi
}

# Materialize HEAD on a copy so committed catalogs are independent of live state.
verify_commit() {
  local label="$1" db="$2"
  cp "$db" "$db.headcopy"
  dltest_run_sql "SELECT dolt_reset('--hard');" "$db.headcopy" > /dev/null
  verify "$label" "$db.headcopy"
  rm -f "$db.headcopy"
}

TDIR=$(mktemp -d /tmp/idxvc.XXXXXX)
trap 'rm -rf "$TDIR"' EXIT
N=0
newdb() { N=$((N+1)); DB="$TDIR/m$N.db"; }

scenario() { echo "--- $1 ---"; }

scenario "add -A + commit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_add('-A'); SELECT dolt_commit('-m','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_add('-A'); SELECT dolt_commit('-m','mut');" "$DB" > /dev/null
verify "addA_live" "$DB"; verify_commit "addA_commit" "$DB"

scenario "named add per table + commit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_add('-A'); SELECT dolt_commit('-m','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_add('t'); SELECT dolt_add('u'); SELECT dolt_add('w'); SELECT dolt_add('nc'); SELECT dolt_commit('-m','mut');" "$DB" > /dev/null
verify "namedadd_live" "$DB"; verify_commit "namedadd_commit" "$DB"

scenario "commit -am"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
verify "am_live" "$DB"; verify_commit "am_commit" "$DB"

scenario "partial staging then -am"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "UPDATE t SET v=v+100 WHERE id=1; SELECT dolt_add('t');
$MUTATE SELECT dolt_commit('-am','mix');" "$DB" > /dev/null
verify "partial_am_live" "$DB"; verify_commit "partial_am_commit" "$DB"

scenario "unstage all then recommit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_add('-A'); SELECT dolt_reset(); SELECT dolt_add('-A'); SELECT dolt_commit('-m','mut');" "$DB" > /dev/null
verify "unstage_all_live" "$DB"; verify_commit "unstage_all_commit" "$DB"

scenario "named unstage then recommit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_add('-A'); SELECT dolt_reset('t'); SELECT dolt_add('t'); SELECT dolt_commit('-m','mut');" "$DB" > /dev/null
verify "unstage_named_live" "$DB"; verify_commit "unstage_named_commit" "$DB"

scenario "reset --hard discards index-touching mutations"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_add('-A'); SELECT dolt_commit('-m','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_reset('--hard');" "$DB" > /dev/null
verify "reset_hard_live" "$DB"
result=$(dltest_run_sql "SELECT count(*) FROM t; SELECT count(*) FROM dolt_status;" "$DB")
dltest_assert_equal "reset_hard_restores_baseline" "$result" "4
0"

scenario "reset --soft one commit back, recommit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_reset('--soft','HEAD~1'); SELECT dolt_commit('-am','recommit');" "$DB" > /dev/null
verify "reset_soft_live" "$DB"; verify_commit "reset_soft_commit" "$DB"

scenario "branch checkout roundtrip"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('-b','side','HEAD~1'); SELECT dolt_checkout('main');" "$DB" > /dev/null
verify "checkout_roundtrip_live" "$DB"
BRANCH_VERIFY="SELECT dolt_checkout('side');
$VERIFY_SQL"
out=$(dltest_run_sql "$BRANCH_VERIFY" "$DB")
if echo "$out" | grep -qE "Parse error|Runtime error|no such"; then
  dltest_fail "checkout_old_branch" "  $(echo "$out" | grep -aE 'error|no such' | head -1)"
else
  dltest_pass
fi

scenario "divergent merge, disjoint index-touching edits"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base'); SELECT dolt_branch('side');" "$DB" > /dev/null
dltest_run_sql "UPDATE t SET v=v+100 WHERE id=1; INSERT INTO t VALUES(6,300,'f',6); SELECT dolt_commit('-am','main-side');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('side'); UPDATE t SET s=s||'y' WHERE id=3; INSERT INTO u VALUES('k9',90); SELECT dolt_commit('-am','side-side'); SELECT dolt_checkout('main');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_merge('side');" "$DB" > /dev/null
verify "merge_live" "$DB"; verify_commit "merge_commit" "$DB"

scenario "merge carrying index schema changes"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base'); SELECT dolt_branch('side');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('side'); CREATE INDEX ie ON t(e); DROP INDEX iv; SELECT dolt_add('-A'); SELECT dolt_commit('-m','idx-schema'); SELECT dolt_checkout('main');" "$DB" > /dev/null
dltest_run_sql "INSERT INTO t VALUES(7,80,'g',7); SELECT dolt_commit('-am','row'); SELECT dolt_merge('side');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM t INDEXED BY ie WHERE e>=0; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "merge_index_schema" "$result" "3
ok"

# Three-way row merge must honor NOCASE/DESC sort keys or probes miss theirs rows.
scenario "divergent merge maintains NOCASE and DESC secondary indexes"
newdb
dltest_run_sql "CREATE TABLE m(id INTEGER PRIMARY KEY, tx TEXT COLLATE NOCASE, n INTEGER);
CREATE INDEX mtx ON m(tx);
CREATE INDEX mn ON m(n DESC);
INSERT INTO m VALUES(1,'aaa',10),(2,'bbb',20),(3,'ccc',30),(4,'ddd',40);
SELECT dolt_commit('-Am','base'); SELECT dolt_branch('side');" "$DB" > /dev/null
dltest_run_sql "UPDATE m SET tx='MAIN1',n=15 WHERE id=1; UPDATE m SET tx='MAIN2',n=5 WHERE id=2; SELECT dolt_commit('-am','main-side');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('side'); UPDATE m SET tx='SIDE3',n=35 WHERE id=3; UPDATE m SET tx='SIDE4',n=45 WHERE id=4; SELECT dolt_commit('-am','side-side'); SELECT dolt_checkout('main');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_merge('side');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM m INDEXED BY mtx WHERE tx='side3';
SELECT count(*) FROM m NOT INDEXED WHERE tx='side3';
SELECT count(*) FROM m INDEXED BY mtx WHERE tx='main1';
SELECT group_concat(n) FROM (SELECT n FROM m INDEXED BY mn ORDER BY n DESC);
SELECT group_concat(n) FROM (SELECT n FROM m NOT INDEXED ORDER BY n DESC);
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "merge_nocase_desc_live" "$result" "1
1
1
45,35,15,5
45,35,15,5
ok"
result=$(dltest_run_sql "SELECT dolt_reset('--hard');
SELECT count(*) FROM m INDEXED BY mtx WHERE tx='side3';
SELECT group_concat(n) FROM (SELECT n FROM m INDEXED BY mn ORDER BY n DESC);
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "merge_nocase_desc_head" "$result" "0
1
45,35,15,5
ok"

scenario "cherry-pick an index-touching commit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base'); SELECT dolt_branch('side');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_checkout('side'); $MUTATE SELECT dolt_commit('-am','muts'); SELECT dolt_checkout('main');" "$DB" > /dev/null
CP=$(dltest_run_sql "SELECT commit_hash FROM dolt_log('side') LIMIT 1;" "$DB" | tail -1)
dltest_run_sql "SELECT dolt_cherry_pick('$CP');" "$DB" > /dev/null
verify "cherry_pick_live" "$DB"; verify_commit "cherry_pick_commit" "$DB"

scenario "revert an index-touching commit"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_revert('HEAD');" "$DB" > /dev/null
verify "revert_live" "$DB"; verify_commit "revert_commit" "$DB"
result=$(dltest_run_sql "SELECT count(*) FROM t;" "$DB")
dltest_assert_equal "revert_restores_rows" "$result" "4"

scenario "CREATE INDEX / DROP INDEX through commit and checkout"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "CREATE INDEX i2 ON t(e); DROP INDEX iv; SELECT dolt_commit('-Am','ddl');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_reset('--hard'); SELECT count(*) FROM t INDEXED BY i2 WHERE e>=-99; SELECT name FROM sqlite_master WHERE name='iv'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "index_ddl_commit" "$result" "0
4
ok"
result=$(dltest_run_sql "SELECT dolt_checkout('-b','old','HEAD~1'); SELECT count(*) FROM t INDEXED BY iv; SELECT name FROM sqlite_master WHERE name='i2'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "index_ddl_old_branch" "$result" "0
4
ok"

scenario "ALTER TABLE RENAME carries indexes"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "ALTER TABLE t RENAME TO t2; SELECT dolt_commit('-Am','rename');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_reset('--hard'); SELECT count(*) FROM t2 INDEXED BY iv; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "rename_carries_indexes" "$result" "0
4
ok"

scenario "clone/push/pull roundtrip preserves indexes"
newdb
REMOTE="file://$TDIR/rem$N.db"
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base'); SELECT dolt_remote('add','origin','$REMOTE'); SELECT dolt_push('origin','main');" "$DB" > /dev/null
CLONE="$TDIR/clone$N.db"
dltest_run_sql "SELECT dolt_clone('$REMOTE');" "$CLONE" > /dev/null
verify "clone_indexes" "$CLONE"
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut'); SELECT dolt_push('origin','main');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_pull('origin','main');" "$CLONE" > /dev/null
verify "pull_indexes" "$CLONE"

scenario "gc preserves index chunks"
newdb
dltest_run_sql "$FIXTURE SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "$MUTATE SELECT dolt_commit('-am','mut'); SELECT dolt_gc();" "$DB" > /dev/null
verify "gc_live" "$DB"; verify_commit "gc_commit" "$DB"

scenario "vtab shadows through staging surfaces"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft VALUES('alpha doc'),('beta doc');
CREATE VIRTUAL TABLE rt USING rtree(id, x1, x2);
INSERT INTO rt VALUES(1, 1.0, 2.0);
SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "INSERT INTO ft VALUES('gamma doc'); INSERT INTO rt VALUES(2, 5.0, 6.0);
SELECT dolt_add('ft'); SELECT dolt_add('rt'); SELECT dolt_commit('-m','named');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_reset('--hard');
SELECT count(*) FROM ft WHERE ft MATCH 'doc';
SELECT count(*) FROM rt WHERE x1>=4.0;
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_named_add_commit" "$result" "0
3
1
ok"
dltest_run_sql "INSERT INTO ft VALUES('delta doc'); SELECT dolt_commit('-am','am');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_reset('--hard'); SELECT count(*) FROM ft WHERE ft MATCH 'doc';" "$DB")
dltest_assert_equal "vtab_am_commit" "$result" "0
4"
dltest_run_sql "DROP TABLE ft; SELECT dolt_add('ft'); SELECT dolt_commit('-m','dropft');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_reset('--hard'); SELECT count(*) FROM sqlite_master WHERE name LIKE 'ft%'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_staged_drop" "$result" "0
0
ok"

scenario "vtab through branch checkout and clone"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('one doc');
SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
dltest_run_sql "INSERT INTO ft VALUES('two doc'); SELECT dolt_commit('-am','more');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('-b','old','HEAD~1'); SELECT count(*) FROM ft WHERE ft MATCH 'doc';" "$DB")
dltest_assert_equal "vtab_old_branch" "$result" "0
1"
REMOTE="file://$TDIR/vrem$N.db"
dltest_run_sql "SELECT dolt_checkout('main'); SELECT dolt_remote('add','origin','$REMOTE'); SELECT dolt_push('origin','main');" "$DB" > /dev/null
CLONE="$TDIR/vclone$N.db"
result=$(dltest_run_sql "SELECT dolt_clone('$REMOTE'); SELECT count(*) FROM ft WHERE ft MATCH 'doc'; PRAGMA integrity_check;" "$CLONE")
dltest_assert_equal "vtab_clone" "$result" "0
2
ok"

# Vtabs have no catalog entry; merged sqlite_master must keep their schema rows.
scenario "vtab survives clean three-way merge"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('base doc');
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side'); INSERT INTO t VALUES(2,'s'); SELECT dolt_commit('-am','side');
SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,'m'); SELECT dolt_commit('-am','main');
SELECT dolt_merge('side');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name='ft';
SELECT count(*) FROM ft WHERE ft MATCH 'doc';
SELECT count(*) FROM t; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_clean_merge" "$result" "1
1
3
ok"

scenario "vtab survives conflicted merge and resolve"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('base doc');
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side'); UPDATE t SET v='s' WHERE id=1; SELECT dolt_commit('-am','side');
SELECT dolt_checkout('main'); UPDATE t SET v='m' WHERE id=1; SELECT dolt_commit('-am','main');" "$DB" > /dev/null
result=$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
SELECT count(*) FROM sqlite_master WHERE name='ft';
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT length(dolt_commit('-Am','resolved'))=40;
SELECT count(*) FROM sqlite_master WHERE name='ft';" "$DB" | grep -v "^Error")
dltest_assert_equal "vtab_conflicted_merge" "$result" "1
0
1
1"
result=$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name='ft';
SELECT count(*) FROM ft WHERE ft MATCH 'doc'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_conflicted_merge_reopen" "$result" "1
1
ok"

scenario "vtab added on a branch is adopted by merge"
newdb
dltest_run_sql "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side');
CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('side doc');
SELECT dolt_commit('-Am','side adds ft');
SELECT dolt_checkout('main'); INSERT INTO t VALUES(2,'m'); SELECT dolt_commit('-am','main');
SELECT dolt_merge('side');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name='ft';
SELECT count(*) FROM ft WHERE ft MATCH 'doc'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_merge_adopt" "$result" "1
1
ok"

scenario "vtab dropped on a branch stays dropped after merge"
newdb
dltest_run_sql "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a');
CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('doomed doc');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side'); DROP TABLE ft; SELECT dolt_commit('-Am','side drops ft');
SELECT dolt_checkout('main'); INSERT INTO t VALUES(2,'m'); SELECT dolt_commit('-am','main');
SELECT dolt_merge('side');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM sqlite_master WHERE name LIKE 'ft%';
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_merge_drop_wins" "$result" "0
ok"

# Name-based checkout must take the vtab via its schema row and swap shadows.
scenario "table checkout discards working vtab changes"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('one doc');
SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
result=$(dltest_run_sql "INSERT INTO ft VALUES('two doc'); SELECT dolt_checkout('ft');
SELECT count(*) FROM ft WHERE ft MATCH 'doc';
INSERT INTO ft(ft) VALUES('integrity-check'); SELECT 'ftok'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_table_checkout_discard" "$result" "0
1
ftok
ok"

scenario "table checkout of a vtab from another branch"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('one doc');
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side');
INSERT INTO ft VALUES('two doc'); INSERT INTO t VALUES(2,'s');
SELECT dolt_commit('-am','side');
SELECT dolt_checkout('main');
SELECT dolt_checkout('side','ft');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM ft WHERE ft MATCH 'doc';
SELECT count(*) FROM t;
INSERT INTO ft(ft) VALUES('integrity-check'); SELECT 'ftok'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_table_checkout_from_branch" "$result" "2
1
ftok
ok"

scenario "named indexes on shadow tables reconcile through vtab checkout"
newdb
dltest_run_sql ".dbconfig defensive off
CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('one doc');
CREATE INDEX live_only ON ft_content(c0);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','source');
DROP INDEX live_only; CREATE INDEX source_only ON ft_content(c0);
INSERT INTO ft VALUES('two doc');
SELECT dolt_commit('-Am','source reindexed');
SELECT dolt_checkout('main');
SELECT dolt_checkout('source','ft');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT group_concat(name) FROM (SELECT name FROM sqlite_master WHERE type='index' AND tbl_name='ft_content' ORDER BY name);
SELECT count(*) FROM ft WHERE ft MATCH 'doc';
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_shadow_index_reconcile" "$result" "source_only
2
ok"

scenario "table checkout restores a dropped vtab from history"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE ft USING fts5(body); INSERT INTO ft VALUES('one doc');
CREATE VIRTUAL TABLE rt USING rtree(id, x1, x2); INSERT INTO rt VALUES(1, 0.0, 1.0);
SELECT dolt_commit('-Am','base');
DROP TABLE ft; DROP TABLE rt;
SELECT dolt_commit('-Am','drop both');
SELECT dolt_checkout('HEAD~1','ft','rt');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM ft WHERE ft MATCH 'doc';
SELECT rtreecheck('main','rt');
INSERT INTO ft(ft) VALUES('integrity-check'); SELECT 'ftok'; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vtab_table_checkout_restore_dropped" "$result" "1
ok
ftok
ok"

scenario "new indexed tables staged individually"
for count in 4 12 24; do
  canonical_hash=""
  for mode in all individual reverse; do
    newdb
    setup=""
    stage=""
    probes=""
    expected=""
    for ((i=0; i<count; i++)); do
      setup="$setup CREATE TABLE items_$i(id TEXT PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO items_$i VALUES('base_$i','label_$i');"
      if [ "$mode" = reverse ]; then
        stage="SELECT dolt_add('items_$i'); $stage"
      else
        stage="$stage SELECT dolt_add('items_$i');"
      fi
      probes="$probes SELECT id FROM items_$i INDEXED BY sqlite_autoindex_items_${i}_2 WHERE label='label_$i';"
      expected="${expected}base_$i
"
    done
    if [ "$mode" = all ]; then stage="SELECT dolt_add('-A');"; fi
    result=$(dltest_run_sql ".bail on
$setup
$stage
SELECT dolt_commit('-m','initial');
$probes
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
$probes
PRAGMA integrity_check;" "$DB")
    dltest_assert_equal "${mode}_${count}_exit" "$?" "0"
    dltest_assert_equal "${mode}_${count}_checkout" "$(echo "$result" | tail -n $((count+1)))" "${expected}ok"
    result=$(dltest_run_sql ".bail on
$probes
PRAGMA integrity_check;" "$DB@feature")
    dltest_assert_equal "${mode}_${count}_reopen" "$result" "${expected}ok"
    hash=$(dltest_run_sql "SELECT dolt_hashof_db('HEAD');" "$DB@feature")
    if [ "$mode" = all ]; then canonical_hash="$hash"; fi
    dltest_assert_equal "${mode}_${count}_canonical" "$hash" "$canonical_hash"
    result=$(dltest_run_sql "INSERT INTO items_0 VALUES('duplicate','label_0');" "$DB@feature")
    dltest_assert_equal "${mode}_${count}_unique_exit" "$?" "1"
    dltest_assert_match "${mode}_${count}_unique_error" "$result" "UNIQUE constraint failed"
    staged_hash=$(dltest_run_sql "SELECT dolt_hashof_db('STAGED');" "$DB@feature")
    result=$(dltest_run_sql "SELECT dolt_add('items_0','missing_table');" "$DB@feature")
    dltest_assert_equal "${mode}_${count}_missing_add_exit" "$?" "1"
    dltest_assert_equal "${mode}_${count}_missing_add_atomic" "$(dltest_run_sql "SELECT dolt_hashof_db('STAGED');" "$DB@feature")" "$staged_hash"
    REMOTE="file://$TDIR/incremental$N.db"
    result=$(dltest_run_sql ".bail on
SELECT dolt_remote('add','origin','$REMOTE');
SELECT dolt_push('origin','feature');" "$DB@feature")
    dltest_assert_equal "${mode}_${count}_push_exit" "$?" "0"
    CLONE="$TDIR/incremental_clone$N.db"
    result=$(dltest_run_sql ".bail on
SELECT dolt_clone('$REMOTE');
$probes
PRAGMA integrity_check;" "$CLONE")
    dltest_assert_equal "${mode}_${count}_clone_exit" "$?" "0"
    dltest_assert_equal "${mode}_${count}_clone_indexes" "$(echo "$result" | tail -n $((count+1)))" "${expected}ok"
  done
done

scenario "commit -am preserves staged-only indexes across numbering changes"
setup=""
for ((i=0; i<12; i++)); do
  setup="$setup CREATE TABLE items_$i(id TEXT PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO items_$i VALUES('base_$i','label_$i');"
done
for staged in 0 10; do
  newdb
  result=$(dltest_run_sql ".bail on
CREATE TABLE z(id TEXT PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO z VALUES('z','z');
SELECT dolt_commit('-Am','base');
$setup
SELECT dolt_add('items_$staged');
UPDATE items_$staged SET label='unstaged';
UPDATE z SET label='zz';
SELECT dolt_commit('-am','mixed');
SELECT dolt_checkout('-b','snapshot');
SELECT dolt_reset('--hard');
SELECT id FROM items_$staged INDEXED BY sqlite_autoindex_items_${staged}_2 WHERE label='unstaged';
SELECT id FROM z INDEXED BY sqlite_autoindex_z_2 WHERE label='zz';
SELECT count(*) FROM sqlite_master WHERE type='table' AND name LIKE 'items_%';
PRAGMA integrity_check;" "$DB")
  dltest_assert_equal "am_staged_${staged}_exit" "$?" "0"
  dltest_assert_equal "am_staged_${staged}_indexes" "$(echo "$result" | tail -n 4)" "base_$staged
z
1
ok"
done

scenario "duplicate named add arguments"
newdb
result=$(dltest_run_sql ".bail on
CREATE TABLE t(id TEXT PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO t VALUES('t','label');
CREATE VIRTUAL TABLE ft USING fts5(body);
INSERT INTO ft VALUES('one doc');
SELECT dolt_add('t','T','t');
SELECT dolt_add('ft','FT','ft');
SELECT dolt_commit('-m','duplicates');
SELECT dolt_checkout('-b','snapshot');
SELECT id FROM t INDEXED BY sqlite_autoindex_t_2 WHERE label='label';
SELECT count(*) FROM ft WHERE ft MATCH 'doc';
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "duplicate_named_add_exit" "$?" "0"
dltest_assert_equal "duplicate_named_add_commit" "$(echo "$result" | tail -n 3)" "t
1
ok"
result=$(dltest_run_sql "SELECT id FROM t INDEXED BY sqlite_autoindex_t_2 WHERE label='label';
SELECT count(*) FROM ft WHERE ft MATCH 'doc';
PRAGMA integrity_check;" "$DB@snapshot")
dltest_assert_equal "duplicate_named_add_reopen" "$result" "t
1
ok"

scenario "mixed foreign keys, indexes, and shadow tables preserve staging boundary"
newdb
mixed_setup="PRAGMA foreign_keys=ON;
CREATE TABLE parents(id TEXT PRIMARY KEY, code TEXT UNIQUE, label TEXT);
CREATE INDEX parent_label_nocase ON parents(label COLLATE NOCASE);
CREATE TABLE children(id TEXT PRIMARY KEY, parent_id TEXT NOT NULL,
  slug TEXT UNIQUE, score INTEGER CHECK(score>=0),
  FOREIGN KEY(parent_id) REFERENCES parents(id) ON UPDATE CASCADE ON DELETE CASCADE);
CREATE INDEX child_parent_score ON children(parent_id,score DESC) WHERE score>=0;
CREATE VIRTUAL TABLE notes USING fts5(body);
CREATE VIRTUAL TABLE boxes USING rtree(id,x1,x2,y1,y2);
INSERT INTO parents VALUES('p1','c1','Alpha'),('p2','c2','Beta');
INSERT INTO children VALUES('k1','p1','s1',10),('k2','p2','s2',20);
INSERT INTO notes VALUES('base document');
INSERT INTO boxes VALUES(1,0,1,0,1);"
mixed_stage="SELECT dolt_add('notes');
SELECT dolt_add('children');
SELECT dolt_add('boxes');
SELECT dolt_add('parents');"
for ((i=0; i<8; i++)); do
  mixed_setup="$mixed_setup
CREATE TABLE mix_$i(id TEXT PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO mix_$i VALUES('m$i','ml$i');"
  mixed_stage="$mixed_stage SELECT dolt_add('mix_$((7-i))');"
done
result=$(dltest_run_sql ".bail on
$mixed_setup
$mixed_stage
SELECT dolt_hashof_db('STAGED');" "$DB")
dltest_assert_equal "mixed_stage_exit" "$?" "0"
mixed_staged_hash=$(echo "$result" | tail -n 1)
result=$(dltest_run_sql ".bail on
PRAGMA foreign_keys=ON;
UPDATE parents SET label='Working Alpha' WHERE id='p1';
UPDATE children SET slug='working-s1' WHERE id='k1';
INSERT INTO notes VALUES('working document');
INSERT INTO boxes VALUES(2,2,3,2,3);
UPDATE mix_3 SET label='working-ml3';
CREATE TABLE extra(id TEXT PRIMARY KEY, label TEXT UNIQUE);
INSERT INTO extra VALUES('e','extra');
SELECT dolt_hashof_db('STAGED');" "$DB")
dltest_assert_equal "mixed_working_mutation_exit" "$?" "0"
dltest_assert_equal "mixed_staged_snapshot_stable" "$(echo "$result" | tail -n 1)" "$mixed_staged_hash"
result=$(dltest_run_sql ".bail on
SELECT dolt_commit('-m','staged snapshot');
SELECT dolt_hashof_db('HEAD');
SELECT dolt_checkout('-b','snapshot');
PRAGMA foreign_keys=ON;
SELECT label FROM parents INDEXED BY parent_label_nocase
 WHERE label='alpha' COLLATE NOCASE;
SELECT slug FROM children INDEXED BY sqlite_autoindex_children_2 WHERE slug='s1';
SELECT score FROM children INDEXED BY child_parent_score
 WHERE parent_id='p2' AND score>=0;
SELECT count(*) FROM notes WHERE notes MATCH 'document';
SELECT rtreecheck('main','boxes');
SELECT count(*) FROM boxes WHERE x1>=0;
SELECT label FROM mix_3 INDEXED BY sqlite_autoindex_mix_3_2 WHERE label='ml3';
SELECT count(*) FROM sqlite_master WHERE type='table' AND name='extra';
SELECT count(*) FROM pragma_foreign_key_check;
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "mixed_commit_checkout_exit" "$?" "0"
dltest_assert_equal "mixed_commit_matches_staged" "$(echo "$result" | grep -E '^[0-9a-f]{40}$' | tail -n 1)" "$mixed_staged_hash"
dltest_assert_equal "mixed_commit_snapshot" "$(echo "$result" | tail -n 10)" "Alpha
s1
20
1
ok
1
ml3
0
0
ok"
mixed_snapshot_hash=$(dltest_run_sql "SELECT dolt_hashof_db('WORKING');" "$DB@snapshot")
result=$(dltest_run_sql "PRAGMA foreign_keys=ON;
INSERT INTO children VALUES('bad','missing','bad',1);" "$DB@snapshot")
dltest_assert_equal "mixed_fk_failure_exit" "$?" "1"
dltest_assert_match "mixed_fk_failure_error" "$result" "FOREIGN KEY constraint failed"
result=$(dltest_run_sql "INSERT INTO parents VALUES('p3','c1','Duplicate');" "$DB@snapshot")
dltest_assert_equal "mixed_unique_failure_exit" "$?" "1"
dltest_assert_match "mixed_unique_failure_error" "$result" "UNIQUE constraint failed"
result=$(dltest_run_sql "INSERT INTO boxes VALUES(9,5,4,0,1);" "$DB@snapshot")
dltest_assert_equal "mixed_rtree_failure_exit" "$?" "1"
dltest_assert_match "mixed_rtree_failure_error" "$result" "rtree constraint failed"
dltest_assert_equal "mixed_failures_leave_snapshot_unchanged" "$(dltest_run_sql "SELECT dolt_hashof_db('WORKING');" "$DB@snapshot")" "$mixed_snapshot_hash"
result=$(dltest_run_sql ".bail on
PRAGMA foreign_keys=ON;
SELECT label FROM parents WHERE id='p1';
SELECT slug FROM children WHERE id='k1';
SELECT count(*) FROM notes;
SELECT count(*) FROM boxes;
SELECT label FROM mix_3 WHERE id='m3';
SELECT count(*) FROM extra;" "$DB@main")
dltest_assert_equal "mixed_working_after_staged_commit" "$result" "Working Alpha
working-s1
2
2
working-ml3
1"
result=$(dltest_run_sql ".bail on
SELECT dolt_commit('-am','tracked working edits');
SELECT dolt_checkout('-b','updated');
PRAGMA foreign_keys=ON;
SELECT label FROM parents WHERE id='p1';
SELECT slug FROM children WHERE id='k1';
SELECT count(*) FROM notes;
SELECT rtreecheck('main','boxes');
SELECT count(*) FROM boxes;
SELECT label FROM mix_3 WHERE id='m3';
SELECT count(*) FROM sqlite_master WHERE type='table' AND name='extra';
SELECT count(*) FROM pragma_foreign_key_check;
PRAGMA integrity_check;" "$DB@main")
dltest_assert_equal "mixed_am_exit" "$?" "0"
dltest_assert_equal "mixed_am_commit" "$(echo "$result" | tail -n 9)" "Working Alpha
working-s1
2
ok
2
working-ml3
0
0
ok"
result=$(dltest_run_sql ".bail on
PRAGMA foreign_keys=ON;
SELECT label FROM parents INDEXED BY parent_label_nocase
 WHERE label='working alpha' COLLATE NOCASE;
SELECT slug FROM children INDEXED BY sqlite_autoindex_children_2
 WHERE slug='working-s1';
SELECT count(*) FROM notes WHERE notes MATCH 'working';
SELECT rtreecheck('main','boxes');
SELECT count(*) FROM pragma_foreign_key_check;
PRAGMA integrity_check;" "$DB@updated")
dltest_assert_equal "mixed_am_reopen" "$result" "Working Alpha
working-s1
1
ok
0
ok"

dltest_finish
