#!/bin/bash
# %_base rows merge; built %_idx segments conflict and recover via rebuild.
DLTEST_TIMEOUT=30
. "$(dirname "$0")/lib/doltlite_test_common.sh"

# V1=[1,0,0,0] V2=[0,1,0,0] V3=[0,0,1,0] V4=[0,0,0,1]
V1="x'0000803f000000000000000000000000'"
V2="x'000000000000803f0000000000000000'"
V3="x'00000000000000000000803f00000000'"
V4="x'0000000000000000000000000000803f'"

TDIR="$DLTEST_TMPDIR"
N=0
newdb() { N=$((N+1)); DB="$TDIR/v$N.db"; }

scenario() { echo "--- $1 ---"; }

scenario "built in: no .load required"
newdb
result=$(dltest_run_sql "SELECT vec1_info() LIKE 'version%';
CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1), (2, $V2), (3, $V3);
SELECT rowid FROM t($V1, '{k: 1}');
SELECT count(*) FROM sqlite_master WHERE name LIKE 't\_%' ESCAPE '\';
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_builtin_smoke" "$result" "1
1
6
ok"

scenario "flat index: commit, branch isolation, historical KNN"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1), (2, $V2);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','two vectors');
SELECT dolt_checkout('-b','side');
INSERT INTO t(rowid, vector) VALUES (3, $V3);
SELECT dolt_commit('-am','side adds 3');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V3, '{k: 1}'); PRAGMA integrity_check;" "$DB/side")
dltest_assert_equal "vec1_branch_knn" "$result" "3
ok"
result=$(dltest_run_sql "SELECT rowid FROM t($V3, '{k: 1}'); SELECT count(*) FROM t_base;" "$DB")
dltest_assert_equal "vec1_main_isolated" "$result" "1
2"

scenario "trained model: bucketed KNN through reset --hard"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1), (2, $V2), (3, $V3), (4, $V4);
CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 2, distance: \"l2\"}') FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
SELECT dolt_commit('-Am','trained');" "$DB" > /dev/null
dltest_run_sql "INSERT INTO t(rowid, vector) VALUES (9, $V4); SELECT dolt_reset('--hard');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V4, '{k: 1, nprobe: 2}');
SELECT count(*) FROM t_base; PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_trained_reset_hard" "$result" "4
4
ok"

scenario "raw bases row-merge across branches"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','left'); INSERT INTO t(rowid, vector) VALUES (10, $V2);
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (20, $V3);
SELECT dolt_commit('-am','right');
SELECT dolt_checkout('left');
SELECT dolt_merge('right');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT count(*) FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT rowid FROM t($V3, '{k: 1}'); PRAGMA integrity_check;" "$DB/left")
dltest_assert_equal "vec1_raw_base_merges" "$result" "3
20
ok"

scenario "built indexes conflict on derived segments; source-table rebuild recovers"
newdb
dltest_run_sql "CREATE TABLE docs(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO docs VALUES (1, $V1), (2, $V2);
CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) SELECT id, v FROM docs;
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','built');
SELECT dolt_checkout('-b','left');
INSERT INTO docs VALUES (10, $V3); INSERT INTO t(rowid, vector) VALUES (10, $V3);
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO docs VALUES (20, $V4); INSERT INTO t(rowid, vector) VALUES (20, $V4);
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left');
BEGIN;
SELECT dolt_merge('right');
SELECT count(*) > 0 FROM dolt_conflicts;
ROLLBACK;" "$DB" | grep -cE "^1$|conflict")
dltest_assert_equal "vec1_built_index_conflicts" "$result" "2"
dltest_run_sql "SELECT dolt_checkout('left');
BEGIN;
SELECT dolt_merge('right');
SELECT CASE WHEN (SELECT count(*) FROM dolt_conflicts)>0
  THEN dolt_conflicts_resolve('--ours', (SELECT \"table\" FROM dolt_conflicts LIMIT 1)) END;
SELECT CASE WHEN (SELECT count(*) FROM dolt_conflicts)>0
  THEN dolt_conflicts_resolve('--ours', (SELECT \"table\" FROM dolt_conflicts LIMIT 1)) END;
DROP TABLE t;
CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) SELECT id, v FROM docs;
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','merged and rebuilt from docs');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V3, '{k: 1}');
SELECT rowid FROM t($V4, '{k: 1}');
SELECT count(*) FROM docs; PRAGMA integrity_check;" "$DB/left")
dltest_assert_equal "vec1_source_rebuild_recovers_both" "$result" "10
20
4
ok"

scenario "PQ config: base stays authoritative, merges are lossless"
newdb
python3 -c "
import struct, random
random.seed(3)
with open('$TDIR/pq600.sql','w') as f:
    for i in range(1, 601):
        v = [random.uniform(-1,1) for _ in range(8)]
        blob = ''.join(f'{b:02x}' for b in struct.pack('<8f', *v))
        f.write(f\"INSERT INTO t(rowid, vector) VALUES ({i}, x'{blob}');\n\")
"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/pq600.sql
CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
SELECT dolt_commit('-Am','built PQ index');
SELECT dolt_checkout('-b','left');
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (8001, x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f');
SELECT dolt_commit('-am','right, same bucket');" "$DB" > /dev/null
# codesize>0 keeps vectors in %_base; merge rebuilds from it.
result=$(dltest_run_sql "SELECT dolt_checkout('left');
SELECT length(dolt_merge('right'))=40;
SELECT count(*) FROM dolt_conflicts;
SELECT (SELECT count(*) FROM t_base WHERE id IN (7001,8001))
    || '|' || (SELECT count(*) FROM t_base WHERE length(vector)=32);" "$DB")
dltest_assert_equal "vec1_pq_auto_merge" "$result" "0
1
0
2|602"
# PQ k=1 may return the other same-bucket row.
result=$(dltest_run_sql "SELECT count(*) FROM t(x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f', '{k: 16, nprobe: 8}') WHERE rowid=7001;
SELECT count(*) FROM t(x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f', '{k: 16, nprobe: 8}') WHERE rowid=8001;
SELECT message FROM dolt_log LIMIT 1;
PRAGMA integrity_check;" "$DB/left")
dltest_assert_equal "vec1_pq_lossless_merge" "$result" "1
1
Merge branch 'right' into left
ok"

scenario "uncompressed configs still conflict loudly"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','flat built');
SELECT dolt_checkout('-b','left'); INSERT INTO t(rowid, vector) VALUES (10, $V2);
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (20, $V3);
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
# Migrated bases hold buckets, not vectors; auto-resolve would drop data.
result=$(dltest_run_sql "SELECT dolt_checkout('left'); SELECT dolt_merge('right');" "$DB" | grep -c "conflict")
dltest_assert_equal "vec1_flat_guard_stays_loud" "$result" "1"

scenario "a missing stored model disables the automation"
newdb
python3 -c "
import struct, random
random.seed(3)
with open('$TDIR/gate600.sql','w') as f:
    for i in range(1, 601):
        v = [random.uniform(-1,1) for _ in range(8)]
        blob = ''.join(f'{b:02x}' for b in struct.pack('<8f', *v))
        f.write(f\"INSERT INTO t(rowid, vector) VALUES ({i}, x'{blob}');\n\")
"
# NULL rebuild keeps the current model; missing model stays conflicted.
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/gate600.sql
CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
SELECT dolt_commit('-Am','built');
SELECT dolt_checkout('-b','left');
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
.dbconfig defensive off
DELETE FROM t_model WHERE id=1;
SELECT dolt_commit('-am','left, model removed');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (8001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left'); SELECT dolt_merge('right');" "$DB" | grep -c "conflict")
dltest_assert_equal "vec1_missing_model_stays_loud" "$result" "1"

scenario "a user-table conflict keeps every conflict manual"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO u VALUES (1,'base');
INSERT INTO t(rowid, vector) VALUES (1, $V1), (2, $V2);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','left');
INSERT INTO t(rowid, vector) VALUES (10, $V3); UPDATE u SET v='left' WHERE id=1;
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (20, $V4); UPDATE u SET v='right' WHERE id=1;
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left');
BEGIN;
SELECT dolt_merge('right');
SELECT count(*) FROM dolt_conflicts WHERE \"table\"='u';
ROLLBACK;" "$DB" | grep -cE "^1$|conflict")
dltest_assert_equal "vec1_mixed_conflicts_stay_manual" "$result" "2"

scenario "rebuild is deterministic across insert orders"
newdb
DB2="$TDIR/det2.db"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1), (2, $V2), (3, $V3), (4, $V4);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');" "$DB" > /dev/null
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (4, $V4), (3, $V3), (2, $V2), (1, $V1);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');" "$DB2" > /dev/null
A=$(dltest_run_sql "SELECT id, bucket, first, last, hex(val) FROM t_idx ORDER BY id;" "$DB")
B=$(dltest_run_sql "SELECT id, bucket, first, last, hex(val) FROM t_idx ORDER BY id;" "$DB2")
if [ -n "$A" ] && [ "$A" = "$B" ]; then
  dltest_pass
else
  dltest_fail "vec1_rebuild_deterministic" "  idx dumps differ or empty"
fi

scenario "table-level checkout of a vec1 table"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side');
INSERT INTO t(rowid, vector) VALUES (2, $V2);
SELECT dolt_commit('-am','side');
SELECT dolt_checkout('main');
SELECT dolt_checkout('side','t');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V2, '{k: 1}'); PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_table_checkout" "$result" "2
ok"

scenario "clone and pull carry the vector index"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1), (2, $V2);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','base');" "$DB" > /dev/null
REMOTE="file://$TDIR/rem$N.db"
dltest_run_sql "SELECT dolt_remote('add','origin','$REMOTE'); SELECT dolt_push('origin','main');" "$DB" > /dev/null
CLONE="$TDIR/clone$N.db"
dltest_run_sql "SELECT dolt_clone('$REMOTE');" "$CLONE" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V2, '{k: 1}'); PRAGMA integrity_check;" "$CLONE")
dltest_assert_equal "vec1_clone" "$result" "2
ok"
dltest_run_sql "INSERT INTO t(rowid, vector) VALUES (3, $V3); SELECT dolt_commit('-am','more');
SELECT dolt_push('origin','main');" "$DB" > /dev/null
dltest_run_sql "SELECT dolt_pull('origin','main');" "$CLONE" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V3, '{k: 1}');" "$CLONE")
dltest_assert_equal "vec1_pull" "$result" "3"

scenario "gc keeps live segments and history reachable"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1), (2, $V2);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','base');
INSERT INTO t(rowid, vector) VALUES (3, $V3);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-am','rebuilt');
SELECT dolt_branch('old','HEAD~1');
SELECT dolt_gc();" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V3, '{k: 1}'); PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_gc_live" "$result" "3
ok"
result=$(dltest_run_sql "SELECT count(*) FROM t_base; SELECT rowid FROM t($V1, '{k: 1}');" "$DB/old")
dltest_assert_equal "vec1_gc_history" "$result" "2
1"

scenario "drop and restore from history"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','base');
DROP TABLE t;
SELECT dolt_commit('-Am','dropped');
SELECT dolt_checkout('HEAD~1','t');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t($V1, '{k: 1}'); PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_drop_restore" "$result" "1
ok"

# Train needs >=512 vectors. gen600 <file> [table] [meta]
gen600() {
  python3 -c "
import struct, random
random.seed(3)
tbl = '$2' or 't'
meta = '$3' == 'meta'
with open('$1','w') as f:
    for i in range(1, 601):
        v = [random.uniform(-1,1) for _ in range(8)]
        blob = ''.join(f'{b:02x}' for b in struct.pack('<8f', *v))
        if meta:
            f.write(f\"INSERT INTO {tbl}(rowid, vector, c0) VALUES ({i}, x'{blob}', {i%7});\n\")
        else:
            f.write(f\"INSERT INTO {tbl}(rowid, vector) VALUES ({i}, x'{blob}');\n\")
"
}
PQ_BUILD="CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));"

scenario "deletes merge against inserts and survive the rebuild"
newdb
gen600 "$TDIR/w600.sql"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/w600.sql
$PQ_BUILD
SELECT dolt_commit('-Am','built');
SELECT dolt_checkout('-b','left');
DELETE FROM t WHERE rowid = (SELECT rowid FROM t(x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f', '{k:1, nprobe:8}'));
SELECT dolt_commit('-am','left deletes the target bucket neighbor');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','right inserts into that bucket');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left');
SELECT length(dolt_merge('right'))=40;
SELECT count(*) FROM t_base;
SELECT rowid FROM t(x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f', '{k:1, nprobe:8}');
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_delete_vs_insert_merge" "$result" "0
1
600
7001
ok"

scenario "both branches retraining converges on ours' model"
newdb
gen600 "$TDIR/w600.sql"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/w600.sql
$PQ_BUILD
SELECT dolt_commit('-Am','built');
SELECT dolt_checkout('-b','left');
INSERT INTO m SELECT 2, vec1_train(vector, '{nbucket: 4, codesize: 4, distance: \"l2\"}') FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', (SELECT v FROM m WHERE id=2));
SELECT dolt_commit('-am','left retrains nbucket=4');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO m SELECT 3, vec1_train(vector, '{nbucket: 16, codesize: 4, distance: \"l2\"}') FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', (SELECT v FROM m WHERE id=3));
SELECT dolt_commit('-am','right retrains nbucket=16');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left');
SELECT length(dolt_merge('right'))=40;
SELECT count(DISTINCT bucket) FROM t_idx;
SELECT rowid FROM t((SELECT vector FROM t_base WHERE id=42), '{k:1, nprobe:16}');
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_dual_retrain_ours_model" "$result" "0
1
4
42
ok"

scenario "two vector tables rebuild in one merge"
newdb
gen600 "$TDIR/wa600.sql" a
gen600 "$TDIR/wb600.sql" b
dltest_run_sql "CREATE VIRTUAL TABLE a USING vec1(vector);
CREATE VIRTUAL TABLE b USING vec1(vector);
.read $TDIR/wa600.sql
.read $TDIR/wb600.sql
CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM a_base;
INSERT INTO a(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
INSERT INTO b(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
SELECT dolt_commit('-Am','two built tables');
SELECT dolt_checkout('-b','left');
INSERT INTO a(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
INSERT INTO b(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO a(rowid, vector) VALUES (8001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
INSERT INTO b(rowid, vector) VALUES (8001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left');
CREATE TEMP TABLE vec1_premerge(a TEXT, b TEXT);
INSERT INTO vec1_premerge VALUES(dolt_hashof_table('a_idx'), dolt_hashof_table('b_idx'));
SELECT length(dolt_merge('right'))=40;
SELECT (dolt_hashof_table('a_idx') != (SELECT a FROM vec1_premerge))
    || '|' || (dolt_hashof_table('b_idx') != (SELECT b FROM vec1_premerge));
SELECT (SELECT count(*) FROM a_base WHERE rowid IN (7001,8001))
    || '|' || (SELECT count(*) FROM b_base WHERE rowid IN (7001,8001));
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_multi_table_merge" "$result" "0
1
1|1
2|2
ok"

scenario "one ineligible table keeps the whole merge manual"
newdb
gen600 "$TDIR/wa600.sql" a
dltest_run_sql "CREATE VIRTUAL TABLE a USING vec1(vector);
CREATE VIRTUAL TABLE f USING vec1(vector);
.read $TDIR/wa600.sql
CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM a_base;
INSERT INTO a(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
INSERT INTO f(rowid, vector) VALUES (1, x'0000803f000000000000000000000000');
INSERT INTO f(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','one PQ one flat');
SELECT dolt_checkout('-b','left');
INSERT INTO a(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
INSERT INTO f(rowid, vector) VALUES (10, x'000000000000803f0000000000000000');
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO a(rowid, vector) VALUES (8001, x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f');
INSERT INTO f(rowid, vector) VALUES (20, x'00000000000000000000803f00000000');
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left'); SELECT dolt_merge('right');" "$DB" | grep -c "conflict")
dltest_assert_equal "vec1_mixed_eligibility_stays_loud" "$result" "1"

scenario "cherry-pick and revert carry vector content"
newdb
gen600 "$TDIR/w600.sql"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/w600.sql
$PQ_BUILD
SELECT dolt_commit('-Am','built');
SELECT dolt_checkout('-b','side');
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','side adds 7001');
SELECT dolt_checkout('main');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT length(dolt_cherry_pick(dolt_hashof('side')))>0;
SELECT rowid FROM t(x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f', '{k:1, nprobe:8}');
SELECT length(dolt_revert('HEAD'))>0;
SELECT count(*) FROM t_base;
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_cherry_pick_revert" "$result" "1
7001
1
600
ok"

scenario "a conflicting cherry-pick stays manual"
# Flat builds cannot auto-absorb; cherry-pick never rebuilds. Dual inserts avoid platform-sensitive PQ buckets.
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES (1, $V1);
INSERT INTO t(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am','flat built');
SELECT dolt_checkout('-b','side');
INSERT INTO t(rowid, vector) VALUES (10, $V2);
SELECT dolt_commit('-am','side');
SELECT dolt_checkout('main');
INSERT INTO t(rowid, vector) VALUES (20, $V3);
SELECT dolt_commit('-am','main');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_cherry_pick(dolt_hashof('side'));" "$DB" | grep -c "conflict")
dltest_assert_equal "vec1_cherry_pick_conflict_stays_loud" "$result" "1"

scenario "rebase replays vector commits"
newdb
gen600 "$TDIR/w600.sql"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/w600.sql
$PQ_BUILD
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-Am','built');
SELECT dolt_checkout('-b','side');
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','side vector');
SELECT dolt_checkout('main');
INSERT INTO u VALUES (1, 'main moved');
SELECT dolt_commit('-am','main move');
SELECT dolt_checkout('side');
SELECT dolt_rebase('main');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT rowid FROM t(x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f', '{k:1, nprobe:8}');
SELECT v FROM u WHERE id=1;
PRAGMA integrity_check;" "$DB/side")
dltest_assert_equal "vec1_rebase" "$result" "7001
main moved
ok"

scenario "metadata columns rebuild through the automatic merge"
newdb
gen600 "$TDIR/wm600.sql" t meta
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector, c0);
.read $TDIR/wm600.sql
$PQ_BUILD
SELECT dolt_commit('-Am','built with meta');
SELECT dolt_checkout('-b','left');
INSERT INTO t(rowid, vector, c0) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f', 3);
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector, c0) VALUES (8001, x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f', 5);
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('left');
SELECT length(dolt_merge('right'))=40;
SELECT rowid FROM t(x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f','{k:5, nprobe:8}') WHERE c0=3 LIMIT 1;
SELECT rowid FROM t(x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f','{k:5, nprobe:8}') WHERE c0=5 LIMIT 1;
PRAGMA integrity_check;" "$DB")
dltest_assert_equal "vec1_meta_columns_auto_merge" "$result" "0
1
7001
8001
ok"

scenario "uncompressed vec1 non-conflicting dual shadow edits are refused"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
INSERT INTO t(rowid, vector) VALUES
  (1, $V1), (2, $V1), (3, $V1), (4, $V1),
  (5, $V4), (6, $V4), (7, $V4), (8, $V4);
CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 2, distance: \"l2\"}') FROM t_base;
INSERT INTO t(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
SELECT dolt_commit('-Am','trained uncompressed');
SELECT dolt_checkout('-b','left');
INSERT INTO t(rowid, vector) VALUES (10, $V1);
SELECT dolt_commit('-am','left');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (20, $V4);
SELECT dolt_commit('-am','right');" "$DB" > /dev/null
# Uncompressed trained vec1 touches different buckets (0 conflicts) and must refuse
# rather than silently committing a row-merged index.
result=$(dltest_run_sql "SELECT dolt_checkout('left'); SELECT dolt_merge('right');" "$DB")
dltest_assert_match "vec1_uncompressed_no_silent_merge" "$result" "cannot be rebuilt"

scenario "eligibility checks merged catalog when theirs removes stored model"
newdb
gen600 "$TDIR/w600m.sql"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/w600m.sql
$PQ_BUILD
SELECT dolt_commit('-Am','built');
SELECT dolt_checkout('-b','left');
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am','left keeps model');
SELECT dolt_checkout('main'); SELECT dolt_checkout('-b','right');
INSERT INTO t(rowid, vector) VALUES (8001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
.dbconfig defensive off
DELETE FROM t_model WHERE id=1;
SELECT dolt_commit('-am','right removes model');" "$DB" > /dev/null
# ours (left) still has t_model id=1, but merged catalog lacks it -> must NOT auto-merge.
result=$(dltest_run_sql "SELECT dolt_checkout('left'); SELECT dolt_merge('right');" "$DB")
dltest_assert_match "vec1_theirs_missing_model_not_auto_merged" "$result" "cannot be rebuilt|conflict"

scenario "delete/modify merge conflict on vec1 keeps vtab DDL and unmodified shadows (#5992)"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING vec1(vector);
INSERT INTO v(rowid, vector) VALUES (1, $V1), (2, $V2);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','side');
DROP TABLE v;
SELECT dolt_commit('-Am','drop v');
SELECT dolt_checkout('main');
INSERT INTO v(rowid, vector) VALUES (3, $V3);
SELECT dolt_commit('-Am','modify v');" "$DB" > /dev/null
dltest_assert_equal "vec1_delete_modify_preserves_config_and_model" \
  "$(dltest_run_sql "BEGIN;
SELECT dolt_merge('side');
SELECT (SELECT group_concat(table_name) FROM dolt_schema_conflicts)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='v' AND rootpage=0)
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='v_config')
    ||'|'||(SELECT count(*) FROM sqlite_master WHERE name='v_model')
    ||'|'||(SELECT count(*) FROM v_base)
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);
ROLLBACK;" "$DB" | tail -n 1)" \
  "v|1|1|1|3|ok"

scenario "raw base edit merged with rebuilt flat index is refused in both directions"
newdb
dltest_run_sql "CREATE VIRTUAL TABLE v USING vec1(vector);
INSERT INTO v(rowid, vector) VALUES (1, $V1), (2, $V2), (3, $V3), (4, $V4);
SELECT dolt_commit('-Am','raw base');
SELECT dolt_branch('side');
INSERT INTO v(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
INSERT INTO v(rowid, vector) VALUES (5, $V1);
SELECT dolt_commit('-Am','main flat rebuild+insert');
SELECT dolt_checkout('side');
INSERT INTO v(rowid, vector) VALUES (6, $V2);
SELECT dolt_commit('-Am','side raw insert');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('main'); SELECT dolt_merge('side');" "$DB")
dltest_assert_match "vec1_raw_into_flat_refused" "$result" "cannot be rebuilt"
dltest_assert_equal "vec1_raw_into_flat_integrity" \
  "$(dltest_run_sql "PRAGMA integrity_check;" "$DB")" "ok"
result=$(dltest_run_sql "SELECT dolt_checkout('side'); SELECT dolt_merge('main');" "$DB")
dltest_assert_match "vec1_flat_into_raw_refused" "$result" "cannot be rebuilt"
dltest_assert_equal "vec1_flat_into_raw_integrity" "$(dltest_run_sql "PRAGMA integrity_check;" "$DB/side")" "ok"

scenario "raw base edit merged with PQ rebuild auto-rebuilds losslessly"
newdb
gen600 "$TDIR/pq_asym.sql"
dltest_run_sql "CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/pq_asym.sql
SELECT dolt_commit('-Am','raw 600');
SELECT dolt_branch('side');
$PQ_BUILD
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-Am','main pq rebuild+insert');
SELECT dolt_checkout('side');
INSERT INTO t(rowid, vector) VALUES (8001, x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f');
SELECT dolt_commit('-Am','side raw insert');" "$DB" > /dev/null
dltest_assert_equal "vec1_raw_into_pq_auto_rebuilds" \
  "$(dltest_run_sql "SELECT dolt_checkout('main');
SELECT dolt_merge('side');
SELECT (SELECT count(*) FROM t_base)
    ||'|'||(SELECT count(*) FROM t_base WHERE id IN (7001, 8001))
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB" | tail -n 1)" \
  "602|2|ok"

scenario "add/add flat vec1 with disjoint %_idx ids refuses instead of corrupting (#6615)"
newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('side');
CREATE VIRTUAL TABLE vecs USING vec1(vector);
INSERT INTO vecs(rowid, vector) VALUES (1, $V1), (2, $V2), (3, $V3);
INSERT INTO vecs(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am', 'main adds flat vecs');
SELECT dolt_checkout('side');
CREATE VIRTUAL TABLE vecs USING vec1(vector);
INSERT INTO vecs(rowid, vector) VALUES (1, $V1), (2, $V2), (4, $V4);
INSERT INTO vecs(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am', 'side adds flat vecs');" "$DB" > /dev/null
# Both sides rebuilt once (identical vecs_config and vecs_model) with disjoint
# vecs_idx ids (1 vs 2), so row-level merge has 0 conflicts and must refuse.
result=$(dltest_run_sql "SELECT dolt_checkout('main'); SELECT dolt_merge('side');" "$DB")
dltest_assert_match "vec1_add_add_flat_merge_refused" "$result" "cannot be rebuilt"
dltest_assert_equal "vec1_add_add_flat_merge_integrity" \
  "$(dltest_run_sql "PRAGMA integrity_check;" "$DB")" "ok"
result=$(dltest_run_sql "SELECT dolt_checkout('main'); SELECT dolt_merge('--squash', 'side');" "$DB")
dltest_assert_match "vec1_add_add_flat_squash_refused" "$result" "cannot be rebuilt"
dltest_assert_equal "vec1_add_add_flat_squash_integrity" \
  "$(dltest_run_sql "PRAGMA integrity_check;" "$DB")" "ok"

scenario "add/add raw vec1 merges cleanly; add/add raw vs flat refuses"
newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('side');
CREATE VIRTUAL TABLE vecs USING vec1(vector);
INSERT INTO vecs(rowid, vector) VALUES (1, $V1), (10, $V2);
SELECT dolt_commit('-Am', 'main raw');
SELECT dolt_checkout('side');
CREATE VIRTUAL TABLE vecs USING vec1(vector);
INSERT INTO vecs(rowid, vector) VALUES (1, $V1), (20, $V3);
SELECT dolt_commit('-Am', 'side raw');" "$DB" > /dev/null
dltest_assert_equal "vec1_add_add_raw_merges" \
  "$(dltest_run_sql "SELECT dolt_checkout('main');
SELECT length(dolt_merge('side'))=40;
SELECT count(*) FROM vecs_base;
PRAGMA integrity_check;" "$DB" | tail -n 3)" \
  "1
3
ok"

newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('side');
CREATE VIRTUAL TABLE vecs USING vec1(vector);
INSERT INTO vecs(rowid, vector) VALUES (1, $V1), (2, $V2);
INSERT INTO vecs(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am', 'main flat');
SELECT dolt_checkout('side');
CREATE VIRTUAL TABLE vecs USING vec1(vector);
INSERT INTO vecs(rowid, vector) VALUES (3, $V3);
SELECT dolt_commit('-Am', 'side raw');" "$DB" > /dev/null
result=$(dltest_run_sql "SELECT dolt_checkout('main'); SELECT dolt_merge('side');" "$DB")
dltest_assert_match "vec1_add_add_raw_into_flat_refused" "$result" "cannot be rebuilt"
result=$(dltest_run_sql "SELECT dolt_checkout('side'); SELECT dolt_merge('main');" "$DB")
dltest_assert_match "vec1_add_add_flat_into_raw_refused" "$result" "cannot be rebuilt"

scenario "add/add identical flat vec1 merges cleanly"
newdb
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('side');
SELECT dolt_checkout('side');
CREATE VIRTUAL TABLE vecs USING vec1(vector);
INSERT INTO vecs(rowid, vector) VALUES (1, $V1), (2, $V2);
INSERT INTO vecs(cmd, arg) VALUES ('rebuild', '{index:\"flat\", distance:\"l2\"}');
SELECT dolt_commit('-Am', 'side flat');
SELECT dolt_checkout('main');
INSERT INTO seed VALUES(1);
SELECT dolt_commit('-Am', 'main seed');
SELECT dolt_cherry_pick('side');" "$DB" > /dev/null
dltest_assert_equal "vec1_add_add_identical_flat_merges" \
  "$(dltest_run_sql "SELECT dolt_checkout('main');
SELECT length(dolt_merge('side'))=40;
SELECT count(*) FROM vecs_base;
PRAGMA integrity_check;" "$DB" | tail -n 3)" \
  "1
2
ok"

scenario "add/add PQ vec1 auto-rebuilds losslessly"
newdb
gen600 "$TDIR/pq_addadd.sql"
dltest_run_sql "CREATE TABLE seed(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am', 'init');
SELECT dolt_branch('side');
CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/pq_addadd.sql
INSERT INTO t(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
INSERT INTO t(cmd, arg) VALUES ('rebuild',
  (SELECT vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM t_base));
SELECT dolt_commit('-Am', 'main pq');
SELECT dolt_checkout('side');
CREATE VIRTUAL TABLE t USING vec1(vector);
.read $TDIR/pq_addadd.sql
INSERT INTO t(rowid, vector) VALUES (8001, x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f');
INSERT INTO t(cmd, arg) VALUES ('rebuild',
  (SELECT vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM t_base));
SELECT dolt_commit('-Am', 'side pq');" "$DB" > /dev/null
dltest_assert_equal "vec1_add_add_pq_auto_rebuilds" \
  "$(dltest_run_sql "SELECT dolt_checkout('main');
SELECT length(dolt_merge('side'))=40;
SELECT (SELECT count(*) FROM t_base)
    ||'|'||(SELECT count(*) FROM t_base WHERE id IN (7001, 8001))
    ||'|'||(SELECT integrity_check FROM pragma_integrity_check LIMIT 1);" "$DB" | tail -n 2)" \
  "1
602|2|ok"

dltest_finish
