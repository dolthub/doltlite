#!/bin/bash

# ADD COLUMN with a constant default leaves the rows alone: a record that
# ends before the column reads as the default, and a row is stored that way
# however it came to hold the default. Diffs, merges and hashes still see
# the values.

set -u

DOLTLITE="${1:-./doltlite}"
TMPROOT=$(mktemp -d)
trap "rm -rf $TMPROOT" EXIT
pass=0
fail=0
FAILED_NAMES=""

check() {
  local name="$1" expected="$2" actual="$3"
  if [ "$expected" = "$actual" ]; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name"
    echo "    expected: $expected"
    echo "    actual:   $actual"
  fi
}

run() { "$DOLTLITE" "$@" 2>&1 | grep -v -E '^[0-9a-f]{40}$|^0$'; }
hashof() { "$DOLTLITE" "$1" "SELECT dolt_hashof_table('t');" 2>&1; }

DB="$TMPROOT/a.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, s TEXT);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<20000)
  INSERT INTO t SELECT i, i*7, 'row'||i FROM c;
SELECT dolt_commit('-Am','c1');
SELECT sum(value) FROM dolt_engine_stats WHERE reset=1;
ALTER TABLE t ADD COLUMN z INT NOT NULL DEFAULT 7;
SELECT 'writes', value<30 FROM dolt_engine_stats WHERE name='chunk_write';
SELECT count(*), sum(z), min(z), max(z) FROM t;
SELECT count(*) FROM t WHERE z=7 AND id BETWEEN 100 AND 199;
PRAGMA integrity_check;")
check "alter_writes_no_rows" "writes|1
20000|140000|7|7
100
ok" "$(echo "$out" | tail -4)"

DB="$TMPROOT/b.db"
run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c');
ALTER TABLE t ADD COLUMN z INT NOT NULL DEFAULT 7;
ALTER TABLE t ADD COLUMN y BLOB DEFAULT x'0102';
INSERT INTO t VALUES(4,'d',7,x'0102'),(5,'e',8,x'0102');
UPDATE t SET z=9 WHERE id=1;
UPDATE t SET z=7 WHERE id=1;" >/dev/null
DB2="$TMPROOT/b2.db"
run "$DB2" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, z INT NOT NULL DEFAULT 7,
               y BLOB DEFAULT x'0102');
INSERT INTO t VALUES(5,'e',8,x'0102'),(4,'d',7,x'0102');
INSERT INTO t(id,v) VALUES(1,'a'),(2,'b'),(3,'c');" >/dev/null
check "same_rows_same_hash_however_they_got_there" "$(hashof "$DB2")" "$(hashof "$DB")"

DB="$TMPROOT/c.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE w(k TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1,'a'),(2,'b'),(3,'c');
INSERT INTO w VALUES('k1','a'),('k2','b');
SELECT dolt_commit('-Am','c1');
ALTER TABLE t ADD COLUMN z INT NOT NULL DEFAULT 7;
ALTER TABLE w ADD COLUMN z TEXT DEFAULT 'dz';
SELECT diff_type, to_id, from_z, to_z FROM dolt_diff_t
 WHERE to_commit='WORKING' ORDER BY to_id;
SELECT diff_type, to_k, to_z FROM dolt_diff_w
 WHERE to_commit='WORKING' ORDER BY to_k;
SELECT * FROM dolt_diff_stat('HEAD','WORKING') ORDER BY 1;
SELECT * FROM dolt_diff_summary('HEAD','WORKING') ORDER BY 1;
SELECT count(*) FROM dolt_workspace_t;
SELECT statement FROM dolt_patch('HEAD','WORKING') WHERE table_name='w'
 ORDER BY statement_order;")
check "a_diff_across_the_alter_shows_every_row" "modified|1||7
modified|2||7
modified|3||7
modified|k1|dz
modified|k2|dz
t|0|0|0|3|3|0|3|3|3|6|9
w|0|0|0|2|2|0|2|2|2|4|6
t|t|modified|1|1
w|w|modified|1|1
3
ALTER TABLE \"w\" ADD COLUMN z TEXT DEFAULT 'dz';
UPDATE \"w\" SET \"z\"='dz' WHERE \"k\"='k1';
UPDATE \"w\" SET \"z\"='dz' WHERE \"k\"='k2';" "$out"

DB="$TMPROOT/d.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, z INT DEFAULT 7);
INSERT INTO t VALUES(1,'a',8),(2,'b',7),(3,'c',9);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('feat');
UPDATE t SET z=7 WHERE id=1;
UPDATE t SET v='C' WHERE id=3;
SELECT dolt_commit('-Am','ours');
SELECT dolt_checkout('feat');
UPDATE t SET v='A' WHERE id=1;
UPDATE t SET z=7 WHERE id=3;
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
SELECT * FROM t ORDER BY id;
SELECT 'conflicts', count(*) FROM dolt_conflicts;")
check "a_value_set_back_to_the_default_merges_as_a_change" "1|A|7
2|b|7
3|C|7
conflicts|0" "$out"
DB2="$TMPROOT/d2.db"
run "$DB2" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT, z INT DEFAULT 7);
INSERT INTO t(id,v) VALUES(1,'A'),(2,'b'),(3,'C');" >/dev/null
check "merged_rows_are_stored_like_inserted_ones" "$(hashof "$DB2")" "$(hashof "$DB")"

DB="$TMPROOT/e.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
CREATE TABLE u(id INTEGER PRIMARY KEY, x INT);
INSERT INTO t VALUES(1,10),(2,20);
INSERT INTO u VALUES(1,1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
INSERT INTO u VALUES(2,2);
UPDATE t SET a=11 WHERE id=1;
SELECT dolt_commit('-am','ours');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN b INT DEFAULT 99;
INSERT INTO t VALUES(3,30,99),(4,40,5);
SELECT dolt_commit('-am','theirs');
SELECT dolt_checkout('main');
SELECT dolt_merge('feat');
SELECT * FROM t ORDER BY id;")
check "a_column_the_other_branch_added_reads_its_default" "1|11|99
2|20|99
3|30|99
4|40|5" "$out"
DB2="$TMPROOT/e2.db"
run "$DB2" "
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT DEFAULT 99);
INSERT INTO t VALUES(1,11,99),(2,20,99),(3,30,99),(4,40,5);" >/dev/null
check "a_merged_in_column_is_stored_like_a_declared_one" "$(hashof "$DB2")" "$(hashof "$DB")"

# Only dropping and creating a table can change a column's default. A row
# that ended before the column must keep the value it had, not take the
# merged default.
DB="$TMPROOT/f.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1, w INT DEFAULT 1);
INSERT INTO t(id) VALUES(1),(2);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 1, w INT DEFAULT 9,
               extra INT DEFAULT 3);
INSERT INTO t(id,v,w) VALUES(1,1,1),(2,1,1);
SELECT dolt_commit('-Am','theirs');
SELECT dolt_checkout('main');
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT DEFAULT 4, w INT DEFAULT 1);
INSERT INTO t(id,v,w) VALUES(1,1,1),(2,1,1);
UPDATE t SET v=4 WHERE id=2;
SELECT dolt_commit('-Am','ours');
SELECT dolt_merge('feat');
SELECT * FROM t ORDER BY id;
INSERT INTO t(id) VALUES(3);
SELECT * FROM t WHERE id=3;")
check "rows_keep_their_values_when_the_branches_change_a_default" "1|1|1|3
2|4|1|3
3|4|9|3" "$out"
DB2="$TMPROOT/f2.db"
run "$DB2" "
$("$DOLTLITE" "$DB" "SELECT sql FROM sqlite_master WHERE name='t';");
INSERT INTO t VALUES(1,1,1,3),(2,4,1,3),(3,4,9,3);" >/dev/null
check "and_are_stored_the_way_the_merged_schema_stores_them" "$(hashof "$DB2")" "$(hashof "$DB")"

DB="$TMPROOT/g.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-Am','c1');
ALTER TABLE t ADD COLUMN r REAL DEFAULT 2.5;
ALTER TABLE t ADD COLUMN n INT DEFAULT (NULL);
ALTER TABLE t ADD COLUMN g INT AS (id*2) VIRTUAL;
INSERT INTO t(id,v) VALUES(3,'c');
INSERT INTO t(id,v,r,n) VALUES(4,'d',2.5,NULL),(5,'e',3.5,6);
CREATE INDEX t_r ON t(r, v);
SELECT dolt_commit('-Am','c2');
SELECT id, r, n, g FROM t ORDER BY id;
SELECT id FROM t WHERE r=2.5 ORDER BY id;
SELECT id, r FROM dolt_history_t ORDER BY r IS NULL DESC, id;
SELECT dolt_gc()>'';
PRAGMA integrity_check;
SELECT dolt_revert('HEAD')>'';
SELECT * FROM t ORDER BY id;")
check "indexes_history_gc_and_revert_see_the_default" "1|2.5||2
2|2.5||4
3|2.5||6
4|2.5||8
5|3.5|6|10
1
2
3
4
1|
2|
1|2.5
2|2.5
3|2.5
4|2.5
5|3.5
1
ok
1
1|a
2|b" "$out"

A="$TMPROOT/p.db"
"$DOLTLITE" "$A" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
ALTER TABLE t ADD COLUMN z INT DEFAULT 7;
UPDATE t SET z=8 WHERE id=2;
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_remote('add','origin','file://$TMPROOT/r.db');
SELECT dolt_push('origin','main');" >/dev/null 2>&1
out=$(run "$TMPROOT/q.db" "
SELECT dolt_clone('file://$TMPROOT/r.db');
SELECT * FROM t ORDER BY id;")
check "a_clone_reads_the_default" "1|a|7
2|b|8" "$out"

# A value written as a run of zeros is the default too when the default is
# those zeros, and so is whatever default sits before it.
DB="$TMPROOT/z.db"
DB2="$TMPROOT/z2.db"
for d in "$DB" "$DB2"; do
  "$DOLTLITE" "$d" "CREATE TABLE t(id INTEGER PRIMARY KEY, n INT DEFAULT 7, b BLOB DEFAULT x'00000000', c);" >/dev/null 2>&1
done
"$DOLTLITE" "$DB" "INSERT INTO t VALUES(1, 7, zeroblob(4), NULL), (2, 8, zeroblob(4), NULL), (3, 7, zeroblob(5), NULL), (4, 7, zeroblob(4), 'c'); SELECT dolt_commit('-Am','zeros');" >/dev/null 2>&1
"$DOLTLITE" "$DB2" "INSERT INTO t VALUES(1, 7, x'00000000', NULL), (2, 8, x'00000000', NULL), (3, 7, x'0000000000', NULL), (4, 7, x'00000000', 'c'); SELECT dolt_commit('-Am','literal');" >/dev/null 2>&1
check "a_run_of_zeros_equal_to_the_default_hashes_as_the_default" "$(hashof "$DB2")" "$(hashof "$DB")"
check "a_run_of_zeros_reads_back" "1|7|00000000|
2|8|00000000|
3|7|0000000000|
4|7|00000000|c" "$("$DOLTLITE" "$DB" "SELECT id, n, hex(b), c FROM t ORDER BY id;" 2>&1)"

# A rename and a new default in one commit still changes what the rows read as.
DB="$TMPROOT/rn.db"
"$DOLTLITE" "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-Am','c1'); ALTER TABLE t RENAME TO u; ALTER TABLE u ADD COLUMN st TEXT DEFAULT 'x'; SELECT dolt_commit('-Am','c2');" >/dev/null 2>&1
check "a_rename_with_a_new_default_is_a_data_change" "u|1|1" \
  "$("$DOLTLITE" "$DB" "SELECT table_name, data_change, schema_change FROM dolt_diff WHERE message='c2';" 2>&1)"

echo
echo "doltlite_lazy_default: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
