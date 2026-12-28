#!/bin/bash

# A table keeps its identity when it is renamed, and a table created under a
# name does not inherit the identity of one dropped from it. Status, staging
# and the diff tables pair renames by that identity alone.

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
STATUS="SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged;"

DB="$TMPROOT/a.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
DROP TABLE t;
CREATE TABLE u(id INTEGER PRIMARY KEY, w TEXT);
INSERT INTO u VALUES(5,'z');
$STATUS
SELECT dolt_commit('-A','-m','drop_add');
SELECT from_table_name, to_table_name, diff_type FROM dolt_diff_summary('HEAD~1','HEAD') ORDER BY 3;")
check "drop_and_create_is_not_a_rename" "t|0|deleted
u|0|new table
|u|added
t||dropped" "$out"

DB="$TMPROOT/b.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
SELECT dolt_commit('-A','-m','c1');
DROP TABLE t;
CREATE TABLE u(id INTEGER PRIMARY KEY, v TEXT);
$STATUS")
check "same_shape_empty_tables_are_not_a_rename" "t|0|deleted
u|0|new table" "$out"

DB="$TMPROOT/c.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
ALTER TABLE t RENAME TO u;
INSERT INTO u VALUES(2,'b');
ALTER TABLE u ADD COLUMN extra INT;
$STATUS
SELECT dolt_commit('-A','-m','rename_and_change');
SELECT table_name FROM dolt_diff WHERE message='rename_and_change';
SELECT from_table_name, to_table_name, diff_type FROM dolt_diff_summary('HEAD~1','HEAD');")
check "rename_survives_data_and_schema_changes" "t -> u|0|renamed
u
t|u|renamed" "$out"

DB="$TMPROOT/d.db"
out=$(run "$DB" "
CREATE TABLE a(id INT PRIMARY KEY); CREATE TABLE b(id INT PRIMARY KEY); CREATE TABLE z(id INT PRIMARY KEY);
SELECT dolt_commit('-Am','c');
ALTER TABLE a RENAME TO a2; ALTER TABLE b RENAME TO b2; DROP TABLE z;
CREATE TABLE n1(id INT PRIMARY KEY); CREATE TABLE n2(id INT PRIMARY KEY);
SELECT dolt_add('n1');
$STATUS
SELECT dolt_commit('-m','x');
SELECT '--';
$STATUS")
check "staging_a_new_table_leaves_an_unrelated_drop_alone" "a -> a2|0|renamed
b -> b2|0|renamed
n1|1|new table
n2|0|new table
z|0|deleted
--
a -> a2|0|renamed
b -> b2|0|renamed
n2|0|new table
z|0|deleted" "$out"

DB="$TMPROOT/e.db"
out=$(run "$DB" "
CREATE TABLE keep(id INT PRIMARY KEY, v TEXT);
INSERT INTO dolt_ignore VALUES('scratch_%',1);
SELECT dolt_commit('-Am','c1');
CREATE TABLE scratch_x(id INT PRIMARY KEY, v TEXT);
DROP TABLE keep;
$STATUS
SELECT dolt_add('keep');
SELECT dolt_commit('-m','drop keep');
SELECT 'changes', count(*) FROM dolt_status;")
check "drop_stages_beside_an_ignored_table_of_the_same_shape" "keep|0|deleted
changes|0" "$out"

DB="$TMPROOT/f.db"
out=$(run "$DB" "
CREATE TABLE keep(id INT PRIMARY KEY, v TEXT);
INSERT INTO dolt_ignore VALUES('scratch_%',1);
SELECT dolt_commit('-Am','c1');
ALTER TABLE keep RENAME TO scratch_y;
$STATUS")
check "rename_into_an_ignored_name_is_still_a_rename" "keep -> scratch_y|0|renamed" "$out"

DB="$TMPROOT/g.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'old');
SELECT dolt_commit('-A','-m','c1');
ALTER TABLE t RENAME TO u;
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'new');
$STATUS
SELECT dolt_commit('-A','-m','c2');
ALTER TABLE u RENAME TO back;
$STATUS")
check "old_name_reused_after_a_rename" "t|0|modified
u|0|new table
u -> back|0|renamed" "$out"

DB="$TMPROOT/h.db"
out=$(run "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
ALTER TABLE t RENAME TO mid;
ALTER TABLE mid RENAME TO t;
SELECT 'changes', count(*) FROM dolt_status;
DROP TABLE t;
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT 'changes', count(*) FROM dolt_status;")
check "same_tables_reached_another_way_are_the_same_catalog" "changes|0
changes|0" "$out"

A="$TMPROOT/p.db"
"$DOLTLITE" "$A" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_remote('add','origin','file://$TMPROOT/r.db');
SELECT dolt_push('origin','main');" >/dev/null 2>&1
out=$(run "$TMPROOT/q.db" "
SELECT dolt_clone('file://$TMPROOT/r.db');
ALTER TABLE t RENAME TO u;
$STATUS")
check "identity_travels_with_a_clone" "t -> u|0|renamed" "$out"

"$DOLTLITE" "$TMPROOT/q.db" "SELECT dolt_commit('-A','-m','rename'); SELECT dolt_push('origin','main');" >/dev/null 2>&1
out=$(run "$A" "
SELECT dolt_pull('origin','main');
SELECT from_table_name, to_table_name, diff_type FROM dolt_diff_summary('HEAD~1','HEAD');
ALTER TABLE u RENAME TO t;
SELECT dolt_hashof_db('WORKING')=dolt_hashof_db('HEAD~1');")
check "pulled_rename_pairs_and_undoes" "t|u|renamed
1" "$out"

echo
echo "doltlite_table_identity: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
