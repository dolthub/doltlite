#!/bin/bash

# Conflicts and constraint violations are kept in a tree keyed by table and
# row, so clearing one row stores the nodes on its path and not every row
# again.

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

size() { wc -c < "$1" | tr -d ' '; }

# 3,000 children with no parent.
DB="$TMPROOT/v.db"
"$DOLTLITE" "$DB" "
CREATE TABLE parent(id INTEGER PRIMARY KEY);
CREATE TABLE child(id INTEGER PRIMARY KEY, p INT REFERENCES parent(id), note TEXT);
PRAGMA foreign_keys=OFF;
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<3000)
  INSERT INTO child SELECT i, i, 'a note long enough to make the row worth counting ' || i FROM c;
PRAGMA foreign_keys=ON;
SELECT dolt_commit('-Am','children');
SELECT dolt_verify_constraints('--all');" >/dev/null 2>&1
check "verify_records_the_violations" "3000" \
  "$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_constraint_violations_child;")"

"$DOLTLITE" "$DB" "SELECT dolt_gc();" >/dev/null 2>&1
before=$(size "$DB")
for i in $(seq 1 300); do
  echo "DELETE FROM dolt_constraint_violations_child WHERE id=$((i*7));"
done | "$DOLTLITE" "$DB" >/dev/null 2>&1
grew=$(( $(size "$DB") - before ))
check "rows_cleared_one_at_a_time" "2700" \
  "$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_constraint_violations_child;")"
# Every violation stored again per delete is about 300 KB each, 90 MB in all.
check "clearing_a_row_does_not_store_every_row" "1" \
  "$([ "$grew" -lt 12000000 ] && echo 1 || echo "grew $grew")"

out=$("$DOLTLITE" "$DB" "
SELECT 'first', min(id), 'last', max(id) FROM dolt_constraint_violations_child;
SELECT 'gone', count(*) FROM dolt_constraint_violations_child WHERE id IN (7,14,2100);
SELECT 'kept', count(*) FROM dolt_constraint_violations_child WHERE id IN (1,2,2101);
SELECT 'ordered', count(*) FROM (
  SELECT id, lag(id) OVER () AS prev FROM dolt_constraint_violations_child
) WHERE prev IS NOT NULL AND prev>=id;
SELECT \"table\", num_violations FROM dolt_constraint_violations;
PRAGMA integrity_check;")
check "the_right_rows_remain_in_key_order" "first|1|last|3000
gone|0
kept|3
ordered|0
child|2700
ok" "$out"

out=$("$DOLTLITE" "$DB" "
SELECT dolt_gc()>'';
SELECT count(*) FROM dolt_constraint_violations_child;
SELECT note FROM dolt_constraint_violations_child WHERE id=2999;
PRAGMA integrity_check;")
check "violations_survive_gc" "1
2700
a note long enough to make the row worth counting 2999
ok" "$out"

C="$TMPROOT/copy.db"
cp "$DB" "$C"
out=$("$DOLTLITE" "$C" "
DELETE FROM dolt_constraint_violations_child;
SELECT count(*) FROM dolt_constraint_violations;
SELECT count(*) FROM dolt_constraint_violations_child;")
check "clearing_every_row_clears_the_table" "0
0" "$out"

# Conflicts in two tables, one with a text key, cleared row by row.
DB2="$TMPROOT/c.db"
"$DOLTLITE" "$DB2" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
CREATE TABLE Names(name TEXT PRIMARY KEY, v) WITHOUT ROWID;
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<500)
  INSERT INTO t SELECT i, 0 FROM c;
INSERT INTO Names VALUES('b',0),('a',0),('c',0);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
UPDATE t SET v=1; UPDATE Names SET v=1;
SELECT dolt_commit('-am','ours');
SELECT dolt_checkout('other');
UPDATE t SET v=2; UPDATE Names SET v=2;
SELECT dolt_commit('-am','theirs');
SELECT dolt_checkout('main');" >/dev/null 2>&1
out=$({
  echo "BEGIN;"
  echo "SELECT dolt_merge('other');"
  echo "SELECT 'tables', group_concat(\"table\" || ':' || num_conflicts, ',') FROM dolt_conflicts;"
  echo "SELECT 'names', group_concat(our_name, ',') FROM dolt_conflicts_Names;"
  for i in $(seq 1 499); do echo "DELETE FROM dolt_conflicts_t WHERE our_id=$i;"; done
  echo "SELECT 'left', our_id, our_v, their_v FROM dolt_conflicts_t;"
  echo "DELETE FROM dolt_conflicts_names WHERE our_name='b';"
  echo "SELECT 'names', group_concat(our_name, ',') FROM dolt_conflicts_Names;"
  echo "SELECT 'tables', group_concat(\"table\" || ':' || num_conflicts, ',') FROM dolt_conflicts;"
  echo "DELETE FROM dolt_conflicts_t;"
  echo "DELETE FROM dolt_conflicts_Names;"
  echo "SELECT 'none', count(*) FROM dolt_conflicts;"
  echo "ROLLBACK;"
} | "$DOLTLITE" "$DB2" 2>/dev/null | grep '|')
check "conflicts_cleared_row_by_row" "tables|Names:3,t:500
names|a,b,c
left|500|1|2
names|a,c
tables|Names:2,t:1
none|0" "$out"

echo
echo "doltlite_conflict_store: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
