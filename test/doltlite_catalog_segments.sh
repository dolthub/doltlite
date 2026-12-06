#!/bin/bash

# A catalog too large for one chunk is stored in segments cut between table
# entries, so a write to one table stores that table's segment and not every
# table's entry again.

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
size() { wc -c < "$1" | tr -d ' '; }
tables() {
  local i
  for i in $(seq -w 1 "$1"); do
    echo "CREATE TABLE tab_$i(id INTEGER PRIMARY KEY, v TEXT);"
  done
}

DB="$TMPROOT/a.db"
{ echo "BEGIN;"; tables 600; echo "COMMIT;"; } | "$DOLTLITE" "$DB" >/dev/null
"$DOLTLITE" "$DB" "SELECT dolt_commit('-Am','tables'); SELECT dolt_gc();" >/dev/null
before=$(size "$DB")
for i in $(seq 1 100); do
  echo "INSERT INTO tab_$(printf '%03d' $(( (i*37)%600 + 1 ))) VALUES($i,'v');"
done | "$DOLTLITE" "$DB" >/dev/null
grew=$(( $(size "$DB") - before ))
# The catalog is about 50 KB; storing it whole a hundred times is 5 MB.
check "a_write_does_not_store_the_whole_catalog" "1" "$([ "$grew" -lt 1200000 ] && echo 1 || echo "grew $grew")"

out=$(run "$DB" "
SELECT 'tables', count(*) FROM sqlite_master WHERE type='table';
SELECT 'changed', count(*) FROM dolt_status;
SELECT 'rows', (SELECT count(*) FROM tab_038) + (SELECT count(*) FROM tab_600);
PRAGMA integrity_check;
SELECT dolt_commit('-Am','rows')>'';
SELECT dolt_gc()>'';
SELECT 'tables', count(*) FROM sqlite_master WHERE type='table';
SELECT 'changed', count(*) FROM dolt_diff_stat('HEAD~1','HEAD');
SELECT 'clean', count(*) FROM dolt_status;
PRAGMA integrity_check;")
check "tables_and_rows_survive_commit_and_gc" "tables|600
changed|100
rows|1
ok
1
1
tables|600
changed|100
clean|0
ok" "$out"

# The same tables give the same catalog however they got there.
DB2="$TMPROOT/b.db"
{ echo "BEGIN;"; tables 600 | sort -r; echo "COMMIT;"; } | "$DOLTLITE" "$DB2" >/dev/null
"$DOLTLITE" "$DB2" "CREATE TABLE extra(id INTEGER PRIMARY KEY); DROP TABLE extra;" >/dev/null
DB3="$TMPROOT/c.db"
{ echo "BEGIN;"; tables 600; echo "COMMIT;"; } | "$DOLTLITE" "$DB3" >/dev/null
check "a_segmented_catalog_does_not_depend_on_history" \
  "$("$DOLTLITE" "$DB3" "SELECT dolt_hashof_db('WORKING');")" \
  "$("$DOLTLITE" "$DB2" "SELECT dolt_hashof_db('WORKING');")"

out=$(run "$DB" "
SELECT dolt_branch('feat');
INSERT INTO tab_001 VALUES(9001,'main');
CREATE TABLE main_only(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','main side')>'';
SELECT dolt_checkout('feat');
INSERT INTO tab_599 VALUES(9002,'feat');
ALTER TABLE tab_300 ADD COLUMN extra INT DEFAULT 5;
DROP TABLE tab_450;
SELECT dolt_commit('-Am','feat side')>'';
SELECT dolt_checkout('main');
SELECT dolt_merge('feat')>'';
SELECT 'tables', count(*) FROM sqlite_master WHERE type='table';
SELECT 'main', v FROM tab_001 WHERE id=9001;
SELECT 'feat', v FROM tab_599 WHERE id=9002;
SELECT 'cols', count(*) FROM pragma_table_info('tab_300');
SELECT 'conflicts', count(*) FROM dolt_conflicts;
PRAGMA integrity_check;")
check "merge_across_segmented_catalogs" "1
1
1
tables|600
main|main
feat|feat
cols|3
conflicts|0
ok" "$out"

R="$TMPROOT/r.db"
out=$(run "$DB" "
SELECT dolt_remote('add','origin','file://$R');
SELECT dolt_push('origin','main');
INSERT INTO tab_123 VALUES(7,'pushed');
SELECT dolt_commit('-Am','more')>'';
SELECT dolt_push('origin','main');")
check "push_a_segmented_catalog" "1" "$out"

C="$TMPROOT/clone.db"
out=$(run "$C" "
SELECT dolt_clone('file://$R');
SELECT 'tables', count(*) FROM sqlite_master WHERE type='table';
SELECT 'row', v FROM tab_123 WHERE id=7;
PRAGMA integrity_check;
INSERT INTO tab_124 VALUES(8,'from clone');
SELECT dolt_commit('-Am','clone side')>'';
SELECT dolt_push('origin','main');")
check "clone_and_push_back" "tables|600
row|pushed
ok
1" "$out"
out=$(run "$DB" "
SELECT dolt_pull('origin','main');
SELECT 'row', v FROM tab_124 WHERE id=8;
SELECT 'log', count(*) FROM dolt_log;")
check "pull_sees_the_push" "row|from clone
log|8" "$out"

echo
echo "doltlite_catalog_segments: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
