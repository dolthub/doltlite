#!/bin/bash

# A refs record too large for one chunk is stored in segments, so a write
# stores the segment it changed and not every branch and tag again.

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
many() {
  local i
  for i in $(seq 1 "$1"); do echo "$2" | sed "s/@/$i/g"; done
}

DB="$TMPROOT/a.db"
"$DOLTLITE" "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c');" >/dev/null
many 400 "SELECT dolt_branch('feature/branch-number-@');" | "$DOLTLITE" "$DB" >/dev/null
"$DOLTLITE" "$DB" "SELECT dolt_tag('big','-m',(
  SELECT group_concat(hex(randomblob(30)),' ') FROM (
    WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<2000)
    SELECT i FROM c)));
SELECT dolt_gc();" >/dev/null
before=$(size "$DB")
many 100 "INSERT INTO t VALUES(@);" | "$DOLTLITE" "$DB" >/dev/null
grew=$(( $(size "$DB") - before ))
# The record is about 150 KB; storing it whole a hundred times is 15 MB.
check "a_write_does_not_store_the_whole_record" "1" "$([ "$grew" -lt 1500000 ] && echo 1 || echo "grew $grew")"

out=$(run "$DB" "
SELECT count(*) FROM dolt_branches;
SELECT length(message) FROM dolt_tags WHERE tag_name='big';
SELECT count(*) FROM t;
PRAGMA integrity_check;
SELECT dolt_gc()>'';
SELECT count(*) FROM dolt_branches;
SELECT length(message) FROM dolt_tags WHERE tag_name='big';
SELECT count(*) FROM t;")
check "branches_tags_and_rows_survive_reopen_and_gc" "401
121999
100
ok
1
401
121999
100" "$out"

out=$(run "$DB" "
SELECT dolt_checkout('feature/branch-number-250');
INSERT INTO t VALUES(1000);
SELECT dolt_commit('-Am','on a branch');
SELECT 'rows', count(*) FROM t;
SELECT dolt_branch('-d','feature/branch-number-7');
SELECT dolt_tag('-d','big');
SELECT dolt_checkout('main');
SELECT 'branches', count(*) FROM dolt_branches;
SELECT 'tags', count(*) FROM dolt_tags;
SELECT 'rows', count(*) FROM t;")
check "ref_updates_land_in_a_segmented_record" "rows|1
branches|400
tags|0
rows|100" "$out"

R="$TMPROOT/r.db"
out=$(run "$DB" "
SELECT dolt_remote('add','origin','file://$R');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','feature/branch-number-250');
INSERT INTO t VALUES(2000);
SELECT dolt_commit('-Am','more');
SELECT dolt_push('origin','main');
SELECT count(*) FROM dolt_remote_branches;")
check "push_from_a_segmented_record" "2" "$out"

C="$TMPROOT/c.db"
many 300 "SELECT dolt_branch('remote-side-@');" | "$DOLTLITE" "$R" >/dev/null
out=$(run "$C" "
SELECT dolt_clone('file://$R');
SELECT count(*) FROM dolt_remote_branches;
SELECT count(*) FROM t;
INSERT INTO t VALUES(3000);
SELECT dolt_commit('-Am','from the clone');
SELECT dolt_push('origin','main');")
check "clone_and_push_against_a_segmented_remote" "302
101" "$out"
out=$(run "$DB" "
SELECT dolt_pull('origin','main');
SELECT dolt_fetch('origin');
SELECT count(*) FROM t;
SELECT count(*) FROM dolt_remote_branches;")
check "pull_sees_the_push" "102
302" "$out"

echo
echo "doltlite_refs_segments: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
