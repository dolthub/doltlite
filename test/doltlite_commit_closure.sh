#!/bin/bash

# A commit carries a map of its ancestors, so a merge base and "is this an
# ancestor" read the commits since two histories split and not the history
# they share.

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

many() {
  local i
  for i in $(seq 1 "$1"); do echo "$2" | sed "s/@/$i/g"; done
}
reads() {
  "$DOLTLITE" "$1" "$2
SELECT 'reads', value FROM dolt_engine_stats WHERE name='chunk_read';" 2>&1 \
    | sed -n 's/^reads|//p'
}

DB="$TMPROOT/deep.db"
"$DOLTLITE" "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, v);
SELECT dolt_commit('-Am','first');" >/dev/null
many 1500 "SELECT dolt_commit('--allow-empty','-m','main @');" | "$DOLTLITE" "$DB" >/dev/null
fork=$("$DOLTLITE" "$DB" "SELECT dolt_hashof('main');")
"$DOLTLITE" "$DB" "SELECT dolt_branch('feat');" >/dev/null
many 20 "SELECT dolt_commit('--allow-empty','-m','main after @');" | "$DOLTLITE" "$DB" >/dev/null
"$DOLTLITE" "$DB" "SELECT dolt_checkout('feat');
INSERT INTO t VALUES(1,'feat');
SELECT dolt_commit('-Am','feat 1');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-Am','feat 2');" >/dev/null

check "merge_base_of_diverged_branches" "$fork" \
  "$("$DOLTLITE" "$DB" "SELECT dolt_merge_base('main','feat');")"
check "merge_base_is_symmetric" "$fork" \
  "$("$DOLTLITE" "$DB" "SELECT dolt_merge_base('feat','main');")"
check "merge_base_with_an_ancestor_is_the_ancestor" "$fork" \
  "$("$DOLTLITE" "$DB" "SELECT dolt_merge_base('main','$fork');")"

# History is 1,500 commits deep; a walk of it reads each one.
n=$(reads "$DB" "SELECT dolt_merge_base('main','feat');")
check "merge_base_does_not_read_shared_history" "1" \
  "$([ "$n" -lt 300 ] && echo 1 || echo "read $n chunks")"

"$DOLTLITE" "$DB" "SELECT dolt_checkout('main'); SELECT dolt_merge('feat');" >/dev/null
n=$(reads "$DB" "SELECT dolt_branch('-d','feat');")
check "merged_check_does_not_read_shared_history" "1" \
  "$([ "$n" -lt 300 ] && echo 1 || echo "read $n chunks")"
check "merged_branch_was_deleted" "0" \
  "$("$DOLTLITE" "$DB" "SELECT count(*) FROM dolt_branches WHERE name='feat';")"

out=$("$DOLTLITE" "$DB" "SELECT dolt_branch('side','$fork');
SELECT dolt_checkout('side');
INSERT INTO t VALUES(9,'side');
SELECT dolt_commit('-Am','side 1');
SELECT dolt_checkout('main');
SELECT dolt_branch('-d','side');" 2>&1 | grep -c -i "not fully merged")
check "unmerged_branch_is_still_refused" "1" "$out"

"$DOLTLITE" "$DB" "SELECT dolt_gc();" >/dev/null
check "merge_base_after_gc" "$fork" \
  "$("$DOLTLITE" "$DB" "SELECT dolt_merge_base('main','side');")"
n=$(reads "$DB" "SELECT dolt_merge_base('main','side');")
check "merge_base_stays_cheap_after_gc" "1" \
  "$([ "$n" -lt 300 ] && echo 1 || echo "read $n chunks")"

REMOTE="$TMPROOT/remote"
mkdir -p "$REMOTE"
"$DOLTLITE" "$DB" "SELECT dolt_remote('add','origin','file://$REMOTE/r.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','side');" >/dev/null 2>&1
CLONE="$TMPROOT/clone.db"
"$DOLTLITE" "$CLONE" "SELECT dolt_clone('file://$REMOTE/r.db');" >/dev/null 2>&1
check "merge_base_in_a_clone" "$fork" \
  "$("$DOLTLITE" "$CLONE" "SELECT dolt_merge_base('main','origin/side');" 2>&1)"
n=$(reads "$CLONE" "SELECT dolt_merge_base('main','origin/side');")
check "merge_base_is_cheap_in_a_clone" "1" \
  "$([ "$n" -lt 300 ] && echo 1 || echo "read $n chunks")"

# Each branch merges the other's earlier tip: two best common ancestors,
# and the answer is the one the full walk picks.
X="$TMPROOT/cross.db"
"$DOLTLITE" "$X" "CREATE TABLE t(id INTEGER PRIMARY KEY, v);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('a'); SELECT dolt_branch('b');
SELECT dolt_checkout('a'); INSERT INTO t VALUES(1,'a'); SELECT dolt_commit('-Am','a1');
SELECT dolt_checkout('b'); INSERT INTO t VALUES(2,'b'); SELECT dolt_commit('-Am','b1');
SELECT dolt_branch('a1','a'); SELECT dolt_branch('b1','b');
SELECT dolt_checkout('a'); SELECT dolt_merge('b1','--no-ff','-m','a takes b1');
SELECT dolt_checkout('b'); SELECT dolt_merge('a1','--no-ff','-m','b takes a1');" >/dev/null 2>&1
want=$("$DOLTLITE" "$X" "SELECT min(dolt_hashof('a1'), dolt_hashof('b1'));")
check "crossed_histories_pick_the_same_base_as_before" "$want" \
  "$("$DOLTLITE" "$X" "SELECT dolt_merge_base('a','b');")"
check "crossed_histories_are_symmetric" "$want" \
  "$("$DOLTLITE" "$X" "SELECT dolt_merge_base('b','a');")"

echo "doltlite_commit_closure: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
