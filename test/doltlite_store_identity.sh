#!/bin/bash

# A handle whose file was renamed away must not adopt a different database
# that appears at the old path. Two databases can hold byte-identical commits,
# so the store id in the manifest is what tells them apart. The identical-
# commit case itself needs two seed commits in the same millisecond and is
# not reproduced here.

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

check_match() {
  local name="$1" pattern="$2" actual="$3"
  case "$actual" in
    *"$pattern"*) pass=$((pass+1)) ;;
    *) fail=$((fail+1)); FAILED_NAMES="$FAILED_NAMES $name"
       echo "  FAIL: $name"; echo "    wanted: $pattern"; echo "    got:    $actual" ;;
  esac
}

A="$TMPROOT/a.db"
B="$TMPROOT/b.db"
"$DOLTLITE" "$A" "CREATE TABLE seed(x);" >/dev/null 2>&1
"$DOLTLITE" "$B" "CREATE TABLE seed(x);" >/dev/null 2>&1

ida=$(od -An -tx1 -j168 -N16 "$A" | tr -d ' \n')
idb=$(od -An -tx1 -j168 -N16 "$B" | tr -d ' \n')
if [ "$ida" != "$idb" ] && [ "$ida" != "00000000000000000000000000000000" ]; then
  pass=$((pass+1))
else
  fail=$((fail+1)); FAILED_NAMES="$FAILED_NAMES store_ids_differ"
  echo "  FAIL: store_ids_differ ($ida vs $idb)"
fi

out=$("$DOLTLITE" "$A" \
  "SELECT count(*) FROM sqlite_master;" \
  ".system mv '$A' '$TMPROOT/moved.db'" \
  ".system cp '$B' '$A'" \
  "CREATE TABLE t1(a);" 2>&1)
check_match "stranger_at_old_path_is_refused" "readonly database" "$out"

out=$("$DOLTLITE" "$A" "SELECT count(*) FROM sqlite_master WHERE name='t1';")
check "stranger_was_not_written" "0" "$out"

"$DOLTLITE" "$TMPROOT/moved.db" "INSERT INTO seed VALUES(1); SELECT dolt_commit('-Am','c1'); SELECT dolt_gc();" >/dev/null 2>&1
idm=$(od -An -tx1 -j168 -N16 "$TMPROOT/moved.db" | tr -d ' \n')
check "store_id_survives_commit_and_gc" "$ida" "$idm"

"$DOLTLITE" "$TMPROOT/moved.db" "VACUUM INTO '$TMPROOT/copy.db';" >/dev/null 2>&1
idc=$(od -An -tx1 -j168 -N16 "$TMPROOT/copy.db" | tr -d ' \n')
if [ -n "$idc" ] && [ "$idc" != "$idm" ]; then
  pass=$((pass+1))
else
  fail=$((fail+1)); FAILED_NAMES="$FAILED_NAMES vacuum_into_copy_has_own_id"
  echo "  FAIL: vacuum_into_copy_has_own_id ($idc)"
fi
check "vacuum_into_copy_opens" "1" \
  "$("$DOLTLITE" "$TMPROOT/copy.db" "SELECT count(*) FROM seed;" 2>&1)"

echo
echo "doltlite_store_identity: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
