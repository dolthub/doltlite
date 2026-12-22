#!/bin/bash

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
C="$TMPROOT/c.db"
RDB="$TMPROOT/r.db"
R="file://$RDB"
UP="SELECT group_concat(name||'>'||remote||'/'||branch, ' ') FROM (SELECT * FROM dolt_branches ORDER BY name);"

"$DOLTLITE" "$A" "CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('feat');
SELECT dolt_branch('other');
SELECT dolt_remote('add','origin','$R');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','other');" >/dev/null 2>&1

out=$("$DOLTLITE" "$A" "SELECT dolt_checkout('feat'); SELECT dolt_push();" 2>&1)
check_match "push_without_upstream_errors" "has no upstream branch" "$out"

out=$("$DOLTLITE" "$A" "SELECT dolt_push('-u','origin','feat'); $UP")
check "push_u_sets_upstream" "0
feat>origin/feat main>/ other>/" "$out"

out=$("$DOLTLITE" "$A" "$UP")
check "upstream_survives_reopen" "feat>origin/feat main>/ other>/" "$out"

out=$("$DOLTLITE" "$A" "SELECT dolt_push('--set-upstream','origin','main:trunk'); $UP")
check "refspec_sets_renamed_upstream" "0
feat>origin/feat main>origin/trunk other>/" "$out"

"$DOLTLITE" "$A" "SELECT dolt_checkout('feat'); INSERT INTO t VALUES(1); SELECT dolt_commit('-am','c2'); SELECT dolt_push();" >/dev/null 2>&1
out=$("$DOLTLITE" "$RDB" "SELECT count(*) FROM dolt_log('feat');")
check "argless_push_uses_upstream" "3" "$out"

"$DOLTLITE" "$A" "SELECT dolt_checkout('main'); INSERT INTO t VALUES(2); SELECT dolt_commit('-am','c3'); SELECT dolt_push();" >/dev/null 2>&1
out=$("$DOLTLITE" "$RDB" "SELECT count(*) FROM dolt_log('trunk');")
check "argless_push_to_renamed_upstream" "3" "$out"

out=$("$DOLTLITE" "$RDB" "SELECT count(*) FROM dolt_branches WHERE remote<>'' OR branch<>'';")
check "remote_holds_no_upstreams" "0" "$out"

out=$("$DOLTLITE" "$A" "SELECT dolt_push('-u','origin');" 2>&1)
check_match "push_u_needs_branch" "--set-upstream requires a remote and one branch" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_clone('$R'); $UP")
check "clone_tracks_default_branch" "0
main>origin/main" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_checkout('feat'); $UP")
check "checkout_of_tracking_branch_tracks" "0
feat>origin/feat main>origin/main" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_checkout('--track','origin/other'); SELECT active_branch(); $UP")
check "checkout_track" "0
other
feat>origin/feat main>origin/main other>origin/other" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_checkout('-b','mine','-t','origin/feat'); SELECT active_branch();" | tail -1)
check "checkout_b_track" "mine" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_checkout('--track','nope/feat');" 2>&1)
check_match "checkout_track_unknown" "branch not found: nope/feat" "$out"

"$DOLTLITE" "$C" "SELECT dolt_branch('--track','b2','origin/feat'); SELECT dolt_branch('plain'); SELECT dolt_branch('-u','origin/other','plain'); SELECT dolt_branch('--unset-upstream','mine'); SELECT dolt_branch('-m','b2','b3');" >/dev/null 2>&1
out=$("$DOLTLITE" "$C" "$UP")
check "branch_track_set_unset_rename" "b3>origin/feat feat>origin/feat main>origin/main mine>/ other>origin/other plain>origin/other" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_branch('-u','origin/nope');" 2>&1)
check_match "branch_u_unknown" "branch not found: origin/nope" "$out"

"$DOLTLITE" "$A" "SELECT dolt_checkout('feat'); INSERT INTO t VALUES(3); SELECT dolt_commit('-am','c4'); SELECT dolt_push();" >/dev/null 2>&1
out=$("$DOLTLITE" "$C" "SELECT dolt_checkout('mine'); SELECT dolt_branch('-u','origin/feat'); SELECT dolt_pull(); SELECT count(*) FROM t;" 2>&1 | tail -1)
check "argless_pull_uses_upstream" "2" "$out"

"$DOLTLITE" "$C" "SELECT dolt_gc();" >/dev/null 2>&1
out=$("$DOLTLITE" "$C" "$UP")
check "upstreams_survive_gc" "b3>origin/feat feat>origin/feat main>origin/main mine>origin/feat other>origin/other plain>origin/other" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_checkout('main'); SELECT dolt_branch('-D','plain'); SELECT dolt_branch('plain'); SELECT remote FROM dolt_branches WHERE name='plain';" | tail -1)
check "delete_drops_upstream" "" "$out"

out=$("$DOLTLITE" "$A" "SELECT dolt_remote('remove','origin'); $UP" | tail -1)
check "remote_remove_drops_upstreams" "feat>/ main>/ other>/" "$out"

out=$("$DOLTLITE" "$C" "SELECT dolt_branch('--set-upstream-to','origin/feat','plain','extra');" 2>&1)
check_match "set_upstream_too_many_arguments" "too many arguments" "$out"
out=$("$DOLTLITE" "$C" "SELECT dolt_branch('--set-upstream-to','origin/feat','no_such_branch');" 2>&1)
check_match "set_upstream_unknown_branch" "branch not found: no_such_branch" "$out"
out=$("$DOLTLITE" "$C" "SELECT dolt_branch('--track','inherit','x');" 2>&1)
check_match "branch_track_inherit_unsupported" "is not supported yet" "$out"
out=$("$DOLTLITE" "$C" "SELECT dolt_branch('--track','x','origin/feat','extra');" 2>&1)
check_match "branch_track_invalid_arguments" "invalid arguments" "$out"
out=$("$DOLTLITE" "$C" "SELECT dolt_branch('--track','x','noslash');" 2>&1)
check_match "branch_track_needs_remote_branch" "branch not found: noslash" "$out"
out=$("$DOLTLITE" "$C" "SELECT dolt_branch('--track','x','origin/missing');" 2>&1)
check_match "branch_track_unknown_remote_branch" "branch not found: origin/missing" "$out"

echo
echo "doltlite_upstream: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
