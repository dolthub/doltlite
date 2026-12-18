#!/bin/bash

DOLTLITE="${1:-$(dirname "$0")/../build/doltlite}"
TMPDIR=$(mktemp -d)
trap "rm -rf $TMPDIR" EXIT

pass=0
fail=0

check() {
  local desc="$1" expected="${2//$'\r'/}" actual="${3//$'\r'/}"
  if [ "$expected" = "$actual" ]; then
    echo "  PASS: $desc"; pass=$((pass+1))
  else
    echo "  FAIL: $desc"
    echo "    expected: |$(echo "$expected" | head -5)|"
    echo "    actual:   |$(echo "$actual" | head -5)|"
    fail=$((fail+1))
  fi
}

check_match() {
  local desc="$1" pattern="$2" actual="${3//$'\r'/}"
  if echo "$actual" | grep -qE "$pattern"; then
    echo "  PASS: $desc"; pass=$((pass+1))
  else
    echo "  FAIL: $desc"
    echo "    pattern: |$pattern|"
    echo "    actual:  |$(echo "$actual" | head -5)|"
    fail=$((fail+1))
  fi
}

file_size() {
  wc -c < "$1" | tr -d ' '
}

DB="$DOLTLITE"
R="file://$TMPDIR"

"$DB" "$TMPDIR/src.db" <<ENDSQL
CREATE TABLE users(id INTEGER PRIMARY KEY, name TEXT, age INTEGER);
INSERT INTO users VALUES(1,'alice',30),(2,'bob',25),(3,'charlie',35);
CREATE TABLE scores(uid INTEGER, score REAL, FOREIGN KEY(uid) REFERENCES users(id));
INSERT INTO scores VALUES(1,95.5),(2,87.3),(3,91.0);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','initial: two tables with data');
SELECT dolt_remote('add','origin','$R/remote.db');
.quit
ENDSQL

echo "=== 1. Remote management ==="
result=$("$DB" "$TMPDIR/src.db" "SELECT name, url FROM dolt_remotes;")
check "remote registered" "origin|$R/remote.db" "$result"

"$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','backup','$R/backup.db');" > /dev/null
result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM dolt_remotes;")
check "two remotes" "2" "$result"

"$DB" "$TMPDIR/src.db" "SELECT dolt_remote('remove','backup');" > /dev/null
result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM dolt_remotes;")
check "remote removed" "1" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','backup','$R/backup.db','extra');" 2>&1)
check_match "remote add extra arg errors" "too many arguments|invalid argument|ERROR" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM dolt_remotes;")
check "remote add extra arg preserves remotes" "1" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','bad/name','$R/bad.db');" 2>&1)
check_match "remote add rejects invalid name" "remote name invalid" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM dolt_remotes WHERE name='bad/name';")
check "invalid remote not stored" "0" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','','$R/empty.db');" 2>&1)
check_match "remote add rejects empty name" "remote name invalid" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','   ','$R/spaces.db');" 2>&1)
check_match "remote add rejects whitespace-only name" "remote name invalid" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add',char(9,10),'$R/ws.db');" 2>&1)
check_match "remote add rejects tab/newline-only name" "remote name invalid" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM dolt_remotes WHERE name='';")
check "empty remote not stored" "0" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','  spaced  ','$R/spaced.db');")
check "remote add trims name" "0" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT name FROM dolt_remotes WHERE name='spaced';")
check "trimmed remote stored canonically" "spaced" "$result"

"$DB" "$TMPDIR/src.db" "SELECT dolt_remote('remove','  spaced  ');" > /dev/null
result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM dolt_remotes;")
check "remote remove trims name" "1" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('remove','origin','extra');" 2>&1)
check_match "remote remove extra arg errors" "too many arguments|invalid argument|ERROR" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM dolt_remotes;")
check "remote remove extra arg preserves remotes" "1" "$result"

echo "=== 2. Push ==="
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('origin','main');")
check "push returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('origin','main','--bogus');" 2>&1)
check_match "push unknown option errors" "unknown option|ERROR" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('origin','main','--force','extra');" 2>&1)
check_match "push of a missing extra refspec errors" "not found" "$result"

src_head=$("$DB" "$TMPDIR/src.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$TMPDIR/remote.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "remote head matches pushed main" "$src_head" "$result"

echo "=== 3. Clone ==="
result=$("$DB" "$TMPDIR/clone.db" "SELECT dolt_clone('$R/remote.db');")
check "clone returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/clone_extra.db" "SELECT dolt_clone('$R/remote.db','extra');" 2>&1)
check_match "clone extra arg errors" "too many arguments|ERROR" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT active_branch();")
check "clone branch is main" "main" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT count(*) FROM users;")
check "clone has 3 users" "3" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT count(*) FROM scores;")
check "clone has 3 scores" "3" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT name FROM dolt_remotes;")
check "clone has origin" "origin" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT message FROM dolt_log LIMIT 1;")
check "clone has commit history" "initial: two tables with data" "$result"

"$DB" "$TMPDIR/clone_chain_source.db" \
  "SELECT dolt_clone('$R/remote.db'); SELECT dolt_remote('add','other','$R/remote.db'); SELECT dolt_fetch('other','main');" > /dev/null

result=$("$DB" "$TMPDIR/clone_chain.db" \
  "SELECT dolt_clone('$R/clone_chain_source.db');" 2>&1)
check "clone of clone succeeds" "0" "$result"
result=$("$DB" "$TMPDIR/clone_chain.db" \
  "SELECT name, url FROM dolt_remotes ORDER BY name;")
check "clone of clone keeps only its immediate origin" \
  "origin|$R/clone_chain_source.db" "$result"
result=$("$DB" "$TMPDIR/clone_chain.db" \
  "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "clone of clone rebuilds only origin tracking refs" \
  "remotes/origin/main" "$result"

lazy_chain_uri="file:$TMPDIR/lazy_clone_chain.db?lazy_origin=1"
result=$("$DB" "$lazy_chain_uri" \
  "SELECT dolt_clone('--lazy','$R/clone_chain_source.db');" 2>&1)
check "lazy clone of clone succeeds" "0" "$result"
result=$("$DB" "$lazy_chain_uri" \
  "SELECT name, url FROM dolt_remotes ORDER BY name;")
check "lazy clone of clone keeps only its immediate origin" \
  "origin|$R/clone_chain_source.db" "$result"
result=$("$DB" "$lazy_chain_uri" \
  "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "lazy clone of clone rebuilds only origin tracking refs" \
  "remotes/origin/main" "$result"

"$DB" "$TMPDIR/noop_clone.db" "SELECT dolt_clone('$R/remote.db'); SELECT dolt_fetch('origin','main');" > /dev/null
clone_size_before=$(file_size "$TMPDIR/noop_clone.db")
result=$("$DB" "$TMPDIR/noop_clone.db" "SELECT dolt_fetch('origin','main');")
check "fetch when up-to-date returns 0" "0" "$result"
clone_size_after=$(file_size "$TMPDIR/noop_clone.db")
check "fetch when up-to-date does not grow local" "$clone_size_before" "$clone_size_after"

clone_size_before=$(file_size "$TMPDIR/noop_clone.db")
result=$("$DB" "$TMPDIR/noop_clone.db" "SELECT dolt_pull('origin','main');")
check "pull when up-to-date returns 0" "0" "$result"
clone_size_after=$(file_size "$TMPDIR/noop_clone.db")
check "pull when up-to-date does not grow local" "$clone_size_before" "$clone_size_after"

for clone_mode in eager lazy; do
  ahead_db="$TMPDIR/ahead_$clone_mode.db"
  clone_args="'$R/remote.db'"
  if [ "$clone_mode" = lazy ]; then
    ahead_db="file:$ahead_db?lazy_origin=1"
    clone_args="'--lazy',$clone_args"
  fi
  "$DB" "$ahead_db" "
    SELECT dolt_clone($clone_args);
    INSERT INTO users VALUES(100,'local',40);
    SELECT dolt_commit('-Am','local ahead');
  " > /dev/null
  result=$("$DB" "$ahead_db" "SELECT dolt_pull('--ff-only','origin','main');" 2>&1)
  check "$clone_mode ahead ff-only pull returns 0" "0" "$result"
  "$DB" "$ahead_db" "
    UPDATE users SET age=41 WHERE id=100;
    SELECT dolt_add('users');
    UPDATE users SET age=42 WHERE id=100;
  " > /dev/null
  ahead_state="SELECT dolt_hashof('HEAD'), dolt_hashof_db('STAGED'), dolt_hashof_db('WORKING');"
  state_before=$("$DB" "$ahead_db" "$ahead_state")
  for pull_flag in "" "'--ff-only'," "'--no-ff'," "'--squash',"; do
    result=$("$DB" "$ahead_db" "SELECT dolt_pull(${pull_flag}'origin','main');" 2>&1)
    check "$clone_mode dirty ahead pull $pull_flag returns 0" "0" "$result"
    result=$("$DB" "$ahead_db" "$ahead_state")
    check "$clone_mode ahead pull $pull_flag preserves HEAD, staged and working roots" "$state_before" "$result"
  done
done

result=$("$DB" "$TMPDIR/clone_followup.db" "SELECT dolt_clone('$R/remote.db'); SELECT active_branch(); SELECT count(*) FROM users; SELECT count(*) FROM dolt_remotes;")
check "clone same-session followup queries work" "0
main
3
1" "$result"

"$DB" "$TMPDIR/clone_followup.db" <<'ENDSQL'
INSERT INTO users VALUES(4,'diana',28);
INSERT INTO scores VALUES(4,99.1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','after clone');
.quit
ENDSQL
result=$("$DB" "$TMPDIR/clone_followup.db" "SELECT count(*) FROM users;")
check "clone same-session commit keeps new row" "4" "$result"
result=$("$DB" "$TMPDIR/clone_followup.db" "SELECT count(*) FROM dolt_log;")
check "clone same-session commit writes log" "3" "$result"

result=$("$DB" "$TMPDIR/clone_twice.db" "SELECT dolt_clone('$R/remote.db'); SELECT dolt_clone('$R/remote.db');" 2>&1)
check_match "clone twice errors on second clone" "database is not empty" "$result"
result=$("$DB" "$TMPDIR/clone_twice.db" "SELECT active_branch(); SELECT count(*) FROM users;")
check "clone twice leaves first clone usable" "main
3" "$result"

result=$("$DB" "$TMPDIR/attach_then_clone.db" "ATTACH DATABASE ':memory:' AS aux; CREATE TABLE aux.q(x INT); INSERT INTO aux.q VALUES(1); SELECT dolt_clone('$R/remote.db'); PRAGMA database_list; SELECT active_branch(); SELECT count(*) FROM users; SELECT count(*) FROM aux.q;" | sed 's#^0|main|.*#0|main|PATH#')
check "attach then clone keeps aux attached" "0
0|main|PATH
2|aux|
main
3
1" "$result"

result=$("$DB" "$TMPDIR/clone_then_attach.db" "SELECT dolt_clone('$R/remote.db'); ATTACH DATABASE ':memory:' AS aux; CREATE TABLE aux.q(x INT); INSERT INTO aux.q VALUES(1); PRAGMA database_list; SELECT active_branch(); SELECT count(*) FROM users; SELECT count(*) FROM aux.q;" | sed 's#^0|main|.*#0|main|PATH#')
check "clone then attach works" "0
0|main|PATH
2|aux|
main
3
1" "$result"

echo "=== 4. Push from clone ==="
"$DB" "$TMPDIR/clone.db" <<'ENDSQL'
INSERT INTO users VALUES(4,'diana',28);
INSERT INTO scores VALUES(4,99.1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','add diana');
.quit
ENDSQL
result=$("$DB" "$TMPDIR/clone.db" "SELECT dolt_push('origin','main');")
check "push from clone returns 0" "0" "$result"

clone_head=$("$DB" "$TMPDIR/clone.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$TMPDIR/remote.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "remote head matches clone push" "$clone_head" "$result"

"$DB" "$TMPDIR/src.db" "SELECT dolt_fetch('origin','main');" >/dev/null
detached_head=$("$DB" "$TMPDIR/src.db" "SELECT dolt_hashof('HEAD');")
result=$("$DB" "$TMPDIR/src.db@$detached_head" \
  "SELECT dolt_pull('origin','main');" 2>&1)
check_match "pull from detached head reports detached session" \
  "detached head" "$result"
result=$("$DB" "$TMPDIR/src.db@$detached_head" \
  "SELECT IFNULL(active_branch(),'NULL'); SELECT count(*) FROM users;")
check "failed detached pull preserves snapshot" "NULL
3" "$result"
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_hashof('HEAD');")
check "failed detached pull preserves main ref" "$detached_head" "$result"

echo "=== 5. Fetch ==="
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_fetch('origin','main');")
check "fetch returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_fetch('origin','main','extra');" 2>&1)
check_match "fetch of a missing extra refspec errors" \
  "fetch failed: invalid ref spec: 'extra'" "$result"

printf 'not a database' > "$TMPDIR/garbage_remote.db"
"$DB" "$TMPDIR/garbage_client.db" "SELECT dolt_remote('add','junk','$R/garbage_remote.db');" >/dev/null 2>&1
result=$("$DB" "$TMPDIR/garbage_client.db" "SELECT dolt_fetch('junk');" 2>&1)
check_match "fetch-all from a non-database remote names the failure" "file is not a database" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM users;")
check "data unchanged before pull" "3" "$result"

echo "=== 6. Pull (fast-forward) ==="
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_pull('origin','main');")
check "pull returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_pull('origin','main','extra');" 2>&1)
check_match "pull extra arg errors" "too many arguments|ERROR" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT count(*) FROM users;")
check "src has 4 users after pull" "4" "$result"

result=$("$DB" "$TMPDIR/src.db" "SELECT name FROM users WHERE id=4;")
check "src has diana after pull" "diana" "$result"

echo "=== 7. Push new branch ==="
"$DB" "$TMPDIR/src.db" <<'ENDSQL'
SELECT dolt_branch('feature');
SELECT dolt_checkout('feature');
INSERT INTO users VALUES(5,'eve',22);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','add eve on feature');
SELECT dolt_push('origin','feature');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/remote.db" "SELECT dolt_checkout('feature'); SELECT count(*) FROM users;")
check "remote feature has 5 users" "0
5" "$result"

echo "=== 8. Fetch new branch ==="
result=$("$DB" "$TMPDIR/clone.db" "SELECT dolt_fetch('origin','feature');")
check "fetch feature returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "remote branches lists tracking refs" "remotes/origin/feature
remotes/origin/main" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT count(*) FROM dolt_branches WHERE name='feature';")
check "fetched branch is not local" "0" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/feature';")
check "remote branches name filter and commit metadata" "add eve on feature" "$result"

src_feature=$("$DB" "$TMPDIR/src.db" "SELECT hash FROM dolt_branches WHERE name='feature';")
result=$("$DB" "$TMPDIR/clone.db" "SELECT hash FROM dolt_remote_branches WHERE name='remotes/origin/feature';")
check "remote branches hash matches pushed feature" "$src_feature" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT count(*) FROM dolt_at_users('remotes/origin/feature');")
check "remotes/ name resolves as a ref" "5" "$result"

echo "=== 9. Multiple commits then push ==="
"$DB" "$TMPDIR/src.db" <<'ENDSQL'
SELECT dolt_checkout('main');
INSERT INTO users VALUES(6,'frank',40);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','add frank');
INSERT INTO users VALUES(7,'grace',33);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','add grace');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/remote.db" "SELECT dolt_checkout('main'); SELECT count(*) FROM users;")
check "remote has 6 users after multi-commit push" "0
6" "$result"

echo "=== 10. Pull multiple commits ==="
result=$("$DB" "$TMPDIR/clone.db" "SELECT dolt_pull('origin','main'); SELECT count(*) FROM users;")
check "clone has 6 users after multi-commit pull" "0
6" "$result"

echo "=== 11. Already up-to-date ==="
remote_size_before=$(file_size "$TMPDIR/remote.db")
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('origin','main');")
check "push when up-to-date returns 0" "0" "$result"
remote_size_after=$(file_size "$TMPDIR/remote.db")
check "up-to-date push does not grow remote" "$remote_size_before" "$remote_size_after"

remote_size_before=$(file_size "$TMPDIR/remote.db")
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('origin','main','--force');")
check "force push when up-to-date returns 0" "0" "$result"
remote_size_after=$(file_size "$TMPDIR/remote.db")
check "up-to-date force push does not grow remote" "$remote_size_before" "$remote_size_after"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_pull('origin','main');")
check "pull when up-to-date returns 0" "0" "$result"

echo "=== 12. Force push ==="
"$DB" "$TMPDIR/src.db" <<'ENDSQL'
DELETE FROM users WHERE id>5;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','revert to 5 users');
.quit
ENDSQL
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('origin','main');")
check "push descendant commit succeeds" "0" "$result"

src_head=$("$DB" "$TMPDIR/src.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$TMPDIR/remote.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "remote head matches revert push" "$src_head" "$result"

echo "=== 13. Schema changes push/pull ==="
"$DB" "$TMPDIR/src.db" <<'ENDSQL'
SELECT dolt_checkout('main');
ALTER TABLE users ADD COLUMN email TEXT;
UPDATE users SET email='alice@test.com' WHERE id=1;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','add email column');
SELECT dolt_push('origin','main');
.quit
ENDSQL

src_head=$("$DB" "$TMPDIR/src.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$TMPDIR/remote.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "remote head matches schema push" "$src_head" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT dolt_reset('--hard');")
check "clone reset before schema pull" "0" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT dolt_pull('origin','main');")
check "clone pull schema change succeeds" "0" "$result"

result=$("$DB" "$TMPDIR/clone.db" "SELECT email FROM users WHERE id=1;")
check "clone pulled schema change" "alice@test.com" "$result"

echo "=== 14. Pull full-ancestry fast-forward ==="
"$DB" "$TMPDIR/anc_src.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','base');
SELECT dolt_branch('side');
SELECT dolt_checkout('side');
INSERT INTO t VALUES(2,'side');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','side commit');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main commit');
SELECT dolt_remote('add','origin','$R/anc_remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','side');
.quit
ENDSQL

"$DB" "$TMPDIR/anc_remote_client.db" <<ENDSQL
SELECT dolt_clone('$R/anc_remote.db');
SELECT dolt_checkout('main');
SELECT dolt_merge('origin/side');
SELECT dolt_branch('--force','side','main');
SELECT dolt_push('origin','side');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/anc_src.db" "SELECT dolt_checkout('side'); SELECT dolt_pull('origin','side'); SELECT count(*) FROM t;")
check "pull with non-first-parent ancestry succeeds" "0
0
3" "$result"

result=$("$DB" "$TMPDIR/anc_src.db/side" "SELECT v FROM t ORDER BY id;")
check "pull with non-first-parent ancestry brings merged rows" "base
side
main" "$result"

echo "=== 15. Clone into seeded dirty db fails safely ==="
"$DB" "$TMPDIR/seeded_dirty.db" <<'ENDSQL'
CREATE TABLE local_only(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO local_only VALUES(1,'local');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/seeded_dirty.db" "SELECT dolt_clone('$R/remote.db');" 2>&1)
check "clone into seeded dirty db errors" "1" "$(echo "$result" | grep -c 'uncommitted changes')"

result=$("$DB" "$TMPDIR/seeded_dirty.db" "SELECT count(*) FROM local_only;")
check "clone into seeded dirty db keeps local rows" "1" "$result"

result=$("$DB" "$TMPDIR/seeded_dirty.db" "SELECT count(*) FROM dolt_remotes;")
check "clone into seeded dirty db keeps remotes empty" "0" "$result"

echo "=== 15b. Tag push and fetch ==="
"$DB" "$TMPDIR/tag_src.db" <<ENDSQL
CREATE TABLE tag_rows(id INTEGER PRIMARY KEY);
INSERT INTO tag_rows VALUES(1);
SELECT dolt_commit('-Am','tag c1');
SELECT dolt_tag('v1','-m','first release');
SELECT dolt_remote('add','origin','$R/tag_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/tag_remote.db" "SELECT count(*) FROM dolt_tags;")
check "branch push does not implicitly push tags" "0" "$result"

result=$("$DB" "$TMPDIR/tag_src.db" "SELECT dolt_push('origin','v1');")
check "named tag push returns 0" "0" "$result"
result=$("$DB" "$TMPDIR/tag_remote.db" \
  "SELECT tag_name || '|' || message FROM dolt_tags;")
check "named tag push preserves metadata" "v1|first release" "$result"

"$DB" "$TMPDIR/tag_clone.db" "SELECT dolt_clone('$R/tag_remote.db');" >/dev/null
"$DB" "$TMPDIR/tag_src.db" <<'ENDSQL' >/dev/null
INSERT INTO tag_rows VALUES(2);
SELECT dolt_commit('-Am','tag c2');
SELECT dolt_tag('v2','-m','second release');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','--tags');
ENDSQL
result=$("$DB" "$TMPDIR/tag_remote.db" \
  "SELECT group_concat(tag_name, ',') FROM (SELECT tag_name FROM dolt_tags ORDER BY tag_name);")
check "--tags pushes every local tag" "v1,v2" "$result"

result=$("$DB" "$TMPDIR/tag_clone.db" \
  "SELECT dolt_fetch('origin','main'); SELECT group_concat(tag_name, ',') FROM (SELECT tag_name FROM dolt_tags ORDER BY tag_name);")
check "fetch follows tags on fetched commits" $'0\nv1,v2' "$result"

"$DB" "$TMPDIR/tag_remote.db" \
  "SELECT dolt_tag('remote-only','-m','made remotely'); SELECT dolt_tag('collision','-m','remote value');" >/dev/null
"$DB" "$TMPDIR/tag_clone.db" \
  "SELECT dolt_tag('collision','-m','local value');" >/dev/null
result=$("$DB" "$TMPDIR/tag_clone.db" \
  "SELECT dolt_fetch('origin','main'); SELECT group_concat(tag_name, ',') FROM (SELECT tag_name FROM dolt_tags ORDER BY tag_name); SELECT message FROM dolt_tags WHERE tag_name='collision';")
check "fetch adds remote tags and replaces local collisions" \
  $'0\ncollision,remote-only,v1,v2\nremote value' "$result"

"$DB" "$TMPDIR/tag_src.db" \
  "SELECT dolt_tag('replace-me','HEAD~1','-m','local replacement');" >/dev/null
"$DB" "$TMPDIR/tag_remote.db" \
  "SELECT dolt_tag('replace-me','-m','remote original');" >/dev/null
result=$("$DB" "$TMPDIR/tag_src.db" "SELECT dolt_push('origin','replace-me');")
check "named tag push replaces the same remote tag" "0" "$result"
result=$("$DB" "$TMPDIR/tag_remote.db" \
  "SELECT message FROM dolt_tags WHERE tag_name='replace-me';")
check "remote tag replacement preserves local metadata" "local replacement" "$result"

"$DB" "$TMPDIR/tag_src.db" \
  "SELECT dolt_tag('v3','-m','must not leak');" >/dev/null
result=$("$DB" "$TMPDIR/tag_src.db" \
  "SELECT dolt_push('origin','--tags','main');" 2>&1)
check_match "--tags rejects a branch argument" \
  "tags cannot be combined with a branch|ERROR" "$result"
result=$("$DB" "$TMPDIR/tag_remote.db" \
  "SELECT count(*) FROM dolt_tags WHERE tag_name='v3';")
check "failed --tags leaves remote tags unchanged" "0" "$result"

result=$("$DB" "$TMPDIR/tag_src.db" \
  "SELECT dolt_push('missing','--tags');" 2>&1)
check_match "--tags to unknown remote errors" "remote not found|ERROR" "$result"
result=$("$DB" "$TMPDIR/tag_src.db" \
  "SELECT count(*) FROM dolt_tags WHERE tag_name='v3';")
check "failed --tags preserves local tags" "1" "$result"

"$DB" "$TMPDIR/no_tag_src.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','no tags');
SELECT dolt_remote('add','origin','$R/no_tag_remote.db');
SELECT dolt_push('origin','main');
ENDSQL
result=$("$DB" "$TMPDIR/no_tag_src.db" \
  "SELECT dolt_push('origin','--tags');")
check "--tags with no local tags is a no-op" "0" "$result"

echo "=== Delete pushes validate the remote target ==="
PD="$TMPDIR/push_delete"
mkdir -p "$PD"
"$DB" "$PD/src.db" "
  CREATE TABLE t(id INT PRIMARY KEY,v TEXT);
  INSERT INTO t VALUES(1,'base');
  SELECT dolt_commit('-Am','base');
  SELECT dolt_branch('topic');
  SELECT dolt_branch('keep');
  SELECT dolt_remote('add','origin','file://$PD/remote.db');
  SELECT dolt_push('origin','main','topic','keep');
  SELECT dolt_tag('v1');
  SELECT dolt_push('origin','v1');
  UPDATE t SET v='staged';
  SELECT dolt_add('t');
  UPDATE t SET v='working';
" >/dev/null
delete_local_state="
SELECT dolt_hashof('HEAD'),dolt_hashof_db('STAGED'),dolt_hashof_db('WORKING');
SELECT name,latest_commit_message FROM dolt_remote_branches ORDER BY name;
"
delete_remote_state="
SELECT name FROM dolt_branches ORDER BY name;
SELECT tag_name FROM dolt_tags ORDER BY tag_name;
SELECT dolt_hashof('HEAD');
SELECT id,v FROM t;
"
local_before=$("$DB" "$PD/src.db" "$delete_local_state")
remote_before=$("$DB" "$PD/remote.db" "$delete_remote_state")
for mode in normal force; do
  flag=""
  [ "$mode" != force ] || flag=",'--force'"
  for target in nosuch refs/heads/nosuch refs/tags/nosuch; do
    result=$("$DB" "$PD/src.db" "SELECT dolt_push('origin',':$target'$flag);" 2>&1)
    case "$target" in
      refs/tags/*) pattern="failed to delete remote; '$target' from remote 'origin'; tag not found" ;;
      *) pattern="failed to delete remote; 'refs/heads/nosuch' from remote 'origin'; branch not found" ;;
    esac
    check_match "$mode deletion of $target reports the target error" "$pattern" "$result"
    result=$("$DB" "$PD/src.db" "$delete_local_state")
    check "$mode deletion of $target preserves local roots and tracking refs" "$local_before" "$result"
    result=$("$DB" "$PD/remote.db" "$delete_remote_state")
    check "$mode deletion of $target preserves remote refs, tags and rows" "$remote_before" "$result"
  done
done
for target in topic refs/heads/keep refs/tags/v1; do
  result=$("$DB" "$PD/src.db" "SELECT dolt_push('origin',':$target');" 2>&1)
  check "deletion of $target succeeds" "0" "$result"
done
result=$("$DB" "$PD/remote.db" "SELECT name FROM dolt_branches; SELECT tag_name FROM dolt_tags; SELECT id,v FROM t;")
check "valid deletions preserve the remote main branch and rows" "main
1|base" "$result"
result=$("$DB" "$PD/src.db" "SELECT name FROM dolt_remote_branches; SELECT v FROM t; SELECT v FROM dolt_at_t('STAGED');")
check "valid deletions remove only the target tracking refs and preserve edits" "remotes/origin/main
working
staged" "$result"

echo "=== 16. Error cases ==="
result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('nonexistent','main');" 2>&1)
check "push to unknown remote errors" "1" "$(echo "$result" | grep -c 'remote not found')"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_push('origin','nonexistent');" 2>&1)
check "push unknown branch errors" "1" "$(echo "$result" | grep -c 'push failed')"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','origin','$R/duplicate.db');" 2>&1)
check "duplicate remote add errors" "1" "$(echo "$result" | grep -c 'remote already exists')"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_remote('remove','missing_remote');" 2>&1)
check "missing remote remove errors" "1" "$(echo "$result" | grep -c 'remote not found')"

result=$("$DB" "$TMPDIR/src.db" "SELECT dolt_clone('$R/remote.db');" 2>&1)
check "clone into non-empty errors" "1" "$(echo "$result" | grep -c 'not empty')"

result=$("$DB" "$TMPDIR/err.db" "SELECT dolt_clone('/no/scheme');" 2>&1)
check "clone without scheme errors" "1" "$(echo "$result" | grep -c 'file://')"

# Missing parent fails at remote open (CANTOPEN / "failed to open remote"),
# not later in doltliteClone ("clone failed").
result=$("$DB" "$TMPDIR/err2.db" "SELECT dolt_clone('file:///nonexistent/path.db');" 2>&1)
check "clone nonexistent file errors" "1" "$(echo "$result" | grep -cE 'failed to open remote|clone failed')"

: > "$TMPDIR/zero_remote.db"
"$DB" "$TMPDIR/zero_client.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','base');
SELECT dolt_remote('add','origin','file://$TMPDIR/zero_remote.db');
.quit
ENDSQL
result=$("$DB" "$TMPDIR/zero_client.db" "SELECT dolt_fetch('origin','main');" 2>&1)
check_match "fetch from a zero-byte remote fails at open" "failed to open remote" "$result"
result=$("$DB" "$TMPDIR/zero_clone.db" "SELECT dolt_clone('file://$TMPDIR/zero_remote.db');" 2>&1)
check_match "clone of a zero-byte remote fails at open" "failed to open remote" "$result"
check "zero-byte remote stays empty" "0" "$(file_size "$TMPDIR/zero_remote.db")"

echo "=== 17. Empty table push/clone ==="
"$DB" "$TMPDIR/empty_src.db" <<ENDSQL
CREATE TABLE empty_t(id INTEGER PRIMARY KEY);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','empty table');
SELECT dolt_remote('add','origin','$R/empty_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL
result=$("$DB" "$TMPDIR/empty_clone.db" "SELECT dolt_clone('$R/empty_remote.db');")
check "clone with empty table returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/empty_clone.db" "SELECT count(*) FROM empty_t;")
check "empty table exists in clone" "0" "$result"

echo "=== 18. Large data push/clone ==="
"$DB" "$TMPDIR/large_src.db" <<ENDSQL
CREATE TABLE big(id INTEGER PRIMARY KEY, data TEXT);
WITH RECURSIVE cnt(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM cnt WHERE x<500)
INSERT INTO big SELECT x, printf('row_%d_padding_data_%s', x, hex(randomblob(50))) FROM cnt;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','500 rows');
SELECT dolt_remote('add','origin','$R/large_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL
result=$("$DB" "$TMPDIR/large_clone.db" "SELECT dolt_clone('$R/large_remote.db');")
check "clone 500 rows returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/large_clone.db" "SELECT count(*) FROM big;")
check "clone has 500 rows" "500" "$result"

echo "=== 18b. Large transfers drain below the heap limit ==="
"$DB" "$TMPDIR/drain_src.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, val INTEGER);
WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<4000000)
INSERT INTO t SELECT x, 'row_'||x, x%1000 FROM c;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','4M');
SELECT dolt_remote('add','origin','$R/drain_remote.db');
.quit
ENDSQL
if result=$("$DB" "$TMPDIR/drain_src.db" \
  "PRAGMA hard_heap_limit=134217728; SELECT dolt_push('origin','main');" 2>&1); then
  actual=0
else
  actual=1
fi
check "large push stays below heap limit" "0" "$actual"

if result=$("$DB" "$TMPDIR/drain_clone.db" \
  "PRAGMA hard_heap_limit=134217728; SELECT dolt_clone('$R/drain_remote.db');" 2>&1); then
  actual=0
else
  actual=1
fi
check "large clone stays below heap limit" "0" "$actual"

result=$("$DB" "$TMPDIR/drain_clone.db" "SELECT count(*) FROM t;")
check "large bounded clone has all rows" "4000000" "$result"

echo "=== 19. Push to second remote ==="
"$DB" "$TMPDIR/src.db" "SELECT dolt_remote('add','mirror','$R/mirror.db'); SELECT dolt_push('mirror','main');" > /dev/null
src_head=$("$DB" "$TMPDIR/src.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$TMPDIR/mirror.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "mirror head matches pushed main" "$src_head" "$result"

echo "=== 20. Clone preserves multiple branches ==="
result=$("$DB" "$TMPDIR/multi_clone.db" "SELECT dolt_clone('$R/remote.db');")
check "multi-branch clone returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/multi_clone.db" "SELECT count(*) FROM dolt_branches; SELECT count(*) FROM dolt_remote_branches;")
check "clone has the checked-out branch and tracks 2" "1
2" "$result"

result=$("$DB" "$TMPDIR/branch_opt_clone.db" "SELECT dolt_clone('-b','feature','$R/remote.db'); SELECT active_branch(); SELECT group_concat(name) FROM dolt_branches;")
check "clone -b checks out only that branch" "0
feature
feature" "$result"
result=$("$DB" "$TMPDIR/branch_opt_clone.db" "SELECT active_branch();")
check "clone -b reopens on that branch" "feature" "$result"
result=$("$DB" "$TMPDIR/branch_opt_missing.db" "SELECT dolt_clone('--branch','nope','$R/remote.db');" 2>&1)
check_match "clone -b of a missing branch errors" "branch not found on remote" "$result"
result=$("$DB" "$TMPDIR/branch_opt_missing.db" "SELECT count(*) FROM dolt_remotes; SELECT count(*) FROM sqlite_master WHERE type='table';")
check "clone -b of a missing branch installs nothing" "0
0" "$result"
result=$("$DB" "$TMPDIR/branch_opt_missing.db" "SELECT dolt_clone('$R/remote.db');")
check "clone after a refused clone -b succeeds" "0" "$result"

echo "=== 21. Deep history push/clone (20 commits) ==="
"$DB" "$TMPDIR/deep_src.db" <<ENDSQL
CREATE TABLE log(id INTEGER PRIMARY KEY, step INTEGER, msg TEXT);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','create log table');
.quit
ENDSQL
for i in $(seq 1 20); do
  "$DB" "$TMPDIR/deep_src.db" "INSERT INTO log VALUES($i,$i,'step $i'); SELECT dolt_add('-A'); SELECT dolt_commit('-m','step $i');" > /dev/null
done
"$DB" "$TMPDIR/deep_src.db" "SELECT dolt_remote('add','origin','$R/deep_remote.db'); SELECT dolt_push('origin','main');" > /dev/null

result=$("$DB" "$TMPDIR/deep_clone.db" "SELECT dolt_clone('$R/deep_remote.db');")
check "deep clone returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/deep_clone.db" "SELECT count(*) FROM log;")
check "deep clone has 20 rows" "20" "$result"

result=$("$DB" "$TMPDIR/deep_clone.db" "SELECT count(*) FROM dolt_log;")
check "deep clone has 22 commits" "22" "$result"

echo "=== 22. Diverged branches: push both, clone gets all ==="
"$DB" "$TMPDIR/div_src.db" <<ENDSQL
CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO items VALUES(1,'base');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','base commit');
SELECT dolt_branch('branchA');
SELECT dolt_branch('branchB');
.quit
ENDSQL

"$DB" "$TMPDIR/div_src.db" "SELECT dolt_checkout('branchA');" > /dev/null
for i in $(seq 2 11); do
  "$DB" "$TMPDIR/div_src.db/branchA" "INSERT INTO items VALUES($i,'A_$i'); SELECT dolt_add('-A'); SELECT dolt_commit('-m','A step $i');" > /dev/null
done

"$DB" "$TMPDIR/div_src.db" "SELECT dolt_checkout('branchB');" > /dev/null
for i in $(seq 100 109); do
  "$DB" "$TMPDIR/div_src.db/branchB" "INSERT INTO items VALUES($i,'B_$i'); SELECT dolt_add('-A'); SELECT dolt_commit('-m','B step $i');" > /dev/null
done

"$DB" "$TMPDIR/div_src.db" <<ENDSQL
SELECT dolt_remote('add','origin','$R/div_remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','branchA');
SELECT dolt_push('origin','branchB');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/div_clone.db" "SELECT dolt_clone('$R/div_remote.db');")
check "diverged clone returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/div_clone.db" "SELECT count(*) FROM dolt_branches; SELECT count(*) FROM dolt_remote_branches;")
check "div clone has the checked-out branch and tracks 3" "1
3" "$result"

result=$("$DB" "$TMPDIR/div_clone.db" "SELECT dolt_checkout('branchA'); SELECT count(*) FROM items;")
check "div clone branchA has 11 items" "0
11" "$result"

result=$("$DB" "$TMPDIR/div_clone.db" "SELECT dolt_checkout('branchB'); SELECT count(*) FROM items;")
check "div clone branchB has 11 items" "0
11" "$result"

result=$("$DB" "$TMPDIR/div_clone.db" "SELECT dolt_checkout('main'); SELECT count(*) FROM items;")
check "div clone main has 1 item" "0
1" "$result"

echo "=== 23. Incremental fetch: push more, fetch only new ==="
"$DB" "$TMPDIR/div_src.db" "SELECT dolt_checkout('branchA');" > /dev/null
for i in $(seq 12 16); do
  "$DB" "$TMPDIR/div_src.db/branchA" "INSERT INTO items VALUES($i,'A_$i'); SELECT dolt_add('-A'); SELECT dolt_commit('-m','A step $i');" > /dev/null
done
"$DB" "$TMPDIR/div_src.db/branchA" "SELECT dolt_push('origin','branchA');" > /dev/null

result=$("$DB" "$TMPDIR/div_clone.db" "SELECT dolt_fetch('origin','branchA');")
check "incremental fetch returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/div_clone.db" "SELECT dolt_checkout('-b','trackA','origin/branchA'); SELECT active_branch(); SELECT count(*) FROM items;")
check "checkout from fetched tracking branch" "0
trackA
16" "$result"

"$DB" "$TMPDIR/div_clone.db" "SELECT dolt_checkout('branchA');" > /dev/null
result=$("$DB" "$TMPDIR/div_clone.db/branchA" "SELECT dolt_pull('origin','branchA'); SELECT count(*) FROM items;")
check "incremental pull has 16 items" "0
16" "$result"

echo "=== 24. Push after merge ==="
"$DB" "$TMPDIR/merge_src.db" <<ENDSQL
CREATE TABLE doc(id INTEGER PRIMARY KEY, text TEXT);
INSERT INTO doc VALUES(1,'original');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','base');
SELECT dolt_branch('edit');
SELECT dolt_checkout('edit');
UPDATE doc SET text='edited' WHERE id=1;
INSERT INTO doc VALUES(2,'new from edit');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','edit changes');
SELECT dolt_checkout('main');
INSERT INTO doc VALUES(3,'new from main');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main changes');
SELECT dolt_merge('edit');
SELECT dolt_remote('add','origin','$R/merge_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/merge_clone.db" "SELECT dolt_clone('$R/merge_remote.db');")
check "merge clone returns 0" "0" "$result"

result=$("$DB" "$TMPDIR/merge_clone.db" "SELECT count(*) FROM doc;")
check "merge clone has 3 docs" "3" "$result"

result=$("$DB" "$TMPDIR/merge_clone.db" "SELECT count(*) FROM dolt_log;")
check "merge clone has commit history" "5" "$result"

echo "=== 25. Round-trip: A→remote→B→remote→A (3 hops) ==="
"$DB" "$TMPDIR/hop_a.db" <<ENDSQL
CREATE TABLE chain(id INTEGER PRIMARY KEY, who TEXT);
INSERT INTO chain VALUES(1,'hop_a');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','from A');
SELECT dolt_remote('add','origin','$R/hop_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/hop_b.db" "SELECT dolt_clone('$R/hop_remote.db');")
check "hop B clone ok" "0" "$result"

"$DB" "$TMPDIR/hop_b.db" <<'ENDSQL'
INSERT INTO chain VALUES(2,'hop_b');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','from B');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/hop_a.db" "SELECT dolt_pull('origin','main'); SELECT count(*) FROM chain;")
check "A pulled B's data" "0
2" "$result"

"$DB" "$TMPDIR/hop_a.db" <<'ENDSQL'
INSERT INTO chain VALUES(3,'hop_a_again');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','from A again');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/hop_b.db" "SELECT dolt_pull('origin','main'); SELECT count(*) FROM chain;")
check "B pulled A's latest" "0
3" "$result"

result=$("$DB" "$TMPDIR/hop_b.db" "SELECT who FROM chain ORDER BY id;")
check "B has full chain" "hop_a
hop_b
hop_a_again" "$result"

echo "=== 26. Shared AUTOINCREMENT across clones ==="
"$DB" "$TMPDIR/ai_a.db" <<ENDSQL
CREATE TABLE seq(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);
INSERT INTO seq(v) VALUES('a'),('b');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','init');
SELECT dolt_remote('add','origin','$R/ai_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/ai_b.db" "SELECT dolt_clone('$R/ai_remote.db');")
check "ai B clone ok" "0" "$result"

"$DB" "$TMPDIR/ai_b.db" <<'ENDSQL'
INSERT INTO seq(v) VALUES('c');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','from B');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/ai_b.db" "SELECT id || '|' || v FROM seq ORDER BY id;")
check "B continues from shared counter (1,2,3)" "1|a
2|b
3|c" "$result"

result=$("$DB" "$TMPDIR/ai_a.db" "SELECT dolt_pull('origin','main');")
check "A pulled B" "0" "$result"

"$DB" "$TMPDIR/ai_a.db" <<'ENDSQL'
INSERT INTO seq(v) VALUES('d');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','from A');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/ai_a.db" "SELECT id || '|' || v FROM seq ORDER BY id;")
check "A continues from pulled counter (1,2,3,4)" "1|a
2|b
3|c
4|d" "$result"

echo "=== 27. Non-fast-forward push rejection ==="
"$DB" "$TMPDIR/nff_a.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','init');
SELECT dolt_remote('add','origin','$R/nff_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/nff_b.db" "SELECT dolt_clone('$R/nff_remote.db');")
check "nff clone ok" "0" "$result"

"$DB" "$TMPDIR/nff_a.db" <<'ENDSQL'
INSERT INTO t VALUES(2,2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','A commit');
SELECT dolt_push('origin','main');
.quit
ENDSQL

"$DB" "$TMPDIR/nff_b.db" <<'ENDSQL'
INSERT INTO t VALUES(10,10);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','B commit');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/nff_b.db" "SELECT dolt_push('origin','main');" 2>&1)
check_match "non-ff push rejected" "not a fast-forward" "$result"

result=$("$DB" "$TMPDIR/nff_b.db" "SELECT dolt_push('origin','main','--force');")
check "force push succeeds" "0" "$result"

echo "=== Direct multi-branch clone starts every branch clean ==="
"$DB" "$TMPDIR/direct_ws_src.db" <<'ENDSQL'
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','feature');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-Am','feature change');
SELECT dolt_checkout('main');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/direct_ws_clone.db" \
  "SELECT dolt_clone('$R/direct_ws_src.db'); SELECT active_branch(); SELECT name,dirty FROM dolt_branches ORDER BY name; SELECT dolt_checkout('feature'); SELECT name,dirty FROM dolt_branches ORDER BY name;" 2>&1)
check "direct clone checks out a clean non-current branch" "0
main
main|0
0
feature|0
main|0" "$result"

echo "=== Working sets do not push/pull (Dolt 2.2.2 semantics) ==="
# A push carries commits and refs only. A dirty working set stays local, and
# every branch on a clone starts clean at its head -- a kept working-set hash
# would name a chunk the commit-graph sync never fetches, wedging
# dolt_branches and dolt_checkout on the clone.

"$DB" "$TMPDIR/ws_src.db" <<ENDSQL
CREATE TABLE t(a INTEGER PRIMARY KEY, b TEXT);
INSERT INTO t VALUES(1,'main-row');
SELECT dolt_commit('-Am','init');
SELECT dolt_remote('add','origin','$R/ws_remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_checkout('-b','feature');
INSERT INTO t VALUES(2,'feat-row');
SELECT dolt_commit('-am','feat commit');
INSERT INTO t VALUES(3,'dirty-uncommitted');
SELECT dolt_push('origin','feature');
.quit
ENDSQL

result=$("$DB" "$TMPDIR/ws_clone.db" "SELECT dolt_clone('$R/ws_remote.db');" 2>&1)
check_match "multi-branch clone succeeds" "^0$" "$result"

result=$("$DB" "$TMPDIR/ws_clone.db" "SELECT name, dirty FROM dolt_branches ORDER BY name; SELECT name FROM dolt_remote_branches ORDER BY name;" 2>&1)
check "clone lists the clean checked-out branch and tracks the rest" "main|0
remotes/origin/feature
remotes/origin/main" "$result"

result=$("$DB" "$TMPDIR/ws_clone.db" "SELECT dolt_checkout('feature'); SELECT count(*) FROM t; SELECT count(*) FROM dolt_status;" 2>&1)
check "cloned branch checks out clean at its head" "0
2
0" "$result"

result=$("$DB" "$TMPDIR/ws_src.db" "SELECT dolt_checkout('feature'); SELECT b FROM t WHERE a=3; SELECT count(*) FROM dolt_status;")
check "dirty row stays in the source working set" "0
dirty-uncommitted
1" "$result"

"$DB" "$TMPDIR/preopened_remote.db" "SELECT 1;" >/dev/null
result=$("$DB" "$TMPDIR/preopened_src.db" \
  "SELECT dolt_clone('$R/preopened_remote.db'); CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1); SELECT dolt_commit('-Am','initial'); SELECT dolt_push('origin','main');" 2>&1 | tail -1)
check "clean pre-opened remote accepts initial push" "0" "$result"
result=$("$DB" "$TMPDIR/preopened_remote.db" "SELECT id FROM t;")
check "initial push lands in clean pre-opened remote" "1" "$result"

"$DB" "$TMPDIR/push_ws_src.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','initial');
SELECT dolt_remote('add','origin','$R/push_ws_remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL
"$DB" "$TMPDIR/push_ws_remote.db" <<'ENDSQL'
INSERT INTO t VALUES(99);
CREATE TABLE staged_only(id INTEGER PRIMARY KEY);
INSERT INTO staged_only VALUES(7);
SELECT dolt_add('staged_only');
.quit
ENDSQL
result=$("$DB" "$TMPDIR/push_ws_src.db" \
  "SELECT dolt_push('origin','main');" 2>&1)
check_match "no-op push rejects a target working set" \
  "remote branch has uncommitted changes" "$result"
result=$("$DB" "$TMPDIR/push_ws_src.db" \
  "SELECT dolt_push('origin','main','--force');" 2>&1)
check_match "no-op force push rejects a target working set" \
  "remote branch has uncommitted changes" "$result"
result=$("$DB" "$TMPDIR/push_ws_src.db" \
  "SELECT dolt_checkout('-b','feature'); INSERT INTO t VALUES(3); SELECT dolt_commit('-am','feature'); SELECT dolt_push('origin','feature');" 2>&1 | tail -1)
check "dirty main does not block push to feature" "0" "$result"
result=$("$DB" "$TMPDIR/push_ws_remote.db/feature" \
  "SELECT count(*) FROM t WHERE id=3;")
check "feature push lands beside dirty main" "1" "$result"
remote_head_before=$("$DB" "$TMPDIR/push_ws_remote.db" \
  "SELECT commit_hash FROM dolt_log LIMIT 1;")
"$DB" "$TMPDIR/push_ws_src.db" \
  "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','next');" >/dev/null

result=$("$DB" "$TMPDIR/push_ws_src.db" \
  "SELECT dolt_push('origin','main');" 2>&1)
check_match "push rejects a target working set" \
  "remote branch has uncommitted changes" "$result"
result=$("$DB" "$TMPDIR/push_ws_src.db" \
  "SELECT dolt_push('origin','main','--force');" 2>&1)
check_match "force push rejects a target working set" \
  "remote branch has uncommitted changes" "$result"

remote_head_after=$("$DB" "$TMPDIR/push_ws_remote.db" \
  "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "rejected pushes leave remote head unchanged" \
  "$remote_head_before" "$remote_head_after"
result=$("$DB" "$TMPDIR/push_ws_remote.db" \
  "SELECT group_concat(id, ',') FROM (SELECT id FROM t ORDER BY id); SELECT id FROM staged_only; SELECT table_name || '|' || staged FROM dolt_status ORDER BY table_name, staged;")
check "rejected pushes preserve working and staged changes" \
"1,99
7
staged_only|1
t|0" "$result"

echo "=== Lazy file clone faults data in and survives reopen ==="
"$DB" "$TMPDIR/lazy_origin.db" <<'ENDSQL' > /dev/null
CREATE TABLE lazy_rows(id INTEGER PRIMARY KEY, v TEXT, payload BLOB);
CREATE TABLE lazy_cold(id INTEGER PRIMARY KEY, payload BLOB);
WITH RECURSIVE seq(i) AS (
  VALUES(1) UNION ALL SELECT i + 1 FROM seq WHERE i < 800
)
INSERT INTO lazy_rows SELECT i, printf('row-%04d', i), randomblob(2048) FROM seq;
WITH RECURSIVE seq(i) AS (
  VALUES(1) UNION ALL SELECT i + 1 FROM seq WHERE i < 100
)
INSERT INTO lazy_cold SELECT i, randomblob(4096) FROM seq;
SELECT dolt_commit('-Am','lazy base');
UPDATE lazy_rows SET v='changed' WHERE id=1;
INSERT INTO lazy_rows VALUES(801,'added',randomblob(2048));
SELECT dolt_commit('-am','lazy update');
SELECT dolt_branch('feature');
.quit
ENDSQL

"$DB" "$TMPDIR/lazy_revision_origin.db" <<'ENDSQL' > /dev/null
CREATE TABLE base_t(id INTEGER PRIMARY KEY);
INSERT INTO base_t VALUES(1),(2);
SELECT dolt_commit('-Am','revision base');
CREATE TABLE main_t(id INTEGER PRIMARY KEY);
INSERT INTO main_t VALUES(1),(2),(3);
SELECT dolt_commit('-Am','revision main');
SELECT dolt_tag('base-tag','HEAD~1');
SELECT dolt_checkout('-b','feature');
CREATE TABLE feature_t(id INTEGER PRIMARY KEY);
INSERT INTO feature_t VALUES(1),(2),(3),(4);
SELECT dolt_commit('-Am','revision feature');
SELECT dolt_checkout('main');
.quit
ENDSQL

lazy_revision_base=$("$DB" "$TMPDIR/lazy_revision_origin.db" \
  "SELECT dolt_hashof('HEAD~1');")
lazy_revision_tables="SELECT group_concat(name, ',') FROM (SELECT name FROM sqlite_master WHERE type='table' ORDER BY name);"

result=$("$DB" "file:lazy_revision_branch?mode=memory&lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','feature','$R/lazy_revision_origin.db'); SELECT active_branch(); $lazy_revision_tables SELECT count(*) FROM feature_t;")
check "lazy clone opens a non-default branch working set" "0
feature
base_t,feature_t,main_t
4" "$result"

"$DB" "$TMPDIR/lazy_revision_origin.db" "SELECT dolt_default_branch('feature');" >/dev/null
lazy_head_case=0
for revision in HEAD head; do
  lazy_head_case=$((lazy_head_case+1))
  lazy_head_file="$TMPDIR/lazy_revision_head_$lazy_head_case.db"
  result=$("$DB" "file:lazy_revision_$revision?mode=memory&lazy_origin=1" \
    "SELECT dolt_clone('--lazy','--revision','$revision','$R/lazy_revision_origin.db'); SELECT active_branch(); $lazy_revision_tables SELECT count(*) FROM feature_t;")
  check "lazy clone resolves $revision to the default branch" "0
feature
base_t,feature_t,main_t
4" "$result"
  result=$("$DB" "file:$lazy_head_file?lazy_origin=1" \
    "SELECT dolt_clone('--lazy','--revision','$revision','$R/lazy_revision_origin.db'); SELECT active_branch(); $lazy_revision_tables SELECT count(*) FROM feature_t;")
  check "lazy file clone resolves $revision to the default branch" "0
feature
base_t,feature_t,main_t
4" "$result"
  result=$("$DB" "file:$lazy_head_file/$revision?lazy_origin=1" \
    "SELECT active_branch(); SELECT count(*) FROM feature_t;")
  check "lazy $revision path reopens the default branch" "feature
4" "$result"
done
"$DB" "$TMPDIR/lazy_revision_origin.db" "SELECT dolt_default_branch('main');" >/dev/null

result=$("$DB" "file:lazy_revision_commit?mode=memory&lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','$lazy_revision_base','$R/lazy_revision_origin.db'); SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD'); $lazy_revision_tables SELECT count(*) FROM base_t;")
check "lazy clone opens a detached commit" "0
NULL
$lazy_revision_base
base_t
2" "$result"

result=$("$DB" "file:lazy_revision_tag?mode=memory&lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','base-tag','$R/lazy_revision_origin.db'); SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD'); $lazy_revision_tables SELECT count(*) FROM base_t;")
check "lazy clone opens a detached tag" "0
NULL
$lazy_revision_base
base_t
2" "$result"

result=$("$DB" "file:lazy_revision_ancestor?mode=memory&lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','HEAD~1','$R/lazy_revision_origin.db'); SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD'); $lazy_revision_tables SELECT count(*) FROM base_t;")
check "lazy clone opens a detached ancestor" "0
NULL
$lazy_revision_base
base_t
2" "$result"

result=$("$DB" "file:lazy_revision_write?mode=memory&lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','base-tag','$R/lazy_revision_origin.db'); INSERT INTO base_t VALUES(3);" 2>&1)
check_match "lazy detached revision rejects writes" "readonly|read-only" "$result"

result=$("$DB" "file:lazy_revision_requires_lazy?mode=memory&lazy_origin=1" \
  "SELECT dolt_clone('--revision','main','$R/lazy_revision_origin.db');" 2>&1)
check_match "clone revision requires lazy mode" "revision requires --lazy" "$result"

result=$("$DB" "$TMPDIR/lazy_failed_rev.db" <<ENDSQL 2>&1
SELECT dolt_clone('--lazy','--revision','no_such_rev','$R/lazy_revision_origin.db');
SELECT dolt_remote('add','origin','$R/lazy_revision_origin.db');
SELECT dolt_fetch('origin');
SELECT dolt_checkout('-b','fetched','origin/main');
SELECT dolt_remote('remove','origin');
SELECT count(*) FROM dolt_remotes;
ENDSQL
)
check_match "failed lazy revision clone errors" "failed to initialize lazy clone" "$result"
check_match "failed lazy revision clone allows adding, fetching, and removing origin" "0
0
0
0
0" "$result"
result=$("$DB" "$TMPDIR/lazy_failed_rev.db" "SELECT dolt_checkout('fetched'); SELECT count(*) FROM base_t;")
check "fetch after failed lazy revision clone synced chunks locally" "0
2" "$result"

printf 'not a valid doltlite db' > "$TMPDIR/lazy_corrupt_remote.db"
result=$("$DB" "$TMPDIR/lazy_failed_corrupt.db" <<ENDSQL 2>&1
SELECT dolt_clone('--lazy','$R/lazy_corrupt_remote.db');
SELECT dolt_remote('add','origin','$R/lazy_revision_origin.db');
SELECT dolt_fetch('origin');
SELECT dolt_checkout('-b','fetched','origin/main');
SELECT dolt_remote('remove','origin');
SELECT count(*) FROM dolt_remotes;
ENDSQL
)
check_match "failed lazy clone on corrupt remote errors" "clone failed" "$result"
check_match "failed lazy clone on corrupt remote allows adding, fetching, and removing origin" "0
0
0
0
0" "$result"
result=$("$DB" "$TMPDIR/lazy_failed_corrupt.db" "SELECT dolt_checkout('fetched'); SELECT count(*) FROM base_t;")
check "fetch after failed lazy clone on corrupt remote synced chunks locally" "0
2" "$result"

lazy_parity_sql="
SELECT count(*) || '|' || sum(id) || '|' || sum(length(payload)) FROM lazy_rows;
SELECT count(*) || '|' || max(message='lazy update') FROM dolt_log;
SELECT rows_added || '|' || rows_deleted || '|' || rows_modified || '|' || old_row_count || '|' || new_row_count FROM dolt_diff_stat('HEAD~1','HEAD','lazy_rows');
SELECT count(*) || '|' || sum(id) FROM dolt_at_lazy_rows('HEAD~1');
SELECT group_concat(id || ':' || v, ',') FROM (SELECT id, v FROM lazy_rows WHERE id IN (1,400,801) ORDER BY id);
"
lazy_expected=$("$DB" "$TMPDIR/lazy_origin.db" "$lazy_parity_sql")
lazy_origin_size=$(file_size "$TMPDIR/lazy_origin.db")

result=$("$DB" "$TMPDIR/lazy_bad_option.db" "SELECT dolt_clone('--unknown','$R/lazy_origin.db');" 2>&1)
check_match "lazy clone rejects unknown option" "unknown option" "$result"

result=$("$DB" "$TMPDIR/lazy_extra_arg.db" "SELECT dolt_clone('--lazy','$R/lazy_origin.db','extra');" 2>&1)
check_match "lazy clone rejects an extra URL" "too many arguments" "$result"

lazy_bootstrap_uri="file:$TMPDIR/lazy_bootstrap.db?lazy_origin=1"
result=$("$DB" "$lazy_bootstrap_uri" \
  "SELECT dolt_clone('--lazy','$R/lazy_origin.db'); SELECT count(*) || '|' || sum(id) FROM lazy_rows;")
check "lazy URI bootstraps and queries in the clone connection" "0
801|321201" "$result"

lazy_clone_uri="file:$TMPDIR/lazy_clone.db?lazy_origin=1"
result=$("$DB" "$lazy_clone_uri" "SELECT dolt_clone('--lazy','$R/lazy_origin.db');")
check "lazy clone succeeds" "0" "$result"

lazy_size_before=$(file_size "$TMPDIR/lazy_clone.db")
if [ "$lazy_size_before" -lt "$lazy_origin_size" ] &&
   [ $((lazy_size_before * 4)) -lt "$lazy_origin_size" ]; then
  lazy_refs_sized=1
else
  lazy_refs_sized=0
fi
check "lazy clone is refs-sized before use" "1" "$lazy_refs_sized"

"$DB" "file:$TMPDIR/lazy_keep_origin.db?lazy_origin=1" "SELECT dolt_clone('--lazy','$R/lazy_origin.db'); SELECT count(*) FROM sqlite_master;" >/dev/null
result=$("$DB" "$TMPDIR/lazy_keep_origin.db" "SELECT dolt_remote('remove','origin');" 2>&1)
check_match "plain connection cannot remove a lazy clone's origin" "still reads missing chunks" "$result"
result=$("$DB" "file:$TMPDIR/lazy_keep_origin.db?lazy_origin=1" "SELECT name FROM dolt_remotes; SELECT count(*) FROM lazy_rows;" 2>&1)
check "lazy clone still reads after a refused origin removal" "origin
801" "$result"
"$DB" "$TMPDIR/full_drop_origin.db" "SELECT dolt_clone('$R/lazy_origin.db');" >/dev/null
result=$("$DB" "$TMPDIR/full_drop_origin.db" "SELECT dolt_remote('remove','origin'); SELECT count(*) FROM dolt_remotes; SELECT count(*) FROM lazy_rows;" 2>&1)
check "a complete clone can remove origin" "0
0
801" "$result"

lazy_write_uri="file:$TMPDIR/lazy_write.db?lazy_origin=1"
"$DB" "$lazy_write_uri" \
  "SELECT dolt_clone('--lazy','$R/lazy_origin.db');" > /dev/null
result=$("$DB" "$lazy_write_uri" \
  "INSERT INTO lazy_cold VALUES(102,zeroblob(4096)); SELECT count(*) || '|' || max(id) FROM lazy_cold;" 2>&1)
check "first write to an uncached lazy table succeeds" "101|102" "$result"

"$DB" "$TMPDIR/lazy_merge_origin.db" <<'ENDSQL' > /dev/null
CREATE TABLE merge_rows(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO merge_rows VALUES(1,'base');
SELECT dolt_commit('-Am','base');
.quit
ENDSQL
lazy_merge_uri="file:$TMPDIR/lazy_merge.db?lazy_origin=1"
"$DB" "$lazy_merge_uri" \
  "SELECT dolt_clone('--lazy','$R/lazy_merge_origin.db');" > /dev/null
"$DB" "$lazy_merge_uri" \
  "SELECT count(*) FROM merge_rows; INSERT INTO merge_rows VALUES(3,'local'); SELECT dolt_commit('-am','local');" > /dev/null
"$DB" "$TMPDIR/lazy_merge_origin.db" \
  "INSERT INTO merge_rows VALUES(2,'origin'); SELECT dolt_commit('-am','origin');" > /dev/null
"$DB" "$lazy_merge_uri" "SELECT dolt_fetch('origin');" > /dev/null
result=$("$DB" "$lazy_merge_uri" \
  "SELECT dolt_merge('origin/main');" 2>&1)
lazy_merge_rc=$?
check "merge faults in uncached lazy table data" "0" "$lazy_merge_rc"
result=$("$DB" "$lazy_merge_uri" \
  "SELECT group_concat(id, ',') FROM (SELECT id FROM merge_rows ORDER BY id);" 2>&1)
check "lazy merge keeps both branches' rows" "1,2,3" "$result"

lazy_gc_uri="file:$TMPDIR/lazy_gc.db?lazy_origin=1"
"$DB" "$lazy_gc_uri" \
  "SELECT dolt_clone('--lazy','$R/lazy_origin.db');" > /dev/null
result=$("$DB" "$lazy_gc_uri" "SELECT dolt_gc();" 2>&1)
lazy_gc_rc=$?
if [ "$lazy_gc_rc" -eq 0 ]; then
  lazy_gc_status=0
else
  lazy_gc_status="$lazy_gc_rc: $result"
fi
check "gc faults in uncached lazy chunks" "0" "$lazy_gc_status"
result=$("$DB" "$lazy_gc_uri" \
  "SELECT count(*) || '|' || sum(id) FROM lazy_rows;" 2>&1)
check "lazy data remains intact after gc" "801|321201" "$result"

lazy_actual=$("$DB" "$lazy_clone_uri" "$lazy_parity_sql")
check "lazy clone matches rows, log, diff stat, historical rows, and full scan" "$lazy_expected" "$lazy_actual"
lazy_expected=$("$DB" "$TMPDIR/lazy_origin.db" "SELECT group_concat('remotes/origin/' || name, ',') FROM (SELECT name FROM dolt_branches ORDER BY name);")
lazy_actual=$("$DB" "$lazy_clone_uri" "SELECT group_concat(name, ',') FROM (SELECT name FROM dolt_remote_branches ORDER BY name);")
check "lazy clone tracks every origin branch" "$lazy_expected" "$lazy_actual"

lazy_size_after_rows=$(file_size "$TMPDIR/lazy_clone.db")
if [ "$lazy_size_after_rows" -gt "$lazy_size_before" ]; then
  lazy_rows_grew=1
else
  lazy_rows_grew=0
fi
check "lazy clone grows when rows are read" "1" "$lazy_rows_grew"

lazy_cold_expected=$("$DB" "$TMPDIR/lazy_origin.db" \
  "SELECT count(*) || '|' || sum(id) || '|' || sum(length(payload)) FROM lazy_cold;")
lazy_cold_actual=$("$DB" "$lazy_clone_uri" \
  "SELECT count(*) || '|' || sum(id) || '|' || sum(length(payload)) FROM lazy_cold;")
check "fresh-process reopen faults in an unread table" "$lazy_cold_expected" "$lazy_cold_actual"

lazy_size_after_reopen=$(file_size "$TMPDIR/lazy_clone.db")
if [ "$lazy_size_after_reopen" -gt "$lazy_size_after_rows" ]; then
  lazy_reopen_grew=1
else
  lazy_reopen_grew=0
fi
check "reopened lazy clone persists newly fetched chunks" "1" "$lazy_reopen_grew"

"$DB" "$TMPDIR/lazy_origin.db" <<'ENDSQL' > /dev/null
INSERT INTO lazy_rows VALUES(802,'after-fetch',randomblob(1048576));
SELECT dolt_commit('-am','lazy refresh');
.quit
ENDSQL
lazy_origin_head=$("$DB" "$TMPDIR/lazy_origin.db" "SELECT hash FROM dolt_branches WHERE name='main';")
lazy_size_before_fetch=$(file_size "$TMPDIR/lazy_clone.db")
result=$("$DB" "$lazy_clone_uri" "SELECT dolt_fetch('origin');")
check "fetch on a lazy clone succeeds" "0" "$result"
lazy_size_after_fetch=$(file_size "$TMPDIR/lazy_clone.db")
lazy_tracking_head=$("$DB" "$lazy_clone_uri" \
  "SELECT hash FROM dolt_remote_branches WHERE name='remotes/origin/main';")
check "lazy fetch advances the origin tracking ref" "$lazy_origin_head" "$lazy_tracking_head"

lazy_fetch_growth=$((lazy_size_after_fetch - lazy_size_before_fetch))
if [ "$lazy_fetch_growth" -ge 0 ] && [ "$lazy_fetch_growth" -lt 262144 ]; then
  lazy_fetch_refs_only=1
else
  lazy_fetch_refs_only=0
fi
check "lazy fetch installs refs without bulk chunk transfer" "1" "$lazy_fetch_refs_only"

result=$("$DB" "$lazy_clone_uri" \
  "SELECT length(payload) FROM dolt_at_lazy_rows('remotes/origin/main') WHERE id=802;")
check "new remote data faults in after fetch" "1048576" "$result"
lazy_size_after_refresh_read=$(file_size "$TMPDIR/lazy_clone.db")
if [ "$lazy_size_after_refresh_read" -gt "$lazy_size_after_fetch" ]; then
  lazy_refresh_grew=1
else
  lazy_refresh_grew=0
fi
check "reading newly fetched history grows the lazy store" "1" "$lazy_refresh_grew"

"$DB" "$TMPDIR/lazy_origin.db" <<'ENDSQL' > /dev/null
INSERT INTO lazy_rows VALUES(803,'cached-offline',randomblob(524288));
INSERT INTO lazy_cold VALUES(101,randomblob(1048576));
SELECT dolt_commit('-am','lazy offline');
.quit
ENDSQL
"$DB" "$lazy_clone_uri" "SELECT dolt_fetch('origin');" > /dev/null
result=$("$DB" "$lazy_clone_uri" \
  "SELECT length(payload) FROM dolt_at_lazy_rows('remotes/origin/main') WHERE id=803;")
check "selected remote data is cached before going offline" "524288" "$result"

mv "$TMPDIR/lazy_origin.db" "$TMPDIR/lazy_origin.offline.db"
result=$("$DB" "$TMPDIR/lazy_clone.db" \
  "SELECT length(payload) FROM dolt_at_lazy_rows('remotes/origin/main') WHERE id=803;")
check "cached lazy data remains readable without the URI parameter" "524288" "$result"

result=$("$DB" "$TMPDIR/lazy_clone.db" \
  "SELECT length(payload) FROM dolt_at_lazy_cold('remotes/origin/main') WHERE id=101;" 2>&1)
check_match "uncached lazy data fails without the URI parameter with its chunk hash" "[0-9a-f]{40}" "$result"
check "uncached no-parameter failure is not reported as corruption" "0" \
  "$(echo "$result" | grep -Eic 'corrupt|malformed|database disk image')"

echo "=== Fast-forward pull persists the branch's staged catalog ==="
FF="$TMPDIR/ffstaged"
mkdir -p "$FF"
"$DB" "$FF/x.db" "CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO kv VALUES(1,'a'); SELECT dolt_commit('-Am','c1'); SELECT dolt_remote('add','origin','file://$FF/remote.db'); SELECT dolt_branch('b'); SELECT dolt_branch('other');" >/dev/null
"$DB" "$FF/x.db/b" "INSERT INTO kv VALUES(2,'b'); SELECT dolt_commit('-Am','b2'); SELECT dolt_push('origin','b');" >/dev/null 2>&1
"$DB" "$FF/x.db/b" "SELECT dolt_reset('--hard','HEAD~1');" >/dev/null
result=$("$DB" "$FF/x.db/b" "SELECT dolt_pull('origin','b');")
check "rewound branch pulls" "0" "$result"
# Another session's checkout loads b's persisted working set.
"$DB" "$FF/x.db/other" "SELECT dolt_checkout('b');" >/dev/null
result=$("$DB" "$FF/x.db/b" "SELECT group_concat(id) FROM dolt_at_kv('STAGED'); SELECT count(*) FROM dolt_status;")
check "pulled branch stays clean after another session checks it out" "1,2
0" "$result"

echo "=== Pull merges the fetched tracking commit, not a same-named local branch ==="
# A local branch named origin/main must not shadow refs/remotes/origin/main.
shadow_pull() {
  local dir="$1" mode="$2"
  mkdir -p "$dir"
  "$DB" "$dir/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$dir/remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL
  "$DB" "$dir/b.db" "SELECT dolt_clone('file://$dir/remote.db');" >/dev/null
  "$DB" "$dir/b.db" <<'ENDSQL' >/dev/null
SELECT dolt_checkout('-b','origin/main');
INSERT INTO t VALUES(99,99);
SELECT dolt_commit('-am','unrelated local work');
SELECT dolt_checkout('main');
.quit
ENDSQL
  if [ "$mode" = "diverge" ]; then
    "$DB" "$dir/b.db" <<'ENDSQL' >/dev/null
INSERT INTO t VALUES(5,5);
SELECT dolt_commit('-am','b5');
.quit
ENDSQL
  fi
  "$DB" "$dir/a.db" <<'ENDSQL' >/dev/null
INSERT INTO t VALUES(2,2);
SELECT dolt_commit('-am','remote change');
SELECT dolt_push('origin','main');
.quit
ENDSQL
}

shadow_pull "$TMPDIR/shadow_merge" diverge
result=$("$DB" "$TMPDIR/shadow_merge/b.db" "SELECT dolt_pull('origin','main');")
check "divergent pull past a local origin/main returns 0" "0" "$result"
result=$("$DB" "$TMPDIR/shadow_merge/b.db" "SELECT id || ',' || v FROM t ORDER BY id;")
check "divergent pull keeps the remote row" "1,1
2,2
5,5" "$result"
url=$("$DB" "$TMPDIR/shadow_merge/b.db" "SELECT url FROM dolt_remotes WHERE name='origin';")
result=$("$DB" "$TMPDIR/shadow_merge/b.db" "SELECT message FROM dolt_log LIMIT 1;")
check "divergent pull message names the remote branch and url" \
  "Merge branch 'main' of $url into main" "$result"
result=$("$DB" "$TMPDIR/shadow_merge/b.db" \
  "SELECT a.parent_index || '|' || l.message
   FROM dolt_commit_ancestors a
   JOIN dolt_log l ON l.commit_hash = a.parent_hash
   WHERE a.commit_hash = (SELECT commit_hash FROM dolt_log LIMIT 1)
   ORDER BY a.parent_index;")
check "divergent pull parents are the local tip and the remote commit" "0|b5
1|remote change" "$result"

shadow_pull "$TMPDIR/shadow_noff" ff
result=$("$DB" "$TMPDIR/shadow_noff/b.db" \
  "SELECT dolt_pull('--no-ff','origin','main');")
check "no-ff pull past a local origin/main returns 0" "0" "$result"
url=$("$DB" "$TMPDIR/shadow_noff/b.db" "SELECT url FROM dolt_remotes WHERE name='origin';")
result=$("$DB" "$TMPDIR/shadow_noff/b.db" "SELECT message FROM dolt_log LIMIT 1;")
check "no-ff pull message names the remote branch and url" \
  "Merge branch 'main' of $url into main" "$result"
result=$("$DB" "$TMPDIR/shadow_noff/b.db" "SELECT id || ',' || v FROM t ORDER BY id;")
check "no-ff pull keeps the remote row" "1,1
2,2" "$result"
result=$("$DB" "$TMPDIR/shadow_noff/b.db" \
  "SELECT a.parent_index || '|' || l.message
   FROM dolt_commit_ancestors a
   JOIN dolt_log l ON l.commit_hash = a.parent_hash
   WHERE a.commit_hash = (SELECT commit_hash FROM dolt_log LIMIT 1)
   ORDER BY a.parent_index;")
check "no-ff pull parents are the old tip and the remote commit" "0|c1
1|remote change" "$result"

shadow_pull "$TMPDIR/shadow_squash" diverge
result=$("$DB" "$TMPDIR/shadow_squash/b.db" \
  "SELECT dolt_pull('--squash','origin','main');")
check "squash pull past a local origin/main returns 0" "0" "$result"
result=$("$DB" "$TMPDIR/shadow_squash/b.db" "SELECT message FROM dolt_log LIMIT 1;")
check "squash pull leaves the local tip in place" "b5" "$result"
result=$("$DB" "$TMPDIR/shadow_squash/b.db" \
  "SELECT table_name || '|' || staged || '|' || status FROM dolt_status;
   SELECT is_merging FROM dolt_merge_status;")
check "squash pull stages the merge without recording merge state" "t|1|modified
0" "$result"
result=$("$DB" "$TMPDIR/shadow_squash/b.db" "SELECT id || ',' || v FROM t ORDER BY id;")
check "squash pull keeps the remote row" "1,1
2,2
5,5" "$result"
"$DB" "$TMPDIR/shadow_squash/b.db" "SELECT dolt_commit('-m','squashed');" >/dev/null
result=$("$DB" "$TMPDIR/shadow_squash/b.db" \
  "SELECT count(*) FROM dolt_log WHERE message='unrelated local work';")
check "squash commit does not record the local branch" "0" "$result"
result=$("$DB" "$TMPDIR/shadow_squash/b.db" \
  "SELECT l.message FROM dolt_commit_ancestors a
   JOIN dolt_log l ON l.commit_hash=a.parent_hash
   WHERE a.commit_hash=dolt_hashof('HEAD');")
check "squash commit has only the old local tip as a parent" "b5" "$result"

echo "=== Checkout a fetched branch whose name contains a slash ==="
SL="$TMPDIR/slashbr"
mkdir -p "$SL"
"$DB" "$SL/a.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('feature/x');
SELECT dolt_checkout('feature/x');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-Am','on feature/x');
SELECT dolt_checkout('main');
SELECT dolt_branch('plain');
SELECT dolt_checkout('plain');
INSERT INTO t VALUES(3);
SELECT dolt_commit('-Am','on plain');
SELECT dolt_checkout('main');
SELECT dolt_remote('add','origin','file://$SL/remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','feature/x');
SELECT dolt_push('origin','plain');
.quit
ENDSQL

result=$("$DB" "$SL/b.db" "SELECT dolt_clone('file://$SL/remote.db');")
check "clone of a slash branch returns 0" "0" "$result"

result=$("$DB" "$SL/b.db" "SELECT dolt_checkout('plain'); SELECT active_branch(); SELECT group_concat(id) FROM t ORDER BY id;")
check "checkout of a fetched branch without a slash" "0
plain
1,3" "$result"

result=$("$DB" "$SL/b.db" "SELECT dolt_checkout('feature/x'); SELECT active_branch(); SELECT group_concat(id) FROM t ORDER BY id;")
check "checkout of a fetched branch whose name contains a slash" "0
feature/x
1,2" "$result"

result=$("$DB" "$SL/b.db" "SELECT group_concat(id) FROM dolt_at_t('feature/x'); SELECT count(*) FROM dolt_branches WHERE name='feature/x';")
check "fetched slash branch stays at its commit" "1,2
1" "$result"

result=$("$DB" "$SL/b.db" "SELECT dolt_checkout('origin/feature/x');" 2>&1)
check_match "checkout of the tracking ref does not create that branch" "detached head" "$result"
result=$("$DB" "$SL/b.db" "SELECT count(*) FROM dolt_branches WHERE name='origin/feature/x'; SELECT count(*) FROM dolt_branches WHERE name='feature/x';")
check "tracking-ref checkout does not create that local branch" "0
1" "$result"

"$DB" "$SL/a.db" <<ENDSQL
SELECT dolt_branch('feature/y');
SELECT dolt_checkout('feature/y');
INSERT INTO t VALUES(4);
SELECT dolt_commit('-Am','on feature/y');
SELECT dolt_checkout('main');
SELECT dolt_push('origin','feature/y');
SELECT dolt_remote('add','backup','file://$SL/backup_y.db');
SELECT dolt_push('backup','feature/y');
.quit
ENDSQL

result=$("$DB" "$SL/amb.db" "SELECT dolt_clone('file://$SL/remote.db');")
check "clone before an ambiguous slash checkout returns 0" "0" "$result"
"$DB" "$SL/amb.db" "SELECT dolt_remote('add','backup','file://$SL/backup_y.db'); SELECT dolt_fetch('backup','feature/y');" >/dev/null
result=$("$DB" "$SL/amb.db" "SELECT name FROM dolt_remote_branches WHERE name LIKE '%feature/y' ORDER BY name;")
check "both remotes track feature/y" "remotes/backup/feature/y
remotes/origin/feature/y" "$result"
result=$("$DB" "$SL/amb.db" "SELECT dolt_checkout('feature/y');" 2>&1)
check_match "two remotes tracking one slash branch stay ambiguous" "no such branch or table: feature/y" "$result"
result=$("$DB" "$SL/amb.db" "SELECT active_branch(); SELECT count(*) FROM dolt_branches WHERE name='feature/y';")
check "ambiguous slash checkout creates no local branch" "main
0" "$result"

"$DB" "$SL/named.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(9);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('origin/main');
SELECT dolt_checkout('origin/main');
INSERT INTO t VALUES(8);
SELECT dolt_commit('-Am','branch named origin/main');
SELECT dolt_checkout('main');
SELECT dolt_remote('add','backup','file://$SL/backup_named.db');
SELECT dolt_push('backup','origin/main');
.quit
ENDSQL
"$DB" "$SL/client.db" <<ENDSQL
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','local');
SELECT dolt_remote('add','backup','file://$SL/backup_named.db');
SELECT dolt_fetch('backup','origin/main');
.quit
ENDSQL
result=$("$DB" "$SL/client.db" "SELECT dolt_checkout('origin/main'); SELECT active_branch(); SELECT group_concat(id) FROM t ORDER BY id;")
check "checkout creates a branch spelled like another remote's ref" "0
origin/main
8,9" "$result"
result=$("$DB" "$SL/client.db" "SELECT dolt_checkout('backup/origin/main');" 2>&1)
check_match "full tracking ref name is not a new local branch" "detached head" "$result"
result=$("$DB" "$SL/client.db" "SELECT group_concat(id) FROM dolt_at_t('origin/main'); SELECT count(*) FROM dolt_branches WHERE name='backup/origin/main';")
check "created branch keeps its commit and the tracking ref stays remote" "8,9
0" "$result"

echo "=== Divergent pull refuses uncommitted changes ==="
DP="$TMPDIR/dirty_pull"
mkdir -p "$DP"
"$DB" "$DP/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
CREATE TABLE u(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$DP/remote.db');
SELECT dolt_push('origin','main');
.quit
ENDSQL
"$DB" "$DP/b.db" "SELECT dolt_clone('file://$DP/remote.db');" >/dev/null
"$DB" "$DP/a.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','a2'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$DP/b.db" "INSERT INTO t VALUES(5); SELECT dolt_commit('-am','b5');" >/dev/null
"$DB" "$DP/b.db" "INSERT INTO u VALUES(9);" >/dev/null
result=$("$DB" "$DP/b.db" "SELECT dolt_pull('origin','main');" 2>&1)
check_match "divergent pull with uncommitted changes is refused" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$DP/b.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM u; SELECT table_name || '|' || status FROM dolt_status;")
check "refused divergent pull keeps the local commit and the dirty row" "b5
9
u|modified" "$result"
result=$("$DB" "$DP/b.db" "SELECT id FROM t ORDER BY id;")
check "refused divergent pull does not take the remote row" "1
5" "$result"
"$DB" "$DP/b.db" "SELECT dolt_commit('-am','keep u');" >/dev/null
result=$("$DB" "$DP/b.db" "SELECT dolt_pull('origin','main'); SELECT message FROM dolt_log LIMIT 1; SELECT id FROM t ORDER BY id; SELECT id FROM u;")
url=$("$DB" "$DP/b.db" "SELECT url FROM dolt_remotes WHERE name='origin';")
check "committing the dirty row lets the divergent pull merge" "0
Merge branch 'main' of $url into main
1
2
5
9" "$result"

"$DB" "$DP/staged.db" "SELECT dolt_clone('file://$DP/remote.db');" >/dev/null
"$DB" "$DP/staged.db" "INSERT INTO t VALUES(4); SELECT dolt_commit('-am','st4'); INSERT INTO u VALUES(3); SELECT dolt_add('-A');" >/dev/null
"$DB" "$DP/a.db" "INSERT INTO t VALUES(10); SELECT dolt_commit('-am','a10'); SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$DP/staged.db" "SELECT dolt_pull('origin','main');" 2>&1)
check_match "divergent pull with staged changes is refused" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$DP/staged.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM u; SELECT staged FROM dolt_status WHERE table_name='u';")
check "refused staged pull keeps the staged row" "st4
3
1" "$result"

"$DB" "$DP/noff.db" "SELECT dolt_clone('file://$DP/remote.db');" >/dev/null
"$DB" "$DP/noff.db" "INSERT INTO t VALUES(6); SELECT dolt_commit('-am','n6'); INSERT INTO u VALUES(8);" >/dev/null
"$DB" "$DP/a.db" "INSERT INTO t VALUES(11); SELECT dolt_commit('-am','a11'); SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$DP/noff.db" "SELECT dolt_pull('--no-ff','origin','main');" 2>&1)
check_match "dirty --no-ff pull is refused" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$DP/noff.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM u;")
check "dirty --no-ff pull leaves the local commit" "n6
8" "$result"

"$DB" "$DP/sq.db" "SELECT dolt_clone('file://$DP/remote.db');" >/dev/null
"$DB" "$DP/sq.db" "INSERT INTO t VALUES(7); SELECT dolt_commit('-am','s7'); INSERT INTO u VALUES(4);" >/dev/null
"$DB" "$DP/a.db" "INSERT INTO t VALUES(12); SELECT dolt_commit('-am','a12'); SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$DP/sq.db" "SELECT dolt_pull('--squash','origin','main');" 2>&1)
check_match "dirty --squash pull is refused" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$DP/sq.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM u;")
check "dirty --squash pull creates no commit" "s7
4" "$result"

echo "=== Multi-ref push continues after non-fast-forward rejections ==="
for push_mode in first last multiple mapped force tag delete; do
  MP="$TMPDIR/multi_push_$push_mode"
  mkdir -p "$MP"
  "$DB" "$MP/a.db" "
    CREATE TABLE t(id INT PRIMARY KEY);
    INSERT INTO t VALUES(1);
    SELECT dolt_commit('-Am','base');
    SELECT dolt_branch('stale');
    SELECT dolt_remote('add','origin','file://$MP/remote.db');
    SELECT dolt_push('origin','main','stale');
  " >/dev/null
  "$DB" "$MP/b.db" "
    SELECT dolt_clone('file://$MP/remote.db');
    INSERT INTO t VALUES(2);
    SELECT dolt_commit('-Am','local');
    SELECT dolt_branch('b2');
    SELECT dolt_branch('b3');
    SELECT dolt_branch('stale');
    SELECT dolt_tag('v1');
  " >/dev/null
  "$DB" "$MP/a.db" "
    INSERT INTO t VALUES(9);
    SELECT dolt_commit('-Am','remote');
    SELECT dolt_push('origin','main','main:stale');
  " >/dev/null
  pushed=b2
  case "$push_mode" in
    first) refs="'main','b2'" ;;
    last) refs="'b2','main'" ;;
    multiple) refs="'main','b2','stale','b3'" ;;
    mapped) refs="'main:main','b2:renamed'"; pushed=renamed ;;
    force) refs="'--force','main','b2'" ;;
    tag) refs="'main','v1','b2'" ;;
    delete) refs="':main','b2'" ;;
  esac
  result=$("$DB" "$MP/b.db" "SELECT dolt_push('origin',$refs);" 2>&1)
  case "$push_mode" in
    force) check "multi-ref force push succeeds" "0" "$result" ;;
    delete) check_match "default branch deletion stops a multi-ref push" "cannot delete the remote default branch" "$result" ;;
    *)
      check_match "$push_mode push reports partial failure" "failed to push some refs to 'file://$MP/remote.db'" "$result"
      check_match "$push_mode push reports the rejected main ref" "rejected: main" "$result"
      ;;
  esac
  if [ "$push_mode" = delete ]; then
    result=$("$DB" "$MP/remote.db" "SELECT count(*) FROM dolt_branches WHERE name='b2';")
    check "a fatal rejection leaves later branches unpushed" "0" "$result"
    continue
  fi
  result=$("$DB" "$MP/remote.db" "SELECT message FROM dolt_log('$pushed') LIMIT 1; SELECT id FROM dolt_at_t('$pushed') ORDER BY id;")
  check "$push_mode push installs the accepted branch and rows durably" "local
1
2" "$result"
  result=$("$DB" "$MP/b.db" "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/$pushed';")
  check "$push_mode push installs the accepted tracking ref durably" "local" "$result"
  if [ "$push_mode" != force ]; then
    result=$("$DB" "$MP/remote.db" "SELECT message FROM dolt_log('main') LIMIT 1; SELECT id FROM t ORDER BY id;")
    check "$push_mode push preserves the rejected remote branch" "remote
1
9" "$result"
    result=$("$DB" "$MP/b.db" "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/main';")
    check "$push_mode push preserves the rejected tracking ref" "base" "$result"
  fi
  if [ "$push_mode" = multiple ]; then
    result=$("$DB" "$MP/b.db" "SELECT dolt_push('origin','main','stale','b2');" 2>&1)
    check_match "multiple push reports every rejected ref" "rejected: main, stale" "$result"
    result=$("$DB" "$MP/remote.db" "SELECT message FROM dolt_log('stale') LIMIT 1; SELECT message FROM dolt_log('b3') LIMIT 1;")
    check "multiple rejections preserve stale and still push the final branch" "remote
local" "$result"
  fi
  if [ "$push_mode" = tag ]; then
    result=$("$DB" "$MP/remote.db" "SELECT tag_name FROM dolt_tags;")
    check "a branch rejection still allows the following tag push" "v1" "$result"
  fi
done

echo "=== Push refspec destination must be a valid branch name ==="
REF="$TMPDIR/refspec"
mkdir -p "$REF"
"$DB" "$REF/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$REF/remote.db');
SELECT dolt_push('origin','main');
ENDSQL

result=$("$DB" "$REF/a.db" "SELECT dolt_branch('a..b');" 2>&1)
check_match "local branch rejects a..b" "invalid branch name" "$result"

result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:a..b');" 2>&1)
check_match "push main:a..b rejects the destination" "invalid branch name" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:HEAD');" 2>&1)
check_match "push main:HEAD rejects the destination" "invalid branch name" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:x y');" 2>&1)
check_match "push main:x y rejects the destination" "invalid branch name" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:x/');" 2>&1)
check_match "push main:x/ rejects the destination" "invalid branch name" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:');" 2>&1)
check_match "push main: rejects an empty destination" "invalid branch name" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:refs/heads/a..b');" 2>&1)
check_match "push strips refs/heads/ before the name check" "invalid branch name" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:refs/tags/x');" 2>&1)
check_match "push main:refs/tags/x is an unsupported mapping" \
  "unsupported mapping: 'main:refs/tags/x'" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','no-such:elsewhere');" 2>&1)
check_match "missing source still reports not found" "branch or tag not found" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','no-such:a..b');" 2>&1)
check_match "invalid destination is reported before a missing source" \
  "invalid branch name" "$result"

result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:-x');")
check "push main:-x returns 0" "0" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:refs/heads/ok');")
check "push main:refs/heads/ok returns 0" "0" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:feature/x');")
check "push main:feature/x returns 0" "0" "$result"
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','main:renamed');")
check "push main:renamed returns 0" "0" "$result"
"$DB" "$REF/a.db" "SELECT dolt_tag('kept','-m','kept');" >/dev/null
result=$("$DB" "$REF/a.db" "SELECT dolt_push('origin','refs/tags/kept');")
check "bare refs/tags argument still pushes a tag" "0" "$result"

result=$("$DB" "$REF/b.db" "SELECT dolt_clone('file://$REF/remote.db');")
check "clone after refspec pushes returns 0" "0" "$result"
result=$("$DB" "$REF/b.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "clone lists only the valid pushed branches" "remotes/origin/-x
remotes/origin/feature/x
remotes/origin/main
remotes/origin/ok
remotes/origin/renamed" "$result"
result=$("$DB" "$REF/b.db" \
  "SELECT count(*) FROM dolt_remote_branches WHERE name IN (
     'remotes/origin/a..b',
     'remotes/origin/HEAD',
     'remotes/origin/x y',
     'remotes/origin/x/',
     'remotes/origin/refs/tags/x',
     'remotes/origin/refs/heads/a..b');")
check "refused destinations were not created" "0" "$result"
result=$("$DB" "$REF/b.db" "SELECT tag_name FROM dolt_tags ORDER BY tag_name;")
check "clone has the pushed tag and not the refused mapping" "kept" "$result"

echo "=== Push HEAD and fetch refspecs ==="
RS="$TMPDIR/refspec_forms"
mkdir -p "$RS"
"$DB" "$RS/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('other');
SELECT dolt_checkout('other');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-am','c2');
SELECT dolt_checkout('main');
SELECT dolt_remote('add','origin','file://$RS/remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','other');
ENDSQL

result=$("$DB" "$RS/a.db" "SELECT dolt_push('origin','HEAD:hh');")
check "push HEAD:hh returns 0" "0" "$result"
result=$("$DB" "$RS/a.db" "SELECT dolt_push('origin','refs/heads/HEAD:href');")
check "push refs/heads/HEAD:href returns 0" "0" "$result"
result=$("$DB" "$RS/a.db" \
  "SELECT dolt_checkout('other'); SELECT dolt_push('origin','HEAD:fromother');")
check "checked-out branch is what HEAD pushes" "0
0" "$result"
result=$("$DB" "$RS/a.db" "SELECT dolt_push('origin','HEAD:HEAD');" 2>&1)
check_match "push HEAD:HEAD still rejects the destination" \
  "invalid branch name" "$result"

result=$("$DB" "$RS/b.db" "SELECT dolt_clone('file://$RS/remote.db');")
check "clone after HEAD pushes returns 0" "0" "$result"
result=$("$DB" "$RS/b.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "HEAD pushes the checked-out commit under the destination name" "remotes/origin/fromother|c2
remotes/origin/hh|c1
remotes/origin/href|c1
remotes/origin/main|c1
remotes/origin/other|c2" "$result"

"$DB" "$RS/f.db" "SELECT dolt_remote('add','origin','file://$RS/remote.db');" >/dev/null
result=$("$DB" "$RS/f.db" \
  "SELECT dolt_fetch('origin','refs/heads/*:refs/remotes/origin/*');")
check "glob fetch returns 0" "0" "$result"
result=$("$DB" "$RS/f.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "glob fetch tracks every remote branch" "remotes/origin/fromother|c2
remotes/origin/hh|c1
remotes/origin/href|c1
remotes/origin/main|c1
remotes/origin/other|c2" "$result"

"$DB" "$RS/g.db" "SELECT dolt_remote('add','origin','file://$RS/remote.db');" >/dev/null
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/main:refs/remotes/origin/mm');")
check "full fetch spec may rename the tracking ref" "0" "$result"
result=$("$DB" "$RS/g.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "renamed fetch spec tracks only the destination" "remotes/origin/mm" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/main:remotes/origin/mm2');")
check "remotes/ prefix is enough on a fetch destination" "0" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/o*:refs/remotes/origin/o*');")
check "a one-star prefix fetches the branches it matches" "0" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/o*r:refs/remotes/backup/x*');")
check "a glob may name a different tracking remote" "0" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "prefix and renamed globs land on the mapped tracking refs" "remotes/backup/xthe|c2
remotes/origin/mm|c1
remotes/origin/mm2|c1
remotes/origin/other|c2" "$result"

result=$("$DB" "$RS/g.db" "SELECT dolt_fetch('origin','main');")
check "a bare branch fetch still returns 0" "0" "$result"
result=$("$DB" "$RS/g.db" "SELECT dolt_fetch('origin','refs/heads/hh');")
check "a refs/heads fetch argument is still that branch" "0" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT count(*) FROM dolt_remote_branches WHERE name IN ('remotes/origin/main','remotes/origin/hh');")
check "bare and refs/heads fetches track the branch itself" "2" "$result"

result=$("$DB" "$RS/g.db" "SELECT dolt_fetch('origin','main:mm');" 2>&1)
check_match "fetch main:mm is not a tracking ref" \
  "invalid fetch spec: 'main:mm'" "$result"
result=$("$DB" "$RS/g.db" "SELECT dolt_fetch('origin','main:');" 2>&1)
check_match "fetch main: is not a tracking ref" \
  "invalid fetch spec: 'main:'" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/*:refs/remotes/origin/main');" 2>&1)
check_match "a star on only the fetch source is refused" \
  "invalid fetch spec: 'refs/heads/\\*:refs/remotes/origin/main'" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/main:refs/remotes/origin/*');" 2>&1)
check_match "a star on only the fetch destination is refused" \
  "invalid fetch spec: 'refs/heads/main:refs/remotes/origin/\\*'" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/zz*:refs/remotes/origin/zz*');" 2>&1)
check_match "a glob that matches nothing is refused" \
  "invalid fetch spec: 'refs/heads/zz\\*:refs/remotes/origin/zz\\*'" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT dolt_fetch('origin','refs/heads/nope:refs/remotes/origin/nope');" 2>&1)
check_match "a missing branch in a full fetch spec is an invalid ref spec" \
  "fetch failed: invalid ref spec: 'nope'" "$result"
result=$("$DB" "$RS/g.db" \
  "SELECT count(*) FROM dolt_remote_branches WHERE name='remotes/origin/mm';")
check "refused fetch specs did not add a tracking ref" "1" "$result"

echo "=== Pull keeps a table matched by dolt_ignore ==="
IG="$TMPDIR/ignore_pull"
mkdir -p "$IG"
"$DB" "$IG/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
INSERT INTO dolt_ignore VALUES('tmp_%',1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$IG/remote.db');
SELECT dolt_push('origin','main');
ENDSQL
"$DB" "$IG/b.db" "SELECT dolt_clone('file://$IG/remote.db');" >/dev/null
"$DB" "$IG/a.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','a2'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$IG/b.db" "CREATE TABLE tmp_x(id INT PRIMARY KEY); INSERT INTO tmp_x VALUES(1);" >/dev/null
result=$("$DB" "$IG/b.db" "SELECT count(*) FROM dolt_status;")
check "ignored table is absent from dolt_status" "0" "$result"
result=$("$DB" "$IG/b.db" "SELECT dolt_pull('origin','main');")
check "fast-forward pull with only an ignored table returns 0" "0" "$result"
result=$("$DB" "$IG/b.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM t ORDER BY id; SELECT id FROM tmp_x; SELECT count(*) FROM dolt_status;")
check "fast-forward pull keeps the ignored table" "a2
1
2
1
0" "$result"

"$DB" "$IG/a.db" "INSERT INTO t VALUES(3); SELECT dolt_commit('-am','a3'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$IG/b.db" "INSERT INTO t VALUES(9); INSERT INTO tmp_x VALUES(2);" >/dev/null
result=$("$DB" "$IG/b.db" "SELECT dolt_pull('origin','main');" 2>&1)
check_match "tracked edit still refuses a pull beside an ignored table" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$IG/b.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM t ORDER BY id; SELECT id FROM tmp_x ORDER BY id;")
check "refused pull keeps the tracked edit and the ignored table" "a2
1
2
9
1
2" "$result"

DV="$TMPDIR/ignore_diverge"
mkdir -p "$DV"
"$DB" "$DV/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
INSERT INTO dolt_ignore VALUES('tmp_%',1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$DV/remote.db');
SELECT dolt_push('origin','main');
ENDSQL
"$DB" "$DV/b.db" "SELECT dolt_clone('file://$DV/remote.db');" >/dev/null
"$DB" "$DV/b.db" "INSERT INTO t VALUES(5); SELECT dolt_commit('-am','b5');" >/dev/null
"$DB" "$DV/b.db" "CREATE TABLE tmp_y(id INT PRIMARY KEY); INSERT INTO tmp_y VALUES(4);" >/dev/null
"$DB" "$DV/a.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','a2'); SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$DV/b.db" "SELECT count(*) FROM dolt_status;")
check "ignored table on a diverged branch is absent from dolt_status" "0" "$result"
result=$("$DB" "$DV/b.db" "SELECT dolt_pull('origin','main'); SELECT message FROM dolt_log LIMIT 1; SELECT id FROM t ORDER BY id; SELECT id FROM tmp_y;")
url=$("$DB" "$DV/b.db" "SELECT url FROM dolt_remotes WHERE name='origin';")
check "divergent pull keeps the ignored table" "0
Merge branch 'main' of $url into main
1
2
5
4" "$result"

TR="$TMPDIR/ignore_tracked"
mkdir -p "$TR"
"$DB" "$TR/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
INSERT INTO dolt_ignore VALUES('tmp_%',1);
CREATE TABLE tmp_t(id INT PRIMARY KEY);
INSERT INTO tmp_t VALUES(1);
SELECT dolt_add('-f','tmp_t');
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$TR/remote.db');
SELECT dolt_push('origin','main');
ENDSQL
"$DB" "$TR/b.db" "SELECT dolt_clone('file://$TR/remote.db');" >/dev/null
"$DB" "$TR/a.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','a2'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$TR/b.db" "INSERT INTO tmp_t VALUES(7);" >/dev/null
result=$("$DB" "$TR/b.db" "SELECT dolt_pull('origin','main');" 2>&1)
check_match "editing a tracked table that matches dolt_ignore still refuses" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$TR/b.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM tmp_t ORDER BY id;")
check "refused pull keeps the edit to the tracked ignored-name table" "c1
1
7" "$result"

"$DB" "$TR/c.db" "SELECT dolt_clone('file://$TR/remote.db');" >/dev/null
"$DB" "$TR/a.db" "INSERT INTO t VALUES(3); SELECT dolt_commit('-am','a3'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$TR/c.db" "INSERT INTO dolt_ignore VALUES('other_%',1);" >/dev/null
result=$("$DB" "$TR/c.db" "SELECT dolt_pull('origin','main');" 2>&1)
check_match "an uncommitted dolt_ignore edit refuses a pull" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$TR/c.db" "SELECT message FROM dolt_log LIMIT 1; SELECT pattern FROM dolt_ignore ORDER BY pattern;")
check "refused pull keeps the dolt_ignore edit" "a2
other_%
tmp_%" "$result"

KP="$TMPDIR/ignore_exception"
mkdir -p "$KP"
"$DB" "$KP/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
INSERT INTO dolt_ignore VALUES('tmp_%',1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$KP/remote.db');
SELECT dolt_push('origin','main');
ENDSQL
"$DB" "$KP/b.db" "SELECT dolt_clone('file://$KP/remote.db');" >/dev/null
"$DB" "$KP/b.db" "INSERT INTO dolt_ignore VALUES('tmp_keep',0); SELECT dolt_commit('-am','keep');" >/dev/null
"$DB" "$KP/a.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','a2'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$KP/b.db" "CREATE TABLE tmp_keep(id INT PRIMARY KEY); INSERT INTO tmp_keep VALUES(1);" >/dev/null
result=$("$DB" "$KP/b.db" "SELECT dolt_pull('origin','main');" 2>&1)
check_match "a table exempted from dolt_ignore refuses a pull" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$KP/b.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM tmp_keep;")
check "refused pull keeps the exempted table" "keep
1" "$result"

CL="$TMPDIR/ignore_collision"
mkdir -p "$CL"
"$DB" "$CL/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
INSERT INTO dolt_ignore VALUES('tmp_%',1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$CL/remote.db');
SELECT dolt_push('origin','main');
ENDSQL
"$DB" "$CL/b.db" "SELECT dolt_clone('file://$CL/remote.db');" >/dev/null
"$DB" "$CL/b.db" "CREATE TABLE tmp_x(id INT PRIMARY KEY); INSERT INTO tmp_x VALUES(1);" >/dev/null
"$DB" "$CL/a.db" "CREATE TABLE tmp_x(id INT PRIMARY KEY); INSERT INTO tmp_x VALUES(8); SELECT dolt_add('-f','tmp_x'); SELECT dolt_commit('-am','a2'); SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$CL/b.db" "SELECT dolt_pull('origin','main');" 2>&1)
check_match "pull refuses when the pulled commit already has the ignored name" \
  "merge would overwrite ignored object: tmp_x" "$result"
result=$("$DB" "$CL/b.db" "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM t ORDER BY id; SELECT id FROM tmp_x ORDER BY id;")
check "refused name collision leaves the branch and the ignored table" "c1
1
1" "$result"

echo "=== Pull with no branch fetches every remote branch and tag ==="
PF="$TMPDIR/pull_all"
mkdir -p "$PF"
"$DB" "$PF/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('f');
SELECT dolt_remote('add','origin','file://$PF/remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','f');
ENDSQL
"$DB" "$PF/b.db" "SELECT dolt_clone('file://$PF/remote.db');" >/dev/null
"$DB" "$PF/c.db" "SELECT dolt_clone('file://$PF/remote.db');" >/dev/null
"$DB" "$PF/d.db" "SELECT dolt_clone('file://$PF/remote.db');" >/dev/null
"$DB" "$PF/e.db" "SELECT dolt_clone('file://$PF/remote.db');" >/dev/null
"$DB" "$PF/a.db" <<ENDSQL >/dev/null
SELECT dolt_checkout('f');
INSERT INTO t VALUES(3);
SELECT dolt_commit('-am','f3');
SELECT dolt_tag('vf');
SELECT dolt_push('origin','f');
SELECT dolt_push('origin','vf');
SELECT dolt_branch('newb');
SELECT dolt_push('origin','newb');
ENDSQL

result=$("$DB" "$PF/b.db" "SELECT dolt_pull();")
check "bare pull returns 0" "0" "$result"
result=$("$DB" "$PF/b.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "bare pull updates every tracking branch" "remotes/origin/f|f3
remotes/origin/main|c1
remotes/origin/newb|f3" "$result"
result=$("$DB" "$PF/b.db" "SELECT tag_name FROM dolt_tags ORDER BY tag_name;")
check "bare pull installs the remote tag" "vf" "$result"
result=$("$DB" "$PF/b.db" \
  "SELECT message FROM dolt_log LIMIT 1; SELECT id FROM t ORDER BY id;")
check "bare pull leaves the current branch when its upstream did not move" "c1
1" "$result"

result=$("$DB" "$PF/c.db" "SELECT dolt_pull('origin');")
check "remote-only pull returns 0" "0" "$result"
result=$("$DB" "$PF/c.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name; SELECT tag_name FROM dolt_tags;")
check "remote-only pull fetches every branch and tag" "remotes/origin/f|f3
remotes/origin/main|c1
remotes/origin/newb|f3
vf" "$result"

result=$("$DB" "$PF/d.db" "SELECT dolt_pull('origin','main');")
check "explicit branch pull returns 0" "0" "$result"
result=$("$DB" "$PF/d.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "explicit branch pull leaves other tracking refs" "remotes/origin/f|c1
remotes/origin/main|c1" "$result"
result=$("$DB" "$PF/d.db" "SELECT count(*) FROM dolt_tags;")
check "explicit branch pull does not install the other tag" "0" "$result"

"$DB" "$PF/a.db" <<ENDSQL >/dev/null
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-am','m2');
SELECT dolt_push('origin','main');
ENDSQL
"$DB" "$PF/e.db" "INSERT INTO t VALUES(9);" >/dev/null
result=$("$DB" "$PF/e.db" "SELECT dolt_pull();" 2>&1)
check_match "dirty bare pull still refuses" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$PF/e.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name; SELECT tag_name FROM dolt_tags; SELECT message FROM dolt_log LIMIT 1; SELECT id FROM t ORDER BY id;")
check "dirty bare pull still fetched the other refs" "remotes/origin/f|f3
remotes/origin/main|m2
remotes/origin/newb|f3
vf
c1
1
9" "$result"
result=$("$DB" "$PF/b.db" \
  "SELECT dolt_pull(); SELECT id FROM t ORDER BY id; SELECT message FROM dolt_log LIMIT 1;")
check "bare pull still fast-forwards the current branch" "0
1
2
m2" "$result"
result=$("$DB" "$PF/b.db" \
  "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/f';")
check "later bare pull keeps the other tracking branch" "f3" "$result"

echo "=== Clone without main or master checks out the first branch by name ==="
CB="$TMPDIR/clone_alpha"
mkdir -p "$CB"
"$DB" "$CB/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('zeta');
SELECT dolt_branch('alpha');
SELECT dolt_remote('add','origin','file://$CB/remote.db');
SELECT dolt_push('origin','zeta');
SELECT dolt_push('origin','alpha');
ENDSQL
"$DB" "$CB/b.db" "SELECT dolt_clone('file://$CB/remote.db');" >/dev/null
result=$("$DB" "$CB/b.db" "SELECT active_branch(); SELECT dolt_default_branch();")
check "clone checks out the branch that sorts first" "alpha
alpha" "$result"
result=$("$DB" "$CB/remote.db" "SELECT active_branch(); SELECT dolt_default_branch();")
check "remote opens on the branch that sorts first" "alpha
alpha" "$result"
result=$("$DB" "$CB/b.db" "SELECT name FROM dolt_branches ORDER BY name;")
check "clone keeps only that branch locally" "alpha" "$result"
result=$("$DB" "$CB/b.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "clone still tracks every pushed branch" "remotes/origin/alpha
remotes/origin/zeta" "$result"

"$DB" "$CB/a.db" <<ENDSQL >/dev/null
SELECT dolt_branch('gamma');
SELECT dolt_push('origin','gamma');
ENDSQL
result=$("$DB" "$CB/remote.db" "SELECT dolt_default_branch();")
check "a later name does not replace the first" "alpha" "$result"

"$DB" "$CB/d.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('zeta');
SELECT dolt_branch('alpha');
SELECT dolt_remote('add','origin','file://$CB/remote2.db');
SELECT dolt_push('origin','zeta');
SELECT dolt_push('origin','alpha');
ENDSQL
"$DB" "$CB/remote2.db" "SELECT dolt_default_branch('zeta');" >/dev/null
"$DB" "$CB/d.db" "SELECT dolt_branch('mmm'); SELECT dolt_push('origin','mmm');" >/dev/null
result=$("$DB" "$CB/e.db" "SELECT dolt_clone('file://$CB/remote2.db'); SELECT active_branch();")
check "an explicit default survives a later push" "0
zeta" "$result"

"$DB" "$CB/f.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('zeta');
SELECT dolt_remote('add','origin','file://$CB/remote3.db');
SELECT dolt_push('origin','zeta');
ENDSQL
"$DB" "$CB/remote3.db" "SELECT dolt_default_branch('zeta');" >/dev/null
"$DB" "$CB/f.db" "SELECT dolt_branch('mmm'); SELECT dolt_push('origin','mmm');" >/dev/null
result=$("$DB" "$CB/g.db" "SELECT dolt_clone('file://$CB/remote3.db'); SELECT active_branch(); SELECT dolt_default_branch();")
check "explicit default on the only branch survives an earlier name" "0
zeta
zeta" "$result"
result=$("$DB" "$CB/remote3.db" "SELECT active_branch(); SELECT dolt_default_branch();")
check "source remote keeps an explicit default" "zeta
zeta" "$result"
"$DB" "$CB/f.db" "SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$CB/remote3.db" "SELECT dolt_default_branch();")
check "creating main still replaces an explicit default" "main" "$result"

echo "=== Fetch prune, checkout ambiguity, push revision ==="
DIV="$TMPDIR/remote_diverge"
mkdir -p "$DIV"
"$DB" "$DIV/src.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$DIV/remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','main:t');
SELECT dolt_push('origin','main:feat');
ENDSQL
"$DB" "$DIV/c.db" "SELECT dolt_clone('file://$DIV/remote.db');" >/dev/null
"$DB" "$DIV/p.db" "SELECT dolt_clone('file://$DIV/remote.db');" >/dev/null

result=$("$DB" "$DIV/c.db" "SELECT dolt_checkout('feat'); SELECT active_branch();")
check "checkout of a tracking branch that is not a table creates it" "0
feat" "$result"
result=$("$DB" "$DIV/c.db" "SELECT dolt_checkout('main'); SELECT dolt_checkout('t');" 2>&1)
check_match "checkout of a table that is also a tracking branch is refused" \
  "could be both a local table and a tracking branch" "$result"
result=$("$DB" "$DIV/c.db" "SELECT active_branch(); SELECT name FROM dolt_branches ORDER BY name;")
check "ambiguous checkout stays on main and creates no local t" "main
feat
main" "$result"
result=$("$DB" "$DIV/c.db" "SELECT dolt_checkout('--','t'); SELECT active_branch(); SELECT id FROM t;")
check "dash-dash before the name checks out the table" "0
main
1" "$result"
result=$("$DB" "$DIV/c.db" "SELECT dolt_checkout('t','--'); SELECT active_branch();")
check "name then dash-dash creates the tracking branch" "0
t" "$result"

"$DB" "$DIV/src.db" "SELECT dolt_push('origin',':feat');" >/dev/null
result=$("$DB" "$DIV/p.db" "SELECT dolt_fetch('--prune','origin','main');" 2>&1)
check_match "fetch --prune with a refspec is refused" \
  "prune option cannot be provided with a ref spec" "$result"
result=$("$DB" "$DIV/p.db" "SELECT dolt_fetch('-p','origin','main');" 2>&1)
check_match "fetch -p with a refspec is refused" \
  "prune option cannot be provided with a ref spec" "$result"
result=$("$DB" "$DIV/p.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "refused prune leaves the deleted remote's tracking ref" "remotes/origin/feat
remotes/origin/main
remotes/origin/t" "$result"
result=$("$DB" "$DIV/p.db" "SELECT dolt_fetch('--prune','origin');")
check "fetch --prune without a refspec returns 0" "0" "$result"
result=$("$DB" "$DIV/p.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "prune without a refspec drops the deleted tracking ref" "remotes/origin/main
remotes/origin/t" "$result"

"$DB" "$DIV/src.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-Am','c2'); SELECT dolt_tag('v1','HEAD~1');" >/dev/null
result=$("$DB" "$DIV/src.db" "SELECT dolt_push('origin','HEAD~1:old');")
check "push of HEAD~1 creates the remote branch" "0" "$result"
result=$("$DB" "$DIV/src.db" "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/old';")
check "HEAD~1 push lands on the parent commit" "c1" "$result"
result=$("$DB" "$DIV/src.db" "SELECT dolt_push('origin','v1:fromtag');")
check "push of a tag revision creates the remote branch" "0" "$result"
result=$("$DB" "$DIV/src.db" "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/fromtag';")
check "tag revision push lands on the tagged commit" "c1" "$result"
HASH=$("$DB" "$DIV/src.db" "SELECT dolt_hashof('HEAD');")
result=$("$DB" "$DIV/src.db" "SELECT dolt_push('origin','${HASH}:byhash');")
check "push of a commit hash creates the remote branch" "0" "$result"
result=$("$DB" "$DIV/src.db" "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/byhash';")
check "hash push lands on that commit" "c2" "$result"
result=$("$DB" "$DIV/src.db" "SELECT dolt_push('origin','HEAD~99:nowhere');" 2>&1)
check_match "a revision that does not resolve is not found" \
  "branch or tag not found" "$result"
result=$("$DB" "$DIV/src.db" "SELECT count(*) FROM dolt_remote_branches WHERE name='remotes/origin/nowhere';")
check "an unresolved push source creates no remote branch" "0" "$result"

echo "=== Clone of a tag-only remote installs nothing ==="
TG="$TMPDIR/tagonly"
mkdir -p "$TG"
"$DB" "$TG/src.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_remote('add','origin','file://$TG/remote.db');
SELECT dolt_tag('v1');
SELECT dolt_push('origin','v1');
ENDSQL
result=$("$DB" "$TG/c.db" "SELECT dolt_clone('file://$TG/remote.db');" 2>&1)
check_match "tag-only clone reports the missing default branch" \
  "default branch missing from cloned refs" "$result"
result=$("$DB" "$TG/c.db" \
  "SELECT count(*) FROM dolt_tags; SELECT count(*) FROM dolt_remotes; SELECT count(*) FROM sqlite_master WHERE name='t';")
check "tag-only clone leaves no tag, remote, or table" "0
0
0" "$result"
"$DB" "$TG/src.db" "SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$TG/c.db" "SELECT dolt_clone('file://$TG/remote.db');")
check "clone succeeds in the database a tag-only clone refused" "0" "$result"
result=$("$DB" "$TG/c.db" "SELECT id FROM t; SELECT count(*) FROM dolt_tags;")
check "retried clone has the row and the tag" "1
1" "$result"

echo "=== Clone refuses a peer that landed while it waited ==="
PR="$TMPDIR/clone_peer"
mkdir -p "$PR"
clone_refs_sql="SELECT dolt_hashof('HEAD'); SELECT name,hash FROM dolt_branches ORDER BY name; SELECT tag_name,tag_hash,message FROM dolt_tags ORDER BY tag_name; SELECT name,url FROM dolt_remotes ORDER BY name;"

clone_during_pause() {
  local name="$1"
  local kind="$2"
  local flags="$3"
  local dir pause out sql i ready cpid hash
  dir="$PR/$name"
  pause="$dir/pause"
  out="$dir/clone.out"
  i=0
  ready=0
  mkdir -p "$dir"
  "$DB" "$dir/r.db" "CREATE TABLE r(x); INSERT INTO r VALUES(1); SELECT dolt_commit('-Am','remote');" >/dev/null
  "$DB" "$dir/t.db" "SELECT 1;" >/dev/null
  printf 'x' > "$pause"
  if [ -n "$flags" ]; then
    sql="PRAGMA busy_timeout=20000; SELECT dolt_clone($flags 'file://$dir/r.db');"
  else
    sql="PRAGMA busy_timeout=20000; SELECT dolt_clone('file://$dir/r.db');"
  fi
  DOLTLITE_PAUSE_BEFORE_CLONE_REFS="$pause" \
    "$DB" "$dir/t.db" "$sql" >"$out" 2>&1 &
  cpid=$!
  while [ "$i" -lt 200 ]; do
    if [ -f "$pause.ready" ]; then ready=1; break; fi
    sleep 0.05
    i=$((i+1))
  done
  check "$name reached the clone window" "1" "$ready"
  if [ "$kind" = "peer" ]; then
    hash=$("$DB" "$dir/t.db" "PRAGMA busy_timeout=5000; CREATE TABLE peer(x); INSERT INTO peer VALUES(42); SELECT dolt_commit('-Am','peer');" | tail -1)
    printf '%s' "$hash" > "$dir/peer.hash"
    "$DB" "$dir/t.db" "PRAGMA busy_timeout=5000; CREATE TABLE peer2(x); INSERT INTO peer2 VALUES(7);" >/dev/null
  elif [ "$kind" = "dirty" ]; then
    "$DB" "$dir/t.db" "PRAGMA busy_timeout=5000; CREATE TABLE peer2(x); INSERT INTO peer2 VALUES(7);" >/dev/null
  elif [ "$kind" = "tag" ] || [ "$kind" = "both" ]; then
    "$DB" "$dir/t.db" "SELECT dolt_tag('keep','main','-m','peer');" >/dev/null
  fi
  if [ "$kind" = "remote" ] || [ "$kind" = "both" ]; then
    "$DB" "$dir/t.db" "SELECT dolt_remote('add','up','file:///keep.db');" >/dev/null
  fi
  if [ "$kind" = "tag" ] || [ "$kind" = "remote" ] || [ "$kind" = "both" ]; then
    "$DB" "$dir/t.db" "$clone_refs_sql" > "$dir/refs.before"
  fi
  rm -f "$pause"
  wait "$cpid" || true
}

clone_during_pause clean clean ""
result=$(tail -1 "$PR/clean/clone.out")
check "clone into an untouched database still returns 0" "0" "$result"
result=$("$DB" "$PR/clean/t.db" "SELECT x FROM r;")
check "untouched clone installs the remote row" "1" "$result"

clone_during_pause plain peer ""
result=$(cat "$PR/plain/clone.out")
check_match "peer commit makes clone report not empty" "database is not empty" "$result"
result=$("$DB" "$PR/plain/t.db" "SELECT commit_hash FROM dolt_log LIMIT 1;")
check "peer commit stays at the tip" "$(cat "$PR/plain/peer.hash")" "$result"
result=$("$DB" "$PR/plain/t.db" "SELECT group_concat(CASE WHEN message LIKE 'Initialize data repository%' THEN 'Initialize data repository' ELSE message END,',') FROM dolt_log;")
check "peer commit keeps both messages" "peer,Initialize data repository" "$result"
result=$("$DB" "$PR/plain/t.db" "SELECT x FROM peer; SELECT x FROM peer2;")
check "peer commit and the later write both remain" "42
7" "$result"
result=$("$DB" "$PR/plain/t.db" "SELECT count(*) FROM sqlite_master WHERE name='r';")
check "refused clone does not install the remote table" "0" "$result"
result=$("$DB" "$PR/plain/t.db" "INSERT INTO peer2 VALUES(8); SELECT count(*) FROM peer2;")
check "a later write still sees the peer row" "2" "$result"

clone_during_pause dirty dirty ""
result=$(cat "$PR/dirty/clone.out")
check_match "a working set alone reports uncommitted changes" "database has uncommitted changes" "$result"
result=$("$DB" "$PR/dirty/t.db" "SELECT group_concat(CASE WHEN message LIKE 'Initialize data repository%' THEN 'Initialize data repository' ELSE message END,',') FROM dolt_log; SELECT x FROM peer2;")
check "dirty target keeps the root commit and the write" "Initialize data repository
7" "$result"
result=$("$DB" "$PR/dirty/t.db" "SELECT count(*) FROM sqlite_master WHERE name='r';")
check "dirty refusal does not install the remote table" "0" "$result"

clone_during_pause lazy peer "'--lazy',"
result=$(cat "$PR/lazy/clone.out")
check_match "lazy clone reports not empty after a peer commit" "database is not empty" "$result"
result=$("$DB" "$PR/lazy/t.db" "SELECT commit_hash FROM dolt_log LIMIT 1; SELECT x FROM peer; SELECT x FROM peer2;")
check "lazy refusal keeps the peer commit and both rows" "$(cat "$PR/lazy/peer.hash")
42
7" "$result"
result=$("$DB" "$PR/lazy/t.db" "SELECT count(*) FROM sqlite_master WHERE name='r';")
check "lazy refusal does not install the remote table" "0" "$result"

for mode in full lazy; do
  flags=""
  if [ "$mode" = "lazy" ]; then flags="'--lazy',"; fi
  for kind in tag remote both; do
    name="${mode}_peer_${kind}"
    clone_during_pause "$name" "$kind" "$flags"
    result=$(cat "$PR/$name/clone.out")
    check_match "$name clone refuses peer refs" "database is not empty" "$result"
    result=$("$DB" "$PR/$name/t.db" "$clone_refs_sql")
    check "$name clone peer refs survive refusal" "$(cat "$PR/$name/refs.before")" "$result"
    result=$("$DB" "$PR/$name/t.db" "SELECT count(*) FROM sqlite_master WHERE name='r'; SELECT count(*) FROM dolt_status;")
    check "$name refused clone leaves the target empty and clean" "0
0" "$result"
    result=$("$DB" "$PR/$name/t.db" "CREATE TABLE later_write(x); INSERT INTO later_write VALUES(42); SELECT x FROM later_write;")
    check "$name refused clone permits a later write" "42" "$result"
    result=$("$DB" "$PR/$name/t.db" "$clone_refs_sql")
    check "$name later write preserves peer refs" "$(cat "$PR/$name/refs.before")" "$result"
  done
done

echo "=== A fetch checks every refspec before updating tracking refs ==="
FV="$TMPDIR/fetch_validate"
mkdir -p "$FV"
"$DB" "$FV/src.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('feat');
SELECT dolt_remote('add','origin','file://$FV/remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','feat');
ENDSQL
"$DB" "$FV/clone.db" "SELECT dolt_clone('file://$FV/remote.db');" >/dev/null
"$DB" "$FV/src.db" <<ENDSQL >/dev/null
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2);
SELECT dolt_commit('-am','c2');
SELECT dolt_push('origin','feat');
ENDSQL
at_c1="remotes/origin/feat|c1
remotes/origin/main|c1"
result=$("$DB" "$FV/clone.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "clone tracks main and feat at c1" "$at_c1" "$result"

result=$("$DB" "$FV/clone.db" "SELECT dolt_fetch('origin','feat','nope');" 2>&1)
check_match "a later invalid refspec fails the fetch" \
  "fetch failed: invalid ref spec: 'nope'" "$result"
result=$("$DB" "$FV/clone.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "a later invalid refspec leaves feat at c1" "$at_c1" "$result"

result=$("$DB" "$FV/clone.db" "SELECT dolt_fetch('origin','nope','feat');" 2>&1)
check_match "an earlier invalid refspec fails the fetch" \
  "fetch failed: invalid ref spec: 'nope'" "$result"
result=$("$DB" "$FV/clone.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "an earlier invalid refspec installs nothing" "$at_c1" "$result"

result=$("$DB" "$FV/clone.db" \
  "SELECT dolt_fetch('origin','feat','refs/heads/nope:refs/remotes/origin/nope');" 2>&1)
check_match "a missing exact mapping fails with the source branch" \
  "fetch failed: invalid ref spec: 'nope'" "$result"
result=$("$DB" "$FV/clone.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "a missing exact mapping installs nothing" "$at_c1" "$result"

result=$("$DB" "$FV/clone.db" "SELECT dolt_fetch('origin','refs/heads/nope');" 2>&1)
check_match "a missing refs/heads branch is an invalid ref spec" \
  "fetch failed: invalid ref spec: 'nope'" "$result"
result=$("$DB" "$FV/clone.db" "SELECT dolt_fetch('origin','nope');" 2>&1)
check_match "a missing branch alone is an invalid ref spec" \
  "fetch failed: invalid ref spec: 'nope'" "$result"

result=$("$DB" "$FV/clone.db" "SELECT dolt_fetch('origin','main','feat');")
check "fetch of two branches that exist returns 0" "0" "$result"
result=$("$DB" "$FV/clone.db" \
  "SELECT name || '|' || latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "the valid fetch advances only feat" "remotes/origin/feat|c2
remotes/origin/main|c1" "$result"

echo "=== Pull merge message, prune, clone flags, and push --all ==="
PP="$TMPDIR/pull_flags"
mkdir -p "$PP"
"$DB" "$PP/src.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('other');
SELECT dolt_remote('add','origin','file://$PP/remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','other');
ENDSQL
"$DB" "$PP/b.db" "SELECT dolt_clone('file://$PP/remote.db');" >/dev/null
"$DB" "$PP/src.db" "SELECT dolt_push('origin',':other');" >/dev/null
result=$("$DB" "$PP/b.db" "SELECT dolt_fetch('--prune','origin','main');" 2>&1)
check_match "fetch --prune with a branch is still refused" \
  "prune option cannot be provided with a ref spec" "$result"
result=$("$DB" "$PP/b.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "refused fetch prune leaves the deleted tracking ref" "remotes/origin/main
remotes/origin/other" "$result"
result=$("$DB" "$PP/b.db" "SELECT dolt_pull('--prune','origin','main');")
check "pull --prune with a branch returns 0" "0" "$result"
result=$("$DB" "$PP/b.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "pull --prune with a branch drops the deleted tracking ref" "remotes/origin/main" "$result"

"$DB" "$PP/src.db" "SELECT dolt_push('origin','other');" >/dev/null
result=$("$DB" "$PP/b.db" "SELECT dolt_fetch('origin','other');")
check "fetch restores a re-pushed branch" "0" "$result"
result=$("$DB" "$PP/b.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "fetch puts the re-pushed branch back" "remotes/origin/main
remotes/origin/other" "$result"
"$DB" "$PP/src.db" "SELECT dolt_push('origin',':other');" >/dev/null
result=$("$DB" "$PP/b.db" "SELECT dolt_pull('-p');")
check "pull -p returns 0" "0" "$result"
result=$("$DB" "$PP/b.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "pull -p drops the deleted tracking ref again" "remotes/origin/main" "$result"

"$DB" "$PP/src.db" "SELECT dolt_push('origin','other');" >/dev/null
"$DB" "$PP/b.db" "SELECT dolt_fetch('origin','other');" >/dev/null
"$DB" "$PP/src.db" "SELECT dolt_push('origin',':other');" >/dev/null
"$DB" "$PP/b.db" "INSERT INTO t VALUES(4); SELECT dolt_commit('-am','ahead');" >/dev/null
result=$("$DB" "$PP/b.db" "SELECT dolt_pull('--prune','origin','main'); SELECT message FROM dolt_log LIMIT 1;")
check "an ahead pull --prune returns 0 and keeps the local commit" "0
ahead" "$result"
result=$("$DB" "$PP/b.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "an ahead pull --prune still drops the deleted tracking ref" "remotes/origin/main" "$result"

"$DB" "$PP/src.db" "SELECT dolt_push('origin','other');" >/dev/null
"$DB" "$PP/d.db" "SELECT dolt_clone('file://$PP/remote.db');" >/dev/null
"$DB" "$PP/src.db" "SELECT dolt_push('origin',':other');" >/dev/null
"$DB" "$PP/d.db" "INSERT INTO t VALUES(8);" >/dev/null
result=$("$DB" "$PP/d.db" "SELECT dolt_pull('--prune');" 2>&1)
check_match "a dirty up-to-date pull --prune is refused" \
  "cannot merge with uncommitted changes" "$result"
result=$("$DB" "$PP/d.db" "SELECT name FROM dolt_remote_branches ORDER BY name; SELECT id FROM t WHERE id=8;")
check "a refused pull --prune still drops the deleted tracking ref" "remotes/origin/main
8" "$result"

"$DB" "$PP/src.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','remote2'); SELECT dolt_push('origin','main');" >/dev/null
result=$("$DB" "$PP/b.db" "SELECT dolt_pull('--no-ff','origin','main'); SELECT message FROM dolt_log LIMIT 1;")
url=$("$DB" "$PP/b.db" "SELECT url FROM dolt_remotes WHERE name='origin';")
check "no-ff pull message uses the stored remote url" "0
Merge branch 'main' of $url into main" "$result"

echo "=== Clone --remote and --single-branch ==="
CF="$TMPDIR/clone_flags"
mkdir -p "$CF"
"$DB" "$CF/src.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('feat');
SELECT dolt_remote('add','origin','file://$CF/remote.db');
SELECT dolt_push('origin','main');
SELECT dolt_push('origin','feat');
ENDSQL
"$DB" "$CF/all.db" "SELECT dolt_clone('file://$CF/remote.db');" >/dev/null
result=$("$DB" "$CF/all.db" "SELECT name FROM dolt_remotes; SELECT name FROM dolt_branches ORDER BY name; SELECT name FROM dolt_remote_branches ORDER BY name; SELECT active_branch();")
check "clone tracks every branch and checks out the default" "origin
main
remotes/origin/feat
remotes/origin/main
main" "$result"
"$DB" "$CF/one.db" "SELECT dolt_clone('--single-branch','file://$CF/remote.db');" >/dev/null
result=$("$DB" "$CF/one.db" "SELECT name FROM dolt_remotes; SELECT name FROM dolt_branches ORDER BY name; SELECT name FROM dolt_remote_branches ORDER BY name; SELECT active_branch();")
check "single-branch clone keeps only the default branch" "origin
main
remotes/origin/main
main" "$result"
"$DB" "$CF/br.db" "SELECT dolt_clone('--branch','feat','file://$CF/remote.db');" >/dev/null
result=$("$DB" "$CF/br.db" "SELECT name FROM dolt_remotes; SELECT name FROM dolt_branches ORDER BY name; SELECT name FROM dolt_remote_branches ORDER BY name; SELECT active_branch();")
check "branch clone tracks every remote branch and checks out feat" "origin
feat
remotes/origin/feat
remotes/origin/main
feat" "$result"
"$DB" "$CF/named.db" "SELECT dolt_clone('--remote','up','--single-branch','--branch','feat','file://$CF/remote.db');" >/dev/null
result=$("$DB" "$CF/named.db" "SELECT name FROM dolt_remotes; SELECT name FROM dolt_branches ORDER BY name; SELECT name FROM dolt_remote_branches ORDER BY name; SELECT active_branch();")
check "named single-branch clone checks out that branch" "up
feat
remotes/up/feat
feat" "$result"
"$DB" "$CF/trim.db" "SELECT dolt_clone('--remote',' up ','file://$CF/remote.db');" >/dev/null
result=$("$DB" "$CF/trim.db" "SELECT name FROM dolt_remotes;")
check "clone trims the remote name" "up" "$result"
result=$("$DB" "$CF/bad.db" "SELECT dolt_clone('--remote','bad/name','file://$CF/remote.db');" 2>&1)
check_match "clone rejects an invalid remote name" "remote name invalid" "$result"
result=$("$DB" "$CF/bad.db" "SELECT count(*) FROM dolt_remotes; SELECT count(*) FROM sqlite_master WHERE name='t';")
check "invalid remote name installs nothing" "0
0" "$result"
result=$("$DB" "$CF/lazyup.db" "SELECT dolt_clone('--lazy','--remote','up','file://$CF/remote.db');" 2>&1)
check_match "lazy clone rejects a remote not named origin" "lazy requires the remote to be named origin" "$result"
result=$("$DB" "$CF/lazyup.db" "SELECT count(*) FROM dolt_remotes; SELECT count(*) FROM sqlite_master WHERE name='t';")
check "rejected lazy named clone installs nothing" "0
0" "$result"
"$DB" "$CF/lazyorigin.db" "SELECT dolt_clone('--lazy','--remote','origin','file://$CF/remote.db');" >/dev/null
result=$("$DB" "file:$CF/lazyorigin.db?lazy_origin=1" "SELECT name FROM dolt_remotes; SELECT count(*) FROM t;")
check "lazy clone accepts --remote origin" "origin
1" "$result"

echo "=== Push --all ==="
PA="$TMPDIR/push_all"
mkdir -p "$PA"
"$DB" "$PA/src.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('b2');
SELECT dolt_branch('other');
SELECT dolt_tag('v9');
SELECT dolt_remote('add','origin','file://$PA/remote.db');
ENDSQL
result=$("$DB" "$PA/src.db" "SELECT dolt_push('--all');" 2>&1)
check_match "push --all without a remote is refused" "remote required" "$result"
result=$("$DB" "$PA/src.db" "SELECT dolt_push('--all','origin','main');" 2>&1)
check_match "push --all with a refspec is refused" \
  "fatal: --all can't be combined with refspecs" "$result"
result=$("$DB" "$PA/src.db" "SELECT dolt_push('--all','--tags','origin');" 2>&1)
check_match "push --all with --tags is refused" \
  "all cannot be combined with --tags" "$result"
result=$("$DB" "$PA/src.db" "SELECT count(*) FROM dolt_remote_branches;")
check "refused push --all publishes nothing" "0" "$result"
result=$("$DB" "$PA/src.db" "SELECT dolt_push('--all','origin');")
check "push --all returns 0" "0" "$result"
result=$("$DB" "$PA/src.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "push --all publishes every local branch" "remotes/origin/b2
remotes/origin/main
remotes/origin/other" "$result"
result=$("$DB" "$PA/remote.db" "SELECT count(*) FROM dolt_tags WHERE tag_name='v9';")
check "push --all does not publish tags" "0" "$result"
"$DB" "$PA/src.db" "SELECT dolt_push('origin',':other');" >/dev/null
result=$("$DB" "$PA/src.db" "SELECT dolt_push('--all','origin');")
check "push --all after a remote delete returns 0" "0" "$result"
result=$("$DB" "$PA/src.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "push --all recreates the deleted remote branch" "remotes/origin/b2
remotes/origin/main
remotes/origin/other" "$result"

"$DB" "$PA/c.db" "SELECT dolt_clone('file://$PA/remote.db');" >/dev/null
"$DB" "$PA/c.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','c-main'); SELECT dolt_push('origin','main');" >/dev/null
"$DB" "$PA/src.db" "INSERT INTO t VALUES(3); SELECT dolt_commit('-am','src-main'); SELECT dolt_branch('extra');" >/dev/null
result=$("$DB" "$PA/src.db" "SELECT dolt_push('--all','origin');" 2>&1)
check_match "push --all reports the rejected branch" "rejected: main" "$result"
result=$("$DB" "$PA/src.db" "SELECT name FROM dolt_remote_branches ORDER BY name;")
check "push --all still publishes the other branches" "remotes/origin/b2
remotes/origin/extra
remotes/origin/main
remotes/origin/other" "$result"
result=$("$DB" "$PA/remote.db" "SELECT message FROM dolt_log LIMIT 1;")
check "the rejected branch stays at the remote tip" "c-main" "$result"
result=$("$DB" "$PA/src.db" "SELECT dolt_push('--force','--all','origin');")
check "push --force --all returns 0" "0" "$result"
result=$("$DB" "$PA/remote.db" "SELECT message FROM dolt_log LIMIT 1;")
check "push --force --all updates the rejected branch" "src-main" "$result"

echo "=== Push --force-with-lease ==="
LEASE="$TMPDIR/lease"
mkdir -p "$LEASE"
"$DB" "$LEASE/a.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','base');
SELECT dolt_remote('add','origin','file://$LEASE/remote.db');
ENDSQL
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin','main','--force-with-lease');" 2>&1)
check "lease allows creating a branch without a tracking ref" "0" "$result"
"$DB" "$LEASE/b.db" "SELECT dolt_clone('file://$LEASE/remote.db'); INSERT INTO t VALUES(2); SELECT dolt_commit('-am','peer'); SELECT dolt_branch('unknown'); SELECT dolt_tag('release'); SELECT dolt_push('origin','main','unknown','release');" >/dev/null
"$DB" "$LEASE/a.db" "INSERT INTO t VALUES(3); SELECT dolt_commit('-am','local'); SELECT dolt_branch('new-branch'); SELECT dolt_tag('release'); SELECT dolt_tag('new-tag');" >/dev/null

result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin','main','--all','--force-with-lease');" 2>&1)
check_match "leased push --all still rejects explicit refspecs" "can't be combined with refspecs" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('--all','origin','--force-with-lease');" 2>&1)
check_match "leased push --all reports the stale branch" "rejected: main.*stale info" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT name, latest_commit_message FROM dolt_remote_branches ORDER BY name;")
check "leased push --all publishes the new branch and preserves the stale lease" "remotes/origin/main|base
remotes/origin/new-branch|local" "$result"
result=$("$DB" "$LEASE/remote.db" "SELECT message FROM dolt_log LIMIT 1;")
check "file remote main stays at the peer tip" "peer" "$result"

result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin','--tags','--force-with-lease');" 2>&1)
check_match "leased tags push rejects replacement of a remote tag" "stale info" "$result"
result=$("$DB" "$LEASE/remote.db" "SELECT tag_name FROM dolt_tags ORDER BY tag_name; SELECT dolt_hashof('release')=dolt_hashof('main');")
check "leased tags push publishes its new tag and preserves the peer tag" "new-tag
release
1" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin','new-tag','--force-with-lease');")
check "a leased tag already up to date succeeds" "0" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin',':refs/tags/release','--force-with-lease');" 2>&1)
check_match "lease protects an existing remote tag from deletion" "stale info" "$result"

result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin','HEAD:refs/heads/unknown','--force-with-lease');" 2>&1)
check_match "a refspec with no lease cannot overwrite an existing destination" "stale info" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin',':unknown','--force-with-lease');" 2>&1)
check_match "an existing branch cannot be deleted without its lease" "stale info" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT dolt_fetch('origin','unknown'); SELECT dolt_push('origin',':unknown','--force-with-lease');" 2>&1)
check "lease allows deleting a tracked branch" "0
0" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin',':refs/heads/unknown','--force-with-lease');" 2>&1)
check "lease accepts a qualified deletion when the ref is already absent" "0" "$result"
"$DB" "$LEASE/b.db" "SELECT dolt_push('origin',':new-branch');" >/dev/null
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin','new-branch','--force-with-lease');" 2>&1)
check_match "a stale lease refuses to recreate a branch deleted by a peer" "stale info" "$result"
result=$("$DB" "$LEASE/a.db" "SELECT dolt_fetch('origin','main'); SELECT dolt_push('origin','HEAD:refs/heads/main','--force-with-lease');" 2>&1)
check "matching destination lease allows a divergent refspec" "0
0" "$result"
result=$("$DB" "$LEASE/remote.db" "SELECT message FROM dolt_log LIMIT 1;")
check "matching file lease publishes the local tip" "local" "$result"

result=$("$DB" "$LEASE/b.db" "SELECT dolt_push('origin','main','--force-with-lease','--force');" 2>&1)
check "explicit force overrides a stale lease" "0" "$result"
peer_tip=$("$DB" "$LEASE/b.db" "SELECT dolt_hashof('main');")
result=$("$DB" "$LEASE/a.db" "SELECT dolt_push('origin','$peer_tip:main','--force-with-lease'); SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/main';" 2>&1)
check "a leased push already up to date refreshes tracking" "0
peer" "$result"

echo "=== Bare pull and fetch use the sole non-origin remote ==="
SR="$TMPDIR/sole_remote"
mkdir -p "$SR"
"$DB" "$SR/o.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INT PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am','c1');
ENDSQL
"$DB" "$SR/c.db" "SELECT dolt_clone('--remote','upstream','file://$SR/o.db');" >/dev/null
"$DB" "$SR/f.db" "SELECT dolt_clone('--remote','upstream','file://$SR/o.db');" >/dev/null
"$DB" "$SR/o.db" "INSERT INTO t VALUES(2); SELECT dolt_commit('-am','c2');" >/dev/null
result=$("$DB" "$SR/c.db" "SELECT dolt_pull();")
check "bare pull after clone --remote returns 0" "0" "$result"
result=$("$DB" "$SR/c.db" "SELECT id FROM t ORDER BY id; SELECT name FROM dolt_remotes;")
check "bare pull fast-forwards the named clone remote" "1
2
upstream" "$result"
result=$("$DB" "$SR/f.db" "SELECT dolt_fetch(); SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/upstream/main'; SELECT message FROM dolt_log LIMIT 1;")
check "bare fetch uses the sole non-origin remote" "0
c2
c1" "$result"
"$DB" "$SR/c.db" "SELECT dolt_remote('add','backup','file://$SR/o.db');" >/dev/null
result=$("$DB" "$SR/c.db" "SELECT dolt_pull();" 2>&1)
check "bare pull with two non-origin remotes follows the clone's upstream" "0" "$result"
"$DB" "$SR/c.db" "SELECT dolt_branch('--unset-upstream');" >/dev/null
result=$("$DB" "$SR/c.db" "SELECT dolt_pull();" 2>&1)
check_match "bare pull with two non-origin remotes and no upstream needs a name" \
  "remote not found" "$result"
"$DB" "$SR/both.db" "SELECT dolt_clone('file://$SR/o.db'); SELECT dolt_remote('add','backup','file://$SR/missing.db');" >/dev/null
"$DB" "$SR/o.db" "INSERT INTO t VALUES(3); SELECT dolt_commit('-am','c3');" >/dev/null
result=$("$DB" "$SR/both.db" "SELECT dolt_pull(); SELECT id FROM t ORDER BY id;")
check "bare pull still prefers origin when another remote exists" "0
1
2
3" "$result"

echo "=== dolt_remotes cursor snapshot during mid-scan mutation ==="
MS="$TMPDIR/midscan_remotes"
mkdir -p "$MS"
"$DB" "$MS/one.db" "SELECT dolt_remote('add','r1','file://$MS/r1');" >/dev/null
result=$("$DB" "$MS/one.db" "SELECT dolt_remote('rm', name), url FROM dolt_remotes;")
check "mid-scan rm of sole remote returns snapshotted url" "0|file://$MS/r1" "$result"
result=$("$DB" "$MS/one.db" "SELECT count(*) FROM dolt_remotes;")
check "mid-scan rm of sole remote leaves remotes empty" "0" "$result"

"$DB" "$MS/single.db" "SELECT dolt_remote('add','r1','file://$MS/r1'); SELECT dolt_remote('add','r2','file://$MS/r2');" >/dev/null
result=$("$DB" "$MS/single.db" "SELECT dolt_remote('rm', name), url FROM dolt_remotes WHERE name = 'r1';")
check "mid-scan rm with WHERE name pushdown returns snapshotted url" "0|file://$MS/r1" "$result"
result=$("$DB" "$MS/single.db" "SELECT name FROM dolt_remotes;")
check "mid-scan rm with WHERE name pushdown keeps other remote" "r2" "$result"

"$DB" "$MS/multi.db" "SELECT dolt_remote('add','r1','file://$MS/r1'); SELECT dolt_remote('add','r2','file://$MS/r2'); SELECT dolt_remote('add','r3','file://$MS/r3');" >/dev/null
result=$("$DB" "$MS/multi.db" "SELECT dolt_remote('rm', name), url FROM dolt_remotes;")
check "mid-scan rm of multiple remotes visits all snapshotted rows" "0|file://$MS/r1
0|file://$MS/r2
0|file://$MS/r3" "$result"
result=$("$DB" "$MS/multi.db" "SELECT count(*) FROM dolt_remotes;")
check "mid-scan rm of multiple remotes leaves remotes empty" "0" "$result"

echo "=== Relative parent segments and drive roots in file:// URLs ==="
CP="$TMPDIR/rel_clean"
mkdir -p "$CP/a/b/c"
CP_REAL="$(cd "$CP" && pwd -P)"
if command -v cygpath >/dev/null 2>&1; then
  CP_REAL="$(cygpath -m "$CP_REAL")"
fi
DB_ABS="$(cd "$(dirname "$DB")" && pwd)/$(basename "$DB")"
"$DB_ABS" "$CP/a/repo.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, loc TEXT);
INSERT INTO t VALUES(1, 'at_a');
SELECT dolt_commit('-Am', 'at_a');
ENDSQL
"$DB_ABS" "$CP/repo.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, loc TEXT);
INSERT INTO t VALUES(2, 'at_root');
SELECT dolt_commit('-Am', 'at_root');
ENDSQL

result=$(cd "$CP/a/b/c" && "$DB_ABS" "$CP/a/b/c/urls.db" <<ENDSQL
SELECT dolt_remote('add', 'up2', 'file://../../repo.db');
SELECT dolt_remote('add', 'up3', 'file://../../../repo.db');
SELECT dolt_remote('add', 'mixed1', 'file://x/../../repo.db');
SELECT dolt_remote('add', 'mixed2', 'file://../x/../../repo.db');
SELECT dolt_remote('add', 'win1', 'file://C:/../repo.db');
SELECT dolt_remote('add', 'win2', 'file://C:/a/../../repo.db');
SELECT dolt_remote('add', 'win3', 'file://C:/a/..');
SELECT dolt_remote('add', 'posix_root', 'file:///../repo.db');
SELECT name, url FROM dolt_remotes ORDER BY name;
ENDSQL
)
check "relative .. and drive-root file:// URLs normalize cleanly" "0
0
0
0
0
0
0
0
mixed1|file://$CP_REAL/a/b/repo.db
mixed2|file://$CP_REAL/a/repo.db
posix_root|file:///repo.db
up2|file://$CP_REAL/a/repo.db
up3|file://$CP_REAL/repo.db
win1|file://C:/repo.db
win2|file://C:/repo.db
win3|file://C:/" "$result"

result=$(cd "$CP/a/b/c" && "$DB_ABS" "$CP/a/b/c/clone2.db" \
  "SELECT dolt_clone('file://../../repo.db'); SELECT id, loc FROM t; SELECT url FROM dolt_remotes WHERE name='origin';")
check "dolt_clone resolves file://../../repo.db to parent-of-parent" "0
1|at_a
file://$CP_REAL/a/repo.db" "$result"

result=$(cd "$CP/a/b/c" && "$DB_ABS" "$CP/a/b/c/clone3.db" \
  "SELECT dolt_clone('file://../../../repo.db'); SELECT id, loc FROM t; SELECT url FROM dolt_remotes WHERE name='origin';")
check "dolt_clone resolves file://../../../repo.db to grandparent-of-parent" "0
2|at_root
file://$CP_REAL/repo.db" "$result"

echo "=== Amended root commit blocks dolt_clone (#6135) ==="
"$DB" "$TMPDIR/amend_target.db" <<ENDSQL >/dev/null
CREATE TABLE precious(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO precious VALUES(1, 'do-not-lose');
SELECT dolt_commit('--amend', '-Am', 'data on root commit');
ENDSQL
result=$("$DB" "$TMPDIR/amend_target.db" "SELECT dolt_clone('$R/remote.db');" 2>&1)
check_match "dolt_clone refuses amended root commit with table" "database is not empty" "$result"
result=$("$DB" "$TMPDIR/amend_target.db" "SELECT id, v FROM precious;")
check "amended root commit table preserved after refused clone" "1|do-not-lose" "$result"

"$DB" "$TMPDIR/amend_view_target.db" <<ENDSQL >/dev/null
CREATE VIEW precious_v AS SELECT 7 AS n;
SELECT dolt_commit('--amend', '-Am', 'view on root commit');
ENDSQL
result=$("$DB" "$TMPDIR/amend_view_target.db" "SELECT dolt_clone('--lazy', '$R/remote.db');" 2>&1)
check_match "dolt_clone --lazy refuses amended root commit with view" "database is not empty" "$result"
result=$("$DB" "$TMPDIR/amend_view_target.db" "SELECT n FROM precious_v;")
check "amended root commit view preserved after refused lazy clone" "7" "$result"

echo "=== Lazy clone remote remove checks tracking branches (#6146) ==="
"$DB" "$TMPDIR/lazy_trk_origin.db" <<ENDSQL >/dev/null
CREATE TABLE m(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO m VALUES(1, 'main-row');
SELECT dolt_commit('-Am', 'main c1');
SELECT dolt_checkout('-b', 'feature');
CREATE TABLE f(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO f VALUES(1, 'feat-row');
SELECT dolt_commit('-Am', 'feat c1');
SELECT dolt_checkout('main');
ENDSQL
"$DB" "$TMPDIR/lazy_trk_clone.db" "SELECT dolt_clone('--lazy', '$R/lazy_trk_origin.db');" >/dev/null
# Hydrate all of main while leaving origin/feature un-hydrated.
"$DB" "file:$TMPDIR/lazy_trk_clone.db?lazy_origin=1" <<ENDSQL >/dev/null
SELECT count(*) FROM m;
SELECT count(*) FROM dolt_log('main');
ENDSQL
result=$("$DB" "$TMPDIR/lazy_trk_clone.db" "SELECT dolt_remote('remove', 'origin');" 2>&1)
check_match "dolt_remote remove origin refuses un-hydrated tracking branch" "error|Error|missing|incomplete|lazy|origin" "$result"
result=$("$DB" "$TMPDIR/lazy_trk_clone.db" "SELECT count(*) FROM dolt_remotes WHERE name='origin';")
check "origin remote preserved after refused remove" "1" "$result"
# Hydrate origin/feature too; now removing origin succeeds and gc/vacuum/integrity_check stay healthy.
"$DB" "file:$TMPDIR/lazy_trk_clone.db?lazy_origin=1" <<ENDSQL >/dev/null
SELECT count(*) FROM dolt_at_f('origin/feature');
SELECT count(*) FROM dolt_log('origin/feature');
ENDSQL
result=$("$DB" "$TMPDIR/lazy_trk_clone.db" <<ENDSQL
SELECT dolt_remote('remove', 'origin');
SELECT dolt_gc();
VACUUM;
PRAGMA integrity_check;
ENDSQL
)
check_match "removing origin after hydrating tracking branch runs dolt_gc cleanly" "chunks kept" "$result"
check "removing origin after hydrating tracking branch keeps vacuum and integrity_check ok" "ok" "$(echo "$result" | tail -1)"

echo "=== Lazy clone fetches commit closures when origin is removed, not per commit ==="
{
  echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v); INSERT INTO t VALUES(1,1);"
  echo "SELECT dolt_commit('-Am','c0');"
  for i in $(seq 1 400); do echo "SELECT dolt_commit('--allow-empty','-m','c$i');"; done
} | "$DB" "$TMPDIR/lazy_closure_origin.db" >/dev/null
"$DB" "$TMPDIR/lazy_closure_clone.db" "SELECT dolt_clone('--lazy', '$R/lazy_closure_origin.db');" >/dev/null
result=$("$DB" "file:$TMPDIR/lazy_closure_clone.db?lazy_origin=1" "SELECT count(*) FROM dolt_log; SELECT count(*) FROM t;")
check "lazy clone walks the log" "402
1" "$result"
walked=$(wc -c < "$TMPDIR/lazy_closure_clone.db")
check "log walk of a lazy clone leaves the closures at the origin" "1" "$((walked < 400000))"
result=$("$DB" "$TMPDIR/lazy_closure_clone.db" <<ENDSQL
SELECT dolt_remote('remove', 'origin');
SELECT dolt_gc();
SELECT dolt_merge_base('HEAD', 'HEAD~200') = dolt_hashof('HEAD~200');
PRAGMA integrity_check;
ENDSQL
)
check_match "removing origin fetches the closures it needs" "chunks kept" "$result"
check "closures are readable after origin is removed" "1
ok" "$(echo "$result" | tail -2)"

echo "=== Single-branch clone pull does not leak lazy_origin corrupt error (#6147) ==="
"$DB" "$TMPDIR/tag_leak_origin.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1, 'm1');
SELECT dolt_commit('-Am', 'm1');
SELECT dolt_checkout('-b', 'other');
INSERT INTO t VALUES(2, 'o1');
SELECT dolt_commit('-am', 'o1');
SELECT dolt_tag('v2', 'other');
SELECT dolt_checkout('main');
ENDSQL
"$DB" "$TMPDIR/tag_leak_local.db" <<ENDSQL >/dev/null
SELECT dolt_clone('--single-branch', '$R/tag_leak_origin.db');
INSERT INTO t VALUES(99, 'dirty');
ENDSQL
result=$("$DB" "$TMPDIR/tag_leak_local.db" "SELECT dolt_pull('origin', 'main');" 2>&1)
check_match "single-branch pull with dirty edit reports uncommitted changes" "uncommitted|dirty|clean" "$result"
if echo "$result" | grep -q "lazy_origin"; then
  echo "  FAIL: single-branch pull leaked lazy_origin error: $result"
  fail=$((fail+1))
else
  echo "  PASS: single-branch pull does not leak lazy_origin error"
  pass=$((pass+1))
fi

echo "=== Lazy clone --revision ancestor on non-default branch & --branch (#6142) ==="
LC="$TMPDIR/lazy_6142"
mkdir -p "$LC"
"$DB" "$LC/src.db" <<'ENDSQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1, 'm1');
SELECT dolt_commit('-Am', 'm1');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES(2, 'f1');
SELECT dolt_commit('-am', 'f1');
INSERT INTO t VALUES(3, 'f2');
SELECT dolt_commit('-am', 'f2');
INSERT INTO t VALUES(4, 'f3');
SELECT dolt_commit('-am', 'f3');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(10, 'm2');
SELECT dolt_commit('-am', 'm2');
ENDSQL
feat_p1=$("$DB" "$LC/src.db" "SELECT dolt_hashof('feat~1');")
feat_p2=$("$DB" "$LC/src.db" "SELECT dolt_hashof('feat~2');")

result=$("$DB" "file:$LC/rev_tilde.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','feat~1','file://$LC/src.db'); SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD'); SELECT count(*) FROM t;")
check "lazy clone --revision feat~1 opens detached ancestor" "0
NULL
$feat_p1
3" "$result"

result=$("$DB" "file:$LC/rev_caret.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','feat^1','file://$LC/src.db'); SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD'); SELECT count(*) FROM t;")
check "lazy clone --revision feat^1 opens detached ancestor" "0
NULL
$feat_p1
3" "$result"

result=$("$DB" "file:$LC/rev_single.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--single-branch','--revision','feat~2','file://$LC/src.db'); SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD'); SELECT count(*) FROM t;")
check "lazy single-branch clone --revision feat~2 opens detached ancestor" "0
NULL
$feat_p2
2" "$result"

result=$("$DB" "file:$LC/rev_track.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--revision','origin/feat~1','file://$LC/src.db'); SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD'); SELECT count(*) FROM t;")
check "lazy clone --revision origin/feat~1 resolves tracking ref ancestor" "0
NULL
$feat_p1
3" "$result"

result=$("$DB" "file:$LC/branch_lazy.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--branch','feat','file://$LC/src.db'); SELECT active_branch(); SELECT group_concat(name,',') FROM (SELECT name FROM dolt_branches ORDER BY name); SELECT group_concat(name,',') FROM (SELECT name FROM dolt_remote_branches ORDER BY name); SELECT count(*) FROM t;")
check "lazy clone --branch feat prunes non-target local branches and checks out feat" "0
feat
feat
remotes/origin/feat,remotes/origin/main
4" "$result"

result=$("$DB" "file:$LC/branch_lazy.db?lazy_origin=1" \
  "SELECT active_branch(); SELECT group_concat(name,',') FROM (SELECT name FROM dolt_branches ORDER BY name); SELECT count(*) FROM t;")
check "reopening lazy --branch feat lands on feat" "feat
feat
4" "$result"

result=$("$DB" "file:$LC/branch_lazy_single.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','--single-branch','--branch','feat','file://$LC/src.db'); SELECT active_branch(); SELECT group_concat(name,',') FROM (SELECT name FROM dolt_branches ORDER BY name); SELECT group_concat(name,',') FROM (SELECT name FROM dolt_remote_branches ORDER BY name);")
check "lazy --single-branch --branch feat tracks only feat" "0
feat
feat
remotes/origin/feat" "$result"

result=$("$DB" "file:$LC/branch_lazy_single.db?lazy_origin=1" \
  "SELECT active_branch(); SELECT count(*) FROM t;")
check "reopening lazy --single-branch --branch feat lands on feat" "feat
4" "$result"

echo "=== Fetch colon refspec validation (#6155) ==="
FS="$TMPDIR/fetch_6155"
mkdir -p "$FS"
"$DB" "$FS/remote.db" <<'ENDSQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am', 'c1');
SELECT dolt_branch('main-extra');
SELECT dolt_branch('feat/good');
ENDSQL
"$DB" "$FS/local.db" "SELECT dolt_remote('add','origin','file://$FS/remote.db');" >/dev/null

result=$("$DB" "$FS/local.db" "SELECT dolt_fetch('origin','refs/heads/main*:refs/remotes/origin/*');" 2>&1)
check_match "fetch rejects empty glob capture" "invalid fetch spec" "$result"
result=$("$DB" "$FS/local.db" "SELECT count(*) FROM dolt_remote_branches;")
check "empty glob capture installs zero tracking refs" "0" "$result"

result=$("$DB" "$FS/local.db" "SELECT dolt_fetch('origin','refs/heads/main:refs/remotes/origin/..');" 2>&1)
check_match "fetch rejects invalid destination ref name '..'" "invalid fetch spec" "$result"

result=$("$DB" "$FS/local.db" "SELECT dolt_fetch('origin','refs/heads/main:refs/remotes/bad name/a..b');" 2>&1)
check_match "fetch rejects invalid remote name and destination ref" "invalid fetch spec" "$result"

result=$("$DB" "$FS/local.db" "SELECT dolt_fetch('origin','refs/heads/main:refs/remotes/bad name/ok');" 2>&1)
check_match "fetch rejects invalid remote name in colon refspec" "invalid fetch spec" "$result"

result=$("$DB" "$FS/local.db" "SELECT dolt_fetch('origin','refs/heads/main:refs/remotes/origin/HEAD');" 2>&1)
check_match "fetch rejects reserved destination ref HEAD" "invalid fetch spec" "$result"

result=$("$DB" "$FS/local.db" "SELECT dolt_fetch('origin','refs/heads/main:refs/remotes/origin/foo.lock');" 2>&1)
check_match "fetch rejects .lock destination ref" "invalid fetch spec" "$result"

result=$("$DB" "$FS/local.db" "SELECT count(*) FROM dolt_remote_branches;")
check "invalid fetch specs installed zero tracking refs" "0" "$result"

result=$("$DB" "$FS/local.db" "SELECT dolt_fetch('origin','refs/heads/feat/*:refs/remotes/origin/*'); SELECT name FROM dolt_remote_branches;")
check "valid glob colon refspec still succeeds" "0
remotes/origin/good" "$result"

echo "=== Push refs/heads/<name> does not fall back to tag or tracking ref (#6156) ==="
PH="$TMPDIR/push_heads_6156"
mkdir -p "$PH"
"$DB" "$PH/local.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am', 'c1');
SELECT dolt_tag('v1.0', 'HEAD');
SELECT dolt_remote('add', 'origin', 'file://$PH/remote.db');
SELECT dolt_push('origin', 'main');
ENDSQL
head_hash=$("$DB" "$PH/local.db" "SELECT dolt_hashof('HEAD');")

result=$("$DB" "$PH/local.db" "SELECT dolt_push('origin', 'refs/heads/v1.0');" 2>&1)
check_match "push refs/heads/<tag> fails when branch does not exist" "not found" "$result"
result=$("$DB" "$PH/remote.db" "SELECT count(*) FROM dolt_tags WHERE tag_name='v1.0';")
check "push refs/heads/<tag> did not push tag to remote" "0" "$result"

result=$("$DB" "$PH/local.db" "SELECT dolt_push('origin', 'refs/heads/v1.0:newbranch');" 2>&1)
check_match "push refs/heads/<tag>:dst fails when branch does not exist" "not found" "$result"

result=$("$DB" "$PH/local.db" "SELECT dolt_push('origin', 'refs/heads/origin/main:newbranch');" 2>&1)
check_match "push refs/heads/<tracking>:dst fails when branch does not exist" "not found" "$result"

result=$("$DB" "$PH/local.db" "SELECT dolt_push('origin', 'refs/heads/$head_hash:newbranch');" 2>&1)
check_match "push refs/heads/<hash>:dst fails when branch does not exist" "not found" "$result"

result=$("$DB" "$PH/remote.db" "SELECT count(*) FROM dolt_branches WHERE name='newbranch';")
check "rejected refs/heads/ pushes created no branch on remote" "0" "$result"

result=$("$DB" "$PH/local.db" "SELECT dolt_push('origin', 'refs/tags/v1.0'); SELECT dolt_push('origin', 'refs/heads/main:other');")
check "explicit refs/tags/<tag> and existing refs/heads/<branch>:dst succeed" "0
0" "$result"
result=$("$DB" "$PH/remote.db" "SELECT count(*) FROM dolt_tags WHERE tag_name='v1.0'; SELECT count(*) FROM dolt_branches WHERE name='other';")
check "explicit tag and branch pushes landed on remote" "1
1" "$result"

echo "=== Pull rejects --squash with --no-ff (#6157) ==="
PM="$TMPDIR/pull_flags_6157"
mkdir -p "$PM"
"$DB" "$PM/remote.db" <<'ENDSQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am', 'c1');
ENDSQL
"$DB" "$PM/local.db" "SELECT dolt_clone('file://$PM/remote.db');" >/dev/null
result=$("$DB" "$PM/local.db" "SELECT dolt_pull('--squash', '--no-ff', 'origin', 'main');" 2>&1)
check_match "dolt_pull rejects --squash --no-ff" "flags '--squash' and '--no-ff' cannot be used together" "$result"
result=$("$DB" "$PM/local.db" "SELECT dolt_pull('--no-ff', '--squash', 'origin', 'main');" 2>&1)
check_match "dolt_pull rejects --no-ff --squash" "flags '--squash' and '--no-ff' cannot be used together" "$result"

echo "=== Push to self-remote fails immediately without deadlock (#6158) ==="
SP="$TMPDIR/self_push_6158"
mkdir -p "$SP"
"$DB" "$SP/self.db" <<ENDSQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-Am', 'c1');
SELECT dolt_remote('add', 'self', 'file://$SP/self.db');
ENDSQL
t0=$(date +%s)
result=$("$DB" "$SP/self.db" "PRAGMA busy_timeout=5000; SELECT dolt_push('self', 'main');" 2>&1)
t1=$(date +%s)
check_match "push to self-remote fails with clear error" "cannot push to remote pointing to the same database" "$result"
if [ $((t1 - t0)) -lt 4 ]; then
  echo "  PASS: push to self-remote failed immediately ($((t1 - t0))s)"
  pass=$((pass+1))
else
  echo "  FAIL: push to self-remote blocked for $((t1 - t0))s"
  fail=$((fail+1))
fi

result=$("$DB" "$SP/self.db" "PRAGMA busy_timeout=5000; SELECT dolt_push('self', 'main:other');" 2>&1)
check_match "refspec push to self-remote fails immediately" "cannot push to remote pointing to the same database" "$result"

result=$("$DB" "$SP/self.db" "PRAGMA busy_timeout=5000; SELECT dolt_push('--all', 'self');" 2>&1)
check_match "push --all to self-remote fails immediately" "cannot push to remote pointing to the same database" "$result"

(cd "$SP" && "$DB_ABS" "$SP/self.db" "SELECT dolt_remote('add', 'selfrel', 'file://../self_push_6158/self.db');" >/dev/null)
t0=$(date +%s)
result=$("$DB" "$SP/self.db" "PRAGMA busy_timeout=5000; SELECT dolt_push('selfrel', 'main');" 2>&1)
t1=$(date +%s)
check_match "push to relative self-remote fails with clear error" "cannot push to remote pointing to the same database" "$result"
if [ $((t1 - t0)) -lt 4 ]; then
  echo "  PASS: push to relative self-remote failed immediately ($((t1 - t0))s)"
  pass=$((pass+1))
else
  echo "  FAIL: push to relative self-remote blocked for $((t1 - t0))s"
  fail=$((fail+1))
fi

if ln -s "$SP/self.db" "$SP/self_link.db" 2>/dev/null && [ -L "$SP/self_link.db" ]; then
  "$DB" "$SP/self.db" "SELECT dolt_remote('add', 'selflink', 'file://$SP/self_link.db');" >/dev/null
  t0=$(date +%s)
  result=$("$DB" "$SP/self.db" "PRAGMA busy_timeout=5000; SELECT dolt_push('selflink', 'main');" 2>&1)
  t1=$(date +%s)
  check_match "push to symlink self-remote fails with clear error" "cannot push to remote pointing to the same database" "$result"
  if [ $((t1 - t0)) -lt 4 ]; then
    echo "  PASS: push to symlink self-remote failed immediately ($((t1 - t0))s)"
    pass=$((pass+1))
  else
    echo "  FAIL: push to symlink self-remote blocked for $((t1 - t0))s"
    fail=$((fail+1))
  fi
fi

echo "=== Lazy clone reports actionable diagnostic after origin force-push + GC (#3673) ==="
LGC="$TMPDIR/lazy_gc_hazard_3673"
mkdir -p "$LGC"
"$DB" "$LGC/src.db" <<ENDSQL >/dev/null
CREATE TABLE base(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO base VALUES(1,'keep');
SELECT dolt_commit('-Am','c1 base');
CREATE TABLE big(id INTEGER PRIMARY KEY, payload BLOB);
INSERT INTO big VALUES(1, zeroblob(4096)),(2, zeroblob(4096));
SELECT dolt_commit('-Am','c2 add big');
SELECT dolt_remote('add','origin','file://$LGC/origin.db');
SELECT dolt_push('origin','main');
ENDSQL
"$DB" "file:$LGC/lazy_cold.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','file://$LGC/origin.db');" >/dev/null
"$DB" "file:$LGC/lazy_warm.db?lazy_origin=1" \
  "SELECT dolt_clone('--lazy','file://$LGC/origin.db'); SELECT count(*) FROM base;" >/dev/null
"$DB" "$LGC/src.db" <<'ENDSQL' >/dev/null
SELECT dolt_reset('--hard','HEAD~1');
SELECT dolt_push('origin','--force','main');
ENDSQL
"$DB" "$LGC/origin.db" "SELECT dolt_gc();" >/dev/null

result=$("$DB" "file:$LGC/lazy_cold.db?lazy_origin=1" "SELECT count(*) FROM big;" 2>&1)
rc=$?
check "cold lazy clone fails cleanly after origin force-push + GC" "1" "$rc"
check_match "cold lazy clone names missing chunk" "chunk source did not contain [0-9a-f]{40}" "$result"
check_match "cold lazy clone mentions --lazy and dolt_gc()" "if this is a --lazy clone.*dolt_gc\(\)" "$result"

result=$("$DB" "file:$LGC/lazy_warm.db?lazy_origin=1" "SELECT count(*) FROM big;" 2>&1)
rc=$?
check "warm lazy clone SELECT fails cleanly after origin force-push + GC" "1" "$rc"
check_match "warm lazy clone SELECT names missing chunk" "chunk source did not contain [0-9a-f]{40}" "$result"
check_match "warm lazy clone SELECT mentions --lazy and dolt_gc()" "if this is a --lazy clone.*dolt_gc\(\)" "$result"

result=$("$DB" "file:$LGC/lazy_warm.db?lazy_origin=1" "PRAGMA integrity_check;" 2>&1)
rc=$?
check "warm lazy clone integrity_check fails cleanly after origin force-push + GC" "1" "$rc"
check_match "warm lazy clone integrity_check includes failure prefix" "integrity check failed" "$result"
check_match "warm lazy clone integrity_check names missing chunk" "chunk source did not contain [0-9a-f]{40}" "$result"
check_match "warm lazy clone integrity_check mentions --lazy and dolt_gc()" "if this is a --lazy clone.*dolt_gc\(\)" "$result"

result=$("$DB" "file:$LGC/lazy_warm.db?lazy_origin=1" "SELECT count(*) FROM base;" 2>&1)
check "cached local table remains readable after origin GC" "1" "$result"

echo ""
echo "======================================="
echo "Results: $pass passed, $fail failed"
echo "======================================="
echo "__SUITE_COMPLETE__"
[ "$fail" -eq 0 ] && exit 0 || exit 1
