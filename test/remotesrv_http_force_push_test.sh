#!/usr/bin/env bash
set -uo pipefail
. "$(dirname "$0")/lib/remotesrv_test_common.sh"

remotesrv_init "doltlite-http-force" "${1:-}" "${2:-}"

mkdir -p "$TMP/srv"
remotesrv_start "$TMP/srv.log" SRV_PID SRV_PORT -- "$TMP/srv"

DB="$DOLTLITE"
URL="http://127.0.0.1:$SRV_PORT/repo.db"
A="$TMP/a.db"
B="$TMP/b.db"

echo "=== seed remote and clone stale client ==="
"$DB" "$A" <<SQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_remote('add','origin','$URL');
SQL
result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
check "initial push succeeds" "0" "$result"
result=$("$DB" "$B" "SELECT dolt_clone('$URL'); SELECT count(*) FROM t;" 2>&1)
check "stale client clone succeeds" "0
1" "$result"

echo "=== normal stale push rejects, force push rewrites main ==="
"$DB" "$A" <<'SQL' >/dev/null
INSERT INTO t VALUES(2,'from-a');
SELECT dolt_commit('-A','-m','advance a');
SQL
result=$("$DB" "$A" "SELECT dolt_push('origin','main');" 2>&1)
check "a-side push succeeds" "0" "$result"
a_head=$("$DB" "$A" "SELECT commit_hash FROM dolt_log LIMIT 1;")

"$DB" "$B" <<'SQL' >/dev/null
INSERT INTO t VALUES(3,'from-b-force');
SELECT dolt_commit('-A','-m','force b');
SQL
b_head=$("$DB" "$B" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$B" "SELECT dolt_push('origin','main');" 2>&1)
check_match "stale normal push rejects" "reject|fetch|behind|fast|stale|ERROR|Error|push failed" "$result"
result=$("$DB" "$B" "SELECT dolt_push('origin','main','--force-with-lease');" 2>&1)
check_match "stale HTTP lease rejects the push" "stale info" "$result"
result=$("$DB" "$B" "SELECT latest_commit_message FROM dolt_remote_branches WHERE name='remotes/origin/main';")
check "rejected HTTP lease preserves the local tracking tip" "base" "$result"
result=$("$DB" "$TMP/clone_before_force.db" "SELECT dolt_clone('$URL'); SELECT commit_hash FROM dolt_log LIMIT 1; SELECT group_concat(v, ',') FROM t ORDER BY id;" 2>&1)
check "remote still has a-side tip before force" "0
$a_head
base,from-a" "$result"
result=$("$DB" "$B" "SELECT dolt_push('origin','main','--force');" 2>&1)
check "stale force push succeeds" "0" "$result"

echo "=== forced tip is visible and displaced tip is not branch head ==="
result=$("$DB" "$TMP/clone_after_force.db" "SELECT dolt_clone('$URL'); SELECT commit_hash FROM dolt_log LIMIT 1; SELECT group_concat(v, ',') FROM t ORDER BY id; SELECT count(*) FROM dolt_log WHERE message='advance a';" 2>&1)
check "fresh clone sees forced main only" "0
$b_head
base,from-b-force
0" "$result"

result=$("$DB" "$A" "SELECT dolt_fetch('origin','main'); SELECT dolt_checkout('-b','forced','origin/main'); SELECT commit_hash FROM dolt_log LIMIT 1; SELECT group_concat(v, ',') FROM t ORDER BY id;" 2>&1)
check "fetch updates tracking ref to forced tip" "0
0
$b_head
base,from-b-force" "$result"

echo "=== force push on non-main branch ==="
"$DB" "$A" <<'SQL' >/dev/null
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b','feature');
INSERT INTO t VALUES(10,'feature-a');
SELECT dolt_commit('-A','-m','feature a');
SELECT dolt_push('origin','feature');
SQL
result=$("$DB" "$TMP/feature_client.db" "SELECT dolt_clone('$URL'); SELECT dolt_fetch('origin','feature'); SELECT dolt_checkout('feature'); SELECT group_concat(v, ',') FROM t ORDER BY id;" 2>&1)
check "feature branch fetch sees original tip" "0
0
0
base,from-a,feature-a" "$result"
"$DB" "$TMP/feature_client.db/feature" <<'SQL' >/dev/null
DELETE FROM t WHERE id IN (2,10);
INSERT INTO t VALUES(11,'feature-forced');
SELECT dolt_commit('-A','-m','feature forced');
SQL
feature_head=$("$DB" "$TMP/feature_client.db/feature" "SELECT commit_hash FROM dolt_log LIMIT 1;")
result=$("$DB" "$TMP/feature_client.db/feature" "SELECT dolt_push('origin','feature','--force');" 2>&1)
check "feature force push succeeds" "0" "$result"
result=$("$DB" "$TMP/feature_verify.db" "SELECT dolt_clone('$URL'); SELECT dolt_fetch('origin','feature'); SELECT dolt_checkout('feature'); SELECT commit_hash FROM dolt_log LIMIT 1; SELECT group_concat(v, ',') FROM t ORDER BY id;" 2>&1)
check "feature tracking ref moves to forced tip" "0
0
0
$feature_head
base,feature-forced" "$result"

result=$("$DB" "$A" "SELECT dolt_push('origin','feature','--force-with-lease');" 2>&1)
check_match "stale HTTP lease rejects a non-default branch rewind" "stale info" "$result"
result=$("$DB" "$A" "SELECT dolt_fetch('origin','feature'); SELECT dolt_push('origin','feature','--force-with-lease');" 2>&1)
check "HTTP lease allows the rewind after fetch" "0
0" "$result"
result=$("$DB" "$TMP/srv/repo.db/feature" "SELECT message FROM dolt_log LIMIT 1;")
check "HTTP lease publishes the rewound tip" "feature a" "$result"

remotesrv_finish
