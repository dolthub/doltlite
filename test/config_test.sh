#!/bin/bash

DOLTLITE="${1:-${DOLTLITE:-$(dirname "$0")/../build/doltlite}}"
DLTEST_STRIP_CR=1
source "$(dirname "$0")/lib/doltlite_test_common.sh"

WORK=$(mktemp -d "${TMPDIR:-/tmp}/doltlite_config.XXXXXX") || exit 1
trap 'rm -rf "$WORK"' EXIT

echo "=== 1. Default author ==="
dltest_require "default author setup" "$WORK/t1.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','default commit');
"
run_test "default name is doltlite" "SELECT committer FROM dolt_log LIMIT 1;" "doltlite" "$WORK/t1.db"
run_test "default email is empty" "SELECT email FROM dolt_log LIMIT 1;" "" "$WORK/t1.db"

echo "=== 2. Config get defaults ==="
run_test "default user.name" "SELECT dolt_config('user.name');" "doltlite" "$WORK/t1.db"
run_test "default user.email" "SELECT dolt_config('user.email');" "" "$WORK/t1.db"

echo "=== 3. Config set + commit ==="
dltest_require "config set + commit setup" "$WORK/t1.db" "
SELECT dolt_config('user.name', 'Alice Smith');
SELECT dolt_config('user.email', 'alice@example.com');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','configured commit');
"
run_test "commit uses configured name" "SELECT committer FROM dolt_log LIMIT 1;" "Alice Smith" "$WORK/t1.db"
run_test "commit uses configured email" "SELECT email FROM dolt_log LIMIT 1;" "alice@example.com" "$WORK/t1.db"

echo "=== 4. --author overrides config ==="
dltest_require "--author override setup" "$WORK/t1.db" "
SELECT dolt_config('user.name', 'Should Not Appear');
SELECT dolt_config('user.email', 'no@no.com');
INSERT INTO t VALUES(3);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','override','--author','Bot <bot@ci.com>');
"
run_test "--author overrides name" "SELECT committer FROM dolt_log LIMIT 1;" "Bot" "$WORK/t1.db"
run_test "--author overrides email" "SELECT email FROM dolt_log LIMIT 1;" "bot@ci.com" "$WORK/t1.db"

echo "=== 5. Config is per-session (not persisted) ==="
dltest_require "ephemeral config set" "$WORK/t1.db" "SELECT dolt_config('user.name', 'Ephemeral');"
run_test "config not persisted across sessions" "SELECT dolt_config('user.name');" "doltlite" "$WORK/t1.db"

echo "=== 6. Config get after set (same session) ==="
run_test "get returns set value" \
  "SELECT dolt_config('user.name','NewName'); SELECT dolt_config('user.name');" \
  $'0\nNewName' "$WORK/t1.db"
run_test "email get returns set value" \
  "SELECT dolt_config('user.email','new@mail'); SELECT dolt_config('user.email');" \
  $'0\nnew@mail' "$WORK/t1.db"

echo "=== 7. Merge commit uses config ==="
dltest_require "merge commit config setup" "$WORK/t7.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','feat commit');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main commit');
SELECT dolt_config('user.name', 'Merge Author');
SELECT dolt_config('user.email', 'merge@test.com');
SELECT dolt_merge('feat');
"
run_test "merge commit uses config name" "SELECT committer FROM dolt_log LIMIT 1;" "Merge Author" "$WORK/t7.db"
run_test "merge commit uses config email" "SELECT email FROM dolt_log LIMIT 1;" "merge@test.com" "$WORK/t7.db"

echo "=== 8. Cherry-pick uses config ==="
cp_out=$(dltest_engine "$WORK/t8.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','base');
SELECT dolt_branch('src');
SELECT dolt_checkout('src');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','to cherry-pick');
SELECT commit_hash FROM dolt_log LIMIT 1;
")
cp_rc=$?
if [ "$cp_rc" -ne 0 ]; then
  dltest_fail "cherry-pick source commit setup" "  engine rc=$cp_rc\n  $cp_out"
fi
cp_hash=$(printf '%s\n' "$cp_out" | tr -d '\r' | tail -1)
dltest_require "cherry-pick config setup" "$WORK/t8.db" \
  "SELECT dolt_checkout('main'); SELECT dolt_config('user.name','Cherry Picker'); SELECT dolt_config('user.email','cp@test.com'); SELECT dolt_cherry_pick('$cp_hash');"
run_test "cherry-pick uses config name" "SELECT committer FROM dolt_log LIMIT 1;" "Cherry Picker" "$WORK/t8.db"
run_test "cherry-pick uses config email" "SELECT email FROM dolt_log LIMIT 1;" "cp@test.com" "$WORK/t8.db"

echo "=== 9. Revert uses config ==="
dltest_require "revert config setup" "$WORK/t9.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','base');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','to revert');
SELECT dolt_config('user.name', 'Reverter');
SELECT dolt_config('user.email', 'revert@test.com');
SELECT dolt_revert(commit_hash) FROM dolt_log WHERE message='to revert';
"
run_test "revert uses config name" "SELECT committer FROM dolt_log LIMIT 1;" "Reverter" "$WORK/t9.db"
run_test "revert uses config email" "SELECT email FROM dolt_log LIMIT 1;" "revert@test.com" "$WORK/t9.db"

echo "=== 10. Error: unknown config key ==="
run_test_error_match "unknown key errors" "SELECT dolt_config('bad.key');" "unknown config key" "$WORK/t1.db"
run_test_error_match "unknown key set errors" "SELECT dolt_config('bad.key','val');" "unknown config key" "$WORK/t1.db"

echo "=== 11. Config with special characters ==="
dltest_require "special chars setup" "$WORK/t11.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_config('user.name', 'O''Brien');
SELECT dolt_config('user.email', 'user+tag@example.com');
SELECT dolt_commit('-m','special chars');
"
run_test "name with apostrophe" "SELECT committer FROM dolt_log LIMIT 1;" "O'Brien" "$WORK/t11.db"
run_test "email with plus" "SELECT email FROM dolt_log LIMIT 1;" "user+tag@example.com" "$WORK/t11.db"

echo "=== 12. Multiple commits in one session ==="
dltest_require "multi-commit setup" "$WORK/t12.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_config('user.name', 'Batch Author');
SELECT dolt_config('user.email', 'batch@test.com');
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','first');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','second');
INSERT INTO t VALUES(3);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','third');
"
run_test "all 3 commits same author" \
  "SELECT count(DISTINCT committer) FROM dolt_log WHERE message NOT LIKE 'Initialize data repository%';" \
  "1" "$WORK/t12.db"
run_test "batch author name correct" "SELECT committer FROM dolt_log LIMIT 1;" "Batch Author" "$WORK/t12.db"

echo "=== 13. Config change mid-session ==="
dltest_require "mid-session config change setup" "$WORK/t13.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
SELECT dolt_config('user.name', 'Author A');
INSERT INTO t VALUES(1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','by A');
SELECT dolt_config('user.name', 'Author B');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A');
SELECT dolt_commit('-m','by B');
"
run_test "first commit by A" "SELECT committer FROM dolt_log WHERE message='by A';" "Author A" "$WORK/t13.db"
run_test "second commit by B" "SELECT committer FROM dolt_log WHERE message='by B';" "Author B" "$WORK/t13.db"

echo "=== 14. -A flag with config ==="
dltest_require "-A flag config setup" "$WORK/t14.db" "
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_config('user.name', 'Quick Author');
SELECT dolt_config('user.email', 'quick@test.com');
SELECT dolt_commit('-A', '-m', 'auto-stage commit');
"
run_test "-A commit uses config" "SELECT committer FROM dolt_log LIMIT 1;" "Quick Author" "$WORK/t14.db"

echo "=== 15. Error: extra config args ==="
run_test_error_match "extra config args error" \
  "SELECT dolt_config('user.name', 'Alice', 'Extra');" \
  "too many positional arguments to dolt_config" "$WORK/t1.db"
run_test "extra config args preserve session value" \
  "SELECT dolt_config('user.name');" "doltlite" "$WORK/t1.db"

[ "$PASS" -gt 0 ] || dltest_fail "suite_floor" "no tests passed"
dltest_finish
