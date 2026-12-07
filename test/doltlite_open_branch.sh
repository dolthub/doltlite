#!/bin/bash
DLTEST_STRIP_CR=1
. "$(dirname "$0")/lib/doltlite_test_common.sh"

DOLTLITE_SYSTEM="${DOLTLITE_SYSTEM:-$DOLTLITE}"
DOLTLITE_SYSTEM_NULL="${DOLTLITE_SYSTEM_NULL:-/dev/null}"

echo "=== Doltlite Open Branch Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_open_branch.db"
rm -f "$DB"
cat <<'SQL' | "$DOLTLITE" "$DB" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'main');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','init');
SELECT dolt_tag('v1');
SELECT dolt_branch('side');
SELECT dolt_checkout('side');
UPDATE t SET v='side' WHERE id=1;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','side');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2,'main2');
SELECT dolt_add('-A');
SELECT dolt_commit('-m','main2');
SELECT dolt_branch('feature/x');
SELECT dolt_checkout('feature/x');
UPDATE t SET v='slash' WHERE id=1;
SELECT dolt_add('-A');
SELECT dolt_commit('-m','slash');
SELECT dolt_checkout('main');
SQL

run_test "default_uses_main" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'main\nmain' "$DB"
run_test "at_selects_side" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'side\nside' "$DB@side"
run_test "slash_selects_side" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'side\nside' "$DB/side"
run_test "slash_selects_nested_branch" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'feature/x\nslash' "$DB/feature/x"
run_test "at_selects_nested_branch" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'feature/x\nslash' "$DB@feature/x"
run_test "branch_open_does_not_change_default" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'main\nmain' "$DB"

run_test_error_match "missing_branch_errors" "SELECT active_branch();" 'branch or revision "missing" not found' "$DB@missing"
run_test_error_match "missing_nested_branch_errors" "SELECT active_branch();" 'branch or revision "missing/name" not found' "$DB/missing/name"
run_test_error_match "trailing_slash_branch_errors" "SELECT active_branch();" 'branch or revision "main/" not found' "$DB/main/"
run_test_error_match "leading_slash_branch_errors" "SELECT active_branch();" 'branch or revision "/main" not found' "$DB//main"

cat <<'SQL' | "$DOLTLITE" "$DB" >/dev/null 2>&1
SELECT dolt_branch('-m','side','renamed');
SELECT dolt_branch('-c','renamed','copy');
SQL

run_test "renamed_branch_open" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'renamed\nside' "$DB@renamed"
run_test "copied_branch_open" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'copy\nside' "$DB/copy"

res=$(dltest_run_sql "INSERT INTO t VALUES(2,'more'); SELECT dolt_commit('-A','-m','more'); SELECT active_branch(); SELECT count(*) FROM t;" "$DB@renamed" bail)
dltest_assert_match "commit_on_open_branch_path_hash" "$(echo "$res" | sed -n '1p')" "^[0-9a-f]{40}$"
dltest_assert_equal "commit_on_open_branch_path_state" "$(echo "$res" | tail -n +2)" $'renamed\n2'

cat <<'SQL' | "$DOLTLITE" "$DB" >/dev/null 2>&1
SELECT dolt_branch('-D','copy');
SQL

run_test_error_match "deleted_branch_open_errors" "SELECT active_branch();" 'branch or revision "copy" not found' "$DB@copy"

run_test "tag_open_is_detached" "SELECT IFNULL(active_branch(),'NULL'); SELECT group_concat(id || ':' || v, ',') FROM t;" $'NULL\n1:main' "$DB/v1"
run_test "detached_working_and_staged_are_head" "SELECT group_concat(id, ',') FROM dolt_at_t('WORKING'); SELECT group_concat(id, ',') FROM dolt_at_t('STAGED'); SELECT dolt_hashof_db('WORKING') = dolt_hashof_db('HEAD');" $'1\n1\n1' "$DB/v1"
run_test "at_tag_open_is_detached" "SELECT IFNULL(active_branch(),'NULL'); SELECT dolt_hashof('HEAD') = (SELECT commit_hash FROM dolt_log WHERE message='init');" $'NULL\n1' "$DB@v1"

INIT_HASH=$(dltest_run_sql "SELECT commit_hash FROM dolt_log WHERE message='init';" "$DB" bail)
run_test "hash_open_is_detached" "SELECT IFNULL(active_branch(),'NULL'); SELECT group_concat(id || ':' || v, ',') FROM t;" $'NULL\n1:main' "$DB/$INIT_HASH"
run_test "branch_ancestor_open_is_detached" "SELECT IFNULL(active_branch(),'NULL'); SELECT group_concat(id || ':' || v, ',') FROM t;" $'NULL\n1:main' "$DB/main~1"
run_test "tag_ancestor_open_is_detached" "SELECT IFNULL(active_branch(),'NULL'); SELECT group_concat(id || ':' || v, ',') FROM t;" $'NULL\n1:main' "$DB/v1~0"
run_test "uri_revision_with_query_is_detached" "SELECT IFNULL(active_branch(),'NULL'); SELECT group_concat(id || ':' || v, ',') FROM t;" $'NULL\n1:main' "file:$DB@v1?mode=ro"
run_test "uri_hash_with_query_is_detached" "SELECT IFNULL(active_branch(),'NULL'); SELECT count(*) FROM t;" $'NULL\n1' "file:$DB@$INIT_HASH?nolock=0"

run_test_error_match "detached_insert_is_readonly" "INSERT INTO t VALUES(3,'blocked');" "read-only|readonly" "$DB/v1"
run_test_error_match "detached_ddl_is_readonly" "CREATE TABLE blocked(id INTEGER PRIMARY KEY);" "read-only|readonly" "$DB/v1"
run_test_error_match "detached_temp_ddl_is_readonly" "CREATE TEMPORARY TABLE blocked(id INTEGER PRIMARY KEY);" "read-only|readonly" "$DB/v1"
run_test_error_match "detached_add_is_rejected" "SELECT dolt_add('-A');" "detached head|read-only|readonly" "$DB/v1"
run_test_error_match "detached_branch_is_rejected" "SELECT dolt_branch('blocked');" "detached head|read-only|readonly" "$DB/v1"

for command_case in \
  "tag|SELECT dolt_tag('blocked')" \
  "commit|SELECT dolt_commit('-A','-m','blocked')" \
  "reset|SELECT dolt_reset('--hard')" \
  "merge|SELECT dolt_merge('main')" \
  "cherry_pick|SELECT dolt_cherry_pick('$INIT_HASH')" \
  "revert|SELECT dolt_revert('$INIT_HASH')" \
  "rebase|SELECT dolt_rebase('main')" \
  "verify_constraints|SELECT dolt_verify_constraints()" \
  "connect_branch|SELECT dolt_connect_branch('main')"; do
  command_name=${command_case%%|*}
  command_sql=${command_case#*|}
  run_test_error_match "detached_${command_name}_is_rejected" "$command_sql;" "detached head|read-only|readonly" "$DB/v1"
done

run_test_error_match "checkout_tag_does_not_enter_detached" "SELECT dolt_checkout('v1');" "does not support a detached head state" "$DB/v1"
run_test_error_match "attached_checkout_tag_does_not_detach" "SELECT dolt_checkout('v1');" "no such branch or table|does not support a detached head state" "$DB"
run_test_error_match "checkout_new_branch_from_detached_is_rejected" "SELECT dolt_checkout('-b','blocked');" "read-only database" "$DB/v1"
run_test_error_match "detached_working_ref_is_invalid" "SELECT dolt_hashof('WORKING');" "not found|invalid|error" "$DB/v1"
run_test_error_match "detached_staged_ref_is_invalid" "SELECT dolt_hashof('STAGED');" "not found|invalid|error" "$DB/v1"

res=$(dltest_run_sql "SELECT dolt_gc(); SELECT IFNULL(active_branch(),'NULL'); SELECT count(*) FROM t;" "$DB/v1" bail)
dltest_assert_match "detached_gc_is_allowed" "$(echo "$res" | sed -n '1p')" "chunks removed, [0-9]+ chunks kept"
dltest_assert_equal "detached_gc_preserves_snapshot" "$(echo "$res" | tail -n 2)" $'NULL\n1'

run_test "checkout_branch_reattaches_session" "SELECT dolt_checkout('main'); SELECT active_branch(); SELECT count(*) FROM t; INSERT INTO t VALUES(3,'reattached'); SELECT count(*) FROM t;" $'0\nmain\n2\n3' "$DB/v1"
run_test "detached_state_does_not_survive_reopen" "SELECT active_branch(); SELECT count(*) FROM t;" $'main\n3' "$DB"

"$DOLTLITE" "$DB" "SELECT dolt_branch('same'); SELECT dolt_tag('same','v1');" >/dev/null
run_test "branch_wins_over_tag" "SELECT IFNULL(active_branch(),'NULL'); SELECT count(*) FROM t;" $'same\n2' "$DB/same"

run_test_error_match "missing_hash_errors" "SELECT 1;" "unable to open database|unable to select branch|not found|SQLITE_NOTFOUND" "$DB/0000000000000000000000000000000000000000"

res=$(printf ".headers off\nSELECT count(*) FROM t;\n.system %s %s \"INSERT INTO t VALUES(4,'peer'); SELECT dolt_commit('-A','-m','peer'); SELECT dolt_tag('-d','v1');\" >%s\nSELECT IFNULL(active_branch(),'NULL');\nSELECT count(*) FROM t;\n" "$DOLTLITE_SYSTEM" "$DB" "$DOLTLITE_SYSTEM_NULL" \
  | "$DOLTLITE" "$DB/v1")
dltest_assert_equal "detached_reader_stays_on_pinned_commit" "$res" $'1\nNULL\n1'

run_test "peer_advance_and_tag_delete_are_durable" "SELECT count(*) FROM t; SELECT count(*) FROM dolt_tags WHERE tag_name='v1';" $'4\n0' "$DB"

PLAIN="$DLTEST_TMPDIR/test_open_branch_plain"
rm -f "$PLAIN"
cp "$DB" "$PLAIN"
run_test "slash_branch_opens_store_without_db_extension" "SELECT active_branch(); SELECT v FROM t WHERE id=1;" $'renamed\nside' "$PLAIN/renamed"
run_test "slash_nested_branch_opens_store_without_db_extension" "SELECT active_branch();" "feature/x" "$PLAIN/feature/x"
run_test "at_branch_opens_store_without_db_extension" "SELECT active_branch();" "renamed" "$PLAIN@renamed"
run_test_error_match "missing_revision_without_db_extension" "SELECT 1;" 'branch or revision "nope" not found' "$PLAIN/nope"
rm -f "$PLAIN" "$DLTEST_TMPDIR/.test_open_branch_plain-lock"

ATDIR="$DLTEST_TMPDIR/test_open_branch_at"
rm -rf "$ATDIR"; mkdir -p "$ATDIR"
run_test "at_in_new_file_name_opens_that_file" "CREATE TABLE t(a); INSERT INTO t VALUES(7); SELECT a FROM t;" "7" "$ATDIR/x@y.db"
res=$(ls -A "$ATDIR" | tr '\n' ' ')
dltest_assert_equal "at_in_new_file_name_leaves_no_stray_files" "$res" ".x@y.db-lock x@y.db "
run_test "at_in_file_name_reopens_that_file" "SELECT a FROM t;" "7" "$ATDIR/x@y.db"
rm -rf "$ATDIR"

dltest_finish
