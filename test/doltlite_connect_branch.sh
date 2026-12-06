#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

setup_db() {
  local db="$1"
  rm -f "$db"
  cat <<'SQL' | "$DOLTLITE" "$db" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'main');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET v='feat' WHERE id=1;
INSERT INTO t VALUES(2,'feat2');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
SELECT dolt_tag('v1');
SQL
}

echo "=== Doltlite dolt_connect_branch Tests ==="
echo ""

DB=/tmp/test_connect_branch_$$.db
setup_db "$DB"

run_test "basic_switch_active_and_data" \
  "SELECT dolt_connect_branch('feat'); SELECT active_branch(); SELECT v FROM t WHERE id=1; SELECT count(*) FROM t;" \
  $'0\nfeat\nfeat\n2' "$DB"

run_test "switch_back_to_main" \
  "SELECT dolt_connect_branch('feat'); SELECT dolt_connect_branch('main'); SELECT active_branch(); SELECT v FROM t WHERE id=1; SELECT count(*) FROM t;" \
  $'0\n0\nmain\nmain\n1' "$DB"

run_test "connect_to_current_branch_noop" \
  "SELECT dolt_connect_branch('main'); SELECT active_branch();" \
  $'0\nmain' "$DB"

run_test "connect_does_not_change_default_open_returns" \
  "SELECT dolt_connect_branch('feat'); SELECT active_branch();" \
  $'0\nfeat' "$DB"

run_test "connect_does_not_change_default_open_state" \
  "SELECT active_branch(); SELECT v FROM t WHERE id=1;" \
  $'main\nmain' "$DB"

run_test_error_match "connect_nonexistent_branch_errors" \
  "SELECT dolt_connect_branch('nope');" "branch not found" "$DB"

run_test_error_match "connect_empty_string_errors" \
  "SELECT dolt_connect_branch('');" "branch name required" "$DB"

run_test_error_match "connect_null_errors" \
  "SELECT dolt_connect_branch(NULL);" "branch name required" "$DB"

run_test_error_match "connect_zero_args_errors" \
  "SELECT dolt_connect_branch();" "wrong number of arguments" "$DB"

run_test_error_match "connect_two_args_errors" \
  "SELECT dolt_connect_branch('main','extra');" "wrong number of arguments" "$DB"

run_test_error_match "connect_to_tag_rejected" \
  "SELECT dolt_connect_branch('v1');" "branch not found" "$DB"

run_test_error_match "connect_inside_txn_rejected" \
  "BEGIN; SELECT dolt_connect_branch('feat');" "cannot connect_branch inside an active transaction" "$DB"
run_test "connect_inside_txn_rejected_leaves_main" \
  "SELECT active_branch(); SELECT v FROM t WHERE id=1;" \
  $'main\nmain' "$DB"

setup_db "$DB"
run_test_error_match "connect_inside_savepoint_rejected" \
  "SAVEPOINT sp; SELECT dolt_connect_branch('feat');" "cannot connect_branch inside an active transaction" "$DB"
run_test "connect_inside_savepoint_rejected_leaves_main" \
  "SELECT active_branch(); SELECT v FROM t WHERE id=1;" \
  $'main\nmain' "$DB"

# Issue #6092: dolt_connect_branch must adopt the target branch's rollback
# baseline so explicit ROLLBACK or autocommit constraint errors never overwrite
# the connected branch with the previous branch's catalog.
setup_db "$DB"
run_test "connect_then_rollback_keeps_feat_session" \
  "SELECT dolt_connect_branch('feat'); BEGIN; INSERT INTO t VALUES(99,'tmp'); ROLLBACK; SELECT active_branch(); SELECT id, v FROM t ORDER BY id;" \
  $'0\nfeat\n1|feat\n2|feat2' "$DB"
run_test "connect_then_rollback_keeps_feat_disk" \
  "SELECT id, v FROM t ORDER BY id;" \
  $'1|feat\n2|feat2' "$DB/feat"

setup_db "$DB"
run_test_error_match "connect_then_pk_err_errors" \
  "SELECT dolt_connect_branch('feat'); INSERT INTO t VALUES(1,'dup');" "UNIQUE constraint failed" "$DB"
run_test "connect_then_pk_err_keeps_feat_disk" \
  "SELECT id, v FROM t ORDER BY id;" \
  $'1|feat\n2|feat2' "$DB/feat"

setup_db "$DB"
run_test "connect_with_uncommitted_writes_switches" \
  "INSERT INTO t VALUES(99,'dirty'); SELECT dolt_connect_branch('feat'); SELECT count(*) FROM t WHERE id=99; SELECT v FROM t WHERE id=1;" \
  $'0\n0\nfeat' "$DB"
run_test "connect_with_uncommitted_writes_preserves_origin" \
  "SELECT v FROM t WHERE id=99;" "dirty" "$DB"

setup_db "$DB"
res=$(dltest_run_sql "SELECT dolt_connect_branch('feat'); INSERT INTO t VALUES(3,'feat3'); SELECT dolt_commit('-A','-m','c2');" "$DB" bail)
dltest_assert_equal "commit_after_connect_rc_line" "$(echo "$res" | sed -n 1p)" "0"
dltest_assert_match "commit_after_connect_hash_line" "$(echo "$res" | sed -n 2p)" "^[0-9a-f]{40}$"
run_test "commit_after_connect_persists_on_feat" "SELECT count(*) FROM t;" "3" "$DB/feat"
run_test "commit_after_connect_leaves_main_unchanged" "SELECT count(*) FROM t;" "1" "$DB"

setup_db "$DB"
run_test_error_match "connect_then_delete_current_branch_errors" \
  "SELECT dolt_connect_branch('feat'); SELECT dolt_branch('-d','feat');" "cannot delete" "$DB"

setup_db "$DB"
"$DOLTLITE" "$DB" "SELECT dolt_connect_branch('feat'); INSERT INTO t VALUES(3,'unstaged');" >/dev/null
run_test "reconnect_preserves_unstaged_state" \
  "SELECT dolt_connect_branch('feat'); SELECT staged FROM dolt_status WHERE table_name='t';" \
  $'0\n0' "$DB"

setup_db "$DB"
run_test_error_match "connect_inside_insert_values_rejected" \
  "INSERT INTO t VALUES(10, dolt_connect_branch('feat'));" \
  "cannot connect_branch while a write statement is active" "$DB"
run_test_error_match "connect_inside_insert_select_rejected" \
  "INSERT INTO t SELECT 10, dolt_connect_branch('feat');" \
  "cannot connect_branch while a write statement is active" "$DB"
run_test "connect_inside_dml_leaves_branch_and_table_intact" \
  "SELECT active_branch(); SELECT id, v FROM t ORDER BY id;" \
  $'main\n1|main' "$DB"

setup_db "$DB"
run_test_error_match "connect_attached_branch_rejected" \
  "ATTACH '$DB/feat' AS f; SELECT dolt_connect_branch('feat');" \
  "branch 'feat' is attached in this connection" "$DB"
run_test "connect_after_detach_succeeds" "
ATTACH '$DB/feat' AS f;
SELECT dolt_connect_branch('main');
SELECT active_branch();
SELECT v FROM t WHERE id=1;
SELECT v FROM f.t WHERE id=1;
DETACH f;
SELECT dolt_connect_branch('feat');
SELECT active_branch();
SELECT v FROM t WHERE id=1;
" $'0\nmain\nmain\nfeat\n0\nfeat\nfeat' "$DB"
res=$(dltest_run_sql "
ATTACH '$DB/feat' AS f;
SELECT dolt_connect_branch('feat');
SELECT active_branch();
SELECT v FROM t WHERE id=1;
DETACH f;
SELECT dolt_connect_branch('feat');
SELECT active_branch();
" "$DB")
dltest_assert_match "connect_attached_branch_leaves_main_and_recovers_after_detach_err" \
  "$res" "branch 'feat' is attached in this connection"
dltest_assert_equal "connect_attached_branch_leaves_main_and_recovers_after_detach_out" \
  "$(printf '%s\n' "$res" | grep -v "branch 'feat' is attached in this connection")" $'main\nmain\n0\nfeat'

rm -f "$DB"

dltest_finish
