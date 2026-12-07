#!/bin/bash
DLTEST_STRIP_CR=1
. "$(dirname "$0")/lib/doltlite_test_common.sh"
DOLTLITE="${1:-./doltlite}"
PASS=0; FAIL=0; ERRORS=""

run_sql() {
  dltest_run_sql "$1" "$2"
}



echo "=== Doltlite Rebase Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_rebase.db"; rm -f "$DB"
cat <<'SQL' | "$DOLTLITE" "$DB" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'f1');
INSERT INTO t VALUES (3, 3);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'f2');
INSERT INTO t VALUES (4, 4);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'f3');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (10, 10);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'm');
SELECT dolt_checkout('feat');
SQL

run_test_error_match "invalid_plan_write_errors" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i', 'main');
   UPDATE dolt_rebase SET action = 'oops' WHERE commit_message = 'f1';" \
  "CHECK constraint failed" \
  "$DB"
run_test "invalid_plan_branch_preserved" \
  "SELECT active_branch();" \
  "main" \
  "$DB"
run_test "invalid_plan_table_preserved" \
  "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='dolt_rebase';" \
  "0" \
  "$DB"
run_test "invalid_plan_working_table_preserved" \
  "SELECT count(*) FROM dolt_rebase;" \
  "3" \
  "$DB/dolt_rebase_feat"
run_test "invalid_plan_abort_works" \
  "SELECT dolt_rebase('--abort');" \
  "Interactive rebase aborted" \
  "$DB"
run_test "invalid_plan_abort_restores_branch" \
  "SELECT active_branch();" \
  "main" \
  "$DB"

DB2="$DLTEST_TMPDIR/test_rebase2.db"; rm -f "$DB2"
cat <<'SQL' | "$DOLTLITE" "$DB2" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'init');
SQL

run_test_error_match "start_failure_errors" \
  "SELECT dolt_rebase('-i', 'main');" \
  "didn't identify any commits!" \
  "$DB2"
run_test "start_failure_restores_branch" \
  "SELECT active_branch();" \
  "main" \
  "$DB2"
run_test "start_failure_temp_branch_removed" \
  "SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "0" \
  "$DB2"

# Interactive rebase mirrors onto the reopen branch. It only refuses a dirty
# *current* branch, so uncommitted work on the other used to be destroyed.
seed_dirty_main() {
  rm -f "$1"
  cat <<'SQL' | "$DOLTLITE" "$1" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'one');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(10,'f1');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','f1');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2,'m1');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','m1');
INSERT INTO t VALUES(99,'row99');
SQL
}

DB3="$DLTEST_TMPDIR/test_rebase_dirty.db"
seed_dirty_main "$DB3"
run_test_error_match "amend_during_rebase_refused" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   SELECT dolt_commit('--amend','-m','oops');
   SELECT dolt_rebase('--abort');" \
  "you are in the middle of a rebase -- cannot amend" \
  "$DB3"

seed_dirty_main "$DB3"
run_test "interactive_rebase_keeps_other_branch_uncommitted_work" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   SELECT dolt_rebase('--continue');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';" \
  "0
interactive rebase started on branch dolt_rebase_feat; adjust the rebase plan in the dolt_rebase table, then continue rebasing by calling dolt_rebase('--continue')
Successfully rebased and updated refs/heads/feat
0
1" \
  "$DB3"

seed_dirty_main "$DB3"
run_test_match "interactive_rebase_abort_keeps_other_branch_uncommitted_work" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   SELECT dolt_rebase('--abort');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';" \
  "^1$" \
  "$DB3"

seed_dirty_main "$DB3"
run_test_match "checkout_roundtrip_keeps_uncommitted_work" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';" \
  "^1$" \
  "$DB3"

seed_dirty_main "$DB3"
run_test_match "noninteractive_rebase_keeps_other_branch_uncommitted_work" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('main');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';" \
  "^1$" \
  "$DB3"

# Dirty main: no mirror meant --abort said "no rebase" and left dolt_rebase_feat.
seed_dirty_main "$DB3"
run_test_match "interactive_rebase_dirty_main_starts" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB3"
run_test "interactive_rebase_abort_after_reopen_dirty_main" \
  "SELECT dolt_rebase('--abort');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Interactive rebase aborted
0
1
0" \
  "$DB3"

seed_dirty_main "$DB3"
run_test_match "interactive_rebase_dirty_main_starts_for_continue" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB3"
run_test "interactive_rebase_continue_after_reopen_dirty_main" \
  "SELECT dolt_rebase('--continue');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Successfully rebased and updated refs/heads/feat
0
1
0" \
  "$DB3"

# --continue claims first (drops META_MIRROR). An all-drop plan never moves HEAD
# and used to remirror the dirty default.
seed_dirty_main "$DB3"
run_test_match "interactive_rebase_dirty_main_starts_for_cas_drop" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   UPDATE dolt_rebase SET action='drop';" \
  "interactive rebase started" \
  "$DB3"
"$DOLTLITE" "$DB3/feat" >/dev/null 2>&1 <<'SQL'
INSERT INTO t VALUES(123,'peer');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','move feat');
SQL
run_test "interactive_rebase_continue_cas_keeps_dirty_main" \
  "SELECT dolt_rebase('--continue');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Error near line 1: rebase aborted due to changes in branch feat
0
1
1" \
  "$DB3"
run_test "interactive_rebase_abort_after_cas_keeps_dirty_main" \
  "SELECT dolt_rebase('--abort');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Interactive rebase aborted
0
1
0" \
  "$DB3"

seed_dirty_main "$DB3"
run_test_match "interactive_rebase_dirty_main_starts_for_cas_pick" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB3"
"$DOLTLITE" "$DB3/feat" >/dev/null 2>&1 <<'SQL'
INSERT INTO t VALUES(124,'peer2');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','move feat again');
SQL
run_test "interactive_rebase_continue_cas_pick_keeps_dirty_main" \
  "SELECT dolt_rebase('--continue');
   SELECT dolt_checkout('main');
   SELECT count(*) FROM t WHERE v='row99';
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Error near line 1: rebase aborted due to changes in branch feat
0
1
1" \
  "$DB3"

# Onto a non-default upstream used to stamp that tip as the default workingCommit.
seed_onto_other() {
  rm -f "$1"
  cat <<'SQL' | "$DOLTLITE" "$1" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');
SELECT dolt_checkout('-b','other');
INSERT INTO t VALUES(2,'other');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','other');
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(3,'feat');
SELECT dolt_add('-A'); SELECT dolt_commit('-m','feat');
SQL
}

DB_OTHER_CONT="$DLTEST_TMPDIR/test_rebase_other_continue.db"
seed_onto_other "$DB_OTHER_CONT"
run_test_match "interactive_rebase_onto_other_starts" \
  "SELECT dolt_rebase('-i','other');" \
  "interactive rebase started" \
  "$DB_OTHER_CONT/feat"
run_test "interactive_rebase_continue_after_reopen_onto_other" \
  "SELECT dolt_rebase('--continue');
   SELECT active_branch();
   SELECT group_concat(v, ',') FROM t;
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';
   SELECT dolt_checkout('main');
   SELECT group_concat(v, ',') FROM t;" \
  "Successfully rebased and updated refs/heads/feat
feat
base,other,feat
0
0
base" \
  "$DB_OTHER_CONT"

DB_OTHER_ABORT="$DLTEST_TMPDIR/test_rebase_other_abort.db"
seed_onto_other "$DB_OTHER_ABORT"
run_test_match "interactive_rebase_onto_other_starts_for_abort" \
  "SELECT dolt_rebase('-i','other');" \
  "interactive rebase started" \
  "$DB_OTHER_ABORT/feat"
run_test "interactive_rebase_abort_after_reopen_onto_other" \
  "SELECT dolt_rebase('--abort');
   SELECT active_branch();
   SELECT group_concat(v, ',') FROM t;
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';
   SELECT dolt_checkout('main');
   SELECT group_concat(v, ',') FROM t;" \
  "Interactive rebase aborted
feat
base,feat
0
0
base" \
  "$DB_OTHER_ABORT"

DB4="$DLTEST_TMPDIR/test_rebase_verb.db"
seed_verb_repo() {
  rm -f "$1"
  cat <<'SQL' | "$DOLTLITE" "$1" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2,2);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','f1');
SELECT dolt_checkout('main');
SQL
}

seed_verb_repo "$DB4"
run_test_error_match "unknown_plan_action_rejected_on_write" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   UPDATE dolt_rebase SET action='oops';
   SELECT dolt_rebase('--continue');" \
  'CHECK constraint failed' \
  "$DB4"

seed_verb_repo "$DB4"
run_test_error_output_match "unknown_plan_action_stays_resumable" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   UPDATE dolt_rebase SET action='oops';
   UPDATE dolt_rebase SET action='pick';
   SELECT dolt_rebase('--continue');" \
  "Successfully rebased and updated refs/heads/feat" \
  "$DB4" 'CHECK\ constraint\ failed'

BRANCH63=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
BRANCH64=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb

seed_rebase_name_repo() {
  rm -f "$1"
  "$DOLTLITE" "$1" >/dev/null 2>&1 <<SQL
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');
SELECT dolt_checkout('-b','$2');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','feature');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','main');
SQL
}

DB5="$DLTEST_TMPDIR/test_rebase_name_continue.db"
seed_rebase_name_repo "$DB5" "$BRANCH63"
run_test_match "rebase_63_byte_branch_starts" \
  "SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB5/$BRANCH63"
run_test "rebase_63_byte_branch_continues_after_reopen" \
  "SELECT dolt_rebase('--continue');
   SELECT active_branch();
   SELECT group_concat(id, ',') FROM t;" \
  "Successfully rebased and updated refs/heads/$BRANCH63
$BRANCH63
1,2,3" \
  "$DB5/dolt_rebase_$BRANCH63"

DB5_SHORT="$DLTEST_TMPDIR/test_rebase_short_continue.db"
seed_rebase_name_repo "$DB5_SHORT" "feat"
run_test_match "rebase_short_branch_starts" \
  "SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB5_SHORT/feat"
run_test "rebase_short_branch_continues_after_reopen" \
  "SELECT dolt_rebase('--continue');
   SELECT active_branch();
   SELECT group_concat(id, ',') FROM t;
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Successfully rebased and updated refs/heads/feat
feat
1,2,3
0" \
  "$DB5_SHORT/dolt_rebase_feat"

# Reopen of the default DB used to see the mirrored plan then CAS-fail.
DB5_DEFAULT="$DLTEST_TMPDIR/test_rebase_default_continue.db"
seed_rebase_name_repo "$DB5_DEFAULT" "feat"
run_test_match "rebase_default_reopen_starts" \
  "SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB5_DEFAULT/feat"
run_test "rebase_default_reopen_continues" \
  "SELECT dolt_rebase('--continue');
   SELECT active_branch();
   SELECT group_concat(id, ',') FROM t;
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Successfully rebased and updated refs/heads/feat
feat
1,2,3
0" \
  "$DB5_DEFAULT"

DB5_ORIG="$DLTEST_TMPDIR/test_rebase_orig_continue.db"
seed_rebase_name_repo "$DB5_ORIG" "feat"
run_test_match "rebase_orig_reopen_starts" \
  "SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB5_ORIG/feat"
run_test "rebase_orig_reopen_continues" \
  "SELECT dolt_rebase('--continue');
   SELECT active_branch();
   SELECT group_concat(id, ',') FROM t;
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Successfully rebased and updated refs/heads/feat
feat
1,2,3
0" \
  "$DB5_ORIG/feat"

DB5_DEFAULT_ABORT="$DLTEST_TMPDIR/test_rebase_default_abort.db"
seed_rebase_name_repo "$DB5_DEFAULT_ABORT" "feat"
run_test_match "rebase_default_reopen_starts_for_abort" \
  "SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB5_DEFAULT_ABORT/feat"
run_test "rebase_default_reopen_aborts" \
  "SELECT dolt_rebase('--abort');
   SELECT active_branch();
   SELECT group_concat(id, ',') FROM t;
   SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';" \
  "Interactive rebase aborted
feat
1,2
0" \
  "$DB5_DEFAULT_ABORT"

DB6="$DLTEST_TMPDIR/test_rebase_name_abort.db"
seed_rebase_name_repo "$DB6" "$BRANCH63"
run_test_match "rebase_63_byte_branch_starts_for_abort" \
  "SELECT dolt_rebase('-i','main');" \
  "interactive rebase started" \
  "$DB6/$BRANCH63"
run_test "rebase_63_byte_branch_aborts_after_reopen" \
  "SELECT dolt_rebase('--abort');
   SELECT active_branch();
   SELECT group_concat(id, ',') FROM t;" \
  "Interactive rebase aborted
$BRANCH63
1,2" \
  "$DB6"

DB7="$DLTEST_TMPDIR/test_rebase_name_reject.db"
seed_rebase_name_repo "$DB7" "$BRANCH64"
run_test_error_match "rebase_64_byte_branch_rejected" \
  "SELECT dolt_rebase('-i','main');" \
  "current branch name exceeds the 63-byte persisted-state limit" \
  "$DB7/$BRANCH64"
run_test "rebase_64_byte_branch_rejection_is_atomic" \
  "SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_$BRANCH64';
   SELECT count(*) FROM sqlite_master WHERE name='dolt_rebase';" \
  "0
0" \
  "$DB7"

DB8="$DLTEST_TMPDIR/test_rebase_return_name.db"
seed_rebase_return_repo() {
  rm -f "$1"
  "$DOLTLITE" "$1" >/dev/null 2>&1 <<SQL
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','init');
SELECT dolt_checkout('-b','feat');
INSERT INTO t VALUES(2);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','feature');
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b','$2');
INSERT INTO t VALUES(3);
SELECT dolt_add('-A'); SELECT dolt_commit('-m','upstream');
SELECT dolt_default_branch('$2');
SQL
}

seed_rebase_return_repo "$DB8" "$BRANCH63"
run_test_match "rebase_63_byte_default_branch_starts" \
  "SELECT dolt_rebase('-i','$BRANCH63');" \
  "interactive rebase started" \
  "$DB8/feat"
run_test "rebase_63_byte_default_branch_aborts_after_reopen" \
  "SELECT dolt_rebase('--abort'); SELECT active_branch();" \
  "Interactive rebase aborted
feat" \
  "$DB8"

seed_rebase_return_repo "$DB8" "$BRANCH64"
run_test_error_match "rebase_64_byte_default_branch_rejected" \
  "SELECT dolt_rebase('-i','$BRANCH64');" \
  "default branch name exceeds the 63-byte persisted-state limit" \
  "$DB8/feat"
run_test "rebase_64_byte_default_branch_rejection_is_atomic" \
  "SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat';
   SELECT count(*) FROM sqlite_master WHERE name='dolt_rebase';" \
  "0
0" \
  "$DB8"

# --continue must detect FK orphans in every enclosing txn shape.
seed_fk_conflict_repo() {
  local d="$1"
  rm -f "$d"
  cat <<'SQL' | "$DOLTLITE" "$d" >/dev/null 2>&1
CREATE TABLE parent(id INTEGER PRIMARY KEY);
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INT REFERENCES parent(id));
INSERT INTO parent VALUES(1);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
DELETE FROM parent WHERE id=1;
SELECT dolt_commit('-am','main deletes parent');
SELECT dolt_checkout('feat');
INSERT INTO child VALUES(1,1);
SELECT dolt_commit('-am','feat adds child');
SQL
}

DB9="$DLTEST_TMPDIR/test_rebase_fk_txn.db"
seed_fk_conflict_repo "$DB9"
run_test_error_match "continue_in_txn_detects_fk_violation" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   UPDATE dolt_rebase SET action='pick';
   BEGIN;
   SELECT dolt_rebase('--continue');
   COMMIT;" \
  "data conflict detected while rebasing commit" \
  "$DB9"
run_test "continue_in_txn_no_orphans" \
  "SELECT count(*) FROM pragma_foreign_key_check;
   SELECT message FROM dolt_log('feat') LIMIT 1;" \
  "0
feat adds child" \
  "$DB9"

seed_fk_conflict_repo "$DB9"
run_test_error_match "continue_in_savepoint_detects_fk_violation" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   UPDATE dolt_rebase SET action='pick';
   SAVEPOINT s1;
   SELECT dolt_rebase('--continue');" \
  "data conflicts from rebase" \
  "$DB9"
run_test "continue_in_savepoint_no_orphans" \
  "SELECT count(*) FROM pragma_foreign_key_check;
   SELECT message FROM dolt_log('feat') LIMIT 1;" \
  "0
feat adds child" \
  "$DB9"

# Linear rebase used the commit message to pick revert vs cherry-pick.
DB10="$DLTEST_TMPDIR/test_rebase_revert_msg.db"; rm -f "$DB10"
cat <<'SQL' | "$DOLTLITE" "$DB10" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE INDEX t_v ON t(v);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','base');
SELECT dolt_checkout('-b','feat');
DROP INDEX t_v;
SELECT dolt_commit('-A','-m','Revert leftover');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','main row');
SELECT dolt_checkout('feat');
SQL
TX_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('main');
SELECT 'TX|' || (SELECT count(*) FROM sqlite_master WHERE type='index' AND name='t_v') || '|' || (SELECT count(*) FROM t);" | "$DOLTLITE" "$DB10" 2>&1)
if echo "$TX_OUT" | grep -q "Successfully rebased"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_revert_msg_ok\n  expected Successfully rebased\n  got: $TX_OUT"
fi
TX_LINE=$(echo "$TX_OUT" | grep '^TX|')
if [ "$TX_LINE" = "TX|0|2" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_revert_msg_result\n  expected: TX|0|2\n  got:      $TX_LINE"
fi
rm -f "$DB10"

# Successful linear rebase seals the enclosing BEGIN when it advances the ref.
DB11="$DLTEST_TMPDIR/test_rebase_txn_seal.db"; rm -f "$DB11"
cat <<'SQL' | "$DOLTLITE" "$DB11" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'f1');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (10, 10);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'm');
SELECT dolt_checkout('feat');
SQL
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
ROLLBACK;
SELECT 'TX|' || (SELECT count(*) FROM t) || '|' || (SELECT count(*) FROM dolt_status) || '|' || (SELECT active_branch());" | "$DOLTLITE" "$DB11" 2>&1)
TX_LINE=$(echo "$TX_OUT" | grep '^TX|')
if [ "$TX_LINE" = "TX|3|0|feat" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_in_txn_seals\n  expected: TX|3|0|feat\n  got:      $TX_LINE"
fi
if ! echo "$TX_OUT" | grep -q "cannot rollback - no transaction is active"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_in_txn_rollback_continues\n  expected the post-rebase ROLLBACK to find the transaction the rebase left open, as in Dolt"
fi
rm -f "$DB11"

# Conflicted linear rebase inside BEGIN pauses. Autocommit still aborts.
seed_rebase_data_conflict() {
  local d="$1"
  rm -f "$d"
  cat <<'SQL' | "$DOLTLITE" "$d" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1, 1);
SELECT dolt_commit('-Am','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2 WHERE id=1;
SELECT dolt_commit('-am','feat changes');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
SELECT dolt_commit('-am','main changes');
SELECT dolt_checkout('feat');
SQL
}

DB12="$DLTEST_TMPDIR/test_rebase_fail_txn.db"
seed_rebase_data_conflict "$DB12"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT 'AFTER|' || (SELECT active_branch()) || '|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM dolt_rebase) || '|' || (SELECT v FROM t WHERE id=1);
SELECT dolt_rebase('--continue');" | "$DOLTLITE" "$DB12" 2>&1)
if echo "$TX_OUT" | grep -q 'data conflict detected while rebasing'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_in_txn\n  expected data conflict detected\n  got: $TX_OUT"
fi
AFTER=$(echo "$TX_OUT" | grep '^AFTER|')
if [ "$AFTER" = "AFTER|dolt_rebase_feat|1|1|3" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_in_txn_pauses\n  expected: AFTER|dolt_rebase_feat|1|1|3\n  got:      $AFTER"
fi
if echo "$TX_OUT" | grep -q 'conflicts detected in tables t'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_in_txn_continue\n  expected conflicts detected in tables t\n  got: $TX_OUT"
fi
rm -f "$DB12"

DB12A="$DLTEST_TMPDIR/test_rebase_fail_ac.db"
seed_rebase_data_conflict "$DB12A"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('main');
SELECT 'AFTER|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT count(*) FROM dolt_conflicts);" | "$DOLTLITE" "$DB12A" 2>&1)
if echo "$TX_OUT" | grep -q 'conflict rebasing'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_autocommit\n  expected conflict rebasing\n  got: $TX_OUT"
fi
AFTER=$(echo "$TX_OUT" | grep '^AFTER|')
if [ "$AFTER" = "AFTER|feat|2|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_autocommit_restores\n  expected: AFTER|feat|2|0\n  got:      $AFTER"
fi
rm -f "$DB12A"

DB12B="$DLTEST_TMPDIR/test_rebase_fail_resolve.db"
seed_rebase_data_conflict "$DB12B"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_add('-A');
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1);
SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DB12B" 2>&1)
if echo "$TX_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_resolve_continues\n  got: $TX_OUT"
fi
DONE=$(echo "$TX_OUT" | grep '^DONE|')
if [ "$DONE" = "DONE|feat|2" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_resolve_value\n  expected: DONE|feat|2\n  got:      $DONE"
fi
if echo "$TX_OUT" | grep -q 'feat changes,main changes,init'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_resolve_log\n  got: $TX_OUT"
fi
rm -f "$DB12B"

DB12C="$DLTEST_TMPDIR/test_rebase_fail_ours.db"
seed_rebase_data_conflict "$DB12C"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_add('-A');
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1);
SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DB12C" 2>&1)
if echo "$TX_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_ours_continues\n  got: $TX_OUT"
fi
DONE=$(echo "$TX_OUT" | grep '^DONE|')
if [ "$DONE" = "DONE|feat|3" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_ours_value\n  expected: DONE|feat|3\n  got:      $DONE"
fi
LOG=$(echo "$TX_OUT" | grep '^main changes,init$')
if [ "$LOG" = "main changes,init" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_ours_drops_empty\n  got: $TX_OUT"
fi
rm -f "$DB12C"

DB12D="$DLTEST_TMPDIR/test_rebase_fail_unstaged.db"
seed_rebase_data_conflict "$DB12D"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_rebase('--continue');
SELECT 'STILL|' || (SELECT active_branch()) || '|' || (SELECT count(*) FROM dolt_rebase);" | "$DOLTLITE" "$DB12D" 2>&1)
if echo "$TX_OUT" | grep -q 'cannot continue a rebase with unstaged changes'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_unstaged\n  got: $TX_OUT"
fi
STILL=$(echo "$TX_OUT" | grep '^STILL|')
if [ "$STILL" = "STILL|dolt_rebase_feat|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_unstaged_keeps\n  expected: STILL|dolt_rebase_feat|1\n  got:      $STILL"
fi
rm -f "$DB12D"

DB12E="$DLTEST_TMPDIR/test_rebase_fail_abort.db"
seed_rebase_data_conflict "$DB12E"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_rebase('--abort');
SELECT 'AFTER|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat');" | "$DOLTLITE" "$DB12E" 2>&1)
if echo "$TX_OUT" | grep -q 'Interactive rebase aborted'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_abort\n  got: $TX_OUT"
fi
AFTER=$(echo "$TX_OUT" | grep '^AFTER|')
if [ "$AFTER" = "AFTER|feat|2|0|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_abort_restores\n  expected: AFTER|feat|2|0|0\n  got:      $AFTER"
fi
rm -f "$DB12E"

DB12F="$DLTEST_TMPDIR/test_rebase_fail_sp.db"
seed_rebase_data_conflict "$DB12F"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SAVEPOINT s;
SELECT dolt_rebase('main');
SELECT 'AFTER|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT count(*) FROM dolt_conflicts);" | "$DOLTLITE" "$DB12F" 2>&1)
if echo "$TX_OUT" | grep -q 'conflict rebasing'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_savepoint_aborts\n  got: $TX_OUT"
fi
AFTER=$(echo "$TX_OUT" | grep '^AFTER|')
if [ "$AFTER" = "AFTER|feat|2|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_conflict_savepoint_restores\n  expected: AFTER|feat|2|0\n  got:      $AFTER"
fi
rm -f "$DB12F"

# ROLLBACK drops the conflicts and any edits made after the pause, and
# keeps the plan. --continue then skips the conflicted commit.
DB12G="$DLTEST_TMPDIR/test_rebase_fail_rb.db"
seed_rebase_data_conflict "$DB12G"
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
UPDATE t SET v=9 WHERE id=1;
ROLLBACK;
SELECT 'POST|' || (SELECT active_branch()) || '|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM dolt_rebase) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT action || '|' || commit_message FROM dolt_rebase) || '|' || (SELECT count(*) FROM dolt_status);
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1);
SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DB12G" 2>&1)
if echo "$TX_OUT" | grep -q 'data conflict detected while rebasing'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_rollback_conflict\n  expected data conflict detected\n  got: $TX_OUT"
fi
POST=$(echo "$TX_OUT" | grep '^POST|')
if [ "$POST" = "POST|dolt_rebase_feat|0|1|3|pick|feat changes|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_rollback_keeps_plan\n  expected: POST|dolt_rebase_feat|0|1|3|pick|feat changes|0\n  got:      $POST\n  out: $TX_OUT"
fi
if echo "$TX_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_rollback_continue\n  got: $TX_OUT"
fi
DONE=$(echo "$TX_OUT" | grep '^DONE|')
if [ "$DONE" = "DONE|feat|3" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_rollback_continue_value\n  expected: DONE|feat|3\n  got:      $DONE"
fi
LOG=$(echo "$TX_OUT" | grep '^main changes,init$')
if [ "$LOG" = "main changes,init" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_rollback_continue_log\n  got: $TX_OUT"
fi
rm -f "$DB12G"

# The pause catalog has to survive a new connection. ROLLBACK, a failed
# COMMIT, and closing the paused transaction all used to save a working
# set whose chunks were still staged in that transaction.
reopen_paused_rebase() {
  local name="$1"
  local first="$2"
  local db="$DLTEST_TMPDIR/test_rebase_reopen_${name}.db"
  local tx ic plan fin log
  seed_rebase_data_conflict "$db"
  echo "$first" | "$DOLTLITE" "$db" >/dev/null 2>&1
  tx=$(echo "PRAGMA integrity_check;
SELECT dolt_checkout('dolt_rebase_feat');
SELECT 'PLAN|' || (SELECT count(*) FROM dolt_rebase) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT count(*) FROM dolt_conflicts);
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1);
SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$db" 2>&1)
  ic=$(echo "$tx" | grep -x 'ok')
  if [ "$ic" = "ok" ]; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: linear_rebase_${name}_reopen_integrity\n  got: $tx"
  fi
  plan=$(echo "$tx" | grep '^PLAN|')
  if [ "$plan" = "PLAN|1|3|0" ]; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: linear_rebase_${name}_reopen_plan\n  expected: PLAN|1|3|0\n  got:      $plan\n  out: $tx"
  fi
  if echo "$tx" | grep -q 'Successfully rebased and updated refs/heads/feat'; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: linear_rebase_${name}_reopen_continue\n  got: $tx"
  fi
  fin=$(echo "$tx" | grep '^DONE|')
  if [ "$fin" = "DONE|feat|3" ]; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: linear_rebase_${name}_reopen_value\n  expected: DONE|feat|3\n  got:      $fin"
  fi
  log=$(echo "$tx" | grep '^main changes,init$')
  if [ "$log" = "main changes,init" ]; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: linear_rebase_${name}_reopen_log\n  got: $tx"
  fi
  rm -f "$db"
}
reopen_paused_rebase rollback "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
ROLLBACK;"
reopen_paused_rebase close "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');"
reopen_paused_rebase commit "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
COMMIT;"
reopen_paused_rebase unstaged "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_rebase('--continue');"

# A conflicted interactive --continue inside BEGIN pauses on the working
# branch, and ROLLBACK leaves it there; both match Dolt with autocommit off.
DB13="$DLTEST_TMPDIR/test_rebase_iconflict_txn.db"; rm -f "$DB13"
cat <<'SQL' | "$DOLTLITE" "$DB13" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1, 1);
SELECT dolt_commit('-Am','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2 WHERE id=1;
SELECT dolt_commit('-am','feat changes');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
SELECT dolt_commit('-am','main changes');
SELECT dolt_checkout('feat');
SQL
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='pick';
SELECT dolt_rebase('--continue');
SELECT 'AFTER_CONT|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1);
ROLLBACK;
SELECT 'AFTER_RB|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT count(*) FROM dolt_status);" | "$DOLTLITE" "$DB13" 2>&1)
if echo "$TX_OUT" | grep -q 'data conflict detected while rebasing commit'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_conflict_in_txn\n  expected the rebase to pause on the data conflict\n  got: $TX_OUT"
fi
AFTER_CONT=$(echo "$TX_OUT" | grep '^AFTER_CONT|')
AFTER_RB=$(echo "$TX_OUT" | grep '^AFTER_RB|')
if [ "$AFTER_CONT" = "AFTER_CONT|dolt_rebase_feat|3" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_conflict_in_txn_pauses\n  expected: AFTER_CONT|dolt_rebase_feat|3\n  got:      $AFTER_CONT"
fi
if [ "$AFTER_RB" = "AFTER_RB|dolt_rebase_feat|3|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_conflict_in_txn_rollback\n  expected: AFTER_RB|dolt_rebase_feat|3|0\n  got:      $AFTER_RB"
fi
rm -f "$DB13"

# Same rollback, then --continue: the plan is still there and the
# conflicted pick is skipped.
DB13B="$DLTEST_TMPDIR/test_rebase_iconflict_rb.db"; rm -f "$DB13B"
cat <<'SQL' | "$DOLTLITE" "$DB13B" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1, 1);
SELECT dolt_commit('-Am','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2 WHERE id=1;
SELECT dolt_commit('-am','feat changes');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
SELECT dolt_commit('-am','main changes');
SELECT dolt_checkout('feat');
SQL
TX_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='pick';
SELECT dolt_rebase('--continue');
ROLLBACK;
SELECT 'POST|' || (SELECT active_branch()) || '|' || (SELECT count(*) FROM dolt_conflicts) || '|' || (SELECT count(*) FROM dolt_rebase) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT action || '|' || commit_message FROM dolt_rebase);
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || (SELECT active_branch()) || '|' || (SELECT v FROM t WHERE id=1);
SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DB13B" 2>&1)
if echo "$TX_OUT" | grep -q 'data conflict detected while rebasing commit'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_rollback_conflict\n  got: $TX_OUT"
fi
POST=$(echo "$TX_OUT" | grep '^POST|')
if [ "$POST" = "POST|dolt_rebase_feat|0|1|3|pick|feat changes" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_rollback_keeps_plan\n  expected: POST|dolt_rebase_feat|0|1|3|pick|feat changes\n  got:      $POST\n  out: $TX_OUT"
fi
if echo "$TX_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_rollback_continue\n  got: $TX_OUT"
fi
DONE=$(echo "$TX_OUT" | grep '^DONE|')
if [ "$DONE" = "DONE|feat|3" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_rollback_continue_value\n  expected: DONE|feat|3\n  got:      $DONE"
fi
LOG=$(echo "$TX_OUT" | grep '^main changes,init$')
if [ "$LOG" = "main changes,init" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: interactive_rebase_rollback_continue_log\n  got: $TX_OUT"
fi
rm -f "$DB13B"

DBE="$DLTEST_TMPDIR/test_rebase_empty_pick.db"; rm -f "$DBE"
cat <<'SQL' | "$DOLTLITE" "$DBE" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (2, 'same');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'feat_add_2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (2, 'same');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'main_add_2');
SELECT dolt_checkout('feat');
SELECT dolt_rebase('main');
SQL
run_test "empty_pick_dropped_log" \
  "SELECT dolt_checkout('feat');
   SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" \
  "0
main_add_2,base" \
  "$DBE"
run_test "empty_pick_not_duplicate_catalog" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_hashof_db('HEAD') = dolt_hashof_db('HEAD~1');" \
  "0
0" \
  "$DBE"
run_test "empty_pick_lands_on_onto" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_hashof('HEAD') = dolt_hashof('main');" \
  "0
1" \
  "$DBE"

DBE2="$DLTEST_TMPDIR/test_rebase_empty_then_real.db"; rm -f "$DBE2"
cat <<'SQL' | "$DOLTLITE" "$DBE2" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (2, 'same');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'feat_same');
INSERT INTO t VALUES (3, 'feat_only');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'feat_only');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (2, 'same');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'main_same');
SELECT dolt_checkout('feat');
SELECT dolt_rebase('main');
SQL
run_test "empty_then_real_log" \
  "SELECT dolt_checkout('feat');
   SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" \
  "0
feat_only,main_same,base" \
  "$DBE2"
run_test "empty_then_real_rows" \
  "SELECT dolt_checkout('feat');
   SELECT group_concat(id || ':' || v, ',') FROM t;" \
  "0
1:base,2:same,3:feat_only" \
  "$DBE2"

DBE3="$DLTEST_TMPDIR/test_rebase_interactive_empty.db"; rm -f "$DBE3"
cat <<'SQL' | "$DOLTLITE" "$DBE3" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (2, 'same');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'feat_add_2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (2, 'same');
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'main_add_2');
SELECT dolt_checkout('feat');
SQL
run_test "interactive_empty_pick_dropped_log" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('-i','main');
   SELECT dolt_rebase('--continue');
   SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" \
  "0
interactive rebase started on branch dolt_rebase_feat; adjust the rebase plan in the dolt_rebase table, then continue rebasing by calling dolt_rebase('--continue')
Successfully rebased and updated refs/heads/feat
main_add_2,base" \
  "$DBE3"

DB10="$DLTEST_TMPDIR/test_rebase_detector_error.db"; rm -f "$DB10"
cat <<'SQL' | "$DOLTLITE" "$DB10" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT CHECK(json_extract(v,'$.ok')));
INSERT INTO t VALUES(0,'{"ok":1}');
SELECT dolt_commit('-Am','base');
SELECT dolt_checkout('-b','feat');
PRAGMA ignore_check_constraints=ON;
INSERT INTO t VALUES(1,'not-json');
PRAGMA ignore_check_constraints=OFF;
SELECT dolt_commit('-am','bad row');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(2,'{"ok":2}');
SELECT dolt_commit('-am','main moves');
SELECT dolt_checkout('feat');
SQL
run_test_error_match "interactive_rebase_reports_detector_error" \
  "SELECT dolt_rebase('-i','main');
   SELECT dolt_rebase('--continue');" \
  "rebase failed — malformed JSON — branch restored to pre-rebase state" \
  "$DB10/feat"

# The side branch is reachable through the merge's second parent, so a
# reversed breadth-first walk replays B before A. B and C share a
# generation; whichever is older replays first, and both orders keep A
# before B and B before D.
DB11="$DLTEST_TMPDIR/test_rebase_merge_order.db"; rm -f "$DB11"
cat <<'SQL' | "$DOLTLITE" "$DB11" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'root');
SELECT dolt_commit('-Am','R');
UPDATE t SET v='A' WHERE id=1;
SELECT dolt_commit('-Am','A');
SELECT dolt_branch('side');
INSERT INTO t VALUES(2,'C');
SELECT dolt_commit('-Am','C');
SELECT dolt_checkout('side');
UPDATE t SET v='B' WHERE id=1;
SELECT dolt_commit('-Am','B');
INSERT INTO t VALUES(3,'D');
SELECT dolt_commit('-Am','D');
SELECT dolt_checkout('main');
SELECT dolt_merge('side');
SELECT dolt_branch('onto','main~3');
SELECT dolt_checkout('onto');
INSERT INTO t VALUES(4,'U');
SELECT dolt_commit('-Am','U');
SELECT dolt_checkout('main');
SQL
run_test "rebase_merge_parent_before_child" \
  "SELECT dolt_rebase('onto');" \
  "Successfully rebased and updated refs/heads/main" \
  "$DB11"
run_test "rebase_merge_parent_before_child_rows" \
  "SELECT group_concat(id || ':' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);" \
  "1:B,2:C,3:D,4:U" \
  "$DB11"
run_test_match "rebase_merge_parent_before_child_log" \
  "SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" \
  "^D,(B,C|C,B),A,U,R$" \
  "$DB11"

# The plan name is reserved. A user CREATE must not become a committable table.
DBU="$DLTEST_TMPDIR/test_rebase_user_plan_name.db"
rm -f "$DBU"
run_test_error_match "user_dolt_rebase_name_reserved" \
  "CREATE TABLE dolt_rebase(id INTEGER PRIMARY KEY);" \
  "table names beginning with dolt_ are reserved for internal use" \
  "$DBU"
run_test "user_dolt_rebase_not_in_status" \
  "SELECT count(*) FROM sqlite_master WHERE name='dolt_rebase';
   SELECT count(*) FROM dolt_status;" \
  "0
0" \
  "$DBU"

DBP="$DLTEST_TMPDIR/test_rebase_plan_leak.db"
rm -f "$DBP"
cat <<'SQL' | "$DOLTLITE" "$DBP" >/dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2,2);
SELECT dolt_commit('-am', 'main2');
SQL
START=$(cat <<'SQL' | "$DOLTLITE" "$DBP/feat" 2>&1
INSERT INTO t VALUES (10,10);
SELECT dolt_commit('-am', 'f1');
SELECT dolt_rebase('-i', 'main');
SQL
)
if echo "$START" | grep -q "interactive rebase started"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_plan_start\n  got: $START"
fi
run_test "rebase_plan_hidden_on_working_branch" \
  "SELECT count(*) FROM dolt_status WHERE table_name='dolt_rebase';
   SELECT count(*) FROM sqlite_master WHERE name='dolt_rebase';
   SELECT count(*) FROM dolt_rebase;" \
  "0
1
1" \
  "$DBP/dolt_rebase_feat"
run_test_error_match "rebase_plan_commit_all_is_clean" \
  "SELECT dolt_commit('-Am', 'should_not_commit_plan');" \
  "nothing to commit" \
  "$DBP/dolt_rebase_feat"
run_test "rebase_plan_main_has_no_plan" \
  "SELECT count(*) FROM sqlite_master WHERE type='table' AND name='dolt_rebase';
   SELECT count(*) FROM dolt_status;" \
  "0
0" \
  "$DBP"
run_test_error_match "rebase_plan_main_commit_all_is_clean" \
  "SELECT dolt_commit('-Am', 'main_commits_plan_table');" \
  "nothing to commit" \
  "$DBP"
run_test "rebase_plan_main_did_not_commit" \
  "SELECT count(*) FROM dolt_log WHERE message='main_commits_plan_table';" \
  "0" \
  "$DBP"
run_test "rebase_plan_add_stages_user_table_only" \
  "INSERT INTO t VALUES (11,11);
   SELECT table_name || '|' || staged || '|' || status FROM dolt_status ORDER BY 1;
   SELECT dolt_add('-A');
   SELECT table_name || '|' || staged || '|' || status FROM dolt_status ORDER BY 1;" \
  "t|0|modified
0
t|1|modified" \
  "$DBP/dolt_rebase_feat"
ROWC=$(echo "SELECT dolt_commit('-m', 'row11');" | "$DOLTLITE" "$DBP/dolt_rebase_feat" 2>&1)
if echo "$ROWC" | grep -q "Error"; then
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_plan_user_commit\n  got: $ROWC"
else
  PASS=$((PASS+1))
fi
run_test "rebase_plan_commit_omits_plan" \
  "SELECT count(*) FROM t WHERE pk=11;
   SELECT count(*) FROM dolt_rebase;
   SELECT count(*) FROM dolt_schema_diff('HEAD~1','HEAD')
     WHERE coalesce(to_table_name,'')='dolt_rebase'
        OR coalesce(from_table_name,'')='dolt_rebase';" \
  "1
1
0" \
  "$DBP/dolt_rebase_feat"
run_test_match "rebase_plan_continue_after_user_commit" \
  "SELECT dolt_rebase('--continue');" \
  "Successfully rebased and updated refs/heads/feat" \
  "$DBP"
run_test "rebase_plan_main_clean_after_continue" \
  "SELECT count(*) FROM sqlite_master WHERE name='dolt_rebase';
   SELECT count(*) FROM dolt_log WHERE message='main_commits_plan_table';
   SELECT count(*) FROM t WHERE pk=11;" \
  "0
0
0" \
  "$DBP"
run_test "rebase_plan_feat_has_row_not_plan" \
  "SELECT group_concat(pk, ',') FROM (SELECT pk FROM t ORDER BY pk);
   SELECT count(*) FROM sqlite_master WHERE name='dolt_rebase';
   SELECT count(*) FROM dolt_log WHERE message='row11';" \
  "1,2,10,11
0
1" \
  "$DBP/feat"

# --empty=keep records a replay whose tree matches its new parent.
# The default, and --empty=drop, omit that commit.
DBEK="$DLTEST_TMPDIR/test_rebase_empty_keep.db"; rm -f "$DBEK"
cat <<'SQL' | "$DOLTLITE" "$DBEK" >/dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'main2');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'f_dup_of_main2');
INSERT INTO t VALUES (3, 3);
SELECT dolt_commit('-am', 'f2');
SQL
run_test "rebase_empty_keep_log" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('--empty', 'keep', 'main');
   SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" \
  "0
Successfully rebased and updated refs/heads/feat
f2,f_dup_of_main2,main2,base" \
  "$DBEK"
run_test "rebase_empty_keep_rows" \
  "SELECT dolt_checkout('feat');
   SELECT group_concat(pk || ':' || v, ',') FROM (SELECT pk, v FROM t ORDER BY pk);" \
  "0
1:1,2:2,3:3" \
  "$DBEK"
run_test "rebase_empty_keep_same_tree" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_hashof_db('HEAD~1') = dolt_hashof_db('HEAD~2');" \
  "0
1" \
  "$DBEK"

DBED="$DLTEST_TMPDIR/test_rebase_empty_drop.db"; rm -f "$DBED"
cat <<'SQL' | "$DOLTLITE" "$DBED" >/dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'main2');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'f_dup_of_main2');
INSERT INTO t VALUES (3, 3);
SELECT dolt_commit('-am', 'f2');
SQL
run_test "rebase_empty_drop_log" \
  "SELECT dolt_checkout('feat');
   SELECT dolt_rebase('--empty=drop', 'main');
   SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" \
  "0
Successfully rebased and updated refs/heads/feat
f2,main2,base" \
  "$DBED"
run_test_error_match "rebase_empty_bad_value" \
  "SELECT dolt_rebase('--empty', 'sideways', 'main');" \
  "invalid value for --empty" \
  "$DBED"

DBEI="$DLTEST_TMPDIR/test_rebase_empty_interactive.db"; rm -f "$DBEI"
cat <<'SQL' | "$DOLTLITE" "$DBEI" >/dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'main2');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'f_dup_of_main2');
INSERT INTO t VALUES (3, 3);
SELECT dolt_commit('-am', 'f2');
SELECT dolt_rebase('-i', '--empty=keep', 'main');
SQL
run_test "rebase_empty_interactive_keep_log" \
  "SELECT dolt_rebase('--continue');
   SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" \
  "Successfully rebased and updated refs/heads/feat
f2,f_dup_of_main2,main2,base" \
  "$DBEI/dolt_rebase_feat"

# A pause on constraint violations holds no conflicts, so COMMIT makes it
# durable: a later connection on the working branch resolves and continues,
# and the paused squash still amends the commit before it.
DBCV="$DLTEST_TMPDIR/test_rebase_cv_pause_durable.db"; rm -f "$DBCV"
cat <<'SQL' | "$DOLTLITE" "$DBCV" >/dev/null 2>&1
PRAGMA foreign_keys=ON;
CREATE TABLE p(id INT PRIMARY KEY);
CREATE TABLE c(id INT PRIMARY KEY, pid INT REFERENCES p(id));
INSERT INTO p VALUES(1),(2);
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
DELETE FROM p WHERE id=2;
SELECT dolt_commit('-am','main_del_parent');
SELECT dolt_checkout('feat');
INSERT INTO c VALUES(1,1);
SELECT dolt_commit('-am','f_child_of_1');
INSERT INTO c VALUES(2,2);
SELECT dolt_commit('-am','f_child_of_2');
SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='squash' WHERE commit_message='f_child_of_2';
SELECT dolt_rebase('--continue');
COMMIT;
SQL
run_test "rebase_cv_pause_survives_commit" \
  "SELECT count(*) FROM dolt_rebase;
   SELECT count(*) FROM dolt_constraint_violations_c;" \
  "1
1" \
  "$DBCV/dolt_rebase_feat"
run_test "rebase_cv_pause_continues_after_reopen" \
  "UPDATE c SET pid=1 WHERE id=2;
   DELETE FROM dolt_constraint_violations_c;
   SELECT dolt_add('.');
   SELECT dolt_rebase('--continue');
   SELECT active_branch();" \
  "0
Successfully rebased and updated refs/heads/feat
feat" \
  "$DBCV/dolt_rebase_feat"
run_test "rebase_cv_pause_squash_amended" \
  "SELECT group_concat(replace(message, char(10), '/'), ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
   SELECT group_concat(id||'='||pid) FROM c;" \
  "f_child_of_1//f_child_of_2,main_del_parent,base
1=1,2=1" \
  "$DBCV/feat"

# edit applies the commit, pauses, allows --amend, then --continue finishes.
seed_edit_repo() {
  rm -f "$1"
  cat <<'SQL' | "$DOLTLITE" "$1" >/dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1,1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2,2);
SELECT dolt_commit('-am', 'main2');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (10,10);
SELECT dolt_commit('-am', 'f1');
INSERT INTO t VALUES (11,11);
SELECT dolt_commit('-am', 'f2');
SQL
}

DBEDIT="$DLTEST_TMPDIR/test_rebase_edit.db"
seed_edit_repo "$DBEDIT"
EDIT_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT 'HASH|' || commit_hash FROM dolt_rebase WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
SELECT 'MID|' || active_branch() || '|' || (SELECT v FROM t WHERE pk=10) || '|' || (SELECT count(*) FROM dolt_rebase);
UPDATE t SET v=111 WHERE pk=10;
SELECT dolt_add('.');
SELECT dolt_commit('--amend','-m','f1 edited');
SELECT dolt_rebase('--continue');
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || v FROM t WHERE pk=10;" | "$DOLTLITE" "$DBEDIT" 2>&1)
EDIT_HASH=$(echo "$EDIT_OUT" | sed -n 's/^HASH|//p')
if [ -n "$EDIT_HASH" ] && echo "$EDIT_OUT" | grep -q "edit action paused at commit ${EDIT_HASH} (f1)."; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_pauses\n  expected pause at ${EDIT_HASH} (f1)\n  got: $EDIT_OUT"
fi
if echo "$EDIT_OUT" | grep -q "You can now modify the working directory and stage changes. When ready, continue the rebase by calling dolt_rebase('--continue')"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_pause_message\n  got: $EDIT_OUT"
fi
EDIT_MID=$(echo "$EDIT_OUT" | grep '^MID|')
if [ "$EDIT_MID" = "MID|dolt_rebase_feat|10|1" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_pause_state\n  expected: MID|dolt_rebase_feat|10|1\n  got:      $EDIT_MID\n  full: $EDIT_OUT"
fi
if echo "$EDIT_OUT" | grep -q "cannot amend"; then
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_amend_allowed\n  got: $EDIT_OUT"
else
  PASS=$((PASS+1))
fi
EDIT_LOG=$(echo "$EDIT_OUT" | grep '^LOG|')
EDIT_ROW=$(echo "$EDIT_OUT" | grep '^ROW|')
if [ "$EDIT_LOG" = "LOG|f2,f1 edited,main2,base" ] && [ "$EDIT_ROW" = "ROW|111" ] \
   && echo "$EDIT_OUT" | grep -q "Successfully rebased and updated refs/heads/feat"; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_amends_and_finishes\n  log: $EDIT_LOG\n  row: $EDIT_ROW\n  full: $EDIT_OUT"
fi
run_test "rebase_edit_survives_reopen" \
  "SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
   SELECT v FROM t WHERE pk=10;" \
  "f2,f1 edited,main2,base
111" \
  "$DBEDIT/feat"

DBEDIT2="$DLTEST_TMPDIR/test_rebase_edit_plain.db"
seed_edit_repo "$DBEDIT2"
EDIT2_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
SELECT dolt_rebase('--continue');
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || v FROM t WHERE pk=10;" | "$DOLTLITE" "$DBEDIT2" 2>&1)
EDIT2_LOG=$(echo "$EDIT2_OUT" | grep '^LOG|')
EDIT2_ROW=$(echo "$EDIT2_OUT" | grep '^ROW|')
if echo "$EDIT2_OUT" | grep -q "edit action paused at commit" \
   && [ "$EDIT2_LOG" = "LOG|f2,f1,main2,base" ] && [ "$EDIT2_ROW" = "ROW|10" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_without_amend\n  log: $EDIT2_LOG\n  row: $EDIT2_ROW\n  full: $EDIT2_OUT"
fi

DBEDIT3="$DLTEST_TMPDIR/test_rebase_edit_abort.db"
seed_edit_repo "$DBEDIT3"
EDIT3_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
SELECT dolt_rebase('--abort');
SELECT 'END|' || active_branch() || '|' || (SELECT group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%') || '|' || (SELECT v FROM t WHERE pk=10) || '|' || (SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat');" | "$DOLTLITE" "$DBEDIT3" 2>&1)
EDIT3_END=$(echo "$EDIT3_OUT" | grep '^END|')
if echo "$EDIT3_OUT" | grep -q "Interactive rebase aborted" \
   && [ "$EDIT3_END" = "END|feat|f2,f1,base|10|0" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_abort\n  end: $EDIT3_END\n  full: $EDIT3_OUT"
fi

DBEDIT4="$DLTEST_TMPDIR/test_rebase_edit_later.db"
seed_edit_repo "$DBEDIT4"
EDIT4_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f2';
SELECT dolt_rebase('--continue');
SELECT 'MID|' || active_branch() || '|' || (SELECT count(*) FROM dolt_rebase) || '|' || (SELECT v FROM t WHERE pk=11);
SELECT dolt_rebase('--continue');
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DBEDIT4" 2>&1)
EDIT4_MID=$(echo "$EDIT4_OUT" | grep '^MID|')
EDIT4_LOG=$(echo "$EDIT4_OUT" | grep '^LOG|')
if echo "$EDIT4_OUT" | grep -q "edit action paused at commit" \
   && echo "$EDIT4_OUT" | grep -q "(f2)." \
   && [ "$EDIT4_MID" = "MID|dolt_rebase_feat|0|11" ] \
   && [ "$EDIT4_LOG" = "LOG|f2,f1,main2,base" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_later_in_plan\n  mid: $EDIT4_MID\n  log: $EDIT4_LOG\n  full: $EDIT4_OUT"
fi

# A later edit still pauses after an earlier step's conflict is resolved.
DBEDIT6="$DLTEST_TMPDIR/test_rebase_edit_after_conflict.db"
rm -f "$DBEDIT6"
cat <<'SQL' | "$DOLTLITE" "$DBEDIT6" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1, 1);
SELECT dolt_commit('-Am','init');
SELECT dolt_checkout('-b','feat');
UPDATE t SET v=2 WHERE id=1;
SELECT dolt_commit('-am','c1');
INSERT INTO t VALUES(2, 20);
SELECT dolt_commit('-am','c2');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
SELECT dolt_commit('-am','main changes');
SQL
EDIT6_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='c2';
SELECT dolt_rebase('--continue');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_add('-A');
SELECT dolt_rebase('--continue');
SELECT 'MID|' || active_branch() || '|' || (SELECT count(*) FROM dolt_rebase) || '|' || (SELECT v FROM t WHERE id=1) || '|' || (SELECT v FROM t WHERE id=2);
SELECT dolt_rebase('--continue');
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DBEDIT6" 2>&1)
EDIT6_MID=$(echo "$EDIT6_OUT" | grep '^MID|')
EDIT6_LOG=$(echo "$EDIT6_OUT" | grep '^LOG|')
if echo "$EDIT6_OUT" | grep -q 'data conflict detected while rebasing commit' \
   && echo "$EDIT6_OUT" | grep -q 'edit action paused at commit' \
   && echo "$EDIT6_OUT" | grep -q '(c2).' \
   && [ "$EDIT6_MID" = "MID|dolt_rebase_feat|0|2|20" ] \
   && [ "$EDIT6_LOG" = "LOG|c2,c1,main changes,init" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_after_conflict\n  mid: $EDIT6_MID\n  log: $EDIT6_LOG\n  full: $EDIT6_OUT"
fi

# A replay that --empty drops does not move HEAD, so edit does not pause.
DBEDIT5="$DLTEST_TMPDIR/test_rebase_edit_empty.db"
rm -f "$DBEDIT5"
cat <<'SQL' | "$DOLTLITE" "$DBEDIT5" >/dev/null 2>&1
CREATE TABLE t(pk INT PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'main2');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'f_dup_of_main2');
INSERT INTO t VALUES (3, 3);
SELECT dolt_commit('-am', 'f2');
SQL
EDIT5_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f_dup_of_main2';
SELECT dolt_rebase('--continue');
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DBEDIT5" 2>&1)
EDIT5_LOG=$(echo "$EDIT5_OUT" | grep '^LOG|')
if echo "$EDIT5_OUT" | grep -q "edit action paused"; then
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_empty_drop_does_not_pause\n  full: $EDIT5_OUT"
elif [ "$EDIT5_LOG" = "LOG|f2,main2,base" ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_empty_drop_does_not_pause\n  log: $EDIT5_LOG\n  full: $EDIT5_OUT"
fi

# A named dolt_add during a rebase pause inside BEGIN must stage that
# table. Table numbers follow sorted names, and the pause catalog includes
# dolt_rebase, so a number taken from the live schema can name a neighbour.
seed_rebase_named_add() {
  local d="$1" t1="$2" t2="$3"
  rm -f "$d"
  cat <<SQL | "$DOLTLITE" "$d" >/dev/null 2>&1
CREATE TABLE ${t1}(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE ${t2}(id INTEGER PRIMARY KEY, v INT);
INSERT INTO ${t1} VALUES(1,1);
INSERT INTO ${t2} VALUES(1,1);
SELECT dolt_add('.');
SELECT dolt_commit('-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE ${t1} SET v=2;
UPDATE ${t2} SET v=2;
SELECT dolt_commit('-am','f1');
SELECT dolt_checkout('main');
UPDATE ${t1} SET v=3;
SELECT dolt_commit('-am','m1');
SELECT dolt_checkout('feat');
SQL
}

check_rebase_named_add() {
  local n="$1" d="$2" t1="$3" t2="$4"
  local out a b
  out=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i','main');
SELECT dolt_rebase('--continue');
SELECT dolt_conflicts_resolve('--theirs','${t1}');
SELECT dolt_add('${t1}');
SELECT dolt_add('${t2}');
SELECT 'A|' || id || '|' || v FROM dolt_at_${t1}('STAGED');
SELECT 'B|' || id || '|' || v FROM dolt_at_${t2}('STAGED');
SELECT dolt_commit('-m','manual');
SELECT dolt_add('.');
SELECT dolt_rebase('--continue');
SELECT 'L|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'H|' || id || '|' || v FROM dolt_at_${t1}('feat');
SELECT 'H2|' || id || '|' || v FROM dolt_at_${t2}('feat');
SELECT 'P|' || id || '|' || v FROM dolt_at_${t1}('feat~1');" | "$DOLTLITE" "$d" 2>&1)
  a=$(echo "$out" | grep '^A|')
  b=$(echo "$out" | grep '^B|')
  if [ "$a" = "A|1|2" ] && [ "$b" = "B|1|2" ] \
     && echo "$out" | grep -q '^L|manual,m1,base$' \
     && echo "$out" | grep -q '^H|1|2$' \
     && echo "$out" | grep -q '^H2|1|2$' \
     && echo "$out" | grep -q '^P|1|3$'; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: $n\n  A: $a\n  B: $b\n  full: $out"
  fi
}

DBADD1="$DLTEST_TMPDIR/test_rebase_named_add_t.db"
seed_rebase_named_add "$DBADD1" t u
check_rebase_named_add "rebase_named_add_conflict_t_u" "$DBADD1" t u

DBADD2="$DLTEST_TMPDIR/test_rebase_named_add_ab.db"
seed_rebase_named_add "$DBADD2" a b
check_rebase_named_add "rebase_named_add_conflict_a_b" "$DBADD2" a b

DBADD3="$DLTEST_TMPDIR/test_rebase_named_add_ut.db"
seed_rebase_named_add "$DBADD3" u t
check_rebase_named_add "rebase_named_add_conflict_u_t" "$DBADD3" u t

DBADD4="$DLTEST_TMPDIR/test_rebase_named_add_at.db"
seed_rebase_named_add "$DBADD4" a t
check_rebase_named_add "rebase_named_add_conflict_a_t" "$DBADD4" a t

DBADD5="$DLTEST_TMPDIR/test_rebase_named_add_ta.db"
seed_rebase_named_add "$DBADD5" t a
check_rebase_named_add "rebase_named_add_conflict_t_a" "$DBADD5" t a

# Edit pause: the named add must stage the edited rows, including a row
# that came from the branch being rebased onto.
DBADDE="$DLTEST_TMPDIR/test_rebase_named_add_edit.db"
rm -f "$DBADDE"
cat <<'SQL' | "$DOLTLITE" "$DBADDE" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_add('.');
SELECT dolt_commit('-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET v=2;
SELECT dolt_commit('-am','f1');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(9,9);
SELECT dolt_commit('-am','m1');
SELECT dolt_checkout('feat');
SQL
EDITADD_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit';
SELECT dolt_rebase('--continue');
UPDATE t SET v=5 WHERE id=1;
SELECT dolt_add('t');
SELECT 'S|' || id || '|' || v FROM dolt_at_t('STAGED') ORDER BY id;
SELECT dolt_commit('--amend','-m','f1e');
SELECT 'H|' || id || '|' || v FROM dolt_at_t('HEAD') ORDER BY id;" | "$DOLTLITE" "$DBADDE" 2>&1)
EDITADD_S=$(echo "$EDITADD_OUT" | grep '^S|' | tr '\n' ',')
EDITADD_H=$(echo "$EDITADD_OUT" | grep '^H|' | tr '\n' ',')
if [ "$EDITADD_S" = "S|1|5,S|9|9," ] && [ "$EDITADD_H" = "H|1|5,H|9|9," ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_named_add_edit_pause\n  S: $EDITADD_S\n  H: $EDITADD_H\n  full: $EDITADD_OUT"
fi

# An edit pause commits staged changes with the step's message and replays
# the rest. Unstaged changes stay in the rebase and can be staged next.
seed_edit_stage_repo() {
  rm -f "$1"
  cat <<'SQL' | "$DOLTLITE" "$1" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES(1,1);
SELECT dolt_add('.');
SELECT dolt_commit('-m','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,2);
SELECT dolt_commit('-am','f1');
INSERT INTO t VALUES(3,3);
SELECT dolt_commit('-am','f2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(10,10);
SELECT dolt_commit('-am','m1');
SELECT dolt_checkout('feat');
SQL
}

DBEDITST="$DLTEST_TMPDIR/test_rebase_edit_stage.db"
seed_edit_stage_repo "$DBEDITST"
EDITST_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
INSERT INTO t VALUES(4,4);
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'BR|' || active_branch();
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || id || '=' || v FROM t ORDER BY id;" | "$DOLTLITE" "$DBEDITST" 2>&1)
EDITST_LOG=$(echo "$EDITST_OUT" | grep '^LOG|')
EDITST_ROWS=$(echo "$EDITST_OUT" | grep '^ROW|' | tr '\n' ',')
if echo "$EDITST_OUT" | grep -q "Successfully rebased and updated refs/heads/feat" \
   && echo "$EDITST_OUT" | grep -q '^BR|feat$' \
   && [ "$EDITST_LOG" = "LOG|f2,f1,f1,m1,base" ] \
   && [ "$EDITST_ROWS" = "ROW|1=1,ROW|2=2,ROW|3=3,ROW|4=4,ROW|10=10," ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_staged\n  log: $EDITST_LOG\n  rows: $EDITST_ROWS\n  full: $EDITST_OUT"
fi

DBEDITUS="$DLTEST_TMPDIR/test_rebase_edit_unstaged.db"
seed_edit_stage_repo "$DBEDITUS"
EDITUS_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
INSERT INTO t VALUES(4,4);
SELECT dolt_rebase('--continue');
SELECT 'MID|' || active_branch() || '|' || (SELECT count(*) FROM dolt_rebase);
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || id || '=' || v FROM t ORDER BY id;" | "$DOLTLITE" "$DBEDITUS" 2>&1)
EDITUS_MID=$(echo "$EDITUS_OUT" | grep '^MID|')
EDITUS_LOG=$(echo "$EDITUS_OUT" | grep '^LOG|')
EDITUS_ROWS=$(echo "$EDITUS_OUT" | grep '^ROW|' | tr '\n' ',')
if echo "$EDITUS_OUT" | grep -q "cannot continue a rebase with unstaged changes. Use dolt_add() to stage tables and then continue the rebase" \
   && ! echo "$EDITUS_OUT" | grep -q "cannot start a rebase" \
   && [ "$EDITUS_MID" = "MID|dolt_rebase_feat|1" ] \
   && [ "$EDITUS_LOG" = "LOG|f2,f1,f1,m1,base" ] \
   && [ "$EDITUS_ROWS" = "ROW|1=1,ROW|2=2,ROW|3=3,ROW|4=4,ROW|10=10," ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_unstaged\n  mid: $EDITUS_MID\n  log: $EDITUS_LOG\n  rows: $EDITUS_ROWS\n  full: $EDITUS_OUT"
fi

DBEDITMAN="$DLTEST_TMPDIR/test_rebase_edit_manual.db"
seed_edit_stage_repo "$DBEDITMAN"
EDITMAN_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
INSERT INTO t VALUES(4,4);
SELECT dolt_add('t');
SELECT dolt_commit('-m','manual');
INSERT INTO t VALUES(5,5);
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'BR|' || active_branch();
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || id || '=' || v FROM t ORDER BY id;" | "$DOLTLITE" "$DBEDITMAN" 2>&1)
EDITMAN_LOG=$(echo "$EDITMAN_OUT" | grep '^LOG|')
EDITMAN_ROWS=$(echo "$EDITMAN_OUT" | grep '^ROW|' | tr '\n' ',')
if echo "$EDITMAN_OUT" | grep -q '^BR|feat$' \
   && [ "$EDITMAN_LOG" = "LOG|f2,f1,manual,f1,m1,base" ] \
   && [ "$EDITMAN_ROWS" = "ROW|1=1,ROW|2=2,ROW|3=3,ROW|4=4,ROW|5=5,ROW|10=10," ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_after_manual_commit\n  log: $EDITMAN_LOG\n  rows: $EDITMAN_ROWS\n  full: $EDITMAN_OUT"
fi

DBEDITAM="$DLTEST_TMPDIR/test_rebase_edit_amend_stage.db"
seed_edit_stage_repo "$DBEDITAM"
EDITAM_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
UPDATE t SET v=5 WHERE id=2;
SELECT dolt_add('t');
SELECT dolt_commit('--amend','-m','f1 edited');
INSERT INTO t VALUES(5,5);
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || id || '=' || v FROM t ORDER BY id;" | "$DOLTLITE" "$DBEDITAM" 2>&1)
EDITAM_LOG=$(echo "$EDITAM_OUT" | grep '^LOG|')
EDITAM_ROWS=$(echo "$EDITAM_OUT" | grep '^ROW|' | tr '\n' ',')
if [ "$EDITAM_LOG" = "LOG|f2,f1,f1 edited,m1,base" ] \
   && [ "$EDITAM_ROWS" = "ROW|1=1,ROW|2=5,ROW|3=3,ROW|5=5,ROW|10=10," ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_after_amend\n  log: $EDITAM_LOG\n  rows: $EDITAM_ROWS\n  full: $EDITAM_OUT"
fi

# A new connection has no saved step commit. HEAD is still that step, so
# staged changes keep its message.
DBEDITRO="$DLTEST_TMPDIR/test_rebase_edit_reopen.db"
seed_edit_stage_repo "$DBEDITRO"
echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');" | "$DOLTLITE" "$DBEDITRO" >/dev/null 2>&1
EDITRO_OUT=$(echo "INSERT INTO t VALUES(4,4);
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'BR|' || active_branch();
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || id || '=' || v FROM t ORDER BY id;" | "$DOLTLITE" "$DBEDITRO/dolt_rebase_feat" 2>&1)
EDITRO_LOG=$(echo "$EDITRO_OUT" | grep '^LOG|')
EDITRO_ROWS=$(echo "$EDITRO_OUT" | grep '^ROW|' | tr '\n' ',')
if echo "$EDITRO_OUT" | grep -q '^BR|feat$' \
   && [ "$EDITRO_LOG" = "LOG|f2,f1,f1,m1,base" ] \
   && [ "$EDITRO_ROWS" = "ROW|1=1,ROW|2=2,ROW|3=3,ROW|4=4,ROW|10=10," ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_staged_reopen\n  log: $EDITRO_LOG\n  rows: $EDITRO_ROWS\n  full: $EDITRO_OUT"
fi

# A schema change on the conflicted table stays unstaged. Clean tables
# from the same replayed commit stay staged.
DBST="$DLTEST_TMPDIR/test_rebase_conflict_schema_status.db"
rm -f "$DBST"
cat <<'SQL' | "$DOLTLITE" "$DBST" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN w INT;
UPDATE t SET v=5, w=5 WHERE id=1;
SELECT dolt_commit('-am', 'f1');
SELECT dolt_checkout('main');
UPDATE t SET v=7 WHERE id=1;
SELECT dolt_commit('-am', 'm1');
SELECT dolt_checkout('feat');
SQL
ST_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT 'STAT|' || table_name || '|' || staged || '|' || dolt_status.status FROM dolt_status ORDER BY table_name, staged, dolt_status.status;
SELECT 'HEADSTAGED|' || count(*) FROM dolt_schema_diff('HEAD','STAGED');
SELECT 'ROW|' || id || '|' || v || '|' || ifnull(w,'') FROM t WHERE id=1;
SELECT 'BR|' || active_branch();" | "$DOLTLITE" "$DBST" 2>&1)
ST_ROWS=$(echo "$ST_OUT" | grep '^STAT|' | tr '\n' ',')
if [ "$ST_ROWS" = "STAT|t|0|conflict,STAT|t|0|modified," ] \
   && echo "$ST_OUT" | grep -q '^HEADSTAGED|0$' \
   && echo "$ST_OUT" | grep -q '^ROW|1|7|$' \
   && echo "$ST_OUT" | grep -q '^BR|dolt_rebase_feat$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_conflict_schema_unstaged\n  stats: $ST_ROWS\n  full: $ST_OUT"
fi

DBST3="$DLTEST_TMPDIR/test_rebase_conflict_schema_mixed.db"
rm -f "$DBST3"
cat <<'SQL' | "$DOLTLITE" "$DBST3" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE u(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE s(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
INSERT INTO u VALUES (1, 1);
INSERT INTO s VALUES (1, 1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN w INT;
UPDATE t SET v=5, w=5 WHERE id=1;
UPDATE u SET v=9 WHERE id=1;
ALTER TABLE s ADD COLUMN extra INT;
UPDATE s SET extra=4 WHERE id=1;
SELECT dolt_commit('-am', 'f1');
SELECT dolt_checkout('main');
UPDATE t SET v=7 WHERE id=1;
SELECT dolt_commit('-am', 'm1');
SELECT dolt_checkout('feat');
SQL
ST3_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT 'STAT|' || table_name || '|' || staged || '|' || dolt_status.status FROM dolt_status ORDER BY table_name, staged, dolt_status.status;
SELECT 'HEADSTAGED|' || ifnull(to_table_name,'') FROM dolt_schema_diff('HEAD','STAGED') ORDER BY to_table_name;
SELECT 'U|' || id || '|' || v FROM u WHERE id=1;
SELECT 'S|' || id || '|' || v || '|' || ifnull(extra,'') FROM s WHERE id=1;
SELECT 'T|' || id || '|' || v || '|' || ifnull(w,'') FROM t WHERE id=1;" | "$DOLTLITE" "$DBST3" 2>&1)
ST3_ROWS=$(echo "$ST3_OUT" | grep '^STAT|' | tr '\n' ',')
ST3_SCH=$(echo "$ST3_OUT" | grep '^HEADSTAGED|' | tr '\n' ',')
if [ "$ST3_ROWS" = "STAT|s|1|modified,STAT|t|0|conflict,STAT|t|0|modified,STAT|u|1|modified," ] \
   && [ "$ST3_SCH" = "HEADSTAGED|s," ] \
   && echo "$ST3_OUT" | grep -q '^U|1|9$' \
   && echo "$ST3_OUT" | grep -q '^S|1|1|4$' \
   && echo "$ST3_OUT" | grep -q '^T|1|7|$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_conflict_clean_tables_staged\n  stats: $ST3_ROWS\n  schema: $ST3_SCH\n  full: $ST3_OUT"
fi

DBSTD="$DLTEST_TMPDIR/test_rebase_conflict_data_status.db"
rm -f "$DBSTD"
cat <<'SQL' | "$DOLTLITE" "$DBSTD" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET v=2 WHERE id=1;
SELECT dolt_commit('-am', 'f1');
SELECT dolt_checkout('main');
UPDATE t SET v=3 WHERE id=1;
SELECT dolt_commit('-am', 'm1');
SELECT dolt_checkout('feat');
SQL
STD_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT 'STAT|' || table_name || '|' || staged || '|' || dolt_status.status FROM dolt_status ORDER BY table_name, staged, dolt_status.status;
SELECT 'HEADSTAGED|' || count(*) FROM dolt_schema_diff('HEAD','STAGED');
SELECT 'ROW|' || id || '|' || v FROM t WHERE id=1;" | "$DOLTLITE" "$DBSTD" 2>&1)
STD_ROWS=$(echo "$STD_OUT" | grep '^STAT|' | tr '\n' ',')
if [ "$STD_ROWS" = "STAT|t|0|conflict," ] \
   && echo "$STD_OUT" | grep -q '^HEADSTAGED|0$' \
   && echo "$STD_OUT" | grep -q '^ROW|1|3$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_conflict_data_only_status\n  stats: $STD_ROWS\n  full: $STD_OUT"
fi

DBSTC="$DLTEST_TMPDIR/test_rebase_conflict_schema_continue.db"
rm -f "$DBSTC"
cat <<'SQL' | "$DOLTLITE" "$DBSTC" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('.');
SELECT dolt_commit('-m', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN w INT;
UPDATE t SET v=5, w=5 WHERE id=1;
SELECT dolt_commit('-am', 'f1');
SELECT dolt_checkout('main');
UPDATE t SET v=7 WHERE id=1;
SELECT dolt_commit('-am', 'm1');
SELECT dolt_checkout('feat');
SQL
STC_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_add('-A');
SELECT dolt_rebase('--continue');
SELECT 'BR|' || active_branch();
SELECT 'HASW|' || count(*) FROM pragma_table_info('t') WHERE name='w';
SELECT 'VAL|' || id || '|' || v || '|' || ifnull(w,'') FROM t WHERE id=1;
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DBSTC" 2>&1)
if echo "$STC_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$STC_OUT" | grep -q '^BR|feat$' \
   && echo "$STC_OUT" | grep -q '^HASW|1$' \
   && echo "$STC_OUT" | grep -q '^VAL|1|7|$' \
   && echo "$STC_OUT" | grep -q '^LOG|f1,m1,base$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_conflict_schema_continue\n  full: $STC_OUT"
fi

DBCP="$DLTEST_TMPDIR/test_rebase_cherrypick_conflict_status.db"
rm -f "$DBCP"
cat <<'SQL' | "$DOLTLITE" "$DBCP" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE u(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
INSERT INTO u VALUES (1, 1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
ALTER TABLE t ADD COLUMN w INT;
UPDATE t SET v=5, w=5 WHERE id=1;
UPDATE u SET v=9 WHERE id=1;
SELECT dolt_commit('-am', 'f1');
SELECT dolt_checkout('main');
UPDATE t SET v=7 WHERE id=1;
SELECT dolt_commit('-am', 'm1');
SQL
CP_OUT=$(echo "BEGIN;
SELECT dolt_cherry_pick('feat');
SELECT 'STAT|' || table_name || '|' || staged || '|' || dolt_status.status FROM dolt_status ORDER BY table_name, staged, dolt_status.status;
SELECT 'HEADSTAGED|' || count(*) FROM dolt_schema_diff('HEAD','STAGED');
SELECT 'U|' || id || '|' || v FROM u WHERE id=1;" | "$DOLTLITE" "$DBCP" 2>&1)
CP_ROWS=$(echo "$CP_OUT" | grep '^STAT|' | tr '\n' ',')
if [ "$CP_ROWS" = "STAT|t|0|conflict,STAT|t|0|modified,STAT|u|1|modified," ] \
   && echo "$CP_OUT" | grep -q '^HEADSTAGED|0$' \
   && echo "$CP_OUT" | grep -q '^U|1|9$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: cherry_pick_conflict_clean_table_staged\n  stats: $CP_ROWS\n  full: $CP_OUT"
fi

DBEDIT_FOLD="$DLTEST_TMPDIR/test_rebase_edit_leading_fold.db"
for fold_act in squash fixup; do
  for edit_mode in clean amend; do
    rm -f "$DBEDIT_FOLD"
    cat <<'SQL' | "$DOLTLITE" "$DBEDIT_FOLD" >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_commit('-am', 'f1');
INSERT INTO t VALUES (3, 3);
SELECT dolt_commit('-am', 'f2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (10, 10);
SELECT dolt_commit('-am', 'm1');
SELECT dolt_checkout('feat');
SQL
    EDIT_SQL=""
    EXP_V2=2
    EXP_MSG="f1"
    if [ "$edit_mode" = "amend" ]; then
      EDIT_SQL="UPDATE t SET v=20 WHERE id=2; SELECT dolt_commit('--amend', '-am', 'f1 edited');"
      EXP_V2=20
      EXP_MSG="f1 edited"
    fi
    if [ "$fold_act" = "squash" ]; then
      EXP_LOG="${EXP_MSG}

f2|m1|base"
    else
      EXP_LOG="${EXP_MSG}|m1|base"
    fi
    EF_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i', 'main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
UPDATE dolt_rebase SET action='$fold_act' WHERE commit_message='f2';
SELECT dolt_rebase('--continue');
$EDIT_SQL
SELECT dolt_rebase('--continue');
SELECT 'ROWS|' || group_concat(id || ':' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);
SELECT 'BR|' || active_branch() || '|' || (SELECT count(*) FROM dolt_branches WHERE name='dolt_rebase_feat');
SELECT 'LOG|' || group_concat(message, '|') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DBEDIT_FOLD" 2>&1)
    if echo "$EF_OUT" | grep -q 'edit action paused' \
       && echo "$EF_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
       && echo "$EF_OUT" | grep -q "^ROWS|1:1,2:${EXP_V2},3:3,10:10$" \
       && echo "$EF_OUT" | grep -q '^BR|feat|0$' \
       && [ "$(echo "$EF_OUT" | sed -n '/^LOG|/,$p')" = "LOG|$EXP_LOG" ]; then
      PASS=$((PASS+1))
    else
      FAIL=$((FAIL+1))
      ERRORS="$ERRORS\nFAIL: rebase_edit_leading_${fold_act}_${edit_mode}\n  full: $EF_OUT"
    fi
  done
done

rm -f "$DB" "$DB2" "$DB3" "$DB4" "$DB5" "$DB5_SHORT" "$DB6" "$DB7" "$DB8" "$DB9" "$DB10" "$DB11" "$DBE" "$DBE2" "$DBE3" "$DBU" "$DBP" "$DBEK" "$DBED" "$DBEI" "$DBCV" "$DBEDIT" "$DBEDIT2" "$DBEDIT3" "$DBEDIT4" "$DBEDIT5" "$DBEDIT6" "$DBADD1" "$DBADD2" "$DBADD3" "$DBADD4" "$DBADD5" "$DBADDE" "$DBEDITST" "$DBEDITUS" "$DBEDITMAN" "$DBEDITAM" "$DBEDITRO" "$DBST" "$DBST3" "$DBSTD" "$DBSTC" "$DBCP" "$DBEDIT_FOLD"

DBPAUSED_THEIRS="$DLTEST_TMPDIR/test_rebase_paused_reopen_theirs.db"
seed_rebase_data_conflict "$DBPAUSED_THEIRS"
echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs','t');
SELECT dolt_add('t');
COMMIT;" | "$DOLTLITE" "$DBPAUSED_THEIRS" >/dev/null 2>&1
PT_OUT=$(echo "SELECT 'BR0|' || active_branch();
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || active_branch() || '|' || (SELECT v FROM t WHERE id=1);
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DBPAUSED_THEIRS" 2>&1)
if echo "$PT_OUT" | grep -q '^BR0|main$' \
   && echo "$PT_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$PT_OUT" | grep -q '^DONE|feat|2$' \
   && echo "$PT_OUT" | grep -q '^LOG|feat changes,main changes,init$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_paused_continue_reopen_theirs\n  full: $PT_OUT"
fi
rm -f "$DBPAUSED_THEIRS"

DBPAUSED_OURS="$DLTEST_TMPDIR/test_rebase_paused_reopen_ours.db"
seed_rebase_data_conflict "$DBPAUSED_OURS"
echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--ours','t');
SELECT dolt_add('t');
COMMIT;" | "$DOLTLITE" "$DBPAUSED_OURS" >/dev/null 2>&1
PO_OUT=$(echo "SELECT 'BR0|' || active_branch();
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || active_branch() || '|' || (SELECT v FROM t WHERE id=1);
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';" | "$DOLTLITE" "$DBPAUSED_OURS" 2>&1)
if echo "$PO_OUT" | grep -q '^BR0|main$' \
   && echo "$PO_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$PO_OUT" | grep -q '^DONE|feat|3$' \
   && echo "$PO_OUT" | grep -q '^LOG|main changes,init$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_paused_continue_reopen_ours\n  full: $PO_OUT"
fi
rm -f "$DBPAUSED_OURS"

DBEDIT_REOPEN_MAIN="$DLTEST_TMPDIR/test_rebase_edit_reopen_main.db"
seed_edit_stage_repo "$DBEDIT_REOPEN_MAIN"
echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i','main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
INSERT INTO t VALUES(4,4);
SELECT dolt_add('t');
COMMIT;" | "$DOLTLITE" "$DBEDIT_REOPEN_MAIN" >/dev/null 2>&1
EM_OUT=$(echo "SELECT 'BR0|' || active_branch();
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || active_branch();
SELECT 'LOG|' || group_concat(message, ',') FROM dolt_log WHERE message NOT LIKE 'Initialize%';
SELECT 'ROW|' || id || '=' || v FROM t ORDER BY id;" | "$DOLTLITE" "$DBEDIT_REOPEN_MAIN" 2>&1)
EM_ROWS=$(echo "$EM_OUT" | grep '^ROW|' | tr '\n' ',')
if echo "$EM_OUT" | grep -q '^BR0|main$' \
   && echo "$EM_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$EM_OUT" | grep -q '^DONE|feat$' \
   && echo "$EM_OUT" | grep -q '^LOG|f2,f1,f1,m1,base$' \
   && [ "$EM_ROWS" = "ROW|1=1,ROW|2=2,ROW|3=3,ROW|4=4,ROW|10=10," ]; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_reopen_default_branch\n  rows: $EM_ROWS\n  full: $EM_OUT"
fi
rm -f "$DBEDIT_REOPEN_MAIN"

# Second consecutive conflict pause during --continue must anchor the rollback
# baseline so ROLLBACK keeps dolt_rebase and --continue / --abort still work.
seed_two_conflict_repo() {
  local db="$1"
  rm -f "$db"
  "$DOLTLITE" "$db" >/dev/null <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base1'), (2, 'base2');
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'feat');
UPDATE t SET v = 'feat1' WHERE id = 1;
SELECT dolt_commit('-am', 'feat_c1');
UPDATE t SET v = 'feat2' WHERE id = 2;
SELECT dolt_commit('-am', 'feat_c2');
SELECT dolt_checkout('main');
UPDATE t SET v = 'main1' WHERE id = 1;
UPDATE t SET v = 'main2' WHERE id = 2;
SELECT dolt_commit('-am', 'main_both');
SQL
}

DBRB_C2="$DLTEST_TMPDIR/test_rebase_second_conflict_rollback_continue.db"
seed_two_conflict_repo "$DBRB_C2"
RB_C2_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs', 't');
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'BEFORE|' || count(*) || '|' || group_concat(commit_message) FROM dolt_rebase;
ROLLBACK;
SELECT 'AFTER|' || count(*) || '|' || group_concat(commit_message) FROM dolt_rebase;
SELECT 'BR|' || active_branch();
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || active_branch();
SELECT 'ROWS|' || group_concat(id || '=' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);" | "$DOLTLITE" "$DBRB_C2" 2>&1)
if echo "$RB_C2_OUT" | grep -q '^BEFORE|1|feat_c2$' \
   && echo "$RB_C2_OUT" | grep -q '^AFTER|1|feat_c2$' \
   && echo "$RB_C2_OUT" | grep -q '^BR|dolt_rebase_feat$' \
   && echo "$RB_C2_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$RB_C2_OUT" | grep -q '^DONE|feat$' \
   && echo "$RB_C2_OUT" | grep -q '^ROWS|1=feat1,2=main2$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_second_conflict_rollback_continue\n  full: $RB_C2_OUT"
fi
rm -f "$DBRB_C2"

DBRB_C2A="$DLTEST_TMPDIR/test_rebase_second_conflict_rollback_abort.db"
seed_two_conflict_repo "$DBRB_C2A"
RB_C2A_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs', 't');
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
ROLLBACK;
SELECT 'AFTER|' || count(*) || '|' || group_concat(commit_message) FROM dolt_rebase;
SELECT dolt_rebase('--abort');
SELECT 'DONE|' || active_branch();
SELECT 'ROWS|' || group_concat(id || '=' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);" | "$DOLTLITE" "$DBRB_C2A" 2>&1)
if echo "$RB_C2A_OUT" | grep -q '^AFTER|1|feat_c2$' \
   && echo "$RB_C2A_OUT" | grep -q 'Interactive rebase aborted' \
   && echo "$RB_C2A_OUT" | grep -q '^DONE|feat$' \
   && echo "$RB_C2A_OUT" | grep -q '^ROWS|1=feat1,2=feat2$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_second_conflict_rollback_abort\n  full: $RB_C2A_OUT"
fi
rm -f "$DBRB_C2A"

# Edit pause inside BEGIN must also anchor the rollback baseline so ROLLBACK
# discards uncommitted edits while keeping dolt_rebase intact.
DBRB_EDIT="$DLTEST_TMPDIR/test_rebase_edit_pause_rollback.db"
seed_edit_stage_repo "$DBRB_EDIT"
RB_EDIT_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('-i', 'main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
SELECT 'BEFORE|' || count(*) || '|' || group_concat(commit_message) FROM dolt_rebase;
INSERT INTO t VALUES (99, 99);
ROLLBACK;
SELECT 'AFTER|' || count(*) || '|' || group_concat(commit_message) FROM dolt_rebase;
SELECT dolt_rebase('--continue');
SELECT 'DONE|' || active_branch();
SELECT 'ROWS|' || group_concat(id || '=' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);" | "$DOLTLITE" "$DBRB_EDIT" 2>&1)
if echo "$RB_EDIT_OUT" | grep -q '^BEFORE|1|f2$' \
   && echo "$RB_EDIT_OUT" | grep -q '^AFTER|1|f2$' \
   && echo "$RB_EDIT_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$RB_EDIT_OUT" | grep -q '^DONE|feat$' \
   && echo "$RB_EDIT_OUT" | grep -q '^ROWS|1=1,2=2,3=3,10=10$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_pause_rollback_continue\n  full: $RB_EDIT_OUT"
fi
rm -f "$DBRB_EDIT"

# Non-interactive rebase must reject when another rebase is already active,
# both on the working branch and on the mirrored default branch, preserving
# the active rebase state for --continue and --abort.
DBRB_ACT="$DLTEST_TMPDIR/test_rebase_active_linear.db"
rm -f "$DBRB_ACT"
"$DOLTLITE" "$DBRB_ACT" >/dev/null <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
INSERT INTO t VALUES (1, 1);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'other');
INSERT INTO t VALUES (100, 100);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'o1');
SELECT dolt_checkout('main');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES (2, 2);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'f1');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (10, 10);
SELECT dolt_add('-A'); SELECT dolt_commit('-m', 'm1');
SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i', 'main');
SQL
run_test_error_match "linear_rebase_rejected_on_mirrored_default_branch" \
  "SELECT dolt_rebase('other');" \
  "rebase already in progress; use --continue or --abort" \
  "$DBRB_ACT"
run_test "linear_rebase_rejected_preserves_continue" \
  "SELECT dolt_rebase('--continue');
   SELECT active_branch();
   SELECT group_concat(id || '=' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);" \
  "Successfully rebased and updated refs/heads/feat
feat
1=1,2=2,10=10" \
  "$DBRB_ACT"
run_test "linear_rebase_rejected_preserves_main_branch" \
  "SELECT dolt_checkout('main');
   SELECT group_concat(id || '=' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);" \
  "0
1=1,10=10" \
  "$DBRB_ACT"
rm -f "$DBRB_ACT"

DBRB_ACT2="$DLTEST_TMPDIR/test_rebase_active_same_session.db"
seed_two_conflict_repo "$DBRB_ACT2"
RB_ACT2_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i', 'main');
SELECT dolt_rebase('main');
SELECT 'BR|' || active_branch();
SELECT dolt_rebase('--abort');
SELECT 'AFTER_ABORT|' || active_branch();" | "$DOLTLITE" "$DBRB_ACT2" 2>&1)
if echo "$RB_ACT2_OUT" | grep -q 'rebase already in progress; use --continue or --abort' \
   && echo "$RB_ACT2_OUT" | grep -q '^BR|dolt_rebase_feat$' \
   && echo "$RB_ACT2_OUT" | grep -q 'Interactive rebase aborted' \
   && echo "$RB_ACT2_OUT" | grep -q '^AFTER_ABORT|feat$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_rejected_same_session_interactive\n  full: $RB_ACT2_OUT"
fi
rm -f "$DBRB_ACT2"

DBRB_ACT3="$DLTEST_TMPDIR/test_rebase_active_conflict_pause.db"
seed_two_conflict_repo "$DBRB_ACT3"
RB_ACT3_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_rebase('main');
SELECT dolt_rebase('--abort');
SELECT 'AFTER_ABORT|' || active_branch();" | "$DOLTLITE" "$DBRB_ACT3" 2>&1)
if echo "$RB_ACT3_OUT" | grep -q 'rebase already in progress; use --continue or --abort' \
   && echo "$RB_ACT3_OUT" | grep -q 'Interactive rebase aborted' \
   && echo "$RB_ACT3_OUT" | grep -q '^AFTER_ABORT|feat$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: linear_rebase_rejected_during_conflict_pause\n  full: $RB_ACT3_OUT"
fi
rm -f "$DBRB_ACT3"

DBRB_IGN1="$DLTEST_TMPDIR/test_rebase_conflict_ignore.db"
rm -f "$DBRB_IGN1"
"$DOLTLITE" "$DBRB_IGN1" >/dev/null <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
INSERT INTO dolt_ignore VALUES ('ign_%', 1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'feat');
UPDATE t SET v = 'feat' WHERE id = 1;
SELECT dolt_commit('-am', 'feat1');
SELECT dolt_checkout('main');
UPDATE t SET v = 'main' WHERE id = 1;
SELECT dolt_commit('-am', 'main1');
SQL
RB_IGN1_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs', 't');
CREATE TABLE ign_tmp(id INTEGER PRIMARY KEY);
INSERT INTO ign_tmp VALUES (99);
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'BR|' || active_branch();
SELECT 'DIFF|' || coalesce(group_concat(coalesce(from_table_name, to_table_name) || ':' || diff_type, ','), '') FROM dolt_diff_summary('HEAD~1', 'HEAD');
SELECT 'STATUS|' || count(*) FROM dolt_status;
SELECT 'T|' || v FROM t WHERE id = 1;
SELECT 'IGN_WORK|' || id FROM ign_tmp;
DROP TABLE ign_tmp;
SELECT 'STATUS_AFTER_DROP|' || count(*) FROM dolt_status;" | "$DOLTLITE" "$DBRB_IGN1" 2>&1)
if echo "$RB_IGN1_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$RB_IGN1_OUT" | grep -q '^BR|feat$' \
   && echo "$RB_IGN1_OUT" | grep -q '^DIFF|t:modified$' \
   && echo "$RB_IGN1_OUT" | grep -q '^STATUS|0$' \
   && echo "$RB_IGN1_OUT" | grep -q '^T|feat$' \
   && echo "$RB_IGN1_OUT" | grep -q '^IGN_WORK|99$' \
   && echo "$RB_IGN1_OUT" | grep -q '^STATUS_AFTER_DROP|0$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_conflict_continue_skips_ignored_table\n  full: $RB_IGN1_OUT"
fi
rm -f "$DBRB_IGN1"

DBRB_IGN2="$DLTEST_TMPDIR/test_rebase_edit_ignore.db"
rm -f "$DBRB_IGN2"
"$DOLTLITE" "$DBRB_IGN2" >/dev/null <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
INSERT INTO dolt_ignore VALUES ('ign_%', 1);
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO t VALUES (2, 'f1');
SELECT dolt_commit('-am', 'f1');
INSERT INTO t VALUES (3, 'f2');
SELECT dolt_commit('-am', 'f2');
SELECT dolt_checkout('main');
INSERT INTO t VALUES (10, 'm1');
SELECT dolt_commit('-am', 'm1');
SQL
RB_IGN2_OUT=$(echo "SELECT dolt_checkout('feat');
SELECT dolt_rebase('-i', 'main');
UPDATE dolt_rebase SET action='edit' WHERE commit_message='f1';
SELECT dolt_rebase('--continue');
INSERT INTO t VALUES (4, 'edited');
CREATE TABLE ign_tmp(id INTEGER PRIMARY KEY);
INSERT INTO ign_tmp VALUES (99);
SELECT dolt_add('t');
SELECT dolt_rebase('--continue');
SELECT 'BR|' || active_branch();
SELECT 'DIFF_EDIT|' || coalesce(group_concat(coalesce(from_table_name, to_table_name) || ':' || diff_type, ','), '') FROM dolt_diff_summary('HEAD~2', 'HEAD~1');
SELECT 'DIFF_HEAD|' || coalesce(group_concat(coalesce(from_table_name, to_table_name) || ':' || diff_type, ','), '') FROM dolt_diff_summary('HEAD~1', 'HEAD');
SELECT 'STATUS|' || count(*) FROM dolt_status;
SELECT 'ROWS|' || group_concat(id || '=' || v, ',') FROM (SELECT id, v FROM t ORDER BY id);
SELECT 'IGN_HEAD|' || count(*) FROM sqlite_master WHERE type='table' AND name='ign_tmp';" | "$DOLTLITE" "$DBRB_IGN2" 2>&1)
if echo "$RB_IGN2_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$RB_IGN2_OUT" | grep -q '^BR|feat$' \
   && echo "$RB_IGN2_OUT" | grep -q '^DIFF_EDIT|t:modified$' \
   && echo "$RB_IGN2_OUT" | grep -q '^DIFF_HEAD|t:modified$' \
   && echo "$RB_IGN2_OUT" | grep -q '^STATUS|0$' \
   && echo "$RB_IGN2_OUT" | grep -q '^ROWS|1=base,2=f1,3=f2,4=edited,10=m1$' \
   && echo "$RB_IGN2_OUT" | grep -q '^IGN_HEAD|0$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_edit_continue_skips_ignored_table\n  full: $RB_IGN2_OUT"
fi
rm -f "$DBRB_IGN2"

DBRB_IGN3="$DLTEST_TMPDIR/test_rebase_conflict_staged_plan.db"
rm -f "$DBRB_IGN3"
"$DOLTLITE" "$DBRB_IGN3" >/dev/null <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'feat');
UPDATE t SET v = 'feat' WHERE id = 1;
SELECT dolt_commit('-am', 'feat1');
SELECT dolt_checkout('main');
UPDATE t SET v = 'main' WHERE id = 1;
SELECT dolt_commit('-am', 'main1');
SQL
RB_IGN3_OUT=$(echo "SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_conflicts_resolve('--theirs', 't');
SELECT dolt_add('t', 'dolt_rebase');
SELECT dolt_rebase('--continue');
SELECT 'DIFF|' || coalesce(group_concat(coalesce(from_table_name, to_table_name) || ':' || diff_type, ','), '') FROM dolt_diff_summary('HEAD~1', 'HEAD');
SELECT 'PLAN_TBL|' || count(*) FROM sqlite_master WHERE type='table' AND name='dolt_rebase';" | "$DOLTLITE" "$DBRB_IGN3" 2>&1)
if echo "$RB_IGN3_OUT" | grep -q 'Successfully rebased and updated refs/heads/feat' \
   && echo "$RB_IGN3_OUT" | grep -q '^DIFF|t:modified$' \
   && echo "$RB_IGN3_OUT" | grep -q '^PLAN_TBL|0$'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_conflict_continue_never_commits_plan_table\n  full: $RB_IGN3_OUT"
fi
rm -f "$DBRB_IGN3"

DBRB_SH="$DLTEST_TMPDIR/test_rebase_shadow_conflicts.db"
AUX_SH="$DLTEST_TMPDIR/test_rebase_shadow_aux.db"
rm -f "$DBRB_SH" "$AUX_SH"
python3 -c "import sqlite3
c = sqlite3.connect('$AUX_SH')
c.execute('CREATE TABLE dolt_conflicts(\"table\" TEXT)')
c.execute('INSERT INTO dolt_conflicts VALUES(\"fake_tbl\")')
c.commit()
c.close()"
"$DOLTLITE" "$DBRB_SH" >/dev/null <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES (1, 'base');
SELECT dolt_add('-A');
SELECT dolt_commit('-m', 'init');
SELECT dolt_checkout('-b', 'feat');
UPDATE t SET v = 'feat' WHERE id = 1;
SELECT dolt_commit('-am', 'feat1');
SELECT dolt_checkout('main');
UPDATE t SET v = 'main' WHERE id = 1;
SELECT dolt_commit('-am', 'main1');
SQL
RB_SH_OUT=$(echo "ATTACH '$AUX_SH' AS aux;
SELECT dolt_checkout('feat');
BEGIN;
SELECT dolt_rebase('main');
SELECT dolt_rebase('--continue');
SELECT dolt_rebase('--abort');" | "$DOLTLITE" "$DBRB_SH" 2>&1)
if echo "$RB_SH_OUT" | grep -q 'conflicts detected in tables t; resolve conflicts before continuing the rebase' \
   && ! echo "$RB_SH_OUT" | grep -q 'fake_tbl'; then
  PASS=$((PASS+1))
else
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: rebase_continue_ignores_attached_dolt_conflicts\n  full: $RB_SH_OUT"
fi
rm -f "$DBRB_SH" "$AUX_SH"

dltest_finish
