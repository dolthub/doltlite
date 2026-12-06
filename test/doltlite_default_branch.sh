#!/bin/bash

set -u
. "$(dirname "$0")/lib/doltlite_test_common.sh"

TMPROOT=$(mktemp -d)
trap 'rm -rf "$TMPROOT"' EXIT

DB="$TMPROOT/db"

"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','init');
EOF
run_test "init_default_is_main" "SELECT dolt_default_branch();" "main" "$DB"

run_test_error_match "setter_rejects_unknown_branch" \
  "SELECT dolt_default_branch('nope');" "branch 'nope' not found" "$DB"

"$DOLTLITE" "$DB" "SELECT dolt_branch('feat');" >/dev/null
"$DOLTLITE" "$DB" "SELECT dolt_checkout('feat');" >/dev/null
run_test "checkout_does_not_change_default" "SELECT dolt_default_branch();" "main" "$DB"

"$DOLTLITE" "$DB" "SELECT dolt_default_branch('feat');" >/dev/null
run_test "setter_changes_default" "SELECT dolt_default_branch();" "feat" "$DB"

run_test "default_survives_reopen" "SELECT dolt_default_branch();" "feat" "$DB"

"$DOLTLITE" "$DB" "SELECT dolt_branch('-m','feat','trunk');" >/dev/null
run_test "rename_of_default_follows" "SELECT dolt_default_branch();" "trunk" "$DB"

"$DOLTLITE" "$DB" "SELECT dolt_branch('side');" >/dev/null
"$DOLTLITE" "$DB" "SELECT dolt_branch('-m','side','renamed_side');" >/dev/null
run_test "rename_of_non_default_unchanged" "SELECT dolt_default_branch();" "trunk" "$DB"

run_test_error_match "delete_default_rejected" "
SELECT dolt_checkout('main');
SELECT dolt_branch('-d','trunk');
" "cannot delete the default branch" "$DB"

"$DOLTLITE" "$DB" <<'EOF' >/dev/null 2>&1
SELECT dolt_checkout('renamed_side');
SELECT dolt_branch('-d','main');
EOF
out=$("$DOLTLITE" "$DB" "SELECT name FROM dolt_branches ORDER BY name;")
case "$out" in
  *"main"*) dltest_fail "delete_non_default_main" "  main still present\n  got: $out" ;;
  *) dltest_pass ;;
esac

"$DOLTLITE" "$DB" "SELECT dolt_branch('main');" >/dev/null
"$DOLTLITE" "$DB" "SELECT dolt_branch('-m','main','master');" >/dev/null
run_test_match "rename_non_default_main" "SELECT name FROM dolt_branches ORDER BY name;" "master" "$DB"

REMOTE="$TMPROOT/remote.db"
SRC="$TMPROOT/src.db"
CLONE="$TMPROOT/clone.db"
"$DOLTLITE" "$SRC" <<EOF >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('-m','main','trunk');
SELECT dolt_remote('add','origin','file://$REMOTE');
SELECT dolt_push('origin','trunk');
EOF
"$DOLTLITE" "$CLONE" "SELECT dolt_clone('file://$REMOTE');" >/dev/null 2>&1
run_test "clone_propagates_default" "SELECT dolt_default_branch();" "trunk" "$CLONE"
run_test "clone_session_starts_on_default" "SELECT active_branch();" "trunk" "$CLONE"

# Guard tests on a fresh database
GDB="$TMPROOT/guards.db"
"$DOLTLITE" "$GDB" <<'EOF' >/dev/null 2>&1
CREATE TABLE t(id INTEGER PRIMARY KEY);
CREATE TABLE log(b TEXT);
CREATE TABLE parent(id INTEGER PRIMARY KEY);
CREATE TABLE child(id INTEGER PRIMARY KEY, pid INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
INSERT INTO t VALUES(1);
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
EOF

run_test_error_match "write_stmt_setter_rejected" \
  "INSERT INTO t SELECT dolt_default_branch('feat');" "write statement" "$GDB"
run_test "write_stmt_default_unchanged" "SELECT dolt_default_branch();" "main" "$GDB"

"$DOLTLITE" "$GDB" "INSERT INTO log SELECT dolt_default_branch();" >/dev/null
run_test "write_stmt_getter_allowed" "SELECT b FROM log;" "main" "$GDB"

# 2. Read-only connection guard: 1-arg rejected, 0-arg allowed
err=$("$DOLTLITE" -readonly "$GDB" "SELECT dolt_default_branch('feat');" 2>&1)
dltest_assert_match "readonly_setter_rejected" "$err" "[Rr]eadonly|[Rr]ead-only"
out=$("$DOLTLITE" -readonly "$GDB" "SELECT dolt_default_branch();")
dltest_assert_equal "readonly_getter_allowed" "$out" "main"
run_test "readonly_default_unchanged" "SELECT dolt_default_branch();" "main" "$GDB"

# 3. Detached HEAD guard: 1-arg rejected, 0-arg allowed
HEAD_HASH=$("$DOLTLITE" "$GDB" "SELECT commit_hash FROM dolt_log LIMIT 1;")
run_test_error_match "detached_setter_rejected" \
  "SELECT dolt_default_branch('feat');" "detached head" "$GDB/$HEAD_HASH"
run_test "detached_getter_allowed" "SELECT dolt_default_branch();" "main" "$GDB/$HEAD_HASH"
run_test "detached_default_unchanged" "SELECT dolt_default_branch();" "main" "$GDB"

# 4. Transaction sealing inside BEGIN: seals enclosing txn (matching dolt_tag / dolt_branch)
run_test "txn_seal_commits_enclosing_writes" "
BEGIN;
INSERT INTO t VALUES(99);
SELECT dolt_default_branch('feat');
ROLLBACK;
SELECT COUNT(*) FROM t WHERE id=99;
" "0
1" "$GDB"
run_test "txn_seal_updates_default" "SELECT dolt_default_branch();" "feat" "$GDB"
run_test "txn_seal_persists_on_main_across_reopen" "
SELECT dolt_checkout('main');
SELECT COUNT(*) FROM t WHERE id=99;
" "0
1" "$GDB"

# 5. Deferred FK precheck inside BEGIN: refuses before mutating refs
run_test_error_match "deferred_fk_precheck_rejected" "
PRAGMA foreign_keys = ON;
BEGIN;
INSERT INTO child VALUES(1, 999);
SELECT dolt_default_branch('main');
ROLLBACK;
" "FOREIGN KEY|constraint" "$GDB"
run_test "deferred_fk_precheck_default_unchanged" "SELECT dolt_default_branch();" "feat" "$GDB"

# 6. Issue #6346: 0-arg dolt_default_branch() refreshes refs on read-only,
# PRAGMA query_only=ON, and detached connections so peer updates are visible.
"$DOLTLITE" "$GDB" "SELECT dolt_default_branch('main');" >/dev/null
out=$("$DOLTLITE" -readonly "$GDB" <<EOF
SELECT dolt_default_branch();
.shell "$DOLTLITE" "$GDB" "SELECT dolt_default_branch('feat');" >/dev/null
SELECT dolt_default_branch();
EOF
)
dltest_assert_equal "readonly_sees_peer_default_update" "$out" "main
feat"

"$DOLTLITE" "$GDB" "SELECT dolt_default_branch('main');" >/dev/null
out=$("$DOLTLITE" "$GDB" <<EOF
PRAGMA query_only=ON;
SELECT dolt_default_branch();
.shell "$DOLTLITE" "$GDB" "SELECT dolt_default_branch('feat');" >/dev/null
SELECT dolt_default_branch();
EOF
)
dltest_assert_equal "query_only_sees_peer_default_update" "$out" "main
feat"

"$DOLTLITE" "$GDB" "SELECT dolt_default_branch('main');" >/dev/null
out=$("$DOLTLITE" "$GDB/$HEAD_HASH" <<EOF
SELECT dolt_default_branch();
.shell "$DOLTLITE" "$GDB" "SELECT dolt_default_branch('feat');" >/dev/null
SELECT dolt_default_branch();
EOF
)
dltest_assert_equal "detached_sees_peer_default_update" "$out" "main
feat"

dltest_finish
