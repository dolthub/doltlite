#!/bin/bash

# Migrates the frozen version 12 corpus with doltlite-migrate.
#
#   doltlite_migrate_test.sh <current doltlite> <v12 doltlite> \
#       [doltlite-migrate] [current libdoltlite] [v12 libdoltlite]
#
# The v12 library is from a version 12 build; the current engine cannot read
# the corpus itself, which is the point of doltlite-migrate.

set -u

NEW="${1:?usage: doltlite_migrate_test.sh <current doltlite> <v12 doltlite> [doltlite-migrate] [new lib] [old lib]}"
OLD="${2:?usage: doltlite_migrate_test.sh <current doltlite> <v12 doltlite> [doltlite-migrate] [new lib] [old lib]}"
MIG="${3:-$(dirname "$NEW")/doltlite-migrate}"
if [ "$(uname -s)" = "Darwin" ]; then
  LIBEXT="dylib"
else
  LIBEXT="so"
fi
NEW_LIB="${4:-$(dirname "$NEW")/libdoltlite.$LIBEXT}"
OLD_LIB="${5:-$(dirname "$OLD")/libdoltlite.$LIBEXT}"

DIR="$(cd "$(dirname "$0")" && pwd)"
CORPUS="$DIR/format-corpus/v12/seed.db"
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

sha() { python3 -c "import hashlib,sys; print(hashlib.sha256(open(sys.argv[1],'rb').read()).hexdigest())" "$1"; }

out=$("$NEW" "$CORPUS" "SELECT 1;" 2>&1)
case "$out" in
  *"not a database"*) pass=$((pass+1)) ;;
  *) fail=$((fail+1)); FAILED_NAMES="$FAILED_NAMES current_engine_refuses_v12"
     echo "  FAIL: current_engine_refuses_v12: $out" ;;
esac

before=$(sha "$CORPUS")
for run in a b; do
  mkdir "$TMPROOT/$run"
  cp "$CORPUS" "$TMPROOT/$run/old.db"
  "$MIG" --old-lib "$OLD_LIB" --new-lib "$NEW_LIB" --verify all --quiet \
    "$TMPROOT/$run/old.db" "$TMPROOT/$run/new.db" 2>"$TMPROOT/$run/err"
  check "migrate_${run}_exit" "0" "$?"
done
check "source_file_untouched" "$before" "$(sha "$TMPROOT/a/old.db")"

A="$TMPROOT/a/new.db"
check "reports_what_it_skipped" \
  "not migrated: rebase in progress on rebase_source
not migrated: constraint violations recorded on violations" "$(cat "$TMPROOT/a/err")"

check "branches" "feature main rebase_source violations workspace" \
  "$("$NEW" "$A" "SELECT group_concat(name, ' ') FROM (SELECT name FROM dolt_branches ORDER BY name);")"
check "tags" "v12-base:Format Tagger:annotated format baseline v12-merge:Merge Tagger:annotated merge result" \
  "$("$NEW" "$A" "SELECT group_concat(tag_name||':'||tagger||':'||message, ' ') FROM (SELECT * FROM dolt_tags ORDER BY tag_name);")"
tag_meta="SELECT group_concat(tag_name||'|'||tagger||'|'||email||'|'||date||'|'||message, ';') FROM (SELECT * FROM dolt_tags ORDER BY tag_name)"
check "tag_timestamps_preserved" "$("$OLD" "$TMPROOT/a/old.db" "$tag_meta;")" "$("$NEW" "$A" "$tag_meta;")"
check "remote" "origin" "$("$NEW" "$A" "SELECT name FROM dolt_remotes;")"
check "integrity" "ok" "$("$NEW" "$A" "PRAGMA integrity_check;")"

old_log="SELECT group_concat(committer||'|'||email||'|'||date||'|'||message, ';') FROM dolt_log"
check "log_metadata_preserved" "$("$OLD" "$TMPROOT/a/old.db" "$old_log;")" "$("$NEW" "$A" "$old_log;")"

check "merge_commit_keeps_both_parents" "2" \
  "$("$NEW" "$A" "SELECT max(n) FROM (SELECT count(*) AS n FROM dolt_commit_ancestors GROUP BY commit_hash);")"

status="SELECT group_concat(table_name||':'||staged||':'||status, ' ') FROM (SELECT * FROM dolt_status ORDER BY 1, 2)"
check "staged_and_working_changes_preserved" \
  "$("$OLD" "$TMPROOT/a/old.db/workspace" "$status;")" "$("$NEW" "$A/workspace" "$status;")"

tips="SELECT group_concat(name||'='||hash, ' ') FROM (SELECT name, hash FROM dolt_branches ORDER BY name)"
check "two_runs_give_the_same_commits" "$("$NEW" "$A" "$tips;")" "$("$NEW" "$TMPROOT/b/new.db" "$tips;")"
check "commit_map_lists_every_commit" "8" "$(wc -l < "$A.commit-map.tsv" | tr -d ' ')"

"$NEW" "$A" "CREATE TABLE after_migrate(id INTEGER PRIMARY KEY); SELECT dolt_commit('-Am', 'after'); SELECT dolt_gc();" >/dev/null 2>&1
check "migrated_file_commits_and_collects" "ok" "$("$NEW" "$A" "PRAGMA integrity_check;")"

# Auto-discovery via symlink + libexec/doltlite layout (Homebrew / install.sh / .deb):
# place libdoltlite-v12 in ../libexec/doltlite and libdoltlite in ../lib, invoke via
# a symlink from another directory with zero --old-lib / --new-lib flags.
AUTO="$TMPROOT/auto"
mkdir -p "$AUTO/prefix/bin" "$AUTO/prefix/libexec/doltlite" "$AUTO/prefix/lib" "$AUTO/linkdir"
cp "$MIG" "$AUTO/prefix/bin/doltlite-migrate"
cp "$OLD_LIB" "$AUTO/prefix/libexec/doltlite/libdoltlite-v12.$LIBEXT"
cp "$NEW_LIB" "$AUTO/prefix/lib/libdoltlite.$LIBEXT"
ln -s "$AUTO/prefix/bin/doltlite-migrate" "$AUTO/linkdir/doltlite-migrate"
cp "$CORPUS" "$AUTO/old.db"
"$AUTO/linkdir/doltlite-migrate" --verify tips --quiet "$AUTO/old.db" "$AUTO/out.db" 2>"$AUTO/err"
check "autodiscovery_exit" "0" "$?"
check "autodiscovery_matches_explicit" "$("$NEW" "$TMPROOT/b/new.db" "$tips;")" "$("$NEW" "$AUTO/out.db" "$tips;")"

# Edge cases: generated columns, COLLATE NOCASE ties, historical CHECK constraint
# violation, branch named dolt_migrate_scratch, tagger with ')' and preserved date,
# and partial-output cleanup on failure.
E="$TMPROOT/edges"
mkdir "$E"
"$OLD" "$E/old.db" "CREATE TABLE gen(id INTEGER PRIMARY KEY, a INT, g INT GENERATED ALWAYS AS (a*2) STORED, name TEXT COLLATE NOCASE);
INSERT INTO gen(id, a, name) VALUES(1, 10, 'abc'), (2, 10, 'ABC');
CREATE TABLE chk(id INTEGER PRIMARY KEY, v INT CHECK(v > 0));
PRAGMA ignore_check_constraints = ON;
INSERT INTO chk VALUES(1, -5);
PRAGMA ignore_check_constraints = OFF;
SELECT dolt_commit('-Am', 'edges');
SELECT dolt_config('user.name', 'Release Bot (CI)');
SELECT dolt_config('user.email', 'ci@example.com');
SELECT dolt_tag('v-ci', '-m', 'ci build');
SELECT dolt_config('user.name', '');
SELECT dolt_config('user.email', '');
SELECT dolt_tag('v-empty-v12', '-m', 'empty tagger');
SELECT dolt_checkout('-b', 'dolt_migrate_scratch');
INSERT INTO gen(id, a, name) VALUES(3, 20, 'xyz');
SELECT dolt_commit('-Am', 'scratch branch commit');
SELECT dolt_checkout('main');" >/dev/null 2>&1
"$MIG" --old-lib "$OLD_LIB" --new-lib "$NEW_LIB" --verify all --quiet \
  "$E/old.db" "$E/new.db" 2>"$E/err"
check "migrate_edges_exit" "0" "$?"
check "edges_check_violation_preserved" "1|-5" "$("$NEW" "$E/new.db" "SELECT id, v FROM chk;")"
check "edges_generated_and_nocase" "1|10|20|abc
2|10|20|ABC" "$("$NEW" "$E/new.db" "SELECT id, a, g, name FROM gen ORDER BY id;")"
check "edges_scratch_branch_preserved" "dolt_migrate_scratch main" \
  "$("$NEW" "$E/new.db" "SELECT group_concat(name, ' ') FROM (SELECT name FROM dolt_branches ORDER BY name);")"
check "edges_tags_paren_and_empty_preserved" "$("$OLD" "$E/old.db" "$tag_meta;")" "$("$NEW" "$E/new.db" "$tag_meta;")"

# Direct dolt_migrate_tag test: empty tagger and explicit historical timestamp.
"$NEW" "$E/tagtest.db" "CREATE TABLE t(x); SELECT dolt_commit('-Am', 'init');
SELECT dolt_migrate_tag('v-empty', dolt_hashof('HEAD'), '', '', 1700000000, 'lightweight');" >/dev/null 2>&1
check "dolt_migrate_tag_empty_tagger" "v-empty|||1700000000|lightweight" \
  "$("$NEW" "$E/tagtest.db" "SELECT tag_name||'|'||tagger||'|'||email||'|'||CAST(strftime('%s',date) AS INTEGER)||'|'||message FROM dolt_tags;")"

# Failure mid-migration removes partial <new.db> instead of leaving it behind.
"$MIG" --old-lib "$OLD_LIB" --new-lib "$NEW_LIB" --verify none --quiet \
  --commit-map "$E/no-such-dir/map.tsv" "$E/old.db" "$E/failed.db" >/dev/null 2>&1
check "failed_migration_exits_nonzero" "1" "$?"
check "failed_migration_cleans_new_db" "absent" "$([ -e "$E/failed.db" ] && echo present || echo absent)"

# Bytes a text pipe would change, and triggers a replay must not fire.
B="$TMPROOT/bytes"
mkdir "$B"
"$OLD" "$B/old.db" "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE audit(n INTEGER PRIMARY KEY AUTOINCREMENT, what TEXT);
CREATE TABLE guard(id INTEGER PRIMARY KEY);
CREATE TRIGGER t_ai AFTER INSERT ON t BEGIN INSERT INTO audit(what) VALUES('ins '||new.id); END;
SELECT dolt_commit('-Am','schema');
INSERT INTO t VALUES(1, 'line1'||char(13)||char(10)||'line2');
INSERT INTO t VALUES(2, CAST(x'c3285aff' AS TEXT));
INSERT INTO guard VALUES(1);
CREATE TRIGGER g_bi BEFORE INSERT ON guard BEGIN SELECT RAISE(ABORT,'guard full'); END;
SELECT dolt_commit('-Am','crlf'||char(13)||char(10)||'message');
SELECT dolt_tag('v1','-m','tag'||char(13)||char(10)||'message');" >/dev/null 2>&1
"$MIG" --old-lib "$OLD_LIB" --new-lib "$NEW_LIB" --verify all --quiet \
  "$B/old.db" "$B/new.db" 2>"$B/err"
check "migrate_bytes_exit" "0" "$?"
check "text_bytes_and_messages_survive" "6C696E65310D0A6C696E6532
C3285AFF
2
63726C660D0A6D657373616765
7461670D0A6D657373616765" "$("$NEW" "$B/new.db" "SELECT hex(v) FROM t ORDER BY id;
SELECT count(*) FROM audit;
SELECT hex(message) FROM dolt_log LIMIT 1;
SELECT hex(message) FROM dolt_tags;" 2>&1)"

# Remote-to-remote workflow: --from-remote clones a multi-branch v12 file://
# remote, materializes ALL remote branches & tags (no silent branch loss),
# migrates to v13, and --push pushes every branch & tag to a fresh v13 remote.
R="$TMPROOT/remote"
mkdir -p "$R"
"$OLD" "$R/v12-origin.db" "CREATE TABLE items(id INTEGER PRIMARY KEY, val TEXT);
INSERT INTO items VALUES(1, 'main-row');
SELECT dolt_commit('-Am', 'init');
SELECT dolt_tag('v1.0', '-m', 'first release');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO items VALUES(2, 'feat-row');
SELECT dolt_commit('-Am', 'feat commit');
SELECT dolt_checkout('main');" >/dev/null 2>&1
"$NEW" "$R/v13-origin.db" "SELECT dolt_version();" >/dev/null 2>&1

"$MIG" --old-lib "$OLD_LIB" --new-lib "$NEW_LIB" --verify tips --quiet \
  --from-remote "file://$R/v12-origin.db" \
  --push "file://$R/v13-origin.db" \
  "$R/migrated.db" 2>"$R/err"
check "from_remote_and_push_exit" "0" "$?"
check "from_remote_kept_all_branches" "feat main" \
  "$("$NEW" "$R/migrated.db" "SELECT group_concat(name, ' ') FROM (SELECT name FROM dolt_branches ORDER BY name);")"
check "from_remote_repointed_origin" "file://$R/v13-origin.db" \
  "$("$NEW" "$R/migrated.db" "SELECT url FROM dolt_remotes WHERE name='origin';")"
check "push_landed_all_branches" "feat main" \
  "$("$NEW" "$R/v13-origin.db" "SELECT group_concat(name, ' ') FROM (SELECT name FROM dolt_branches ORDER BY name);")"
check "push_landed_tags" "v1.0" \
  "$("$NEW" "$R/v13-origin.db" "SELECT tag_name FROM dolt_tags;")"
check "push_feat_data_intact" "1|main-row
2|feat-row" \
  "$("$NEW" "$R/v13-origin.db/feat" "SELECT id, val FROM items ORDER BY id;")"

# Refuses migrating when source and target formats match unless --force-same-format.
"$MIG" --old-lib "$NEW_LIB" --new-lib "$NEW_LIB" --quiet "$A" "$TMPROOT/same.db" >/dev/null 2>&1
check "refuses_same_format_by_default" "1" "$?"
"$MIG" --old-lib "$NEW_LIB" --new-lib "$NEW_LIB" --force-same-format --quiet "$A" "$TMPROOT/same.db" >/dev/null 2>&1
check "force_same_format_succeeds" "0" "$?"

echo
echo "doltlite_migrate_test: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
