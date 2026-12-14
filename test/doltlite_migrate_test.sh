#!/bin/bash

# Migrates the frozen version 12 corpus with tool/doltlite-migrate.py.
#
#   doltlite_migrate_test.sh <current doltlite> <doltlite that reads version 12>
#
# The second binary is a version 12 release build; this engine cannot read the
# corpus itself, which is the point of the tool.

set -u

NEW="${1:?usage: doltlite_migrate_test.sh <current doltlite> <version 12 doltlite>}"
OLD="${2:?usage: doltlite_migrate_test.sh <current doltlite> <version 12 doltlite>}"
DIR="$(cd "$(dirname "$0")" && pwd)"
TOOL="$DIR/../tool/doltlite-migrate.py"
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
  python3 "$TOOL" --old-binary "$OLD" --new-binary "$NEW" --verify all --quiet \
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
python3 "$TOOL" --old-binary "$OLD" --new-binary "$NEW" --verify all --quiet \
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

echo
echo "doltlite_migrate_test: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
