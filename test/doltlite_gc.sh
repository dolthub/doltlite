#!/bin/bash
DLTEST_STRIP_CR=1
. "$(dirname "$0")/lib/doltlite_test_common.sh"
db_size() { local s=0; for f in "$1" "${1}-wal"; do [ -f "$f" ] && s=$((s + $(stat -f%z "$f" 2>/dev/null || stat -c%s "$f" 2>/dev/null))); done; echo $s; }
db_rm() { rm -f "$1" "${1}-wal" "${1}-lock"; }

echo "=== Doltlite Garbage Collection Tests ==="
echo ""

DB="$DLTEST_TMPDIR/test_gc_clean.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "gc_clean" "SELECT dolt_gc();" "0 chunks removed" "$DB"
run_test "gc_clean_data" "SELECT count(*) FROM t;" "1" "$DB"
run_test "gc_clean_log" "SELECT count(*) FROM dolt_log;" "2" "$DB"

nFiles=$(ls "$DB"* 2>/dev/null | grep -v -- '-lock$' | wc -l | tr -d ' ')
if [ "$nFiles" = "1" ]; then PASS=$((PASS+1))
else FAIL=$((FAIL+1)); ERRORS="$ERRORS\nFAIL: gc_single_file\n  expected: 1 file\n  got:      $nFiles files"; fi

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_multi.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
INSERT INTO t VALUES(3,'c');
SELECT dolt_commit('-A','-m','c3');" | $DOLTLITE "$DB" > /dev/null 2>&1

SIZE_BEFORE=$(db_size "$DB")

run_test_match "gc_multi_result" "SELECT dolt_gc();" "chunks removed.*chunks kept" "$DB"

SIZE_AFTER=$(db_size "$DB")

if [ "$SIZE_AFTER" -le "$SIZE_BEFORE" ]; then PASS=$((PASS+1)); else FAIL=$((FAIL+1)); ERRORS="$ERRORS\nFAIL: gc_multi_smaller\n  before: $SIZE_BEFORE\n  after:  $SIZE_AFTER"; fi

run_test "gc_multi_count" "SELECT count(*) FROM t;" "3" "$DB"
run_test "gc_multi_log" "SELECT count(*) FROM dolt_log;" "4" "$DB"
run_test "gc_multi_val" "SELECT v FROM t WHERE id=3;" "c" "$DB"

run_test "gc_multi_reopen_count" "SELECT count(*) FROM t;" "3" "$DB"
run_test "gc_multi_reopen_log" "SELECT count(*) FROM dolt_log;" "4" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_102_byte_commit.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init','--author','beads <beads@local>');
UPDATE t SET v='b' WHERE id=1;
SELECT dolt_commit('-A','-m','gc update bead td-wisp-gmg4agp','--author','beads <beads@local>');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "gc_102_byte_commit" "SELECT dolt_gc();" "chunks" "$DB"
run_test "gc_102_byte_commit_integrity" "PRAGMA integrity_check;" "ok" "$DB"
run_test "gc_102_byte_commit_log" "SELECT count(*) FROM dolt_log;" "3" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_branch.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_branch('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_checkout('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_connect_branch('feat');
INSERT INTO t VALUES(100,'feat_only');
SELECT dolt_commit('-A','-m','feat commit');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

SIZE_WITH_BRANCH=$(db_size "$DB")

echo "SELECT dolt_branch('-d','feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "gc_branch_result" "SELECT dolt_gc();" "chunks removed" "$DB"

SIZE_AFTER_GC=$(db_size "$DB")

if [ "$SIZE_AFTER_GC" -lt "$SIZE_WITH_BRANCH" ]; then PASS=$((PASS+1)); else FAIL=$((FAIL+1)); ERRORS="$ERRORS\nFAIL: gc_branch_smaller\n  with_branch: $SIZE_WITH_BRANCH\n  after_gc:    $SIZE_AFTER_GC"; fi

run_test "gc_branch_data" "SELECT count(*) FROM t;" "1" "$DB"
run_test "gc_branch_val" "SELECT v FROM t WHERE id=1;" "a" "$DB"
run_test "gc_branch_log" "SELECT count(*) FROM dolt_log;" "2" "$DB"

run_test "gc_branch_no_feat" "SELECT count(*) FROM t WHERE id=100;" "0" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_preserve.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'main_data');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_branch('dev');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_checkout('dev');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_connect_branch('dev');
INSERT INTO t VALUES(2,'dev_data');
SELECT dolt_commit('-A','-m','dev commit');" | $DOLTLITE "$DB" > /dev/null 2>&1
echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_tag('v1.0');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "gc_preserve_branches" "SELECT count(*) FROM dolt_branches;" "2" "$DB"

run_test "gc_preserve_tags" "SELECT count(*) FROM dolt_tags;" "1" "$DB"

echo "SELECT dolt_checkout('dev');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "gc_preserve_dev" "SELECT dolt_connect_branch('dev'); SELECT count(*) FROM t;" "0
2" "$DB"

echo "SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "gc_preserve_reopen_main" "SELECT count(*) FROM t;" "1" "$DB"
run_test "gc_preserve_reopen_tags" "SELECT count(*) FROM dolt_tags;" "1" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_updates.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v0');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

for i in $(seq 1 20); do
  echo "UPDATE t SET v='v$i' WHERE id=1;
SELECT dolt_commit('-A','-m','update $i');" | $DOLTLITE "$DB" > /dev/null 2>&1
done

SIZE_BEFORE=$(db_size "$DB")

run_test_match "gc_updates_result" "SELECT dolt_gc();" "chunks removed" "$DB"

SIZE_AFTER=$(db_size "$DB")

if [ "$SIZE_AFTER" -le "$SIZE_BEFORE" ]; then PASS=$((PASS+1)); else FAIL=$((FAIL+1)); ERRORS="$ERRORS\nFAIL: gc_updates_smaller\n  before: $SIZE_BEFORE\n  after:  $SIZE_AFTER"; fi

run_test "gc_updates_val" "SELECT v FROM t WHERE id=1;" "v20" "$DB"
run_test "gc_updates_log" "SELECT count(*) FROM dolt_log;" "22" "$DB"

run_test_match "gc_updates_first_msg" \
  "SELECT message FROM dolt_log LIMIT 1;" "update 20" "$DB"

db_rm "$DB"

case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*) ;;
  *)
    REMOTE="$DLTEST_TMPDIR/test_gc_tracking_remote.db"
    LOCAL="$DLTEST_TMPDIR/test_gc_tracking_local.db"
    db_rm "$REMOTE"; db_rm "$LOCAL"
    echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'base');
SELECT dolt_commit('-A','-m','base');" | $DOLTLITE "$REMOTE" > /dev/null 2>&1
    echo "SELECT dolt_clone('file://$REMOTE');" | $DOLTLITE "$LOCAL" > /dev/null 2>&1
    echo "INSERT INTO t VALUES(2,'remote_only');
SELECT dolt_commit('-A','-m','remote only');" | $DOLTLITE "$REMOTE" > /dev/null 2>&1
    echo "SELECT dolt_fetch('origin','main');" | $DOLTLITE "$LOCAL" > /dev/null 2>&1

    run_test_match "gc_tracking_result" "SELECT dolt_gc();" "chunks" "$LOCAL"
    run_test "gc_tracking_integrity" "PRAGMA integrity_check;" "ok" "$LOCAL"
    run_test_match "gc_tracking_pull_fast_forwards" \
      "SELECT dolt_pull('origin','main'); SELECT count(*) FROM t;" \
      "2$" "$LOCAL"

    db_rm "$REMOTE"; db_rm "$LOCAL"
    ;;
esac

run_test_match "gc_memory" \
  "SELECT dolt_gc();" "in-memory" ":memory:"

DB="$DLTEST_TMPDIR/test_gc_diff.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "gc_diff_works" \
  "SELECT coalesce(sum(rows_added + rows_deleted + rows_modified), 0) FROM dolt_diff_stat((SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1), (SELECT commit_hash FROM dolt_log LIMIT 1), 't');" \
  "^[1-9]" "$DB"

echo "INSERT INTO t VALUES(3,'c');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "gc_diff_working" "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" "1" "$DB"

echo "SELECT dolt_reset('--hard');" | $DOLTLITE "$DB" > /dev/null 2>&1
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_merge.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
INSERT INTO t VALUES(3,'main');
SELECT dolt_commit('-A','-m','main');
SELECT dolt_merge('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_branch('-d','feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "gc_merge_result" "SELECT dolt_gc();" "chunks" "$DB"

run_test "gc_merge_count" "SELECT count(*) FROM t;" "3" "$DB"
run_test_match "gc_merge_log" "SELECT message FROM dolt_log LIMIT 1;" "Merge" "$DB"

run_test "gc_merge_reopen" "SELECT count(*) FROM t;" "3" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_cprv.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'init');
SELECT dolt_commit('-A','-m','init');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(2,'feat_row');
SELECT dolt_commit('-A','-m','feat add');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_cherry_pick('feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_revert((SELECT commit_hash FROM dolt_log LIMIT 1));" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "gc_cprv_result" "SELECT dolt_gc();" "chunks" "$DB"

run_test "gc_cprv_count" "SELECT count(*) FROM t;" "1" "$DB"
run_test "gc_cprv_log" "SELECT count(*) FROM dolt_log;" "4" "$DB"

run_test "gc_cprv_reopen" "SELECT count(*) FROM t;" "1" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_tables.db"; db_rm "$DB"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE c(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO a VALUES(1,'a1');
INSERT INTO b VALUES(1,'b1');
INSERT INTO c VALUES(1,'c1');
SELECT dolt_commit('-A','-m','init');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "INSERT INTO a VALUES(2,'a2');
INSERT INTO b VALUES(2,'b2');
INSERT INTO c VALUES(2,'c2');
SELECT dolt_commit('-A','-m','add more');" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test_match "gc_tables_result" "SELECT dolt_gc();" "chunks" "$DB"

run_test "gc_tables_a" "SELECT count(*) FROM a;" "2" "$DB"
run_test "gc_tables_b" "SELECT count(*) FROM b;" "2" "$DB"
run_test "gc_tables_c" "SELECT count(*) FROM c;" "2" "$DB"

run_test "gc_tables_reopen_a" "SELECT count(*) FROM a;" "2" "$DB"
run_test "gc_tables_reopen_b" "SELECT count(*) FROM b;" "2" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_schema_rootpages.db"; db_rm "$DB"
echo "PRAGMA foreign_keys=ON;
CREATE TABLE a(
  id TEXT PRIMARY KEY,
  x TEXT NOT NULL
);
CREATE TABLE b(
  id TEXT PRIMARY KEY,
  a_id TEXT NOT NULL REFERENCES a(id),
  y TEXT NOT NULL
);
CREATE TABLE c(
  a_id TEXT NOT NULL REFERENCES a(id),
  b_id TEXT NOT NULL REFERENCES b(id),
  y TEXT NOT NULL,
  z INTEGER NOT NULL CHECK(z >= 0),
  PRIMARY KEY(a_id,b_id)
) WITHOUT ROWID;
CREATE INDEX idx_b_a ON b(a_id);
CREATE INDEX idx_c_y ON c(y);
SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "gc_schema_rootpage_reopen" \
  "SELECT count(*) FROM sqlite_master WHERE name='idx_c_y';" "1" "$DB"
run_test_match "gc_schema_rootpage_second_gc" \
  "SELECT dolt_gc();" "chunks" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_idem.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test_match "gc_idem_second" "SELECT dolt_gc();" "0 chunks removed" "$DB"
run_test "gc_idem_data" "SELECT count(*) FROM t;" "2" "$DB"

db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_taghist.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'v1');
SELECT dolt_commit('-A','-m','release v1');
SELECT dolt_tag('v1.0');
INSERT INTO t VALUES(2,'v2');
SELECT dolt_commit('-A','-m','release v2');
SELECT dolt_tag('v2.0');
INSERT INTO t VALUES(3,'v3');
SELECT dolt_commit('-A','-m','release v3');" | $DOLTLITE "$DB" > /dev/null 2>&1

echo "SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1

run_test "gc_taghist_tags" "SELECT count(*) FROM dolt_tags;" "2" "$DB"
run_test "gc_taghist_data" "SELECT count(*) FROM t;" "3" "$DB"

run_test_match "gc_taghist_diff" \
  "SELECT coalesce(sum(rows_added + rows_deleted + rows_modified), 0) FROM dolt_diff_stat((SELECT tag_hash FROM dolt_tags WHERE tag_name='v1.0'), (SELECT tag_hash FROM dolt_tags WHERE tag_name='v2.0'), 't');" \
  "^[1-9]" "$DB"

db_rm "$DB"

# Mark failure must name the chunk (hash, source, rc). Flip the first WAL tag to make later chunks unreachable.
DB="$DLTEST_TMPDIR/test_gc_mark_diag.db"; db_rm "$DB"
dltest_expect_integrity "$DB" 'skip:deliberately damaged WAL tag'
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','seed');" | $DOLTLITE "$DB" > /dev/null 2>&1
printf '\xff' | dd of="$DB" bs=1 seek=192 conv=notrunc 2>/dev/null

run_test_error_match "gc_mark_failure_names_missing_chunk" \
  "SELECT dolt_gc();" \
  "missing chunk [0-9a-f]{40}.*source=.*rc=" \
  "$DB"

db_rm "$DB"

# A second connection stays on the file while GC replaces it. POSIX can
# unlink an open inode; Windows cannot reliably replace a file another
# handle still holds. Either way the committed rows stay readable, and
# after the peer closes, GC can replace.
DB="$DLTEST_TMPDIR/test_gc_rename_open.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a');
SELECT dolt_commit('-A','-m','c1');
INSERT INTO t VALUES(2,'b');
SELECT dolt_commit('-A','-m','c2');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
INSERT INTO t VALUES(3,'c');
SELECT dolt_commit('-A','-m','feat');
SELECT dolt_checkout('main');
SELECT dolt_branch('-d','feat');" | $DOLTLITE "$DB" > /dev/null 2>&1

READER_OUT="$DLTEST_TMPDIR/test_gc_rename_open_reader.out"
GC_OUT="$DLTEST_TMPDIR/test_gc_rename_open_gc.out"
(
  echo "BEGIN;"
  echo "SELECT count(*) FROM t;"
  sleep 2
  echo "SELECT count(*) FROM t;"
  echo "COMMIT;"
) | $DOLTLITE "$DB" > "$READER_OUT" 2>&1 &
READER_PID=$!
sleep 0.3
echo "SELECT dolt_gc(); SELECT count(*) FROM t; PRAGMA integrity_check;" \
  | $DOLTLITE "$DB" > "$GC_OUT" 2>&1
wait "$READER_PID"

gc_replaced=0
grep -qE 'chunks (removed|kept)|0 chunks removed' "$GC_OUT" && gc_replaced=1
case "$(uname -s 2>/dev/null || echo unknown)" in
  MINGW*|MSYS*|CYGWIN*)
    if [ "$gc_replaced" = 1 ] || grep -q 'gc sweep phase failed' "$GC_OUT"; then
      PASS=$((PASS+1))
    else
      FAIL=$((FAIL+1))
      ERRORS="$ERRORS\nFAIL: gc_rename_over_open_gc\n  got: $(tr '\n' '|' < "$GC_OUT")"
    fi
    ;;
  *)
    if [ "$gc_replaced" = 1 ]; then
      PASS=$((PASS+1))
    else
      FAIL=$((FAIL+1))
      ERRORS="$ERRORS\nFAIL: gc_rename_over_open_gc\n  got: $(tr '\n' '|' < "$GC_OUT")"
    fi
    ;;
esac
run_test "gc_rename_over_open_rows" "SELECT count(*) FROM t;" "2" "$DB"
run_test "gc_rename_over_open_integrity" "PRAGMA integrity_check;" "ok" "$DB"
run_test_match "gc_rename_over_open_retry" "SELECT dolt_gc();" "chunks" "$DB"
rm -f "$READER_OUT" "$GC_OUT"
db_rm "$DB"

# VACUUM INTO renames the copy over its output path, so closing the handle
# logs through the output filename; that name must outlive the handle
# (a use-after-free under ASAN otherwise).
# MSYS translates argv paths, but not the VACUUM INTO path inside SQL.
VACUUM_TMP=$(mktemp -d ./.doltlite-gc-vacuum.XXXXXX) || exit 1
dltest_on_exit 'rm -rf "$VACUUM_TMP"'
DB="$VACUUM_TMP/source.db"; COPY="$VACUUM_TMP/copy.db"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1,'a'),(2,'b');
SELECT dolt_commit('-A','-m','seed');" | $DOLTLITE "$DB" > /dev/null 2>&1
run_test "vacuum_into_name_outlives_handle" \
  "VACUUM INTO '$COPY'; SELECT count(*) FROM t;" \
  "2" "$DB"
run_test "gc_vacuum_into_copy_readable" "SELECT count(*) FROM t;" "2" "$COPY"
run_test_error_match "vacuum_into_missing_parent" \
  "VACUUM INTO '$VACUUM_TMP/no-such-dir/x.db';" \
  "unable to open database: $VACUUM_TMP/no-such-dir/x.db" "$DB"
mkdir -p "$VACUUM_TMP/adir"
run_test_error_match "vacuum_into_directory" \
  "VACUUM INTO '$VACUUM_TMP/adir';" \
  "unable to open database: $VACUUM_TMP/adir" "$DB"
PARENT="$VACUUM_TMP/ro"
mkdir -p "$PARENT"
chmod a-w "$PARENT" 2>/dev/null || true
if [ ! -w "$PARENT" ]; then
  run_test_error_match "vacuum_into_unwritable" \
    "VACUUM INTO '$PARENT/x.db';" \
    "unable to open database: $PARENT/x.db" "$DB"
fi
chmod u+w "$PARENT" 2>/dev/null || true
run_test "vacuum_into_empty" "VACUUM INTO ''; SELECT count(*) FROM t;" "2" "$DB"
run_test "vacuum_into_empty_keeps_copy" "SELECT count(*) FROM t;" "2" "$COPY"
LEFT=$(find "$VACUUM_TMP" \( -name 'source.db-vacuum-*' -o -name '.source.db-vacuum-*-lock' \) -print | wc -l | tr -d '[:space:]')
dltest_assert_equal "vacuum_into_empty_no_temp" "$LEFT" "0"
db_rm "$DB"; db_rm "$COPY"

# A connection that first sees a peer's file replacement while a third
# connection holds the graph lock must still adopt it (proof by branch tip)
# or report BUSY when proof needs the lock, never go stale and read-only.
DB="$VACUUM_TMP/moved_busy.db"
for maint in "VACUUM" "SELECT dolt_gc()" "SELECT dolt_commit('-a','--amend','-m','one'); SELECT dolt_gc()"; do
  db_rm "$DB"
  out=$($DOLTLITE "$DB" 2>&1 <<SQL
CREATE TABLE t(id INTEGER PRIMARY KEY, v);
INSERT INTO t VALUES(1,1);
SELECT dolt_commit('-Am','one');
.connection 1
.open $DB
SELECT count(*) FROM t;
.connection 0
INSERT INTO t VALUES(2,2);
SELECT dolt_commit('-Am','two');
$maint;
BEGIN IMMEDIATE;
.connection 1
SELECT 'during', count(*) FROM t;
SELECT dolt_commit('--allow-empty','-m','b');
.connection 0
COMMIT;
.connection 1
SELECT 'after', count(*) FROM t;
SQL
)
  label=$(echo "$maint" | tr -cd '[:alnum:]_' | cut -c1-40)
  case "$out" in
    *readonly*) dltest_fail "gc_moved_while_locked_not_readonly_$label" "  got: $out" ;;
    *) dltest_pass "gc_moved_while_locked_not_readonly_$label" ;;
  esac
  case "$out" in
    *"after|2"*) dltest_pass "gc_moved_while_locked_adopts_after_$label" ;;
    *) dltest_fail "gc_moved_while_locked_adopts_after_$label" "  got: $out" ;;
  esac
  case "$maint" in
    *amend*) ;;
    *) case "$out" in
         *"during|2"*) dltest_pass "gc_moved_while_locked_reads_fresh_$label" ;;
         *) dltest_fail "gc_moved_while_locked_reads_fresh_$label" "  got: $out" ;;
       esac ;;
  esac
done
db_rm "$DB"

DB="$DLTEST_TMPDIR/test_gc_layout.db"; db_rm "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB);
WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x+1 FROM c WHERE x<20000)
INSERT INTO t SELECT x, randomblob(200) FROM c;
SELECT dolt_commit('-Am','seed');
SELECT dolt_checkout('-b','junk');
UPDATE t SET v=randomblob(200) WHERE id%2=0;
SELECT dolt_commit('-am','junk');
SELECT dolt_checkout('main');
SELECT dolt_branch('-D','junk');" | $DOLTLITE "$DB" > /dev/null 2>&1
scan_chunk_reads() {
  $DOLTLITE "$1" "SELECT sum(value) FROM dolt_engine_stats WHERE reset=1;
SELECT sum(length(v)) FROM t;
SELECT value FROM dolt_engine_stats WHERE name='chunk_read';" 2>&1 | tail -1
}
preReads=$(scan_chunk_reads "$DB")
echo "SELECT dolt_gc();" | $DOLTLITE "$DB" > /dev/null 2>&1
postReads=$(scan_chunk_reads "$DB")
case "$preReads$postReads" in
  *[!0-9]*|"") dltest_fail "gc_layout_keeps_siblings_adjacent" "  pre: $preReads post: $postReads" ;;
  *) if [ "$postReads" -le $((preReads*2)) ]; then
       dltest_pass "gc_layout_keeps_siblings_adjacent"
     else
       dltest_fail "gc_layout_keeps_siblings_adjacent" \
         "  scan fetched $postReads chunks one by one after gc, $preReads before"
     fi ;;
esac

dltest_finish
