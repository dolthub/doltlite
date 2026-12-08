#!/bin/bash
# A run of small commits zero-fills a tail past the logical end of the file
# and commits into it. The file is then larger than its content while a
# writer is open, and a commit no longer grows it, so peers must find new
# commits without a size change, a crash must leave an openable file, and a
# clean close must give the space back.
DLTEST_STRIP_CR=1
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Zero-filled tail ==="
echo ""

ROOT="$(pwd)/$(mktemp -d ./.doltlite-zero-tail.XXXXXX)"
dltest_on_exit 'rm -rf "$ROOT"'
DB="$ROOT/t.db"
REAL="${DLTEST_REAL_DOLTLITE:-$DOLTLITE}"
TAIL=524288

cat >"$ROOT/peer.sh" <<EOF
#!/bin/sh
"$REAL" "$DB" "\$1"
EOF
cat >"$ROOT/size.sh" <<EOF
#!/bin/sh
wc -c <"$DB" | tr -d ' '
EOF

inserts() {
  local i
  for i in $(seq "$1" "$2"); do echo "INSERT INTO t VALUES($i,'row $i');"; done
}

seed() {
  rm -f "$DB" "$ROOT/.t.db-lock"
  "$DOLTLITE" "$DB" "CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT);
    INSERT INTO t VALUES(0,'seed'); SELECT dolt_commit('-Am','seed');" >/dev/null
}

size() { wc -c <"$DB" | tr -d ' '; }

seed
base=$(size)

out=$( { inserts 1 20
         echo ".shell sh $ROOT/size.sh"
         inserts 21 25
         echo ".shell sh $ROOT/size.sh"
         echo ".shell sh $ROOT/peer.sh 'SELECT count(*) FROM t'"
         inserts 26 30
         echo ".shell sh $ROOT/peer.sh 'SELECT count(*) FROM t'"
         echo ".shell sh $ROOT/size.sh"
         inserts 31 35
       } | "$DOLTLITE" "$DB" 2>&1 )
during=$(printf '%s\n' "$out" | sed -n 1p)
dltest_assert_int_ge "tail_present_while_open" "$during" $((base+TAIL))
dltest_assert_equal "commits_do_not_grow_file" "$(printf '%s\n' "$out" | sed -n 2p)" "$during"
dltest_assert_equal "peer_reads_commit_in_tail" "$(printf '%s\n' "$out" | sed -n 3p)" "26"
dltest_assert_equal "peer_reads_later_commit_in_tail" "$(printf '%s\n' "$out" | sed -n 4p)" "31"
dltest_assert_equal "peer_reader_keeps_tail" "$(printf '%s\n' "$out" | sed -n 5p)" "$during"
closed=$(size)
dltest_assert_int_in "tail_trimmed_on_close" "$closed" "$base" $((during-TAIL))
run_test "rows_after_close" "SELECT count(*) FROM t; PRAGMA integrity_check;" "36
ok" "$DB"

# A reader that comes and goes after the writer's last commit leaves its
# own clean-close marker in the tail. The writer's close has to recognize
# it, or the tail stays until some later writer-only session.
for round in 1 2; do
  [ "$round" = 1 ] && seed
  base=$(size)
  out=$( { inserts $((round*100)) $((round*100+20))
           echo ".shell sh $ROOT/size.sh"
           echo ".shell sh $ROOT/peer.sh 'SELECT count(*) FROM t'"
         } | "$DOLTLITE" "$DB" 2>&1 )
  during=$(printf '%s\n' "$out" | sed -n 1p)
  dltest_assert_int_ge "tail_present_before_reader_$round" "$during" $((base+TAIL))
  dltest_assert_int_in "tail_trimmed_after_reader_$round" "$(size)" "$base" $((during-TAIL))
  run_test "rows_after_reader_$round" "SELECT count(*) FROM t; PRAGMA integrity_check;" "$((round*21+1))
ok" "$DB"
done

seed
out=$( { inserts 1 20
         echo ".shell sh $ROOT/peer.sh \"INSERT INTO t VALUES(1000,'peer')\""
         inserts 21 40
         echo ".shell sh $ROOT/peer.sh \"INSERT INTO t VALUES(1001,'peer')\""
         echo "SELECT count(*) FROM t;"
       } | "$DOLTLITE" "$DB" 2>&1 )
dltest_assert_equal "writer_sees_peer_commits" "$out" "43"
run_test "peer_writer_rows" "SELECT count(*), sum(k>=1000) FROM t; PRAGMA integrity_check;" "43|2
ok" "$DB"

# A reader opened with nolock=1 takes no lock, so a writer's close can trim
# the tail while the reader is sizing the file. The writer only appends
# commits; every such read has to succeed. Not on Windows, where the shell's
# path is not a file: URI path.
if [ "${OS:-}" != "Windows_NT" ]; then
seed
( for i in $(seq 1 60); do
    "$REAL" "$DB" "INSERT INTO t VALUES(1000+$i,'w'); INSERT INTO t VALUES(2000+$i,'w');" >/dev/null 2>&1
  done ) &
writer=$!
nolock_reads=0
nolock_failed=0
while kill -0 $writer 2>/dev/null; do
  got=$("$REAL" "file:$DB?mode=ro&nolock=1" "SELECT count(*) FROM t;" 2>&1)
  nolock_reads=$((nolock_reads+1))
  case "$got" in ''|*[!0-9]*) nolock_failed=$((nolock_failed+1));; esac
done
wait $writer
dltest_assert_int_ge "nolock_reader_ran" "$nolock_reads" 10
dltest_assert_equal "nolock_reader_never_fails" "$nolock_failed" "0"
fi

seed
base=$(size)
{ inserts 1 20
  echo ".shell kill -9 \$PPID"
} | "$REAL" "$DB" >/dev/null 2>&1
dltest_assert_int_ge "crash_leaves_tail" "$(size)" $((base+TAIL))
run_test "crash_keeps_acknowledged_commits" "SELECT count(*) FROM t; PRAGMA integrity_check;" "21
ok" "$DB"
run_test "write_after_crash" "INSERT INTO t VALUES(500,'after'); SELECT count(*) FROM t;" "22" "$DB"
dltest_assert_int_in "crash_tail_reclaimed" "$(size)" "$base" $((base+TAIL))
run_test "rows_after_crash_recovery" "SELECT count(*) FROM t; PRAGMA integrity_check;" "22
ok" "$DB"

# The file is put back from a snapshot under an idle connection (same
# inode). Its close must not write a marker or truncate at a logical end
# the restored file does not have.
seed
out=$( { inserts 1 10
         echo ".shell cp '$DB' '$ROOT/snap.db'"
         inserts 11 20
         echo ".shell cp '$ROOT/snap.db' '$DB'"
         echo ".shell cp '$DB' '$ROOT/before_close.db'"
       } | "$DOLTLITE" "$DB" 2>&1 )
dltest_assert_equal "restored_file_untouched_by_idle_close" \
  "$(cmp "$ROOT/before_close.db" "$DB" 2>&1 | head -1)" ""
run_test "restored_file_reads" "SELECT count(*) FROM t; PRAGMA integrity_check;" "11
ok" "$DB"

seed
base=$(size)
dd if=/dev/zero bs=65536 count=16 2>/dev/null >>"$DB"
run_test "foreign_zero_tail_reads" "SELECT count(*) FROM t; PRAGMA integrity_check;" "1
ok" "$DB"
run_test "foreign_zero_tail_writes" "INSERT INTO t VALUES(1,'one'); SELECT count(*) FROM t;" "2" "$DB"
dltest_assert_int_in "foreign_zero_tail_reclaimed" "$(size)" "$base" $((base+TAIL))

# The fill is optional. Under a file-size limit below the tail the commits
# themselves still fit, whether the limit raises SIGXFSZ or returns an error.
# A coverage build writes its profile at exit, which the same limit stops.
if [ -z "${LLVM_PROFILE_FILE:-}" ] && ( ulimit -f 512 ) 2>/dev/null; then
  for sig in default ignored; do
    seed
    got=$( { [ "$sig" = ignored ] && trap '' XFSZ
             ulimit -f 512
             inserts 1 12 | "$REAL" "$DB" 2>&1
             echo "exit=$?"; } 2>&1 | tr '\n' ' ' )
    dltest_assert_equal "file_size_limit_commits_$sig" "$got" "exit=0 "
    run_test "file_size_limit_rows_$sig" "SELECT count(*) FROM t; PRAGMA integrity_check;" "13
ok" "$DB"
  done
fi

# Adaptive zero-tail growth: consecutive refills grow 1 MiB -> 2 MiB -> 4 MiB.
# Verify peer read-only open, crash recovery, and clean close reclaim a 4 MiB tail.
seed
big_inserts() {
  local i
  for i in $(seq "$1" "$2"); do echo "INSERT INTO t VALUES($i, hex(randomblob(24000)));"; done
}
# A long value is stored out of the row here, so a row costs fewer bytes than
# its text and fewer rows leave the 4 MiB tail mostly unused.
out=$( { big_inserts 1 85
         echo ".shell sh $ROOT/size.sh"
         echo ".shell sh $ROOT/peer.sh 'SELECT count(*) FROM t'"
         big_inserts 86 95
       } | "$DOLTLITE" "$DB" 2>&1 )
during=$(printf '%s\n' "$out" | sed -n 1p)
peer_cnt=$(printf '%s\n' "$out" | sed -n 2p)
closed=$(size)
dltest_assert_equal "adaptive_tail_peer_reads" "$peer_cnt" "86"
dltest_assert_int_ge "adaptive_tail_grew_past_2mib" "$((during - closed))" 2100000
run_test "adaptive_tail_after_close" "SELECT count(*) FROM t; PRAGMA integrity_check;" "96
ok" "$DB"

# Foreign 4 MiB zero tail (matching CS_ZERO_TAIL_MAX_BYTES) is still recognized and reclaimed.
seed
base=$(size)
dd if=/dev/zero bs=65536 count=64 2>/dev/null >>"$DB"
run_test "foreign_4mib_zero_tail_reads" "SELECT count(*) FROM t; PRAGMA integrity_check;" "1
ok" "$DB"
run_test "foreign_4mib_zero_tail_writes" "INSERT INTO t VALUES(1,'one'); SELECT count(*) FROM t;" "2" "$DB"
dltest_assert_int_in "foreign_4mib_zero_tail_reclaimed" "$(size)" "$base" $((base+TAIL))

dltest_finish
