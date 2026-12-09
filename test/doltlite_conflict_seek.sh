#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Conflict Table Key Lookup Tests ==="
echo ""

DB="$DLTEST_TMPDIR/conflict_seek.db"
rm -f "$DB"
echo "CREATE TABLE t(id INTEGER PRIMARY KEY, v INT);
CREATE TABLE w(a TEXT, b INT, v INT, PRIMARY KEY(a,b)) WITHOUT ROWID;
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<4000)
INSERT INTO t SELECT i, 0 FROM c;
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<4000)
INSERT INTO w SELECT printf('k%05d',i), i, 0 FROM c;
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('other');
UPDATE t SET v=1 WHERE id%2=0; UPDATE w SET v=1 WHERE b%2=0;
SELECT dolt_commit('-am','ours');
SELECT dolt_checkout('other');
UPDATE t SET v=2 WHERE id%2=0; UPDATE w SET v=2 WHERE b%2=0;
SELECT dolt_commit('-am','theirs');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB" > /dev/null 2>&1

# The conflicted merge reports an error and leaves its conflicts in the open
# transaction, which is where they are read.
seek_test() {
  local name="$1" sql="$2" expected="$3" got
  got=$(printf "BEGIN;\nSELECT dolt_merge('other');\n%s\nROLLBACK;\n" "$sql" \
        | $DOLTLITE "$DB" 2>/dev/null | tr -d '\r')
  if [ "$got" = "$expected" ]; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: $name\n  expected: $expected\n  got:      $got"
  fi
}
READS="(SELECT value FROM dolt_engine_stats WHERE name='chunk_read')"

seek_test "int_pk_lookup" "SELECT base_v, our_v, their_v FROM dolt_conflicts_t WHERE our_id=2468;" "0|1|2"

seek_test "int_pk_lookup_by_their_side" "SELECT our_id FROM dolt_conflicts_t WHERE their_id=2468;" "2468"

seek_test "int_pk_lookup_misses_unconflicted_row" "SELECT count(*) FROM dolt_conflicts_t WHERE our_id=2467;
SELECT count(*) FROM dolt_conflicts_t WHERE our_id=999999;" "0
0"

seek_test "clustered_pk_lookup" "SELECT our_v, their_v FROM dolt_conflicts_w WHERE our_a='k02468' AND our_b=2468;
SELECT count(*) FROM dolt_conflicts_w WHERE our_a='k02468' AND our_b=2467;" "1|2
0"

seek_test "conflict_id_and_rowid_lookup" "SELECT count(*), min(our_id) FROM dolt_conflicts_t
 WHERE dolt_conflict_id=(SELECT dolt_conflict_id FROM dolt_conflicts_t WHERE our_id=10);
SELECT count(*), min(our_id) FROM dolt_conflicts_t
 WHERE rowid=(SELECT rowid FROM dolt_conflicts_t WHERE our_id=12);
SELECT count(*) FROM dolt_conflicts_t WHERE dolt_conflict_id='0000000000000001';" "1|10
1|12
0"

seek_test "lookup_reads_only_its_rows" "CREATE TEMP TABLE r(n);
INSERT INTO r VALUES($READS);
SELECT count(*) FROM dolt_conflicts_t WHERE our_id=2468;
SELECT count(*) FROM dolt_conflicts_w WHERE our_a='k02468' AND our_b=2468;
SELECT $READS - n < 24 FROM r;" "1
1
1"

seek_test "lookup_matches_the_loaded_table" "CREATE TEMP TABLE a AS SELECT * FROM dolt_conflicts_t WHERE our_id=3000;
CREATE TEMP TABLE aw AS SELECT * FROM dolt_conflicts_w WHERE our_a='k03000' AND our_b=3000;
SELECT count(*) FROM dolt_conflicts_t;
SELECT count(*) FROM dolt_conflicts_w;
SELECT count(*) FROM (SELECT * FROM dolt_conflicts_t WHERE our_id=3000 EXCEPT SELECT * FROM a);
SELECT count(*) FROM (SELECT * FROM dolt_conflicts_w WHERE our_a='k03000' AND our_b=3000 EXCEPT SELECT * FROM aw);
SELECT count(*) FROM a, aw;" "2000
2000
0
0
1"

seek_test "delete_by_key_then_lookup" "DELETE FROM dolt_conflicts_t WHERE our_id=2468;
DELETE FROM dolt_conflicts_w WHERE our_a='k02468' AND our_b=2468;
SELECT count(*) FROM dolt_conflicts_t WHERE our_id=2468;
SELECT count(*) FROM dolt_conflicts_t WHERE our_id=2470;
SELECT count(*) FROM dolt_conflicts_w WHERE our_a='k02468' AND our_b=2468;
SELECT count(*) FROM dolt_conflicts_t;
SELECT count(*) FROM dolt_conflicts_w;" "0
1
0
1999
1999"

seek_test "text_argument_still_finds_the_row" "SELECT count(*) FROM dolt_conflicts_t WHERE our_id='2468';
SELECT count(*) FROM dolt_conflicts_t WHERE our_id=2468.0;" "1
1"

dltest_finish
