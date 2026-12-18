#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite Constraint Violation Table Key Lookup Tests ==="
echo ""

DB="$DLTEST_TMPDIR/violation_seek.db"
rm -f "$DB"
echo "PRAGMA foreign_keys=OFF;
CREATE TABLE p(id INTEGER PRIMARY KEY);
CREATE TABLE q(id INTEGER PRIMARY KEY);
CREATE TABLE t(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id), qid INT REFERENCES q(id));
CREATE TABLE w(a TEXT, b INT, pid INT REFERENCES p(id), PRIMARY KEY(a,b)) WITHOUT ROWID;
INSERT INTO q VALUES(1);
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<3000)
INSERT INTO t SELECT i, i, CASE WHEN i=2468 THEN 7 ELSE 1 END FROM c;
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<3000)
INSERT INTO w SELECT printf('k%05d',i), i, i FROM c;
SELECT dolt_commit('-Am','orphans');" | $DOLTLITE "$DB" > /dev/null 2>&1

seek_test() {
  local name="$1" sql="$2" expected="$3" got
  got=$(printf "BEGIN;\n.output /dev/null\nSELECT dolt_verify_constraints('--all');\n.output stdout\n%s\nROLLBACK;\n" "$sql" \
        | $DOLTLITE "$DB" 2>/dev/null | tr -d '\r')
  if [ "$got" = "$expected" ]; then
    PASS=$((PASS+1))
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: $name\n  expected: $expected\n  got:      $got"
  fi
}
READS="(SELECT value FROM dolt_engine_stats WHERE name='chunk_read')"

seek_test "int_pk_lookup" "SELECT violation_type, pid FROM dolt_constraint_violations_t WHERE id=1234;" "foreign key|1234"

seek_test "int_pk_lookup_returns_every_violation_of_the_row" "SELECT count(*), count(DISTINCT violation_info) FROM dolt_constraint_violations_t WHERE id=2468;" "2|2"

seek_test "int_pk_lookup_miss" "SELECT count(*) FROM dolt_constraint_violations_t WHERE id=999999;" "0"

seek_test "clustered_pk_lookup" "SELECT violation_type, pid FROM dolt_constraint_violations_w WHERE a='k01234' AND b=1234;
SELECT count(*) FROM dolt_constraint_violations_w WHERE a='k01234' AND b=1235;" "foreign key|1234
0"

seek_test "rowid_lookup" "SELECT count(*), min(id) FROM dolt_constraint_violations_t
 WHERE rowid=(SELECT rowid FROM dolt_constraint_violations_t WHERE id=12);
SELECT count(*) FROM dolt_constraint_violations_t WHERE rowid=1;" "1|12
0"

seek_test "lookup_reads_only_its_rows" "CREATE TEMP TABLE r(n);
INSERT INTO r VALUES($READS);
SELECT count(*) FROM dolt_constraint_violations_t WHERE id=1234;
SELECT count(*) FROM dolt_constraint_violations_w WHERE a='k01234' AND b=1234;
SELECT $READS - n < 24 FROM r;" "1
1
1"

seek_test "repeated_lookups_share_the_node_cache" "CREATE TEMP TABLE r(n);
SELECT count(*) FROM dolt_constraint_violations_t WHERE id=1;
INSERT INTO r VALUES($READS);
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<200)
SELECT sum((SELECT count(*) FROM dolt_constraint_violations_t WHERE id=i)) FROM c;
SELECT $READS - n < 100 FROM r;" "1
200
1"

seek_test "lookup_matches_the_scan" "SELECT count(*) FROM (
  SELECT * FROM dolt_constraint_violations_t WHERE id=2468
  EXCEPT SELECT * FROM dolt_constraint_violations_t WHERE id+0=2468);
SELECT count(*) FROM (
  SELECT * FROM dolt_constraint_violations_w WHERE a='k02468' AND b=2468
  EXCEPT SELECT * FROM dolt_constraint_violations_w WHERE a||''='k02468' AND b+0=2468);
SELECT count(*) FROM dolt_constraint_violations_t WHERE id+0=2468;" "0
0
2"

seek_test "delete_by_key_then_lookup" "DELETE FROM dolt_constraint_violations_t WHERE id=2468;
DELETE FROM dolt_constraint_violations_w WHERE a='k02468' AND b=2468;
SELECT count(*) FROM dolt_constraint_violations_t WHERE id=2468;
SELECT count(*) FROM dolt_constraint_violations_t WHERE id=2469;
SELECT count(*) FROM dolt_constraint_violations_w WHERE a='k02468' AND b=2468;
SELECT count(*) FROM dolt_constraint_violations_t;
SELECT count(*) FROM dolt_constraint_violations_w;" "0
1
0
2999
2999"

seek_test "real_argument_still_finds_the_row" "SELECT count(*) FROM dolt_constraint_violations_t WHERE id=1234.0;
SELECT count(*) FROM dolt_constraint_violations_t WHERE id=1234.5;" "1
0"

dltest_finish
