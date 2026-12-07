#!/bin/bash

source "$(dirname "$0")/lib/doltlite_test_common.sh"

db_rm() {
  rm -rf "$1" "${1}-wal"
}

echo "=== Count index range: extended-numeric BETWEEN ==="
echo ""

# CountIndexRange used a byte-successor upper bound; 18-byte ints beyond ±2^53 share a 9-byte IEEE prefix.
# lo=-9007199254740995 eq=-9007199254740994 (9-byte) ext=-9007199254740993 (18-byte prefix of eq)

DB="$DLTEST_TMPDIR/test_count_numeric_range.db"
db_rm "$DB"

run_test "numeric_pk_between_lo_eq" \
  "CREATE TABLE t(k NUMERIC PRIMARY KEY);
   INSERT INTO t VALUES(-9007199254740995);
   INSERT INTO t VALUES(-9007199254740994);
   INSERT INTO t VALUES(-9007199254740993);
   SELECT count(*) FROM t WHERE k BETWEEN -9007199254740995 AND -9007199254740994;" \
  "2" \
  "$DB"

db_rm "$DB"
run_test "numeric_pk_between_eq_eq" \
  "CREATE TABLE t(k NUMERIC PRIMARY KEY);
   INSERT INTO t VALUES(-9007199254740995);
   INSERT INTO t VALUES(-9007199254740994);
   INSERT INTO t VALUES(-9007199254740993);
   SELECT count(*) FROM t WHERE k BETWEEN -9007199254740994 AND -9007199254740994;" \
  "1" \
  "$DB"

db_rm "$DB"
run_test "numeric_pk_between_matches_scan" \
  "CREATE TABLE t(k NUMERIC PRIMARY KEY);
   INSERT INTO t VALUES(-9007199254740995);
   INSERT INTO t VALUES(-9007199254740994);
   INSERT INTO t VALUES(-9007199254740993);
   SELECT count(*) FROM t WHERE k BETWEEN -9007199254740994 AND -9007199254740994;
   SELECT count(*) FROM (SELECT k FROM t WHERE k BETWEEN -9007199254740994 AND -9007199254740994);" \
  "1
1" \
  "$DB"

db_rm "$DB"
run_test "without_rowid_between_eq_eq" \
  "CREATE TABLE t(k INTEGER PRIMARY KEY) WITHOUT ROWID;
   INSERT INTO t VALUES(-9007199254740995);
   INSERT INTO t VALUES(-9007199254740994);
   INSERT INTO t VALUES(-9007199254740993);
   SELECT count(*) FROM t WHERE k BETWEEN -9007199254740994 AND -9007199254740994;" \
  "1" \
  "$DB"

db_rm "$DB"
run_test "secondary_index_between_eq_eq" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER NOT NULL);
   CREATE INDEX t_k ON t(k);
   INSERT INTO t VALUES(1,-9007199254740995);
   INSERT INTO t VALUES(2,-9007199254740994);
   INSERT INTO t VALUES(3,-9007199254740993);
   SELECT count(*) FROM t WHERE k BETWEEN -9007199254740994 AND -9007199254740994;" \
  "1" \
  "$DB"

db_rm "$DB"
run_test "composite_pk_between_keeps_twins" \
  "CREATE TABLE t(k INTEGER, j TEXT, PRIMARY KEY(k, j));
   INSERT INTO t VALUES(-9007199254740994, 'A');
   INSERT INTO t VALUES(-9007199254740994, 'B');
   INSERT INTO t VALUES(-9007199254740993, 'z');
   SELECT count(*) FROM t WHERE k BETWEEN -9007199254740994 AND -9007199254740994;" \
  "2" \
  "$DB"

db_rm "$DB"
run_test "positive_numeric_pk_between_eq_eq" \
  "CREATE TABLE t(k NUMERIC PRIMARY KEY);
   INSERT INTO t VALUES(9007199254740993);
   INSERT INTO t VALUES(9007199254740994);
   INSERT INTO t VALUES(9007199254740995);
   SELECT count(*) FROM t WHERE k BETWEEN 9007199254740994 AND 9007199254740994;" \
  "1" \
  "$DB"

echo ""
echo "=== Count index range: DESC column after the range column ==="
echo ""

db_rm "$DB"
run_test "index_desc_neighbor_between_keeps_upper_bound" \
  "CREATE TABLE cd(a, b);
   INSERT INTO cd VALUES(1,1),(2,2),(3,3),(NULL,4),(5,NULL),(1.5,6),('x',7);
   CREATE INDEX cd_ab ON cd(a, b DESC);
   SELECT count(*) FROM cd WHERE a BETWEEN 1 AND 3;
   SELECT count(*) FROM cd WHERE a BETWEEN 3 AND 3;
   SELECT count(*) FROM cd WHERE a BETWEEN 2 AND 3;
   SELECT count(*) FROM cd WHERE a BETWEEN 1 AND 1.5;" \
  "4
1
2
2" \
  "$DB"

db_rm "$DB"
run_test "index_desc_neighbor_between_matches_scan" \
  "CREATE TABLE cd(a, b);
   INSERT INTO cd VALUES(1,1),(2,2),(3,3),(NULL,4),(5,NULL),(1.5,6),('x',7);
   CREATE INDEX cd_ab ON cd(a, b DESC);
   SELECT count(*) FROM cd WHERE a BETWEEN 1 AND 3;
   SELECT count(*) FROM (SELECT a FROM cd WHERE a BETWEEN 1 AND 3);
   SELECT count(*) FROM cd WHERE a >= 1 AND a <= 3;" \
  "4
4
4" \
  "$DB"

db_rm "$DB"
run_test "index_asc_neighbor_between_control" \
  "CREATE TABLE cd(a, b);
   INSERT INTO cd VALUES(1,1),(2,2),(3,3),(NULL,4),(5,NULL),(1.5,6),('x',7);
   CREATE INDEX cd_ab ON cd(a, b);
   SELECT count(*) FROM cd WHERE a BETWEEN 1 AND 3;
   SELECT count(*) FROM cd WHERE a BETWEEN 3 AND 3;" \
  "4
1" \
  "$DB"

db_rm "$DB"
run_test "without_rowid_pk_desc_neighbor_between" \
  "CREATE TABLE w(k1, k2, PRIMARY KEY(k1, k2 DESC)) WITHOUT ROWID;
   INSERT INTO w VALUES(1,'a'),(1,'b'),(2,'a'),(3,'a'),(4,'a');
   SELECT count(*) FROM w WHERE k1 BETWEEN 1 AND 3;
   SELECT count(*) FROM w WHERE k1 BETWEEN 3 AND 3;" \
  "4
1" \
  "$DB"

db_rm "$DB"
run_test "text_index_desc_neighbor_between" \
  "CREATE TABLE tx(a TEXT, b);
   INSERT INTO tx VALUES('a',1),('b',1),('c',1),('c',2),('d',1);
   CREATE INDEX tx_ab ON tx(a, b DESC);
   SELECT count(*) FROM tx WHERE a BETWEEN 'a' AND 'c';" \
  "4" \
  "$DB"

echo ""
echo "=== Count index/rowid range: 1-arg count(col) optimization & guards ==="
echo ""

db_rm "$DB"
run_test "count_col_uses_CountIndexRange_for_not_null_and_range_col" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, nn INT NOT NULL, opt INT);
   CREATE INDEX t_k ON t(k);
   INSERT INTO t VALUES
     (1, NULL, 10, 100),
     (2, 10, 20, NULL),
     (3, 15, 30, 300),
     (4, 15, 40, NULL),
     (5, 20, 50, 500),
     (6, 25, 60, 600);
   SELECT count(*) FROM bytecode('SELECT count(k) FROM t WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(nn) FROM t WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(1) FROM t WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(opt) FROM t WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(NULL) FROM t WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(DISTINCT k) FROM t WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(k) FILTER (WHERE id > 2) FROM t WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(k), count(nn), count(1), count(opt), count(NULL), count(DISTINCT k), count(k) FILTER (WHERE id > 2)
     FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(k) FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(nn) FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(opt) FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(NULL) FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(DISTINCT k) FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(k) FILTER (WHERE id > 2) FROM t WHERE k BETWEEN 10 AND 20;" \
  "1
1
1
0
0
0
0
4|4|4|2|0|3|3
4
4
2
0
3
3" \
  "$DB"

db_rm "$DB"
run_test "count_col_uses_CountRange_for_not_null_rowid_between" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, nn INT NOT NULL, opt INT);
   INSERT INTO t VALUES(1,10,NULL),(2,20,200),(3,30,NULL),(4,40,400),(5,50,500);
   SELECT count(*) FROM bytecode('SELECT count(nn) FROM t WHERE id BETWEEN 2 AND 4') WHERE opcode='CountRange';
   SELECT count(*) FROM bytecode('SELECT count(id) FROM t WHERE id BETWEEN 2 AND 4') WHERE opcode='CountRange';
   SELECT count(*) FROM bytecode('SELECT count(opt) FROM t WHERE id BETWEEN 2 AND 4') WHERE opcode='CountRange';
   SELECT count(nn) FROM t WHERE id BETWEEN 2 AND 4;
   SELECT count(id) FROM t WHERE id BETWEEN 2 AND 4;
   SELECT count(opt) FROM t WHERE id BETWEEN 2 AND 4;" \
  "1
1
0
3
3
2" \
  "$DB"

db_rm "$DB"
run_test "count_col_range_with_pending_mutmap_edits" \
  "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT NOT NULL, opt INT);
   CREATE INDEX t_k ON t(k);
   INSERT INTO t VALUES(1,10,1),(2,12,NULL),(3,15,3),(4,20,NULL),(5,30,5);
   BEGIN;
   INSERT INTO t VALUES(6,14,6),(7,16,NULL),(8,40,8);
   DELETE FROM t WHERE id=3;
   UPDATE t SET k=18 WHERE id=5;
   SELECT count(k) FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(*) FROM (SELECT k FROM t WHERE k BETWEEN 10 AND 20);
   SELECT count(opt) FROM t WHERE k BETWEEN 10 AND 20;
   SELECT count(id) FROM t WHERE id BETWEEN 2 AND 7;
   SELECT count(opt) FROM t WHERE id BETWEEN 2 AND 7;
   ROLLBACK;
   SELECT count(k) FROM t WHERE k BETWEEN 10 AND 20;" \
  "6
6
3
5
2
4" \
  "$DB"

db_rm "$DB"
run_test "count_col_without_rowid_and_composite_pk" \
  "CREATE TABLE w(k INT NOT NULL, s TEXT NOT NULL, opt INT, PRIMARY KEY(k, s)) WITHOUT ROWID;
   INSERT INTO w VALUES(10,'a',NULL),(10,'b',1),(15,'a',2),(20,'a',NULL),(30,'a',3);
   SELECT count(*) FROM bytecode('SELECT count(k) FROM w WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(s) FROM w WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(*) FROM bytecode('SELECT count(opt) FROM w WHERE k BETWEEN 10 AND 20') WHERE opcode='CountIndexRange';
   SELECT count(k) FROM w WHERE k BETWEEN 10 AND 20;
   SELECT count(s) FROM w WHERE k BETWEEN 10 AND 20;
   SELECT count(opt) FROM w WHERE k BETWEEN 10 AND 20;" \
  "1
1
0
4
4
2" \
  "$DB"

dltest_finish
