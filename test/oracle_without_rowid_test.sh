#!/bin/bash

set -uo pipefail

source "$(dirname "$0")/lib/stock_oracle_common.sh"
stock_oracle_setup "$@" || exit 1

echo "=== Oracle Tests: WITHOUT ROWID ==="
echo ""

echo "--- basic round-trip ---"

oracle "int_pk_basic" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 'a'), (2, 'b'), (3, 'c');
SELECT id, v FROM t ORDER BY id;
"

oracle "text_pk_basic" "
CREATE TABLE t(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES('apple', 1), ('banana', 2), ('cherry', 3);
SELECT k, v FROM t ORDER BY k;
"

oracle "blob_pk_basic" "
CREATE TABLE t(k BLOB PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES(x'01', 1), (x'02', 2), (x'0f', 3);
SELECT hex(k), v FROM t ORDER BY k;
"

oracle "int_pk_sorted_on_scan" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES(3,30),(1,10),(2,20);
SELECT id, v FROM t;
"

echo "--- rowid column absence ---"

oracle_error "select_rowid_rejected" "no such column: rowid" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 10);
SELECT rowid FROM t;
"

oracle_error "select_oid_rejected" "no such column: oid" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 10);
SELECT oid FROM t;
"

oracle "select_star_no_rowid_column" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 10), (2, 20);
SELECT * FROM t ORDER BY id;
"

echo "--- integer PK semantics ---"

oracle_error "int_pk_without_rowid_no_autoalloc" "NOT NULL constraint failed: t.id" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t(v) VALUES('a');
SELECT id, v FROM t;
"

oracle_error "autoincrement_rejected" "AUTOINCREMENT not allowed on WITHOUT ROWID tables" "
CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT) WITHOUT ROWID;
SELECT 1;
"

echo "--- PK implies NOT NULL ---"

oracle_error "text_pk_null_rejected" "NOT NULL constraint failed: t.k" "
CREATE TABLE t(k TEXT PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES(NULL, 1);
SELECT count(*) FROM t;
"

oracle_error "composite_pk_null_half_rejected" "NOT NULL constraint failed: t.b" "
CREATE TABLE t(a INT, b INT, v INT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES(1, NULL, 10);
SELECT count(*) FROM t;
"

echo "--- composite PK ---"

oracle "composite_int_pk_round_trip" "
CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES(1, 1, 'a'),(1, 2, 'b'),(2, 1, 'c'),(2, 2, 'd');
SELECT a, b, v FROM t ORDER BY a, b;
"

oracle "composite_text_int_pk" "
CREATE TABLE t(region TEXT, code INT, v TEXT, PRIMARY KEY(region, code)) WITHOUT ROWID;
INSERT INTO t VALUES
  ('us', 1, 'a'), ('us', 2, 'b'),
  ('eu', 1, 'c'), ('eu', 2, 'd');
SELECT region, code, v FROM t ORDER BY region, code;
"

oracle "composite_pk_range_scan" "
CREATE TABLE t(a INT, b INT, v INT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES(1,1,11),(1,2,12),(2,1,21),(2,2,22),(3,1,31);
SELECT a, b, v FROM t WHERE a = 2 ORDER BY b;
"

oracle_error "composite_pk_dup_rejected" "UNIQUE constraint failed: t.a, t.b" "
CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES(1, 1, 'a');
INSERT INTO t VALUES(1, 1, 'b');
SELECT a, b, v FROM t;
"

echo "--- PK collation ---"

for suffix in "" "WITHOUT ROWID"; do
  oracle "nocase_nul_composite_${suffix:-rowid}" "
CREATE TABLE t(e TEXT COLLATE NOCASE NOT NULL, a INT NOT NULL,
               PRIMARY KEY(e,a)) $suffix;
INSERT INTO t VALUES
  ('x'||char(0)||'b',1),('x'||char(0)||'a',2),
  ('X'||char(0)||'b',3),('x'||char(0)||'a',4);
SELECT group_concat(a) FROM (SELECT a FROM t
  WHERE e='x'||char(0)||'q' ORDER BY a);
SELECT group_concat(a) FROM (SELECT a FROM t
  WHERE e='x'||char(0)||'q' AND a>1 ORDER BY a);
SELECT count(*) FROM t WHERE e='x'||char(0)||'q' AND a BETWEEN 2 AND 3;
SELECT group_concat(a) FROM (SELECT a FROM t ORDER BY e,a DESC LIMIT 3);
SELECT min(a), max(a) FROM t WHERE e='x'||char(0)||'q';
SELECT count(DISTINCT e) FROM t;
SELECT count(*) FROM t GROUP BY e;
PRAGMA integrity_check;
"

  oracle "nocase_nul_nonleading_${suffix:-rowid}" "
CREATE TABLE t(v TEXT, b TEXT NOT NULL, e TEXT COLLATE NOCASE NOT NULL,
               a INT NOT NULL, PRIMARY KEY(b,e,a DESC)) $suffix;
INSERT INTO t VALUES
  ('v1','k','x'||char(0)||'b',1),('v2','k','x'||char(0)||'a',2),
  ('v3','k','X'||char(0)||'b',3),('v4','k','x'||char(0)||'a',4),
  ('other','z','x'||char(0)||'a',5);
SELECT group_concat(a) FROM (SELECT a FROM t
  WHERE b='k' AND e='x'||char(0)||'q' ORDER BY a);
SELECT group_concat(v) FROM (SELECT v FROM t
  WHERE b='k' AND e='x'||char(0)||'q' AND a BETWEEN 2 AND 3 ORDER BY a);
SELECT group_concat(a) FROM (SELECT a FROM t WHERE b='k' ORDER BY e,a DESC);
CREATE INDEX t_b ON t(b);
SELECT group_concat(a) FROM (SELECT a FROM t INDEXED BY t_b
  WHERE b='k' AND e='x'||char(0)||'q' ORDER BY a);
SELECT group_concat(a) FROM (SELECT a FROM t INDEXED BY t_b
  WHERE b='k' ORDER BY e,a DESC);
PRAGMA integrity_check;
"

  oracle "nocase_nul_single_${suffix:-rowid}" "
CREATE TABLE t(k TEXT COLLATE NOCASE NOT NULL PRIMARY KEY) $suffix;
INSERT INTO t VALUES
  ('x'||char(0)||'b'),('X'||char(0)||'aa'),('x'||char(0)||'zzzz'),('a');
SELECT hex(k) FROM t ORDER BY k;
SELECT hex(k) FROM t WHERE k>'x'||char(0)||'q' ORDER BY k DESC;
SELECT hex(min(k)), hex(max(k)) FROM t;
PRAGMA integrity_check;
"

  oracle "nocase_nul_trigger_${suffix:-rowid}" "
CREATE TABLE t(e TEXT COLLATE NOCASE NOT NULL, a INT NOT NULL,
               PRIMARY KEY(e,a)) $suffix;
CREATE TABLE logs(k INTEGER PRIMARY KEY, s TEXT);
CREATE TRIGGER ti AFTER INSERT ON t BEGIN
  INSERT INTO logs(s) SELECT group_concat(a) FROM (SELECT a FROM t ORDER BY e,a);
END;
INSERT INTO t VALUES
  ('x'||char(0)||'b',1),('x'||char(0)||'a',2),
  ('x'||char(0)||'b',3),('x'||char(0)||'a',4);
SELECT s FROM logs ORDER BY k;
PRAGMA integrity_check;
"

  oracle "nocase_nul_returning_${suffix:-rowid}" "
CREATE TABLE t(e TEXT COLLATE NOCASE NOT NULL, a INT NOT NULL,
               PRIMARY KEY(e,a)) $suffix;
INSERT INTO t VALUES
  ('x'||char(0)||'b',1),('x'||char(0)||'a',2),
  ('x'||char(0)||'b',3),('x'||char(0)||'a',4)
RETURNING (SELECT group_concat(a) FROM (SELECT a FROM t ORDER BY e,a));
PRAGMA integrity_check;
"

  oracle_error "nocase_nul_duplicate_${suffix:-rowid}"     "UNIQUE constraint failed: t.e, t.a" "
CREATE TABLE t(e TEXT COLLATE NOCASE NOT NULL, a INT NOT NULL,
               PRIMARY KEY(e,a)) $suffix;
INSERT INTO t VALUES('x'||char(0)||'a',1);
INSERT INTO t VALUES('X'||char(0)||'b',1);
SELECT a FROM t;
"
done


oracle_error "text_pk_nocase" "UNIQUE constraint failed: t.k" "
CREATE TABLE t(k TEXT PRIMARY KEY COLLATE NOCASE, v INT) WITHOUT ROWID;
INSERT INTO t VALUES('Alice', 1);
INSERT INTO t VALUES('alice', 2);
SELECT k, v FROM t ORDER BY k;
"

oracle_error "text_pk_rtrim" "UNIQUE constraint failed: t.k" "
CREATE TABLE t(k TEXT PRIMARY KEY COLLATE RTRIM, v INT) WITHOUT ROWID;
INSERT INTO t VALUES('abc', 1);
INSERT INTO t VALUES('abc ', 2);
SELECT k, v FROM t;
"

echo "--- UPDATE PK ---"

oracle "update_pk_same_row" "
CREATE TABLE t(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 'a'),(2, 'b');
UPDATE t SET k = 99 WHERE k = 1;
SELECT k, v FROM t ORDER BY k;
"

oracle "update_composite_pk_half" "
CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES(1, 1, 'a'),(1, 2, 'b'),(2, 1, 'c');
UPDATE t SET a = 10 WHERE a = 1 AND b = 1;
SELECT a, b, v FROM t ORDER BY a, b;
"

oracle_error "update_pk_to_existing_collides" "UNIQUE constraint failed: t.k" "
CREATE TABLE t(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 'a'),(2, 'b');
UPDATE t SET k = 2 WHERE k = 1;
SELECT k, v FROM t ORDER BY k;
"

echo "--- REPLACE / UPSERT ---"

oracle "replace_into_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 'a');
REPLACE INTO t VALUES(1, 'b');
SELECT k, v FROM t;
"

oracle "upsert_do_update_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 'a');
INSERT INTO t VALUES(1, 'b') ON CONFLICT(k) DO UPDATE SET v = excluded.v;
SELECT k, v FROM t;
"

oracle "upsert_do_nothing_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 'a');
INSERT INTO t VALUES(1, 'b') ON CONFLICT(k) DO NOTHING;
SELECT k, v FROM t;
"

oracle "composite_upsert_do_update" "
CREATE TABLE t(a INT, b INT, v INT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO t VALUES(1, 1, 10);
INSERT INTO t VALUES(1, 1, 999)
  ON CONFLICT(a, b) DO UPDATE SET v = excluded.v;
SELECT a, b, v FROM t;
"

echo "--- secondary indexes ---"

oracle "secondary_index_on_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, tag TEXT, v INT) WITHOUT ROWID;
CREATE INDEX idx_tag ON t(tag);
INSERT INTO t VALUES(1, 'a', 10),(2, 'b', 20),(3, 'a', 30);
SELECT k, v FROM t WHERE tag = 'a' ORDER BY k;
"

oracle_error "unique_secondary_index_on_without_rowid" "UNIQUE constraint failed: t.u" "
CREATE TABLE t(k INT PRIMARY KEY, u INT, v INT) WITHOUT ROWID;
CREATE UNIQUE INDEX idx_u ON t(u);
INSERT INTO t VALUES(1, 100, 'a');
INSERT INTO t VALUES(2, 100, 'b');
SELECT k, u FROM t ORDER BY k;
"

echo "--- aggregates / joins ---"

oracle "aggregate_over_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v INT) WITHOUT ROWID;
INSERT INTO t VALUES(1,10),(2,20),(3,30),(4,40);
SELECT count(*), sum(v), min(v), max(v) FROM t;
"

oracle "join_two_without_rowid_tables" "
CREATE TABLE a(k INT PRIMARY KEY, x INT) WITHOUT ROWID;
CREATE TABLE b(k INT PRIMARY KEY, y INT) WITHOUT ROWID;
INSERT INTO a VALUES(1, 10), (2, 20);
INSERT INTO b VALUES(1, 100), (2, 200);
SELECT a.k, a.x, b.y FROM a JOIN b USING (k) ORDER BY a.k;
"

oracle "join_mixed_rowid_and_without" "
CREATE TABLE a(k INT PRIMARY KEY, x INT);
CREATE TABLE b(k INT PRIMARY KEY, y INT) WITHOUT ROWID;
INSERT INTO a VALUES(1, 10),(2, 20);
INSERT INTO b VALUES(1, 100),(2, 200);
SELECT a.k, a.x, b.y FROM a JOIN b USING (k) ORDER BY a.k;
"

echo "--- FK interactions ---"

oracle "fk_without_rowid_parent_and_child" "
PRAGMA foreign_keys = ON;
CREATE TABLE p(k INT PRIMARY KEY, name TEXT) WITHOUT ROWID;
CREATE TABLE c(id INT PRIMARY KEY,
  pk INT REFERENCES p(k) ON DELETE CASCADE) WITHOUT ROWID;
INSERT INTO p VALUES(1, 'a'), (2, 'b');
INSERT INTO c VALUES(10, 1), (11, 1), (12, 2);
DELETE FROM p WHERE k = 1;
SELECT k FROM p ORDER BY k;
SELECT id, pk FROM c ORDER BY id;
"

oracle "fk_to_composite_pk_parent" "
PRAGMA foreign_keys = ON;
CREATE TABLE p(region TEXT, code INT, PRIMARY KEY(region, code)) WITHOUT ROWID;
CREATE TABLE c(id INT PRIMARY KEY, region TEXT, code INT,
  FOREIGN KEY(region, code) REFERENCES p(region, code) ON DELETE CASCADE);
INSERT INTO p VALUES('us', 1), ('us', 2);
INSERT INTO c VALUES(10, 'us', 1), (11, 'us', 1), (12, 'us', 2);
DELETE FROM p WHERE code = 1;
SELECT region, code FROM p;
SELECT id FROM c ORDER BY id;
"

echo "--- triggers ---"

oracle "trigger_before_insert_on_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v INT) WITHOUT ROWID;
CREATE TABLE log(id INTEGER PRIMARY KEY AUTOINCREMENT, k INT, v INT);
CREATE TRIGGER bi BEFORE INSERT ON t BEGIN
  INSERT INTO log(k, v) VALUES(new.k, new.v);
END;
INSERT INTO t VALUES(1, 10), (2, 20);
SELECT k, v FROM t ORDER BY k;
SELECT k, v FROM log ORDER BY id;
"

oracle "trigger_after_update_on_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v INT) WITHOUT ROWID;
CREATE TABLE log(id INTEGER PRIMARY KEY AUTOINCREMENT, old_v INT, new_v INT);
CREATE TRIGGER au AFTER UPDATE ON t BEGIN
  INSERT INTO log(old_v, new_v) VALUES(old.v, new.v);
END;
INSERT INTO t VALUES(1, 10);
UPDATE t SET v = 99 WHERE k = 1;
SELECT old_v, new_v FROM log;
"

echo "--- generated columns ---"

oracle "stored_generated_on_without_rowid" "
CREATE TABLE t(
  k INT PRIMARY KEY,
  a INT,
  doubled INT GENERATED ALWAYS AS (a * 2) STORED
) WITHOUT ROWID;
INSERT INTO t(k, a) VALUES(1, 5), (2, 10);
SELECT k, a, doubled FROM t ORDER BY k;
"

oracle "virtual_generated_on_without_rowid" "
CREATE TABLE t(
  k INT PRIMARY KEY,
  a INT,
  doubled INT GENERATED ALWAYS AS (a * 2) VIRTUAL
) WITHOUT ROWID;
INSERT INTO t(k, a) VALUES(1, 5);
SELECT k, a, doubled FROM t;
"

echo "--- savepoint ---"

oracle "rollback_to_savepoint_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1, 'a');
SAVEPOINT s;
INSERT INTO t VALUES(2, 'b');
UPDATE t SET v = 'z' WHERE k = 1;
ROLLBACK TO SAVEPOINT s;
RELEASE SAVEPOINT s;
SELECT k, v FROM t ORDER BY k;
"

oracle "nested_savepoint_without_rowid" "
CREATE TABLE t(k INT PRIMARY KEY, v INT) WITHOUT ROWID;
SAVEPOINT s1;
INSERT INTO t VALUES(1, 10);
SAVEPOINT s2;
INSERT INTO t VALUES(2, 20);
ROLLBACK TO SAVEPOINT s2;
RELEASE SAVEPOINT s2;
RELEASE SAVEPOINT s1;
SELECT k, v FROM t ORDER BY k;
"

echo "--- bulk ---"

make_inserts() {
  local n="$1"
  local i
  for i in $(seq 1 "$n"); do
    echo "INSERT INTO t VALUES($i, 'row-$i');"
  done
}

oracle "bulk_100_rows_int_pk" "
CREATE TABLE t(k INT PRIMARY KEY, v TEXT) WITHOUT ROWID;
$(make_inserts 100)
SELECT count(*) FROM t;
SELECT k, v FROM t WHERE k = 50;
SELECT k, v FROM t WHERE k BETWEEN 95 AND 100 ORDER BY k;
"

make_composite_inserts() {
  local n="$1"
  local i
  for i in $(seq 1 "$n"); do
    echo "INSERT INTO t VALUES(1, $i, 'even-$i');"
    echo "INSERT INTO t VALUES(2, $i, 'odd-$i');"
  done
}

oracle "bulk_composite_pk" "
CREATE TABLE t(a INT, b INT, v TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
$(make_composite_inserts 50)
SELECT count(*) FROM t;
SELECT v FROM t WHERE a = 2 AND b = 25;
SELECT count(*) FROM t WHERE a = 1;
"

echo "--- VDBE OP_Column 2-byte/3-byte varints, inline count/sum/total, OP_Copy ---"

oracle "vdbe_varint_column_boundaries" "
CREATE TABLE t_r(id INTEGER PRIMARY KEY, s TEXT, b BLOB);
CREATE TABLE t_w(id INTEGER PRIMARY KEY, s TEXT, b BLOB) WITHOUT ROWID;
INSERT INTO t_r VALUES
  (1, '', x''),
  (2, printf('%.*c', 56, 'a'), zeroblob(56)),
  (3, printf('%.*c', 57, 'b'), zeroblob(57)),
  (4, printf('%.*c', 58, 'c'), zeroblob(58)),
  (5, printf('%.*c', 59, 'd'), zeroblob(59)),
  (6, printf('%.*c', 60, 'e'), zeroblob(60)),
  (7, printf('%.*c', 120, 'f'), zeroblob(120)),
  (8, printf('%.*c', 8185, 'g'), zeroblob(8185)),
  (9, printf('%.*c', 8186, 'h'), zeroblob(8186)),
  (10, printf('%.*c', 10000, 'i'), zeroblob(10000));
INSERT INTO t_w SELECT * FROM t_r;
SELECT id, length(s), substr(s, 1, 2), length(b), typeof(s), typeof(b) FROM t_r ORDER BY id;
SELECT id, length(s), substr(s, 1, 2), length(b), typeof(s), typeof(b) FROM t_w ORDER BY id;
SELECT DISTINCT length(s) FROM t_r ORDER BY length(s);
SELECT length(s), count(*) FROM t_r GROUP BY s ORDER BY length(s);
"

oracle "vdbe_inline_agg_count_sum_total" "
CREATE TABLE empty_t(g INT, v);
SELECT count(*), count(v), typeof(sum(v)), sum(v), typeof(total(v)), total(v) FROM empty_t;
CREATE TABLE nulls_t(g INT, v);
INSERT INTO nulls_t VALUES (1, NULL), (1, NULL), (2, NULL);
SELECT count(*), count(v), typeof(sum(v)), sum(v), typeof(total(v)), total(v) FROM nulls_t;
SELECT g, count(*), count(v), typeof(sum(v)), sum(v), typeof(total(v)), total(v) FROM nulls_t GROUP BY g ORDER BY g;
CREATE TABLE mix_t(g INT, v);
INSERT INTO mix_t VALUES
  (1, 5), (1, -5), (1, NULL),
  (2, 10), (2, 20), (2, 1.5),
  (3, 10), (3, '2.5'),
  (4, 10), (4, 'abc'),
  (5, 1.0), (5, 2),
  (6, 1), (6, 2), (6, 9223372036854775807);
SELECT g, count(*), count(v), typeof(sum(v)), sum(v), typeof(total(v)), total(v)
  FROM mix_t WHERE g <= 5 GROUP BY g ORDER BY g;
SELECT g, count(*), count(v), typeof(total(v)), total(v)
  FROM mix_t GROUP BY g ORDER BY g;
SELECT count(DISTINCT g), sum(DISTINCT v) FROM mix_t WHERE g IN (1, 2);
SELECT count(*) FILTER (WHERE v IS NOT NULL), sum(v) FILTER (WHERE g = 1) FROM mix_t;
CREATE TABLE win_t(id INT PRIMARY KEY, v INT);
INSERT INTO win_t VALUES
  (1, 9223372036854775807),
  (2, 10),
  (3, -10),
  (4, NULL),
  (5, 7);
SELECT id,
  count(*) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),
  count(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),
  total(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
  FROM win_t ORDER BY id;
SELECT id,
  sum(v) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW)
  FROM win_t WHERE id >= 2 ORDER BY id;
"

oracle_error "vdbe_inline_sum_int64_overflow" "integer overflow" "
CREATE TABLE ov_t(id INT PRIMARY KEY, v INT);
INSERT INTO ov_t VALUES (1, 10), (2, 20), (3, 9223372036854775807);
SELECT sum(v) FROM ov_t;
"

oracle "vdbe_op_copy_edge_cases" "
CREATE TABLE cp_t(id INT PRIMARY KEY, g, v);
INSERT INTO cp_t VALUES
  (1, 1, 100), (2, 1, 100),
  (3, 2, 3.14), (4, 2, 3.14),
  (5, 3, NULL), (6, 3, NULL),
  (7, 4, ''), (8, 4, ''),
  (9, 5, printf('%.*c', 120, 'x')), (10, 5, printf('%.*c', 120, 'x')),
  (11, 6, zeroblob(100)), (12, 6, zeroblob(100));
SELECT DISTINCT typeof(v), length(v), v FROM cp_t ORDER BY id;
SELECT g, typeof(v), length(v), count(*) FROM cp_t GROUP BY g, v ORDER BY g;
"


echo "--- OP_SumRange, SIMD OP_CountLike, and TK_VECTOR OP_CountIndexRange ---"

oracle "sum_range_intkey_edges" "
CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER, v);
INSERT INTO t VALUES
  (-10, -100, -100),
  (1, 0, 0),
  (2, 1, 1),
  (3, 127, 127),
  (4, 32767, 32767),
  (5, 8388607, 8388607),
  (6, 2147483647, 2147483647),
  (7, NULL, NULL),
  (8, 10, '42'),
  (9, 20, '1.5'),
  (10, 30, 'abc'),
  (11, 40, X'0102'),
  (12, 50, 2.5);
SELECT SUM(k) FROM t WHERE id BETWEEN -10 AND 7;
SELECT TOTAL(k) FROM t WHERE id BETWEEN -10 AND 7;
SELECT SUM(k) FROM t WHERE id BETWEEN 7 AND 7;
SELECT TOTAL(k) FROM t WHERE id BETWEEN 7 AND 7;
SELECT SUM(k) FROM t WHERE id BETWEEN 100 AND 200;
SELECT TOTAL(k) FROM t WHERE id BETWEEN 100 AND 200;
SELECT SUM(k) FROM t WHERE id BETWEEN 5 AND 1;
SELECT TOTAL(k) FROM t WHERE id BETWEEN 5 AND 1;
SELECT SUM(k) FROM t WHERE id BETWEEN NULL AND 5;
SELECT TOTAL(k) FROM t WHERE id BETWEEN NULL AND 5;
SELECT SUM(k) FROM t WHERE id BETWEEN 1 AND NULL;
SELECT TOTAL(k) FROM t WHERE id BETWEEN 1 AND NULL;
SELECT SUM(k) FROM t WHERE id > 1 AND id < 6;
SELECT SUM(k) FROM t WHERE id >= 1 AND id < 6;
SELECT SUM(k) FROM t WHERE id > 1 AND id <= 6;
SELECT SUM(k) FROM t WHERE id >= 1.5 AND id <= 4.5;
SELECT SUM(k) FROM t WHERE id >= -1e20 AND id <= 1e20;
SELECT SUM(k) FROM t WHERE id >= '2' AND id <= '5';
SELECT SUM(k) FROM t WHERE id >= 'zzz' AND id <= 'zzzz';
SELECT SUM(id) FROM t WHERE id BETWEEN 1 AND 6;
SELECT SUM(v) FROM t WHERE id BETWEEN 8 AND 12;
SELECT TOTAL(v) FROM t WHERE id BETWEEN 8 AND 12;
SELECT SUM(v) FROM t WHERE id BETWEEN 8 AND 8;
SELECT SUM(v) FROM t WHERE id BETWEEN 9 AND 9;
SELECT SUM(v) FROM t WHERE id BETWEEN 10 AND 10;
SELECT SUM(v) FROM t WHERE id BETWEEN 11 AND 11;
SELECT SUM(DISTINCT k) FROM t WHERE id BETWEEN 1 AND 12;
"

oracle_error "sum_range_int64_overflow" "integer overflow" "
CREATE TABLE t(id INTEGER PRIMARY KEY, k INTEGER);
INSERT INTO t VALUES (1, 9223372036854775807), (2, 1);
SELECT SUM(k) FROM t WHERE id BETWEEN 1 AND 2;
"

oracle "sum_range_overflow_total_and_mixed_real" "
CREATE TABLE t(id INTEGER PRIMARY KEY, k);
INSERT INTO t VALUES (1, 9223372036854775807), (2, 1), (3, 0.5);
SELECT TOTAL(k) FROM t WHERE id BETWEEN 1 AND 2;
SELECT SUM(k) FROM t WHERE id BETWEEN 1 AND 3;
SELECT TOTAL(k) FROM t WHERE id BETWEEN 1 AND 3;
"

oracle "sum_range_alter_default_and_real_aff_and_gen" "
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT);
INSERT INTO t VALUES (1, 10), (2, 20), (3, 30);
ALTER TABLE t ADD COLUMN d INT DEFAULT 5;
INSERT INTO t VALUES (4, 40, 100);
SELECT SUM(d) FROM t WHERE id BETWEEN 1 AND 4;
SELECT TOTAL(d) FROM t WHERE id BETWEEN 1 AND 4;
SELECT SUM(d) FROM t WHERE id BETWEEN 1 AND 3;
CREATE TABLE tr(id INTEGER PRIMARY KEY, r REAL);
INSERT INTO tr VALUES (1, 5), (2, 10);
SELECT typeof(SUM(r)), SUM(r) FROM tr WHERE id BETWEEN 1 AND 2;
CREATE TABLE tg(id INTEGER PRIMARY KEY, x INT, gv INT GENERATED ALWAYS AS (x * 2) VIRTUAL);
INSERT INTO tg(id, x) VALUES (1, 3), (2, 4), (3, 5);
SELECT SUM(gv) FROM tg WHERE id BETWEEN 1 AND 3;
"

oracle "sum_range_uncommitted_tx_and_pk_shapes" "
CREATE TABLE t_int(id INTEGER PRIMARY KEY, k INT);
CREATE TABLE t_txt(id TEXT PRIMARY KEY, k INT);
CREATE TABLE t_blob(id BLOB PRIMARY KEY, k INT);
CREATE TABLE t_comp(a INT NOT NULL, b INT NOT NULL, k INT, PRIMARY KEY(a, b)) WITHOUT ROWID;
CREATE TABLE t_desc(id INTEGER PRIMARY KEY DESC, k INT) WITHOUT ROWID;
INSERT INTO t_int VALUES (1, 10), (2, 20), (3, 30), (4, 40);
INSERT INTO t_txt VALUES ('a', 10), ('b', 20), ('c', 30), ('d', 40);
INSERT INTO t_blob VALUES (X'01', 10), (X'02', 20), (X'03', 30), (X'04', 40);
INSERT INTO t_comp VALUES (1, 1, 10), (1, 2, 20), (2, 1, 30), (2, 2, 40);
INSERT INTO t_desc VALUES (1, 10), (2, 20), (3, 30), (4, 40);
SELECT SUM(k) FROM t_txt WHERE id BETWEEN 'a' AND 'c';
SELECT SUM(k) FROM t_txt WHERE id > 'a' AND id < 'd';
SELECT SUM(k) FROM t_blob WHERE id BETWEEN X'01' AND X'03';
SELECT SUM(k) FROM t_comp WHERE (a, b) BETWEEN (1, 2) AND (2, 1);
SELECT TOTAL(k) FROM t_comp WHERE (a, b) BETWEEN (1, 2) AND (2, 1);
SELECT SUM(k) FROM t_comp WHERE (a, b) > (1, 1) AND (a, b) < (2, 2);
SELECT SUM(k) FROM t_comp WHERE (a, b) BETWEEN (1, NULL) AND (2, 2);
SELECT SUM(k) FROM t_comp WHERE (a, b) BETWEEN (1, 1) AND (2, NULL);
SELECT SUM(k) FROM t_comp WHERE (a, b) BETWEEN (NULL, 1) AND (2, 2);
SELECT SUM(k) FROM t_desc WHERE id BETWEEN 2 AND 3;
BEGIN;
INSERT INTO t_int VALUES (5, 50);
UPDATE t_int SET k = 200 WHERE id = 2;
DELETE FROM t_int WHERE id = 3;
SELECT SUM(k) FROM t_int WHERE id BETWEEN 1 AND 5;
INSERT INTO t_comp VALUES (2, 3, 50);
UPDATE t_comp SET k = 200 WHERE a = 1 AND b = 2;
DELETE FROM t_comp WHERE a = 2 AND b = 1;
SELECT SUM(k) FROM t_comp WHERE (a, b) BETWEEN (1, 1) AND (2, 3);
ROLLBACK;
SELECT SUM(k) FROM t_int WHERE id BETWEEN 1 AND 5;
SELECT SUM(k) FROM t_comp WHERE (a, b) BETWEEN (1, 1) AND (2, 3);
"

oracle "count_like_simd_and_edges" "
CREATE TABLE tl(id INTEGER PRIMARY KEY, c);
INSERT INTO tl VALUES
  (1, 'abc'),
  (2, 'XXXABCYYY'),
  (3, '0123456789abcdef_abc_0123456789'),
  (4, '0123456789abcdeABC0123456789'),
  (5, printf('%.*c', 57, 'z') || 'AbC'),
  (6, printf('%.*c', 47, 'q') || 'aBc'),
  (7, 'abc' || char(0) || 'xyz'),
  (8, 'xyz' || char(0) || 'abc'),
  (9, char(0) || 'abc'),
  (10, ''),
  (11, NULL),
  (12, 12345),
  (13, 12.5),
  (14, X'616263'),
  (15, 'café_日本語_test'),
  (16, '100% real_match'),
  (17, printf('%.*c', 64, 'm') || 'NEEDLE_1234567890_LONG_PATTERN_XYZ');
SELECT count(*) FROM tl WHERE c LIKE '%abc%';
SELECT count(c) FROM tl WHERE c LIKE '%abc%';
SELECT count(*) FROM tl WHERE c LIKE '%xyz%';
SELECT count(*) FROM tl WHERE c LIKE '%%';
SELECT count(*) FROM tl WHERE c LIKE '%a%';
SELECT count(*) FROM tl WHERE c LIKE '%ab%';
SELECT count(*) FROM tl WHERE c LIKE '%23%';
SELECT count(*) FROM tl WHERE c LIKE '%.5%';
SELECT count(*) FROM tl WHERE c LIKE '%café%';
SELECT count(*) FROM tl WHERE c LIKE '%日本語%';
SELECT count(*) FROM tl WHERE c LIKE '%NEEDLE_1234567890_LONG_PATTERN_XYZ%';
SELECT count(*) FROM tl WHERE c LIKE '%100!% real!_match%' ESCAPE '!';
SELECT count(*) FROM tl WHERE c LIKE NULL;
SELECT id FROM tl WHERE c LIKE '%abc%' ORDER BY id;
PRAGMA case_sensitive_like = ON;
SELECT count(*) FROM tl WHERE c LIKE '%abc%';
SELECT count(*) FROM tl WHERE c LIKE '%ABC%';
SELECT count(*) FROM tl WHERE c LIKE '%AbC%';
SELECT id FROM tl WHERE c LIKE '%abc%' ORDER BY id;
PRAGMA case_sensitive_like = OFF;
SELECT count(*) FROM tl WHERE c LIKE '%abc%';
"

oracle "count_like_default_tx_and_without_rowid" "
CREATE TABLE td(id INTEGER PRIMARY KEY, x INT);
INSERT INTO td VALUES (1, 1), (2, 2), (3, 3);
ALTER TABLE td ADD COLUMN c TEXT DEFAULT 'has_abc_default';
INSERT INTO td VALUES (4, 4, 'no_match');
SELECT count(*) FROM td WHERE c LIKE '%abc%';
SELECT count(*) FROM td WHERE c LIKE '%no_match%';
CREATE TABLE tw(a INT NOT NULL, b INT NOT NULL, c TEXT, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO tw VALUES
  (1, 1, 'hello_abc_world'),
  (1, 2, 'nothing_here_at_all_padding_padding_padding_padding_padding'),
  (2, 1, 'UPPER_ABC_MATCH_padding_padding_padding_padding_padding'),
  (2, 2, NULL);
SELECT count(*) FROM tw WHERE c LIKE '%abc%';
BEGIN;
INSERT INTO tw VALUES (3, 1, 'tx_inserted_abc');
UPDATE tw SET c = 'cleared' WHERE a = 1 AND b = 1;
DELETE FROM tw WHERE a = 2 AND b = 1;
SELECT count(*) FROM tw WHERE c LIKE '%abc%';
ROLLBACK;
SELECT count(*) FROM tw WHERE c LIKE '%abc%';
"

oracle "vector_count_index_range_edges" "
CREATE TABLE vc(a INT NOT NULL, b INT NOT NULL, k INT NOT NULL, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO vc VALUES
  (1, 1, 10), (1, 2, 20), (1, 3, 30),
  (2, 1, 40), (2, 2, 50), (2, 3, 60),
  (3, 1, 70), (3, 2, 80);
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (1, 2) AND (2, 2);
SELECT count(k) FROM vc WHERE (a, b) BETWEEN (1, 2) AND (2, 2);
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (3, 1) AND (1, 1);
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (1, NULL) AND (3, 1);
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (1, 1) AND (3, NULL);
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (NULL, 1) AND (3, 1);
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (1, 1) AND (NULL, 1);
BEGIN;
INSERT INTO vc VALUES (2, 4, 99);
DELETE FROM vc WHERE a = 1 AND b = 2;
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (1, 1) AND (2, 4);
ROLLBACK;
SELECT count(*) FROM vc WHERE (a, b) BETWEEN (1, 1) AND (2, 4);
CREATE TABLE vn(a INT, b INT);
CREATE INDEX vn_idx ON vn(a, b);
INSERT INTO vn VALUES (1, 1), (1, NULL), (2, NULL), (2, 2), (3, 1);
SELECT count(*) FROM vn WHERE (a, b) BETWEEN (1, 1) AND (2, 2);
SELECT count(*) FROM vn WHERE (a, b) BETWEEN (1, NULL) AND (3, 3);
SELECT count(*) FROM vn WHERE (a, b) BETWEEN (1, 1) AND (3, NULL);
CREATE TABLE vd(a INT NOT NULL, b INT NOT NULL, PRIMARY KEY(a ASC, b DESC)) WITHOUT ROWID;
INSERT INTO vd VALUES (1, 1), (1, 2), (2, 1), (2, 2);
SELECT count(*) FROM vd WHERE (a, b) BETWEEN (1, 1) AND (2, 1);
CREATE TABLE vnc(a TEXT NOT NULL COLLATE NOCASE, b TEXT NOT NULL COLLATE NOCASE, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO vnc VALUES ('a', 'b'), ('A', 'C'), ('b', 'a'), ('B', 'z');
SELECT count(*) FROM vnc WHERE (a, b) BETWEEN ('a', 'b') AND ('b', 'a');
CREATE TABLE vbig(a INT NOT NULL, b INT NOT NULL, PRIMARY KEY(a, b)) WITHOUT ROWID;
INSERT INTO vbig VALUES
  (1, 9007199254740991),
  (1, 9007199254740992),
  (1, 9007199254740993),
  (1, 9007199254740994);
SELECT count(*) FROM vbig WHERE (a, b) BETWEEN (1, 9007199254740991) AND (1, 9007199254740992);
SELECT count(*) FROM vbig WHERE (a, b) BETWEEN (1, 9007199254740992) AND (1, 9007199254740993);
"

stock_oracle_finish
