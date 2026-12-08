#!/bin/bash
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite dolt_status Pushdown Tests ==="

DB1="$DLTEST_TMPDIR/test_status_pd_rename.db"
rm -f "$DB1"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE c(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO a VALUES(1,'a');
INSERT INTO b VALUES(1,'b');
INSERT INTO c VALUES(1,'c');
SELECT dolt_commit('-Am','base');
ALTER TABLE a RENAME TO z;" | $DOLTLITE "$DB1" >/dev/null

run_test "rename_order_shift_unfiltered" \
  "SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "a -> z|0|renamed" "$DB1"

run_test "rename_order_shift_eq_compound" \
  "SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'a -> z';" \
  "a -> z|0|renamed" "$DB1"

run_test "rename_order_shift_eq_compound_matches_unpushed" \
  "SELECT (SELECT group_concat(table_name || '|' || staged || '|' || status, ',') FROM dolt_status WHERE table_name = 'a -> z')
        IS (SELECT group_concat(table_name || '|' || staged || '|' || status, ',') FROM dolt_status WHERE table_name || '' = 'a -> z');" \
  "1" "$DB1"

run_test "rename_order_shift_eq_new_name_empty" \
  "SELECT count(*) FROM dolt_status WHERE table_name = 'z';" \
  "0" "$DB1"

run_test "rename_order_shift_eq_old_name_empty" \
  "SELECT count(*) FROM dolt_status WHERE table_name = 'a';" \
  "0" "$DB1"

run_test "rename_order_shift_staged" \
  "SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'a -> z';
   SELECT count(*) FROM dolt_status WHERE table_name = 'z';
   SELECT count(*) FROM dolt_status WHERE table_name = 'a';" \
  "0
a -> z|1|renamed
0
0" "$DB1"

DB2="$DLTEST_TMPDIR/test_status_pd_ignore.db"
rm -f "$DB2"
echo "INSERT INTO dolt_ignore VALUES('ign_seq', 1), ('ign_fts', 1);
SELECT dolt_commit('-Am','ignore');
CREATE TABLE ign_seq(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT);
INSERT INTO ign_seq(v) VALUES('x');
CREATE VIRTUAL TABLE ign_fts USING fts5(content);
INSERT INTO ign_fts VALUES('hello');" | $DOLTLITE "$DB2" >/dev/null

run_test "ignore_unfiltered_empty" \
  "SELECT count(*) FROM dolt_status;" \
  "0" "$DB2"

run_test "ignore_eq_sqlite_sequence_empty" \
  "SELECT count(*) FROM dolt_status WHERE table_name = 'sqlite_sequence';" \
  "0" "$DB2"

run_test "ignore_eq_sqlite_sequence_matches_unpushed" \
  "SELECT (SELECT count(*) FROM dolt_status WHERE table_name = 'sqlite_sequence')
        = (SELECT count(*) FROM dolt_status WHERE table_name || '' = 'sqlite_sequence');" \
  "1" "$DB2"

run_test "ignore_eq_fts5_shadow_empty" \
  "SELECT count(*) FROM dolt_status WHERE table_name = 'ign_fts_data';" \
  "0" "$DB2"

run_test "ignore_eq_fts5_shadow_matches_unpushed" \
  "SELECT (SELECT count(*) FROM dolt_status WHERE table_name = 'ign_fts_data')
        = (SELECT count(*) FROM dolt_status WHERE table_name || '' = 'ign_fts_data');" \
  "1" "$DB2"

DB3="$DLTEST_TMPDIR/test_status_pd_staged_cv.db"
rm -f "$DB3"
echo "CREATE TABLE p(id INTEGER PRIMARY KEY);
CREATE TABLE c(id INTEGER PRIMARY KEY, pid INT REFERENCES p(id));
CREATE TABLE other(id INTEGER PRIMARY KEY);
INSERT INTO p VALUES(1);
SELECT dolt_commit('-Am','base');
PRAGMA foreign_keys = OFF;
INSERT INTO c VALUES(1, 999);
INSERT INTO other VALUES(1);
SELECT dolt_add('c', 'other');
SELECT dolt_verify_constraints();" | $DOLTLITE "$DB3" >/dev/null

run_test "staged_cv_unfiltered" \
  "SELECT table_name, staged, status FROM dolt_status ORDER BY table_name, staged;" \
  "c|0|constraint violation
other|1|modified" "$DB3"

run_test "staged_cv_staged_eq_1_matches_unpushed" \
  "SELECT table_name, staged, status FROM dolt_status WHERE staged = 1 ORDER BY table_name;" \
  "other|1|modified" "$DB3"

run_test "staged_cv_staged_eq_1_and_table_eq_c_empty" \
  "SELECT count(*) FROM dolt_status WHERE staged = 1 AND table_name = 'c';" \
  "0" "$DB3"

run_test "staged_cv_matches_staged_plus_0" \
  "SELECT (SELECT group_concat(table_name || '|' || staged || '|' || status, ',') FROM dolt_status WHERE staged = 1)
        IS (SELECT group_concat(table_name || '|' || staged || '|' || status, ',') FROM dolt_status WHERE staged + 0 = 1);" \
  "1" "$DB3"

DB4="$DLTEST_TMPDIR/test_status_pd_noncanon_rename.db"
rm -f "$DB4"
echo "CREATE TABLE users (
  id INT PRIMARY KEY,
  name TEXT
);
CREATE TABLE ctbl (
  -- pk column
  id INT PRIMARY KEY,
  cval TEXT /* trailing */
);
CREATE   TABLE  sp_tbl (
  id INT PRIMARY KEY,
  sval TEXT
);
CREATE TABLE \"a(1)\" (
  id INT PRIMARY KEY,
  pval TEXT
);
CREATE TABLE empty_ml (
  id INT PRIMARY KEY,
  eval TEXT
);
INSERT INTO users VALUES (1, 'alice');
INSERT INTO ctbl VALUES (1, 'c');
INSERT INTO sp_tbl VALUES (1, 's');
INSERT INTO \"a(1)\" VALUES (1, 'p');
SELECT dolt_commit('-Am', 'init');
ALTER TABLE users RENAME TO accounts;
ALTER TABLE ctbl RENAME TO ctbl2;
ALTER TABLE sp_tbl RENAME TO sp_tbl2;
ALTER TABLE \"a(1)\" RENAME TO \"b(2)\";
ALTER TABLE empty_ml RENAME TO empty_ml2;" | $DOLTLITE "$DB4" >/dev/null

run_test "rename_noncanon_ddl_unfiltered" \
  "SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "a(1) -> b(2)|0|renamed
ctbl -> ctbl2|0|renamed
empty_ml -> empty_ml2|0|renamed
sp_tbl -> sp_tbl2|0|renamed
users -> accounts|0|renamed" "$DB4"

run_test "rename_noncanon_ddl_filtered" \
  "SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'users -> accounts';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'ctbl -> ctbl2';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'sp_tbl -> sp_tbl2';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'a(1) -> b(2)';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'empty_ml -> empty_ml2';
   SELECT count(*) FROM dolt_status WHERE table_name = 'accounts';
   SELECT count(*) FROM dolt_status WHERE table_name = 'users';" \
  "users -> accounts|0|renamed
ctbl -> ctbl2|0|renamed
sp_tbl -> sp_tbl2|0|renamed
a(1) -> b(2)|0|renamed
empty_ml -> empty_ml2|0|renamed
0
0" "$DB4"

run_test "rename_noncanon_ddl_staged" \
  "SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "0
a(1) -> b(2)|1|renamed
ctbl -> ctbl2|1|renamed
empty_ml -> empty_ml2|1|renamed
sp_tbl -> sp_tbl2|1|renamed
users -> accounts|1|renamed" "$DB4"

DB5="$DLTEST_TMPDIR/test_status_pd_2to1_rename.db"
rm -f "$DB5"
echo "CREATE TABLE t1(id INT PRIMARY KEY, v TEXT);
CREATE TABLE t2(id INT PRIMARY KEY, v TEXT);
INSERT INTO t1 VALUES (1, 'a');
INSERT INTO t2 VALUES (1, 'a');
SELECT dolt_commit('-Am', 'init');
DROP TABLE t1;
DROP TABLE t2;
CREATE TABLE dummy1(x INT);
CREATE TABLE dummy2(x INT);
CREATE TABLE t3(id INT PRIMARY KEY, v TEXT);
INSERT INTO t3 VALUES (1, 'a');" | $DOLTLITE "$DB5" >/dev/null

run_test "rename_2to1_unfiltered" \
  "SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;" \
  "dummy1|0|new table
dummy2|0|new table
t1|0|deleted
t2|0|deleted
t3|0|new table" "$DB5"

run_test "rename_2to1_filtered_matches_unfiltered" \
  "SELECT count(*) FROM dolt_status WHERE table_name = 't1 -> t3';
   SELECT count(*) FROM dolt_status WHERE table_name = 't2 -> t3';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 't3';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 't1';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 't2';" \
  "0
0
t3|0|new table
t1|0|deleted
t2|0|deleted" "$DB5"

DB6="$DLTEST_TMPDIR/test_status_pd_2to1_empty.db"
rm -f "$DB6"
echo "CREATE TABLE e1(id INT PRIMARY KEY, v TEXT);
CREATE TABLE e2(id INT PRIMARY KEY, v TEXT);
SELECT dolt_commit('-Am', 'init');
DROP TABLE e1;
DROP TABLE e2;
CREATE TABLE dummy1(x INT);
CREATE TABLE dummy2(x INT);
CREATE TABLE e3(id INT PRIMARY KEY, v TEXT);" | $DOLTLITE "$DB6" >/dev/null

run_test "rename_2to1_empty_matches_unfiltered" \
  "SELECT table_name, staged, status FROM dolt_status ORDER BY table_name;
   SELECT '---';
   SELECT count(*) FROM dolt_status WHERE table_name = 'e1 -> e3';
   SELECT table_name, staged, status FROM dolt_status WHERE table_name = 'e3';" \
  "dummy1|0|new table
dummy2|0|new table
e1|0|deleted
e2|0|deleted
e3|0|new table
---
0
e3|0|new table" "$DB6"

# Clean catalog hash cache invalidation across DML, rollback, savepoint,
# PRAGMA meta, DDL/index changes, checkout (same & different catalog),
# reset --hard, and add -A (with and without dolt_ignore).
DB7="$DLTEST_TMPDIR/test_status_cat_cache_inv.db"
rm -f "$DB7" "${DB7}-wal"
echo "CREATE TABLE a(id INTEGER PRIMARY KEY, v TEXT);
CREATE TABLE b(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO a VALUES (1, 'one');
INSERT INTO b VALUES (1, 'x');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_branch('same_cat_branch');
SELECT dolt_branch('diff_cat_branch');
SELECT dolt_checkout('diff_cat_branch');
INSERT INTO b VALUES (2, 'y');
SELECT dolt_commit('-Am', 'diff_b');
SELECT dolt_checkout('main');" | $DOLTLITE "$DB7" >/dev/null

run_test "cat_cache_fresh_open_clean" \
  "SELECT count(*) FROM dolt_status;
   SELECT count(*) FROM dolt_diff_stat('HEAD','WORKING');
   SELECT count(*) FROM dolt_diff_summary('HEAD','WORKING');" \
  "0
0
0" "$DB7"

run_test "cat_cache_dml_rollback_savepoint" \
  "SELECT count(*) FROM dolt_status;
   INSERT INTO a VALUES (2, 'two');
   SELECT table_name, status FROM dolt_status;
   BEGIN;
   INSERT INTO b VALUES (9, 'tmp');
   ROLLBACK;
   SELECT table_name, status FROM dolt_status;
   SAVEPOINT sp1;
   INSERT INTO b VALUES (10, 'sp');
   SELECT count(*) FROM dolt_status;
   ROLLBACK TO sp1;
   RELEASE sp1;
   SELECT table_name, status FROM dolt_status;
   SELECT dolt_reset('--hard');
   SELECT count(*) FROM dolt_status;" \
  "0
a|modified
a|modified
2
a|modified
0
0" "$DB7"

run_test "cat_cache_pragma_user_version_invalidates" \
  "SELECT count(*) FROM dolt_status;
   PRAGMA user_version = 42;
   SELECT length(dolt_commit('-Am', 'uv42'));
   PRAGMA user_version;
   PRAGMA application_id = 77;
   SELECT length(dolt_commit('-Am', 'appid77'));
   PRAGMA application_id;
   SELECT dolt_reset('--hard', 'HEAD~2');
   PRAGMA user_version;
   PRAGMA application_id;" \
  "0
40
42
40
77
0
0
0" "$DB7"

run_test "cat_cache_same_and_diff_branch_checkout" \
  "SELECT dolt_checkout('same_cat_branch');
   SELECT count(*) FROM dolt_status;
   SELECT count(*) FROM b;
   SELECT dolt_checkout('diff_cat_branch');
   SELECT count(*) FROM dolt_status;
   SELECT count(*) FROM b;
   SELECT dolt_checkout('main');
   SELECT count(*) FROM dolt_status;
   SELECT count(*) FROM b;" \
  "0
0
1
0
0
2
0
0
1" "$DB7"

run_test "cat_cache_add_all_and_ignore_disjoin" \
  "INSERT INTO a VALUES (3, 'three');
   SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status;
   SELECT dolt_reset('--hard');
   INSERT INTO dolt_ignore VALUES ('ign_*', 1);
   SELECT length(dolt_commit('-Am', 'add_ignore'));
   CREATE TABLE ign_tmp(id INTEGER PRIMARY KEY);
   INSERT INTO a VALUES (4, 'four');
   SELECT dolt_add('-A');
   SELECT table_name, staged, status FROM dolt_status;
   SELECT dolt_reset('--hard', 'HEAD~1');" \
  "0
a|1|modified
0
40
0
a|1|modified
0" "$DB7"

rm -f "$DB1" "$DB2" "$DB3" "$DB4" "$DB5" "$DB6" "$DB7" "${DB7}-wal"
dltest_finish
