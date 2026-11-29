#!/bin/bash
# Merge schema actions and virtual table rebuilds must qualify main.* so
# session TEMP tables with the same name are not targeted instead.
. "$(dirname "$0")/lib/doltlite_test_common.sh"

echo "=== Doltlite merge temp table shadowing ==="
echo ""

TDIR=$(mktemp -d /tmp/test_merge_temp_shadow_XXXXXX)
trap 'rm -rf "$TDIR"' EXIT

# 1. Dual ADD COLUMN + lifted CREATE INDEX with shadowing TEMP TABLE t
DB1="$TDIR/add_col.db"
SETUP1="
CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT);
INSERT INTO t VALUES(1, 'base');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
ALTER TABLE t ADD COLUMN c_feat TEXT DEFAULT 'df';
CREATE INDEX ix_feat ON t(c_feat);
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN c_main TEXT DEFAULT 'dm';
SELECT dolt_commit('-Am', 'main');
"
if dltest_require "add_col_setup" "$DB1" "$SETUP1"; then
  run_test "add_col_temp_shadow" \
    "CREATE TEMP TABLE t(temp_only INT);
     INSERT INTO temp.t VALUES(99);
     SELECT length(dolt_merge('feat'))=40;
     SELECT sql FROM main.sqlite_schema WHERE name IN ('t','ix_feat') ORDER BY name;
     SELECT id, a, c_main, c_feat FROM main.t;
     SELECT id FROM main.t INDEXED BY ix_feat WHERE c_feat='df';
     SELECT sql FROM sqlite_temp_schema WHERE name='t';
     SELECT count(*) FROM sqlite_temp_schema WHERE type='index';
     SELECT temp_only FROM temp.t;" \
    "1
CREATE INDEX ix_feat ON t(c_feat)
CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT, c_main TEXT DEFAULT 'dm', c_feat TEXT DEFAULT 'df')
1|base|dm|df
1
CREATE TABLE t(temp_only INT)
0
99" "$DB1"
  run_test "add_col_integrity" "PRAGMA integrity_check;" "ok" "$DB1"
fi

# 2. RENAME COLUMN with shadowing TEMP TABLE t
DB2="$TDIR/rename_col.db"
SETUP2="
CREATE TABLE t(id INTEGER PRIMARY KEY, old_col TEXT, other INT);
INSERT INTO t VALUES(1, 'v', 10);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
ALTER TABLE t RENAME COLUMN old_col TO new_col;
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN main_col INT DEFAULT 7;
SELECT dolt_commit('-Am', 'main');
"
if dltest_require "rename_col_setup" "$DB2" "$SETUP2"; then
  run_test "rename_col_temp_shadow" \
    "CREATE TEMP TABLE t(old_col TEXT);
     INSERT INTO temp.t VALUES('keep');
     SELECT length(dolt_merge('feat'))=40;
     SELECT id, new_col, other, main_col FROM main.t;
     SELECT old_col FROM temp.t;
     SELECT sql FROM sqlite_temp_schema WHERE name='t';" \
    "1
1|v|10|7
keep
CREATE TABLE t(old_col TEXT)" "$DB2"
  run_test "rename_col_integrity" "PRAGMA integrity_check;" "ok" "$DB2"
fi

# 3. DROP COLUMN with shadowing TEMP TABLE t
DB3="$TDIR/drop_col.db"
SETUP3="
CREATE TABLE t(id INTEGER PRIMARY KEY, drop_me TEXT, keep_me INT);
INSERT INTO t VALUES(1, 'x', 2);
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
ALTER TABLE t DROP COLUMN drop_me;
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN main_col INT DEFAULT 3;
SELECT dolt_commit('-Am', 'main');
"
if dltest_require "drop_col_setup" "$DB3" "$SETUP3"; then
  run_test "drop_col_temp_shadow" \
    "CREATE TEMP TABLE t(drop_me TEXT, keep_me INT);
     INSERT INTO temp.t VALUES('still_here', 42);
     SELECT length(dolt_merge('feat'))=40;
     SELECT sql FROM main.sqlite_schema WHERE name='t';
     SELECT id, keep_me, main_col FROM main.t;
     SELECT drop_me, keep_me FROM temp.t;" \
    "1
CREATE TABLE t(id INTEGER PRIMARY KEY, keep_me INT, main_col INT DEFAULT 3)
1|2|3
still_here|42" "$DB3"
  run_test "drop_col_integrity" "PRAGMA integrity_check;" "ok" "$DB3"
fi

# 4. RENAME TABLE with shadowing TEMP TABLE t
DB4="$TDIR/rename_tbl.db"
SETUP4="
CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);
INSERT INTO t VALUES(1, 'one');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
ALTER TABLE t RENAME TO t_renamed;
SELECT dolt_commit('-Am', 'feat');
SELECT dolt_checkout('main');
ALTER TABLE t ADD COLUMN extra INT DEFAULT 5;
SELECT dolt_commit('-Am', 'main');
"
if dltest_require "rename_tbl_setup" "$DB4" "$SETUP4"; then
  run_test "rename_tbl_temp_shadow" \
    "CREATE TEMP TABLE t(temp_v TEXT);
     INSERT INTO temp.t VALUES('untouched');
     SELECT length(dolt_merge('feat'))=40;
     SELECT name FROM main.sqlite_schema WHERE type='table' AND name IN ('t','t_renamed') ORDER BY name;
     SELECT id, v, extra FROM main.t_renamed;
     SELECT name FROM sqlite_temp_schema WHERE type='table' ORDER BY name;
     SELECT temp_v FROM temp.t;" \
    "1
t_renamed
1|one|5
t
untouched" "$DB4"
  run_test "rename_tbl_integrity" "PRAGMA integrity_check;" "ok" "$DB4"
fi

# 5. FTS5 virtual table rebuild with shadowing TEMP TABLE docs
DB5="$TDIR/fts5_rebuild.db"
SETUP5="
CREATE VIRTUAL TABLE docs USING fts5(body);
INSERT INTO docs(rowid, body) VALUES(1, 'alpha');
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO docs(rowid, body) VALUES(2, 'bravo');
SELECT dolt_commit('-am', 'feat');
SELECT dolt_checkout('main');
INSERT INTO docs(rowid, body) VALUES(3, 'charlie');
SELECT dolt_commit('-am', 'main');
"
if dltest_require "fts5_setup" "$DB5" "$SETUP5"; then
  run_test "fts5_rebuild_temp_shadow" \
    "CREATE TEMP TABLE docs(docs TEXT);
     INSERT INTO temp.docs VALUES('temp_row');
     SELECT length(dolt_merge('feat'))=40;
     SELECT rowid FROM main.docs WHERE docs MATCH 'bravo';
     SELECT rowid FROM main.docs WHERE docs MATCH 'charlie';
     SELECT count(*) FROM temp.docs;
     SELECT docs FROM temp.docs;" \
    "1
2
3
1
temp_row" "$DB5"
  run_test "fts5_integrity" "PRAGMA integrity_check;" "ok" "$DB5"
fi

# 6. vec1 virtual table rebuild with shadowing TEMP TABLEs vecs, vecs_base, vecs_model
DB6="$TDIR/vec1_rebuild.db"
python3 -c "
import struct, random
random.seed(3)
with open('$TDIR/pq600.sql','w') as f:
    for i in range(1, 601):
        v = [random.uniform(-1,1) for _ in range(8)]
        blob = ''.join(f'{b:02x}' for b in struct.pack('<8f', *v))
        f.write(f\"INSERT INTO vecs(rowid, vector) VALUES ({i}, x'{blob}');\n\")
"
SETUP6="
CREATE VIRTUAL TABLE vecs USING vec1(vector);
.read $TDIR/pq600.sql
CREATE TABLE m(id INTEGER PRIMARY KEY, v BLOB);
INSERT INTO m SELECT 1, vec1_train(vector, '{nbucket: 8, codesize: 4, distance: \"l2\"}') FROM vecs_base;
INSERT INTO vecs(cmd, arg) VALUES ('rebuild', (SELECT v FROM m));
SELECT dolt_commit('-Am', 'base');
SELECT dolt_checkout('-b', 'feat');
INSERT INTO vecs(rowid, vector) VALUES (7001, x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f');
SELECT dolt_commit('-am', 'feat');
SELECT dolt_checkout('main');
INSERT INTO vecs(rowid, vector) VALUES (8001, x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f');
SELECT dolt_commit('-am', 'main');
"
if dltest_require "vec1_setup" "$DB6" "$SETUP6"; then
  run_test "vec1_rebuild_temp_shadow" \
    "CREATE TEMP TABLE vecs(cmd TEXT, arg BLOB);
     CREATE TEMP TABLE vecs_base(vector TEXT);
     INSERT INTO temp.vecs_base VALUES('not_a_blob');
     CREATE TEMP TABLE vecs_model(id INT, val TEXT);
     INSERT INTO temp.vecs_model VALUES(1, 'bogus');
     SELECT length(dolt_merge('feat'))=40;
     SELECT count(*) FROM main.vecs(x'0000803f0000803f0000803f0000803f0000803f0000803f0000803f0000803f', '{k: 16, nprobe: 8}') WHERE rowid=7001;
     SELECT count(*) FROM main.vecs(x'0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f0ad7a33f', '{k: 16, nprobe: 8}') WHERE rowid=8001;
     SELECT count(*) FROM temp.vecs;
     SELECT vector FROM temp.vecs_base;
     SELECT val FROM temp.vecs_model;" \
    "1
1
1
0
not_a_blob
bogus" "$DB6"
  run_test "vec1_integrity" "PRAGMA integrity_check;" "ok" "$DB6"
fi

dltest_finish
