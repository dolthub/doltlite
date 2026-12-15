#!/bin/bash

# A table's number and the row id of its sqlite_schema row come from its name.
# Creating or dropping a table leaves every other table's number and row
# alone, and a schema reads back the same however it was arrived at.

set -u

DOLTLITE="${1:-./doltlite}"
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

SNAP="SELECT group_concat(name || ':' || rootpage || ':' || rowid, ' ')
  FROM (SELECT name, rootpage, rowid FROM sqlite_schema
        WHERE name IN ('keep','ikeep','sqlite_autoindex_keep_1') ORDER BY name);"

DB="$TMPROOT/a.db"
"$DOLTLITE" "$DB" "
  CREATE TABLE keep(id INTEGER PRIMARY KEY, u UNIQUE, v);
  CREATE INDEX ikeep ON keep(v);
  INSERT INTO keep VALUES(1,1,1);
  SELECT dolt_commit('-Am','keep');" >/dev/null 2>&1
BEFORE=$("$DOLTLITE" "$DB" "$SNAP" 2>&1)

"$DOLTLITE" "$DB" "
  CREATE TABLE aaa(x); CREATE TABLE zzz(x); CREATE TABLE kee(x);
  CREATE INDEX iaaa ON aaa(x); CREATE VIEW v1 AS SELECT * FROM keep;
  SELECT dolt_commit('-Am','more');" >/dev/null 2>&1
check "create_leaves_other_numbers" "$BEFORE" "$("$DOLTLITE" "$DB" "$SNAP" 2>&1)"

"$DOLTLITE" "$DB" "
  DROP TABLE aaa; DROP TABLE kee; DROP VIEW v1;
  SELECT dolt_commit('-Am','fewer');" >/dev/null 2>&1
check "drop_leaves_other_numbers" "$BEFORE" "$("$DOLTLITE" "$DB" "$SNAP" 2>&1)"
check "rows_survive" "1|1|1|ok" \
  "$("$DOLTLITE" "$DB" "SELECT * FROM keep; PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"

# The same schema reached in another order, and through a rename.
D2="$TMPROOT/b.db"
"$DOLTLITE" "$D2" "
  CREATE TABLE zzz(x);
  CREATE TABLE tmp_name(id INTEGER PRIMARY KEY, u UNIQUE, v);
  INSERT INTO tmp_name VALUES(1,1,1);
  SELECT dolt_commit('-Am','one');
  ALTER TABLE tmp_name RENAME TO keep;
  CREATE INDEX ikeep ON keep(v);
  SELECT dolt_commit('-Am','two');" >/dev/null 2>&1
check "same_numbers_by_another_route" "$BEFORE" "$("$DOLTLITE" "$D2" "$SNAP" 2>&1)"
check "same_schema_table_by_another_route" \
  "$("$DOLTLITE" "$DB" "SELECT group_concat(rowid||type||name||tbl_name||rootpage||sql, char(10)) FROM sqlite_schema;" 2>&1)" \
  "$("$DOLTLITE" "$D2" "SELECT group_concat(rowid||type||name||tbl_name||rootpage||sql, char(10)) FROM sqlite_schema;" 2>&1)"

# Tables are numbered below indexes, and rows read back by kind, then name.
"$DOLTLITE" "$DB" "
  CREATE TABLE m(a UNIQUE, b UNIQUE, c UNIQUE);
  CREATE TABLE b(a); CREATE INDEX ib ON b(a); CREATE INDEX ia ON b(a);
  CREATE TRIGGER tr AFTER INSERT ON b BEGIN SELECT 1; END;
  CREATE VIEW va AS SELECT 1;
  SELECT dolt_commit('-Am','order');" >/dev/null 2>&1
check "tables_numbered_below_indexes" "1" \
  "$("$DOLTLITE" "$DB" "SELECT (SELECT max(rootpage) FROM sqlite_schema WHERE type='table')
        < (SELECT min(rootpage) FROM sqlite_schema WHERE type='index');" 2>&1)"
check "rows_read_back_by_kind_then_name" \
  "b,keep,m,zzz,ia,ib,ikeep,sqlite_autoindex_keep_1,sqlite_autoindex_m_1,sqlite_autoindex_m_2,sqlite_autoindex_m_3,va,tr" \
  "$("$DOLTLITE" "$DB" "SELECT group_concat(name) FROM sqlite_schema;" 2>&1)"

# A rename moves the table to the number of its new name; its rows follow.
OLD=$("$DOLTLITE" "$DB" "SELECT rootpage FROM sqlite_schema WHERE name='zzz';" 2>&1)
"$DOLTLITE" "$DB" "INSERT INTO zzz VALUES(7); ALTER TABLE zzz RENAME TO yyy; SELECT dolt_commit('-Am','rename');" >/dev/null 2>&1
check "rename_moves_the_number" "1|7|ok" \
  "$("$DOLTLITE" "$DB" "SELECT rootpage<>$OLD FROM sqlite_schema WHERE name='yyy'; SELECT x FROM yyy; PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"
"$DOLTLITE" "$DB" "ALTER TABLE yyy RENAME TO zzz; SELECT dolt_commit('-Am','back');" >/dev/null 2>&1
check "rename_back_restores_the_number" "$OLD" \
  "$("$DOLTLITE" "$DB" "SELECT rootpage FROM sqlite_schema WHERE name='zzz';" 2>&1)"

# Merging a branch that added a table and its index.
D3="$TMPROOT/c.db"
"$DOLTLITE" "$D3" "
  CREATE TABLE t(id INTEGER PRIMARY KEY, v);
  SELECT dolt_commit('-Am','init');
  SELECT dolt_branch('feat');
  SELECT dolt_checkout('feat');
  CREATE TABLE p(id INTEGER PRIMARY KEY, u UNIQUE);
  INSERT INTO p VALUES(1,100);
  SELECT dolt_commit('-Am','feat');
  SELECT dolt_checkout('main');
  CREATE TABLE q(id INTEGER PRIMARY KEY);
  SELECT dolt_commit('-Am','main');" >/dev/null 2>&1
FEAT=$("$DOLTLITE" "$D3/feat" "SELECT group_concat(name||':'||rootpage,' ') FROM sqlite_schema WHERE tbl_name='p';" 2>&1)
"$DOLTLITE" "$D3" "SELECT dolt_merge('feat');" >/dev/null 2>&1
check "merged_table_keeps_its_numbers" "$FEAT|100|ok" \
  "$("$DOLTLITE" "$D3" "SELECT group_concat(name||':'||rootpage,' ') FROM sqlite_schema WHERE tbl_name='p'; SELECT u FROM p; PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"

# Enough tables that some names land on the same number and take the next
# one. Which table gets which must not depend on what else was ever there.
many_sql() {
  local from="$1" step="$2" i
  echo "BEGIN;"
  for ((i=from; i<3000; i+=step)); do
    echo "CREATE TABLE many$i(id INTEGER PRIMARY KEY, v UNIQUE); INSERT INTO many$i VALUES($i,$i);"
  done
  echo "COMMIT;"
}
D4="$TMPROOT/d.db"
D5="$TMPROOT/e.db"
many_sql 0 1 | "$DOLTLITE" "$D4" >/dev/null 2>&1
check "many_tables_have_distinct_numbers" "6000|6000|ok" \
  "$("$DOLTLITE" "$D4" "SELECT count(*), count(DISTINCT rootpage) FROM sqlite_schema WHERE rootpage>0; PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"
check "some_names_share_a_number" "1" \
  "$("$DOLTLITE" "$D4" "SELECT count(*)>0 FROM sqlite_schema a JOIN sqlite_schema b ON b.rootpage=a.rootpage+1 WHERE a.type=b.type;" 2>&1)"
{
  echo "BEGIN;"
  for ((i=1; i<3000; i+=2)); do echo "DROP TABLE many$i;"; done
  echo "COMMIT; SELECT dolt_commit('-Am','half');"
} | "$DOLTLITE" "$D4" >/dev/null 2>&1
{ many_sql 0 2; echo "SELECT dolt_commit('-Am','half');"; } | "$DOLTLITE" "$D5" >/dev/null 2>&1
SCHEMA="SELECT count(*) || '|' || hex(sha3_agg(rowid||type||name||tbl_name||rootpage||sql)) FROM (SELECT rowid,* FROM sqlite_schema ORDER BY rowid);"
check "dropping_half_matches_creating_half" \
  "$("$DOLTLITE" "$D5" "$SCHEMA" 2>&1)" "$("$DOLTLITE" "$D4" "$SCHEMA" 2>&1)"
check "survivors_keep_their_rows" "1500|2998|4|ok" \
  "$("$DOLTLITE" "$D4" "SELECT count(*) FROM sqlite_schema WHERE type='table'; SELECT v FROM many2998; SELECT v FROM many4 WHERE v=4; PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"

# Schema changes one statement at a time on a schema of 1,500 tables: each
# commit keeps the loaded schema and patches the numbers it changed.
check "ddl_on_a_large_schema" "2998|2|7|new|1|71|ok" \
  "$("$DOLTLITE" "$D4" "
    CREATE TABLE fresh(id INTEGER PRIMARY KEY, v);
    INSERT INTO fresh VALUES(1,'new');
    CREATE INDEX ifresh ON fresh(v);
    ALTER TABLE many2 ADD COLUMN extra DEFAULT 7;
    ALTER TABLE many6 RENAME TO renamed6;
    DROP TABLE many8;
    CREATE VIEW vfresh AS SELECT count(*) AS n FROM fresh;
    SELECT v FROM many2998;
    SELECT v FROM many2;
    SELECT extra FROM many2;
    SELECT v FROM fresh INDEXED BY ifresh WHERE v='new';
    SELECT n FROM vfresh;
    SELECT v+65 FROM renamed6;
    PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"
check "ddl_on_a_large_schema_reopens" "1498|6|new|ok" \
  "$("$DOLTLITE" "$D4" "
    SELECT count(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'many%';
    SELECT v FROM renamed6;
    SELECT v FROM fresh;
    PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"

# A commit that only adds tables and indexes extends the committed catalog
# instead of rebuilding it. Both ways give the same database.
one_sql() {
  local i
  for ((i=0; i<60; i++)); do
    echo "CREATE TABLE inc$i(id INTEGER PRIMARY KEY, u UNIQUE, v);"
    echo "CREATE INDEX iinc$i ON inc$i(v);"
    echo "INSERT INTO inc$i VALUES($i,$i,$i);"
  done
  echo "CREATE TABLE wr(k TEXT PRIMARY KEY, v) WITHOUT ROWID;"
  echo "CREATE TABLE ctas AS SELECT * FROM inc7;"
}
D6="$TMPROOT/f.db"
D7="$TMPROOT/g.db"
one_sql | "$DOLTLITE" "$D6" >/dev/null 2>&1
{ echo "BEGIN;"; one_sql; echo "COMMIT;"; } | "$DOLTLITE" "$D7" >/dev/null 2>&1
FULL="SELECT count(*) || '|' || hex(sha3_agg(rowid||type||name||tbl_name||rootpage||coalesce(sql,''))) FROM (SELECT rowid,* FROM sqlite_schema ORDER BY rowid); SELECT dolt_hashof_db(); SELECT sum(v) FROM inc59; PRAGMA integrity_check;"
check "one_at_a_time_matches_all_at_once" \
  "$("$DOLTLITE" "$D7" "$FULL" 2>&1 | paste -sd'|' -)" \
  "$("$DOLTLITE" "$D6" "$FULL" 2>&1 | paste -sd'|' -)"
check "added_objects_are_usable" "182|59|59|7|ok" \
  "$("$DOLTLITE" "$D6" "SELECT count(*) FROM sqlite_schema; SELECT v FROM inc59 INDEXED BY iinc59 WHERE v=59; SELECT u FROM inc59 WHERE u=59; SELECT v FROM ctas; PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"

echo
echo "doltlite_table_numbers: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
