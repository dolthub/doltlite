#!/bin/bash

set -u
source "$(dirname "$0")/lib/vc_oracle_common.sh"
vc_oracle_setup --no-dolt "$@" || exit 1

echo "=== Comprehensive Index Merge Tests ==="

echo ""
echo "--- 1: Non-unique single-col, non-overlapping adds ---"
DB="$TMPROOT/1.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,20,'feat'); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,30,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "1_count" || vc_oracle_fail "1_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "1_integrity" || vc_oracle_fail "1_integrity"

echo ""
echo "--- 2: Non-unique single-col, duplicate values ---"
DB="$TMPROOT/2.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,10,'feat_dup'); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,10,'main_dup'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "2_count" || vc_oracle_fail "2_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=10;")" = "3" ] && vc_oracle_pass "2_idx_scan" || vc_oracle_fail "2_idx_scan"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "2_integrity" || vc_oracle_fail "2_integrity"

echo ""
echo "--- 3: Unique index, non-overlapping adds ---"
DB="$TMPROOT/3.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT UNIQUE, v TEXT); INSERT INTO t VALUES(1,10,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,20,'feat'); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,30,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "3_count" || vc_oracle_fail "3_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "3_integrity" || vc_oracle_fail "3_integrity"

echo ""
echo "--- 4: Multi-column index, non-overlapping ---"
DB="$TMPROOT/4.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, v TEXT); CREATE INDEX idx ON t(a,b); INSERT INTO t VALUES(1,1,1,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,2,2,'feat'); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,3,3,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "4_count" || vc_oracle_fail "4_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "4_integrity" || vc_oracle_fail "4_integrity"

echo ""
echo "--- 5: Multi-column index, shared prefix ---"
DB="$TMPROOT/5.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, v TEXT); CREATE INDEX idx ON t(a,b); INSERT INTO t VALUES(1,1,1,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,1,2,'feat'); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,1,3,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "5_count" || vc_oracle_fail "5_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE a=1;")" = "3" ] && vc_oracle_pass "5_prefix_scan" || vc_oracle_fail "5_prefix_scan"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "5_integrity" || vc_oracle_fail "5_integrity"

echo ""
echo "--- 6: NULL index values from both sides ---"
DB="$TMPROOT/6.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,NULL,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,NULL,'feat'); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,NULL,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t NOT INDEXED;")" = "3" ] && vc_oracle_pass "6_table_count" || vc_oracle_fail "6_table_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "6_index_count" || vc_oracle_fail "6_index_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "6_integrity" || vc_oracle_fail "6_integrity"

echo ""
echo "--- 7: Update indexed column on one side ---"
DB="$TMPROOT/7.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10,'base1'); INSERT INTO t VALUES(2,20,'base2'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET k=15 WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,30,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "7_count" || vc_oracle_fail "7_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=15;")" = "1" ] && vc_oracle_pass "7_updated_via_idx" || vc_oracle_fail "7_updated_via_idx"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=10;")" = "0" ] && vc_oracle_pass "7_old_gone" || vc_oracle_fail "7_old_gone"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "7_integrity" || vc_oracle_fail "7_integrity"

echo ""
echo "--- 8: Delete on one side, add on other ---"
DB="$TMPROOT/8.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10,'base1'); INSERT INTO t VALUES(2,20,'base2'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); DELETE FROM t WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,30,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "8_count" || vc_oracle_fail "8_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=10;")" = "0" ] && vc_oracle_pass "8_deleted_gone" || vc_oracle_fail "8_deleted_gone"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "8_integrity" || vc_oracle_fail "8_integrity"

echo ""
echo "--- 9: Convergent update with index ---"
DB="$TMPROOT/9.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); UPDATE t SET k=99 WHERE id=1; SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); UPDATE t SET k=99 WHERE id=1; SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM dolt_conflicts;")" = "0" ] && vc_oracle_pass "9_no_conflict" || vc_oracle_fail "9_no_conflict"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=99;")" = "1" ] && vc_oracle_pass "9_idx_scan" || vc_oracle_fail "9_idx_scan"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "9_integrity" || vc_oracle_fail "9_integrity"

echo ""
echo "--- 10: Modify-modify conflict with index ---"
DB="$TMPROOT/10.db"
CONF=$(
  {
    cat <<'SQL'
CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT);
CREATE INDEX idx ON t(k);
INSERT INTO t VALUES(1,10,'base');
SELECT dolt_commit('-Am','base');
SELECT dolt_branch('feat');
SELECT dolt_checkout('feat');
UPDATE t SET k=100 WHERE id=1;
SELECT dolt_commit('-Am','feat');
SELECT dolt_checkout('main');
UPDATE t SET k=200 WHERE id=1;
SELECT dolt_commit('-Am','main');
BEGIN;
SELECT dolt_merge('feat');
SELECT 'CONF', count(*) FROM dolt_conflicts;
DELETE FROM dolt_conflicts_t;
REINDEX;
SELECT dolt_commit('-Am','resolved');
SQL
  } | VC_ORACLE_EXPECTATION=error vc_oracle_dl "$DB" | awk -F'|' '$1=="CONF"{print $2}'
)
[ "$CONF" = "1" ] && vc_oracle_pass "10_conflict" || vc_oracle_fail "10_conflict"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "10_integrity_after_resolve" || vc_oracle_fail "10_integrity_after_resolve"

echo ""
echo "--- 11: Multiple indexes on same table ---"
DB="$TMPROOT/11.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, c TEXT); CREATE INDEX idx_a ON t(a); CREATE INDEX idx_b ON t(b); INSERT INTO t VALUES(1,10,100,'base'); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,20,200,'feat'); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,30,300,'main'); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "11_count" || vc_oracle_fail "11_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE a=20;")" = "1" ] && vc_oracle_pass "11_idx_a" || vc_oracle_fail "11_idx_a"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE b=200;")" = "1" ] && vc_oracle_pass "11_idx_b" || vc_oracle_fail "11_idx_b"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "11_integrity" || vc_oracle_fail "11_integrity"

echo ""
echo "--- 12: Large merge with index (1000+1000 rows) ---"
DB="$TMPROOT/12.db"
{
  echo "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT, v TEXT);"
  echo "CREATE INDEX idx ON t(k);"
  echo "INSERT INTO t VALUES(0,0,'anchor');"
  echo "SELECT dolt_commit('-Am','base');"
  echo "SELECT dolt_branch('feat');"
  echo "SELECT dolt_checkout('feat');"
  echo "BEGIN;"
  for i in $(seq 1 1000); do echo "INSERT INTO t VALUES($i,$i,'feat_$i');"; done
  echo "COMMIT;"
  echo "SELECT dolt_commit('-Am','feat');"
  echo "SELECT dolt_checkout('main');"
  echo "BEGIN;"
  for i in $(seq 1001 2000); do echo "INSERT INTO t VALUES($i,$i,'main_$i');"; done
  echo "COMMIT;"
  echo "SELECT dolt_commit('-Am','main');"
  echo "SELECT dolt_merge('feat');"
} | vc_oracle_dl "$DB" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2001" ] && vc_oracle_pass "12_count" || vc_oracle_fail "12_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t NOT INDEXED;")" = "2001" ] && vc_oracle_pass "12_table_count" || vc_oracle_fail "12_table_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "12_integrity" || vc_oracle_fail "12_integrity"

echo ""
echo "--- 13: Text index with duplicates ---"
DB="$TMPROOT/13.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, name TEXT, v INT); CREATE INDEX idx ON t(name); INSERT INTO t VALUES(1,'alice',1); INSERT INTO t VALUES(2,'bob',1); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(3,'alice',2); INSERT INTO t VALUES(4,'carol',1); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(5,'alice',3); INSERT INTO t VALUES(6,'dave',1); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "6" ] && vc_oracle_pass "13_count" || vc_oracle_fail "13_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE name='alice';")" = "3" ] && vc_oracle_pass "13_alice_count" || vc_oracle_fail "13_alice_count"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "13_integrity" || vc_oracle_fail "13_integrity"

echo ""
echo "--- 14: Index survives reopen after merge ---"
DB="$TMPROOT/14.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,20); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); INSERT INTO t VALUES(3,30); SELECT dolt_commit('-Am','main'); SELECT dolt_merge('feat'); SELECT dolt_commit('--allow-empty','-Am','merged');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "3" ] && vc_oracle_pass "14_count" || vc_oracle_fail "14_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=20;")" = "1" ] && vc_oracle_pass "14_idx_after_reopen" || vc_oracle_fail "14_idx_after_reopen"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "14_integrity" || vc_oracle_fail "14_integrity"

echo ""
echo "--- 15: Fast-forward merge preserves index ---"
DB="$TMPROOT/15.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INTEGER PRIMARY KEY, k INT); CREATE INDEX idx ON t(k); INSERT INTO t VALUES(1,10); SELECT dolt_commit('-Am','base'); SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); INSERT INTO t VALUES(2,20); SELECT dolt_commit('-Am','feat'); SELECT dolt_checkout('main'); SELECT dolt_merge('feat');" >/dev/null
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t;")" = "2" ] && vc_oracle_pass "15_ff_count" || vc_oracle_fail "15_ff_count"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE k=20;")" = "1" ] && vc_oracle_pass "15_ff_idx" || vc_oracle_fail "15_ff_idx"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "15_integrity" || vc_oracle_fail "15_integrity"

# Their side drops a column that precedes the indexed one and edits rows, so
# incoming records are in the shortened layout while our index columns are
# numbered for the old one.
echo ""
echo "--- 16: DROP COLUMN before the indexed column on their side, merge ---"
for OP in merge cherry_pick; do
  DB="$TMPROOT/16_$OP.db"
  vc_oracle_dl "$DB" <<SQL >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, n INT);
CREATE INDEX ix ON t(n);
INSERT INTO t VALUES(1,1,1,1),(2,2,2,2),(3,3,3,3);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('b');
SELECT dolt_checkout('b');
ALTER TABLE t DROP COLUMN a;
UPDATE t SET n=30 WHERE id=3;
SELECT dolt_commit('-am','drop a, edit row 3');
SELECT dolt_checkout('main');
UPDATE t SET n=20 WHERE id=2;
SELECT dolt_commit('-am','edit row 2');
SELECT dolt_$OP('b');
SQL
  SCAN=$(vc_oracle_dl "$DB" "SELECT group_concat(id||'|'||b||'|'||n,';') FROM (SELECT * FROM t NOT INDEXED ORDER BY id);")
  IDX=$(vc_oracle_dl "$DB" "SELECT group_concat(id||'|'||b||'|'||n,';') FROM (SELECT * FROM t INDEXED BY ix ORDER BY id);")
  [ "$SCAN" = "1|1|1;2|2|20;3|3|30" ] && vc_oracle_pass "16_${OP}_scan" || vc_oracle_fail "16_${OP}_scan; got $SCAN"
  [ "$IDX" = "$SCAN" ] && vc_oracle_pass "16_${OP}_index_matches_scan" || vc_oracle_fail "16_${OP}_index_matches_scan; got $IDX"
  [ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE n=30;")" = "1" ] && vc_oracle_pass "16_${OP}_lookup" || vc_oracle_fail "16_${OP}_lookup"
  [ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "16_${OP}_integrity" || vc_oracle_fail "16_${OP}_integrity"
done

echo ""
echo "--- 17: DROP COLUMN plus DELETE on their side ---"
DB="$TMPROOT/17.db"
vc_oracle_dl "$DB" <<'SQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT, n INT);
CREATE INDEX ix ON t(n);
INSERT INTO t VALUES(1,1,1,1),(2,2,2,2),(3,3,3,3);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('b');
SELECT dolt_checkout('b');
ALTER TABLE t DROP COLUMN a;
DELETE FROM t WHERE id=3;
INSERT INTO t VALUES(4,4,40);
SELECT dolt_commit('-am','drop a, delete 3, add 4');
SELECT dolt_checkout('main');
UPDATE t SET n=20 WHERE id=2;
SELECT dolt_commit('-am','edit row 2');
SELECT dolt_merge('b');
SQL
SCAN=$(vc_oracle_dl "$DB" "SELECT group_concat(id||'|'||b||'|'||n,';') FROM (SELECT * FROM t NOT INDEXED ORDER BY id);")
IDX=$(vc_oracle_dl "$DB" "SELECT group_concat(id||'|'||b||'|'||n,';') FROM (SELECT * FROM t INDEXED BY ix ORDER BY id);")
[ "$SCAN" = "1|1|1;2|2|20;4|4|40" ] && vc_oracle_pass "17_scan" || vc_oracle_fail "17_scan; got $SCAN"
[ "$IDX" = "$SCAN" ] && vc_oracle_pass "17_index_matches_scan" || vc_oracle_fail "17_index_matches_scan; got $IDX"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t WHERE n=40;")" = "1" ] && vc_oracle_pass "17_lookup" || vc_oracle_fail "17_lookup"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "17_integrity" || vc_oracle_fail "17_integrity"

echo ""
echo "--- 18: DROP COLUMN on their side, WITHOUT ROWID composite PK ---"
DB="$TMPROOT/18.db"
vc_oracle_dl "$DB" <<'SQL' >/dev/null
CREATE TABLE t(k1 INT, k2 TEXT, a INT, n INT, PRIMARY KEY(k1,k2)) WITHOUT ROWID;
CREATE INDEX ix ON t(n);
INSERT INTO t VALUES(1,'x',1,1),(2,'x',2,2),(3,'x',3,3);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('b');
SELECT dolt_checkout('b');
ALTER TABLE t DROP COLUMN a;
UPDATE t SET n=30 WHERE k1=3;
SELECT dolt_commit('-am','drop a, edit row 3');
SELECT dolt_checkout('main');
UPDATE t SET n=20 WHERE k1=2;
SELECT dolt_commit('-am','edit row 2');
SELECT dolt_merge('b');
SQL
SCAN=$(vc_oracle_dl "$DB" "SELECT group_concat(k1||'|'||n,';') FROM (SELECT * FROM t NOT INDEXED ORDER BY k1);")
IDX=$(vc_oracle_dl "$DB" "SELECT group_concat(k1||'|'||n,';') FROM (SELECT * FROM t INDEXED BY ix ORDER BY k1);")
[ "$SCAN" = "1|1;2|20;3|30" ] && vc_oracle_pass "18_scan" || vc_oracle_fail "18_scan; got $SCAN"
[ "$IDX" = "$SCAN" ] && vc_oracle_pass "18_index_matches_scan" || vc_oracle_fail "18_index_matches_scan; got $IDX"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "18_integrity" || vc_oracle_fail "18_integrity"

echo ""
echo "--- 19: DROP COLUMN on their side, UNIQUE and partial indexes ---"
DB="$TMPROOT/19.db"
vc_oracle_dl "$DB" <<'SQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, n INT, flag INT);
CREATE UNIQUE INDEX ux ON t(n);
CREATE INDEX px ON t(flag) WHERE flag>0;
INSERT INTO t VALUES(1,1,1,0),(2,2,2,1),(3,3,3,0);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('b');
SELECT dolt_checkout('b');
ALTER TABLE t DROP COLUMN a;
UPDATE t SET n=30, flag=1 WHERE id=3;
SELECT dolt_commit('-am','drop a, edit row 3');
SELECT dolt_checkout('main');
UPDATE t SET n=20 WHERE id=2;
SELECT dolt_commit('-am','edit row 2');
SELECT dolt_merge('b');
SQL
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t INDEXED BY ux WHERE n=30;")" = "1" ] && vc_oracle_pass "19_unique_lookup" || vc_oracle_fail "19_unique_lookup"
[ "$(vc_oracle_dl "$DB" "SELECT group_concat(id) FROM (SELECT id FROM t INDEXED BY px WHERE flag>0 ORDER BY id);")" = "2,3" ] && vc_oracle_pass "19_partial_rows" || vc_oracle_fail "19_partial_rows"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "19_integrity" || vc_oracle_fail "19_integrity"

# SQLite refuses to drop an indexed column, so the only way an index can
# outlive its column is our side indexing a column their side drops. The
# merge must drop that index and keep the others consistent.
echo ""
echo "--- 20: Our index on a column their side dropped ---"
DB="$TMPROOT/20.db"
vc_oracle_dl "$DB" <<'SQL' >/dev/null
CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, n INT);
CREATE INDEX ix_n ON t(n);
INSERT INTO t VALUES(1,1,1),(2,2,2),(3,3,3);
SELECT dolt_commit('-Am','init');
SELECT dolt_branch('b');
SELECT dolt_checkout('b');
ALTER TABLE t DROP COLUMN a;
UPDATE t SET n=30 WHERE id=3;
SELECT dolt_commit('-am','drop a, edit row 3');
SELECT dolt_checkout('main');
CREATE INDEX ix_a ON t(a);
UPDATE t SET n=20 WHERE id=2;
SELECT dolt_commit('-am','index a, edit row 2');
SELECT dolt_merge('b');
SQL
[ "$(vc_oracle_dl "$DB" "SELECT group_concat(name) FROM sqlite_master WHERE type='index' ORDER BY name;")" = "ix_n" ] && vc_oracle_pass "20_dropped_column_index_gone" || vc_oracle_fail "20_dropped_column_index_gone"
[ "$(vc_oracle_dl "$DB" "SELECT group_concat(name) FROM pragma_table_info('t');")" = "id,n" ] && vc_oracle_pass "20_columns" || vc_oracle_fail "20_columns"
SCAN=$(vc_oracle_dl "$DB" "SELECT group_concat(id||'|'||n,';') FROM (SELECT * FROM t NOT INDEXED ORDER BY id);")
IDX=$(vc_oracle_dl "$DB" "SELECT group_concat(id||'|'||n,';') FROM (SELECT * FROM t INDEXED BY ix_n ORDER BY id);")
[ "$SCAN" = "1|1;2|20;3|30" ] && vc_oracle_pass "20_scan" || vc_oracle_fail "20_scan; got $SCAN"
[ "$IDX" = "$SCAN" ] && vc_oracle_pass "20_index_matches_scan" || vc_oracle_fail "20_index_matches_scan; got $IDX"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "20_integrity" || vc_oracle_fail "20_integrity"

redefine_setup="CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
CREATE INDEX ib ON t(b);
INSERT INTO t VALUES (1,1,1,1),(2,2,2,2),(3,3,3,3);
SELECT dolt_commit('-Am','init');"
redefine="DROP INDEX ib; CREATE INDEX ib ON t(c);"
edit="UPDATE t SET c=99 WHERE id=1; INSERT INTO t VALUES (4,4,4,4);"

check_redefined_index() {
  local name="$1" db="$2" idx scan
  [ "$(vc_oracle_dl "$db" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "${name}_integrity" || vc_oracle_fail "${name}_integrity"
  [ "$(vc_oracle_dl "$db" "SELECT sql FROM sqlite_master WHERE name='ib';")" = "CREATE INDEX ib ON t(c)" ] && vc_oracle_pass "${name}_definition" || vc_oracle_fail "${name}_definition"
  idx=$(vc_oracle_dl "$db" "SELECT group_concat(id) FROM (SELECT id FROM t INDEXED BY ib WHERE c>0 ORDER BY id);")
  scan=$(vc_oracle_dl "$db" "SELECT group_concat(id) FROM (SELECT id FROM t NOT INDEXED WHERE c>0 ORDER BY id);")
  [ "$scan" = "1,2,3,4" ] && vc_oracle_pass "${name}_scan" || vc_oracle_fail "${name}_scan; got $scan"
  [ "$idx" = "$scan" ] && vc_oracle_pass "${name}_index_matches_scan" || vc_oracle_fail "${name}_index_matches_scan; got $idx"
  [ "$(vc_oracle_dl "$db" "SELECT id FROM t WHERE c=99;")" = "1" ] && vc_oracle_pass "${name}_lookup" || vc_oracle_fail "${name}_lookup"
}

echo ""
echo "--- 21: Same-name index redefined on one side ---"
DB="$TMPROOT/21a.db"
vc_oracle_dl "$DB" "$redefine_setup SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); $edit SELECT dolt_commit('-am','edit'); SELECT dolt_checkout('main'); $redefine SELECT dolt_commit('-am','redefine'); SELECT dolt_merge('feat');" >/dev/null
check_redefined_index "21_ours_redefines" "$DB"
DB="$TMPROOT/21b.db"
vc_oracle_dl "$DB" "$redefine_setup SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); $redefine SELECT dolt_commit('-am','redefine'); SELECT dolt_checkout('main'); $edit SELECT dolt_commit('-am','edit'); SELECT dolt_merge('feat');" >/dev/null
check_redefined_index "21_theirs_redefines" "$DB"
DB="$TMPROOT/21c.db"
vc_oracle_dl "$DB" "$redefine_setup SELECT dolt_branch('feat'); SELECT dolt_checkout('feat'); $redefine SELECT dolt_commit('-am','redefine'); SELECT dolt_checkout('main'); $edit SELECT dolt_commit('-am','edit'); SELECT dolt_cherry_pick('feat');" >/dev/null
check_redefined_index "21_cherry_pick" "$DB"
DB="$TMPROOT/21d.db"
vc_oracle_dl "$DB" "CREATE TABLE t(id INT PRIMARY KEY, a INT, b INT, c INT);
CREATE INDEX ib ON t(c);
INSERT INTO t VALUES (1,1,1,1),(2,2,2,2),(3,3,3,3);
SELECT dolt_commit('-Am','init');
DROP INDEX ib; CREATE INDEX ib ON t(b); SELECT dolt_commit('-am','redefine');
$edit SELECT dolt_commit('-am','edit');
SELECT dolt_revert('HEAD~1');" >/dev/null
check_redefined_index "21_revert" "$DB"

echo ""
echo "--- 22: Autocommit fused IdxDelete verify, savepoints, read-after-delete ---"
DB="$TMPROOT/22.db"
vc_oracle_dl "$DB" <<'SQL' >/dev/null
CREATE TABLE t_int(id INTEGER PRIMARY KEY, k INT, v TEXT);
CREATE INDEX t_int_k ON t_int(k);
CREATE INDEX t_int_v ON t_int(v);
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<200)
INSERT INTO t_int SELECT i, (i*17)%97, printf('v%03d', i%53) FROM c;
-- Single-row autocommit UPDATE, no-op delete-then-reinsert, DELETE, INSERT OR REPLACE
UPDATE t_int SET k = k + 1000 WHERE id = 10;
UPDATE t_int SET k = k, v = v WHERE id = 11;
DELETE FROM t_int WHERE id = 12;
INSERT OR REPLACE INTO t_int VALUES(13, 7777, 'rep');
-- Text PK table with 7 secondary indexes (> SYNC_MAX_TBL)
CREATE TABLE t_txt(id TEXT PRIMARY KEY, k1 INT, k2 INT, k3 INT, k4 INT, k5 INT, k6 INT, k7 INT);
CREATE INDEX tx1 ON t_txt(k1); CREATE INDEX tx2 ON t_txt(k2);
CREATE INDEX tx3 ON t_txt(k3); CREATE INDEX tx4 ON t_txt(k4);
CREATE INDEX tx5 ON t_txt(k5); CREATE INDEX tx6 ON t_txt(k6);
CREATE INDEX tx7 ON t_txt(k7);
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<80)
INSERT INTO t_txt SELECT printf('k%04d', i), i, i+1, i+2, i+3, i+4, i+5, i+6 FROM c;
UPDATE t_txt SET k1=901, k2=902, k3=903, k4=904, k5=905, k6=906, k7=907 WHERE id='k0025';
DELETE FROM t_txt WHERE id='k0026';
-- Savepoint rollback after index UPDATE/DELETE
BEGIN;
SAVEPOINT sp1;
UPDATE t_int SET k = -999 WHERE id = 20;
DELETE FROM t_int WHERE id = 21;
ROLLBACK TO sp1;
RELEASE sp1;
-- Read-after-delete inside same transaction
DELETE FROM t_int WHERE id = 22;
UPDATE t_int SET k = (SELECT count(*) FROM t_int INDEXED BY t_int_k WHERE k >= 0) WHERE id = 23;
COMMIT;
SQL
[ "$(vc_oracle_dl "$DB" "SELECT k FROM t_int INDEXED BY t_int_k WHERE k>=1000 AND id=10;")" = "$(( (10*17)%97 + 1000 ))" ] && vc_oracle_pass "22_ac_update" || vc_oracle_fail "22_ac_update"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t_int WHERE id IN (12, 22);")" = "0" ] && vc_oracle_pass "22_ac_and_txn_delete" || vc_oracle_fail "22_ac_and_txn_delete"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t_int INDEXED BY t_int_k WHERE k=7777 AND id=13;")" = "1" ] && vc_oracle_pass "22_ac_replace" || vc_oracle_fail "22_ac_replace"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t_int INDEXED BY t_int_k WHERE k=-999;")" = "0" ] && vc_oracle_pass "22_sp_rollback_upd" || vc_oracle_fail "22_sp_rollback_upd"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t_int WHERE id=21;")" = "1" ] && vc_oracle_pass "22_sp_rollback_del" || vc_oracle_fail "22_sp_rollback_del"
[ "$(vc_oracle_dl "$DB" "SELECT k1||','||k7 FROM t_txt INDEXED BY tx7 WHERE k7=907;")" = "901,907" ] && vc_oracle_pass "22_many_idx_ac" || vc_oracle_fail "22_many_idx_ac"
[ "$(vc_oracle_dl "$DB" "SELECT count(*) FROM t_txt WHERE id='k0026';")" = "0" ] && vc_oracle_pass "22_many_idx_del" || vc_oracle_fail "22_many_idx_del"
[ "$(vc_oracle_dl "$DB" "PRAGMA integrity_check;")" = "ok" ] && vc_oracle_pass "22_integrity" || vc_oracle_fail "22_integrity"

echo ""
echo "======================================="
vc_oracle_check_execution
echo "Results: $pass passed, $fail failed"
echo "======================================="
echo "__SUITE_COMPLETE__"
if [ $fail -gt 0 ]; then
  echo "Failed:$FAILED_NAMES"
  exit 1
fi
