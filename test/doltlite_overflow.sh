#!/bin/bash

# Values longer than 2048 bytes are stored out of band. Each long value is
# also kept as short inline pieces in a second table, so every check compares
# what comes back against bytes that never took the out-of-band path.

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

check_match() {
  local name="$1" pattern="$2" actual="$3"
  case "$actual" in
    *"$pattern"*) pass=$((pass+1)) ;;
    *) fail=$((fail+1)); FAILED_NAMES="$FAILED_NAMES $name"
       echo "  FAIL: $name"; echo "    wanted: $pattern"; echo "    got:    $actual" ;;
  esac
}

check_lt() {
  local name="$1" limit="$2" actual="$3"
  case "$actual" in
    ''|*[!0-9]*) actual=-1 ;;
  esac
  if [ "$actual" -ge 0 ] && [ "$actual" -lt "$limit" ]; then
    pass=$((pass+1))
  else
    fail=$((fail+1))
    FAILED_NAMES="$FAILED_NAMES $name"
    echo "  FAIL: $name: $actual is not below $limit"
  fi
}

size_of() { wc -c < "$1" | tr -d ' '; }

# Rows whose reassembled pieces differ from the stored value.
MISMATCH="SELECT count(*) FROM t WHERE hex(body) IS NOT
  (SELECT group_concat(hex(piece),'') FROM
    (SELECT piece FROM parts WHERE parts.id=t.id ORDER BY seq));"

DB="$TMPROOT/a.db"
"$DOLTLITE" "$DB" "
CREATE TABLE t(id INTEGER PRIMARY KEY, g INT, body BLOB, tail TEXT);
CREATE TABLE parts(id INT, seq INT, piece BLOB, PRIMARY KEY(id, seq));
CREATE TABLE sizes(n INT);
INSERT INTO sizes VALUES(0),(1),(2030),(2047),(2048),(2049),(2600),(16383),
  (16384),(16385),(16900),(40000),(1048576),(9000000);
INSERT INTO t SELECT n, n%7, randomblob(n), 'tail'||n FROM sizes;
WITH RECURSIVE s(id, seq) AS (
  SELECT id, 0 FROM t
  UNION ALL
  SELECT s.id, seq+1 FROM s JOIN t ON t.id=s.id WHERE (seq+1)*1000<length(body)
) INSERT INTO parts SELECT s.id, seq, substr(body, seq*1000+1, 1000)
  FROM s JOIN t ON t.id=s.id;
" >/dev/null 2>&1

out=$("$DOLTLITE" "$DB" "$MISMATCH")
check "round_trip_before_commit" "0" "$out"

"$DOLTLITE" "$DB" "SELECT dolt_commit('-Am','c1');" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "$MISMATCH SELECT count(*), sum(length(body)), group_concat(tail,',') = (SELECT group_concat('tail'||n,',') FROM sizes) FROM t;")
check "round_trip_after_reopen" "0
14|10165404|1" "$out"

out=$("$DOLTLITE" "$DB" "PRAGMA integrity_check;")
check "integrity_check" "ok" "$out"

out=$("$DOLTLITE" "$DB" "SELECT hex(substr(body, 5000000, 16)) = (SELECT hex(substr(piece, 1000, 1))||hex(substr((SELECT piece FROM parts WHERE id=9000000 AND seq=5000), 1, 15)) FROM parts WHERE id=9000000 AND seq=4999) FROM t WHERE id=9000000;")
check "range_read_inside_a_long_value" "1" "$out"

"$DOLTLITE" "$DB" "CREATE TABLE z(id INTEGER PRIMARY KEY, body BLOB, tail TEXT); INSERT INTO z VALUES(1, zeroblob(3000000), 'z'); SELECT dolt_commit('-Am','zero');" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT length(body), body=zeroblob(3000000), tail FROM z;")
check "zeroblob_round_trip" "3000000|1|z" "$out"

# A scan that leaves the long column alone must not read it.
W="$TMPROOT/w.db"
"$DOLTLITE" "$W" "
CREATE TABLE w(id INTEGER PRIMARY KEY, g INT, body BLOB);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<500)
  INSERT INTO w SELECT i, i%50, randomblob(8000) FROM c;
SELECT dolt_commit('-Am','c1');" >/dev/null 2>&1
out=$("$DOLTLITE" "$W" "SELECT sum(g), sum(length(body)) FROM w; SELECT value FROM dolt_engine_stats WHERE name='verify_bytes';" | tail -1)
check_lt "scan_skips_long_values" 400000 "$out"
out=$("$DOLTLITE" "$W" "SELECT sum(length(hex(body))) FROM w;")
check "long_values_still_readable" "8000000" "$out"

# Changing a short column must not store the long value again.
before=$(size_of "$W")
"$DOLTLITE" "$W" "UPDATE w SET g=g+1; SELECT dolt_commit('-am','bump');" >/dev/null 2>&1
after=$(size_of "$W")
check_lt "short_column_update_shares_long_value" 400000 "$((after-before))"

"$DOLTLITE" "$DB" "SELECT dolt_gc();" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "$MISMATCH PRAGMA integrity_check;")
check "long_values_survive_gc" "0
ok" "$out"

# gc reads a long value's data chunks once, to copy them, and not a second
# time to look for children they cannot have.
G="$TMPROOT/gcread.db"
"$DOLTLITE" "$G" "CREATE TABLE g(id INTEGER PRIMARY KEY, b BLOB);
WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM c WHERE x<100)
INSERT INTO g SELECT x, randomblob(100000) FROM c;
SELECT dolt_commit('-Am','long');" >/dev/null 2>&1
out=$("$DOLTLITE" "$G" "CREATE TEMP TABLE s AS SELECT name, value FROM dolt_engine_stats;
SELECT dolt_gc();
SELECT e.value-s.value < 15000000 FROM dolt_engine_stats e JOIN s USING(name) WHERE e.name='verify_bytes';
SELECT sum(length(b)) FROM g; PRAGMA integrity_check;" 2>&1 | tail -3)
check "gc_reads_long_value_chunks_once" "1
10000000
ok" "$out"

"$DOLTLITE" "$W" "DELETE FROM w; SELECT dolt_commit('-am','gone'); SELECT dolt_reset('--hard','HEAD~2'); SELECT dolt_gc();" >/dev/null 2>&1
out=$("$DOLTLITE" "$W" "SELECT count(*), sum(length(body)) FROM w;")
check "reset_then_gc_keeps_reachable_values" "500|4000000" "$out"

"$DOLTLITE" "$DB" "SELECT dolt_remote('add','origin','file://$TMPROOT/r.db'); SELECT dolt_push('origin','main');" >/dev/null 2>&1
C="$TMPROOT/c.db"
out=$("$DOLTLITE" "$C" "SELECT dolt_clone('file://$TMPROOT/r.db'); $MISMATCH PRAGMA integrity_check;" | tail -2)
check "long_values_survive_push_and_clone" "0
ok" "$out"

"$DOLTLITE" "$C" "UPDATE t SET body=randomblob(70000) WHERE id=40000; DELETE FROM parts WHERE id=40000; SELECT dolt_commit('-am','new body'); SELECT dolt_push('origin','main');" >/dev/null 2>&1
out=$("$DOLTLITE" "$DB" "SELECT dolt_pull('origin','main'); SELECT length(body) FROM t WHERE id=40000;" 2>&1 | tail -1)
check "pull_brings_new_long_value" "70000" "$out"

# One side changes a short column of a long row and the other its tail.
M="$TMPROOT/m.db"
"$DOLTLITE" "$M" "
CREATE TABLE t(id INTEGER PRIMARY KEY, g INT, body TEXT, tail TEXT);
INSERT INTO t VALUES(1, 1, hex(randomblob(20000)), 'a'), (2, 2, hex(randomblob(20000)), 'b'), (3, 3, hex(randomblob(20000)), 'c');
CREATE TABLE keep AS SELECT id, body FROM t;
SELECT dolt_commit('-Am','c1');
SELECT dolt_branch('other');
UPDATE t SET g=10 WHERE id=1;
UPDATE t SET body='ours' WHERE id=3;
SELECT dolt_commit('-am','ours');
SELECT dolt_checkout('other');
UPDATE t SET tail='theirs' WHERE id=1;
UPDATE t SET body=body||'x' WHERE id=2;
SELECT dolt_commit('-am','theirs');
SELECT dolt_checkout('main');
SELECT dolt_merge('other');" >/dev/null 2>&1
out=$("$DOLTLITE" "$M" "SELECT t.id, g, tail, CASE WHEN t.body=keep.body THEN 'same' WHEN t.body=keep.body||'x' THEN 'grown' ELSE t.body END FROM t JOIN keep USING(id) ORDER BY t.id;")
check "merge_combines_columns_of_long_rows" "1|10|theirs|same
2|2|b|grown
3|3|c|ours" "$out"

out=$("$DOLTLITE" "$M" "SELECT diff_type, to_id, length(from_body), length(to_body) FROM dolt_diff_t WHERE to_commit=dolt_hashof('other') ORDER BY to_id;")
check "diff_shows_long_values" "modified|1|40000|40000
modified|2|40000|40001" "$out"

out=$("$DOLTLITE" "$M" "
SELECT dolt_checkout('other');
UPDATE t SET body=(SELECT body FROM keep WHERE id=3)||'theirs' WHERE id=3;
SELECT dolt_commit('-am','clash');
SELECT dolt_checkout('main');
UPDATE t SET body=(SELECT body FROM keep WHERE id=3)||'ours' WHERE id=3;
SELECT dolt_commit('-am','ours again');
SELECT dolt_merge('other');" 2>&1)
check_match "both_sides_changing_a_long_value_conflict" "conflicts detected" "$out"

# Long keys stay in the tree; only the row's value moves out.
"$DOLTLITE" "$M" "
CREATE TABLE k(name TEXT PRIMARY KEY, body TEXT);
INSERT INTO k VALUES(printf('%.*c', 3000, 'k')||'1', hex(randomblob(4000))), (printf('%.*c', 3000, 'k')||'2', 'short');
CREATE INDEX t_body ON t(body);
SELECT dolt_commit('-Am','keys');" >/dev/null 2>&1
out=$("$DOLTLITE" "$M" "SELECT length(name), length(body) FROM k ORDER BY name; SELECT count(*) FROM t WHERE body=(SELECT body FROM keep WHERE id=1); PRAGMA integrity_check;")
check "long_keys_and_indexed_long_values" "3001|8000
3001|5
1
ok" "$out"

"$DOLTLITE" "$M" "ALTER TABLE t ADD COLUMN extra TEXT NOT NULL DEFAULT 'd'; SELECT dolt_commit('-am','col');" >/dev/null 2>&1
out=$("$DOLTLITE" "$M" "SELECT count(*), group_concat(extra,''), sum(length(body)) FROM t; PRAGMA integrity_check;")
check "add_column_over_long_rows" "3|ddd|120005
ok" "$out"

# One transaction that changes a row or two in each of several tables is
# flushed in one pass; a long value written that way is the same tree as one
# written alone.
for n in 2100 3000; do
  for mode in together apart; do
    D="$TMPROOT/flush_${mode}_$n.db"
    "$DOLTLITE" "$D" "
CREATE TABLE a(id INTEGER PRIMARY KEY, v);
CREATE TABLE b(id INTEGER PRIMARY KEY, v);
INSERT INTO a VALUES(10,'x'),(20,'y'),(30,'z');
INSERT INTO b VALUES(10,'x'),(20,'y'),(30,'z');" >/dev/null 2>&1
    ins="INSERT INTO a VALUES(15, printf('%.*c', $n, 'q')); INSERT INTO b VALUES(15, printf('%.*c', $n, 'q'));"
    if [ "$mode" = together ]; then
      "$DOLTLITE" "$D" "BEGIN; $ins COMMIT;" >/dev/null 2>&1
    else
      "$DOLTLITE" "$D" "$ins" >/dev/null 2>&1
    fi
  done
  q="SELECT dolt_hashof_table('a'), dolt_hashof_table('b'), (SELECT length(v) FROM a WHERE id=15); PRAGMA integrity_check;"
  check "long_value_in_multi_table_flush_$n" \
    "$("$DOLTLITE" "$TMPROOT/flush_apart_$n.db" "$q")" \
    "$("$DOLTLITE" "$TMPROOT/flush_together_$n.db" "$q")"
done

D="$TMPROOT/scan.db"
"$DOLTLITE" "$D" "
CREATE TABLE t(id INTEGER PRIMARY KEY, v INT, s TEXT);
CREATE TABLE w(k TEXT PRIMARY KEY, v INT, s TEXT) WITHOUT ROWID;
INSERT INTO t VALUES(1,10,'short needle'),(2,20,'x needle ' || hex(zeroblob(1500))),(3,30,'abc');
INSERT INTO w VALUES('a',10,'short needle'),('b',20,'x needle ' || hex(zeroblob(1500))),('c',30,'abc');
" >/dev/null 2>&1
check "long_value_in_rowid_sum_range" "60" \
  "$("$DOLTLITE" "$D" "SELECT sum(v) FROM t WHERE id BETWEEN 1 AND 3;" 2>&1)"
check "long_value_in_key_sum_range" "60" \
  "$("$DOLTLITE" "$D" "SELECT sum(v) FROM w WHERE k BETWEEN 'a' AND 'c';" 2>&1)"
check "long_value_in_rowid_like_count" "2" \
  "$("$DOLTLITE" "$D" "SELECT count(*) FROM t WHERE s LIKE '%needle%';" 2>&1)"
check "long_value_in_key_like_count" "2" \
  "$("$DOLTLITE" "$D" "SELECT count(*) FROM w WHERE s LIKE '%needle%';" 2>&1)"

# A column default added after the rows were written changes what an
# untouched out-of-band row reads as, the same as it does an inline one.
D="$TMPROOT/lazy.db"
"$DOLTLITE" "$D" "
CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT);
INSERT INTO t VALUES(1, 'short'), (2, hex(zeroblob(3000)));
SELECT dolt_commit('-Am', 'rows');
ALTER TABLE t ADD COLUMN st TEXT DEFAULT 'active';
SELECT dolt_commit('-Am', 'default');
" >/dev/null 2>&1
check "lazy_default_diff_has_long_row" "1|modified|active
2|modified|active" \
  "$("$DOLTLITE" "$D" "SELECT to_id, diff_type, to_st FROM dolt_diff_t WHERE from_commit<>'' AND diff_type='modified' ORDER BY to_id;" 2>&1)"

# 513 data chunks: the second index chunk of the first level holds one child.
D="$TMPROOT/fanout.db"
"$DOLTLITE" "$D" "
CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT);
INSERT INTO t VALUES(1, replace(hex(zeroblob(4198400)), '00', 'ab'));
SELECT dolt_commit('-Am', 'one child index chunk');
" >/dev/null 2>&1
check "one_child_index_chunk_reads_back" "8396800|0" \
  "$("$DOLTLITE" "$D" "SELECT length(s), length(replace(s, 'ab', '')) FROM t;" 2>&1)"
"$DOLTLITE" "$D" "SELECT dolt_gc();" >/dev/null 2>&1
check "one_child_index_chunk_survives_gc" "8396800|ok" \
  "$("$DOLTLITE" "$D" "SELECT length(s) FROM t; PRAGMA integrity_check;" 2>&1 | paste -sd'|' -)"

echo
echo "doltlite_overflow: $pass passed, $fail failed"
if [ "$fail" -gt 0 ]; then
  echo "FAILED:$FAILED_NAMES"
  exit 1
fi
echo "__SUITE_COMPLETE__"
