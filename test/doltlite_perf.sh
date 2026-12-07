#!/bin/bash
DOLTLITE="${1:-./doltlite}"
PASS=0; FAIL=0; ERRORS=""

_tmpbase="${TMPDIR:-/tmp}"
_tmpbase="${_tmpbase%/}"
TMP=$(mktemp -d "${_tmpbase}/dl_perf.XXXXXX") || exit 1
unset _tmpbase
trap 'rm -rf "$TMP" 2>/dev/null || { chmod -R u+w "$TMP" 2>/dev/null || true; rm -rf "$TMP"; }' EXIT

echo "=== Doltlite Performance Tests ==="
echo ""

session_end_ms() {
  if [ -s "$1" ]; then
    cat "$1"
  else
    python3 -c 'import time; print(int(time.time()*1000))'
  fi
  rm -f "$1"
}

time_ms() {
  local start end timer
  timer=$(mktemp "$TMP/dltest_timing.XXXXXX")
  start=$(python3 -c 'import time; print(int(time.time()*1000))')
  DLTEST_ENGINE_FINISHED_MS="$timer" eval "$@" > /dev/null 2>&1
  end=$(session_end_ms "$timer")
  echo $((end - start))
}

# Median of n samples; a single-op timing is mostly process start and db open.
time_ms_median() {
  local n="$1"; shift
  local i
  local times=""
  for i in $(seq 1 "$n"); do
    times="$times$(time_ms "$@")"$'\n'
  done
  printf '%s' "$times" | grep -v '^$' | sort -n | awk -v n="$n" 'NR==int((n+1)/2){print; exit}'
}

# DELETE consumes the measured row; each sample needs its own. Ids count down from base.
time_ms_median_delete() {
  local n="$1" db="$2" base="$3"
  local i
  local times=""
  for i in $(seq 1 "$n"); do
    times="$times$(time_ms "echo 'DELETE FROM t WHERE id=$((base - i));' | \"$DOLTLITE\" '$db'")"$'\n'
  done
  printf '%s' "$times" | grep -v '^$' | sort -n | awk -v n="$n" 'NR==int((n+1)/2){print; exit}'
}

assert_ratio() {
  local name="$1" small="$2" large="$3" max_ratio="$4"
  local raw_small="$small"
  if [ "$small" -le 0 ]; then small=1; fi
  # Floor the baseline: sub-50ms timings are mostly process start / CI jitter.
  if [ "$small" -lt 50 ]; then small=50; fi
  local ratio=$((large * 100 / small))
  local limit=$((max_ratio * 100))
  if [ "$ratio" -le "$limit" ]; then
    PASS=$((PASS+1))
    if [ "$raw_small" != "$small" ]; then
      echo "  PASS: $name — ${raw_small}ms (floor ${small}ms) → ${large}ms (${ratio}%/${limit}%)"
    else
      echo "  PASS: $name — ${small}ms → ${large}ms (${ratio}%/${limit}%)"
    fi
  else
    FAIL=$((FAIL+1))
    ERRORS="$ERRORS\nFAIL: $name\n  ${raw_small}ms → ${large}ms (ratio ${ratio}% > limit ${limit}%)"
    echo "  FAIL: $name — ${raw_small}ms → ${large}ms (${ratio}%/${limit}%)"
  fi
}

echo "Setting up databases..."

for SIZE in 1000 100000 1000000; do
  DB="$TMP/perf_${SIZE}.db"; rm -f "$DB" "${DB}-wal"
  python3 -c "
print('CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);')
print('BEGIN;')
for i in range($SIZE):
    print(f'INSERT INTO t VALUES({i}, \"row_{i}\");')
print('COMMIT;')
print(\"SELECT dolt_commit('-A','-m','init');\")
" | "$DOLTLITE" "$DB" > /dev/null 2>&1
  echo "  ${SIZE} rows: done"
done

DB_1K="$TMP/perf_1000.db"
DB_100K="$TMP/perf_100000.db"
DB_1M="$TMP/perf_1000000.db"

echo ""
echo "--- Bulk INSERT ---"

T_INS_1K=$(time_ms "python3 -c \"
print('CREATE TABLE t2(id INTEGER PRIMARY KEY, v TEXT);')
print('BEGIN;')
for i in range(1000):
    print(f'INSERT INTO t2 VALUES({i}, \\\"row_{i}\\\");')
print('COMMIT;')
\" | \"$DOLTLITE\" '$DB_1K'")
echo "  1K: ${T_INS_1K}ms"

T_INS_100K=$(time_ms "python3 -c \"
print('CREATE TABLE t2(id INTEGER PRIMARY KEY, v TEXT);')
print('BEGIN;')
for i in range(100000):
    print(f'INSERT INTO t2 VALUES({i}, \\\"row_{i}\\\");')
print('COMMIT;')
\" | \"$DOLTLITE\" '$DB_100K'")
echo "  100K: ${T_INS_100K}ms"

assert_ratio "insert_1k_to_100k" "$T_INS_1K" "$T_INS_100K" 300

echo ""
echo "--- Point SELECT (100 lookups, one process) ---"

# One script, not 100 process starts. A primary-key lookup stays flat from
# 100K to 1M; a scan of the same statements grows with the table. A failing
# command is not a timing: the ratio checks run only after all three succeed.
point_select_ms() {
  local db="$1" id="$2"
  local sql="$TMP/perf_sel.sql"
  local start end rc timer
  python3 -c "
for i in range(100):
    print('SELECT v FROM t WHERE id=$id;')
" > "$sql"
  timer=$(mktemp "$TMP/dltest_timing.XXXXXX")
  start=$(python3 -c 'import time; print(int(time.time()*1000))')
  DLTEST_ENGINE_FINISHED_MS="$timer" "$DOLTLITE" "$db" < "$sql" > /dev/null 2>&1
  rc=$?
  end=$(session_end_ms "$timer")
  rm -f "$sql"
  if [ "$rc" -ne 0 ]; then
    echo "FAIL $rc"
    return
  fi
  echo $((end - start))
}

note_point_select() {
  local label="$1" value="$2"
  case "$value" in
    FAIL\ *)
      FAIL=$((FAIL+1))
      ERRORS="$ERRORS\nFAIL: point_select_$label\n  doltlite exited ${value#FAIL }"
      echo "  FAIL: point select $label exited ${value#FAIL }"
      ;;
    *)
      echo "  $label: ${value}ms"
      ;;
  esac
}

T_SEL_1K=$(point_select_ms "$DB_1K" 500)
note_point_select "1K" "$T_SEL_1K"
T_SEL_100K=$(point_select_ms "$DB_100K" 50000)
note_point_select "100K" "$T_SEL_100K"
T_SEL_1M=$(point_select_ms "$DB_1M" 500000)
note_point_select "1M" "$T_SEL_1M"

if [[ "$T_SEL_1K" != FAIL\ * && "$T_SEL_100K" != FAIL\ * && "$T_SEL_1M" != FAIL\ * ]]; then
  assert_ratio "select_1k_to_100k" "$T_SEL_1K" "$T_SEL_100K" 10
  assert_ratio "select_100k_to_1m" "$T_SEL_100K" "$T_SEL_1M" 3
fi

echo ""
echo "--- Single-row UPDATE ---"

T_UPD_1K=$(time_ms_median 5 "echo 'UPDATE t SET v=\"updated\" WHERE id=500;' | \"$DOLTLITE\" '$DB_1K'")
echo "  1K: ${T_UPD_1K}ms"

T_UPD_100K=$(time_ms_median 5 "echo 'UPDATE t SET v=\"updated\" WHERE id=50000;' | \"$DOLTLITE\" '$DB_100K'")
echo "  100K: ${T_UPD_100K}ms"

T_UPD_1M=$(time_ms_median 5 "echo 'UPDATE t SET v=\"updated\" WHERE id=500000;' | \"$DOLTLITE\" '$DB_1M'")
echo "  1M: ${T_UPD_1M}ms"

assert_ratio "update_1k_to_100k" "$T_UPD_1K" "$T_UPD_100K" 10
assert_ratio "update_100k_to_1m" "$T_UPD_100K" "$T_UPD_1M" 10

echo ""
echo "--- Single-row DELETE ---"

T_DEL_1K=$(time_ms_median_delete 5 "$DB_1K" 999)
echo "  1K: ${T_DEL_1K}ms"

T_DEL_100K=$(time_ms_median_delete 5 "$DB_100K" 99999)
echo "  100K: ${T_DEL_100K}ms"

T_DEL_1M=$(time_ms_median_delete 5 "$DB_1M" 999999)
echo "  1M: ${T_DEL_1M}ms"

assert_ratio "delete_1k_to_100k" "$T_DEL_1K" "$T_DEL_100K" 10
assert_ratio "delete_100k_to_1m" "$T_DEL_100K" "$T_DEL_1M" 10

echo ""
echo "--- dolt_diff after single-row UPDATE ---"

echo "SELECT dolt_commit('-A','-m','baseline');
UPDATE t SET v='diffme' WHERE id=0;" | "$DOLTLITE" "$DB_1K" > /dev/null 2>&1
echo "SELECT dolt_commit('-A','-m','baseline');
UPDATE t SET v='diffme' WHERE id=0;" | "$DOLTLITE" "$DB_100K" > /dev/null 2>&1
echo "SELECT dolt_commit('-A','-m','baseline');
UPDATE t SET v='diffme' WHERE id=0;" | "$DOLTLITE" "$DB_1M" > /dev/null 2>&1

T_DIFF_1K=$(time_ms_median 5 "echo \"SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';\" | \"$DOLTLITE\" '$DB_1K'")
echo "  1K: ${T_DIFF_1K}ms"

T_DIFF_100K=$(time_ms_median 5 "echo \"SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';\" | \"$DOLTLITE\" '$DB_100K'")
echo "  100K: ${T_DIFF_100K}ms"

T_DIFF_1M=$(time_ms_median 5 "echo \"SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';\" | \"$DOLTLITE\" '$DB_1M'")
echo "  1M: ${T_DIFF_1M}ms"

assert_ratio "diff_1k_to_100k" "$T_DIFF_1K" "$T_DIFF_100K" 10
assert_ratio "diff_100k_to_1m" "$T_DIFF_100K" "$T_DIFF_1M" 10

echo ""
echo "--- Diff correctness ---"

for pair in "1K:$DB_1K"; do
  name="${pair%%:*}"; db="${pair#*:}"
  val=$(echo "SELECT count(*) FROM dolt_diff_t WHERE to_commit='WORKING';" | "$DOLTLITE" "$db" 2>&1)
  if [ "$val" = "1" ]; then
    PASS=$((PASS+1)); echo "  PASS: diff_correct_$name — 1 change detected"
  else
    FAIL=$((FAIL+1)); ERRORS="$ERRORS\nFAIL: diff_correct_$name\n  expected: 1\n  got: $val"
    echo "  FAIL: diff_correct_$name — expected 1, got $val"
  fi
done

echo ""
echo "--- Diff between commits: O(changes) ---"

DB_DIFF="$TMP/perf_diff.db"; rm -f "$DB_DIFF" "${DB_DIFF}-wal"

python3 -c "
print('CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);')
print('BEGIN;')
for i in range(1000000):
    print(f'INSERT INTO t VALUES({i}, \"row_{i}\");')
print('COMMIT;')
print(\"SELECT dolt_commit('-A','-m','init');\")
" | "$DOLTLITE" "$DB_DIFF" > /dev/null 2>&1
echo "  Setup: 1M rows committed"

python3 -c "
print('BEGIN;')
for i in range(10):
    print(f'UPDATE t SET v=\"changed_{i}\" WHERE id={i};')
print('COMMIT;')
print(\"SELECT dolt_commit('-A','-m','10 changes');\")
" | "$DOLTLITE" "$DB_DIFF" > /dev/null 2>&1

T_DIFF_10=$(time_ms "echo \"SELECT rows_added + rows_deleted + rows_modified FROM dolt_diff_stat(
  (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1),
  (SELECT commit_hash FROM dolt_log LIMIT 1),
  't');\" | \"$DOLTLITE\" '$DB_DIFF'")
echo "  10 changes (1M table): ${T_DIFF_10}ms"

DIFF_10_COUNT=$(echo "SELECT rows_added + rows_deleted + rows_modified FROM dolt_diff_stat(
  (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1),
  (SELECT commit_hash FROM dolt_log LIMIT 1),
  't');" | "$DOLTLITE" "$DB_DIFF" 2>&1)
echo "  (correctness: $DIFF_10_COUNT changes; expected nonzero on large tables)"

echo "  Applying 1000 changes..."
python3 -c "
print('BEGIN;')
for i in range(100, 1100):
    print(f'UPDATE t SET v=\"changed2_{i}\" WHERE id={i};')
print('COMMIT;')
print(\"SELECT dolt_commit('-A','-m','1000 changes');\")
" | "$DOLTLITE" "$DB_DIFF" > /dev/null 2>&1

T_DIFF_1000=$(time_ms "echo \"SELECT rows_added + rows_deleted + rows_modified FROM dolt_diff_stat(
  (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1),
  (SELECT commit_hash FROM dolt_log LIMIT 1),
  't');\" | \"$DOLTLITE\" '$DB_DIFF'")
echo "  1000 changes (1M table): ${T_DIFF_1000}ms"

DIFF_1000_COUNT=$(echo "SELECT rows_added + rows_deleted + rows_modified FROM dolt_diff_stat(
  (SELECT commit_hash FROM dolt_log LIMIT 1 OFFSET 1),
  (SELECT commit_hash FROM dolt_log LIMIT 1),
  't');" | "$DOLTLITE" "$DB_DIFF" 2>&1)
echo "  (correctness: $DIFF_1000_COUNT changes)"

assert_ratio "diff_10_to_1000_changes" "$T_DIFF_10" "$T_DIFF_1000" 200

rm -f "$DB_DIFF" "${DB_DIFF}-wal"

rm -f "$DB_1K" "${DB_1K}-wal" "$DB_100K" "${DB_100K}-wal" "$DB_1M" "${DB_1M}-wal"

# A NOCASE index has to be checked for keys holding a NUL byte before the
# planner can trust its order. The answer is a property of the committed tree,
# so pending edits must not force it to be recomputed per prepared statement.
echo ""
echo "NOCASE index planning with edits pending..."
DB_NC="$TMP/dl_perf_nocase.db"
NC_SQL="$TMP/dl_perf_nocase.sql"
rm -f "$DB_NC" "${DB_NC}-wal"
python3 -c "
q = chr(39)
print('CREATE TABLE t(id INTEGER PRIMARY KEY, s TEXT COLLATE NOCASE);')
print('BEGIN;')
for i in range(1, 200001):
    print(f'INSERT INTO t VALUES({i},{q}key_{i}{q});')
print('COMMIT;')
print('CREATE INDEX i_s ON t(s);')
" | "$DOLTLITE" "$DB_NC" > /dev/null 2>&1

nocase_plan_ms() {
  python3 -c "
q = chr(39)
print('BEGIN;')
print(f'UPDATE t SET s={q}changed{q} WHERE id=1;')
for i in range(1, $1 + 1):
    print(f'SELECT count(*) FROM t WHERE s={q}key_{i}{q};')
print('COMMIT;')
" > "$NC_SQL"
  time_ms "\"$DOLTLITE\" '$DB_NC' < '$NC_SQL'"
}

T_NC_50=$(nocase_plan_ms 50)
T_NC_800=$(nocase_plan_ms 800)
echo "  50 statements: ${T_NC_50}ms"
echo "  800 statements: ${T_NC_800}ms"
NC_ROWS=$("$DOLTLITE" "$DB_NC" "SELECT count(*) FROM t WHERE s='changed';" 2>&1)
echo "  (correctness: $NC_ROWS changed row; expected 1)"
if [ "$NC_ROWS" != "1" ]; then
  FAIL=$((FAIL+1))
  ERRORS="$ERRORS\nFAIL: nocase_plan_correctness\n  expected 1 changed row, got $NC_ROWS"
  echo "  FAIL: nocase_plan_correctness — expected 1, got $NC_ROWS"
else
  PASS=$((PASS+1))
  echo "  PASS: nocase_plan_correctness"
fi

assert_ratio "nocase_plan_50_to_800_statements" "$T_NC_50" "$T_NC_800" 3


# The same question is asked of an index with an ASC column ahead of a DESC
# one, and both answers have to hold while the transaction's own inserts
# accumulate: asking must not walk them. Linear growth is 8x here.
echo ""
echo "Index planning inside a growing transaction..."
plan_txn_ms() {
  local kind="$1" n="$2"
  rm -f "$DB_NC" "${DB_NC}-wal"
  python3 -c "
q = chr(39)
kind, n = '$kind', $n
if kind == 'nocase':
    print('CREATE TABLE u(id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE, b INT);')
    print('CREATE INDEX un ON u(name);')
else:
    print('CREATE TABLE u(id INTEGER PRIMARY KEY, a INT, b INT);')
    print('CREATE INDEX un ON u(a, b DESC);')
print('BEGIN;')
for i in range(n):
    if kind == 'nocase':
        print(f'INSERT INTO u VALUES({i},{q}n{i}{q},{i});')
        print(f'SELECT count(*) FROM u WHERE name={q}n{i//2}{q};')
    else:
        print(f'INSERT INTO u VALUES({i},{i%100},{i});')
        print(f'SELECT count(*) FROM u WHERE a={(i//2)%100} AND b={i//2};')
print('COMMIT;')
" > "$NC_SQL"
  time_ms "\"$DOLTLITE\" '$DB_NC' < '$NC_SQL'"
}
for kind in nocase desc; do
  T_PT_SMALL=$(plan_txn_ms $kind 2500)
  T_PT_LARGE=$(plan_txn_ms $kind 20000)
  echo "  $kind: 2500 pairs ${T_PT_SMALL}ms, 20000 pairs ${T_PT_LARGE}ms"
  assert_ratio "plan_in_txn_${kind}_2500_to_20000" "$T_PT_SMALL" "$T_PT_LARGE" 20
done

rm -f "$DB_NC" "${DB_NC}-wal" "$NC_SQL"

# The SQL export writes a few bytes per field. Unbuffered, that was a write
# call each and many times the cost of the sqlite-format export of the same
# rows; buffered, the two are comparable.
echo ""
echo "dolt_dump SQL format against sqlite format..."
DB_DUMP="$TMP/dl_perf_dump.db"
rm -f "$DB_DUMP" "${DB_DUMP}-wal" "$DB_DUMP.sql" "$DB_DUMP.sqlite"
"$DOLTLITE" "$DB_DUMP" "CREATE TABLE a(i INTEGER PRIMARY KEY, v, pad);
WITH RECURSIVE c(i) AS (SELECT 1 UNION ALL SELECT i+1 FROM c WHERE i<200000)
  INSERT INTO a SELECT i,0,hex(randomblob(30)) FROM c;" > /dev/null 2>&1
T_DUMP_SQLITE=$(time_ms "\"$DOLTLITE\" '$DB_DUMP' \"SELECT dolt_dump('--file-name','$DB_DUMP.sqlite','-r','sqlite')\"")
T_DUMP_SQL=$(time_ms "\"$DOLTLITE\" '$DB_DUMP' \"SELECT dolt_dump('--file-name','$DB_DUMP.sql')\"")
echo "  sqlite format: ${T_DUMP_SQLITE}ms, SQL format: ${T_DUMP_SQL}ms"
assert_ratio "dump_sql_vs_sqlite_format" "$T_DUMP_SQLITE" "$T_DUMP_SQL" 4
rm -f "$DB_DUMP" "${DB_DUMP}-wal" "$DB_DUMP.sql" "$DB_DUMP.sqlite"

echo ""
echo "Results: $PASS passed, $FAIL failed out of $((PASS+FAIL)) tests"
if [ $FAIL -gt 0 ]; then echo -e "$ERRORS"; exit 1; fi
echo "__SUITE_COMPLETE__"
