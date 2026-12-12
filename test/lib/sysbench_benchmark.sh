#!/usr/bin/env bash

# Shared runner, workload generator, and reporting helpers for
# test/sysbench_compare*.sh.
#
# Direct callers (such as test/sysbench_harness_test.py) set TMPDIR before
# sourcing this file and call run_section / check_ceiling / benchmark_finish
# directly. Suite wrappers set SYSBENCH_DEFER_INIT=1 before sourcing and then
# call sysbench_run_suite, which owns temp-dir lifecycle and workload setup.

DOLTLITE="${DOLTLITE:-./doltlite}"
SQLITE3="${SQLITE3:-./sqlite3}"
BENCH_TIMER_SQLITE="${BENCH_TIMER_SQLITE:-./bench_timer_sqlite}"
BENCH_TIMER_DOLTLITE="${BENCH_TIMER_DOLTLITE:-./bench_timer_doltlite}"
SQLITE_AUTOCOMMIT_PRAGMAS="${SQLITE_AUTOCOMMIT_PRAGMAS:-PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;}"
SQLITE_FILE_CACHE_PRAGMA="${SQLITE_FILE_CACHE_PRAGMA:-PRAGMA cache_size=16384;}"
ROWS="${BENCH_ROWS:-100000}"
SEED="${BENCH_SEED:-42}"
BENCH_MAX_MULTIPLIER="${BENCH_MAX_MULTIPLIER:-1.25}"
BENCH_AVG_MAX_MULTIPLIER="${BENCH_AVG_MAX_MULTIPLIER:-0.75}"
BENCH_AC_WRITE_MAX_MULTIPLIER="${BENCH_AC_WRITE_MAX_MULTIPLIER:-2.35}"
BENCH_AC_WRITE_AVG_MAX_MULTIPLIER="${BENCH_AC_WRITE_AVG_MAX_MULTIPLIER:-1.65}"
BENCH_AC_WRITE_RUNS="${BENCH_AC_WRITE_RUNS:-9}"

BENCH_BASELINE_BINARY="${BENCH_BASELINE_BINARY:-$SQLITE3}"
BENCH_CANDIDATE_BINARY="${BENCH_CANDIDATE_BINARY:-$DOLTLITE}"
BENCH_BASELINE_TIMER="${BENCH_BASELINE_TIMER:-$BENCH_TIMER_SQLITE}"
BENCH_CANDIDATE_TIMER="${BENCH_CANDIDATE_TIMER:-$BENCH_TIMER_DOLTLITE}"
BENCH_BASELINE_KIND="${BENCH_BASELINE_KIND:-sqlite}"
BENCH_CANDIDATE_KIND="${BENCH_CANDIDATE_KIND:-doltlite}"
BENCH_BASELINE_LABEL="${BENCH_BASELINE_LABEL:-SQLite}"
BENCH_CANDIDATE_LABEL="${BENCH_CANDIDATE_LABEL:-DoltLite}"
BENCH_GATE_MODE="${BENCH_GATE_MODE:-absolute}"
BENCH_SECTION_MODE="${BENCH_SECTION_MODE:-full}"

SYSBENCH_READ_TESTS="oltp_point_select oltp_range_select oltp_sum_range oltp_order_range oltp_distinct_range oltp_index_scan select_random_points select_random_ranges covering_index_scan groupby_scan index_join index_join_scan types_table_scan table_scan oltp_read_only"
SYSBENCH_WRITE_TESTS="oltp_bulk_insert oltp_insert oltp_update_index oltp_update_non_index oltp_delete_insert oltp_write_only types_delete_insert oltp_read_write"
SYSBENCH_WRITE_TESTS_AC="oltp_bulk_insert_ac oltp_insert_ac oltp_update_index_ac oltp_update_non_index_ac oltp_delete_insert_ac oltp_write_only_ac types_delete_insert_ac oltp_read_write_ac"

BENCH_REPORT_SCRIPT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/sysbench_report.py"

sysbench_init_files() {
  BENCH_RESULTS_FILE="$TMPDIR/bench_results.tsv"
  BENCH_SAMPLES_FILE="$TMPDIR/bench_samples.tsv"
  : > "$BENCH_RESULTS_FILE"
  printf 'section\ttest\trun\tbaseline_us\tcandidate_us\n' \
    > "$BENCH_SAMPLES_FILE"
}

if [ "${SYSBENCH_DEFER_INIT:-0}" != "1" ]; then
  sysbench_init_files
fi

sysbench_generate_workloads() {
  local pk_shape="$1"
  python3 - "$pk_shape" "$ROWS" "$SEED" "$TMPDIR" <<'PYEOF'
import random, string, sys

pk_shape = sys.argv[1]
R = int(sys.argv[2])
SEED = int(sys.argv[3])
d = sys.argv[4]

random.seed(SEED)

def rint(a, b):
    if b < a:
        b = a
    return random.randint(a, b)

def rstr(n):
    return ''.join(random.choices(string.ascii_lowercase, k=n))

B = 10000

if pk_shape in ("int", "blobpk", "textpk"):
    pk_type = {"int": "INTEGER", "blobpk": "BLOB", "textpk": "TEXT"}[pk_shape]
    pk_col_def = f"id {pk_type} PRIMARY KEY"
    pk_bulk_def = pk_col_def
    pk_close = ")"
    pk_select_cols = "id"
    pk_join_cols = "a.id, b.id"
    pk_in_lhs = "id"
    pk_all_cols = "id,k,c,pad"
    if pk_shape == "int":
        def kvals(i):
            return f"{i}"
    elif pk_shape == "blobpk":
        def kvals(i):
            return f"X'{i.to_bytes(16, 'big').hex()}'"
    else:
        def kvals(i):
            return f"'{i:032x}'"
    def kw(i):
        return f"id={kvals(i)}"
    def ktuple(i):
        return kvals(i)
    def kbetween(s, e, alias=""):
        col = f"{alias}.id" if alias else "id"
        return f"{col} BETWEEN {kvals(s)} AND {kvals(e)}"
elif pk_shape == "compositepk":
    pk_col_def = "a INTEGER NOT NULL, b INTEGER NOT NULL"
    pk_bulk_def = "a INTEGER, b INTEGER"
    pk_close = ", PRIMARY KEY(a,b)) WITHOUT ROWID"
    pk_select_cols = "a, b"
    pk_join_cols = "a.a, a.b, b.a, b.b"
    pk_in_lhs = "(a,b)"
    pk_all_cols = "a,b,k,c,pad"
    def parts(i):
        return (i // B, i % B)
    def kvals(i):
        a, b = parts(i)
        return f"{a},{b}"
    def kw(i):
        a, b = parts(i)
        return f"a={a} AND b={b}"
    def ktuple(i):
        a, b = parts(i)
        return f"({a},{b})"
    def kbetween(s, e, alias=""):
        sa, sb = parts(s)
        ea, eb = parts(e)
        lhs = f"({alias}.a,{alias}.b)" if alias else "(a,b)"
        return f"{lhs} BETWEEN ({sa},{sb}) AND ({ea},{eb})"
else:
    raise ValueError(f"unknown pk_shape: {pk_shape}")

def write_prepare(f):
    f.write(f"CREATE TABLE sbtest1({pk_col_def}, k INTEGER NOT NULL DEFAULT 0, c TEXT NOT NULL DEFAULT '', pad TEXT NOT NULL DEFAULT ''{pk_close};\n")
    f.write("CREATE INDEX k_idx ON sbtest1(k);\n")
    f.write("BEGIN;\n")
    for i in range(1, R+1):
        f.write(f"INSERT INTO sbtest1 VALUES({kvals(i)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")
    f.write("COMMIT;\n")

def write_prepare_join(f):
    f.write(f"CREATE TABLE sbtest2({pk_col_def}, k INTEGER NOT NULL DEFAULT 0, c TEXT NOT NULL DEFAULT '', pad TEXT NOT NULL DEFAULT ''{pk_close};\n")
    f.write("CREATE INDEX k_idx2 ON sbtest2(k);\n")
    f.write("BEGIN;\n")
    for i in range(1, R+1):
        f.write(f"INSERT INTO sbtest2 VALUES({kvals(i)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")
    f.write("COMMIT;\n")

def write_prepare_types(f):
    f.write(f"CREATE TABLE sbtest_types({pk_col_def}, ival INTEGER, rval REAL, tval TEXT{pk_close};\n")
    f.write("BEGIN;\n")
    for i in range(1, R+1):
        f.write(f"INSERT INTO sbtest_types VALUES({kvals(i)},{random.randint(-1000000,1000000)},{random.uniform(-1e6,1e6)},'{rstr(50)}');\n")
    f.write("COMMIT;\n")

def stable_seed(name):
    h = 0
    for ch in name:
        h = ((h * 131) + ord(ch)) % 10000
    return SEED + h

def make_test(name, prepare_fn, workload_fn):
    random.seed(SEED)
    with open(f'{d}/{name}.sql', 'w') as f:
        prepare_fn(f)
        f.write(".print BENCH_START\n")
        random.seed(stable_seed(name))
        workload_fn(f)
        f.write(".print BENCH_END\n")

def prep_main(f):
    write_prepare(f)

def prep_with_join(f):
    write_prepare(f)
    write_prepare_join(f)

def prep_with_types(f):
    write_prepare(f)
    write_prepare_types(f)

def w_bulk_insert(f):
    f.write(f"CREATE TABLE sbtest_bulk({pk_bulk_def}, k INTEGER, c TEXT, pad TEXT{pk_close};\n")
    f.write("BEGIN;\n")
    for i in range(1, R+1):
        f.write(f"INSERT INTO sbtest_bulk VALUES({kvals(i)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")
    f.write("COMMIT;\n")

def w_point_select(f):
    for _ in range(10000):
        f.write(f"SELECT c FROM sbtest1 WHERE {kw(rint(1,R))};\n")

def w_range_select(f):
    for _ in range(1000):
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT c FROM sbtest1 WHERE {kbetween(s, s+99)};\n")

def w_sum_range(f):
    for _ in range(1000):
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT SUM(k) FROM sbtest1 WHERE {kbetween(s, s+99)};\n")

def w_order_range(f):
    for _ in range(100):
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT c FROM sbtest1 WHERE {kbetween(s, s+99)} ORDER BY c;\n")

def w_distinct_range(f):
    for _ in range(100):
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT DISTINCT c FROM sbtest1 WHERE {kbetween(s, s+99)} ORDER BY c;\n")

def w_index_scan(f):
    for _ in range(1000):
        f.write(f"SELECT {pk_select_cols}, c FROM sbtest1 WHERE k={rint(1,R)};\n")

def w_update_index(f):
    f.write("BEGIN;\n")
    for _ in range(10000):
        f.write(f"UPDATE sbtest1 SET k={rint(1,R)} WHERE {kw(rint(1,R))};\n")
    f.write("COMMIT;\n")

def w_update_non_index(f):
    f.write("BEGIN;\n")
    for _ in range(10000):
        f.write(f"UPDATE sbtest1 SET c='{rstr(60)}' WHERE {kw(rint(1,R))};\n")
    f.write("COMMIT;\n")

def w_delete_insert(f):
    f.write("BEGIN;\n")
    for _ in range(5000):
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest1 WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest1 VALUES({kvals(id)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")
    f.write("COMMIT;\n")

def w_oltp_insert(f):
    f.write("BEGIN;\n")
    for i in range(R+1, R+5001):
        f.write(f"INSERT INTO sbtest1 VALUES({kvals(i)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")
    f.write("COMMIT;\n")

def w_write_only(f):
    f.write("BEGIN;\n")
    for _ in range(1000):
        f.write(f"UPDATE sbtest1 SET k={rint(1,R)} WHERE {kw(rint(1,R))};\n")
        f.write(f"UPDATE sbtest1 SET c='{rstr(60)}' WHERE {kw(rint(1,R))};\n")
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest1 WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest1 VALUES({kvals(id)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")
    f.write("COMMIT;\n")

def w_select_random_points(f):
    for _ in range(1000):
        pts = ','.join(ktuple(rint(1, R)) for _ in range(10))
        f.write(f"SELECT {pk_all_cols} FROM sbtest1 WHERE {pk_in_lhs} IN ({pts});\n")

def w_select_random_ranges(f):
    for _ in range(1000):
        s = rint(1, max(R-10, 1))
        f.write(f"SELECT count(k) FROM sbtest1 WHERE {kbetween(s, s+9)};\n")

def w_covering_index_scan(f):
    for _ in range(1000):
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT count(k) FROM sbtest1 WHERE k BETWEEN {s} AND {s+99};\n")

def w_groupby_scan(f):
    for _ in range(100):
        s = rint(1, max(R-1000, 1))
        f.write(f"SELECT k, count(*) FROM sbtest1 WHERE {kbetween(s, s+999)} GROUP BY k ORDER BY k;\n")

def w_index_join(f):
    for _ in range(500):
        s = rint(1, max(R-10, 1))
        f.write(f"SELECT {pk_join_cols} FROM sbtest1 a JOIN sbtest2 b ON a.k=b.k WHERE {kbetween(s, s+9, 'a')};\n")

def w_index_join_scan(f):
    for _ in range(100):
        s = rint(1, max(R-50, 1))
        f.write(f"SELECT count(*) FROM sbtest1 a JOIN sbtest2 b ON a.k=b.k WHERE {kbetween(s, s+49, 'b')};\n")

def w_types_delete_insert(f):
    f.write("BEGIN;\n")
    for _ in range(5000):
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest_types WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest_types VALUES({kvals(id)},{random.randint(-1000000,1000000)},{random.uniform(-1e6,1e6)},'{rstr(50)}');\n")
    f.write("COMMIT;\n")

def w_types_table_scan(f):
    for _ in range(100):
        f.write(f"SELECT count(*) FROM sbtest_types WHERE tval LIKE '%{rstr(3)}%';\n")

def w_table_scan(f):
    for _ in range(100):
        f.write("SELECT count(*) FROM sbtest1 WHERE c LIKE '%abc%';\n")

def w_read_only(f):
    for _ in range(1000):
        for _ in range(10):
            f.write(f"SELECT c FROM sbtest1 WHERE {kw(rint(1,R))};\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT c FROM sbtest1 WHERE {kbetween(s, s+99)};\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT SUM(k) FROM sbtest1 WHERE {kbetween(s, s+99)};\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT c FROM sbtest1 WHERE {kbetween(s, s+99)} ORDER BY c;\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT DISTINCT c FROM sbtest1 WHERE {kbetween(s, s+99)} ORDER BY c;\n")

def w_read_write(f):
    f.write("BEGIN;\n")
    for _ in range(1000):
        for _ in range(10):
            f.write(f"SELECT c FROM sbtest1 WHERE {kw(rint(1,R))};\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT c FROM sbtest1 WHERE {kbetween(s, s+99)};\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT SUM(k) FROM sbtest1 WHERE {kbetween(s, s+99)};\n")
        f.write(f"UPDATE sbtest1 SET k={rint(1,R)} WHERE {kw(rint(1,R))};\n")
        f.write(f"UPDATE sbtest1 SET c='{rstr(60)}' WHERE {kw(rint(1,R))};\n")
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest1 WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest1 VALUES({kvals(id)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")
    f.write("COMMIT;\n")

make_test("oltp_bulk_insert",      prep_main, w_bulk_insert)
make_test("oltp_point_select",     prep_main, w_point_select)
make_test("oltp_range_select",     prep_main, w_range_select)
make_test("oltp_sum_range",        prep_main, w_sum_range)
make_test("oltp_order_range",      prep_main, w_order_range)
make_test("oltp_distinct_range",   prep_main, w_distinct_range)
make_test("oltp_index_scan",       prep_main, w_index_scan)
make_test("oltp_update_index",     prep_main, w_update_index)
make_test("oltp_update_non_index", prep_main, w_update_non_index)
make_test("oltp_delete_insert",    prep_main, w_delete_insert)
make_test("oltp_insert",           prep_main, w_oltp_insert)
make_test("oltp_write_only",       prep_main, w_write_only)
make_test("select_random_points",  prep_main, w_select_random_points)
make_test("select_random_ranges",  prep_main, w_select_random_ranges)
make_test("covering_index_scan",   prep_main, w_covering_index_scan)
make_test("groupby_scan",          prep_main, w_groupby_scan)
make_test("index_join",            prep_with_join, w_index_join)
make_test("index_join_scan",       prep_with_join, w_index_join_scan)
make_test("types_delete_insert",   prep_with_types, w_types_delete_insert)
make_test("types_table_scan",      prep_with_types, w_types_table_scan)
make_test("table_scan",            prep_main, w_table_scan)
make_test("oltp_read_only",        prep_main, w_read_only)
make_test("oltp_read_write",       prep_main, w_read_write)

AC = 200  # statements per autocommit test

def w_bulk_insert_autocommit(f):
    f.write(f"CREATE TABLE sbtest_ac_bulk({pk_bulk_def}, k INTEGER, c TEXT, pad TEXT{pk_close};\n")
    for i in range(1, AC+1):
        f.write(f"INSERT INTO sbtest_ac_bulk VALUES({kvals(i)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")

def w_oltp_insert_autocommit(f):
    for i in range(R+1, R+AC+1):
        f.write(f"INSERT INTO sbtest1 VALUES({kvals(i)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")

def w_update_index_autocommit(f):
    for _ in range(AC):
        f.write(f"UPDATE sbtest1 SET k={rint(1,R)} WHERE {kw(rint(1,R))};\n")

def w_update_non_index_autocommit(f):
    for _ in range(AC):
        f.write(f"UPDATE sbtest1 SET c='{rstr(60)}' WHERE {kw(rint(1,R))};\n")

def w_delete_insert_autocommit(f):
    for _ in range(AC // 2):
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest1 WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest1 VALUES({kvals(id)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")

def w_write_only_autocommit(f):
    for _ in range(AC // 4):
        f.write(f"UPDATE sbtest1 SET k={rint(1,R)} WHERE {kw(rint(1,R))};\n")
        f.write(f"UPDATE sbtest1 SET c='{rstr(60)}' WHERE {kw(rint(1,R))};\n")
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest1 WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest1 VALUES({kvals(id)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")

def w_types_delete_insert_autocommit(f):
    for _ in range(AC // 2):
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest_types WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest_types VALUES({kvals(id)},{random.randint(-1000000,1000000)},{random.uniform(-1e6,1e6)},'{rstr(50)}');\n")

def w_read_write_autocommit(f):
    iters = AC // 4
    for _ in range(iters):
        for _ in range(10):
            f.write(f"SELECT c FROM sbtest1 WHERE {kw(rint(1,R))};\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT c FROM sbtest1 WHERE {kbetween(s, s+99)};\n")
        s = rint(1, max(R-100, 1))
        f.write(f"SELECT SUM(k) FROM sbtest1 WHERE {kbetween(s, s+99)};\n")
        f.write(f"UPDATE sbtest1 SET k={rint(1,R)} WHERE {kw(rint(1,R))};\n")
        f.write(f"UPDATE sbtest1 SET c='{rstr(60)}' WHERE {kw(rint(1,R))};\n")
        id = rint(1, R)
        f.write(f"DELETE FROM sbtest1 WHERE {kw(id)};\n")
        f.write(f"INSERT OR REPLACE INTO sbtest1 VALUES({kvals(id)},{rint(1,R)},'{rstr(60)}','{rstr(30)}');\n")

make_test("oltp_bulk_insert_ac",      prep_main, w_bulk_insert_autocommit)
make_test("oltp_insert_ac",           prep_main, w_oltp_insert_autocommit)
make_test("oltp_update_index_ac",     prep_main, w_update_index_autocommit)
make_test("oltp_update_non_index_ac", prep_main, w_update_non_index_autocommit)
make_test("oltp_delete_insert_ac",    prep_main, w_delete_insert_autocommit)
make_test("oltp_write_only_ac",       prep_main, w_write_only_autocommit)
make_test("types_delete_insert_ac",   prep_with_types, w_types_delete_insert_autocommit)
make_test("oltp_read_write_ac",       prep_main, w_read_write_autocommit)
PYEOF
}

run_bench() {
  local id="$1"
  local kind="$2"
  local binary="$3"
  local timer="$4"
  local sql_file="$5"
  local db_template="$6"
  local db="$db_template"
  if [ "$db" != ":memory:" ]; then
    db="/tmp/bench_${id}_${RANDOM}_$$.db"
    rm -f "$db"
  fi

  local bench_sql_file="$sql_file"
  local sqlite_pragmas="${SQLITE_BENCH_PRAGMAS:-}"
  if [ "$kind" = "sqlite" ] && [ "$db_template" != ":memory:" ]; then
    sqlite_pragmas="$SQLITE_FILE_CACHE_PRAGMA $sqlite_pragmas"
  fi
  if [ "$kind" = "sqlite" ] && [ -n "$sqlite_pragmas" ]; then
    bench_sql_file="$TMPDIR/pragma_${id}_${RANDOM}_$$.sql"
    printf "%s\n" "$sqlite_pragmas" > "$bench_sql_file"
    cat "$sql_file" >> "$bench_sql_file"
  fi

  if [ -x "$timer" ]; then
    "$timer" "$db" "$bench_sql_file"
    if [ "$db" != ":memory:" ]; then rm -f "$db"; fi
    return
  fi

  local output
  output=$(sed \
    -e "s/\.print BENCH_START/SELECT 'TS_START:' || CAST((julianday('now')*86400000000) AS INTEGER);/" \
    -e "s/\.print BENCH_END/SELECT 'TS_END:' || CAST((julianday('now')*86400000000) AS INTEGER);/" \
    "$bench_sql_file" | "$binary" "$db" 2>&1)
  if [ "$db" != ":memory:" ]; then rm -f "$db"; fi
  echo "$output" | python3 -c "
import sys, re
start = end = None
for line in sys.stdin:
    m = re.search(r'TS_START:(\\d+)', line)
    if m: start = int(m.group(1))
    m = re.search(r'TS_END:(\\d+)', line)
    if m: end = int(m.group(1))
if start is not None and end is not None:
    print(end - start)
else:
    print(-1)
"
}

bench_runs_for_test() {
  case "$1" in
    *_ac) echo "$BENCH_AC_WRITE_RUNS" ;;
    *) echo "${BENCH_RUNS:-5}" ;;
  esac
}

bench_runs_summary() {
  local base_runs="${BENCH_RUNS:-5}"
  if [ "${BENCH_AC_WRITE_STAT:-median}" = "min" ]; then
    echo "median of ${base_runs} paired invocations per test; autocommit writes use the fastest of ${BENCH_AC_WRITE_RUNS}"
  elif [ "$BENCH_AC_WRITE_RUNS" = "$base_runs" ]; then
    echo "median of ${base_runs} paired invocations per test"
  else
    echo "median of ${base_runs} paired invocations per test; autocommit writes use ${BENCH_AC_WRITE_RUNS}"
  fi
}

run_bench_pair_stable() {
  local section="$1"
  local test_name="$2"
  local sql_file="$3"
  local baseline_db="$4"
  local candidate_db="$5"
  local runs i baseline_sample candidate_sample
  runs=$(bench_runs_for_test "$test_name")

  for ((i=1; i<=runs; i++)); do
    if [ $((i % 2)) -eq 1 ]; then
      baseline_sample=$(run_bench \
        baseline "$BENCH_BASELINE_KIND" "$BENCH_BASELINE_BINARY" \
        "$BENCH_BASELINE_TIMER" "$sql_file" "$baseline_db")
      candidate_sample=$(run_bench \
        candidate "$BENCH_CANDIDATE_KIND" "$BENCH_CANDIDATE_BINARY" \
        "$BENCH_CANDIDATE_TIMER" "$sql_file" "$candidate_db")
    else
      candidate_sample=$(run_bench \
        candidate "$BENCH_CANDIDATE_KIND" "$BENCH_CANDIDATE_BINARY" \
        "$BENCH_CANDIDATE_TIMER" "$sql_file" "$candidate_db")
      baseline_sample=$(run_bench \
        baseline "$BENCH_BASELINE_KIND" "$BENCH_BASELINE_BINARY" \
        "$BENCH_BASELINE_TIMER" "$sql_file" "$baseline_db")
    fi
    printf '%s\t%s\t%d\t%s\t%s\n' \
      "$section" "$test_name" "$i" "$baseline_sample" "$candidate_sample" \
      >> "$BENCH_SAMPLES_FILE"
    printf '%s\t%s\t%d\t%s\t%s\n' \
      "$section" "$test_name" "$i" "$baseline_sample" "$candidate_sample"
  done
}

run_section() {
  local section="$1"
  local tests="$2"
  local baseline_db="$3"
  local candidate_db="$4"
  local t pair
  local BENCH_SECTION_SAMPLES_FILE="$TMPDIR/bench_section_samples.tsv"
  : > "$BENCH_SECTION_SAMPLES_FILE"

  echo "| Test | $BENCH_BASELINE_LABEL (us) | $BENCH_CANDIDATE_LABEL (us) | Multiplier |"
  echo "|------|------------:|--------------:|-----------:|"
  for t in $tests; do
    pair=$(run_bench_pair_stable \
      "$section" "$t" "$TMPDIR/$t.sql" "$baseline_db" "$candidate_db")
    if [ -n "$pair" ]; then
      printf '%s\n' "$pair" >> "$BENCH_SECTION_SAMPLES_FILE"
    fi
  done
  python3 "$BENCH_REPORT_SCRIPT" section \
    "$BENCH_SECTION_SAMPLES_FILE" "$section" "$tests" "$BENCH_RESULTS_FILE"
}

benchmark_autocommit_note() {
  if [ "$BENCH_BASELINE_KIND" = "sqlite" ]; then
    echo "_SQLite uses WAL mode with synchronous=FULL in this section so_"
    echo "_the comparison uses SQLite's durable WAL autocommit path._"
  fi
}

benchmark_gate_note() {
  if [ "$BENCH_GATE_MODE" = "absolute" ]; then
    echo "_Individual ratios gated at ${BENCH_MAX_MULTIPLIER}×; section averages gated at ${BENCH_AVG_MAX_MULTIPLIER}×. Autocommit writes use ${BENCH_AC_WRITE_MAX_MULTIPLIER}× / ${BENCH_AC_WRITE_AVG_MAX_MULTIPLIER}×._"
  else
    echo "_Threshold enforcement is applied after all paired suites are aggregated._"
  fi
}

check_ceiling() {
  python3 "$BENCH_REPORT_SCRIPT" ceiling \
    "$BENCH_RESULTS_FILE" "$BENCH_SAMPLES_FILE" "$1" "$2" "$3"
}

check_average_ceiling() {
  python3 "$BENCH_REPORT_SCRIPT" average \
    "$BENCH_RESULTS_FILE" "$BENCH_SAMPLES_FILE" "$1" "$2" "$3"
}

benchmark_copy_results() {
  if [ -n "${BENCH_RESULTS_OUTPUT:-}" ]; then
    mkdir -p "$(dirname "$BENCH_RESULTS_OUTPUT")"
    cp "$BENCH_RESULTS_FILE" "$BENCH_RESULTS_OUTPUT"
  fi
  if [ -n "${BENCH_SAMPLES_OUTPUT:-}" ]; then
    mkdir -p "$(dirname "$BENCH_SAMPLES_OUTPUT")"
    cp "$BENCH_SAMPLES_FILE" "$BENCH_SAMPLES_OUTPUT"
  fi
}

benchmark_finish() {
  local ceiling_ok=0
  benchmark_copy_results

  if [ "$BENCH_GATE_MODE" = "none" ]; then
    echo ""
    echo "Raw measurements recorded; threshold enforcement is deferred."
    return 0
  fi
  if [ "$BENCH_GATE_MODE" != "absolute" ]; then
    echo "unknown BENCH_GATE_MODE: $BENCH_GATE_MODE" >&2
    return 2
  fi

  echo ""
  echo "### Performance Ceiling Check (${BENCH_MAX_MULTIPLIER}x individual, ${BENCH_AVG_MAX_MULTIPLIER}x average; autocommit writes: ${BENCH_AC_WRITE_MAX_MULTIPLIER}x / ${BENCH_AC_WRITE_AVG_MAX_MULTIPLIER}x)"
  echo ""

  if [ "$BENCH_SECTION_MODE" = "autocommit" ]; then
    check_ceiling "ac_reads" "$READ_TESTS" "$BENCH_MAX_MULTIPLIER" \
      || ceiling_ok=1
    check_ceiling "ac_writes" "$WRITE_TESTS_AC" \
      "$BENCH_AC_WRITE_MAX_MULTIPLIER" || ceiling_ok=1
    check_average_ceiling "ac_reads" "$READ_TESTS" \
      "$BENCH_AVG_MAX_MULTIPLIER" || ceiling_ok=1
    check_average_ceiling "ac_writes" "$WRITE_TESTS_AC" \
      "$BENCH_AC_WRITE_AVG_MAX_MULTIPLIER" || ceiling_ok=1
  else
    check_ceiling "mem_reads" "$READ_TESTS" "$BENCH_MAX_MULTIPLIER" \
      || ceiling_ok=1
    check_ceiling "mem_writes" "$WRITE_TESTS" "$BENCH_MAX_MULTIPLIER" \
      || ceiling_ok=1
    check_ceiling "file_reads" "$READ_TESTS" "$BENCH_MAX_MULTIPLIER" \
      || ceiling_ok=1
    check_ceiling "file_writes" "$WRITE_TESTS" "$BENCH_MAX_MULTIPLIER" \
      || ceiling_ok=1
    check_average_ceiling "mem_reads" "$READ_TESTS" \
      "$BENCH_AVG_MAX_MULTIPLIER" || ceiling_ok=1
    check_average_ceiling "mem_writes" "$WRITE_TESTS" \
      "$BENCH_AVG_MAX_MULTIPLIER" || ceiling_ok=1
    check_average_ceiling "file_reads" "$READ_TESTS" \
      "$BENCH_AVG_MAX_MULTIPLIER" || ceiling_ok=1
    check_average_ceiling "file_writes" "$WRITE_TESTS" \
      "$BENCH_AVG_MAX_MULTIPLIER" || ceiling_ok=1
    if [ "$BENCH_SECTION_MODE" = "full" ]; then
      check_ceiling "ac_reads" "$READ_TESTS" "$BENCH_MAX_MULTIPLIER" \
        || ceiling_ok=1
      check_ceiling "ac_writes" "$WRITE_TESTS_AC" \
        "$BENCH_AC_WRITE_MAX_MULTIPLIER" || ceiling_ok=1
      check_average_ceiling "ac_reads" "$READ_TESTS" \
        "$BENCH_AVG_MAX_MULTIPLIER" || ceiling_ok=1
      check_average_ceiling "ac_writes" "$WRITE_TESTS_AC" \
        "$BENCH_AC_WRITE_AVG_MAX_MULTIPLIER" || ceiling_ok=1
    fi
  fi

  if [ "$ceiling_ok" = "0" ]; then
    echo "All tests within ceilings."
  else
    echo ""
    echo "**FAILED**: One or more tests exceeded their ceiling."
    return 1
  fi
}

sysbench_print_wrapped_sections() {
  echo "### In-Memory"
  echo ""
  echo "#### Reads"
  echo ""
  run_section "mem_reads" "$READ_TESTS" ":memory:" ":memory:"
  echo ""
  echo "#### Writes"
  echo ""
  run_section "mem_writes" "$WRITE_TESTS" ":memory:" ":memory:"
  echo ""
  echo "### File-Backed"
  echo ""
  echo "#### Reads"
  echo ""
  run_section "file_reads" "$READ_TESTS" "$TMPDIR/bench_file" "$TMPDIR/bench_file"
  echo ""
  echo "#### Writes"
  echo ""
  run_section "file_writes" "$WRITE_TESTS" "$TMPDIR/bench_file" "$TMPDIR/bench_file"
}

sysbench_print_autocommit_sections() {
  echo "### File-Backed (autocommit)"
  echo ""
  echo "_Each statement runs as its own transaction — exposes per-commit_"
  echo "_fixed costs that the wrapped-in-BEGIN/COMMIT tests amortize away._"
  benchmark_autocommit_note
  echo ""
  echo "#### Reads"
  echo ""
  echo "_Reads have no commit cost; these are the same SQL files as the_"
  echo "_File-Backed Reads section, included here for symmetry and to_"
  echo "_catch any per-statement overhead doltlite pays on the read path._"
  echo ""
  SQLITE_BENCH_PRAGMAS="$SQLITE_AUTOCOMMIT_PRAGMAS" run_section "ac_reads" "$READ_TESTS" "$TMPDIR/bench_file" "$TMPDIR/bench_file"
  echo ""
  echo "#### Writes"
  echo ""
  SQLITE_BENCH_PRAGMAS="$SQLITE_AUTOCOMMIT_PRAGMAS" run_section "ac_writes" "$WRITE_TESTS_AC" "$TMPDIR/bench_file" "$TMPDIR/bench_file"
}

sysbench_run_suite() {
  local pk_shape="$1"
  local marker="$2"
  local title="$3"
  local intro="${4:-}"

  case "$BENCH_SECTION_MODE" in
    full|wrapped|autocommit) ;;
    *)
      echo "unknown BENCH_SECTION_MODE: $BENCH_SECTION_MODE" >&2
      return 2
      ;;
  esac

  TMPDIR=$(mktemp -d)
  cleanup() { rm -rf "$TMPDIR"; }
  trap cleanup EXIT

  sysbench_init_files

  READ_TESTS="$SYSBENCH_READ_TESTS"
  WRITE_TESTS="$SYSBENCH_WRITE_TESTS"
  WRITE_TESTS_AC="$SYSBENCH_WRITE_TESTS_AC"

  sysbench_generate_workloads "$pk_shape"

  if [ "$BENCH_SECTION_MODE" = "autocommit" ]; then
    echo "## ${title} (autocommit): $BENCH_CANDIDATE_LABEL vs $BENCH_BASELINE_LABEL"
  else
    echo "<!-- benchmark:${marker} -->"
    echo "## ${title}: $BENCH_CANDIDATE_LABEL vs $BENCH_BASELINE_LABEL"
  fi
  echo ""
  if [ -n "$intro" ]; then
    printf '%s\n' "$intro"
    benchmark_gate_note
    echo ""
  fi

  case "$BENCH_SECTION_MODE" in
    full)
      sysbench_print_wrapped_sections
      echo ""
      sysbench_print_autocommit_sections
      ;;
    wrapped)
      sysbench_print_wrapped_sections
      ;;
    autocommit)
      sysbench_print_autocommit_sections
      ;;
  esac

  echo ""
  echo "_${ROWS} rows, $(bench_runs_summary), workload-only timing via host monotonic clock when available._"

  benchmark_finish
}
