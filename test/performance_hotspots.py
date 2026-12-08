#!/usr/bin/env python3

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import random
import re
import shutil
import statistics
import subprocess
import sys
import tempfile


TEST_DIR = Path(__file__).resolve().parent
HOTSPOT_CORPUS_DIR = TEST_DIR / "performance-hotspot-corpus"
REGRESSION_CORPUS_DIR = TEST_DIR / "performance-regression-corpus"
SUITES = ("hotspots", "regressions", "all")
TRIAL_ORDERS = (
    ("baseline", "candidate", "stock"),
    ("candidate", "stock", "baseline"),
    ("stock", "baseline", "candidate"),
)
PAYLOAD_BYTES = 1024
TIMER = re.compile(r"Run Time: real ([0-9.]+) user [0-9.]+ sys [0-9.]+")
ADD_COLUMN_DEFAULT = 7
# The pending-map merge gap opens up with row count: 1.5x the stock update at
# 262k rows, 2.7x at 1M. The larger table gets a cache that still holds it.
INDEX_EDIT_ROWS = 1048576
INDEX_EDIT_CACHE_KIB = 131072
WIDE_ROWS = 8192
WIDE_CACHE_KIB = 4096
WIDE_THRASH_CACHE_KIB = 768
WIDE_CASES = (("scan_small", 4096, WIDE_CACHE_KIB),
              ("point_small", 4096, WIDE_CACHE_KIB),
              ("point_blob", 4096, WIDE_CACHE_KIB),
              ("scan_blob", 16384, WIDE_CACHE_KIB),
              ("point_blob", 16384, WIDE_CACHE_KIB),
              ("update_small", 16384, WIDE_CACHE_KIB),
              ("index_fetch_small", 16384, WIDE_CACHE_KIB),
              ("index_fetch_small", 16384, WIDE_THRASH_CACHE_KIB))
# Repetitions timed per run, sized from the fastest CI baselines to about
# 100 ms, so the gate's 10 ms floor is a tenth of the batch instead of most
# of a single run. Workloads near 50 ms or more, and the uncached reads that
# measure first touch, run once.
MIN_BATCH_US = 50000
BATCH = {"wide_p4096_scan_small": 200, "wide_p16384_index_fetch_small": 400,
         "wide_p4096_point_small": 50, "pending_index_probes_deleted": 24,
         "wide_thrash_p16384_index_fetch_small": 10,
         "wide_p16384_update_small": 8, "wide_p4096_point_blob": 5,
         "pending_update_memory": 5, "wide_p16384_scan_blob": 3,
         "wide_p16384_point_blob": 3}
WIDE_PAYLOADS = tuple(sorted({payload for _op, payload, _cache in WIDE_CASES}))
WIDE_LOOKUPS = 4096
WIDE_NAME = re.compile(r"wide_(?:thrash_)?p([0-9]+)_([a-z_]+)")
UNCACHED_ROWS = 65536
UNCACHED_PAYLOAD = 1024
UNCACHED_CACHE_KIB = 4096
UNCACHED_LOOKUPS = 16384
UNCACHED_ISSUE = 3408
BUCKET_ROWS = 65536
BUCKET_PAYLOAD = 256
BUCKET_CACHE_KIB = 65536
BUCKET_PROBES = 8192
PK_REWRITE_ISSUE = 3419
PENDING_EDITS_ISSUE = 3418
RETAINED_SECTIONS = (("pending_edits", "Pending Edit Map"),
                     ("narrow_rows", "Narrow Rows"),
                     ("zero_row_updates", "Zero Row Updates"),
                     ("small_cache", "Small Cache"),
                     ("index_row_fetches", "Index Row Fetches"),
                     ("planner_choices", "Planner Choices"),
                     ("in_transaction_mutations", "In Transaction with Mutations"),
                     ("bulk_writes", "Bulk Writes"),
                     ("after_deletes", "After Deletes"),
                     ("integer_keys", "Integer Keys"))
SECTIONS = (("queries", "Large Table Scans"),
            ("add_column", "Add Column With Default"),
            ("index_edits", "Large Index Edits"),
            ("wide_tradeoffs", "Wide Row Trade-offs"),
            ("uncached_reads", "Uncached Reads"),
            ("pk_rewrites", "Primary Key Index Rewrites"),
            *RETAINED_SECTIONS,
            ("retained", "Retained Findings"))


def section_of(name):
    if name.startswith("retained_"):
        workload = name.split("_", 2)[2]
        for category, _title in RETAINED_SECTIONS:
            if workload.startswith(category + "_"):
                return category
        return "retained"
    if name.startswith("add_column"):
        return "add_column"
    if name.startswith("index_edit"):
        return "index_edits"
    if WIDE_NAME.fullmatch(name):
        return "wide_tradeoffs"
    if name.startswith("uncached_"):
        return "uncached_reads"
    for prefix, section in (("pk_rewrite_", "pk_rewrites"),
                            ("pending_", "pending_edits")):
        if name.startswith(prefix):
            return section
    return "queries"


def run(command, **kwargs):
    result = subprocess.run(command, text=True, capture_output=True,
                            timeout=600, **kwargs)
    if result.returncode or result.stderr.strip():
        raise RuntimeError(f"{command[0]} failed ({result.returncode}):\n"
                           f"{result.stdout}\n{result.stderr}")
    return result.stdout


def sql(binary, db, statements):
    return run([str(binary), str(db)], input=".bail on\n" + statements + "\n")


def positive_us(seconds):
    value = float(seconds)
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"invalid timing: {seconds}")
    return max(1, round(value * 1_000_000))


def parse_session(output, workloads):
    lines = output.splitlines()
    times = {}
    for name, _query, expected in workloads:
        if isinstance(expected, str):
            expected = [expected]
        if not lines or lines.pop(0) != f"BEGIN {name}":
            raise ValueError(f"missing start marker for {name}: {output}")
        values = []
        measured = []
        while lines and lines[0] != f"END {name}":
            line = lines.pop(0)
            match = TIMER.fullmatch(line)
            if match:
                measured.append(positive_us(match[1]))
            else:
                values.append(line)
        if not lines or len(measured) != len(expected) or values != expected:
            raise ValueError(f"invalid timing or result for {name}: {output}")
        lines.pop(0)
        times[name] = sum(measured)
    if lines:
        raise ValueError(f"unexpected session output: {lines}")
    return times


def workloads(rows):
    scan = "SELECT sum(length(payload)),sum(id) FROM t NOT INDEXED;"
    expected = f"{rows * PAYLOAD_BYTES}|{rows * (rows + 1) // 2}"
    points = f"""WITH RECURSIVE c(i) AS (
      VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<10000
    ) SELECT sum((SELECT length(payload) FROM t
                  WHERE id=1+(c.i*2654435761)%{rows})) FROM c;"""
    return [("scan_first", scan, expected),
            ("scan_repeat", scan, expected),
            ("point_10000", points, str(10000 * PAYLOAD_BYTES)),
            ("scan_after_points", scan, expected)]


def measure_queries(binary, db, rows, cache_kib):
    return measure_cases(binary, db, workloads(rows), cache_kib)


def measure_cases(binary, db, cases, cache_kib):
    statements = [".headers off", ".mode list", ".output /dev/null",
                  "PRAGMA mmap_size=0;", ".output stdout",
                  f"PRAGMA cache_size=-{cache_kib};",
                  "SELECT name FROM sqlite_schema WHERE 0;"]
    for name, query, _expected in cases:
        statements.extend([f".print BEGIN {name}", ".timer on", query,
                           ".timer off", f".print END {name}"])
    return parse_session(sql(binary, db, "\n".join(statements)), cases)


def scan_setup(rows):
    statements = ["CREATE TABLE t(id INTEGER PRIMARY KEY, payload BLOB NOT NULL);"]
    for first in range(1, rows + 1, 4096):
        last = min(first + 4095, rows)
        statements.append(f"""WITH RECURSIVE c(i) AS (
          VALUES({first}) UNION ALL SELECT i+1 FROM c WHERE i<{last}
        ) INSERT INTO t SELECT i,randomblob({PAYLOAD_BYTES}) FROM c;""")
    return "\n".join(statements)


def prepare(binary, db, rows):
    sql(binary, db, scan_setup(rows))
    if db.stat().st_size < rows * PAYLOAD_BYTES:
        raise ValueError(f"fixture unexpectedly smaller than its payload: {db}")


def index_fixture(path, rows):
    customers = min(2048, rows)
    expected = [[0, 0, 0, 0, 0] for _ in range(customers)]
    rng = random.Random(20260916)
    with path.open("w") as output:
        output.write(".bail on\nCREATE TABLE orders("
                     "id INTEGER PRIMARY KEY, customer_id INTEGER NOT NULL, "
                     "amount_cents INTEGER NOT NULL, description TEXT NOT NULL);\n")
        for first in range(1, rows + 1, 1024):
            values = []
            for row_id in range(first, min(first + 1024, rows + 1)):
                customer = (row_id - 1) % customers
                amount = row_id * 37 % 100000
                description = rng.randbytes(PAYLOAD_BYTES // 2).hex()
                values.append(f"({row_id},{customer},{amount},'{description}')")
                totals = expected[customer]
                totals[0] += 1
                totals[1] += amount
                totals[2] += len(description)
                totals[3] += ord(description[0]) + ord(description[-1])
                totals[4] += row_id
            output.write("INSERT INTO orders VALUES\n" + ",\n".join(values) + ";\n")
        output.write("CREATE INDEX orders_customer ON orders(customer_id);\nANALYZE;\n")
    queries = index_queries(rows)
    results = ["|".join(str(expected[i * 137 % customers][field]) for field in (0, 1, 2, 3))
               for i in range(1000)]
    return [("index_scan_row_fetch", "\n".join(queries), results)]


def index_queries(rows):
    customers = min(2048, rows)
    columns = ("count(*),sum(amount_cents),sum(length(description)),"
               "sum(unicode(substr(description,1,1))+unicode(substr(description,-1,1)))")
    return [f"SELECT {columns} FROM orders WHERE customer_id={i * 137 % customers};"
            for i in range(1000)]


def prepare_index_queries(binary, db, fixture, rows, cases):
    with fixture.open() as source:
        output = run([str(binary), str(db)], stdin=source)
    if output.strip():
        raise ValueError(f"unexpected index fixture output: {output}")
    check = sql(binary, db, "SELECT count(*),sum(length(description)) FROM orders;\n"
                "PRAGMA integrity_check;")
    if check != f"{rows}|{rows * PAYLOAD_BYTES}\nok\n":
        raise ValueError(f"invalid index fixture: {check}")
    for name, query, _expected in cases:
        plan = sql(binary, db, "EXPLAIN QUERY PLAN " + query.splitlines()[0])
        if "SEARCH orders USING INDEX orders_customer (customer_id=?)" not in plan:
            raise ValueError(f"unexpected {name} plan: {plan}")


def measure_index_queries(binary, db, cases, cache_kib):
    measured = {}
    for case in cases:
        measured.update(measure_cases(binary, db, [case], cache_kib))
    return measured


def add_column_fixture(binary, db, rows):
    """A plain table the ALTER can run against. Stock records a non-NULL
    default in the schema; doltlite writes it into every row, so the cost
    scales with the table and the fixture only needs to be big enough for
    that to show."""
    sql(binary, db, f"""CREATE TABLE ac(id INTEGER PRIMARY KEY, k INTEGER NOT NULL,
                                  s TEXT NOT NULL, d REAL NOT NULL);
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<{rows})
INSERT INTO ac SELECT i,(i*7919)%1000,'str_'||((i*31)%50000),i*0.5 FROM c;""")
    check = sql(binary, db, "SELECT count(*) FROM ac;")
    if check != f"{rows}\n":
        raise ValueError(f"invalid add-column fixture: {check}")


def measure_add_column(binary, fixture, work, rows, cache_kib):
    """ALTER mutates the table, so every trial starts from a fresh copy. The
    verification query runs after the timer stops so only the ALTER counts."""
    for stale in (work, work.with_name(work.stem + ".db-lock")):
        if stale.exists():
            stale.unlink()
    shutil.copy(fixture, work)
    # Flush the freshly copied fixture before timing ALTER so the timed
    # autocommit fsync does not absorb dirty pages from shutil.copy.
    with work.open("rb+") as copied:
        os.fsync(copied.fileno())
    name = "add_column_default"
    expected = f"{rows}|{rows * ADD_COLUMN_DEFAULT}"
    statements = [".headers off", ".mode list", ".output /dev/null",
                  "PRAGMA mmap_size=0;", ".output stdout",
                  f"PRAGMA cache_size=-{cache_kib};",
                  "SELECT name FROM sqlite_schema WHERE 0;",
                  f".print BEGIN {name}", ".timer on",
                  f"ALTER TABLE ac ADD COLUMN z INTEGER NOT NULL DEFAULT {ADD_COLUMN_DEFAULT};",
                  ".timer off", "SELECT count(*),sum(z) FROM ac;", f".print END {name}"]
    return parse_session(sql(binary, work, "\n".join(statements)),
                         [(name, None, expected)])


def index_edit_setup(rows):
    return f"""CREATE TABLE ie(id INTEGER PRIMARY KEY, k INTEGER NOT NULL, s TEXT NOT NULL);
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<{rows})
INSERT INTO ie SELECT i,(i*7919)%1000,'s'||i FROM c;
CREATE INDEX ie_k ON ie(k);
ANALYZE;"""


def index_edit_fixture(binary, db, rows):
    sql(binary, db, index_edit_setup(rows))
    check = sql(binary, db, "SELECT count(*) FROM ie;")
    if check != f"{rows}\n":
        raise ValueError(f"invalid index-edit fixture: {check}")
    return {"index_edit_update": str(rows // 2)}


def measure_index_edits(binary, fixture, work, cache_kib, expected):
    """Half the indexed values move inside one transaction. Each trial starts
    from a fresh copy and rolls back, so the fixture is never consumed."""
    for stale in (work, work.with_name(work.stem + ".db-lock")):
        if stale.exists():
            stale.unlink()
    shutil.copy(fixture, work)
    cases = [("index_edit_update", None, expected["index_edit_update"])]
    statements = [".headers off", ".mode list", ".output /dev/null",
                  "PRAGMA mmap_size=0;",
                  f"PRAGMA cache_size=-{cache_kib};",
                  "SELECT count(*) FROM ie WHERE id>0;",
                  "SELECT count(*) FROM ie INDEXED BY ie_k WHERE k>=0;",
                  ".output stdout",
                  "SELECT name FROM sqlite_schema WHERE 0;",
                  "BEGIN;",
                  ".print BEGIN index_edit_update", ".timer on",
                  "UPDATE ie SET k=k+1 WHERE id%2=0;",
                  ".timer off", "SELECT changes();", ".print END index_edit_update",
                  "ROLLBACK;"]
    return parse_session(sql(binary, work, "\n".join(statements)), cases)


def wide_setup(rows=WIDE_ROWS, payloads=WIDE_PAYLOADS):
    statements = []
    for payload in payloads:
        statements.append(f"""CREATE TABLE w{payload}(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL,
  v INTEGER NOT NULL, k INTEGER NOT NULL, payload BLOB NOT NULL);
BEGIN;
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<{rows})
INSERT INTO w{payload} SELECT i,i%64,(i*7919)%100000,i*3,
  CAST(printf('%0{payload}d',i) AS BLOB) FROM c;
COMMIT;
CREATE INDEX w{payload}_gv ON w{payload}(grp,v);""")
    return "\n".join(statements) + "\nANALYZE;\n"


def wide_workloads(payload, rows=WIDE_ROWS, lookups=WIDE_LOOKUPS):
    """Each operation touches either only the small columns or the blob, so
    the section shows what wide rows cost reads that never need the blob
    against reads that do, across payload sizes on both sides of the
    wide-leaf threshold."""
    table = f"w{payload}"
    ids = [1 + (i * 2654435761) % rows for i in range(1, lookups + 1)]
    v = {i: (i * 7919) % 100000 for i in range(1, rows + 1)}
    ordered = sorted(range(1, rows + 1), key=lambda i: (i % 64, v[i]))
    ranks, seen = {}, {}
    for i in ordered:
        seen[i % 64] = ranks[i] = seen.get(i % 64, 0) + 1
    points = (f"WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c "
              f"WHERE i<{lookups}) SELECT sum((SELECT {{}} FROM {table} "
              f"WHERE id=1+(c.i*2654435761)%{rows})) FROM c;")
    tail = "CAST(substr(payload,-3) AS INTEGER)"
    return [
        ("scan_small", f"SELECT sum(v) FROM {table} NOT INDEXED;", str(sum(v.values()))),
        ("scan_blob", f"SELECT sum({tail}) FROM {table} NOT INDEXED;",
         str(sum(i % 1000 for i in range(1, rows + 1)))),
        ("point_small", points.format("v"), str(sum(v[i] for i in ids))),
        ("point_blob", points.format(tail), str(sum(i % 1000 for i in ids))),
        ("index_fetch_small", f"SELECT sum(k) FROM (SELECT k FROM {table} INDEXED BY "
         f"{table}_gv ORDER BY grp,v LIMIT {rows // 4});",
         str(sum(i * 3 for i in ordered[:rows // 4]))),
        ("window_small", f"SELECT sum(r*v) FROM (SELECT v,row_number() OVER "
         f"(PARTITION BY grp ORDER BY v) r FROM {table} NOT INDEXED);",
         str(sum(ranks[i] * v[i] for i in range(1, rows + 1)))),
        ("update_small", f"UPDATE {table} SET v=v+1 WHERE id%8=0;", str(rows // 8)),
    ]


def wide_fixture(binary, db):
    sql(binary, db, wide_setup())
    check = sql(binary, db, "\n".join(
        f"SELECT count(*),sum(length(payload)) FROM w{p};" for p in WIDE_PAYLOADS))
    expected = "".join(f"{WIDE_ROWS}|{WIDE_ROWS * p}\n" for p in WIDE_PAYLOADS)
    if check != expected:
        raise ValueError(f"invalid wide-row fixture: {check}")


def wide_name(op, payload, cache_kib):
    thrash = "thrash_" if cache_kib != WIDE_CACHE_KIB else ""
    return f"wide_{thrash}p{payload}_{op}"


def measure_warm_statement(binary, db, name, query, expected, cache_kib):
    """A fresh connection, warmed by an untimed run of the same statement, so
    the timing is the steady state of that access pattern alone. Writes run
    and roll back inside a transaction."""
    write = query.lstrip().upper().startswith("UPDATE")
    batch = BATCH.get(name, 1)
    timed = [*(["BEGIN;"] if write else []), ".timer on", query, ".timer off",
             *(["SELECT changes();", "ROLLBACK;"] if write else [])]
    statements = [".headers off", ".mode list", ".output /dev/null",
                  "PRAGMA mmap_size=0;", f"PRAGMA cache_size=-{cache_kib};",
                  *(["BEGIN;", query, "ROLLBACK;"] if write else [query]),
                  ".output stdout", "SELECT name FROM sqlite_schema WHERE 0;",
                  f".print BEGIN {name}", *timed * batch, f".print END {name}"]
    return parse_session(sql(binary, db, "\n".join(statements)),
                         [(name, None, [expected] * batch)])


def measure_wide(binary, db):
    """The thrash case shrinks the cache until the compacted rows no longer
    fit, so every run reads each leaf again."""
    measured = {}
    for op, payload, cache_kib in WIDE_CASES:
        query, expected = {o: (q, e) for o, q, e in wide_workloads(payload)}[op]
        measured.update(measure_warm_statement(
            binary, db, wide_name(op, payload, cache_kib), query, expected, cache_kib))
    return measured


def uncached_setup(rows=UNCACHED_ROWS, payload=UNCACHED_PAYLOAD):
    return f"""CREATE TABLE uc(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL,
  v INTEGER NOT NULL, k INTEGER NOT NULL, payload BLOB NOT NULL);
BEGIN;
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<{rows})
INSERT INTO uc SELECT i,i%256,(i*7919)%100000,i*3,
  CAST(printf('%0{payload}d',i) AS BLOB) FROM c;
COMMIT;
CREATE INDEX uc_g ON uc(grp);
ANALYZE;
"""


def uncached_workloads(rows=UNCACHED_ROWS, lookups=UNCACHED_LOOKUPS):
    """A table many times the node cache, so each access pattern reads and
    verifies chunks from disk on every run while SQLite reads the same pages
    from the OS cache."""
    v = {i: (i * 7919) % 100000 for i in range(1, rows + 1)}
    ids = [1 + (i * 2654435761) % rows for i in range(1, lookups + 1)]
    fetched = [i for i in range(1, rows + 1) if i % 256 < 128]
    return [
        ("uncached_scan_small", "SELECT sum(v) FROM uc NOT INDEXED;", str(sum(v.values()))),
        ("uncached_scan_payload",
         "SELECT sum(CAST(substr(payload,-3) AS INTEGER)) FROM uc NOT INDEXED;",
         str(sum(i % 1000 for i in range(1, rows + 1)))),
        ("uncached_point_lookups",
         f"WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<{lookups})"
         f" SELECT sum((SELECT v FROM uc WHERE id=1+(c.i*2654435761)%{rows})) FROM c;",
         str(sum(v[i] for i in ids))),
        ("uncached_index_fetch",
         "SELECT sum(k) FROM uc INDEXED BY uc_g WHERE grp<128;",
         str(sum(i * 3 for i in fetched))),
        ("uncached_update", "UPDATE uc SET v=v+1 WHERE id%256=0;", str(rows // 256)),
    ]


def uncached_fixture(binary, db):
    sql(binary, db, uncached_setup())
    check = sql(binary, db, "SELECT count(*),sum(length(payload)) FROM uc;")
    if check != f"{UNCACHED_ROWS}|{UNCACHED_ROWS * UNCACHED_PAYLOAD}\n":
        raise ValueError(f"invalid uncached-read fixture: {check}")


def measure_uncached(binary, db):
    measured = {}
    for name, query, expected in uncached_workloads():
        measured.update(measure_warm_statement(
            binary, db, name, query, expected, UNCACHED_CACHE_KIB))
    return measured
BUCKET_NOTES = {
    "pk_rewrites": (PK_REWRITE_ISSUE,
                    "Secondary index entries carry the primary key, so changing a non-integer "
                    "key rewrites every index entry of the row, while SQLite's indexes point at "
                    "an unchanged rowid; the no-index and integer-key cases are the controls"),
    "pending_edits": (PENDING_EDITS_ISSUE,
                      "Uncommitted edits live in a sorted pending map: writes pay to fill it, and "
                      "reads in the transaction merge it with the tree and skip its deletes"),
}


def bucket_setup(key, indexes, rows=BUCKET_ROWS, payload=BUCKET_PAYLOAD):
    if key == "composite":
        table = ("CREATE TABLE t(id TEXT NOT NULL, grp INTEGER NOT NULL, v INTEGER NOT NULL,\n"
                 "  k INTEGER NOT NULL, payload BLOB NOT NULL, PRIMARY KEY(id, grp));")
        value = "printf('%016x',i)"
    elif key == "text":
        table = ("CREATE TABLE t(id TEXT PRIMARY KEY, grp INTEGER NOT NULL, v INTEGER NOT NULL,\n"
                 "  k INTEGER NOT NULL, payload BLOB NOT NULL);")
        value = "printf('%016x',i)"
    elif key == "integer":
        table = ("CREATE TABLE t(id INTEGER PRIMARY KEY, grp INTEGER NOT NULL, v INTEGER NOT NULL,\n"
                 "  k INTEGER NOT NULL, payload BLOB NOT NULL);")
        value = "i"
    else:
        raise ValueError(f"unknown bucket key: {key}")
    create = {"none": "",
              "three": "CREATE INDEX t_g ON t(grp); CREATE INDEX t_gv ON t(grp,v); "
                       "CREATE INDEX t_k ON t(k);"}[indexes]
    return f"""{table}
BEGIN;
WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<{rows})
INSERT INTO t SELECT {value},i%256,(i*7919)%100000,i*3,
  CAST(printf('%0{payload}d',i) AS BLOB) FROM c;
COMMIT;
{create}
ANALYZE;
"""


def bucket_workloads(rows=BUCKET_ROWS, probes=BUCKET_PROBES, suite="all"):
    """Each case isolates one cause against stock: primary-key index rewrites
    (hotspots) and pending-edit-map regression guards (regressions). Every case is
    (name, storage, key, indexes, cache KiB, untimed prepare, query, expected)."""
    if suite not in SUITES:
        raise ValueError(f"unknown suite: {suite}")
    probe = (f"WITH RECURSIVE c(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM c WHERE i<{probes}) "
             f"SELECT count(*),coalesce(sum((SELECT v FROM t WHERE k=24*c.i)),0) FROM c;")
    text_key = f"UPDATE t SET id=printf('%016x',k/3+{rows});"
    hotspot_cases = [
        ("pk_rewrite_text_no_indexes", "file", "text", "none", BUCKET_CACHE_KIB, "",
         text_key, str(rows)),
        ("pk_rewrite_text_three_indexes", "file", "text", "three", BUCKET_CACHE_KIB, "",
         text_key, str(rows)),
        ("pk_rewrite_integer_three_indexes", "file", "integer", "three", BUCKET_CACHE_KIB, "",
         f"UPDATE t SET id=id+{rows};", str(rows)),
        ("pk_rewrite_composite_three_indexes", "file", "composite", "three", BUCKET_CACHE_KIB, "",
         text_key, str(rows)),
    ]
    regression_cases = [
        ("pending_update_memory", "memory", "integer", "none", BUCKET_CACHE_KIB, "",
         "UPDATE t SET v=v+1;", str(rows)),
        ("pending_index_probes_deleted", "file", "integer", "three", BUCKET_CACHE_KIB,
         "DELETE FROM t WHERE id%8=0;", probe, f"{probes}|0"),
    ]
    if suite == "hotspots":
        return hotspot_cases
    if suite == "regressions":
        return regression_cases
    return hotspot_cases + regression_cases


def bucket_fixture_names(suite="all"):
    return sorted({(key, indexes) for _n, storage, key, indexes, *_rest in bucket_workloads(suite=suite)
                   if storage == "file"})


def bucket_fixture(binary, db, key, indexes):
    sql(binary, db, bucket_setup(key, indexes))
    check = sql(binary, db, "SELECT count(*),sum(length(payload)) FROM t;")
    if check != f"{BUCKET_ROWS}|{BUCKET_ROWS * BUCKET_PAYLOAD}\n":
        raise ValueError(f"invalid bucket fixture: {check}")


def measure_bucket(binary, databases, suite="all"):
    """A fresh connection per case. An in-memory case loads its table in the
    same session, under the case's cache size. An untimed run of the prepare
    and the query warms the cache; the timed run repeats both inside a
    transaction that rolls back, and only the query is timed."""
    measured = {}
    for name, storage, key, indexes, cache_kib, prepare, query, expected in bucket_workloads(suite=suite):
        write = query.lstrip().upper().startswith("UPDATE")
        memory = storage == "memory"
        batch = BATCH.get(name, 1)
        timed = ["BEGIN;", ".output /dev/null", prepare, ".output stdout",
                 ".timer on", query, ".timer off",
                 *(["SELECT changes();"] if write else []), "ROLLBACK;"]
        statements = [".headers off", ".mode list", ".output /dev/null",
                      "PRAGMA mmap_size=0;", f"PRAGMA cache_size=-{cache_kib};",
                      *([bucket_setup(key, indexes)] if memory else []),
                      "BEGIN;", prepare, query, "ROLLBACK;", ".output stdout",
                      f".print BEGIN {name}", *timed * batch, f".print END {name}"]
        db = ":memory:" if memory else databases[(key, indexes)]
        measured.update(parse_session(sql(binary, db, "\n".join(statements)),
                                      [(name, None, [expected] * batch)]))
    return measured


def prepare_retained(binaries, root, corpus=None):
    if corpus is None:
        directories = (HOTSPOT_CORPUS_DIR,)
    elif isinstance(corpus, (str, Path)):
        directories = (Path(corpus),)
    else:
        directories = tuple(Path(directory) for directory in corpus)
    paths = [path for directory in directories if directory.is_dir()
             for path in sorted(directory.glob('*.json'))]
    if not paths:
        return []
    from performance_hotspot_fuzzer import Profile, prologue
    retained = []
    names = set()
    fixtures = {}
    for path in paths:
        bundle = json.loads(path.read_text())
        if (type(bundle['issue']) is not int or bundle['issue'] <= 0
                or not re.fullmatch(r'[0-9a-f]{24}', bundle['fingerprint'])
                or type(bundle['repeats']) is not int or not 1 <= bundle['repeats'] <= 1024):
            raise ValueError(f'invalid retained hotspot: {path}')
        category = bundle.get('category', 'retained')
        if category != 'retained' and category not in dict(RETAINED_SECTIONS):
            raise ValueError(f'invalid retained hotspot category: {path}')
        suffix = bundle['fingerprint']
        if category != 'retained':
            if not re.fullmatch(r'[a-z][a-z0-9_]*', bundle['case']['name']):
                raise ValueError(f'invalid retained hotspot name: {path}')
            suffix = f"{category}_{bundle['case']['name']}"
        name = f"retained_{bundle['issue']}_{suffix}_x{bundle['repeats']}"
        if name in names:
            raise ValueError(f'duplicate retained hotspot: {name}')
        names.add(name)
        profile = Profile(**bundle['profile'])
        setup = prologue(profile.cache_kib)+bundle['setup_sql']
        fixture = hashlib.sha256((str(profile.memory)+setup).encode()).hexdigest()
        if fixture not in fixtures:
            databases = {arm: ':memory:' if profile.memory else root / f'{arm}-retained-{fixture}.db' for arm in binaries}
            for arm, binary in binaries.items():
                if not profile.memory:
                    sql(binary, databases[arm], setup)
            fixtures[fixture] = databases
        databases = fixtures[fixture]
        retained.append((name, bundle, databases))
    return retained


def measure_retained(binary, arm, retained):
    from performance_hotspot_fuzzer import Case, Profile, parse_measurement, session_sql
    measured = {}
    for name, bundle, databases in retained:
        repeats = bundle['repeats']
        output = sql(binary, databases[arm], session_sql(Profile(**bundle['profile']), Case(**bundle['case']), repeats, bundle['setup_sql']))
        result = parse_measurement(output, repeats)
        if result['result'] != bundle['expected']:
            raise ValueError(f'{name}: retained hotspot result mismatch')
        measured[name] = max(1, round(result['ms']*1000))
    return measured


def write_results(samples, result_path, sample_path, suite="hotspots"):
    names = list(samples["candidate"][0])
    medians = {arm: {name: statistics.median(sample[name] for sample in runs)
                     for name in runs[0]} for arm, runs in samples.items()}
    result_path.parent.mkdir(parents=True, exist_ok=True)
    sample_path.parent.mkdir(parents=True, exist_ok=True)
    with result_path.open("w") as output, sample_path.open("w") as raw:
        raw.write("section\ttest\trun\tbaseline_us\tcandidate_us\tstock_us\n")
        for name in names:
            section = section_of(name)
            output.write(f"{section}\t{name}\t{medians['baseline'][name]:.0f}\t"
                         f"{medians['candidate'][name]:.0f}\n")
            for i, candidate in enumerate(samples["candidate"]):
                stock = samples["stock"][i][name]
                raw.write(f"{section}\t{name}\t{i+1}\t"
                          f"{samples['baseline'][i][name]}\t{candidate[name]}\t{stock}\n")
    if suite == "regressions":
        print("## Performance regressions")
        print("\nPR-base gates: 1.25× per workload and 1.15× per section/suite, "
              "with a 10 ms minimum regression and confirmation across three attempts. "
              "Non-Sysbench regression guards; stock ratios are reported for reference.")
    else:
        print("## Performance hotspots")
        print("\nPR-base gates: 1.25× per workload and 1.15× per section/suite, "
              "with a 10 ms minimum regression and confirmation across three attempts. "
              "Stock ratios expose standing gaps and are reported separately.")
    if any(name.startswith("retained_") for name in names):
        print("\nRetained workloads report fixed batches; xN in a workload name is the number of repetitions.")
    if any(BATCH.get(name, 1) > 1 for name in names):
        print("\nA workload marked ×N times N repetitions as one batch, each after the same "
              "untimed warm-up, so small workloads clear the 10 ms floor; its ms are the batch total.")
    short = [name for name in names if section_of(name) != "uncached_reads"
             and medians["baseline"][name] < MIN_BATCH_US]
    if short:
        print(f"\n**Batch too small:** {', '.join(f'`{name}`' for name in short)} took under "
              f"{MIN_BATCH_US // 1000} ms on the PR base, so the 10 ms floor hides most of a "
              "regression; raise its entry in `BATCH`.")
    for section, title in SECTIONS:
        section_names = [name for name in names if section_of(name) == section]
        if not section_names:
            continue
        print(f"\n### {title}")
        if section == 'in_transaction_mutations':
            print("\nEach timed statement follows an untimed mutation in the same transaction; rollback is untimed.")
        elif section == 'add_column':
            print("\n[#3233](https://github.com/dolthub/doltlite/issues/3233): deferred to the storage-format upgrade.")
        elif section == 'uncached_reads':
            print(f"\n{UNCACHED_ROWS:,} rows with {UNCACHED_PAYLOAD} B payloads, about "
                  f"{UNCACHED_ROWS * (UNCACHED_PAYLOAD + 64) // (1 << 20)} MB, under a "
                  f"{UNCACHED_CACHE_KIB // 1024} MiB cache: every chunk read is verified "
                  "against its BLAKE3 content address, while SQLite reads the same pages "
                  "from the OS cache ("
                  f"[#{UNCACHED_ISSUE}](https://github.com/dolthub/doltlite/issues/{UNCACHED_ISSUE})). "
                  "Stock is SQLite.")
        elif section in BUCKET_NOTES:
            issue, note = BUCKET_NOTES[section]
            print(f"\n{note} ([#{issue}](https://github.com/dolthub/doltlite/issues/{issue})). "
                  f"Fixed workloads use {BUCKET_ROWS:,} rows with {BUCKET_PAYLOAD} B payloads; "
                  "retained workloads use the parameters in their linked issues. Each timed "
                  "statement runs in a transaction that rolls back. Stock is SQLite.")
        elif section == 'wide_tradeoffs':
            print("\nWide values are read from disk whenever they are fetched until they move "
                  "out of band: [#3325](https://github.com/dolthub/doltlite/issues/3325). "
                  f"{WIDE_ROWS:,} rows per table, {WIDE_CACHE_KIB // 1024} MiB cache "
                  f"({WIDE_THRASH_CACHE_KIB} KiB for `wide_thrash_*`). "
                  "`*_small` reads only the small columns; `*_blob` reads the payload. "
                  "Stock is SQLite.")
        print("\n| Workload | PR base ms | Candidate ms | Candidate/base | Stock ms | Candidate/stock |")
        print("|---|---:|---:|---:|---:|---:|")
        for name in section_names:
            base, candidate = medians["baseline"][name], medians["candidate"][name]
            stock = medians["stock"][name]
            label = f"{name} ×{BATCH[name]}" if BATCH.get(name, 1) > 1 else name
            if name.startswith('retained_'):
                issue, description = name.split('_', 2)[1:]
                category = section_of(name)
                if category != 'retained':
                    description = description[len(category)+1:]
                label = f'[{description}](https://github.com/dolthub/doltlite/issues/{issue})'
            print(f"| {label} | {base/1000:.3f} | {candidate/1000:.3f} | "
                  f"{candidate/base:.2f}× | {stock/1000:.3f} | {candidate/stock:.2f}× |")


def corpus_for_suite(suite):
    if suite == "hotspots":
        return HOTSPOT_CORPUS_DIR
    if suite == "regressions":
        return REGRESSION_CORPUS_DIR
    if suite == "all":
        return (HOTSPOT_CORPUS_DIR, REGRESSION_CORPUS_DIR)
    raise ValueError(f"unknown suite: {suite}")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Measure engine hotspots and regressions separately from sysbench")
    for arm in ("baseline", "candidate", "stock"):
        parser.add_argument(f"--{arm}", required=True, type=Path)
    parser.add_argument("--suite", choices=SUITES, default="hotspots")
    parser.add_argument("--rows", type=int, default=262144)
    parser.add_argument("--cache-kib", type=int, default=65536)
    parser.add_argument("--runs", type=int, default=5)
    args = parser.parse_args(argv)
    if args.runs < 1 or args.cache_kib < 1 or args.rows < 1:
        parser.error("require positive rows, runs, and cache")
    binaries = {arm: getattr(args, arm).resolve() for arm in ("baseline", "candidate", "stock")}
    run(["bash", str(TEST_DIR / "assert_stock_reference.sh"),
         str(binaries["stock"]), str(binaries["candidate"])])
    include_hotspots = args.suite in ("hotspots", "all")
    label = "Regressions" if args.suite == "regressions" else "Hotspots"
    stem = "regressions" if args.suite == "regressions" else "hotspots"
    samples = {arm: [] for arm in binaries}
    with tempfile.TemporaryDirectory(prefix=f"doltlite-{stem}-") as directory:
        root = Path(directory)
        add_column_databases = {arm: root / f"{arm}-add-column.db" for arm in binaries}
        wide_databases = {arm: root / f"{arm}-wide.db" for arm in binaries}
        uncached_databases = {arm: root / f"{arm}-uncached.db" for arm in binaries}
        bucket_databases = {arm: {fixture: root / f"{arm}-bucket-{'-'.join(fixture)}.db"
                                  for fixture in bucket_fixture_names(args.suite)} for arm in binaries}
        for arm, binary in binaries.items():
            print(f"Preparing {arm} {stem} fixture", file=sys.stderr, flush=True)
            if include_hotspots:
                add_column_fixture(binary, add_column_databases[arm], args.rows)
                wide_fixture(binary, wide_databases[arm])
                uncached_fixture(binary, uncached_databases[arm])
            for fixture, db in bucket_databases[arm].items():
                bucket_fixture(binary, db, *fixture)
        retained = prepare_retained(binaries, root, corpus_for_suite(args.suite))
        for trial in range(args.runs):
            order = TRIAL_ORDERS[trial % len(TRIAL_ORDERS)]
            for arm in order:
                print(f"{label} trial {trial+1}/{args.runs}: {arm}", file=sys.stderr, flush=True)
                measured = {}
                if include_hotspots:
                    measured.update(measure_add_column(binaries[arm], add_column_databases[arm],
                                                       root / f"{arm}-add-column-run.db",
                                                       args.rows, args.cache_kib))
                    measured.update(measure_wide(binaries[arm], wide_databases[arm]))
                    measured.update(measure_uncached(binaries[arm], uncached_databases[arm]))
                measured.update(measure_bucket(binaries[arm], bucket_databases[arm], suite=args.suite))
                measured.update(measure_retained(binaries[arm], arm, retained))
                samples[arm].append(measured)
        write_results(samples,
                      Path(os.environ.get("BENCH_RESULTS_OUTPUT", f"{stem}.tsv")),
                      Path(os.environ.get("BENCH_SAMPLES_OUTPUT", f"{stem}-samples.tsv")),
                      suite=args.suite)


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
        sys.exit(str(exc))
