#!/usr/bin/env bash
set -euo pipefail
DOLTLITE="${1:-build/doltlite}"
SQLITE3="${2:-build/sqlite3}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
bash "$SCRIPT_DIR/assert_stock_reference.sh" "$SQLITE3" "$DOLTLITE"
python3 - "$DOLTLITE" "$SQLITE3" <<'PY'
import pathlib
import queue
import subprocess
import sys
import tempfile
import threading

candidate, stock = sys.argv[1:]
passed = failed = 0
for reader_name, executable in (("stock", stock), ("doltlite", candidate)):
    for mode in ("readonly", "uri", "shared"):
        for journal in ("delete", "wal"):
            name = f"{reader_name}/{mode}/{journal}"
            with tempfile.TemporaryDirectory() as tmp:
                path = pathlib.Path(tmp) / "empty.db"
                path.touch()
                filename = str(path)
                if mode != "readonly":
                    filename = f"file:{path.as_posix()}?mode=ro"
                    if mode == "shared":
                        filename += "&cache=shared"
                reader = subprocess.Popen(
                    [executable, "-batch", "-readonly", filename],
                    stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT, text=True,
                )
                lines = queue.Queue()

                def collect():
                    for line in reader.stdout:
                        lines.put(line.rstrip("\r\n"))
                    lines.put(None)

                thread = threading.Thread(target=collect, daemon=True)
                thread.start()
                try:
                    reader.stdin.write("SELECT count(*) FROM sqlite_schema;\n")
                    reader.stdin.flush()
                    initial = lines.get(timeout=20)
                    if initial != "0":
                        raise AssertionError(f"empty schema: {initial!r}")
                    subprocess.run(
                        [stock, str(path), f"PRAGMA journal_mode={journal};"
                         "CREATE TABLE s(x); INSERT INTO s VALUES(42);"],
                        check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                        text=True, timeout=20,
                    )
                    reader.stdin.write("SELECT x FROM s;\n")
                    reader.stdin.flush()
                    observed = lines.get(timeout=20)
                    if observed != "42":
                        raise AssertionError(f"committed row: {observed!r}")
                    reader.stdin.close()
                    if reader.wait(timeout=20) != 0:
                        raise AssertionError("reader exited unsuccessfully")
                    thread.join(timeout=20)
                    passed += 1
                except Exception as error:
                    print(f"FAIL: {name}: {error}")
                    failed += 1
                finally:
                    if reader.poll() is None:
                        reader.kill()
                        reader.wait()
                    thread.join(timeout=20)
                    if not reader.stdin.closed:
                        reader.stdin.close()
                    reader.stdout.close()

# Oracle parity checks for literal DEFAULT values (UTF-8 & UTF-16, ALTER TABLE),
# :memory: vs file-backed read-only commit paths, and multi-statement exec with
# NULL/text columns and schema reprepare.
default_and_exec_cases = [
    (
        "defaults_utf8_and_alter",
        ":memory:",
        """
        CREATE TABLE t(
          id INTEGER PRIMARY KEY,
          s_empty TEXT DEFAULT '',
          s_lit TEXT DEFAULT 'abc',
          s_num_as_int INTEGER DEFAULT '42',
          s_empty_as_int INTEGER DEFAULT '',
          i_zero INTEGER DEFAULT 0,
          i_neg INTEGER DEFAULT -1,
          r_pos REAL DEFAULT 1.5,
          r_neg REAL DEFAULT -2.5,
          e_expr INTEGER DEFAULT (1+2)
        );
        INSERT INTO t(id) VALUES(1);
        ALTER TABLE t ADD COLUMN a_empty TEXT DEFAULT '';
        ALTER TABLE t ADD COLUMN a_lit TEXT DEFAULT 'xyz';
        ALTER TABLE t ADD COLUMN a_float REAL DEFAULT 3.25;
        ALTER TABLE t ADD COLUMN a_neg INTEGER DEFAULT -9223372036854775808;
        INSERT INTO t(id) VALUES(2);
        SELECT id, typeof(s_empty), s_empty, typeof(s_lit), s_lit,
               typeof(s_num_as_int), s_num_as_int,
               typeof(s_empty_as_int), s_empty_as_int,
               typeof(i_zero), i_zero, typeof(i_neg), i_neg,
               typeof(r_pos), r_pos, typeof(r_neg), r_neg,
               typeof(e_expr), e_expr,
               typeof(a_empty), a_empty, typeof(a_lit), a_lit,
               typeof(a_float), a_float, typeof(a_neg), a_neg
          FROM t ORDER BY id;
        """,
    ),
    (
        "defaults_utf16",
        ":memory:",
        """
        PRAGMA encoding='UTF-16';
        CREATE TABLE t(id INTEGER PRIMARY KEY, a TEXT DEFAULT '', b TEXT DEFAULT 'hello', c REAL DEFAULT 1.5);
        INSERT INTO t(id) VALUES(1);
        ALTER TABLE t ADD COLUMN d TEXT DEFAULT '';
        ALTER TABLE t ADD COLUMN e TEXT DEFAULT 'world';
        SELECT id, typeof(a), length(a), typeof(b), b, typeof(c), c, typeof(d), length(d), typeof(e), e FROM t;
        """,
    ),
    (
        "exec_nulls_and_memdb_uri",
        "file::memory:?cache=shared",
        """
        -- leading comment
        CREATE TABLE m(id INTEGER PRIMARY KEY, v TEXT DEFAULT '');
        INSERT INTO m VALUES(1, NULL), (2, ''), (3, 'ok');
        SELECT id, v, typeof(v) FROM m ORDER BY id;
        BEGIN;
        SELECT count(*) FROM m;
        COMMIT;
        """,
    ),
]

for case_name, db_arg, sql in default_and_exec_cases:
    try:
        out_stock = subprocess.run(
            [stock, "-batch", db_arg],
            input=sql, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, timeout=20,
        ).stdout
        out_cand = subprocess.run(
            [candidate, "-batch", db_arg],
            input=sql, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, timeout=20,
        ).stdout
        if out_stock != out_cand:
            raise AssertionError(f"mismatch:\nstock={out_stock!r}\ncand={out_cand!r}")
        passed += 1
    except Exception as error:
        print(f"FAIL: {case_name}: {error}")
        failed += 1

with tempfile.TemporaryDirectory() as tmp:
    try:
        p_stock = pathlib.Path(tmp) / "stock_ro.db"
        p_cand = pathlib.Path(tmp) / "cand_ro.db"
        sql_file = """
        CREATE TABLE f(id INTEGER PRIMARY KEY, c TEXT DEFAULT '', k INTEGER DEFAULT 0);
        INSERT INTO f(id) VALUES(1), (2), (3);
        SELECT id, typeof(c), length(c), k FROM f ORDER BY id;
        SELECT c FROM f WHERE id=2;
        """
        o_stock = subprocess.run(
            [stock, "-batch", str(p_stock)],
            input=sql_file, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, timeout=20,
        ).stdout
        o_cand = subprocess.run(
            [candidate, "-batch", str(p_cand)],
            input=sql_file, check=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            text=True, timeout=20,
        ).stdout
        if o_stock != o_cand:
            raise AssertionError(f"file mismatch:\nstock={o_stock!r}\ncand={o_cand!r}")
        passed += 1
    except Exception as error:
        print(f"FAIL: file_defaults_and_readonly_halt: {error}")
        failed += 1

print(f"Results: {passed} passed, {failed} failed")
print("__SUITE_COMPLETE__")
sys.exit(bool(failed))
PY
