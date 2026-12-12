#!/usr/bin/env python3
"""Regenerate tracked seed databases in test/fuzz-corpus/dbfuzz2/.

Builds compact DoltLite chunk-store seed databases matching the table schema
expected by test/fuzz_dbfuzz2.c (t1, t2, t3, t4, plus branches, commits, tags,
working-set edits, flat-index GC layout, FTS5, and RTree), alongside stock
SQLite's test/dbfuzz2-seed1.db.

Usage:
    python3 test/fuzz_seed_dbfuzz2.py [path/to/doltlite]
"""

import pathlib
import shutil
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parents[1]
CORPUS = ROOT / "test" / "fuzz-corpus" / "dbfuzz2"
STOCK_SEED = ROOT / "test" / "dbfuzz2-seed1.db"

SQL_TABLES = """\
CREATE TABLE t1(a INT PRIMARY KEY, b INT, c TEXT, j TEXT);
CREATE INDEX i1 ON t1(b);
CREATE TABLE t2(x INT, y TEXT);
CREATE TABLE t3(x INT, y TEXT);
CREATE TABLE t4(x INT PRIMARY KEY);
CREATE VIEW v1 AS SELECT a, b FROM t1;
INSERT INTO t1 VALUES(1,10,'one','{"k":1}'),(2,5,'two','{"k":2}'),(3,1,'three','{"k":3}');
INSERT INTO t2 VALUES(10,'ten'),(20,'twenty');
INSERT INTO t3 VALUES(1,'one'),(20,'twenty');
INSERT INTO t4 VALUES(1),(20);
SELECT dolt_commit('-A','-m','c1');
SELECT dolt_branch('feat');
SELECT dolt_tag('v1');
UPDATE t1 SET b=b+1, c='updated' WHERE a=1;
INSERT INTO t1 VALUES(4,2,'four','{"k":4}');
SELECT dolt_commit('-A','-m','c2');
UPDATE t1 SET c='working' WHERE a=2;
"""

SQL_RICH = """\
CREATE TABLE t1(a INT, b INT, PRIMARY KEY(a,b)) WITHOUT ROWID;
CREATE TABLE t2(x INT, y TEXT) STRICT;
CREATE TABLE t3(x INT, y TEXT) STRICT;
CREATE TABLE t4(x INT PRIMARY KEY);
CREATE VIRTUAL TABLE ft USING fts5(content);
CREATE VIRTUAL TABLE rt USING rtree(id, x0, x1, y0, y1);
INSERT INTO t1 VALUES(1,5),(2,1),(3,9);
INSERT INTO t2 VALUES(1,'a'),(2,'b');
INSERT INTO t3 VALUES(2,'b'),(3,'c');
INSERT INTO t4 VALUES(2);
INSERT INTO ft VALUES('doltlite prolly fts5');
INSERT INTO rt VALUES(1, 0.0, 5.0, 0.0, 5.0);
SELECT dolt_commit('-A','-m','rich1');
INSERT INTO t1 VALUES(4,0);
SELECT dolt_commit('-A','-m','rich2');
"""


def main():
    cli = sys.argv[1] if len(sys.argv) > 1 else str(ROOT / "build" / "doltlite")
    CORPUS.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory() as td:
        td_path = pathlib.Path(td)

        p_tables = td_path / "doltlite_tables.db"
        subprocess.run([cli, str(p_tables)], input=SQL_TABLES, text=True,
                       check=True, stdout=subprocess.DEVNULL)
        shutil.copy2(p_tables, CORPUS / "doltlite_tables.db")

        p_gc = td_path / "doltlite_gc_flat.db"
        shutil.copy2(p_tables, p_gc)
        subprocess.run([cli, str(p_gc), "SELECT dolt_gc();"],
                       check=True, stdout=subprocess.DEVNULL)
        shutil.copy2(p_gc, CORPUS / "doltlite_gc_flat.db")

        p_rich = td_path / "doltlite_vtab_rich.db"
        subprocess.run([cli, str(p_rich)], input=SQL_RICH, text=True,
                       check=True, stdout=subprocess.DEVNULL)
        shutil.copy2(p_rich, CORPUS / "doltlite_vtab_rich.db")

    shutil.copy2(STOCK_SEED, CORPUS / "sqlite_stock_seed1.db")
    for p in sorted(CORPUS.iterdir()):
        print(f"  dbfuzz2/{p.name} ({p.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
