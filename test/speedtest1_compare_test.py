#!/usr/bin/env python3

import contextlib
import importlib.util
import io
import json
import os
import pathlib
import tempfile
import types
import unittest

MODULE_PATH = pathlib.Path(__file__).with_name("speedtest1_compare.py")
SPEC = importlib.util.spec_from_file_location("speedtest1_compare", MODULE_PATH)
speedtest1_compare = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(speedtest1_compare)


def sample_output(scale_ms=1):
    def fmt(ms):
        v = ms * scale_ms
        return f"{v // 1000:4d}.{v % 1000:03d}s"

    lines = [
        "-- Speedtest1 for SQLite 3.55.0 2026-12-01 01:12:11 deadbeef",
        f" 100 - 50000 INSERTs into table with no index...................... {fmt(100)}",
        f" 110 - 50000 ordered INSERTS with one index/PK..................... {fmt(50)}",
        f" 999 - Reset the database.......................................... {fmt(2)}",
        '       Begin testset "orm"',
        f" 100 - Fill 6250 rows.............................................. {fmt(30)}",
        f" 110 - Query 6250 rows by rowid.................................... {fmt(40)}",
        f" 999 - Reset the database.......................................... {fmt(1)}",
        '       Begin testset "cte"',
        f" 100 - Sudoku with recursive 'digits'.............................. {fmt(15)}",
        f" 999 - Reset the database.......................................... {fmt(0)}",
        '       Begin testset "json"',
        f" 100 - table J1 is 500 rows of JSONB............................... {fmt(90)}",
        f" 999 - Reset the database.......................................... {fmt(1)}",
        '       Begin testset "fp"',
        f" 100 - Fill a table with 30000 FP values........................... {fmt(20)}",
        f" 999 - Reset the database.......................................... {fmt(0)}",
        '       Begin testset "parsenumber"',
        f" 100 - parsing 2500 small integers................................. {fmt(10)}",
        f" 999 - Reset the database.......................................... {fmt(0)}",
        '       Begin testset "orindex"',
        f" 100 - Prepare database schema..................................... {fmt(1)}",
        f" 110 - Load data (6000 rows)....................................... {fmt(5)}",
        f" 110 - Query using OR-index........................................ {fmt(200)}",
        f" 999 - Reset the database.......................................... {fmt(0)}",
        '       Begin testset "star"',
        f" 100 - Create a fact table with 5000 entries....................... {fmt(12)}",
        f" 999 - Reset the database.......................................... {fmt(0)}",
        '       Begin testset "app"',
        f" 100 - Generate a Fossil-like database schema...................... {fmt(3)}",
        f" 110 - Open and use the database 300 times......................... {fmt(40)}",
        f"       TOTAL....................................................... {fmt(620)}",
    ]
    return "\n".join(lines) + "\n"


class Speedtest1CompareTest(unittest.TestCase):
    def test_parses_all_testsets_and_duplicate_codes(self):
        parsed = speedtest1_compare.parse_speedtest1_output(sample_output(1))
        self.assertEqual(
            parsed.testset_order,
            speedtest1_compare.DEFAULT_TESTSET_ORDER,
        )
        self.assertEqual(parsed.testsets["main"], 152_000)
        self.assertEqual(parsed.testsets["orm"], 71_000)
        self.assertEqual(parsed.testsets["orindex"], 206_000)
        self.assertEqual(parsed.testsets["app"], 43_000)
        self.assertEqual(sum(parsed.testsets.values()), parsed.total_us)
        orindex_tests = [t for t in parsed.tests if t.testset == "orindex"]
        self.assertEqual([t.code for t in orindex_tests], [100, 110, 110, 999])
        self.assertEqual(orindex_tests[1].name, "Load data (6000 rows)")
        self.assertEqual(orindex_tests[2].name, "Query using OR-index")

    def test_parses_max_width_name_without_dots(self):
        long_name = "x" * 60
        text = (
            f" 100 - {long_name}    0.042s\n"
            "       TOTAL.......................................................    0.042s\n"
        )
        parsed = speedtest1_compare.parse_speedtest1_output(text)
        self.assertEqual(parsed.testsets, {"main": 42_000})
        self.assertEqual(parsed.tests[0].name, long_name)

    def test_rejects_incomplete_output(self):
        for bad in (
            "",
            " 100 - only test no total..........................................    0.010s\n",
            "       TOTAL.......................................................    0.000s\n",
        ):
            with self.subTest(bad=bad):
                with self.assertRaisesRegex(ValueError, "incomplete speedtest1 output"):
                    speedtest1_compare.parse_speedtest1_output(bad)

    def test_measure_mode_interleaves_runs_and_computes_medians(self):
        calls = []
        wal_paths = []

        def fake_runner(cmd, capture_output, text, check):
            del capture_output, text, check
            binary = cmd[0]
            calls.append(cmd)
            if "--journal" in cmd:
                wal_paths.append(cmd[-1])
            scale = {
                ("/bin/base", 0): 1,
                ("/bin/cand", 0): 2,
                ("/bin/cand", 1): 3,
                ("/bin/base", 1): 3,
                ("/bin/base", 2): 2,
                ("/bin/cand", 2): 1,
            }[(binary, sum(1 for c in calls if c[0] == binary) - 1)]
            return types.SimpleNamespace(
                returncode=0, stdout=sample_output(scale), stderr=""
            )

        memdb = speedtest1_compare.measure_mode(
            "/bin/base", "/bin/cand", "memdb", 100, 3, command_runner=fake_runner
        )
        self.assertEqual(
            [c[0] for c in calls],
            [
                "/bin/base",
                "/bin/cand",
                "/bin/cand",
                "/bin/base",
                "/bin/base",
                "/bin/cand",
            ],
        )
        for cmd in calls:
            self.assertEqual(cmd[1:], ["--memdb", "--size", "100", "--cachesize", "16384"])
        # Medians of scales [1, 3, 2] and [2, 3, 1] are both 2.
        self.assertEqual(memdb["testset_medians"]["main"], (304_000, 304_000))
        self.assertEqual(memdb["total_median"], (1_240_000, 1_240_000))
        self.assertEqual(len(memdb["testset_samples"]["main"]), 3)

        calls.clear()
        wal = speedtest1_compare.measure_mode(
            "/bin/base", "/bin/cand", "wal", 50, 3, command_runner=fake_runner
        )
        self.assertEqual(len(wal_paths), 6)
        # Every WAL run gets its own fresh temp directory path.
        self.assertEqual(len(set(wal_paths)), 6)
        for cmd in calls:
            self.assertEqual(
                cmd[1:-1], ["--journal", "wal", "--size", "50", "--cachesize", "16384"]
            )
        self.assertEqual(wal["mode"], "wal")

    def test_measure_mode_raises_on_nonzero_exit(self):
        def failing_runner(cmd, capture_output, text, check):
            del cmd, capture_output, text, check
            return types.SimpleNamespace(returncode=2, stdout="", stderr="boom")

        with self.assertRaisesRegex(RuntimeError, r"(?s)speedtest1 failed.*boom"):
            speedtest1_compare.measure_mode(
                "/bin/base", "/bin/cand", "memdb", 100, 1, command_runner=failing_runner
            )

    def test_render_summary_table_two_modes_and_total(self):
        rows = {
            "memdb": {"main": (2_000_000, 1_900_000), "orm": (100_000, 110_000)},
            "wal": {"main": (2_500_000, 2_400_000), "orm": (120_000, 120_000)},
        }
        lines = speedtest1_compare.render_summary_table(
            rows, baseline_label="SQLite", candidate_label="DoltLite", ratio_suffix="×", ratio_decimals=2
        )
        text = "\n".join(lines)
        self.assertIn("`--memdb` SQLite (ms)", text)
        self.assertIn("`--journal wal` DoltLite (ms)", text)
        self.assertIn("| `main` | 2,000 | 1,900 | 0.95× | 2,500 | 2,400 | 0.96× |", text)
        self.assertIn("| `orm` | 100 | 110 | 1.10× | 120 | 120 | 1.00× |", text)
        self.assertIn("| **TOTAL** | **2,100** | **2,010** | **0.96×** | **2,620** | **2,520** | **0.96×** |", text)

    def test_main_writes_tsv_samples_json_and_markdown(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = pathlib.Path(tmpdir)
            stub = root / "fake_speedtest1.sh"
            stub.write_text(
                "#!/bin/sh\ncat <<'EOF'\n" + sample_output(1) + "EOF\n",
                encoding="utf-8",
            )
            stub.chmod(0o755)
            out_tsv = root / "speedtest1.tsv"
            samples_tsv = root / "speedtest1-samples.tsv"
            out_json = root / "speedtest1.json"

            stdout = io.StringIO()
            with contextlib.redirect_stdout(stdout):
                rc = speedtest1_compare.main(
                    [
                        "--baseline",
                        str(stub),
                        "--candidate",
                        str(stub),
                        "--runs",
                        "2",
                        "--size",
                        "10",
                        "--output",
                        str(out_tsv),
                        "--samples-output",
                        str(samples_tsv),
                        "--json-output",
                        str(out_json),
                    ]
                )
            self.assertEqual(rc, 0)
            tsv_lines = out_tsv.read_text(encoding="utf-8").splitlines()
            self.assertEqual(len(tsv_lines), 18)
            self.assertEqual(tsv_lines[0], "memdb\tmain\t152000\t152000")
            self.assertEqual(tsv_lines[9], "wal\tmain\t152000\t152000")

            sample_lines = samples_tsv.read_text(encoding="utf-8").splitlines()
            self.assertEqual(
                sample_lines[0], "section\ttest\trun\tbaseline_us\tcandidate_us"
            )
            self.assertEqual(len(sample_lines), 1 + 18 * 2)

            payload = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(payload["configuration"]["runs"], 2)
            self.assertEqual(payload["modes"]["memdb"]["total"]["baseline_us"], 620_000)

            md = stdout.getvalue()
            self.assertIn("### SQLite speedtest1", md)
            self.assertIn("| **TOTAL** | **620** | **620** | **1.000x** | **620** | **620** | **1.000x** |", md)

    def test_main_respects_benchmark_retry_env_vars(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            root = pathlib.Path(tmpdir)
            stub = root / "fake_speedtest1.sh"
            stub.write_text(
                "#!/bin/sh\ncat <<'EOF'\n" + sample_output(1) + "EOF\n",
                encoding="utf-8",
            )
            stub.chmod(0o755)
            out_tsv = root / "speedtest1.tsv"
            samples_tsv = root / "speedtest1-samples.tsv"
            old_res = os.environ.get("BENCH_RESULTS_OUTPUT")
            old_samp = os.environ.get("BENCH_SAMPLES_OUTPUT")
            os.environ["BENCH_RESULTS_OUTPUT"] = str(out_tsv)
            os.environ["BENCH_SAMPLES_OUTPUT"] = str(samples_tsv)
            try:
                stdout = io.StringIO()
                with contextlib.redirect_stdout(stdout):
                    rc = speedtest1_compare.main(
                        [
                            "--baseline",
                            str(stub),
                            "--candidate",
                            str(stub),
                            "--runs",
                            "1",
                            "--modes",
                            "memdb",
                        ]
                    )
            finally:
                if old_res is None:
                    os.environ.pop("BENCH_RESULTS_OUTPUT", None)
                else:
                    os.environ["BENCH_RESULTS_OUTPUT"] = old_res
                if old_samp is None:
                    os.environ.pop("BENCH_SAMPLES_OUTPUT", None)
                else:
                    os.environ["BENCH_SAMPLES_OUTPUT"] = old_samp

            self.assertEqual(rc, 0)
            self.assertEqual(len(out_tsv.read_text(encoding="utf-8").splitlines()), 9)
            self.assertEqual(len(samples_tsv.read_text(encoding="utf-8").splitlines()), 10)


if __name__ == "__main__":
    unittest.main()
