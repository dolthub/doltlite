#!/usr/bin/env python3

import contextlib
import importlib.util
import io
import json
import pathlib
import re
import tempfile
import unittest

from remote_perf_test import saved_result

MODULE_PATH = pathlib.Path(__file__).with_name("benchmark_compare.py")
SPEC = importlib.util.spec_from_file_location("benchmark_compare", MODULE_PATH)
benchmark_compare = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(benchmark_compare)

PRODUCER_ID = "producer-current"


def result(name, baseline, candidate, section="reads"):
    return benchmark_compare.Result(
        suite="int",
        section=section,
        test=name,
        baseline_us=baseline,
        candidate_us=candidate,
    )


def attempt_history(suite, attempts, producer_id=PRODUCER_ID):
    return benchmark_compare.AttemptHistory(
        suite,
        producer_id,
        tuple(frozenset(gates) for gates in attempts),
    )


def history_text(suite, attempts, producer_id=PRODUCER_ID):
    lines = [
        f"suite\t{suite}",
        f"producer_id\t{producer_id}",
        "attempt\tstatus\tfailed_gates",
    ]
    for number, gates in enumerate(attempts, 1):
        status = "regression" if gates else "pass"
        encoded = json.dumps(
            [list(gate) for gate in sorted(gates)],
            separators=(",", ":"),
        )
        lines.append(f"{number}\t{status}\t{encoded}")
    return "\n".join(lines) + "\n"


def result_text(suite, body, producer_id=PRODUCER_ID):
    return (
        f"# suite\t{suite}\n"
        f"# producer_id\t{producer_id}\n"
        f"{body}"
    )


def result_metadata(suite="int", producer_id=PRODUCER_ID):
    return {
        suite: {
            "suite": suite,
            "producer_id": producer_id,
        }
    }


class BenchmarkCompareTest(unittest.TestCase):
    def test_remote_rows_follow_the_existing_vc_details_pattern(self):
        results = [benchmark_compare.Result("vc", "vc", "status", 1000, 1000)]
        analysis = self.analyze(results)
        remote = saved_result(("baseline", "candidate"))
        for sample in remote["samples"]:
            if sample["arm"] == "candidate":
                sample["wall_us"] = 2000
        report = benchmark_compare.render(results, analysis, "base", "new", 1.25, 1.15, 5000,
                                          remote=remote)
        before, details = report.split("<summary>vc details</summary>")
        details, after = details.split("</details>", 1)
        self.assertIn("| file_remote | `push_initial` | 1.00ms | 2.00ms | +1.00ms | 2.000x | MEASURED |",
                      details)
        self.assertIn("100 MB, 2 paired runs", details)
        self.assertNotIn("push_initial", before + after)
        self.assertNotIn("File remote performance", report)
        self.assertIn("**Gate result:** **PASS**", report)
        self.assertEqual(details.count("| file_remote |"), 8)

    def remote_arguments(self, directory, remote):
        timings = directory / "vc.tsv"
        timings.write_text("vc\tstatus\t1000\t1000\n")
        path = directory / "remote.json"
        if remote is not None:
            path.write_text(json.dumps(remote))
        return ["--input", f"vc={timings}", "--remote-results", str(path),
                "--baseline-ref", "base", "--expected-baseline-ref", "base",
                "--candidate-ref", "candidate", "--expected-candidate-ref", "candidate",
                "--output", str(directory / "report.md")]

    def test_remote_failure_fails_the_normal_report(self):
        remote = saved_result(("baseline", "candidate"))
        remote.update(status="failed", samples=[], error="database mismatch")
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            arguments = self.remote_arguments(directory, remote)
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(benchmark_compare.main(arguments), 1)
            report = (directory / "report.md").read_text()
        self.assertIn("**Gate result:** **FAIL**", report)
        self.assertIn("file-remote verification failed", report)
        self.assertNotIn("All relative performance gates passed", report)

    def test_remote_comparison_requires_complete_paired_measurements(self):
        unverified = saved_result(("baseline", "candidate"))
        unverified["samples"][0]["verified"] = False
        for remote in (None, unverified, saved_result()):
            with self.subTest(remote=remote), tempfile.TemporaryDirectory() as temporary:
                arguments = self.remote_arguments(pathlib.Path(temporary), remote)
                with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as raised:
                    benchmark_compare.main(arguments)
                self.assertEqual(raised.exception.code, 2)

    def analyze(self, results):
        return benchmark_compare.analyze(results, 1.25, 1.15, 5000)

    def test_pr_workflow_uses_matching_tighter_base_gates(self):
        workflow = (MODULE_PATH.parent.parent / ".github/workflows/benchmark.yml").read_text()
        jobs = dict(re.findall(r"^  ([a-z-]+):\n(.*?)(?=^  [a-z-]+:|\Z)",
                               workflow, re.MULTILINE | re.DOTALL))
        for job, individual, floor in (("sysbench-relative", 1.25, 10000),
                                       ("vc-relative", 1.25, 10000),
                                       ("hotspots", 1.25, 10000),
                                       ("regressions", 1.25, 10000),
                                       ("relative-report", 1.25, 10000)):
            with self.subTest(job=job):
                step = next(step for step in re.split(r"^    - ", jobs[job], flags=re.MULTILINE)
                            if "--individual-ratio" in step)
                args = dict(re.findall(r"--([a-z-]+) ([0-9.]+)", step))
                self.assertEqual(float(args["individual-ratio"]), individual)
                self.assertEqual(float(args["aggregate-ratio"]), 1.15)
                self.assertEqual(int(args["min-delta-us"]), 10000)
                if job != "relative-report":
                    self.assertEqual(int(args["individual-min-delta-us"]), floor)
                    self.assertEqual(int(args["max-attempts"]), 3)
                suite = "vc" if job == "vc-relative" else "int"
                overrides = {suite: (individual, floor)}
                measurements = [benchmark_compare.Result(suite, "reads", "slow", 100000, 160000),
                                benchmark_compare.Result(suite, "reads", "steady", 1000000, 1000000)]
                analysis = benchmark_compare.analyze(measurements, individual, 1.15, 10000, overrides)
                self.assertIn((suite, "reads", "slow"), analysis["individual_failures"])
                measurements[0] = benchmark_compare.Result(suite, "reads", "slow", 100000, 120000)
                analysis = benchmark_compare.analyze(measurements[:1], individual, 1.15, 10000, overrides)
                self.assertFalse(analysis["individual_failures"])
                self.assertIn((suite, "reads"), analysis["section_failures"])
        self.assertNotIn("--suite-individual", jobs["relative-report"])
        self.assertIn("BENCH_BASELINE_KIND: doltlite", jobs["sysbench-relative"])
        self.assertIn("BENCH_CANDIDATE_KIND: doltlite", jobs["sysbench-relative"])
        self.assertIn("BENCH_GATE_MODE: none", jobs["sysbench-relative"])
        self.assertIn('VC_PERF_BASELINE="$GITHUB_WORKSPACE/benchmark-baseline/doltlite"',
                      jobs["vc-relative"])
        for job in ("hotspots", "regressions"):
            self.assertIn('--baseline "$GITHUB_WORKSPACE/benchmark-baseline/doltlite"', jobs[job])
            self.assertIn('--stock "$GITHUB_WORKSPACE/build-hotspots-stock/sqlite3"', jobs[job])
            self.assertIn('--fail-confirmed', jobs[job])
            self.assertIn(f'--suite {job}', jobs[job])

    def test_passes_small_absolute_regression(self):
        analysis = self.analyze([result("tiny", 1000, 1400)])
        self.assertFalse(analysis["failed"])

    def test_fails_large_individual_regression(self):
        analysis = self.analyze(
            [
                result("slow", 100_000, 130_000),
                result("steady", 1_000_000, 1_000_000),
            ]
        )
        self.assertTrue(analysis["failed"])
        self.assertIn(
            ("int", "reads", "slow"),
            analysis["individual_failures"],
        )

    def test_fails_aggregate_regression(self):
        analysis = self.analyze(
            [
                result("one", 100_000, 114_000),
                result("two", 100_000, 118_000),
            ]
        )
        self.assertTrue(analysis["failed"])
        self.assertIn(("int", "reads"), analysis["section_failures"])

    def test_exact_thresholds_pass(self):
        individual = self.analyze(
            [
                result("boundary", 100_000, 125_000),
                result("offset", 100_000, 105_000),
            ]
        )
        aggregate = self.analyze(
            [
                result("one", 100_000, 115_000),
                result("two", 100_000, 115_000),
            ]
        )
        self.assertFalse(individual["failed"])
        self.assertFalse(aggregate["failed"])

    def test_invalid_timing_always_fails(self):
        analysis = self.analyze([result("crash", 100_000, -1)])
        self.assertTrue(analysis["failed"])

    def test_formats_faster_candidate_delta(self):
        self.assertEqual(benchmark_compare.format_delta(-1500), "-1.50ms")

    def test_aggregate_is_mean_of_workload_ratios(self):
        # Summed, the long workload hides the short one: 1.001x. Averaged,
        # each counts once: (2.0 + 1.0) / 2.
        analysis = benchmark_compare.analyze(
            [
                result("short", 10_000, 20_000),
                result("long", 10_000_000, 10_000_000),
            ],
            2.50,
            1.15,
            5000,
        )
        self.assertEqual(analysis["overall_ratio"], 1.5)
        self.assertTrue(analysis["overall_failed"])

    def test_suite_specific_individual_gate(self):
        analysis = benchmark_compare.analyze(
            [
                result("startup_bound", 60_000, 85_000),
                result("steady", 1_000_000, 1_000_000),
                result("steady2", 1_000_000, 1_000_000),
                result("steady3", 1_000_000, 1_000_000),
            ],
            1.25,
            1.15,
            5000,
            {"int": (1.50, 25_000)},
        )
        self.assertFalse(analysis["failed"])

    def test_parses_result_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "result.tsv"
            path.write_text("reads\tpoint\t100\t110\n", encoding="utf-8")
            parsed = benchmark_compare.parse_input(f"text={path}")
        self.assertEqual(
            parsed,
            [
                benchmark_compare.Result(
                    suite="text",
                    section="reads",
                    test="point",
                    baseline_us=100,
                    candidate_us=110,
                )
            ],
        )

    def test_parses_three_consecutive_regressions(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "attempts.tsv"
            path.write_text(
                history_text(
                    "int",
                    [
                        {("individual", "int", "reads", "point")},
                        {("individual", "int", "reads", "point")},
                        {("individual", "int", "reads", "point")},
                    ],
                ),
                encoding="utf-8",
            )
            suite, history = benchmark_compare.parse_attempt_history(
                f"int={path}"
            )
        self.assertEqual(suite, "int")
        self.assertEqual(
            history.confirmed_failures,
            {("individual", "int", "reads", "point")},
        )

    def test_rotating_failures_have_no_confirmation(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "attempts.tsv"
            path.write_text(
                history_text(
                    "int",
                    [
                        {("individual", "int", "reads", "one")},
                        {("individual", "int", "reads", "two")},
                    ],
                ),
                encoding="utf-8",
            )
            _suite, history = benchmark_compare.parse_attempt_history(
                f"int={path}"
            )
        self.assertEqual(history.confirmed_failures, frozenset())

    def test_confirmation_is_three_way_gate_intersection(self):
        gate_a = ("individual", "int", "reads", "one")
        gate_b = ("individual", "int", "reads", "two")
        gate_c = ("individual", "int", "reads", "three")
        history = attempt_history(
            "int",
            [
                {gate_a, gate_b},
                {gate_b, gate_c},
                {gate_a, gate_b, gate_c},
            ],
        )
        self.assertEqual(history.confirmed_failures, {gate_b})

    def test_rejects_two_attempt_history_with_live_candidate(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "attempts.tsv"
            gate = ("individual", "int", "reads", "point")
            path.write_text(
                history_text("int", [{gate}, {gate}]),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                ValueError,
                "possible regression requires three attempts",
            ):
                benchmark_compare.parse_attempt_history(f"int={path}")

    def test_rejects_history_with_mismatched_embedded_suite(self):
        with tempfile.TemporaryDirectory() as directory:
            path = pathlib.Path(directory) / "int-attempts.tsv"
            path.write_text(
                history_text("int", [set()]),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(
                ValueError,
                "history suite int does not match requested suite vc",
            ):
                benchmark_compare.parse_attempt_history(f"vc={path}")

    def test_main_rejects_ito_mismatched_history_reproduction(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = pathlib.Path(directory)
            timings = directory / "vc.tsv"
            attempts = directory / "int-attempts.tsv"
            report = directory / "report.md"
            timings.write_text(
                "vc\tstatus\t100000\t101000\n",
                encoding="utf-8",
            )
            attempts.write_text(
                history_text("int", [set()]),
                encoding="utf-8",
            )
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    benchmark_compare.main(
                        [
                            "--input",
                            f"vc={timings}",
                            "--attempt-history",
                            f"vc={attempts}",
                            "--baseline-ref",
                            "base",
                            "--candidate-ref",
                            "candidate",
                            "--expected-baseline-ref",
                            "base",
                            "--expected-candidate-ref",
                            "candidate",
                            "--output",
                            str(report),
                        ]
                    )
        self.assertEqual(raised.exception.code, 2)

    def test_report_describes_transient_retry(self):
        results = [result("point", 100_000, 101_000)]
        analysis = self.analyze(results)
        report = benchmark_compare.render(
            results,
            analysis,
            "base",
            "candidate",
            1.25,
            1.15,
            5000,
            attempt_histories={
                "int": attempt_history(
                    "int",
                    [
                        {("individual", "int", "reads", "point")},
                        set(),
                    ],
                )
            },
        )
        self.assertIn(
            "int cleared after 2 attempts; no gate failed every time",
            report,
        )

    def test_main_accepts_attempt_history(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = pathlib.Path(directory)
            timings = directory / "result.tsv"
            attempts = directory / "attempts.tsv"
            report = directory / "report.md"
            timings.write_text(
                result_text(
                    "int",
                    "reads\tpoint\t100000\t101000\n",
                ),
                encoding="utf-8",
            )
            attempts.write_text(
                history_text(
                    "int",
                    [
                        {("individual", "int", "reads", "point")},
                        set(),
                    ],
                ),
                encoding="utf-8",
            )
            with contextlib.redirect_stdout(io.StringIO()):
                rc = benchmark_compare.main(
                    [
                        "--input",
                        f"int={timings}",
                        "--attempt-history",
                        f"int={attempts}",
                        "--baseline-ref",
                        "base",
                        "--candidate-ref",
                        "candidate",
                        "--expected-baseline-ref",
                        "base",
                        "--expected-candidate-ref",
                        "candidate",
                        "--output",
                        str(report),
                    ]
                )
            output = report.read_text(encoding="utf-8")
        self.assertEqual(rc, 0)
        self.assertIn("int cleared after 2 attempts", output)

    def test_main_rejects_ito_stale_history_reproduction(self):
        gate = ("individual", "int", "reads", "point")
        with tempfile.TemporaryDirectory() as directory:
            directory = pathlib.Path(directory)
            timings = directory / "current-result.tsv"
            attempts = directory / "stale-attempts.tsv"
            report = directory / "report.md"
            timings.write_text(
                result_text(
                    "int",
                    "reads\tpoint\t100000\t140000\n",
                    producer_id="current-run",
                ),
                encoding="utf-8",
            )
            attempts.write_text(
                history_text(
                    "int",
                    [{gate}, {gate}, {gate}],
                    producer_id="stale-run",
                ),
                encoding="utf-8",
            )
            with contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(SystemExit) as raised:
                    benchmark_compare.main(
                        [
                            "--input",
                            f"int={timings}",
                            "--attempt-history",
                            f"int={attempts}",
                            "--baseline-ref",
                            "base",
                            "--candidate-ref",
                            "candidate",
                            "--expected-baseline-ref",
                            "base",
                            "--expected-candidate-ref",
                            "candidate",
                            "--output",
                            str(report),
                        ]
                    )
        self.assertEqual(raised.exception.code, 2)

    def test_filters_regression_without_exact_confirmation(self):
        results = [result("point", 100_000, 140_000)]
        analysis = self.analyze(results)
        confirmed = benchmark_compare.apply_retry_confirmation(
            results,
            analysis,
            {"int": attempt_history("int", [set()])},
            result_metadata(),
        )
        self.assertFalse(confirmed["failed"])
        self.assertEqual(confirmed["individual_failures"], set())

    def test_accepts_same_gate_after_three_failed_attempts(self):
        results = [result("point", 100_000, 140_000)]
        analysis = self.analyze(results)
        gate = ("individual", "int", "reads", "point")
        confirmed = benchmark_compare.apply_retry_confirmation(
            results,
            analysis,
            {"int": attempt_history("int", [{gate}, {gate}, {gate}])},
            result_metadata(),
        )
        self.assertTrue(confirmed["failed"])
        self.assertEqual(confirmed["confirmed_failure_ids"], {gate})

    def test_rejects_confirmed_gate_absent_from_final_results(self):
        results = [result("point", 100_000, 101_000)]
        analysis = self.analyze(results)
        gate = ("individual", "int", "reads", "point")
        with self.assertRaisesRegex(
            ValueError,
            "confirmed gates do not match final benchmark results",
        ):
            benchmark_compare.apply_retry_confirmation(
                results,
                analysis,
                {"int": attempt_history("int", [{gate}, {gate}, {gate}])},
                result_metadata(),
            )

    def test_rejects_direct_history_with_mismatched_suite(self):
        results = [result("point", 100_000, 101_000)]
        analysis = self.analyze(results)
        with self.assertRaisesRegex(
            ValueError,
            "history suite vc does not match requested suite int",
        ):
            benchmark_compare.apply_retry_confirmation(
                results,
                analysis,
                {"int": attempt_history("vc", [set()])},
                result_metadata(),
            )

    def test_rejects_stale_history_producer(self):
        results = [result("point", 100_000, 101_000)]
        analysis = self.analyze(results)
        with self.assertRaisesRegex(
            ValueError,
            "result/history producer mismatch for int",
        ):
            benchmark_compare.apply_retry_confirmation(
                results,
                analysis,
                {
                    "int": attempt_history(
                        "int",
                        [set()],
                        producer_id="stale-run",
                    )
                },
                result_metadata(producer_id="current-run"),
            )

    def test_report_lists_confirmed_failed_gate_separately_from_overall(self):
        results = [
            result("point", 100_000, 140_000),
            result("other", 100_000, 140_000),
            result("steady", 1_000_000, 1_000_000),
            result("steady2", 1_000_000, 1_000_000),
            result("steady3", 1_000_000, 1_000_000),
            result("steady4", 1_000_000, 1_000_000),
        ]
        raw = self.analyze(results)
        gates = {
            ("individual", "int", "reads", "point"),
            ("individual", "int", "reads", "other"),
        }
        analysis = benchmark_compare.apply_retry_confirmation(
            results,
            raw,
            {"int": attempt_history("int", [gates, gates, gates])},
            result_metadata(),
        )
        report = benchmark_compare.render(
            results,
            analysis,
            "base",
            "candidate",
            1.25,
            1.15,
            5000,
            attempt_histories={
                "int": attempt_history("int", [gates, gates, gates])
            },
        )
        self.assertIn("**Overall mean ratio:** 1.133x", report)
        self.assertIn("**Gate result:** **FAIL**", report)
        self.assertIn(
            "individual `int / reads / point`",
            report,
        )
        self.assertIn(
            "individual `int / reads / other`",
            report,
        )

    def test_rejects_swapped_revision_provenance(self):
        with tempfile.TemporaryDirectory() as directory:
            directory = pathlib.Path(directory)
            timings = directory / "result.tsv"
            report = directory / "report.md"
            timings.write_text(
                "reads\tpoint\t100\t110\n", encoding="utf-8"
            )
            with contextlib.redirect_stdout(io.StringIO()):
                rc = benchmark_compare.main(
                    [
                        "--input",
                        f"int={timings}",
                        "--baseline-ref",
                        "candidate-sha",
                        "--candidate-ref",
                        "baseline-sha",
                        "--expected-baseline-ref",
                        "baseline-sha",
                        "--expected-candidate-ref",
                        "candidate-sha",
                        "--output",
                        str(report),
                    ]
                )
            output = report.read_text(encoding="utf-8")
        self.assertEqual(rc, 1)
        self.assertIn("revision provenance", output)
        self.assertIn("| Baseline | `candidate-sha` | `baseline-sha` |", output)

    def test_renders_speedtest1_summary_table_and_details(self):
        results = [
            benchmark_compare.Result("int", "reads", "point", 100_000, 100_000),
            benchmark_compare.Result("speedtest1", "memdb", "main", 2_000_000, 1_900_000),
            benchmark_compare.Result("speedtest1", "memdb", "orm", 100_000, 100_000),
            benchmark_compare.Result("speedtest1", "wal", "main", 2_500_000, 2_400_000),
            benchmark_compare.Result("speedtest1", "wal", "orm", 120_000, 114_000),
        ]
        analysis = self.analyze(results)
        report = benchmark_compare.render(
            results, analysis, "base", "cand", 1.25, 1.15, 10000
        )
        self.assertIn("| speedtest1 | 4 | 0.965x | PASS |", report)
        self.assertIn("### SQLite speedtest1", report)
        self.assertIn(
            "| `main` | 2,000 | 1,900 | 0.950x | 2,500 | 2,400 | 0.960x |",
            report,
        )
        self.assertIn(
            "| **TOTAL** | **2,100** | **2,000** | **0.952x** | **2,620** | **2,514** | **0.960x** |",
            report,
        )
        self.assertLess(
            report.index("| speedtest1 | 4 |"),
            report.index("### SQLite speedtest1"),
        )
        self.assertLess(
            report.index("### SQLite speedtest1"),
            report.index("<details>"),
        )
        self.assertIn("<summary>speedtest1 details</summary>", report)

    def test_speedtest1_regression_gates_and_confirmation(self):
        results = [
            benchmark_compare.Result("speedtest1", "memdb", "main", 2_000_000, 2_600_000),
            benchmark_compare.Result("speedtest1", "memdb", "orm", 100_000, 100_000),
        ]
        raw = self.analyze(results)
        self.assertTrue(raw["failed"])
        gate = ("individual", "speedtest1", "memdb", "main")
        self.assertIn(("speedtest1", "memdb", "main"), raw["individual_failures"])
        confirmed = benchmark_compare.apply_retry_confirmation(
            results,
            raw,
            {"speedtest1": attempt_history("speedtest1", [{gate}, {gate}, {gate}])},
            result_metadata("speedtest1"),
        )
        self.assertTrue(confirmed["failed"])
        self.assertEqual(confirmed["confirmed_failure_ids"], {gate})

    def test_orders_suites_sysbench_then_speedtest1_then_vc(self):
        results = [
            benchmark_compare.Result("vc", "vc", "status", 100_000, 100_000),
            benchmark_compare.Result("blobpk", "reads", "point", 100_000, 100_000),
            benchmark_compare.Result("speedtest1", "memdb", "main", 2_000_000, 2_000_000),
            benchmark_compare.Result("compositepk", "reads", "point", 100_000, 100_000),
            benchmark_compare.Result("textpk", "reads", "point", 100_000, 100_000),
            benchmark_compare.Result("int", "reads", "point", 100_000, 100_000),
        ]
        analysis = self.analyze(results)
        report = benchmark_compare.render(
            results, analysis, "base", "cand", 1.25, 1.15, 10000
        )
        expected = ["int", "textpk", "compositepk", "blobpk", "speedtest1", "vc"]
        summary_positions = [report.index(f"| {name} |") for name in expected]
        self.assertEqual(summary_positions, sorted(summary_positions))
        detail_positions = [
            report.index(f"<summary>{name} details</summary>") for name in expected
        ]
        self.assertEqual(detail_positions, sorted(detail_positions))


if __name__ == "__main__":
    unittest.main()
