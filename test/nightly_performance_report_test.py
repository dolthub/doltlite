#!/usr/bin/env python3

import importlib.util
import json
import pathlib
import tempfile
import unittest

from remote_perf_test import saved_result, save_gated_result, resource_result
import benchmark_retry

MODULE_PATH = pathlib.Path(__file__).with_name(
    "nightly_performance_report.py"
)
SPEC = importlib.util.spec_from_file_location(
    "nightly_performance_report", MODULE_PATH
)
nightly_report = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(nightly_report)


class NightlyPerformanceReportTest(unittest.TestCase):
    def test_confirmed_remote_ceiling_failure_reaches_published_report(self):
        remote = saved_result()
        for sample in remote["samples"]:
            if sample["case"] == "clone_initial":
                sample["wall_us"] = 3_000_001
        for scale in (False, True):
            with self.subTest(scale=scale), tempfile.TemporaryDirectory() as temporary:
                directory = pathlib.Path(temporary)
                if scale:
                    arguments, output, result = self.render_with_scale(directory, resource_result(1000))
                else:
                    arguments, output, result = self.render_with_remote(directory, remote, status=1)
                save_gated_result(directory / "remote", remote)
                failure = frozenset({("individual", "remote", "file_remote", "clone_initial")})
                benchmark_retry.write_history(directory / "remote/remote-attempts.tsv", "remote", "fixture",
                                              [("regression", failure)]*3)
                self.assertEqual(nightly_report.main(arguments + ["--remote-gates"]), 0)
                self.assertIn("Nightly result: **FAIL**", output.read_text())
                summary = output.read_text().split(
                    "<summary>Detailed file-remote measurements</summary>", 1
                )[0]
                self.assertIn("Timing gate: FAIL after 3 attempt(s)", summary)
                self.assertIn("| clone_initial | 3000 | FAIL |", summary)
                self.assertEqual(result.read_text(), "FAIL\n")

    def test_new_nightly_runs_cannot_use_ungated_measurements(self):
        with tempfile.TemporaryDirectory() as temporary:
            arguments, output, result = self.render_with_remote(pathlib.Path(temporary), saved_result())
            self.assertEqual(nightly_report.main(arguments + ["--remote-gates"]), 1)
            self.assertFalse(output.exists())
            self.assertFalse(result.exists())

    def render_with_scale(self, directory, scale, status=0):
        remote = resource_result()
        arguments, output, result = self.render_with_remote(directory, remote)
        save_gated_result(directory / "remote", remote)
        scale_dir = directory / "remote-1gb"
        scale_dir.mkdir()
        (scale_dir / "results.json").write_text(json.dumps(scale))
        (directory / "remote-1gb.status").write_text(str(status))
        return arguments + ["--remote-scale-results-dir", str(scale_dir)], output, result

    def test_large_remote_timings_are_observational_with_resource_metrics(self):
        scale = resource_result(1000)
        for sample in scale["samples"]:
            sample["wall_us"] = 10_000_000_000
        with tempfile.TemporaryDirectory() as temporary:
            args, output, result = self.render_with_scale(pathlib.Path(temporary), scale)
            self.assertEqual(nightly_report.main(args), 0)
            text = output.read_text()
            self.assertIn("<summary>1 GB file remotes (observational)</summary>", text)
            self.assertIn("1,000,000,000 logical payload bytes", text)
            self.assertIn("Peak RSS MiB", text)
            self.assertIn("Read requests", text)
            self.assertEqual(result.read_text(), "PASS\n")

    def test_large_verification_or_process_failure_marks_nightly_failed(self):
        for status, failed in ((0, True), (42, False)):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as temporary:
                scale = resource_result(1000)
                if failed:
                    scale.update(status="failed", error="database mismatch", samples=[])
                args, output, result = self.render_with_scale(pathlib.Path(temporary), scale, status)
                self.assertEqual(nightly_report.main(args), 0)
                self.assertIn("Nightly result: **FAIL**", output.read_text())
                self.assertEqual(result.read_text(), "FAIL\n")

    def test_large_measurements_require_expected_fixture_and_metrics(self):
        for bad in ("size", "delta", "metrics", "sample", "missing"):
            with self.subTest(bad=bad), tempfile.TemporaryDirectory() as temporary:
                directory = pathlib.Path(temporary)
                scale = resource_result(1000)
                if bad == "size":
                    scale["configuration"]["rows"] = 100000
                if bad == "delta":
                    scale["configuration"]["delta_rows"] = 10000
                if bad == "metrics":
                    del scale["configuration"]["metrics"]
                if bad == "sample":
                    del next(s for s in scale["samples"] if s["case"] == "push_initial")["read_calls"]
                args, output, result = self.render_with_scale(directory, scale)
                if bad == "missing":
                    (directory / "remote-1gb/results.json").unlink()
                output.write_text("stale PASS")
                result.write_text("PASS\n")
                self.assertEqual(nightly_report.main(args), 1)
                self.assertFalse(output.exists())
                self.assertFalse(result.exists())

    def render_with_remote(self, directory, remote, status=0):
        self.write_all_suites(directory)
        remote_dir = directory / "remote"
        remote_dir.mkdir()
        (remote_dir / "results.json").write_text(json.dumps(remote))
        (directory / "remote.status").write_text(str(status))
        output = directory / "report.md"
        result_output = directory / "report.result"
        arguments = ["--results-dir", str(directory),
                     "--remote-results-dir", str(remote_dir),
                     "--commit", "abc123", "--run-url", "https://example.test/run",
                     "--generated-at", "now", "--output", str(output),
                     "--result-output", str(result_output)]
        return arguments, output, result_output

    def test_remote_timings_appear_without_new_speed_thresholds(self):
        remote = saved_result()
        for sample in remote["samples"]:
            sample["wall_us"] = 10_000_000_000
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            arguments, output, result = self.render_with_remote(directory, remote)
            self.assertEqual(nightly_report.main(arguments), 0)
            report = output.read_text()
            self.assertIn("## File remote performance", report)
            self.assertIn("100,000,000 logical payload bytes", report)
            _, details = report.split(
                "<details>\n<summary>Detailed file-remote measurements</summary>\n\n", 1
            )
            table, _ = details.split("\n\n</details>", 1)
            self.assertTrue(table.startswith("| Operation | Binary | Median ms |"))
            self.assertIn("| pull_fast_forward | candidate |", table)
            self.assertIn("No speed thresholds are enforced", report)
            self.assertIn("Nightly result: **PASS**", report)
            self.assertEqual(result.read_text(), "PASS\n")

    def test_remote_verification_failure_marks_nightly_failed(self):
        remote = saved_result()
        remote.update(status="failed", error="database mismatch", samples=[])
        with tempfile.TemporaryDirectory() as temporary:
            arguments, output, result = self.render_with_remote(
                pathlib.Path(temporary), remote, status=1)
            self.assertEqual(nightly_report.main(arguments), 0)
            self.assertIn("Nightly result: **FAIL**", output.read_text())
            self.assertIn("database mismatch", output.read_text())
            self.assertEqual(result.read_text(), "FAIL\n")

    def test_remote_process_failure_cannot_be_hidden_by_saved_success(self):
        with tempfile.TemporaryDirectory() as temporary:
            arguments, output, result = self.render_with_remote(
                pathlib.Path(temporary), saved_result(), status=2)
            self.assertEqual(nightly_report.main(arguments), 0)
            self.assertIn("Nightly result: **FAIL**", output.read_text())
            self.assertIn("benchmark exited with status 2", output.read_text())
            self.assertEqual(result.read_text(), "FAIL\n")

    def test_incomplete_remote_artifacts_remove_stale_report(self):
        for bad in ("status", "results", "invalid", "unverified"):
            with self.subTest(bad=bad), tempfile.TemporaryDirectory() as temporary:
                directory = pathlib.Path(temporary)
                remote = saved_result()
                if bad == "unverified":
                    remote["samples"][0]["verified"] = False
                arguments, output, result = self.render_with_remote(directory, remote)
                if bad == "status":
                    (directory / "remote.status").unlink()
                if bad == "results":
                    (directory / "remote/results.json").unlink()
                if bad == "invalid":
                    (directory / "remote/results.json").write_text("{")
                output.write_text("stale PASS")
                result.write_text("PASS\n")
                self.assertEqual(nightly_report.main(arguments), 1)
                self.assertFalse(output.exists())
                self.assertFalse(result.exists())

    def write_suite(self, directory, name, status=0):
        if name == "vc":
            results = "vc\tstatus_clean\t200000\t100000\n"
            samples = [
                ("vc", "status_clean", 1, 0, 90000),
                ("vc", "status_clean", 2, 0, 100000),
                ("vc", "status_clean", 3, 0, 110000),
            ]
        else:
            results = (
                "mem_reads\tpoint\t100\t50\n"
                "mem_writes\tinsert\t100\t70\n"
                "file_reads\tpoint\t200\t100\n"
                "file_writes\tinsert\t200\t120\n"
                "ac_reads\tpoint\t200\t110\n"
                "ac_writes\tinsert_ac\t100\t150\n"
            )
            samples = [
                ("mem_reads", "point", 1, 100, 45),
                ("mem_reads", "point", 2, 100, 50),
                ("mem_reads", "point", 3, 100, 55),
                ("mem_writes", "insert", 1, 100, 65),
                ("mem_writes", "insert", 2, 100, 70),
                ("mem_writes", "insert", 3, 100, 75),
                ("file_reads", "point", 1, 200, 90),
                ("file_reads", "point", 2, 200, 100),
                ("file_reads", "point", 3, 200, 110),
                ("file_writes", "insert", 1, 200, 110),
                ("file_writes", "insert", 2, 200, 120),
                ("file_writes", "insert", 3, 200, 130),
                ("ac_reads", "point", 1, 200, 100),
                ("ac_reads", "point", 2, 200, 110),
                ("ac_reads", "point", 3, 200, 120),
                ("ac_writes", "insert_ac", 1, 100, 140),
                ("ac_writes", "insert_ac", 2, 100, 150),
                ("ac_writes", "insert_ac", 3, 100, 160),
            ]
        (directory / f"{name}.tsv").write_text(
            results, encoding="utf-8"
        )
        with (directory / f"{name}-samples.tsv").open(
            "w", encoding="utf-8"
        ) as handle:
            handle.write(
                "section\ttest\trun\tbaseline_us\tcandidate_us\n"
            )
            for row in samples:
                handle.write("\t".join(str(value) for value in row) + "\n")
        (directory / f"{name}.status").write_text(
            f"{status}\n", encoding="utf-8"
        )
        (directory / f"{name}.duration").write_text(
            "3723\n", encoding="utf-8"
        )

    def rewrite(self, path, old, new):
        contents = path.read_text(encoding="utf-8")
        assert old in contents, old
        path.write_text(contents.replace(old, new), encoding="utf-8")

    def write_all_suites(self, directory):
        for name in nightly_report.ALL_SUITES:
            self.write_suite(directory, name)

    def test_absolute_gate_tiers(self):
        ordinary = nightly_report.Result("mem_reads", "point", 100, 240)
        autocommit = nightly_report.Result(
            "ac_writes", "insert_ac", 100, 600
        )
        self.assertEqual(nightly_report.individual_limit(ordinary), 1.65)
        self.assertEqual(nightly_report.individual_limit(autocommit), 2.65)
        self.assertEqual(nightly_report.average_limit("mem_reads"), 0.75)
        self.assertEqual(nightly_report.average_limit("ac_writes"), 2.15)

        limits = {
            "BENCH_MAX_MULTIPLIER": "1.65",
            "BENCH_AVG_MAX_MULTIPLIER": "0.75",
            "BENCH_AC_WRITE_MAX_MULTIPLIER": "2.65",
            "BENCH_AC_WRITE_AVG_MAX_MULTIPLIER": "2.15",
        }

        repository = pathlib.Path(__file__).parent.parent
        defaults = (repository / "test/lib/sysbench_benchmark.sh").read_text(
            encoding="utf-8"
        )
        for variable, limit in limits.items():
            self.assertIn(f'{variable}="${{{variable}:-{limit}}}"', defaults)

        workflow = (
            repository / ".github" / "workflows" /
            "nightly-performance.yml"
        ).read_text(encoding="utf-8")
        for variable, limit in limits.items():
            self.assertIn(f"{variable}: {limit}", workflow)
        self.assertIn('title: "Nightly performance failure"', workflow)
        self.assertIn(
            "They do not establish a slowdown from a previous DoltLite revision.",
            workflow,
        )

    def test_accepts_observed_autocommit_runner_variation(self):
        timings = (
            ("oltp_bulk_insert_ac", 16776, 21702),
            ("oltp_insert_ac", 19148, 38099),
            ("oltp_update_index_ac", 19781, 47089),
            ("oltp_update_non_index_ac", 17025, 30015),
            ("oltp_delete_insert_ac", 18782, 41962),
            ("oltp_write_only_ac", 19113, 38204),
            ("types_delete_insert_ac", 16860, 32700),
            ("oltp_read_write_ac", 24206, 41726),
        )
        results = tuple(
            nightly_report.Result("ac_writes", name, baseline, candidate)
            for name, baseline, candidate in timings
        )
        samples = {
            (r.section, r.test): (
                nightly_report.Sample(1, r.baseline_us, r.candidate_us),
            )
            for r in results
        }
        suite = nightly_report.Suite("blobpk", results, samples, 0, 0)
        self.assertTrue(all(nightly_report.result_passes(suite, r) for r in results))
        self.assertTrue(nightly_report.section_passes((suite,), "ac_writes"))

    def test_rejects_over_limit_workloads(self):
        for section, candidate in (("mem_reads", 166), ("ac_writes", 266)):
            with self.subTest(section=section):
                result = nightly_report.Result(section, "workload", 100, candidate)
                suite = nightly_report.Suite(
                    "int", (result,),
                    {(section, "workload"): (nightly_report.Sample(1, 100, candidate),)},
                    0, 0,
                )
                self.assertFalse(nightly_report.result_passes(suite, result))

    def test_rejects_over_limit_section_means(self):
        for section, candidates in (("mem_writes", (65, 87)),
                                    ("ac_writes", (210, 222))):
            with self.subTest(section=section):
                results = tuple(
                    nightly_report.Result(section, str(i), 100, candidate)
                    for i, candidate in enumerate(candidates)
                )
                samples = {
                    (r.section, r.test): (nightly_report.Sample(1, 100, r.candidate_us),)
                    for r in results
                }
                suite = nightly_report.Suite("int", results, samples, 0, 0)
                self.assertTrue(all(nightly_report.result_passes(suite, r) for r in results))
                self.assertFalse(nightly_report.section_passes((suite,), section))

    def test_section_ratio_is_mean_of_paired_workload_ratios(self):
        long_scan = nightly_report.Result("mem_reads", "scan", 1000000, 500000)
        short_seek = nightly_report.Result("mem_reads", "seek", 100, 120)
        suite = nightly_report.Suite(
            name="int",
            results=(long_scan, short_seek),
            samples={
                ("mem_reads", "scan"): [
                    nightly_report.Sample(1, 1000000, 500000),
                    nightly_report.Sample(2, 1000000, 500000),
                    nightly_report.Sample(3, 1000000, 500000),
                ],
                ("mem_reads", "seek"): [
                    nightly_report.Sample(1, 100, 114),
                    nightly_report.Sample(2, 100, 120),
                    nightly_report.Sample(3, 100, 126),
                ],
            },
            status=0,
            duration_seconds=1,
        )
        row = nightly_report.render_section_summary(
            (suite,), "mem_reads", "Reads", include_counts=False
        )
        self.assertEqual(row, "| Reads | 0.85× | 2.5% | **FAIL** |")

    def test_generates_complete_pass_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            suites = [
                nightly_report.load_suite(directory, name)
                for name in nightly_report.ALL_SUITES
            ]
            report = nightly_report.render_report(
                suites,
                "abc123",
                "https://example.test/run",
                "2026-07-25 09:30 UTC",
                "ubuntu24 20260720.1",
            )
        self.assertIn("Nightly result: **PASS**", report)
        self.assertIn("aggregates all key shapes", report)
        self.assertIn("### In-memory", report)
        self.assertIn("| Reads | 0.50× |", report)
        self.assertIn("### File-backed", report)
        self.assertIn(
            "| Autocommit writes | 1.50× |",
            report,
        )
        self.assertIn(
            "The absolute ceiling is 1.65× per ordinary workload and 0.75× for a section average.",
            report,
        )
        self.assertIn(
            "Durable autocommit writes use 2.65× and 2.15× ceilings",
            report,
        )
        self.assertIn("Paired-ratio noise", report)
        self.assertNotIn("paired-ratio MAD", report)
        summary = report.split("<details>", 1)[0]
        self.assertNotIn("Workloads | Samples/workload", summary)
        self.assertNotIn("| Autocommit reads |", summary)
        self.assertNotIn("Key shape", summary)
        self.assertLess(
            summary.index("### In-memory"),
            summary.index("### File-backed"),
        )
        self.assertLess(
            summary.index("| Reads |"),
            summary.index("| Writes |"),
        )
        self.assertLess(
            summary.index("| Writes |", summary.index("### File-backed")),
            summary.index("| Autocommit writes |"),
        )
        self.assertIn(
            "<summary>Key-shape and individual-workload breakdown</summary>",
            report,
        )
        self.assertIn("Workloads | Samples/workload", report)
        self.assertIn("| In-memory | Reads | int | 1 | 3 |", report)
        self.assertIn("Version-control latency", report)
        self.assertIn("50.0%", report)
        self.assertFalse(
            any(
                line.endswith((" ", "\t"))
                for line in report.splitlines()
            )
        )

    def test_failed_status_marks_overall_report_failed(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            self.write_suite(directory, "blobpk", status=1)
            suites = [
                nightly_report.load_suite(directory, name)
                for name in nightly_report.ALL_SUITES
            ]
            report = nightly_report.render_report(
                suites,
                "abc123",
                "https://example.test/run",
                "now",
                "ubuntu24",
            )
        self.assertIn("Nightly result: **FAIL**", report)

    def test_ceiling_failure_marks_report_and_machine_result_failed(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            self.rewrite(
                directory / "int.tsv",
                "ac_writes\tinsert_ac\t100\t150",
                "ac_writes\tinsert_ac\t100\t270",
            )
            self.rewrite(
                directory / "int-samples.tsv",
                "ac_writes\tinsert_ac\t1\t100\t140\n"
                "ac_writes\tinsert_ac\t2\t100\t150\n"
                "ac_writes\tinsert_ac\t3\t100\t160\n",
                "ac_writes\tinsert_ac\t1\t100\t260\n"
                "ac_writes\tinsert_ac\t2\t100\t270\n"
                "ac_writes\tinsert_ac\t3\t100\t280\n",
            )
            output = directory / "performance-report.md"
            result_output = directory / "performance-report.result"
            rc = nightly_report.main(
                [
                    "--results-dir",
                    str(directory),
                    "--commit",
                    "abc123",
                    "--run-url",
                    "https://example.test/run",
                    "--generated-at",
                    "now",
                    "--output",
                    str(output),
                    "--result-output",
                    str(result_output),
                ]
            )
            report = output.read_text(encoding="utf-8")
            result = result_output.read_text(encoding="utf-8")
        self.assertEqual(rc, 0)
        self.assertIn("Nightly result: **FAIL**", report)
        self.assertIn("| Autocommit writes | 1.80× |", report)
        self.assertEqual(result, "FAIL\n")

    def test_unpaired_median_breach_does_not_fail_the_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            self.rewrite(
                directory / "int.tsv",
                "ac_writes\tinsert_ac\t100\t150",
                "ac_writes\tinsert_ac\t100\t700",
            )
            self.rewrite(
                directory / "int-samples.tsv",
                "ac_writes\tinsert_ac\t1\t100\t140\n"
                "ac_writes\tinsert_ac\t2\t100\t150\n"
                "ac_writes\tinsert_ac\t3\t100\t160\n",
                "ac_writes\tinsert_ac\t1\t100\t700\n"
                "ac_writes\tinsert_ac\t2\t700\t800\n"
                "ac_writes\tinsert_ac\t3\t50\t80\n",
            )
            suites = [
                nightly_report.load_suite(directory, name)
                for name in nightly_report.ALL_SUITES
            ]
            report = nightly_report.render_report(
                suites,
                "abc123",
                "https://example.test/run",
                "now",
                "ubuntu24",
            )
        self.assertEqual(
            nightly_report.paired_ratio(
                suites[0],
                nightly_report.Result("ac_writes", "insert_ac", 100, 700),
            ),
            1.6,
        )
        self.assertIn("Nightly result: **PASS**", report)
        self.assertIn(
            "| ac_writes | `insert_ac` | 100µs | 700µs | "
            "7.0× (paired 1.6×) | ",
            report,
        )
        self.assertNotIn("| FAIL |", report)

    def test_audit_only_section_still_gates_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            self.rewrite(
                directory / "int.tsv",
                "ac_reads\tpoint\t200\t110",
                "ac_reads\tpoint\t200\t600",
            )
            self.rewrite(
                directory / "int-samples.tsv",
                "ac_reads\tpoint\t1\t200\t100\n"
                "ac_reads\tpoint\t2\t200\t110\n"
                "ac_reads\tpoint\t3\t200\t120\n",
                "ac_reads\tpoint\t1\t200\t580\n"
                "ac_reads\tpoint\t2\t200\t600\n"
                "ac_reads\tpoint\t3\t200\t620\n",
            )
            suites = [
                nightly_report.load_suite(directory, name)
                for name in nightly_report.ALL_SUITES
            ]
            report = nightly_report.render_report(
                suites,
                "abc123",
                "https://example.test/run",
                "now",
                "ubuntu24",
            )
        summary = report.split("<details>", 1)[0]
        self.assertNotIn("| Autocommit reads |", summary)
        self.assertIn("Nightly result: **FAIL**", report)
        self.assertIn(
            "| File-backed | Autocommit reads | int | 1 | 3 | ", report
        )

    def test_rejects_result_without_matching_samples(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_suite(directory, "int")
            sample_path = directory / "int-samples.tsv"
            sample_path.write_text(
                sample_path.read_text(encoding="utf-8").replace(
                    "mem_reads\tpoint", "mem_reads\tother"
                ),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "workload mismatch"):
                nightly_report.load_suite(directory, "int")

    def test_reads_retry_promoted_vc_results(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_suite(directory, "vc")
            path = directory / "vc.tsv"
            path.write_text(
                "# suite\tvc\n"
                "# producer_id\tabc123\n"
                + path.read_text(encoding="utf-8"),
                encoding="utf-8",
            )
            suite = nightly_report.load_suite(directory, "vc")
        self.assertEqual(len(suite.results), 1)
        self.assertEqual(suite.results[0].test, "status_clean")
        self.assertEqual(suite.results[0].baseline_us, 200000)
        self.assertEqual(suite.results[0].candidate_us, 100000)

    def test_rejects_metadata_after_vc_results(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_suite(directory, "vc")
            path = directory / "vc.tsv"
            path.write_text(
                path.read_text(encoding="utf-8")
                + "# producer_id\tabc123\n",
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "metadata follows results"):
                nightly_report.load_suite(directory, "vc")

    def test_rejects_noncontiguous_sample_runs(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_suite(directory, "vc")
            sample_path = directory / "vc-samples.tsv"
            sample_path.write_text(
                sample_path.read_text(encoding="utf-8").replace(
                    "vc\tstatus_clean\t2", "vc\tstatus_clean\t4"
                ),
                encoding="utf-8",
            )
            with self.assertRaisesRegex(ValueError, "non-contiguous"):
                nightly_report.load_suite(directory, "vc")

    def test_main_writes_report(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            output = directory / "performance-report.md"
            rc = nightly_report.main(
                [
                    "--results-dir",
                    str(directory),
                    "--commit",
                    "abc123",
                    "--run-url",
                    "https://example.test/run",
                    "--generated-at",
                    "2026-07-25 09:30 UTC",
                    "--output",
                    str(output),
                ]
            )
            report = output.read_text(encoding="utf-8")
        self.assertEqual(rc, 0)
        self.assertIn("# DoltLite Performance Report", report)

    def test_main_removes_stale_outputs_on_generation_failure(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            output = directory / "performance-report.md"
            result_output = directory / "performance-report.result"
            arguments = [
                "--results-dir",
                str(directory),
                "--commit",
                "abc123",
                "--run-url",
                "https://example.test/run",
                "--generated-at",
                "now",
                "--output",
                str(output),
                "--result-output",
                str(result_output),
            ]
            self.assertEqual(nightly_report.main(arguments), 0)
            results_path = directory / "int.tsv"
            results_path.write_text(
                "\n".join(
                    line
                    for line in results_path.read_text(
                        encoding="utf-8"
                    ).splitlines()
                    if not line.startswith("file_writes\t")
                )
                + "\n",
                encoding="utf-8",
            )
            samples_path = directory / "int-samples.tsv"
            samples_path.write_text(
                "\n".join(
                    line
                    for line in samples_path.read_text(
                        encoding="utf-8"
                    ).splitlines()
                    if not line.startswith("file_writes\t")
                )
                + "\n",
                encoding="utf-8",
            )
            self.assertEqual(nightly_report.main(arguments), 1)
            self.assertFalse(output.exists())
            self.assertFalse(result_output.exists())

    def write_speedtest1_suite(self, directory, status=0):
        (directory / "speedtest1.tsv").write_text(
            "memdb\tmain\t2000000\t1900000\n"
            "memdb\torm\t100000\t350000\n"
            "wal\tmain\t2500000\t2400000\n"
            "wal\torm\t120000\t120000\n",
            encoding="utf-8",
        )
        (directory / "speedtest1-samples.tsv").write_text(
            "section\ttest\trun\tbaseline_us\tcandidate_us\n"
            "memdb\tmain\t1\t2000000\t1900000\n"
            "memdb\tmain\t2\t2000000\t1900000\n"
            "memdb\tmain\t3\t2000000\t1900000\n"
            "memdb\torm\t1\t100000\t350000\n"
            "memdb\torm\t2\t100000\t350000\n"
            "memdb\torm\t3\t100000\t350000\n"
            "wal\tmain\t1\t2500000\t2400000\n"
            "wal\tmain\t2\t2500000\t2400000\n"
            "wal\tmain\t3\t2500000\t2400000\n"
            "wal\torm\t1\t120000\t120000\n"
            "wal\torm\t2\t120000\t120000\n"
            "wal\torm\t3\t120000\t120000\n",
            encoding="utf-8",
        )
        (directory / "speedtest1.status").write_text(f"{status}\n", encoding="utf-8")
        (directory / "speedtest1.duration").write_text("29\n", encoding="utf-8")

    def test_renders_speedtest1_section_observationally(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            self.write_speedtest1_suite(directory, status=0)
            output = directory / "performance-report.md"
            result_output = directory / "performance-report.result"
            rc = nightly_report.main(
                [
                    "--results-dir",
                    str(directory),
                    "--speedtest1-results-dir",
                    str(directory),
                    "--commit",
                    "abc123",
                    "--run-url",
                    "https://example.test/run",
                    "--generated-at",
                    "2026-12-10 09:30 UTC",
                    "--output",
                    str(output),
                    "--result-output",
                    str(result_output),
                ]
            )
            report = output.read_text(encoding="utf-8")
            result = result_output.read_text(encoding="utf-8")
        self.assertEqual(rc, 0)
        self.assertEqual(result, "PASS\n")
        self.assertIn("Nightly result: **PASS**", report)
        self.assertIn("## SQLite speedtest1", report)
        self.assertIn("Wall time: 29s. Samples per workload: 3. Timings are observational.", report)
        self.assertIn(
            "| `main` | 2,000 | 1,900 | 0.95× | 2,500 | 2,400 | 0.96× |",
            report,
        )
        self.assertIn(
            "| **TOTAL** | **2,100** | **2,250** | **1.07×** | **2,620** | **2,520** | **0.96×** |",
            report,
        )
        self.assertFalse(
            any(line.endswith((" ", "\t")) for line in report.splitlines())
        )

    def test_speedtest1_nonzero_status_marks_nightly_failed(self):
        with tempfile.TemporaryDirectory() as temporary:
            directory = pathlib.Path(temporary)
            self.write_all_suites(directory)
            self.write_speedtest1_suite(directory, status=1)
            output = directory / "performance-report.md"
            result_output = directory / "performance-report.result"
            rc = nightly_report.main(
                [
                    "--results-dir",
                    str(directory),
                    "--speedtest1-results-dir",
                    str(directory),
                    "--commit",
                    "abc123",
                    "--run-url",
                    "https://example.test/run",
                    "--generated-at",
                    "now",
                    "--output",
                    str(output),
                    "--result-output",
                    str(result_output),
                ]
            )
            report = output.read_text(encoding="utf-8")
            result = result_output.read_text(encoding="utf-8")
        self.assertEqual(rc, 0)
        self.assertIn("Nightly result: **FAIL**", report)
        self.assertEqual(result, "FAIL\n")


if __name__ == "__main__":
    unittest.main()
