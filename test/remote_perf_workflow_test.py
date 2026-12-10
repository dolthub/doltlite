import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
import unittest

from remote_perf_test import saved_result, save_gated_result, resource_result
import nightly_performance_report_test as report_tests


ROOT = Path(__file__).resolve().parents[1]


def jobs(name):
    text = (ROOT / ".github/workflows" / name).read_text().split("jobs:\n", 1)[1]
    return dict(re.findall(r"^  ([a-z-]+):\n(.*?)(?=^  [a-z-]+:|\Z)",
                           text, re.MULTILINE | re.DOTALL))


def step(job, name):
    found = re.search(rf"^    - name: {re.escape(name)}\n(.*?)(?=^    - |\Z)",
                      job, re.MULTILINE | re.DOTALL)
    assert found, name
    run = re.search(r"^      run: \|\n((?:        [^\n]*\n|\n)+)",
                    found[1], re.MULTILINE)
    assert run, name
    return textwrap.dedent(run[1])


class RemotePerfWorkflowTest(unittest.TestCase):
    def test_nightly_sysbench_always_uses_55_samples(self):
        workflow = (ROOT / ".github/workflows/nightly-performance.yml").read_text()
        self.assertNotRegex(workflow.split("jobs:\n", 1)[0], r"(?m)^      runs:")
        sysbench = jobs("nightly-performance.yml")["sysbench"]
        self.assertIn('BENCH_RUNS: "55"', sysbench)
        self.assertIn('BENCH_AC_WRITE_RUNS: "55"', sysbench)
        for script in ("sysbench_compare.sh", "sysbench_compare_textpk.sh",
                       "sysbench_compare_blobpk.sh", "sysbench_compare_compositepk.sh"):
            self.assertIn(f"script: {script}", sysbench)

    def test_large_measurement_runs_after_all_standard_benchmarks(self):
        nightly = jobs("nightly-performance.yml")
        scale = nightly["remote-scale"]
        self.assertIn("needs: [build, sysbench, version-control]", scale)
        self.assertIn("always() && !cancelled() && needs.build.result == 'success'", scale)
        timeout = int(re.search(r"timeout-minutes: (\d+)", scale)[1])
        self.assertGreaterEqual(timeout, 60)
        for job in ("sysbench", "version-control"):
            self.assertIn("timeout-minutes: 150", nightly[job])
            self.assertNotIn("--size-mb 1000", nightly[job])
        self.assertIn("      - remote-scale\n", nightly["report"])
        self.assertIn("version-control, remote-scale, report]", nightly["watchdog"])

    def test_large_setup_failure_has_a_status_without_artifact_collisions(self):
        nightly = jobs("nightly-performance.yml")
        initialize = step(nightly["version-control"], "Run absolute version-control benchmark")
        initialize = initialize[:initialize.index("started_at=")]
        scale = step(nightly["remote-scale"], "Initialize 1 GB result status")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for job, code in (("vc", initialize), ("scale", scale)):
                subprocess.run(["bash", "-e", "-c", code], check=True,
                               env=dict(os.environ, RUNNER_TEMP=str(root / job)))
            vc_files = {p.name for p in (root / "vc/nightly-results").rglob("*") if p.is_file()}
            scale_files = {p.name for p in (root / "scale/nightly-results").rglob("*") if p.is_file()}
            self.assertIn("remote-1gb.expected", vc_files)
            self.assertIn("remote-1gb.status", scale_files)
            self.assertTrue(vc_files.isdisjoint(scale_files))
            self.assertEqual((root / "scale/nightly-results/remote-1gb.status").read_text(), "1\n")

    def test_remote_measurements_belong_to_both_vc_jobs(self):
        pr = jobs("benchmark.yml")
        nightly = jobs("nightly-performance.yml")
        self.assertIn("test/remote_perf.py", pr["vc-relative"])
        self.assertIn("test/remote_perf.py", nightly["version-control"])
        self.assertIn("REMOTE_PERF_RUNS: ${{ github.event.inputs.remote-runs || '5' }}",
                      nightly["version-control"])
        self.assertIn("REMOTE_SCALE_RUNS: ${{ github.event.inputs.remote-scale-runs || '3' }}",
                      nightly["remote-scale"])
        self.assertNotIn("--size-mb 1000", pr["vc-relative"])
        self.assertNotIn("test/remote_perf.py", pr["sysbench-relative"])
        self.assertNotIn("test/remote_perf.py", nightly["sysbench"])
        self.assertIn("name: benchmark-result-vc", pr["vc-relative"])
        self.assertIn("name: nightly-performance-vc", nightly["version-control"])
        self.assertIn("name: nightly-performance-remote-scale", nightly["remote-scale"])
        self.assertIn("remote/report.md", pr["vc-relative"])
        self.assertIn("--remote-results benchmark-results/remote/results.json", pr["relative-report"])
        self.assertIn("--remote-results-dir", nightly["report"])
        initialize = step(nightly["version-control"], "Run absolute version-control benchmark")
        self.assertLess(initialize.index('mkdir -p "$results/remote"'),
                        initialize.index("benchmark_retry.py"))
        self.assertLess(initialize.index('echo 1 > "$results/remote.status"'),
                        initialize.index("benchmark_retry.py"))
        self.assertFalse((ROOT / ".github/workflows/remote-performance.yml").exists())

    def run_measurement(self, root, nightly, mode, scale=False):
        name = "nightly-performance.yml" if nightly else "benchmark.yml"
        job = jobs(name)["version-control" if nightly else "vc-relative"]
        title = "Run 100 MB file-remote benchmark" if nightly else "Measure 100 MB file remotes against PR base"
        if scale:
            job = jobs(name)["remote-scale"]
            title = "Run 1 GB file-remote benchmark"
        binary_dir = root / "bin"
        binary_dir.mkdir()
        stub = binary_dir / "python3"
        stub.write_text(f"#!{sys.executable}\n" + '''import json, os, sys
from pathlib import Path
with open(os.environ["COMMAND_LOG"], "a") as stream:
    stream.write(json.dumps(sys.argv[1:]) + "\\n")
if sys.argv[1].endswith("remote_perf_test.py"):
    raise SystemExit(0)
if sys.argv[1].endswith("benchmark_retry.py"):
    import remote_perf
    os.execv(sys.executable, [sys.executable,
        str(Path(remote_perf.__file__).with_name("benchmark_retry.py")), *sys.argv[2:]])
if os.environ["REMOTE_MODE"] == "crash":
    raise SystemExit(42)
import remote_perf
result = json.loads(Path(os.environ["FAKE_RESULT"]).read_text())
if os.environ["REMOTE_MODE"] == "failure":
    result.update(status="failed", error="database mismatch", samples=[])
gated = "--benchmark-output" in sys.argv
output = (Path(os.environ["BENCH_RESULTS_OUTPUT"]).parent if gated
          else Path(sys.argv[sys.argv.index("--output-dir") + 1]))
if gated:
    result["configuration"]["gate_mode"] = "relative" if "baseline" in result["binaries"] else "absolute"
remote_perf.save_results(result, output)
if gated and result["status"] == "passed":
    remote_perf.write_benchmark_results(result)
print(remote_perf.report(result))
raise SystemExit(0 if result["status"] == "passed" else 1)
''')
        stub.chmod(0o755)
        fixture = root / "fixture.json"
        fixture.write_text(json.dumps(resource_result(1000 if scale else 100) if nightly
                                      else saved_result(("baseline", "candidate"))))
        env = dict(os.environ, PATH=f"{binary_dir}:{os.environ['PATH']}",
                   PYTHONPATH=str(ROOT / "test"), GITHUB_WORKSPACE=str(ROOT),
                   RUNNER_TEMP=str(root / "runner"), GITHUB_STEP_SUMMARY=str(root / "summary"),
                   GITHUB_OUTPUT=str(root / "outputs"), REMOTE_PERF_RUNS="5",
                   REMOTE_SCALE_RUNS="3",
                   COMMAND_LOG=str(root / "commands"), FAKE_RESULT=str(fixture), REMOTE_MODE=mode)
        result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", step(job, title)],
                                cwd=root, env=env, capture_output=True, text=True, timeout=20)
        commands = [json.loads(line) for line in (root / "commands").read_text().splitlines()]
        command = commands[-1]
        if not scale:
            retry = next(c for c in commands if c[0].endswith("benchmark_retry.py"))
            for flag, value in (("--max-attempts", "3"),
                                ("--individual-ratio", "1.0" if nightly else "1.25"),
                                ("--aggregate-ratio", "1000" if nightly else "1.15"),
                                ("--min-delta-us", "0" if nightly else "5000"),
                                ("--individual-min-delta-us", "0" if nightly else "5000")):
                self.assertEqual(retry[retry.index(flag)+1], value)
            self.assertIn("--fail-confirmed", retry)
        self.assertEqual(command[command.index("--size-mb")+1], "1000" if scale else "100")
        self.assertEqual(command[command.index("--runs")+1], "3" if scale else "5")
        if nightly:
            self.assertEqual(command[command.index("--delta-rows")+1], "1000")
            self.assertIn("--metrics-extension", command)
        self.assertEqual("--baseline" in command, not nightly)
        self.assertEqual(command[command.index("--candidate")+1],
                         str(ROOT / ("build-nightly" if nightly else "build") / "doltlite"))
        if not nightly:
            self.assertEqual(command[command.index("--baseline")+1],
                             str(ROOT / "benchmark-baseline/doltlite"))
        return result

    def test_pr_measurement_preserves_verification_failures(self):
        for mode in ("success", "failure", "crash"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                result = self.run_measurement(root, False, mode)
                self.assertEqual(result.returncode, {"success": 0, "failure": 1, "crash": 42}[mode], result)
                output = root / "runner/benchmark-results/remote"
                if mode != "crash":
                    saved = output if mode == "success" else output / "attempts/attempt-1"
                    self.assertTrue((saved / "samples.tsv").exists())
                    self.assertTrue((saved / "results.json").exists())
                if mode == "success":
                    self.assertIn("File remote performance", (root / "summary").read_text())

    def test_nightly_saves_failure_status_before_enforcement(self):
        for mode in ("success", "failure", "crash"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                result = self.run_measurement(root, True, mode)
                self.assertEqual(result.returncode, 0, result)
                code = {"success": 0, "failure": 1, "crash": 42}[mode]
                self.assertEqual((root / "runner/nightly-results/remote.status").read_text(), f"{code}\n")
                self.assertIn(f"bench_rc={code}", (root / "outputs").read_text())
                self.assertTrue((root / "runner/nightly-results/remote.stderr").exists())

    def test_nightly_enforces_remote_and_vc_failures(self):
        code = step(jobs("nightly-performance.yml")["version-control"],
                    "Enforce version-control results")
        for vc, remote, speedtest1 in (
            ("0", "0", "0"),
            ("1", "0", "0"),
            ("0", "2", "0"),
            ("0", "0", "1"),
            ("", "0", "0"),
            ("0", "", "0"),
            ("0", "0", ""),
        ):
            script = code.replace("${{ steps.benchmark.outputs.bench_rc }}", vc)
            script = script.replace("${{ steps.remote.outputs.bench_rc }}", remote)
            script = script.replace("${{ steps.speedtest1.outputs.bench_rc }}", speedtest1)
            result = subprocess.run(["bash", "-e", "-c", script], capture_output=True)
            self.assertEqual(result.returncode == 0, vc == remote == speedtest1 == "0")
        code = step(jobs("nightly-performance.yml")["remote-scale"], "Enforce 1 GB results")
        for scale in ("0", "1", "42", ""):
            script = code.replace("${{ steps.remote-scale.outputs.bench_rc }}", scale)
            result = subprocess.run(["bash", "-e", "-c", script], capture_output=True)
            self.assertEqual(result.returncode == 0, scale == "0")

    def test_large_measurement_saves_status_and_retains_failures(self):
        for mode in ("success", "failure", "crash"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                result = self.run_measurement(root, True, mode, scale=True)
                self.assertEqual(result.returncode, 0, result)
                code = {"success": 0, "failure": 1, "crash": 42}[mode]
                directory = root / "runner/nightly-results"
                self.assertEqual((directory / "remote-1gb.status").read_text(), f"{code}\n")
                self.assertTrue((directory / "remote-1gb.duration").exists())
                self.assertTrue((directory / "remote-1gb.stderr").exists())

    def test_large_failures_reach_the_existing_issue_reporter(self):
        report_job = jobs("nightly-performance.yml")["report"]
        code = step(report_job, "Compose nightly report")
        self.assertIn("steps.report.outputs.failed == '1'", report_job)
        self.assertIn("uses: ./.github/actions/report-failure-issue", report_job)
        for mode in ("success", "verification", "crash", "metrics", "missing"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                directory = root / "nightly-results"
                directory.mkdir()
                (root / "test").symlink_to(ROOT / "test", target_is_directory=True)
                fixture = report_tests.NightlyPerformanceReportTest()
                scale = resource_result(1000)
                if mode == "verification":
                    scale.update(status="failed", samples=[], error="database mismatch")
                if mode == "metrics":
                    del next(s for s in scale["samples"] if s["case"] == "push_initial")["read_calls"]
                fixture.render_with_scale(directory, scale, status=int(mode not in ("success", "metrics")))
                if mode == "crash":
                    (directory / "remote-1gb/results.json").unlink()
                if mode == "missing":
                    (directory / "remote-1gb/results.json").unlink()
                    (directory / "remote-1gb").rmdir()
                    (directory / "remote-1gb.status").unlink()
                    (directory / "remote-1gb.expected").touch()
                (directory / "remote-1gb.stderr").write_text("1 GB diagnostic output\n")
                env = dict(os.environ, SOURCE_RUN_ID="", RUNNER_TEMP=str(root),
                           GITHUB_SHA="revision", GITHUB_SERVER_URL="https://github.com",
                           GITHUB_REPOSITORY="dolthub/doltlite", GITHUB_RUN_ID="123",
                           GITHUB_STEP_SUMMARY=str(root / "summary"), GITHUB_OUTPUT=str(root / "outputs"))
                result = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", code],
                                        cwd=root, env=env, capture_output=True, text=True, timeout=20)
                self.assertEqual(result.returncode, 0, result)
                outputs = (root / "outputs").read_text()
                self.assertIn(f"failed={int(mode != 'success')}\n", outputs)
                self.assertIn(f"valid={int(mode not in ('crash', 'metrics', 'missing'))}\n", outputs)
                if mode in ("verification", "crash", "missing"):
                    self.assertIn("### remote-1gb", (directory / "failure.md").read_text())
                    self.assertIn("1 GB diagnostic output", (directory / "failure.md").read_text())

    def test_pr_report_cannot_hide_incomplete_remote_measurements(self):
        code = step(jobs("benchmark.yml")["relative-report"], "Generate relative performance report")
        code = code.replace("${{ github.event.pull_request.base.sha }}", "base")
        code = code.replace("git rev-parse HEAD", "printf candidate")
        code = code.replace("${{ steps.measurements.outcome }}", "success")
        code = code.replace("${{ needs.hotspots.result }}", "success")
        code = code.replace("${{ needs.regressions.result }}", "success")
        for mode in ("success", "failure", "missing", "unverified", "job_failure"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                (root / "test").symlink_to(ROOT / "test", target_is_directory=True)
                directory = root / "benchmark-results/remote"
                directory.mkdir(parents=True)
                for suite in ("int", "textpk", "blobpk", "compositepk", "vc", "speedtest1"):
                    (directory.parent / f"{suite}.tsv").write_text(
                        f"# suite\t{suite}\n# producer_id\tworkflow\nreads\tpoint\t1000\t1000\n")
                    status = "command_error" if mode == "job_failure" and suite == "vc" else "pass"
                    (directory.parent / f"{suite}-attempts.tsv").write_text(
                        f"suite\t{suite}\nproducer_id\tworkflow\nattempt\tstatus\tfailed_gates\n1\t{status}\t[]\n")
                for arm, value in (("baseline", "base"), ("candidate", "candidate")):
                    (root / f"benchmark-{arm}-sha").write_text(value)
                result = saved_result(("baseline", "candidate"))
                if mode == "failure":
                    result.update(status="failed", error="database mismatch", samples=[])
                if mode == "unverified":
                    result["samples"][0]["verified"] = False
                if mode != "missing":
                    if mode == "unverified":
                        save_gated_result(directory, saved_result(("baseline", "candidate")))
                        (directory / "results.json").write_text(json.dumps(result))
                    else:
                        save_gated_result(directory, result)
                env = dict(os.environ, RUNNER_TEMP=str(root),
                           GITHUB_STEP_SUMMARY=str(root / "summary"), GITHUB_OUTPUT=str(root / "output"))
                completed = subprocess.run(["bash", "-e", "-o", "pipefail", "-c", code],
                                           cwd=root, env=env, capture_output=True, text=True)
                self.assertEqual(completed.returncode, 0, completed)
                self.assertEqual((root / "output").read_text().splitlines()[-1],
                                 f"report_rc={0 if mode == 'success' else 1}")
                report = (directory.parent / "summary.md").read_text()
                if mode == "success":
                    details = report.split("<summary>vc details</summary>", 1)[1].split("</details>", 1)[0]
                    self.assertIn("| file_remote | `push_initial` |", details)
                    self.assertNotIn("## File remote performance", report)
                else:
                    self.assertIn("**FAILED:**", report)

    def test_republish_old_artifacts_does_not_require_remote_results(self):
        code = step(jobs("nightly-performance.yml")["report"], "Compose nightly report")
        code = code[code.index("remote_args=("):code.index("for suite in $suites;")]
        cases = (("", False, "", True, True), ("123", False, "", False, False),
                 ("123", True, "", True, False), ("123", True, "directory", True, True),
                 ("123", True, "status", True, True), ("123", True, "expected", True, True))
        for source, present, scale, expect_remote, expect_scale in cases:
            with self.subTest(source=source, present=present, scale=scale), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                if present:
                    (root / "nightly-results/remote").mkdir(parents=True)
                if scale == "directory":
                    (root / "nightly-results/remote-1gb").mkdir(parents=True)
                if scale == "status":
                    (root / "nightly-results/remote-1gb.status").write_text("1\n")
                if scale == "expected":
                    (root / "nightly-results/remote-1gb.expected").touch()
                script = 'suites=vc\n' + code + 'printf "%s\\n" "${remote_args[*]}" "$suites"\n'
                completed = subprocess.run(["bash", "-e", "-c", script], cwd=root,
                                           env=dict(os.environ, SOURCE_RUN_ID=source),
                                           capture_output=True, text=True, check=True)
                self.assertEqual("--remote-results-dir" in completed.stdout, expect_remote)
                self.assertEqual("--remote-scale-results-dir" in completed.stdout, expect_scale)
                self.assertEqual("remote" in completed.stdout.splitlines()[-1].split(), expect_remote)


if __name__ == "__main__":
    unittest.main()
