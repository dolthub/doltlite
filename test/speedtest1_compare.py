#!/usr/bin/env python3
"""Paired runner and parser for SQLite's speedtest1 benchmark."""

import argparse
import dataclasses
import json
import os
import pathlib
import re
import statistics
import subprocess
import sys
import tempfile

CACHE_PAGES = 16384
MODES = ("memdb", "wal")
MODE_LABELS = {
    "memdb": "`--memdb`",
    "wal": "`--journal wal`",
}
DEFAULT_TESTSET_ORDER = (
    "main",
    "orm",
    "cte",
    "json",
    "fp",
    "parsenumber",
    "orindex",
    "star",
    "app",
)

BEGIN_TESTSET_RE = re.compile(r'^\s*Begin testset "([^"]+)"\s*$')
TOTAL_RE = re.compile(r"^\s*TOTAL\.+\s+(\d+)\.(\d{3})s\s*$")
TEST_LINE_RE = re.compile(r"^\s*(\d+)\s+-\s+(.*?)\s+(\d+)\.(\d{3})s\s*$")


@dataclasses.dataclass(frozen=True)
class TestCaseTiming:
    testset: str
    code: int
    name: str
    us: int


@dataclasses.dataclass(frozen=True)
class ParsedRun:
    testset_order: tuple
    testsets: dict
    tests: tuple
    total_us: int


def parse_speedtest1_output(text):
    current_testset = "main"
    testset_order = []
    testset_us = {}
    tests = []
    total_us = None

    for line in text.splitlines():
        begin_match = BEGIN_TESTSET_RE.match(line)
        if begin_match:
            current_testset = begin_match.group(1)
            continue

        total_match = TOTAL_RE.match(line)
        if total_match:
            total_us = (
                int(total_match.group(1)) * 1000 + int(total_match.group(2))
            ) * 1000
            continue

        test_match = TEST_LINE_RE.match(line)
        if test_match:
            code = int(test_match.group(1))
            name = test_match.group(2).rstrip(".").strip()
            us = (
                int(test_match.group(3)) * 1000 + int(test_match.group(4))
            ) * 1000
            if current_testset not in testset_us:
                testset_order.append(current_testset)
                testset_us[current_testset] = 0
            testset_us[current_testset] += us
            tests.append(TestCaseTiming(current_testset, code, name, us))

    if not tests or total_us is None:
        raise ValueError("incomplete speedtest1 output: missing tests or TOTAL")

    return ParsedRun(
        testset_order=tuple(testset_order),
        testsets=testset_us,
        tests=tuple(tests),
        total_us=total_us,
    )


def build_command(binary, mode, size, db_path=None):
    options = ["--size", str(size), "--cachesize", str(CACHE_PAGES)]
    if mode == "memdb":
        return [str(binary), "--memdb", *options]
    if mode == "wal":
        if db_path is None:
            raise ValueError("wal mode requires a database path")
        return [str(binary), "--journal", "wal", *options, str(db_path)]
    raise ValueError(f"unsupported speedtest1 mode: {mode}")


def run_once(binary, mode, size, command_runner=subprocess.run):
    if mode == "wal":
        with tempfile.TemporaryDirectory(prefix="speedtest1-wal-") as tmpdir:
            cmd = build_command(
                binary, mode, size, pathlib.Path(tmpdir) / "speedtest1.db"
            )
            completed = command_runner(
                cmd,
                capture_output=True,
                text=True,
                check=False,
            )
    else:
        cmd = build_command(binary, mode, size)
        completed = command_runner(
            cmd,
            capture_output=True,
            text=True,
            check=False,
        )
    if completed.returncode != 0:
        stderr = (completed.stderr or "").strip()
        raise RuntimeError(
            f"speedtest1 failed (exit {completed.returncode}): {' '.join(cmd)}"
            + (f"\n{stderr}" if stderr else "")
        )
    return parse_speedtest1_output(completed.stdout)


def measure_mode(
    baseline_bin,
    candidate_bin,
    mode,
    size,
    runs,
    command_runner=subprocess.run,
):
    testset_order = None
    testset_samples = {}
    test_keys = None
    test_samples = {}
    total_samples = []

    for run_index in range(1, runs + 1):
        order = (
            ("baseline", "candidate")
            if run_index % 2 == 1
            else ("candidate", "baseline")
        )
        parsed = {}
        for arm in order:
            binary = baseline_bin if arm == "baseline" else candidate_bin
            parsed[arm] = run_once(
                binary, mode, size, command_runner=command_runner
            )

        base_run = parsed["baseline"]
        cand_run = parsed["candidate"]
        if base_run.testset_order != cand_run.testset_order:
            raise ValueError(
                f"speedtest1 testset mismatch in {mode}: "
                f"{base_run.testset_order} != {cand_run.testset_order}"
            )
        if testset_order is None:
            testset_order = base_run.testset_order
            for name in testset_order:
                testset_samples[name] = []
        elif base_run.testset_order != testset_order:
            raise ValueError(
                f"speedtest1 testset order changed across runs in {mode}"
            )

        for name in testset_order:
            testset_samples[name].append(
                (run_index, base_run.testsets[name], cand_run.testsets[name])
            )
        total_samples.append((run_index, base_run.total_us, cand_run.total_us))

        run_test_keys = tuple(
            (idx, item.testset, item.code, item.name)
            for idx, item in enumerate(base_run.tests)
        )
        cand_test_keys = tuple(
            (idx, item.testset, item.code, item.name)
            for idx, item in enumerate(cand_run.tests)
        )
        if run_test_keys == cand_test_keys:
            if test_keys is None:
                test_keys = run_test_keys
                for key in test_keys:
                    test_samples[key] = []
            if run_test_keys == test_keys:
                for key, b_item, c_item in zip(
                    test_keys, base_run.tests, cand_run.tests
                ):
                    test_samples[key].append((run_index, b_item.us, c_item.us))

    testset_medians = {}
    for name in testset_order:
        base_vals = [b for _run, b, _c in testset_samples[name]]
        cand_vals = [c for _run, _b, c in testset_samples[name]]
        testset_medians[name] = (
            int(round(statistics.median(base_vals))),
            int(round(statistics.median(cand_vals))),
        )

    test_medians = []
    if test_keys:
        for key in test_keys:
            _idx, testset, code, name = key
            base_vals = [b for _run, b, _c in test_samples[key]]
            cand_vals = [c for _run, _b, c in test_samples[key]]
            test_medians.append(
                {
                    "testset": testset,
                    "code": code,
                    "name": name,
                    "baseline_us": int(round(statistics.median(base_vals))),
                    "candidate_us": int(round(statistics.median(cand_vals))),
                }
            )

    total_median = (
        int(round(statistics.median([b for _run, b, _c in total_samples]))),
        int(round(statistics.median([c for _run, _b, c in total_samples]))),
    )

    return {
        "mode": mode,
        "testset_order": testset_order,
        "testset_medians": testset_medians,
        "testset_samples": testset_samples,
        "test_medians": test_medians,
        "total_median": total_median,
        "total_samples": total_samples,
    }


def format_ms(microseconds):
    if microseconds is None or microseconds < 0:
        return "invalid"
    ms = microseconds / 1000.0
    if abs(ms - round(ms)) < 1e-6:
        return f"{int(round(ms)):,}"
    return f"{ms:,.2f}"


def format_ratio(baseline_us, candidate_us, suffix="x", decimals=3):
    if baseline_us is None or candidate_us is None or baseline_us <= 0 or candidate_us < 0:
        return "invalid"
    return f"{candidate_us / baseline_us:.{decimals}f}{suffix}"


def ordered_modes(modes):
    known = [mode for mode in MODES if mode in modes]
    extra = sorted(mode for mode in modes if mode not in MODES)
    return tuple(known + extra)


def ordered_testsets(testsets):
    known = [name for name in DEFAULT_TESTSET_ORDER if name in testsets]
    extra = sorted(name for name in testsets if name not in DEFAULT_TESTSET_ORDER)
    return tuple(known + extra)


def render_summary_table(
    rows_by_mode,
    baseline_label="Base",
    candidate_label="Cand",
    ratio_suffix="x",
    ratio_decimals=3,
):
    """Render a compact Markdown summary table across speedtest1 modes.

    rows_by_mode maps mode -> {testset: (baseline_us, candidate_us)}.
    """
    modes = ordered_modes(rows_by_mode.keys())
    if not modes:
        return []

    all_testsets = set()
    for mode in modes:
        all_testsets.update(rows_by_mode[mode].keys())
    testsets = ordered_testsets(all_testsets)

    header = ["Testset"]
    align = ["---"]
    for mode in modes:
        label = MODE_LABELS.get(mode, f"`{mode}`")
        header.extend(
            [
                f"{label} {baseline_label} (ms)",
                f"{label} {candidate_label} (ms)",
                f"{label} Ratio",
            ]
        )
        align.extend(["---:", "---:", "---:"])

    lines = [
        "| " + " | ".join(header) + " |",
        "|" + "|".join(align) + "|",
    ]

    totals = {mode: [0, 0, True] for mode in modes}
    for testset in testsets:
        cells = [f"`{testset}`"]
        for mode in modes:
            pair = rows_by_mode[mode].get(testset)
            if pair is None:
                cells.extend(["—", "—", "—"])
                totals[mode][2] = False
            else:
                base_us, cand_us = pair
                cells.extend(
                    [
                        format_ms(base_us),
                        format_ms(cand_us),
                        format_ratio(
                            base_us,
                            cand_us,
                            suffix=ratio_suffix,
                            decimals=ratio_decimals,
                        ),
                    ]
                )
                if base_us > 0 and cand_us >= 0:
                    totals[mode][0] += base_us
                    totals[mode][1] += cand_us
                else:
                    totals[mode][2] = False
        lines.append("| " + " | ".join(cells) + " |")

    total_cells = ["**TOTAL**"]
    for mode in modes:
        base_sum, cand_sum, valid = totals[mode]
        if valid and base_sum > 0:
            total_cells.extend(
                [
                    f"**{format_ms(base_sum)}**",
                    f"**{format_ms(cand_sum)}**",
                    f"**{format_ratio(base_sum, cand_sum, suffix=ratio_suffix, decimals=ratio_decimals)}**",
                ]
            )
        else:
            total_cells.extend(["—", "—", "—"])
    lines.append("| " + " | ".join(total_cells) + " |")
    return lines


def render_markdown(
    measurements,
    size,
    runs,
    baseline_label="Baseline",
    candidate_label="Candidate",
):
    rows_by_mode = {
        item["mode"]: item["testset_medians"] for item in measurements
    }
    lines = [
        "### SQLite speedtest1",
        "",
        f"Paired interleaved runs: {runs} per mode (`--size {size} --cachesize {CACHE_PAGES}`).",
        "",
    ]
    lines.extend(
        render_summary_table(
            rows_by_mode,
            baseline_label=baseline_label,
            candidate_label=candidate_label,
            ratio_suffix="x",
            ratio_decimals=3,
        )
    )
    lines.append("")
    return "\n".join(lines)


def write_results_tsv(path, measurements):
    lines = []
    for item in measurements:
        mode = item["mode"]
        for testset in item["testset_order"]:
            base_us, cand_us = item["testset_medians"][testset]
            lines.append(f"{mode}\t{testset}\t{base_us}\t{cand_us}")
    pathlib.Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_samples_tsv(path, measurements):
    lines = ["section\ttest\trun\tbaseline_us\tcandidate_us"]
    for item in measurements:
        mode = item["mode"]
        for testset in item["testset_order"]:
            for run_index, base_us, cand_us in item["testset_samples"][testset]:
                lines.append(
                    f"{mode}\t{testset}\t{run_index}\t{base_us}\t{cand_us}"
                )
    pathlib.Path(path).write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_json(path, measurements, args):
    payload = {
        "configuration": {
            "size": args.size,
            "cache_pages": CACHE_PAGES,
            "runs": args.runs,
            "modes": [item["mode"] for item in measurements],
            "baseline_label": args.baseline_label,
            "candidate_label": args.candidate_label,
        },
        "modes": {
            item["mode"]: {
                "testset_order": list(item["testset_order"]),
                "testsets": {
                    name: {
                        "baseline_us": item["testset_medians"][name][0],
                        "candidate_us": item["testset_medians"][name][1],
                        "samples": [
                            {
                                "run": run_idx,
                                "baseline_us": b,
                                "candidate_us": c,
                            }
                            for run_idx, b, c in item["testset_samples"][name]
                        ],
                    }
                    for name in item["testset_order"]
                },
                "tests": item["test_medians"],
                "total": {
                    "baseline_us": item["total_median"][0],
                    "candidate_us": item["total_median"][1],
                    "samples": [
                        {
                            "run": run_idx,
                            "baseline_us": b,
                            "candidate_us": c,
                        }
                        for run_idx, b, c in item["total_samples"]
                    ],
                },
            }
            for item in measurements
        },
    }
    pathlib.Path(path).write_text(
        json.dumps(payload, indent=2) + "\n", encoding="utf-8"
    )


def parse_modes(value):
    modes = tuple(part.strip() for part in value.split(",") if part.strip())
    if not modes:
        raise ValueError("at least one mode is required")
    invalid = [mode for mode in modes if mode not in MODES]
    if invalid:
        raise ValueError(
            f"unsupported speedtest1 mode(s): {', '.join(invalid)}"
        )
    if len(set(modes)) != len(modes):
        raise ValueError("duplicate mode in --modes")
    return modes


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Run paired SQLite speedtest1 comparisons across memdb and wal modes"
    )
    parser.add_argument("--baseline", required=True, help="Baseline speedtest1 binary")
    parser.add_argument("--candidate", required=True, help="Candidate speedtest1 binary")
    parser.add_argument("--size", type=int, default=100, help="speedtest1 --size parameter")
    parser.add_argument("--runs", type=int, default=3, help="Paired interleaved repetitions")
    parser.add_argument(
        "--modes",
        default="memdb,wal",
        help="Comma-separated modes to run (memdb,wal)",
    )
    parser.add_argument("--baseline-label", default="Base")
    parser.add_argument("--candidate-label", default="Cand")
    parser.add_argument("--output", default=os.environ.get("BENCH_RESULTS_OUTPUT"))
    parser.add_argument(
        "--samples-output", default=os.environ.get("BENCH_SAMPLES_OUTPUT")
    )
    parser.add_argument("--json-output")
    args = parser.parse_args(argv)

    if args.size < 1:
        parser.error("--size must be at least 1")
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    try:
        modes = parse_modes(args.modes)
    except ValueError as exc:
        parser.error(str(exc))

    try:
        measurements = [
            measure_mode(
                args.baseline,
                args.candidate,
                mode,
                args.size,
                args.runs,
            )
            for mode in modes
        ]
        if args.output:
            write_results_tsv(args.output, measurements)
        if args.samples_output:
            write_samples_tsv(args.samples_output, measurements)
        if args.json_output:
            write_json(args.json_output, measurements, args)
        report = render_markdown(
            measurements,
            args.size,
            args.runs,
            baseline_label=args.baseline_label,
            candidate_label=args.candidate_label,
        )
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    sys.stdout.write(report)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
