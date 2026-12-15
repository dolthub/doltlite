#!/usr/bin/env python3

import argparse
import csv
import pathlib
import re
import statistics
import subprocess
import sys
from dataclasses import dataclass

import remote_perf
import speedtest1_compare

SYSBENCH_SUITES = ("int", "textpk", "blobpk", "compositepk")
ALL_SUITES = SYSBENCH_SUITES + ("vc",)
SYSBENCH_INDIVIDUAL_LIMIT = 1.65
SYSBENCH_AVERAGE_LIMIT = 0.75
SYSBENCH_AC_WRITE_INDIVIDUAL_LIMIT = 2.65
SYSBENCH_AC_WRITE_AVERAGE_LIMIT = 2.15
INMEM_DRIFT_SECTIONS = (("Reads", "mem_reads"), ("Writes", "mem_writes"))
DRIFT_WINDOW_DEFAULT = 14
DRIFT_MIN_HISTORY = 5
DRIFT_SECTION_LIMIT = 0.08
DRIFT_SECTION_MIN_DELTA = 0.03
DRIFT_WORKLOAD_LIMIT = 0.15
DRIFT_WORKLOAD_MIN_DELTA = 0.08
SQL_SUMMARY_GROUPS = (
    ("In-memory", (("Reads", "mem_reads"), ("Writes", "mem_writes"))),
    (
        "File-backed",
        (
            ("Reads", "file_reads"),
            ("Writes", "file_writes"),
            ("Autocommit writes", "ac_writes"),
        ),
    ),
)
KEY_SHAPE_GROUPS = (
    ("In-memory", "Reads", "mem_reads"),
    ("In-memory", "Writes", "mem_writes"),
    ("File-backed", "Reads", "file_reads"),
    ("File-backed", "Writes", "file_writes"),
    ("File-backed", "Autocommit reads", "ac_reads"),
    ("File-backed", "Autocommit writes", "ac_writes"),
)
SYSBENCH_SECTIONS = tuple(
    section for _, _, section in KEY_SHAPE_GROUPS
)
SAMPLE_HEADER = (
    "section",
    "test",
    "run",
    "baseline_us",
    "candidate_us",
)


@dataclass(frozen=True)
class Result:
    section: str
    test: str
    baseline_us: int
    candidate_us: int


@dataclass(frozen=True)
class Sample:
    run: int
    baseline_us: int
    candidate_us: int


@dataclass(frozen=True)
class Suite:
    name: str
    results: tuple
    samples: dict
    status: int
    duration_seconds: int


@dataclass(frozen=True)
class HistorySnapshot:
    sections: dict
    workloads: dict


@dataclass(frozen=True)
class DriftMetric:
    kind: str
    section: str
    label: str
    baseline: object
    current: float
    delta: object
    drift_pct: object
    history_count: int
    status: str


@dataclass(frozen=True)
class DriftSummary:
    window: int
    history_count: int
    min_history: int
    enforced: bool
    passed: bool
    sections: tuple
    workloads: tuple
    breached_workloads: tuple
    worst_workload: object


def read_integer(path, description):
    try:
        value = int(path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError) as exc:
        raise ValueError(f"invalid {description}: {path}") from exc
    if value < 0:
        raise ValueError(f"negative {description}: {path}")
    return value


def read_results(path):
    results = []
    try:
        rows = path.read_text(encoding="utf-8").splitlines()
    except OSError as exc:
        raise ValueError(f"unable to read results: {path}") from exc
    for line_number, line in enumerate(rows, 1):
        if line.startswith("# "):
            if results:
                raise ValueError(
                    f"{path}:{line_number}: metadata follows results"
                )
            columns = line[2:].split("\t", 1)
            if len(columns) != 2 or columns[0] not in (
                "suite",
                "producer_id",
            ):
                raise ValueError(
                    f"{path}:{line_number}: invalid result metadata"
                )
            continue
        columns = line.split("\t")
        if len(columns) != 4:
            raise ValueError(
                f"{path}:{line_number}: expected four tab-separated columns"
            )
        section, test, baseline_text, candidate_text = columns
        try:
            baseline = int(baseline_text)
            candidate = int(candidate_text)
        except ValueError as exc:
            raise ValueError(
                f"{path}:{line_number}: timing is not an integer"
            ) from exc
        if not section or not test or baseline <= 0 or candidate < 0:
            raise ValueError(f"{path}:{line_number}: invalid result")
        results.append(Result(section, test, baseline, candidate))
    if not results:
        raise ValueError(f"empty results: {path}")
    if len({(result.section, result.test) for result in results}) != len(
        results
    ):
        raise ValueError(f"duplicate result: {path}")
    return tuple(results)


def read_samples(path):
    samples = {}
    try:
        handle = path.open(newline="", encoding="utf-8")
    except OSError as exc:
        raise ValueError(f"unable to read samples: {path}") from exc
    with handle:
        reader = csv.reader(handle, delimiter="\t")
        try:
            header = tuple(next(reader))
        except StopIteration as exc:
            raise ValueError(f"empty samples: {path}") from exc
        if header != SAMPLE_HEADER:
            raise ValueError(f"unexpected sample header: {path}")
        for line_number, columns in enumerate(reader, 2):
            if len(columns) != 5:
                raise ValueError(
                    f"{path}:{line_number}: expected five columns"
                )
            section, test, run_text, baseline_text, candidate_text = columns
            try:
                sample = Sample(
                    int(run_text),
                    int(baseline_text),
                    int(candidate_text),
                )
            except ValueError as exc:
                raise ValueError(
                    f"{path}:{line_number}: sample is not an integer"
                ) from exc
            if (
                not section
                or not test
                or sample.run <= 0
                or sample.baseline_us < 0
                or sample.candidate_us < 0
            ):
                raise ValueError(f"{path}:{line_number}: invalid sample")
            samples.setdefault((section, test), []).append(sample)
    if not samples:
        raise ValueError(f"no samples: {path}")
    for key, values in samples.items():
        runs = [sample.run for sample in values]
        if runs != list(range(1, len(values) + 1)):
            raise ValueError(f"non-contiguous sample runs for {key}: {path}")
    return {key: tuple(values) for key, values in samples.items()}


def load_suite(results_dir, name):
    results = read_results(results_dir / f"{name}.tsv")
    samples = read_samples(results_dir / f"{name}-samples.tsv")
    result_keys = {(result.section, result.test) for result in results}
    if result_keys != set(samples):
        raise ValueError(f"result/sample workload mismatch for {name}")
    return Suite(
        name=name,
        results=results,
        samples=samples,
        status=read_integer(
            results_dir / f"{name}.status", f"{name} status"
        ),
        duration_seconds=read_integer(
            results_dir / f"{name}.duration", f"{name} duration"
        ),
    )


def median_relative_mad(values):
    median = statistics.median(values)
    if median <= 0:
        return 0.0
    mad = statistics.median(abs(value - median) for value in values)
    return 100.0 * mad / median


def workload_noise(suite, result):
    values = suite.samples[(result.section, result.test)]
    if suite.name == "vc":
        return median_relative_mad(
            [sample.candidate_us for sample in values]
        )
    ratios = []
    for sample in values:
        if sample.baseline_us <= 0:
            raise ValueError(
                f"invalid baseline sample for {suite.name}/"
                f"{result.section}/{result.test}"
            )
        ratios.append(sample.candidate_us / sample.baseline_us)
    return median_relative_mad(ratios)


def sample_count_text(suites, results=None):
    if isinstance(suites, Suite):
        suites = (suites,)
    if results is None:
        counts = sorted(
            {
                len(values)
                for suite in suites
                for values in suite.samples.values()
            }
        )
    else:
        counts = sorted(
            {
                len(suite.samples[(result.section, result.test)])
                for suite, result in results
            }
        )
    if len(counts) == 1:
        return str(counts[0])
    return f"{counts[0]}–{counts[-1]}"


def format_duration(seconds):
    hours, remainder = divmod(seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    if hours:
        return f"{hours}h {minutes}m {seconds}s"
    if minutes:
        return f"{minutes}m {seconds}s"
    return f"{seconds}s"


def format_time(microseconds):
    if microseconds >= 1_000_000:
        return f"{microseconds / 1_000_000:.2f}s"
    if microseconds >= 1_000:
        return f"{microseconds / 1_000:.2f}ms"
    return f"{microseconds}µs"


def escape_markdown(value):
    return value.replace("|", "\\|").replace("`", "\\`")


def individual_limit(result):
    if result.section == "ac_writes":
        return SYSBENCH_AC_WRITE_INDIVIDUAL_LIMIT
    return SYSBENCH_INDIVIDUAL_LIMIT


def average_limit(section):
    if section == "ac_writes":
        return SYSBENCH_AC_WRITE_AVERAGE_LIMIT
    return SYSBENCH_AVERAGE_LIMIT


def section_results(suites, section):
    return tuple(
        (suite, result)
        for suite in suites
        for result in suite.results
        if result.section == section
    )


# Baseline and candidate medians are drawn independently, so runner I/O noise
# moves them apart; the ratio of the paired samples is what survives it.
def paired_ratio(suite, result):
    ratios = sorted(
        sample.candidate_us / sample.baseline_us
        for sample in suite.samples[(result.section, result.test)]
        if sample.baseline_us > 0 and sample.candidate_us >= 0
    )
    return ratios[len(ratios) // 2] if ratios else None


# A section's ratio weights every workload equally. Dividing the summed
# times instead lets the one or two longest workloads decide it.
def mean_paired_ratio(results):
    ratios = []
    for suite, result in results:
        ratio = paired_ratio(suite, result)
        if ratio is None:
            ratio = result.candidate_us / result.baseline_us
        ratios.append(ratio)
    return statistics.mean(ratios)


def result_passes(suite, result):
    limit = individual_limit(result)
    if result.candidate_us / result.baseline_us <= limit:
        return True
    confirmation = paired_ratio(suite, result)
    return confirmation is not None and confirmation <= limit


def section_passes(suites, section):
    for suite in suites:
        results = [
            result for result in suite.results if result.section == section
        ]
        ratios = [
            result.candidate_us / result.baseline_us for result in results
        ]
        if not ratios:
            return False
        if any(not result_passes(suite, result) for result in results):
            return False
        average = float(f"{statistics.mean(ratios):.2f}")
        if average > average_limit(section):
            confirmations = [
                paired_ratio(suite, result) for result in results
            ]
            if any(value is None for value in confirmations):
                return False
            if float(
                f"{statistics.mean(confirmations):.2f}"
            ) > average_limit(section):
                return False
    return True


def split_markdown_row(line):
    stripped = line.strip()
    if not stripped.startswith("|") or not stripped.endswith("|"):
        return None
    return [cell.strip() for cell in stripped[1:-1].split("|")]


def parse_formatted_time_us(text):
    text = text.strip()
    if text.endswith("µs"):
        return float(text[:-2])
    if text.endswith("ms"):
        return float(text[:-2]) * 1_000.0
    if text.endswith("s"):
        return float(text[:-1]) * 1_000_000.0
    return None


def parse_ratio_multiple(text):
    match = re.match(r"^([0-9]+(?:\.[0-9]+)?)×", text.strip())
    if not match:
        return None
    return float(match.group(1))


def parse_paired_ratio_cell(text):
    match = re.search(r"\(paired\s+([0-9]+(?:\.[0-9]+)?)×\)", text)
    if not match:
        return None
    return float(match.group(1))


def parse_history_report(markdown):
    lines = markdown.splitlines()
    sections = {}
    inmem_index = None
    for index, line in enumerate(lines):
        if line.strip() == "### In-memory":
            inmem_index = index
            break
    if inmem_index is None:
        return None

    table_index = inmem_index + 1
    while table_index < len(lines) and not lines[table_index].strip():
        table_index += 1
    if table_index + 2 >= len(lines):
        return None

    headers = split_markdown_row(lines[table_index])
    if not headers or "Operation" not in headers or "Mean multiple" not in headers:
        # Legacy reports before `Mean multiple` used summed-time ratios, which
        # are not comparable to unweighted workload means.
        return None
    operation_col = headers.index("Operation")
    multiple_col = headers.index("Mean multiple")

    label_to_section = dict(INMEM_DRIFT_SECTIONS)
    row_index = table_index + 2
    while row_index < len(lines) and lines[row_index].lstrip().startswith("|"):
        cells = split_markdown_row(lines[row_index])
        if cells and len(cells) > max(operation_col, multiple_col):
            section = label_to_section.get(cells[operation_col])
            ratio = parse_ratio_multiple(cells[multiple_col])
            if section is not None and ratio is not None and ratio > 0:
                sections[section] = ratio
        row_index += 1

    if set(sections) != {section for _, section in INMEM_DRIFT_SECTIONS}:
        return None

    per_suite_workloads = {}
    current_suite = None
    in_table = False
    valid_suites = set(SYSBENCH_SUITES)
    valid_sections = {section for _, section in INMEM_DRIFT_SECTIONS}
    for line in lines:
        stripped = line.strip()
        summary_match = re.match(
            r"^<summary>(\w+) workload details</summary>$", stripped
        )
        if summary_match:
            suite_name = summary_match.group(1)
            current_suite = suite_name if suite_name in valid_suites else None
            in_table = False
            continue
        if stripped == "</details>":
            current_suite = None
            in_table = False
            continue
        if current_suite is None:
            continue
        if stripped.startswith("| Section | Workload |"):
            in_table = True
            continue
        if not in_table:
            continue
        if stripped.startswith("|---"):
            continue
        if not stripped.startswith("|"):
            in_table = False
            continue
        cells = split_markdown_row(line)
        if not cells or len(cells) < 5 or cells[0] not in valid_sections:
            continue
        section = cells[0]
        workload = cells[1].strip("`")
        if not workload:
            continue
        paired = parse_paired_ratio_cell(cells[4])
        if paired is not None and paired > 0:
            ratio = paired
        else:
            try:
                sqlite_us = parse_formatted_time_us(cells[2])
                doltlite_us = parse_formatted_time_us(cells[3])
            except ValueError:
                continue
            if sqlite_us is None or doltlite_us is None or sqlite_us <= 0:
                continue
            ratio = doltlite_us / sqlite_us
        per_suite_workloads.setdefault((section, workload), {})[
            current_suite
        ] = ratio

    workloads = {}
    for key, suite_ratios in per_suite_workloads.items():
        if len(suite_ratios) == len(SYSBENCH_SUITES):
            workloads[key] = statistics.mean(
                suite_ratios[name] for name in SYSBENCH_SUITES
            )

    return HistorySnapshot(sections=sections, workloads=workloads)


def load_history_files(paths, window=DRIFT_WINDOW_DEFAULT):
    snapshots = []
    for path in paths:
        try:
            text = path.read_text(encoding="utf-8")
        except OSError as exc:
            raise ValueError(f"unable to read history report: {path}") from exc
        snapshot = parse_history_report(text)
        if snapshot is not None:
            snapshots.append(snapshot)
            if len(snapshots) >= window:
                break
    return tuple(snapshots)


def load_history_from_git(
    git_dir,
    ref="HEAD",
    report_path="performance-report.md",
    window=DRIFT_WINDOW_DEFAULT,
):
    max_commits = max(window * 3, window + 10)
    log = subprocess.run(
        [
            "git",
            "-C",
            str(git_dir),
            "log",
            "--format=%H",
            "-n",
            str(max_commits),
            ref,
            "--",
            report_path,
        ],
        check=False,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if log.returncode != 0:
        return ()

    snapshots = []
    for commit in log.stdout.splitlines():
        commit = commit.strip()
        if not commit:
            continue
        show = subprocess.run(
            ["git", "-C", str(git_dir), "show", f"{commit}:{report_path}"],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if show.returncode != 0:
            continue
        snapshot = parse_history_report(show.stdout)
        if snapshot is not None:
            snapshots.append(snapshot)
            if len(snapshots) >= window:
                break
    return tuple(snapshots)


def lower_quartile(values):
    ordered = sorted(values)
    return ordered[len(ordered) // 4]


def current_inmem_workload_ratios(sysbench_suites):
    by_key = {}
    valid_sections = {section for _, section in INMEM_DRIFT_SECTIONS}
    for suite in sysbench_suites:
        for result in suite.results:
            if result.section not in valid_sections:
                continue
            ratio = paired_ratio(suite, result)
            if ratio is None:
                ratio = result.candidate_us / result.baseline_us
            by_key.setdefault((result.section, result.test), {})[
                suite.name
            ] = ratio
    averages = {}
    for key, suite_ratios in by_key.items():
        if len(suite_ratios) == len(SYSBENCH_SUITES):
            averages[key] = statistics.mean(
                suite_ratios[name] for name in SYSBENCH_SUITES
            )
    return averages


def build_drift_metric(
    kind,
    section,
    label,
    current,
    history_values,
    min_history,
    rel_limit,
    min_delta,
):
    if len(history_values) < min_history:
        return DriftMetric(
            kind=kind,
            section=section,
            label=label,
            baseline=None,
            current=current,
            delta=None,
            drift_pct=None,
            history_count=len(history_values),
            status="SKIP",
        )
    baseline = lower_quartile(history_values)
    delta = current - baseline
    rel_drift = delta / baseline if baseline > 0 else 0.0
    failed = rel_drift > rel_limit and delta >= min_delta
    return DriftMetric(
        kind=kind,
        section=section,
        label=label,
        baseline=baseline,
        current=current,
        delta=delta,
        drift_pct=rel_drift * 100.0,
        history_count=len(history_values),
        status="FAIL" if failed else "PASS",
    )


def evaluate_inmem_drift(
    suites,
    history,
    window=DRIFT_WINDOW_DEFAULT,
    min_history=DRIFT_MIN_HISTORY,
):
    snapshots = tuple(history[:window])
    by_name = {suite.name: suite for suite in suites}
    sysbench_suites = tuple(by_name[name] for name in SYSBENCH_SUITES)

    section_metrics = []
    for label, section in INMEM_DRIFT_SECTIONS:
        results = section_results(sysbench_suites, section)
        if not results:
            raise ValueError(f"missing results for section: {section}")
        current = mean_paired_ratio(results)
        hist_values = [
            snap.sections[section]
            for snap in snapshots
            if section in snap.sections
        ]
        section_metrics.append(
            build_drift_metric(
                kind="section",
                section=section,
                label=label,
                current=current,
                history_values=hist_values,
                min_history=min_history,
                rel_limit=DRIFT_SECTION_LIMIT,
                min_delta=DRIFT_SECTION_MIN_DELTA,
            )
        )

    workload_averages = current_inmem_workload_ratios(sysbench_suites)
    workload_metrics = []
    for (section, workload), current in sorted(workload_averages.items()):
        hist_values = [
            snap.workloads[(section, workload)]
            for snap in snapshots
            if (section, workload) in snap.workloads
        ]
        workload_metrics.append(
            build_drift_metric(
                kind="workload",
                section=section,
                label=workload,
                current=current,
                history_values=hist_values,
                min_history=min_history,
                rel_limit=DRIFT_WORKLOAD_LIMIT,
                min_delta=DRIFT_WORKLOAD_MIN_DELTA,
            )
        )

    enforced = len(snapshots) >= min_history
    breached_workloads = tuple(
        sorted(
            (m for m in workload_metrics if m.status == "FAIL"),
            key=lambda m: (-m.drift_pct, -m.delta, m.section, m.label),
        )
    )
    evaluated_workloads = [m for m in workload_metrics if m.status != "SKIP"]
    worst_workload = (
        max(
            evaluated_workloads,
            key=lambda m: (m.status == "FAIL", m.drift_pct, m.delta),
        )
        if evaluated_workloads
        else None
    )
    passed = True
    if enforced:
        passed = (
            all(m.status != "FAIL" for m in section_metrics)
            and not breached_workloads
        )

    return DriftSummary(
        window=window,
        history_count=len(snapshots),
        min_history=min_history,
        enforced=enforced,
        passed=passed,
        sections=tuple(section_metrics),
        workloads=tuple(workload_metrics),
        breached_workloads=breached_workloads,
        worst_workload=worst_workload,
    )


def report_passes(
    suites, remote=None, remote_scale=None, speedtest1=None, drift=None
):
    if any(result is not None and not remote_perf.gates_pass(result)
           for result in (remote, remote_scale)):
        return False
    if speedtest1 is not None and speedtest1.status != 0:
        return False
    if drift is not None and not drift.passed:
        return False
    if any(suite.status != 0 for suite in suites):
        return False
    by_name = {suite.name: suite for suite in suites}
    sysbench_suites = tuple(by_name[name] for name in SYSBENCH_SUITES)
    if not all(
        section_passes(sysbench_suites, section)
        for section in SYSBENCH_SECTIONS
    ):
        return False
    return vc_passes(by_name["vc"])


def vc_passes(suite):
    return suite.status == 0 and all(
        result.candidate_us <= result.baseline_us
        for result in suite.results
    )


def render_section_summary(suites, section, prefix, include_counts=True):
    results = section_results(suites, section)
    if not results:
        raise ValueError(f"missing results for section: {section}")
    ratio = mean_paired_ratio(results)
    result = "PASS" if section_passes(suites, section) else "FAIL"
    cells = [prefix]
    if include_counts:
        cells.extend((str(len(results)), sample_count_text(suites, results)))
    cells.extend(
        (
            f"{ratio:.2f}×",
            f"{statistics.median(workload_noise(*item) for item in results):.1f}%",
            f"**{result}**",
        )
    )
    return "| " + " | ".join(cells) + " |"


def render_sql_summary(suites):
    lines = []
    for storage, operations in SQL_SUMMARY_GROUPS:
        lines.extend(
            [
                f"### {storage}",
                "",
                "| Operation | Mean multiple | "
                "Paired-ratio noise | Result |",
                "|---|---:|---:|---|",
            ]
        )
        for operation, section in operations:
            lines.append(
                render_section_summary(
                    suites, section, operation, include_counts=False
                )
            )
        lines.append("")
    return lines


def render_key_shape_breakdown(suites):
    lines = [
        "<details>",
        "<summary>Key-shape and individual-workload breakdown</summary>",
        "",
        "The integer, text, blob, and composite primary-key runs verify "
        "that performance holds across key shapes.",
        "",
        "| Storage | Operation | Key shape | Workloads | Samples/workload | "
        "Mean multiple | Paired-ratio noise | Result |",
        "|---|---|---|---:|---:|---:|---:|---|",
    ]
    for storage, operation, section in KEY_SHAPE_GROUPS:
        for suite in suites:
            prefix = f"{storage} | {operation} | {suite.name}"
            lines.append(
                render_section_summary((suite,), section, prefix)
            )
    lines.append("")
    for suite in suites:
        lines.extend(render_sysbench_details(suite))
    lines.extend(["</details>", ""])
    return lines


def render_sysbench_details(suite):
    lines = [
        "<details>",
        f"<summary>{suite.name} workload details</summary>",
        "",
        "| Section | Workload | SQLite median | DoltLite median | "
        "Ratio | Paired-ratio noise | Result |",
        "|---|---|---:|---:|---:|---:|---|",
    ]
    for result in suite.results:
        ratio = result.candidate_us / result.baseline_us
        passed = result_passes(suite, result)
        status = "PASS" if passed else "FAIL"
        ratio_cell = f"{ratio:.1f}×"
        if passed and ratio > individual_limit(result):
            ratio_cell += f" (paired {paired_ratio(suite, result):.1f}×)"
        lines.append(
            f"| {escape_markdown(result.section)} | "
            f"`{escape_markdown(result.test)}` | "
            f"{format_time(result.baseline_us)} | "
            f"{format_time(result.candidate_us)} | {ratio_cell} | "
            f"{workload_noise(suite, result):.1f}% | {status} |"
        )
    lines.extend(["", "</details>", ""])
    return lines


def render_vc(suite):
    lines = [
        "## Version-control latency",
        "",
        f"Wall time: {format_duration(suite.duration_seconds)}. "
        f"Samples per benchmark: {sample_count_text(suite)}.",
        "",
        "| Benchmark | Median | Ceiling | Ceiling used | MAD | Result |",
        "|---|---:|---:|---:|---:|---|",
    ]
    for result in suite.results:
        used = result.candidate_us / result.baseline_us
        status = "PASS" if used <= 1.0 else "FAIL"
        lines.append(
            f"| `{escape_markdown(result.test)}` | "
            f"{format_time(result.candidate_us)} | "
            f"{format_time(result.baseline_us)} | {used:.1%} | "
            f"{workload_noise(suite, result):.1f}% | {status} |"
        )
    result = "PASS" if vc_passes(suite) else "FAIL"
    lines.extend(["", f"Version-control ceiling result: **{result}**.", ""])
    return lines


def render_speedtest1(suite):
    rows_by_mode = {}
    for result in suite.results:
        rows_by_mode.setdefault(result.section, {})[result.test] = (
            result.baseline_us,
            result.candidate_us,
        )
    lines = [
        "## SQLite speedtest1",
        "",
        "Compares optimized DoltLite against stock SQLite on SQLite's "
        "`speedtest1` benchmark (`--size 100`, `--memdb` and `--journal wal`). "
        f"Wall time: {format_duration(suite.duration_seconds)}. "
        f"Samples per workload: {sample_count_text(suite)}. "
        "Timings are observational.",
        "",
    ]
    lines.extend(
        speedtest1_compare.render_summary_table(
            rows_by_mode,
            baseline_label="SQLite",
            candidate_label="DoltLite",
            ratio_suffix="×",
            ratio_decimals=2,
        )
    )
    lines.append("")
    return lines


def format_drift_cell(metric):
    return f"{metric.drift_pct:+.1f}% ({metric.delta:+.2f}×)"


def render_inmem_drift(drift):
    lines = [
        f"### Rolling {drift.window}-day in-memory drift",
        "",
    ]
    if not drift.enforced:
        lines.extend(
            [
                f"Insufficient rolling baseline history ({drift.history_count} "
                f"of {drift.min_history} required prior `Mean multiple` reports); "
                "drift gate skipped.",
                "",
            ]
        )
        return lines

    lines.extend(
        [
            "Compares today's in-memory paired ratios against the lower "
            f"quartile (25th percentile) of the last {drift.history_count} "
            "nightly reports. Section averages fail above "
            f"+{DRIFT_SECTION_LIMIT * 100:.0f}% (and "
            f"+{DRIFT_SECTION_MIN_DELTA:.2f}×); 4-suite workload averages "
            f"fail above +{DRIFT_WORKLOAD_LIMIT * 100:.0f}% (and "
            f"+{DRIFT_WORKLOAD_MIN_DELTA:.2f}×).",
            "",
            "| Scope | Baseline (p25) | Current | Drift | Result |",
            "|---|---:|---:|---:|---|",
        ]
    )
    for metric in drift.sections:
        lines.append(
            f"| In-memory {metric.label} | {metric.baseline:.2f}× | "
            f"{metric.current:.2f}× | {format_drift_cell(metric)} | "
            f"**{metric.status}** |"
        )
    if drift.breached_workloads:
        for metric in drift.breached_workloads:
            lines.append(
                f"| Workload `{escape_markdown(metric.label)}` "
                f"({escape_markdown(metric.section)}) | "
                f"{metric.baseline:.2f}× | {metric.current:.2f}× | "
                f"{format_drift_cell(metric)} | **{metric.status}** |"
            )
    elif drift.worst_workload is not None:
        metric = drift.worst_workload
        lines.append(
            f"| Worst workload (`{escape_markdown(metric.label)}`) | "
            f"{metric.baseline:.2f}× | {metric.current:.2f}× | "
            f"{format_drift_cell(metric)} | **{metric.status}** |"
        )
    lines.append("")
    return lines


def render_report(
    suites,
    commit,
    run_url,
    generated_at,
    runner,
    remote=None,
    remote_scale=None,
    speedtest1=None,
    drift=None,
):
    overall = (
        "PASS"
        if report_passes(suites, remote, remote_scale, speedtest1, drift=drift)
        else "FAIL"
    )
    by_name = {suite.name: suite for suite in suites}
    lines = [
        "# DoltLite Performance Report",
        "",
        f"> Nightly result: **{overall}**",
        ">",
        f"> Generated: {generated_at}",
        ">",
        f"> Commit: [`{commit}`]"
        f"(https://github.com/dolthub/doltlite/commit/{commit})",
        ">",
        f"> Runner: {runner}",
        ">",
        f"> [GitHub Actions run]({run_url})",
        "",
        "The SQL workloads compare optimized DoltLite against stock SQLite on the "
        "same GitHub-hosted runner, alternating execution order on each repetition. "
        "Version-control sections measure DoltLite latency. Reported timings are medians. "
        "Paired-ratio noise is the median absolute deviation of the paired "
        "DoltLite/SQLite ratios, expressed as a percentage.",
        "",
        "## SQL workload summary",
        "",
        "The primary view aggregates all key shapes and compares DoltLite "
        "with SQLite by storage mode and operation class. Mean multiple is "
        "the average over workloads of each workload's paired "
        "DoltLite/SQLite ratio, so every workload counts equally "
        "whatever its run time.",
        "",
    ]
    sysbench_suites = tuple(by_name[name] for name in SYSBENCH_SUITES)
    lines.extend(render_sql_summary(sysbench_suites))
    lines.extend(
        [
            f"The absolute ceiling is {SYSBENCH_INDIVIDUAL_LIMIT:g}× per ordinary workload "
            f"and {SYSBENCH_AVERAGE_LIMIT:g}× for a section average. Durable autocommit writes "
            f"use {SYSBENCH_AC_WRITE_INDIVIDUAL_LIMIT:g}× and {SYSBENCH_AC_WRITE_AVERAGE_LIMIT:g}× "
            "ceilings respectively. A breach counts only when the "
            "median of the paired ratios exceeds the same ceiling.",
            "",
        ]
    )
    if drift is not None:
        lines.extend(render_inmem_drift(drift))
    lines.extend(render_key_shape_breakdown(sysbench_suites))
    if speedtest1 is not None:
        lines.extend(render_speedtest1(speedtest1))
    lines.extend(render_vc(by_name["vc"]))
    if remote is not None:
        lines.extend(remote_perf.report(remote, collapse_measurements=True).replace(
            "# File remote performance", "## File remote performance", 1
        ).splitlines())
        lines.append("")
    if remote_scale is not None:
        lines.extend(["<details>", "<summary>1 GB file remotes (observational)</summary>", "",
                      "Both database sizes use a fixed 1 MB scattered update and a warm OS cache. "
                      "1 GB timings have no ceiling while a baseline is collected.", ""])
        lines.extend(remote_perf.report(remote_scale).replace(
            "# File remote performance", "### 1 GB file remote performance", 1
        ).splitlines())
        lines.extend(["", "</details>", ""])
    lines.extend(
        [
            "## Reproducing",
            "",
            "The workload definitions live in `test/sysbench_compare*.sh`, "
            "`test/speedtest1_compare.py`, `test/vc_perf_ceiling.sh`, and "
            "`test/remote_perf.py`. The nightly workflow retains "
            "the complete raw samples and generated reports as Actions "
            "artifacts for 30 days.",
            "",
        ]
    )
    return "\n".join(lines)


def parse_args(argv):
    parser = argparse.ArgumentParser()
    parser.add_argument("--results-dir", type=pathlib.Path, required=True)
    parser.add_argument("--remote-results-dir", type=pathlib.Path)
    parser.add_argument("--remote-gates", action="store_true")
    parser.add_argument("--remote-scale-results-dir", type=pathlib.Path)
    parser.add_argument("--speedtest1-results-dir", type=pathlib.Path)
    parser.add_argument("--history-git-dir", type=pathlib.Path)
    parser.add_argument("--history-git-ref", default="HEAD")
    parser.add_argument(
        "--history-report-path", default="performance-report.md"
    )
    parser.add_argument("--history-files", nargs="*", type=pathlib.Path)
    parser.add_argument(
        "--baseline-window", type=int, default=DRIFT_WINDOW_DEFAULT
    )
    parser.add_argument("--commit", required=True)
    parser.add_argument("--run-url", required=True)
    parser.add_argument("--generated-at", required=True)
    parser.add_argument(
        "--runner", default="GitHub Actions ubuntu-latest"
    )
    parser.add_argument("--output", type=pathlib.Path, required=True)
    parser.add_argument("--result-output", type=pathlib.Path)
    args = parser.parse_args(argv)
    if args.remote_gates and args.remote_results_dir is None:
        parser.error("--remote-gates requires --remote-results-dir")
    if args.history_git_dir is not None and args.history_files is not None:
        parser.error(
            "--history-git-dir and --history-files are mutually exclusive"
        )
    if args.baseline_window < 1:
        parser.error("--baseline-window must be at least 1")
    return args


def remove_output(path):
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def main(argv=None):
    args = parse_args(argv)
    outputs = [args.output]
    if args.result_output is not None:
        outputs.append(args.result_output)
    try:
        if len(set(outputs)) != len(outputs):
            raise ValueError("output paths must be distinct")
        for path in outputs:
            remove_output(path)
        suites = [
            load_suite(args.results_dir, name) for name in ALL_SUITES
        ]
        remote = None
        if args.remote_results_dir is not None:
            status = read_integer(args.remote_results_dir.with_name(
                args.remote_results_dir.name + ".status"), "file-remote status")
            remote = remote_perf.read_results(args.remote_results_dir / "results.json")
            if args.remote_gates or remote["configuration"].get("gate_mode"):
                remote = remote_perf.read_gated_results(args.remote_results_dir / "results.json", "absolute")
            if status != 0 and not remote.get("gates", {}).get("failed", False):
                remote["status"] = "failed"
                remote["error"] = remote.get("error", f"benchmark exited with status {status}")
        remote_scale = None
        if args.remote_scale_results_dir is not None:
            directory = args.remote_scale_results_dir
            status = read_integer(directory.with_name(directory.name + ".status"), "1 GB file-remote status")
            remote_scale = remote_perf.read_results(directory / "results.json")
            config = remote_scale["configuration"]
            if (config["rows"] != 1_000_000 or config["delta_rows"] != 1000
                    or config.get("metrics") != "vfs"):
                raise ValueError("1 GB file remotes require a 1 GB fixture, 1 MB delta and resource metrics")
            if status != 0:
                remote_scale["status"] = "failed"
                remote_scale["error"] = remote_scale.get("error", f"benchmark exited with status {status}")
        speedtest1 = None
        if args.speedtest1_results_dir is not None:
            speedtest1 = load_suite(args.speedtest1_results_dir, "speedtest1")
        drift = None
        if args.history_files is not None:
            history = load_history_files(
                args.history_files, window=args.baseline_window
            )
            drift = evaluate_inmem_drift(
                suites, history, window=args.baseline_window
            )
        elif args.history_git_dir is not None:
            history = load_history_from_git(
                args.history_git_dir,
                ref=args.history_git_ref,
                report_path=args.history_report_path,
                window=args.baseline_window,
            )
            drift = evaluate_inmem_drift(
                suites, history, window=args.baseline_window
            )
        report = render_report(
            suites,
            args.commit,
            args.run_url,
            args.generated_at,
            args.runner,
            remote,
            remote_scale,
            speedtest1=speedtest1,
            drift=drift,
        )
        args.output.write_text(report, encoding="utf-8")
        if args.result_output is not None:
            result = (
                "PASS"
                if report_passes(
                    suites, remote, remote_scale, speedtest1, drift=drift
                )
                else "FAIL"
            )
            args.result_output.write_text(f"{result}\n", encoding="utf-8")
    except (OSError, ValueError) as exc:
        for path in outputs:
            try:
                remove_output(path)
            except OSError:
                pass
        print(f"error: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
