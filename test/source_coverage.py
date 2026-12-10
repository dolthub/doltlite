import argparse
from collections import defaultdict
import json
import os
from pathlib import Path


def write_line_map(amalgamation, offsets, source_dir, staged_dir, output):
    offset = 0
    generated_line = 1
    first = last = source_line = 0
    filename = ""
    matches_source = {}
    with amalgamation.open("rb") as source, offsets.open() as origins, output.open("w") as result:
        for entry in origins:
            target, name, line = entry.rstrip("\n").split("\t")
            if name not in matches_source:
                source_file = source_dir / name
                matches_source[name] = (source_file.is_file() and
                                        source_file.read_bytes().rstrip(b"\n") ==
                                        (staged_dir / name).read_bytes().rstrip(b"\n"))
            if not matches_source[name]:
                continue
            target, line = int(target), int(line)
            while offset < target:
                text = source.readline()
                if not text:
                    raise ValueError(f"Source offset {target} exceeds {amalgamation}")
                offset += len(text)
                generated_line += 1
            if offset != target:
                raise ValueError(f"Source offset {target} is out of order or splits a line")
            if generated_line == last + 1 and name == filename and line == source_line + generated_line - first:
                last = generated_line
                continue
            if filename:
                result.write(f"{first}\t{last}\t{filename}\t{source_line}\n")
            first = last = generated_line
            filename, source_line = name, line
        if not filename:
            raise ValueError(f"No source offsets found in {offsets}")
        result.write(f"{first}\t{last}\t{filename}\t{source_line}\n")


def read_lcov(path):
    with path.open() as trace:
        filename = None
        for entry in trace:
            tag, _, value = entry.rstrip("\n").partition(":")
            if tag == "SF":
                filename, records = Path(value), []
            elif filename is not None:
                if tag == "end_of_record":
                    yield filename, records
                    filename = None
                else:
                    records.append((tag, value))


def line_hits(records):
    hits = {}
    for tag, value in records:
        if tag == "DA":
            line, count, *_ = value.split(",")
            hits[int(line)] = int(count)
    return hits


def read_line_map(line_map):
    origins = {}
    with line_map.open() as ranges:
        for entry in ranges:
            first, last, name, origin = entry.rstrip("\n").split("\t")
            first, last, origin = int(first), int(last), int(origin)
            for generated in range(first, last + 1):
                origins[generated] = name, origin + generated - first
    return origins


def add_fixture_lines(native, fixture, origins):
    mapped_hits = 0
    for generated, (name, line) in origins.items():
        count = fixture.get(generated, 0)
        if count and name in native:
            _, hits = native[name]
            if line in hits:
                hits[line] = max(hits[line], count)
                mapped_hits += 1
    if not mapped_hits:
        raise ValueError("No testfixture hits mapped to native source lines")


def read_functions(coverage, sources):
    with coverage.open() as stream:
        data = json.load(stream)["data"]
    for unit in data:
        for function in unit["functions"]:
            if not function["regions"]:
                continue
            line, _, _, _, _, primary, *_ = function["regions"][0]
            filename = Path(function["filenames"][primary])
            if filename in sources:
                branches = [branch[:6] for branch in function["branches"] if branch[6] == primary]
                yield filename.name, function["name"], line, function["count"], branches


def fixture_hits(coverage, amalgamation, origins):
    functions = defaultdict(list)
    branches = defaultdict(list)
    for _, name, line, count, regions in read_functions(coverage, {amalgamation}):
        source = origins.get(line)
        if source is None:
            continue
        filename, declaration = source
        name = name.rsplit(":", 1)[-1]
        functions[filename, declaration, name].append(count)
        for start, column, end, end_column, yes, no in regions:
            start_origin = origins.get(start)
            if start_origin is None or start_origin[0] != filename:
                continue
            start_line = start_origin[1]
            end_line = start_line + end - start
            if origins.get(end) == (filename, end_line):
                key = (filename, declaration, name, start_line, column, end_line, end_column)
                branches[key].append((yes, no))
    return functions, branches


def add_fixture_functions(filename, records, hits, total, covered):
    declarations = {}
    counts = []
    for index, (tag, value) in enumerate(records):
        if tag == "FN":
            line, name = value.split(",", 1)
            declarations[name] = int(line)
        elif tag == "FNDA":
            count, name = value.split(",", 1)
            counts.append((index, int(count), name))
    if (len(counts) != total or {name for _, _, name in counts} != declarations.keys()
            or len(declarations) != total or sum(count > 0 for _, count, _ in counts) != covered):
        return covered
    for index, count, name in counts:
        key = filename, declarations[name], name.rsplit(":", 1)[-1]
        matches = hits.get(key, ())
        if count == 0 and len(matches) == 1 and matches[0] > 0:
            records[index] = "FNDA", f"{matches[0]},{name}"
            covered += 1
    return covered


def add_fixture_branches(filename, records, branches, hits, total, covered):
    by_line = defaultdict(list)
    for index, (tag, value) in enumerate(records):
        if tag == "BRDA":
            prefix, count = value.rsplit(",", 1)
            line = int(prefix.split(",", 1)[0])
            by_line[line].append((index, prefix, int(count) if count != "-" else 0))
    entries = [entry for line in by_line.values() for entry in line]
    if len(entries) != total or sum(count > 0 for _, _, count in entries) != covered:
        return covered
    for line, native in branches.items():
        lcov = by_line.get(line, ())
        native.sort()
        counts = [count for region in native for count in region[-2:]]
        # LCOV also emits macro branches at the expansion site. Match only
        # lines whose records correspond to the direct branches in source order.
        if counts != [count for _, _, count in lcov] or len({region[0] for region in native}) != len(native):
            continue
        for pair, (column, end, end_column, declaration, name, *_) in enumerate(native):
            matches = hits.get((filename, declaration, name, line, column, end, end_column), ())
            if len(matches) != 1:
                continue
            for (index, prefix, count), fixture_count in zip(lcov[2 * pair:2 * pair + 2], matches[0]):
                if count == 0 and fixture_count > 0:
                    records[index] = "BRDA", f"{prefix},{fixture_count}"
                    covered += 1
    return covered


def percent(covered, total):
    return f"{covered * 100 / total:.2f}" if total else "-"


def write_report(root, directory, native_trace, fixture_trace, amalgamation, line_map,
                 native_regions, fixture_regions, profiles):
    native = {}
    for filename, records in read_lcov(native_trace):
        if filename.parent == root / "src" and filename.suffix == ".c" and filename.is_file():
            hits = line_hits(records)
            if hits:
                native[filename.name] = (records, hits)
    if not native:
        raise ValueError(f"No native C coverage found under {root / 'src'}")

    fixture = next((line_hits(records) for filename, records in read_lcov(fixture_trace)
                    if filename == amalgamation), {})
    if not fixture:
        raise ValueError(f"No testfixture coverage found for {amalgamation}")

    origins = read_line_map(line_map)
    add_fixture_lines(native, fixture, origins)
    fixture_functions, fixture_branches = fixture_hits(fixture_regions, amalgamation, origins)
    native_branches = defaultdict(lambda: defaultdict(list))
    sources = {root / "src" / filename for filename in native}
    for filename, name, declaration, _, branches in read_functions(native_regions, sources):
        name = name.rsplit(":", 1)[-1]
        for start, column, end, end_column, yes, no in branches:
            native_branches[filename][start].append((column, end, end_column, declaration, name, yes, no))

    metrics = (("Line", "Lines"), ("Branch", "Branches"), ("Function", "Functions"))
    totals = [0] * 6
    rows = []
    with (directory / "coverage.lcov").open("w") as trace:
        for filename, (records, hits) in sorted(native.items()):
            path = f"src/{filename}"
            stats = dict(records)
            brh, brf, fnh, fnf = (int(stats.get(tag, 0)) for tag in ("BRH", "BRF", "FNH", "FNF"))
            branches = add_fixture_branches(filename, records, native_branches[filename],
                                            fixture_branches, brf, brh)
            functions = add_fixture_functions(filename, records, fixture_functions, fnf, fnh)
            trace.write(f"SF:{root / path}\n")
            for tag, value in records:
                if tag == "BRH":
                    value = branches
                if tag == "FNH":
                    value = functions
                if tag not in ("DA", "LH", "LF"):
                    trace.write(f"{tag}:{value}\n")
            for line, count in sorted(hits.items()):
                trace.write(f"DA:{line},{count}\n")
            covered = sum(count > 0 for count in hits.values())
            trace.write(f"LH:{covered}\nLF:{len(hits)}\nend_of_record\n")
            counts = [covered, len(hits), branches, brf, functions, fnf]
            totals = [total + count for total, count in zip(totals, counts)]
            rows.append((path, counts))

    header = ["file"]
    for metric, plural in metrics:
        header.extend(f"{plural.lower()}_{suffix}" for suffix in ("covered", "total"))
        header.append(f"{metric.lower()}_percent")

    lines = ["## Native C source coverage", "", "| Metric | Covered | Total | Coverage |",
             "|---|---:|---:|---:|"]
    env = [f"RAW_PROFILES={profiles}", f"SOURCE_FILES={len(rows)}"]
    for index, (metric, plural) in enumerate(metrics):
        covered, total = totals[2 * index:2 * index + 2]
        rate = percent(covered, total)
        lines.append(f"| {plural} | {covered} | {total} | {rate}% |")
        env.extend([f"{plural.upper()}_COVERED={covered}", f"{plural.upper()}_TOTAL={total}",
                    f"{metric.upper()}_PERCENT={rate}"])

    lines.extend(["", f"Merged {profiles} coverage profiles from the Linux correctness jobs.",
                  "Coverage includes Tcl testfixture hits matched to native source lines, functions, and branches.",
                  "", "<details>", f"<summary>Per-file coverage ({len(rows)} files)</summary>", "",
                  "| File | Lines | Branches | Functions |", "|---|---:|---:|---:|"])
    with (directory / "coverage.tsv").open("w") as table:
        print(*header, sep="\t", file=table)
        for path, counts in rows:
            values = [path]
            rates = []
            for covered, total in zip(counts[::2], counts[1::2]):
                rate = percent(covered, total)
                values.extend((covered, total, rate))
                rates.append(f"{rate}%" if total else "-")
            print(*values, sep="\t", file=table)
            lines.append(f"| `{path}` | {' | '.join(rates)} |")
    lines.extend(["", "</details>"])
    (directory / "summary.env").write_text("\n".join(env) + "\n")
    (directory / "summary.md").write_text("\n".join(lines) + "\n")

    failed = False
    for (_, plural), covered, total in zip(metrics, totals[::2], totals[1::2]):
        minimum = os.environ.get(f"DOLTLITE_COVERAGE_MIN_{plural.upper()}")
        if minimum and (not total or 100 * covered / total < float(minimum)):
            print(f"ERROR: {plural.lower()} coverage {percent(covered, total)}% is below {minimum}%")
            failed = True
    return int(failed)


def main():
    parser = argparse.ArgumentParser()
    commands = parser.add_subparsers(dest="command", required=True)
    source_map = commands.add_parser("line-map")
    for name in ("amalgamation", "offsets", "source_dir", "staged_dir", "output"):
        source_map.add_argument(name, type=Path)
    report = commands.add_parser("report")
    for name in ("root", "directory", "native_trace", "fixture_trace", "amalgamation", "line_map",
                 "native_regions", "fixture_regions"):
        report.add_argument(name, type=Path)
    report.add_argument("profiles", type=int)
    args = vars(parser.parse_args())
    command = args.pop("command")
    try:
        if command == "line-map":
            write_line_map(**args)
            return 0
        return write_report(**args)
    except (OSError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    raise SystemExit(main())
