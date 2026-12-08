import argparse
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


def add_fixture_hits(native, fixture, line_map):
    mapped_hits = 0
    with line_map.open() as ranges:
        for entry in ranges:
            first, last, name, origin = entry.rstrip("\n").split("\t")
            if name not in native:
                continue
            first, last, origin = int(first), int(last), int(origin)
            _, hits = native[name]
            for generated in range(first, last + 1):
                line = origin + generated - first
                count = fixture.get(generated, 0)
                if count and line in hits:
                    hits[line] = max(hits[line], count)
                    mapped_hits += 1
    if not mapped_hits:
        raise ValueError(f"No testfixture hits mapped to native source lines using {line_map}")


def percent(covered, total):
    return f"{covered * 100 / total:.2f}" if total else "-"


def write_report(root, directory, native_trace, fixture_trace, amalgamation, line_map, profiles):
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

    add_fixture_hits(native, fixture, line_map)

    metrics = (("Line", "Lines"), ("Branch", "Branches"), ("Function", "Functions"))
    totals = [0] * 6
    rows = []
    with (directory / "coverage.lcov").open("w") as trace:
        for filename, (records, hits) in sorted(native.items()):
            path = f"src/{filename}"
            trace.write(f"SF:{root / path}\n")
            for tag, value in records:
                if tag not in ("DA", "LH", "LF"):
                    trace.write(f"{tag}:{value}\n")
            for line, count in sorted(hits.items()):
                trace.write(f"DA:{line},{count}\n")
            covered = sum(count > 0 for count in hits.values())
            trace.write(f"LH:{covered}\nLF:{len(hits)}\nend_of_record\n")
            stats = dict(records)
            counts = [covered, len(hits), *(int(stats.get(tag, 0)) for tag in ("BRH", "BRF", "FNH", "FNF"))]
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
                  "Line coverage includes mapped Tcl testfixture hits. Branch and function coverage use native binaries.",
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
    for name in ("root", "directory", "native_trace", "fixture_trace", "amalgamation", "line_map"):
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
