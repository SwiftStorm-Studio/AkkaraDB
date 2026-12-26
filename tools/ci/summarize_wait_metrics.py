#!/usr/bin/env python3
"""Summarize inclusive cluster test waits collected by RunIsolatedTest.cmake."""

import csv
import os
import sys
from collections import defaultdict
from pathlib import Path
from xml.parsers import expat


def read_test_times(junit: Path) -> dict[str, float]:
    wall = {}
    if not junit.is_file():
        return wall

    def record_case(name: str, attrs: dict[str, str]) -> None:
        if name == "testcase":
            wall[attrs.get("name", "")] = float(attrs.get("time", "0"))

    def reject_doctype(*_args: object) -> None:
        raise ValueError("DOCTYPE is not supported in CTest results")

    parser = expat.ParserCreate()
    parser.StartElementHandler = record_case
    parser.StartDoctypeDeclHandler = reject_doctype
    with junit.open("rb") as stream:
        parser.ParseFile(stream)
    return wall


def main() -> int:
    if len(sys.argv) != 4:
        print("usage: summarize_wait_metrics.py METRICS_DIR CTEST_XML OUTPUT_MD", file=sys.stderr)
        return 2
    root, junit, output = map(Path, sys.argv[1:])
    try:
        wall = read_test_times(junit)
    except (ValueError, expat.ExpatError) as error:
        print(f"Invalid CTest results: {error}", file=sys.stderr)
        return 1

    tests = defaultdict(lambda: defaultdict(int))
    sites = defaultdict(lambda: defaultdict(int))
    for path in sorted(root.glob("*/*.tsv")):
        test = path.parent.name
        with path.open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream, delimiter="\t"):
                key = (row["kind"], row["file"], row["line"])
                values = {name: int(row.get(name, 0)) for name in
                          ("calls", "polls", "elapsed_us", "sleep_us", "max_us", "timeouts", "aborted", "budget_ms")}
                for target in (tests[test], sites[key]):
                    for name, value in values.items():
                        if name in ("max_us", "budget_ms"):
                            target[name] = max(target[name], value)
                        else:
                            target[name] += value

    lines = ["# Cluster wait metrics", "",
             "Elapsed waits include predicate execution and sleeps. Sleep time measures the polling sleeps directly.",
             "Nested and concurrent waits can overlap.",
             "A timeout is a false result from a wait. Aborted waits exited through an exception.",
             "Processes killed by CTest cannot write their samples.", ""]
    if not tests:
        lines.append("No wait samples were available.")
    else:
        total = sum(t["elapsed_us"] for t in tests.values()) / 1e6
        sleep = sum(t["sleep_us"] for t in tests.values()) / 1e6
        lines += [f"Recorded {len(tests)} tests, {total:.2f} s of inclusive waits and {sleep:.2f} s of polling sleep.", "",
                  "| Test | CTest wall s | Wait s | Sleep s | Calls | Polls | Timeouts | Aborted |",
                  "|---|---:|---:|---:|---:|---:|---:|---:|"]
        for name, t in sorted(tests.items(), key=lambda item: -item[1]["elapsed_us"]):
            duration = f"{wall[name]:.2f}" if name in wall else "–"
            lines.append(f"| {name} | {duration} | {t['elapsed_us'] / 1e6:.2f} | {t['sleep_us'] / 1e6:.2f} | {t['calls']} | "
                         f"{t['polls']} | {t['timeouts']} | {t['aborted']} |")
        lines += ["", "## Largest wait sites", "",
                  "| Kind | Source | Wait s | Sleep s | Max s | Budget s | Calls | Timeouts |",
                  "|---|---|---:|---:|---:|---:|---:|---:|"]
        for (kind, file, line), t in sorted(sites.items(), key=lambda item: -item[1]["elapsed_us"])[:30]:
            source = f"{Path(file).name}:{line}"
            lines.append(f"| {kind} | {source} | {t['elapsed_us'] / 1e6:.2f} | {t['sleep_us'] / 1e6:.2f} | {t['max_us'] / 1e6:.2f} | "
                         f"{t['budget_ms'] / 1e3:.2f} | {t['calls']} | {t['timeouts']} |")
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text("\n".join(lines) + "\n", encoding="utf-8")
    print("\n".join(lines))
    if summary := os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(summary, "a", encoding="utf-8") as stream:
            stream.write("\n".join(lines) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
