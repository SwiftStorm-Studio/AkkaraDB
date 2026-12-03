# AkkaraDB - The all-purpose KV store: blazing fast and reliably durable, scaling from tiny embedded cache to large-scale distributed database
# Copyright (C) 2026 Swift Storm Studio
#
# This Source Code Form is subject to the terms of the Mozilla Public
# License, v. 2.0. If a copy of the MPL was not distributed with this
# file, You can obtain one at http://mozilla.org/MPL/2.0/.

"""Run the range-read matrix with identical executables and distinct native DLLs."""
import argparse
import csv
import itertools
from pathlib import Path
import statistics
import subprocess
import tempfile


def cases(suite):
    if suite == "sst-stage":
        for layer, threads in itertools.product(("sst", "mixed", "l0", "versions"), (1, 16)):
            yield layer, "art", 1, threads, "view", "random", (1, 64, 1024, 4096)
        return
    if suite == "memory-stage":
        for shards, threads in itertools.product((1, 64), (1, 16)):
            for op in ("view", "count"):
                yield "ram", "art", shards, threads, op, "random", (0, 1, 64, 1024, 4096)
        return
    if suite == "count-stage":
        for layer, threads in itertools.product(("sst", "mixed", "versions"), (1, 16)):
            yield layer, "art", 1, threads, "count", "random", (64, 1024, 4096)
        return
    if suite == "core":
        ranges = (0, 1, 16, 64, 256, 1024, 4096, 65536)
        for shards, threads in itertools.product((1, 64), (1, 16)):
            yield "ram", "art", shards, threads, "view", "random", ranges
            yield "ram", "art", shards, threads, "view", "full", (131072,)
        for shards, threads in itertools.product((1, 16, 64), (4, 8)):
            yield "ram", "art", shards, threads, "view", "random", (1, 64, 1024)
        for backend, threads in itertools.product(("art", "skiplist", "bptree", "wormhole"), (1, 16)):
            for layer in ("backend", "memtable", "ram"):
                yield layer, backend, 1, threads, "view", "random", (1, 64, 1024)
        for threads in (1, 16):
            yield "immutables", "art", 1, threads, "view", "random", (1, 64, 1024)
            for layer in ("wal", "wal-sst-memory", "sst-memory", "sst", "mixed", "sst-cold", "l0", "versions"):
                yield layer, "art", 1, threads, "view", "random", (1, 64, 1024, 4096)
            for layer in ("ram", "sst", "mixed", "versions"):
                yield layer, "art", 1, threads, "count", "random", (0, 1, 64, 1024)
            for layer in ("backend", "ram", "sst"):
                yield layer, "art", 1, threads, "copy", "random", (64, 1024)
        for pattern in ("same", "disjoint", "writer", "empty"):
            yield "ram", "art", 64, 16, "view", pattern, (0,) if pattern == "empty" else (64, 1024)
        return
    if suite == "points":
        for threads in (1, 16):
            for layer, op in (("ram", "get"), ("ram", "getInto"), ("ram", "put"), ("wal-sst-memory", "get"),
                              ("sst", "get"), ("sst", "getInto"), ("ram", "tx")):
                yield layer, "art", 64, threads, op, "random", (1,)
        yield "sst-memory", "art", 64, 1, "flush", "full", (131072,)
        return


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("sst-stage", "memory-stage", "count-stage", "core", "points"))
    parser.add_argument("csv", type=Path)
    parser.add_argument("variants", nargs="+", type=Path, help="Directories with the benchmark and its native library")
    parser.add_argument("--milliseconds", type=int, default=120)
    parser.add_argument("--start-case", type=int, default=1, help="First case to run, using 1-based numbering")
    parser.add_argument("--end-case", type=int, help="Last case to run, inclusive")
    args = parser.parse_args()
    suite_cases = list(cases(args.suite))
    last = len(suite_cases) if args.end_case is None else args.end_case
    if args.milliseconds < 1 or not 1 <= args.start_case <= last <= len(suite_cases):
        parser.error("milliseconds and case numbers must be in range")

    groups = []
    with args.csv.open("w", newline="") as output:
        writer = None
        for case_index in range(args.start_case - 1, last):
            layer, backend, shards, threads, op, pattern, rows = suite_cases[case_index]
            variants = args.variants if case_index % 2 == 0 else list(reversed(args.variants))
            for variant in variants:
                program = next((variant.resolve() / name for name in (
                    "range-read.exe", "range-read", "akkaradb_akkengine_range_read_benchmark.exe", "akkaradb_akkengine_range_read_benchmark"
                ) if (variant / name).is_file()), None)
                if program is None:
                    raise FileNotFoundError(f"range benchmark executable is missing in {variant}")
                with tempfile.TemporaryDirectory(prefix="akkara-range-") as temp:
                    command = [str(program), layer, backend, str(shards), str(threads), str(args.milliseconds),
                               op, pattern, str(Path(temp) / "db"), *map(str, rows)]
                    result = subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True)
                parsed = list(csv.DictReader(result.stdout.splitlines()))
                if len(parsed) != 7 * len(rows):
                    raise RuntimeError(f"unexpected sample count for {command}")
                fields = list(parsed[0])
                if writer is None:
                    writer = csv.DictWriter(output, fieldnames=["variant", *fields])
                    writer.writeheader()
                for row in parsed:
                    writer.writerow({"variant": variant.name, **row})
                output.flush()
                dimensions = fields[:7]
                for _, group in itertools.groupby(parsed, key=lambda row: row["range_rows"]):
                    group = list(group)
                    medians = {field: statistics.median(float(row[field]) for row in group)
                               for field in fields[8:] if field != "checksum"}
                    groups.append({"variant": variant.name, **{field: group[0][field] for field in dimensions}, **medians})
            print(f"{args.suite} {case_index + 1}: {layer} {backend} {shards}/{threads} {op} {pattern}", flush=True)
    with args.csv.with_stem(args.csv.stem + "-median").open("w", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(groups[0]))
        writer.writeheader()
        writer.writerows(groups)


if __name__ == "__main__":
    main()
