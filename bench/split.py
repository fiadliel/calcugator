"""Combine the untimed hash counters and four rotated timing rounds."""

import csv
import statistics
import sys
from collections import defaultdict

layouts = ("Baseline", "Terms", "Policy", "Fields")
operations = {"sweep16", "rotate-s256"}
operations.update(
    f"{op}{n}"
    for op in ("reserve", "renew", "replay", "settle", "settled")
    for n in (1, 8)
)
operations.update(
    f"{op}-s{n}"
    for op in ("reserve", "settle", "usage", "deny-first", "deny-half", "deny-all")
    for n in (2, 64, 256)
)
expected = {(op, layout) for op in operations for layout in layouts}
traffic = {}
rounds = defaultdict(dict)

for row in csv.reader(sys.stdin):
    if not row or row[0] not in ("hash", "split"):
        continue
    if row[0] == "hash":
        _, layout, op, count, reads, writes, got, put = row
        key = op, layout
        if key in traffic:
            sys.exit(f"Duplicate hash counters for {key}")
        traffic[key] = [int(x) / int(count) for x in (reads, writes, got, put)]
    else:
        _, run, layout, op, count, *stats = row
        key = op, layout
        if run in rounds[key]:
            sys.exit(f"Duplicate round {run} for {key}")
        elapsed, p50, p95, p99, cpu, lua, memory, aof, repl = map(int, stats)
        n = int(count)
        rounds[key][run] = (
            1e9 * n / elapsed,
            p50 / 1000,
            p95 / 1000,
            p99 / 1000,
            cpu / n,
            lua / n,
            memory,
            aof / n,
            repl / n,
        )
    if int(count) != (32 if op == "sweep16" else 512):
        sys.exit(f"Unexpected sample count for {key}")

if set(traffic) != expected or set(rounds) != expected:
    sys.exit("Expected all four layouts and 30 operations")
if any(set(group) != {"1", "2", "3", "4"} for group in rounds.values()):
    sys.exit("Expected four complete rounds")

writer = csv.writer(sys.stdout, lineterminator="\n")
writer.writerow(
    [
        "operation",
        "layout",
        "ops_per_sec",
        "p50_us",
        "p95_us",
        "p99_us",
        "cpu_us_per_op",
        "eval_us_per_op",
        "namespace_bytes",
        "aof_bytes_per_op",
        "repl_bytes_per_op",
        "hgets_per_op",
        "hsets_per_op",
        "hget_value_bytes_per_op",
        "hset_value_bytes_per_op",
    ]
)
for key in sorted(expected):
    values = [statistics.median(col) for col in zip(*rounds[key].values())]
    writer.writerow([*key, *(round(x, 2) for x in values + traffic[key])])
