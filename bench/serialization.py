"""Summarize the Rust codec probe's stdout as medians across rotated rounds."""

import csv
import statistics
import sys
from collections import defaultdict


def measurements():
    for line in sys.stdin:
        if line.startswith("codec,"):
            yield line
        elif line.startswith("balance,"):
            _, iteration, layout, density, slices, size = line.strip().split(",")
            sizes[layout, density, slices][int(iteration)] = int(size)


sizes = defaultdict(dict)
rows = csv.DictReader(measurements())
groups = defaultdict(dict)
for row in rows:
    key = row["operation"], row["wire"], row["storage"]
    n = int(row["count"])
    iteration = int(row["round"])
    if iteration in groups[key]:
        sys.exit(f"Duplicate round {iteration} for {key}")
    groups[key][iteration] = (
        1e9 * n / int(row["elapsed_ns"]),
        *(int(row[p]) / 1000 for p in ("p50_ns", "p95_ns", "p99_ns")),
        *(int(row[p]) / n for p in ("cpu_us", "eval_us", "network_bytes")),
        int(row["retained_bytes"]),
        int(row["bucket_bytes"]),
    )

expected = 200 if sizes else 80
if any(layout == "Sparse" for layout, _, _ in sizes):
    points = {
        (str(count), str(slices))
        for slices in (8, 32, 128, 256)
        for count in {1, 2, 4, 8, *((i * slices + 10) // 20 for i in range(1, 21))}
        if count
    }
    expected_sizes = {
        (layout, count, slices)
        for layout in ("Sparse", "Ring")
        for count, slices in points
    }
    if set(sizes) != expected_sizes:
        sys.exit("Missing occupancy measurements")
    expected = 5 * len(expected_sizes)
elif not sizes and any(op.startswith("promote-") for op, _, _ in groups):
    expected = 4 * 3 * 4
if len(groups) != expected or any(set(g) != set(range(1, 6)) for g in groups.values()):
    sys.exit("Expected five complete rounds")
if sizes and (
    len(sizes) * 5 != expected
    or any(set(v) != set(range(1, 6)) for v in sizes.values())
):
    sys.exit("Incomplete sliding balance sizes")

writer = csv.writer(sys.stdout, lineterminator="\n")
writer.writerow(
    [
        "operation",
        "wire",
        "storage",
        "ops_per_sec",
        "p50_us",
        "p95_us",
        "p99_us",
        "cpu_us_per_op",
        "eval_us_per_op",
        "network_bytes_per_op",
        "retained_bytes",
        "bucket_bytes",
        *(["seed_value_bytes"] if sizes else []),
    ]
)
for key, group in sorted(groups.items()):
    columns = zip(*group.values())
    values = [round(statistics.median(c), 2) for c in columns]
    if sizes:
        _, density, slices = key[0].split("-")
        values.append(statistics.median(sizes[key[2], density, slices].values()))
    writer.writerow([*key, *values])
