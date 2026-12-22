# Scaling PostgreSQL leases

On this machine, start with four concurrent writers for one hot tenant
and 16 for a mix of tenants. A 32-writer pool can trade latency for
throughput on independent budgets. Reserve capacity for cleanup as well.

The best median in this experiment was **15,661 settlements/s** with
32 independent writers, four clock rows and cached ID timestamps.
This is a measurement of one primary and one single-threaded load generator.
It leaves the hardware limit and multi-primary efficiency open.

## Where contention starts

Each lease reserves ten allowance units and a concurrency slot, then
settles seven and releases the slot. The table shows median completed
leases per second and full lifecycle p99 in milliseconds with fresh
issuance and four clock rows.

| Writers | Shared/s | p99 | Skewed/s | p99 | Independent/s | p99 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2,436 | 0.47 | 2,386 | 0.49 | 2,442 | 0.47 |
| 4 | 5,728 | 0.86 | 6,064 | 0.83 | 6,239 | 0.79 |
| 8 | 5,891 | 1.58 | 8,961 | 1.20 | 9,272 | 1.10 |
| 16 | 5,765 | 3.12 | 11,899 | 2.15 | 12,513 | 1.69 |
| 32 | 5,354 | 8.62 | 12,021 | 7.56 | 13,439 | 3.51 |
| 64 | 4,357 | 19.20 | 10,503 | 24.97 | 12,624 | 7.06 |
| 128 | 3,421 | 40.73 | 8,453 | 49.52 | 10,146 | 31.42 |

One tenant shares both payers. Independent writers each own a tenant.
In the skewed case, each writer sends 80% of its requests to four hot
tenants and divides the rest evenly among 60 others. This is a deterministic
stress case. No production traffic trace was available.

- With a single tenant, moving from four to eight writers gained 3% and
  almost doubled p99. At 32 writers, 95% of sampled active sessions were
  waiting on a lock. Splitting unrelated tenants across primaries cannot
  remove the common budget lock.
- Under skew, going from 16 to 32 writers gained 1% while p99 rose from
  2.15 to 7.56 ms. With independent payers the gain was 7%.
- At 32 independent writers, fresh issuance used about 7.0 backend CPU
  cores, 0.88 client cores and 22 MB/s of WAL. Just 27% of pooled sessions
  were active in PostgreSQL at sample time despite nearly all connections
  being checked out. A larger pool alone did little to improve capacity.
  Test multiple load generators before interpreting the plateau as a
  primary limit.

### Partitioning the payers

At 128 writers with four clock rows and fresh issuance, the same primary
served the following number of disjoint tenant budgets. Each writer
always used the same tenant. Locks are the share of active backend
samples with PostgreSQL wait type `Lock`.

| Tenants | Settled/s | p99 ms | Locks |
| ---: | ---: | ---: | ---: |
| 1 | 3,421 | 40.73 | 98.8% |
| 4 | 7,896 | 18.07 | 95.7% |
| 16 | 10,768 | 16.23 | 63.3% |
| 64 | 9,752 | 27.46 | 83.2% |
| 128 | 10,146 | 31.42 | 85.9% |

Distributing load across more than 16 tenants failed to help at this
concurrency. All tenants still shared one clock and one primary. A sharding
test should route all payers in a lease, its receipt, retries and cleanup
to the same shard. A common parent budget would need its own strategy,
such as delegating bounded grants to the shards.

### Clock rows

All layouts read the largest committed timestamp across the namespace and
conditionally advance the backend's assigned row. These runs used independent
tenants and cached issuance. Lock samples include all heavyweight locks.
The counters do not identify which table caused a wait.

| Rows | 16 writers/s | p99 ms | Locks | 64 writers/s | p99 ms | Locks |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 7,893 | 4.75 | 79.4% | 4,868 | 27.81 | 95.6% |
| 4 | 14,423 | 1.70 | 2.2% | 13,740 | 8.37 | 56.4% |
| 16 | 14,845 | 1.42 | 0.0% | 13,747 | 6.68 | 3.1% |
| 64 | 14,465 | 1.65 | 0.0% | 13,653 | 6.47 | 0.0% |

Four rows are a reasonable default here. At 64 writers, moving to 16 rows
cut p99 by 20% and reduced observed lock waits with almost identical
throughput. Moving to 64 rows added little. The full lifecycle includes
more work than the [isolated clock test](postgres-clock.md).

### Issuance and allocation

The cached variant calls `issue` once per writer per second, measured
from the start of the call. Every attempt gets a unique nonce and uses
the sampled timestamp unchanged. Cache state resets between measurement
intervals. For a cached ID, part of the 60-second first-use window has
already elapsed. Issuance caching is confined to this experiment.

| Independent writers | Fresh/s | Allocations | Bytes | Cached/s | Allocations | Bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 2,442 | 206 | 28462 | 2,940 | 171 | 22718 |
| 4 | 6,239 | 204 | 28390 | 7,287 | 170 | 22567 |
| 8 | 9,272 | 204 | 28411 | 11,123 | 170 | 22551 |
| 16 | 12,513 | 204 | 28382 | 14,423 | 170 | 22538 |
| 32 | 13,439 | 204 | 28340 | 15,661 | 170 | 22562 |
| 64 | 12,624 | 204 | 28365 | 13,740 | 170 | 22636 |
| 128 | 10,146 | 204 | 28421 | 8,997 | 171 | 22915 |

At 32 writers caching raised throughput by 17% and reduced Rust allocation
traffic by 20%. At 128 it lowered throughput. These measurements include
the driver, monitoring, sampling buffers and pool. They count cumulative
allocation calls and bytes per completed lease, with integer division.

## Sustained traffic and sweeper starvation

With 32 writers and a pool of 32 connections, a sweep call repeatedly
took the entire 15-second measurement interval, even before anything
was due. Adding one spare pool connection allowed cleanup to make
progress. Both runs used four clock rows, skewed payers, cached IDs,
and a single sweeper in the same process.

| Pool size | Settlements in 90 s | Swept | Overdue at end | Checkpoints | Receipt autovacuums |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 32 | 901,444 | 1,536 | 345,724 | 2 | 8 |
| 33 | 877,927 | 338,782 | 5,657 | 4 | 9 |

The larger pool reduced the overdue count by 98%. In the last 15 seconds
it sustained 8,205 settlements/s with 15.93 ms p99, down from 11,417/s
with 9.97 ms p99 in the first interval. Some decline preceded cleanup.
The runs had different maintenance schedules, so the difference cannot
be attributed entirely to sweeping. The backlog includes bursts of
receipts due together because writers reused timestamps. All measured
leases settled successfully. This experiment measured terminal receipt
deletion, not recovery of abandoned slots.

Reserve capacity explicitly in deployment, for example by giving sweepers
a separate small pool in the same namespace. Extra capacity in a shared
pool can be consumed by additional writers. Monitor overdue count and age
as well as individual call latency. [Sweep timings](scale-cleanup.txt)
include pool checkout and SQL execution together. The first entry in
each group is warmup. The [index probe](indexes.md) separately measures
candidate selection and locking.

## Narrow index and terminal cleanup

The preceding baseline used the wide index and locked every payer.
A follow-up with `mise run postgres:scale -- spare` used the [narrow
index](indexes.md) and deleted terminal receipts in bulk without payer
locks. The application sweeper shared a 33-connection pool with 32 writers.
The [90-second run](scale-narrow.csv) completed 921,361 settlements.
The [sweeper](scale-narrow.txt) removed 340,381 receipts and finished
with zero overdue. The last interval reached 9,190 settlements/s with
12.82 ms p99, compared with 8,205/s and 15.93 ms in the prior run.
Both changes were present throughout the follow-up. The runs had different
checkpoint activity, so this comparison cannot isolate either change.
Database scheduling was tested separately for correctness.

## Bounded concurrency

With 32 writers and 32 pool connections, the [limited run](scale-limited.csv)
reserved 16 slots for foreground operations, 15 for completion and one
for maintenance. Each class allowed up to 32 queued calls and one second
of waiting. The same six 15-second intervals used skewed payers, cached
issuance and the narrow index. The earlier unbounded 32-connection run
also used a different index and cleanup implementation. These runs
illustrate capacity isolation and do not isolate its throughput cost.

The run completed 932,688 measured settlements, swept 349,800 receipts and
ended with zero overdue. The last interval reached 9,392 settlements/s
and 11.27 ms p99. The [queue counters](scale-limited.txt), including
warmup and verification, recorded no timeouts or rejections. Mean delay
among calls that waited was 134 µs for foreground and 258 µs for
completion. Maintenance never queued for a permit. The sweeper still
shares the database and can wait on locks.

Run `mise run postgres:scale -- limited` to reproduce this case.
See [how to configure the limits](../docs/how-to/overload.md).

## Reproduce and interpret

Run `mise run postgres:scale > /tmp/scale.csv` with Python 3, Rust and
mise. Optional arguments after `--` are `matrix`, `cleanup` (both pool sizes),
`sustain` (32) and `spare` (33). The [runner](scale.py) owns a disposable
loopback cluster with 155 connections, synchronous commit, fsync,
a 30-second checkpoint timeout and a five-second autovacuum nap.
It derives isolated schemas from the production SQL by changing only
clock cardinality. The checked-in [CSV](scale.csv) combines the matrix
and paired cleanup runs on arm64 macOS with PostgreSQL 19.0.

The [Rust probe](../tests/scale.rs) runs closed-loop writers on one Tokio
runtime thread, with one warmed database connection per writer and one
separate monitoring session. The matrix varies client count with four
clock rows, varies tenant count at 128 writers and compares clock layouts
at 16 and 64 writers. Each case warms for 100 ms and keeps its receipts
across three consecutive half-second intervals. Tables show the median
of each metric. Short intervals and fixed case order make small differences
uncertain. Each sustained case uses six consecutive 15-second intervals,
with brief sampling pauses. A full batch of 256 triggers another sweep
immediately. Short batches cause a 10 ms pause.

Every case checks the committed spend for every used tenant, zero remaining
holds and the exact number and phase of remaining receipts. Timings include
pool checkout, ID selection, reservation and settlement. CSV latencies
are nearest-rank microseconds. The monitor samples after an 8 ms sleep
between queries. Divide `busy` and `active` by `samples` for mean checked-out
and active connections. Divide `locks`, `lwlocks` and `io` by `active`
for sampled wait shares. These are observations of backend states, not
individual lock durations.

WAL bytes use cluster-wide insertion position deltas, including maintenance.
CPU cores use cumulative `ps` time deltas divided by elapsed time for
the writer backends and Rust process separately. Background PostgreSQL
processes are excluded. Process accounting is coarse on short intervals,
especially with many idle backends. Two 128-writer shared samples rounded
to zero backend CPU. Use longer intervals for capacity planning.
