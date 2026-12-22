# PostgreSQL and Redis lease costs

PostgreSQL 19 is worth pursuing for durable accounting when requests spread
across payers. With 16 clients reserving an allowance and a slot, PostgreSQL
finished within 2% of Redis with AOF every second for independent payers.
On shared payers Redis with the same setting completed 2.2 times as many
leases. A common parent budget could put otherwise independent tenants
into the shared case.

The durability setting matters. PostgreSQL used fsync and synchronous
commit. Redis ran once with AOF sync on every write batch and once with
sync every second. The latter can acknowledge work before it reaches
durable storage. The large gap between the two Redis modes is specific to
the storage and sync behavior on this machine. This test did not simulate
a crash, replication or failover.

## Completed leases per second

Each lease includes fresh ID issuance, reservation and strict settlement.
The two-payer workload adds a concurrency slot to the allowance in the
same atomic request. Values are medians of three rounds. The
[raw CSV](stores.csv) has one row per round, including admission,
settlement and full lifecycle p50, p95 and p99 in microseconds.

| Clients | Scope | Payers per lease | PostgreSQL | Redis always | Redis everysec |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Shared | 1 | 2,542 | 83 | 6,838 |
| 4 | Shared | 1 | 5,994 | 166 | 11,404 |
| 4 | Independent | 1 | 6,444 | 166 | 11,251 |
| 16 | Shared | 1 | 5,854 | 615 | 13,511 |
| 16 | Independent | 1 | 12,759 | 617 | 13,102 |
| 1 | Shared | 2 | 2,476 | 83 | 6,478 |
| 4 | Shared | 2 | 5,838 | 166 | 10,808 |
| 4 | Independent | 2 | 6,325 | 166 | 10,726 |
| 16 | Shared | 2 | 5,626 | 611 | 12,583 |
| 16 | Independent | 2 | 12,357 | 582 | 12,559 |

With 16 independent clients and two payers, throughput ranged from
12,209 to 12,540 for PostgreSQL and 12,512 to 12,687 for Redis everysec.
The ranges overlap. The single-payer Redis everysec run varied more,
from 13,044 to 17,982. Avoid treating a small median difference as
a reliable ordering.

## Full lifecycle latency in milliseconds

Each value is the median of the three per-round percentiles for 16
clients with an allowance and a slot.

| Scope | Store | p50 | p95 | p99 |
| --- | --- | ---: | ---: | ---: |
| Independent | PostgreSQL | 1.24 | 1.55 | 1.82 |
| Independent | Redis always | 27.92 | 29.35 | 33.97 |
| Independent | Redis everysec | 1.09 | 2.27 | 2.45 |
| Shared | PostgreSQL | 2.79 | 3.09 | 4.24 |
| Shared | Redis always | 26.17 | 28.20 | 30.90 |
| Shared | Redis everysec | 1.05 | 2.31 | 3.00 |

For shared payers, increasing PostgreSQL concurrency from 4 to 16 raised
full p99 from 0.83 to 4.24 ms with no throughput gain. Try a small pool
first for a single hot budget. For independent payers, the same change
nearly doubled throughput.

## Client and server costs per lease

Medians for 16 independent clients, an allowance and a slot. All sizes
are bytes. The last two columns measure different resources across engines.

| Store | Rust allocations | Rust allocated bytes | Log growth | Retained growth |
| --- | ---: | ---: | ---: | ---: |
| PostgreSQL | 204 | 28,299 | 1,775 | 1,416 |
| Redis always | 122 | 18,289 | 2,491 | 471 |
| Redis everysec | 122 | 18,289 | 2,491 | 473 |

- The instrumented Rust allocator counts allocation calls and bytes
  across the whole test process, including drivers, pool and sample
  buffers. These are cumulative requests, not peak memory. The typed
  PostgreSQL adapter still allocated about 55% more bytes per lease.
  A profile would help locate the difference.
- Log growth uses the cluster-wide WAL insertion position or the isolated
  Redis AOF size. Other PostgreSQL writes can skew this measure.
- Retained growth uses total PostgreSQL table and index sizes or Redis
  MEMORY USAGE across namespace keys with full sampling. PostgreSQL
  includes page slack and dead tuples. Redis counts in-memory structures.
  Neither measure predicts steady-state usage after cleanup.

## Reproduce

Run from the repository root with Python 3 and mise daemon support.

```sh
mise run stores:bench > /tmp/stores.csv
mise daemon stop postgres
```

The [runner](stores.py) creates and drops a random schema on the project
PostgreSQL daemon. It launches two disposable loopback Redis servers with
AOF rewrites and snapshots disabled. Run on an idle machine. This run used
arm64 macOS, PostgreSQL 19.0 and Redis 8.12.2 over TCP loopback.

The [release test](../tests/stores.rs) uses a single Tokio runtime thread,
a warmed pool sized to the writer count for PostgreSQL and one warmed
Redis connection per writer. Each writer awaits completion before starting
its next lease. Each round uses fresh balances and receipts, warms up
with 64 leases and measures 1,024 more. Backend order rotates each round.
There were 92,160 measured completions. All had a 30-second TTL, reserved
ten units and settled seven. The probe checked open and settled statuses,
exact total spending and zero remaining holds, including slots.

Admission includes issuance and request construction. No cached clock,
denial, retry, sweep or calendar path was measured. A simpler Redis
admission-only API could skip several steps in this workload and needs
its own benchmark before changing feature support.
