# What does a PostgreSQL charge cost?

For a known final charge against two independent allowances, direct
consumption completed **33,173 operations/s** at 32 writers. Reserving
and settling the same amounts reached **16,323/s**. Both used the default
Diesel connection checks and reused a database timestamp for up to one
second per writer. Including fresh ID issuance for every operation gave
24,191/s and 13,702/s respectively.

## How close to a minimal debit?

The simplest two-payer debit with a unique receipt reached 43,730/s.
Direct consumption achieved 76% of that rate while also checking the
store clock, enforcing the retry window, comparing immutable terms,
creating missing balances, distinguishing denial reasons and indexing
receipts for expiry. The simple hold and settlement control reached
21,752/s. The full lease path achieved 75% of that rate with timestamp
reuse. These are local comparisons. The controls use fixed costs and
simpler data structures, so the gap cannot be assigned to any single
guarantee.

Median completed operations per second across three rounds. Each client
waits for the entire operation before starting the next one. Shared writers
target the same two allowances. Independent writers each have their own
pair. The first three controls use zero or one balance. The last column
uses fast connection recycling.

| Stage | 1 | 16 shared | 16 independent | 32 shared | 32 independent | 32 independent fast |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Ping | 10,694 | 49,913 | 50,207 | 55,663 | 54,540 | 79,207 |
| Counter | 8,960 | 25,637 | 40,537 | 22,069 | 44,713 | 61,970 |
| Conditional | 8,755 | 25,205 | 40,787 | 21,881 | 44,160 | 62,548 |
| Pair | 8,988 | 20,467 | 41,220 | 15,753 | 43,438 | 56,611 |
| Receipt | 8,767 | 18,710 | 40,391 | 15,232 | 43,730 | 53,457 |
| Hold | 4,356 | 10,071 | 19,843 | 7,984 | 21,752 | 30,014 |
| Consume | 6,305 | 13,005 | 30,494 | 12,307 | 33,173 | 41,076 |
| Lease | 2,999 | 6,273 | 15,294 | 5,338 | 16,323 | 19,517 |
| ConsumeFresh | 4,390 | 11,598 | 21,408 | 11,012 | 24,191 | 31,926 |
| LeaseFresh | 2,498 | 5,989 | 12,792 | 5,273 | 13,702 | 17,211 |

- **Ping** checks out a connection and executes a scalar SELECT.
- **Counter** updates a pre-existing balance. **Conditional** also checks
  available capacity.
- **Pair** locks both balances in order and checks both before charging.
- **Receipt** also inserts a unique integer ID to suppress duplicates.
  A duplicate returns zero. This control has no replay response contract.
- **Hold** records the ID and reserves on both balances, then commits the
  final cost in a second transaction. It has no deadline or sweeper.
- **Consume** and **Lease** use the public PostgreSQL store. Both use a
  unique nonce per operation, including when reusing timestamps. The
  **Fresh** variants call `issue` every time. Each lease reserves and settles
  seven units on both payers. Direct consumption charges seven immediately.

## Latency and resource costs

These medians use 32 independent writers and default recycling.
Times are milliseconds for the whole operation. Byte counts are per
operation, including Rust driver and sample allocations.

| Stage | p50 | p95 | p99 | Allocations | Allocated bytes | WAL bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Receipt | 0.72 | 0.86 | 0.92 | 65 | 8,725 | 500 |
| Hold | 1.45 | 1.66 | 2.35 | 130 | 17,257 | 883 |
| Consume | 0.93 | 1.24 | 1.62 | 82 | 11,037 | 783 |
| Lease | 1.91 | 2.35 | 2.82 | 170 | 22,466 | 1,326 |
| ConsumeFresh | 1.29 | 1.58 | 1.81 | 116 | 16,752 | 750 |
| LeaseFresh | 2.29 | 2.78 | 3.09 | 204 | 28,213 | 1,321 |

Diesel Async 0.10.1 defaults to `RecyclingMethod::Verified`, which
runs a test query on checkout with this pool. Switching to
`RecyclingMethod::Fast` raised direct throughput by 24% for independent
writers at 32 clients. With 32 shared writers the gain was 6%.
Fast mode can surface a dead connection on the first application query.
Keep the operation ID available for retries. The library leaves pool
configuration to the application.

For a shared budget, 16 writers beat 32 on both full paths with timestamp
reuse. The [scaling experiment](scale.md) measures the lock waits and
cleanup trade-offs in more detail.

## Reproduce

```sh
mise run postgres:scale -- ladder > /tmp/ladder.csv
mise run postgres:scale -- ladder-fast > /tmp/ladder-fast.csv
```

See the [verified results](ladder.csv), [fast results](ladder-fast.csv),
[Rust harness](../tests/scale/ladder.rs) and [SQL controls](../tests/scale/ladder.sql).
Each mode used a separate disposable PostgreSQL 19.0 cluster with fsync
and synchronous commit enabled on arm64 macOS over TCP loopback. A single
Tokio runtime thread drove a warmed pool sized to the writer count.
Each stage starts with empty accounting state or zeroed control balances.
It warms up with 128 operations, measures 2,048 and checks all balances,
outstanding holds and receipt counts. Stage order rotates each round.

Percentiles use nearest rank per round. WAL measures the cluster-wide
insertion position delta during the timed batch. These short runs include
no scheduled sweeps or simulated failures. They measure successful
operations with a specific client and SQL implementation. They cannot
establish an absolute hardware limit or predict multi-primary throughput.
