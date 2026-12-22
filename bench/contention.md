# Concurrent clients sharing sliding quotas

A warm store can reserve in one Redis round trip. `issue_cached` uses the
last Redis clock sample with a distinct nonce. Each new admission refreshes
the sample for the next ID. The original ID is available before the first
write, including when a reply is lost. After a second without a fresh
sample, callers share an extra clock read. `RedisClient` already reused
timestamps before this experiment. The comparison below measures the
two low-level `RedisStore` methods.

## All requests admitted

Each request reserves ten units and settles seven. Rates include issuance
and settlement. Admission latency includes ID issuance and reservation.
The table compares `issue` (fresh) with `issue_cached` on a shared payer.
Latency is in microseconds.

| Occupied / 256 | Clients | Fresh settled/s | Cached settled/s | Fresh admission p99 | Cached admission p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2 | 1 | 8,167 | 11,427 | 98 | 60 |
| 2 | 4 | 17,238 | 22,231 | 212 | 132 |
| 2 | 16 | 21,197 | 29,044 | 735 | 368 |
| 2 | 64 | 23,936 | 29,398 | 2,492 | 1,417 |
| 64 | 1 | 6,888 | 9,053 | 113 | 73 |
| 64 | 4 | 12,457 | 16,024 | 287 | 192 |
| 64 | 16 | 14,846 | 16,650 | 922 | 606 |
| 64 | 64 | 14,918 | 17,051 | 3,823 | 2,233 |

With 64 occupied slices, increasing concurrency from 16 to 64 cached clients
gained 2.4% throughput while admission p99 grew from 0.61 to 2.23 ms.
Try 16 concurrent clients first and measure the tail before raising the
limit. Independent payers in the CSV share one namespace and primary.
This comparison doesn't measure scaling across Redis shards.

## Half the requests admitted

The limited run gives the clients a combined budget for exactly 1,024 of
2,048 requests per round. Each success settles all ten units. Clients keep
attempting after exhaustion to measure denials. This creates a burst of
denials at the end of each round. Denials skip settlement, so attempts per
second can rise even as useful throughput drops.

At 64 clients sharing a ring, cached issuance reached 26,740 attempts/s,
13,370 settlements/s and 1.66 ms p99 for denials. Fresh issuance reached
21,899 attempts/s, 10,950 settlements/s and 2.77 ms p99 for denials.
Shared capacity has no per-client fairness guarantee.

Across all 393,216 measured attempts, the probe verified 294,912 settlements
and 98,304 denials. Every round checked the blocked payer and exact retry
delay on each denial, the total admitted count, final spending and zero
outstanding holds. See the [complete results](contention.csv) for p50,
p95, p99 and the range of successful requests per client per round.

## Method and reproduction

The [probe](../tests/contention.rs) uses one warm Rust RedisStore and
connection per client on a single Tokio thread. Each client starts the
next attempt immediately after the previous reply. It divides the requests
equally among clients. Independent payers receive equal shares of the
available budget. Each store reads Redis time once after seeding and before timing. Each new namespace starts with ten units charged per
occupied slice. The namespace clock stays fixed in the newest slice
throughout measurement, isolating contention from expiry and conversion.
Two occupied slices use JSON and 64 use a MessagePack ring.

After one warmup, the probe rotates 64 cases over three rounds. Throughput
uses pooled counts divided by total wall time. Percentiles use nearest
rank over pooled individual observations. The run used arm64 macOS and
Redis 8.12.2 over TCP loopback with persistence disabled. It excludes
connection setup, seeding, cleanup, provider work and external queues.
The [mixed-load probe](mixed-load.md) covers a shared connection and
background settlement.

Set `CALCUGATOR_TEST_REDIS_URL` to an isolated Redis instance. The probe
deletes its own temporary keys after each successful round.

```sh
cargo test --release --locked -p calcugator --all-features --test contention \
  -- --ignored --nocapture --test-threads=1 > /tmp/contention.log
grep -E '^(clients,|[0-9]+,)' /tmp/contention.log > /tmp/contention.csv
```
