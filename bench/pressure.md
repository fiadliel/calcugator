# Check quota behavior under pressure

Watch the fraction of live admissions that reach the shadow worker. In
one run a slow mapper skipped 99.68% of requests while live p99 fell.
For Redis, measure the first requests after recovery separately from
steady traffic. A shared connection can still be waiting for its retry
timer when the primary comes back.

These are individual release runs on arm64 macOS with Rust 1.100.1 and
Redis 8.12.2. Run the commands from the repository root. The tests check
accounting outcomes independently of the observed latencies. Percentiles
use the nearest rank across individual calls. No test includes provider
work or an external request queue.

## Compare steady traffic with receipt cleanup

Run the [two-minute probe](mixed-load.md#sustain-traffic-through-receipt-cleanup)
with 1 ms added round-trip delay. Sixteen callers share one Redis client.
The observed idle timestamp request median was 1.702 ms.

| Minute | Admissions | Admissions/s | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Filling the replay window | 408,761 | 6,812 | 2.378 | 2.631 | 2.808 |
| Reclaiming receipts under load | 403,040 | 6,717 | 2.285 | 3.523 | 4.737 |

Throughput fell 1.4% and admission p99 rose 69%. Store size, cleanup and
host scheduling all vary during this test. Redis logged a 17 ms event
loop delay. The run can't isolate the contribution of any one factor.

The sampled peaks were 411,081 receipts, 7,552 due for cleanup and 29
open leases. Shutdown took 1.899 ms. The probe reconciled all 811,801
admissions against 409,154 swept receipts and 402,647 remaining records.
No leases remained open and all four allowances were full. Advancing
the test namespace clock and sweeping removed the remaining receipts.

## Restart Redis and drain pending settlements

Run the [restart probe](../tests/failures/pressure.rs) on macOS or Linux.
It uses the [private Redis fixture](../docs/development/failures.md).
Put `redis-server` on your path or set `REDIS_SERVER` to its absolute path.

```sh
cargo test --release --locked -p calcugator --all-features \
  --test failures -- pressure:: --ignored --nocapture --test-threads=1
```

The same store survives three crashes. Each cycle starts a fresh client,
runs four waves of 64 attempts while Redis is offline, then eight waves
after restart. The timer for the first successful wave starts once Redis
answers a ping. It excludes process startup. This fixture uses a Unix
socket and syncs the append-only file on every write. Its latency isn't
directly comparable with the loopback probe.

| Phase | Attempts | p50 (ms) | p95 (ms) | p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Offline, unavailable | 768 | 23.171 | 82.394 | 82.406 |
| First wave after restart | 192 | 148.530 | 185.252 | 185.292 |
| Subsequent waves | 1,344 | 11.647 | 20.468 | 22.396 |

Each inspection found one store connection alongside the inspector. The
first wave includes reconnect backoff and refreshing the client's clock
sample. A connection count after recovery can't measure handshake attempts
during the outage.

Each cycle reserves two credits per call and reports one. Redis pauses
for 200 ms while the test queues all 512 reports on one Tokio thread.
Shutdown rejected new work and waited for the pending deliveries. Drop
through shutdown took 301, 323 and 240 ms. The final balance showed
1,536 spent and zero held. All 1,536 settlements were acknowledged.
These runs use the failure fixture's five-second delivery budget.

## Measure shadow coverage and payer churn

Run these [shadow](../tests/shadow.rs) and [memory](../tests/grant_churn.rs)
probes serially. The allocation counter covers the whole test process.

```sh
cargo test --release --locked -p calcugator --all-features \
  --test shadow --test grant_churn -- --ignored --nocapture --test-threads=1 \
  sampling_pressure rotating_payers
```

Each shadow run alternates 100,000 one- and two-unit requests. The live
client admits both and refunds the full debit. The candidate can admit
only one unit. The mapper counts both request classes independently of
telemetry. The test checks that decisions match the sampled mix, all
requests have an outcome, no events were lost and live balances recover.

| Mode | Allowed | Denied | Skipped | Live p50 / p95 / p99 (ns) |
| --- | ---: | ---: | ---: | ---: |
| Direct | — | — | — | 208 / 292 / 333 |
| Room for the full burst | 50,000 | 50,000 | 0 | 458 / 625 / 916 |
| 256 entries | 49,280 | 49,357 | 1,363 | 459 / 583 / 625 |
| 256 entries, 100 µs sleep per mapping | 159 | 159 | 99,682 | 125 / 167 / 167 |

The timer ends at live admission. A skipped sample avoids copying debits
and queuing candidate work. Coverage depends on scheduling and the
mapper. Track skips and telemetry losses before interpreting denial rates.
A matching mix in this synthetic workload doesn't guarantee representative
sampling of production traffic.

The churn probe spends one token for each of 10,000 fresh payers per
simulated second for 20 seconds. Each bucket refills in one second.
Admission p50, p95 and p99 were 208, 375 and 500 ns. Net allocated bytes
above baseline stayed between 978,088 and 979,592 at cohort boundaries.
One more clock tick left 973,048 bytes. Another 10,000 fully refunded
admissions on one key drove bounded cleanup down to 1,496 bytes.
Elapsed time restores availability before every expired entry is removed.
The allocator measures net bytes. Process RSS can differ. Permanently spent allowances
have different retention requirements.
