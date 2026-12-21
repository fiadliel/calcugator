# Measure admission while reading live quota

Share a Redis client across requests and leave time between dashboard
reads. On one local primary, a dashboard reading four payers about 90
times per second had little effect on throughput with 16 callers. Raising
concurrency from 16 to 64 quadrupled admission p99 without increasing
throughput.
For longer runs with network delay, see [Sustain traffic through receipt cleanup](#sustain-traffic-through-receipt-cleanup).

## Run the probe

Start a disposable Redis instance. The [mixed load probe](../tests/mixed_load.rs)
leaves receipts in a fresh namespace for each round. Run from the repository
root with your Redis URL.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo test --release --locked -p calcugator --all-features \
  --test mixed_load -- --ignored --nocapture --test-threads=1
```

Expect two passing tests. To run only one, append `memory_load` or
`redis_load` to the command. Each writer repeatedly reserves one unit
against the same four allowances, dispatches once, reports zero usage
and drops the reservation. Writers start the next request immediately.
The reader checks that every snapshot shows equal usage for all four
payers. Each round ends with all four balances restored.

The probe rotates three workloads across three rounds. **Off** has no
reader. **Dashboard** waits 10 ms after each report. **Continuous** starts
the next report immediately. Each round runs 128,000 reservations across
memory threads or 4,096 across Redis callers on one Tokio thread.

Rates use total counts divided by elapsed time through the last writer.
Percentiles pool individual admission times across rounds. Timing starts
after building the payer map and stops when the reservation returns.
Throughput includes dispatch and drop. Redis settlement runs in the
background, and the final wait for outstanding settlements is separate.
These closed-loop tests exclude external request queues and provider work.

## Memory

This run used Rust 1.100.1 on arm64 macOS. Times are in microseconds.
All threads share one client. At one writer, continuous polling reached
4.37 million reports per second and cut admission throughput by 85%.
The dashboard ran at 46–87 reports per second. With many writers, lock
contention and thread scheduling dominate the tail.

| Writers | Reader | Admissions/s | Reports/s | p50 | p95 | p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Off | 2,431,343 | 0 | 0.17 | 0.21 | 0.25 |
| 1 | Dashboard | 2,397,093 | 87 | 0.17 | 0.21 | 0.25 |
| 1 | Continuous | 371,619 | 4,374,446 | 0.21 | 7.58 | 14.50 |
| 4 | Off | 871,944 | 0 | 0.38 | 8.17 | 18.04 |
| 4 | Dashboard | 825,141 | 81 | 0.38 | 8.54 | 18.00 |
| 4 | Continuous | 600,481 | 889,403 | 0.46 | 13.50 | 27.00 |
| 16 | Off | 487,313 | 0 | 1.29 | 62.33 | 147.71 |
| 16 | Dashboard | 487,547 | 62 | 1.63 | 68.42 | 152.46 |
| 16 | Continuous | 419,287 | 377,078 | 2.13 | 74.92 | 170.29 |
| 64 | Off | 443,461 | 0 | 2.71 | 336.79 | 736.54 |
| 64 | Dashboard | 480,837 | 46 | 2.00 | 291.21 | 628.33 |
| 64 | Continuous | 438,731 | 255,941 | 2.42 | 313.88 | 646.17 |

## Redis

These samples come from a repeat run against Redis 8.12.2 over loopback.
All callers and the reader share one warm multiplexed connection. Times
are in microseconds. The first run varied most at one caller, with 4,775
admissions/s and a p99 of 1,999 µs without a reader. Both runs reached
25,000–27,000 admissions/s at 16 callers without a reader. Treat small
differences as noise and repeat the probe on your deployment hardware.

| Callers | Reader | Admissions/s | Reports/s | p50 | p95 | p99 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Off | 12,913 | 0 | 73 | 99 | 139 |
| 1 | Dashboard | 13,526 | 93 | 71 | 87 | 107 |
| 1 | Continuous | 11,006 | 11,006 | 93 | 117 | 141 |
| 4 | Off | 24,860 | 0 | 160 | 187 | 226 |
| 4 | Dashboard | 24,659 | 96 | 160 | 202 | 230 |
| 4 | Continuous | 22,567 | 5,641 | 183 | 223 | 264 |
| 16 | Off | 26,965 | 0 | 590 | 638 | 673 |
| 16 | Dashboard | 26,753 | 93 | 593 | 647 | 693 |
| 16 | Continuous | 26,488 | 1,655 | 600 | 651 | 692 |
| 64 | Off | 26,650 | 0 | 2,438 | 2,568 | 2,650 |
| 64 | Dashboard | 26,745 | 80 | 2,431 | 2,558 | 2,702 |
| 64 | Continuous | 26,645 | 461 | 2,429 | 2,567 | 2,679 |

### Connection reuse and settlement

With the reader off, the probe also gives each caller a separate warm
client, timestamp cache and connection to the same namespace. The shared
client sustained more admissions at every tested concurrency above one.
Connection setup and script warmup happen before timing.

| Callers | Connections | Admissions/s | p99 (µs) | Peak pending | Pending at last admission | Drain (µs) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 12,913 | 139 | 1 | 1 | 52 |
| 4 | 1 | 24,860 | 226 | 8 | 7 | 154 |
| 4 | 4 | 22,802 | 244 | 4 | 1 | 54 |
| 16 | 1 | 26,965 | 673 | 31 | 30 | 581 |
| 16 | 16 | 23,003 | 907 | 16 | 16 | 375 |
| 64 | 1 | 26,650 | 2,650 | 76 | 54 | 1,018 |
| 64 | 64 | 22,861 | 3,262 | 75 | 64 | 1,523 |

Pending counts measure acknowledged reservations awaiting a settlement
acknowledgement. They include work in flight. Drain measures how long
`shutdown` takes after the writers finish. The last three columns show
maxima across rounds. Redis telemetry stays enabled across all cases.
The probe rejects dropped events, missing acknowledgements or incomplete
refunds. Production telemetry remains best effort.

## Sustain traffic through receipt cleanup

Use the [sustained probe](../tests/sustained.rs) to check whether the
sweeper can reclaim receipts while writers keep admitting work. Allow a
little over two minutes per run. Use a disposable Redis server on a
numeric loopback address without authentication or TLS. The probe
advances the clock in its private namespace after timing ends.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ CALCUGATOR_RTT_MS=1 \
  cargo test --release --locked -p calcugator --all-features \
  --test sustained -- sustained --exact --ignored --nocapture --test-threads=1
```

Repeat with `CALCUGATOR_RTT_MS=5`. The [loopback relay](../tests/sustained/relay.rs)
delays each direction by half the requested round-trip time. It keeps
pipelined requests in flight. Timer precision and scheduling add delay.
The probe measures 100 idle ID issuances through the relay before load.

Sixteen callers share one warm client. Each reserves one unit for the
same four allowance payers, dispatches once and refunds the full amount.
The sweeper shares their connection. It takes up to 256 entries per call,
immediately repeats a full batch and waits 10 ms after a partial one.
A separate connection samples the three Redis indexes every 100 ms.
The probe leaves telemetry off and runs without a dashboard.

The first minute fills the 60-second replay window. During the second
minute, earlier receipts expire while writers continue. Admission latency
covers `reserve` only. Rates count successful requests by start time.
The two minutes differ in both cleanup work and store size, so the change
in latency can't isolate the cost of a sweep.

### Results with added delay

These local runs used Redis 8.12.2 on arm64 macOS and Rust 1.100.1 in
release mode. Each row shows the observed idle ID issuance median and
admission latencies in milliseconds.

| Added RTT | Idle p50 | Minute | Admissions/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 ms | 1.72 | 1 | 6,763 | 2.39 | 2.63 | 2.84 |
| 1 ms | 1.72 | 2 | 6,776 | 2.29 | 3.39 | 4.61 |
| 1 ms repeat | 1.70 | 1 | 6,709 | 2.39 | 2.64 | 3.54 |
| 1 ms repeat | 1.70 | 2 | 6,663 | 2.32 | 3.56 | 4.62 |
| 5 ms | 7.91 | 1 | 1,978 | 8.02 | 10.37 | 15.57 |
| 5 ms | 7.91 | 2 | 1,840 | 8.09 | 12.75 | 19.10 |
| 5 ms repeat | 7.65 | 1 | 1,826 | 8.41 | 10.56 | 16.64 |
| 5 ms repeat | 7.65 | 2 | 1,847 | 8.25 | 10.73 | 14.50 |

Redis reported CPU scheduling stalls in both 5 ms runs. Throughput in
the second minute was similar across those runs, while p99 varied.
Measure on your own network before choosing a concurrency limit.

| Added RTT | Peak records | Peak overdue receipts | Swept during load | Sweep p99 in minute 2 | Shutdown |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 ms | 413,972 | 6,823 | 406,361 | 5.19 ms | 1.95 ms |
| 1 ms repeat | 402,418 | 6,992 | 402,946 | 5.16 ms | 2.10 ms |
| 5 ms | 121,337 | 2,080 | 119,177 | 21.26 ms | 8.04 ms |
| 5 ms repeat | 112,074 | 2,096 | 110,154 | 15.04 ms | 8.48 ms |

Peaks are sampled. The client can reuse one issuance timestamp for a
second, so many receipts can expire together. In the 1 ms repeat, 6,489
receipts were due when the sweeper stopped at two minutes. The other
three runs ended with none due. Client shutdown waits for settlement
and leaves receipt cleanup to the sweeper. No leases remained open and
all four balances returned to capacity. The probe checks that swept and retained
receipts account for every admission. It then advances the namespace
clock by one replay window and sweeps the remaining receipts, checking
that the receipt, deadline, cleanup and allowance reference indexes are empty.

## Compare independent reservations with one shared reservation

For independent requests, issue concurrent reservations through one
`RedisClient`. Each keeps its own admission decision, deadline and receipt.
For multiple calls within one bounded execution, you can
[share a reservation](../docs/how-to/reserve.md#share-a-reservation-across-calls)
to reduce receipt storage and settlement traffic.

Run the [dispatch probe](../tests/sustained/groups.rs) against a disposable
loopback server. Repeat with `CALCUGATOR_RTT_MS=5`.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ CALCUGATOR_RTT_MS=1 \
  cargo test --release --locked -p calcugator --all-features \
  --test sustained -- groups::dispatch_groups --exact --ignored --nocapture
```

Each mode runs three rounds of 256 calls on one warm client per round.
Every call reserves up to two units and confirms one across the same
four metered allowances. Independent calls within a group run concurrently
over a multiplexed connection. Shared groups acquire one reservation for
the sum of the maxima, then dispatch each call locally. The next group
starts after the previous group drops its reservations. No provider work
or time waiting to form a group is included.

These runs used Rust 1.100.1 on arm64 macOS and Redis 8.12.2 with the
[same delay relay](#sustain-traffic-through-receipt-cleanup). Rates
include waiting for background settlement at the end of each round.
Group p50 measures elapsed time through the last dispatch and drop.
Receipt counts exclude one warmup reservation per round.

| Calls per group | Reservation | Receipts per round | 1 ms added, calls/s | Group p50 (ms) | 5 ms added, calls/s | Group p50 (ms) |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | Independent | 256 | 507 | 2.02 | 132 | 7.69 |
| 4 | Independent | 256 | 1,435 | 2.91 | 473 | 8.31 |
| 4 | Shared | 64 | 1,966 | 2.05 | 508 | 7.89 |
| 16 | Independent | 256 | 3,879 | 3.70 | 1,674 | 8.59 |
| 16 | Shared | 16 | 8,059 | 1.87 | 1,939 | 7.70 |

At 5 ms of added delay, concurrent independent calls captured most of the
throughput gain over sequential admission. Sharing a reservation reduced
receipt counts by 94% for groups of 16. The tradeoff is that all 32 units
must be available at once, and the store sees a single hold until settlement.
The probe checks the receipt count and final charges across all four payers.
It also checks an over-limit dispatch, an unconfirmed call and a partial
refund before each timed round.
