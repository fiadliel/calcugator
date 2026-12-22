# Measure shared quota accounting

For the comparison of JSON and MessagePack on the wire and in storage, see
[Redis serialization measurements](serialization.md).

Use the [quota probe](../tests/quota_bench.rs) to
measure accounting, live reports, telemetry, contention, and Redis admission.
The probe excludes operation execution and provider work.
For admission latency during live reporting, connection reuse and pending
settlements, see [Measure admission while reading live quota](mixed-load.md).

## Run the probe

Start a disposable Redis instance and keep it running. The probe creates
a unique namespace and leaves its records in Redis. From the repository
root, run the following command with your Redis URL.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:57139/ \
  cargo test --release --locked -p calcugator --all-features \
  --test quota_bench -- --ignored --nocapture --test-threads=1
```

Expect thirteen passing tests. Each row reports the median of nine round
averages after one warmup round. Parentheses show the minimum and maximum
round averages. These are elapsed times per completed operation, including
when several workers run concurrently.

## Shadow overhead

Run the command above with `shadow_cost` before `--ignored` to compare a
direct client with the [shadow wrapper](../docs/how-to/shadow.md). Each
round alternates the order of the two modes and reuses the live client.
Both reserve 100 units for each of four payers, dispatch one unit, report
zero usage and drop the hold. A round runs 2,000 calls in memory or 200
on a shared Redis connection. The candidate uses the same keys and policy.

The timer covers the caller through drop, including queue submission.
Worker startup and drain run outside the timer. The queue can hold the
entire round. The probe requires one candidate admission per call and
fails on skips, denials, missing observations or worker errors. This
measures caller overhead during a burst. It doesn't establish sustained
worker throughput.

On arm64 macOS with Rust 1.100.1 and Redis 8.12.2 over loopback, all
66,000 candidate calls across three runs produced an admission event,
including warmup. Each cell gives the median of the three process medians
and their range in ns per call.

| Live client | Direct | With shadow |
| --- | ---: | ---: |
| Memory | 327 (322–374) | 801 (776–816) |
| Redis | 74,290 (73,725–75,228) | 77,727 (77,372–79,038) |

The wrapper added about 0.47 µs in memory and 3.44 µs on Redis when
comparing the medians. Recheck with your own keys and plans. The wrapper
copies payer debits after live admission and queue allocation. It copies
nonempty plans before admission when the queue appears to have room, so
a live denial can still incur that cost.

## High-level renewal costs

The largest repeatable change was in local dispatch on a Redis-backed
reservation. A dispatch and finish pair took 3 ns more with one worker
and 14.5 ns more with four workers sharing one reservation. Reused-client
Redis admission changed by less than 1% in these runs.

These results compare `2bc02dbd` with the high-level renewal changes
on Rust 1.100.1, arm64 macOS and Redis 8.12.2 over loopback. Each cell
shows the median of six process medians, with their range in parentheses.
The two builds ran sequentially in alternating order against one disposable
server. Both used the same probes except for `heartbeat_cost`, which
requires the new API. The dispatch measurements exclude renewal traffic.

| Four-payer operation | Before (ns/op) | With renewal support (ns/op) |
| --- | ---: | ---: |
| Memory admission | 171.5 (171–175) | 162 (162–164) |
| Memory drop and settlement | 132 (130–136) | 134.5 (133–135) |
| Memory dispatch and finish | 23 (23–24) | 23.5 (23–24) |
| Memory dispatch and finish, four workers | 122.5 (65–125) | 128.5 (126–132) |
| Redis-backed dispatch and finish | 23 (23–23) | 26 (26–27) |
| Redis-backed dispatch and finish, four workers | 124.5 (120–127) | 139 (131–151) |
| Redis admission, reused client | 47,073.5 (46,034–47,965) | 47,346.5 (46,900–47,884) |
| Redis admission, reused client with plans | 51,596 (51,509–52,201) | 51,904.5 (51,493–52,731) |

The `memory_phases` probe times 100 blocks of 64 admissions followed by
64 drops per round. Admission includes building the payer map. Dropping
an unused reservation refunds the full debit. Keeping 64 holds live
changes the deadline index workload compared with [one reservation at
a time](#in-memory-reservations).

The `remote::handle_dispatch` probe reuses one four-payer reservation
per backend. The single worker performs 200,000 dispatch and finish
pairs per round. Four workers split 100,000 pairs, including barrier
release and thread joins. The Redis-backed handle checks its deadline
locally under a mutex while holding the dispatch lock. This probe includes
both locks and scheduling, so it can't attribute the change to one lock.

The `remote::heartbeat_cost` probe increases the requested total lifetime
by 1 ms on every call, starting from 120 seconds. Each round measures
10,000 renewals in memory or 100 on a reused Redis connection. One
successful renewal took 83 ns (81–84) in memory and 41.1 µs (40.3–42.1)
on Redis. These samples cover one lease. [Attached leases](../docs/reference/quota.md#handle-partial-renewal)
renew sequentially, so budget for each store call.

Keep the current deadline checks for ordinary workloads. At 100
single-worker dispatches, the observed 3 ns difference adds about
0.3 µs alongside a 47 µs Redis admission. For workloads with many
workers sharing a single reservation, profile lock wait time before
changing the deadline representation. Preserve terminal closure and
out-of-order reply handling in any comparison.

## Live reports

Use `usage` for one balance. Use `report` when you need several payers
at the same store time. On loopback Redis, one four-payer report took
about a third of the time of four sequential reads.

| Payers | Memory sequential (ns) | Memory report (ns) | Redis sequential (µs) | Redis report (µs) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 27 | 47 | 37.8 | 38.5 |
| 4 | 112 | 70 | 148.2 | 45.1 |
| 32 | 891 | 458 | 1,181.8 | 110.9 |

Each operation reads the entire set while one reservation holds units
for 32 allowance payers. Each round measures 5,000 sets in memory or
50 sets on a reused Redis connection. Sequential reads can observe
different states if another client updates a balance between reads.
The probe excludes concurrent writes and Redis pipelining.

The report and telemetry samples used Rust 1.100.1 on arm64 macOS and
Redis 8.12.2 over loopback.

## Best-effort telemetry

The `memory_telemetry` probe rotates the order of three modes each round.
Each mode runs 2,000 four-payer reservations with one dispatch and a full
refund. The probe drains the larger queue outside the timed interval and
checks that only the one-slot queue drops events.

| Mode | Time per reservation (ns) |
| --- | ---: |
| Disabled | 382 (374–447) |
| Enqueue into 16,384 slots | 442 (418–489) |
| Drop when full | 433 (411–489) |

The median cost of enabling telemetry was about 60 ns in this run.
The ranges overlap. The probe excludes concurrent consumers, tracing
subscribers and export costs.

## In-memory reservations

One local run used Rust 1.100.1 on arm64 macOS. Each round creates one
automatic-clock client and times 2,000 reservations. Timing includes
building the payer map, acquiring the reservation, dispatching calls,
reporting usage, and settling the reservation. Every payer shares the
same meter. Each call reserves one unit and reports zero usage so the
same buckets can serve the entire run without refill.

| Calls per reservation | One payer (ns) | Four payers (ns) |
| ---: | ---: | ---: |
| 0 | 273 (217–279) | 325 (322–334) |
| 1 | 263 (254–269) | 354 (347–360) |
| 10 | 485 (473–489) | 559 (550–578) |
| 100 | 2,464 (2,439–2,488) | 2,588 (2,545–2,595) |

The client keeps live holds in deadline order and removes them at settlement.
These short rounds don't measure sustained expiry or refill work.

## Published plan overhead

The `revision_cost` probe times 10,000 reservations per round with one
dispatch and a full refund. Each published request clones the expected
plan map. Publication itself happens outside the timed interval.

| Payers | Static (ns) | Published (ns) |
| ---: | ---: | ---: |
| 1 | 258 (255–289) | 290 (287–293) |
| 4 | 359 (355–369) | 397 (394–405) |

## Idle allowances

The `idle_allowances` probe spends one unit from each customer's allowance
before timing starts. Each sample advances the manual clock one second,
reserves one unit for an unrelated customer and drops the unused hold.
The table shows median nanoseconds for that sequence over nine samples
after warmup, from one local release build before and after the change.

| Partially spent allowances | Scan every balance (ns) | Apply elapsed time on access (ns) |
| ---: | ---: | ---: |
| 1,000 | 8,084 | 666 |
| 100,000 | 129,583 | 292 |
| 1,000,000 | 1,183,167 | 292 |

The store now skips idle allowances on clock updates. It maintains a
cleanup index for timed policies. The small-store `memory_accounting`
probe with one call rose from 220 to 248 ns for one payer and from 257
to 331 ns for four payers in the same comparison. The idle probe times
one operation per sample, so sub-microsecond differences are sensitive
to timing noise. It excludes the cost of building the customer population
and does not measure a backlog of simultaneous resets.

## Session grant storage

The [grant churn probe](../tests/grant_churn.rs) runs
100,000 sessions twice per store. The burst creates all sessions at one
clock value. The rolling run creates 10,000 every 20 simulated seconds.
Each session creates one grant with a 10-second creation deadline, reserves
3 units for 5 seconds, immediately settles 2 units and closes. Only the
grant pays. No worker holds a lease across clock ticks.

Use a disposable Redis instance. The probe advances the clock in two
fresh namespaces and leaves their clock keys behind. Run serially because
the allocation counter covers the entire test process.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo test --release --locked -p calcugator --all-features \
  --test grant_churn -- --ignored --skip rotating_payers --nocapture --test-threads=1
```

For token bucket churn, see [rotating payers](pressure.md#measure-shadow-coverage-and-payer-churn).
For Memory alone, append `memory_churn` to the command. The probe sweeps
in batches of 256 until caught up before admitting each group. It samples
storage after each group and at three more ticks after admissions stop.

One local release run per backend used Rust 1.100.1 on arm64 macOS and
Redis 8.12.2 over loopback. Reserve latency includes the store call and
any Redis round trip. It excludes request construction, creation,
settlement, closure, sweeping and storage inspection.

| Backend | Workload | Peak sample (MiB) | After cleanup (bytes) | Reserve p50 / p95 (µs) | Sweep entries/s |
| --- | --- | ---: | ---: | ---: | ---: |
| MemoryStore | Burst | 116.4 | 4,200 | 0.375 / 0.917 | 7,987,220 |
| MemoryStore | Rolling | 34.0 | 4,200 | 0.292 / 0.417 | 10,135,776 |
| RedisStore | Burst | 81.7 | 0 | 40.500 / 52.167 | 334,763 |
| RedisStore | Rolling | 23.4 | 0 | 40.042 / 50.542 | 347,240 |

With the 60-second replay window, the rolling workload retained three
groups at a time. From 30,000 through 100,000 sessions processed, Memory
stayed within 33.96–33.98 MiB and Redis within 23.3–23.4 MiB. The probe
checks the Redis balance, plan, reference and receipt counts at each tick.
Both backends processed 200,000 cleanup entries per run. Each session
contributed one marker check and one receipt removal.

Memory figures measure net live allocations above the empty store using
`stats_alloc`, excluding preallocated timing buffers. Dropping the store
released the last 4,200 bytes. Redis figures sum `MEMORY USAGE SAMPLES 0`
for the six accounting keys, excluding the namespace clock. All six keys
disappeared. These measurements omit process overhead and can miss
temporary peaks between samples. Allocation instrumentation adds work
to the timed calls.

The plateau depends on keeping up with sweeps. This serial experiment
doesn't measure a cleanup backlog, concurrent traffic, abandoned active
grants or sessions with many receipts.

## Sliding window precision

Run this deterministic comparison from the repository root.

```sh
cargo test --release --locked -p calcugator --all-features \
  --test sliding compare_precision -- --nocapture
```

The [test](../tests/sliding.rs) replays 20,000
requests for each slice count. The window allows 20 units in ten seconds.
The time between requests ranges from 0 to 1,199 ms. Each request reserves
one to five units and settles immediately for zero to its maximum.

Within each run, the exact and rotating stores charge only requests that
both admit. An exact-only admission is refunded immediately and counts
as an extra denial. The denominator therefore varies with the accepted
history. A separate list of timestamps checks the exact balance.

| Slices | Slice width | Extra denials | Exact admissions | Extra denial rate |
| ---: | ---: | ---: | ---: | ---: |
| 2 | 5 s | 7,088 | 19,022 | 37.26% |
| 5 | 2 s | 3,355 | 16,837 | 19.93% |
| 10 | 1 s | 1,652 | 15,720 | 10.51% |
| 20 | 500 ms | 833 | 15,117 | 5.51% |
| 100 | 100 ms | 158 | 14,592 | 1.08% |

No rotating store admitted a request that its exact counterpart denied.
These rates depend on the workload. For sparse traffic, exact timestamps
can use fewer counters than the configured slice limit. For frequent
small charges, rotating counters bound the number of active entries.

## Contention

Workers divide a fixed amount of work equally. Timing starts after the
workers reach a barrier and includes releasing them and joining them.
Each round uses a fresh client.

| Work per round | One worker (ns/op) | Four workers (ns/op) |
| --- | ---: | ---: |
| 100,000 dispatch and finish pairs on one reservation | 24 (24–25) | 78 (66–94) |
| 40,000 reservations, same four payers | 443 (408–772) | 1,385 (1,233–1,906) |
| 40,000 reservations, four distinct payers per worker, one client | 406 (396–409) | 1,994 (1,950–2,023) |
| 40,000 reservations, four distinct payers and one client per worker | 414 (402–422) | 156 (150–168) |

These baseline samples used commit `86266300` with the expanded probe.
Each reservation includes one dispatch and a full refund. Even disjoint
payers share the client's lock. Separate clients show the potential gain
when [budgets are independent](../docs/how-to/reserve.md#reduce-contention-between-independent-tenants).
The probe includes thread scheduling and doesn't isolate lock wait time.

Preparing the debit list before taking the client lock removed a temporary
map. In a separate allocation count over 1,000 warmed-up reservations,
allocations per reservation fell from 10 to 9 for four payers and from
20 to 16 for 32 payers. Repeated timing runs showed no consistent
improvement in throughput under contention.

## Redis admission

The same run used Redis 8.12.2 over loopback. Each round measures 50
standalone ID issuances and 50 sets of three four-payer admissions.
Clients share a warm connection. One starts with an empty timestamp
cache for every admission. The reused client reserves both static and
published payers. The probe rotates the order, excludes client creation
and publication, and waits for the full refund outside each timed interval.

| Operation | Time (µs) |
| --- | ---: |
| Standalone ID issuance | 32.1 (31.2–32.8) |
| Fresh client, static | 77.9 (76.7–78.6) |
| Reused client, static | 44.6 (44.0–45.3) |
| Reused client, published | 49.1 (48.4–50.0) |

The first call reads the Redis clock. Later calls can reuse that timestamp
for up to a second, saving one round trip. Each call generates a fresh
nonce. The probe uses a ten-second request timeout. Sparse traffic,
concurrent clock refreshes, network latency and Redis load can change
the result.
