# Best-effort quota telemetry

Use telemetry to measure admission latency, denials, refunds, expiry and
cleanup. Use [live reports](quota.md#live-quota-usage) for balances.
Events can be lost, duplicated or reordered. A lost Redis reply can hide
a successful change. Never derive billing, authorization or audit records
from this stream.

## Rust telemetry

Telemetry is off by default. Call `with_telemetry` on a `MemoryClient`,
`MemoryStore` or `RedisStore` before sharing it. A `RedisClient` uses its
store's telemetry. Use separate channels to distinguish backends.

See [Measure refunds in Rust](../how-to/telemetry.md) for a complete example.
The channel drops events when the buffer fills or the receiver disconnects.
`Telemetry::dropped()` counts failed sends across clones.

## Local overload

Rust Redis and PostgreSQL stores with [limits](../how-to/overload.md)
expose `load()` independently of the telemetry channel. Local queue
rejections are counted separately from backend failures and payer
denials. Redis attempt timing starts after permit acquisition.

## Redis cleanup backlog

Use [sweep backlog snapshots](../how-to/sweep.md#check-whether-cleanup-is-keeping-up)
for queue depth and oldest overdue age. Both bindings label these calls as
`read`. The `cleanup` event measures work processed by a sweep. A stopped
sweeper can have a growing backlog without emitting any events.

## Redis delivery and connection health

With store telemetry enabled, call `RedisClient::settlement_stats()` on
each client. The snapshot survives dropped events and resets with the
client. With telemetry disabled the method returns `None`.

- `pending` counts queued and in-flight background reports. An active
  reservation enters the count only when it queues settlement. Direct
  store calls are excluded.
- `oldest_pending` gives the age of the oldest queued report, or `None`
  when empty. Compare it with the configured total settlement deadline.
  Tracking retains a timestamp per pending report and frees it on completion.
- `confirmed` counts terminal replies, including expiry and replay.
  `unconfirmed` counts reports that finished without confirmation,
  including cancelled tasks. A lost reply can hide a committed settlement.

The Rust Redis client includes queue delay and retries in the `elapsed`
time on `settlement_confirmed` and `settlement_unconfirmed`. Use these
events for delivery latency. Use `settled` to count newly accepted reports.

One shared connection attempt emits one `attempt` event with operation
`connect` for the first connection or `reconnect` on subsequent attempts.
The duration includes remaining backoff and the handshake. A failure
sets `reason` to `unavailable` or `backend`. Concurrent callers share the
attempt. Their own store timings include the wait, so avoid adding the
connection duration to admission latency.

## Shadow events

Call `ShadowClient::stats()` to check coverage even when events drop.
The counters are local to the wrapper. After pending evaluations finish,
divide `allowed + denied` by `admitted` for coverage. The denominator
includes skipped and failed samples. Live denials, renewals and settlement
do not enter these totals. A zero denominator means no traffic to evaluate.
Counters can change between field reads during live sampling.

Compare `occupied` with `capacity`. Occupancy includes slots reserved for
future settlement. `last_queue_wait` measures the most recent admission's
wait before mapping, so it stops updating during a stall. Check
`worker_closed` and changes in `skipped` alongside it.
See the [pressure probe](../../bench/pressure.md#measure-shadow-coverage-and-payer-churn).

The Rust [shadow client](../how-to/shadow.md) emits these events on its
own telemetry channel. Each event counts one observation.

| Name | Meaning |
| --- | --- |
| `shadow_allowed` | The candidate admitted a live reservation. |
| `shadow_denied` | The candidate denied it. Check the decisive payer's `policy` and recovery `reason`. |
| `shadow_failed` | The mapper panicked (`mapper_panic`) or merged payers (`duplicate_payer`), or candidate admission or renewal failed (`candidate_error`). |
| `shadow_skipped` | The queue lacked room (`queue_full`), the worker stopped (`worker_closed`) or another wrapper already sampled the reservation (`already_sampled`). |

Use `operation` to separate `reserve`, `renew` and `settle`. Recreate the
wrapper if the worker stops. Divide denials by the sum of candidate admissions and denials. Track failures, skips and
`Telemetry::dropped()` alongside that rate to expose gaps in coverage.

## Enable Python telemetry

In the [Python example](../../examples/python/README.md), import
`Telemetry` from `telemetry`. Create `events = Telemetry(256)` and pass
`telemetry=events` to `Store`. Read `events.dropped` to detect overflow.

Drain `events.drain()` periodically in a separate worker. If your application
provides an OpenTelemetry meter, construct `OpenTelemetryMetrics(meter)`
from the same module once. Call `metrics.record(event)` for each event
in that worker. Handle exporter failures there. The adapter increments
`calcugator.events` by the event count and records attempt duration in
seconds in `calcugator.attempt.duration`.

## Event fields

Both bindings expose `name`, `operation`, `count`, optional `policy` and
optional `reason`. Timed attempts include Rust `elapsed` (a duration) or
Python `elapsed_ns` (integer nanoseconds). Events exclude payer names,
reservation IDs, namespaces, URLs, payloads and exception text.

| Name | What to count |
| --- | --- |
| `attempt` | One completed store call, including retries. Use the elapsed time for latency histograms. |
| `reserved` | One new reservation. A successful replay adds no new reservation. |
| `denied` | One denied attempt. Group by [recovery reason](contract.md#result-codes) and the decisive payer's policy kind. |
| `settled` | One newly accepted usage report. An identical replay adds no settlement. |
| `refunded` | Number of payers with a positive refund on that settlement. Excludes slot release and debits whose window already ended. |
| `expired` | Number of leases processed at maximum usage after expiry. Merely reading an expired receipt doesn't count. |
| `cleanup` | Number of records processed by a sweep, including expired leases. Sum counts for throughput. |
| `settlement_rejected` | One settlement attempt with reason `expired`, `balance_overflow`, `invalid_usage`, `unknown`, `conflict` or `outside_window`. |
| `backend_failure` | One failed backend call with reason `unavailable` or `backend`. A transport failure can leave the outcome unknown. |
| `settlement_confirmed` | The Rust Redis client received a terminal reply to a background delivery. |
| `settlement_unconfirmed` | The Rust Redis client finished background delivery without confirmation. Earlier attempts can also have failure events. |

The portable attempt operations are `reserve`, `renew`, `settle` and explicit
`sweep`. Both settlement operations use the `settle` label. Redis also measures `time`, `read` and `admin` script calls.
The local memory client emits cleanup counts when it reclaims expired
holds during other calls. Argument validation before a store call and
cancelled futures can produce no attempt. A sweep can process several
leases. Sum `count` instead of counting messages.

For a denial rate, divide `denied` by `attempt` for `reserve` in the same
interval. Keep retries in both counts. For accounting activity, use
`reserved` and `settled`. Don't interpret the difference as outstanding
work because observation can fail independently of accounting.
