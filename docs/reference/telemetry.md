# Best-effort quota telemetry

Use telemetry to measure admission latency, denials, refunds, expiry and
cleanup. Use [live reports](quota.md#live-quota-usage) for balances.
Events can be lost, duplicated or reordered. A lost Redis reply can hide
a successful change. Never derive billing, authorization or audit records
from this stream.

## Enable Rust telemetry

Telemetry is off by default. Call `with_telemetry` on a `MemoryClient`,
`MemoryStore` or `RedisStore` before sharing it. A `RedisClient` uses its
store's telemetry. Use separate channels to distinguish backends.

This example uses the [README dependencies](../../README.md#reserve-and-settle-credits).
Replace the application's `src/main.rs` with this file.

```rust
use calcugator::{Bucket, Charge, MemoryClient, Policy, Telemetry};
use std::num::NonZeroUsize;

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Credits;

impl Bucket for Credits {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 10 }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (telemetry, events) = Telemetry::channel(NonZeroUsize::new(64).unwrap());
    let client = MemoryClient::new(|_| Charge::Meter(0))
        .with_telemetry(telemetry.clone());
    let hold = futures::executor::block_on(client.reserve_one(Credits, 5))?;
    hold.dispatch([5])?.finish([3])?;
    drop(hold);

    let refunds: usize = events.try_iter()
        .filter(|event| event.name == "refunded")
        .map(|event| event.count)
        .sum();
    assert_eq!(refunds, 1);
    assert_eq!(telemetry.dropped(), 0);
    println!("{refunds} payer refunded");
    Ok(())
}
```

Run `cargo run` from the application directory. Expect `1 payer refunded`.
The payer recovered two credits. The event counts affected payers so
it can represent a reservation with several different units.

For ongoing collection, move the receiver to a dedicated consumer thread.
The bounded channel drops new events when full or disconnected.
`Telemetry::dropped()` counts failed sends across clones. Release all
producer handles before joining a consumer that waits for disconnection.

Enable the optional `tracing` feature and call `event.trace()` on the
consumer thread to forward structured fields to your subscriber. Enabling
`redis` alone no longer installs automatic settlement logging.

## Shadow events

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
