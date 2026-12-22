# Bound remote store load

Use `with_limits` on a Rust `PostgresStore` or `RedisStore` before sharing
it. Each store owns its counters and semaphores. Share that store through
`Arc` across callers that should compete for the same capacity. Existing
stores remain unlimited unless you opt in.

```rust
use calcugator::{Error, load::StoreLimits, postgres::PostgresStore};
use std::time::Duration;

fn bounded(store: PostgresStore) -> Result<PostgresStore, Error> {
    store.with_limits(StoreLimits {
        foreground: 4,
        completion: 3,
        maintenance: 1,
        max_queued: 8,
        max_wait: Duration::from_millis(20),
    })
}
```

This example fits an eight-connection PostgreSQL pool. Pick limits from
your measured concurrency and latency budget. The three classes have
independent capacity. An idle slot stays available to its own class.

| Class | Operations |
| --- | --- |
| Foreground | Reserve, consume, issue IDs, read reports and usage, Redis administration |
| Completion | Renew, settle and settle actual usage |
| Maintenance | Sweep and read the Redis sweep backlog |

The limits count remote calls, not outstanding leases. An ID cache hit
needs no permit. Redis calendar publication can make several calls, each
with its own queue deadline. Keep the queue budget below your request
and settlement deadlines. A renewal or settlement can itself be
overloaded, so allow enough completion capacity for traffic bursts.
Unconfirmed Redis background settlements can still expire at maximum cost.

## Capacity and deadlines

- Each execution limit must be positive. The sum must fit the PostgreSQL
  pool. Invalid configurations return `Error::InvalidLimits`. Dedicate the
  pool to this store if you rely on the reservation. Other borrowers and
  other stores sharing the pool do not participate in these limits.
- Redis uses multiplexed connections. The limits bound local concurrent
  calls. They cannot reserve server CPU or isolate a slow Lua script.
- Each class can queue up to `max_queued` additional calls. Setting either
  `max_wait` or `max_queued` to zero makes admission immediate or fail-fast.
  Waiting uses the Tokio timer. The deadline covers the local permit wait.
  Pool checkout, transport, database execution and the caller's overall
  deadline are separate.
- A dropped future releases its local permit or queue place. Once a call
  has been sent, the backend may still commit. Retry with the identical
  ID and terms after an ambiguous outcome.

## Handle overload

A full queue or elapsed wait returns `Error::Overloaded`, wrapped in
`ReserveError::Failed` where applicable. It has no payer and recommends
`Recovery::Backoff`. This attempt did not dispatch the gated call. Reduce
offered concurrency or back off within the original time budget. Earlier
attempts can still have committed. If `Lease::acquire` loses a reply and
its internal retry is overloaded, it preserves `Error::Unavailable`.
The Redis sweeper backs off and continues after overload.

## Observe saturation

`store.load()` returns `None` with limits disabled. Otherwise its three
`QueueStats` snapshots are available without enabling telemetry or making
a network call. Compare `in_flight` with the configured class limit and
watch `queued`, immediate `rejected` calls, `timed_out` waits and
`cancelled` waits. `admitted` counts acquired permits even when the
backend later denies quota or fails. Metrics reset with a new limiter.

For interval mean queue delay, divide the change in `wait_time` by the
change in `waits` when positive. This includes completed waits ending in
timeout or cancellation and excludes immediate acquisitions. `max_wait`
in the snapshot is the longest observed wait, which can include scheduler
delay. Counters are sampled independently.

See [the sustained PostgreSQL test](../../bench/scale.md#bounded-concurrency)
for a 32-connection example.

