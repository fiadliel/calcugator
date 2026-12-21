# Run a Redis sweeper

Run a cleanup task independently of request handlers so that expired
reservations release provider slots even when no requests arrive.
One task per Redis namespace is usually enough. Multiple tasks can
share a namespace safely, but each adds Redis traffic.

## Choose where to run cleanup

Arrange for at least one active sweeper per namespace, including when
request traffic stops. Rust and Python workers can share that sweeper.
Each script call runs atomically on the primary, so overlapping sweepers
can drain the same queue safely without leader election.

| Deployment | Starting point |
| --- | --- |
| One long-running server | Start one embedded task with the server. |
| A few replicas | Run an embedded task in each replica for redundancy during restarts. |
| Many replicas | Run one supervised worker or two for redundancy. Scale using measured backlog. |
| Workers that scale to zero | Keep a separate worker running or schedule bounded batches frequently enough to meet your slot release target. |

Each idle task polls about once per second by default. A hundred
replicas can generate about a hundred calls per second even with no due
work. Jitter spreads polls over time. It doesn't reduce the number of
tasks or stagger the first call. For a large rollout, stagger startup
or use dedicated workers.

## Start the task

Enable Calcugator's `redis` feature and Tokio's `rt`, `sync`, and `time`
features. Use a Tokio runtime with I/O and time enabled. Configure a
shared store according to the [Redis requirements](../reference/quota.md#redis-requirements).

Add this function to your service. Call it from the runtime with a clone
of your `Arc<RedisStore>`. Keep both return values.

```rust,no_run
use calcugator::redis::{RedisStore, SweeperConfig};
use std::sync::Arc;
use tokio::{sync::oneshot, task::JoinHandle};

fn start_sweeper(
    store: Arc<RedisStore>,
) -> (oneshot::Sender<()>, JoinHandle<Result<(), calcugator::Error>>) {
    let (stop, stopped) = oneshot::channel();
    let sweeper = tokio::spawn(async move {
        store.run_sweeper(SweeperConfig::default(), async {
            let _ = stopped.await;
        }).await
    });
    (stop, sweeper)
}
```

## Check whether cleanup is keeping up

Poll `store.sweep_backlog().await?` from a monitoring task independent of
the sweeper. Use one sample per namespace and avoid summing identical
observations from multiple replicas. This read works even if the driver
stopped. It doesn't require a telemetry channel.

- Watch `expired_leases` and `oldest_lease_lag` against your slot release
  target. If lag keeps growing, check driver health and Redis latency.
- Watch `cleanup_due` and `oldest_cleanup_lag` for delayed receipt, grant
  or idle bucket cleanup. A brief spike at a window boundary can be normal.
  Check whether it drains while traffic continues.
- Treat a failed poll as missing data. Compare the next successful snapshot
  with [sweep events](../reference/telemetry.md#event-fields) before changing
  the batch size or adding workers. A shorter idle interval helps after quiet
  periods. Full batches already run back to back.

## Monitor cleanup and shut down

1. Monitor the task handle while serving requests. If the task ends early,
   inspect its result. Check [sweep events](../reference/telemetry.md#event-fields)
   for timeouts and failures.
2. Stop accepting requests, drop outstanding reservations, and await
   `client.shutdown()` while the sweeper still runs.
3. If leases can outlive the process, start another sweeper before stopping
   this one. Shutdown doesn't drain future expirations.
4. With the return values bound to `(stop, sweeper)`, call
   `let _ = stop.send(());` and then `sweeper.await??;` in an async
   function that propagates both task and store errors.

For batch sizes, retry delays, and timeouts, see
[Redis sweeper settings](../reference/quota.md#redis-sweeper).
