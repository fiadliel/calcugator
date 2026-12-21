# Run a Redis sweeper

Run a cleanup task independently of request handlers so that expired
reservations release provider slots even when no requests arrive.
One task per Redis namespace is usually enough. Multiple tasks can
share a namespace safely, but each adds Redis traffic.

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
