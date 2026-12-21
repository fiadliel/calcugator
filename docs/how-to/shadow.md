# Try a stricter quota on live traffic

Use a `ShadowClient` to count requests that a candidate policy would deny
among requests the live client admits. Keep one wrapper per experiment and
share it across requests.

Enable the `shadow` feature. With the [README setup](../../README.md#reserve-and-settle-credits),
use these dependencies in your application's `Cargo.toml`.

```toml
[dependencies]
calcugator = { path = "../calcugator", features = ["shadow"] }
futures = "0.3"
```

Replace `src/main.rs` with this example. The live allowance covers 10
credits. The candidate covers 4. Both receive the same 5-credit request.

```rust
use calcugator::{Bucket, Charge, MemoryClient, Policy, QuotaClient, ShadowClient, Telemetry};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Tenant(u64);

impl Bucket for Tenant {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 10 }
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Trial(u64);

impl Bucket for Trial {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 4 }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let size = NonZeroUsize::new(64).unwrap();
    let (telemetry, events) = Telemetry::channel(size);
    let live = Arc::new(MemoryClient::new(|_: &Tenant| Charge::Meter(0)));
    let client = ShadowClient::new(
        live.clone(),
        MemoryClient::new(|_| Charge::Meter(0)),
        |tenant, _| (Trial(tenant.0), None),
        size,
        telemetry,
    )?;

    let hold = futures::executor::block_on(client.reserve_one(Tenant(7), 5))?;
    hold.dispatch([5])?.finish([3])?;
    drop(hold);
    assert_eq!(live.usage(&Tenant(7))?.available(), 7);

    let event = events.recv_timeout(Duration::from_secs(2))?;
    assert_eq!(event.name, "shadow_denied");
    assert_eq!(event.policy, Some("allowance"));
    assert_eq!(event.reason, Some("reduce_request"));
    println!("{}", event.name);
    Ok(())
}
```

Run `cargo run`. Expect `shadow_denied` and 7 credits left in the live
allowance. In production, consume [events](../reference/telemetry.md#shadow-events)
away from the request handler.

## Interpret the results

- Use a fresh `MemoryClient::new` for the candidate. The wrapper
  rejects manual clocks. Publish candidate plans
  and create any grants before moving it into the wrapper. Map each live
  key and optional plan to a distinct candidate payer and its expected plan.
  Return `None` for static policies. Keep each payer's mapping stable.
- The worker replays the original payers, successful renewals and final
  usage in queue order. It mirrors the original lease's confirmed renewal
  even if a later attachment fails. Attachments only affect live enforcement.
  A candidate denial
  leaves candidate balances unchanged. Live denials never reach the worker,
  so this experiment can't estimate gains from relaxing a limit.
- Each wrapper has one worker thread and independent process-local balances,
  even with a Redis live client. The candidate starts cold and uses worker
  time. Other processes, queue delays, expiry and skipped samples can skew
  results. Keep the mapper fast and avoid external calls. If the mapper
  panics and Rust unwinds, the worker discards the sample and continues.
  The panic hook still runs. A build with `panic = "abort"` exits on panic.
- Allow two queue entries per simultaneous sample plus space for renewals.
  Each sample reserves one entry for settlement until the live hold drops.
  Dropping the wrapper and all holds lets the worker drain and exit.
  Process exit can lose pending work.
