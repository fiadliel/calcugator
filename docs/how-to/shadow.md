# Try a stricter quota on live traffic

Use a `ShadowClient` to count requests that a candidate policy would deny
among requests the live client admits. Keep one wrapper per experiment and
share it across requests.

## Test a candidate policy locally

In the [tutorial project](../tutorials/first-reservation.md), replace the
`[dependencies]` section of `Cargo.toml` to enable the `shadow` feature.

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

Run `cargo run` from the application directory. The program prints
`shadow_denied`. The assertion checks that the live balance is 7 credits.
The candidate rejected the request because it needed 5 credits up front,
even though the final cost was only 3.

## Configure the experiment in your service

1. Create a fresh candidate with `MemoryClient::new`. The wrapper rejects
   manual clocks. Publish plans and create grants before you wrap the client.
2. Map each live key and optional plan to a distinct candidate payer and
   its expected plan. Return `None` for static policies. Keep the mapping
   stable and avoid external calls.
3. Allow two queue entries per simultaneous sample, plus space for renewals.
   Each sample reserves one entry for settlement until the live hold drops.
4. Consume [shadow events](../reference/telemetry.md#shadow-events) outside
   the request handler.
5. To end the experiment, drop the wrapper and all holds so the worker can
   drain the queue and exit. Process exit can lose pending work.

## Interpret the results

**Only live approvals reach the worker.** A candidate denial leaves
candidate balances unchanged. The experiment can't tell you how many
more requests a looser policy would admit.

Each wrapper has one worker thread and its own in-memory balances, even
when the live client uses Redis. The candidate starts with fresh balances
and uses the worker's clock. Other processes, queue delays, expiry, and
skipped samples can skew the results.

The worker replays the original payers, successful renewals, and final
usage in queue order. It mirrors a confirmed renewal of the original lease
even if a later attachment fails. Attachments affect only live enforcement.

If the mapping function panics and Rust unwinds, the worker discards the
sample and continues. The panic hook still runs. A build with
`panic = "abort"` exits on panic.
