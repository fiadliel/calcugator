# Measure refunds in Rust

Use the [tutorial project](../tutorials/first-reservation.md) to check
whether a reservation returned unused credits. This example collects
events in memory and prints the number of payers that received a refund.

## Connect a telemetry channel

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

See the [event fields](../reference/telemetry.md#event-fields) for the
units and labels that each event reports.
