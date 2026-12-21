# Renew a long-running call

Call `reservation.renew(lifetime).await` before the current dispatch
interval runs out. You can renew while a dispatch ticket is in flight.
The target is the **total lifetime from each lease's admission**. It
includes any time you need for settlement. Use a larger target for each
new heartbeat and repeat the same target when retrying a lost reply.
Use positive whole milliseconds up to `MAX_LEASE_TTL` (4,294,967,295 ms).

## Test the deadline locally

This example uses the manual memory clock to simulate an eight-second
call. The original lease lasts 10 seconds. At 7 seconds, renewal to 30
seconds leaves 22.9 seconds for dispatch after the 100 ms margin.

Replace `src/main.rs` in the [tutorial project](../tutorials/first-reservation.md)
with the following code.

```rust
use calcugator::{Bucket, Charge, MemoryClient, Policy};
use std::time::Duration;

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Credits;

impl Bucket for Credits {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 10 }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    futures::executor::block_on(async {
        let client = MemoryClient::manual(|_| Charge::Meter(0))
            .with_lease_ttl(Duration::from_secs(10))?;
        let reservation = client.reserve_one(Credits, 6).await?;
        let call = reservation.dispatch([6])?;
        client.advance(Duration::from_secs(7))?;
        let left = reservation.renew(Duration::from_secs(30)).await?;
        assert_eq!(left, Duration::from_millis(22_900));
        client.advance(Duration::from_secs(1))?;
        call.finish([4])?;
        drop(reservation);
        assert_eq!(client.usage(&Credits)?.available(), 6);
        Ok(())
    })
}
```

Run `cargo run` from the application directory. The program exits without
printing anything if the renewed deadline and the 6-credit balance match.

## Renew during a real call

1. Check `reservation.remaining()` before starting work. Leave enough time
   for the renewal request and settlement.
2. While work continues, renew through the same reservation that dispatches
   the call. A direct store request can't update the local deadline.
3. If renewal fails, check [which leases renewed](../reference/quota.md#handle-partial-renewal).
   Stop work if you can't confirm the extension before the safe interval ends.
4. Stop sending renewals before you settle the reservation, finalize a
   grant, or shut down the client. Keep the sweeper running independently.
