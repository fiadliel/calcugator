# Reserve several budgets together

To charge a tenant and a daily budget for the same work, map both keys
to one meter. Reserve a provider slot in the same call so a busy provider
can't tie up credits.

Use the [README dependencies](../../README.md#reserve-and-settle-credits).
Replace the example application's `src/main.rs` with this file.

```rust
use calcugator::{Bucket, Charge, MemoryClient, Policy, QuotaReporter, Recovery};
use futures::executor::block_on;
use std::{collections::BTreeMap, num::NonZeroU32};

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Payer {
    Tenant(u64),
    Daily(u64),
    Provider,
}

impl Bucket for Payer {
    fn policy(&self) -> Policy {
        match self {
            Self::Tenant(_) => Policy::Allowance { capacity: 100 },
            Self::Daily(_) => Policy::FixedWindow {
                capacity: 20,
                period_secs: NonZeroU32::new(86_400).unwrap(),
                offset_secs: 0,
            },
            Self::Provider => Policy::Concurrent { capacity: 1 },
        }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    use Payer::{Daily, Provider, Tenant};
    let client = MemoryClient::manual(|payer| match payer {
        Provider => Charge::Fixed,
        _ => Charge::Meter(0),
    });
    let amounts = BTreeMap::from([(Tenant(7), 5), (Daily(7), 5), (Provider, 1)]);
    let hold = block_on(client.reserve(amounts.clone(), [5]))?;
    let Err(denial) = block_on(client.reserve(amounts, [5])) else {
        panic!("the provider slot is occupied");
    };
    assert_eq!(denial.payer(), Some(&Provider));
    assert_eq!(denial.recovery(), Some(Recovery::WaitForCapacity));
    assert_eq!(client.available(&Daily(7)), 15);

    let call = hold.dispatch([5])?;
    call.finish([3])?;
    drop(hold);
    let report = block_on(client.report(&[Tenant(7), Daily(7), Provider]))?;
    assert_eq!(report.payers[&Tenant(7)].usage.available(), 97);
    assert_eq!(report.payers[&Daily(7)].usage.available(), 17);
    assert_eq!(report.payers[&Daily(7)].reset_at_ms, Some(86_400_000));
    assert_eq!(report.payers[&Provider].usage.available(), 1);
    Ok(())
}
```

Run `cargo run` from your application directory. Expect a successful exit
with no program output. The second reservation fails because the first
holds the only slot. Each credit balance falls by 3 and the slot returns
when the reservation drops.

Use `MemoryClient::new` in a running service. The manual clock here keeps
the test within one day. Enforce the dispatch maximum at the provider
and call `finish` only with confirmed usage. If the call times out, drop
the ticket to retain its maximum. See the
[reservation lifecycle](../reference/quota.md#reservation-lifecycle) for
the difference between dropping a ticket and losing a lease.
