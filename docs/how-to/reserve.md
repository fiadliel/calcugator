# Reserve several budgets together

To charge a tenant and a daily budget for the same work, map both keys
to one meter. Reserve a provider slot in the same call so a busy provider
can't tie up credits.

## Check that a denial leaves balances unchanged

Use the [tutorial project](../tutorials/first-reservation.md).
Replace the application's `src/main.rs` with this file.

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
    assert_eq!(client.usage(&Daily(7))?.available(), 15);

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

## Reduce contention between independent tenants

One `MemoryClient` serializes reservations and settlement even when the
payers differ. If every budget belongs to one tenant, you can spread the
load across a fixed set of long-lived clients. For example, route tenant
`id` to `clients[id % clients.len()]` for every reservation, plan update,
grant and report. Include the tenant ID in each payer key so tenants that
share a client still have separate balances.

Keep the routing stable while balances or leases exist. Changing the
client count can move a tenant to a fresh budget. Never route by worker
or request ID.

The example above needs one client because every tenant draws on the
same `Provider` slot. Splitting it across clients would multiply capacity.
Keep all payers that need one atomic reservation or snapshot together.
See the [contention measurements](../../bench/quota.md#contention).

## Share a reservation across calls

When one execution makes several calls against the same metered payers,
reserve the total budget once. For example, for four calls capped at two
units each, reserve eight units for each payer on meter 0 and pass
`[8]` as the limit. Before each call, use `hold.dispatch([2])`. Enforce
that maximum at the provider. If the provider confirms one unit, call
`finish([1])` on the ticket. An unconfirmed call retains both units.

Keep the reservation until the calls finish, then drop it to submit one
settlement. With three confirmed one-unit calls and one unconfirmed
two-unit call, each metered payer spends five units after settlement.
Until then, a live report shows all eight units held. If the worker
crashes before sending settlement, expiry charges all eight units.

Use this pattern only when one admission decision and deadline cover the
entire execution. A fixed charge applies once per reservation. A single
concurrency slot can't enforce a separate slot for every parallel call.
Keep independent requests on separate reservations when each needs its
own plan check, fee, slot or cancellation outcome. You can issue those
reservations concurrently through one shared Redis client. See the
[dispatch comparison](../../bench/mixed-load.md#compare-independent-reservations-with-one-shared-reservation).
