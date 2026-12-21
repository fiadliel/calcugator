# Calcugator

Calcugator is an experimental Rust library for sharing resource budgets.
A tool call can reserve credits from a tenant and a session while taking
one provider slot. If any payer lacks capacity, the whole request fails
without debiting the others.

Use `MemoryClient` for one process. It has no runtime dependencies and
loses its balances on restart. To share balances across servers, enable
the optional `redis` feature and review the
[Redis requirements](docs/reference/quota.md#redis-requirements).

## Reserve and settle credits

Use Rust 1.100 or later. Calcugator is unpublished. If your application and
Calcugator are sibling directories, add these entries to your application's
`Cargo.toml`. This example uses `futures` to run the async call.

```toml
[dependencies]
calcugator = { path = "../calcugator" }
futures = "0.3"
```

In a new binary application, replace `src/main.rs` with this file.

```rust
use calcugator::{Bucket, Charge, MemoryClient, Policy};

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Tenant(u64);

impl Bucket for Tenant {
    fn policy(&self) -> Policy {
        Policy::Allowance { capacity: 10 }
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = MemoryClient::new(|_| Charge::Meter(0));
    let hold = futures::executor::block_on(client.reserve_one(Tenant(7), 5))?;
    let call = hold.dispatch([5])?;
    // The provider confirms that the call used only 3 credits.
    call.finish([3])?;
    drop(hold);
    let snapshot = client.usage(&Tenant(7))?;
    assert_eq!(snapshot.available(), 7);
    println!("{} credits left", snapshot.available());
    Ok(())
}
```

Run `cargo run` from your application directory. Expect `7 credits left`.
The reservation holds 5 credits until you drop it. Dropping the call
without `finish` charges all 5. Share the client across requests so each
call draws from the same balance.

## Next steps

- [Reserve several budgets together](docs/how-to/reserve.md).
- [Run the agent session example](docs/how-to/agent-session.md) with memory or Redis.
- [Try a stricter quota on live traffic](docs/how-to/shadow.md).
- [Measure denials, latency and refunds](docs/reference/telemetry.md).
- [Report live quota usage](docs/reference/quota.md#live-quota-usage).
- [Read the portable store contract](docs/reference/contract.md) or
  [run the conformance suite](docs/development/conformance.md).
- [Run the Python example](examples/python/README.md) against Redis.
- [Use the Redis protocol from another language](docs/reference/redis-protocol.md).
- [Choose a policy](docs/reference/quota.md#bucket-policies) or
  [handle a denial](docs/reference/quota.md#recovery-hints).
- [Browse the documentation](docs/README.md) for API, testing, and contributor guides.

Calcugator is dual-licensed under MIT or Apache-2.0.
