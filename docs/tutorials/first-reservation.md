# Reserve and settle your first credits

Build a Rust program that gives a customer 10 credits, sets aside 5 for a
call, and charges 3. You'll see how many credits another request can use
while the call runs and after it finishes.

You need Rust 1.100 or later and a local checkout named `calcugator`.
The program simulates the call and keeps balances in memory.

## 1. Create a Rust application

From the directory that contains the `calcugator` checkout, run these
commands. The two projects will sit side by side.

```sh
cargo new --bin quota-demo
cd quota-demo
```

In `quota-demo/Cargo.toml`, replace the empty `[dependencies]` section
with the following section. Cargo loads Calcugator from your checkout.
The example uses `futures` to run the asynchronous reservation.

```toml
[dependencies]
calcugator = { path = "../calcugator" }
futures = "0.3"
```

## 2. Reserve credits for a call

Replace `src/main.rs` in `quota-demo` with the following code.
`Tenant(7)` identifies the customer. The allowance sets their starting
balance. The first usage meter, `Charge::Meter(0)`, tracks credits.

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
    let during = client.usage(&Tenant(7))?;
    println!("{} credits available during the hold", during.available());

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

## 3. Check both balances

From `quota-demo`, run the program.

```sh
cargo run
```

After Cargo builds the program, you should see these lines.

```text
5 credits available during the hold
7 credits left
```

The reservation sets aside 5 credits, so another request can use only 5.
The call reports 3 credits with `finish([3])`. When you drop the reservation,
the client returns the unused 2 credits to the customer.

## 4. Simulate a lost response

Replace `call.finish([3])?;` and the comment above it with `drop(call);`.
Change the expected balance in the assertion from `7` to `5`. Run
`cargo run` again.

```text
5 credits available during the hold
5 credits left
```

Each run starts with a fresh client. This time the provider never confirms
usage, so Calcugator charges the full 5 credits you dispatched.

You can now [reserve several budgets together](../how-to/reserve.md)
or explore [how reservations protect shared budgets](../explanation/reservations.md).
