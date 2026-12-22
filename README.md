# Calcugator

Calcugator helps **Rust and Python** applications enforce quotas in API
servers, agent runtimes, and job workers. Use it when requests share a
budget and you only know the actual cost after the work finishes.

The experimental Rust library works in memory, with Redis or with PostgreSQL 19.
Python applications can share budgets with Rust using the
[Redis example](examples/python/README.md) or the
[direct PostgreSQL example](docs/reference/postgres.md#call-the-store-from-python).
Neither Python example requires a Rust build.

For example, an AI agent needs up to 5 credits from both a customer's
monthly allowance and a session budget, plus one slot at a model provider.
Calcugator reserves all three together. If the provider is busy, the
request leaves both balances untouched.

If the reservation succeeds, your application starts the call and enforces
the 5-credit maximum. If the provider confirms a cost of 3, Calcugator
charges 3 to each budget and releases the slot at settlement. If you lose
the response, the call costs the full 5.

## Try it locally

### Python with Redis

Follow the [Python setup and demo](examples/python/README.md#run-the-demo)
with a local Redis instance and mise. The demo reserves 5 credits and one
provider slot, charges 3 credits, and releases the slot.

The Python example uses the Lua script in this checkout. There's no
published Python package. Your application handles settlement and
[periodic cleanup](examples/python/README.md#integration-limits).

### Python with PostgreSQL 19

Run `mise run postgres:python` with mise and uv installed. The demo uses a
disposable schema and checks that retrying settlement charges only once.
See the [Python store guide](docs/reference/postgres.md#call-the-store-from-python)
for connection setup and the shared contract tests.

### Rust with an in-memory store

With Rust 1.100 or later, run the agent session example from the repository
root. It uses an in-memory store and a simulated provider. You don't need
Redis or API credentials.

```sh
cargo run --locked --example agent_session
```

The parent agent and its subagent spend 7 credits in total, including
2 for a canceled call. All three provider slots become available again.

To use Calcugator in your own application, follow
[Reserve and settle your first credits](docs/tutorials/first-reservation.md).
The crate is unpublished, so the tutorial uses a local path dependency.

## Choose a store

| Where you enforce quotas | What to use |
| --- | --- |
| One Rust process | Share a `MemoryClient` across requests. Balances disappear on restart. |
| Rust with Redis | Enable the `redis` feature, use Tokio, and run an independent [cleanup task](docs/how-to/sweep.md). |
| Rust or Python with PostgreSQL 19 | Use the [experimental PostgreSQL store](docs/reference/postgres.md) for static allowances and concurrency slots. |
| Python with Redis | Use the synchronous [Python store](examples/python/quota.py) with redis-py. Call `store.settle` explicitly and schedule regular sweeps. |

For Redis, use a writable primary and review the [deployment requirements](docs/reference/quota.md#redis-requirements).
If Rust and Python share a namespace, follow the [Redis protocol](docs/reference/redis-protocol.md)
so both clients agree on payer names, ordering, and policies.

If a separate ledger owns the funds, use a [session grant](docs/how-to/ledger.md)
to limit spending and reconcile the final charge with the ledger.

## Explore the documentation

- [Combine a credit allowance, daily limit, and concurrency limit](docs/how-to/reserve.md)
- [Understand how reservations handle cancellation and expiry](docs/explanation/reservations.md)
- [Compare quota policies](docs/reference/quota.md#bucket-policies)
- [Browse all guides, references, and contributor docs](docs/README.md)

## License

You can use Calcugator under either the [MIT license](LICENSE-MIT) or
the [Apache License 2.0](LICENSE-APACHE).
