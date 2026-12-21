# Calcugator

Calcugator is an experimental Rust library for enforcing quotas in API
servers, agent runtimes, and job workers. Use it when several requests
share a budget and you only know the actual cost after the work finishes.

For example, an AI agent needs up to 5 credits from both a customer's
monthly allowance and a session budget, plus one slot at a model provider.
Calcugator reserves all three together. If the provider is busy, the
request leaves both balances untouched.

If the reservation succeeds, your application starts the call and enforces
the 5-credit maximum. If the provider confirms a cost of 3, Calcugator
charges 3 to each budget and releases the slot at settlement. If you lose
the response, the call costs the full 5.

## Try it locally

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
| One process | Share a `MemoryClient` across requests. Balances disappear on restart. |
| Several processes or servers | Enable the `redis` feature. Use Tokio, a writable Redis primary, and an independent [cleanup task](docs/reference/quota.md#redis-sweeper). Review the [Redis requirements](docs/reference/quota.md#redis-requirements) before deployment. |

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
