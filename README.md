# Calcugator

Reserve capacity across several payers in one operation. A tool call
can draw on a session budget, a tenant allowance and a provider slot.
Set a maximum before dispatch and report actual usage to refund the
difference. If the worker disappears, expiry charges the maximum.

Calcugator is an experimental Rust 1.100 library. Add it as a local path
dependency. The memory backend requires no runtime dependencies. Enable
the `redis` feature to share budgets across servers. See the
[quota reference](docs/reference/quota.md) for policies and recovery.

Start with `MemoryClient::new` for a single process or `RedisClient::new`
for multiple servers. Call `reserve_one(shop, [lookups])` for a single
bucket and resource. Use `reserve` with payer amounts and resource limits
to reserve several buckets together.
The client issues a fresh ID for each call and handles settlement when
the reservation drops.

The [agent session example](examples/agent_session.rs) uses
`&impl QuotaClient<Payer>` to run tools with either client. The scheduler
uses `QuotaAdmin<Payer>` to create and close [session grants](docs/reference/quota.md#session-grants)
for the parent and subagent. Each grant has a 10-second creation window.
The company and tenant keep their ordinary allowances across sessions.

Run the example from the repository root. It uses simulated tools and needs no
provider credentials.

```sh
cargo run -p calcugator --example agent_session
```

The parent and subagent spend 5 credits together. A cancelled call adds
2 credits because the provider never reports usage. Check that the example
reports 7 credits charged and all provider slots free. The memory client
advances its manual clock to the creation deadline. The final line confirms
that a delayed retry cannot recreate either grant after cleanup.

To run the same session with Redis, start a disposable instance on port
6379 and leave it running in another terminal. Each run leaves a separate
test namespace behind.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo run -p calcugator --features redis --example agent_session -- --redis
```

The Redis run waits 60 seconds for replay receipts to expire, then sweeps
them and checks both grants. In a long-running service, [schedule sweeps](docs/reference/quota.md#close-and-retire-an-allowance)
independently of workers. If the scheduler stops midway, resume closure
with the original IDs and deadlines.

- [Look up lease deadlines, retries, and Redis requirements](docs/reference/quota.md).
- [Measure shared quota accounting](bench/quota.md).
- [Compare the memory and Redis stores](docs/development/quota.md).

To build the API reference locally, run this command from the repository root.

```sh
cargo doc -p calcugator --all-features --no-deps
```

Open `target/doc/calcugator/index.html`. For the implementation, see
the [reservation source](src/leases/reservation.rs) and the
[lease protocol source](src/leases.rs).
