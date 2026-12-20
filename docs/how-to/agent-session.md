# Run the agent session example

Use Rust 1.100 or later and run the commands from the Calcugator repository
root. The [example source](../../examples/agent_session.rs) simulates a
provider. You don't need credentials.

## Check the in-memory balances

```sh
cargo run --locked --example agent_session
```

Expect this output.

```text
9 of 12 credits reserved. A third call requesting 4 must wait.
Parent spent 3 credits and subagent spent 2.
Cancelled after dispatch. Unknown usage costs the full 2 credits.
Session closed. New work and delayed creation retries are denied.
7 credits charged. All provider slots free.
Both grants retired. Replaying creation still fails.
```

The parent and subagent share the company, tenant and session budgets.
The subagent also pays from its own grant. The scheduler gives both
[grants](../reference/quota.md#session-grants) a 10-second creation window.
After closing them, the example advances its manual clock to the deadline
and checks that a delayed creation retry fails even after cleanup.

## Check the same session with Redis

Start a disposable Redis instance on port 6379 and leave it running in a
second terminal. Each run leaves data in a separate namespace.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo run --locked --features redis --example agent_session -- --redis
```

Check for the same balances. Before the final line, the example waits
60 seconds for replay receipts to expire, then sweeps the store.

In a service, [schedule sweeps](../reference/quota.md#redis-requirements)
independently of workers. If the scheduler stops midway, resume closure
with the original IDs and deadlines.
