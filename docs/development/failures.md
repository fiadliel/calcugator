# Test Redis failure recovery

Run the [failure tests](../../tests/failures.rs) on Linux or macOS with
Rust 1.100 or later and `redis-server` on your path. The tests start their
own Redis processes. You don't need a running Redis service or a configured
`CALCUGATOR_TEST_REDIS_URL`.

## Run the suite

From the repository root, run

```sh
cargo test -p calcugator --locked --all-features --test failures -- --ignored
```

Expect fifteen passing tests. The worker test starts another copy of the test
binary, so you may see an extra `running 1 test` line. The parent checks
the child's exit status.

If Redis is installed outside your path, set `REDIS_SERVER` to the absolute
path of the executable. To repeat a single test, add its name as a filter.

```sh
cargo test -p calcugator --locked --all-features --test failures -- \
  --ignored --exact outage_exhausts_retries_then_expiry_recovers_slots
```

## What the tests check

| Failure | Expected evidence |
| --- | --- |
| Disconnect during reserve | Before commit, no debit exists. After commit, retrying the same ID returns the remaining time on the original lease. |
| Disconnect during automatic admission or settlement | The client retries once. The operation spends two credits and releases its slot exactly once. Replaying a lost success doesn't fabricate a second event. |
| Redis down during settlement | Both attempts fail. After restart the hold survives. Sweeping at the deadline charges all five credits and releases the slot, even with a full telemetry buffer. |
| Shared connection lost during an outage | Two waves of 32 callers fail while Redis is offline. After restart, 32 callers share one new connection. Replaying a reservation preserves its debit and settlement releases its slot. |
| [Repeated outages and paused settlements](../../bench/pressure.md#restart-redis-and-drain-pending-settlements) | Three restarts preserve balances. Each shutdown waits for 512 queued settlements and rejects new work. |
| Worker exits during dispatch | Neither destructor runs. A sweep one millisecond before expiry leaves the hold intact. A sweep at expiry releases the slot. |
| Redis crashes and its clock falls behind | Acknowledged receipts, held units and the clock floor survive restart. A forward jump past cutoff prevents replay. A second restart after cleanup cannot reopen an old ID. |
| Lost renewal reply on an attached lease | The local extension survives. Retrying the same target confirms both deadlines and preserves a live dispatch debit. |
| Redis clock jumps during renewal | A delayed response cannot override a newer time sample. Expiry closes dispatch even when the worker clock lags. |
| Lost overage reply and settlement races | Retrying a committed overage charges once. Strict and actual reports have one winner. Expiry wins at the deadline. |
| Lost sweep reply | The driver reconnects and drains the remaining batches. Each expired debit is charged once. Shutdown interrupts the idle delay. |
| Redis paused during shutdown | The driver waits for its active batch to time out and reports one failed sweep. |
| Wrong Redis key type | The driver returns the script error to its caller. |
| Two sweepers in one namespace | Both observe the same due counts and ages. Racing batches release each lease once before evicting due receipts. |
| Cleanup backlog during admission | Each four-record sweep releases four expired slots ahead of older receipts while another worker remains live. After admissions stop, 144 receipts drain in bounded batches. |

## Isolation and limits

The [server fixture](../../tests/failures/server.rs) creates a private
directory under `/tmp` per server and disables TCP. It stops its own child
processes and removes their directories on normal test exit or panic.
For a disconnect it intercepts one Unix socket connection. It either
closes the connection before forwarding the selected script invocation
or waits for Redis to confirm the commit and discards the reply.
Retries connect directly to Redis.

The fixture advances the namespace clock floor ahead of wall time.
After a restart, the server's wall clock is behind the retained floor.
The tests never change the host clock.

Redis uses an append-only file with `appendfsync always`. These tests
cover process crashes with retained writes. They don't simulate disk
loss, replication lag, failover to a stale primary or a duplicate call
to an external provider. If recovery can lose acknowledged state, follow
the [recovery requirements](../reference/quota.md#recovery-requirements)
before admitting work.
