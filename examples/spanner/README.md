# A third-party quota store on the Spanner emulator

This separate Cargo package depends on Calcugator with default features disabled.
It implements `QuotaStore` and `QuotaReporter` using public APIs. The tests
include the repository's [shared runner](../../spec/conformance.rs) directly.

## Run locally

From the repository root, with local Docker, Rust, Python 3 and mise available, run

```sh
cargo fetch --manifest-path examples/spanner/Cargo.toml --locked
mise run spanner:check
```

The check starts a pinned [Spanner emulator](https://cloud.google.com/spanner/docs/emulator)
image on a random loopback port, applies [the GoogleSQL schema](schema.sql),
runs the tests offline and stops the container. The REST client accepts only
a port on 127.0.0.1. No Google account, billing project or credentials are needed.

## What this proves

The store handles static allowances and concurrent slots. Each payer needs a
stable, unique name within its domain. The adapter uses `Request::validate`,
`validate_ttl` and `Settlement::valid` for shared rules. It commits balance
changes and the replay receipt together and retries the whole transaction
on an explicit abort. A client with an uncertain result can replay the
same reservation ID and terms. The fixture advances a persisted time floor
to exercise expiration without sleeping.

The [tests](tests/contract.rs) cover static conformance scenarios and an
end-to-end lease, dispatch, settlement retry and replay from a new client.
Calendar policies, dynamic configuration and administration are outside
this example's scope.

## Scaling limits

Every attempt reads database time and the persisted domain clock in the
same serializable transaction as the quota operation. It uses the greater
value and writes the clock only on an advance. At millisecond resolution,
a domain can commit at most one clock advance per distinct millisecond.
A report or denial can still be the first operation to observe a new tick.
If each operation sees a new tick, this saves no writes.

The clock read still conflicts with concurrent advances under
[Spanner's default locking](https://docs.cloud.google.com/spanner/docs/transactions).
A retry samples time again. Reading every stripe and updating one inside
this transaction would still overlap other writers. The
[PostgreSQL clock experiment](../../bench/postgres-clock.md) relies on
different isolation and locking behavior.

Removing the shared row requires another source of nondecreasing time
across clients and payers. A payer-local clock lets a different payer see
an earlier time. Deleting a receipt and its last time evidence can allow
a duplicate admission after rollback. See the [clock counterexamples](../../docs/development/quota.md#check-clock-rollback-after-cleanup).
The emulator regression advances the floor to cutoff, sweeps, opens a new
client behind that floor and verifies both cross-payer time and replay.

Spanner uses [TrueTime](https://docs.cloud.google.com/spanner/docs/true-time-external-consistency)
for strong read timestamps. Using a separate strong read as a clock would
require proving its ordering relative to receipt and payer access.
Sampling before the transaction can leave an old timestamp in a request
that resumes after cleanup. A commit timestamp arrives too late to decide
admission inside that transaction.

An exact shared payer also requires coordination. The due-time index can
concentrate writes at the newest deadlines within a busy domain.

For a hosted design, first measure independent domains, unrelated payers
within one domain and one shared payer separately. Track commit latency,
aborts and retries. Partition only where all payers in a reservation can
still be updated atomically. Any finer clock scheme must preserve replay
and expiry across clock rollback and receipt cleanup.

Regional deployments keep quorum traffic within a region. The emulator
locks the entire database for read-write transactions and this transport
creates a session per operation. Local timings cannot predict hosted capacity.

## 100 ms checkpoint experiment

Keep `Store::local` for the precise store contract. To try the
[relaxed clock model](../../docs/development/quota.md#what-if-independent-payers-can-observe-different-times),
use `Store::local_checkpointed(port, domain)` with a fresh domain.
The first commit records the interval. A mismatched client returns
`Error::Backend`. The two modes share the schema and cannot switch
within an existing domain.

Each operation reads the domain checkpoint. Payer operations also read
the precise timestamps for every participating key and propagate their
maximum together with database time and the checkpoint. An aligned
timestamp needs no payer write because the shared checkpoint covers it.
The experiment retains payer timestamps even after receipt deletion.
Reports and denials can therefore create durable rows.

Unrelated observations can regress by up to 99 ms. Dispatch budgets use
the upper bound on previously observed time. A first use, replay, renewal
or settlement that straddles a boundary returns `Error::Unavailable`.
Retrying the same request may still miss settlement and incur the maximum
charge. Expiry uses the lower bound. Receipt deletion waits until the
checkpoint covers cutoff, up to 99 ms extra plus sweep scheduling delay.

### Storing time with balances

The checkpointed store reads `Balances.Observed` and `Balances.Payload`
together once per distinct payer per attempt. It keeps both in memory
until the transaction finishes. An accounting update includes any new
timestamp in the same row mutation. A report, denial or replay that only
advances time writes just `Observed`, preserving the payload. A timestamp
can exist before the first debit, so the payload is nullable. A missing
timestamp means the domain checkpoint suffices.

Run `mise run spanner:check` to reproduce the [experiment](src/experiment.rs).
The tests inject identical wall samples into the precise and combined
layouts. Reads count successful data requests (SQL queries and key reads).
Writes count acknowledged row mutations for clocks, balances and receipts.
They exclude index maintenance, replication and session management.

| Workload over one simulated second | Precise writes | 100 ms separate writes | 100 ms combined writes | Read requests, precise and combined |
| --- | ---: | ---: | ---: | ---: |
| 100 reports alternating between two keys | 100 | 100 | 100 | 200 |
| 20 lease cycles charging one payer | 140 | 130 | 90 | 140 |
| 20 lease cycles charging two payers | 180 | 210 | 130 | 180 |

The separate column uses the previous experiment's clock mutation counts
plus the same balance and receipt mutations. That layout used a separate
payer time table. The current schema replaces it with the nullable column.

Reports start on a checkpoint and repeat every 10 ms. For each lease cycle,
the client issues an ID every 50 ms, reserves 10 units per payer 10 ms
later and settles 2 units per payer 20 ms after issuance. Both modes finish
with 60 units available per charged payer. The final verification report
is excluded from the counts.

Each combined lease trace has 10 shared clock writes, 40 receipt writes
and 40 balance writes per payer. No extra payer timestamp writes occur.
Reports still require 90 timestamp-only writes plus 10 shared writes.
Different timing changes these counts. Checkpointed replay also reads the
balance payload when only the timestamp is needed. The experiment measures
neither bytes transferred nor hosted throughput. The precise clock remains
the default because the combined layout still has deadline uncertainty.
