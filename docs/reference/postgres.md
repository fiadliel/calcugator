# PostgreSQL 19 lease store

Enable the `postgres` feature for the experimental `postgres::PostgresStore`.
It implements `QuotaStore` and `QuotaReporter` for static `Allowance` and
`Concurrent` policies. Capacities, debits and actual usage each fit in
a `u32`. Leave request configs empty. Calendar periods, published plans,
administration and telemetry are outside this first implementation.

## Set up a namespace

Use one dedicated, trusted schema per namespace. In a migration transaction,
create the schema, set `SET LOCAL search_path = quotas` (using your schema
name), then execute [the schema SQL](../../src/postgres.sql), also exported
as `calcugator::postgres::SCHEMA`. Install it once. The functions run with
the caller's privileges. Only trusted application roles should have access
to these tables and functions.

Use `diesel-async` 0.10 with the `postgres` and `bb8` features. Configure
every pool connection with that same search path, for example by adding
`?options=-csearch_path%3Dquotas` to a PostgreSQL URL without other options.
Keep Read Committed isolation and use a writable primary, including for
reports. Each call runs in its own transaction.

```rust
use calcugator::postgres::PostgresStore;
use diesel_async::{
    AsyncPgConnection,
    pooled_connection::{AsyncDieselConnectionManager, bb8::Pool},
};

async fn connect(url: &str) -> Result<PostgresStore, Box<dyn std::error::Error>> {
    let manager = AsyncDieselConnectionManager::<AsyncPgConnection>::new(url);
    let pool = Pool::builder().max_size(8).build(manager).await?;
    Ok(PostgresStore::new(pool))
}
```

Implement `PostgresKey` on your bucket type. Return a stable, unique text
key without NUL bytes. Use `Cow::Borrowed` for a stored string. Keep the
policy and capacity for that identity consistent across callers.

## Call the store from Python

Run `mise run postgres:python` from the repository root with uv and mise
installed. The [Psycopg example](../../examples/postgres/demo.py) creates
a temporary namespace on the local PostgreSQL daemon, reserves credits
and a slot, repeats settlement and checks both balances before dropping
its schema. It uses the same SQL as Rust and needs no Rust build. Run
`mise daemon stop postgres` when you finish using the local daemon.

Run `mise run postgres:python-check` to verify the
[shared contract scenarios](../development/conformance.md#check-the-python-stores).
The [synchronous store](../../examples/postgres/pgquota.py) takes an idle
Psycopg 3 connection with autocommit enabled and the default tuple row
factory. Use a separate connection for each concurrent worker. Install
the schema once and give both languages the same search path.

With `examples/postgres` on your Python path and a configured connection
named `db`, a reservation looks like this.

```python
from pgquota import Store

store = Store(db, {"credits": {"allowance": 10}, "slot": {"concurrent": 1}})
request = store.request({"credits": 5, "slot": 1}, ttl_ms=30_000)
decision = store.reserve(request)
if isinstance(decision, dict) and "open_ms" in decision:
    # Simulated work consumed three credits and released the slot.
    result = store.settle(request, {"credits": 3, "slot": 0})
```

Only `open_ms` permits dispatch. Count remaining time from the start
of the reserve call and allow a safety margin. A denial includes
`denied` and `payer`. Terminal outcomes and errors such as `expired`
or `outside_window` are strings. Database exceptions propagate. After
an uncertain response, retry with the same request and identical usage.
Never repeat external work on replay.

The store fetches time from `quota_now()`, encodes the unsigned 128-bit
nonce as unpadded decimal text and sorts payers by name. Rust keys sharing
the namespace must use the same ordering and policies. Use `renew` with
a target total lifetime in milliseconds, `settle_actual` for verified
overages, and `report` or `usage` for balances. Schedule `sweep(limit)`
independently with a limit of 1 through 256.

## Charge a known cost

Use `PostgresStore::consume` for a final, known debit against one or
more static allowances. Issue the ID before sending the charge and keep
both the ID and the original costs available for retries.

```rust
use calcugator::{ReserveError, leases::ReservationId};
use calcugator::postgres::{PostgresKey, PostgresStore};
use std::collections::BTreeMap;

async fn charge<K: PostgresKey + Sync>(
    store: &PostgresStore,
    id: ReservationId,
    costs: &BTreeMap<K, u64>,
) -> Result<(), ReserveError<K>> {
    store.consume(id, costs).await
}
```

Obtain `id` with `store.issue(unique_nonce).await`. The charge respects
outstanding holds and commits all payers together. A denial charges
nothing and creates no receipt. Successful retries with the same terms
return success again. Success alone cannot tell you whether another
worker already performed the associated work.

Charges and leases share the same ID namespace. Reusing an accepted ID
for different amounts or a lease returns `Conflict` during the replay
window. At 60 seconds from issuance the ID is stale, including after
cleanup. An ambiguous result beyond that window requires reconciliation
before attempting a new charge.

Direct charges are final. Use a reservation for a concurrency slot or
when actual usage is uncertain. Continue running receipt cleanup even
for a namespace that only uses direct charges. The [cost comparison](../../bench/ladder.md)
covers fresh IDs and benchmark-only timestamp reuse.

## Reserve, retry and clean up

Call `store.issue(nonce)` with a unique 128-bit nonce. Keep the returned ID
and original request across retries. Only an open response permits the
original worker to proceed. Renewals set a total lifetime from admission.
Retry settlement with the identical mode and usage after a lost reply.
See the [lease contract](contract.md) for replay and settlement rules.

Each operation locks conflicting identities before sampling database time.
Four persistent [clock rows](../../bench/postgres-clock.md) retain a shared
high-water mark across wall clock rollback. Never reset them during cleanup.
A forward clock jump can expire leases early.

Use [database scheduling](#schedule-cleanup-in-postgresql) or call
`store.sweep(limit)` regularly even when no work arrives. Each call
processes up to 256 due receipts, skipping locked rows. An expired hold
charges its maximum allowance and frees its slots on sweep. Reports leave
holds intact. Only open holds require payer locks during cleanup.
The store deletes due terminal receipts together using their receipt
locks. A receipt can be deleted once both the deadline and the
60-second first-use window have passed. Continue periodic sweeps even
after an empty batch because another worker may hold locks.

Give the sweeper access to a connection under load. Use [store limits](../how-to/overload.md)
to reserve capacity within a dedicated pool. A separate small
pool using the same schema can isolate it from writer saturation.
See [cleanup under sustained load](../../bench/scale.md#sustained-traffic-and-sweeper-starvation).

A [PostgreSQL trigger](https://www.postgresql.org/docs/19/trigger-definition.html)
runs on a database event in the triggering transaction. Expiry alone
fires no trigger. If abandoned holds block all new reservations, an
insert trigger may never run. Calling the full sweep from a receipt
trigger also risks acquiring more payer locks after the writer already
holds some, violating the store's lock order. Schedule sweep calls in
their own transactions even if the application has no new work.

Run `mise run postgres:check` for the [integration tests](../development/conformance.md#check-postgresql-19).

## Schedule cleanup in PostgreSQL

When the quota database has [pg_cron](https://github.com/citusdata/pg_cron)
with second-based schedules, it can run cleanup independently of the
application pool. Use the default libpq job mode and permit local
connections for the scheduling role. The role needs permission to
schedule jobs, execute the store functions and modify store tables.
Use a trusted role with Read Committed isolation. The base schema has
no extension dependency and installs no jobs.

Run the [registration script](../../sql/schedule.sql) in the quota
database. Supply the actual schema name as a psql variable.

```sh
psql "$DATABASE_URL" -X -v quota_schema=quotas -f sql/schedule.sql
```

Record the returned job ID. Running the script again as the same role
updates the same named job. Each invocation runs up to 64 batches of
256, exits on a short batch, and commits each full batch before taking
more locks. The job restores the schema path in each transaction.
It runs once per second. Allow for scheduling delay when sizing slot
capacity. For subsecond expiry use a more frequent application sweep.

Check `cron.job_run_details` for failures and monitor backlog on the
primary. The following query uses the store's time and advances its clock.

```sql
SET search_path = quotas;
WITH sample AS (SELECT quota_now() AS t)
SELECT count(*) AS overdue, max(t - due) AS oldest_ms
FROM quota_receipt CROSS JOIN sample WHERE due <= t;
```

Remove the job as its owner before dropping or renaming the schema.

```sh
psql "$DATABASE_URL" -X -v quota_schema=quotas -f sql/unschedule.sql
```

Run `mise run postgres:cron` with Docker to verify registration,
multi-batch cleanup, abandoned slot release and removal in a private
PostgreSQL 19 container. The test publishes no ports.

