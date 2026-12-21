# Calcugator quota reference

The experimental `calcugator` crate reserves capacity in one or more
buckets. A bucket tracks the available units for one payer, such as a
tenant. A lease holds the reserved units until settlement or expiry.

| Look up | Sections |
| --- | --- |
| Store limits | [Backend capabilities](#backend-capabilities), [clients](#clients), [live usage](#live-quota-usage) |
| Budgets | [Policies](#bucket-policies), [plan changes](#tenant-plan-changes), [allowance retirement](#close-and-retire-an-allowance), [grants](#session-grants) |
| Requests | [Reservations](#reservation-lifecycle), [leases](#lease-protocol), [recovery hints](#recovery-hints) |
| Storage | [Memory](#memory-store), [replay window](#replay-window), [Redis](#redis-requirements), [PostgreSQL](postgres.md), [sweeper](#redis-sweeper) |

## Backend capabilities

Choose a store by the policies and operations your application needs.
The Rust `QuotaStore<K>` trait covers reservation, renewal, settlement and
cleanup. `QuotaReporter<K>` reads live balances. Memory and Redis also
provide `QuotaClient<K>` for dispatch and `QuotaAdmin<K>` for administration.
Check `Capabilities::MEMORY.validate(policy)` or
`Capabilities::REDIS.validate(policy)` at startup for those two stores.
The [PostgreSQL store](postgres.md) accepts only static `Allowance` and
`Concurrent` policies. It rejects unsupported policies with `Error::InvalidBucket`.

| Limit | Memory | Redis | PostgreSQL 19 |
| --- | --- | --- | --- |
| Capacity and debit | `u64::MAX` | `u32::MAX` | `u32::MAX` |
| Refill rate | `u64::MAX` | `u32::MAX` | Unsupported |
| Maximum spent plus held units | `u64::MAX` | 8,589,934,590 | 8,589,934,590 |
| Maximum explicit sweep batch | Caller limit | 256 | 256 |
| Exact sliding timestamps | Yes | No | No |
| Rotating slices | Up to `u32::MAX` | Up to 256 | Unsupported |
| Slice width resolution | Nanoseconds | Whole milliseconds | Unsupported |
| Published calendar periods | Yes | Yes | No |
| Direct charges with `consume` | No | No | Rust, allowances only |

## Clients

Use `&impl QuotaClient<K>` to write one function for memory and Redis.
The trait provides `reserve_one`, `reserve` and `reserve_configured`.
For code that also manages plans and allowances, use
`&(impl QuotaClient<K> + QuotaAdmin<K>)`. The second bound adds `create_grant`,
`publish`, `publish_schedule`, `close_allowance`, `finalize_grant` and `retire_allowance`. Await these
methods in generic
code. The concrete `MemoryClient` provides synchronous administration
methods. These bounds restrict generic code. Both concrete clients still
support administration.

See the [agent session example](../how-to/agent-session.md)
for a shared caller. Keep manual clock advancement, Redis sweeping and
shutdown in the code that owns the backend.

Share one client across requests. Both clients accept a function
that maps payer keys to charges. Each call to `reserve(amounts, limits)`
creates a separate reservation. The Redis client retries one ambiguous
reservation with the same ID. If the result remains uncertain, stop
the operation.

| Client | Clock and cleanup | Settlement |
| --- | --- | --- |
| `MemoryClient::new` | Advances elapsed time before reserve, renewal and settlement. Sweeps up to four due records per admission. | Synchronous. Leases default to 60 seconds. |
| `MemoryClient::manual` | `advance` moves both the store and dispatch clocks and sweeps up to 256 records. | Same as the automatic client. |
| `redis::RedisClient::new` | Uses Redis time. Run the [Redis sweeper](#redis-sweeper) independently. | Spawns a Tokio task with two attempts of up to 350 ms each within 800 ms. |

Both clients support `reserve_one(key, amount)` for one bucket and one
resource. The amount sets both the bucket debit and the dispatch limit.
Use `Charge::Meter(0)` to refund unused units or `Charge::Fixed` to report
the whole debit. For multiple buckets, use one `reserve` call so a denial
leaves all balances unchanged.

Supply at least one payer. Empty requests return `Error::InvalidBucket`.
A payer with a zero debit still participates in closure and plan checks.
Both clients check meter indices and debit amounts against the resource
limits before acquiring capacity. A mismatch returns
`ReserveError::Failed(Error::InvalidMapping)` without a store call.
Supply the expected plan to override the default mapping. The store
checks its revision only after the mapping passes local validation.

All clients reserve a 100 ms dispatch margin. Set the memory lease lifetime
with `MemoryClient::new(charge).with_lease_ttl(duration)?` or the same method
on a manual client. The lifetime must exceed the dispatch margin.

Pass the request timeout to `RedisClient::new`. By default the client adds
900 ms for dispatch and settlement. If delivery fails, the store applies maximum usage
at expiry. Sweeping returns concurrency slots. Both clients accept whole
milliseconds up to a total lease lifetime of `u32::MAX` milliseconds
(about 49 days). A longer lease delays recovery after a worker crash.

## Live quota usage

Import `calcugator::QuotaReporter` and call `client.report(&keys).await?`
on either client or store. The [multi-payer example](../how-to/reserve.md)
reads three balances at once. A handler that only reads reports can take
`&impl QuotaReporter<K>`. Authorize the requested keys in your application.

The report contains one store timestamp (`as_of_ms`) and a `payers` map.
Read `row.usage.available()` for free units and `row.availability()` for
the [one-unit availability state](contract.md#live-reports). Each row
includes the published `revision`, token `refill_per_sec`, fixed or scheduled window
`reset_at_ms` and earliest rolling `next_expiry_ms` when applicable.
A rolling expiry can release only part of a balance.

Memory reads hold one ledger lock. Redis reads run one script. An empty
or duplicate key list fails with `Error::InvalidBucket`. Limit each request
to the payers you need because other writers wait during the read.

Call `client.usage(&payer)?` on `MemoryClient` or `client.usage(&payer).await?`
on `RedisClient`. The corresponding stores offer the same methods.
Each call reads one payer. Use `snapshot.available()` for free units from
that same read. A concurrent reservation can change the balance immediately.

| Snapshot | What you can report |
| --- | --- |
| `Usage::Balance { capacity, spent, held }` | Current limit, charges still counting against it, and outstanding debits. |
| `Usage::Blocked` | Closed allowance, missing grant or missing calendar coverage. Free capacity is zero. Read the balance before closing if you need a snapshot. |

For a 10-credit allowance, reserving 5 shows 0 spent, 5 held and 5 free.
After settlement at 3, the same payer shows 3 spent, 0 held and 7 free.
A plan downgrade or [overage](overage.md) can leave debits above capacity. Only free units clamp
to zero.

Automatic memory and Redis reads apply elapsed time. Manual memory reads
use the last clock advance. Reads don't sweep expired holds. Redis may
still have queued settlements. Concurrent slots count as held until
release. Token refill, window rollover and retirement discard earlier
usage, so these snapshots can't reconstruct historical totals.

## Bucket policies

Implement `Bucket::policy` with a stable default for each key. Use separate
keys to apply several limits to the same usage meter. For example, a shop
can spend product credits against both a purchased allowance and a daily
cap. Reserve both keys together and map each to `Charge::Meter(0)`.

| Policy | When capacity returns |
| --- | --- |
| `Allowance { capacity }` | Settlement returns unused units. Spent units stay spent for the lifetime of the store. |
| `Grant { capacity, create_before_ms }` | An [explicit grant](#session-grants) spends like an allowance. Closed grants can be deleted completely. |
| `TokenBucket { capacity, refill_per_sec }` | Each whole second restores spent units up to capacity minus outstanding holds. A zero rate disables refill. |
| `ScheduledWindow { capacity, schedule }` | Each [published period](#calendar-quotas) starts a full balance. The schedule ID can be shared across payers. |
| `FixedWindow { capacity, period_secs, offset_secs }` | Each boundary starts a full balance. The store attributes usage to the window in which it admitted the reservation. |
| `SlidingWindow { capacity, period_secs, precision }` | Each debit ages out individually or with its time slice. |
| `Concurrent { capacity }` | Settlement or an expiry sweep returns every reserved slot, regardless of reported usage. |

For a fixed window, supply a nonzero period in seconds. Boundaries occur
at Unix seconds congruent to the offset modulo the period. For a daily
reset at 06:00 UTC, set the period to 86,400 and the offset to 21,600.
These are fixed durations. Calendar months and daylight saving changes
require a different policy. A caller can use two full windows in quick
succession across a boundary.

An ID issued before the boundary can fund a new reservation afterward.
The store uses the first successful reservation time. Neither settlement
nor expiry can credit a later window. Other buckets in the reservation
still settle normally.

Concurrency limits count live reservations. To limit operations, reserve
one slot per operation and use `Charge::Fixed`. A slot stays occupied until
the store processes settlement or sweeps the expired lease. External work
can continue after cancellation or expiry. Enforce provider deadlines
separately if you need to bound work still running at the provider.

### Calendar quotas

Use a distinct schedule ID for each timezone, cadence and tolerance.
Give every payer a separate bucket. A single publication covers all buckets
referencing that schedule. A trusted publisher resolves dates to UTC Unix
seconds. Sweepers and clients that only consume published periods need
no timezone data.

Enable the optional `calendar` feature for on-demand publication with
Jiff 1 and bundled IANA data. Choose `Calendar::daily`, `weekly` (ISO Monday),
`monthly` or `yearly`. The default tolerance is two hours.

```rust
# #[cfg(feature = "calendar")]
# fn example<K: calcugator::Bucket>() -> Result<(), calcugator::Error> {
use calcugator::{Calendar, MemoryStore};
use std::time::Duration;
let calendar = Calendar::monthly("Europe/Copenhagen")?
    .with_tolerance(Duration::from_secs(7200))?;
let store = MemoryStore::<K>::default().with_calendar(42, calendar)?;
# Ok(())
# }
```

Register the same ID as the payer's `ScheduledWindow` on `MemoryClient`,
`MemoryStore` or `RedisStore`. For Redis, call `store.with_calendar(42, calendar)`
before sharing the store with clients. New reservations trigger publication
on first use and after expiry. Reads, replays and settlement never advance
the period. During an active period the Redis store runs one reservation
script. On a coverage miss it reads the stored window, proposes a period
using the Redis clock and retries the same request. Each schedule gets at
most one such attempt per call. Publication survives a subsequent denial.

Use `calendar.window_at(unix_seconds)` to inspect a calculated window.
For manual publication without the feature, construct the schedule directly.

```rust
use calcugator::{Policy, Schedule};
let policy = Policy::ScheduledWindow { capacity: 100, schedule: 42 };
let march = Schedule {
    period_id: 202603,
    period: "month".into(),
    timezone: "Europe/Copenhagen".into(),
    tzdb_version: "example".into(),
    starts_at: 1_772_319_600,
    ends_at: 1_774_994_400,
    tolerance_secs: 7200,
};
```

Call `publish_schedule(42, march)` on a store or client during March.
Read `schedule(42)` for the accepted window. The store retains only the
latest period. Use increasing IDs such as YYYYMMDD, ISO week-year and
week number YYYYWW, YYYYMM or YYYY. The [Python helper](../../examples/python/calendar_windows.py)
uses Monday for ISO weeks, the earlier ambiguous midnight and the first
valid instant after a midnight gap. A skipped day has no budget.

* The first window must contain store time in `[starts_at, ends_at)`.
  Use whole seconds from 0 through 253402300799.
* A repeat of the active ID with the same cadence, zone and tolerance
  leaves the stored times, timezone database version and balances intact.
  Older IDs return `RevisionConflict`.
* Once the stored end passes, publish any higher ID with an end after now.
  Its start can be at most `tolerance_secs` ahead of now. The store clamps
  that start between the old end and now. A dormant calendar can skip
  periods without accumulating unused capacity. Invalid proposals return
  `InvalidBucket`. A changed timezone database release is allowed.
* For example, if the old period ends at 22:00 UTC and updated rules put
  the next start at 23:00, a two-hour tolerance allows the next period at
  22:00. If updated rules say 21:00, the old balance still lasts until 22:00.

Publish at rollover or on demand. Missing or expired coverage blocks
usage reads and returns `Error::ScheduleUnavailable` on new admission.
Reusing an expired ID cannot extend it. A retry hint points to the stored
end and assumes a publisher will supply the next period. Replays and
late settlement keep their original admission window.

### Sliding windows

Use `Policy::SlidingWindow` to cap usage
in the preceding `period_secs` seconds. The store counts the maximum from
admission until settlement and then counts the reported usage for the
rest of that period. Lease expiry retains the maximum for the remainder
of the period. A late refund cannot credit a newer debit.

Choose a precision for each key.

- `Precision::Exact` keeps a counter per distinct admission timestamp.
  A debit at time `t` stops counting at `t + period`, down to the
  store clock's nanosecond resolution.
- `Precision::Rotating { slices }` divides the period into slices of equal
  width, rounded up to whole nanoseconds. It rounds admission time up to
  the next slice boundary, leaving timestamps on a boundary unchanged.
  Each debit can count for less than one extra slice. At most `slices + 1`
  counters overlap per key. A request can be denied while the oldest
  slice still contains expired usage.

For example, with a ten-second period and five slices, a debit at 0.1
seconds expires at 10.1 seconds with exact timestamps and at 12 seconds
with rotating counters. Both policies limit usage by admission time.
A provider that bills by dispatch time can see a different distribution.

The store removes expired counters on access. An idle key can retain
expired entries until bounded cleanup reaches them. A denial may scan
several counters to find the first time enough units expire. See the
[precision comparison](../../bench/quota.md#sliding-window-precision)
for measured extra denials.

Redis accepts rotating slices whose width is a whole number of
milliseconds. For example, five slices over ten seconds work, but
three slices over ten seconds don't. The Lua script retains each debit's
original expiry through settlement and schedules idle cleanup for the
last active slice.

## Tenant plan changes

Keep the same payer key when a tenant changes plans. Publish the new
`BucketConfig` once per key. Pass the expected configuration from your
tenant lookup on each reservation. This example uses `MemoryClient` and a tenant whose
default policy is `Policy::Allowance`.
For `RedisClient`, await `client.publish(tenant.clone(), plan).await?` and
use the same `reserve_configured` call.

```rust
use calcugator::{Bucket, BucketConfig, Charge, MemoryClient, Policy, Reservation};
use std::collections::BTreeMap;

async fn reserve_for_tenant<K: Bucket + Send + Sync + 'static>(
    client: &MemoryClient<K>,
    tenant: K,
) -> Result<Reservation<K, 1>, Box<dyn std::error::Error>> {
    let plan = BucketConfig {
        revision: 42,
        policy: Policy::Allowance { capacity: 100_000 },
        charge: Charge::Meter(0),
    };
    client.publish(tenant.clone(), plan)?;
    let amounts = BTreeMap::from([(tenant.clone(), 50)]);
    let configs = BTreeMap::from([(tenant, plan)]);
    Ok(client.reserve_configured(amounts, [50], configs).await?)
}
```

Each publication takes effect independently of admission. An identical
retry succeeds. Older revisions and conflicting definitions of the same
revision return `Error::RevisionConflict`. Both stores retain the latest
plan per published key after balance cleanup. Republish in-memory plans
on startup before accepting requests. Redis keeps plans in the namespace
across client restarts.

You can change capacity, token refill rate and charge mapping. Keep the
policy kind, window length, reset phase and sliding precision fixed,
including on the first change from the default. The previous rate applies
through the last whole second before publication. Existing reservations
keep their charge mapping. If spending and holds exceed the new capacity,
available units stay at zero until the excess clears.

Include every published payer in the configuration map and omit static
payers. The client checks all plans before debiting any payer. A missing,
extra or different plan returns a denial with `Recovery::RefreshPlan`. Refresh the tenant
lookup before starting a new reservation. The plain `reserve` and
`reserve_one` methods expect static payers.

For low-level calls, set `Request::configs` to the same map. An existing
ID replays its original terms across plan changes. Changing the map on
replay returns `Error::Conflict`. A new ID with stale terms identifies
the payer whose plan needs a refresh. Direct settlement reports final
bucket units.
`Reservation` applies the configured charge mapping to dispatch usage.
Use `RedisClient::lease_configured` to attach a configured Redis lease
to a local reservation.

## Close and retire an allowance

Use a unique `Allowance` key per session. Include it in every step alongside
the tenant and global payers. A subagent can add its own allowance to the
same reservation. An idle session needs no lease.

1. Call `close_allowance(key)` to stop new reservations and plan updates.
   This also blocks zero-unit reservations. Available capacity reads as zero.
   Already admitted workers retain their leases and can settle or expire.
   To interrupt those workers, cancel them separately.
2. Keep sweeping the store. Call `retire_allowance(&key)` to discard the
   balance and plan. A return value of `false` means cleanup is pending.
   Retry after a later sweep. Both stores retain receipts until the later
   of the replay cutoff and lease deadline. The local `MemoryClient` has
   no replay receipts and can retire after the last debit settles or expires.

Both calls are idempotent. Closing a key that has never been used also
blocks future work. Retirement requires prior closure. Other policy kinds
return `Error::InvalidBucket`. A higher revision cannot reopen a closed key.

Each retired `Allowance` key leaves a permanent marker in the store. Budget storage
for one marker per session. A fresh memory store loses these markers.
Restore closed keys from durable session records before accepting work
after a restart. Redis retains markers for the lifetime of the namespace.

## Session grants

Use `Policy::Grant` for sessions where you can issue a unique key with a
fixed creation deadline. A trusted scheduler must supply both values.
Include the deadline in the key's ordering and Redis encoding. Never extend
it, reuse an ID or accept a replacement key from a worker. After cleanup
the store has no history to detect a newly issued grant for the same session.

For [external ledger settlement](../how-to/ledger.md), replace steps 4 and 5
with [grant finalization](contract.md#optional-grant-finalization). Only
ordinary closure schedules the grant for automatic cleanup.

1. Choose `create_before_ms` once. Use Unix milliseconds for Redis and
   `MemoryClient::new`. Manual clocks start at zero. Both stores accept
   timestamps up to 99,999,999,999,999 ms. For Redis, you can get the store
   time from `RedisStore::issue(nonce).await?.issued_ms`.
2. Call `create_grant(key)` before that time. A duplicate succeeds while
   the grant is active, even after the deadline. It preserves spending,
   holds and the current plan. A plan update can change capacity and charge
   while keeping the deadline fixed.
3. Reserve each step as usual. The deadline only limits creation. Missing
   and closed grants report zero available units and reject new work with
   `Recovery::AllowanceClosed`. A reservation or plan update cannot create
   a grant.
4. Call `close_allowance(key)` when the session ends, even if creation
   timed out. Closing before creation blocks delayed delivery. Existing
   leases can settle or expire.
5. Keep sweeping. Once the creation deadline has passed and all receipts
   are gone, sweeps delete the closed grant, including its marker.
   `MemoryClient` checks up to four grant markers per clock update and
   keeps no replay receipts. To check a specific closed key, call
   `retire_allowance(&key)`. It returns `false` while cleanup is pending.

The [shared grant tests](../../tests/grants.rs) exercise
both stores. Session abandonment still requires a scheduler to close the
grant. An active grant never expires automatically.

### Recovery requirements

Redis stores the highest observed time in the namespace's `clock` key.
The script advances it atomically with quota operations. A slower clock
after a restart delays cleanup until time catches up. Preserve the clock
and all acknowledged quota writes together, even after deleting the last
grant. If recovery can lose writes, stop admission until you reconcile
sessions with a durable authority.

Memory stores lose all state at restart. Keep grants local to one process
lifetime or restore session state and reject stale deliveries before
resuming work.

## Reservation lifecycle

`Reservation<K, N>` tracks `N` resources for payer keys of type `K`.
You choose the resource order and use it in every array. With
`[sql_units, counts]`, index `0` measures SQL work and index `1` counts scans.

| API | Effect |
| --- | --- |
| `Reservation::new` | Binds the first lease to resource limits, a dispatch margin, and a function that assigns each payer a charge. |
| `Charge::Meter(i)` | Charges the usage at index `i`. Each payer on that meter must reserve exactly `limits[i]`. |
| `Charge::Fixed` | Reports the full debit even when the operation dispatches no work. The bucket policy determines when capacity returns. |
| `attach` | Adds a lease before dispatch. After the first successful dispatch, even a fully refunded one, it returns `Error::AlreadyDispatched` and submits zero usage for the new lease. |
| `remaining` | Returns the shortest confirmed dispatch interval across all leases, after subtracting the margin. |
| `renew` | Requests a total lifetime for each lease in attachment order. See [renewal](#renew-a-long-running-call). |
| `dispatch` | Debits every resource together. Returns `Error::BudgetExceeded` if any limit would be exceeded or `Error::Closed` if any lease has at most the dispatch margin left. |
| `Dispatch::finish` | Refunds the difference between the dispatch maximum and confirmed usage. An overrun in any resource returns `Error::BudgetExceeded` and retains every maximum for that dispatch. |

Dropping a dispatch ticket retains the dispatch maximum. Dropping the
reservation submits one usage report per lease. A lease dropped on its
own reports maximum usage. Close handlers must
never panic or block on network I/O.

`Lease::settle` checks the usage function locally. If any amount exceeds
its maximum, the handler receives full debits for all payers and the
caller receives `Error::InvalidUsage`. Success means the handler received
a `leases::SettlementReport`. Its `send` method returns the store outcome.
Each attached lease settles independently.

## Lease protocol

See the [portable store contract](contract.md) for versioning, result codes
and rules shared across implementations.

If you use the low-level protocol directly, call `Lease::acquire` only
once per ID. The store deduplicates debits. Replaying a successful reserve
can still produce a second local handle to the same debit.

A single worker owns each reservation ID. Only that worker may dispatch
work. The store controls the clock.

| `QuotaStore` method | Result |
| --- | --- |
| `reserve` | Holds all payer maxima atomically. A denial leaves no record. A replay returns the remaining lifetime or the final outcome. |
| `renew` | Extends an open lease to a target lifetime measured from admission. Returns the remaining time or terminal outcome. |
| `settle` | Accepts usage for every original key, including zeroes. An invalid initial report leaves the lease open for correction. A conflicting replay fails. |
| `settle_actual` | Records verified [overages](overage.md) on positive consumable debits. Repeat the same operation on retry. |
| `sweep` | Processes a bounded number of due records. Expiry applies maximum usage and releases concurrency slots. |

If a reply is lost, retry with the same ID and payload. A replay never
authorizes a second dispatch. `Lease::acquire` retries one ambiguous
reservation. For a remote store, `Lease::remaining()` measures elapsed
time from the local start of the successful request. For `MemoryStore`
it follows the manual clock. After expiry and before the replay cutoff,
settlement returns `Outcome::Expired` even before the next sweep. At the
cutoff, the store rejects the ID with `Error::OutsideWindow`.

### Renew a long-running call

`Reservation::renew` accepts a total lifetime from admission in whole
milliseconds from 1 through `MAX_LEASE_TTL` (4,294,967,295 ms).
See [Renew a long-running call](../how-to/renew.md) for a worked example.

Renewal preserves the original resource limits, usage and charge mappings.
`Reservation::remaining()` and successful renewal return the shortest
confirmed time left **after** the dispatch margin. For a standalone
`Lease`, `renew` and `remaining` return the time before subtracting any margin.
A remote estimate counts from the start of the successful RPC. Use the
handle that owns dispatch to renew. A separate `QuotaStore::renew` call
can't update a remote handle's clock.

#### Handle partial renewal

The reservation renews the original lease first, followed by each
attachment. Calls to separate stores commit independently. On failure,
`RenewalError::confirmed` counts the successful calls before the first
failure. `RenewalError::error` carries its cause. If all leases replied
but the margin ran out, the count includes every lease and the error is
`Error::Closed`.

Confirmed extensions survive errors and cancellation. The failing call
might also have committed. Later leases keep their previous deadlines.
Dispatch checks all leases, including during renewal. Bound the heartbeat
wait by the remaining safe interval. Stop work if you can't confirm an
extension in time. Stop heartbeats before settlement, grant finalization
or client shutdown. Keep sweeping independently.

See the [portable renewal rules](contract.md#optional-lease-renewal).

## Recovery hints

Reservation calls return `ReserveError<K>`. Match `Denied { payer, recovery }`
to inspect the original key and the recommended action. `Failed(Error)`
covers failures without an attributable payer. For example, a transport
failure can leave the outcome unknown. The methods `payer()` and `recovery()`
return these details when available.

| `Recovery` variant | Recommended action |
| --- | --- |
| `RetryAfter { seconds }` | Wait for the estimated refill or window reset. |
| `WaitForCapacity` | Wait for another reservation to release capacity. |
| `RequestQuota` | Request more quota. Settled usage prevents admission. |
| `ReduceRequest` | Lower the maximum to fit the payer's limit. |
| `AllowanceClosed` | Stop issuing work for this key. |
| `Backoff` | Pause before trying again. The store is overloaded or the service or lease is unavailable. |
| `RefreshPlan` | Fetch the current plan before reserving again. |

Both stores reject extra configuration keys before checking replay receipts
or balances. For a valid set of keys, both report one decisive payer. A closed
allowance takes precedence over a plan mismatch, followed by an oversized request, an exhausted
allowance, a live hold and a timed shortage. For timed shortages the payer
with the longest delay wins. Ties follow the key's `Ord` order.

Payer keys can contain tenant IDs, IP addresses or session IDs. The error's
`Display` and `Debug` output omit them. Before retrying, verify that repeating the operation is safe.

## Memory store

The automatic `MemoryClient` samples Unix time at startup and advances
using monotonic elapsed time. Manual clocks start at Unix second zero.
Both memory stores apply elapsed time when reading or updating a bucket.
They index token buckets by time to full refill and fixed windows by reset
time. Each whole-second clock update removes up to 64 due entries, and
each admission attempt can remove four more. Sliding counters use a
separate expiry index with the same cleanup budget. A cleanup backlog cannot
delay a refill or reset. Partially spent allowances stay in memory until retirement.

Use `client.usage(&key)?.available()` to refresh the automatic clock and
read free capacity. Propagate read errors so a store failure stays
distinguishable from an exhausted budget.

The high-level `MemoryClient` keeps no terminal receipts. Each hold has a
unique local ticket, even when several share a deadline. The client
settles each hold once and discards it immediately. If you need replay
receipts for a transport, use the low-level `MemoryStore`.

`MemoryStore` uses a clock you advance. Call `advance` once per elapsed
interval across the whole store to apply refill. Call `sweep_now` to
reclaim expired holds and receipts. Leases acquired from `MemoryStore`
follow its manual clock. Advancing to the deadline stops dispatch even
before a sweep. A custom manual store must implement
`QuotaStore::local_remaining` to provide the same guarantee. Restarting
the process clears all balances and receipts.

## Replay window

A reservation ID combines the backend's issue time in milliseconds with a
unique 128-bit nonce. Keep both unchanged across retries. The first
reservation must arrive within 60 seconds of issuance. Its lease starts
when the store admits it and initially lasts for the requested TTL.
Only explicit renewal can extend the deadline.

The store keeps the receipt until the later of the lease deadline and
60 seconds after issuance. During that interval you can replay the
original request or settlement, including after the first minute of a
long lease. After the cutoff, even a larger TTL cannot reopen the ID.
A sweep reclaims expired holds before removing idle receipts.

## Redis requirements

Use [optional local limits](../how-to/overload.md) to bound concurrent
Redis calls and queue delay while reserving capacity for completion and cleanup.

For clients in other languages, see the [Redis protocol](redis-protocol.md).

Enable the `redis` feature on `calcugator` and use a Tokio runtime with
I/O and time enabled. Import `RedisClient`, `RedisStore`, `RedisConfig` and
`RedisKey` from `calcugator::redis`.

Share a `RedisStore` across clients. Each new admission returns Redis time
for the next reservation. `RedisClient` automatically uses
`RedisStore::issue_cached` with a fresh random nonce. The store reuses a
sample for less than one second from the start of the Redis call. Cold
and idle callers share a clock read. Use `RedisStore::issue` to explicitly
read the clock. The store never advances a sample using local time.

Keep the resulting ID for all retries, even if a newer timestamp becomes
available. The lease lifetime starts at admission. See the [concurrent
client measurements](../../bench/contention.md).

Each `RedisStore` shares a multiplexed connection. Concurrent callers wait
for the same connection attempt and receive its result. When a connection
breaks, the next call can reconnect immediately. If connection setup fails,
the next attempt waits until 20 ms after the failure. Consecutive failures
double the delay up to 200 ms. The delay counts against settlement
deadlines. A late error on an old connection leaves its replacement intact.

Reconnection doesn't replay a command. After an ambiguous reply, follow
the [lease replay rules](#lease-protocol) and reuse the original ID.

If the timestamp falls outside the replay window, the client rejects that
operation and discards the stale timestamp. Only a new operation can
request another ID.

Construct the store with `RedisStore::new(RedisConfig { url, namespace })`. Use a
nonempty namespace containing only ASCII letters, digits, hyphens and
underscores. Implement `RedisKey` with a stable unique string for each payer. All clients must
agree on key ordering, encoding and bucket limits. Amounts, capacities
and refill rates must fit in a `u32`. Redis Lua `cjson` writes 14 significant
digits, enough for those values and current 13-digit millisecond timestamps.

An invalid namespace returns `Error::InvalidBucket`. Redis I/O errors return
`Error::Unavailable`. An invalid URL or script failure returns `Error::Backend`.
Avoid automatic retries for backend errors. For a quota denial, check
[`Recovery::RetryAfter { seconds }`](#recovery-hints) for a delay.

Use `RedisClient::new_with_timing` with `SettlementTiming { attempt, total }`
to change settlement deadlines. Both durations must be positive whole
milliseconds. Two attempts must fit the total. The client adds the total
and a 100 ms dispatch margin to the request timeout when setting the TTL.

After stopping incoming requests, drop the reservations and await
`client.shutdown()` before stopping Tokio. It closes admission and waits
for outstanding acquisition, lease and settlement work. Bound the wait
with `tokio::time::timeout` if a request might retain a lease indefinitely.
Cancelling the wait leaves admission closed. Further admissions return
`Error::ClientClosed` without a retry hint. An expired lease still returns
`Error::Closed` on dispatch. A completed drain doesn't
guarantee delivery. Enable [best-effort telemetry](telemetry.md) to
monitor `settled`, `expired` and `settlement_unconfirmed` events.
Expiry still applies the bucket policy if a report never arrives.

Use `RedisStore::publish` to revise a plan within the namespace.
Each operation runs one
[Lua script](../../src/leases.lua). The store tracks the
highest Redis time it has seen in each namespace so a clock rollback cannot reopen
old IDs. Large forward jumps can expire leases early. Allow for clock
error when you set the dispatch margin.

The keys for buckets, configs, records, deadlines, cleanup, clock and allowance
receipt counts (`refs`) plus shared calendars (`schedules`) share the
`calcugator:{namespace}:v1:` prefix. The hash tag places them in one cluster
slot so a global bucket can participate in every atomic reservation.
Use the same script revision across clients sharing a namespace.
See [sliding bucket storage](redis-protocol.md#sliding-bucket-storage).

One primary executes all scripts for a namespace, including JSON and MessagePack
encoding and decoding. Adding shards cannot increase throughput for a single hot
namespace. To spread load across primaries, give independent groups of
payers separate namespaces. Keep payers that share a budget or need to
reserve together in the same namespace.

The client connects directly to one writable primary. Cluster routing
and failover are outside this experiment. Keep these keys exclusively
owned by the script. Use sufficient memory and a no-eviction deployment.
Losing keys or acknowledged writes invalidates the accounting guarantees.
Script isolation does not roll back writes on a runtime error.

## Redis sweeper

`RedisStore::run_sweeper` runs a cleanup loop until its shutdown future
completes. `RedisStore::sweep` runs one batch. See
[Run a Redis sweeper](../how-to/sweep.md) for a Tokio example.

The driver starts immediately. A full batch triggers another call after
yielding to Tokio. A smaller batch starts the idle delay. Each driver
awaits one call at a time.

| `SweeperConfig` field | Default | Meaning |
| --- | --- | --- |
| `batch_size` | 256 | Positive record limit per script call. Redis caps larger values at 256. |
| `interval` | 1 second | Nominal delay after an empty or partial batch. |
| `jitter` | `true` | Randomize idle and retry delays. Set to `false` for fixed timing. |
| `timeout` | 2 seconds | Time allowed per call, including connection setup. |

Both durations accept 1 through 4,294,967,295 whole milliseconds.
With jitter enabled, each idle delay is 80% to 120% of the interval
in whole percentage steps. The default range is 800 to 1,200 ms.
Transport failures and timeouts start a nominal 100 ms delay that doubles
to a maximum of 5 seconds. Retries use the same jitter range except at
the cap, where they wait 4 to 5 seconds. A successful call resets the
backoff. Other errors stop the driver. Check [sweep telemetry](telemetry.md#event-fields) for failures.
A timeout can hide a committed batch. The next call processes remaining
work without repeating charges.

Shutdown interrupts idle and retry delays. It waits for the current call
to finish or time out, then returns without draining future expirations.
Keep another driver running if leases can outlive this process.

Redis keeps expired leases in a separate queue from terminal receipts
and idle buckets. Each sweep processes due leases first, then spends the
remaining batch capacity on cleanup. A daily reset can queue many buckets
at once without delaying the release of expired slots. If a sweep fills
its batch, schedule another promptly so cleanup can catch up.

`RedisStore::sweep_backlog()` reports work due at `as_of_ms` in one
namespace. It counts deadlines at or before that time in `expired_leases`
and due maintenance entries in `cleanup_due`. The two oldest lag fields
are optional durations. A deadline reached exactly now has zero lag.
An empty queue of due work has no lag value. Future deadlines and
receipts still inside the replay window don't count. This separate
read updates the namespace clock and leaves accounting unchanged.
See [deployment and monitoring](../how-to/sweep.md#choose-where-to-run-cleanup).

After the last hold on a token bucket closes, Redis schedules cleanup at
full refill. A new hold cancels that entry. Redis can discard a fixed
window at its boundary even with older leases open. A partially spent
allowance retains its balance until retirement.
