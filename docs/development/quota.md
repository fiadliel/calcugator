# Test shared quota accounting

Run Rust checks from the repository root with Rust 1.100 or later.
For the model checks, set `TLA2TOOLS_JAR` to the absolute path of
`tla2tools.jar` for TLC 2.19. Each model section starts in `spec/` unless
it specifies another directory.

Start with the [portable conformance suite](conformance.md) to check
observable results on both stores. Use the traces and models below for
implementation details and longer sequences. For actual disconnects and
process crashes, [test Redis failure recovery](failures.md).

## Compare the memory and Redis stores

Start a disposable Redis instance on port 6379. From the repository root,
run the [differential checks](../../tests/redis.rs). The tests use isolated namespaces and leave test data behind.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo test -p calcugator --features redis --lib --test leases --test redis --test grants \
    --test agent_sessions --test policies --test revisions --test sliding -- --include-ignored
```

The tests compare the reference store and Redis after each step of a
96-operation trace with refill disabled. Separate tests exercise expiry,
receipt eviction, lost replies, concurrent clients and live holds during
refill.

## Check spending across agent turns

Run the [agent session test](../../tests/agent_sessions.rs)
against both stores with the disposable Redis instance running.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo test -p calcugator --features redis --test agent_sessions -- --include-ignored
```

Each tool call reserves its maximum against the global, tenant and session
allowances together with one provider slot. A subagent also pays from its
own allowance. The test changes the tenant plan while a call is running
and checks that the original call can settle under its original terms.

The session starts with 12 credits. Two competing calls each request 7.
Only one starts and it spends 3. A subagent spends 2 more. Cancelling a
queued call costs nothing. Cancelling after dispatch costs 2 because
usage is unknown. A lost report costs the last call's maximum of 3.
After a simulated day, the session still has 2 credits and both provider
slots are free.

The test simulates the provider. In an application, pass the dispatch cap
to the provider and use its idempotency key when retrying a call. Replaying
a quota receipt only deduplicates accounting. The scheduler must stop
issuing work for cancelled sessions and keep session IDs unique.
The final steps [close and retire the allowance](../reference/quota.md#close-and-retire-an-allowance)
while checking that settlement and expiry still release provider slots.

## Check attached renewal

The [renewal model](../../spec/Renewal.tla) follows one worker with two
leases admitted one tick apart. Each starts with two ticks of lifetime.
The worker can request a total lifetime of two to four ticks, stop after
either call, lose a reply or receive it after time advances. The store
can expire a lease before the worker gets its reply.

From `spec/`, run the model with TLC 2.19.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" Renewal
```

TLC checks **2,261 distinct states**. It compares each deadline with
the largest committed target from admission. It checks that expiry
prevents renewal even before cleanup and that a worker with more than
one tick of dispatch time on both leases still holds both at the store.
Fair clock advancement and sweeping eventually reclaim both holds.

To reproduce a fault, insert `-config FILE` before `Renewal`. Expect the
named invariant or action property to fail.

| File | Check | Fault |
| --- | --- | --- |
| `RenewRelative.cfg` | `TargetBound` | Calculate the deadline from the retry time. |
| `RenewPartial.cfg` | `SafeDispatch` | Apply the first lease's confirmation to both handles. |
| `RenewRevive.cfg` | `NoRevival` | Accept a renewal exactly at expiry. |

The model assumes a common clock and one outstanding heartbeat. It checks
dispatch eligibility at every state. The [Redis failure tests](failures.md)
exercise overlapping replies and clock jumps. The [portable scenarios](../../spec/lease-renewal.json)
also cover receipt retention after an extension.

## Check overage settlement and finalization

The [grant settlement model](../../spec/GrantSettlement.tla) starts with
an active grant of four units and a possible plan increase to six.
Two requests reserve two units each. A third reserves zero units. Each
also needs a slot. Reports can charge up to six units, and the store
can represent at most seven spent plus held units. An expired request
charges its reservation. The coordinator can close admission at any time.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" GrantSettlement
```

TLC checks **72,280 distinct states**. It reconstructs charges from
per-request history, checks the capacity available at each admission
and verifies that a final total stays stable through receipt cleanup.
A zero-unit request can still own a slot after the total becomes final.
Even then, its receipt prevents retirement.

Insert `-config FILE` before `GrantSettlement` to reproduce each failure.

| File | Check | Fault |
| --- | --- | --- |
| `SettlementClamp.cfg` | `Accounted` | Discard spending above the ceiling. |
| `SettlementDouble.cfg` | `Accounted` | Charge an accepted report a second time. |
| `SettlementOverflow.cfg` | `Accounted` | Accept six spent units while two remain held. |
| `SettlementIgnoreDebt.cfg` | `Admission` | Admit new positive work while spending exceeds capacity. |
| `SettlementChargeZero.cfg` | `FinalStable` | Charge a zero-unit lease after the coordinator reads the final total. |
| `SettlementAutoForget.cfg` | `Handoff` | Delete the grant before external confirmation. |
| `SettlementEarlyRetire.cfg` | `Handoff` | Retire while a receipt still pins the grant. |

Eventual retirement assumes fair clock advancement, expiry, cleanup,
finalization, external confirmation and retirement attempts. The
[coordinator](../how-to/ledger.md) must wait for confirmation. Calcugator
can't verify the ledger write. The model treats each store update as
atomic and abstracts rejected calls and ordinary retries as unchanged
state. Use the [overage scenarios](../../spec/overage.json) to check
result codes, strict and actual report conflicts, refill and windows.

## Check allowance retirement

Run the [allowance model](../../spec/Allowances.tla)
from `spec` with TLC 2.19.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" Allowances
```

TLC checks 51,827 distinct states with three steps and two plan updates.
Under fair clock advancement, settlement, sweeping and retirement attempts,
a closed allowance eventually retires. Run with `-config RetireEarly.cfg`
to see retirement while a receipt still exists. Use `-config RetireForget.cfg`
to see a retired session regain its original capacity. Both fault checks
should report an invariant violation.

## Check explicit allowance creation

The [explicit creation model](../../spec/ExplicitAllowances.tla)
explores whether a store can delete the last record of a closed session.
Ordinary allowances retain a retirement marker. In the model, a missing
allowance denies reservations. Only a live grant in the session registry
can create an allowance. Publishing a plan only updates an active allowance.

Run TLC 2.19 from `spec`.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" ExplicitAllowances
```

TLC checks 103,674 distinct states for one never-reused session ID, one
creation attempt in flight at a time, three overlapping steps and two plan
updates. Closing blocks new steps immediately. Existing steps can settle
or expire. With fair clock ticks, settlement, sweeping and deletion, the
store eventually removes the balance and revision after the last receipt
expires. A creation retry leaves an active allowance unchanged.

To reproduce each failure, insert `-config FILE` before `ExplicitAllowances`.

| File | Expected failure |
| --- | --- |
| `ExplicitLateFirst.cfg` | `NoReopen` fails when cancellation precedes delivery of the first creation request. |
| `ExplicitLateRetry.cfg` | `NoReopen` fails when a retry arrives after closure and deletion. |
| `ExplicitReset.cfg` | `RetryPreserves` fails when a duplicate creation clears spending from a completed step. |

For grants without a deadline, keep the retirement marker unless the
registry can check the grant and insert the allowance atomically with
respect to closure. Checking a
separate database before writing to Redis leaves time for either race.
One implementation could keep the live grant in the same Redis hash slot
as the allowance and use Lua for creation and closure. The issuer must
also prevent anyone from issuing the same grant again after revocation.

## Check creation grants with a deadline

The [bounded grant model](../../spec/BoundedGrants.tla)
explores an alternative to the live registry. A trusted issuer gives each
session a unique ID and a fixed `create_before` timestamp. Every create,
retry and close must carry the same pair. The store can then discard a
closed session once the grant expires and the last receipt has gone.
See [session grants](../reference/quota.md#session-grants) for the store API.

Check these rules when changing the model.

1. Serialize creation, closure and cleanup in the store. Read the store
   clock inside the operation. Only creation can insert an active allowance,
   and only when the ID is absent and `now < create_before`. A duplicate
   leaves the balance and plan unchanged.
2. Reject reservations for absent or closed sessions. Once active, a
   session can keep reserving after the creation deadline. Each reservation
   has its own lease. The scheduler still needs to close the session.
3. Close immediately, even if the first create is still in transit. For a
   missing ID before the deadline, write a closed marker. After the deadline,
   closing a missing ID leaves it absent.
4. Let outstanding reservations settle or expire. Delete the closed record
   only when `now >= create_before` and no receipts remain. Schedule cleanup
   even for a marker that never had a reservation.

Run TLC 2.19 from `spec`.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" BoundedGrants
```

TLC checks 51,830 distinct states for one ID, three overlapping steps,
two plan updates and arbitrary repeat deliveries. Under fair clock ticks,
settlement, sweeping and deletion, every closed session eventually loses
all quota records and stays absent. The model's `sealed` flag records
closure for verification. The store never consults it.

Insert `-config FILE` before `BoundedGrants` to reproduce each trace.

| File | Expected counterexample |
| --- | --- |
| `GrantDropMarker.cfg` | Early deletion lets a delayed first create undo cancellation. |
| `GrantInclusive.cfg` | At the cutoff, cleanup can finish while creation still accepts the grant. |
| `GrantReissue.cfg` | Extending the same ID's deadline permits creation after closure. |
| `GrantRollback.cfg` | Moving the store clock back across the cutoff makes an expired grant valid again. |
| `GrantLateWork.cfg` | A session created at tick 1 reserves at tick 2, the exclusive creation cutoff. This intentional violation of `NoLateWork` demonstrates useful work after expiry. |

## Check clock recovery

Run the [recovery model](../../spec/GrantRecovery.tla)
from the same directory.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" GrantRecovery
```

TLC checks 214,629 distinct states. A replacement primary can start with
an earlier wall clock. The namespace retains the highest time it has
observed. Eventual deletion assumes that time eventually reaches the
last receipt deadline and cleanup continues.

Use `-config GrantLostClock.cfg` to lose the timestamp on recovery.
Use `-config GrantLostWrite.cfg` to lose a closure while keeping the
timestamp. Both should violate `NoReopen`. The model assumes an atomic
store operation. It does not check Redis replication or disk persistence.

## Check rollover and concurrency

The [policy trace](../../tests/policies.rs) advances
both stores across a boundary. It checks that an old settlement leaves
the new window untouched and that a sweep releases expired slots.

The [policy model](../../spec/Policies.tla) lets
three reservations compete for two slots and three spending limits.
A lease lasts two ticks and a window lasts three. The model checks
balances against the history of admissions, cancellations and reports.
Workers retain their handles when the store sweeps a lease. TLC checks
that no worker can dispatch after release and that every slot eventually
returns under fair ticks and sweeps.
The distributed model below covers message loss and replay separately.

With TLC 2.19, run these checks from `spec`.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" Policies
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config CrossRefund.cfg Policies
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config LateDispatch.cfg Policies
```

The first run should pass. The second deliberately credits a previous
window's refund to the current balance and should violate `Safe`. The
third disables the worker deadline check. After a sweep, a worker can
dispatch through its stale handle and violate `NoReleasedDispatch`.

## Check sliding window precision

The [sliding model](../../spec/Sliding.tla) groups
three leases into two-tick slices over a three-tick period. TLC compares
the counters against the individual admission times after each tick,
reservation and settlement. A four-tick lease allows refunds to arrive
after the original charge has aged out.

Run both configurations from `spec`.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" Sliding
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config RoundDown.cfg Sliding
```

The first run should pass. The second rounds admission time down and
should violate `Safe` when a counter expires before its last debit.
The [Redis differential test](../../tests/sliding.rs)
drives the namespace clock through 180 requests on two rotating buckets.
It compares admission, retry hints, settlement, expiry and balance against
the memory store, including requests on both sides of a slice boundary.
The [Rust trace](../../bench/quota.md#sliding-window-precision) measures
how often rounding up rejects an otherwise affordable request.

## Check tenant plan changes

The [revision model](../../spec/Revisions.tla) checks
the accounting rules for [tenant plan changes](../reference/quota.md#tenant-plan-changes).
The [Rust trace](../../tests/revisions.rs) compares
the memory client with an independent clock that refills every tick.
The Redis trace below checks the same transitions against `MemoryStore`.

Run TLC from `spec`. The first run should pass.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" Revisions
```

Three leases share one token bucket over four ticks. Four revisions vary
capacity, refill rate and whether a charge is fixed or metered. A zero
rate also exercises allowance accounting. TLC compares a balance that
refills on access with a history of individual leases that refills on
every tick. Reporting the maximum models the accounting effect of expiry.
The distributed model covers deadlines and duplicate messages separately.

Run each negative control with the same command, replacing `Clamp` with
the configuration name in the table.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config Clamp.cfg Revisions
```

| Configuration | Deliberate error | Expected violation |
| --- | --- | --- |
| `Clamp` | Discard debt above the new capacity | `Conservation` |
| `Retroactive` | Apply the new refill rate to elapsed time | `Conservation` |
| `Reprice` | Settle an existing hold under the new charge rule | `Conservation` |
| `Forget` | Evict the revision with an idle balance | `CurrentPlan` |
| `Stale` | Accept an older revision on a new reservation | `Fresh` |

### Store contract

Keep the payer key stable across plan changes. For example, use the
tenant ID and the resource name. Store the revision, policy and charge
mapping separately from the balance. A request can get that immutable
configuration from a tenant lookup before it contacts the quota store.

1. Publish a new revision in a separate atomic operation. Apply elapsed
   refill at the previous rate up to the store clock, then install the
   new configuration. A denied reservation must leave the change in place.
   Treat an identical publication as a retry. Reject older revisions and
   different configurations with the same revision.
2. For a new reservation, check every payer's expected revision before
   debiting any payer. On a mismatch, refresh the tenant configuration.
   Keep the latest revision even when cleanup removes a full balance.
3. Record the original charge mapping and maximum on each lease. Settle
   against that mapping using the current balance. For a retry of an
   existing reservation ID, check the original payload and return its
   receipt before applying the revision check for new reservations.

Track spent and held units separately. Refill reduces only spent units.
Compute available units as `max(0, capacity - spent - held)`. For example,
if a tenant has spent 3 units and holds 2, reducing capacity from 8 to 4
leaves no room. If the lease then reports 1 unit, the tenant has spent
4 units. Raising capacity to 6 makes exactly 2 units available.

The model covers capacity and rate changes within one accounting policy.
Changing policy kinds, window boundaries or precision requires a separate
migration decision. The model assumes each revision has one immutable
definition. It doesn't check configuration conflicts, multi-payer
publication or receipt lookup across revisions.

### Check Redis plan retention

Run the [Redis tests](../../tests/redis.rs) with the
disposable instance described above. The revision trace changes a plan
while a lease is open and compares its settlement and retry delay with
`MemoryStore`. It then advances the namespace clock to full refill,
sweeps the idle balance and tries a stale plan. The Lua script must
reject it because the separate `configs` hash retains the revision.

## Check the distributed reservation model

The [TLA+ model](../../spec/Distributed.tla) checks the lease protocol.
Three workers share four global units. Two workers share a tenant with a
single credit, and the third uses a different tenant. Each reservation
requires two global units and one tenant credit, debited atomically.
A skipped call costs zero. A successful report costs one global unit and
one credit. An unknown outcome costs the maximum.

**On expiry, release the hold and retain its full charge.** A lost reserve
reply, a worker crash before dispatch and a crash after dispatch can all
look identical to the store. A worker that never started work can therefore
be overcharged. Refunding safely would require additional evidence about
dispatch. The store can replenish spent capacity on subsequent ticks.

The model assumes immutable payloads, unique reservation IDs and one worker
per ID. Replaying a successful reserve never starts a second lease.
An insufficient balance permits a later retry. The logical clock marks
open leases due at the next tick. Once due, a lease cannot dispatch or
settle, even if the sweeper has yet to reclaim it. A provider call already
in flight can still finish. Late and duplicate reports have no effect.
Issuance is staggered across two ticks. The store can evict closed
records after three ticks. A separate history variable lets TLC detect
reopening after eviction even when the store has forgotten the ID.

TLC checks per-account conservation, capacity limits, stable terminal
records, rejection of stale replays, eventual closure and eventual receipt
eviction. Progress assumes the clock advances and the sweeper eventually processes each due record.
There is no fairness guarantee for admission. Atomic store operations,
dispatch before the deadline and retention of terminal IDs are assumptions
that a backend must implement. The model omits clock skew, failover,
premature key loss and duplicate provider calls.

### Run the model and negative controls

With TLC 2.19 and `TLA2TOOLS_JAR` pointing to `tla2tools.jar`, run from
the repository root.

```sh
cd spec
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" Distributed
```

Expect TLC to finish without errors. Run the two negative controls from
the same `spec` directory.

The [negative control](../../spec/RefundExpired.cfg) deliberately refunds
expired holds. This command should fail with a `CrashCovered` violation.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config RefundExpired.cfg Distributed
```

In one possible trace, a worker reserves, receives the reply and
dispatches. The clock advances, the worker crashes and the sweep refunds
the entire reservation. All four global units and the tenant credit are
free again without any accepted refill. Even charging just one unit for
the dispatched call would exceed the available budget.

The [stale replay control](../../spec/AllowStale.cfg) disables the age check.
TLC violates `NoReopen` when a delayed reserve debits the same ID again
after receipt eviction.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config AllowStale.cfg Distributed
```
