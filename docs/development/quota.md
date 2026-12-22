# Test shared quota accounting

Run Rust checks from the repository root with Rust 1.100 or later.
For the model checks, set `TLA2TOOLS_JAR` to the absolute path of
`tla2tools.jar` for TLC 2.19. Each model section starts in `spec/` unless
it specifies another directory.

Start with the [portable conformance suite](conformance.md) to check
observable results on both stores. Use the traces and models below for
implementation details and longer sequences. For actual disconnects and
process crashes, [test Redis failure recovery](failures.md).

## Check clock rollback after cleanup

The [store contract](../reference/contract.md#data-and-clock) requires one
nondecreasing clock across payers. The [StoreClock model](../../spec/StoreClock.tla)
explores a possible PostgreSQL implementation. A replacement primary can
start at any wall time, but must retain committed data.

Two workers can overlap on disjoint payers. An operation locks its logical
keys, samples time, then commits. The model includes an ID issued at tick
zero, a one-tick lease, a first-use cutoff at tick two and a published
window covering ticks zero and one. A clock sample may jump to any of
the three ticks. A later operation must see at least the time of every
operation completed before it started. Concurrent disjoint calls may
finish in either order.

| TLC configuration | Result with TLC 2.19 |
| --- | --- |
| `ClockPayer` | `AtMostOnce` fails. Admit at 0, delete the receipt and idle payer at 2, then retry at 0. |
| `ClockWindow` | `WindowStaysClosed` fails. After observing the stored window end, deleting the payer clock lets the same period cover time again. |
| `ClockCleanup` | 20,300 states pass the three local checks for duplicate admission, lease revival and calendar reopening. Cleanup saves its timestamp before losing local state. |
| `ClockNamespace` | `Monotone` fails even without cleanup. A finishes at 1, then B starts at 0. |
| `ClockEarly` | `AtMostOnce` fails with durable clock rows when a delayed request keeps a sample taken before locking. Another worker can admit and evict that ID in between. |
| `ClockSingle` | All four checks pass in 3,924 states with one permanent clock row. |
| `StoreClock` | All four checks pass in 7,852 states with two permanent clock rows. |

For either permanent scheme, read the maximum committed clock value across
the namespace after acquiring all receipt, payer and schedule locks. Include
absent IDs in the locking scheme. Use the greater of this value and one
sample of [database wall time](https://www.postgresql.org/docs/19/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT).
If the sample advances time, raise one clock row in the same transaction
using a conditional update that can never lower it. Otherwise skip the
write. This rule includes time reads, reports and denials. Commit before
returning a result that exposes the advance. Keep clock rows through cleanup.

For a prototype, test a separate SQL command for the clock read under
[Read Committed](https://www.postgresql.org/docs/19/transaction-iso.html)
after any lock wait. A [volatile function](https://www.postgresql.org/docs/19/xfunc-volatility.html)
can use separate command snapshots inside one call. Compare a single row
with multiple rows before choosing the more complex layout. Multiple rows
spread writes but require reading the maximum across all of them.

The model assumes exclusive logical locks, fresh reads and atomic commits.
It checks bounded safety. The [PostgreSQL 19 probe](../../bench/postgres-clock.md)
tests snapshot visibility after a lock wait and compares clock contention
with one, four and sixteen rows. Failover durability, forward jumps and
liveness need separate validation. See [calendar checks](../../spec/Calendar.tla)
for publication and timezone changes.

From `spec/`, run the three passing configurations first. The last four
deliberately produce the counterexamples above.

```sh
for model in ClockSingle StoreClock ClockCleanup ClockPayer ClockWindow ClockNamespace ClockEarly; do
  java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config "$model.cfg" StoreClock
done
```

## Can the domain checkpoint advance once a minute?

Keep the precise domain clock for the current [contract](../reference/contract.md#data-and-clock).
Minute checkpoints can protect some accounting properties, but they let one
worker disregard a time another worker already exposed. The failure needs
only sequential calls. Changing the checkpoint to a second shrinks the
rollback interval and still permits the same ordering near a boundary.

[Checkpoint.tla](../../spec/Checkpoint.tla) models seven instants spaced
20 seconds apart. An ID issued at 00:20 has a first-use cutoff at 01:20.
A lease lasts 20 seconds from admission. Every call takes the maximum of
wall time, the domain checkpoint and the relevant local time. Each advance
of the checkpoint rounds down to a minute in the coarse configurations.
A sweep can forget both receipt and payer time once the checkpoint covers
cutoff. In this example that means 02:00. In general the extra retention
is less than a minute plus any delay until the next sweep.

| TLC 2.19 configuration | Result |
| --- | --- |
| CheckpointExact | All checks pass in 2,656 states when every observed tick advances the floor if newer. |
| CheckpointLocal | 8,792 states pass local checks with delayed deletion and precise local times. |
| CheckpointEarly | Admit at 00:20. Delete receipt and payer time at 01:20. Roll back to 01:00 and admit the same ID again. |
| CheckpointFuture | After issuance at 00:20, a worker at 00:00 sees a future ID. |
| CheckpointLate | Another key reaches 01:20. At 01:00 the unused ID still succeeds. No receipt ever existed to retain. |
| CheckpointStale | Admit at 00:20. Another key reaches the deadline at 00:40. Replay at 00:20 returns open. |

Local checks cover duplicate admission, revival after the payer itself
observes expiry, reopening a boundary already observed on a calendar key
and excess cumulative refill on a separate token key. The token key earns
one unit per tick and spends all available units at each visit. Both policy
keys retain exact local times. The model omits multi-payer operations,
renewal, policy changes, concurrent transactions and real database locking.
A passing local check gives no guarantee about an unrelated key's time.

These results distinguish increased retention from a change to the API.
Delaying cleanup fixes the duplicate trace. It cannot fix first use after
cutoff or a stale lease replay. Even treating the issued timestamp as a
lower bound would only address the future-ID trace. A backend that removes
the precise shared floor needs another ordered time source or an explicit
change to these semantics.

From `spec/`, the first two checks should pass. The last four should each
report the invariant violation above.

```sh
for model in Exact Local Early Future Late Stale; do
  java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config "Checkpoint$model.cfg" Checkpoint
done
```

## What if independent payers can observe different times?

[BoundedTime.tla](../../spec/BoundedTime.tla) tests a relaxed clock and a
conservative way to check deadlines. Keep the existing contract for leases.
The relaxed clock can overstate remaining time. The conservative alternative
can prevent an on-time settlement even with a perfectly steady wall clock.

### Deriving the bound

Let `S` be the checkpoint interval in whole milliseconds. Every call reads
the durable floor `F` and the precise times of **all** participating payers.
Take their maximum with wall time to obtain `t`. Atomically publish `t` to
each participating payer and raise the domain floor to `floor(t / S) * S`
if newer. Time-only calls also advance the floor. Every call must see at
least the floor committed before it started. Reads from a lagging replica
or a skipped checkpoint invalidate the bound.

If the highest previously observed time is `H`, then `H < F + S`.
Therefore `H - t <= S - 1`. The bound does not accumulate across calls
linking different payers. It limits regression relative to completed
observations. It does not bound physical clock error, a forward jump, or
how long it takes wall time to recover. Each call still reads the shared
floor, and an operation touching many payers may write many local times.

### What can safely be promised?

Given the **incoming** checkpoint, `U = max(t, F + S - 1)` covers both
`t` and all previously observed times. If this call advances the checkpoint,
`U = t`. Never persist `U` as observed time. For a conservative first use,
require `issued <= t` and `U < issued + 60000`. For admission or replay,
return at most `deadline - U` and require this to be positive. Accept
settlement only when `U < deadline`. An ambiguous result needs a retry or
an independent source of precise time. Declaring expiry early could
release active holds. Retrying can still miss the settlement deadline.

Here is the worst-case dispatch budget in milliseconds before RPC latency,
assuming first use is eligible and the [client margin](../reference/quota.md)
is 100 ms. Each cell is `max(0, TTL - (S - 1) - 100)`.

| Checkpoint | Maximum regression | 1 s lease | 60 s lease |
| --- | ---: | ---: | ---: |
| 1 ms | 0 | 900 | 59,900 |
| 100 ms | 99 | 801 | 59,801 |
| 1 s | 999 | 0 | 58,901 |
| 60 s | 59,999 | 0 | 0 |

A 60 s first-use window can also become effectively much shorter. For an
ID issued at 00:59.999, first use at 01:00.000 after another call publishes
01:00 has an upper bound of 01:59.999, exactly the exclusive cutoff.
Only 1 ms has elapsed. The conservative check cannot admit it.

### Model results

TLC 2.19 explored atomic calls at seven 20 s ticks. The ID is issued at
00:20. A lease belongs to A. Calls can touch A, B, both together or neither.
The model checks time ordering at the decision point. It omits network
delay, concurrent transactions, cleanup, renewals and balance arithmetic.
The [checkpoint model](#can-the-domain-checkpoint-advance-once-a-minute)
checks cleanup separately.

| BoundedTime configuration | Result |
| --- | --- |
| Exact | All checks pass in 653 states with an exact floor at the model resolution. |
| Local | The regression bound and per-key ordering hold in 1,261 states with minute checkpoints. |
| Guard | Conservative checks preserve the bound, deadlines and dispatch budget in 831 states. |
| RawDeadline | B observes 01:20. A admits an unused ID at 01:00 after its cutoff has been observed. |
| RawBudget | B observes 00:40. A admits at 00:20 and promises 20 seconds even though the deadline is 00:40. |
| Admission | A 20 s lease requested at 00:20 has no guaranteed time left at the upper bound of 00:40. |
| Settlement | Admit at 00:20 for 60 s. Advance the checkpoint at 01:00. Settlement at 01:00 is blocked because the upper bound reaches 01:40 and the deadline is 01:20. |

From `spec/`, the first three configurations should pass. The last four
deliberately produce the counterexamples above.

```sh
for model in Exact Local Guard RawDeadline RawBudget Admission Settlement; do
  java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config "BoundedTime$model.cfg" BoundedTime
done
```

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

## Check calendar rollover

The [calendar model](../../spec/Calendar.tla) follows one shared calendar,
one two-unit bucket and two one-unit leases. Publishers A and B have
different versions of the same timezone rules. They put the first reset at
ticks 3 and 4 and the second at 6 and 8. The tolerance is one tick. The
clock can stop at any tick from 0 through 10, or advance through several
periods without a reservation.

Run TLC 2.19 from `spec/`.

```sh
java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" Calendar
```

TLC checks **122,283 distinct states**. It explores publication of any
of the four periods under either rule set, including stale proposals.
It checks that IDs increase, the old window expires before a reset, and
the accepted interval covers publication time within the allowed tolerance.
The store decides whether to refund by comparing timestamps. The accounting
check independently reconstructs the balance from the logical period ID of
each admission.

`CanAdvance` checks each publisher individually. If its rules offer an
acceptable period, its on-demand proposal must be able to activate one.
At tick 3, for example, B can propose period 2 even though its own clock
rules still place it in period 1. At tick 6, B's proposed start at 8 is
too far away. A can still publish. `Progress` checks eventual coverage
after each gap, assuming weak fairness for each publisher's on-demand
action. This assumes a continuously enabled publisher eventually acts.
No time limit on publication follows from that assumption.

Run each negative control by adding `-config FILE` before `Calendar` in
the command above. Each run should produce the indicated counterexample.

| Configuration | Changed rule | Expected failure |
| --- | --- | --- |
| `CalendarReopen.cfg` | Allow B to reopen A's expired period under the same ID | `NoReopen` |
| `CalendarEarly.cfg` | Allow a new period before stored expiry | `NoEarlyReset` |
| `CalendarWide.cfg` | Ignore the maximum lead of a proposed start | `ValidWindow` |
| `CalendarRefund.cfg` | Credit an old cancellation to the new balance | `Accounting` |
| `CalendarStuck.cfg` | Always propose the publisher's local period | `CanAdvance` |
| `CalendarAdjacent.cfg` | Require consecutive period IDs after inactivity | Temporal violation of `Progress` |

The model assumes atomic operations, a monotonic store clock and fixed
calendar configuration. It uses precomputed UTC boundaries and abstracts
rejected writes and replay as unchanged state. The [calendar vectors](../../spec/calendar.json)
exercise date conversion. The [store tests](../../tests/scheduled.rs) and
[language interoperability tests](../../tests/python.rs) exercise the
implementations. The [distributed model](../../spec/Distributed.tla) covers
message loss and replay separately.

## Check sliding window precision

The [sliding model](../../spec/Sliding.tla) groups
three leases into two-tick slices over a three-tick period. TLC compares
the counters against the individual admission times after each tick,
reservation and settlement. A four-tick lease allows refunds to arrive
after the original charge has aged out.

Run the four configurations from `spec`.

```sh
for model in Sliding RoundDown SlidingRing SlidingShortRing; do
  java -cp "$TLA2TOOLS_JAR" tlc2.TLC -workers 2 -metadir "$(mktemp -d)" -config "$model.cfg" Sliding
done
```

TLC 2.19 checks 76,300 distinct states for the original period and
76,961 for `SlidingRing`, which uses four ticks and two slices.
`RingMatches` compares occupied ring slots with independent counters
indexed by absolute expiry. `RoundDown` should violate `Safe`.
`SlidingShortRing` removes the extra slot. Admissions at ticks zero
and three can then collide before the first expires, violating
`RingMatches`. This model checks slot arithmetic and debit conservation.
The [layout tests](../../tests/serialization/sliding.rs) exercise
serialization, sparse and dense conversions, sweeps,
overages, retry hints and next-expiry reporting against the memory store.
See [benchmark instructions](../../bench/sliding-layouts.md#reproduce).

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
