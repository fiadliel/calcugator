# Quota store contract 1.0

A conforming store lets independent workers reserve several budgets
atomically, report final usage once, and recover the outcome after losing
a reply. This experimental contract defines the observable behavior of a
shared **store**. A local client that never exposes reservation IDs can
omit replay receipts, as `MemoryClient` does.

## Compatibility

Contract versions use `major.minor`. This document and the
[portable scenarios](../../spec/conformance.json) define version `1.0`.
Use the document for rules outside the tested examples. Record the version
and tested revision when reporting conformance.

- Increase the major version for changed accounting, deadlines, required
  inputs, existing result meanings or any new mandatory behavior.
- Minor versions can add optional operations or fields with defaults that
  preserve previous behavior. Use them only when both sides support them.
- Clarifications and new tests for existing rules can keep the same version.
  Never silently change the meaning of an existing scenario.
- Agree on a common version and backend capabilities before sharing state.
  If versions are incompatible, isolate the stores and reconcile outstanding
  work before moving balances. Never treat a new namespace as a migration.

This version is independent of Rust crate releases, wire encodings and
storage layouts. The [Redis binding](redis-protocol.md) specifies how to
exchange calls and replies over Redis. It has no negotiation mechanism.
Passing the [conformance suite](../development/conformance.md) checks
semantics. Sharing a Redis namespace also requires matching script and
encoding rules.

## Data and clock

A payer is a stable key with a default policy. All participants must agree
on key identity, total order, units, policies and charge mappings. A plan
contains an unsigned 64-bit revision, policy and charge mapping. Each
payer appears at most once in a request. Reservations and settlements
require at least one payer. Return `invalid_bucket` for an empty payer set
before looking up a receipt. A zero debit is valid.

Use nonnegative integer units. For portability, keep capacity, refill
rate and debits within 32 unsigned bits. Use whole-second positive
window periods, and rotating sliding windows with 1 to 256 equal slices
of whole milliseconds. The [capability table](quota.md#backend-capabilities)
lists extensions. Reject unsupported limits before debiting.

The store owns a nondecreasing clock. Use Unix milliseconds for portable
timestamps. An ID pairs a store-issued timestamp with a unique unsigned
128-bit nonce. Keep the pair unchanged on retry. One worker owns the ID.
Never assign it to another operation. The request includes the ID, a
lifetime of 1 to 4294967295 whole milliseconds, a maximum per payer and
the expected plan for each published payer. Omit plans for static payers.

## Operations

Each operation must appear to take effect at one instant between invocation
and response. Serialize all affected payers together with the receipt.
Two concurrent reservations cannot both spend the last unit. There is no
fairness requirement.

| Operation | Required result |
| --- | --- |
| Issue time | Return the store clock. The caller supplies the nonce. |
| Reserve | Hold every maximum or deny the entire request. Return `open` with remaining lifetime in ms, a terminal outcome on replay, a denial or an error. |
| Settle | Submit the original request and final units for every payer, including zeros. Each amount must be at most its maximum. Return `settled`, `expired` or an error. |
| Sweep | Process at most the positive batch limit of due holds, receipts and cleanup records. Return the count. Portable callers use at most 256. |
| Report | Read all requested payers at one instant under the [live report rules](#live-reports). |
| Usage | Return a coherent [live snapshot](quota.md#live-quota-usage) for one payer. A read grants no capacity. |
| Publish | Apply one [plan revision](quota.md#tenant-plan-changes). An identical retry succeeds. Preserve prior spending, holds and receipt terms. |
| Create grant | Activate a unique grant before its exclusive creation deadline. Retrying an active grant preserves its state even after the deadline. |
| Close allowance | Block new work and publication immediately, including when closure precedes creation. Leave existing leases intact. |
| Retire allowance | Return `pending` while receipts or a grant creation window pin the key. Otherwise return `retired` after closure and cleanup. Ordinary allowances retain a permanent marker. |

Apply the [policy rules](quota.md#bucket-policies) at store time. Holds
exclude capacity until settlement, cleanup or policy rollover. A valid
settlement releases unused units. Concurrent slots return in full. Fixed
and sliding windows attribute work to admission time. Sweep expiry charges
the maximum and releases slots. Run sweeps even when workers stop.

For live balances report capacity, spent and held separately, including
for rolling windows. Clamp only free capacity to
zero on a downgrade. A closed allowance or absent grant reports `blocked`.
Follow the [grant identity and recovery rules](quota.md#session-grants)
before deleting a marker.

## Optional overage settlement

`settle_actual` accepts a complete report of verified usage. Only positive
debits on consumable policies can exceed the reservation. Apply the
[accounting and replay rules](overage.md) atomically. Reject a change of
settlement operation after acceptance with `conflict`. Keep strict
settlement as the default. Run the [overage scenarios](../../spec/overage.json)
when claiming this extension.

## Optional grant finalization

Agree on support for this extension before sharing grants. Run its
[additional scenarios](../../spec/grant-finalization.json) separately
from the core 1.0 requirements.

`finalize_grant` atomically closes an active grant and reads its accounting.
Repeat calls read the retained balance. Block new reservations, creation
and publication. Preserve existing lease settlement, expiry and replay.
Public usage and reports follow the closed allowance rules.

| Condition | Result |
| --- | --- |
| Positive held units | `{"state":"draining","spent":1,"held":4}` with the current counts |
| Zero held units | `{"state":"final","spent":5}` with the immutable total, including expiry charges |
| Missing, ordinarily closed or retired grant | `allowance_closed` |
| Other policy | `invalid_bucket` |

Retain the grant through ordinary close retries, sweeps and receipt removal.
Only explicit retirement can delete it. The creation deadline and receipts
can delay retirement even after the total becomes final.

## Live reports

Supply a nonempty list of distinct payers. Empty lists, duplicate keys
or duplicate encodings return `invalid_bucket`. Fail the whole operation
on error. Return `as_of_ms` (store time rounded down to milliseconds) and
`payers` keyed by payer identity. Use one snapshot for plans, clock and
balances. Apply elapsed time without settling or sweeping leases.

Each open row includes `capacity`, `spent`, `held`, `free` and `state`.
Free units are `max(0, capacity - spent - held)`. Count only debits still
in the current window. Report an expired hold as held until the store
processes expiry or the debit ages out. Classify availability of one unit
in this order.

| State | Condition |
| --- | --- |
| `closed` | Closed allowance or missing grant. Return only this state and `free: 0`. |
| `available` | At least one unit is free. |
| `exhausted` | Capacity is zero, or spent units alone meet or exceed a nonrenewing limit. |
| `temporary` | A release, refill or window expiry could restore capacity. |

Include `revision` for published plans, including revision zero. Preserve
all 64 bits. Include `refill_per_sec` for token buckets even when zero.
Include `reset_at_ms` for the next fixed boundary and `next_expiry_ms` for
the earliest nonempty rolling counter. Round expiry up to milliseconds.
Omit inapplicable fields. These times don't guarantee admission.

## Deadlines and replay

1. Validate request shape and limits. For a new ID, require
   `issued_ms <= now < issued_ms + 60000`. An unknown settlement inside
   this interval returns `unknown`. A denial leaves no receipt.
2. On first success set `deadline = admission_ms + ttl_ms` and
   `cutoff = max(deadline, issued_ms + 60000)`. Keep the original terms.
   At or after cutoff return `outside_window` even if cleanup hasn't run.
3. Before cutoff, reject changed terms with `conflict`. For an accepted
   settlement return `settled` on reserve or identical settlement replay.
   A different report conflicts. Otherwise at or after the deadline return
   `expired` even before a sweep. When deadline equals cutoff, cutoff wins.
4. While open, a reserve replay returns `deadline - now`. An invalid
   first report leaves the lease open for correction. Accept a valid
   report once. Preserve the outcome through plan changes and closure.

A timeout can hide a commit. Retry only the same request and report.
Measure remaining time from the monotonic start of the successful attempt.
Allow for delay and clock drift before dispatch. Never dispatch again just
because a replay succeeded. Enforce [dispatch maxima](quota.md#reservation-lifecycle)
at the provider. Redis and other asynchronous clients can have pending
reports after the caller releases a reservation.

## Optional lease renewal

Use this [extension](../../spec/lease-renewal.json) when the same worker
needs more time for work already admitted. Send the original request,
including the original TTL, and a **target total lifetime** of 1 through
4,294,967,295 whole milliseconds from admission. Reject other targets with
`invalid_duration`. Never use the ID issuance time as the admission time.

Apply the same identity, cutoff, conflict and terminal checks as for a
reserve replay. An absent ID within the first-use window returns `unknown`.
Only an open lease can change. In one atomic operation, set the deadline
to the later of its current value and `admission_ms + target_ms`, update
the expiry index and recompute the replay cutoff. Return the remaining
milliseconds. Duplicate and out-of-order targets cannot add time twice
or shorten a lease. Settlement still uses the original request.

Renewal preserves the original debits and window attribution. It grants
no additional dispatch or units. Plan changes and grant closure leave
existing leases renewable, so stop heartbeats when draining a session.
Settlement and expiry prevent all further extensions.

## Result codes

These are semantic names for adapters. A binding can use different
representations. Return the decisive payer with a denial. Reject plans
for absent payers first with `refresh_plan`. Otherwise use the first
applicable row below. Within a row choose the first payer in agreed order,
except that the longest delay wins for timed shortages.

| Denial | Meaning |
| --- | --- |
| `allowance_closed` | Closed allowance or missing grant |
| `refresh_plan` | Missing, unexpected or different plan |
| `reduce_request` | Debit above capacity |
| `request_quota` | Nonrefilling spending prevents admission |
| `wait_for_capacity` | Outstanding holds must release capacity |
| `retry_after` | Refill or a window boundary can cover the shortage. Include delay in whole seconds rounded up. |

| Error | Meaning |
| --- | --- |
| `invalid_duration`, `invalid_bucket` | Unsupported lifetime or invalid payer, policy or transition |
| `balance_overflow` | Resulting spent plus held units exceed the backend limit. The lease remains open. |
| `invalid_usage` | Incomplete, extra or out-of-range usage |
| `revision_conflict` | Stale or conflicting publication, or settlement configuration for an absent payer |
| `allowance_closed` | Creation or publication refused on a blocked key |
| `unknown`, `outside_window`, `conflict` | Missing receipt, invalid ID time or changed terms, operation or report, respectively |
| `unavailable` | Transport or store failure with potentially unknown outcome |
| `backend`, `internal` | Backend protocol or internal accounting failure. Stop and investigate. |

Treat unexpected results as failures. Client-side dispatch may also fail
with `closed` for insufficient lease time or `budget_exceeded` for a limit
violation. Neither authorizes further work.
