# Overage settlement

With `QuotaStore` in scope, use `store.settle_actual(&request, &usage).await`
in Rust or
`store.settle_actual(request, usage)` in Python to record verified costs
that exceed a reservation. This optional [store operation](contract.md)
requires an open lease. Ordinary settlement, dispatch checks, drop
handlers and expiry retain their existing limits.

A worker reserves 6 credits against a limit of 10. The provider reports
13. The overage is 7, but only 3 units exceed the limit. The store records 13 spent
and shows zero free. If capacity later rises to 15, exactly 2 units become
available. Keeping the original total makes that recovery automatic.

## Choose the operation before sending a report

Supply the same arguments as for `settle`. Upgrade every caller to a
compatible [Redis script](redis-protocol.md#report-an-overage)
before enabling this operation.

Use one settlement owner per reservation. A worker that might report an
overage must own the low-level request from admission onward. A competing
automatic settlement could win and permanently record the estimate.
Authorize this operation at the application boundary and verify the
provider result. Keep enforcing provider limits wherever possible.

## Accounting rules

Send the original ID, TTL, payer maxima and plans. Renewal changes only
the deadline and cutoff. The store applies the [receipt checks](contract.md#deadlines-and-replay)
before evaluating new usage.

Include one nonnegative integer for every original payer, even when its
window has rotated. A zero maximum requires zero usage. A concurrency
report must fit its reservation. Other positive debits can exceed their
reserved units, including on an allowance or grant closed while work
was running.

The store checks all payers before committing the report. A malformed
report returns `invalid_usage` and leaves the lease open. A rejection
leaves every payer unchanged, including concurrency slots. You can still
submit a valid report before expiry.

For a live debit, the store subtracts the reserved amount from held units
and adds actual usage to spent units. It preserves other holds in full.

| Policy | Effect and recovery |
| --- | --- |
| Allowance or grant | Keep all spending until retirement. A larger published ceiling can restore room. Grant creation retries never reset spending. |
| Token bucket | Apply earned refill before charging actual usage. Subsequent refill pays down the full spent balance. A zero rate behaves like an allowance. |
| Fixed window | Charge the admission window only. After its boundary, leave the current balance untouched. |
| Sliding window | Replace the reservation in its original counter with actual usage. Preserve its expiry and other entries in that counter. Skip an aged-out counter. |
| Concurrent | Release all reserved slots and keep spent at zero. |

Use the original payer units even if the charge mapping changed. A plan
downgrade can already leave spending above capacity. The store follows the
[denial precedence](contract.md#result-codes) and counts the full shortage
when computing retry delays. For example, 13 spent against
10 at 2 units per second needs two refill ticks before a 1-unit request
fits. A positive request that fails solely because of other holds can
succeed after a refund.

## Distinguish debt from an outstanding hold

Use the live report fields to calculate debt as
`max(0, spent - capacity)` and free units as
`max(0, capacity - spent - held)`. A hold can temporarily eliminate all
headroom without creating spent debt.
Ordinary usage and reports continue to hide closed balances.

Keep each portable report amount within `u32::MAX`. Redis limits
each resulting `spent + held` to 8,589,934,590 (twice `u32::MAX`).
This admits one maximum-sized overrun on top of a full portable balance
and keeps the counters within Lua JSON integer precision. The memory
store supports totals up to `u64::MAX`. Both stores check the aggregate
so expiry can always convert remaining holds to spending.
Read the aggregate limit from `Capabilities::max_balance` in Rust.

If the resulting balance cannot fit, the store returns `balance_overflow`
(`Error::BalanceOverflow` in Rust) without changing the receipt or any payer. Preserve the actual report
outside Calcugator for reconciliation. Never truncate the report or split
it across new reservation IDs. If the lease expires, account externally
for the difference from the charge confirmed by the store.

## Recover a lost reply

The receipt stores the accepted operation and complete ordered report.
Existing receipts without an operation marker mean strict settlement.
The store checks both fields before applying current limits.

| State at the store | Result |
| --- | --- |
| Same accepted operation and report before cutoff | Return `settled` without another charge, refund or settlement event. |
| Different operation or report after acceptance | Return `conflict`, even when only the operation changed. |
| Expired before cutoff, including before a sweep | Return `expired`. Sweep charges the reserved maxima under the original policy rules. |
| At or beyond cutoff | Return `outside_window`. A late report cannot reopen a lease. |
| Missing receipt inside the first-use window | Return `unknown`. Never create a debit during settlement. |

A rejected strict report leaves an open lease eligible for explicit
actual settlement. After an ambiguous response, retry the same operation
and report. A reserve replay showing `settled` alone cannot confirm
which report won. If the outcome stays unknown past cutoff, reconcile
against durable provider and ledger records before posting any adjustment.

## Settle a funded grant

Use [grant finalization](contract.md#optional-grant-finalization)
to retain the full spent total. A zero-unit hold cannot later add spend,
so a final result stays immutable. Reconcile against the original funding
record, which can differ from the current plan capacity.

For 5,000 funded credits and 5,200 final spent, apply at most 5,000 from
the reservation, release zero and record the 200-unit shortfall in the
external ledger. Use stable operation IDs for each ledger action. Require
durable confirmation of the covered amount, any release and the disposition
of any shortfall before retirement. The coordinator decides whether to
block later sessions. Calcugator never transfers funds or carries a debt
into an unrelated grant.

See the [ledger handoff guide](../how-to/ledger.md) and
[shared overage scenarios](../../spec/overage.json).
