# How reservations protect shared budgets

Suppose a customer has 10 credits left. Two workers each want to start a
call that could cost 6. If both workers read the balance before either
reports usage, both see 10. Together they could spend 12.

A reservation changes what the second worker can use. As soon as one
worker reserves 6, only 4 remain available. A [usage report](../reference/quota.md#live-quota-usage)
shows that balance at one instant. Only a successful reservation gives a
worker permission to spend it.

## Why several budgets can pay for one call

A **payer** identifies a budget, such as a customer allowance or a daily
limit. A **bucket** tracks that payer's capacity. Its policy determines
when capacity returns.

A **meter** tracks one kind of usage. If both the allowance and the daily
limit use the same credit meter, a 3-credit call counts as 3 against each
limit. The customer bought one call. The two balances answer different
questions about how much the customer can still spend.

A provider slot works differently. It limits how many reservations can
run at once. Reserving the slot and the credits together means that a
busy provider can't leave credits tied up in a failed request.

## Why finishing a call and settling a reservation are separate

A reservation can cover more than one call. **Dispatch** sets aside part
of its budget for a specific call. When the provider confirms usage,
`finish` makes the unused portion available to other calls within that
reservation. Other workers still see the full hold until the store
processes settlement.

For example, one worker reserves 6 of the customer's 10 credits and
dispatches a call capped at 4.

| Event | Credits the worker can still dispatch | Credits available to other workers |
| --- | ---: | ---: |
| The worker reserves 6. | 6 | 4 |
| The worker dispatches up to 4. | 2 | 4 |
| The provider confirms 3. | 3 | 4 |
| The store settles the reservation. | — | 7 |

Dropping the reservation submits the final usage. The memory client
settles immediately. The Redis client sends the report asynchronously.

## Why a missing response can cost more

A timeout doesn't tell the worker whether the provider completed the
call. Refunding unconfirmed work could let the next request spend the
same credits again. The amount at risk depends on what the store learns.

- If the worker drops the unfinished call and settles the reservation,
  the call counts at its dispatch maximum of 4. That leaves 6 credits.
- If the worker crashes before settlement, the store only knows about
  the reservation. When its time limit (the **lease**) expires, the
  store charges all 6. That leaves 4 credits.

An expiry sweep releases concurrency slots. The external call can keep
running, so the application also needs a deadline at the provider.

See [Reserve several budgets together](../how-to/reserve.md) for a working
example and the [reservation lifecycle](../reference/quota.md#reservation-lifecycle)
for exact API behavior.
