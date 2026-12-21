# Settle a session grant with an external ledger

Use a grant to enforce a session budget while a ledger such as TigerBeetle
owns the credits. Give a trusted coordinator exclusive control over grant
creation, finalization and retirement. Keep a durable record of each
session and its ledger operations so another coordinator can resume it.

## Fund and run the session

1. Reserve a bounded amount in your ledger, for example 5,000 credits.
   Save the reservation ID, amount, [unique grant key and creation
   deadline](../reference/quota.md#session-grants). Retry funding with
   the same ledger operation ID if the response goes missing.
2. After funding succeeds, call `create_grant` with that capacity. Keep
   the funds reserved through settlement. The creation deadline only
   limits when the grant can start. Keep plan changes within the funded amount.
3. For each call, reserve the maximum charge against the grant together
   with any rate and concurrency limits. Settle the actual units within
   that maximum. Keep sweeping the store even if the worker exits.

If a provider exceeds its estimate, use the [overage settlement rules](../reference/overage.md).
A final total can exceed the funded amount. Record the shortfall separately
and confirm its disposition before retiring the grant.

## Return unused credits

1. Stop dispatching work and sending heartbeats. Call `admin.finalize_grant(&key).await?` in
   Rust or `store.finalize_grant(name)` in Python. Use this operation
   **instead of** `close_allowance`. Ordinary closure allows automatic
   deletion. Finalization closes admission and retains the balance.
2. On `GrantSettlement::Draining { spent, held }` (Python state
   `draining`), continue sweeping and retry with backoff. Existing holds
   can settle for less than their maximum. Expiry charges the full hold,
   including when a worker loses its settlement request.
3. On `GrantSettlement::Final { spent }` (Python state `final`), save
   the total and a stable settlement operation ID. Post the charge and
   release the remainder within the funded amount. If spending exceeds
   funding, follow the [shortfall procedure](../reference/overage.md#settle-a-funded-grant).
   For 3,200 spent out of 5,000,
   charge 3,200 and release 1,800. Verify the ledger confirms both amounts.
4. Record the confirmation before calling `retire_allowance(&key)` or
   `store.grant("retire", name)`. If Rust returns `false` or Python returns
   `pending`, wait for the creation deadline and sweep outstanding receipts.
   Retry retirement alone until it succeeds.

## Recover after interruption

Retry finalization with the original key. A final total stays available
until explicit retirement. If the ledger reply goes missing, look up the
operation or retry it idempotently with the same ID. Calcugator and the
ledger commit independently.

If creation is uncertain, resolve it before releasing any funds. A missing
grant can still arrive before its deadline. An `allowance_closed` error
doesn't prove zero spend. Reconcile with durable records if the grant is
missing, someone closed it normally or the store may have lost writes.
Memory stores lose state on restart. Follow the [Redis recovery
requirements](../reference/quota.md#recovery-requirements) for shared state.
