# Calcugator documentation

Use Calcugator to reserve capacity before a request starts and charge
for confirmed usage when it finishes.

## Tutorial

[Reserve and settle your first credits](tutorials/first-reservation.md)
in a small Rust application. Check the balance during a call, then
simulate a lost response. You only need Rust and a local checkout.

## How-to guides

| Goal | Guide |
| --- | --- |
| Limit a request | [Reserve credits and a provider slot together](how-to/reserve.md) |
| Keep work running | [Renew a long-running call](how-to/renew.md) |
| Manage agent spending | [Run the agent session example with memory or Redis](how-to/agent-session.md) |
| Reconcile funds | [Settle a session grant with an external ledger](how-to/ledger.md) |
| Release abandoned slots | [Run a Redis sweeper](how-to/sweep.md) |
| Monitor usage | [Measure refunds in Rust](how-to/telemetry.md) |
| Evaluate a policy | [Try a stricter quota on live traffic](how-to/shadow.md) |
| Use Python | [Reserve credits from Python with Redis](../examples/python/README.md) |

## Reference

- [Quota API and backend limits](reference/quota.md) covers clients,
  [bucket policies](reference/quota.md#bucket-policies),
  [usage reports](reference/quota.md#live-quota-usage), and
  [recovery hints](reference/quota.md#recovery-hints).
- [Redis requirements](reference/quota.md#redis-requirements) and
  [sweeper settings](reference/quota.md#redis-sweeper) describe deployment
  and cleanup.
- [Overage settlement](reference/overage.md) covers verified costs above
  a reservation.
- [Telemetry events](reference/telemetry.md) lists fields, units, and
  delivery limits.
- [Quota store contract](reference/contract.md) defines behavior across
  stores. The [Redis protocol](reference/redis-protocol.md) specifies how
  clients in other languages share a namespace.

To build the unpublished Rust API reference, run the following command
from the repository root. Open `target/doc/calcugator/index.html`.

```sh
cargo doc --locked --all-features --no-deps
```

## Explanation

- [How reservations protect shared budgets](explanation/reservations.md)
  explains why cancellation and expiry can lead to different charges.
- [How quota policies shape traffic](explanation/policies.md) compares
  bursts, gradual refill, and limits on concurrent work.

## For contributors

- [Run or port the conformance suite](development/conformance.md)
- [Test Redis failure recovery](development/failures.md)
- [Compare the stores and check the TLA+ models](development/quota.md)
- [Check quota behavior under pressure](../bench/pressure.md)
- [Measure accounting costs](../bench/quota.md)
- [Measure admission while reading live quota](../bench/mixed-load.md)
- [Check the Rust public API](development/public-api.md)
- [Write documentation](development/documentation.md)
- [Test documentation changes](development/test-documentation.md)
- [Trace the source history](../ORIGIN.md)
