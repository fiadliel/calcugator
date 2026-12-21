# Calcugator documentation

Start with [your first reservation](../README.md#reserve-and-settle-credits)
to charge a single payer and refund unused credits.

## How-to guides

- [Reserve several budgets together](how-to/reserve.md)
- [Try a stricter quota on live traffic](how-to/shadow.md)
- [Reserve credits from Python](../examples/python/README.md)
- [Run the agent session example](how-to/agent-session.md)
- [Settle a session grant with an external ledger](how-to/ledger.md)

## Reference

- [Portable quota store contract](reference/contract.md)
- [Clients and backend capabilities](reference/quota.md)
- [Renew a long-running call](reference/quota.md#renew-a-long-running-call)
- [Redis sweeper](reference/quota.md#redis-sweeper)
- [Overage settlement](reference/overage.md)
- [Best-effort telemetry](reference/telemetry.md)
- [Report live quota usage](reference/quota.md#live-quota-usage).
- [Use the Redis protocol from another language](reference/redis-protocol.md).
- [Bucket policies](reference/quota.md#bucket-policies) and [plan changes](reference/quota.md#tenant-plan-changes)
- [Session grants](reference/quota.md#session-grants) and [allowance retirement](reference/quota.md#close-and-retire-an-allowance)
- [Reservation lifecycle](reference/quota.md#reservation-lifecycle) and [recovery hints](reference/quota.md#recovery-hints)
- [Lease protocol](reference/quota.md#lease-protocol) and [Redis requirements](reference/quota.md#redis-requirements)

To build the unpublished Rust API reference, run this command from the
repository root and open `target/doc/calcugator/index.html`.

```sh
cargo doc --locked --all-features --no-deps
```

## Development

- [Run or port the conformance suite](development/conformance.md)
- [Test Redis failure recovery](development/failures.md)
- [Compare the stores and check the TLA+ models](development/quota.md)
- [Measure accounting costs](../bench/quota.md)
- [Measure admission while reading live quota](../bench/mixed-load.md)
- [Check the Rust public API](development/public-api.md)
- [Write documentation](development/documentation.md)
- [Test documentation changes](development/test-documentation.md)
- [Trace the source history](../ORIGIN.md)
