# Reserve credits from Python

Run a simulated tool call against the same Redis store used by Rust.
This experimental, synchronous [Python example](quota.py) uses redis-py and
the repository's [Lua script](../../src/leases.lua). Keep the checkout
intact. You can run the demo and Python tests without installing Rust.

For funded sessions, use `Store.finalize_grant` and follow the
[external ledger guide](../../docs/how-to/ledger.md).

## Run the demo

Install [mise](https://mise.jdx.dev/) and start a disposable Redis instance
on port 6379 in a separate terminal. Leave Redis running. Each run creates
a unique namespace and leaves its data behind.

From the repository root, enter the example directory. Review
[mise.toml](mise.toml) before trusting it if mise prompts you.

```sh
cd examples/python
mise install python uv
mise run install
export CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/
mise run demo
```

mise selects Python 3.15 and activates the local `.venv` for these tasks.
uv installs the dependencies from [uv.lock](uv.lock). Expect this output.

```text
Before settlement: {'capacity': 10, 'spent': 0, 'held': 5, 'free': 5}
After settlement: {'capacity': 10, 'free': 7, 'state': 'available', 'spent': 3, 'held': 0}
Provider: {'capacity': 1, 'free': 1, 'state': 'available', 'spent': 0, 'held': 0}
```

The [demo source](demo.py) reserves five credits and one provider slot
together. The simulated call uses three credits. Settlement refunds two
and releases the slot. The call `store.report(["tenant", "provider"])`
reads both payers at one instant. Use `report["as_of_ms"]` for the store
timestamp and `report["payers"]` for the [live rows](../../docs/reference/contract.md#live-reports).

## Monitor Redis cleanup

Call `store.sweep_backlog()` to read `expired_leases` and `cleanup_due`
at `as_of_ms`. The fields `oldest_lease_lag_ms` and `oldest_cleanup_lag_ms`
are `None` when no entries of that kind are due. This call leaves due
work in place. Schedule `store.sweep(256)` independently or share a
[Rust sweeper](../../docs/how-to/sweep.md) in the same namespace.

## Renew a lease

Keep the original request. Before its deadline, call
`store.renew(request, 30_000)` to request 30 seconds in total from
admission. Continue only if the result contains `open_ms`. Retry a lost
response with the same target. See the [heartbeat and timing rules](../../docs/reference/quota.md#renew-a-long-running-call).

## Report verified overages

Use `store.settle_actual(request, usage)` for a provider overrun. Repeat
the same method and report on retry. Ordinary `store.settle` enforces
the original maxima. See [overage settlement](../../docs/reference/overage.md).

## Check the contract

In the same terminal, run the formatting, lint, type and behavioral checks.

```sh
mise run check
```

Expect all tests to pass. The [Python runner](test_contract.py) uses the
same [scenarios](../../spec/conformance.json) and
[wire vector](../../spec/redis-reservation.json) as Rust. It advances the
clock only in fresh test namespaces.

To test both languages together, install Rust 1.100 or later. Return to
the repository root in the same terminal.

```sh
cd ../..
CALCUGATOR_PYTHON=examples/python/.venv/bin/python \
  cargo test --locked --all-features --test python -- --ignored
```

Expect `replay_across_languages` to pass. Rust opens the first reservation
and Python settles it. Python opens the second and Rust settles it.
After both calls, the tenant has four credits left and the provider slot
is free.

## Collect telemetry

Use the [bounded event buffer](telemetry.py) to measure latency, denials,
settlements and cleanup. See [Python telemetry](../../docs/reference/telemetry.md#enable-python-telemetry)
for the optional OpenTelemetry adapter.

## Integration limits

- Use trusted inputs. The example orders payer names lexically. Rust keys
  must sort in the same order and encode the same names. Agree on policies
  and charge mappings before sharing a namespace.
- Use `Store.request` to generate an ID. Keep the same request for retries.
  Only an open reservation permits work. A replay never permits duplicate
  dispatch. The caller must enforce limits and report final payer amounts.
- This example implements store operations. Your application owns provider
  timeouts, retries, settlement on cancellation and periodic sweeps.
  Dropping a Python object doesn't trigger settlement.
- Follow the [Redis protocol](../../docs/reference/redis-protocol.md) and
  [deployment requirements](../../docs/reference/quota.md#redis-requirements)
  when adapting the example. There is no published Python package.
