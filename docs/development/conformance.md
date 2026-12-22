# Run or port the conformance suite

Use the [JSON scenarios](../../spec/conformance.json) to check an
implementation of the [quota store contract](../reference/contract.md).
Each scenario has explicit expected results. You can run them without a
Rust reference process. The suite covers atomic admission, refunds, replay,
expiry, concurrent requests, plan changes, grant retirement, time-based
policies and live usage.

## Test an external Rust store

The [Spanner emulator example](../../examples/spanner/README.md) runs
`mise run spanner:check` in a separate package using the public store traits.
Its [test adapter](../../examples/spanner/tests/contract.rs) includes the
shared runner, implements `Fixture` and selects the static balance scenarios.
Use that adapter as a starting point and declare which policies your store supports.

## Check the Rust stores

Use Rust 1.100 or later. Run commands from the repository root.
For the in-memory store, run

```sh
cargo test --locked --test conformance
```

Expect `memory_contract` to pass. To include Redis, start a disposable
Redis instance on port 6379 in another terminal and leave it running.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo test --locked --features redis --test conformance -- --include-ignored
```

Expect two passing tests. Each runs every scenario. An assertion failure
identifies the scenario, step number and operation. The Redis adapter
creates a fresh namespace per scenario and leaves test data behind. It
advances only the test namespace's monotonic clock to a future epoch.
Never use a production namespace for these tests.

## Check PostgreSQL 19

Run `mise run postgres:check` to start the project daemon and run the
[PostgreSQL store](../reference/postgres.md) tests. They cover the portable
scenarios with static allowances and concurrency limits, plus competing
replays, bounded expiry and overflow. They skip telemetry assertions.
Each scenario creates and drops its own schema. Stop the daemon with
`mise daemon stop postgres`.

## Compare generated operations across stores

Run the [differential test](../../tests/redis/differential.rs) with the
same disposable Redis instance. CI runs it as part of the Redis tests.

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:6379/ \
  cargo test --release --locked -p calcugator --all-features --test redis -- \
  --ignored --exact differential::seeded_operations_match
```

Expect one passing test. By default it runs four repeatable sequences
of 512 operations. To replay a failure, set `CALCUGATOR_TEST_SEED` to
the decimal seed in the assertion message and repeat the command with
the same lockfile.

The test compares admission decisions, replay, settlement, plan updates
and grant operations on synchronized clocks. It checks all seven payers
after every step. Sweeps drain both stores before comparison because
each backend can count different internal cleanup records. Add a portable
scenario for any mismatch once you've established the expected result.

## Check the Python stores

Run `mise run postgres:python-check` with uv installed to check the
[Python PostgreSQL store](../../examples/postgres/pgquota.py). Its
[runner](../../examples/postgres/check.py) reads the same four JSON files
as Rust. Both PostgreSQL runners select scenarios with no plans and only
static allowances and concurrency slots. They check operation results
without Redis telemetry. Each scenario gets a new schema and a controlled
clock. The two workers in a race use independent connections.

For an existing test instance, set `CALCUGATOR_TEST_POSTGRES_URL` to a
writable PostgreSQL 19 database where the role can create schemas and run
`uv run --script examples/postgres/check.py` from the repository root.

Follow the [Python example](../../examples/python/README.md) to run the
same scenarios through redis-py and replay reservations between languages.

## Implement a runner

1. Check the top-level `contract` version. Reject unsupported versions and
   unknown operations. For each scenario start with an empty store and a
   controlled clock at `epoch_ms`. Time stays fixed between advances.
2. Build keys from `payers` using the exact names in ascending UTF-8 byte
   order. Each policy object has one entry. `allowance` and `concurrent`
   take a capacity. Other policies name their parameters. `grant` uses an
   absolute creation deadline. `sliding` uses rotating slices.
3. Resolve named `plans` to policy and revision with charge meter 0.
   Resolve `requests` by name. Add `issued_ms` (default 0) to the epoch,
   then combine it with `nonce` to form the ID. Use `ttl_ms` unchanged.
   `amounts` maps payer names to maxima. The optional `plans` map selects
   a plan by name for each published payer. A missing map means no plans.
4. Execute each pair in `steps` in order. The first element is a single
   operation and the second is its expected result. Compare JSON values
   exactly, ignoring object field order. Fail on missing results, unknown
   codes or transport errors. Never advance time to make a test pass.

| Operation | Input | Result to compare |
| --- | --- | --- |
| `advance` | Elapsed milliseconds | `advanced` after moving the clock without sweeping |
| `reserve` | Request name | `{"open_ms":5000}` for 5 seconds remaining, a terminal outcome, a denial object or an error code |
| `race` | Two request names | Start both together, wait for both, then place the open result first. Either worker can win. |
| `renew` | Request name and target lifetime in milliseconds | Remaining time as for `reserve`, terminal outcome or error code |
| `settle`, `settle_actual` | Request name and final payer amounts | Outcome or error code |
| `sweep` | Positive batch limit | Check that the processed count is between zero and the limit. Return `swept`. Internal cleanup counts can differ. |
| `report` | Array of payer names | [Live report](../reference/contract.md#live-reports) or `invalid_bucket` |
| `usage` | Payer name | Snapshot with `free` or `blocked` |
| `publish` | Payer name and plan name | `published` or error code |
| `finalize` | Grant name | [Grant settlement](../reference/contract.md#optional-grant-finalization) or error code |
| `create`, `close`, `retire` | Payer name | `active`, `closed`, `pending`, `retired` or error code |

Append the [grant finalization](../../spec/grant-finalization.json),
[renewal](../../spec/lease-renewal.json) and [overage](../../spec/overage.json)
scenarios for extensions you support. Use the same epoch. Both repository
runners test all three extensions.

Use [semantic result codes](../reference/contract.md#result-codes).
A denial object contains `denied` and `payer`, plus `seconds` only for
`retry_after`. The [Rust runner source](../../tests/conformance.rs)
shows the mapping. A Redis client should also run the
[wire compatibility check](../reference/redis-protocol.md#check-interoperability).

## Check telemetry

Scenarios with a `telemetry` object specify optional event totals for an
instrumented runner. Start with an empty buffer large enough for the
scenario. After the last step, sum each [event count](../reference/telemetry.md#event-fields)
by name. For attempts count only `attempt.reserve`, `attempt.renew`, `attempt.settle` and
`attempt.sweep`. Group denials as `denied.reason.policy`. Compare totals
without depending on delivery order. Runners without instrumentation
can ignore this field.

## Add a scenario

Give the scenario a descriptive name. Keep names and numeric values
portable across languages. Use a new nonce for independent operations.
Repeat a nonce and issue time only to test replay. Include usage checks
after denials, refunds and cleanup so incorrect state changes fail the test.
Derive expectations from the contract and run both stores before committing.
Keep backend-specific limits, performance tests and transport fault injection
in the [store checks](quota.md).
