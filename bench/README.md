# Storage decisions and experiments

The [store contract](../docs/reference/contract.md) defines observable behavior.
Use the [capability table](../docs/reference/quota.md#backend-capabilities)
to choose an implementation. The measurements here describe individual
workloads on local hardware. They establish no production throughput target.

## Decisions for the current implementation

| Area | Decision | Evidence and tradeoff |
| --- | --- | --- |
| Calendar periods | Publish UTC boundaries with a period identity and IANA zone. Keep the published window authoritative across clients. | [Rollover rules](../docs/reference/quota.md#calendar-quotas) handle timezone database differences without reopening an earlier period. |
| Redis storage | Keep JSON requests and replies. Use adaptive storage for sliding counters. | [Layout measurements](sliding-layouts.md) show how density changes the cost. [Separate slice fields](split.md) made some dense writes cheaper but substantially slowed denials. |
| PostgreSQL time | Keep four permanent rows and a precise millisecond floor per namespace. | [Clock contention](postgres-clock.md) improved for independent payers. [100 ms checkpoints](checkpoints.md) reduced clock writes but slowed the measured workloads and made some settlements ambiguous. |
| PostgreSQL cleanup | Keep the receipt primary key and one due-time index. Schedule bounded sweeps independently of incoming work. | [Index measurements](indexes.md) and [sweep capacity](scale.md) cover lookup cost and starvation. An idle service still needs expiry processing. |
| Admission under load | Reserve separate capacity for foreground work, completion and maintenance when enabling [store limits](../docs/how-to/overload.md). | The [scaling probe](scale.md) shows that adding writers to one shared budget can raise latency without increasing throughput. |
| Language bindings | Share backend operations and portable scenarios. Keep language-specific APIs. | Rust and Python call the same [Redis script](../src/leases.lua) or [PostgreSQL functions](../src/postgres.sql). [Conformance](../docs/development/conformance.md) tests the supported subset of each binding. |

## Feature support by backend

| Backend | Keep | Limit or leave out |
| --- | --- | --- |
| Memory | Keep the complete policy implementation as the reference. | Leave telemetry and shadow evaluation opt-in. The [four-payer shadow probe](quota.md#shadow-overhead) rose from 327 to 801 ns per call. [Telemetry](quota.md#best-effort-telemetry) added about 60 ns in another run. |
| Redis | Keep calendar quotas, published plans and retirement. [Static workloads](redis-features.md) pay little for unused calendar coverage but pay to track allowance references. | Keep exact per-event sliding histories out. Use bounded rotating slices. Reject the [split layout](split.md) because dense denials regressed. Limit continuous [dashboard reads](mixed-load.md) when latency matters. |
| PostgreSQL | Keep precise clocks and static allowances and slots. Use [direct consumption](ladder.md) for known final allowance costs. Use leases for refunds or slots. | Leave relaxed clocks out. Defer calendar, sliding and plan support until measured against a workload that needs them. Their PostgreSQL cost is unknown. |
| Spanner | Keep the emulator example for validating the public Rust interface. | Leave hosted support and performance claims out. The emulator serializes writers and cannot establish production capacity. |

No supported operation is removed by these decisions. Test the cost of
a feature on callers that use it and on callers that do not. In particular,
a calendar rollover is a different operation from admitting a static debit.
An opt-in caller wrapper and a mandatory server check also have different
costs. A faster control that omits an accounting guarantee is only evidence
about cost.

## Where to make changes

- Runtime accounting lives in `src/`. Install the PostgreSQL functions from
  `src/postgres.sql`. The optional [scheduler scripts](../sql/schedule.sql)
  are separate from that migration. Python bindings live under
  [examples/python](../examples/python/) and [examples/postgres](../examples/postgres/).
- Correctness checks use the fixtures and bounded models under `spec/`.
  Some model configurations deliberately produce counterexamples.
  [Model instructions](../docs/development/quota.md) identify the expected results.
- Performance probes use disposable infrastructure. Keep SQL substitutions,
  alternate Lua layouts, load generators and their results outside the
  runtime. The Rust probes in `tests/scale.rs`, `tests/stores.rs`,
  `tests/contention.rs` and `tests/serialization.rs` run on request.
  CI exercises layout equivalence without timing assertions.
- The [Spanner example](../examples/spanner/README.md) is a separate Rust
  package. It demonstrates external implementation and explores checkpoint
  placement on the local emulator. Its relaxed clock is opt-in. The main
  crate has no Spanner dependency or hosted deployment configuration.

## When to revisit

Measure a representative workload before adding a new tuning option.
Record tenant distribution, durability, ID issuance, cleanup load and the
latency budget. Compare complete lease lifecycles under the same conditions.
The [direct charge comparison](ladder.md) uses different semantics for known
costs. The [cross-store comparison](stores.md) varies Redis persistence.
Neither predicts the capacity of a particular deployment.

The precise-clock control that retained empty PostgreSQL balances improved
some short runs. Measure long-term growth under tenant churn and verify
policy changes after an idle balance before considering that behavior.
A common parent payer still serializes its budget. Distribute independent
tenants only when every payer in a reservation stays in one atomic domain.
