# PostgreSQL clock precision under contention

Keep the precise four-row clock. The 100 ms experiment cut clock updates
by over 98% but settled fewer leases in every workload. Retaining idle
rows alone was more promising for independent tenants. It also retains
state for inactive keys, so this experiment leaves the store unchanged.

## Measurements

Medians from three rounds on one local PostgreSQL 19.0 primary with 32
clients. Throughput counts settled leases per second. p99 covers fresh
issuance, reservation and settlement together. Row writes count inserts,
updates and deletes across the benchmark schema. WAL includes any other
activity on this private cluster. Each round completed 8,192 leases.

| Workload | Variant | Leases/s | p99 ms | Clock updates | Row writes | WAL bytes/lease |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Shared | Precise | 6,468 | 8.51 | 1,772 | 50,925 | 1,310 |
| Shared | Retained | 6,836 | 10.35 | 1,621 | 50,773 | 1,308 |
| Shared | Bounded | 5,447 | 12.29 | 24 | 49,176 | 1,352 |
| Independent | Precise | 20,456 | 6.42 | 1,423 | 58,767 | 1,489 |
| Independent | Retained | 22,487 | 6.41 | 1,252 | 50,404 | 1,344 |
| Independent | Bounded | 16,239 | 9.38 | 18 | 49,170 | 1,417 |
| Skewed | Precise | 13,514 | 9.47 | 1,851 | 54,491 | 1,390 |
| Skewed | Retained | 13,885 | 11.63 | 1,776 | 50,928 | 1,365 |
| Skewed | Bounded | 13,065 | 9.93 | 23 | 49,175 | 1,351 |

[Raw rounds](checkpoints.csv) show substantial variance, particularly
for the shared workload. Treat small differences as inconclusive.
With independent tenants the bounded variant generated about 5% more WAL
than the retained variant despite fewer mutations. Both share the same
row retention policy. The bounded variant adds a local timestamp read
and writes a wider balance. This comparison does not isolate those costs.

## Method and limitations

Run `mise run postgres:scale -- checkpoints`. The [driver](checkpoints.py)
uses the existing disposable cluster setup with synchronous commits, a
512-lease warm-up per variant and rotating variant order within each
workload. It derives the measured SQL from [the store](../src/postgres.sql)
and omits the sweep and report functions. All three use four clock stripes.
The precise control deletes empty slot balances. The retained control skips
that deletion. The bounded experiment also keeps idle rows and combines
precise payer timestamps with balance writes. It reads the domain floor
after locking the receipt and payers and publishes advances rounded down
to 100 ms. Its [clock function](checkpoints.sql) bounds prior observations
using the incoming floor plus 99 ms.

The [pgbench script](checkpoints.pgbench) uses three prepared statements
in separate transactions. Each lease reserves ten allowance units and
one slot for 30 seconds, settles seven units and releases the slot.
Clients share one tenant, each use their own tenant, or send about 80%
of requests to four hot tenants and the rest to 60 others. The driver
checks receipts, per-payer spending and outstanding holds after every run.
This SQL-only experiment excludes driver pool costs, cleanup, contention
during failover and long-term table growth. The modified SQL covers the
workload only. It is unsuitable for deployment or general API use.

## Ambiguous settlements

All 221,184 measured leases settled without ambiguity. Immediate settlement
leaves almost the full 30 seconds of slack. A separate deterministic test
issues a one-second lease at 1,010 ms and samples every millisecond from
1,910 through 2,010 ms. A time read publishes a checkpoint before each
settlement in an isolated case. Both precise controls accept all 100
on-time attempts. The bounded variant returns ambiguous at 2,000 through
2,009 ms because the upper bound is 2,099 ms. All variants expire the
lease at 2,010 ms. This is a chosen boundary alignment, not an estimate
of the fraction of customer requests affected. See the [clock model](../docs/development/quota.md#what-if-independent-payers-can-observe-different-times).
