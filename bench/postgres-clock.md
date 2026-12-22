# PostgreSQL 19 clock contention

Start a quota prototype with four permanent clock rows per namespace
when many clients update independent payers. Keep one row as a comparison.
With 64 independent clients, four rows raised throughput by 51% and halved
p99 compared with one row. With all 64 clients updating one payer,
changing the clock layout moved throughput by less than 1%.

This experiment isolates the clock and a single counter update. It omits
multi-payer admission, receipt creation, settlement, expiry and sweeping.
The numbers cannot be compared directly with [Redis reservations](contention.md).

## Replay after cleanup

The [SQL prototype](../spec/postgres/clock.sql) implements the
[store clock model](../docs/development/quota.md#check-clock-rollback-after-cleanup)
in a fresh schema representing one namespace. It uses Read Committed.
Each operation locks the conflicting resources first. A separate query
in a volatile function reads the maximum committed clock value. Take
the greater of that value and the database wall clock in whole milliseconds.
When wall time advances, conditionally update one row in the same transaction.
The predicate prevents a writer that waited for a lock from reducing the row.
The result becomes authoritative on commit.

The [check](../spec/postgres/clock.py) supplies synthetic wall samples
to test a backward jump. A transaction-scoped advisory lock protects
one fixed ID even when no receipt exists. A collector deletes its receipt
at tick two and keeps the transaction open. A second session attempts
to replay at tick zero. The test verifies through pg_blocking_pids that
the replay is waiting before letting cleanup commit.

| Clock read | Result after the collector commits |
| --- | --- |
| Before the advisory lock | The delayed request admits the same ID again. This is the deliberate negative control. |
| After the advisory lock | The request sees tick two, returns `outside_window` and leaves the receipt absent. |

The checks passed with one, four and sixteen clock rows. They also cover
lease expiry, rollback of uncommitted cleanup, cross-row clock reads and
the exclusive end of a stored period. The injected samples simulate a
clock regression. No server clock changed and no actual failover occurred.
The design assumes that committed clock and accounting data survive together.

## Timing results

Each cell shows transactions per second and p99 latency in milliseconds.
The [full CSV](postgres-clock.csv) includes p50, p95 and clock row updates.

| Workload | Clients | 1 row | 4 rows | 16 rows |
| --- | ---: | ---: | ---: | ---: |
| Clock only | 64 | 132,850 / 2.53 | 122,075 / 3.54 | 92,695 / 3.84 |
| Independent | 4 | 46,681 / 0.16 | 47,281 / 0.13 | 47,034 / 0.13 |
| Independent | 16 | 68,279 / 1.29 | 67,894 / 0.56 | 78,659 / 0.42 |
| Independent | 64 | 58,322 / 9.30 | 88,134 / 4.67 | 65,164 / 5.73 |
| Shared | 16 | 21,805 / 3.58 | 21,259 / 3.64 | 21,504 / 3.65 |
| Shared | 64 | 12,690 / 23.44 | 12,805 / 23.36 | 12,772 / 23.43 |

Multiple writers can each publish the same millisecond to different
rows before seeing another commit. At 64 independent clients the median
clock update counts per 8,192 operations were 134.5, 316 and 1,102.5
for one, four and sixteen rows. Four rows reduced tail latency at the
cost of more writes. Median latency also increased from 151 to 354 µs.
A shorter run with 2,048 operations per round favored four rows at
16 independent clients. Treat the ranking at that concurrency as uncertain.

The [pgbench script](../spec/postgres/clock.pgbench) calls one prepared
function per transaction. Clock-only calls sample time. Independent and
shared workloads lock and increment one counter, respectively per client
or common to all. The protected modes reject any counter time regression.
Client IDs select clock rows by remainder. Zero slots is a wall-clock-only
control that lacks rollback protection.

The run used PostgreSQL 19.0 on arm64 macOS over TCP loopback, with
fsync, synchronous_commit and full_page_writes enabled, wal_level set
to replica and open_datasync for WAL synchronization. The harness warms
each workload, then rotates the four layouts over four rounds with 8,192
transactions per round. Each metric is a median across rounds. pgbench
uses up to four threads and excludes initial connection time from
throughput. Latencies use nearest rank over per-transaction logs.
Clock updates use changes in pg_stat_user_tables.n_tup_upd. Short runs
are sensitive to scheduling, especially with 64 clients.

## Reproduce with mise

Use a version of mise with [daemon support](https://mise.jdx.dev/daemons.html)
and Python 3. The [project config](../mise.toml) enables the PostgreSQL 19
preset and selects an automatic port starting at 15432. Each task starts
the project daemon when needed, creates a random schema and drops that
schema afterwards. The daemon keeps its own data directory between runs.

```sh
mise install
mise run clock:check
mise run clock:bench > /tmp/postgres-clock.csv
mise daemon stop postgres
```

The timing task opens up to 64 connections. Run it on an idle machine.
Only the timing task uses the actual server clock throughout.
