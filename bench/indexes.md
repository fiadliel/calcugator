# PostgreSQL receipt indexes

The primary key served receipt lookup in 6 µs. The new
`quota_due (due)` index found an empty queue in 2 µs and selected and
locked 256 closed receipts in 101 µs. These are warm server execution
times. Pool checkout, network latency and the rest of the sweep are
outside these measurements.

| Secondary index | Size MiB | Insert ms | Settle ms | Empty µs | Open µs | Mixed µs | Closed µs |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Wide (due, id) | 17.04 | 1,030 | 1,154 | 2 | 69 | 69 | 76 |
| Narrow (due) | 2.16 | 945 | 1,081 | 2 | 97 | 97 | 101 |
| Separate open and closed (due, id) | 17.05 | 1,052 | 1,222 | 4 | 120 | 213 | 125 |

The narrow index saved 87% of secondary index space. It kept the
`ORDER BY due, id` tie-break in SQL. The store now uses this layout. See the
[sustained cleanup run](scale.md#narrow-index-and-terminal-cleanup)
for results with cached timestamps. Splitting by phase required two queries combined
with a merge and limit. Both branches can lock 256 rows each for a
256-row result. The mixed probe recorded twice the lock WAL of the
narrow layout.

## Method

Run `mise run postgres:indexes > /tmp/indexes.csv`, then
`mise daemon stop postgres`. The [probe](indexes.py) creates and drops
random schemas. It rotates three layouts through three trials on
PostgreSQL 19.0 and captures EXPLAIN ANALYZE with buffers and WAL.
[Raw results](indexes.csv) include index names and block counts.
Each read has one warmup and seven measured executions in rolled-back
transactions. The table shows medians across the three trials.

Each trial bulk inserts 120,000 synthetic receipts with ten admissions
per millisecond and 30-second leases. It settles 118,800 in one update,
vacuums and analyzes the table, and measures the secondary indexes without
the primary key. The open probe has only expired open receipts eligible.
The mixed probe also has eligible closed receipts, with open receipts
first. The closed probe removes open rows and vacuums first. All queries
use the same deterministic order and skip locked rows. The probe checks
the returned batch sizes and compares the open and mixed IDs against
the original ordering. The fixture has no concurrent writers. Bulk write
times and WAL can vary with checkpoints. They do not measure end-to-end
reservation throughput.
