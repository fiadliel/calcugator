# What do unused Redis features cost?

Keep the current Redis feature set. For static allowances the largest
avoidable cost in this probe was reclaiming receipt references. Those
references protect retirement while a receipt can still replay. Skipping
the unused schedule check made little difference. A separate restricted
namespace would need to justify a second protocol and migration rules.

## Results

Median Redis execution time in microseconds per completed lease over
five rotated rounds. Live includes reservation and settlement. Cleanup
includes reclaiming the settled receipt. Each total is the median of
the paired round totals. [Raw measurements](redis-features.csv) record
aggregate microseconds for each round.

| Test-only omissions | 1 live | 1 cleanup | 1 total | 8 live | 8 cleanup | 8 total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| None | 18.86 | 2.32 | 21.21 | 55.95 | 6.96 | 62.87 |
| Plan and closure checks | 18.47 | 2.28 | 20.76 | 53.27 | 6.95 | 60.28 |
| Allowance reference tracking | 18.41 | 0.65 | 19.11 | 53.50 | 0.70 | 54.26 |
| Schedule coverage check | 18.90 | 2.28 | 21.22 | 55.84 | 6.98 | 62.78 |
| All three | 17.86 | 0.68 | 18.54 | 50.71 | 0.70 | 51.41 |

Removing all three checks saved about 13% of server time with one
allowance and 18% with eight. Omitting reference tracking alone saved
about 14% overall in the eight-payer case. Its much larger effect on
cleanup comes from skipping receipt and payload decoding as well as
per-payer reference decrements. These effects overlap.

The test-only variants would be unsafe in an ordinary namespace. A payer
can have a published plan or be closed even when a caller sends static
terms. A caller cannot safely opt out. If a static-only deployment ever
needs this optimization, enforce the restriction for the entire namespace
and every writer, including cleanup and administration. First measure the
fraction of Redis time spent reclaiming allowance receipts in that workload.

## Reproduce

Install the [Python example dependencies](../examples/python/README.md)
and put Redis 8.12.2 on PATH. From the repository root run

```sh
PYTHONPATH=examples/python examples/python/.venv/bin/python bench/redis_features.py
```

The [probe](redis_features.py) starts a private Redis server on a Unix
socket with persistence disabled. It creates in-memory variants of the
checkout's Lua script. One warmup and five measured rounds each reserve ten
units and settle seven per payer for 1,024 unique IDs. Issuance is outside
the timed section. The fixture advances the namespace clock to the replay
cutoff and sweeps in batches of 64. Every round checks each reply, spending,
outstanding holds and removal of receipts, indexes and reference counts.

Time comes from Redis EVALSHA command statistics. The probe pipelines
commands to isolate server work. It excludes network latency, client
encoding, active calendar rollover, competing writers, open lease expiry,
and persistent storage. Never substitute these test scripts for the store.
