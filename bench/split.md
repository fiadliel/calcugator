# Splitting Redis values

Keep the adaptive layout as the default. Separate slice fields made dense
admissions and settlements faster, but a denial that needed all 256 slices
took 5.6 times as long. Separating policy or reservation terms saved
replication bandwidth on some operations with little benefit to latency.

The [probe](../tests/serialization/split.rs) compares three independent
changes with the production Lua script. Each variant adds one hash in the
same Redis slot. All use the same JSON requests and replies. The variants
exist only in the test harness.

## What moved between Lua and Redis?

Counts below are mean bytes of hash values read and written per operation,
rounded to the nearest byte. The stream column shows the mean bytes added
to the primary's replication stream. Append-only file (AOF) growth matched
it to the nearest byte in these cases. All times are median microseconds.
See the [complete measurements](split.csv) for p95, p99, CPU, throughput,
memory, script execution time, command counts and both byte counters.

| Operation | Layout | HGET bytes | HSET bytes | Stream bytes | p50 µs |
| --- | --- | ---: | ---: | ---: | ---: |
| Renew 8 payers | Baseline | 649 | 649 | 1,108 | 39.5 |
| Renew 8 payers | Terms | 532 | 64 | 522 | 42.1 |
| Reserve 8 payers | Baseline | 837 | 1,487 | 3,762 | 66.5 |
| Reserve 8 payers | Policy | 477 | 976 | 3,244 | 67.5 |
| Settle 8 payers | Baseline | 1,509 | 1,541 | 3,064 | 66.2 |
| Settle 8 payers | Terms | 1,392 | 956 | 2,478 | 65.8 |
| Settle 8 payers | Policy | 1,149 | 1,029 | 2,544 | 66.3 |
| Reserve with 256 occupied slices | Baseline | 633 | 836 | 1,409 | 54.4 |
| Reserve with 256 occupied slices | Fields | 104 | 307 | 1,000 | 45.1 |
| Settle with 256 occupied slices | Baseline | 836 | 854 | 1,577 | 56.4 |
| Settle with 256 occupied slices | Fields | 307 | 325 | 1,168 | 43.6 |

* [Terms](../tests/serialization/terms.lua) stores the exact payer payload,
  original TTL and admission time in a MessagePack tuple. Phase, deadline,
  cutoff and settlement results stay in the mutable JSON record. Renewal
  still reads the original terms to detect conflicts. It spends 26.9 µs
  of Redis CPU versus 24.0 µs for eight payers, while saving 53% of stream
  bytes. Creating two fields costs an extra 92 stream bytes on a one-payer
  reservation. After 512 one-payer settlements, namespace memory grew
  from 202 to 226 KiB.
* [Policy](../tests/serialization/policy.lua) moves capacity, rate, kind,
  period and offset out of the balance. A separate MessagePack tuple permits
  the same policy checks for published and unpublished payers. Eight-payer
  settlement takes 25 hash reads instead of 17. Namespace memory after
  settlement was about 435 KiB either way.
* [Fields](../tests/serialization/fields.lua) stores sliding totals and
  expiry bounds together, with one MessagePack pair per occupied slice in
  the extra hash. It stages mutations until the script has checked all
  payers. For a full window, reservation CPU dropped from 41.6 to 30.9 µs.
  After 512 settlements, namespace memory grew from 319 to 327 KiB. With
  only two occupied slices, reservation stream bytes rose from 940 to 998.
  This prototype also changes the encoding of the sparse aggregate, so
  the measurements include both layout and encoding effects.

## Cost of finding a retry time

These requests all target a 256-slice balance. The script must find when
enough units expire to cover the shortage. The field layout reads one pair
at a time. The ring scans a decoded Lua array. Latencies are p50 / p99 in µs.

| Operation | Baseline | Fields |
| --- | ---: | ---: |
| Read usage | 38.6 / 69.4 | 34.1 / 50.3 |
| First slice sufficient | 40.1 / 70.6 | 37.4 / 53.8 |
| Need 128 slices | 43.7 / 70.1 | 120.0 / 190.8 |
| Need 256 slices | 47.6 / 73.8 | 266.8 / 345.1 |
| Advance clock and reserve in a new slice | 78.8 / 109.4 | 74.8 / 100.8 |

A full scan made 260 hash reads against three for the ring. The frequency
of long scans matters because Redis executes the entire script before
serving another caller. This run used one sliding payer and Redis defaults
for hash encoding. Larger hashes, different payer names or a different mix
of requests may change these results. A useful follow-up would be grouping
slices into blocks to bound the number of hash reads.

## Workload and accounting

The probe starts with a separate [instrumented pass](../tests/serialization/count.lua)
over the same workload. HGET counts include misses. Byte counts include
returned HGET values and HSET values, excluding field names, keys, deletes,
increments, sorted sets and the namespace clock. Stream and AOF deltas
cover all commands, including advancing the clock on a usage read. These
are logical bytes. Filesystem overhead, network framing and client traffic
are outside those counters.

Four timed rounds rotate the four layouts on a dedicated Redis 8.12.2
primary with one local replica, TCP loopback, arm64 macOS and AOF fsync
every second. The timing scripts contain no counter wrappers. Each metric
is the median of four round statistics. CPU uses primary process time.
Memory sums MEMORY USAGE across namespace keys after each phase. Stream
and AOF sizes use changes in master_repl_offset and aof_current_size.
The probe checks replica status and waits for acknowledgement outside
timing. Individual requests do not wait for replication or fsync.

Each phase uses 512 calls, except for 32 batches of 16 expired leases.
Sweep tails are sensitive to individual outliers. The allowance lifecycle
reserves ten units per payer, renews, replays, settles seven and replays
settlement. Sliding windows start with seven settled units in each of 2,
64 or 256 consecutive one-second slices. Reservations and settlements
target the latest slice. The rotation phase includes an extra SET to
advance the test clock before each reservation. Elapsed time and stream
bytes include that command. Script execution time excludes it.

The separate equivalence test compares all four layouts against the
memory store for 19,808 seeded steps. Additional checks cover changed
terms, policy revision with a live hold, replay, retry hints and removal
of auxiliary fields after expiry.

## Reproduce

Use two disposable Redis processes with separate empty data directories.
Start these in separate terminals. Stop both after running the probe.

```sh
redis-server --bind 127.0.0.1 --port 58472 --dir "$(mktemp -d)" --save '' \
  --appendonly yes --appendfsync everysec --auto-aof-rewrite-percentage 0 \
  --repl-diskless-sync-delay 0
redis-server --bind 127.0.0.1 --port 58473 --dir "$(mktemp -d)" --save '' \
  --replicaof 127.0.0.1 58472
```

Wait for the replica to finish synchronization. Run from the repository root.

```sh
export CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:58472/
cargo test --release --locked -p calcugator --all-features --test serialization \
  -- --ignored --exact split::equivalent
cargo test --release --locked -p calcugator --all-features --test serialization \
  -- --ignored --exact split::layouts --nocapture --test-threads=1 > /tmp/split.log
python3 bench/split.py < /tmp/split.log > /tmp/split.csv
```
