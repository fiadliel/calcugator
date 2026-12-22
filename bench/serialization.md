# Redis serialization measurements

The original comparison identified bucket storage as the main opportunity
for large sliding windows. The [follow-up benchmark](sliding-layouts.md)
covers the adaptive implementation now used by Redis.

The [probe](../tests/serialization.rs) alters a copy of the Lua source in
memory and uses a fresh namespace per mode and round. It restores the
[original sliding counters](../tests/serialization/absolute.lua) for the
historical baseline before substituting codecs.

## Results

Measured on arm64 macOS, Rust 1.100.1, Redis 8.12.2 over TCP loopback,
persistence off. The table shows the median of five round p50s in
microseconds per completed operation. Each column identifies where the
probe used MessagePack. All other encoding uses JSON.

| Operation | All JSON | Buckets only | All storage | Wire only | Both |
| --- | ---: | ---: | ---: | ---: | ---: |
| Reserve 1 payer | 25.1 | 24.5 | 24.3 | 25.1 | 24.1 |
| Reserve 8 payers | 44.0 | 41.7 | 41.7 | 43.6 | 40.5 |
| Renew 8 | 24.5 | 24.4 | 23.5 | 24.2 | 22.8 |
| Replay open reservation, 8 | 21.9 | 21.8 | 21.6 | 21.8 | 21.4 |
| Settle 8 | 45.6 | 42.7 | 41.8 | 44.9 | 40.8 |
| Replay settlement, 8 | 22.0 | 21.9 | 21.6 | 21.4 | 21.0 |
| Publish calendar | 20.3 | 20.3 | 19.8 | 20.3 | 19.9 |
| Active calendar reservation | 26.6 | 25.9 | 25.5 | 26.6 | 25.3 |
| Calendar rollover and reserve | 86.5 | 86.5 | 86.6 | 87.0 | 85.5 |
| Sliding window, 8 slices | 30.0 | 28.1 | 27.8 | 30.1 | 27.8 |
| Sliding window, 128 slices | 79.3 | 55.8 | 55.6 | 79.3 | 55.5 |
| Sweep 16 expired leases | 102.8 | 96.7 | 92.3 | 104.0 | 90.2 |

The [full results](serialization.csv) include throughput, p50/p95/p99,
Redis process CPU, script elapsed time, connection bytes, total namespace
memory and the bucket hash alone. Each metric is a separate median.

* With 128 populated slices, bucket-only encoding raised throughput from
  12,012 to 16,728 reservations/s. Redis CPU fell from 73.6 to 50.2 µs per
  reservation and p99 from 116.8 to 97.4 µs. The bucket hash shrank from
  3,287 to 2,263 bytes. Total memory fell by only 1 KiB because thousands
  of reservation and index entries still used the same representation.
* Eight-payer settlement traffic fell from 1,250 to 1,105 bytes per call
  with MessagePack requests. Changing just the wire saved 0.7 µs at p50.
  With JSON requests, encoding all storage reduced the namespace after
  settlement from 863 to 767 KiB. Changing both reduced it to 623 KiB.
* Rollover takes four calls. There was little difference between formats.
  Treat small differences and sweep tail percentiles cautiously. There
  were only 64 measured sweep batches per round.

## Reproduce

Use a dedicated Redis 8.12 instance with persistence disabled. The probe
reads server-wide counters, advances only its own namespace clock and
deletes its own eight keys between workloads. It needs access to SCRIPT,
EVALSHA, INFO, CLIENT ID, CLIENT LIST and MEMORY USAGE as well as the
ordinary quota commands. From the repository root, run

```sh
CALCUGATOR_TEST_REDIS_URL=redis://127.0.0.1:58472/ \
  cargo test --release --locked -p calcugator --all-features \
  --test serialization -- --ignored --exact serialization --nocapture --test-threads=1 > /tmp/codec.log
python3 bench/serialization.py < /tmp/codec.log > /tmp/codec.csv
```

The summarizer uses Python 3.9 or later. Check that the Rust test passed
before interpreting the CSV. The probe warms each mode with 64 leases,
then rotates the starting mode over five rounds of 1,024 leases. One
synchronous Rust connection submits one operation at a time. Timings
include request encoding, Redis command construction, socket traffic,
Lua execution and reply handling. They exclude upper-level client work
such as policy validation, timezone resolution and background dispatch.
Throughput measures this serial loop. Concurrency, remote network latency
and persistence can change the tradeoffs.

* For one and eight allowance payers, reserve 10 units per payer, extend
  the lease from 10 to 20 seconds, replay the open ID, settle 7 units,
  then replay settlement. The probe checks conflicts, balances and cleanup
  of receipt references outside the measured phases.
* Publish 1,024 schedules, reserve against one active schedule, then move
  the namespace clock forward one day. Each rollover measures the coverage
  miss, schedule read, synthetic successor publication and retry of the
  same reservation. Each successor uses a different schedule ID from
  the other rollover samples.
* Seed one debit per one-second sliding slice and measure admissions into
  the last slice with time held fixed. For expiry, advance exactly to the
  lease deadline and sweep batches of 16, retaining replay receipts.
* A second connection reads process CPU and EVALSHA command time around
  each phase. Script time includes Redis command execution inside Lua.
  CPU includes a small amount of monitoring overhead. Connection bytes
  count RESP input and output on the workload socket. Memory sums
  `MEMORY USAGE ... SAMPLES 0` across the namespace after the phase, including
  state carried forward from earlier phases in the same workload.

## Compatibility limits

Wire encoding covers structured payloads and usage reports. Redis keys,
IDs, TTLs and ordinary RESP replies stay unchanged. A mixed-mode calendar
read converts stored data back to the requested format. Receipts preserve
the exact original request bytes for replay comparisons, so wire encoding
also affects stored size. Redis Lua's cjson can round-trip opaque binary
strings in this experiment. Those strings can make a wire-only receipt
invalid UTF-8 for other JSON readers.

Any production change needs versioned storage or a new namespace, tests
for mixed-version workers and sweepers, and cross-language replay checks.
A client must retain its original encoding across ambiguous retries.
