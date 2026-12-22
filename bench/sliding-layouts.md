# Redis sliding-window layouts

The [sliding probe](../tests/serialization/sliding.rs) compares four fixed
layouts and the adaptive layout in [leases.lua](../src/leases.lua). All
five use JSON requests, reports and receipts. See the [complete measurements](sliding-layouts.csv)
for throughput, latency, CPU, script time, network traffic and memory.

These measurements include a two-byte prefix on each MessagePack ring.
The current script omits that prefix, saving two bytes per ring.

## Which layout works best?

The ring reduced median latency for a full 256-slice bucket from 129 to
40 µs. With only two slices occupied, that same fixed ring increased it
from 27.5 to 40.1 µs. The adaptive implementation keeps sparse buckets in
their original JSON representation and switches to MessagePack rings as
they fill.

Median reservation latency in µs over five rounds on arm64 macOS,
Rust 1.100.1 and Redis 8.12.2 over TCP loopback, persistence disabled.

| Populated / configured | JSON | Absolute MessagePack | Relative MessagePack | Ring | Adaptive |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2 / 8 | 27.2 | 26.6 | 27.0 | 27.5 | 28.1 |
| 8 / 8 | 29.8 | 27.9 | 27.9 | 27.5 | 27.5 |
| 2 / 32 | 27.2 | 26.5 | 26.8 | 29.0 | 27.7 |
| 32 / 32 | 39.8 | 34.0 | 32.5 | 29.1 | 29.2 |
| 2 / 128 | 27.2 | 26.6 | 26.9 | 34.0 | 28.0 |
| 128 / 128 | 77.8 | 56.3 | 50.1 | 34.0 | 34.0 |
| 2 / 256 | 27.5 | 26.5 | 26.9 | 40.1 | 27.8 |
| 256 / 256 | 129.1 | 85.5 | 73.2 | 40.1 | 40.4 |

For the full 256-slice window, adaptive throughput rose from 7,443 to
23,680 reservations/s. Redis CPU fell from 125 to 33 µs per reservation.
The serialized balance shrank from 5,238 to 629 bytes. Including receipts
and indexes, the namespace after 512 measured admissions shrank from
313,979 to 309,003 bytes.

| Full 256-slice window | JSON p50 / p99 µs | Adaptive p50 / p99 µs |
| --- | ---: | ---: |
| Reserve | 129 / 181 | 40 / 68 |
| Settle | 134 / 189 | 41 / 70 |
| Rotate one slice and reserve | 129 / 183 | 41 / 68 |
| Reserve after long idle | 75 / 134 | 33 / 61 |
| Sweep 16 expired leases | 1,836 / 1,918 | 342 / 375 |

An earlier adaptive prototype kept sparse counters in relative MessagePack.
Two runs measured 75 and 77 µs p99 for sparse 256-slice reservations,
against 46 and 45 µs with JSON. Retaining JSON for sparse counters gave
44 µs against 45 µs in the final run. This observation applies to the
combined implementation. The fixed relative layout had a lower p99.
At eight configured slices the adaptive sparse p99 was 45.5 µs against
42 µs for JSON. No layout wins every comparison.

## Layout and workload

* `Json` uses the [original Lua counters](../tests/serialization/absolute.lua).
  `Buckets` encodes those same absolute expiry triples with MessagePack.
* `Relative` uses [relative indices](../tests/serialization/relative.lua)
  and an absolute base timestamp. The base advances when the offset would
  exceed the configured slice count.
* `Ring` forces an array of adjacent total and held units indexed by expiry
  modulo the number of slots. One extra slot handles the partially elapsed
  oldest interval. Absolute first and last indices bound scans for retry
  hints and cleanup.
* `Adaptive` runs the production script unchanged. This run used the
  original thresholds of one half and one quarter. The [occupancy
  benchmark](crossover.md) measured conversion costs and informed the
  current thresholds of one sixth and one twelfth.

The probe warms each mode, then rotates all five modes over five rounds.
Each slice spans two seconds. Seed one settled debit per slice for dense
runs or only the first and last for sparse runs. Reserve 512 more leases
in the newest slice and settle them at seven of ten units. Rotation and
idle samples each use 512 independent copies of the original settled
balance and cleanup score. Advance one slice for rotation or ten periods
from the start for idle admission. The expiry phase starts fresh, opens
512 leases and advances ten seconds before 32 batches of 16. The sweep
p99 is sensitive to individual outliers.

The [measurement method](serialization.md#reproduce) uses a single
synchronous connection. Each CSV metric is the median of round measurements.
`seed_value_bytes` measures the encoded value before timing. `bucket_bytes`
measures the entire bucket hash after a phase, including other copied keys.

## Reproduce

Use a dedicated Redis 8.12 instance. Run from the repository root with
`CALCUGATOR_TEST_REDIS_URL` set. The benchmark deletes its own temporary keys.

```sh
cargo test --release --locked -p calcugator --all-features --test serialization \
  -- --ignored --exact sliding::equivalent sliding::density_changes
cargo test --release --locked -p calcugator --all-features --test serialization \
  -- --ignored --exact sliding::layouts --nocapture --test-threads=1 > /tmp/layouts.log
python3 bench/serialization.py < /tmp/layouts.log > /tmp/layouts.csv
```

The seeded correctness test compares all five layouts with the memory
store after 24,760 steps across four slice counts and two seeds. See
[sliding-window verification](../docs/development/quota.md#check-sliding-window-precision)
and [Redis storage](../docs/reference/redis-protocol.md#sliding-bucket-storage).
