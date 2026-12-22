# When to switch sliding-window storage

The [Redis script](../src/leases.lua) promotes a JSON balance to a MessagePack
ring when at least one sixth of the configured slices are occupied. It switches
back at or below one twelfth. These thresholds leave room around the observed
crossover, so a refund followed by another admission rarely pays for two
conversions. They are tuning choices for this workload.

| Configured slices | Approximate crossover in occupied slices | Promote at | Demote at or below |
| ---: | ---: | ---: | ---: |
| 8 | 1–2 | 2 | Empty |
| 32 | 3–5 | 6 | 2 |
| 128 | 13–19 | 22 | 10 |
| 256 | 26–38 | 43 | 21 |

The crossover estimates use Redis script time for reservation, settlement and
lease expiry. With one of eight slices occupied, both layouts took about
13.2 µs of script time to reserve. JSON was slightly faster on rotation.
An eight-slice window starts sparse and keeps its ring after promotion until
all counters expire or are refunded.

## What changes at moderate occupancy?

With 51 of 256 slices occupied, the previous 50% threshold kept a growing
balance in JSON. The new threshold selects a ring. Here are the fixed
layouts at that occupancy, in microseconds per operation.

| Operation | JSON p50 / p99 | Ring p50 / p99 | Redis CPU JSON / ring |
| --- | ---: | ---: | ---: |
| Reserve | 46.8 / 72.8 | 39.7 / 57.0 | 40.2 / 32.2 |
| Settle | 48.8 / 74.0 | 40.7 / 57.7 | 42.1 / 33.4 |
| Expire one lease | 48.0 / 75.1 | 39.8 / 57.0 | 41.7 / 32.8 |

The encoded starting balance was 1,138 bytes in JSON and 625 bytes in a ring.
After 256 reservations the bucket hash used 1,751 and 855 bytes respectively.
The whole namespace used 128,064 and 127,168 bytes, including receipts.

## What does switching cost?

The [threshold run](thresholds.csv) follows 512 independent balances per
round through the same sequence. For 256 slices, start with 42 settled
counters, reserve in the 43rd, fully refund it, then reserve again. Settle
that hold outside timing. Advance until 20 counters remain and reserve in a
new slice. The script checks occupancy after applying the operation.

| Phase | Adaptive p50 / p99 µs | Fixed JSON p50 µs | Fixed ring p50 µs |
| --- | ---: | ---: | ---: |
| Promote | 47.0 / 74.2 | 43.0 | 39.2 |
| Refund | 40.6 / 63.5 | 45.0 | 40.9 |
| Reenter | 39.0 / 61.1 | 43.1 | 39.1 |
| Decline to 21 | 47.9 / 74.2 | 40.4 | 41.5 |

The refund leaves the ring in place. Reentry saves about 4 µs compared with
JSON, roughly the initial promotion cost. Demotion costs about 6 µs over
staying in the ring. Traffic that repeatedly crosses both thresholds can
still pay both costs. At eight slices the decline expires all old counters
and starts a new sparse balance.

## Method and reproduction

The [occupancy run](crossover.csv) samples 5% through 100% in five-point
steps rounded to whole slices, plus 1, 2, 4 and 8 occupied slices. Remove
duplicates and zero. Spread the settled counters across the window. Measure
256 reservations in the newest slice, settlements and individual lease
expirations per round. Twenty-second slices keep the counters live during
ten-second leases. For rotation and conversion, start each operation with
an independent copy, expire the oldest slice and admit a new one. The
storage column identifies the **starting** layout for conversion. Both
arms use the production accounting code with the output format forced.
Compare seed sizes for individual balances. The rotation and conversion
memory totals include accumulated copies.

Both probes use a warmup and five measured rounds with varying layout order.
Each CSV value is the median of the five round statistics. Tail estimates
are sensitive to individual samples. These are single-client TCP loopback
measurements on arm64 macOS with Redis 8.12.2 and persistence disabled.
Use an isolated Redis instance and set `CALCUGATOR_TEST_REDIS_URL` first.

```sh
for probe in crossover thresholds; do
  cargo test --release --locked -p calcugator --all-features --test serialization \
    -- --ignored --exact "sliding::$probe" --nocapture --test-threads=1 > "/tmp/$probe.log"
  python3 bench/serialization.py < "/tmp/$probe.log" > "/tmp/$probe.csv"
done
```
