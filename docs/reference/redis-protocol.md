# Redis protocol for other languages

This binding implements the [quota store contract 1.0](contract.md).
Use the [conformance suite](../development/conformance.md) to check
accounting behavior and the [wire example](#check-interoperability) to
check Redis encoding.

See the [Python example](../../examples/python/README.md) for a runnable
implementation and a cross-language replay test.

A trusted worker in any language can share a Calcugator namespace by
running the [Lua script](../../src/leases.lua) on the same Redis primary.
Use the same script revision across clients. This experimental protocol
has no version negotiation. The `v1` key prefix identifies the storage
layout and doesn't guarantee compatibility across releases.

Agree on payer names, ordering, default policies, meter indices and units
before sharing a namespace. Validate requests in the client. The script
assumes trusted inputs and doesn't enforce every limit. Give untrusted
callers an application API that checks their identity and limits.
Follow the [Redis deployment requirements](quota.md#redis-requirements).

## Sliding bucket storage

Use one script revision across all clients and sweepers. Treat raw Redis
values as opaque data. Storage compatibility across revisions is unsupported.

Only sliding balances in the `buckets` hash may be binary. Sparse balances
use JSON triples of absolute expiry, total debit and held units. When at
least one sixth of the configured slices are occupied, the script writes a MessagePack
map with adjacent total and held units in a circular array. A write with
occupancy at or below one twelfth converts it back to JSON. Empty buckets
are deleted. See the [occupancy measurements](../../bench/crossover.md).

## Script invocation

Use Redis `EVAL` with the script source, key count `8`, eight keys, then
seven arguments. You can also use `EVALSHA` with the same keys and arguments.
For namespace `demo`, the keys in order are

```text
calcugator:{demo}:v1:buckets
calcugator:{demo}:v1:records
calcugator:{demo}:v1:deadlines
calcugator:{demo}:v1:clock
calcugator:{demo}:v1:cleanup
calcugator:{demo}:v1:configs
calcugator:{demo}:v1:refs
calcugator:{demo}:v1:schedules
```

Send strings in all seven argument positions. A dash in the table means
an empty string. Argument 7 is always `60000`, the replay window in
milliseconds. Except for `read_schedule`, `usage`, `report` and `backlog`, the reply is an array of a string code and two integers
`[code, value, index]`. Both integers default to zero.

| 1. Operation | 2 | 3 | 4 | 5 | 6 | Success code and value |
| --- | --- | --- | --- | --- | --- | --- |
| `time` | – | – | – | – | – | `time`, store Unix milliseconds |
| `reserve` | ID | issued ms | TTL ms | rows | – or `sample` | `open`, remaining milliseconds |
| `renew` | ID | issued ms | original TTL ms | original rows | target lifetime ms | `open`, remaining milliseconds |
| `settle_actual` | ID | issued ms | TTL ms | original rows | actual usage | `settled` |
| `settle` | ID | issued ms | TTL ms | original rows | usage | `settled` |
| `available` | – | – | – | default row | – | `available`, free units |
| `report` | – | – | – | default rows | – | [Multi-payer report](#multi-payer-report) |
| `usage` | – | – | – | default row | – | [Live usage](#live-usage) |
| `schedule` | schedule ID | – | – | calendar row | – | `published` |
| `read_schedule` | schedule ID | – | – | – | – | `schedule`, calendar JSON or empty string, zero |
| `publish` | – | – | – | plan row | default row | `published` |
| `create_grant` | – | – | – | default row | – | `active` |
| `close_allowance` | – | – | – | default row | – | `closed` |
| `finalize_grant` | – | – | – | default row | – | `["balance", spent, held]` |
| `retire_allowance` | – | – | – | default row | – | `retired` or `pending` |
| `backlog` | – | – | – | – | – | [Cleanup backlog](#cleanup-backlog) |
| `sweep` | batch size | – | – | – | – | `swept`, records processed |

For [grant finalization](contract.md#optional-grant-finalization), the
third integer counts held units. Zero means the total is final. Map
`closed` to `allowance_closed` and `incompatible` to `invalid_bucket`.
Upgrade all script callers, including sweepers, before using this operation.
Older scripts can delete a retained grant when its last receipt expires.

Use batches of 1 to 256. Schedule sweeps independently of workers. If
retirement returns `pending`, sweep and retry later. Administration can
return `incompatible` for invalid transitions, `revision` for conflicting
plans or `closed` for a blocked grant or allowance. See
[plan changes](quota.md#tenant-plan-changes) and [grant rules](quota.md#session-grants).

## Calendar publication

Upgrade all callers including sweepers before using scheduled buckets.
Send the schedule ID in canonical unsigned decimal. The payload is one JSON
array `[period_id, period, timezone, tzdb_version, starts_at, ends_at, tolerance_secs]`.
The first and last values are unsigned 32-bit integers. The three labels are
nonempty strings. Both times are UTC Unix seconds. See [calendar quotas](quota.md#calendar-quotas)
for rollover and validation. Read back the stored row to see which proposal won.
The script returns `revision` for an older ID and `incompatible` for invalid
geometry or early rollover. `schedule_unavailable` means a repeat of an expired
period or a reservation outside coverage. For a reservation, the second
reply field contains the store Unix second and the third is the one-based
index of the first uncovered payer. On-demand publishers use that instant
to resolve the period before resubmitting the same request. Reads show
uncovered payers as blocked.

## Cleanup backlog

Send `backlog` with empty arguments 2 through 6. The reply is
`["backlog", as_of_ms, [expired_leases, lease_lag_ms, cleanup_due, cleanup_lag_ms]]`.
The two pairs count due members in `deadlines` and `cleanup`, respectively.
Each lag is the number of milliseconds since the earliest due score.
When the count is zero the wire lag is zero and clients return no lag.
A positive count with zero lag means the earliest member is due now.

The script uses `ZCOUNT` and a bounded `ZRANGEBYSCORE` on each nonempty
due set. Only the namespace clock advances. The optional `observe`
argument leaves the reply unchanged. This operation is separate from
`sweep` so dashboards can check a stalled driver without processing work.

## Optional clock samples

Send `sample` in argument 6 of `reserve` to receive the Redis admission
time in milliseconds in the third field of a new `open` or `reserved` reply.
An open replay returns zero there. Denials retain their payer index.
This flag affects only the reply. The original ID remains authoritative.

A caller can reuse this timestamp for the next ID with a new nonce.
Rust limits reuse to less than one second from the start of the call.
Read `time` on a cold start or when the sample ages out. Never replace
the ID of an ambiguous request. Without `sample`, the examples below
apply unchanged.

## Optional telemetry replies

To distinguish commits from replays, append the literal string `observe`
as argument 8. Keep the first seven arguments unchanged. The flag affects
only the reply. It doesn't enter the receipt or change replay identity.

| Operation | First successful change with `observe` |
| --- | --- |
| `reserve` | `["reserved", remaining_ms, 0]` |
| `settle`, `settle_actual` | `["committed", refunded_payers, 0]` |
| `sweep` | `["swept", records_processed, expired_leases]` |

Replays return the original protocol's `open`, `settled` or `expired`
codes. A client seeing `open` after losing a reply observes a successful
attempt but cannot claim a new debit. See [event fields](telemetry.md#event-fields).

## Multi-payer report

Send a nonempty array of unique default rows with zero debits. Validate
the keys before calling the script. Expect `["report", as_of_ms, rows]`
with one row per input in the same order. Reject incomplete replies.

```text
[kind, capacity, spent, held, revision, rate, reset_ms, expiry_ms]
```

For `balance`, revision is a padded decimal string or empty for a static
policy. Rate is the token refill per second or -1 for other policies.
Both timestamps use zero for absent values. The row
`["blocked",0,0,0,"",-1,0,0]` represents a closed or missing budget.
Compute free units and state using the [contract](contract.md#live-reports).
Like other calls, the script updates the namespace clock on the primary.
It doesn't modify payer balances or receipts.

## Live usage

The `usage` operation returns four elements in one atomic read. See
[live quota usage](quota.md#live-quota-usage) for policy and cleanup rules.

| Reply | Free units |
| --- | --- |
| `["balance", capacity, spent, held]` | `max(0, capacity - spent - held)` |
| `["blocked", 0, 0, 0]` | Zero. The payer is closed or the grant is missing. |

## Payer rows

Reject empty payer sets in the binding before reservation, renewal or
either settlement operation. Return `invalid_bucket`. Send a UTF-8 JSON array of
arrays, even for one payer. Use compact JSON
without spaces or optional escapes. For Python's JSON encoder, use
`ensure_ascii=False` and `separators=(",", ":")`. Preserve the exact bytes
for retries. Rust uses the payer type's `Ord` order, which can differ from
lexical order of encoded names. Reject duplicate names.

```json
[["payer:0",4,0,2,"allowance",0,0,"",""],["payer:7",1,0,1,"concurrent",0,0,"",""]]
```

Each row contains, in order, the unique name string, capacity, refill rate,
maximum debit, policy string, two policy parameters, revision string and
charge string. Use unsigned decimal JSON integers for numeric fields.
Capacity, rate, debit, periods in seconds and offsets fit in 32 bits.
Only `token` uses a nonzero refill rate, measured in units per second.

| Policy | Parameter 1 | Parameter 2 |
| --- | --- | --- |
| `allowance`, `concurrent`, `token` | 0 | 0 |
| `grant` | Exclusive creation deadline in Unix ms, at most 99999999999999 | 0 |
| `scheduled` | Shared unsigned 32-bit schedule ID | 0 |
| `window` | Positive period in seconds | Offset in seconds |
| `sliding` | Positive period in seconds | 1 to 256 slices of equal whole milliseconds |

Default rows have empty revision and charge strings. Published plans use
the unsigned 64-bit revision padded to 20 decimal digits and either
`"fixed"` or a zero-based meter index as a decimal string. Use the expected
plan for every published payer on reserve. For single-row administrative
and inspection calls set the debit to zero.

## Reservation ownership and replay

1. Read `time` or use a [recent sample](#optional-clock-samples). Generate a unique unsigned 128-bit nonce. Join the issue
   time padded to 20 decimal digits and nonce padded to 39 decimal digits
   with a colon. Send issue time and TTL separately as unpadded decimal
   strings. TTL ranges from 1 to 4294967295 ms.
2. Reserve within 60000 ms of issuance. Only one worker owns the ID.
   On a lost reply repeat the identical call. Only `open` permits dispatch.
   Count remaining time from the monotonic start of that attempt and
   leave a dispatch margin (100 ms in Rust). Never dispatch twice on replay.
3. Enforce [resource limits](quota.md#reservation-lifecycle) locally.
   Settle with a compact JSON array of final **payer** units in row order,
   including zeros. Each amount must be between zero and its debit. Report
   the maximum for fixed charges and count unfinished calls at their maxima.
   For the example rows, one credit used and one fixed slot give `[1,1]`.
4. Retry a lost settlement reply with identical arguments, including the
   original payload and report bytes. Receipts expire at the later of
   issuance plus 60000 ms and the lease deadline. Keep provider retries
   separate from accounting retries.

## Renew a lease

Send the original reserve arguments with argument 1 set to `renew` and
argument 6 set to the target total lifetime in decimal milliseconds.
Validate the [lifetime limits](contract.md#optional-lease-renewal) in the
binding. A retry uses identical arguments. The script updates the record
and expiry queue atomically. Use a script revision that supports renewal
on every caller before sending this operation.

## Report an overage

For [overage settlement](overage.md), use `settle_actual` and the same
compact ordered usage array. Validate each amount as an unsigned 32-bit
integer. The script checks payer limits. Use the same operation and report
bytes on retry. Deploy the same script revision across the namespace first.

## Other reservation replies

For denials, `index` identifies the decisive payer starting at 1. A denial
creates no receipt. Zero means no payer applies.

| Code | Meaning |
| --- | --- |
| `quota` | Wait for capacity if value is zero. Otherwise value estimates the delay in **seconds**. |
| `capacity`, `depleted` | Reduce the request or obtain more quota, respectively. |
| `revision`, `closed` | Refresh the plan or stop using the key, respectively. |
| `settled`, `expired` | Terminal outcome. Expiry retains the maximum debit. |
| `balance_overflow` | The report would exceed 8,589,934,590 spent plus held units on one payer. The lease remains open. |
| `invalid` | Correct the usage report while the lease is open. |
| `conflict` | The replay changed the payload, TTL, settlement method or accepted report. |
| `invalid_duration` | Renewal lifetime is outside the supported range. |
| `unknown` | Renewal or settlement has no matching receipt within the first-use window. |
| `stale` | The ID is outside its valid time range. |

Stop work on an unknown reply, script error or unresolved transport failure.
A missing reply can hide a successful debit.

## Check interoperability

Use the [JSON test vector](../../spec/redis-reservation.json) in a fresh
namespace. Prefix each key suffix as shown above. Replace `{issued}` with
the result of `time` and `{issued20}` with the same number padded to 20
digits. Use nonce 42 only in this isolated test.

1. Send the `reserve` array as the seven arguments. Expect the exact
   `reply` array. Replaying it returns `open` with at most 30000 ms left.
2. Inspect `payer:0` with `usage`. Expect `["balance",4,0,2]`.
3. Before expiry, change argument 1 to `settle` and argument 6 to the
   `report` string. Expect `["settled",0,0]` on both delivery and replay.
4. Check for `["balance",4,1,0]` on `payer:0` and one free slot on `payer:7`.

The [Redis test source](../../tests/redis.rs) runs this exchange across
raw script calls and the Rust store in `protocol_reservation_and_live_usage`.
