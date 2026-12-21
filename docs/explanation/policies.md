# How quota policies shape traffic

A limit of 100 requests per minute can allow very different bursts.
The difference comes from when the budget becomes available again.

## A boundary or a moving interval

With a fixed window aligned to the minute, a client can use 100 requests
at 12:00:59 and another 100 at 12:01:00. Both minutes meet the limit.
This behavior fits a quota that customers expect to reset at a specific
time, such as midnight UTC.

A sliding window keeps the first burst in the count after the minute
changes. With exact timestamps, each request stops counting when it
reaches 60 seconds of age. Grouping requests into time slices reduces
the number of timestamps the store tracks, at the cost of precision.
[Sliding window precision](../reference/quota.md#sliding-windows) describes
the tradeoff for each backend.

## A burst followed by gradual recovery

A token bucket separates burst size from refill rate. A full bucket with
capacity 100 and a refill rate of 2 per second can admit 100 requests
immediately. If those requests settle at full cost, the next whole second
restores 2 units. This policy suits a service that can absorb a short
burst and needs time to recover.

## A limit on work in progress

A rate limit alone can't bound concurrency. If calls arrive once a second
and each takes a minute, about 60 calls can overlap. A concurrency bucket
with 10 slots caps the number of simultaneous reservations at 10 when
each reserves one slot. Fast calls release slots sooner.

Credit allowances and session grants answer a different question. They
bound total spending even if requests arrive slowly and never overlap.
A grant also has an explicit creation deadline and can be retired after
the session ends.

One request can combine these policies. For example, an agent can spend
session credits, draw from a per-minute quota, and occupy a provider
slot in [one reservation](../how-to/reserve.md). The
[bucket policy reference](../reference/quota.md#bucket-policies) lists the
fields and reset rules for each policy.
