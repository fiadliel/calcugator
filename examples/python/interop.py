"""Second half of the Rust integration test in tests/python.rs."""

import os
import sys

from redis import Redis

from quota import Store


def exchange(namespace: str, issued_ms: int) -> None:
    with Redis.from_url(
        os.environ["CALCUGATOR_TEST_REDIS_URL"], decode_responses=True
    ) as client:
        store = Store(
            client,
            namespace,
            {"tenant:ø": {"allowance": 10}, "provider": {"concurrent": 1}},
        )
        amounts = {"tenant:ø": 5, "provider": 1}
        rust = store.request(amounts, 30_000, issued_ms=issued_ms, nonce=2**128 - 1)
        if store.usage("provider") != {"capacity": 1, "spent": 0, "held": 1, "free": 0}:
            raise RuntimeError("Missing Rust hold")
        if "open_ms" not in store.reserve(rust):
            raise RuntimeError("Could not replay Rust reservation")
        if "open_ms" not in store.renew(rust, 90_000):
            raise RuntimeError("Could not renew Rust reservation")
        if store.settle(rust, {"tenant:ø": 3, "provider": 1}) != "settled":
            raise RuntimeError("Could not settle Rust reservation")
        # Discard the result. Rust will resolve the same report by replay.
        extra = store.request({"tenant:ø": 1}, 30_000, issued_ms=issued_ms, nonce=43)
        if "open_ms" not in store.reserve(extra):
            raise RuntimeError("Could not reserve the estimated cost")
        store.settle_actual(extra, {"tenant:ø": 2})
        python = store.request(amounts, 30_000, issued_ms=issued_ms, nonce=42)
        if "open_ms" not in store.reserve(python):
            raise RuntimeError("Could not create Python reservation")
        if "open_ms" not in store.renew(python, 90_000):
            raise RuntimeError("Could not renew Python reservation")


def calendar_exchange(namespace: str, issued_ms: int, phase: str, offset: int) -> None:
    # Simulate different timezone rules without relying on the host's tzdb.
    boundary = issued_ms // 1000 + 1
    midnight = boundary + offset
    with Redis.from_url(
        os.environ["CALCUGATOR_TEST_REDIS_URL"], decode_responses=True
    ) as client:
        store = Store(
            client,
            namespace,
            {"calendar": {"scheduled": {"capacity": 1, "schedule": 42}}},
        )
        amounts = {"calendar": 1}
        old = store.request(amounts, 30_000, issued_ms=issued_ms, nonce=1)
        active = store.request(amounts, 30_000, issued_ms=boundary * 1000, nonce=2)

        def publish(day: int) -> str:
            start = midnight + (day - 2) * 86400
            return store.publish_schedule(
                42,
                period_id=day,
                period="day",
                timezone="Europe/Copenhagen",
                tzdb_version="python",
                starts_at=start,
                ends_at=start + 86400,
            )

        if phase == "before":
            assert publish(1) == "published"
            assert publish(2) == "invalid_bucket"
            assert store.reserve(old) == {"open_ms": 30000}
            assert store.reserve(store.request(amounts, 30000, nonce=3)) == {
                "denied": "retry_after",
                "payer": "calendar",
                "seconds": 1,
            }
            assert (
                store.report(["calendar"])["payers"]["calendar"]["reset_at_ms"]
                == boundary * 1000
            )
        elif phase == "rollover":
            assert publish(1) == "schedule_unavailable"
            assert store.reserve(active) == "schedule_unavailable"
            assert publish(2) == "published"
            assert store.reserve(active) == {"open_ms": 30000}
            assert store.reserve(old) == {"open_ms": 29000}
            assert store.settle(old, {"calendar": 0}) == "settled"
        elif phase == "after":
            assert publish(1) == "revision_conflict"
            assert store.reserve(active) == "settled"
            assert store.usage("calendar") == {
                "capacity": 1,
                "spent": 1,
                "held": 0,
                "free": 0,
            }
            assert (
                store.report(["calendar"])["payers"]["calendar"]["reset_at_ms"]
                == (midnight + 86400) * 1000
            )
        else:
            raise ValueError(phase)


if __name__ == "__main__":
    if len(sys.argv) == 3:
        exchange(sys.argv[1], int(sys.argv[2]))
    else:
        calendar_exchange(sys.argv[1], int(sys.argv[2]), sys.argv[3], int(sys.argv[4]))
