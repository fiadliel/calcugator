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


if __name__ == "__main__":
    exchange(sys.argv[1], int(sys.argv[2]))
