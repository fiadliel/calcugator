"""Simulate one metered call using a disposable namespace."""

import os
import secrets
from time import monotonic_ns

from redis import Redis

from quota import Store


def main() -> None:
    with Redis.from_url(
        os.environ["CALCUGATOR_TEST_REDIS_URL"], decode_responses=True
    ) as client:
        store = Store(
            client,
            f"demo_{secrets.token_hex(16)}",
            {"tenant": {"allowance": 10}, "provider": {"concurrent": 1}},
        )
        request = store.request({"tenant": 5, "provider": 1}, ttl_ms=30_000)
        start = monotonic_ns()
        match store.reserve(request):
            case {"open_ms": remaining} if isinstance(remaining, int):
                if monotonic_ns() - start >= (remaining - 100) * 1_000_000:
                    raise RuntimeError("Too late to dispatch")
            case denial:
                raise RuntimeError(f"Reservation failed: {denial}")
        print("Before settlement:", store.usage("tenant"))
        # The simulated provider enforces the five-credit cap and reports three.
        outcome = store.settle(request, {"tenant": 3, "provider": 1})
        if outcome != "settled":
            raise RuntimeError(f"Settlement failed: {outcome}")
        report = store.report(["tenant", "provider"])
        print("After settlement:", report["payers"]["tenant"])
        print("Provider:", report["payers"]["provider"])


if __name__ == "__main__":
    main()
