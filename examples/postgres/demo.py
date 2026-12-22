# /// script
# requires-python = ">=3.12"
# dependencies = ["psycopg[binary]>=3.2,<4"]
# ///
"""Exercise Calcugator's PostgreSQL store from Python in a disposable schema."""

import os

from local import isolated
from pgquota import Store


def demo(db):
    store = Store(db, {"credits": {"allowance": 10}, "slot": {"concurrent": 1}})
    request = store.request({"credits": 5, "slot": 1}, ttl_ms=30_000)
    result = store.reserve(request)
    if not isinstance(result, dict) or result.get("open_ms", 0) <= 0:
        raise RuntimeError(f"Reservation failed: {result}")
    # Simulated work used three credits. Only retry the report after a lost reply.
    for _ in range(2):
        result = store.settle(request, {"credits": 3, "slot": 0})
        if result != "settled":
            raise RuntimeError(f"Settlement failed: {result}")
    balances = store.report(["credits", "slot"])["payers"]
    if balances["credits"]["free"] != 7 or balances["slot"]["free"] != 1:
        raise RuntimeError(f"Unexpected balances: {balances}")
    print(
        "Settled twice with the same ID. Charged 3 credits once and released the slot."
    )


if __name__ == "__main__":
    with isolated(os.environ["DATABASE_URL"]) as connection:
        demo(connection)
