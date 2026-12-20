"""Run the same store contract as tests/conformance.rs."""

import json
import os
import secrets
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from typing import Any

import pytest
from redis import Redis

from quota import ROOT, Plan, Request, Store

SUITE = json.loads((ROOT / "spec/conformance.json").read_text(encoding="utf-8"))
VECTOR = json.loads((ROOT / "spec/redis-reservation.json").read_text(encoding="utf-8"))


@pytest.fixture
def client() -> Iterator[Redis]:
    with Redis.from_url(
        os.environ["CALCUGATOR_TEST_REDIS_URL"], decode_responses=True
    ) as connection:
        yield connection


def race(store: Store, first: Request, second: Request) -> list:
    gate = Barrier(2, timeout=5)

    def compete(request: Request):
        gate.wait()
        return store.reserve(request)

    with ThreadPoolExecutor(max_workers=2) as workers:
        return sorted(
            workers.map(compete, [first, second]), key=lambda r: "open_ms" not in r
        )


@pytest.mark.parametrize("case", SUITE["scenarios"], ids=lambda case: case["name"])
def test_scenario(client: Redis, case: dict[str, Any]) -> None:
    assert SUITE["contract"] == "1.0"
    namespace = f"python_{secrets.token_hex(16)}"
    store = Store(client, namespace, case["payers"])
    plans = {name: Plan(**plan) for name, plan in case.get("plans", {}).items()}
    epoch = SUITE["epoch_ms"]
    requests = {
        name: store.request(
            terms["amounts"],
            terms["ttl_ms"],
            nonce=terms["nonce"],
            issued_ms=epoch + terms.get("issued_ms", 0),
            plans={k: plans[p] for k, p in terms.get("plans", {}).items()},
        )
        for name, terms in case["requests"].items()
    }

    def set_clock(now: int) -> None:
        # Only this disposable namespace gets a synthetic clock.
        client.set(f"calcugator:{{{namespace}}}:v1:clock", now)
        assert store.time() == now

    now = epoch
    set_clock(now)
    for step, (operation, expected) in enumerate(case["steps"], 1):
        ((op, args),) = operation.items()
        match op:
            case "advance":
                now += args
                set_clock(now)
                actual = "advanced"
            case "reserve":
                actual = store.reserve(requests[args])
            case "settle":
                actual = store.settle(requests[args[0]], args[1])
            case "race":
                actual = race(store, requests[args[0]], requests[args[1]])
            case "report":
                try:
                    actual = store.report(args)
                except ValueError:
                    actual = "invalid_bucket"
            case "usage":
                actual = store.usage(args)
            case "sweep":
                store.sweep(args)
                actual = "swept"
            case "publish":
                actual = store.publish(args[0], plans[args[1]])
            case "create" | "close" | "retire":
                actual = store.grant(op, args)
            case _:
                pytest.fail(f"Unknown operation {op}")
        assert actual == expected, f"step {step}: {operation}"


def test_wire_vector(client: Redis) -> None:
    namespace = f"wire_{secrets.token_hex(16)}"
    store = Store(
        client, namespace, {"payer:7": {"concurrent": 1}, "payer:0": {"allowance": 4}}
    )
    request = store.request({"payer:7": 1, "payer:0": 2}, 30_000, nonce=42)
    assert store.keys == [
        f"calcugator:{{{namespace}}}:v1:{suffix}" for suffix in VECTOR["keys"]
    ]
    issued = request.issued_ms
    args = [
        s.replace("{issued20}", f"{issued:020d}").replace("{issued}", str(issued))
        for s in VECTOR["reserve"]
    ]
    assert ["reserve", *request.arguments(), "", "60000"] == args
    assert store.script(keys=store.keys, args=args) == VECTOR["reply"]
    assert store.settle(request, {"payer:7": 1, "payer:0": 1}) == "settled"
    args[0], args[5] = "settle", VECTOR["report"]
    assert store.script(keys=store.keys, args=args) == ["settled", 0, 0]


def test_local_validation(client: Redis) -> None:
    store = Store(client, f"limits_{secrets.token_hex(16)}", {"é": {"allowance": 5}})
    with pytest.raises(ValueError):
        store.request({"é": -1}, 100)
    with pytest.raises(ValueError):
        store.request({"é": 2**32}, 100)
    with pytest.raises(ValueError):
        Store(client, "bad:name", {})
    with pytest.raises(ValueError):
        Store(
            client,
            "invalid",
            {"x": {"sliding": {"capacity": 2, "period_secs": 1, "slices": 3}}},
        )
    request = store.request(
        {"é": 2}, 100, plans={"é": Plan(2**64 - 1, {"allowance": 5}, "fixed")}
    )
    assert (
        request.payload
        == '[["é",5,0,2,"allowance",0,0,"18446744073709551615","fixed"]]'
    )
