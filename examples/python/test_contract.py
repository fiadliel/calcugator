"""Run the same store contract as tests/conformance.rs."""

import json
import os
import secrets
from collections import Counter
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from threading import Barrier
from typing import Any

import pytest
from redis import Redis

from calendar_windows import Calendar, calendar_window
from quota import ROOT, Plan, Request, Store
from telemetry import OpenTelemetryMetrics, Telemetry

SUITE = json.loads((ROOT / "spec/conformance.json").read_text(encoding="utf-8"))
GRANTS = json.loads((ROOT / "spec/grant-finalization.json").read_text(encoding="utf-8"))
RENEWALS = json.loads((ROOT / "spec/lease-renewal.json").read_text(encoding="utf-8"))
OVERAGES = json.loads((ROOT / "spec/overage.json").read_text(encoding="utf-8"))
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


@pytest.mark.parametrize(
    "case",
    SUITE["scenarios"] + GRANTS + RENEWALS + OVERAGES,
    ids=lambda case: case["name"],
)
def test_scenario(client: Redis, case: dict[str, Any]) -> None:
    assert SUITE["contract"] == "1.0"
    namespace = f"python_{secrets.token_hex(16)}"
    telemetry = Telemetry(128)
    store = Store(client, namespace, case["payers"], telemetry=telemetry)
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
            case "renew":
                actual = store.renew(requests[args[0]], args[1])
            case "settle":
                actual = store.settle(requests[args[0]], args[1])
            case "settle_actual":
                actual = store.settle_actual(requests[args[0]], args[1])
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
            case "finalize":
                actual = store.finalize_grant(args)
            case "create" | "close" | "retire":
                actual = store.grant(op, args)
            case _:
                pytest.fail(f"Unknown operation {op}")
        assert actual == expected, f"step {step}: {operation}"

    if "telemetry" in case:
        counts: Counter[str] = Counter()
        for event in telemetry.drain():
            label = event.name
            if label == "attempt":
                if event.operation not in {"reserve", "renew", "settle", "sweep"}:
                    continue
                assert event.elapsed_ns is not None
                label = f"attempt.{event.operation}"
            elif label == "denied":
                label = f"denied.{event.reason}.{event.policy}"
            counts[label] += event.count
        assert dict(counts) == case["telemetry"]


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


def test_slow_consumer_and_failed_export(client: Redis) -> None:
    from unittest.mock import Mock

    telemetry = Telemetry(1)
    name = "private-tenant"
    store = Store(
        client,
        f"pressure_{secrets.token_hex(16)}",
        {name: {"allowance": 5}},
        telemetry=telemetry,
    )
    request = store.request({name: 5}, 30000)
    assert "open_ms" in store.reserve(request)
    assert telemetry.dropped > 0
    event = next(telemetry.drain())
    assert name not in repr(event)
    meter = Mock()
    metrics = OpenTelemetryMetrics(meter)
    metrics.record(event)
    meter.create_histogram.return_value.record.assert_called_once()
    meter.create_counter.return_value.add.side_effect = RuntimeError("offline")
    with pytest.raises(RuntimeError, match="offline"):
        metrics.record(event)
    assert store.settle(request, {name: 1}) == "settled"
    assert store.usage(name) == {"capacity": 5, "spent": 1, "held": 0, "free": 4}


def test_backend_failure_preserves_exception(client: Redis) -> None:
    from unittest.mock import Mock

    from redis.exceptions import ConnectionError as RedisConnectionError

    telemetry = Telemetry(8)
    store = Store(client, f"error_{secrets.token_hex(16)}", {}, telemetry=telemetry)
    store.script = Mock(side_effect=RedisConnectionError("private details"))
    with pytest.raises(RedisConnectionError, match="private details"):
        store.time()
    events = list(telemetry.drain())
    assert "private details" not in repr(events)
    assert any(
        e.name == "backend_failure" and e.reason == "unavailable" for e in events
    )


def test_sweep_backlog(client: Redis) -> None:
    namespace = f"backlog_{secrets.token_hex(16)}"
    store = Store(client, namespace, {"slot": {"concurrent": 1}})
    epoch = SUITE["epoch_ms"]
    clock = f"calcugator:{{{namespace}}}:v1:clock"
    client.set(clock, epoch)
    request = store.request({"slot": 1}, 1000)
    assert store.reserve(request) == {"open_ms": 1000}
    assert store.sweep_backlog()["oldest_lease_lag_ms"] is None
    client.set(clock, epoch + 1500)
    assert store.sweep_backlog() == {
        "as_of_ms": epoch + 1500,
        "expired_leases": 1,
        "oldest_lease_lag_ms": 500,
        "cleanup_due": 0,
        "oldest_cleanup_lag_ms": None,
    }
    assert store.sweep(1) == 1
    assert store.sweep_backlog()["cleanup_due"] == 0
    client.set(clock, epoch + 60_000)
    assert store.sweep_backlog()["oldest_cleanup_lag_ms"] == 0
    assert store.sweep(1) == 1
    assert store.sweep_backlog()["oldest_cleanup_lag_ms"] is None


def test_calendar_vectors() -> None:
    for day, period, zone, pid, start, end in json.loads(
        (ROOT / "spec/calendar.json").read_text()
    ):
        assert calendar_window(date.fromisoformat(day), period, zone) == (
            pid,
            start,
            end,
        )


def test_calendar_windows() -> None:
    zone = "Europe/Copenhagen"
    for day, hours in [(date(2026, 3, 29), 23), (date(2026, 10, 25), 25)]:
        _, start, end = calendar_window(day, "day", zone)
        assert end - start == hours * 3600
    assert calendar_window(date(2024, 12, 30), "week", zone)[0] == 202501
    assert calendar_window(date(2024, 2, 29), "month", zone)[0] == 202402
    assert calendar_window(date(2024, 2, 29), "year", zone)[0] == 2024
    with pytest.raises(ValueError, match="Skipped"):
        calendar_window(date(2011, 12, 30), "day", "Pacific/Apia")


def test_scheduled(client: Redis) -> None:
    namespace = f"python_{secrets.token_hex(16)}"
    store = Store(
        client, namespace, {"tenant": {"scheduled": {"capacity": 1, "schedule": 42}}}
    )
    clock = f"calcugator:{{{namespace}}}:v1:clock"
    start = store.time() // 1000 + 60
    client.set(clock, start * 1000)
    first = store.request({"tenant": 1}, 30000)
    assert store.reserve(first) == "schedule_unavailable"

    def publish(pid: int, begin: int, end: int) -> str:
        return store.publish_schedule(
            42,
            period_id=pid,
            period="day",
            timezone="Europe/Copenhagen",
            tzdb_version="example",
            starts_at=begin,
            ends_at=end,
        )

    assert publish(20260328, start - 86400, start + 5) == "published"
    assert "open_ms" in store.reserve(first)
    assert publish(20260328, start - 86400, start + 3605) == "published"
    current = store.schedule(42)
    assert current and current["ends_at"] == start + 5
    client.set(clock, (start + 5) * 1000)
    assert publish(20260329, start + 3605, start + 86405) == "published"
    assert "open_ms" in store.reserve(store.request({"tenant": 1}, 30000))
    assert store.settle(first, {"tenant": 0}) == "settled"
    assert store.usage("tenant") == {"capacity": 1, "spent": 0, "held": 1, "free": 0}


def test_calendar_on_demand(client: Redis) -> None:
    namespace = f"autocal_{secrets.token_hex(16)}"
    calendar = Calendar("day", "UTC", "test")
    store = Store(
        client,
        namespace,
        {"tenant": {"scheduled": {"capacity": 1, "schedule": 42}}},
        calendars={42: calendar},
    )
    clock = f"calcugator:{{{namespace}}}:v1:clock"
    _, _, end = calendar.proposal(store.time() // 1000 + 300, None)
    client.set(clock, (end - 1) * 1000)
    first = store.request({"tenant": 1}, 30000)
    assert store.reserve(first) == {"open_ms": 30000}
    current = store.schedule(42)
    assert current and current["ends_at"] == end
    client.set(clock, end * 1000)
    assert store.reserve(first) == {"open_ms": 29000}
    assert store.schedule(42) == current
    assert store.reserve(store.request({"tenant": 1}, 30000)) == {"open_ms": 30000}
    new = store.schedule(42)
    assert new and new["starts_at"] == end
    assert store.settle(first, {"tenant": 0}) == "settled"
    assert store.usage("tenant") == {"capacity": 1, "spent": 0, "held": 1, "free": 0}
