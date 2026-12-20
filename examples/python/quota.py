"""Experimental synchronous binding to Calcugator's Redis store contract 1.0."""

import json
import re
import secrets
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from redis import Redis

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = (ROOT / "src/leases.lua").read_text(encoding="utf-8")
SUFFIXES = ("buckets", "records", "deadlines", "clock", "cleanup", "configs", "refs")
MAX_UNITS = 2**32 - 1
type Rule = dict[str, int | dict[str, int]]
type Result = str | dict[str, str | int]


def compact(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False)


def unsigned(value: int, maximum: int = MAX_UNITS, minimum: int = 0) -> int:
    if type(value) is not int or not minimum <= value <= maximum:
        raise ValueError(f"Expected an integer in [{minimum}, {maximum}]")
    return value


@dataclass(frozen=True, slots=True)
class Plan:
    revision: int
    policy: Rule
    charge: int | str = 0


def row(
    name: str, rule: Rule, amount: int, plan: Plan | None = None
) -> list[str | int]:
    revision = charge = ""
    if plan is not None:
        rule = plan.policy
        revision = f"{unsigned(plan.revision, 2**64 - 1):020d}"
        if plan.charge == "fixed":
            charge = "fixed"
        elif isinstance(plan.charge, int):
            charge = str(unsigned(plan.charge))
        else:
            raise ValueError("Expected fixed or a meter index")
    ((kind, fields),) = rule.items()
    rate = period = offset = 0
    if isinstance(fields, int) and kind in ("allowance", "concurrent"):
        capacity = fields
    elif isinstance(fields, dict):
        capacity = fields["capacity"]
        match kind:
            case "token":
                rate = unsigned(fields["refill_per_sec"])
            case "grant":
                period = unsigned(fields["create_before_ms"], 99_999_999_999_999)
            case "window" | "sliding":
                period = unsigned(fields["period_secs"], minimum=1)
                if kind == "window":
                    offset = unsigned(fields["offset_secs"])
                else:
                    offset = unsigned(fields["slices"], 256, 1)
                    if period * 1000 % offset:
                        raise ValueError("Slices must span whole milliseconds")
            case _:
                raise ValueError(f"Unsupported policy {kind}")
    else:
        raise ValueError(f"Invalid policy {kind}")
    return [
        name,
        unsigned(capacity),
        rate,
        unsigned(amount),
        kind,
        period,
        offset,
        revision,
        charge,
    ]


@dataclass(frozen=True, slots=True)
class Request:
    """Keep these bytes and the original ID across reserve and settle retries."""

    issued_ms: int
    nonce: int
    ttl_ms: int
    maxima: tuple[tuple[str, int], ...]
    payload: str

    def arguments(self) -> tuple[str, str, str, str]:
        return (
            f"{self.issued_ms:020d}:{self.nonce:039d}",
            str(self.issued_ms),
            str(self.ttl_ms),
            self.payload,
        )


class Store:
    def __init__(self, client: Redis, namespace: str, payers: Mapping[str, Rule]):
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", namespace):
            raise ValueError("Invalid namespace")
        self.keys = [f"calcugator:{{{namespace}}}:v1:{suffix}" for suffix in SUFFIXES]
        self.script = client.register_script(SCRIPT)
        self.defaults = {name: row(name, rule, 0) for name, rule in payers.items()}

    def _call(
        self,
        op: str,
        identity: str = "",
        issued: str = "",
        ttl: str = "",
        payload: str = "",
        report: str = "",
    ) -> list[Any]:
        args = [op, identity, issued, ttl, payload, report, "60000"]
        reply = self.script(keys=self.keys, args=args)
        if (
            not isinstance(reply, list)
            or len(reply) != (4 if op == "usage" else 3)
            or not isinstance(reply[0], str)
        ):
            raise RuntimeError("Unexpected Redis reply. Use decode_responses=True")
        return reply

    def time(self) -> int:
        code, now, _ = self._call("time")
        if code != "time":
            raise RuntimeError(code)
        return now

    def _payer(self, name: str, amount: int, plan: Plan | None) -> list[str | int]:
        default = self.defaults[name]
        if plan is None:
            result = default.copy()
            result[3] = unsigned(amount)
            return result
        result = row(name, plan.policy, amount, plan)
        if "grant" in (default[4], result[4]) and default[4:6] != result[4:6]:
            raise ValueError("Grant identity and creation deadline must stay fixed")
        return result

    def request(
        self,
        amounts: Mapping[str, int],
        ttl_ms: int,
        *,
        plans: Mapping[str, Plan] | None = None,
        issued_ms: int | None = None,
        nonce: int | None = None,
    ) -> Request:
        plans = plans or {}
        if plans.keys() - amounts.keys():
            raise ValueError("Plan without payer")
        maxima = tuple(sorted(amounts.items()))
        payload = compact([self._payer(k, n, plans.get(k)) for k, n in maxima])
        return Request(
            self.time() if issued_ms is None else unsigned(issued_ms, 2**64 - 1),
            secrets.randbits(128) if nonce is None else unsigned(nonce, 2**128 - 1),
            ttl_ms,
            maxima,
            payload,
        )

    def reserve(self, request: Request) -> Result:
        return self._apply(request, "reserve", "")

    def settle(self, request: Request, usage: Mapping[str, int]) -> str:
        # Send an invalid report as empty so the store can still resolve expired or conflicting replays.
        valid = len(usage) == len(request.maxima) and all(
            type(usage.get(k)) is int and 0 <= usage[k] <= n for k, n in request.maxima
        )
        report = compact([usage[k] for k, _ in request.maxima]) if valid else ""
        result = self._apply(request, "settle", report)
        if not isinstance(result, str):
            raise TypeError("Unexpected settlement reply")
        return result

    def _apply(self, request: Request, op: str, report: str) -> Result:
        if type(request.ttl_ms) is not int or not 1 <= request.ttl_ms <= MAX_UNITS:
            return "invalid_duration"
        code, value, index = self._call(op, *request.arguments(), report)
        if code == "open":
            return {"open_ms": value}
        if code in ("settled", "expired", "conflict", "unknown"):
            return code
        if code in ("invalid", "stale"):
            return "invalid_usage" if code == "invalid" else "outside_window"
        denials = {
            "capacity": "reduce_request",
            "depleted": "request_quota",
            "revision": "refresh_plan",
            "closed": "allowance_closed",
            "quota": "retry_after" if value else "wait_for_capacity",
        }
        if code not in denials or not 1 <= index <= len(request.maxima):
            raise RuntimeError(f"Unexpected {op} reply: {code}")
        result: dict[str, str | int] = {
            "denied": denials[code],
            "payer": request.maxima[index - 1][0],
        }
        if code == "quota" and value:
            result["seconds"] = value
        return result

    def usage(self, name: str) -> Result:
        code, capacity, used, held = self._call(
            "usage", payload=compact([self.defaults[name]])
        )
        match code:
            case "blocked":
                return "blocked"
            case "sliding":
                return {
                    "capacity": capacity,
                    "used": used,
                    "free": max(0, capacity - used),
                }
            case "balance":
                return {
                    "capacity": capacity,
                    "spent": used,
                    "held": held,
                    "free": max(0, capacity - used - held),
                }
            case _:
                raise RuntimeError(code)

    def publish(self, name: str, plan: Plan) -> str:
        code, _, _ = self._call(
            "publish",
            payload=compact([self._payer(name, 0, plan)]),
            report=compact([self.defaults[name]]),
        )
        return {
            "published": "published",
            "revision": "revision_conflict",
            "closed": "allowance_closed",
            "incompatible": "invalid_bucket",
        }[code]

    def grant(self, action: str, name: str) -> str:
        op = {
            "create": "create_grant",
            "close": "close_allowance",
            "retire": "retire_allowance",
        }[action]
        code, _, _ = self._call(op, payload=compact([self.defaults[name]]))
        if code == "closed" and action == "create":
            return "allowance_closed"
        return {
            "active": "active",
            "closed": "closed",
            "pending": "pending",
            "retired": "retired",
            "incompatible": "invalid_bucket",
        }[code]

    def sweep(self, limit: int) -> int:
        code, count, _ = self._call("sweep", str(unsigned(limit, 256, 1)))
        if code != "swept" or not 0 <= count <= limit:
            raise RuntimeError("Unexpected sweep reply")
        return count
