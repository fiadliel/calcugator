"""Experimental synchronous binding to Calcugator's Redis store contract 1.0."""

import json
import re
import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter_ns
from typing import Any, TypedDict

from redis import Redis, exceptions

from calendar_windows import Calendar
from telemetry import Event, Telemetry

ROOT = Path(__file__).resolve().parents[2]
SCRIPT = (ROOT / "src/leases.lua").read_text(encoding="utf-8")
SUFFIXES = (
    "buckets",
    "records",
    "deadlines",
    "clock",
    "cleanup",
    "configs",
    "refs",
    "schedules",
)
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
            case "scheduled":
                period = unsigned(fields["schedule"])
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
    """Keep these bytes and the original ID across reservation, renewal and settlement retries."""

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


class SweepBacklog(TypedDict):
    as_of_ms: int
    expired_leases: int
    oldest_lease_lag_ms: int | None
    cleanup_due: int
    oldest_cleanup_lag_ms: int | None


class QuotaReport(TypedDict):
    as_of_ms: int
    payers: dict[str, dict[str, int | str]]


def payer_report(row: list[Any]) -> dict[str, int | str]:
    kind, capacity, spent, held, revision, rate, reset, expiry = row
    if kind == "blocked":
        return {"free": 0, "state": "closed"}
    free = max(0, capacity - spent - held)
    if free:
        state = "available"
    elif capacity == 0 or (
        spent >= capacity and rate <= 0 and not reset and not expiry
    ):
        state = "exhausted"
    else:
        state = "temporary"
    fields: dict[str, int | str] = {"capacity": capacity, "free": free, "state": state}
    if kind != "balance":
        raise RuntimeError(f"Unknown report row {kind}")
    fields.update(spent=spent, held=held)
    if revision:
        fields["revision"] = int(revision)
    if rate >= 0:
        fields["refill_per_sec"] = rate
    if reset:
        fields["reset_at_ms"] = reset
    if expiry:
        fields["next_expiry_ms"] = expiry
    return fields


class Store:
    def __init__(
        self,
        client: Redis,
        namespace: str,
        payers: Mapping[str, Rule],
        *,
        telemetry: Telemetry | None = None,
        calendars: Mapping[int, Calendar] | None = None,
    ):
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", namespace):
            raise ValueError("Invalid namespace")
        self.keys = [f"calcugator:{{{namespace}}}:v1:{suffix}" for suffix in SUFFIXES]
        self.script = client.register_script(SCRIPT)
        self.telemetry = telemetry
        self.calendars = dict(calendars or {})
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
        if self.telemetry is None:
            return self._execute(args)
        args.append("observe")
        match op:
            case "settle_actual":
                operation = "settle"
            case "reserve" | "renew" | "settle" | "sweep" | "time":
                operation = op
            case "usage" | "available" | "report" | "backlog":
                operation = "read"
            case _:
                operation = "admin"
        start = perf_counter_ns()
        try:
            return self._execute(args)
        except (exceptions.RedisError, RuntimeError) as error:
            reason = (
                "unavailable"
                if isinstance(
                    error, (exceptions.ConnectionError, exceptions.TimeoutError)
                )
                else "backend"
            )
            self.telemetry._emit(Event("backend_failure", operation, reason=reason))
            raise
        finally:
            self.telemetry._emit(
                Event("attempt", operation, elapsed_ns=perf_counter_ns() - start)
            )

    def _execute(self, args: list[str]) -> list[Any]:
        op = args[0]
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

    def renew(self, request: Request, lifetime_ms: int) -> Result:
        """Extend an open lease to a target lifetime measured from admission."""
        if type(lifetime_ms) is not int or not 1 <= lifetime_ms <= MAX_UNITS:
            return "invalid_duration"
        return self._apply(request, "renew", str(lifetime_ms))

    def settle(self, request: Request, usage: Mapping[str, int]) -> str:
        return self._settle(request, usage, "settle")

    def settle_actual(self, request: Request, usage: Mapping[str, int]) -> str:
        """Charge verified usage, including overruns on positive consumable debits."""
        return self._settle(request, usage, "settle_actual")

    def _settle(
        self, request: Request, usage: Mapping[str, int], operation: str
    ) -> str:
        # Redis checks per-payer restrictions and resolves expired or conflicting replays.
        valid = len(usage) == len(request.maxima) and all(
            type(usage.get(k)) is int and 0 <= usage[k] <= MAX_UNITS
            for k, _ in request.maxima
        )
        report = compact([usage[k] for k, _ in request.maxima]) if valid else ""
        result = self._apply(request, operation, report)
        if not isinstance(result, str):
            raise TypeError("Unexpected settlement reply")
        if self.telemetry is not None and result in (
            "expired",
            "invalid_usage",
            "balance_overflow",
            "conflict",
            "outside_window",
            "unknown",
        ):
            self.telemetry._emit(Event("settlement_rejected", "settle", reason=result))
        return result

    def _reserve_with_calendars(self, request: Request) -> list[Any]:
        args = request.arguments()
        reply = self._call("reserve", *args)
        attempted: set[int] = set()
        while reply[0] == "schedule_unavailable":
            _, now, index = reply
            schedule = json.loads(request.payload)[index - 1][5]
            calendar = self.calendars.get(schedule)
            if calendar is None or schedule in attempted:
                break
            attempted.add(schedule)
            old = self.schedule(schedule)
            if old is None or old["ends_at"] <= now:
                pid, start, end = calendar.proposal(
                    now, old["period_id"] if old else None
                )
                result = self.publish_schedule(
                    schedule,
                    period_id=pid,
                    period=calendar.period,
                    timezone=calendar.timezone,
                    tzdb_version=calendar.tzdb_version,
                    starts_at=max(0, start),
                    ends_at=end,
                    tolerance_secs=calendar.tolerance_secs,
                )
                if result not in ("published", "revision_conflict"):
                    return [result, 0, 0]
            reply = self._call("reserve", *args)
        return reply

    def _apply(self, request: Request, op: str, report: str) -> Result:
        if type(request.ttl_ms) is not int or not 1 <= request.ttl_ms <= MAX_UNITS:
            return "invalid_duration"
        if not request.maxima:
            return "invalid_bucket"
        if op == "reserve" and self.calendars:
            code, value, index = self._reserve_with_calendars(request)
        else:
            code, value, index = self._call(op, *request.arguments(), report)
        if code == "reserved" and self.telemetry is not None:
            self.telemetry._emit(Event("reserved", "reserve"))
            code = "open"
        elif code == "committed" and self.telemetry is not None:
            self.telemetry._emit(Event("settled", "settle"))
            if value:
                self.telemetry._emit(Event("refunded", "settle", count=value))
            code = "settled"
        if code == "open":
            return {"open_ms": value}
        if code in (
            "settled",
            "expired",
            "conflict",
            "unknown",
            "schedule_unavailable",
            "invalid_bucket",
            "invalid_duration",
            "balance_overflow",
        ):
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
        if self.telemetry is not None:
            policy = self.defaults[request.maxima[index - 1][0]][4]
            self.telemetry._emit(
                Event("denied", "reserve", reason=denials[code], policy=str(policy))
            )
        if code == "quota" and value:
            result["seconds"] = value
        return result

    def report(self, names: Sequence[str]) -> QuotaReport:
        """Read all requested payers at one Redis clock instant."""
        if isinstance(names, str) or not names or len(set(names)) != len(names):
            raise ValueError("Expected a nonempty sequence of distinct payers")
        ordered = sorted(names)
        payload = compact([self.defaults[name] for name in ordered])
        code, now, rows = self._call("report", payload=payload)
        if code != "report" or not isinstance(rows, list) or len(rows) != len(ordered):
            raise RuntimeError("Incomplete quota report")
        return {
            "as_of_ms": now,
            "payers": {
                name: payer_report(row) for name, row in zip(ordered, rows, strict=True)
            },
        }

    def usage(self, name: str) -> Result:
        code, capacity, used, held = self._call(
            "usage", payload=compact([self.defaults[name]])
        )
        match code:
            case "blocked":
                return "blocked"
            case "balance":
                return {
                    "capacity": capacity,
                    "spent": used,
                    "held": held,
                    "free": max(0, capacity - used - held),
                }
            case _:
                raise RuntimeError(code)

    def schedule(self, schedule: int) -> dict[str, Any] | None:
        """Read the winning publisher's window, even after expiry."""
        _, raw, _ = self._call("read_schedule", str(unsigned(schedule)))
        if not raw:
            return None
        fields = (
            "period_id",
            "period",
            "timezone",
            "tzdb_version",
            "starts_at",
            "ends_at",
            "tolerance_secs",
        )
        return dict(zip(fields, json.loads(raw), strict=True))

    def publish_schedule(
        self,
        schedule: int,
        *,
        period_id: int,
        timezone: str,
        tzdb_version: str,
        period: str,
        starts_at: int,
        ends_at: int,
        tolerance_secs: int = 7200,
    ) -> str:
        """Propose a logical period with UTC Unix second boundaries."""
        payload = compact(
            [
                unsigned(period_id),
                period,
                timezone,
                tzdb_version,
                unsigned(starts_at, 253_402_300_799),
                unsigned(ends_at, 253_402_300_799),
                unsigned(tolerance_secs),
            ]
        )
        code, _, _ = self._call("schedule", str(unsigned(schedule)), payload=payload)
        return {
            "published": "published",
            "revision": "revision_conflict",
            "schedule_unavailable": "schedule_unavailable",
            "incompatible": "invalid_bucket",
        }[code]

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

    def finalize_grant(self, name: str) -> Result:
        """Close admission and retain the grant until explicit retirement."""
        code, spent, held = self._call(
            "finalize_grant", payload=compact([self.defaults[name]])
        )
        match code:
            case "balance" if held == 0:
                return {"state": "final", "spent": spent}
            case "balance":
                return {"state": "draining", "spent": spent, "held": held}
            case "closed":
                return "allowance_closed"
            case "incompatible":
                return "invalid_bucket"
            case _:
                raise RuntimeError(code)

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

    def sweep_backlog(self) -> SweepBacklog:
        """Read due work at one namespace clock instant without sweeping."""
        code, now, counts = self._call("backlog")
        if (
            code != "backlog"
            or not isinstance(counts, list)
            or len(counts) != 4
            or any(type(n) is not int or n < 0 for n in (now, *counts))
        ):
            raise RuntimeError("Unexpected backlog reply")
        leases, lease_lag, cleanup, cleanup_lag = counts
        return {
            "as_of_ms": now,
            "expired_leases": leases,
            "oldest_lease_lag_ms": lease_lag if leases else None,
            "cleanup_due": cleanup,
            "oldest_cleanup_lag_ms": cleanup_lag if cleanup else None,
        }

    def sweep(self, limit: int) -> int:
        code, count, expired = self._call("sweep", str(unsigned(limit, 256, 1)))
        if code != "swept" or not 0 <= count <= limit:
            raise RuntimeError("Unexpected sweep reply")
        if self.telemetry is not None:
            if expired:
                self.telemetry._emit(Event("expired", "sweep", count=expired))
            self.telemetry._emit(Event("cleanup", "sweep", count=count))
        return count
