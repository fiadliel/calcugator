"""Synchronous PostgreSQL 19 store for static allowances and concurrency slots."""

import secrets
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import psycopg
from psycopg.pq import TransactionStatus

MAX_UNITS = 2**32 - 1
DENIALS = {
    "capacity": "reduce_request",
    "held": "wait_for_capacity",
    "depleted": "request_quota",
}
RESULTS = {
    "stale": "outside_window",
    "invalid": "invalid_usage",
    "overflow": "balance_overflow",
    "policy": "invalid_bucket",
    "settled": "settled",
    "expired": "expired",
    "unknown": "unknown",
    "conflict": "conflict",
}


def unsigned(value: int, maximum: int = MAX_UNITS) -> int:
    if type(value) is not int or not 0 <= value <= maximum:
        raise ValueError(f"Expected an integer in [0, {maximum}]")
    return value


def duration(value: int) -> bool:
    return type(value) is int and 1 <= value <= MAX_UNITS


@dataclass(frozen=True, slots=True)
class Payer:
    name: str
    capacity: int
    concurrent: bool


@dataclass(frozen=True, slots=True)
class Request:
    """Retain the complete request for retries, including the original policies."""

    issued_ms: int
    nonce: int
    ttl_ms: int
    payers: tuple[Payer, ...]
    maxima: tuple[int, ...]


def columns(payers: tuple[Payer, ...]):
    return (
        [p.name for p in payers],
        [p.capacity for p in payers],
        [p.concurrent for p in payers],
    )


class Store:
    """One caller-owned autocommit connection per concurrent worker."""

    def __init__(
        self, db: psycopg.Connection, defaults: Mapping[str, Mapping[str, int]]
    ):
        self.db = db
        self.payers = {}
        for name, rule in defaults.items():
            if not isinstance(name, str) or "\0" in name:
                raise ValueError("Invalid PostgreSQL payer name")
            if len(rule) != 1 or not rule.keys() <= {"allowance", "concurrent"}:
                raise ValueError("Expected a static allowance or concurrency limit")
            ((policy, capacity),) = rule.items()
            self.payers[name] = Payer(name, unsigned(capacity), policy == "concurrent")

    def _one(self, query, args=()):
        if (
            not self.db.autocommit
            or self.db.info.transaction_status != TransactionStatus.IDLE
        ):
            raise RuntimeError("Quota operations require an idle autocommit connection")
        row = self.db.execute(query, args).fetchone()
        if row is None:
            raise RuntimeError("Missing quota response")
        return row

    def time(self) -> int:
        return self._one("SELECT quota_now()")[0]

    def request(
        self,
        amounts: Mapping[str, int],
        ttl_ms: int,
        *,
        issued_ms: int | None = None,
        nonce: int | None = None,
    ) -> Request:
        payers = tuple(self.payers[name] for name in sorted(amounts))
        maxima = tuple(unsigned(amounts[p.name]) for p in payers)
        return Request(
            self.time() if issued_ms is None else unsigned(issued_ms, 2**64 - 1),
            secrets.randbits(128) if nonce is None else unsigned(nonce, 2**128 - 1),
            ttl_ms,
            payers,
            maxima,
        )

    def reserve(self, request: Request):
        return self._apply(request, "reserve")

    def renew(self, request: Request, lifetime_ms: int):
        """Target a total lifetime measured from admission."""
        if not duration(lifetime_ms):
            return "invalid_duration"
        return self._apply(request, "renew", target=lifetime_ms)

    def settle(self, request: Request, usage: Mapping[str, int]) -> str:
        return self._apply(request, "settle", usage)

    def settle_actual(self, request: Request, usage: Mapping[str, int]) -> str:
        return self._apply(request, "actual", usage)

    def _apply(self, req: Request, operation: str, usage=None, target=None):
        if not duration(req.ttl_ms):
            return "invalid_duration"
        if not req.payers:
            return "invalid_bucket"
        if req.issued_ms > 2**63 - 1:
            return "outside_window"
        names, caps, slots = columns(req.payers)
        # SQL must see even an invalid report to resolve a prior settlement,
        # expiry or conflict first. NULL represents an invalid report.
        report = None
        if (
            usage is not None
            and usage.keys() == set(names)
            and all(type(n) is int and 0 <= n <= MAX_UNITS for n in usage.values())
        ):
            report = [usage[name] for name in names]
        code, value = self._one(
            """SELECT code, value FROM quota_apply(
                %s, %s::bigint, %s::text, %s::bigint, %s::text[],
                %s::bigint[], %s::boolean[], %s::bigint[], %s::bigint[], %s::bigint
            )""",
            (
                operation,
                req.issued_ms,
                str(req.nonce),
                req.ttl_ms,
                names,
                caps,
                slots,
                list(req.maxima),
                report,
                target,
            ),
        )
        if code == "open":
            return {"open_ms": value}
        if code in DENIALS and 1 <= value <= len(names):
            return {"denied": DENIALS[code], "payer": names[value - 1]}
        if code not in RESULTS:
            raise RuntimeError(f"Unexpected quota result {code}")
        return RESULTS[code]

    def report(self, names: Sequence[str]):
        if isinstance(names, str) or not names or len(set(names)) != len(names):
            raise ValueError("Expected distinct payer names")
        payers = tuple(self.payers[name] for name in sorted(names))
        now, spent, held = self._one(
            """SELECT at_ms, spent_units, held_units
               FROM quota_report(%s::text[], %s::bigint[], %s::boolean[])""",
            columns(payers),
        )
        balances = {}
        for payer, used, pending in zip(payers, spent, held, strict=True):
            free = max(0, payer.capacity - used - pending)
            state = "available"
            if not free:
                state = "exhausted" if used >= payer.capacity else "temporary"
            balances[payer.name] = {
                "capacity": payer.capacity,
                "spent": used,
                "held": pending,
                "free": free,
                "state": state,
            }
        return {"as_of_ms": now, "payers": balances}

    def usage(self, name: str):
        balance = self.report([name])["payers"][name]
        del balance["state"]
        return balance

    def sweep(self, limit: int) -> int:
        if type(limit) is not int or not 1 <= limit <= 256:
            raise ValueError("Sweep limit must be in [1, 256]")
        return self._one("SELECT quota_sweep(%s::integer)", (limit,))[0]
