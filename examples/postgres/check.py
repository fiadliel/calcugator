# /// script
# requires-python = ">=3.12"
# dependencies = ["psycopg[binary]>=3.2,<4"]
# ///
"""Run the PostgreSQL subset selected by Scenario::static_balances in Rust."""

import json
import os
import unittest
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import psycopg
from local import ROOT, isolated
from pgquota import Store
from psycopg import sql

URL = os.environ["CALCUGATOR_TEST_POSTGRES_URL"]


def read(name):
    return json.loads((ROOT / "spec" / name).read_text())


def compete(db, defaults, requests):
    namespace = db.execute("SELECT current_schema()").fetchone()[0]
    gate = Barrier(2, timeout=10)

    def reserve(request):
        with psycopg.connect(URL, autocommit=True) as worker:
            worker.execute(
                sql.SQL("SET search_path = {}").format(sql.Identifier(namespace))
            )
            store = Store(worker, defaults)
            gate.wait()
            return store.reserve(request)

    with ThreadPoolExecutor(max_workers=2) as pool:
        return sorted(pool.map(reserve, requests), key=lambda r: "open_ms" not in r)


class PostgreSQL(unittest.TestCase):
    def test_scenarios(self):
        suite = read("conformance.json")
        self.assertEqual(suite["contract"], "1.0")
        cases = suite["scenarios"]
        for extension in (
            "grant-finalization.json",
            "lease-renewal.json",
            "overage.json",
        ):
            cases.extend(read(extension))
        ran = 0
        for case in cases:
            if case.get("plans") or any(
                not rule.keys() <= {"allowance", "concurrent"}
                for rule in case["payers"].values()
            ):
                continue
            with self.subTest(case=case["name"]), isolated(URL) as db:
                self.scenario(db, suite["epoch_ms"], case)
                ran += 1
        self.assertGreaterEqual(ran, 10)
        print(f"Passed {ran} static PostgreSQL contract scenarios")

    def scenario(self, db, epoch, case):
        store = Store(db, case["payers"])

        def advance(now):
            # Only the disposable schema uses a synthetic clock.
            db.execute("UPDATE quota_clock SET observed = %s WHERE slot = 0", (now,))
            self.assertEqual(store.time(), now)

        now = epoch
        advance(now)
        requests = {
            name: store.request(
                term["amounts"],
                term["ttl_ms"],
                nonce=term["nonce"],
                issued_ms=epoch + term.get("issued_ms", 0),
            )
            for name, term in case["requests"].items()
        }
        for step, (operation, expected) in enumerate(case["steps"], 1):
            ((op, args),) = operation.items()
            match op:
                case "advance":
                    now += args
                    advance(now)
                    actual = "advanced"
                case "reserve":
                    actual = store.reserve(requests[args])
                case "renew" | "settle" | "settle_actual":
                    actual = getattr(store, op)(requests[args[0]], args[1])
                case "usage":
                    actual = store.usage(args)
                case "report":
                    try:
                        actual = store.report(args)
                    except ValueError:
                        actual = "invalid_bucket"
                case "sweep":
                    store.sweep(args)
                    actual = "swept"
                case "race":
                    actual = compete(db, case["payers"], [requests[k] for k in args])
                case _:
                    self.fail(f"Unknown operation {op}")
            self.assertEqual(actual, expected, f"step {step}: {operation}")

    def test_binding(self):
        with isolated(URL) as db:
            defaults = {"é": {"allowance": 10}, "slot": {"concurrent": 1}}
            store = Store(db, defaults)
            req = store.request({"é": 5, "slot": 1}, 30_000, nonce=2**128 - 1)
            future = store.request({"é": 1}, 100, issued_ms=2**64 - 1)
            self.assertEqual(store.reserve(future), "outside_window")
            self.assertIn("open_ms", store.reserve(req))
            report = store.report(["é", "slot"])
            self.assertGreaterEqual(report["as_of_ms"], req.issued_ms)
            self.assertEqual(report["payers"]["slot"]["state"], "temporary")
            self.assertEqual(report["payers"]["é"]["free"], 5)
            self.assertEqual(store.settle(req, {"é": True, "slot": 0}), "invalid_usage")
            self.assertEqual(store.settle_actual(req, {"é": 7, "slot": 0}), "settled")
            self.assertEqual(store.settle_actual(req, {"slot": 0, "é": 7}), "settled")
            self.assertEqual(store.usage("é")["free"], 3)
            self.assertEqual(store.sweep(256), 0)
            with self.assertRaises(ValueError):
                store.request({"é": 2**32}, 100)
            with self.assertRaises(ValueError):
                Store(db, {"x": {"token": 10}})
            with self.assertRaises(ValueError):
                store.report(["slot", "slot"])
            with self.assertRaises(ValueError):
                store.sweep(0)
            with db.transaction(), self.assertRaises(RuntimeError):
                store.time()


if __name__ == "__main__":
    unittest.main(verbosity=2)
