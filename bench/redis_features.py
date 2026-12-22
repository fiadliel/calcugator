"""Measure static Redis lease costs on a private server with test-only Lua edits."""

import csv
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from quota import SCRIPT, Store, compact
from redis.exceptions import ConnectionError as RedisConnectionError

from redis import Redis

MODES = ("full", "no_plans", "no_pins", "no_calendar", "static")
COUNT = 1024
BATCH = 64


def script(mode):
    # These controls deliberately violate general store semantics. Never
    # serve application traffic or use them with a pre-existing namespace.
    source = SCRIPT
    if mode in ("no_plans", "static"):
        start = source.index("local stale = false\nfor i,p in ipairs(payers)")
        end = source.index("if stale then return {'revision',0,stale} end", start)
        source = source[:start] + source[source.index("\n", end) :]
        before = "balance(published(p) or p)"
        if source.count(before) != 1:
            raise RuntimeError("Review settlement plan lookup")
        source = source.replace(before, "balance(p)")
    if mode in ("no_pins", "static"):
        start = source.index(
            "for _,p in ipairs(payers) do\n    if allowance(p) then redis.call('HINCRBY'"
        )
        end = source.index("redis.call('HSET',records,id,encoded)", start)
        source = source[:start] + source[end:]
        before = "if allowance(p) then tracks = true end"
        if source.count(before) != 1:
            raise RuntimeError("Review receipt tracking")
        source = source.replace(before, "")
    if mode in ("no_calendar", "static"):
        before = """for i,p in ipairs(payers) do
    if uncovered(p) then return {'schedule_unavailable',second,i} end
end"""
        if source.count(before) != 1:
            raise RuntimeError("Review schedule check")
        source = source.replace(before, "")
    return source


def stats(db):
    counters = db.info("commandstats").get("cmdstat_evalsha", {})
    return counters.get("calls", 0), counters.get("usec", 0)


def timed(db, commands, expected):
    calls, micros = stats(db)
    replies = commands.execute()
    total, elapsed = stats(db)
    if replies != expected or total - calls != len(expected):
        raise RuntimeError("Unexpected replies or unrelated EVALSHA calls")
    return elapsed - micros


def measure(db, sha, mode, n, iteration):
    store = Store(
        db,
        f"feature_{n}_{mode}_{iteration}",
        {str(i): {"allowance": 100000} for i in range(n)},
    )
    issued = store.time()
    req = store.request(
        {str(i): 10 for i in range(n)}, 30000, issued_ms=issued, nonce=0
    )
    usage = compact([7] * n)
    pipe = db.pipeline(transaction=False)

    def queue(*args):
        pipe.evalsha(sha, len(store.keys), *store.keys, *args, "60000")

    for nonce in range(COUNT):
        identity = f"{issued:020d}:{nonce:039d}"
        args = (identity, str(issued), str(req.ttl_ms), req.payload)
        queue("reserve", *args, "")
        queue("settle", *args, usage)
    live = timed(db, pipe, [["open", 30000, 0], ["settled", 0, 0]] * COUNT)
    db.set(store.keys[3], issued + 60000)
    for _ in range(COUNT // BATCH):
        queue("sweep", str(BATCH), "", "", "", "")
    cleanup = timed(db, pipe, [["swept", BATCH, 0]] * (COUNT // BATCH))
    if db.exists(*(store.keys[i] for i in (1, 2, 4, 6))):
        raise RuntimeError("Receipt, index or reference survived cleanup")
    for row in store.report(list(store.defaults))["payers"].values():
        if row["spent"] != 7 * COUNT or row["held"]:
            raise RuntimeError("Incorrect accounting")
    db.delete(*store.keys)
    return live, cleanup


def run(db):
    scripts = {mode: db.script_load(script(mode)) for mode in MODES}
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["payers", "round", "mode", "leases", "live_us", "cleanup_us"])
    for n in (1, 8):
        for i in range(len(MODES) + 1):
            for mode in MODES[i:] + MODES[:i]:
                live, cleanup = measure(db, scripts[mode], mode, n, i)
                if i:
                    writer.writerow([n, i, mode, COUNT, live, cleanup])


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        path = str(Path(root) / "probe.sock")
        server = subprocess.Popen(
            [
                "redis-server",
                "--port",
                "0",
                "--unixsocket",
                path,
                "--dir",
                root,
                "--save",
                "",
                "--appendonly",
                "no",
                "--logfile",
                str(Path(root) / "redis.log"),
            ]
        )
        try:
            with Redis(unix_socket_path=path, decode_responses=True) as db:
                for _ in range(100):
                    try:
                        if db.ping():
                            break
                    except RedisConnectionError:
                        time.sleep(0.02)
                else:
                    raise RuntimeError("Redis did not start")
                run(db)
        finally:
            server.terminate()
            server.wait(timeout=10)
