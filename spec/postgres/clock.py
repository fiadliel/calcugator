"""Isolated PostgreSQL store-clock checks and pgbench workloads."""

import argparse
import csv
import os
import re
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
SCHEMA = "clock_" + secrets.token_hex(10)
PSQL = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"]
WORKLOADS = ("clock", "independent", "shared")
TRANSACTIONS = 8192


def sql(query):
    return subprocess.check_output(PSQL, input=query, text=True, timeout=20).strip()


def expect(query, expected):
    actual = sql(query)
    if actual != str(expected):
        raise RuntimeError(f"{query} returned {actual!r}, expected {expected!r}")


def reset(slots, clients=1):
    sql(f"""
        TRUNCATE counter, clock_rows, receipt;
        INSERT INTO clock_rows(slot) SELECT generate_series(0,{slots - 1});
        INSERT INTO counter(payer) SELECT generate_series(0,{clients - 1});
        ANALYZE clock_rows;
        ANALYZE counter;
    """)


def race(slots, action):
    reset(slots)
    last = slots - 1
    expect("SELECT replay_probe('reserve',0,0)", "admitted")
    # Keep cleanup uncommitted while another session tries to replay.
    with subprocess.Popen(
        PSQL, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True
    ) as collector:
        collector.stdin.write(
            f"BEGIN; SELECT pg_backend_pid(); SELECT replay_probe('collect',{last},2);\n"
        )
        collector.stdin.flush()
        pid = int(collector.stdout.readline())
        if collector.stdout.readline().strip() != "collected":
            raise RuntimeError("cleanup failed")
        try:
            with subprocess.Popen(
                [*PSQL, "-c", f"SELECT replay_probe('{action}',0,0)"],
                stdout=subprocess.PIPE,
                text=True,
            ) as caller:
                try:
                    deadline = time.monotonic() + 5
                    blocked = f"""
                        SELECT EXISTS (SELECT FROM pg_stat_activity
                          WHERE {pid} = ANY(pg_blocking_pids(pid)))
                    """
                    while sql(blocked) != "t":
                        if caller.poll() is not None or time.monotonic() >= deadline:
                            raise RuntimeError("replay did not block on cleanup")
                        time.sleep(0.01)
                    collector.communicate("COMMIT;\n", timeout=5)
                    result = caller.communicate(timeout=5)[0].strip()
                    if collector.returncode or caller.returncode:
                        raise RuntimeError("race session failed")
                finally:
                    if caller.poll() is None:
                        caller.kill()
        finally:
            if collector.poll() is None:
                collector.kill()
    expected = "admitted" if action == "early" else "outside_window"
    if result != expected:
        raise RuntimeError(f"{action} returned {result}, expected {expected}")
    expect("SELECT count(*) FROM receipt", int(action == "early"))


def check():
    for slots in (1, 4, 16):
        reset(slots)
        last = slots - 1
        expect("SELECT replay_probe('reserve',0,0)", "admitted")
        expect(f"SELECT replay_probe('reserve',{last},0)", "replay")
        expect(f"SELECT replay_probe('reserve',{last},1)", "expired")
        expect("SELECT replay_probe('reserve',0,0)", "expired")
        expect(
            f"BEGIN; SELECT replay_probe('collect',{last},2); ROLLBACK;", "collected"
        )
        expect("SELECT max(observed) FROM clock_rows", 1)
        expect("SELECT count(*) FROM receipt", 1)
        expect(f"SELECT replay_probe('collect',{last},2)", "collected")
        expect("SELECT replay_probe('reserve',0,0)", "outside_window")
        expect("SELECT count(*) FROM receipt", 0)
        # No payer or receipt survives. The last published window [0,2)
        # must still be closed when read through another slot.
        expect("SELECT observe_ms(0,0) < 2", "f")
        expect(f"SELECT observe_ms({last},9)", 9)
        expect("SELECT observe_ms(0,3)", 9)
        race(slots, "reserve")
        race(slots, "early")
        print(
            f"Passed with {slots} clock row(s). Pre-lock control reproduced duplicate admission."
        )


def clock_updates():
    return int(
        sql(
            "SELECT n_tup_upd FROM pg_stat_user_tables WHERE relid='clock_rows'::regclass"
        )
    )


def run(clients, slots, workload, count):
    reset(slots, clients)
    before = clock_updates()
    with tempfile.TemporaryDirectory() as tmp:
        report = subprocess.check_output(
            [
                "pgbench",
                "-n",
                "-M",
                "prepared",
                "--exit-on-abort",
                "-l",
                "-c",
                str(clients),
                "-j",
                str(min(4, clients)),
                "-t",
                str(count // clients),
                "-D",
                f"slots={slots}",
                "-D",
                f"workload={workload}",
                "-f",
                str(HERE / "clock.pgbench"),
            ],
            cwd=tmp,
            text=True,
            timeout=90,
        )
        samples = sorted(
            int(line.split()[2])
            for path in Path(tmp).glob("pgbench_log.*")
            for line in path.read_text().splitlines()
        )
    if len(samples) != count:
        raise RuntimeError(report)
    expect("SELECT sum(units) FROM counter", count if workload else 0)
    if workload == 1:
        expect("SELECT min(units) FROM counter", count // clients)
    if slots:
        expect(
            "SELECT max(observed) >= (SELECT max(last_ms) FROM counter) FROM clock_rows",
            "t",
        )
    updates = clock_updates() - before
    if not (0 <= updates <= count) or bool(slots) != bool(updates):
        raise RuntimeError(f"Unexpected clock update count {updates} for {slots} slots")
    tps = float(re.search(r"^tps = ([\d.]+)", report, re.MULTILINE)[1])
    return [tps, *(samples[(count * p - 1) // 100] for p in (50, 95, 99)), updates]


def bench():
    for workload in range(len(WORKLOADS)):
        run(4, 1, workload, 128)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        [
            "workload",
            "clients",
            "slots",
            "tps",
            "p50_us",
            "p95_us",
            "p99_us",
            "clock_updates",
        ]
    )
    for workload, label in enumerate(WORKLOADS):
        for clients in (1, 4, 16, 64):
            results = {slots: [] for slots in (0, 1, 4, 16)}
            order = list(results)
            for _ in range(len(order)):
                for slots in order:
                    results[slots].append(run(clients, slots, workload, TRANSACTIONS))
                order = order[1:] + order[:1]
            for slots, rounds in results.items():
                medians = [round(statistics.median(col), 1) for col in zip(*rounds)]
                writer.writerow([label, clients, slots, *medians])
            sys.stdout.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["check", "bench"])
    args = parser.parse_args()
    if os.getenv("PGHOST") != "127.0.0.1" or not os.getenv("PGPORT"):
        parser.error("run through mise with the local postgres daemon")
    os.environ["PGOPTIONS"] = (
        f"-c search_path={SCHEMA} -c client_min_messages=warning "
        "-c default_transaction_isolation=read\\ committed -c statement_timeout=10000"
    )
    os.environ["LC_ALL"] = "C"
    expect("SELECT inet_server_port()", int(os.environ["PGPORT"]))
    expect("SELECT current_setting('server_version_num')::int / 10000", 19)
    expect("SHOW transaction_isolation", "read committed")
    sql(f"CREATE SCHEMA {SCHEMA}")
    try:
        sql((HERE / "clock.sql").read_text())
        if args.command == "check":
            check()
        else:
            bench()
    finally:
        sql(f"DROP SCHEMA {SCHEMA} CASCADE")


if __name__ == "__main__":
    main()
