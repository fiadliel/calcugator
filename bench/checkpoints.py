"""Compare precise and bounded clocks on the successful PostgreSQL lease path."""

import csv
import re
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
VARIANTS = ("precise", "retained", "bounded")
SCOPES = ("shared", "independent", "skew")
CLIENTS = 32
LEASES = 8192
WALL = "floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint"


def replace(ddl, before, after):
    if ddl.count(before) != 1:
        raise RuntimeError(f"review PostgreSQL probe before replacing {before}")
    return ddl.replace(before, after)


def schema(variant, synthetic=False):
    # Derive all arms from the same validation, locking and accounting SQL.
    # Only issue, successful first reserve and settlement are benchmarked.
    ddl = (HERE.parent / "src/postgres.sql").read_text()
    ddl, _ = ddl.split("CREATE FUNCTION quota_sweep(")
    if variant != "precise":
        ddl = replace(
            ddl,
            """    DELETE FROM quota_balance
        WHERE payer = ANY(r.names) AND spent = 0 AND held = 0;""",
            "",
        )
    if variant == "bounded":
        start = ddl.index("CREATE FUNCTION quota_now()")
        end = ddl.index("-- Distinct advisory", start)
        ddl = ddl[:start] + (HERE / "checkpoints.sql").read_text() + ddl[end:]
        for before, after in [
            ("    payer text", "    observed bigint NOT NULL,\n    payer text"),
            ("amounts bigint[])", "amounts bigint[], sampled bigint)"),
            (
                "UPDATE quota_balance b SET",
                "UPDATE quota_balance b SET observed = sampled,",
            ),
            ("quota_release(r,usage_)", "quota_release(r,usage_,t)"),
            ("    until_ms bigint;", "    until_ms bigint; upper_ms bigint;"),
            (
                "    t := quota_now();",
                "    SELECT s.t, s.upper_ms INTO t, upper_ms FROM sample_time(keys_) s;",
            ),
            (
                "THEN code := 'stale';\n        ELSIF (r.phase",
                "THEN code := 'stale';\n        ELSIF upper_ms >= r.cutoff THEN code := 'ambiguous';\n        ELSIF (r.phase",
            ),
            (
                "THEN code := 'expired';",
                """THEN code := 'expired';
        ELSIF upper_ms >= r.deadline THEN
            UPDATE quota_balance SET observed = t WHERE payer = ANY(keys_) AND observed < t;
            code := 'ambiguous';""",
            ),
            ("r.deadline - t;", "r.deadline - upper_ms;"),
            (
                "IF issued > t OR issued <= t - 60000 THEN code := 'stale';",
                """IF issued > upper_ms OR issued <= t - 60000 THEN code := 'stale';
    ELSIF issued > t OR issued <= upper_ms - 60000 OR t + lifetime <= upper_ms
    THEN code := 'ambiguous';""",
            ),
            (
                "(payer,capacity,concurrent,spent,held)",
                "(observed,payer,capacity,concurrent,spent,held)",
            ),
            ("SELECT keys_[i],caps[i]", "SELECT t,keys_[i],caps[i]"),
            (
                "spent = b.spent + excluded.spent",
                "observed = t, spent = b.spent + excluded.spent",
            ),
            ("value := lifetime;", "value := until_ms - upper_ms;"),
        ]:
            ddl = replace(ddl, before, after)
    if synthetic:
        ddl = replace(ddl, WALL, "current_setting('probe.ms')::bigint")
    return ddl + "\nCREATE TABLE uncertain(nonce bigint);"


def sql(env, query):
    return subprocess.check_output(
        ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1"],
        input=query,
        env=env,
        text=True,
        timeout=30,
    ).strip()


def boundary(env, variant):
    # Sample each of the last 100 possible milliseconds of an open lease.
    # Roll back the entire fixture so every case starts at the same floor.
    call = """SELECT code FROM quota_apply('{}', 1010, 'id', 1000,
        ARRAY['a','b'], ARRAY[100,100]::bigint[], ARRAY[false,true],
        ARRAY[10,1]::bigint[], ARRAY[7,0]::bigint[], NULL);"""
    cases = []
    for t in range(1910, 2011):
        cases.append(f"""BEGIN;
            SET LOCAL probe.ms = '1010';
            {call.format("reserve")}
            SET LOCAL probe.ms = '{t}';
            DO $$ BEGIN PERFORM quota_now(); END $$;
            {call.format("settle")}
            ROLLBACK;""")
    rows = sql(env, "\n".join(cases)).splitlines()
    expected = ["settled"] * 100 + ["expired"]
    if variant == "bounded":
        expected[90:100] = ["ambiguous"] * 10
    if rows[::2] != ["open"] * 101 or rows[1::2] != expected:
        raise RuntimeError(f"unexpected boundary results {variant}: {rows}")
    print(
        f"{variant}: {expected.count('ambiguous')}/100 ambiguous before deadline",
        file=sys.stderr,
    )


def snapshot(env):
    return tuple(
        map(
            int,
            sql(
                env,
                """
        SELECT pg_current_wal_insert_lsn() - '0/0'::pg_lsn,
               sum(n_tup_upd) FILTER (WHERE relname='quota_clock'),
               sum(n_tup_ins+n_tup_upd+n_tup_del)
        FROM pg_stat_user_tables WHERE schemaname=current_schema()
    """,
            ).split("|"),
        )
    )


def measure(root, env, scope, count):
    sql(env, "TRUNCATE quota_balance, quota_receipt, uncertain;")
    before = snapshot(env)
    report = subprocess.check_output(
        [
            "pgbench",
            "-n",
            "-M",
            "prepared",
            "--exit-on-abort",
            "-l",
            "-c",
            str(CLIENTS),
            "-j",
            "4",
            "-t",
            str(count // CLIENTS),
            "-D",
            f"scope={SCOPES.index(scope)}",
            "-D",
            "seq=0",
            "-f",
            str(HERE / "checkpoints.pgbench"),
        ],
        env=env,
        cwd=root,
        text=True,
        timeout=90,
    )
    after = snapshot(env)
    samples = []
    for path in root.glob("pgbench_log.*"):
        samples.extend(int(row.split()[2]) for row in path.read_text().splitlines())
        path.unlink()
    samples.sort()
    if len(samples) != count:
        raise RuntimeError(report)
    # Check every allowance and slot against receipts, including outstanding
    # holds if a settlement was ambiguous. Unexpected outcomes fail the probe.
    result = sql(
        env,
        """
        WITH expected AS (
            SELECT names[i] AS payer,
                   sum(CASE WHEN phase='settle' THEN report[i] ELSE 0 END) AS spent,
                   sum(CASE WHEN phase='open' THEN debits[i] ELSE 0 END) AS held
            FROM quota_receipt, generate_subscripts(names,1) s(i) GROUP BY names[i]
        )
        SELECT count(*), count(*) FILTER (WHERE phase='settle' AND report=ARRAY[7,0]::bigint[]),
               count(*) FILTER (WHERE phase='open'), (SELECT count(*) FROM uncertain),
               (SELECT count(*) FROM expected FULL JOIN quota_balance USING(payer)
                WHERE coalesce(expected.spent,0) <> coalesce(quota_balance.spent,0)
                   OR coalesce(expected.held,0) <> coalesce(quota_balance.held,0))
        FROM quota_receipt
    """,
    )
    total, settled, held, ambiguous, errors = map(int, result.split("|"))
    if total != count or settled + held != count or held != ambiguous or errors:
        raise RuntimeError(f"accounting mismatch {result}")
    tps = float(re.search(r"^tps = ([\d.]+)", report, re.MULTILINE)[1])
    wal, updates, writes = [a - b for a, b in zip(after, before)]
    if not 0 < updates <= count * 3 or writes < count * 3:
        raise RuntimeError(f"missing PostgreSQL statistics {before} {after}")
    return [
        round(tps * settled / count, 1),
        samples[(count * 99 - 1) // 100],
        updates,
        writes,
        wal,
        ambiguous,
    ]


def run(root, env):
    print(sql(env, "SHOW server_version"), file=sys.stderr)
    configs = {}
    for variant in VARIANTS:
        sql(env, f"CREATE SCHEMA {variant}")
        configs[variant] = dict(env, PGOPTIONS=f"-csearch_path={variant}")
        sql(configs[variant], "BEGIN; " + schema(variant, True) + " COMMIT;")
        boundary(configs[variant], variant)
        sql(env, f"DROP SCHEMA {variant} CASCADE; CREATE SCHEMA {variant};")
        sql(configs[variant], schema(variant))
        measure(root, configs[variant], "independent", 512)
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(
        [
            "scope",
            "clients",
            "round",
            "clock",
            "leases",
            "settled_s",
            "p99_us",
            "clock_updates",
            "row_writes",
            "wal_bytes",
            "ambiguous",
        ]
    )
    for scope in SCOPES:
        for i in range(3):
            for variant in VARIANTS[i:] + VARIANTS[:i]:
                row = measure(root, configs[variant], scope, LEASES)
                writer.writerow([scope, CLIENTS, i + 1, variant, LEASES, *row])
                sys.stdout.flush()
