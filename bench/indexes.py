"""Exercise PostgreSQL receipt index layouts in disposable schemas."""

import csv
import json
import statistics
import subprocess
import sys

from stores import postgres


LAYOUTS = {
    "wide": """
        DROP INDEX quota_due;
        CREATE INDEX quota_wide ON quota_receipt (due, id);
    """,
    "narrow": "",
    "split": """
        DROP INDEX quota_due;
        CREATE INDEX quota_open ON quota_receipt (due, id) WHERE phase='open';
        CREATE INDEX quota_closed ON quota_receipt (due, id) WHERE phase<>'open';
    """,
}
EXPLAIN = "EXPLAIN (ANALYZE, BUFFERS, WAL, FORMAT JSON) "
SEED = """
    INSERT INTO quota_receipt(id, admitted, ttl, deadline, cutoff, names,
                              capacities, slots, debits, phase)
    SELECT '4000000000000:' || md5(i::text), t, 30000, t+30000, t+60000,
           ARRAY['credit:' || i%64, 'slot:' || i%64],
           ARRAY[1000000,128], ARRAY[false,true], ARRAY[10,1], 'open'
    FROM (SELECT i, 4000000000000 + (i-1)/10 AS t
          FROM generate_series(1,120000) s(i)) data
"""
SETTLE = """
    UPDATE quota_receipt SET phase='settle', report=ARRAY[7,1]
    WHERE admitted % 100 <> 0
"""


def sql(url, statement):
    return subprocess.check_output(
        ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-d", url],
        input=statement, text=True, timeout=90,
    ).strip()


def candidates(layout, cutoff):
    def branch(predicate):
        return f"""SELECT id,due,phase FROM quota_receipt WHERE due <= {cutoff} {predicate}
                   ORDER BY due,id LIMIT 256 FOR UPDATE SKIP LOCKED"""
    if layout != "split":
        return branch("")
    # A query per partial index. This can lock extra rows in a mixed batch.
    opened = branch("AND phase='open'")
    closed = branch("AND phase<>'open'")
    return f"""WITH o AS MATERIALIZED ({opened}), c AS MATERIALIZED ({closed})
               SELECT * FROM o UNION ALL SELECT * FROM c ORDER BY due,id LIMIT 256"""


def indexes(plan):
    result = [plan["Index Name"]] if "Index Name" in plan else []
    for child in plan.get("Plans", []):
        result.extend(indexes(child))
    return result


def measure(url, query, repeat):
    # Keep one psql session per group. Discard the first read to warm caches.
    command = EXPLAIN + query + ";"
    if repeat:
        command = ("BEGIN; " + command + " ROLLBACK;\n") * 8
    raw = sql(url, command)
    results = []
    while raw:
        data, end = json.JSONDecoder().raw_decode(raw)
        results.append(data[0])
        raw = raw[end:].strip()
    if repeat:
        results = results[1:]
    plan = results[0]["Plan"]
    return [
        int((plan if repeat else plan["Plans"][0])["Actual Rows"]),
        "+".join(indexes(plan)) or "-",
        statistics.median(r["Execution Time"] for r in results),
        statistics.median(r["Plan"]["Shared Hit Blocks"] + r["Plan"]["Shared Read Blocks"]
                          for r in results),
        plan["WAL Bytes"],
    ]

def run(writer, layout, trial):
    with postgres() as url:
        sql(url, LAYOUTS[layout] + """
            ALTER TABLE quota_receipt SET (autovacuum_enabled=false);
        """)
        writes = [("insert", measure(url, SEED, False)),
                  ("settle", measure(url, SETTLE, False))]
        sql(url, "VACUUM (ANALYZE) quota_receipt;")
        size = int(sql(url, """
            SELECT pg_indexes_size('quota_receipt') -
                   pg_relation_size('quota_receipt_pkey')
        """))
        for op, values in writes:
            writer.writerow([layout, trial, op, size, *values])
        queries = {
            "receipt": ("SELECT * FROM quota_receipt WHERE "
                        "id='4000000000000:' || md5('12345') FOR UPDATE", 1),
            "idle": (candidates(layout, 4000000029999), 0),
            "expired": (candidates(layout, 4000000033000), 256),
            "mixed": (candidates(layout, 4000000065000), 256),
        }
        for op, (query, expected) in queries.items():
            values = measure(url, query, True)
            if values[0] != expected:
                raise RuntimeError(f"{op}: got {values}")
            writer.writerow([layout, trial, op, size, *values])
        # Ensure the same earliest 256 identities are returned on each layout.
        for op in ("expired", "mixed"):
            query = queries[op][0]
            reference = candidates("wide", 4000000042000 if op == "expired" else 4000000065000)
            if sql(url, f"""
                SELECT ARRAY(SELECT id FROM ({query}) q)
                     = ARRAY(SELECT id FROM ({reference}) r)
            """) != "t":
                raise RuntimeError("different sweep order")
        sql(url, "DELETE FROM quota_receipt WHERE phase='open';")
        sql(url, "VACUUM (ANALYZE) quota_receipt;")
        values = measure(url, candidates(layout, 4000000065000), True)
        if values[0] != 256:
            raise RuntimeError("expected a full closed batch")
        writer.writerow([layout, trial, "closed", size, *values])


if __name__ == "__main__":
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["layout", "trial", "operation", "index_bytes", "rows", "indexes",
                     "execution_ms", "shared_blocks", "wal_bytes"])
    layouts = list(LAYOUTS)
    for trial in range(1, 4):
        for layout in layouts:
            run(writer, layout, trial)
        layouts = layouts[1:] + layouts[:1]

