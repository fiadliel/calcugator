"""Test real pg_cron scheduling in a disposable, network-isolated container."""

from pathlib import Path
import subprocess
import time


def check(container):
    def sql(statement):
        return subprocess.check_output(
            ["docker", "exec", "-i", container, "psql", "-XAtq", "-U", "postgres",
             "-v", "ON_ERROR_STOP=1", "-v", "quota_schema=Team's credits"],
            input=statement, text=True, timeout=15,
        ).strip()

    for _ in range(120):
        ready = subprocess.run(
            ["docker", "exec", container, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
            stdout=subprocess.DEVNULL,
        )
        if ready.returncode == 0:
            break
        time.sleep(0.25)
    else:
        raise TimeoutError("PostgreSQL startup")

    schema = Path("src/postgres.sql").read_text()
    schedule = Path("sql/schedule.sql").read_text()
    sql(f"""
        CREATE EXTENSION pg_cron;
        CREATE SCHEMA :"quota_schema";
        SET search_path = :"quota_schema";
        {schema}
        UPDATE quota_clock SET observed=4102444800000 WHERE slot=0;
        SELECT * FROM quota_apply('reserve',4102444800000,'1',1000,
            ARRAY['credit','slot'],ARRAY[10,1],ARRAY[false,true],ARRAY[4,1],NULL,0);
        UPDATE quota_clock SET observed=4102444801000 WHERE slot=0;
        INSERT INTO quota_receipt(id, admitted, ttl, deadline, cutoff, names,
                                  capacities, slots, debits, phase, report)
        SELECT 'old:' || i, 0, 1000, 1000, 60000,
               ARRAY['credit'],ARRAY[10],ARRAY[false],ARRAY[1],'settle',ARRAY[0]
          FROM generate_series(1,600) AS s(i);
    """)
    # Install twice to verify replacement, with the scheduler's default path.
    sql(schedule + schedule)
    if sql("SELECT count(*) FROM cron.job") != "1":
        raise RuntimeError("expected one job")
    for _ in range(40):
        result = sql("""
            SET search_path = :"quota_schema";
            SELECT count(*), count(*) FILTER (WHERE phase='expired'),
                   (SELECT spent FROM quota_balance WHERE payer='credit'),
                   (SELECT count(*) FROM quota_balance WHERE payer='slot')
            FROM quota_receipt;
        """)
        if result == "1|1|4|0":
            break
        time.sleep(0.25)
    else:
        raise RuntimeError(sql("SELECT status,return_message FROM cron.job_run_details"))
    sql(Path("sql/unschedule.sql").read_text())
    if sql("SELECT count(*) FROM cron.job") != "0":
        raise RuntimeError("job still installed")
    print("pg_cron drained 600 terminal receipts, expired one hold and unscheduled cleanly")


if __name__ == "__main__":
    image = "calcugator-cron-test:19"
    subprocess.run(["docker", "build", "-t", image, "-f",
                    "spec/postgres/cron.Dockerfile", "spec/postgres"], check=True)
    cid = subprocess.check_output([
        "docker", "run", "--rm", "-d", "--network", "none",
        "-e", "POSTGRES_HOST_AUTH_METHOD=trust", image,
        "-c", "shared_preload_libraries=pg_cron", "-c", "cron.database_name=postgres",
        "-c", "cron.host=127.0.0.1",
    ], text=True).strip()
    try:
        check(cid)
    finally:
        subprocess.run(["docker", "stop", cid], check=True, stdout=subprocess.DEVNULL)
