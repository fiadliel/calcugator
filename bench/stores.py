"""Own the benchmark schema and two isolated loopback Redis processes."""

import contextlib
import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


@contextlib.contextmanager
def redis(mode):
    with tempfile.TemporaryDirectory() as directory:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = str(sock.getsockname()[1])
        cmd = [
            "redis-server", "--bind", "127.0.0.1", "--port", port,
            "--dir", directory, "--save", "", "--appendonly", "yes",
            "--appendfsync", mode, "--auto-aof-rewrite-percentage", "0",
        ]
        with subprocess.Popen(cmd, stdout=sys.stderr) as child:
            try:
                for _ in range(200):
                    if child.poll() is not None:
                        raise RuntimeError("Redis failed to start")
                    info = subprocess.run(
                        ["redis-cli", "-p", port, "INFO", "server"],
                        capture_output=True, text=True, timeout=2,
                    )
                    if f"process_id:{child.pid}" in info.stdout.splitlines():
                        yield f"redis://127.0.0.1:{port}/"
                        return
                    time.sleep(0.025)
                raise TimeoutError("Redis startup")
            finally:
                child.terminate()


@contextlib.contextmanager
def postgres():
    schema = "bench_" + secrets.token_hex(12)
    url = os.environ["DATABASE_URL"]
    cmd = ["psql", "-Xq", "-v", "ON_ERROR_STOP=1", "-d", url]
    ddl = Path("src/postgres.sql").read_text()
    subprocess.run(cmd, check=True, text=True, input=f"""
        BEGIN;
        CREATE SCHEMA {schema};
        SET LOCAL search_path = {schema};
        {ddl}
        COMMIT;
    """)
    try:
        sep = "&" if "?" in url else "?"
        yield f"{url}{sep}options=-csearch_path%3D{schema}"
    finally:
        subprocess.run(cmd + ["-c", f"DROP SCHEMA {schema} CASCADE"], check=True)


def main():
    with postgres() as pg, redis("always") as always, redis("everysec") as everysec:
        result = subprocess.run(
            ["cargo", "test", "--release", "--locked", "-p", "calcugator",
             "--all-features", "--test", "stores", "--", "--ignored", "--nocapture"],
            env=dict(os.environ, BENCH_POSTGRES=pg, BENCH_ALWAYS=always,
                     BENCH_EVERYSEC=everysec),
            stdout=subprocess.PIPE, text=True,
        )
        if result.returncode:
            sys.exit(result.stdout)
        rows = [line[4:] for line in result.stdout.splitlines() if line.startswith("csv,")]
        if len(rows) < 2:
            sys.exit("No benchmark samples")
        print(*rows, sep="\n")


if __name__ == "__main__":
    main()
