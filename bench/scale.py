"""Run the PostgreSQL scaling probe in a private, disposable cluster."""

import argparse
import os
import secrets
import socket
import subprocess
import sys
import tempfile
from pathlib import Path


def schema(slots):
    ddl = Path("src/postgres.sql").read_text()
    for old, new in [
        ("BETWEEN 0 AND 3", f"BETWEEN 0 AND {slots - 1}"),
        ("generate_series(0,3)", f"generate_series(0,{slots - 1})"),
        ("count(*) = 4", f"count(*) = {slots}"),
        ("pg_backend_pid() % 4", f"pg_backend_pid() % {slots}"),
    ]:
        if ddl.count(old) != 1:
            raise RuntimeError(f"review clock layout before replacing {old}")
        ddl = ddl.replace(old, new)
    return f"CREATE SCHEMA scale_{slots}; SET search_path = scale_{slots};\n{ddl}"


def run(root, mode):
    password = secrets.token_hex(24)
    pw = root / "password"
    pw.write_text(password + "\n")
    data = root / "data"
    subprocess.run(["initdb", "-D", data, "-U", "probe", "--auth=scram-sha-256",
                    f"--pwfile={pw}", "--no-locale", "-E", "UTF8"],
                   check=True, stdout=sys.stderr)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    ctl = ["pg_ctl", "-D", data, "-w"]
    opts = (f"-h 127.0.0.1 -p {port} -k '' -N 155 "
            "-c checkpoint_timeout=30s -c autovacuum_naptime=5s "
            "-c fsync=on -c synchronous_commit=on")
    subprocess.run(ctl + ["start", "-l", root / "server.log", "-o", opts],
                   check=True, stdout=sys.stderr)
    try:
        db = f"127.0.0.1:{port}/postgres"
        if mode == "checkpoints":
            import checkpoints

            env = dict(os.environ, PGHOST="127.0.0.1", PGPORT=str(port),
                       PGDATABASE="postgres", PGUSER="probe", PGPASSWORD=password)
            return checkpoints.run(root, env)
        ddl = "".join(schema(n) for n in (1, 4, 16, 64))
        subprocess.run(["psql", "-Xq", "-v", "ON_ERROR_STOP=1",
                        f"postgres://probe@{db}"], env=dict(os.environ, PGPASSWORD=password),
                       input=ddl, text=True, check=True)
        cmd = ["cargo", "test", "--release", "--locked", "-p", "calcugator",
               "--all-features", "--test", "scale", "--", "--ignored", "--nocapture"]
        env = dict(os.environ, SCALE_URL=f"postgres://probe:{password}@{db}", SCALE_MODE=mode)
        with subprocess.Popen(cmd, env=env, stdout=subprocess.PIPE, text=True) as test:
            count = 0
            for line in test.stdout:
                if line.startswith("csv,"):
                    print(line[4:], end="", flush=True)
                    count += 1
                else:
                    print(line, end="", file=sys.stderr)
            if test.wait() or count < 2:
                sys.exit("Scaling probe failed")
    finally:
        subprocess.run(ctl + ["stop", "-m", "fast"], check=True, stdout=sys.stderr)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=["checkpoints", "limited", "ladder", "ladder-fast", "matrix", "sustain", "spare", "cleanup", "all"], default="all", nargs="?")
    with tempfile.TemporaryDirectory() as directory:
        run(Path(directory), parser.parse_args().mode)
