"""Start an isolated Spanner emulator and run the external Rust contract tests."""
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.request

HERE = Path(__file__).resolve().parent
IMAGE = "gcr.io/cloud-spanner-emulator/emulator@sha256:b8d3977d9904f5d1b8ba921fc42bb968d75025befd1930d0d497966789f64a9f"
PROJECT = "projects/local-quota"
INSTANCE = PROJECT + "/instances/emulator"


class LocalOnly(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def check(container):
    address = subprocess.check_output(
        ["docker", "port", container, "9020/tcp"], text=True
    ).strip()
    host, port = address.split(":")
    if host != "127.0.0.1" or not port.isdecimal():
        raise RuntimeError("expected an emulator bound to IPv4 loopback")
    http = urllib.request.build_opener(urllib.request.ProxyHandler({}), LocalOnly())

    def request(path, data=None):
        req = urllib.request.Request(
            f"http://127.0.0.1:{port}/v1/{path}",
            None if data is None else json.dumps(data).encode(),
            {"Content-Type": "application/json"},
        )
        with http.open(req, timeout=10) as response:
            return json.load(response)

    def create(path, data):
        op = request(path, data)
        for _ in range(100):
            if op.get("done"):
                if "error" in op:
                    raise RuntimeError(op["error"])
                return
            time.sleep(0.1)
            op = request(op["name"])
        raise TimeoutError(path)

    for _ in range(100):
        try:
            request(PROJECT + "/instances")
            break
        except OSError:
            time.sleep(0.1)
    else:
        raise TimeoutError("Spanner emulator did not start")

    create(PROJECT + "/instances", {
        "instanceId": "emulator",
        "instance": {"config": PROJECT + "/instanceConfigs/emulator-config",
                     "displayName": "Local quota", "nodeCount": 1},
    })
    ddl = (HERE / "schema.sql").read_text()
    create(INSTANCE + "/databases", {
        "createStatement": "CREATE DATABASE quota",
        "extraStatements": [stmt.strip() for stmt in ddl.split(";") if stmt.strip()],
    })
    subprocess.run(["cargo", "test", "--manifest-path", str(HERE / "Cargo.toml"),
                    "-p", "calcugator-spanner-example", "--release", "--offline",
                    "--locked", "--all-features", "--", "--include-ignored",
                    "--nocapture", "--test-threads=1"],
                   env=dict(os.environ, QUOTA_EMULATOR_PORT=port), check=True)


if __name__ == "__main__":
    cid = subprocess.check_output(
        ["docker", "run", "--rm", "-d", "-p", "127.0.0.1::9020", IMAGE], text=True
    ).strip()
    try:
        check(cid)
    finally:
        subprocess.run(["docker", "stop", "-t", "2", cid], check=True,
                       stdout=subprocess.DEVNULL)
