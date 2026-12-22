"""Private schemas for the demo and checks. Applications install the SQL once."""

import secrets
from contextlib import contextmanager
from pathlib import Path

import psycopg
from psycopg import sql

ROOT = Path(__file__).resolve().parents[2]


@contextmanager
def isolated(url):
    namespace = sql.Identifier("quota_" + secrets.token_hex(12))
    with psycopg.connect(url, autocommit=True) as db:
        with db.transaction():
            db.execute(sql.SQL("CREATE SCHEMA {}").format(namespace))
            db.execute(sql.SQL("SET search_path = {}").format(namespace))
            db.execute((ROOT / "src/postgres.sql").read_text())
        try:
            yield db
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(namespace))
