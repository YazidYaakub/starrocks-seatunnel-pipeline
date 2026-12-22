"""Connections to the stores the demo reads counts from."""

from __future__ import annotations

import os
import time
from contextlib import contextmanager
from pathlib import Path

import httpx
import pymysql

ES_URL = os.environ.get("ES_URL", "http://localhost:9200")
STARROCKS_HOST = os.environ.get("STARROCKS_HOST", "127.0.0.1")
STARROCKS_PORT = int(os.environ.get("STARROCKS_PORT", "9030"))

REPO_ROOT = Path(__file__).resolve().parents[2]


def elasticsearch() -> httpx.Client:
    return httpx.Client(base_url=ES_URL, timeout=60)


@contextmanager
def starrocks(database: str | None = None):
    conn = pymysql.connect(
        host=STARROCKS_HOST, port=STARROCKS_PORT, user="root", password="",
        database=database, autocommit=True,
    )
    try:
        yield conn
    finally:
        conn.close()


def wait_until_ready(timeout_s: int = 300) -> None:
    deadline = time.monotonic() + timeout_s
    last_error: Exception | None = None
    while time.monotonic() < deadline:
        try:
            with elasticsearch() as es:
                es.get("/_cluster/health", params={"wait_for_status": "yellow", "timeout": "5s"}).raise_for_status()
            with starrocks() as conn, conn.cursor() as cur:
                cur.execute("SHOW BACKENDS")
                if any("true" in map(str, row) for row in cur.fetchall()):
                    return
        except Exception as exc:  # services still starting
            last_error = exc
        time.sleep(3)
    raise TimeoutError(f"Elasticsearch or StarRocks not ready after {timeout_s}s: {last_error}")


def apply_starrocks_schema() -> None:
    lines = (REPO_ROOT / "starrocks" / "schema.sql").read_text().splitlines()
    sql = "\n".join(line for line in lines if not line.lstrip().startswith("--"))
    statements = [s.strip() for s in sql.split(";") if s.strip()]
    with starrocks() as conn, conn.cursor() as cur:
        for statement in statements:
            cur.execute(statement)


def truncate_starrocks(tables: tuple[str, ...] = ("platform.orders",)) -> None:
    with starrocks() as conn, conn.cursor() as cur:
        for table in tables:
            cur.execute(f"TRUNCATE TABLE {table}")


def truncate_starrocks_orders() -> None:
    truncate_starrocks(("platform.orders",))


def es_count(index: str) -> int:
    with elasticsearch() as es:
        es.post(f"/{index}/_refresh").raise_for_status()
        return es.get(f"/{index}/_count").json()["count"]


def starrocks_counts(table: str, key: str) -> tuple[int, int]:
    """Returns (rows, duplicate rows by key)."""
    with starrocks("platform") as conn, conn.cursor() as cur:
        cur.execute(f"SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT {key}) FROM {table}")
        rows, duplicates = cur.fetchone()
        return int(rows), int(duplicates)


def es_status_counts() -> dict[str, int]:
    with elasticsearch() as es:
        body = es.post("/orders/_search", json={
            "size": 0, "aggs": {"s": {"terms": {"field": "status", "size": 10}}}}).json()
    return {b["key"]: b["doc_count"] for b in body["aggregations"]["s"]["buckets"]}


def starrocks_status_counts() -> dict[str, int]:
    with starrocks("platform") as conn, conn.cursor() as cur:
        cur.execute("SELECT status, COUNT(*) FROM orders GROUP BY status")
        return {status: int(n) for status, n in cur.fetchall()}


def batches() -> list[dict]:
    with starrocks("pipeline") as conn, conn.cursor(pymysql.cursors.DictCursor) as cur:
        cur.execute("SELECT * FROM batches ORDER BY batch_number")
        return list(cur.fetchall())


def freshness_seconds(now) -> float | None:
    """How old the newest Order visible in StarRocks is."""
    with starrocks("platform") as conn, conn.cursor() as cur:
        cur.execute("SELECT MAX(updated_at) FROM orders")
        newest = cur.fetchone()[0]
    return None if newest is None else round((now - newest).total_seconds(), 1)


# --- Postgres (Legacy pipeline) ---------------------------------------------

def prepare_postgres(timeout_s: int = 120) -> None:
    """Creates the legacy database if needed and resets its tables."""
    import psycopg

    from pipeline_demo import legacy

    admin = legacy.POSTGRES_DSN.rsplit("/", 1)[0] + "/postgres"
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            with psycopg.connect(admin, autocommit=True) as conn:
                if not conn.execute("SELECT 1 FROM pg_database WHERE datname = 'legacy'").fetchone():
                    conn.execute("CREATE DATABASE legacy")
            break
        except psycopg.OperationalError:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)
    with legacy.connect() as conn:
        conn.execute("DROP TABLE IF EXISTS orders, deposits, fund_prices, last_copied, runs")
        conn.execute((REPO_ROOT / "postgres" / "schema.sql").read_text())


def _pg(sql: str, params=None) -> list[tuple]:
    from pipeline_demo import legacy

    with legacy.connect() as conn:
        return conn.execute(sql, params).fetchall()


def postgres_counts(table: str, key: str) -> tuple[int, int]:
    rows, dups = _pg(f"SELECT COUNT(*), COUNT(*) - COUNT(DISTINCT {key}) FROM {table}")[0]
    return int(rows), int(dups)


def postgres_status_counts() -> dict[str, int]:
    return {s: int(n) for s, n in _pg("SELECT status, COUNT(*) FROM orders GROUP BY status")}


def postgres_freshness_seconds(now) -> float | None:
    newest = _pg("SELECT MAX(updated_at) FROM orders")[0][0]
    return None if newest is None else round((now - newest).total_seconds(), 1)


def legacy_runs() -> list[dict]:
    cols = ["run_id", "index_name", "started_at", "finished_at", "last_copied_before",
            "last_copied_after", "documents_copied", "outcome", "note"]
    return [dict(zip(cols, r)) for r in _pg(f"SELECT {', '.join(cols)} FROM runs ORDER BY run_id")]
