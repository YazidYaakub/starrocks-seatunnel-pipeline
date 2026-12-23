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
    """How old the newest Order visible in the Silver layer is."""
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
        conn.execute("DROP TABLE IF EXISTS orders, order_status_history, deposits, fund_prices, last_copied, runs")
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


# --- Silver against Postgres (ADR 0010) -------------------------------------

def _row_text(dialect: str, columns: list[str]) -> str:
    """One row as text, formatted the same way on both databases."""
    from pipeline_demo import flat

    parts = []
    for c in columns:
        if c in flat.TIMESTAMPS:
            parts.append(f"date_format({c}, '%Y-%m-%d %H:%i:%s.%f')" if dialect == "starrocks"
                         else f"to_char({c}, 'YYYY-MM-DD HH24:MI:SS.US')")
        else:
            parts.append(f"cast({c} as varchar)")
    return f"concat_ws('|', {', '.join(parts)})"


def fingerprint_sql(dialect: str, table: str, exclude_orders: tuple[str, ...] = ()) -> str:
    """Row count and a checksum (sum of the first 32 bits of each row's MD5).
    The query takes no parameters: the date format's % signs would clash with
    the drivers' placeholders, so excluded Order IDs (UUIDs) are written in."""
    import uuid

    from pipeline_demo import flat

    text = _row_text(dialect, flat.COLUMNS[table])
    bits = (f"cast(conv(substr(md5({text}), 1, 8), 16, 10) as bigint)" if dialect == "starrocks"
            else f"('x' || substr(md5({text}), 1, 8))::bit(32)::bigint")
    where = ""
    if exclude_orders and "order_id" in flat.COLUMNS[table]:
        ids = ", ".join(f"'{uuid.UUID(order_id)}'" for order_id in exclude_orders)
        where = f"WHERE order_id NOT IN ({ids})"
    return f"SELECT COUNT(*), COALESCE(SUM({bits}), 0) FROM {table} {where}"


def silver_vs_postgres(exclude_orders: tuple[str, ...] = ()) -> dict:
    """Per flat table: rows and checksum in the Silver layer and in Postgres.
    Orders in `exclude_orders` (the drill's reported misses) are left out of both."""
    from pipeline_demo import flat

    out = {}
    for table in flat.COLUMNS:
        with starrocks("platform") as conn, conn.cursor() as cur:
            cur.execute(fingerprint_sql("starrocks", table, exclude_orders))
            sr = cur.fetchone()
        pg = _pg(fingerprint_sql("postgres", table, exclude_orders))[0]
        out[table] = {"silver": {"rows": int(sr[0]), "checksum": int(sr[1])},
                      "postgres": {"rows": int(pg[0]), "checksum": int(pg[1])}}
    return {"excluded_orders": list(exclude_orders), "tables": out}


SILVER_TABLES = ("platform.orders", "platform.order_status_history", "platform.deposits", "platform.fund_prices")


GOLD_VIEWS = ("gold.aum_per_fund_per_day", "gold.order_volume_per_fund_per_hour")


def reset_starrocks_layers() -> None:
    """Empties Bronze, drops Gold and Silver so the first Batch's dbt run builds
    them from scratch, and recreates the Batch log in its current shape."""
    with starrocks() as conn, conn.cursor() as cur:
        for table in ("bronze.orders", "bronze.deposits", "bronze.fund_prices"):
            cur.execute(f"TRUNCATE TABLE {table}")
        for view in GOLD_VIEWS:
            cur.execute(f"DROP MATERIALIZED VIEW IF EXISTS {view}")
        for table in SILVER_TABLES:
            cur.execute(f"DROP TABLE IF EXISTS {table}")
        cur.execute("DROP TABLE IF EXISTS pipeline.batches")
    apply_starrocks_schema()


def silver_definitions() -> str:
    with starrocks() as conn, conn.cursor() as cur:
        out = []
        for table in SILVER_TABLES:
            cur.execute(f"SHOW CREATE TABLE {table}")
            out.append(cur.fetchone()[1] + ";")
        out.append("-- Gold layer, as dbt built it; each Batch refreshes it in place")
        for view in GOLD_VIEWS:
            cur.execute(f"SHOW CREATE MATERIALIZED VIEW {view}")
            out.append(cur.fetchone()[1].rstrip().rstrip(";") + ";")
    return "\n\n".join(out)
