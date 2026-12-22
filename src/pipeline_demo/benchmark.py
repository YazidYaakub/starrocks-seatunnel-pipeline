"""Times the two Benchmark questions on StarRocks and on Postgres.

Both stores must hold the same data first. Each question runs once on each
store and the answers are compared row by row; only if they match is it timed
(one warm-up, then RUNS timed runs; the median is reported).
"""

from __future__ import annotations

import hashlib
import statistics
import time
from datetime import datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal

from pipeline_demo import legacy, stores

RUNS = 5

# Assets under management per Fund per day: units held from filled Orders up
# to each day (buys minus sells), times that day's Fund price.
AUM = """
WITH daily AS (
    SELECT fund_id, DATE(created_at) AS d,
           SUM(CASE WHEN side = 'buy' THEN units ELSE -units END) AS net_units
    FROM orders WHERE status = 'filled'
    GROUP BY fund_id, DATE(created_at)
)
SELECT p.fund_id, p.price_date,
       SUM(COALESCE(d.net_units, 0)) OVER (PARTITION BY p.fund_id ORDER BY p.price_date
                                           ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) * p.price AS aum
FROM fund_prices p
LEFT JOIN daily d ON d.fund_id = p.fund_id AND d.d = p.price_date
ORDER BY p.fund_id, p.price_date
"""

# Order volume per Fund per hour over the 30 days before the reference time.
VOLUME = """
SELECT fund_id, date_trunc('hour', created_at) AS hour, COUNT(*) AS orders, SUM(amount) AS value
FROM orders
WHERE created_at >= %(start)s AND created_at < %(end)s
GROUP BY fund_id, date_trunc('hour', created_at)
ORDER BY fund_id, hour
"""

QUESTIONS = {
    "aum_per_fund_per_day": ("Assets under management per Fund per day", AUM),
    "order_volume_per_fund_per_hour_30d": ("Order volume per Fund per hour, last 30 days", VOLUME),
}


def _norm(value):
    if isinstance(value, (Decimal, float)):
        return str(Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
    if isinstance(value, datetime):
        return value.strftime("%Y-%m-%d %H:%M:%S")
    return str(value)


def _answer(rows) -> list[tuple]:
    return [tuple(_norm(v) for v in row) for row in rows]


TOLERANCE = Decimal("0.01")


def _same(a: list[tuple], b: list[tuple]) -> int | None:
    """Index of the first differing row, or None if the answers match. Keys must
    be equal; amounts may differ by at most TOLERANCE (decimal widening differs)."""
    for i, (ra, rb) in enumerate(zip(a, b)):
        for va, vb in zip(ra, rb):
            if va == vb:
                continue
            try:
                if abs(Decimal(va) - Decimal(vb)) <= TOLERANCE:
                    continue
            except ArithmeticError:
                pass
            return i
    return None if len(a) == len(b) else min(len(a), len(b))


def _starrocks(sql: str, params: dict):
    with stores.starrocks("platform") as conn, conn.cursor() as cur:
        cur.execute(sql, params or None)
        return cur.fetchall()


def _postgres(sql: str, params: dict):
    with legacy.connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params or None)
        return cur.fetchall()


def _time(run, sql: str, params: dict) -> list[float]:
    run(sql, params)  # warm-up
    timings = []
    for _ in range(RUNS):
        t = time.perf_counter()
        run(sql, params)
        timings.append(round((time.perf_counter() - t) * 1000, 1))
    return timings


def run(reference: datetime) -> dict:
    params = {"start": reference - timedelta(days=30), "end": reference}
    results = []
    for qid, (title, sql) in QUESTIONS.items():
        p = params if "%(start)s" in sql else {}
        sr, pg = _answer(_starrocks(sql, p)), _answer(_postgres(sql, p))
        diff = _same(sr, pg)
        match = diff is None
        entry = {
            "id": qid, "title": title, "rows": len(sr), "answers_match": match,
            "answer_sha256": {"starrocks": hashlib.sha256(repr(sr).encode()).hexdigest(),
                              "postgres": hashlib.sha256(repr(pg).encode()).hexdigest()},
        }
        if match:
            entry["starrocks_ms"] = _time(_starrocks, sql, p)
            entry["postgres_ms"] = _time(_postgres, sql, p)
            entry["starrocks_median_ms"] = statistics.median(entry["starrocks_ms"])
            entry["postgres_median_ms"] = statistics.median(entry["postgres_ms"])
        else:
            entry["first_difference"] = {"row": diff, "starrocks": sr[diff:diff + 1], "postgres": pg[diff:diff + 1]}
        results.append(entry)
    return {"reference_time": reference.isoformat(sep=" "), "timed_runs": RUNS,
            "tolerance": str(TOLERANCE),
            "note": "Measured on the demo stack with synthetic data; client-side wall time including fetching rows.",
            "questions": results}
